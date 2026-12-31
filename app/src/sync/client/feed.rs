//! Server event pulls are durable invalidation evidence; only verified scans change the view.
use std::collections::BTreeSet;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(in crate::sync) struct PulledEvent {
    pub seq: u64,
    pub ops_hash: u64,
    pub event: serde_json::Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(in crate::sync) struct PullResponse {
    pub epoch: u64,
    pub head: u64,
    pub events: Vec<PulledEvent>,
    pub more: bool,
    pub reset: bool,
    /// Server-side GC floor of the sync-view event log (0 on pre-0.20.18 servers).
    /// Present in the authenticated JSON of both 0.20.17 and 0.20.18.
    #[serde(default)]
    pub gc_floor: u64,
}

/// Official 0.2.7 sends `x-event-full: 1` plus `x-event-start-floor` when resuming
/// an interrupted full pull with a start floor, `x-event-full: 1` without it for a
/// fresh full pull, and `x-event-full: 0` (never `x-event-start-floor`) for delta pulls.
pub(in crate::sync) fn pull_headers(epoch: u64, cursor: u64, full: bool,
    start_floor: Option<u64>) -> Vec<(&'static str, String)> {
    let mut headers = vec![("x-event-epoch", epoch.to_string()),
        ("x-event-cursor", cursor.to_string())];
    match (full, start_floor) {
        (true, Some(floor)) => {
            headers.push(("x-event-full", "1".into()));
            headers.push(("x-event-start-floor", floor.to_string()));
        }
        (true, None) => headers.push(("x-event-full", "1".into())),
        (false, _) => headers.push(("x-event-full", "0".into())),
    }
    headers
}

/// An interrupted full pull can only resume from `cursor` if `cursor` is still at
/// or after the pull's `start_floor` and `start_floor` has not been overtaken by
/// the server's `gc_floor` (`full pull cannot resume (cursor ..., start floor ...,
/// server floor ...), restarting from beginning` in official 0.2.7).
pub(in crate::sync) fn full_pull_can_resume(cursor: u64, start_floor: u64, server_gc_floor: u64) -> bool {
    cursor >= start_floor && start_floor >= server_gc_floor
}

pub(in crate::sync) fn next_cursor(reply: &PullResponse, cursor: u64) -> Result<u64, String> {
    if reply.head < cursor || reply.events.len() > 10000 { return Err("远端拉取游标无效".into()); }
    let mut next = cursor;
    for event in &reply.events {
        if event.seq > reply.head { return Err("远端事件序号无效".into()); }
        if event.seq <= cursor { continue; }
        if event.seq < next { return Err("远端事件序号倒退".into()); }
        next = event.seq;
    }
    if reply.more && next == cursor {
        // The NAS can filter all writes from this connection while advancing
        // its page head. Only an empty, advancing page proves that progress.
        if reply.events.is_empty() && reply.head > cursor { return Ok(reply.head); }
        return Err("远端分页没有推进游标".into());
    }
    Ok(if reply.more { next } else { reply.head })
}

#[cfg(test)]
pub(in crate::sync) fn changed_paths(reply: &PullResponse, root: &str) -> Option<BTreeSet<String>> {
    changed_paths_after(reply, root, 0)
}

pub(in crate::sync) fn changed_paths_after(reply: &PullResponse, root: &str, cursor: u64) -> Option<BTreeSet<String>> {
    fn collect(value: &serde_json::Value, root: &str, paths: &mut BTreeSet<String>, depth: usize, found: &mut bool) -> Option<()> {
        if depth > 16 || paths.len() > 10000 { return None; }
        match value {
            serde_json::Value::Object(values) => for (key, value) in values {
                if matches!(key.as_str(), "path" | "from" | "to" | "File" | "Dir" | "Remove") {
                    let path = if key == "Remove" {
                        value.as_array().and_then(|values| values.first()).and_then(serde_json::Value::as_str)
                    } else { value.as_str() };
                    if let Some(path) = path.filter(|path| path.starts_with('/')) {
                        *found = true;
                        if path == root || path == "/" || root.strip_prefix(path).is_some_and(|suffix| suffix.starts_with('/')) {
                            return None;
                        }
                        if super::checked_path(root, path).is_ok() {
                            if !path.split('/').any(super::is_publication_artifact) {
                                paths.insert(path[root.len()+1..].to_owned());
                            }
                        }
                        else if path.strip_prefix(root).is_some_and(|suffix| suffix.starts_with('/')) { return None; }
                    }
                }
                collect(value, root, paths, depth+1, found)?;
            },
            serde_json::Value::Array(values) => for value in values { collect(value, root, paths, depth+1, found)?; },
            _ => {}
        }
        Some(())
    }
    let mut paths = BTreeSet::new();
    for event in reply.events.iter().filter(|event| event.seq > cursor) {
        let mut found = false;
        collect(&event.event, root, &mut paths, 0, &mut found)?;
        if !found { return None; }
    }
    Some(paths)
}

fn decode_pull(context: &crate::sync::wire::Context, body: &[u8]) -> Result<PullResponse, String> {
    let plain = context.decrypt(body).map_err(|_| "远端事件响应认证失败")?;
    serde_json::from_slice(&plain).map_err(|_| "远端变化响应编码无效".into())
}

pub(crate) fn view_building(error: &str) -> bool { error.starts_with("同步视图正在构建") }
pub(crate) fn event_pages_pending(error: &str) -> bool {
    matches!(error,
        "同步视图正在构建：全量事件积压，已保存续接位置"
        | "同步视图正在构建：启动恢复事件积压，已保存核验位置"
        | "同步视图正在构建：远端事件积压，已保存续接位置")
}

impl super::SyncClient {
    pub(in crate::sync) fn pull_changes(&mut self, epoch: u64, cursor: u64, full: bool) -> Result<Option<PullResponse>, String> {
        self.pull_changes_with_floor(epoch, cursor, full, None)
    }

    pub(in crate::sync) fn pull_changes_with_floor(&mut self, epoch: u64, cursor: u64, full: bool,
        start_floor: Option<u64>) -> Result<Option<PullResponse>, String> {
        if !self.server.settings.as_ref().is_some_and(|settings| settings.event_pull) { return Ok(None); }
        let root = self.root.clone();
        let reply = self.request(crate::sync::gateway::Endpoint::EventPull, "POST", &root, Vec::new(), &pull_headers(epoch, cursor, full, start_floor), 8*1024*1024)?;
        if reply.status == 404 && String::from_utf8_lossy(&reply.body).contains("event subscription not found") {
            self.event.retire();
            return Err("远端事件订阅已失效，等待重新连接".into());
        }
        if matches!(reply.status, 404 | 405 | 501) {
            if let Some(settings) = &mut self.server.settings { settings.event_pull = false; }
            return Ok(None);
        }
        if reply.status != 200 {
            let detail = String::from_utf8_lossy(&reply.body).to_ascii_lowercase();
            if matches!(reply.status, 202 | 425 | 503) || detail.contains("sync view building") || detail.contains("changeviewbuilding") {
                return Err("同步视图正在构建，请稍后重试".into());
            }
            return Err(format!("远端变化拉取被拒绝：HTTP {}", reply.status));
        }
        let response = decode_pull(&self.ctx, &reply.body)?;
        #[cfg(test)]
        if let Ok(path) = std::env::var("FNSYNC_026_FEED_SUMMARIES") {
            use std::io::Write;
            use std::os::unix::fs::OpenOptionsExt;
            if let Ok(mut output)=std::fs::OpenOptions::new().create(true).append(true).mode(0o600).open(path) {
                let _=writeln!(output,"{}",serde_json::json!({"request":{"epoch":epoch,"cursor":cursor,"full":full},"response":response}));
            }
        }
        Ok(Some(response))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pull_response_requires_the_independent_authenticated_envelope() {
        let key = std::array::from_fn(|i| i as u8);
        let context = crate::sync::wire::Context::new(&key).unwrap();
        // Python cryptography ChaCha20Poly1305, key=bytes(range(32)), nonce counter=2.
        let hex = "000000000200000000000000d2819b258889c44cf1761352a4ab00d1e6aa9d19a8912a97d8c955a2ef9e77a8bc3b37d80e18ca614788fdfb84e8a45724aa08d6e6a955cb9e77b1105833a738f5c139443c750538297957";
        let mut wire: Vec<u8> = (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i+2], 16).unwrap()).collect();
        let reply = decode_pull(&context, &wire).unwrap();
        assert_eq!((reply.epoch, reply.head, reply.more, reply.reset), (9, 12, false, true));
        assert!(decode_pull(&context, br#"{"epoch":9,"head":12,"events":[],"more":false,"reset":true}"#).is_err());
        *wire.last_mut().unwrap() ^= 1;
        assert!(decode_pull(&context, &wire).unwrap_err().contains("认证失败"));
    }

    #[test]
    fn pull_uses_numeric_full_and_recovered_endpoint() {
        assert_eq!(crate::sync::gateway::Endpoint::EventPull.path(), "/sync/event/pull");
        assert_eq!(pull_headers(u64::MAX, 7, true, None), [
            ("x-event-epoch", "18446744073709551615".into()),
            ("x-event-cursor", "7".into()), ("x-event-full", "1".into()),
        ]);
        assert_eq!(pull_headers(9, 40, true, Some(40)), [
            ("x-event-epoch", "9".into()), ("x-event-cursor", "40".into()),
            ("x-event-full", "1".into()), ("x-event-start-floor", "40".into()),
        ]);
        assert_eq!(pull_headers(9, 40, false, Some(40)), [
            ("x-event-epoch", "9".into()), ("x-event-cursor", "40".into()),
            ("x-event-full", "0".into()),
        ]);
        assert!(full_pull_can_resume(100, 80, 50));
        assert!(!full_pull_can_resume(100, 40, 50), "start floor below server gc_floor must restart full pull");
        assert!(!full_pull_can_resume(30, 40, 0), "cursor behind start_floor cannot resume");
    }

    #[test]
    fn pull_response_accepts_live_02018_gc_floor_and_legacy_missing_gc_floor() {
        let live: PullResponse = serde_json::from_str(
            r#"{"epoch":5775574747736682480,"head":23,"more":false,"reset":false,"gc_floor":0,"events":[]}"#,
        ).unwrap();
        assert_eq!(live.gc_floor, 0);
        let legacy: PullResponse = serde_json::from_str(
            r#"{"epoch":9,"head":12,"events":[],"more":false,"reset":false}"#,
        ).unwrap();
        assert_eq!(legacy.gc_floor, 0);
    }

    #[test]
    fn pull_preserves_cursor_on_malformed_pages_and_scopes_paths() {
        let reply: PullResponse = serde_json::from_str(r#"{"epoch":9,"head":12,"events":[{"seq":8,"ops_hash":1,"event":{"Create":{"path":"/root/a/file"}}},{"seq":10,"ops_hash":2,"event":{"Rename":{"from":"/root/old","to":"/root/new"}}}],"more":true,"reset":false}"#).unwrap();
        assert_eq!(next_cursor(&reply, 7).unwrap(), 10);
        assert_eq!(changed_paths(&reply, "/root").unwrap(), BTreeSet::from(["a/file".into(), "old".into(), "new".into()]));
        let empty_more = PullResponse { head: 7, events: vec![], ..reply.clone() };
        assert!(next_cursor(&empty_more, 7).is_err());
        let backwards = PullResponse { head: 6, ..reply.clone() };
        assert!(next_cursor(&backwards, 7).is_err());
        let escape: PullResponse = serde_json::from_str(r#"{"epoch":9,"head":12,"events":[{"seq":11,"ops_hash":1,"event":{"path":"/root/../outside"}}],"more":false,"reset":false}"#).unwrap();
        assert!(changed_paths(&escape, "/root").is_none());
    }

    #[test]
    fn filtered_empty_event_page_advances_only_when_the_server_head_advances() {
        // Actual authenticated NAS response: this connection's writes were
        // filtered, but the page's server scan position moved 2000 -> 4000.
        let reply: PullResponse = serde_json::from_str(r#"{"epoch":11215515182554914991,"head":4000,"events":[],"more":true,"reset":false}"#).unwrap();
        assert_eq!(next_cursor(&reply,2000).unwrap(),4000);
        assert!(changed_paths(&reply,"/root").unwrap().is_empty());
        assert!(next_cursor(&PullResponse { head:2000,..reply.clone() },2000).is_err());
        assert!(next_cursor(&PullResponse { head:1999,..reply.clone() },2000).is_err());
        let replayed = PullResponse { events:vec![PulledEvent { seq:2000,ops_hash:1,
            event:serde_json::json!({"Remove":["/root/file",1]}) }],..reply };
        assert!(next_cursor(&replayed,2000).is_err(),"replayed nonempty page must not skip unseen events");
    }
}

#[cfg(test)]
mod native_event_tests {
    use super::*;
    #[test]
    fn ancestor_events_require_full_observation_without_affecting_prefix_siblings() {
        let reply = |event| PullResponse { epoch: 9, head: 1, more: false, reset: false, gc_floor: 0,
            events: vec![PulledEvent { seq: 1, ops_hash: 1, event }] };
        for path in ["/share/folder", "/share", "/"] {
            assert!(changed_paths(&reply(serde_json::json!({"Remove":[path,1]})),
                "/share/folder/child").is_none(), "ancestor {path} did not invalidate the root");
        }
        assert!(changed_paths(&reply(serde_json::json!({"Rename":[
            {"Dir":"/share/folder"},{"Dir":"/share/moved"},1]})), "/share/folder/child").is_none());
        assert_eq!(changed_paths(&reply(serde_json::json!({"Remove":["/share/folders",1]})),
            "/share/folder/child"), Some(BTreeSet::new()));
    }
    #[test]
    fn positional_remove_events_invalidate_paths_and_ignore_publication_locks() {
        let lock = format!(".fnsync-publish-{}", "a".repeat(64));
        let reply = PullResponse { epoch: 9, head: 3, more: false, reset: false, gc_floor: 0, events: vec![
            PulledEvent { seq: 1, ops_hash: 1, event: serde_json::json!({"Remove":[format!("/root/{lock}"),1797220211u64]}) },
            PulledEvent { seq: 2, ops_hash: 1, event: serde_json::json!({"Remove":["/root/removed.txt",1797220211u64]}) },
            PulledEvent { seq: 3, ops_hash: 1, event: serde_json::json!({"Remove":["/outside/foreign",1797220211u64]}) },
        ]};
        assert_eq!(changed_paths(&reply, "/root"), Some(BTreeSet::from(["removed.txt".into()])));
        let only_lock = PullResponse { events: reply.events[..1].to_vec(), ..reply };
        assert_eq!(changed_paths(&only_lock, "/root"), Some(BTreeSet::new()));
        let escape = PullResponse { epoch: 9, head: 1, more: false, reset: false, gc_floor: 0, events: vec![
            PulledEvent { seq: 1, ops_hash: 1, event: serde_json::json!({"Remove":["/root/../escape",1]}) },
        ]};
        assert!(changed_paths(&escape, "/root").is_none());
    }
    #[test]
    fn pulled_publication_lock_events_do_not_relist_user_directories() {
        let lock = format!(".fnsync-publish-{}", "a".repeat(64));
        let events: Vec<_> = [format!("/root/{lock}"), format!("/root/{lock}/owner-fixture"),
            "/root/real.txt".into(), "/root/.fnsync-publish-notes".into(),
            format!("/root/.fnsync-publish-{}/mine.txt", "A".repeat(64))]
            .into_iter().enumerate().map(|(seq,path)| PulledEvent {seq:seq as u64+1,ops_hash:1,
                event:serde_json::json!({"Remove":[{"File":path}]})}).collect();
        let reply=PullResponse{epoch:9,head:5,events,more:false,reset:false,gc_floor:0};
        assert_eq!(changed_paths(&reply,"/root"),Some(BTreeSet::from(["real.txt".into(),
            ".fnsync-publish-notes".into(),format!(".fnsync-publish-{}/mine.txt","A".repeat(64))])));
        let only_locks=PullResponse{events:reply.events[..2].to_vec(),..reply};
        assert_eq!(changed_paths(&only_locks,"/root"),Some(BTreeSet::new()));
    }
    #[test]
    fn native_file_and_directory_variants_schedule_only_their_changed_paths() {
        let reply:PullResponse=serde_json::from_str(r#"{"epoch":9,"head":3,"events":[{"seq":1,"ops_hash":7001,"event":{"Create":[{"File":"/root/new.txt"},1,8]}},{"seq":2,"ops_hash":7001,"event":{"Create":[{"Dir":"/root/new-dir"},1,null]}},{"seq":3,"ops_hash":7001,"event":{"Rename":[{"File":"/root/old.txt"},{"File":"/root/renamed.txt"}]}}],"more":false,"reset":false}"#).unwrap();
        assert_eq!(changed_paths(&reply,"/root"),Some(BTreeSet::from(["new.txt".into(),"new-dir".into(),"old.txt".into(),"renamed.txt".into()])));
        let invalid:PullResponse=serde_json::from_str(r#"{"epoch":9,"head":1,"events":[{"seq":1,"ops_hash":7001,"event":{"Create":[{"File":"/root/../escape"},1,8]}}],"more":false,"reset":false}"#).unwrap();
        assert!(changed_paths(&invalid,"/root").is_none());
    }
}
