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
}

pub(in crate::sync) fn pull_headers(epoch: u64, cursor: u64, full: bool) -> Vec<(&'static str, String)> {
    vec![("x-comm-action", "event_pull".into()), ("x-event-epoch", epoch.to_string()),
        ("x-event-cursor", cursor.to_string()), ("x-event-full", u8::from(full).to_string())]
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
    if reply.more && next == cursor { return Err("远端分页没有推进游标".into()); }
    Ok(if reply.more { next } else { reply.head })
}

pub(in crate::sync) fn changed_paths(reply: &PullResponse, root: &str) -> Option<BTreeSet<String>> {
    fn collect(value: &serde_json::Value, root: &str, paths: &mut BTreeSet<String>, depth: usize, found: &mut bool) -> Option<()> {
        if depth > 16 || paths.len() > 10000 { return None; }
        match value {
            serde_json::Value::Object(values) => for (key, value) in values {
                if matches!(key.as_str(), "path" | "from" | "to") {
                    if let Some(path) = value.as_str().filter(|path| path.starts_with('/')) {
                        *found = true;
                        if path == root { return None; }
                        if super::checked_path(root, path).is_ok() { paths.insert(path[root.len()+1..].to_owned()); }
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
    for event in &reply.events {
        let mut found = false;
        collect(&event.event, root, &mut paths, 0, &mut found)?;
        if !found { return None; }
    }
    Some(paths)
}

pub(crate) fn view_building(error: &str) -> bool { error.starts_with("同步视图正在构建") }

impl super::SyncClient {
    pub(in crate::sync) fn pull_changes(&mut self, epoch: u64, cursor: u64, full: bool) -> Result<Option<PullResponse>, String> {
        if !self.server.settings.as_ref().is_some_and(|settings| settings.event_pull) { return Ok(None); }
        let root = self.root.clone();
        let reply = self.request(crate::sync::gateway::Endpoint::Comm, "POST", &root, Vec::new(), &pull_headers(epoch, cursor, full), 8*1024*1024)?;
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
        let response: PullResponse = serde_json::from_slice(&reply.body).map_err(|_| "远端变化响应编码无效")?;
        Ok(Some(response))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pull_uses_numeric_full_and_recovered_comm_action() {
        assert_eq!(pull_headers(u64::MAX, 7, true), [
            ("x-comm-action", "event_pull".into()), ("x-event-epoch", "18446744073709551615".into()),
            ("x-event-cursor", "7".into()), ("x-event-full", "1".into()),
        ]);
    }

    #[test]
    fn pull_preserves_cursor_on_malformed_pages_and_scopes_paths() {
        let reply: PullResponse = serde_json::from_str(r#"{"epoch":9,"head":12,"events":[{"seq":8,"ops_hash":1,"event":{"Create":{"path":"/root/a/file"}}},{"seq":10,"ops_hash":2,"event":{"Rename":{"from":"/root/old","to":"/root/new"}}}],"more":true,"reset":false}"#).unwrap();
        assert_eq!(next_cursor(&reply, 7).unwrap(), 10);
        assert_eq!(changed_paths(&reply, "/root").unwrap(), BTreeSet::from(["a/file".into(), "old".into(), "new".into()]));
        let empty_more = PullResponse { events: vec![], ..reply.clone() };
        assert!(next_cursor(&empty_more, 7).is_err());
        let backwards = PullResponse { head: 6, ..reply.clone() };
        assert!(next_cursor(&backwards, 7).is_err());
        let escape: PullResponse = serde_json::from_str(r#"{"epoch":9,"head":12,"events":[{"seq":11,"ops_hash":1,"event":{"path":"/root/../outside"}}],"more":false,"reset":false}"#).unwrap();
        assert!(changed_paths(&escape, "/root").is_none());
    }
}
