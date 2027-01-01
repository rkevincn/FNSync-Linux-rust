//! NAS change hints. These only schedule verified directory reads.

use super::{checked_path, is_publication_artifact, Fields, Value};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

const MAX_PATHS: usize = 256;
#[derive(Clone, Debug, Default)]
pub(crate) struct Changes {
    pub paths: BTreeSet<String>,
    pub full: bool,
}
impl Changes {
    pub fn is_empty(&self) -> bool {
        !self.full && self.paths.is_empty()
    }
    fn add(&mut self, other: &Self) {
        self.full |= other.full;
        for path in &other.paths {
            if self.paths.len() < MAX_PATHS {
                self.paths.insert(path.clone());
            } else {
                self.full = true;
            }
        }
    }
}
#[derive(Default)]
struct Pending {
    schedule: Changes,
    stamps: Changes,
    // Cursor notices carry no paths. Classic scans still invalidate all stamps.
    feed_notice: Option<(u64, u64)>,
    revision: u64,
    connid: Option<u64>,
    ops: Option<u64>,
    legacy_registration: bool,
    storage: Option<(std::path::PathBuf, String)>,
}
#[derive(serde::Serialize, serde::Deserialize)]
struct ConnectionIds { fingerprint: String, connid: u64, ops: u64 }
#[derive(serde::Deserialize)]
#[serde(untagged)]
enum StoredConnection { Current(ConnectionIds), Legacy((String, u64)) }

/// Separate consumers: draining the scheduler must not consume cache invalidation.
#[derive(Clone, Default)]
pub(crate) struct ChangeHints(Arc<Mutex<Pending>>);
impl ChangeHints {
    pub(super) fn adopt_connection(&self, connid: u64) -> Result<(), String> {
        let mut pending = self.0.lock().unwrap();
        if pending.connid == Some(connid) { return Ok(()); }
        if let Some((path, fingerprint)) = &pending.storage {
            let ids = ConnectionIds { fingerprint:fingerprint.clone(),connid,ops:pending.ops.ok_or("共享监听缺少 ops")? };
            crate::sync::runner::atomic_write(path,&serde_json::to_vec(&ids).map_err(|error|error.to_string())?)?;
        }
        pending.connid = Some(connid);
        Ok(())
    }
    pub(super) fn legacy_registration(&self) -> bool { self.0.lock().unwrap().legacy_registration }
    pub(super) fn use_legacy_registration(&self) { self.0.lock().unwrap().legacy_registration = true; }
    pub(crate) fn for_task(path: &std::path::Path, identity: &str) -> Result<Self, String> {
        let fingerprint = crate::sync::remote::digest(identity.as_bytes());
        let previous: Option<StoredConnection> = std::fs::read(path).ok().filter(|b| b.len() <= 16384)
            .and_then(|bytes| serde_json::from_slice(&bytes).ok());
        let (ids, save) = match previous {
            Some(StoredConnection::Current(ids)) if ids.fingerprint == fingerprint => (ids, false),
            Some(StoredConnection::Legacy((saved, connid))) if saved == fingerprint =>
                (ConnectionIds { fingerprint, connid, ops: super::random_u64()? }, true),
            _ => (ConnectionIds { fingerprint, connid: super::random_u64()?, ops: super::random_u64()? }, true),
        };
        if save { crate::sync::runner::atomic_write(path, &serde_json::to_vec(&ids).map_err(|e| e.to_string())?)?; }
        Ok(Self(Arc::new(Mutex::new(Pending { connid: Some(ids.connid), ops: Some(ids.ops),
            storage:Some((path.into(),ids.fingerprint)), ..Default::default() }))))
    }
    pub(super) fn operation_id(&self) -> Result<u64, String> {
        let mut pending = self.0.lock().unwrap();
        if let Some(ops) = pending.ops { return Ok(ops); }
        let ops = super::random_u64()?;
        pending.ops = Some(ops);
        Ok(ops)
    }
    pub(super) fn connection_id(&self) -> Result<u64, String> {
        let mut pending = self.0.lock().unwrap();
        if let Some(connid) = pending.connid { return Ok(connid); }
        let connid = super::random_u64()?;
        pending.connid = Some(connid);
        Ok(connid)
    }
    pub(super) fn revision(&self) -> u64 { self.0.lock().unwrap().revision }
    pub fn take(&self) -> Changes {
        std::mem::take(&mut self.0.lock().unwrap().schedule)
    }
    pub fn take_stamps(&self) -> Changes {
        let (mut changes, notice) = self.take_walk_hints();
        changes.full |= notice.is_some();
        changes
    }
    pub(in crate::sync) fn take_walk_hints(&self) -> (Changes, Option<(u64, u64)>) {
        let mut pending = self.0.lock().unwrap();
        (std::mem::take(&mut pending.stamps), pending.feed_notice.take())
    }
    pub fn rescan(&self) {
        self.merge(Changes {
            full: true,
            ..Default::default()
        });
    }
    fn merge(&self, changes: Changes) {
        let mut pending = self.0.lock().unwrap();
        pending.revision = pending.revision.wrapping_add(1);
        pending.schedule.add(&changes);
        pending.stamps.add(&changes);
    }
    pub(super) fn record(&self, frame: &[u8], root: &str, ops: u64) -> Result<(), String> {
        if frame.len() > 1024 * 1024 {
            self.rescan();
            return Ok(());
        }
        let outer = Fields::parse(frame)?;
        let Some(body) = outer.bytes(7)? else {
            if let [(11, Value::Bytes(bytes))] = outer.0.as_slice() {
                if let Ok(fields) = Fields::parse(bytes) {
                    if let (3, Ok(Some(id)), Ok(Some(epoch)), Ok(Some(cursor))) =
                        (fields.0.len(), fields.number(1), fields.number(2), fields.number(3))
                    {
                        if epoch != 0 && cursor != 0 {
                            // A well-formed cursor notice for another task on the
                            // shared channel is not our change: stay quiet, the
                            // same way tag-7 event frames filter by operation id.
                            if id != ops { return Ok(()); }
                            let mut pending = self.0.lock().unwrap();
                            pending.revision = pending.revision.wrapping_add(1);
                            pending.schedule.full = true;
                            match pending.feed_notice {
                                Some((old, _)) if old != epoch => pending.stamps.full = true,
                                Some((_, high)) => pending.feed_notice = Some((epoch, high.max(cursor))),
                                None => pending.feed_notice = Some((epoch, cursor)),
                            }
                            return Ok(());
                        }
                    }
                }
            }
            // Unknown, mixed or malformed nested notices still invalidate the view.
            // Known acknowledgement/heartbeat messages remain quiet.
            if outer.0.iter().any(|(tag, value)| !matches!(tag, 1..=6 | 8 | 9)
                && matches!(value, Value::Bytes(_))) { self.rescan(); }
            return Ok(());
        };
        let body = Fields::parse(body)?;
        if body.number(1)? != Some(ops) {
            return Ok(());
        }
        let mut changes = Changes::default();
        let mut found = false;
        for (tag, value) in body.0 {
            if tag != 2 {
                continue;
            }
            found = true;
            if !matches!(value, Value::Bytes(item) if record_event(item, root, &mut changes).is_ok()) {
                changes.full = true;
            }
        }
        // Unknown event variants request a conservative poll, never a deletion.
        if !found {
            changes.full = true;
        }
        self.merge(changes);
        Ok(())
    }
}
fn record_event(bytes: &[u8], root: &str, changes: &mut Changes) -> Result<(), String> {
    let item = Fields::parse(bytes)?;
    item.single_action(1, 4)?;
    // Scalar extensions are metadata; unknown nested messages may be new events.
    if item
        .0
        .iter()
        .any(|(tag, value)| !(1..=4).contains(tag) && matches!(value, Value::Bytes(_)))
    {
        return Err("未知的 NAS 文件事件".into());
    }
    let Some(&(kind, Value::Bytes(record))) =
        item.0.iter().find(|(tag, _)| (1..=4).contains(tag))
    else {
        return Err("无效的 NAS 文件事件".into());
    };
    let fields: &[u32] = match kind {
        1 => &[2],     // Create
        2 | 3 => &[1], // Modify, Remove
        4 => &[1, 2],  // Rename
        _ => return Err("未知的 NAS 文件事件".into()),
    };
    let record = Fields::parse(record)?;
    for &field in fields {
        let path = record.bytes(field)?.ok_or("NAS 文件事件缺少路径")?;
        let path = std::str::from_utf8(path).map_err(|e| e.to_string())?;
        if !path.starts_with('/') {
            return Err("NAS 文件事件路径不是绝对路径".into());
        }
        if path == root {
            changes.full = true;
        } else if path == "/"
            || root.strip_prefix(path).is_some_and(|rest| rest.starts_with('/')) {
            // The filesystem root or an ancestor of the task root changed.
            changes.full = true;
        } else if path.strip_prefix(root).is_some_and(|rest| rest.starts_with('/')) {
            // Inside this task: dot-segment escapes stay ignored (the event
            // never resolves inside this root), while an invalid internal name
            // (backslash or NUL) is a malformed frame that must rescan
            // conservatively instead of being silently dropped.
            let escape = path.split('/').any(|segment| segment == "." || segment == "..");
            if !escape && checked_path(root, path).is_err() {
                changes.full = true;
            } else if !escape && path.split('/').any(is_publication_artifact) {
                continue;
            } else if !escape && (path.len() > 4096 || changes.paths.len() >= MAX_PATHS) {
                changes.full = true;
            } else if !escape {
                changes.paths.insert(path[root.len() + 1..].into());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use super::*;

    fn raw_files(client: &SyncClient, parent: &str) -> Result<Vec<serde_json::Value>, String> {
        let response = client.login.account.call(
            "file.ls",
            serde_json::json!({"path": parent.trim_start_matches('/') }),
            true,
        )?;
        if !response.is_ok() {
            return Err(format!("file.ls rejected: errno={:?}", response.errno));
        }
        response
            .extra
            .get("files")
            .and_then(serde_json::Value::as_array)
            .cloned()
            .ok_or_else(|| "file.ls response omitted files".into())
    }

    fn rename_rpc(client: &SyncClient, path: &str, new_name: &str) -> Result<(), String> {
        let response = client.login.account.call(
            "file.rename",
            serde_json::json!({
                "path": path.trim_start_matches('/'),
                "newName": new_name,
            }),
            false,
        )?;
        if !response.is_ok() {
            return Err(format!("file.rename rejected: errno={:?}", response.errno));
        }
        Ok(())
    }

    #[test]
    fn feed_notices_keep_scheduler_and_classic_invalidation_independent() {
        let frame = |id, epoch, cursor| {
            let mut body = Vec::new();
            number(&mut body, 1, id);
            number(&mut body, 2, epoch);
            number(&mut body, 3, cursor);
            let mut frame = Vec::new();
            blob(&mut frame, 11, &body);
            frame
        };
        let hints = ChangeHints::default();
        for n in [8, 10, 9] { hints.record(&frame(4, 7, n), "/root", 4).unwrap(); }
        assert!(hints.take().full);
        let (ordinary, watermark) = hints.take_walk_hints();
        assert!(ordinary.is_empty());
        assert_eq!(watermark, Some((7, 10)));
        hints.record(&frame(4, 7, 11), "/root", 4).unwrap();
        assert!(hints.take_stamps().full);
        assert!(hints.take().full);
        // A well-formed frame for another task stays quiet (D01).
        hints.record(&frame(5, 7, 9), "/root", 4).unwrap();
        assert!(hints.take_walk_hints().0.is_empty());
        assert!(hints.take_walk_hints().1.is_none());
        for bad in [frame(4, 0, 9), vec![90, 1, 8]] {
            hints.record(&bad, "/root", 4).unwrap();
            assert!(hints.take_walk_hints().0.full);
        }
        hints.record(&frame(4, 7, 12), "/root", 4).unwrap();
        hints.record(&frame(4, 8, 13), "/root", 4).unwrap();
        assert!(hints.take_walk_hints().0.full);
        hints.record(&frame(4, 8, 14), "/root", 4).unwrap();
        hints.rescan();
        assert!(hints.take_walk_hints().0.full);
    }

    fn notice(root: &str, ops: u64, paths: &[&str]) -> Vec<u8> {
        let mut body = Vec::new();
        number(&mut body, 1, ops);
        for path in paths {
            let mut record = Vec::new();
            blob(&mut record, 2, path.as_bytes());
            let mut item = Vec::new();
            blob(&mut item, 1, &record);
            blob(&mut body, 2, &item);
        }
        let mut msg = Vec::new();
        blob(&mut msg, 7, &body);
        let _ = root;
        msg
    }
    #[test]
    fn adopted_shared_connection_survives_restart_and_keeps_task_ops() {
        let dir=tempfile::tempdir().unwrap();let path=dir.path().join("connection.json");
        let hints=ChangeHints::for_task(&path,"task-binding").unwrap();let ops=hints.operation_id().unwrap();
        hints.adopt_connection(71).unwrap();
        let restored=ChangeHints::for_task(&path,"task-binding").unwrap();
        assert_eq!((restored.connection_id().unwrap(),restored.operation_id().unwrap()),(71,ops));
    }

    #[test]
    fn task_connection_id_survives_reconnect_and_restart_but_not_identity_changes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("connection.json");
        let hints = ChangeHints::for_task(&path, "uid/host/root/task").unwrap();
        let original = hints.connection_id().unwrap();
        let ops = hints.operation_id().unwrap();
        assert_eq!(hints.clone().operation_id().unwrap(), ops);
        assert_eq!(ChangeHints::for_task(&path, "uid/host/root/task").unwrap().operation_id().unwrap(), ops);
        assert_eq!(hints.clone().connection_id().unwrap(), original);
        assert_eq!(ChangeHints::for_task(&path, "uid/host/root/task").unwrap().connection_id().unwrap(), original);
        assert_ne!(ChangeHints::for_task(&path, "other-user/host/root/task").unwrap().connection_id().unwrap(), original);
    }

    #[test]
    fn legacy_connection_file_keeps_id_when_adding_durable_subscription_hash() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("connection.json");
        std::fs::write(&path, serde_json::to_vec(&(crate::sync::remote::digest(b"task"), 71u64)).unwrap()).unwrap();
        let hints = ChangeHints::for_task(&path, "task").unwrap();
        assert_eq!(hints.connection_id().unwrap(), 71);
        let ops = hints.operation_id().unwrap();
        let restored = ChangeHints::for_task(&path, "task").unwrap();
        assert_eq!((restored.connection_id().unwrap(), restored.operation_id().unwrap()), (71, ops));
    }

    #[test]
    fn fix026_d01_foreign_task_frames_stay_quiet_and_keep_watermarks() {
        let frame = |id, epoch, cursor| {
            let mut body = Vec::new();
            number(&mut body, 1, id);
            number(&mut body, 2, epoch);
            number(&mut body, 3, cursor);
            let mut frame = Vec::new();
            blob(&mut frame, 11, &body);
            frame
        };
        let hints = ChangeHints::default();
        // A legal cursor notice for another task must not rescan this one.
        hints.record(&frame(5, 7, 9), "/root", 4).unwrap();
        assert!(hints.take().is_empty());
        assert!(hints.take_walk_hints().0.is_empty());
        assert!(hints.take_walk_hints().1.is_none());
        assert_eq!(hints.revision(), 0, "foreign frames must not bump the revision");
        // The task's own frames keep their full scheduling semantics.
        hints.record(&frame(4, 7, 9), "/root", 4).unwrap();
        assert!(hints.take().full);
        let (ordinary, watermark) = hints.take_walk_hints();
        assert!(ordinary.is_empty());
        assert_eq!(watermark, Some((7, 9)));
        // Zero epoch or cursor stays a malformed frame that conservatively rescans.
        for bad in [frame(5, 0, 9), frame(5, 7, 0)] {
            hints.record(&bad, "/root", 4).unwrap();
            assert!(hints.take_walk_hints().0.full, "zero epoch/cursor must stay conservative");
        }
        // Foreign id with zero epoch/cursor: malformed regardless of the task.
        hints.record(&frame(5, 0, 0), "/root", 4).unwrap();
        assert!(hints.take_walk_hints().0.full);
        hints.record(&frame(4, 7, 12), "/root", 4).unwrap();
        hints.record(&frame(4, 8, 13), "/root", 4).unwrap();
        assert!(hints.take_walk_hints().0.full);
    }

    #[test]
    fn fix026_d01_record_event_full_for_root_ancestor_and_internal_bad_names() {
        let hints = ChangeHints::default();
        // The filesystem root and ancestors of the task root are full rescans.
        hints.record(&notice("/root", 9, &["/", "/roo", "/root/x"]), "/root", 9).unwrap();
        let changes = hints.take();
        assert!(changes.full, "root and ancestor changes must request a full rescan");
        assert_eq!(changes.paths, BTreeSet::from(["x".into()]));
        assert!(hints.take_stamps().full);
        // A path inside the root that fails checked_path (backslash filename)
        // must also request a full rescan instead of being silently dropped.
        let hints = ChangeHints::default();
        hints.record(&notice("/root", 9, &["/root/bad\\name", "/root/ok"]), "/root", 9).unwrap();
        let changes = hints.take();
        assert!(changes.full, "an invalid internal name must rescan conservatively");
        assert_eq!(changes.paths, BTreeSet::from(["ok".into()]));
        // A prefix-similar foreign root stays ignored, not a rescan.
        let hints = ChangeHints::default();
        hints.record(&notice("/root", 9, &["/rooted/x", "/root/../escape", "/other"]), "/root", 9).unwrap();
        let changes = hints.take();
        assert!(!changes.full, "foreign and escaping paths stay ignored without a rescan");
        assert!(changes.paths.is_empty());
    }

    #[test]
    fn new_outer_event_hints_schedule_a_verified_rescan() {
        let hints = ChangeHints::default();
        let mut frame = Vec::new();
        blob(&mut frame, 42, b"future hint");
        hints.record(&frame, "/root", 9).unwrap();
        assert!(hints.take().full);
        assert!(hints.take_stamps().full);
        hints.record(b"\x4a\x00", "/root", 9).unwrap();
        assert!(hints.take().is_empty(), "known heartbeat stays quiet");
    }
    #[test]
    fn notifications_are_scoped_bounded_hints_and_heartbeats_are_quiet() {
        let hints = ChangeHints::default();
        hints
            .record(
                &notice(
                    "/root",
                    9,
                    &["/root/a/x", "/root/b/y", "/other/x", "/root/../escape"],
                ),
                "/root",
                9,
            )
            .unwrap();
        hints.record(b"\x4a\x00", "/root", 9).unwrap();
        let changed = hints.take();
        assert_eq!(
            changed.paths,
            std::collections::BTreeSet::from(["a/x".into(), "b/y".into()])
        );
        assert!(!changed.full);
        assert!(hints.take().is_empty());
        hints
            .record(&notice("/root", 8, &["/root/foreign"]), "/root", 9)
            .unwrap();
        assert!(hints.take().is_empty());
        for i in 0..300 {
            hints
                .record(&notice("/root", 9, &[&format!("/root/{i}")]), "/root", 9)
                .unwrap();
        }
        let changed = hints.take();
        assert!(changed.full);
        assert!(changed.paths.len() <= 256);
    }

    #[test]
    fn notifications_use_known_path_fields_and_rescan_for_unknown_events() {
        let mut body = Vec::new();
        number(&mut body, 1, 9);
        for (kind, fields) in [
            (1, &[(2, "/root/created"), (15, "/root/unrelated")][..]),
            (2, &[(1, "/root/modified")][..]),
            (3, &[(1, "/root/removed")][..]),
            (4, &[(1, "/root/old"), (2, "/root/new")][..]),
            (5, &[(1, "/root/unknown")][..]),
        ] {
            let mut record = Vec::new();
            for (field, path) in fields {
                blob(&mut record, *field, path.as_bytes());
            }
            let mut item = Vec::new();
            blob(&mut item, kind, &record);
            blob(&mut body, 2, &item);
        }
        let mut frame = Vec::new();
        blob(&mut frame, 7, &body);
        let hints = ChangeHints::default();
        hints.record(&frame, "/root", 9).unwrap();
        let changes = hints.take();
        assert_eq!(changes.paths, ["created", "modified", "removed", "old", "new"].into_iter().map(String::from).collect());
        assert!(changes.full);
        assert_eq!(hints.take_stamps().paths, changes.paths);
    }

    fn event_notice(item: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        number(&mut body, 1, 9);
        blob(&mut body, 2, item);
        let mut frame = Vec::new();
        blob(&mut frame, 7, &body);
        frame
    }

    #[test]
    fn review_fix_notifications_tolerate_scalar_metadata() {
        let mut record = Vec::new();
        blob(&mut record, 2, b"/root/created");
        let mut item = Vec::new();
        blob(&mut item, 1, &record);
        number(&mut item, 10, 42);
        // Fixed64 and fixed32 metadata fields.
        item.extend_from_slice(&[0x59, 1, 2, 3, 4, 5, 6, 7, 8]);
        item.extend_from_slice(&[0x65, 1, 2, 3, 4]);
        let hints = ChangeHints::default();
        hints.record(&event_notice(&item), "/root", 9).unwrap();
        let changes = hints.take();
        assert!(!changes.full);
        assert_eq!(changes.paths, BTreeSet::from(["created".into()]));
        let stamps = hints.take_stamps();
        assert!(!stamps.full);
        assert_eq!(stamps.paths, changes.paths);
    }

    #[test]
    fn review_fix_notifications_rescan_unknown_nested_metadata_and_conflicting_variants() {
        for extra_kind in [1, 2, 10] {
            let mut record = Vec::new();
            blob(&mut record, 2, b"/root/created");
            let mut item = Vec::new();
            blob(&mut item, 1, &record);
            blob(&mut item, extra_kind, b"");
            let hints = ChangeHints::default();
            hints.record(&event_notice(&item), "/root", 9).unwrap();
            assert!(hints.take().full, "extra event field {extra_kind}");
            assert!(hints.take_stamps().full);
        }
    }

    #[test]
    fn review_fix_notifications_rescan_oversized_root_paths() {
        let path = format!("/root/{}", "x".repeat(4100));
        let hints = ChangeHints::default();
        hints
            .record(&notice("/root", 9, &[&path]), "/root", 9)
            .unwrap();
        let changes = hints.take();
        assert!(changes.full);
        assert!(changes.paths.is_empty());
        assert!(hints.take_stamps().full);
    }

    #[test]
    fn review_fix_notifications_ignore_oversized_foreign_and_publication_paths() {
        let foreign = format!("/other/{}", "x".repeat(4100));
        let artifact = format!(
            "/root/.fnsync-publish-{}/{}",
            "a".repeat(64),
            "x".repeat(4100)
        );
        let hints = ChangeHints::default();
        hints
            .record(&notice("/root", 9, &[&foreign, &artifact]), "/root", 9)
            .unwrap();
        assert!(hints.take().is_empty());
        assert!(hints.take_stamps().is_empty());
    }

    #[test]
    fn notifications_reject_malformed_and_hide_publication_artifacts() {
        let hints = ChangeHints::default();
        assert!(hints.record(b"\x3a\x01", "/root", 9).is_err());
        let artifact = format!("/root/.fnsync-publish-{}/owner-test", "a".repeat(64));
        hints
            .record(
                &notice(
                    "/root",
                    9,
                    &[&artifact, "/rooted/foreign", "/root/a/../escape"],
                ),
                "/root",
                9,
            )
            .unwrap();
        assert!(hints.take().is_empty());
        let mut unknown = Vec::new();
        number(&mut unknown, 1, 9);
        let mut frame = Vec::new();
        blob(&mut frame, 7, &unknown);
        hints.record(&frame, "/root", 9).unwrap();
        assert!(hints.take().full);
        assert!(hints.take_stamps().full);
        assert!(hints.take_stamps().is_empty());
    }

    fn shape(data: &[u8], depth: usize, fixture: &str) -> serde_json::Value {
        if depth > 6 {
            return serde_json::json!({"bytes":data.len()});
        }
        let Ok(fields) = Fields::parse(data) else {
            return if std::str::from_utf8(data).is_ok_and(|s| s.contains(fixture)) {
                serde_json::json!({"fixture_path":String::from_utf8_lossy(data)})
            } else {
                serde_json::json!({"bytes":data.len()})
            };
        };
        serde_json::Value::Array(
            fields
                .0
                .into_iter()
                .map(|(tag, value)| match value {
                    Value::Number(n) => serde_json::json!({"tag":tag,"number":n}),
                    Value::Bytes(b) => {
                        serde_json::json!({"tag":tag,"value":shape(b,depth+1,fixture)})
                    }
                    Value::Fixed => serde_json::json!({"tag":tag,"fixed":true}),
                })
                .collect(),
        )
    }

    #[test]
    fn live_nas_expired_delete_approval_keeps_session() {
        use crate::{model::{Filter, Mode}, sync::{nas_remote::NasRemote, remote::RemoteFs, runner::Runner}};
        let Ok(root) = std::env::var("FNSYNC_DIRECTORY_TEST_ROOT") else { return; };
        let id: u64 = std::env::var("FNSYNC_DIRECTORY_TEST_ACCOUNT").unwrap().parse().unwrap();
        let settings: serde_json::Value = serde_json::from_slice(
            &std::fs::read(crate::session::state_path("settings.json")).unwrap(),
        ).unwrap();
        let saved = settings["accounts"].as_array().unwrap().iter()
            .find(|account| account["id"].as_u64() == Some(id)).unwrap();
        let account: crate::session::Account = serde_json::from_value(saved.clone()).unwrap();
        let login = AccountAuth::for_account(&account).login().unwrap();
        let mut parent = SyncClient::connect(login.clone(), root.clone()).unwrap();
        let sub = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        let local = tempfile::tempdir().unwrap();
        parent.mkdir(&sub).unwrap();
        let result = (|| -> Result<(), String> {
            let client = SyncClient::connect(login, sub.clone())?;
            let connid = client.connid;
            let mut remote = NasRemote::new(client, Filter::default());
            let local_root = local.path().join("local");
            let mut runner = Runner::new(&local_root, &local.path().join("state"), remote.identity(), Mode::TwoWay, Filter::default())?;
            for n in 0..6 {
                std::fs::write(local_root.join(format!("file-{n}")), b"base").map_err(|e| e.to_string())?;
            }
            let initial = runner.run(&mut remote)?;
            if initial.uploaded != 6 || initial.failed != 0 {
                return Err(format!("initial fixture upload failed: {:?}", initial.errors));
            }
            for n in 0..6 {
                std::fs::remove_file(local_root.join(format!("file-{n}"))).map_err(|e| e.to_string())?;
            }
            let blocked = runner.run(&mut remote)?;
            let plan = blocked.blocked_remote_deletes.ok_or("six removals did not trigger the guard")?;
            for n in 0..6 {
                std::fs::write(local_root.join(format!("file-{n}")), b"base").map_err(|e| e.to_string())?;
            }
            std::fs::write(local_root.join("new.txt"), b"next round").map_err(|e| e.to_string())?;
            runner.approve_remote_deletes_once(plan.plan_id);
            let checked = std::cell::Cell::new(false);
            let expired = runner.run_with_checked(&mut remote, || checked.set(true))?;
            if !expired.stale_remote_delete_approval || !checked.get()
                || expired.uploaded != 0 || expired.deleted != 0
                || expired.blocked_remote_deletes.is_some()
                || !expired.errors.iter().any(|error| error.contains("删除计划已过期"))
            {
                return Err("expired approval did not pause ordinary operations as a policy outcome".into());
            }
            if remote.needs_reconnect() || remote.client.connid != connid || remote.scan_all()?.len() != 6 {
                return Err("expired approval changed the session or NAS fixture".into());
            }
            let next = runner.run(&mut remote)?;
            if next.stale_remote_delete_approval || next.uploaded != 1 || next.deleted != 0 || next.failed != 0
                || remote.needs_reconnect() || remote.client.connid != connid
                || remote.scan_all()?.len() != 7
            {
                return Err(format!("next round failed to recover with the same session: {:?}", next.errors));
            }
            Ok(())
        })();
        let cleanup = parent.cleanup_acceptance_root(&sub);
        assert!(result.is_ok() && cleanup.is_ok(), "verification: {result:?}; cleanup: {cleanup:?}");
        assert!(!parent.list_at(&root).unwrap().iter().any(|entry| entry.name == sub.rsplit('/').next().unwrap()));
        println!("Expired approval kept the NAS session, paused ordinary operations and allowed the next round; fixture cleanup verified");
    }

    #[test]
    fn live_nas_change_notification_witness() {
        let Ok(root) = std::env::var("FNSYNC_NOTIFY_TEST_ROOT") else {
            return;
        };
        let id: u64 = std::env::var("FNSYNC_NOTIFY_TEST_ACCOUNT")
            .unwrap()
            .parse()
            .unwrap();
        let settings: serde_json::Value = serde_json::from_slice(
            &std::fs::read(crate::session::state_path("settings.json")).unwrap(),
        )
        .unwrap();
        let saved = settings["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"].as_u64() == Some(id))
            .unwrap();
        let account: crate::session::Account = serde_json::from_value(saved.clone()).unwrap();
        let login = AccountAuth::for_account(&account).login().unwrap();
        let observer = SyncClient::connect(login.clone(), root.clone()).unwrap();
        let mut writer = SyncClient::connect(login, root.clone()).unwrap();
        let sub = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        writer.mkdir(&sub).unwrap();
        let path = format!("{sub}/notice.txt");
        writer.upload_new(&path, b"notice", 1).unwrap();
        let before = writer.file_stamp(&path, 6).unwrap();
        writer.upload_update(&path, b"edited", 2, &before).unwrap();
        let renamed = writer
            .login
            .account
            .call(
                "file.rename",
                serde_json::json!({"path":path.trim_start_matches('/'),"newName":"renamed.txt"}),
                false,
            )
            .unwrap();
        assert!(
            renamed.is_ok(),
            "rename fixture rejected: {:?}",
            renamed.errno
        );
        let path = format!("{sub}/renamed.txt");
        let current = writer.file_stamp(&path, 6).unwrap();
        writer.remove(&path, &current).unwrap();
        writer.cleanup_acceptance_root(&sub).unwrap();
        std::thread::sleep(Duration::from_secs(3));
        let hints = observer.changes();
        let scheduled = hints.take();
        let invalidated = hints.take_stamps();
        let relative = sub.strip_prefix(&format!("{root}/")).unwrap();
        assert!(
            scheduled.full || scheduled.paths.iter().any(|p| p.starts_with(relative)),
            "observed NAS events did not reach scheduler"
        );
        assert_eq!(
            scheduled.paths, invalidated.paths,
            "scheduler must not consume stamp invalidation"
        );
        assert!(hints.take().is_empty());
        let observed = observer.event.observed.lock().unwrap();
        for frame in observed.iter() {
            println!("notify witness: {}", shape(frame, 0, &sub));
        }
        println!("notify observer ops: {}", observer.ops);
        assert!(
            observed
                .iter()
                .any(|f| f.windows(sub.len()).any(|w| w == sub.as_bytes())),
            "no fixture change notification received"
        );
    }

    #[test]
    fn live_nas_case_only_rename_witness() {
        let Ok(root) = std::env::var("FNSYNC_NOTIFY_TEST_ROOT") else {
            return;
        };
        let id: u64 = std::env::var("FNSYNC_NOTIFY_TEST_ACCOUNT")
            .unwrap()
            .parse()
            .unwrap();
        let settings: serde_json::Value = serde_json::from_slice(
            &std::fs::read(crate::session::state_path("settings.json")).unwrap(),
        )
        .unwrap();
        let saved = settings["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"].as_u64() == Some(id))
            .unwrap();
        let account: crate::session::Account = serde_json::from_value(saved.clone()).unwrap();
        let login = AccountAuth::for_account(&account).login().unwrap();
        let mut writer = SyncClient::connect(login, root.clone()).unwrap();
        let sub = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        writer.mkdir(&sub).unwrap();

        let content = b"case-only rename fixture; content must survive";
        let directory = format!("{sub}/Music");
        let directory_file = format!("{directory}/track.txt");
        let file = format!("{sub}/Report.txt");
        let setup = (|| -> Result<(), String> {
            writer.mkdir(&directory)?;
            writer.upload_new(&directory_file, content, 1)?;
            writer.upload_new(&file, content, 1)?;
            Ok(())
        })();
        let before_file = if setup.is_ok() {
            raw_files(&writer, &sub).and_then(|items| {
                items
                    .into_iter()
                    .find(|item| item["name"] == "Report.txt")
                    .ok_or_else(|| "Report.txt missing from raw listing before rename".into())
            })
        } else {
            Err("fixture setup failed before raw listing".into())
        };
        let directory_result = if let Err(error) = setup.as_ref() {
            Err(error.clone())
        } else {
            (|| -> Result<(), String> {
                rename_rpc(&writer, &directory, "music")?;
                let after = writer.list_at(&sub)?;
                if after.iter().any(|entry| entry.name == "Music")
                    || !after.iter().any(|entry| entry.name == "music" && entry.is_dir)
                {
                    return Err("目录大小写改名后，父目录未精确显示 music 且只保留新名".into());
                }
                let moved_file = format!("{sub}/music/track.txt");
                if writer.download(&moved_file)? != content {
                    return Err("目录大小写改名后子文件内容不一致".into());
                }
                Ok(())
            })()
        };

        let file_result = if let Err(error) = setup.as_ref() {
            Err(error.clone())
        } else {
            (|| -> Result<(), String> {
                rename_rpc(&writer, &file, "report.txt")?;
                let after = writer.list_at(&sub)?;
                if after.iter().any(|entry| entry.name == "Report.txt")
                    || !after.iter().any(|entry| entry.name == "report.txt" && !entry.is_dir)
                {
                    return Err("文件大小写改名后，父目录未精确显示 report.txt 且只保留新名".into());
                }
                if writer.download(&format!("{sub}/report.txt"))? != content {
                    return Err("文件大小写改名后内容不一致".into());
                }
                let after_file = raw_files(&writer, &sub)?
                    .into_iter()
                    .find(|item| item["name"] == "report.txt")
                    .ok_or("case-only renamed file missing from raw listing")?;
                let before_file = before_file.as_ref().map_err(|error| error.clone())?;
                let identity_keys = ["id", "fid", "fileId", "file_id", "inode", "uuid", "objectId", "object_id"];
                let before_fields = before_file.as_object();
                let after_fields = after_file.as_object();
                let before_ids = before_fields
                    .map(|fields| fields.iter().filter(|(key, _)| identity_keys.contains(&key.as_str()))
                        .map(|(key, value)| (key.clone(), value.clone())).collect::<serde_json::Map<_, _>>())
                    .unwrap_or_default();
                let after_ids = after_fields
                    .map(|fields| fields.iter().filter(|(key, _)| identity_keys.contains(&key.as_str()))
                        .map(|(key, value)| (key.clone(), value.clone())).collect::<serde_json::Map<_, _>>())
                    .unwrap_or_default();
                let stable_id_unchanged = !before_ids.is_empty() && before_ids == after_ids;
                println!("NAS file listing fields before={:?}, after={:?}; stable-ID candidates before={before_ids:?}, after={after_ids:?}, unchanged={stable_id_unchanged}",
                    before_fields.map(|fields| fields.keys().cloned().collect::<Vec<_>>()),
                    after_fields.map(|fields| fields.keys().cloned().collect::<Vec<_>>()));
                Ok(())
            })()
        };

        let cleanup = writer.cleanup_acceptance_root(&sub);
        cleanup.unwrap_or_else(|error| panic!("case-only rename fixture cleanup failed: {error}"));
        setup.unwrap_or_else(|error| panic!("case-only rename fixture setup failed: {error}"));
        assert!(
            directory_result.is_ok(),
            "directory case-only rename failed: {:?}",
            directory_result.err()
        );
        assert!(
            file_result.is_ok(),
            "file case-only rename failed: {:?}",
            file_result.err()
        );
        println!("NAS case-only rename verified: Music -> music, Report.txt -> report.txt; contents survived; fixture cleaned");
        let remaining = writer.list_at(&root).unwrap();
        assert!(
            !remaining
                .iter()
                .any(|entry| entry.name == sub.rsplit('/').next().unwrap()),
            "case-only rename fixture remained after cleanup"
        );
    }

    #[test]
    fn live_nas_case_collision_rename_preserves_both_if_names_coexist() {
        let Ok(root) = std::env::var("FNSYNC_NOTIFY_TEST_ROOT") else {
            return;
        };
        let id: u64 = std::env::var("FNSYNC_NOTIFY_TEST_ACCOUNT")
            .unwrap()
            .parse()
            .unwrap();
        let settings: serde_json::Value = serde_json::from_slice(
            &std::fs::read(crate::session::state_path("settings.json")).unwrap(),
        )
        .unwrap();
        let saved = settings["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"].as_u64() == Some(id))
            .unwrap();
        let account: crate::session::Account = serde_json::from_value(saved.clone()).unwrap();
        let login = AccountAuth::for_account(&account).login().unwrap();
        let mut writer = SyncClient::connect(login, root.clone()).unwrap();
        let sub = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        writer.mkdir(&sub).unwrap();

        let upper_path = format!("{sub}/A.txt");
        let lower_path = format!("{sub}/a.txt");
        let upper_bytes = b"upper-case fixture";
        let lower_bytes = b"lower-case fixture";
        let setup = (|| -> Result<(), String> {
            writer.upload_new(&upper_path, upper_bytes, 1)?;
            writer.upload_new(&lower_path, lower_bytes, 1)?;
            Ok(())
        })();

        let result = if let Err(error) = setup.as_ref() {
            Err(format!("NAS would not create both case variants: {error}"))
        } else {
            (|| -> Result<(), String> {
                let before = writer.list_at(&sub)?;
                let has_both = before.iter().any(|entry| entry.name == "A.txt")
                    && before.iter().any(|entry| entry.name == "a.txt");
                if !has_both {
                    return Err("NAS listing did not retain both A.txt and a.txt".into());
                }
                if writer.download(&upper_path)? != upper_bytes
                    || writer.download(&lower_path)? != lower_bytes
                {
                    return Err("case-variant fixtures were not independently readable before rename".into());
                }

                let rename_result = rename_rpc(&writer, &upper_path, "a.txt");
                let after = writer.list_at(&sub)?;
                let still_both = after.iter().any(|entry| entry.name == "A.txt")
                    && after.iter().any(|entry| entry.name == "a.txt");
                if !still_both {
                    return Err(format!(
                        "rename to an existing case-compatible target did not preserve both names; rpc={rename_result:?}, names={:?}",
                        after.iter().map(|entry| &entry.name).collect::<Vec<_>>()
                    ));
                }
                if writer.download(&upper_path)? != upper_bytes
                    || writer.download(&lower_path)? != lower_bytes
                {
                    return Err("rename to a case-compatible target changed one fixture's bytes".into());
                }
                println!("NAS case-collision rename response: {rename_result:?}; both entries and contents remained distinct");
                Ok(())
            })()
        };

        let cleanup = writer.cleanup_acceptance_root(&sub);
        cleanup.unwrap_or_else(|error| panic!("case-collision fixture cleanup failed: {error}"));
        if let Err(error) = setup {
            println!("NAS could not host both case variants; target-collision rename remains untested: {error}");
            return;
        }
        result.unwrap_or_else(|error| panic!("case-collision verification failed: {error}"));
        let remaining = writer.list_at(&root).unwrap();
        assert!(
            !remaining
                .iter()
                .any(|entry| entry.name == sub.rsplit('/').next().unwrap()),
            "case-collision fixture remained after cleanup"
        );
    }

    #[test]
    fn live_nas_unicode_canonical_name_behavior_witness() {
        let Ok(root) = std::env::var("FNSYNC_NOTIFY_TEST_ROOT") else {
            return;
        };
        let id: u64 = std::env::var("FNSYNC_NOTIFY_TEST_ACCOUNT")
            .unwrap()
            .parse()
            .unwrap();
        let settings: serde_json::Value = serde_json::from_slice(
            &std::fs::read(crate::session::state_path("settings.json")).unwrap(),
        )
        .unwrap();
        let saved = settings["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"].as_u64() == Some(id))
            .unwrap();
        let account: crate::session::Account = serde_json::from_value(saved.clone()).unwrap();
        let login = AccountAuth::for_account(&account).login().unwrap();
        let mut writer = SyncClient::connect(login, root.clone()).unwrap();
        let sub = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        writer.mkdir(&sub).unwrap();

        let nfc = format!("{sub}/caf\u{00e9}.txt");
        let nfd = format!("{sub}/cafe\u{0301}.txt");
        let nfc_bytes = b"NFC canonical fixture";
        let nfd_bytes = b"NFD canonical fixture";
        let first = writer.upload_new(&nfc, nfc_bytes, 1);
        let second = if first.is_ok() {
            writer.upload_new(&nfd, nfd_bytes, 1)
        } else {
            Err("NFC fixture could not be created".into())
        };
        let result = (|| -> Result<(), String> {
            first.as_ref().map_err(|error| error.clone())?;
            let entries = writer.list_at(&sub)?;
            let names: Vec<_> = entries.iter().map(|entry| entry.name.clone()).collect();
            println!("NAS Unicode canonical listing: {:?}; second_create={:?}", names, second);
            if second.is_ok() {
                if !entries.iter().any(|entry| entry.name == format!("caf\u{00e9}.txt"))
                    || !entries.iter().any(|entry| entry.name == format!("cafe\u{0301}.txt"))
                {
                    return Err("NAS accepted both Unicode forms but listing did not preserve both exact names".into());
                }
                if writer.download(&nfc)? != nfc_bytes || writer.download(&nfd)? != nfd_bytes {
                    return Err("Unicode canonical fixtures were not independently readable".into());
                }
                let rename_result = rename_rpc(&writer, &nfc, "cafe\u{0301}.txt");
                let after = writer.list_at(&sub)?;
                let both_remain = after.iter().any(|entry| entry.name == format!("caf\u{00e9}.txt"))
                    && after.iter().any(|entry| entry.name == format!("cafe\u{0301}.txt"));
                println!("NAS Unicode canonical collision rename response: {rename_result:?}; both_remain={both_remain}");
                if !both_remain {
                    return Err("Unicode canonical collision rename did not preserve both names".into());
                }
            } else {
                println!("NAS rejected the second Unicode canonical variant; collision is enforced by the server");
            }
            Ok(())
        })();

        let cleanup = writer.cleanup_acceptance_root(&sub);
        cleanup.unwrap_or_else(|error| panic!("Unicode fixture cleanup failed: {error}"));
        result.unwrap_or_else(|error| panic!("Unicode canonical behavior verification failed: {error}"));
        let remaining = writer.list_at(&root).unwrap();
        assert!(
            !remaining
                .iter()
                .any(|entry| entry.name == sub.rsplit('/').next().unwrap()),
            "Unicode fixture remained after cleanup"
        );
    }
}
