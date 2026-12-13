//! Commit an observed remote tree and its cursor together; events never directly delete local data.
use super::*;
use crate::sync::client::feed::{changed_paths, next_cursor};

const FULL_INTERVAL: u64 = 30 * 60;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Record {
    fingerprint: String,
    epoch: u64,
    cursor: u64,
    full_at: u64,
    requires_full: bool,
    #[serde(default)]
    pending: bool,
    snapshot: BTreeMap<String, RemoteEntry>,
}

#[derive(Default)]
pub(super) struct Feed {
    pub record: Option<Record>,
    pub path: Option<PathBuf>,
    loaded: bool,
    disabled: bool,
}

impl Feed {
    pub fn require_reconcile(&mut self) -> Result<(), String> {
        if let Some(record) = &mut self.record {
            record.requires_full = true;
            // Retry persistence even if a previous attempt marked memory but failed on disk.
            if let Some(path) = &self.path { save(path, record)?; }
        }
        Ok(())
    }
}

fn save(path: &Path, record: &Record) -> Result<(), String> {
    let bytes = serde_json::to_vec(record).map_err(|e| e.to_string())?;
    super::super::runner::atomic_write(path, &bytes)
}

fn fingerprint(remote: &NasRemote) -> Result<String, String> {
    let config = serde_json::to_vec(&(remote.client.transfer_identity(), &remote.filter,
        remote.client.demand_mode, remote.names_enabled)).map_err(|e| e.to_string())?;
    Ok(super::super::remote::digest(&config))
}

fn within(path: &str, parent: &str) -> bool {
    parent.is_empty() || path == parent || path.strip_prefix(parent).is_some_and(|p| p.starts_with('/'))
}

/// Replace only a successfully listed directory level, preserving unchanged descendants.
fn replace_level(snapshot: &mut BTreeMap<String, RemoteEntry>, parent: &str,
    fresh: BTreeMap<String, RemoteEntry>) -> Vec<String> {
    let old_children: Vec<_> = snapshot.keys().filter(|path|
        path.rsplit_once('/').map_or("", |(p, _)| p) == parent).cloned().collect();
    for old in old_children {
        if !fresh.contains_key(&old) { snapshot.retain(|path, _| !within(path, &old)); }
    }
    let mut new_directories = Vec::new();
    for (path, entry) in fresh {
        if entry.is_dir && !snapshot.get(&path).is_some_and(|old| old.same_directory_identity(&entry)) {
            snapshot.retain(|p, _| !within(p, &path));
            new_directories.push(path.clone());
        } else if !entry.is_dir {
            snapshot.retain(|p, _| p == &path || !within(p, &path));
        }
        snapshot.insert(path, entry);
    }
    new_directories
}

pub(super) fn scan(remote: &mut NasRemote, startup: bool) -> Result<BTreeMap<String, RemoteEntry>, String> {
    remote.names_enabled = remote.client.name_policy_snapshot().enabled;
    let enabled = remote.feed.path.is_some() && !remote.feed.disabled
        && remote.client.server_info().settings.as_ref().is_some_and(|s| s.event_pull);
    if !enabled { return remote.scan_classic(startup); }
    let fingerprint = fingerprint(remote)?;
    if !remote.feed.loaded {
        remote.feed.loaded = true;
        if let Some(path) = &remote.feed.path {
            remote.feed.record = std::fs::read(path).ok().and_then(|bytes| serde_json::from_slice::<Record>(&bytes).ok());
        }
    }
    if remote.feed.record.as_ref().is_some_and(|r| r.fingerprint != fingerprint
        || r.snapshot.iter().any(|(path, entry)| path != &entry.path || !valid_observed_relative(path))) {
        remote.feed.record = None;
    }
    let initial = remote.feed.record.clone();
    let full = initial.as_ref().is_none_or(|r| r.requires_full || unix_time().saturating_sub(r.full_at) >= FULL_INTERVAL);
    let (epoch, cursor) = initial.as_ref().map_or((0, 0), |r| (r.epoch, r.cursor));
    let Some(mut reply) = remote.client.pull_changes(epoch, cursor, full)? else {
        remote.feed.disabled = true;
        return remote.scan_classic(startup);
    };
    let reset = full || reply.reset || reply.epoch != epoch;
    if !reset && reply.head == cursor && reply.events.is_empty() && !reply.more
        && initial.as_ref().is_some_and(|r| !r.pending) {
        return Ok(initial.unwrap().snapshot);
    }
    let mut record = if reset {
        // Anchor before a full scan: modifications during the walk are pulled next time.
        remote.stamps_dirty |= !remote.stamps.entries.is_empty();
        remote.stamps.entries.clear();
        let snapshot = remote.scan_classic(startup)?;
        Record { fingerprint, epoch: reply.epoch, cursor: reply.head, full_at: unix_time(),
            requires_full: false, pending: true, snapshot }
    } else {
        initial.expect("a non-full pull has a complete previous snapshot")
    };
    if reset {
        reply = remote.client.pull_changes(record.epoch, record.cursor, false)?
            .ok_or("服务端停止支持变化拉取")?;
    }
    {
        for page in 0..16 {
            if reply.reset || reply.epoch != record.epoch { remote.feed.require_reconcile()?; return Err("远端同步库变化，请重新观察".into()); }
            let cursor = match next_cursor(&reply, record.cursor) {
                Ok(cursor) => cursor, Err(error) => { remote.feed.require_reconcile()?; return Err(error); }
            };
            let root = remote.client.root().to_owned();
            if let Some(paths) = changed_paths(&reply, &root) {
                let mut parents = BTreeSet::new();
                for path in &paths {
                    parents.insert(path.rsplit_once('/').map_or("", |(p, _)| p).to_owned());
                    if record.snapshot.get(path).is_some_and(|entry| entry.is_dir) { parents.insert(path.clone()); }
                    let before = remote.stamps.entries.len();
                    remote.stamps.entries.retain(|p, _| !within(p, path));
                    remote.stamps_dirty |= remote.stamps.entries.len() != before;
                }
                for parent in parents {
                    if !parent.is_empty() {
                        match RemoteFs::stat(remote, &parent)? {
                            None => { record.snapshot.retain(|p, _| !within(p, &parent)); continue; }
                            Some(entry) if !entry.is_dir => {
                                record.snapshot.retain(|p, _| !within(p, &parent));
                                record.snapshot.insert(parent, entry);
                                continue;
                            }
                            _ => {}
                        }
                    }
                    let fresh = remote.scan_dirs_classic(&[parent.clone()])?;
                    for directory in replace_level(&mut record.snapshot, &parent, fresh) {
                        let mut entries = BTreeMap::new();
                        let mut seen = BTreeSet::new();
                        remote.walk(&directory, &mut entries, true, &mut seen, &[])?;
                        record.snapshot.extend(entries);
                    }
                }
            } else {
                // Unknown events are safe invalidations, not invented deletion operations.
                remote.stamps_dirty |= !remote.stamps.entries.is_empty();
                remote.stamps.entries.clear();
                record.snapshot = remote.scan_classic(false)?;
                record.full_at = unix_time();
            }
            record.cursor = cursor;
            record.pending = reply.more;
            if !reply.more || page == 15 { break; }
            reply = remote.client.pull_changes(record.epoch, record.cursor, false)?
                .ok_or("服务端停止支持变化拉取")?;
        }
    }
    if let Some(path) = &remote.feed.path { save(path, &record)?; }
    let snapshot = record.snapshot.clone();
    let pending = record.pending;
    remote.feed.record = Some(record);
    if pending { return Err("同步视图正在构建：远端事件积压，已保存续接位置".into()); }
    Ok(snapshot)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(path: &str, directory: bool) -> RemoteEntry {
        RemoteEntry { content_hash: None, path: path.into(), is_dir: directory, directory_birth_time: directory.then_some(9),
            server_revision: None, size: 1, mtime: 1, fingerprint: "known".into(),
            version: 1, content_version: 1, generation: 1 }
    }

    #[test]
    fn successful_level_keeps_unchanged_descendants_and_removes_only_proven_missing_children() {
        let mut snapshot = BTreeMap::from([("a".into(), file("a", true)),
            ("a/child".into(), file("a/child", false)), ("gone".into(), file("gone", true)),
            ("gone/child".into(), file("gone/child", false))]);
        let fresh = BTreeMap::from([("a".into(), file("a", true)), ("new".into(), file("new", true))]);
        assert_eq!(replace_level(&mut snapshot, "", fresh), ["new"]);
        assert!(snapshot.contains_key("a/child"));
        assert!(!snapshot.contains_key("gone/child"));
    }

    #[test]
    fn failed_fence_save_must_be_retried_before_any_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let record = Record { fingerprint: "task".into(), epoch: 1, cursor: 7,
            full_at: 1, requires_full: false, pending: false, snapshot: BTreeMap::new() };
        let mut feed = Feed { path: Some(dir.path().to_owned()), record: Some(record), ..Default::default() };
        assert!(feed.require_reconcile().is_err());
        assert!(feed.require_reconcile().is_err(), "a previous failed save cannot authorize mutation");
    }

    #[test]
    fn mutation_fence_and_cursor_snapshot_survive_restart_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("feed.json");
        let record = Record { fingerprint: "task".into(), epoch: u64::MAX, cursor: 7,
            full_at: 1, requires_full: false, pending: false, snapshot: BTreeMap::from([("a".into(), file("a", false))]) };
        save(&path, &record).unwrap();
        let mut feed = Feed { path: Some(path.clone()), record: Some(record), ..Default::default() };
        feed.require_reconcile().unwrap();
        let restored: Record = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert!(restored.requires_full);
        assert_eq!((restored.epoch, restored.cursor), (u64::MAX, 7));
        assert_eq!(restored.snapshot["a"].fingerprint, "known");
    }
}
