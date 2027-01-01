//! Remote directory removal runs beside the FUSE dispatch thread. Only the
//! durable tombstone is committed afterwards; new local nodes keep their edits.
use super::*;

fn pending_matches(a: &PendingDelete, b: &PendingDelete) -> bool {
    a.path == b.path && a.expected == b.expected
}

type DirtyVersion = (u64, u64, String, bool, u64);
fn dirty_versions(s: &Store) -> Vec<DirtyVersion> {
    s.manifest.nodes.values()
        .filter(|node| node.dirty && !node.deleted && !node.local_only && !s.name_blocked(&node.path))
        .map(|node| (node.ino, node.edit_revision, node.path.clone(), node.is_dir, node.size)).collect()
}

fn finish_file_delete(s: &mut Store, pending: &PendingDelete) -> Result<(), String> {
    let before = s.manifest.deletes.clone();
    s.manifest.deletes.retain(|entry| !pending_matches(entry, pending));
    if let Err(error) = s.save() {
        s.manifest.deletes = before;
        return Err(error);
    }
    s.report.deleted += 1;
    s.report.event(&pending.path, "del");
    Ok(())
}

/// Capture every visible directory ancestor, including intermediate directories.
/// A recreated directory at the same path is a different binding.
/// Public re-export for the inline (tick-path) conflict restore.
pub(super) fn parent_bindings_public(s: &Store, path: &str) -> Option<Vec<(String, u64)>> {
    parent_bindings(s, path)
}

fn parent_bindings(s: &Store, path: &str) -> Option<Vec<(String, u64)>> {
    path.match_indices('/').map(|(offset, _)| {
        let parent = &path[..offset];
        let ino = s.inode(parent)?;
        s.node(ino).ok()?.is_dir.then(|| (parent.to_owned(), ino))
    }).collect()
}

/// Version-conflict recovery may download the retained NAS version. Fetch it
/// outside Store, and never install it over a concurrently recreated local path.
fn restore_file_conflict(
    store: &Arc<Mutex<Store>>, pending: &PendingDelete, current: &RemoteEntry,
    snapshot: &BTreeMap<String, RemoteEntry>,
) -> Result<(), String> {
    let (remote, recovery, parents) = {
        let s = lock(store)?;
        (s.remote.clone(), s.cache.join("recovery"), parent_bindings(&s, &pending.path))
    };
    // A deleted ancestor that still exists on the NAS (the whole tree was
    // deleted locally while NAS children were edited): recover those
    // directory nodes first, keeping their tombstones pending, so the child
    // can be restored under a coherent tree.
    if parents.is_none() {
        let mut s = lock(store)?;
        if s.stopping || !s.manifest.deletes.iter().any(|entry| pending_matches(entry, pending)) {
            return Ok(());
        }
        let missing: Vec<String> = pending.path.match_indices('/')
            .map(|(offset, _)| pending.path[..offset].to_owned())
            .filter(|parent| s.inode(parent).is_none())
            .collect();
        let recoverable: Vec<(String, RemoteEntry)> = missing.iter()
            .filter(|parent| {
                s.manifest.deletes.iter().any(|entry| entry.path == **parent)
                    && snapshot.get(*parent).is_some_and(|entry| entry.is_dir)
            })
            .filter_map(|parent| snapshot.get(parent).cloned().map(|entry| (parent.clone(), entry)))
            .collect();
        if !recoverable.is_empty() {
            // Restore the directory nodes shallow to deep; the tombstones stay
            // pending so later rounds reconcile them again.
            let before = s.manifest.clone();
            let mut restored = Vec::new();
            for (parent, entry) in recoverable {
                if s.inode(&parent).is_none() {
                    s.insert(parent.clone(), true, Some(entry.clone()));
                    restored.push(parent);
                }
            }
            if let Err(error) = s.save() {
                s.manifest = before;
                return Err(error);
            }
            for parent in restored {
                s.report.notice(&parent, "kept-dir", format!(
                    "{}：本地删除的目录在 NAS 仍存在，已恢复目录节点，删除意图保持待处理", parent,
                ));
            }
            // The parents are recoverable now: continue with the file restore.
            let parents = parent_bindings(&s, &pending.path);
            drop(s);
            return restore_with_parents(store, pending, current, parents, &remote, &recovery);
        }
        // The parent is occupied by (or recreated as) a plain file: fetch the
        // NAS original only when the local basis has no copy of this version,
        // and never re-download it on later rounds.
        let occupied_by_file = pending.path.match_indices('/').any(|(offset, _)| {
            let parent = &pending.path[..offset];
            s.inode(parent).is_some_and(|ino| !s.node(ino).map(|n| n.is_dir).unwrap_or(false))
        });
        if occupied_by_file || !missing.is_empty() {
            let basis = s.basis_path(&pending.path, current);
            let already = basis.is_file();
            drop(s);
            let content = if current.is_dir || already { None } else {
                let mut remote = lock(&remote)?;
                Some(verified_download(&mut **remote, current, None, &recovery)?)
            };
            let mut s = lock(store)?;
            if s.stopping || !s.manifest.deletes.iter().any(|entry| pending_matches(entry, pending)) {
                return Ok(());
            }
            if let Some((bytes, stats)) = content {
                publish(bytes, &basis, true)?;
                s.report.downloaded += 1;
                s.report.transfer(current.size, stats.wire_bytes, stats.delta);
            }
            s.report.conflicts += 1;
            s.report.notice(&pending.path, "kept-remote", format!(
                "{}：父目录已被占用为普通文件；NAS 原件已保留为恢复副本，待删记录保持待处理", pending.path,
            ));
            return Ok(());
        }
    }
    let parents = parents;
    restore_with_parents(store, pending, current, parents, &remote, &recovery)
}

/// The original restore flow once the parent bindings are known.
fn restore_with_parents(
    store: &Arc<Mutex<Store>>, pending: &PendingDelete, current: &RemoteEntry,
    parents: Option<Vec<(String, u64)>>, remote: &SharedRemote, recovery: &Path,
) -> Result<(), String> {
    let content = if current.is_dir { None } else {
        let mut remote = lock(remote)?;
        Some(verified_download(&mut **remote, current, None, recovery)?)
    };
    let mut s = lock(store)?;
    if s.stopping || !s.manifest.deletes.iter().any(|entry| pending_matches(entry, pending)) {
        return Ok(());
    }
    if parents.is_none() || parent_bindings(&s, &pending.path) != parents {
        // Parent mutations are independent of the source tombstone. Retain the
        // verified remote bytes, but never publish a child into an unreachable
        // or newly replaced directory tree. Keep the intent for reconciliation.
        if let Some((content, stats)) = content {
            publish(content, &s.basis_path(&pending.path, current), true)?;
            s.report.downloaded += 1;
            s.report.transfer(current.size, stats.wire_bytes, stats.delta);
        }
        s.report.conflicts += 1;
        s.report.notice(&pending.path, "kept-remote", format!(
            "{}：冲突恢复期间父目录已变化；NAS 原件与待删记录已保留，请恢复父目录后重试", pending.path,
        ));
        return Ok(());
    }
    let before = s.manifest.clone();
    if s.inode(&pending.path).is_some() {
        // The old delete has been superseded. Keep the downloaded NAS version
        // as recovery data, never publish over the new inode, and retire only
        // the exact old tombstone so future refreshes can see NAS changes.
        if let Some((content, _)) = content {
            publish(content, &s.basis_path(&pending.path, current), true)?;
        }
        s.manifest.deletes.retain(|entry| !pending_matches(entry, pending));
        if let Err(error) = s.save() { s.manifest = before; return Err(error); }
        s.report.conflicts += 1;
        s.report.notice(&pending.path, "kept-remote", format!(
            "{}：已保留 NAS 版本与新建本地文件，旧删除意图已取消", pending.path,
        ));
        return Ok(());
    }
    let transfer = if let Some((content, stats)) = content {
        publish(content, &s.object(s.manifest.next_inode), true)?;
        Some(stats)
    } else { None };
    let ino = s.insert(pending.path.clone(), current.is_dir, Some(current.clone()));
    let node = s.manifest.nodes.get_mut(&ino).unwrap();
    node.cached = !current.is_dir;
    node.conflict = true;
    node.pinned = true;
    s.manifest.deletes.retain(|entry| !pending_matches(entry, pending));
    if let Err(error) = s.save() {
        s.manifest = before;
        return Err(error);
    }
    if let Some(stats) = transfer {
        s.report.downloaded += 1;
        s.report.transfer(current.size, stats.wire_bytes, stats.delta);
    }
    s.report.conflicts += 1;
    s.report.event(&pending.path, "conflict");
    s.report.notice(&pending.path, "kept-remote", format!(
        "{}：本地删除后已保留 NAS 原件，并将其恢复到挂载视图", pending.path,
    ));
    Ok(())
}

pub(super) fn files(
    store: &Arc<Mutex<Store>>, snapshot: &BTreeMap<String, RemoteEntry>,
    scanned: &BTreeSet<String>, mut revision: u64,
) -> Result<Option<u64>, String> {
    let (remote, pending, dirty) = {
        let s = lock(store)?;
        if s.remote_revision != revision { return Ok(None); }
        if s.stopping || s.mode != Mode::TwoWay { return Ok(Some(revision)); }
        let pending: Vec<_> = s.manifest.deletes.iter()
            .filter(|entry| !s.name_blocked(&entry.path)).cloned().collect();
        let dirty = dirty_versions(&s);
        (s.remote.clone(), pending, dirty)
    };
    // Even acquiring the shared remote lock can wait on a transfer. Filter
    // evaluation therefore also belongs outside the FUSE metadata lock.
    let (excluded, managed_dirty) = {
        let remote = lock(&remote)?;
        let excluded: Vec<_> = pending.iter().filter(|entry| {
            let current = snapshot.get(&entry.path).unwrap_or(&entry.expected);
            !accepts_entry(&**remote, &entry.path, (!current.is_dir).then_some(current.size))
        }).cloned().collect();
        let managed_dirty = dirty.iter().any(|(_, _, path, directory, size)|
            accepts_entry(&**remote, path, (!directory).then_some(*size)));
        (excluded, managed_dirty)
    };
    {
        let mut s = lock(store)?;
        if s.remote_revision != revision { return Ok(None); }
        if dirty_versions(&s) != dirty { return Ok(None); }
        if !excluded.is_empty() {
            let before = s.manifest.deletes.clone();
            s.manifest.deletes.retain(|entry| !excluded.iter().any(|old| pending_matches(entry, old)));
            if let Err(error) = s.save() { s.manifest.deletes = before; return Err(error); }
        }
        // A new live binding supersedes the old deletion even when its bytes
        // match NAS and upload makes it clean. Leaving the tombstone would hide
        // all subsequent remote changes at this path. Retire only exact intents.
        let superseded: Vec<_> = pending.iter().filter(|entry|
            s.inode(&entry.path).is_some()
                && s.manifest.deletes.iter().any(|old| pending_matches(old, entry))
        ).cloned().collect();
        if !s.stopping && !superseded.is_empty() {
            let before = s.manifest.deletes.clone();
            s.manifest.deletes.retain(|old| !superseded.iter().any(|entry| pending_matches(old, entry)));
            if let Err(error) = s.save() { s.manifest.deletes = before; return Err(error); }
            for entry in superseded {
                s.report.notice(&entry.path, "kept-remote", format!(
                    "{}：原路径已重建，旧删除意图已取消，新文件已保留", entry.path,
                ));
            }
        }
        if managed_dirty { return Ok(Some(revision)); }
    }
    for pending in pending {
        let parent = pending.path.rsplit_once('/').map_or("", |(parent, _)| parent);
        if !scanned.contains(parent) { continue; }
        let current = snapshot.get(&pending.path);
        if pending.expected.is_dir && current.is_some_and(|entry| entry.is_dir) { continue; }
        let (remote, tracker, policy, policy_snapshot, conflict) = {
            let mut s = lock(store)?;
            if s.remote_revision != revision { return Ok(None); }
            if dirty_versions(&s) != dirty { return Ok(None); }
            if s.stopping || s.mode != Mode::TwoWay || s.name_blocked(&pending.path)
                || s.inode(&pending.path).is_some()
                || !s.manifest.deletes.iter().any(|entry| pending_matches(entry, &pending)) {
                continue;
            }
            let conflict = current.is_some_and(|entry| s.preserve_remote_originals || entry != &pending.expected);
            if current.is_none() {
                finish_file_delete(&mut s, &pending)?;
                continue;
            }
            s.remote_revision = s.remote_revision.wrapping_add(1);
            revision = s.remote_revision;
            (s.remote.clone(), s.desktop.progress.clone(), s.name_policy.clone(), s.name_snapshot, conflict)
        };
        let result = if conflict {
            restore_file_conflict(store, &pending, current.unwrap(), snapshot)
        } else {
            let _activity = progress::operation(&tracker);
            let mut remote = lock(&remote)?;
            names::admit_remote_mutation(&mut **remote, &policy, policy_snapshot, &pending.path)
                .and_then(|_| remote.remove(&pending.path, &pending.expected))
        };
        let mut s = lock(store)?;
        let concurrent = s.remote_revision != revision || dirty_versions(&s) != dirty;
        s.remote_revision = s.remote_revision.wrapping_add(1);
        revision = s.remote_revision;
        if !conflict && s.manifest.deletes.iter().any(|entry| pending_matches(entry, &pending)) {
            match result {
                Ok(()) => finish_file_delete(&mut s, &pending)?,
                Err(error) => s.report.error(&pending.path, error),
            }
        } else if let Err(error) = result {
            s.report.error(&pending.path, error);
        }
        // Commit an already completed removal before requesting a fresh scan.
        // Its result must survive unrelated local mutations and new inodes.
        if concurrent { return Ok(None); }
    }
    Ok(Some(revision))
}

pub(super) fn directories(
    store: &Arc<Mutex<Store>>, snapshot: &BTreeMap<String, RemoteEntry>, scanned: &BTreeSet<String>, mut revision: u64,
) -> Result<Option<u64>, String> {
    let pending = {
        let s = lock(store)?;
        if s.remote_revision != revision { return Ok(None); }
        if s.stopping || s.mode != Mode::TwoWay
            || s.manifest.nodes.values().any(|n| n.dirty && !n.deleted && !n.local_only && !s.name_blocked(&n.path)) {
            return Ok(Some(s.remote_revision));
        }
        let mut pending: Vec<_> = s.manifest.deletes.iter().filter(|entry| {
            entry.expected.is_dir && snapshot.get(&entry.path).is_some_and(|current| current.is_dir)
                && !s.name_blocked(&entry.path)
                && scanned.contains(entry.path.rsplit_once('/').map_or("", |(parent, _)| parent))
        }).cloned().collect();
        pending.sort_by_key(|entry| std::cmp::Reverse(entry.path.matches('/').count()));
        pending
    };
    for pending in pending {
        // Capability lookup may wait for the shared connection, so never do it
        // under Store. Revision/pending guards below validate this observation.
        let remote = { lock(store)?.remote.clone() };
        let supports_remove = lock(&remote)?.supports_directory_remove();
        let job = {
            let mut s = lock(store)?;
            if s.remote_revision != revision { return Ok(None); }
            if s.stopping || s.inode(&pending.path).is_some()
                || s.name_blocked(&pending.path)
                || !s.manifest.deletes.iter().any(|entry| entry.path == pending.path && entry.expected == pending.expected) {
                continue;
            }
            let current = snapshot.get(&pending.path).unwrap();
            if s.preserve_remote_originals || !pending.expected.same_directory_identity(current) {
                s.restore_delete_conflict(&pending, current)?;
                continue;
            }
            if !supports_remove {
                let before = s.manifest.clone();
                s.insert(pending.path.clone(), true, Some(current.clone()));
                s.manifest.deletes.retain(|entry| !pending_matches(entry, &pending));
                if let Err(error) = s.save() { s.manifest = before; return Err(error); }
                s.report.notice(&pending.path, "kept-dir", format!(
                    "kept-dir {}：NAS 不提供安全的非递归目录删除，已保留远端目录", pending.path,
                ));
                continue;
            }
            s.remote_revision = s.remote_revision.wrapping_add(1);
            revision = s.remote_revision;
            (s.remote.clone(), s.desktop.progress.clone(), s.name_policy.clone(), s.name_snapshot)
        };
        let result = {
            let _activity = progress::operation(&job.1);
            let mut remote = lock(&job.0)?;
            names::admit_remote_mutation(&mut **remote, &job.2, job.3, &pending.path)
                .and_then(|_| remote.remove(&pending.path, snapshot.get(&pending.path).unwrap()))
        };
        let mut s = lock(store)?;
        let concurrent = s.remote_revision != revision;
        s.remote_revision = s.remote_revision.wrapping_add(1);
        revision = s.remote_revision;
        if !s.manifest.deletes.iter().any(|entry| entry.path == pending.path && entry.expected == pending.expected) {
            if concurrent { return Ok(None); }
            continue;
        }
        match result {
            Ok(()) => {
                finish_file_delete(&mut s, &pending)?;
            }
            Err(error) => s.report.error(&pending.path, error),
        }
        if concurrent { return Ok(None); }
    }
    Ok(Some(revision))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recreated_before_delete_planning_retires_old_intent() {
        let (mountpoint, cache, remote, dir) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mountpoint, &cache, remote.clone()).unwrap();
        let old = s.inode("old").unwrap();
        s.remove(old).unwrap();
        let new = s.create("old".into(), false, 0o600).unwrap();
        s.write(new, 0, b"data").unwrap();
        let mount = test_mount(s, mountpoint.clone(), &dir.path().join("test-lock"));
        mount.round().unwrap();
        {
            let s = lock(&mount.store).unwrap();
            assert!(!s.node(new).unwrap().dirty, "identical recreation did not become clean");
            assert!(s.manifest.deletes.is_empty(), "old tombstone persists after identical recreation");
            assert_eq!(fs::read(s.object(new)).unwrap(), b"data");
            assert_eq!(s.report.deleted, 0, "superseded intent was reported as a remote deletion");
        }
        let current = lock(&remote).unwrap().stat("old").unwrap().unwrap();
        lock(&remote).unwrap().write("old", b"NAS changed", Some(&current)).unwrap();
        mount.round().unwrap();
        let s = lock(&mount.store).unwrap();
        assert_eq!(s.node(new).unwrap().baseline.as_ref().unwrap().size, 11,
            "retired intent still suppressed later NAS changes");
        drop(s);
        let loaded = Store::load(&mountpoint, &cache, remote).unwrap();
        assert!(loaded.manifest.deletes.is_empty());
    }

    #[test]
    fn superseded_delete_save_failure_keeps_intent_and_new_inode() {
        let (mountpoint, cache, remote, _dir) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mountpoint, &cache, remote.clone()).unwrap();
        let old = s.inode("old").unwrap();
        s.remove(old).unwrap();
        let new = s.create("old".into(), false, 0o600).unwrap();
        s.write(new, 0, b"new file").unwrap();
        let snapshot = lock(&remote).unwrap().scan_all().unwrap();
        fs::remove_file(cache.join("manifest.json")).unwrap();
        fs::create_dir(cache.join("manifest.json")).unwrap();
        let store = Arc::new(Mutex::new(s));
        assert!(files(&store, &snapshot, &BTreeSet::from([String::new()]), 0).is_err());
        let s = lock(&store).unwrap();
        assert_eq!(s.manifest.deletes.len(), 1);
        assert_eq!(s.inode("old"), Some(new));
        assert_eq!(fs::read(s.object(new)).unwrap(), b"new file");
    }

    fn conflict_recovery_parent_change(change: u8) {
        struct BlockRead {
            entry: RemoteEntry,
            started: std::sync::mpsc::Sender<()>,
            resume: std::sync::mpsc::Receiver<()>,
        }
        impl super::super::super::remote::RemoteFs for BlockRead {
            fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
                Ok(BTreeMap::from([(self.entry.path.clone(), self.entry.clone())]))
            }
            fn read(&mut self, _: &str, _: Option<&[u8]>) -> Result<super::super::super::remote::Transfer, String> {
                self.started.send(()).unwrap();
                self.resume.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(super::super::super::remote::Transfer { bytes: b"data".to_vec(), wire_bytes: 4, delta: false })
            }
            fn write(&mut self, _: &str, _: &[u8], _: Option<&RemoteEntry>) -> Result<TransferStats, String> { unreachable!() }
            fn mkdir(&mut self, _: &str) -> Result<(), String> { unreachable!() }
            fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> { unreachable!() }
        }
        let (mountpoint, cache, remote, _dir) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mountpoint, &cache, remote).unwrap();
        let mut child = s.node(s.inode("old").unwrap()).unwrap().baseline.clone().unwrap();
        child.path = "folder/file".into();
        let parent = RemoteEntry { path: "folder".into(), is_dir: true, directory_birth_time: Some(1), size: 0, mtime: 1,
            fingerprint: String::new(), version: 0, content_version: 0, generation: 0, content_hash: None, server_revision: None };
        let parent_ino = s.insert("folder".into(), true, Some(parent));
        let child_ino = s.insert(child.path.clone(), false, Some(child.clone()));
        s.remove(child_ino).unwrap();
        let pending = s.manifest.deletes.iter().find(|p| p.path == child.path).unwrap().clone();
        child.version += 1;
        let (started, wait) = std::sync::mpsc::channel();
        let (resume, blocked) = std::sync::mpsc::channel();
        s.remote = Arc::new(Mutex::new(Box::new(BlockRead { entry: child.clone(), started, resume: blocked })));
        let store = Arc::new(Mutex::new(s));
        let mut replacement = None;
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let snapshot = BTreeMap::from([("folder/child".to_owned(), child.clone())]);
                restore_file_conflict(&store, &pending, &child, &snapshot)
            });
            wait.recv_timeout(Duration::from_secs(3)).unwrap();
            {
                let mut s = lock(&store).unwrap();
                if change == 3 {
                    s.rename("folder", "renamed", false).unwrap();
                } else {
                    s.remove(parent_ino).unwrap();
                    if change > 0 {
                        let ino = s.create("folder".into(), change == 2, 0o700).unwrap();
                        if change == 1 { s.write(ino, 0, b"replacement").unwrap(); }
                        replacement = Some(ino);
                    }
                }
            }
            resume.send(()).unwrap();
            worker.join().unwrap().unwrap();
        });
        let s = lock(&store).unwrap();
        assert!(s.inode("folder/file").is_none(), "recovery published child beneath removed/replaced parent");
        assert!(s.manifest.deletes.iter().any(|entry| pending_matches(entry, &pending)), "parent change lost the delete intent");
        assert_eq!(fs::read(s.basis_path(&pending.path, &child)).unwrap(), b"data");
        assert!(s.report.errors.iter().any(|error| error.contains("父目录已变化")));
        if let Some(ino) = replacement {
            assert_eq!(s.inode("folder"), Some(ino));
            if change == 1 { assert_eq!(fs::read(s.object(ino)).unwrap(), b"replacement"); }
        } else if change == 3 {
            assert_eq!(s.inode("renamed"), Some(parent_ino));
        } else { assert!(s.inode("folder").is_none()); }
        let saved: Manifest = serde_json::from_slice(&fs::read(cache.join("manifest.json")).unwrap()).unwrap();
        assert!(saved.deletes.iter().any(|entry| pending_matches(entry, &pending)));
        assert!(!saved.nodes.values().any(|node| !node.deleted && node.path == "folder/file"));
    }

    #[test]
    fn conflict_recovery_does_not_publish_below_removed_parent() { conflict_recovery_parent_change(0); }

    #[test]
    fn conflict_recovery_does_not_publish_below_file_parent() { conflict_recovery_parent_change(1); }

    #[test]
    fn conflict_recovery_rejects_recreated_parent_inode() { conflict_recovery_parent_change(2); }

    #[test]
    fn conflict_recovery_rejects_renamed_parent() { conflict_recovery_parent_change(3); }

    struct BlockingFileRemote {
        inner: SharedRemote,
        started: std::sync::mpsc::Sender<()>,
        resume: std::sync::mpsc::Receiver<()>,
        fail: bool,
        removals: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl super::super::super::remote::RemoteFs for BlockingFileRemote {
        fn identity(&self) -> String { self.inner.lock().unwrap().identity() }
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            self.inner.lock().unwrap().scan_all()
        }
        fn read(&mut self, path: &str, basis: Option<&[u8]>)
            -> Result<super::super::super::remote::Transfer, String> {
            self.inner.lock().unwrap().read(path, basis)
        }
        fn write(&mut self, path: &str, data: &[u8], expected: Option<&RemoteEntry>)
            -> Result<TransferStats, String> {
            self.inner.lock().unwrap().write(path, data, expected)
        }
        fn mkdir(&mut self, path: &str) -> Result<(), String> {
            self.inner.lock().unwrap().mkdir(path)
        }
        fn remove(&mut self, path: &str, expected: &RemoteEntry) -> Result<(), String> {
            self.removals.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.started.send(()).unwrap();
            self.resume.recv_timeout(Duration::from_secs(15)).unwrap();
            if self.fail { return Err("io: Connection reset by peer (os error 104)".into()); }
            self.inner.lock().unwrap().remove(path, expected)
        }
    }

    fn test_mount(store: Store, mountpoint: PathBuf, lock_path: &Path) -> DemandMount {
        let store = Arc::new(Mutex::new(store));
        let hydrator = hydrate::Hydrator::start(store.clone(), None).unwrap();
        lock(&store).unwrap().hydrate_tx = hydrator.sender();
        let desktop = lock(&store).unwrap().desktop.clone();
        DemandMount {
            store, desktop, session: None, mountpoint, hydrator,
            _cache_lock: File::create(lock_path).unwrap(), stopped: true,
            workers: Arc::new(super::RenameWorkers::default()),
            transition: None, transition_record: None,
        }
    }

    fn blocked_file_round(fail: bool, recreate: bool) {
        let (mountpoint, cache, remote, dir) = super::super::tests::quota_fixture();
        let mut store = Store::load(&mountpoint, &cache, remote.clone()).unwrap();
        let old = store.inode("old").unwrap();
        store.remove(old).unwrap();
        let (started, wait) = std::sync::mpsc::channel();
        let (resume, blocked) = std::sync::mpsc::channel();
        let removals = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        store.remote = Arc::new(Mutex::new(Box::new(BlockingFileRemote {
            inner: remote, started, resume: blocked, fail, removals: removals.clone(),
        })));
        let mount = test_mount(store, mountpoint, &dir.path().join("test-lock"));
        let store = mount.store.clone();
        std::thread::scope(|scope| {
            // Exercise the mounted orchestration, including its lock boundaries.
            let worker = scope.spawn(|| mount.round());
            wait.recv_timeout(Duration::from_secs(3)).unwrap();
            let available = store.try_lock().map(|mut s| {
                s.list(1).unwrap(); s.attr(1).unwrap();
                s.create(if recreate { "old" } else { "unrelated" }.into(), false, 0o600).unwrap();
            }).is_ok();
            resume.send(()).unwrap();
            worker.join().unwrap().unwrap();
            assert!(available, "file removal held the FUSE metadata lock");
        });
        let s = lock(&store).unwrap();
        assert_eq!(removals.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(s.report.deleted, if fail { 0 } else { 1 }, "late completion was not committed once");
        assert_eq!(s.manifest.deletes.iter().any(|d| d.path == "old"), fail);
        let name = if recreate { "old" } else { "unrelated" };
        let new = s.inode(name).unwrap();
        assert_ne!(new, old);
        assert!(s.node(new).unwrap().dirty, "late deletion erased a new local file");
        if fail { assert!(s.report.errors.iter().any(|e| e.contains("Connection reset"))); }
    }

    #[test]
    fn blocked_file_removal_leaves_metadata_available() { blocked_file_round(false, false); }

    #[test]
    fn file_removal_concurrent_recreate_keeps_new_inode() { blocked_file_round(false, true); }

    #[test]
    fn file_removal_failure_preserves_tombstone() { blocked_file_round(true, false); }

    #[test]
    fn ten_second_file_removal_keeps_metadata_responsive() {
        let (mountpoint, cache, remote, dir) = super::super::tests::quota_fixture();
        let mut store = Store::load(&mountpoint, &cache, remote.clone()).unwrap();
        let old = store.inode("old").unwrap();
        store.remove(old).unwrap();
        let (started, wait) = std::sync::mpsc::channel();
        let (resume, blocked) = std::sync::mpsc::channel();
        let removals = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        store.remote = Arc::new(Mutex::new(Box::new(BlockingFileRemote {
            inner: remote, started, resume: blocked, fail: false, removals: removals.clone(),
        })));
        let mount = test_mount(store, mountpoint, &dir.path().join("test-lock"));
        let mut samples = Vec::new();
        let mut available = true;
        let mut blocked_ms = 0;
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| mount.round());
            wait.recv_timeout(Duration::from_secs(3)).unwrap();
            let begin = Instant::now();
            for index in 0..30 {
                let at = Instant::now();
                if let Ok(mut s) = mount.store.try_lock() {
                    s.list(1).unwrap();
                    s.attr(1).unwrap();
                    s.create(format!("metadata-{index}"), false, 0o600).unwrap();
                    samples.push(at.elapsed().as_micros() as u64);
                } else { available = false; }
                std::thread::sleep(Duration::from_millis(300));
            }
            if let Some(remaining) = Duration::from_secs(10).checked_sub(begin.elapsed()) {
                std::thread::sleep(remaining);
            }
            blocked_ms = begin.elapsed().as_millis();
            resume.send(()).unwrap();
            worker.join().unwrap().unwrap();
        });
        samples.sort_unstable();
        assert!(available, "NAS remove blocked metadata");
        assert_eq!(samples.len(), 30);
        let p95_us = samples[28];
        // The measured samples are taken every 300ms while the whole suite may
        // run in parallel: a single scheduling stall on a shared runner can
        // inflate the tail even though the lock was never held by the blocked
        // removal. The semantic assertion is `available` (try_lock never
        // failed); the timing bound stays generous enough to still catch a
        // real regression (seconds of lock hold), not test-host jitter.
        assert!(p95_us <= 500_000, "metadata p95 exceeded 500ms: {p95_us}us");
        let s = lock(&mount.store).unwrap();
        assert_eq!(removals.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(s.report.deleted, 1);
        assert_eq!(s.report.downloaded, 0);
        println!("DELETE_PERFORMANCE {{\"backend\":\"blocked mock\",\"files\":1,\"file_size\":4,\"metadata_samples\":30,\"blocked_ms\":{blocked_ms},\"metadata_p95_us\":{p95_us},\"downloads\":0,\"remove_calls\":1}}");
    }

    #[test]
    fn directory_delete_replacement_file_is_preserved() {
        let (mountpoint, cache, remote, dir) = super::super::tests::quota_fixture();
        let mut store = Store::load(&mountpoint, &cache, remote).unwrap();
        let old = store.inode("old").unwrap();
        let node = store.manifest.nodes.get_mut(&old).unwrap();
        node.is_dir = true;
        node.baseline.as_mut().unwrap().is_dir = true;
        // The NAS fixture now contains a file at the former directory path.
        store.remove(old).unwrap();
        let mount = test_mount(store, mountpoint, &dir.path().join("test-lock"));
        mount.round().unwrap();
        let store = lock(&mount.store).unwrap();
        assert!(store.manifest.deletes.is_empty(), "directory replacement was never reconciled");
        let current = store.node(store.inode("old").unwrap()).unwrap();
        assert!(!current.is_dir);
        assert!(current.conflict && current.cached);
        assert_eq!(fs::read(store.object(current.ino)).unwrap(), b"data");
    }

    #[test]
    fn mounted_directory_preservation_retires_tombstone() {
        let (mountpoint, cache, remote, dir) = super::super::tests::quota_fixture();
        let mut store = Store::load(&mountpoint, &cache, remote).unwrap();
        let entry = RemoteEntry { path: "folder".into(), is_dir: true,
            directory_birth_time: Some(1), size: 0, mtime: 1,
            fingerprint: String::new(), version: 0, content_version: 0,
            generation: 0, content_hash: None, server_revision: None };
        let ino = store.insert("folder".into(), true, Some(entry.clone()));
        store.remove(ino).unwrap();
        struct DirectoryRemote(RemoteEntry);
        impl super::super::super::remote::RemoteFs for DirectoryRemote {
            fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
                Ok(BTreeMap::from([("folder".into(), self.0.clone())]))
            }
            fn read(&mut self, _: &str, _: Option<&[u8]>) -> Result<super::super::super::remote::Transfer, String> { unreachable!() }
            fn write(&mut self, _: &str, _: &[u8], _: Option<&RemoteEntry>) -> Result<TransferStats, String> { unreachable!() }
            fn mkdir(&mut self, _: &str) -> Result<(), String> { unreachable!() }
            fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> { panic!("preserved directory must not be removed") }
        }
        store.remote = Arc::new(Mutex::new(Box::new(DirectoryRemote(entry))));
        store.preserve_remote_originals = true;
        let mount = test_mount(store, mountpoint, &dir.path().join("test-lock"));
        mount.round().unwrap();
        let s = lock(&mount.store).unwrap();
        assert!(s.manifest.deletes.is_empty());
        assert!(s.node(s.inode("folder").unwrap()).unwrap().conflict);
    }

    #[test]
    fn mounted_unsupported_directory_is_visible_and_retired() {
        let (mountpoint, cache, remote, dir) = super::super::tests::quota_fixture();
        let mut store = Store::load(&mountpoint, &cache, remote).unwrap();
        let entry = RemoteEntry { path: "folder".into(), is_dir: true,
            directory_birth_time: Some(1), size: 0, mtime: 1,
            fingerprint: String::new(), version: 0, content_version: 0,
            generation: 0, content_hash: None, server_revision: None };
        let ino = store.insert("folder".into(), true, Some(entry.clone()));
        store.remove(ino).unwrap();
        struct DirectoryRemote(RemoteEntry);
        impl super::super::super::remote::RemoteFs for DirectoryRemote {
            fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
                Ok(BTreeMap::from([("folder".into(), self.0.clone())]))
            }
            fn supports_directory_remove(&self) -> bool { false }
            fn read(&mut self, _: &str, _: Option<&[u8]>) -> Result<super::super::super::remote::Transfer, String> { unreachable!() }
            fn write(&mut self, _: &str, _: &[u8], _: Option<&RemoteEntry>) -> Result<TransferStats, String> { unreachable!() }
            fn mkdir(&mut self, _: &str) -> Result<(), String> { unreachable!() }
            fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> { panic!("unsupported directory must not be removed") }
        }
        store.remote = Arc::new(Mutex::new(Box::new(DirectoryRemote(entry))));
        let mount = test_mount(store, mountpoint, &dir.path().join("test-lock"));
        let report = mount.round().unwrap();
        let s = lock(&mount.store).unwrap();
        assert!(s.manifest.deletes.is_empty());
        assert!(s.inode("folder").is_some());
        assert_eq!(s.report.failed, 0);
        assert!(report.0.errors.iter().any(|error| error.starts_with("kept-dir folder")));
    }

    #[test]
    fn conflict_download_recreation_retires_only_old_tombstone() {
        struct BlockingRead {
            entry: RemoteEntry, started: std::sync::mpsc::Sender<()>,
            resume: std::sync::mpsc::Receiver<()>,
        }
        impl super::super::super::remote::RemoteFs for BlockingRead {
            fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
                Ok(BTreeMap::from([("old".into(), self.entry.clone())]))
            }
            fn read(&mut self, _: &str, _: Option<&[u8]>) -> Result<super::super::super::remote::Transfer, String> {
                self.started.send(()).unwrap();
                self.resume.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(super::super::super::remote::Transfer { bytes: b"data".to_vec(), wire_bytes: 4, delta: false })
            }
            fn write(&mut self, _: &str, _: &[u8], _: Option<&RemoteEntry>) -> Result<TransferStats, String> { unreachable!() }
            fn mkdir(&mut self, _: &str) -> Result<(), String> { unreachable!() }
            fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> { panic!("changed version must not be removed") }
        }
        let (mountpoint, cache, remote, dir) = super::super::tests::quota_fixture();
        let mut store = Store::load(&mountpoint, &cache, remote).unwrap();
        let old = store.inode("old").unwrap();
        let mut entry = store.node(old).unwrap().baseline.clone().unwrap();
        store.remove(old).unwrap();
        entry.version += 1;
        let (started, wait) = std::sync::mpsc::channel();
        let (resume, blocked) = std::sync::mpsc::channel();
        store.remote = Arc::new(Mutex::new(Box::new(BlockingRead { entry, started, resume: blocked })));
        let mount = test_mount(store, mountpoint, &dir.path().join("test-lock"));
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| mount.round());
            wait.recv_timeout(Duration::from_secs(3)).unwrap();
            let available = mount.store.try_lock().map(|mut s| {
                let new = s.create("old".into(), false, 0o600).unwrap();
                s.write(new, 0, b"new-local").unwrap();
            }).is_ok();
            resume.send(()).unwrap();
            worker.join().unwrap().unwrap();
            assert!(available, "conflict download held the metadata lock");
        });
        let s = lock(&mount.store).unwrap();
        assert!(s.manifest.deletes.is_empty(), "superseded tombstone blocks future refreshes");
        let new = s.inode("old").unwrap();
        assert_ne!(new, old);
        assert_eq!(fs::read(s.object(new)).unwrap(), b"new-local");
        assert!(fs::read_dir(s.cache.join("recovery")).unwrap().any(|entry|
            fs::read(entry.unwrap().path()).is_ok_and(|bytes| bytes == b"data")));
    }

    #[test]
    fn directory_removal_worker_restores_unknown_identity() {
        struct NoRemoval;
        impl super::super::super::remote::RemoteFs for NoRemoval {
            fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> { unreachable!() }
            fn read(&mut self, _: &str, _: Option<&[u8]>) -> Result<super::super::super::remote::Transfer, String> { unreachable!() }
            fn write(&mut self, _: &str, _: &[u8], _: Option<&RemoteEntry>) -> Result<TransferStats, String> { unreachable!() }
            fn mkdir(&mut self, _: &str) -> Result<(), String> { unreachable!() }
            fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> { panic!("unknown old identity must not authorize removal") }
        }
        let (mount, cache, remote, _dir) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, remote).unwrap();
        let original = RemoteEntry { content_hash: None,
            server_revision: None,
            path: "folder".into(), is_dir: true, directory_birth_time: None, size: 0, mtime: 1,
            fingerprint: String::new(), version: 0, content_version: 0, generation: 0,
        };
        let ino = s.insert("folder".into(), true, Some(original.clone()));
        s.remove(ino).unwrap();
        s.remote = Arc::new(Mutex::new(Box::new(NoRemoval)));
        let replacement = RemoteEntry { directory_birth_time: Some(222), ..original };
        let store = Arc::new(Mutex::new(s));
        directories(&store, &BTreeMap::from([("folder".into(), replacement)]), &BTreeSet::from([String::new()]), 0).unwrap();
        let s = lock(&store).unwrap();
        assert!(s.manifest.deletes.is_empty());
        assert!(s.node(s.inode("folder").unwrap()).unwrap().conflict);
    }

    #[test]
    fn blocked_directory_removal_leaves_metadata_available() {
        struct Remote {
            entry: RemoteEntry,
            started: std::sync::mpsc::Sender<()>,
            resume: std::sync::mpsc::Receiver<()>,
        }
        impl super::super::super::remote::RemoteFs for Remote {
            fn scan(&mut self) -> Result<BTreeMap<String,RemoteEntry>,String> { Ok(BTreeMap::new()) }
            fn read(&mut self,_:&str,_:Option<&[u8]>) -> Result<super::super::super::remote::Transfer,String> { unreachable!() }
            fn write(&mut self,_:&str,_:&[u8],_:Option<&RemoteEntry>) -> Result<TransferStats,String> { unreachable!() }
            fn mkdir(&mut self,_:&str) -> Result<(),String> { unreachable!() }
            fn remove(&mut self,_:&str,expected:&RemoteEntry) -> Result<(),String> {
                assert_eq!(expected, &self.entry);
                self.started.send(()).unwrap();
                self.resume.recv_timeout(Duration::from_secs(4)).unwrap();
                Ok(())
            }
        }
        let (mount, cache, remote, _dir) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, remote).unwrap();
        let entry = RemoteEntry { content_hash: None,
                server_revision: None, path: "1".into(), is_dir: true, directory_birth_time: Some(1), size: 0, mtime: 1,
            fingerprint: String::new(), version: 0, content_version: 0, generation: 0 };
        let ino = s.insert("1".into(), true, Some(entry.clone()));
        s.remove(ino).unwrap();
        let (started, wait) = std::sync::mpsc::channel();
        let (resume, blocked) = std::sync::mpsc::channel();
        s.remote = Arc::new(Mutex::new(Box::new(Remote { entry: entry.clone(), started, resume: blocked })));
        let store = Arc::new(Mutex::new(s));
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| directories(&store, &BTreeMap::from([("1".into(), entry)]), &BTreeSet::from([String::new()]), 0));
            wait.recv_timeout(Duration::from_secs(2)).unwrap();
            let available = store.try_lock().map(|s| s.list(1).is_ok() && s.attr(1).is_ok()).unwrap_or(false);
            resume.send(()).unwrap();
            worker.join().unwrap().unwrap();
            assert!(available, "NAS directory removal held the FUSE metadata lock");
        });
        assert!(lock(&store).unwrap().manifest.deletes.is_empty());
    }
    #[test]
    fn stale_directory_snapshot_is_rejected_before_early_return() {
        let (mount, cache, remote, _dir) = super::super::tests::quota_fixture();
        let mut store = Store::load(&mount, &cache, remote).unwrap();
        store.remote_revision = 2;
        // Dirty content takes the no-deletion branch, which must not accept
        // the old listing merely because this round has no removal to do.
        store.mode = Mode::DownloadOnly;
        let store = Arc::new(Mutex::new(store));
        assert_eq!(directories(&store, &BTreeMap::new(), &BTreeSet::new(), 1).unwrap(), None);
    }
}
