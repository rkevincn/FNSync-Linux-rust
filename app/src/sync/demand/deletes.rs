//! Remote directory removal runs beside the FUSE dispatch thread. Only the
//! durable tombstone is committed afterwards; new local nodes keep their edits.
use super::*;

pub(super) fn directories(
    store: &Arc<Mutex<Store>>, snapshot: &BTreeMap<String, RemoteEntry>, scanned: &BTreeSet<String>, mut revision: u64,
) -> Result<Option<u64>, String> {
    let pending = {
        let s = lock(store)?;
        if s.remote_revision != revision { return Ok(None); }
        if s.stopping || s.mode != Mode::TwoWay || s.preserve_remote_originals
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
        let job = {
            let mut s = lock(store)?;
            if s.remote_revision != revision { return Ok(None); }
            if s.stopping || s.inode(&pending.path).is_some()
                || s.name_blocked(&pending.path)
                || !s.manifest.deletes.iter().any(|entry| entry.path == pending.path && entry.expected == pending.expected) {
                continue;
            }
            let current = snapshot.get(&pending.path).unwrap();
            if !pending.expected.same_directory_identity(current) {
                s.restore_delete_conflict(&pending, current)?;
                continue;
            }
            s.remote_revision = s.remote_revision.wrapping_add(1);
            revision = s.remote_revision;
            (s.remote.clone(), s.desktop.progress.clone(), s.name_policy.clone(), s.name_snapshot)
        };
        let result = {
            let _activity = progress::operation(&job.1);
            let mut remote = lock(&job.0)?;
            if remote.supports_directory_remove() {
                names::admit_remote_mutation(&mut **remote, &job.2, job.3, &pending.path)
                    .and_then(|_| remote.remove(&pending.path, snapshot.get(&pending.path).unwrap()))
            } else { continue; }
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
                s.manifest.deletes.retain(|entry| entry.path != pending.path || entry.expected != pending.expected);
                s.report.deleted += 1;
                s.report.event(&pending.path, "del");
                s.save()?;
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
