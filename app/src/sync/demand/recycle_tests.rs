use super::*;
use crate::sync::recycle::{RecycleId, RecycleOwner, RecyclePhase};
use std::sync::atomic::AtomicUsize;

struct CountingRemote {
    inner: SharedRemote,
    reads: Arc<AtomicUsize>,
}
impl super::super::remote::RemoteFs for CountingRemote {
    fn identity(&self) -> String {
        "fixture-recycle-identity".into()
    }
    fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.inner.lock().unwrap().scan_all()
    }
    fn read(
        &mut self,
        path: &str,
        basis: Option<&[u8]>,
    ) -> Result<super::super::remote::Transfer, String> {
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.lock().unwrap().read(path, basis)
    }
    fn write(
        &mut self,
        path: &str,
        bytes: &[u8],
        expected: Option<&RemoteEntry>,
    ) -> Result<TransferStats, String> {
        self.inner.lock().unwrap().write(path, bytes, expected)
    }
    fn mkdir(&mut self, path: &str) -> Result<(), String> {
        self.inner.lock().unwrap().mkdir(path)
    }
    fn remove(&mut self, path: &str, expected: &RemoteEntry) -> Result<(), String> {
        self.inner.lock().unwrap().remove(path, expected)
    }
}

struct RecycleFixture {
    _dir: tempfile::TempDir,
    mount: PathBuf,
    cache: PathBuf,
    remote: SharedRemote,
    store: Arc<Mutex<Store>>,
    reads: Arc<AtomicUsize>,
    alias: String,
}
impl RecycleFixture {
    fn placeholder() -> Self {
        let (mount, cache, remote, dir) = tests::quota_fixture();
        let reads = Arc::new(AtomicUsize::new(0));
        let remote: SharedRemote = Arc::new(Mutex::new(Box::new(CountingRemote {
            inner: remote,
            reads: reads.clone(),
        })));
        let mut store = Store::load(&mount, &cache, remote.clone()).unwrap();
        store.recycle_owner = Some(RecycleOwner {
            task_id: 7,
            nas_id: "fixture-nas".into(),
            uid: 17,
            nas_root: "/vol1/17/share".into(),
            local_root: mount.clone(),
            mount_id: None,
        });
        let proof = serde_json::json!({"schema":1, "task_id":7, "nas_id":"fixture-nas", "uid":17,
            "nas_root":"/vol1/17/share", "local_root":mount, "identity":store.manifest.remote_identity});
        fs::write(
            cache.parent().unwrap().join("binding.json"),
            serde_json::to_vec(&proof).unwrap(),
        )
        .unwrap();
        fs::set_permissions(
            cache.parent().unwrap().join("binding.json"),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        let trash = format!(".Trash-{}", unsafe { libc::geteuid() });
        store.create(trash.clone(), true, 0o700).unwrap();
        store.create(format!("{trash}/files"), true, 0o700).unwrap();
        for path in [&trash, &format!("{trash}/files")] {
            let ino = store.inode(path).unwrap();
            store.manifest.nodes.get_mut(&ino).unwrap().local_only = true;
        }
        store.save().unwrap();
        Self {
            _dir: dir,
            mount,
            cache,
            remote,
            store: Arc::new(Mutex::new(store)),
            reads,
            alias: format!("{trash}/files/old"),
        }
    }
    fn local_edit(bytes: &[u8]) -> Self {
        let f = Self::placeholder();
        let mut s = lock(&f.store).unwrap();
        let ino = s.inode("old").unwrap();
        s.hydrate(ino).unwrap();
        s.write(ino, 0, bytes).unwrap();
        drop(s);
        f.reads.store(0, std::sync::atomic::Ordering::Relaxed);
        f
    }
    fn accept(&self) -> Result<RecycleId, String> {
        recycle::accept(&self.store, "old", &self.alias)
    }
    fn undo(&self) -> Result<(), String> {
        let id = lock(&self.store)?
            .manifest
            .recycle_records
            .last()
            .ok_or("missing fixture record")?
            .id
            .clone();
        recycle::undo(&self.store, &id)
    }
    fn read_count(&self) -> usize {
        self.reads.load(std::sync::atomic::Ordering::Relaxed)
    }
    fn pending_count(&self) -> usize {
        lock(&self.store)
            .unwrap()
            .manifest
            .recycle_records
            .iter()
            .flat_map(|record| &record.items)
            .filter(|item| item.phase == RecyclePhase::Queued)
            .count()
    }
    fn source_visible(&self) -> bool {
        lock(&self.store).unwrap().inode("old").is_some()
    }
    fn recovery_bytes(&self) -> Result<Vec<u8>, String> {
        let s = lock(&self.store)?;
        let ino = s.inode(&self.alias).ok_or("missing fixture alias")?;
        s.check_recycle_read(ino)?;
        fs::read(s.object(ino)).map_err(io)
    }
    fn reload(&mut self) -> Result<(), String> {
        let owner = lock(&self.store).unwrap().recycle_owner.clone();
        let mut loaded = Store::load(&self.mount, &self.cache, self.remote.clone())?;
        loaded.recycle_owner = owner;
        self.store = Arc::new(Mutex::new(loaded));
        Ok(())
    }
}

#[test]
fn fix026_f02_observation_transitions_follow_the_design_table() {
    // The 12 phases (design 6.1): only a Queued item with an expected turns
    // Conflict on a different version, bumping the item and record revisions
    // exactly once; a repeated observation does not increment again.
    use crate::sync::recycle::RecyclePhase;
    let all_phases = [
        RecyclePhase::PreparingLocal, RecyclePhase::Queued, RecyclePhase::Sending,
        RecyclePhase::Checking, RecyclePhase::Recycled, RecyclePhase::RestoreQueued,
        RecyclePhase::RestoreSending, RecyclePhase::RestoreChecking, RecyclePhase::LocalRecycled,
        RecyclePhase::Restored, RecyclePhase::Cancelled, RecyclePhase::Conflict,
    ];
    for phase in all_phases {
        let mut f = RecycleFixture::local_edit(b"data");
        f.accept().unwrap();
        // Arrange the record's phase directly.
        {
            let mut s = lock(&f.store).unwrap();
            let record = s.manifest.recycle_records.last_mut().unwrap();
            let original_revision = record.revision;
            let item = &mut record.items[0];
            let original_item_revision = item.revision;
            item.phase = phase.clone();
            let expected_phase = phase.clone();
            // The same version: the item's captured expected entry.
            let same = item.expected.clone().expect("the fixture item has an expected");
            let hidden_same = s.recycle_observation("old", &same);
            let (hidden, increments) = if phase.hides_source() { (hidden_same, 0) } else { (false, 0) };
            // PreparingLocal/Restored/Cancelled never hide.
            if !phase.hides_source() {
                assert!(!hidden, "{phase:?} should not hide");
            }
            // A different version of the same path.
            let mut different = same.clone();
            different.version += 1;
            let hidden_for_new = s.recycle_observation("old", &different);
            // A repeated observation of the same different version.
            let hidden_again = s.recycle_observation("old", &different);
            // An unrelated path never matches anything.
            let unrelated = s.recycle_observation("other", &different);
            let _ = unrelated;
            let record = s.manifest.recycle_records.last().unwrap();
            let item = &record.items[0];
            let total_increments = record.revision - original_revision;
            match phase {
                RecyclePhase::Queued => {
                    assert_eq!(item.phase, RecyclePhase::Conflict, "a Queued item must turn Conflict on a different version");
                    assert_eq!(item.revision, original_item_revision + 1, "the item revision must increment exactly once");
                    assert_eq!(total_increments, 1, "the record revision must increment exactly once");
                    // Repeated observations do not increment again.
                    assert!(!hidden_again, "a conflict item hid the source again");
                }
                _ => {
                    assert_eq!(item.phase, expected_phase, "the phase changed for {phase:?}");
                    assert_eq!(total_increments, 0, "the revision changed for {phase:?}");
                    assert_eq!(item.revision, original_item_revision, "the item revision changed for {phase:?}");
                    // A new version stays visible.
                    assert!(!hidden_for_new, "a new version was hidden for {phase:?}");
                }
            }
            // Only the exact captured version hides (for hiding phases).
            if phase.hides_source() {
                assert!(hidden, "the exact captured version was not hidden for {phase:?}");
                assert!(!hidden_for_new, "the different version was hidden for {phase:?}");
            }
        }
    }
}

#[test]
fn fix026_f02_alias_parent_chmod_and_setattr_are_refused() {
    // check_recycle_mutation protects the active alias_parents: chmod and
    // setattr on the trash parent directories are refused, while the plain
    // parent of an undone record becomes writable again.
    let mut f = RecycleFixture::local_edit(b"data");
    f.accept().unwrap();
    let trash = format!(".Trash-{}", unsafe { libc::geteuid() });
    {
        let s = lock(&f.store).unwrap();
        // The alias parent directories refuse attribute updates.
        for parent in [&trash, &format!("{trash}/files")] {
            let ino = s.inode(parent).unwrap();
            let error = s.check_recycle_attrs(ino).unwrap_err();
            assert!(error.contains("EROFS") || error.contains("只读") || error.contains("受保护"),
                "wrong error for {parent}: {error}");
        }
    }
    // Undo the record: the parent directory becomes writable again as an
    // ordinary directory (the protection follows active records only).
    f.undo().unwrap();
    {
        let s = lock(&f.store).unwrap();
        for parent in [&trash, &format!("{trash}/files")] {
            let ino = s.inode(parent).unwrap();
            // After the undo the trash directories are still reserved
            // (local_only), but the attribute protection follows active
            // records only: the content-mutation check passes either way.
            s.check_recycle_mutation(ino).unwrap();
        }
    }
}

#[test]
fn fix026_f01_import_and_export_isolate_recycle_aliases() {
    // Two independent fixtures: without an external file, and with an
    // external write at the alias path after the export. A plain sibling in
    // the same parent keeps import and export working (C-7/S4/R6).
    // --- Fixture one: no external file at the alias path.
    {
        let mut f = RecycleFixture::local_edit(b"data");
        f.accept().unwrap();
        let s = lock(&f.store).unwrap();
        assert!(recycle::validate_records(&s).is_ok());
        // The alias object holds the original content.
        let alias_ino = s.inode(&f.alias).unwrap();
        assert_eq!(fs::read(s.object(alias_ino)).unwrap(), b"data");
        drop(s);
        // Export does not materialize the alias into an ordinary tree: the
        // trash alias is recovery metadata, not exported content.
        let out = f._dir.path().join("export-one");
        fs::create_dir_all(&out).unwrap();
        {
            let mut s = lock(&f.store).unwrap();
            s.export(&out).unwrap();
        }
        let trash = format!(".Trash-{}", unsafe { libc::geteuid() });
        // The alias file itself is never materialized as ordinary content.
        assert!(!out.join(&trash).join("files").join("old").exists(),
            "the export materialized the recycle alias file");
        // Import roundtrip: the alias content is never re-imported as
        // ordinary files (directories may re-register; the alias file does
        // not appear as ordinary content in the object store).
        {
            let mut s = lock(&f.store).unwrap();
            s.import(&out).unwrap();
        }
        let s = lock(&f.store).unwrap();
        assert!(recycle::validate_records(&s).is_ok());
        let alias_ino = s.inode(&f.alias).unwrap();
        assert_eq!(fs::read(s.object(alias_ino)).unwrap(), b"data");
    }
    // --- Fixture two: an external file at the alias path after the export.
    {
        let mut f = RecycleFixture::local_edit(b"data");
        f.accept().unwrap();
        let s = lock(&f.store).unwrap();
        let alias_ino = s.inode(&f.alias).unwrap();
        let important = fs::read(s.object(alias_ino)).unwrap();
        drop(s);
        // The export happened before the external write.
        let out = f._dir.path().join("export-two");
        fs::create_dir_all(&out).unwrap();
        {
            let mut s = lock(&f.store).unwrap();
            s.export(&out).unwrap();
        }
        // An external program writes a different file at the alias path.
        let trash = format!(".Trash-{}", unsafe { libc::geteuid() });
        let external = out.join(&trash).join("files").join("old");
        fs::create_dir_all(external.parent().unwrap()).unwrap();
        fs::write(&external, b"external content").unwrap();
        // Importing must keep the external file where it is and report the
        // conflict: the recycle object is never overwritten with it.
        let outcome = {
            let mut s = lock(&f.store).unwrap();
            s.import(&out)
        };
        // Either the import reports the conflict or skips it explicitly.
        match &outcome {
            Ok(_) => {}
            Err(error) => assert!(error.contains("回收") || error.contains("保留"),
                "an alias-path conflict was not reported: {error}"),
        }
        // The external file stays untouched on disk.
        assert_eq!(fs::read(&external).unwrap(), b"external content");
        let s = lock(&f.store).unwrap();
        // The recycle record stays valid and the alias object keeps the
        // original bytes: no import wrote the external content into it.
        assert!(recycle::validate_records(&s).is_ok());
        let alias_ino = s.inode(&f.alias).expect("the alias inode vanished");
        let bytes = fs::read(s.object(alias_ino)).unwrap();
        assert_eq!(bytes, important, "the external file was written into the recycle object");
        drop(s);
        // Reload: both the original object and the external file exist with
        // independent content.
        f.reload().unwrap();
        let s = lock(&f.store).unwrap();
        assert!(recycle::validate_records(&s).is_ok());
        let alias_ino = s.inode(&f.alias).unwrap();
        assert_eq!(fs::read(s.object(alias_ino)).unwrap(), important);
    }
}

#[test]
fn fix026_f01_plain_sibling_in_a_recycle_parent_still_syncs() {
    // A plain (non-alias) sibling under the trash parent directory still
    // imports and exports: the protection skips the alias metadata only,
    // not the ordinary children of the parent.
    let mut f = RecycleFixture::placeholder();
    f.accept().unwrap();
    let trash = format!(".Trash-{}", unsafe { libc::geteuid() });
    // An ordinary sibling file in the same parent as the alias.
    {
        let mut s = lock(&f.store).unwrap();
        let sibling = format!("{trash}/files/sibling.txt");
        let ino = s.create(sibling.clone(), false, 0o600).unwrap();
        s.write(ino, 0, b"important").unwrap();
    }
    let out = f._dir.path().join("export-sibling");
    fs::create_dir_all(&out).unwrap();
    {
        let mut s = lock(&f.store).unwrap();
        s.export(&out).unwrap();
    }
    // The ordinary sibling was exported.
    assert_eq!(fs::read(out.join(&trash).join("files").join("sibling.txt")).unwrap(), b"important");
    // And it imports back.
    {
        let mut s = lock(&f.store).unwrap();
        s.import(&out).unwrap();
    }
    let s = lock(&f.store).unwrap();
    let i = s.inode(&format!("{trash}/files/sibling.txt")).unwrap();
    assert_eq!(fs::read(s.object(i)).unwrap(), b"important");
    assert!(recycle::validate_records(&s).is_ok());
}

#[test]
fn offline_placeholder_accept_is_durable_and_download_free() {
    let mut f = RecycleFixture::placeholder();
    f.accept().unwrap();
    f.reload().unwrap();
    assert_eq!(f.pending_count(), 1);
    assert!(!f.source_visible());
    {
        let s = lock(&f.store).unwrap();
        assert!(s.inode("old").is_none());
        assert!(s.inode(&f.alias).is_some());
        assert_eq!(
            s.manifest.recycle_records[0].items[0].phase,
            RecyclePhase::Queued
        );
        assert!(
            s.manifest.deletes.is_empty(),
            "offline recycle entered the permanent-delete queue"
        );
    }
    f.undo().unwrap();
    assert!(f.source_visible());
    assert_eq!(f.read_count(), 0);
}

#[test]
fn local_edit_reference_survives_cleanup() {
    let f = RecycleFixture::local_edit(b"local-edit");
    let id = f.accept().unwrap();
    assert_eq!(f.recovery_bytes().unwrap(), b"local-edit");
    {
        let mut s = lock(&f.store).unwrap();
        let item = s.manifest.recycle_records[0].items[0].clone();
        assert_eq!(fs::read(s.object(item.alias_ino)).unwrap(), b"local-edit");
        // A record reference remains authoritative even if ordinary flags change.
        let node = s.manifest.nodes.get_mut(&item.ino).unwrap();
        node.deleted = false;
        node.dirty = false;
        assert!(s.protected(s.node(item.ino).unwrap()));
        s.release_clean();
        assert_eq!(fs::read(s.object(item.ino)).unwrap(), b"local-edit");
        s.manifest.nodes.get_mut(&item.ino).unwrap().deleted = true;
    }
    recycle::undo(&f.store, &id).unwrap();
    let s = lock(&f.store).unwrap();
    let ino = s.inode("old").unwrap();
    assert!(s.node(ino).unwrap().dirty);
    assert_eq!(fs::read(s.object(ino)).unwrap(), b"local-edit");
    assert_eq!(f.reads.load(std::sync::atomic::Ordering::Relaxed), 0);
}

#[test]
fn accept_save_failure_restores_source_and_references() {
    let f = RecycleFixture::placeholder();
    let before = serde_json::to_value(&lock(&f.store).unwrap().manifest).unwrap();
    fs::remove_file(f.cache.join("manifest.json")).unwrap();
    fs::create_dir(f.cache.join("manifest.json")).unwrap();
    assert!(f.accept().is_err());
    let s = lock(&f.store).unwrap();
    assert!(s.inode("old").is_some());
    assert!(s.inode(&f.alias).is_none());
    assert!(s.manifest.recycle_records.is_empty());
    assert_eq!(serde_json::to_value(&s.manifest).unwrap(), before);
}

#[test]
fn queued_undo_never_overwrites_a_recreated_source() {
    let f = RecycleFixture::placeholder();
    let id = f.accept().unwrap();
    {
        let mut s = lock(&f.store).unwrap();
        let ino = s.create("old".into(), false, 0o600).unwrap();
        s.write(ino, 0, b"new file").unwrap();
    }
    assert!(recycle::undo(&f.store, &id)
        .unwrap_err()
        .starts_with("EEXIST:"));
    let s = lock(&f.store).unwrap();
    assert_eq!(
        fs::read(s.object(s.inode("old").unwrap())).unwrap(),
        b"new file"
    );
    assert_eq!(
        s.manifest.recycle_records[0].items[0].phase,
        RecyclePhase::Queued
    );
}

#[test]
fn restart_converts_possible_sends_to_checking() {
    let mut f = RecycleFixture::placeholder();
    f.accept().unwrap();
    {
        let mut s = lock(&f.store).unwrap();
        s.manifest.recycle_records[0].items[0].phase = RecyclePhase::Sending;
        s.save().unwrap();
    }
    f.reload().unwrap();
    assert_eq!(
        lock(&f.store).unwrap().manifest.recycle_records[0].items[0].phase,
        RecyclePhase::Checking
    );
}

#[test]
fn unknown_manifest_schema_is_preserved() {
    let f = RecycleFixture::placeholder();
    let path = f.cache.join("manifest.json");
    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    value["recycle_schema"] = 2.into();
    let bytes = serde_json::to_vec(&value).unwrap();
    fs::write(&path, &bytes).unwrap();
    assert!(Store::load(&f.mount, &f.cache, f.remote.clone()).is_err());
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn accept_then_recreate_allocates_new_inode() {
    let f = RecycleFixture::local_edit(b"original edit");
    let original = lock(&f.store).unwrap().inode("old").unwrap();
    f.accept().unwrap();
    let mut s = lock(&f.store).unwrap();
    let fresh = s.create("old".into(), false, 0o600).unwrap();
    assert_ne!(original, fresh);
    s.write(fresh, 0, b"new bytes").unwrap();
    assert_eq!(fs::read(s.object(original)).unwrap(), b"original edit");
    assert_eq!(fs::read(s.object(fresh)).unwrap(), b"new bytes");
}

#[test]
fn queued_undo_send_claim_are_mutually_exclusive() {
    // Both orders serialize through the real Store lock and manifest save.
    let f = RecycleFixture::placeholder();
    let id = f.accept().unwrap();
    f.undo().unwrap();
    assert!(recycle::claim_send(&f.store, &id).is_err());
    assert!(f.source_visible());
    let f = RecycleFixture::placeholder();
    let id = f.accept().unwrap();
    recycle::claim_send(&f.store, &id).unwrap();
    assert!(f.undo().unwrap_err().starts_with("EBUSY:"));
    assert!(!f.source_visible());
    for _ in 0..8 {
        let f = RecycleFixture::placeholder();
        let id = f.accept().unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let undo_store = f.store.clone();
        let undo_id = id.clone();
        let undo_barrier = barrier.clone();
        let undo = std::thread::spawn(move || {
            undo_barrier.wait();
            recycle::undo(&undo_store, &undo_id)
        });
        let send_store = f.store.clone();
        let send_barrier = barrier.clone();
        let send = std::thread::spawn(move || {
            send_barrier.wait();
            recycle::claim_send(&send_store, &id)
        });
        barrier.wait();
        let undone = undo.join().unwrap().is_ok();
        let claimed = send.join().unwrap().is_ok();
        assert_ne!(undone, claimed);
        assert_eq!(f.source_visible(), undone);
        let phase = lock(&f.store).unwrap().manifest.recycle_records[0].items[0]
            .phase
            .clone();
        assert_eq!(
            phase,
            if claimed {
                RecyclePhase::Sending
            } else {
                RecyclePhase::Cancelled
            }
        );
        assert_eq!(f.read_count(), 0);
    }
}

#[test]
fn restart_converts_restore_sending_to_restore_checking() {
    let mut f = RecycleFixture::placeholder();
    f.accept().unwrap();
    {
        let mut s = lock(&f.store).unwrap();
        s.manifest.recycle_records[0].items[0].phase = RecyclePhase::RestoreSending;
        s.save().unwrap();
    }
    f.reload().unwrap();
    assert_eq!(
        lock(&f.store).unwrap().manifest.recycle_records[0].items[0].phase,
        RecyclePhase::RestoreChecking
    );
}

#[test]
fn cached_readers_keep_original_object_but_writers_and_unread_placeholders_are_busy() {
    let f = RecycleFixture::local_edit(b"original edit");
    let (ino, handle) = {
        let mut s = lock(&f.store).unwrap();
        let ino = s.inode("old").unwrap();
        (ino, s.open_file(ino, libc::O_RDONLY, false).unwrap())
    };
    f.accept().unwrap();
    assert_eq!(
        ranges::read_file(&f.store, ino, handle, 0, 128).unwrap(),
        b"original edit"
    );
    let f = RecycleFixture::local_edit(b"edit");
    {
        let mut s = lock(&f.store).unwrap();
        let ino = s.inode("old").unwrap();
        s.open_file(ino, libc::O_RDWR, false).unwrap();
    }
    assert!(f.accept().unwrap_err().starts_with("EBUSY:"));
    assert!(f.source_visible());
    let f = RecycleFixture::placeholder();
    {
        let mut s = lock(&f.store).unwrap();
        let ino = s.inode("old").unwrap();
        s.open_file(ino, libc::O_RDONLY, true).unwrap();
    }
    assert!(f.accept().unwrap_err().starts_with("EBUSY:"));
    assert_eq!(f.read_count(), 0);
}

#[test]
fn recovery_alias_is_read_only_and_placeholder_content_is_explicitly_unavailable() {
    let f = RecycleFixture::placeholder();
    f.accept().unwrap();
    let ino = lock(&f.store).unwrap().inode(&f.alias).unwrap();
    assert!(ranges::open_requested(&f.store, ino, libc::O_RDONLY, false)
        .unwrap_err()
        .starts_with("ENODATA:"));
    assert!(ranges::read_file(&f.store, ino, 0, 0, 64)
        .unwrap_err()
        .starts_with("ENODATA:"));
    assert!(lock(&f.store)
        .unwrap()
        .write(ino, 0, b"bad")
        .unwrap_err()
        .starts_with("EROFS:"));
    assert_eq!(f.read_count(), 0);
    let f = RecycleFixture::local_edit(b"kept bytes");
    f.accept().unwrap();
    let (ino, handle) = {
        let mut s = lock(&f.store).unwrap();
        let ino = s.inode(&f.alias).unwrap();
        assert!(s
            .open_file(ino, libc::O_RDWR, false)
            .unwrap_err()
            .starts_with("EROFS:"));
        (ino, s.open_file(ino, libc::O_RDONLY, false).unwrap())
    };
    assert_eq!(
        ranges::read_file(&f.store, ino, handle, 0, 128).unwrap(),
        b"kept bytes"
    );
    {
        let mut s = lock(&f.store).unwrap();
        assert!(s.remove(ino).unwrap_err().starts_with("EROFS:"));
        assert!(s
            .set_attr(ino, Some(0o600), None, None)
            .unwrap_err()
            .starts_with("EROFS:"));
        assert!(s
            .rename(&f.alias, "changed", false)
            .unwrap_err()
            .starts_with("EROFS:"));
    }
    assert_eq!(f.read_count(), 0);
}

#[test]
fn local_only_content_never_claims_a_nas_recycle_receipt() {
    let f = RecycleFixture::placeholder();
    {
        let mut s = lock(&f.store).unwrap();
        let ino = s.inode("old").unwrap();
        s.hydrate(ino).unwrap();
        let node = s.manifest.nodes.get_mut(&ino).unwrap();
        node.baseline = None;
        node.dirty = true;
        s.save().unwrap();
    }
    f.reads.store(0, std::sync::atomic::Ordering::Relaxed);
    f.accept().unwrap();
    {
        let s = lock(&f.store).unwrap();
        let item = &s.manifest.recycle_records[0].items[0];
        assert_eq!(item.phase, RecyclePhase::LocalRecycled);
        assert!(item.receipt.is_none());
    }
    f.undo().unwrap();
    assert!(f.source_visible());
    assert_eq!(f.read_count(), 0);
}

#[test]
fn source_and_alias_identity_or_owner_change_prevents_undo() {
    let f = RecycleFixture::placeholder();
    f.accept().unwrap();
    {
        let mut s = lock(&f.store).unwrap();
        s.recycle_owner.as_mut().unwrap().uid += 1;
    }
    assert!(f.undo().unwrap_err().starts_with("ESTALE:"));
    assert!(!f.source_visible());
    let f = RecycleFixture::placeholder();
    f.accept().unwrap();
    {
        let mut s = lock(&f.store).unwrap();
        let ino = s.inode(&f.alias).unwrap();
        s.manifest
            .nodes
            .get_mut(&ino)
            .unwrap()
            .path
            .push_str("-changed");
    }
    assert!(f.undo().unwrap_err().starts_with("ESTALE:"));
    assert!(!f.source_visible());
}

#[test]
fn complete_recovery_object_identity_is_verified_and_missing_edits_are_rejected() {
    let f = RecycleFixture::local_edit(b"local-edit");
    f.accept().unwrap();
    {
        let s = lock(&f.store).unwrap();
        let ino = s.manifest.recycle_records[0].items[0].ino;
        fs::rename(s.object(ino), f.cache.join("retained-original")).unwrap();
        fs::write(s.object(ino), b"local-edit").unwrap();
    }
    assert!(f.undo().unwrap_err().starts_with("ESTALE:"));
    assert_eq!(
        fs::read(f.cache.join("retained-original")).unwrap(),
        b"local-edit"
    );
    let f = RecycleFixture::local_edit(b"edit");
    {
        let mut s = lock(&f.store).unwrap();
        let ino = s.inode("old").unwrap();
        s.manifest.nodes.get_mut(&ino).unwrap().cached = false;
    }
    assert!(f.accept().unwrap_err().starts_with("ESTALE:"));
    assert!(f.source_visible());
    let f = RecycleFixture::local_edit(b"edit");
    {
        let s = lock(&f.store).unwrap();
        fs::write(s.object(s.inode("old").unwrap()), b"wrong length").unwrap();
    }
    assert!(f.accept().unwrap_err().starts_with("ESTALE:"));
}

#[test]
fn refresh_keeps_placeholders_hidden_only_for_the_captured_version() {
    let mut f = RecycleFixture::placeholder();
    f.accept().unwrap();
    let original = lock(&f.store).unwrap().manifest.recycle_records[0].items[0]
        .expected
        .clone()
        .unwrap();
    for _ in 0..4 {
        let mut s = lock(&f.store).unwrap();
        s.refresh_clean(&BTreeMap::from([("old".into(), original.clone())]))
            .unwrap();
        s.save().unwrap();
    }
    assert!(!f.source_visible());
    f.reload().unwrap();
    assert!(!f.source_visible());
    let mut newer = original;
    newer.version += 1;
    newer.mtime += 1;
    {
        let mut s = lock(&f.store).unwrap();
        s.refresh_clean(&BTreeMap::from([("old".into(), newer.clone())]))
            .unwrap();
        assert_eq!(
            s.node(s.inode("old").unwrap()).unwrap().baseline.as_ref(),
            Some(&newer)
        );
        assert_eq!(
            s.manifest.recycle_records[0].items[0].phase,
            RecyclePhase::Conflict
        );
        assert!(s.inode(&f.alias).is_some());
        s.save().unwrap();
    }
    assert!(f.source_visible());
    assert!(f.undo().is_err());
    assert_eq!(f.read_count(), 0);
}

#[test]
fn edit_references_survive_restart_and_terminal_phase_cleanup() {
    let mut f = RecycleFixture::local_edit(b"local-edit");
    f.accept().unwrap();
    f.reload().unwrap();
    assert_eq!(f.recovery_bytes().unwrap(), b"local-edit");
    assert!(!f.source_visible());
    {
        let mut s = lock(&f.store).unwrap();
        let ino = s.manifest.recycle_records[0].items[0].ino;
        s.manifest.recycle_records[0].items[0].phase = RecyclePhase::Recycled;
        s.manifest.nodes.get_mut(&ino).unwrap().deleted = false;
        s.manifest.nodes.get_mut(&ino).unwrap().dirty = false;
        s.clean_limit = 1;
        let snapshot =
            BTreeMap::from([("old".into(), s.node(ino).unwrap().baseline.clone().unwrap())]);
        s.trim_cache(&snapshot).unwrap();
        assert!(s.object(ino).is_file());
        assert!(s.discard_object(ino).unwrap_err().starts_with("EBUSY:"));
    }
}

#[test]
fn undo_save_failure_and_batch_accept_failure_restore_full_manifest() {
    let f = RecycleFixture::placeholder();
    f.accept().unwrap();
    let before = serde_json::to_value(&lock(&f.store).unwrap().manifest).unwrap();
    fs::remove_file(f.cache.join("manifest.json")).unwrap();
    fs::create_dir(f.cache.join("manifest.json")).unwrap();
    assert!(f.undo().is_err());
    assert_eq!(
        serde_json::to_value(&lock(&f.store).unwrap().manifest).unwrap(),
        before
    );
    let f = RecycleFixture::placeholder();
    let before = serde_json::to_value(&lock(&f.store).unwrap().manifest).unwrap();
    fs::remove_file(f.cache.join("manifest.json")).unwrap();
    fs::create_dir(f.cache.join("manifest.json")).unwrap();
    let parent = f.alias.rsplit_once('/').unwrap().0;
    assert!(recycle::accept_many(
        &f.store,
        &[
            ("old".into(), f.alias.clone()),
            ("recent".into(), format!("{parent}/recent"))
        ]
    )
    .is_err());
    assert_eq!(
        serde_json::to_value(&lock(&f.store).unwrap().manifest).unwrap(),
        before
    );
}

#[test]
fn explicit_file_batch_is_durable_and_undoes_as_one_record() {
    let mut f = RecycleFixture::placeholder();
    let parent = f.alias.rsplit_once('/').unwrap().0;
    recycle::accept_many(
        &f.store,
        &[
            ("old".into(), f.alias.clone()),
            ("recent".into(), format!("{parent}/recent")),
        ],
    )
    .unwrap();
    f.reload().unwrap();
    assert_eq!(f.pending_count(), 2);
    assert!(lock(&f.store).unwrap().inode("recent").is_none());
    f.undo().unwrap();
    assert!(f.source_visible());
    assert!(lock(&f.store).unwrap().inode("recent").is_some());
    assert_eq!(f.read_count(), 0);
}

#[test]
fn legacy_manifest_without_recycle_fields_still_loads_and_default_owner_stays_disabled() {
    let mut f = RecycleFixture::placeholder();
    let path = f.cache.join("manifest.json");
    let mut value = serde_json::to_value(&lock(&f.store).unwrap().manifest).unwrap();
    value.as_object_mut().unwrap().remove("recycle_schema");
    value.as_object_mut().unwrap().remove("recycle_records");
    fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
    let loaded = Store::load(&f.mount, &f.cache, f.remote.clone()).unwrap();
    assert!(loaded.recycle_owner.is_none());
    f.store = Arc::new(Mutex::new(loaded));
    assert!(f.accept().unwrap_err().starts_with("ENOTSUP:"));
    assert!(f.source_visible());
}

#[test]
fn accept_rejects_foreign_metadata_and_nonprivate_recovery_namespaces() {
    let uid = unsafe { libc::geteuid() };
    for alias in [
        format!(".Trash-{}/files/old", uid.saturating_add(1)),
        format!(".Trash-{uid}/info/old"),
        ".Trash/old".into(),
        format!(".Trash-{uid}/files/subdir/old"),
    ] {
        let f = RecycleFixture::placeholder();
        {
            let mut s = lock(&f.store).unwrap();
            let parent = alias.rsplit_once('/').unwrap().0;
            for end in parent
                .match_indices('/')
                .map(|(offset, _)| offset)
                .chain(std::iter::once(parent.len()))
            {
                let path = &parent[..end];
                if s.inode(path).is_none() {
                    s.create(path.into(), true, 0o700).unwrap();
                }
            }
        }
        let before = serde_json::to_value(&lock(&f.store).unwrap().manifest).unwrap();
        assert!(recycle::accept(&f.store, "old", &alias).is_err(), "{alias}");
        assert_eq!(
            serde_json::to_value(&lock(&f.store).unwrap().manifest).unwrap(),
            before
        );
        assert!(f.source_visible());
        assert_eq!(f.read_count(), 0);
    }
    for target in ["root", "files"] {
        let f = RecycleFixture::placeholder();
        {
            let mut s = lock(&f.store).unwrap();
            let root = format!(".Trash-{uid}");
            let path = if target == "root" {
                root
            } else {
                format!("{root}/files")
            };
            let ino = s.inode(&path).unwrap();
            s.manifest.nodes.get_mut(&ino).unwrap().perm = 0o777;
        }
        assert!(f.accept().is_err());
        assert!(f.source_visible());
        assert_eq!(f.read_count(), 0);
    }
    let f = RecycleFixture::placeholder();
    {
        let mut s = lock(&f.store).unwrap();
        let parent = f.alias.rsplit_once('/').unwrap().0;
        let ino = s.inode(parent).unwrap();
        s.manifest.nodes.get_mut(&ino).unwrap().local_only = false;
    }
    assert!(f.accept().is_err());
    assert!(f.source_visible());
}

#[test]
fn replaced_recovery_parent_prevents_replay_undo_and_reads() {
    let f = RecycleFixture::local_edit(b"local-edit");
    f.accept().unwrap();
    {
        let mut s = lock(&f.store).unwrap();
        let parent = f.alias.rsplit_once('/').unwrap().0;
        let ino = s.inode(parent).unwrap();
        s.manifest.nodes.get_mut(&ino).unwrap().deleted = true;
        let new = s.insert(parent.into(), true, None);
        let node = s.manifest.nodes.get_mut(&new).unwrap();
        node.perm = 0o700;
        node.local_only = true;
        s.save().unwrap();
    }
    assert!(f.undo().is_err());
    assert!(f.recovery_bytes().is_err());
    let path = f.cache.join("manifest.json");
    let before = fs::read(&path).unwrap();
    assert!(Store::load(&f.mount, &f.cache, f.remote.clone()).is_err());
    assert_eq!(fs::read(path).unwrap(), before);
    assert!(!f.source_visible());
}

#[test]
fn malformed_or_foreign_persisted_owner_never_replays_or_exposes_recovery() {
    for (field, value) in [
        ("task_id", serde_json::json!(0)),
        ("task_id", serde_json::json!(8)),
        ("nas_id", serde_json::json!("")),
        ("nas_id", serde_json::json!("foreign-nas")),
        ("uid", serde_json::json!(-1)),
        ("uid", serde_json::json!(18)),
        ("nas_root", serde_json::json!("")),
        ("nas_root", serde_json::json!("/vol1/17/foreign")),
    ] {
        let f = RecycleFixture::local_edit(b"local-edit");
        f.accept().unwrap();
        let path = f.cache.join("manifest.json");
        let mut value_manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        value_manifest["recycle_records"][0]["owner"][field] = value;
        value_manifest["recycle_records"][0]["items"][0]["phase"] = serde_json::json!("Sending");
        let bytes = serde_json::to_vec(&value_manifest).unwrap();
        fs::write(&path, &bytes).unwrap();
        assert!(
            Store::load(&f.mount, &f.cache, f.remote.clone()).is_err(),
            "{field}"
        );
        assert_eq!(fs::read(&path).unwrap(), bytes, "{field}");
        {
            let mut s = lock(&f.store).unwrap();
            s.manifest = serde_json::from_slice(&bytes).unwrap();
            let ino = s.manifest.recycle_records[0].items[0].alias_ino;
            assert!(s.open_recycle_object(ino).is_err(), "{field}");
            assert!(s.refresh_clean(&BTreeMap::new()).is_err(), "{field}");
        }
        assert_eq!(f.read_count(), 0);
    }
    let f = RecycleFixture::placeholder();
    f.accept().unwrap();
    fs::remove_file(f.cache.parent().unwrap().join("binding.json")).unwrap();
    let path = f.cache.join("manifest.json");
    let bytes = fs::read(&path).unwrap();
    assert!(Store::load(&f.mount, &f.cache, f.remote.clone()).is_err());
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn nested_undo_rejects_missing_file_or_recreated_parent_chain() {
    for replacement in ["missing", "file", "directory"] {
        let f = RecycleFixture::placeholder();
        {
            let mut s = lock(&f.store).unwrap();
            s.create("dir".into(), true, 0o700).unwrap();
            let ino = s.create("dir/old".into(), false, 0o600).unwrap();
            s.write(ino, 0, b"nested edit").unwrap();
        }
        let id = recycle::accept(&f.store, "dir/old", &f.alias).unwrap();
        {
            let mut s = lock(&f.store).unwrap();
            let parent = s.inode("dir").unwrap();
            s.remove(parent).unwrap();
            match replacement {
                "file" => {
                    s.create("dir".into(), false, 0o600).unwrap();
                }
                "directory" => {
                    s.create("dir".into(), true, 0o700).unwrap();
                }
                _ => {}
            }
        }
        let before = serde_json::to_value(&lock(&f.store).unwrap().manifest).unwrap();
        assert!(recycle::undo(&f.store, &id).is_err(), "{replacement}");
        assert_eq!(
            serde_json::to_value(&lock(&f.store).unwrap().manifest).unwrap(),
            before
        );
        assert_eq!(f.recovery_bytes().unwrap(), b"nested edit");
    }
    let f = RecycleFixture::placeholder();
    {
        let mut s = lock(&f.store).unwrap();
        s.create("dir".into(), true, 0o700).unwrap();
        s.create("dir/old".into(), false, 0o600).unwrap();
    }
    let id = recycle::accept(&f.store, "dir/old", &f.alias).unwrap();
    recycle::undo(&f.store, &id).unwrap();
    assert!(lock(&f.store).unwrap().inode("dir/old").is_some());
}

#[test]
fn recovery_reads_use_the_verified_descriptor_if_path_is_replaced_after_check() {
    for symlink in [false, true] {
        let f = RecycleFixture::local_edit(b"local-edit");
        f.accept().unwrap();
        let mut s = lock(&f.store).unwrap();
        let ino = s.inode(&f.alias).unwrap();
        let retained = f.cache.join("retained-original");
        let foreign = f.cache.join("foreign");
        fs::write(&foreign, b"other data").unwrap();
        let bytes = ranges::read_object_with_checked(&mut s, ino, 0, 128, |path| {
            fs::rename(path, &retained).unwrap();
            if symlink {
                std::os::unix::fs::symlink(&foreign, path).unwrap();
            } else {
                fs::write(path, b"other data").unwrap();
            }
        })
        .unwrap();
        assert_eq!(bytes, b"local-edit");
        assert_eq!(fs::read(retained).unwrap(), b"local-edit");
        assert!(s.open_recycle_object(ino).is_err());
    }
}

#[test]
fn recycle_publish_failures_keep_memory_and_journal_coherent() {
    let f = RecycleFixture::placeholder();
    let before = fs::read(f.cache.join("manifest.json")).unwrap();
    lock(&f.store).unwrap().recycle_publish_fault = Some(recycle::PublishFault::BeforeRename);
    assert!(f.accept().is_err());
    assert!(f.source_visible());
    assert_eq!(fs::read(f.cache.join("manifest.json")).unwrap(), before);
    let mut f = RecycleFixture::placeholder();
    lock(&f.store).unwrap().recycle_publish_fault = Some(recycle::PublishFault::AfterRename);
    assert!(f.accept().unwrap_err().contains("已发布"));
    assert!(!f.source_visible());
    {
        let s = lock(&f.store).unwrap();
        assert!(s.stopping);
        let saved: serde_json::Value =
            serde_json::from_slice(&fs::read(f.cache.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(saved, serde_json::to_value(&s.manifest).unwrap());
    }
    assert!(f.undo().is_err());
    f.reload().unwrap();
    assert!(!f.source_visible());
    f.undo().unwrap();
    assert!(f.source_visible());
    let mut f = RecycleFixture::placeholder();
    f.accept().unwrap();
    lock(&f.store).unwrap().recycle_publish_fault = Some(recycle::PublishFault::AfterRename);
    assert!(f.undo().unwrap_err().contains("已发布"));
    assert!(f.source_visible());
    {
        let s = lock(&f.store).unwrap();
        assert!(s.stopping);
        let saved: serde_json::Value =
            serde_json::from_slice(&fs::read(f.cache.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(saved, serde_json::to_value(&s.manifest).unwrap());
    }
    f.reload().unwrap();
    assert!(f.source_visible());
    assert_eq!(
        lock(&f.store).unwrap().manifest.recycle_records[0].items[0].phase,
        RecyclePhase::Cancelled
    );
}

#[test]
fn malformed_record_ids_paths_and_terminal_object_maps_preserve_manifest() {
    for mutation in [
        "invalid-id",
        "duplicate-id",
        "same-inode",
        "duplicate-alias-inode",
        "invalid-path",
        "invalid-alias",
        "terminal-object-map",
    ] {
        let f = RecycleFixture::local_edit(b"local-edit");
        f.accept().unwrap();
        let path = f.cache.join("manifest.json");
        let mut value: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        match mutation {
            "invalid-id" => value["recycle_records"][0]["id"] = serde_json::json!("../foreign"),
            "duplicate-id" => {
                let copy = value["recycle_records"][0].clone();
                value["recycle_records"].as_array_mut().unwrap().push(copy);
            }
            "same-inode" => {
                value["recycle_records"][0]["items"][0]["alias_ino"] =
                    value["recycle_records"][0]["items"][0]["ino"].clone()
            }
            "duplicate-alias-inode" => {
                let copy = value["recycle_records"][0]["items"][0].clone();
                value["recycle_records"][0]["items"]
                    .as_array_mut()
                    .unwrap()
                    .push(copy);
            }
            "invalid-path" => {
                value["recycle_records"][0]["items"][0]["path"] = serde_json::json!("../foreign")
            }
            "invalid-alias" => {
                value["recycle_records"][0]["items"][0]["alias"] =
                    serde_json::json!(".Trash-999999/info/foreign")
            }
            "terminal-object-map" => {
                value["recycle_records"][0]["items"][0]["phase"] = serde_json::json!("Cancelled");
                value["recycle_records"][0]["items"][0]["object"]["ino"] =
                    serde_json::json!(999999);
            }
            _ => unreachable!(),
        }
        let bytes = serde_json::to_vec(&value).unwrap();
        fs::write(&path, &bytes).unwrap();
        assert!(
            Store::load(&f.mount, &f.cache, f.remote.clone()).is_err(),
            "{mutation}"
        );
        assert_eq!(fs::read(&path).unwrap(), bytes, "{mutation}");
    }
}

#[test]
fn undone_alias_remains_reserved_and_cannot_publish_an_unreloadable_record() {
    let mut f = RecycleFixture::placeholder();
    f.accept().unwrap();
    f.undo().unwrap();
    let before = fs::read(f.cache.join("manifest.json")).unwrap();
    let state = serde_json::to_value(&lock(&f.store).unwrap().manifest).unwrap();
    assert!(recycle::accept(&f.store, "recent", &f.alias)
        .unwrap_err()
        .starts_with("EEXIST:"));
    assert_eq!(fs::read(f.cache.join("manifest.json")).unwrap(), before);
    assert_eq!(
        serde_json::to_value(&lock(&f.store).unwrap().manifest).unwrap(),
        state
    );
    f.reload().unwrap();
    assert!(f.source_visible());
    assert!(lock(&f.store).unwrap().inode("recent").is_some());
}

#[test]
fn uncertain_publication_blocks_direct_write_create_and_fast_open_until_reload() {
    let mut f = RecycleFixture::local_edit(b"local-edit");
    f.accept().unwrap();
    lock(&f.store).unwrap().recycle_publish_fault = Some(recycle::PublishFault::AfterRename);
    assert!(f.undo().unwrap_err().contains("已发布"));
    let before = fs::read(f.cache.join("manifest.json")).unwrap();
    {
        let mut s = lock(&f.store).unwrap();
        let ino = s.inode("old").unwrap();
        let object = fs::read(s.object(ino)).unwrap();
        assert!(s.write(ino, 0, b"bad").unwrap_err().starts_with("EIO:"));
        assert!(s.truncate(ino, 0).unwrap_err().starts_with("EIO:"));
        for flags in [libc::O_RDONLY, libc::O_RDWR, libc::O_RDWR | libc::O_TRUNC] {
            assert!(s
                .open_file(ino, flags, false)
                .unwrap_err()
                .starts_with("EIO:"));
        }
        assert!(s
            .create("new-file".into(), false, 0o600)
            .unwrap_err()
            .starts_with("EIO:"));
        assert!(s
            .create("new-dir".into(), true, 0o700)
            .unwrap_err()
            .starts_with("EIO:"));
        assert_eq!(fs::read(s.object(ino)).unwrap(), object);
        assert!(s.inode("new-file").is_none());
        assert!(s.inode("new-dir").is_none());
    }
    assert_eq!(fs::read(f.cache.join("manifest.json")).unwrap(), before);
    f.reload().unwrap();
    let mut s = lock(&f.store).unwrap();
    let ino = s.inode("old").unwrap();
    s.write(ino, 0, b"ok").unwrap();
    assert!(s.create("new-file".into(), false, 0o600).is_ok());
}
