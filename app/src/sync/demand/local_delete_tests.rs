use super::*;

fn delete(store: &Arc<Mutex<Store>>, path: &str, trash: &Path) -> Result<(), String> {
    local_delete::run(store, path, Some(trash)).and_then(|outcome| match outcome.partial {
        Some(e) => Err(e),
        None => Ok(()),
    })
}

#[test]
fn on_demand_delete_cached_content_is_recoverable_locally() {
    let (mount, cache, remote, temp) = tests::quota_fixture();
    let mut s = Store::load(&mount, &cache, remote).unwrap();
    let ino = s.inode("old").unwrap();
    s.hydrate(ino).unwrap();
    let bytes = fs::read(s.object(ino)).unwrap();
    let store = Arc::new(Mutex::new(s));
    let trash = temp.path().join("Trash");
    delete(&store, "old", &trash).unwrap();
    let entries: Vec<_> = fs::read_dir(trash.join("files")).unwrap().collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(
        fs::read(entries[0].as_ref().unwrap().path()).unwrap(),
        bytes
    );
    assert!(lock(&store).unwrap().inode("old").is_none());
}

#[test]
fn on_demand_delete_busy_placeholder_is_not_downloaded_or_removed() {
    let (mount, cache, remote, temp) = tests::quota_fixture();
    let mut s = Store::load(&mount, &cache, remote).unwrap();
    let ino = s.inode("old").unwrap();
    s.downloading.insert(ino);
    let store = Arc::new(Mutex::new(s));
    let error = delete(&store, "old", &temp.path().join("Trash")).unwrap_err();
    assert!(error.starts_with("EBUSY"));
    let s = lock(&store).unwrap();
    assert_eq!(s.inode("old"), Some(ino));
    assert!(!s.object(ino).exists());
    assert!(s.manifest.deletes.is_empty());
}

#[test]
fn on_demand_delete_large_placeholder_never_creates_trash_or_cache() {
    let (mount, cache, remote, temp) = tests::quota_fixture();
    let mut s = Store::load(&mount, &cache, remote).unwrap();
    let ino = s.inode("old").unwrap();
    s.manifest.nodes.get_mut(&ino).unwrap().size = 1 << 30;
    let store = Arc::new(Mutex::new(s));
    let trash = temp.path().join("Trash");
    delete(&store, "old", &trash).unwrap();
    let s = lock(&store).unwrap();
    assert!(!trash.exists());
    assert!(!s.object(ino).exists());
    assert_eq!(s.report.downloaded, 0);
    assert_eq!(s.manifest.deletes.len(), 1);
    assert!(s.manifest.local_deletes.is_empty());
    assert!(s.inode("old").is_none());
}

#[test]
fn on_demand_delete_mixed_directory_recovers_only_local_subset() {
    let (mount, cache, remote, temp) = tests::quota_fixture();
    let mut s = Store::load(&mount, &cache, remote).unwrap();
    s.insert("folder".into(), true, None);
    let mut entry = s
        .node(s.inode("old").unwrap())
        .unwrap()
        .baseline
        .clone()
        .unwrap();
    entry.path = "folder/cloud".into();
    s.insert(entry.path.clone(), false, Some(entry.clone()));
    entry.path = "folder/local".into();
    let local = s.insert(entry.path.clone(), false, Some(entry));
    persist(&s.object(local), b"data").unwrap();
    s.manifest.nodes.get_mut(&local).unwrap().cached = true;
    let store = Arc::new(Mutex::new(s));
    let trash = temp.path().join("Trash");
    delete(&store, "folder", &trash).unwrap();
    let copies: Vec<_> = fs::read_dir(trash.join("files"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(copies.len(), 1);
    assert_eq!(fs::read(copies[0].join("local")).unwrap(), b"data");
    assert!(!copies[0].join("cloud").exists());
    let s = lock(&store).unwrap();
    assert_eq!(s.report.downloaded, 0);
    assert!(s.inode("folder").is_none());
    assert_eq!(s.manifest.deletes.len(), 2);
}

#[test]
fn on_demand_delete_local_edit_is_preserved_without_conflict_sibling() {
    let (mount, cache, remote, temp) = tests::quota_fixture();
    let mut s = Store::load(&mount, &cache, remote).unwrap();
    let ino = s.create("draft".into(), false, 0o600).unwrap();
    s.write(ino, 0, b"my local draft").unwrap();
    let store = Arc::new(Mutex::new(s));
    let trash = temp.path().join("Trash");
    delete(&store, "draft", &trash).unwrap();
    let copy = fs::read_dir(trash.join("files"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert_eq!(fs::read(copy).unwrap(), b"my local draft");
    let s = lock(&store).unwrap();
    assert!(s.manifest.deletes.is_empty());
    assert!(!s.manifest.nodes.values().any(|n| !n.deleted && n.conflict));
}

#[test]
fn on_demand_delete_open_placeholder_refuses_without_hydration() {
    let (mount, cache, remote, temp) = tests::quota_fixture();
    let mut s = Store::load(&mount, &cache, remote).unwrap();
    let ino = s.inode("old").unwrap();
    s.open.insert(ino, 1);
    let store = Arc::new(Mutex::new(s));
    assert!(delete(&store, "old", &temp.path().join("Trash"))
        .unwrap_err()
        .starts_with("EBUSY"));
    let s = lock(&store).unwrap();
    assert_eq!(s.inode("old"), Some(ino));
    assert!(!s.object(ino).exists());
}

#[test]
fn on_demand_delete_failed_manifest_save_rolls_back_placeholder() {
    let (mount, cache, remote, temp) = tests::quota_fixture();
    let s = Store::load(&mount, &cache, remote).unwrap();
    let ino = s.inode("old").unwrap();
    fs::remove_file(cache.join("manifest.json")).unwrap();
    fs::create_dir(cache.join("manifest.json")).unwrap();
    let store = Arc::new(Mutex::new(s));
    assert!(delete(&store, "old", &temp.path().join("Trash")).is_err());
    let s = lock(&store).unwrap();
    assert_eq!(s.inode("old"), Some(ino));
    assert!(s.manifest.deletes.is_empty());
}

#[test]
fn on_demand_delete_rejects_root_and_preserve_mode() {
    let (mount, cache, remote, temp) = tests::quota_fixture();
    let mut s = Store::load(&mount, &cache, remote).unwrap();
    s.preserve_remote_originals = true;
    let store = Arc::new(Mutex::new(s));
    let trash = temp.path().join("Trash");
    assert!(delete(&store, "old", &trash)
        .unwrap_err()
        .starts_with("ENOTSUP"));
    lock(&store).unwrap().preserve_remote_originals = false;
    assert!(delete(&store, "", &trash)
        .unwrap_err()
        .starts_with("EINVAL"));
    assert!(!trash.exists());
    assert!(lock(&store).unwrap().inode("old").is_some());
}

#[test]
fn on_demand_delete_bad_trash_preserves_cached_source() {
    use std::os::unix::fs::symlink;
    let (mount, cache, remote, temp) = tests::quota_fixture();
    let mut s = Store::load(&mount, &cache, remote).unwrap();
    let ino = s.inode("old").unwrap();
    s.hydrate(ino).unwrap();
    let store = Arc::new(Mutex::new(s));
    let trash = temp.path().join("Trash");
    symlink(temp.path(), &trash).unwrap();
    assert!(delete(&store, "old", &trash).is_err());
    let s = lock(&store).unwrap();
    assert_eq!(s.inode("old"), Some(ino));
    assert!(s.manifest.deletes.is_empty());
    assert_eq!(fs::read(s.object(ino)).unwrap(), b"data");
}

#[test]
fn on_demand_delete_busy_child_keeps_parent_but_removes_other_children() {
    let (mount, cache, remote, temp) = tests::quota_fixture();
    let mut s = Store::load(&mount, &cache, remote).unwrap();
    s.insert("folder".into(), true, None);
    let mut e = s
        .node(s.inode("old").unwrap())
        .unwrap()
        .baseline
        .clone()
        .unwrap();
    e.path = "folder/busy".into();
    let busy = s.insert(e.path.clone(), false, Some(e.clone()));
    s.open.insert(busy, 1);
    e.path = "folder/free".into();
    s.insert(e.path.clone(), false, Some(e));
    let store = Arc::new(Mutex::new(s));
    assert!(delete(&store, "folder", &temp.path().join("Trash")).is_err());
    let s = lock(&store).unwrap();
    assert!(s.inode("folder").is_some());
    assert_eq!(s.inode("folder/busy"), Some(busy));
    assert!(s.inode("folder/free").is_none());
    assert_eq!(s.report.downloaded, 0);
}

#[test]
fn on_demand_delete_real_fuse_invalidates_deleted_placeholder() {
    if std::env::var_os("FNSYNC_FUSE_TEST").is_none() {
        return;
    }
    let (mountpoint, cache, remote, _temp) = tests::quota_fixture();
    let mut mount = DemandMount::start(&mountpoint, &cache, remote, Mode::TwoWay).unwrap();
    assert!(fs::metadata(mountpoint.join("old")).unwrap().is_file());
    assert!(mount.desktop.delete_allowed());
    assert_eq!(mount.desktop.delete_class("old"), Some("placeholder"));
    mount.delete("old").unwrap();
    assert_eq!(
        fs::metadata(mountpoint.join("old")).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    let s = lock(&mount.store).unwrap();
    assert_eq!(s.report.downloaded, 0);
    assert!(s.manifest.local_deletes.is_empty());
    drop(s);
    mount.stop().unwrap();
}

#[test]
fn fix026_a08_trash_copy_permissions_keep_owner_read_for_000_200_600() {
    use std::os::unix::fs::PermissionsExt;
    for mode in [0o000u32, 0o200, 0o600] {
        let (mount, cache, remote, temp) = tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, remote).unwrap();
        let ino = s.inode("old").unwrap();
        s.hydrate(ino).unwrap();
        let original = fs::read(s.object(ino)).unwrap();
        s.manifest.nodes.get_mut(&ino).unwrap().perm = mode as u16;
        let store = Arc::new(Mutex::new(s));
        let trash = temp.path().join("Trash");
        delete(&store, "old", &trash).unwrap_or_else(|e| panic!("delete with perm {mode:o} failed: {e}"));
        let copies: Vec<_> = fs::read_dir(trash.join("files")).unwrap().map(|e| e.unwrap().path()).collect();
        assert_eq!(copies.len(), 1);
        let copy_mode = fs::metadata(&copies[0]).unwrap().permissions().mode() & 0o777;
        assert_eq!(copy_mode, (mode & 0o777) | 0o400, "recovery copy must be owner-readable for perm {mode:o}");
        assert_eq!(fs::read(&copies[0]).unwrap(), original, "copy content must be verifiable for perm {mode:o}");
        // The original cache object's permissions are not modified by the copy.
        let s = lock(&store).unwrap();
        assert!(s.inode("old").is_none());
    }
}

#[test]
fn fix026_a08_ready_transaction_blocks_open_write_truncate() {
    let (mount, cache, remote, temp) = tests::quota_fixture();
    let mut s = Store::load(&mount, &cache, remote).unwrap();
    let ino = s.inode("old").unwrap();
    s.hydrate(ino).unwrap();
    let original = fs::read(s.object(ino)).unwrap();
    // Also a cached local-only file with no baseline: truncate(0) skips hydrate.
    let local = s.create("local-only".into(), false, 0o600).unwrap();
    s.write(local, 0, b"local bytes").unwrap();
    let local_before = fs::read(s.object(local)).unwrap();
    let node = s.node(ino).unwrap().clone();
    let local_node = s.node(local).unwrap().clone();
    s.manifest.local_deletes.push(local_delete::Transaction::ready_for_test(
        "ready-transaction", "old", temp.path().join("Trash"), vec![node]));
    s.manifest.local_deletes.push(local_delete::Transaction::ready_for_test(
        "ready-local", "local-only", temp.path().join("Trash"), vec![local_node]));
    s.save().unwrap();
    // Read-only open of a cached file (preview path) must not slip through.
    let err = s.open_file(ino, libc::O_RDONLY, false).unwrap_err();
    assert_eq!(errno(&err), libc::EBUSY, "open must be blocked while a ready transaction holds the path: {err}");
    let err = s.open_file(ino, libc::O_RDWR, false).unwrap_err();
    assert_eq!(errno(&err), libc::EBUSY, "write open must be blocked: {err}");
    let err = s.write(ino, 0, b"overwritten").unwrap_err();
    assert_eq!(errno(&err), libc::EBUSY, "write must be blocked: {err}");
    let err = s.truncate(ino, 0).unwrap_err();
    assert_eq!(errno(&err), libc::EBUSY, "truncate must be blocked: {err}");
    let err = s.truncate(local, 0).unwrap_err();
    assert_eq!(errno(&err), libc::EBUSY, "truncate(0) of a local-only cached file must be blocked: {err}");
    assert_eq!(fs::read(s.object(ino)).unwrap(), original, "source must be unchanged");
    assert_eq!(fs::read(s.object(local)).unwrap(), local_before, "local source must be unchanged");
}

#[test]
fn fix026_a08_ready_transaction_blocks_child_paths_and_allows_other_paths() {
    let (mount, cache, remote, temp) = tests::quota_fixture();
    let mut s = Store::load(&mount, &cache, remote).unwrap();
    let folder = s.insert("folder".into(), true, None);
    let child = s.create("folder/child".into(), false, 0o600).unwrap();
    s.write(child, 0, b"child bytes").unwrap();
    let original = fs::read(s.object(child)).unwrap();
    let other = s.create("other".into(), false, 0o600).unwrap();
    s.write(other, 0, b"other bytes").unwrap();
    let node = s.node(child).unwrap().clone();
    s.manifest.local_deletes.push(local_delete::Transaction::ready_for_test(
        "ready-folder", "folder", temp.path().join("Trash"), vec![node]));
    s.save().unwrap();
    // A child of the transaction root is busy.
    let err = s.write(child, 0, b"changed").unwrap_err();
    assert_eq!(errno(&err), libc::EBUSY, "child write must be blocked: {err}");
    assert_eq!(fs::read(s.object(child)).unwrap(), original);
    let err = s.truncate(child, 0).unwrap_err();
    assert_eq!(errno(&err), libc::EBUSY, "child truncate must be blocked: {err}");
    // An unrelated path remains writable.
    s.write(other, 0, b"new content").unwrap();
    assert_eq!(fs::read(s.object(other)).unwrap(), b"new content");
    let _ = folder;
}
