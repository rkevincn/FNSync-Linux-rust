use super::*;
fn fixture() -> (tempfile::TempDir, PathBuf, PathBuf, Store) {
    let (mount, cache, remote, dir) = super::tests::quota_fixture();
    let store = super::tests::load_store(&mount, &cache, remote).unwrap();
    (dir, mount, cache, store)
}
#[test]
fn review_private_import_cache_remains_private() {
    let (dir, mount, cache, mut s) = fixture();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o755)).unwrap();
    let file = mount.join("secret.txt");
    fs::write(&file, b"private-content").unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    s.import(&mount).unwrap();
    let object = s.object(s.inode("secret.txt").unwrap());
    println!(
        "source={:o}, object={:o}, cache={:o}",
        fs::metadata(file).unwrap().mode() & 0o777,
        fs::metadata(&object).unwrap().mode() & 0o777,
        fs::metadata(&cache).unwrap().mode() & 0o777
    );
    assert_eq!(
        fs::metadata(object).unwrap().mode() & 0o077,
        0,
        "private imported content must remain private in cache"
    );
}

#[test]
fn review_no_read_permission_file_can_export() {
    for mode in [0o200, 0o100, 0o000] {
        let (_dir, mount, _cache, mut s) = fixture();
        let ino = s.inode("old").unwrap();
        s.hydrate(ino).unwrap();
        s.set_attr(ino, Some(mode), None, None).unwrap();
        s.export(&mount).unwrap();
        let exported = mount.join("old");
        assert_eq!(fs::metadata(&exported).unwrap().mode() & 0o777, mode);
        fs::set_permissions(&exported, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(fs::read(exported).unwrap(), b"data");
    }
}
#[test]
fn review_directory_mode_survives_import_and_export() {
    let (_dir, mount, _cache, mut s) = fixture();
    fs::create_dir(mount.join("private-dir")).unwrap();
    fs::set_permissions(mount.join("private-dir"), fs::Permissions::from_mode(0o700)).unwrap();
    s.import(&mount).unwrap();
    let ino = s.inode("private-dir").unwrap();
    assert_eq!(
        s.attr(ino).unwrap().perm,
        0o700,
        "directory mode must survive entering on-demand view"
    );
    fs::write(mount.join("private-dir/file"), b"data").unwrap();
    s.import(&mount).unwrap();
    fs::remove_dir_all(mount.join("private-dir")).unwrap();
    s.set_attr(ino, Some(0o500), None, None).unwrap();
    s.export(&mount).unwrap();
    assert_eq!(
        fs::metadata(mount.join("private-dir")).unwrap().mode() & 0o777,
        0o500
    );
    assert_eq!(fs::read(mount.join("private-dir/file")).unwrap(), b"data");
    fs::set_permissions(mount.join("private-dir"), fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn mount_root_permissions_survive_export() {
    let (mount, cache, remote, _dir) = super::tests::quota_fixture();
    fs::set_permissions(&mount, fs::Permissions::from_mode(0o700)).unwrap();
    let mut s = super::tests::load_store(&mount, &cache, remote).unwrap();
    assert_eq!(s.attr(1).unwrap().perm, 0o700);
    s.set_attr(1, Some(0o500), None, None).unwrap();
    s.export(&mount).unwrap();
    assert_eq!(fs::metadata(&mount).unwrap().mode() & 0o777, 0o500);
    fs::set_permissions(&mount, fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn legacy_cache_directory_is_tightened_without_changing_contents() {
    let (mount, cache, remote, _dir) = super::tests::quota_fixture();
    let mut s = super::tests::load_store(&mount, &cache, remote.clone()).unwrap();
    let ino = s.inode("old").unwrap();
    s.hydrate(ino).unwrap();
    fs::set_permissions(s.object(ino), fs::Permissions::from_mode(0o644)).unwrap();
    fs::set_permissions(&cache, fs::Permissions::from_mode(0o755)).unwrap();
    drop(s);
    let s = super::tests::load_store(&mount, &cache, remote).unwrap();
    assert_eq!(fs::metadata(cache).unwrap().mode() & 0o777, 0o700);
    assert_eq!(fs::read(s.object(ino)).unwrap(), b"data");
    assert!(s.node(ino).unwrap().cached);
}

#[test]
fn failed_export_restores_root_permissions_and_preserves_external_file() {
    let (_dir, mount, _cache, mut s) = fixture();
    s.hydrate(s.inode("old").unwrap()).unwrap();
    s.set_attr(1, Some(0o500), None, None).unwrap();
    fs::write(mount.join("old"), b"external edit").unwrap();
    assert!(s.export(&mount).is_err());
    assert_eq!(fs::metadata(&mount).unwrap().mode() & 0o777, 0o500);
    assert_eq!(fs::read(mount.join("old")).unwrap(), b"external edit");
    fs::set_permissions(&mount, fs::Permissions::from_mode(0o700)).unwrap();
}
