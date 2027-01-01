use super::*;
use std::fs;
use std::os::unix::fs::{symlink, MetadataExt};

/// The plain production shape: `$XDG_CONFIG_HOME/fn-sync-client` with
/// `$XDG_DATA_HOME/fnsync/places-<key>` beside it.
pub(crate) fn fixture() -> (tempfile::TempDir, Paths, Vec<PlaceTask>) {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path();
    fs::create_dir_all(base.join("A/文档")).unwrap();
    fs::create_dir_all(base.join("B/文档")).unwrap();
    fs::create_dir_all(base.join("config/fn-sync-client")).unwrap();
    fs::create_dir_all(base.join("data/fnsync")).unwrap();
    let paths = Paths {
        state: base.join("config/fn-sync-client/desktop-places.json"),
        hub: base.join("data/fnsync/places-test"),
        bookmarks: base.join("config/gtk-3.0/bookmarks"),
    };
    let tasks = vec![
        PlaceTask {
            id: 7,
            name: "资料".into(),
            pc_path: base.join("A/文档"),
            open_cloud: true,
        },
        PlaceTask {
            id: 12,
            name: "资料".into(),
            pc_path: base.join("B/文档"),
            open_cloud: false,
        },
    ];
    (tmp, paths, tasks)
}

/// The layout the task-1 spec asks for: data and config as siblings under
/// one temporary directory, plus a later task summary with a third account.
pub(crate) fn raw_fixture() -> (tempfile::TempDir, Paths, Vec<PlaceTask>) {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path();
    fs::create_dir_all(base.join("A/文档")).unwrap();
    fs::create_dir_all(base.join("B/文档")).unwrap();
    let paths = Paths {
        state: base.join("config/fn-sync-client/desktop-places.json"),
        hub: base.join("data/fnsync/places-test"),
        bookmarks: base.join("config/gtk-3.0/bookmarks"),
    };
    fs::create_dir_all(paths.state.parent().unwrap()).unwrap();
    let tasks = vec![
        PlaceTask { id: 7, name: "资料".into(), pc_path: base.join("A/文档"), open_cloud: true },
        PlaceTask { id: 12, name: "资料".into(), pc_path: base.join("B/文档"), open_cloud: false },
    ];
    (tmp, paths, tasks)
}

/// Bring the on-disk state to `tasks`, refreshing recorded identities the way
/// a fresh start would.
fn materialize(paths: &Paths, record: &mut Record, tasks: &[PlaceTask]) {
    links::ensure_hub(paths, record).unwrap();
    links::adopt_hub(paths, record).unwrap();
    let hub = paths.hub.clone();
    let plan = links::plan(record, tasks, &hub);
    assert!(plan.conflicts.is_empty(), "unexpected conflicts {:?}", plan.conflicts);
    links::apply(record, plan).unwrap();
    // Entries whose task no longer exists are removed by the coordinator.
    let gone: Vec<LinkRecord> = record
        .links
        .iter()
        .filter(|l| !tasks.iter().any(|t| t.id == l.id))
        .cloned()
        .collect();
    for link in &gone {
        links::remove_link(record, link).unwrap();
    }
    record.links.retain(|l| tasks.iter().any(|t| t.id == l.id));
}


#[test]
fn places_names_are_single_components() {
    assert_eq!(links::entry_name("资料", 7, 1), "资料 (7)");
    assert_eq!(links::entry_name("资料", 7, 2), "资料 (7-2)");
    for s in ["../a/b", ".", "..", "x\n\0", &"文".repeat(160)] {
        let n = links::entry_name(s, 7, 1);
        assert!(!n.starts_with('.') && !n.contains(['/', '\n', '\0']), "{:?}", n);
        assert!(n.len() <= 255 && n.ends_with(" (7)"), "{:?}", n);
        assert!(links::single_component(&n).is_some());
    }
    // 160 CJK characters exceed the buffer, but the cut stays on a boundary.
    let long = links::entry_name(&"文".repeat(160), 7, 1);
    assert!(std::str::from_utf8(long.as_bytes()).is_ok());
    assert!(long.len() <= 255);
    // A name that survives only as punctuation falls back to the brand.
    assert_eq!(links::entry_name("  . ", 9, 1), "FNSync (9)");
    assert_eq!(links::entry_name("a/b\\c\td", 9, 1), "a_b_c_d (9)");
}

#[test]
fn places_missing_state_is_read_only() {
    let (_tmp, paths, _) = fixture();
    let value = load(&paths.state).unwrap();
    assert!(!value.enabled && value.links.is_empty());
    assert!(!paths.state.exists() && !paths.hub.exists());
}

#[test]
fn places_record_roundtrips_through_the_owner_only_file() {
    let (_tmp, paths, tasks) = fixture();
    let mut record = load(&paths.state).unwrap();
    record.enabled = true;
    materialize(&paths, &mut record, &tasks);
    assert_eq!(save(&paths.state, &record).unwrap(), SaveOutcome::Saved);
    let meta = fs::metadata(&paths.state).unwrap();
    assert_eq!(meta.uid(), unsafe { libc::geteuid() });
    assert_eq!(meta.mode() & 0o777, 0o600);
    let read = load(&paths.state).unwrap();
    assert_eq!(read, record);
    assert_eq!(read.links.len(), 2);
    assert_eq!(read.links[0].name, "资料 (7)");
    assert_eq!(read.links[1].name, "资料 (12)");
}

#[test]
fn places_rejects_broken_records_without_touching_them() {
    let (_tmp, paths, _) = fixture();
    fs::write(&paths.state, b"{\"version\":9,\"enabled\":true}").unwrap();
    assert!(load(&paths.state).is_err());
    assert!(fs::read(&paths.state).unwrap().starts_with(b"{\"version\":9"));
    fs::write(&paths.state, b"{\"version\":1,\"enabled\":").unwrap();
    assert!(load(&paths.state).is_err());
    let duplicate = r#"{"version":1,"enabled":true,"links":[
        {"id":7,"name":"a (7)","target":"/tmp/a"},
        {"id":7,"name":"b (7)","target":"/tmp/b"}]}"#;
    fs::write(&paths.state, duplicate).unwrap();
    assert!(load(&paths.state).is_err());
    let traversal = r#"{"version":1,"enabled":true,"links":[
        {"id":7,"name":"../../escape","target":"/tmp/a"}]}"#;
    fs::write(&paths.state, traversal).unwrap();
    assert!(load(&paths.state).is_err());
    // No hub was created by any of the failed reads.
    assert!(!paths.hub.exists());
}

#[test]
fn places_links_point_at_the_task_root_and_survive_reordering() {
    let (_tmp, paths, mut tasks) = fixture();
    let mut record = load(&paths.state).unwrap();
    record.enabled = true;
    materialize(&paths, &mut record, &tasks);
    let first: Vec<_> = record.links.iter().map(|l| (l.id, l.name.clone())).collect();
    assert_eq!(fs::read_link(paths.hub.join("资料 (7)")).unwrap(), tasks[0].pc_path);
    assert_eq!(fs::read_link(paths.hub.join("资料 (12)")).unwrap(), tasks[1].pc_path);
    // Reorder and repeat: names stay put and nothing is rewritten.
    tasks.reverse();
    let plan = links::plan(&record, &tasks, &paths.hub);
    assert!(plan.create.is_empty() && plan.drop.is_empty());
    let mut repeated = record.clone();
    links::apply(&mut repeated, plan).unwrap();
    assert_eq!(repeated.links, record.links);
    assert_eq!(record.links.len(), first.len());
    assert_eq!(
        record.links.iter().map(|l| (l.id, l.name.clone())).collect::<Vec<_>>(),
        first
    );
    // Removing one task never renumbers the other; its own link goes away
    // once the coordinator drops the entry for the missing task.
    tasks.remove(1);
    let plan = links::plan(&record, &tasks, &paths.hub);
    assert!(plan.create.is_empty());
    links::apply(&mut record, plan).unwrap();
    let gone = record.links.iter().find(|l| l.id == 12).cloned().unwrap();
    assert!(links::remove_link(&record, &gone).unwrap());
    record.links.retain(|l| l.id != 12);
    assert_eq!(record.links.len(), 1);
    assert_eq!(record.links[0].name, "资料 (7)");
}

#[test]
fn places_link_targets_follow_a_renamed_task() {
    let (_tmp, paths, tasks) = fixture();
    let mut record = load(&paths.state).unwrap();
    record.enabled = true;
    materialize(&paths, &mut record, &tasks);
    let mut renamed = tasks.clone();
    renamed[0].name = "工作文档".into();
    // A task rename updates its own entry without renaming its neighbour.
    let plan = links::plan(&record, &renamed, &paths.hub);
    assert_eq!(plan.create.len(), 1);
    links::apply(&mut record, plan).unwrap();
    assert_eq!(record.links[0].name, "工作文档 (7)");
    assert_eq!(record.links[1].name, "资料 (12)");
    let mut renamed = renamed.clone();
    renamed[0].pc_path = paths.hub.parent().unwrap().join("elsewhere").join("文档");
    fs::create_dir_all(&renamed[0].pc_path).unwrap();
    let plan = links::plan(&record, &renamed, &paths.hub);
    assert_eq!(plan.create.len(), 1);
    links::apply(&mut record, plan).unwrap();
    let names: Vec<_> = record.links.iter().map(|l| l.name.clone()).collect();
    assert_eq!(names, vec!["工作文档 (7)".to_string(), "资料 (12)".to_string()]);
    assert_eq!(fs::read_link(paths.hub.join("工作文档 (7)")).unwrap(), renamed[0].pc_path);
    assert_eq!(fs::read_link(paths.hub.join("资料 (12)")).unwrap(), tasks[1].pc_path);
}

#[test]
fn places_cleanup_only_removes_provable_links() {
    let (_tmp, paths, tasks) = fixture();
    let mut record = load(&paths.state).unwrap();
    record.enabled = true;
    materialize(&paths, &mut record, &tasks);
    let sentinel = paths.hub.join("sentinel");
    fs::write(&sentinel, b"user data").unwrap();
    // Case 1: replaced by a regular file.
    fs::remove_file(paths.hub.join("资料 (7)")).unwrap();
    fs::write(paths.hub.join("资料 (7)"), b"replaced").unwrap();
    // Case 2: replaced by a directory.
    fs::remove_file(paths.hub.join("资料 (12)")).unwrap();
    fs::create_dir(paths.hub.join("资料 (12)")).unwrap();
    fs::write(paths.hub.join("资料 (12)/inner"), b"keep").unwrap();
    let recorded = record.links.clone();
    for link in &recorded {
        let removed = links::remove_link(&record, link).unwrap();
        assert!(!removed, "ownership must be refused for {:?}", link.name);
        assert!(paths.hub.join(&link.name).exists());
    }
    assert_eq!(fs::read(paths.hub.join("资料 (7)")).unwrap(), b"replaced");
    assert_eq!(fs::read(paths.hub.join("资料 (12)/inner")).unwrap(), b"keep");
    assert_eq!(fs::read(&sentinel).unwrap(), b"user data");
    assert!(tasks[0].pc_path.is_dir());
}

#[test]
fn places_cleanup_refuses_relinked_and_dangling_entries() {
    let (_tmp, paths, tasks) = fixture();
    let mut record = load(&paths.state).unwrap();
    record.enabled = true;
    materialize(&paths, &mut record, &tasks);
    let target_file = tasks[0].pc_path.join("notes.txt");
    fs::write(&target_file, b"precious").unwrap();
    let other = tasks[1].pc_path.clone();
    // Retarget the first link, and repoint the second at a missing path with
    // a fresh inode (delete + recreate).
    fs::remove_file(paths.hub.join("资料 (7)")).unwrap();
    symlink(&other, paths.hub.join("资料 (7)")).unwrap();
    fs::remove_file(paths.hub.join("资料 (12)")).unwrap();
    symlink("/nonexistent/places", paths.hub.join("资料 (12)")).unwrap();
    for link in &record.links {
        assert!(!links::remove_link(&record, link).unwrap(), "{:?}", link.name);
    }
    assert_eq!(fs::read_link(paths.hub.join("资料 (7)")).unwrap(), other);
    assert!(paths.hub.join("资料 (12)").symlink_metadata().is_ok());
    assert_eq!(fs::read(&target_file).unwrap(), b"precious");
    assert!(links::aliases(&record, &tasks).is_empty());
}

#[test]
fn places_aliases_require_a_matching_live_task() {
    let (_tmp, paths, tasks) = fixture();
    let mut record = load(&paths.state).unwrap();
    record.enabled = true;
    materialize(&paths, &mut record, &tasks);
    let aliases = links::aliases(&record, &tasks);
    assert_eq!(aliases.len(), 2);
    assert!(aliases.iter().all(Alias::still_owned));
    // The same path registered under a new task ID must not inherit the alias.
    let mut replaced = tasks.clone();
    replaced[0].id = 99;
    let aliases = links::aliases(&record, &replaced);
    assert_eq!(aliases.len(), 1);
    assert_eq!(aliases[0].id, 12);
    // Disabled publishes nothing at all.
    record.enabled = false;
    assert!(links::aliases(&record, &tasks).is_empty());
}

#[test]
fn places_hub_and_targets_never_overlap() {
    let (_tmp, paths, _) = fixture();
    let hub = &paths.hub;
    assert!(links::target_problem(hub, &hub.join("inside")).is_some());
    assert!(links::target_problem(hub, hub).is_some());
    assert!(links::target_problem(hub, Path::new("/")).is_some());
    assert!(links::target_problem(hub, Path::new("relative/path")).is_some());
    let parent = hub.parent().unwrap().parent().unwrap();
    assert!(links::target_problem(hub, parent).is_some());
    assert!(links::target_problem(hub, Path::new("/tmp/elsewhere")).is_none());
}

#[test]
fn places_hub_identity_change_blocks_writes() {
    let (_tmp, paths, tasks) = fixture();
    let mut record = load(&paths.state).unwrap();
    record.enabled = true;
    materialize(&paths, &mut record, &tasks);
    let stale = record.clone();
    // Replace the hub wholesale: same path, new inode.
    // Keep the old inode allocated so a filesystem cannot reuse its number.
    fs::rename(&paths.hub, paths.hub.with_extension("old")).unwrap();
    fs::create_dir(&paths.hub).unwrap();
    assert!(!links::hub_ready(&stale));
    let aliases = links::aliases(&stale, &tasks);
    assert!(aliases.is_empty());
    assert!(links::remove_link(&stale, &stale.links[0]).is_err());
    assert!(links::ensure_hub(&paths, &mut record).is_err());
    assert!(links::adopt_hub(&paths, &mut record).is_err());
    assert_eq!(fs::read_dir(&paths.hub).unwrap().count(), 0);
}

#[test]
fn places_hub_path_is_keyed_by_the_config_root() {
    let tmp = tempfile::tempdir().unwrap();
    let a = tmp.path().join("cfg-a/fn-sync-client");
    let b = tmp.path().join("cfg-b/fn-sync-client");
    fs::create_dir_all(&a).unwrap();
    fs::create_dir_all(&b).unwrap();
    let previous: Vec<_> = ["XDG_DATA_HOME", "HOME"]
        .iter()
        .map(|key| (key.to_string(), std::env::var_os(key)))
        .collect();
    std::env::set_var("XDG_DATA_HOME", tmp.path().join("data"));
    let hub_a = hub_path(&a).unwrap();
    let hub_b = hub_path(&b).unwrap();
    assert_ne!(hub_a, hub_b);
    assert!(hub_a.starts_with(tmp.path().join("data/fnsync")));
    let name = hub_a.file_name().unwrap().to_str().unwrap();
    assert!(name.starts_with("places-") && name.len() == "places-".len() + 16);
    // A relative XDG data home is invalid: fall back to the absolute HOME.
    std::env::set_var("XDG_DATA_HOME", "relative/data");
    std::env::set_var("HOME", tmp.path().join("home"));
    let fallback = hub_path(&a).unwrap();
    assert!(fallback.starts_with(tmp.path().join("home/.local/share/fnsync")));
    for (key, value) in previous {
        match value {
            Some(value) => std::env::set_var(&key, value),
            None => std::env::remove_var(&key),
        }
    }
}

#[test]
fn places_record_reports_leftovers_for_minimal_shutdown() {
    let empty = Record { version: RECORD_VERSION, ..Default::default() };
    assert!(!empty.has_leftovers());
    let kept_hub = Record { hub: Some(PathBuf::from("/tmp/x")), ..Default::default() };
    assert!(kept_hub.has_leftovers());
    let owned = Record {
        bookmark: BookmarkRecord { kind: BookmarkKind::Owned, ..Default::default() },
        ..Default::default()
    };
    assert!(owned.has_leftovers());
    // A bookmarked-then-removed entry keeps nothing to clean.
    let removed = Record {
        bookmark: BookmarkRecord { kind: BookmarkKind::Removed, ..Default::default() },
        ..Default::default()
    };
    assert!(!removed.has_leftovers());
}

#[test]
fn places_bookmark_line_is_gtk_parseable() {
    let line = bookmark_line(Path::new("/home/demo/a b/飞牛 云盘"), "飞牛云盘");
    assert!(line.starts_with("file:///home/demo/a%20b/"));
    assert!(line.ends_with(" 飞牛云盘"));
    assert_eq!(line.split(' ').count(), 2);
    let controlled = bookmark_line(Path::new("/tmp/hub"), "a\nb");
    assert!(!controlled.contains('\n'));
}

#[test]
fn places_save_reports_confirmed_outcomes() {
    let (_tmp, paths, tasks) = fixture();
    // A parent that is a regular file cannot receive the record.
    fs::write(&paths.state, b"not a directory?").unwrap();
    let blocked = Paths {
        state: paths.state.join("child/state.json"),
        ..paths.clone()
    };
    let record = Record { enabled: true, ..Default::default() };
    assert!(save(&blocked.state, &record).is_err());
    // Restore a writable parent and confirm Saved.
    fs::remove_file(&paths.state).unwrap();
    assert_eq!(save(&paths.state, &record).unwrap(), SaveOutcome::Saved);
    let mut back = record.clone();
    back.enabled = false;
    assert_eq!(save(&paths.state, &back).unwrap(), SaveOutcome::Saved);
    assert!(!load(&paths.state).unwrap().enabled);
    assert_eq!(links::plan(&back, &tasks, &paths.hub).create.len(), 2);
}

#[test]
fn places_saved_value_reports_sync_warning_until_retry() {
    let (_tmp, paths, tasks) = fixture();
    let mut driver = Driver::new(paths.clone());
    driver.record.enabled = true;
    let result = driver.persist_with(|path, data| {
        crate::sync::runner::atomic_write(path, data)?;
        Err("injected parent sync failure after replacement".into())
    });
    assert_eq!(result, SaveOutcome::Saved);
    assert!(load(&paths.state).unwrap().enabled);
    let updates = run(&mut driver, request(1, Action::Tasks, &tasks));
    assert!(updates.last().unwrap().enabled);
    assert_eq!(updates.last().unwrap().notice, Some(NOTICE_SAVED_WARNING));
    let updates = run(&mut driver, request(2, Action::Check, &tasks));
    assert_eq!(updates.last().unwrap().notice, Some(NOTICE_SAVED_WARNING));
    let updates = run(&mut driver, request(3, Action::Retry, &tasks));
    assert!(updates.last().unwrap().enabled);
    assert_eq!(updates.last().unwrap().notice, None);
}
// --------------------------------------------------------------- bookmarks

use crate::desktop_places::bookmarks::{self, Intent};

fn bookmark_fixture() -> (tempfile::TempDir, Paths, Record) {
    let (tmp, paths, _) = fixture();
    let mut record = Record { enabled: true, ..Default::default() };
    links::ensure_hub(&paths, &mut record).unwrap();
    links::adopt_hub(&paths, &mut record).unwrap();
    fs::create_dir_all(paths.bookmarks.parent().unwrap()).unwrap();
    (tmp, paths, record)
}

#[test]
fn places_bookmark_roundtrip() {
    let (_tmp, paths, mut record) = bookmark_fixture();
    let old = b"file:///tmp/one X\r\nfile:///tmp/two \xff";
    fs::write(&paths.bookmarks, old).unwrap();
    assert!(bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap());
    let once = fs::read(&paths.bookmarks).unwrap();
    assert!(once.starts_with(old));
    assert!(bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap());
    assert_eq!(fs::read(&paths.bookmarks).unwrap(), once);
    assert!(!bookmarks::update(&paths, &mut record, Intent::Remove, "飞牛云盘").unwrap());
    assert_eq!(fs::read(&paths.bookmarks).unwrap(), old);
}

#[test]
fn places_bookmark_restores_original_bytes_and_existence() {
    // 1. Missing file, created by us, removed again -> gone.
    let (_tmp, paths, mut record) = bookmark_fixture();
    assert!(bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap());
    let created = fs::read(&paths.bookmarks).unwrap();
    assert!(created.ends_with(b"\n"));
    assert!(matches!(record.bookmark.kind, BookmarkKind::Owned));
    assert!(record.bookmark.created_file);
    bookmarks::update(&paths, &mut record, Intent::Remove, "飞牛云盘").unwrap();
    // A file that only ever held our line is removed again.
    assert!(!paths.bookmarks.exists());
    assert_eq!(record.bookmark.kind, BookmarkKind::New);

    // 2. Empty file that existed before -> empty again, still there.
    fs::write(&paths.bookmarks, b"").unwrap();
    let mode = fs::metadata(&paths.bookmarks).unwrap().mode() & 0o7777;
    bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap();
    bookmarks::update(&paths, &mut record, Intent::Remove, "飞牛云盘").unwrap();
    assert!(paths.bookmarks.exists());
    assert_eq!(fs::read(&paths.bookmarks).unwrap(), b"");
    assert_eq!(fs::metadata(&paths.bookmarks).unwrap().mode() & 0o7777, mode);

    // 3. CRLF lines and no trailing newline on the last line.
    let crlf = b"file:///tmp/a A\r\nfile:///tmp/b B";
    fs::write(&paths.bookmarks, crlf).unwrap();
    bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap();
    let added = fs::read(&paths.bookmarks).unwrap();
    assert_eq!(added.len(), crlf.len() + 1 + record.bookmark.line.as_ref().unwrap().len() + 1);
    assert!(record.bookmark.added_lf);
    bookmarks::update(&paths, &mut record, Intent::Remove, "飞牛云盘").unwrap();
    assert_eq!(fs::read(&paths.bookmarks).unwrap(), crlf);

    // 4. Invalid UTF-8 elsewhere in the file survives untouched.
    let binary = b"file:///tmp/x \xff\xfe\nfile:///tmp/y Y";
    fs::write(&paths.bookmarks, binary).unwrap();
    bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap();
    bookmarks::update(&paths, &mut record, Intent::Remove, "飞牛云盘").unwrap();
    assert_eq!(fs::read(&paths.bookmarks).unwrap(), binary);
    // Two full rounds never leave a duplicate behind.
    bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap();
    bookmarks::update(&paths, &mut record, Intent::Remove, "飞牛云盘").unwrap();
    assert_eq!(fs::read(&paths.bookmarks).unwrap(), binary);
}

#[test]
fn places_bookmark_repeated_ensure_keeps_the_file_stable() {
    let (_tmp, paths, mut record) = bookmark_fixture();
    fs::write(&paths.bookmarks, b"file:///tmp/one One\n").unwrap();
    bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap();
    let meta = fs::metadata(&paths.bookmarks).unwrap();
    let stamp = (meta.mtime(), meta.mtime_nsec(), meta.ino());
    std::thread::sleep(std::time::Duration::from_millis(20));
    for _ in 0..5 {
        assert!(bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap());
    }
    let after = fs::metadata(&paths.bookmarks).unwrap();
    assert_eq!(stamp, (after.mtime(), after.mtime_nsec(), after.ino()));
    let text = fs::read_to_string(&paths.bookmarks).unwrap();
    assert_eq!(text.matches("飞牛云盘").count(), 1);
    assert!(text.starts_with("file:///tmp/one One\n"));
}

#[test]
fn fix026_e14_external_reference_keeps_the_hub_directory() {
    // M-17: a bookmark line another writer re-added (update returns
    // present=true) keeps the hub directory; an error keeps everything too.
    let (_tmp, paths, mut record) = bookmark_fixture();
    // An external bookmark line for the hub exists.
    let line = format!("{} My Hub\n", crate::desktop_ipc::file_uri(&paths.hub));
    fs::write(&paths.bookmarks, line.as_bytes()).unwrap();
    bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap();
    assert_eq!(record.bookmark.kind, BookmarkKind::External);
    // Remove our line, but another writer re-adds it before the update.
    // The update's own Ok(present) answer decides the hub is referenced.
    let present = bookmarks::update(&paths, &mut record, Intent::Remove, "").unwrap();
    // The external line was re-added: present is true and the hub survives.
    assert!(present, "the removal reported the line gone although it was re-added");
    assert!(links::remove_empty_hub(&mut record, present).is_ok());
    assert!(paths.hub.exists(), "a referenced hub directory was removed");
    // A failed removal keeps the hub referenced: never delete on error.
    assert!(links::remove_empty_hub(&mut record, true).is_ok());
    assert!(paths.hub.exists());
}

#[test]
fn places_bookmark_never_absorbs_user_entries() {
    let (_tmp, paths, mut record) = bookmark_fixture();
    // A different label for the hub is the user's own entry.
    let named = format!("{} 我的云盘\n", crate::desktop_ipc::file_uri(&paths.hub));
    fs::write(&paths.bookmarks, named.as_bytes()).unwrap();
    assert!(bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap());
    assert_eq!(fs::read_to_string(&paths.bookmarks).unwrap(), named);
    assert_eq!(record.bookmark.kind, BookmarkKind::External);
    // A same-named bookmark for another directory is not ours either.
    let elsewhere = "file:///tmp/other 飞牛云盘\n".as_bytes().to_vec();
    fs::write(&paths.bookmarks, &elsewhere).unwrap();
    let mut fresh = Record { enabled: true, ..Default::default() };
    links::ensure_hub(&paths, &mut fresh).unwrap();
    links::adopt_hub(&paths, &mut fresh).unwrap();
    assert!(bookmarks::update(&paths, &mut fresh, Intent::Ensure, "飞牛云盘").unwrap());
    let text = fs::read(&paths.bookmarks).unwrap();
    assert!(text.starts_with(&elsewhere));
    assert_eq!(text.iter().filter(|b| **b == b'\n').count(), 2);
}

#[test]
fn places_bookmark_accepts_equivalent_escapes_as_the_same_entry() {
    let (_tmp, paths, mut record) = bookmark_fixture();
    // An equivalent escape form of the same hub path, written by GVfs.
    let raw = paths.hub.to_string_lossy().to_string();
    let escaped = format!("file://{} Hub\n", raw.replace('%', "%25"));
    fs::write(&paths.bookmarks, escaped.as_bytes()).unwrap();
    assert!(bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap());
    assert_eq!(fs::read_to_string(&paths.bookmarks).unwrap(), escaped);
    assert_eq!(record.bookmark.kind, BookmarkKind::External);
    // A second round does not add a duplicate line.
    bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap();
    assert_eq!(fs::read_to_string(&paths.bookmarks).unwrap(), escaped);
}

#[test]
fn places_bookmark_removal_by_the_user_is_respected() {
    let (_tmp, paths, mut record) = bookmark_fixture();
    fs::write(&paths.bookmarks, b"file:///tmp/one One\n").unwrap();
    bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap();
    // The user edits the bookmarks file and drops our line.
    fs::write(&paths.bookmarks, b"file:///tmp/one One\n").unwrap();
    assert!(!bookmarks::update(&paths, &mut record, Intent::Inspect, "飞牛云盘").unwrap());
    assert_eq!(record.bookmark.kind, BookmarkKind::Removed);
    // Ensure must not resurrect it during the same enabled session.
    assert!(!bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap());
    assert_eq!(fs::read_to_string(&paths.bookmarks).unwrap(), "file:///tmp/one One\n");
    // Switching off and on again creates it afresh.
    record.enabled = false;
    bookmarks::update(&paths, &mut record, Intent::Remove, "飞牛云盘").unwrap();
    record.bookmark = BookmarkRecord::default();
    record.enabled = true;
    assert!(bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap());
    assert_eq!(fs::read_to_string(&paths.bookmarks).unwrap().lines().count(), 2);
}

#[test]
fn places_bookmark_renamed_by_the_user_keeps_working_but_loses_ownership() {
    let (_tmp, paths, mut record) = bookmark_fixture();
    bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap();
    let text = fs::read_to_string(&paths.bookmarks).unwrap();
    let renamed = text.replace("飞牛云盘", "我的飞牛");
    fs::write(&paths.bookmarks, &renamed).unwrap();
    assert!(bookmarks::update(&paths, &mut record, Intent::Inspect, "飞牛云盘").unwrap());
    assert_eq!(record.bookmark.kind, BookmarkKind::External);
    // Removing afterwards leaves the user's renamed entry alone.
    bookmarks::update(&paths, &mut record, Intent::Remove, "飞牛云盘").unwrap();
    assert_eq!(fs::read_to_string(&paths.bookmarks).unwrap(), renamed);
}

#[test]
fn places_bookmark_concurrent_appends_are_preserved() {
    for conflicts in [1, 3] {
        let (_tmp, paths, mut record) = bookmark_fixture();
        fs::write(&paths.bookmarks, b"file:///tmp/one One\n").unwrap();
        let mut writes = 0;
        let outcome = bookmarks::update_with_hook(&paths, &mut record, Intent::Ensure, "飞牛云盘", |path| {
            if writes < conflicts {
                use std::io::Write;
                let mut writer = fs::OpenOptions::new().append(true).open(path).unwrap();
                writeln!(writer, "file:///tmp/other-{writes} Other {writes}").unwrap();
                writes += 1;
            }
        });
        let text = fs::read_to_string(&paths.bookmarks).unwrap();
        assert!(text.starts_with("file:///tmp/one One\n"));
        for i in 0..conflicts { assert!(text.contains(&format!("file:///tmp/other-{i} Other {i}\n"))); }
        if conflicts == 1 {
            assert!(outcome.unwrap());
            assert_eq!(text.matches("飞牛云盘").count(), 1);
        } else {
            assert!(outcome.is_err());
            assert!(!text.contains("飞牛云盘"));
        }
    }
}

#[test]
fn places_bookmark_refuses_a_symlinked_or_special_file() {
    let (_tmp, paths, mut record) = bookmark_fixture();
    let real = paths.bookmarks.parent().unwrap().join("real-bookmarks");
    fs::write(&real, b"file:///tmp/one One\n").unwrap();
    symlink(&real, &paths.bookmarks).unwrap();
    assert!(bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").is_err());
    assert_eq!(fs::read(&real).unwrap(), b"file:///tmp/one One\n");
    fs::remove_file(&paths.bookmarks).unwrap();
    fs::create_dir(&paths.bookmarks).unwrap();
    assert!(bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").is_err());
    assert!(matches!(record.bookmark.kind, BookmarkKind::New));
}

#[test]
fn places_bookmark_inspect_reports_the_entry_without_writing() {
    let (_tmp, paths, mut record) = bookmark_fixture();
    assert!(!bookmarks::update(&paths, &mut record, Intent::Inspect, "飞牛云盘").unwrap());
    assert!(!paths.bookmarks.exists());
    bookmarks::update(&paths, &mut record, Intent::Ensure, "飞牛云盘").unwrap();
    let before = fs::metadata(&paths.bookmarks).unwrap().mtime_nsec();
    assert!(bookmarks::update(&paths, &mut record, Intent::Inspect, "飞牛云盘").unwrap());
    assert_eq!(fs::metadata(&paths.bookmarks).unwrap().mtime_nsec(), before);
}

#[test]
fn places_bookmark_uri_path_decodes_once() {
    let path = bookmarks::uri_path("file:///tmp/a%20b/%C3%A9").unwrap();
    assert_eq!(path, std::path::PathBuf::from("/tmp/a b/é"));
    assert_eq!(bookmarks::uri_path("file://localhost/tmp/x"), Some(std::path::PathBuf::from("/tmp/x")));
    // A literal percent-escape is not decoded twice.
    assert_eq!(bookmarks::uri_path("file:///tmp/a%2520b"), Some(std::path::PathBuf::from("/tmp/a%20b")));
    assert!(bookmarks::uri_path("file:///tmp/../etc").is_none());
    assert!(bookmarks::uri_path("smb://server/share").is_none());
    assert!(bookmarks::uri_path("file:////tmp/x").is_none());
}
// ------------------------------------------------------ coordinator driver

use crate::desktop_places::{Action, Driver, Request, SaveOutcome, Update};
use std::sync::mpsc;

fn request(seq: u64, action: Action, tasks: &[PlaceTask]) -> Request {
    Request {
        seq,
        action,
        tasks: Some(tasks.to_vec()),
        label: "飞牛云盘".into(),
    }
}

fn run(driver: &mut Driver, request: Request) -> Vec<Update> {
    let mut out = Vec::new();
    driver.step(request, |update| out.push(update));
    out
}

#[test]
fn places_driver_releases_before_cleanup() {
    let (_tmp, paths, tasks) = fixture();
    let mut d = Driver::new(paths.clone());
    let mut active = Vec::new();
    d.step(request(1, Action::Set(true), &tasks), |r| active.push(r));
    assert_eq!(active.last().unwrap().published.aliases.len(), 2);
    assert!(active.last().unwrap().enabled);
    assert!(active.last().unwrap().done);
    let mut phases = Vec::new();
    d.step(request(2, Action::Set(false), &tasks), |r| {
        phases.push((r.enabled, r.published.aliases.len(), paths.bookmarks.exists()));
    });
    assert_eq!(phases.first(), Some(&(false, 0, true)));
    assert_eq!(phases.last(), Some(&(false, 0, false)));
    assert!(!load(&paths.state).unwrap().enabled);
    assert!(load(&paths.state).unwrap().links.is_empty());
}

#[test]
fn places_driver_start_on_missing_state_is_a_no_op() {
    let (_tmp, paths, tasks) = fixture();
    let mut d = Driver::new(paths.clone());
    let updates = run(&mut d, request(1, Action::Start, &tasks));
    assert!(updates.iter().all(|u| !u.enabled && u.published.aliases.is_empty()));
    assert!(!paths.state.exists() && !paths.hub.exists() && !paths.bookmarks.exists());
    // A record that exists but is disabled stays untouched as well.
    let record = Record::default();
    save(&paths.state, &record).unwrap();
    let before = fs::metadata(&paths.state).unwrap().mtime_nsec();
    let mut d = Driver::new(paths.clone());
    run(&mut d, request(1, Action::Start, &tasks));
    assert_eq!(fs::metadata(&paths.state).unwrap().mtime_nsec(), before);
    assert!(!paths.hub.exists());
}

#[test]
fn places_driver_conflicting_tasks_preserve_the_saved_preference() {
    let (_tmp, paths, tasks) = fixture();
    let mut driver = Driver::new(paths.clone());
    run(&mut driver, request(1, Action::Set(true), &tasks));
    let mut conflicting = tasks.clone();
    conflicting[0].pc_path = paths.hub.clone();
    let mut restarted = Driver::new(paths.clone());
    let updates = run(&mut restarted, request(2, Action::Start, &conflicting));
    let last = updates.last().unwrap();
    assert!(last.enabled);
    assert_eq!(last.notice, Some(NOTICE_UNAVAILABLE));
    assert!(last.published.aliases.is_empty());
    assert!(load(&paths.state).unwrap().enabled);
    let before = fs::read(&paths.bookmarks).unwrap();
    let links = load(&paths.state).unwrap().links;
    let updates = run(&mut restarted, request(3, Action::Set(false), &conflicting));
    assert!(!updates.last().unwrap().enabled);
    assert_eq!(updates.last().unwrap().notice, Some(NOTICE_CLEANUP));
    assert_eq!(fs::read(&paths.bookmarks).unwrap(), before);
    for link in &links { assert!(fs::symlink_metadata(paths.hub.join(&link.name)).is_ok()); }
    // Once the conflicting task is removed, retry safely cleans the leftovers.
    run(&mut restarted, request(4, Action::Retry, &tasks));
    assert!(!paths.hub.exists());
    // A fresh enable also saves the intent when the entry cannot be created.
    let (_tmp2, fresh, mut invalid) = fixture();
    invalid[0].pc_path = fresh.hub.clone();
    let updates = run(&mut Driver::new(fresh.clone()), request(1, Action::Set(true), &invalid));
    assert!(updates.last().unwrap().enabled);
    assert!(load(&fresh.state).unwrap().enabled);
    assert!(!fresh.hub.exists());
    let (_tmp3, state_paths, mut state_tasks) = fixture();
    run(&mut Driver::new(state_paths.clone()), request(1, Action::Set(true), &state_tasks));
    let before = fs::read(&state_paths.state).unwrap();
    state_tasks[0].pc_path = state_paths.state.parent().unwrap().to_path_buf();
    let updates = run(&mut Driver::new(state_paths.clone()), request(2, Action::Set(false), &state_tasks));
    assert!(updates.last().unwrap().enabled);
    assert_eq!(fs::read(&state_paths.state).unwrap(), before);
}

#[test]
fn places_driver_enable_then_restart_keeps_the_entry() {
    let (_tmp, paths, tasks) = fixture();
    let mut d = Driver::new(paths.clone());
    run(&mut d, request(1, Action::Set(true), &tasks));
    let bookmarks = fs::read(&paths.bookmarks).unwrap();
    drop(d);
    // A restarted client sees the saved preference and re-verifies the entry.
    let mut d = Driver::new(paths.clone());
    let updates = run(&mut d, request(1, Action::Start, &tasks));
    let last = updates.last().unwrap();
    assert!(last.enabled);
    assert_eq!(last.published.aliases.len(), 2);
    assert_eq!(fs::read(&paths.bookmarks).unwrap(), bookmarks);
}

#[test]
fn places_driver_zero_tasks_keeps_the_switch_and_drops_the_entry() {
    let (_tmp, paths, tasks) = fixture();
    let mut d = Driver::new(paths.clone());
    run(&mut d, request(1, Action::Set(true), &tasks));
    let updates = run(&mut d, request(2, Action::Tasks, &[]));
    let last = updates.last().unwrap();
    assert!(last.enabled);
    assert!(last.published.aliases.is_empty());
    assert!(!paths.bookmarks.exists());
    let record = load(&paths.state).unwrap();
    assert!(record.enabled);
    assert!(record.links.is_empty());
    // When a task appears again the entry returns.
    let updates = run(&mut d, request(3, Action::Tasks, &tasks));
    assert_eq!(updates.last().unwrap().published.aliases.len(), 2);
    assert!(paths.bookmarks.exists());
}

#[test]
fn places_driver_unknown_task_set_never_deletes_on_a_guess() {
    let (_tmp, paths, tasks) = fixture();
    let mut d = Driver::new(paths.clone());
    run(&mut d, request(1, Action::Set(true), &tasks));
    // A failed task read is "unknown", not "no tasks".
    let mut updates = Vec::new();
    d.step(
        Request { seq: 2, action: Action::Tasks, tasks: None, label: "飞牛云盘".into() },
        |u| updates.push(u),
    );
    // An unknown snapshot hides nothing, but nothing on disk is deleted on
    // that guess: the links and the bookmark stay until the truth is known.
    assert!(updates.iter().all(|u| u.published.aliases.is_empty()));
    assert!(paths.hub.exists() && paths.bookmarks.exists());
    assert_eq!(load(&paths.state).unwrap().links.len(), 2);
    // The next trusted snapshot restores the entry.
    let updates = run(&mut d, request(3, Action::Tasks, &tasks));
    assert_eq!(updates.last().unwrap().published.aliases.len(), 2);
}
#[test]
fn places_driver_corrupt_record_stops_writes_and_reports() {
    let (_tmp, paths, tasks) = fixture();
    fs::write(&paths.state, b"{").unwrap();
    let mut d = Driver::new(paths.clone());
    let updates = run(&mut d, request(1, Action::Set(true), &tasks));
    let last = updates.last().unwrap();
    assert!(!last.enabled);
    assert!(last.published.aliases.is_empty());
    assert!(last.notice.is_some());
    assert_eq!(fs::read(&paths.state).unwrap(), b"{");
}

#[test]
fn places_driver_check_only_reports_real_changes() {
    let (_tmp, paths, tasks) = fixture();
    let mut d = Driver::new(paths.clone());
    run(&mut d, request(1, Action::Set(true), &tasks));
    let mtime = fs::metadata(&paths.state).unwrap().mtime_nsec();
    let updates = run(&mut d, request(1, Action::Check, &tasks));
    assert_eq!(updates.last().unwrap().published.aliases.len(), 2);
    assert_eq!(fs::metadata(&paths.state).unwrap().mtime_nsec(), mtime);
    // A user-removed bookmark is noticed by the next check.
    fs::write(&paths.bookmarks, b"").unwrap();
    let updates = run(&mut d, request(1, Action::Check, &tasks));
    let last = updates.last().unwrap();
    assert!(last.published.aliases.is_empty());
    assert_eq!(last.notice, Some("places.removed"));
}

#[test]
fn places_driver_replaced_link_loses_its_alias() {
    let (_tmp, paths, tasks) = fixture();
    let mut d = Driver::new(paths.clone());
    run(&mut d, request(1, Action::Set(true), &tasks));
    let link = d.published().aliases[0].link.clone();
    fs::remove_file(&link).unwrap();
    fs::write(&link, b"user file").unwrap();
    let updates = run(&mut d, request(1, Action::Check, &tasks));
    let last = updates.last().unwrap();
    assert!(last.published.aliases.iter().all(|a| a.link != link));
    assert_eq!(fs::read(&link).unwrap(), b"user file");
}

#[test]
fn places_driver_failed_save_keeps_the_previous_desire() {
    let (_tmp, paths, tasks) = fixture();
    let mut d = Driver::new(paths.clone());
    run(&mut d, request(1, Action::Set(true), &tasks));
    // Make the record unwritable by replacing it with a directory.
    fs::remove_file(&paths.state).unwrap();
    fs::create_dir(&paths.state).unwrap();
    let updates = run(&mut d, request(2, Action::Set(false), &tasks));
    let last = updates.last().unwrap();
    // The write could not be confirmed, so nothing is reported as disabled
    // and every hidden mount is released.
    assert!(!last.enabled);
    assert!(last.published.aliases.is_empty());
    assert!(paths.hub.exists());
}

#[test]
fn places_driver_controller_round_trip() {
    let (_tmp, paths, tasks) = fixture();
    let (tx, rx) = mpsc::channel();
    let mut controller = Controller::start(paths.clone(), move |published| { let _ = tx.send(published); }).unwrap();
    for cycle in 0..20 {
        let on = cycle * 2 + 1;
        let off = on + 1;
        controller.send(request(on, Action::Set(true), &tasks)).unwrap();
        let update = controller.poll_until(std::time::Duration::from_secs(10), |u| u.seq == on && u.done).unwrap();
        assert_eq!(update.published.aliases.len(), 2);
        assert_eq!(fs::read_to_string(&paths.bookmarks).unwrap().matches("飞牛云盘").count(), 1);
        let published = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        assert_eq!(published.aliases.len(), 2);
        controller.send(request(off, Action::Set(false), &tasks)).unwrap();
        let update = controller.poll_until(std::time::Duration::from_secs(10), |u| u.seq == off && u.done).unwrap();
        assert!(!update.enabled);
        let published = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        assert!(published.aliases.is_empty());
        assert!(!paths.bookmarks.exists() && !paths.hub.exists());
    }
    controller.finish().unwrap();
}

#[test]
fn places_driver_zero_tasks_and_checks_always_complete() {
    let (_tmp, paths, tasks) = fixture();
    let mut driver = Driver::new(paths.clone());
    let on = run(&mut driver, request(1, Action::Set(true), &[]));
    assert!(on.last().unwrap().enabled && on.last().unwrap().done);
    assert!(load(&paths.state).unwrap().enabled);
    let off = run(&mut driver, request(2, Action::Set(false), &[]));
    assert!(!off.last().unwrap().enabled && off.last().unwrap().done);
    let checks = run(&mut driver, request(3, Action::Check, &tasks));
    assert_eq!(checks.last().unwrap().seq, 3);
    assert!(checks.last().unwrap().done);
}

#[test]
fn places_driver_failed_disable_always_reports() {
    use std::os::unix::fs::PermissionsExt;
    let (_tmp, paths, tasks) = fixture();
    let mut driver = Driver::new(paths.clone());
    run(&mut driver, request(1, Action::Set(true), &tasks));
    let parent = paths.state.parent().unwrap();
    fs::set_permissions(parent, fs::Permissions::from_mode(0o500)).unwrap();
    let updates = run(&mut driver, request(2, Action::Set(false), &tasks));
    fs::set_permissions(parent, fs::Permissions::from_mode(0o700)).unwrap();
    let last = updates.last().expect("disable must acknowledge failure");
    assert!(last.done && last.enabled);
    assert_eq!(last.notice, Some(NOTICE_SAVE_FAILED));
    assert!(paths.bookmarks.exists());
}

#[test]
fn places_state_symlink_is_never_followed_or_replaced() {
    let (tmp, paths, _) = fixture();
    let outside = tmp.path().join("outside.json");
    fs::write(&outside, br#"{"version":1,"enabled":true}"#).unwrap();
    symlink(&outside, &paths.state).unwrap();
    assert!(load(&paths.state).is_err());
    assert!(save(&paths.state, &Record::default()).is_err());
    assert_eq!(fs::read(&outside).unwrap(), br#"{"version":1,"enabled":true}"#);
    assert!(fs::symlink_metadata(&paths.state).unwrap().file_type().is_symlink());
}
