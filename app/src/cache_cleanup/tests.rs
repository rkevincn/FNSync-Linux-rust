use super::*;
use std::os::unix::fs::symlink;
use std::path::PathBuf;

fn fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("config");
    let cache = config.join("tasks/task-7/cache");
    fs::create_dir_all(cache.join("objects")).unwrap();
    fs::write(config.join("tasks.json"), b"{\"tasks\":[]}").unwrap();
    fs::write(cache.join("lock"), b"").unwrap();
    let content = b"verified download";
    let entry = serde_json::json!({"path":"doc.txt","is_dir":false,"size":content.len(),"mtime":1,
        "fingerprint":crate::sync::delta::fingerprint_reader(content.as_slice(),1024).unwrap(),"version":1,"content_version":1,"generation":0});
    let node = serde_json::json!({"ino":2,"path":"doc.txt","size":content.len(),"is_dir":false,"cached":true,
        "pinned":false,"dirty":false,"deleted":false,"conflict":false,"unbased":false,"local_only":false,"baseline":entry,"last_access":0});
    let manifest = serde_json::json!({"format":1,"mountpoint":"/tmp/fnsync-cleanup-test-root","nodes":{"2":node},
        "renames":[],"deletes":[],"migration_backup":null,"export_backup":null,"name_issues":{},"ambiguous_names":{},"future_field":"preserve"});
    fs::write(cache.join("objects/2"), content).unwrap();
    fs::write(cache.join("manifest.json"), serde_json::to_vec(&manifest).unwrap()).unwrap();
    (tmp, config, cache)
}

#[test]
fn cleanup_inspection_then_cleanup_keeps_manifest_and_recovery() {
    let (_tmp, config, cache) = fixture();
    fs::create_dir(cache.join("recovery")).unwrap();
    fs::write(cache.join("recovery/edited"), b"unuploaded edit").unwrap();
    let before = fs::read(cache.join("manifest.json")).unwrap();
    let preview = clean(&config, &[], Duration::ZERO, true).unwrap();
    assert_eq!(preview.available, 17);
    assert_eq!(preview.freed, 0);
    assert_eq!(fs::read(cache.join("manifest.json")).unwrap(), before);
    let result = clean(&config, &[], Duration::ZERO, false).unwrap();
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!((result.freed,result.files), (17,1));
    assert!(!cache.join("objects/2").exists());
    let manifest = read_json(&cache.join("manifest.json")).unwrap().0;
    assert_eq!(manifest["nodes"]["2"]["cached"], false);
    assert_eq!(manifest["future_field"], "preserve");
    assert_eq!(fs::read(cache.join("recovery/edited")).unwrap(), b"unuploaded edit");
}

#[test]
fn cleanup_preserves_known_tasks_pinned_edits_pending_and_modified_objects() {
    for flag in ["pinned", "dirty", "deleted", "conflict", "unbased", "local_only"] {
        let (_tmp, config, cache) = fixture();
        let mut manifest = read_json(&cache.join("manifest.json")).unwrap().0;
        manifest["nodes"]["2"][flag] = Value::Bool(true);
        fs::write(cache.join("manifest.json"), serde_json::to_vec(&manifest).unwrap()).unwrap();
        let summary = clean(&config,&[],Duration::ZERO,false).unwrap();
        assert_eq!(summary.freed,0,"{flag}");
        assert!(cache.join("objects/2").exists());
    }
    let (_tmp, config, cache) = fixture();
    assert_eq!(clean(&config,&[7],Duration::ZERO,false).unwrap().freed,0);
    fs::write(config.join("tasks.json"), b"{\"tasks\":[{\"id\":7,\"pc_path\":\"/tmp/known-task\"}]}").unwrap();
    assert_eq!(clean(&config,&[],Duration::ZERO,false).unwrap().freed,0);
    fs::write(config.join("tasks.json"), b"{\"tasks\":[]}").unwrap();
    fs::write(cache.join("objects/2"), b"unuploaded change").unwrap();
    assert_eq!(clean(&config,&[],Duration::ZERO,false).unwrap().freed,0);
    assert_eq!(fs::read(cache.join("objects/2")).unwrap(), b"unuploaded change");
    let mut manifest=read_json(&cache.join("manifest.json")).unwrap().0;
    manifest["renames"]=serde_json::json!([{"pending":"intent"}]);
    fs::write(cache.join("manifest.json"),serde_json::to_vec(&manifest).unwrap()).unwrap();
    assert_eq!(clean(&config,&[],Duration::ZERO,false).unwrap().freed,0);
}

#[test]
fn cleanup_rejects_unknown_state_links_hardlinks_and_live_locks() {
    let (_tmp, config, cache) = fixture();
    let object=cache.join("objects/2");
    let held=cache_lock(&cache).unwrap();
    assert_eq!(clean(&config,&[],Duration::ZERO,false).unwrap().skipped_tasks,1);
    drop(held);
    fs::hard_link(&object,config.join("keep")).unwrap();
    assert_eq!(clean(&config,&[],Duration::ZERO,false).unwrap().freed,0);
    fs::remove_file(config.join("keep")).unwrap();
    fs::rename(&object,config.join("keep")).unwrap();
    symlink(config.join("keep"),&object).unwrap();
    assert_eq!(clean(&config,&[],Duration::ZERO,false).unwrap().freed,0);
    assert!(config.join("keep").exists());
    fs::write(config.join("tasks.json"),b"broken").unwrap();
    assert!(clean(&config,&[],Duration::ZERO,false).is_err());
    fs::write(config.join("tasks.json"),b"{\"tasks\":[]}").unwrap();
    fs::rename(cache.join("manifest.json"),config.join("saved-manifest")).unwrap();
    symlink(config.join("saved-manifest"),cache.join("manifest.json")).unwrap();
    assert_eq!(clean(&config,&[],Duration::ZERO,false).unwrap().skipped_tasks,1);
}

#[test]
fn cleanup_automatic_age_and_log_compaction_preserve_current_data() {
    let (_tmp, config, cache) = fixture();
    let age=Duration::from_secs(7*86400);
    assert_eq!(clean(&config,&[],age,false).unwrap().freed,0);
    File::open(cache.join("objects/2")).unwrap().set_modified(SystemTime::now()-Duration::from_secs(8*86400)).unwrap();
    assert_eq!(clean(&config,&[],age,false).unwrap().freed,17);
    let path=config.join("logs.sqlite3");
    let db=rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE history (seq INTEGER PRIMARY KEY, detail TEXT); INSERT INTO history VALUES (1,'keep');").unwrap();
    for id in 2..80 { db.execute("INSERT INTO history VALUES (?,?)",rusqlite::params![id,"x".repeat(8192)]).unwrap(); }
    db.execute("DELETE FROM history WHERE seq>1",[]).unwrap();
    drop(db);
    assert!(compact_logs(&config).unwrap()>0);
    let db=rusqlite::Connection::open(&path).unwrap();
    assert_eq!(db.query_row("SELECT detail FROM history WHERE seq=1",[],|r|r.get::<_,String>(0)).unwrap(),"keep");
}

#[test]
fn cleanup_mounts_inside_cache_are_always_excluded() {
    let root=Path::new("/tmp/cache A");
    assert!(mount_inside("12 1 0:2 / /tmp/cache\\040A/objects rw - fuse other rw",root));
    assert!(!mount_inside("12 1 0:2 / /tmp/cache\\040AB rw - ext4 /dev/other rw",root));
}

#[test]
fn cleanup_task_alias_and_parent_traversal_cannot_enter_configuration() {
    let (tmp, config, cache) = fixture();
    let alias=tmp.path().join("alias"); symlink(&config,&alias).unwrap();
    for root in [alias.join("tasks/task-7/cache"), config.join("../config/tasks/task-7/cache")] {
        fs::write(config.join("tasks.json"),serde_json::to_vec(&serde_json::json!({"tasks":[{"id":8,"pc_path":root}]})).unwrap()).unwrap();
        assert!(clean(&config,&[],Duration::ZERO,false).is_err());
        assert!(cache.join("objects/2").exists());
    }
}

#[test]
fn cleanup_replacement_during_commit_keeps_new_edit_and_recovery() {
    let (_tmp, config, cache) = fixture();
    let summary = clean_with_hook(&config, &[], Duration::ZERO, false, |_| {
        fs::write(cache.join("objects/2"), b"new unuploaded edit").unwrap();
    }).unwrap();
    assert_eq!(summary.freed, 0);
    assert!(!summary.errors.is_empty());
    let manifest = read_json(&cache.join("manifest.json")).unwrap().0;
    assert_eq!(manifest["nodes"]["2"]["cached"], true);
    assert_eq!(manifest["nodes"]["2"]["dirty"], true);
    assert_eq!(fs::read(cache.join("objects/2")).unwrap(), b"new unuploaded edit");
    let recovery = fs::read_dir(cache.join("recovery")).unwrap().next().unwrap().unwrap().path();
    assert_eq!(fs::read(recovery).unwrap(), b"verified download");
}

#[test]
fn cleanup_edit_during_manifest_commit_keeps_a_protected_recovery_inode() {
    let (_tmp, config, cache) = fixture();
    let summary=clean_with_hook(&config,&[],Duration::ZERO,false,|retired| {
        fs::write(retired,b"edit during cleanup").unwrap();
    }).unwrap();
    assert_eq!(summary.freed,0);
    assert!(!summary.errors.is_empty());
    let manifest=read_json(&cache.join("manifest.json")).unwrap().0;
    assert_eq!(manifest["nodes"]["2"]["cached"],true);
    assert_eq!(manifest["nodes"]["2"]["dirty"],true);
    assert_eq!(fs::read(cache.join("objects/2")).unwrap(),b"edit during cleanup");
    let recovery=fs::read_dir(cache.join("recovery")).unwrap().next().unwrap().unwrap().path();
    assert_eq!(fs::read(recovery).unwrap(),b"edit during cleanup");
    assert_eq!(clean(&config,&[],Duration::ZERO,false).unwrap().freed,0);
}

#[test]
#[ignore = "writes an explicit isolated visual fixture"]
fn write_visual_cache_fixture() {
    let config=PathBuf::from(std::env::var_os("FNSYNC_CACHE_VISUAL_CONFIG").expect("explicit fixture root"));
    assert!(config.is_absolute() && config.to_string_lossy().contains("maintenance-20261218/visual-profile"));
    let cache=config.join("tasks/task-99/cache");
    assert!(!cache.exists());
    fs::create_dir_all(cache.join("objects")).unwrap();
    fs::write(cache.join("lock"),b"").unwrap();
    let mut nodes=serde_json::Map::new();
    for (ino,bytes,pinned,dirty) in [(2,2*1024*1024,false,false),(3,1024*1024,true,false),(4,1024*1024,false,true)] {
        let content=vec![ino as u8;bytes];
        let path=format!("file-{ino}.bin");
        let baseline=serde_json::json!({"path":path,"is_dir":false,"size":bytes,"mtime":1,
            "fingerprint":crate::sync::delta::fingerprint_reader(content.as_slice(),1024).unwrap(),"version":1,"content_version":1,"generation":0});
        nodes.insert(ino.to_string(),serde_json::json!({"ino":ino,"path":path,"size":bytes,"is_dir":false,
            "cached":true,"pinned":pinned,"dirty":dirty,"deleted":false,"conflict":false,"unbased":false,"local_only":false,"baseline":baseline,"last_access":0}));
        fs::write(cache.join("objects").join(ino.to_string()),content).unwrap();
    }
    let manifest=serde_json::json!({"format":1,"mountpoint":"/tmp/visual-retired-task","nodes":nodes,
        "renames":[],"deletes":[],"migration_backup":null,"export_backup":null,"name_issues":{},"ambiguous_names":{}});
    fs::write(cache.join("manifest.json"),serde_json::to_vec(&manifest).unwrap()).unwrap();
}

#[test]
fn removed_task_cleanup_retains_recycle_references_and_unknown_schema() {
    for phase in ["Queued", "Recycled", "Cancelled", "Restored"] {
        let (_tmp, config, cache) = fixture();
        let path = cache.join("manifest.json");
        let mut manifest = read_json(&path).unwrap().0;
        manifest["recycle_schema"] = serde_json::json!(1);
        manifest["recycle_records"] = serde_json::json!([{"items":[{"phase":phase,"object":{"ino":2}}]}]);
        fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        let before = fs::read(&path).unwrap();
        let result = clean(&config, &[], Duration::ZERO, false).unwrap();
        assert_eq!(result.freed, 0, "{phase}");
        assert_eq!(result.protected, 17, "{phase}");
        assert!(cache.join("objects/2").is_file()); assert_eq!(fs::read(&path).unwrap(), before);
    }
    let (_tmp, config, cache) = fixture();
    let path = cache.join("manifest.json"); let mut manifest = read_json(&path).unwrap().0;
    manifest["recycle_schema"] = serde_json::json!(2);
    fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let before = fs::read(&path).unwrap();
    let result = clean(&config, &[], Duration::ZERO, false).unwrap();
    assert_eq!(result.freed, 0); assert_eq!(result.skipped_tasks, 1); assert!(!result.errors.is_empty());
    assert_eq!(fs::read(&path).unwrap(), before); assert!(cache.join("objects/2").is_file());
}
