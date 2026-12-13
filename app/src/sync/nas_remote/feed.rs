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
    #[serde(default)]
    local_cursor: Option<crate::sync::client::LocalPublicationCursor>,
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
    fn checkpoint(&mut self, record: &Record) -> Result<(), String> {
        // Install the in-memory resume point only after atomic persistence succeeds.
        if let Some(path) = &self.path { save(path, record)?; }
        self.record = Some(record.clone());
        Ok(())
    }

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
    let local = remote.client.local_publications(initial.as_ref().and_then(|record|record.local_cursor.as_ref()))?;
    let full = initial.as_ref().is_none_or(|r| r.requires_full || unix_time().saturating_sub(r.full_at) >= FULL_INTERVAL);
    let (epoch, cursor) = initial.as_ref().map_or((0, 0), |r| (r.epoch, r.cursor));
    let Some(mut reply) = remote.client.pull_changes(epoch, cursor, full)? else {
        remote.feed.disabled = true;
        return remote.scan_classic(startup);
    };
    let reset = full || local.full || reply.reset || reply.epoch != epoch;
    if !reset && reply.head == cursor && reply.events.is_empty() && !reply.more
        && local.paths.is_empty() && !local.pending
        && initial.as_ref().is_some_and(|r| !r.pending) {
        return Ok(initial.unwrap().snapshot);
    }
    let mut record = if reset {
        // Anchor before a full scan: modifications during the walk are pulled next time.
        remote.stamps_dirty |= !remote.stamps.entries.is_empty();
        remote.stamps.entries.clear();
        let snapshot = remote.scan_classic(startup)?;
        Record { fingerprint, epoch: reply.epoch, cursor: reply.head, full_at: unix_time(),
            requires_full: false, pending: true, local_cursor: Some(local.cursor.clone()), snapshot }
    } else {
        initial.expect("a non-full pull has a complete previous snapshot")
    };
    if reset {
        remote.feed.checkpoint(&record)?;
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
            // next_cursor treats seq <= cursor as already processed. Apply
            // the same fence before interpreting paths, including unknown events.
            let unprocessed = crate::sync::client::feed::PullResponse {
                events: reply.events.iter().filter(|event| event.seq > record.cursor).cloned().collect(),
                ..reply.clone()
            };
            if let Some(mut paths) = changed_paths(&unprocessed, &root) {
                if !reset || local.pending {paths.extend(local.paths.iter().cloned());}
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
            record.pending = reply.more || local.pending;
            record.local_cursor = Some(local.cursor.clone());
            remote.feed.checkpoint(&record)?;
            if !reply.more || page == 15 { break; }
            reply = remote.client.pull_changes(record.epoch, record.cursor, false)?
                .ok_or("服务端停止支持变化拉取")?;
        }
    }
    if record.pending { return Err("同步视图正在构建：远端事件积压，已保存续接位置".into()); }
    Ok(record.snapshot)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_event_page_keeps_verified_cursor_and_snapshot_for_retry() {
        interrupted_event_fixture(false, false, false);
    }

    #[test]
    fn interrupted_full_scan_followup_keeps_anchor_and_snapshot_for_restart() {
        interrupted_event_fixture(true, false, false);
    }

    #[test]
    fn replayed_old_event_does_not_invalidate_a_verified_snapshot_after_restart() {
        interrupted_event_fixture(false, true, false);
    }

    #[test]
    fn full_checkpoint_does_not_replay_already_observed_local_publications() {
        interrupted_event_fixture(true, true, true);
    }

    fn interrupted_event_fixture(full: bool, replay: bool, local_publication: bool) {
        use crate::sync::client::{LoginSession, SyncClient, reconnect_tests::{frame,send,serve_task_control_counted}};
        use crate::sync::wire::{Context,KeyExchange};
        use crate::proto::{addr::Target,fnos_ws::b64_decode,ws::accept_key};
        use std::{io::{Read,Write},net::TcpListener,time::{Duration,Instant}};
        let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();
        let target=Target{host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
        let (finish,done)=std::sync::mpsc::channel();
        let server=std::thread::spawn(move || {
            let accept=|| {
                let deadline=Instant::now()+Duration::from_secs(5);
                loop {if let Ok((socket,_))=listener.accept(){socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();return socket;}assert!(Instant::now()<deadline,"event fixture accept timed out");std::thread::sleep(Duration::from_millis(2));}
            };
            let directory_reads=std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let control=serve_task_control_counted(accept(),directory_reads.clone());
            let mut event=accept();let mut bytes=Vec::new();
            while !bytes.ends_with(b"\r\n\r\n"){let mut byte=[0];event.read_exact(&mut byte).unwrap();bytes.push(byte[0]);}
            let head=String::from_utf8(bytes).unwrap();
            let header=|name:&str| head.lines().find_map(|line|line.split_once(':').filter(|(key,_)|key.eq_ignore_ascii_case(name)).map(|(_,value)|value.trim())).unwrap();
            write!(event,"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\nx-server-settings: CAEQACAB\r\n\r\n",accept_key(header("Sec-WebSocket-Key"))).unwrap();
            let fixed=Context::fixed().unwrap();let key=fixed.decrypt(&b64_decode(header("x-client")).unwrap()).unwrap();let exchange=KeyExchange::new().unwrap();
            let encrypted=fixed.encrypt(&exchange.public_key).unwrap();let mut peer=vec![0x0a,encrypted.len() as u8];peer.extend(encrypted);let mut envelope=vec![0x12,peer.len() as u8];envelope.extend(peer);send(&mut event,2,&envelope);
            let ctx=exchange.finish(&key).unwrap();assert_eq!(ctx.decrypt(&frame(&mut event).unwrap().1).unwrap(),b"\x1a\x00");send(&mut event,2,&ctx.encrypt(b"\x22\x05\x0a\x03nas").unwrap());assert_eq!(ctx.decrypt(&frame(&mut event).unwrap().1).unwrap(),b"\x2a\x00");
            let watch=ctx.decrypt(&frame(&mut event).unwrap().1).unwrap();assert!(watch.contains(&0x22));send(&mut event,2,&ctx.encrypt(b"\x32\x04\x08\x01\x2a\x00").unwrap());
            let mut cursors=Vec::new();
            for index in 0..3 {
                let mut socket=accept();let mut head=Vec::new();
                while !head.ends_with(b"\r\n\r\n"){let mut byte=[0];socket.read_exact(&mut byte).unwrap();head.push(byte[0]);}
                let head=String::from_utf8(head).unwrap();assert!(head.starts_with("POST /sync/event/pull "));
                let header=|name:&str| head.lines().find_map(|line|line.split_once(':').filter(|(key,_)|key.eq_ignore_ascii_case(name)).map(|(_,value)|value.trim())).unwrap();
                cursors.push(header("x-event-cursor").parse::<u64>().unwrap());
                if index==1 {write!(socket,"HTTP/1.1 500 Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();continue;}
                let sequence=if index==0 {6} else if full {8} else {7};
                let head=if full && index==2 {8} else {7};
                let events=if replay {
                    vec![serde_json::json!({"seq":5,"ops_hash":1,"event":{"Remove":[{"File":"/share/gone"}]}}),
                        serde_json::json!({"seq":sequence,"ops_hash":1,"event":{"Create":[{"File":"/outside/real"},1,1]}})]
                } else {vec![serde_json::json!({"seq":sequence,"ops_hash":1,"event":{"Remove":[{"File":"/share/gone"}]}})]};
                let plain=serde_json::json!({"epoch":9,"head":head,"events":events,"more":index==0,"reset":false}).to_string();
                let body=ctx.encrypt(plain.as_bytes()).unwrap();write!(socket,"HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).unwrap();socket.write_all(&body).unwrap();
            }
            done.recv_timeout(Duration::from_secs(4)).unwrap();drop(event);control.join().unwrap();(cursors,directory_reads.load(std::sync::atomic::Ordering::Relaxed))
        });
        let client=SyncClient::connect(LoginSession::login_password(target,"fixture","fixture").unwrap(),"/share".into()).unwrap();
        let dir=tempfile::tempdir().unwrap();let mut remote=NasRemote::new(client,Default::default()).persist_stamps(dir.path().join("stamps.json"));
        remote.feed.loaded=true;
        if local_publication { remote.client.local_publications(None).unwrap(); }
        let original=Record{fingerprint:fingerprint(&remote).unwrap(),epoch:9,cursor:5,full_at:unix_time(),requires_full:full,pending:false,local_cursor:None,snapshot:BTreeMap::from([("gone".into(),file("gone",false))])};
        save(remote.feed.path.as_ref().unwrap(),&original).unwrap();remote.feed.record=Some(original);
        if local_publication {
            let journal=remote.client.local_journal_for_test().unwrap();
            journal.begin("fixture-owner","/share/gone").unwrap();journal.finish("fixture-owner","/share/gone").unwrap();
        }
        let failed=scan(&mut remote,false);assert!(failed.is_err());
        let persisted:Record=serde_json::from_slice(&std::fs::read(remote.feed.path.as_ref().unwrap()).unwrap()).unwrap();
        let progress=(persisted.cursor,persisted.pending,persisted.snapshot.is_empty());
        assert_eq!(remote.feed.record.as_ref().unwrap().cursor,persisted.cursor);
        remote.feed.record=None;remote.feed.loaded=false;
        let recovered=scan(&mut remote,false).unwrap();assert_eq!(recovered.is_empty(),!replay || full);
        drop(remote);finish.send(()).unwrap();let (cursors,directory_reads)=server.join().unwrap();
        let anchor=if full {7} else {6};
        assert_eq!(progress,(anchor,true,!replay || full),"verified checkpoint was lost after the next page failed");
        assert_eq!(cursors,[5,anchor,anchor],"restart ignored the durable verified cursor");
        if local_publication {assert_eq!(directory_reads,1,"full snapshot replayed local changes already covered by its anchor");}
    }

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
    fn page_checkpoint_rename_failure_preserves_previous_memory_and_durable_progress() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("feed.json");
        let original = Record { fingerprint: "task".into(), epoch: 9, cursor: 5,
            full_at: 1, requires_full: false, pending: false, local_cursor: None,
            snapshot: BTreeMap::from([("gone".into(), file("gone", false))]) };
        save(&path, &original).unwrap();
        let mut feed = Feed { path: Some(dir.path().to_owned()), record: Some(original.clone()), ..Default::default() };
        let mut page = original; page.cursor = 6; page.pending = true; page.snapshot.clear();
        assert!(feed.checkpoint(&page).is_err());
        let memory = feed.record.as_ref().unwrap();
        let disk: Record = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        for record in [memory, &disk] {
            assert_eq!((record.cursor, record.pending), (5, false));
            assert!(record.snapshot.contains_key("gone"));
        }
        feed.path = Some(path.clone()); feed.checkpoint(&page).unwrap();
        let restored: Record = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!((restored.cursor, restored.pending), (6, true));
        assert!(restored.snapshot.is_empty());
    }

    #[test]
    fn failed_fence_save_must_be_retried_before_any_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let record = Record { fingerprint: "task".into(), epoch: 1, cursor: 7,
            full_at: 1, requires_full: false, pending: false, local_cursor: None, snapshot: BTreeMap::new() };
        let mut feed = Feed { path: Some(dir.path().to_owned()), record: Some(record), ..Default::default() };
        assert!(feed.require_reconcile().is_err());
        assert!(feed.require_reconcile().is_err(), "a previous failed save cannot authorize mutation");
    }

    #[test]
    fn mutation_fence_and_cursor_snapshot_survive_restart_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("feed.json");
        let record = Record { fingerprint: "task".into(), epoch: u64::MAX, cursor: 7,
            full_at: 1, requires_full: false, pending: false, local_cursor: None, snapshot: BTreeMap::from([("a".into(), file("a", false))]) };
        save(&path, &record).unwrap();
        let mut feed = Feed { path: Some(path.clone()), record: Some(record), ..Default::default() };
        feed.require_reconcile().unwrap();
        let restored: Record = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert!(restored.requires_full);
        assert_eq!((restored.epoch, restored.cursor), (u64::MAX, 7));
        assert_eq!(restored.snapshot["a"].fingerprint, "known");
    }

    #[test]
    #[ignore = "Requires private NAS account; probes epoch mismatch/restart without changing the server database"]
    fn live_026_epoch_reset_and_restart_reconcile_only_verified_directory_changes() {
        use crate::sync::client::{AccountAuth, SyncClient, uuid};
        let (_, _, accounts) = crate::session::load_saved();
        let account = accounts.first().expect("private NAS account");
        let auth = AccountAuth::for_account(account);
        let login = auth.login().unwrap();
        let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
        let evidence = PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
        std::fs::create_dir_all(&evidence).unwrap();
        let name = format!("fnsync-epoch-restart-{}", uuid().unwrap());
        let isolated = format!("{root}/{name}");
        std::fs::write(evidence.join("nas-path.txt"), &isolated).unwrap();
        let mut parent = SyncClient::connect(login.clone(), root.clone()).unwrap();
        parent.mkdir_new(&isolated).unwrap();
        let result = (|| -> Result<(), String> {
            let mut writer = SyncClient::connect(login.clone(), isolated.clone())?;
            writer.upload_new(&format!("{isolated}/keep.txt"), b"before", 1)?;
            writer.upload_new(&format!("{isolated}/gone.txt"), b"delete only this fixture", 1)?;
            let local = tempfile::tempdir().map_err(|e|e.to_string())?;
            let stamps = local.path().join("remote-stamps.json");
            let mut remote = NasRemote::new(SyncClient::connect(login.clone(), isolated.clone())?, Default::default()).persist_stamps(stamps.clone());
            let first = remote.scan_startup()?;
            if first.len() != 2 || !first.contains_key("keep.txt") || !first.contains_key("gone.txt") { return Err("initial epoch fixture not fully observed".into()); }
            let original: Record = serde_json::from_slice(&std::fs::read(local.path().join("remote-feed.json")).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?;
            let wrong_epoch = original.epoch ^ u64::MAX;
            let reset = remote.client.pull_changes(wrong_epoch, original.cursor, false)?.ok_or("reset pull unavailable")?;
            std::fs::write(evidence.join("epoch-mismatch-response.json"),serde_json::to_vec_pretty(&reset).unwrap()).map_err(|e|e.to_string())?;
            if !reset.reset || reset.epoch != original.epoch { return Err("NAS did not explicitly signal the mismatched epoch reset".into()); }
            drop(remote);
            let mut old = original.clone(); old.epoch = wrong_epoch;
            save(&local.path().join("remote-feed.json"), &old)?;
            let gone = writer.file_stamp(&format!("{isolated}/gone.txt"), 24)?;
            writer.remove(&format!("{isolated}/gone.txt"), &gone)?;
            let keep = writer.file_stamp(&format!("{isolated}/keep.txt"), 6)?;
            writer.upload_update(&format!("{isolated}/keep.txt"), b"after!", 2, &keep)?;
            writer.mkdir_new(&format!("{isolated}/new-dir"))?;
            writer.upload_new(&format!("{isolated}/new-dir/new.txt"), b"new child", 1)?;
            let mut remote = NasRemote::new(SyncClient::connect(login.clone(), isolated.clone())?, Default::default()).persist_stamps(stamps);
            let observed = remote.scan_startup()?;
            if observed.len() != 3 || observed.contains_key("gone.txt") || !observed.contains_key("new-dir/new.txt") {
                return Err("epoch reset failed to observe exact create/delete state".into());
            }
            let updated = observed.get("keep.txt").ok_or("updated file absent")?;
            if updated.mtime != 2 || updated.same_file_content(&first["keep.txt"]) { return Err("epoch reset accepted stale file content baseline".into()); }
            let out = evidence.join("keep-readback.bin");
            remote.read_to("keep.txt", None, &out)?;
            if std::fs::read(out).map_err(|e|e.to_string())? != b"after!" { return Err("reset content readback incorrect".into()); }
            let record: Record = serde_json::from_slice(&std::fs::read(local.path().join("remote-feed.json")).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?;
            if record.epoch != original.epoch || record.pending || record.requires_full || record.snapshot != observed { return Err("epoch/cursor/snapshot commit did not converge".into()); }
            std::fs::write(evidence.join("epoch-restart.json"),serde_json::to_vec_pretty(&serde_json::json!({"before":original,"restored":record,"observed":observed,"server_database_modified":false,"complete_readback_matches":true})).unwrap()).map_err(|e|e.to_string())?;
            Ok(())
        })();
        let cleanup = (|| -> Result<(), String> {
            let mut client = SyncClient::connect(login.clone(), isolated.clone())?;
            for entry in client.list_at(&isolated)? {
                if entry.is_dir {
                    if entry.name != "new-dir" { return Err("unexpected epoch fixture directory".into()); }
                    let dir = format!("{isolated}/new-dir");
                    for child in client.list_at(&dir)? {
                        if child.name != "new.txt" || child.is_dir { return Err("unexpected epoch fixture child".into()); }
                        let path = format!("{dir}/new.txt"); let stamp = client.file_stamp(&path,child.size)?; client.remove(&path,&stamp)?;
                    }
                    client.remove(&dir,&entry.directory_entry("new-dir".into()))?;
                } else {
                    if !matches!(entry.name.as_str(),"keep.txt"|"gone.txt") { return Err("unexpected epoch fixture file".into()); }
                    let path = format!("{isolated}/{}",entry.name); let stamp = client.file_stamp(&path,entry.size)?; client.remove(&path,&stamp)?;
                }
            }
            drop(client);
            let entry = parent.list_at(&root)?.into_iter().find(|entry|entry.name==name).ok_or("epoch fixture directory absent")?.directory_entry(name);
            parent.remove(&isolated,&entry)?;drop(parent);
            let form=auth.current_form()?;
            let rows=crate::tasks::connection_tests::device_api(&account.target,&form.token,"GET",&format!("page=1&pageSize=100&q={}",form.username))?;
            for row in rows["devices"].as_array().ok_or("device rows absent")?.iter().filter(|row|row["deviceId"]==form.device_id()&&row["username"]==form.username) {
                crate::tasks::connection_tests::device_api(&account.target,&form.token,"DELETE",&format!("connid={}",row["connid"].as_str().ok_or("connid absent")?))?;
            }
            std::fs::write(evidence.join("cleanup.json"),b"{\"own_fixture_and_rows_removed\":true,\"server_database_modified\":false}").map_err(|e|e.to_string())?;
            Ok(())
        })();
        println!("epoch reset/restart={result:?}; cleanup={cleanup:?}");result.unwrap();cleanup.unwrap();
    }
}
