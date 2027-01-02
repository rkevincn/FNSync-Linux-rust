//! Native suffix upload coverage. Temporary prefix read-back is test evidence;
//! it does not enable automatic resume or replace production checksum checks.
use super::*;
use crate::sync::{delta, gateway::Endpoint};
use std::sync::atomic::AtomicU64;

#[test]
#[ignore = "Requires explicit FNSYNC_LIVE_HOST, FNSYNC_LIVE_USER and FNSYNC_LIVE_PASSWORD; read-only event pull and removes only its own client row"]
fn live_event_pull_reports_gc_floor_and_cleans_its_client_record() {
    let host = std::env::var("FNSYNC_LIVE_HOST").unwrap();
    let user = std::env::var("FNSYNC_LIVE_USER").unwrap();
    let password = std::env::var("FNSYNC_LIVE_PASSWORD").unwrap();
    let port = std::env::var("FNSYNC_LIVE_PORT").ok().and_then(|value| value.parse().ok()).unwrap_or(5667);
    let target = Target { host, port, https: true };
    let api_target = Target { host: target.host.clone(), port: 5666, https: false };
    let auth = AccountAuth::with_credentials(target.clone(), &user, &password, false, None, String::new());
    let mut login = auth.login().unwrap();
    let root = login.shares().unwrap().into_iter().next().expect("account has an accessible share");
    let mut client = SyncClient::connect(login.clone(), root).unwrap();
    let mut result = Err("同步视图尚未就绪".to_owned());
    for _ in 0..60 {
        match client.pull_changes_with_floor(0, 0, true, None) {
            Ok(Some(reply)) => { result = Ok(Some(reply)); break; }
            Err(error) if feed::view_building(&error) => std::thread::sleep(std::time::Duration::from_secs(1)),
            other => { result = other; break; }
        }
    }
    let version = client.server.version;
    drop(client);
    let cleanup = (|| -> Result<(), String> {
        let form = auth.current_form()?;
        let query = format!("page=1&pageSize=100&q={}", form.username);
        let data = crate::tasks::connection_tests::device_api(&api_target, &form.token, "GET", &query)?;
        for row in data["devices"].as_array().ok_or("device rows missing")?
            .iter().filter(|row| row["deviceId"] == login.device_id && row["username"] == form.username) {
            let connid = row["connid"].as_str().ok_or("connid missing")?;
            crate::tasks::connection_tests::device_api(&api_target, &form.token, "DELETE", &format!("connid={connid}"))?;
        }
        Ok(())
    })();
    let reply = result.unwrap().expect("server supports event pull");
    println!("live server={version:?}, gc_floor={}, head={}, more={}, events={}",
        reply.gc_floor, reply.head, reply.more, reply.events.len());
    cleanup.unwrap();
}

impl SyncClient {
    /// Test fixture preparation only. Production scans verify every file's
    /// signature; production uploads still exercise their publication locks.
    pub(in crate::sync) fn seed_directory_fixture(&mut self, path: &str, content: &[u8]) -> Result<(), String> {
        let (parent, name) = path.rsplit_once('/').ok_or("fixture path invalid")?;
        let id = self.root.rsplit_once('/').and_then(|(_,name)|name.strip_prefix("sync-acceptance-"))
            .ok_or("fixture root invalid")?;
        if parent != self.root || id.len()!=36 || !id.bytes().enumerate().all(|(i,b)|
            if matches!(i,8|13|18|23) {b==b'-'} else {b.is_ascii_hexdigit()})
            || content.len()!=4096 || name.strip_suffix(".bin").and_then(|n|n.parse::<usize>().ok())
                .is_none_or(|index| index>=10000 || name!=format!("{index:05}.bin")) {
            return Err("fixture scope invalid".into());
        }
        let offer = self.request(Endpoint::Upload,"GET",path,vec![],&[("x-filesize",content.len().to_string())],4096)?;
        if offer.status!=200 || offer.header("x-offset").is_some_and(|offset| offset!="0") {
            return Err("fixture upload offer invalid".into());
        }
        let hash = blake3::hash(content).to_hex().to_string();
        let response = self.request(Endpoint::GenApply,"POST",path,content.to_vec(),&[
            ("x-version","0".into()),("x-sync-base-version","0".into()),("x-offset","0".into()),
            ("x-fmtime","1".into()),("x-file-ct","0".into()),("x-path-generation",upload_generation(&offer)?.to_string()),
            ("x-need-rsync","false".into()),("x-sync-conflict-mode","base-v1".into()),
            ("x-sync-content-hash",hash.clone()),("x-sync-target-file-len",content.len().to_string())],4096)?;
        if response.status!=200 || response.header("x-sync-content-hash").is_some_and(|actual| actual!=hash) {
            return Err(format!("fixture upload rejected: HTTP {}",response.status));
        }
        Ok(())
    }
}

#[test]
fn live_026_cleanup_verified_alignment_fixture() {
    let Ok(name) = std::env::var("FNSYNC_026_CLEANUP_ALIGNMENT_FIXTURE") else { return; };
    assert!(name.strip_prefix("fnsync-026-alignment-").is_some_and(|id| id.len()==36 && id.bytes().all(|b| b.is_ascii_hexdigit() || b==b'-')));
    let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap(); let isolated = format!("{root}/{name}");
    let evidence = std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap()).join(&name);
    assert_eq!(std::fs::read_to_string(evidence.join("nas-path.txt")).unwrap(), isolated);
    let expected = std::fs::read(evidence.join("source.bin")).unwrap();
    let (_, _, accounts) = crate::session::load_saved(); let login = AccountAuth::for_account(accounts.first().unwrap()).login().unwrap();
    let mut parent = SyncClient::connect(login.clone(), root.clone()).unwrap();
    let dir = parent.login.list(&root).unwrap().into_iter().find(|f| f.name==name).unwrap().directory_entry(name);
    let mut client = SyncClient::connect(login, isolated.clone()).unwrap();
    let files = client.login.list(&isolated).unwrap();
    let mut verified = Vec::new(); let mut locks = Vec::new();
    for file in files {
        let path = format!("{isolated}/{}", file.name);
        if file.is_dir {
            assert!(publication::is_publication_artifact(&file.name));
            let owners = client.login.list(&path).unwrap(); assert_eq!(owners.len(), 1);
            let owner = &owners[0]; assert!(owner.is_dir && owner.name.starts_with("owner-"));
            assert!(client.login.list(&format!("{path}/{}",owner.name)).unwrap().is_empty());
            locks.push(publication::PublicationLock { path, owner: owner.name.clone() });
        } else {
            assert!(file.name == "payload.bin" || file.name.starts_with('.') && file.name.ends_with(".tmp"));
            let output = evidence.join(format!("cleanup-{}.bin", verified.len()));
            client.download_to(&path, None, &output).unwrap();
            let actual = std::fs::read(output).unwrap();
            assert!(!actual.is_empty() && actual.len()<=expected.len() && actual==expected[..actual.len()]);
            let stamp = client.file_stamp(&path, file.size).unwrap(); verified.push((path,stamp));
        }
    }
    for lock in locks { lock.release(&mut client).unwrap(); }
    for (path,stamp) in verified { client.remove(&path,&stamp).unwrap(); }
    assert!(client.login.list(&isolated).unwrap().is_empty()); parent.remove(&isolated,&dir).unwrap();
    assert!(!parent.login.list(&root).unwrap().iter().any(|f| format!("{root}/{}",f.name)==isolated));
    println!("verified failed alignment fixture removed");
}

#[test]
fn live_026_production_native_upload_resume_and_content_binding() {
    if std::env::var("FNSYNC_026_NATIVE_ALIGNMENT_PROBE").as_deref() != Ok("1") { return; }
    let (_, _, accounts) = crate::session::load_saved();
    let login = AccountAuth::for_account(accounts.first().unwrap()).login().unwrap();
    let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let name = format!("fnsync-026-alignment-{}", uuid().unwrap());
    let isolated = format!("{root}/{name}");
    let evidence = std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap()).join(&name);
    std::fs::create_dir_all(&evidence).unwrap();
    std::fs::write(evidence.join("nas-path.txt"), &isolated).unwrap();
    let mut parent = SyncClient::connect(login.clone(), root.clone()).unwrap();
    parent.mkdir_new(&isolated).unwrap();
    let dir = parent.login.list(&root).unwrap().into_iter().find(|f| f.name == name).unwrap().directory_entry(name);
    let hints = ChangeHints::for_task(&evidence.join("connection.json"), &isolated).unwrap();
    let mut client = SyncClient::connect_with_hints(login.clone(), isolated.clone(), hints.clone()).unwrap();
    let mut seed = 19822u64;
    let raw: Vec<_> = (0..4*1024*1024).map(|_| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; seed as u8 }).collect();
    let source = evidence.join("source.bin");
    std::fs::write(&source, &raw).unwrap();
    let target = format!("{isolated}/payload.bin");
    let cancel = Arc::new(crate::traffic::Cancellation::default());
    crate::traffic::bind(cancel.clone());
    let interrupt = |client: &mut SyncClient, expected: Option<&crate::sync::remote::RemoteEntry>, mtime, test_path: &str| {
        let count = Arc::new(AtomicU64::new(0)); let seen = count.clone(); let stop = cancel.clone();
        let result = crate::traffic::upload_metrics(Arc::new(move |event| {
            if let crate::traffic::UploadEvent::Sent(n) = event {
                if seen.fetch_add(n, Ordering::Relaxed)+n >= 1024*1024 { stop.pause(); }
            }
        }), || client.upload_from(test_path, &source, mtime, expected));
        cancel.resume();
        if result.is_ok() { return Err("fixture did not interrupt".to_owned()); }
        std::thread::sleep(Duration::from_millis(500));
        Ok(())
    };
    let result = (|| -> Result<(), String> {
        interrupt(&mut client, None, 1, &target)?;
        client.retire_connection();
        client = SyncClient::connect_with_hints(login, isolated.clone(), hints)?;
        let resumed = client.upload_from(&target, &source, 1, None)?;
        println!("production raw restart: wire={} total={}", resumed.wire_bytes, raw.len());
        if resumed.delta || resumed.wire_bytes == 0 || resumed.wire_bytes >= raw.len() as u64 { return Err("production did not resume native raw suffix".into()); }
        let download = evidence.join("raw-readback.bin");
        client.download_to(&target, None, &download)?;
        if std::fs::read(&download).map_err(|e| e.to_string())? != raw { return Err("raw suffix differs".into()); }
        let observed=client.file_stamp(&target,raw.len() as u64)?;
        if observed.content_hash.as_ref().map(|hash|hash.as_str()) != Some(blake3::hash(&raw).to_hex().as_str()) {
            return Err("native upload did not retain the verified content baseline".into());
        }
        if std::fs::metadata(&download).map_err(|e|e.to_string())?.modified().map_err(|e|e.to_string())?
            .duration_since(std::time::UNIX_EPOCH).map_err(|e|e.to_string())?.as_secs()!=1 {
            return Err("native full download lost NAS mtime".into());
        }
        let mut readonly=SyncClient::connect_task(client.login.clone(),isolated.clone(),ChangeHints::default(),crate::model::Mode::DownloadOnly,None)?;
        readonly.download_to(&target,None,&evidence.join("readonly.bin"))?;
        if std::fs::read(evidence.join("readonly.bin")).map_err(|e|e.to_string())?!=raw {return Err("mode 2 readback differs".into());}
        drop(readonly);
        let before = client.file_stamp(&target, raw.len() as u64)?;
        let mut changed = raw.clone(); changed[1024*1024..3*1024*1024].fill(0x73);
        std::fs::write(&source, &changed).unwrap();
        interrupt(&mut client, Some(&before), 2, &target)?;
        let resumed = client.upload_from(&target, &source, 2, Some(&before))?;
        println!("production delta resume: wire={} content={}", resumed.wire_bytes, changed.len());
        if !resumed.delta || resumed.wire_bytes == 0 || resumed.wire_bytes >= 2*1024*1024 { return Err("production did not resume native delta suffix".into()); }
        client.download_to(&target, None, &download)?;
        if std::fs::read(&download).map_err(|e| e.to_string())? != changed { return Err("delta suffix differs".into()); }
        let before = client.file_stamp(&target, changed.len() as u64)?;
        std::fs::write(&source, &raw).unwrap();
        interrupt(&mut client, Some(&before), 3, &target)?;
        let mut mutated = raw.clone(); mutated[0] ^= 1;
        std::fs::write(&source, &mutated).unwrap();
        let restarted = client.upload_from(&target, &source, 3, Some(&before))?;
        println!("production source changed outside window: wire={} delta={}", restarted.wire_bytes, restarted.delta);
        if restarted.wire_bytes < 2*1024*1024 { return Err("changed complete entity reused an old prefix".into()); }
        client.download_to(&target, None, &download)?;
        if std::fs::read(&download).map_err(|e| e.to_string())? != mutated { return Err("changed source publication differs".into()); }
        if client.upload_from(&target, &source, 4, Some(&before)).is_ok() { return Err("stale expected revision was accepted locally".into()); }
        let raw_target = format!("{isolated}/changed-raw.bin");
        std::fs::write(&source, &raw).unwrap();
        interrupt(&mut client, None, 5, &raw_target)?;
        std::fs::write(&source, &mutated).unwrap();
        let offer = client.request(Endpoint::Upload, "GET", &raw_target, vec![], &[("x-filesize", raw.len().to_string())], 4096)?;
        let resume = resume::UploadResume::from_headers(offer.header("x-offset"), offer.header("x-diffmd5"), offer.header("x-sync-guard"));
        if resume.offset <= 4096 || resume.verified_offset(&mut std::fs::File::open(&source).unwrap())? != resume.offset {
            return Err("fixture did not preserve the matching native window".into());
        }
        let restarted = client.upload_from(&raw_target, &source, 5, None)?;
        println!("production raw changed with matching native window: offered={} wire={} total={}", resume.offset, restarted.wire_bytes, raw.len());
        if restarted.delta || restarted.wire_bytes != raw.len() as u64 { return Err("changed raw entity reused an old prefix".into()); }
        client.download_to(&raw_target, None, &download)?;
        if std::fs::read(&download).map_err(|e| e.to_string())? != mutated { return Err("raw changed source publication differs".into()); }
        Ok(())
    })();
    cancel.resume();
    let cleanup = (|| -> Result<(), String> {
        let entries = client.login.list(&isolated)?;
        if entries.iter().any(|f| f.is_dir || !matches!(f.name.as_str(), "payload.bin" | "changed-raw.bin")) { return Err("unknown temporary/lock remains; preserve evidence".into()); }
        for f in entries { let path = format!("{isolated}/{}", f.name); let stamp = client.file_stamp(&path, f.size)?; client.remove(&path, &stamp)?; }
        if !client.login.list(&isolated)?.is_empty() { return Err("fixture not empty".into()); }
        parent.remove(&isolated, &dir)?;
        if parent.login.list(&root)?.iter().any(|f| format!("{root}/{}", f.name)==isolated) { return Err("fixture remains".into()); }
        Ok(())
    })();
    println!("alignment cleanup={cleanup:?}; evidence={}", evidence.display());
    result.unwrap(); cleanup.unwrap();
}

fn report(label: &str, response: &Response) {
    let values: Vec<_> = [
        "x-offset",
        "x-diffmd5",
        "x-version",
        "x-sync-content-version",
        "x-path-generation",
        "x-sync-epoch",
        "x-sync-id",
        "x-sync-content-hash",
        "x-result",
    ]
    .into_iter()
    .filter_map(|key| response.header(key).map(|v| (key, v)))
    .collect();
    println!(
        "{label} header names: {:?}",
        response.headers.iter().map(|(k, _)| k).collect::<Vec<_>>()
    );
    println!(
        "{label}: status={} headers={values:?} guard_len={} body_len={}",
        response.status,
        response.header("x-sync-guard").map_or(0, str::len),
        response.body.len()
    );
    if response.status != 200 && response.body.len() < 1024 {
        println!("{label} error: {}", String::from_utf8_lossy(&response.body));
    }
}

#[test]
fn live_026_native_nonzero_upload_suffix_with_verified_temp() {
    if std::env::var("FNSYNC_026_SUFFIX_PROBE").as_deref() != Ok("1") {
        return;
    }
    let (_, _, accounts) = crate::session::load_saved();
    let login = AccountAuth::for_account(accounts.first().unwrap())
        .login()
        .unwrap();
    let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let name = format!("fnsync-026-suffix-{}", uuid().unwrap());
    let isolated = format!("{root}/{name}");
    let evidence = std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap())
        .join(&name);
    std::fs::create_dir_all(&evidence).unwrap();
    std::fs::write(evidence.join("nas-path.txt"), &isolated).unwrap();
    let mut parent = SyncClient::connect(login.clone(), root.clone()).unwrap();
    parent.mkdir_new(&isolated).unwrap();
    let dir = parent
        .login
        .list(&root)
        .unwrap()
        .into_iter()
        .find(|f| f.name == name)
        .unwrap()
        .directory_entry(name);
    let hints = ChangeHints::for_task(&evidence.join("connection.json"), &isolated).unwrap();
    let mut client = SyncClient::connect_with_hints(login, isolated.clone(), hints).unwrap();
    let generate = |mut state: u64, n| -> Vec<u8> {
        (0..n)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    };
    let original = generate(8311, 1024 * 1024);
    let replacement = generate(19822, 2 * 1024 * 1024);
    let source = evidence.join("original.bin");
    let update = evidence.join("replacement.bin");
    std::fs::write(&source, &original).unwrap();
    std::fs::write(&update, &replacement).unwrap();
    let target = format!("{isolated}/payload.bin");
    let cancel = Arc::new(crate::traffic::Cancellation::default());
    crate::traffic::bind(cancel.clone());
    let result = (|| -> Result<(), String> {
        client.upload_from(&target, &source, 1, None)?;
        let before = client.file_stamp(&target, original.len() as u64)?;
        let count = Arc::new(AtomicU64::new(0));
        let meter = count.clone();
        let interruption = cancel.clone();
        let stopped = crate::traffic::upload_metrics(
            Arc::new(move |event| {
                if let crate::traffic::UploadEvent::Sent(n) = event {
                    if meter.fetch_add(n, Ordering::Relaxed) + n >= 1048576 {
                        interruption.pause();
                    }
                }
            }),
            || client.upload_from(&target, &update, 2, Some(&before)),
        );
        cancel.resume();
        if stopped.is_ok() {
            return Err("fixture did not interrupt".into());
        }
        std::thread::sleep(Duration::from_millis(500));
        let cached = client.versions[&target];
        let reply = client.request(
            Endpoint::GenSign,
            "POST",
            &target,
            delta::signature(b"", 1024),
            &[
                ("x-fmtime", "2".into()),
                ("x-version", cached.0.to_string()),
                ("x-sync-base-version", cached.1.to_string()),
                ("x-sync-conflict-mode", "base-v1".into()),
            ],
            1024 * 1024,
        )?;
        report("suffix signature", &reply);
        if reply.status != 200 {
            return Err("native signature rejected".into());
        }
        let offset = reply
            .header("x-offset")
            .ok_or("no resume offset")?
            .parse::<u64>()
            .map_err(|_| "invalid offset")?;
        if offset == 0 || offset >= replacement.len() as u64 {
            return Err("no nonzero prefix to certify".into());
        }
        let checksum = reply
            .header("x-diffmd5")
            .ok_or("no native checksum")?
            .to_owned();
        let guard = reply
            .header("x-sync-guard")
            .ok_or("no publication guard")?
            .to_owned();
        let candidates: Vec<_> = client
            .login
            .list(&isolated)?
            .into_iter()
            .filter(|f| {
                !f.is_dir && f.name.starts_with('.') && f.name.ends_with(".tmp") && f.size == offset
            })
            .collect();
        if candidates.len() != 1 {
            return Err("cannot identify the sole native temporary prefix".into());
        }
        let temporary = format!("{isolated}/{}", candidates[0].name);
        let downloaded = evidence.join("verified-temp.bin");
        client.download_to(&temporary, None, &downloaded)?;
        let prefix = std::fs::read(&downloaded).map_err(|e| e.to_string())?;
        if prefix != replacement[..offset as usize] {
            return Err("temporary file does not match actual source prefix".into());
        }
        println!(
            "verified native prefix bytes={} standard_md5={} native_checksum={}",
            offset,
            crate::proto::authx::md5_hex(&prefix),
            checksum
        );
        if client.file_stamp(&target, before.size)? != before {
            return Err("target changed before suffix submission".into());
        }
        let mut body = std::fs::File::open(&update).map_err(|e| e.to_string())?;
        let remaining = replacement.len() as u64 - offset;
        let lock = publication::PublicationLock::new(&target)?;
        std::fs::write(
            evidence.join("publication-lock.json"),
            serde_json::to_vec(&lock).unwrap(),
        )
        .map_err(|e| e.to_string())?;
        lock.acquire_or_resume(&mut client)?;
        let submitted = (|| -> Result<(), String> {
            let extras = [
                ("x-version", cached.0.to_string()),
                ("x-sync-base-version", cached.1.to_string()),
                ("x-offset", offset.to_string()),
                ("x-fmtime", "2".into()),
                ("x-file-ct", "0".into()),
                ("x-path-generation", before.generation.to_string()),
                ("x-need-rsync", "false".into()),
                ("x-sync-conflict-mode", "base-v1".into()),
                ("x-sync-guard", guard),
                ("x-checksum", checksum),
            ];
            let complete = std::cell::Cell::new(crate::proto::http::SendEvidence::NotSent);
            let mut response =
                client.post_upload(&target, &mut body, remaining, &extras, &complete, offset)?;
            let status = response.status().as_u16();
            let data = response
                .body_mut()
                .with_config()
                .limit(4096)
                .read_to_vec()
                .map_err(|e| e.to_string())?;
            println!("native suffix submitted offset={} Content-Length/x-bodylen={} status={} complete={:?} detail={}",offset,remaining,status,complete.get(),String::from_utf8_lossy(&data));
            if status != 200 {
                return Err(format!("suffix rejected: HTTP {status}"));
            }
            let output = evidence.join("completed-download.bin");
            client.download_to(&target, None, &output)?;
            if std::fs::read(&output).map_err(|e| e.to_string())? != replacement {
                return Err("accepted suffix content mismatch".into());
            }
            println!(
                "native nonzero suffix full-content verification passed; saved_bytes={offset}"
            );
            Ok(())
        })();
        if submitted.is_ok() {
            lock.release(&mut client)?;
        } else {
            println!("publication owner retained for explicit verification");
        }
        submitted
    })();
    cancel.resume();
    let cleanup = (|| -> Result<(), String> {
        let entries = client.login.list(&isolated)?;
        if entries.iter().any(|f| f.is_dir || f.name != "payload.bin") {
            return Err("temporary file or publication lock remains; preserve fixture".into());
        }
        for file in entries {
            let path = format!("{isolated}/{}", file.name);
            let stamp = client.file_stamp(&path, file.size)?;
            client.remove(&path, &stamp)?;
        }
        if !client.login.list(&isolated)?.is_empty() {
            return Err("fixture not empty".into());
        }
        parent.remove(&isolated, &dir)?;
        if parent
            .login
            .list(&root)?
            .iter()
            .any(|f| format!("{root}/{}", f.name) == isolated)
        {
            return Err("fixture remains after cleanup".into());
        }
        Ok(())
    })();
    println!(
        "suffix cleanup={cleanup:?}; evidence={}",
        evidence.display()
    );
    result.unwrap();
    cleanup.unwrap();
}

#[test]
#[ignore="Requires an explicit isolated NAS test account; creates only its own two-root fixture"]
fn live_026_two_roots_share_one_authenticated_sync_websocket() {
    let (_,_,accounts)=crate::session::load_saved(); let account=accounts.first().expect("explicit private test settings");
    let login=AccountAuth::for_account(account).login().unwrap();
    let root=std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let evidence=std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    let name=format!("fnsync-multi-watch-{}",uuid().unwrap());let isolated=format!("{root}/{name}");
    let mut parent=SyncClient::connect(login.clone(),root.clone()).unwrap();parent.mkdir_new(&isolated).unwrap();
    let fixture=evidence.join(&name);std::fs::create_dir_all(&fixture).unwrap();std::fs::write(fixture.join("nas-path.txt"),&isolated).unwrap();
    let roots=[format!("{isolated}/one"),format!("{isolated}/two")];
    let result=(||->Result<(),String>{
        for (index,path) in roots.iter().enumerate(){parent.mkdir_new(path)?;parent.upload_new(&format!("{path}/file.txt"),if index==0{b"root-one"}else{b"root-two"},1)?;}
        let connid=random_u64()?;let (mut ws,ctx)=open_raw_sync_watch(&login,connid,true)?;
        let mut watches=Vec::new();
        for (index,root) in roots.iter().enumerate(){
            let ops=7001+index as u64;let reqid=9001+index as u64;let mut watch=Vec::new();
            number(&mut watch,1,ops);blob(&mut watch,2,root.as_bytes());blob(&mut watch,3,b"");number(&mut watch,4,login.uid() as u64);number(&mut watch,5,2);blob(&mut watch,6,login.info.token.as_bytes());
            let mut ctl=Vec::new();number(&mut ctl,1,reqid);blob(&mut ctl,4,&watch);let mut message=Vec::new();blob(&mut message,6,&ctl);
            ws.send_binary(&ctx.encrypt(&message)?).map_err(|e|e.to_string())?;
            loop{let plain=ctx.decrypt(&read_binary(&mut ws)?)?;if watch_ack(&plain,reqid)?{break;}if let Some(pong)=heartbeat_reply(&plain)?{ws.send_binary(&ctx.encrypt(pong)?).map_err(|e|e.to_string())?;}}
            let file=format!("{root}/file.txt");let nonce=random_u64()?;let time=SystemTime::now().duration_since(UNIX_EPOCH).map_err(|e|e.to_string())?.as_millis();
            let request=vec![("x-file".into(),crate::sync::gateway::encode_path(&file)),("x-watch-root".into(),crate::sync::gateway::encode_path(root)),
                ("x-connid".into(),connid.to_string()),("x-ops-hash".into(),ops.to_string()),("x-uid".into(),login.uid().to_string()),("x-sync-mode".into(),"2".into()),
                ("x-user-token".into(),login.info.token.clone()),("x-nonce".into(),nonce.to_string()),("x-tm".into(),time.to_string()),("Authorization".into(),authorization(&ctx,&file,nonce,time)?),
                ("x-magic".into(),"37766".into()),("x-bodylen".into(),"12".into()),("x-need-rsync".into(),"false".into()),("Content-Type".into(),"application/octet-stream".into())];
            let response=crate::proto::http::request_with_limit("POST",&format!("{}/sync/gendiff",login.target.http_base()),&request,Some(delta::signature(b"",1024)),Duration::from_secs(8),4096,login.verify).map_err(|e|e.to_string())?;
            if response.status!=409 || response.header("x-result")!=Some("nodiff") || response.body!=if index==0{b"root-one"}else{b"root-two"}{return Err(format!("two-root read {index} failed: HTTP {}",response.status));}
            watches.push(serde_json::json!({"root":root,"ops":ops,"mode":2,"verified_bytes":response.body.len()}));
        }
        drop(ws);
        std::fs::write(fixture.join("multi-watch.json"),serde_json::to_vec_pretty(&serde_json::json!({"connid":connid,"websocket_count":1,"watches":watches,"uid":login.uid()})).unwrap()).map_err(|e|e.to_string())?;
        Ok(())
    })();
    let cleanup=(||->Result<(),String>{
        for path in &roots {if parent.list_at(path)?.iter().any(|file|file.name!="file.txt" || file.is_dir){return Err("unexpected fixture content, preserve for inspection".into());}
            let file=format!("{path}/file.txt");let stamp=parent.file_stamp(&file,8)?;parent.remove(&file,&stamp)?;
            let entry=parent.list_at(&isolated)?.into_iter().find(|file|format!("{isolated}/{}",file.name)==*path).ok_or("fixture root missing")?.directory_entry(path.rsplit('/').next().unwrap().into());parent.remove(path,&entry)?;}
        let dir=parent.list_at(&root)?.into_iter().find(|file|file.name==name).ok_or("fixture missing")?.directory_entry(name.clone());parent.remove(&isolated,&dir)?;
        if parent.list_at(&root)?.iter().any(|file|file.name==name){return Err("fixture cleanup incomplete".into());}Ok(())
    })();
    println!("two roots on one WS result={result:?}, cleanup={cleanup:?}");result.unwrap();cleanup.unwrap();
}

#[test]
#[ignore="Requires an isolated NAS test account; creates and cleans only its own fixture and DID"]
fn live_026_production_shared_channel_keeps_one_client_for_two_roots() {
    let (_,_,accounts)=crate::session::load_saved();let account=accounts.first().unwrap();
    let auth=AccountAuth::for_account(account);let login=auth.login().unwrap();
    let root=std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let evidence=std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    let name=format!("fnsync-shared-{}",uuid().unwrap());let isolated=format!("{root}/{name}");
    std::fs::create_dir_all(&evidence).unwrap();std::fs::write(evidence.join("nas-path.txt"),&isolated).unwrap();
    let mut parent=SyncClient::connect(login.clone(),root.clone()).unwrap();parent.mkdir_new(&isolated).unwrap();
    let roots=[format!("{isolated}/one"),format!("{isolated}/two")];
    let mut rows=Vec::new();
    let result=(||->Result<(),String>{
        for (index,path) in roots.iter().enumerate(){parent.mkdir_new(path)?;parent.upload_new(&format!("{path}/file.txt"),if index==0{b"root-one"}else{b"root-two"},1)?;}
        let original=parent.connid;drop(parent);
        let first=SyncClient::connect_task(login.clone(),roots[0].clone(),ChangeHints::default(),crate::model::Mode::DownloadOnly,None)?;
        let mut second=SyncClient::connect_task(login.clone(),roots[1].clone(),ChangeHints::default(),crate::model::Mode::DownloadOnly,None)?;
        if first.connid!=second.connid || first.connid!=original || first.ops==second.ops {return Err("account connection or task identity mismatch".into());}
        let mut clients=[first,second];
        for (index,client) in clients.iter_mut().enumerate(){let output=evidence.join(format!("root-{index}.bin"));client.download_to(&format!("{}/file.txt",roots[index]),None,&output)?;
            if std::fs::read(output).map_err(|e|e.to_string())?!=if index==0{b"root-one"}else{b"root-two"}{return Err("wrong root download".into());}}
        let form=auth.current_form()?;let query=format!("page=1&pageSize=100&q={}",form.username);
        let data=crate::tasks::connection_tests::device_api(&account.target,&form.token,"GET",&query)?;
        rows=data["devices"].as_array().ok_or("device rows missing")?.iter().filter(|row|row["deviceId"]==login.device_id && row["username"]==form.username).cloned().collect();
        let [first,mut second]=clients;
        let removed_ops=first.ops;let removed_ctx=first.ctx.clone();let removed_connid=first.connid;
        drop(first);
        let mut writer=SyncClient::connect(login.clone(),root.clone())?;
        for path in &roots{writer.upload_new(&format!("{path}/release-check.txt"),b"baseline",1)?;}
        drop(writer);
        let nonce=random_u64()?;let tm=SystemTime::now().duration_since(UNIX_EPOCH).map_err(|e|e.to_string())?.as_millis();
        let removed_root=&roots[0];let headers=vec![("x-file".into(),crate::sync::gateway::encode_path(removed_root)),("x-watch-root".into(),crate::sync::gateway::encode_path(removed_root)),
            ("x-connid".into(),removed_connid.to_string()),("x-ops-hash".into(),removed_ops.to_string()),("x-uid".into(),login.uid().to_string()),("x-sync-mode".into(),"2".into()),
            ("x-user-token".into(),login.info.token.clone()),("x-nonce".into(),nonce.to_string()),("x-tm".into(),tm.to_string()),("Authorization".into(),authorization(&removed_ctx,removed_root,nonce,tm)?),
            ("x-bodylen".into(),"0".into()),("x-event-epoch".into(),"0".into()),("x-event-cursor".into(),"0".into()),("x-event-full".into(),"1".into()),("Content-Type".into(),"application/octet-stream".into())];
        let removed=crate::proto::http::request_with_limit("POST",&format!("{}/sync/event/pull",login.target.http_base()),&headers,Some(Vec::new()),Duration::from_secs(8),65536,login.verify).map_err(|e|e.to_string())?;
        std::fs::write(evidence.join("released-pull-status.txt"),removed.status.to_string()).map_err(|e|e.to_string())?;
        std::fs::write(evidence.join("released-pull-body.bin"),&removed.body).map_err(|e|e.to_string())?;
        let released_ring_has_new_events=if removed.status==404&&String::from_utf8_lossy(&removed.body).contains("event subscription not found"){false}
            else if removed.status==200{let reply:feed::PullResponse=serde_json::from_slice(&removed_ctx.decrypt(&removed.body)?).map_err(|e|e.to_string())?;
                feed::changed_paths(&reply,removed_root).ok_or("released event ring contains unknown events")?.contains("release-check.txt")}
            else{return Err(format!("released ring observation HTTP {}",removed.status));};
        let remaining=second.pull_changes(0,0,true)?.ok_or("remaining task lost event pull")?;
        if !feed::changed_paths(&remaining,&roots[1]).is_some_and(|entries|entries.contains("release-check.txt")){return Err("remaining task did not receive the new event".into());}
        if second.needs_reconnect(){return Err("stopping first task closed second task".into());}
        second.download_to(&format!("{}/file.txt",roots[1]),None,&evidence.join("after-stop.bin"))?;
        let record=serde_json::json!({"connid":second.connid,"ops":second.ops,"matching_client_count":rows.len(),"rows":rows,
            "two_roots_verified":true,"second_root_healthy_after_first_stop":true,"released_subscription_http":removed.status,"released_ring_has_new_events":released_ring_has_new_events,"remaining_event_pull_healthy":true,"uid":login.uid()});
        std::fs::write(evidence.join("production-shared.json"),serde_json::to_vec_pretty(&record).unwrap()).map_err(|e|e.to_string())?;
        if rows.len()!=1{return Err(format!("expected one client, got {}",rows.len()));}drop(second);Ok(())
    })();
    // Reopen the same account channel; remove only files and directories made above.
    let cleanup=(||->Result<(),String>{let mut parent=SyncClient::connect(login.clone(),root.clone())?;
        for path in &roots {let files=parent.list_at(path)?;if files.iter().any(|file|!matches!(file.name.as_str(),"file.txt"|"release-check.txt") || file.is_dir){return Err("unexpected fixture content, preserve it".into());}
            for entry in files{let file=format!("{path}/{}",entry.name);let stamp=parent.file_stamp(&file,8)?;parent.remove(&file,&stamp)?;}
            let entry=parent.list_at(&isolated)?.into_iter().find(|file|format!("{isolated}/{}",file.name)==*path).ok_or("fixture root missing")?.directory_entry(path.rsplit('/').next().unwrap().into());parent.remove(path,&entry)?;}
        let dir=parent.list_at(&root)?.into_iter().find(|file|file.name==name).ok_or("fixture missing")?.directory_entry(name.clone());parent.remove(&isolated,&dir)?;drop(parent);
        let form=auth.current_form()?;let query=format!("page=1&pageSize=100&q={}",form.username);
        let data=crate::tasks::connection_tests::device_api(&account.target,&form.token,"GET",&query)?;
        for row in data["devices"].as_array().ok_or("device rows missing")?.iter().filter(|row|row["deviceId"]==login.device_id && row["username"]==form.username){
            crate::tasks::connection_tests::device_api(&account.target,&form.token,"DELETE",&format!("connid={}",row["connid"].as_str().ok_or("connid missing")?))?;}
        let after=crate::tasks::connection_tests::device_api(&account.target,&form.token,"GET",&query)?;
        if after["devices"].as_array().ok_or("device rows missing")?.iter().any(|row|row["deviceId"]==login.device_id){return Err("own DID cleanup incomplete".into());}
        std::fs::write(evidence.join("cleanup.json"),b"{\"fixture_removed\":true,\"own_test_records_removed\":true}").map_err(|e|e.to_string())?;Ok(())})();
    println!("production shared channel={result:?}; cleanup={cleanup:?}");result.unwrap();cleanup.unwrap();
}

fn open_raw_sync_watch(login:&LoginSession,connid:u64,detached:bool)->Result<(WsClient,Context),String>{
    let id=uuid()?;let fixed=Context::fixed()?;let exchange=crate::sync::wire::KeyExchange::new()?;
        let signature=crate::sync::wire::sign("/sync/event/register",id.as_bytes())?;
        let mut headers=vec![("x-sessionid".into(),id),("x-sign".into(),b64_encode(&fixed.encrypt(signature.as_bytes())?)),
            ("x-client".into(),b64_encode(&fixed.encrypt(&exchange.public_key)?)),("x-connid".into(),connid.to_string()),
            ("x-ws-wire-format".into(),"protobuf".into()),
            ("x-client-version".into(),crate::sync::gateway::CLIENT_PROTOCOL_VERSION.into())];
        if detached {headers.extend([("x-event-mode".into(),"pull-v1".into()),("x-session-mode".into(),"detached-v1".into())]);}
        headers.extend(capabilities::identity_headers(&login.device_id,&capabilities::device_name(),&login.device_username));
        let mut ws=WsClient::connect_with_verify(&login.target.host,login.target.port,login.target.https,"/sync/event/register","",&headers,TIMEOUT,login.verify).map_err(|e|e.to_string())?;
        let ctx=exchange.finish(&peer_key(&fixed,&read_binary(&mut ws)?)?)?;
        ws.send_binary(&ctx.encrypt(b"\x1a\x00")?).map_err(|e|e.to_string())?;
        handshake_reply(&ctx.decrypt(&read_binary(&mut ws)?)?)?;ws.send_binary(&ctx.encrypt(b"\x2a\x00")?).map_err(|e|e.to_string())?;
    Ok((ws,ctx))
}

#[test]
#[ignore="Requires a private NAS fixture; observes websocket events before/after candidate DelWatch"]
fn live_026_delwatch_stops_only_the_selected_roots_websocket_events() {
    let (_,_,accounts)=crate::session::load_saved();let account=accounts.first().unwrap();let auth=AccountAuth::for_account(account);let login=auth.login().unwrap();
    let root=std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();let evidence=std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    let detached=std::env::var("FNSYNC_DELWATCH_MODE").as_deref()==Ok("detached");
    let name=format!("fnsync-delwatch-events-{}",uuid().unwrap());let isolated=format!("{root}/{name}");let roots=[format!("{isolated}/one"),format!("{isolated}/two")];
    let fixture=evidence.join(&name);std::fs::create_dir_all(&fixture).unwrap();std::fs::write(fixture.join("nas-path.txt"),&isolated).unwrap();
    let mut parent=SyncClient::connect(login.clone(),root.clone()).unwrap();parent.mkdir_new(&isolated).unwrap();
    let result=(||->Result<(),String>{
        for path in &roots{parent.mkdir_new(path)?;}
        let connid=random_u64()?;let (mut ws,ctx)=open_raw_sync_watch(&login,connid,detached)?;
        for (index,path) in roots.iter().enumerate(){let mut watch=Vec::new();number(&mut watch,1,7001+index as u64);blob(&mut watch,2,path.as_bytes());blob(&mut watch,3,b"");number(&mut watch,4,login.uid() as u64);number(&mut watch,5,3);blob(&mut watch,6,login.info.token.as_bytes());
            let mut ctl=Vec::new();number(&mut ctl,1,9001+index as u64);blob(&mut ctl,4,&watch);let mut envelope=Vec::new();blob(&mut envelope,6,&ctl);ws.send_binary(&ctx.encrypt(&envelope)?).map_err(|e|e.to_string())?;
            loop{let plain=ctx.decrypt(&read_binary(&mut ws)?)?;if watch_ack(&plain,9001+index as u64)?{break;}if let Some(pong)=heartbeat_reply(&plain)?{ws.send_binary(&ctx.encrypt(pong)?).map_err(|e|e.to_string())?;}}
        }
        ws.set_timeouts(Duration::from_millis(250)).map_err(|e|e.to_string())?;
        let collect=|ws:&mut WsClient,label:&str,paths:&[String;2]|->Result<[bool;2],String>{
            let deadline=Instant::now()+Duration::from_secs(3);let mut found=[false,false];let mut count=0;
            while Instant::now()<deadline{match ws.read_frame(){Ok(Frame::Binary(bytes))=>{let plain=ctx.decrypt(&bytes)?;std::fs::write(fixture.join(format!("{label}-{count}.bin")),&plain).map_err(|e|e.to_string())?;count+=1;
                let fields=Fields::parse(&plain)?;if let Some(body)=fields.bytes(7)?{let events=Fields::parse(body)?;for index in 0..2{if events.number(1)?==Some(7001+index as u64)&&plain.windows(paths[index].len()).any(|chunk|chunk==paths[index].as_bytes()){found[index]=true;}}}
                if let Some(pong)=heartbeat_reply(&plain)?{ws.send_binary(&ctx.encrypt(pong)?).map_err(|e|e.to_string())?;}},
                Err(WsError::Timeout)=>{},Ok(Frame::Ping(_)|Frame::Pong(_))=>{},other=>return Err(format!("event probe socket ended: {other:?}"))}}
            if detached {
                for index in 0..2 {
                    let path=&roots[index];let nonce=random_u64()?;let tm=SystemTime::now().duration_since(UNIX_EPOCH).map_err(|e|e.to_string())?.as_millis();
                    let headers=vec![("x-file".into(),crate::sync::gateway::encode_path(path)),("x-watch-root".into(),crate::sync::gateway::encode_path(path)),
                        ("x-connid".into(),connid.to_string()),("x-ops-hash".into(),(7001+index as u64).to_string()),("x-uid".into(),login.uid().to_string()),("x-sync-mode".into(),"3".into()),
                        ("x-user-token".into(),login.info.token.clone()),("x-nonce".into(),nonce.to_string()),("x-tm".into(),tm.to_string()),("Authorization".into(),authorization(&ctx,path,nonce,tm)?),
                        ("x-bodylen".into(),"0".into()),("x-event-epoch".into(),"0".into()),("x-event-cursor".into(),"0".into()),("x-event-full".into(),"1".into()),("Content-Type".into(),"application/octet-stream".into())];
                    let response=crate::proto::http::request_with_limit("POST",&format!("{}/sync/event/pull",login.target.http_base()),&headers,Some(Vec::new()),Duration::from_secs(8),65536,login.verify).map_err(|e|e.to_string())?;
                    let plain=if response.status==200{ctx.decrypt(&response.body)?}else{response.body};
                    std::fs::write(fixture.join(format!("{label}-pull-{index}.bin")),&plain).map_err(|e|e.to_string())?;
                    std::fs::write(fixture.join(format!("{label}-pull-{index}-status.txt")),response.status.to_string()).map_err(|e|e.to_string())?;
                    if response.status==404&&String::from_utf8_lossy(&plain).contains("event subscription not found"){found[index]=false;continue;}
                    if response.status!=200{return Err(format!("{label} event pull {index} HTTP {}, {}",response.status,String::from_utf8_lossy(&plain)));}
                    let reply:feed::PullResponse=serde_json::from_slice(&plain).map_err(|e|e.to_string())?;
                    // A retained ring may still return historical events after
                    // DelWatch. Observe only this phase's fresh marker paths.
                    found[index]=feed::changed_paths(&reply,path).is_some_and(|entries|entries.contains(paths[index].strip_prefix(&format!("{path}/")).unwrap()));
                    std::fs::write(fixture.join(format!("{label}-pull-{index}-head.txt")),reply.head.to_string()).map_err(|e|e.to_string())?;
                }
            }
            Ok(found)
        };
        let before=[format!("{}/before-one.txt",roots[0]),format!("{}/before-two.txt",roots[1])];for path in &before{parent.upload_new(path,b"baseline",1)?;}
        let baseline=collect(&mut ws,"before",&before)?;
        if baseline!=[true,true]{return Err(format!("baseline events not observed in mode detached={detached}: {baseline:?}"));}
        let mut del=Vec::new();number(&mut del,1,7001);blob(&mut del,2,roots[0].as_bytes());let mut ctl=Vec::new();number(&mut ctl,1,9003);blob(&mut ctl,6,&del);let mut envelope=Vec::new();blob(&mut envelope,6,&ctl);
        ws.send_binary(&ctx.encrypt(&envelope)?).map_err(|e|e.to_string())?;
        // Drain baseline traffic and give the server time to process this ordered command.
        collect(&mut ws,"drain",&before)?;
        let after=[format!("{}/after-one.txt",roots[0]),format!("{}/after-two.txt",roots[1])];for path in &after{parent.upload_new(path,b"baseline",1)?;}
        let observed=collect(&mut ws,"after",&after)?;
        // Detached event rings outlive DelWatch and continue recording changes
        // on NAS 0.20.17; legacy websocket notices stop for the released root.
        let expected=if detached{[true,true]}else{[false,true]};
        let record=serde_json::json!({"detached":detached,"baseline":baseline,"after_candidate_delwatch":observed,"expected":expected,"candidate_ctl_field":6,"ops_field":1,"path_field":2});
        std::fs::write(fixture.join("delwatch-events.json"),serde_json::to_vec_pretty(&record).unwrap()).map_err(|e|e.to_string())?;
        if observed!=expected{return Err(format!("DelWatch lifecycle effect mismatch: {observed:?}"));}Ok(())
    })();
    let cleanup=(||->Result<(),String>{
        for path in &roots{let files=parent.list_at(path)?;if files.iter().any(|file|file.is_dir||!matches!(file.name.as_str(),"before-one.txt"|"before-two.txt"|"after-one.txt"|"after-two.txt")){return Err("unexpected fixture content; preserve for review".into());}
            for file in files{let absolute=format!("{path}/{}",file.name);let stamp=parent.file_stamp(&absolute,8)?;parent.remove(&absolute,&stamp)?;}
            let directory=parent.list_at(&isolated)?.into_iter().find(|file|format!("{isolated}/{}",file.name)==*path).ok_or("fixture directory absent")?.directory_entry(path.rsplit('/').next().unwrap().into());parent.remove(path,&directory)?;}
        let directory=parent.list_at(&root)?.into_iter().find(|file|file.name==name).ok_or("fixture absent")?.directory_entry(name.clone());parent.remove(&isolated,&directory)?;drop(parent);
        let form=auth.current_form()?;let query=format!("page=1&pageSize=100&q={}",form.username);let data=crate::tasks::connection_tests::device_api(&account.target,&form.token,"GET",&query)?;
        for row in data["devices"].as_array().ok_or("device rows absent")?.iter().filter(|row|row["deviceId"]==login.device_id&&row["username"]==form.username){crate::tasks::connection_tests::device_api(&account.target,&form.token,"DELETE",&format!("connid={}",row["connid"].as_str().ok_or("connid absent")?))?;}
        std::fs::write(fixture.join("cleanup.json"),b"{\"own_fixture_and_rows_removed\":true}").map_err(|e|e.to_string())?;Ok(())
    })();println!("DelWatch event-only observation={result:?}; cleanup={cleanup:?}");result.unwrap();cleanup.unwrap();
}

#[test]
#[ignore="Requires private NAS account; creates and cleans one metadata-only upload fixture"]
fn live_026_same_content_upload_updates_mtime_without_sending_contents() {
    let (_,_,accounts)=crate::session::load_saved();let account=accounts.first().unwrap();let auth=AccountAuth::for_account(account);let login=auth.login().unwrap();
    let root=std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();let evidence=std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());std::fs::create_dir_all(&evidence).unwrap();
    let name=format!("fnsync-metadata-{}",uuid().unwrap());let isolated=format!("{root}/{name}");std::fs::write(evidence.join("nas-path.txt"),&isolated).unwrap();
    let mut parent=SyncClient::connect(login.clone(),root.clone()).unwrap();parent.mkdir_new(&isolated).unwrap();let mut client=SyncClient::connect(login.clone(),isolated.clone()).unwrap();
    let file=format!("{isolated}/file.txt");let source=evidence.join("source.bin");std::fs::write(&source,b"same bytes").unwrap();
    let result=(||->Result<(),String>{
        client.upload_from(&file,&source,1,None)?;let before=client.file_stamp(&file,10)?;
        if std::env::var_os("FNSYNC_METADATA_SIGNATURE_PROBE").is_some(){
            let signature=delta::signature(b"same bytes",1024);
            let response=client.request(Endpoint::GenSign,"POST",&file,signature,&[("x-version",before.version.to_string()),("x-sync-base-version",before.content_version.to_string()),("x-fmtime","2".into()),("x-path-generation",before.generation.to_string())],4096)?;
            std::fs::write(evidence.join("signature-metadata-probe.json"),serde_json::to_vec_pretty(&serde_json::json!({"status":response.status,"headers":response.headers,"body_len":response.body.len()})).unwrap()).map_err(|e|e.to_string())?;
            let status=response.status;
            let after=client.file_stamp(&file,10)?;std::fs::write(evidence.join("probe-after.json"),serde_json::to_vec_pretty(&after).unwrap()).map_err(|e|e.to_string())?;
            if after.mtime!=2{return Err(format!("native same-signature probe did not set mtime: {status}, {}",after.mtime));}return Ok(());
        }
        let stats=client.upload_from(&file,&source,2,Some(&before))?;let after=client.file_stamp(&file,10)?;
        std::fs::write(evidence.join("same-content-upload.json"),serde_json::to_vec_pretty(&serde_json::json!({"before":before,"after":after,"wire_bytes":stats.wire_bytes,"delta":stats.delta})).unwrap()).map_err(|e|e.to_string())?;
        if after.mtime!=2{return Err(format!("same-content upload left NAS mtime {} instead of 2",after.mtime));}
        if stats.wire_bytes!=0 || !before.same_file_content(&after){return Err("metadata update changed file contents or sent content bytes".into());}
        let output=evidence.join("readback.bin");client.download_to(&file,None,&output)?;if std::fs::read(output).map_err(|e|e.to_string())?!=b"same bytes"{return Err("metadata update corrupted contents".into());}Ok(())})();
    let cleanup=(||->Result<(),String>{let files=client.list_at(&isolated)?;if files.iter().any(|entry|entry.name!="file.txt"||entry.is_dir){return Err("unexpected metadata fixture content; preserve it".into());}
        if !files.is_empty(){let entry=client.file_stamp(&file,10)?;client.remove(&file,&entry)?;}drop(client);let entry=parent.list_at(&root)?.into_iter().find(|entry|entry.name==name).ok_or("metadata fixture directory absent")?.directory_entry(name.clone());parent.remove(&isolated,&entry)?;drop(parent);
        let form=auth.current_form()?;let query=format!("page=1&pageSize=100&q={}",form.username);let data=crate::tasks::connection_tests::device_api(&account.target,&form.token,"GET",&query)?;
        for row in data["devices"].as_array().ok_or("device rows absent")?.iter().filter(|row|row["deviceId"]==login.device_id&&row["username"]==form.username){crate::tasks::connection_tests::device_api(&account.target,&form.token,"DELETE",&format!("connid={}",row["connid"].as_str().ok_or("connid absent")?))?;}
        std::fs::write(evidence.join("cleanup.json"),b"{\"own_fixture_and_rows_removed\":true}").map_err(|e|e.to_string())?;Ok(())})();println!("same-content metadata upload={result:?}; cleanup={cleanup:?}");result.unwrap();cleanup.unwrap();
}

#[test]
#[ignore = "Requires private NAS account; verifies native receipt persistence and cleans its fixture"]
fn live_026_upload_receipt_survives_legacy_stamp_and_adapter_restart() {
    use crate::sync::{nas_remote::NasRemote, remote::RemoteFs};
    let (_, _, accounts) = crate::session::load_saved();
    let account = accounts.first().expect("private NAS account");
    let auth = AccountAuth::for_account(account);
    let login = auth.login().unwrap();
    let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let evidence = std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    std::fs::create_dir_all(&evidence).unwrap();
    let name = format!("fnsync-receipt-{}", uuid().unwrap());
    let isolated = format!("{root}/{name}");
    std::fs::write(evidence.join("nas-path.txt"), &isolated).unwrap();
    let mut parent = SyncClient::connect(login.clone(), root.clone()).unwrap();
    parent.mkdir_new(&isolated).unwrap();
    let mut client = SyncClient::connect(login.clone(), isolated.clone()).unwrap();
    let file = format!("{isolated}/file.txt");
    let source = evidence.join("source.bin");
    std::fs::write(&source, b"native receipt before").unwrap();
    let result = (|| -> Result<(), String> {
        client.upload_from(&file, &source, 1, None)?;
        let observed = client.file_stamp(&file, 21)?;
        std::fs::write(evidence.join("first-stamp.json"), serde_json::to_vec_pretty(&observed).unwrap()).map_err(|e| e.to_string())?;
        if std::env::var_os("FNSYNC_RECEIPT_HEADER_PROBE").is_some() {
            let response = client.request(Endpoint::GenDiff, "POST", &file, delta::signature(b"", 1024), &[("x-need-rsync", "false".into())], 4096)?;
            std::fs::write(evidence.join("native-read-response.json"), serde_json::to_vec_pretty(&serde_json::json!({"status": response.status, "headers": response.headers, "body_len": response.body.len(), "body_matches": response.body == b"native receipt before"})).unwrap()).map_err(|e| e.to_string())?;
            let response = client.request(Endpoint::GenDiff, "POST", &file, delta::signature(b"native receipt before", 1024), &[("x-need-rsync", "true".into())], 4096)?;
            std::fs::write(evidence.join("native-same-signature-response.json"), serde_json::to_vec_pretty(&serde_json::json!({"status": response.status, "headers": response.headers, "body_len": response.body.len()})).unwrap()).map_err(|e| e.to_string())?;
        }
        if observed.server_revision.is_none() {
            return Err("validated upload receipt epoch/id was lost by legacy file_stamp".into());
        }
        let durable = evidence.join("durable-stamp.json");
        std::fs::write(&durable, serde_json::to_vec_pretty(&observed).unwrap()).map_err(|e| e.to_string())?;
        let restored: crate::sync::remote::RemoteEntry = serde_json::from_slice(&std::fs::read(&durable).unwrap()).unwrap();
        let mut remote = NasRemote::new(SyncClient::connect(login.clone(), isolated.clone())?, Default::default());
        remote.remember_content("file.txt", &restored, restored.content_hash.clone().ok_or("content evidence missing")?)?;
        let after_restart = remote.stat("file.txt")?.ok_or("file absent after restart")?;
        if after_restart.server_revision != restored.server_revision || after_restart.content_hash != restored.content_hash {
            return Err("restored native revision was discarded by fresh legacy stamp".into());
        }
        std::fs::write(&source, b"native receipt after!").map_err(|e| e.to_string())?;
        remote.write_from("file.txt", &source, Some(&after_restart))?;
        let updated = remote.stat("file.txt")?.ok_or("updated file absent")?;
        if updated.server_revision.is_none() || updated.server_revision == restored.server_revision {
            return Err("followup native update lost its new receipt".into());
        }
        let output = evidence.join("readback.bin");
        remote.read_to("file.txt", None, &output)?;
        if std::fs::read(output).map_err(|e| e.to_string())? != b"native receipt after!" { return Err("receipt update corrupted contents".into()); }
        std::fs::write(evidence.join("receipt-restored-update.json"), serde_json::to_vec_pretty(&serde_json::json!({"initial": observed, "after_restart": after_restart, "updated": updated})).unwrap()).map_err(|e| e.to_string())?;
        Ok(())
    })();
    let cleanup = (|| -> Result<(), String> {
        let entries = client.list_at(&isolated)?;
        if entries.iter().any(|entry| entry.name != "file.txt" || entry.is_dir) { return Err("unexpected receipt fixture content; preserve it".into()); }
        if !entries.is_empty() {
            let entry = client.file_stamp(&file, 21)?;
            client.remove(&file, &entry)?;
        }
        drop(client);
        let entry = parent.list_at(&root)?.into_iter().find(|entry| entry.name == name).ok_or("fixture directory absent")?.directory_entry(name);
        parent.remove(&isolated, &entry)?;
        drop(parent);
        let form = auth.current_form()?;
        let rows = crate::tasks::connection_tests::device_api(&account.target, &form.token, "GET", &format!("page=1&pageSize=100&q={}", form.username))?;
        for row in rows["devices"].as_array().ok_or("device rows absent")?.iter().filter(|row| row["deviceId"] == login.device_id && row["username"] == form.username) {
            crate::tasks::connection_tests::device_api(&account.target, &form.token, "DELETE", &format!("connid={}", row["connid"].as_str().ok_or("connid absent")?))?;
        }
        std::fs::write(evidence.join("cleanup.json"), b"{\"own_fixture_and_rows_removed\":true}").map_err(|e| e.to_string())?;
        Ok(())
    })();
    println!("native receipt persistence={result:?}; cleanup={cleanup:?}");
    result.unwrap();
    cleanup.unwrap();
}

#[test]
#[ignore = "Requires private NAS account; authenticates candidate RefreshToken control without file mutations"]
fn live_026_refresh_token_control_returns_authenticated_success() {
    let (_, _, accounts) = crate::session::load_saved();
    let account = accounts.first().expect("private NAS account");
    let auth = AccountAuth::for_account(account);
    let login = auth.login().unwrap();
    let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let evidence = std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    std::fs::create_dir_all(&evidence).unwrap();
    let result = (|| -> Result<(), String> {
        let connid = random_u64()?;
        let (mut ws, ctx) = open_raw_sync_watch(&login, connid, true)?;
        let ops = random_u64()?;
        let mut watch = Vec::new();
        number(&mut watch, 1, ops); blob(&mut watch, 2, root.as_bytes()); blob(&mut watch, 3, b"");
        number(&mut watch, 4, login.info.uid as u64); number(&mut watch, 5, 2); blob(&mut watch, 6, login.info.token.as_bytes());
        let mut control = Vec::new(); number(&mut control, 1, 1); blob(&mut control, 4, &watch);
        let mut message = Vec::new(); blob(&mut message, 6, &control);
        ws.send_binary(&ctx.encrypt(&message)?).map_err(|e| e.to_string())?;
        loop {
            let plain = ctx.decrypt(&read_binary(&mut ws)?)?;
            if watch_ack(&plain, 1)? { break; }
            if let Some(pong) = heartbeat_reply(&plain)? { ws.send_binary(&ctx.encrypt(pong)?).map_err(|e| e.to_string())?; }
        }
        let mut refresh = Vec::new();
        if std::env::var_os("FNSYNC_REFRESH_EMPTY_PROBE").is_none() { blob(&mut refresh, 1, login.info.token.as_bytes()); }
        let mut control = Vec::new(); number(&mut control, 1, 2); blob(&mut control, 2, &refresh);
        let mut message = Vec::new(); blob(&mut message, 6, &control);
        ws.send_binary(&ctx.encrypt(&message)?).map_err(|e| e.to_string())?;
        let deadline = Instant::now() + TIMEOUT;
        let response = loop {
            if Instant::now() >= deadline { return Err("RefreshToken response timed out".into()); }
            let plain = ctx.decrypt(&read_binary(&mut ws)?)?;
            let fields = Fields::parse(&plain)?;
            if let Some(action) = fields.bytes(6)? {
                let action = Fields::parse(action)?;
                if action.number(1)? == Some(2) { break plain; }
            }
            if let Some(pong) = heartbeat_reply(&plain)? { ws.send_binary(&ctx.encrypt(pong)?).map_err(|e| e.to_string())?; }
        };
        std::fs::write(evidence.join("refresh-control-response.bin"), &response).map_err(|e| e.to_string())?;
        let outer = Fields::parse(&response)?;
        let action = Fields::parse(outer.bytes(6)?.ok_or("RefreshToken outer action absent")?)?;
        let reply = Fields::parse(action.bytes(3)?.ok_or("RefreshTokenResp absent")?)?;
        let success = reply.number(1)?;
        std::fs::write(evidence.join("refresh-control.json"), serde_json::to_vec_pretty(&serde_json::json!({
            "request_outer_field": 6, "request_id": 2, "request_action_field": 2, "request_payload_empty": refresh.is_empty(),
            "response_action_field": 3, "success_field": 1, "success": success, "connid": connid,
            "new_login_or_token_login": false, "file_mutations": false
        })).unwrap()).map_err(|e| e.to_string())?;
        if success != Some(1) { return Err(format!("RefreshToken did not confirm success: {success:?}")); }
        Ok(())
    })();
    let cleanup = (|| -> Result<(), String> {
        let form = auth.current_form()?;
        let rows = crate::tasks::connection_tests::device_api(&account.target, &form.token, "GET", &format!("page=1&pageSize=100&q={}", form.username))?;
        for row in rows["devices"].as_array().ok_or("device rows absent")?.iter().filter(|row| row["deviceId"] == login.device_id && row["username"] == form.username) {
            crate::tasks::connection_tests::device_api(&account.target, &form.token, "DELETE", &format!("connid={}", row["connid"].as_str().ok_or("connid absent")?))?;
        }
        std::fs::write(evidence.join("cleanup.json"), b"{\"own_records_removed\":true,\"file_mutations\":false}").map_err(|e| e.to_string())?;
        Ok(())
    })();
    println!("RefreshToken control={result:?}; cleanup={cleanup:?}");
    result.unwrap();
    cleanup.unwrap();
}

#[test]
#[ignore = "Requires private NAS account; probes native revision with the server's exact signature and cleans its fixture"]
fn live_026_large_demand_stamp_binds_native_revision_without_full_content_read() {
    use std::io::{Read, Seek};
    let (_, _, accounts) = crate::session::load_saved();
    let account = accounts.first().expect("private NAS account");
    let auth = AccountAuth::for_account(account);
    let login = auth.login().unwrap();
    let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let evidence = std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    std::fs::create_dir_all(&evidence).unwrap();
    let name = format!("fnsync-native-signature-{}", uuid().unwrap());
    let isolated = format!("{root}/{name}");
    std::fs::write(evidence.join("nas-path.txt"), &isolated).unwrap();
    let mut parent = SyncClient::connect(login.clone(), root.clone()).unwrap();
    parent.mkdir_new(&isolated).unwrap();
    let mut client = SyncClient::connect(login.clone(), isolated.clone()).unwrap();
    let file = format!("{isolated}/large.bin");
    let source = evidence.join("source.bin");
    let mut seed = 917221_u64;
    let data: Vec<u8> = (0..crate::sync::remote::PREVIEW_THRESHOLD + 7).map(|_| {
        seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; seed as u8
    }).collect();
    std::fs::write(&source, &data).unwrap();
    let result = (|| -> Result<(), String> {
        client.upload_from(&file, &source, 1, None)?;
        client.demand_mode = true;
        let (mut signature, versions) = client.signature_from_nas(&file, data.len() as u64, data.len() as u64, 1, &mut super::streaming::signature_body(None)?)?;
        signature.file.rewind().map_err(|e| e.to_string())?;
        let mut bytes = Vec::new(); signature.file.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
        std::fs::write(evidence.join("server-signature.bin"), &bytes).map_err(|e| e.to_string())?;
        let response = client.request(Endpoint::GenDiff, "POST", &file, bytes.clone(), &[("x-need-rsync", "true".into())], 1024 * 1024)?;
        std::fs::write(evidence.join("signature-read-response.json"), serde_json::to_vec_pretty(&serde_json::json!({
            "status":response.status,"headers":response.headers,"body_len":response.body.len(),
            "server_signature_len":bytes.len(),"block":signature.block,"fingerprint":signature.fingerprint,
            "legacy_version":versions.file,"legacy_content_version":versions.content,"legacy_generation":versions.generation
        })).unwrap()).map_err(|e| e.to_string())?;
        std::fs::write(evidence.join("signature-read-body.bin"), &response.body).map_err(|e| e.to_string())?;
        if response.status == 200 {
            let mut rebuilt = tempfile::tempfile().map_err(|e| e.to_string())?;
            delta::apply_to(&mut std::fs::File::open(&source).map_err(|e| e.to_string())?, response.body.as_slice(), &mut rebuilt, data.len() as u64).map_err(|e| e.to_string())?;
            rebuilt.rewind().map_err(|e| e.to_string())?;
            if crate::sync::remote::ContentHash::from_reader(rebuilt)?.as_str() != blake3::hash(&data).to_hex().as_str() {
                return Err("exact-server-signature delta did not preserve complete content".into());
            }
        }
        let before = super::streaming::canonical_body_bytes();
        let stamp = client.file_stamp(&file, data.len() as u64)?;
        std::fs::write(evidence.join("large-demand-stamp.json"), serde_json::to_vec_pretty(&stamp).unwrap()).map_err(|e| e.to_string())?;
        if stamp.server_revision.is_none() { return Err("large demand stamp lost native epoch/id".into()); }
        if super::streaming::canonical_body_bytes() != before { return Err("large demand stamp downloaded full content".into()); }
        let saved: crate::sync::remote::RemoteEntry = serde_json::from_slice(&serde_json::to_vec(&stamp).unwrap()).unwrap();
        client.retire_connection();
        client = SyncClient::connect(login.clone(), isolated.clone())?;
        client.demand_mode = true;
        let before = super::streaming::canonical_body_bytes();
        let restarted = client.file_stamp(&file, data.len() as u64)?;
        if restarted.server_revision != saved.server_revision || restarted.content_hash.is_some() || super::streaming::canonical_body_bytes() != before {
            return Err("fresh demand adapter lost native revision or fabricated full content evidence".into());
        }
        if client.read_range(&file, &restarted, 0, 65536).map_err(|e|format!("native range after restart: {e:?}"))? != data[..65536] {
            return Err("native revision changed range contents".into());
        }
        let mut writer = SyncClient::connect(login.clone(), isolated.clone())?;
        writer.upload_from(&file, &source, 2, Some(&restarted))?;
        let changed = client.file_stamp(&file, data.len() as u64)?;
        if changed.server_revision == restarted.server_revision || changed.mtime != 2 { return Err("metadata change retained stale native revision".into()); }
        if client.read_range(&file, &restarted, 0, 65536).is_ok() { return Err("old range revision was accepted after metadata change".into()); }
        let output = evidence.join("complete-readback.bin");
        client.download_to(&file, None, &output)?;
        if std::fs::read(output).map_err(|e|e.to_string())? != data { return Err("full readback changed after native revision restart".into()); }
        std::fs::write(evidence.join("large-demand-restart.json"),serde_json::to_vec_pretty(&serde_json::json!({
            "saved":saved,"restarted":restarted,"changed":changed,"range_matches":true,"old_range_rejected":true,"complete_readback_matches":true
        })).unwrap()).map_err(|e|e.to_string())?;
        Ok(())
    })();
    let cleanup = (|| -> Result<(), String> {
        let entries = client.list_at(&isolated)?;
        if entries.iter().any(|entry| entry.name != "large.bin" || entry.is_dir) { return Err("unexpected fixture content; preserve it".into()); }
        if !entries.is_empty() { let stamp = client.file_stamp(&file, data.len() as u64)?; client.remove(&file, &stamp)?; }
        drop(client);
        let entry = parent.list_at(&root)?.into_iter().find(|entry| entry.name == name).ok_or("fixture directory absent")?.directory_entry(name);
        parent.remove(&isolated, &entry)?; drop(parent);
        let form = auth.current_form()?;
        let rows = crate::tasks::connection_tests::device_api(&account.target, &form.token, "GET", &format!("page=1&pageSize=100&q={}", form.username))?;
        for row in rows["devices"].as_array().ok_or("device rows absent")?.iter().filter(|row| row["deviceId"] == login.device_id && row["username"] == form.username) {
            crate::tasks::connection_tests::device_api(&account.target, &form.token, "DELETE", &format!("connid={}", row["connid"].as_str().ok_or("connid absent")?))?;
        }
        std::fs::write(evidence.join("cleanup.json"), b"{\"own_fixture_and_rows_removed\":true}").map_err(|e| e.to_string())?; Ok(())
    })();
    println!("exact-signature native revision={result:?}; cleanup={cleanup:?}"); result.unwrap(); cleanup.unwrap();
}
