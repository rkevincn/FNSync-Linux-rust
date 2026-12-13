//! Native suffix upload coverage. Temporary prefix read-back is test evidence;
//! it does not enable automatic resume or replace production checksum checks.
use super::*;
use crate::sync::{delta, gateway::Endpoint};
use std::sync::atomic::AtomicU64;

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
            let complete = std::cell::Cell::new(false);
            let mut response =
                client.post_upload(&target, &mut body, remaining, &extras, &complete, offset)?;
            let status = response.status().as_u16();
            let data = response
                .body_mut()
                .with_config()
                .limit(4096)
                .read_to_vec()
                .map_err(|e| e.to_string())?;
            println!("native suffix submitted offset={} Content-Length/x-bodylen={} status={} complete={} detail={}",offset,remaining,status,complete.get(),String::from_utf8_lossy(&data));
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
        let connid=random_u64()?;let id=uuid()?;let fixed=Context::fixed()?;let exchange=crate::sync::wire::KeyExchange::new()?;
        let signature=crate::sync::wire::sign("/sync/event/register",id.as_bytes())?;
        let mut headers=vec![("x-sessionid".into(),id),("x-sign".into(),b64_encode(&fixed.encrypt(signature.as_bytes())?)),
            ("x-client".into(),b64_encode(&fixed.encrypt(&exchange.public_key)?)),("x-connid".into(),connid.to_string()),
            ("x-ws-wire-format".into(),"protobuf".into()),("x-event-mode".into(),"pull-v1".into()),("x-session-mode".into(),"detached-v1".into()),
            ("x-client-version".into(),crate::sync::gateway::CLIENT_PROTOCOL_VERSION.into())];
        headers.extend(capabilities::identity_headers(&login.device_id,&capabilities::device_name(),&login.device_username));
        let mut ws=WsClient::connect_with_verify(&login.target.host,login.target.port,login.target.https,"/sync/event/register","",&headers,TIMEOUT,login.verify).map_err(|e|e.to_string())?;
        let ctx=exchange.finish(&peer_key(&fixed,&read_binary(&mut ws)?)?)?;
        ws.send_binary(&ctx.encrypt(b"\x1a\x00")?).map_err(|e|e.to_string())?;
        handshake_reply(&ctx.decrypt(&read_binary(&mut ws)?)?)?;ws.send_binary(&ctx.encrypt(b"\x2a\x00")?).map_err(|e|e.to_string())?;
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
        let [first,mut second]=clients;drop(first);
        if second.needs_reconnect(){return Err("stopping first task closed second task".into());}
        second.download_to(&format!("{}/file.txt",roots[1]),None,&evidence.join("after-stop.bin"))?;
        let record=serde_json::json!({"connid":second.connid,"ops":second.ops,"matching_client_count":rows.len(),"rows":rows,
            "two_roots_verified":true,"second_root_healthy_after_first_stop":true,"uid":login.uid()});
        std::fs::write(evidence.join("production-shared.json"),serde_json::to_vec_pretty(&record).unwrap()).map_err(|e|e.to_string())?;
        if rows.len()!=1{return Err(format!("expected one client, got {}",rows.len()));}drop(second);Ok(())
    })();
    // Reopen the same account channel; remove only files and directories made above.
    let cleanup=(||->Result<(),String>{let mut parent=SyncClient::connect(login.clone(),root.clone())?;
        for path in &roots {let files=parent.list_at(path)?;if files.iter().any(|file|file.name!="file.txt" || file.is_dir){return Err("unexpected fixture content, preserve it".into());}
            if !files.is_empty(){let file=format!("{path}/file.txt");let stamp=parent.file_stamp(&file,8)?;parent.remove(&file,&stamp)?;}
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
