//! Explicitly opted-in measurements against an invocation-owned NAS fixture.
use super::*;
use crate::sync::client::{AccountAuth, uuid};
use std::io::{Read, Seek, SeekFrom};
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
use std::time::{Duration, Instant};

fn contents(index: usize, updated: bool) -> Vec<u8> {
    let label = format!("fnsync-performance-{index:05}-{}\n", if updated { "after" } else { "before" });
    label.as_bytes().iter().copied().cycle().take(4096).collect()
}

fn ready_snapshot(remote: &mut NasRemote, started: Instant, timeout: Duration,
    observations: &mut Vec<serde_json::Value>, evidence: &Path, scenario: &str)
    -> Result<BTreeMap<String, RemoteEntry>, String> {
    loop {
        let result = remote.scan_startup();
        observations.push(serde_json::json!({"elapsed_ms":started.elapsed().as_millis(),
            "error":result.as_ref().err(),"observed":result.as_ref().ok().map(BTreeMap::len),
            "stats":remote.startup_scan_stats()}));
        std::fs::write(evidence.join(format!("{scenario}-observations.json")),
            serde_json::to_vec_pretty(observations).unwrap()).map_err(|e|e.to_string())?;
        match result {
            Ok(snapshot) => return Ok(snapshot),
            Err(error) if crate::sync::client::view_building(&error) && started.elapsed() < timeout => {
                std::thread::sleep(Duration::from_millis(500));
            }
            Err(error) => return Err(error),
        }
    }
}

fn invocation_connections(trace: &Path) -> Result<BTreeSet<u64>, String> {
    use std::io::BufRead;
    let mut connections=BTreeSet::new();
    for line in std::io::BufReader::new(std::fs::File::open(trace).map_err(|e|e.to_string())?).lines() {
        let line=line.map_err(|e|e.to_string())?;
        if !line.contains("\"x-connid\"") {continue;}
        let row:serde_json::Value=serde_json::from_str(&line).map_err(|_|"invocation connection trace invalid")?;
        if row["transport"]=="http" && row["kind"]=="request" {
            if let Some(id)=row["headers"]["x-connid"].as_str() {connections.insert(id.parse().map_err(|_|"invocation connection ID invalid")?);}
        }
    }
    if connections.is_empty() {return Err("invocation connection identity absent".into());}
    Ok(connections)
}

fn trace_interval(path: &Path, start: u64) -> Result<serde_json::Value, String> {
    let mut file = std::fs::File::open(path).map_err(|e|e.to_string())?;
    let end = file.metadata().map_err(|e|e.to_string())?.len();
    file.seek(SeekFrom::Start(start)).map_err(|e|e.to_string())?;
    let mut text = String::new(); file.take(end-start).read_to_string(&mut text).map_err(|e|e.to_string())?;
    let mut counts = BTreeMap::<String, u64>::new();
    let mut http_requests = BTreeMap::<String, u64>::new();
    let mut directory_requests = 0;
    for line in text.lines() {
        // A concurrent heartbeat may be in the middle of the trailing line.
        let Ok(row) = serde_json::from_str::<serde_json::Value>(line) else { continue; };
        let kind = row["kind"].as_str().unwrap_or("");
        let transport = row["transport"].as_str().unwrap_or("");
        let key = format!("{transport}:{kind}");
        *counts.entry(format!("{key}:count")).or_default() += 1;
        match row[if transport=="http" {"body_len"} else {"payload_len"}].as_u64() {
            Some(bytes) => *counts.entry(format!("{key}:payload_bytes")).or_default() += bytes,
            None if kind!="handshake" => *counts.entry(format!("{key}:unreported_lengths")).or_default() += 1,
            _ => {}
        }
        if transport=="http" && kind=="request" {
            let url=row["url"].as_str().unwrap_or("");
            let endpoint=url.split("/sync/").nth(1).unwrap_or(url).to_owned();
            *http_requests.entry(endpoint).or_default() += 1;
        }
        if transport=="websocket" && kind=="send-text" {
            if let Some(payload)=row["payload"].as_str() {
                if serde_json::from_str::<serde_json::Value>(payload).ok().is_some_and(|v|v["req"]=="file.ls") { directory_requests += 1; }
            }
        }
    }
    Ok(serde_json::json!({"start":start,"end":end,"counts":counts,"http_requests":http_requests,
        "control_file_ls_requests":directory_requests,"units":"application payload; excludes TCP/TLS/HTTP headers and WS framing"}))
}

#[test]
#[ignore="Requires an explicit private NAS account; creates and removes its own 1k/10k-file fixture"]
fn live_026_directory_cold_warm_restart_and_backlog_network_cost() { directory_cost(false); }

#[test]
#[ignore="Requires a private NAS account; pauses its own 1k-directory scan and verifies disk restart"]
fn live_026_single_directory_pause_and_disk_restart_reuses_verified_chunks() { directory_cost(true); }

#[test]
#[ignore="Requires a private NAS account; verifies ordinary Runner disk restart uses the durable event feed"]
fn live_026_ordinary_runner_restart_uses_the_durable_feed() {
    use crate::sync::runner::Runner;
    let evidence=PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    let trace=PathBuf::from(std::env::var("FNSYNC_TRACE_FILE").unwrap());
    let root=std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let (_,_,accounts)=crate::session::load_saved();let account=accounts.first().unwrap();
    let auth=AccountAuth::for_account(account);let login=auth.login().unwrap();
    let name=format!("sync-acceptance-{}",uuid().unwrap());let isolated=format!("{root}/{name}");
    std::fs::write(evidence.join("nas-path.txt"),&isolated).unwrap();
    let mut parent=SyncClient::connect(login.clone(),root.clone()).unwrap();parent.mkdir_new(&isolated).unwrap();
    let result=(||->Result<(),String>{
        let mut writer=SyncClient::connect(login.clone(),isolated.clone())?;
        for index in 0..2 {writer.upload_new(&format!("{isolated}/{index:05}.bin"),&contents(index,false),1)?;}
        drop(writer);std::thread::sleep(Duration::from_secs(32));
        let workspace=tempfile::tempdir().map_err(|e|e.to_string())?;
        let local=workspace.path().join("local");let state=workspace.path().join("state");
        let stamps=state.join("remote-stamps.json");let identity=format!("ordinary-feed/{isolated}");
        let ready=|runner:&mut Runner,remote:&mut NasRemote| {
            let deadline=Instant::now()+Duration::from_secs(10);
            loop {match runner.run(remote) {
                Err(error) if crate::sync::client::view_building(&error) && Instant::now()<deadline => std::thread::sleep(Duration::from_millis(500)),
                result => return result,
            }}
        };
        let connect_reader=|| SyncClient::connect_task(login.clone(),isolated.clone(),Default::default(),crate::model::Mode::DownloadOnly,None);
        let mut remote=NasRemote::new(connect_reader()?,Default::default()).persist_stamps(stamps.clone());
        let mut runner=Runner::new(&local,&state,identity.clone(),crate::model::Mode::DownloadOnly,Default::default())?;
        let first=ready(&mut runner,&mut remote)?;
        if first.failed!=0 || first.downloaded!=2 {return Err("ordinary cold round did not download both files".into());}
        drop(runner);drop(remote);
        let offset=std::fs::metadata(&trace).map_err(|e|e.to_string())?.len();let started=Instant::now();
        let mut remote=NasRemote::new(connect_reader()?,Default::default()).persist_stamps(stamps);
        let mut runner=Runner::new(&local,&state,identity,crate::model::Mode::DownloadOnly,Default::default())?;
        let warm=ready(&mut runner,&mut remote)?;
        let network=trace_interval(&trace,offset)?;
        for index in 0..2 {if std::fs::read(local.join(format!("{index:05}.bin"))).map_err(|e|e.to_string())?!=contents(index,false) {return Err("ordinary restart changed verified local bytes".into());}}
        let certified=warm.failed==0 && warm.uploaded==0 && warm.downloaded==0 && warm.deleted==0
            && network["control_file_ls_requests"]==0 && network["http_requests"]["event/pull"].as_u64().is_some_and(|n|n>=1);
        let receipt=serde_json::json!({"files":2,"elapsed_ms":started.elapsed().as_millis(),"warm":warm,
            "network":network,"disk_restart_uses_feed_without_directory_reads":certified});
        std::fs::write(evidence.join("ordinary-feed.json"),serde_json::to_vec_pretty(&receipt).unwrap()).map_err(|e|e.to_string())?;
        if !certified {return Err("ordinary disk restart bypassed the durable feed".into());}
        let mut writer=SyncClient::connect(login.clone(),isolated.clone())?;
        let path=format!("{isolated}/00001.bin");let expected=writer.file_stamp(&path,4096)?;
        writer.upload_update(&path,&contents(1,true),2,&expected)?;drop(writer);
        let offset=std::fs::metadata(&trace).map_err(|e|e.to_string())?.len();let started=Instant::now();
        let backlog=ready(&mut runner,&mut remote)?;
        let network=trace_interval(&trace,offset)?;
        let certified=backlog.failed==0 && backlog.downloaded==1 && backlog.uploaded==0 && backlog.deleted==0
            && std::fs::read(local.join("00000.bin")).map_err(|e|e.to_string())?==contents(0,false)
            && std::fs::read(local.join("00001.bin")).map_err(|e|e.to_string())?==contents(1,true)
            && network["http_requests"]["event/pull"].as_u64().is_some_and(|n|n>=1);
        let receipt=serde_json::json!({"files":2,"elapsed_ms":started.elapsed().as_millis(),"backlog":backlog,
            "network":network,"one_remote_change_downloaded_without_changing_the_other_file":certified});
        std::fs::write(evidence.join("ordinary-backlog.json"),serde_json::to_vec_pretty(&receipt).unwrap()).map_err(|e|e.to_string())?;
        if !certified {return Err("ordinary runner did not consume the changed-file feed".into());}
        drop(runner);drop(remote);Ok(())
    })();
    let cleanup=(||->Result<(),String>{
        let files=parent.list_at(&isolated)?;
        if files.iter().any(|file|file.is_dir || !matches!(file.name.as_str(),"00000.bin"|"00001.bin")) {return Err("unexpected ordinary fixture content; preserve it".into());}
        parent.cleanup_acceptance_root(&isolated)?;
        if parent.list_at(&root)?.iter().any(|file|file.name==name) {return Err("ordinary test root remains".into());}
        let connections=invocation_connections(&trace)?;drop(parent);let form=auth.current_form()?;
        for id in connections {crate::tasks::connection_tests::device_api(&account.target,&form.token,"DELETE",&format!("connid=0x{id:x}"))?;}
        std::fs::write(evidence.join("cleanup.json"),b"{\"own_fixture_and_rows_removed\":true}").map_err(|e|e.to_string())?;Ok(())
    })();
    println!("ordinary feed={result:?}; cleanup={cleanup:?}");result.unwrap();cleanup.unwrap();
}

#[test]
#[ignore="Requires private NAS credentials and the exact evidence from a terminal invocation; cleans only that fixture"]
fn live_026_cleanup_interrupted_directory_fixture() {
    let previous=PathBuf::from(std::env::var("FNSYNC_026_INTERRUPTED_EVIDENCE").unwrap());
    let isolated=std::fs::read_to_string(previous.join("nas-path.txt")).unwrap();
    let root=std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let name=isolated.strip_prefix(&format!("{root}/")).unwrap();
    let id=name.strip_prefix("sync-acceptance-").unwrap();
    assert!(id.len()==36 && id.bytes().enumerate().all(|(index,byte)|
        if matches!(index,8|13|18|23) {byte==b'-'} else {byte.is_ascii_hexdigit()}));
    let privacy:serde_json::Value=serde_json::from_slice(&std::fs::read(previous.join("privacy.json")).unwrap()).unwrap();
    assert_eq!(privacy["private_credentials_absent"],true);
    let connids=invocation_connections(&previous.join("trace.jsonl")).unwrap();
    let (_,_,accounts)=crate::session::load_saved();let account=accounts.first().unwrap();
    let auth=AccountAuth::for_account(account);let login=auth.login().unwrap();
    let mut parent=SyncClient::connect(login,root.clone()).unwrap();
    let own_connection=parent.connection_for_test();
    assert!(!connids.contains(&own_connection),"cleanup must use an independent invocation");
    let result=(||->Result<(),String>{
        if parent.list_at(&root)?.iter().any(|file|file.name==name) {
            let files=parent.list_at(&isolated)?;
            if files.iter().any(|file|file.is_dir || file.size!=4096 || file.name.strip_suffix(".bin").and_then(|name|name.parse::<usize>().ok())
                .is_none_or(|index|index>=10000 || file.name!=format!("{index:05}.bin"))) {return Err("unexpected interrupted fixture content; preserve it".into());}
            parent.cleanup_acceptance_root(&isolated)?;
            if parent.list_at(&root)?.iter().any(|file|file.name==name) {return Err("interrupted fixture remains".into());}
        }
        let form=auth.current_form()?;
        for id in &connids {crate::tasks::connection_tests::device_api(&account.target,&form.token,"DELETE",&format!("connid=0x{id:x}"))?;}
        let evidence=serde_json::json!({"own_fixture_and_rows_removed":true,"server_database_modified":false,
            "recovered_after_network_failure":true,"path":isolated,"connids":connids});
        std::fs::write(previous.join("cleanup.json"),serde_json::to_vec_pretty(&evidence).unwrap()).map_err(|e|e.to_string())?;
        std::fs::write(PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap()).join("interrupted-cleanup.json"),serde_json::to_vec_pretty(&evidence).unwrap()).map_err(|e|e.to_string())?;
        Ok(())
    })();
    drop(parent);
    let own_cleanup=(||->Result<(),String>{
        let form=auth.current_form()?;
        crate::tasks::connection_tests::device_api(&account.target,&form.token,"DELETE",&format!("connid=0x{own_connection:x}"))?;
        Ok(())
    })();
    println!("interrupted fixture cleanup={result:?}; own connection cleanup={own_cleanup:?}");result.unwrap();own_cleanup.unwrap();
}

fn directory_cost(pause_recovery: bool) {
    let count:usize=std::env::var("FNSYNC_026_FILE_COUNT").unwrap().parse().unwrap();
    assert!(matches!(count,1000|10000),"only the planned fixture sizes are allowed");
    assert_eq!(std::env::var("FNSYNC_TRACE").unwrap(),"1");
    let evidence=PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    std::fs::create_dir_all(&evidence).unwrap();
    let trace=PathBuf::from(std::env::var("FNSYNC_TRACE_FILE").unwrap());
    let root=std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let (_,_,accounts)=crate::session::load_saved();let account=accounts.first().unwrap();
    let auth=AccountAuth::for_account(account);let login=auth.login().unwrap();
    let raw_fixture = std::env::var("FNSYNC_026_RAW_DIRECTORY_FIXTURE").as_deref() == Ok("1");
    let isolated = format!("{root}/sync-acceptance-{}", uuid().unwrap());
    let name = isolated.strip_prefix(&format!("{root}/sync-acceptance-")).unwrap();
    assert!(name.len() == 36 && name.bytes().enumerate().all(|(index, byte)|
        if matches!(index, 8 | 13 | 18 | 23) { byte == b'-' } else { byte.is_ascii_hexdigit() }));
    let name = format!("sync-acceptance-{name}");
    std::fs::write(evidence.join("nas-path.txt"),&isolated).unwrap();
    let mut parent=SyncClient::connect(login.clone(),root.clone()).unwrap();
    parent.mkdir_new(&isolated).unwrap();
    let result=(||->Result<(),String>{
        let prepared=Instant::now();let progress=Arc::new(AtomicUsize::new(0));let mut workers=Vec::new();
        for worker in 0..8 {
            let login=login.clone();let isolated=isolated.clone();let progress=progress.clone();
            workers.push(std::thread::spawn(move ||->Result<(),String>{
                let mut client=SyncClient::connect(login,isolated.clone())?;
                for index in (worker..count).step_by(8) {
                    let path = format!("{isolated}/{index:05}.bin");
                    if raw_fixture { client.seed_directory_fixture(&path, &contents(index,false))?; }
                    else { client.upload_new(&path,&contents(index,false),1)?; }
                    let done=progress.fetch_add(1,Ordering::Relaxed)+1;
                    if done%100==0 || done==count {println!("fixture files={count} created={done}");}
                }
                Ok(())
            }));
        }
        let mut failure=None;
        for worker in workers {
            let result=worker.join().map_err(|_|"fixture writer panicked".to_owned()).and_then(|r|r);
            if let Err(error)=result {failure.get_or_insert(error);}
        }
        if let Some(error)=failure {return Err(error);}
        let prepared_ms=prepared.elapsed().as_millis();
        println!("fixture files={count} prepared_ms={prepared_ms}; waiting32s for RECENT_WRITES window");
        std::thread::sleep(Duration::from_secs(32));
        let local=tempfile::tempdir().map_err(|e|e.to_string())?;let stamps=local.path().join("remote-stamps.json");
        if pause_recovery {
            assert_eq!(count,1000);
            let offset=std::fs::metadata(&trace).map_err(|e|e.to_string())?.len();
            let cancellation=Arc::new(crate::traffic::Cancellation::default());
            crate::traffic::bind(cancellation.clone());
            let mut interrupted=NasRemote::new(SyncClient::connect(login.clone(),isolated.clone())?,Default::default()).persist_stamps(stamps.clone());
            let flag=cancellation.clone();let checkpoint_file=stamps.clone();
            let monitor=std::thread::spawn(move || {
                let deadline=Instant::now()+Duration::from_secs(120);
                loop {
                    let entries=std::fs::read(&checkpoint_file).ok().and_then(|bytes|serde_json::from_slice::<serde_json::Value>(&bytes).ok())
                        .and_then(|value|value["entries"].as_object().map(|entries|entries.len())).unwrap_or(0);
                    if entries>=128 || Instant::now()>=deadline {flag.pause();return entries;}
                    std::thread::sleep(Duration::from_millis(10));
                }
            });
            let failure=interrupted.scan_startup();let trigger=monitor.join().map_err(|_|"pause monitor panicked")?;
            drop(interrupted);cancellation.resume();
            let bytes=std::fs::read(&stamps).map_err(|e|e.to_string())?;
            let checkpoint:Stamps=serde_json::from_slice(&bytes).map_err(|e|e.to_string())?;
            let saved=checkpoint.entries.len();
            if trigger<128 || saved<128 || saved>=count || checkpoint.startup_anchor.is_none() || failure.is_ok() {
                return Err(format!("pause did not preserve a partial verified directory: trigger={trigger}, saved={saved}, result={failure:?}"));
            }
            let started=Instant::now();
            let mut resumed=NasRemote::new(SyncClient::connect(login.clone(),isolated.clone())?,Default::default()).persist_stamps(stamps.clone());
            let observed=resumed.scan_startup()?;let stats=resumed.startup_scan_stats();
            let verdict=observed.len()==count && stats.signature_hits==saved as u64 && stats.signature_refreshes==(count-saved) as u64;
            let receipt=serde_json::json!({"files":count,"saved_verified":saved,"pause_trigger":trigger,
                "pause_error":failure.err(),"observed":observed.len(),"stats":stats,"restart_ms":started.elapsed().as_millis(),
                "network":trace_interval(&trace,offset)?,"disk_restart_reused_all_verified_chunks":verdict});
            std::fs::write(evidence.join("pause-recovery.json"),serde_json::to_vec_pretty(&receipt).unwrap()).map_err(|e|e.to_string())?;
            println!("pause recovery {receipt}");
            if !verdict {return Err("disk restart did not reuse exact verified directory chunks".into());}
            // This fixture certifies recovery; a later scan here would be warm.
            return Ok(());
        }
        let mut scenarios=Vec::new();let mut original=None;
        for scenario in ["cold","warm_restart","backlog_one_file"] {
            if scenario=="backlog_one_file" {
                let mut writer=SyncClient::connect(login.clone(),isolated.clone())?;
                writer.upload_update(&format!("{isolated}/{:05}.bin",count-1),&contents(count-1,true),2,
                    original.as_ref().ok_or("initial last-file stamp missing")?)?;
            }
            let offset=std::fs::metadata(&trace).map_err(|e|e.to_string())?.len();
            let before=crate::traffic::totals();let started=Instant::now();
            let mut remote=NasRemote::new(SyncClient::connect(login.clone(),isolated.clone())?,Default::default()).persist_stamps(stamps.clone());
            let timeout = Duration::from_secs(if scenario == "cold" { 1800 } else { 10 });
            let mut observations=Vec::new();
            let mut observed=ready_snapshot(&mut remote,started,timeout,&mut observations,&evidence,scenario)?;
            // Native event publication is asynchronous under load. Certify
            // bounded eventual convergence, preserving evidence of every poll.
            while scenario=="backlog_one_file" && started.elapsed()<Duration::from_secs(10)
                && observed.get(&format!("{:05}.bin",count-1)).is_none_or(|last|
                    last.mtime!=2 || last.same_file_content(original.as_ref().unwrap())) {
                std::thread::sleep(Duration::from_millis(500));
                observed=ready_snapshot(&mut remote,started,timeout,&mut observations,&evidence,scenario)?;
                observations.push(serde_json::json!({"elapsed_ms":started.elapsed().as_millis(),
                    "last":observed.get(&format!("{:05}.bin",count-1)),"stats":remote.startup_scan_stats()}));
            }
            let elapsed_ms=started.elapsed().as_millis();let after=crate::traffic::totals();let stats=remote.startup_scan_stats();
            std::fs::write(evidence.join(format!("{scenario}-observations.json")),serde_json::to_vec_pretty(&observations).unwrap()).map_err(|e|e.to_string())?;
            if observed.len()!=count {return Err(format!("{scenario}: observed {}, expected {count}",observed.len()));}
            for index in 0..count {
                let entry = observed.get(&format!("{index:05}.bin")).ok_or("fixture file absent")?;
                let updated = scenario == "backlog_one_file" && index == count-1;
                if entry.is_dir || entry.size != 4096 || entry.mtime != if updated { 2 } else { 1 }
                    || !entry.matches_reader(contents(index,updated).as_slice(),None)? {
                    return Err(format!("{scenario}: file {index:05}.bin differs from fixture content"));
                }
            }
            let last=observed.get(&format!("{:05}.bin",count-1)).ok_or("last file absent")?;
            if scenario=="cold" {original=Some(last.clone());}
            if scenario=="warm_restart" && Some(last)!=original.as_ref() {return Err("warm restart changed last file baseline".into());}
            if scenario=="backlog_one_file" && (last.mtime!=2 || last.same_file_content(original.as_ref().unwrap())) {return Err("backlog did not observe changed last file".into());}
            let network=trace_interval(&trace,offset)?;
            let receipt=serde_json::json!({"files":count,"scenario":scenario,"elapsed_ms":elapsed_ms,"stats":stats,
                "metered_transfer_body_bytes":{"tx":after.0-before.0,"rx":after.1-before.1},"network":network,"observations":observations,
                "stamps_bytes":std::fs::metadata(&stamps).map_or(0,|m|m.len()),
                "feed_bytes":std::fs::metadata(local.path().join("remote-feed.sqlite3")).map_or(0,|m|m.len()),"last":last});
            println!("measurement {}",receipt);scenarios.push(receipt);
        }
        std::fs::write(evidence.join("measurements.json"),serde_json::to_vec_pretty(&serde_json::json!({"files":count,"prepared_ms":prepared_ms,"raw_fixture_preparation":raw_fixture,"recent_write_wait_seconds":32,"scenarios":scenarios})).unwrap()).map_err(|e|e.to_string())?;
        let form=auth.current_form()?;let traced=std::fs::read_to_string(&trace).map_err(|e|e.to_string())?;
        if [form.password.as_str(),form.token.as_str()].iter().filter(|value|!value.is_empty()).any(|value|traced.contains(value)) {return Err("private credential found in trace; preserve private evidence for repair".into());}
        Ok(())
    })();
    let cleanup=(||->Result<(),String>{
        let mut check=SyncClient::connect(login.clone(),isolated.clone())?;
        let files=check.list_at(&isolated)?;
        if files.iter().any(|file|file.is_dir || file.name.strip_suffix(".bin").and_then(|stem|stem.parse::<usize>().ok())
            .is_none_or(|index|index>=count || file.name!=format!("{index:05}.bin"))) {return Err("unexpected fixture content; preserve it".into());}
        drop(check);parent.cleanup_acceptance_root(&isolated)?;
        if parent.list_at(&root)?.iter().any(|file|file.name==name) {return Err("acceptance root remained after cleanup".into());}
        let connections=invocation_connections(&trace)?;
        if !connections.contains(&parent.connection_for_test()) {return Err("primary invocation connection missing from trace".into());}
        drop(parent);let form=auth.current_form()?;
        // The user's NAS may have many device pages. Remove only connection
        // IDs proven by this private invocation, rather than inspecting page 1.
        for id in &connections {
            crate::tasks::connection_tests::device_api(&account.target,&form.token,"DELETE",&format!("connid=0x{id:x}"))?;
        }
        std::fs::write(evidence.join("cleanup.json"),b"{\"own_fixture_and_rows_removed\":true,\"server_database_modified\":false}").map_err(|e|e.to_string())?;
        Ok(())
    })();
    println!("NAS directory performance={result:?}; cleanup={cleanup:?}");result.unwrap();cleanup.unwrap();
}
