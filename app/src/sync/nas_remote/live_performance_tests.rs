//! Explicitly opted-in measurements against an invocation-owned NAS fixture.
use super::*;
use crate::proto::addr::Target;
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
    let (auth,target)=live_account();let login=auth.login().unwrap();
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
        let receipt=serde_json::json!({"files":2,"cold":first,"timing":scan_timing(&runner)});
        std::fs::write(evidence.join("ordinary-cold.json"),serde_json::to_vec_pretty(&receipt).unwrap()).map_err(|e|e.to_string())?;
        drop(runner);drop(remote);
        let offset=std::fs::metadata(&trace).map_err(|e|e.to_string())?.len();let started=Instant::now();
        let mut remote=NasRemote::new(connect_reader()?,Default::default()).persist_stamps(stamps);
        let mut runner=Runner::new(&local,&state,identity,crate::model::Mode::DownloadOnly,Default::default())?;
        let warm=ready(&mut runner,&mut remote)?;
        let network=trace_interval(&trace,offset)?;
        for index in 0..2 {if std::fs::read(local.join(format!("{index:05}.bin"))).map_err(|e|e.to_string())?!=contents(index,false) {return Err("ordinary restart changed verified local bytes".into());}}
        let certified=warm.failed==0 && warm.uploaded==0 && warm.downloaded==0 && warm.deleted==0
            && network["control_file_ls_requests"]==0 && network["http_requests"]["event/pull"].as_u64().is_some_and(|n|n>=1);
        let receipt=serde_json::json!({"files":2,"elapsed_ms":started.elapsed().as_millis(),"warm":warm,"timing":scan_timing(&runner),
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
        let receipt=serde_json::json!({"files":2,"elapsed_ms":started.elapsed().as_millis(),"backlog":backlog,"timing":scan_timing(&runner),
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
        for id in connections {crate::tasks::connection_tests::device_api(&target,&form.token,"DELETE",&format!("connid=0x{id:x}"))?;}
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
    let (auth,target)=live_account();let login=auth.login().unwrap();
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
        for id in &connids {crate::tasks::connection_tests::device_api(&target,&form.token,"DELETE",&format!("connid=0x{id:x}"))?;}
        let evidence=serde_json::json!({"own_fixture_and_rows_removed":true,"server_database_modified":false,
            "recovered_after_network_failure":true,"path":isolated,"connids":connids});
        std::fs::write(previous.join("cleanup.json"),serde_json::to_vec_pretty(&evidence).unwrap()).map_err(|e|e.to_string())?;
        std::fs::write(PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap()).join("interrupted-cleanup.json"),serde_json::to_vec_pretty(&evidence).unwrap()).map_err(|e|e.to_string())?;
        Ok(())
    })();
    drop(parent);
    let own_cleanup=(||->Result<(),String>{
        let form=auth.current_form()?;
        crate::tasks::connection_tests::device_api(&target,&form.token,"DELETE",&format!("connid=0x{own_connection:x}"))?;
        Ok(())
    })();
    println!("interrupted fixture cleanup={result:?}; own connection cleanup={own_cleanup:?}");result.unwrap();own_cleanup.unwrap();
}

/// Chunks of the stamps file a walk has saved so far.
fn saved_chunks(stamps: &Path) -> usize {
    std::fs::read(stamps).ok().and_then(|bytes|serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .and_then(|value|value["entries"].as_object().map(|entries|entries.len())).unwrap_or(0)
}

/// Close the TCP sockets this process holds to `port`, the way a lost network
/// closes them. Only this process's descriptor table is read, a socket is
/// shut down and never closed, and every other socket is left alone.
#[cfg(target_os = "linux")]
fn cut_nas_sockets(port: u16) -> usize {
    use std::net::{Shutdown, TcpStream};
    use std::os::fd::FromRawFd;
    let socket_inode=|link:std::path::PathBuf| {
        let link=link.to_string_lossy().into_owned();
        link.strip_prefix("socket:[").and_then(|link|link.strip_suffix(']')).and_then(|inode|inode.parse::<u64>().ok())
    };
    let mut own=BTreeMap::new();
    for entry in std::fs::read_dir("/proc/self/fd").into_iter().flatten().flatten() {
        let descriptor=entry.file_name().to_string_lossy().parse::<i32>().ok();
        if let (Some(descriptor),Some(inode))=(descriptor,std::fs::read_link(entry.path()).ok().and_then(socket_inode)) {own.insert(inode,descriptor);}
    }
    let nas_port=format!("{port:04X}");let mut cut=0;
    for line in std::fs::read_to_string("/proc/net/tcp").ok().into_iter()
        .chain(std::fs::read_to_string("/proc/net/tcp6").ok())
        .flat_map(|table|table.lines().skip(1).map(str::to_owned).collect::<Vec<_>>()) {
        let columns:Vec<&str>=line.split_whitespace().collect();
        let remote=columns.get(2).and_then(|remote|remote.rsplit_once(':')).map(|(_,remote)|remote.to_owned());
        let socket=columns.get(9).and_then(|inode|inode.parse::<u64>().ok()).and_then(|inode|own.get(&inode));
        if remote.as_deref()!=Some(nas_port.as_str()) {continue;}
        let Some(descriptor)=socket else {continue};
        // SAFETY: the descriptor table of this process lists a live socket. The
        // view shuts it down and is never dropped, so nothing is closed.
        let stream=std::mem::ManuallyDrop::new(unsafe {TcpStream::from_raw_fd(*descriptor)});
        if stream.shutdown(Shutdown::Both).is_ok() {cut+=1;}
    }
    cut
}
/// Reading this process's open sockets is only implemented for Linux; the
/// disconnect scenario then reports that it closed nothing.
#[cfg(not(target_os = "linux"))]
fn cut_nas_sockets(_: u16) -> usize { 0 }

fn directory_cost(pause_recovery: bool) {
    let count:usize=std::env::var("FNSYNC_026_FILE_COUNT").unwrap().parse().unwrap();
    assert!(matches!(count,1000|10000),"only the planned fixture sizes are allowed");
    assert_eq!(std::env::var("FNSYNC_TRACE").unwrap(),"1");
    let evidence=PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    std::fs::create_dir_all(&evidence).unwrap();
    let trace=PathBuf::from(std::env::var("FNSYNC_TRACE_FILE").unwrap());
    let root=std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let (auth,target)=live_account();let login=auth.login().unwrap();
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
        // Opt-in: the connection is lost while a walk is running. Every socket
        // this process holds to the NAS is closed, as a lost network closes
        // them; the walk fails as a reconnect case, a new connection resumes
        // from the chunks the interrupted one saved, and the session then
        // answers from its feed again.
        if std::env::var("FNSYNC_026_DISCONNECT").as_deref()==Ok("1") {
            assert_eq!(count,1000);
            let offset=std::fs::metadata(&trace).map_err(|e|e.to_string())?.len();
            let mut interrupted=NasRemote::new(SyncClient::connect(login.clone(),isolated.clone())?,Default::default()).persist_stamps(stamps.clone());
            let checkpoint_file=stamps.clone();let ended=Arc::new(std::sync::atomic::AtomicBool::new(false));
            let watch=ended.clone();
            let monitor=std::thread::spawn(move || {
                let deadline=Instant::now()+Duration::from_secs(120);
                loop {
                    let entries=saved_chunks(&checkpoint_file);
                    // A walk that ended by itself is not cut after the fact.
                    if entries>=128 || watch.load(Ordering::Acquire) {return (entries,cut_nas_sockets(target.port));}
                    if Instant::now()>=deadline {return (entries,0);}
                    std::thread::sleep(Duration::from_millis(10));
                }
            });
            let failure=interrupted.scan_startup();ended.store(true,Ordering::Release);
            let (trigger,cut)=monitor.join().map_err(|_|"disconnect monitor panicked")?;
            let disconnected=crate::sync::remote::RemoteFs::needs_reconnect(&interrupted);
            let interrupted_stats=interrupted.startup_scan_stats();
            drop(interrupted);
            // The lost network retired the control connection as well. The task
            // loop reconnects before it asks for anything else; so does a
            // failed verdict, which still has to clean the fixture up.
            parent=SyncClient::connect(login.clone(),root.clone())?;
            let bytes=std::fs::read(&stamps).map_err(|e|e.to_string())?;
            let checkpoint:Stamps=serde_json::from_slice(&bytes).map_err(|e|e.to_string())?;
            let saved=checkpoint.entries.len();
            if trigger<128 || cut==0 || saved<128 || saved>=count || checkpoint.startup_anchor.is_none() || failure.is_ok() || !disconnected {
                return Err(format!("the lost connection did not stop the walk as a reconnect: trigger={trigger}, sockets={cut}, saved={saved}, reconnect={disconnected}, result={failure:?}"));
            }
            let started=Instant::now();
            let mut resumed=NasRemote::new(SyncClient::connect(login.clone(),isolated.clone())?,Default::default()).persist_stamps(stamps.clone());
            let observed=resumed.scan_startup()?;let stats=resumed.startup_scan_stats();
            let verdict=observed.len()==count && stats.signature_hits==saved as u64 && stats.signature_refreshes==(count-saved) as u64;
            // No refresh of every file: the reconnected session is served by pages.
            let steady=Instant::now();let again=resumed.scan_startup()?;let steady_stats=resumed.startup_scan_stats();let steady_ms=steady.elapsed().as_millis();
            let served=again.len()==count && steady_stats.signature_refreshes<count as u64;
            let receipt=serde_json::json!({"files":count,"walk_stopped_after_chunks":trigger,"saved_verified":saved,"sockets_closed":cut,
                "scan_error":failure.err(),"reported_as_reconnect":disconnected,"interrupted_stats":interrupted_stats,
                "reconnect_and_resume_ms":started.elapsed().as_millis(),"observed":observed.len(),"stats":stats,
                "next_observation_ms":steady_ms,"next_stats":steady_stats,"network":trace_interval(&trace,offset)?,
                "reconnected_with_exact_view":verdict,"next_observation_served_without_walk":served});
            std::fs::write(evidence.join("disconnect-recovery.json"),serde_json::to_vec_pretty(&receipt).unwrap()).map_err(|e|e.to_string())?;
            println!("disconnect recovery {receipt}");
            if !verdict {return Err("the reconnected walk did not reuse the exact verified directory chunks".into());}
            if !served {return Err("the reconnected session walked the tree again on its next observation".into());}
            // This fixture certifies the reconnect; nothing else is measured on it.
            return Ok(());
        }
        // Opt-in: a backlog larger than one observation may page through. The
        // first observation stops at its page limit and saves where it stopped
        // without any view; the next one resumes from that position.
        if std::env::var("FNSYNC_026_PAGINATION_INTERRUPT").as_deref()==Ok("1") {
            assert_eq!(count,10000,"the page limit is reached with the 10000-file fixture and its extra changes");
            // These updates add about 7000 feed positions to the 30250 of the
            // creation: around 19 pages, so the sixteenth still reports more.
            let touched=count*3/10;
            let extra=Instant::now();let progress=Arc::new(AtomicUsize::new(0));let mut workers=Vec::new();
            for worker in 0..4 {
                let login=login.clone();let isolated=isolated.clone();let progress=progress.clone();
                workers.push(std::thread::spawn(move ||->Result<(),String>{
                    let mut writer=SyncClient::connect(login,isolated.clone())?;
                    let listed=writer.list_at(&isolated)?;
                    for index in (worker..touched).step_by(4) {
                        let name=format!("{index:05}.bin");let path=format!("{isolated}/{name}");
                        let meta=listed.iter().find(|file|file.name==name).ok_or("fixture file missing before its update")?;
                        let stamp=writer.file_stamp_listed(&path,meta)?;
                        writer.upload_update(&path,&contents(index,true),2,&stamp)?;
                        let done=progress.fetch_add(1,Ordering::Relaxed)+1;
                        if done%500==0 || done==touched {println!("extra changes={touched} applied={done}");}
                    }
                    Ok(())
                }));
            }
            let mut failure=None;
            for worker in workers {
                let result=worker.join().map_err(|_|"extra change writer panicked".to_owned()).and_then(|r|r);
                if let Err(error)=result {failure.get_or_insert(error);}
            }
            if let Some(error)=failure {return Err(error);}
            let extra_ms=extra.elapsed().as_millis();
            println!("extra changes applied_ms={extra_ms}; waiting32s for the feed notices to drain");
            // The NAS keeps announcing the feed position for a few seconds after
            // the last write. A walk must not read those notices as a change.
            std::thread::sleep(Duration::from_secs(32));
            let local=tempfile::tempdir().map_err(|e|e.to_string())?;let stamps=local.path().join("remote-stamps.json");
            let offset=std::fs::metadata(&trace).map_err(|e|e.to_string())?.len();
            let started=Instant::now();
            let mut remote=NasRemote::new(SyncClient::connect(login.clone(),isolated.clone())?,Default::default()).persist_stamps(stamps.clone());
            let first=remote.scan_startup();
            let first_stats=remote.startup_scan_stats();let first_ms=started.elapsed().as_millis();
            let stopped_at_limit=first.as_ref().err().is_some_and(|error| error.contains("全量事件积压"));
            let checkpoint:serde_json::Value=serde_json::from_slice(&std::fs::read(&stamps).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?;
            let saved_cursor=checkpoint["startup_anchor"]["cursor"].as_u64();
            let saved_stamps=checkpoint["entries"].as_object().map_or(0,serde_json::Map::len);
            let committed=rusqlite::Connection::open(local.path().join("remote-feed.sqlite3")).ok()
                .and_then(|connection| connection.query_row("SELECT COUNT(*) FROM checkpoint",[],|row| row.get::<_,i64>(0)).ok()).unwrap_or(0);
            if !stopped_at_limit || saved_stamps!=0 || saved_cursor.unwrap_or(0)==0 || committed!=0 {
                return Err(format!("the interrupted full pagination did not stop cleanly: result={first:?} stats={first_stats:?} saved_cursor={saved_cursor:?} saved_stamps={saved_stamps} committed_snapshots={committed}"));
            }
            let mut observations=Vec::new();
            let observed=ready_snapshot(&mut remote,started,Duration::from_secs(1800),&mut observations,&evidence,"pagination_interruption")?;
            let mut recorded=vec![serde_json::json!({"elapsed_ms":first_ms,"error":first.as_ref().err(),"observed":null,
                "stats":first_stats,"saved_anchor_cursor":saved_cursor})];
            recorded.extend(observations.iter().cloned());
            std::fs::write(evidence.join("pagination_interruption-observations.json"),serde_json::to_vec_pretty(&recorded).unwrap()).map_err(|e|e.to_string())?;
            let stats=remote.startup_scan_stats();
            // Every file is checked, and the first one that differs is named.
            let mut mismatch=None;
            for index in 0..count {
                let Some(entry)=observed.get(&format!("{index:05}.bin")) else {mismatch=Some(format!("{index:05}.bin absent"));break;};
                let updated=index<touched;
                if entry.is_dir || entry.size!=4096 || entry.mtime!=if updated {2} else {1} {
                    mismatch=Some(format!("{index:05}.bin is_dir={} size={} mtime={} updated={updated}",entry.is_dir,entry.size,entry.mtime));break;
                }
                if !entry.matches_reader(contents(index,updated).as_slice(),None)? {
                    mismatch=Some(format!("{index:05}.bin content differs updated={updated}"));break;
                }
            }
            let exact=mismatch.is_none() && observed.len()==count && stats.signature_refreshes==count as u64 && stats.signature_hits==0;
            let receipt=serde_json::json!({"files":count,"extra_changes":touched,"extra_changes_ms":extra_ms,"settle_wait_seconds":32,
                "page_limit_observation_ms":first_ms,"first_error":first.as_ref().err(),"saved_anchor_cursor":saved_cursor,
                "committed_snapshots_after_interruption":committed,"observations":recorded.len(),"observed":observed.len(),
                "first_mismatch":mismatch,"resumed_ms":started.elapsed().as_millis(),"stats":stats,"network":trace_interval(&trace,offset)?,
                "resumed_from_saved_position_with_exact_view":exact});
            std::fs::write(evidence.join("pagination-interruption.json"),serde_json::to_vec_pretty(&receipt).unwrap()).map_err(|e|e.to_string())?;
            println!("pagination interruption {receipt}");
            if !exact {return Err(format!("the resumed pagination did not produce the exact view: {}",
                mismatch.unwrap_or_else(||format!("observed {} of {count}, refreshed {}",observed.len(),stats.signature_refreshes))));}
            // This fixture certifies the resume; nothing else is measured on it.
            return Ok(());
        }
        // Opt-in tail: wait for the real interval instead of editing the saved
        // record, restarting once before it has elapsed, then observing once
        // after it has elapsed and running the walk that observation defers.
        let mut plan=vec!["cold","warm_restart","backlog_one_file"];
        if std::env::var("FNSYNC_026_PERIODIC_WAIT").as_deref()==Ok("1") {plan.extend(["warm_before_expiry","periodic_deferred","periodic_walk"]);}
        let mut scenarios=Vec::new();let mut original=None;let mut full_scan_ended=0u64;let mut uncertified=Vec::new();
        for scenario in plan {
            if matches!(scenario,"warm_before_expiry"|"periodic_deferred") {
                let seconds=if scenario=="warm_before_expiry" {1700} else {1815};
                let wake=std::time::SystemTime::UNIX_EPOCH+Duration::from_secs(full_scan_ended+seconds);
                println!("waiting {} s before {scenario}",wake.duration_since(std::time::SystemTime::now()).map_err(|_|"系统时间错误")?.as_secs());
                while std::time::SystemTime::now()<wake {std::thread::sleep(Duration::from_secs(1));}
                // The NAS may have retired the idle control connection.
                parent=SyncClient::connect(login.clone(),root.clone())?;
            }
            if scenario=="backlog_one_file" {
                let mut writer=SyncClient::connect(login.clone(),isolated.clone())?;
                writer.upload_update(&format!("{isolated}/{:05}.bin",count-1),&contents(count-1,true),2,
                    original.as_ref().ok_or("initial last-file stamp missing")?)?;
            }
            let offset=std::fs::metadata(&trace).map_err(|e|e.to_string())?.len();
            let before=crate::traffic::totals();let started=Instant::now();
            let mut remote=NasRemote::new(SyncClient::connect(login.clone(),isolated.clone())?,Default::default()).persist_stamps(stamps.clone());
            if scenario=="periodic_walk" {remote.request_anti_entropy();}
            let timeout = Duration::from_secs(if matches!(scenario, "cold" | "periodic_walk") { 1800 } else { 10 });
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
                let updated = !matches!(scenario,"cold"|"warm_restart") && index == count-1;
                if entry.is_dir || entry.size != 4096 || entry.mtime != if updated { 2 } else { 1 }
                    || !entry.matches_reader(contents(index,updated).as_slice(),None)? {
                    return Err(format!("{scenario}: file {index:05}.bin differs from fixture content"));
                }
            }
            let last=observed.get(&format!("{:05}.bin",count-1)).ok_or("last file absent")?;
            if scenario=="cold" {original=Some(last.clone());full_scan_ended=std::time::SystemTime::now().duration_since(std::time::SystemTime::UNIX_EPOCH).map_err(|_|"系统时间错误")?.as_secs();}
            if scenario=="warm_restart" && Some(last)!=original.as_ref() {return Err("warm restart changed last file baseline".into());}
            if scenario=="backlog_one_file" && (last.mtime!=2 || last.same_file_content(original.as_ref().unwrap())) {return Err("backlog did not observe changed last file".into());}
            if matches!(scenario,"warm_before_expiry"|"periodic_deferred"|"periodic_walk") && (last.mtime!=2 || last.same_file_content(original.as_ref().unwrap())) {return Err(format!("{scenario}: the observed change was lost"));}
            // Each scenario reports the branch it really took. The first scan
            // has no fixed reason: a backlog can split it over several observations.
            // Before expiry a page serves the observation. It is quiet, or it
            // carries residual events that need no directory; neither is a walk.
            let expected=match scenario {"warm_restart"=>Some("warm_no_change"),"warm_before_expiry"=>Some("warm_no_change|incremental_changes"),"backlog_one_file"=>Some("incremental_changes"),
                "periodic_deferred"=>Some("periodic_deferred"),"periodic_walk"=>Some("periodic_full"),_=>None};
            let reason=serde_json::to_value(stats).map_err(|e|e.to_string())?["reason"].as_str().unwrap_or("").to_owned();
            let reported_expected_reason=expected.is_none_or(|expected| expected.split('|').any(|expected| expected==reason.as_str()));
            if !reported_expected_reason {uncertified.push(format!("{scenario}: reported reason {reason:?}, expected {expected:?}"));}
            // A healthy feed answers the expired interval with pages alone and
            // owes the walk; the walk the task then asks for signs every file again.
            let certified=match scenario {
                "warm_before_expiry"=>stats.signature_refreshes<count as u64,
                "periodic_deferred"=>stats.directory_requests==0 && stats.signature_refreshes==0 && stats.signature_hits==0 && remote.take_anti_entropy_due(),
                "periodic_walk"=>stats.signature_refreshes==count as u64 && stats.signature_hits==0 && !remote.take_anti_entropy_due(),
                _=>true};
            if !certified {uncertified.push(format!("{scenario}: unexpected work for an expired interval (requests {}, hits {}, refreshes {})",
                stats.directory_requests,stats.signature_hits,stats.signature_refreshes));}
            let network=trace_interval(&trace,offset)?;
            let receipt=serde_json::json!({"files":count,"scenario":scenario,"elapsed_ms":elapsed_ms,"stats":stats,
                "metered_transfer_body_bytes":{"tx":after.0-before.0,"rx":after.1-before.1},"network":network,"observations":observations,
                "stamps_bytes":std::fs::metadata(&stamps).map_or(0,|m|m.len()),
                "feed_bytes":std::fs::metadata(local.path().join("remote-feed.sqlite3")).map_or(0,|m|m.len()),"last":last});
            println!("measurement {}",receipt);scenarios.push(receipt);
        }
        std::fs::write(evidence.join("measurements.json"),serde_json::to_vec_pretty(&serde_json::json!({"files":count,"prepared_ms":prepared_ms,"raw_fixture_preparation":raw_fixture,"recent_write_wait_seconds":32,"scenarios":scenarios})).unwrap()).map_err(|e|e.to_string())?;
        // Every scenario is measured before an unexpected reason fails the run.
        if !uncertified.is_empty() {return Err(uncertified.join("；"));}
        let form=auth.current_form()?;let traced=std::fs::read_to_string(&trace).map_err(|e|e.to_string())?;
        if [form.password.as_str(),form.token.as_str()].iter().filter(|value|!value.is_empty()).any(|value|traced.contains(value)) {return Err("private credential found in trace; preserve private evidence for repair".into());}
        Ok(())
    })();
    let cleanup=(||->Result<(),String>{
        // A scenario that lost its connection leaves a retired control client.
        if parent.needs_reconnect() {parent=SyncClient::connect(login.clone(),root.clone())?;}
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
            crate::tasks::connection_tests::device_api(&target,&form.token,"DELETE",&format!("connid=0x{id:x}"))?;
        }
        std::fs::write(evidence.join("cleanup.json"),b"{\"own_fixture_and_rows_removed\":true,\"server_database_modified\":false}").map_err(|e|e.to_string())?;
        Ok(())
    })();
    println!("NAS directory performance={result:?}; cleanup={cleanup:?}");result.unwrap();cleanup.unwrap();
}

/// A private live login. Credentials arrive by environment and stay in memory.
/// The device identity belongs to the private `XDG_CONFIG_HOME` installation,
/// never to this machine's real one, so no existing device record is touched.
#[test]
#[ignore = "requires private profile and explicitly configured NAS test root"]
fn live_readonly_demand_reconnect_smoke() {
    let (auth, target) = live_login().expect("explicit test login");
    let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let temp = tempfile::tempdir().unwrap();
    let result = (|| -> Result<(), String> {
        let login = auth.login()?;
        let hints = crate::sync::client::ChangeHints::for_task(&temp.path().join("connection.json"), "readonly-test")?;
        for sample in 0..6 {
            let started = Instant::now();
            let client = SyncClient::connect_task(login.clone(), root.clone(), hints.clone(),
                crate::model::Mode::DownloadOnly, None)?;
            let mut adapter = NasRemote::new(client, Default::default()).persist_stamps(temp.path().join("stamps.json"));
            adapter.set_demand_mode(true);
            println!("FNSYNC_CHECK connected={sample} connect_ms={}", started.elapsed().as_millis());
            let remote: crate::sync::remote::SharedRemote = Arc::new(std::sync::Mutex::new(Box::new(adapter)));
            // Like the worker, retain the adapter and cache when a bounded
            // event page sequence saves progress without publishing a view.
            let mut passes = 0;
            let mut previous = None;
            let mut first_cursor = None;
            loop {
                let result = crate::sync::demand::measure_readonly_rounds(temp.path(), remote.clone(), sample);
                match result {
                    Err(error) if crate::sync::client::feed::view_building(&error)
                        && remote.lock().unwrap().take_feed_continuation() => {
                        let (epoch, cursor) = remote.lock().unwrap().test_feed_progress()
                            .ok_or("missing continuation checkpoint")?;
                        if let Some((last_epoch, last_cursor)) = previous {
                            if last_epoch != epoch || cursor <= last_cursor {
                                return Err("continuation stalled or epoch changed".into());
                            }
                        }
                        let advanced = cursor - *first_cursor.get_or_insert(cursor);
                        std::thread::sleep(Duration::from_millis(10));
                        previous = Some((epoch, cursor));
                        passes += 1;
                        if passes == 2 || passes % 128 == 0 {
                            println!("FNSYNC_CHECK checkpoint={passes} advanced={advanced}");
                        }
                        if started.elapsed() > Duration::from_secs(420) || passes >= 4096 {
                            return Err("continuation time budget reached".into());
                        }
                    }
                    other => { other?; break; }
                }
            }
            println!("FNSYNC_CHECK done={sample} continuations={passes} total_ms={}", started.elapsed().as_millis());
            remote.lock().unwrap().retire_connection();
        }
        Ok(())
    })();
    let removed = remove_own_device_rows(&auth, &target).unwrap();
    let left = remove_own_device_rows(&auth, &target).unwrap();
    println!("FNSYNC_CHECK removed={removed} left={left}");
    assert_eq!(left, 0);
    result.unwrap();
}

fn live_login() -> Option<(Arc<AccountAuth>, Target)> {
    let address = std::env::var("FNSYNC_LIVE_NAS").ok()?;
    let user = std::env::var("FNSYNC_LIVE_USER").expect("FNSYNC_LIVE_USER");
    let password = std::env::var("FNSYNC_LIVE_PASSWORD").expect("FNSYNC_LIVE_PASSWORD");
    let https = std::env::var("FNSYNC_LIVE_HTTPS").as_deref() != Ok("0");
    assert!(std::env::var_os("XDG_CONFIG_HOME").is_some(), "live tests must run with a private XDG_CONFIG_HOME");
    let (host, port) = address.rsplit_once(':').expect("FNSYNC_LIVE_NAS is host:port");
    let target = Target { host: host.to_owned(), port: port.parse().expect("FNSYNC_LIVE_NAS port"), https };
    let mut form = crate::session::ConnectForm::default();
    form.address = host.to_owned();
    form.port = target.port;
    form.https = https;
    form.username = user;
    form.password = password;
    form.accept_self_signed = true;
    Some((AccountAuth::new(target.clone(), &form), target))
}

/// The account a live measurement runs as: environment credentials when
/// given, so the password stays out of every file; otherwise the saved one.
pub(crate) fn live_account() -> (Arc<AccountAuth>, Target) {
    live_login().unwrap_or_else(|| {
        let (_, _, accounts) = crate::session::load_saved();
        let account = accounts.first().unwrap();
        (AccountAuth::for_account(account), account.target.clone())
    })
}

/// A round's observation timing, as the ordinary task log reports it.
fn scan_timing(runner: &crate::sync::runner::Runner) -> serde_json::Value {
    runner.scan_timing().map(|timing| serde_json::json!({"local_ms":timing.local.as_millis(),
        "remote_ms":timing.remote.as_millis(),"remote":timing.remote_stats})).unwrap_or(serde_json::Value::Null)
}

/// Removes only the device rows that carry this invocation's own identity.
/// Removes only the device rows of this invocation's private identity. Its
/// name sorts after the other live tests, so a filtered run cleans up last.
#[test]
#[ignore = "Requires explicit private NAS credentials from the environment; removes only this invocation's device rows"]
fn live_026_z_remove_this_invocations_device_rows() {
    let Some((auth, target)) = live_login() else { return; };
    auth.login().expect("login");
    let removed = remove_own_device_rows(&auth, &target).expect("remove own device rows");
    let left = remove_own_device_rows(&auth, &target).expect("recheck own device rows");
    println!("own device rows removed={removed} left={left}");
    assert_eq!(left, 0, "this invocation's device rows remain on the NAS");
}

/// Read-only: which frames the NAS pushes to one connection that writes
/// nothing. With `FNSYNC_026_FRAME_SECONDS` set it records them for that long.
#[test]
#[ignore = "Requires explicit private NAS credentials from the environment; read-only, removes only its own device rows"]
fn live_026_record_frames_pushed_to_an_idle_connection() {
    let Some(seconds)=std::env::var("FNSYNC_026_FRAME_SECONDS").ok() else { return; };
    let seconds:u64=seconds.parse().unwrap();
    let (auth,target)=live_account();let login=auth.login().unwrap();
    let root=std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let evidence=PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    let client=SyncClient::connect(login,root).unwrap();
    let started=Instant::now();let mut recorded=0;let mut frames=Vec::new();
    while started.elapsed()<Duration::from_secs(seconds) {
        for frame in client.observed_event_frames_for_test().into_iter().skip(recorded) {
            println!("frame {} bytes {frame:02x?}",frame.len());
            frames.push(serde_json::json!({"at_ms":started.elapsed().as_millis(),"len":frame.len(),
                "hex":frame.iter().map(|byte|format!("{byte:02x}")).collect::<String>()}));
            recorded+=1;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    drop(client);
    std::fs::create_dir_all(&evidence).unwrap();
    std::fs::write(evidence.join("pushed-frames.json"),serde_json::to_vec_pretty(&frames).unwrap()).unwrap();
    let removed=remove_own_device_rows(&auth,&target).unwrap();let left=remove_own_device_rows(&auth,&target).unwrap();
    println!("frames={} own device rows removed={removed} left={left}",frames.len());assert_eq!(left,0);
}

fn remove_own_device_rows(auth: &AccountAuth, target: &Target) -> Result<usize, String> {
    let form = auth.current_form()?;
    let rows = crate::tasks::connection_tests::device_api(target, &form.token, "GET",
        &format!("page=1&pageSize=100&q={}", form.username))?;
    let mut removed = 0;
    for row in rows["devices"].as_array().ok_or("device rows absent")? {
        if row["deviceId"] == form.device_id() && row["username"] == form.username {
            let connid = row["connid"].as_str().ok_or("device row has no connid")?;
            crate::tasks::connection_tests::device_api(target, &form.token, "DELETE", &format!("connid={connid}"))?;
            removed += 1;
        }
    }
    Ok(removed)
}

#[test]
#[ignore = "Requires explicit private NAS credentials from the environment; lists shares and removes only its own device rows"]
fn live_login_lists_shares_and_removes_its_own_device_rows() {
    let Some((auth, target)) = live_login() else { return; };
    let started = Instant::now();
    let mut login = auth.login().expect("login");
    let mut shares = login.shares().expect("shares");
    shares.sort();
    let listed = started.elapsed();
    // Read-only look at each share's top level, to choose where a fixture may go.
    let mut top = serde_json::Map::new();
    for share in &shares {
        top.insert(share.clone(), match login.list(share) {
            Ok(entries) => serde_json::json!({"entries": entries.len(), "sample": entries.iter().take(40)
                .map(|f| serde_json::json!({"name": f.name, "dir": f.is_dir, "size": f.size})).collect::<Vec<_>>()}),
            Err(error) => serde_json::json!({"error": error}),
        });
    }
    drop(login);
    let removed = remove_own_device_rows(&auth, &target).expect("remove own device rows");
    let left = remove_own_device_rows(&auth, &target).expect("recheck own device rows");
    let receipt = serde_json::json!({"login_and_shares_ms": listed.as_millis(), "shares": top,
        "own_device_rows_removed": removed, "own_device_rows_left": left});
    println!("login probe {receipt}");
    assert_eq!(left, 0, "this invocation's device rows remain on the NAS");
}
