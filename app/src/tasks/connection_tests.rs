use super::*;
use crate::sync::client::reconnect_tests::{serve_task_control, sync_watch_mode};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn recovery_classification_preserves_delete_confirmation_and_local_errors() {
    let report = Report { failed: 1, errors: vec!["io: Connection reset by peer (os error 104)".into()], ..Default::default() };
    assert!(round_transport_only(&Ok(report.clone())));
    let blocked = Report { blocked_remote_deletes: Some(crate::sync::runner::BlockedRemoteDeletes {
        count: 2, limit: 1, sample_paths: vec!["doc.txt".into()], plan_id: "confirm".into(),
    }), ..report.clone() };
    let stale = Report { stale_remote_delete_approval: true, ..report.clone() };
    let local = Report { failed: 2, errors: vec!["io: Connection reset by peer (os error 104)".into(), "Permission denied".into()], ..Default::default() };
    for mixed in [blocked, stale, local] {
        assert!(round_transport_failed(&Ok(mixed.clone())));
        assert!(!round_transport_only(&Ok(mixed.clone())));
        assert_eq!(round_status_with_power(&Ok(mixed), Status::Monitoring, true), Status::PartialSuccess);
    }
}

#[test]
fn single_task_registers_one_sync_client_with_or_without_on_demand() {
    for cloud in [false, true] { run_registration(cloud, Mode::TwoWay, false); }
}

#[test]
fn alignment_download_only_watch_declares_the_official_mode() {
    for cloud in [false, true] { assert_eq!(run_registration(cloud, Mode::DownloadOnly, false),[2]); }
}

#[test]
fn alignment_authenticated_alias_preserves_connection_and_pending_state() {
    run_registration(false, Mode::TwoWay, true);
}

#[test]
fn network_retry_reconnects_an_active_worker_and_clears_empty_round_failure() {
    use crate::sync::client::reconnect_tests::serve_shared_watches;
    const CHILD: &str = "FNSYNC_TEST_EMPTY_NETWORK_RECOVERY";
    if std::env::var_os(CHILD).is_none() {
        let config = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tasks::connection_tests::network_retry_reconnects_an_active_worker_and_clears_empty_round_failure", "--nocapture"])
            .env("XDG_CONFIG_HOME", config.path()).env(CHILD,"1").status().unwrap();
        assert!(status.success());
        return;
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = Target { host:"127.0.0.1".into(), port:listener.local_addr().unwrap().port(), https:false };
    let (watches, registered) = mpsc::channel();
    let (cut, disconnect) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let control_socket = listener.accept().unwrap().0;
        let interrupted = control_socket.try_clone().unwrap();
        let first_control = serve_task_control(control_socket);
        let first_events = serve_shared_watches(listener.accept().unwrap().0, watches.clone());
        disconnect.recv_timeout(Duration::from_secs(10)).unwrap();
        interrupted.shutdown(std::net::Shutdown::Both).unwrap();
        // The first recovery handshake still sees the broken network.
        drop(listener.accept().unwrap().0);
        let recovered_control = serve_task_control(listener.accept().unwrap().0);
        let recovered_events = serve_shared_watches(listener.accept().unwrap().0, watches);
        first_control.join().unwrap(); first_events.join().unwrap();
        recovered_control.join().unwrap(); recovered_events.join().unwrap();
    });
    let dir = tempfile::tempdir().unwrap();
    let auth = crate::sync::client::reconnect_tests::task_password_auth(target.clone());
    let task = Task { id:7,nas_id:1,name:"network empty recovery".into(),mode:Mode::DownloadOnly,
        nas_path:"/vol1/17/share".into(),pc_path:dir.path().join("local").to_string_lossy().into(),
        status:Status::Connecting,run_intent:None,open_cloud:false,preserve_remote_originals:false,
        conflict_preference:Default::default(),cache_limit_mib:0,is_init_sync:false,filter:Default::default(),remote:vec![],local:vec![] };
    let mut manager = Manager::default();
    manager.start(task,target,auth,dir.path().join("config")).unwrap();
    let wait = |manager:&mut Manager, expected:Status| {
        let end=Instant::now()+Duration::from_secs(6);
        loop {
            for event in manager.poll() {
                println!("network fixture event {:?}: {:?}", event.status, event.report.as_ref().err());
                assert!(!event.stopped,"worker exited: {:?}",event.report);
                if event.status==expected { return; }
            }
            assert!(Instant::now()<end,"did not recover to {expected:?}");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    registered.recv_timeout(Duration::from_secs(4)).unwrap();
    wait(&mut manager,Status::Monitoring);
    cut.send(()).unwrap();
    std::thread::sleep(Duration::from_millis(30));
    manager.send(7,Command::Recheck).unwrap();
    wait(&mut manager,Status::Failed);
    manager.send(7,Command::Recheck).unwrap();
    registered.recv_timeout(Duration::from_secs(10)).unwrap();
    wait(&mut manager,Status::Monitoring);
    assert!(manager.contains(7));
    drop(manager);
    server.join().unwrap();
}

#[test]
fn fix026_e06_worker_exit_classification_keeps_stop_and_pause_intents() {
    // H-18: the exit classifier, exercised on every branch.
    let failure: Result<(), String> = Err("连接失败: io: Connection reset".into());
    // A user stop during a failure with a clean unmount: an ordinary stop.
    assert_eq!(classify_worker_exit(failure.clone(), true, true, false), Ok(()));
    // The same stop with a failed cleanup stays a failure: the task and its
    // logs must survive for the user to inspect.
    let kept = classify_worker_exit(failure.clone(), true, false, false);
    assert!(kept.is_err(), "a failed cleanup must not be reported as a normal stop");
    // A failure that arrived while paused keeps the pause intent.
    let paused = classify_worker_exit(failure.clone(), false, true, true);
    assert!(paused.is_err());
    assert!(paused.unwrap_err().contains("暂停"), "the pause intent was not preserved");
    // An ordinary failure (no stop, no pause) is a failure.
    assert!(classify_worker_exit(failure, false, true, false).is_err());
    // A successful exit stays successful in every state.
    for (stopping, cleanup, paused) in [(true, true, false), (false, true, true), (false, true, false)] {
        assert_eq!(classify_worker_exit(Ok(()), stopping, cleanup, paused), Ok(()));
    }
}

#[test]
fn alignment_paused_worker_reconnects_before_scanning_after_a_wake() {
    use crate::sync::client::reconnect_tests::{serve_shared_watches, serve_task_control_counted};
    use std::sync::atomic::AtomicUsize;

    // The wake/route generation is process-wide. Keep this synthetic change
    // isolated from concurrently running tests and from saved account state.
    const CHILD: &str = "FNSYNC_TEST_PAUSED_WAKE";
    if std::env::var_os(CHILD).is_none() {
        let config = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tasks::connection_tests::alignment_paused_worker_reconnects_before_scanning_after_a_wake", "--nocapture"])
            .env("XDG_CONFIG_HOME", config.path()).env(CHILD, "1").status().unwrap();
        assert!(status.success());
        return;
    }
    // A generous deadline: the fixture talks over an in-process loopback
    // socket, and a shared test host under parallel load can delay accept and
    // the handshake well past a few seconds. The assertions themselves are
    // what this test is about, not the wall-clock budget.
    let wait_for = |manager: &mut Manager, expected: Status| {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            for event in manager.poll() {
                assert!(!event.stopped, "worker exited: {:?}", event.report.err());
                if event.status == expected { return event; }
                assert!(matches!(event.status, Status::Connecting | Status::Checking),
                    "expected {expected:?}, got {:?} ({:?})", event.status, event.report.err());
            }
            assert!(Instant::now() < deadline, "timed out waiting for {expected:?}");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
    let reads = Arc::new(AtomicUsize::new(0));
    let counted = reads.clone();
    let (watches, registered) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let control = serve_task_control_counted(listener.accept().unwrap().0, counted);
        let events = serve_shared_watches(listener.accept().unwrap().0, watches);
        // Old sockets still answer, but the network has not yet recovered.
        drop(listener);
        events.join().unwrap();
        control.join().unwrap();
    });
    let dir = tempfile::tempdir().unwrap();
    let auth = AccountAuth::new(target.clone(), &crate::session::ConnectForm {
        username: "fixture".into(), password: "fixture".into(), uid: "17".into(),
        server_machine_id: "nas".into(), auth_device_id: crate::sync::client::uuid().unwrap(), ..Default::default()
    });
    let task = Task {
        id: 7, nas_id: 1, name: "paused wake".into(), mode: Mode::DownloadOnly,
        nas_path: "/vol1/17/share".into(), pc_path: dir.path().join("local").to_string_lossy().into(),
        status: Status::Connecting, run_intent: None, open_cloud: false, preserve_remote_originals: false,
        conflict_preference: Default::default(), cache_limit_mib: 0, is_init_sync: false,
        filter: Default::default(), remote: vec![], local: vec![],
    };
    let mut manager = Manager::default();
    manager.start(task, target, auth, dir.path().join("config")).unwrap();
    registered.recv_timeout(Duration::from_secs(10)).unwrap();
    wait_for(&mut manager, Status::Monitoring);
    manager.send(7, Command::Pause).unwrap();
    wait_for(&mut manager, Status::Paused);
    let before = reads.load(Ordering::Relaxed);
    crate::netwatch::bump_for_test();
    std::thread::sleep(Duration::from_millis(550)); // wait through two idle polls
    assert_eq!(manager.activity(7).unwrap().phase, WorkerPhase::Paused);
    assert!(manager.poll().is_empty(), "wake resumed a user-paused task");
    manager.send(7, Command::Resume).unwrap();
    let error = wait_for(&mut manager, Status::Failed).report.err().unwrap();
    assert!(crate::netwatch::transient_transport_error(&error), "{error}");
    assert_eq!(reads.load(Ordering::Relaxed), before, "resumed task scanned the stale connection");
    drop(manager);
    server.join().unwrap();
}

#[test]
fn reconnect_failure_waits_for_the_next_poll_instead_of_repeating_every_idle_tick() {
    use crate::sync::client::reconnect_tests::{serve_shared_watches, serve_task_control_counted};
    use std::sync::atomic::AtomicUsize;
    const CHILD: &str = "FNSYNC_TEST_RECONNECT_POLL";
    if std::env::var_os(CHILD).is_none() {
        let config = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tasks::connection_tests::reconnect_failure_waits_for_the_next_poll_instead_of_repeating_every_idle_tick", "--nocapture"])
            .env("XDG_CONFIG_HOME", config.path()).env(CHILD, "1").status().unwrap();
        assert!(status.success());
        return;
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
    let reads = Arc::new(AtomicUsize::new(0));
    let counted = reads.clone();
    let (watches, registered) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let control = serve_task_control_counted(listener.accept().unwrap().0, counted);
        let events = serve_shared_watches(listener.accept().unwrap().0, watches);
        drop(listener);
        events.join().unwrap();
        control.join().unwrap();
    });
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config");
    let auth = AccountAuth::new(target.clone(), &crate::session::ConnectForm {
        username: "fixture".into(), password: "fixture".into(), uid: "17".into(),
        server_machine_id: "nas".into(), auth_device_id: crate::sync::client::uuid().unwrap(), ..Default::default()
    });
    let task = Task { id: 7, nas_id: 1, name: "reconnect cadence".into(), mode: Mode::DownloadOnly,
        nas_path: "/vol1/17/share".into(), pc_path: dir.path().join("local").to_string_lossy().into(),
        status: Status::Connecting, run_intent: None, open_cloud: false, preserve_remote_originals: false,
        conflict_preference: Default::default(), cache_limit_mib: 0, is_init_sync: false,
        filter: Default::default(), remote: vec![], local: vec![] };
    let mut manager = Manager::default();
    manager.start(task, target, auth, config.clone()).unwrap();
    registered.recv_timeout(Duration::from_secs(10)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let events = manager.poll();
        assert!(events.iter().all(|event| !event.stopped && event.report.is_ok()));
        if events.iter().any(|event| event.status == Status::Monitoring) { break; }
        assert!(Instant::now() < deadline, "initial task did not settle");
        std::thread::sleep(Duration::from_millis(5));
    }
    let before_reads = reads.load(Ordering::Relaxed);
    let connection = config.join("tasks/task-7/connection.json");
    let ids = std::fs::read(&connection).unwrap();
    let next_error = |manager: &mut Manager, timeout: Duration| {
        let deadline = Instant::now() + timeout;
        loop {
            for event in manager.poll() {
                assert!(!event.stopped, "reconnect failure stopped the worker");
                if let Err(error) = event.report {
                    assert!(crate::netwatch::transient_transport_error(&error), "{error}");
                    return Instant::now();
                }
            }
            assert!(Instant::now() < deadline, "reconnect error did not arrive");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    crate::netwatch::bump_for_test();
    let first = next_error(&mut manager, Duration::from_secs(3));
    // Use the real 30-second ordinary poll, with no synthetic clock or test
    // interval. Once that poll expires, a failed connection must start a new
    // wait rather than remaining due on every 250-ms queue timeout.
    let second = next_error(&mut manager, Duration::from_secs(35));
    assert!(second.duration_since(first) >= Duration::from_secs(25));
    let quiet_until = Instant::now() + Duration::from_millis(900);
    while Instant::now() < quiet_until {
        for event in manager.poll() {
            assert!(!event.stopped);
            assert!(event.report.is_ok(), "failed reconnect repeated after {:?}: {:?}", second.elapsed(), event.report.err());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    // New network evidence must bypass the ordinary idle wait.
    crate::netwatch::bump_for_test();
    next_error(&mut manager, Duration::from_secs(3));
    assert_eq!(reads.load(Ordering::Relaxed), before_reads, "failed reconnect scanned the retired adapter");
    assert_eq!(std::fs::read(connection).unwrap(), ids, "failure replaced the saved task connection");
    drop(manager);
    server.join().unwrap();
}

#[test]
fn permanent_local_failure_keeps_the_shared_account_connection() {
    use crate::sync::client::reconnect_tests::{serve_shared_watches, serve_task_control_counted};
    use std::sync::atomic::AtomicUsize;

    const CHILD: &str = "FNSYNC_TEST_LOCAL_FAILURE_SHARED_CONNECTION";
    if std::env::var_os(CHILD).is_none() {
        let config = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tasks::connection_tests::permanent_local_failure_keeps_the_shared_account_connection", "--nocapture"])
            .env("XDG_CONFIG_HOME", config.path()).env(CHILD, "1").status().unwrap();
        assert!(status.success());
        return;
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
    let controls = Arc::new(AtomicUsize::new(0));
    let connections = Arc::new(AtomicUsize::new(0));
    let reads = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let (watches, registered) = mpsc::channel();
    let (server_controls, server_connections, server_reads, server_stop) =
        (controls.clone(), connections.clone(), reads.clone(), stop.clone());
    let server = std::thread::spawn(move || {
        let mut workers = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(15);
        while !server_stop.load(Ordering::Acquire) && Instant::now() < deadline {
            let Ok((socket, _)) = listener.accept() else {
                std::thread::sleep(Duration::from_millis(5));
                continue;
            };
            socket.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let mut head = [0; 4096];
            let length = socket.peek(&mut head).unwrap();
            let request = String::from_utf8_lossy(&head[..length]);
            if request.starts_with("GET /websocket?type=main ") {
                let previous = server_controls.fetch_add(1, Ordering::Relaxed);
                if previous == 0 {
                    workers.push(serve_task_control_counted(socket, server_reads.clone()));
                } else {
                    // A local root failure must not create another control login.
                    // Count and close unexpected attempts without assuming which
                    // authentication prelude the replacement would have used.
                    let _ = socket.shutdown(std::net::Shutdown::Both);
                }
            } else if request.starts_with("GET /sync/event/register ") {
                server_connections.fetch_add(1, Ordering::Relaxed);
                workers.push(serve_shared_watches(socket, watches.clone()));
            } else {
                panic!("unexpected shared-connection fixture request: {request}");
            }
        }
        for worker in workers { worker.join().unwrap(); }
    });
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config");
    let auth = AccountAuth::new(target.clone(), &crate::session::ConnectForm {
        username: "fixture".into(), password: "fixture".into(), uid: "17".into(),
        server_machine_id: "nas".into(), auth_device_id: crate::sync::client::uuid().unwrap(), ..Default::default()
    });
    let mut manager = Manager::default();
    for (id, name) in [(7, "one"), (8, "two")] {
        let task = Task { id, nas_id: 1, name: name.into(), mode: Mode::DownloadOnly,
            nas_path: format!("/vol1/17/{name}"), pc_path: dir.path().join(name).to_string_lossy().into(),
            status: Status::Connecting, run_intent: None, open_cloud: false, preserve_remote_originals: false,
            conflict_preference: Default::default(), cache_limit_mib: 0, is_init_sync: false,
            filter: Default::default(), remote: vec![], local: vec![] };
        manager.start(task, target.clone(), auth.clone(), config.clone()).unwrap();
    }
    let initial_watches = [registered.recv_timeout(Duration::from_secs(10)).unwrap(),
        registered.recv_timeout(Duration::from_secs(10)).unwrap()];
    assert_ne!(initial_watches[0].1, initial_watches[1].1);
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut settled = std::collections::BTreeSet::new();
    while settled.len() != 2 {
        for event in manager.poll() {
            assert!(!event.stopped, "initial worker exited: {:?}", event.report.err());
            assert!(event.report.is_ok(), "initial task failed: {:?}", event.report.err());
            if event.status == Status::Monitoring { settled.insert(event.id); }
        }
        assert!(Instant::now() < deadline, "both shared tasks did not settle");
        std::thread::sleep(Duration::from_millis(5));
    }
    let wait_round = |manager: &mut Manager, id| {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            for event in manager.poll() {
                assert!(!event.stopped, "shared worker exited: {:?}", event.report.err());
                if event.id == id && !matches!(event.status, Status::Connecting | Status::Checking) {
                    return event;
                }
            }
            assert!(Instant::now() < deadline, "task {id} did not complete its requested round");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    let paths = [config.join("tasks/task-7/connection.json"), config.join("tasks/task-8/connection.json")];
    let identities = paths.each_ref().map(|path| std::fs::read(path).unwrap());
    // Retain the old directory so its inode cannot be reused by the replacement.
    std::fs::rename(dir.path().join("one"), dir.path().join("original-one")).unwrap();
    std::fs::create_dir(dir.path().join("one")).unwrap();
    let mut local_errors = Vec::new();
    for _ in 0..2 {
        manager.send(7, Command::Recheck).unwrap();
        local_errors.push(wait_round(&mut manager, 7).report.err());
    }
    let before_reads = reads.load(Ordering::Relaxed);
    manager.send(8, Command::Recheck).unwrap();
    let healthy = wait_round(&mut manager, 8);
    // Restore the original root identity and retry a round with no file changes.
    // A healthy shared connection must not be rebuilt just to clear Failed.
    std::fs::remove_dir(dir.path().join("one")).unwrap();
    std::fs::rename(dir.path().join("original-one"), dir.path().join("one")).unwrap();
    manager.send(7, Command::Recheck).unwrap();
    let recovered = wait_round(&mut manager, 7);
    let observed = (controls.load(Ordering::Relaxed), connections.load(Ordering::Relaxed),
        reads.load(Ordering::Relaxed), registered.try_iter().collect::<Vec<_>>());
    let saved = paths.each_ref().map(|path| std::fs::read(path).unwrap());
    manager.request_stop_all();
    drop(manager);
    drop(auth);
    stop.store(true, Ordering::Release);
    server.join().unwrap();
    assert_eq!(observed.0, 1, "local root replacement forced another account login");
    assert!(local_errors.iter().all(|error| error.as_ref().is_some_and(|error|
        error.contains("本地同步根目录已被移动或替换"))), "local failure was lost: {local_errors:?}");
    assert!(healthy.report.is_ok(), "healthy sibling failed: {:?}", healthy.report.err());
    assert!(recovered.report.is_ok(), "restored task failed: {:?}", recovered.report.err());
    assert_eq!(recovered.status, Status::Monitoring, "clean retry retained the old failure");
    assert_eq!(observed.1, 1, "local root replacement retired the shared event connection");
    assert!(observed.2 > before_reads, "healthy sibling did not perform a directory read");
    assert!(observed.3.is_empty(), "local failure installed replacement watches: {:?}", observed.3);
    assert_eq!(saved, identities, "local failure changed the durable connection identities");
}

fn run_registration(cloud: bool, mode: Mode, alias: bool) -> Vec<u64> {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let target = Target { host:"127.0.0.1".into(), port:listener.local_addr().unwrap().port(), https:false };
        let stop = Arc::new(AtomicBool::new(false)); let server_stop = stop.clone();
        let (tx, rx) = mpsc::channel();
        let server = std::thread::spawn(move || {
            let mut controls = Vec::new(); let mut sockets = Vec::new(); let mut registrations = 0; let mut watch_modes = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(6);
            let mut observe_until = deadline;
            while Instant::now() < observe_until && !server_stop.load(Ordering::Acquire) {
                let Ok((mut socket, _)) = listener.accept() else {
                    std::thread::sleep(Duration::from_millis(5)); continue;
                };
                socket.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                let mut head = [0u8;4096]; let length = socket.peek(&mut head).unwrap();
                let request = String::from_utf8_lossy(&head[..length]);
                if request.starts_with("GET /websocket?type=main ") {
                    controls.push(serve_task_control(socket));
                } else if request.starts_with("GET /sync/event/register ") {
                    watch_modes.push(sync_watch_mode(&mut socket)); registrations += 1; sockets.push(socket);
                    if registrations == 1 { observe_until = Instant::now() + Duration::from_secs(1); }
                } else {
                    // Hold metadata until cancellation. Startup may first use
                    // directory RPCs, so observe event registrations directly.
                    sockets.push(socket);
                }
            }
            tx.send((registrations, watch_modes)).unwrap();
            while !server_stop.load(Ordering::Acquire) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
            drop(sockets);
            for control in controls { control.join().unwrap(); }
        });
        let dir = tempfile::tempdir().unwrap(); let config = dir.path().join("config");
        let task = Task { id:7, nas_id:1, name:"connection count".into(), mode,
            nas_path:"/vol1/17/share".into(), pc_path:dir.path().join("mount").to_string_lossy().into(),
            status:Status::Connecting, run_intent:None, open_cloud:cloud, preserve_remote_originals:false,
            conflict_preference:Default::default(), cache_limit_mib:0, is_init_sync:false,
            filter:Default::default(), remote:vec![], local:vec![] };
        if alias {
            let state = config.join("tasks/task-7"); std::fs::create_dir_all(&state).unwrap();
            let binding = serde_json::to_string(&(17, "old.invalid", 5667, true, &task.nas_path, PathBuf::from(&task.pc_path), 7)).unwrap();
            let identity = "https://old.invalid:5667//vol1/17/share";
            std::fs::write(state.join("binding.json"), serde_json::json!({"schema":1,"nas_id":"nas","uid":17,
                "nas_root":task.nas_path,"local_root":task.pc_path,"task_id":7,"identity":identity,"connection_binding":binding}).to_string()).unwrap();
            std::fs::write(state.join("connection.json"),serde_json::json!({"fingerprint":crate::sync::remote::digest(binding.as_bytes()),"connid":11,"ops":12}).to_string()).unwrap();
            std::fs::write(state.join("untouched-journal"),b"pending upload and rename").unwrap();
        }
        let form = crate::session::ConnectForm { username:"fixture".into(), password:"fixture".into(),
            uid:"17".into(), server_machine_id:"nas".into(), auth_device_id:crate::sync::client::uuid().unwrap(), ..Default::default() };
        let auth = AccountAuth::new(target.clone(), &form);
        let mut manager = Manager::default(); manager.start(task, target, auth, config.clone()).unwrap();
        let registrations = rx.recv_timeout(Duration::from_secs(10));
        manager.request_stop_all(); stop.store(true, Ordering::Release); server.join().unwrap();
        let deadline = Instant::now() + Duration::from_secs(4);
        while manager.active() && Instant::now() < deadline { manager.poll(); std::thread::sleep(Duration::from_millis(5)); }
        assert!(!manager.active(), "fixture worker did not stop");
        let (registrations, modes) = registrations.unwrap();
        assert_eq!(registrations, 1, "on_demand={cloud} created an auxiliary sync client");
        assert!(!config.join("tasks/task-7/download-connection.json").exists());
        if alias {
            let ids:serde_json::Value=serde_json::from_slice(&std::fs::read(config.join("tasks/task-7/connection.json")).unwrap()).unwrap();
            assert_eq!(ids["connid"],11,"authenticated alias lost the existing connection identity");
            assert_eq!(ids["ops"],12);
            assert_eq!(std::fs::read(config.join("tasks/task-7/untouched-journal")).unwrap(),b"pending upload and rename");
        }
        modes
}

#[test]
#[ignore = "Requires an explicit NAS test account; creates and removes only its own client record"]
fn live_on_demand_task_has_one_client_record_on_nas() {
    let host = std::env::var("FNSYNC_SINGLE_CLIENT_HOST").expect("live test needs NAS host");
    let credentials = std::env::var("FNSYNC_SINGLE_CLIENT_CREDENTIALS").expect("live test needs private credential file");
    let evidence = std::env::var("FNSYNC_SINGLE_CLIENT_EVIDENCE").expect("live test needs evidence path");
    let (user,password) = crate::proto::fnos_session::load_credentials(std::path::Path::new(&credentials)).unwrap();
    let did = crate::sync::client::uuid().unwrap().replace('-', "");
    std::fs::write(&evidence,serde_json::json!({"device_id":did,"test_user":user,"own_test_records_removed":false}).to_string()).unwrap();
    let target = Target { host,port:5667,https:true };
    let form = crate::session::ConnectForm { username:user.clone(),password,auth_device_id:did.clone(),..Default::default() };
    let auth = AccountAuth::new(target.clone(), &form);
    let dir = tempfile::tempdir().unwrap(); let config=dir.path().join("config");
    let task = Task { id:70001,nas_id:1,name:"single-client NAS verification".into(),mode:Mode::DownloadOnly,
        nas_path:"/vol3/1001/测试同步".into(),pc_path:dir.path().join("mount").to_string_lossy().into(),
        status:Status::Connecting,run_intent:None,open_cloud:true,preserve_remote_originals:true,
        conflict_preference:Default::default(),cache_limit_mib:0,is_init_sync:false,
        filter:Default::default(),remote:vec![],local:vec![] };
    let mut manager=Manager::default(); manager.start(task,target.clone(),auth.clone(),config.clone()).unwrap();
    let deadline=Instant::now()+Duration::from_secs(25);
    let mut monitoring=false; let mut error=None;
    while Instant::now()<deadline {
        for event in manager.poll() {
            if event.status==Status::Monitoring { monitoring=true; }
            if let Err(message)=event.report { error=Some(message); }
        }
        if monitoring || error.is_some() { break; }
        std::thread::sleep(Duration::from_millis(20));
    }
    let saved=auth.current_form().unwrap();
    let query=format!("page=1&pageSize=100&q={user}");
    let data=device_api(&target,&saved.token,"GET",&query).unwrap();
    let rows:Vec<_>=data["devices"].as_array().unwrap().iter()
        .filter(|row|row["deviceId"]==did && row["username"]==user).cloned().collect();
    manager.request_stop_all(); let deadline=Instant::now()+Duration::from_secs(8);
    while manager.active() && Instant::now()<deadline {manager.poll();std::thread::sleep(Duration::from_millis(20));}
    assert!(!manager.active(),"live test task cleanup did not finish");
    // Delete only this test's fresh UUID records after its task is stopped.
    // Never kick the account or remove an existing client/device record.
    for row in &rows {
        let connid=row["connid"].as_str().unwrap();
        device_api(&target,&saved.token,"DELETE",&format!("connid={connid}")).unwrap();
    }
    let after=device_api(&target,&saved.token,"GET",&query).unwrap();
    assert!(!after["devices"].as_array().unwrap().iter().any(|row|row["deviceId"]==did));
    let fuse_unavailable=error.as_ref().is_some_and(|message|message.starts_with("FUSE 挂载失败") && message.contains("Operation not permitted"));
    let record=serde_json::json!({"uid":saved.uid,"device_id":did,"monitoring":monitoring,"fuse_unavailable":fuse_unavailable,
        "matching_client_count":rows.len(),"rows":rows,"own_test_records_removed":true,
        "no_auxiliary_identity":!config.join("tasks/task-70001/download-connection.json").exists()});
    std::fs::write(&evidence,serde_json::to_vec_pretty(&record).unwrap()).unwrap();
    assert!(monitoring || fuse_unavailable,"live task failed before the FUSE mount boundary: {error:?}");
    assert_eq!(record["matching_client_count"],1);
    if monitoring { assert_eq!(record["rows"][0]["status"],1); }
    let ids:serde_json::Value=serde_json::from_slice(&std::fs::read(config.join("tasks/task-70001/connection.json")).unwrap()).unwrap();
    assert_eq!(u64::from_str_radix(record["rows"][0]["connid"].as_str().unwrap().trim_start_matches("0x"),16).unwrap(),ids["connid"].as_u64().unwrap());
    println!("NAS single-client registration verified: one row, primary connid matched, own test row removed; monitoring={monitoring}, FUSE unavailable={fuse_unavailable}");
}

use crate::proto::{authx, http};
pub(crate) fn device_api(target: &Target, token: &str, method: &str, query: &str) -> Result<serde_json::Value, String> {
        let path = "/app/trim-sync_server/api/v1/clients";
        let input = if method == "GET" { authx::SignInput::get(path, query) } else { authx::SignInput::post(path, "") };
        let sign = authx::signed_with(&input, "NDzZTVxnRKP8Z0jXg1VAMonaG8akvh", "D2107885-19D0-6894-B99F-B86E15E8CEDD");
        let encoded = query.split('&').map(|pair| {
            let (key,value) = pair.split_once('=').unwrap();
            format!("{key}={}",percent_encoding::utf8_percent_encode(value,percent_encoding::NON_ALPHANUMERIC))
        }).collect::<Vec<_>>().join("&");
        let response = http::request_with_limit(method, &format!("{}{path}?{encoded}",target.http_base()),
            &[("authx".into(),sign),("Cookie".into(),format!("fnos-token={token}"))],None,
            Duration::from_secs(8),1_000_000,false).map_err(|e|e.to_string())?;
        if response.status != 200 { return Err(format!("device API HTTP {}",response.status)); }
        let value: serde_json::Value = serde_json::from_slice(&response.body).map_err(|_|"device API JSON invalid")?;
        if value["code"] != 0 { return Err("device API rejected the test account".into()); }
        Ok(value["data"].clone())
    }


#[test]
#[ignore="Requires an explicit isolated NAS test DID; removes only its own client rows"]
fn live_cleanup_own_alignment_client_records() {
    let did=std::env::var("FNSYNC_ALIGNMENT_OWN_DID").unwrap();
    assert!(did.len()==32 && did.bytes().all(|byte|byte.is_ascii_hexdigit()));
    let (_,_,accounts)=crate::session::load_saved(); let account=accounts.first().unwrap();
    assert_eq!(account.form.auth_device_id,did);
    let auth=AccountAuth::for_account(account); let login=auth.login().unwrap();
    let form=auth.current_form().unwrap(); let query=format!("page=1&pageSize=100&q={}",form.username);
    let data=device_api(&account.target,&form.token,"GET",&query).unwrap();
    let rows:Vec<_>=data["devices"].as_array().unwrap().iter().filter(|row|row["deviceId"]==did && row["username"]==form.username).cloned().collect();
    for row in &rows {device_api(&account.target,&form.token,"DELETE",&format!("connid={}",row["connid"].as_str().unwrap())).unwrap();}
    let after=device_api(&account.target,&form.token,"GET",&query).unwrap();
    assert!(!after["devices"].as_array().unwrap().iter().any(|row|row["deviceId"]==did));
    let evidence=std::env::var("FNSYNC_ALIGNMENT_CLEANUP_EVIDENCE").unwrap();
    std::fs::write(evidence,serde_json::to_vec_pretty(&serde_json::json!({"device_id":did,"removed_count":rows.len(),"own_test_records_removed":true})).unwrap()).unwrap();
    drop(login);
}

#[test]
fn alignment_manager_two_tasks_share_one_account_socket() {
    use crate::sync::client::reconnect_tests::serve_shared_watches;
    let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();
    let target=Target {host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
    let stop=Arc::new(AtomicBool::new(false));let server_stop=stop.clone();let (watch_tx,watch_rx)=mpsc::channel();
    let server=std::thread::spawn(move || {let mut controls=Vec::new();let mut events=Vec::new();let mut requests=Vec::new();let mut registrations=0;
        while !server_stop.load(Ordering::Acquire){let Ok((socket,_))=listener.accept()else{std::thread::sleep(Duration::from_millis(5));continue;};
            socket.set_read_timeout(Some(Duration::from_secs(2))).unwrap();let mut bytes=[0;4096];let n=socket.peek(&mut bytes).unwrap();let head=String::from_utf8_lossy(&bytes[..n]);
            if head.starts_with("GET /websocket?type=main "){controls.push(serve_task_control(socket));}
            else if head.starts_with("GET /sync/event/register "){registrations+=1;events.push(serve_shared_watches(socket,watch_tx.clone()));}else{requests.push(socket);}
        }
        drop(requests);for event in events{event.join().unwrap();}for control in controls{control.join().unwrap();}registrations
    });
    let dir=tempfile::tempdir().unwrap();let config=dir.path().join("config");
    let form=crate::session::ConnectForm {username:"fixture".into(),password:"fixture".into(),uid:"17".into(),server_machine_id:"nas".into(),auth_device_id:crate::sync::client::uuid().unwrap(),..Default::default()};
    let auth=AccountAuth::new(target.clone(),&form);let mut manager=Manager::default();
    for id in [71,72]{let task=Task {id,nas_id:1,name:"shared manager registration".into(),mode:Mode::DownloadOnly,nas_path:format!("/vol1/17/root-{id}"),pc_path:dir.path().join(format!("mount-{id}")).to_string_lossy().into(),status:Status::Connecting,run_intent:None,open_cloud:false,preserve_remote_originals:true,conflict_preference:Default::default(),cache_limit_mib:0,is_init_sync:false,filter:Default::default(),remote:vec![],local:vec![]};manager.start(task,target.clone(),auth.clone(),config.clone()).unwrap();}
    let watches=(|| {let first=watch_rx.recv_timeout(Duration::from_secs(6)).ok()?;let second=watch_rx.recv_timeout(Duration::from_secs(6)).ok()?;Some([first,second])})();
    // The fixture reports a watch before sending its ACK. Stopping here can
    // cancel the second worker before it persists the shared connection ID.
    let deadline = Instant::now() + Duration::from_secs(6);
    let mut checking = std::collections::BTreeSet::new();
    while checking.len() < 2 && Instant::now() < deadline {
        for event in manager.poll() {
            if event.status == Status::Checking { checking.insert(event.id); }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    manager.request_stop_all();stop.store(true,Ordering::Release);let deadline=Instant::now()+Duration::from_secs(5);while manager.active()&&Instant::now()<deadline{manager.poll();std::thread::sleep(Duration::from_millis(10));}
    drop(auth);let registrations=server.join().unwrap();assert!(!manager.active());assert_eq!(registrations,1);let watches=watches.expect("both task watches registered");assert_ne!(watches[0].1,watches[1].1);assert_eq!((watches[0].2,watches[1].2),(2,2));
    assert_eq!(checking, [71, 72].into_iter().collect());
    let ids:Vec<serde_json::Value>=[71,72].map(|id|serde_json::from_slice(&std::fs::read(config.join(format!("tasks/task-{id}/connection.json"))).unwrap()).unwrap()).into();
    assert_eq!(ids[0]["connid"],ids[1]["connid"]);
}

#[test]
fn deferred_periodic_walk_runs_in_the_pass_after_the_first_round() {
    use crate::sync::client::reconnect_tests::{ScriptedNas, ScriptedPage, serve_scripted_nas};

    // The worker shares process-wide state (network generation, saved accounts).
    const CHILD: &str = "FNSYNC_TEST_DEFERRED_WALK";
    if std::env::var_os(CHILD).is_none() {
        let config = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tasks::connection_tests::deferred_periodic_walk_runs_in_the_pass_after_the_first_round", "--nocapture"])
            .env("XDG_CONFIG_HOME", config.path()).env(CHILD, "1").status().unwrap();
        assert!(status.success());
        return;
    }
    let file = |name: &str| serde_json::json!({"name": name, "size": 1, "dir": 0, "mtim": 1, "btim": 1});
    // Cross a bounded page checkpoint during startup. The worker must resume
    // before the normal poll interval without reporting a failed round.
    let pages = (1..=17).map(|head| ScriptedPage {
        more: head < 17, ..ScriptedPage::quiet(head)
    }).collect();
    let nas = ScriptedNas::delayed(pages, vec![], Duration::from_millis(40));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
    let listing = [(String::new(), serde_json::Value::Array(vec![file("kept"), file("other")]))].into_iter().collect();
    let server = serve_scripted_nas(listener, "/vol1/17/share".to_owned(), listing, nas.clone());
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config");
    // A restart keeps the device identity, and with it the local journal.
    let device = crate::sync::client::uuid().unwrap();
    let form = || crate::session::ConnectForm {
        username: "fixture".into(), password: "fixture".into(), uid: "17".into(),
        server_machine_id: "nas".into(), auth_device_id: device.clone(), ..Default::default()
    };
    let task = || Task { id: 7, nas_id: 1, name: "deferred walk".into(), mode: Mode::UploadOnly,
        nas_path: "/vol1/17/share".into(), pc_path: dir.path().join("local").to_string_lossy().into(),
        status: Status::Connecting, run_intent: None, open_cloud: false, preserve_remote_originals: false,
        conflict_preference: Default::default(), cache_limit_mib: 0, is_init_sync: false, filter: Default::default(),
        remote: vec![], local: vec![] };
    let mut manager = Manager::default();
    manager.start(task(), target.clone(), AccountAuth::new(target.clone(), &form()), config.clone()).unwrap();
    let settled = |manager: &mut Manager, what: &str| {
        let end = Instant::now() + Duration::from_secs(8);
        loop {
            for event in manager.poll() {
                assert!(!event.stopped, "worker exited: {:?}", event.report);
                assert!(event.report.is_ok(), "{what}: {:?}", event.report);
                if event.status == Status::Monitoring { return; }
                assert!(matches!(event.status, Status::Connecting | Status::Checking),
                    "{what}: {:?} ({:?})", event.status, event.report.err());
            }
            assert!(Instant::now() < end, "{what} did not settle");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    // The first round builds the snapshot from a full page. Later pulls of an
    // idle task are ordinary pages at the same cursor.
    settled(&mut manager, "initial round");
    let initial_pulls = nas.pulls();
    let initial_notes = nas.notes();
    assert_eq!(initial_pulls[0], ("0".to_owned(), "1".to_owned()));
    assert!(initial_pulls[1..16].iter().all(|(_, full)| full == "0"), "{:?}", initial_pulls);
    assert_eq!(initial_pulls[16], ("16".to_owned(), "1".to_owned()));
    assert!(initial_notes.start_floors[..1].iter().all(|floor| floor == "0"));
    assert!(initial_notes.start_floors[1..16].iter().all(String::is_empty));
    assert_eq!(initial_notes.start_floors[16], "0");
    assert!(initial_notes.start_floors[17..].iter().all(String::is_empty));
    assert!(initial_pulls[17..].iter().all(|(_, full)| full == "0"), "{:?}", initial_pulls);
    let header = |feed: &std::path::Path| {
        let connection = rusqlite::Connection::open(feed).unwrap();
        let bytes: Vec<u8> = connection.query_row("SELECT header FROM checkpoint WHERE id=1", [], |row| row.get(0)).unwrap();
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()
    };
    let full_pulls = |pulls: &[(String, String)]| pulls.iter().filter(|(_, full)| full == "1").count();

    // Thirty idle minutes later the persisted snapshot is past its interval.
    let feed = config.join("tasks/task-7/remote-feed.sqlite3");
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let expired = now - 30 * 60 - 1;
    let mut aged = header(&feed);
    aged["full_at"] = expired.into();
    let connection = rusqlite::Connection::open(&feed).unwrap();
    connection.execute("UPDATE checkpoint SET header=?1 WHERE id=1", [aged.to_string().into_bytes()]).unwrap();
    drop(connection);
    // A finished walk leaves its anchor on disk until the stamps are next
    // written, dated from that walk. Thirty minutes later it is older than the
    // interval; here no real time passed, so drop it as a restart would find.
    let stamps = config.join("tasks/task-7/remote-stamps.json");
    let mut written: serde_json::Value = serde_json::from_slice(&std::fs::read(&stamps).unwrap()).unwrap();
    assert!(written.as_object_mut().unwrap().remove("startup_anchor").is_some());
    std::fs::write(&stamps, written.to_string()).unwrap();

    // The application restarts, and its new worker finds the expired snapshot.
    manager.send(7, Command::Stop).unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    while manager.contains(7) {
        assert!(manager.poll().iter().all(|event| event.stopped), "the task reported after its stop");
        assert!(Instant::now() < end, "the task did not stop");
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(manager);
    let pulls = nas.pulls().len();
    let mut manager = Manager::default();
    manager.start(task(), target.clone(), AccountAuth::new(target, &form()), config.clone()).unwrap();
    settled(&mut manager, "first round after the restart");
    // The first round was served by ordinary pages only. No walk was asked
    // for, and the snapshot on disk is still the expired one.
    let timing = manager.poll_logs().into_iter().filter(|entry| entry.action == "startup-timing").last().unwrap();
    let detail: serde_json::Value = serde_json::from_str(&timing.detail).unwrap();
    let seen = format!("pulls={:?} detail={detail}", &nas.pulls()[pulls..]);
    assert!(!nas.pulls()[pulls..].is_empty(), "the first round pulled nothing");
    assert_eq!(full_pulls(&nas.pulls()[pulls..]), 0, "{seen}");
    assert_eq!(header(&feed)["full_at"].as_u64(), Some(expired), "{seen}");
    assert_eq!((detail["remote"]["reason"].as_str(), detail["round_completed"].as_bool()), (Some("periodic_deferred"), Some(true)));

    // The task runs the deferred walk itself, right after that round: one full
    // page, then the pages after the walk, and a fresh interval on disk.
    settled(&mut manager, "deferred walk");
    let after = &nas.pulls()[pulls..];
    assert_eq!(full_pulls(after), 1, "{after:?}");
    assert_eq!(after.last().unwrap().1, "0", "{after:?}");
    assert!(header(&feed)["full_at"].as_u64().unwrap() >= now, "the walk left the snapshot expired");

    // Nothing else is owed: an idle task starts no further walk.
    std::thread::sleep(Duration::from_millis(700));
    assert_eq!(full_pulls(&nas.pulls()[pulls..]), 1, "{:?}", nas.pulls());
    drop(manager);
    nas.stop();
    server.join().unwrap();
}

/// The first screen of a run. The snapshot the previous run verified is
/// published with the verifying status before the round that verifies it, and
/// only while the task still has the configuration it was verified under.
#[test]
fn startup_publishes_the_persisted_snapshot_while_the_first_round_verifies_it() {
    use crate::sync::client::reconnect_tests::{ScriptedNas, ScriptedPage, serve_scripted_nas};

    const CHILD: &str = "FNSYNC_TEST_FIRST_SCREEN_TASK";
    if std::env::var_os(CHILD).is_none() {
        let config = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tasks::connection_tests::startup_publishes_the_persisted_snapshot_while_the_first_round_verifies_it", "--nocapture"])
            .env("XDG_CONFIG_HOME", config.path()).env(CHILD, "1").status().unwrap();
        assert!(status.success());
        return;
    }
    let file = |name: &str| serde_json::json!({"name": name, "size": 1, "dir": 0, "mtim": 1, "btim": 1});
    // Every page waits, so the publication is observable before the round.
    let nas = ScriptedNas::delayed(vec![ScriptedPage::quiet(5)], vec![], Duration::from_millis(150));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
    let listing = [(String::new(), serde_json::Value::Array(vec![file("kept"), file("other")]))].into_iter().collect();
    let server = serve_scripted_nas(listener, "/vol1/17/share".to_owned(), listing, nas.clone());
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config");
    // Restarts keep the device identity, and with it the local journal.
    let device = crate::sync::client::uuid().unwrap();
    let form = || crate::session::ConnectForm {
        username: "fixture".into(), password: "fixture".into(), uid: "17".into(),
        server_machine_id: "nas".into(), auth_device_id: device.clone(), ..Default::default()
    };
    let task = |filter: crate::model::Filter| Task { id: 7, nas_id: 1, name: "first screen".into(), mode: Mode::UploadOnly,
        nas_path: "/vol1/17/share".into(), pc_path: dir.path().join("local").to_string_lossy().into(),
        status: Status::Connecting, run_intent: None, open_cloud: false, preserve_remote_originals: false,
        conflict_preference: Default::default(), cache_limit_mib: 0, is_init_sync: true, filter,
        remote: vec![("stale".into(), 99)], local: vec![] };
    let launch = |manager: &mut Manager, filter: crate::model::Filter| {
        manager.start(task(filter), target.clone(), AccountAuth::new(target.clone(), &form()), config.clone()).unwrap();
    };
    let stop = |manager: &mut Manager| {
        manager.send(7, Command::Stop).unwrap();
        let end = Instant::now() + Duration::from_secs(5);
        while manager.contains(7) {
            assert!(manager.poll().iter().all(|event| event.stopped), "the task reported after its stop");
            assert!(Instant::now() < end, "the task did not stop");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    // Every startup event before the round settles, with the snapshot it published.
    let startup = |manager: &mut Manager, what: &str| -> (Vec<(Status, Option<Vec<(String, u64)>>)>, Report) {
        let end = Instant::now() + Duration::from_secs(8);
        let mut seen = Vec::new();
        loop {
            for event in manager.poll() {
                assert!(!event.stopped, "worker exited: {:?}", event.report);
                match event.report {
                    Ok(report) if event.status == Status::Monitoring => return (seen, report),
                    Ok(report) => {
                        assert!(matches!(event.status, Status::Connecting | Status::Checking), "{what}: {:?}", event.status);
                        seen.push((event.status, report.persisted_snapshot));
                    }
                    Err(error) => panic!("{what}: {error}"),
                }
            }
            assert!(Instant::now() < end, "{what} did not settle");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    let files = || vec![("kept".to_owned(), 1), ("other".to_owned(), 1)];

    // A first run has no snapshot to show.
    let mut manager = Manager::default();
    launch(&mut manager, crate::model::Filter::default());
    let (seen, round) = startup(&mut manager, "first run");
    assert_eq!(seen, [(Status::Connecting, None), (Status::Checking, None)]);
    assert_eq!(round.remote, files());
    stop(&mut manager);
    drop(manager);

    // The application restarts. The snapshot is published before the round,
    // which verifies it with ordinary pages instead of rebuilding.
    let pulls = nas.pulls().len();
    let mut manager = Manager::default();
    launch(&mut manager, crate::model::Filter::default());
    let (seen, round) = startup(&mut manager, "restart");
    assert_eq!(seen, [(Status::Connecting, None), (Status::Checking, Some(files()))]);
    assert_eq!(round.remote, files());
    let after = &nas.pulls()[pulls..];
    assert!(!after.is_empty() && after.iter().all(|(_, full)| full == "0"), "a matching snapshot was rebuilt: {after:?}");
    stop(&mut manager);
    drop(manager);

    // Another configuration's snapshot is not published as this one's.
    let pulls = nas.pulls().len();
    let mut manager = Manager::default();
    launch(&mut manager, crate::model::Filter { ignore_extensions: "lnk, pst, swp, bin".into(), ..Default::default() });
    let (seen, round) = startup(&mut manager, "changed configuration");
    assert_eq!(seen, [(Status::Connecting, None), (Status::Checking, None)]);
    assert_eq!(round.remote, files());
    assert!(nas.pulls()[pulls..].iter().any(|(_, full)| full == "1"), "another configuration's snapshot was reused");
    drop(manager);
    nas.stop();
    server.join().unwrap();
}

#[test]
fn fix026_b03_handover_rejects_held_locks_wrong_root_account_and_pending_work() {
    use std::os::fd::AsRawFd;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    std::fs::create_dir(&root).unwrap();
    let state = dir.path().join("state");
    std::fs::create_dir_all(state.join("cache")).unwrap();
    let uid = 17i64;
    let nas_id = "nas";
    let nas_root = "/vol1/17/share";
    let identity = "https://old.invalid:5667//vol1/17/share";
    // A matching binding record for this task/root/account.
    let connection = serde_json::to_string(&(uid, "127.0.0.1", 5667, false, nas_root, &root, 7)).unwrap();
    std::fs::write(state.join("binding.json"), serde_json::json!({
        "schema": 1, "nas_id": nas_id, "uid": uid, "nas_root": nas_root,
        "local_root": root, "task_id": 7, "identity": identity, "connection_binding": connection,
    }).to_string()).unwrap();
    std::fs::write(state.join("connection.json"), serde_json::json!({
        "fingerprint": crate::sync::remote::digest(connection.as_bytes()), "connid": 11, "ops": 12,
    }).to_string()).unwrap();
    let ledger = serde_json::json!({
        "identity": identity, "local_root": root,
        "baseline": {}, "metadata": {}, "basis_refs": {},
    }).to_string();
    std::fs::write(state.join("ledger.json"), &ledger).unwrap();
    let original = std::fs::read(state.join("ledger.json")).unwrap();
    let check = || crate::sync::mode_transition::handover_check(&state, &root, nas_id, uid, 7, nas_root);
    // Baseline is valid.
    assert!(check().is_ok(), "baseline handover must succeed: {:?}", check().err());
    // Each lock file held by another descriptor makes the handover fail.
    for lock in [
        state.join("mode.lock"),
        state.join("runner.lock"),
        state.join("cache").join("lock"),
    ] {
        let held = std::fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(&lock).unwrap();
        assert_eq!(unsafe { libc::flock(held.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) }, 0);
        assert!(check().is_err(), "held lock {} must block handover", lock.display());
        assert_eq!(std::fs::read(state.join("ledger.json")).unwrap(), original);
        drop(held);
    }
    // Wrong root.
    let other_root = dir.path().join("other-root");
    std::fs::create_dir(&other_root).unwrap();
    let result = crate::sync::mode_transition::handover_check(&state, &other_root, nas_id, uid, 7, nas_root);
    assert!(result.is_err(), "wrong root must block handover");
    assert_eq!(std::fs::read(state.join("ledger.json")).unwrap(), original);
    // Other account / uid.
    let result = crate::sync::mode_transition::handover_check(&state, &root, nas_id, 18, 7, nas_root);
    assert!(result.is_err(), "other account must block handover");
    assert_eq!(std::fs::read(state.join("ledger.json")).unwrap(), original);
    // Ordinary pending_renames.
    let with_renames = serde_json::json!({
        "identity": identity, "local_root": root,
        "baseline": {}, "metadata": {}, "basis_refs": {},
        "pending_renames": {"doc.txt": {"from": "doc.txt", "to": "doc2.txt"}},
    }).to_string();
    std::fs::write(state.join("ledger.json"), &with_renames).unwrap();
    assert!(check().is_err(), "ordinary pending_renames must block handover");
    assert_eq!(std::fs::read(state.join("ledger.json")).unwrap(), with_renames.as_bytes());
    // Ordinary completed_receipts.
    let with_receipts = serde_json::json!({
        "identity": identity, "local_root": root,
        "baseline": {}, "metadata": {}, "basis_refs": {},
        "completed_receipts": {"doc.txt": "doc2.txt"},
    }).to_string();
    std::fs::write(state.join("ledger.json"), &with_receipts).unwrap();
    assert!(check().is_err(), "ordinary completed_receipts must block handover");
    assert_eq!(std::fs::read(state.join("ledger.json")).unwrap(), with_receipts.as_bytes());
    std::fs::write(state.join("ledger.json"), &ledger).unwrap();
    assert!(check().is_ok());
    // On-demand local delete transaction in Ready phase blocks handover.
    let manifest = serde_json::json!({
        "format": 1,
        "local_deletes": [{"id": "tx", "root": "doc.txt", "phase": "Ready"}],
        "nodes": {}, "deletes": [], "renames": [], "completed_receipts": [],
        "recycle_records": [],
    }).to_string();
    std::fs::write(state.join("cache").join("manifest.json"), &manifest).unwrap();
    assert!(check().is_err(), "on-demand Ready local delete must block handover");
    assert_eq!(std::fs::read(state.join("ledger.json")).unwrap(), original);
}

#[test]
fn fix026_b06_restart_after_ledger_commit_finishes_marker_without_side_effects() {
    use crate::sync::mode_transition::{Phase, PreviousLedger, Transition};
    use crate::sync::remote::{RemoteEntry, RemoteFs, Transfer, TransferStats};
    use crate::sync::runner::Runner;
    struct B06Remote { files: BTreeMap<String, Vec<u8>>, deletes: usize }
    impl RemoteFs for B06Remote {
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            Ok(self.files.iter().map(|(p, b)| (p.clone(), RemoteEntry {
                content_hash: None, server_revision: None, path: p.clone(), is_dir: false,
                directory_birth_time: None, size: b.len() as u64,
                fingerprint: crate::sync::remote::digest(&crate::sync::delta::signature(b, 1024)), version: 1, content_version: 1,
                generation: 0, mtime: 1,
            })).collect())
        }
        fn read(&mut self, p: &str, _: Option<&[u8]>) -> Result<Transfer, String> {
            let b = self.files.get(p).ok_or("missing")?.clone();
            Ok(Transfer { wire_bytes: b.len() as u64, bytes: b, delta: false })
        }
        fn write(&mut self, p: &str, b: &[u8], _: Option<&RemoteEntry>) -> Result<TransferStats, String> {
            self.files.insert(p.into(), b.to_vec());
            Ok(TransferStats { wire_bytes: b.len() as u64, delta: false })
        }
        fn mkdir(&mut self, _: &str) -> Result<(), String> { Ok(()) }
        fn remove(&mut self, p: &str, _: &RemoteEntry) -> Result<(), String> {
            self.deletes += 1;
            self.files.remove(p);
            Ok(())
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let local = dir.path().join("local");
    let state = dir.path().join("state");
    std::fs::create_dir_all(&local).unwrap();
    let mut remote = B06Remote { files: BTreeMap::new(), deletes: 0 };
    {
        let mut runner = Runner::new(&local, &state, "nas/root".into(), Mode::TwoWay, Default::default()).unwrap();
        std::fs::write(local.join("old.txt"), b"old-data").unwrap();
        std::fs::write(local.join("keep.txt"), b"keep-data").unwrap();
        runner.run(&mut remote).unwrap();
    }
    let id = "gen-b06-commit".to_owned();
    let manifest = serde_json::json!({
        "format": 1, "transition_id": id,
        "nodes": {
            "2": {"path": "old.txt", "is_dir": false, "cached": false, "dirty": false, "deleted": false},
            "3": {"path": "keep.txt", "is_dir": false, "cached": true, "dirty": false, "deleted": false}
        },
        "export_hashes": {"keep.txt": crate::sync::remote::digest(b"keep-data")},
        "deletes": [], "local_deletes": [], "renames": [], "completed_receipts": []
    });
    let bytes = serde_json::to_vec_pretty(&manifest).unwrap();
    std::fs::create_dir_all(state.join("cache")).unwrap();
    std::fs::write(state.join("cache").join("manifest.json"), &bytes).unwrap();
    let mut record = Transition {
        schema: 1, task_id: 7, identity: "nas/root".into(),
        root: std::fs::canonicalize(&local).unwrap(), id: id.clone(),
        phase: Phase::Exported, exported_root: Some(Runner::root_identity(&local).unwrap()),
        manifest_digest: Some(crate::sync::remote::digest(&bytes)),
        previous_ledger: PreviousLedger::Unchecked,
    };
    record.save(&state).unwrap();
    std::fs::remove_file(local.join("old.txt")).unwrap();
    // Entry 1: gate + Runner loads and migrates, then commits.
    assert!(crate::sync::mode_transition::engine_gate(&state, &local, "nas/root", false).is_ok());
    {
        let mut runner = Runner::new(&local, &state, "nas/root".into(), Mode::TwoWay, Default::default()).unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert_eq!(report.downloaded, 1);
    }
    let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(state.join("ledger.json")).unwrap()).unwrap();
    let committed_id = saved["transition_id"].as_str().unwrap().to_owned();
    assert_eq!(committed_id, id);
    let archives_before = std::fs::read_dir(state.join("mode-backups")).unwrap().count();
    // Simulate a crash after the ledger write and before the Ordinary marker.
    record.phase = Phase::PreparingOrdinary;
    record.previous_ledger = PreviousLedger::Saved { digest: crate::sync::remote::digest(&std::fs::read(state.join("mode-backups").join(&id).join("ledger.json")).unwrap()) };
    record.save(&state).unwrap();
    // Rebuild the worker twice: both times only the marker is completed.
    for _ in 0..2 {
        let mut runner = Runner::new(&local, &state, "nas/root".into(), Mode::TwoWay, Default::default()).unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
    }
    let after: serde_json::Value = serde_json::from_slice(&std::fs::read(state.join("ledger.json")).unwrap()).unwrap();
    let id_after_restart = after["transition_id"].as_str().unwrap().to_owned();
    assert_eq!(id_after_restart, committed_id);
    let archives_after = std::fs::read_dir(state.join("mode-backups")).unwrap().count();
    assert_eq!(archives_after, archives_before);
    let remote_deletes = remote.deletes;
    assert_eq!(remote_deletes, 0);
    assert_eq!(std::fs::read(local.join("old.txt")).unwrap(), b"old-data");
    let rec = Transition::load(&state).unwrap().unwrap();
    assert_eq!(rec.phase, Phase::Ordinary);
    // Entry 2: direct gate path behaves the same for the second entry.
    assert!(crate::sync::mode_transition::engine_gate(&state, &local, "nas/root", false).is_ok());
    assert!(crate::sync::mode_transition::engine_gate(&state, &local, "other", false).is_err());
}
