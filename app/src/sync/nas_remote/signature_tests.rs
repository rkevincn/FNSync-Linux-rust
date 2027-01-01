//! Count the requests that actually reached a loopback NAS.
use super::*;
use crate::proto::addr::Target;
use crate::sync::client::{
    reconnect_tests::{serve_task_control_listing, sync_watch},
    LoginSession,
};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    sync::mpsc,
    time::Duration,
};

fn observe_requests(empty_error: Option<u16>, run: impl FnOnce(&mut NasRemote)) -> Vec<String> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = Target {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
        https: false,
    };
    let (finish, done) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let mut files = serde_json::json!([
            {"name":"a","size":7,"dir":0,"mtim":2,"btim":1},
            {"name":"b","size":0,"dir":0,"mtim":2,"btim":1}
        ]);
        if empty_error.is_some() {
            files.as_array_mut().unwrap().remove(0);
        }
        let control =
            serve_task_control_listing(listener.accept().unwrap().0, Default::default(), files);
        let mut event = listener.accept().unwrap().0;
        sync_watch(&mut event);
        listener.set_nonblocking(true).unwrap();
        let mut requests = Vec::new();
        loop {
            let (mut socket, _) = match listener.accept() {
                Ok(pair) => pair,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    match done.recv_timeout(Duration::from_millis(2)) {
                        Err(mpsc::RecvTimeoutError::Timeout) => continue,
                        _ => break,
                    }
                }
                Err(e) => panic!("{e}"),
            };
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut reader = BufReader::new(&mut socket);
            let mut request = String::new();
            reader.read_line(&mut request).unwrap();
            let mut len = 0;
            for line in reader.by_ref().lines() {
                let line = line.unwrap();
                if line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        len = value.trim().parse().unwrap();
                    }
                }
            }
            reader.read_exact(&mut vec![0; len]).unwrap();
            let route = request.split_whitespace().nth(1).unwrap();
            requests.push(route.to_owned());
            let response = match route {
                "/sync/gendiff" if empty_error == Some(429) => "429 Busy",
                "/sync/gendiff" if empty_error == Some(403) => "403 Forbidden",
                "/sync/upload" => "503 Unavailable",
                "/sync/gendiff" => {
                    "409 Conflict\r\nx-result: nodiff\r\nx-version: 1\r\nx-sync-content-version: 1"
                }
                _ => panic!("unexpected request {route}"),
            };
            write!(
                socket,
                "HTTP/1.1 {response}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
        }
        drop(event);
        control.join().unwrap();
        requests
    });
    let login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let mut remote = NasRemote::new(
        SyncClient::connect(login, "/share".into()).unwrap(),
        Default::default(),
    );
    run(&mut remote);
    drop(remote);
    finish.send(()).unwrap();
    server.join().unwrap()
}

#[test]
fn signature_backoff_covers_full_scoped_and_protected_walks_without_losing_siblings() {
    let requests = observe_requests(None, |remote| {
        for demand in [false, true] {
            remote.set_demand_mode(demand);
            let error = remote.scan_all().unwrap_err();
            assert!(error.contains("HTTP 503"), "{error}");
            assert_eq!(remote.scan_dirs(&[String::new()]).unwrap_err(), error);
            assert_eq!(remote.scan_for_rename(&["a".into()]).unwrap_err(), error);
        }
    });
    assert_eq!(
        requests,
        [
            "/sync/upload",
            "/sync/gendiff",
            "/sync/upload",
            "/sync/gendiff"
        ]
    );
}

#[test]
fn signature_backoff_preserves_empty_file_status_and_recheck_bypasses_it() {
    for status in [429, 403] {
        let requests = observe_requests(Some(status), |remote| {
            let first = remote.scan_startup().unwrap_err();
            assert!(first.contains(&format!("HTTP {status}")), "{first}");
            assert_eq!(remote.scan_startup().unwrap_err(), first);
            remote.clear_scan_retries();
            assert_eq!(remote.scan_startup().unwrap_err(), first);
        });
        assert_eq!(requests.len(), if status == 429 { 2 } else { 3 });
    }
}

use std::sync::{Arc, atomic::Ordering};

/// A NAS that answers signature requests concurrently and records how many
/// were in flight at once, which files were asked for, and how many event
/// channels were registered.
#[derive(Default)]
struct Window {
    in_flight: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
    signatures: std::sync::atomic::AtomicUsize,
    registrations: std::sync::atomic::AtomicUsize,
    /// Encoded request paths whose signature is refused with `status`.
    refused: std::sync::Mutex<std::collections::BTreeMap<String, &'static str>>,
    stop: std::sync::atomic::AtomicBool,
}
impl Window {
    fn signatures(&self) -> usize { self.signatures.load(Ordering::Relaxed) }
}
/// Every request takes `delay`, as signing a real file does.
const SIGNATURE_DELAY: Duration = Duration::from_millis(80);

fn serve_window(listener: TcpListener, files: std::sync::Arc<std::sync::Mutex<serde_json::Value>>, window: std::sync::Arc<Window>) -> std::thread::JoinHandle<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    listener.set_nonblocking(true).unwrap();
    std::thread::spawn(move || {
        let mut sessions = Vec::new();
        while !window.stop.load(Ordering::Relaxed) {
            let Ok((socket, _)) = listener.accept() else {
                if window.stop.load(Ordering::Relaxed) { break; }
                std::thread::sleep(Duration::from_millis(2));
                sessions.retain(|session: &std::thread::JoinHandle<()>| !session.is_finished());
                continue;
            };
            let mut socket = socket;
            socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut peeked = [0u8; 96];
            let seen = socket.peek(&mut peeked).unwrap_or(0);
            let peeked = String::from_utf8_lossy(&peeked[..seen]).to_string();
            let (window, files) = (window.clone(), files.clone());
            sessions.push(std::thread::spawn(move || {
                if peeked.starts_with("GET /websocket?type=main") {
                    crate::sync::client::reconnect_tests::serve_task_control_shared_listing(socket, Arc::new(AtomicUsize::new(0)), files).join().unwrap();
                } else if peeked.starts_with("GET /sync/event/register") {
                    window.registrations.fetch_add(1, Ordering::Relaxed);
                    sync_watch(&mut socket);
                    // The registered channel stays open for the client's worker.
                    while !window.stop.load(Ordering::Relaxed) { std::thread::sleep(Duration::from_millis(10)); }
                } else {
                    let mut bytes = Vec::new();
                    while !bytes.ends_with(b"\r\n\r\n") {
                        let mut byte = [0];
                        if socket.read_exact(&mut byte).is_err() { return; }
                        bytes.push(byte[0]);
                    }
                    let head = String::from_utf8(bytes).unwrap();
                    let header = |name: &str| head.lines().find_map(|line| line.split_once(':')
                        .filter(|(key, _)| key.eq_ignore_ascii_case(name)).map(|(_, value)| value.trim().to_owned())).unwrap_or_default();
                    let mut body = vec![0; header("content-length").parse::<usize>().unwrap_or(0)];
                    if socket.read_exact(&mut body).is_err() { return; }
                    std::thread::sleep(SIGNATURE_DELAY);
                    let (status, extra, payload) = if head.starts_with("GET /sync/upload ") {
                        ("200 OK".to_owned(), "x-need-rsync: true\r\n".to_owned(), Vec::new())
                    } else if head.starts_with("POST /sync/gensign ") {
                        let in_flight = window.in_flight.fetch_add(1, Ordering::Relaxed) + 1;
                        window.peak.fetch_max(in_flight, Ordering::Relaxed);
                        window.signatures.fetch_add(1, Ordering::Relaxed);
                        std::thread::sleep(SIGNATURE_DELAY);
                        window.in_flight.fetch_sub(1, Ordering::Relaxed);
                        match window.refused.lock().unwrap().get(&header("x-file")) {
                            Some(status) => ((*status).to_owned(), String::new(), Vec::new()),
                            None => ("200 OK".to_owned(), "x-version: 1\r\nx-sync-content-version: 1\r\nx-sync-epoch: 9\r\nx-sync-id: 1\r\nx-path-generation: 12\r\n".to_owned(),
                                crate::sync::delta::signature(b"fixture", 1024)),
                        }
                    } else { ("500 Failed".to_owned(), String::new(), Vec::new()) };
                    let _ = write!(socket, "HTTP/1.1 {status}\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n", payload.len());
                    let _ = socket.write_all(&payload);
                }
            }));
        }
        for session in sessions { session.join().unwrap(); }
    })
}

/// A remote tree of `count` files whose signatures all come from `window`.
fn window_fixture(count: usize) -> (NasRemote, std::sync::Arc<Window>, std::thread::JoinHandle<()>, tempfile::TempDir, Arc<std::sync::Mutex<serde_json::Value>>) {
    use crate::sync::client::set_signature_concurrency;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
    let files = Arc::new(std::sync::Mutex::new(serde_json::Value::Array((0..count).map(|n| serde_json::json!({"name": format!("{n:04}.bin"), "size": 7, "dir": 0, "mtim": 2, "btim": 1})).collect())));
    let window = std::sync::Arc::new(Window::default());
    let server = serve_window(listener, files.clone(), window.clone());
    let dir = tempfile::tempdir().unwrap();
    set_signature_concurrency(4);
    let remote = NasRemote::new(SyncClient::connect(LoginSession::login_password(target, "fixture", "fixture").unwrap(), "/share".into()).unwrap(), Default::default())
        .persist_stamps(dir.path().join("stamps.json"));
    (remote, window, server, dir, files)
}

#[test]
fn signature_window_is_bounded_by_four_and_registers_no_other_client() {
    let (mut remote, window, server, dir, _files) = window_fixture(8);
    let started = std::time::Instant::now();
    let snapshot = remote.scan_startup().unwrap();
    let elapsed = started.elapsed();
    assert_eq!(snapshot.len(), 8, "a file was lost on the way");
    assert!(snapshot.values().all(|entry| !entry.fingerprint.is_empty() && entry.version == 1), "a file was served without a signature");
    let stats = remote.scan_stats;
    assert_eq!((stats.signature_refreshes, stats.signature_hits), (8, 0));
    assert!(stats.stages.signature >= SIGNATURE_DELAY * 2, "{:?}", stats.stages);
    // Sixteen delayed requests: at least two at a time, never more than four.
    let peak = window.peak.load(Ordering::Relaxed);
    assert!((2..=4).contains(&peak), "signature requests in flight at once: {peak}");
    assert_eq!(window.signatures(), 8);
    assert!(elapsed < SIGNATURE_DELAY * 12, "the window did not overlap requests: {elapsed:?}");
    // The same connection identity served every request.
    assert_eq!(window.registrations.load(Ordering::Relaxed), 1);
    let stamps: Stamps = serde_json::from_slice(&std::fs::read(dir.path().join("stamps.json")).unwrap()).unwrap();
    assert_eq!(stamps.entries.len(), 8, "verified signatures were not kept");
    drop(remote);
    window.stop.store(true, Ordering::Relaxed);
    server.join().unwrap();
}

#[test]
fn signature_window_keeps_verified_content_for_the_same_revision_only() {
    let (mut remote, window, server, _dir, _files) = window_fixture(2);
    let files = remote.client.list().unwrap();
    let hash = crate::sync::remote::ContentHash::from_reader(&b"fixture"[..]).unwrap();
    for file in &files {
        let path = format!("/share/{}", file.name);
        let mut known = remote.client.file_stamp_listed(&path, file).unwrap();
        if file.name == "0001.bin" { known.version += 1; }
        remote.client.remember_content(&path, &known, hash.clone()).unwrap();
    }
    let snapshot = remote.scan_startup().unwrap();
    drop(remote);
    window.stop.store(true, Ordering::Relaxed);
    server.join().unwrap();
    assert_eq!(snapshot["0000.bin"].content_hash, Some(hash));
    assert_eq!(snapshot["0001.bin"].content_hash, None);
}

#[test]
fn signature_window_reports_each_path_and_delays_only_the_failed_one() {
    let (mut remote, window, server, _dir, _files) = window_fixture(8);
    window.refused.lock().unwrap().insert(crate::sync::gateway::encode_path("/share/0003.bin"), "503 Busy");
    let first = remote.scan_startup().unwrap_err();
    assert!(first.contains("HTTP 503"), "{first}");
    assert_eq!(window.signatures(), 8, "one refused file stopped the others from being asked");
    assert_eq!(window.peak.load(Ordering::Relaxed) <= 4, true);
    // The directory is not committed, and only the refused file waits.
    let error = remote.scan_startup().unwrap_err();
    assert_eq!(error, first);
    assert_eq!(window.signatures(), 15, "the waiting file was asked again or its siblings were delayed");
    drop(remote);
    window.stop.store(true, Ordering::Relaxed);
    server.join().unwrap();
}

#[test]
fn signature_window_never_renews_the_session_itself() {
    let (mut remote, window, server, _dir, _files) = window_fixture(6);
    window.refused.lock().unwrap().insert(crate::sync::gateway::encode_path("/share/0005.bin"), "401 Unauthorized");
    let error = remote.scan_startup().unwrap_err();
    assert!(error.contains("HTTP 401"), "{error}");
    // D06/M-1: the batch renews exactly once through the serial bound before
    // retrying the leftovers; the persistent refusal (the fixture keeps the
    // file refused) flags the session again instead of renewing recursively.
    assert_eq!(window.registrations.load(Ordering::Relaxed), 2,
        "expected exactly one renewal registration, never a renewal loop");
    drop(remote);
    window.stop.store(true, Ordering::Relaxed);
    server.join().unwrap();
}

#[test]
fn paused_task_stops_the_signature_window_and_leaves_no_request_running() {
    // More files than the bound can take at once, so some are never asked for.
    let (mut remote, window, server, _dir, _files) = window_fixture(12);
    let cancel = std::sync::Arc::new(crate::traffic::Cancellation::default());
    crate::traffic::bind(cancel.clone());
    let pauser = {
        let (cancel, window) = (cancel.clone(), window.clone());
        std::thread::spawn(move || {
            let end = std::time::Instant::now() + Duration::from_secs(10);
            while window.signatures() == 0 && std::time::Instant::now() < end { std::thread::sleep(Duration::from_millis(2)); }
            cancel.pause();
        })
    };
    let error = remote.scan_startup().unwrap_err();
    pauser.join().unwrap();
    assert!(error.contains("同步已暂停"), "{error}");
    assert!(window.signatures() < 24, "the window kept asking after the pause: {}", window.signatures());
    assert!(remote.stamps.entries.is_empty(), "unverified signatures were committed by an interrupted window");
    // In-flight requests end, and nothing is sent for the files never taken.
    let end = std::time::Instant::now() + Duration::from_secs(3);
    while window.in_flight.load(Ordering::Relaxed) != 0 { assert!(std::time::Instant::now() < end, "a signature request outlived the pause"); std::thread::sleep(Duration::from_millis(5)); }
    let stopped = window.signatures();
    std::thread::sleep(SIGNATURE_DELAY * 3);
    assert_eq!(window.signatures(), stopped, "signature requests continued after the scan returned");
    assert_eq!(window.registrations.load(Ordering::Relaxed), 1);
    drop(remote);
    window.stop.store(true, Ordering::Relaxed);
    server.join().unwrap();
}

#[test]
fn signature_window_discards_its_signatures_when_the_directory_drifts() {
    let (mut remote, window, server, _dir, files) = window_fixture(8);
    // The NAS loses a file while the batch's signatures are in flight.
    let drifted = {
        let (files, window) = (files.clone(), window.clone());
        std::thread::spawn(move || {
            let end = std::time::Instant::now() + Duration::from_secs(10);
            while window.signatures() == 0 && std::time::Instant::now() < end { std::thread::sleep(Duration::from_millis(2)); }
            files.lock().unwrap().as_array_mut().unwrap().remove(7);
        })
    };
    let snapshot = remote.scan_startup().unwrap();
    drifted.join().unwrap();
    assert_eq!(snapshot.len(), 7, "a file that left during the window stayed in the view");
    assert!(!snapshot.contains_key("0007.bin") && snapshot.contains_key("0006.bin"));
    let stats = remote.scan_stats;
    // Listed before the batch, again after it, and once more after the retry.
    assert_eq!((stats.directory_retries, stats.fallback_directories, stats.directory_requests, stats.signature_refreshes), (1, 0, 3, 15));
    // Nothing of the drifted batch was trusted or kept.
    assert_eq!(window.signatures(), 8 + 7, "the drifted batch's signatures were reused");
    let stamps: Stamps = serde_json::from_slice(&std::fs::read(_dir.path().join("stamps.json")).unwrap()).unwrap();
    assert_eq!(stamps.entries.len(), 7);
    assert!(stamps.entries.keys().all(|path| path != "0007.bin"));
    drop(remote);
    window.stop.store(true, Ordering::Relaxed);
    server.join().unwrap();
}
