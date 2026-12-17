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
