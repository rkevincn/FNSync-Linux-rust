use super::LoginSession;
use crate::proto::{
    addr::Target,
    fnos_ws::{b64_encode, hmac_sha256},
    ws::accept_key,
};
use serde_json::{json, Value};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    time::Duration,
};

fn handshake(io: &mut TcpStream) -> std::collections::BTreeMap<String, String> {
    let mut reader = BufReader::new(&mut *io);
    let mut key = String::new();
    let mut headers = std::collections::BTreeMap::new();
    loop {
        let mut line = String::new();
        assert!(reader.read_line(&mut line).unwrap() > 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') { headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned()); }
        if let Some(value) = line.strip_prefix("Sec-WebSocket-Key: ") {
            key = value.trim().into();
        }
    }
    write!(io,"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",accept_key(&key)).unwrap();
    headers
}
fn read_text(io: &mut TcpStream) -> String {
    let mut head = [0; 2];
    io.read_exact(&mut head).unwrap();
    let length = match head[1] & 127 {
        126 => {
            let mut len = [0; 2];
            io.read_exact(&mut len).unwrap();
            u16::from_be_bytes(len) as usize
        }
        n => usize::from(n),
    };
    let mut mask = [0; 4];
    io.read_exact(&mut mask).unwrap();
    let mut bytes = vec![0; length];
    io.read_exact(&mut bytes).unwrap();
    for (i, b) in bytes.iter_mut().enumerate() {
        *b ^= mask[i % 4];
    }
    String::from_utf8(bytes).unwrap()
}
fn reply(io: &mut TcpStream, value: Value) {
    let bytes = value.to_string();
    assert!(bytes.len() < 126);
    io.write_all(&[0x81, bytes.len() as u8]).unwrap();
    io.write_all(bytes.as_bytes()).unwrap();
}

#[test]
fn reconnects_only_directory_read_with_new_control_secret_and_original_sync_token() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = Target {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
        https: false,
    };
    let server = std::thread::spawn(move || {
        for session in 1..=2u8 {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            handshake(&mut socket);
            let login: Value = serde_json::from_str(&read_text(&mut socket)).unwrap();
            assert_eq!(login["req"], "user.login");
            reply(
                &mut socket,
                json!({"result":"succ","uid":17,"secret":b64_encode(&[session;16]),"token":format!("token-{session}"),"machineId":"nas"}),
            );
            let frame = read_text(&mut socket);
            let (sig, body) = frame.split_at(44);
            assert_eq!(
                sig,
                b64_encode(&hmac_sha256(&[session; 16], body.as_bytes()))
            );
            let request: Value = serde_json::from_str(body).unwrap();
            assert_eq!(request["req"], "file.ls");
            if session == 2 {
                reply(
                    &mut socket,
                    json!({"reqid":request["reqid"],"result":"succ","files":[{"name":"ok","size":1}]}),
                );
            }
        }
    });
    let mut login = LoginSession::login_password(target, "user", "fixture").unwrap();
    let files = login.list("/share").unwrap();
    assert_eq!(files[0].name, "ok");
    assert_eq!(login.info.token, "token-1");
    server.join().unwrap();
}

#[test]
fn rejected_directory_rpc_returns_nas_errno_directly() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = Target {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
        https: false,
    };
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        handshake(&mut socket);
        read_text(&mut socket);
        reply(
            &mut socket,
            json!({"result":"succ","uid":17,"secret":b64_encode(&[1;16]),"token":"sample"}),
        );
        let text = read_text(&mut socket);
        let request: Value = serde_json::from_str(&text[44..]).unwrap();
        reply(
            &mut socket,
            json!({"reqid":request["reqid"],"result":"fail","errno":403}),
        );
    });
    let mut login = LoginSession::login_password(target, "user", "fixture").unwrap();
    let error = login.list("/share").unwrap_err();
    assert!(error.contains("403"), "{error}");
    server.join().unwrap();
}

#[test]
fn live_idle_control_reads_same_file_on_original_event_session() {
    let Ok(host) = std::env::var("FNSYNC_IDLE_READ_HOST") else {
        return;
    };
    let root = std::env::var("FNSYNC_IDLE_READ_ROOT").unwrap();
    let credentials = std::env::var("FNSYNC_IDLE_READ_CREDENTIALS").unwrap();
    let login = LoginSession::login(
        Target {
            host,
            port: 5667,
            https: true,
        },
        std::path::Path::new(&credentials),
    )
    .unwrap();
    let mut client = super::SyncClient::connect(login, root.clone()).unwrap();
    let file = client
        .list()
        .unwrap()
        .into_iter()
        .filter(|f| !f.is_dir && f.size > 0)
        .min_by_key(|f| f.size)
        .unwrap();
    let path = format!("{root}/{}", file.name);
    let initial = client.file_stamp(&path, file.size).unwrap();
    let before = client.download(&path).unwrap();
    let generation = client.login.account.generation();
    let original_event_id = client.connid;
    let original_token = client.login.info.token.clone();
    let idle = Duration::from_secs(190);
    eprintln!(
        "idle read: initial metadata and {} bytes verified; waiting {}s",
        before.len(),
        idle.as_secs()
    );
    std::thread::sleep(idle);
    let after = client.file_stamp(&path, file.size).unwrap();
    let readback = client.download(&path).unwrap();
    assert_eq!(initial, after);
    assert!(before == readback);
    assert!(
        generation != client.login.account.generation(),
        "control WS remained live; a reconnect was not observed"
    );
    assert!(original_token == client.login.info.token && original_event_id == client.connid);
    println!("idle read verified: {} bytes, {}s idle, new control login, original event and token, unchanged metadata and SHA-256 {}",before.len(),idle.as_secs(),crate::sync::remote::digest(&readback));
}

#[test]
fn rejected_or_malformed_login_never_echoes_server_credentials() {
    for body in [
        json!({"errno":131072,"errmsg":"synthetic-sensitive-value"}),
        json!({"result":"fail","uid":1,"token":"synthetic-sensitive-value"}),
        json!({"result":"succ","secret":"synthetic-sensitive-value"}),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            handshake(&mut socket);
            read_text(&mut socket);
            reply(&mut socket, body);
        });
        let error = crate::proto::fnos_session::Session::login_with_verify(
            "127.0.0.1",
            port,
            false,
            "user",
            "fixture",
            Duration::from_secs(2),
            true,
        )
        .err()
        .expect("login should be refused");
        assert!(
            !error.contains("synthetic-sensitive-value"),
            "error disclosed server data"
        );
        server.join().unwrap();
    }
}

#[test]
fn concurrent_folder_pickers_reuse_one_login_after_a_dropped_connection() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = Target {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
        https: false,
    };
    listener.set_nonblocking(true).unwrap();
    let successes = Arc::new(AtomicUsize::new(0));
    let server = std::thread::spawn(move || {
        let mut workers = Vec::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(4);
        while successes.load(Ordering::Relaxed) < 2 && std::time::Instant::now() < deadline {
            let Ok((mut socket, _)) = listener.accept() else {
                std::thread::sleep(Duration::from_millis(5));
                continue;
            };
            let number = workers.len();
            let successes = successes.clone();
            workers.push(std::thread::spawn(move || {
                socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
                handshake(&mut socket);
                read_text(&mut socket);
                reply(&mut socket, json!({"result":"succ","uid":17,"secret":b64_encode(&[1;16]),"token":"sample"}));
                for _ in 0..2 {
                    let mut next = [0; 1];
                    if !matches!(socket.peek(&mut next), Ok(n) if n > 0) { break; }
                    let frame = read_text(&mut socket);
                    if number == 0 { break; }
                    let req: Value = serde_json::from_str(&frame[44..]).unwrap();
                    reply(&mut socket, json!({"reqid":req["reqid"],"result":"succ","files":[{"name":"work","v":1,"uid":17}]}));
                    successes.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }
        let count = workers.len();
        for worker in workers {
            worker.join().unwrap();
        }
        count
    });
    let mut app = crate::ui::App::new(None);
    let form = crate::session::ConnectForm {
        address: target.authority(),
        username: "fixture".into(),
        password: "fixture".into(),
        ..Default::default()
    };
    let account = serde_json::from_value(json!({"id":99,"form":form,"target":target})).unwrap();
    let results = crate::ui::account_folder_requests_for_test(&mut app, account);
    for listing in results {
        assert_eq!(
            listing
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap(),
            vec!["/vol1/17/work"]
        );
    }
    drop(app);
    assert_eq!(
        server.join().unwrap(),
        2,
        "one initial login and one shared replacement"
    );
}

#[test]
fn changed_uid_or_device_cannot_replace_another_accounts_control_session() {
    use super::AccountAuth;
    use crate::session::ConnectForm;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = Target {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
        https: false,
    };
    let server = std::thread::spawn(move || {
        for (uid, device) in [(18, "A"), (17, "B"), (18, "B")] {
            let (mut socket, _) = listener.accept().unwrap();
            handshake(&mut socket);
            read_text(&mut socket);
            reply(
                &mut socket,
                json!({"result":"succ","uid":uid,"machineId":device,"secret":b64_encode(&[1;16]),"token":"sample"}),
            );
        }
    });
    let form = ConnectForm {
        username: "first".into(),
        password: "fixture".into(),
        uid: "17".into(),
        server_machine_id: "A".into(),
        auth_device_id: "existing-account-fixture".into(),
        ..Default::default()
    };
    for _ in 0..2 {
        assert!(AccountAuth::new(target.clone(), &form).login().is_err());
    }
    let second = ConnectForm {
        username: "second".into(),
        uid: "18".into(),
        server_machine_id: "B".into(),
        ..form
    };
    assert!(AccountAuth::new(target, &second).login().is_ok());
    server.join().unwrap();
}


fn frame(io: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut head = [0; 2];
    io.read_exact(&mut head)?;
    let len = match head[1] & 127 {
        126 => { let mut b = [0; 2]; io.read_exact(&mut b)?; u16::from_be_bytes(b) as usize },
        127 => { let mut b = [0; 8]; io.read_exact(&mut b)?; u64::from_be_bytes(b) as usize },
        n => n as usize,
    };
    let mut mask = [0; 4];
    if head[1] & 128 != 0 { io.read_exact(&mut mask)?; }
    let mut bytes = vec![0; len];
    io.read_exact(&mut bytes)?;
    if head[1] & 128 != 0 { for (i, b) in bytes.iter_mut().enumerate() { *b ^= mask[i % 4]; } }
    Ok((head[0] & 15, bytes))
}
fn send(io: &mut TcpStream, opcode: u8, bytes: &[u8]) {
    if bytes.len() < 126 { io.write_all(&[0x80 | opcode, bytes.len() as u8]).unwrap(); }
    else { io.write_all(&[0x80 | opcode, 126]).unwrap(); io.write_all(&(bytes.len() as u16).to_be_bytes()).unwrap(); }
    io.write_all(bytes).unwrap();
}
fn accept(listener: &TcpListener) -> TcpStream {
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Ok((socket, _)) = listener.accept() { socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap(); return socket; }
        assert!(std::time::Instant::now() < deadline, "renewal fixture connection timed out");
        std::thread::sleep(Duration::from_millis(5));
    }
}

pub(crate) fn sync_watch(event: &mut TcpStream) {
    sync_watch_mode(event);
}

pub(crate) fn sync_watch_mode(event: &mut TcpStream) -> u64 {
    use crate::proto::fnos_ws::b64_decode;
    use crate::sync::wire::{Context, KeyExchange};

    let headers = handshake(event);
    let fixed = Context::fixed().unwrap();
    let client_key = fixed.decrypt(&b64_decode(&headers["x-client"]).unwrap()).unwrap();
    let exchange = KeyExchange::new().unwrap();
    let mut peer = Vec::new();
    super::blob(&mut peer, 1, &fixed.encrypt(&exchange.public_key).unwrap());
    let mut envelope = Vec::new();
    super::blob(&mut envelope, 2, &peer);
    send(event, 2, &envelope);
    let context = exchange.finish(&client_key).unwrap();
    assert_eq!(context.decrypt(&frame(event).unwrap().1).unwrap(), b"\x1a\x00");
    send(event, 2, &context.encrypt(b"\x22\x05\x0a\x03nas").unwrap());
    assert_eq!(context.decrypt(&frame(event).unwrap().1).unwrap(), b"\x2a\x00");
    let message = context.decrypt(&frame(event).unwrap().1).unwrap();
    let fields = super::Fields::parse(&message).unwrap();
    let control = super::Fields::parse(fields.bytes(6).unwrap().unwrap()).unwrap();
    let watch = super::Fields::parse(control.bytes(4).unwrap().unwrap()).unwrap();
    let mode = watch.number(5).unwrap().unwrap();
    send(event, 2, &context.encrypt(b"\x32\x04\x08\x01\x2a\x00").unwrap());
    mode
}

pub(crate) fn serve_task_control(mut socket: TcpStream) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        handshake(&mut socket);
        let req: Value = serde_json::from_str(&read_text(&mut socket)).unwrap();
        assert_eq!(req["req"], "user.login");
        send(&mut socket, 1, json!({"result":"succ", "uid":17, "machineId":"nas", "user":"fixture",
            "token":"task-fixture", "secret":b64_encode(&[1;16])}).to_string().as_bytes());
        while let Ok((opcode, bytes)) = frame(&mut socket) {
            if opcode == 8 { break; }
            if opcode != 1 { continue; }
            let text = String::from_utf8(bytes).unwrap();
            let req: Value = serde_json::from_str(&text[44..]).unwrap();
            let files = match req["req"].as_str() {
                Some("file.lsDir") => json!([{"name":"share","v":1,"uid":17}]),
                Some("file.ls") => json!([]),
                _ => panic!("unexpected fixture control request"),
            };
            send(&mut socket, 1, json!({"reqid":req["reqid"], "result":"succ", "files":files}).to_string().as_bytes());
        }
    })
}

#[test]
fn review_round1_renewal_keeps_injected_policy_at_actual_name_guard() {
    use crate::name_experiment::{NamePolicySource, PolicySaveOutcome};
    use super::SyncClient;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
    let server = std::thread::spawn(move || {
        let mut controls = Vec::new();
        let mut watches = Vec::new();
        for session in 1..=2u8 {
            let mut control = accept(&listener);
            handshake(&mut control);
            let login: Value = serde_json::from_str(&read_text(&mut control)).unwrap();
            assert_eq!(login["req"], "user.login");
            send(&mut control, 1, json!({"result":"succ","uid":17,"secret":b64_encode(&[session;16]),"token":format!("fixture-{session}"),"machineId":"nas"}).to_string().as_bytes());
            controls.push(std::thread::spawn(move || {
                while let Ok((opcode, bytes)) = frame(&mut control) {
                    if opcode == 8 { break; }
                    assert_eq!(opcode, 1);
                    let text = String::from_utf8(bytes).unwrap();
                    let request: Value = serde_json::from_str(&text[44..]).unwrap();
                    assert_eq!(request["req"], "file.ls");
                    assert_eq!(request["path"], "share");
                    send(&mut control, 1, json!({"reqid":request["reqid"],"result":"succ","files":[{"name":"A.txt","size":7,"dir":0,"mtim":100,"btim":101}]}).to_string().as_bytes());
                }
            }));
            let mut event = accept(&listener);
            sync_watch(&mut event);
            watches.push(event);
        }
        for control in controls { control.join().unwrap(); }
        drop(watches);
    });
    let dir = tempfile::tempdir().unwrap();
    let source = NamePolicySource::new(dir.path().join("name-compatibility.json"));
    assert!(matches!(source.save_confirmed(true), PolicySaveOutcome::Saved(_)));
    let login = LoginSession::login_password(target, "user", "fixture").unwrap();
    let mut client = SyncClient::connect(login, "/share".into()).unwrap();
    client.set_name_policy_source(source.clone());
    let before = client.check_names("/share/a.txt");
    client.renew_sync_session().unwrap();
    assert!(matches!(source.save_confirmed(false), PolicySaveOutcome::Saved(_)));
    let disabled = client.check_names("/share/a.txt");
    assert!(matches!(source.save_confirmed(true), PolicySaveOutcome::Saved(_)));
    let enabled = client.check_names("/share/a.txt");
    drop(client);
    server.join().unwrap();
    assert!(before.unwrap_err().contains("A.txt"));
    assert!(disabled.is_ok(), "renewed client ignored isolated disable: {disabled:?}");
    assert!(enabled.unwrap_err().contains("A.txt"), "renewed client ignored isolated enable");
}

#[test]
fn nas_upload_final_name_check_lists_each_parent_once_and_rejects_a_late_sibling() {
    use crate::name_experiment::{NamePolicySource, PolicySaveOutcome};
    use crate::proto::fnos_ws::b64_decode;
    use std::sync::{Arc, Mutex};

    struct NasState {
        folders: std::collections::BTreeSet<String>,
        preflight: bool,
        payload: Option<Vec<u8>>,
        lists: Vec<String>,
    }

    for (enabled, late_sibling, late_enable) in [
        (true, false, false),
        (false, false, false),
        (true, true, false),
        (false, false, true),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let target = Target {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
            https: false,
        };
        let config = tempfile::tempdir().unwrap();
        let policy = NamePolicySource::new(config.path().join("name-compatibility.json"));
        if enabled {
            assert!(matches!(
                policy.save_confirmed(true),
                PolicySaveOutcome::Saved(_)
            ));
        }
        let state = Arc::new(Mutex::new(NasState {
            folders: ["share/a", "share/a/b", "share/a/b/c"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            preflight: false,
            payload: None,
            lists: Vec::new(),
        }));
        let server_state = state.clone();
        let server_policy = policy.clone();
        let (finished, done) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let mut control = accept(&listener);
            handshake(&mut control);
            let login: Value = serde_json::from_str(&read_text(&mut control)).unwrap();
            assert_eq!(login["req"], "user.login");
            reply(
                &mut control,
                json!({"result":"succ","uid":17,"secret":b64_encode(&[1;16]),"token":"sample"}),
            );
            let control_state = server_state.clone();
            let processor = std::thread::spawn(move || {
                control.set_read_timeout(None).unwrap();
                while let Ok((opcode, bytes)) = frame(&mut control) {
                    if opcode == 8 {
                        break;
                    }
                    assert_eq!(opcode, 1);
                    let request: Value = serde_json::from_slice(&bytes[44..]).unwrap();
                    let path = request["path"].as_str().unwrap();
                    let mut state = control_state.lock().unwrap();
                    let result = match request["req"].as_str().unwrap() {
                        "file.mkdir" => {
                            assert!(state.folders.insert(path.into()));
                            json!({"reqid":request["reqid"],"result":"succ","errno":0})
                        }
                        "file.ls" => {
                            state.lists.push(path.into());
                            let mut files: Vec<_> = state
                                .folders
                                .iter()
                                .filter_map(|folder| {
                                    let (parent, name) = folder.rsplit_once('/')?;
                                    (path == parent).then(|| json!({"name":name,"dir":1}))
                                })
                                .collect();
                            if path == "share/a/b/c" {
                                if let Some(data) = &state.payload {
                                    files.push(json!({"name":"f.txt","size":data.len(),"mtim":1}));
                                }
                                if state.preflight && late_sibling {
                                    files.push(json!({"name":"F.txt","size":8}));
                                }
                            }
                            json!({"reqid":request["reqid"],"result":"succ","files":files})
                        }
                        operation => panic!("unexpected control request: {operation}"),
                    };
                    send(&mut control, 1, result.to_string().as_bytes());
                }
            });
            let mut event = accept(&listener);
            sync_watch(&mut event);
            loop {
                if !matches!(done.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty)) {
                    break;
                }
                let Ok((mut socket, _)) = listener.accept() else {
                    std::thread::sleep(Duration::from_millis(1));
                    continue;
                };
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut request = BufReader::new(&mut socket);
                let mut line = String::new();
                request.read_line(&mut line).unwrap();
                let endpoint = line.split_ascii_whitespace().nth(1).unwrap().to_owned();
                let mut headers = std::collections::BTreeMap::new();
                loop {
                    line.clear();
                    assert!(request.read_line(&mut line).unwrap() > 0);
                    if line == "\r\n" {
                        break;
                    }
                    let (name, value) = line.trim_end().split_once(':').unwrap();
                    headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
                }
                let mut body = vec![
                    0;
                    headers
                        .get("content-length")
                        .map(|n| n.parse().unwrap())
                        .unwrap_or(0)
                ];
                request.read_exact(&mut body).unwrap();
                let mut state = server_state.lock().unwrap();
                let (headers, body) = match endpoint.as_str() {
                    "/sync/upload" => {
                        if state.payload.is_some() {
                            ("x-need-rsync: true\r\n", Vec::new())
                        } else {
                            state.preflight = true;
                            if late_enable {
                                assert!(matches!(
                                    server_policy.save_confirmed(true),
                                    PolicySaveOutcome::Saved(_)
                                ));
                            }
                            (
                                "x-need-rsync: false\r\nx-path-generation: 12\r\n",
                                Vec::new(),
                            )
                        }
                    }
                    "/sync/genapply" => {
                        assert!(state.payload.replace(body).is_none());
                        ("", Vec::new())
                    }
                    "/sync/gensign" => (
                        "x-version: 1\r\nx-sync-content-version: 1\r\nx-path-generation: 12\r\n",
                        crate::sync::delta::signature(state.payload.as_ref().unwrap(), 1024),
                    ),
                    "/sync/delete" => {
                        let path =
                            String::from_utf8(b64_decode(&headers["x-file"]).unwrap()).unwrap();
                        let lock = path.strip_prefix('/').unwrap();
                        assert!(lock.starts_with("share/a/b/c/.fnsync-publish-"));
                        state.folders.retain(|folder| {
                            folder != lock && !folder.starts_with(&format!("{lock}/"))
                        });
                        ("", Vec::new())
                    }
                    _ => panic!("unexpected HTTP endpoint: {endpoint}"),
                };
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .unwrap();
                socket.write_all(&body).unwrap();
            }
            processor.join().unwrap();
        });

        let login = LoginSession::login_password(target, "user", "fixture").unwrap();
        let mut client = super::SyncClient::connect(login, "/share".into()).unwrap();
        client.set_name_policy_source(policy);
        let result = client.upload_new("/share/a/b/c/f.txt", b"payload", 1);
        drop(client);
        finished.send(()).unwrap();
        server.join().unwrap();

        let state = state.lock().unwrap();
        assert!(state
            .folders
            .iter()
            .all(|folder| !folder.contains(".fnsync-publish-")));
        if late_sibling || late_enable {
            assert!(
                state.payload.is_none(),
                "unexpected user-data submission: {result:?}"
            );
            let error = result.unwrap_err();
            assert!(
                error.contains(if late_sibling { "F.txt" } else { "0 → 1" }),
                "{error}"
            );
        } else {
            result.unwrap();
            assert_eq!(state.payload.as_deref(), Some(&b"payload"[..]));
        }
        let mut expected: Vec<_> = if enabled {
            vec!["share", "share/a", "share/a/b", "share/a/b/c"]
        } else {
            vec![]
        };
        // Core exact-target preflight and the post-upload version verification
        // each list the immediate parent independently of the naming policy.
        expected.push("share/a/b/c");
        if !late_sibling && !late_enable {
            expected.push("share/a/b/c");
        }
        expected.sort_unstable();
        let mut lists: Vec<_> = state
            .lists
            .iter()
            .map(String::as_str)
            .filter(|path| !path.contains(".fnsync-publish-"))
            .collect();
        lists.sort_unstable();
        assert_eq!(
            lists, expected,
            "enabled={enabled}, late_sibling={late_sibling}, late_enable={late_enable}"
        );
    }
}

#[test]
fn live_026_saved_account_readonly_event_pull_and_renewal() {
    if std::env::var("FNSYNC_026_READONLY_PROBE").as_deref() != Ok("1") { return; }
    let (_, _, accounts) = crate::session::load_saved();
    let account = accounts.first().expect("saved account");
    let auth = super::AccountAuth::for_account(account);
    let login = auth.login().expect("restore saved account for read-only probe");
    let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let mut client = super::SyncClient::connect(login, root).expect("sync handshake");
    println!("readonly server info: {:?}", client.server_info());
    let files = client.list().expect("read-only file listing");
    println!("readonly directory entry count: {}", files.len());
    let mut feed = None;
    for _ in 0..10 {
        match client.pull_changes(0, 0, true) {
            Ok(reply) => { feed = reply; break; },
            Err(error) if super::view_building(&error) => std::thread::sleep(Duration::from_millis(500)),
            Err(error) => panic!("capability-gated read-only event pull: {error}"),
        }
    }
    assert!(feed.is_some(), "new-server pull must eventually become ready");
    println!("readonly event pull supported: {}", feed.is_some());
    let feed = feed.unwrap();
    println!("readonly epoch={} head={} events={} more={} reset={}", feed.epoch, feed.head, feed.events.len(), feed.more, feed.reset);
    let original_ids = (client.connid, client.ops);
    client.renew_sync_session().expect("retire and renew original sync session");
    assert_eq!((client.connid, client.ops), original_ids);
    let second = client.pull_changes(feed.epoch, feed.head, false).expect("read after session renewal");
    assert!(second.is_some());
    println!("readonly incremental event pull after renewal: {}", second.is_some());
    let login = client.login.clone();
    let root = client.root.clone();
    let hints = client.changes();
    let mut old = crate::sync::nas_remote::NasRemote::new(client, Default::default());
    crate::sync::remote::RemoteFs::retire_connection(&mut old);
    assert!(crate::sync::remote::RemoteFs::needs_reconnect(&old), "retired adapter cannot remain healthy");
    let next_login = login.account.reconnect(&login).expect("external worker auth renewal");
    let mut next = super::SyncClient::connect_with_hints(next_login, root, hints).expect("replacement while retired adapter is retained");
    assert_eq!((next.connid, next.ops), original_ids);
    assert!(next.pull_changes(feed.epoch, feed.head, false).expect("external worker replacement pull").is_some());
    println!("readonly external worker replacement: passed");
}

#[test]
fn live_026_saved_account_scoped_transfer_and_interruption() {
    if std::env::var("FNSYNC_026_TRANSFER_PROBE").as_deref() != Ok("1") { return; }
    use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
    let (_, _, accounts) = crate::session::load_saved();
    let login = super::AccountAuth::for_account(accounts.first().expect("saved account")).login().unwrap();
    let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let evidence = std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    let name = format!("fnsync-026-verify-{}", super::uuid().unwrap());
    let child = format!("{root}/{name}");
    let evidence = evidence.join(&name);
    std::fs::create_dir_all(&evidence).unwrap();
    std::fs::write(evidence.join("nas-path.txt"), &child).unwrap();
    let mut parent = super::SyncClient::connect(login.clone(), root.clone()).unwrap();
    parent.mkdir_new(&child).expect("create unique verification child");
    let dir = parent.list_at(&root).unwrap().into_iter().find(|f| f.name == name).unwrap().directory_entry(name);
    let mut client = super::SyncClient::connect(login, child.clone()).unwrap();
    let path = format!("{child}/payload.bin");
    let length = 1024 * 1024;
    let generate = |mut state: u64| -> Vec<u8> { (0..length).map(|_| { state ^= state << 13; state ^= state >> 7; state ^= state << 17; state as u8 }).collect() };
    let original = generate(0x739ae2);
    let replacement = generate(0x837f123);
    let source = evidence.join("original.bin");
    let update = evidence.join("replacement.bin");
    std::fs::write(&source, &original).unwrap();
    std::fs::write(&update, &replacement).unwrap();
    let cancel = Arc::new(crate::traffic::Cancellation::default());
    crate::traffic::bind(cancel.clone());
    let result = (|| -> Result<(), String> {
        let first = client.upload_from(&path, &source, 1, None)?;
        println!("native new upload wire_bytes={} delta={}", first.wire_bytes, first.delta);
        let stamp = client.file_stamp(&path, length as u64)?;
        println!("native stamp has server revision={}", stamp.server_revision.is_some());
        let offset = 333333;
        let range = client.read_range(&path, &stamp, offset as u64, 65536).map_err(|e| format!("range: {e:?}"))?;
        if range != original[offset..offset+65536] { return Err("native Range content mismatch".into()); }
        let output = evidence.join("download.bin");
        client.download_to(&path, None, &output)?;
        if std::fs::read(output).unwrap() != original { return Err("native full download mismatch".into()); }
        let mut remote = crate::sync::nas_remote::NasRemote::new(
            super::SyncClient::connect(client.login.clone(), child.clone())?, Default::default());
        let recovery_dir = evidence.join("durable");
        let recovered = evidence.join("resumed-download.bin");
        let interrupt = cancel.clone();
        let interrupted_read = crate::traffic::download_progress(Arc::new(move |_| interrupt.pause()), ||
            crate::sync::download_resume::download(&mut remote, &stamp, &recovered, &recovery_dir));
        cancel.resume();
        if interrupted_read.is_ok() || recovered.exists() { return Err("download fixture did not preserve an unpublished partial file".into()); }
        if !crate::sync::download_resume::has_pending(&recovery_dir, &stamp.path) { return Err("native interrupted range download lost recovery record".into()); }
        drop(remote);
        let mut remote = crate::sync::nas_remote::NasRemote::new(
            super::SyncClient::connect(client.login.clone(), child.clone())?, Default::default());
        let recovered_stats = crate::sync::download_resume::download(&mut remote, &stamp, &recovered, &recovery_dir)?
            .ok_or("native durable download unsupported")?;
        if recovered_stats.wire_bytes != length as u64 - 262144 || std::fs::read(&recovered).unwrap() != original {
            return Err("native download restart did not resume the verified prefix".into());
        }
        println!("native durable download restarted with new adapter: wire_bytes={} saved=262144", recovered_stats.wire_bytes);
        let sent = Arc::new(AtomicU64::new(0));
        let meter = sent.clone();
        let interrupt = cancel.clone();
        let interrupted = crate::traffic::upload_metrics(Arc::new(move |event| {
            if let crate::traffic::UploadEvent::Sent(n) = event {
                if meter.fetch_add(n, Ordering::Relaxed) + n >= 65536 { interrupt.pause(); }
            }
        }), || client.upload_from(&path, &update, 2, Some(&stamp)));
        cancel.resume();
        println!("native interrupted upload bytes={} error={:?}", sent.load(Ordering::Relaxed), interrupted.as_ref().err());
        if interrupted.is_ok() { return Err("fixture did not interrupt the upload".into()); }
        if client.file_stamp(&path, length as u64)? != stamp { return Err("interrupted update changed published NAS stamp".into()); }
        let old_range = client.read_range(&path, &stamp, 0, 65536).map_err(|e| format!("post-interruption range: {e:?}"))?;
        if old_range != original[..65536] { return Err("interrupted update changed published NAS content".into()); }
        let resumed = client.upload_from(&path, &update, 2, Some(&stamp))?;
        println!("native retry wire_bytes={} full_body={} delta={} saved={}", resumed.wire_bytes, length, resumed.delta, length as u64 - resumed.wire_bytes);
        let output = evidence.join("updated-download.bin");
        client.download_to(&path, None, &output)?;
        if std::fs::read(output).unwrap() != replacement { return Err("native retried upload/download content mismatch".into()); }
        println!("native Range/full download/interrupted update/retry content checks passed");
        Ok(())
    })();
    cancel.resume();
    let cleanup = (|| -> Result<(), String> {
        let entries = client.login.list(&child)?;
        if entries.iter().any(|f| f.name != "payload.bin" || f.is_dir) { return Err("unexpected entry or retained publication lock; leave child for inspection".into()); }
        if entries.iter().any(|f| f.name == "payload.bin") {
            let current = client.file_stamp(&path, length as u64)?;
            client.remove(&path, &current)?;
        }
        if !client.login.list(&child)?.is_empty() { return Err("verification directory is not empty".into()); }
        parent.remove(&child, &dir)?;
        if parent.login.list(&root)?.iter().any(|f| format!("{root}/{}", f.name) == child) { return Err("verification child still exists after cleanup".into()); }
        Ok(())
    })();
    println!("scoped native cleanup: {cleanup:?}; local originals retained");
    result.unwrap();
    cleanup.unwrap();
}

#[test]
fn alignment_event_blackhole_expires_without_any_http_request() {
    use super::SyncClient;
    use std::time::Instant;
    let listener=TcpListener::bind("127.0.0.1:0").unwrap(); listener.set_nonblocking(true).unwrap();
    let target=Target { host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false };
    let (finished,done)=std::sync::mpsc::channel();
    let server=std::thread::spawn(move || {
        let control=serve_task_control(accept(&listener));
        let mut event=accept(&listener); sync_watch(&mut event);
        // Keep TCP open but deliberately never answer a heartbeat.
        done.recv_timeout(Duration::from_secs(30)).unwrap();
        drop(event); control.join().unwrap();
    });
    let login=LoginSession::login_password(target,"fixture","fixture").unwrap();
    let client=SyncClient::connect(login,"/share".into()).unwrap();
    let deadline=Instant::now()+Duration::from_secs(23);
    while !client.needs_reconnect() && Instant::now()<deadline {std::thread::sleep(Duration::from_millis(20));}
    let expired=client.needs_reconnect(); drop(client); finished.send(()).unwrap(); server.join().unwrap();
    assert!(expired,"a silent event channel remained healthy indefinitely");
}

#[test]
fn alignment_registration_retries_rejected_optional_modes_with_same_identity() {
    use super::{SyncClient,ChangeHints};
    use std::time::Instant;
    for status in [400,406,426,501] {
        let listener=TcpListener::bind("127.0.0.1:0").unwrap(); listener.set_nonblocking(true).unwrap();
        let target=Target {host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
        let (tx,rx)=std::sync::mpsc::channel();
        let server=std::thread::spawn(move || {
            let control=serve_task_control(accept(&listener));
            let mut first=accept(&listener);let mut head=Vec::new();
            while !head.ends_with(b"\r\n\r\n"){let mut byte=[0];first.read_exact(&mut byte).unwrap();head.push(byte[0]);}
            let first_head=String::from_utf8(head).unwrap();
            assert!(first_head.contains("x-event-mode: pull-v1\r\n") && first_head.contains("x-session-mode: detached-v1\r\n"));
            write!(first,"HTTP/1.1 {status} Unsupported\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();drop(first);
            let deadline=Instant::now()+Duration::from_secs(2);let mut next=None;
            while Instant::now()<deadline {if let Ok((socket,_))=listener.accept(){next=Some(socket);break;}std::thread::sleep(Duration::from_millis(5));}
            let fallback=next.map(|mut socket| {
                socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
                let mut peek=[0;8192];let n=socket.peek(&mut peek).unwrap();let headers=String::from_utf8_lossy(&peek[..n]).into_owned();
                assert!(!headers.contains("x-event-mode:") && !headers.contains("x-session-mode:"));
                for key in ["x-connid","x-device-id","x-username"] {
                    let value=|head:&str|head.lines().find_map(|line|line.strip_prefix(&format!("{key}: "))).unwrap().to_owned();
                    assert_eq!(value(&headers),value(&first_head));
                }
                sync_watch(&mut socket);true
            }).unwrap_or(false);
            tx.send(fallback).unwrap();control.join().unwrap();
        });
        let login=LoginSession::login_password(target,"fixture","fixture").unwrap();
        let result=SyncClient::connect_task(login,"/share".into(),ChangeHints::default(),crate::model::Mode::DownloadOnly,None);
        let succeeded=result.is_ok();drop(result);let retried=rx.recv_timeout(Duration::from_secs(5)).unwrap();server.join().unwrap();
        assert!(succeeded && retried,"HTTP {status} rejected optional modes without a legacy retry");
    }
}

#[test]
fn alignment_registration_does_not_retry_authorization_or_server_failures() {
    use super::SyncClient;
    use std::time::Instant;
    for status in [401,403,404,409,500,503] {
        let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();
        let target=Target {host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
        let server=std::thread::spawn(move || {
            let control=serve_task_control(accept(&listener));let mut event=accept(&listener);
            let mut head=Vec::new();while !head.ends_with(b"\r\n\r\n"){let mut byte=[0];event.read_exact(&mut byte).unwrap();head.push(byte[0]);}
            write!(event,"HTTP/1.1 {status} Rejected\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();drop(event);
            let deadline=Instant::now()+Duration::from_millis(150);let mut retries=0;
            while Instant::now()<deadline {if listener.accept().is_ok(){retries+=1;}std::thread::sleep(Duration::from_millis(5));}
            control.join().unwrap();retries
        });
        let login=LoginSession::login_password(target,"fixture","fixture").unwrap();
        assert!(SyncClient::connect(login,"/share".into()).is_err());assert_eq!(server.join().unwrap(),0,"HTTP {status} was retried");
    }
}
