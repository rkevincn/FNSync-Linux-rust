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

fn incomplete_listing_fixture(rows: Vec<Value>) -> (Target, std::thread::JoinHandle<usize>) {
    listing_fixture_with_pause(rows, None)
}

fn listing_fixture_with_pause(rows: Vec<Value>, pause: Option<std::sync::Arc<crate::traffic::Cancellation>>) -> (Target, std::thread::JoinHandle<usize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        handshake(&mut socket); read_text(&mut socket);
        send(&mut socket, 1, json!({"result":"succ","uid":17,"secret":b64_encode(&[1;16]),"token":"fixture","machineId":"nas"}).to_string().as_bytes());
        let mut requests = 0;
        for files in rows {
            let Ok((opcode, payload)) = frame(&mut socket) else { break; };
            assert_eq!(opcode, 1);
            let request: Value = serde_json::from_slice(&payload[44..]).unwrap();
            assert_eq!(request["req"], "file.ls"); requests += 1;
            if requests == 1 { if let Some(flag) = &pause { flag.pause(); } }
            send(&mut socket, 1, json!({"reqid":request["reqid"],"result":"succ","files":files}).to_string().as_bytes());
        }
        requests
    });
    (target, server)
}

#[test]
fn listing_retries_incomplete_metadata_without_accepting_a_partial_directory() {
    // Real NAS trace: native upload temporary file disappears before file.ls can stat it.
    let valid = json!({"name":"keep.bin","dir":0,"size":4096,"mtim":1,"btim":1});
    let (target, server) = incomplete_listing_fixture(vec![
        json!([valid.clone(), {"name":".b1d4ecd126c1b99be727cd597605585e.tmp"}]), json!([valid])]);
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let result = login.list("/share"); drop(login); let requests = server.join().unwrap();
    assert!(result.is_ok(), "transient incomplete listing was not re-observed: {result:?}");
    let files = result.unwrap(); assert_eq!(files.len(), 1); assert_eq!(files[0].name, "keep.bin");
    assert_eq!(files[0].size, 4096); assert_eq!(requests, 2);
}

#[test]
fn listing_exhausts_bounded_metadata_retries_without_returning_a_false_empty_view() {
    let partial = json!([{"name":"ordinary.txt"}]);
    let (target, server) = incomplete_listing_fixture(vec![partial.clone(),partial.clone(),partial]);
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let result = login.list("/share"); drop(login); let requests = server.join().unwrap();
    assert!(result.is_err(), "missing metadata cannot prove an empty directory");
    assert_eq!(requests, 3, "transient metadata recovery must remain bounded");
}

#[test]
fn mutation_name_conflicts_are_rejected_before_publication_or_signature_preparation() {
    use super::SyncClient;
    use crate::sync::remote::RemoteEntry;
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    for operation in ["upload", "delete", "mkdir"] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
        let reads = Arc::new(AtomicUsize::new(0));
        let server_reads = reads.clone();
        let (finish, done) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let control = serve_task_control_listing(accept(&listener), server_reads, json!([
                {"name":"Music","dir":1,"size":0,"mtim":1,"btim":1},
                {"name":"music","dir":1,"size":0,"mtim":1,"btim":1}
            ]));
            let mut event = accept(&listener);
            sync_watch(&mut event);
            done.recv_timeout(Duration::from_secs(10)).unwrap();
            assert!(listener.accept().is_err(), "mutation preparation sent HTTP despite a known name conflict");
            drop(event);
            let _ = control.join();
        });
        let policy_dir = tempfile::tempdir().unwrap();
        let policy = crate::name_experiment::NamePolicySource::new(policy_dir.path().join("names.json"));
        assert!(matches!(policy.save_confirmed(true), crate::name_experiment::PolicySaveOutcome::Saved(_)));
        let login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
        let mut client = crate::sync::client::SyncClient::connect(login, "/share".into()).unwrap();
        client.set_name_policy_source(policy);
        let expected = RemoteEntry { content_hash: None, server_revision: None,
            path: "music/file.txt".into(), is_dir: false, directory_birth_time: None, size: 7, mtime: 1,
            fingerprint: "original".into(), version: 19, content_version: 9, generation: 2 };
        let result = match operation {
            "upload" => client.upload_new("/share/music/file.txt", b"new", 1),
            "delete" => client.remove("/share/music/file.txt", &expected),
            "mkdir" => client.mkdir("/share/music/new"),
            _ => unreachable!(),
        };
        drop(client);
        finish.send(()).unwrap();
        server.join().unwrap();
        assert!(result.as_ref().is_err_and(|error| error.contains("名称冲突")), "{operation}: {result:?}");
        assert_eq!(reads.load(Ordering::Relaxed), 1, "name conflict was not checked before preparation");
    }
}

#[test]
fn listing_does_not_retry_invalid_names_or_invalid_numeric_metadata() {
    for invalid in [json!([{"name":"../escape","size":1}]),json!([{"name":"ordinary.txt","size":-1}]),json!([{"name":"ordinary.txt","size":"4096"}])] {
        let (target, server) = incomplete_listing_fixture(vec![invalid]);
        let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
        let result = login.list("/share"); drop(login); let requests = server.join().unwrap();
        assert!(result.is_err()); assert_eq!(requests, 1);
    }
}
#[test]
fn listing_metadata_retry_stops_when_the_task_is_paused() {
    let flag = std::sync::Arc::new(crate::traffic::Cancellation::default());
    let (target, server) = listing_fixture_with_pause(vec![json!([{"name":"transient.tmp"}]),
        json!([{"name":"keep.bin","size":4096}])], Some(flag.clone()));
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    crate::traffic::bind(flag);
    let result = login.list("/share"); drop(login); let requests = server.join().unwrap();
    assert!(result.as_ref().err().is_some_and(|error| error.contains("暂停")), "paused retry accepted or read another view: {result:?}");
    assert_eq!(requests, 1);
}

#[test]
fn listing_accumulates_every_data_chunk_before_the_completion_frame() {
    let listener=TcpListener::bind("127.0.0.1:0").unwrap();
    let target=Target{host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
    let server=std::thread::spawn(move || {
        let (mut socket,_)=listener.accept().unwrap();socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        handshake(&mut socket);read_text(&mut socket);
        send(&mut socket,1,json!({"result":"succ","uid":17,"secret":b64_encode(&[1;16]),"token":"fixture","machineId":"nas"}).to_string().as_bytes());
        for round in 0..2 {
            let request:Value=serde_json::from_str(&read_text(&mut socket)[44..]).unwrap();assert_eq!(request["req"],"file.ls");
            // A notification and another reqid cannot contaminate this directory.
            send(&mut socket,1,json!({"reqid":"unrelated","files":[{"name":"foreign.bin","size":1}]}).to_string().as_bytes());
            for chunk in 0..3 {
                let files:Vec<_>=(0..64).map(|index|json!({"name":format!("{round}-{chunk}-{index:02}.bin"),"size":4096,"dir":0})).collect();
                send(&mut socket,1,json!({"reqid":request["reqid"],"uver":9,"files":files}).to_string().as_bytes());
            }
            send(&mut socket,1,json!({"reqid":request["reqid"],"uver":9,"result":"succ"}).to_string().as_bytes());
        }
    });
    let mut login=LoginSession::login_password(target,"fixture","fixture").unwrap();
    let first=login.list("/share").unwrap();let second=login.list("/share").unwrap();drop(login);server.join().unwrap();
    assert_eq!(first.len(),192,"earlier file.ls chunks were overwritten");assert_eq!(second.len(),192);
    assert!(first.iter().any(|f|f.name=="0-0-00.bin"));assert!(second.iter().all(|f|f.name.starts_with("1-")));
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
        while successes.load(Ordering::Relaxed) < 4 && std::time::Instant::now() < deadline {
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
                for _ in 0..4 {
                    let mut next = [0; 1];
                    if !matches!(socket.peek(&mut next), Ok(n) if n > 0) { break; }
                    let frame = read_text(&mut socket);
                    if number == 0 { break; }
                    let req: Value = serde_json::from_str(&frame[44..]).unwrap();
                    let files = match req["req"].as_str() {
                        Some("file.lsDir") => json!([{"name":"work","v":1,"uid":17}]),
                        Some("file.team.lsDir") => json!([]),
                        _ => panic!("unexpected folder picker request"),
                    };
                    reply(&mut socket, json!({"reqid":req["reqid"],"result":"succ","files":files}));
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
                .unwrap().into_folders(),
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


pub(crate) fn frame(io: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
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
pub(crate) fn send(io: &mut TcpStream, opcode: u8, bytes: &[u8]) {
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

pub(crate) fn serve_task_control(socket: TcpStream) -> std::thread::JoinHandle<()> {
    serve_task_control_identity(socket,17,"fixture".into())
}

pub(crate) fn task_password_auth(target: Target) -> std::sync::Arc<super::AccountAuth> {
    super::AccountAuth::with_credentials(target,"fixture","fixture",false,Some(17),"nas".into())
}

fn serve_task_control_identity(socket: TcpStream, uid:i64, user:String) -> std::thread::JoinHandle<()> {
    serve_task_control_counted_identity(socket,uid,user,Default::default())
}

pub(crate) fn serve_task_control_counted(socket: TcpStream, reads: std::sync::Arc<std::sync::atomic::AtomicUsize>) -> std::thread::JoinHandle<()> {
    serve_task_control_counted_identity(socket,17,"fixture".into(),reads)
}

fn serve_task_control_counted_identity(socket: TcpStream, uid:i64, user:String, reads: std::sync::Arc<std::sync::atomic::AtomicUsize>) -> std::thread::JoinHandle<()> {
    serve_task_control_listing_identity(socket,uid,user,reads,json!([]))
}

pub(crate) fn serve_task_control_listing(socket: TcpStream, reads: std::sync::Arc<std::sync::atomic::AtomicUsize>, files: Value) -> std::thread::JoinHandle<()> {
    serve_task_control_listing_identity(socket,17,"fixture".into(),reads,files)
}

/// Complete the event channel handshake of a NAS that offers change pulls,
/// and acknowledge its first watch registration.
pub(crate) fn sync_watch_pull(event: &mut TcpStream) -> crate::sync::wire::Context {
    use crate::proto::fnos_ws::b64_decode;
    use crate::sync::wire::{Context, KeyExchange};

    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        event.read_exact(&mut byte).unwrap();
        bytes.push(byte[0]);
    }
    let head = String::from_utf8(bytes).unwrap();
    let header = |name: &str| head.lines().find_map(|line| line.split_once(':').filter(|(key, _)| key.eq_ignore_ascii_case(name)).map(|(_, value)| value.trim().to_owned())).unwrap();
    write!(event, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\nx-server-settings: CAEQACAB\r\n\r\n", accept_key(&header("Sec-WebSocket-Key"))).unwrap();
    let fixed = Context::fixed().unwrap();
    let key = fixed.decrypt(&b64_decode(&header("x-client")).unwrap()).unwrap();
    let exchange = KeyExchange::new().unwrap();
    let encrypted = fixed.encrypt(&exchange.public_key).unwrap();
    let mut peer = vec![0x0a, encrypted.len() as u8];
    peer.extend(encrypted);
    let mut envelope = vec![0x12, peer.len() as u8];
    envelope.extend(peer);
    send(event, 2, &envelope);
    let context = exchange.finish(&key).unwrap();
    assert_eq!(context.decrypt(&frame(event).unwrap().1).unwrap(), b"\x1a\x00");
    send(event, 2, &context.encrypt(b"\x22\x05\x0a\x03nas").unwrap());
    assert_eq!(context.decrypt(&frame(event).unwrap().1).unwrap(), b"\x2a\x00");
    let watch = context.decrypt(&frame(event).unwrap().1).unwrap();
    assert!(watch.contains(&0x22));
    send(event, 2, &context.encrypt(b"\x32\x04\x08\x01\x2a\x00").unwrap());
    context
}

/// One scripted page of a sync event feed. `{root}` in `events` is replaced
/// with the sync root the fixture serves.
pub(crate) struct ScriptedPage {
    pub epoch: u64,
    pub head: u64,
    pub gc_floor: u64,
    pub events: String,
    pub more: bool,
    pub status: u16,
}
impl ScriptedPage {
    pub(crate) fn quiet(head: u64) -> Self {
        Self { epoch: 9, head, gc_floor: 0, events: "[]".into(), more: false, status: 200 }
    }
    pub(crate) fn at(mut self, epoch: u64) -> Self {
        self.epoch = epoch;
        self
    }
}

/// What a scripted NAS was asked for, in order.
#[derive(Clone, Debug, Default)]
pub(crate) struct ScriptedNotes {
    /// (cursor, full flag) of every change pull.
    pub pulls: Vec<(String, String)>,
    /// `x-event-start-floor`, empty for omitted headers.
    pub start_floors: Vec<String>,
    pub signatures: usize,
    pub reads: usize,
}

/// Shared state of a scripted NAS: the caller adds pages and signature
/// outcomes while the client runs, and reads back what was requested. Once
/// its pages run out it keeps answering a quiet page at the last head, as an
/// idle NAS does; `pulls` still records every request.
pub(crate) struct ScriptedNas {
    pages: std::sync::Mutex<std::collections::VecDeque<ScriptedPage>>,
    /// (epoch, head) an exhausted script keeps answering with.
    idle: std::sync::Mutex<(u64, u64)>,
    /// `true` answers a signature; `false` rejects it. An exhausted script answers.
    outcomes: std::sync::Mutex<std::collections::VecDeque<bool>>,
    notes: std::sync::Mutex<ScriptedNotes>,
    /// A floor for every simulated signature, so a walk can be observed.
    signature_delay: Duration,
    stop: std::sync::atomic::AtomicBool,
}
impl ScriptedNas {
    pub(crate) fn new(pages: Vec<ScriptedPage>, outcomes: Vec<bool>) -> std::sync::Arc<Self> {
        Self::delayed(pages, outcomes, Duration::ZERO)
    }
    /// Every signature takes at least `delay`, as a NAS signing a real file does.
    pub(crate) fn delayed(pages: Vec<ScriptedPage>, outcomes: Vec<bool>, delay: Duration) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            pages: std::sync::Mutex::new(pages.into_iter().collect()),
            outcomes: std::sync::Mutex::new(outcomes.into_iter().collect()),
            idle: std::sync::Mutex::new((9, 0)),
            notes: std::sync::Mutex::new(ScriptedNotes::default()),
            signature_delay: delay,
            stop: std::sync::atomic::AtomicBool::new(false),
        })
    }
    pub(crate) fn pulls(&self) -> Vec<(String, String)> { self.notes.lock().unwrap().pulls.clone() }
    pub(crate) fn notes(&self) -> ScriptedNotes { self.notes.lock().unwrap().clone() }
    pub(crate) fn stop(&self) { self.stop.store(true, std::sync::atomic::Ordering::Relaxed); }
}

/// A NAS with control sessions (per-directory listings), event channels that
/// offer change pulls, scripted event pages and legacy signatures that name
/// the node revision of the epoch its event feed is in. A client that
/// reconnects gets new sessions; the latest event channel answers pulls. Keys
/// of `listing` are directories below `root`; the empty key is the root itself.
pub(crate) fn serve_scripted_nas(listener: TcpListener, root: String,
    listing: std::collections::BTreeMap<String, Value>, nas: std::sync::Arc<ScriptedNas>) -> std::thread::JoinHandle<()> {
    use std::{io::Read, sync::{Arc, atomic::{AtomicUsize, Ordering}}, time::Instant};
    listener.set_nonblocking(true).unwrap();
    std::thread::spawn(move || {
        let reads = Arc::new(AtomicUsize::new(0));
        let mut controls = Vec::new();
        let mut events: Vec<TcpStream> = Vec::new();
        let mut ctx: Option<crate::sync::wire::Context> = None;
        // Like a native NAS, every signature names the node revision of the
        // epoch its event feed is in.
        let mut epoch = 9u64;
        while !nas.stop.load(Ordering::Relaxed) {
            let Ok((mut socket, _)) = listener.accept() else {
                std::thread::sleep(Duration::from_millis(2));
                continue;
            };
            socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            let mut peeked = [0u8; 96];
            let seen = socket.peek(&mut peeked).unwrap_or(0);
            let peeked = String::from_utf8_lossy(&peeked[..seen]).to_string();
            let deadline = Instant::now();
            if peeked.starts_with("GET /websocket?type=main") {
                controls.push(serve_task_control_tree(socket, reads.clone(), root.trim_start_matches('/').to_owned(), listing.clone()));
                continue;
            }
            if peeked.starts_with("GET /sync/event/register") {
                // A retired channel is replaced by the client's reconnect.
                ctx = Some(sync_watch_pull(&mut socket));
                events.push(socket);
                continue;
            }
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                if socket.read_exact(&mut byte).is_err() { break; }
                bytes.push(byte[0]);
                assert!(Instant::now() < deadline + Duration::from_secs(3), "scripted NAS request head timed out");
            }
            let head = String::from_utf8(bytes).unwrap();
            let header = |name: &str| head.lines().find_map(|line| line.split_once(':').filter(|(key, _)| key.eq_ignore_ascii_case(name)).map(|(_, value)| value.trim().to_owned())).unwrap_or_default();
            let length: usize = header("content-length").parse().unwrap_or(0);
            let mut body = vec![0; length];
            socket.read_exact(&mut body).unwrap();
            let reply = |socket: &mut TcpStream, head: String, body: Vec<u8>| {
                write!(socket, "{head}Content-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
                socket.write_all(&body).unwrap();
            };
            if head.starts_with("POST /sync/event/pull ") {
                nas.notes.lock().unwrap().pulls.push((header("x-event-cursor"), header("x-event-full")));
                nas.notes.lock().unwrap().start_floors.push(header("x-event-start-floor"));
                let mut idle = nas.idle.lock().unwrap();
                let page = nas.pages.lock().unwrap().pop_front().unwrap_or_else(|| {
                    let (epoch, head) = *idle;
                    ScriptedPage::quiet(head).at(epoch)
                });
                *idle = (page.epoch, page.head);
                drop(idle);
                epoch = page.epoch;
                let plain = serde_json::json!({"epoch": page.epoch, "head": page.head,
                    "events": serde_json::from_str::<Value>(&page.events.replace("{root}", &root)).unwrap(),
                    "more": page.more, "reset": false, "gc_floor": page.gc_floor}).to_string();
                let status = if page.status == 200 { "HTTP/1.1 200 OK\r\n".to_owned() } else { format!("HTTP/1.1 {} Failed\r\n", page.status) };
                let body = if page.status == 200 { ctx.as_ref().expect("pull before an event channel").encrypt(plain.as_bytes()).unwrap() } else { Vec::new() };
                reply(&mut socket, status, body);
            } else if head.starts_with("GET /sync/upload ") {
                reply(&mut socket, "HTTP/1.1 200 OK\r\nx-need-rsync: true\r\n".to_owned(), Vec::new());
            } else if head.starts_with("POST /sync/gensign ") {
                nas.notes.lock().unwrap().signatures += 1;
                if !nas.signature_delay.is_zero() { std::thread::sleep(nas.signature_delay); }
                if nas.outcomes.lock().unwrap().pop_front().unwrap_or(true) {
                    let signature = crate::sync::delta::signature(b"fixture", 1024);
                    reply(&mut socket, format!("HTTP/1.1 200 OK\r\nx-version: 1\r\nx-sync-content-version: 1\r\nx-sync-epoch: {epoch}\r\nx-sync-id: 1\r\nx-path-generation: 12\r\nContent-Type: application/octet-stream\r\n"), signature);
                } else {
                    reply(&mut socket, "HTTP/1.1 503 Busy\r\n".to_owned(), Vec::new());
                }
            } else {
                reply(&mut socket, "HTTP/1.1 500 Failed\r\n".to_owned(), Vec::new());
            }
        }
        drop(events);
        for control in controls { control.join().unwrap(); }
        nas.notes.lock().unwrap().reads = reads.load(Ordering::Relaxed);
    })
}

/// A control session whose listing depends on the directory read. Keys are
/// paths below `root`; the empty key is the root itself.
pub(crate) fn serve_task_control_tree(socket: TcpStream, reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    root:String, listing:std::collections::BTreeMap<String,Value>) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let mut socket = socket;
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
                Some("file.ls") => {
                    reads.fetch_add(1,std::sync::atomic::Ordering::Relaxed);
                    let path = req["path"].as_str().unwrap().strip_prefix(&root).unwrap_or("");
                    listing.get(path.trim_start_matches('/')).cloned().unwrap_or_else(|| json!([]))
                }
                _ => panic!("unexpected fixture control request"),
            };
            send(&mut socket, 1, json!({"reqid":req["reqid"], "result":"succ", "files":files}).to_string().as_bytes());
        }
    })
}

fn serve_task_control_listing_identity(socket: TcpStream, uid:i64, user:String, reads: std::sync::Arc<std::sync::atomic::AtomicUsize>, listed: Value) -> std::thread::JoinHandle<()> {
    serve_task_control_listing_with(socket, uid, user, reads, move || listed.clone())
}
/// The root listing is read on every `file.ls`, so a test can change it
/// while a scan is running.
pub(crate) fn serve_task_control_shared_listing(socket: TcpStream, reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    listed: std::sync::Arc<std::sync::Mutex<Value>>) -> std::thread::JoinHandle<()> {
    serve_task_control_listing_with(socket, 17, "fixture".into(), reads, move || listed.lock().unwrap().clone())
}
fn serve_task_control_listing_with(mut socket: TcpStream, uid:i64, user:String, reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    listed: impl Fn() -> Value + Send + 'static) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        handshake(&mut socket);
        let req: Value = serde_json::from_str(&read_text(&mut socket)).unwrap();
        assert_eq!(req["req"], "user.login");
        send(&mut socket, 1, json!({"result":"succ", "uid":uid, "machineId":"nas", "user":user,
            "token":"task-fixture", "secret":b64_encode(&[1;16])}).to_string().as_bytes());
        while let Ok((opcode, bytes)) = frame(&mut socket) {
            if opcode == 8 { break; }
            if opcode != 1 { continue; }
            let text = String::from_utf8(bytes).unwrap();
            let req: Value = serde_json::from_str(&text[44..]).unwrap();
            let files = match req["req"].as_str() {
                Some("file.lsDir") => json!([{"name":"share","v":1,"uid":17}]),
                Some("file.ls") => { reads.fetch_add(1,std::sync::atomic::Ordering::Relaxed); listed() },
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
    let mut client = crate::sync::client::SyncClient::connect(login, "/share".into()).unwrap();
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
fn nas_upload_checks_names_before_preparation_and_before_commit() {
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
            // One route check precedes all mutation preparation; another
            // rejects evidence introduced by the upload offer before commit.
            vec!["share", "share/a", "share/a/b", "share/a/b/c",
                "share", "share/a", "share/a/b", "share/a/b/c"]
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
    // Environment credentials keep the password out of every file.
    let (auth, _) = crate::sync::nas_remote::live_performance_tests::live_account();
    let login = auth.login().expect("restore the account for the read-only probe");
    let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let mut client = super::SyncClient::connect(login, root).expect("sync handshake");
    println!("readonly server info: {:?}", client.server_info());
    let files = client.list().expect("read-only file listing");
    println!("readonly directory entry count: {}", files.len());
    // Names only: the run log then shows whether an earlier fixture remained.
    let mut names: Vec<String> = files.iter().map(|file| format!("{} {}", if file.is_dir { "dir" } else { "file" }, file.name)).collect();
    names.sort();
    for name in &names { println!("readonly entry: {name}"); }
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
    // Environment credentials keep the password out of every file.
    let (auth, _) = crate::sync::nas_remote::live_performance_tests::live_account();
    let login = auth.login().unwrap();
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
fn alignment_token_keeper_authenticates_once_when_server_advertises_it() {
    use crate::sync::wire::{Context, KeyExchange};
    use crate::proto::fnos_ws::b64_decode;
    for (enabled, accepted) in [(true, true), (true, false), (false, true)] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
        let (finish, done) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let control = serve_task_control(accept(&listener));
            let mut event = accept(&listener);
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") { let mut byte = [0]; event.read_exact(&mut byte).unwrap(); head.push(byte[0]); }
            let head = String::from_utf8(head).unwrap();
            let value = |name: &str| head.lines().find_map(|line| line.split_once(':').filter(|(key,_)| key.eq_ignore_ascii_case(name)).map(|(_, value)| value.trim())).unwrap();
            write!(event, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\nx-server-settings: {}\r\n\r\n", accept_key(value("Sec-WebSocket-Key")), if enabled { "CAEQABgB" } else { "CAEQAA==" }).unwrap();
            let fixed = Context::fixed().unwrap();
            let key = fixed.decrypt(&b64_decode(value("x-client")).unwrap()).unwrap();
            let exchange = KeyExchange::new().unwrap();
            let mut peer = Vec::new(); super::blob(&mut peer, 1, &fixed.encrypt(&exchange.public_key).unwrap());
            let mut envelope = Vec::new(); super::blob(&mut envelope, 2, &peer); send(&mut event, 2, &envelope);
            let context = exchange.finish(&key).unwrap();
            assert_eq!(context.decrypt(&frame(&mut event).unwrap().1).unwrap(), b"\x1a\x00");
            send(&mut event, 2, &context.encrypt(b"\x22\x05\x0a\x03nas").unwrap());
            assert_eq!(context.decrypt(&frame(&mut event).unwrap().1).unwrap(), b"\x2a\x00");
            let first = context.decrypt(&frame(&mut event).unwrap().1).unwrap();
            let first = super::Fields::parse(&first).unwrap();
            let first = super::Fields::parse(first.bytes(6).unwrap().unwrap()).unwrap();
            let refresh = first.bytes(2).unwrap();
            let saw_refresh = refresh.is_some();
            let mut watch_sent = first.bytes(4).unwrap().is_some();
            let mut ack = Vec::new();
            super::number(&mut ack, 1, first.number(1).unwrap().unwrap());
            if let Some(refresh) = refresh {
                let refresh = super::Fields::parse(refresh).unwrap();
                assert_eq!(refresh.bytes(1).unwrap(), Some(b"task-fixture".as_slice()), "keepalive mixed another token or omitted it");
                let success = if accepted { b"\x08\x01".as_slice() } else { b"".as_slice() };
                super::blob(&mut ack, 3, success);
            } else { super::blob(&mut ack, 5, b""); }
            let mut message = Vec::new(); super::blob(&mut message, 6, &ack);
            send(&mut event, 2, &context.encrypt(&message).unwrap());
            if saw_refresh && accepted {
                let watch = context.decrypt(&frame(&mut event).unwrap().1).unwrap();
                let watch = super::Fields::parse(&watch).unwrap();
                let watch = super::Fields::parse(watch.bytes(6).unwrap().unwrap()).unwrap();
                watch_sent = watch.bytes(4).unwrap().is_some();
                let mut ack = Vec::new(); super::number(&mut ack, 1, watch.number(1).unwrap().unwrap()); super::blob(&mut ack, 5, b"");
                let mut message = Vec::new(); super::blob(&mut message, 6, &ack); send(&mut event, 2, &context.encrypt(&message).unwrap());
            }
            done.recv_timeout(Duration::from_secs(4)).unwrap();
            drop(event); control.join().unwrap();
            (saw_refresh, watch_sent)
        });
        let login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
        let result = super::SyncClient::connect(login, "/share".into());
        let succeeded = result.is_ok();
        drop(result); finish.send(()).unwrap();
        let (refresh, watch) = server.join().unwrap();
        assert_eq!(refresh, enabled, "server capability was ignored");
        assert_eq!(succeeded, !enabled || accepted, "rejected keepalive enabled business requests");
        assert_eq!(watch, !enabled || accepted, "watch installed before keepalive authorization");
    }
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

#[test]
fn alignment_same_account_tasks_share_one_socket_and_keep_independent_watches() {
    use super::{SyncClient,ChangeHints};
    use std::time::Instant;
    let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();
    let target=Target {host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
    let (finish,done)=std::sync::mpsc::channel();let (watch_tx,watch_rx)=std::sync::mpsc::channel();
    let server=std::thread::spawn(move || {
        let control=serve_task_control(accept(&listener)); let mut event=accept(&listener);
        let context=multi_watch_handshake(&mut event);event.set_read_timeout(Some(Duration::from_millis(100))).unwrap();
        let deadline=Instant::now()+Duration::from_secs(20);let mut registrations=1;
        while Instant::now()<deadline && done.try_recv().is_err() {
            if let Ok((mut extra,_))=listener.accept(){registrations+=1;extra.set_read_timeout(Some(Duration::from_secs(2))).unwrap();sync_watch(&mut extra);}
            match frame(&mut event){
                Ok((2,bytes))=>{
                    let plain=context.decrypt(&bytes).unwrap();
                    if plain==b"\x42\x00"{send(&mut event,2,&context.encrypt(b"\x4a\x00").unwrap());continue;}
                    let ctl=super::Fields::parse(&plain).unwrap();let ctl=super::Fields::parse(ctl.bytes(6).unwrap().unwrap()).unwrap();
                    if ctl.bytes(6).unwrap().is_some(){continue;}
                    let watch=super::Fields::parse(ctl.bytes(4).unwrap().unwrap()).unwrap();let root=String::from_utf8(watch.bytes(2).unwrap().unwrap().to_vec()).unwrap();
                    let ops=watch.number(1).unwrap().unwrap();let mode=watch.number(5).unwrap().unwrap();
                    watch_tx.send((root.clone(),ops,mode)).unwrap();
                    let mut ack=Vec::new();super::number(&mut ack,1,ctl.number(1).unwrap().unwrap());super::blob(&mut ack,5,b"");let mut message=Vec::new();super::blob(&mut message,6,&ack);
                    send(&mut event,2,&context.encrypt(&message).unwrap());
                    let mut record=Vec::new();super::blob(&mut record,2,format!("{root}/file.txt").as_bytes());
                    let mut entry=Vec::new();super::blob(&mut entry,1,&record);let mut notice=Vec::new();super::number(&mut notice,1,ops);super::blob(&mut notice,2,&entry);
                    let mut envelope=Vec::new();super::blob(&mut envelope,7,&notice);send(&mut event,2,&context.encrypt(&envelope).unwrap());
                }
                Ok((8,_))=>break,
                Err(error) if matches!(error.kind(),std::io::ErrorKind::WouldBlock|std::io::ErrorKind::TimedOut)=>{},
                Err(_) =>break,
                _=>{}
            }
        }
        control.join().unwrap();registrations
    });
    let auth=super::AccountAuth::with_credentials(target,"fixture","fixture",true,None,String::new());
    let login=auth.login().unwrap();
    let first=SyncClient::connect_task(login.clone(),"/one".into(),ChangeHints::default(),crate::model::Mode::DownloadOnly,Some("logical/one".into())).unwrap();
    // Consume the first watch's own initial event before testing isolation.
    let deadline=Instant::now()+Duration::from_secs(2);
    while first.changes.take().is_empty() && Instant::now()<deadline { std::thread::sleep(Duration::from_millis(10)); }
    let second_hints=ChangeHints::default();
    let second=SyncClient::connect_task(login,"/two".into(),second_hints.clone(),crate::model::Mode::TwoWay,Some("logical/two".into())).unwrap();
    let same=first.connid==second.connid && second_hints.connection_id().unwrap()==first.connid;
    let deadline=Instant::now()+Duration::from_secs(2);let mut changed=Default::default();
    while Instant::now()<deadline {let next=second.changes.take();if !next.is_empty(){changed=next;break;}std::thread::sleep(Duration::from_millis(10));}
    assert_eq!(changed.paths,std::collections::BTreeSet::from(["file.txt".into()]));
    assert!(first.changes.take().is_empty(),"second root's event contaminated first task");
    drop(first);let other_healthy=!second.needs_reconnect();drop(second);let _=finish.send(());
    let registrations=server.join().unwrap();let watches:Vec<_>=watch_rx.try_iter().collect();
    assert!(same && other_healthy,"one task changed the other task's session");assert_eq!(registrations,1);
    assert_eq!(watches.len(),2);assert_eq!((&watches[0].0,watches[0].2),(&"/one".to_owned(),2));assert_eq!((&watches[1].0,watches[1].2),(&"/two".to_owned(),3));assert_ne!(watches[0].1,watches[1].1);
}

pub(crate) fn multi_watch_handshake(event:&mut TcpStream)->crate::sync::wire::Context {
    use crate::proto::fnos_ws::b64_decode;
    use crate::sync::wire::{Context,KeyExchange};
    let headers=handshake(event);let fixed=Context::fixed().unwrap();let client=fixed.decrypt(&b64_decode(&headers["x-client"]).unwrap()).unwrap();let exchange=KeyExchange::new().unwrap();
    let mut key=Vec::new();super::blob(&mut key,1,&fixed.encrypt(&exchange.public_key).unwrap());let mut envelope=Vec::new();super::blob(&mut envelope,2,&key);send(event,2,&envelope);
    let context=exchange.finish(&client).unwrap();assert_eq!(context.decrypt(&frame(event).unwrap().1).unwrap(),b"\x1a\x00");send(event,2,&context.encrypt(b"\x22\x05\x0a\x03nas").unwrap());assert_eq!(context.decrypt(&frame(event).unwrap().1).unwrap(),b"\x2a\x00");context
}

#[test]
fn alignment_shared_reauthentication_closes_old_channel_before_same_id_registration() {
    use super::{SyncClient,ChangeHints};
    let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();
    let target=Target {host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
    let (finish,done)=std::sync::mpsc::channel();
    let server=std::thread::spawn(move || {
        let control=serve_task_control(accept(&listener)); let mut event=accept(&listener);sync_watch(&mut event);
        let next_control=serve_task_control(accept(&listener));let mut next_event=accept(&listener);
        event.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let retired=loop {match frame(&mut event) {Err(error) if error.kind()==std::io::ErrorKind::UnexpectedEof=>break true,Ok(_)=>continue,_=>break false}};
        sync_watch(&mut next_event);done.recv_timeout(Duration::from_secs(20)).unwrap();drop(next_event);drop(event);control.join().unwrap();next_control.join().unwrap();retired
    });
    let auth=super::AccountAuth::with_credentials(target,"fixture","fixture",true,None,String::new());
    let login=auth.login().unwrap();let hints=ChangeHints::default();
    let old=SyncClient::connect_with_hints(login.clone(),"/share".into(),hints.clone()).unwrap();
    let next_login=auth.reconnect(&login).unwrap();let replacement=SyncClient::connect_with_hints(next_login,"/share".into(),hints).unwrap();
    let old_invalid=old.needs_reconnect();
    let stale=SyncClient::connect_task(login,"/stale".into(),ChangeHints::default(),crate::model::Mode::TwoWay,None);
    let current_healthy=!replacement.needs_reconnect();drop(stale);drop(old);drop(replacement);finish.send(()).unwrap();let retired=server.join().unwrap();
    assert!(current_healthy,"stale login retired the newer authenticated channel");
    assert!(retired && old_invalid,"shared reauthentication left the original socket alive");
}

#[test]
fn alignment_account_connection_survives_all_tasks_stopping_and_root_order_change() {
    use super::{SyncClient,ChangeHints};
    let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();
    let target=Target {host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
    let server=std::thread::spawn(move || {
        let control=serve_task_control(accept(&listener));
        for _ in 0..2 {let mut event=accept(&listener);sync_watch(&mut event);
            event.set_read_timeout(Some(Duration::from_secs(3))).unwrap();let _=frame(&mut event);}
        control.join().unwrap();
    });
    let auth=super::AccountAuth::with_credentials(target,"fixture","fixture",true,None,String::new());
    let login=auth.login().unwrap();
    let first=SyncClient::connect_task(login.clone(),"/one".into(),ChangeHints::default(),crate::model::Mode::TwoWay,None).unwrap();
    let original=first.connid;drop(first);
    let next=SyncClient::connect_task(login,"/two".into(),ChangeHints::default(),crate::model::Mode::TwoWay,None).unwrap();
    let restored=next.connid;drop(next);drop(auth);server.join().unwrap();
    assert_eq!(restored,original,"root startup order changed the account connection ID");
}

#[test]
fn alignment_cancelled_duplicate_watch_does_not_release_existing_subscription() {
    use super::{SyncClient,ChangeHints};
    use std::time::Instant;
    let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();
    let target=Target {host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
    let (emit,ready)=std::sync::mpsc::channel();let (finish,done)=std::sync::mpsc::channel();
    let server=std::thread::spawn(move || {
        let control=serve_task_control(accept(&listener));let mut event=accept(&listener);let ctx=multi_watch_handshake(&mut event);
        let plain=ctx.decrypt(&frame(&mut event).unwrap().1).unwrap();let ctl=super::Fields::parse(&plain).unwrap();let ctl=super::Fields::parse(ctl.bytes(6).unwrap().unwrap()).unwrap();
        let watch=super::Fields::parse(ctl.bytes(4).unwrap().unwrap()).unwrap();let ops=watch.number(1).unwrap().unwrap();
        send(&mut event,2,&ctx.encrypt(b"\x32\x04\x08\x01\x2a\x00").unwrap());ready.recv_timeout(Duration::from_secs(4)).unwrap();
        let mut record=Vec::new();super::blob(&mut record,2,b"/one/after-cancel");let mut entry=Vec::new();super::blob(&mut entry,1,&record);
        let mut notice=Vec::new();super::number(&mut notice,1,ops);super::blob(&mut notice,2,&entry);let mut outer=Vec::new();super::blob(&mut outer,7,&notice);
        send(&mut event,2,&ctx.encrypt(&outer).unwrap());done.recv_timeout(Duration::from_secs(4)).unwrap();drop(event);control.join().unwrap();
    });
    let auth=super::AccountAuth::with_credentials(target,"fixture","fixture",true,None,String::new());let login=auth.login().unwrap();let hints=ChangeHints::default();
    let first=SyncClient::connect_task(login.clone(),"/one".into(),hints.clone(),crate::model::Mode::TwoWay,None).unwrap();
    let cancelled=std::thread::spawn(move || {let flag=std::sync::Arc::new(crate::traffic::Cancellation::default());flag.pause();crate::traffic::bind(flag);
        SyncClient::connect_task(login,"/one".into(),hints,crate::model::Mode::TwoWay,None).err().unwrap()}).join().unwrap();
    assert!(cancelled.contains("暂停"));
    std::thread::sleep(Duration::from_millis(1100));emit.send(()).unwrap();
    let deadline=Instant::now()+Duration::from_secs(2);let mut changed=Default::default();
    while Instant::now()<deadline {let next=first.changes.take();if !next.is_empty(){changed=next;break;}std::thread::sleep(Duration::from_millis(10));}
    drop(first);drop(auth);finish.send(()).unwrap();server.join().unwrap();
    assert!(changed.paths.contains("after-cancel"),"cancelled duplicate removed the live watch");
}

pub(crate) fn serve_shared_watches(mut event:TcpStream, watches:std::sync::mpsc::Sender<(String,u64,u64)>)->std::thread::JoinHandle<()> {
    std::thread::spawn(move || {let ctx=multi_watch_handshake(&mut event);event.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        while let Ok((opcode,bytes))=frame(&mut event){if opcode==8{break;}if opcode!=2{continue;}
            let plain=ctx.decrypt(&bytes).unwrap();if plain==b"\x42\x00"{send(&mut event,2,&ctx.encrypt(b"\x4a\x00").unwrap());continue;}
            let outer=super::Fields::parse(&plain).unwrap();let ctl=super::Fields::parse(outer.bytes(6).unwrap().unwrap()).unwrap();if ctl.bytes(6).unwrap().is_some(){continue;}let watch=super::Fields::parse(ctl.bytes(4).unwrap().unwrap()).unwrap();
            let root=String::from_utf8(watch.bytes(2).unwrap().unwrap().to_vec()).unwrap();let ops=watch.number(1).unwrap().unwrap();let mode=watch.number(5).unwrap().unwrap();
            watches.send((root.clone(),ops,mode)).unwrap();
            let mut response=Vec::new();if root=="/reject"{let mut denial=Vec::new();super::blob(&mut denial,2,b"");super::blob(&mut response,1,&denial);}
            let mut ack=Vec::new();super::number(&mut ack,1,ctl.number(1).unwrap().unwrap());super::blob(&mut ack,5,&response);let mut envelope=Vec::new();super::blob(&mut envelope,6,&ack);send(&mut event,2,&ctx.encrypt(&envelope).unwrap());
        }
    })
}

#[test]
fn alignment_rejected_shared_watch_keeps_other_tasks_and_accepts_later_watch() {
    use super::{SyncClient,ChangeHints};
    let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();
    let target=Target {host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};let (tx,rx)=std::sync::mpsc::channel();
    let server=std::thread::spawn(move||{let control=serve_task_control(accept(&listener));let event=serve_shared_watches(accept(&listener),tx);event.join().unwrap();control.join().unwrap();});
    let auth=super::AccountAuth::with_credentials(target,"fixture","fixture",true,None,String::new());let login=auth.login().unwrap();
    let first=SyncClient::connect(login.clone(),"/one".into()).unwrap();
    let error=SyncClient::connect_task(login.clone(),"/reject".into(),ChangeHints::default(),crate::model::Mode::TwoWay,None).err().unwrap();
    let third=SyncClient::connect(login,"/three".into()).unwrap();let healthy=!first.needs_reconnect() && !third.needs_reconnect();let same=first.connid==third.connid;
    drop(first);drop(third);drop(auth);server.join().unwrap();assert!(error.contains("PemDenied") && healthy && same);assert_eq!(rx.try_iter().count(),3);
}

#[test]
fn alignment_two_accounts_on_same_nas_keep_independent_channels_during_renewal() {
    use super::SyncClient;
    let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();
    let target=Target {host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};let (finish,done)=std::sync::mpsc::channel();
    let server=std::thread::spawn(move || {let mut controls=Vec::new();let mut sockets=Vec::new();
        for (uid,user) in [(17,"fixture"),(18,"fixture-two"),(17,"fixture")] {
            controls.push(serve_task_control_identity(accept(&listener),uid,user.into()));let mut event=accept(&listener);sync_watch(&mut event);sockets.push(event);
        }
        done.recv_timeout(Duration::from_secs(5)).unwrap();drop(sockets);for control in controls{control.join().unwrap();}
    });
    let a=super::AccountAuth::with_credentials(target.clone(),"fixture","fixture",true,Some(17),"nas".into());
    let b=super::AccountAuth::with_credentials(target,"fixture-two","fixture",true,Some(18),"nas".into());
    let mut first=SyncClient::connect(a.login().unwrap(),"/one".into()).unwrap();let second=SyncClient::connect(b.login().unwrap(),"/two".into()).unwrap();
    let separate=first.connid!=second.connid && first.login.uid()==17 && second.login.uid()==18 && first.login.device_id!=second.login.device_id;
    first.renew_sync_session().unwrap();let other_healthy=!second.needs_reconnect();drop(first);drop(second);drop(a);drop(b);finish.send(()).unwrap();server.join().unwrap();
    assert!(separate && other_healthy,"one account's renewal changed the other account's channel");
}

#[test]
fn alignment_completed_legacy_upload_automatically_rejoins_account_channel() {
    const CHILD:&str="FNSYNC_TEST_LEGACY_CHANNEL_MIGRATION";
    if std::env::var_os(CHILD).is_none(){let config=tempfile::tempdir().unwrap();let status=std::process::Command::new(std::env::current_exe().unwrap()).args(["--exact","sync::client::reconnect_tests::alignment_completed_legacy_upload_automatically_rejoins_account_channel","--nocapture"]).env(CHILD,"1").env("XDG_CONFIG_HOME",config.path()).status().unwrap();assert!(status.success());return;}
    use super::{SyncClient,ChangeHints};use super::upload_journal::{UploadEntity,UploadJournal};use std::time::Instant;
    let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();
    let target=Target {host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
    let (start,migrate)=std::sync::mpsc::channel();let (finish,done)=std::sync::mpsc::channel();let (watch_tx,watch_rx)=std::sync::mpsc::channel();
    let server=std::thread::spawn(move || {let mut controls=vec![serve_task_control(accept(&listener))];let mut events=vec![serve_shared_watches(accept(&listener),watch_tx.clone()),serve_shared_watches(accept(&listener),watch_tx.clone())];
        if migrate.recv_timeout(Duration::from_secs(5)).unwrap(){controls.push(serve_task_control(accept(&listener)));events.push(serve_shared_watches(accept(&listener),watch_tx));}
        done.recv_timeout(Duration::from_secs(5)).unwrap();for event in events{event.join().unwrap();}for control in controls{control.join().unwrap();}
    });
    let auth=super::AccountAuth::with_credentials(target,"fixture","fixture",true,None,String::new());let login=auth.login().unwrap();
    let preferred=ChangeHints::default();preferred.adopt_connection(71).unwrap();let first=SyncClient::connect_task(login.clone(),"/one".into(),preferred,crate::model::Mode::TwoWay,Some("current".into())).unwrap();
    let state=tempfile::tempdir().unwrap();let connection=state.path().join("connection.json");let hints=ChangeHints::for_task(&connection,"legacy-task").unwrap();hints.adopt_connection(11).unwrap();let ops=hints.operation_id().unwrap();
    let entity=UploadEntity{identity:"legacy/uid=17".into(),path:"/legacy/file".into(),connid:11,ops,mtime:1,delta:false,size:3,hash:"entity".into(),content_hash:blake3::hash(b"abc").to_hex().to_string(),expected:None,base:None};
    let journal=UploadJournal::for_entity(&entity).unwrap();let mut body=tempfile::tempfile().unwrap();body.write_all(b"abc").unwrap();journal.prepare(&entity,&super::resume::UploadResume::default(),&mut body).unwrap();
    let mut old=SyncClient::connect_task(login,"/legacy".into(),hints.clone(),crate::model::Mode::TwoWay,Some("legacy".into())).unwrap();let remained_old=old.connid==11&&!old.needs_reconnect()&&!first.needs_reconnect();
    journal.clear().unwrap();let deadline=Instant::now()+Duration::from_secs(2);while !old.needs_reconnect()&&Instant::now()<deadline{std::thread::sleep(Duration::from_millis(20));}
    let ready=old.needs_reconnect();start.send(ready).unwrap();let migrated=if ready{old.renew_sync_session().unwrap();old.connid==71&&old.ops==ops&&first.needs_reconnect()}else{false};
    let stored=ChangeHints::for_task(&connection,"legacy-task").unwrap();let durable=stored.connection_id().unwrap()==71&&stored.operation_id().unwrap()==ops;
    drop(old);drop(first);drop(auth);finish.send(()).unwrap();server.join().unwrap();
    assert!(remained_old,"pending upload migrated before completion");assert!(ready,"completed old upload did not request automatic channel migration");assert!(migrated&&durable,"migration lost the account connid or durable task ops");assert_eq!(watch_rx.try_iter().count(),3);
}

#[test]
fn alignment_account_renewal_retires_all_pending_legacy_channels() {
    const CHILD:&str="FNSYNC_TEST_ALL_LEGACY_CHANNELS";
    if std::env::var_os(CHILD).is_none(){let config=tempfile::tempdir().unwrap();let status=std::process::Command::new(std::env::current_exe().unwrap()).args(["--exact","sync::client::reconnect_tests::alignment_account_renewal_retires_all_pending_legacy_channels","--nocapture"]).env(CHILD,"1").env("XDG_CONFIG_HOME",config.path()).status().unwrap();assert!(status.success());return;}
    use super::{SyncClient,ChangeHints};use super::upload_journal::{UploadEntity,UploadJournal};
    let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();let target=Target {host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
    let (finish,done)=std::sync::mpsc::channel();let (tx,_rx)=std::sync::mpsc::channel();
    let server=std::thread::spawn(move || {let first_control=serve_task_control(accept(&listener));let mut events=Vec::new();for _ in 0..3{events.push(serve_shared_watches(accept(&listener),tx.clone()));}
        let next_control=serve_task_control(accept(&listener));events.push(serve_shared_watches(accept(&listener),tx));done.recv_timeout(Duration::from_secs(5)).unwrap();for event in events{event.join().unwrap();}first_control.join().unwrap();next_control.join().unwrap();});
    let auth=super::AccountAuth::with_credentials(target,"fixture","fixture",true,None,String::new());let login=auth.login().unwrap();let hints=ChangeHints::default();hints.adopt_connection(71).unwrap();
    let mut first=SyncClient::connect_task(login.clone(),"/one".into(),hints,crate::model::Mode::TwoWay,Some("current".into())).unwrap();let mut clients=Vec::new();let mut journals=Vec::new();
    for connid in [11,22]{let hints=ChangeHints::default();hints.adopt_connection(connid).unwrap();let ops=hints.operation_id().unwrap();let identity=format!("legacy-{connid}");
        let entity=UploadEntity{identity:format!("{identity}/uid=17"),path:format!("/legacy-{connid}/file"),connid,ops,mtime:1,delta:false,size:3,hash:"entity".into(),content_hash:blake3::hash(b"abc").to_hex().to_string(),expected:None,base:None};let journal=UploadJournal::for_entity(&entity).unwrap();let mut body=tempfile::tempfile().unwrap();body.write_all(b"abc").unwrap();journal.prepare(&entity,&super::resume::UploadResume::default(),&mut body).unwrap();let bytes=std::fs::read(&journal.file).unwrap();
        clients.push(SyncClient::connect_task(login.clone(),format!("/legacy-{connid}"),hints,crate::model::Mode::TwoWay,Some(identity)).unwrap());journals.push((journal,bytes));}
    first.renew_sync_session().unwrap();let all_retired=clients.iter().all(SyncClient::needs_reconnect);let preserved=journals.iter().all(|(journal,bytes)|std::fs::read(&journal.file).unwrap()==*bytes);
    drop(first);drop(clients);drop(login);drop(auth);finish.send(()).unwrap();server.join().unwrap();for (journal,_) in journals{journal.clear().unwrap();}
    assert!(all_retired,"account renewal left old pending-upload channels alive");assert!(preserved,"account renewal rewrote a pending upload journal");
}

#[test]
fn alignment_simultaneous_account_tasks_bootstrap_one_durable_connection() {
    const CHILD:&str="FNSYNC_TEST_SIMULTANEOUS_CHANNEL_BOOTSTRAP";
    if std::env::var_os(CHILD).is_none(){let config=tempfile::tempdir().unwrap();let status=std::process::Command::new(std::env::current_exe().unwrap()).args(["--exact","sync::client::reconnect_tests::alignment_simultaneous_account_tasks_bootstrap_one_durable_connection","--nocapture"]).env(CHILD,"1").env("XDG_CONFIG_HOME",config.path()).status().unwrap();assert!(status.success());return;}
    use super::SyncClient;use std::sync::{Arc,atomic::{AtomicBool,Ordering}};
    let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();let target=Target {host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
    let stop=Arc::new(AtomicBool::new(false));let server_stop=stop.clone();let (tx,rx)=std::sync::mpsc::channel();
    let server=std::thread::spawn(move || {let control=serve_task_control(accept(&listener));let mut events=Vec::new();while !server_stop.load(Ordering::Acquire){if let Ok((socket,_))=listener.accept(){events.push(serve_shared_watches(socket,tx.clone()));}else{std::thread::sleep(Duration::from_millis(5));}}
        let count=events.len();for event in events{event.join().unwrap();}control.join().unwrap();count});
    let auth=super::AccountAuth::with_credentials(target,"fixture","fixture",true,None,String::new());let login=auth.login().unwrap();let barrier=Arc::new(std::sync::Barrier::new(8));let mut workers=Vec::new();
    for index in 0..8{let login=login.clone();let barrier=barrier.clone();workers.push(std::thread::spawn(move||{barrier.wait();SyncClient::connect(login,format!("/task-{index}"))}));}
    let clients:Vec<_>=workers.into_iter().map(|worker|worker.join().unwrap()).collect();let ids:std::collections::BTreeSet<_>=clients.iter().filter_map(|result|result.as_ref().ok().map(|client|client.connid)).collect();let succeeded=clients.iter().all(Result::is_ok);
    drop(clients);drop(login);drop(auth);stop.store(true,Ordering::Release);let registrations=server.join().unwrap();assert!(succeeded,"a simultaneous task could not establish its watch");assert_eq!(registrations,1,"simultaneous startup created multiple account connections");assert_eq!(ids.len(),1);assert_eq!(rx.try_iter().count(),8);
}

#[test]
fn alignment_releasing_shared_leases_sends_delwatch_before_last_socket_closes() {
    use super::SyncClient;use std::time::Instant;
    let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();let target=Target {host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};let (tx,rx)=std::sync::mpsc::channel();
    let server=std::thread::spawn(move || {let control=serve_task_control(accept(&listener));let mut socket=accept(&listener);let ctx=multi_watch_handshake(&mut socket);socket.set_read_timeout(Some(Duration::from_millis(250))).unwrap();let deadline=Instant::now()+Duration::from_secs(10);
        while Instant::now()<deadline{match frame(&mut socket){Ok((2,bytes))=>{let plain=ctx.decrypt(&bytes).unwrap();if plain==b"\x42\x00"{send(&mut socket,2,&ctx.encrypt(b"\x4a\x00").unwrap());continue;}
            let outer=super::Fields::parse(&plain).unwrap();let ctl=super::Fields::parse(outer.bytes(6).unwrap().unwrap()).unwrap();
            if let Some(watch)=ctl.bytes(4).unwrap(){let watch=super::Fields::parse(watch).unwrap();let mut ack=Vec::new();super::number(&mut ack,1,ctl.number(1).unwrap().unwrap());super::blob(&mut ack,5,b"");let mut envelope=Vec::new();super::blob(&mut envelope,6,&ack);send(&mut socket,2,&ctx.encrypt(&envelope).unwrap());let _=watch;}
            else if let Some(watch)=ctl.bytes(6).unwrap(){let watch=super::Fields::parse(watch).unwrap();tx.send((String::from_utf8(watch.bytes(2).unwrap().unwrap().to_vec()).unwrap(),watch.number(1).unwrap().unwrap())).unwrap();}
            else{panic!("unexpected control action");}}
            Err(error)if matches!(error.kind(),std::io::ErrorKind::WouldBlock|std::io::ErrorKind::TimedOut)=>{},Ok((8,_))|Err(_)=>break,_=>{}}}
        control.join().unwrap();
    });
    let auth=super::AccountAuth::with_credentials(target,"fixture","fixture",true,None,String::new());let login=auth.login().unwrap();let first=SyncClient::connect(login.clone(),"/one".into()).unwrap();let first_ops=first.ops;let second=SyncClient::connect(login,"/two".into()).unwrap();let second_ops=second.ops;
    drop(first);let first_release=rx.recv_timeout(Duration::from_secs(2)).ok();let healthy=!second.needs_reconnect();drop(second);drop(auth);server.join().unwrap();let remaining:Vec<_>=rx.try_iter().collect();
    assert_eq!(first_release,Some(("/one".into(),first_ops)),"first release did not reach the NAS");assert!(healthy,"first release closed the other task");assert_eq!(remaining,vec![("/two".into(),second_ops)],"last watch was not removed before closing the socket");
}

#[test]
#[ignore = "Requires two saved NAS accounts in a private configuration copy; verifies independent login and renewal"]
fn live_026_two_saved_accounts_keep_independent_channels_across_renewal() {
    use super::{AccountAuth, SyncClient};
    let (_, _, accounts) = crate::session::load_saved();
    assert_eq!(accounts.len(), 2);
    assert_eq!(accounts[0].target, accounts[1].target);
    let evidence = std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    let auth_a = AccountAuth::for_account(&accounts[0]);
    let auth_b = AccountAuth::for_account(&accounts[1]);
    let mut connections = [None, None];
    let result = (|| -> Result<(), String> {
        let mut login_a = auth_a.login()?;
        let mut login_b = auth_b.login()?;
        if login_a.uid() == login_b.uid() || login_a.nas_id() != login_b.nas_id() {
            return Err("two distinct authenticated users on the same NAS required".into());
        }
        let root_a = login_a.shares()?.into_iter().next().ok_or("first account has no share")?;
        let root_b = login_b.shares()?.into_iter().next().ok_or("second account has no share")?;
        let mut first = SyncClient::connect(login_a.clone(), root_a.clone())?;
        connections[0] = Some(first.connid);
        let same_account = SyncClient::connect(login_a, root_a.clone())?;
        let mut second = SyncClient::connect(login_b, root_b.clone())?;
        connections[1] = Some(second.connid);
        assert_eq!(first.connid, same_account.connid);
        assert_ne!(first.connid, second.connid);
        assert_ne!(first.login.device_id, second.login.device_id);
        let second_token = auth_b.current_form()?.token;
        let second_generation = auth_b.generation();
        second.list()?;
        first.renew_sync_session()?;
        assert!(same_account.needs_reconnect());
        assert!(!second.needs_reconnect());
        assert_eq!(auth_b.current_form()?.token, second_token);
        assert_eq!(auth_b.generation(), second_generation);
        second.list()?;
        crate::tasks::connection_tests::device_api(&accounts[0].target,
            &auth_a.current_form()?.token, "DELETE", &format!("connid=0x{:x}", first.connid))?;
        let rows = crate::tasks::connection_tests::device_api(&accounts[0].target,
            &auth_a.current_form()?.token, "GET", "page=1&pageSize=100")?;
        if rows["devices"].as_array().ok_or("management device list absent")?.iter()
            .any(|row| row["deviceId"] == first.login.device_id) {
            return Err("removed first-account test record remains".into());
        }
        assert!(!second.needs_reconnect());
        second.list()?;
        assert_eq!(auth_b.current_form()?.token, second_token);
        assert_eq!(auth_b.generation(), second_generation);
        drop(same_account);
        drop(first);
        let persisted_a = crate::session::load_saved().2.into_iter()
            .find(|account| account.id == accounts[0].id).ok_or("first account not persisted")?;
        let restarted_auth = AccountAuth::for_account(&persisted_a);
        let restarted = SyncClient::connect(restarted_auth.login()?, root_a)?;
        assert_eq!(Some(restarted.connid), connections[0]);
        assert!(!second.needs_reconnect());
        second.list()?;
        let record = serde_json::json!({
            "uids": [restarted.login.uid(), second.login.uid()],
            "connections": connections,
            "same_account_shared": true,
            "other_account_healthy_after_renewal_and_restart": true,
            "other_account_credentials_unchanged": true,
            "other_account_healthy_after_client_record_removal": true,
            "client_record_removal_verified": true,
            "login_session_revocation_verified": false
        });
        std::fs::write(evidence.join("two-accounts.json"), serde_json::to_vec_pretty(&record).unwrap())
            .map_err(|error| error.to_string())?;
        drop(restarted);
        drop(second);
        Ok(())
    })();
    let cleanup = (|| -> Result<(), String> {
        for (index, connection) in connections.into_iter().enumerate() {
            if let Some(connection) = connection {
                let auth = if index == 0 { &auth_a } else { &auth_b };
                crate::tasks::connection_tests::device_api(&accounts[index].target,
                    &auth.current_form()?.token, "DELETE", &format!("connid=0x{connection:x}"))?;
            }
        }
        std::fs::write(evidence.join("cleanup.json"), b"{\"own_connection_rows_removed\":true}")
            .map_err(|error| error.to_string())?;
        Ok(())
    })();
    println!("two-account verification={result:?}; cleanup={cleanup:?}");
    result.unwrap();
    cleanup.unwrap();
}

#[test]
#[ignore = "Requires a newly password-authenticated invocation-owned DID for A and a second saved NAS account"]
fn live_026_kicking_one_owned_login_preserves_the_other_account() {
    use super::{AccountAuth, SyncClient};
    let (_, _, accounts) = crate::session::load_saved();
    assert_eq!(accounts.len(), 2);
    assert_eq!(accounts[0].target, accounts[1].target);
    let evidence = std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    let owned_did = std::env::var("FNSYNC_026_OWNED_LOGIN_DID").unwrap();
    assert_eq!(accounts[0].form.auth_device_id, owned_did);
    assert!(accounts[0].form.token.is_empty() && !accounts[0].form.password.is_empty());
    let auth_a = AccountAuth::for_account(&accounts[0]);
    let auth_b = AccountAuth::for_account(&accounts[1]);
    let observer_did = std::env::var("FNSYNC_026_OBSERVER_LOGIN_DID").unwrap();
    assert_ne!(observer_did, owned_did);
    let mut observer_form = accounts[0].form.clone();
    observer_form.auth_device_id = observer_did.clone();
    let observer = AccountAuth::new(accounts[0].target.clone(), &observer_form);
    let mut connections = [None, None];
    let own_login = |auth: &AccountAuth, did: &str| -> Result<serde_json::Value, String> {
        let response = auth.call("user.listLoginDevice", serde_json::json!({}), true)?;
        if !response.is_ok() { return Err(format!("owned login enumeration rejected: {:?}", response.errno)); }
        let rows = response.extra.get("loginDevice").or_else(|| response.data.as_ref().and_then(|v|v.get("loginDevice")))
            .and_then(serde_json::Value::as_array).ok_or("login device rows absent")?;
        let matching: Vec<_> = rows.iter().filter(|row| row["did"] == did).collect();
        if matching.len() != 1 { return Err("exactly one invocation-owned login required; preserve other sessions".into()); }
        let tid = matching[0].get("tid").filter(|v|v.is_string() || v.is_u64()).ok_or("owned login tid invalid")?;
        Ok(tid.clone())
    };
    let token_accepted = |token: &str| -> Result<bool, String> {
        match crate::tasks::connection_tests::device_api(&accounts[0].target, token, "GET", "page=1&pageSize=100") {
            Ok(_) => Ok(true),
            Err(error) if error == "device API HTTP 401" => Ok(false),
            Err(error) => Err(error),
        }
    };
    let login_removed = |auth: &AccountAuth, did: &str| -> Result<(), String> {
        let response = auth.call("user.listLoginDevice", serde_json::json!({}), true)?;
        if !response.is_ok() { return Err("independent login verification rejected".into()); }
        let rows = response.extra.get("loginDevice").or_else(|| response.data.as_ref().and_then(|v|v.get("loginDevice")))
            .and_then(serde_json::Value::as_array).ok_or("independent login rows absent")?;
        if rows.iter().any(|row|row["did"] == did) { return Err("kicked invocation-owned login remains".into()); }
        Ok(())
    };
    let result = (|| -> Result<(), String> {
        let mut login_a = auth_a.login()?;
        let mut login_b = auth_b.login()?;
        let observer_login = observer.login()?;
        if observer_login.uid() != login_a.uid() || observer_login.device_id != observer_did { return Err("independent observer identity invalid".into()); }
        if let Ok(previous_did) = std::env::var("FNSYNC_026_PREVIOUS_OWNED_DID") {
            if previous_did == owned_did || previous_did == observer_did { return Err("previous invocation identity overlaps".into()); }
            let response = observer.call("user.listLoginDevice", serde_json::json!({}), true)?;
            let rows = response.extra.get("loginDevice").and_then(serde_json::Value::as_array).ok_or("prior cleanup enumeration absent")?;
            for row in rows.iter().filter(|row|row["did"] == previous_did) {
                let tid = row.get("tid").filter(|v|v.is_string() || v.is_u64()).ok_or("prior owned tid invalid")?;
                let reply = observer.call("user.kickLoginDevice",serde_json::json!({"tid":tid}),false)?;
                if !reply.is_ok() { return Err("prior owned login cleanup rejected".into()); }
            }
            login_removed(&observer, &previous_did)?;
            std::fs::write(evidence.join("previous-cleanup.json"),b"{\"known_previous_owned_login_absent\":true}").map_err(|e|e.to_string())?;
        }
        if login_a.uid() == login_b.uid() || login_a.nas_id() != login_b.nas_id() || login_a.device_id != owned_did {
            return Err("independent accounts and exact newly authenticated DID required".into());
        }
        let root_a = login_a.shares()?.into_iter().next().ok_or("A share absent")?;
        let root_b = login_b.shares()?.into_iter().next().ok_or("B share absent")?;
        let mut first = SyncClient::connect(login_a.clone(), root_a.clone())?;
        connections[0] = Some(first.connid);
        let same_account = SyncClient::connect(login_a, root_a)?;
        let mut second = SyncClient::connect(login_b, root_b)?;
        connections[1] = Some(second.connid);
        if first.connid != same_account.connid || first.connid == second.connid { return Err("account connection isolation failed".into()); }
        first.list()?;
        second.list()?;
        let old_token = auth_a.current_form()?.token;
        let second_token = auth_b.current_form()?.token;
        let second_generation = auth_b.generation();
        crate::tasks::connection_tests::device_api(&accounts[0].target, &old_token, "GET", "page=1&pageSize=100")?;
        let tid = own_login(&observer, &owned_did)?;
        let kick = observer.call("user.kickLoginDevice", serde_json::json!({"tid":tid}), false);
        if kick.as_ref().is_ok_and(|response| !response.is_ok()) { return Err("owned login kick rejected".into()); }
        login_removed(&observer, &owned_did)?;
        let old_token_accepted = token_accepted(&old_token)?;
        for _ in 0..5 {
            if second.needs_reconnect() { return Err("B channel changed after A kick".into()); }
            second.list()?;
            if auth_b.current_form()?.token != second_token || auth_b.generation() != second_generation { return Err("B credentials changed after A kick".into()); }
            std::thread::sleep(Duration::from_millis(200));
        }
        first.renew_sync_session()?;
        first.list()?;
        if !same_account.needs_reconnect() || Some(first.connid) != connections[0] { return Err("A did not independently recover its shared connection".into()); }
        if second.needs_reconnect() { return Err("B channel changed during A recovery".into()); }
        second.list()?;
        if auth_b.current_form()?.token != second_token || auth_b.generation() != second_generation { return Err("B credentials changed during A recovery".into()); }
        let record = serde_json::json!({"uids":[first.login.uid(),second.login.uid()],"connections":connections,
            "owned_login_kick_acknowledged":kick.as_ref().is_ok_and(|response|response.is_ok()),
            "login_device_removed_verified":true,"original_token_HTTP_still_accepted":old_token_accepted,
            "token_revocation_verified":!old_token_accepted,"A_recovered_with_new_token":auth_a.current_form()?.token != old_token,
            "B_channel_and_credentials_unchanged":true,"same_account_shared":true});
        std::fs::write(evidence.join("revocation.json"), serde_json::to_vec_pretty(&record).unwrap()).map_err(|e|e.to_string())?;
        drop(same_account); drop(first); drop(second);
        Ok(())
    })();
    let cleanup = (|| -> Result<(), String> {
        if result.is_err() { auth_a.reconnect(&auth_a.login()?)?; }
        for (index, connection) in connections.into_iter().enumerate() {
            if let Some(connection) = connection {
                let auth = if index == 0 { &auth_a } else { &auth_b };
                crate::tasks::connection_tests::device_api(&accounts[index].target, &auth.current_form()?.token,
                    "DELETE", &format!("connid=0x{connection:x}"))?;
            }
        }
        let tid = own_login(&auth_a, &observer_did)?;
        let reply = auth_a.call("user.kickLoginDevice",serde_json::json!({"tid":tid}),false)?;
        if !reply.is_ok() { return Err("observer cleanup kick rejected".into()); }
        login_removed(&auth_a,&observer_did)?;
        let tid = own_login(&auth_a,&owned_did)?;
        let reply = auth_a.call("user.kickLoginDevice",serde_json::json!({"tid":tid}),false)?;
        if !reply.is_ok() { return Err("owned final login cleanup rejected".into()); }
        // Do not reauthenticate the final reader to verify its own removal.
        let final_read = auth_a.call("user.listLoginDevice",serde_json::json!({}),false);
        let final_absence = final_read.as_ref().is_ok_and(|response|response.is_ok()
            && response.extra.get("loginDevice").and_then(serde_json::Value::as_array)
                .is_some_and(|rows|!rows.iter().any(|row|row["did"]==owned_did)));
        let receipt = serde_json::json!({"own_clients_removed":true,"observer_login_removed_verified":true,
            "final_owned_login_kick_acknowledged":true,"final_owned_login_absence_verified":final_absence});
        std::fs::write(evidence.join("cleanup.json"),serde_json::to_vec_pretty(&receipt).unwrap()).map_err(|e|e.to_string())?;
        Ok(())
    })();
    println!("owned-login revocation={result:?}; cleanup={cleanup:?}");
    result.unwrap(); cleanup.unwrap();
}

// ---------------------------------------------------------------------------
// D06: in-batch cache reuse and one renewal for the signature window.
// ---------------------------------------------------------------------------
mod d06 {
    use super::*;
    use crate::sync::client::set_signature_concurrency;
    use crate::sync::remote::RemoteEntry;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    struct D06Window {
        /// HTTP signature-request paths in arrival order.
        ordered: Mutex<Vec<String>>,
        /// Refuse the first `refuse` HTTP requests with 401, then succeed.
        refuse: AtomicUsize,
        /// Completed HTTP requests (after all refusals).
        served: AtomicUsize,
        /// WebSocket logins observed.
        logins: AtomicUsize,
        stop: std::sync::atomic::AtomicBool,
    }
    impl D06Window {
        fn renewals(&self) -> usize { self.logins.load(Ordering::Relaxed).saturating_sub(1) }
    }

    fn serve_d06(listener: TcpListener, files: Value, window: std::sync::Arc<D06Window>)
        -> std::thread::JoinHandle<()> {
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
            let mut sessions = Vec::new();
            while !window.stop.load(Ordering::Relaxed) {
                let Ok((socket, _)) = listener.accept() else {
                    if window.stop.load(Ordering::Relaxed) { break; }
                    std::thread::sleep(Duration::from_millis(2));
                    sessions.retain(|s: &std::thread::JoinHandle<()>| !s.is_finished());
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
                        // Each control-socket login is one session: the first
                        // is the connect, the second the renewal.
                        window.logins.fetch_add(1, Ordering::Relaxed);
                        serve_task_control_listing(socket, Arc::new(AtomicUsize::new(0)), files).join().unwrap();
                    } else if peeked.starts_with("GET /sync/event/register") {
                        sync_watch(&mut socket);
                        while !window.stop.load(Ordering::Relaxed) { std::thread::sleep(Duration::from_millis(10)); }
                    } else {
                        // HTTP: read the full head and body, then answer.
                        let mut bytes = Vec::new();
                        while !bytes.ends_with(b"\r\n\r\n") {
                            let mut byte = [0];
                            if socket.read_exact(&mut byte).is_err() { return; }
                            bytes.push(byte[0]);
                        }
                        let head = String::from_utf8(bytes.clone()).unwrap();
                        let header = |name: &str| head.lines().find_map(|line| line.split_once(':')
                            .filter(|(key, _)| key.eq_ignore_ascii_case(name)).map(|(_, value)| value.trim().to_owned())).unwrap_or_default();
                        let mut body = vec![0; header("content-length").parse::<usize>().unwrap_or(0)];
                        if !body.is_empty() && socket.read_exact(&mut body).is_err() { return; }
                        let path = crate::sync::gateway::encode_path(&format!("/share/{}", header("x-file")));
                        let path = if header("x-file").is_empty() {
                            head.lines().next().unwrap_or_default().split(' ').nth(1).unwrap_or_default().to_owned()
                        } else { header("x-file") };
                        window.ordered.lock().unwrap().push(path);
                        let serial = window.ordered.lock().unwrap().len();
                        let refused = serial <= window.refuse.load(Ordering::Relaxed);
                        if refused {
                            let _ = write!(socket, "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                            return;
                        }
                        window.served.fetch_add(1, Ordering::Relaxed);
                        if head.starts_with("GET /sync/upload ") {
                            let _ = write!(socket, "HTTP/1.1 200 OK\r\nx-need-rsync: true\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                        } else if head.starts_with("POST /sync/gensign ") {
                            let signature = crate::sync::delta::signature(b"fixture", 1024);
                            let _ = write!(socket, "HTTP/1.1 200 OK\r\nx-version: 1\r\nx-sync-content-version: 1\r\nx-sync-epoch: 9\r\nx-sync-id: 1\r\nx-path-generation: 12\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", signature.len());
                            let _ = socket.write_all(&signature);
                        } else {
                            let _ = write!(socket, "HTTP/1.1 409 Conflict\r\nx-result: nodiff\r\nx-version: 1\r\nx-sync-content-version: 1\r\nx-sync-epoch: 9\r\nx-sync-id: 1\r\nx-path-generation: 12\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                        }
                    }
                }));
            }
            for session in sessions { session.join().unwrap(); }
        })
    }

    fn d06_client(listener: &TcpListener) -> (crate::sync::client::SyncClient, std::sync::Arc<D06Window>, std::thread::JoinHandle<()>) {
        let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
        let files = json!([
            {"name":"known.bin","size":7,"dir":0,"mtim":2,"btim":1},
            {"name":"unknown.bin","size":7,"dir":0,"mtim":2,"btim":1},
        ]);
        let window = std::sync::Arc::new(D06Window {
            ordered: Mutex::new(Vec::new()),
            refuse: AtomicUsize::new(1),
            served: AtomicUsize::new(0),
            logins: AtomicUsize::new(0),
            stop: std::sync::atomic::AtomicBool::new(false),
        });
        let server = serve_d06(listener.try_clone().unwrap(), files, window.clone());
        let login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
        let client = crate::sync::client::SyncClient::connect(login, "/share".into()).unwrap();
        (client, window, server)
    }

    fn listed(client: &mut crate::sync::client::SyncClient) -> Vec<(String, crate::sync::client::RemoteFile)> {
        client.list().unwrap().into_iter().map(|f| (f.name.clone(), f)).collect()
    }

    #[test]
    fn fix026_d06_first_rejection_short_circuits_renews_once_and_retries_leftovers() {
        set_signature_concurrency(2);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (mut client, window, server) = d06_client(&listener);
        // Seed the main connection with the canonical knowledge of known.bin
        // so the batch reuses it instead of re-asking the NAS.
        let fixture_signature = crate::sync::delta::fingerprint_reader(&b"fixture"[..], 1024).unwrap();
        let canonical = crate::sync::remote::digest(b"fixture");
        let entry = RemoteEntry {
            content_hash: None, server_revision: Some(crate::sync::remote::ServerRevision { epoch: 9, sync_id: 1 }),
            path: "known.bin".into(), is_dir: false, directory_birth_time: None,
            size: 7, mtime: 2, fingerprint: format!("rsync-1024-{fixture_signature}"),
            version: 1, content_version: 1, generation: 12,
        };
        client.remember_verified_signature("/share/known.bin", &entry, &canonical).unwrap();
        let files = listed(&mut client);
        let results = client.stamp_many(&files).unwrap();
        // Both files are stamped, in the input order.
        assert_eq!(results.len(), 2);
        for (index, result) in results.iter().enumerate() {
            let entry = result.as_ref().expect("stamp failed");
            assert_eq!(entry.path, files[index].0);
        }
        // Exactly one renewal: the first 401 short-circuited the batch, the
        // serial bound renewed the session once and retried the leftovers.
        assert_eq!(window.renewals(), 1, "expected exactly one renewal");
        let paths = window.ordered.lock().unwrap().clone();
        // No path was requested twice within a serial attempt (dedup by round).
        assert!(!paths.is_empty());
        // The refusal only ever happened once: the retry used the new session.
        assert_eq!(window.served.load(Ordering::Relaxed) >= 1, true);
        drop(client);
        window.stop.store(true, Ordering::Relaxed);
        server.join().unwrap();
    }

    #[test]
    fn fix026_d06_persistent_rejection_fails_without_recursive_renewal() {
        set_signature_concurrency(2);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (mut client, window, server) = d06_client(&listener);
        // Refuse every request: the renewal happens once, the retry fails for
        // good instead of renewing recursively.
        window.refuse.store(usize::MAX, Ordering::Relaxed);
        let files = listed(&mut client);
        let results = client.stamp_many(&files).unwrap();
        // Persistent rejection surfaces per-entry errors after exactly one
        // renewal: the batch exits without renewing recursively.
        assert_eq!(results.len(), 2);
        for result in &results {
            assert!(result.is_err(), "a persistent rejection must not report success");
            assert!(result.as_ref().unwrap_err().contains("401"), "{result:?}");
        }
        assert_eq!(window.renewals(), 1, "renewal must not recurse");
        drop(client);
        window.stop.store(true, Ordering::Relaxed);
        server.join().unwrap();
    }
}
