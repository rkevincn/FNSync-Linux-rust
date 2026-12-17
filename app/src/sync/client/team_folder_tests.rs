//! Real control-channel coverage for personal and team directory roots.
use super::*;
use serde_json::{json, Value};
use std::{io::{BufRead, BufReader, Write}, net::{TcpListener, TcpStream}};

fn handshake(socket: &mut TcpStream) {
    let mut input = BufReader::new(&mut *socket);
    let mut key = String::new();
    loop {
        let mut line = String::new();
        assert!(input.read_line(&mut line).unwrap() > 0);
        if line == "\r\n" { break; }
        if let Some(value) = line.strip_prefix("Sec-WebSocket-Key: ") { key = value.trim().into(); }
    }
    write!(socket, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
        crate::proto::ws::accept_key(&key)).unwrap();
}

fn send_reply(socket: &mut TcpStream, bytes: &[u8]) -> std::io::Result<()> {
    if bytes.len() < 126 { socket.write_all(&[0x81, bytes.len() as u8])?; }
    else {
        socket.write_all(&[0x81, 126])?;
        socket.write_all(&(bytes.len() as u16).to_be_bytes())?;
    }
    socket.write_all(bytes)
}

pub(crate) fn fixture(replies: Vec<(&'static str, Vec<Value>)>) -> (Target, std::thread::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        handshake(&mut socket);
        let (opcode, login) = reconnect_tests::frame(&mut socket).unwrap();
        assert_eq!(opcode, 1);
        let login: Value = serde_json::from_slice(&login).unwrap();
        assert_eq!(login["req"], "user.login");
        reconnect_tests::send(&mut socket, 1, json!({"result":"succ", "uid":17,
            "secret":b64_encode(&[1;16]), "token":"fixture", "machineId":"nas"}).to_string().as_bytes());
        let mut requests = Vec::new();
        for (method, frames) in replies {
            let Ok((opcode, payload)) = reconnect_tests::frame(&mut socket) else { break; };
            if opcode == 8 { break; }
            assert_eq!(opcode, 1);
            let request: Value = serde_json::from_slice(&payload[44..]).unwrap();
            assert_eq!(request["req"], method);
            requests.push(method.into());
            for mut frame in frames {
                frame.as_object_mut().unwrap().insert("reqid".into(), request["reqid"].clone());
                if send_reply(&mut socket, frame.to_string().as_bytes()).is_err() { break; }
            }
        }
        socket.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
        if let Ok((opcode, payload)) = reconnect_tests::frame(&mut socket) {
            if opcode == 1 && payload.len() >= 44 {
                let request: Value = serde_json::from_slice(&payload[44..]).unwrap();
                if let Some(method) = request["req"].as_str() { requests.push(method.into()); }
            }
        }
        requests
    });
    (target, server)
}

pub(crate) fn personal() -> (&'static str, Vec<Value>) {
    ("file.lsDir", vec![json!({"files":[{"name":"Documents","v":3,"uid":17}]}),
        json!({"result":"succ"})])
}

#[test]
fn personal_path_catalog_lookup_does_not_request_team_directories() {
    let (target, server) = fixture(vec![personal()]);
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let roots = login.shares_for_path("/vol3/17/Documents/sub");
    drop(login);
    let requests = server.join().unwrap();
    assert_eq!(roots.unwrap(), ["/vol3/17/Documents"]);
    assert_eq!(requests, ["file.lsDir"]);
}

#[test]
fn team_path_catalog_lookup_does_not_request_personal_directories() {
    let (target, server) = fixture(vec![("file.team.lsDir", vec![
        json!({"files":[{"name":"Reports","v":5}]}), json!({"result":"succ"})])]);
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let roots = login.shares_for_path("/vol5/@team/Reports/sub");
    drop(login);
    let requests = server.join().unwrap();
    assert_eq!(roots.unwrap(), ["/vol5/@team/Reports"]);
    assert_eq!(requests, ["file.team.lsDir"]);
}

#[test]
fn shares_include_unicode_team_roots_without_a_uid_and_all_data_frames() {
    let (target, server) = fixture(vec![personal(), ("file.team.lsDir", vec![
        json!({"files":[{"name":"团队工程","v":5},{"name":"二号","v":5}]}),
        json!({"files":[{"name":"备份","v":1}]}), json!({"result":"succ"})])]);
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let result = login.shares();
    drop(login);
    let requests = server.join().unwrap();
    let roots = result.unwrap().into_iter().collect::<std::collections::BTreeSet<_>>();
    assert_eq!(roots, ["/vol3/17/Documents", "/vol5/@team/团队工程", "/vol5/@team/二号", "/vol1/@team/备份"]
        .into_iter().map(str::to_owned).collect::<std::collections::BTreeSet<_>>());
    assert_eq!(requests, ["file.lsDir", "file.team.lsDir"]);
}

#[test]
fn catalog_retains_personal_roots_and_warns_when_team_directories_fail() {
    let (target, server) = fixture(vec![personal(), ("file.team.lsDir", vec![
        json!({"result":"fail", "errno":9001})])]);
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let result = login.catalog();
    drop(login);
    let requests = server.join().unwrap();
    let catalog = result.unwrap();
    assert_eq!(catalog.roots, ["/vol3/17/Documents"]);
    assert!(catalog.warning.as_ref().is_some_and(|warning| warning.contains("9001")));
    assert_eq!(requests, ["file.lsDir", "file.team.lsDir"]);
}

#[test]
fn catalog_retains_team_roots_and_warns_when_personal_directories_fail() {
    let (target, server) = fixture(vec![("file.lsDir", vec![json!({"result":"fail", "errno":9002})]),
        ("file.team.lsDir", vec![json!({"files":[{"name":"Reports", "v":5}]}), json!({"result":"succ"})])]);
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let result = login.catalog();
    drop(login);
    let requests = server.join().unwrap();
    let catalog = result.unwrap();
    assert_eq!(catalog.roots, ["/vol5/@team/Reports"]);
    assert!(catalog.warning.as_ref().is_some_and(|warning| warning.contains("9002")));
    assert_eq!(requests, ["file.lsDir", "file.team.lsDir"]);
}

#[test]
fn catalog_failure_in_both_categories_is_not_a_successful_empty_listing() {
    let (target, server) = fixture(vec![("file.lsDir", vec![json!({"result":"fail", "errno":9002})]),
        ("file.team.lsDir", vec![json!({"result":"fail", "errno":9001})])]);
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let result = login.catalog();
    drop(login);
    let requests = server.join().unwrap();
    assert!(result.as_ref().is_err_and(|error| error.contains("9001") && error.contains("9002")), "{result:?}");
    assert_eq!(requests, ["file.lsDir", "file.team.lsDir"]);
}

#[test]
fn a_team_directory_rejection_is_not_an_empty_or_partial_success() {
    let (target, server) = fixture(vec![personal(), ("file.team.lsDir", vec![
        json!({"result":"fail", "errno":9001, "errmsg":"team access denied"})])]);
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let result = login.shares();
    drop(login);
    let requests = server.join().unwrap();
    assert!(result.as_ref().is_err_and(|error| error.contains("9001")),
        "team access failure must remain visible: {result:?}");
    assert_eq!(requests, ["file.lsDir", "file.team.lsDir"]);
}

#[test]
fn team_directory_roots_reject_escape_names_and_invalid_volume_metadata() {
    for item in [
        json!({"name":"../outside","v":1}), json!({"name":"nested/path","v":1}),
        json!({"name":".","v":1}), json!({"name":"..","v":1}), json!({"name":"","v":1}),
        json!({"name":"back\\slash","v":1}), json!({"name":"nul\u{0}byte","v":1}),
        json!({"name":"team","v":-1}), json!({"name":"team","v":"1"}), json!({"name":"team"}),
    ] {
        let (target, server) = fixture(vec![personal(), ("file.team.lsDir", vec![
            json!({"files":[item]}), json!({"result":"succ"})])]);
        let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
        let result = login.shares();
        drop(login);
        server.join().unwrap();
        assert!(result.is_err(), "an invalid team root was accepted: {result:?}");
    }
}

#[test]
fn team_control_listing_accumulates_chunks_before_the_completion_frame() {
    let (target, server) = fixture(vec![("file.team.lsDir", vec![
        json!({"files":[{"name":"first","v":1}]}), json!({"files":[{"name":"second","v":2}]}),
        json!({"result":"succ"})])]);
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let result = login.directory_read("file.team.lsDir", json!({}));
    drop(login);
    server.join().unwrap();
    let response = result.unwrap();
    assert_eq!(response.extra["files"], json!([{"name":"first","v":1},{"name":"second","v":2}]));
}

#[test]
fn team_control_listing_rejects_a_non_array_data_frame() {
    let (target, server) = fixture(vec![("file.team.lsDir", vec![json!({"files":{"name":"invalid"}}),
        json!({"result":"succ"})])]);
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let result = login.directory_read("file.team.lsDir", json!({}));
    drop(login);
    server.join().unwrap();
    assert!(result.is_err(), "a malformed team data frame was accepted: {result:?}");
}

#[test]
fn personal_empty_root_verification_does_not_require_the_team_api() {
    let (target, server) = fixture(vec![("file.ls", vec![json!({"result":"succ"})]), personal()]);
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let result = login.list("/vol3/17/Documents");
    drop(login);
    let requests = server.join().unwrap();
    assert!(result.unwrap().is_empty());
    assert_eq!(requests, ["file.ls", "file.lsDir"]);
}

#[test]
fn empty_team_root_verification_uses_the_team_catalog() {
    let (target, server) = fixture(vec![("file.ls", vec![json!({"result":"succ"})]),
        ("file.team.lsDir", vec![json!({"files":[{"name":"团队工程","v":5}]}), json!({"result":"succ"})])]);
    let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
    let result = login.list("/vol5/@team/团队工程");
    drop(login);
    let requests = server.join().unwrap();
    assert!(result.unwrap().is_empty());
    assert_eq!(requests, ["file.ls", "file.team.lsDir"]);
}

#[test]
#[ignore = "Requires private NAS credentials; reads directory catalogs without sync registration or data mutations"]
fn live_readonly_personal_and_team_directory_catalog() {
    fn value_type(value: &Value) -> &'static str {
        match value {
            Value::Null => "null", Value::Bool(_) => "bool", Value::Number(_) => "number",
            Value::String(_) => "string", Value::Array(_) => "array", Value::Object(_) => "object",
        }
    }
    fn files_shape(files: Option<&Value>) -> Value {
        let Some(files) = files else { return json!({"present":false}); };
        let Some(rows) = files.as_array() else {
            return json!({"present":true,"type":value_type(files),"row_count":null});
        };
        let mut row_types = std::collections::BTreeMap::<&str, usize>::new();
        let mut field_types = std::collections::BTreeMap::<&str, std::collections::BTreeMap<&str, usize>>::new();
        for row in rows {
            *row_types.entry(value_type(row)).or_default() += 1;
            if let Some(fields) = row.as_object() {
                for (name, value) in fields {
                    *field_types.entry(name).or_default().entry(value_type(value)).or_default() += 1;
                }
            }
        }
        json!({"present":true,"type":"array","row_count":rows.len(),
            "row_types":row_types,"row_field_types":field_types})
    }
    fn response_shape(result: &Result<crate::proto::fnos_ws::Response, String>) -> Value {
        let Ok(response) = result else { return json!({"rpc_completed":false}); };
        let mut fields: std::collections::BTreeMap<&str, &str> = response.extra.iter()
            .map(|(name, value)| (name.as_str(), value_type(value))).collect();
        if !response.result.is_empty() { fields.insert("result", "string"); }
        if response.errno.is_some() { fields.insert("errno", "number"); }
        if response.errmsg.is_some() { fields.insert("errmsg", "string"); }
        if let Some(data) = &response.data { fields.insert("data", value_type(data)); }
        let data_fields = response.data.as_ref().and_then(Value::as_object).map(|data| {
            data.iter().map(|(name, value)| (name.as_str(), value_type(value)))
                .collect::<std::collections::BTreeMap<_, _>>()
        });
        // Only merged field names, types and counts are retained. Directory
        // names, paths, request IDs, error text and authentication values are omitted.
        json!({"rpc_completed":true,"successful":response.is_ok(),"errno":response.errno,
            "metadata_stage":"merged_response","top_level_field_types":fields,
            "files":files_shape(response.extra.get("files")),"data_field_types":data_fields,
            "data_files":files_shape(response.data.as_ref().and_then(|data|data.get("files")))})
    }

    let evidence = std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    let (_, _, accounts) = crate::session::load_saved();
    let account = accounts.first().expect("the isolated settings must contain a test account");
    let auth = AccountAuth::for_account(account);
    let mut login = match auth.login() {
        Ok(login) => login,
        Err(_) => panic!("private directory login failed"),
    };
    let personal = login.directory_read("file.lsDir", json!({}));
    let team = login.directory_read("file.team.lsDir", json!({}));
    let roots = login.shares();
    let parsed_counts = roots.as_ref().ok().map(|roots| {
        let team = roots.iter().filter(|path| path.split('/').nth(2) == Some("@team")).count();
        json!({"personal":roots.len()-team,"team":team,"total":roots.len()})
    });
    let summary = json!({"personal":response_shape(&personal),"team":response_shape(&team),
        "root_parsing_succeeded":roots.is_ok(),"parsed_root_counts":parsed_counts,
        "sync_client_registered":false,"nas_file_mutations":0});
    std::fs::write(evidence.join("directory-catalog-readonly.json"),
        serde_json::to_vec_pretty(&summary).unwrap()).unwrap();
    assert!(personal.as_ref().is_ok_and(|response| response.is_ok()), "personal directory RPC failed");
    assert!(team.as_ref().is_ok_and(|response| response.is_ok()), "team directory RPC failed");
    assert!(roots.is_ok(), "directory root parsing failed; inspect the field-type evidence");
    println!("read-only directory catalog contract passed; names and paths omitted");
}

#[test]
fn picker_rechecks_nested_access_and_never_writes_to_a_read_only_parent() {
    for (root, child, listing) in [(true,false,false), (false,true,false), (false,false,true)] {
        let (target, server) = fixture(vec![
            ("file.team.lsDir", vec![json!({"result":"succ","files":[
                {"name":"Shared","v":1,"canWrite":!root} ]})]),
            ("file.ls", vec![json!({"result":"succ","files":[
                {"dir":1,"name":"sub","mtim":1,"btim":1,"readOnly":child} ]})]),
            ("file.ls", vec![json!({"result":"succ","files":[],"readOnly":listing})]),
        ]);
        let mut login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
        let result = login.create_picker_folder("/vol1/@team/Shared/sub", "new");
        drop(login);
        assert_eq!(server.join().unwrap(), ["file.team.lsDir", "file.ls", "file.ls"]);
        assert_eq!(result.unwrap_err(), "folder.readOnly");
    }
}

#[test]
fn team_listing_distinguishes_empty_denied_unsupported_and_retryable_responses() {
    for (message, expected) in [
        ("no such req", "folder.unsupported"), ("team access denied", "folder.denied"),
        ("unexpected internal message", "folder.requestFailed"), ("", ""),
    ] {
        let frame = if message.is_empty() { json!({"result":"succ","files":[]}) }
            else { json!({"result":"fail","errno":9001,"errmsg":message}) };
        let (target, server) = fixture(vec![("file.team.lsDir",vec![frame])]);
        let mut login = LoginSession::login_password(target,"fixture","fixture").unwrap();
        let result = login.team_shares();
        drop(login);
        assert_eq!(server.join().unwrap(), ["file.team.lsDir"]);
        if message.is_empty() { assert!(result.unwrap().is_empty()); }
        else { assert_eq!(result.unwrap_err(), format!("{expected} (errno=9001)")); }
    }
}
