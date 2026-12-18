//! One authenticated directory connection per account. Data connections keep the
//! identity and token accepted when their individual watches were established.
use super::{LoginInfo, LoginSession, Session, Target, TIMEOUT};
use crate::proto::{fnos_session::CallError, fnos_ws::Response};
use crate::session::ConnectForm;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

pub(crate) struct AccountAuth {
    target: Target,
    verify: bool,
    restore: bool,
    account_id: AtomicU32,
    settings_path: std::path::PathBuf,
    state: Mutex<State>,
    pub(super) sync_channel: Mutex<super::AccountChannels>,
}

struct State {
    form: ConnectForm,
    uid: Option<i64>,
    server_id: String,
    generation: u64,
    control: Option<Control>,
    failed: Option<(Instant, u64, String)>,
    pending_save: Option<PendingAuthSave>,
}

struct PendingAuthSave {
    previous: ConnectForm,
    refreshed: ConnectForm,
}

struct Control {
    ws: Session,
    info: LoginInfo,
    secret: Vec<u8>,
}

impl AccountAuth {
    pub(super) fn settings_path_for_local_changes(&self) -> Result<std::path::PathBuf,String> {
        self.settings_path.parent().map(|path|path.to_owned()).ok_or("账号配置目录不可用".into())
    }
    pub(super) fn connection_id(&self, login: &LoginSession, fallback: u64) -> Result<u64, String> {
        // NAS identity, UID and the authenticated DID survive route/root changes.
        // Legacy servers without a NAS ID remain bound to their exact route.
        let route = login.info.machine_id.is_empty().then_some((&login.target.host,login.target.port,login.target.https));
        let identity = serde_json::to_string(&(&login.info.machine_id,login.uid(),&login.device_id,route)).map_err(|e|e.to_string())?;
        let directory = self.settings_path.parent().ok_or("账号配置目录不可用")?.join("account-connections");
        crate::sync::runner::private_directory(&directory)?;
        let path = directory.join(format!("{}.json",crate::sync::remote::digest(identity.as_bytes())));
        match std::fs::read(&path) {
            Ok(bytes) => {
                if bytes.len() > 16384 { return Err("账号连接身份记录过长".into()); }
                let (saved,connid):(String,u64) = serde_json::from_slice(&bytes).map_err(|_|"账号连接身份记录损坏，保留原状态")?;
                if saved != identity || connid == 0 { return Err("账号连接身份记录不匹配".into()); }
                Ok(connid)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                crate::sync::runner::atomic_write(&path,&serde_json::to_vec(&(identity,fallback)).map_err(|e|e.to_string())?)?;
                Ok(fallback)
            }
            Err(error) => Err(crate::sync::local_error::describe(error)),
        }
    }

    pub(crate) fn new(target: Target, form: &ConnectForm) -> Arc<Self> {
        Self::from_form(target, form, true)
    }

    pub(crate) fn for_account(account: &crate::session::Account) -> Arc<Self> {
        let auth = Self::new(account.target.clone(), &account.form);
        auth.bind_account(account.id);
        auth
    }

    pub(crate) fn bind_account(&self, id: u32) {
        self.account_id.store(id, Ordering::Release);
    }

    pub(crate) fn current_form(&self) -> Result<ConnectForm, String> {
        Ok(self.state.try_lock().map_err(|_| "账号会话正在恢复")?.form.clone())
    }

    pub(super) fn with_credentials(
        target: Target,
        user: &str,
        password: &str,
        verify: bool,
        uid: Option<i64>,
        server_id: String,
    ) -> Arc<Self> {
        let form = ConnectForm { username: user.into(), password: password.into(), accept_self_signed: !verify,
            uid: uid.map(|u| u.to_string()).unwrap_or_default(), server_machine_id: server_id,
            auth_device_id: crate::session::password_device_id(&target, user), ..ConnectForm::default() };
        Self::from_form(target, &form, false)
    }

    fn from_form(target: Target, form: &ConnectForm, restore: bool) -> Arc<Self> {
        let mut form = form.clone();
        if form.auth_device_id.is_empty() { form.machine_id = form.device_id(); }
        Arc::new(Self {
            target,
            verify: !form.accept_self_signed,
            restore,
            account_id: AtomicU32::new(0),
            settings_path: crate::session::state_path("settings.json"),
            sync_channel: Mutex::new(Default::default()),
            state: Mutex::new(State {
                form: form.clone(),
                uid: form.uid.parse().ok(),
                server_id: form.server_machine_id.clone(),
                generation: 0,
                control: None,
                failed: None,
                pending_save: None,
            }),
        })
    }

    pub(crate) fn accept_login(&self, ws: Session, info: LoginInfo) -> Result<(), String> {
        self.state
            .lock()
            .map_err(|_| "账号会话不可用")?
            .install(ws, info)
    }

    pub(crate) fn login(self: &Arc<Self>) -> Result<LoginSession, String> {
        self.data_login(None)
    }

    pub(crate) fn reconnect(
        self: &Arc<Self>,
        previous: &LoginSession,
    ) -> Result<LoginSession, String> {
        let generation = Arc::ptr_eq(self, &previous.account).then_some(previous.generation);
        self.data_login(generation)
    }

    pub(crate) fn retry_transport_failure(&self) -> Result<(), String> {
        let mut state = self.state.lock().map_err(|_| "账号会话不可用")?;
        if state.failed.as_ref().is_some_and(|(_, _, error)| crate::netwatch::transient_transport_error(error)) {
            state.failed = None;
        }
        Ok(())
    }

    fn data_login(self: &Arc<Self>, replace: Option<u64>) -> Result<LoginSession, String> {
        let mut state = self.state.lock().map_err(|_| "账号会话不可用")?;
        self.save_pending(&mut state)?;
        if replace == Some(state.generation) {
            state.control = None;
        }
        let info = self.control(&mut state)?.info.clone();
        Ok(LoginSession {
            account: self.clone(),
            target: self.target.clone(),
            verify: self.verify,
            info,
            generation: state.generation,
            device_id: state.form.device_id(),
            device_username: state.form.username.clone(),
        })
    }

    fn save_pending(&self, state: &mut State) -> Result<(), String> {
        if let Some(pending) = &state.pending_save {
            crate::session::persist_refreshed_auth(&self.settings_path,
                self.account_id.load(Ordering::Acquire), &self.target,
                &pending.previous, &pending.refreshed)
                .map_err(|_| "NAS 授权续期成功，但保存失败；请检查配置目录权限".to_string())?;
            state.pending_save = None;
            state.failed = None;
        }
        Ok(())
    }

    fn control<'a>(&self, state: &'a mut State) -> Result<&'a mut Control, String> {
        self.save_pending(state)?;
        if state.control.is_none() {
            // Let concurrent waiters observe the same failed login. A later attempt
            // can retry, and an explicit new sign-in gets its own account state.
            if let Some((at, generation, error)) = &state.failed {
                if at.elapsed() < Duration::from_secs(2)
                    && (*generation == crate::netwatch::generation()
                        || !crate::netwatch::transient_transport_error(error))
                {
                    return Err(error.clone());
                }
            }
            let login = if self.restore {
                Session::authenticate_with_verify(&self.target, &state.form, TIMEOUT, self.verify)
            } else {
                Session::login_with_device(&self.target, &state.form.username, &state.form.password,
                    &state.form.device_id(), TIMEOUT, self.verify)
            }.and_then(|(ws, info)| {
                state.validate(&info)?;
                let previous = state.form.clone();
                let mut refreshed = previous.clone();
                State::apply_login(&mut refreshed, &info);
                state.install(ws, info)?;
                state.pending_save = Some(PendingAuthSave { previous, refreshed });
                self.save_pending(state)
            });
            if let Err(error) = login {
                state.failed = Some((Instant::now(), crate::netwatch::generation(), error.clone()));
                return Err(error);
            }
        }
        Ok(state
            .control
            .as_mut()
            .expect("successful login installed a control connection"))
    }

    pub(super) fn call(
        &self,
        request: &str,
        fields: serde_json::Value,
        retry_read: bool,
    ) -> Result<Response, String> {
        let mut state = self.state.lock().map_err(|_| "账号会话不可用")?;
        let control = self.control(&mut state)?;
        let result = control
            .ws
            .call_fields_checked(&control.secret, request, fields.clone());
        let expired = match &result {
            Err(CallError::Transport(_)) => true,
            Ok(response) => matches!(response.errno, Some(4224 | 135168 | 65534)),
            _ => false,
        };
        if expired {
            state.control = None;
            if retry_read {
                let control = self.control(&mut state)?;
                return control
                    .ws
                    .call_fields_checked(&control.secret, request, fields)
                    .map_err(|e| e.to_string());
            }
        }
        result.map_err(|e| e.to_string())
    }

    #[cfg(test)]
    pub(super) fn generation(&self) -> u64 {
        self.state.lock().unwrap().generation
    }
}

impl State {
    fn validate(&self, info: &LoginInfo) -> Result<(), String> {
        if self.uid.is_some_and(|uid| uid != info.uid)
            || (!self.server_id.is_empty() && self.server_id != info.machine_id)
        {
            return Err("重新连接的 NAS 或账号发生变化".into());
        }
        info
            .secret_bytes()
            .filter(|s| !s.is_empty())
            .ok_or("登录返回的签名密钥无效")?;
        if info.token.is_empty() || info.uid <= 0 || u32::try_from(info.uid).is_err() {
            return Err("登录缺少有效用户身份".into());
        }
        Ok(())
    }

    fn apply_login(form: &mut ConnectForm, info: &LoginInfo) {
        form.uid = info.uid.to_string();
        form.server_machine_id = info.machine_id.clone();
        form.token = info.token.clone();
        form.secret = info.secret.clone();
        if !info.auth_device_id.is_empty() { form.auth_device_id = info.auth_device_id.clone(); }
        if !info.long_token.is_empty() { form.long_token = info.long_token.clone(); }
        if !info.user.is_empty() { form.username = info.user.clone(); }
    }

    fn install(&mut self, ws: Session, info: LoginInfo) -> Result<(), String> {
        self.validate(&info)?;
        let secret = info.secret_bytes().ok_or("登录返回的签名密钥无效")?;
        self.uid = Some(info.uid);
        self.server_id = info.machine_id.clone();
        Self::apply_login(&mut self.form, &info);
        self.generation += 1;
        self.control = Some(Control { ws, info, secret });
        self.failed = None;
        Ok(())
    }
}

#[cfg(test)]
mod token_tests {
    use super::*;
    use crate::proto::fnos_ws::{b64_encode, hmac_sha256};
    use crate::proto::ws::accept_key;
    use serde_json::{json, Value};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};

    fn server(script: impl FnOnce(&mut TcpStream) + Send + 'static) -> (Target, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        server_at(listener, script)
    }

    fn server_at(listener: TcpListener, script: impl FnOnce(&mut TcpStream) + Send + 'static) -> (Target, std::thread::JoinHandle<()>) {
        listener.set_nonblocking(true).unwrap();
        let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
        let worker = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut socket = loop {
                if let Ok((socket, _)) = listener.accept() { break socket; }
                if Instant::now() >= deadline { return; }
                std::thread::sleep(Duration::from_millis(5));
            };
            socket.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let mut reader = BufReader::new(&mut socket);
            let mut key = String::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" { break; }
                if let Some(value) = line.strip_prefix("Sec-WebSocket-Key: ") { key = value.trim().into(); }
            }
            write!(socket, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n", accept_key(&key)).unwrap();
            script(&mut socket);
        });
        (target, worker)
    }

    fn request(socket: &mut TcpStream, key: Option<&[u8]>) -> Value {
        let mut header = [0; 2]; socket.read_exact(&mut header).unwrap();
        let len = if header[1] & 127 == 126 { let mut b = [0; 2]; socket.read_exact(&mut b).unwrap(); u16::from_be_bytes(b) as usize } else { usize::from(header[1] & 127) };
        let mut mask = [0; 4]; socket.read_exact(&mut mask).unwrap();
        let mut bytes = vec![0; len]; socket.read_exact(&mut bytes).unwrap();
        for (i, byte) in bytes.iter_mut().enumerate() { *byte ^= mask[i % 4]; }
        let text = String::from_utf8(bytes).unwrap();
        let body = if let Some(key) = key {
            let (signature, body) = text.split_at(44);
            assert_eq!(signature, b64_encode(&hmac_sha256(key, body.as_bytes())));
            body
        } else { &text };
        serde_json::from_str(body).unwrap()
    }

    fn reply(socket: &mut TcpStream, req: &Value, mut value: Value) {
        value["reqid"] = req["reqid"].clone();
        let bytes = value.to_string().into_bytes();
        if bytes.len() < 126 { socket.write_all(&[0x81, bytes.len() as u8]).unwrap(); }
        else { socket.write_all(&[0x81, 126]).unwrap(); socket.write_all(&(bytes.len() as u16).to_be_bytes()).unwrap(); }
        socket.write_all(&bytes).unwrap();
    }

    fn saved() -> ConnectForm {
        let form = ConnectForm { username: "fixture".into(), token: "saved-access".into(),
            secret: b64_encode(&[7; 16]), long_token: "saved-refresh".into(),
            uid: "17".into(), server_machine_id: "nas-A".into(), machine_id: "local-installation".into(),
            ..ConnectForm::default() };
        let mut value = serde_json::to_value(form).unwrap();
        value["auth_device_id"] = "local-installation".into();
        serde_json::from_value(value).unwrap()
    }

    fn identity(socket: &mut TcpStream, key: &[u8], uid: i64, machine: &str) {
        let req = request(socket, Some(key)); assert_eq!(req["req"], "user.info");
        reply(socket, &req, json!({"result":"succ", "userInfo":{"uid":uid,"user":"fixture"}}));
        let req = request(socket, Some(key)); assert_eq!(req["req"], "appcgi.sysinfo.getMachineId");
        reply(socket, &req, json!({"result":"succ", "data":{"machineId":machine}}));
    }

    fn restore(socket: &mut TcpStream, expire: bool) {
        let si = request(socket, None); assert_eq!(si["req"], "util.getSI");
        reply(socket, &si, json!({"result":"succ", "si":"connection-si"}));
        let auth = request(socket, Some(&[7; 16]));
        assert_eq!(auth["req"], "user.authToken"); assert_eq!(auth["si"], "connection-si"); assert_eq!(auth["token"], "saved-access");
        reply(socket, &auth, if expire { json!({"result":"fail", "errno":135168}) } else { json!({"result":"succ"}) });
    }

    #[test]
    fn alignment_r3_verified_refresh_survives_save_failure_and_retries_only_persistence() {
        let (target, worker) = server(|socket| {
            restore(socket, true);
            let req = request(socket, Some(&[7;16])); assert_eq!(req["req"], "user.tokenLogin");
            reply(socket, &req, json!({"result":"succ", "uid":17, "machineId":"nas-A", "token":"fresh-access",
                "secret":b64_encode(&[8;16]), "longToken":"fresh-refresh"}));
            let req = request(socket, Some(&[8;16])); assert_eq!(req["req"], "user.authToken");
            reply(socket, &req, json!({"result":"succ"})); identity(socket, &[8;16], 17, "nas-A");
            let req = request(socket, Some(&[8;16])); assert_eq!(req["req"], "file.lsDir");
            reply(socket, &req, json!({"result":"succ", "files":[{"name":"share", "v":1, "uid":17}]}));
            let req = request(socket, Some(&[8;16])); assert_eq!(req["req"], "file.team.lsDir");
            reply(socket, &req, json!({"result":"succ", "files":[]}));
        });
        let dir = tempfile::tempdir().unwrap(); let path = dir.path().join("settings.json");
        std::fs::create_dir(&path).unwrap();
        let previous = saved(); let mut auth = AccountAuth::new(target.clone(), &previous);
        Arc::get_mut(&mut auth).unwrap().settings_path = path.clone(); auth.bind_account(99);
        let error = auth.login().err().expect("failed save must gate task login");
        assert!(error.contains("保存失败"), "{error}");
        let current = auth.current_form().unwrap();
        assert_eq!(current.token, "fresh-access", "verified server credentials were discarded");
        assert_eq!(current.secret, b64_encode(&[8;16])); assert_eq!(current.long_token, "fresh-refresh");
        assert!(auth.call("file.lsDir", json!({}), true).err().unwrap().contains("保存失败"));
        std::fs::remove_dir(&path).unwrap();
        let mut other = previous.clone(); other.uid = "18".into(); other.token = "other-account-access".into();
        std::fs::write(&path,json!({"accounts":[{"id":99,"form":previous,"target":target.clone()},
            {"id":100,"form":other,"target":target}],"address":"untouched-draft","language":"ja"}).to_string()).unwrap();
        let result = auth.login().and_then(|mut login| login.shares()); worker.join().unwrap();
        assert_eq!(result.unwrap(), ["/vol1/17/share"]);
        let stored:Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(stored["accounts"][0]["form"]["token"], "fresh-access");
        assert_eq!(stored["accounts"][0]["form"]["secret"], b64_encode(&[8;16]));
        assert_eq!(stored["accounts"][1]["form"]["token"], "other-account-access");
        assert_eq!(stored["address"], "untouched-draft"); assert_eq!(auth.generation(), 1);
    }

    #[test]
    fn alignment_r4_sync_registration_uses_login_snapshot_while_control_state_is_locked() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (target, control) = server_at(listener.try_clone().unwrap(), |socket| {
            restore(socket, false); identity(socket, &[7;16], 17, "nas-A");
        });
        let auth = AccountAuth::new(target, &saved()); let login = auth.login().unwrap(); control.join().unwrap();
        let event = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(1);
            loop {
                if let Ok((mut socket,_)) = listener.accept() {
                    socket.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                    super::super::reconnect_tests::sync_watch(&mut socket); return true;
                }
                if Instant::now() >= deadline { return false; }
                std::thread::sleep(Duration::from_millis(5));
            }
        });
        let guard = auth.state.lock().unwrap();
        let result = super::super::SyncClient::connect(login, "/share".into());
        drop(guard); let registered = event.join().unwrap();
        assert!(result.is_ok(), "registration depended on busy mutable control state: {:?}",result.err());
        assert!(registered);
    }

    #[test]
    fn multi_account_password_login_uses_the_same_device_as_sync_registration() {
        let (target, worker) = server(|socket| {
            let req = request(socket, None);
            assert_eq!(req["req"], "user.login");
            assert_eq!(req["did"], "account-A-device");
            reply(socket, &req, json!({"result":"succ", "uid":17, "machineId":"nas-A",
                "token":"password-access", "secret":b64_encode(&[7;16]), "user":"fixture"}));
        });
        let mut value = serde_json::to_value(saved()).unwrap();
        value["auth_device_id"] = "account-A-device".into();
        value["password"] = "password".into();
        value["token"] = "".into();
        let form: ConnectForm = serde_json::from_value(value).unwrap();
        let auth = AccountAuth::new(target, &form);
        let login = auth.login();
        worker.join().unwrap();
        assert!(login.is_ok(), "{:?}", login.err());
        assert_eq!(auth.current_form().unwrap().device_id(), "account-A-device");
    }

    #[test]
    fn multi_account_legacy_server_keeps_actual_password_device_without_nas_id() {
        let (tx, rx) = std::sync::mpsc::channel();
        let (target, worker) = server(move |socket| {
            let req = request(socket, None); assert_eq!(req["req"], "user.login");
            tx.send(req["did"].as_str().unwrap().to_string()).unwrap();
            reply(socket, &req, json!({"result":"succ", "uid":17,
                "token":"password-access", "secret":b64_encode(&[7;16]), "user":"fixture"}));
        });
        let form = ConnectForm { username:"fixture".into(), password:"password".into(), ..Default::default() };
        let auth = AccountAuth::new(target, &form);
        let result = auth.login(); worker.join().unwrap(); result.unwrap();
        assert_eq!(auth.current_form().unwrap().device_id(), rx.recv().unwrap());
    }

    fn missing_token_if_forced_to_refresh(socket: &mut TcpStream, uid: i64) {
        socket.set_read_timeout(Some(Duration::from_millis(300))).unwrap();
        if !matches!(socket.peek(&mut [0u8;1]), Ok(n) if n > 0) { return; }
        let req = request(socket, None); assert_eq!(req["req"], "util.getSI");
        reply(socket, &req, json!({"result":"succ", "si":"already-authenticated-si"}));
        let req = request(socket, Some(&[7;16])); assert_eq!(req["req"], "user.tokenLogin");
        reply(socket, &req, json!({"result":"succ", "uid":uid}));
    }

    #[test]
    fn login_regression_web_authorization_keeps_valid_token_without_forced_refresh() {
        let (target, worker) = server(|socket| {
            restore(socket, false); identity(socket, &[7;16], 17, "nas-A");
            missing_token_if_forced_to_refresh(socket, 17);
        });
        let mut form = saved(); form.auth_device_id.clear(); form.machine_id = "actual-web-device".into();
        let auth = AccountAuth::new(target, &form);
        let result = auth.login(); worker.join().unwrap();
        assert!(result.is_ok(), "verified webpage token must remain usable: {:?}", result.err());
        let current = auth.current_form().unwrap();
        assert_eq!(current.token, "saved-access");
        assert_eq!(current.device_id(), "actual-web-device");
        assert_eq!(current.auth_device_id, "actual-web-device");
    }

    #[test]
    fn login_regression_password_login_does_not_force_a_second_token_login() {
        let (tx, rx) = std::sync::mpsc::channel();
        let (target, worker) = server(move |socket| {
            let req = request(socket, None); assert_eq!(req["req"], "user.login");
            tx.send(req["did"].as_str().unwrap().to_string()).unwrap();
            reply(socket, &req, json!({"result":"succ", "uid":17, "machineId":"nas-A", "user":"fixture",
                "token":"password-access", "longToken":"password-refresh", "secret":b64_encode(&[7;16])}));
            missing_token_if_forced_to_refresh(socket, 17);
        });
        let form = ConnectForm { username:"fixture".into(), password:"password".into(), ..Default::default() };
        let auth = AccountAuth::new(target, &form);
        let result = auth.login(); worker.join().unwrap();
        assert!(result.is_ok(), "successful password login must remain usable: {:?}", result.err());
        assert_eq!(auth.current_form().unwrap().token, "password-access");
        assert_eq!(auth.current_form().unwrap().device_id(), rx.recv().unwrap());
    }

    #[test]
    fn multi_account_legacy_authorization_preserves_the_verified_device_without_refresh() {
        let (target, worker) = server(|socket| {
            restore(socket, false);
            identity(socket, &[7; 16], 17, "nas-A");
            missing_token_if_forced_to_refresh(socket, 17);
        });
        let mut value = serde_json::to_value(saved()).unwrap();
        value.as_object_mut().unwrap().remove("auth_device_id");
        let form: ConnectForm = serde_json::from_value(value).unwrap();
        let auth = AccountAuth::new(target, &form);
        let result = auth.login();
        worker.join().unwrap();
        assert_eq!(result.unwrap().info.token, "saved-access");
        let migrated = auth.current_form().unwrap();
        assert_eq!(migrated.device_id(), "local-installation");
        assert_eq!(migrated.auth_device_id, "local-installation");
        assert_eq!(migrated.long_token, "saved-refresh");
        let restarted: ConnectForm = serde_json::from_slice(&serde_json::to_vec(&migrated).unwrap()).unwrap();
        assert_eq!(restarted.device_id(), migrated.device_id());
    }

    #[test]
    fn multi_account_rejected_required_refresh_does_not_replace_saved_credentials() {
        let (target, worker) = server(|socket| {
            restore(socket, true);
            let req = request(socket, Some(&[7;16])); assert_eq!(req["req"], "user.tokenLogin");
            reply(socket, &req, json!({"result":"fail", "errno":135168}));
        });
        let mut value = serde_json::to_value(saved()).unwrap();
        value.as_object_mut().unwrap().remove("auth_device_id");
        let form: ConnectForm = serde_json::from_value(value).unwrap();
        let dir = tempfile::tempdir().unwrap(); let path = dir.path().join("settings.json");
        let bytes = json!({"accounts":[{"id":1,"form":form.clone(),"target":target.clone()}]}).to_string();
        std::fs::write(&path, &bytes).unwrap();
        let mut auth = AccountAuth::new(target, &form);
        Arc::get_mut(&mut auth).unwrap().settings_path = path.clone(); auth.bind_account(1);
        let result = auth.login(); worker.join().unwrap();
        assert!(result.err().unwrap().contains("重新授权"));
        assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
        assert_eq!(auth.current_form().unwrap().token, "saved-access");
        assert!(auth.current_form().unwrap().auth_device_id.is_empty());
    }

    #[test]
    fn login_regression_expired_access_still_rejects_refresh_without_a_token() {
        let (target, worker) = server(|socket| {
            restore(socket, true);
            let req = request(socket, Some(&[7;16])); assert_eq!(req["req"], "user.tokenLogin");
            reply(socket, &req, json!({"result":"succ", "uid":17}));
        });
        let auth = AccountAuth::new(target, &saved());
        let result = auth.login(); worker.join().unwrap();
        assert!(result.err().unwrap().contains("未返回有效令牌"));
        assert_eq!(auth.current_form().unwrap().token, "saved-access");
    }

    #[test]
    fn multi_account_same_server_restores_two_users_independently_after_restart() {
        fn serve(socket: &mut TcpStream) {
            let si = request(socket, None); assert_eq!(si["req"], "util.getSI");
            reply(socket, &si, json!({"result":"succ", "si":"account-si"}));
            let auth = request(socket, Some(&[7;16])); assert_eq!(auth["req"], "user.authToken");
            let uid = match auth["token"].as_str().unwrap() { "user-17-access" => 17, "user-18-access" => 18, _ => panic!("wrong account token") };
            reply(socket, &auth, json!({"result":"succ"}));
            identity(socket, &[7;16], uid, "nas-A");
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = Target { host:"127.0.0.1".into(), port:listener.local_addr().unwrap().port(), https:false };
        let mut forms: Vec<_> = [17, 18].into_iter().map(|uid| {
            let mut form = saved(); form.uid = uid.to_string(); form.username = format!("user-{uid}");
            form.token = format!("user-{uid}-access");
            form.auth_device_id = crate::session::account_device_id(uid, "nas-A").unwrap();
            form
        }).collect();
        assert_ne!(forms[0].device_id(), forms[1].device_id());
        let original_ids: Vec<_> = forms.iter().map(ConnectForm::device_id).collect();
        for _ in 0..2 {
            let workers: Vec<_> = (0..2).map(|_| server_at(listener.try_clone().unwrap(), serve).1).collect();
            let logins: Vec<_> = forms.iter().map(|form| {
                let auth = AccountAuth::new(target.clone(), form);
                std::thread::spawn(move || {
                    let login = auth.login()?;
                    Ok::<_, String>((login.info.uid, login.info.token.clone(), auth.current_form()?))
                })
            }).collect();
            let results: Vec<_> = logins.into_iter().map(|login| login.join().unwrap().unwrap()).collect();
            for worker in workers { worker.join().unwrap(); }
            for (index, (uid, token, form)) in results.into_iter().enumerate() {
                assert_eq!(uid, 17 + index as i64); assert_eq!(token, format!("user-{uid}-access"));
                assert_eq!(form.device_id(), original_ids[index]);
                forms[index] = serde_json::from_slice(&serde_json::to_vec(&form).unwrap()).unwrap();
            }
        }
    }

    #[test]
    fn token_restore_opens_directory_control_without_password_login() {
        let (target, worker) = server(|socket| {
            restore(socket, false); identity(socket, &[7; 16], 17, "nas-A");
            let req = request(socket, Some(&[7; 16])); assert_eq!(req["req"], "file.lsDir");
            reply(socket, &req, json!({"result":"succ", "files":[{"name":"share","v":1,"uid":17}]}));
            let req = request(socket, Some(&[7; 16])); assert_eq!(req["req"], "file.team.lsDir");
            reply(socket, &req, json!({"result":"succ", "files":[]}));
        });
        let account = AccountAuth::new(target, &saved());
        let result = account.login().and_then(|mut login| login.shares());
        worker.join().unwrap();
        assert_eq!(result.unwrap(), vec!["/vol1/17/share"]);
    }

    #[test]
    fn route_change_invalidates_cached_connection_failure() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let target = Target { host: "127.0.0.1".into(), port: address.port(), https: false };
        drop(listener);
        let auth = AccountAuth::new(target, &saved());
        let error = auth.login().err().expect("closed port must fail");
        assert!(error.contains("(os error 111)"), "{error}");
        let (_, worker) = server_at(TcpListener::bind(address).unwrap(), |socket| {
            restore(socket, false); identity(socket, &[7; 16], 17, "nas-A");
        });
        crate::netwatch::bump_for_test();
        let result = auth.login();
        worker.join().unwrap();
        assert!(result.is_ok(), "a recovered network must not replay the old connection error: {:?}", result.err());
    }

    #[test]
    fn expired_access_refreshes_once_for_concurrent_task_logins() {
        let (target, worker) = server(|socket| {
            restore(socket, true);
            let req = request(socket, Some(&[7; 16]));
            assert_eq!(req["req"], "user.tokenLogin"); assert_eq!(req["token"], "saved-refresh");
            assert_eq!(req["deviceType"], "PC"); assert_eq!(req["did"], "local-installation");
            reply(socket, &req, json!({"result":"succ", "uid":17,"token":"fresh-access","longToken":"fresh-refresh","secret":b64_encode(&[8; 16]),"machineId":"nas-A"}));
            let req = request(socket, Some(&[8; 16])); assert_eq!(req["req"], "user.authToken"); assert_eq!(req["token"], "fresh-access");
            reply(socket, &req, json!({"result":"succ"}));
            identity(socket, &[8; 16], 17, "nas-A");
        });
        let dir = tempfile::tempdir().unwrap(); let path = dir.path().join("settings.json");
        let form = saved();
        std::fs::write(&path, json!({"accounts":[{"id":99,"target":target.clone(),"form":form.clone()}],"address":"untouched-draft","language":"ja"}).to_string()).unwrap();
        let mut account = AccountAuth::new(target, &form);
        Arc::get_mut(&mut account).unwrap().settings_path = path.clone(); account.bind_account(99);
        let threads: Vec<_> = (0..2).map(|_| { let account = account.clone(); std::thread::spawn(move || account.login().map(|login| login.info.token)) }).collect();
        let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
        worker.join().unwrap();
        for result in results { assert_eq!(result.unwrap(), "fresh-access"); }
        assert_eq!(account.generation(), 1);
        let stored: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(stored["accounts"][0]["form"]["token"], "fresh-access");
        assert_eq!(stored["accounts"][0]["form"]["secret"], b64_encode(&[8;16]));
        assert_eq!(stored["accounts"][0]["form"]["long_token"], "fresh-refresh");
        assert_eq!(stored["address"], "untouched-draft"); assert_eq!(stored["language"], "ja");
    }

    #[test]
    fn revoked_refresh_requires_new_authorization() {
        let (target, worker) = server(|socket| {
            restore(socket, true);
            let req = request(socket, Some(&[7; 16])); assert_eq!(req["req"], "user.tokenLogin");
            reply(socket, &req, json!({"result":"fail", "errno":135168,"token":"never-disclose-this"}));
        });
        let result = AccountAuth::new(target, &saved()).login();
        worker.join().unwrap();
        let error = result.err().unwrap();
        assert!(error.contains("重新授权"), "{error}"); assert!(!error.contains("never-disclose-this"));
    }

    #[test]
    fn restored_connection_cannot_change_nas_identity() {
        let (target, worker) = server(|socket| { restore(socket, false); identity(socket, &[7; 16], 17, "nas-B"); });
        let result = AccountAuth::new(target, &saved()).login();
        worker.join().unwrap();
        assert!(result.err().unwrap().contains("发生变化"));
    }

    #[test]
    fn restored_connection_cannot_change_user_identity() {
        let (target, worker) = server(|socket| {
            restore(socket, false);
            let req = request(socket, Some(&[7; 16])); assert_eq!(req["req"], "user.info");
            reply(socket, &req, json!({"result":"succ", "userInfo":{"uid":18,"user":"other"}}));
        });
        let result = AccountAuth::new(target, &saved()).login(); worker.join().unwrap();
        assert!(result.err().unwrap().contains("发生变化"));
    }

    #[test]
    fn live_saved_authorization_restores_and_refreshes_real_sync_watches() {
        let Ok(host) = std::env::var("FNSYNC_AUTH_RESTORE_HOST") else { return; };
        let credentials = std::env::var("FNSYNC_AUTH_RESTORE_CREDENTIALS").unwrap();
        let (user, password) = crate::proto::fnos_session::load_credentials(std::path::Path::new(&credentials)).unwrap();
        let target = Target { host, port:5667, https:true };
        let (_, info) = Session::login_with_verify(&target.host, target.port, true, &user, &password, TIMEOUT, false).unwrap();
        assert!(!info.long_token.is_empty(), "NAS must return a reusable stay-session token");
        let form = ConnectForm { username:user, token:info.token, secret:info.secret,
            long_token:info.long_token, uid:info.uid.to_string(), server_machine_id:info.machine_id,
            address:target.host.clone(),port:target.port,https:true, ..ConnectForm::default() };
        let account = AccountAuth::new(target.clone(), &form);
        let mut login = account.login().unwrap(); let shares = login.shares().unwrap();
        let root = shares.first().expect("NAS test user needs one readable share").clone();
        let mut watch = super::super::SyncClient::connect(login, root.clone()).unwrap();
        watch.travel().unwrap(); drop(watch);
        let mut expired = form.clone(); expired.token = "synthetic-expired-access-for-validation".into();
        let shared = crate::session::shared();
        let outcome = crate::session::connect_to_async(shared, expired, Some(target.clone()))
            .recv_timeout(Duration::from_secs(40)).unwrap();
        assert!(outcome.ok, "{}", outcome.message);
        assert!(outcome.form.password.is_empty()); assert!(outcome.form.token != "synthetic-expired-access-for-validation");
        assert!(outcome.form.secret == form.secret, "saved signing key should persist when omitted by refresh");
        assert!(outcome.form.long_token == form.long_token, "saved renewal token should persist when omitted by refresh");
        assert!(outcome.form.uid == form.uid); assert!(outcome.form.server_machine_id == form.server_machine_id);
        let restarted = AccountAuth::new(target, &outcome.form);
        let tasks: Vec<_> = (0..2).map(|_| { let account = restarted.clone(); std::thread::spawn(move || account.login()) }).collect();
        for task in tasks {
            let login = task.join().unwrap().unwrap();
            let mut watch = super::super::SyncClient::connect(login, root.clone()).unwrap(); watch.travel().unwrap();
        }
        assert_eq!(restarted.generation(), 1);
        let mut revoked = outcome.form.clone(); revoked.token = "synthetic-revoked-access".into(); revoked.long_token = "synthetic-revoked-refresh".into();
        assert!(AccountAuth::new(restarted.target.clone(), &revoked).login().err().unwrap().contains("重新授权"));
        println!("real NAS authorization: restore, forced access rejection and refresh, invalid refresh rejection, UID/server checks, restart and two task sync watches passed; no file mutations");
    }
}
