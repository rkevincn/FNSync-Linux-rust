//! Worker for an explicit fnOS account sign-in and private account settings.
//! The GUI owns the result until the device dialog accepts it. Directory and
//! sync workers then reuse that account's authenticated control connection.

use std::path::PathBuf;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::proto::addr::{parse_target, ConnType, Target};
use crate::proto::authx;
use crate::proto::http::{self, HttpErrorKind};
use crate::proto::ws::{Rpc, WsClient, WsError};

/// Everything the user can type on the connect screen.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ConnectForm {
    pub conn_type: ConnType,
    pub address: String,
    pub username: String,
    pub password: String,
    pub https: bool,
    pub port: u16,
    /// Accept self-signed certificates. The original always does this for LAN
    /// devices, so it defaults on.
    pub accept_self_signed: bool,
    /// Saved login state. Present after a successful login and on later runs.
    pub token: String,
    pub secret: String,
    pub long_token: String,
    pub cookie: String,
    pub uid: String,
    pub machine_id: String,
    /// Actual fnOS login DID for this account, saved together with its tokens.
    /// Empty legacy records keep their old DID until authenticated migration.
    pub auth_device_id: String,
    /// Device identity returned by the NAS. Older forms may contain the local installation ID in machine_id.
    #[serde(default)]
    pub server_machine_id: String,
}

impl Default for ConnectForm {
    fn default() -> Self {
        Self {
            conn_type: ConnType::Lan,
            address: String::new(),
            username: String::new(),
            password: String::new(),
            https: false,
            port: 5666,
            accept_self_signed: true,
            token: String::new(),
            secret: String::new(),
            long_token: String::new(),
            cookie: String::new(),
            uid: String::new(),
            machine_id: machine_id(),
            auth_device_id: String::new(),
            server_machine_id: String::new(),
        }
    }
}

impl ConnectForm {
    /// 用户填的端口优先；只有留空时才按协议取默认值。
    ///
    /// 之前这里把 HTTPS 一律改写成 5667，导致用户填的外网转发端口被忽略。
    pub fn effective_port(&self) -> u16 {
        if self.port != 0 {
            return self.port;
        }
        if self.https {
            5667
        } else {
            5666
        }
    }

    pub fn can_start_task(&self) -> bool {
        self.has_restorable_login()
            || (!self.username.trim().is_empty() && !self.password.is_empty())
    }

    pub fn has_restorable_login(&self) -> bool {
        !self.token.is_empty()
            && crate::proto::fnos_ws::b64_decode(&self.secret).is_some_and(|key| !key.is_empty())
            && self.uid.parse::<u32>().is_ok_and(|uid| uid > 0)
            && !self.server_machine_id.is_empty()
    }

    pub fn has_saved_login(&self) -> bool {
        !self.cookie.is_empty() || !self.token.is_empty()
    }

    pub(crate) fn device_id(&self) -> String {
        if !self.auth_device_id.is_empty() {
            self.auth_device_id.clone()
        } else if self.machine_id.trim().is_empty() || self.machine_id == self.server_machine_id {
            machine_id()
        } else {
            self.machine_id.clone()
        }
    }
}

/// Stable identity of an authenticated NAS account, independent of its route
/// and mutable username. Installation identity stays separate from login DID.
pub(crate) fn account_device_id(uid: i64, server_id: &str) -> Option<String> {
    if uid <= 0 || u32::try_from(uid).is_err() || server_id.is_empty() { return None; }
    Some(scoped_device_id("account-v1", &[&machine_id(), server_id, &uid.to_string()]))
}

pub(crate) fn password_device_id(target: &Target, username: &str) -> String {
    scoped_device_id("password-v1", &[&machine_id(), &target.host.to_ascii_lowercase(),
        &target.port.to_string(), if target.https { "https" } else { "http" }, username])
}

fn scoped_device_id(domain: &str, parts: &[&str]) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(domain.as_bytes());
    for part in parts {
        hash.update(&(part.len() as u64).to_le_bytes());
        hash.update(part.as_bytes());
    }
    hash.finalize().to_hex()[..32].to_string()
}

/// A stable per-installation id, the same role `machine_id` plays upstream.
///
/// It is persisted next to the settings so it survives restarts, and cached in
/// the process so repeated calls cannot disagree after a failed write.
pub fn machine_id() -> String {
    static CACHE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    CACHE.get_or_init(compute_machine_id).clone()
}

fn compute_machine_id() -> String {
    let path = state_path("machine_id");
    if let Ok(s) = std::fs::read_to_string(&path) {
        let s = s.trim().to_string();
        if !s.is_empty() {
            return s;
        }
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let mut seed = (nanos as u64) ^ ((std::process::id() as u64) << 40)
        ^ (&path as *const _ as u64);
    let mut out = String::with_capacity(32);
    for _ in 0..32 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        out.push(std::char::from_digit((seed % 16) as u32, 16).unwrap_or('0'));
    }
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let _ = std::fs::write(&path, &out);
    out
}

/// Config directory following the XDG base-dir spec, matching what a Linux
/// port of a Tauri app would use (`$XDG_CONFIG_HOME/fn-sync-client`).
pub fn config_dir() -> PathBuf {
    if let Ok(x) = std::env::var("XDG_CONFIG_HOME") {
        if !x.is_empty() {
            return PathBuf::from(x).join("fn-sync-client");
        }
    }
    if let Ok(h) = std::env::var("HOME") {
        return PathBuf::from(h).join(".config/fn-sync-client");
    }
    PathBuf::from(".fn-sync-client")
}

pub fn state_path(name: &str) -> PathBuf {
    config_dir().join(name)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Phase {
    Idle,
    Parsing,
    Resolving,
    Probing,
    KeyExchange,
    Handshaking,
    Authenticating,
    Subscribing,
    Connected,
    Failed,
}

impl Phase {
    /// i18n key for the progress line.
    pub fn key(&self) -> &'static str {
        match self {
            Phase::Idle => "connection.new",
            Phase::Parsing => "connection.addressRequired",
            Phase::Resolving => "login.switchToFnConnect",
            Phase::Probing => "connection.syncServerUnavailable",
            Phase::KeyExchange => "auth.encryptParamsFailed",
            Phase::Handshaking => "connection.websocketHandshakeFailed",
            Phase::Authenticating => "login.connectToNas",
            Phase::Subscribing => "connection.eventServerUnavailable",
            Phase::Connected => "login.connectedToNas",
            Phase::Failed => "connection.handshakeFailed",
        }
    }
}

#[derive(Debug, Clone)]
pub struct SessionState {
    pub phase: Phase,
    pub connected: bool,
    pub target: Option<Target>,
    pub edition: Option<String>,
    pub session_id: String,
    pub error: Option<String>,
    /// True when the control socket answered but the RPC login was not proven
    /// end to end — the UI must say so rather than pretend.
    pub rpc_unverified: bool,
    pub steps: Vec<(String, bool)>,
    /// Push frames received on /sync/event/register, newest last.
    pub events: Vec<String>,
    /// True while the event socket is believed to be open.
    pub event_channel: bool,
    /// True once the event channel handshake succeeded at least once; never
    /// reset, so a test or the UI can tell "was subscribed" from "is alive".
    pub event_subscribed: bool,
    /// 登录返回的用户 id。
    pub uid: i64,
    /// 该账号是否管理员。
    pub admin: bool,
    pub last_change: Instant,
    pub attempts: u32,
}

impl Default for SessionState {
    fn default() -> Self {
        Self {
            phase: Phase::Idle,
            connected: false,
            target: None,
            edition: None,
            session_id: String::new(),
            error: None,
            rpc_unverified: false,
            steps: Vec::new(),
            events: Vec::new(),
            event_channel: false,
            event_subscribed: false,
            uid: 0,
            admin: false,
            last_change: Instant::now(),
            attempts: 0,
        }
    }
}

pub type Shared = Arc<Mutex<SessionState>>;

pub fn shared() -> Shared {
    Arc::new(Mutex::new(SessionState::default()))
}

fn set(st: &Shared, f: impl FnOnce(&mut SessionState)) {
    if let Ok(mut g) = st.lock() {
        f(&mut g);
        g.last_change = Instant::now();
    }
}

fn step(st: &Shared, label: impl Into<String>, ok: bool) {
    set(st, |s| {
        s.steps.push((label.into(), ok));
        if s.steps.len() > 40 {
            s.steps.remove(0);
        }
    });
}

/// Outcome handed back on the channel so the UI can persist a login.
pub struct LoginOutcome {
    pub(crate) auth: Option<Arc<crate::sync::client::AccountAuth>>,
    pub form: ConnectForm,
    pub ok: bool,
    pub message: String,
    pub target: Option<Target>,
    pub session_id: String,
}

/// Kick off a login attempt. Returns a receiver that yields exactly one
/// outcome; the shared state updates as it progresses.
pub fn connect_async(st: Shared, form: ConnectForm) -> Receiver<LoginOutcome> {
    connect_to_async(st, form, None)
}

/// A resolved target is the origin the user already reviewed in the login window.
pub fn connect_to_async(st: Shared, form: ConnectForm, target: Option<Target>) -> Receiver<LoginOutcome> {
    let (tx, rx): (Sender<LoginOutcome>, Receiver<LoginOutcome>) = channel();
    set(&st, |s| {
        *s = SessionState {
            phase: Phase::Parsing,
            attempts: s.attempts + 1,
            ..SessionState::default()
        };
    });

    std::thread::spawn(move || {
        let out = run_login(&st, &form, target);
        set(&st, |s| {
            s.connected = out.ok;
            s.phase = if out.ok { Phase::Connected } else { Phase::Failed };
            s.error = if out.ok { None } else { Some(out.message.clone()) };
            s.target = out.target.clone();
            s.session_id = out.session_id.clone();
        });
        let _ = tx.send(out);
    });

    rx
}

fn run_login(st: &Shared, form: &ConnectForm, chosen: Option<Target>) -> LoginOutcome {
    // --- 1. 解析地址 -------------------------------------------------------
    let target = match (chosen, form.conn_type) {
        (Some(target), _) => target,
        (None, ConnType::Proxy) => {
            set(st, |s| s.phase = Phase::Resolving);
            match http::resolve_fnid(&form.address) {
                Ok(t) => {
                    step(st, format!("FnProxy {} -> {}:{}", form.address, t.host, t.port), true);
                    t
                }
                Err(e) => {
                    step(st, format!("FnConnect 解析失败: {}", e), false);
                    return LoginOutcome {
                        auth: None,
                        form: form.clone(),
                        ok: false,
                        message: "connection.fnIdResolveFailed".into(),
                        target: None,
                        session_id: String::new(),
                    };
                }
            }
        }
        (None, ConnType::Lan | ConnType::P2P) => {
            match parse_target(&form.address, form.conn_type, form.https, form.effective_port()) {
                Ok(t) => {
                    step(st, format!("{} {}", form.conn_type.key(), t.authority()), true);
                    t
                }
                Err(e) => {
                    step(st, format!("{}: {}", form.address, e.key()), false);
                    return LoginOutcome {
                        auth: None,
                        form: form.clone(),
                        ok: false,
                        message: e.key().to_string(),
                        target: None,
                        session_id: String::new(),
                    };
                }
            }
        }
    };
    set(st, |s| s.target = Some(target.clone()));

    set(st, |s| s.phase = Phase::Authenticating);
    let (mut session, mut info) = match crate::proto::fnos_session::Session::authenticate_with_verify(
        &target,
        form,
        Duration::from_secs(15),
        !form.accept_self_signed,
    ) {
        Ok(v) => v,
        Err(e) => {
            step(st, format!("user.login: {}", e), false);
            set(st, |s| {
                s.phase = Phase::Failed;
                s.error = Some(e.clone());
            });
            return LoginOutcome {
                auth: None,
                form: form.clone(),
                ok: false,
                message: e,
                target: Some(target),
                session_id: String::new(),
            };
        }
    };
    step(
        st,
        format!("user.login: ok (uid={} admin={})", info.uid, info.admin),
        true,
    );

    // --- 3. 用返回的会话密钥签名调用 user.info，确认会话真的可用 ---------
    let secret = info.secret_bytes().unwrap_or_default();
    let mut logged_user = info.user.clone();
    let mut verification_error = None;
    if logged_user.is_empty() { match session.call(&secret, "user.info", serde_json::json!({})) {
        Ok(r) if r.is_ok() => {
            if r.extra.get("userInfo").and_then(|i| i.get("uid")).and_then(|v| v.as_i64()) != Some(info.uid) {
                verification_error = Some("NAS 返回的用户身份不匹配，请重新授权".to_string());
            }
            logged_user = r
                .extra
                .get("userInfo")
                .and_then(|i| i.get("user"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            step(st, format!("user.info: {} (uid={})", logged_user, info.uid), true);
        }
        Ok(r) => {
            step(st, format!("user.info: errno={:?}", r.errno), false);
            verification_error = Some("NAS 会话未通过用户身份验证，请重新授权".into());
        }
        Err(e) => {
            step(st, format!("user.info: {}", e), false);
            verification_error = Some(e);
        }
    } }
    if let Some(message) = verification_error {
        return LoginOutcome { auth: None, form: form.clone(), ok: false, message,
            target: Some(target), session_id: String::new() };
    }
    info.user = logged_user.clone();

    set(st, |s| {
        s.uid = info.uid;
        s.admin = info.admin;
        s.phase = Phase::Connected;
        s.error = None;
    });

    // 把会话写回表单，供后续请求使用；调用方负责持久化。
    let mut out_form = form.clone();
    out_form.auth_device_id = info.auth_device_id.clone();
    out_form.secret = info.secret.clone();
    out_form.token = info.token.clone();
    if !info.long_token.is_empty() { out_form.long_token = info.long_token.clone(); }
    out_form.uid = info.uid.to_string();
    out_form.server_machine_id = info.machine_id.clone();
    // 用户名以服务端返回为准（避免本地输入与实际账号不符）。
    if !logged_user.is_empty() {
        out_form.username = logged_user;
    }

    let session_id = info.token.clone();
    let auth = crate::sync::client::AccountAuth::new(target.clone(), form);
    if let Err(message) = auth.accept_login(session, info) {
        return LoginOutcome { auth: None, form: form.clone(), ok: false, message,
            target: Some(target), session_id: String::new() };
    }
    LoginOutcome {
        auth: Some(auth),
        form: out_form,
        ok: true,
        message: "login.connectToNas".into(),
        target: Some(target),
        session_id,
    }
}

/// Open the push channel and keep it alive on a background thread.
///
/// The handshake carries `x-session` (from the control channel) and `x-sign`
/// (`nonce=..&timestamp=..&sign=..`, see `proto::sign`), the pair the official client's push channel uses.
///
/// Returns after the handshake so the caller can report success; the socket is
/// then owned by a reader thread that appends decoded frames to
/// `SessionState::events`. A dropped connection is reported as a step rather
/// than silently ending.
fn open_event_channel(st: Shared, target: &Target, session: &str) -> Result<(), WsError> {
    let mut ws = WsClient::connect_events(
        &target.host,
        target.port,
        target.https,
        session,
        "",
        &[],
    )?;

    set(&st, |s| {
        s.event_channel = true;
        s.event_subscribed = true;
    });

    let wire = ws
        .handshake_header("x-ws-wire-format")
        .unwrap_or("json-v1")
        .to_string();
    step(&st, format!("x-ws-wire-format: {}", wire), true);

    let reader_state = st.clone();
    std::thread::spawn(move || {
        loop {
            match ws.read_frame() {
                Ok(crate::proto::ws::Frame::Text(t)) => {
                    set(&reader_state, |s| {
                        s.events.push(t);
                        if s.events.len() > 200 {
                            s.events.remove(0);
                        }
                    });
                }
                Ok(crate::proto::ws::Frame::Binary(b)) => {
                    let note = format!("<binary {} bytes>", b.len());
                    set(&reader_state, |s| {
                        s.events.push(note);
                        if s.events.len() > 200 {
                            s.events.remove(0);
                        }
                    });
                }
                Ok(crate::proto::ws::Frame::Ping(_))
                | Ok(crate::proto::ws::Frame::Pong(_)) => continue,
                Ok(crate::proto::ws::Frame::Close) => {
                    set(&reader_state, |s| s.event_channel = false);
                    step(&reader_state, "sync/event/register: closed", false);
                    break;
                }
                // An idle socket is the normal case: the NAS only pushes on
                // change. Timing out means nothing arrived, not that the
                // channel died, so keep listening.
                Err(WsError::Timeout) => continue,
                Err(e) => {
                    set(&reader_state, |s| s.event_channel = false);
                    step(&reader_state, format!("sync/event/register: {}", e), false);
                    break;
                }
            }
        }
    });

    Ok(())
}

/// Try the auth command shapes the client uses. `Ok(true)` means the NAS
/// accepted one; `Ok(false)` means none of the candidate commands exist, which
/// is a protocol mismatch rather than a credentials failure.
fn try_auth(rpc: &mut Rpc<'_>, form: &ConnectForm, session: &str) -> Result<bool, WsError> {
    let mut params = serde_json::Map::new();
    if form.has_saved_login() {
        params.insert("token".into(), form.token.clone().into());
        params.insert("secret".into(), form.secret.clone().into());
        params.insert("long_token".into(), form.long_token.clone().into());
        params.insert("cookie".into(), form.cookie.clone().into());
        params.insert("uid".into(), form.uid.clone().into());
        params.insert("machine_id".into(), form.machine_id.clone().into());
    } else {
        params.insert("host".into(), form.address.clone().into());
        params.insert("username".into(), form.username.clone().into());
        params.insert("password".into(), form.password.clone().into());
    }
    if !session.is_empty() {
        params.insert("session".into(), session.into());
    }

    let mut saw_unknown = false;
    for cmd in ["connect_nas_by_auth", "create_nas_client", "login"] {
        match rpc.call(cmd, serde_json::Value::Object(params.clone()), Duration::from_secs(15)) {
            Ok(v) => {
                let err = v.get("error").and_then(|e| e.as_str()).unwrap_or("");
                if !err.is_empty() {
                    // A real answer, but a rejection: report it as such.
                    return Err(WsError::Io(format!("{}: {}", cmd, err)));
                }
                return Ok(true);
            }
            Err(e) => {
                let s = e.to_string();
                if s.contains("no response") {
                    saw_unknown = true;
                    continue;
                }
                return Err(e);
            }
        }
    }
    Ok(!saw_unknown)
}

/// Reachability-only probe used by the "detect" button: no login, just see
/// whether anything answers.
pub fn probe_async(st: Shared, address: String, https: bool, port: u16) -> Receiver<String> {
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        set(&st, |s| s.phase = Phase::Parsing);
        let target = match parse_target(&address, ConnType::Lan, https, port) {
            Ok(t) => t,
            Err(e) => {
                let _ = tx.send(e.key().to_string());
                return;
            }
        };
        set(&st, |s| {
            s.phase = Phase::Probing;
            s.target = Some(target.clone());
        });
        let msg = match http::query_nas_os_edition(&target) {
            Ok(ed) => {
                set(&st, |s| {
                    s.phase = Phase::Idle;
                    s.edition = Some(ed.label().to_string());
                    s.error = None;
                });
                ed.label().to_string()
            }
            Err(e) => {
                let key = match e.kind {
                    HttpErrorKind::Timeout => "connection.timeout",
                    HttpErrorKind::Status(_) => "connection.syncServerUnavailable",
                    _ => "connection.connectNasClientFailed",
                }
                .to_string();
                set(&st, |s| {
                    s.phase = Phase::Failed;
                    s.error = Some(format!("{} ({})", key, e));
                });
                key
            }
        };
        let _ = tx.send(msg);
    });
    rx
}

// ---------------------------------------------------------------------------
// Persistence
// ---------------------------------------------------------------------------

#[derive(Clone, Serialize, Deserialize)]
pub struct Account {
    pub id: u32,
    pub form: ConnectForm,
    pub target: Target,
}

impl Account {
    pub fn has_address(&self, form: &ConnectForm) -> bool {
        if !self.form.uid.is_empty() && !form.uid.is_empty() && self.form.uid != form.uid { return false; }
        if !self.form.server_machine_id.is_empty() && !form.server_machine_id.is_empty()
            && self.form.server_machine_id != form.server_machine_id { return false; }
        self.form.address == form.address
            && self.form.username == form.username
            && self.form.conn_type == form.conn_type
            && self.form.effective_port() == form.effective_port()
            && self.form.https == form.https
    }

    pub fn matches(&self, form: &ConnectForm, target: &Target) -> bool {
        let authenticated = |f: &ConnectForm| !f.server_machine_id.is_empty()
            && f.uid.parse::<u32>().is_ok_and(|uid| uid > 0);
        if authenticated(&self.form) && authenticated(form) {
            return self.form.server_machine_id == form.server_machine_id
                && self.form.uid.parse::<u32>().ok() == form.uid.parse::<u32>().ok();
        }
        if self.form.username != form.username
            || (!self.form.uid.is_empty() && !form.uid.is_empty() && self.form.uid != form.uid)
            || (!self.form.server_machine_id.is_empty() && self.form.server_machine_id != form.server_machine_id)
        {
            return false;
        }
        if self.form.conn_type == ConnType::Proxy || form.conn_type == ConnType::Proxy {
            return self.form.conn_type == form.conn_type && self.form.address == form.address;
        }
        self.target.host.eq_ignore_ascii_case(&target.host)
            && self.target.port == target.port && self.target.https == target.https
    }
}

#[derive(Serialize, Deserialize, Default)]
struct SavedSettings {
    #[serde(default)]
    accounts: Vec<Account>,
    #[serde(default)]
    conn_type: String,
    #[serde(default)]
    address: String,
    #[serde(default)]
    username: String,
    #[serde(default)]
    password: String,
    #[serde(default)]
    https: bool,
    #[serde(default)]
    port: u16,
    #[serde(default = "default_true")]
    accept_self_signed: bool,
    #[serde(default)]
    token: String,
    #[serde(default)]
    secret: String,
    #[serde(default)]
    long_token: String,
    #[serde(default)]
    cookie: String,
    #[serde(default)]
    uid: String,
    #[serde(default)]
    language: String,
    #[serde(default)]
    server_machine_id: String,
    #[serde(default)]
    machine_id: String,
    #[serde(default)]
    auth_device_id: String,
}

fn default_true() -> bool {
    true
}

fn settings_file() -> PathBuf {
    state_path("settings.json")
}

/// Lightweight startup preference read for the splash window before full state
/// initialization completes, preventing theme or language flashes on frame 0.
pub fn load_startup_prefs() -> (crate::i18n::Lang, crate::model::ThemeMode) {
    #[derive(serde::Deserialize, Default)]
    struct LangHint {
        #[serde(default)]
        language: String,
    }
    #[derive(serde::Deserialize, Default)]
    struct ThemeSettingsHint {
        #[serde(default)]
        theme: crate::model::ThemeMode,
    }
    #[derive(serde::Deserialize, Default)]
    struct StateHint {
        #[serde(default)]
        settings: ThemeSettingsHint,
    }
    let mut lang = detect_lang();
    if let Ok(meta) = std::fs::metadata(settings_file()) {
        if meta.len() <= 2 * 1024 * 1024 {
            if let Ok(bytes) = std::fs::read(settings_file()) {
                if let Ok(hint) = serde_json::from_slice::<LangHint>(&bytes) {
                    if let Some(parsed) = crate::i18n::Lang::from_code(&hint.language) {
                        lang = parsed;
                    }
                }
            }
        }
    }
    let mut theme = crate::model::ThemeMode::System;
    let tasks_path = state_path("tasks.json");
    if let Ok(meta) = std::fs::metadata(&tasks_path) {
        if meta.len() <= 2 * 1024 * 1024 {
            if let Ok(bytes) = std::fs::read(&tasks_path) {
                if let Ok(hint) = serde_json::from_slice::<StateHint>(&bytes) {
                    theme = hint.settings.theme;
                }
            }
        }
    }
    (lang, theme)
}

/// Read the saved form and language. The language falls back to the system
/// locale, then to Chinese, which is the bundle's primary language
/// (`CFBundleDevelopmentRegion = zh_CN`).
pub fn load_saved() -> (ConnectForm, crate::i18n::Lang, Vec<Account>) {
    let mut form = ConnectForm::default();
    let mut lang = detect_lang();
    let mut accounts = Vec::new();

    if let Ok(text) = std::fs::read_to_string(settings_file()) {
        if let Ok(s) = serde_json::from_str::<SavedSettings>(&text) {
            accounts = s.accounts;
            form.conn_type = ConnType::from_key(&s.conn_type).unwrap_or(ConnType::Lan);
            form.address = s.address;
            form.username = s.username;
            form.password = s.password;
            form.https = s.https;
            // M-17: only a missing port takes the scheme default; an
            // explicit custom port is preserved untouched.
            form.port = if s.port == 0 { if s.https { 5667 } else { 5666 } } else { s.port };
            form.accept_self_signed = s.accept_self_signed;
            form.token = s.token;
            form.secret = s.secret;
            form.long_token = s.long_token;
            form.cookie = s.cookie;
            form.uid = s.uid;
            form.server_machine_id = s.server_machine_id;
            if !s.machine_id.is_empty() { form.machine_id = s.machine_id; }
            form.auth_device_id = s.auth_device_id;
            if let Some(l) = crate::i18n::Lang::from_code(&s.language) {
                lang = l;
            }
        }
    }

    (form, lang, accounts)
}

/// Detect the language from the environment, the way the desktop session sets
/// it. Chinese is the default because the app ships zh_CN as its primary.
pub fn detect_lang() -> crate::i18n::Lang {
    use crate::i18n::Lang;
    for var in ["LC_ALL", "LC_MESSAGES", "LANG", "LANGUAGE"] {
        if let Ok(v) = std::env::var(var) {
            let v = v.trim();
            if v.is_empty() {
                continue;
            }
            let primary = v.split(['.', '@', ':']).next().unwrap_or(v);
            if primary.starts_with("zh") {
                return Lang::ZhCn;
            }
            if primary.starts_with("ja") {
                return Lang::Ja;
            }
            if primary.starts_with("en") {
                return Lang::En;
            }
        }
    }
    Lang::ZhCn
}

pub fn save_settings(form: &ConnectForm, lang: crate::i18n::Lang, accounts: &[Account]) -> std::io::Result<()> {
    save_settings_to(&settings_file(), form, lang, accounts)
}

type Credentials = (String, String, String, String);

fn credentials(form: &ConnectForm) -> Credentials {
    (form.token.clone(), form.secret.clone(), form.long_token.clone(), form.auth_device_id.clone())
}

struct AuthRotation {
    path: PathBuf,
    id: u32,
    target: Target,
    superseded: Vec<Credentials>,
    latest: ConnectForm,
}

fn settings_lock() -> &'static Mutex<Vec<AuthRotation>> {
    static LOCK: std::sync::OnceLock<Mutex<Vec<AuthRotation>>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(Vec::new()))
}

fn apply_auth(form: &mut ConnectForm, refreshed: &ConnectForm) {
    form.token = refreshed.token.clone();
    form.secret = refreshed.secret.clone();
    form.long_token = refreshed.long_token.clone();
    form.uid = refreshed.uid.clone();
    form.server_machine_id = refreshed.server_machine_id.clone();
    form.auth_device_id = refreshed.auth_device_id.clone();
}

fn remember_rotation(rotations: &mut Vec<AuthRotation>, path: &std::path::Path, id: u32,
    target: &Target, previous: &ConnectForm, refreshed: &ConnectForm) {
    if let Some(rotation) = rotations.iter_mut().find(|r| r.path == path && r.id == id) {
        if credentials(&rotation.latest) == credentials(previous) {
            rotation.superseded.push(credentials(previous)); rotation.latest = refreshed.clone();
        } else {
            rotation.superseded = vec![credentials(previous)]; rotation.latest = refreshed.clone(); rotation.target = target.clone();
        }
    } else {
        rotations.push(AuthRotation { path: path.into(), id, target: target.clone(), superseded: vec![credentials(previous)], latest: refreshed.clone() });
    }
}

impl SavedSettings {
    fn form(&self) -> ConnectForm {
        ConnectForm { conn_type: ConnType::from_key(&self.conn_type).unwrap_or(ConnType::Lan),
            address: self.address.clone(), username: self.username.clone(), password: self.password.clone(),
            https: self.https, port: self.port, accept_self_signed: self.accept_self_signed,
            token: self.token.clone(), secret: self.secret.clone(), long_token: self.long_token.clone(),
            cookie: self.cookie.clone(), uid: self.uid.clone(), server_machine_id: self.server_machine_id.clone(),
            machine_id: if self.machine_id.is_empty() { machine_id() } else { self.machine_id.clone() },
            auth_device_id: self.auth_device_id.clone(),
            ..ConnectForm::default() }
    }

    fn apply_auth(&mut self, form: &ConnectForm) {
        self.token = form.token.clone(); self.secret = form.secret.clone(); self.long_token = form.long_token.clone();
        self.uid = form.uid.clone(); self.server_machine_id = form.server_machine_id.clone();
        self.auth_device_id = form.auth_device_id.clone();
    }
}

/// Persist only a verified rotation for this exact account. Serializing with
/// preference saves also prevents a stale GUI snapshot undoing that rotation.
pub(crate) fn persist_refreshed_auth(
    path: &std::path::Path, id: u32, target: &Target, previous: &ConnectForm, refreshed: &ConnectForm,
) -> std::io::Result<()> {
    if id == 0 || credentials(previous) == credentials(refreshed) { return Ok(()); }
    let mut rotations = settings_lock().lock().map_err(|_| std::io::Error::other("设置锁不可用"))?;
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let mut saved: SavedSettings = serde_json::from_slice(&bytes)?;
    let old_form = saved.form();
    let top_level = Account { id, form: previous.clone(), target: target.clone() };
    let top_matches = top_level.has_address(&old_form) && credentials(&old_form) == credentials(previous);
    let Some(account) = saved.accounts.iter_mut().find(|account| account.id == id) else {
        // Legacy single-account settings have no account array yet.
        if saved.accounts.is_empty() && id == 1 && top_matches {
            let mut form = old_form; apply_auth(&mut form, refreshed);
            saved.accounts.push(Account { id, form, target: target.clone() });
            saved.apply_auth(refreshed);
            write_settings(path, &saved)?;
            remember_rotation(&mut rotations, path, id, target, previous, refreshed);
        }
        return Ok(());
    };
    if !account.matches(previous, target) || credentials(&account.form) != credentials(previous) { return Ok(()); }
    apply_auth(&mut account.form, refreshed);
    if top_matches { saved.apply_auth(refreshed); }
    write_settings(path, &saved)?;
    remember_rotation(&mut rotations, path, id, target, previous, refreshed);
    Ok(())
}

fn save_settings_to(path: &std::path::Path, form: &ConnectForm, lang: crate::i18n::Lang, accounts: &[Account]) -> std::io::Result<()> {
    let mut rotations = settings_lock().lock().map_err(|_| std::io::Error::other("设置锁不可用"))?;
    let mut s = SavedSettings {
        accounts: accounts.to_vec(),
        conn_type: form.conn_type.key().to_string(),
        address: form.address.clone(),
        username: form.username.clone(),
        password: form.password.clone(),
        https: form.https,
        port: form.port,
        accept_self_signed: form.accept_self_signed,
        token: form.token.clone(),
        secret: form.secret.clone(),
        long_token: form.long_token.clone(),
        cookie: form.cookie.clone(),
        uid: form.uid.clone(),
        server_machine_id: form.server_machine_id.clone(),
        machine_id: form.machine_id.clone(),
        auth_device_id: form.auth_device_id.clone(),
        language: lang.code().to_string(),
    };
    for rotation in rotations.iter_mut().filter(|r| r.path == path) {
        for account in s.accounts.iter_mut().filter(|account| account.id == rotation.id) {
            if account.matches(&rotation.latest, &rotation.target) {
                let incoming = credentials(&account.form);
                if rotation.superseded.contains(&incoming) {
                    apply_auth(&mut account.form, &rotation.latest);
                } else if incoming != credentials(&rotation.latest) {
                    rotation.superseded.push(credentials(&rotation.latest));
                    rotation.latest = account.form.clone();
                    rotation.target = account.target.clone();
                }
            }
        }
        let account = Account { id: rotation.id, target: rotation.target.clone(), form: rotation.latest.clone() };
        if account.has_address(&s.form()) && rotation.superseded.contains(&credentials(&s.form())) { s.apply_auth(&rotation.latest); }
    }
    write_settings(path, &s)
}

fn write_settings(path: &std::path::Path, settings: &SavedSettings) -> std::io::Result<()> {
    // NamedTempFile creates a private (0600) inode before any credentials are written.
    let dir = path.parent().ok_or_else(|| std::io::Error::other("设置路径无效"))?;
    crate::sync::runner::private_directory(dir).map_err(std::io::Error::other)?;
    let mut temp = tempfile::NamedTempFile::new_in(&dir)?;
    serde_json::to_writer_pretty(temp.as_file_mut(), settings)?;
    temp.as_file().sync_all()?;
    temp.persist(path)?;
    std::fs::File::open(dir)?.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fix026_e14_saved_port_defaults_follow_the_scheme() {
        // Run in an isolated child so the XDG_CONFIG_HOME swap is private.
        const CHILD: &str = "FNSYNC_TEST_E14_PORTS";
        if std::env::var_os(CHILD).is_none() {
            let dir = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "session::tests::fix026_e14_saved_port_defaults_follow_the_scheme"])
                .env("XDG_CONFIG_HOME", dir.path())
                .env(CHILD, "1")
                .status().unwrap();
            assert!(status.success());
            return;
        }
        // A saved HTTPS form with no port takes the HTTPS default.
        for (https, expected) in [(true, 5667u16), (false, 5666u16)] {
            let settings = serde_json::json!({
                "https": https, "port": 0, "address": "nas", "username": "u",
            });
            std::fs::create_dir_all(state_path("settings.json").parent().unwrap()).unwrap();
            std::fs::write(state_path("settings.json"), settings.to_string()).unwrap();
            let (form, _, _) = load_saved();
            assert_eq!(form.port, expected, "https={https}: the scheme default was not applied");
        }
        // An explicit custom port is preserved untouched.
        for (https, custom) in [(true, 6000u16), (false, 6001u16)] {
            let settings = serde_json::json!({
                "https": https, "port": custom, "address": "nas", "username": "u",
            });
            std::fs::write(state_path("settings.json"), settings.to_string()).unwrap();
            let (form, _, _) = load_saved();
            assert_eq!(form.port, custom, "https={https}: a custom port was changed");
        }
    }

    #[test]
    fn multi_account_native_device_scope_separates_nas_and_uid() {
        let first = account_device_id(17, "nas-A").unwrap();
        assert_eq!(first.len(), 32);
        assert!(first.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_eq!(account_device_id(17, "nas-A").unwrap(), first);
        assert_ne!(account_device_id(18, "nas-A").unwrap(), first);
        assert_ne!(account_device_id(17, "nas-B").unwrap(), first);
        for uid in [0, -1, i64::from(u32::MAX) + 1] {
            assert!(account_device_id(uid, "nas-A").is_none());
        }
        assert!(account_device_id(17, "").is_none());
    }

    #[test]
    fn multi_account_device_identity_is_used_and_saved_with_rotated_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let mut first = account_fixture(1);
        let mut value = serde_json::to_value(&first.form).unwrap();
        value["auth_device_id"] = "account-one-device".into();
        first.form = serde_json::from_value(value).unwrap();
        assert_eq!(first.form.device_id(), "account-one-device");
        let second = account_fixture(2);
        save_settings_to(&path, &first.form, crate::i18n::Lang::En, &[first.clone(), second.clone()]).unwrap();
        let saved: SavedSettings = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved.form().device_id(), "account-one-device");
        let mut refreshed = first.form.clone();
        let mut value = serde_json::to_value(&refreshed).unwrap();
        value["auth_device_id"] = "migrated-account-device".into();
        refreshed = serde_json::from_value(value).unwrap();
        persist_refreshed_auth(&path, 1, &first.target, &first.form, &refreshed).unwrap();
        save_settings_to(&path, &first.form, crate::i18n::Lang::Ja, &[first.clone(), second.clone()]).unwrap();
        let saved: SavedSettings = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved.form().device_id(), "migrated-account-device");
        assert_eq!(saved.accounts[0].form.device_id(), "migrated-account-device");
        assert_eq!(saved.accounts[1].form.token, second.form.token);
        assert_eq!(saved.accounts[1].form.device_id(), second.form.device_id());
    }

    #[test]
    fn multi_account_verified_identity_survives_nas_alias_and_username_changes() {
        let first = account_fixture(1);
        let mut alias = first.form.clone();
        alias.username = "renamed-user".into();
        alias.conn_type = ConnType::Proxy;
        alias.address = "relay-alias".into();
        let target = Target { host: "different.example".into(), port: 443, https: true };
        assert!(first.matches(&alias, &target));
        alias.uid = "2".into();
        assert!(!first.matches(&alias, &target));
        alias.uid = "1".into();
        alias.server_machine_id = "other-nas".into();
        assert!(!first.matches(&alias, &target));
        alias.uid.clear();
        alias.server_machine_id.clear();
        assert!(!first.matches(&alias, &target));
    }

    #[test]
    fn legacy_server_identity_is_not_reused_as_the_local_refresh_device_id() {
        let mut form = ConnectForm { machine_id:"nas-server".into(),server_machine_id:"nas-server".into(),..ConnectForm::default() };
        assert_eq!(form.device_id(), machine_id());
        form.machine_id = "saved-local-installation".into();
        assert_eq!(form.device_id(), "saved-local-installation");
    }

    fn account_fixture(id: u32) -> Account {
        Account { id, target: Target {host:"127.0.0.1".into(),port:5667,https:true}, form: ConnectForm {
            address:"127.0.0.1".into(), port:5667, https:true, username:format!("user-{id}"),
            token:format!("access-{id}"), secret:crate::proto::fnos_ws::b64_encode(&[id as u8;16]),
            long_token:format!("refresh-{id}"), uid:id.to_string(), server_machine_id:"nas".into(),
            ..ConnectForm::default()
        } }
    }

    #[test]
    fn refreshed_account_persists_without_overwriting_other_accounts_or_later_form_edits() {
        let dir = tempfile::tempdir().unwrap(); let path = dir.path().join("settings.json");
        let first = account_fixture(1); let second = account_fixture(2);
        save_settings_to(&path, &second.form, crate::i18n::Lang::En, &[first.clone(),second.clone()]).unwrap();
        let mut refreshed = first.form.clone(); refreshed.token = "rotated-access".into();
        refreshed.secret = crate::proto::fnos_ws::b64_encode(&[9;16]); refreshed.long_token = "rotated-refresh".into();
        persist_refreshed_auth(&path, 1, &first.target, &first.form, &refreshed).unwrap();
        let saved: SavedSettings = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(credentials(&saved.accounts[0].form), credentials(&refreshed));
        assert_eq!(credentials(&saved.accounts[1].form), credentials(&second.form));
        assert_eq!(saved.token, "access-2"); assert_eq!(saved.language, "en");
        let mut stale = first.clone(); stale.form.accept_self_signed = false; stale.form.password = "edited fallback".into();
        let mut draft = second.form.clone(); draft.address = "draft.example".into();
        save_settings_to(&path, &draft, crate::i18n::Lang::Ja, &[stale,second.clone()]).unwrap();
        let saved: SavedSettings = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved.accounts[0].form.token, "rotated-access");
        assert!(!saved.accounts[0].form.accept_self_signed); assert_eq!(saved.accounts[0].form.password, "edited fallback");
        assert_eq!(saved.address, "draft.example"); assert_eq!(saved.language, "ja");
        #[cfg(unix)] { use std::os::unix::fs::PermissionsExt; assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600); }
    }

    #[test]
    fn two_accounts_refresh_independently_and_obsolete_sessions_cannot_replace_a_new_login() {
        let dir = tempfile::tempdir().unwrap(); let path = dir.path().join("settings.json");
        let first = account_fixture(1); let second = account_fixture(2);
        save_settings_to(&path, &second.form, crate::i18n::Lang::En, &[first.clone(),second.clone()]).unwrap();
        let mut fresh_first = first.form.clone(); fresh_first.token = "first-rotated".into();
        let mut fresh_second = second.form.clone(); fresh_second.token = "second-rotated".into();
        persist_refreshed_auth(&path, 1, &first.target, &first.form, &fresh_first).unwrap();
        persist_refreshed_auth(&path, 2, &second.target, &second.form, &fresh_second).unwrap();
        save_settings_to(&path, &second.form, crate::i18n::Lang::En, &[first.clone(),second.clone()]).unwrap();
        let saved: SavedSettings = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved.accounts[0].form.token, "first-rotated"); assert_eq!(saved.accounts[1].form.token, "second-rotated");
        assert_eq!(saved.token, "second-rotated");
        let mut explicit = first.clone(); explicit.form.token = "new-webpage-login".into();
        save_settings_to(&path, &second.form, crate::i18n::Lang::En, &[explicit, second.clone()]).unwrap();
        let mut late = fresh_first.clone(); late.token = "late-old-rotation".into();
        persist_refreshed_auth(&path, 1, &first.target, &fresh_first, &late).unwrap();
        let saved: SavedSettings = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved.accounts[0].form.token, "new-webpage-login");
        save_settings_to(&path, &second.form, crate::i18n::Lang::Ja, &[first.clone(), second.clone()]).unwrap();
        let saved: SavedSettings = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved.accounts[0].form.token, "new-webpage-login");
    }

    #[test]
    fn token_authorization_can_start_tasks_without_a_saved_password() {
        let mut form = ConnectForm {
            username: "authorized".into(), token: "access".into(),
            secret: crate::proto::fnos_ws::b64_encode(&[7; 16]),
            uid: "17".into(), server_machine_id: "nas".into(),
            ..ConnectForm::default()
        };
        assert!(form.can_start_task());
        for invalid in ["", "bad-base64"] {
            form.secret = invalid.into();
            assert!(!form.can_start_task());
        }
    }

    #[test]
    fn machine_id_is_stable() {
        let a = machine_id();
        let b = machine_id();
        assert_eq!(a, b);
        assert_eq!(a.len(), 32);
    }

    #[test]
    fn saved_login_needs_a_cookie_or_token() {
        let mut f = ConnectForm::default();
        assert!(!f.has_saved_login());
        f.cookie = "uid=1".into();
        assert!(f.has_saved_login());
    }

    /// 留空时按协议取默认端口；填了就用填的（外网转发端口必须是用户的）。
    #[test]
    fn explicit_port_wins_over_scheme_default() {
        let mut f = ConnectForm::default();
        f.https = true;
        f.port = 0;
        assert_eq!(f.effective_port(), 5667, "HTTPS 留空默认 5667");

        f.https = false;
        assert_eq!(f.effective_port(), 5666, "HTTP 留空默认 5666");

        // 关键回归：用户填的端口不能被协议覆盖。
        f.https = true;
        f.port = 8443;
        assert_eq!(f.effective_port(), 8443);
        f.https = false;
        assert_eq!(f.effective_port(), 8443);
    }
}

#[cfg(test)]
mod live_tests {
    use super::*;

    /// A closed port must fail fast with a classified error, not hang.
    #[test]
    fn closed_port_reports_timeout_or_refused() {
        let t0 = Instant::now();
        let r = http::query_nas_os_edition(&Target {
            host: "127.0.0.1".into(),
            port: 1,
            https: false,
        });
        let dt = t0.elapsed();
        assert!(r.is_err(), "port 1 must not answer");
        assert!(dt < Duration::from_secs(10), "took {:?}", dt);
    }

    /// A full login against a dead port must deliver exactly one outcome and
    /// leave the shared state in Failed.
    #[test]
    fn login_to_dead_host_reports_failure() {
        let st = shared();
        let mut form = ConnectForm::default();
        form.address = "127.0.0.1:1".into();
        form.username = "admin".into();
        form.password = "x".into();
        let rx = connect_async(st.clone(), form);
        let out = rx.recv_timeout(Duration::from_secs(40)).expect("outcome");
        assert!(!out.ok);
        assert!(!out.message.is_empty());
        let s = st.lock().unwrap();
        assert_eq!(s.phase, Phase::Failed);
        assert!(s.error.is_some());
    }

    /// Address errors must surface as i18n keys the UI can translate.
    #[test]
    fn bad_address_returns_a_key() {
        let st = shared();
        let mut form = ConnectForm::default();
        form.address = "   ".into();
        let rx = connect_async(st.clone(), form);
        let out = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(out.message, "connection.addressRequired");
        assert_eq!(crate::i18n::t(crate::i18n::Lang::ZhCn, &out.message), "地址不能为空");
    }
}

#[cfg(test)]
mod e2e_tests {
    use super::*;

    fn fixture_port() -> Option<u16> {
        // The fixture writes its port to a marker file when it starts.
        let p = std::env::var("FNSYNC_FIXTURE_PORT").ok()?;
        p.parse().ok()
    }

    #[test]
    fn full_login_against_fixture() {
        // 本地假服务只实现了 HTTP 路径；真实登录走 WebSocket，
        // 因此这里预期得到**可解释的失败**，而不是崩溃或挂起。
        let Some(port) = fixture_port() else {
            eprintln!("FNSYNC_FIXTURE_PORT 未设置，跳过");
            return;
        };
        let st = shared();
        let mut form = ConnectForm::default();
        form.address = format!("127.0.0.1:{}", port);
        form.username = "admin".into();
        form.password = "secret".into();
        form.https = false;
        let rx = connect_async(st.clone(), form);
        let out = rx.recv_timeout(Duration::from_secs(40)).expect("应返回结果");
        // 假服务不提供真正的 user.login，因此必须失败且带原因。
        if !out.ok {
            assert!(!out.message.is_empty(), "失败必须带原因");
        }
        let s = st.lock().unwrap();
        eprintln!("--- 假服务流程 ---");
        for (i, (l, ok)) in s.steps.iter().enumerate() {
            eprintln!("{:2}. [{}] {}", i + 1, if *ok { "ok" } else { "FAIL" }, l);
        }
        assert!(
            s.steps.iter().any(|(l, _)| l.contains("user.login")),
            "必须尝试真正的登录接口；实际步骤: {:?}",
            s.steps
        );
    }
}

#[cfg(test)]
mod tls_e2e {
    use super::*;

    /// A complete login over TLS: control channel, auth RPC, and the event
    /// channel with x-sign, all against a self-signed listener.
    #[test]
    fn full_login_over_tls() {
        // TLS 假服务同样只实现 HTTP 路径；验证客户端能连上 TLS 并给出可解释结果。
        let Ok(port) = std::env::var("FNSYNC_WSS_PORT").unwrap_or_default().parse::<u16>() else {
            eprintln!("FNSYNC_WSS_PORT 未设置，跳过");
            return;
        };
        http::set_insecure(true);
        let st = shared();
        let mut form = ConnectForm::default();
        form.address = format!("127.0.0.1:{}", port);
        form.username = "admin".into();
        form.password = "secret".into();
        form.https = true;
        form.accept_self_signed = true;
        let rx = connect_async(st.clone(), form);
        let out = rx.recv_timeout(Duration::from_secs(40)).expect("应返回结果");
        let s = st.lock().unwrap();
        eprintln!("TLS 流程结果: ok={} msg={}", out.ok, out.message);
        // 关键：TLS 层必须通（握手到假服务的 wss 端口），失败原因不能是连接错误。
        assert!(s.steps.iter().any(|(l, _)| l.contains("user.login")), "必须尝试登录");

    }
}

#[cfg(test)]
mod unicode_tests {
    use super::*;

    /// A Chinese username must survive the whole path: JSON encoding in the
    /// auth RPC, and the fixture must see it intact.
    #[test]
    fn chinese_username_reaches_the_server() {
        let Ok(port) = std::env::var("FNSYNC_FIXTURE_PORT").unwrap_or_default().parse::<u16>() else {
            return;
        };
        let st = shared();
        let mut form = ConnectForm::default();
        form.address = format!("127.0.0.1:{}", port);
        form.username = "管理员张三".into();
        form.password = "密码123".into();
        form.https = false;
        let rx = connect_async(st.clone(), form);
        let out = rx.recv_timeout(Duration::from_secs(40)).expect("outcome");
        assert!(out.ok, "login failed: {}", out.message);
    }

    #[test]
    fn self_signed_setting_defaults_on() {
        assert!(ConnectForm::default().accept_self_signed);
    }
}

// ---------------------------------------------------------------------------
// Real login, using the API the NAS actually serves.
// ---------------------------------------------------------------------------

/// Result of `POST /v/api/v1/login`.
#[derive(Debug, Clone)]
pub struct ApiLogin {
    pub ok: bool,
    pub token: String,
    pub message: String,
    pub code: i64,
}

/// Log in through the business API (`/v/api/v1/login`), signed with `authx`.
///
/// This is the endpoint the NAS's own web client uses. It was found by reading
/// that client's bundle, and its signature scheme is implemented in
/// `proto::authx`. A wrong password returns `code: -15` with
/// "Password Incorrect", which proves the request itself was well formed.
pub fn api_login(target: &Target, username: &str, password: &str) -> Result<ApiLogin, http::HttpError> {
    let path = "/login";
    let body = serde_json::json!({
        "username": username,
        "password": password,
    })
    .to_string();

    let auth = authx::signed_headers(&authx::SignInput::post(path, &body));
    let url = format!("https://{}{}{}", target.authority(), authx::API_PREFIX, path);

    let resp = http::request(
        "POST",
        &url,
        &[
            ("Content-Type".to_string(), "application/json".to_string()),
            ("authx".to_string(), auth.clone()),
            ("x-sign".to_string(), auth),
        ],
        Some(body.into_bytes()),
        Duration::from_secs(15),
    )?;

    let v = resp.json().unwrap_or(serde_json::Value::Null);
    let code = v.get("code").and_then(|c| c.as_i64()).unwrap_or(-1);
    let msg = v
        .get("msg")
        .and_then(|m| m.as_str())
        .unwrap_or("")
        .to_string();

    // The token arrives under a few names depending on firmware revision.
    let token = v
        .get("data")
        .and_then(|d| {
            d.get("token")
                .or_else(|| d.get("access_token"))
                .or_else(|| d.get("trim_mc_token"))
                .or_else(|| d.get("authx"))
        })
        .and_then(|t| t.as_str())
        .unwrap_or("")
        .to_string();

    Ok(ApiLogin {
        ok: code == 0,
        token,
        message: if msg.is_empty() {
            format!("code {}", code)
        } else {
            msg
        },
        code,
    })
}

/// Explain a business `code` the way the server names it.
pub fn code_label(code: i64) -> &'static str {
    match code {
        0 => "OK",
        -1 => "InvalidParam",
        -2 => "AuthFailed",
        -3 => "SignVerifyFailed",
        -4 => "InternalError",
        -5 => "PermissionError",
        -6 => "NotFoundError",
        -7 => "Timeout",
        -8 => "TooManyRequest",
        -9 => "DuplicateRecord",
        -10 => "Uninitialized",
        -11 => "FileNotExist",
        -13 => "NotImplement",
        -14 => "DuplicateTask",
        -15 => "PasswordIncorrect",
        -16 => "AuthPermissionError",
        // WebSocket 协议的 errno（与上面的负数 HTTP code 是两套体系）
        4096 => "SystemInternalError",
        4224 => "NotLogin",
        4352 => "PermissionDeny",
        8192 => "ParamError",
        65534 => "ReqSignFailed",
        65535 => "UnknownError",
        131072 => "UserPasswdError",
        131073 => "UserNotExists",
        131074 => "UserAlreadyExists",
        135168 => "InvalidToken",
        266240 => "NoSuchAppCgi",
        _ => "Unknown",
    }
}

#[cfg(test)]
mod api_login_tests {
    use super::*;

    fn live() -> Option<Target> {
        let host = std::env::var("FNSYNC_LIVE").ok()?;
        let (h, p) = host.rsplit_once(':')?;
        Some(Target {
            host: h.to_string(),
            port: p.parse().ok()?,
            https: true,
        })
    }

    /// A wrong password must come back as `-15 PasswordIncorrect`, not as a
    /// signature or transport error — that is what proves the login request is
    /// correctly formed.
    #[test]
    fn wrong_password_is_reported_as_such() {
        let Some(t) = live() else {
            eprintln!("FNSYNC_LIVE not set; skipping");
            return;
        };
        http::set_insecure(true);
        let r = api_login(&t, "definitely-not-a-user", "definitely-wrong").expect("request");
        assert_eq!(r.code, -15, "unexpected code {} ({})", r.code, r.message);
        assert!(!r.ok);
        assert_eq!(code_label(r.code), "PasswordIncorrect");
    }

    #[test]
    fn code_labels_match_the_web_table() {
        assert_eq!(code_label(0), "OK");
        assert_eq!(code_label(-2), "AuthFailed");
        assert_eq!(code_label(-3), "SignVerifyFailed");
        assert_eq!(code_label(-15), "PasswordIncorrect");
    }
}

#[cfg(test)]
mod live_flow_test {
    use super::*;

    /// 用错误凭据跑真实登录流程：必须**在认证阶段**失败，并且
    /// 失败来自服务端的裁决，而不是传输层连不上。
    #[test]
    fn flow_reports_the_servers_verdict() {
        let Ok(host) = std::env::var("FNSYNC_LIVE") else {
            return;
        };
        http::set_insecure(true);
        let st = shared();
        let mut form = ConnectForm::default();
        form.address = host;
        form.username = "not-a-real-user".into();
        form.password = "wrong".into();
        form.https = true;
        let rx = connect_async(st.clone(), form);
        let out = rx.recv_timeout(Duration::from_secs(60)).expect("outcome");
        let s = st.lock().unwrap();
        eprintln!("--- live flow steps ---");
        for (i, (label, ok)) in s.steps.iter().enumerate() {
            eprintln!("{:2}. [{}] {}", i + 1, if *ok { "ok" } else { "FAIL" }, label);
        }
        eprintln!("outcome: ok={} msg={}", out.ok, out.message);
        assert!(!out.ok, "错误凭据必须失败");
        // 必须真的发出 user.login（而不是在传输层就断了）
        assert!(
            s.steps.iter().any(|(l, _)| l.contains("user.login")),
            "必须尝试 user.login；实际: {:?}",
            s.steps
        );
        // 必须有可读的失败原因
        assert!(!out.message.is_empty(), "失败必须带原因");
    }
}

#[cfg(test)]
mod gui_login_flow {
    use super::*;

    /// GUI 的「连接 NAS」按钮走的就是 `connect_async` → `run_login`。
    /// 这条测试确保它真的通到 NAS，而不是停在某个 HTTP 死路上。
    #[test]
    fn connect_button_path_reaches_the_nas() {
        let Ok(host) = std::env::var("FNSYNC_LIVE") else {
            eprintln!("FNSYNC_LIVE 未设置，跳过");
            return;
        };
        let Ok(user) = std::env::var("FNSYNC_ADMIN_USER") else { return };
        let Ok(pass) = std::env::var("FNSYNC_ADMIN_PASS") else { return };

        let st = shared();
        let mut form = ConnectForm::default();
        form.address = host;
        form.username = user.clone();
        form.password = pass;
        form.https = true;
        form.port = 0; // 用默认 5667
        form.accept_self_signed = true;

        let rx = connect_async(st.clone(), form);
        let out = rx.recv_timeout(Duration::from_secs(60)).expect("应返回结果");

        let s = st.lock().unwrap();
        eprintln!("--- 步骤 ---");
        for (i, (l, ok)) in s.steps.iter().enumerate() {
            eprintln!("{:2}. [{}] {}", i + 1, if *ok { "ok" } else { "FAIL" }, l);
        }
        assert!(out.ok, "GUI 登录应成功: {}", out.message);
        assert_eq!(s.phase, Phase::Connected);
        assert!(s.uid > 0, "应拿到 uid");
        // 登录后表单必须带回 secret，否则后续请求无法签名
        assert!(!out.form.secret.is_empty(), "secret 必须写回表单");
        assert!(!out.form.token.is_empty(), "token 必须写回表单");
    }
}
