//! fnOS 会话：登录、签名、请求/响应。
//!
//! 这是本轮真正跑通的东西。用 `user.wd` 里的账号对 192.0.2.10:5667
//! 实测通过：
//!
//! ```text
//! → {"req":"user.login","reqid":"...","user":"demo-user","password":"..."}
//! ← {"uid":1000,"admin":false,"secret":"MDEyMzQ1Njc4OWFiY2RlZg==",
//!    "token":"synthetic-token...","machineId":"...","result":"succ"}
//!
//! → base64(HMAC-SHA256(secret, body)) + body
//! → {"req":"user.info","reqid":"...","rev":"0.1","data":{}}
//! ← {"userInfo":{"user":"demo-user","uid":1000,...},"result":"succ"}
//! ```
//!
//! 几个关键事实（都是实测，不是推测）：
//!
//! * 登录**不需要**签名，明文 `user`/`password` 直接发。
//!   HTTP 那条 `/v/api/v1/login` 是死路，对任何输入都返回 `-15`。
//! * 登录成功后返回的 `secret` 是后续请求签名的 HMAC 密钥。
//! * 每次登录 `secret` 都不同，是会话级的。
//! * 未签名请求一律返回 `65534 E_REQ_SIGN`。
//! * 签名是「base64 签名直接拼在 JSON 前面」，不是 JSON 字段。

use std::time::Duration;

use serde::Deserialize;

use crate::proto::fnos_ws::{b64_decode, b64_encode, hmac_sha256, Request, Response};

fn flat_request(req: &str, fields: serde_json::Value) -> Result<(String, String), String> {
    let mut fields = fields.as_object().cloned().ok_or("RPC 参数必须是对象")?;
    if ["req","reqid","rev","data"].iter().any(|k| fields.contains_key(*k)) {
        return Err("RPC 参数包含保留字段".into());
    }
    let rid = crate::proto::fnos_ws::next_reqid();
    fields.insert("req".into(),req.into());
    fields.insert("reqid".into(),rid.clone().into());
    Ok((serde_json::Value::Object(fields).to_string(),rid))
}

/// 登录结果。
#[derive(Debug, Clone, Deserialize)]
pub struct LoginInfo {
    pub uid: i64,
    #[serde(default)]
    pub admin: bool,
    #[serde(default)]
    pub secret: String,
    #[serde(default)]
    pub token: String,
    #[serde(default, rename = "longToken", alias = "long_token")]
    pub long_token: String,
    #[serde(default)]
    pub user: String,
    #[serde(default, rename = "machineId")]
    pub machine_id: String,
    #[serde(default)]
    pub result: String,
    #[serde(default)]
    pub errno: Option<i64>,
    /// Local evidence of the DID used by this login; never supplied by the NAS.
    #[serde(skip)]
    pub(crate) auth_device_id: String,
}

impl LoginInfo {
    pub fn is_ok(&self) -> bool {
        self.result == "succ"
    }

    /// `secret` 是 base64 的 16 字节会话密钥。
    pub fn secret_bytes(&self) -> Option<Vec<u8>> {
        b64_decode(&self.secret)
    }
}

pub(crate) enum CallError {
    Transport(String),
    Protocol(String),
}
impl std::fmt::Display for CallError {
    fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result {
        match self { Self::Transport(s)|Self::Protocol(s)=>f.write_str(s) }
    }
}
impl From<crate::proto::ws::WsError> for CallError {
    fn from(error:crate::proto::ws::WsError)->Self {
        use crate::proto::ws::WsError;
        match error {
            WsError::Io(_) | WsError::Tls(_) | WsError::Timeout => Self::Transport(error.to_string()),
            _ => Self::Protocol(error.to_string()),
        }
    }
}

/// 一个已登录的 fnOS WebSocket 会话。
///
/// 复用 `proto::ws` 里已经支持 TLS 的客户端（真实 NAS 的 5667 只收 HTTPS）。
pub struct Session {
    ws: crate::proto::ws::WsClient,
}

impl Session {
    /// 连接并登录。`tls` 对真实 NAS 必须是 `true`。
    pub fn login(
        host: &str,
        port: u16,
        tls: bool,
        user: &str,
        password: &str,
        timeout: Duration,
    ) -> Result<(Session, LoginInfo), String> {
        Self::login_with_verify(host, port, tls, user, password, timeout, !crate::proto::http::insecure())
    }

    pub fn login_with_verify(
        host: &str,
        port: u16,
        tls: bool,
        user: &str,
        password: &str,
        timeout: Duration,
        verify: bool,
    ) -> Result<(Session, LoginInfo), String> {
        let target = crate::proto::addr::Target { host: host.into(), port, https: tls };
        let did = crate::session::password_device_id(&target, user);
        Self::login_with_device(&target, user, password, &did, timeout, verify)
    }

    pub(crate) fn login_with_device(
        target: &crate::proto::addr::Target,
        user: &str,
        password: &str,
        did: &str,
        timeout: Duration,
        verify: bool,
    ) -> Result<(Session, LoginInfo), String> {
        let ws = crate::proto::ws::WsClient::connect_with_verify(
            &target.host,
            target.port,
            target.https,
            "/websocket?type=main",
            "",
            &[],
            timeout,
            verify,
        )
        .map_err(|e| format!("握手失败: {}", e))?;

        let mut s = Session { ws };

        // 登录本身不签名，且字段与 req 平级（不是嵌在 data 里）：
        //   {"req":"user.login","reqid":"...","user":"...","password":"..."}
        // 实测把它包进 data 会被判 8192 E_PARAM_ERROR。
        let body = serde_json::json!({
            "req": "user.login",
            "reqid": crate::proto::fnos_ws::next_reqid(),
            "user": user,
            "password": password,
            "stay": true,
            "deviceType": "PC",
            "deviceName": "FNSync Linux",
            "did": did,
        });
        s.ws.send_text(&body.to_string()).map_err(|e| e.to_string())?;

        let raw = s.recv_text().map_err(|e| e.to_string())?;

        let mut info = parse_password_login_reply(&raw)?;
        info.auth_device_id = did.into();
        Ok((s, info))
    }

    /// Use the fnOS webpage session APIs also used by the GPL peer client.
    /// Legacy password settings remain usable until saved authorization works.
    pub(crate) fn authenticate_with_verify(
        target: &crate::proto::addr::Target,
        form: &crate::session::ConnectForm,
        timeout: Duration,
        verify: bool,
    ) -> Result<(Session, LoginInfo), String> {
        let login = Self::authenticate_once(target, form, timeout, verify)?;
        Self::bind_account_device(target, form, login, timeout, verify)
    }

    fn authenticate_once(
        target: &crate::proto::addr::Target,
        form: &crate::session::ConnectForm,
        timeout: Duration,
        verify: bool,
    ) -> Result<(Session, LoginInfo), String> {
        if form.has_restorable_login() {
            match Self::restore_with_verify(target, form, timeout, verify) {
                Ok(login) => return Ok(login),
                Err(error) if form.password.is_empty() || form.username.trim().is_empty() => return Err(error),
                Err(_) => {}
            }
        }
        if form.password.is_empty() || form.username.trim().is_empty() {
            return Err("保存的 NAS 授权不可用，请重新授权".into());
        }
        let did = if form.auth_device_id.is_empty() && form.uid.is_empty() {
            crate::session::password_device_id(target, &form.username)
        } else { form.device_id() };
        Self::login_with_device(target, &form.username, &form.password, &did, timeout, verify)
    }

    fn bind_account_device(
        target: &crate::proto::addr::Target,
        form: &crate::session::ConnectForm,
        (mut session, mut info): (Session, LoginInfo),
        timeout: Duration,
        verify: bool,
    ) -> Result<(Session, LoginInfo), String> {
        if form.uid.parse::<i64>().is_ok_and(|uid| uid > 0 && uid != info.uid)
            || (!form.server_machine_id.is_empty() && form.server_machine_id != info.machine_id)
        {
            return Err("重新连接的 NAS 或账号发生变化".into());
        }
        // A saved DID belongs to these credentials. Never replace it just by
        // changing the sync header, or while an old recovery transaction exists.
        if !form.auth_device_id.is_empty() { return Ok((session, info)); }
        let Some(did) = crate::session::account_device_id(info.uid, &info.machine_id) else {
            // Old servers may omit NAS identity. Keep the actual password DID
            // rather than registering this session with the installation ID.
            return Ok((session, info));
        };
        if info.auth_device_id == did { return Ok((session, info)); }
        if !info.long_token.is_empty() {
            let si = session.call_plain_fields("util.getSI", serde_json::json!({}))?;
            let si = si.si.filter(|s| !s.is_empty()).ok_or("NAS 未返回连接身份")?;
            let mut key = info.secret_bytes().filter(|k| !k.is_empty()).ok_or("登录返回的签名密钥无效")?;
            session.refresh_login(&mut info, &mut key, &si, &did)?;
            session.verify_identity(&mut info, &key)?;
        } else if !form.password.is_empty() && !form.username.trim().is_empty() {
            let (next, next_info) = Self::login_with_device(target, &form.username, &form.password, &did, timeout, verify)?;
            if next_info.uid != info.uid || next_info.machine_id != info.machine_id {
                return Err("重新连接的 NAS 或账号发生变化".into());
            }
            session = next; info = next_info;
        } else {
            // Token-only legacy authorization cannot be rebound safely. Keep
            // its original DID until the user grants renewable authorization.
            info.auth_device_id.clear();
        }
        Ok((session, info))
    }

    pub(crate) fn restore_with_verify(
        target: &crate::proto::addr::Target,
        form: &crate::session::ConnectForm,
        timeout: Duration,
        verify: bool,
    ) -> Result<(Session, LoginInfo), String> {
        if !form.has_restorable_login() { return Err("保存的 NAS 授权缺少有效凭据，请重新授权".into()); }
        let mut key = b64_decode(&form.secret).ok_or("保存的 NAS 签名密钥无效，请重新授权")?;
        let ws = crate::proto::ws::WsClient::connect_with_verify(
            &target.host, target.port, target.https, "/websocket?type=main", "", &[], timeout, verify,
        ).map_err(|e| format!("握手失败: {e}"))?;
        let mut session = Self { ws };
        let si = session.call_plain_fields("util.getSI", serde_json::json!({}))?;
        let si = si.si.filter(|s| !s.is_empty()).ok_or("NAS 未返回连接身份")?;
        let mut info = LoginInfo {
            uid: form.uid.parse().map_err(|_| "保存的 NAS 用户身份无效")?, admin: false,
            secret: form.secret.clone(), token: form.token.clone(), long_token: form.long_token.clone(),
            user: String::new(), machine_id: form.server_machine_id.clone(), result: "succ".into(), errno: None,
            auth_device_id: form.device_id(),
        };
        let auth = session.call_fields(&key, "user.authToken", serde_json::json!({"token":info.token,"si":si}))?;
        if !auth.is_ok() {
            if form.long_token.is_empty() { return Err("NAS 授权已到期，请重新授权".into()); }
            session.refresh_login(&mut info, &mut key, &si, &form.device_id())?;
        }
        session.verify_identity(&mut info, &key)?;
        Ok((session, info))
    }

    fn refresh_login(&mut self, info: &mut LoginInfo, key: &mut Vec<u8>, si: &str, did: &str) -> Result<(), String> {
        let refreshed = self.call_fields(key, "user.tokenLogin", serde_json::json!({
            "token":info.long_token,"si":si,"deviceType":"PC","deviceName":"FNSync Linux","did":did,
        }))?;
        if !refreshed.is_ok() { return Err("NAS 续期授权已被拒绝，请重新授权".into()); }
        if refreshed.extra.get("uid").and_then(|v| v.as_i64()) != Some(info.uid) {
            return Err("重新连接的 NAS 或账号发生变化".into());
        }
        if let Some(machine) = refreshed.extra.get("machineId").and_then(|v| v.as_str()) {
            if machine != info.machine_id { return Err("重新连接的 NAS 或账号发生变化".into()); }
        }
        info.token = refreshed.extra.get("token").and_then(|v| v.as_str())
            .filter(|s| !s.is_empty()).ok_or("NAS 续期未返回有效令牌，请重新授权")?.into();
        if let Some(secret) = refreshed.extra.get("secret").and_then(|v| v.as_str()) {
            *key = b64_decode(secret).filter(|k| !k.is_empty()).ok_or("NAS 续期返回的签名密钥无效")?;
            info.secret = secret.into();
        }
        if let Some(token) = refreshed.extra.get("longToken").or_else(|| refreshed.extra.get("long_token")).and_then(|v| v.as_str()) {
            if !token.is_empty() { info.long_token = token.into(); }
        }
        info.admin = refreshed.extra.get("admin").and_then(|v| v.as_bool()).unwrap_or(false);
        let verified = self.call_fields(key, "user.authToken", serde_json::json!({"token":info.token,"si":si}))?;
        if !verified.is_ok() { return Err("NAS 续期会话未通过验证，请重新授权".into()); }
        info.auth_device_id = did.into();
        Ok(())
    }

    fn verify_identity(&mut self, info: &mut LoginInfo, key: &[u8]) -> Result<(), String> {
        let user = self.call_fields(key, "user.info", serde_json::json!({}))?;
        if !user.is_ok() { return Err("NAS 用户身份验证失败，请重新授权".into()); }
        let user = user.extra.get("userInfo").ok_or("NAS 用户响应缺少身份")?;
        if user.get("uid").and_then(|v| v.as_i64()) != Some(info.uid) {
            return Err("重新连接的 NAS 或账号发生变化".into());
        }
        info.user = user.get("user").and_then(|v| v.as_str()).unwrap_or("").into();
        let machine = self.call_fields(key, "appcgi.sysinfo.getMachineId", serde_json::json!({}))?;
        let machine_id = machine.data.as_ref().and_then(|v| v.get("machineId"))
            .or_else(|| machine.extra.get("machineId")).and_then(|v| v.as_str());
        if !machine.is_ok() || machine_id != Some(info.machine_id.as_str()) {
            return Err("重新连接的 NAS 或账号发生变化".into());
        }
        Ok(())
    }

    /// 发一个已签名的请求并等待**属于它的**响应。
    ///
    /// 服务端会主动推送首帧 `{"si":...}`、心跳 `{"res":"pong"}` 以及
    /// 异步通知；只读下一条文本帧就会拿错响应。这里按 `reqid` 匹配，
    /// 并把无 `reqid` 的推送帧丢弃。
    pub fn call(
        &mut self,
        secret: &[u8],
        req: &str,
        data: serde_json::Value,
    ) -> Result<Response, String> {
        let msg = Request::new(req, data);
        self.call_body(secret,req,msg.to_json(),msg.reqid).map_err(|e|e.to_string())
    }

    /// Legacy file.* APIs take business fields at the top level, unlike appcgi.
    pub fn call_fields(&mut self, secret: &[u8], req: &str, fields: serde_json::Value) -> Result<Response, String> {
        self.call_fields_checked(secret,req,fields).map_err(|e| e.to_string())
    }

    pub(crate) fn call_fields_checked(&mut self, secret: &[u8], req: &str, fields: serde_json::Value) -> Result<Response,CallError> {
        let (body,rid) = flat_request(req,fields).map_err(CallError::Protocol)?;
        self.call_body(secret,req,body,rid)
    }

    fn call_plain_fields(&mut self, req: &str, fields: serde_json::Value) -> Result<Response, String> {
        let (body, rid) = flat_request(req, fields)?;
        self.request_body(None, req, body, rid).map_err(|e| e.to_string())
    }

    fn call_body(&mut self, secret: &[u8], req: &str, body: String, want: String) -> Result<Response, CallError> {
        self.request_body(Some(secret), req, body, want)
    }

    fn request_body(&mut self, secret: Option<&[u8]>, req: &str, body: String, want: String) -> Result<Response, CallError> {
        let frame = match secret {
            Some(secret) => format!("{}{}", b64_encode(&hmac_sha256(secret, body.as_bytes())), body),
            None => body,
        };
        self.ws.send_text(&frame)?;

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);

        // 一个请求可能收到**多帧**：先发数据帧 `{files:[...]}`，
        // 再发完成帧 `{result:"succ", reqid}`。之前只取第一帧，
        // 于是既拿不到 result，也会把下一帧当成本次应答，导致整体错位。
        let mut merged: Option<serde_json::Map<String, serde_json::Value>> = None;
        loop {
            if std::time::Instant::now() >= deadline {
                // 超时但已收到数据帧：把它当作结果返回（有些接口不发完成帧）。
                if let Some(m) = merged {
                    let v = serde_json::Value::Object(m);
                    return serde_json::from_value(v)
                        .map_err(|e| CallError::Protocol(format!("响应解析失败: {}", e)));
                }
                return Err(CallError::Transport(format!("等待 {} 的响应超时（reqid {}）", req, want)));
            }
            let raw = self.recv_text()?;
            let value: serde_json::Value = match serde_json::from_str(&raw) {
                Ok(v) => v,
                Err(e) => return Err(CallError::Protocol(format!("响应解析失败: {}", e))),
            };
            let Some(obj) = value.as_object() else { continue };

            // 心跳与首帧没有 reqid，属于推送，丢弃。
            let rid = obj.get("reqid").and_then(|v| v.as_str()).unwrap_or("");
            if rid.is_empty() || rid != want {
                continue;
            }

            let acc = merged.get_or_insert_with(serde_json::Map::new);
            for (k, v) in obj {
                if k != "reqid" {
                    acc.insert(k.clone(), v.clone());
                }
            }

            // 出现 result 即视为本次请求完成。
            if acc.contains_key("result") || acc.contains_key("errno") {
                let v = serde_json::Value::Object(merged.take().unwrap());
                return serde_json::from_value(v)
                    .map_err(|e| CallError::Protocol(format!("响应解析失败: {}", e)));
            }
        }
    }

    fn recv_text(&mut self) -> Result<String, CallError> {
        use crate::proto::ws::Frame;
        loop {
            match self.ws.read_frame()? {
                Frame::Text(t) => return Ok(t),
                Frame::Close => return Err(CallError::Transport("对端关闭连接".into())),
                _ => continue,
            }
        }
    }
}




/// 用 `user.wd` 那种 `key=value` 格式读取凭据。
pub fn load_credentials(path: &std::path::Path) -> Option<(String, String)> {
    let text = std::fs::read_to_string(path).ok()?;
    let mut user = None;
    let mut pass = None;
    for line in text.lines() {
        let line = line.trim();
        if let Some((k, v)) = line.split_once('=') {
            match k.trim() {
                "user" => user = Some(v.trim().to_string()),
                "password" => pass = Some(v.trim().to_string()),
                _ => {}
            }
        }
    }
    Some((user?, pass?))
}

fn parse_password_login_reply(raw: &str) -> Result<LoginInfo, String> {
    let response: serde_json::Value =
        serde_json::from_str(raw).map_err(|_| "登录响应解析失败")?;
    if let Some(errno) = response["errno"].as_i64().filter(|&code| code != 0) {
        let name = crate::session::code_label(errno);
        return Err(format!("服务端拒绝登录: errno={errno} ({name})"));
    }
    if response["isTwofaEnforced"].as_bool() == Some(true)
        && response["token"].as_str().unwrap_or_default().is_empty()
    {
        return Err("此账号需要两步验证，请在图形界面使用网页授权".into());
    }
    let info: LoginInfo = serde_json::from_value(response).map_err(|_| "登录响应解析失败")?;
    if !info.is_ok() {
        return Err("登录失败：服务器未确认登录".into());
    }
    Ok(info)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn review_fix_password_login_reports_server_errno_before_twofa() {
        let error = parse_password_login_reply(
            r#"{"errno":131072,"isTwofaEnforced":true,"twofaSecret":"secret-example","accessToken":"ticket-example"}"#,
        )
        .unwrap_err();
        assert!(error.contains("UserPasswdError"));
        assert!(!error.contains("两步验证"));
        assert!(!error.contains("secret-example") && !error.contains("ticket-example"));
    }

    #[test]
    fn review_fix_password_login_zero_errno_allows_twofa_challenge() {
        let error = parse_password_login_reply(
            r#"{"errno":0,"isTwofaEnforced":true,"twofaSecret":"secret-example"}"#,
        )
        .unwrap_err();
        assert!(error.contains("两步验证"));
        assert!(!error.contains("secret-example"));
    }

    #[test]
    fn review_fix_password_login_zero_errno_allows_success() {
        let info = parse_password_login_reply(
            r#"{"errno":0,"uid":1000,"result":"succ","token":"session"}"#,
        )
        .unwrap();
        assert!(info.is_ok());
        assert_eq!(info.uid, 1000);
        assert_eq!(info.token, "session");
    }

    #[test]
    fn password_login_distinguishes_two_factor_challenges() {
        for response in [
            r#"{"result":"succ","isTwofaEnforced":true,"isBindTwofaSecret":false,"twofaSecret":"secret-example","accessToken":"ticket-example"}"#,
            r#"{"result":"succ","isTwofaEnforced":true,"isBindTwofaSecret":true,"token":""}"#,
        ] {
            let error = parse_password_login_reply(response).unwrap_err();
            assert!(error.contains("两步验证"));
            assert!(!error.contains("secret-example") && !error.contains("ticket-example"));
        }
        assert!(parse_password_login_reply(r#"{"uid":1000,"result":"succ","isTwofaEnforced":true,"token":"session"}"#).unwrap().is_ok());
        assert!(parse_password_login_reply(r#"{"errno":131072}"#).unwrap_err().contains("UserPasswdError"));
        assert!(parse_password_login_reply("invalid").is_err());
    }

    #[test]
    fn directory_rpc_path_is_top_level_and_reserved_fields_cannot_be_replaced() {
        let (body,rid) = flat_request("file.ls",serde_json::json!({"path":"vol2/1001/share"})).unwrap();
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["path"],"vol2/1001/share");
        assert_eq!(value["req"],"file.ls");
        assert_eq!(value["reqid"],rid);
        assert!(value.get("data").is_none());
        assert!(flat_request("file.ls",serde_json::json!({"req":"user.login"})).is_err());
    }

    #[test]
    fn parses_a_real_login_response() {
        // Response shape with synthetic credentials.
        let raw = r#"{"uid":1000,"admin":false,"secret":"MDEyMzQ1Njc4OWFiY2RlZg==",
                      "token":"synthetic-login-token-for-parser-tests",
                      "machineId":"0123456789abcdef0123456789abcdef01234567","result":"succ",
                      "reqid":"6b0d69ae000200000000000000000000"}"#;
        let info: LoginInfo = serde_json::from_str(raw).unwrap();
        assert!(info.is_ok());
        assert_eq!(info.uid, 1000);
        assert!(!info.admin);
        assert_eq!(info.secret_bytes().unwrap().len(), 16);
    }

    #[test]
    fn reads_credentials_file() {
        let p = std::env::temp_dir().join("fn_cred_test.wd");
        std::fs::write(&p, "user=demo-user\npassword=abc\n").unwrap();
        let (u, pw) = load_credentials(&p).unwrap();
        assert_eq!(u, "demo-user");
        assert_eq!(pw, "abc");
        let _ = std::fs::remove_file(&p);
    }

}

#[cfg(test)]
mod live_tests {
    use super::*;

    fn live() -> Option<(String, u16)> {
        let host = std::env::var("FNSYNC_LIVE").ok()?;
        let (h, p) = host.rsplit_once(':')?;
        Some((h.to_string(), p.parse().ok()?))
    }

    fn creds() -> Option<(String, String)> {
        let p = std::path::Path::new("../user.wd");
        load_credentials(p)
    }

    /// 真实登录：拿到 uid、secret，并验证 secret 是 16 字节。
    #[test]
    fn real_login_succeeds() {
        let (Some((h, p)), Some((u, pw))) = (live(), creds()) else {
            eprintln!("FNSYNC_LIVE 或 user.wd 不可用，跳过");
            return;
        };
        let (_, info) = Session::login(&h, p, true, &u, &pw, Duration::from_secs(15))
            .expect("login should succeed");
        assert!(info.is_ok());
        assert!(info.uid > 0, "uid={}", info.uid);
        assert_eq!(info.secret_bytes().unwrap().len(), 16, "secret 应为 16 字节");
        assert!(!info.token.is_empty(), "token 不应为空");
    }

    /// 登录后用签名调用 `user.info`，应返回本次登录的用户名。
    #[test]
    fn signed_user_info_returns_the_logged_in_user() {
        let (Some((h, p)), Some((u, pw))) = (live(), creds()) else {
            return;
        };
        let (mut s, info) = Session::login(&h, p, true, &u, &pw, Duration::from_secs(15))
            .expect("login");
        let secret = info.secret_bytes().unwrap();
        let r = s
            .call(&secret, "user.info", serde_json::json!({}))
            .expect("call");
        assert!(r.is_ok(), "user.info 失败: {:?} {:?}", r.errno, r.errmsg);
        // user.info 把 userInfo 放在顶层，不在 data 里。
        let info = r.extra.get("userInfo").cloned();
        let name = info.as_ref().and_then(|i| i.get("user")).and_then(|v| v.as_str());
        assert_eq!(name, Some(u.as_str()), "返回的用户名应与登录的一致");
    }

    /// 未签名的请求必须被拒（65534 E_REQ_SIGN），证明签名确实生效。
    #[test]
    fn unsigned_request_is_rejected() {
        let (Some((h, p)), Some((u, pw))) = (live(), creds()) else {
            return;
        };
        let (mut s, _) = Session::login(&h, p, true, &u, &pw, Duration::from_secs(15))
            .expect("login");
        // 直接用空密钥签名，等价于错误签名
        let r = s
            .call(b"wrong-key-000000", "user.info", serde_json::json!({}))
            .expect("call");
        assert!(!r.is_ok());
        assert_eq!(r.errno, Some(65534), "应为 E_REQ_SIGN");
    }
}

#[cfg(test)]
mod admin_tests {
    use super::*;

    /// 用管理员账号登录，验证 admin 标志和组。
    #[test]
    fn admin_account_is_recognised() {
        let Ok(host) = std::env::var("FNSYNC_LIVE") else { return };
        let Ok(h) = std::env::var("FNSYNC_ADMIN_USER") else {
            eprintln!("FNSYNC_ADMIN_USER 未设置，跳过");
            return;
        };
        let Ok(pw) = std::env::var("FNSYNC_ADMIN_PASS") else { return };
        let (hp, pp) = host.rsplit_once(':').unwrap();
        let port: u16 = pp.parse().unwrap();

        let (mut s, info) = Session::login(hp, port, true, &h, &pw, Duration::from_secs(15))
            .expect("管理员登录");
        assert!(info.admin, "该账号应为管理员");

        let secret = info.secret_bytes().unwrap();
        let r = s.call(&secret, "user.info", serde_json::json!({})).expect("call");
        let g = r.extra.get("userInfo").and_then(|i| i.get("groups"))
            .and_then(|v| v.as_array()).cloned().unwrap_or_default();
        let names: Vec<&str> = g.iter().filter_map(|x| x.as_str()).collect();
        assert!(names.contains(&"Administrators"), "组: {:?}", names);
    }

    /// 备份接口的真实状态：storage.list 与 nas.find 存在（succ），
    /// task.list 返回参数错误 —— 如实记录，不假装成功。
    #[test]
    fn backup_endpoints_report_their_real_state() {
        let Ok(host) = std::env::var("FNSYNC_LIVE") else { return };
        let Ok(h) = std::env::var("FNSYNC_ADMIN_USER") else { return };
        let Ok(pw) = std::env::var("FNSYNC_ADMIN_PASS") else { return };
        let (hp, pp) = host.rsplit_once(':').unwrap();
        let port: u16 = pp.parse().unwrap();
        let (mut s, info) = Session::login(hp, port, true, &h, &pw, Duration::from_secs(15)).unwrap();
        let secret = info.secret_bytes().unwrap();

        let storage = s.call(&secret, "appcgi.backup.storage.list", serde_json::json!({})).unwrap();
        assert!(storage.is_ok(), "storage.list 应可调用: {:?}", storage.errno);

        let nas = s.call(&secret, "appcgi.backup.nas.find", serde_json::json!({})).unwrap();
        assert!(nas.is_ok(), "nas.find 应可调用: {:?}", nas.errno);

        let tasks = s
            .call(
                &secret,
                "appcgi.backup.task.list",
                serde_json::json!({"direction": "BackupLocalData"}),
            )
            .unwrap();
        // 文档记录的事实：当前固件下返回 100000002。
        // 若某天它成功了，这条断言会提醒我们去补真正的解析。
        if tasks.is_ok() {
            eprintln!("注意：task.list 现在可用了，返回 {:?}", tasks.data);
        } else {
            assert_eq!(tasks.errno, Some(100000002), "预期参数错误");
        }
    }
}

#[cfg(test)]
mod file_api_tests {
    use super::*;

    fn live() -> Option<(String, u16, String, String)> {
        let host = std::env::var("FNSYNC_LIVE").ok()?;
        let user = std::env::var("FNSYNC_ADMIN_USER").ok()?;
        let pass = std::env::var("FNSYNC_ADMIN_PASS").ok()?;
        let (h, p) = host.rsplit_once(':')?;
        Some((h.to_string(), p.parse().ok()?, user, pass))
    }

    /// `file.lsDir` 会先发数据帧再发完成帧；`call` 必须把两帧合并。
    /// 这是修复 reqid 格式 + 多帧处理后的回归测试。
    #[test]
    fn ls_dir_returns_the_shared_root() {
        let Some((h, port, u, p)) = live() else {
            eprintln!("FNSYNC_LIVE 未设置，跳过");
            return;
        };
        let (mut s, info) = Session::login(&h, port, true, &u, &p, Duration::from_secs(15))
            .expect("登录");
        let secret = info.secret_bytes().unwrap();

        let r = s
            .call(&secret, "file.lsDir", serde_json::json!({"path": "/"}))
            .expect("lsDir 应当有响应");

        assert!(r.is_ok(), "lsDir 失败: {:?}", r.errno);
        // 两帧合并后，顶层就有 files
        let files = r.extra.get("files").and_then(|v| v.as_array());
        assert!(files.is_some(), "响应应包含 files 数组: {:?}", r.extra);
        eprintln!("共享根条目数: {}", files.unwrap().len());
    }
}
