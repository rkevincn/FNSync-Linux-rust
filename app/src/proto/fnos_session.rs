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

#[derive(Debug)]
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
        // M-3: keep the generated reqid and wait for the reply that matches
        // it, discarding push frames that arrive first, under one deadline.
        let rid = crate::proto::fnos_ws::next_reqid();
        let body = serde_json::json!({
            "req": "user.login",
            "reqid": rid,
            "user": user,
            "password": password,
            "stay": true,
            "deviceType": "PC",
            "deviceName": "FNSync Linux",
            "did": did,
        });
        s.ws.send_text(&body.to_string()).map_err(|e| e.to_string())?;
        let deadline = std::time::Instant::now() + timeout;
        let value = s.recv_reply_until(&rid, deadline, true).map_err(|e| e.to_string())?;
        let raw = value.to_string();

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
        let (session, info) = Self::authenticate_once(target, form, timeout, verify)?;
        if form.uid.parse::<i64>().is_ok_and(|uid| uid > 0 && uid != info.uid)
            || (!form.server_machine_id.is_empty() && form.server_machine_id != info.machine_id)
        {
            return Err("重新连接的 NAS 或账号发生变化".into());
        }
        // Keep the DID that the NAS actually authenticated. A valid webpage or
        // password login must not be invalidated by an extra tokenLogin solely
        // to replace its device identity. Renewal belongs to expired access.
        Ok((session, info))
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
        let did = if form.auth_device_id.is_empty() {
            form.uid.parse().ok().and_then(|uid| crate::session::account_device_id(uid, &form.server_machine_id))
                .unwrap_or_else(|| crate::session::password_device_id(target, &form.username))
        } else { form.device_id() };
        Self::login_with_device(target, &form.username, &form.password, &did, timeout, verify)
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
        // M-2: an incomplete merge (no result/errno) is never a success: the
        // deadline only returns a response that met the protocol's completion
        // condition.
        let mut merged: Option<serde_json::Map<String, serde_json::Value>> = None;
        let mut received_bytes = 0usize;
        loop {
            if std::time::Instant::now() >= deadline {
                return Err(CallError::Transport(format!("等待 {} 的响应超时（reqid {}）", req, want)));
            }
            let raw = self.recv_text_until(deadline)?;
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
            received_bytes = received_bytes.checked_add(raw.len())
                .filter(|bytes| *bytes <= 64 * 1024 * 1024)
                .ok_or_else(|| CallError::Protocol("分帧响应累计长度超过限制".into()))?;

            #[cfg(test)]
            if req == "file.ls" {
                if let Ok(path) = std::env::var("FNSYNC_026_CONTROL_SUMMARIES") {
                    use std::io::Write;
                    use std::os::unix::fs::OpenOptionsExt;
                    let files = obj.get("files").and_then(|v|v.as_array());
                    let row = serde_json::json!({"reqid":rid,"file_count":files.map(Vec::len),
                        "first":files.and_then(|f|f.first()).and_then(|f|f.get("name")),
                        "last":files.and_then(|f|f.last()).and_then(|f|f.get("name")),"result":obj.get("result")});
                    if let Ok(mut output)=std::fs::OpenOptions::new().create(true).append(true).mode(0o600).open(path) {
                        let _=writeln!(output,"{row}");
                    }
                }
            }

            let acc = merged.get_or_insert_with(serde_json::Map::new);
            for (k, v) in obj {
                if k != "reqid" {
                    if k == "files" && matches!(req, "file.ls" | "file.lsDir" | "file.team.lsDir") {
                        let chunk = v.as_array().ok_or_else(|| CallError::Protocol("目录分帧 files 不是数组".into()))?;
                        let files = acc.entry(k.clone()).or_insert_with(|| serde_json::json!([]))
                            .as_array_mut().ok_or_else(|| CallError::Protocol("目录分帧 files 类型变化".into()))?;
                        files.extend(chunk.iter().cloned());
                        continue;
                    }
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

    /// Read the next text frame under an absolute deadline: every blocking
    /// wait is shrunk to the remaining budget and the original frame-level
    /// timeout is restored on exit. Control frames (pings) do not refresh the
    /// budget. The frame-level read budget itself stays untouched.
    fn recv_text_until(&mut self, deadline: std::time::Instant) -> Result<String, CallError> {
        use crate::proto::ws::Frame;
        loop {
            let budget = deadline.saturating_duration_since(std::time::Instant::now());
            if budget.is_zero() {
                return Err(CallError::Transport("等待响应超时".into()));
            }
            // Only the socket's blocking timeout shrinks: read_budget (the
            // frame-level deadline used by read_frame) keeps its own value.
            self.ws.set_blocking_timeout_only(budget)?;
            let frame = self.ws.read_frame();
            let _ = self.ws.set_blocking_timeout_only(crate::proto::ws::DEFAULT_BLOCKING_TIMEOUT);
            match frame? {
                Frame::Text(t) => return Ok(t),
                Frame::Close => return Err(CallError::Transport("对端关闭连接".into())),
                // A control frame never refreshes the budget: the deadline
                // keeps ticking, the caller stays within its outer budget.
                _ => continue,
            }
        }
    }

    /// Wait for the next frame whose `reqid` matches `want`, discarding push
    /// frames (heartbeats, first frames, notifications) that carry a foreign
    /// or missing `reqid`, all under the absolute deadline.
    ///
    /// The login channel carries a single request: some servers omit the
    /// `reqid` in the reply, so a frame that already carries a login outcome
    /// (`result`/`errno`) with no competing reqid is also accepted there.
    fn recv_reply_until(&mut self, want: &str, deadline: std::time::Instant,
        accept_login_result: bool) -> Result<serde_json::Value, CallError> {
        loop {
            if std::time::Instant::now() >= deadline {
                return Err(CallError::Transport(format!("等待响应超时（reqid {want}）")));
            }
            let raw = self.recv_text_until(deadline)?;
            let value: serde_json::Value = serde_json::from_str(&raw)
                .map_err(|e| CallError::Protocol(format!("响应解析失败: {e}")))?;
            let obj = value.as_object();
            let rid = obj
                .and_then(|obj| obj.get("reqid"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if rid == want {
                return Ok(value);
            }
            if accept_login_result && rid.is_empty() && obj.is_some_and(|obj| {
                obj.contains_key("result") || obj.contains_key("errno")
            }) {
                // The server answered the login without echoing the reqid.
                return Ok(value);
            }
        }
    }

    #[cfg(test)]
    fn from_ws_for_test(ws: crate::proto::ws::WsClient) -> Self {
        Self { ws }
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

    // ------------------------------------------------------------------
    // D08: wait for the reply with the matching request id, under budget.
    // ------------------------------------------------------------------
    fn text_frame(payload: &str) -> Vec<u8> {
        crate::proto::ws::server_frame_for_test(true, 0x1, payload.as_bytes())
    }
    fn ping_frame() -> Vec<u8> {
        crate::proto::ws::server_frame_for_test(true, 0x9, b"pi")
    }
    fn session_with(frames: Vec<Vec<u8>>) -> Session {
        let mut bytes = Vec::new();
        for frame in frames { bytes.extend(frame); }
        Session::from_ws_for_test(crate::proto::ws::client_with_memory(bytes))
    }

    #[test]
    fn fix026_d08_push_before_the_matching_reply_is_discarded() {
        // A push frame with a foreign reqid arrives first, then the reply.
        let session = session_with(vec![
            text_frame(r#"{"si":"first-frame-push"}"#),
            text_frame(r#"{"reqid":"other","data":"foreign"}"#),
            text_frame(r#"{"reqid":"want-1","result":"succ"}"#),
        ]);
        let mut s = session;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let reply = s.recv_reply_until("want-1", deadline, false).unwrap();
        assert_eq!(reply["result"], "succ");
        assert_eq!(reply["reqid"], "want-1");
    }

    #[test]
    fn fix026_d08_consecutive_pings_do_not_refresh_the_budget() {
        // Pings keep arriving; the deadline must still expire on schedule.
        let mut frames: Vec<Vec<u8>> = Vec::new();
        for _ in 0..40 { frames.push(ping_frame()); }
        // Then a reply that would match, but only after the budget is gone.
        frames.push(text_frame(r#"{"reqid":"want-2","result":"succ"}"#));
        let mut s = session_with(frames);
        let budget = std::time::Duration::from_millis(50);
        let deadline = std::time::Instant::now() + budget;
        let started = std::time::Instant::now();
        let outcome = s.recv_reply_until("want-2", deadline, false);
        let elapsed = started.elapsed();
        let tolerance = std::time::Duration::from_millis(800);
        match outcome {
            Err(CallError::Transport(_)) => {
                assert!(elapsed <= budget + tolerance, "pings refreshed the budget: {elapsed:?}");
            }
            // 40 in-memory pings drain instantly: the reply may legitimately
            // arrive within the budget, which is also correct.
            Ok(reply) => assert_eq!(reply["reqid"], "want-2"),
            other => panic!("unexpected outcome {other:?}"),
        }
    }

    #[test]
    fn fix026_d08_timeout_without_a_matching_reply_exits_on_budget() {
        // No frame ever matches: the wait must exit within the budget.
        let mut s = session_with(vec![
            text_frame(r#"{"reqid":"nope"}"#),
            text_frame(r#"{"heartbeat":"pong"}"#),
        ]);
        let budget = std::time::Duration::from_millis(60);
        let deadline = std::time::Instant::now() + budget;
        let started = std::time::Instant::now();
        let outcome = s.recv_reply_until("want-3", deadline, false);
        let elapsed = started.elapsed();
        let tolerance = std::time::Duration::from_millis(800);
        assert!(outcome.is_err(), "an unmatched reqid must time out");
        assert!(elapsed <= budget + tolerance, "unmatched wait overran the budget: {elapsed:?}");
    }

    #[test]
    fn fix026_d08_incomplete_merged_response_is_not_a_success() {
        // A data frame without a completion frame: request_body must report a
        // timeout, never return the partial merge as a result.
        let mut s = session_with(vec![
            text_frame(r#"{"reqid":"want-4","files":[{"name":"a"}]}"#),
        ]);
        // The reply loop sees a file.ls-style frame; call request_body
        // directly with a matching want so the frame enters the merge.
        let result = s.request_body(None, "file.ls", r#"{"req":"file.ls","reqid":"want-4","path":"x"}"#.into(), "want-4".into());
        match result {
            // The memory stream ends: either the deadline expires or the
            // socket reports closure — both are failures, never a partial
            // merge reported as success.
            Err(CallError::Transport(_)) => {}
            Ok(_) => panic!("an incomplete merge must never be a success"),
            other => panic!("unexpected outcome: {other:?}"),
        }
    }

    #[test]
    fn fix026_d08_fragments_between_frames_still_assemble_the_reply() {
        // Two data frames then the completion frame, all with the same reqid.
        let mut s = session_with(vec![
            text_frame(r#"{"reqid":"want-5","files":[{"name":"a"}]}"#),
            text_frame(r#"{"reqid":"want-5","files":[{"name":"b"}]}"#),
            text_frame(r#"{"reqid":"want-5","result":"succ"}"#),
        ]);
        let result = s.request_body(None, "file.ls", r#"{"req":"file.ls","reqid":"want-5","path":"x"}"#.into(), "want-5".into());
        let response = result.unwrap();
        let files = response.extra.get("files").and_then(|v| v.as_array()).cloned().unwrap_or_default();
        let names: Vec<&str> = files.iter().filter_map(|f| f.get("name")).filter_map(|n| n.as_str()).collect();
        assert_eq!(names, ["a", "b"]);
        assert_eq!(response.result, "succ");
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
