//! HTTP client for the fnOS endpoints the original talks to.
//!
//! Endpoints the shipped client uses:
//!
//! * `https://{fnid_host}/api/v1/fn/con` — FnConnect id → address
//! * `https://appversion.fnnas.com/api/v1/check-update/com.fn-sync-client/...`
//! * `https://event.fnnas.com/api/v1/fe`
//!
//! The macOS build ignores certificate errors during the WebSocket handshake because fnOS serves a self-signed
//! certificate on the LAN. This client reproduces that, and it is a user
//! setting rather than a baked-in decision.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::proto::addr::Target;

static INSECURE: AtomicBool = AtomicBool::new(true);

pub fn set_insecure(insecure: bool) {
    INSECURE.store(insecure, Ordering::Relaxed);
}

pub fn insecure() -> bool {
    INSECURE.load(Ordering::Relaxed)
}

#[derive(Debug, Clone)]
pub struct HttpError {
    pub kind: HttpErrorKind,
    pub detail: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpErrorKind {
    /// The request failed before the transport was invoked.
    BeforeSend,
    Connect,
    Timeout,
    Status(u16),
    Body,
    Tls,
    Unsupported,
}

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.kind {
            HttpErrorKind::BeforeSend => write!(f, "request not sent: {}", self.detail),
            HttpErrorKind::Connect => write!(f, "connect failed: {}", self.detail),
            HttpErrorKind::Timeout => write!(f, "timed out: {}", self.detail),
            HttpErrorKind::Status(code) => write!(f, "HTTP {}: {}", code, self.detail),
            HttpErrorKind::Body => write!(f, "unexpected response: {}", self.detail),
            HttpErrorKind::Tls => write!(f, "TLS error: {}", self.detail),
            HttpErrorKind::Unsupported => write!(f, "unsupported: {}", self.detail),
        }
    }
}

impl HttpError {
    pub fn new(kind: HttpErrorKind, detail: impl Into<String>) -> Self {
        Self {
            kind,
            detail: detail.into(),
        }
    }
}

pub struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Response {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn json(&self) -> Result<serde_json::Value, HttpError> {
        if self.body.is_empty() {
            return Ok(serde_json::Value::Null);
        }
        serde_json::from_slice(&self.body)
            .map_err(|e| HttpError::new(HttpErrorKind::Body, e.to_string()))
    }

    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).to_string()
    }

    /// Trim to a short excerpt for error messages and log rows.
    pub fn excerpt(&self, max: usize) -> String {
        let t = self.text();
        if t.chars().count() <= max {
            t
        } else {
            t.chars().take(max).collect::<String>() + "…"
        }
    }
}

fn agent(timeout: Duration, sync_authenticated: bool, streaming: bool, verify: bool) -> ureq::Agent {
    use ureq::tls::{TlsConfig, TlsProvider};

    let mut tls = TlsConfig::builder().provider(TlsProvider::Rustls);
    if !verify {
        tls = tls.disable_verification(true);
    }
    ureq::Agent::config_builder()
        .timeout_global((!streaming).then_some(timeout))
        .timeout_connect(Some(timeout))
        .timeout_resolve(Some(timeout))
        .timeout_per_read(Some(timeout))
        .timeout_per_write(Some(timeout))
        .http_status_as_error(false)
        .max_redirects(if sync_authenticated { 0 } else { 10 })
        .tls_config(tls.build())
        .build()
        .new_agent()
}

fn to_resp(mut r: ureq::http::Response<ureq::Body>, limit: u64, signature_probe: bool) -> Result<Response, HttpError> {
    let status = r.status().as_u16();
    let headers = r
        .headers()
        .iter()
        .map(|(k, v)| (k.as_str().to_string(), v.to_str().unwrap_or("").to_string()))
        .collect();
    let body = if signature_probe && status == 406 {
        // A gensign version mismatch carries a complete file delta. Only its
        // magic and version headers are needed to retry for a signature; drop
        // this connection after four bytes so metadata does not fetch content.
        use std::io::Read;
        let mut prefix = Vec::new();
        r.body_mut().as_reader().take(4).read_to_end(&mut prefix)
            .map_err(|e| HttpError::new(HttpErrorKind::Body, e.to_string()))?;
        prefix
    } else {
        r.body_mut().with_config().limit(limit).read_to_vec()
            .map_err(|e| HttpError::new(HttpErrorKind::Body, e.to_string()))?
    };
    Ok(Response {
        status,
        headers,
        body,
    })
}

fn classify(e: ureq::Error) -> HttpError {
    let s = e.to_string();
    let kind = if s.contains("timed out") || s.contains("timeout") {
        HttpErrorKind::Timeout
    } else if s.contains("tls") || s.contains("certificate") {
        HttpErrorKind::Tls
    } else {
        HttpErrorKind::Connect
    };
    HttpError::new(kind, s)
}

pub fn request(
    method: &str,
    url: &str,
    headers: &[(String, String)],
    body: Option<Vec<u8>>,
    timeout: Duration,
) -> Result<Response, HttpError> {
    request_with_limit(method, url, headers, body, timeout, 10 * 1024 * 1024, !insecure())
}

/// File transfers set a bound from independently read metadata; body errors
/// must propagate rather than appearing as a successful empty download.
pub fn request_with_limit(
    method: &str,
    url: &str,
    headers: &[(String, String)],
    body: Option<Vec<u8>>,
    timeout: Duration,
    limit: u64,
    verify: bool,
) -> Result<Response, HttpError> {
    crate::traffic::checkpoint().map_err(|e| HttpError::new(HttpErrorKind::BeforeSend, e.to_string()))?;
    let agent = crate::traffic::active_agent(agent(
        timeout, headers.iter().any(|(k,_)| k.eq_ignore_ascii_case("x-user-token")), false, verify,
    ));
    let mut req = ureq::http::Request::builder()
        .method(method)
        .uri(url)
        .header("User-Agent", super::USER_AGENT);
    for (k, v) in headers {
        req = req.header(k.as_str(), v.as_str());
    }
    let body = body.unwrap_or_default();
    let req = req
        .body(body)
        .map_err(|e| HttpError::new(HttpErrorKind::BeforeSend, e.to_string()))?;
    crate::proto::trace::http("request", method, url, headers, req.body());

    match agent.run(req) {
        Ok(r) => {
            let signature_probe = url.ends_with("/sync/gensign") &&
                headers.iter().any(|(k,_)| k.eq_ignore_ascii_case("x-user-token"));
            let resp = to_resp(r, limit, signature_probe)?;
            crate::proto::trace::http_response(url, resp.status, &resp.headers, &resp.body);
            Ok(resp)
        }
        Err(e) => {
            let err = classify(e);
            crate::proto::trace::write_error(url, &err.to_string());
            Err(err)
        }
    }
}

/// Stream an authenticated sync POST. ureq obtains Content-Length from the
/// file and sends it from the current position, so rewind it before each retry.
pub fn post_file(url: &str, headers: &[(String, String)], body: &mut std::fs::File, verify: bool)
    -> Result<ureq::http::Response<ureq::Body>, HttpError>
{
    post_file_tracked(url, headers, body, verify, None)
}

/// What the NAS can know about one upload attempt.
/// Zero remaining bytes enter `Unknown` before the request is handed to the
/// transport: once a connection can exist, a lost reply is not proof of non-delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SendEvidence { NotSent, Incomplete, Unknown, Response }

pub(crate) fn post_file_tracked(
    url: &str, headers: &[(String, String)], body: &mut std::fs::File, verify: bool,
    request_complete: Option<&std::cell::Cell<SendEvidence>>,
) -> Result<ureq::http::Response<ureq::Body>, HttpError> {
    post_file_at_tracked(url, headers, body, verify, request_complete, 0)
}

pub(crate) fn post_file_at_tracked(
    url: &str, headers: &[(String, String)], body: &mut std::fs::File, verify: bool,
    request_complete: Option<&std::cell::Cell<SendEvidence>>, offset: u64,
) -> Result<ureq::http::Response<ureq::Body>, HttpError> {
    use std::io::{Read, Seek};
    crate::traffic::checkpoint().map_err(|e| HttpError::new(HttpErrorKind::Connect, e.to_string()))?;
    body.seek(std::io::SeekFrom::Start(offset)).map_err(|e| HttpError::new(HttpErrorKind::Body, e.to_string()))?;
    let mut request = ureq::http::Request::post(url).header("User-Agent", super::USER_AGENT);
    for (name, value) in headers {
        request = request.header(name.as_str(), value.as_str());
    }
    let length = body.metadata().map_err(|e| HttpError::new(HttpErrorKind::Body, e.to_string()))?.len()
        .checked_sub(offset).ok_or_else(|| HttpError::new(HttpErrorKind::Body, "上传续传偏移超过正文长度"))?;
    struct UploadBody<'a, R> {
        input: R,
        remaining: u64,
        complete: Option<&'a std::cell::Cell<SendEvidence>>,
        payload: bool,
    }
    impl<R: Read> Read for UploadBody<'_, R> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let was_complete = self.remaining == 0;
            // The transport now holds bytes of this fixed-length body, so the server
            // may already have part of the attempt. This holds before the read
            // returns, even if it fails or the connection breaks mid-body.
            if self.payload && self.remaining > 0 {
                if let Some(complete) = self.complete { complete.set(SendEvidence::Incomplete); }
            }
            let n = self.input.read(buf)?;
            self.remaining = self.remaining.saturating_sub(n as u64);
            if self.payload && n > 0 {
                crate::traffic::upload_sent(n as u64);
            }
            if self.payload && self.remaining == 0 {
                if let Some(complete) = self.complete { complete.set(SendEvidence::Unknown); }
            }
            if self.payload && !was_complete && self.remaining == 0 {
                crate::traffic::upload_phase("verifying");
            }
            Ok(n)
        }
    }
    let mut reader = UploadBody {
        input: crate::traffic::upload((&*body).take(length)),
        remaining: length,
        complete: request_complete,
        payload: request_complete.is_some(),
    };
    let mut request = request.body(ureq::SendBody::from_reader(&mut reader))
        .map_err(|e| HttpError::new(HttpErrorKind::Unsupported, e.to_string()))?;
    request.headers_mut().insert("Content-Length", length.into());
    crate::proto::trace::http_stream(url,None,headers,Some(length));
    let agent = crate::traffic::active_agent(agent(Duration::from_secs(60), true, true, verify));
    if length == 0 {
        if let Some(complete) = request_complete {
            complete.set(SendEvidence::Unknown);
            crate::traffic::upload_phase("verifying");
        }
    }
    let response = agent.run(request).map_err(|e| {
        // Direction of a transport error is not proof that this attempt was not
        // sent. Zero-remaining and whole-body requests stay Unknown; a fixed-length
        // body cut short stays Incomplete. NotSent is never restored here.
        let error = classify(e);
        crate::proto::trace::write_error(url,&error.to_string());
        if let Some(complete) = request_complete {
            if !matches!(complete.get(), SendEvidence::Response | SendEvidence::Incomplete) {
                complete.set(SendEvidence::Unknown);
            }
        }
        error
    })?;
    if let Some(complete) = request_complete { complete.set(SendEvidence::Response); }
    let response_headers = response.headers().iter()
        .map(|(k,v)| (k.to_string(),v.to_str().unwrap_or("").to_string())).collect::<Vec<_>>();
    let length = response.headers().get("content-length").and_then(|h| h.to_str().ok()?.parse().ok());
    crate::proto::trace::http_stream(url,Some(response.status().as_u16()),&response_headers,length);
    struct ActiveBody {
        input: ureq::BodyReader<'static>,
        _agent: std::sync::Arc<ureq::Agent>,
    }
    impl std::io::Read for ActiveBody {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.input.read(buf)
        }
    }
    Ok(response.map(|b| ureq::Body::builder().reader(ActiveBody { input: b.into_reader(), _agent: agent })))
}

// ---------------------------------------------------------------------------
// fnOS API surface
// ---------------------------------------------------------------------------

const FNID_RESOLVE_PATH: &str = "/api/v1/fn/con";
const FNID_DOMAINS: [&str; 2] = ["fnos.net", "5ddd.com"];
const FNID_API_KEY: &str = "zIGtkc3dqZnJpd29qZXJqa2w7c";

fn fnid_hosts() -> Vec<String> {
    if let Ok(custom) = std::env::var("FNSYNC_FNID_HOST") {
        let trimmed = custom.trim();
        if !trimmed.is_empty() {
            return vec![trimmed.to_string()];
        }
    }
    FNID_DOMAINS.iter().map(|d| (*d).to_string()).collect()
}

/// Extract a FnConnect ID from relay URLs/domains such as
/// `demo-abc.fnos.net`, `demo-abc.fnos.net:443`, `fnos.net/demo-abc`, or `demo-abc.5ddd.com`.
pub fn extract_fnid(input: &str) -> Option<String> {
    let trimmed = input
        .trim()
        .trim_start_matches("https://")
        .trim_start_matches("http://")
        .trim_end_matches('/');
    let host_and_port = trimmed.split(['/', '?', '#']).next().unwrap_or(trimmed);
    let host = host_and_port
        .rsplit_once(':')
        .map(|(h, p)| {
            if p.parse::<u16>().is_ok() {
                h
            } else {
                host_and_port
            }
        })
        .unwrap_or(host_and_port);
    let parts: Vec<&str> = host.split('.').collect();
    let suffix = match parts.len() {
        2 => host.to_ascii_lowercase(),
        3 => format!("{}.{}", parts[1], parts[2]).to_ascii_lowercase(),
        _ => return None,
    };
    if !FNID_DOMAINS.iter().any(|d| suffix == *d) {
        return None;
    }
    // L-4: a three-label relay domain carries the id as its subdomain, even
    // when a path follows; only the two-label form takes the first path
    // segment as the id.
    let candidate = if parts.len() == 3 {
        parts.first().copied().filter(|s| !s.is_empty())
    } else if trimmed.contains('/') {
        trimmed
            .split('/')
            .nth(1)
            .map(|s| s.split(['?', '#']).next().unwrap_or(s))
            .filter(|s| !s.is_empty())
    } else {
        None
    };
    candidate.map(str::to_string)
}

/// Build the `authx` header for the public FnConnect resolver endpoint.
pub fn fnid_authx_header(body: &str) -> String {
    let input = crate::proto::authx::SignInput::post(FNID_RESOLVE_PATH, body);
    crate::proto::authx::signed_with(&input, crate::proto::authx::SIGN_SECRET, FNID_API_KEY)
}

/// Resolve a FnConnect id to a reachable relay address.
///
/// Queries `https://fnos.net/api/v1/fn/con` and falls back to `5ddd.com` with
/// the signed `authx` header and `{"fnId": ...}` body. The public resolver
/// always uses normal certificate verification.
pub fn resolve_fnid(fnid: &str) -> Result<Target, HttpError> {
    let fnid = fnid.trim();
    if fnid.is_empty() {
        return Err(HttpError::new(
            HttpErrorKind::Body,
            "FnConnect ID 不能为空",
        ));
    }
    let body = serde_json::json!({ "fnId": fnid }).to_string();
    let authx = fnid_authx_header(&body);
    let headers = [
        ("Content-Type".into(), "application/json".into()),
        ("authx".into(), authx),
    ];
    let mut last_err = HttpError::new(HttpErrorKind::Body, "FnConnect 查询失败");
    for domain in fnid_hosts() {
        let url = format!("https://{domain}{FNID_RESOLVE_PATH}");
        let resp = match request_with_limit(
            "POST",
            &url,
            &headers,
            Some(body.as_bytes().to_vec()),
            Duration::from_secs(15),
            1024 * 1024,
            true,
        ) {
            Ok(r) => r,
            Err(e) => {
                last_err = e;
                continue;
            }
        };
        if resp.status != 200 {
            last_err = HttpError::new(
                HttpErrorKind::Status(resp.status),
                format!("FnConnect 查询失败 ({domain})"),
            );
            continue;
        }
        let v = match resp.json() {
            Ok(v) => v,
            Err(e) => {
                last_err = e;
                continue;
            }
        };
        if let Some(target) = parse_fn_con(&v) {
            return Ok(target);
        }
        last_err = HttpError::new(HttpErrorKind::Body, "FnConnect 地址响应格式无效");
    }
    Err(last_err)
}

fn parse_fn_con(v: &serde_json::Value) -> Option<Target> {
    if let Some(code) = v.get("code").and_then(|c| c.as_i64()) {
        if code != 0 {
            return None;
        }
    }
    let node = v.get("data").filter(|d| d.is_object()).unwrap_or(v);
    let host = node
        .get("fn")
        .and_then(|f| f.as_array())
        .and_then(|a| a.first())
        .and_then(|x| x.as_str())
        .or_else(|| {
            ["host", "ip", "address", "addr", "domain", "target", "url"]
                .iter()
                .find_map(|k| node.get(*k).and_then(|x| x.as_str()))
        })?;
    // A resolved value may itself be a URL or host:port.
    let (host, https) = if let Some(r) = host.strip_prefix("https://") {
        (r.split('/').next().unwrap_or(r).to_string(), true)
    } else if let Some(r) = host.strip_prefix("http://") {
        (r.split('/').next().unwrap_or(r).to_string(), false)
    } else {
        (host.to_string(), true)
    };
    // L-4: a complete IPv6 literal is one host; a bracketed IPv6 (or host)
    // takes its explicit port; a port outside u16 is refused rather than
    // silently kept or truncated.
    let (host, port_from_host) = if host.parse::<std::net::Ipv6Addr>().is_ok() {
        (host.to_string(), None)
    } else if let Some(rest) = host.strip_prefix('[') {
        let (inner, tail) = rest.split_once(']').unwrap_or((rest, ""));
        if tail.is_empty() {
            (inner.to_string(), None)
        } else if let Some(port) = tail.strip_prefix(':') {
            match u16::try_from(port.parse::<u32>().ok()?).ok() {
                Some(port) if port != 0 => (inner.to_string(), Some(port)),
                _ => return None,
            }
        } else {
            (host.to_string(), None)
        }
    } else if let Some((h, p)) = host.rsplit_once(':') {
        if let Ok(value) = p.parse::<u32>() {
            match u16::try_from(value).ok() {
                Some(port) if port != 0 => (h.to_string(), Some(port)),
                _ => return None,
            }
        } else {
            (host.to_string(), None)
        }
    } else {
        (host.to_string(), None)
    };
    let port = ["port", "https_port", "http_port", "ws_port"]
        .iter()
        .find_map(|k| node.get(*k).and_then(|x| x.as_u64()))
        .map(|p| p as u16)
        .or(port_from_host)
        .unwrap_or(if https { 443 } else { 80 });
    Some(Target { host, port, https })
}

/// Fetch the RSA public key used to encrypt the login payload.
///
/// The exact route is not fixed, so the same path is tried under the two
/// prefixes fnOS uses for public endpoints.
pub fn get_rsa_pub_key(target: &Target) -> Result<String, HttpError> {
    let mut cands = Vec::new();
    for prefix in ["/api/v1/share", "/api/v1/auth", "/api/v1/fn"] {
        cands.push(format!("{}{}/get_rsa_pub_key", target.http_base(), prefix));
    }
    let mut last_err = None;
    for url in cands {
        match request("GET", &url, &[], None, Duration::from_secs(10)) {
            Ok(resp) if resp.status == 200 => {
                if let Ok(v) = resp.json() {
                    if let Some(k) = extract_key(&v) {
                        return Ok(k);
                    }
                    last_err = Some(HttpError::new(
                        HttpErrorKind::Body,
                        format!("no key at {}: {}", url, v),
                    ));
                }
            }
            Ok(resp) => {
                last_err = Some(HttpError::new(HttpErrorKind::Status(resp.status), url));
            }
            Err(e) => last_err = Some(e),
        }
    }
    Err(last_err.unwrap_or_else(|| {
        HttpError::new(HttpErrorKind::Unsupported, "no candidate route answered")
    }))
}

fn extract_key(v: &serde_json::Value) -> Option<String> {
    let node = v.get("data").unwrap_or(v);
    ["pub_key", "public_key", "key", "rsa_pub_key", "pubkey"]
        .iter()
        .find_map(|k| node.get(*k).and_then(|x| x.as_str()))
        .or_else(|| node.as_str())
        .map(|s| s.to_string())
        .filter(|s| s.contains("BEGIN"))
}

/// Probe whether the host runs the fn sync server, and which fnOS family.
///
/// `query_nas_os_edition` returns 2 or 3, and the network layer picks a
/// different ops implementation per family (`create conn ops for nas os
/// edition failed`, `query_nas_os_edition return 2/3xx success, but invalid
/// meaning`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OsEdition {
    V2,
    V3,
}

impl OsEdition {
    pub fn label(self) -> &'static str {
        match self {
            OsEdition::V2 => "fnOS 2.x",
            OsEdition::V3 => "fnOS 3.x",
        }
    }
}

/// The header set `/sync/comm` insists on, per live-NAS verification.
///
/// Names come from the client's own header table
/// (`x-magic x-file x-trace-id x-ops-hash x-uid x-watch-root x-sync-mode
/// x-nonce x-user-token`); the types are what the server actually enforces
/// (`x-connid` and `x-ops-hash` must be numeric, `x-nonce` must be numeric).
///
/// `x-sign` is appended by [`crate::proto::sign`]; it is the only piece still
/// unverified against a real server.
pub fn comm_probe_headers(watch_root: &str, file: &str) -> Vec<(String, String)> {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis().to_string())
        .unwrap_or_else(|_| "0".to_string());

    let mut h = vec![
        ("Content-Type".to_string(), "application/json".to_string()),
        ("x-comm-action".to_string(), "query_nas_os_edition".to_string()),
        ("x-watch-root".to_string(), watch_root.to_string()),
        ("x-file".to_string(), file.to_string()),
        ("x-connid".to_string(), "1".to_string()),
        ("x-ops-hash".to_string(), "0".to_string()),
        ("x-sync-mode".to_string(), "normal".to_string()),
        ("x-nonce".to_string(), nonce.clone()),
        ("x-trace-id".to_string(), nonce),
    ];
    // The gateway authenticates with the same `authx` signature the web client
    // uses (proto::authx); the older nonce-shaped `x-sign` is rejected as
    // "invalid sign" by current firmware.
    let auth = crate::proto::authx::signed_headers(&crate::proto::authx::SignInput::post(
        "/sync/comm",
        "{}",
    ));
    h.push(("x-sign".to_string(), auth.clone()));
    h.push(("authx".to_string(), auth));
    h
}

pub fn query_nas_os_edition(target: &Target) -> Result<OsEdition, HttpError> {
    let url = target.comm_url();
    // The real server rejects the request header by header, naming each one it
    // wants ("Missing request header \"x-watch-root\"", then x-file, x-connid,
    // x-ops-hash, and finally x-sign).
    let resp = request(
        "POST",
        &url,
        &comm_probe_headers("/", "/.fn-sync-probe"),
        Some(b"{}".to_vec()),
        Duration::from_secs(8),
    )?;
    if resp.status != 200 {
        return Err(HttpError::new(
            HttpErrorKind::Status(resp.status),
            format!("{} — {}", url, resp.excerpt(200)),
        ));
    }
    let v = resp.json()?;
    let n = v
        .get("data")
        .and_then(|d| d.as_i64())
        .or_else(|| v.as_i64())
        .unwrap_or(3);
    Ok(if n == 2 { OsEdition::V2 } else { OsEdition::V3 })
}

/// Version check, mirroring the original's update endpoint.
pub fn check_update(current: &str) -> Result<serde_json::Value, HttpError> {
    let url = format!(
        "https://appversion.fnnas.com/api/v1/check-update/com.fn-sync-client/x86_64/linux/{}",
        current
    );
    let resp = request("GET", &url, &[], None, Duration::from_secs(10))?;
    resp.json()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resumed_http_upload_sends_only_the_verified_suffix() {
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            let mut reader = BufReader::new(&socket);
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" { break; }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") { length = value.trim().parse::<usize>().unwrap(); }
            }
            let mut received = vec![0; length];
            reader.read_exact(&mut received).unwrap();
            drop(reader);
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
            received
        });
        let mut body = tempfile::tempfile().unwrap();
        body.write_all(b"alreadynew").unwrap();
        let complete = std::cell::Cell::new(SendEvidence::NotSent);
        post_file_at_tracked(&format!("http://{address}/sync/genapply"), &[], &mut body, true, Some(&complete), 7).unwrap();
        assert_eq!(server.join().unwrap(), b"new");
        assert_eq!(complete.get(), SendEvidence::Response);
    }

    #[test]
    fn fix026_a01_response_is_evidence_after_reply() {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            let mut reader = BufReader::new(&socket);
            loop {
                let mut line = String::new();
                assert!(reader.read_line(&mut line).unwrap() > 0);
                if line == "\r\n" { break; }
            }
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
        });
        let mut body = tempfile::tempfile().unwrap();
        let evidence = std::cell::Cell::new(SendEvidence::NotSent);
        post_file_at_tracked(
            &format!("http://{address}/sync/genapply"), &[], &mut body, true, Some(&evidence), 0,
        ).unwrap();
        server.join().unwrap();
        assert_eq!(evidence.get(), SendEvidence::Response);
    }

    #[test]
    fn fix026_a01_offset_beyond_body_is_not_sent() {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut body = tempfile::tempfile().unwrap();
        body.write_all(b"already").unwrap();
        let evidence = std::cell::Cell::new(SendEvidence::NotSent);
        let result = post_file_at_tracked(
            &format!("http://{address}/sync/genapply"), &[], &mut body, true, Some(&evidence), 8,
        );
        assert!(result.is_err());
        assert_eq!(evidence.get(), SendEvidence::NotSent);
        assert!(listener.accept().is_err(), "offset failure must not reach the network");
    }

    #[test]
    fn fix026_a01_partial_body_is_incomplete_and_lost_reply_is_unknown() {
        use std::io::{BufRead, BufReader, Read, Write};
        const LENGTH: u64 = 32 * 1024 * 1024;
        const CUT: u64 = 3 * 1024 * 1024;
        for received in [CUT, LENGTH] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let server = std::thread::spawn(move || {
                let (socket, _) = listener.accept().unwrap();
                socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let mut reader = BufReader::new(&socket);
                loop {
                    let mut line = String::new();
                    assert!(reader.read_line(&mut line).unwrap() > 0);
                    if line == "\r\n" { break; }
                    if line.to_ascii_lowercase().starts_with("expect: 100-continue") {
                        (&socket).write_all(b"HTTP/1.1 100 Continue\r\n\r\n").unwrap();
                    }
                }
                assert_eq!(
                    std::io::copy(&mut reader.take(received), &mut std::io::sink()).unwrap(),
                    received,
                );
                // Close the connection without sending a final response.
            });
            let mut body = tempfile::tempfile().unwrap();
            body.set_len(LENGTH).unwrap();
            let evidence = std::cell::Cell::new(SendEvidence::NotSent);
            let result = post_file_at_tracked(
                &format!("http://{address}/sync/genapply"), &[], &mut body, true, Some(&evidence), 0,
            );
            server.join().unwrap();
            assert!(result.is_err());
            assert_eq!(evidence.get(), if received == LENGTH { SendEvidence::Unknown } else { SendEvidence::Incomplete });
        }
    }

    #[test]
    fn fix026_a01_complete_request_with_lost_reply_is_unknown() {
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            let mut reader = BufReader::new(&socket);
            let mut length = 0;
            loop {
                let mut line = String::new();
                assert!(reader.read_line(&mut line).unwrap() > 0);
                if line == "\r\n" { break; }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse::<usize>().unwrap();
                }
            }
            assert_eq!(length, 7);
            let mut received = vec![0; length];
            reader.read_exact(&mut received).unwrap();
            assert_eq!(received, b"already");
            drop(reader);
            // Close the connection without sending a final response.
        });
        let mut body = tempfile::tempfile().unwrap();
        body.write_all(b"already").unwrap();
        let evidence = std::cell::Cell::new(SendEvidence::NotSent);
        let result = post_file_at_tracked(
            &format!("http://{address}/sync/genapply"), &[], &mut body, true, Some(&evidence), 0,
        );
        server.join().unwrap();
        assert!(result.is_err());
        assert_eq!(evidence.get(), SendEvidence::Unknown);
    }

    #[test]
    fn fn_con_plain_host() {
        let v: serde_json::Value =
            serde_json::from_str(r#"{"data":{"host":"1.2.3.4","port":5667}}"#).unwrap();
        let t = parse_fn_con(&v).unwrap();
        assert_eq!((t.host.as_str(), t.port), ("1.2.3.4", 5667));
    }

    #[test]
    fn fn_con_url_with_port() {
        let v: serde_json::Value =
            serde_json::from_str(r#"{"data":{"address":"https://nas.example.com:1234"}}"#).unwrap();
        let t = parse_fn_con(&v).unwrap();
        assert_eq!((t.host.as_str(), t.port, t.https), ("nas.example.com", 1234, true));
    }

    #[test]
    fn fn_con_parses_official_relay_array_and_rejects_nonzero_code() {
        let ok: serde_json::Value = serde_json::from_str(
            r#"{"code":0,"msg":"","data":{"fn":["demo-abc.fnos.net:443"],"ipv4":["10.0.0.5"]}}"#,
        )
        .unwrap();
        let t = parse_fn_con(&ok).unwrap();
        assert_eq!((t.host.as_str(), t.port, t.https), ("demo-abc.fnos.net", 443, true));

        let err: serde_json::Value =
            serde_json::from_str(r#"{"code":3000037,"msg":"Not Found Error","data":null}"#)
                .unwrap();
        assert!(parse_fn_con(&err).is_none());
    }

    #[test]
    fn extract_fnid_handles_relay_domains_and_ignores_regular_hosts() {
        assert_eq!(extract_fnid("demo-abc.fnos.net"), Some("demo-abc".into()));
        assert_eq!(extract_fnid("demo-abc.fnos.net:443"), Some("demo-abc".into()));
        assert_eq!(
            extract_fnid("https://demo-abc.fnos.net:443/"),
            Some("demo-abc".into())
        );
        assert_eq!(extract_fnid("fnos.net/demo-abc"), Some("demo-abc".into()));
        assert_eq!(extract_fnid("demo-abc.5ddd.com"), Some("demo-abc".into()));
        assert_eq!(extract_fnid("10.0.0.5:5667"), None);
        assert_eq!(extract_fnid("nas.example.com:5667"), None);
        assert_eq!(extract_fnid("demo-abc"), None);
    }

    #[test]
    fn fix026_f05_extract_fnid_prefers_labels_over_path_segments() {
        // Three-label relay domains take the subdomain even when a path
        // follows; only the two-label form uses the first path segment.
        assert_eq!(extract_fnid("https://demo-abc.fnos.net:443/path").as_deref(), Some("demo-abc"));
        assert_eq!(extract_fnid("https://demo-abc.fnos.net/path/to").as_deref(), Some("demo-abc"));
        assert_eq!(extract_fnid("http://demo-abc.5ddd.com:80/").as_deref(), Some("demo-abc"));
        // Two-label domain with a path: the first path segment is the id.
        assert_eq!(extract_fnid("https://fnos.net/demo-abc").as_deref(), Some("demo-abc"));
        assert_eq!(extract_fnid("https://fnos.net/demo-abc/path").as_deref(), Some("demo-abc"));
        assert_eq!(extract_fnid("fnos.net/demo-abc?x=1").as_deref(), Some("demo-abc"));
        // Unrelated hosts and malformed inputs stay rejected.
        assert_eq!(extract_fnid("nas.example.com:5667"), None);
        assert_eq!(extract_fnid("10.0.0.5:5667"), None);
        assert_eq!(extract_fnid("demo-abc"), None);
        assert_eq!(extract_fnid("https://fnos.net/"), None);
    }

    #[test]
    fn fix026_f05_fn_con_distinguishes_ipv6_brackets_and_ports() {
        // Bare IPv6 is one host; bracketed IPv6 takes an explicit port; a
        // port beyond u16 is refused instead of silently truncated.
        let con = |host: serde_json::Value| parse_fn_con(&serde_json::json!({"data": {"fn": [host]}}));
        for (input, expected) in [
            ("203.0.113.9:65535", Some(("203.0.113.9", 65535u16))),
            ("[2001:db8::1]", Some(("2001:db8::1", 443u16))),
            ("[2001:db8::1]:5667", Some(("2001:db8::1", 5667u16))),
            ("2001:db8::1", Some(("2001:db8::1", 443u16))),
            ("https://nas.example:5667/path", Some(("nas.example", 5667u16))),
            ("http://nas.example/path", Some(("nas.example", 80u16))),
            ("nas.example", Some(("nas.example", 443u16))),
        ] {
            let target = con(serde_json::json!(input));
            let target = target.unwrap_or_else(|| panic!("{input} did not parse"));
            assert_eq!((target.host.as_str(), target.port), expected.unwrap(),
                "{input} parsed as {:?}:{}", target.host, target.port);
        }
        // An explicit out-of-range port is refused, not silently kept.
        assert!(con(serde_json::json!("nas.example:65536")).is_none());
        assert!(con(serde_json::json!("nas.example:0")).is_none());
    }

    #[test]
    fn fnid_authx_header_has_expected_fields() {
        let h = fnid_authx_header(r#"{"fnId":"demo-abc"}"#);
        let parts: Vec<&str> = h.split('&').collect();
        assert_eq!(parts.len(), 3);
        assert!(parts[0].starts_with("nonce=") && parts[0].len() == 12);
        assert!(parts[1].starts_with("timestamp="));
        assert!(parts[2].starts_with("sign=") && parts[2].len() == 37);
    }

    #[test]
    fn extract_key_finds_pem() {
        let v: serde_json::Value =
            serde_json::from_str(r#"{"data":{"pub_key":"-----BEGIN PUBLIC KEY-----\nabc\n-----END PUBLIC KEY-----"}}"#)
                .unwrap();
        assert!(extract_key(&v).unwrap().contains("BEGIN"));
    }

    #[test]
    fn missing_key_is_none() {
        let v: serde_json::Value = serde_json::from_str(r#"{"data":{}}"#).unwrap();
        assert!(extract_key(&v).is_none());
    }

    #[test]
    fn streamed_upload_reports_only_body_bytes_and_not_signature_posts() {
        use std::io::{BufRead, BufReader, Read, Write};
        use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
        let length = 8193;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().unwrap();
                socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
                let mut reader = BufReader::new(&socket);
                loop {
                    let mut line = String::new();
                    assert!(reader.read_line(&mut line).unwrap() > 0);
                    if line == "\r\n" { break; }
                    if line.to_ascii_lowercase().starts_with("expect: 100-continue") {
                        (&socket).write_all(b"HTTP/1.1 100 Continue\r\n\r\n").unwrap();
                    }
                }
                assert_eq!(std::io::copy(&mut reader.take(length), &mut std::io::sink()).unwrap(), length);
                socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
            }
        });
        let mut file = tempfile::tempfile().unwrap();
        file.set_len(length).unwrap();
        let bytes = Arc::new(AtomicU64::new(0));
        let phases = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_phases = phases.clone();
        let seen = bytes.clone();
        let complete = std::cell::Cell::new(SendEvidence::NotSent);
        crate::traffic::upload_metrics(Arc::new(move |event| {
            if let crate::traffic::UploadEvent::Sent(n) = event { seen.fetch_add(n, Ordering::Relaxed); }
            if let crate::traffic::UploadEvent::Phase(phase) = event { seen_phases.lock().unwrap().push(phase); }
        }), || {
            post_file_tracked(&format!("http://{address}/sync/genapply"), &[], &mut file, true, Some(&complete)).unwrap();
            assert_eq!(complete.get(), SendEvidence::Response);
            assert_eq!(bytes.load(Ordering::Relaxed), length);
            assert_eq!(*phases.lock().unwrap(), ["verifying"]);
            post_file(&format!("http://{address}/sync/gendiff"), &[], &mut file, true).unwrap();
            assert_eq!(bytes.load(Ordering::Relaxed), length);
        });
        server.join().unwrap();
    }

    #[test]
    fn interrupted_upload_distinguishes_partial_body_from_lost_reply() {
        use std::io::{BufRead, BufReader, Read, Write};
        const LENGTH: u64 = 32 * 1024 * 1024;
        const CUT: u64 = 3 * 1024 * 1024;
        for received in [CUT, LENGTH] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let server = std::thread::spawn(move || {
                let (socket, _) = listener.accept().unwrap();
                socket.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let mut reader = BufReader::new(&socket);
                loop {
                    let mut line = String::new();
                    assert!(reader.read_line(&mut line).unwrap() > 0);
                    if line == "\r\n" {
                        break;
                    }
                    if line.to_ascii_lowercase().starts_with("expect: 100-continue") {
                        (&socket).write_all(b"HTTP/1.1 100 Continue\r\n\r\n").unwrap();
                    }
                }
                assert_eq!(
                    std::io::copy(&mut reader.take(received), &mut std::io::sink()).unwrap(),
                    received,
                );
                // Close the connection without sending a final response.
            });
            let mut body = tempfile::tempfile().unwrap();
            body.set_len(LENGTH).unwrap();
            let complete = std::cell::Cell::new(SendEvidence::NotSent);
            let result = post_file_tracked(
                &format!("http://{address}/sync/genapply"),
                &[],
                &mut body,
                true,
                Some(&complete),
            );
            server.join().unwrap();
            assert!(result.is_err(), "a closed connection cannot acknowledge a commit");
            assert_eq!(complete.get(), if received == LENGTH { SendEvidence::Unknown } else { SendEvidence::Incomplete });
        }
    }

    fn read_request_headers(socket: &std::net::TcpStream) {
        use std::io::{BufRead, BufReader};
        socket.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut reader = BufReader::new(socket);
        let mut line = String::new();
        loop {
            line.clear();
            assert!(reader.read_line(&mut line).unwrap() > 0, "incomplete request headers");
            if line == "\r\n" { break; }
        }
    }

    #[test]
    fn incomplete_http_body_is_an_error_not_empty_success() {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            read_request_headers(&socket);
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\nab").unwrap();
        });
        let result = request("GET", &format!("http://{addr}/"), &[], None, Duration::from_secs(3));
        server.join().unwrap();
        assert!(matches!(result, Err(HttpError { kind: HttpErrorKind::Body, .. })));
    }

    #[test]
    fn signature_negotiation_reads_magic_then_closes_without_downloading_delta() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            read_request_headers(&socket);
            socket.write_all(b"HTTP/1.1 406 Not Acceptable\r\nContent-Length: 16777216\r\nx-version: 12\r\nx-sync-content-version: 13\r\nConnection: close\r\n\r\n\x72\x73\x02\x36").unwrap();
            // A metadata probe must return and disconnect before the remaining
            // content exists, rather than draining an unsolicited file delta.
            let closed = matches!(socket.read(&mut [0]), Ok(0));
            assert!(closed, "metadata probe waited for unsolicited file content");
        });
        let result = request_with_limit("POST", &format!("http://{addr}/sync/gensign"),
            &[("x-user-token".into(), "private-fixture".into())], None,
            Duration::from_secs(3), 16777216, true);
        server.join().unwrap();
        let response = result.unwrap();
        assert_eq!(response.status, 406);
        assert_eq!(response.body, [0x72, 0x73, 0x02, 0x36]);
        assert_eq!(response.header("x-version"), Some("12"));
        assert_eq!(response.header("x-sync-content-version"), Some("13"));
    }

    #[test]
    fn sync_token_requests_return_redirect_without_forwarding_the_token() {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            read_request_headers(&socket);
            socket.write_all(b"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1/leak\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
        });
        let result = request_with_limit("GET",&format!("http://{addr}/sync/upload"),
            &[("x-user-token".into(),"private-fixture".into())],None,Duration::from_secs(3),4096,true);
        server.join().unwrap();
        assert!(matches!(result,Ok(Response { status:302,.. })));
    }
}

/// Retrieve a single, bounded response from a same-origin NAS download grant.
/// Signed URLs can contain credentials and must never appear in traces or errors.
pub(crate) fn get_range(
    url: &str,
    offset: u64,
    length: u32,
    total: u64,
    verify: bool,
) -> Result<Vec<u8>, crate::sync::remote::RangeError> {
    use crate::sync::remote::RangeError;
    use std::io::Read;
    let end = offset
        .checked_add(length as u64)
        .filter(|end| *end <= total && *end > offset)
        .ok_or(RangeError::Invalid)?
        - 1;
    let agent = crate::traffic::active_agent(agent(Duration::from_secs(15), true, false, verify));
    let r = agent.get(url)
        .header("Range", format!("bytes={offset}-{end}"))
        .header("Accept-Encoding", "identity")
        .call()
        .map_err(|_| RangeError::Offline)?;
    match r.status().as_u16() {
        206 => (),
        200 | 405 | 501 => return Err(RangeError::Unsupported),
        401 | 403 => return Err(RangeError::Denied),
        404 | 412 | 416 => return Err(RangeError::Changed),
        _ => return Err(RangeError::Invalid),
    }
    let field = |name: &str| r.headers().get(name).and_then(|h| h.to_str().ok());
    // Range header parsing adapted from read_range_body in
    // xmlijian/fn-sync-linux-unofficial 9c2a0d5 (GPL-3.0), 2026-12-02.
    // Match both interval endpoints and the size of the authenticated version.
    let range = field("Content-Range")
        .and_then(|h| h.strip_prefix("bytes "))
        .and_then(|s| s.split_once('/'))
        .and_then(|(r, total)| r.split_once('-').map(|(a, b)| (a, b, total)));
    let interval =
        range.and_then(|(a, b, t)| Some((a.parse().ok()?, b.parse().ok()?, t.parse().ok()?)));
    if interval != Some((offset, end, total))
        || field("Content-Length").is_some_and(|s| s.parse::<u32>().ok() != Some(length))
        || field("Content-Encoding").is_some_and(|s| !s.eq_ignore_ascii_case("identity"))
    {
        return Err(RangeError::Invalid);
    }
    let mut bytes = Vec::with_capacity(length as usize);
    crate::traffic::download(r.into_body().into_reader())
        .take(length as u64 + 1)
        .read_to_end(&mut bytes)
        // A real transport failure (TCP reset, timeout, or a pause through the
        // traffic checkpoint) keeps any verified prefix resumable.
        .map_err(|_| RangeError::Offline)?;
    // Fewer bytes than the declared interval means the response was severed
    // (connection cut mid-body): the prefix stays resumable. More bytes than
    // promised is a protocol violation whose content cannot be reused.
    if bytes.len() > length as usize {
        return Err(RangeError::Invalid);
    }
    if bytes.len() < length as usize {
        return Err(RangeError::Offline);
    }
    Ok(bytes)
}

#[cfg(test)]
mod range_response_tests {
    use super::get_range;
    use crate::sync::remote::RangeError;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::time::Duration;

    #[test]
    fn accepts_exact_interval_only_and_rejects_200_before_reading_body() {
        for (response, expected) in [
            ("206 Partial Content\r\nContent-Range: bytes 4-7/12\r\nContent-Length: 4\r\n\r\ndata", Ok(b"data".to_vec())),
            ("206 Partial Content\r\nContent-Range: bytes 4-7/13\r\nContent-Length: 4\r\n\r\ndata", Err(RangeError::Invalid)),
            // A severed body (fewer bytes than declared) keeps the prefix
            // resumable: Offline, never Invalid.
            ("206 Partial Content\r\nContent-Range: bytes 4-7/12\r\nContent-Length: 4\r\n\r\nda", Err(RangeError::Offline)),
            ("403 Forbidden\r\nContent-Length: 0\r\n\r\n", Err(RangeError::Denied)),
            ("200 OK\r\nContent-Length: 4294967296\r\n\r\n", Err(RangeError::Unsupported)),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}/grant", listener.local_addr().unwrap());
            let (done, release) = std::sync::mpsc::channel();
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut input = BufReader::new(&mut stream);
                let mut headers = String::new();
                loop {
                    let mut line = String::new();
                    input.read_line(&mut line).unwrap();
                    if line == "\r\n" { break; }
                    headers.push_str(&line.to_ascii_lowercase());
                }
                assert!(headers.contains("range: bytes=4-7"));
                write!(stream, "HTTP/1.1 {response}").unwrap();
                if response.starts_with("200") {
                    release.recv_timeout(Duration::from_secs(2)).expect("client consumed ignored-range body");
                }
            });
            assert_eq!(get_range(&url, 4, 4, 12, true), expected);
            let _ = done.send(());
            server.join().unwrap();
        }
    }
}
