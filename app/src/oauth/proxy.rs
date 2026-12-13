//! Local NAS proxy adapted from the upstream oauth_proxy.rs (GPL-3.0).
//! Changes: egui channel instead of Tauri, transaction/origin checks, account
//! TLS policy for HTTP and WS, bounded responses, and cancellation of WS.

use super::auth_form;
use crate::proto::addr::Target;
use crate::session::ConnectForm;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, OnceLock};
use std::time::{Duration, Instant};

#[derive(Clone)]
struct ProxyState {
    nas_base: String,
    local_base: String,
    transaction: String,
    client: reqwest::Client,
    form: ConnectForm,
    result: mpsc::Sender<Result<ConnectForm, String>>,
    active: Arc<AtomicBool>,
    accepted: Arc<AtomicBool>,
    cancelled: tokio::sync::watch::Receiver<bool>,
    started: Instant,
}

pub struct OauthProxy {
    pub(super) port: u16,
    pub(super) transaction: String,
    result: mpsc::Receiver<Result<ConnectForm, String>>,
    active: Arc<AtomicBool>,
    cancel: tokio::sync::watch::Sender<bool>,
    server: tokio::task::AbortHandle,
    started: Instant,
}

fn runtime() -> Result<&'static tokio::runtime::Runtime, String> {
    static RUNTIME: OnceLock<Result<tokio::runtime::Runtime, String>> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .map_err(|_| "oauth.proxyFailed".into())
        })
        .as_ref()
        .map_err(Clone::clone)
}

impl OauthProxy {
    pub fn start(mut form: ConnectForm, target: Target) -> Result<Self, String> {
        // The NAS webpage chooses its user after get_device_id. Keep separate
        // authorization windows apart until verified UID/NAS binding succeeds.
        form.machine_id = crate::sync::client::uuid().map_err(|_| "oauth.proxyFailed")?.replace('-', "");
        form.auth_device_id.clear();
        use ring::rand::SecureRandom;
        let mut random = [0u8; 32];
        ring::rand::SystemRandom::new()
            .fill(&mut random)
            .map_err(|_| "oauth.proxyFailed")?;
        let transaction = random
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let runtime = runtime()?;
        let _enter = runtime.enter();
        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").map_err(|_| "oauth.proxyFailed")?;
        listener
            .set_nonblocking(true)
            .map_err(|_| "oauth.proxyFailed")?;
        let port = listener
            .local_addr()
            .map_err(|_| "oauth.proxyFailed")?
            .port();
        let listener =
            tokio::net::TcpListener::from_std(listener).map_err(|_| "oauth.proxyFailed")?;
        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(form.accept_self_signed)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|_| "oauth.proxyFailed")?;
        let (tx, result) = mpsc::channel();
        let active = Arc::new(AtomicBool::new(true));
        let (cancel, cancelled) = tokio::sync::watch::channel(false);
        let state = ProxyState {
            nas_base: target.http_base(),
            local_base: format!("http://127.0.0.1:{port}"),
            transaction: transaction.clone(),
            client,
            form,
            result: tx,
            active: active.clone(),
            accepted: Arc::new(AtomicBool::new(false)),
            cancelled,
            started: Instant::now(),
        };
        let router = axum::Router::new()
            .fallback(proxy_handler)
            .with_state(state);
        let server = runtime
            .spawn(async move {
                let _ = axum::serve(listener, router).await;
            })
            .abort_handle();
        Ok(Self {
            port,
            transaction,
            result,
            active,
            cancel,
            server,
            started: Instant::now(),
        })
    }

    pub fn local_url(&self) -> String {
        format!(
            "http://127.0.0.1:{}/login?fnsync_tx={}",
            self.port, self.transaction
        )
    }

    pub fn try_recv(&self) -> Result<Result<ConnectForm, String>, mpsc::TryRecvError> {
        if self.started.elapsed() > Duration::from_secs(600) {
            self.active.store(false, Ordering::SeqCst);
            return Ok(Err("oauth.timeout".into()));
        }
        self.result.try_recv()
    }
}

impl Drop for OauthProxy {
    fn drop(&mut self) {
        self.active.store(false, Ordering::SeqCst);
        let _ = self.cancel.send(true);
        self.server.abort();
    }
}

fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "host"
            | "content-length"
    )
}

fn cookie(headers: &HeaderMap) -> &str {
    headers
        .get("cookie")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
}

fn authorized(st: &ProxyState, headers: &HeaderMap) -> bool {
    cookie(headers)
        .split(';')
        .any(|value| value.trim().strip_prefix("fnsync_tx=") == Some(st.transaction.as_str()))
}

fn relay_cookie(headers: &HeaderMap) -> String {
    let mut values: Vec<&str> = cookie(headers)
        .split(';')
        .map(str::trim)
        .filter(|value| {
            !value.is_empty() && !value.starts_with("fnsync_tx=") && !value.starts_with("mode=")
        })
        .collect();
    values.push("mode=relay");
    values.join("; ")
}

async fn ipc_handler(st: ProxyState, req: Request) -> Response {
    if req.method() != Method::POST {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    if req
        .headers()
        .get("origin")
        .and_then(|value| value.to_str().ok())
        != Some(st.local_base.as_str())
        || req
            .headers()
            .get("x-fnsync-transaction")
            .and_then(|value| value.to_str().ok())
            != Some(st.transaction.as_str())
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let body = match axum::body::to_bytes(req.into_body(), 64 * 1024).await {
        Ok(body) => body,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    let call: Value = match serde_json::from_slice(&body) {
        Ok(call) => call,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    match call.get("cmd").and_then(Value::as_str) {
        Some("get_device_id") => {
            axum::Json(serde_json::json!({"ok":true, "value":st.form.device_id()})).into_response()
        }
        Some("put_auth_result") => {
            let data = &call["args"]["data"];
            let form =
                match auth_form(data, st.form.clone()) {
                    Ok(form) => form,
                    Err(_) => return (
                        StatusCode::BAD_REQUEST,
                        axum::Json(
                            serde_json::json!({"ok":false, "error":"Invalid authorization result"}),
                        ),
                    )
                        .into_response(),
                };
            if !st.active.load(Ordering::SeqCst) || st.accepted.swap(true, Ordering::SeqCst) {
                return StatusCode::GONE.into_response();
            }
            if st.result.send(Ok(form)).is_err() {
                return StatusCode::GONE.into_response();
            }
            axum::Json(serde_json::json!({"ok":true, "value":null})).into_response()
        }
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
}

async fn proxy_handler(State(st): State<ProxyState>, req: Request) -> Response {
    if !st.active.load(Ordering::SeqCst) || st.started.elapsed() > Duration::from_secs(600) {
        return StatusCode::GONE.into_response();
    }
    // Bind requests to this listener's authority; reject DNS rebinding and
    // absolute-form requests so this cannot become an arbitrary HTTP proxy.
    let host = req
        .headers()
        .get("host")
        .and_then(|value| value.to_str().ok());
    if host != st.local_base.strip_prefix("http://") || req.uri().authority().is_some() {
        return StatusCode::FORBIDDEN.into_response();
    }
    if req.method() == Method::GET
        && req.uri().path() == "/login"
        && req.uri().query() == Some(format!("fnsync_tx={}", st.transaction).as_str())
    {
        return (
            StatusCode::SEE_OTHER,
            [
                ("location", "/login".to_string()),
                (
                    "set-cookie",
                    format!(
                        "fnsync_tx={}; Path=/; HttpOnly; SameSite=Strict",
                        st.transaction
                    ),
                ),
                ("cache-control", "no-store".to_string()),
                ("referrer-policy", "no-referrer".to_string()),
            ],
        )
            .into_response();
    }
    if !authorized(&st, req.headers()) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if let Some(origin) = req.headers().get("origin") {
        if origin.to_str().ok() != Some(st.local_base.as_str()) {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    if req.uri().path() == "/__ipc" {
        return ipc_handler(st, req).await;
    }
    if req
        .headers()
        .get("upgrade")
        .and_then(|value| value.to_str().ok())
        .map(|value| value.eq_ignore_ascii_case("websocket"))
        .unwrap_or(false)
    {
        return proxy_websocket(st, req).await;
    }
    let target = format!(
        "{}{}",
        st.nas_base,
        req.uri()
            .path_and_query()
            .map(|value| value.as_str())
            .unwrap_or("/")
    );
    let mut headers = HeaderMap::new();
    for (key, value) in req.headers() {
        if !is_hop_by_hop(key.as_str()) && key != "x-fnsync-transaction" && key != "cookie" {
            headers.append(key.clone(), value.clone());
        }
    }
    headers.insert(
        HeaderName::from_static("accept-encoding"),
        HeaderValue::from_static("identity"),
    );
    if let Ok(value) = HeaderValue::from_str(&relay_cookie(req.headers())) {
        headers.insert(HeaderName::from_static("cookie"), value);
    }
    let method = req.method().clone();
    if !matches!(
        method,
        Method::GET
            | Method::POST
            | Method::PUT
            | Method::DELETE
            | Method::HEAD
            | Method::OPTIONS
            | Method::PATCH
    ) {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    let body = match axum::body::to_bytes(req.into_body(), 1024 * 1024).await {
        Ok(body) => body,
        Err(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
    };
    let mut cancelled = st.cancelled.clone();
    let response = tokio::select! {
        response = st.client.request(method, target).headers(headers).body(body).send() => response,
        _ = cancelled.changed() => return StatusCode::GONE.into_response(),
    };
    let mut resp =
        match response {
            Ok(resp) => resp,
            Err(_) => return (
                StatusCode::BAD_GATEWAY,
                "Could not connect to the selected NAS. Check its address and certificate setting.",
            )
                .into_response(),
        };
    let status = resp.status();
    let content_type = resp
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let is_html = content_type.starts_with("text/html");
    let is_js = content_type.contains("javascript");
    let mut out_headers = HeaderMap::new();
    for (key, value) in resp.headers() {
        if is_hop_by_hop(key.as_str())
            || (is_html
                && matches!(
                    key.as_str(),
                    "content-security-policy" | "content-security-policy-report-only"
                ))
        {
            continue;
        }
        if key == "location" {
            let value = match value
                .to_str()
                .ok()
                .and_then(|value| rewrite_location(value, &st))
            {
                Some(value) => value,
                None => return StatusCode::BAD_GATEWAY.into_response(),
            };
            if let Ok(value) = HeaderValue::from_str(&value) {
                out_headers.append(key.clone(), value);
            }
        } else if key == "set-cookie" {
            if let Ok(value) = value.to_str() {
                // NAS cookies belong to the ephemeral loopback origin here.
                let value = value
                    .split(';')
                    .filter(|part| {
                        let part = part.trim().to_ascii_lowercase();
                        !part.starts_with("domain=")
                            && part != "secure"
                            && !part.starts_with("samesite=")
                    })
                    .collect::<Vec<_>>()
                    .join(";");
                if let Ok(value) = HeaderValue::from_str(&format!("{value}; SameSite=Lax")) {
                    out_headers.append(key.clone(), value);
                }
            }
        } else {
            out_headers.append(key.clone(), value.clone());
        }
    }
    out_headers.insert(
        HeaderName::from_static("cache-control"),
        HeaderValue::from_static("no-store"),
    );
    out_headers.insert(
        HeaderName::from_static("referrer-policy"),
        HeaderValue::from_static("no-referrer"),
    );
    let mut bytes = Vec::new();
    loop {
        let next = tokio::select! {
            next = resp.chunk() => next,
            _ = cancelled.changed() => return StatusCode::GONE.into_response(),
        };
        let chunk = match next {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(_) => return StatusCode::BAD_GATEWAY.into_response(),
        };
        if bytes.len().saturating_add(chunk.len()) > 16 * 1024 * 1024 {
            return StatusCode::BAD_GATEWAY.into_response();
        }
        bytes.extend_from_slice(&chunk);
    }
    let body = if is_html {
        match std::str::from_utf8(&bytes) {
            Ok(html) => inject_oauth_bridge(html, &st.transaction).into_bytes(),
            Err(_) => return StatusCode::BAD_GATEWAY.into_response(),
        }
    } else if is_js {
        match std::str::from_utf8(&bytes) {
            Ok(js) => js
                .replace(
                    "window.__TAURI_INTERNALS__?.invoke(`get_device_id`)",
                    "window.__FN_OAUTH_BRIDGE__.invoke(`get_device_id`)",
                )
                .replace(
                    "window.__TAURI_INTERNALS__?.invoke(`put_auth_result`,{data:e})",
                    "window.__FN_OAUTH_BRIDGE__.invoke(`put_auth_result`,{data:e})",
                )
                .into_bytes(),
            Err(_) => bytes,
        }
    } else {
        bytes
    };
    let mut builder = Response::builder().status(status);
    *builder.headers_mut().unwrap() = out_headers;
    builder
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn rewrite_location(value: &str, st: &ProxyState) -> Option<String> {
    if value.starts_with('/') && !value.starts_with("//") {
        return Some(value.to_string());
    }
    let base = reqwest::Url::parse(&st.nas_base).ok()?;
    let url = base.join(value).ok()?;
    if url.origin() != base.origin() {
        return None;
    }
    Some(format!(
        "{}{}{}",
        st.local_base,
        url.path(),
        url.query().map(|q| format!("?{q}")).unwrap_or_default()
    ))
}

fn inject_oauth_bridge(html: &str, transaction: &str) -> String {
    let script = format!(
        "<script>{}</script>",
        include_str!("bridge.js").replace("__FNSYNC_TRANSACTION__", transaction)
    );
    if let Some(start) = html.to_ascii_lowercase().find("<head") {
        if let Some(end) = html[start..].find('>') {
            let pos = start + end + 1;
            return format!("{}{}{}", &html[..pos], script, &html[pos..]);
        }
    }
    format!("{script}{html}")
}

async fn proxy_websocket(st: ProxyState, req: Request) -> Response {
    use axum::extract::ws::{Message as AxMsg, WebSocketUpgrade};
    use axum::extract::FromRequestParts;
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message};
    let (mut parts, _) = req.into_parts();
    let path = parts
        .uri
        .path_and_query()
        .map(|value| value.as_str())
        .unwrap_or("/");
    let url = st
        .nas_base
        .replacen("https://", "wss://", 1)
        .replacen("http://", "ws://", 1)
        + path;
    let mut creq = match url.as_str().into_client_request() {
        Ok(req) => req,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    for (key, value) in &parts.headers {
        if is_hop_by_hop(key.as_str())
            || matches!(
                key.as_str(),
                "cookie"
                    | "x-fnsync-transaction"
                    | "sec-websocket-key"
                    | "sec-websocket-version"
                    | "sec-websocket-extensions"
            )
        {
            continue;
        }
        creq.headers_mut().insert(key.clone(), value.clone());
    }
    if let Ok(value) = HeaderValue::from_str(&relay_cookie(&parts.headers)) {
        creq.headers_mut()
            .insert(HeaderName::from_static("cookie"), value);
    }
    let connector = if st.form.accept_self_signed {
        Some(tokio_tungstenite::Connector::Rustls(Arc::new(
            rustls::ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(NoVerifier))
                .with_no_client_auth(),
        )))
    } else {
        None
    };
    let mut cancelled = st.cancelled.clone();
    let connection = tokio::select! {
        connection = tokio::time::timeout(Duration::from_secs(30),
            tokio_tungstenite::connect_async_tls_with_config(creq, None, false, connector)) => connection,
        _ = cancelled.changed() => return StatusCode::GONE.into_response(),
    };
    let upstream = match connection {
        Ok(Ok((ws, _))) => ws,
        _ => return StatusCode::BAD_GATEWAY.into_response(),
    };
    let ws = match <WebSocketUpgrade as FromRequestParts<()>>::from_request_parts(&mut parts, &())
        .await
    {
        Ok(ws) => ws,
        Err(response) => return response.into_response(),
    };
    ws.on_upgrade(move |socket| async move {
        if !st.active.load(Ordering::SeqCst) {
            return;
        }
        let (mut up_tx, mut up_rx) = upstream.split();
        let (mut cl_tx, mut cl_rx) = socket.split();
        let fwd_up = async {
            while let Some(Ok(msg)) = cl_rx.next().await {
                let out = match msg {
                    AxMsg::Text(t) => Message::Text(t.to_string().into()),
                    AxMsg::Binary(b) => Message::Binary(b.to_vec().into()),
                    AxMsg::Ping(p) => Message::Ping(p.to_vec().into()),
                    AxMsg::Pong(p) => Message::Pong(p.to_vec().into()),
                    AxMsg::Close(_) => break,
                };
                if up_tx.send(out).await.is_err() {
                    break;
                }
            }
        };
        let fwd_down = async {
            while let Some(Ok(msg)) = up_rx.next().await {
                let out = match msg {
                    Message::Text(t) => AxMsg::Text(t.to_string().into()),
                    Message::Binary(b) => AxMsg::Binary(b.to_vec().into()),
                    Message::Ping(p) => AxMsg::Ping(p.to_vec().into()),
                    Message::Pong(p) => AxMsg::Pong(p.to_vec().into()),
                    Message::Close(_) => break,
                    _ => continue,
                };
                if cl_tx.send(out).await.is_err() {
                    break;
                }
            }
        };
        tokio::select! { _ = fwd_up => {}, _ = fwd_down => {}, _ = cancelled.changed() => {} }
    })
    .into_response()
}

#[derive(Debug)]
struct NoVerifier;
impl rustls::client::danger::ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _: &rustls_pki_types::CertificateDer<'_>,
        _: &[rustls_pki_types::CertificateDer<'_>],
        _: &rustls_pki_types::ServerName<'_>,
        _: &[u8],
        _: rustls_pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls_pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls_pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelling_while_callback_body_is_arriving_discards_the_result() {
        let (tx, result) = mpsc::channel();
        let (_cancel, cancelled) = tokio::sync::watch::channel(false);
        let active = Arc::new(AtomicBool::new(true));
        let state = ProxyState {
            nas_base: "http://selected-nas:5666".into(),
            local_base: "http://127.0.0.1:1234".into(),
            transaction: "transaction".into(),
            client: reqwest::Client::new(),
            form: ConnectForm::default(),
            result: tx,
            active: active.clone(),
            accepted: Arc::new(AtomicBool::new(false)),
            cancelled,
            started: Instant::now(),
        };
        let (body_tx, body_rx) = tokio::sync::oneshot::channel();
        let body = Body::from_stream(futures_util::stream::once(async move {
            let bytes: Vec<u8> = body_rx.await.unwrap();
            Ok::<_, std::io::Error>(bytes)
        }));
        let request = Request::builder()
            .method("POST")
            .uri("/__ipc")
            .header("origin", "http://127.0.0.1:1234")
            .header("x-fnsync-transaction", "transaction")
            .body(body)
            .unwrap();
        let callback = tokio::spawn(ipc_handler(state, request));
        active.store(false, Ordering::SeqCst);
        body_tx
            .send(
                serde_json::to_vec(
                    &serde_json::json!({"cmd":"put_auth_result", "args":{"data":{
                        "user":"admin", "uid":7, "token":"t", "secret":"cw=="
                    }}}),
                )
                .unwrap(),
            )
            .unwrap();
        assert_eq!(callback.await.unwrap().status(), StatusCode::GONE);
        assert!(
            result.try_recv().is_err(),
            "cancelled credentials must never reach the GUI"
        );
    }
}
