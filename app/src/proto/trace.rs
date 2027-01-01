//! Wire-level tracing.
//!
//! Set `FNSYNC_TRACE=1` to record every HTTP request/response and every
//! WebSocket frame to a JSONL file. This is the cheapest way to learn the
//! protocol from a real NAS: our own client already speaks it, so no proxy,
//! no certificate juggling, and no modification of the vendor binary.
//!
//! Default destination is `$XDG_STATE_HOME/fn-sync-client/trace.jsonl`
//! (`~/.local/state/...`), overridable with `FNSYNC_TRACE_FILE`.
//!
//! Secrets are redacted before writing: cookie values, tokens and passwords
//! never land on disk. Header *names* are kept so the shape stays visible.

use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

fn enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        std::env::var("FNSYNC_TRACE")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    })
}

fn path() -> PathBuf {
    if let Ok(p) = std::env::var("FNSYNC_TRACE_FILE") {
        return PathBuf::from(p);
    }
    let base = std::env::var("XDG_STATE_HOME")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var("HOME").ok().map(|h| PathBuf::from(h).join(".local/state")))
        .unwrap_or_else(|| PathBuf::from("."));
    base.join("fn-sync-client").join("trace.jsonl")
}

fn sink() -> &'static Mutex<Option<std::fs::File>> {
    static SINK: OnceLock<Mutex<Option<std::fs::File>>> = OnceLock::new();
    SINK.get_or_init(|| {
        if !enabled() {
            return Mutex::new(None);
        }
        let p = path();
        if let Some(dir) = p.parent() {
            let _ = std::fs::create_dir_all(dir);
        }
        let file = std::fs::OpenOptions::new()
            .write(true).create(true).mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&p)
            .and_then(|file| {
                use std::os::unix::fs::MetadataExt;
                let meta = file.metadata()?;
                if !meta.is_file() || meta.uid() != unsafe { libc::geteuid() } {
                    return Err(std::io::Error::other("trace file must be owned by current user"));
                }
                file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
                file.set_len(0)?;
                Ok(file)
            });
        Mutex::new(file.ok())
    })
}

/// Where the trace file lives, for the UI / CLI to report.
pub fn trace_path() -> Option<PathBuf> {
    if enabled() {
        Some(path())
    } else {
        None
    }
}

/// 递归脱敏 JSON 里的敏感键。
///
/// WebSocket 帧的 payload 常常就是登录/请求 JSON，里面直接带 `password`
/// 或会话 `secret`；只靠 header 脱敏不够。
/// Normalize a key before matching: lowercase and strip separators so every
/// case/underscore/hyphen spelling of a sensitive name is covered.
fn normalize_key(key: &str) -> String {
    key.to_ascii_lowercase()
        .chars()
        .filter(|c| *c != '_' && *c != '-')
        .collect()
}

fn redact_json(v: &serde_json::Value) -> serde_json::Value {
    const SENSITIVE: [&str; 11] = ["password", "passwd", "secret", "token", "longtoken", "accesstoken", "refreshtoken", "twofasecret", "cookie", "uri", "authx"];
    match v {
        serde_json::Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, val) in map {
                let normalized = normalize_key(k);
                if SENSITIVE.iter().any(|s| *s == normalized)
                    && matches!(val, serde_json::Value::String(_))
                {
                    out.insert(k.clone(), serde_json::Value::String("<redacted>".into()));
                } else {
                    out.insert(k.clone(), redact_json(val));
                }
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(a) => serde_json::Value::Array(a.iter().map(redact_json).collect()),
        other => other.clone(),
    }
}

fn redact_header(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    n == "cookie"
        || n == "authorization"
        || n == "set-cookie"
        || n == "x-sign"
        || n == "x-session"
        || n == "x-user-token"
        || n == "authx"
}

/// Summarise a header list, keeping names and masking sensitive values.
fn headers_json(headers: &[(String, String)]) -> serde_json::Value {
    let mut out = serde_json::Map::new();
    for (k, v) in headers {
        if redact_header(k) {
            out.insert(
                k.clone(),
                serde_json::Value::String(format!("<redacted {} bytes>", v.len())),
            );
        } else {
            out.insert(k.clone(), serde_json::Value::String(v.clone()));
        }
    }
    serde_json::Value::Object(out)
}

fn preview(bytes: &[u8], limit: usize) -> serde_json::Value {
    if bytes.len() > limit {
        return serde_json::Value::String(format!("<{} bytes, truncated>", bytes.len()));
    }
    match std::str::from_utf8(bytes) {
        Ok(s) if s.chars().all(|c| !c.is_control() || c == '\n' || c == '\t') => {
            // fnOS signs authenticated frames as base64(HMAC-SHA256) + JSON.
            // The prefix is protocol metadata, never part of the JSON envelope.
            let signed = s.get(..44).is_some_and(|prefix| {
                crate::proto::fnos_ws::b64_decode(prefix).is_some_and(|mac| mac.len() == 32)
            });
            let json = if signed { &s[44..] } else { s };
            // 若正文是 JSON，先脱敏敏感键再落盘。
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(json) {
                return serde_json::Value::String(
                    redact_json(&v).to_string(),
                );
            }
            if signed || json.trim_start().starts_with(['{', '[']) {
                return serde_json::Value::String("<unparseable protocol payload omitted>".into());
            }
            serde_json::Value::String(crate::desktop_settings::redact(s))
        }
        _ => serde_json::Value::String(format!("<{} binary bytes>", bytes.len())),
    }
}

fn http_preview(url: &str, body: &[u8]) -> serde_json::Value {
    if url.contains("/sync/") {
        serde_json::Value::String(format!("<{} sync bytes omitted>",body.len()))
    } else { preview(body,4096) }
}

fn write(mut entry: serde_json::Value) {
    if !enabled() {
        return;
    }
    let Ok(mut guard) = sink().lock() else {
        return;
    };
    let Some(file) = guard.as_mut() else {
        return;
    };
    if let Some(obj) = entry.as_object_mut() {
        obj.insert(
            "t_ms".to_string(),
            serde_json::Value::from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0),
            ),
        );
    }
    if serde_json::to_writer(&mut *file, &entry).is_ok() {
        let _ = file.write_all(b"\n");
        let _ = file.flush();
    }
}

/// Record a transport-level failure.
pub fn write_error(url: &str, message: &str) {
    if !enabled() {
        return;
    }
    write(serde_json::json!({
        "kind": "error",
        "url": url,
        "message": message,
    }));
}

/// Record an outbound or inbound HTTP message.
pub fn http(kind: &str, method: &str, url: &str, headers: &[(String, String)], body: &[u8]) {
    if !enabled() {
        return;
    }
    write(serde_json::json!({
        "kind": kind,
        "transport": "http",
        "method": method,
        "url": url,
        "headers": headers_json(headers),
        "body": http_preview(url, body),
        "body_len": body.len(),
    }));
}

/// Record an HTTP response.
pub fn http_response(url: &str, status: u16, headers: &[(String, String)], body: &[u8]) {
    if !enabled() {
        return;
    }
    write(serde_json::json!({
        "kind": "response",
        "transport": "http",
        "url": url,
        "status": status,
        "headers": headers_json(headers),
        "body": http_preview(url, body),
        "body_len": body.len(),
    }));
}

/// Preserve request and response metadata while a sync body streams to disk.
pub fn http_stream(url: &str, status: Option<u16>, headers: &[(String,String)], length: Option<u64>) {
    if !enabled() { return; }
    write(serde_json::json!({
        "kind": if status.is_some() { "response" } else { "request" },
        "transport": "http", "method":"POST", "url":url, "status":status,
        "headers": headers_json(headers), "body":"<sync stream omitted>", "body_len":length,
    }));
}

/// Record one WebSocket frame.
pub fn ws(kind: &str, url: &str, payload: &[u8]) {
    if !enabled() {
        return;
    }
    write(serde_json::json!({
        "kind": kind,
        "transport": "websocket",
        "url": url,
        "payload": preview(payload, 4096),
        "payload_len": payload.len(),
    }));
}

/// Record the WebSocket handshake outcome.
pub fn ws_handshake(url: &str, status: u16, headers: &[(String, String)]) {
    if !enabled() {
        return;
    }
    write(serde_json::json!({
        "kind": "handshake",
        "transport": "websocket",
        "url": url,
        "status": status,
        "headers": headers_json(headers),
    }));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redaction_covers_the_sensitive_names() {
        for h in ["cookie", "Cookie", "Authorization", "set-cookie", "x-sign", "x-session"] {
            assert!(redact_header(h), "{} should be redacted", h);
        }
        for h in ["x-comm-action", "content-type", "x-agent"] {
            assert!(!redact_header(h), "{} should be kept", h);
        }
    }

    #[test]
    fn fix026_d05_sensitive_aliases_and_variants_are_redacted() {
        const SENTINEL: &str = "SENTINEL-PRIVATE";
        // Nested JSON with case and underscore variants of the new keys.
        for key in [
            "twofaSecret", "twofa_secret", "TWOFA_SECRET", "twofasecret",
            "accessToken", "access_token", "ACCESS_TOKEN", "accesstoken",
            "refreshToken", "refresh_Token", "REFRESH_TOKEN", "refreshtoken",
            "longtoken", "long-Token",
        ] {
            let payload = serde_json::json!({ "wrap": { key: SENTINEL, "keep": 5 } });
            let redacted = redact_json(&payload).to_string();
            assert!(!redacted.contains(SENTINEL), "{key} leaked: {redacted}");
        }
        // The card's canonical example.
        assert!(!redact_json(&serde_json::json!({"refresh_Token":"SENTINEL"})).to_string().contains("SENTINEL"));
        // Non-sensitive keys stay readable.
        assert!(redact_json(&serde_json::json!({"username":"admin"})).to_string().contains("admin"));
    }

    #[test]
    fn fix026_d05_authx_header_is_redacted() {
        assert!(redact_header("authx"));
        assert!(redact_header("AuthX"));
        assert!(redact_header("AUTHX"));
        assert!(!redact_header("x-auth-keep"));
        let v = headers_json(&[("authx".into(), "SENTINEL-HEADER".into())]);
        assert!(!v.to_string().contains("SENTINEL-HEADER"));
    }

    #[test]
    fn json_payload_passwords_are_redacted() {
        let raw = br#"{"req":"user.login","user":"admin","password":"hunter2"}"#;
        let p = preview(raw, 4096);
        let text = p.as_str().unwrap();
        assert!(!text.contains("hunter2"), "密码泄露到 trace: {}", text);
        assert!(text.contains("<redacted>"));
        // 非敏感字段保留，便于排查
        assert!(text.contains("admin"));
        assert!(text.contains("user.login"));
    }

    #[test]
    fn nested_secrets_are_redacted() {
        let raw = br#"{"data":{"secret":"abc","token":"t","nested":{"password":"x"},"keep":1}}"#;
        let text = preview(raw, 4096);
        let t = text.as_str().unwrap();
        for bad in ["\"abc\"", "\"t\"", "\"x\""] {
            assert!(!t.contains(bad), "泄露 {} 于 {}", bad, t);
        }
        assert!(t.contains("\"keep\":1"));
    }

    #[test]
    fn trace_is_off_by_default() {
        // No FNSYNC_TRACE in the test environment.
        if std::env::var("FNSYNC_TRACE").is_err() {
            assert!(!enabled());
            assert!(trace_path().is_none());
        }
    }

    #[test]
    fn header_summary_masks_values_not_names() {
        let v = headers_json(&[
            ("x-comm-action".into(), "query_nas_os_edition".into()),
            ("cookie".into(), "uid=1; secret=x".into()),
        ]);
        assert_eq!(v["x-comm-action"], "query_nas_os_edition");
        assert!(v["cookie"].as_str().unwrap().starts_with("<redacted"));
    }

    #[test]
    fn sync_login_token_header_is_redacted() {
        let v = headers_json(&[("x-user-token".into(), "private-token-fixture".into())]);
        assert!(!v.to_string().contains("private-token-fixture"));
    }

    #[test]
    fn sync_file_contents_are_never_previewed_in_trace() {
        for endpoint in ["genapply","gendiff"] {
            let value = http_preview(&format!("https://nas/sync/{endpoint}"), b"password=private-fixture\n");
            assert!(!value.to_string().contains("private-fixture"));
        }
    }
}

#[cfg(test)]
mod review_regressions {
    use super::*;
    use crate::proto::fnos_ws::{b64_encode, hmac_sha256};
    #[test]
    fn review_signed_websocket_tokens_are_redacted() {
        let body =
            r#"{"req":"user.tokenLogin","token":"synthetic-private-refresh-token","si":"fixture"}"#;
        let frame = format!(
            "{}{}",
            b64_encode(&hmac_sha256(b"fixture-key", body.as_bytes())),
            body
        );
        let traced = preview(frame.as_bytes(), 4096);
        println!("preview={traced}");
        assert!(
            !traced
                .to_string()
                .contains("synthetic-private-refresh-token"),
            "signed frames must redact the JSON after the HMAC prefix"
        );
    }
}

#[cfg(test)]
mod trace_edge_tests {
    use super::*;
    #[test]
    fn signed_payload_aliases_and_malformed_json_never_expose_credentials() {
        use crate::proto::fnos_ws::{b64_encode, hmac_sha256};
        for body in [
            r#"{"data":{"long_token":"private-long","access_token":"private-access","refresh_token":"private-refresh"},"keep":7}"#,
            r#"{"token":"private-incomplete""#,
        ] {
            let frame = format!(
                "{}{}",
                b64_encode(&hmac_sha256(b"test-key", body.as_bytes())),
                body
            );
            assert!(!preview(frame.as_bytes(), 4096)
                .to_string()
                .contains("private-"));
        }
        assert!(preview(br#"{"keep":7}"#, 4096).to_string().contains("keep"));
    }
    #[test]
    fn trace_sink_tightens_existing_file_before_writing() {
        const CHILD: &str = "FNSYNC_TEST_TRACE_PERMISSIONS";
        if std::env::var_os(CHILD).is_some() {
            ws("send-text", "ws://fixture", br#"{"token":"private-trace"}"#);
            let path = std::path::PathBuf::from(std::env::var_os("FNSYNC_TRACE_FILE").unwrap());
            use std::os::unix::fs::MetadataExt;
            assert_eq!(std::fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
            assert!(!std::fs::read_to_string(path)
                .unwrap()
                .contains("private-trace"));
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("trace.jsonl");
        std::fs::write(&file, b"legacy").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "proto::trace::trace_edge_tests::trace_sink_tightens_existing_file_before_writing",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("FNSYNC_TRACE", "1")
            .env("FNSYNC_TRACE_FILE", file)
            .status()
            .unwrap();
        assert!(status.success());
    }
}
