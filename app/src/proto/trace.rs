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
        Mutex::new(std::fs::File::create(&p).ok())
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
fn redact_json(v: &serde_json::Value) -> serde_json::Value {
    const SENSITIVE: [&str; 7] = ["password", "passwd", "secret", "token", "longToken", "cookie", "uri"];
    match v {
        serde_json::Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, val) in map {
                if SENSITIVE.iter().any(|s| s.eq_ignore_ascii_case(k))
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
            // 若正文是 JSON，先脱敏敏感键再落盘。
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(s) {
                return serde_json::Value::String(
                    redact_json(&v).to_string(),
                );
            }
            serde_json::Value::String(s.to_string())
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
