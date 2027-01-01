//! Lightweight Linux routing-table monitor (`/proc/net/route`).
//!
//! Bumps a global generation counter whenever network routes change so paused
//! backoff loops and idle sync workers can reconnect immediately instead of
//! waiting for the next long poll interval.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

static GENERATION: AtomicU64 = AtomicU64::new(0);
static STARTED: AtomicBool = AtomicBool::new(false);

pub(crate) fn notify_change() {
    GENERATION.fetch_add(1, Ordering::AcqRel);
}

pub fn generation() -> u64 {
    GENERATION.load(Ordering::Acquire)
}

/// Transport errors are currently flattened into strings at the session boundary.
/// Keep retries restricted to network failures, excluding auth, certificate and file errors.
/// Non-network categories are excluded before any transport matching: a
/// certificate, permission or local-storage failure never retries.
fn permanent_category(error: &str) -> bool {
    const CERTIFICATE: [&str; 5] = [
        "tls: invalid peer certificate",
        "TLS error: certificate",
        "certificate error",
        "证书过期",
        "证书无效",
    ];
    const PERMISSION: [&str; 4] = ["permission denied", "权限不足", "授权失败", "403"];
    const STORAGE: [&str; 3] = [
        "No space left on device",
        "Read-only file system",
        "配置目录权限",
    ];
    CERTIFICATE.iter().copied()
        .chain(PERMISSION.iter().copied())
        .chain(STORAGE.iter().copied())
        .any(|marker| error.contains(marker))
}

/// Strip a known endpoint or file-path context (everything before the first
/// `": "`-style boundary) so message matching never fires on a file name.
fn classify_message(error: &str) -> bool {
    // Transport errno families stay authoritative wherever they appear after
    // the io: prefix.
    if error.contains("io: ") && [32, 100, 101, 103, 104, 110, 111, 113].iter()
        .any(|code| error.contains(&format!("(os error {code})")))
    {
        return true;
    }
    // Message-prefix families: recognized anywhere a message starts, i.e. at
    // the beginning or right after a stripped context prefix.
    let prefixes = [
        "connect failed:",
        "timed out:",
        "unexpected response: timeout:",
        "read timed out",
        "io: connection closed",
        "io: closed while awaiting reply",
        "io: peer closed connection without sending TLS close_notify",
        "handshake: closed before headers",
        "io: 对端关闭连接",
        "io: failed to lookup address information",
    ];
    if prefixes.iter().any(|prefix| error.starts_with(prefix)) {
        return true;
    }
    // Known Chinese step prefixes wrap the transport message (e.g. 握手失败).
    for context in ["握手失败: ", "登录失败: ", "响应解析失败: "] {
        if let Some(tail) = error.strip_prefix(context) {
            return classify_message(tail);
        }
    }
    // Context-stripped matching: drop a leading absolute path or URL context.
    for separator in [": ", "："] {
        if let Some(position) = error.find(separator) {
            let head = &error[..position];
            let tail = &error[position + separator.len()..];
            if (head.starts_with('/') || head.contains("://")) && !head.contains(' ') {
                return classify_message(tail);
            }
        }
    }
    // Fixed Chinese transport messages and keepalive timeouts.
    error == "对端关闭连接"
        || error == "NAS Token 保活响应超时"
        || ["添加共享监听响应超时", "共享同步会话已关闭", "同步事件通道已关闭",
            "同步事件通道已停止，等待重新连接", "同步监听已停止，等待重新连接"]
            .contains(&error)
        || error == "同步事件响应超时"
        || error == "添加监听响应超时"
        || error.starts_with("io: 同步事件通道心跳超时")
        || error.starts_with("io: NAS Token 保活响应超时")
        || error.starts_with("等待 ") && error.contains(" 的响应超时（reqid ")
}

pub(crate) fn transient_transport_error(error: &str) -> bool {
    if permanent_category(error) {
        return false;
    }
    classify_message(error)
}

#[cfg(test)]
pub fn bump_for_test() {
    GENERATION.fetch_add(1, Ordering::AcqRel);
}

fn fingerprint(content: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    content.hash(&mut hasher);
    hasher.finish()
}

/// Start the background `/proc/net/route` watcher once per process.
pub fn start() {
    if STARTED.swap(true, Ordering::AcqRel) {
        return;
    }
    crate::power::start();
    #[cfg(target_os = "linux")]
    let _ = std::thread::Builder::new()
        .name("fnsync-netwatch".into())
        .spawn(|| {
            crate::power::observe_clock();
            let mut last = std::fs::read_to_string("/proc/net/route")
                .ok()
                .map(|s| fingerprint(&s));
            loop {
                std::thread::sleep(Duration::from_secs(5));
                crate::power::observe_clock();
                let current = std::fs::read_to_string("/proc/net/route")
                    .ok()
                    .map(|s| fingerprint(&s));
                if current.is_some() && current != last {
                    last = current;
                    GENERATION.fetch_add(1, Ordering::AcqRel);
                }
            }
        });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fix026_d02_contextual_transient_classification_table() {
        let transient = [
            // Endpoint prefixes stay recoverable.
            "connect failed: tcp connect error",
            "timed out: read",
            "unexpected response: timeout: body",
            "http://nas:5667: timed out: operation was canceled",
            "https://nas:5667: connect failed: dns error",
            // File-context prefixes: strip the known prefix, then classify.
            "/sync/list: timed out: read",
            "/sync/a/report.txt: connect failed: connection refused",
            "/同步/文件.txt: timed out: request deadline exceeded",
            // Linux getaddrinfo DNS temporary failures.
            "io: failed to lookup address information: Temporary failure in name resolution",
            "io: failed to lookup address information: Name or service not known",
            "connect failed: dns error: failed to lookup address information: no address",
            // Peer closure and keepalive timeouts.
            "io: 对端关闭连接",
            "对端关闭连接",
            "NAS Token 保活响应超时",
            "io: NAS Token 保活响应超时",
            // Existing recoverable families stay recoverable.
            "io: connection closed",
            "read timed out",
            "io: Connection reset by peer (os error 104)",
            "添加共享监听响应超时",
        ];
        for error in transient {
            assert!(transient_transport_error(error), "must be transient: {error}");
        }
        let permanent = [
            // Certificates, permissions and local storage are never transient.
            "certificate error",
            "tls: invalid peer certificate: UnknownIssuer",
            "TLS error: certificate expired",
            "http://nas: HTTP 403: permission denied",
            "权限不足：无法写入配置目录",
            "No space left on device (os error 28)",
            "io: Read-only file system (os error 30)",
            "授权失败（auth device mismatch）",
            // Ordinary file names carrying misleading text must not retry.
            "/sync/notes/timeout-plan.txt: 证书过期",
            "/sync/报告: timed out.txt: TLS error: certificate expired",
            "读取 /sync/a/对端关闭连接.log 失败：证书无效",
            // Unknown errors stay non-transient by default.
            "io: some unknown syscall (os error 999)",
            "自定义业务错误",
        ];
        for error in permanent {
            assert!(!transient_transport_error(error), "must not be transient: {error}");
        }
        // The card's canonical examples.
        assert!(transient_transport_error("/sync/list: timed out: read"));
        assert!(!transient_transport_error("certificate error"));
    }

    #[test]
    fn closed_shared_watches_and_http_timeouts_are_recoverable() {
        for error in ["添加共享监听响应超时", "共享同步会话已关闭", "同步事件通道已关闭", "同步事件通道已停止，等待重新连接", "timed out: request deadline exceeded"] {
            assert!(transient_transport_error(error), "{error}");
        }
        for error in ["TLS error: certificate expired", "HTTP 403: permission denied", "No space left on device (os error 28)"] {
            assert!(!transient_transport_error(error), "{error}");
        }
    }

    #[test]
    fn alignment_event_heartbeat_timeout_is_a_recoverable_transport_failure() {
        assert!(transient_transport_error("io: 同步事件通道心跳超时，等待重新连接"));
        assert!(!transient_transport_error("NAS 授权续期成功，但保存失败；请检查配置目录权限"));
    }

    #[test]
    fn tls_peer_eof_is_recoverable_without_retrying_certificate_errors() {
        let eof = "io: peer closed connection without sending TLS close_notify: https://docs.rs/rustls/latest/rustls/manual/_03_howto/index.html#unexpected-eof";
        for error in [eof.to_owned(), format!("/sync/gensign: {eof}")] {
            assert!(transient_transport_error(&error), "{error}");
        }
        for error in ["tls: invalid peer certificate: UnknownIssuer", "TLS error: certificate expired"] {
            assert!(!transient_transport_error(error), "{error}");
        }
    }

    #[test]
    fn route_fingerprint_detects_changes() {
        let a = "Iface\tDestination\tGateway\neth0\t00000000\t0101A8C0\n";
        let b = "Iface\tDestination\tGateway\nwlan0\t00000000\t0102A8C0\n";
        assert_eq!(fingerprint(a), fingerprint(a));
        assert_ne!(fingerprint(a), fingerprint(b));
    }
}
