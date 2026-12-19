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
pub(crate) fn transient_transport_error(error: &str) -> bool {
    (error.contains("io: ") && [32, 100, 101, 103, 104, 110, 111, 113].iter()
        .any(|code| error.contains(&format!("(os error {code})"))))
        || error.contains("read timed out")
        || error.contains("io: connection closed")
        || error.contains("io: closed while awaiting reply")
        || error.contains("io: peer closed connection without sending TLS close_notify")
        || error.contains("handshake: closed before headers")
        || error.starts_with("connect failed:")
        || error.starts_with("timed out:")
        || ["添加共享监听响应超时", "共享同步会话已关闭", "同步事件通道已关闭",
            "同步事件通道已停止，等待重新连接", "同步监听已停止，等待重新连接"]
            .contains(&error)
        || error == "同步事件响应超时"
        || error == "添加监听响应超时"
        || error.starts_with("io: 同步事件通道心跳超时")
        || (error.starts_with("等待 ") && error.contains(" 的响应超时（reqid "))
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
