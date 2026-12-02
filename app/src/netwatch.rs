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

pub fn generation() -> u64 {
    GENERATION.load(Ordering::Acquire)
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
    #[cfg(target_os = "linux")]
    let _ = std::thread::Builder::new()
        .name("fnsync-netwatch".into())
        .spawn(|| {
            let mut last = std::fs::read_to_string("/proc/net/route")
                .ok()
                .map(|s| fingerprint(&s));
            loop {
                std::thread::sleep(Duration::from_secs(5));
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
    fn route_fingerprint_detects_changes() {
        let a = "Iface\tDestination\tGateway\neth0\t00000000\t0101A8C0\n";
        let b = "Iface\tDestination\tGateway\nwlan0\t00000000\t0102A8C0\n";
        assert_eq!(fingerprint(a), fingerprint(a));
        assert_ne!(fingerprint(a), fingerprint(b));
    }
}
