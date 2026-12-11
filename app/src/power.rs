//! Linux sleep/wake state, kept separate from the user's task run/pause intent.
use std::{sync::{atomic::{AtomicBool, Ordering}, LazyLock, Mutex}, time::{Duration, Instant}};

const WAKE_GRACE: Duration = Duration::from_secs(10);
static STATE: LazyLock<Mutex<State>> = LazyLock::new(|| Mutex::new(State::default()));
static STARTED: AtomicBool = AtomicBool::new(false);

#[derive(Default)]
struct State {
    sleeping: bool,
    wake_until: Option<Instant>,
    generation: u64,
}

impl State {
    fn prepare(&mut self, sleeping: bool, now: Instant) -> bool {
        if self.sleeping == sleeping { return false; }
        self.sleeping = sleeping;
        if !sleeping {
            self.wake_until = Some(now + WAKE_GRACE);
            self.generation = self.generation.wrapping_add(1);
        }
        true
    }
    fn transitioning(&self, now: Instant) -> bool {
        self.sleeping || self.wake_until.is_some_and(|until| now < until)
    }
}

pub fn sleeping() -> bool {
    STATE.lock().unwrap_or_else(|e| e.into_inner()).sleeping
}

pub fn in_transition() -> bool {
    STATE.lock().unwrap_or_else(|e| e.into_inner()).transitioning(Instant::now())
}

fn prepare(sleeping: bool) {
    let changed = STATE.lock().unwrap_or_else(|e| e.into_inner()).prepare(sleeping, Instant::now());
    if changed && !sleeping { crate::netwatch::notify_change(); }
}

/// Own the system bus connection in a background thread, without a monitor child process.
/// An absent login1/system bus leaves the existing routing monitor available.
pub fn start() {
    if STARTED.swap(true, Ordering::AcqRel) { return; }
    #[cfg(target_os = "linux")]
    if std::thread::Builder::new().name("fnsync-power".into()).spawn(|| loop {
        let _ = monitor();
        prepare(false); // A disconnected monitor must never leave all tasks asleep forever.
        std::thread::sleep(Duration::from_secs(5));
    }).is_err() { STARTED.store(false, Ordering::Release); }
}

#[cfg(target_os = "linux")]
fn monitor() -> zbus::Result<()> {
    let connection = zbus::blocking::Connection::system()?;
    let proxy = zbus::blocking::Proxy::new(&connection, "org.freedesktop.login1",
        "/org/freedesktop/login1", "org.freedesktop.login1.Manager")?;
    let signals = proxy.receive_signal("PrepareForSleep")?;
    if let Ok(value) = proxy.get_property::<bool>("PreparingForSleep") { prepare(value); }
    for message in signals {
        if let Ok(value) = message.body().deserialize::<bool>() { prepare(value); }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sleep_blocks_new_work_and_wake_invalidates_unchanged_routes_once() {
        let mut state = State::default();
        let now = Instant::now();
        assert!(state.prepare(true, now));
        assert!(state.sleeping);
        assert!(state.transitioning(now));
        assert!(!state.prepare(true, now));
        let before = state.generation;
        assert!(state.prepare(false, now + Duration::from_secs(1)));
        assert!(!state.sleeping);
        assert_eq!(state.generation, before + 1);
        assert!(!state.prepare(false, now + Duration::from_secs(2)));
        assert!(state.transitioning(now + Duration::from_secs(3)));
        assert!(!state.transitioning(now + Duration::from_secs(12)));
    }
}
