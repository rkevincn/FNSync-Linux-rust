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
    clock_gap: Option<(Duration, u64)>,
}

impl State {
    fn observe_clocks(&mut self, boot: Duration, monotonic: Duration, now: Instant) -> bool {
        let gap = boot.saturating_sub(monotonic);
        let previous = self.clock_gap.replace((gap, self.generation));
        if previous.is_some_and(|(old, generation)| generation == self.generation
            && gap.saturating_sub(old) >= Duration::from_secs(3)) {
            if !self.prepare(false, now) {
                self.wake_until = Some(now + WAKE_GRACE);
                self.generation = self.generation.wrapping_add(1);
            }
            self.clock_gap = Some((gap, self.generation));
            return true;
        }
        false
    }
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

/// CLOCK_BOOTTIME includes suspend; CLOCK_MONOTONIC excludes it. Wall-clock
/// corrections therefore do not masquerade as a sleep/wake transition.
pub(crate) fn observe_clock() {
    #[cfg(target_os = "linux")]
    {
        fn clock(id: libc::clockid_t) -> Option<Duration> {
            let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
            if unsafe { libc::clock_gettime(id, &mut time) } != 0 || time.tv_sec < 0
                || !(0..1_000_000_000).contains(&time.tv_nsec) { return None; }
            Some(Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
        }
        let sample = || {
            let before = clock(libc::CLOCK_MONOTONIC)?;
            let boot = clock(libc::CLOCK_BOOTTIME)?;
            let after = clock(libc::CLOCK_MONOTONIC)?;
            // Discard a sample preempted between the two clock reads.
            (after.saturating_sub(before) < Duration::from_millis(250)).then_some((boot, after))
        };
        if let Some((boot, monotonic)) = sample() {
            let changed = STATE.lock().unwrap_or_else(|e| e.into_inner()).observe_clocks(boot, monotonic, Instant::now());
            if changed { crate::netwatch::notify_change(); }
        }
    }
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
    fn alignment_missed_sleep_notification_recovers_once_from_the_clock_gap() {
        let mut state=State::default(); let now=Instant::now();
        assert!(!state.observe_clocks(Duration::from_secs(100),Duration::from_secs(70),now));
        assert!(!state.observe_clocks(Duration::from_secs(105),Duration::from_secs(75),now));
        assert!(state.observe_clocks(Duration::from_secs(165),Duration::from_secs(80),now+Duration::from_secs(5)));
        assert_eq!(state.generation,1); assert!(!state.sleeping); assert!(state.transitioning(now+Duration::from_secs(6)));
        assert!(!state.observe_clocks(Duration::from_secs(170),Duration::from_secs(85),now+Duration::from_secs(6)));
        assert_eq!(state.generation,1);
    }

    #[test]
    fn alignment_clock_fallback_does_not_duplicate_an_explicit_wake() {
        let mut state=State::default(); let now=Instant::now();
        state.observe_clocks(Duration::from_secs(100),Duration::from_secs(70),now);
        state.prepare(true,now); state.prepare(false,now+Duration::from_secs(1));
        assert!(!state.observe_clocks(Duration::from_secs(165),Duration::from_secs(75),now+Duration::from_secs(2)));
        assert_eq!(state.generation,1);
    }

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
