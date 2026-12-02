//! TrafficCounter and reservation algorithm ported from xmlijian/fn-sync-linux-unofficial
//! at 9c2a0d5, generic src-tauri/src/traffic.rs (GPL-3.0). Modified 2026-12-02
//! for blocking readers, shared display samples and live rate changes.
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::Instant;

static TX: AtomicI64 = AtomicI64::new(0);
static RX: AtomicI64 = AtomicI64::new(0);
#[cfg(test)]
pub(crate) fn totals() -> (i64, i64) { (TX.load(Ordering::Relaxed), RX.load(Ordering::Relaxed)) }
static SAMPLE: LazyLock<Mutex<(Instant, i64, i64, (i64, i64))>> = LazyLock::new(|| {
    Mutex::new((
        Instant::now(),
        TX.load(Ordering::Relaxed),
        RX.load(Ordering::Relaxed),
        (0, 0),
    ))
});

#[derive(Default)]
pub struct TrafficCounter;

impl TrafficCounter {
    pub fn new() -> Self {
        Self
    }

    pub fn load(&self) -> (i64, i64) {
        let tx = TX.load(Ordering::Relaxed);
        let rx = RX.load(Ordering::Relaxed);
        let mut sample = SAMPLE.lock().unwrap_or_else(|e| e.into_inner());
        if sample.0.elapsed() < Duration::from_millis(750) {
            return sample.3;
        }
        let seconds = sample.0.elapsed().as_secs_f64().max(0.001);
        let rates = (
            ((tx - sample.1) as f64 / seconds) as i64,
            ((rx - sample.2) as f64 / seconds) as i64,
        );
        *sample = (Instant::now(), tx, rx, rates);
        rates
    }

    pub fn add(&self, tx: i64, rx: i64) {
        TX.fetch_add(tx, Ordering::Relaxed);
        RX.fetch_add(rx, Ordering::Relaxed);
    }
}

use std::{
    cell::RefCell,
    io::{self, Read, Write},
    sync::{atomic::AtomicBool, Arc, Condvar, Weak},
    time::Duration,
};

/// Only connections belonging to this task are interrupted. Active HTTP bodies
/// retain their agent until the reader drops it, including after response headers.
#[derive(Default)]
pub struct Cancellation {
    paused: AtomicBool,
    stopping: AtomicBool,
    active: Mutex<Vec<Weak<ureq::Agent>>>,
}

impl Cancellation {
    pub fn pause(&self) {
        let mut active = self.active.lock().unwrap();
        self.paused.store(true, Ordering::Release);
        for agent in active.drain(..).filter_map(|agent| agent.upgrade()) {
            agent.as_ref().clone().shutdown();
        }
    }
    pub fn resume(&self) {
        let _active = self.active.lock().unwrap();
        if !self.stopping.load(Ordering::Acquire) {
            self.paused.store(false, Ordering::Release);
        }
    }
    pub fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        self.pause();
    }
    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }
    fn register(&self, agent: &Arc<ureq::Agent>) {
        let mut active = self.active.lock().unwrap();
        if self.is_paused() {
            agent.as_ref().clone().shutdown();
        } else {
            active.retain(|a| a.strong_count() != 0);
            active.push(Arc::downgrade(agent));
        }
    }
}

thread_local! { static CANCEL: RefCell<Option<Arc<Cancellation>>> = const { RefCell::new(None) }; }
pub fn bind(flag: Arc<Cancellation>) {
    CANCEL.with(|slot| *slot.borrow_mut() = Some(flag));
}
pub fn cancel_flag() -> Option<Arc<Cancellation>> {
    CANCEL.with(|slot| slot.borrow().clone())
}

/// Start work belonging to the caller's task.
pub fn spawn_task<T: Send + 'static>(
    name: &str,
    work: impl FnOnce() -> T + Send + 'static,
) -> io::Result<std::thread::JoinHandle<T>> {
    let cancel = cancel_flag();
    std::thread::Builder::new()
        .name(name.into())
        .spawn(move || {
            if let Some(cancel) = cancel {
                bind(cancel);
            }
            work()
        })
}

pub fn active_agent(agent: ureq::Agent) -> Arc<ureq::Agent> {
    let agent = Arc::new(agent);
    if let Some(cancel) = cancel_flag() {
        cancel.register(&agent);
    }
    agent
}

pub fn finish_cleanup<T>(action: impl FnOnce() -> T) -> T {
    let previous = CANCEL.with(|slot| slot.take());
    struct Restore(Option<Arc<Cancellation>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CANCEL.with(|slot| slot.replace(self.0.take()));
        }
    }
    let _restore = Restore(previous);
    action()
}
pub fn checkpoint() -> io::Result<()> {
    if CANCEL.with(|slot| slot.borrow().as_ref().is_some_and(|f| f.is_paused())) {
        return Err(io::Error::other("同步已暂停，恢复后重新核验"));
    }
    Ok(())
}

thread_local! { static PROGRESS: RefCell<Option<Arc<dyn Fn(u64) + Send + Sync>>> = const { RefCell::new(None) }; }
/// Run `work` with reconstructed file bytes reported
/// to `sink`. The binding lasts for `work` only, like the task's cancel flag.
pub fn download_progress<T>(sink: Arc<dyn Fn(u64) + Send + Sync>, work: impl FnOnce() -> T) -> T {
    let previous = PROGRESS.with(|slot| slot.replace(Some(sink)));
    struct Restore(Option<Arc<dyn Fn(u64) + Send + Sync>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            PROGRESS.with(|slot| slot.replace(self.0.take()));
        }
    }
    let _restore = Restore(previous);
    work()
}
#[derive(Clone)]
struct DownloadMetrics {
    payload: Arc<dyn Fn(u64) + Send + Sync>,
    phase: Arc<dyn Fn(&'static str) + Send + Sync>,
}
thread_local! { static DOWNLOAD_METRICS: RefCell<Option<DownloadMetrics>> = const { RefCell::new(None) }; }
/// Observe the file payload and lifecycle independently of output progress.
pub fn download_metrics<T>(
    payload: Arc<dyn Fn(u64) + Send + Sync>,
    phase: Arc<dyn Fn(&'static str) + Send + Sync>,
    work: impl FnOnce() -> T,
) -> T {
    let previous =
        DOWNLOAD_METRICS.with(|slot| slot.replace(Some(DownloadMetrics { payload, phase })));
    struct Restore(Option<DownloadMetrics>);
    impl Drop for Restore {
        fn drop(&mut self) {
            DOWNLOAD_METRICS.with(|slot| slot.replace(self.0.take()));
        }
    }
    let _restore = Restore(previous);
    work()
}
pub fn download_phase(phase: &'static str) {
    DOWNLOAD_METRICS.with(|slot| {
        if let Some(metrics) = slot.borrow().as_ref() {
            (metrics.phase)(phase);
        }
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UploadEvent {
    Start(u64),
    Sent(u64),
    Phase(&'static str),
}
type UploadSink = Arc<dyn Fn(UploadEvent) + Send + Sync>;
thread_local! { static UPLOAD_METRICS: RefCell<Option<UploadSink>> = const { RefCell::new(None) }; }
pub(crate) fn upload_metrics<T>(sink: UploadSink, work: impl FnOnce() -> T) -> T {
    let previous = UPLOAD_METRICS.with(|slot| slot.replace(Some(sink)));
    struct Restore(Option<UploadSink>);
    impl Drop for Restore {
        fn drop(&mut self) {
            UPLOAD_METRICS.with(|slot| slot.replace(self.0.take()));
        }
    }
    let _restore = Restore(previous);
    work()
}
fn upload_event(event: UploadEvent) {
    UPLOAD_METRICS.with(|slot| {
        if let Some(sink) = slot.borrow().as_ref() { sink(event); }
    });
}
pub(crate) fn upload_start(total: u64) { upload_event(UploadEvent::Start(total)); }
pub(crate) fn upload_sent(bytes: u64) { upload_event(UploadEvent::Sent(bytes)); }
pub(crate) fn upload_phase(phase: &'static str) { upload_event(UploadEvent::Phase(phase)); }
/// Meter only a GenDiff response body. Signature readers keep using download().
pub fn download_payload<R: Read>(input: R) -> impl Read {
    struct Payload<R>(R);
    impl<R: Read> Read for Payload<R> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.0.read(buf)?;
            if n > 0 {
                DOWNLOAD_METRICS.with(|slot| {
                    if let Some(metrics) = slot.borrow().as_ref() {
                        (metrics.payload)(n as u64);
                    }
                });
            }
            Ok(n)
        }
    }
    Payload(download(input))
}

fn report_downloaded(bytes: u64) {
    PROGRESS.with(|slot| {
        if let Some(sink) = slot.borrow().as_ref() {
            sink(bytes);
        }
    });
}

/// Count file content written, including blocks reused by a delta. Metadata,
/// signatures and protocol framing are not part of a file's completion share.
pub fn download_output<W: Write>(output: W) -> impl Write {
    struct Output<W>(W);
    impl<W: Write> Write for Output<W> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let written = self.0.write(bytes)?;
            report_downloaded(written as u64);
            Ok(written)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.0.flush()
        }
    }
    Output(output)
}

struct State {
    rate: u64,
    next: Instant,
    generation: u64,
    total: u64,
}
struct Channel {
    state: Mutex<State>,
    change: Condvar,
    upload: bool,
}
impl Default for Channel {
    fn default() -> Self {
        Self {
            state: Mutex::new(State {
                rate: 0,
                next: Instant::now(),
                generation: 0,
                total: 0,
            }),
            change: Condvar::new(),
            upload: false,
        }
    }
}
impl Channel {
    fn set_limit(&self, bytes: u64) {
        let mut s = self.state.lock().unwrap();
        if s.rate != bytes {
            s.rate = bytes;
            s.next = Instant::now();
            s.generation += 1;
            self.change.notify_all();
        }
    }
    fn account(&self, bytes: usize) -> io::Result<()> {
        let mut s = self.state.lock().unwrap();
        loop {
            checkpoint()?;
            if s.rate == 0 {
                break;
            }
            let generation = s.generation;
            let until =
                s.next.max(Instant::now()) + Duration::from_secs_f64(bytes as f64 / s.rate as f64);
            s.next = until;
            while generation == s.generation {
                checkpoint()?;
                let left = until.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    break;
                }
                s = self
                    .change
                    .wait_timeout(s, left.min(Duration::from_millis(50)))
                    .unwrap()
                    .0;
            }
            if generation == s.generation {
                break;
            }
        }
        s.total += bytes as u64;
        let bytes = bytes as i64;
        if self.upload {
            TrafficCounter.add(bytes, 0);
        } else {
            TrafficCounter.add(0, bytes);
        }
        Ok(())
    }
}
static UP: LazyLock<Channel> = LazyLock::new(|| Channel {
    upload: true,
    ..Channel::default()
});
static DOWN: LazyLock<Channel> = LazyLock::new(Channel::default);
pub fn configure(up_kib: u32, down_kib: u32) {
    UP.set_limit(u64::from(up_kib) * 1024);
    DOWN.set_limit(u64::from(down_kib) * 1024);
}
struct Meter<'a, R> {
    input: R,
    channel: &'a Channel,
}
impl<R: Read> Read for Meter<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        checkpoint()?;
        let rate = self.channel.state.lock().unwrap().rate;
        let chunk = if rate == 0 {
            65536
        } else {
            (rate / 10).clamp(1, 65536) as usize
        };
        let count = chunk.min(buf.len());
        let n = self.input.read(&mut buf[..count])?;
        if n > 0 {
            self.channel.account(n)?;
        }
        Ok(n)
    }
}
pub fn upload<R: Read>(input: R) -> impl Read {
    Meter {
        input,
        channel: &UP,
    }
}
pub fn download<R: Read>(input: R) -> impl Read {
    Meter {
        input,
        channel: &DOWN,
    }
}
pub fn rate_label() -> String {
    let (up, down) = TrafficCounter::new().load();
    format!(
        "↑ {}    ↓ {}",
        speed_label(up.max(0) as u64),
        speed_label(down.max(0) as u64)
    )
}
pub fn speed_label(bytes_per_second: u64) -> String {
    format!("{}/s", crate::model::human_bytes(bytes_per_second))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stopping_is_terminal_even_when_resume_was_queued() {
        let cancellation = Cancellation::default();
        cancellation.pause();
        cancellation.resume();
        assert!(!cancellation.is_paused());
        cancellation.stop();
        cancellation.resume();
        assert!(cancellation.is_paused());
    }
    #[test]
    fn adaptive_byte_rates_use_scaled_units() {
        for (value, expected) in [(0, "0 B/s"), (999, "999 B/s"), (1024, "1.0 KB/s"),
            (1536, "1.5 KB/s"), (1_048_576, "1.0 MB/s"), (1_610_612_736, "1.5 GB/s")] {
            assert_eq!(speed_label(value), expected);
        }
        assert_eq!(rate_label(), "↑ 0 B/s    ↓ 0 B/s");
    }
    #[test]
    fn spawned_task_stops_reading_when_parent_is_paused() {
        // Bind on a fresh thread so the test harness keeps no task-local state.
        std::thread::spawn(|| {
            let flag = Arc::new(Cancellation::default());
            bind(flag.clone());
            let (ready_tx, ready_rx) = std::sync::mpsc::channel();
            let (go_tx, go_rx) = std::sync::mpsc::channel();
            let child = spawn_task("cancel-test", move || {
                ready_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                let mut stream = download(io::repeat(0).take(16));
                io::copy(&mut stream, &mut io::sink())
            })
            .unwrap();
            ready_rx.recv_timeout(Duration::from_secs(2)).unwrap();
            flag.pause();
            go_tx.send(()).unwrap();
            assert!(
                child.join().unwrap().is_err(),
                "child ignored the task pause"
            );
        })
        .join()
        .unwrap();
    }
    #[test]
    fn download_progress_counts_file_content_and_ignores_signature_reads() {
        let seen = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let sink: Arc<dyn Fn(u64) + Send + Sync> = {
            let seen = Arc::clone(&seen);
            Arc::new(move |bytes| {
                seen.fetch_add(bytes, Ordering::Relaxed);
            })
        };
        let copied = download_progress(Arc::clone(&sink), || {
            // Protocol/signature traffic arrives before and after the body.
            io::copy(&mut download(io::repeat(0).take(200)), &mut io::sink()).unwrap();
            let copied = io::copy(
                &mut download(io::repeat(0).take(100_000)),
                &mut download_output(io::sink()),
            )
            .unwrap();
            io::copy(&mut download(io::repeat(0).take(300)), &mut io::sink()).unwrap();
            copied
        });
        assert_eq!(copied, 100_000);
        assert_eq!(seen.load(Ordering::Relaxed), 100_000);
        // The binding lasts for the wrapped work only.
        download_output(io::sink()).write_all(&[0; 10]).unwrap();
        download_progress(Arc::clone(&sink), || {
            io::copy(&mut upload(io::repeat(0).take(10)), &mut io::sink()).unwrap()
        });
        assert_eq!(seen.load(Ordering::Relaxed), 100_000);
    }

    #[test]
    fn progress_payload_excludes_signatures_and_cached_delta_copies_and_restores_binding() {
        let network = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let output = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let phases = Arc::new(Mutex::new(Vec::new()));
        let payload: Arc<dyn Fn(u64) + Send + Sync> = {
            let network = network.clone();
            Arc::new(move |n| {
                network.fetch_add(n, Ordering::Relaxed);
            })
        };
        let phase: Arc<dyn Fn(&'static str) + Send + Sync> = {
            let phases = phases.clone();
            Arc::new(move |p| phases.lock().unwrap().push(p))
        };
        let written: Arc<dyn Fn(u64) + Send + Sync> = {
            let output = output.clone();
            Arc::new(move |n| {
                output.fetch_add(n, Ordering::Relaxed);
            })
        };
        let mut basis = tempfile::tempfile().unwrap();
        basis.write_all(b"abcd").unwrap();
        let patch =
            crate::sync::delta::diff(&crate::sync::delta::signature(b"abcd", 4), b"abcdXYZ").unwrap();
        download_metrics(payload.clone(), phase, || {
            download_progress(written, || {
                io::copy(&mut download(&b"signature"[..]), &mut io::sink()).unwrap();
                download_phase("downloading");
                crate::sync::delta::apply_to(
                    &mut basis,
                    download_payload(&patch[..]),
                    download_output(io::sink()),
                    7,
                )
                .unwrap();
                download_phase("verifying");
            })
        });
        assert_eq!(network.load(Ordering::Relaxed), patch.len() as u64);
        assert_eq!(output.load(Ordering::Relaxed), 7);
        assert_eq!(*phases.lock().unwrap(), ["downloading", "verifying"]);
        io::copy(&mut download_payload(&b"outside"[..]), &mut io::sink()).unwrap();
        assert_eq!(network.load(Ordering::Relaxed), patch.len() as u64);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            download_metrics(payload, Arc::new(|_| {}), || panic!("abandoned"));
        }));
        assert!(result.is_err());
        io::copy(&mut download_payload(&b"after panic"[..]), &mut io::sink()).unwrap();
        assert_eq!(network.load(Ordering::Relaxed), patch.len() as u64);
    }

    #[test]
    fn delta_reused_blocks_count_towards_file_completion() {
        let mut basis = tempfile::tempfile().unwrap();
        basis.write_all(b"abcd").unwrap();
        let patch =
            crate::sync::delta::diff(&crate::sync::delta::signature(b"abcd", 4), b"abcdXYZ")
                .unwrap();
        let seen = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let sink: Arc<dyn Fn(u64) + Send + Sync> = {
            let seen = seen.clone();
            Arc::new(move |bytes| {
                seen.fetch_add(bytes, Ordering::Relaxed);
            })
        };
        let mut out = Vec::new();
        download_progress(sink, || {
            crate::sync::delta::apply_to(&mut basis, &patch[..], download_output(&mut out), 7)
                .unwrap();
        });
        assert_eq!(out, b"abcdXYZ");
        assert_eq!(seen.load(Ordering::Relaxed), 7);
    }
    #[test]
    fn two_streams_share_limit_and_unlimited_takes_effect_in_flight() {
        let channel = Channel::default();
        channel.set_limit(100 * 1024);
        let start = Instant::now();
        std::thread::scope(|s| {
            for _ in 0..2 {
                s.spawn(|| {
                    let mut stream = Meter {
                        input: io::repeat(1).take(32 * 1024),
                        channel: &channel,
                    };
                    io::copy(&mut stream, &mut io::sink()).unwrap();
                });
            }
        });
        assert!(start.elapsed() >= Duration::from_millis(480));
        channel.set_limit(1);
        std::thread::scope(|s| {
            let stream = s.spawn(|| {
                let mut stream = Meter {
                    input: io::repeat(1).take(65536),
                    channel: &channel,
                };
                io::copy(&mut stream, &mut io::sink()).unwrap()
            });
            std::thread::sleep(Duration::from_millis(100));
            channel.set_limit(0);
            assert_eq!(stream.join().unwrap(), 65536);
        });
        assert_eq!(channel.state.lock().unwrap().total, 131072);
    }

    #[test]
    fn pause_interrupts_even_a_one_byte_per_second_budget() {
        let channel = Channel::default();
        channel.set_limit(1);
        let cancel = Arc::new(Cancellation::default());
        std::thread::scope(|s| {
            let flag = cancel.clone();
            let thread = s.spawn(|| {
                bind(flag);
                let mut stream = Meter {
                    input: io::repeat(0).take(100),
                    channel: &channel,
                };
                io::copy(&mut stream, &mut io::sink()).unwrap_err()
            });
            std::thread::sleep(Duration::from_millis(50));
            cancel.pause();
            assert_eq!(thread.join().unwrap().kind(), io::ErrorKind::Other);
        });
    }
}

#[cfg(test)]
pub fn received_bytes() -> i64 {
    RX.load(Ordering::Relaxed)
}

#[cfg(test)]
mod loopback_benchmark;
    #[test]
    fn upload_progress_binding_counts_payload_and_restores_after_nested_work() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let seen = events.clone();
        upload_metrics(Arc::new(move |event| seen.lock().unwrap().push(event)), || {
            upload_start(100);
            upload_sent(25);
            upload_metrics(Arc::new(|_| {}), || upload_sent(99));
            upload_sent(75);
            upload_phase("verifying");
        });
        upload_sent(999);
        assert_eq!(*events.lock().unwrap(), [UploadEvent::Start(100), UploadEvent::Sent(25), UploadEvent::Sent(75), UploadEvent::Phase("verifying")]);
    }
