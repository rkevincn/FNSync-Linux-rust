//! Ephemeral transfer snapshots, separate from the published cache manifest.
#[derive(Clone, Debug, serde::Serialize)]
pub struct TransferSnapshot {
    pub path: String,
    pub direction: &'static str,
    pub phase: &'static str,
    pub received: u64,
    pub total: u64,
    pub progress: Option<u8>,
    pub speed_bps: Option<u64>,
    pub eta_seconds: Option<u64>,
    pub completed_files: u64,
    pub total_files: u64,
    pub failed_files: u64,
    pub skipped_files: u64,
    pub error: Option<String>,
}

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub(crate) type SharedTracker = Arc<Mutex<Tracker>>;

pub(crate) struct Operation(SharedTracker);
pub(crate) fn operation(tracker: &SharedTracker) -> Operation {
    tracker.lock().unwrap().operations += 1;
    Operation(tracker.clone())
}
impl Drop for Operation {
    fn drop(&mut self) { self.0.lock().unwrap().operations -= 1; }
}

/// Enclose validation and durable publication, not just the HTTP body.
pub(crate) fn upload<T>(
    tracker: SharedTracker,
    path: &str,
    work: impl FnOnce() -> Result<T, String>,
) -> Result<T, String> {
    tracker.lock().unwrap().begin_upload(path, Instant::now());
    let progress = tracker.clone();
    let key = path.to_owned();
    let result = crate::traffic::upload_metrics(
        Arc::new(move |event| {
            let mut tracker = progress.lock().unwrap();
            let now = Instant::now();
            match event {
                crate::traffic::UploadEvent::Start(total) => tracker.start_upload(&key, total, now),
                crate::traffic::UploadEvent::Sent(bytes) => tracker.upload_sent(&key, bytes, now),
                crate::traffic::UploadEvent::Phase(phase) => tracker.phase(&key, phase, now),
            }
        }),
        work,
    );
    tracker
        .lock()
        .unwrap()
        .finish_file(path, result.as_ref().err().cloned(), Instant::now());
    result
}

pub(crate) fn download<T>(
    tracker: SharedTracker,
    path: &str,
    total: u64,
    work: impl FnOnce() -> Result<T, String>,
) -> Result<T, String> {
    tracker
        .lock()
        .unwrap()
        .begin_file(path, total, Instant::now());
    let key = path.to_owned();
    let output = tracker.clone();
    let network = tracker.clone();
    let phases = tracker.clone();
    let (out_key, net_key) = (key.clone(), key.clone());
    let result = crate::traffic::download_metrics(
        Arc::new(move |bytes| {
            network
                .lock()
                .unwrap()
                .network(&net_key, bytes, Instant::now())
        }),
        Arc::new(move |phase| phases.lock().unwrap().phase(&key, phase, Instant::now())),
        || {
            crate::traffic::download_progress(
                Arc::new(move |bytes| {
                    let mut tracker = output.lock().unwrap();
                    let received = tracker
                        .files
                        .get(&out_key)
                        .map_or(0, |f| f.received)
                        .saturating_add(bytes);
                    tracker.advance_file(&out_key, received, Instant::now());
                }),
                work,
            )
        },
    );
    tracker
        .lock()
        .unwrap()
        .finish_file(path, result.as_ref().err().cloned(), Instant::now());
    result
}

const HISTORY_HOLD: Duration = Duration::from_secs(30);
const HISTORY_LIMIT: usize = 32;

fn covers(parent: &str, path: &str) -> bool {
    parent.is_empty()
        || path == parent
        || path
            .strip_prefix(parent)
            .is_some_and(|s| s.starts_with('/'))
}
fn percentage(received: u64, total: u64) -> Option<u8> {
    (total > 0).then(|| ((u128::from(received) * 100 / u128::from(total)).min(100)) as u8)
}
fn snapshot(path: &str, total: u64, total_files: u64) -> TransferSnapshot {
    TransferSnapshot {
        path: path.into(),
        direction: "download",
        phase: "preparing",
        received: 0,
        total,
        progress: percentage(0, total),
        speed_bps: None,
        eta_seconds: None,
        completed_files: 0,
        total_files,
        failed_files: 0,
        skipped_files: 0,
        error: None,
    }
}
fn phase_order(phase: &str) -> u8 {
    match phase {
        "downloading" | "uploading" => 1,
        "verifying" => 2,
        "saving" => 3,
        _ => 0,
    }
}

const SAMPLE_WINDOW: Duration = Duration::from_secs(5);
const SAMPLE_STEP: Duration = Duration::from_millis(100);
const STALL_HOLD: Duration = Duration::from_secs(1);
const SAMPLE_LIMIT: usize = 64;
#[derive(Clone, Copy)]
struct Sample {
    at: Instant,
    received: u64,
    network: u64,
}
struct Sampler {
    points: VecDeque<Sample>,
    network: u64,
    received: u64,
    last_sample: Instant,
    last_output: Option<Instant>,
    last_network: Option<Instant>,
}
impl Sampler {
    fn new(at: Instant, received: u64) -> Self {
        Self {
            points: VecDeque::from([Sample {
                at,
                received,
                network: 0,
            }]),
            network: 0,
            received,
            last_sample: at,
            last_output: None,
            last_network: None,
        }
    }
    fn observe(&mut self, received: u64, network: u64, now: Instant) {
        if received > self.received {
            self.last_output = Some(now);
        }
        if network > 0 {
            self.last_network = Some(now);
        }
        self.received = received;
        self.network = self.network.saturating_add(network);
        let sample = Sample {
            at: now,
            received,
            network: self.network,
        };
        if self.points.len() > 1 && now.saturating_duration_since(self.last_sample) < SAMPLE_STEP {
            *self.points.back_mut().unwrap() = sample;
        } else {
            self.points.push_back(sample);
            self.last_sample = now;
        }
        while self.points.len() > 2
            && now.saturating_duration_since(self.points[1].at) >= SAMPLE_WINDOW
        {
            self.points.pop_front();
        }
        while self.points.len() > SAMPLE_LIMIT {
            self.points.pop_front();
        }
    }
    fn apply(&self, record: &mut TransferSnapshot, now: Instant) {
        if !matches!(record.phase, "downloading" | "uploading") {
            return;
        }
        let first = self.points.front().unwrap();
        let seconds = now.saturating_duration_since(first.at).as_secs_f64();
        if seconds <= 0.0 {
            return;
        }
        if self
            .last_network
            .is_some_and(|at| now.saturating_duration_since(at) < STALL_HOLD)
        {
            record.speed_bps =
                Some((self.network.saturating_sub(first.network) as f64 / seconds) as u64);
        }
        let output = self.received.saturating_sub(first.received);
        if seconds >= 2.0
            && output > 0
            && record.total > record.received
            && self
                .last_output
                .is_some_and(|at| now.saturating_duration_since(at) < STALL_HOLD)
        {
            let seconds_left =
                record.total.saturating_sub(record.received) as f64 * seconds / output as f64;
            record.eta_seconds = Some(seconds_left.ceil() as u64);
        }
    }
}

struct Batch {
    id: u64,
    record: TransferSnapshot,
    members: BTreeSet<String>,
    accounted: BTreeMap<String, u64>,
    outcomes: BTreeSet<String>,
    current: Option<String>,
    sampler: Sampler,
}
struct History {
    at: Instant,
    record: TransferSnapshot,
}
#[derive(Default)]
pub(crate) struct Tracker {
    operations: usize,
    revision: u64,
    files: BTreeMap<String, TransferSnapshot>,
    samplers: BTreeMap<String, Sampler>,
    batches: BTreeMap<String, Batch>,
    history: VecDeque<History>,
}
impl Tracker {
    pub(crate) fn busy(&self) -> bool { self.operations > 0 || !self.files.is_empty() || !self.batches.is_empty() }
    pub(crate) fn is_active(&self, path: &str) -> bool {
        self.files.contains_key(path)
    }
    pub(crate) fn revision(&self) -> u64 {
        self.revision
    }
    fn changed(&mut self) {
        self.revision = self.revision.wrapping_add(1);
    }
    fn begin_upload(&mut self, path: &str, now: Instant) {
        self.begin_file(path, 0, now);
        self.files.get_mut(path).unwrap().direction = "upload";
    }
    fn start_upload(&mut self, path: &str, total: u64, now: Instant) {
        self.changed();
        if let Some(record) = self.files.get_mut(path) {
            record.total = total;
            record.received = 0;
            record.progress = percentage(0, total);
            record.phase = "uploading";
            self.samplers.insert(path.into(), Sampler::new(now, 0));
        }
    }
    fn upload_sent(&mut self, path: &str, bytes: u64, now: Instant) {
        let Some(record) = self.files.get(path) else {
            return;
        };
        let received = record.received.saturating_add(bytes);
        self.advance_file(path, received, now);
        self.network(path, bytes, now);
    }
    fn forget(&mut self, path: &str) {
        self.history.retain(|h| h.record.path != path);
    }
    fn remember(&mut self, record: TransferSnapshot, now: Instant) {
        self.forget(&record.path);
        self.history.push_back(History { at: now, record });
        self.prune(now);
    }
    fn prune(&mut self, now: Instant) {
        self.history
            .retain(|h| now.saturating_duration_since(h.at) < HISTORY_HOLD);
        while self.history.len() > HISTORY_LIMIT {
            self.history.pop_front();
        }
    }
    pub(crate) fn begin_file(&mut self, path: &str, total: u64, now: Instant) {
        self.changed();
        self.forget(path);
        self.files.insert(path.into(), snapshot(path, total, 1));
        self.samplers.insert(path.into(), Sampler::new(now, 0));
    }
    pub(crate) fn network(&mut self, path: &str, bytes: u64, now: Instant) {
        let Some(file) = self.files.get(path) else {
            return;
        };
        if let Some(sampler) = self.samplers.get_mut(path) {
            sampler.observe(file.received, bytes, now);
        }
        if file.direction == "upload" {
            return;
        }
        for b in self
            .batches
            .values_mut()
            .filter(|b| b.members.contains(path))
        {
            b.sampler.observe(b.record.received, bytes, now);
        }
    }
    pub(crate) fn advance_file(&mut self, path: &str, received: u64, now: Instant) {
        self.changed();
        let Some(record) = self.files.get_mut(path) else {
            return;
        };
        record.received = record.received.max(received.min(record.total));
        record.progress = percentage(record.received, record.total);
        if record.phase == "preparing" {
            record.phase = "downloading";
        }
        let received = record.received;
        let uploading = record.direction == "upload";
        if let Some(sampler) = self.samplers.get_mut(path) {
            sampler.observe(received, 0, now);
        }
        if uploading {
            return;
        }
        for batch in self
            .batches
            .values_mut()
            .filter(|b| b.members.contains(path))
        {
            let previous = batch.accounted.insert(path.into(), received).unwrap_or(0);
            batch.record.received = batch
                .record
                .received
                .saturating_add(received.saturating_sub(previous))
                .min(batch.record.total);
            batch.record.progress = percentage(batch.record.received, batch.record.total);
            batch.sampler.observe(batch.record.received, 0, now);
        }
    }
    pub(crate) fn phase(&mut self, path: &str, phase: &'static str, now: Instant) {
        self.changed();
        if let Some(record) = self.files.get_mut(path) {
            if record.phase == "preparing" && phase == "downloading" {
                self.samplers
                    .insert(path.into(), Sampler::new(now, record.received));
                for b in self
                    .batches
                    .values_mut()
                    .filter(|b| b.members.contains(path))
                {
                    if b.record.phase == "preparing" {
                        b.sampler = Sampler::new(now, b.record.received);
                        b.record.phase = "downloading";
                    }
                }
            }
            if phase_order(phase) >= phase_order(record.phase) {
                record.phase = phase;
            }
        }
    }
    pub(crate) fn finish_file(&mut self, path: &str, error: Option<String>, now: Instant) {
        self.changed();
        if error.is_none() {
            self.advance_file(path, u64::MAX, now);
        }
        let Some(mut record) = self.files.remove(path) else {
            return;
        };
        self.samplers.remove(path);
        record.phase = if error.is_some() {
            "failed"
        } else {
            "completed"
        };
        record.completed_files = u64::from(error.is_none());
        record.failed_files = u64::from(error.is_some());
        record.error = error;
        if record.phase == "completed" {
            record.progress = Some(100);
        }
        record.speed_bps = None;
        record.eta_seconds = None;
        self.remember(record, now);
    }
    pub(crate) fn begin_batch(
        &mut self,
        folder: &str,
        id: u64,
        total: u64,
        items: &[(String, u64)],
        now: Instant,
    ) {
        self.forget(folder);
        let members: BTreeSet<String> = items.iter().map(|(path, _)| path.clone()).collect();
        self.history.retain(|h| !members.contains(&h.record.path));
        self.batches.insert(
            folder.into(),
            Batch {
                id,
                record: snapshot(folder, total, members.len() as u64),
                members,
                accounted: BTreeMap::new(),
                outcomes: BTreeSet::new(),
                current: None,
                sampler: Sampler::new(now, 0),
            },
        );
    }
    pub(crate) fn batch_current(&mut self, folder: &str, id: u64, path: Option<&str>) {
        if let Some(b) = self.batches.get_mut(folder).filter(|b| b.id == id) {
            b.current = path.map(str::to_owned);
            if let Some(path) = path {
                b.members.insert(path.into());
            }
        }
    }
    pub(crate) fn advance_batch(&mut self, folder: &str, id: u64, done: u64) {
        if let Some(b) = self.batches.get_mut(folder).filter(|b| b.id == id) {
            b.record.received = b.record.received.max(done.min(b.record.total));
            b.record.progress = percentage(b.record.received, b.record.total);
        }
    }
    pub(crate) fn batch_result(
        &mut self,
        folder: &str,
        id: u64,
        path: &str,
        bytes: u64,
        outcome: &str,
        error: Option<String>,
        now: Instant,
    ) -> bool {
        let Some(b) = self.batches.get_mut(folder).filter(|b| b.id == id) else {
            return false;
        };
        if !b.members.contains(path) || !b.outcomes.insert(path.into()) {
            return false;
        }
        match outcome {
            "ok" => {
                b.record.completed_files += 1;
                let previous = b.accounted.insert(path.into(), bytes).unwrap_or(0);
                b.record.received = b
                    .record
                    .received
                    .saturating_add(bytes.saturating_sub(previous))
                    .min(b.record.total);
            }
            "skipped" => b.record.skipped_files += 1,
            _ => {
                b.record.failed_files += 1;
                if b.record.error.is_none() {
                    b.record.error = error;
                }
            }
        }
        b.record.progress = percentage(b.record.received, b.record.total);
        b.sampler.observe(b.record.received, 0, now);
        true
    }
    pub(crate) fn finish_batch(&mut self, folder: &str, id: u64, now: Instant) {
        if !self.batches.get(folder).is_some_and(|b| b.id == id) {
            return;
        }
        let mut b = self.batches.remove(folder).unwrap();
        let remaining = b.record.total_files.saturating_sub(
            b.record.completed_files + b.record.failed_files + b.record.skipped_files,
        );
        if remaining > 0 {
            b.record.failed_files += remaining;
            if b.record.error.is_none() {
                b.record.error = Some("按需下载请求未完成".into());
            }
        }
        b.record.phase = if b.record.failed_files > 0 {
            "failed"
        } else {
            "completed"
        };
        if b.record.phase == "completed" && b.record.total == 0 {
            b.record.progress = Some(100);
        }
        self.history.retain(|h| !b.members.contains(&h.record.path));
        self.remember(b.record, now);
    }
    fn batch_snapshot(&self, b: &Batch, now: Instant) -> TransferSnapshot {
        let mut record = b.record.clone();
        // The cursor sequences the worker, but any member can also be opened
        // independently. Body, validation and publication work take precedence
        // over members still preparing, regardless of which item is current.
        let phases: BTreeSet<_> = b
            .members
            .iter()
            .filter_map(|path| self.files.get(path))
            .filter(|file| file.direction == "download")
            .map(|file| file.phase)
            .collect();
        record.phase = ["downloading", "verifying", "saving", "preparing"]
            .into_iter()
            .find(|phase| phases.contains(phase))
            .unwrap_or("preparing");
        b.sampler.apply(&mut record, now);
        record
    }
    fn file_snapshot(&self, path: &str, file: &TransferSnapshot, now: Instant) -> TransferSnapshot {
        let mut record = file.clone();
        if let Some(sampler) = self.samplers.get(path) {
            sampler.apply(&mut record, now);
        }
        record
    }
    pub(crate) fn snapshots(&mut self, now: Instant) -> Vec<TransferSnapshot> {
        self.prune(now);
        let mut out: Vec<_> = self
            .batches
            .values()
            .map(|b| self.batch_snapshot(b, now))
            .collect();
        out.extend(
            self.files
                .iter()
                .filter(|(p, file)| {
                    file.direction == "upload"
                        || !self.batches.values().any(|b| b.members.contains(*p))
                })
                .map(|(p, f)| self.file_snapshot(p, f, now)),
        );
        out.extend(
            self.history
                .iter()
                .rev()
                .filter(|h| {
                    h.record.direction == "upload"
                        || !self
                            .batches
                            .values()
                            .any(|b| b.members.contains(&h.record.path))
                })
                .map(|h| h.record.clone()),
        );
        out
    }
    pub(crate) fn active_for(&self, path: &str, now: Instant) -> Option<TransferSnapshot> {
        if let Some(file) = self.files.get(path) {
            return Some(self.file_snapshot(path, file, now));
        }
        let mut records: Vec<_> = self
            .batches
            .iter()
            .filter(|(p, _)| covers(path, p))
            .map(|(_, b)| self.batch_snapshot(b, now))
            .collect();
        records.extend(
            self.files
                .iter()
                .filter(|(p, file)| {
                    covers(path, p)
                        && (file.direction == "upload"
                            || !self
                                .batches
                                .values()
                                .any(|b| covers(path, &b.record.path) && b.members.contains(*p)))
                })
                .map(|(p, f)| self.file_snapshot(p, f, now)),
        );
        if records.is_empty() {
            return None;
        }
        if records.len() == 1 {
            let mut record = records.pop().unwrap();
            record.path = path.into();
            return Some(record);
        }
        let mut combined = snapshot(path, 0, 0);
        let mut phases = BTreeSet::new();
        let mut directions = BTreeSet::new();
        let mut speed = None::<u64>;
        for record in records {
            combined.received = combined.received.saturating_add(record.received);
            combined.total = combined.total.saturating_add(record.total);
            combined.total_files += record.total_files;
            combined.completed_files += record.completed_files;
            combined.failed_files += record.failed_files;
            combined.skipped_files += record.skipped_files;
            if combined.error.is_none() {
                combined.error = record.error;
            }
            if let Some(rate) = record.speed_bps {
                speed = Some(speed.unwrap_or(0).saturating_add(rate));
            }
            phases.insert(record.phase);
            directions.insert(record.direction);
        }
        combined.direction = if directions.len() == 1 {
            *directions.first().unwrap()
        } else {
            "mixed"
        };
        combined.phase = [
            "uploading",
            "downloading",
            "preparing",
            "verifying",
            "saving",
        ]
        .into_iter()
        .find(|phase| phases.contains(phase))
        .unwrap_or("preparing");
        if matches!(combined.phase, "downloading" | "uploading") {
            combined.speed_bps = speed;
        }
        // Multiple independent transfers have no shared output-rate sample.
        // Do not synthesize an ETA from their network speeds.
        combined.progress = percentage(combined.received, combined.total);
        Some(combined)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_uses_body_size_and_waits_for_validation_before_success() {
        let tracker = SharedTracker::default();
        upload(tracker.clone(), "large.bin", || {
            let preparing = tracker.lock().unwrap().snapshots(Instant::now()).remove(0);
            assert_eq!(preparing.direction, "upload");
            assert_eq!(preparing.phase, "preparing");
            assert_eq!(preparing.progress, None);
            crate::traffic::upload_start(40);
            crate::traffic::upload_sent(10);
            let partial = tracker.lock().unwrap().snapshots(Instant::now()).remove(0);
            assert_eq!(
                (partial.received, partial.total, partial.progress),
                (10, 40, Some(25))
            );
            crate::traffic::upload_sent(30);
            crate::traffic::upload_phase("verifying");
            let verifying = tracker.lock().unwrap().snapshots(Instant::now()).remove(0);
            assert_eq!(verifying.phase, "verifying");
            assert_eq!(verifying.completed_files, 0);
            assert_eq!(verifying.speed_bps, None);
            Ok(())
        })
        .unwrap();
        let done = tracker.lock().unwrap().snapshots(Instant::now()).remove(0);
        assert_eq!(
            (done.phase, done.progress, done.completed_files),
            ("completed", Some(100), 1)
        );
    }

    #[test]
    fn rejected_upload_retry_resets_bytes_and_failure_retains_reason() {
        let tracker = SharedTracker::default();
        let result = upload::<()>(tracker.clone(), "a", || {
            crate::traffic::upload_start(100);
            crate::traffic::upload_sent(100);
            crate::traffic::upload_start(100);
            crate::traffic::upload_sent(25);
            Err("NAS 认证被拒绝：HTTP 401".into())
        });
        assert!(result.is_err());
        let failed = tracker.lock().unwrap().snapshots(Instant::now()).remove(0);
        assert_eq!(
            (failed.phase, failed.received, failed.total),
            ("failed", 25, 100)
        );
        assert!(failed.error.unwrap().contains("401"));
    }

    #[test]
    fn queued_batch_tracks_independently_opened_member_phases_and_metrics() {
        let start = Instant::now();
        let mut tracker = Tracker::default();
        tracker.begin_batch("folder", 1, 100, &[("folder/a".into(), 100)], start);
        // The accepted FileJob has not run, so there is no worker cursor.
        tracker.begin_file("folder/a", 100, start);
        tracker.phase("folder/a", "downloading", start);
        tracker.network("folder/a", 10, start + Duration::from_secs(1));
        tracker.advance_file("folder/a", 25, start + Duration::from_secs(1));
        tracker.network("folder/a", 10, start + Duration::from_secs(2));
        tracker.advance_file("folder/a", 50, start + Duration::from_secs(2));
        let snapshots = tracker.snapshots(start + Duration::from_secs(2));
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].path, "folder");
        assert_eq!(snapshots[0].phase, "downloading");
        assert_eq!(snapshots[0].received, 50);
        assert_eq!(snapshots[0].total, 100);
        assert_eq!(snapshots[0].progress, Some(50));
        assert_eq!(snapshots[0].speed_bps, Some(10));
        assert_eq!(snapshots[0].eta_seconds, Some(2));
        tracker.advance_file("folder/a", 100, start + Duration::from_secs(2));
        for phase in ["verifying", "saving"] {
            tracker.phase("folder/a", phase, start + Duration::from_secs(2));
            let snapshots = tracker.snapshots(start + Duration::from_secs(2));
            assert_eq!(snapshots.len(), 1);
            assert_eq!(snapshots[0].phase, phase);
            assert_eq!(snapshots[0].progress, Some(100));
            assert_eq!(snapshots[0].speed_bps, None);
            assert_eq!(snapshots[0].eta_seconds, None);
        }
    }

    #[test]
    fn noncurrent_batch_member_work_takes_precedence_over_preparing_cursor() {
        let start = Instant::now();
        let mut tracker = Tracker::default();
        tracker.begin_batch(
            "folder",
            1,
            200,
            &[
                ("folder/waiting".into(), 100),
                ("folder/active".into(), 100),
            ],
            start,
        );
        tracker.batch_current("folder", 1, Some("folder/waiting"));
        tracker.begin_file("folder/waiting", 100, start);
        tracker.begin_file("folder/active", 100, start);
        tracker.phase("folder/active", "downloading", start);
        tracker.network("folder/active", 10, start + Duration::from_secs(1));
        tracker.advance_file("folder/active", 25, start + Duration::from_secs(1));
        tracker.network("folder/active", 10, start + Duration::from_secs(2));
        tracker.advance_file("folder/active", 50, start + Duration::from_secs(2));
        let snapshots = tracker.snapshots(start + Duration::from_secs(2));
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].phase, "downloading");
        assert_eq!(snapshots[0].received, 50);
        assert_eq!(snapshots[0].total, 200);
        assert_eq!(snapshots[0].progress, Some(25));
        assert_eq!(snapshots[0].speed_bps, Some(10));
        assert_eq!(snapshots[0].eta_seconds, Some(6));
        tracker.advance_file("folder/active", 100, start + Duration::from_secs(2));
        for phase in ["verifying", "saving"] {
            tracker.phase("folder/active", phase, start + Duration::from_secs(2));
            let snapshots = tracker.snapshots(start + Duration::from_secs(2));
            assert_eq!(snapshots[0].phase, phase);
            assert_eq!(snapshots[0].speed_bps, None);
            assert_eq!(snapshots[0].eta_seconds, None);
        }
        // A newly downloading cursor takes priority over the saving sibling.
        tracker.phase(
            "folder/waiting",
            "downloading",
            start + Duration::from_secs(2),
        );
        assert_eq!(
            tracker.snapshots(start + Duration::from_secs(2))[0].phase,
            "downloading"
        );
        tracker.phase(
            "folder/waiting",
            "verifying",
            start + Duration::from_secs(2),
        );
        assert_eq!(
            tracker.snapshots(start + Duration::from_secs(2))[0].phase,
            "verifying"
        );
    }

    #[test]
    fn progress_eta_waits_two_seconds_uses_output_rate_and_hides_stalled_metrics() {
        let start = Instant::now();
        let mut tracker = Tracker::default();
        tracker.begin_file("delta.bin", 1000, start);
        tracker.phase("delta.bin", "downloading", start);
        tracker.network("delta.bin", 100, start + Duration::from_secs(1));
        tracker.advance_file("delta.bin", 400, start + Duration::from_secs(1));
        assert_eq!(
            tracker.snapshots(start + Duration::from_secs(1))[0].eta_seconds,
            None
        );
        tracker.network("delta.bin", 100, start + Duration::from_secs(2));
        tracker.advance_file("delta.bin", 800, start + Duration::from_secs(2));
        let snapshots = tracker.snapshots(start + Duration::from_secs(2));
        assert_eq!(snapshots[0].speed_bps, Some(100));
        assert_eq!(snapshots[0].eta_seconds, Some(1));
        assert_eq!(snapshots[0].progress, Some(80));
        let root = tracker
            .active_for("", start + Duration::from_secs(2))
            .unwrap();
        assert_eq!(root.speed_bps, Some(100));
        assert_eq!(root.eta_seconds, Some(1));
        let snapshots = tracker.snapshots(start + Duration::from_secs(4));
        assert_eq!(snapshots[0].speed_bps, None);
        assert_eq!(snapshots[0].eta_seconds, None);
        tracker.phase("delta.bin", "verifying", start + Duration::from_secs(4));
        // Late or repeated callbacks cannot move validation back to downloading.
        tracker.phase("delta.bin", "downloading", start + Duration::from_secs(4));
        assert_eq!(
            tracker.snapshots(start + Duration::from_secs(4))[0].phase,
            "verifying"
        );
    }

    #[test]
    fn progress_busy_stream_estimates_recent_rate_with_bounded_samples() {
        let start = Instant::now();
        let mut tracker = Tracker::default();
        tracker.begin_file("busy", 100_000, start);
        tracker.phase("busy", "downloading", start);
        // First five seconds are slow, then five seconds of 1 byte/ms.
        for ms in 1..=10_000 {
            let received = if ms <= 5000 { ms / 10 } else { 500 + ms - 5000 };
            let bytes = if ms > 5000 || ms % 10 == 0 { 1 } else { 0 };
            let now = start + Duration::from_millis(ms);
            tracker.network("busy", bytes, now);
            tracker.advance_file("busy", received, now);
        }
        let snapshots = tracker.snapshots(start + Duration::from_secs(10));
        assert_eq!(snapshots[0].speed_bps, Some(1000));
        assert_eq!(snapshots[0].eta_seconds, Some(95));
        assert!(tracker.samplers["busy"].points.len() <= 64);
    }

    #[test]
    fn progress_zero_byte_file_and_interrupted_batch_are_never_estimated() {
        let start = Instant::now();
        let mut tracker = Tracker::default();
        tracker.begin_file("empty", 0, start);
        tracker.phase("empty", "downloading", start);
        let snapshots = tracker.snapshots(start + Duration::from_secs(3));
        assert_eq!(snapshots[0].progress, None);
        assert_eq!(snapshots[0].eta_seconds, None);
        tracker.finish_file("empty", None, start);
        assert_eq!(tracker.snapshots(start)[0].progress, Some(100));
        tracker.begin_batch(
            "folder",
            7,
            30,
            &[("folder/a".into(), 10), ("folder/b".into(), 20)],
            start,
        );
        tracker.batch_result("folder", 7, "folder/a", 10, "ok", None, start);
        tracker.finish_batch("folder", 7, start);
        let snapshots = tracker.snapshots(start);
        let batch = snapshots.iter().find(|s| s.path == "folder").unwrap();
        assert_eq!(batch.phase, "failed");
        assert_eq!(batch.completed_files, 1);
        assert_eq!(batch.failed_files, 1);
        assert!(batch.error.is_some());
    }

    #[test]
    fn progress_terminal_history_is_bounded_and_expires_without_affecting_status() {
        let start = Instant::now();
        let mut tracker = Tracker::default();
        for i in 0..40 {
            let path = format!("{i}.bin");
            tracker.begin_file(&path, 100, start);
            tracker.finish_file(&path, None, start);
        }
        let snapshots = tracker.snapshots(start + Duration::from_secs(29));
        assert_eq!(snapshots.len(), 32);
        assert_eq!(snapshots[0].path, "39.bin");
        assert_eq!(snapshots[31].path, "8.bin");
        assert!(tracker.active_for("", start).is_none());
        assert!(tracker
            .snapshots(start + Duration::from_secs(30))
            .is_empty());
    }
}
