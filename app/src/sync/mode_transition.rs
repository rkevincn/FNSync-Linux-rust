//! Durable record of a mode switch between ordinary sync and on-demand
//! demand mount, plus the pure recovery decision for it (B02).
//!
//! The module only decides and persists state. Production paths are wired in
//! later cards (B03-B06); nothing here touches other engine files.
// The record type and decision are constructed here and in tests only until
// B03-B06 connect them to the engines. This module-scoped allowance goes away
// once that wiring lands.
#![allow(dead_code)]
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// File format of `state/mode-transition.json`.
pub(crate) const SCHEMA: u32 = 1;
pub(crate) const TRANSITION_FILE: &str = "mode-transition.json";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Phase {
    #[default]
    Ordinary,
    Entering,
    Demand,
    Exported,
    PreparingOrdinary,
}

/// What the transition recorded about the ordinary ledger before it was
/// moved aside: not yet verified, verified absent, or archived with its digest.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum PreviousLedger {
    #[default]
    Unchecked,
    Absent,
    Saved { digest: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Transition {
    #[serde(default = "default_schema")]
    pub(crate) schema: u32,
    pub(crate) task_id: u32,
    pub(crate) identity: String,
    pub(crate) root: PathBuf,
    pub(crate) id: String,
    pub(crate) phase: Phase,
    #[serde(default)]
    pub(crate) exported_root: Option<(u64, u64)>,
    #[serde(default)]
    pub(crate) manifest_digest: Option<String>,
    #[serde(default)]
    pub(crate) previous_ledger: PreviousLedger,
}
fn default_schema() -> u32 { SCHEMA }

impl Transition {
    /// Path of the transition record under the task state directory.
    pub(crate) fn path(state: &Path) -> PathBuf { state.join(TRANSITION_FILE) }

    /// Write the record with temp file, file fsync, atomic replace and parent
    /// directory fsync so a crash leaves either the old or the new record.
    pub fn save(&self, state: &Path) -> Result<(), String> {
        let bytes = serde_json::to_vec_pretty(self).map_err(|e| e.to_string())?;
        super::runner::atomic_write(&Self::path(state), &bytes)
    }

    /// Read the record. A missing file is `Ok(None)`; a damaged or foreign
    /// file is an error and must never be treated as absent.
    pub(crate) fn load(state: &Path) -> Result<Option<Transition>, String> {
        let path = Self::path(state);
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(format!("模式交接记录读取失败：{e}")),
        };
        let record: Transition = serde_json::from_slice(&bytes)
            .map_err(|e| format!("模式交接记录损坏，保留原状态：{e}"))?;
        if record.schema != SCHEMA {
            return Err(format!("模式交接记录版本不支持：{}", record.schema));
        }
        Ok(Some(record))
    }
}

/// What the ordinary ledger looks like relative to the transition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LedgerState {
    Missing,
    Previous,
    Current,
    Other,
}

/// Facts gathered by the caller. `decide` performs no I/O.
#[derive(Clone, Debug)]
pub(crate) struct Evidence {
    /// Persisted transition phase; `None` means no transition record exists.
    pub(crate) phase: Option<Phase>,
    /// Task, identity and root bindings match, and the root is trusted.
    pub(crate) binding_ok: bool,
    /// Export proof result: `Some(true)` verified, `Some(false)` mismatch,
    /// `None` not checked or not applicable.
    pub(crate) exported_ok: Option<bool>,
    pub(crate) ledger: LedgerState,
    /// Whether an on-demand manifest exists (old demand history).
    pub(crate) manifest: bool,
    /// Unresolved cross-mode transactions (renames, deletes, local deletes...).
    pub(crate) pending: bool,
    /// What was recorded about the previous ordinary ledger.
    pub(crate) previous_ledger: PreviousLedger,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Resume {
    UseExisting,
    PrepareOnce,
    FinishMarker,
    RecoverDemand,
    Stop,
}

/// Decide how to resume. Checks run top-to-bottom in the design's priority
/// order; any unknown combination stops. Pure: same evidence, same result.
pub(crate) fn decide(evidence: &Evidence) -> Resume {
    // Top priority: binding failures, digest mismatches, cross-mode pending
    // work, untrusted roots or generation conflicts always stop.
    if !evidence.binding_ok || evidence.pending || evidence.exported_ok == Some(false) {
        return Resume::Stop;
    }
    match evidence.phase {
        None => {
            // No record: without demand history the existing ledger is used.
            // With an old manifest but no record the export order cannot be
            // proven, so stop rather than reset either side.
            if evidence.manifest { Resume::Stop } else { Resume::UseExisting }
        }
        Some(Phase::Ordinary) => {
            if evidence.ledger == LedgerState::Current { Resume::UseExisting } else { Resume::Stop }
        }
        Some(Phase::Entering) | Some(Phase::Demand) => Resume::RecoverDemand,
        Some(Phase::Exported) => {
            if evidence.exported_ok == Some(true) { Resume::PrepareOnce } else { Resume::Stop }
        }
        Some(Phase::PreparingOrdinary) => match evidence.ledger {
            // A ledger already written for this generation only needs the
            // Ordinary marker finished.
            LedgerState::Current => Resume::FinishMarker,
            // Original ledger is intact: redo from the same evidence.
            LedgerState::Previous => Resume::PrepareOnce,
            // Originally absent and still absent: likewise redo.
            LedgerState::Missing if evidence.previous_ledger == PreviousLedger::Absent => Resume::PrepareOnce,
            _ => Resume::Stop,
        },
    }
}


// ---------------------------------------------------------------------------
// Task-level lock lease and read-only handover qualification (B03)
// ---------------------------------------------------------------------------
use std::fs::{File, OpenOptions};
use std::os::fd::AsRawFd;

/// Fixed order for handover locks: mode -> runner -> cache. Acquiring opens
/// each lock file and takes a non-blocking exclusive flock; any failure drops
/// what was already taken so callers never leave a partial lock set behind.
pub(crate) struct TaskLease {
    mode: File,
    runner: Option<File>,
    cache: Option<File>,
}

fn open_lock(path: &Path) -> Result<File, String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    OpenOptions::new().create(true).truncate(false).read(true).write(true)
        .open(path).map_err(|e| format!("无法打开任务锁 {}：{e}", path.display()))
}

fn try_lock(file: &File, what: &str) -> Result<(), String> {
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(format!("EBUSY: {what} 正在被另一个任务引擎使用"));
    }
    Ok(())
}

impl TaskLease {
    pub(crate) fn mode_path(state: &Path) -> PathBuf { state.join("mode.lock") }
    pub(crate) fn runner_path(state: &Path) -> PathBuf { state.join("runner.lock") }
    pub(crate) fn cache_path(state: &Path) -> PathBuf { state.join("cache").join("lock") }

    /// Acquire the task's fixed handover lock set: `mode.lock` then
    /// `runner.lock` then `cache/lock`, in that order, all non-blocking.
    pub fn acquire(state: &Path) -> Result<Self, String> {
        let mode = open_lock(&Self::mode_path(state))?;
        try_lock(&mode, "任务模式锁")?;
        let runner = open_lock(&Self::runner_path(state))?;
        try_lock(&runner, "普通同步锁")?;
        let cache = open_lock(&Self::cache_path(state))?;
        try_lock(&cache, "按需缓存锁")?;
        Ok(Self { mode, runner: Some(runner), cache: Some(cache) })
    }

    /// Hand the already-held runner lock to the ordinary engine constructor
    /// so it never re-opens a lock it already owns.
    pub(crate) fn take_runner_lock(&mut self) -> Option<File> { self.runner.take() }
    /// Hand the already-held cache lock to the demand mount constructor.
    pub(crate) fn take_cache_lock(&mut self) -> Option<File> { self.cache.take() }
    pub(crate) fn has_runner_lock(&self) -> bool { self.runner.is_some() }
    pub(crate) fn has_cache_lock(&self) -> bool { self.cache.is_some() }
    pub(crate) fn mode_file(&self) -> &File { &self.mode }
}

impl Drop for TaskLease {
    fn drop(&mut self) {
        // Removing the lease drops the files; closing releases the flocks.
        // The lock files stay in place (never unlink a file another process
        // may already have opened as a different inode).
        if let Some(file) = self.cache.take() { unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN); } }
        if let Some(file) = self.runner.take() { unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN); } }
        unsafe { libc::flock(self.mode.as_raw_fd(), libc::LOCK_UN); }
    }
}

/// Open and non-blockingly lock one existing engine lock file. Used when an
/// engine is recreated after its previous instance released the handed-off
/// lock; never called while the current process already holds that lock.
pub(crate) fn acquire_runner_lock(state: &Path) -> Result<File, String> {
    let file = open_lock(&TaskLease::runner_path(state))?;
    try_lock(&file, "普通同步锁")?;
    Ok(file)
}
pub(crate) fn acquire_cache_lock(state: &Path) -> Result<File, String> {
    let file = open_lock(&TaskLease::cache_path(state))?;
    try_lock(&file, "按需缓存锁")?;
    Ok(file)
}

/// Read-only handover gate: acquire the fixed lock set and check the binding,
/// the ordinary ledger and the on-demand manifest without writing anything.
/// Returns the held lease on success; the caller hands its locks to the new
/// engine. Nothing on disk is mutated before every check passed.
pub(crate) fn handover_check(state: &Path, root: &Path, nas_id: &str, uid: i64,
    task_id: u32, nas_root: &str) -> Result<TaskLease, String> {
    let lease = TaskLease::acquire(state)?;
    super::runner::binding_compatible(state, root, nas_id, uid, task_id, nas_root)?;
    if let Some(reason) = super::runner::handover_blockers(state)? {
        return Err(reason);
    }
    if let Some(reason) = super::demand::handover_blockers(&state.join("cache"))? {
        return Err(reason);
    }
    Ok(lease)
}

// ---------------------------------------------------------------------------
// Demand-mount transition context (B04)
// ---------------------------------------------------------------------------

/// State needed by an on-demand mount to record its mode-transition phases.
#[derive(Clone, Debug)]
pub(crate) struct MountContext {
    pub(crate) state: PathBuf,
    pub(crate) task_id: u32,
    pub(crate) identity: String,
    pub(crate) root: PathBuf,
}

impl MountContext {
    /// Start a new demand generation: write `Entering` before the import may
    /// move the local directory. A new generation id is allocated each time.
    pub(crate) fn begin(&self) -> Result<Transition, String> {
        let id = crate::sync::client::uuid()?;
        let record = Transition {
            schema: SCHEMA,
            task_id: self.task_id,
            identity: self.identity.clone(),
            root: self.root.clone(),
            id,
            phase: Phase::Entering,
            exported_root: None,
            manifest_digest: None,
            previous_ledger: PreviousLedger::Unchecked,
        };
        record.save(&self.state)?;
        Ok(record)
    }
    /// After the mount is established, record the `Demand` phase.
    pub(crate) fn mark_demand(&self, record: &mut Transition) -> Result<(), String> {
        record.phase = Phase::Demand;
        record.save(&self.state)
    }
    /// After a normal unmount exported every cached file and the manifest was
    /// saved, record the export proof and the new root identity.
    pub(crate) fn mark_exported(&self, record: &mut Transition, manifest_digest: String,
        root_identity: (u64, u64)) -> Result<(), String> {
        record.phase = Phase::Exported;
        record.manifest_digest = Some(manifest_digest);
        record.exported_root = Some(root_identity);
        record.save(&self.state)
    }
    pub(crate) fn record(&self) -> Result<Option<Transition>, String> {
        Transition::load(&self.state)
    }
}

/// Directory holding the archived ordinary ledger and its referenced basis
/// retention set for one transition generation.
pub(crate) fn backup_dir(state: &Path, id: &str) -> Result<PathBuf, String> {
    if id.is_empty() || !id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
        return Err("模式交接代次编号无效".into());
    }
    Ok(state.join("mode-backups").join(id))
}

/// Archive the previous ordinary ledger under `state/mode-backups/<id>/` before
/// any rewrite. An existing backup is reused only when byte-identical to the
/// current ledger; an exclusive create failure is reported, never overwritten.
pub(crate) fn archive_previous_ledger(state: &Path, id: &str) -> Result<PreviousLedger, String> {
    let ledger = state.join("ledger.json");
    let bytes = match std::fs::read(&ledger) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(PreviousLedger::Absent),
        Err(e) => return Err(format!("读取旧账本失败，未开始迁移：{e}")),
    };
    let digest = super::remote::digest(&bytes);
    let dir = backup_dir(state, id)?;
    std::fs::create_dir_all(&dir).map_err(|e| format!("创建迁移备份目录失败：{e}"))?;
    super::runner::private_directory(&dir)?;
    let backup = dir.join("ledger.json");
    match std::fs::read(&backup) {
        Ok(existing) => {
            if existing != bytes {
                return Err("旧账本备份与当前账本不一致，拒绝覆盖以保留恢复依据".into());
            }
            return Ok(PreviousLedger::Saved { digest });
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("读取旧账本备份失败：{e}")),
    }
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new().write(true).create_new(true)
        .open(&backup).map_err(|e| format!("无法独占新建旧账本备份：{e}"))?;
    file.write_all(&bytes).and_then(|_| file.sync_all()).map_err(|e| format!("写入旧账本备份失败：{e}"))?;
    std::fs::File::open(&dir).and_then(|d| d.sync_all()).map_err(|e| format!("同步备份目录失败：{e}"))?;
    Ok(PreviousLedger::Saved { digest })
}

/// Write one backup file under the generation's backup directory. Reuses an
/// identical existing copy and refuses a differing one.
pub(crate) fn write_backup_file(state: &Path, id: &str, name: &str, bytes: &[u8]) -> Result<(), String> {
    if name.contains('/') || name.contains('\\') || name == "ledger.json" || name == "refs.json" {
        return Err("备份文件名无效".into());
    }
    let dir = backup_dir(state, id)?;
    std::fs::create_dir_all(&dir).map_err(|e| format!("创建迁移备份目录失败：{e}"))?;
    let path = dir.join(name);
    match std::fs::read(&path) {
        Ok(existing) if existing == bytes => Ok(()),
        Ok(_) => Err(format!("迁移备份 {name} 已存在且内容不一致，拒绝覆盖")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(&path)
                .map_err(|e| format!("无法独占新建迁移备份：{e}"))?;
            file.write_all(bytes).and_then(|_| file.sync_all()).map_err(|e| format!("写入迁移备份失败：{e}"))?;
            std::fs::File::open(&dir).and_then(|d| d.sync_all()).map_err(|e| format!("同步备份目录失败：{e}"))?;
            Ok(())
        }
        Err(e) => Err(format!("读取迁移备份失败：{e}")),
    }
}

/// Persist the reference retention set archived with the previous ledger:
/// which basis keys the old ledger referenced, so rollback can still find
/// them. Reuses an identical existing copy; refuses a differing one.
pub(crate) fn archive_references(state: &Path, id: &str, references: &serde_json::Value) -> Result<(), String> {
    let dir = backup_dir(state, id)?;
    std::fs::create_dir_all(&dir).map_err(|e| format!("创建迁移备份目录失败：{e}"))?;
    let path = dir.join("refs.json");
    let bytes = serde_json::to_vec_pretty(references).map_err(|e| e.to_string())?;
    match std::fs::read(&path) {
        Ok(existing) if existing == bytes => Ok(()),
        Ok(_) => Err("旧账本引用备份与当前引用不一致，拒绝覆盖".into()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(&path)
                .map_err(|e| format!("无法独占新建引用备份：{e}"))?;
            file.write_all(&bytes).and_then(|_| file.sync_all()).map_err(|e| format!("写入引用备份失败：{e}"))?;
            std::fs::File::open(&dir).and_then(|d| d.sync_all()).map_err(|e| format!("同步备份目录失败：{e}"))?;
            Ok(())
        }
        Err(e) => Err(format!("读取引用备份失败：{e}")),
    }
}

/// Digest of a saved manifest file: the persisted bytes that an Exported
/// record vouches for. A missing or unreadable file is an error.
pub(crate) fn manifest_bytes_digest(path: &Path) -> Result<String, String> {
    let bytes = std::fs::read(path).map_err(|e| format!("读取清单失败，无法确认导出：{e}"))?;
    Ok(crate::sync::remote::digest(&bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn evidence(phase: Option<Phase>) -> Evidence {
        Evidence {
            phase,
            binding_ok: true,
            exported_ok: None,
            ledger: LedgerState::Missing,
            manifest: false,
            pending: false,
            previous_ledger: PreviousLedger::Unchecked,
        }
    }
    fn transition(phase: Phase) -> Transition {
        Transition {
            schema: SCHEMA,
            task_id: 7,
            identity: "nas:/share".into(),
            root: PathBuf::from("/tmp/local"),
            id: "trans-1".into(),
            phase,
            exported_root: None,
            manifest_digest: None,
            previous_ledger: PreviousLedger::Unchecked,
        }
    }

    #[test]
    fn fix026_b02_decision_table_matches_design() {
        // No record and no demand history: use existing.
        assert_eq!(decide(&evidence(None)), Resume::UseExisting);
        // No record but an old manifest exists: order unknown, stop.
        let mut e = evidence(None); e.manifest = true;
        assert_eq!(decide(&e), Resume::Stop);
        // Ordinary with matching generation.
        let mut e = evidence(Some(Phase::Ordinary)); e.ledger = LedgerState::Current;
        assert_eq!(decide(&e), Resume::UseExisting);
        // Ordinary with missing/other generation: stop.
        let mut e = evidence(Some(Phase::Ordinary)); e.ledger = LedgerState::Other;
        assert_eq!(decide(&e), Resume::Stop);
        // Entering/Demand requesting ordinary: recover with old engine.
        assert_eq!(decide(&evidence(Some(Phase::Entering))), Resume::RecoverDemand);
        assert_eq!(decide(&evidence(Some(Phase::Demand))), Resume::RecoverDemand);
        // Exported with complete proof.
        let mut e = evidence(Some(Phase::Exported)); e.exported_ok = Some(true);
        assert_eq!(decide(&e), Resume::PrepareOnce);
        // Exported without proof: stop.
        assert_eq!(decide(&evidence(Some(Phase::Exported))), Resume::Stop);
        // Exported with mismatched proof: stop.
        let mut e = evidence(Some(Phase::Exported)); e.exported_ok = Some(false);
        assert_eq!(decide(&e), Resume::Stop);
        // PreparingOrdinary with the original (previous) ledger: prepare once.
        let mut e = evidence(Some(Phase::PreparingOrdinary));
        e.ledger = LedgerState::Previous;
        e.previous_ledger = PreviousLedger::Saved { digest: "a".repeat(64) };
        assert_eq!(decide(&e), Resume::PrepareOnce);
        // PreparingOrdinary with originally-absent ledger still missing: prepare once.
        let mut e = evidence(Some(Phase::PreparingOrdinary));
        e.ledger = LedgerState::Missing;
        e.previous_ledger = PreviousLedger::Absent;
        assert_eq!(decide(&e), Resume::PrepareOnce);
        // PreparingOrdinary missing ledger but previous state not proven absent: stop.
        let e = evidence(Some(Phase::PreparingOrdinary));
        assert_eq!(decide(&e), Resume::Stop);
        // PreparingOrdinary with a ledger already on the current generation.
        let mut e = evidence(Some(Phase::PreparingOrdinary));
        e.ledger = LedgerState::Current;
        let decision = decide(&e);
        assert_eq!(decision, Resume::FinishMarker);
        // Any other ledger state stops.
        let mut e = evidence(Some(Phase::PreparingOrdinary));
        e.ledger = LedgerState::Other;
        assert_eq!(decide(&e), Resume::Stop);
    }

    #[test]
    fn fix026_b02_binding_pending_and_digest_failures_always_stop() {
        for phase in [None, Some(Phase::Ordinary), Some(Phase::Entering), Some(Phase::Demand),
            Some(Phase::Exported), Some(Phase::PreparingOrdinary)] {
            let mut e = evidence(phase);
            e.exported_ok = Some(true);
            e.ledger = LedgerState::Current;
            e.binding_ok = false;
            assert_eq!(decide(&e), Resume::Stop, "binding failure must stop phase {phase:?}");
            let mut e = evidence(phase);
            e.exported_ok = Some(true);
            e.ledger = LedgerState::Current;
            e.pending = true;
            assert_eq!(decide(&e), Resume::Stop, "pending transactions must stop phase {phase:?}");
            let mut e = evidence(phase);
            e.exported_ok = Some(false);
            assert_eq!(decide(&e), Resume::Stop, "digest mismatch must stop phase {phase:?}");
        }
    }

    #[test]
    fn fix026_b02_same_evidence_replays_same_decision() {
        let mut e = evidence(Some(Phase::PreparingOrdinary));
        e.ledger = LedgerState::Current;
        let first = decide(&e);
        for _ in 0..5 { assert_eq!(decide(&e), first); }
        assert_eq!(first, Resume::FinishMarker);
    }

    #[test]
    fn fix026_b02_transition_save_load_and_corrupt_file() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        std::fs::create_dir_all(&state).unwrap();
        // Missing file is absent, not corrupt.
        assert!(Transition::load(&state).unwrap().is_none());
        let record = transition(Phase::PreparingOrdinary);
        record.save(&state).unwrap();
        let loaded = Transition::load(&state).unwrap().unwrap();
        assert_eq!(loaded, record);
        assert_eq!(loaded.phase, Phase::PreparingOrdinary);
        assert_eq!(loaded.task_id, 7);
        // The record is on disk as JSON.
        let text = std::fs::read_to_string(Transition::path(&state)).unwrap();
        assert!(text.contains("\"phase\": \"PreparingOrdinary\""));
        // Damaged file is an error, never treated as missing.
        std::fs::write(Transition::path(&state), b"{broken").unwrap();
        assert!(Transition::load(&state).is_err(), "corrupt record must not read as absent");
        // Unknown schema is rejected.
        std::fs::write(Transition::path(&state),
            br#"{"schema":9,"task_id":7,"identity":"x","root":"/tmp/x","id":"t","phase":"Ordinary"}"#).unwrap();
        assert!(Transition::load(&state).is_err());
    }

    #[test]
    fn fix026_b02_old_json_without_optional_fields_is_readable() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        std::fs::create_dir_all(&state).unwrap();
        // An older record lacking exported_root, manifest_digest,
        // previous_ledger and even schema must still deserialize with defaults.
        let old = br#"{"task_id":7,"identity":"nas:/share","root":"/tmp/local","id":"trans-1","phase":"Exported"}"#;
        std::fs::write(Transition::path(&state), old).unwrap();
        let loaded = Transition::load(&state).unwrap().unwrap();
        assert_eq!(loaded.schema, SCHEMA);
        assert_eq!(loaded.phase, Phase::Exported);
        assert_eq!(loaded.exported_root, None);
        assert_eq!(loaded.manifest_digest, None);
        assert_eq!(loaded.previous_ledger, PreviousLedger::Unchecked);
    }
}

/// Engine-start gate shared by every entry point (new worker, direct
/// `Command::OnDemand`, settings rebuild, resume, reconnect). It never writes
/// anything: it only decides whether the requested engine may start or the
/// task must first recover in its current mode.
pub(crate) fn engine_gate(state: &Path, root: &Path, identity: &str, wants_demand: bool) -> Result<(), String> {
    let record = Transition::load(state)?;
    if let Some(record) = &record {
        if record.identity != identity || record.root != root {
            return Err("模式交接记录与本任务的身份或根目录不符；已保留原状态与恢复记录".into());
        }
    }
    let cache = state.join("cache");
    let manifest_exists = cache.join("manifest.json").exists();
    let ordinary_blocks = super::runner::handover_blockers(state)?;
    let demand_blocks = if manifest_exists {
        super::demand::handover_blockers(&cache)?
    } else { None };
    if wants_demand {
        if let Some(reason) = &ordinary_blocks {
            return Err(format!("{reason}；请先在普通模式完成恢复后再切换到按需"));
        }
        match record.as_ref().map(|r| r.phase) {
            Some(Phase::PreparingOrdinary) => return Err("上次模式交接尚未完成普通账本迁移，请先完成或恢复后再进入按需".into()),
            Some(Phase::Exported) => { /* clean exported history: new generation allowed */ }
            _ => {}
        }
        Ok(())
    } else {
        match record.as_ref().map(|r| r.phase) {
            Some(Phase::Entering) | Some(Phase::Demand) => {
                return Err("按需挂载尚未正常卸载并完成导出；请先进入按需模式完成卸载导出，再转到普通模式".into());
            }
            Some(Phase::Exported) | Some(Phase::PreparingOrdinary) => {
                // Runner performs the migration from the same record.
                if let Some(reason) = &demand_blocks {
                    return Err(format!("{reason}（导出记录保留，恢复当前模式）"));
                }
                Ok(())
            }
            Some(Phase::Ordinary) => {
                // An Ordinary record whose generation matches the current
                // ordinary ledger means the old manifest was already consumed;
                // it must not trigger a second migration.
                let ledger_id = std::fs::read(state.join("ledger.json")).ok()
                    .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
                    .and_then(|v| v.get("transition_id").and_then(|t| t.as_str()).map(str::to_owned));
                if ledger_id.as_deref() != Some(record.as_ref().unwrap().id.as_str()) {
                    return Err("普通账本代次与模式交接记录不符，请先恢复原模式或重新确认状态".into());
                }
                if let Some(reason) = &demand_blocks {
                    return Err(format!("{reason}；请先恢复当前模式"));
                }
                Ok(())
            }
            None => {
                if manifest_exists {
                    return Err("存在按需清单但缺少可核验的导出证明，无法证明切换先后；请先在按需模式恢复并正常卸载导出".into());
                }
                if let Some(reason) = &demand_blocks {
                    return Err(format!("{reason}；请先恢复当前模式"));
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod gate_tests {
    use super::*;
    #[test]
    fn fix026_b06_gate_blocks_ordinary_when_demand_never_exported() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        std::fs::create_dir_all(state.join("cache")).unwrap();
        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).unwrap();
        let id = "g1".to_owned();
        let manifest = serde_json::json!({"format":1,"transition_id":id,"deletes":[],"renames":[],"completed_receipts":[],"recycle_records":[],"nodes":{}});
        let bytes = serde_json::to_vec(&manifest).unwrap();
        std::fs::write(state.join("cache/manifest.json"), &bytes).unwrap();
        let record = Transition { schema: SCHEMA, task_id: 7, identity: "nas".into(), root: root.clone(), id: id.clone(),
            phase: Phase::Demand, exported_root: None, manifest_digest: None, previous_ledger: PreviousLedger::Unchecked };
        record.save(&state).unwrap();
        assert!(engine_gate(&state, &root, "nas", false).is_err(), "unexported demand must not start ordinary");
        assert!(engine_gate(&state, &root, "NAS", false).is_err());
        // Demand mode may continue recovering itself.
        assert!(engine_gate(&state, &root, "nas", true).is_ok());
        // Identity mismatch blocks both.
        assert!(engine_gate(&state, &root, "other", true).is_err());
    }
}
