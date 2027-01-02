//! Three-way reconciliation with persistent independent baselines.
use super::path_rules::{case_only_rename, compatible_key, NameIndex};
use super::reconcile::{Ledger, Operation, Pair, Stamp};
use super::rename_types::*;
use super::remote::{
    digest, valid_observed_relative, valid_relative, RemoteEntry, RemoteFs, TransferStats,
};
use crate::model::{Filter, LocalFile, Mode};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{Read, Write},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};

use tempfile::TempPath;

mod basis;
use basis::{BasisStore, CacheKey};

#[derive(Serialize, Deserialize)]
struct Stored {
    identity: String,
    local_root: PathBuf,
    #[serde(default)]
    transition_id: Option<String>,
    baseline: Ledger,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    metadata: BTreeMap<String, MetadataPair>,
    #[serde(default)]
    basis_refs: BTreeMap<String, CacheKey>,
    #[serde(default)]
    ordinary_rename_exceptions: BTreeSet<String>,
    #[serde(default)]
    pending_copies: BTreeMap<String, (Stamp, String)>,
    #[serde(default)]
    name_issues: BTreeMap<String, String>,
    #[serde(default)]
    local_ids: BTreeMap<String, LocalIdentity>,
    #[serde(default)]
    pending_renames: BTreeMap<String, PendingRename>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    blocked_moves: BTreeMap<String, BlockedMove>,
    #[serde(default)]
    completed_receipts: BTreeMap<String, StoredReceipt>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    completed_receipt_tokens: BTreeMap<String, String>,
    #[serde(default)]
    observed_local_names: BTreeSet<String>,
    #[serde(default)]
    observed_remote_names: BTreeSet<String>,
    #[serde(default)]
    ambiguous_names: BTreeMap<String, bool>,
    #[serde(default)]
    resolved_absent_names: BTreeSet<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct MetadataPair {
    local: u64,
    remote: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending: Option<PendingTime>,
}

/// Keep the accepted pair intact until the NAS result has been observed. A
/// later touch can even restore the original time while the reply is missing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct PendingTime {
    sent: u64,
    previous: u64,
    generation: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum StoredReceipt {
    Current(CompletedRename),
    Legacy(String),
}

#[derive(Clone, Serialize, Deserialize)]
struct PendingRename {
    id: String,
    from: String,
    to: String,
    local_id: LocalIdentity,
    expected: RemoteEntry,
    tree: BTreeMap<String, Stamp>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    attempted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    phase: Option<RenamePhase>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kind: Option<RenameKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cancelled: Option<NoSendReason>,
    #[serde(default)]
    receipt: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    ordinary_targets: BTreeMap<String, RemoteEntry>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    local_parents: BTreeMap<String, Option<LocalIdentity>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    remote_parents: BTreeMap<String, u64>,
}

/// Durable evidence that this block came from a filtered move target: the
/// target identities observed when the block was recorded (None = identity
/// could not be confirmed) and the source identity at that time. Legacy
/// ModeDenied records without this evidence never unlock themselves.
#[derive(Clone, Serialize, Deserialize)]
struct FilteredMove {
    targets: BTreeMap<String, Option<LocalIdentity>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source: Option<LocalIdentity>,
}

#[derive(Clone, Serialize, Deserialize)]
struct BlockedMove {
    from: String,
    targets: BTreeMap<String, LocalIdentity>,
    reason: NoSendReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    filtered: Option<FilteredMove>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FilteredMoveAction { Keep, Reconcile, RequireConfirmation }
fn filtered_move_action(source: Option<bool>, original_target: Option<bool>) -> FilteredMoveAction {
    match (source, original_target) {
        (Some(true), Some(false)) => FilteredMoveAction::Reconcile,
        (Some(false), Some(false)) => FilteredMoveAction::RequireConfirmation,
        _ => FilteredMoveAction::Keep,
    }
}
impl PendingRename {
    fn request(&self) -> RenameIntent {
        RenameIntent {
            id: RenameOperationId(self.id.clone()),
            local_current: if self.kind == Some(RenameKind::UserRepair) {
                self.from.clone()
            } else {
                self.to.clone()
            },
            remote_from: self.from.clone(),
            to: self.to.clone(),
            object: self.local_id.into(),
            expected: self.expected.clone(),
            kind: self.kind.unwrap_or(RenameKind::CaseOptimization),
            remote_parents: self.remote_parents.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct LocalIdentity {
    device: u64,
    inode: u64,
    created: Option<(u64, u32)>,
    changed: (i64, i64),
}
impl From<LocalIdentity> for LocalObjectIdentity {
    fn from(identity: LocalIdentity) -> Self {
        Self::Native { device: identity.device, inode: identity.inode, created: identity.created, changed: identity.changed }
    }
}
impl LocalIdentity {
    fn same_object(self, other: Self) -> bool {
        self.device == other.device
            && self.inode == other.inode
            && match (self.created, other.created) {
                (Some(a), Some(b)) => a == b,
                // Explicit watcher pairs may operate on filesystems without
                // birth times. Their pending identity then stays conservative
                // if ctime changes; old dev/ino alone never infers a rename.
                (None, None) => self.changed == other.changed,
                _ => false,
            }
    }
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct Report {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blocked_remote_deletes: Option<BlockedRemoteDeletes>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub stale_remote_delete_approval: bool,
    #[serde(skip)]
    pub cache_usage: Option<super::demand::CacheUsage>,
    #[serde(skip)]
    pub name_issues: Vec<NameIssue>,
    pub uploaded: usize,
    pub downloaded: usize,
    pub deleted: usize,
    pub conflicts: usize,
    pub failed: usize,
    pub retained_dirs: usize,
    pub wire_bytes: u64,
    pub delta_saved_bytes: u64,
    pub errors: Vec<String>,
    pub events: Vec<(String, String)>,
    /// File outcomes retain their own time/path even when the UI receives a later round result.
    #[serde(skip)]
    pub operation_logs: Vec<crate::model::LogEntry>,
    #[serde(skip)]
    pub(crate) log_sink: Option<(u32, String, std::sync::mpsc::Sender<crate::model::LogEntry>)>,
    #[serde(skip)]
    pub local: Vec<LocalFile>,
    #[serde(skip)]
    pub remote: Vec<(String, u64)>,
    /// The remote snapshot a previous run verified, published by the first
    /// round of a run while it verifies that snapshot. Display only: nothing
    /// reconciles against it and the round's own result replaces it.
    #[serde(skip)]
    pub persisted_snapshot: Option<Vec<(String, u64)>>,
}
#[derive(Clone, Debug, Serialize)]
pub struct BlockedRemoteDeletes {
    pub count: usize,
    pub limit: usize,
    pub sample_paths: Vec<String>,
    pub plan_id: String,
}
impl Report {
    pub(crate) fn record_event(&mut self, path: &str, action: &str) {
        self.record_event_detail(path, action, self.summary());
    }

    pub(crate) fn record_event_detail(&mut self, path: &str, action: &str, detail: String) {
        self.events.push((path.into(), action.into()));
        self.emit_log(crate::model::LogEntry {
            task_id: None,
            at: crate::desktop_settings::now_ms(), task: String::new(), file: path.into(),
            action: action.into(), ok: true, detail,
        });
    }

    pub(crate) fn record_error(&mut self, path: &str, detail: String) {
        self.errors.push(detail.clone());
        self.emit_log(crate::model::LogEntry {
            task_id: None,
            at: crate::desktop_settings::now_ms(), task: String::new(), file: path.into(),
            action: "error".into(), ok: false, detail,
        });
    }

    fn emit_log(&mut self, mut entry: crate::model::LogEntry) {
        if let Some((id, task, sender)) = &self.log_sink {
            entry.task_id = Some(*id);
            entry.task = task.clone();
            match sender.send(entry) {
                Ok(()) => return,
                Err(error) => entry = error.0,
            }
        }
        self.operation_logs.push(entry);
    }

    pub fn summary(&self) -> String {
        format!(
            "上传 {}，下载 {}，删除 {}，冲突 {}，失败 {}；传输 {} B，增量节省 {} B",
            self.uploaded,
            self.downloaded,
            self.deleted,
            self.conflicts,
            self.failed,
            self.wire_bytes,
            self.delta_saved_bytes
        ) + if self.retained_dirs > 0 {
            "；远端空目录已保留（无安全非递归删除接口）"
        } else {
            ""
        }
    }
}
/// Where the latest round's observation time went. Diagnostic only: a round
/// never reads it back.
#[derive(Clone, Copy, Debug, Default)]
pub struct ScanTiming {
    /// Local scans before and after the remote observation.
    pub local: std::time::Duration,
    /// The main remote observation, including its event pages.
    pub remote: std::time::Duration,
    pub remote_stats: super::remote::ScanStats,
}
pub struct Runner {
    log_sink: Option<(u32, String, std::sync::mpsc::Sender<crate::model::LogEntry>)>,
    transition_id: Option<String>,
    /// A loaded mode-transition record that still needs ordinary preparation.
    pending_transition: Option<super::mode_transition::Transition>,
    remote_delete_approval: Option<String>,
    /// One-shot filtered-move delete approvals offered by the latest issue list.
    filtered_delete_plans: BTreeMap<String, String>,
    name_policy: crate::name_experiment::NamePolicySource,
    name_snapshot: crate::name_experiment::NamePolicySnapshot,
    root: PathBuf,
    root_identity: (u64, u64),
    state: PathBuf,
    identity: String,
    mode: Mode,
    filter: Filter,
    baseline: Ledger,
    metadata: BTreeMap<String, MetadataPair>,
    basis: BasisStore,
    basis_refs: BTreeMap<String, CacheKey>,
    obsolete_basis: BTreeSet<CacheKey>,
    ordinary_rename_exceptions: BTreeSet<String>,
    ledger_uncertain: std::cell::Cell<bool>,
    pending_copies: BTreeMap<String, (Stamp, String)>,
    name_issues: BTreeMap<String, String>,
    local_names: BTreeMap<String, bool>,
    baseline_ids: BTreeMap<String, LocalIdentity>,
    pending_renames: BTreeMap<String, PendingRename>,
    blocked_moves: BTreeMap<String, BlockedMove>,
    completed_receipts: BTreeMap<String, CompletedRename>,
    observed_local_names: BTreeSet<String>,
    observed_remote_names: BTreeSet<String>,
    ambiguous_names: BTreeMap<String, bool>,
    resolved_absent_names: BTreeSet<String>,
    rename_pairs: Vec<(PathBuf, PathBuf)>,
    preserve_remote_originals: bool,
    conflict_preference: crate::model::ConflictPreference,
    fingerprints: Fingerprints,
    local_snapshot: Option<(BTreeMap<String, Stamp>, Vec<String>)>,
    changed_paths: std::collections::BTreeSet<PathBuf>,
    scan_timing: Option<ScanTiming>,
    _lock: std::fs::File,
    progress: super::progress::SharedTracker,
    retries: super::retry::PathRetries,
}
#[cfg(test)]
thread_local! {
    static CANDIDATE_KEYS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static LEDGER_SYNC_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
struct RenameCandidates {
    by_name: BTreeMap<(String, String), Vec<String>>,
}

impl RenameCandidates {
    fn key(path: &str) -> (String, String) {
        #[cfg(test)]
        CANDIDATE_KEYS.with(|keys| keys.set(keys.get() + 1));
        let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
        (parent.to_owned(), compatible_key(name))
    }

    fn from_snapshot(snapshot: &BTreeMap<String, Stamp>) -> Self {
        let mut by_name = BTreeMap::<_, Vec<_>>::new();
        for path in snapshot.keys() {
            by_name.entry(Self::key(path)).or_default().push(path.clone());
        }
        Self { by_name }
    }

    fn unique_for(&self, old: &str) -> Option<&str> {
        match self.by_name.get(&Self::key(old))?.as_slice() {
            [path] => Some(path),
            _ => None,
        }
    }
}

impl Drop for Runner {
    fn drop(&mut self) {
        use std::os::fd::AsRawFd;
        // A concurrent fork can keep the descriptor open before exec.
        unsafe { libc::flock(self._lock.as_raw_fd(), libc::LOCK_UN); }
    }
}

fn io(e: std::io::Error) -> String {
    super::local_error::describe(e)
}

/// Use a path-owned temporary: the transport may replace its inode on success.
pub(crate) fn stage_in(dir: &Path) -> Result<TempPath, String> {
    stage_with_mode(dir, 0o600)
}

fn stage_with_mode(dir: &Path, mode: u32) -> Result<TempPath, String> {
    fs::create_dir_all(dir).map_err(io)?;
    tempfile::Builder::new()
        .prefix(".fnsync-")
        .suffix(".tmp")
        .permissions(fs::Permissions::from_mode(mode))
        .tempfile_in(dir)
        .map(|f| f.into_temp_path())
        .map_err(io)
}
pub(crate) fn copy_in(dir: &Path, source: &Path) -> Result<TempPath, String> {
    copy_staged(stage_in(dir)?, source)
}
fn copy_output_in(dir: &Path, source: &Path) -> Result<TempPath, String> {
    copy_staged(stage_with_mode(dir, 0o666)?, source)
}
fn copy_staged(temp: TempPath, source: &Path) -> Result<TempPath, String> {
    let mut src = File::open(source).map_err(io)?;
    let modified = src.metadata().and_then(|meta| meta.modified()).map_err(io)?;
    let mut dst = File::create(&temp).map_err(io)?;
    std::io::copy(&mut src, &mut dst).map_err(io)?;
    dst.set_times(fs::FileTimes::new().set_modified(modified)).map_err(io)?;
    Ok(temp)
}
pub(crate) fn publish(temp: TempPath, path: &Path, replace: bool) -> Result<(), String> {
    File::open(&temp).and_then(|f| f.sync_all()).map_err(io)?;
    persist_staged(temp, path, replace)
}

pub(crate) fn publish_with_mode(temp: TempPath, path: &Path, replace: bool, mode: u32) -> Result<(), String> {
    let file = File::open(&temp).map_err(io)?;
    file.set_permissions(fs::Permissions::from_mode(mode)).map_err(io)?;
    file.sync_all().map_err(io)?;
    persist_staged(temp, path, replace)
}

/// Internal state may contain full copies of private user files. Tighten the
/// owned directory before reading or writing them, including legacy caches.
/// Read-only binding check reused by the handover gate.
pub(crate) fn binding_compatible(state: &Path, root: &Path, nas_id: &str, uid: i64,
    task_id: u32, nas_root: &str) -> Result<(), String> {
    crate::tasks::binding::check_readonly(state, task_id, nas_id, uid, nas_root, root)
}

/// Read-only ordinary ledger qualification for a mode handover. Returns
/// Some(reason) when unresolved ordinary work would be lost by switching.
pub(crate) fn handover_blockers(state: &Path) -> Result<Option<String>, String> {
    let path = state.join("ledger.json");
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("读取普通账本失败：{e}")),
    };
    let value: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|_| "基准文件损坏，拒绝按空基准同步")?;
    let nonempty = |key: &str| value.get(key).and_then(|v| v.as_object()).is_some_and(|m| !m.is_empty())
        || value.get(key).and_then(|v| v.as_array()).is_some_and(|a| !a.is_empty());
    for (key, reason) in [
        ("pending_renames", "仍有未完成的普通改名或移动事务"),
        ("completed_receipts", "仍有已核实改名收据等待清理"),
        ("completed_receipt_tokens", "仍有已核实改名收据等待清理"),
        ("blocked_moves", "仍有被阻断的移动等待恢复"),
        ("pending_copies", "仍有待处理的冲突副本"),
        ("name_issues", "仍有未解决的文件名称问题"),
    ] {
        if nonempty(key) { return Ok(Some(format!("无法切换模式：{reason}（{key}）"))); }
    }
    // Unconfirmed metadata timestamps: any pair with a pending entry.
    if value.get("metadata").and_then(|m| m.as_object()).is_some_and(|m| {
        m.values().any(|pair| pair.get("pending").is_some_and(|p| !p.is_null()))
    }) {
        return Ok(Some("无法切换模式：仍有未确认的时间元数据更新".into()));
    }
    Ok(None)
}

pub(crate) fn private_directory(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::OpenOptionsExt;
    fs::create_dir_all(path).map_err(io)?;
    let path = fs::canonicalize(path).map_err(io)?;
    let directory = fs::OpenOptions::new().read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW).open(&path).map_err(io)?;
    if directory.metadata().map_err(io)?.uid() != unsafe { libc::geteuid() } {
        return Err("内部存储目录不属于当前用户".into());
    }
    directory.set_permissions(fs::Permissions::from_mode(0o700)).map_err(io)?;
    directory.sync_all().map_err(io)
}

/// Move the staged temporary into place and sync the parent directory.
/// Shared by `publish` and the mode-preserving overwrite path so a staged
/// file whose permissions have been tightened never has to be re-opened by
/// path after the change.
fn persist_staged(temp: TempPath, path: &Path, replace: bool) -> Result<(), String> {
    if replace {
        temp.persist(path)
    } else {
        temp.persist_noclobber(path)
    }
    .map_err(|e| io(e.error))?;
    File::open(path.parent().ok_or("文件没有父目录")?)
        .and_then(|f| f.sync_all())
        .map_err(io)
}
pub fn atomic_write(path: &Path, data: &[u8]) -> Result<(), String> {
    let temp = stage_in(path.parent().ok_or("文件没有父目录")?)?;
    File::create(&temp)
        .and_then(|mut f| f.write_all(data))
        .map_err(io)?;
    publish(temp, path, true)
}
/// Raw SHA-256 is used in persisted migration records and deleted-file names.
pub(crate) fn digest_file(path: &Path) -> Result<String, String> {
    let mut f = File::open(path).map_err(io)?;
    let mut context = ring::digest::Context::new(&ring::digest::SHA256);
    let mut buf = [0; 64 * 1024];
    loop {
        let n = f.read(&mut buf).map_err(io)?;
        if n == 0 {
            break;
        }
        context.update(&buf[..n]);
    }
    Ok(context
        .finish()
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}
pub fn file_stamp(path: &Path) -> Result<Option<Stamp>, String> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.to_string()),
    };
    if meta.file_type().is_symlink() {
        return Err(format!("拒绝同步符号链接：{}", path.display()));
    }
    if meta.is_dir() {
        return Ok(Some(Stamp {
            directory: true,
            size: 0,
            fingerprint: String::new(),
        }));
    }
    if !meta.is_file() {
        return Err("只支持普通文件和目录".into());
    }
    let fingerprint = super::delta::fingerprint_file(path)?;
    let after = fs::symlink_metadata(path).map_err(io)?;
    if (
        meta.dev(),
        meta.ino(),
        meta.len(),
        meta.ctime(),
        meta.ctime_nsec(),
    ) != (
        after.dev(),
        after.ino(),
        after.len(),
        after.ctime(),
        after.ctime_nsec(),
    ) {
        return Err("扫描期间本地文件改变".into());
    }
    Ok(Some(Stamp {
        directory: false,
        size: meta.len(),
        fingerprint,
    }))
}
fn path_within(path: &str, root: &str) -> bool {
    path == root || path.strip_prefix(root).is_some_and(|suffix| suffix.starts_with('/'))
}

fn remote_stamp(e: &RemoteEntry) -> Stamp {
    Stamp {
        directory: e.is_dir,
        size: e.size,
        fingerprint: e.fingerprint.clone(),
    }
}
pub(super) fn matches_entry(path: &Path, expected: &RemoteEntry) -> Result<bool, String> {
    if expected.content_hash.is_some() || expected.fingerprint.starts_with("rsync-") {
        let Ok(meta) = std::fs::symlink_metadata(path) else {
            return Ok(false);
        };
        if !meta.is_file() || meta.len() != expected.size {
            return Ok(false);
        }
        return expected.matches_reader(File::open(path).map_err(io)?, None);
    }
    Ok(file_stamp(path)?.as_ref() == Some(&remote_stamp(expected)))
}
pub(super) fn backup_before_revisions(path: &Path, backup: &Path) -> Result<(), String> {
    if let Ok(meta) = fs::symlink_metadata(backup) {
        return if meta.is_file() { Ok(()) } else { Err("版本迁移备份路径不是普通文件".into()) };
    }
    match fs::read(path) {
        Ok(bytes) => atomic_write(backup, &bytes),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io(e)),
    }
}

pub(super) fn verified_download(
    remote: &mut dyn RemoteFs,
    expected: &RemoteEntry,
    basis: Option<&Path>,
    dir: &Path,
) -> Result<(TempPath, TransferStats), String> {
    let temp = stage_in(dir)?;
    let large = expected.size >= super::remote::PREVIEW_THRESHOLD;
    let resumed = if large && (basis.is_none() || super::download_resume::has_pending(dir, &expected.path)) {
        super::download_resume::download(remote, expected, &temp, dir)?
    } else { None };
    let stats = match resumed {
        Some(stats) => stats,
        None => match remote.read_to(&expected.path, basis, &temp) {
            Ok(stats) => stats,
            Err(error) if large && crate::netwatch::transient_transport_error(&error) => {
                // A broken delta cannot be spliced into a plain file. Start a
                // separately verified full-file recovery, retaining its range progress.
                match super::download_resume::download(remote, expected, &temp, dir)? {
                    Some(stats) => stats,
                    None => return Err(error),
                }
            }
            Err(error) => return Err(error),
        }
    };
    crate::traffic::download_phase("verifying");
    if !matches_entry(&temp, expected)? {
        remote.invalidate_stamp(&expected.path);
        return Err("下载内容与元数据签名不符".into());
    }
    if remote.stat(&expected.path)?.as_ref() != Some(expected) {
        remote.invalidate_stamp(&expected.path);
        return Err("下载期间远端文件发生变化".into());
    }
    restore_mtime(&temp, expected.mtime)?;
    Ok((temp, stats))
}

pub(crate) fn restore_mtime(path: &Path, seconds: u64) -> Result<(), String> {
    let time = std::time::UNIX_EPOCH.checked_add(std::time::Duration::from_secs(seconds)).ok_or("远端修改时间超出范围")?;
    File::open(path).and_then(|file| file.set_times(fs::FileTimes::new().set_modified(time))).map_err(io)
}
fn conflict_timestamp() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (h, m, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    // Howard Hinnant's civil-from-days algorithm (UTC).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = y + i64::from(mo <= 2);
    format!("{y:04}-{mo:02}-{d:02} {h:02}-{m:02}-{s:02}")
}

/// Fit a conflict-copy leaf into the 255-byte name budget: keep the complete
/// conflict `tag`, keep parent path out of scope, and never split a UTF-8
/// character. The extension is kept only when at least one stem character
/// still fits; when the extension would squeeze out the first stem
/// character, the whole name is treated as the stem (extension protection
/// dropped). The resulting stem is always non-empty and never starts with the
/// tag's leading space.
pub(super) fn fit_conflict_leaf(name: &str, tag: &str) -> String {
    let budget = 255usize.saturating_sub(tag.len());
    if let Some((stem, ext_part)) = name.rsplit_once('.').filter(|(s, e)| !s.is_empty() && !e.is_empty()) {
        let ext = format!(".{ext_part}");
        if stem.len() + ext.len() <= budget {
            return format!("{stem}{tag}{ext}");
        }
        if ext.len() < budget {
            let max_stem = budget - ext.len();
            let mut end = stem.len().min(max_stem);
            while end > 0 && !stem.is_char_boundary(end) {
                end -= 1;
            }
            if end > 0 {
                return format!("{}{}{}", &stem[..end], tag, ext);
            }
        }
        // Extension protection would erase the first stem character: fall through.
    }
    let mut end = name.len().min(budget);
    while end > 0 && !name.is_char_boundary(end) {
        end -= 1;
    }
    if end == 0 {
        end = name.char_indices().next().map(|(i, c)| i + c.len_utf8())
            .filter(|e| *e <= budget).unwrap_or(0);
    }
    format!("{}{}", &name[..end], tag)
}

pub(super) fn revision_name(path: &str) -> Result<String, String> {
    let (parent, name) = path
        .rsplit_once('/')
        .map_or(("", path), |(dir, file)| (&path[..dir.len() + 1], file));
    let short: String = super::client::uuid()?
        .chars()
        .filter(|c| *c != '-')
        .take(8)
        .collect();
    let tag = format!(" - Conflicted Copy {} ({short})", conflict_timestamp());
    Ok(format!("{parent}{}", fit_conflict_leaf(name, &tag)))
}
type FileKey = (u64, u64, u64, i64, i64);
fn file_key(m: &fs::Metadata) -> FileKey {
    (m.dev(), m.ino(), m.len(), m.ctime(), m.ctime_nsec())
}
type Fingerprints = BTreeMap<String, (FileKey, Stamp)>;

fn local_walk(
    root: &Path,
    parent: &Path,
    filter: &Filter,
    out: &mut BTreeMap<String, Stamp>,
    excluded: &mut Vec<String>,
    cache: &mut Fingerprints,
    names: &mut BTreeMap<String, bool>,
) -> Result<(), String> {
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) if error.raw_os_error() == Some(libc::ENAMETOOLONG) => {
            if parent != root {
                if let Ok(relative) = parent.strip_prefix(root) {
                    if let Some(relative) = relative.to_str() { excluded.push(relative.to_owned()); }
                }
                return Ok(());
            }
            return Err(io(error));
        }
        Err(error) => return Err(io(error)),
    };
    for entry in entries {
        crate::traffic::checkpoint().map_err(io)?;
        let path = match entry {
            Ok(entry) => entry.path(),
            Err(error) if error.raw_os_error() == Some(libc::ENAMETOOLONG) => continue,
            Err(error) => return Err(io(error)),
        };
        let relative = path
            .strip_prefix(root)
            .map_err(|e| e.to_string())?
            .to_str()
            .ok_or("路径不是UTF-8")?
            .to_owned();
        if !valid_observed_relative(&relative) {
            return Err("本地路径无效".into());
        }
        if path.components().any(|component| component.as_os_str().len() > 255) {
            names.insert(relative.clone(), false);
            excluded.push(relative);
            continue;
        }
        let meta = match std::fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(error) if error.raw_os_error() == Some(libc::ENAMETOOLONG) => {
                names.insert(relative.clone(), false);
                excluded.push(relative);
                continue;
            }
            Err(error) => return Err(io(error)),
        };
        names.insert(relative.clone(), meta.is_dir());
        if filter
            .exclude(
                &relative,
                if meta.is_dir() {
                    None
                } else {
                    Some(meta.len())
                },
            )
            .is_some()
        {
            excluded.push(relative);
            continue;
        }
        let key = file_key(&meta);
        let stamp = match cache.get(&relative) {
            Some((k, stamp)) if meta.is_file() && key == *k => stamp.clone(),
            _ => {
                let stamp = match file_stamp(&path) {
                    Ok(Some(stamp)) => stamp,
                    Err(error) if error.contains("ENAMETOOLONG") => {
                        excluded.push(relative);
                        continue;
                    }
                    Ok(None) => return Err("扫描期间本地文件消失".into()),
                    Err(error) => return Err(error),
                };
                if meta.is_file() && file_key(&fs::symlink_metadata(&path).map_err(io)?) == key {
                    cache.insert(relative.clone(), (key, stamp.clone()));
                }
                stamp
            }
        };
        let directory = stamp.directory;
        out.insert(relative, stamp);
        if directory {
            if let Err(error) = local_walk(root, &path, filter, out, excluded, cache, names) {
                // An overlong child path is isolated at its directory boundary.
                if error.contains("ENAMETOOLONG") {
                    if let Some(relative) = path.strip_prefix(root).ok().and_then(Path::to_str) {
                        excluded.push(relative.to_owned());
                    }
                } else {
                    return Err(error);
                }
            }
        }
    }
    Ok(())
}
impl Runner {
    pub fn new(
        root: &Path,
        state: &Path,
        identity: String,
        mode: Mode,
        filter: Filter,
    ) -> Result<Self, String> {
        std::fs::create_dir_all(state).map_err(io)?;
        use std::os::fd::AsRawFd;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(state.join("runner.lock"))
            .map_err(io)?;
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err("同步基准已被另一个进程使用".into());
        }
        Self::new_with_lock(root, state, identity, mode, filter, lock)
    }

    /// Construct with a runner lock already held by the caller (for example a
    /// mode handover lease). The constructor must never re-open and re-lock
    /// the file it already owns.
    pub(crate) fn new_with_lock(
        root: &Path,
        state: &Path,
        identity: String,
        mode: Mode,
        filter: Filter,
        lock: std::fs::File,
    ) -> Result<Self, String> {
        std::fs::create_dir_all(root).map_err(io)?;
        if std::fs::symlink_metadata(root)
            .map_err(io)?
            .file_type()
            .is_symlink()
        {
            return Err("同步根不能是符号链接".into());
        }
        let root = std::fs::canonicalize(root).map_err(io)?;
        let root_meta = fs::symlink_metadata(&root).map_err(io)?;
        if !root_meta.is_dir() {
            return Err("本地同步根必须是普通目录".into());
        }
        let root_identity = (root_meta.dev(), root_meta.ino());
        std::fs::create_dir_all(state).map_err(io)?;
        let state = std::fs::canonicalize(state).map_err(io)?;
        if state.starts_with(&root) {
            return Err("基准和缓存必须放在同步根以外".into());
        }
        private_directory(&state)?;
        std::fs::create_dir_all(state.join("basis")).map_err(io)?;
        let (
            transition_id,
            baseline,
            metadata,
            basis_refs,
            ordinary_rename_exceptions,
            pending_copies,
            name_issues,
            baseline_ids,
            pending_renames,
            blocked_moves,
            completed_receipts,
            observed_local_names,
            observed_remote_names,
            ambiguous_names,
            resolved_absent_names,
        ) = match std::fs::read(state.join("ledger.json")) {
            Ok(bytes) => {
                let s: Stored =
                    serde_json::from_slice(&bytes).map_err(|_| "基准文件损坏，拒绝按空基准同步")?;
                if s.identity != identity || s.local_root != root {
                    return Err("基准对应另一台NAS或同步目录".into());
                }
                let completed = s.completed_receipts.into_iter().map(|(from, stored)| {
                    let value = match stored {
                        StoredReceipt::Current(value) if value.from == from => value,
                        StoredReceipt::Current(_) => return Err("基准的改名收据原路径不一致".to_owned()),
                        StoredReceipt::Legacy(to) => CompletedRename {
                            operation_id: None,
                            receipt: s.completed_receipt_tokens.get(&from).cloned().map(RenameReceipt),
                            from: from.clone(),
                            to,
                        },
                    };
                    Ok((from, value))
                }).collect::<Result<BTreeMap<_, _>, _>>()?;
                (
                    s.transition_id,
                    s.baseline,
                    s.metadata,
                    s.basis_refs,
                    s.ordinary_rename_exceptions,
                    s.pending_copies,
                    s.name_issues,
                    s.local_ids,
                    s.pending_renames,
                    s.blocked_moves,
                    completed,
                    s.observed_local_names,
                    s.observed_remote_names,
                    s.ambiguous_names,
                    s.resolved_absent_names,
                )
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (
                None,
                Ledger::new(),
                BTreeMap::new(),
                BTreeMap::new(),
                BTreeSet::new(),
                BTreeMap::new(),
                BTreeMap::new(),
                BTreeMap::new(),
                BTreeMap::new(),
                BTreeMap::new(),
                BTreeMap::new(),
                BTreeSet::new(),
                BTreeSet::new(),
                BTreeMap::new(),
                BTreeSet::new(),
            ),
            Err(e) => return Err(e.to_string()),
        };
        let pending_transition = super::mode_transition::Transition::load(&state)?
            .filter(|record| matches!(record.phase,
                super::mode_transition::Phase::Exported | super::mode_transition::Phase::PreparingOrdinary));
        let runner = Self {
            log_sink: None,
            transition_id,
            pending_transition,
            remote_delete_approval: None,
            filtered_delete_plans: BTreeMap::new(),
            name_policy: Default::default(),
            name_snapshot: Default::default(),
            root,
            root_identity,
            basis: BasisStore::new(state.join("basis")),
            state,
            identity,
            mode,
            filter,
            baseline,
            metadata,
            basis_refs,
            obsolete_basis: BTreeSet::new(),
            ordinary_rename_exceptions,
            ledger_uncertain: std::cell::Cell::new(false),
            pending_copies,
            name_issues,
            local_names: Default::default(),
            baseline_ids,
            pending_renames,
            blocked_moves,
            completed_receipts,
            observed_local_names,
            observed_remote_names,
            ambiguous_names,
            resolved_absent_names,
            rename_pairs: Default::default(),
            preserve_remote_originals: false,
            conflict_preference: Default::default(),
            fingerprints: Default::default(),
            local_snapshot: None,
            changed_paths: Default::default(),
            scan_timing: None,
            _lock: lock,
            progress: Default::default(),
            retries: Default::default(),
        };
        runner.verify_root()?;
        Ok(runner)
    }
    pub fn set_name_policy_source(&mut self, source: crate::name_experiment::NamePolicySource) {
        self.name_snapshot = source.current().snapshot;
        self.name_policy = source;
    }
    pub fn set_conflict_preference(&mut self, preference: crate::model::ConflictPreference) {
        self.conflict_preference = preference;
    }

    pub(crate) fn set_log_sink(&mut self, id: u32, task: String, sender: std::sync::mpsc::Sender<crate::model::LogEntry>) {
        self.log_sink = Some((id, task, sender));
    }

    pub fn set_preserve_remote_originals(&mut self, enabled: bool) {
        self.preserve_remote_originals = enabled;
    }
    pub(crate) fn set_progress(&mut self, progress: super::progress::SharedTracker) {
        self.progress = progress;
    }
    /// Prepare the ordinary ledger from an Exported mode-transition record.
    /// Verifies the frozen manifest digest/root/generation, archives the old
    /// ledger and its reference set, rewrites only proven placeholder paths,
    /// preserves both readable copies for exported paths that differ, and
    /// writes the new ledger carrying the generation id before marking
    /// Ordinary. Any ambiguous path stops the migration without writing.
    /// H-8: in UploadOnly mode, a real Upload whose remote ancestors were
    /// removed gets shallow-first MkdirRemote operations for the missing
    /// directories. Existing remote entries must be directories (confirmed by
    /// this round's scan); a file or other type blocks that upload with a report.
    fn ensure_upload_only_parents(
        &mut self,
        operations: &mut Vec<Operation>,
        remote: &BTreeMap<String, RemoteEntry>,
        report: &mut Report,
    ) {
        let uploads: Vec<String> = operations.iter().filter_map(|op| match op {
            Operation::Upload(p) => Some(p.clone()), _ => None,
        }).collect();
        if uploads.is_empty() { return; }
        let mut planned: BTreeSet<String> = operations.iter().filter_map(|op| match op {
            Operation::MkdirRemote(p) => Some(p.clone()), _ => None,
        }).collect();
        let mut blocked = BTreeSet::new();
        for p in uploads {
            let parts: Vec<&str> = p.split('/').collect();
            let mut bad_parent = None;
            for depth in 1..parts.len() {
                let parent = parts[..depth].join("/");
                if let Some(entry) = remote.get(&parent) {
                    if entry.is_dir { continue; }
                    bad_parent = Some(parent);
                    break;
                }
                if planned.contains(&parent) { continue; }
                // The parent is missing remotely. Replace a planned Accept for
                // that unchanged local directory, or add MkdirRemote if no
                // operation covers the path yet.
                let existing = operations.iter().position(|op| matches!(op, Operation::Accept(q) if *q == parent));
                if let Some(index) = existing {
                    operations.remove(index);
                } else if operations.iter().any(|op| match op {
                    Operation::Upload(q) | Operation::Download(q) | Operation::DeleteLocal(q)
                    | Operation::DeleteRemote(q) | Operation::MkdirLocal(q) | Operation::MkdirRemote(q)
                    | Operation::Conflict(q) | Operation::Accept(q) => *q == parent,
                }) {
                    bad_parent = Some(parent);
                    break;
                }
                planned.insert(parent.clone());
                operations.push(Operation::MkdirRemote(parent));
            }
            if let Some(parent) = bad_parent {
                blocked.insert(p.clone());
                report.failed += 1;
                report.record_error(&p, format!("{p}：上级路径不是目录或无法创建（{parent}），跳过上传"));
            }
        }
        if !blocked.is_empty() {
            operations.retain(|op| !matches!(op, Operation::Upload(p) if blocked.contains(p)));
        }
    }

    fn apply_transition_migration(&mut self, remote: &mut dyn RemoteFs) -> Result<(), String> {
        use super::mode_transition::{self as mt, Phase, PreviousLedger};
        let Some(mut record) = self.pending_transition.clone() else { return Ok(()); };
        if record.identity != self.identity || record.root != self.root {
            return Err("模式交接记录与本任务的身份或根目录不符".into());
        }
        if record.exported_root != Some(self.root_identity) {
            return Err("模式交接记录的导出根身份与当前根不符，已保留原状态".into());
        }
        let cache = self.state.join("cache");
        let manifest_path = cache.join("manifest.json");
        let manifest_bytes = std::fs::read(&manifest_path)
            .map_err(|e| format!("读取按需清单失败，模式交接未完成：{e}"))?;
        if record.manifest_digest.as_deref() != Some(digest(&manifest_bytes).as_str()) {
            return Err("按需清单摘要与导出证明不一致，已停止迁移".into());
        }
        let manifest: serde_json::Value = serde_json::from_slice(&manifest_bytes)
            .map_err(|e| format!("按需清单损坏，模式交接未完成：{e}"))?;
        if manifest.get("transition_id").and_then(|v| v.as_str()) != Some(record.id.as_str()) {
            return Err("按需清单的代次与交接记录不符，已停止迁移".into());
        }
        // FinishMarker: a validated ledger already carries this generation.
        if record.phase == Phase::PreparingOrdinary && self.transition_id.as_deref() == Some(record.id.as_str()) {
            record.phase = Phase::Ordinary;
            record.save(&self.state)?;
            self.pending_transition = None;
            return Ok(());
        }
        if record.phase != Phase::Exported && record.phase != Phase::PreparingOrdinary {
            return Err(format!("当前交接阶段 {:?} 不允许准备普通账本", record.phase));
        }
        // Complete local and remote scans for this migration.
        let (local, _excluded) = self.local_scan()?;
        let remote_tree = remote.scan_all()?;
        self.verify_root()?;
        if record.phase == Phase::Exported {
            let previous = mt::archive_previous_ledger(&self.state, &record.id)?;
            let references = serde_json::json!({
                "basis_refs": self.basis_refs,
                "baseline_keys": self.baseline.keys().collect::<Vec<_>>(),
                "metadata_keys": self.metadata.keys().collect::<Vec<_>>(),
                "local_ids": self.baseline_ids.keys().collect::<Vec<_>>(),
            });
            mt::archive_references(&self.state, &record.id, &references)?;
            record.previous_ledger = previous;
            record.phase = Phase::PreparingOrdinary;
            record.save(&self.state)?;
        } else {
            // Resuming PreparingOrdinary: the on-disk ledger may only be the
            // expected original one (or legitimately missing) to redo.
            let current = std::fs::read(self.state.join("ledger.json")).ok().map(|b| digest(&b));
            let expected = match &record.previous_ledger {
                PreviousLedger::Saved { digest } => Some(digest.clone()),
                PreviousLedger::Absent => None,
                PreviousLedger::Unchecked => return Err("旧账本状态未核实，拒绝准备普通账本".into()),
            };
            if current != expected {
                return Err("当前普通账本与交接记录不符，拒绝覆盖已有账本".into());
            }
        }
        // Classify every manifest node and baseline path from complete scans.
        let export_hashes: BTreeMap<String, String> = manifest.get("export_hashes")
            .and_then(|v| v.as_object())
            .map(|m| m.iter().filter_map(|(k, v)| v.as_str().map(|h| (k.clone(), h.to_owned()))).collect())
            .unwrap_or_default();
        let mut nodes: Vec<(String, bool, bool, bool)> = Vec::new(); // path, is_dir, cached, dirty
        if let Some(map) = manifest.get("nodes").and_then(|v| v.as_object()) {
            for node in map.values() {
                if node.get("deleted").and_then(|d| d.as_bool()) == Some(true) { continue; }
                let Some(path) = node.get("path").and_then(|p| p.as_str()) else { continue; };
                let is_dir = node.get("is_dir").and_then(|d| d.as_bool()) == Some(true);
                let cached = node.get("cached").and_then(|d| d.as_bool()) == Some(true);
                let dirty = node.get("dirty").and_then(|d| d.as_bool()) == Some(true);
                nodes.push((path.to_owned(), is_dir, cached, dirty));
            }
        }
        let node_paths: BTreeSet<String> = nodes.iter().map(|(p, ..)| p.clone()).collect();
        let mut remove_stale: BTreeSet<String> = BTreeSet::new();
        let mut accepted: BTreeMap<String, (Stamp, RemoteEntry)> = BTreeMap::new();
        let mut conflicts: Vec<(String, Stamp, RemoteEntry)> = Vec::new();
        let mut blocked: Vec<String> = Vec::new();
        for (path, is_dir, cached, dirty) in &nodes {
            let path = path.as_str();
            let exported = *is_dir || export_hashes.contains_key(path);
            if !exported {
                // Unexported clean placeholder: local missing, remote still
                // present with verifiable identity -> drop stale baseline.
                let remote_ok = remote_tree.get(path).is_some_and(|entry| {
                    entry.is_dir || entry.server_revision.is_some() || entry.content_hash.is_some()
                        || !entry.fingerprint.is_empty()
                });
                if !*cached && !*dirty && !local.contains_key(path) && remote_ok {
                    remove_stale.insert(path.to_owned());
                } else {
                    blocked.push(path.to_owned());
                }
                continue;
            }
            match (local.get(path), remote_tree.get(path)) {
                (Some(l), Some(r)) => {
                    if *is_dir || *l == remote_stamp(r) {
                        accepted.insert(path.to_owned(), (l.clone(), r.clone()));
                    } else {
                        conflicts.push((path.to_owned(), l.clone(), r.clone()));
                    }
                }
                (None, None) => blocked.push(format!("{path}（导出后双方均消失）")),
                (Some(_), None) => blocked.push(format!("{path}（导出后远端消失或改型）")),
                (None, Some(_)) => blocked.push(format!("{path}（导出后本地消失或改型）")),
            }
        }
        for path in self.baseline.keys() {
            if !node_paths.contains(path) { blocked.push(path.clone()); }
        }
        if !blocked.is_empty() {
            blocked.sort();
            return Err(format!("模式迁移存在无法确认的路径，已停止（保留原状态）：{}", blocked.join(", ")));
        }
        // Preserve both readable copies for exported paths that differ before
        // any conflict preference could overwrite one side.
        let mut copies = Vec::new();
        for (path, local_stamp, remote_entry) in &conflicts {
            let local_copy = self.root.join(path);
            let local_hash = digest_file(&local_copy)?;
            let (download, _) = verified_download(remote, remote_entry,
                self.basis_path(path).is_file().then(|| self.basis_path(path)).as_deref(),
                &self.state.join("basis"))?;
            let remote_hash = digest_file(&download)?;
            if digest_file(&local_copy)? != local_hash {
                return Err(format!("{path}：本地冲突副本哈希核验失败，已停止迁移"));
            }
            let dir = mt::backup_dir(&self.state, &record.id)?.join("conflicts");
            std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
            let name = format!("{}-{}", &local_hash[..16.min(local_hash.len())], path.replace('/', "_"));
            let local_target = dir.join(format!("{name}.local"));
            let remote_target = dir.join(format!("{name}.remote"));
            std::fs::copy(&local_copy, &local_target).map_err(io)?;
            std::fs::copy(&download, &remote_target).map_err(io)?;
            if digest_file(&local_target)? != local_hash || digest_file(&remote_target)? != remote_hash {
                return Err(format!("{path}：冲突副本落盘核验失败，已停止迁移"));
            }
            copies.push(serde_json::json!({
                "path": path, "local_digest": local_hash, "remote_digest": remote_hash,
                "local_size": local_stamp.size, "remote_revision": remote_entry.server_revision,
            }));
        }
        if !copies.is_empty() {
            let bytes = serde_json::to_vec_pretty(&serde_json::json!({ "copies": copies }))
                .map_err(|e| e.to_string())?;
            mt::write_backup_file(&self.state, &record.id, "conflicts.json", &bytes)?;
        }
        // Rewrite only proven paths: accepted entries are re-baselined,
        // proven placeholders lose their stale baseline/metadata/ids/
        // basis references, and everything else in the ledger is kept.
        let mut baseline = self.baseline.clone();
        for path in &remove_stale {
            baseline.remove(path);
            self.metadata.remove(path);
            self.baseline_ids.remove(path);
            self.basis_refs.remove(path);
        }
        for (path, (local_stamp, remote_entry)) in &accepted {
            let pair = baseline.entry(path.clone()).or_default();
            pair.local = Some(local_stamp.clone());
            pair.remote = Some(remote_stamp(remote_entry));
            pair.remote_revision = remote_entry.server_revision;
            pair.remote_content_hash = remote_entry.content_hash.clone();
        }
        self.baseline = baseline;
        self.transition_id = Some(record.id.clone());
        self.save()?;
        record.phase = Phase::Ordinary;
        record.save(&self.state)?;
        self.pending_transition = None;
        Ok(())
    }

    fn save(&self) -> Result<(), String> {
        let s = Stored {
            identity: self.identity.clone(),
            local_root: self.root.clone(),
            transition_id: self.transition_id.clone(),
            baseline: self.baseline.clone(),
            metadata: self.metadata.clone(),
            basis_refs: self.basis_refs.clone(),
            ordinary_rename_exceptions: self.ordinary_rename_exceptions.clone(),
            pending_copies: self.pending_copies.clone(),
            name_issues: self.name_issues.clone(),
            local_ids: self.baseline_ids.clone(),
            pending_renames: self.pending_renames.clone(),
            blocked_moves: self.blocked_moves.clone(),
            completed_receipts: self.completed_receipts.iter().map(|(from, receipt)| (from.clone(), StoredReceipt::Current(receipt.clone()))).collect(),
            completed_receipt_tokens: BTreeMap::new(),
            observed_local_names: self.observed_local_names.clone(),
            observed_remote_names: self.observed_remote_names.clone(),
            ambiguous_names: self.ambiguous_names.clone(),
            resolved_absent_names: self.resolved_absent_names.clone(),
        };
        if self.ledger_uncertain.get() {
            return Err("基准保存状态待核实，请重新打开任务".into());
        }
        if self.baseline.values().any(|pair| pair.remote_revision.is_some()) {
            backup_before_revisions(&self.state.join("ledger.json"), &self.state.join("ledger-before-revisions.json"))?;
        }
        if self.baseline.values().any(|pair| pair.remote_content_hash.is_some()) {
            backup_before_revisions(&self.state.join("ledger.json"), &self.state.join("ledger-before-native-content.json"))?;
        }
        if !self.metadata.is_empty() {
            backup_before_revisions(&self.state.join("ledger.json"), &self.state.join("ledger-before-metadata.json"))?;
        }
        let bytes = serde_json::to_vec_pretty(&s).map_err(|error| error.to_string())?;
        let temp = stage_in(&self.state)?;
        File::create(&temp).and_then(|mut file| {
            file.write_all(&bytes)?;
            file.sync_all()
        }).map_err(io)?;
        temp.persist(self.state.join("ledger.json")).map_err(|error| io(error.error))?;
        if let Err(error) = self.sync_ledger_directory() {
            self.ledger_uncertain.set(true);
            return Err(format!("基准已替换，持久保存结果待核实：{error}"));
        }
        Ok(())
    }

    fn sync_ledger_directory(&self) -> Result<(), String> {
        #[cfg(test)]
        if LEDGER_SYNC_FAULT.with(|flag| flag.replace(false)) {
            return Err("注入基准父目录同步失败".into());
        }
        File::open(&self.state).and_then(|dir| dir.sync_all()).map_err(io)
    }

    fn check_ledger_durability(&self) -> Result<(), String> {
        if self.ledger_uncertain.get() {
            return Err("基准保存状态待核实，请重新打开任务".into());
        }
        if !self.completed_receipts.is_empty() { self.sync_ledger_directory()?; }
        Ok(())
    }

    pub(crate) fn root_identity(path: &Path) -> Result<(u64, u64), String> {
        let meta = fs::symlink_metadata(path).map_err(io)?;
        if !meta.is_dir() {
            return Err("本地同步根必须是普通目录".into());
        }
        Ok((meta.dev(), meta.ino()))
    }

    fn verify_root(&self) -> Result<(), String> {
        if Self::root_identity(&self.root)? != self.root_identity {
            return Err("本地同步根目录已被移动或替换".into());
        }
        Ok(())
    }

    fn path(&self, p: &str) -> Result<PathBuf, String> {
        self.verify_root()?;
        if !valid_relative(p) {
            return Err("本地路径必须在同步根内".into());
        }
        let path = self.root.join(p);
        let mut check = self.root.clone();
        for part in p.split('/') {
            check.push(part);
            if let Ok(m) = std::fs::symlink_metadata(&check) {
                if m.file_type().is_symlink() {
                    return Err("路径包含符号链接".into());
                }
            }
        }
        Ok(path)
    }
    fn local_scan(&mut self) -> Result<(BTreeMap<String, Stamp>, Vec<String>), String> {
        self.verify_root()?;
        let mut out = BTreeMap::new();
        let mut excluded = Vec::new();
        // Complete the walk and the final root check with a temporary name
        // index; a failed scan must never publish a partial index.
        let mut names = BTreeMap::new();
        local_walk(
            &self.root,
            &self.root,
            &self.filter,
            &mut out,
            &mut excluded,
            &mut self.fingerprints,
            &mut names,
        )?;
        self.fingerprints.retain(|p, _| out.contains_key(p));
        self.verify_root()?;
        self.local_names = names;
        self.local_snapshot = Some((out.clone(), excluded.clone()));
        Ok((out, excluded))
    }

    /// A file edit can reuse the last complete local tree. Structural changes
    /// and filtered parents must be classified by the normal recursive walk.
    fn scan_changed(&mut self) -> Result<(BTreeMap<String, Stamp>, Vec<String>), String> {
        let changes = std::mem::take(&mut self.changed_paths);
        if changes.is_empty() {
            return self.local_scan();
        }
        let Some((mut tree, mut excluded)) = self.local_snapshot.take() else {
            return self.local_scan();
        };
        for relative in changes {
            crate::traffic::checkpoint().map_err(io)?;
            let Some(name) = relative.to_str() else {
                return self.local_scan();
            };
            if !valid_relative(name) {
                return self.local_scan();
            }
            let path = self.path(name)?;
            if tree.get(name).is_some_and(|s| s.directory)
                || relative
                    .parent()
                    .and_then(Path::to_str)
                    .is_some_and(|p| !p.is_empty() && !tree.get(p).is_some_and(|s| s.directory))
            {
                return self.local_scan();
            }
            let meta = match fs::symlink_metadata(&path) {
                Ok(m) if m.is_file() => m,
                Ok(_) => return self.local_scan(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    tree.remove(name);
                    self.local_names.remove(name);
                    excluded.retain(|p| p != name);
                    continue;
                }
                Err(e) => return Err(io(e)),
            };
            excluded.retain(|p| p != name);
            self.local_names.insert(name.to_owned(), false);
            if self.filter.exclude(name, Some(meta.len())).is_some() {
                excluded.push(name.to_owned());
                tree.remove(name);
                continue;
            }
            let key = file_key(&meta);
            let stamp = file_stamp(&path)?.ok_or("扫描期间本地文件消失")?;
            if file_key(&fs::symlink_metadata(&path).map_err(io)?) != key {
                return Err("扫描期间本地文件改变".into());
            }
            self.fingerprints
                .insert(name.to_owned(), (key, stamp.clone()));
            tree.insert(name.to_owned(), stamp);
        }
        self.local_snapshot = Some((tree.clone(), excluded.clone()));
        Ok((tree, excluded))
    }
    pub fn invalidate(&mut self, changes: &crate::watch::Changes) {
        self.rename_pairs.extend(changes.renames.iter().cloned());
        if self.rename_pairs.len() > 2048 {
            self.rename_pairs.clear();
        }
        if changes.full {
            self.retries.clear();
            self.fingerprints.clear();
            self.local_snapshot = None;
            self.changed_paths.clear();
        } else {
            self.changed_paths.extend(changes.paths.iter().cloned());
            for p in &changes.paths {
                if let Some(p) = p.to_str() {
                    self.retries.changed(p);
                    self.fingerprints.remove(p);
                }
            }
        }
    }
    fn basis_path(&self, p: &str) -> PathBuf {
        self.basis.resolve(&self.basis_refs, p)
    }

    fn update_basis(&mut self, path: &str, body: TempPath) -> Result<(), String> {
        let key = self.basis.new_key()?;
        publish(body, &self.basis.path(&key), false)?;
        // Register the freshly written object as a collection candidate; it is
        // only handled after a confirmed save (and retained while referenced).
        self.obsolete_basis.insert(key.clone());
        if let Some(old) = self.basis_refs.insert(path.to_owned(), key) {
            self.obsolete_basis.insert(old);
        }
        Ok(())
    }

    fn collect_obsolete_basis(&mut self) -> Result<(), String> {
        if !self.pending_renames.is_empty() || !self.completed_receipts.is_empty() || self.ledger_uncertain.get() {
            return Ok(());
        }
        let saved = self.basis_refs.values().cloned().collect();
        self.basis.retain_saved_references(&saved, &self.obsolete_basis)?;
        self.obsolete_basis.clear();
        Ok(())
    }

    /// Gather every live basis key from the current ledger and its archived
    /// copies. Returns None when any readable reference set is damaged so the
    /// sweep is skipped entirely.
    fn live_basis_keys(&self) -> Option<BTreeSet<CacheKey>> {
        fn read_refs(path: &Path, live: &mut BTreeSet<CacheKey>) -> Option<()> {
            match std::fs::read(path) {
                Ok(bytes) => {
                    let value: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
                    if let Some(refs) = value.get("basis_refs") {
                        let map = refs.as_object()?;
                        for key in map.values() {
                            let key = key.as_str()?;
                            live.insert(CacheKey::parse(key.to_owned()).ok()?);
                        }
                    }
                    Some(())
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(()),
                Err(_) => None,
            }
        }
        let mut live: BTreeSet<CacheKey> = self.basis_refs.values().cloned().collect();
        read_refs(&self.state.join("ledger.json"), &mut live)?;
        // Archived ledgers kept by mode transitions.
        let backups = self.state.join("mode-backups");
        match std::fs::read_dir(&backups) {
            Ok(entries) => {
                for entry in entries {
                    let entry = entry.ok()?;
                    let dir = entry.path();
                    if !dir.is_dir() { continue; }
                    read_refs(&dir.join("ledger.json"), &mut live)?;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
        // Pending renames and completed receipts may still reference the
        // basis of their source/target paths.
        for path in self.pending_renames.keys().map(String::as_str)
            .chain(self.pending_renames.values().flat_map(|r| [r.from.as_str(), r.to.as_str()].into_iter()))
            .chain(self.completed_receipts.keys().map(String::as_str))
        {
            if let Some(key) = self.basis_refs.get(path) { live.insert(key.clone()); }
        }
        // Revision/metadata/migration backups kept beside the ledger.
        if let Ok(entries) = std::fs::read_dir(&self.state) {
            for entry in entries {
                let entry = entry.ok()?;
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue; };
                if name.starts_with("ledger-before-") && name.ends_with(".json") {
                    read_refs(&entry.path(), &mut live)?;
                }
            }
        } else {
            return None;
        }
        Some(live)
    }

    fn sweep_basis_objects(&mut self) -> Result<(), String> {
        if self.ledger_uncertain.get() { return Ok(()); }
        let Some(live) = self.live_basis_keys() else { return Ok(()); };
        self.basis.sweep_unreferenced(&live)?;
        Ok(())
    }

    fn ensure_local(&self, p: &str, expected: Option<&Stamp>) -> Result<(), String> {
        self.check_local_names(p)?;
        if file_stamp(&self.path(p)?)?.as_ref() != expected {
            return Err("本地文件在扫描后改变；保留后重试".into());
        }
        Ok(())
    }
    /// Only reuse a fingerprint for the exact file observed by the scan.
    /// Check after the network round-trip and touch the open inode, never a
    /// replacement path. Do not cache old bytes under the new ctime.
    fn download_time(&mut self, path: &str, stamp: &Stamp, seconds: u64) -> Result<FileKey, String> {
        use std::os::unix::fs::OpenOptionsExt;
        self.check_local_names(path)?;
        let file = fs::OpenOptions::new().read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(self.path(path)?).map_err(io)?;
        let before = file.metadata().map_err(io)?;
        if !before.is_file() || !self.fingerprints.get(path)
            .is_some_and(|(key, observed)| *key == file_key(&before) && observed == stamp)
        {
            return Err("元数据下载期间本地文件改变，保留后重试".into());
        }
        let time = std::time::UNIX_EPOCH.checked_add(std::time::Duration::from_secs(seconds))
            .ok_or("远端修改时间超出范围")?;
        file.set_modified(time).map_err(io)?;
        self.fingerprints.remove(path);
        self.local_snapshot = None;
        let after = file.metadata().map_err(io)?;
        if after.len() != before.len() || after.modified().map_err(io)? != time {
            return Err("本地修改时间写入后核验失败".into());
        }
        Ok(file_key(&after))
    }
    fn local_id(&self, p: &str) -> Result<Option<LocalIdentity>, String> {
        match fs::symlink_metadata(self.path(p)?) {
            Ok(meta) => Ok(Some(LocalIdentity {
                device: meta.dev(),
                inode: meta.ino(),
                created: meta
                    .created()
                    .ok()
                    .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|time| (time.as_secs(), time.subsec_nanos())),
                changed: (meta.ctime(), meta.ctime_nsec()),
            })),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(io(e)),
        }
    }
    fn rename_blocked(&self, p: &str) -> bool {
        self.pending_renames.values().any(|rename| {
            path_within(p, &rename.from) || path_within(p, &rename.to)
                || path_within(p, &format!("{}.x17895_SYNC.tmp", rename.from))
        }) || self.completed_receipts.values().any(|receipt| {
            [&receipt.from, &receipt.to]
                .iter()
                .any(|root| p == root.as_str() || p.starts_with(&format!("{root}/")))
        }) || self.blocked_moves.values().any(|blocked| {
            path_within(p, &blocked.from) || blocked.targets.keys().any(|target| path_within(p, target))
        })
    }

    fn move_blocks_ancestor(&self, path: &str) -> bool {
        let below = |child: &str| child != path && path_within(child, path);
        self.pending_renames.values()
            .any(|pending| below(&pending.from) || below(&pending.to))
            || self.completed_receipts.values().any(|receipt|
                below(&receipt.from) || below(&receipt.to))
            || self.blocked_moves.values().any(|blocked| below(&blocked.from)
                || blocked.targets.keys().any(|target| below(target)))
    }

    fn directory_id(&self, path: &str) -> Result<Option<LocalIdentity>, String> {
        let path = if path.is_empty() { self.root.clone() } else { self.path(path)? };
        let meta = match fs::symlink_metadata(path) {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(io(error)),
        };
        if !meta.is_dir() { return Err("移动父路径不是普通目录".into()); }
        Ok(Some(LocalIdentity {
            device: meta.dev(), inode: meta.ino(),
            created: meta.created().ok().and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|time| (time.as_secs(), time.subsec_nanos())),
            changed: (meta.ctime(), meta.ctime_nsec()),
        }))
    }

    fn move_parents(&self, from: &str, to: &str) -> Result<BTreeMap<String, Option<LocalIdentity>>, String> {
        let mut parents = BTreeMap::from([(String::new(), self.directory_id("")?)]);
        for path in [from, to] {
            for (at, _) in path.match_indices('/') {
                let parent = &path[..at];
                let id = self.directory_id(parent)?;
                if path == to && id.is_none() { return Err("本地移动目标父目录不存在".into()); }
                parents.insert(parent.into(), id);
            }
        }
        Ok(parents)
    }

    fn verify_move_parents(&self, intent: &PendingRename) -> Result<(), String> {
        if intent.kind != Some(RenameKind::NativeMove) { return Ok(()); }
        let parents = self.move_parents(&intent.from, &intent.to)?;
        if !intent.local_parents.keys().eq(parents.keys()) { return Err("移动缺少持久父目录身份".into()); }
        for (path, expected) in &intent.local_parents {
            let current = parents[path];
            let matches = match (expected, current) {
                (None, None) => true,
                (Some(expected), Some(current)) => expected.device == current.device && expected.inode == current.inode
                    && expected.created.is_none_or(|created| current.created == Some(created)),
                _ => false,
            };
            if !matches { return Err(format!("移动父目录已被删除或替换：{path}")); }
        }
        Ok(())
    }

    fn native_move_candidates(&self, local: &BTreeMap<String, Stamp>) -> Result<BTreeMap<String, BTreeSet<String>>, String> {
        if !self.baseline.iter().any(|(path, pair)| pair.local.is_some() && pair.remote.is_some() && !local.contains_key(path)) {
            return Ok(BTreeMap::new());
        }
        type ObjectKey = (u64, u64, (u64, u32));
        let key = |id: &LocalIdentity| id.created.map(|created| (id.device, id.inode, created));
        let mut identities = BTreeMap::<ObjectKey, Vec<&str>>::new();
        let mut baselines = BTreeMap::<ObjectKey, usize>::new();
        for (path, id) in &self.baseline_ids {
            if self.baseline.get(path).is_some_and(|pair| pair.local.is_some() && pair.remote.is_some()) {
                if let Some(key) = key(id) { *baselines.entry(key).or_default() += 1; }
            }
        }
        for path in local.keys().filter(|path| valid_relative(path)) {
            if let Some(key) = self.local_id(path)?.as_ref().and_then(key) {
                identities.entry(key).or_default().push(path);
            }
        }
        let mut explicit = BTreeMap::<String, BTreeSet<String>>::new();
        for (from, to) in &self.rename_pairs {
            let (Some(from), Some(to)) = (from.to_str(), to.to_str()) else { continue; };
            if valid_relative(from) && valid_relative(to) && from != to
                && !case_only_rename(from, to) && self.local_id(to)?.is_some() {
                explicit.entry(from.into()).or_default().insert(to.into());
            }
        }
        let pairs = self.rename_pairs.iter().cloned().collect();
        let mut found = BTreeMap::new();
        for (from, pair) in &self.baseline {
            if !valid_relative(from) || local.contains_key(from) || pair.local.is_none() || pair.remote.is_none()
                || self.pending_renames.contains_key(from) || self.blocked_moves.contains_key(from)
                || self.ordinary_rename_exceptions.contains(from) {
                continue;
            }
            let mut targets = explicit.remove(from).unwrap_or_default();
            let mut verified = BTreeSet::new();
            for to in targets {
                if self.identity_allows_rename(from, &to, &pairs)? { verified.insert(to); }
            }
            targets = verified;
            if let Some(key) = self.baseline_ids.get(from).and_then(key) {
                if baselines.get(&key) == Some(&1) {
                    if let Some(paths) = identities.get(&key) {
                        for &path in paths {
                            if from != path && (paths.len() > 1 || !case_only_rename(from, path)) {
                                targets.insert(path.into());
                            }
                        }
                    }
                }
            }
            if !targets.is_empty() { found.insert(from.clone(), targets); }
        }
        // A child follows its directory, including a case-only directory
        // rename whose own admission is controlled by the experiment.
        found.retain(|from, targets| {
            !from.match_indices('/').any(|(at, _)| {
                let parent = &from[..at];
                !local.contains_key(parent) && targets.iter().all(|to| {
                    to.strip_suffix(&from[at..]).is_some_and(|new_parent| case_only_rename(parent, new_parent))
                })
            })
        });
        Ok(found)
    }
    fn legacy_name_blocked(&self, path: &str) -> bool {
        let contains = |root: &str, p: &str| p == root || p.starts_with(&(root.to_owned() + "/"));
        let protected = |root: &str| {
            self.baseline.iter().any(|(p, pair)| contains(root, p) && (pair.local.is_some() || pair.remote.is_some()))
                || self.pending_copies.keys().any(|p| contains(root, p))
        };
        self.rename_blocked(path)
            || self.ambiguous_names.keys().any(|root| contains(root, path) && protected(root))
            || self.name_issues.iter().any(|(root, issue)| contains(root, path)
                && self.name_issues.iter().any(|(member, detail)| detail == issue && protected(member)))
    }
    fn name_index(&mut self, remote: &BTreeMap<String, RemoteEntry>) -> Result<NameIndex, String> {
        let mut actual: BTreeMap<_, _> = self.local_names.clone();
        actual.extend(remote.iter().map(|(p, e)| (p.clone(), e.is_dir)));
        let mut remote_names: BTreeSet<_> = remote.keys().cloned().collect();
        for p in remote.keys() {
            for (at, _) in p.match_indices('/') {
                let parent = p[..at].to_owned();
                remote_names.insert(parent.clone());
                actual.entry(parent).or_insert(true);
            }
        }
        let current_local: BTreeSet<_> = self.local_names.keys().cloned().collect();
        let mut groups: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
        for p in actual.keys() {
            let (parent, name) = p.rsplit_once('/').unwrap_or(("", p));
            groups
                .entry((parent.into(), compatible_key(name)))
                .or_default()
                .push(p.clone());
        }
        let mut ambiguous = BTreeMap::new();
        let mut resolved = self.resolved_absent_names.clone();
        resolved.retain(|p| {
            !actual.contains_key(p)
                && self
                    .baseline
                    .get(p)
                    .is_some_and(|b| b.local.is_some() || b.remote.is_some())
        });
        for (old, pair) in &self.baseline {
            if actual.contains_key(old) || (pair.local.is_none() && pair.remote.is_none()) {
                continue;
            }
            let (parent, name) = old.rsplit_once('/').unwrap_or(("", old));
            let Some(aliases) = groups.get(&(parent.into(), compatible_key(name))) else {
                continue;
            };
            if resolved
                .iter()
                .any(|p| old == p || old.starts_with(&format!("{p}/")))
            {
                continue;
            }
            let known_distinct = !self.ambiguous_names.contains_key(old)
                && aliases.iter().any(|new| {
                    (self.observed_local_names.contains(old)
                        && self.observed_local_names.contains(new))
                        || (self.observed_remote_names.contains(old)
                            && self.observed_remote_names.contains(new))
                });
            if known_distinct {
                resolved.insert(old.clone());
            } else {
                ambiguous.insert(
                    old.clone(),
                    pair.local
                        .as_ref()
                        .or(pair.remote.as_ref())
                        .is_some_and(|s| s.directory),
                );
            }
        }
        let changed = ambiguous != self.ambiguous_names
            || resolved != self.resolved_absent_names
            || current_local != self.observed_local_names
            || remote_names != self.observed_remote_names;
        self.ambiguous_names = ambiguous;
        self.resolved_absent_names = resolved;
        self.observed_local_names = current_local;
        self.observed_remote_names = remote_names;
        if changed {
            self.save()?;
        }
        Ok(NameIndex::new(actual.into_iter().chain(
            self.ambiguous_names.iter().map(|(p, d)| (p.clone(), *d)),
        )))
    }
    fn identity_allows_rename(
        &self,
        from: &str,
        to: &str,
        pairs: &BTreeSet<(PathBuf, PathBuf)>,
    ) -> Result<bool, String> {
        let Some(id) = self.local_id(to)? else {
            return Ok(false);
        };
        if let Some(old) = self
            .baseline_ids
            .get(from)
            .filter(|old| old.created.is_some())
        {
            return Ok(old.same_object(id));
        }
        Ok(pairs.contains(&(PathBuf::from(from), PathBuf::from(to))))
    }
    fn rename_scan_mappings(
        &self,
        local: &BTreeMap<String, Stamp>,
        candidates: Option<&RenameCandidates>,
        moves: &BTreeMap<String, BTreeSet<String>>,
    ) -> Result<BTreeMap<String, String>, String> {
        let mut mappings: BTreeMap<_, _> = self
            .pending_renames
            .values()
            .filter(|p| !self.ordinary_rename_exceptions.contains(&p.from))
            .map(|p| (p.from.clone(), p.to.clone()))
            .collect();
        mappings.extend(self.completed_receipts.values().map(|receipt| (receipt.from.clone(), receipt.to.clone())));
        for (from, blocked) in &self.blocked_moves {
            if let Some(to) = blocked.targets.keys().next() { mappings.insert(from.clone(), to.clone()); }
        }
        if self.mode == Mode::DownloadOnly || self.preserve_remote_originals {
            return Ok(mappings);
        }
        for (from, targets) in moves {
            if let Some(to) = targets.first() { mappings.insert(from.clone(), to.clone()); }
        }
        if !self.name_snapshot.enabled { return Ok(mappings); }
        let Some(candidates) = candidates else { return Ok(mappings); };
        let names = NameIndex::new(self.local_names.iter().map(|(p, d)| (p.clone(), *d)));
        let pairs: BTreeSet<_> = self.rename_pairs.iter().cloned().collect();
        for (from, pair) in &self.baseline {
            if local.contains_key(from) || self.ordinary_rename_exceptions.contains(from)
                || pair.local.is_none() || pair.remote.is_none()
            {
                continue;
            }
            if let Some(to) = candidates.unique_for(from) {
                let stamp = &local[to];
                if valid_relative(to)
                    && case_only_rename(from, to)
                    && !names.blocked(to)
                    && pair
                        .local
                        .as_ref()
                        .is_some_and(|old| old.directory == stamp.directory)
                    && self.identity_allows_rename(from, to, &pairs)?
                {
                    mappings.insert(from.clone(), to.to_owned());
                }
            }
        }
        Ok(mappings)
    }
    fn scan_for_renames(
        &self,
        remote: &mut dyn RemoteFs,
        mappings: &BTreeMap<String, String>,
        force_complete: bool,
    ) -> Result<BTreeMap<String, RemoteEntry>, String> {
        if mappings.is_empty() {
            // Ordinary rounds can use the durable event feed. A deletion
            // approval must still be evaluated against a fresh complete scan.
            return if force_complete { remote.scan_all() } else { remote.scan() };
        }
        let roots: std::collections::BTreeSet<_> = mappings
            .iter()
            .flat_map(|(a, b)| [a.clone(), b.clone()])
            .collect();
        let mut tree = remote.scan_for_rename(&roots.into_iter().collect::<Vec<_>>())?;
        let mut mapped = BTreeMap::new();
        for (from, to) in mappings {
            mapped.insert(from.as_str(), (from.as_str(), to.as_str()));
            mapped.insert(to.as_str(), (from.as_str(), to.as_str()));
        }
        for (path, raw) in &mut tree {
            if raw.is_dir || !raw.fingerprint.starts_with("rsync-") {
                continue;
            }
            let mapping = std::iter::once(path.len()).chain(path.match_indices('/').map(|(at, _)| at))
                .find_map(|len| mapped.get(&path[..len]).map(|(from, to)| (len, *from, *to)));
            let Some((prefix, from, to)) = mapping else {
                continue;
            };
            let source = format!("{from}{}", &path[prefix..]);
            let local_target = format!("{to}{}", &path[prefix..]);
            let source = if self.baseline.contains_key(&source) {
                source
            } else {
                path.clone()
            };
            let Some(expected) = self
                .baseline
                .get(&source)
                .and_then(|pair| pair.remote.as_ref())
            else {
                continue;
            };
            if expected.directory || expected.fingerprint.starts_with("rsync-") {
                continue;
            }
            if raw.size == expected.size
                && raw.fingerprint.strip_prefix("rsync-1024-")
                    == Some(expected.fingerprint.as_str())
            {
                // Ordinary canonical fingerprints use the same 1024-byte
                // signature digest; this verifies bytes, never object identity.
                remote.remember_verified_signature(path, raw, &expected.fingerprint)?;
                raw.fingerprint = expected.fingerprint.clone();
                continue;
            }
            let basis = self.basis_path(&source);
            let unbound = basis.file_name().and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("unbound-"));
            if !basis.is_file() && valid_relative(&local_target) {
                let target = self.path(&local_target)?;
                let mut candidate = None;
                if file_stamp(&target)?.as_ref() == Some(expected) {
                    // Clean initial acceptance may have no stored basis yet.
                    // Only a proven rename mapping and the original canonical
                    // bytes authorize reconstructing that basis from local disk.
                    candidate = Some(target);
                } else if !target.exists() {
                    // H-10: a UserRepair whose target does not exist may rebuild
                    // the missing basis from the still-present source, but only
                    // when the current source identity matches the intent and
                    // the observed remote version/signature still matches.
                    if let Some(intent) = self.pending_renames.get(&source)
                        .filter(|intent| intent.kind == Some(RenameKind::UserRepair))
                    {
                        let identity_ok = self.local_id(&source)?.map(LocalObjectIdentity::from)
                            == Some(LocalObjectIdentity::from(intent.local_id.clone()));
                        let remote_ok = raw.size == expected.size
                            && raw.version == intent.expected.version
                            && raw.content_version == intent.expected.content_version
                            && raw.server_revision == intent.expected.server_revision;
                        let source_path = self.path(&source)?;
                        if identity_ok && remote_ok && file_stamp(&source_path)?.as_ref() == Some(expected) {
                            candidate = Some(source_path);
                        }
                    }
                }
                if let Some(candidate) = candidate {
                    if unbound {
                        // The unbound name is only a temporary verification slot;
                        // never leave an orphan basis object behind.
                        let temp = copy_in(&self.state.join("basis"), &candidate)?;
                        let ok = file_stamp(&temp)?.as_ref() == Some(expected) && matches_entry(&temp, raw)?;
                        if ok {
                            remote.remember_verified_signature(path, raw, &expected.fingerprint)?;
                            raw.fingerprint = expected.fingerprint.clone();
                        }
                        drop(temp);
                    } else {
                        let staged = copy_in(&self.state.join("basis"), &candidate)?;
                        if file_stamp(&staged)?.as_ref() != Some(expected) {
                            return Err("暂存改名基准时本地内容改变；保留后重试".into());
                        }
                        publish(staged, &basis, false)?;
                    }
                }
            }
            if !unbound && matches_entry(&basis, raw)? && file_stamp(&basis)?.as_ref() == Some(expected) {
                remote.remember_verified_signature(path, raw, &expected.fingerprint)?;
                raw.fingerprint = expected.fingerprint.clone();
            }
        }
        Ok(tree)
    }
    /// Legacy ledgers may still carry basis_refs for paths whose baseline pair
    /// is already double-empty (or absent). After a complete, successful scan
    /// with an unchanged root, and before move-target conflict checks, release
    /// such references when both sides confirm the old entry is gone. A new
    /// item moved into the same name only counts when a verified move source
    /// (accepted by `native_move_candidates`) names it as the target.
    fn repair_stale_basis_refs(
        &mut self,
        local: &BTreeMap<String, Stamp>,
        remote: &BTreeMap<String, RemoteEntry>,
        excluded: &[String],
        moves: &BTreeMap<String, BTreeSet<String>>,
    ) -> Result<(), String> {
        if self.ledger_uncertain.get() { return Ok(()); }
        let move_targets: BTreeSet<&str> = moves.values().flat_map(|targets| targets.iter().map(String::as_str)).collect();
        let mut stale = Vec::new();
        for path in self.basis_refs.keys() {
            if self.pending_renames.keys().any(|from| from == path || path_within(path, from)
                    || self.pending_renames.get(from).is_some_and(|intent| path_within(path, &intent.to)))
                || self.completed_receipts.contains_key(path)
                || self.pending_copies.keys().any(|from| from == path || path_within(path, from))
                || self.ordinary_rename_exceptions.contains(path)
                || self.blocked_moves.keys().any(|from| from == path || path_within(path, from))
            {
                continue;
            }
            if self.baseline.get(path).is_some_and(|pair| pair.local.is_some() || pair.remote.is_some()) {
                continue;
            }
            if excluded.iter().any(|ex| ex == path || path_within(path, ex)) { continue; }
            if remote.contains_key(path) { continue; }
            if local.contains_key(path) {
                // A resident target is only stale when a verified move source
                // claims it; otherwise the reference still describes a live item.
                if !move_targets.contains(path.as_str()) { continue; }
            }
            stale.push(path.clone());
        }
        if stale.is_empty() { return Ok(()); }
        for path in &stale {
            if let Some(key) = self.basis_refs.remove(path) { self.obsolete_basis.insert(key); }
        }
        if let Err(error) = self.save() {
            // Roll back all references changed by this repair.
            let saved: Stored = serde_json::from_slice(&std::fs::read(self.state.join("ledger.json")).map_err(io)?)
                .map_err(|_| "基准文件损坏，拒绝按空基准同步")?;
            self.basis_refs = saved.basis_refs;
            return Err(error);
        }
        Ok(())
    }

    fn prepare_native_moves(
        &mut self,
        local: &BTreeMap<String, Stamp>,
        remote: &BTreeMap<String, RemoteEntry>,
        moves: BTreeMap<String, BTreeSet<String>>,
    ) -> Result<(), String> {
        if moves.is_empty() { return Ok(()); }
        let mut candidates: Vec<_> = moves.into_iter().collect();
        candidates.sort_by_key(|(from, _)| from.matches('/').count());
        let names = self.name_snapshot.enabled.then(|| NameIndex::new(
            self.local_names.iter().map(|(path, directory)| (path.clone(), *directory))
                .chain(remote.iter().map(|(path, entry)| (path.clone(), entry.is_dir)))));
        for (from, targets) in candidates {
            if self.rename_blocked(&from) { continue; }
            let mut identities = BTreeMap::new();
            for target in &targets {
                if let Some(id) = self.local_id(target)? { identities.insert(target.clone(), id); }
            }
            let target = (targets.len() == 1).then(|| targets.iter().next().unwrap().clone());
            let expected = remote.get(&from);
            let old = self.baseline[&from].clone();
            let reason = match target.as_deref() {
                None => Some(NoSendReason::PreflightFailed("移动目标不唯一，已保留所有相关路径".into())),
                Some(to) if self.rename_blocked(to) || self.move_blocks_ancestor(&from)
                    || self.move_blocks_ancestor(to) => Some(NoSendReason::Busy),
                Some(to) if remote.contains_key(to) || self.basis_refs.contains_key(to)
                    || self.basis_refs.range(format!("{to}/")..).next().is_some_and(|(p, _)| path_within(p, to))
                    || self.baseline.get(to).is_some_and(|pair| pair.local.is_some() || pair.remote.is_some())
                    || self.baseline.range(format!("{to}/")..).take_while(|(p, _)| path_within(p, to))
                        .any(|(_, pair)| pair.local.is_some() || pair.remote.is_some()) => Some(NoSendReason::TargetExists),
                Some(to) if !identities.contains_key(to) => Some(NoSendReason::LocalIdentityChanged),
                Some(to) if self.baseline_ids.get(&from).is_some_and(|id|
                    id.created.is_some() && !id.same_object(identities[to])) => Some(NoSendReason::LocalIdentityChanged),
                Some(to) if local.get(to).is_none() || local[to].directory != old.local.as_ref().unwrap().directory
                    || self.filter.exclude(&from, (!local[to].directory).then_some(local[to].size)).is_some()
                    || self.filter.exclude(to, (!local[to].directory).then_some(local[to].size)).is_some() => Some(NoSendReason::ModeDenied),
                Some(to) if to.starts_with(&(from.clone() + "/")) => Some(NoSendReason::PreflightFailed("不能将目录移入自身".into())),
                Some(to) if self.pending_copies.iter().any(|(path, (_, copy))| [path, copy].iter()
                    .any(|path| path_within(path, &from) || path_within(path, to))) => Some(NoSendReason::Busy),
                Some(to) if names.as_ref().is_some_and(|names| names.check_excluding(to, &from).is_err()) =>
                    Some(NoSendReason::NameConflict("移动路径存在名称冲突".into())),
                _ if expected.is_none() || expected.is_some_and(|entry| remote_stamp(entry) != *old.remote.as_ref().unwrap()
                    || old.remote_revision.is_some_and(|revision| entry.server_revision != Some(revision))) => Some(NoSendReason::SourceChanged),
                _ => None,
            };
            let to = target.unwrap_or_else(|| targets.iter().next().unwrap().clone());
            let parents = self.move_parents(&from, &to);
            let reason = reason.or_else(|| parents.as_ref().err().cloned().map(NoSendReason::PreflightFailed));
            if let Some(reason) = reason {
                // A filtered move target is not in local_scan, so save the
                // target identities now before a later round could drop them.
                let filtered = matches!(reason, NoSendReason::ModeDenied).then(|| {
                    let mut observed = BTreeMap::new();
                    for target in &targets {
                        let identity = self.local_id(target).ok().flatten();
                        observed.insert(target.clone(), identity);
                    }
                    FilteredMove { targets: observed, source: self.local_id(&from).ok().flatten() }
                });
                self.blocked_moves.insert(from.clone(), BlockedMove { from: from.clone(), targets: identities, reason, filtered });
                if let Err(error) = self.save() { self.blocked_moves.remove(&from); return Err(error); }
                continue;
            }
            let expected = expected.unwrap().clone();
            let prefix = format!("{from}/");
            let mut tree = BTreeMap::from([(String::new(), remote_stamp(&expected))]);
            tree.extend(remote.range(prefix.clone()..).take_while(|(path, _)| path.starts_with(&prefix))
                .map(|(path, entry)| (path[from.len()..].to_owned(), remote_stamp(entry))));
            let local_parents = parents.unwrap();
            let remote_parents = local_parents.keys().filter_map(|path| {
                remote.get(path).filter(|e| e.is_dir)?.directory_birth_time
                    .filter(|time| *time != 0).map(|time| (path.clone(), time))
            }).collect();
            let intent = PendingRename {
                id: super::client::uuid()?, from: from.clone(), to: to.clone(), local_id: identities[&to],
                expected, tree, attempted: false, phase: Some(RenamePhase::Queued), kind: Some(RenameKind::NativeMove),
                cancelled: None, receipt: None, ordinary_targets: BTreeMap::new(), local_parents, remote_parents,
            };
            self.retain_rename(&intent)?;
        }
        Ok(())
    }

    fn release_undone_moves(&mut self, local: &BTreeMap<String, Stamp>) -> Result<(), String> {
        let mut restored = Vec::new();
        for (from, blocked) in &self.blocked_moves {
            if !local.contains_key(from) { continue; }
            let Some(current) = self.local_id(from)? else { continue; };
            if blocked.targets.values().any(|id| id.same_object(current))
                && blocked.targets.keys().all(|to| !local.contains_key(to)) {
                restored.push(from.clone());
            }
        }
        if restored.is_empty() { return Ok(()); }
        let old = self.blocked_moves.clone();
        for from in restored { self.blocked_moves.remove(&from); }
        if let Err(error) = self.save() { self.blocked_moves = old; return Err(error); }
        Ok(())
    }

    /// Decide each filtered-move block from fresh observations. Only a
    /// trustworthy new source whose filtered targets are all gone or replaced
    /// clears the block; missing source and any unverifiable target keep it.
    fn reconcile_filtered_moves(
        &mut self,
        remote: &mut dyn RemoteFs,
        local: &BTreeMap<String, Stamp>,
        report: &mut Report,
    ) -> Result<(), String> {
        let mut cleared = Vec::new();
        for (from, blocked) in &self.blocked_moves {
            let Some(filtered) = &blocked.filtered else { continue; };
            if filtered.targets.is_empty() { continue; }
            let source = if let Some(stamp) = local.get(from) {
                let current = self.local_id(from).ok().flatten();
                let trusted = !stamp.directory && current.is_some_and(|current| {
                    filtered.source.is_none_or(|saved| !saved.same_object(current))
                        || self.baseline_ids.get(from).is_some_and(|saved| !saved.same_object(current))
                });
                trusted.then_some(true)
            } else {
                Some(false)
            };
            // Probe every recorded target; any lookup error is unknown (None).
            // A target is "original" while the same local object is still there
            // or the NAS still holds that path.
            let mut original = Some(false);
            for (target, saved) in &filtered.targets {
                match remote.stat(target) {
                    Err(_) => { original = None; break; }
                    Ok(Some(_)) => { original = Some(true); break; }
                    Ok(None) => {}
                }
                if let Some(identity) = saved {
                    match self.local_id(target) {
                        Ok(Some(current)) if identity.same_object(current) => { original = Some(true); break; }
                        Ok(_) => {}
                        Err(_) => { original = None; break; }
                    }
                }
            }
            let action = filtered_move_action(source, original);
            match action {
                FilteredMoveAction::Reconcile => cleared.push(from.clone()),
                FilteredMoveAction::RequireConfirmation => {
                    report.record_error(from, format!("{from}：过滤移动的源与目标均已缺失，需确认后恢复源或删除 NAS 原件"));
                }
                FilteredMoveAction::Keep => {}
            }
        }
        if cleared.is_empty() { return Ok(()); }
        let old = self.blocked_moves.clone();
        for from in cleared { self.blocked_moves.remove(&from); }
        if let Err(error) = self.save() {
            self.blocked_moves = old;
            return Err(error);
        }
        Ok(())
    }

    /// Whether this blocked move is a filtered move whose source and target
    /// are both gone, with a single remote file to delete. Returns the plan id
    /// binding task, path, observed evidence and remote version, or None.
    fn filtered_delete_plan(&self, from: &str, blocked: &BlockedMove) -> Option<String> {
        let filtered = blocked.filtered.as_ref()?;
        if !matches!(blocked.reason, NoSendReason::ModeDenied) { return None; }
        if self.mode != Mode::TwoWay || self.preserve_remote_originals { return None; }
        if blocked.targets.len() != 1 || filtered.targets.len() != 1 { return None; }
        if self.pending_renames.contains_key(from) || self.completed_receipts.contains_key(from)
            || self.ordinary_rename_exceptions.contains(from) { return None; }
        if self.local_id(from).ok().flatten().is_some() { return None; }
        let pair = self.baseline.get(from)?;
        let remote = pair.remote.as_ref()?;
        if remote.directory { return None; }
        let source_absent = filtered.source.is_none_or(|saved| {
            self.local_id(from).ok().flatten().is_none_or(|current| !saved.same_object(current))
        });
        if !source_absent { return None; }
        for (target, saved) in &filtered.targets {
            if let Some(identity) = saved {
                if self.local_id(target).ok().flatten().is_some_and(|current| identity.same_object(current)) {
                    return None;
                }
            }
        }
        let evidence = serde_json::to_vec(&(from, filtered.source, &filtered.targets, remote)).ok()?;
        let root_identity = serde_json::to_vec(&self.root_identity).ok()?;
        Some(super::remote::digest(&[root_identity.as_slice(), evidence.as_slice()].concat()))
    }

    fn prepare_renames(
        &mut self,
        local: &BTreeMap<String, Stamp>,
        remote: &BTreeMap<String, RemoteEntry>,
        indexed: Option<&RenameCandidates>,
    ) -> Result<(), String> {
        if self.mode == Mode::DownloadOnly || self.preserve_remote_originals {
            return Ok(());
        }
        if !self.name_snapshot.enabled { self.rename_pairs.clear(); return Ok(()); }
        let Some(indexed) = indexed else { return Ok(()); };
        let pairs: BTreeSet<_> = self.rename_pairs.drain(..).collect();
        let mut candidates = Vec::new();
        for (from, pair) in &self.baseline {
            if local.contains_key(from) || self.rename_blocked(from) || self.ordinary_rename_exceptions.contains(from) {
                continue;
            }
            let (Some(old_local), Some(old_remote), Some(expected)) =
                (&pair.local, &pair.remote, remote.get(from))
            else {
                continue;
            };
            if remote_stamp(expected) != *old_remote {
                continue;
            }
            if let Some(to) = indexed.unique_for(from) {
                let stamp = &local[to];
                if !case_only_rename(from, to)
                    || stamp.directory != old_local.directory
                    || self.rename_blocked(to)
                    || remote.contains_key(to)
                    || self.baseline.range(to.to_owned()..).take_while(|(p, _)| p.starts_with(to)).any(|(p, pair)| {
                        path_within(p, to)
                            && (pair.local.is_some() || pair.remote.is_some())
                    })
                {
                    continue;
                }
                let Some(id) = self.local_id(to)? else {
                    continue;
                };
                if !self.identity_allows_rename(from, to, &pairs)? {
                    continue;
                }
                candidates.push((from.clone(), to.to_owned(), id, expected.clone()));
            }
        }
        candidates.sort_by_key(|(from, _, _, _)| from.matches('/').count());
        let names = NameIndex::new(self.local_names.iter().map(|(path, dir)| (path.clone(), *dir))
            .chain(remote.iter().map(|(path, entry)| (path.clone(), entry.is_dir))));
        for (from, to, id, expected) in candidates {
            if self.rename_blocked(&from) || self.rename_blocked(&to)
                || self.move_blocks_ancestor(&from) || self.move_blocks_ancestor(&to) {
                continue;
            }
            if names.check_excluding(&to, &from).is_err() {
                continue;
            }
            let prefix = format!("{from}/");
            let mut tree = BTreeMap::from([(String::new(), remote_stamp(&expected))]);
            tree.extend(remote.range(prefix.clone()..).take_while(|(path, _)| path.starts_with(&prefix))
                .map(|(path, entry)| (path[from.len()..].to_owned(), remote_stamp(entry))));
            let intent = PendingRename {
                id: super::client::uuid()?,
                from: from.clone(),
                to,
                local_id: id,
                expected,
                tree,
                attempted: false,
                phase: Some(RenamePhase::Queued),
                kind: Some(RenameKind::CaseOptimization),
                cancelled: None,
                receipt: None,
                ordinary_targets: BTreeMap::new(),
                local_parents: BTreeMap::new(),
                remote_parents: BTreeMap::new(),
            };
            self.pending_renames.insert(from.clone(), intent);
            if let Err(e) = self.save() {
                self.pending_renames.remove(&from);
                return Err(e);
            }
        }
        Ok(())
    }
    fn complete_rename(&mut self, intent: &PendingRename, receipt: CompletedRename) -> Result<(), String> {
        self.verify_move_parents(intent)?;
        let old_baseline = self.baseline.clone();
        let old_ids = self.baseline_ids.clone();
        let old_metadata = self.metadata.clone();
        let paths: Vec<_> = self
            .baseline
            .keys()
            .filter(|p| *p == &intent.from || p.starts_with(&format!("{}/", intent.from)))
            .cloned()
            .collect();
        let old_refs = self.basis_refs.clone();
        if receipt.operation_id.as_ref().is_some_and(|id| id.0 != intent.id)
            || receipt.from != intent.from || receipt.to != intent.to
        {
            return Err("基准迁移收据与原改名操作不一致".into());
        }
        if paths.iter().any(|path| self.baseline.get(&format!("{}{}", intent.to, &path[intent.from.len()..]))
            .is_some_and(|pair| pair.local.is_some() || pair.remote.is_some())) {
            return Err("改名目标已有独立同步基准".into());
        }
        self.basis.move_verified_refs(&mut self.basis_refs, &paths, &receipt)?;
        for from in &paths {
            let to = format!("{}{}", intent.to, &from[intent.from.len()..]);
            let pair = self.baseline.remove(from).unwrap();
            self.baseline.insert(to.clone(), pair);
            if let Some(metadata) = self.metadata.remove(from) {
                self.metadata.insert(to.clone(), metadata);
            }
            if let Some(id) = self.baseline_ids.remove(from) {
                self.baseline_ids.insert(to, id);
            }
        }
        self.pending_renames.remove(&intent.from);
        let old_receipt = self.completed_receipts.insert(intent.from.clone(), receipt);
        if let Err(e) = self.save() {
            self.baseline = old_baseline;
            self.baseline_ids = old_ids;
            self.metadata = old_metadata;
            self.basis_refs = old_refs;
            self.pending_renames.insert(intent.from.clone(), intent.clone());
            self.completed_receipts.remove(&intent.from);
            if let Some(receipt) = old_receipt {
                self.completed_receipts.insert(intent.from.clone(), receipt);
            }
            return Err(e);
        }
        Ok(())
    }
    fn finish_receipt(&mut self, remote: &mut dyn RemoteFs, from: &str, report: &mut Report) {
        let Some(receipt) = self.completed_receipts.get(from).cloned() else { return; };
        let result = remote.finish_receipt(&receipt).and_then(|()| {
            self.completed_receipts.remove(from);
            if let Err(error) = self.save() {
                self.completed_receipts.insert(from.into(), receipt.clone());
                return Err(error);
            }
            Ok(())
        });
        if let Err(error) = result {
            report.record_error(&receipt.to, format!("{}：改名已落盘，恢复收据清理待重试：{error}", receipt.to));
        }
    }

    fn retain_rename(&mut self, intent: &PendingRename) -> Result<(), String> {
        let before = self.pending_renames.insert(intent.from.clone(), intent.clone());
        if let Err(error) = self.save() {
            if let Some(before) = before {
                self.pending_renames.insert(intent.from.clone(), before);
            } else {
                self.pending_renames.remove(&intent.from);
            }
            return Err(error);
        }
        Ok(())
    }

    fn cancel_rename(&mut self, intent: &mut PendingRename, reason: NoSendReason, cleanup: CleanupState) -> Result<(), String> {
        intent.phase = Some(match cleanup {
            CleanupState::Complete => RenamePhase::CancelledNoSend,
            CleanupState::RetryOwnedArtifacts => RenamePhase::CleanupOnly,
        });
        intent.cancelled = Some(reason);
        self.retain_rename(intent)
    }

    fn process_renames(
        &mut self,
        remote: &mut dyn RemoteFs,
        remote_tree: &mut BTreeMap<String, RemoteEntry>,
        report: &mut Report,
    ) -> Result<(), String> {
        let intents: Vec<_> = self.pending_renames.values().cloned().collect();
        for intent in intents {
            self.process_rename(remote, remote_tree, report, intent, &mut None)?;
        }
        Ok(())
    }

    fn process_rename(
        &mut self,
        remote: &mut dyn RemoteFs,
        remote_tree: &mut BTreeMap<String, RemoteEntry>,
        report: &mut Report,
        mut intent: PendingRename,
        outcome: &mut Option<RenameOutcome>,
    ) -> Result<(), String> {
        let mut operation = || -> Result<(), String> {
            let request = intent.request();
            let original_local = self.local_id(&intent.from)?;
            let target_local = self.local_id(&intent.to)?;
            let originally_selected = original_local.is_some_and(|id| intent.local_id.same_object(id))
                && target_local.is_none();
            let already_moved = original_local.is_none() && target_local
                .is_some_and(|id| intent.local_id.same_object(id));
            let repair = intent.kind == Some(RenameKind::UserRepair);
            let local_matches = already_moved || repair && originally_selected;
            if intent.phase == Some(RenamePhase::CancelledNoSend) {
                // Once the user has undone the local move there is no pending
                // publication to fence. Keeping the marker until then avoids
                // an automatic copy/delete fallback.
                if !repair && originally_selected {
                    self.remove_cancelled_rename(intent.clone())?;
                }
                return Ok(());
            }
            if intent.phase == Some(RenamePhase::CleanupOnly) && intent.kind.is_some() {
                let cleanup = remote.cancel_unsubmitted(&request)?;
                if cleanup == CleanupState::Complete {
                    intent.phase = Some(RenamePhase::CancelledNoSend);
                    self.retain_rename(&intent)?;
                }
                return Ok(());
            }
            let (entry, receipt, operation_id) = if intent.kind.is_none() {
                match remote.recover_legacy_rename(&intent.from, &intent.to, &intent.expected)? {
                    LegacyRenameRecovery::Verified(entry, receipt) => {
                        if !local_matches { return Err("无法核实遗留改名的本地对象，保留待处理记录".into()); }
                        (entry, receipt, None)
                    }
                    LegacyRenameRecovery::NotSubmitted { reason, cleanup } => {
                        if intent.receipt.is_some() || (!originally_selected && !already_moved) {
                            return Err("遗留改名的本地对象或回执不一致，已保留待处理记录".into());
                        }
                        self.cancel_rename(&mut intent, reason, cleanup)?;
                        if cleanup == CleanupState::Complete && originally_selected {
                            self.remove_cancelled_rename(intent.clone())?;
                        }
                        return Ok(());
                    }
                }
            } else {
                let result = if intent.phase == Some(RenamePhase::Queued) {
                    let native = intent.kind == Some(RenameKind::NativeMove);
                    let no_send = if !native && !self.name_snapshot.enabled {
                        Some(NoSendReason::ExperimentalDisabled)
                    } else if self.mode == Mode::DownloadOnly || self.preserve_remote_originals {
                        Some(NoSendReason::ModeDenied)
                    } else if !local_matches {
                        Some(NoSendReason::LocalIdentityChanged)
                    } else if let Err(error) = self.verify_move_parents(&intent) {
                        Some(NoSendReason::PreflightFailed(error))
                    } else if !remote.supports_rename() {
                        Some(NoSendReason::Unsupported)
                    } else if let Err(error) = self.check_local_names(&intent.to) {
                        Some(NoSendReason::NameConflict(error))
                    } else if remote_tree.contains_key(&intent.to) {
                        Some(NoSendReason::TargetExists)
                    } else {
                        let source: BTreeMap<_, _> = remote_tree.iter()
                            .filter(|(p, _)| *p == &intent.from || p.starts_with(&format!("{}/", intent.from)))
                            .map(|(p, e)| (p[intent.from.len()..].to_owned(), remote_stamp(e))).collect();
                        if intent.tree.values().any(|stamp| !stamp.directory && stamp.fingerprint.starts_with("rsync-")) {
                            Some(NoSendReason::PreflightFailed("无法核实改名前的内容基准".into()))
                        } else {
                            (source != intent.tree).then_some(NoSendReason::SourceChanged)
                        }
                    };
                    if let Some(reason) = no_send {
                        *outcome = Some(RenameOutcome::not_submitted(reason.clone()));
                        self.cancel_rename(&mut intent, reason.clone(), CleanupState::Complete)?;
                        return Err(format!("改名未提交：{reason}"));
                    }
                    if native {
                        let mut waiting = false;
                        let valid = intent.local_parents.keys().filter(|p| !p.is_empty()).all(|parent| {
                            match (remote_tree.get(parent), intent.remote_parents.get(parent)) {
                                (Some(entry), Some(birth)) => entry.is_dir && entry.directory_birth_time == Some(*birth),
                                (None, None) if !path_within(&intent.from, parent) => { waiting = true; true }
                                _ => false,
                            }
                        });
                        if !valid {
                            self.cancel_rename(&mut intent, NoSendReason::SourceChanged, CleanupState::Complete)?;
                            return Err("NAS 移动父目录身份变化或创建结果未确认".into());
                        }
                        if waiting { return Ok(()); }
                    }
                    intent.phase = Some(RenamePhase::Submitting);
                    self.retain_rename(&intent)?;
                    remote.attempt_rename(&request, self.name_snapshot)?
                } else {
                    remote.recover_rename(&request)?
                };
                match result {
                    RenameOutcome::NotSubmitted { reason, cleanup } => {
                        *outcome = Some(RenameOutcome::NotSubmitted { reason: reason.clone(), cleanup });
                        self.cancel_rename(&mut intent, reason.clone(), cleanup)?;
                        return Err(format!("改名未提交：{reason}"));
                    }
                    RenameOutcome::Pending { operation, detail } if operation == request.id => {
                        *outcome = Some(RenameOutcome::Pending { operation, detail: detail.clone() });
                        return Err(format!("改名结果待核实：{detail}"));
                    }
                    RenameOutcome::Verified(verified) if verified.operation == request.id => {
                        (verified.entry, verified.receipt, Some(verified.operation))
                    }
                    _ => return Err("改名后端返回了另一操作的状态".into()),
                }
            };
            if entry.path != intent.to || intent.tree.get("") != Some(&remote_stamp(&entry)) {
                return Err("远端返回的改名目标不符；保留待处理意图".into());
            }
            if intent.receipt.as_ref().is_some_and(|previous| previous != &receipt.0) {
                return Err("远端改名收据已变为另一次操作；保留原意图和基准".into());
            }
            let verified = operation_id.as_ref().map(|id| VerifiedRename {
                operation: id.clone(), entry: entry.clone(), receipt: receipt.clone(),
            });
            let completed = CompletedRename {
                operation_id, from: intent.from.clone(), to: intent.to.clone(), receipt: Some(receipt),
            };
            let mappings = self
                .pending_renames
                .values()
                .map(|p| (p.from.clone(), p.to.clone()))
                .collect();
            *remote_tree = self.scan_for_renames(remote, &mappings, true)?;
            let source_exists = remote_tree
                .keys()
                .any(|p| p == &intent.from || p.starts_with(&format!("{}/", intent.from)));
            let target: BTreeMap<_, _> = remote_tree
                .iter()
                .filter(|(p, _)| *p == &intent.to || p.starts_with(&format!("{}/", intent.to)))
                .map(|(p, e)| (p[intent.to.len()..].to_owned(), remote_stamp(e)))
                .collect();
            if self.name_snapshot.enabled {
                NameIndex::new(remote_tree.iter().map(|(p, e)| (p.clone(), e.is_dir))).check(&intent.to)?;
            }
            if source_exists || target != intent.tree {
                return Err("改名结果待核实；原基准和内容保留，不重复提交或复制删除".into());
            }
            self.check_local_names(&intent.to)?;
            if repair && originally_selected && self.local_id(&intent.from)?
                .is_some_and(|id| intent.local_id.same_object(id)) && self.local_id(&intent.to)?.is_none()
            {
                // The verified NAS operation survives a failed no-replace local move.
                self.rename_local_no_replace(&intent.from, &intent.to)?;
            } else if !self.local_id(&intent.to)?.is_some_and(|id| intent.local_id.same_object(id))
                || self.local_id(&intent.from)?.is_some()
            {
                return Err("改名期间本地条目身份改变；保留待处理意图和原基准".into());
            }
            self.complete_rename(&intent, completed)?;
            *outcome = verified.map(RenameOutcome::Verified);
            let event = if intent.kind == Some(RenameKind::NativeMove)
                && intent.from.rsplit_once('/').map(|(parent, _)| parent) != intent.to.rsplit_once('/').map(|(parent, _)| parent)
                { "move" } else { "renamed" };
            report.record_event_detail(&intent.to, event, format!("{} → {}", intent.from, intent.to));
            self.finish_receipt(remote, &intent.from, report);
            Ok(())
        };
        if let Err(e) = operation() {
            if self.ledger_uncertain.get() { return Err(e); }
            report.failed += 1;
            report.record_error(&intent.to, format!(
                "{} → {} [{}]：{e}",
                intent.from, intent.to, intent.id
            ));
        }
        Ok(())
    }

    fn rename_local_no_replace(&mut self, from: &str, to: &str) -> Result<(), String> {
        use std::{ffi::CString, os::unix::ffi::OsStrExt};
        let old = self.path(from)?;
        let new = self.path(to)?;
        let old_c = CString::new(old.as_os_str().as_bytes()).map_err(|e| e.to_string())?;
        let new_c = CString::new(new.as_os_str().as_bytes()).map_err(|e| e.to_string())?;
        if unsafe {
            libc::renameat2(libc::AT_FDCWD, old_c.as_ptr(), libc::AT_FDCWD, new_c.as_ptr(), libc::RENAME_NOREPLACE)
        } != 0 {
            return Err(io(std::io::Error::last_os_error()));
        }
        self.local_snapshot = None;
        self.local_names.clear();
        File::open(new.parent().ok_or("改名目标缺少本地父目录")?)
            .and_then(|dir| dir.sync_all()).map_err(io)
    }

    pub fn repair_name(&mut self, remote: &mut dyn RemoteFs, selection: &RepairSelection) -> Result<RenameOutcome, String> {
        self.verify_root()?;
        self.check_ledger_durability()?;
        self.name_snapshot = self.name_policy.current().snapshot;
        remote.set_name_policy_snapshot(self.name_snapshot);
        let from = &selection.from;
        let to = &selection.target;
        self.path(from)?;
        self.path(to)?;
        let parent = from.rsplit_once('/').map_or("", |(parent, _)| parent);
        if from == to || parent != to.rsplit_once('/').map_or("", |(parent, _)| parent) {
            return Err("请输入同一父目录中的独立名称".into());
        }
        let id = self.local_id(from)?.ok_or("改名源已消失")?;
        if LocalObjectIdentity::from(id) != selection.object {
            return Ok(RenameOutcome::not_submitted(NoSendReason::LocalIdentityChanged));
        }
        let cancelled = self.pending_renames.get(from).is_some_and(|operation|
            operation.kind == Some(RenameKind::UserRepair) && operation.phase == Some(RenamePhase::CancelledNoSend));
        let overlaps = |a: &str, b: &str| path_within(a, b) || path_within(b, a);
        if self.pending_renames.values().any(|operation| {
            !(cancelled && operation.from == *from) && [from, to].iter().any(|path|
                overlaps(path, &operation.from) || overlaps(path, &operation.to))
        }) || self.completed_receipts.values().any(|receipt|
            [from, to].iter().any(|path| overlaps(path, &receipt.from) || overlaps(path, &receipt.to)))
        {
            return Ok(RenameOutcome::not_submitted(NoSendReason::Busy));
        }
        let (local, excluded) = self.local_scan()?;
        if excluded.iter().any(|path| path_within(path, from)) {
            return Ok(RenameOutcome::not_submitted(NoSendReason::ModeDenied));
        }
        let source = local.get(from).ok_or("源被过滤或不是可同步的文件")?;
        if self.filter.exclude(to, (!source.directory).then_some(source.size)).is_some() {
            return Ok(RenameOutcome::not_submitted(NoSendReason::ModeDenied));
        }
        let mut tree = self.scan_for_renames(remote, &BTreeMap::from([(from.clone(), to.clone())]), true)?;
        if self.local_names.contains_key(to) || tree.contains_key(to) || self.baseline.keys().any(|path| path_within(path, to)) {
            return Ok(RenameOutcome::not_submitted(NoSendReason::TargetExists));
        }
        let names = NameIndex::new(self.local_names.iter().map(|(path, dir)| (path.clone(), *dir))
            .chain(tree.iter().map(|(path, entry)| (path.clone(), entry.is_dir)))
            .filter(|(path, _)| !path_within(path, from)));
        if let Err(error) = names.check(to) {
            return Ok(RenameOutcome::not_submitted(NoSendReason::NameConflict(error)));
        }
        if !self.local_id(from)?.is_some_and(|current| LocalObjectIdentity::from(current) == selection.object) {
            return Ok(RenameOutcome::not_submitted(NoSendReason::LocalIdentityChanged));
        }
        if local.range(from.clone()..).take_while(|(path, _)| path.starts_with(from))
            .filter(|(path, _)| path_within(path, from)).any(|(path, stamp)| {
                let target = format!("{to}{}", &path[from.len()..]);
                self.filter.exclude(&target, (!stamp.directory).then_some(stamp.size)).is_some()
            })
        {
            return Ok(RenameOutcome::not_submitted(NoSendReason::ModeDenied));
        }
        let Some(expected) = tree.get(from).cloned() else {
            if self.baseline.keys().any(|path| path_within(path, from)) || self.mode == Mode::DownloadOnly {
                return Ok(RenameOutcome::not_submitted(NoSendReason::SourceChanged));
            }
            // An unpublished object requires only a local no-replace move.
            self.rename_local_no_replace(from, to)?;
            return Ok(RenameOutcome::LocalOnly);
        };
        if !self.name_snapshot.enabled {
            return Ok(RenameOutcome::not_submitted(NoSendReason::ExperimentalDisabled));
        }
        if self.mode == Mode::DownloadOnly || self.preserve_remote_originals || !remote.supports_rename()
            || self.filter.exclude(from, (!source.directory).then_some(source.size)).is_some()
        {
            return Ok(RenameOutcome::not_submitted(NoSendReason::ModeDenied));
        }
        let source_tree: BTreeMap<_, _> = tree.iter().filter(|(path, _)| path_within(path, from))
            .map(|(path, entry)| (path[from.len()..].to_owned(), remote_stamp(entry))).collect();
        if source_tree.iter().any(|(suffix, stamp)| {
            let path = format!("{from}{suffix}");
            let target = format!("{to}{suffix}");
            let size = (!stamp.directory).then_some(stamp.size);
            self.filter.exclude(&path, size).is_some() || self.filter.exclude(&target, size).is_some()
                || self.baseline.get(&path).and_then(|pair| pair.remote.as_ref()).is_some_and(|old| old != stamp)
        }) {
            return Ok(RenameOutcome::not_submitted(NoSendReason::SourceChanged));
        }
        let intent = PendingRename {
            id: super::client::uuid()?,
            from: from.clone(),
            to: to.clone(),
            local_id: id,
            expected,
            tree: source_tree,
            attempted: false,
            phase: Some(RenamePhase::Queued),
            kind: Some(RenameKind::UserRepair),
            cancelled: None,
            receipt: None,
            ordinary_targets: BTreeMap::new(),
            local_parents: BTreeMap::new(),
            remote_parents: BTreeMap::new(),
        };
        self.retain_rename(&intent)?;
        let mut report = Report { log_sink: self.log_sink.clone(), ..Report::default() };
        let mut verified = None;
        self.process_rename(remote, &mut tree, &mut report, intent.clone(), &mut verified)?;
        if let Some(verified) = verified { return Ok(verified); }
        Err(report.errors.join("；"))
    }

    fn remove_cancelled_rename(&mut self, intent: PendingRename) -> Result<(), String> {
        self.pending_renames.remove(&intent.from);
        let ordinary = self.ordinary_rename_exceptions.remove(&intent.from);
        if let Err(error) = self.save() {
            if ordinary {
                self.ordinary_rename_exceptions.insert(intent.from.clone());
            }
            self.pending_renames.insert(intent.from.clone(), intent);
            return Err(error);
        }
        Ok(())
    }

    fn ordinary_rename_allowed(
        &self, intent: &PendingRename, local: &BTreeMap<String, Stamp>,
        remote: &BTreeMap<String, RemoteEntry>, target_complete: bool,
    ) -> Result<(), String> {
        if self.name_policy.current().snapshot.enabled || self.mode == Mode::DownloadOnly
            || self.preserve_remote_originals || self.local_id(&intent.from)?.is_some()
            || !self.local_id(&intent.to)?.is_some_and(|id| intent.local_id.same_object(id))
            || !local.contains_key(&intent.to)
        {
            return Err("名称策略、同步模式或本地条目已变化，请重新核实".into());
        }
        let overlaps = |p: &str| [&intent.from, &intent.to].iter()
            .any(|root| path_within(p, root) || path_within(root, p));
        if self.pending_renames.values().any(|other| other.from != intent.from
            && (overlaps(&other.from) || overlaps(&other.to)))
            || self.completed_receipts.values().any(|other| overlaps(&other.from) || overlaps(&other.to))
        {
            return Err("相关路径还有另一个改名恢复记录".into());
        }
        for (path, entry) in remote.iter().filter(|(path, _)| path_within(path, &intent.to)) {
            let stamp = remote_stamp(entry);
            // A target can be resumed only if publication previously committed
            // a verified baseline for this exact local object.
            let recorded = intent.ordinary_targets.get(path).is_some_and(|published| {
                if published == entry { return true; }
                // Child creation changes parent mtimes on the NAS. The
                // recorded children are checked independently in this pass.
                let prefix = format!("{path}/");
                published.is_dir && entry.is_dir
                    && intent.ordinary_targets.range(prefix.clone()..).next()
                        .is_some_and(|(child, _)| child.starts_with(&prefix) && remote.contains_key(child))
            });
            if !recorded
                || !self.baseline.get(path).is_some_and(|pair| pair.remote.as_ref() == Some(&stamp))
                || !self.baseline_ids.get(path).zip(self.local_id(path)?)
                    .is_some_and(|(old, current)| old.same_object(current))
            {
                return Err(format!("NAS 目标已有独立条目，请选择独立名称：{path}"));
            }
        }
        if target_complete {
            for (path, stamp) in local.iter().filter(|(path, _)| path_within(path, &intent.to)) {
                if remote.get(path).as_ref().map(|entry| remote_stamp(entry)).as_ref() != Some(stamp)
                    || file_stamp(&self.path(path)?)?.as_ref() != Some(stamp)
                {
                    return Err("普通同步目标尚未完整发布，原 NAS 路径已保留".into());
                }
            }
        }
        Ok(())
    }

    fn export_rename_recovery(&self, from: &str, related: &str) -> Result<PathBuf, String> {
        let root = self.state.join("name-recovery").join(super::client::uuid()?);
        fs::create_dir_all(&root).map_err(io)?;
        let mut files = BTreeMap::new();
        for path in self.baseline.keys().filter(|path| path_within(path, from)) {
            let basis = self.basis_path(path);
            if basis.is_file() {
                if !valid_relative(path) { return Err("恢复记录包含无效的基准路径".into()); }
                let target = root.join("basis").join(path);
                publish(copy_in(target.parent().unwrap(), &basis)?, &target, false)?;
            }
        }
        let source = self.path(related)?;
        let mut stack = vec![(related.to_owned(), source)];
        while let Some((path, source)) = stack.pop() {
            let meta = match fs::symlink_metadata(&source) {
                Ok(meta) => meta,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound && path == related => continue,
                Err(error) => return Err(io(error)),
            };
            let destination = root.join("local").join(&path);
            if meta.is_dir() {
                fs::create_dir_all(&destination).map_err(io)?;
                for child in fs::read_dir(&source).map_err(io)? {
                    let child = child.map_err(io)?;
                    let name = child.file_name().into_string().map_err(|_| "恢复路径不是 UTF-8")?;
                    let raw = format!("{path}/{name}");
                    stack.push((raw.clone(), self.path(&raw)?));
                }
            } else {
                let before = file_stamp(&source)?.ok_or("恢复期间源文件消失")?;
                let staged = copy_in(destination.parent().unwrap(), &source)?;
                if file_stamp(&staged)?.as_ref() != Some(&before) || file_stamp(&source)?.as_ref() != Some(&before) {
                    return Err("导出期间本地内容已变化".into());
                }
                publish(staged, &destination, false)?;
                files.insert(path, before);
            }
        }
        let basis = self.baseline.iter().filter(|(path, _)| path_within(path, from))
            .collect::<BTreeMap<_, _>>();
        let descriptor = serde_json::json!({"from": from, "related": related, "baseline": basis, "local_files": files});
        atomic_write(&root.join("recovery.json"), &serde_json::to_vec_pretty(&descriptor).map_err(|error| error.to_string())?)?;
        File::open(root.parent().unwrap()).and_then(|dir| dir.sync_all()).map_err(io)?;
        Ok(root)
    }

    pub fn recover_name(&mut self, remote: &mut dyn RemoteFs, from: &str, action: NameRecoveryAction) -> Result<(), String> {
        self.verify_root()?;
        self.check_ledger_durability()?;
        self.name_snapshot = self.name_policy.current().snapshot;
        if let Some(blocked) = self.blocked_moves.get(from).cloned() {
            if let NameRecoveryAction::DeleteRemote { plan_id } = &action {
                // Only a RequireConfirmation filtered move with a matching
                // one-shot plan id may delete the single remote original.
                let Some(_) = self.filtered_delete_plan(from, &blocked) else {
                    return Err("当前状态不允许删除远端原件".into());
                };
                let Some(expected_plan) = self.filtered_delete_plans.remove(from) else {
                    return Err("确认已过期或与当前状态不符，请重新检查".into());
                };
                if plan_id != &expected_plan {
                    self.filtered_delete_plans.insert(from.into(), expected_plan);
                    return Err("确认已过期或与当前状态不符，请重新检查".into());
                }
                let pair = self.baseline.get(from).ok_or("缺少远端基准，无法确认原件")?;
                let remote_expected = pair.remote.as_ref().ok_or("缺少远端原件版本")?;
                let current = remote.stat(from)?.ok_or("远端原件已不存在")?;
                if remote_stamp(&current) != *remote_expected || current.is_dir {
                    return Err("远端原件版本已变化，请重新检查".into());
                }
                let recovery = self.state.join("recovery");
                let (saved, _) = verified_download(remote, &current, None, &recovery)?;
                let dest = recovery.join(format!(
                    "deleted-{}-{}", digest(from.as_bytes()), digest_file(&saved)?
                ));
                publish(saved, &dest, true)?;
                if self.name_snapshot.enabled && !remote.validates_names_at_submit() {
                    remote.check_names(from)?;
                }
                self.ensure_local(from, None)?;
                remote.remove(from, &current)?;
                self.blocked_moves.remove(from);
                if let Err(error) = self.save() {
                    self.blocked_moves.insert(from.into(), blocked);
                    return Err(error);
                }
                return Ok(());
            }
            if blocked.targets.len() != 1 {
                return Err("无法唯一确定移动目标，请先核对本地条目".into());
            }
            let (to, original) = blocked.targets.iter().next().unwrap();
            if self.local_id(from)?.is_some() || !self.local_id(to)?.is_some_and(|id| original.same_object(id)) {
                return Err("原条目或目标已变化".into());
            }
            match action {
                NameRecoveryAction::Export => return self.export_rename_recovery(from, to).map(|_| ()),
                NameRecoveryAction::RestoreLocal => self.rename_local_no_replace(to, from)?,
                NameRecoveryAction::ContinueOrdinary => return Err("原生移动不能自动复制后删除".into()),
                NameRecoveryAction::DeleteRemote { .. } => return Err("当前状态不允许删除远端原件".into()),
                NameRecoveryAction::Retry => {
                    if self.mode == Mode::DownloadOnly || self.preserve_remote_originals {
                        return Err("当前模式不能提交 NAS 移动".into());
                    }
                    let (local, _) = self.local_scan()?;
                    let tree = self.scan_for_renames(remote, &BTreeMap::from([(from.into(), to.clone())]), true)?;
                    self.blocked_moves.remove(from);
                    let result = self.prepare_native_moves(&local, &tree, BTreeMap::from([
                        (from.into(), BTreeSet::from([to.clone()]))
                    ]));
                    if !self.pending_renames.contains_key(from) && !self.blocked_moves.contains_key(from) {
                        self.blocked_moves.insert(from.into(), blocked);
                    }
                    result?;
                    if let Some(blocked) = self.blocked_moves.get(from) { return Err(blocked.reason.to_string()); }
                    return Ok(());
                }
            }
            self.blocked_moves.remove(from);
            if let Err(error) = self.save() {
                self.blocked_moves.insert(from.into(), blocked);
                return Err(error);
            }
            return Ok(());
        }
        let selected = self.pending_renames.get(from).cloned();
        if matches!(action, NameRecoveryAction::Export) {
            let related = selected.as_ref().map_or(from, |op| {
                if op.kind == Some(RenameKind::UserRepair) && !self.root.join(&op.to).exists() { from } else { op.to.as_str() }
            });
            self.export_rename_recovery(from, related)?;
            return Ok(());
        }
        let Some(mut intent) = selected else { return Ok(()); };
        if matches!(action, NameRecoveryAction::Retry) && intent.phase != Some(RenamePhase::CancelledNoSend) {
            // The next ordinary round will only do the recovery appropriate to the persisted phase.
            return Ok(());
        }
        if intent.phase != Some(RenamePhase::CancelledNoSend) {
            return Err("改名尚未核实或清理完成，仅可重新核实".into());
        }
        if intent.kind == Some(RenameKind::UserRepair) {
            return Err("请重新选择独立名称以创建新的修复请求".into());
        }
        if self.local_id(from)?.is_some() || !self.local_id(&intent.to)?
            .is_some_and(|id| intent.local_id.same_object(id))
        {
            return Err("原条目或目标已变化".into());
        }
        match action {
            NameRecoveryAction::RestoreLocal => {
                self.rename_local_no_replace(&intent.to, from)?;
                self.remove_cancelled_rename(intent)
            }
            NameRecoveryAction::ContinueOrdinary => {
                if intent.kind == Some(RenameKind::NativeMove) { return Err("原生移动不能自动复制后删除".into()); }
                if self.name_snapshot.enabled || self.mode == Mode::DownloadOnly || self.preserve_remote_originals {
                    return Err("请关闭实验性名称策略并核对同步模式，再按普通同步继续".into());
                }
                let remote_tree = remote.scan_all()?;
                if remote_tree.keys().any(|path| path_within(path, &intent.to))
                    || self.baseline.iter().any(|(path, pair)| path_within(path, &intent.to)
                        && (pair.local.is_some() || pair.remote.is_some()))
                {
                    return Err("NAS 目标已存在，请选择独立名称".into());
                }
                self.export_rename_recovery(from, &intent.to)?;
                let remote_tree = remote.scan_all()?;
                if remote_tree.keys().any(|path| path_within(path, &intent.to)) || self.local_id(from)?.is_some()
                    || !self.local_id(&intent.to)?.is_some_and(|id| intent.local_id.same_object(id))
                {
                    return Err("备份期间原条目或目标已变化".into());
                }
                self.rename_pairs.clear();
                let inserted = self.ordinary_rename_exceptions.insert(from.to_owned());
                if let Err(error) = self.save() {
                    if inserted { self.ordinary_rename_exceptions.remove(from); }
                    return Err(error);
                }
                Ok(())
            }
            NameRecoveryAction::Retry => {
                let native = intent.kind == Some(RenameKind::NativeMove);
                if !native && !self.name_snapshot.enabled { return Err("实验性远端改名已关闭".into()); }
                if self.mode == Mode::DownloadOnly || self.preserve_remote_originals {
                    return Err("当前模式不能提交 NAS 移动".into());
                }
                if native { intent.local_parents = self.move_parents(from, &intent.to)?; }
                let mappings = BTreeMap::from([(from.to_owned(), intent.to.clone())]);
                let tree = self.scan_for_renames(remote, &mappings, true)?;
                if tree.contains_key(&intent.to) { return Err("NAS 目标已存在".into()); }
                if native {
                    intent.remote_parents = intent.local_parents.keys().filter_map(|path| {
                        tree.get(path).filter(|e| e.is_dir)?.directory_birth_time
                            .filter(|time| *time != 0).map(|time| (path.clone(), time))
                    }).collect();
                }
                let source = tree.get(from).ok_or("NAS 原条目不存在")?;
                if remote_stamp(source) != remote_stamp(&intent.expected) {
                    return Err("NAS 原条目已变化，请先还原或核对数据".into());
                }
                intent.expected = source.clone();
                intent.id = super::client::uuid()?;
                intent.phase = Some(RenamePhase::Queued);
                if !native { intent.kind = Some(RenameKind::CaseOptimization); }
                intent.cancelled = None;
                intent.ordinary_targets.clear();
                let ordinary = self.ordinary_rename_exceptions.remove(from);
                if let Err(error) = self.retain_rename(&intent) {
                    if ordinary { self.ordinary_rename_exceptions.insert(from.to_owned()); }
                    return Err(error);
                }
                Ok(())
            }
            NameRecoveryAction::Export => unreachable!(),
            NameRecoveryAction::DeleteRemote { .. } => Err("只有已确认的过滤移动阻断才能删除远端原件".into()),
        }
    }

    fn name_recovery_issues(&mut self) -> Vec<NameIssue> {
        let enabled = self.name_snapshot.enabled;
        let mut issues = Vec::new();
        for (from, detail) in &self.name_issues {
            if self.pending_renames.contains_key(from) || self.completed_receipts.contains_key(from)
                || self.blocked_moves.contains_key(from) { continue; }
            let (parent, original) = from.rsplit_once('/').unwrap_or(("", from));
            let to = enabled.then(|| {
                let key = compatible_key(original);
                self.observed_remote_names.iter().chain(self.observed_local_names.iter()).find(|path| {
                    let (p, name) = path.rsplit_once('/').unwrap_or(("", path));
                    *path != from && p == parent && compatible_key(name) == key
                }).cloned()
            }).flatten();
            let object = self.local_id(from).ok().flatten().map(LocalObjectIdentity::from);
            issues.push(NameIssue {
                from: from.clone(), to, detail: detail.clone(),
                state: if enabled { NameIssueState::Collision } else { NameIssueState::Legacy },
                repair_allowed: object.is_some() && self.mode != Mode::DownloadOnly && !self.preserve_remote_originals,
                object, enabled, adopt_allowed: false, local_restore_allowed: false, ordinary_continue_allowed: false,
                remote_delete_allowed: false, remote_delete_plan_id: None,
            });
        }
        self.filtered_delete_plans.clear();
        for blocked in self.blocked_moves.values() {
            let unique = blocked.targets.len() == 1;
            let plan = self.filtered_delete_plan(&blocked.from, blocked);
            if let Some(evidence) = plan {
                let token = super::client::uuid().unwrap_or_default();
                self.filtered_delete_plans.insert(blocked.from.clone(), token.clone());
                issues.push(NameIssue {
                    from: blocked.from.clone(), to: unique.then(|| blocked.targets.keys().next().unwrap().clone()),
                    detail: blocked.reason.to_string(), state: NameIssueState::NotSubmitted,
                    object: None, enabled: true, repair_allowed: false, adopt_allowed: false,
                    local_restore_allowed: unique, ordinary_continue_allowed: false,
                    remote_delete_allowed: true, remote_delete_plan_id: Some(token),
                });
                let _ = evidence;
                continue;
            }
            issues.push(NameIssue {
                from: blocked.from.clone(), to: unique.then(|| blocked.targets.keys().next().unwrap().clone()),
                detail: blocked.reason.to_string(), state: NameIssueState::NotSubmitted,
                object: None, enabled: true, repair_allowed: false, adopt_allowed: false,
                local_restore_allowed: unique, ordinary_continue_allowed: false,
                remote_delete_allowed: plan.is_some(), remote_delete_plan_id: plan,
            });
        }
        for operation in self.pending_renames.values() {
            let state = match operation.phase {
                None => NameIssueState::Legacy,
                Some(RenamePhase::CancelledNoSend) => NameIssueState::NotSubmitted,
                Some(RenamePhase::CleanupOnly) => NameIssueState::Cleanup,
                _ => NameIssueState::Pending,
            };
            let repair = operation.kind == Some(RenameKind::UserRepair);
            let enabled = enabled || operation.kind == Some(RenameKind::NativeMove);
            let cancelled = state == NameIssueState::NotSubmitted;
            let object = repair.then(|| self.local_id(&operation.from).ok().flatten().map(LocalObjectIdentity::from)).flatten();
            issues.push(NameIssue {
                from: operation.from.clone(), to: Some(operation.to.clone()),
                detail: operation.cancelled.as_ref().map(ToString::to_string).unwrap_or_else(|| {
                    if state == NameIssueState::Legacy {
                        if operation.attempted { "遗留记录曾尝试提交，缺少绑定的操作 ID".into() }
                        else { "遗留记录缺少可核实的准备阶段或所有者".into() }
                    } else { "改名状态待核实".into() }
                }),
                state, repair_allowed: repair && cancelled && object.is_some(), object, enabled, adopt_allowed: false,
                local_restore_allowed: cancelled && !repair, ordinary_continue_allowed: cancelled && !repair && !enabled,
                remote_delete_allowed: false, remote_delete_plan_id: None,
            });
        }
        for completed in self.completed_receipts.values() {
            issues.push(NameIssue {
                from: completed.from.clone(), to: Some(completed.to.clone()),
                detail: if completed.receipt.is_some() { "等待已核实改名的收据清理".into() } else { "缺少遗留改名回执".into() },
                state: NameIssueState::Cleanup, object: None, repair_allowed: false, adopt_allowed: false, enabled,
                local_restore_allowed: false, ordinary_continue_allowed: false,
                remote_delete_allowed: false, remote_delete_plan_id: None,
            });
        }
        issues
    }

    /// Re-list each ancestor's siblings immediately before local publication
    /// or removal. Exclusions never hide existence from this check.
    fn check_local_names(&self, p: &str) -> Result<(), String> {
        self.path(p)?;
        if !self.name_snapshot.enabled { return Ok(()); }
        let mut names = Vec::new();
        let mut parent = self.root.clone();
        for part in p.split('/') {
            match fs::read_dir(&parent) {
                Ok(entries) => {
                    for entry in entries {
                        let entry = entry.map_err(io)?;
                        let path = entry.path();
                        let relative = path
                            .strip_prefix(&self.root)
                            .map_err(|e| e.to_string())?
                            .to_str()
                            .ok_or("路径不是UTF-8")?
                            .to_owned();
                        names.push((relative, false));
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(e) => return Err(io(e)),
            }
            parent.push(part);
        }
        NameIndex::new(names).check(p)
    }
    fn remote_current(
        remote: &mut dyn RemoteFs,
        p: &str,
        expected: Option<&RemoteEntry>,
    ) -> Result<(), String> {
        if remote.stat(p)?.as_ref() != expected {
            return Err("NAS文件在扫描后改变；保留后重试".into());
        }
        Ok(())
    }
    fn download(
        &mut self,
        remote: &mut dyn RemoteFs,
        p: &str,
        local: Option<&Stamp>,
        expected: &RemoteEntry,
        report: &mut Report,
    ) -> Result<(), String> {
        let tracked = self.progress.lock().unwrap().is_active(p);
        if tracked {
            self.download_file(remote, p, local, expected, report)
        } else {
            super::progress::download(self.progress.clone(), p, expected.size, || {
                self.download_file(remote, p, local, expected, report)
            })
        }
    }
    fn download_file(
        &mut self,
        remote: &mut dyn RemoteFs,
        p: &str,
        local: Option<&Stamp>,
        expected: &RemoteEntry,
        report: &mut Report,
    ) -> Result<(), String> {
        let basis = self.basis_path(p);
        Self::remote_current(remote, p, Some(expected))?;
        let (download, t) = verified_download(
            remote,
            expected,
            basis.is_file().then_some(basis.as_path()),
            &self.state.join("basis"),
        )?;
        let dest = self.path(p)?;
        let copy = copy_output_in(dest.parent().ok_or("文件没有父目录")?, &download)?;
        if self.name_snapshot.enabled {
            remote.check_names(p)?;
        }
        if local.is_some() {
            // Tie the inherited permissions to the file checked by ensure_local.
            let target = fs::symlink_metadata(&dest).map_err(io)?;
            if !target.file_type().is_file() {
                return Err(format!("覆盖目标不是普通文件：{}", dest.display()));
            }
            self.ensure_local(p, local)?;
            let staged = File::open(&copy).map_err(io)?;
            staged
                .set_permissions(fs::Permissions::from_mode(target.mode() & 0o777))
                .map_err(io)?;
            staged.sync_all().map_err(io)?;
            let again = fs::symlink_metadata(&dest).map_err(io)?;
            if file_key(&again) != file_key(&target) {
                return Err("本地文件在扫描后改变；保留后重试".into());
            }
            persist_staged(copy, &dest, true)?;
        } else {
            self.ensure_local(p, local)?;
            publish(copy, &dest, false)?;
        }
        self.update_basis(p, download)?;
        report.downloaded += 1;
        report.wire_bytes += t.wire_bytes;
        if t.delta {
            report.delta_saved_bytes += expected.size.saturating_sub(t.wire_bytes);
        }
        report.record_event(p, "dl");
        Ok(())
    }
    fn upload(
        &mut self,
        remote: &mut dyn RemoteFs,
        p: &str,
        local: &Stamp,
        expected: Option<&RemoteEntry>,
        report: &mut Report,
    ) -> Result<(), String> {
        let tracked = self.progress.lock().unwrap().is_active(p);
        if tracked {
            self.upload_file(remote, p, local, expected, report)
        } else {
            super::progress::upload(self.progress.clone(), p, || {
                self.upload_file(remote, p, local, expected, report)
            })
        }
    }
    fn upload_file(
        &mut self,
        remote: &mut dyn RemoteFs,
        p: &str,
        local: &Stamp,
        expected: Option<&RemoteEntry>,
        report: &mut Report,
    ) -> Result<(), String> {
        if self.preserve_remote_originals && expected.is_some() {
            return Err("保留 NAS 原件时只能上传新文件".into());
        }
        let basis = self.basis_path(p);
        let upload = copy_in(&self.state.join("basis"), &self.path(p)?)?;
        if file_stamp(&upload)?.as_ref() != Some(local) {
            return Err("上传暂存时本地文件发生变化".into());
        }
        if let Some(original) = expected {
            let recovery = self.state.join("recovery");
            let dest = recovery.join(format!("{}-{}", digest(p.as_bytes()), original.fingerprint));
            if !matches_entry(&dest, original)? {
                let old = if matches_entry(&basis, original)? {
                    copy_in(&recovery, &basis)?
                } else {
                    let (old, t) = verified_download(remote, original, None, &recovery)?;
                    report.wire_bytes += t.wire_bytes;
                    old
                };
                publish(old, &dest, true)?;
            }
        }
        self.ensure_local(p, Some(local))?;
        Self::remote_current(remote, p, expected)?;
        if self.name_snapshot.enabled && !remote.validates_names_at_submit() { remote.check_names(p)?; }
        let t = remote.write_from(p, &upload, expected)?;
        self.update_basis(p, upload)?;
        report.uploaded += 1;
        report.wire_bytes += t.wire_bytes;
        if t.delta {
            report.delta_saved_bytes += local.size.saturating_sub(t.wire_bytes);
        }
        report.record_event(p, "up");
        Ok(())
    }
    /// Default conflict branch: persist the local source stamp and one fixed
    /// copy name in `pending_copies` before any file is written. Retries reuse
    /// that reservation while the source and the copy still verify; a changed
    /// source or a user-modified copy is kept and gets a new reservation.
    fn default_conflict_copy(
        &mut self,
        remote: &mut dyn RemoteFs,
        path: &str,
        local: &Stamp,
        report: &mut Report,
    ) -> Result<(), String> {
        let existing = self.pending_copies.get(path).cloned();
        let mut reuse = None;
        let mut needs_new = false;
        if let Some((stamp, name)) = &existing {
            if stamp == local {
                match file_stamp(&self.path(name)?)? {
                    Some(copy_stamp) if copy_stamp == *local => reuse = Some(name.clone()),
                    Some(_) => needs_new = true, // user-modified copy: keep it, re-decide
                    None => reuse = Some(name.clone()), // recorded but not yet written
                }
            } else {
                needs_new = true; // source changed: keep the old copy and re-decide
            }
        }
        let name = if let Some(name) = reuse {
            name
        } else {
            let _ = needs_new;
            let name = revision_name(path)?;
            // Persist the source stamp and the fixed target before publication.
            self.pending_copies.insert(path.to_owned(), (local.clone(), name.clone()));
            self.save()?;
            name
        };
        let dest = self.path(&name)?;
        if file_stamp(&dest)?.is_none() {
            let staged = copy_in(dest.parent().ok_or("文件没有父目录")?, &self.path(path)?)?;
            if file_stamp(&staged)?.as_ref() != Some(local) {
                return Err("保留冲突副本时本地文件发生变化".into());
            }
            self.check_local_names(&name)?;
            publish_with_mode(staged, &dest, false, fs::metadata(self.path(path)?).map_err(io)?.mode() & 0o777)?;
        }
        if self.mode != Mode::DownloadOnly {
            if remote.stat(&name)?.is_none() {
                self.upload(remote, &name, local, None, report)?;
            }
        }
        report.record_event(&name, "conflict");
        Ok(())
    }
    fn protected_copy(
        &mut self,
        remote: &mut dyn RemoteFs,
        path: &str,
        local: &Stamp,
        report: &mut Report,
    ) -> Result<String, String> {
        let candidate = self
            .pending_copies
            .get(path)
            .filter(|(stamp, _)| stamp == local)
            .map(|(_, name)| name.clone());
        let copy = if let Some(candidate) = candidate {
            candidate
        } else {
            let name = revision_name(path)?;
            self.pending_copies
                .insert(path.to_owned(), (local.clone(), name.clone()));
            name
        };
        // Persist even when reusing an in-memory reservation: its previous save
        // may have failed before any sibling was published.
        self.save()?;
        let dest = self.path(&copy)?;
        if let Some(existing) = file_stamp(&dest)? {
            if existing != *local {
                return Err(format!("冲突副本已被修改，已保留：{copy}"));
            }
        } else {
            let staged = copy_in(dest.parent().ok_or("文件没有父目录")?, &self.path(path)?)?;
            if file_stamp(&staged)?.as_ref() != Some(local) {
                return Err("保留冲突副本时本地文件发生变化".into());
            }
            publish_with_mode(staged, &dest, false, fs::metadata(self.path(path)?).map_err(io)?.mode() & 0o777)?;
        }
        if self.mode != Mode::DownloadOnly {
            if remote.stat(&copy)?.is_none() {
                self.upload(remote, &copy, local, None, report)?;
            }
            if remote.stat(&copy)?.as_ref().map(remote_stamp).as_ref() != Some(local) {
                return Err(format!("NAS 冲突副本签名不符，已保留两侧内容：{copy}"));
            }
        }
        self.ensure_local(&copy, Some(local))?;
        report.record_event(&copy, "conflict");
        Ok(copy)
    }
    fn conflict(
        &mut self,
        remote: &mut dyn RemoteFs,
        p: &str,
        pair: &Pair,
        r: Option<&RemoteEntry>,
        report: &mut Report,
    ) -> Result<(), String> {
        if pair.local.as_ref().is_some_and(|s| s.directory)
            || pair.remote.as_ref().is_some_and(|s| s.directory)
        {
            return Err("目录或类型冲突，保留两侧目录并等待处理".into());
        }
        if let Some(local) = &pair.local {
            if self.mode == Mode::UploadOnly || r.is_some() {
                if self.preserve_remote_originals {
                    self.protected_copy(remote, p, local, report)?;
                } else {
                    self.default_conflict_copy(remote, p, local, report)?;
                }
            }
        }
        if self.mode != Mode::UploadOnly {
            if let Some(entry) = r {
                self.download(remote, p, pair.local.as_ref(), entry, report)?;
            } else if let Some(local) = &pair.local {
                self.upload(remote, p, local, None, report)?;
            }
        }
        report.conflicts += 1;
        report.record_event(p, "conflict");
        Ok(())
    }
    /// Timing of the latest round's main observation, also after a failed round.
    pub(crate) fn scan_timing(&self) -> Option<ScanTiming> {
        self.scan_timing
    }
    pub fn run(&mut self, remote: &mut dyn RemoteFs) -> Result<Report, String> {
        self.run_with_checked(remote, || {})
    }

    pub(crate) fn approve_remote_deletes_once(&mut self, plan_id: String) {
        self.remote_delete_approval = Some(plan_id);
    }

    fn name_blocks_sync(&self, names: Option<&NameIndex>, path: &str) -> bool {
        names.is_some_and(|names| names.blocked(path)) || self.legacy_name_blocked(path)
    }

    fn remote_delete_plan<'a>(
        &self,
        candidates: impl Iterator<Item = &'a RemoteEntry>,
        baseline: &Ledger,
    ) -> Result<Option<BlockedRemoteDeletes>, String> {
        if self.mode != Mode::TwoWay || self.preserve_remote_originals {
            return Ok(None);
        }
        let limit = (baseline.values().filter(|pair| pair.remote.is_some()).count() / 5).max(5);
        let mut candidates: Vec<_> = candidates.collect();
        if candidates.len() <= limit {
            return Ok(None);
        }
        candidates.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        let plan = serde_json::to_vec(&(
            &self.identity, &self.root, self.root_identity, &self.state, &candidates,
        )).map_err(|error| error.to_string())?;
        Ok(Some(BlockedRemoteDeletes {
            count: candidates.len(),
            limit,
            sample_paths: candidates.iter().take(20).map(|entry| entry.path.clone()).collect(),
            plan_id: digest(&plan),
        }))
    }

    /// Hand off lifecycle feedback once scanning and planning are complete.
    pub(crate) fn run_with_checked(&mut self, remote: &mut dyn RemoteFs, checked: impl FnOnce()) -> Result<Report, String> {
        let approval = self.remote_delete_approval.take();
        // Diagnostic only: where this round's observation time went.
        self.scan_timing = None;
        let mut timing = ScanTiming::default();
        // Neither failed side is ever represented as an empty tree.
        self.verify_root()?;
        self.check_ledger_durability()?;
        // A mode transition that reached Exported (or crashed in PreparingOrdinary)
        // prepares the ordinary ledger from persisted evidence before any
        // reconciliation, using its own complete local and remote scan.
        self.apply_transition_migration(remote)?;
        let policy_read = self.name_policy.current();
        self.name_snapshot = policy_read.snapshot;
        remote.set_name_policy_snapshot(self.name_snapshot);
        if !self.state.join("ledger.json").exists() { self.save()?; }
        // Tasks can reuse the connection after leaving an on-demand mount.
        // Reconciliation compares canonical local and remote fingerprints.
        remote.set_demand_mode(false);
        let mut report = Report { log_sink: self.log_sink.clone(), ..Report::default() };
        if let Some(detail) = policy_read.diagnostic { report.record_error("", detail); }
        let receipts = self.completed_receipts.values().map(|receipt| (receipt.from.clone(), receipt.to.clone())).collect::<Vec<_>>();
        for from in self.completed_receipts.keys().cloned().collect::<Vec<_>>() {
            self.finish_receipt(remote, &from, &mut report);
            self.check_ledger_durability()?;
        }
        let full_local_scan = self.local_snapshot.is_none() || approval.is_some();
        let local_scan = std::time::Instant::now();
        let (mut local, mut excluded) = if approval.is_some() {
            let snapshot = self.local_scan()?;
            for (path, base) in &self.baseline {
                if base.remote.is_some() && !snapshot.0.contains_key(path) {
                    remote.invalidate_stamp(path);
                }
            }
            snapshot
        } else {
            self.scan_changed()?
        };
        timing.local = local_scan.elapsed();
        self.release_undone_moves(&local)?;
        self.reconcile_filtered_moves(remote, &local, &mut report)?;
        let candidates = self.name_snapshot.enabled.then(|| RenameCandidates::from_snapshot(&local));
        let moves = if self.mode != Mode::DownloadOnly && !self.preserve_remote_originals {
            self.native_move_candidates(&local)?
        } else { BTreeMap::new() };
        let mut mappings = self.rename_scan_mappings(&local, candidates.as_ref(), &moves)?;
        mappings.extend(receipts);
        // Keep the round's own observation before a later lookup replaces it.
        let observation = std::time::Instant::now();
        let tree = self.scan_for_renames(remote, &mappings, approval.is_some());
        timing.remote = observation.elapsed();
        timing.remote_stats = remote.startup_scan_stats();
        self.scan_timing = Some(timing);
        let mut remote_tree = tree?;
        self.verify_root()?;
        if full_local_scan {
            self.repair_stale_basis_refs(&local, &remote_tree, &excluded, &moves)?;
        }
        self.prepare_native_moves(&local, &remote_tree, moves)?;
        self.prepare_renames(&local, &remote_tree, candidates.as_ref())?;
        self.process_renames(remote, &mut remote_tree, &mut report)?;
        if self.local_snapshot.is_none() {
            let local_scan = std::time::Instant::now();
            let rescanned = self.local_scan();
            if let Some(timing) = self.scan_timing.as_mut() {
                timing.local += local_scan.elapsed();
            }
            (local, excluded) = rescanned?;
        }
        let mut ordinary_renames = BTreeMap::new();
        for from in &self.ordinary_rename_exceptions {
            let Some(intent) = self.pending_renames.get(from) else { continue; };
            if intent.phase != Some(RenamePhase::CancelledNoSend) { continue; }
            let result = if excluded.iter().any(|path| path_within(path, &intent.to)) {
                Err("普通同步目标包含被排除的本地条目".into())
            } else {
                self.ordinary_rename_allowed(intent, &local, &remote_tree, false)
            };
            match result {
                Ok(()) => { ordinary_renames.insert(from.clone(), intent.clone()); }
                Err(error) => report.record_error(from, format!("{from}：{error}")),
            }
        }
        let names = if self.name_snapshot.enabled { Some(self.name_index(&remote_tree)?) } else { None };
        let mut issues = names.as_ref().map(|n| n.issues().clone()).unwrap_or_else(||
            self.name_issues.iter().filter(|(p, _)| self.legacy_name_blocked(p)).map(|(p, e)| (p.clone(), e.clone())).collect());
        for path in self.baseline.keys() {
            if self.local_names.contains_key(path) || remote_tree.contains_key(path) {
                if let Some(index) = &names {
                    if let Err(issue) = index.check(path) { issues.insert(path.clone(), issue); }
                }
            }
        }
        let unique: std::collections::BTreeSet<_> = issues.values().cloned().collect();
        report.conflicts += unique.len();
        let previous: std::collections::BTreeSet<_> = self.name_issues.values().cloned().collect();
        for issue in unique.difference(&previous) {
            report.record_error("", issue.clone());
        }
        for (path, _) in &self.name_issues {
            if !issues.contains_key(path) {
                report.record_event(path, "name-recovered");
            }
        }
        if issues != self.name_issues {
            self.name_issues = issues;
            self.save()?;
        }
        excluded.extend(
            remote_tree
                .iter()
                .filter(|(p, s)| {
                    self.filter
                        .exclude(p, if s.is_dir { None } else { Some(s.size) })
                        .is_some()
                })
                .map(|(p, _)| p.clone()),
        );
        let included = |p: &str| {
            !excluded
                .iter()
                .any(|x| p == x || p.starts_with(&format!("{x}/")))
        };
        local.retain(|p, _| included(p));
        remote_tree.retain(|p, _| included(p));
        let mut planning_base = self.baseline.clone();
        planning_base.retain(|p, _| included(p));
        let mut current = Ledger::new();
        for (p, s) in &local {
            current.entry(p.clone()).or_default().local = Some(s.clone());
        }
        for (p, s) in &mut remote_tree {
            if s.content_hash.is_none() {
                if let Some(hash) = self.baseline.get(p).filter(|before| before.remote.as_ref() == Some(&remote_stamp(s))
                    && before.remote_revision == s.server_revision).and_then(|before| before.remote_content_hash.clone()) {
                    remote.remember_content(p, s, hash.clone())?;
                    s.content_hash = Some(hash);
                }
            }
            let pair = current.entry(p.clone()).or_default();
            pair.remote = Some(remote_stamp(s));
            pair.remote_revision = s.server_revision;
            pair.remote_content_hash = s.content_hash.clone();
        }
        let mut operations = super::reconcile::plan(self.mode, &planning_base, &current);
        if self.conflict_preference == crate::model::ConflictPreference::Local
            && !self.preserve_remote_originals && self.mode != Mode::DownloadOnly {
            for op in &mut operations {
                if let Operation::Conflict(path) = op {
                    // Established file conflicts only. Fresh collisions, directories and
                    // deletions retain their existing conservative recovery behavior.
                    let guarded = remote_tree.get(path).is_some_and(|r| !r.is_dir && r.server_revision.is_some())
                        && current.get(path).and_then(|p| p.local.as_ref()).is_some_and(|s| !s.directory)
                        && planning_base.get(path).is_some_and(|p| p.local.is_some() && p.remote.is_some());
                    if guarded { *op = Operation::Upload(path.clone()); }
                }
            }
        }
        if self.preserve_remote_originals {
            for op in &mut operations {
                if let Operation::Upload(p) = op {
                    if remote_tree.contains_key(p) {
                        *op = Operation::Conflict(p.clone());
                    }
                } else if let Operation::Accept(p) = op {
                    // Upload-only normally accepts deletion silently. Surface it once.
                    if self.mode == Mode::UploadOnly
                        && local.get(p).is_none()
                        && remote_tree.contains_key(p)
                        && planning_base.get(p).is_some_and(|b| b.local.is_some())
                    {
                        *op = Operation::DeleteRemote(p.clone());
                    }
                }
            }
        }
        if self.mode == Mode::UploadOnly {
            self.ensure_upload_only_parents(&mut operations, &remote_tree, &mut report);
        }
        let deletes = operations.iter().filter_map(|operation| {
            let Operation::DeleteRemote(path) = operation else { return None };
            if self.move_blocks_ancestor(path) && !self.ordinary_rename_exceptions.contains(path) { return None; }
            let ordinary = ordinary_renames.values().find(|intent|
                path_within(path, &intent.from) || path_within(path, &intent.to));
            if let Some(intent) = ordinary {
                if !path_within(path, &intent.from) { return None; }
            } else if self.name_blocks_sync(names.as_ref(), path) {
                return None;
            }
            remote_tree.get(path).filter(|entry| !entry.is_dir || remote.supports_directory_remove())
        });
        let delete_plan = self.remote_delete_plan(deletes, &planning_base)?;
        match delete_plan {
            Some(plan) if approval.as_deref() != Some(plan.plan_id.as_str()) => {
                report.name_issues = self.name_recovery_issues();
                report.blocked_remote_deletes = Some(plan);
                checked();
                return Ok(report);
            }
            None if approval.is_some() => {
                report.name_issues = self.name_recovery_issues();
                report.stale_remote_delete_approval = true;
                report.record_error("", "删除计划已过期，请重新检查同步任务".into());
                checked();
                return Ok(report);
            }
            _ => {}
        }
        let blocked: Vec<String> = operations
            .iter()
            .filter_map(|op| match op {
                Operation::Conflict(p)
                    if current.get(p).is_some_and(|x| {
                        x.local
                            .as_ref()
                            .or(x.remote.as_ref())
                            .is_some_and(|s| s.directory)
                    }) =>
                {
                    Some(p.clone())
                }
                _ => None,
            })
            .collect();
        operations.sort_by_key(|op| match op {
            Operation::MkdirLocal(p) | Operation::MkdirRemote(p) => {
                (0, p.matches('/').count(), p.clone())
            }
            Operation::Conflict(p) => (1, 0, p.clone()),
            Operation::DeleteLocal(p) | Operation::DeleteRemote(p) => {
                (3, usize::MAX - p.matches('/').count(), p.clone())
            }
            Operation::Accept(p) if ordinary_renames.keys().any(|from| path_within(p, from)) => {
                (3, usize::MAX - p.matches('/').count(), p.clone())
            }
            Operation::Upload(p) | Operation::Download(p) | Operation::Accept(p) => {
                (2, 0, p.clone())
            }
        });
        // The owning operation completes a previously reserved sibling. Its
        // independent scan entry may still describe the state before the retry.
        let reserved_copies: std::collections::BTreeSet<_> = self
            .pending_copies
            .iter()
            .filter(|(p, (stamp, _))| {
                self.preserve_remote_originals && local.get(*p) == Some(stamp)
            })
            .map(|(_, (_, name))| name.clone())
            .collect();
        let mut observed_changes = false;
        let mut identities_changed = false;
        let mut ordinary_targets_verified = BTreeMap::new();
        let mut refused_parents: Vec<String> = Vec::new();
        checked();
        for op in operations {
            crate::traffic::checkpoint().map_err(io)?;
            let p = match &op {
                Operation::Upload(p)
                | Operation::Download(p)
                | Operation::DeleteLocal(p)
                | Operation::DeleteRemote(p)
                | Operation::MkdirLocal(p)
                | Operation::MkdirRemote(p)
                | Operation::Conflict(p)
                | Operation::Accept(p) => p.clone(),
            };
            if reserved_copies.contains(&p) {
                continue;
            }
            if !refused_parents.is_empty() && matches!(op, Operation::Upload(_) | Operation::MkdirRemote(_))
                && refused_parents.iter().any(|dir| p.starts_with(&format!("{dir}/")))
            {
                report.failed += 1;
                report.record_error(&p, format!("{p}：上级目录创建失败，跳过"));
                continue;
            }
            let parent_dependency = self.move_blocks_ancestor(&p) && !self.ordinary_rename_exceptions.contains(&p);
            if parent_dependency && !matches!(op, Operation::Accept(_) | Operation::MkdirRemote(_)) {
                continue;
            }
            if parent_dependency && matches!(op, Operation::MkdirRemote(_)) && !self.pending_renames.values()
                .any(|intent| intent.kind == Some(RenameKind::NativeMove) && intent.phase == Some(RenamePhase::Queued)
                    && path_within(&intent.to, &p)) { continue; }
            let pair = current.get(&p).cloned().unwrap_or_default();
            let ordinary = ordinary_renames.values().find(|intent|
                path_within(&p, &intent.from) || path_within(&p, &intent.to));
            let ordinary_source = ordinary.filter(|intent| path_within(&p, &intent.from));
            if let Some(intent) = ordinary {
                if ordinary_source.is_some() {
                    if !matches!(op, Operation::DeleteRemote(_) | Operation::Accept(_)) { continue; }
                    if pair.local.is_some() { continue; }
                    if let std::collections::btree_map::Entry::Vacant(slot) =
                        ordinary_targets_verified.entry(intent.from.clone())
                    {
                        let current_intent = &self.pending_renames[&intent.from];
                        let result = remote.scan_all()
                            .and_then(|tree| self.ordinary_rename_allowed(current_intent, &local, &tree, true));
                        if let Err(error) = &result { report.record_error(&intent.from, format!("{}：{error}", intent.from)); }
                        slot.insert(result.is_ok());
                    }
                    if !ordinary_targets_verified[&intent.from] { continue; }
                } else if !matches!(op, Operation::Upload(_) | Operation::MkdirRemote(_) | Operation::Accept(_))
                    || pair.local.is_none() || pair.remote.is_some() && !matches!(op, Operation::Accept(_))
                {
                    continue;
                } else if !matches!(op, Operation::Accept(_)) && p != intent.to {
                    let parent = p.rsplit_once('/').map(|(parent, _)| parent).unwrap_or("");
                    if self.pending_renames[&intent.from].ordinary_targets.get(parent).is_none() {
                        continue;
                    }
                }
            }
            let resolved_absent = ordinary.is_none() && matches!(op, Operation::Accept(_))
                && pair == Pair::default()
                && self
                    .resolved_absent_names
                    .iter()
                    .any(|root| p == *root || p.starts_with(&format!("{root}/")));
            if resolved_absent && !self.rename_blocked(&p) {
                // Both spellings were independently observed on the same side.
                // Accepting the now-absent old object is safe and does not touch
                // its surviving compatible sibling.
                let result = (|| -> Result<(), String> {
                    if file_stamp(&self.path(&p)?)?.is_some() || remote.stat(&p)?.is_some() {
                        return Err("已移除的名称重新出现；保留旧基准".into());
                    }
                    let old = self.baseline.insert(p.clone(), Pair::default());
                    let old_id = self.baseline_ids.remove(&p);
                    if let Err(e) = self.save() {
                        if let Some(old) = old {
                            self.baseline.insert(p.clone(), old);
                        } else {
                            self.baseline.remove(&p);
                        }
                        if let Some(id) = old_id {
                            self.baseline_ids.insert(p.clone(), id);
                        }
                        return Err(e);
                    }
                    Ok(())
                })();
                if let Err(e) = result {
                    report.failed += 1;
                    report.record_error(&p, format!("{p}：{e}"));
                }
                continue;
            }
            if ordinary.is_none() && self.name_blocks_sync(names.as_ref(), &p) {
                continue;
            }
            let same_contents = matches!(op, Operation::Accept(_)) && pair.local.is_some() && pair.local == pair.remote;
            // Per-item fault tolerance: a pre-epoch local time skips timestamp
            // sync but keeps the content baseline; other metadata errors go to
            // this item's failure branch instead of aborting the whole round.
            let metadata_now_result: Result<Option<MetadataPair>, String> = (|| {
                let Some((_, entry)) = pair.local.as_ref().filter(|stamp| same_contents && !stamp.directory)
                    .zip(remote_tree.get(&p).filter(|entry| !entry.is_dir)) else { return Ok(None); };
                let meta = fs::symlink_metadata(self.path(&p)?).map_err(io)?;
                let time = meta.modified().map_err(io)?;
                match time.duration_since(std::time::UNIX_EPOCH) {
                    Ok(d) => Ok(Some(MetadataPair { local: d.as_secs(), remote: entry.mtime, pending: None })),
                    Err(_) => Ok(None),
                }
            })();
            let metadata_now = metadata_now_result.as_ref().ok().copied().flatten();
            let metadata_before = self.metadata.get(&p).copied();
            let recovering_time = metadata_before.and_then(|before| before.pending).is_some_and(|intent| {
                self.baseline.get(&p).is_some_and(|base| base.local == pair.local && base.remote == pair.remote)
                    && remote_tree.get(&p).is_some_and(|entry| entry.generation == intent.generation
                        && (entry.mtime == intent.sent || entry.mtime == intent.previous))
            });
            let local_time_changed = metadata_now.zip(metadata_before).is_some_and(|(now,before)| {
                now.local != before.local || recovering_time
            });
            let remote_time_changed = metadata_now.zip(metadata_before).is_some_and(|(now,before)| {
                now.remote != before.remote && !recovering_time
            });
            let different_times = metadata_now.is_some_and(|now| now.local != now.remote);
            let metadata_upload = same_contents && different_times && !self.preserve_remote_originals
                && self.mode != Mode::DownloadOnly && local_time_changed
                && (!remote_time_changed || self.mode == Mode::TwoWay && self.conflict_preference == crate::model::ConflictPreference::Local);
            let metadata_download = same_contents && different_times && !metadata_upload
                && (self.mode == Mode::DownloadOnly || self.mode == Mode::TwoWay && remote_time_changed);
            if matches!(op, Operation::Accept(_))
                && self.baseline.get(&p) == Some(&pair)
                && !self.pending_copies.contains_key(&p)
                && !metadata_download
                && !metadata_upload
                && metadata_now == metadata_before
                && metadata_now_result.is_ok()
            {
                // The remote scan can take long enough for a previously observed local
                // file to change. Check the original inode/ctime before accepting.
                let valid = match &pair.local {
                    Some(stamp) if !stamp.directory => self
                        .fingerprints
                        .get(&p)
                        .zip(fs::symlink_metadata(self.root.join(&p)).ok())
                        .is_some_and(|((key, _), meta)| meta.is_file() && *key == file_key(&meta)),
                    _ => file_stamp(&self.path(&p)?)? == pair.local,
                };
                if !valid {
                    report.failed += 1;
                    report.record_error(&p, format!("{p}：扫描期间本地文件改变，保留旧基准"));
                } else {
                    let id = self.local_id(&p)?;
                    if self.baseline_ids.get(&p).copied() != id {
                        identities_changed = true;
                        if let Some(id) = id {
                            self.baseline_ids.insert(p.clone(), id);
                        } else {
                            self.baseline_ids.remove(&p);
                        }
                    }
                }
                continue;
            }
            // A timestamp alone cannot change the reported file list or sizes.
            let retry_observation = digest(&serde_json::to_vec(&(
                &pair, metadata_now, remote_tree.get(&p), self.local_id(&p).ok().flatten(), self.mode,
                self.preserve_remote_originals, self.conflict_preference, self.name_snapshot,
            )).map_err(|error| error.to_string())?);
            if let Some(error) = self.retries.waiting(&p, &retry_observation, std::time::Instant::now()) {
                report.failed += 1;
                report.record_error(&p, format!("{p}：{error}"));
                continue;
            }
            observed_changes |= !metadata_download;
            let r = remote_tree.get(&p);
            let wanted = match &op {
                Operation::Upload(_) => Pair { remote_content_hash: None,
                    remote_revision: None,
                    local: pair.local.clone(),
                    remote: pair.local.clone(),
                },
                Operation::Download(_) => Pair { remote_content_hash: None,
                    remote_revision: None,
                    local: pair.remote.clone(),
                    remote: pair.remote.clone(),
                },
                Operation::DeleteRemote(_)
                    if self.preserve_remote_originals
                        || pair.remote.as_ref().is_some_and(|s| s.directory)
                            && !remote.supports_directory_remove() =>
                {
                    pair.clone()
                }
                Operation::DeleteLocal(_) | Operation::DeleteRemote(_) => Pair::default(),
                Operation::MkdirLocal(_) => Pair { remote_content_hash: None,
                    remote_revision: None,
                    local: pair.remote.clone(),
                    remote: pair.remote.clone(),
                },
                Operation::MkdirRemote(_) => Pair { remote_content_hash: None,
                    remote_revision: None,
                    local: pair.local.clone(),
                    remote: pair.local.clone(),
                },
                Operation::Accept(_) => pair.clone(),
                Operation::Conflict(_) if self.mode == Mode::UploadOnly => pair.clone(),
                Operation::Conflict(_) => {
                    if pair.remote.is_some() {
                        Pair { remote_content_hash: None,
                            remote_revision: None,
                            local: pair.remote.clone(),
                            remote: pair.remote.clone(),
                        }
                    } else {
                        Pair { remote_content_hash: None,
                            remote_revision: None,
                            local: pair.local.clone(),
                            remote: pair.local.clone(),
                        }
                    }
                }
            };
            let transfer = match &op {
                Operation::Upload(_) => Some(("upload", 0)),
                Operation::Download(_) => Some(("download", r.map_or(0, |e| e.size))),
                _ => None,
            };
            let progress = self.progress.clone();
            let previous_key = self.basis_refs.get(&p).cloned();
            let mut operation = || -> Result<(), String> {
                let mut touched = None;
                let _activity = (!matches!(&op, Operation::Accept(_)))
                    .then(|| super::progress::operation(&self.progress));
                if blocked.iter().any(|b| p.starts_with(&format!("{b}/"))) {
                    return Err("上级目录存在冲突，保留该条目".into());
                }
                if let Err(error) = &metadata_now_result {
                    return Err(error.clone());
                }
                match op {
                    Operation::Upload(_) => self.upload(
                        remote,
                        &p,
                        pair.local.as_ref().ok_or("上传源不存在")?,
                        r,
                        &mut report,
                    )?,
                    Operation::Download(_) => self.download(
                        remote,
                        &p,
                        pair.local.as_ref(),
                        r.ok_or("下载源不存在")?,
                        &mut report,
                    )?,
                    Operation::MkdirLocal(_) => {
                        self.ensure_local(&p, pair.local.as_ref())?;
                        std::fs::create_dir_all(self.path(&p)?).map_err(io)?;
                    }
                    Operation::MkdirRemote(_) => {
                        if parent_dependency {
                            for intent in self.pending_renames.values().filter(|intent| path_within(&intent.to, &p)) {
                                if intent.kind != Some(RenameKind::NativeMove) || intent.phase != Some(RenamePhase::Queued) {
                                    continue;
                                }
                                self.verify_move_parents(intent)?;
                            }
                        }
                        self.ensure_local(&p, pair.local.as_ref())?;
                        if self.name_snapshot.enabled && !remote.validates_names_at_submit() {
                            remote.check_names(&p)?;
                        }
                        if ordinary.is_some() || parent_dependency { remote.mkdir_new(&p)?; } else { remote.mkdir(&p)?; }
                    }
                    Operation::DeleteLocal(_) => {
                        let path = self.path(&p)?;
                        if pair.local.as_ref().is_some_and(|s| s.directory) {
                            self.ensure_local(&p, pair.local.as_ref())?;
                            std::fs::remove_dir(path).map_err(io)?;
                        } else {
                            let recovery = self.state.join("recovery");
                            let saved = copy_in(&recovery, &path)?;
                            if file_stamp(&saved)? != pair.local {
                                return Err("备份删除目标时本地文件发生变化".into());
                            }
                            let dest = recovery.join(format!(
                                "deleted-{}-{}",
                                digest(p.as_bytes()),
                                digest_file(&saved)?
                            ));
                            publish(saved, &dest, true)?;
                            self.ensure_local(&p, pair.local.as_ref())?;
                            std::fs::remove_file(path).map_err(io)?;
                        }
                        report.deleted += 1;
                        report.record_event(&p, "del");
                    }
                    Operation::DeleteRemote(_) if self.preserve_remote_originals => {
                        Self::remote_current(remote, &p, r)?;
                        report.conflicts += 1;
                        report.record_event(&p, "kept-remote");
                    }
                    Operation::DeleteRemote(_) => {
                        let e = r.ok_or("删除目标不存在")?;
                        if !e.is_dir {
                            let recovery = self.state.join("recovery");
                            let (saved, t) = verified_download(remote, e, None, &recovery)?;
                            report.wire_bytes += t.wire_bytes;
                            let dest = recovery.join(format!(
                                "deleted-{}-{}",
                                digest(p.as_bytes()),
                                digest_file(&saved)?
                            ));
                            publish(saved, &dest, true)?;
                        }
                        if e.is_dir && !remote.supports_directory_remove() {
                            report.retained_dirs += 1;
                            report.record_event(&p, "kept-dir");
                        } else {
                            if self.name_snapshot.enabled && !remote.validates_names_at_submit() {
                                remote.check_names(&p)?;
                            }
                            self.ensure_local(&p, None)?;
                            remote.remove(&p, e)?;
                            report.deleted += 1;
                            report.record_event(&p, "del");
                        }
                    }
                    Operation::Conflict(_) => self.conflict(remote, &p, &pair, r, &mut report)?,
                    Operation::Accept(_) => {
                        if metadata_upload {
                            self.ensure_local(&p, pair.local.as_ref())?;
                            let expected = r.ok_or("元数据上传目标不存在")?;
                            Self::remote_current(remote, &p, Some(expected))?;
                            let time = metadata_now.ok_or("元数据上传时间不存在")?.local;
                            let source = copy_in(&self.state.join("basis"), &self.path(&p)?)?;
                            if fs::metadata(&source).and_then(|meta|meta.modified()).map_err(io)?
                                .duration_since(std::time::UNIX_EPOCH).map_err(|_|"元数据时间无效")?.as_secs() != time {
                                return Err("元数据暂存期间本地时间改变".into());
                            }
                            if file_stamp(&source)?.as_ref() != pair.local.as_ref() { return Err("元数据暂存期间本地内容改变".into()); }
                            if self.name_snapshot.enabled && !remote.validates_names_at_submit() { remote.check_names(&p)?; }
                            let previous = metadata_before.ok_or("元数据上传缺少基线")?;
                            let mut intent = previous;
                            intent.pending = Some(PendingTime {
                                sent: time, previous: expected.mtime, generation: expected.generation,
                            });
                            self.metadata.insert(p.clone(), intent);
                            if let Err(e) = self.save() {
                                self.metadata.insert(p.clone(), previous);
                                return Err(e);
                            }
                            let stats = remote.write_from(&p, &source, Some(expected))?;
                            report.wire_bytes += stats.wire_bytes;
                            let saved = remote.stat(&p)?.ok_or("元数据上传后文件消失")?;
                            if saved.mtime != time || saved.generation != expected.generation || !expected.same_file_content(&saved) {
                                return Err("元数据上传后时间、文件世代或内容不符".into());
                            }
                            self.ensure_local(&p, pair.local.as_ref())?;
                            report.record_event_detail(&p, "up", "文件元数据已上传，内容未传输".into());
                        }
                        if metadata_download {
                            let expected = r.ok_or("元数据下载目标不存在")?;
                            Self::remote_current(remote, &p, Some(expected))?;
                            touched = Some(self.download_time(&p, pair.local.as_ref().ok_or("本地文件不存在")?, expected.mtime)?);
                        }
                    }
                }
                // Commit only the verified observed pair, including accepted divergence.
                let mut fresh = remote.stat(&p)?;
                let l = if let Some(key) = touched {
                    if fresh.as_ref() != r || file_key(&fs::symlink_metadata(self.path(&p)?).map_err(io)?) != key {
                        return Err("核验时文件再次改变，保留旧基准供重试".into());
                    }
                    report.record_event(&p, "md");
                    pair.local.clone()
                } else {
                    file_stamp(&self.path(&p)?)?
                };
                if let Some(entry) = fresh.as_mut().filter(|entry| !entry.is_dir && entry.content_hash.is_none()
                    && l.as_ref() == Some(&remote_stamp(entry))) {
                    if metadata_download {
                        entry.content_hash = pair.remote_content_hash.clone();
                    } else {
                        let hash = super::remote::ContentHash::from_reader(File::open(self.path(&p)?).map_err(io)?)?;
                        if file_stamp(&self.path(&p)?)? != l { return Err("记录原厂基线期间本地文件改变".into()); }
                        remote.remember_content(&p, entry, hash.clone())?;
                        entry.content_hash = Some(hash);
                    }
                }
                let next = Pair { remote_content_hash: fresh.as_ref().and_then(|entry| entry.content_hash.clone()),
                    remote_revision: fresh.as_ref().and_then(|entry| entry.server_revision),
                    local: l,
                    remote: fresh.as_ref().map(remote_stamp),
                };
                if next.local != wanted.local || next.remote != wanted.remote {
                    return Err("核验时内容再次改变；旧基准保留供重试".into());
                }
                let next_id = self.local_id(&p)?;
                let next_metadata = next.local.as_ref().filter(|stamp| !stamp.directory)
                    .zip(fresh.as_ref().filter(|entry| !entry.is_dir)).map(|(_,entry)| -> Result<Option<MetadataPair>,String> {
                        let time=fs::symlink_metadata(self.path(&p)?).and_then(|meta|meta.modified()).map_err(io)?;
                        let local = match time.duration_since(std::time::UNIX_EPOCH) {
                            Ok(d) => d.as_secs(),
                            Err(_) => return Ok(None),
                        };
                        // A second edit during write_from belongs to the next round.
                        let accepted = if metadata_upload {
                            let sent = metadata_now.ok_or("元数据上传时间不存在")?.local;
                            if entry.mtime != sent || r.is_none_or(|old| old.generation != entry.generation) {
                                return Err("核验时 NAS 文件或修改时间再次改变".into());
                            }
                            sent
                        } else if metadata_download {
                            if local != entry.mtime { return Err("核验时本地修改时间再次改变".into()); }
                            local
                        } else { local };
                        Ok(Some(MetadataPair {local: accepted, remote:entry.mtime, pending: None}))
                    }).transpose()?.flatten();
                let old_metadata = self.metadata.remove(&p);
                if let Some(metadata) = next_metadata { self.metadata.insert(p.clone(),metadata); }
                // A double-empty pair commit releases the path's basis reference;
                // it becomes collectable only after this save succeeds.
                let cleared_basis = (next.local.is_none() && next.remote.is_none())
                    .then(|| self.basis_refs.remove(&p)).flatten();
                let old = self.baseline.insert(p.clone(), next);
                let old_id = self.baseline_ids.remove(&p);
                if let Some(id) = next_id {
                    self.baseline_ids.insert(p.clone(), id);
                }
                crate::traffic::upload_phase("saving");
                crate::traffic::download_phase("saving");
                let pending = self.pending_copies.remove(&p);
                let mut confirmed = Vec::new();
                if parent_dependency && matches!(op, Operation::MkdirRemote(_)) {
                    if let Some(birth) = fresh.as_ref().filter(|e| e.is_dir && e.path == p)
                        .and_then(|e| e.directory_birth_time).filter(|time| *time != 0) {
                        for (from, intent) in &mut self.pending_renames {
                            if intent.kind == Some(RenameKind::NativeMove) && intent.phase == Some(RenamePhase::Queued)
                                && path_within(&intent.to, &p) && !intent.remote_parents.contains_key(&p) {
                                intent.remote_parents.insert(p.clone(), birth);
                                confirmed.push(from.clone());
                            }
                        }
                    }
                }
                let published_target = ordinary.filter(|_| ordinary_source.is_none())
                    .filter(|_| matches!(op, Operation::Upload(_) | Operation::MkdirRemote(_)))
                    .zip(fresh)
                    .map(|(intent, entry)| {
                        let targets = &mut self.pending_renames.get_mut(&intent.from).unwrap().ordinary_targets;
                        (intent.from.as_str(), targets.insert(p.clone(), entry))
                    });
                if let Err(e) = self.save() {
                    for from in confirmed {
                        self.pending_renames.get_mut(&from).unwrap().remote_parents.remove(&p);
                    }
                    self.metadata.remove(&p);
                    if let Some(metadata) = old_metadata { self.metadata.insert(p.clone(),metadata); }
                    if let Some((from, previous)) = published_target {
                        let targets = &mut self.pending_renames.get_mut(from).unwrap().ordinary_targets;
                        if let Some(previous) = previous {
                            targets.insert(p.clone(), previous);
                        } else {
                            targets.remove(&p);
                        }
                    }
                    self.baseline_ids.remove(&p);
                    if let Some(id) = old_id {
                        self.baseline_ids.insert(p.clone(), id);
                    }
                    if let Some(copy) = pending {
                        self.pending_copies.insert(p.clone(), copy);
                    }
                    if let Some(old) = old {
                        self.baseline.insert(p.clone(), old);
                    } else {
                        self.baseline.remove(&p);
                    }
                    if let Some(key) = cleared_basis {
                        self.basis_refs.insert(p.clone(), key);
                    }
                    return Err(e);
                }
                if let Some(key) = cleared_basis {
                    self.obsolete_basis.insert(key);
                }
                Ok(())
            };
            let result = match transfer {
                Some(("upload", _)) => super::progress::upload(progress, &p, operation),
                Some((_, total)) => super::progress::download(progress, &p, total, operation),
                None => operation(),
            };
            if let Err(e) = result {
                if let Some(previous_key) = previous_key {
                    self.basis_refs.insert(p.clone(), previous_key);
                } else {
                    self.basis_refs.remove(&p);
                }
                if self.ledger_uncertain.get() { return Err(e); }
                if super::client::unconfirmed_publication(&e) {
                    return Err(e);
                }
                self.retries.failed(&p, retry_observation, &e, std::time::Instant::now());
                report.failed += 1;
                report.record_error(&p, format!("{p}：{e}"));
                if matches!(op, Operation::MkdirRemote(_)) { refused_parents.push(p.clone()); }
            } else {
                self.retries.succeeded(&p);
            }
        }
        let exceptions_before = self.ordinary_rename_exceptions.len();
        for (from, intent) in ordinary_renames {
            if ordinary_targets_verified.get(&from) == Some(&true)
                && !self.baseline.iter().any(|(path, pair)| path_within(path, &from) &&
                    (pair.local.is_some() || self.mode == Mode::TwoWay && pair.remote.is_some()))
            {
                let current = self.pending_renames.get(&from).cloned().unwrap_or(intent);
                self.remove_cancelled_rename(current)?;
            }
        }
        self.ordinary_rename_exceptions.retain(|path| self.baseline.get(path)
            .is_some_and(|basis| basis.local.is_some() || basis.remote.is_some())
            || self.pending_renames.contains_key(path));
        if identities_changed || self.ordinary_rename_exceptions.len() != exceptions_before {
            self.save()?;
        }
        let (l, r) = if observed_changes {
            (self.local_scan()?.0, remote.scan()?)
        } else {
            (local, remote_tree)
        };
        report.local = l
            .into_iter()
            .filter(|(_, s)| !s.directory)
            .map(|(path, s)| LocalFile {
                path,
                size: s.size,
                placeholder: false,
            })
            .collect();
        report.remote = r
            .into_iter()
            .filter(|(p, s)| !s.is_dir && self.filter.exclude(p, Some(s.size)).is_none())
            .map(|(p, s)| (p, s.size))
            .collect();
        self.collect_obsolete_basis()?;
        self.sweep_basis_objects()?;
        report.name_issues = self.name_recovery_issues();
        Ok(report)
    }
}

#[cfg(test)]
pub(in crate::sync) fn queue_rename_for_test(
    runner: &mut Runner,
    remote: &mut dyn RemoteFs,
) -> Result<(), String> {
    remote.set_demand_mode(false);
    let local = runner.local_scan()?.0;
    let candidates = RenameCandidates::from_snapshot(&local);
    let mappings = runner.rename_scan_mappings(&local, Some(&candidates), &BTreeMap::new())?;
    let tree = runner.scan_for_renames(remote, &mappings, true)?;
    runner.prepare_renames(&local, &tree, Some(&candidates))
}

#[cfg(test)]
pub(in crate::sync) fn prepare_rename_for_test(
    runner: &mut Runner,
    remote: &mut dyn RemoteFs,
    from: &str,
) -> Result<RenameIntent, String> {
    queue_rename_for_test(runner, remote)?;
    let intent = runner
        .pending_renames
        .get_mut(from)
        .ok_or("no reliable rename intent")?;
    // The test performs the RPC after this function returns, then deliberately
    // drops local acceptance to exercise startup recovery of a submitted intent.
    intent.phase = Some(RenamePhase::Submitting);
    let request = intent.request();
    runner.save()?;
    Ok(request)
}

#[cfg(test)]
pub(super) mod disk_fixture {
    use super::super::remote::Transfer;
    use super::*;
    // A real disk-backed payload. A regression to the byte-vector interface fails immediately.
    pub(in crate::sync) struct DiskRemote {
        pub(in crate::sync) file: PathBuf,
        pub(in crate::sync) entry: Option<RemoteEntry>,
    }
    impl DiskRemote {
        pub(in crate::sync) fn refresh(&mut self) {
            let stamp = file_stamp(&self.file).unwrap().unwrap();
            let version = self.entry.as_ref().map_or(1, |e| e.version + 1);
            self.entry = Some(RemoteEntry { content_hash: None,
                server_revision: None,
                path: "large.bin".into(),
                is_dir: false,
                directory_birth_time: None,
                size: stamp.size,
                mtime: version,
                version,
                content_version: version,
                generation: version,
                fingerprint: stamp.fingerprint,
            });
        }
    }
    impl RemoteFs for DiskRemote {
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            Ok(self
                .entry
                .iter()
                .map(|e| (e.path.clone(), e.clone()))
                .collect())
        }
        fn read(&mut self, _: &str, _: Option<&[u8]>) -> Result<Transfer, String> {
            panic!("large download used the byte-vector interface");
        }
        fn write(
            &mut self,
            _: &str,
            _: &[u8],
            _: Option<&RemoteEntry>,
        ) -> Result<TransferStats, String> {
            panic!("large upload used the byte-vector interface");
        }
        fn read_to(
            &mut self,
            path: &str,
            _: Option<&Path>,
            dest: &Path,
        ) -> Result<TransferStats, String> {
            assert_eq!(path, "large.bin");
            Ok(TransferStats {
                wire_bytes: fs::copy(&self.file, dest).map_err(io)?,
                delta: false,
            })
        }
        fn write_from(
            &mut self,
            path: &str,
            source: &Path,
            expected: Option<&RemoteEntry>,
        ) -> Result<TransferStats, String> {
            assert_eq!(path, "large.bin");
            assert_eq!(expected, self.entry.as_ref());
            let wire_bytes = fs::copy(source, &self.file).map_err(io)?;
            self.refresh();
            Ok(TransferStats {
                wire_bytes,
                delta: false,
            })
        }
        fn mkdir(&mut self, _: &str) -> Result<(), String> {
            unreachable!()
        }
        fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> {
            unreachable!()
        }
    }
    /// Models a NAS listing cache independently of fresh per-file validation.
    pub(in crate::sync) struct CachedDiskRemote {
        pub(in crate::sync) disk: DiskRemote,
        pub(in crate::sync) listing: Option<RemoteEntry>,
    }
    impl RemoteFs for CachedDiskRemote {
        fn invalidate_stamp(&mut self, _: &str) {
            self.listing = None;
        }
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            if self.listing.is_none() {
                self.listing = self.stat("large.bin")?;
            }
            Ok(self
                .listing
                .iter()
                .map(|e| (e.path.clone(), e.clone()))
                .collect())
        }
        fn stat(&mut self, _: &str) -> Result<Option<RemoteEntry>, String> {
            if file_stamp(&self.disk.file)?.as_ref()
                != self.disk.entry.as_ref().map(remote_stamp).as_ref()
            {
                self.disk.refresh();
            }
            Ok(self.disk.entry.clone())
        }
        fn read(&mut self, _: &str, _: Option<&[u8]>) -> Result<Transfer, String> {
            unreachable!()
        }
        fn read_to(
            &mut self,
            path: &str,
            basis: Option<&Path>,
            dest: &Path,
        ) -> Result<TransferStats, String> {
            self.disk.read_to(path, basis, dest)
        }
        fn write(
            &mut self,
            _: &str,
            _: &[u8],
            _: Option<&RemoteEntry>,
        ) -> Result<TransferStats, String> {
            unreachable!()
        }
        fn mkdir(&mut self, _: &str) -> Result<(), String> {
            unreachable!()
        }
        fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> {
            unreachable!()
        }
    }
    pub(in crate::sync) const LARGE_OFFSET: u64 = 256 * 1024 * 1024;
    pub(in crate::sync) fn seed_large_file(path: &Path) {
        use std::os::unix::fs::FileExt;
        let f = File::create(path).unwrap();
        f.write_all_at(b"head", 0).unwrap();
        f.write_all_at(b"tail", LARGE_OFFSET).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::super::remote::{Transfer, TransferStats};
    use super::disk_fixture::*;
    use super::*;
    #[test]
    fn task_control_checking_finishes_before_the_first_file_transfer() {
        let (dir, mut runner, mut remote) = setup();
        remote.files.insert("a.bin".into(), b"downloaded".to_vec());
        let checked = std::cell::Cell::new(false);
        let target = dir.join("local/a.bin");
        let report = runner.run_with_checked(&mut remote, || {
            assert!(!target.exists(), "the checking callback must precede file publication");
            checked.set(true);
        }).unwrap();
        assert!(checked.get());
        assert_eq!(report.downloaded, 1);
        assert_eq!(fs::read(target).unwrap(), b"downloaded");
        fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn fix026_b05_placeholder_migration_keeps_normal_delete() {
        use crate::sync::mode_transition::{Phase, PreviousLedger, Transition};
        let (dir, mut runner, mut remote) = setup();
        let local = dir.join("local");
        let state = dir.join("state");
        fs::write(local.join("old.txt"), b"old-data").unwrap();
        fs::write(local.join("keep.txt"), b"keep-data").unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.uploaded, 2, "{:?}", report.errors);
        assert_eq!(remote.files.len(), 2);
        drop(runner);
        // Same-generation exported evidence: old.txt is an unexported clean
        // placeholder, keep.txt was exported with its hash.
        let id = "gen-b05-1".to_owned();
        let manifest = serde_json::json!({
            "format": 1,
            "transition_id": id,
            "nodes": {
                "2": {"ino": 2, "path": "old.txt", "is_dir": false, "cached": false, "dirty": false, "deleted": false},
                "3": {"ino": 3, "path": "keep.txt", "is_dir": false, "cached": true, "dirty": false, "deleted": false}
            },
            "export_hashes": {"keep.txt": digest(b"keep-data")},
            "deletes": [], "local_deletes": [], "renames": [], "completed_receipts": []
        });
        let manifest_bytes = serde_json::to_vec_pretty(&manifest).unwrap();
        fs::create_dir_all(state.join("cache")).unwrap();
        fs::write(state.join("cache").join("manifest.json"), &manifest_bytes).unwrap();
        let record = Transition {
            schema: 1,
            task_id: 7,
            identity: "nas/root".into(),
            root: fs::canonicalize(&local).unwrap(),
            id: id.clone(),
            phase: Phase::Exported,
            exported_root: Some(Runner::root_identity(&local).unwrap()),
            manifest_digest: Some(digest(&manifest_bytes)),
            previous_ledger: PreviousLedger::Unchecked,
        };
        record.save(&state).unwrap();
        let ledger_before = fs::read(state.join("ledger.json")).unwrap();
        // Only old.txt's local placeholder is removed; keep.txt remains.
        fs::remove_file(local.join("old.txt")).unwrap();
        // Real migration entry: load the ordinary engine, which reads the
        // transition record and migrates before reconciliation.
        let mut runner = Runner::new(&local, &state, "nas/root".into(), Mode::TwoWay, Filter::default()).unwrap();
        let first = runner.run(&mut remote).unwrap();
        assert_eq!(first.failed, 0, "{:?}", first.errors);
        assert_eq!(first.deleted, 0);
        assert_eq!(first.downloaded, 1);
        assert_eq!(fs::read(local.join("old.txt")).unwrap(), b"old-data");
        let saved: serde_json::Value = serde_json::from_slice(&fs::read(state.join("ledger.json")).unwrap()).unwrap();
        assert_eq!(saved["transition_id"], serde_json::json!(id));
        assert_eq!(saved["baseline"].get("old.txt").is_some(), true, "downloaded old.txt re-baselined");
        assert_eq!(saved["baseline"].get("keep.txt").is_some(), true, "keep.txt kept");
        let after = Transition::load(&state).unwrap().unwrap();
        assert_eq!(after.phase, Phase::Ordinary);
        // Archived previous ledger and reference set exist in the generation's backup.
        let backup = state.join("mode-backups").join(&id).join("ledger.json");
        assert_eq!(fs::read(&backup).unwrap(), ledger_before);
        assert!(state.join("mode-backups").join(&id).join("refs.json").exists());
        // Second run: a normal local deletion of keep.txt still deletes remotely.
        fs::remove_file(local.join("keep.txt")).unwrap();
        let second = runner.run(&mut remote).unwrap();
        assert_eq!(second.failed, 0, "{:?}", second.errors);
        assert_eq!(second.deleted, 1);
        assert!(!remote.files.contains_key("keep.txt"));
        fs::remove_dir_all(dir).unwrap();
    }

    fn b05_evidence(dir: &Path, id: &str, nodes: serde_json::Value, export_hashes: serde_json::Value) {
        use crate::sync::mode_transition::{Phase, PreviousLedger, Transition};
        let state = dir.join("state");
        let manifest = serde_json::json!({
            "format": 1, "transition_id": id, "nodes": nodes, "export_hashes": export_hashes,
            "deletes": [], "local_deletes": [], "renames": [], "completed_receipts": []
        });
        let bytes = serde_json::to_vec_pretty(&manifest).unwrap();
        fs::create_dir_all(state.join("cache")).unwrap();
        fs::write(state.join("cache").join("manifest.json"), &bytes).unwrap();
        Transition {
            schema: 1, task_id: 7, identity: "nas/root".into(),
            root: fs::canonicalize(dir.join("local")).unwrap(), id: id.to_owned(),
            phase: Phase::Exported, exported_root: Some(Runner::root_identity(&dir.join("local")).unwrap()),
            manifest_digest: Some(digest(&bytes)), previous_ledger: PreviousLedger::Unchecked,
        }.save(&state).unwrap();
    }
    fn b05_setup(mode: Mode) -> (PathBuf, Memory) {
        let dir = std::env::temp_dir().join(format!("fnsync-b05-{}", super::super::client::uuid().unwrap()));
        let local = dir.join("local");
        fs::create_dir_all(&local).unwrap();
        let mut remote = Memory { server_revision: None, name_check_count: 0, on_name_check: None,
            files: BTreeMap::new(), demand_mode: false, fail: false, deny_read: false, lose_write_ack: false };
        remote.files.insert("old.txt".into(), b"old-data".to_vec());
        remote.files.insert("keep.txt".into(), b"keep-data".to_vec());
        (dir, remote)
    }

    #[test]
    fn fix026_b05_absent_ledger_prepares_without_backup() {
        let (dir, mut remote) = b05_setup(Mode::TwoWay);
        fs::write(dir.join("local/keep.txt"), b"keep-data").unwrap();
        let id = "gen-b05-absent".to_owned();
        // Only keep.txt exported; old.txt placeholder dropped, no previous ledger.
        b05_evidence(&dir, &id,
            serde_json::json!({
                "2": {"path": "old.txt", "is_dir": false, "cached": false, "dirty": false, "deleted": false},
                "3": {"path": "keep.txt", "is_dir": false, "cached": true, "dirty": false, "deleted": false}
            }),
            serde_json::json!({"keep.txt": digest(b"keep-data")}));
        assert!(!dir.join("state/ledger.json").exists());
        let mut runner = Runner::new(&dir.join("local"), &dir.join("state"), "nas/root".into(), Mode::TwoWay, Filter::default()).unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        // old.txt is downloaded by the ordinary planner from the now-discovered remote entry.
        assert_eq!(report.downloaded, 1);
        let rec = crate::sync::mode_transition::Transition::load(&dir.join("state")).unwrap().unwrap();
        assert_eq!(rec.phase, crate::sync::mode_transition::Phase::Ordinary);
        assert_eq!(rec.previous_ledger, crate::sync::mode_transition::PreviousLedger::Absent);
        assert!(!dir.join("state/mode-backups").join(&id).join("ledger.json").exists());
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn fix026_b05_both_changed_preserves_both_readable_copies() {
        let (dir, mut remote) = b05_setup(Mode::TwoWay);
        let id = "gen-b05-conflict".to_owned();
        b05_evidence(&dir, &id,
            serde_json::json!({
                "3": {"path": "keep.txt", "is_dir": false, "cached": true, "dirty": false, "deleted": false},
                "2": {"path": "old.txt", "is_dir": false, "cached": true, "dirty": false, "deleted": false}
            }),
            serde_json::json!({"keep.txt": digest(b"keep-data"), "old.txt": digest(b"old-data")}));
        // Export proof recorded the exported hashes; now both sides differ from them.
        let mut manifest: serde_json::Value = serde_json::from_slice(&fs::read(dir.join("state/cache/manifest.json")).unwrap()).unwrap();
        // keep.txt local differs from remote, both differ from export -> conflict copy preserves both.
        fs::write(dir.join("local/keep.txt"), b"local-edit").unwrap();
        fs::write(dir.join("local/old.txt"), b"old-data").unwrap();
        remote.files.insert("keep.txt".into(), b"remote-edit".to_vec());
        let _ = manifest;
        let mut runner = Runner::new(&dir.join("local"), &dir.join("state"), "nas/root".into(), Mode::TwoWay, Filter::default()).unwrap();
        runner.set_conflict_preference(crate::model::ConflictPreference::Local);
        let report = runner.run(&mut remote).unwrap();
        assert!(report.failed > 0 || report.conflicts > 0, "a two-sided change must surface a conflict");
        let conflicts = dir.join("state/mode-backups").join(&id).join("conflicts.json");
        assert!(conflicts.exists(), "migration must record preserved copies before any conflict resolution");
        let saved: serde_json::Value = serde_json::from_slice(&fs::read(&conflicts).unwrap()).unwrap();
        let entry = saved["copies"].as_array().unwrap().iter().find(|c| c["path"] == "keep.txt").expect("keep.txt copy entry");
        assert_eq!(entry["local_digest"], digest(b"local-edit"));
        assert_eq!(entry["remote_digest"], digest(b"remote-edit"));
        // Both readable copies exist on disk with the recorded contents.
        let dir_conflicts = dir.join("state/mode-backups").join(&id).join("conflicts");
        let names: Vec<_> = fs::read_dir(&dir_conflicts).unwrap().map(|e| e.unwrap().path()).collect();
        assert!(names.iter().any(|p| fs::read(p).unwrap() == b"local-edit"));
        assert!(names.iter().any(|p| fs::read(p).unwrap() == b"remote-edit"));
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn fix026_b05_exported_side_missing_blocks_without_touching_ledger() {
        let (dir, mut remote) = b05_setup(Mode::TwoWay);
        let id = "gen-b05-missing".to_owned();
        // Seed a previous ledger so we can verify it stays byte-identical.
        let mut seed = Runner::new(&dir.join("local"), &dir.join("state"), "nas/root".into(), Mode::TwoWay, Filter::default()).unwrap();
        fs::write(dir.join("local/keep.txt"), b"keep-data").unwrap();
        seed.run(&mut remote).unwrap();
        drop(seed);
        let ledger_before = fs::read(dir.join("state/ledger.json")).unwrap();
        // keep.txt was exported but is now missing on the remote side (modeled as absent).
        remote.files.remove("keep.txt");
        b05_evidence(&dir, &id,
            serde_json::json!({"3": {"path": "keep.txt", "is_dir": false, "cached": true, "dirty": false, "deleted": false}}),
            serde_json::json!({"keep.txt": digest(b"keep-data")}));
        let mut runner = Runner::new(&dir.join("local"), &dir.join("state"), "nas/root".into(), Mode::TwoWay, Filter::default()).unwrap();
        let result = runner.run(&mut remote);
        assert!(result.is_err(), "exported file missing on one side must block migration: {result:?}");
        drop(runner);
        assert_eq!(fs::read(dir.join("state/ledger.json")).unwrap(), ledger_before,
            "blocked migration must not rewrite the ledger");
        let record = crate::sync::mode_transition::Transition::load(&dir.join("state")).unwrap().unwrap();
        assert_ne!(record.phase, crate::sync::mode_transition::Phase::Ordinary);
        assert!(dir.join("local/keep.txt").exists(), "ambiguous path must not be deleted");
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn fix026_b05_corrupt_backup_or_digest_refuses_migration() {
        let (dir, mut remote) = b05_setup(Mode::TwoWay);
        let id = "gen-b05-corrupt".to_owned();
        let mut seed = Runner::new(&dir.join("local"), &dir.join("state"), "nas/root".into(), Mode::TwoWay, Filter::default()).unwrap();
        fs::write(dir.join("local/keep.txt"), b"keep-data").unwrap();
        seed.run(&mut remote).unwrap();
        drop(seed);
        // Put a differing existing backup under this generation id.
        fs::create_dir_all(dir.join("state/mode-backups").join(&id)).unwrap();
        fs::write(dir.join("state/mode-backups").join(&id).join("ledger.json"), b"different").unwrap();
        b05_evidence(&dir, &id,
            serde_json::json!({"3": {"path": "keep.txt", "is_dir": false, "cached": true, "dirty": false, "deleted": false}}),
            serde_json::json!({"keep.txt": digest(b"keep-data")}));
        let ledger = fs::read(dir.join("state/ledger.json")).unwrap();
        let mut runner = Runner::new(&dir.join("local"), &dir.join("state"), "nas/root".into(), Mode::TwoWay, Filter::default()).unwrap();
        assert!(runner.run(&mut remote).is_err(), "differing backup must refuse migration");
        drop(runner);
        assert_eq!(fs::read(dir.join("state/ledger.json")).unwrap(), ledger);
        // Tampered manifest digest also refuses.
        let mut manifest: serde_json::Value = serde_json::from_slice(&fs::read(dir.join("state/cache/manifest.json")).unwrap()).unwrap();
        manifest["nodes"].as_object_mut().unwrap().clear();
        fs::write(dir.join("state/cache/manifest.json"), serde_json::to_vec(&manifest).unwrap()).unwrap();
        let mut runner = Runner::new(&dir.join("local"), &dir.join("state"), "nas/root".into(), Mode::TwoWay, Filter::default()).unwrap();
        assert!(runner.run(&mut remote).is_err(), "manifest digest mismatch must refuse migration");
        drop(runner);
        assert_eq!(fs::read(dir.join("state/ledger.json")).unwrap(), ledger);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn fix026_b05_upload_only_accepts_missing_placeholder_without_download() {
        let (dir, mut remote) = b05_setup(Mode::UploadOnly);
        fs::write(dir.join("local/keep.txt"), b"keep-data").unwrap();
        let id = "gen-b05-upload".to_owned();
        b05_evidence(&dir, &id,
            serde_json::json!({
                "2": {"path": "old.txt", "is_dir": false, "cached": false, "dirty": false, "deleted": false},
                "3": {"path": "keep.txt", "is_dir": false, "cached": true, "dirty": false, "deleted": false}
            }),
            serde_json::json!({"keep.txt": digest(b"keep-data")}));
        let mut runner = Runner::new(&dir.join("local"), &dir.join("state"), "nas/root".into(), Mode::UploadOnly, Filter::default()).unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert_eq!(report.downloaded, 0, "upload-only must not download the stale placeholder");
        assert_eq!(report.deleted, 0);
        assert!(remote.files.contains_key("old.txt"));
        assert!(!dir.join("local/old.txt").exists());
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn fix026_b05_unknown_state_blocks_without_auto_delete_or_upload() {
        let (dir, mut remote) = b05_setup(Mode::TwoWay);
        let id = "gen-b05-unknown".to_owned();
        // An unexported, cached (dirty) node is not a clean placeholder: block.
        b05_evidence(&dir, &id,
            serde_json::json!({
                "2": {"path": "old.txt", "is_dir": false, "cached": true, "dirty": true, "deleted": false},
            }),
            serde_json::json!({}));
        let mut runner = Runner::new(&dir.join("local"), &dir.join("state"), "nas/root".into(), Mode::TwoWay, Filter::default()).unwrap();
        assert!(runner.run(&mut remote).is_err(), "unknown/unexported dirty node must block");
        drop(runner);
        assert!(remote.files.contains_key("old.txt"), "no auto-delete of remote");
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn fix026_c01_delete_clears_basis_ref_and_keeps_recovery() {
        let (d, mut r, mut remote) = setup();
        remote.files.insert("old.txt".into(), b"saved data".to_vec());
        assert_eq!(r.run(&mut remote).unwrap().failed, 0);
        let old_key = r.basis_refs.get("old.txt").cloned().expect("basis ref");
        drop(r);
        std::fs::remove_file(d.join("local/old.txt")).unwrap();
        let mut r = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        let rep = r.run(&mut remote).unwrap();
        assert_eq!(rep.deleted, 1);
        assert!(!remote.files.contains_key("old.txt"));
        let mut recovery = std::fs::read_dir(d.join("state/recovery")).unwrap();
        assert!(recovery.any(|e| std::fs::read(e.unwrap().path()).unwrap() == b"saved data"));
        assert!(!r.basis_refs.contains_key("old.txt"), "double-empty commit must clear the stale basis ref");
        let old_key_path = r.basis.path(&old_key);
        assert!(!old_key_path.exists(), "unreferenced cleared basis object becomes collectable");
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_c01_legacy_stale_basis_ref_cleaned_before_move_target_conflict() {
        let (d, mut r, mut remote) = setup();
        remote.files.insert("old.txt".into(), b"old data".to_vec());
        remote.files.insert("src.txt".into(), b"source data".to_vec());
        assert_eq!(r.run(&mut remote).unwrap().failed, 0);
        let old_key = r.basis_refs.get("old.txt").cloned().expect("basis ref for old.txt");
        drop(r);
        // Simulate a legacy ledger residue: old.txt's basis reference survives
        // after its deletion, with an empty baseline pair.
        let ledger_path = d.join("state/ledger.json");
        let mut ledger: serde_json::Value = serde_json::from_slice(&fs::read(&ledger_path).unwrap()).unwrap();
        {
            let refs = ledger["baseline_refs"].as_object_mut().or_else(|| None);
            let _ = refs;
        }
        ledger["basis_refs"]["old.txt"] = serde_json::json!(old_key);
        ledger["baseline"]["old.txt"] = serde_json::json!({"local": null, "remote": null});
        fs::write(&ledger_path, serde_json::to_vec(&ledger).unwrap()).unwrap();
        // The old entry is gone on both sides; a new item moved into its name.
        remote.files.remove("old.txt");
        fs::remove_file(d.join("local/old.txt")).unwrap();
        fs::rename(d.join("local/src.txt"), d.join("local/old.txt")).unwrap();
        // A normal restart (first round is a full scan) must clean the stale ref
        // before the move target conflict check blocks the move.
        let mut r = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        let rep = r.run(&mut remote).unwrap();
        assert!(!r.basis_refs.contains_key("old.txt"), "stale ref must be cleaned before target conflict check");
        assert!(rep.errors.iter().all(|e| !e.contains("TargetExists") && !e.contains("目标")),
            "the move must reach rename submission instead of a target-exists block: {:?}", rep.errors);
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_c02_sweep_keeps_live_archived_pending_and_removes_only_orphan() {
        let (d, mut runner, mut remote) = setup();
        let state = d.join("state");
        let basis_dir = state.join("basis");
        // Shared key referenced by the current ledger: obtained from a real upload.
        fs::write(d.join("local/shared.txt"), b"shared-content").unwrap();
        runner.run(&mut remote).unwrap();
        let shared = runner.basis_path("shared.txt");
        assert!(shared.exists());
        // Archived/rollback exclusive key referenced only by a mode-backup ledger.
        let archived_name = format!("object-{}", super::super::client::uuid().unwrap());
        let archived = basis_dir.join(&archived_name);
        fs::write(&archived, b"archived-content").unwrap();
        fs::create_dir_all(state.join("mode-backups/gen-c02")).unwrap();
        fs::write(state.join("mode-backups/gen-c02/ledger.json"),
            serde_json::to_vec(&serde_json::json!({"basis_refs": {"archived.txt": archived_name}})).unwrap()).unwrap();
        // Pending-rename key held by the live ledger under a pending rename.
        let pending_name = format!("object-{}", super::super::client::uuid().unwrap());
        let pending = basis_dir.join(&pending_name);
        fs::write(&pending, b"pending-content").unwrap();
        let pending_path = "pending.txt";
        runner.basis_refs.insert(pending_path.to_owned(),
            CacheKey::parse(pending_name.clone()).unwrap());
        runner.pending_renames.insert(pending_path.to_owned(), PendingRename {
            id: "c02-pending".into(), from: pending_path.into(), to: "pending2.txt".into(),
            local_id: LocalIdentity { device: 1, inode: 1, created: None, changed: (0, 0) },
            expected: RemoteEntry {
                content_hash: None, server_revision: None, path: pending_path.into(), is_dir: false,
                directory_birth_time: None, size: 1, mtime: 1, fingerprint: "x".into(),
                version: 1, content_version: 1, generation: 0,
            },
            tree: BTreeMap::new(), attempted: false, phase: Some(RenamePhase::Queued),
            kind: None, cancelled: None, receipt: None, ordinary_targets: BTreeMap::new(),
            local_parents: BTreeMap::new(), remote_parents: BTreeMap::new(),
        });
        runner.save().unwrap();
        // A successful-save orphan: valid owned object name referenced nowhere.
        let orphan_name = format!("object-{}", super::super::client::uuid().unwrap());
        let orphan = basis_dir.join(&orphan_name);
        fs::write(&orphan, b"orphan-content").unwrap();
        // Unknown names/legacy keys/symlinks must never be touched by the sweep.
        let legacy = basis_dir.join("a".repeat(64));
        fs::write(&legacy, b"legacy").unwrap();
        let unknown = basis_dir.join("object-not-a-uuid");
        fs::write(&unknown, b"unknown").unwrap();
        let link_target = d.join("linked-target");
        fs::write(&link_target, b"linked").unwrap();
        let link_name = format!("object-{}", super::super::client::uuid().unwrap());
        let link = basis_dir.join(&link_name);
        std::os::unix::fs::symlink(&link_target, &link).unwrap();
        // Fault injected: the ledger directory sync fails, so no sweep may happen.
        LEDGER_SYNC_FAULT.with(|flag| flag.set(true));
        assert!(runner.save().unwrap_err().contains("待核实"));
        assert!(runner.ledger_uncertain.get());
        runner.sweep_basis_objects().unwrap();
        for kept in [&shared, &archived, &pending, &orphan, &legacy, &unknown, &link] {
            assert!(kept.exists(), "fault/uncertain must retain {}", kept.display());
        }
        drop(runner);
        // Reopen: the owner is verified clean and the sweep removes only the orphan.
        let mut reopened = new_runner(&d.join("local"), &state, "nas/root".into(), Mode::TwoWay, Filter::default()).unwrap();
        reopened.sweep_basis_objects().unwrap();
        assert!(archived.exists(), "archived reference keeps its object");
        assert!(shared.exists(), "shared live reference keeps its object");
        assert!(pending.exists(), "pending rename reference keeps its object");
        assert!(!orphan.exists(), "successfully saved orphan is collected");
        assert!(legacy.exists() && unknown.exists(), "legacy and unknown names are preserved");
        assert!(fs::symlink_metadata(&link).unwrap().file_type().is_symlink(), "symlink is preserved");
        assert!(link_target.exists());
        // Repeated sweep is a no-op.
        reopened.sweep_basis_objects().unwrap();
        assert!(archived.exists() && shared.exists() && pending.exists() && !orphan.exists());
        let _ = fs::remove_dir_all(d);
    }

    #[test]
    fn fix026_c03_retry_reuses_conflict_copy_after_failures_and_restart() {
        let (d, mut r, mut m) = setup();
        fs::write(d.join("local/a"), b"base").unwrap();
        r.run(&mut m).unwrap();
        m.files.insert("a".into(), b"remote-edit".to_vec());
        fs::write(d.join("local/a"), b"edited").unwrap();
        m.deny_read = true;
        let first = r.run(&mut m).unwrap();
        assert!(first.failed > 0, "download failure must surface: {:?}", first.errors);
        let ledger: serde_json::Value = serde_json::from_slice(&fs::read(d.join("state/ledger.json")).unwrap()).unwrap();
        assert!(ledger["pending_copies"].get("a").is_some(), "pending copy must be persisted before publication");
        drop(r);
        let mut r = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        for _ in 0..2 {
            let out = r.run(&mut m).unwrap();
            assert!(out.failed > 0, "still failing download must surface: {:?}", out.errors);
        }
        let copies: Vec<_> = fs::read_dir(d.join("local")).unwrap().map(|e| e.unwrap().path())
            .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("a - Conflicted Copy ")).collect();
        assert_eq!(copies.len(), 1, "retries after restart must reuse one fixed conflict copy");
        assert_eq!(fs::read(&copies[0]).unwrap(), b"edited");
        let remote_copies = m.files.keys().filter(|k| k.starts_with("a - Conflicted Copy ")).count();
        assert_eq!(remote_copies, 1, "conflict copy uploaded once");
        // After the download succeeds and the original is atomically replaced,
        // the pending record is cleared.
        m.deny_read = false;
        let ran = r.run(&mut m).unwrap();
        assert_eq!(ran.failed, 0, "{:?}", ran.errors);
        assert_eq!(fs::read(d.join("local/a")).unwrap(), b"remote-edit");
        let ledger: serde_json::Value = serde_json::from_slice(&fs::read(d.join("state/ledger.json")).unwrap()).unwrap();
        assert!(ledger["pending_copies"].get("a").is_none(), "pending copy cleared after download and publish");
        let copies: Vec<_> = fs::read_dir(d.join("local")).unwrap().map(|e| e.unwrap().path())
            .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("a - Conflicted Copy ")).collect();
        assert_eq!(copies.len(), 1);
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_c03_modified_copy_or_new_edit_is_preserved_and_gets_new_copy() {
        let copies_in = |d: &Path| -> Vec<PathBuf> {
            fs::read_dir(d.join("local")).unwrap().map(|e| e.unwrap().path())
                .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("a - Conflicted Copy ")).collect()
        };
        let (d, mut r, mut m) = setup();
        fs::write(d.join("local/a"), b"base").unwrap();
        r.run(&mut m).unwrap();
        m.files.insert("a".into(), b"remote-edit".to_vec());
        fs::write(d.join("local/a"), b"edited").unwrap();
        m.deny_read = true;
        r.run(&mut m).unwrap();
        let first = r.pending_copies.get("a").cloned().expect("reservation").1;
        // The user changes the pending copy: it must never be overwritten.
        fs::write(d.join("local").join(&first), b"user changed copy").unwrap();
        let out = r.run(&mut m).unwrap();
        assert!(out.failed > 0);
        assert_eq!(fs::read(d.join("local").join(&first)).unwrap(), b"user changed copy");
        assert_eq!(r.pending_copies.get("a").map(|(_, n)| n.as_str()) != Some(first.as_str()), true,
            "a modified copy gets a new reservation instead of being reused");
        assert!(copies_in(&d).iter().any(|p| fs::read(p).unwrap() == b"edited"));
        std::fs::remove_dir_all(d).unwrap();

        // A new local edit while a copy is pending: old copy stays, new edit gets its own copy.
        let (d, mut r, mut m) = setup();
        fs::write(d.join("local/a"), b"base").unwrap();
        r.run(&mut m).unwrap();
        m.files.insert("a".into(), b"remote-edit".to_vec());
        fs::write(d.join("local/a"), b"edited").unwrap();
        m.deny_read = true;
        r.run(&mut m).unwrap();
        let first = r.pending_copies.get("a").cloned().expect("reservation").1;
        fs::write(d.join("local/a"), b"second edit").unwrap();
        let out = r.run(&mut m).unwrap();
        assert!(out.failed > 0);
        let second = r.pending_copies.get("a").cloned().expect("reservation").1;
        assert_ne!(first, second, "a new source edit re-decides the copy target");
        assert_eq!(fs::read(d.join("local").join(&first)).unwrap(), b"edited", "earlier copy is kept");
        assert_eq!(fs::read(d.join("local").join(&second)).unwrap(), b"second edit");
        assert_eq!(copies_in(&d).len(), 2);
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_c04_upload_only_creates_missing_parent_directories_shallow_first() {
        struct DirRemote { files: BTreeMap<String, Vec<u8>>, dirs: BTreeSet<String>, calls: Vec<String> }
        impl RemoteFs for DirRemote {
            fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
                let mut out = BTreeMap::new();
                for p in &self.dirs {
                    out.insert(p.clone(), RemoteEntry { content_hash: None, server_revision: None, path: p.clone(),
                        is_dir: true, directory_birth_time: None, size: 0, mtime: 1, fingerprint: String::new(),
                        version: 1, content_version: 1, generation: 0 });
                }
                for (p, b) in &self.files {
                    out.insert(p.clone(), RemoteEntry { content_hash: None, server_revision: None, path: p.clone(),
                        is_dir: false, directory_birth_time: None, size: b.len() as u64, mtime: 1,
                        fingerprint: digest(&super::super::delta::signature(b, 1024)), version: 1, content_version: 1, generation: 0 });
                }
                Ok(out)
            }
            fn read(&mut self, p: &str, _: Option<&[u8]>) -> Result<Transfer, String> {
                let b = self.files.get(p).ok_or("missing")?.clone();
                Ok(Transfer { wire_bytes: b.len() as u64, bytes: b, delta: false })
            }
            fn write(&mut self, p: &str, b: &[u8], e: Option<&RemoteEntry>) -> Result<TransferStats, String> {
                if self.scan()?.get(p) != e { return Err("changed".into()); }
                self.calls.push(format!("write {p}"));
                self.files.insert(p.into(), b.to_vec());
                Ok(TransferStats { wire_bytes: b.len() as u64, delta: false })
            }
            fn mkdir(&mut self, p: &str) -> Result<(), String> {
                self.calls.push(format!("mkdir {p}"));
                self.dirs.insert(p.into());
                Ok(())
            }
            fn remove(&mut self, p: &str, _: &RemoteEntry) -> Result<(), String> {
                self.files.remove(p); self.dirs.remove(p); Ok(())
            }
        }
        let d = std::env::temp_dir().join(format!("fnsync-c04-{}", super::super::client::uuid().unwrap()));
        fs::create_dir_all(d.join("local/a/b")).unwrap();
        fs::write(d.join("local/a/b/existing.txt"), b"existing").unwrap();
        let mut remote = DirRemote { files: BTreeMap::new(), dirs: BTreeSet::new(), calls: Vec::new() };
        let mut r = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::UploadOnly, Filter::default()).unwrap();
        let out = r.run(&mut remote).unwrap();
        assert_eq!(out.failed, 0, "{:?}", out.errors);
        assert_eq!(remote.calls, ["mkdir a", "mkdir a/b", "write a/b/existing.txt"]);
        // No new local file: the removed remote directories are not proactively rebuilt.
        remote.calls.clear();
        remote.dirs.remove("a"); remote.dirs.remove("a/b");
        remote.files.clear();
        let out = r.run(&mut remote).unwrap();
        assert_eq!(out.failed, 0, "{:?}", out.errors);
        assert!(remote.calls.is_empty(), "no upload -> no mkdir: {:?}", remote.calls);
        // A new file under the removed directories recreates them shallow-first.
        fs::write(d.join("local/a/b/c"), b"new").unwrap();
        let out = r.run(&mut remote).unwrap();
        assert_eq!(out.failed, 0, "{:?}", out.errors);
        assert_eq!(remote.calls, ["mkdir a", "mkdir a/b", "write a/b/c"]);
        // Existing remote directories are not created again for another upload.
        remote.calls.clear();
        fs::write(d.join("local/a/b/d"), b"more").unwrap();
        let out = r.run(&mut remote).unwrap();
        assert_eq!(out.failed, 0, "{:?}", out.errors);
        assert_eq!(remote.calls, ["write a/b/d"]);
        // An ancestor that is a remote file blocks the upload with a report.
        remote.calls.clear();
        remote.files.insert("blocked".into(), b"file".to_vec());
        fs::create_dir_all(d.join("local/blocked")).unwrap();
        fs::write(d.join("local/blocked/child"), b"child").unwrap();
        let out = r.run(&mut remote).unwrap();
        assert!(out.failed > 0, "blocked parent must be reported");
        assert!(!remote.calls.iter().any(|c| c.starts_with("write blocked")), "blocked child must be skipped");
        let _ = fs::remove_dir_all(d);
    }

    #[test]
    fn fix026_c05_failed_full_scan_keeps_previous_local_names() {
        let (d, mut r, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"a").unwrap();
        fs::write(d.join("local/b.txt"), b"b").unwrap();
        assert_eq!(r.run(&mut remote).unwrap().failed, 0);
        let old_names = r.local_names.clone();
        assert!(old_names.contains_key("a.txt") && old_names.contains_key("b.txt"));
        // A mid-walk I/O failure (symlink rejected by file_stamp) must not publish a partial index.
        std::os::unix::fs::symlink(d.join("missing-target"), d.join("local/zz-link")).unwrap();
        let err = r.local_scan().unwrap_err();
        assert!(err.contains("符号链接"), "{err}");
        assert_eq!(r.local_names, old_names, "failed full scan must keep the previous name index");
        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn fix026_c05_metadata_errors_are_per_item_and_pre_epoch_keeps_content_baseline() {
        struct RemoveOnScan { memory: Memory, victim: PathBuf, removed: bool }
        impl RemoteFs for RemoveOnScan {
            fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
                if !self.removed {
                    let _ = fs::remove_file(&self.victim);
                    self.removed = true;
                }
                self.memory.scan()
            }
            fn read(&mut self, p: &str, b: Option<&[u8]>) -> Result<Transfer, String> { self.memory.read(p, b) }
            fn write(&mut self, p: &str, b: &[u8], e: Option<&RemoteEntry>) -> Result<TransferStats, String> { self.memory.write(p, b, e) }
            fn mkdir(&mut self, p: &str) -> Result<(), String> { self.memory.mkdir(p) }
            fn remove(&mut self, p: &str, e: &RemoteEntry) -> Result<(), String> { self.memory.remove(p, e) }
        }
        // Pre-epoch local mtime on an Accept file: skip time sync, keep content baseline.
        let (d, mut r, mut remote) = setup();
        fs::write(d.join("local/old-time.txt"), b"data").unwrap();
        fs::write(d.join("local/normal.txt"), b"normal").unwrap();
        assert_eq!(r.run(&mut remote).unwrap().failed, 0);
        {
            let f = fs::OpenOptions::new().write(true).open(d.join("local/old-time.txt")).unwrap();
            f.set_times(fs::FileTimes::new().set_modified(
                std::time::SystemTime::UNIX_EPOCH - std::time::Duration::from_secs(86_400))).unwrap();
        }
        let rep = r.run(&mut remote).unwrap();
        assert_eq!(rep.failed, 0, "pre-epoch time must not fail the item or the round: {:?}", rep.errors);
        let base = r.baseline.get("old-time.txt").expect("content baseline kept for pre-epoch item");
        assert!(base.local.is_some() && base.remote.is_some());
        // stat failure after the scan (victim removed before metadata stat): only that item fails.
        let (d2, mut r2, mut memory) = setup();
        fs::write(d2.join("local/keep.txt"), b"keep").unwrap();
        fs::write(d2.join("local/victim.txt"), b"victim").unwrap();
        assert_eq!(r2.run(&mut memory).unwrap().failed, 0);
        drop(r2);
        let vict = d2.join("local/victim.txt");
        let mut wrapped = RemoveOnScan { memory, victim: vict.clone(), removed: false };
        // Rebuild with a fresh runner sharing the state.
        let mut r2 = new_runner(&d2.join("local"), &d2.join("state"), "nas/root".into(), Mode::TwoWay, Filter::default()).unwrap();
        let rep = r2.run(&mut wrapped).unwrap();
        assert_eq!(rep.failed, 1, "only the removed item fails: {:?}", rep.errors);
        assert!(rep.errors.iter().any(|e| e.contains("victim.txt")));
        assert!(rep.errors.iter().all(|e| !e.contains("keep.txt")));
        let _ = fs::remove_dir_all(&d);
        let _ = fs::remove_dir_all(&d2);
    }

    fn c06_rename_remote(memory: Memory, raw: bool) -> RenameMemory {
        RenameMemory {
            inner: memory, dirs: Default::default(), renames: 0, lose_ack: false, leave_source: false,
            receipts: Default::default(), denied_verification: false, acks: 0, fail_ack: false,
            raw_mode: raw, remembered: Default::default(), payload_scan_bytes: 0,
            break_save: None, restore_on_scan: None,
        }
    }
    fn c06_intent(runner: &Runner, remote: &mut RenameMemory, from: &str, to: &str) -> PendingRename {
        let entry = remote.inner.scan().unwrap().remove(from).expect("remote source entry");
        PendingRename {
            id: super::super::client::uuid().unwrap(),
            from: from.into(), to: to.into(),
            local_id: runner.local_id(from).unwrap().expect("local source identity"),
            expected: entry.clone(), tree: BTreeMap::from([(String::new(), remote_stamp(&entry))]),
            attempted: false, phase: Some(RenamePhase::Queued), kind: Some(RenameKind::UserRepair),
            cancelled: None, receipt: None, ordinary_targets: BTreeMap::new(),
            local_parents: BTreeMap::new(), remote_parents: BTreeMap::new(),
        }
    }
    #[test]
    fn fix026_c06_user_repair_rebuilds_missing_basis_from_source() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let original: Vec<u8> = (0..3000u32).map(|i| (i % 251) as u8).collect();
        fs::write(d.join("local/src.bin"), &original).unwrap();
        let mut remote = c06_rename_remote(memory, false);
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        let basis = runner.basis_path("src.bin");
        assert!(basis.is_file());
        fs::remove_file(&basis).unwrap();
        let intent = c06_intent(&runner, &mut remote, "src.bin", "moved.bin");
        runner.retain_rename(&intent).unwrap();
        remote.raw_mode = true;
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert_eq!(remote.renames, 1, "UserRepair must rename the NAS source after rebuild");
        assert_eq!(remote.inner.files.get("moved.bin").map(Vec::as_slice), Some(original.as_slice()));
        assert_eq!(fs::read(d.join("local/moved.bin")).unwrap(), original, "verified bytes equal the original");
        let _ = fs::remove_dir_all(d);
    }

    #[test]
    fn fix026_c06_unbound_basis_is_verified_temporarily_without_orphan() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let original: Vec<u8> = (0..3000u32).map(|i| (i % 251) as u8).collect();
        fs::write(d.join("local/src.bin"), &original).unwrap();
        let mut remote = c06_rename_remote(memory, false);
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        let basis = runner.basis_path("src.bin");
        fs::remove_file(&basis).unwrap();
        // Simulate the legacy collision that makes basis_path resolve to unbound-*.
        let legacy = BasisStore::legacy_key("src.bin");
        let key = CacheKey::parse(format!("{}", String::from(legacy.clone()))).unwrap();
        runner.basis_refs.remove("src.bin");
        runner.basis_refs.insert("legacy-owner".into(), key);
        let unbound = runner.basis_path("src.bin");
        assert!(unbound.file_name().unwrap().to_string_lossy().starts_with("unbound-"), "{unbound:?}");
        let intent = c06_intent(&runner, &mut remote, "src.bin", "moved.bin");
        runner.retain_rename(&intent).unwrap();
        remote.raw_mode = true;
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert_eq!(remote.renames, 1);
        assert_eq!(fs::read(d.join("local/moved.bin")).unwrap(), original, "verified bytes equal the original");
        assert!(!unbound.exists(), "unbound temporary verification must not leave an orphan file");
        let _ = fs::remove_dir_all(d);
    }

    #[test]
    fn fix026_c06_source_replaced_during_verification_is_not_committed() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let original: Vec<u8> = (0..3000u32).map(|i| (i % 251) as u8).collect();
        fs::write(d.join("local/src.bin"), &original).unwrap();
        let mut remote = c06_rename_remote(memory, false);
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        fs::remove_file(runner.basis_path("src.bin")).unwrap();
        let intent = c06_intent(&runner, &mut remote, "src.bin", "moved.bin");
        runner.retain_rename(&intent).unwrap();
        remote.raw_mode = true;
        // Replace the local source when the protected remote scan runs, i.e.
        // mid-verification after the intent was prepared.
        let mut replacing = ReplaceOnRawScan { inner: remote, victim: d.join("local/src.bin"), replaced: false };
        let report = runner.run(&mut replacing).unwrap();
        assert!(replacing.replaced);
        assert_eq!(replacing.inner.renames, 0, "changed source must not be committed as a rename");
        assert_eq!(fs::read(d.join("local/src.bin")).unwrap(), b"replaced mid check");
        assert_eq!(replacing.inner.inner.files["src.bin"], original, "remote original kept");
        let _ = fs::remove_dir_all(d);
    }
    struct ReplaceOnRawScan { inner: RenameMemory, victim: PathBuf, replaced: bool }
    impl RemoteFs for ReplaceOnRawScan {
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> { self.inner.scan() }
        fn scan_for_rename(&mut self, protected: &[String]) -> Result<BTreeMap<String, RemoteEntry>, String> {
            let tree = self.inner.scan_for_rename(protected)?;
            if !self.replaced {
                let _ = fs::write(&self.victim, b"replaced mid check");
                self.replaced = true;
            }
            Ok(tree)
        }
        fn read(&mut self, p: &str, b: Option<&[u8]>) -> Result<Transfer, String> { self.inner.read(p, b) }
        fn write(&mut self, p: &str, b: &[u8], e: Option<&RemoteEntry>) -> Result<TransferStats, String> { self.inner.write(p, b, e) }
        fn mkdir(&mut self, p: &str) -> Result<(), String> { self.inner.mkdir(p) }
        fn remove(&mut self, p: &str, e: &RemoteEntry) -> Result<(), String> { self.inner.remove(p, e) }
        fn supports_rename(&self) -> bool { self.inner.supports_rename() }
        fn attempt_rename(&mut self, intent: &RenameIntent, policy: crate::name_experiment::NamePolicySnapshot) -> Result<RenameOutcome, String> { self.inner.attempt_rename(intent, policy) }
        fn recover_rename(&mut self, intent: &RenameIntent) -> Result<RenameOutcome, String> { self.inner.recover_rename(intent) }
        fn remember_verified_signature(&mut self, p: &str, e: &RemoteEntry, c: &str) -> Result<(), String> { self.inner.remember_verified_signature(p, e, c) }
        fn stat(&mut self, p: &str) -> Result<Option<RemoteEntry>, String> { self.inner.stat(p) }
    }

    #[test]
    fn fix026_c07_conflict_leaf_budget_long_extensions_dotfiles_and_cjk() {
        let tag = " - Conflicted Copy 2026-12-31 00-00-00 (12345678)";
        let budget = 255 - tag.len();
        assert_eq!(budget, 206, "tag length sanity");
        for ext_len in [205usize, 206, 207] {
            assert!(ext_len + 1 >= budget);
            let leaf = revision_name(&format!("a.{}", "x".repeat(ext_len))).unwrap();
            assert!(leaf.len() <= 255, "extension {ext_len} produced {} bytes", leaf.len());
            assert!(!leaf.starts_with(' '), "leaf must not start with a space");
            assert!(leaf.contains(" - Conflicted Copy "), "full conflict tag kept");
            assert!(!leaf.ends_with(&format!(".{}", "x".repeat(ext_len))), "huge extension protection dropped");
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join(&leaf), b"x").expect("long conflict leaf must be creatable");
        }
        // Boundary: extension just fits with one stem char keeps the extension;
        // one byte more drops extension protection and uses the whole name as stem.
        let with_one_stem = fit_conflict_leaf(&format!("a.{}", "x".repeat(budget - 2)), tag);
        assert_eq!(with_one_stem.len(), 255);
        assert!(with_one_stem.starts_with(&format!("a{tag}")));
        assert!(with_one_stem.ends_with(&format!(".{}", "x".repeat(budget - 2))), "extension kept when one stem char fits");
        let no_stem = fit_conflict_leaf(&format!("a.{}", "x".repeat(budget - 1)), tag);
        assert_eq!(no_stem.len(), 255);
        assert!(!no_stem.starts_with(' ') && no_stem.starts_with("a."));
        assert!(no_stem.contains(tag));
        assert!(!no_stem.ends_with(&format!(".{}", "x".repeat(budget - 1))), "extension dropped");
        // Dotfile keeps its leading dot as part of the stem, never a leading space.
        let dot = revision_name(".profile").unwrap();
        let dot_leaf = dot.rsplit('/').next().unwrap();
        assert!(dot_leaf.len() <= 255);
        assert!(dot_leaf.starts_with(".profile - Conflicted Copy "), "{dot_leaf}");
        assert!(!dot_leaf.starts_with(' '));
        // Multi-byte CJK content crossing the 255-byte boundary truncates on a char boundary.
        for count in [60usize, 70, 80, 90, 100] {
            let path = format!("dir/{}.txt", "文".repeat(count));
            let leaf = revision_name(&path).unwrap();
            assert!(leaf.starts_with("dir/"), "parent path preserved");
            let name = leaf.rsplit('/').next().unwrap();
            assert!(name.len() <= 255, "cjk leaf {} bytes", name.len());
            assert!(std::str::from_utf8(name.as_bytes()).is_ok());
            assert!(!name.starts_with(' '));
            assert!(name.contains(" - Conflicted Copy "));
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join(name), b"x").expect("cjk conflict leaf must be creatable");
        }
        // Only dot: treated as plain stem, length bounded, non-empty.
        let only_dot = fit_conflict_leaf(&".".repeat(300), tag);
        assert!(only_dot.len() <= 255 && !only_dot.starts_with(' '));
        assert!(only_dot.starts_with('.'));
    }

    #[test]
    fn ordinary_sync_after_on_demand_accepts_identical_content() {
        let (dir, mut runner, mut remote) = setup();
        let data = vec![7; 4096];
        fs::write(dir.join("local/a.bin"), &data).unwrap();
        remote.files.insert("a.bin".into(), data.clone());
        remote.set_demand_mode(true);
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert_eq!(report.conflicts, 0);
        assert_eq!((report.uploaded, report.downloaded), (0, 0));
        assert_eq!(fs::read(dir.join("local/a.bin")).unwrap(), data);
        fs::remove_dir_all(dir).unwrap();
    }
    fn mode_of(path: &Path) -> u32 {
        fs::symlink_metadata(path).unwrap().mode() & 0o777
    }
    #[test]
    fn ordinary_download_preserves_existing_file_permissions() {
        let (dir, mut runner, mut remote) = setup();
        let script = dir.join("local/script.sh");
        let data = dir.join("local/data.txt");
        fs::write(&script, b"#!/bin/sh\n").unwrap();
        fs::write(&data, b"v1").unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(&data, fs::Permissions::from_mode(0o640)).unwrap();
        runner.run(&mut remote).unwrap();
        // Only the remote content changes; the replacement must keep the
        // permission bits of the file being overwritten.
        remote.files.insert("script.sh".into(), b"#!/bin/sh\necho v2\n".to_vec());
        remote.files.insert("data.txt".into(), b"v2".to_vec());
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert_eq!(report.downloaded, 2);
        assert_eq!(fs::read(&script).unwrap(), b"#!/bin/sh\necho v2\n");
        assert_eq!(fs::read(&data).unwrap(), b"v2");
        assert_eq!(mode_of(&script), 0o755);
        assert_eq!(mode_of(&data), 0o640);
        fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn ordinary_download_keeps_edit_during_remote_name_check() {
        let (dir, mut runner, mut remote) = setup();
        enable_names(&dir, &mut runner);
        let path = dir.join("local/document.txt");
        fs::write(&path, b"base").unwrap();
        assert_eq!(runner.run(&mut remote).unwrap().uploaded, 1);

        remote.files.insert("document.txt".into(), b"NAS!".to_vec());
        let edited_path = path.clone();
        remote.on_name_check = Some(Box::new(move || {
            fs::write(edited_path, b"edit").unwrap();
        }));

        let report = runner.run(&mut remote).unwrap();
        let local_content = fs::read(path).unwrap();
        fs::remove_dir_all(dir).unwrap();
        assert_eq!(local_content, b"edit");
        assert_eq!((report.downloaded, report.failed), (0, 1));
    }
    #[test]
    fn first_download_skips_inheritance_and_swapped_targets_are_kept() {
        // First download has nothing to inherit; the ordinary staged mode lands.
        let (dir, mut runner, mut remote) = setup();
        remote.files.insert("fresh.bin".into(), b"first".to_vec());
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        let fresh = dir.join("local/fresh.bin");
        assert_eq!(fs::read(&fresh).unwrap(), b"first");
        assert!(fs::symlink_metadata(&fresh).unwrap().is_file());
        fs::remove_dir_all(dir).unwrap();

        // A target swapped to a symlink or directory between scan and publish
        // is kept as-is. A directory swap fails the file for the round; a
        // symlink additionally makes the post-round rescan reject the tree,
        // because local sync roots may not contain symlinks at all.
        for swapped in ["symlink", "dir"] {
            let (dir, mut runner, mut remote) = setup();
            fs::write(dir.join("local/a.bin"), b"local").unwrap();
            runner.run(&mut remote).unwrap();
            remote.files.insert("a.bin".into(), b"remote".to_vec());
            let target = dir.join("local/a.bin");
            let elsewhere = dir.join("elsewhere");
            let round = runner.run_with_checked(&mut remote, || {
                fs::remove_file(&target).unwrap();
                if swapped == "symlink" {
                    std::os::unix::fs::symlink(&elsewhere, &target).unwrap();
                } else {
                    fs::create_dir(&target).unwrap();
                }
            });
            match (swapped, round) {
                ("symlink", Err(e)) => assert!(e.contains("拒绝同步符号链接"), "swapped={swapped}：{e}"),
                ("dir", Ok(report)) => {
                    assert_eq!(report.failed, 1, "swapped={swapped}：{:?}", report.errors);
                }
                (swapped, result) => panic!("swapped={swapped}：意外的运行结果 {result:?}"),
            }
            let meta = fs::symlink_metadata(&target).unwrap();
            if swapped == "symlink" {
                assert!(meta.file_type().is_symlink(), "swapped={swapped}");
            } else {
                assert!(meta.is_dir(), "swapped={swapped}");
            }
            assert_eq!(
                remote.files.get("a.bin").map(Vec::as_slice),
                Some(b"remote".as_slice()),
                "swapped={swapped}"
            );
            fs::remove_dir_all(dir).unwrap();
        }
    }
    #[test]
    fn staged_file_tightened_to_000_still_syncs_and_publishes_via_handle() {
        let source_dir = tempfile::tempdir().unwrap();
        let source = source_dir.path().join("source.bin");
        fs::write(&source, b"payload").unwrap();
        let out_dir = tempfile::tempdir().unwrap();
        let staged = copy_in(out_dir.path(), &source).unwrap();
        // Open before tightening; chmod and fsync go through the same handle,
        // and the swap itself never needs a fresh path-based open.
        let handle = File::open(&staged).unwrap();
        handle.set_permissions(fs::Permissions::from_mode(0o000)).unwrap();
        handle.sync_all().unwrap();
        let dest = out_dir.path().join("published.bin");
        persist_staged(staged, &dest, true).unwrap();
        let meta = fs::symlink_metadata(&dest).unwrap();
        assert!(meta.is_file());
        assert_eq!(meta.mode() & 0o777, 0o000);
        // The pre-opened handle still reads the published content.
        let mut content = Vec::new();
        {
            let mut reader = handle;
            reader.read_to_end(&mut content).unwrap();
        }
        assert_eq!(content, b"payload");
    }
    #[test]
    fn invalid_download_stamp_is_refreshed_on_the_next_listing() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("remote.bin");
        fs::write(&file, b"before").unwrap();
        let mut disk = DiskRemote {
            file: file.clone(),
            entry: None,
        };
        disk.refresh();
        let expected = disk.entry.clone().unwrap();
        let mut remote = CachedDiskRemote {
            disk,
            listing: Some(expected.clone()),
        };
        fs::write(file, b"after!").unwrap();

        assert!(verified_download(&mut remote, &expected, None, dir.path()).is_err());
        let current = remote.scan().unwrap().remove("large.bin").unwrap();
        let (download, _) = verified_download(&mut remote, &current, None, dir.path()).unwrap();
        assert_eq!(fs::read(download).unwrap(), b"after!");
    }
    #[test]
    fn download_version_change_refreshes_listing_before_retry() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("remote.bin");
        fs::write(&file, b"unchanged content").unwrap();
        let mut disk = DiskRemote { file, entry: None };
        disk.refresh();
        let expected = disk.entry.clone().unwrap();
        // A new remote version can retain the same bytes.
        disk.refresh();
        let mut remote = CachedDiskRemote {
            disk,
            listing: Some(expected.clone()),
        };
        assert!(verified_download(&mut remote, &expected, None, dir.path()).is_err());
        let current = remote.scan().unwrap().remove("large.bin").unwrap();
        let (download, _) = verified_download(&mut remote, &current, None, dir.path()).unwrap();
        assert_eq!(fs::read(download).unwrap(), b"unchanged content");
    }
    #[test]
    fn large_file_round_trips_through_runner() {
        use std::os::unix::fs::FileExt;
        let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let root = dir.path().join("local");
        let mut runner = new_runner(
            &root,
            &dir.path().join("state"),
            "disk".into(),
            Mode::TwoWay,
            Filter::default(),
        )
        .unwrap();
        let local = root.join("large.bin");
        seed_large_file(&local);
        let mut remote = DiskRemote {
            file: dir.path().join("remote.bin"),
            entry: None,
        };
        let up = runner.run(&mut remote).unwrap();
        assert_eq!(up.failed, 0, "{:?}", up.errors);
        assert_eq!((up.uploaded, up.wire_bytes), (1, LARGE_OFFSET + 4));
        assert_eq!(
            digest_file(&local).unwrap(),
            digest_file(&remote.file).unwrap()
        );
        fs::OpenOptions::new()
            .write(true)
            .open(&remote.file)
            .unwrap()
            .write_all_at(b"NAS!", LARGE_OFFSET)
            .unwrap();
        remote.refresh();
        let down = runner.run(&mut remote).unwrap();
        assert_eq!(down.failed, 0, "{:?}", down.errors);
        assert_eq!((down.downloaded, down.wire_bytes), (1, LARGE_OFFSET + 4));
        assert_eq!(
            digest_file(&local).unwrap(),
            digest_file(&remote.file).unwrap()
        );
    }
    struct Memory {
        server_revision: Option<super::super::remote::ServerRevision>,
        name_check_count: usize,
        on_name_check: Option<Box<dyn FnOnce() + Send>>,
        files: BTreeMap<String, Vec<u8>>,
        demand_mode: bool,
        fail: bool,
        deny_read: bool,
        lose_write_ack: bool,
    }
    impl RemoteFs for Memory {
        fn check_names(&mut self, path: &str) -> Result<(), String> {
            self.name_check_count += 1;
            if let Some(on_name_check) = self.on_name_check.take() {
                on_name_check();
            }
            if !valid_relative(path) { return Err("invalid path".into()); }
            NameIndex::new(self.scan()?.into_values().map(|e| (e.path, e.is_dir))).check(path)
        }
        fn set_demand_mode(&mut self, enabled: bool) {
            self.demand_mode = enabled;
        }
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            Ok(self
                .files
                .iter()
                .map(|(p, b)| {
                    (
                        p.clone(),
                        RemoteEntry { content_hash: None,
                            server_revision: self.server_revision,
                            path: p.clone(),
                            is_dir: false,
                            directory_birth_time: None,
                            size: b.len() as u64,
                            fingerprint: if self.demand_mode {
                                format!(
                                    "rsync-2048-{}",
                                    digest(&super::super::delta::signature(b, 2048))
                                )
                            } else {
                                digest(&super::super::delta::signature(b, 1024))
                            },
                            version: 1,
                            content_version: 1,
                            generation: 0,
                            mtime: 1,
                        },
                    )
                })
                .collect())
        }
        fn read(&mut self, p: &str, _: Option<&[u8]>) -> Result<Transfer, String> {
            if self.deny_read {
                return Err("download forbidden".into());
            }
            let b = self.files.get(p).ok_or("missing")?.clone();
            Ok(Transfer {
                wire_bytes: b.len() as u64,
                bytes: b,
                delta: false,
            })
        }
        fn write(
            &mut self,
            p: &str,
            b: &[u8],
            e: Option<&RemoteEntry>,
        ) -> Result<TransferStats, String> {
            if self.fail {
                return Err("offline".into());
            }
            if self.scan()?.get(p) != e {
                return Err("changed".into());
            }
            self.files.insert(p.into(), b.to_vec());
            if std::mem::take(&mut self.lose_write_ack) {
                return Err("lost upload response".into());
            }
            Ok(TransferStats {
                wire_bytes: b.len() as u64,
                delta: false,
            })
        }
        fn mkdir(&mut self, _: &str) -> Result<(), String> {
            Ok(())
        }
        fn remove(&mut self, p: &str, _: &RemoteEntry) -> Result<(), String> {
            self.files.remove(p);
            Ok(())
        }
    }
    fn new_runner(root: &Path, state: &Path, identity: String, mode: Mode, filter: Filter) -> Result<Runner, String> {
        let mut runner = Runner::new(root, state, identity, mode, filter)?;
        runner.set_name_policy_source(crate::name_experiment::NamePolicySource::new(state.parent().unwrap().join("name-compatibility.json")));
        Ok(runner)
    }
    fn enable_names(d: &Path, runner: &mut Runner) {
        let source = crate::name_experiment::NamePolicySource::new(d.join("name-compatibility.json"));
        assert!(matches!(source.save_confirmed(true), crate::name_experiment::PolicySaveOutcome::Saved(_)));
        runner.set_name_policy_source(source);
    }
    fn setup() -> (PathBuf, Runner, Memory) {
        let d = std::env::temp_dir().join(format!(
            "fnsync-runner-{}",
            super::super::client::uuid().unwrap()
        ));
        let mut r = new_runner(
            &d.join("local"),
            &d.join("state"),
            "nas/root".into(),
            Mode::TwoWay,
            Filter::default(),
        )
        .unwrap();
        r.set_name_policy_source(crate::name_experiment::NamePolicySource::new(d.join("name-compatibility.json")));
        (
            d,
            r,
            Memory {
                server_revision: None,
                name_check_count: 0,
                on_name_check: None,
                files: BTreeMap::new(),
                demand_mode: false,
                fail: false,
                deny_read: false,
                lose_write_ack: false,
            },
        )
    }

    #[test]
    fn completed_file_log_survives_a_later_round_scan_failure() {
        struct FailingFinalScan {
            memory: Memory,
            written: bool,
        }
        impl RemoteFs for FailingFinalScan {
            fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
                if self.written { Err("final scan unavailable".into()) } else { self.memory.scan() }
            }
            fn stat(&mut self, path: &str) -> Result<Option<RemoteEntry>, String> {
                Ok(self.memory.scan()?.remove(path))
            }
            fn read(&mut self, path: &str, basis: Option<&[u8]>) -> Result<Transfer, String> {
                self.memory.read(path, basis)
            }
            fn write(&mut self, path: &str, bytes: &[u8], expected: Option<&RemoteEntry>) -> Result<TransferStats, String> {
                let result = self.memory.write(path, bytes, expected)?;
                self.written = true;
                Ok(result)
            }
            fn mkdir(&mut self, path: &str) -> Result<(), String> { self.memory.mkdir(path) }
            fn remove(&mut self, path: &str, expected: &RemoteEntry) -> Result<(), String> {
                self.memory.remove(path, expected)
            }
        }
        let (directory, mut runner, memory) = setup();
        fs::write(directory.join("local/file.txt"), b"payload").unwrap();
        let (sender, logs) = std::sync::mpsc::channel();
        runner.set_log_sink(7, "每日资料同步".into(), sender);
        let mut remote = FailingFinalScan { memory, written: false };
        assert_eq!(runner.run(&mut remote).unwrap_err(), "final scan unavailable");
        let entries: Vec<_> = logs.try_iter().collect();
        assert_eq!(entries.len(), 1);
        assert_eq!((&*entries[0].task, &*entries[0].file, &*entries[0].action, entries[0].ok),
            ("每日资料同步", "file.txt", "up", true));
        assert!(entries[0].at > 0);
        assert_eq!(remote.memory.files["file.txt"], b"payload");
        fs::remove_dir_all(directory).unwrap();
    }

    #[derive(Default)]
    struct ScanChoiceRemote { incremental: usize, full: usize }
    impl RemoteFs for ScanChoiceRemote {
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            self.incremental += 1;
            Ok(BTreeMap::new())
        }
        fn scan_all(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            self.full += 1;
            Ok(BTreeMap::new())
        }
        fn read(&mut self, _: &str, _: Option<&[u8]>) -> Result<Transfer, String> { unreachable!() }
        fn write(&mut self, _: &str, _: &[u8], _: Option<&RemoteEntry>) -> Result<TransferStats, String> { unreachable!() }
        fn mkdir(&mut self, _: &str) -> Result<(), String> { unreachable!() }
        fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> { unreachable!() }
    }

    #[test]
    fn ordinary_unchanged_round_uses_incremental_remote_observation() {
        let (dir, mut runner, _) = setup();
        let mut remote = ScanChoiceRemote::default();
        for _ in 0..2 { assert_eq!(runner.run(&mut remote).unwrap().failed, 0); }
        assert_eq!((remote.incremental, remote.full), (2, 0), "ordinary rounds bypassed the persistent remote feed");
        fs::remove_dir_all(dir).unwrap();
    }

    /// A remote whose observation fails. Every mutation is a test failure:
    /// an unobserved tree must never reach upload, download or delete planning.
    struct Unobserved;
    impl RemoteFs for Unobserved {
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> { Err("同步视图正在构建".into()) }
        fn read(&mut self, _: &str, _: Option<&[u8]>) -> Result<Transfer, String> { unreachable!("download from an unobserved tree") }
        fn write(&mut self, _: &str, _: &[u8], _: Option<&RemoteEntry>) -> Result<TransferStats, String> { unreachable!("upload from an unobserved tree") }
        fn mkdir(&mut self, _: &str) -> Result<(), String> { unreachable!("directory from an unobserved tree") }
        fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> { unreachable!("delete from an unobserved tree") }
    }

    #[test]
    fn failed_observation_never_uploads_downloads_or_deletes() {
        let (dir, mut runner, mut memory) = setup();
        for name in ["kept.txt", "changed.txt"] {
            fs::write(dir.join("local").join(name), b"before").unwrap();
        }
        assert_eq!(runner.run(&mut memory).unwrap().uploaded, 2);
        // Each side then holds a change the next round would have to act on.
        fs::remove_file(dir.join("local/kept.txt")).unwrap();
        fs::write(dir.join("local/changed.txt"), b"after").unwrap();
        memory.files.insert("remote-only.txt".into(), b"elsewhere".to_vec());
        let mut remote = Unobserved;
        assert_eq!(runner.run(&mut remote).unwrap_err(), "同步视图正在构建");
        assert_eq!(memory.files.len(), 3, "the failed observation planned a delete");
        assert_eq!(memory.files["changed.txt"], b"before", "the failed observation uploaded");
        assert!(!dir.join("local/kept.txt").exists() && !dir.join("local/remote-only.txt").exists(),
            "the failed observation restored or downloaded a file");
        assert_eq!(memory.files["remote-only.txt"], b"elsewhere");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn explicit_remote_delete_approval_forces_a_complete_observation() {
        let (dir, mut runner, _) = setup();
        let mut remote = ScanChoiceRemote::default();
        runner.approve_remote_deletes_once("a".repeat(64));
        assert!(runner.run(&mut remote).unwrap().stale_remote_delete_approval);
        assert_eq!((remote.incremental, remote.full), (0, 1), "delete approval reused an incremental view");
        fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn alignment_two_way_and_upload_only_touch_updates_metadata_and_survives_restart() {
        struct Timed { memory:Memory, mtime:u64, updates:usize }
        impl RemoteFs for Timed {
            fn scan(&mut self)->Result<BTreeMap<String,RemoteEntry>,String>{let mut entries=self.memory.scan()?;for entry in entries.values_mut(){entry.mtime=self.mtime;}Ok(entries)}
            fn read(&mut self,p:&str,b:Option<&[u8]>)->Result<Transfer,String>{self.memory.read(p,b)}
            fn write(&mut self,_:&str,_:&[u8],_:Option<&RemoteEntry>)->Result<TransferStats,String>{panic!("touch used content upload")}
            fn write_from(&mut self,p:&str,source:&Path,expected:Option<&RemoteEntry>)->Result<TransferStats,String>{
                assert_eq!(self.scan()?.get(p),expected);assert_eq!(fs::read(source).unwrap(),self.memory.files[p]);
                self.mtime=fs::metadata(source).unwrap().modified().unwrap().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();self.updates+=1;Ok(TransferStats {wire_bytes:0,delta:true})}
            fn mkdir(&mut self,_:&str)->Result<(),String>{panic!("touch made a directory")}
            fn remove(&mut self,_:&str,_:&RemoteEntry)->Result<(),String>{panic!("touch removed content")}
        }
        for mode in [Mode::TwoWay,Mode::UploadOnly] {
            let (dir,mut runner,mut memory)=setup();memory.files.insert("doc.txt".into(),b"same bytes".to_vec());assert_eq!(runner.run(&mut memory).unwrap().failed,0);
            runner.mode=mode;let mut remote=Timed{memory,mtime:1,updates:0};assert_eq!(runner.run(&mut remote).unwrap().failed,0);
            let path=dir.join("local/doc.txt");restore_mtime(&path,2).unwrap();let report=runner.run(&mut remote).unwrap();
            assert_eq!((report.failed,report.wire_bytes,remote.mtime,remote.updates),(0,0,2,1),"{:?}",report.errors);
            drop(runner);let mut restored=new_runner(&dir.join("local"),&dir.join("state"),"nas/root".into(),mode,Filter::default()).unwrap();
            assert_eq!(restored.run(&mut remote).unwrap().failed,0);assert_eq!(remote.updates,1,"restart repeated the touch");
            restore_mtime(&path,3).unwrap();restored.set_preserve_remote_originals(true);assert_eq!(restored.run(&mut remote).unwrap().failed,0);assert_eq!(remote.updates,1,"original protection allowed NAS metadata change");
            // Re-enabling metadata propagation must not replay a protected touch.
            restored.set_preserve_remote_originals(false);assert_eq!(restored.run(&mut remote).unwrap().failed,0);assert_eq!(remote.updates,1);
            restore_mtime(&path,4).unwrap();
            let old_metadata=restored.metadata.clone();let old_ledger=fs::read(dir.join("state/ledger.json")).unwrap();
            fs::rename(dir.join("state/ledger.json"),dir.join("state/saved-ledger.json")).unwrap();fs::create_dir(dir.join("state/ledger.json")).unwrap();
            let report=restored.run(&mut remote).unwrap();assert_eq!(report.failed,1);assert_eq!(restored.metadata,old_metadata,"failed save advanced metadata baseline");
            assert_eq!(remote.updates, 1, "metadata was sent without durable recovery state");
            fs::remove_dir(dir.join("state/ledger.json")).unwrap();fs::write(dir.join("state/ledger.json"),old_ledger).unwrap();
            drop(restored);fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn alignment_two_way_remote_touch_updates_only_local_time() {
        struct Touched(Memory);
        impl RemoteFs for Touched {
            fn scan(&mut self)->Result<BTreeMap<String,RemoteEntry>,String>{let mut tree=self.0.scan()?;for entry in tree.values_mut(){entry.mtime=2;}Ok(tree)}
            fn read(&mut self,_:&str,_:Option<&[u8]>)->Result<Transfer,String>{panic!("remote touch downloaded contents")}
            fn write(&mut self,_:&str,_:&[u8],_:Option<&RemoteEntry>)->Result<TransferStats,String>{panic!("remote touch wrote NAS")}
            fn mkdir(&mut self,_:&str)->Result<(),String>{panic!("remote touch created directory")}
            fn remove(&mut self,_:&str,_:&RemoteEntry)->Result<(),String>{panic!("remote touch removed content")}
        }
        let (dir,mut runner,mut memory)=setup();memory.files.insert("doc.txt".into(),b"same bytes".to_vec());assert_eq!(runner.run(&mut memory).unwrap().failed,0);
        let mut remote=Touched(memory);let report=runner.run(&mut remote).unwrap();assert_eq!((report.failed,report.wire_bytes,report.downloaded,report.uploaded),(0,0,0,0));
        assert_eq!(fs::metadata(dir.join("local/doc.txt")).unwrap().modified().unwrap().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs(),2);
        drop(runner);fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn alignment_download_only_metadata_change_updates_time_without_transferring_bytes() {
        struct Touched(Memory);
        impl RemoteFs for Touched {
            fn scan(&mut self)->Result<BTreeMap<String,RemoteEntry>,String> {
                let mut entries=self.0.scan()?; for entry in entries.values_mut(){entry.mtime=2;} Ok(entries)
            }
            fn read(&mut self,_:&str,_:Option<&[u8]>)->Result<super::super::remote::Transfer,String>{panic!("metadata-only change transferred bytes")}
            fn write(&mut self,_:&str,_:&[u8],_:Option<&RemoteEntry>)->Result<TransferStats,String>{panic!("download-only change wrote to NAS")}
            fn mkdir(&mut self,_:&str)->Result<(),String>{panic!("download-only change created NAS directory")}
            fn remove(&mut self,_:&str,_:&RemoteEntry)->Result<(),String>{panic!("download-only change deleted NAS content")}
        }
        let (dir,mut runner,mut remote)=setup(); runner.mode=Mode::DownloadOnly;
        remote.files.insert("doc.txt".into(),b"NAS bytes".to_vec()); assert_eq!(runner.run(&mut remote).unwrap().downloaded,1);
        use std::os::fd::{AsRawFd, FromRawFd};
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        assert!(fd >= 0);
        let mut watch = unsafe { File::from_raw_fd(fd) };
        let name = std::ffi::CString::new(dir.join("local/doc.txt").as_os_str().as_encoded_bytes()).unwrap();
        // Linux reports utimensat itself as IN_MODIFY. Watch for reads,
        // writable descriptors and replacement of the original inode.
        assert!(unsafe { libc::inotify_add_watch(watch.as_raw_fd(), name.as_ptr(),
            libc::IN_ACCESS | libc::IN_CLOSE_WRITE | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF) } >= 0);
        let mut touched=Touched(remote); let report=runner.run(&mut touched).unwrap();
        assert_eq!((report.downloaded,report.uploaded,report.failed,report.wire_bytes),(0,0,0,0),"{:?}",report.errors);
        let events = watch.read(&mut [0u8; 1024]);
        assert!(matches!(events, Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock),
            "warm metadata download accessed or replaced file content: {events:?}");
        assert_eq!(fs::metadata(dir.join("local/doc.txt")).unwrap().modified().unwrap().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs(),2);
        assert_eq!(fs::read(dir.join("local/doc.txt")).unwrap(),b"NAS bytes"); drop(runner); fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn alignment_native_ledger_enrichment_survives_restart_without_losing_local_edits() {
        let (dir, mut runner, mut remote)=setup(); remote.files.insert("doc.txt".into(),b"abc".to_vec());
        assert_eq!(runner.run(&mut remote).unwrap().failed,0);
        let saved:serde_json::Value=serde_json::from_slice(&fs::read(dir.join("state/ledger.json")).unwrap()).unwrap();
        assert_eq!(saved["baseline"]["doc.txt"]["remote_content_hash"],"6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85");
        fs::write(dir.join("local/doc.txt"),b"local edit").unwrap(); drop(runner);
        let mut restored=new_runner(&dir.join("local"),&dir.join("state"),"nas/root".into(),Mode::TwoWay,Filter::default()).unwrap();
        let report=restored.run(&mut remote).unwrap();
        assert_eq!((report.uploaded,report.failed,report.conflicts),(1,0,0),"{:?}",report.errors);
        assert_eq!(remote.files["doc.txt"],b"local edit"); drop(restored); fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn failed_path_backoff_keeps_unrelated_files_syncing_and_retries_an_edit() {
        struct Denied {
            memory: Memory,
            attempts: usize,
        }
        impl RemoteFs for Denied {
            fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> { self.memory.scan() }
            fn read(&mut self, path: &str, basis: Option<&[u8]>) -> Result<Transfer, String> {
                self.memory.read(path, basis)
            }
            fn write(&mut self, path: &str, bytes: &[u8], expected: Option<&RemoteEntry>) -> Result<TransferStats, String> {
                if path == "bad.txt" {
                    self.attempts += 1;
                    return Err("upload failed: HTTP 503 temporarily unavailable".into());
                }
                self.memory.write(path, bytes, expected)
            }
            fn mkdir(&mut self, path: &str) -> Result<(), String> { self.memory.mkdir(path) }
            fn remove(&mut self, path: &str, expected: &RemoteEntry) -> Result<(), String> { self.memory.remove(path, expected) }
        }
        let (dir, mut runner, memory) = setup();
        let mut remote = Denied { memory, attempts: 0 };
        fs::write(dir.join("local/bad.txt"), b"pending upload").unwrap();
        let first = runner.run(&mut remote).unwrap();
        assert_eq!(first.failed, 1);
        assert_eq!(remote.attempts, 1);
        fs::write(dir.join("local/good.txt"), b"independent upload").unwrap();
        let second = runner.run(&mut remote).unwrap();
        assert_eq!((second.failed, second.uploaded), (1, 1));
        assert_eq!(remote.attempts, 1, "an unrelated edit immediately retried the failed path");
        assert_eq!(remote.memory.files["good.txt"], b"independent upload");
        assert!(second.errors.iter().any(|error| error.contains("temporarily unavailable")));
        fs::write(dir.join("local/bad.txt"), b"new pending upload").unwrap();
        assert_eq!(runner.run(&mut remote).unwrap().failed, 1);
        assert_eq!(remote.attempts, 2, "a changed failed path did not retry");
        assert_eq!(fs::read(dir.join("local/bad.txt")).unwrap(), b"new pending upload");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn alignment_ordinary_download_keeps_remote_mtime_through_staging() {
        let (dir, mut runner, mut remote) = setup();
        remote.files.insert("doc.txt".into(),b"NAS bytes".to_vec());
        let report = runner.run(&mut remote).unwrap();
        assert_eq!((report.downloaded,report.failed),(1,0),"{:?}",report.errors);
        let path=dir.join("local/doc.txt");
        assert_eq!(fs::read(&path).unwrap(),b"NAS bytes");
        assert_eq!(fs::metadata(&path).unwrap().modified().unwrap().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs(),1);
        drop(runner); fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn alignment_staged_copy_preserves_source_modification_time() {
        let dir=tempfile::tempdir().unwrap(); let source=dir.path().join("source");
        fs::write(&source,b"same bytes").unwrap();
        File::open(&source).unwrap().set_times(fs::FileTimes::new().set_modified(std::time::UNIX_EPOCH+std::time::Duration::from_secs(123))).unwrap();
        let copy=copy_in(&dir.path().join("stage"),&source).unwrap();
        assert_eq!(fs::read(&copy).unwrap(),b"same bytes");
        assert_eq!(fs::metadata(&copy).unwrap().modified().unwrap(),std::time::UNIX_EPOCH+std::time::Duration::from_secs(123));
    }

    #[test]
    fn revision_migration_preserves_ordinary_edits_and_persists_server_revision() {
        let (dir, mut runner, mut remote) = setup();
        fs::write(dir.join("local/doc.txt"), b"original").unwrap();
        assert_eq!(runner.run(&mut remote).unwrap().uploaded, 1);
        let old = fs::read(dir.join("state/ledger.json")).unwrap();
        assert!(!String::from_utf8_lossy(&old).contains("remote_revision"));
        fs::write(dir.join("local/doc.txt"), b"localmod").unwrap();
        let revision = super::super::remote::ServerRevision { epoch: u64::MAX, sync_id: 9 };
        remote.server_revision = Some(revision);
        let report = runner.run(&mut remote).unwrap();
        assert_eq!((report.uploaded, report.failed, report.conflicts), (1, 0, 0), "{:?}", report.errors);
        assert_eq!(remote.files["doc.txt"], b"localmod");
        drop(runner);
        let restored = new_runner(&dir.join("local"), &dir.join("state"), "nas/root".into(), Mode::TwoWay, Filter::default()).unwrap();
        assert_eq!(restored.baseline["doc.txt"].remote_revision, Some(revision));
        assert_eq!(fs::read(dir.join("state/ledger-before-revisions.json")).unwrap(), old);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn experimental_names_default_off_preserves_distinct_raw_names() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/A.txt"), b"upper").unwrap();
        fs::write(d.join("local/a.txt"), b"lower").unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0);
        assert_eq!(remote.files.get("A.txt").map(Vec::as_slice), Some(b"upper".as_slice()));
        assert_eq!(remote.files.get("a.txt").map(Vec::as_slice), Some(b"lower".as_slice()));
        assert_eq!(remote.name_check_count, 0);
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn experimental_names_default_off_case_change_uses_ordinary_sync() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/A.txt"), b"upper").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/A.txt"), d.join("local/a.txt")).unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0);
        assert_eq!(remote.files, BTreeMap::from([("a.txt".into(), b"upper".to_vec())]));
        assert!(runner.pending_renames.is_empty());
        assert_eq!(remote.name_check_count, 0);
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn experimental_names_corrupt_policy_preserves_core_raw_uploads() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("name-compatibility.json"), b"broken").unwrap();
        fs::write(d.join("local/CON.txt"), b"raw").unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0);
        assert_eq!(remote.files.get("CON.txt").map(Vec::as_slice), Some(b"raw".as_slice()));
        assert_eq!(remote.name_check_count, 0);
        assert_eq!(fs::read(d.join("name-compatibility.json")).unwrap(), b"broken");
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn experimental_names_disabled_retains_all_members_of_recorded_collision() {
        let (d, mut runner, mut remote) = setup();
        enable_names(&d, &mut runner);
        fs::write(d.join("local/A.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::write(d.join("local/A.txt"), b"upper edit").unwrap();
        fs::write(d.join("local/a.txt"), b"lower edit").unwrap();
        remote.files.insert("a.txt".into(), b"foreign".to_vec());
        runner.run(&mut remote).unwrap();
        let source = crate::name_experiment::NamePolicySource::new(d.join("name-compatibility.json"));
        assert!(matches!(source.save_confirmed(false), crate::name_experiment::PolicySaveOutcome::Saved(_)));
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.files, BTreeMap::from([("A.txt".into(), b"original".to_vec()), ("a.txt".into(), b"foreign".to_vec())]));
        assert_eq!(fs::read(d.join("local/A.txt")).unwrap(), b"upper edit");
        assert_eq!(fs::read(d.join("local/a.txt")).unwrap(), b"lower edit");
        assert!(!runner.baseline.contains_key("a.txt"));
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn name_collision_preserves_both_files_and_syncs_unrelated_file() {
        let (d, mut runner, mut remote) = setup();
        enable_names(&d, &mut runner);
        fs::write(d.join("local/A.txt"), b"upper").unwrap();
        fs::write(d.join("local/a.txt"), b"lower").unwrap();
        fs::write(d.join("local/ordinary.txt"), b"other").unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(
            remote.files,
            BTreeMap::from([("ordinary.txt".into(), b"other".to_vec())])
        );
        assert_eq!(fs::read(d.join("local/A.txt")).unwrap(), b"upper");
        assert_eq!(fs::read(d.join("local/a.txt")).unwrap(), b"lower");
        assert!(!runner.baseline.contains_key("A.txt"));
        assert!(!runner.baseline.contains_key("a.txt"));
        assert!(report
            .errors
            .iter()
            .any(|e| e.contains("A.txt") && e.contains("a.txt")));
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn remote_unicode_collision_is_not_downloaded_or_accepted() {
        let (d, mut runner, mut remote) = setup();
        enable_names(&d, &mut runner);
        remote
            .files
            .insert("caf\u{e9}.txt".into(), b"composed".to_vec());
        remote
            .files
            .insert("cafe\u{301}.txt".into(), b"decomposed".to_vec());
        remote
            .files
            .insert("ordinary.txt".into(), b"other".to_vec());
        runner.run(&mut remote).unwrap();
        assert!(!d.join("local/caf\u{e9}.txt").exists());
        assert!(!d.join("local/cafe\u{301}.txt").exists());
        assert_eq!(fs::read(d.join("local/ordinary.txt")).unwrap(), b"other");
        assert_eq!(runner.baseline.len(), 1);
        assert_eq!(remote.files.len(), 3);
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn filtered_directory_collision_blocks_the_other_subtree() {
        let (d, mut runner, mut remote) = setup();
        enable_names(&d, &mut runner);
        runner.filter.excluded_dirs.push("music".into());
        fs::create_dir(d.join("local/Music")).unwrap();
        fs::create_dir(d.join("local/music")).unwrap();
        fs::write(d.join("local/Music/song.txt"), b"song").unwrap();
        fs::write(d.join("local/ordinary.txt"), b"other").unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(
            remote.files,
            BTreeMap::from([("ordinary.txt".into(), b"other".to_vec())])
        );
        assert!(!runner.baseline.contains_key("Music/song.txt"));
        assert!(d.join("local/Music/song.txt").exists());
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn collision_blocks_remote_delete_until_names_are_fixed() {
        let (d, mut runner, mut remote) = setup();
        enable_names(&d, &mut runner);
        fs::write(d.join("local/A.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        let baseline = runner.baseline["A.txt"].clone();
        fs::remove_file(d.join("local/A.txt")).unwrap();
        remote.files.insert("a.txt".into(), b"second".to_vec());
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.files["A.txt"], b"original");
        assert_eq!(remote.files["a.txt"], b"second");
        assert_eq!(runner.baseline["A.txt"], baseline);
        remote.files.remove("a.txt");
        runner.run(&mut remote).unwrap();
        assert!(!remote.files.contains_key("A.txt"));
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn absent_historical_name_does_not_report_a_current_collision() {
        let (d, mut runner, mut remote) = setup();
        enable_names(&d, &mut runner);
        fs::write(d.join("local/A.txt"), b"old").unwrap();
        runner.run(&mut remote).unwrap();
        fs::remove_file(d.join("local/A.txt")).unwrap();
        remote.files.remove("A.txt");
        fs::write(d.join("local/other.txt"), b"new independent file").unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.conflicts, 0);
        assert_eq!(remote.files["other.txt"], b"new independent file");
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn legacy_baseline_unproven_case_substitution_blocks_new_spelling_on_both_sides() {
        let (d, mut runner, mut remote) = setup();
        enable_names(&d, &mut runner);
        fs::write(d.join("local/doc.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        let old = runner.baseline["doc.txt"].clone();
        runner.baseline_ids.clear();
        runner.save().unwrap();
        fs::rename(d.join("local/doc.txt"), d.join("local/DOC.txt")).unwrap();
        let bytes = remote.files.remove("doc.txt").unwrap();
        remote.files.insert("DOC.txt".into(), bytes);
        let report = runner.run(&mut remote).unwrap();
        assert!(report
            .errors
            .iter()
            .any(|e| e.contains("doc.txt") && e.contains("DOC.txt")));
        assert_eq!(runner.baseline["doc.txt"], old);
        assert!(!runner.baseline.contains_key("DOC.txt"));
        drop(runner);
        let mut runner = new_runner(
            &d.join("local"),
            &d.join("state"),
            "nas/root".into(),
            Mode::TwoWay,
            Filter::default(),
        )
        .unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(runner.baseline["doc.txt"], old);
        assert!(!runner.baseline.contains_key("DOC.txt"));
        fs::rename(d.join("local/DOC.txt"), d.join("local/unique.txt")).unwrap();
        let bytes = remote.files.remove("DOC.txt").unwrap();
        remote.files.insert("unique.txt".into(), bytes);
        runner.run(&mut remote).unwrap();
        assert_eq!(runner.baseline["doc.txt"], Pair::default());
        assert!(runner.baseline.contains_key("unique.txt"));
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn removing_one_previously_coexisting_case_name_recovers_remaining_file() {
        let (d, mut runner, mut remote) = setup();
        enable_names(&d, &mut runner);
        fs::write(d.join("local/A.txt"), b"first").unwrap();
        runner.run(&mut remote).unwrap();
        remote
            .files
            .insert("a.txt".into(), b"separate second file".to_vec());
        runner.run(&mut remote).unwrap();
        fs::remove_file(d.join("local/A.txt")).unwrap();
        remote.files.remove("A.txt");
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.conflicts, 0);
        assert_eq!(
            fs::read(d.join("local/a.txt")).unwrap(),
            b"separate second file"
        );
        assert_eq!(runner.baseline["A.txt"], Pair::default());
        assert!(runner.baseline.contains_key("a.txt"));
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn undoing_an_unsubmitted_case_rename_restores_normal_sync() {
        let (d, mut runner, mut remote) = setup();
        enable_names(&d, &mut runner);
        fs::write(d.join("local/Report.txt"), b"report").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(runner.pending_renames.len(), 1);
        fs::rename(d.join("local/report.txt"), d.join("local/Report.txt")).unwrap();
        runner.run(&mut remote).unwrap();
        assert!(runner.pending_renames.is_empty());
        fs::write(d.join("local/Report.txt"), b"edited report").unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.files["Report.txt"], b"edited report");
        fs::remove_dir_all(d).unwrap();
    }
    struct RenameMemory {
        inner: Memory,
        dirs: std::collections::BTreeSet<String>,
        renames: usize,
        lose_ack: bool,
        leave_source: bool,
        receipts: BTreeMap<String, String>,
        denied_verification: bool,
        acks: usize,
        fail_ack: bool,
        raw_mode: bool,
        remembered: BTreeMap<String, String>,
        payload_scan_bytes: u64,
        break_save: Option<PathBuf>,
        restore_on_scan: Option<PathBuf>,
    }
    impl RemoteFs for RenameMemory {
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            if let Some(state) = self.restore_on_scan.take() {
                fs::remove_dir(state.join("ledger.json")).unwrap();
                fs::rename(state.join("ledger-kept.json"), state.join("ledger.json")).unwrap();
            }
            let mut tree = self.inner.scan()?;
            for path in &self.dirs {
                tree.insert(
                    path.clone(),
                    RemoteEntry { content_hash: None,
                        server_revision: None,
                        path: path.clone(),
                        is_dir: true,
                        directory_birth_time: Some(1),
                        size: 0,
                        mtime: 1,
                        fingerprint: String::new(),
                        version: 1,
                        content_version: 1,
                        generation: 0,
                    },
                );
            }
            if self.raw_mode {
                for (p, entry) in &mut tree {
                    if entry.is_dir {
                        continue;
                    }
                    if let Some(canonical) = self.remembered.get(p) {
                        entry.fingerprint = canonical.clone();
                    } else {
                        self.payload_scan_bytes += entry.size;
                    }
                }
            }
            Ok(tree)
        }
        fn scan_for_rename(
            &mut self,
            protected: &[String],
        ) -> Result<BTreeMap<String, RemoteEntry>, String> {
            let was_raw = self.raw_mode;
            self.raw_mode = false;
            let mut tree = self.scan()?;
            self.raw_mode = was_raw;
            if was_raw {
                for (p, entry) in &mut tree {
                    if entry.is_dir {
                        continue;
                    }
                    if let Some(canonical) = self.remembered.get(p) {
                        entry.fingerprint = canonical.clone();
                    } else if protected
                        .iter()
                        .any(|root| p == root || p.starts_with(&format!("{root}/")))
                    {
                        entry.fingerprint = format!(
                            "rsync-2048-{}",
                            digest(&super::super::delta::signature(&self.inner.files[p], 2048))
                        );
                    } else {
                        self.payload_scan_bytes += entry.size;
                    }
                }
            }
            Ok(tree)
        }
        fn remember_verified_signature(
            &mut self,
            p: &str,
            raw: &RemoteEntry,
            canonical: &str,
        ) -> Result<(), String> {
            assert_eq!(p, raw.path);
            assert!(raw.matches_reader(std::io::Cursor::new(&self.inner.files[p]), None)?);
            self.remembered.insert(p.into(), canonical.into());
            Ok(())
        }
        fn read(&mut self, p: &str, b: Option<&[u8]>) -> Result<Transfer, String> {
            self.inner.read(p, b)
        }
        fn write(
            &mut self,
            p: &str,
            b: &[u8],
            e: Option<&RemoteEntry>,
        ) -> Result<TransferStats, String> {
            self.inner.write(p, b, e)
        }
        fn mkdir(&mut self, p: &str) -> Result<(), String> {
            self.dirs.insert(p.into());
            Ok(())
        }
        fn remove(&mut self, p: &str, e: &RemoteEntry) -> Result<(), String> {
            self.dirs.remove(p);
            self.inner.remove(p, e)
        }
        fn supports_rename(&self) -> bool {
            true
        }
        fn rename(
            &mut self,
            from: &str,
            to: &str,
            expected: &RemoteEntry,
        ) -> Result<RemoteEntry, String> {
            if let Some(target) = self.receipts.get(from) {
                assert_eq!(target, to);
                if self.denied_verification {
                    return Err("backend verification denied".into());
                }
                return self
                    .stat(to)?
                    .ok_or("rename result still unconfirmed".into());
            }
            assert_eq!(self.scan()?.get(from), Some(expected));
            assert!(!self.scan()?.contains_key(to));
            self.renames += 1;
            self.receipts.insert(from.into(), to.into());
            if !self.leave_source {
                let paths: Vec<_> = self
                    .inner
                    .files
                    .keys()
                    .filter(|p| *p == from || p.starts_with(&format!("{from}/")))
                    .cloned()
                    .collect();
                for p in paths {
                    let bytes = self.inner.files.remove(&p).unwrap();
                    if let Some(canonical) = self.remembered.remove(&p) {
                        self.remembered
                            .insert(format!("{to}{}", &p[from.len()..]), canonical);
                    }
                    self.inner
                        .files
                        .insert(format!("{to}{}", &p[from.len()..]), bytes);
                }
                let dirs: Vec<_> = self
                    .dirs
                    .iter()
                    .filter(|p| *p == from || p.starts_with(&format!("{from}/")))
                    .cloned()
                    .collect();
                for p in dirs {
                    self.dirs.remove(&p);
                    self.dirs.insert(format!("{to}{}", &p[from.len()..]));
                }
            }
            if self.lose_ack || self.denied_verification {
                return Err("lost rename response".into());
            }
            self.stat(to)?.ok_or("missing renamed target".into())
        }
        fn attempt_rename(
            &mut self, request: &RenameIntent, policy: crate::name_experiment::NamePolicySnapshot,
        ) -> Result<RenameOutcome, String> {
            if !policy.enabled && request.kind != RenameKind::NativeMove {
                return Ok(RenameOutcome::not_submitted(NoSendReason::ExperimentalDisabled));
            }
            if self.receipts.contains_key(&request.remote_from) {
                return self.recover_rename(request);
            }
            let outcome = match self.rename(&request.remote_from, &request.to, &request.expected) {
                Ok(entry) => RenameOutcome::Verified(VerifiedRename {
                    operation: request.id.clone(), entry, receipt: RenameReceipt(request.id.0.clone()),
                }),
                Err(detail) => RenameOutcome::Pending { operation: request.id.clone(), detail },
            };
            Ok(outcome)
        }
        fn recover_rename(&mut self, request: &RenameIntent) -> Result<RenameOutcome, String> {
            let entry = if self.receipts.get(&request.remote_from) == Some(&request.to)
                && !self.denied_verification && self.stat(&request.remote_from)?.is_none() {
                self.stat(&request.to)?
            } else { None };
            Ok(match entry {
                Some(entry) => RenameOutcome::Verified(VerifiedRename {
                    operation: request.id.clone(), entry, receipt: RenameReceipt(request.id.0.clone()),
                }),
                None => RenameOutcome::Pending { operation: request.id.clone(), detail: "fixture rename still unconfirmed".into() },
            })
        }
        fn finish_receipt(&mut self, receipt: &CompletedRename) -> Result<(), String> {
            assert!(receipt.receipt.is_some());
            self.finish_rename(&receipt.from, &receipt.to)
        }
        fn finish_rename(&mut self, from: &str, _: &str) -> Result<(), String> {
            self.acks += 1;
            if self.fail_ack {
                return Err("receipt cleanup unavailable".into());
            }
            self.receipts.remove(from);
            if let Some(state) = self.break_save.take() {
                fs::rename(state.join("ledger.json"), state.join("ledger-kept.json")).unwrap();
                fs::create_dir(state.join("ledger.json")).unwrap();
                self.restore_on_scan = Some(state);
            }
            Ok(())
        }
    }
    struct MetadataRenameRemote {
        inner: RenameMemory,
        mtime: u64,
        generation: u64,
        updates: usize,
        drop_reply: bool,
        touch_during_write: Option<PathBuf>,
        edit_on_stat: Option<PathBuf>,
    }
    impl MetadataRenameRemote {
        fn new(memory: Memory) -> Self {
            Self {
                inner: RenameMemory {
                    inner: memory, dirs: Default::default(), renames: 0, lose_ack: false,
                    leave_source: false, receipts: Default::default(), denied_verification: false,
                    acks: 0, fail_ack: false, raw_mode: false, remembered: Default::default(),
                    payload_scan_bytes: 0, break_save: None, restore_on_scan: None,
                },
                mtime: 1,
                updates: 0,
                generation: 0,
                drop_reply: false,
                touch_during_write: None,
                edit_on_stat: None,
            }
        }
        fn with_time(&self, mut outcome: RenameOutcome) -> RenameOutcome {
            if let RenameOutcome::Verified(verified) = &mut outcome {
                verified.entry.mtime = self.mtime;
            }
            outcome
        }
    }
    impl RemoteFs for MetadataRenameRemote {
        fn stat(&mut self, path: &str) -> Result<Option<RemoteEntry>, String> {
            if let Some(local) = self.edit_on_stat.take() {
                fs::write(local, b"new local content").unwrap();
            }
            Ok(self.scan()?.remove(path))
        }
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            let mut entries = self.inner.scan()?;
            for entry in entries.values_mut().filter(|entry| !entry.is_dir) {
                entry.mtime = self.mtime;
                entry.generation = self.generation;
            }
            Ok(entries)
        }
        fn read(&mut self, path: &str, basis: Option<&[u8]>) -> Result<Transfer, String> {
            self.inner.read(path, basis)
        }
        fn write(&mut self, _: &str, _: &[u8], _: Option<&RemoteEntry>) -> Result<TransferStats, String> {
            panic!("a rename or touch must not upload content")
        }
        fn write_from(&mut self, path: &str, source: &Path, expected: Option<&RemoteEntry>) -> Result<TransferStats, String> {
            assert_eq!(self.scan()?.get(path), expected);
            assert_eq!(fs::read(source).unwrap(), self.inner.inner.files[path]);
            self.mtime = fs::metadata(source).unwrap().modified().unwrap()
                .duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
            self.updates += 1;
            if let Some(path) = self.touch_during_write.take() {
                restore_mtime(&path, 3)?;
            }
            if std::mem::take(&mut self.drop_reply) {
                return Err("lost metadata reply".into());
            }
            Ok(TransferStats { wire_bytes: 0, delta: true })
        }
        fn mkdir(&mut self, path: &str) -> Result<(), String> { self.inner.mkdir(path) }
        fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> {
            panic!("a rename or touch must not delete content")
        }
        fn supports_rename(&self) -> bool { true }
        fn attempt_rename(&mut self, request: &RenameIntent, policy: crate::name_experiment::NamePolicySnapshot) -> Result<RenameOutcome, String> {
            let mut stored_request = request.clone();
            stored_request.expected.mtime = 1;
            let outcome = self.inner.attempt_rename(&stored_request, policy)?;
            Ok(self.with_time(outcome))
        }
        fn recover_rename(&mut self, request: &RenameIntent) -> Result<RenameOutcome, String> {
            let outcome = self.inner.recover_rename(request)?;
            Ok(self.with_time(outcome))
        }
        fn finish_receipt(&mut self, receipt: &CompletedRename) -> Result<(), String> {
            self.inner.finish_receipt(receipt)
        }
    }
    #[test]
    fn native_move_hardlink_ambiguity_protects_source_until_undone() {
        let (d, mut runner, memory) = setup();
        let mut remote = MetadataRenameRemote::new(memory).inner;
        fs::write(d.join("local/source"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/source"), d.join("local/first")).unwrap();
        fs::hard_link(d.join("local/first"), d.join("local/second")).unwrap();
        runner.rename_pairs.extend([("source".into(), "first".into()), ("source".into(), "second".into())]);
        runner.run(&mut remote).unwrap();
        assert_eq!(runner.blocked_moves["source"].targets.len(), 2);
        assert_eq!(remote.renames, 0);
        assert_eq!(remote.inner.files.len(), 1);
        assert_eq!(remote.inner.files["source"], b"original");
        fs::remove_file(d.join("local/second")).unwrap();
        fs::rename(d.join("local/first"), d.join("local/source")).unwrap();
        runner.run(&mut remote).unwrap();
        assert!(runner.blocked_moves.is_empty());
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn native_move_waits_for_new_parents_and_recovers_once_after_restart() {
        let (d, mut runner, memory) = setup();
        let mut remote = MetadataRenameRemote::new(memory).inner;
        fs::create_dir(d.join("local/A")).unwrap();
        fs::write(d.join("local/A/item"), b"original").unwrap();
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        fs::create_dir_all(d.join("local/B/nested")).unwrap();
        fs::rename(d.join("local/A/item"), d.join("local/B/nested/new")).unwrap();
        fs::remove_dir(d.join("local/A")).unwrap();
        runner.rename_pairs.push(("A/item".into(), "B/nested/new".into()));
        remote.inner.deny_read = true;
        remote.inner.fail = true;
        let first = runner.run(&mut remote).unwrap();
        assert_eq!(first.failed, 0, "{:?}", first.errors);
        assert_eq!(remote.renames, 0);
        assert!(remote.dirs.contains("B/nested") && remote.dirs.contains("A"));
        assert_eq!(runner.pending_renames["A/item"].phase, Some(RenamePhase::Queued));
        remote.lose_ack = true;
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 1);
        assert_eq!(runner.pending_renames["A/item"].kind, Some(RenameKind::NativeMove));
        assert!(runner.rename_blocked("A/item.x17895_SYNC.tmp"));
        assert!(remote.dirs.contains("A"));
        drop(runner);
        let mut reopened = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        let recovered = reopened.run(&mut remote).unwrap();
        assert_eq!(recovered.failed, 0, "{:?}", recovered.errors);
        assert_eq!((remote.renames, remote.acks, recovered.uploaded, recovered.downloaded), (1, 1, 0, 0));
        assert!(reopened.pending_renames.is_empty());
        assert_eq!(remote.inner.files["B/nested/new"], b"original");
        assert!(!remote.inner.files.contains_key("A/item"));
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_a04_filtered_move_target_removed_stays_blocked_across_restarts() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
        runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
        let report = runner.run(&mut remote).unwrap();
        assert!(runner.blocked_moves.contains_key("a.txt"), "filtered move must be recorded: {:?} {:?}",
            report.errors, runner.blocked_moves.keys().collect::<Vec<_>>());
        let blocked = &runner.blocked_moves["a.txt"];
        assert_eq!(blocked.targets.keys().collect::<Vec<_>>(), vec!["a.tmp"]);
        assert!(matches!(blocked.reason, NoSendReason::ModeDenied));
        // Target disappears while the source stays missing on the NAS side.
        fs::remove_file(d.join("local/a.tmp")).unwrap();
        for _ in 0..2 {
            drop(runner);
            runner = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
                Mode::TwoWay, Filter::default()).unwrap();
            runner.run(&mut remote).unwrap();
            assert_eq!(remote.files["a.txt"], b"original", "skipped move must not delete remote source");
            assert!(runner.blocked_moves.contains_key("a.txt"), "old ModeDenied block must survive restart");
        }
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_a04_filtered_move_target_gone_and_new_source_is_reconciled() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
        runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
        runner.run(&mut remote).unwrap();
        assert!(runner.blocked_moves.contains_key("a.txt"));
        fs::remove_file(d.join("local/a.tmp")).unwrap();
        // A new, independently created source at a.txt with different content.
        fs::write(d.join("local/a.txt"), b"rebuilt").unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.files["a.txt"], b"rebuilt", "new trustworthy source must reconcile");
        assert!(!runner.blocked_moves.contains_key("a.txt"), "block must clear once the new source is uploaded");
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_a05_confirm_delete_remote_binds_plan_and_deletes_once_with_recovery_copy() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
        runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
        runner.run(&mut remote).unwrap();
        fs::remove_file(d.join("local/a.tmp")).unwrap();
        let report = runner.run(&mut remote).unwrap();
        let issue = report.name_issues.iter().find(|i| i.from == "a.txt").expect("blocked move listed");
        assert!(issue.remote_delete_allowed, "double-missing eligible for confirmation: {:?}", issue);
        let plan_id = issue.remote_delete_plan_id.clone().expect("plan id bound");
        assert!(!plan_id.is_empty());
        // Ordinary ContinueOrdinary cannot bypass.
        assert!(runner.recover_name(&mut remote, "a.txt", NameRecoveryAction::ContinueOrdinary).is_err());
        // A stale/wrong plan id is rejected.
        assert!(runner.recover_name(&mut remote, "a.txt", NameRecoveryAction::DeleteRemote { plan_id: "x".repeat(64) }).is_err());
        assert_eq!(remote.files["a.txt"], b"original");
        runner.recover_name(&mut remote, "a.txt", NameRecoveryAction::DeleteRemote { plan_id }).unwrap();
        assert!(!remote.files.contains_key("a.txt"), "confirmed delete removes the remote original");
        assert!(!runner.blocked_moves.contains_key("a.txt"), "success clears the block");
        let recovery = d.join("state/recovery");
        let copies: Vec<_> = fs::read_dir(&recovery).unwrap().filter_map(Result::ok)
            .filter(|e| fs::read(e.path()).ok().as_deref() == Some(&b"original"[..]))
            .collect();
        assert!(!copies.is_empty(), "recovery copy of the deleted original must be readable");
        // Repeating the approval after success is a no-op: nothing left to delete.
        let again = runner.recover_name(&mut remote, "a.txt", NameRecoveryAction::DeleteRemote { plan_id: "".into() });
        assert!(again.is_err() || !remote.files.contains_key("a.txt"));
        assert!(!remote.files.contains_key("a.txt"));
        let copies_after: usize = fs::read_dir(&recovery).unwrap().filter_map(Result::ok)
            .filter(|e| fs::read(e.path()).ok().as_deref() == Some(&b"original"[..])).count();
        assert_eq!(copies_after, 1, "only one recovery copy of the deleted original");
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_a05_confirm_delete_remote_rejects_changed_version_after_plan() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
        runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
        runner.run(&mut remote).unwrap();
        fs::remove_file(d.join("local/a.tmp")).unwrap();
        let report = runner.run(&mut remote).unwrap();
        let plan_id = report.name_issues.iter().find(|i| i.from == "a.txt")
            .and_then(|i| i.remote_delete_plan_id.clone()).expect("plan id");
        // NAS version changes after the plan was shown.
        remote.files.insert("a.txt".into(), b"new NAS".to_vec());
        let result = runner.recover_name(&mut remote, "a.txt", NameRecoveryAction::DeleteRemote { plan_id });
        assert!(result.is_err(), "stale approval must be rejected: {result:?}");
        assert_eq!(remote.files["a.txt"], b"new NAS");
        assert!(runner.blocked_moves.contains_key("a.txt"));
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_a05_confirm_delete_remote_requires_double_missing_and_two_way() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
        runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
        runner.run(&mut remote).unwrap();
        let report = runner.run(&mut remote).unwrap();
        let issue = report.name_issues.iter().find(|i| i.from == "a.txt").unwrap();
        assert!(!issue.remote_delete_allowed && issue.remote_delete_plan_id.is_none(),
            "target still present must not offer remote deletion: {:?}", issue);
        assert!(runner.recover_name(&mut remote, "a.txt", NameRecoveryAction::DeleteRemote { plan_id: "x".into() }).is_err());
        assert_eq!(remote.files["a.txt"], b"original");
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_a05_confirm_delete_remote_rejects_mode_mismatch_and_restart_reuse() {
        {
            let (d, mut runner, mut remote) = setup();
            fs::write(d.join("local/a.txt"), b"original").unwrap();
            runner.run(&mut remote).unwrap();
            fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
            runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
            runner.run(&mut remote).unwrap();
            fs::remove_file(d.join("local/a.tmp")).unwrap();
            drop(runner);
            let mut runner = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
                Mode::DownloadOnly, Filter::default()).unwrap();
            let report = runner.run(&mut remote).unwrap();
            let plan = report.name_issues.iter().find(|i| i.from == "a.txt")
                .and_then(|i| i.remote_delete_plan_id.clone());
            assert!(plan.is_none(), "non two-way mode must not offer remote delete");
            assert!(runner.recover_name(&mut remote, "a.txt",
                NameRecoveryAction::DeleteRemote { plan_id: "x".repeat(64) }).is_err());
            assert_eq!(remote.files["a.txt"], b"original");
            fs::remove_dir_all(d).unwrap();
        }
        // Approval obtained before a restart cannot be reused afterwards.
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
        runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
        runner.run(&mut remote).unwrap();
        fs::remove_file(d.join("local/a.tmp")).unwrap();
        let report = runner.run(&mut remote).unwrap();
        let plan_id = report.name_issues.iter().find(|i| i.from == "a.txt")
            .and_then(|i| i.remote_delete_plan_id.clone()).expect("plan id");
        drop(runner);
        let mut runner = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        runner.run(&mut remote).unwrap();
        let stale = runner.recover_name(&mut remote, "a.txt",
            NameRecoveryAction::DeleteRemote { plan_id });
        assert!(stale.is_err(), "restart must invalidate the old approval: {stale:?}");
        assert_eq!(remote.files["a.txt"], b"original");
        assert!(runner.blocked_moves.contains_key("a.txt"));
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_a05_confirm_delete_remote_preserve_originals_and_ordinary_conflict_unaffected() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
        runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
        runner.run(&mut remote).unwrap();
        fs::remove_file(d.join("local/a.tmp")).unwrap();
        runner.preserve_remote_originals = true;
        let report = runner.run(&mut remote).unwrap();
        let issue = report.name_issues.iter().find(|i| i.from == "a.txt").unwrap();
        assert!(!issue.remote_delete_allowed, "preserve_remote_originals must not offer delete: {:?}", issue);
        assert!(runner.recover_name(&mut remote, "a.txt",
            NameRecoveryAction::DeleteRemote { plan_id: "x".repeat(64) }).is_err());
        assert_eq!(remote.files["a.txt"], b"original");
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_a05_real_ordinary_conflict_keeps_continue_ordinary_rule() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
        runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
        runner.run(&mut remote).unwrap();
        // The target is still present as a real local object: not double-missing.
        let report = runner.run(&mut remote).unwrap();
        let issue = report.name_issues.iter().find(|i| i.from == "a.txt").unwrap();
        assert!(!issue.remote_delete_allowed);
        assert!(runner.recover_name(&mut remote, "a.txt",
            NameRecoveryAction::ContinueOrdinary).is_err());
        assert!(runner.recover_name(&mut remote, "a.txt",
            NameRecoveryAction::DeleteRemote { plan_id: "x".repeat(64) }).is_err());
        assert_eq!(remote.files["a.txt"], b"original");
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_a04_legacy_mode_denied_without_evidence_never_unlocks() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
        runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
        runner.run(&mut remote).unwrap();
        // Strip the new evidence to imitate a ledger written by an older build.
        let legacy = runner.blocked_moves.get_mut("a.txt").unwrap();
        legacy.filtered = None;
        runner.save().unwrap();
        fs::remove_file(d.join("local/a.tmp")).unwrap();
        fs::write(d.join("local/a.txt"), b"rebuilt").unwrap();
        drop(runner);
        let mut runner = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        runner.run(&mut remote).unwrap();
        assert!(runner.blocked_moves.contains_key("a.txt"), "legacy ModeDenied must not unlock automatically");
        assert_eq!(remote.files["a.txt"], b"original");
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_a04_both_missing_keeps_durable_block_and_reports_confirmation() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
        runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
        runner.run(&mut remote).unwrap();
        fs::remove_file(d.join("local/a.tmp")).unwrap();
        drop(runner);
        let mut runner = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert!(runner.blocked_moves.contains_key("a.txt"));
        assert!(report.errors.iter().any(|e| e.contains("需确认")), "{:?}", report.errors);
        assert_eq!(remote.files["a.txt"], b"original");
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_a04_filtered_target_replaced_by_new_object_reconciles_new_source() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
        runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
        runner.run(&mut remote).unwrap();
        let original = runner.blocked_moves["a.txt"].targets["a.tmp"];
        // Replace the filtered target with a different object (new inode).
        fs::remove_file(d.join("local/a.tmp")).unwrap();
        fs::write(d.join("local/a.tmp"), b"other tmp").unwrap();
        let replaced = runner.local_id("a.tmp").unwrap().unwrap();
        assert!(!original.same_object(replaced), "fixture must replace the filtered target with a new object");
        // and a new trustworthy source appears
        fs::write(d.join("local/a.txt"), b"rebuilt").unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.files["a.txt"], b"rebuilt");
        assert!(!runner.blocked_moves.contains_key("a.txt"));
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_a04_filtered_target_query_error_keeps_block_and_source() {
        struct StatFail { inner: Memory }
        impl RemoteFs for StatFail {
            fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> { self.inner.scan() }
            fn scan_all(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> { self.inner.scan_all() }
            fn stat(&mut self, path: &str) -> Result<Option<RemoteEntry>, String> {
                if path == "a.tmp" { return Err("permission denied".into()); }
                self.inner.stat(path)
            }
            fn read(&mut self, p: &str, b: Option<&[u8]>) -> Result<Transfer, String> { self.inner.read(p, b) }
            fn write(&mut self, p: &str, b: &[u8], e: Option<&RemoteEntry>) -> Result<TransferStats, String> { self.inner.write(p, b, e) }
            fn mkdir(&mut self, p: &str) -> Result<(), String> { self.inner.mkdir(p) }
            fn remove(&mut self, p: &str, e: &RemoteEntry) -> Result<(), String> { self.inner.remove(p, e) }
        }
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
        runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
        runner.run(&mut remote).unwrap();
        assert!(runner.blocked_moves.contains_key("a.txt"));
        // Target disappears and a new source appears, but the target probe fails.
        fs::remove_file(d.join("local/a.tmp")).unwrap();
        fs::write(d.join("local/a.txt"), b"rebuilt").unwrap();
        let mut wrapped = StatFail { inner: remote };
        let report = runner.run(&mut wrapped).unwrap();
        assert!(runner.blocked_moves.contains_key("a.txt"), "query failure must keep the block: {:?}", report.errors);
        assert_eq!(wrapped.inner.files["a.txt"], b"original", "unverified move must not delete or overwrite remote source");
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn fix026_a04_blocked_move_survives_restart_and_restore_removes_it() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/a.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/a.txt"), d.join("local/a.tmp")).unwrap();
        runner.rename_pairs.push(("a.txt".into(), "a.tmp".into()));
        runner.run(&mut remote).unwrap();
        drop(runner);
        let mut runner = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        assert!(runner.blocked_moves.contains_key("a.txt"));
        fs::rename(d.join("local/a.tmp"), d.join("local/a.txt")).unwrap();
        runner.run(&mut remote).unwrap();
        assert!(!runner.blocked_moves.contains_key("a.txt"), "restored source removes the block");
        assert_eq!(remote.files["a.txt"], b"original");
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn native_move_collision_survives_restart_and_only_retries_as_native() {
        let (d, mut runner, memory) = setup();
        let mut remote = MetadataRenameRemote::new(memory).inner;
        fs::create_dir(d.join("local/B")).unwrap();
        fs::write(d.join("local/source"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/source"), d.join("local/B/target")).unwrap();
        runner.rename_pairs.push(("source".into(), "B/target".into()));
        remote.inner.files.insert("B/target".into(), b"other".to_vec());
        let report = runner.run(&mut remote).unwrap();
        assert!(report.name_issues.iter().any(|issue| issue.from == "source" && issue.enabled
            && issue.local_restore_allowed && !issue.ordinary_continue_allowed));
        drop(runner);
        let mut runner = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 0);
        assert_eq!(remote.inner.files["source"], b"original");
        assert_eq!(remote.inner.files["B/target"], b"other");
        assert!(runner.recover_name(&mut remote, "source", NameRecoveryAction::ContinueOrdinary).is_err());
        remote.inner.files.remove("B/target");
        runner.recover_name(&mut remote, "source", NameRecoveryAction::Retry).unwrap();
        assert_eq!(runner.pending_renames["source"].kind, Some(RenameKind::NativeMove));
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        assert_eq!(remote.renames, 1);
        assert_eq!(remote.inner.files["B/target"], b"original");
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn native_move_directory_after_restart_moves_once_then_syncs_local_edit() {
        let (d, mut runner, memory) = setup();
        let mut remote = MetadataRenameRemote::new(memory).inner;
        fs::create_dir_all(d.join("local/A/tree")).unwrap();
        fs::create_dir(d.join("local/B")).unwrap();
        fs::write(d.join("local/A/tree/child"), b"old").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/A/tree"), d.join("local/B/renamed")).unwrap();
        fs::write(d.join("local/B/renamed/child"), b"new").unwrap();
        let has_birth = runner.baseline_ids["A/tree"].created.is_some();
        drop(runner);
        let mut runner = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        if !has_birth { runner.rename_pairs.push(("A/tree".into(), "B/renamed".into())); }
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert_eq!((remote.renames, report.uploaded, report.downloaded, report.deleted), (1, 1, 0, 0));
        assert_eq!(remote.inner.files["B/renamed/child"], b"new");
        assert!(runner.pending_renames.is_empty() && runner.blocked_moves.is_empty());
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn rename_touch_keeps_metadata_direction_in_the_same_round() {
        let (d, mut runner, mut memory) = setup();
        enable_names(&d, &mut runner);
        memory.files.insert("Report.txt".into(), b"same bytes".to_vec());
        let mut remote = MetadataRenameRemote::new(memory);
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        restore_mtime(&d.join("local/Report.txt"), 2).unwrap();
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();

        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert_eq!((remote.mtime, remote.updates, remote.inner.renames), (2, 1, 1),
            "the case rename swallowed the pending local touch");
        assert_eq!((report.wire_bytes, report.uploaded, report.downloaded, report.deleted), (0, 0, 0, 0));
        drop(runner);
        let mut reopened = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        assert_eq!(reopened.run(&mut remote).unwrap().failed, 0);
        assert_eq!((remote.updates, remote.inner.renames), (1, 1), "restart repeated the rename or touch");
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn remote_touch_must_not_change_the_time_of_a_concurrent_local_edit() {
        let (d, mut runner, mut memory) = setup();
        memory.files.insert("same.txt".into(), b"unchanged content".to_vec());
        let mut remote = MetadataRenameRemote::new(memory);
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        let path = d.join("local/same.txt");
        remote.edit_on_stat = Some(path.clone());
        remote.mtime = 2;
        assert_eq!(runner.run(&mut remote).unwrap().failed, 1);
        assert_ne!(fs::metadata(&path).unwrap().mtime(), 2);
        assert_eq!(fs::read(&path).unwrap(), b"new local content");
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn second_touch_after_lost_reply_survives_restart_and_respects_remote_edits() {
        for (second, other, replaced, expected, writes) in [
            (3, None, false, 3, 2), (1, None, false, 1, 2), (2, None, false, 2, 1),
            (3, Some(4), false, 4, 1), (3, None, true, 2, 1),
        ] {
            let (d, mut runner, mut memory) = setup();
            memory.files.insert("same.txt".into(), b"unchanged content".to_vec());
            let mut remote = MetadataRenameRemote::new(memory);
            assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
            let path = d.join("local/same.txt");
            restore_mtime(&path, 2).unwrap();
            remote.drop_reply = true;
            assert_eq!(runner.run(&mut remote).unwrap().failed, 1);
            assert_eq!(remote.mtime, 2);
            drop(runner);
            restore_mtime(&path, second).unwrap();
            if let Some(time) = other { remote.mtime = time; }
            if replaced { remote.generation += 1; }
            let mut runner = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
                Mode::TwoWay, Filter::default()).unwrap();
            for _ in 0..2 {
                assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
            }
            assert_eq!((remote.mtime, remote.updates), (expected, writes));
            assert_eq!(fs::metadata(&path).unwrap().mtime(), expected as i64);
            assert_eq!(fs::read(&path).unwrap(), b"unchanged content");
            fs::remove_dir_all(d).unwrap();
        }
    }
    #[test]
    fn second_touch_during_successful_upload_is_not_accepted_as_synced() {
        let (d, mut runner, mut memory) = setup();
        memory.files.insert("same.txt".into(), b"unchanged content".to_vec());
        let mut remote = MetadataRenameRemote::new(memory);
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        let path = d.join("local/same.txt");
        restore_mtime(&path, 2).unwrap();
        remote.touch_during_write = Some(path.clone());
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.mtime, 2);
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        assert_eq!((remote.mtime, remote.updates), (3, 2));
        assert_eq!(fs::metadata(&path).unwrap().mtime(), 3);
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn metadata_upload_log_keeps_the_upload_direction() {
        let (d, mut runner, mut memory) = setup();
        memory.files.insert("same.txt".into(), b"unchanged content".to_vec());
        let mut remote = MetadataRenameRemote::new(memory);
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        restore_mtime(&d.join("local/same.txt"), 2).unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert_eq!(remote.updates, 1);
        assert_eq!(report.events, vec![("same.txt".into(), "up".into())], "a metadata upload was logged as a metadata download");
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn rename_touch_recovers_directory_metadata_without_replaying_the_move() {
        let (d, mut runner, mut memory) = setup();
        enable_names(&d, &mut runner);
        memory.files.insert("Music/song.txt".into(), b"same bytes".to_vec());
        let mut remote = MetadataRenameRemote::new(memory);
        remote.inner.dirs.insert("Music".into());
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        restore_mtime(&d.join("local/Music/song.txt"), 2).unwrap();
        fs::rename(d.join("local/Music"), d.join("local/music")).unwrap();
        let request = prepare_rename_for_test(&mut runner, &mut remote, "Music").unwrap();
        assert!(matches!(remote.attempt_rename(&request, runner.name_snapshot).unwrap(), RenameOutcome::Verified(_)));
        drop(runner);

        let mut reopened = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        let report = reopened.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert_eq!((remote.mtime, remote.updates, remote.inner.renames), (2, 1, 1),
            "submitted directory recovery lost the child's pending touch");
        assert_eq!(fs::read(d.join("local/music/song.txt")).unwrap(), b"same bytes");
        drop(reopened);
        let mut reopened = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        assert_eq!(reopened.run(&mut remote).unwrap().failed, 0);
        assert_eq!((remote.updates, remote.inner.renames), (1, 1));
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn rename_touch_keeps_remote_metadata_direction_after_a_local_rename() {
        let (d, mut runner, mut memory) = setup();
        enable_names(&d, &mut runner);
        memory.files.insert("Report.txt".into(), b"same bytes".to_vec());
        let mut remote = MetadataRenameRemote::new(memory);
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        restore_mtime(&d.join("local/Report.txt"), 2).unwrap();
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        remote.mtime = 3;

        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        let local_time = fs::metadata(d.join("local/report.txt")).unwrap().modified().unwrap()
            .duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
        assert_eq!((local_time, remote.mtime, remote.updates, remote.inner.renames), (3, 3, 0, 1));
        assert_eq!((report.wire_bytes, report.uploaded, report.downloaded, report.deleted), (0, 0, 0, 0));
        drop(runner);
        let mut reopened = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        assert_eq!(reopened.run(&mut remote).unwrap().failed, 0);
        assert_eq!((remote.mtime, remote.updates, remote.inner.renames), (3, 0, 1));
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn rename_touch_failed_metadata_migration_restores_the_original_basis() {
        let (d, mut runner, mut memory) = setup();
        enable_names(&d, &mut runner);
        memory.files.insert("Report.txt".into(), b"same bytes".to_vec());
        let mut remote = MetadataRenameRemote::new(memory);
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        let metadata_before = runner.metadata.clone();
        restore_mtime(&d.join("local/Report.txt"), 2).unwrap();
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        let request = prepare_rename_for_test(&mut runner, &mut remote, "Report.txt").unwrap();
        let RenameOutcome::Verified(verified) = remote.attempt_rename(&request, runner.name_snapshot).unwrap() else {
            panic!("fixture rename did not verify");
        };
        let operation = runner.pending_renames["Report.txt"].clone();
        let receipt = CompletedRename {
            operation_id: Some(verified.operation), from: request.remote_from, to: request.to,
            receipt: Some(verified.receipt),
        };
        fs::rename(d.join("state/ledger.json"), d.join("state/ledger-kept.json")).unwrap();
        fs::create_dir(d.join("state/ledger.json")).unwrap();
        assert!(runner.complete_rename(&operation, receipt).is_err());
        assert_eq!(runner.metadata, metadata_before, "failed rename save advanced the time basis");
        assert_eq!(remote.inner.acks, 0);
        fs::remove_dir(d.join("state/ledger.json")).unwrap();
        fs::rename(d.join("state/ledger-kept.json"), d.join("state/ledger.json")).unwrap();
        drop(runner);

        let mut reopened = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        let report = reopened.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert_eq!((remote.mtime, remote.updates, remote.inner.renames), (2, 1, 1));
        assert_eq!(remote.inner.acks, 1);
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn large_deletion_candidate_work_is_bounded() {
        let snapshot = (0..100_000).map(|i| (
            format!("src/file-{i}"),
            Stamp { directory: false, size: 0, fingerprint: String::new() },
        )).collect::<BTreeMap<_, _>>();
        CANDIDATE_KEYS.with(|keys| keys.set(0));
        let candidates = RenameCandidates::from_snapshot(&snapshot);
        for i in 0..10_000 {
            assert_eq!(candidates.unique_for(&format!("src/File-{i}")), Some(format!("src/file-{i}").as_str()));
        }
        let comparisons = CANDIDATE_KEYS.with(std::cell::Cell::get);
        assert_eq!(comparisons, 110_000);
        println!("{comparisons} compatibility key operations for 100000 current and 10000 missing baseline paths");
    }

    #[test]
    fn legacy_name_state_unknown_prepared_record_preserves_both_paths() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/Report.txt"), b"baseline").unwrap();
        runner.run(&mut remote).unwrap();
        let source_id = runner.local_id("Report.txt").unwrap().unwrap();
        let basis = runner.basis_path("Report.txt");
        let expected = remote.stat("Report.txt").unwrap().unwrap();
        let stamp = remote_stamp(&expected);
        drop(runner);
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        fs::write(d.join("local/report.txt"), b"unsent edit").unwrap();
        let path = d.join("state/ledger.json");
        let mut old: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        old.as_object_mut().unwrap().remove("basis_refs");
        old.as_object_mut().unwrap().remove("ordinary_rename_exceptions");
        if basis.is_file() {
            let legacy = d.join("state/basis").join(digest(b"Report.txt"));
            if basis != legacy { fs::rename(&basis, &legacy).unwrap(); }
        }
        old["pending_renames"]["Report.txt"] = serde_json::json!({
            "id":"old-request-without-backend-binding", "from":"Report.txt", "to":"report.txt",
            "local_id": source_id, "expected": expected, "tree":{"":stamp}, "attempted":false, "receipt":null,
        });
        fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();
        let mut runner = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        fs::write(d.join("local/unrelated.txt"), b"other").unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.files["Report.txt"], b"baseline");
        assert_eq!(remote.files["unrelated.txt"], b"other");
        assert!(!remote.files.contains_key("report.txt"));
        assert_eq!(fs::read(d.join("local/report.txt")).unwrap(), b"unsent edit");
        assert_eq!(fs::read(runner.basis_path("Report.txt")).unwrap(), b"baseline");
        assert!(runner.pending_renames["Report.txt"].phase.is_none());
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn ordinary_name_recovery_rechecks_target_after_restart() {
        let (d, mut runner, mut remote) = setup();
        let from = "Report.txt";
        let to = "report.txt";
        fs::write(d.join("local").join(from), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        let local_id = runner.local_id(from).unwrap().unwrap();
        let expected = remote.stat(from).unwrap().unwrap();
        fs::rename(d.join("local").join(from), d.join("local").join(to)).unwrap();
        fs::write(d.join("local").join(to), b"local edit").unwrap();
        let mut intent = PendingRename {
            id: "cancelled".into(),
            from: from.into(),
            to: to.into(),
            local_id,
            tree: BTreeMap::from([(String::new(), remote_stamp(&expected))]),
            expected,
            attempted: false,
            phase: Some(RenamePhase::CancelledNoSend),
            kind: Some(RenameKind::CaseOptimization),
            cancelled: Some(NoSendReason::ExperimentalDisabled),
            receipt: None,
            ordinary_targets: BTreeMap::new(),
            local_parents: BTreeMap::new(),
            remote_parents: BTreeMap::new(),
        };
        intent.local_id = runner.local_id(to).unwrap().unwrap();
        runner.retain_rename(&intent).unwrap();
        runner.recover_name(&mut remote, from, NameRecoveryAction::ContinueOrdinary).unwrap();
        drop(runner);
        let mut runner = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        remote.files.insert(to.into(), b"independent NAS file".to_vec());
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(remote.files.get(from).map(Vec::as_slice), Some(&b"original"[..]));
        assert_eq!(remote.files[to], b"independent NAS file");
        assert_eq!(fs::read(d.join("local").join(to)).unwrap(), b"local edit");
        assert!(report.name_issues.iter().any(|issue| issue.from == from));

        remote.files.remove(to);
        runner.recover_name(&mut remote, from, NameRecoveryAction::ContinueOrdinary).unwrap();
        runner.run(&mut remote).unwrap();
        assert!(!remote.files.contains_key(from));
        assert_eq!(remote.files[to], b"local edit");
        assert!(!runner.pending_renames.contains_key(from));
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn basis_reference_ledger_sync_failure_keeps_recovery_proof() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory, dirs: Default::default(), renames: 0, lose_ack: false,
            leave_source: false, receipts: Default::default(), denied_verification: false,
            acks: 0, fail_ack: false, raw_mode: false, remembered: Default::default(),
            payload_scan_bytes: 0, break_save: None, restore_on_scan: None,
        };
        fs::write(d.join("local/Report.txt"), b"original basis").unwrap();
        runner.run(&mut remote).unwrap();
        let original_basis = runner.basis_path("Report.txt");
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        let request = prepare_rename_for_test(&mut runner, &mut remote, "Report.txt").unwrap();
        let RenameOutcome::Verified(verified) = remote.attempt_rename(&request, runner.name_snapshot).unwrap() else {
            panic!("fixture rename did not verify");
        };
        let operation = runner.pending_renames["Report.txt"].clone();
        let receipt = CompletedRename {
            operation_id: Some(verified.operation), from: request.remote_from, to: request.to,
            receipt: Some(verified.receipt),
        };
        LEDGER_SYNC_FAULT.with(|flag| flag.set(true));
        assert!(runner.complete_rename(&operation, receipt).unwrap_err().contains("待核实"));
        assert_eq!(remote.acks, 0);
        assert_eq!(fs::read(&original_basis).unwrap(), b"original basis");
        assert!(runner.run(&mut remote).is_err());
        assert_eq!(remote.acks, 0);
        drop(runner);
        let mut reopened = new_runner(&d.join("local"), &d.join("state"), "nas/root".into(),
            Mode::TwoWay, Filter::default()).unwrap();
        reopened.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 1);
        assert_eq!(remote.acks, 1);
        assert_eq!(reopened.basis_path("report.txt"), original_basis);
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn directory_rename_moves_basis_references_without_payload_copy() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory, dirs: Default::default(), renames: 0, lose_ack: false,
            leave_source: false, receipts: Default::default(), denied_verification: false,
            acks: 0, fail_ack: false, raw_mode: false, remembered: Default::default(),
            payload_scan_bytes: 0, break_save: None, restore_on_scan: None,
        };
        fs::create_dir(d.join("local/Music")).unwrap();
        fs::write(d.join("local/Music/large.bin"), vec![42; 128 * 1024]).unwrap();
        runner.run(&mut remote).unwrap();
        let before = runner.basis_path("Music/large.bin");
        let inode = fs::metadata(&before).unwrap().ino();
        fs::rename(d.join("local/Music"), d.join("local/music")).unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(runner.basis_path("music/large.bin"), before);
        assert_eq!(fs::metadata(&before).unwrap().ino(), inode);
        assert_eq!(fs::read(&before).unwrap(), vec![42; 128 * 1024]);
        // The original spelling can later be created with an independent base.
        let again = runner.basis_path("Music/large.bin");
        assert_ne!(again, before);
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn case_only_directory_rename_after_restart_uses_remote_rename_and_preserves_basis() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory,
            dirs: Default::default(),
            renames: 0,
            lose_ack: false,
            leave_source: false,
            receipts: Default::default(),
            denied_verification: false,
            acks: 0,
            fail_ack: false,
            raw_mode: false,
            remembered: Default::default(),
            payload_scan_bytes: 0,
            break_save: None,
            restore_on_scan: None,
        };
        fs::create_dir(d.join("local/Music")).unwrap();
        fs::write(d.join("local/Music/song.txt"), b"song").unwrap();
        runner.run(&mut remote).unwrap();
        let inode = fs::metadata(d.join("local/Music/song.txt")).unwrap().ino();
        fs::rename(d.join("local/Music"), d.join("local/music")).unwrap();
        drop(runner);
        let mut runner = new_runner(
            &d.join("local"),
            &d.join("state"),
            "nas/root".into(),
            Mode::TwoWay,
            Filter::default(),
        )
        .unwrap();
        remote.inner.deny_read = true;
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 1);
        assert!(remote.dirs.contains("music"));
        assert!(!remote.dirs.contains("Music"));
        assert_eq!(remote.inner.files["music/song.txt"], b"song");
        assert_eq!(
            fs::metadata(d.join("local/music/song.txt")).unwrap().ino(),
            inode
        );
        assert_eq!(
            fs::read(runner.basis_path("music/song.txt")).unwrap(),
            b"song"
        );
        assert!(!runner.baseline.contains_key("Music/song.txt"));
        assert!(runner.baseline.contains_key("music/song.txt"));
        assert_eq!(
            (report.uploaded, report.downloaded, report.deleted),
            (0, 0, 0)
        );
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn lost_rename_response_is_verified_without_repeating_operation() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory,
            dirs: Default::default(),
            renames: 0,
            lose_ack: true,
            leave_source: false,
            receipts: Default::default(),
            denied_verification: false,
            acks: 0,
            fail_ack: false,
            raw_mode: false,
            remembered: Default::default(),
            payload_scan_bytes: 0,
            break_save: None,
            restore_on_scan: None,
        };
        fs::write(d.join("local/Report.txt"), b"report").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        runner.run(&mut remote).unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 1);
        assert_eq!(remote.inner.files["report.txt"], b"report");
        assert!(!remote.inner.files.contains_key("Report.txt"));
        assert!(!runner.baseline.contains_key("Report.txt"));
        assert!(runner.baseline.contains_key("report.txt"));
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn failed_rename_receipt_ack_is_retried_after_restart_without_rename_replay() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory,
            dirs: Default::default(),
            renames: 0,
            lose_ack: false,
            leave_source: false,
            receipts: Default::default(),
            denied_verification: false,
            acks: 0,
            fail_ack: true,
            raw_mode: false,
            remembered: Default::default(),
            payload_scan_bytes: 0,
            break_save: None,
            restore_on_scan: None,
        };
        fs::write(d.join("local/Report.txt"), b"report").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        runner.run(&mut remote).unwrap();
        assert!(runner.baseline.contains_key("report.txt"));
        assert_eq!(remote.acks, 1);
        drop(runner);
        let mut runner = new_runner(
            &d.join("local"),
            &d.join("state"),
            "nas/root".into(),
            Mode::TwoWay,
            Filter::default(),
        )
        .unwrap();
        remote.fail_ack = false;
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.acks, 2);
        assert_eq!(remote.renames, 1);
        assert!(remote.receipts.is_empty());
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.acks, 2);
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn receipt_dequeue_save_failure_blocks_a_new_rename_epoch_until_retry() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory,
            dirs: Default::default(),
            renames: 0,
            lose_ack: false,
            leave_source: false,
            receipts: Default::default(),
            denied_verification: false,
            acks: 0,
            fail_ack: true,
            raw_mode: false,
            remembered: Default::default(),
            payload_scan_bytes: 0,
            break_save: None,
            restore_on_scan: None,
        };
        fs::write(d.join("local/Report.txt"), b"report").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/report.txt"), d.join("local/Report.txt")).unwrap();
        remote.fail_ack = false;
        remote.break_save = Some(d.join("state"));
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 1);
        assert!(!runner.completed_receipts.is_empty());
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 2);
        assert!(runner.completed_receipts.is_empty());
        assert!(runner.baseline.contains_key("Report.txt"));
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn restart_ack_uses_persisted_epoch_token_and_keeps_newer_backend_receipt() {
        struct EpochRemote {
            inner: RenameMemory,
            epoch: String,
            offline: bool,
            checked: Vec<Option<String>>,
            legacy_acks: usize,
        }
        impl RemoteFs for EpochRemote {
            fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
                self.inner.scan()
            }
            fn read(&mut self, p: &str, b: Option<&[u8]>) -> Result<Transfer, String> {
                self.inner.read(p, b)
            }
            fn write(
                &mut self,
                p: &str,
                b: &[u8],
                e: Option<&RemoteEntry>,
            ) -> Result<TransferStats, String> {
                self.inner.write(p, b, e)
            }
            fn mkdir(&mut self, p: &str) -> Result<(), String> {
                self.inner.mkdir(p)
            }
            fn remove(&mut self, p: &str, e: &RemoteEntry) -> Result<(), String> {
                self.inner.remove(p, e)
            }
            fn supports_rename(&self) -> bool {
                true
            }
            fn rename(&mut self, a: &str, b: &str, e: &RemoteEntry) -> Result<RemoteEntry, String> {
                self.inner.rename(a, b, e)
            }
            fn rename_with_receipt(
                &mut self,
                a: &str,
                b: &str,
                e: &RemoteEntry,
            ) -> Result<(RemoteEntry, Option<String>), String> {
                Ok((self.inner.rename(a, b, e)?, Some(self.epoch.clone())))
            }
            fn attempt_rename(&mut self, request: &RenameIntent, policy: crate::name_experiment::NamePolicySnapshot) -> Result<RenameOutcome, String> {
                let mut result = self.inner.attempt_rename(request, policy)?;
                if let RenameOutcome::Verified(verified) = &mut result { verified.receipt = RenameReceipt(self.epoch.clone()); }
                Ok(result)
            }
            fn recover_rename(&mut self, request: &RenameIntent) -> Result<RenameOutcome, String> {
                let mut result = self.inner.recover_rename(request)?;
                if let RenameOutcome::Verified(verified) = &mut result { verified.receipt = RenameReceipt(self.epoch.clone()); }
                Ok(result)
            }
            fn finish_receipt(&mut self, completed: &CompletedRename) -> Result<(), String> {
                self.finish_rename_receipt(&completed.from, &completed.to, completed.receipt.as_ref().map(|receipt| receipt.0.as_str()))
            }
            fn finish_rename(&mut self, _: &str, _: &str) -> Result<(), String> {
                self.legacy_acks += 1;
                Err("unchecked receipt ACK refused".into())
            }
            fn finish_rename_receipt(
                &mut self,
                a: &str,
                b: &str,
                receipt: Option<&str>,
            ) -> Result<(), String> {
                self.checked.push(receipt.map(str::to_owned));
                if self.offline {
                    return Err("ACK offline".into());
                }
                if receipt == Some(self.epoch.as_str()) {
                    self.inner.finish_rename(a, b)?;
                }
                Ok(())
            }
        }
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = EpochRemote {
            inner: RenameMemory {
                inner: memory,
                dirs: Default::default(),
                renames: 0,
                lose_ack: false,
                leave_source: false,
                receipts: Default::default(),
                denied_verification: false,
                acks: 0,
                fail_ack: false,
                raw_mode: false,
                remembered: Default::default(),
                payload_scan_bytes: 0,
                break_save: None,
                restore_on_scan: None,
            },
            epoch: "epoch-1".into(),
            offline: true,
            checked: vec![],
            legacy_acks: 0,
        };
        fs::write(d.join("local/Report.txt"), b"report").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        runner.run(&mut remote).unwrap();
        drop(runner);
        // Another owner has since verified a later rename with the same raw
        // names. The old caller's delayed ACK must preserve this new proof.
        remote.epoch = "epoch-2".into();
        remote.offline = false;
        let mut runner = new_runner(
            &d.join("local"),
            &d.join("state"),
            "nas/root".into(),
            Mode::TwoWay,
            Filter::default(),
        )
        .unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(
            remote.checked,
            vec![Some("epoch-1".into()), Some("epoch-1".into())]
        );
        assert_eq!(remote.legacy_acks, 0);
        assert!(remote.inner.receipts.contains_key("Report.txt"));
        assert_eq!(remote.inner.renames, 1);
        assert!(runner.completed_receipts.is_empty());
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn pending_directory_rename_restart_uses_signatures_without_payload_reconstruction() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory,
            dirs: Default::default(),
            renames: 0,
            lose_ack: false,
            leave_source: false,
            receipts: Default::default(),
            denied_verification: false,
            acks: 0,
            fail_ack: false,
            raw_mode: false,
            remembered: Default::default(),
            payload_scan_bytes: 0,
            break_save: None,
            restore_on_scan: None,
        };
        fs::create_dir(d.join("local/Music")).unwrap();
        let bytes = vec![17; 2 * 1024 * 1024];
        fs::write(d.join("local/Music/large.bin"), &bytes).unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/Music"), d.join("local/music")).unwrap();
        let local = runner.local_scan().unwrap().0;
        let tree = remote.scan().unwrap();
        runner.prepare_renames(&local, &tree, Some(&RenameCandidates::from_snapshot(&local))).unwrap();
        let intent = runner.pending_renames.get_mut("Music").unwrap();
        intent.phase = Some(RenamePhase::Submitting);
        let request = intent.request();
        runner.save().unwrap();
        assert!(matches!(remote.attempt_rename(&request, runner.name_snapshot).unwrap(), RenameOutcome::Verified(_)));
        drop(runner);
        remote.raw_mode = true;
        remote.remembered.clear();
        remote.inner.deny_read = true;
        let mut runner = new_runner(
            &d.join("local"),
            &d.join("state"),
            "nas/root".into(),
            Mode::TwoWay,
            Filter::default(),
        )
        .unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(
            remote.payload_scan_bytes, 0,
            "ordinary canonical scan reconstructed renamed child payload"
        );
        assert_eq!(remote.renames, 1);
        assert!(runner.pending_renames.is_empty());
        assert!(runner.baseline.contains_key("music/large.bin"));
        assert_eq!(
            (report.uploaded, report.downloaded, report.deleted),
            (0, 0, 0)
        );
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn clean_initial_accept_without_basis_rename_uses_verified_local_bytes_only() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory,
            dirs: BTreeSet::from(["Music".into()]),
            renames: 0,
            lose_ack: false,
            leave_source: false,
            receipts: Default::default(),
            denied_verification: false,
            acks: 0,
            fail_ack: false,
            raw_mode: false,
            remembered: Default::default(),
            payload_scan_bytes: 0,
            break_save: None,
            restore_on_scan: None,
        };
        fs::create_dir(d.join("local/Music")).unwrap();
        let bytes = vec![25; 2 * 1024 * 1024];
        fs::write(d.join("local/Music/large.bin"), &bytes).unwrap();
        remote
            .inner
            .files
            .insert("Music/large.bin".into(), bytes.clone());
        let initial = runner.run(&mut remote).unwrap();
        assert_eq!((initial.uploaded, initial.downloaded), (0, 0));
        assert!(!runner.basis_path("Music/large.bin").exists());
        fs::rename(d.join("local/Music"), d.join("local/music")).unwrap();
        remote.raw_mode = true;
        remote.inner.deny_read = true;
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(remote.payload_scan_bytes, 0);
        assert_eq!(remote.renames, 1);
        assert_eq!(
            (report.uploaded, report.downloaded, report.deleted),
            (0, 0, 0)
        );
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert_eq!(
            fs::read(runner.basis_path("music/large.bin")).unwrap(),
            bytes
        );
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn mismatched_1024_signature_prefix_keeps_pending_rename_and_old_baseline() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory,
            dirs: Default::default(),
            renames: 0,
            lose_ack: false,
            leave_source: false,
            receipts: Default::default(),
            denied_verification: false,
            acks: 0,
            fail_ack: false,
            raw_mode: false,
            remembered: Default::default(),
            payload_scan_bytes: 0,
            break_save: None,
            restore_on_scan: None,
        };
        fs::write(d.join("local/Report.txt"), b"report").unwrap();
        runner.run(&mut remote).unwrap();
        let old = runner.baseline["Report.txt"].clone();
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        let local = runner.local_scan().unwrap().0;
        let tree = remote.scan().unwrap();
        runner.prepare_renames(&local, &tree, Some(&RenameCandidates::from_snapshot(&local))).unwrap();
        remote
            .inner
            .files
            .insert("Report.txt".into(), b"remote".to_vec());
        remote.raw_mode = true;
        // Model the server returning a valid 1024 signature for newly edited
        // bytes; merely sharing the prefix cannot authorize old canonical data.
        remote.remembered.insert(
            "Report.txt".into(),
            format!(
                "rsync-1024-{}",
                digest(&super::super::delta::signature(b"remote", 1024))
            ),
        );
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 0);
        assert_eq!(runner.baseline["Report.txt"], old);
        assert_eq!(runner.pending_renames.len(), 1);
        assert_eq!(remote.inner.files["Report.txt"], b"remote");
        assert!(!remote.inner.files.contains_key("report.txt"));
        assert_eq!(fs::read(d.join("local/report.txt")).unwrap(), b"report");
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn buffered_rename_pair_does_not_override_known_identity_mismatch() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory,
            dirs: Default::default(),
            renames: 0,
            lose_ack: false,
            leave_source: false,
            receipts: Default::default(),
            denied_verification: false,
            acks: 0,
            fail_ack: false,
            raw_mode: false,
            remembered: Default::default(),
            payload_scan_bytes: 0,
            break_save: None,
            restore_on_scan: None,
        };
        fs::write(d.join("local/Report.txt"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        fs::write(d.join("local/replacement.txt"), b"replacement").unwrap();
        fs::rename(d.join("local/replacement.txt"), d.join("local/report.txt")).unwrap();
        runner.invalidate(&crate::watch::Changes {
            full: true,
            paths: Default::default(),
            renames: vec![("Report.txt".into(), "report.txt".into())],
        });
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 0);
        assert_eq!(
            remote.inner.files,
            BTreeMap::from([("Report.txt".into(), b"original".to_vec())])
        );
        assert_eq!(
            fs::read(d.join("local/report.txt")).unwrap(),
            b"replacement"
        );
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn backslash_observed_name_is_blocked_while_other_files_keep_syncing() {
        let (d, mut runner, mut remote) = setup();
        fs::write(d.join("local/bad\\name.txt"), b"invalid").unwrap();
        fs::write(d.join("local/ordinary.txt"), b"one").unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert!(report.errors.iter().any(|e| e.contains("bad\\name.txt")));
        assert_eq!(
            remote.files,
            BTreeMap::from([("ordinary.txt".into(), b"one".to_vec())])
        );
        fs::write(d.join("local/ordinary.txt"), b"two").unwrap();
        runner.invalidate(&crate::watch::Changes {
            full: false,
            paths: std::collections::BTreeSet::from([
                "bad\\name.txt".into(),
                "ordinary.txt".into(),
            ]),
            renames: vec![],
        });
        runner.run(&mut remote).unwrap();
        assert_eq!(
            remote.files,
            BTreeMap::from([("ordinary.txt".into(), b"two".to_vec())])
        );
        assert_eq!(fs::read(d.join("local/bad\\name.txt")).unwrap(), b"invalid");
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn matching_visible_tree_does_not_override_backend_rename_rejection() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory,
            dirs: Default::default(),
            renames: 0,
            lose_ack: false,
            leave_source: false,
            receipts: Default::default(),
            denied_verification: true,
            acks: 0,
            fail_ack: false,
            raw_mode: false,
            remembered: Default::default(),
            payload_scan_bytes: 0,
            break_save: None,
            restore_on_scan: None,
        };
        fs::write(d.join("local/Report.txt"), b"report").unwrap();
        runner.run(&mut remote).unwrap();
        let old = runner.baseline["Report.txt"].clone();
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        runner.run(&mut remote).unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.inner.files["report.txt"], b"report");
        assert_eq!(runner.baseline.get("Report.txt"), Some(&old));
        assert!(!runner.baseline.contains_key("report.txt"));
        assert_eq!(remote.acks, 0);
        remote.denied_verification = false;
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 1);
        assert_eq!(remote.acks, 1);
        assert!(!runner.baseline.contains_key("Report.txt"));
        assert!(runner.baseline.contains_key("report.txt"));
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn unconfirmed_rename_keeps_source_and_baseline_across_restart() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory,
            dirs: Default::default(),
            renames: 0,
            lose_ack: true,
            leave_source: true,
            receipts: Default::default(),
            denied_verification: false,
            acks: 0,
            fail_ack: false,
            raw_mode: false,
            remembered: Default::default(),
            payload_scan_bytes: 0,
            break_save: None,
            restore_on_scan: None,
        };
        fs::write(d.join("local/Report.txt"), b"report").unwrap();
        runner.run(&mut remote).unwrap();
        let old = runner.baseline["Report.txt"].clone();
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        runner.run(&mut remote).unwrap();
        drop(runner);
        let mut runner = new_runner(
            &d.join("local"),
            &d.join("state"),
            "nas/root".into(),
            Mode::TwoWay,
            Filter::default(),
        )
        .unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 1);
        assert_eq!(
            remote.inner.files,
            BTreeMap::from([("Report.txt".into(), b"report".to_vec())])
        );
        assert_eq!(runner.baseline["Report.txt"], old);
        assert!(!runner.baseline.contains_key("report.txt"));
        assert!(!d.join("local/Report.txt").exists());
        assert_eq!(fs::read(d.join("local/report.txt")).unwrap(), b"report");
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn identical_content_with_different_inode_is_a_collision_not_a_rename() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory,
            dirs: Default::default(),
            renames: 0,
            lose_ack: false,
            leave_source: false,
            receipts: Default::default(),
            denied_verification: false,
            acks: 0,
            fail_ack: false,
            raw_mode: false,
            remembered: Default::default(),
            payload_scan_bytes: 0,
            break_save: None,
            restore_on_scan: None,
        };
        fs::write(d.join("local/Report.txt"), b"report").unwrap();
        runner.run(&mut remote).unwrap();
        fs::write(d.join("local/report.txt"), b"report").unwrap();
        fs::remove_file(d.join("local/Report.txt")).unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 0);
        assert_eq!(
            remote.inner.files,
            BTreeMap::from([("Report.txt".into(), b"report".to_vec())])
        );
        assert!(!d.join("local/Report.txt").exists());
        assert!(runner.baseline.contains_key("Report.txt"));
        assert!(!runner.baseline.contains_key("report.txt"));
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn reused_inode_with_different_birthtime_does_not_authorize_rename() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory,
            dirs: Default::default(),
            renames: 0,
            lose_ack: false,
            leave_source: false,
            receipts: Default::default(),
            denied_verification: false,
            acks: 0,
            fail_ack: false,
            raw_mode: false,
            remembered: Default::default(),
            payload_scan_bytes: 0,
            break_save: None,
            restore_on_scan: None,
        };
        fs::write(d.join("local/Report.txt"), b"report").unwrap();
        runner.run(&mut remote).unwrap();
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        // A persisted source identity from a different inode lifetime has the
        // same device/inode, but a different birth timestamp.
        let id = runner.baseline_ids.get_mut("Report.txt").unwrap();
        id.created = Some((0, 0));
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 0);
        assert_eq!(
            remote.inner.files,
            BTreeMap::from([("Report.txt".into(), b"report".to_vec())])
        );
        assert!(runner.baseline.contains_key("Report.txt"));
        assert!(!runner.baseline.contains_key("report.txt"));
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn explicit_rename_pair_can_upgrade_a_baseline_without_birthtime() {
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        let mut remote = RenameMemory {
            inner: memory,
            dirs: Default::default(),
            renames: 0,
            lose_ack: false,
            leave_source: false,
            receipts: Default::default(),
            denied_verification: false,
            acks: 0,
            fail_ack: false,
            raw_mode: false,
            remembered: Default::default(),
            payload_scan_bytes: 0,
            break_save: None,
            restore_on_scan: None,
        };
        fs::write(d.join("local/Report.txt"), b"report").unwrap();
        runner.run(&mut remote).unwrap();
        runner.baseline_ids.get_mut("Report.txt").unwrap().created = None;
        fs::rename(d.join("local/Report.txt"), d.join("local/report.txt")).unwrap();
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 0);
        runner.invalidate(&crate::watch::Changes {
            full: true,
            paths: Default::default(),
            renames: vec![("Report.txt".into(), "report.txt".into())],
        });
        runner.run(&mut remote).unwrap();
        assert_eq!(remote.renames, 1);
        assert_eq!(remote.inner.files["report.txt"], b"report");
        assert!(runner.baseline.contains_key("report.txt"));
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn collision_created_after_scan_blocks_publication() {
        struct ScanRace {
            inner: Memory,
            root: PathBuf,
            inject: bool,
        }
        impl RemoteFs for ScanRace {
            fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
                if std::mem::take(&mut self.inject) {
                    fs::write(self.root.join("a.txt"), b"race").unwrap();
                }
                self.inner.scan()
            }
            fn read(&mut self, p: &str, b: Option<&[u8]>) -> Result<Transfer, String> {
                self.inner.read(p, b)
            }
            fn write(
                &mut self,
                p: &str,
                b: &[u8],
                e: Option<&RemoteEntry>,
            ) -> Result<TransferStats, String> {
                self.inner.write(p, b, e)
            }
            fn mkdir(&mut self, p: &str) -> Result<(), String> {
                self.inner.mkdir(p)
            }
            fn remove(&mut self, p: &str, e: &RemoteEntry) -> Result<(), String> {
                self.inner.remove(p, e)
            }
        }
        let (d, mut runner, memory) = setup();
        enable_names(&d, &mut runner);
        fs::write(d.join("local/A.txt"), b"original").unwrap();
        let mut remote = ScanRace {
            inner: memory,
            root: d.join("local"),
            inject: true,
        };
        runner.run(&mut remote).unwrap();
        assert!(remote.inner.files.is_empty());
        assert!(runner.baseline.is_empty());
        assert_eq!(fs::read(d.join("local/A.txt")).unwrap(), b"original");
        assert_eq!(fs::read(d.join("local/a.txt")).unwrap(), b"race");
        fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn supported_directory_deletion_removes_remote_empty_parent() {
        struct DirectoryRemote(bool);
        impl RemoteFs for DirectoryRemote {
            fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
                Ok(if self.0 {
                    BTreeMap::from([(
                        "1".into(),
                        RemoteEntry { content_hash: None,
                            server_revision: None,
                            path: "1".into(),
                            is_dir: true,
                            directory_birth_time: None,
                            size: 0,
                            mtime: 1,
                            fingerprint: String::new(),
                            version: 0,
                            content_version: 0,
                            generation: 0,
                        },
                    )])
                } else {
                    BTreeMap::new()
                })
            }
            fn read(&mut self, _: &str, _: Option<&[u8]>) -> Result<Transfer, String> {
                unreachable!()
            }
            fn write(
                &mut self,
                _: &str,
                _: &[u8],
                _: Option<&RemoteEntry>,
            ) -> Result<TransferStats, String> {
                unreachable!()
            }
            fn mkdir(&mut self, _: &str) -> Result<(), String> {
                unreachable!()
            }
            fn remove(&mut self, path: &str, expected: &RemoteEntry) -> Result<(), String> {
                assert_eq!(path, "1");
                assert!(expected.is_dir);
                self.0 = false;
                Ok(())
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let mut runner = new_runner(
            &dir.path().join("local"),
            &dir.path().join("state"),
            "directory-test".into(),
            Mode::TwoWay,
            Filter::default(),
        )
        .unwrap();
        let mut remote = DirectoryRemote(true);
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        fs::remove_dir(dir.path().join("local/1")).unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert!(
            !remote.0,
            "deleted local directory must disappear on the server"
        );
        assert_eq!(report.deleted, 1);
        assert_eq!(report.retained_dirs, 0);
    }
    #[test]
    fn preserve_remote_originals_recovers_sibling_and_keeps_rename_source() {
        for mode in [Mode::TwoWay, Mode::UploadOnly] {
            let (dir, mut runner, mut remote) = setup();
            runner.mode = mode;
            runner.set_preserve_remote_originals(true);
            let original = dir.join("local/entry");
            fs::write(&original, b"original").unwrap();
            assert_eq!(runner.run(&mut remote).unwrap().uploaded, 1);
            fs::write(&original, b"edited").unwrap();
            remote.lose_write_ack = true;
            assert_eq!(runner.run(&mut remote).unwrap().failed, 1);
            assert_eq!(remote.files["entry"], b"original");
            assert_eq!(remote.files.len(), 2);
            drop(runner);
            let mut runner = new_runner(
                &dir.join("local"),
                &dir.join("state"),
                "nas/root".into(),
                mode,
                Filter::default(),
            )
            .unwrap();
            runner.set_preserve_remote_originals(true);
            let recovered = runner.run(&mut remote).unwrap();
            assert_eq!(recovered.failed, 0, "{:?}", recovered.errors);
            assert_eq!((recovered.uploaded, recovered.conflicts), (0, 1));
            assert_eq!(remote.files.len(), 2);
            let sibling = remote
                .files
                .keys()
                .find(|p| p.starts_with("entry - Conflicted Copy "))
                .unwrap();
            assert_eq!(remote.files[sibling], b"edited");
            assert_eq!(
                fs::read(dir.join("local").join(sibling)).unwrap(),
                b"edited"
            );
            let expected = if mode == Mode::TwoWay {
                b"original".as_slice()
            } else {
                b"edited".as_slice()
            };
            assert_eq!(fs::read(&original).unwrap(), expected);
            assert_eq!(runner.run(&mut remote).unwrap().conflicts, 0);
            fs::rename(&original, dir.join("local/moved")).unwrap();
            let renamed = runner.run(&mut remote).unwrap();
            assert_eq!(renamed.failed, 0, "{:?}", renamed.errors);
            assert!(renamed
                .events
                .contains(&("entry".into(), "kept-remote".into())));
            assert_eq!(remote.files["entry"], b"original");
            assert_eq!(remote.files["moved"], expected);
            assert_eq!(runner.run(&mut remote).unwrap().conflicts, 0);
            fs::remove_dir_all(dir).unwrap();
        }
    }
    #[test]
    fn failed_upload_retains_old_baseline_and_restart_retries() {
        let (d, mut r, mut m) = setup();
        std::fs::write(d.join("local/a"), b"one").unwrap();
        m.fail = true;
        assert_eq!(r.run(&mut m).unwrap().failed, 1);
        let failed = r
            .progress
            .lock()
            .unwrap()
            .snapshots(std::time::Instant::now())
            .remove(0);
        assert_eq!((failed.direction, failed.phase), ("upload", "failed"));
        assert!(failed.error.unwrap().contains("offline"));
        let stored: Stored =
            serde_json::from_slice(&fs::read(d.join("state/ledger.json")).unwrap()).unwrap();
        assert!(
            stored.baseline.is_empty(),
            "failed upload must not advance the content baseline"
        );
        m.fail = false;
        drop(r);
        let mut r = new_runner(
            &d.join("local"),
            &d.join("state"),
            "nas/root".into(),
            Mode::TwoWay,
            Filter::default(),
        )
        .unwrap();
        assert_eq!(r.run(&mut m).unwrap().uploaded, 1);
        let done = r
            .progress
            .lock()
            .unwrap()
            .snapshots(std::time::Instant::now())
            .remove(0);
        assert_eq!((done.direction, done.phase), ("upload", "completed"));
        assert_eq!(m.files["a"], b"one");
        std::fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn local_preference_replaces_only_guarded_conflicts_and_protection_still_wins() {
        for (guarded, protect) in [(true, false), (false, false), (true, true)] {
            let (d, mut runner, mut remote) = setup();
            runner.conflict_preference = crate::model::ConflictPreference::Local;
            remote.server_revision = guarded.then_some(crate::sync::remote::ServerRevision { epoch: 1, sync_id: 1 });
            fs::write(d.join("local/a"), b"base").unwrap();
            runner.run(&mut remote).unwrap();
            runner.set_preserve_remote_originals(protect);
            fs::write(d.join("local/a"), b"local edit").unwrap();
            remote.files.insert("a".into(), b"remote edit".to_vec());
            let report = runner.run(&mut remote).unwrap();
            assert_eq!(report.failed, 0, "{:?}", report.errors);
            let expected: &[u8] = if guarded && !protect { b"local edit" } else { b"remote edit" };
            assert_eq!(remote.files["a"], expected);
            assert_eq!(fs::read(d.join("local/a")).unwrap(), expected);
            if guarded && !protect {
                assert!(fs::read_dir(d.join("state/recovery")).unwrap().any(|e| fs::read(e.unwrap().path()).is_ok_and(|b| b == b"remote edit")));
            }
            assert_eq!(runner.run(&mut remote).unwrap().conflicts, 0);
            fs::remove_dir_all(d).unwrap();
        }
    }

    #[test]
    fn both_edits_preserve_two_versions_on_both_sides() {
        let (d, mut r, mut m) = setup();
        std::fs::write(d.join("local/a"), b"base").unwrap();
        r.run(&mut m).unwrap();
        std::fs::write(d.join("local/a"), b"pc-edit").unwrap();
        m.files.insert("a".into(), b"nas-edit".to_vec());
        let out = r.run(&mut m).unwrap();
        assert_eq!(out.conflicts, 1);
        assert_eq!(out.failed, 0);
        assert_eq!(std::fs::read(d.join("local/a")).unwrap(), b"nas-edit");
        let copy = m
            .files
            .keys()
            .find(|p| p.starts_with("a - Conflicted Copy "))
            .unwrap();
        assert_eq!(m.files[copy], b"pc-edit");
        assert_eq!(
            std::fs::read(d.join("local").join(copy)).unwrap(),
            b"pc-edit"
        );
        assert_eq!(r.run(&mut m).unwrap().conflicts, 0);
        std::fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn download_only_conflict_preserves_local_copy_without_nas_writes() {
        let (d, mut r, mut m) = setup();
        r.mode = Mode::DownloadOnly;
        m.files.insert("a".into(), b"base".to_vec());
        assert_eq!(r.run(&mut m).unwrap().failed, 0);
        std::fs::write(d.join("local/a"), b"pc-edit").unwrap();
        m.files.insert("a".into(), b"nas-edit".to_vec());
        m.fail = true;
        let out = r.run(&mut m).unwrap();
        assert_eq!(out.failed, 0, "{:?}", out.errors);
        assert_eq!(out.conflicts, 1);
        assert_eq!(out.uploaded, 0);
        assert_eq!(m.files.len(), 1);
        assert_eq!(m.files["a"], b"nas-edit");
        assert_eq!(std::fs::read(d.join("local/a")).unwrap(), b"nas-edit");
        let copy = std::fs::read_dir(d.join("local"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| {
                p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("a - Conflicted Copy ")
            })
            .unwrap();
        assert_eq!(std::fs::read(copy).unwrap(), b"pc-edit");
        assert_eq!(r.run(&mut m).unwrap().conflicts, 0);
        std::fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn upload_only_conflict_preserves_nas_original_without_downloads() {
        for delete_target in [false, true] {
            let (d, mut r, mut m) = setup();
            r.mode = Mode::UploadOnly;
            std::fs::write(d.join("local/a"), b"base").unwrap();
            assert_eq!(r.run(&mut m).unwrap().failed, 0);
            std::fs::write(d.join("local/a"), b"pc-edit").unwrap();
            if delete_target {
                m.files.remove("a");
            } else {
                m.files.insert("a".into(), b"nas-edit".to_vec());
            }
            m.deny_read = true;
            let out = r.run(&mut m).unwrap();
            assert_eq!(out.failed, 0, "{:?}", out.errors);
            assert_eq!(out.conflicts, 1);
            assert_eq!(out.downloaded, 0);
            assert_eq!(std::fs::read(d.join("local/a")).unwrap(), b"pc-edit");
            if delete_target {
                assert!(!m.files.contains_key("a"));
            } else {
                assert_eq!(m.files["a"], b"nas-edit");
            }
            let copy = m
                .files
                .keys()
                .find(|p| p.starts_with("a - Conflicted Copy "))
                .unwrap();
            assert_eq!(m.files[copy], b"pc-edit");
            assert_eq!(r.run(&mut m).unwrap().conflicts, 0);
            std::fs::remove_dir_all(d).unwrap();
        }
    }
    #[test]
    fn same_size_edits_and_deletion_propagate() {
        let (d, mut r, mut m) = setup();
        std::fs::write(d.join("local/a"), b"one").unwrap();
        r.run(&mut m).unwrap();
        std::fs::write(d.join("local/a"), b"two").unwrap();
        assert_eq!(r.run(&mut m).unwrap().uploaded, 1);
        m.files.insert("a".into(), b"tri".to_vec());
        assert_eq!(r.run(&mut m).unwrap().downloaded, 1);
        std::fs::remove_file(d.join("local/a")).unwrap();
        assert_eq!(r.run(&mut m).unwrap().deleted, 1);
        assert!(m.files.is_empty());
        std::fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn corrupt_ledger_and_symlinks_fail_closed() {
        let (d, _, mut m) = setup();
        std::fs::write(d.join("state/ledger.json"), b"broken").unwrap();
        assert!(new_runner(
            &d.join("local"),
            &d.join("state"),
            "nas/root".into(),
            Mode::TwoWay,
            Filter::default()
        )
        .is_err());
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink("/tmp", d.join("local/link")).unwrap();
            std::fs::remove_file(d.join("state/ledger.json")).unwrap();
            let mut r = new_runner(
                &d.join("local"),
                &d.join("state"),
                "nas/root".into(),
                Mode::TwoWay,
                Filter::default(),
            )
            .unwrap();
            assert!(r.run(&mut m).is_err());
        }
        std::fs::remove_dir_all(d).unwrap();
    }
    struct Racing {
        inner: Memory,
        path: PathBuf,
        on_write: bool,
        on_scan: bool,
    }
    impl RemoteFs for Racing {
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            if self.on_scan {
                self.on_scan = false;
                std::fs::write(&self.path, b"later").unwrap();
            }
            self.inner.scan()
        }
        fn read(&mut self, p: &str, b: Option<&[u8]>) -> Result<Transfer, String> {
            self.inner.read(p, b)
        }
        fn write(
            &mut self,
            p: &str,
            b: &[u8],
            e: Option<&RemoteEntry>,
        ) -> Result<TransferStats, String> {
            let r = self.inner.write(p, b, e);
            if self.on_write {
                self.on_write = false;
                std::fs::write(&self.path, b"later").unwrap();
            }
            r
        }
        fn mkdir(&mut self, p: &str) -> Result<(), String> {
            self.inner.mkdir(p)
        }
        fn remove(&mut self, p: &str, e: &RemoteEntry) -> Result<(), String> {
            self.inner.remove(p, e)
        }
    }
    #[test]
    fn upload_drift_is_not_committed_as_a_successful_baseline() {
        let (d, mut r, m) = setup();
        let path = d.join("local/a");
        std::fs::write(&path, b"initial").unwrap();
        let mut racing = Racing {
            inner: m,
            path,
            on_write: true,
            on_scan: false,
        };
        assert_eq!(r.run(&mut racing).unwrap().failed, 1);
        let transfer = r
            .progress
            .lock()
            .unwrap()
            .snapshots(std::time::Instant::now())
            .remove(0);
        assert_eq!(
            transfer.phase, "failed",
            "changed local source must not show upload success"
        );
        let next = r.run(&mut racing).unwrap();
        assert_eq!(next.conflicts, 1);
        assert_eq!(next.failed, 0);
        assert!(racing.inner.files.values().any(|b| b == b"later"));
        std::fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn accept_drift_is_retried() {
        let (d, mut r, mut m) = setup();
        let path = d.join("local/a");
        std::fs::write(&path, b"initial").unwrap();
        r.run(&mut m).unwrap();
        let mut racing = Racing {
            inner: m,
            path,
            on_write: false,
            on_scan: true,
        };
        assert_eq!(r.run(&mut racing).unwrap().failed, 1);
        assert_eq!(r.run(&mut racing).unwrap().uploaded, 1);
        assert_eq!(racing.inner.files["a"], b"later");
        std::fs::remove_dir_all(d).unwrap();
    }
    #[test]
    fn retained_runner_rejects_root_replacement() {
        let (d, mut runner, mut remote) = setup();
        std::fs::write(d.join("local/a"), b"original").unwrap();
        runner.run(&mut remote).unwrap();
        let outside = d.join("outside");
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("private"), b"private data").unwrap();
        std::fs::rename(d.join("local"), d.join("moved")).unwrap();
        std::os::unix::fs::symlink(&outside, d.join("local")).unwrap();
        assert!(runner.run(&mut remote).is_err());
        assert!(runner.scan_timing().is_none(), "failed root check reused the previous scan timing");
        assert!(!remote.files.contains_key("private"));
        assert_eq!(
            std::fs::read(outside.join("private")).unwrap(),
            b"private data"
        );
        std::fs::remove_file(d.join("local")).unwrap();
        std::fs::create_dir(d.join("local")).unwrap();
        assert!(runner.run(&mut remote).is_err());
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn selective_sync_leaves_local_and_remote_omitted_files_in_place() {
        let (dir, mut runner, mut remote) = setup();
        runner.filter.excluded_dirs = vec!["private".into()];
        let local = dir.join("local");
        std::fs::create_dir(local.join("private")).unwrap();
        std::fs::write(local.join("private/local.txt"), b"local").unwrap();
        remote
            .files
            .insert("private/nas.txt".into(), b"nas".to_vec());
        std::fs::write(local.join("shared.txt"), b"upload").unwrap();
        remote
            .files
            .insert("another.txt".into(), b"download".to_vec());
        let report = runner.run(&mut remote).unwrap();
        assert_eq!(report.failed, 0, "{:?}", report.errors);
        assert_eq!(
            (report.uploaded, report.downloaded, report.deleted),
            (1, 1, 0)
        );
        assert!(!remote.files.contains_key("private/local.txt"));
        assert!(!local.join("private/nas.txt").exists());
        assert_eq!(
            std::fs::read(local.join("private/local.txt")).unwrap(),
            b"local"
        );
        assert_eq!(remote.files["private/nas.txt"], b"nas");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn remote_delete_guard_keeps_name_issues_when_paused() {
        let (dir, mut runner, mut remote) = setup();
        enable_names(&dir, &mut runner);
        for n in 0..6 {
            fs::write(dir.join(format!("local/file-{n}")), b"old").unwrap();
        }
        fs::write(dir.join("local/A.txt"), b"upper").unwrap();
        runner.run(&mut remote).unwrap();
        remote.files.insert("a.txt".into(), b"lower".to_vec());
        for n in 0..6 {
            fs::remove_file(dir.join(format!("local/file-{n}"))).unwrap();
        }
        let report = runner.run(&mut remote).unwrap();
        fs::remove_dir_all(dir).unwrap();
        assert!(report.blocked_remote_deletes.is_some());
        assert!(!report.name_issues.is_empty());
        assert!(report.local.is_empty() && report.remote.is_empty());
    }

    #[test]
    fn remote_delete_guard_expired_approval_pauses_round_as_policy() {
        for restored in [1, 6] {
            let (dir, mut runner, mut remote) = setup();
            for n in 0..6 {
                fs::write(dir.join(format!("local/file-{n}")), b"old").unwrap();
            }
            runner.run(&mut remote).unwrap();
            for n in 0..6 {
                fs::remove_file(dir.join(format!("local/file-{n}"))).unwrap();
            }
            let plan = runner.run(&mut remote).unwrap().blocked_remote_deletes.unwrap();
            for n in 0..restored {
                fs::write(dir.join(format!("local/file-{n}")), b"old").unwrap();
            }
            fs::write(dir.join("local/new"), b"new").unwrap();
            runner.approve_remote_deletes_once(plan.plan_id);
            let report = runner.run(&mut remote).expect("expired approval is a policy outcome");
            assert_eq!(serde_json::to_value(&report).unwrap()["stale_remote_delete_approval"], true);
            assert!(report.blocked_remote_deletes.is_none());
            assert_eq!((report.deleted, report.uploaded), (0, 0));
            assert_eq!(remote.files.len(), 6);
            assert!(report.errors.iter().any(|error| error.contains("删除计划已过期")));
            let next = runner.run(&mut remote).unwrap();
            assert!(serde_json::to_value(&next).unwrap().get("stale_remote_delete_approval").is_none());
            assert_eq!((next.uploaded, next.deleted), (1, 6 - restored));
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn remote_delete_guard_blocks_six_and_consumes_one_matching_approval() {
        let (dir, mut runner, mut remote) = setup();
        for n in 0..6 {
            fs::write(dir.join(format!("local/file-{n}")), b"old").unwrap();
        }
        assert_eq!(runner.run(&mut remote).unwrap().uploaded, 6);
        for n in 0..6 {
            fs::remove_file(dir.join(format!("local/file-{n}"))).unwrap();
        }
        fs::write(dir.join("local/new"), b"new").unwrap();
        let ledger = fs::read(dir.join("state/ledger.json")).unwrap();
        let first = runner.run(&mut remote).unwrap().blocked_remote_deletes.unwrap();
        assert_eq!((first.count, first.limit), (6, 5));
        assert_eq!(remote.files.len(), 6);
        assert!(!remote.files.contains_key("new"));
        assert_eq!(fs::read(dir.join("state/ledger.json")).unwrap(), ledger);
        assert!(!dir.join("state/recovery").exists());

        runner.approve_remote_deletes_once("a".repeat(64));
        assert_eq!(runner.run(&mut remote).unwrap().blocked_remote_deletes.unwrap().plan_id, first.plan_id);
        assert!(runner.run(&mut remote).unwrap().blocked_remote_deletes.is_some());
        runner.approve_remote_deletes_once(first.plan_id);
        let report = runner.run(&mut remote).unwrap();
        assert_eq!((report.deleted, report.uploaded, report.failed), (6, 1, 0));
        assert_eq!(remote.files.keys().map(String::as_str).collect::<Vec<_>>(), vec!["new"]);
        assert!(runner.run(&mut remote).is_ok());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn remote_delete_guard_ignores_name_blocked_deletions() {
        let (dir, mut runner, mut remote) = setup();
        enable_names(&dir, &mut runner);
        for n in 0..6 {
            fs::write(dir.join(format!("local/Upper-{n}.txt")), b"original").unwrap();
        }
        assert_eq!(runner.run(&mut remote).unwrap().uploaded, 6);
        for n in 0..6 {
            fs::remove_file(dir.join(format!("local/Upper-{n}.txt"))).unwrap();
            remote.files.insert(format!("upper-{n}.txt"), b"other".to_vec());
        }
        fs::write(dir.join("local/unrelated.txt"), b"upload").unwrap();
        let report = runner.run(&mut remote).unwrap();
        assert!(report.blocked_remote_deletes.is_none());
        assert_eq!(report.deleted, 0);
        assert_eq!(remote.files["unrelated.txt"], b"upload");
        assert!((0..6).all(|n| remote.files.contains_key(&format!("Upper-{n}.txt"))));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn remote_delete_guard_uses_filtered_baseline_and_binds_versions() {
        let (dir, runner, _) = setup();
        let entries: BTreeMap<_, _> = (0..30).map(|i| {
            let path = format!("file-{i:02}");
            let entry = RemoteEntry { content_hash: None,
                server_revision: None,
                path: path.clone(), is_dir: true, directory_birth_time: None, size: 0, mtime: 1,
                fingerprint: String::new(), version: 1, content_version: 1, generation: 0,
            };
            (path, entry)
        }).collect();
        let mut baseline: Ledger = entries.iter().map(|(path, entry)| {
            (path.clone(), Pair { remote_content_hash: None, remote_revision: None, local: None, remote: Some(remote_stamp(entry)) })
        }).collect();
        assert!(runner.remote_delete_plan(entries.values().take(6), &baseline).unwrap().is_none());
        let first = runner.remote_delete_plan(entries.values().take(7), &baseline).unwrap().unwrap();
        assert_eq!((first.count, first.limit), (7, 6));
        baseline.remove("file-29");
        let mut changed = entries.clone();
        changed.get_mut("file-00").unwrap().version += 1;
        let second = runner.remote_delete_plan(changed.values().take(7), &baseline).unwrap().unwrap();
        assert_eq!((second.count, second.limit), (7, 5));
        assert_ne!(second.plan_id, first.plan_id);
        assert!(runner.remote_delete_plan(changed.values().take(5), &baseline).unwrap().is_none());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn upgraded_temporary_file_filter_preserves_existing_files() {
        for path in ["movie.iso.crdownload", "drawing.dwl", "drawing.DWL2"] {
            let (dir, mut runner, mut remote) = setup();
            let local = dir.join("local").join(path);
            fs::write(&local, b"local partial").unwrap();
            remote.files.insert(path.into(), b"remote partial".to_vec());
            runner.baseline.insert(path.into(), Pair { remote_content_hash: None,
                remote_revision: None,
                local: file_stamp(&local).unwrap(),
                remote: Some(remote_stamp(&remote.scan().unwrap()[path])),
            });
            runner.save().unwrap();
            let report = runner.run(&mut remote).unwrap();
            assert_eq!((report.deleted, report.uploaded, report.downloaded, report.failed), (0, 0, 0, 0), "{path}");
            assert_eq!(fs::read(local).unwrap(), b"local partial");
            assert_eq!(remote.files[path], b"remote partial");
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn newly_size_excluded_file_is_not_a_deletion() {
        let (d, mut r, mut m) = setup();
        r.filter.enable_size_upper = true;
        r.filter.size_upper_bound = 10;
        std::fs::write(d.join("local/a"), b"small").unwrap();
        r.run(&mut m).unwrap();
        std::fs::write(d.join("local/a"), b"larger than ten bytes").unwrap();
        assert_eq!(r.run(&mut m).unwrap().deleted, 0);
        assert_eq!(m.files["a"], b"small");
        std::fs::remove_dir_all(d).unwrap();
    }
}
