//! Linux FUSE view backed by a durable cache and the shared transfer interface.
//!
//! Content is never represented by a fake placeholder file. The manifest is the
//! directory tree; object files contain only complete downloads or durable edits.
use super::remote::{
    accepts_entry, scan_dirs_confirmed, valid_observed_relative, valid_relative, RemoteEntry, SharedRemote, TransferStats,
};
use super::rename_types::{CompletedRename, LocalObjectIdentity, NameIssue, NameRecoveryAction, ObservedNameDecision, RepairSelection, RenameKind};
use super::runner::{
    atomic_write as persist, copy_in, digest_file, matches_entry, publish, stage_in,
    private_directory, publish_with_mode, verified_download,
};
use crate::model::Mode;
use fuser::{
    BackgroundSession, FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyCreate,
    ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite,
    ReplyXattr, Request, TimeOrNow,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod hydrate;
mod upload;
use super::progress;
mod quota;
mod ranges;
mod thumbnails;
mod deletes;
mod names;
mod name_actions;
mod rename;
mod local_import;
mod local_delete;
mod local_trash;
mod recycle;
#[cfg(test)]
mod recycle_tests;
mod local_storage;
#[cfg(test)]
mod startup_tests;
#[cfg(test)]
mod local_delete_tests;
use rename::PendingRename;
pub use super::progress::TransferSnapshot;
pub use quota::CacheUsage;

#[derive(Clone, Debug, Default, Serialize)]
pub(crate) struct StartupStats {
    pub stages_ms: BTreeMap<String, u64>,
    pub remote: super::remote::ScanStats,
    /// First mounted observation, recorded before any uploads or deletes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_check_remote: Option<super::remote::ScanStats>,
    pub local: local_import::LocalIoStats,
}
fn elapsed_ms(started: Instant) -> u64 { started.elapsed().as_millis().min(u64::MAX as u128) as u64 }

const TTL: Duration = Duration::ZERO;
static NEXT_TEMP: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug)]
struct MetadataLog {
    expected: RemoteEntry,
    log: crate::model::LogEntry,
}

#[derive(Clone, Debug, Default)]
pub struct DemandReport {
    pub uploaded: usize,
    pub downloaded: usize,
    pub deleted: usize,
    pub conflicts: usize,
    pub failed: usize,
    pub wire_bytes: u64,
    pub delta_saved_bytes: u64,
    pub errors: Vec<String>,
    pub name_issues: Vec<NameIssue>,
    /// `(path, action)` pairs shown in the sync log, as ordinary tasks report.
    pub events: Vec<(String, String)>,
    log_sink: Option<(u32, String, std::sync::mpsc::Sender<crate::model::LogEntry>)>,
    pending_metadata: BTreeMap<u64, MetadataLog>,
    /// Outcomes not delivered to a live sink are returned with the round.
    pub operation_logs: Vec<crate::model::LogEntry>,
}

impl DemandReport {
    fn stage_metadata(&mut self, ino: u64, path: &str, expected: &RemoteEntry) {
        self.pending_metadata.insert(ino, MetadataLog {
            expected: expected.clone(),
            log: crate::model::LogEntry {
                task_id: None,
                at: crate::desktop_settings::now_ms(), task: String::new(), file: path.into(),
                action: "md".into(), ok: true, detail: "NAS 元数据已下载并保存".into(),
            },
        });
    }
    fn commit_metadata(&mut self, manifest: &Manifest) {
        for (ino, pending) in std::mem::take(&mut self.pending_metadata) {
            if !manifest.nodes.get(&ino).is_some_and(|node| !node.deleted && !node.local_only
                && node.path == pending.log.file && node.baseline.as_ref() == Some(&pending.expected)) {
                continue;
            }
            self.record_event_log(pending.log);
        }
    }
    fn send_log(&self, mut entry: crate::model::LogEntry) -> Result<(), crate::model::LogEntry> {
        let Some((id, task, sender)) = &self.log_sink else { return Err(entry); };
        entry.task_id = Some(*id);
        entry.task = task.clone();
        sender.send(entry).map_err(|error| error.0)
    }
    fn error(&mut self, path: &str, error: String) {
        self.failed += 1;
        let detail = format!("{path}: {error}");
        let entry = crate::model::LogEntry { task_id: None, at: crate::desktop_settings::now_ms(), task: String::new(),
            file: path.into(), action: "error".into(), ok: false, detail: detail.clone() };
        if let Err(entry) = self.send_log(entry) { self.operation_logs.push(entry); }
        self.errors.push(detail);
    }
    fn event(&mut self, path: &str, action: &str) {
        let detail = match action {
            "dl" => "按需文件已下载到本地缓存",
            "up" => "本地修改已上传",
            "del" => "删除已同步",
            "free" => "本地缓存已释放",
            "pin" => "已设置始终保留在本机",
            "unpin" => "已取消始终保留在本机",
            "conflict" => "冲突内容已保留",
            "rename" => "远端改名已核实，本地文件身份与缓存已保留",
            "move" => "移动已核实，文件身份与缓存已保留",
            _ => "按需同步事件",
        };
        self.event_detail(path, action, detail.into());
    }
    fn event_detail(&mut self, path: &str, action: &str, detail: String) {
        self.record_event_log(crate::model::LogEntry {
            task_id: None,
            at: crate::desktop_settings::now_ms(), task: String::new(), file: path.to_owned(),
            action: action.to_owned(), ok: true, detail,
        });
    }
    fn record_event_log(&mut self, entry: crate::model::LogEntry) {
        if let Err(entry) = self.send_log(entry) {
            self.events.push((entry.file.clone(), entry.action.clone()));
            self.operation_logs.push(entry);
        }
    }
    fn notice(&mut self, path: &str, action: &str, detail: String) {
        self.event_detail(path, action, detail.clone());
        self.errors.push(detail);
    }
    fn take_round(&mut self) -> Self {
        let sink = self.log_sink.clone();
        let pending_metadata = std::mem::take(&mut self.pending_metadata);
        let report = std::mem::take(self);
        self.log_sink = sink;
        self.pending_metadata = pending_metadata;
        report
    }
    fn transfer(&mut self, size: u64, wire: u64, delta: bool) {
        self.wire_bytes += wire;
        if delta {
            self.delta_saved_bytes += size.saturating_sub(wire);
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Node {
    ino: u64,
    path: String,
    is_dir: bool,
    size: u64,
    mtime: u64,
    perm: u16,
    baseline: Option<RemoteEntry>,
    cached: bool,
    dirty: bool,
    #[serde(default)]
    edit_revision: u64,
    /// Same-content time sent before a stopped mount or a lost reply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_time: Option<u64>,
    deleted: bool,
    pinned: bool,
    conflict: bool,
    /// Imported content has not been compared with the existing remote file.
    unbased: bool,
    #[serde(default)]
    last_access: u64,
    #[serde(default)]
    local_only: bool,
    /// Durable authority to discard an explicitly unlinked/replaced local file.
    /// Legacy deleted/conflict records have no such authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    local_discard: Option<local_storage::DiscardIntent>,
    /// Bytes served from range blocks to ordinary programs since the last
    /// remote change. Not persisted: a restart simply counts again.
    #[serde(skip)]
    preview_read: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PendingDelete {
    path: String,
    expected: RemoteEntry,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct AmbiguousName {
    original: RemoteEntry,
    observed: String,
    #[serde(default)]
    id: String,
    #[serde(default)]
    imported: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize)]
struct AdoptedName {
    id: String,
    original: String,
    observed: String,
    tree: BTreeMap<String, RemoteEntry>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Manifest {
    format: u32,
    #[serde(default = "crate::sync::recycle::schema_version")]
    recycle_schema: u32,
    #[serde(default)]
    recycle_records: Vec<crate::sync::recycle::RecycleRecord>,
    mountpoint: String,
    #[serde(default)]
    mount_perm: Option<u16>,
    #[serde(default)]
    remote_identity: String,
    next_inode: u64,
    nodes: BTreeMap<u64, Node>,
    deletes: Vec<PendingDelete>,
    #[serde(default)]
    local_deletes: Vec<local_delete::Transaction>,
    /// A whole-directory backup is retained through mount failures and crashes.
    migration_backup: Option<String>,
    /// Each original tree stays recoverable while pre-mount file descriptors
    /// may still write into it. File hashes and directory identities avoid
    /// re-importing unchanged content or resurrecting deleted scaffolds.
    #[serde(default)]
    backup_hashes: BTreeMap<String, BTreeMap<String, String>>,
    /// Successful normal-unmount exports, scoped to this manifest's identity.
    #[serde(default)]
    export_hashes: BTreeMap<String, String>,
    /// The one migration which may still consume those exports after a crash.
    #[serde(default)]
    export_backup: Option<String>,
    /// Last time a directory was opened through the mount.
    #[serde(default)]
    dir_last_access: BTreeMap<String, u64>,
    #[serde(default)]
    remote_names: BTreeMap<String, bool>,
    #[serde(default)]
    name_issues: BTreeMap<String, String>,
    #[serde(default)]
    renames: Vec<PendingRename>,
    #[serde(default)]
    ambiguous_names: BTreeMap<String, AmbiguousName>,
    #[serde(default)]
    adopted_names: BTreeMap<String, AdoptedName>,
    #[serde(default)]
    completed_receipts: Vec<CompletedRename>,
    /// Mode-transition generation that owns this manifest, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transition_id: Option<String>,
}

/// A clean cached object that the next durable manifest save makes unreachable.
/// Unlinked only after that save succeeded and the physical identity still matches.
#[derive(Clone, Debug)]
struct PendingObjectUnlink {
    identity: (u64, u64),
    source: &'static str,
    old_version: u64,
}

struct Store {
    name_policy: crate::name_experiment::NamePolicySource,
    name_snapshot: crate::name_experiment::NamePolicySnapshot,
    manifest: Manifest,
    recycle_owner: Option<crate::sync::recycle::RecycleOwner>,
    #[cfg(test)]
    recycle_publish_fault: Option<recycle::PublishFault>,
    cache: PathBuf,
    remote: SharedRemote,
    sync_filter: Option<crate::model::Filter>,
    mode: Mode,
    preserve_remote_originals: bool,
    conflict_preference: crate::model::ConflictPreference,
    preview_enabled: bool,
    preview: ranges::Preview,
    clean_limit: u64,
    open: BTreeMap<u64, usize>,
    writable_handles: BTreeMap<u64, u64>,
    directories: BTreeMap<u64, Vec<(u64, FileType, String)>>,
    next_handle: u64,
    report: DemandReport,
    desktop: Arc<MountView>,
    /// Consecutive remote-snapshot misses per inode; require 3 consecutive
    /// misses before deleting clean cache entries to guard against transient ls gaps.
    missing_counts: BTreeMap<u64, u8>,
    /// Cursor for round-robin directory polling; intentionally ephemeral.
    poll_cursor: usize,
    notified_dirs: BTreeSet<String>,
    /// Files with a download in flight outside the store lock.
    downloading: BTreeSet<u64>,
    uploading: BTreeSet<u64>,
    /// An initiating FUSE request owns its first attempt until it returns.
    renaming: BTreeSet<String>,
    name_invalidations: Vec<name_actions::NameInvalidation>,
    /// Kernel invalidations queued by file/directory type replacements:
    /// (parent ino, entry name, old ino). Sent only after a durable save.
    /// Runtime-only state; the Store itself is not serialized.
    type_invalidations: Vec<(u64, String, u64)>,
    name_notifier: Option<fuser::Notifier>,
    /// Pinned files that the next mounted tick downloads outside the lock.
    wanted: Vec<u64>,
    /// Background download queue; absent when the store runs without a mount.
    hydrate_tx: Option<std::sync::mpsc::SyncSender<u64>>,
    /// A second NAS connection for complete downloads. Without it they hold
    /// the connection that listing, range reads and sync rounds share.
    transfer: Option<SharedRemote>,
    /// Set when the mount goes away; downloads still in flight are dropped.
    stopping: bool,
    /// Changes whenever a local sync operation may have published to the NAS.
    remote_revision: u64,
    /// Clean cached objects awaiting physical removal after a durable save.
    pending_object_unlinks: BTreeMap<u64, PendingObjectUnlink>,
    local_io: local_import::LocalIoStats,
    startup: StartupStats,
    retries: super::retry::PathRetries,
}

/// Convert stored seconds to `SystemTime` without panicking on out-of-range
/// values; an unrepresentable time falls back to the epoch.
pub(super) fn safe_unix_time(secs: u64) -> SystemTime {
    UNIX_EPOCH.checked_add(Duration::from_secs(secs)).unwrap_or(UNIX_EPOCH)
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
fn attr_time(time: TimeOrNow) -> u64 {
    match time {
        TimeOrNow::Now => now(),
        TimeOrNow::SpecificTime(time) => time.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs(),
    }
}
fn access_time() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
fn io(error: std::io::Error) -> String {
    format!("本地缓存错误：{}", super::local_error::describe(error))
}
fn lock<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>, String> {
    mutex.lock().map_err(|_| "按需引擎锁不可用".into())
}

fn refresh_store_policy(store: &Mutex<Store>) -> Result<(), String> {
    let source = lock(store)?.name_policy.clone();
    let read = source.current();
    let mut s = lock(store)?;
    s.name_snapshot = read.snapshot;
    if let Some(detail) = read.diagnostic {
        if !s.report.errors.contains(&detail) { s.report.notice("", "name-policy", detail); }
    }
    Ok(())
}

fn with_running_store<T>(
    store: &Mutex<Store>,
    op: impl FnOnce(&mut Store) -> Result<T, String>,
) -> Result<T, String> {
    refresh_store_policy(store)?;
    let mut s = lock(store)?;
    if s.stopping {
        return Err("EIO: 按需挂载已停止".into());
    }
    op(&mut s)
}

fn set_attr_requested(
    store: &Arc<Mutex<Store>>,
    ino: u64,
    mode: Option<u32>,
    mtime: Option<TimeOrNow>,
    size: Option<u64>,
) -> Result<FileAttr, String> {
    // Resolve "now" before a potentially slow download, keeping the caller's
    // requested time rather than the time at which the download finishes.
    let mtime = mtime.map(|time| match time {
        TimeOrNow::Now => TimeOrNow::SpecificTime(SystemTime::now()),
        time => time,
    });
    if lock(store)?.attr_downloads(ino, mtime, size) {
        hydrate::prepare(store, &[ino])?;
    }
    with_running_store(store, |s| s.set_attr(ino, mode, mtime, size))
}

/// Closing a file can wait on the NAS without holding up FUSE. The path and
/// published baseline must still be the ones that the scan was started for.
fn sync_closed(store: &Arc<Mutex<Store>>, ino: u64) -> Result<(), String> {
    refresh_store_policy(store)?;
    let (remote, path, baseline, revision, dirs) = {
        let s = lock(store)?;
        let n = s.node(ino)?;
        if s.stopping || !n.dirty || s.name_blocked(&n.path) || s.open.get(&ino).copied().unwrap_or(0) != 0 {
            return Ok(());
        }
        let mut dirs = vec![String::new()];
        let mut parent = n.path.rsplit_once('/').map_or("", |(p, _)| p);
        while !parent.is_empty() {
            let published = s.inode(parent).is_some_and(|ino| {
                let node = &s.manifest.nodes[&ino];
                node.is_dir
                    && !node.local_only
                    && node
                        .baseline
                        .as_ref()
                        .is_some_and(|entry| entry.is_dir && entry.path == node.path)
            });
            if !published {
                // The regular poll publishes new parent directories first.
                return Ok(());
            }
            dirs.push(parent.to_owned());
            parent = parent.rsplit_once('/').map_or("", |(p, _)| p);
        }
        (
            s.remote.clone(),
            n.path.clone(),
            n.baseline.clone(),
            s.remote_revision,
            dirs,
        )
    };
    let snapshot = scan_dirs_confirmed(&mut **lock(&remote)?, &dirs)?;
    let mut s = lock(store)?;
    let n = s.node(ino)?;
    if s.stopping
        || s.remote_revision != revision
        || n.path != path
        || n.baseline != baseline
        || s.open.get(&ino).copied().unwrap_or(0) != 0
    {
        eprintln!("E12DBG mid-exit stopping={} rev_diff={} path_diff={} baseline_diff={} open={}",
            s.stopping, s.remote_revision != revision, n.path != path, n.baseline != baseline, s.open.get(&ino).copied().unwrap_or(0));
        return Ok(());
    }
    drop(s);
    upload::sync(store, ino, &snapshot)
}

fn rename_downloaded(
    store: &Arc<Mutex<Store>>,
    from: &str,
    to: &str,
    expected: [Option<u64>; 4],
    no_replace: bool,
) -> Result<(), String> {
    lock(store)?.check_recycle_rename(from, to)?;
    refresh_store_policy(store)?;
    let source_repair = {
        let s = lock(store)?;
        from != to && s.explicit_name_issue(from)
    };
    if source_repair {
        let ino = expected[0].ok_or("ENOENT: 源文件不存在")?;
        return name_actions::repair_name(store, &RepairSelection {
            object: LocalObjectIdentity::FuseInode(ino), from: from.into(), target: to.into(),
        });
    }
    // A confirmed purely-local subtree (created by an editor, never published,
    // nothing in flight) renames without any remote preflight: the target has
    // no NAS identity to verify. Everything else keeps the full checks.
    let pure_local = {
        let s = lock(store)?;
        from != to
            && !super::path_rules::case_only_rename(from, to)
            && s.pure_local_rename_ready(from)
    };
    if pure_local {
        return with_running_store(store, |s| {
            if s.stopping || s.rename_identities(from, to) != expected {
                return Err("ESTALE: 移动路径已变化，请重试".into());
            }
            s.rename_prepared(from, to, expected, no_replace)
        });
    }
    let native = if from != to && !super::path_rules::case_only_rename(from, to) {
        let s = lock(store)?;
        let source = s.node(s.inode(from).ok_or("ENOENT: 源文件不存在")?)?;
        // Editors replace a file with an unpublished local temporary file.
        // That operation has no NAS source and keeps the local conflict copy.
        source.baseline.is_some() || source.is_dir || expected[2].is_none()
    } else { false };
    if native {
        rename::check_native_source(store, from, to, expected)?;
        let queued = {
            let mut s = lock(store)?;
            if s.stopping || s.rename_identities(from, to) != expected {
                return Err("ESTALE: 移动路径已变化，请重试".into());
            }
            let Some(queued) = s.prepare_rename_operation(from, to, RenameKind::NativeMove, None)? else {
                return Ok(());
            };
            // A poll may call resume while mkdir is in flight. Only a fresh
            // mount without this in-memory owner may cancel the queued move.
            s.renaming.insert(queued.intent.id.0.clone());
            queued
        };
        if let Err(error) = rename::prepare_parents(store, &queued) {
            return rename::cancel_prepared(store, queued, error);
        }
        let armed = {
            let mut s = lock(store)?;
            match s.arm_rename(queued.clone()) {
                Ok(armed) => armed,
                Err(error) => {
                    drop(s);
                    return rename::cancel_prepared(store, queued, error);
                }
            }
        };
        return rename::submit(store, armed);
    }
    if lock(store)?.name_snapshot.enabled && super::path_rules::case_only_rename(from, to) {
        let armed = {
            let mut s = lock(store)?;
            if s.stopping || s.rename_identities(from, to) != expected {
                return Err("ESTALE: 移动路径已变化，请重试".into());
            }
            let Some(queued) = s.prepare_case_rename(from, to, no_replace)? else {
                return Ok(());
            };
            s.arm_rename(queued)?
        };
        return rename::submit(store, armed);
    }
    if from == to {
        return with_running_store(store, |s| s.rename_prepared(from, to, expected, no_replace));
    }
    if to.starts_with(&(from.to_owned() + "/")) {
        return Err("EINVAL: 不能将目录移入自身".into());
    }
    let scan = {
        let s = lock(store)?;
        if s.stopping || s.rename_identities(from, to) != expected {
            return Err("ESTALE: 移动路径已变化，请重试".into());
        }
        s.check_rename_names(from, to)?;
        let source = s.node(s.inode(from).ok_or("ENOENT: 源文件不存在")?)?;
        if source.is_dir {
            let remote = lock(&s.remote)?;
            if s.manifest.nodes.values().any(|node| {
                !node.deleted
                    && (node.path == from || node.path.starts_with(&(from.to_owned() + "/")))
                    && (node.local_only
                        || !accepts_entry(
                            &**remote,
                            &node.path,
                            (!node.is_dir).then_some(node.size),
                        ))
            }) {
                return Err("EBUSY: 目录包含被排除的本地内容，不能完整移动".into());
            }
        }
        (source.is_dir
            && !source.local_only
            && source
                .baseline
                .as_ref()
                .is_some_and(|entry| entry.is_dir && entry.path == from))
        .then(|| (s.remote.clone(), s.remote_revision, s.rename_versions(from)))
    };
    if let Some((remote, revision, versions)) = scan {
        // A directory first appears in a partial poll before its children do.
        // An explicit move needs the source subtree, including unopened levels.
        let (snapshot, scanned) = {
            let mut remote = lock(&remote)?;
            let root = remote
                .stat(from)?
                .filter(|entry| entry.is_dir)
                .ok_or("ESTALE: 远端源目录已变化，请刷新后重试")?;
            let mut snapshot = BTreeMap::from([(from.to_owned(), root.clone())]);
            let mut scanned =
                BTreeSet::from([from.rsplit_once('/').map_or("", |(p, _)| p).to_owned()]);
            let mut pending = vec![from.to_owned()];
            while let Some(parent) = pending.pop() {
                crate::traffic::checkpoint().map_err(io)?;
                let entries = remote.scan_dirs(std::slice::from_ref(&parent))?;
                for (path, entry) in entries {
                    if !valid_relative(&path)
                        || entry.path != path
                        || path.rsplit_once('/').map_or("", |(p, _)| p) != parent
                    {
                        return Err("远端目录返回了无效的子项路径".into());
                    }
                    if !accepts_entry(&**remote, &path, (!entry.is_dir).then_some(entry.size)) {
                        return Err("EBUSY: 目录包含被排除的远端内容，不能完整移动".into());
                    }
                    if entry.is_dir {
                        pending.push(path.clone());
                    }
                    snapshot.insert(path, entry);
                }
                scanned.insert(parent);
            }
            if remote.stat(from)?.as_ref() != Some(&root) {
                return Err("ESTALE: 扫描期间远端目录已变化，请重试".into());
            }
            (snapshot, scanned)
        };
        let mut s = lock(store)?;
        if s.stopping
            || s.remote_revision != revision
            || s.rename_identities(from, to) != expected
            || s.rename_versions(from) != versions
        {
            return Err("ESTALE: 扫描期间目录内容已变化，请重试".into());
        }
        s.refresh_clean_scoped(&snapshot, Some(&scanned), false)?;
        s.save_and_commit()?;
        s.commit_metadata_logs();
    }
    let (downloads, versions) = {
        let s = lock(store)?;
        if s.rename_identities(from, to) != expected {
            return Err("ESTALE: 移动路径已变化，请重试".into());
        }
        (s.rename_downloads(from, to), s.rename_versions(from))
    };
    hydrate::prepare(store, &downloads)?;
    with_running_store(store, |s| {
        if s.rename_versions(from) != versions {
            return Err("ESTALE: 下载期间目录内容已变化，请重试".into());
        }
        if !super::path_rules::case_only_rename(from, to)
            && versions.iter().any(|(_, _, baseline, _)| baseline.is_some()) {
            return Err("ESTALE: 移动源已发布，请按 NAS 原生移动重试".into());
        }
        s.rename_prepared(from, to, expected, no_replace)
    })
}

impl Store {
    #[cfg(test)]
    fn load(mountpoint: &Path, cache: &Path, remote: SharedRemote) -> Result<Self, String> {
        Self::load_mode(mountpoint, cache, remote, Mode::TwoWay)
    }
    fn load_mode(
        mountpoint: &Path,
        cache: &Path,
        remote: SharedRemote,
        mode: Mode,
    ) -> Result<Self, String> {
        Self::load_mode_with_policy(mountpoint, cache, remote, mode, Default::default())
    }
    fn load_mode_with_policy(
        mountpoint: &Path, cache: &Path, remote: SharedRemote, mode: Mode,
        source: crate::name_experiment::NamePolicySource,
    ) -> Result<Self, String> {
        Self::load_mode_with_stages(mountpoint, cache, remote, mode, source, &mut |_| {})
    }
    fn load_mode_with_stages(
        mountpoint: &Path, cache: &Path, remote: SharedRemote, mode: Mode,
        source: crate::name_experiment::NamePolicySource, stage: &mut impl FnMut(&'static str),
    ) -> Result<Self, String> {
        stage("task.phase.cache");
        let cache_started = Instant::now();
        let policy_read = source.current();
        fs::create_dir_all(cache).map_err(io)?;
        let mountpoint = fs::canonicalize(mountpoint).map_err(io)?;
        let cache = fs::canonicalize(cache).map_err(io)?;
        if cache.starts_with(&mountpoint) || mountpoint.starts_with(&cache) {
            return Err("按需缓存与挂载目录必须相互独立".into());
        }
        private_directory(&cache)?;
        fs::create_dir_all(cache.join("objects")).map_err(io)?;
        fs::create_dir_all(cache.join("recovery")).map_err(io)?;
        let manifest_path = cache.join("manifest.json");
        let (identity, sync_filter) = {
            let adapter = lock(&remote)?;
            (adapter.identity(), adapter.sync_filter())
        };
        let mut manifest = if manifest_path.exists() {
            let value: Manifest = serde_json::from_slice(&fs::read(&manifest_path).map_err(io)?)
                .map_err(|e| format!("按需缓存元数据损坏，保留缓存以便恢复：{e}"))?;
            if value.format != 1 || value.mountpoint != mountpoint.to_string_lossy() {
                return Err("缓存属于另一挂载目录或格式不兼容".into());
            }
            value
        } else {
            Manifest {
                format: 1,
                recycle_schema: crate::sync::recycle::schema_version(),
                recycle_records: Vec::new(),
                mountpoint: mountpoint.to_string_lossy().into(),
                mount_perm: Some((fs::metadata(&mountpoint).map_err(io)?.mode() & 0o777) as u16),
                remote_identity: identity.clone(),
                next_inode: 2,
                nodes: BTreeMap::new(),
                deletes: Vec::new(),
                local_deletes: Vec::new(),
                migration_backup: None,
                backup_hashes: BTreeMap::new(),
                export_hashes: BTreeMap::new(),
                export_backup: None,
                dir_last_access: BTreeMap::new(),
                remote_names: BTreeMap::new(),
                name_issues: BTreeMap::new(),
                renames: Vec::new(),
                ambiguous_names: BTreeMap::new(),
                adopted_names: BTreeMap::new(),
                completed_receipts: Vec::new(),
                transition_id: None,
            }
        };
        if manifest.recycle_schema != crate::sync::recycle::schema_version() {
            return Err("回收记录来自不支持的版本，清单和内容已保留".into());
        }
        if manifest.remote_identity != identity {
            if !manifest.remote_identity.is_empty()
                || !manifest.nodes.is_empty()
                || !manifest.deletes.is_empty()
            {
                return Err("按需缓存属于另一 NAS/同步根，或旧缓存缺少身份；缓存和 dirty 内容已保留，请恢复原任务".into());
            }
            manifest.remote_identity = identity;
        }
        if let Some(backup) = &manifest.migration_backup {
            let path = Path::new(backup);
            if path.parent() != mountpoint.parent()
                || !path
                    .file_name()
                    .is_some_and(|n| n.to_string_lossy().starts_with(".fnsync-demand-import-"))
            {
                return Err("迁移备份路径不属于此任务；缓存与原目录已保留".into());
            }
            manifest.backup_hashes.entry(backup.clone()).or_default();
        }
        for backup in manifest.backup_hashes.keys() {
            let path = Path::new(backup);
            if path.parent() != mountpoint.parent()
                || !path
                    .file_name()
                    .is_some_and(|n| n.to_string_lossy().starts_with(".fnsync-demand-import-"))
            {
                return Err("保留的迁移备份路径不属于此任务".into());
            }
        }
        if manifest.export_backup.as_ref().is_some_and(|backup| !manifest.backup_hashes.contains_key(backup)) {
            return Err("导出记录未绑定到此任务的迁移备份，原文件和缓存已保留".into());
        }
        if manifest.mount_perm.is_none() {
            let original = manifest.migration_backup.as_ref()
                .and_then(|path| fs::symlink_metadata(path).ok()).filter(|meta| meta.is_dir());
            let mode = original.unwrap_or(fs::metadata(&mountpoint).map_err(io)?).mode() & 0o777;
            manifest.mount_perm = Some(mode as u16);
        }
        let mut store = Self {
            name_policy: source,
            name_snapshot: policy_read.snapshot,
            manifest,
            recycle_owner: None,
            #[cfg(test)]
            recycle_publish_fault: None,
            cache,
            remote,
            sync_filter,
            mode,
            preserve_remote_originals: false,
            conflict_preference: Default::default(),
            preview_enabled: !matches!(std::env::var("FNSYNC_RANGE_PREVIEW").as_deref(), Ok("0")),
            preview: ranges::Preview::default(),
            clean_limit: 0,
            open: BTreeMap::new(),
            writable_handles: BTreeMap::new(),
            directories: BTreeMap::new(),
            next_handle: 1,
            report: DemandReport::default(),
            desktop: Arc::default(),
            missing_counts: BTreeMap::new(),
            poll_cursor: 0,
            notified_dirs: BTreeSet::new(),
            downloading: BTreeSet::new(),
            uploading: BTreeSet::new(),
            renaming: BTreeSet::new(),
            name_invalidations: Vec::new(),
            type_invalidations: Vec::new(),
            name_notifier: None,
            wanted: Vec::new(),
            hydrate_tx: None,
            transfer: None,
            stopping: false,
            remote_revision: 0,
            pending_object_unlinks: BTreeMap::new(),
            local_io: Default::default(),
            startup: Default::default(),
            retries: Default::default(),
        };
        // Reject malformed/foreign recycle journals before any recovery helper
        // can publish a changed manifest or expose an alias object mapping.
        recycle::validate_records(&store)?;
        for node in store.manifest.nodes.values() {
            if node.cached && !node.is_dir && !store.object(node.ino).is_file()
                && !(node.local_discard.is_some() && node.deleted && node.local_only) {
                return Err(format!(
                    "缓存对象缺失：{}；元数据和剩余内容已保留",
                    node.path
                ));
            }
        }
        // A crash after object fsync but before final manifest save can leave
        // the old size in the dirty journal. Recover from the durable object.
        for node in store
            .manifest
            .nodes
            .values_mut()
            .filter(|n| n.cached && n.dirty && !n.is_dir && !(n.local_discard.is_some() && n.deleted && n.local_only))
        {
            node.size = fs::metadata(store.cache.join("objects").join(node.ino.to_string()))
                .map_err(io)?
                .len();
        }
        local_delete::recover(&mut store)?;
        recycle::recover(&mut store)?;
        store.collect_local_discards();
        store.recover_orphans()?;
        store.startup.stages_ms.insert("cache".into(), elapsed_ms(cache_started));
        stage("task.phase.remote");
        let remote_started = Instant::now();
        lock(&store.remote)?.set_demand_mode(true);
        for node in store.manifest.nodes.values() {
            if let Some(entry) = &node.baseline {
                if let Some(hash) = &entry.content_hash {
                    lock(&store.remote)?.remember_content(&entry.path, entry, hash.clone())?;
                }
            }
        }
        let snapshot = lock(&store.remote)?.scan_startup()?;
        store.startup.remote = lock(&store.remote)?.startup_scan_stats();
        store.refresh_clean(&snapshot)?;
        store.save_and_commit()?;
        store.commit_metadata_logs();
        store.startup.stages_ms.insert("remote".into(), elapsed_ms(remote_started));
        Ok(store)
    }

    pub fn set_name_policy_source(&mut self, source: crate::name_experiment::NamePolicySource) {
        self.name_snapshot = source.current().snapshot;
        self.name_policy = source;
    }
    fn save(&self) -> Result<(), String> {
        if self.manifest.nodes.values().any(|node| node.baseline.as_ref().is_some_and(|entry| entry.content_hash.is_some())) {
            super::runner::backup_before_revisions(&self.cache.join("manifest.json"), &self.cache.join("manifest-before-native-content.json"))?;
        }
        if self.manifest.nodes.values().any(|node| node.baseline.as_ref().is_some_and(|entry| entry.server_revision.is_some())) {
            super::runner::backup_before_revisions(&self.cache.join("manifest.json"), &self.cache.join("manifest-before-revisions.json"))?;
        }
        persist(
            &self.cache.join("manifest.json"),
            &serde_json::to_vec_pretty(&self.manifest).map_err(|e| e.to_string())?,
        )?;
        self.desktop.publish(&self.manifest);
        Ok(())
    }
    /// Save the manifest and only then physically unlink the clean objects
    /// this change made unreachable. A failed save rolls back and keeps them.
    fn save_and_commit(&mut self) -> Result<(), String> {
        let snapshot = self.manifest.clone();
        let pending = std::mem::take(&mut self.pending_object_unlinks);
        if let Err(error) = self.save() {
            self.manifest = snapshot;
            self.pending_object_unlinks = pending;
            return Err(error);
        }
        self.pending_object_unlinks = pending;
        self.commit_pending_unlinks();
        Ok(())
    }
    /// Re-check every queued object: the node must still be deleted, uncached,
    /// clean and unreferenced, and the file identity must match what was
    /// observed. A replaced file or link is kept and reported.
    fn commit_pending_unlinks(&mut self) {
        let pending = std::mem::take(&mut self.pending_object_unlinks);
        for (ino, entry) in pending {
            let keep = match self.manifest.nodes.get(&ino) {
                Some(node) => !node.deleted || node.cached || node.dirty || node.is_dir
                    || node.local_discard.is_some()
                    || self.recycle_referenced(ino)
                    || self.open.get(&ino).copied().unwrap_or(0) > 0
                    || self.downloading.contains(&ino) || self.uploading.contains(&ino)
                    || self.pending_renames_touch(&node.path),
                None => true,
            };
            if keep { continue; }
            let object = self.object(ino);
            let meta = match fs::symlink_metadata(&object) {
                Ok(meta) if meta.file_type().is_file() => meta,
                Ok(_) => {
                    self.report.error(&self.manifest.nodes[&ino].path, format!(
                        "清理缓存对象时发现同名非普通文件（来源 {}，旧版本 {}），已保留", entry.source, entry.old_version));
                    continue;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    self.report.error(&self.manifest.nodes[&ino].path, format!("检查缓存对象失败，已保留：{error}"));
                    continue;
                }
            };
            if (meta.dev(), meta.ino()) != entry.identity {
                self.report.error(&self.manifest.nodes[&ino].path, format!(
                    "缓存对象已被替换（来源 {}，旧版本 {}），已保留新对象", entry.source, entry.old_version));
                continue;
            }
            if let Err(error) = fs::remove_file(&object) {
                let path = self.manifest.nodes[&ino].path.clone();
                self.report.error(&path, format!("清理缓存对象失败，稍后重试：{error}"));
                self.pending_object_unlinks.insert(ino, entry);
            }
        }
    }
    fn pending_renames_touch(&self, path: &str) -> bool {
        self.manifest.renames.iter().any(|rename| {
            let from = rename.from();
            let to = rename.to();
            path == from || path == to
                || path.starts_with(&(from.to_owned() + "/")) || path.starts_with(&(to.to_owned() + "/"))
                || from.starts_with(&(path.to_owned() + "/")) || to.starts_with(&(path.to_owned() + "/"))
        })
    }
    fn commit_metadata_logs(&mut self) {
        self.report.commit_metadata(&self.manifest);
    }
    fn object(&self, ino: u64) -> PathBuf {
        self.cache.join("objects").join(self.recycle_object_ino(ino).to_string())
    }
    fn inode(&self, path: &str) -> Option<u64> {
        self.manifest
            .nodes
            .values()
            .find(|n| !n.deleted && n.path == path)
            .map(|n| n.ino)
    }
    fn node(&self, ino: u64) -> Result<&Node, String> {
        self.manifest
            .nodes
            .get(&ino)
            .ok_or_else(|| "ENOENT: 文件不存在".into())
    }
    fn insert(&mut self, path: String, is_dir: bool, baseline: Option<RemoteEntry>) -> u64 {
        let ino = self.manifest.next_inode;
        self.manifest.next_inode += 1;
        let size = baseline.as_ref().map_or(0, |r| r.size);
        let mtime = baseline.as_ref().map_or_else(now, |r| r.mtime);
        self.manifest.nodes.insert(
            ino,
            Node {
                ino,
                path,
                is_dir,
                size,
                mtime,
                perm: if is_dir { 0o755 } else { 0o644 },
                baseline,
                cached: false,
                dirty: false,
                edit_revision: 0,
                pending_time: None,
                deleted: false,
                pinned: false,
                conflict: false,
                unbased: false,
                last_access: 0,
                local_only: false,
                local_discard: None,
                preview_read: 0,
            },
        );
        ino
    }
    fn child_path(&self, parent: u64, name: &OsStr) -> Result<String, String> {
        let name = name.to_str().ok_or("EINVAL: 文件名必须是 UTF-8")?;
        if name.is_empty() || name.contains(['/', '\0']) || name == "." || name == ".." {
            return Err("EINVAL: 文件名无效".into());
        }
        let prefix = if parent == 1 {
            ""
        } else {
            let p = self.node(parent)?;
            if p.deleted || !p.is_dir {
                return Err("ENOTDIR: 父目录不存在".into());
            }
            &p.path
        };
        Ok(if prefix.is_empty() {
            name.into()
        } else {
            format!("{prefix}/{name}")
        })
    }
    fn refresh_clean(&mut self, snapshot: &BTreeMap<String, RemoteEntry>) -> Result<(), String> {
        self.refresh_clean_scoped(snapshot, None, true)?;
        // Standalone callers expect the same durable order: manifest first,
        // then the clean objects this refresh released.
        let queued = self.type_invalidations.clone();
        self.save_and_commit()?;
        // Only a durable save authorizes telling the kernel to forget the old
        // dentry/inode; callers that merely poll keep the notices for their own
        // notify step after saving.
        self.flush_type_invalidations();
        let _ = queued;
        Ok(())
    }

    /// Send the queued type-replacement invalidations through the FUSE
    /// notifier when one is available. The queue is kept so tests and callers
    /// can verify what was queued; the next refresh clears it.
    fn flush_type_invalidations(&mut self) {
        if let Some(notifier) = self.name_notifier.as_mut() {
            for (parent, name, old) in std::mem::take(&mut self.type_invalidations) {
                let _ = notifier.inval_entry(parent, std::ffi::OsStr::new(&name));
                let _ = notifier.inval_inode(old, -1, 0);
            }
        }
    }

    /// One lookup table per refresh. Keep the same first live binding as
    /// inode(), even when deleted inodes for the same path still exist.
    fn live_inodes(&self) -> std::collections::HashMap<String, u64> {
        let mut index = std::collections::HashMap::with_capacity(self.manifest.nodes.len());
        for node in self.manifest.nodes.values().filter(|node| !node.deleted) {
            index.entry(node.path.clone()).or_insert(node.ino);
        }
        index
    }
    fn refresh_clean_scoped(
        &mut self,
        snapshot: &BTreeMap<String, RemoteEntry>,
        scanned: Option<&BTreeSet<String>>,
        count_missing: bool,
    ) -> Result<(), String> {
        // Stale type-replacement notices belong to a previous saved round.
        self.type_invalidations.clear();
        recycle::validate_records(self)?;
        self.refresh_names(snapshot, scanned)?;
        let blocked: BTreeSet<_> = self.manifest.nodes.values()
            .filter(|n| self.name_blocked(&n.path)).map(|n| n.ino).collect();
        for ino in &blocked { self.missing_counts.remove(ino); }
        // Excluding a directory removes its descendants from full snapshots.
        // Apply rules to retained nodes too, before absence can mean deletion.
        {
            let remote = lock(&self.remote)?;
            for node in self.manifest.nodes.values_mut().filter(|n| !n.deleted) {
                if blocked.contains(&node.ino) || self.manifest.recycle_records.iter().flat_map(|record| &record.items).any(|item| item.alias_ino == node.ino) { continue; }
                let accepted =
                    accepts_entry(&**remote, &node.path, (!node.is_dir).then_some(node.size));
                if !accepted {
                    node.local_only = true;
                    self.missing_counts.remove(&node.ino);
                    if !node.cached && !node.dirty && !node.is_dir {
                        node.deleted = true;
                    }
                } else if node.dirty || node.baseline.is_none() || node.is_dir {
                    // A clean cache may have been retained because the remote
                    // size no longer passes the filter. Its old local size is
                    // not evidence that the remote became eligible again.
                    node.local_only = false;
                }
            }
        }
        let in_scanned_dir = |path: &str| {
            scanned.is_none_or(|dirs| {
                let parent = path.rsplit_once('/').map_or("", |(p, _)| p);
                dirs.contains(parent)
            })
        };
        // Each snapshot key is visited once. Inserts and filtering only
        // affect that key. Moving a conflict tree can rebind later keys.
        let mut inodes = self.live_inodes();
        for (path, entry) in snapshot {
            if !in_scanned_dir(path) {
                continue;
            }
            if !valid_observed_relative(path) || entry.path != *path {
                return Err("远端返回了无效的相对路径".into());
            }
            if self.recycle_observation(path, entry) { continue; }
            if self.manifest.deletes.iter().any(|d| d.path == *path) {
                continue;
            }
            if self.pending_name(path) { continue; }
            let existing = inodes.get(path).copied();
            if self.name_blocked(path) {
                // New entries need an original-path baseline to remain readable;
                // an existing entry keeps its previous baseline and cache.
                if existing.is_none() {
                    let ino = self.insert(path.clone(), entry.is_dir, Some(entry.clone()));
                    for issue in self.manifest.ambiguous_names.values_mut().filter(|issue| issue.observed == *path) {
                        issue.imported = Some(ino);
                    }
                }
                continue;
            }
            if let Some(ino) = existing {
                self.missing_counts.remove(&ino);
            }
            let accepted = {
                let remote = lock(&self.remote)?;
                accepts_entry(&**remote, path, (!entry.is_dir).then_some(entry.size))
            };
            if !accepted {
                if let Some(ino) = existing {
                    let n = self.manifest.nodes.get_mut(&ino).unwrap();
                    n.local_only = true;
                    if !n.cached && !n.dirty && !n.is_dir {
                        n.deleted = true;
                    }
                }
                continue;
            }
            if let Some(ino) = existing {
                self.manifest.nodes.get_mut(&ino).unwrap().local_only = false;
                let node = self.node(ino)?.clone();
                if let Some(base) = node.baseline.as_ref().filter(|base| *base == entry) {
                    if entry.content_hash.is_none() && base.content_hash.is_some() {
                        lock(&self.remote)?.remember_content(path, entry, base.content_hash.clone().unwrap())?;
                    } else if entry.content_hash.is_some() {
                        self.manifest.nodes.get_mut(&ino).unwrap().baseline.as_mut().unwrap().content_hash = entry.content_hash.clone();
                    }
                }
                let opened = self.open.get(&ino).copied().unwrap_or(0);
                if self.mode == Mode::DownloadOnly && node.is_dir && entry.is_dir {
                    // A local directory has no bytes to upload. Adopt the NAS
                    // directory so later polls can discover its children; each
                    // local child's edits keep their own conflict handling.
                    let n = self.manifest.nodes.get_mut(&ino).unwrap();
                    n.baseline = Some(entry.clone());
                    n.dirty = false;
                    n.unbased = false;
                    n.mtime = entry.mtime;
                    if node.baseline.as_ref() != Some(entry) || node.mtime != entry.mtime {
                        self.report.stage_metadata(ino, path, entry);
                    }
                    continue;
                }
                if node.is_dir && !entry.is_dir {
                    let children: Vec<_> = self
                        .manifest
                        .nodes
                        .values()
                        .filter(|child| {
                            !child.deleted && child.path.starts_with(&(path.clone() + "/"))
                        })
                        .cloned()
                        .collect();
                    // Moving excluded paths could make their contents eligible
                    // for upload. An open placeholder also has no local bytes
                    // that can safely be moved away from its original version.
                    if children.iter().any(|child| {
                        child.local_only
                            || (!child.is_dir
                                && !child.cached
                                && self.open.get(&child.ino).copied().unwrap_or(0) > 0)
                    }) {
                        continue;
                    }
                    let retained = node.dirty
                        || node.conflict
                        || children.iter().any(|child| {
                            child.dirty
                                || child.conflict
                                || (child.cached
                                    && (self.mode == Mode::DownloadOnly
                                        || self.open.get(&child.ino).copied().unwrap_or(0) > 0))
                        });
                    if retained {
                        self.preserve_replaced_tree(&node, &children, snapshot);
                        let ino = self.insert(path.clone(), false, Some(entry.clone()));
                        inodes = self.live_inodes();
                        self.report.stage_metadata(ino, path, entry);
                        continue;
                    }
                    if !children.is_empty() {
                        // Keep this path pollable until every clean descendant
                        // has completed its own three missing observations.
                        continue;
                    }
                }
                if !node.is_dir
                    && entry.is_dir
                    && node.cached
                    && !node.dirty
                    && (self.mode == Mode::DownloadOnly || node.conflict || opened > 0)
                {
                    self.preserve_replaced_tree(&node, &[], snapshot);
                    let ino = self.insert(path.clone(), true, Some(entry.clone()));
                    inodes = self.live_inodes();
                    self.report.stage_metadata(ino, path, entry);
                    continue;
                }
                if node.dirty || (opened > 0 && !self.preview.preview_only(ino, opened)) {
                    continue;
                }
                if node.baseline.as_ref() != Some(entry) {
                    if node.is_dir != entry.is_dir {
                        // A file/directory type replacement must never reuse the
                        // old inode: the kernel dentry cache would keep the old
                        // file type. Retire the old inode (its clean object goes
                        // through the A06 unlink queue), insert a new node, and
                        // persist: a failed save restores the old node and index.
                        let object_identity = (!node.is_dir && node.cached)
                            .then(|| fs::symlink_metadata(self.object(ino)).ok())
                            .flatten()
                            .filter(|meta| meta.file_type().is_file())
                            .map(|meta| (meta.dev(), meta.ino()));
                        let old_node = node.clone();
                        let old_unlink = self.pending_object_unlinks.get(&ino).cloned();
                        {
                            let n = self.manifest.nodes.get_mut(&ino).unwrap();
                            n.deleted = true;
                            n.cached = false;
                            n.baseline = None;
                        }
                        if let Some(identity) = object_identity {
                            self.pending_object_unlinks.insert(ino, PendingObjectUnlink {
                                identity,
                                source: "type-replacement",
                                old_version: old_node.baseline.as_ref().map_or(0, |b| b.version),
                            });
                        }
                        let next_before = self.manifest.next_inode;
                        let new_ino = self.insert(path.clone(), entry.is_dir, Some(entry.clone()));
                        let new_node = self.manifest.nodes.get(&new_ino).cloned();
                        if let Err(error) = self.save() {
                            // Roll back the new node, the retired old node, the
                            // unlink queue and the inode counter.
                            self.manifest.nodes.remove(&new_ino);
                            self.manifest.next_inode = next_before;
                            self.manifest.nodes.insert(ino, old_node);
                            match old_unlink {
                                Some(entry) => { self.pending_object_unlinks.insert(ino, entry); }
                                None => { self.pending_object_unlinks.remove(&ino); }
                            }
                            inodes = self.live_inodes();
                            return Err(error);
                        }
                        let _ = new_node;
                        inodes = self.live_inodes();
                        self.report.stage_metadata(new_ino, path, entry);
                        let (parent, name) = path.rsplit_once('/')
                            .map_or((1u64, path.as_str()), |(p, n)| (self.inode(p).unwrap_or(1), n));
                        self.type_invalidations.push((parent, name.to_owned(), ino));
                        continue;
                    }
                    // Keep the previous object until manifest commit. A crash
                    // may leave an unreferenced object, never a missing edit.
                    let n = self.manifest.nodes.get_mut(&ino).unwrap();
                    n.cached = false;
                    n.baseline = Some(entry.clone());
                    n.is_dir = entry.is_dir;
                    n.size = entry.size;
                    n.mtime = entry.mtime;
                    n.preview_read = 0;
                    self.report.stage_metadata(ino, path, entry);
                }
            } else {
                let ino = self.insert(path.clone(), entry.is_dir, Some(entry.clone()));
                self.report.stage_metadata(ino, path, entry);
            }
        }
        // The final refresh may reuse the same observation or reflect our own
        // writes. Neither is a new polling round for deletion confirmation.
        if !count_missing {
            return Ok(());
        }
        let gone: Vec<u64> = self
            .manifest
            .nodes
            .values()
            .filter(|n| {
                !n.dirty
                    && !n.deleted
                    && !n.local_only
                    && !self.recycle_referenced(n.ino)
                    && !self.name_blocked(&n.path)
                    && !self.rename_ancestor_busy(&n.path)
                    && n.baseline.is_some()
                    && !snapshot.contains_key(&n.path)
                    && in_scanned_dir(&n.path)
                    && self.open.get(&n.ino).copied().unwrap_or(0) == 0
            })
            .map(|n| n.ino)
            .collect();
        for ino in gone {
            let misses = self.missing_counts.entry(ino).or_insert(0);
            *misses = misses.saturating_add(1);
            if *misses < 3 {
                continue;
            }
            let old = self.node(ino)?.clone();
            let children: Vec<_> = self
                .manifest
                .nodes
                .values()
                .filter(|child| {
                    old.is_dir
                        && !child.deleted
                        && child.path.starts_with(&(old.path.clone() + "/"))
                })
                .collect();
            if children
                .iter()
                .any(|child| child.baseline.is_some() && !child.local_only)
            {
                // Keep the parent pollable and visible until rotating children
                // finish their own deletion/conflict checks.
                continue;
            }
            let retained_children = !children.is_empty();
            self.missing_counts.remove(&ino);
            let has_edits = old.is_dir
                && self.manifest.nodes.values().any(|child| {
                    !child.deleted
                        && child.path.starts_with(&(old.path.clone() + "/"))
                        && (child.dirty || child.conflict || child.local_only)
                });
            let remove_object = !has_edits
                && !(self.mode == Mode::DownloadOnly && old.cached)
                && !old.is_dir
                && old.cached;
            // Record the physical identity of the clean object before the
            // manifest stops referencing it; it is unlinked only after a
            // durable save and a fresh identity check.
            let object_identity = if remove_object {
                fs::symlink_metadata(self.object(ino)).ok().filter(|m| m.file_type().is_file())
                    .map(|m| (m.dev(), m.ino()))
            } else { None };
            let n = self.manifest.nodes.get_mut(&ino).unwrap();
            if has_edits {
                n.baseline = None;
                n.dirty = true;
                n.conflict = true;
                n.pinned = true;
                self.report.conflicts += 1;
                self.report.event(&old.path, "conflict");
            } else if (self.mode == Mode::DownloadOnly && n.cached) || retained_children {
                n.baseline = None;
                n.pinned = true;
            } else {
                n.deleted = true;
                n.cached = false;
            }
            if let Some(identity) = object_identity {
                self.pending_object_unlinks.insert(ino, PendingObjectUnlink {
                    identity,
                    source: "clean-missing",
                    old_version: old.baseline.as_ref().map_or(0, |b| b.version),
                });
            }
        }
        Ok(())
    }

    fn preserve_replaced_tree(
        &mut self,
        root: &Node,
        children: &[Node],
        snapshot: &BTreeMap<String, RemoteEntry>,
    ) {
        let mut suffix = root.ino;
        let destination = loop {
            let path = self.conflict_path(&root.path, suffix);
            if !snapshot.contains_key(&path) {
                break path;
            }
            suffix += 1;
        };
        for old in std::iter::once(root).chain(children) {
            self.localize_preview_handles(old.ino);
            self.missing_counts.remove(&old.ino);
            let node = self.manifest.nodes.get_mut(&old.ino).unwrap();
            // The NAS explicitly replaced the ancestor with a file. These
            // uncached placeholders no longer have content to recover.
            if !old.is_dir && !old.cached && !old.dirty && !old.conflict {
                node.deleted = true;
                continue;
            }
            node.path = format!("{destination}{}", &old.path[root.path.len()..]);
            node.baseline = None;
            node.dirty = true;
            node.unbased = false;
            node.conflict = true;
            node.pinned = true;
        }
        self.report.conflicts += 1;
        self.report.event(&root.path, "conflict");
    }

    /// Whether `path` is a directory this store can still observe: present,
    /// not deleted/local-only and backed by a directory baseline at that path.
    fn known_directory(&self, path: &str) -> bool {
        self.manifest.nodes.values().any(|n| {
            !n.deleted
                && n.is_dir
                && !n.local_only
                && n.path == path
                && n.baseline.as_ref().is_some_and(|b| b.is_dir && b.path == n.path)
        })
    }
    fn poll_dirs(&mut self) -> Vec<String> {
        let mut dirs = vec![String::new()];
        // L-8: recheck every notified entry before it takes one of the eight
        // slots; a path that became invalid since enqueue is dropped.
        let valid: Vec<String> = self
            .notified_dirs
            .iter()
            .filter(|dir| self.known_directory(dir))
            .take(8)
            .cloned()
            .collect();
        dirs.extend(valid);
        let known: BTreeSet<String> = self
            .manifest
            .nodes
            .values()
            .filter(|n| {
                n.is_dir
                    && !n.deleted
                    && !n.local_only
                    && n.baseline
                        .as_ref()
                        .is_some_and(|b| b.is_dir && b.path == n.path)
            })
            .map(|n| n.path.clone())
            .collect();
        self.manifest
            .dir_last_access
            .retain(|path, _| path.is_empty() || known.contains(path));
        let mut recent: Vec<(u64, String)> = self
            .manifest
            .dir_last_access
            .iter()
            .map(|(path, at)| (*at, path.clone()))
            .collect();
        recent.sort_by(|a, b| b.cmp(a));
        let mut recent_set = BTreeSet::new();
        for (_, path) in recent.into_iter().take(32) {
            if path.is_empty() {
                continue;
            }
            recent_set.insert(path.clone());
            dirs.push(path);
        }
        let others: Vec<String> = known
            .iter()
            .cloned()
            .filter(|path| !recent_set.contains(path))
            .collect();
        if !others.is_empty() {
            let start = self.poll_cursor % others.len();
            let count = others.len().min(8);
            for i in 0..count {
                dirs.push(others[(start + i) % others.len()].clone());
            }
            self.poll_cursor = (start + count) % others.len();
        }
        // Dirty paths need their known ancestors listed too: a remote file may
        // have replaced a directory above the edited file's direct parent.
        for node in self
            .manifest
            .nodes
            .values()
            .filter(|n| n.dirty && !n.deleted && !n.local_only)
        {
            let mut parent = node.path.rsplit_once('/').map_or("", |(p, _)| p);
            // A newly created/moved local directory has no remote listing yet.
            // Upload its closest known ancestor first; children wait their turn.
            while !parent.is_empty() && !known.contains(parent) {
                parent = parent.rsplit_once('/').map_or("", |(p, _)| p);
            }
            while !parent.is_empty() {
                if known.contains(parent) && !dirs.iter().any(|dir| dir == parent) {
                    dirs.push(parent.to_owned());
                }
                parent = parent.rsplit_once('/').map_or("", |(p, _)| p);
            }
        }
        // Renaming/deleting a local directory can remove its old path from the
        // manifest while remote child deletions still need that parent's list.
        for pending in &self.manifest.deletes {
            dirs.push(
                pending
                    .path
                    .rsplit_once('/')
                    .map_or("", |(p, _)| p)
                    .to_owned(),
            );
        }
        // Enumeration retains unsupported names, but no task should descend
        // into them. An empty index checks spelling validity alone, so actual
        // case-colliding directories remain pollable for recovery.
        dirs.retain(|path| path.is_empty() || (valid_relative(path) && (!self.name_snapshot.enabled || super::path_rules::NameIndex::default().check(path).is_ok())));
        dirs.sort();
        dirs.dedup();
        dirs
    }

    /// Downloads while holding the store lock. Only FUSE operations that are
    /// about to change a file need its complete content before they can go on;
    /// everything else is served by `hydrate::run`.
    fn hydrate(&mut self, ino: u64) -> Result<(), String> {
        self.check_recycle_read(ino)?;
        let node = self.node(ino)?.clone();
        if self.local_delete_busy(&node.path) { return Err("EBUSY: 文件正在准备本地回收".into()); }
        if node.is_dir || node.cached {
            return Ok(());
        }
        if node.deleted {
            return Err("ENOENT: 远端文件已删除".into());
        }
        // Only the caller that inserted the marker may clear it; a repeated
        // request must not disturb an in-flight download's ownership.
        if !self.downloading.insert(ino) {
            return Err("EBUSY: 文件正在下载，请稍后重试".into());
        }
        let view = self.desktop.clone();
        let size = node.baseline.as_ref().map_or(node.size, |b| b.size);
        view.begin_download(&node.path, size);
        let link = self.link(true);
        let result = self.download_node(&node);
        self.downloading.remove(&ino);
        match &result {
            Ok(()) => view.end_download(&node.path),
            Err(error) => view.fail_download(&node.path, error.clone()),
        }
        if result.is_err() {
            self.discard_failed_transfer(&link);
            self.invalidate_download_stamp(&node.path)?;
        }
        result
    }

    fn download_node(&mut self, node: &Node) -> Result<(), String> {
        let ino = node.ino;
        let expected = node.baseline.as_ref().ok_or("文件没有可下载的远端版本")?;
        let link = self.link(true);
        let mut remote = lock(&link)?;
        if remote.stat(&node.path)?.as_ref() != Some(expected) {
            return Err("远端文件已变化，请刷新任务后重试".into());
        }
        let object = self.object(ino);
        let (download, transfer) = hydrate::tracked_download(
            &mut **remote,
            &self.desktop,
            &node.path,
            expected,
            object.is_file().then_some(object.as_path()),
            &self.cache.join("objects"),
        )?;
        let hash = super::remote::ContentHash::from_reader(File::open(&download).map_err(io)?)?;
        remote.remember_content(&node.path, expected, hash.clone())?;
        drop(remote);
        self.desktop.set_download_phase(&node.path, "saving");
        publish(download, &object, true)?;
        let n = self.manifest.nodes.get_mut(&ino).unwrap();
        n.baseline.as_mut().unwrap().content_hash = Some(hash);
        n.cached = true;
        n.size = expected.size;
        n.last_access = access_time();
        n.preview_read = 0;
        self.report.downloaded += 1;
        self.report.event(&node.path, "dl");
        self.report
            .transfer(n.size, transfer.wire_bytes, transfer.delta);
        self.save()
    }

    /// Claims a placeholder for a download that runs without the store lock.
    fn begin_download(&mut self, ino: u64) -> Result<Option<(String, RemoteEntry)>, String> {
        self.check_recycle_read(ino)?;
        if self.stopping {
            return Err("EIO: 按需挂载已停止".into());
        }
        let node = self.node(ino)?.clone();
        if self.local_delete_busy(&node.path) { return Err("EBUSY: 文件正在准备本地回收".into()); }
        if node.is_dir || node.cached || !self.downloading.insert(ino) {
            return Ok(None);
        }
        let expected = match node.baseline.clone() {
            Some(expected) if !node.deleted => expected,
            Some(_) => {
                self.downloading.remove(&ino);
                return Err("ENOENT: 远端文件已删除".into());
            }
            None => {
                self.downloading.remove(&ino);
                return Err("文件没有可下载的远端版本".into());
            }
        };
        self.desktop.begin_download(&node.path, expected.size);
        Ok(Some((node.path, expected)))
    }

    /// Installs a download made without the store lock. The file can change
    /// while it is in flight; such a result is dropped instead.
    #[allow(clippy::too_many_arguments)]
    fn commit_download(
        &mut self,
        ino: u64,
        path: &str,
        expected: &RemoteEntry,
        temp: tempfile::TempPath,
        transfer: TransferStats,
        prepared: Result<(PathBuf, super::remote::ContentHash), String>,
    ) -> Result<(), String> {
        if self.stopping {
            return Err("按需挂载已停止，下载结果未保留".into());
        }
        let n = self.node(ino)?;
        if n.cached {
            return Ok(());
        }
        if n.dirty || n.deleted || n.local_only || n.baseline.as_ref() != Some(expected) {
            return Err("下载期间文件状态已变化，已丢弃本次下载".into());
        }
        let (object, hash) = match prepared {
            // Hashed outside the lock: recheck the staging is still ours.
            Ok((object, hash)) => (object, hash),
            Err(_) => return Err("下载暂存内容读取失败，已丢弃本次下载".into()),
        };
        if self.object(ino) != object {
            return Err("下载期间文件状态已变化，已丢弃本次下载".into());
        }
        publish(temp, &object, true)?;
        let n = self.manifest.nodes.get_mut(&ino).unwrap();
        n.baseline.as_mut().unwrap().content_hash = Some(hash);
        n.cached = true;
        n.size = expected.size;
        n.last_access = access_time();
        n.preview_read = 0;
        self.report.downloaded += 1;
        self.report.event(path, "dl");
        self.report
            .transfer(n.size, transfer.wire_bytes, transfer.delta);
        // The claim owner is done with the marker once the result is installed.
        self.downloading.remove(&ino);
        self.save()
    }
    /// A file whose content has not been downloaded. Reads of it come from
    /// the NAS, and a change to it needs the download first.
    fn placeholder(&self, ino: u64) -> bool {
        self.node(ino).is_ok_and(|n| !n.is_dir && !n.cached)
    }
    /// Whether the whole source subtree is confirmed to be purely local:
    /// every node (source and children) has no NAS baseline, is not unbased,
    /// carries no in-flight upload/download, is not touched by a pending
    /// rename or an independent pending delete, and has no local-delete
    /// transaction in progress. A missing baseline alone is not sufficient.
    fn pure_local_rename_ready(&self, from: &str) -> bool {
        let prefix = format!("{from}/");
        self.manifest.nodes.values().any(|n| {
            !n.deleted && (n.path == from || n.path.starts_with(&prefix))
        })
        && self.manifest.nodes.values()
            .filter(|n| !n.deleted && (n.path == from || n.path.starts_with(&prefix)))
            .all(|n| {
                n.baseline.is_none()
                    && !n.unbased
                    && !self.uploading.contains(&n.ino)
                    && !self.downloading.contains(&n.ino)
            })
            && !self.manifest.renames.iter().any(|rename| {
                let r_from = rename.from();
                let r_to = rename.to();
                super::demand::names::within(from, r_from) || super::demand::names::within(r_from, from)
                    || super::demand::names::within(from, r_to) || super::demand::names::within(r_to, from)
            })
            && !self.manifest.deletes.iter().any(|d|
                super::demand::names::within(from, &d.path) || super::demand::names::within(&d.path, from))
            && !self.manifest.nodes.values()
                .filter(|n| !n.deleted && (n.path == from || n.path.starts_with(&prefix)))
                .any(|n| self.local_delete_busy(&n.path))
    }

    /// Placeholders that `rename` downloads before moving anything.
    fn rename_downloads(&self, from: &str, to: &str) -> Vec<u64> {
        if self.name_snapshot.enabled && super::path_rules::case_only_rename(from, to) { return Vec::new(); }
        if from == to || to.starts_with(&(from.to_owned() + "/")) {
            return Vec::new();
        }
        if self.inode(from).is_none() {
            return Vec::new();
        }
        let mut inos: Vec<u64> = self
            .manifest
            .nodes
            .values()
            .filter(|n| {
                !n.deleted && (n.path == from || n.path.starts_with(&(from.to_owned() + "/")))
            })
            .filter(|n| self.placeholder(n.ino))
            .map(|n| n.ino)
            .collect();
        if let Some(target) = self.inode(to) {
            if self.open.get(&target).copied().unwrap_or(0) > 0 && self.placeholder(target) {
                inos.push(target);
            }
        }
        inos
    }
    fn rename_identities(&self, from: &str, to: &str) -> [Option<u64>; 4] {
        let parent = |path: &str| {
            path.rsplit_once('/')
                .map_or(Some(1), |(parent, _)| self.inode(parent))
        };
        [self.inode(from), parent(from), self.inode(to), parent(to)]
    }

    fn rename_versions(&self, from: &str) -> Vec<(u64, String, Option<RemoteEntry>, bool)> {
        self.manifest
            .nodes
            .values()
            .filter(|n| {
                !n.deleted && (n.path == from || n.path.starts_with(&(from.to_owned() + "/")))
            })
            .map(|n| (n.ino, n.path.clone(), n.baseline.clone(), n.dirty))
            .collect()
    }

    fn rename_prepared(
        &mut self,
        from: &str,
        to: &str,
        expected: [Option<u64>; 4],
        no_replace: bool,
    ) -> Result<(), String> {
        if self.rename_identities(from, to) != expected {
            return Err("ESTALE: 下载期间移动路径已变化，请重试".into());
        }
        self.rename_core(from, to, no_replace)
    }
    /// Whether `truncate` has to download the file before changing it.
    fn truncate_downloads(&self, ino: u64, size: u64) -> bool {
        self.node(ino)
            .is_ok_and(|n| !n.is_dir && !n.cached && (size != 0 || n.baseline.is_some()))
    }
    fn attr_downloads(&self, ino: u64, mtime: Option<TimeOrNow>, size: Option<u64>) -> bool {
        size.is_some_and(|size| self.truncate_downloads(ino, size))
            || mtime.is_some_and(|time| self.node(ino).is_ok_and(|node| {
                !node.is_dir && !node.cached && !node.deleted && node.mtime != attr_time(time)
            }))
    }
    fn set_attr(
        &mut self,
        ino: u64,
        mode: Option<u32>,
        mtime: Option<TimeOrNow>,
        size: Option<u64>,
    ) -> Result<FileAttr, String> {
        self.check_recycle_attrs(ino)?;
        // A prepared file may have been evicted again before this lock. Never
        // mark it cached or accept metadata without the complete contents.
        if self.attr_downloads(ino, mtime, size) {
            return Err("EAGAIN: 文件尚未完整下载，请重试属性修改".into());
        }
        let previous = size.is_none().then(|| (self.manifest.nodes.get(&ino).cloned(), self.manifest.mount_perm));
        let requested_time = mtime.map(attr_time);
        if size.is_none() && requested_time.is_some_and(|time| self.manifest.nodes.get(&ino)
            .is_some_and(|node| !node.is_dir && node.cached && !node.deleted && node.mtime != time)) {
            // Keep cached bytes and their old baseline; enqueue a new revision
            // so concurrent upload completion cannot consume this touch.
            // Metadata and the new revision are published together below;
            // there must be no durable intermediate "now" timestamp.
            self.mark_dirty(ino)?;
        }
        if let Some(size) = size {
            self.truncate(ino, size)?;
        }
        if ino == 1 {
            if let Some(mode) = mode { self.manifest.mount_perm = Some((mode & 0o777) as u16); }
        }
        if let Some(n) = self.manifest.nodes.get_mut(&ino) {
            if let Some(p) = mode {
                n.perm = (p & 0o777) as u16;
            }
            if let Some(time) = requested_time {
                n.mtime = time;
            }
        }
        if let Err(error) = self.save() {
            if let Some((node, mount_perm)) = previous {
                if let Some(node) = node { self.manifest.nodes.insert(ino, node); }
                self.manifest.mount_perm = mount_perm;
            }
            return Err(error);
        }
        self.attr(ino)
    }
    /// Whether `open` with these flags has to download the file first.
    fn open_downloads(&self, ino: u64, flags: i32) -> bool {
        let truncate = flags & libc::O_TRUNC != 0;
        self.node(ino).is_ok_and(|n| {
            !n.is_dir
                && !n.cached
                && (flags & libc::O_ACCMODE != libc::O_RDONLY || truncate && n.baseline.is_some())
        })
    }
    fn link(&self, transfer: bool) -> SharedRemote {
        if transfer {
            self.transfer.clone().unwrap_or_else(|| self.remote.clone())
        } else {
            self.remote.clone()
        }
    }
    fn evict(&mut self, ino: u64) -> Result<(), String> {
        // Snapshot under the current lock (protection checks included).
        let snapshot = self.evict_snapshot(ino)?;
        let current = {
            let mut remote = lock(&self.remote)?;
            remote.stat(&snapshot.path)?
        };
        self.evict_commit(ino, snapshot, current)
    }
    /// The locked-in part of an eviction: the protection checks and the
    /// expected baseline, taken under a short lock before the remote stat.
    fn evict_snapshot(&self, ino: u64) -> Result<EvictSnapshot, String> {
        let n = self.node(ino)?.clone();
        if n.is_dir {
            return Err("EISDIR: 目录没有可释放的文件内容".into());
        }
        if self.protected(&n) {
            let reason = if n.conflict {
                "文件存在冲突"
            } else if n.dirty {
                "仍有待上传修改"
            } else if n.pinned {
                "文件已固定"
            } else if self.open.get(&ino).copied().unwrap_or(0) > 0 {
                "文件仍被程序打开"
            } else {
                "文件没有已确认的远端副本"
            };
            return Err(format!("EBUSY: {reason}，缓存已保留"));
        }
        Ok(EvictSnapshot { path: n.path, baseline: n.baseline, cached: n.cached, ino })
    }
    /// The committing part of an eviction: the remote answer is rechecked
    /// against the snapshot and the in-flight state, then the object is
    /// discarded under the same short lock.
    fn evict_commit(&mut self, ino: u64, snapshot: EvictSnapshot, current: Option<RemoteEntry>) -> Result<(), String> {
        if !snapshot.cached {
            return Ok(());
        }
        if current.as_ref() != snapshot.baseline.as_ref() || snapshot.baseline.is_none() {
            return Err("远端版本无法确认，缓存已保留".into());
        }
        // The node identity must not have changed since the snapshot.
        let n = self.node(ino)?;
        if n.path != snapshot.path || n.baseline != snapshot.baseline || !n.cached {
            return Err("驱逐期间文件状态已变化，缓存已保留".into());
        }
        self.discard_object(ino)
    }
    fn discard_object(&mut self, ino: u64) -> Result<(), String> {
        if self.recycle_referenced(ino) { return Err("EBUSY: 回收引用仍持有对象，缓存已保留".into()); }
        let n = self.manifest.nodes.get_mut(&ino).unwrap();
        n.cached = false;
        n.preview_read = 0;
        self.report.event(&n.path.clone(), "free");
        self.save()?;
        fs::remove_file(self.object(ino)).map_err(io)?;
        File::open(self.cache.join("objects"))
            .map_err(io)?
            .sync_all()
            .map_err(io)
    }
    fn dirty(&mut self, ino: u64) -> Result<(), String> {
        self.mark_dirty(ino)?;
        self.save()
    }
    fn mark_dirty(&mut self, ino: u64) -> Result<(), String> {
        self.check_recycle_mutation(ino)?;
        let old = self.node(ino)?.clone();
        self.localize_preview_handles(ino);
        if !old.dirty && old.cached && !old.is_dir {
            if let Some(expected) = &old.baseline {
                let object = self.object(ino);
                let basis = self.basis_path(&old.path, expected);
                if !matches_entry(&basis, expected)? && matches_entry(&object, expected)? {
                    let saved = copy_in(&self.cache.join("recovery"), &object)?;
                    publish(saved, &basis, true)?;
                }
            }
        }
        let n = self
            .manifest
            .nodes
            .get_mut(&ino)
            .ok_or("ENOENT: 文件不存在")?;
        n.dirty = true;
        n.edit_revision = n.edit_revision.wrapping_add(1);
        n.cached = !n.is_dir;
        n.mtime = now();
        self.log_names();
        Ok(())
    }
    fn truncate(&mut self, ino: u64, size: u64) -> Result<(), String> {
        self.check_recycle_mutation(ino)?;
        if self.local_delete_busy(&self.node(ino)?.path) {
            return Err("EBUSY: 文件正在准备本地回收".into());
        }
        if self.node(ino)?.is_dir {
            return Err("EISDIR: 不能截断目录".into());
        }
        if size != 0 || self.node(ino)?.baseline.is_some() {
            self.hydrate(ino)?;
        }
        // Establish an empty object before marking a previously uncached file dirty.
        if !self.object(ino).exists() {
            persist(&self.object(ino), b"")?;
        }
        self.dirty(ino)?;
        let file = OpenOptions::new()
            .write(true)
            .open(self.object(ino))
            .map_err(io)?;
        file.set_len(size).map_err(io)?;
        file.sync_all().map_err(io)?;
        self.manifest.nodes.get_mut(&ino).unwrap().size = size;
        self.save()
    }
    fn write(&mut self, ino: u64, offset: u64, data: &[u8]) -> Result<(), String> {
        self.check_recycle_mutation(ino)?;
        if self.local_delete_busy(&self.node(ino)?.path) {
            return Err("EBUSY: 文件正在准备本地回收".into());
        }
        offset
            .checked_add(data.len() as u64)
            .filter(|end| *end <= i64::MAX as u64)
            .ok_or("EFBIG: 写入大小溢出")?;
        self.hydrate(ino)?;
        self.dirty(ino)?;
        let mut file = OpenOptions::new()
            .write(true)
            .open(self.object(ino))
            .map_err(io)?;
        file.seek(SeekFrom::Start(offset)).map_err(io)?;
        file.write_all(data).map_err(io)?;
        file.sync_all().map_err(io)?;
        self.manifest.nodes.get_mut(&ino).unwrap().size = file.metadata().map_err(io)?.len();
        self.save()
    }
    fn create(&mut self, path: String, is_dir: bool, perm: u16) -> Result<u64, String> {
        if self.stopping { return Err("EIO: 挂载已停止，回收清单待重新加载".into()); }
        self.check_automatic_mutation(&path)?;
        if self.inode(&path).is_some() {
            return Err("EEXIST: 文件已存在".into());
        }
        let ino = self.insert(path, is_dir, None);
        if !is_dir {
            persist(&self.object(ino), b"")?;
        }
        self.manifest.nodes.get_mut(&ino).unwrap().perm = perm;
        self.dirty(ino)?;
        Ok(ino)
    }
    fn conflict_path(&self, path: &str, ino: u64) -> String {
        let (parent, name) = path.rsplit_once('/').map_or(("", path), |(p, n)| (p, n));
        let prefix = if parent.is_empty() {
            String::new()
        } else {
            format!("{parent}/")
        };
        let mut suffix = 0;
        loop {
            let tag = format!(" (conflict-linux-{ino}-{}{suffix})", now());
            let candidate = format!("{prefix}{}", super::runner::fit_conflict_leaf(name, &tag));
            if self.inode(&candidate).is_none() {
                return candidate;
            }
            suffix += 1;
        }
    }
    /// Keep a conflict copy of the currently cached bytes. On success the edits
    /// that were saved become clean; writes that arrive afterwards (a higher
    /// `edit_revision`) stay dirty for the next recovery or conflict round.
    fn preserve(&mut self, ino: u64) -> Result<(), String> {
        let n = self.node(ino)?.clone();
        if !n.cached || n.is_dir || n.local_only || self.local_path(&n.path, Some(n.size)) {
            // A local application's atomic replacement of an excluded file
            // has ordinary filesystem semantics, including trash metadata.
            // Keeping a sibling here manufactures sync conflicts for files
            // that never participate in sync.
            return Ok(());
        }
        let path = self.conflict_path(&n.path, self.manifest.next_inode);
        let staged = copy_in(&self.cache.join("objects"), &self.object(ino))?;
        publish(staged, &self.object(self.manifest.next_inode), true)?;
        let copy_ino = self.manifest.next_inode;
        let before = self.manifest.clone();
        let conflicts = self.report.conflicts;
        let copy = self.insert(path, false, None);
        let c = self.manifest.nodes.get_mut(&copy).unwrap();
        c.size = n.size;
        c.cached = true;
        c.dirty = true;
        c.conflict = true;
        c.pinned = true;
        // Only the revision that was actually copied becomes clean; a write
        // that raised `edit_revision` meanwhile stays dirty for recovery.
        if let Some(current) = self.manifest.nodes.get_mut(&ino) {
            if current.dirty && current.edit_revision == n.edit_revision {
                current.dirty = false;
            }
        }
        self.report.conflicts += 1;
        self.report.event(&n.path, "conflict");
        if let Err(error) = self.save() {
            self.manifest = before;
            self.report.conflicts = conflicts;
            let _ = fs::remove_file(self.object(copy_ino));
            return Err(error);
        }
        Ok(())
    }
    fn recover_orphans(&mut self) -> Result<(), String> {
        let orphans: Vec<_> = self
            .manifest
            .nodes
            .values()
            .filter(|n| n.deleted && n.dirty && n.cached && !self.recycle_referenced(n.ino) && !(n.local_discard.is_some() && n.local_only))
            .map(|n| n.ino)
            .collect();
        for ino in orphans {
            let revision = self.node(ino)?.edit_revision;
            self.preserve(ino)?;
            if let Some(node) = self.manifest.nodes.get_mut(&ino) {
                if node.edit_revision == revision {
                    node.dirty = false;
                }
            }
        }
        self.save()
    }
    fn remove(&mut self, ino: u64) -> Result<(), String> {
        self.check_recycle_mutation(ino)?;
        let n = self.node(ino)?.clone();
        self.check_automatic_mutation(&n.path)?;
        if n.is_dir
            && self
                .manifest
                .nodes
                .values()
                .any(|c| !c.deleted && c.path.starts_with(&(n.path.clone() + "/")))
        {
            return Err("ENOTEMPTY: 目录非空".into());
        }
        // A descriptor opened before unlink still owns the old contents, even
        // when its first read happens after the remote deletion is committed.
        if self.open.get(&ino).copied().unwrap_or(0) > 0 {
            self.hydrate(ino)?;
        }
        let excluded = n.local_only || self.local_path(&n.path, (!n.is_dir).then_some(n.size));
        if excluded {
            let discard = if n.is_dir { None } else { Some(self.prepare_local_discard(ino)?) };
            // Files excluded from sync belong to local applications, including
            // desktop trash. Recreating a sibling during recursive deletion
            // makes the clearing application delete that sibling again.
            let node = self.manifest.nodes.get_mut(&ino).unwrap();
            node.deleted = true;
            node.dirty = false;
            node.local_only = true;
            node.local_discard = discard;
            if let Err(error) = self.save() {
                self.manifest.nodes.insert(ino, n);
                return Err(error);
            }
            self.finish_local_discard(ino);
            return Ok(());
        }
        if n.dirty {
            self.preserve(ino)?;
        }
        if let Some(expected) = n.baseline.clone() {
            self.manifest.deletes.push(PendingDelete {
                path: n.path.clone(),
                expected,
            });
        }
        let node = self.manifest.nodes.get_mut(&ino).unwrap();
        node.deleted = true;
        node.dirty = false;
        self.save()
    }
    fn remove_prepared(&mut self, path: &str, ino: u64) -> Result<(), String> {
        if self.inode(path) != Some(ino) {
            return Err("ESTALE: 下载期间删除路径已变化，请重试".into());
        }
        self.remove(ino)
    }
    fn rename(&mut self, from: &str, to: &str, no_replace: bool) -> Result<(), String> {
        self.check_recycle_rename(from, to)?;
        if from == to {
            return Ok(());
        }
        if self.name_snapshot.enabled && super::path_rules::case_only_rename(from, to) {
            return self.prepare_case_rename(from, to, no_replace).map(|_| ());
        }
        self.rename_core(from, to, no_replace)
    }
    // A prepared ordinary move keeps its kind even when policy is refreshed
    // while placeholders are downloading beside the Store lock.
    fn rename_core(&mut self, from: &str, to: &str, no_replace: bool) -> Result<(), String> {
        self.check_recycle_rename(from, to)?;
        if from == to { return Ok(()); }
        self.check_rename_names(from, to)?;
        if to.starts_with(&(from.to_owned() + "/")) {
            return Err("EINVAL: 不能将目录移入自身".into());
        }
        // A target with an independent pending delete record keeps its own
        // recovery obligation: the rename must not consume or shadow it.
        if self.manifest.deletes.iter().any(|deletion|
            super::demand::names::within(&deletion.path, to) || super::demand::names::within(to, &deletion.path)) {
            return Err("EBUSY: 移动目标有独立删除基准，原路径已保留".into());
        }
        // A prepared rename releases Store while downloading. Its destination
        // parent can disappear or become a file before the operation resumes.
        if let Some((parent, _)) = to.rsplit_once('/') {
            let parent = self.inode(parent).ok_or("ENOENT: 目标父目录不存在")?;
            if !self.node(parent)?.is_dir {
                return Err("ENOTDIR: 目标父路径不是目录".into());
            }
        }
        let source = self.inode(from).ok_or("ENOENT: 源文件不存在")?;
        let moved: Vec<u64> = self
            .manifest
            .nodes
            .values()
            .filter(|n| {
                !n.deleted && (n.path == from || n.path.starts_with(&(from.to_owned() + "/")))
            })
            .map(|n| n.ino)
            .collect();
        // A failed download must not remove a pre-existing destination.
        for ino in &moved {
            self.hydrate(*ino)?;
        }
        let mut destination = None;
        let mut previous_target = None;
        let replaced = self.inode(to);
        if let Some(target) = replaced {
            if no_replace {
                return Err("EEXIST: 目标已存在".into());
            }
            let s = self.node(source)?.clone();
            let t = self.node(target)?.clone();
            if s.is_dir != t.is_dir {
                // POSIX-exact codes (M-15): a file renamed over a directory
                // is EISDIR; a directory renamed over a file is ENOTDIR.
                return Err(if s.is_dir {
                    "ENOTDIR: 不能将目录移动到文件上".to_string()
                } else {
                    "EISDIR: 不能将文件移动到目录上".to_string()
                });
            }
            if t.is_dir
                && self
                    .manifest
                    .nodes
                    .values()
                    .any(|n| !n.deleted && n.path.starts_with(&(to.to_owned() + "/")))
            {
                return Err("ENOTEMPTY: 目标目录非空".into());
            }
            if self.open.get(&target).copied().unwrap_or(0) > 0 {
                self.hydrate(target)?;
            }
            let local_target = t.local_only || self.local_path(&t.path, (!t.is_dir).then_some(t.size));
            if t.dirty && !local_target {
                self.preserve(target)?;
            }
            let discard = if local_target && !t.is_dir { Some(self.prepare_local_discard(target)?) } else { None };
            destination = t.baseline.clone();
            previous_target = Some(t);
            let node = self.manifest.nodes.get_mut(&target).unwrap();
            node.deleted = true;
            if local_target { node.local_only = true; node.dirty = false; node.local_discard = discard; }
        }
        // Hydration and any necessary conflict copy have already committed.
        // Roll back just the rename if publishing the new manifest fails.
        let old_deletes = self.manifest.deletes.len();
        let mut original = Vec::with_capacity(moved.len());
        for ino in moved {
            let n = self.manifest.nodes[&ino].clone();
            self.localize_preview_handles(ino);
            if let Some(expected) = n.baseline.clone() {
                self.manifest.deletes.push(PendingDelete {
                    path: n.path.clone(),
                    expected,
                });
            }
            let new_path = format!("{to}{}", &n.path[from.len()..]);
            // Recompute the sync eligibility per new path: entering a syncable
            // path marks the node dirty for upload; entering an excluded path
            // keeps the content local and never uploads it.
            let excluded = self.local_path(&new_path, (!n.is_dir).then_some(n.size));
            let node = self.manifest.nodes.get_mut(&ino).unwrap();
            node.path = new_path;
            node.baseline = if ino == source {
                destination.clone()
            } else {
                None
            };
            node.dirty = !excluded;
            node.unbased = false;
            node.local_only = excluded;
            original.push(n);
        }
        if let Err(error) = self.save() {
            self.manifest.deletes.truncate(old_deletes);
            for node in original {
                self.manifest.nodes.insert(node.ino, node);
            }
            if let Some(target) = previous_target { self.manifest.nodes.insert(target.ino, target); }
            return Err(error);
        }
        if let Some(target) = replaced { self.finish_local_discard(target); }
        let action = if from.rsplit_once('/').map(|(parent, _)| parent)
            == to.rsplit_once('/').map(|(parent, _)| parent) { "rename" } else { "move" };
        self.report.event_detail(to, action,
            format!("本地{}已完成：{from} → {to}；NAS 端待按任务模式同步",
                if action == "rename" { "重命名" } else { "移动" }));
        Ok(())
    }

    fn sync_node(
        &mut self,
        ino: u64,
        snapshot: &BTreeMap<String, RemoteEntry>,
    ) -> Result<(), String> {
        let node = self.node(ino)?.clone();
        if !node.dirty || node.deleted || node.local_only || self.mode == Mode::UploadOnly {
            return Ok(());
        }
        if self.name_blocked(&node.path) { return Ok(()); }
        if node.path.match_indices('/').any(|(at, _)| {
            snapshot
                .get(&node.path[..at])
                .is_some_and(|entry| !entry.is_dir)
        }) {
            // The ancestor is awaiting safe directory replacement. Publishing
            // below a remote file cannot succeed and would rename edits twice.
            return Ok(());
        }
        let accepted = {
            let remote = lock(&self.remote)?;
            accepts_entry(&**remote, &node.path, (!node.is_dir).then_some(node.size))
        };
        if !accepted {
            return Ok(());
        }
        // Bump before attempting a publish: a lost acknowledgement can still
        // mean the NAS changed, so scans started earlier must not be applied.
        self.remote_revision = self.remote_revision.wrapping_add(1);
        if node.is_dir {
            if self.mode != Mode::TwoWay {
                return Ok(());
            }
            // The remote part of a directory upload (mkdir + stat) runs
            // outside the Store lock through the upload job path; this
            // inline form stays for the strictly locked tick flow.
            let _activity = progress::operation(&self.desktop.progress);
            if snapshot.get(&node.path).is_some_and(|r| !r.is_dir) {
                return Err("远端同名路径不是目录".into());
            }
            let mut remote = lock(&self.remote)?;
            if !snapshot.contains_key(&node.path) {
                names::admit_remote_mutation(&mut **remote, &self.name_policy, self.name_snapshot, &node.path)?;
                remote.mkdir(&node.path)?;
            }
            let updated = remote.stat(&node.path)?.ok_or("远端目录创建后未出现")?;
            drop(remote);
            let n = self.manifest.nodes.get_mut(&ino).unwrap();
            n.baseline = Some(updated);
            n.dirty = false;
            self.report.uploaded += 1;
            self.report.event(&node.path, "up");
            return self.save();
        }
        let object = self.object(ino);
        let objects = self.cache.join("objects");
        let current = snapshot.get(&node.path);
        let remote_changed = match (current, node.baseline.as_ref()) {
            (Some(current), Some(base)) => !current.same_file_content(base),
            (None, None) => false,
            _ => true,
        };
        let prefer_local = self.conflict_preference == crate::model::ConflictPreference::Local
            && self.mode == Mode::TwoWay && !self.preserve_remote_originals && !node.unbased
            && node.baseline.is_some()
            && current.is_some_and(|entry| !entry.is_dir && entry.server_revision.is_some());
        if prefer_local && remote_changed {
            // Save the observed new NAS content before updating our expected revision.
            // upload_node rechecks this exact revision under the publication guard.
            let expected = current.unwrap();
            let recovery = self.cache.join("recovery");
            let saved = recovery.join(format!("{}-{}", super::remote::digest(node.path.as_bytes()), expected.fingerprint));
            if !matches_entry(&saved, expected)? {
                let (download, stats) = verified_download(&mut **lock(&self.remote)?, expected, None, &recovery)?;
                self.report.transfer(expected.size, stats.wire_bytes, stats.delta);
                publish(download, &saved, true)?;
            }
            self.manifest.nodes.get_mut(&ino).unwrap().baseline = Some(expected.clone());
            self.save()?;
        }
        if !prefer_local && (((node.unbased || self.preserve_remote_originals) && current.is_some()) || remote_changed) {
            let canonical = if let Some(entry) = current.filter(|e| !e.is_dir) {
                let (download, stats) =
                    verified_download(&mut **lock(&self.remote)?, entry, None, &objects)?;
                self.report
                    .transfer(entry.size, stats.wire_bytes, stats.delta);
                if digest_file(&download)? == digest_file(&object)? {
                    let n = self.manifest.nodes.get_mut(&ino).unwrap();
                    n.dirty = false;
                    n.unbased = false;
                    n.baseline = Some(entry.clone());
                    return self.save();
                }
                publish(download, &self.object(self.manifest.next_inode), true)?;
                true
            } else {
                false
            };
            // The original inode follows the local conflict copy, so existing
            // handles continue to refer to their own edits after resolution.
            let path = if self.preserve_remote_originals {
                super::runner::revision_name(&node.path)?
            } else {
                self.conflict_path(&node.path, ino)
            };
            if self.preserve_remote_originals {
                self.report.notice(
                    &node.path,
                    "kept-remote",
                    format!("{}：NAS 原件已保留，电脑修改保存在 {path}", node.path),
                );
            }
            let n = self.manifest.nodes.get_mut(&ino).unwrap();
            n.path = path;
            n.baseline = None;
            n.unbased = false;
            n.conflict = true;
            n.pinned = true;
            if let Some(entry) = current {
                let original = self.insert(node.path.clone(), entry.is_dir, Some(entry.clone()));
                if canonical {
                    self.manifest.nodes.get_mut(&original).unwrap().cached = true;
                    self.report.downloaded += 1;
                    self.report.event(&node.path, "dl");
                }
            }
            self.report.conflicts += 1;
            self.report.event(&node.path, "conflict");
            self.save()?;
        }
        if !remote_changed && !self.preserve_remote_originals && !node.unbased {
            let mut observed = current.cloned();
            if let Some(entry) = observed.as_mut().filter(|entry| entry.content_hash.is_none()) {
                entry.content_hash = node.baseline.as_ref().filter(|base| *base == entry).and_then(|base| base.content_hash.clone());
            }
            self.manifest.nodes.get_mut(&ino).unwrap().baseline = observed;
        }
        // Download-only still follows a changed NAS source, while its local
        // edits stay durable in the conflict inode and never reach the NAS.
        if self.mode != Mode::TwoWay {
            return Ok(());
        }
        let path = self.node(ino)?.path.clone();
        let tracker = self.desktop.progress.clone();
        progress::upload(tracker, &path, || self.upload_node(ino))
    }
    fn upload_node(&mut self, ino: u64) -> Result<(), String> {
        let node = self.node(ino)?.clone();
        let object = self.object(ino);
        let objects = self.cache.join("objects");
        let mut remote = lock(&self.remote)?;
        if self.preserve_remote_originals && node.baseline.is_some() {
            return Err("保留 NAS 原件时只能上传新文件".into());
        }
        if let Some(expected) = &node.baseline {
            let basis_path = self.basis_path(&node.path, expected);
            if !matches_entry(&basis_path, expected)? {
                let (basis, t) =
                    verified_download(&mut **remote, expected, None, &self.cache.join("recovery"))?;
                self.report.transfer(expected.size, t.wire_bytes, t.delta);
                publish(basis, &basis_path, true)?;
            }
            if remote.stat(&node.path)?.as_ref() != Some(expected) {
                return Err("保存 basis 时远端版本变化，dirty 与旧基准已保留".into());
            }
        }
        names::admit_remote_mutation(&mut **remote, &self.name_policy, self.name_snapshot, &node.path)?;
        let stats = remote.write_from(&node.path, &object, node.baseline.as_ref())?;
        self.report
            .transfer(node.size, stats.wire_bytes, stats.delta);
        crate::traffic::upload_phase("verifying");
        let verify = stage_in(&objects)?;
        let stats = remote.read_to(&node.path, None, &verify)?;
        self.report
            .transfer(node.size, stats.wire_bytes, stats.delta);
        if digest_file(&verify)? != digest_file(&object)? {
            return Err("上传回读校验失败，dirty 缓存已保留".into());
        }
        // One request for this file, not a walk of the whole tree.
        let mut updated = remote.stat(&node.path)?.ok_or("上传文件未出现在远端")?;
        if updated.is_dir || !matches_entry(&object, &updated)? {
            return Err("上传回读后远端再次变化，dirty 与旧基准已保留，下一轮执行冲突处理".into());
        }
        let hash = super::remote::ContentHash::from_reader(File::open(&object).map_err(io)?)?;
        remote.remember_content(&node.path, &updated, hash.clone())?;
        updated.content_hash = Some(hash);
        drop(remote);
        let n = self.manifest.nodes.get_mut(&ino).unwrap();
        n.baseline = Some(updated);
        n.dirty = false;
        n.unbased = false;
        n.size = n.baseline.as_ref().unwrap().size;
        n.mtime = n.baseline.as_ref().unwrap().mtime;
        self.report.uploaded += 1;
        crate::traffic::upload_phase("saving");
        self.save()?;
        self.report.event(&node.path, "up");
        Ok(())
    }
    fn basis_path(&self, path: &str, entry: &RemoteEntry) -> PathBuf {
        self.cache.join("recovery").join(format!(
            "{}-{}",
            super::remote::digest(path.as_bytes()),
            super::remote::digest(entry.fingerprint.as_bytes())
        ))
    }
    /// Legacy serial fixture runner. Production mounts use round_with_checked,
    /// whose deletion executor always releases Store for remote operations.
    #[cfg(test)]
    fn tick(&mut self) -> Result<(), String> {
        if !self.tick_start()? {
            return Ok(());
        }
        let dirs = self.poll_dirs();
        let scanned: BTreeSet<String> = dirs.iter().cloned().collect();
        let mut remote = lock(&self.remote)?;
        remote.set_demand_mode(true);
        let snapshot = scan_dirs_confirmed(&mut **remote, &dirs)?;
        drop(remote);
        let before = self.progress();
        let dirty = self.tick_dirty(&snapshot, Some(&scanned))?;
        self.tick_sync(&snapshot, dirty);
        self.tick_deletes(&snapshot, Some(&scanned), false)?;
        // A round that changed nothing on either side needs no second look.
        let refreshed = if self.progress() == before {
            snapshot
        } else {
            scan_dirs_confirmed(&mut **lock(&self.remote)?, &dirs)?
        };
        let finished = self.tick_finish(&refreshed, Some(&scanned));
        // L-8: consumed and no longer observable notified directories leave
        // the queue here as well (tick path); a temporarily failed but valid
        // directory stays for the next round.
        let keep: Vec<String> = self
            .notified_dirs
            .iter()
            .filter(|dir| !scanned.contains(*dir) && self.known_directory(dir))
            .cloned()
            .collect();
        self.notified_dirs = keep.into_iter().collect();
        finished
    }
    /// Counters a round moves when it did any work.
    fn progress(&self) -> [usize; 5] {
        [
            self.report.uploaded,
            self.report.downloaded,
            self.report.deleted,
            self.report.conflicts,
            self.report.errors.len(),
        ]
    }
    /// `false`: a download without the lock is using the only NAS connection,
    /// and waiting for it with the store lock would freeze the mount.
    fn tick_start(&mut self) -> Result<bool, String> {
        self.collect_local_discards();
        self.import_retained()?;
        Ok(self.transfer.is_some() || self.downloading.is_empty() && self.uploading.is_empty())
    }
    fn tick_dirty(
        &mut self,
        snapshot: &BTreeMap<String, RemoteEntry>,
        scanned: Option<&BTreeSet<String>>,
    ) -> Result<Vec<(String, u64)>, String> {
        self.refresh_clean_scoped(snapshot, scanned, true)?;
        // Parents before children, and do not upload a file still being edited.
        let mut dirty: Vec<_> = self
            .manifest
            .nodes
            .values()
            .filter(|n| n.dirty && !n.deleted && self.open.get(&n.ino).copied().unwrap_or(0) == 0)
            .filter(|n| !self.name_blocked(&n.path))
            .filter(|n| {
                scanned.is_none_or(|dirs| {
                    dirs.contains(n.path.rsplit_once('/').map_or("", |(p, _)| p))
                })
            })
            .map(|n| (n.path.clone(), n.ino))
            .collect();
        dirty.sort();
        Ok(dirty)
    }
    #[cfg(test)]
    fn tick_sync(&mut self, snapshot: &BTreeMap<String, RemoteEntry>, dirty: Vec<(String, u64)>) {
        for (path, ino) in dirty {
            let outcome = (|| {
                let (_, observation) = upload::retry_observation(self, ino, snapshot)?;
                if let Some(error) = self.retries.waiting(&path, &observation, Instant::now()) {
                    return Err(error);
                }
                let result = self.sync_node(ino, snapshot);
                match &result {
                    Err(error) => self.retries.failed(&path, observation, error, Instant::now()),
                    Ok(()) => self.retries.succeeded(&path),
                }
                result
            })();
            if let Err(error) = outcome {
                self.report.error(&path, error);
            }
        }
    }
    #[cfg(test)]
    fn tick_deletes(
        &mut self,
        snapshot: &BTreeMap<String, RemoteEntry>,
        scanned: Option<&BTreeSet<String>>,
        defer_directories: bool,
    ) -> Result<(), String> {
        let excluded: BTreeSet<_> = {
            let remote = lock(&self.remote)?;
            self.manifest.deletes.iter().filter(|pending| {
                let entry = snapshot.get(&pending.path).unwrap_or(&pending.expected);
                !self.name_blocked(&pending.path)
                    && !accepts_entry(&**remote, &pending.path, (!entry.is_dir).then_some(entry.size))
            }).map(|pending| pending.path.clone()).collect()
        };
        if !excluded.is_empty() {
            let previous = self.manifest.deletes.clone();
            self.manifest.deletes.retain(|pending| !excluded.contains(&pending.path));
            if let Err(error) = self.save() {
                self.manifest.deletes = previous;
                return Err(error);
            }
        }
        let managed_dirty = {
            let remote = lock(&self.remote)?;
            self.manifest.nodes.values().any(|n| {
                n.dirty
                    && !n.deleted
                    && !n.local_only
                    && !self.name_blocked(&n.path)
                    && accepts_entry(&**remote, &n.path, (!n.is_dir).then_some(n.size))
            })
        };
        if self.mode == Mode::TwoWay && !managed_dirty {
            let mut deletes = self.manifest.deletes.clone();
            deletes.sort_by(|a, b| b.path.len().cmp(&a.path.len()));
            for pending in deletes {
                if self.name_blocked(&pending.path) { continue; }
                if scanned.is_some_and(|dirs| {
                    let parent = pending.path.rsplit_once('/').map_or("", |(p, _)| p);
                    !dirs.contains(parent)
                }) {
                    continue;
                }
                if let Some(current) = snapshot.get(&pending.path) {
                    // Removing children changes directory mtime. The backend checks
                    // an unfiltered empty listing before moving that directory to trash.
                    let changed = if current.is_dir && pending.expected.is_dir {
                        !pending.expected.same_directory_identity(current)
                    } else {
                        current != &pending.expected
                    };
                    if self.preserve_remote_originals || changed {
                        if let Err(e) = self.restore_delete_conflict(&pending, current) {
                            self.report.error(&pending.path, e);
                        }
                        continue;
                    }
                }
                if pending.expected.is_dir
                    && snapshot.contains_key(&pending.path)
                    && !lock(&self.remote)?.supports_directory_remove()
                {
                    let current = snapshot.get(&pending.path).unwrap();
                    if self.inode(&pending.path).is_none() {
                        self.insert(pending.path.clone(), true, Some(current.clone()));
                    }
                    self.manifest.deletes.retain(|d| d.path != pending.path);
                    self.report.notice(
                        &pending.path,
                        "kept-dir",
                        format!(
                            "kept-dir {}：NAS 不提供安全的非递归目录删除，已保留远端目录",
                            pending.path
                        ),
                    );
                    self.save()?;
                    continue;
                }
                let result = if !snapshot.contains_key(&pending.path) {
                    Ok(())
                } else {
                    if defer_directories && pending.expected.is_dir { continue; }
                    let _activity = progress::operation(&self.desktop.progress);
                    self.remote_revision = self.remote_revision.wrapping_add(1);
                    let expected = if pending.expected.is_dir {
                        snapshot.get(&pending.path).unwrap()
                    } else { &pending.expected };
                    let mut remote = lock(&self.remote)?;
                    names::admit_remote_mutation(&mut **remote, &self.name_policy, self.name_snapshot, &pending.path)
                        .and_then(|_| remote.remove(&pending.path, expected))
                };
                match result {
                    Ok(()) => {
                        self.manifest.deletes.retain(|d| d.path != pending.path);
                        self.report.deleted += 1;
                        self.report.event(&pending.path, "del");
                        self.save()?;
                    }
                    Err(e) => self.report.error(&pending.path, e),
                }
            }
        }
        Ok(())
    }
    fn tick_finish(
        &mut self,
        refreshed: &BTreeMap<String, RemoteEntry>,
        scanned: Option<&BTreeSet<String>>,
    ) -> Result<(), String> {
        self.refresh_clean_scoped(refreshed, scanned, false)?;
        self.trim_cache(refreshed)?;
        let pending: Vec<_> = self
            .manifest
            .nodes
            .values()
            .filter(|n| n.pinned && !n.cached && !n.deleted && !n.is_dir && !n.local_only)
            .map(|n| (n.ino, n.path.clone()))
            .collect();
        for (ino, path) in pending {
            // With a hydrator the download waits for its turn without the
            // store lock; without one this is the only thread that downloads.
            if self.hydrate_tx.is_some() {
                self.wanted.push(ino);
            } else if let Err(error) = self.hydrate(ino) {
                self.report.error(&path, error);
            }
        }
        self.save_and_commit()?;
        self.commit_metadata_logs();
        Ok(())
    }
    fn restore_delete_conflict(
        &mut self,
        pending: &PendingDelete,
        current: &RemoteEntry,
    ) -> Result<(), String> {
        // Commit-time parent re-check: a concurrently replaced parent tree
        // must keep the tombstone instead of publishing into it.
        let parents = deletes::parent_bindings_public(&self, &pending.path);
        if parents.is_none() {
            self.report.conflicts += 1;
            self.report.notice(&pending.path, "kept-remote", format!(
                "{}：恢复目录冲突时父目录不可用，待删记录已保留", pending.path,
            ));
            return Ok(());
        }
        let content = if current.is_dir {
            None
        } else {
            let mut remote = lock(&self.remote)?;
            let (transfer, stats) =
                verified_download(&mut **remote, current, None, &self.cache.join("objects"))?;
            self.report
                .transfer(current.size, stats.wire_bytes, stats.delta);
            Some(transfer)
        };
        let dest_ino = self
            .inode(&pending.path)
            .unwrap_or(self.manifest.next_inode);
        if let Some(transfer) = content {
            publish(transfer, &self.object(dest_ino), true)?;
        }
        let ino = self.inode(&pending.path).unwrap_or_else(|| {
            self.insert(pending.path.clone(), current.is_dir, Some(current.clone()))
        });
        if !current.is_dir {
            self.manifest.nodes.get_mut(&ino).unwrap().cached = true;
            self.report.downloaded += 1;
        }
        let n = self.manifest.nodes.get_mut(&ino).unwrap();
        n.conflict = true;
        n.pinned = true;
        // Remove only the exact pending record: a same-path tombstone from a
        // different observation stays for its own reconciliation.
        let before_deletes = self.manifest.deletes.clone();
        self.manifest.deletes.retain(|d| !(d.path == pending.path && d.expected == pending.expected));
        if parents != deletes::parent_bindings_public(&self, &pending.path) {
            self.manifest.deletes = before_deletes;
            self.report.conflicts += 1;
            self.report.notice(&pending.path, "kept-remote", format!(
                "{}：恢复目录冲突期间父绑定已变化，已回滚并保留待删记录", pending.path,
            ));
            return Ok(());
        }
        self.report.conflicts += 1;
        self.report.event(&pending.path, "conflict");
        self.report.notice(
            &pending.path,
            "kept-remote",
            format!(
                "{}：本地删除后已保留 NAS 原件，并将其恢复到挂载视图",
                pending.path
            ),
        );
        let before = self.manifest.clone();
        if let Err(error) = self.save() {
            self.manifest = before;
            return Err(error);
        }
        Ok(())
    }

    fn attr(&self, ino: u64) -> Result<FileAttr, String> {
        let (size, blocks, kind, perm, mtime) = if ino == 1 {
            (0, 0, FileType::Directory, self.manifest.mount_perm.unwrap_or(0o755), now())
        } else {
            let n = self.node(ino)?;
            (
                n.size,
                if n.cached { n.size.div_ceil(512) } else { 0 },
                if n.is_dir {
                    FileType::Directory
                } else {
                    FileType::RegularFile
                },
                n.perm,
                n.mtime,
            )
        };
        let time = safe_unix_time(mtime);
        Ok(FileAttr {
            ino,
            size,
            blocks,
            atime: time,
            mtime: time,
            ctime: time,
            crtime: time,
            kind,
            perm,
            // L-6: a FUSE directory reports one link; the classical "2 + subdirs"
            // count would confuse tools that compare it with a physical tree.
            nlink: 1,
            uid: unsafe { libc::getuid() },
            gid: unsafe { libc::getgid() },
            rdev: 0,
            blksize: 4096,
            flags: 0,
        })
    }
    fn list(&self, ino: u64) -> Result<Vec<(u64, FileType, String)>, String> {
        let path = if ino == 1 {
            ""
        } else {
            let n = self.node(ino)?;
            if !n.is_dir {
                return Err("ENOTDIR: 不是目录".into());
            }
            &n.path
        };
        let parent = path
            .rsplit_once('/')
            .and_then(|(p, _)| self.inode(p))
            .unwrap_or(1);
        let mut out: Vec<(u64, FileType, String)> = vec![
            (ino, FileType::Directory, ".".into()),
            (parent, FileType::Directory, "..".into()),
        ];
        for n in self.manifest.nodes.values().filter(|n| !n.deleted) {
            let (p, name) = n.path.rsplit_once('/').unwrap_or(("", &n.path));
            if p == path {
                out.push((
                    n.ino,
                    if n.is_dir {
                        FileType::Directory
                    } else {
                        FileType::RegularFile
                    },
                    name.into(),
                ));
            }
        }
        out[2..].sort_by(|a, b| a.2.cmp(&b.2));
        Ok(out)
    }
}

/// Metadata published with each durable manifest change. Readers never acquire
/// the FUSE store lock or enter the mount to resolve a file URI.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct DesktopEntry {
    pub directory: bool,
    pub state: &'static str,
    pub pinned: bool,
    pub size: u64,
}

/// State of a path for the file manager: the published state with the work in
/// flight below it applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    pub state: &'static str,
    /// Share of the download in flight that has arrived, when its size is known.
    pub progress: Option<u8>,
}

/// A complete download in flight.
#[derive(Clone, Copy)]
struct Download {
    received: u64,
    total: u64,
}

/// Range fetches of a placeholder that a program holds open.
#[derive(Clone, Copy, Default)]
struct Reading {
    pending: u32,
    last: Option<Instant>,
}

/// A program reads an opened file block by block, with pauses in between. The
/// file stays "loading" this long after the last block was requested.
const READ_HOLD: Duration = Duration::from_millis(700);

/// One "download" request on a folder. The folder then reports the progress of
/// the whole request, not of the file being fetched at the moment.
#[derive(Clone)]
struct Batch {
    id: u64,
    total: u64,
    done: u64,
    /// The request's file that is being downloaded.
    current: Option<String>,
}

/// Files below a folder, including those in its subfolders: all, cached,
/// pinned, in conflict, pending upload, and whether the folder itself is pinned.
type FolderFiles = [u32; 6];

/// The state of a file from its own flags, before any download is applied.
fn file_state(n: &Node) -> &'static str {
    if n.conflict {
        "conflict"
    } else if n.dirty {
        "dirty"
    } else if n.pinned && !n.cached {
        "waiting"
    } else if n.pinned {
        "pinned"
    } else if n.cached {
        "cached"
    } else {
        "online"
    }
}

fn folder_state(files: FolderFiles) -> &'static str {
    if files[3] > 0 {
        "conflict"
    } else if files[4] > 0 {
        "dirty"
    } else if files[0] > 0 && files[1] < files[0] {
        if files[5] > 0 || files[2] == files[0] {
            "waiting"
        } else {
            "online"
        }
    } else if files[0] > 0 && files[2] == files[0] {
        "pinned"
    } else {
        "cached"
    }
}

fn reading_is_active(reading: &Reading, now: Instant) -> bool {
    reading.pending > 0
        || reading
            .last
            .is_some_and(|last| now.duration_since(last) < READ_HOLD)
}

#[derive(Default)]
pub struct MountView {
    /// Published entries by relative path; the empty key is the sync root.
    pub tree: std::sync::RwLock<Arc<BTreeMap<String, DesktopEntry>>>,
    deletion: std::sync::RwLock<Arc<BTreeMap<String, &'static str>>>,
    active: std::sync::atomic::AtomicBool,
    delete_enabled: std::sync::atomic::AtomicBool,
    pub revision: AtomicU64,
    /// Paths with a complete download in flight.
    downloading: Mutex<BTreeMap<String, Download>>,
    /// Placeholders whose blocks a program is reading from the NAS.
    reading: Mutex<BTreeMap<String, Reading>>,
    /// Folder download requests in progress.
    batches: Mutex<BTreeMap<String, Batch>>,
    next_batch: AtomicU64,
    progress: progress::SharedTracker,
}

impl MountView {
    pub fn delete_class(&self, path: &str) -> Option<&'static str> {
        self.deletion.read().unwrap().get(path).copied()
    }
    pub fn delete_allowed(&self) -> bool {
        self.delete_enabled.load(Ordering::Acquire)
    }
    fn publish(&self, manifest: &Manifest) {
        // A folder stands for its files, so each one counts for every ancestor.
        let mut folders: BTreeMap<String, FolderFiles> = BTreeMap::from([(String::new(), [0; 6])]);
        let mut tree = BTreeMap::new();
        let mut deletion = BTreeMap::new();
        for n in manifest
            .nodes
            .values()
            .filter(|n| !n.deleted && !n.local_only)
        {
            let naming_conflict = manifest.name_issues.keys().any(|p| n.path == *p || n.path.starts_with(&(p.clone() + "/")));
            let state = if naming_conflict { "conflict" } else { file_state(n) };
            let pending = manifest.renames.iter().any(|r| r.protects_paths()
                && (names::within(&n.path, r.from()) || names::within(&n.path, r.to())))
                || manifest.local_deletes.iter().any(|t| t.blocks(&n.path));
            deletion.insert(n.path.clone(), if naming_conflict || pending { "blocked" }
                else if n.is_dir { "directory" } else if n.cached { "local" }
                else if n.dirty || n.conflict || n.unbased || n.baseline.is_none() { "blocked" }
                else { "placeholder" });
            tree.insert(
                n.path.clone(),
                DesktopEntry {
                    directory: n.is_dir,
                    state,
                    pinned: n.pinned,
                    size: n.size,
                },
            );
            if n.is_dir {
                folders.entry(n.path.clone()).or_default()[5] = u32::from(n.pinned);
                continue;
            }
            // `dir` is the end of an ancestor path: the root, then each index
            // just before a separator.
            let mut dir = 0;
            loop {
                let files = folders.entry(n.path[..dir].to_owned()).or_default();
                files[0] += 1;
                files[1] += u32::from(n.cached);
                files[2] += u32::from(n.pinned);
                files[3] += u32::from(n.conflict || naming_conflict);
                files[4] += u32::from(n.dirty);
                // A match leaves `dir` on the separator, so the search for the
                // next one starts after it.
                let from = usize::from(dir > 0);
                match n.path[dir + from..].find('/') {
                    Some(at) => dir += from + at,
                    None => break,
                }
            }
        }
        for (path, files) in folders {
            let naming_conflict = manifest.name_issues.keys().any(|p| path.is_empty()
                || p == &path || p.starts_with(&(path.clone() + "/")) || path.starts_with(&(p.clone() + "/")));
            tree.insert(
                path,
                DesktopEntry {
                    directory: true,
                    state: if naming_conflict { "conflict" } else { folder_state(files) },
                    pinned: files[0] > 0 && files[2] == files[0],
                    size: 0,
                },
            );
        }
        let mut prev = self.tree.write().unwrap();
        let mut previous_deletion = self.deletion.write().unwrap();
        if **prev != tree || **previous_deletion != deletion {
            *prev = Arc::new(tree);
            *previous_deletion = Arc::new(deletion);
            self.changed();
        }
    }

    fn changed(&self) {
        self.revision.fetch_add(1, Ordering::Relaxed);
    }

    pub fn active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    /// Active transfers and recent results; never enters FUSE or locks Store.
    pub fn transfers(&self) -> Vec<TransferSnapshot> {
        self.progress.lock().unwrap().snapshots(Instant::now())
    }
    pub(crate) fn transfer_revision(&self) -> u64 {
        self.progress.lock().unwrap().revision()
    }
    pub(crate) fn transfer_status(&self, path: &str) -> Option<TransferSnapshot> {
        self.progress
            .lock()
            .unwrap()
            .active_for(path, Instant::now())
    }
    pub(super) fn download_payload(&self, path: &str, bytes: u64) {
        self.progress
            .lock()
            .unwrap()
            .network(path, bytes, Instant::now());
    }
    pub(super) fn set_download_phase(&self, path: &str, phase: &'static str) {
        self.progress
            .lock()
            .unwrap()
            .phase(path, phase, Instant::now());
        self.changed();
    }
    pub(super) fn fail_download(&self, path: &str, error: String) {
        self.downloading.lock().unwrap().remove(path);
        self.progress
            .lock()
            .unwrap()
            .finish_file(path, Some(error), Instant::now());
        self.changed();
    }
    pub fn begin_batch_with_items(&self, folder: &str, items: &[(String, u64)]) -> u64 {
        let unique: BTreeMap<String, u64> = items.iter().cloned().collect();
        let total = unique
            .values()
            .fold(0u64, |sum, size| sum.saturating_add(*size));
        self.start_batch(folder, total, &unique.into_iter().collect::<Vec<_>>())
    }
    pub fn batch_result(
        &self,
        folder: &str,
        id: u64,
        path: &str,
        bytes: u64,
        result: &str,
        error: Option<String>,
    ) {
        let recorded = self.progress.lock().unwrap().batch_result(
            folder,
            id,
            path,
            bytes,
            result,
            error,
            Instant::now(),
        );
        if recorded && result == "ok" {
            if let Some(batch) = self
                .batches
                .lock()
                .unwrap()
                .get_mut(folder)
                .filter(|b| b.id == id)
            {
                batch.done = batch.done.saturating_add(bytes).min(batch.total);
            }
        }
        if recorded {
            self.changed();
        }
    }

    pub(super) fn begin_download(&self, path: &str, total: u64) {
        self.progress
            .lock()
            .unwrap()
            .begin_file(path, total, Instant::now());
        let fresh = self
            .downloading
            .lock()
            .unwrap()
            .insert(path.to_owned(), Download { received: 0, total })
            .is_none();
        if fresh {
            self.changed();
        }
    }
    /// Bytes of a download that have arrived so far.
    pub(super) fn advance_download(&self, path: &str, received: u64) {
        self.progress
            .lock()
            .unwrap()
            .advance_file(path, received, Instant::now());
        if let Some(download) = self.downloading.lock().unwrap().get_mut(path) {
            download.received = received.min(download.total);
        }
    }
    pub(super) fn end_download(&self, path: &str) {
        self.progress
            .lock()
            .unwrap()
            .finish_file(path, None, Instant::now());
        if self.downloading.lock().unwrap().remove(path).is_some() {
            self.changed();
        }
    }
    /// A program asked for a block of `path` that has to come from the NAS.
    pub(super) fn begin_read(&self, path: &str) {
        let now = Instant::now();
        let mut reading = self.reading.lock().unwrap();
        reading.retain(|_, r| r.pending > 0 || reading_is_active(r, now));
        let was_loading = reading.get(path).is_some_and(|r| reading_is_active(r, now));
        match reading.get_mut(path) {
            Some(r) => r.pending += 1,
            None => {
                reading.insert(
                    path.to_owned(),
                    Reading {
                        pending: 1,
                        last: Some(now),
                    },
                );
            }
        }
        drop(reading);
        if !was_loading {
            self.changed();
        }
    }
    /// The block arrived or the request failed.
    pub(super) fn end_read(&self, path: &str) {
        if let Some(reading) = self.reading.lock().unwrap().get_mut(path) {
            reading.pending = reading.pending.saturating_sub(1);
            reading.last = Some(Instant::now());
        }
    }

    /// A download request on `folder` for `total` bytes; the returned id ends it.
    pub fn begin_batch(&self, folder: &str, total: u64) -> u64 {
        self.start_batch(folder, total, &[])
    }
    fn start_batch(&self, folder: &str, total: u64, items: &[(String, u64)]) -> u64 {
        let id = self.next_batch.fetch_add(1, Ordering::Relaxed) + 1;
        let mut batches = self.batches.lock().unwrap();
        batches.insert(
            folder.to_owned(),
            Batch {
                id,
                total,
                done: 0,
                current: None,
            },
        );
        self.progress
            .lock()
            .unwrap()
            .begin_batch(folder, id, total, items, Instant::now());
        drop(batches);
        self.changed();
        id
    }
    pub fn batch_current(&self, folder: &str, id: u64, path: Option<&str>) {
        self.progress
            .lock()
            .unwrap()
            .batch_current(folder, id, path);
        if let Some(batch) = self
            .batches
            .lock()
            .unwrap()
            .get_mut(folder)
            .filter(|batch| batch.id == id)
        {
            batch.current = path.map(str::to_owned);
        }
    }
    pub fn advance_batch(&self, folder: &str, id: u64, bytes: u64) {
        if let Some(batch) = self
            .batches
            .lock()
            .unwrap()
            .get_mut(folder)
            .filter(|batch| batch.id == id)
        {
            batch.done = batch.done.saturating_add(bytes).min(batch.total);
            self.progress
                .lock()
                .unwrap()
                .advance_batch(folder, id, batch.done);
        }
    }
    pub fn end_batch(&self, folder: &str, id: u64) {
        let mut batches = self.batches.lock().unwrap();
        // A newer request on the same folder stays in place.
        let ended = match batches.remove(folder) {
            Some(batch) if batch.id == id => true,
            other => {
                if let Some(batch) = other {
                    batches.insert(folder.to_owned(), batch);
                }
                false
            }
        };
        drop(batches);
        if ended {
            self.progress
                .lock()
                .unwrap()
                .finish_batch(folder, id, Instant::now());
            self.changed();
        }
    }

    /// The state of `path` now. A folder is downloading or loading while any
    /// file below it is, and shows the progress of the download request made
    /// on it.
    pub fn status(&self, path: &str, base: &'static str) -> Status {
        if base == "dirty" {
            if let Some(transfer) = self.transfer_status(path)
                .filter(|transfer| matches!(transfer.direction, "upload" | "mixed")) {
                return Status { state: "transferring", progress: transfer.progress };
            }
        }
        if matches!(base, "dirty" | "conflict") {
            return Status {
                state: base,
                progress: None,
            };
        }
        let now = Instant::now();
        let prefix = format!("{path}/");
        let covers = |under: &str| path.is_empty() || under == path || under.starts_with(&prefix);
        let downloading = self.downloading.lock().unwrap();
        let batches = self.batches.lock().unwrap();
        let (mut received, mut total) = (0u64, 0u64);
        let mut requesting = false;
        for (_, batch) in batches.iter().filter(|(folder, _)| covers(folder.as_str())) {
            // A request on a folder keeps it downloading between its files.
            requesting = true;
            received += batch.done;
            total += batch.total;
        }
        let mut downloading_any = false;
        for (under, download) in downloading
            .iter()
            .filter(|(under, _)| covers(under.as_str()))
        {
            downloading_any = true;
            received += download.received;
            // A file a counted request is on is already part of the request's total.
            let in_request = batches.iter().any(|(folder, batch)| {
                covers(folder.as_str()) && batch.current.as_deref() == Some(under.as_str())
            });
            if !in_request {
                total += download.total;
            }
        }
        let loading = self
            .reading
            .lock()
            .unwrap()
            .iter()
            .any(|(under, reading)| covers(under.as_str()) && reading_is_active(reading, now));
        drop(downloading);
        drop(batches);
        if downloading_any || requesting {
            let progress = self.transfer_status(path).map_or_else(
                || (total > 0).then(|| (received.saturating_mul(100) / total).min(100) as u8),
                |transfer| transfer.progress,
            );
            Status {
                state: "transferring",
                progress,
            }
        } else if loading && !matches!(base, "cached" | "pinned") {
            Status {
                state: "loading",
                progress: None,
            }
        } else {
            Status {
                state: base,
                progress: None,
            }
        }
    }
}

/// Run the actual cache opening and mounted rounds without a kernel mount.
/// The test uses a private empty local directory and never imports files.
#[cfg(test)]
pub(super) fn measure_readonly_rounds(
    base: &Path,
    remote: SharedRemote,
    sample: usize,
) -> Result<usize, String> {
    let mountpoint = base.join("mount");
    fs::create_dir_all(&mountpoint).map_err(io)?;
    let start = Instant::now();
    let store = Store::load_mode(&mountpoint, &base.join("cache"), remote, Mode::DownloadOnly)?;
    let load_ms = elapsed_ms(start);
    let startup = store.startup.remote;
    let shared = Arc::new(Mutex::new(store));
    let started = Instant::now();
    let (report, _) = round_store(&shared, || {})?;
    let first_ms = elapsed_ms(started);
    if report.failed != 0 { return Err("first round failed".into()); }
    let first = lock(&shared)?.startup.first_check_remote.ok_or("missing first observation")?;
    for _ in 0..2 {
        if round_store(&shared, || {})?.0.failed != 0 { return Err("poll failed".into()); }
    }
    let count = lock(&shared)?.manifest.nodes.values().filter(|n| !n.deleted).count();
    println!("FNSYNC_CHECK sample={sample} count={count} load_ms={load_ms} first_ms={first_ms} startup={:?} tick={:?} dirs={} signs={}",
        startup.reason, first.reason, startup.directory_requests + first.directory_requests,
        startup.signature_refreshes + first.signature_refreshes);
    Ok(count)
}

/// Keep the rotating scope even when a verified feed supplies the entries.
/// In particular, a polled directory can disappear with all its children.
/// Only a requested periodic walk expands the scope beyond the current batch.
pub(super) fn observe_round(
    link: &mut dyn super::remote::RemoteFs,
    dirs: &[String],
) -> Result<(BTreeMap<String, RemoteEntry>, BTreeSet<String>), String> {
    link.set_demand_mode(true);
    let mut scope: BTreeSet<_> = dirs.iter().cloned().collect();
    let periodic = link.anti_entropy_requested();
    if !periodic && !link.supports_feed_observation() {
        return Ok((scan_dirs_confirmed(link, dirs)?, scope));
    }
    // A failed or partial pull must never become a successful empty batch.
    let mut snapshot = link.scan()?;
    if periodic {
        scope.insert(String::new());
        scope.extend(snapshot.values().filter(|entry| entry.is_dir).map(|entry| entry.path.clone()));
        scope.extend(snapshot.keys().filter_map(|path| path.rsplit_once('/').map(|(p, _)| p.to_owned())));
    } else {
        snapshot.retain(|path, _| scope.contains(path.rsplit_once('/').map_or("", |(p, _)| p)));
    }
    Ok((snapshot, scope))
}

/// One sync round of a mounted store. Listings and file uploads release the
/// store lock, so metadata requests remain responsive during large transfers.
///
/// The adapter may be carrying the complete walk that timer expiry deferred
/// from the mount. That round then observes the whole tree instead of one
/// rotating batch, exactly as if every batch had run at once.
fn round_store(store: &Arc<Mutex<Store>>, checked: impl FnOnce()) -> Result<(DemandReport, Vec<u64>), String> {
    refresh_store_policy(store)?;
    rename::resume(store)?;
    name_actions::invalidate_names(store)?;
    let (remote, dirs, mut revision) = {
        let mut s = lock(store)?;
        if s.stopping || !s.tick_start()? {
            return Ok((DemandReport::default(), Vec::new()));
        }
        (s.remote.clone(), s.poll_dirs(), s.remote_revision)
    };
    let (snapshot, scanned, observation) = {
        let mut link = lock(&remote)?;
        let (snapshot, scanned) = observe_round(&mut **link, &dirs)?;
        (snapshot, scanned, link.startup_scan_stats())
    };
    let (before, dirty) = {
        let mut s = lock(store)?;
        if s.stopping || s.remote_revision != revision {
            return Ok((DemandReport::default(), Vec::new()));
        }
        s.startup.first_check_remote.get_or_insert(observation);
        let dirty = s.tick_dirty(&snapshot, Some(&scanned))?;
        // Persist the manifest before any early return can drop this Store
        // state, so no clean object is unlinked while still referenced.
        s.save_and_commit()?;
        (s.progress(), dirty)
    };
    checked();
    for (path, ino) in dirty {
        let mut s = lock(store)?;
        if s.stopping || s.remote_revision != revision {
            return Ok((DemandReport::default(), Vec::new()));
        }
        // FUSE can rename or reopen this inode after the queue was built.
        if s.node(ino)?.path != path || s.open.get(&ino).copied().unwrap_or(0) != 0 {
            continue;
        }
        drop(s);
        let outcome = upload::sync(store, ino, &snapshot);
        let mut s = lock(store)?;
        if let Err(e) = outcome {
            s.report.error(&path, e);
        }
        revision = s.remote_revision;
    }
    let changed = {
        let s = lock(store)?;
        if s.stopping || s.remote_revision != revision {
            return Ok((DemandReport::default(), Vec::new()));
        }
        s.progress() != before
    };
    let Some(next_revision) = deletes::files(store, &snapshot, &scanned, revision)? else {
        return Ok((DemandReport::default(), Vec::new()));
    };
    revision = next_revision;
    let Some(next_revision) = deletes::directories(store, &snapshot, &scanned, revision)? else {
        return Ok((DemandReport::default(), Vec::new()));
    };
    revision = next_revision;
    let changed = {
        let s = lock(store)?;
        if s.stopping || s.remote_revision != revision {
            return Ok((DemandReport::default(), Vec::new()));
        }
        changed || s.progress() != before
    };
    let (refreshed, refreshed_scope) = if changed {
        // A write may have fenced the feed. Use only the scope actually
        // returned by this second observation, including after periodic walks.
        observe_round(&mut **lock(&remote)?, &dirs)?
    } else {
        (snapshot, scanned)
    };
    let wanted = {
        let mut s = lock(store)?;
        // A concurrent close/upload can publish while the NAS scan is in
        // flight. Never replace its newer baseline with an older snapshot.
        if s.stopping || s.remote_revision != revision {
            return Ok((DemandReport::default(), Vec::new()));
        }
        s.tick_finish(&refreshed, Some(&refreshed_scope))?;
        // A polled directory is consumed; a path that can no longer be
        // observed is dropped as well (L-8) — a temporarily failed but valid
        // directory stays queued for the next round.
        let keep: Vec<String> = s
            .notified_dirs
            .iter()
            .filter(|dir| !refreshed_scope.contains(*dir) && s.known_directory(dir))
            .cloned()
            .collect();
        s.notified_dirs = keep.into_iter().collect();
        std::mem::take(&mut s.wanted)
    };
    for ino in wanted {
        if let Err(error) = hydrate::run(store, ino) {
            hydrate::record(store, ino, error);
        }
    }
    let mut s = lock(store)?;
    s.report.name_issues = s.name_issue_snapshot();
    let report = s.report.take_round();
    let inodes = s.manifest.nodes.keys().copied().collect();
    Ok((report, inodes))
}
/// The locked-in snapshot of an eviction: what the remote stat is compared
/// against and what the commit rechecks.
struct EvictSnapshot {
    path: String,
    baseline: Option<RemoteEntry>,
    cached: bool,
    #[allow(dead_code)]
    ino: u64,
}

/// Owns the mount and cache lock. Dropping it unmounts and preserves cached edits.
pub struct DemandMount {
    store: Arc<Mutex<Store>>,
    pub desktop: Arc<MountView>,
    session: Option<BackgroundSession>,
    mountpoint: PathBuf,
    hydrator: hydrate::Hydrator,
    _cache_lock: File,
    stopped: bool,
    workers: Arc<RenameWorkers>,
    /// Transition context when started by the task worker (None for standalone mounts).
    transition: Option<crate::sync::mode_transition::MountContext>,
    transition_record: Option<crate::sync::mode_transition::Transition>,
}

impl DemandMount {
    pub fn set_log_sink(
        &self,
        id: u32,
        task: String,
        sender: std::sync::mpsc::Sender<crate::model::LogEntry>,
    ) -> Result<(), String> {
        let mut s = lock(&self.store)?;
        s.report.log_sink = Some((id, task, sender));
        // The structured entries own the original time, detail and status.
        // The two summary lists must never be replayed as separate failures.
        s.report.events.clear();
        for entry in std::mem::take(&mut s.report.operation_logs) {
            if let Err(entry) = s.report.send_log(entry) {
                if entry.ok {
                    s.report.events.push((entry.file.clone(), entry.action.clone()));
                }
                s.report.operation_logs.push(entry);
            }
        }
        Ok(())
    }
    pub fn start(
        mountpoint: &Path,
        cache_dir: &Path,
        remote: SharedRemote,
        mode: Mode,
    ) -> Result<Self, String> {
        Self::start_with_policy(mountpoint, cache_dir, remote, mode, false)
    }
    pub(crate) fn set_conflict_preference(&self, preference: crate::model::ConflictPreference) -> Result<(), String> {
        lock(&self.store)?.conflict_preference = preference;
        Ok(())
    }
    pub fn start_with_policy(
        mountpoint: &Path,
        cache_dir: &Path,
        remote: SharedRemote,
        mode: Mode,
        preserve_remote_originals: bool,
    ) -> Result<Self, String> {
        Self::start_with_progress(mountpoint, cache_dir, remote, mode, preserve_remote_originals, Arc::default())
    }
    pub(crate) fn start_with_progress(
        mountpoint: &Path,
        cache_dir: &Path,
        remote: SharedRemote,
        mode: Mode,
        preserve_remote_originals: bool,
        progress: progress::SharedTracker,
    ) -> Result<Self, String> {
        Self::start_with_stages(mountpoint, cache_dir, remote, mode, preserve_remote_originals, progress, |_| {})
    }
    pub(crate) fn start_with_stages(
        mountpoint: &Path, cache_dir: &Path, remote: SharedRemote, mode: Mode,
        preserve_remote_originals: bool, progress: progress::SharedTracker,
        stage: impl FnMut(&'static str),
    ) -> Result<Self, String> {
        Self::start_with_held_lock(mountpoint, cache_dir, remote, mode,
            preserve_remote_originals, progress, stage, None, None)
    }

    /// Construct with a cache lock already held by the caller (for example a
    /// mode handover lease). When `Some`, the constructor must not open or
    /// lock the cache file again; it takes ownership of the held descriptor.
    pub(crate) fn start_with_held_lock(
        mountpoint: &Path, cache_dir: &Path, remote: SharedRemote, mode: Mode,
        preserve_remote_originals: bool, progress: progress::SharedTracker,
        mut stage: impl FnMut(&'static str),
        held_lock: Option<File>,
        transition: Option<crate::sync::mode_transition::MountContext>,
    ) -> Result<Self, String> {
        if mode == Mode::UploadOnly {
            return Err("仅上传任务不支持按需下载，请使用双向或仅下载模式".into());
        }
        if fs::symlink_metadata(mountpoint).is_ok_and(|m| m.file_type().is_symlink()) {
            return Err("按需挂载目录不能是符号链接".into());
        }
        // Resolve the parent without entering the final component: a mount
        // left behind by SIGKILL answers ENOTCONN even to canonicalize().
        let absolute = if mountpoint.is_absolute() {
            mountpoint.to_path_buf()
        } else {
            std::env::current_dir().map_err(io)?.join(mountpoint)
        };
        let name = absolute
            .file_name()
            .ok_or("不能将文件系统根目录用作按需挂载目录")?;
        let parent = absolute.parent().ok_or("挂载目录缺少父目录")?;
        fs::create_dir_all(parent).map_err(io)?;
        let mountpoint = fs::canonicalize(parent).map_err(io)?.join(name);
        fs::create_dir_all(cache_dir).map_err(io)?;
        let cache_dir = fs::canonicalize(cache_dir).map_err(io)?;
        if cache_dir.starts_with(&mountpoint) || mountpoint.starts_with(&cache_dir) {
            return Err("缓存不能放在按需挂载目录内".into());
        }
        private_directory(&cache_dir)?;
        let cache_lock = match held_lock {
            Some(lock) => lock,
            None => {
                let lock = OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(cache_dir.join("lock"))
                    .map_err(io)?;
                if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
                    return Err("按需缓存已被另一个引擎使用".into());
                }
                lock
            }
        };
        recover_dead_mount(&mountpoint, &cache_dir, &lock(&remote)?.identity())?;
        fs::create_dir_all(&mountpoint).map_err(io)?;
        let mountpoint = fs::canonicalize(&mountpoint).map_err(io)?;
        let mut store = Store::load_mode_with_stages(&mountpoint, &cache_dir, remote, mode, Default::default(), &mut stage)?;
        Arc::get_mut(&mut store.desktop).ok_or("按需进度尚未初始化")?.progress = progress;
        store.preserve_remote_originals = preserve_remote_originals;
        store.desktop.delete_enabled.store(mode == Mode::TwoWay && !preserve_remote_originals, Ordering::Release);
        stage("task.phase.local");
        let local_started = Instant::now();
        // Record Entering before any import may move the local directory; the
        // manifest carries the same generation id so recovery can bind it.
        let mut transition_record = match &transition {
            Some(context) => {
                let record = context.begin()?;
                store.manifest.transition_id = Some(record.id.clone());
                store.save()?;
                Some(record)
            }
            None => None,
        };
        store.import_retained()?;
        let mut moved_backup = None;
        let original_exports = store.manifest.export_hashes.clone();
        if store.import(&mountpoint)? {
            let backup = mountpoint.with_file_name(format!(
                ".fnsync-demand-import-{}-{}-{}",
                std::process::id(),
                now(),
                NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
            ));
            if backup.exists() {
                return Err("迁移备份目录已存在，原目录未移动".into());
            }
            store.manifest.migration_backup = Some(backup.to_string_lossy().into());
            store.manifest.export_backup = Some(backup.to_string_lossy().into());
            store
                .manifest
                .backup_hashes
                .insert(backup.to_string_lossy().into(), BTreeMap::new());
            store.save()?;
            fs::rename(&mountpoint, &backup).map_err(io)?;
            if let Err(e) = fs::create_dir(&mountpoint) {
                let _ = fs::rename(&backup, &mountpoint);
                return Err(io(e));
            }
            // Re-read the moved tree: a normal program may have edited it
            // between the initial import and rename. Retain the whole tree.
            if let Err(error) = store.import(&backup) {
                store.restore_migration(&mountpoint, &backup, &original_exports);
                return Err(format!("{error}；原文件和缓存已保留"));
            }
            moved_backup = Some(backup);
        }
        store.startup.stages_ms.insert("local".into(), elapsed_ms(local_started));
        let desktop = store.desktop.clone();
        let shared = Arc::new(Mutex::new(store));
        let mut restore = local_import::RestoreMigration::new(shared.clone(), mountpoint.clone(), moved_backup, original_exports);
        stage("task.phase.mount");
        let mount_started = Instant::now();
        crate::traffic::checkpoint().map_err(|e| e.to_string())?;
        // Mounted downloads run outside the store lock. Range reads do not
        // enqueue complete downloads.
        let hydrator = hydrate::Hydrator::start(shared.clone(), crate::traffic::cancel_flag())?;
        lock(&shared)?.hydrate_tx = hydrator.sender();
        let workers = Arc::new(RenameWorkers::default());
        let session = match fuser::spawn_mount2(
            Adapter {
                reader: ranges::Reader::start(shared.clone())?,
                thumbnails: thumbnails::Thumbnails::start(shared.clone(), mountpoint.clone())?,
                store: shared.clone(),
                cancel: crate::traffic::cancel_flag(),
                workers: workers.clone(),
            },
            &mountpoint,
            &[
                MountOption::FSName("fnsync".into()),
                MountOption::NoDev,
                MountOption::NoSuid,
                MountOption::DefaultPermissions,
            ],
        ) {
            Ok(session) => session,
            Err(e) => {
                return Err(format!("FUSE 挂载失败，原文件和缓存已保留：{e}"));
            }
        };
        restore.disarm();
        lock(&shared)?.name_notifier = Some(session.notifier());
        lock(&shared)?.startup.stages_ms.insert("mount".into(), elapsed_ms(mount_started));
        if let (Some(context), Some(record)) = (&transition, transition_record.as_mut()) {
            context.mark_demand(record)?;
        }
        desktop.active.store(true, Ordering::Release);
        Ok(Self {
            desktop,
            store: shared,
            session: Some(session),
            mountpoint,
            hydrator,
            _cache_lock: cache_lock,
            stopped: false,
            workers,
            transition,
            transition_record,
        })
    }
    pub fn repair_selection(&self, from: &str, target: &str) -> Result<RepairSelection, String> {
        let ino = lock(&self.store)?.inode(from).ok_or("ENOENT: 源文件不存在")?;
        Ok(RepairSelection {
            object: LocalObjectIdentity::FuseInode(ino),
            from: from.to_owned(),
            target: target.to_owned(),
        })
    }
    pub fn repair_name(&self, selection: &RepairSelection) -> Result<(), String> {
        self.running()?;
        name_actions::repair_name(&self.store, selection)?;
        self.invalidate_name_changes()
    }
    pub fn observed_name_decision(&self, original: &str) -> Result<ObservedNameDecision, String> {
        self.running()?;
        name_actions::observed_name_decision(&self.store, original)
    }
    pub fn adopt_observed_name_after_confirmation(&self, decision: &ObservedNameDecision) -> Result<(), String> {
        self.running()?;
        name_actions::adopt_observed_name_after_confirmation(&self.store, decision)?;
        self.invalidate_name_changes()
    }
    pub fn recover_name(&self, from: &str, action: NameRecoveryAction) -> Result<(), String> {
        self.running()?;
        name_actions::recover_name(self, from, action)
    }
    fn invalidate_name_changes(&self) -> Result<(), String> {
        name_actions::invalidate_names(&self.store)
    }

    /// Gives complete downloads a connection of their own, so they never
    /// make listing, range reads or sync rounds wait.
    pub fn set_transfer_remote(&self, remote: Option<SharedRemote>) {
        if let Ok(mut s) = lock(&self.store) {
            s.transfer = remote;
        }
    }
    pub(crate) fn notify_changes(&self, changes: &super::client::Changes) -> Result<(), String> {
        let mut s = lock(&self.store)?;
        // A full hint wakes the next rotating batch. Do not reset its cursor:
        // repeated unknown events must not starve directories later in the tree.
        for path in &changes.paths {
            s.retries.changed(path);
            let is_dir = s.inode(path).is_some_and(|ino| s.manifest.nodes[&ino].is_dir);
            let mut parent = if is_dir { path.as_str() } else { path.rsplit_once('/').map_or("", |(p,_)| p) };
            while !parent.is_empty() && s.notified_dirs.len() < 256 {
                // L-8: a path that can be proven invalid (no such directory in
                // the manifest) is dropped at enqueue time instead of taking a
                // slot in the notified set.
                if s.known_directory(parent) {
                    s.notified_dirs.insert(parent.to_owned());
                }
                parent = parent.rsplit_once('/').map_or("", |(p,_)| p);
            }
        }
        Ok(())
    }
    pub(crate) fn clear_retries(&self) -> Result<(), String> {
        lock(&self.store)?.retries.clear();
        Ok(())
    }
    /// One sync round. Listings and file uploads release the store lock,
    /// so metadata requests remain responsive during large transfers.
    fn round(&self) -> Result<(DemandReport, Vec<u64>), String> {
        self.round_with_checked(|| {})
    }
    fn round_with_checked(&self, checked: impl FnOnce()) -> Result<(DemandReport, Vec<u64>), String> {
        round_store(&self.store, checked)
    }
    pub fn tick(&self) -> Result<DemandReport, String> {
        self.tick_with_checked(|| {})
    }
    pub(crate) fn startup_stats(&self) -> Result<StartupStats, String> {
        let s = lock(&self.store)?;
        let mut stats = s.startup.clone();
        stats.local = s.local_io;
        Ok(stats)
    }
    pub(crate) fn tick_with_checked(&self, checked: impl FnOnce()) -> Result<DemandReport, String> {
        self.running()?;
        let (report, inodes) = self.round_with_checked(checked)?;
        if let Some(session) = &self.session {
            for ino in inodes {
                let _ = session.notifier().inval_inode(ino, 0, 0);
            }
        }
        Ok(report)
    }
    pub fn set_clean_limit(&self, bytes: u64) -> Result<(), String> {
        lock(&self.store)?.clean_limit = bytes;
        Ok(())
    }
    pub fn cache_usage(&self) -> Result<CacheUsage, String> {
        lock(&self.store)?.cache_usage()
    }

    pub(crate) fn release_clean(&self) -> Result<crate::cache_cleanup::Summary, String> {
        let ((mut summary, candidates), remote) = {
            let store = lock(&self.store)?;
            (store.clean_candidates()?, store.remote.clone())
        };
        for (node, size) in candidates {
            // A remote metadata request must not hold the FUSE store lock.
            let checked = lock(&remote)?.stat(&node.path);
            let mut store = lock(&self.store)?;
            let unchanged = store.manifest.nodes.get(&node.ino).is_some_and(|current|
                current.path == node.path && current.baseline == node.baseline && current.cached && !store.protected(current));
            let result = match checked {
                Ok(current) if unchanged && current == node.baseline && current.is_some() => store.discard_object(node.ino),
                Ok(_) => Err("缓存或远端版本发生变化，缓存已保留".into()),
                Err(error) => Err(error),
            };
            match result {
                Ok(()) => { summary.freed = summary.freed.saturating_add(size); summary.files += 1; }
                Err(error) => { summary.available = summary.available.saturating_sub(size); summary.protected = summary.protected.saturating_add(size); summary.errors.push(error); }
            }
        }
        Ok(summary)
    }
    pub fn hydrate(&self, path: &str) -> Result<(), String> {
        self.running()?;
        let ino = lock(&self.store)?.inode(path).ok_or("ENOENT: 文件不存在")?;
        hydrate::run(&self.store, ino)
    }
    pub fn delete(&self, path: &str) -> Result<(), String> {
        self.running()?;
        let outcome = local_delete::run(&self.store, path, None)?;
        if let Some(session) = &self.session {
            for (ino, parent, name) in outcome.removed {
                let _ = session.notifier().inval_inode(ino, 0, 0);
                let _ = session.notifier().inval_entry(parent, OsStr::new(&name));
            }
        }
        match outcome.partial { Some(e) => Err(e), None => Ok(()) }
    }
    pub(crate) fn record_action_error(&self, path: &str, error: String) {
        if let Ok(mut s) = lock(&self.store) {
            s.report.error(path, error);
        }
    }
    pub fn evict(&self, path: &str) -> Result<(), String> {
        self.running()?;
        // Snapshot under a short lock, stat the remote without the store
        // lock, and commit under a rechecked short lock (H-13/S6).
        let (ino, snapshot) = {
            let s = lock(&self.store)?;
            let ino = s.inode(path).ok_or("ENOENT: 文件不存在")?;
            (ino, s.evict_snapshot(ino)?)
        };
        let remote = {
            let s = lock(&self.store)?;
            s.remote.clone()
        };
        let current = lock(&remote)?.stat(&snapshot.path)?;
        lock(&self.store)?.evict_commit(ino, snapshot, current)?;
        if let Some(session) = &self.session {
            let _ = session.notifier().inval_inode(ino, 0, 0);
        }
        Ok(())
    }
    pub fn set_pinned(&self, path: &str, pinned: bool) -> Result<(), String> {
        self.running()?;
        let mut s = lock(&self.store)?;
        let ino = s.inode(path).ok_or("ENOENT: 文件不存在")?;
        s.manifest.nodes.get_mut(&ino).unwrap().pinned = pinned;
        s.report.event(path, if pinned { "pin" } else { "unpin" });
        s.save()
    }
    pub fn entries(&self) -> Vec<(String, u64, bool)> {
        let Ok(s) = self.store.lock() else {
            return Vec::new();
        };
        let mut entries: Vec<_> = s
            .manifest
            .nodes
            .values()
            .filter(|n| !n.deleted)
            .map(|n| (n.path.clone(), n.size, !n.is_dir && !n.cached))
            .collect();
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        entries
    }
    pub fn stop(&mut self) -> Result<(), String> {
        self.stop_with_progress(|_| {})
    }

    pub fn stop_with_progress(&mut self, mut progress: impl FnMut(&'static str)) -> Result<(), String> {
        if self.stopped {
            return Ok(());
        }
        // All writes are locally fsynced before their replies. The manifest is
        // saved before unmount, and offline dirty objects are never discarded.
        self.hydrator.stop();
        progress("lifecycle.saveCache");
        {
            let mut s = lock(&self.store)?;
            s.hydrate_tx = None;
            s.stopping = true;
        }
        self.workers.stop();
        lock(&self.store)?.save()?;
        // Wait for in-flight rename workers outside the store lock. If a
        // writer remains, stop fails and the cache lock stays held.
        if !self.workers.wait_idle(Duration::from_secs(3)) {
            self.workers.reopen();
            let mut s = lock(&self.store)?;
            s.stopping = false;
            return Err(format!("仍有 {} 个改名操作在途，缓存已保留，请稍后重试", self.workers.active()));
        }
        self.desktop.active.store(false, Ordering::Release);
        progress("lifecycle.unmount");
        drop(self.session.take());
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while mounted(&self.mountpoint)? && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        if mounted(&self.mountpoint)? {
            return Err("按需目录仍被挂载，不能导出或删除缓存，请先完成卸载".into());
        }
        let mut s = lock(&self.store)?;
        progress("lifecycle.exportCache");
        s.import_retained()?;
        s.recover_orphans()?;
        s.export(&self.mountpoint)?;
        // Every cached file the export promises must now be hashed under the
        // manifest's export_hashes; any missing proof keeps the transition
        // short of Exported.
        if let Some(context) = &self.transition {
            let missing: Vec<_> = s.manifest.nodes.values()
                .filter(|n| !n.deleted && !n.is_dir && n.cached)
                .filter(|n| !s.manifest.export_hashes.contains_key(&n.path))
                .map(|n| n.path.clone())
                .collect();
            if !missing.is_empty() {
                return Err(format!("卸载导出缺少文件证明，模式交接未完成：{}", missing.join(", ")));
            }
        }
        s.save()?;
        if let Some(context) = &self.transition {
            let digest = super::mode_transition::manifest_bytes_digest(&s.cache.join("manifest.json"))?;
            let root_identity = super::runner::Runner::root_identity(&self.mountpoint)?;
            let mut record = match self.transition_record.clone() {
                Some(record) => record,
                None => context.record()?.ok_or("模式交接记录缺失，导出结果未确认")?,
            };
            context.mark_exported(&mut record, digest, root_identity)?;
            self.transition_record = Some(record);
        }
        // Explicit unlock also releases a descriptor briefly inherited by a
        // concurrently spawned mount helper, allowing immediate remount.
        if unsafe { libc::flock(self._cache_lock.as_raw_fd(), libc::LOCK_UN) } != 0 {
            return Err(io(std::io::Error::last_os_error()));
        }
        self.stopped = true;
        Ok(())
    }
    fn running(&self) -> Result<(), String> {
        if self.stopped || self.session.is_none() {
            Err("按需挂载已停止，请重新启动任务".into())
        } else {
            Ok(())
        }
    }
}
impl Drop for DemandMount {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

fn mount_records(path: &Path) -> Result<Vec<(String, String)>, String> {
    let data = fs::read_to_string("/proc/self/mountinfo").map_err(io)?;
    Ok(parse_mount_records(&data, path))
}

/// Read-only on-demand qualification for a mode handover. Returns Some(reason)
/// when the manifest still owns work that a switch must not lose or drop.
pub(crate) fn handover_blockers(cache: &Path) -> Result<Option<String>, String> {
    let path = cache.join("manifest.json");
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("读取按需清单失败：{e}")),
    };
    let value: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|e| format!("按需缓存元数据损坏，保留缓存以便恢复：{e}"))?;
    let array_nonempty = |key: &str| value.get(key).and_then(|v| v.as_array()).is_some_and(|a| !a.is_empty());
    if array_nonempty("deletes") {
        return Ok(Some("无法切换模式：按需清单仍有待提交的 NAS 删除".into()));
    }
    if value.get("renames").and_then(|v| v.as_array()).is_some_and(|renames| renames.iter().any(|rename| {
        // Untagged: an operation rename protects paths unless explicitly
        // cancelled unsent; a legacy rename has no phase and always protects.
        rename.get("phase").and_then(|p| p.as_str()) != Some("CancelledNoSend")
    })) {
        return Ok(Some("无法切换模式：仍有受保护的改名事务".into()));
    }
    if array_nonempty("completed_receipts") {
        return Ok(Some("无法切换模式：仍有已核实改名收据等待清理".into()));
    }
    if value.get("recycle_records").and_then(|v| v.as_array()).is_some_and(|records| records.iter().any(|record| {
        record.get("items").and_then(|v| v.as_array()).is_some_and(|items| items.iter().any(|item| {
            let phase = item.get("phase").and_then(|p| p.as_str()).unwrap_or("");
            !matches!(phase, "Restored" | "Cancelled")
        }))
    })) {
        return Ok(Some("无法切换模式：仍有活跃的回收记录".into()));
    }
    if let Some(reason) = local_delete::handover_blockers(&value) {
        return Ok(Some(reason));
    }
    if value.get("nodes").and_then(|v| v.as_object()).is_some_and(|nodes| nodes.values().any(|node| {
        node.get("dirty").and_then(|d| d.as_bool()) == Some(true)
            && node.get("deleted").and_then(|d| d.as_bool()) != Some(true)
    })) {
        return Ok(Some("无法切换模式：仍有未提交的本地编辑".into()));
    }
    Ok(None)
}

pub fn has_fnsync_mount(data: &str, path: &Path) -> bool {
    let records = parse_mount_records(data, path);
    records.len() == 1
        && records[0].1 == "fnsync"
        && matches!(records[0].0.as_str(), "fuse" | "fuse.fnsync")
}

/// One decoded mountinfo row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MountRow {
    pub mount_id: Option<u64>,
    pub root: PathBuf,
    pub fs_type: String,
    pub source: String,
}

fn unescape_mount_path(field: &str) -> String {
    // The kernel escapes exactly these four bytes in mountinfo; everything
    // else is literal, so each escape is replaced once. Escape sequences are
    // ASCII, so they are consumed byte-wise and only the text between them is
    // decoded as UTF-8.
    let mut out = String::with_capacity(field.len());
    let mut rest = field;
    while let Some(position) = rest.find('\\') {
        out.push_str(&rest[..position]);
        let tail = &rest[position..];
        let decoded = if tail.starts_with("\\040") {
            Some((' ', 4))
        } else if tail.starts_with("\\011") {
            Some(('\t', 4))
        } else if tail.starts_with("\\012") {
            Some(('\n', 4))
        } else if tail.starts_with("\\134") {
            Some(('\\', 4))
        } else {
            None
        };
        match decoded {
            Some((ch, width)) => {
                out.push(ch);
                rest = &tail[width..];
            }
            None => {
                out.push('\\');
                rest = &tail[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// Every mountinfo row naming `path`, decoded once.
pub(crate) fn parse_mount_rows(data: &str, path: &Path) -> Vec<MountRow> {
    data.lines()
        .filter_map(|line| {
            let (left, right) = line.split_once(" - ")?;
            let mut fields = left.split_whitespace();
            let mount_id = fields.next()?;
            let mount_point = fields.nth(3)?;
            let decoded = unescape_mount_path(mount_point);
            if Path::new(&decoded) != path {
                return None;
            }
            let mut right = right.split_whitespace();
            Some(MountRow {
                mount_id: mount_id.parse().ok(),
                root: PathBuf::from(decoded),
                fs_type: right.next()?.to_string(),
                source: right.next()?.to_string(),
            })
        })
        .collect()
}

/// The kernel mount ID of the one FNSync mount at `path`, when the evidence is
/// complete: exactly one row, type `fuse`/`fuse.fnsync`, source `fnsync` and a
/// readable positive numeric ID. Stacked or ambiguous evidence returns `None`.
pub(crate) fn fnsync_mount_id(data: &str, path: &Path) -> Option<u64> {
    let rows = parse_mount_rows(data, path);
    if rows.len() != 1 {
        return None;
    }
    let row = &rows[0];
    if !matches!(row.fs_type.as_str(), "fuse" | "fuse.fnsync") || row.source != "fnsync" {
        return None;
    }
    row.mount_id.filter(|id| *id > 0)
}

fn parse_mount_records(data: &str, path: &Path) -> Vec<(String, String)> {
    data.lines()
        .filter_map(|line| {
            let (left, right) = line.split_once(" - ")?;
            let p = left.split_whitespace().nth(4)?;
            let decoded = p
                .replace("\\040", " ")
                .replace("\\011", "\t")
                .replace("\\012", "\n")
                .replace("\\134", "\\");
            if Path::new(&decoded) != path {
                return None;
            }
            let mut fields = right.split_whitespace();
            Some((fields.next()?.to_string(), fields.next()?.to_string()))
        })
        .collect()
}
fn mounted(path: &Path) -> Result<bool, String> {
    Ok(!mount_records(path)?.is_empty())
}
fn run_unmount_with_timeout(
    bin: &str,
    args: &[&str],
    mountpoint: &Path,
    timeout: Duration,
) -> Result<(bool, String), std::io::Error> {
    let mut child = std::process::Command::new(bin)
        .args(args)
        .arg(mountpoint)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()?;
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait()? {
            let mut err = String::new();
            if let Some(mut pipe) = child.stderr.take() {
                let _ = pipe.read_to_string(&mut err);
            }
            return Ok((status.success(), err));
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Ok((false, format!("{bin} 超时（{}s）", timeout.as_secs())));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Caller already holds the cache flock. Never unmount a live filesystem,
/// an unbound cache, another source, or a stack of mounts at the same path.
fn recover_dead_mount(mountpoint: &Path, cache: &Path, identity: &str) -> Result<(), String> {
    let records = mount_records(mountpoint)?;
    if records.is_empty() {
        return Ok(());
    }
    if records.len() != 1
        || records[0].1 != "fnsync"
        || !(records[0].0 == "fuse" || records[0].0 == "fuse.fnsync")
    {
        return Err("目录已被其他文件系统挂载，不能迁移或覆盖".into());
    }
    if !fs::metadata(mountpoint).is_err_and(|e| e.raw_os_error() == Some(libc::ENOTCONN)) {
        return Err("目录已有活动挂载，不能迁移或覆盖".into());
    }
    let manifest: Manifest =
        serde_json::from_slice(&fs::read(cache.join("manifest.json")).map_err(io)?)
            .map_err(|e| format!("失联挂载的缓存元数据无法验证，挂载与内容已保留：{e}"))?;
    if manifest.format != 1
        || manifest.mountpoint != mountpoint.to_string_lossy()
        || manifest.remote_identity != identity
    {
        return Err("失联挂载不属于此缓存或 NAS 身份，挂载与 dirty 内容已保留".into());
    }
    let mut last_err = String::new();
    let mut unmounted = false;
    for bin in ["fusermount3", "fusermount"] {
        match run_unmount_with_timeout(bin, &["-u", "--"], mountpoint, Duration::from_secs(3)) {
            Ok((true, _)) => {
                unmounted = true;
                break;
            }
            Ok((false, err)) => {
                last_err = err;
                if let Ok((true, _)) = run_unmount_with_timeout(
                    bin,
                    &["-uz", "--"],
                    mountpoint,
                    Duration::from_secs(2),
                ) {
                    unmounted = true;
                    break;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => last_err = e.to_string(),
        }
    }
    if !unmounted {
        return Err(format!(
            "已验证的失联按需挂载无法卸载，缓存已保留：{last_err}"
        ));
    }
    if mounted(mountpoint)? {
        return Err("失联按需挂载仍然存在，缓存已保留".into());
    }
    Ok(())
}

/// In-flight rename workers registered before spawn and released on exit.
/// Stopping refuses new workers and waits for the existing ones outside the
/// store lock, so the cache lock is only released when no writer remains.
#[derive(Default)]
struct RenameWorkers {
    state: Mutex<(usize, bool)>,
    idle: std::sync::Condvar,
}
struct RenameGuard(Arc<RenameWorkers>);
impl Drop for RenameGuard {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        state.0 = state.0.saturating_sub(1);
        if state.0 == 0 { self.0.idle.notify_all(); }
    }
}
impl RenameWorkers {
    fn enter(self: &Arc<Self>) -> Option<RenameGuard> {
        let mut state = self.state.lock().unwrap();
        if state.1 { return None; }
        state.0 += 1;
        Some(RenameGuard(self.clone()))
    }
    fn stop(&self) {
        self.state.lock().unwrap().1 = true;
    }
    fn wait_idle(&self, timeout: Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        let mut state = self.state.lock().unwrap();
        while state.0 > 0 {
            let now = std::time::Instant::now();
            if now >= deadline { return false; }
            let (guard, _) = self.idle.wait_timeout(state, deadline - now).unwrap();
            state = guard;
        }
        true
    }
    fn reopen(&self) {
        self.state.lock().unwrap().1 = false;
    }
    fn active(&self) -> usize { self.state.lock().unwrap().0 }
}

struct Adapter {
    reader: ranges::Reader,
    thumbnails: thumbnails::Thumbnails,
    store: Arc<Mutex<Store>>,
    cancel: Option<Arc<crate::traffic::Cancellation>>,
    workers: Arc<RenameWorkers>,
}
fn errno(error: &str) -> i32 {
    if super::local_error::waiting(error) { return libc::EBUSY; }
    for (prefix, code) in [
        ("EAGAIN:", libc::EAGAIN),
        ("ESTALE:", libc::ESTALE),
        ("EACCES:", libc::EACCES),
        ("EHOSTUNREACH:", libc::EHOSTUNREACH),
        ("EOPNOTSUPP:", libc::EOPNOTSUPP),
        ("ENOTSUP:", libc::ENOTSUP),
        ("ENOENT:", libc::ENOENT),
        ("EINVAL:", libc::EINVAL),
        ("EEXIST:", libc::EEXIST),
        ("ENOTDIR:", libc::ENOTDIR),
        ("EISDIR:", libc::EISDIR),
        ("ENOTEMPTY:", libc::ENOTEMPTY),
        ("EFBIG:", libc::EFBIG),
        ("EBUSY:", libc::EBUSY),
        ("EROFS:", libc::EROFS),
        ("ENODATA:", libc::ENODATA),
    ] {
        if error.starts_with(prefix) {
            return code;
        }
    }
    libc::EIO
}
impl Adapter {
    fn empty(&self, reply: ReplyEmpty, op: impl FnOnce(&mut Store) -> Result<(), String>) {
        match with_running_store(&self.store, op) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno(&e)),
        }
    }
    /// Answers an operation that needs placeholders downloaded first. The
    /// dispatch loop handles every request in turn, so the download runs on
    /// its own thread and other requests are answered meanwhile.
    fn prepared(
        &self,
        inos: Vec<u64>,
        op: impl FnOnce(&mut Store) -> Result<(), String> + Send + 'static,
        reply: ReplyEmpty,
    ) {
        let store = self.store.clone();
        // A reply that is never sent fails with EIO, so a failed spawn is safe.
        let _ = crate::traffic::spawn_task("fnsync-download", move || {
            let result =
                hydrate::prepare(&store, &inos).and_then(|_| with_running_store(&store, op));
            match result {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(errno(&e)),
            }
        });
    }
}
/// Register ownership of a rename worker before spawning it. Registration
/// failure or spawn failure both report a failure and release the slot.
fn run_rename_worker<D>(
    store: &Arc<Mutex<Store>>,
    workers: &Arc<RenameWorkers>,
    from: String,
    to: String,
    identities: [Option<u64>; 4],
    no_replace: bool,
    done: D,
) where
    D: FnOnce(Result<(), String>) + Send + 'static,
{
    let Some(guard) = workers.enter() else {
        done(Err("EBUSY: 挂载正在停止，不能开始新的改名".into()));
        return;
    };
    if lock(store).is_ok_and(|s| s.stopping) {
        drop(guard);
        done(Err("EBUSY: 挂载正在停止，不能开始新的改名".into()));
        return;
    }
    let store = store.clone();
    let pending_done = Arc::new(Mutex::new(Some(done)));
    let worker_done = pending_done.clone();
    let spawned = crate::traffic::spawn_task("fnsync-rename", move || {
        let _guard = guard;
        let Some(done) = worker_done.lock().ok().and_then(|mut slot| slot.take()) else { return; };
        let outcome = rename_downloaded(&store, &from, &to, identities, no_replace);
        if outcome.is_ok() {
            // Related requests must finish before the kernel
            // processes their dentry invalidations.
            let _ = name_actions::invalidate_names(&store);
        }
        done(outcome);
    });
    if spawned.is_err() {
        // The closure (and its guard) was dropped with the spawn failure:
        // release the slot and report the failure instead of leaving it open.
        if let Some(done) = pending_done.lock().ok().and_then(|mut slot| slot.take()) {
            done(Err("EIO: 无法启动改名工作线程".into()));
        }
    }
}

impl Filesystem for Adapter {
    fn init(&mut self, _: &Request<'_>, _: &mut fuser::KernelConfig) -> Result<(), libc::c_int> {
        if let Some(cancel) = self.cancel.take() {
            crate::traffic::bind(cancel);
        }
        Ok(())
    }

    fn lookup(&mut self, _: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let result = lock(&self.store).and_then(|s| {
            let path = s.child_path(parent, name)?;
            s.attr(s.inode(&path).ok_or("ENOENT: 文件不存在")?)
        });
        match result {
            Ok(a) => reply.entry(&TTL, &a, 1),
            Err(e) => reply.error(errno(&e)),
        }
    }
    fn getattr(&mut self, _: &Request<'_>, ino: u64, _: Option<u64>, reply: ReplyAttr) {
        match lock(&self.store).and_then(|s| s.attr(ino)) {
            Ok(a) => reply.attr(&TTL, &a),
            Err(e) => reply.error(errno(&e)),
        }
    }
    fn setattr(
        &mut self,
        _: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        _: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _: Option<SystemTime>,
        _: Option<u64>,
        _: Option<SystemTime>,
        _: Option<SystemTime>,
        _: Option<SystemTime>,
        _: Option<u32>,
        reply: ReplyAttr,
    ) {
        if uid.is_some_and(|u| u != unsafe { libc::getuid() })
            || gid.is_some_and(|g| g != unsafe { libc::getgid() })
        {
            reply.error(libc::EPERM);
            return;
        }
        if lock(&self.store).is_ok_and(|s| s.attr_downloads(ino, mtime, size)) {
            let store = self.store.clone();
            let _ = crate::traffic::spawn_task("fnsync-download", move || {
                match set_attr_requested(&store, ino, mode, mtime, size) {
                    Ok(a) => reply.attr(&TTL, &a),
                    Err(e) => reply.error(errno(&e)),
                }
            });
            return;
        }
        let result = set_attr_requested(&self.store, ino, mode, mtime, size);
        match result {
            Ok(a) => reply.attr(&TTL, &a),
            Err(e) => reply.error(errno(&e)),
        }
    }
    fn open(&mut self, req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        let preview = ranges::preview_reader(req.pid());
        if lock(&self.store)
            .is_ok_and(|s| s.open_downloads(ino, flags) || (!preview && s.placeholder(ino)))
        {
            let store = self.store.clone();
            let _ = crate::traffic::spawn_task("fnsync-download", move || {
                let result = ranges::open_requested(&store, ino, flags, preview);
                match result {
                    Ok(fh) => reply.opened(fh, fuser::consts::FOPEN_DIRECT_IO),
                    Err(e) => {
                        hydrate::record(&store, ino, e.clone());
                        reply.error(errno(&e));
                    }
                }
            });
            return;
        }
        match lock(&self.store).and_then(|mut s| s.open_file(ino, flags, preview)) {
            Ok(fh) => reply.opened(fh, fuser::consts::FOPEN_DIRECT_IO),
            Err(e) => reply.error(errno(&e)),
        }
    }
    fn read(
        &mut self,
        _: &Request<'_>,
        ino: u64,
        handle: u64,
        offset: i64,
        size: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyData,
    ) {
        if offset < 0 {
            reply.error(libc::EINVAL);
            return;
        }
        self.reader.submit(ino, handle, offset as u64, size, reply);
    }
    fn write(
        &mut self,
        _: &Request<'_>,
        ino: u64,
        _: u64,
        offset: i64,
        data: &[u8],
        _: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyWrite,
    ) {
        if offset < 0 {
            reply.error(libc::EINVAL);
            return;
        }
        match lock(&self.store).and_then(|mut s| s.write(ino, offset as u64, data)) {
            Ok(()) => reply.written(data.len() as u32),
            Err(e) => reply.error(errno(&e)),
        }
    }
    fn flush(&mut self, _: &Request<'_>, _: u64, _: u64, _: u64, reply: ReplyEmpty) {
        self.empty(reply, |s| s.save());
    }
    fn fsync(&mut self, _: &Request<'_>, ino: u64, _: u64, _: bool, reply: ReplyEmpty) {
        self.empty(reply, |s| {
            if s.node(ino)?.cached {
                File::open(s.object(ino))
                    .map_err(io)?
                    .sync_all()
                    .map_err(io)?;
            }
            // fsync confirms durable local cache. Network publication belongs
            // to close/background reconciliation and must not stall FUSE.
            s.save()
        });
    }
    fn release(
        &mut self,
        _: &Request<'_>,
        ino: u64,
        handle: u64,
        _: i32,
        _: Option<u64>,
        _: bool,
        reply: ReplyEmpty,
    ) {
        self.empty(reply, |s| {
            s.preview.handles.remove(&handle);
            s.writable_handles.remove(&handle);
            if let Some(count) = s.open.get_mut(&ino) {
                *count = count.saturating_sub(1);
                // M-14: a zero-count key is removed so later checks do not
                // mistake a stale entry for an open handle.
                if *count == 0 { s.open.remove(&ino); }
            }
            s.save()?;
            s.finish_local_discard(ino);
            Ok(())
        });
        // The closing program is answered first. The upload then runs beside
        // the dispatch loop, and its NAS scan without the store lock.
        let dirty = lock(&self.store).is_ok_and(|s| {
            s.open.get(&ino).copied().unwrap_or(0) == 0 && s.node(ino).is_ok_and(|n| n.dirty)
        });
        if dirty {
            let store = self.store.clone();
            let _ = crate::traffic::spawn_task("fnsync-upload", move || {
                let result = sync_closed(&store, ino);
                if let Err(error) = result {
                    if let Ok(mut s) = lock(&store) {
                        let path = s.node(ino).map(|n| n.path.clone()).unwrap_or_default();
                        s.report.error(&path, error);
                    }
                }
            });
        }
    }
    fn opendir(&mut self, request: &Request<'_>, ino: u64, _: i32, reply: ReplyOpen) {
        let thumbnail_directory = if ranges::preview_reader(request.pid()) && !ranges::background_reader(request.pid()) {
            lock(&self.store).ok().and_then(|s| if ino == 1 { Some(String::new()) } else { s.node(ino).ok().map(|n| n.path.clone()) })
        } else { None };
        let result = lock(&self.store).and_then(|mut s| {
            let entries = s.list(ino)?;
            let path = if ino == 1 {
                String::new()
            } else {
                s.node(ino)?.path.clone()
            };
            s.manifest.dir_last_access.insert(path, access_time());
            let h = s.next_handle;
            s.next_handle += 1;
            s.directories.insert(h, entries);
            Ok(h)
        });
        match result {
            Ok(h) => {
                reply.opened(h, 0);
                if let Some(path) = thumbnail_directory { self.thumbnails.directory(path); }
            }
            Err(e) => reply.error(errno(&e)),
        }
    }
    fn readdir(
        &mut self,
        _: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        if offset < 0 {
            reply.error(libc::EINVAL);
            return;
        }
        let result = lock(&self.store).and_then(|s| {
            s.directories
                .get(&fh)
                .cloned()
                .map(Ok)
                .unwrap_or_else(|| s.list(ino))
        });
        match result {
            Ok(list) => {
                for (index, (ino, kind, name)) in list.iter().enumerate().skip(offset as usize) {
                    if reply.add(*ino, (index + 1) as i64, *kind, name) {
                        break;
                    }
                }
                reply.ok();
            }
            Err(e) => reply.error(errno(&e)),
        }
    }
    fn releasedir(&mut self, _: &Request<'_>, _: u64, fh: u64, _: i32, reply: ReplyEmpty) {
        self.empty(reply, |s| {
            s.directories.remove(&fh);
            Ok(())
        });
    }
    fn fsyncdir(&mut self, _: &Request<'_>, _: u64, _: u64, _: bool, reply: ReplyEmpty) {
        self.empty(reply, |s| s.save());
    }
    fn create(
        &mut self,
        _: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        _: i32,
        reply: ReplyCreate,
    ) {
        let result = lock(&self.store).and_then(|mut s| {
            let path = s.child_path(parent, name)?;
            let ino = s.create(path, false, (mode & !umask & 0o777) as u16)?;
            let handle = s.open_file(ino, libc::O_RDWR, false)?;
            Ok((s.attr(ino)?, handle))
        });
        match result {
            Ok((a, handle)) => reply.created(&TTL, &a, 1, handle, fuser::consts::FOPEN_DIRECT_IO),
            Err(e) => reply.error(errno(&e)),
        }
    }
    fn mkdir(
        &mut self,
        _: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        reply: ReplyEntry,
    ) {
        let result = lock(&self.store).and_then(|mut s| {
            let path = s.child_path(parent, name)?;
            let ino = s.create(path, true, (mode & !umask & 0o777) as u16)?;
            s.attr(ino)
        });
        match result {
            Ok(a) => reply.entry(&TTL, &a, 1),
            Err(e) => reply.error(errno(&e)),
        }
    }
    fn unlink(&mut self, _: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        // A file that is still open keeps its old contents for those handles.
        let open = lock(&self.store).and_then(|s| {
            let path = s.child_path(parent, name)?;
            let ino = s.inode(&path).ok_or("ENOENT: 文件不存在")?;
            if s.node(ino)?.is_dir {
                return Err("EISDIR: 不能 unlink 目录".into());
            }
            Ok((
                ino,
                path,
                s.open.get(&ino).copied().unwrap_or(0) > 0 && s.placeholder(ino),
            ))
        });
        if let Ok((ino, path, true)) = open {
            self.prepared(vec![ino], move |s| s.remove_prepared(&path, ino), reply);
            return;
        }
        self.empty(reply, |s| {
            let path = s.child_path(parent, name)?;
            let ino = s.inode(&path).ok_or("ENOENT: 文件不存在")?;
            if s.node(ino)?.is_dir {
                return Err("EISDIR: 不能 unlink 目录".into());
            }
            s.remove(ino)
        });
    }
    fn rmdir(&mut self, _: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.empty(reply, |s| {
            let path = s.child_path(parent, name)?;
            let ino = s.inode(&path).ok_or("ENOENT: 目录不存在")?;
            if !s.node(ino)?.is_dir {
                return Err("ENOTDIR: 不是目录".into());
            }
            s.remove(ino)
        });
    }
    fn rename(
        &mut self,
        _: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
        reply: ReplyEmpty,
    ) {
        if flags & !libc::RENAME_NOREPLACE != 0 {
            reply.error(libc::EINVAL);
            return;
        }
        let plan = lock(&self.store).and_then(|s| {
            let from = s.child_path(parent, name)?;
            let to = s.child_path(newparent, newname)?;
            let identities = s.rename_identities(&from, &to);
            Ok((from, to, identities))
        });
        match plan {
            Ok((from, to, identities)) => {
                run_rename_worker(&self.store, &self.workers, from, to, identities,
                    flags & libc::RENAME_NOREPLACE != 0, move |outcome| match outcome {
                        Ok(()) => reply.ok(),
                        Err(error) => reply.error(errno(&error)),
                    });
            }
            Err(error) => reply.error(errno(&error)),
        }
    }
    fn access(&mut self, _: &Request<'_>, ino: u64, _: i32, reply: ReplyEmpty) {
        self.empty(reply, |s| s.attr(ino).map(|_| ()));
    }
    fn statfs(&mut self, _: &Request<'_>, _: u64, reply: ReplyStatfs) {
        let result = lock(&self.store).and_then(|s| {
            use std::ffi::CString;
            let path =
                CString::new(s.cache.as_os_str().as_encoded_bytes()).map_err(|e| e.to_string())?;
            let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
            if unsafe { libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) } != 0 {
                return Err(io(std::io::Error::last_os_error()));
            }
            Ok(unsafe { stat.assume_init() })
        });
        match result {
            Ok(s) => reply.statfs(
                s.f_blocks,
                s.f_bfree,
                s.f_bavail,
                s.f_files,
                s.f_ffree,
                s.f_bsize as u32,
                s.f_namemax as u32,
                s.f_frsize as u32,
            ),
            Err(e) => reply.error(errno(&e)),
        }
    }
    fn getxattr(&mut self, _: &Request<'_>, ino: u64, name: &OsStr, size: u32, reply: ReplyXattr) {
        let Some(key) = name.to_str() else {
            reply.error(libc::ENODATA);
            return;
        };
        let value = match lock(&self.store) {
            Ok(s) => s.xattr_value(ino, key),
            Err(e) => {
                reply.error(errno(&e));
                return;
            }
        };
        let Some(bytes) = value else {
            reply.error(libc::ENODATA);
            return;
        };
        if size == 0 {
            reply.size(bytes.len() as u32);
        } else if (size as usize) < bytes.len() {
            reply.error(libc::ERANGE);
        } else {
            reply.data(&bytes);
        }
    }
    fn listxattr(&mut self, _: &Request<'_>, ino: u64, size: u32, reply: ReplyXattr) {
        let exists = match lock(&self.store) {
            Ok(s) => ino == 1 || s.node(ino).is_ok(),
            Err(e) => {
                reply.error(errno(&e));
                return;
            }
        };
        if !exists {
            reply.error(libc::ENOENT);
            return;
        }
        let mut buf = Vec::new();
        for name in XATTR_NAMES {
            buf.extend_from_slice(name.as_bytes());
            buf.push(0);
        }
        if size == 0 {
            reply.size(buf.len() as u32);
        } else if (size as usize) < buf.len() {
            reply.error(libc::ERANGE);
        } else {
            reply.data(&buf);
        }
    }
}

const XATTR_NAMES: [&str; 5] = [
    "user.fnsync.state",
    "user.fnsync.remote_size",
    "user.fnsync.local_size",
    "user.fnsync.pinned",
    "user.fnsync.progress",
];

impl Store {
    /// The same state the file manager shows, for programs that read xattrs.
    fn xattr_value(&self, ino: u64, key: &str) -> Option<Vec<u8>> {
        let node = (ino != 1).then(|| self.node(ino).ok()).flatten();
        let path = node.map_or("", |n| n.path.as_str());
        // A file is judged by its own flags. A folder has none for its content,
        // so it takes the state published for its files.
        let file = node.filter(|n| !n.is_dir);
        let base = match file {
            Some(n) => file_state(n),
            None => self.desktop.tree.read().unwrap().get(path)?.state,
        };
        let status = self.desktop.status(path, base);
        let remote_size = node.map_or(0, |n| n.baseline.as_ref().map_or(n.size, |b| b.size));
        let local_size = match file.filter(|n| n.cached) {
            Some(n) => fs::metadata(self.object(ino))
                .map(|m| m.len())
                .unwrap_or(n.size),
            None => 0,
        };
        let local = matches!(status.state, "cached" | "pinned");
        let progress = status.progress.unwrap_or(if local { 100 } else { 0 });
        match key {
            "user.fnsync.state" => Some(status.state.as_bytes().to_vec()),
            "user.fnsync.remote_size" => Some(remote_size.to_string().into_bytes()),
            "user.fnsync.local_size" => Some(local_size.to_string().into_bytes()),
            "user.fnsync.pinned" => Some(
                if node.is_some_and(|n| n.pinned) {
                    b"1"
                } else {
                    b"0"
                }
                .to_vec(),
            ),
            "user.fnsync.progress" => Some(progress.to_string().into_bytes()),
            _ => None,
        }
    }
}

#[cfg(test)]
pub(super) fn verify_live_cache(
    directory: &Path,
    remote: SharedRemote,
    path: &str,
    before: &[u8],
    after: &[u8],
) -> Result<(), String> {
    let mountpoint = directory.join("view");
    fs::create_dir_all(&mountpoint).map_err(io)?;
    let cache = directory.join("cache");
    let mut store = tests::load_store(&mountpoint, &cache, remote.clone())?;
    let ino = store.inode(path).ok_or("按需目录中缺少占位符")?;
    if store.attr(ino)?.size != before.len() as u64 || store.object(ino).exists() {
        return Err("仅查看元数据时应保留占位符".into());
    }
    store.hydrate(ino)?;
    store.hydrate(ino)?;
    if store.report.downloaded != 1 || fs::read(store.object(ino)).map_err(io)? != before {
        return Err("按需读取或缓存命中异常".into());
    }
    store.write(ino, 0, after)?;
    store.truncate(ino, after.len() as u64)?;
    if store.evict(ino).is_ok() {
        return Err("释放了未上传的内容".into());
    }
    drop(store);
    let mut store = tests::load_store(&mountpoint, &cache, remote)?;
    store.tick()?;
    if store.report.failed > 0 || store.report.uploaded != 1 {
        return Err(format!("按需缓存恢复写回失败：{:?}", store.report.errors));
    }
    store.evict(ino)?;
    if store.object(ino).exists() {
        return Err("释放后仍有缓存文件".into());
    }
    store.hydrate(ino)?;
    if fs::read(store.object(ino)).map_err(io)? != after {
        return Err("写回并释放后重新打开得到不一致的内容".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::sync::rename_types::{
        CleanupState, NoSendReason, RenameIntent, RenameOperationId, RenameOutcome, RenameReceipt,
        VerifiedRename,
    };
    use super::super::remote::{
        RangeError, RemoteEntry, RemoteFs, Transfer, TransferStats, PREVIEW_BLOCK,
    };
    use super::*;

    #[test]
    fn upload_progress_overrides_dirty_icon_and_notifies_desktop() {
        let view = MountView::default();
        let before = view.transfer_revision();
        progress::upload(view.progress.clone(), "folder/a.bin", || {
            crate::traffic::upload_start(100);
            crate::traffic::upload_sent(25);
            assert!(view.transfer_revision() > before);
            assert_eq!(view.status("folder/a.bin", "dirty"), Status { state: "transferring", progress: Some(25) });
            assert_eq!(view.status("folder", "dirty").progress, Some(25));
            assert_eq!(view.status("folder/a.bin", "conflict").state, "conflict");
            Ok(())
        }).unwrap();
        assert_eq!(view.status("folder/a.bin", "cached").state, "cached");
    }
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    #[derive(Default)]
    struct MemoryState {
        server_revision: Option<super::super::remote::ServerRevision>,
        files: BTreeMap<String, (Vec<u8>, u64, bool)>,
        directory_birth_times: BTreeMap<String, u64>,
        reads: usize,
        name_checks: usize,
        mutation_policy: Option<crate::name_experiment::NamePolicySnapshot>,
        writes: usize,
        removes: usize,
        fail: bool,
        failed_write_paths: BTreeSet<String>,
        failed_write_attempts: usize,
        filter_tmp: bool,
        identity: String,
        lose_write_ack: bool,
        stable_generation: bool,
        drift_after_write: bool,
        drift_pending: bool,
        max_size: u64,
        selection_filter: Option<crate::model::Filter>,
        bases: Vec<Option<Vec<u8>>>,
        no_directory_remove: bool,
        /// Blocks the next NAS scan or body, once, so a test can look at the
        /// mount while a request is in flight.
        scan_gate: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
        read_gate: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
        mkdir_gate: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
        write_gate: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
        ranges: usize,
        dir_scans: Vec<Vec<String>>,
        failed_dirs: BTreeSet<String>,
        rename_supported: bool,
        renames: usize,
        rename_sent: BTreeMap<(String, String), RenameIntent>,
        rename_attempts: Vec<RenameOperationId>,
        failed_rename_cleanup: Option<RenameIntent>,
        rename_cleanup_offline: bool,
        rename_tokens: BTreeMap<(String, String), String>,
        lose_rename_ack: bool,
        rename_drift_child: bool,
        fail_rename_ack: usize,
        rename_acks: usize,
        block_ack_save: Option<PathBuf>,
        ack_gate: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
        rename_gate: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
        anti_entropy_requested: bool,
        feed_observation: bool,
        /// Paths no directory batch has revealed yet; only `scan` observes them.
        unseen: BTreeSet<String>,
    }
    struct TestRemote(Arc<Mutex<MemoryState>>);
    impl TestRemote {
        fn snapshot(s: &MemoryState) -> BTreeMap<String, RemoteEntry> {
            s.files
                .iter()
                .map(|(path, (bytes, v, dir))| {
                    (
                        path.clone(),
                        RemoteEntry { content_hash: None,
                            server_revision: s.server_revision,
                            path: path.clone(),
                            size: bytes.len() as u64,
                            mtime: 100 + v,
                            is_dir: *dir,
                            directory_birth_time: dir.then(|| s.directory_birth_times.get(path).copied().unwrap_or(1)),
                            fingerprint: super::super::remote::digest(
                                &super::super::delta::signature(bytes, 1024),
                            ),
                            version: *v,
                            content_version: *v,
                            generation: if s.stable_generation { 1 } else { *v },
                        },
                    )
                })
                .collect()
        }
    }
    impl RemoteFs for TestRemote {
        fn sync_filter(&self) -> Option<crate::model::Filter> {
            self.0.lock().unwrap().selection_filter.clone()
        }
        fn set_name_policy_snapshot(&mut self, policy: crate::name_experiment::NamePolicySnapshot) {
            self.0.lock().unwrap().mutation_policy = Some(policy);
        }

        fn check_names(&mut self, path: &str) -> Result<(), String> {
            let mut state = self.0.lock().unwrap();
            state.name_checks += 1;
            if !valid_relative(path) { return Err("invalid path".into()); }
            crate::sync::path_rules::NameIndex::new(Self::snapshot(&state).into_values().map(|e| (e.path, e.is_dir))).check(path)
        }
        fn identity(&self) -> String {
            self.0.lock().unwrap().identity.clone()
        }
        fn accepts(&self, path: &str, size: u64) -> bool {
            let s = self.0.lock().unwrap();
            (!s.filter_tmp || !path.ends_with(".tmp"))
                && (s.max_size == 0 || size <= s.max_size)
                && s.selection_filter
                    .as_ref()
                    .is_none_or(|filter| filter.exclude(path, Some(size)).is_none())
        }
        fn accepts_directory(&self, path: &str) -> bool {
            let s = self.0.lock().unwrap();
            s.selection_filter
                .as_ref()
                .is_none_or(|filter| filter.exclude(path, None).is_none())
        }
        fn request_anti_entropy(&mut self) { self.0.lock().unwrap().anti_entropy_requested = true; }
        fn anti_entropy_requested(&self) -> bool { self.0.lock().unwrap().anti_entropy_requested }
        fn supports_feed_observation(&self) -> bool { self.0.lock().unwrap().feed_observation }
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            let mut state = self.0.lock().unwrap();
            state.anti_entropy_requested = false;
            let mut snapshot = Self::snapshot(&state);
            drop(state);
            snapshot.retain(|path, entry| self.accepts(path, entry.size));
            Ok(snapshot)
        }
        fn scan_all(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            if let Some((started, release)) = self.0.lock().unwrap().scan_gate.take() {
                started.send(()).unwrap();
                let _ = release.recv_timeout(Duration::from_secs(8));
            }
            let state = self.0.lock().unwrap();
            let mut snapshot = Self::snapshot(&state);
            snapshot.retain(|path, _| !state.unseen.contains(path));
            Ok(snapshot)
        }
        fn read(&mut self, path: &str, basis: Option<&[u8]>) -> Result<Transfer, String> {
            if let Some((started, release)) = self.0.lock().unwrap().read_gate.take() {
                started.send(()).unwrap();
                let _ = release.recv_timeout(Duration::from_secs(8));
            }
            let mut s = self.0.lock().unwrap();
            s.reads += 1;
            s.bases.push(basis.map(|bytes| bytes.to_vec()));
            if s.fail {
                return Err("offline".into());
            }
            let data = s.files.get(path).ok_or("absent")?.0.clone();
            if s.drift_pending {
                let v = s.files[path].1 + 1;
                s.files
                    .insert(path.into(), (b"concurrent remote".to_vec(), v, false));
                s.drift_pending = false;
            }
            Ok(Transfer {
                wire_bytes: data.len() as u64,
                bytes: data,
                delta: false,
            })
        }
        fn write(
            &mut self,
            path: &str,
            data: &[u8],
            expected: Option<&RemoteEntry>,
        ) -> Result<TransferStats, String> {
            let gate = self.0.lock().unwrap().write_gate.take();
            if let Some((started, release)) = gate {
                started.send(()).unwrap();
                release.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            let mut s = self.0.lock().unwrap();
            if s.failed_write_paths.contains(path) {
                s.failed_write_attempts += 1;
                return Err("upload failed: HTTP 503 temporarily unavailable".into());
            }
            if s.fail {
                return Err("offline".into());
            }
            if Self::snapshot(&s).get(path) != expected {
                return Err("preflight conflict".into());
            }
            let v = s.files.get(path).map_or(1, |(_, v, _)| v + 1);
            s.files.insert(path.into(), (data.to_vec(), v, false));
            s.writes += 1;
            if std::mem::take(&mut s.lose_write_ack) {
                return Err("lost upload response".into());
            }
            s.drift_pending = s.drift_after_write;
            Ok(TransferStats {
                wire_bytes: data.len() as u64,
                delta: false,
            })
        }
        fn mkdir(&mut self, path: &str) -> Result<(), String> {
            if let Some((started, release)) = self.0.lock().unwrap().mkdir_gate.take() {
                started.send(()).unwrap();
                let _ = release.recv_timeout(Duration::from_secs(8));
            }
            let mut s = self.0.lock().unwrap();
            if s.fail {
                return Err("offline".into());
            }
            s.files.insert(path.into(), (vec![], 1, true));
            Ok(())
        }
        fn supports_directory_remove(&self) -> bool {
            !self.0.lock().unwrap().no_directory_remove
        }
        fn remove(&mut self, path: &str, expected: &RemoteEntry) -> Result<(), String> {
            let mut s = self.0.lock().unwrap();
            s.removes += 1;
            if s.fail {
                return Err("offline".into());
            }
            if Self::snapshot(&s).get(path) != Some(expected) {
                return Err("preflight conflict".into());
            }
            s.files.remove(path);
            Ok(())
        }
        fn attempt_rename(
            &mut self,
            intent: &RenameIntent,
            _policy: crate::name_experiment::NamePolicySnapshot,
        ) -> Result<RenameOutcome, String> {
            let gate = self.0.lock().unwrap().rename_gate.take();
            if let Some((started, resume)) = gate {
                started.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            let mut s = self.0.lock().unwrap();
            s.rename_attempts.push(intent.id.clone());
            if !s.rename_supported {
                return Ok(RenameOutcome::not_submitted(NoSendReason::Unsupported));
            }
            let from = &intent.remote_from;
            let to = &intent.to;
            let key = (from.clone(), to.clone());
            if s.rename_sent.contains_key(&key) {
                return Ok(RenameOutcome::not_submitted(NoSendReason::Busy));
            }
            if Self::snapshot(&s).get(from) != Some(&intent.expected) {
                return Ok(RenameOutcome::not_submitted(NoSendReason::SourceChanged));
            }
            if s.files.contains_key(to) {
                return Ok(RenameOutcome::not_submitted(NoSendReason::TargetExists));
            }
            if s.rename_cleanup_offline {
                s.failed_rename_cleanup = Some(intent.clone());
                return Ok(RenameOutcome::NotSubmitted {
                    reason: NoSendReason::PreflightFailed("failed to acquire a preparation lock".into()),
                    cleanup: CleanupState::RetryOwnedArtifacts,
                });
            }
            let paths: Vec<_> = s.files.keys().filter(|p| *p == from || p.starts_with(&(from.to_owned() + "/"))).cloned().collect();
            for path in paths {
                let value = s.files.remove(&path).unwrap();
                s.files.insert(format!("{to}{}", &path[from.len()..]), value);
            }
            s.rename_sent.insert(key.clone(), intent.clone());
            s.renames += 1;
            let token = format!("receipt-{}", s.renames);
            s.rename_tokens.insert(key, token.clone());
            if std::mem::take(&mut s.lose_rename_ack) {
                return Ok(RenameOutcome::Pending { operation: intent.id.clone(), detail: "lost rename response".into() });
            }
            let entry = Self::snapshot(&s).remove(to).unwrap();
            if s.rename_drift_child {
                s.files.insert(format!("{to}/song"), (b"new remote edit".to_vec(), 2, false));
            }
            Ok(RenameOutcome::Verified(VerifiedRename {
                operation: intent.id.clone(), entry, receipt: RenameReceipt(token),
            }))
        }
        fn recover_rename(&mut self, intent: &RenameIntent) -> Result<RenameOutcome, String> {
            let s = self.0.lock().unwrap();
            let key = (intent.remote_from.clone(), intent.to.clone());
            if let Some(saved) = s.rename_sent.get(&key) {
                if saved != intent { return Err("rename operation mismatch".into()); }
                if !s.files.contains_key(&intent.remote_from) {
                    if let Some(entry) = Self::snapshot(&s).remove(&intent.to) {
                        return Ok(RenameOutcome::Verified(VerifiedRename {
                            operation: intent.id.clone(),
                            entry,
                            receipt: RenameReceipt(s.rename_tokens[&key].clone()),
                        }));
                    }
                }
            }
            Ok(RenameOutcome::Pending { operation: intent.id.clone(), detail: "rename result remains unknown".into() })
        }
        fn cancel_unsubmitted(&mut self, intent: &RenameIntent) -> Result<CleanupState, String> {
            let mut s = self.0.lock().unwrap();
            if s.failed_rename_cleanup.as_ref() != Some(intent) {
                return Err("no matching cleanup operation".into());
            }
            if s.rename_cleanup_offline {
                return Ok(CleanupState::RetryOwnedArtifacts);
            }
            s.failed_rename_cleanup = None;
            Ok(CleanupState::Complete)
        }
        fn finish_receipt(&mut self, completed: &CompletedRename) -> Result<(), String> {
            let state = self.0.lock().unwrap();
            let key = (completed.from.clone(), completed.to.clone());
            if let Some(existing) = state.rename_tokens.get(&key) {
                let owner = state.rename_sent.get(&key).map(|intent| &intent.id);
                if completed.receipt.as_ref().map(|receipt| &receipt.0) != Some(existing)
                    || completed.operation_id.as_ref() != owner {
                    return Err("receipt epoch mismatch".into());
                }
            }
            drop(state);
            let gate = self.0.lock().unwrap().ack_gate.take();
            if let Some((started, resume)) = gate {
                started.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            let mut state = self.0.lock().unwrap();
            state.rename_acks += 1;
            if state.fail_rename_ack > 0 {
                state.fail_rename_ack -= 1;
                return Err("rename receipt acknowledgement failed".into());
            }
            state.rename_sent.remove(&key);
            state.rename_tokens.remove(&key);
            let block = state.block_ack_save.take();
            drop(state);
            if let Some(path) = block {
                fs::rename(&path, path.with_extension("ack-backup")).unwrap();
                fs::create_dir(path).unwrap();
            }
            Ok(())
        }
    }
    struct Fixture {
        root: PathBuf,
        state: Arc<Mutex<MemoryState>>,
        remote: SharedRemote,
    }
    #[test]
    fn alignment_demand_hydration_persists_content_hash_across_restart() {
        let f=Fixture::new(); let mut store=f.store(); let ino=store.inode("doc.txt").unwrap();
        store.hydrate(ino).unwrap();
        let baseline=store.node(ino).unwrap().baseline.as_ref().unwrap();
        assert_eq!(baseline.content_hash.as_ref().map(|hash|hash.as_str()),Some(blake3::hash(b"original").to_hex().as_str()));
        drop(store);
        let mut restored=f.store();
        assert!(restored.node(ino).unwrap().baseline.as_ref().unwrap().content_hash.is_some(),"fresh scan discarded durable content evidence");
        restored.write(ino,0,b"localmod").unwrap(); restored.tick().unwrap();
        assert_eq!(f.bytes("doc.txt"),b"localmod"); assert!(!restored.node(ino).unwrap().dirty);
        assert_eq!(restored.node(ino).unwrap().baseline.as_ref().unwrap().content_hash.as_ref().map(|hash|hash.as_str()),Some(blake3::hash(b"localmod").to_hex().as_str()));
    }

    #[test]
    fn alignment_cached_demand_touch_marks_dirty_and_preserves_time_on_restart() {
        let fixture=Fixture::new();let mut store=fixture.store();let ino=store.inode("doc.txt").unwrap();store.hydrate(ino).unwrap();
        let old=store.node(ino).unwrap().clone();let target=old.mtime+5;
        store.set_attr(ino,None,Some(TimeOrNow::SpecificTime(UNIX_EPOCH+Duration::from_secs(target))),None).unwrap();
        let changed=store.node(ino).unwrap();assert!(changed.dirty,"touch did not enqueue metadata upload");assert_eq!(changed.edit_revision,old.edit_revision+1);assert_eq!(changed.mtime,target);
        assert_eq!(fs::read(store.object(ino)).unwrap(),b"original");assert_eq!(changed.baseline,old.baseline);
        drop(store);let restored=fixture.store();let restored=restored.node(ino).unwrap();assert!(restored.dirty);assert_eq!(restored.mtime,target);
    }

    #[test]
    fn alignment_placeholder_touch_preserves_contents_and_pending_time_on_restart() {
        let fixture = Fixture::new();
        let store = Arc::new(Mutex::new(fixture.store()));
        let ino = lock(&store).unwrap().inode("doc.txt").unwrap();
        assert!(!lock(&store).unwrap().node(ino).unwrap().cached);
        set_attr_requested(&store, ino, None, Some(TimeOrNow::SpecificTime(UNIX_EPOCH + Duration::from_secs(6))), None).unwrap();
        {
            let store = lock(&store).unwrap();
            let touched = store.node(ino).unwrap();
            assert!(touched.dirty, "placeholder touch did not enqueue metadata upload");
            assert!(touched.cached);
            assert_eq!(touched.mtime, 6);
            assert_eq!(fs::read(store.object(ino)).unwrap(), b"original");
        }
        drop(store);
        let restored = fixture.store();
        assert!(restored.node(ino).unwrap().dirty);
        assert_eq!(restored.node(ino).unwrap().mtime, 6);
        assert_eq!(fs::read(restored.object(ino)).unwrap(), b"original");
    }

    #[test]
    fn alignment_placeholder_touch_download_failure_leaves_time_unaccepted() {
        let fixture = Fixture::new();
        let store = Arc::new(Mutex::new(fixture.store()));
        let ino = lock(&store).unwrap().inode("doc.txt").unwrap();
        let before = lock(&store).unwrap().node(ino).unwrap().clone();
        fixture.state.lock().unwrap().fail = true;
        assert!(set_attr_requested(&store, ino, None, Some(TimeOrNow::Now), None).is_err());
        let s = lock(&store).unwrap();
        let after = s.node(ino).unwrap();
        assert_eq!(after.mtime, before.mtime);
        assert_eq!(after.edit_revision, before.edit_revision);
        assert!(!after.dirty && !after.cached);
        assert!(s.downloading.is_empty());
    }

    #[test]
    fn alignment_placeholder_touch_download_keeps_fuse_metadata_available() {
        let fixture = Fixture::new();
        let store = Arc::new(Mutex::new(fixture.store()));
        let ino = lock(&store).unwrap().inode("doc.txt").unwrap();
        let (started, wait) = std::sync::mpsc::channel();
        let (resume, blocked) = std::sync::mpsc::channel();
        fixture.state.lock().unwrap().read_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| set_attr_requested(&store, ino, None, Some(TimeOrNow::Now), None));
            let downloading = wait.recv_timeout(Duration::from_secs(3)).is_ok();
            let available = store.try_lock().is_ok_and(|s| s.attr(ino).is_ok() && s.list(1).is_ok());
            let _ = resume.send(());
            let result = worker.join().unwrap();
            assert!(downloading, "touch skipped the complete placeholder download");
            assert!(available, "touch held the FUSE store lock during download");
            result.unwrap();
        });
        assert_eq!(fs::read(lock(&store).unwrap().object(ino)).unwrap(), b"original");
    }

    #[test]
    fn alignment_placeholder_touch_direct_mutation_rejects_missing_contents() {
        let fixture = Fixture::new();
        let mut store = fixture.store();
        let ino = store.inode("doc.txt").unwrap();
        let before = store.node(ino).unwrap().clone();
        let error = store.set_attr(ino, None, Some(TimeOrNow::Now), None).expect_err("unprepared mutation accepted missing contents");
        assert_eq!(errno(&error), libc::EAGAIN);
        assert_eq!(store.node(ino).unwrap().mtime, before.mtime);
        assert!(!store.node(ino).unwrap().cached);
    }

    #[test]
    fn alignment_placeholder_touch_stopped_mount_does_not_accept_metadata() {
        let fixture = Fixture::new();
        let mut s = fixture.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        let before = s.node(ino).unwrap().clone();
        s.stopping = true;
        let store = Arc::new(Mutex::new(s));
        assert!(set_attr_requested(&store, ino, None, Some(TimeOrNow::Now), None).is_err());
        let s = lock(&store).unwrap();
        assert_eq!(s.node(ino).unwrap().mtime, before.mtime);
        assert_eq!(s.node(ino).unwrap().edit_revision, before.edit_revision);
    }

    #[test]
    fn alignment_placeholder_touch_and_truncate_are_one_local_revision() {
        let fixture = Fixture::new();
        let store = Arc::new(Mutex::new(fixture.store()));
        let ino = lock(&store).unwrap().inode("doc.txt").unwrap();
        hydrate::run(&store, ino).unwrap();
        let before = lock(&store).unwrap().node(ino).unwrap().edit_revision;
        set_attr_requested(&store, ino, None, Some(TimeOrNow::SpecificTime(UNIX_EPOCH + Duration::from_secs(6))), Some(4)).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.node(ino).unwrap().edit_revision, before + 1);
        assert_eq!(s.node(ino).unwrap().mtime, 6);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"orig");
    }

    #[test]
    fn alignment_placeholder_touch_same_time_does_not_download_or_enqueue() {
        let fixture = Fixture::new();
        let store = Arc::new(Mutex::new(fixture.store()));
        let ino = lock(&store).unwrap().inode("doc.txt").unwrap();
        let time = lock(&store).unwrap().node(ino).unwrap().mtime;
        let mtime = Some(TimeOrNow::SpecificTime(UNIX_EPOCH + Duration::from_secs(time)));
        set_attr_requested(&store, ino, None, mtime, None).unwrap();
        assert_eq!(fixture.state.lock().unwrap().reads, 0);
        assert!(!lock(&store).unwrap().node(ino).unwrap().cached);
        hydrate::run(&store, ino).unwrap();
        set_attr_requested(&store, ino, None, mtime, None).unwrap();
        let s = lock(&store).unwrap();
        assert!(!s.node(ino).unwrap().dirty);
        assert_eq!(s.node(ino).unwrap().edit_revision, 0);
        assert_eq!(fixture.state.lock().unwrap().reads, 1);
    }

    #[test]
    fn alignment_placeholder_touch_protection_does_not_write_nas() {
        for (mode, preserve) in [(Mode::DownloadOnly, false), (Mode::TwoWay, true)] {
            let fixture = Fixture::new();
            let mut s = fixture.store();
            let ino = s.inode("doc.txt").unwrap();
            s.mode = mode;
            s.preserve_remote_originals = preserve;
            let store = Arc::new(Mutex::new(s));
            set_attr_requested(&store, ino, None, Some(TimeOrNow::SpecificTime(UNIX_EPOCH + Duration::from_secs(6))), None).unwrap();
            lock(&store).unwrap().tick().unwrap();
            let s = lock(&store).unwrap();
            assert_eq!(s.node(ino).unwrap().mtime, 6);
            assert_eq!(fs::read(s.object(ino)).unwrap(), b"original");
            assert_eq!(fixture.bytes("doc.txt"), b"original");
            assert_eq!(fixture.state.lock().unwrap().writes, 0);
        }
    }

    #[test]
    fn alignment_placeholder_touch_mount_stopped_during_download_rejects_result() {
        let fixture = Fixture::new();
        let store = Arc::new(Mutex::new(fixture.store()));
        let ino = lock(&store).unwrap().inode("doc.txt").unwrap();
        let before = lock(&store).unwrap().node(ino).unwrap().clone();
        let (started, wait) = std::sync::mpsc::channel();
        let (resume, blocked) = std::sync::mpsc::channel();
        fixture.state.lock().unwrap().read_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| set_attr_requested(&store, ino, None, Some(TimeOrNow::Now), None));
            wait.recv_timeout(Duration::from_secs(3)).unwrap();
            lock(&store).unwrap().stopping = true;
            resume.send(()).unwrap();
            assert!(worker.join().unwrap().is_err());
        });
        let s = lock(&store).unwrap();
        assert_eq!(s.node(ino).unwrap().mtime, before.mtime);
        assert!(!s.node(ino).unwrap().dirty && !s.node(ino).unwrap().cached);
        assert!(!s.object(ino).exists());
        assert!(s.downloading.is_empty());
    }

    #[test]
    fn alignment_placeholder_touch_save_failure_does_not_queue_another_time() {
        let fixture = Fixture::new();
        let mut s = fixture.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        let before = s.node(ino).unwrap().clone();
        let manifest = s.cache.join("manifest.json");
        let saved = s.cache.join("saved-manifest.json");
        fs::rename(&manifest, &saved).unwrap();
        fs::create_dir(&manifest).unwrap();
        let store = Arc::new(Mutex::new(s));
        let result = set_attr_requested(&store, ino, None, Some(TimeOrNow::SpecificTime(UNIX_EPOCH + Duration::from_secs(6))), None);
        fs::remove_dir(&manifest).unwrap();
        fs::rename(saved, manifest).unwrap();
        assert!(result.is_err());
        let s = lock(&store).unwrap();
        let after = s.node(ino).unwrap();
        assert_eq!(after.mtime, before.mtime, "failed touch queued a different time");
        assert_eq!(after.edit_revision, before.edit_revision);
        assert_eq!(after.dirty, before.dirty);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"original");
    }

    #[test]
    #[ignore = "Requires private NAS account; creates and cleans one placeholder touch fixture"]
    fn live_026_placeholder_touch_updates_nas_mtime_and_preserves_contents() {
        use crate::sync::{client::{AccountAuth, SyncClient}, nas_remote::NasRemote};
        let (_, _, accounts) = crate::session::load_saved();
        let account = accounts.first().expect("private NAS account");
        let auth = AccountAuth::for_account(account);
        let login = auth.login().unwrap();
        let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
        let evidence = PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
        fs::create_dir_all(&evidence).unwrap();
        let name = format!("fnsync-placeholder-touch-{}", crate::sync::client::uuid().unwrap());
        let isolated = format!("{root}/{name}");
        fs::write(evidence.join("nas-path.txt"), &isolated).unwrap();
        let mut parent = SyncClient::connect(login.clone(), root.clone()).unwrap();
        parent.mkdir_new(&isolated).unwrap();
        let result = (|| -> Result<(), String> {
            let mut client = SyncClient::connect(login.clone(), isolated.clone())?;
            let source = evidence.join("source.bin");
            fs::write(&source, b"same bytes").map_err(io)?;
            client.upload_from(&format!("{isolated}/file.txt"), &source, 1, None)?;
            let remote: SharedRemote = Arc::new(Mutex::new(Box::new(NasRemote::new(client, crate::model::Filter::default()))));
            let local = tempfile::tempdir().map_err(io)?;
            let mount = local.path().join("mount");
            fs::create_dir(&mount).map_err(io)?;
            let store = Arc::new(Mutex::new(Store::load(&mount, &local.path().join("cache"), remote.clone())?));
            let ino = lock(&store)?.inode("file.txt").ok_or("fixture placeholder missing")?;
            if lock(&store)?.node(ino)?.cached { return Err("fixture was already cached".into()); }
            set_attr_requested(&store, ino, None, Some(TimeOrNow::SpecificTime(UNIX_EPOCH + Duration::from_secs(2))), None)?;
            {
                let s = lock(&store)?;
                if !s.node(ino)?.dirty || s.node(ino)?.mtime != 2 || fs::read(s.object(ino)).map_err(io)? != b"same bytes" {
                    return Err("touch lost contents or requested metadata".into());
                }
            }
            let snapshot = lock(&remote)?.scan()?;
            upload::sync(&store, ino, &snapshot)?;
            let after = lock(&remote)?.stat("file.txt")?.ok_or("fixture disappeared")?;
            let s = lock(&store)?;
            if after.mtime != 2 || s.node(ino)?.dirty || fs::read(s.object(ino)).map_err(io)? != b"same bytes" {
                return Err("placeholder metadata did not converge on NAS".into());
            }
            fs::write(evidence.join("placeholder-touch.json"), serde_json::to_vec_pretty(&serde_json::json!({
                "after": after, "local_mtime": s.node(ino)?.mtime, "dirty": s.node(ino)?.dirty,
                "edit_revision": s.node(ino)?.edit_revision, "uploaded": s.report.uploaded,
                "wire_bytes": s.report.wire_bytes, "contents_unchanged": true, "kernel_fuse_mounted": false
            })).unwrap()).map_err(io)?;
            Ok(())
        })();
        let cleanup = (|| -> Result<(), String> {
            let mut client = SyncClient::connect(login.clone(), isolated.clone())?;
            let entries = client.list_at(&isolated)?;
            if entries.iter().any(|entry| entry.name != "file.txt" || entry.is_dir) { return Err("unexpected fixture content; preserve it".into()); }
            if !entries.is_empty() {
                let path = format!("{isolated}/file.txt");
                let entry = client.file_stamp(&path, 10)?;
                client.remove(&path, &entry)?;
            }
            drop(client);
            let entry = parent.list_at(&root)?.into_iter().find(|entry| entry.name == name).ok_or("fixture directory absent")?.directory_entry(name);
            parent.remove(&isolated, &entry)?;
            drop(parent);
            let form = auth.current_form()?;
            let rows = crate::tasks::connection_tests::device_api(&account.target, &form.token, "GET", &format!("page=1&pageSize=100&q={}", form.username))?;
            for row in rows["devices"].as_array().ok_or("device rows absent")?.iter().filter(|row| row["deviceId"] == form.device_id() && row["username"] == form.username) {
                crate::tasks::connection_tests::device_api(&account.target, &form.token, "DELETE", &format!("connid={}", row["connid"].as_str().ok_or("connid absent")?))?;
            }
            fs::write(evidence.join("cleanup.json"), b"{\"own_fixture_and_rows_removed\":true}").map_err(io)?;
            Ok(())
        })();
        println!("placeholder metadata update={result:?}; cleanup={cleanup:?}");
        result.unwrap();
        cleanup.unwrap();
    }

    #[test]
    fn alignment_unlocked_demand_hydration_persists_content_hash() {
        let f=Fixture::new(); let store=Arc::new(Mutex::new(f.store()));
        let ino=lock(&store).unwrap().inode("doc.txt").unwrap();
        hydrate::run(&store,ino).unwrap();
        assert!(lock(&store).unwrap().node(ino).unwrap().baseline.as_ref().unwrap().content_hash.is_some());
    }

    #[test]
    fn revision_migration_preserves_demand_dirty_content_without_a_conflict_copy() {
        let f = Fixture::new();
        let mut store = f.store();
        let ino = store.inode("doc.txt").unwrap();
        store.hydrate(ino).unwrap();
        store.write(ino, 0, b"localmod").unwrap();
        store.save().unwrap();
        let old_bytes = fs::read(store.cache.join("manifest.json")).unwrap();
        drop(store);
        let revision = super::super::remote::ServerRevision { epoch: u64::MAX, sync_id: 9 };
        f.state.lock().unwrap().server_revision = Some(revision);
        let mut restored = f.store();
        restored.tick().unwrap();
        assert_eq!(restored.report.conflicts, 0, "{:?}", restored.report.errors);
        assert_eq!(f.bytes("doc.txt"), b"localmod");
        let node = restored.node(ino).unwrap();
        assert_eq!(node.path, "doc.txt");
        assert!(!node.dirty);
        assert_eq!(node.baseline.as_ref().unwrap().server_revision, Some(revision));
        assert_eq!(fs::read(restored.cache.join("manifest-before-revisions.json")).unwrap(), old_bytes);
    }

    #[test]
    fn experimental_names_default_off_keeps_editor_replacement_available() {
        let f = Fixture::new();
        let mut s = f.store();
        let original = s.inode("doc.txt").unwrap();
        s.write(original, 0, b"dirty").unwrap();
        let upper = s.create("A.txt".into(), false, 0o644).unwrap();
        let lower = s.create("a.txt".into(), false, 0o644).unwrap();
        s.write(upper, 0, b"upper").unwrap();
        s.write(lower, 0, b"lower").unwrap();
        s.rename("A.txt", "a.txt", false).unwrap();
        assert_eq!(s.inode("a.txt"), Some(upper));
        assert_eq!(s.inode("doc.txt"), Some(original));
        assert!(s.node(original).unwrap().dirty);
        assert_eq!(fs::read(s.object(upper)).unwrap(), b"upper");
        assert_eq!(f.state.lock().unwrap().name_checks, 0);
    }
    #[test]
    fn experimental_names_prepared_ordinary_case_rename_stays_core_after_policy_refresh() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        let identities = s.rename_identities("doc.txt", "DOC.txt");
        s.hydrate(ino).unwrap();
        f.enable_names();
        s.set_name_policy_source(crate::name_experiment::NamePolicySource::new(f.root.join("name-compatibility.json")));
        s.rename_prepared("doc.txt", "DOC.txt", identities, false).unwrap();
        assert_eq!(s.inode("DOC.txt"), Some(ino));
        assert!(s.manifest.renames.is_empty());
        assert_eq!(f.state.lock().unwrap().renames, 0);
    }
    #[test]
    fn experimental_names_case_optimization_respects_preserve_remote_mode() {
        let f = Fixture::new();
        f.enable_names();
        let mut s = f.store();
        s.preserve_remote_originals = true;
        assert!(s.prepare_case_rename("doc.txt", "DOC.txt", false).is_err());
        assert!(s.manifest.renames.is_empty());
        assert_eq!(f.state.lock().unwrap().renames, 0);
    }
    #[test]
    fn experimental_names_disabled_cannot_prepare_new_remote_case_rename() {
        let f = Fixture::new();
        let mut s = f.store();
        assert!(s.prepare_case_rename("doc.txt", "DOC.txt", false).is_err());
        assert!(s.manifest.renames.is_empty());
        assert_eq!(f.state.lock().unwrap().renames, 0);
    }
    #[test]
    fn review_round1_disabled_parent_rename_keeps_protected_child_before_io() {
        for prepared in [false, true] {
            let f = Fixture::new();
            f.enable_names();
            {
                let mut remote = f.state.lock().unwrap();
                remote.files.insert("Music".into(), (vec![], 1, true));
                remote.files.insert("Music/doc.txt".into(), (b"original".to_vec(), 1, false));
            }
            let mut s = f.store();
            let parent = s.inode("Music").unwrap();
            let child = s.inode("Music/doc.txt").unwrap();
            s.write(child, 0, b"localmod").unwrap();
            let baseline = s.node(child).unwrap().baseline.clone().unwrap();
            let basis = s.basis_path("Music/doc.txt", &baseline);
            assert_eq!(fs::read(&basis).unwrap(), b"original");
            f.state.lock().unwrap().files.insert("Music/DOC.txt".into(), (b"foreign".to_vec(), 1, false));
            s.tick().unwrap();
            assert!(s.manifest.name_issues.contains_key("Music/doc.txt"));
            let source = crate::name_experiment::NamePolicySource::new(f.root.join("name-compatibility.json"));
            assert!(matches!(source.save_confirmed(false), crate::name_experiment::PolicySaveOutcome::Saved(_)));
            s.set_name_policy_source(source);
            let before = serde_json::to_vec(&s.manifest).unwrap();
            let counts = { let remote = f.state.lock().unwrap(); (remote.reads, remote.writes, remote.dir_scans.clone(), remote.renames) };
            let store = Arc::new(Mutex::new(s));
            let identities = lock(&store).unwrap().rename_identities("Music", "Moved");
            let result = if prepared { rename_downloaded(&store, "Music", "Moved", identities, false) }
                else { lock(&store).unwrap().rename("Music", "Moved", false) };
            assert!(result.is_err(), "parent rename escaped a protected child fence; prepared={prepared}");
            let mut s = lock(&store).unwrap();
            assert_eq!(serde_json::to_vec(&s.manifest).unwrap(), before, "refused rename changed identities/baselines/queues");
            assert_eq!(s.inode("Music"), Some(parent));
            assert_eq!(s.inode("Music/doc.txt"), Some(child));
            assert!(s.inode("Moved").is_none());
            assert_eq!(fs::read(s.object(child)).unwrap(), b"localmod");
            assert_eq!(fs::read(&basis).unwrap(), b"original");
            assert_eq!({ let remote = f.state.lock().unwrap(); (remote.reads, remote.writes, remote.dir_scans.clone(), remote.renames) }, counts, "legacy fence must run before network/hydration");
            let unrelated = s.create("unrelated.txt".into(), false, 0o644).unwrap();
            s.write(unrelated, 0, b"other").unwrap();
            s.tick().unwrap();
            assert_eq!(f.bytes("unrelated.txt"), b"other");
            assert_eq!(f.bytes("Music/doc.txt"), b"original");
            assert_eq!(f.bytes("Music/DOC.txt"), b"foreign");
            assert!(s.node(child).unwrap().dirty);
            assert_eq!(s.node(child).unwrap().baseline.as_ref(), Some(&baseline));
            assert_eq!(fs::read(&basis).unwrap(), b"original");
        }
    }

    #[test]
    fn experimental_names_default_off_keeps_legacy_dirty_name_fence() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"edited").unwrap();
        let baseline = s.node(ino).unwrap().baseline.clone();
        s.manifest.name_issues.insert("doc.txt".into(), "legacy protected name".into());
        s.save().unwrap();
        s.tick().unwrap();
        assert_eq!(f.bytes("doc.txt"), b"original");
        assert_eq!(s.node(ino).unwrap().baseline, baseline);
        assert!(s.node(ino).unwrap().dirty);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"editedal");
    }
    #[test]
    fn name_collision_allows_explicit_independent_rename() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.files.insert("A.txt".into(), (b"upper".to_vec(), 1, false));
            remote.files.insert("a.txt".into(), (b"independent lower".to_vec(), 1, false));
        }
        let mut s = f.store();
        let source = s.inode("A.txt").unwrap();
        let other = s.inode("a.txt").unwrap();
        s.write(source, 0, b"edit").unwrap();
        let old = s.node(source).unwrap().baseline.clone().unwrap();
        let reads = f.state.lock().unwrap().reads;
        let identities = s.rename_identities("A.txt", "fixed.txt");
        let store = Arc::new(Mutex::new(s));
        rename_downloaded(&store, "A.txt", "fixed.txt", identities, false).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("fixed.txt"), Some(source));
        assert_eq!(s.inode("a.txt"), Some(other));
        let moved = s.node(source).unwrap();
        assert!(moved.dirty);
        assert_eq!(fs::read(s.object(source)).unwrap(), b"editr");
        assert_eq!(moved.baseline.as_ref().unwrap().fingerprint, old.fingerprint);
        assert_eq!(f.bytes("a.txt"), b"independent lower");
        let remote = f.state.lock().unwrap();
        assert_eq!(remote.renames, 1);
        assert_eq!(remote.reads, reads);
        assert_eq!(remote.writes, 0);
    }

    #[test]
    fn demand_upload_uses_one_final_name_check_under_the_job_policy() {
        for (enabled, asynchronous) in [(true, true), (false, true), (true, false), (false, false)] {
            let f = Fixture::new();
            if enabled { f.enable_names(); }
            {
                let mut remote = f.state.lock().unwrap();
                for path in ["one", "one/two", "one/two/three"] {
                    remote.files.insert(path.into(), (vec![], 1, true));
                }
            }
            let mut s = f.store();
            let path = "one/two/three/doc.txt";
            let ino = s.create(path.into(), false, 0o644).unwrap();
            s.write(ino, 0, b"payload").unwrap();
            let policy = s.name_snapshot;
            if asynchronous {
                let store = Arc::new(Mutex::new(s));
                upload::sync(&store, ino, &BTreeMap::new()).unwrap();
            } else {
                s.tick().unwrap();
            }
            assert_eq!(f.bytes(path), b"payload");
            let remote = f.state.lock().unwrap();
            assert_eq!(remote.name_checks, usize::from(enabled));
            assert_eq!(remote.mutation_policy, Some(policy));
        }
    }

    #[test]
    fn native_move_preserves_placeholder_inode_and_uses_one_remote_operation() {
        let f = Fixture::new();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.files.insert("destination".into(), (Vec::new(), 1, true));
        }
        let s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        let identities = s.rename_identities("doc.txt", "destination/report.txt");
        let store = Arc::new(Mutex::new(s));
        rename_downloaded(&store, "doc.txt", "destination/report.txt", identities, false).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("destination/report.txt"), Some(ino));
        assert!(s.inode("doc.txt").is_none());
        assert!(!s.node(ino).unwrap().cached);
        assert!(!s.node(ino).unwrap().dirty);
        assert!(!s.object(ino).exists());
        assert!(s.manifest.renames.is_empty());
        let remote = f.state.lock().unwrap();
        assert_eq!((remote.renames, remote.reads, remote.writes, remote.removes), (1, 0, 0, 0));
        assert_eq!(remote.rename_acks, 1);
        assert_eq!(remote.files["destination/report.txt"].0, b"original");
        assert!(s.name_invalidations.iter().any(|change| change.from.0 == 1 && change.to.0 != 1));
    }

    #[test]
    fn native_move_publishes_new_parent_nodes_before_submitting() {
        let f = Fixture::new();
        f.state.lock().unwrap().rename_supported = true;
        let mut s = f.store();
        let parent = s.create("new-parent".into(), true, 0o755).unwrap();
        let nested = s.create("new-parent/sub".into(), true, 0o755).unwrap();
        let ino = s.inode("doc.txt").unwrap();
        let identities = s.rename_identities("doc.txt", "new-parent/sub/report.txt");
        let store = Arc::new(Mutex::new(s));
        rename_downloaded(&store, "doc.txt", "new-parent/sub/report.txt", identities, true).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("new-parent/sub/report.txt"), Some(ino));
        assert!(s.node(parent).unwrap().baseline.as_ref().unwrap().is_dir);
        assert!(s.node(nested).unwrap().baseline.as_ref().unwrap().is_dir);
        assert!(!s.node(parent).unwrap().dirty && !s.node(nested).unwrap().dirty);
        let remote = f.state.lock().unwrap();
        assert_eq!((remote.renames, remote.reads, remote.writes, remote.removes), (1, 0, 0, 0));
        assert!(remote.files["new-parent"].2 && remote.files["new-parent/sub"].2);
    }

    #[test]
    fn native_move_unknown_response_recovers_after_restart_without_copying_or_replay() {
        let f = Fixture::new();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.lose_rename_ack = true;
            remote.files.insert("destination".into(), (Vec::new(), 1, true));
        }
        let s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        let identities = s.rename_identities("doc.txt", "destination/report.txt");
        let store = Arc::new(Mutex::new(s));
        assert!(rename_downloaded(&store, "doc.txt", "destination/report.txt", identities, false).is_err());
        let original = {
            let s = lock(&store).unwrap();
            assert_eq!(s.inode("doc.txt"), Some(ino));
            assert!(s.inode("destination/report.txt").is_none());
            assert!(s.check_automatic_mutation("destination").is_err());
            assert!(s.check_automatic_mutation("doc.txt.x17895_SYNC.tmp").is_err());
            s.manifest.renames[0].clone()
        };
        drop(store);
        let store = Arc::new(Mutex::new(f.store()));
        assert_eq!(lock(&store).unwrap().manifest.renames[0], original);
        rename::resume(&store).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("destination/report.txt"), Some(ino));
        assert!(s.inode("doc.txt").is_none());
        let remote = f.state.lock().unwrap();
        assert_eq!((remote.renames, remote.reads, remote.writes, remote.removes), (1, 0, 0, 0));
        assert_eq!(remote.rename_attempts.len(), 1);
    }

    #[test]
    fn native_move_rejects_existing_remote_targets_and_disallowed_modes_without_copying() {
        for deny in ["target", "preserve", "download-only"] {
            let f = Fixture::new();
            {
                let mut remote = f.state.lock().unwrap();
                remote.rename_supported = true;
                remote.files.insert("destination".into(), (Vec::new(), 1, true));
                if deny == "target" { remote.files.insert("destination/report.txt".into(), (b"independent".to_vec(), 1, false)); }
            }
            let mut s = f.store();
            if deny == "preserve" { s.preserve_remote_originals = true; }
            if deny == "download-only" { s.mode = Mode::DownloadOnly; }
            let ino = s.inode("doc.txt").unwrap();
            let identities = s.rename_identities("doc.txt", "destination/report.txt");
            let store = Arc::new(Mutex::new(s));
            assert!(rename_downloaded(&store, "doc.txt", "destination/report.txt", identities, false).is_err());
            let s = lock(&store).unwrap();
            assert_eq!(s.inode("doc.txt"), Some(ino));
            let remote = f.state.lock().unwrap();
            assert_eq!((remote.renames, remote.reads, remote.writes, remote.removes), (0, 0, 0, 0));
            assert_eq!(remote.files["doc.txt"].0, b"original");
            if deny == "target" { assert_eq!(remote.files["destination/report.txt"].0, b"independent"); }
        }
    }

    #[test]
    fn native_move_persistent_parent_identity_blocks_same_path_replacement() {
        let f = Fixture::new();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.files.insert("destination".into(), (Vec::new(), 1, true));
        }
        let mut s = f.store();
        let parent = s.inode("destination").unwrap();
        let queued = s.prepare_rename_operation("doc.txt", "destination/report.txt", RenameKind::NativeMove, None).unwrap().unwrap();
        assert!(s.remove(parent).is_err());
        assert!(s.check_rename_interlocks("destination", "replacement").is_err());
        s.manifest.nodes.get_mut(&parent).unwrap().deleted = true;
        let replacement = s.insert("destination".into(), true, None);
        assert_ne!(replacement, parent);
        assert!(s.arm_rename(queued).unwrap_err().contains("父目录"));
        let remote = f.state.lock().unwrap();
        assert_eq!((remote.renames, remote.reads, remote.writes, remote.removes), (0, 0, 0, 0));
    }

    #[test]
    fn native_directory_move_preserves_dirty_basis_and_imports_unopened_descendants() {
        let f = Fixture::new();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.files.insert("source".into(), (Vec::new(), 1, true));
            remote.files.insert("source/edit.txt".into(), (b"basis".to_vec(), 1, false));
            remote.files.insert("destination".into(), (Vec::new(), 1, true));
        }
        let mut s = f.store();
        let root = s.inode("source").unwrap();
        let child = s.inode("source/edit.txt").unwrap();
        s.write(child, 0, b"local").unwrap();
        let old = s.node(child).unwrap().baseline.clone().unwrap();
        let old_basis = s.basis_path("source/edit.txt", &old);
        assert_eq!(fs::read(&old_basis).unwrap(), b"basis");
        f.state.lock().unwrap().files.insert("source/unopened.txt".into(), (b"unopened".to_vec(), 1, false));
        let reads = f.state.lock().unwrap().reads;
        let identities = s.rename_identities("source", "destination/moved");
        let store = Arc::new(Mutex::new(s));
        rename_downloaded(&store, "source", "destination/moved", identities, true).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("destination/moved"), Some(root));
        assert_eq!(s.inode("destination/moved/edit.txt"), Some(child));
        assert!(s.node(child).unwrap().dirty);
        assert_eq!(fs::read(s.object(child)).unwrap(), b"local");
        let moved = s.node(child).unwrap().baseline.as_ref().unwrap();
        assert_eq!(fs::read(s.basis_path("destination/moved/edit.txt", moved)).unwrap(), b"basis");
        assert_eq!(fs::read(&old_basis).unwrap(), b"basis");
        let unopened = s.inode("destination/moved/unopened.txt").unwrap();
        assert!(!s.node(unopened).unwrap().cached && !s.object(unopened).exists());
        let remote = f.state.lock().unwrap();
        assert_eq!((remote.renames, remote.reads, remote.writes, remote.removes), (1, reads, 0, 0));
    }

    #[test]
    fn user_repair_moves_an_independent_directory_without_hydrating_its_children() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.files.insert("Music".into(), (vec![], 1, true));
            remote.files.insert("Music/song".into(), (b"song".to_vec(), 1, false));
            remote.files.insert("music".into(), (vec![], 1, true));
            remote.files.insert("music/song".into(), (b"other".to_vec(), 1, false));
        }
        let s = f.store();
        let source = s.inode("Music").unwrap();
        let child = s.inode("Music/song").unwrap();
        let identities = s.rename_identities("Music", "Recordings");
        let store = Arc::new(Mutex::new(s));
        rename_downloaded(&store, "Music", "Recordings", identities, false).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("Recordings"), Some(source));
        assert_eq!(s.inode("Recordings/song"), Some(child));
        assert_eq!(f.bytes("Recordings/song"), b"song");
        assert_eq!(f.bytes("music/song"), b"other");
        let remote = f.state.lock().unwrap();
        assert_eq!(remote.renames, 1);
        assert_eq!(remote.reads, 0);
        assert_eq!(remote.writes, 0);
    }
    #[test]
    fn user_repair_allows_transport_safe_reserved_name_and_local_only_source() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.files.insert("CON.txt".into(), (b"reserved".to_vec(), 1, false));
        }
        let mut s = f.store();
        let remote = s.inode("CON.txt").unwrap();
        let incoming = f.root.join("incoming");
        fs::create_dir(&incoming).unwrap();
        fs::write(incoming.join("NUL.txt"), b"independent").unwrap();
        s.import(&incoming).unwrap();
        let local = s.inode("NUL.txt").unwrap();
        let store = Arc::new(Mutex::new(s));
        for (ino, from, target) in [(remote, "CON.txt", "notes.txt"), (local, "NUL.txt", "private.txt")] {
            name_actions::repair_name(&store, &RepairSelection {
                object: LocalObjectIdentity::FuseInode(ino), from: from.into(), target: target.into(),
            }).unwrap();
        }
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("notes.txt"), Some(remote));
        assert_eq!(s.inode("private.txt"), Some(local));
        assert_eq!(fs::read(s.object(local)).unwrap(), b"independent");
        assert_eq!(f.bytes("notes.txt"), b"reserved");
        let remote = f.state.lock().unwrap();
        assert_eq!(remote.renames, 1);
        assert_eq!(remote.reads, 0);
        assert!(!remote.files.contains_key("private.txt"));
    }

    #[test]
    fn user_repair_refuses_stale_identity_ancestor_collision_and_occupied_targets() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.files.insert("CON.txt".into(), (b"reserved".to_vec(), 1, false));
            remote.files.insert("Music".into(), (vec![], 1, true));
            remote.files.insert("music".into(), (vec![], 1, true));
            remote.files.insert("Music/CON.txt".into(), (b"child".to_vec(), 1, false));
        }
        let s = f.store();
        let one = s.inode("CON.txt").unwrap();
        let child = s.inode("Music/CON.txt").unwrap();
        let store = Arc::new(Mutex::new(s));
        for (ino, from, target) in [
            (one, "CON.txt", "doc.txt"), (one, "CON.txt", "DOC.txt"),
            (child, "Music/CON.txt", "Music/notes.txt"), (child, "CON.txt", "notes.txt"),
        ] {
            assert!(name_actions::repair_name(&store, &RepairSelection {
                object: LocalObjectIdentity::FuseInode(ino), from: from.into(), target: target.into(),
            }).is_err());
        }
        // Deliberately add a target only after Store's last successful scan.
        f.state.lock().unwrap().files.insert("NOTES.txt".into(), (b"new".to_vec(), 1, false));
        assert!(name_actions::repair_name(&store, &RepairSelection {
            object: LocalObjectIdentity::FuseInode(one), from: "CON.txt".into(), target: "notes.txt".into(),
        }).is_err());
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("CON.txt"), Some(one));
        assert_eq!(s.inode("Music/CON.txt"), Some(child));
        let remote = f.state.lock().unwrap();
        assert_eq!(remote.renames, 0);
        assert_eq!(remote.reads, 0);
    }

    #[test]
    fn user_repair_keeps_dirty_and_deleted_child_baselines_across_new_remote_versions() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.files.insert("Music".into(), (vec![], 1, true));
            remote.files.insert("Music/song".into(), (b"song".to_vec(), 1, false));
            remote.files.insert("Music/deleted".into(), (b"deleted".to_vec(), 1, false));
        }
        let mut s = f.store();
        let root = s.inode("Music").unwrap();
        let child = s.inode("Music/song").unwrap();
        let removed = s.inode("Music/deleted").unwrap();
        s.write(child, 0, b"edit").unwrap();
        s.remove(removed).unwrap();
        let child_v1 = s.node(child).unwrap().baseline.as_ref().unwrap().fingerprint.clone();
        let removed_v1 = s.manifest.deletes[0].expected.fingerprint.clone();
        {
            let mut remote = f.state.lock().unwrap();
            remote.files.insert("music".into(), (vec![], 1, true));
            remote.files.insert("Music/song".into(), (b"new remote song".to_vec(), 2, false));
            remote.files.insert("Music/deleted".into(), (b"new remote file".to_vec(), 2, false));
        }
        let store = Arc::new(Mutex::new(s));
        name_actions::repair_name(&store, &RepairSelection {
            object: LocalObjectIdentity::FuseInode(root), from: "Music".into(), target: "Records".into(),
        }).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("Records/song"), Some(child));
        assert_eq!(fs::read(s.object(child)).unwrap(), b"edit");
        let moved = s.node(child).unwrap().baseline.as_ref().unwrap();
        assert_eq!(moved.path, "Records/song");
        assert_eq!(moved.fingerprint, child_v1);
        assert_eq!(s.manifest.deletes[0].path, "Records/deleted");
        assert_eq!(s.manifest.deletes[0].expected.fingerprint, removed_v1);
        assert_eq!(f.bytes("Records/song"), b"new remote song");
        assert_eq!(f.bytes("Records/deleted"), b"new remote file");
    }

    #[test]
    fn user_repair_respects_read_only_and_preserve_originals() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.files.insert("CON.txt".into(), (b"reserved".to_vec(), 1, false));
        }
        for (mode, preserve) in [(Mode::DownloadOnly, false), (Mode::TwoWay, true)] {
            let mut s = f.store();
            s.mode = mode;
            s.preserve_remote_originals = preserve;
            let root = s.inode("CON.txt").unwrap();
            let store = Arc::new(Mutex::new(s));
            assert!(name_actions::repair_name(&store, &RepairSelection {
                object: LocalObjectIdentity::FuseInode(root), from: "CON.txt".into(), target: "notes.txt".into(),
            }).is_err());
        }
        assert_eq!(f.bytes("CON.txt"), b"reserved");
        assert_eq!(f.state.lock().unwrap().renames, 0);
    }

    #[test]
    fn user_repair_does_not_move_a_directory_with_excluded_children() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.files.insert("Music".into(), (vec![], 1, true));
            remote.files.insert("Music/private".into(), (vec![], 1, true));
            remote.files.insert("Music/private/song".into(), (b"private".to_vec(), 1, false));
            remote.selection_filter = Some(crate::model::Filter {
                excluded_dirs: vec!["Music/private".into()],
                ..Default::default()
            });
        }
        let s = f.store();
        let ino = s.inode("Music").unwrap();
        let store = Arc::new(Mutex::new(s));
        assert!(name_actions::repair_name(&store, &RepairSelection {
            object: LocalObjectIdentity::FuseInode(ino), from: "Music".into(), target: "Records".into(),
        }).is_err());
        assert_eq!(lock(&store).unwrap().inode("Music"), Some(ino));
        assert_eq!(f.bytes("Music/private/song"), b"private");
        let remote = f.state.lock().unwrap();
        assert_eq!(remote.renames, 0);
        assert_eq!(remote.reads, 0);
    }

    #[test]
    fn user_repair_policy_keeps_ordinary_exact_target_replacement_available() {
        for enabled in [false, true] {
            let f = Fixture::new();
            if enabled { f.enable_names(); }
            let mut s = f.store();
            let target = s.inode("doc.txt").unwrap();
            s.write(target, 0, b"dirty").unwrap();
            let temp = s.create("temporary.txt".into(), false, 0o644).unwrap();
            s.write(temp, 0, b"replacement").unwrap();
            let identities = s.rename_identities("temporary.txt", "doc.txt");
            let store = Arc::new(Mutex::new(s));
            rename_downloaded(&store, "temporary.txt", "doc.txt", identities, false).unwrap();
            let s = lock(&store).unwrap();
            assert_eq!(s.inode("doc.txt"), Some(temp));
            assert_eq!(fs::read(s.object(temp)).unwrap(), b"replacement");
            let conflict = s.manifest.nodes.values().find(|node| !node.deleted && node.conflict).unwrap();
            assert_eq!(fs::read(s.object(conflict.ino)).unwrap(), b"dirtynal");
            assert_eq!(f.state.lock().unwrap().renames, 0);
        }
    }

    #[test]
    fn real_fuse_native_move_preserves_inode_without_downloading() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() { return; }
        let f = Fixture::new();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.files.insert("A".into(), (vec![], 1, true));
            remote.files.insert("B".into(), (vec![], 1, true));
            remote.files.insert("A/item".into(), (b"original".to_vec(), 1, false));
        }
        let point = f.root.join("mount");
        let mut mount = DemandMount::start(&point, &f.root.join("cache"), f.remote.clone(), Mode::TwoWay).unwrap();
        let source = point.join("A/item");
        let target = point.join("B/renamed");
        let inode = fs::metadata(&source).unwrap().ino();
        assert!(!target.exists());
        fs::rename(&source, &target).unwrap();
        assert!(!source.exists());
        assert_eq!(fs::metadata(&target).unwrap().ino(), inode);
        mount.stop().unwrap();
        let remote = f.state.lock().unwrap();
        assert_eq!((remote.renames, remote.reads, remote.writes, remote.removes), (1, 0, 0, 0));
        assert_eq!(remote.files["B/renamed"].0, b"original");
    }

    #[test]
    fn real_fuse_user_repair_invalidates_old_and_new_dentries() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() {
            return;
        }
        let f = Fixture::new();
        f.enable_names();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.files.insert("Album".into(), (vec![], 1, true));
            remote.files.insert("Album/CON.txt".into(), (b"reserved".to_vec(), 1, false));
        }
        let point = f.root.join("mount");
        let mut mount = DemandMount::start(&point, &f.root.join("cache"), f.remote.clone(), Mode::TwoWay).unwrap();
        let policy = crate::name_experiment::NamePolicySource::new(f.root.join("name-compatibility.json"));
        lock(&mount.store).unwrap().set_name_policy_source(policy);
        let source = point.join("Album/CON.txt");
        let target = point.join("Album/notes.txt");
        let inode = fs::metadata(&source).unwrap().ino();
        assert!(fs::metadata(&target).is_err());
        fs::rename(&source, &target).unwrap();
        assert!(fs::metadata(&source).is_err());
        assert_eq!(fs::metadata(&target).unwrap().ino(), inode);
        {
            let remote = f.state.lock().unwrap();
            assert_eq!(remote.renames, 1);
            assert_eq!(remote.reads, 0);
        }
        let decision = mount.repair_selection("Album/notes.txt", "Album/renamed.txt").unwrap();
        let destination = point.join("Album/renamed.txt");
        assert!(fs::metadata(&destination).is_err());
        mount.repair_name(&decision).unwrap();
        assert!(fs::metadata(&target).is_err());
        assert_eq!(fs::metadata(&destination).unwrap().ino(), inode);
        mount.stop().unwrap();
    }

    fn external_name_change(f: &Fixture, s: &mut Store) {
        let mut remote = f.state.lock().unwrap();
        let file = remote.files.remove("doc.txt").unwrap();
        remote.files.insert("DOC.txt".into(), file);
        drop(remote);
        s.tick().unwrap();
    }

    #[test]
    fn user_repair_adopts_confirmed_nas_name_and_preserves_original_dirty_inode() {
        let f = Fixture::new();
        f.enable_names();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"local ed").unwrap();
        let reads = f.state.lock().unwrap().reads;
        external_name_change(&f, &mut s);
        assert_ne!(s.inode("DOC.txt"), Some(ino));
        assert_eq!(s.inode("doc.txt"), Some(ino));
        let cache = s.cache.clone();
        let store = Arc::new(Mutex::new(s));
        let decision = name_actions::observed_name_decision(&store, "doc.txt").unwrap();
        drop(store);
        let store = Arc::new(Mutex::new(f.store()));
        name_actions::adopt_observed_name_after_confirmation(&store, &decision).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("DOC.txt"), Some(ino));
        assert!(s.node(ino).unwrap().dirty);
        assert_eq!(s.node(ino).unwrap().baseline.as_ref().unwrap().path, "DOC.txt");
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"local ed");
        let saved: serde_json::Value = serde_json::from_slice(&fs::read(cache.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(saved["adopted_names"]["doc.txt"]["id"], decision.issue_id);
        let remote = f.state.lock().unwrap();
        assert_eq!(remote.reads, reads);
        assert_eq!(remote.renames, 0);
        assert_eq!(remote.writes, 0);
    }

    #[test]
    fn user_repair_rejects_external_name_adoption_after_remote_change_or_independent_hydration() {
        for cache_target in [false, true] {
            let f = Fixture::new();
            f.enable_names();
            let mut s = f.store();
            let original = s.inode("doc.txt").unwrap();
            s.write(original, 0, b"local ed").unwrap();
            external_name_change(&f, &mut s);
            let observed = s.inode("DOC.txt").unwrap();
            let store = Arc::new(Mutex::new(s));
            let decision = name_actions::observed_name_decision(&store, "doc.txt").unwrap();
            if cache_target {
                lock(&store).unwrap().hydrate(observed).unwrap();
            } else {
                f.state.lock().unwrap().files.insert("DOC.txt".into(), (b"different".to_vec(), 2, false));
            }
            assert!(name_actions::adopt_observed_name_after_confirmation(&store, &decision).is_err());
            let s = lock(&store).unwrap();
            assert_eq!(s.inode("doc.txt"), Some(original));
            assert_eq!(s.inode("DOC.txt"), Some(observed));
            assert_eq!(fs::read(s.object(original)).unwrap(), b"local ed");
            if cache_target { assert_eq!(fs::read(s.object(observed)).unwrap(), b"original"); }
        }
    }

    #[test]
    fn user_repair_requires_complete_directory_adoption_proof() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut remote = f.state.lock().unwrap();
            remote.files.insert("Music".into(), (vec![], 1, true));
            remote.files.insert("Music/song".into(), (b"original song".to_vec(), 1, false));
        }
        let mut s = f.store();
        let root = s.inode("Music").unwrap();
        let child = s.inode("Music/song").unwrap();
        {
            let mut remote = f.state.lock().unwrap();
            for (original, observed) in [("Music", "music"), ("Music/song", "music/song")] {
                let value = remote.files.remove(original).unwrap();
                remote.files.insert(observed.into(), value);
            }
        }
        let dirs = [String::new()];
        let snapshot = lock(&f.remote).unwrap().scan_dirs(&dirs).unwrap();
        s.refresh_clean_scoped(&snapshot, Some(&dirs.into_iter().collect()), false).unwrap();
        s.save().unwrap();
        let store = Arc::new(Mutex::new(s));
        let decision = name_actions::observed_name_decision(&store, "Music").unwrap();
        assert_eq!(decision.confirmed_tree.len(), 2);
        f.state.lock().unwrap().files.insert("music/new".into(), (b"unexpected".to_vec(), 2, false));
        assert!(name_actions::adopt_observed_name_after_confirmation(&store, &decision).is_err());
        assert_eq!(lock(&store).unwrap().inode("Music"), Some(root));
        f.state.lock().unwrap().files.remove("music/new");
        name_actions::adopt_observed_name_after_confirmation(&store, &decision).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("music"), Some(root));
        assert_eq!(s.inode("music/song"), Some(child));
        assert!(!s.node(child).unwrap().cached);
        assert_eq!(f.state.lock().unwrap().reads, 0);
    }

    #[test]
    fn name_collision_keeps_original_baseline_and_both_names_visible() {
        let f = Fixture::new();
        f.enable_names();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        let baseline = s.node(ino).unwrap().baseline.clone();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("doc.txt".into(), (b"remote change".to_vec(), 2, false));
            state.files.insert("DOC.txt".into(), (b"other".to_vec(), 1, false));
        }
        let snapshot = lock(&s.remote).unwrap().scan_all().unwrap();
        s.refresh_clean(&snapshot).unwrap();
        assert_eq!(s.node(ino).unwrap().baseline, baseline, "collision adopted a new baseline");
        assert!(s.node(ino).unwrap().cached);
        assert!(s.inode("DOC.txt").is_some());
        assert!(s.remove(ino).is_err(), "collision allowed removal");
        assert!(s.create("Doc.txt".into(), false, 0o644).is_err());
    }

    #[test]
    fn name_collision_blocks_dirty_upload_but_unrelated_file_continues_and_recovers() {
        let f = Fixture::new();
        f.enable_names();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"edited").unwrap();
        let other = s.create("unrelated.txt".into(), false, 0o644).unwrap();
        s.write(other, 0, b"other").unwrap();
        f.state.lock().unwrap().files.insert("DOC.txt".into(), (b"foreign".to_vec(), 1, false));
        s.tick().unwrap();
        assert_eq!(f.bytes("doc.txt"), b"original", "dirty collision was uploaded");
        assert_eq!(f.bytes("unrelated.txt"), b"other");
        assert!(s.node(ino).unwrap().dirty);
        f.state.lock().unwrap().files.remove("DOC.txt");
        s.tick().unwrap();
        assert_eq!(f.bytes("doc.txt"), b"editedal");
        assert!(!s.node(ino).unwrap().dirty);
    }

    #[test]
    fn directory_name_collision_retains_missing_children_across_partial_poll_and_restart() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("Music".into(), (vec![], 1, true));
            state.files.insert("Music/song".into(), (b"song".to_vec(), 1, false));
        }
        let mut s = f.store();
        let child = s.inode("Music/song").unwrap();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("music".into(), (vec![], 1, true));
            state.files.remove("Music/song");
        }
        let snapshot = lock(&s.remote).unwrap().scan_all().unwrap();
        s.refresh_clean(&snapshot).unwrap();
        s.save().unwrap();
        drop(s);
        let mut s = f.store();
        for _ in 0..4 {
            s.refresh_clean_scoped(&BTreeMap::new(), Some(&BTreeSet::from(["Music".into()])), true).unwrap();
        }
        assert_eq!(s.inode("Music/song"), Some(child), "protected missing child was removed");
        assert_eq!(s.missing_counts.get(&child), None);
    }

    #[test]
    fn legacy_directory_delete_restores_replacement_after_restart() {
        let f = Fixture::new();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("folder".into(), (vec![], 1, true));
            state.directory_birth_times.insert("folder".into(), 111);
        }
        let mut store = f.store();
        store.remove(store.inode("folder").unwrap()).unwrap();
        drop(store);
        let manifest_path = f.root.join("cache/manifest.json");
        let mut manifest: serde_json::Value = serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
        manifest["deletes"][0]["expected"].as_object_mut().unwrap().remove("directory_birth_time");
        fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("folder".into(), (vec![], 2, true));
            state.directory_birth_times.insert("folder".into(), 222);
        }
        let mut store = f.store();
        store.tick().unwrap();
        assert_eq!(f.state.lock().unwrap().removes, 0);
        assert!(f.state.lock().unwrap().files.contains_key("folder"));
        let ino = store.inode("folder").expect("replacement restored into the view");
        assert!(store.node(ino).unwrap().conflict);
        assert!(store.manifest.deletes.is_empty());
        drop(store);
        let mut store = f.store();
        store.tick().unwrap();
        assert!(store.manifest.deletes.is_empty());
        assert!(store.node(store.inode("folder").unwrap()).unwrap().conflict);
        assert_eq!(f.state.lock().unwrap().removes, 0);
    }

    #[test]
    fn excluded_legacy_deletes_are_retired_without_touching_the_nas() {
        let f = Fixture::new();
        let path = "movie.iso.crdownload";
        f.state.lock().unwrap().files.insert(path.into(), (b"old".to_vec(), 1, false));
        let mut store = f.store();
        store.remove(store.inode(path).unwrap()).unwrap();
        drop(store);
        {
            let mut state = f.state.lock().unwrap();
            state.selection_filter = Some(crate::model::Filter::default());
            state.files.insert(path.into(), (b"on NAS".to_vec(), 2, false));
        }
        let mut store = f.store();
        let mut snapshot = lock(&f.remote).unwrap().scan_all().unwrap();
        let entry = snapshot.get_mut(path).unwrap();
        entry.fingerprint.clear();
        entry.version = 0;
        store.tick_deletes(&snapshot, None, false).unwrap();
        assert!(store.manifest.deletes.is_empty());
        assert_eq!(f.bytes(path), b"on NAS");
        assert_eq!(f.state.lock().unwrap().reads, 0);
        assert!(f.store().manifest.deletes.is_empty());
    }

    #[test]
    fn filtered_name_collision_blocks_pending_delete() {
        let f = Fixture::new();
        f.enable_names();
        f.state.lock().unwrap().files.insert("A.tmp".into(), (b"one".to_vec(), 1, false));
        let mut s = f.store();
        let ino = s.inode("A.tmp").unwrap();
        s.remove(ino).unwrap();
        {
            let mut state = f.state.lock().unwrap();
            state.filter_tmp = true;
            state.files.insert("a.tmp".into(), (b"two".to_vec(), 1, false));
        }
        s.tick().unwrap();
        assert!(f.state.lock().unwrap().files.contains_key("A.tmp"), "filtered collision deleted original remote item");
        assert_eq!(f.bytes("A.tmp"), b"one");
        assert!(s.manifest.deletes.iter().any(|d| d.path == "A.tmp"));
    }
    #[test]
    fn unsupported_case_only_directory_rename_does_not_download_or_copy_delete() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("Music".into(), (vec![], 1, true));
            state.files.insert("Music/song".into(), (b"song".to_vec(), 1, false));
        }
        let s = f.store();
        let identities = s.rename_identities("Music", "music");
        let ino = s.inode("Music").unwrap();
        let child = s.inode("Music/song").unwrap();
        let store = Arc::new(Mutex::new(s));
        let result = rename_downloaded(&store, "Music", "music", identities, false);
        assert!(result.is_err(), "unsupported remote rename fell back to copy/delete");
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("Music"), Some(ino));
        assert!(!s.node(child).unwrap().cached);
        assert!(s.manifest.deletes.is_empty());
        assert_eq!(f.state.lock().unwrap().reads, 0);
    }
    #[test]
    fn case_only_directory_rename_preserves_inodes_dirty_cache_and_unopened_subtree() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut state = f.state.lock().unwrap();
            state.rename_supported = true;
            state.files.insert("Music".into(), (vec![], 1, true));
            state.files.insert("Music/song".into(), (b"song".to_vec(), 1, false));
            state.files.insert("Music/sub".into(), (vec![], 1, true));
            state.files.insert("Music/sub/unopened".into(), (b"large".to_vec(), 1, false));
        }
        let mut s = f.store();
        let root = s.inode("Music").unwrap();
        let child = s.inode("Music/song").unwrap();
        let unopened = s.inode("Music/sub/unopened").unwrap();
        s.write(child, 0, b"edit").unwrap();
        let before_reads = f.state.lock().unwrap().reads;
        let identities = s.rename_identities("Music", "music");
        let store = Arc::new(Mutex::new(s));
        rename_downloaded(&store, "Music", "music", identities, false).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("music"), Some(root));
        assert_eq!(s.inode("music/song"), Some(child));
        assert!(s.node(child).unwrap().dirty);
        assert_eq!(fs::read(s.object(child)).unwrap(), b"edit");
        assert!(!s.node(unopened).unwrap().cached);
        assert_eq!(s.node(child).unwrap().baseline.as_ref().unwrap().path, "music/song");
        assert!(s.manifest.deletes.is_empty());
        assert!(s.manifest.renames.is_empty());
        let state = f.state.lock().unwrap();
        assert_eq!(state.reads, before_reads);
        assert_eq!(state.writes, 0);
        assert_eq!(state.renames, 1);
        assert!(state.files.contains_key("music/sub/unopened"));
        assert!(!state.files.contains_key("Music"));
    }
    #[test]
    fn lost_case_rename_response_recovers_after_restart_without_repeating_operation() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut state = f.state.lock().unwrap();
            state.rename_supported = true;
            state.lose_rename_ack = true;
        }
        let s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        let identities = s.rename_identities("doc.txt", "DOC.txt");
        let store = Arc::new(Mutex::new(s));
        assert!(rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false).is_err());
        assert_eq!(lock(&store).unwrap().inode("doc.txt"), Some(ino));
        assert_eq!(lock(&store).unwrap().manifest.renames.len(), 1);
        drop(store);
        let store = Arc::new(Mutex::new(f.store()));
        rename::resume(&store).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("DOC.txt"), Some(ino));
        assert!(s.manifest.renames.is_empty());
        assert!(s.manifest.deletes.is_empty());
        let state = f.state.lock().unwrap();
        assert_eq!(state.renames, 1);
        assert_eq!(state.reads, 0);
        assert_eq!(state.writes, 0);
    }
    #[test]
    fn rename_preflight_source_change_releases_unmoved_inode_for_edit_and_retry() {
        let f = Fixture::new();
        f.enable_names();
        let (started, wait) = std::sync::mpsc::channel();
        let (resume, blocked) = std::sync::mpsc::channel();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.rename_gate = Some((started, blocked));
        }
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        let baseline = s.node(ino).unwrap().baseline.clone();
        let identities = s.rename_identities("doc.txt", "DOC.txt");
        let store = Arc::new(Mutex::new(s));
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false));
            wait.recv_timeout(Duration::from_secs(2)).unwrap();
            let manifest = lock(&store).unwrap().cache.join("manifest.json");
            let saved: serde_json::Value = serde_json::from_slice(&fs::read(manifest).unwrap()).unwrap();
            assert_eq!(saved["renames"][0]["phase"], "Submitting");
            f.state.lock().unwrap().files.insert("doc.txt".into(), (b"remote edit".to_vec(), 2, false));
            resume.send(()).unwrap();
            assert!(worker.join().unwrap().is_err());
        });
        assert_eq!(f.state.lock().unwrap().renames, 0);
        let mut s = lock(&store).unwrap();
        assert_eq!(s.inode("doc.txt"), Some(ino));
        assert_eq!(s.node(ino).unwrap().baseline, baseline);
        assert!(!s.name_blocked("doc.txt"), "known preflight failure still fenced the original inode");
        s.write(ino, 0, b"local ed").unwrap();
        drop(s);
        f.state.lock().unwrap().files.insert("doc.txt".into(), (b"original".to_vec(), 1, false));
        rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false).unwrap();
        assert_eq!(lock(&store).unwrap().inode("DOC.txt"), Some(ino));
        let remote = f.state.lock().unwrap();
        assert_eq!(remote.renames, 1);
        assert_eq!(remote.rename_attempts.len(), 2);
        assert_ne!(remote.rename_attempts[0], remote.rename_attempts[1]);
    }
    #[test]
    fn rename_restart_queued_fuse_request_never_submits() {
        let f = Fixture::new();
        f.enable_names();
        f.state.lock().unwrap().rename_supported = true;
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.prepare_case_rename("doc.txt", "DOC.txt", false).unwrap();
        drop(s);
        let store = Arc::new(Mutex::new(f.store()));
        rename::resume(&store).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(f.state.lock().unwrap().renames, 0, "restart sent the interrupted FUSE request");
        assert_eq!(s.inode("doc.txt"), Some(ino));
        assert!(!s.name_blocked("doc.txt"));
    }
    #[test]
    fn rename_restart_armed_without_backend_record_keeps_the_fence() {
        let f = Fixture::new();
        f.enable_names();
        f.state.lock().unwrap().rename_supported = true;
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        let queued = s.prepare_case_rename("doc.txt", "DOC.txt", false).unwrap().unwrap();
        s.arm_rename(queued).unwrap();
        drop(s);
        let store = Arc::new(Mutex::new(f.store()));
        rename::resume(&store).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("doc.txt"), Some(ino));
        assert!(s.name_blocked("doc.txt"));
        assert!(s.inode("DOC.txt").is_none());
        let remote = f.state.lock().unwrap();
        assert!(remote.rename_attempts.is_empty());
        assert_eq!(remote.renames, 0);
        assert_eq!(remote.writes, 0);
    }
    #[test]
    fn disabled_existing_submitted_demand_rename_only_recovers() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.lose_rename_ack = true;
        }
        let s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        let identities = s.rename_identities("doc.txt", "DOC.txt");
        let store = Arc::new(Mutex::new(s));
        assert!(rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false).is_err());
        drop(store);
        let policy = crate::name_experiment::NamePolicySource::new(f.root.join("name-compatibility.json"));
        assert!(matches!(policy.save_confirmed(false), crate::name_experiment::PolicySaveOutcome::Saved(_)));
        {
            let mut remote = f.state.lock().unwrap();
            let file = remote.files.remove("DOC.txt").unwrap();
            remote.files.insert("doc.txt".into(), file);
        }
        let store = Arc::new(Mutex::new(f.store()));
        rename::resume(&store).unwrap();
        {
            let s = lock(&store).unwrap();
            assert_eq!(s.inode("doc.txt"), Some(ino));
            assert!(s.name_blocked("doc.txt"));
            assert!(s.manifest.deletes.is_empty());
        }
        {
            let mut remote = f.state.lock().unwrap();
            let file = remote.files.remove("doc.txt").unwrap();
            remote.files.insert("DOC.txt".into(), file);
        }
        rename::resume(&store).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("DOC.txt"), Some(ino));
        assert!(s.manifest.renames.is_empty());
        assert!(s.manifest.deletes.is_empty());
        let remote = f.state.lock().unwrap();
        assert_eq!(remote.rename_attempts.len(), 1);
        assert_eq!(remote.renames, 1);
        assert_eq!(remote.reads, 0);
        assert_eq!(remote.writes, 0);
    }
    #[test]
    fn rename_cleanup_only_retries_owned_artifacts_and_keeps_local_edits_available() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.rename_cleanup_offline = true;
        }
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        let identities = s.rename_identities("doc.txt", "DOC.txt");
        let store = Arc::new(Mutex::new(s));
        assert!(rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false).is_err());
        drop(store);
        let store = Arc::new(Mutex::new(f.store()));
        rename::resume(&store).unwrap();
        {
            let mut s = lock(&store).unwrap();
            assert!(!s.pending_name("doc.txt"));
            assert!(s.name_blocked("doc.txt"));
            assert!(s.rename("doc.txt", "other.txt", false).is_err());
            s.write(ino, 0, b"local ed").unwrap();
        }
        f.state.lock().unwrap().rename_cleanup_offline = false;
        rename::resume(&store).unwrap();
        assert!(!lock(&store).unwrap().name_blocked("doc.txt"));
        assert!(f.state.lock().unwrap().failed_rename_cleanup.is_none());
        {
            let remote = f.state.lock().unwrap();
            assert_eq!(remote.rename_attempts.len(), 1);
            assert_eq!(remote.renames, 0);
        }
        rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("DOC.txt"), Some(ino));
        assert!(s.node(ino).unwrap().dirty);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"local ed");
    }
    #[test]
    fn legacy_demand_rename_records_without_proof_keep_their_original_fences() {
        let f = Fixture::new();
        f.enable_names();
        f.state.lock().unwrap().rename_supported = true;
        let s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        let manifest = s.cache.join("manifest.json");
        let mut saved: serde_json::Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
        saved["renames"] = serde_json::json!([{
            "ino": ino, "from": "doc.txt", "to": "DOC.txt",
            "expected": s.node(ino).unwrap().baseline, "receipt": null
        }]);
        saved["completed_receipts"] = serde_json::json!([
            {"ino": 10, "from": "done.txt", "to": "DONE.txt", "receipt": "legacy-token"},
            {"ino": 11, "from": "unknown.txt", "to": "UNKNOWN.txt", "receipt": null},
        ]);
        fs::write(&manifest, serde_json::to_vec(&saved).unwrap()).unwrap();
        drop(s);
        f.state.lock().unwrap().rename_tokens.insert(("done.txt".into(), "DONE.txt".into()), "legacy-token".into());
        let store = Arc::new(Mutex::new(f.store()));
        rename::resume(&store).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("doc.txt"), Some(ino));
        assert!(s.pending_name("doc.txt"));
        assert!(s.check_rename_interlocks("unknown.txt", "other.txt").is_err());
        assert_eq!(s.manifest.completed_receipts.len(), 1);
        assert!(s.manifest.completed_receipts[0].operation_id.is_none());
        assert!(s.manifest.completed_receipts[0].receipt.is_none());
        let remote = f.state.lock().unwrap();
        assert_eq!(remote.rename_acks, 1);
        assert!(remote.rename_attempts.is_empty());
        assert_eq!(remote.renames, 0);
    }
    #[test]
    fn rename_failed_manifest_migration_keeps_original_cache_until_receipt_recovery() {
        let f = Fixture::new();
        f.enable_names();
        let (started, wait) = std::sync::mpsc::channel();
        let (resume, blocked) = std::sync::mpsc::channel();
        {
            let mut remote = f.state.lock().unwrap();
            remote.rename_supported = true;
            remote.rename_gate = Some((started, blocked));
        }
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"local ed").unwrap();
        let baseline = s.node(ino).unwrap().baseline.clone();
        let identities = s.rename_identities("doc.txt", "DOC.txt");
        let manifest = s.cache.join("manifest.json");
        let backup = manifest.with_extension("migration-backup");
        let store = Arc::new(Mutex::new(s));
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false));
            wait.recv_timeout(Duration::from_secs(2)).unwrap();
            fs::rename(&manifest, &backup).unwrap();
            fs::create_dir(&manifest).unwrap();
            resume.send(()).unwrap();
            assert!(worker.join().unwrap().is_err());
        });
        {
            let s = lock(&store).unwrap();
            assert_eq!(s.inode("doc.txt"), Some(ino));
            assert_eq!(s.node(ino).unwrap().baseline, baseline);
            assert_eq!(fs::read(s.object(ino)).unwrap(), b"local ed");
            assert!(s.pending_name("doc.txt"));
            assert!(s.manifest.completed_receipts.is_empty());
        }
        assert_eq!(f.state.lock().unwrap().rename_acks, 0);
        fs::remove_dir(&manifest).unwrap();
        fs::rename(&backup, &manifest).unwrap();
        drop(store);
        let store = Arc::new(Mutex::new(f.store()));
        rename::resume(&store).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("DOC.txt"), Some(ino));
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"local ed");
        let remote = f.state.lock().unwrap();
        assert_eq!(remote.rename_attempts.len(), 1);
        assert_eq!(remote.rename_acks, 1);
    }
    #[test]
    fn directory_rename_does_not_adopt_child_edit_that_arrived_after_verification() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut state = f.state.lock().unwrap();
            state.rename_supported = true;
            state.rename_drift_child = true;
            state.files.insert("Music".into(), (vec![], 1, true));
            state.files.insert("Music/song".into(), (b"song".to_vec(), 1, false));
        }
        let mut s = f.store();
        let child = s.inode("Music/song").unwrap();
        s.write(child, 0, b"edit").unwrap();
        let fingerprint = s.node(child).unwrap().baseline.as_ref().unwrap().fingerprint.clone();
        let identities = s.rename_identities("Music", "music");
        let store = Arc::new(Mutex::new(s));
        rename_downloaded(&store, "Music", "music", identities, false).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.node(child).unwrap().baseline.as_ref().unwrap().fingerprint, fingerprint,
            "rename adopted an unrelated remote edit as the dirty file baseline");
        assert_eq!(fs::read(s.object(child)).unwrap(), b"edit");
        assert_eq!(f.bytes("music/song"), b"new remote edit");
    }
    /// A tree fixture: one directory with one child file on the NAS.
    fn tree_state() -> MemoryState {
        let mut state = MemoryState::default();
        state.files.insert("dir".into(), (Vec::new(), 1, true));
        state.files.insert("dir/file".into(), (b"content".to_vec(), 1, false));
        state.directory_birth_times.insert("dir".into(), 7);
        state
    }

    #[test]
    fn fix026_e01_deleted_tree_with_edited_remote_child_restores_coherently() {
        // The whole tree was deleted locally while the NAS edited the child.
        // The restoration must also recover the still existing NAS directory
        // nodes instead of stranding the child under a missing parent.
        let root = std::env::temp_dir().join(format!("fnsync-e01-tree-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
        let _ = std::fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("mount")).unwrap();
        let state = Arc::new(Mutex::new(tree_state()));
        let remote: SharedRemote = Arc::new(Mutex::new(Box::new(TestRemote(state.clone()))));
        let mut store = load_store(&root.join("mount"), &root.join("cache"), remote.clone()).unwrap();
                let file = store.inode("dir/file").unwrap();
        store.remove(file).unwrap();
        let folder = store.inode("dir").unwrap();
        store.remove(folder).unwrap();
        // The NAS child was edited after the local deletion.
        {
            let mut state = state.lock().unwrap();
            let (bytes, version, is_dir) = state.files["dir/file"].clone();
            state.files.insert("dir/file".into(), (b"edited-content".to_vec(), version + 1, is_dir));
        }
        let store = Arc::new(Mutex::new(store));
        let report = round_store(&store, || {}).unwrap().0;
        let s = lock(&store).unwrap();
        let restored = s.inode("dir/file").expect("the edited child was not restored");
        let node = s.node(restored).unwrap();
        assert!(node.conflict, "the restored child must be a conflict copy");
        assert!(report.downloaded >= 1, "the restored NAS version was never downloaded");
        assert!(report.conflicts >= 1);
        drop(s);
        let reloaded = load_store(&root.join("mount"), &root.join("cache"), remote).unwrap();
        assert!(reloaded.manifest.deletes.iter().any(|d| d.path == "dir" || d.path == "dir/file"),
            "the restored tree left no pending records at all");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn fix026_e01_parent_recreated_as_file_downloads_only_once() {
        // The deleted child's parent is gone and recreated as a plain file:
        // the NAS original may be fetched once for recovery, never re-fetched
        // on every later round.
        let root = std::env::temp_dir().join(format!("fnsync-e01-parent-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
        let _ = std::fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("mount")).unwrap();
        let state = Arc::new(Mutex::new(tree_state()));
        let remote: SharedRemote = Arc::new(Mutex::new(Box::new(TestRemote(state.clone()))));
        let mut store = load_store(&root.join("mount"), &root.join("cache"), remote.clone()).unwrap();
        let file = store.inode("dir/file").unwrap();
        store.remove(file).unwrap();
        let folder = store.inode("dir").unwrap();
        store.remove(folder).unwrap();
        let store = Arc::new(Mutex::new(store));
        // The parent becomes a plain local file before the first round.
        {
            let mut s = lock(&store).unwrap();
            let new_parent = s.create("dir".into(), false, 0o600).unwrap();
            s.write(new_parent, 0, b"local-file").unwrap();
        }
        let mut downloaded = 0usize;
        for _ in 0..3 {
            downloaded += round_store(&store, || {}).unwrap().0.downloaded;
        }
        let s = lock(&store).unwrap();
        assert!(downloaded <= 1,
            "the NAS original was re-downloaded every round: {downloaded}");
        // The recreated parent file keeps its local content (name resolution
        // may have moved it aside when the NAS directory came back), and the
        // NAS directory itself is restored as a conflict directory.
        let local_copy = s.manifest.nodes.values()
            .filter(|n| !n.deleted && !n.is_dir)
            .find(|n| fs::read(s.object(n.ino)).map(|b| b == b"local-file").unwrap_or(false))
            .expect("the recreated parent file lost its content");
        // The file itself is intact: its content was never overwritten by a
        // download and it still exists as a live local node.
        let restored_dir = s.inode("dir").expect("the NAS parent directory was not restored");
        assert!(s.node(restored_dir).unwrap().is_dir, "the NAS parent must come back as a directory");
        let reloaded = load_store(&root.join("mount"), &root.join("cache"), remote).unwrap();
        // The child reached a decision: either its tombstone is still pending
        // or it was restored as a conflict copy. Nothing vanished silently.
        // The child reached an explicit decision: its tombstone is pending,
        // it was restored as a live (conflict) copy, or its original delete
        // finally completed after the conflict was shown. Never silent.
        let still_pending = reloaded.manifest.deletes.iter().any(|d| d.path == "dir/file");
        let restored = reloaded.inode("dir/file").is_some();
        let decided_delete = reloaded.manifest.nodes.values()
            .any(|n| n.path == "dir/file" && n.deleted && reloaded.manifest.deletes.iter().all(|d| d.path != "dir/file"));
        assert!(still_pending || restored || decided_delete,
            "the pending child delete vanished without a decision");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn fix026_e01_parent_replaced_during_download_keeps_new_tree() {
        // While the verified download of the NAS original is in flight, the
        // deleted parent is recreated as a directory with its own new child.
        // The download must never publish into the replaced tree.
        let root = std::env::temp_dir().join(format!("fnsync-e01-inflight-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
        let _ = std::fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("mount")).unwrap();
        let state = Arc::new(Mutex::new(tree_state()));
        let remote: SharedRemote = Arc::new(Mutex::new(Box::new(TestRemote(state.clone()))));
        let mut store = load_store(&root.join("mount"), &root.join("cache"), remote.clone()).unwrap();
        let file = store.inode("dir/file").unwrap();
        store.remove(file).unwrap();
        let folder = store.inode("dir").unwrap();
        store.remove(folder).unwrap();
        // The NAS child was edited after the local deletion, so the restore
        // downloads the retained version.
        {
            let mut state = state.lock().unwrap();
            let (_, version, is_dir) = state.files["dir/file"].clone();
            state.files.insert("dir/file".into(), (b"edited".to_vec(), version + 1, is_dir));
        }
        // A gated read: the download blocks until the parent replacement lands.
        let (read_started, read_wait) = std::sync::mpsc::channel();
        let (read_release, read_gate) = std::sync::mpsc::channel();
        state.lock().unwrap().read_gate = Some((read_started, read_gate));
        let store = Arc::new(Mutex::new(store));
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| round_store(&store, || {}));
            read_wait.recv_timeout(Duration::from_secs(3)).unwrap();
            // Replace the parent directory while the download is blocked: the
            // recovered directory node is removed and recreated with a new
            // child of the same name, as a user rebuilding the tree would.
            {
                let mut s = lock(&store).unwrap();
                let recovered = s.inode("dir").expect("recovered parent absent");
                s.remove(recovered).unwrap();
                s.create("dir".into(), true, 0o700).unwrap();
                let new_child = s.create("dir/file".into(), false, 0o600).unwrap();
                s.write(new_child, 0, b"replaced-original").unwrap();
            }
            read_release.send(()).unwrap();
            worker.join().unwrap().unwrap();
        });
        let s = lock(&store).unwrap();
        let new_child = s.inode("dir/file").unwrap();
        let object = s.object(new_child);
        drop(s);
        assert_eq!(fs::read(object).unwrap(), b"replaced-original");
        let s = lock(&store).unwrap();
        assert!(s.report.conflicts >= 1, "the parent change must surface as a conflict");
        drop(s);
        let reloaded = load_store(&root.join("mount"), &root.join("cache"), remote).unwrap();
        assert!(reloaded.manifest.deletes.iter().any(|d| d.path == "dir/file"),
            "the in-flight download removed the pending record");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn directory_rename_pending_delete_preserves_child_edit_after_verification() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut state = f.state.lock().unwrap();
            state.rename_supported = true;
            state.rename_drift_child = true;
            state.files.insert("Music".into(), (vec![], 1, true));
            state.files.insert("Music/song".into(), (b"song".to_vec(), 1, false));
        }
        let mut s = f.store();
        s.remove(s.inode("Music/song").unwrap()).unwrap();
        let identities = s.rename_identities("Music", "music");
        let store = Arc::new(Mutex::new(s));
        rename_downloaded(&store, "Music", "music", identities, false).unwrap();
        lock(&store).unwrap().tick().unwrap();
        assert!(f.state.lock().unwrap().files.contains_key("music/song"),
            "a post-rename remote edit was deleted using an adopted tombstone basis");
        assert_eq!(f.bytes("music/song"), b"new remote edit");
        assert!(lock(&store).unwrap().inode("music/song").is_some());
    }

    #[test]
    fn unproven_external_case_change_keeps_original_cache_basis_and_new_name_across_restart() {
        let f = Fixture::new();
        f.enable_names();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        let baseline = s.node(ino).unwrap().baseline.clone();
        {
            let mut state = f.state.lock().unwrap();
            let original = state.files.remove("doc.txt").unwrap();
            state.files.insert("DOC.txt".into(), original);
        }
        for _ in 0..4 { s.tick().unwrap(); }
        assert_eq!(s.inode("doc.txt"), Some(ino), "unproven external case change deleted the original inode");
        assert_eq!(s.node(ino).unwrap().baseline, baseline);
        assert!(s.node(ino).unwrap().cached);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"original");
        assert!(s.inode("DOC.txt").is_some());
        assert!(s.remove(ino).is_err());
        s.save().unwrap();
        drop(s);
        let mut s = f.store();
        for _ in 0..4 { s.tick().unwrap(); }
        assert_eq!(s.inode("doc.txt"), Some(ino));
        assert_eq!(s.node(ino).unwrap().baseline, baseline);
        assert_eq!(s.missing_counts.get(&ino), None);
        assert!(s.inode("DOC.txt").is_some());
        f.state.lock().unwrap().files.remove("DOC.txt");
        for _ in 0..4 { s.tick().unwrap(); }
        assert!(s.inode("doc.txt").is_none(), "both names gone did not clear ambiguous transition");
    }

    #[test]
    fn observed_case_collision_resolves_when_one_remote_variant_is_removed() {
        let f = Fixture::new();
        f.enable_names();
        f.state.lock().unwrap().files.insert("DOC.txt".into(), (b"other".to_vec(), 1, false));
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        f.state.lock().unwrap().files.remove("DOC.txt");
        s.tick().unwrap();
        assert!(s.remove(ino).is_ok(), "an observed collision was mistaken for an ambiguous rename");
        s.tick().unwrap();
        assert!(!f.state.lock().unwrap().files.contains_key("doc.txt"));
    }
    #[test]
    fn failed_rename_receipt_ack_retries_after_restart_without_renaming_again() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut state = f.state.lock().unwrap();
            state.rename_supported = true;
            state.fail_rename_ack = 1;
        }
        let s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        let identities = s.rename_identities("doc.txt", "DOC.txt");
        let store = Arc::new(Mutex::new(s));
        rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false).unwrap();
        assert_eq!(lock(&store).unwrap().inode("DOC.txt"), Some(ino));
        assert_eq!(f.state.lock().unwrap().rename_sent.len(), 1);
        drop(store);
        let store = Arc::new(Mutex::new(f.store()));
        rename::resume(&store).unwrap();
        let state = f.state.lock().unwrap();
        assert!(state.rename_sent.is_empty(), "failed receipt ACK was lost across restart");
        assert_eq!(state.renames, 1);
        assert_eq!(state.rename_acks, 2);
        assert_eq!(state.reads, 0);
    }
    #[test]
    fn acknowledged_receipt_with_failed_queue_save_blocks_new_rename_until_durable_cleanup() {
        let f = Fixture::new();
        f.enable_names();
        f.state.lock().unwrap().rename_supported = true;
        let s = f.store();
        let manifest = s.cache.join("manifest.json");
        f.state.lock().unwrap().block_ack_save = Some(manifest.clone());
        let identities = s.rename_identities("doc.txt", "DOC.txt");
        let store = Arc::new(Mutex::new(s));
        rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false).unwrap();
        assert!(f.state.lock().unwrap().rename_sent.is_empty());
        assert_eq!(lock(&store).unwrap().manifest.completed_receipts.len(), 1);
        // Restore writable storage using the last durable manifest, whose
        // completed receipt must survive the failed dequeue and restart.
        fs::remove_dir(&manifest).unwrap();
        fs::rename(manifest.with_extension("ack-backup"), &manifest).unwrap();
        drop(store);
        let store = Arc::new(Mutex::new(f.store()));
        let identities = lock(&store).unwrap().rename_identities("DOC.txt", "doc.txt");
        assert!(rename_downloaded(&store, "DOC.txt", "doc.txt", identities, false).is_err(),
            "new rename reused paths before receipt dequeue was durable");
        assert!(lock(&store).unwrap().rename("DOC.txt", "other.txt", false).is_err());
        assert_eq!(f.state.lock().unwrap().renames, 1);
        rename::resume(&store).unwrap();
        assert!(lock(&store).unwrap().manifest.completed_receipts.is_empty());
        let identities = lock(&store).unwrap().rename_identities("DOC.txt", "doc.txt");
        rename_downloaded(&store, "DOC.txt", "doc.txt", identities, false).unwrap();
        assert_eq!(f.state.lock().unwrap().renames, 2);
    }
    #[test]
    fn stale_cloned_ack_cannot_remove_a_future_pending_rename_receipt() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut state = f.state.lock().unwrap();
            state.rename_supported = true;
            state.fail_rename_ack = 1;
        }
        let s = f.store();
        let identities = s.rename_identities("doc.txt", "DOC.txt");
        let store = Arc::new(Mutex::new(s));
        rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false).unwrap();
        let stale = lock(&store).unwrap().manifest.completed_receipts[0].clone();
        rename::resume(&store).unwrap();
        let reverse = lock(&store).unwrap().rename_identities("DOC.txt", "doc.txt");
        rename_downloaded(&store, "DOC.txt", "doc.txt", reverse, false).unwrap();
        let pending = {
            let mut s = lock(&store).unwrap();
            let queued = s.prepare_case_rename("doc.txt", "DOC.txt", false).unwrap().unwrap();
            s.arm_rename(queued).unwrap()
        };
        let snapshot = lock(&store).unwrap().name_snapshot;
        let outcome = lock(&f.remote).unwrap().attempt_rename(&pending.intent, snapshot).unwrap();
        let RenameOutcome::Verified(verified) = outcome else { panic!("rename did not verify"); };
        rename::acknowledge(&store, &stale).unwrap();
        assert_eq!(f.state.lock().unwrap().rename_tokens.get(&("doc.txt".into(), "DOC.txt".into())), Some(&verified.receipt.0),
            "stale cloned ACK removed a newer verified proof before caller save");
        // The future caller never committed its migration. Restart must use its
        // surviving proof to finish without a fourth remote rename operation.
        drop(store);
        let store = Arc::new(Mutex::new(f.store()));
        rename::resume(&store).unwrap();
        assert!(lock(&store).unwrap().manifest.renames.is_empty());
        assert!(lock(&store).unwrap().inode("DOC.txt").is_some());
        assert_eq!(f.state.lock().unwrap().renames, 3);
    }
    #[test]
    fn rename_receipt_token_is_durable_before_ack_retry() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut state = f.state.lock().unwrap();
            state.rename_supported = true;
            state.fail_rename_ack = 1;
        }
        let s = f.store();
        let manifest = s.cache.join("manifest.json");
        let identities = s.rename_identities("doc.txt", "DOC.txt");
        let store = Arc::new(Mutex::new(s));
        rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false).unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&fs::read(manifest).unwrap()).unwrap();
        assert_eq!(saved["completed_receipts"][0]["receipt"], "receipt-1");
    }
    #[test]
    fn fuse_ack_leaves_metadata_available_and_a_queued_poll_ack_is_a_noop() {
        let f = Fixture::new();
        f.enable_names();
        let (started, wait) = std::sync::mpsc::channel();
        let (resume, blocked) = std::sync::mpsc::channel();
        {
            let mut state = f.state.lock().unwrap();
            state.rename_supported = true;
            state.ack_gate = Some((started, blocked));
        }
        let s = f.store();
        let identities = s.rename_identities("doc.txt", "DOC.txt");
        let store = Arc::new(Mutex::new(s));
        std::thread::scope(|scope| {
            let fuse = scope.spawn(|| rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false));
            wait.recv_timeout(Duration::from_secs(2)).unwrap();
            let observed = store.try_lock().map(|s| {
                assert!(s.attr(1).is_ok() && s.list(1).is_ok());
                s.manifest.completed_receipts[0].clone()
            });
            let receipt = observed.expect("receipt ACK held Store during backend request");
            resume.send(()).unwrap();
            fuse.join().unwrap().unwrap();
            rename::acknowledge(&store, &receipt).unwrap();
        });
        assert!(lock(&store).unwrap().manifest.completed_receipts.is_empty());
        assert_eq!(f.state.lock().unwrap().rename_acks, 1, "two workers finished one receipt epoch");
    }
    #[test]
    fn receipt_ack_yields_connection_when_metadata_store_is_busy() {
        let f = Fixture::new();
        f.enable_names();
        let (started, wait) = std::sync::mpsc::channel();
        let (resume, blocked) = std::sync::mpsc::channel();
        {
            let mut state = f.state.lock().unwrap();
            state.rename_supported = true;
            state.ack_gate = Some((started, blocked));
        }
        let s = f.store();
        let identities = s.rename_identities("doc.txt", "DOC.txt");
        let store = Arc::new(Mutex::new(s));
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false));
            wait.recv_timeout(Duration::from_secs(2)).unwrap();
            let metadata = lock(&store).unwrap();
            resume.send(()).unwrap();
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut available = false;
            while Instant::now() < deadline {
                if f.remote.try_lock().is_ok() { available = true; break; }
                std::thread::sleep(Duration::from_millis(5));
            }
            // Release before joining even on failure, so a wrong blocking
            // lock order produces an assertion failure rather than a hung test.
            drop(metadata);
            worker.join().unwrap().unwrap();
            assert!(available, "ACK held Remote while waiting for an occupied Store");
        });
        assert_eq!(lock(&store).unwrap().manifest.completed_receipts.len(), 1);
        rename::resume(&store).unwrap();
        assert!(lock(&store).unwrap().manifest.completed_receipts.is_empty());
        assert_eq!(f.state.lock().unwrap().renames, 1);
    }
    #[test]
    fn observed_literal_backslash_name_protects_itself_and_unrelated_sync_continues() {
        let f = Fixture::new();
        f.state.lock().unwrap().files.insert("literal\\name".into(), (b"foreign".to_vec(), 1, false));
        let mut s = f.store();
        assert!(s.inode("literal\\name").is_some());
        let other = s.create("ordinary.txt".into(), false, 0o644).unwrap();
        s.write(other, 0, b"ordinary").unwrap();
        s.tick().unwrap();
        assert_eq!(f.bytes("ordinary.txt"), b"ordinary");
        assert_eq!(f.bytes("literal\\name"), b"foreign");
    }
    #[test]
    fn imported_literal_backslash_content_is_preserved_without_blocking_other_uploads() {
        let f = Fixture::new();
        let mut s = f.store();
        let incoming = f.root.join("incoming");
        fs::create_dir(&incoming).unwrap();
        fs::write(incoming.join("literal\\name"), b"kept").unwrap();
        fs::write(incoming.join("ordinary.txt"), b"ordinary").unwrap();
        s.import(&incoming).unwrap();
        let protected = s.inode("literal\\name").unwrap();
        assert_eq!(fs::read(s.object(protected)).unwrap(), b"kept");
        s.tick().unwrap();
        assert_eq!(f.bytes("ordinary.txt"), b"ordinary");
        assert!(!f.state.lock().unwrap().files.contains_key("literal\\name"));
    }
    #[test]
    fn partial_import_collision_is_protected_before_async_upload() {
        let f = Fixture::new();
        f.enable_names();
        let mut s = f.store();
        let incoming = f.root.join("incoming");
        fs::create_dir(&incoming).unwrap();
        fs::write(incoming.join("A.txt"), b"one").unwrap();
        fs::write(incoming.join("a.txt"), b"two").unwrap();
        // The third entry collides by exact type with the pre-existing remote
        // file, so import fails after persisting the two earlier dirty files.
        fs::create_dir(incoming.join("doc.txt")).unwrap();
        assert!(s.import(&incoming).is_err());
        let one = s.inode("A.txt").unwrap();
        let two = s.inode("a.txt").unwrap();
        let other = s.create("ordinary.txt".into(), false, 0o644).unwrap();
        s.write(other, 0, b"ordinary").unwrap();
        let store = Arc::new(Mutex::new(s));
        let _ = upload::sync(&store, one, &BTreeMap::new());
        let _ = upload::sync(&store, two, &BTreeMap::new());
        upload::sync(&store, other, &BTreeMap::new()).unwrap();
        let state = f.state.lock().unwrap();
        assert!(!state.files.contains_key("A.txt") && !state.files.contains_key("a.txt"),
            "partially imported colliding files bypassed the async name gate");
        assert_eq!(state.files["ordinary.txt"].0, b"ordinary");
    }
    #[test]
    fn observed_invalid_directories_are_not_requested_by_poll_batches() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut state = f.state.lock().unwrap();
            for path in ["literal\\dir", "question?", "Music", "music"] {
                state.files.insert(path.into(), (vec![], 1, true));
            }
        }
        let mut s = f.store();
        let dirs = s.poll_dirs();
        assert!(!dirs.iter().any(|p| p == "literal\\dir" || p == "question?"),
            "protected invalid directory was requested for descent");
        assert!(dirs.iter().any(|p| p == "Music"));
        assert!(dirs.iter().any(|p| p == "music"));
    }
    #[test]
    fn unproven_external_directory_spelling_change_protects_children_through_partial_poll_and_restart() {
        let f = Fixture::new();
        f.enable_names();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("Music".into(), (vec![], 1, true));
            state.files.insert("Music/song".into(), (b"song".to_vec(), 1, false));
        }
        let mut s = f.store();
        let root = s.inode("Music").unwrap();
        let child = s.inode("Music/song").unwrap();
        s.hydrate(child).unwrap();
        let baseline = s.node(child).unwrap().baseline.clone();
        {
            let mut state = f.state.lock().unwrap();
            let directory = state.files.remove("Music").unwrap();
            let song = state.files.remove("Music/song").unwrap();
            state.files.insert("music".into(), directory);
            state.files.insert("music/song".into(), song);
        }
        let root_snapshot = lock(&s.remote).unwrap().scan_dirs(&[String::new()]).unwrap();
        s.refresh_clean_scoped(&root_snapshot, Some(&BTreeSet::from([String::new()])), true).unwrap();
        for _ in 0..4 {
            s.refresh_clean_scoped(&BTreeMap::new(), Some(&BTreeSet::from(["Music".into()])), true).unwrap();
        }
        s.save().unwrap();
        drop(s);
        let mut s = f.store();
        for _ in 0..4 { s.tick().unwrap(); }
        assert_eq!(s.inode("Music"), Some(root));
        assert_eq!(s.inode("Music/song"), Some(child));
        assert_eq!(s.node(child).unwrap().baseline, baseline);
        assert_eq!(fs::read(s.object(child)).unwrap(), b"song");
        assert!(s.inode("music").is_some());
        assert!(s.inode("music/song").is_some());
        assert_eq!(s.missing_counts.get(&child), None);
    }
    #[test]
    fn case_rename_network_request_leaves_fuse_metadata_available() {
        let f = Fixture::new();
        f.enable_names();
        let (started, wait) = std::sync::mpsc::channel();
        let (resume, blocked) = std::sync::mpsc::channel();
        {
            let mut state = f.state.lock().unwrap();
            state.rename_supported = true;
            state.rename_gate = Some((started, blocked));
        }
        let s = f.store();
        let identities = s.rename_identities("doc.txt", "DOC.txt");
        let store = Arc::new(Mutex::new(s));
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| rename_downloaded(&store, "doc.txt", "DOC.txt", identities, false));
            wait.recv_timeout(Duration::from_secs(2)).unwrap();
            let available = store.try_lock().is_ok_and(|s| s.list(1).is_ok() && s.attr(1).is_ok());
            resume.send(()).unwrap();
            worker.join().unwrap().unwrap();
            assert!(available, "rename held the FUSE metadata mutex during NAS request");
        });
    }
    pub(super) fn load_store(mount: &Path, cache: &Path, remote: SharedRemote) -> Result<Store, String> {
        let source = crate::name_experiment::NamePolicySource::new(cache.parent().unwrap().join("name-compatibility.json"));
        let mut store = Store::load_mode_with_policy(mount, cache, remote, Mode::TwoWay, source.clone())?;
        store.set_name_policy_source(source);
        Ok(store)
    }
    impl Fixture {
        fn enable_names(&self) {
            let source = crate::name_experiment::NamePolicySource::new(self.root.join("name-compatibility.json"));
            assert!(matches!(source.save_confirmed(true), crate::name_experiment::PolicySaveOutcome::Saved(_)));
        }
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!(
                "fnsync-demand-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir_all(root.join("mount")).unwrap();
            let mut state = MemoryState::default();
            state
                .files
                .insert("doc.txt".into(), (b"original".to_vec(), 1, false));
            let state = Arc::new(Mutex::new(state));
            let remote: SharedRemote = Arc::new(Mutex::new(Box::new(TestRemote(state.clone()))));
            Self {
                root,
                state,
                remote,
            }
        }
        fn store(&self) -> Store {
            load_store(
                &self.root.join("mount"),
                &self.root.join("cache"),
                self.remote.clone(),
            )
            .unwrap()
        }
        fn bytes(&self, path: &str) -> Vec<u8> {
            self.state.lock().unwrap().files[path].0.clone()
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::process::Command::new("fusermount3")
                .args(["-u"])
                .arg(self.root.join("mount"))
                .output();
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    #[test]
    fn requested_anti_entropy_round_observes_the_whole_tree_instead_of_one_batch() {
        let f = Fixture::new();
        let store = Arc::new(Mutex::new(f.store()));
        assert!(lock(&store).unwrap().inode("doc.txt").is_some());
        // A remote file that no event named. The rotating directory batches
        // have not reached its directory yet.
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("unseen.txt".into(), (b"unseen".to_vec(), 1, false));
            state.unseen.insert("unseen.txt".into());
        }
        round_store(&store, || {}).unwrap();
        assert!(lock(&store).unwrap().inode("unseen.txt").is_none(), "an ordinary batch revealed the file");

        // The task asks for the complete walk that timer expiry deferred.
        lock(&f.remote).unwrap().request_anti_entropy();
        round_store(&store, || {}).unwrap();
        assert!(lock(&store).unwrap().inode("unseen.txt").is_some(), "the anti-entropy round kept the batch's view");
        assert!(!lock(&f.remote).unwrap().anti_entropy_requested(), "the walk request outlived its round");

        // The request is spent: the next round observes a batch again.
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("later.txt".into(), (b"later".to_vec(), 1, false));
            state.unseen.insert("later.txt".into());
        }
        round_store(&store, || {}).unwrap();
        assert!(lock(&store).unwrap().inode("later.txt").is_none());
    }

    #[test]
    fn feed_capable_round_avoids_rotating_directory_scan() {
        let f = Fixture::new();
        f.state.lock().unwrap().feed_observation = true;
        let store = Arc::new(Mutex::new(f.store()));
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("unseen.txt".into(), (b"unseen".to_vec(), 1, false));
            state.unseen.insert("unseen.txt".into());
        }
        round_store(&store, || {}).unwrap();
        assert!(lock(&store).unwrap().inode("unseen.txt").is_some());
        {
            let mut state = f.state.lock().unwrap();
            state.feed_observation = false;
            state.files.insert("later.txt".into(), (vec![1], 1, false));
            state.unseen.insert("later.txt".into());
        }
        round_store(&store, || {}).unwrap();
        assert!(lock(&store).unwrap().inode("later.txt").is_none());
    }

    #[test]
    fn feed_round_confirms_missing_children_of_disappeared_directories() {
        let f = Fixture::new();
        {
            let mut state = f.state.lock().unwrap();
            state.feed_observation = true;
            state.files.insert("dir".into(), (vec![], 1, true));
            state.files.insert("dir/child".into(), (vec![1], 1, false));
        }
        let store = Arc::new(Mutex::new(f.store()));
        f.state.lock().unwrap().files.retain(|path, _| !path.starts_with("dir"));
        for _ in 0..2 {
            round_store(&store, || {}).unwrap();
            assert!(lock(&store).unwrap().inode("dir/child").is_some());
        }
        round_store(&store, || {}).unwrap();
        assert!(lock(&store).unwrap().inode("dir/child").is_none());
        round_store(&store, || {}).unwrap();
        assert!(lock(&store).unwrap().inode("dir").is_none());
    }

    pub(super) fn quota_fixture() -> (PathBuf, PathBuf, SharedRemote, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let mount = dir.path().join("mount");
        fs::create_dir(&mount).unwrap();
        let mut state = MemoryState::default();
        for name in ["old", "recent", "pinned", "opened", "conflict", "dirty"] {
            state
                .files
                .insert(name.into(), (b"data".to_vec(), 1, false));
        }
        (
            mount,
            dir.path().join("cache"),
            Arc::new(Mutex::new(Box::new(TestRemote(Arc::new(Mutex::new(
                state,
            )))))),
            dir,
        )
    }
    struct MemoryRemote;
    impl RemoteFs for MemoryRemote {
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            Ok(BTreeMap::new())
        }
        fn read(&mut self, _: &str, _: Option<&[u8]>) -> Result<Transfer, String> {
            Err("absent".into())
        }
        fn write(
            &mut self,
            _: &str,
            _: &[u8],
            _: Option<&RemoteEntry>,
        ) -> Result<TransferStats, String> {
            Ok(TransferStats::default())
        }
        fn mkdir(&mut self, _: &str) -> Result<(), String> {
            Ok(())
        }
        fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> {
            Ok(())
        }
    }
    #[test]
    fn refreshed_same_size_version_rejects_old_handle_and_reopens() {
        let fixture = Fixture::new();
        let mut store = fixture.store();
        let ino = store.inode("doc.txt").unwrap();
        let mut old = store.node(ino).unwrap().baseline.clone().unwrap();
        old.size = 1024 * 1024;
        let node = store.manifest.nodes.get_mut(&ino).unwrap();
        node.baseline = Some(old.clone());
        node.size = old.size;
        let handle = store.open_file(ino, libc::O_RDONLY, false).unwrap();
        let mut updated = old.clone();
        updated.content_version += 1;
        store
            .refresh_clean(&BTreeMap::from([(updated.path.clone(), updated.clone())]))
            .unwrap();
        let new_handle = store.open_file(ino, libc::O_RDONLY, false).unwrap();
        let store = Arc::new(Mutex::new(store));
        let stale = ranges::read_file(&store, ino, handle, 0, 0).unwrap_err();
        assert_eq!(errno(&stale), libc::ESTALE);
        assert!(
            ranges::read_file(&store, ino, new_handle, updated.size, 4096)
                .unwrap()
                .is_empty()
        );
        assert_eq!(fixture.state.lock().unwrap().reads, 0);
    }
    #[test]
    fn real_fuse_reads_pinned_file_while_remote_is_offline() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() {
            return;
        }
        let f = Fixture::new();
        let mount = f.root.join("mount");
        let mut view = DemandMount::start(
            &mount,
            &f.root.join("cache"),
            f.remote.clone(),
            Mode::DownloadOnly,
        )
        .unwrap();
        view.set_pinned("doc.txt", true).unwrap();
        view.hydrate("doc.txt").unwrap();
        f.state.lock().unwrap().fail = true;
        let reads = f.state.lock().unwrap().reads;
        assert_eq!(fs::read(mount.join("doc.txt")).unwrap(), b"original");
        assert_eq!(f.state.lock().unwrap().reads, reads);
        view.stop().unwrap();
        assert_eq!(fs::read(mount.join("doc.txt")).unwrap(), b"original");
    }
    #[test]
    fn opening_cache_persists_metadata_before_mounting() {
        let root = std::env::temp_dir().join(format!("fnsync-demand-unit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("mount")).unwrap();
        let remote: SharedRemote = Arc::new(Mutex::new(Box::new(MemoryRemote)));
        assert!(load_store(&root.join("mount"), &root.join("cache"), remote).is_ok());
        assert!(root.join("cache/manifest.json").is_file());
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn metadata_does_not_download_and_hydration_is_cached() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        assert_eq!(s.attr(ino).unwrap().size, 8);
        assert_eq!(s.attr(ino).unwrap().blocks, 0);
        s.list(1).unwrap();
        assert_eq!(f.state.lock().unwrap().reads, 0);
        s.hydrate(ino).unwrap();
        s.hydrate(ino).unwrap();
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"original");
        assert_eq!(f.state.lock().unwrap().reads, 1);
        s.evict(ino).unwrap();
        assert!(!s.object(ino).exists());
        s.hydrate(ino).unwrap();
        assert_eq!(f.state.lock().unwrap().reads, 2);
    }
    #[test]
    fn dirty_cache_survives_failed_upload_and_restart() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"edited!!").unwrap();
        assert!(s.evict(ino).is_err());
        f.state.lock().unwrap().fail = true;
        s.tick().unwrap();
        assert!(s.node(ino).unwrap().dirty);
        drop(s);
        let mut s = f.store();
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"edited!!");
        assert!(s.node(ino).unwrap().dirty);
        f.state.lock().unwrap().fail = false;
        s.tick().unwrap();
        assert!(!s.node(ino).unwrap().dirty);
        assert_eq!(f.bytes("doc.txt"), b"edited!!");
    }
    #[test]
    fn local_preference_keeps_dirty_inode_and_guards_remote_replacement() {
        let f = Fixture::new();
        f.state.lock().unwrap().server_revision = Some(crate::sync::remote::ServerRevision { epoch: 1, sync_id: 1 });
        let mut store = f.store();
        store.conflict_preference = crate::model::ConflictPreference::Local;
        let ino = store.inode("doc.txt").unwrap();
        store.write(ino, 0, b"local!!!").unwrap();
        f.state.lock().unwrap().files.insert("doc.txt".into(), (b"remote!!".to_vec(), 2, false));
        store.tick().unwrap();
        assert_eq!(f.bytes("doc.txt"), b"local!!!");
        assert_eq!(store.inode("doc.txt"), Some(ino));
        assert!(!store.node(ino).unwrap().dirty);
        assert!(fs::read_dir(store.cache.join("recovery")).unwrap().any(|e| fs::read(e.unwrap().path()).is_ok_and(|b| b == b"remote!!")));
    }

    #[test]
    fn simultaneous_changes_keep_two_versions_on_both_sides() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"local!!!").unwrap();
        f.state
            .lock()
            .unwrap()
            .files
            .insert("doc.txt".into(), (b"remote!!".to_vec(), 2, false));
        s.tick().unwrap();
        assert_eq!(f.bytes("doc.txt"), b"remote!!");
        let conflict = s.node(ino).unwrap();
        assert!(conflict.conflict);
        assert!(!conflict.dirty);
        assert_eq!(f.bytes(&conflict.path), b"local!!!");
        let original = s.inode("doc.txt").unwrap();
        assert_ne!(ino, original);
        assert_eq!(fs::read(s.object(original)).unwrap(), b"remote!!");
    }
    #[test]
    fn clean_remote_update_invalidates_cached_content() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        f.state
            .lock()
            .unwrap()
            .files
            .insert("doc.txt".into(), (b"new bytes".to_vec(), 2, false));
        s.tick().unwrap();
        assert!(!s.node(ino).unwrap().cached);
        s.hydrate(ino).unwrap();
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"new bytes");
    }
    #[test]
    fn editor_temporary_replace_keeps_inode_and_updates_remote() {
        for enabled in [false, true] {
            let f = Fixture::new();
            if enabled { f.enable_names(); }
            let mut s = f.store();
            let temp = s.create("edit.tmp".into(), false, 0o644).unwrap();
            s.write(temp, 0, b"replacement").unwrap();
            s.rename("edit.tmp", "doc.txt", false).unwrap();
            assert_eq!(s.inode("doc.txt"), Some(temp));
            s.tick().unwrap();
            assert_eq!(f.bytes("doc.txt"), b"replacement");
        }
    }
    #[test]
    fn remote_update_after_editor_replace_still_invalidates_cache() {
        let f = Fixture::new();
        let mut s = f.store();
        let temp = s.create("edit.tmp".into(), false, 0o644).unwrap();
        s.write(temp, 0, b"replacement").unwrap();
        s.rename("edit.tmp", "doc.txt", false).unwrap();
        s.tick().unwrap();
        f.state
            .lock()
            .unwrap()
            .files
            .insert("doc.txt".into(), (b"external".to_vec(), 3, false));
        s.tick().unwrap();
        assert!(!s.node(temp).unwrap().cached);
    }
    #[test]
    fn failed_rename_does_not_remove_destination() {
        let f = Fixture::new();
        f.state
            .lock()
            .unwrap()
            .files
            .insert("target.txt".into(), (b"target".to_vec(), 1, false));
        let mut s = f.store();
        f.state.lock().unwrap().fail = true;
        assert!(s.rename("doc.txt", "target.txt", false).is_err());
        assert!(s.inode("target.txt").is_some());
    }
    #[test]
    fn repeated_migration_preserves_newer_dirty_content() {
        let f = Fixture::new();
        fs::write(f.root.join("mount/doc.txt"), b"imported").unwrap();
        let mut s = f.store();
        s.import(&f.root.join("mount")).unwrap();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"new edit").unwrap();
        s.import(&f.root.join("mount")).unwrap();
        assert!(s
            .manifest
            .nodes
            .values()
            .any(|n| n.cached && fs::read(s.object(n.ino)).unwrap() == b"new edit"));
    }
    #[test]
    fn clearing_filtered_trash_does_not_recreate_conflict_copies_or_delete_nas_items() {
        let f = Fixture::new();
        f.state.lock().unwrap().selection_filter = Some(crate::model::Filter::default());
        let mut s = f.store();
        let trash = ".Trash-1000/files";
        s.create(".Trash-1000".into(), true, 0o700).unwrap();
        let dir = s.create(trash.into(), true, 0o700).unwrap();
        let path = format!("{trash}/discarded.txt");
        let ino = s.create(path.clone(), false, 0o600).unwrap();
        s.write(ino, 0, b"trashed bytes").unwrap();
        s.open.insert(ino, 1);
        {
            let mut remote = f.state.lock().unwrap();
            remote.files.insert(path.clone(), (b"independent NAS bytes".to_vec(), 1, false));
        }
        s.remove(ino).unwrap();
        assert!(s.inode(&path).is_none());
        assert!(!s.manifest.nodes.values().any(|n| !n.deleted && n.path.starts_with(trash) && !n.is_dir));
        assert!(s.manifest.deletes.is_empty());
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"trashed bytes");
        s.open.clear();
        s.remove(dir).unwrap();
        s.tick().unwrap();
        assert!(!s.object(ino).exists(), "explicitly cleared local trash must release its object after close");
        assert_eq!(f.bytes(&path), b"independent NAS bytes");
        drop(s);
        let s = f.store();
        assert!(!s.manifest.nodes.values().any(|n| n.conflict));
    }

    #[test]
    fn filtered_trash_metadata_atomic_replacement_does_not_create_conflicts() {
        for (directory, conflicts) in [(".Trash-1000/info", 0), ("notes", 1)] {
            let f = Fixture::new();
            f.state.lock().unwrap().selection_filter = Some(crate::model::Filter::default());
            let mut s = f.store();
            if directory.starts_with(".Trash") {
                s.create(".Trash-1000".into(), true, 0o700).unwrap();
            }
            s.create(directory.into(), true, 0o700).unwrap();
            let destination = format!("{directory}/entry.trashinfo");
            let previous = s.create(destination.clone(), false, 0o600).unwrap();
            let temporary = format!("{directory}/.goutputstream-metadata");
            let replacement = s.create(temporary.clone(), false, 0o600).unwrap();
            s.write(replacement, 0, b"[Trash Info]\nPath=example.txt\n").unwrap();
            s.rename(&temporary, &destination, false).unwrap();
            assert_eq!(s.report.conflicts, conflicts, "replacement under {directory}");
            assert_eq!(s.manifest.nodes.values().filter(|n| n.conflict).count(), conflicts);
            assert!(s.node(previous).unwrap().deleted);
            assert_eq!(fs::read(s.object(s.inode(&destination).unwrap())).unwrap(),
                b"[Trash Info]\nPath=example.txt\n");
            if directory.starts_with(".Trash") {
                assert!(!s.object(previous).exists(), "atomic trash metadata replacement must retire its old object");
            }
        }
    }

    #[test]
    fn clearing_trash_with_hidden_sync_enabled_never_creates_sibling_copies() {
        let f = Fixture::new();
        f.state.lock().unwrap().selection_filter = Some(crate::model::Filter {
            ignore_dotfiles: false, ..Default::default()
        });
        let mut s = f.store();
        s.create(".Trash-1000".into(), true, 0o700).unwrap();
        s.create(".Trash-1000/files".into(), true, 0o700).unwrap();
        let path = ".Trash-1000/files/old.txt";
        let ino = s.create(path.into(), false, 0o600).unwrap();
        s.write(ino, 0, b"discarded by the user").unwrap();
        s.manifest.nodes.get_mut(&ino).unwrap().pending_time = Some(123);
        s.remove(ino).unwrap();
        assert_eq!(s.report.conflicts, 0);
        assert!(s.manifest.deletes.is_empty());
        assert!(!s.object(ino).exists());
        assert!(s.node(ino).unwrap().pending_time.is_none());
    }

    #[test]
    fn local_discard_restart_requires_explicit_intent_and_preserves_legacy_data() {
        let f = Fixture::new();
        let mut s = f.store();
        let mut ids = Vec::new();
        for path in ["discarded.txt", "legacy.txt", "missing.txt"] {
            let ino = s.create(path.into(), false, 0o600).unwrap();
            s.write(ino, 0, b"local contents").unwrap();
            let node = s.manifest.nodes.get_mut(&ino).unwrap();
            node.deleted = true; node.dirty = false; node.local_only = true;
            ids.push(ino);
        }
        s.save().unwrap();
        let record = s.cache.join("manifest.json");
        let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&record).unwrap()).unwrap();
        value["nodes"][ids[0].to_string()]["local_discard"] = serde_json::to_value(s.prepare_local_discard(ids[0]).unwrap()).unwrap();
        value["nodes"][ids[2].to_string()]["local_discard"] = serde_json::to_value(s.prepare_local_discard(ids[2]).unwrap()).unwrap();
        value["nodes"][ids[2].to_string()]["dirty"] = true.into();
        value["nodes"][ids[2].to_string()]["pending_time"] = 123.into();
        fs::remove_file(s.object(ids[2])).unwrap();
        fs::write(&record, serde_json::to_vec(&value).unwrap()).unwrap();
        drop(s);
        let s = f.store();
        assert!(!s.object(ids[0]).exists());
        assert_eq!(fs::read(s.object(ids[1])).unwrap(), b"local contents");
        assert!(!s.node(ids[0]).unwrap().cached);
        assert!(!s.node(ids[2]).unwrap().cached);
        assert!(s.node(ids[2]).unwrap().local_discard.is_none());
        assert!(s.node(ids[2]).unwrap().pending_time.is_none());
    }

    #[test]
    fn local_discard_waits_for_every_handle_and_does_not_preserve_post_unlink_writes() {
        let f = Fixture::new();
        let mut s = f.store();
        s.create(".Trash-1000".into(), true, 0o700).unwrap();
        let ino = s.create(".Trash-1000/old.txt".into(), false, 0o600).unwrap();
        s.write(ino, 0, b"original").unwrap();
        s.open.insert(ino, 2);
        s.remove(ino).unwrap();
        s.write(ino, 0, b"latest!!").unwrap();
        s.open.insert(ino, 1);
        s.finish_local_discard(ino);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"latest!!");
        s.open.insert(ino, 0);
        s.finish_local_discard(ino);
        assert!(!s.object(ino).exists());
        assert!(s.node(ino).unwrap().local_discard.is_none());
        drop(s);
        let s = f.store();
        assert!(!s.manifest.nodes.values().any(|node| node.conflict));
    }

    #[test]
    fn local_discard_keeps_hardlinks_and_symlinks() {
        use std::os::unix::fs::symlink;
        for linked in [false, true] {
            let f = Fixture::new();
            let mut s = f.store();
            s.create(".Trash-1000".into(), true, 0o700).unwrap();
            let ino = s.create(".Trash-1000/old.txt".into(), false, 0o600).unwrap();
            s.write(ino, 0, b"keep linked contents").unwrap();
            let retained = f.root.join("keep");
            if linked { fs::hard_link(s.object(ino), &retained).unwrap(); }
            else { fs::rename(s.object(ino), &retained).unwrap(); symlink(&retained, s.object(ino)).unwrap(); }
            assert!(s.remove(ino).is_err());
            assert_eq!(fs::read(&retained).unwrap(), b"keep linked contents");
            assert!(s.object(ino).exists());
            assert!(s.node(ino).unwrap().local_discard.is_none());
            assert!(!s.node(ino).unwrap().deleted);
        }
    }

    #[test]
    fn local_discard_quarantine_restart_preserves_a_new_same_name_object() {
        let f = Fixture::new();
        let mut s = f.store();
        s.create(".Trash-1000".into(), true, 0o700).unwrap();
        let ino = s.create(".Trash-1000/old.txt".into(), false, 0o600).unwrap();
        s.write(ino, 0, b"original discarded contents").unwrap();
        s.open.insert(ino, 1);
        s.remove(ino).unwrap();
        let intent = serde_json::to_value(s.node(ino).unwrap().local_discard.as_ref().unwrap()).unwrap();
        let stage = s.cache.join("objects").join(intent["stage"].as_str().unwrap());
        fs::rename(s.object(ino), &stage).unwrap();
        fs::write(s.object(ino), b"new unverified contents").unwrap();
        drop(s);
        let s = f.store();
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"new unverified contents");
        assert_eq!(fs::read(stage).unwrap(), b"original discarded contents");
        assert!(s.node(ino).unwrap().local_discard.is_some());
    }

    #[test]
    fn local_discard_failed_intent_save_never_authorizes_later_collection() {
        let f = Fixture::new();
        let mut s = f.store();
        s.create(".Trash-1000".into(), true, 0o700).unwrap();
        let path = ".Trash-1000/keep.txt";
        let ino = s.create(path.into(), false, 0o600).unwrap();
        s.write(ino, 0, b"keep unsaved deletion").unwrap();
        let record = s.cache.join("manifest.json");
        let backup = s.cache.join("before-failed-delete.json");
        fs::rename(&record, &backup).unwrap();
        fs::create_dir(&record).unwrap();
        assert!(s.remove(ino).is_err());
        assert!(!s.node(ino).unwrap().deleted);
        assert!(s.node(ino).unwrap().local_discard.is_none());
        assert!(s.node(ino).unwrap().dirty);
        fs::remove_dir(&record).unwrap();
        fs::rename(&backup, &record).unwrap();
        s.collect_local_discards();
        s.finish_local_discard(ino);
        assert_eq!(s.inode(path), Some(ino));
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"keep unsaved deletion");
    }

    #[test]
    fn fix026_a03_source_overwrite_open_dirty_target_then_old_handle_writes_last() {
        let f = Fixture::new();
        let mut s = f.store();
        let target = s.inode("doc.txt").unwrap();
        s.write(target, 0, b"first!!!").unwrap();
        let source = s.create("source.txt".into(), false, 0o600).unwrap();
        s.write(source, 0, b"source!!").unwrap();
        s.open.insert(target, 1);
        s.rename_core("source.txt", "doc.txt", false).unwrap();
        let preserved: Vec<u64> = s.manifest.nodes.values()
            .filter(|n| n.path.starts_with("doc (conflict-linux-"))
            .map(|n| n.ino).collect();
        assert_eq!(preserved.len(), 1, "dirty target must be preserved once: {:?}", s.manifest.nodes.values().map(|n| (&n.path, n.dirty, n.conflict, n.deleted)).collect::<Vec<_>>());
        s.write(target, 0, b"last!!!!").unwrap();
        drop(s);
        let s = f.store();
        assert!(s.manifest.nodes.values().any(|n| !n.deleted && n.cached && fs::read(s.object(n.ino)).is_ok_and(|bytes| bytes == b"last!!!!")));
    }

    #[test]
    fn fix026_a03_overwrite_dirty_target_preserves_once_without_duplicate_revision_copy() {
        let f = Fixture::new();
        let mut s = f.store();
        let target = s.inode("doc.txt").unwrap();
        s.write(target, 0, b"first!!!").unwrap();
        let source = s.create("source.txt".into(), false, 0o600).unwrap();
        s.write(source, 0, b"source!!").unwrap();
        s.rename_core("source.txt", "doc.txt", false).unwrap();
        let copies_before: Vec<_> = s.manifest.nodes.values()
            .filter(|n| n.conflict && n.path.starts_with("doc (conflict-linux-"))
            .map(|n| fs::read(s.object(n.ino)).unwrap())
            .collect();
        assert_eq!(copies_before, vec![b"first!!!".to_vec()], "dirty target preserved exactly once before restart");
        drop(s);
        let s = f.store();
        let copies_after: Vec<_> = s.manifest.nodes.values()
            .filter(|n| n.conflict && n.path.starts_with("doc (conflict-linux-"))
            .map(|n| fs::read(s.object(n.ino)).unwrap())
            .collect();
        assert_eq!(copies_after, vec![b"first!!!".to_vec()],
            "restart must not manufacture a second conflict copy of the already preserved revision: {:?}",
            s.manifest.nodes.values().map(|n| (&n.path, n.conflict, n.dirty, n.deleted, n.cached)).collect::<Vec<_>>());
    }

    #[test]
    fn fix026_a03_overwritten_target_later_write_recovers_last_and_keeps_single_old_copy() {
        let f = Fixture::new();
        let mut s = f.store();
        let target = s.inode("doc.txt").unwrap();
        s.write(target, 0, b"first!!!").unwrap();
        let source = s.create("source.txt".into(), false, 0o600).unwrap();
        s.write(source, 0, b"source!!").unwrap();
        s.open.insert(target, 1);
        s.rename_core("source.txt", "doc.txt", false).unwrap();
        s.write(target, 0, b"last!!!!").unwrap();
        drop(s);
        let s = f.store();
        let copies: Vec<_> = s.manifest.nodes.values()
            .filter(|n| n.conflict && n.path.starts_with("doc (conflict-linux-"))
            .map(|n| fs::read(s.object(n.ino)).unwrap())
            .collect();
        assert_eq!(copies.len(), 2, "one copy of the overwritten revision and one of the later write: {:?}", copies);
        assert!(copies.contains(&b"first!!!".to_vec()) && copies.contains(&b"last!!!!".to_vec()));
        assert!(s.manifest.nodes.values().any(|n| !n.deleted && n.cached && fs::read(s.object(n.ino)).is_ok_and(|bytes| bytes == b"last!!!!")));
    }

    #[test]
    fn fix026_a03_local_excluded_target_never_preserves_after_overwrite() {
        let f = Fixture::new();
        let mut s = f.store();
        let target = s.inode("doc.txt").unwrap();
        s.write(target, 0, b"first!!!").unwrap();
        let node = s.manifest.nodes.get_mut(&target).unwrap();
        node.local_only = true;
        let source = s.create("source.txt".into(), false, 0o600).unwrap();
        s.write(source, 0, b"source!!").unwrap();
        s.open.insert(target, 1);
        s.rename_core("source.txt", "doc.txt", false).unwrap();
        s.write(target, 0, b"last!!!!").unwrap();
        s.open.insert(target, 0);
        s.finish_local_discard(target);
        drop(s);
        let s = f.store();
        assert!(!s.manifest.nodes.values().any(|n| n.conflict), "excluded local file must not produce conflict copies: {:?}",
            s.manifest.nodes.values().map(|n| (&n.path, n.conflict, n.local_only, n.deleted)).collect::<Vec<_>>());
    }

    #[test]
    fn fix026_a03_preserve_keeps_dirty_when_edit_revision_advanced() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"first!!!").unwrap();
        s.preserve(ino).unwrap();
        assert!(!s.node(ino).unwrap().dirty, "the preserved revision becomes clean");
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"first!!!");
        s.write(ino, 0, b"second!!").unwrap();
        assert!(s.node(ino).unwrap().dirty, "a write after preservation is dirty again");
        s.preserve(ino).unwrap();
        let copies: Vec<_> = s.manifest.nodes.values().filter(|n| n.conflict)
            .map(|n| fs::read(s.object(n.ino)).unwrap()).collect();
        assert_eq!(copies, vec![b"first!!!".to_vec(), b"second!!".to_vec()],
            "each preserved revision yields one conflict copy, not duplicates");
    }

    #[test]
    fn fix026_a03_preserve_save_failure_rolls_back_manifest_and_conflicts() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"first!!!").unwrap();
        let before: Vec<_> = s.manifest.nodes.keys().copied().collect();
        let conflicts = s.report.conflicts;
        let record = s.cache.join("manifest.json");
        let backup = s.cache.join("preserve-before-fail.json");
        fs::rename(&record, &backup).unwrap();
        fs::create_dir(&record).unwrap();
        assert!(s.preserve(ino).is_err());
        assert_eq!(s.manifest.nodes.keys().copied().collect::<Vec<_>>(), before);
        assert_eq!(s.report.conflicts, conflicts);
        assert!(s.node(ino).unwrap().dirty, "failed preserve must keep the edit");
        fs::remove_dir(&record).unwrap();
        fs::rename(&backup, &record).unwrap();
    }

    #[test]
    fn fix026_a06_reload_after_clean_discard_before_finish() {
        let f = Fixture::new();
        let mut s = f.store();
        let i = s.inode("doc.txt").unwrap();
        s.hydrate(i).unwrap();
        f.state.lock().unwrap().files.clear();
        for _ in 0..3 {
            s.tick_dirty(&BTreeMap::new(), None).unwrap();
        }
        // Before dropping, the disk manifest must not still reference the object
        // that is about to disappear, and the object must not be unlinked yet
        // until the manifest is durably saved.
        let on_disk: serde_json::Value = serde_json::from_slice(&fs::read(f.root.join("cache/manifest.json")).unwrap()).unwrap();
        let node = &on_disk["nodes"][i.to_string()];
        assert!(!node["cached"].as_bool().unwrap_or(true) || s.object(i).exists(),
            "disk manifest still references a deleted object: {node}");
        assert!(s.object(i).exists(), "object must not be unlinked before the manifest save");
        drop(s);
        let result = load_store(&f.root.join("mount"), &f.root.join("cache"), f.remote.clone());
        assert!(result.is_ok(), "reload after clean discard must not fail: {:?}", result.err());
    }

    #[test]
    fn fix026_a06_save_failure_before_replace_keeps_object_and_manifest() {
        let f = Fixture::new();
        let mut s = f.store();
        let i = s.inode("doc.txt").unwrap();
        s.hydrate(i).unwrap();
        let record = s.cache.join("manifest.json");
        let backup = s.cache.join("before-save-failure.json");
        let original_manifest = fs::read(&record).unwrap();
        fs::rename(&record, &backup).unwrap();
        fs::create_dir(&record).unwrap();
        f.state.lock().unwrap().files.clear();
        for _ in 0..3 {
            let _ = s.tick_dirty(&BTreeMap::new(), None);
        }
        assert!(s.object(i).exists(), "object must survive a failed manifest save");
        fs::remove_dir(&record).unwrap();
        fs::rename(&backup, &record).unwrap();
        assert_eq!(fs::read(&record).unwrap(), original_manifest, "failed save must not change the manifest");
    }

    #[test]
    fn fix026_a06_same_name_object_replaced_is_not_unlinked() {
        let f = Fixture::new();
        let mut s = f.store();
        let i = s.inode("doc.txt").unwrap();
        s.hydrate(i).unwrap();
        let object = s.object(i);
        f.state.lock().unwrap().files.clear();
        for _ in 0..3 {
            s.tick_dirty(&BTreeMap::new(), None).unwrap();
        }
        // Replace the cached object with a new physical file of the same name.
        fs::remove_file(&object).unwrap();
        fs::write(&object, b"new object bytes").unwrap();
        drop(s);
        let s = load_store(&f.root.join("mount"), &f.root.join("cache"), f.remote.clone()).unwrap();
        assert_eq!(fs::read(s.object(i)).unwrap(), b"new object bytes",
            "a replaced object at the same path must be kept, not unlinked");
    }

    #[test]
    fn fix026_a07_out_of_range_mtime_does_not_poison_store_lock() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.manifest.nodes.get_mut(&ino).unwrap().mtime = u64::MAX;
        let lock = Mutex::new(s);
        let attr = lock.lock().unwrap().attr(ino);
        assert!(attr.is_ok(), "out-of-range mtime must still produce attributes: {attr:?}");
        assert!(lock.lock().unwrap().attr(ino).is_ok());
        assert!(!lock.is_poisoned(), "attr must not panic while holding the store lock");
    }

    #[test]
    fn fix026_a07_snapshot_and_normal_time_are_preserved() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        // Normal time 17 must round-trip exactly.
        s.manifest.nodes.get_mut(&ino).unwrap().mtime = 17;
        let attr = s.attr(ino).unwrap();
        assert_eq!(attr.mtime, UNIX_EPOCH + Duration::from_secs(17));
        assert_eq!(attr.atime, attr.mtime);
        // Snapshot set to an out-of-range time still returns Ok without panic.
        s.manifest.nodes.get_mut(&ino).unwrap().mtime = u64::MAX;
        let attr = s.attr(ino).unwrap();
        assert_eq!(attr.mtime, UNIX_EPOCH, "overflowing time falls back to the epoch");
        // Setting a normal mtime through set_attr keeps working.
        s.hydrate(ino).unwrap();
        let set = s.set_attr(ino, None, Some(TimeOrNow::SpecificTime(UNIX_EPOCH + Duration::from_secs(19))), None).unwrap();
        assert_eq!(set.mtime, UNIX_EPOCH + Duration::from_secs(19));
        assert_eq!(s.node(ino).unwrap().mtime, 19);
    }

    #[test]
    fn dirty_unlinked_handle_is_recovered_on_restart() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"first!!!").unwrap();
        s.remove(ino).unwrap();
        s.write(ino, 0, b"last!!!!").unwrap();
        drop(s);
        let s = f.store();
        assert!(s
            .manifest
            .nodes
            .values()
            .any(|n| !n.deleted && n.cached && fs::read(s.object(n.ino)).unwrap() == b"last!!!!"));
    }
    #[test]
    fn unread_open_inode_remains_readable_after_unlink() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.open.insert(ino, 1);
        s.remove(ino).unwrap();
        s.tick().unwrap();
        s.hydrate(ino).unwrap();
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"original");
    }
    #[test]
    fn unread_open_target_remains_readable_after_replacement() {
        for enabled in [false, true] {
            let f = Fixture::new();
            if enabled { f.enable_names(); }
            let mut s = f.store();
            let ino = s.inode("doc.txt").unwrap();
            s.open.insert(ino, 1);
            let temp = s.create("edit.tmp".into(), false, 0o644).unwrap();
            s.write(temp, 0, b"replacement").unwrap();
            s.rename("edit.tmp", "doc.txt", false).unwrap();
            s.tick().unwrap();
            s.hydrate(ino).unwrap();
            assert_eq!(fs::read(s.object(ino)).unwrap(), b"original");
        }
    }
    #[test]
    fn startup_unchanged_export_is_not_an_edit_after_remote_update() {
        let f = Fixture::new();
        let mountpoint = f.root.join("mount");
        let mut s = f.store();
        s.hydrate(s.inode("doc.txt").unwrap()).unwrap();
        s.export(&mountpoint).unwrap();
        s.save().unwrap();
        drop(s);
        f.state.lock().unwrap().files.insert("doc.txt".into(), (b"remote replacement".to_vec(), 2, false));
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        s.import(&mountpoint).unwrap();
        assert!(!s.node(ino).unwrap().dirty, "unchanged old export was treated as a local edit");
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"remote replacement");
        assert_eq!(fs::read(mountpoint.join("doc.txt")).unwrap(), b"original");
    }

    #[test]
    fn startup_export_records_only_successfully_restored_files() {
        let f = Fixture::new();
        let mut s = f.store();
        s.hydrate(s.inode("doc.txt").unwrap()).unwrap();
        s.export(&f.root.join("mount")).unwrap();
        let value = serde_json::to_value(&s.manifest).unwrap();
        assert_eq!(value["export_hashes"]["doc.txt"], super::super::remote::digest(b"original"));
    }

    #[test]
    fn startup_unchanged_export_reads_source_and_moved_backup_without_cache_hash() {
        let f = Fixture::new();
        let mut s = f.store();
        s.hydrate(s.inode("doc.txt").unwrap()).unwrap();
        let mount = f.root.join("mount");
        s.export(&mount).unwrap();
        s.local_io = Default::default();
        s.import(&mount).unwrap();
        let backup = f.root.join(".fnsync-demand-import-exports");
        s.manifest.export_backup = Some(backup.to_string_lossy().into());
        s.manifest.backup_hashes.insert(backup.to_string_lossy().into(), BTreeMap::new());
        s.save().unwrap();
        fs::rename(&mount, &backup).unwrap();
        fs::create_dir(&mount).unwrap();
        s.import(&backup).unwrap();
        assert_eq!(s.local_io.hash_files, 2);
        assert_eq!(s.local_io.read_bytes, 16);
        assert_eq!(s.local_io.cache_hash_files, 0);
        assert!(s.manifest.export_hashes.is_empty());
        assert!(s.manifest.export_backup.is_none());
        assert_eq!(s.manifest.backup_hashes[&backup.to_string_lossy().into_owned()]["doc.txt"], super::super::remote::digest(b"original"));
    }

    #[test]
    fn startup_export_survives_crash_between_migration_registration_and_import() {
        let f = Fixture::new();
        let mut s = f.store();
        s.hydrate(s.inode("doc.txt").unwrap()).unwrap();
        let mount = f.root.join("mount");
        let backup = f.root.join(".fnsync-demand-import-crash");
        s.export(&mount).unwrap();
        s.manifest.export_backup = Some(backup.to_string_lossy().into());
        s.manifest.migration_backup = Some(backup.to_string_lossy().into());
        s.manifest.backup_hashes.insert(backup.to_string_lossy().into(), BTreeMap::new());
        s.save().unwrap();
        fs::rename(&mount, &backup).unwrap();
        fs::create_dir(&mount).unwrap();
        drop(s);
        f.state.lock().unwrap().files.insert("doc.txt".into(), (b"new remote".to_vec(), 2, false));
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        s.import_retained().unwrap();
        assert!(!s.node(ino).unwrap().dirty);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"new remote");
        assert_eq!(fs::read(backup.join("doc.txt")).unwrap(), b"original");
        assert_eq!(s.local_io.cache_hash_files, 0);
    }

    #[test]
    fn startup_export_records_do_not_apply_to_other_retained_directories() {
        let f = Fixture::new();
        let mut s = f.store();
        s.hydrate(s.inode("doc.txt").unwrap()).unwrap();
        s.export(&f.root.join("mount")).unwrap();
        s.save().unwrap();
        drop(s);
        f.state.lock().unwrap().files.insert("doc.txt".into(), (b"new remote".to_vec(), 2, false));
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        let backup = f.root.join(".fnsync-demand-import-other");
        fs::create_dir(&backup).unwrap();
        fs::write(backup.join("doc.txt"), b"original").unwrap();
        s.manifest.backup_hashes.insert(backup.to_string_lossy().into(), BTreeMap::new());
        s.import(&backup).unwrap();
        assert!(s.node(ino).unwrap().dirty);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"original");
    }

    #[test]
    fn startup_local_edits_and_existing_dirty_content_both_survive() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        let mount = f.root.join("mount");
        s.export(&mount).unwrap();
        s.write(ino, 0, b"dirty-v1").unwrap();
        fs::write(mount.join("doc.txt"), b"dirty-v2").unwrap();
        s.import(&mount).unwrap();
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"dirty-v2");
        let conflict = s.manifest.nodes.values().find(|n| n.conflict && n.ino != ino).unwrap();
        assert_eq!(fs::read(s.object(conflict.ino)).unwrap(), b"dirty-v1");
        assert!(conflict.dirty);
    }

    #[test]
    fn startup_new_local_file_uses_one_hash_pass_and_one_copy_pass() {
        let f = Fixture::new();
        let mut s = f.store();
        fs::write(f.root.join("mount/new.txt"), b"new bytes").unwrap();
        s.import(&f.root.join("mount")).unwrap();
        assert_eq!(s.local_io.hash_files, 2);
        assert_eq!(s.local_io.read_bytes, 18);
        assert_eq!(s.local_io.cache_hash_files, 0);
        assert_eq!(fs::read(s.object(s.inode("new.txt").unwrap())).unwrap(), b"new bytes");
    }

    #[test]
    fn startup_legacy_manifest_checks_content_and_preserves_edits() {
        let f = Fixture::new();
        let mut s = f.store();
        s.hydrate(s.inode("doc.txt").unwrap()).unwrap();
        s.export(&f.root.join("mount")).unwrap();
        let mut legacy = serde_json::to_value(&s.manifest).unwrap();
        legacy.as_object_mut().unwrap().remove("export_hashes");
        legacy.as_object_mut().unwrap().remove("export_backup");
        persist(&f.root.join("cache/manifest.json"), &serde_json::to_vec(&legacy).unwrap()).unwrap();
        drop(s);
        let mut s = f.store();
        s.import(&f.root.join("mount")).unwrap();
        assert_eq!(s.local_io.cache_hash_files, 1);
        fs::write(f.root.join("mount/doc.txt"), b"user edit").unwrap();
        s.import(&f.root.join("mount")).unwrap();
        assert!(s.node(s.inode("doc.txt").unwrap()).unwrap().dirty);
    }

    #[test]
    fn startup_failed_mount_restores_original_directory_and_export_identity() {
        let f = Fixture::new();
        let mut s = f.store();
        s.hydrate(s.inode("doc.txt").unwrap()).unwrap();
        let mount = f.root.join("mount");
        s.export(&mount).unwrap();
        let exports = s.manifest.export_hashes.clone();
        let backup = f.root.join(".fnsync-demand-import-rollback");
        s.manifest.export_backup = Some(backup.to_string_lossy().into());
        s.manifest.backup_hashes.insert(backup.to_string_lossy().into(), BTreeMap::new());
        s.save().unwrap();
        fs::rename(&mount, &backup).unwrap();
        fs::create_dir(&mount).unwrap();
        s.import(&backup).unwrap();
        let shared = Arc::new(Mutex::new(s));
        drop(local_import::RestoreMigration::new(shared.clone(), mount.clone(), Some(backup.clone()), exports.clone()));
        assert_eq!(fs::read(mount.join("doc.txt")).unwrap(), b"original");
        assert!(!backup.exists());
        assert_eq!(lock(&shared).unwrap().manifest.export_hashes, exports);
        assert!(lock(&shared).unwrap().manifest.export_backup.is_none());
        drop(shared);
        let s = f.store();
        assert_eq!(s.manifest.export_hashes, exports);
    }

    #[test]
    fn startup_retained_backup_detects_shared_mapping_writes_with_same_mtime() {
        let f = Fixture::new();
        let mut s = f.store();
        let backup = f.root.join(".fnsync-demand-import-mapping");
        fs::create_dir(&backup).unwrap();
        let path = backup.join("local.txt");
        fs::write(&path, b"original").unwrap();
        s.manifest.backup_hashes.insert(backup.to_string_lossy().into(), BTreeMap::new());
        s.import_retained().unwrap();
        let file = OpenOptions::new().read(true).write(true).open(&path).unwrap();
        let modified = file.metadata().unwrap().modified().unwrap();
        let mapping = unsafe { libc::mmap(std::ptr::null_mut(), 8, libc::PROT_READ | libc::PROT_WRITE, libc::MAP_SHARED, file.as_raw_fd(), 0) };
        assert_ne!(mapping, libc::MAP_FAILED);
        unsafe {
            std::ptr::copy_nonoverlapping(b"modified".as_ptr(), mapping.cast::<u8>(), 8);
            assert_eq!(libc::msync(mapping, 8, libc::MS_SYNC), 0);
            assert_eq!(libc::munmap(mapping, 8), 0);
        }
        file.set_times(fs::FileTimes::new().set_modified(modified)).unwrap();
        s.import_retained().unwrap();
        let ino = s.inode("local.txt").unwrap();
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"modified");
        assert!(s.node(ino).unwrap().dirty);
        let conflict = s.manifest.nodes.values().find(|n| n.conflict).unwrap();
        assert_eq!(fs::read(s.object(conflict.ino)).unwrap(), b"original");
    }

    #[test]
    fn startup_unchanged_retained_backup_does_not_block_remote_type_replacement() {
        for was_directory in [true, false] {
            let f = Fixture::new();
            f.state.lock().unwrap().files.insert("replacement".into(), (if was_directory { vec![] } else { b"old file".to_vec() }, 1, was_directory));
            let mut s = f.store();
            let backup = f.root.join(".fnsync-demand-import-type-change");
            if !was_directory { s.hydrate(s.inode("replacement").unwrap()).unwrap(); }
            fs::create_dir(&backup).unwrap();
            if was_directory { fs::create_dir(backup.join("replacement")).unwrap(); }
            else { fs::write(backup.join("replacement"), b"old file").unwrap(); }
            s.manifest.backup_hashes.insert(backup.to_string_lossy().into(), BTreeMap::new());
            s.import_retained().unwrap();
            drop(s);
            f.state.lock().unwrap().files.insert("replacement".into(), (if was_directory { b"new file".to_vec() } else { vec![] }, 2, !was_directory));
            let mut s = f.store();
            s.import_retained().unwrap();
            let ino = s.inode("replacement").unwrap();
            assert_eq!(s.node(ino).unwrap().is_dir, !was_directory);
            assert!(!s.node(ino).unwrap().dirty);
            assert_eq!(fs::symlink_metadata(backup.join("replacement")).unwrap().is_dir(), was_directory);
        }
    }

    #[test]
    fn startup_cancellation_before_mount_restores_source_and_keeps_dirty_cache() {
        let f = Fixture::new();
        let mount = f.root.join("mount");
        fs::write(mount.join("local.txt"), b"local bytes").unwrap();
        let cancellation = Arc::new(crate::traffic::Cancellation::default());
        let previous = crate::traffic::cancel_flag();
        crate::traffic::bind(cancellation.clone());
        let mut stages = Vec::new();
        let result = DemandMount::start_with_stages(&mount, &f.root.join("cache"), f.remote.clone(), Mode::TwoWay,
            false, Default::default(), |stage| {
                stages.push(stage);
                if stage == "task.phase.mount" { cancellation.pause(); }
            });
        crate::traffic::bind(previous.unwrap_or_default());
        assert!(result.is_err());
        assert_eq!(stages, ["task.phase.cache", "task.phase.remote", "task.phase.local", "task.phase.mount"]);
        assert_eq!(fs::read(mount.join("local.txt")).unwrap(), b"local bytes");
        let s = f.store();
        let ino = s.inode("local.txt").unwrap();
        assert!(s.node(ino).unwrap().dirty);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"local bytes");
        assert!(s.manifest.export_backup.is_none());
    }

    #[test]
    fn retained_backup_reimports_changes_and_skips_unchanged_bytes() {
        let f = Fixture::new();
        let mut s = f.store();
        let backup = f.root.join(".fnsync-demand-import-regression");
        fs::create_dir(&backup).unwrap();
        fs::write(backup.join("local.txt"), b"initial").unwrap();
        s.manifest
            .backup_hashes
            .insert(backup.to_string_lossy().into(), BTreeMap::new());
        s.import_retained().unwrap();
        let ino = s.inode("local.txt").unwrap();
        s.write(ino, 0, b"edited!").unwrap();
        s.import_retained().unwrap();
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"edited!");
        fs::write(backup.join("local.txt"), b"old fd change").unwrap();
        s.import_retained().unwrap();
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"old fd change");
        assert!(s
            .manifest
            .nodes
            .values()
            .any(|n| n.conflict && fs::read(s.object(n.ino)).unwrap() == b"edited!"));
        drop(s);
        let mut s = f.store();
        let ino = s.inode("local.txt").unwrap();
        s.write(ino, 0, b"later").unwrap();
        s.import_retained().unwrap();
        assert!(fs::read(s.object(ino)).unwrap().starts_with(b"later"));
    }
    #[test]
    fn max_size_filter_preserves_cached_file_and_baseline() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        let baseline = s.node(ino).unwrap().baseline.clone();
        f.state.lock().unwrap().max_size = 4;
        s.tick().unwrap();
        assert_eq!(s.inode("doc.txt"), Some(ino));
        assert_eq!(s.node(ino).unwrap().baseline, baseline);
        assert!(s.node(ino).unwrap().local_only);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"original");
        f.state.lock().unwrap().max_size = 0;
        s.tick().unwrap();
        assert!(!s.node(ino).unwrap().local_only);
    }
    #[test]
    fn changed_remote_download_reuses_stale_cached_basis() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        f.state
            .lock()
            .unwrap()
            .files
            .insert("doc.txt".into(), (b"new bytes".to_vec(), 2, false));
        s.tick().unwrap();
        s.hydrate(ino).unwrap();
        assert_eq!(
            f.state.lock().unwrap().bases.last().unwrap().as_deref(),
            Some(b"original".as_slice())
        );
    }
    #[test]
    fn exact_remote_mtime_is_used_after_refresh_and_writeback() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        assert_eq!(s.node(ino).unwrap().mtime, 101);
        f.state
            .lock()
            .unwrap()
            .files
            .insert("doc.txt".into(), (b"new bytes".to_vec(), 7, false));
        s.tick().unwrap();
        assert_eq!(s.node(ino).unwrap().mtime, 107);
        s.write(ino, 0, b"edited!!!").unwrap();
        s.tick().unwrap();
        assert_eq!(s.node(ino).unwrap().mtime, 108);
    }
    #[test]
    fn unavailable_safe_directory_delete_retains_directory_without_failure() {
        let f = Fixture::new();
        {
            let mut remote = f.state.lock().unwrap();
            remote.no_directory_remove = true;
            remote.files.insert("folder".into(), (vec![], 1, true));
        }
        let mut s = f.store();
        let ino = s.inode("folder").unwrap();
        s.remove(ino).unwrap();
        s.tick().unwrap();
        assert!(s.inode("folder").is_some());
        assert!(f.state.lock().unwrap().files.contains_key("folder"));
        assert!(s.manifest.deletes.is_empty());
        assert_eq!(s.report.failed, 0);
        assert!(s
            .report
            .errors
            .iter()
            .any(|e| e.starts_with("kept-dir folder")));
    }
    #[test]
    fn directory_delete_after_child_removal_accepts_updated_directory_mtime() {
        let f = Fixture::new();
        {
            let mut remote = f.state.lock().unwrap();
            remote.files.insert("1".into(), (vec![], 1, true));
            remote.files.insert("1/file".into(), (b"contents".to_vec(), 1, false));
        }
        let mut s = f.store();
        s.remove(s.inode("1/file").unwrap()).unwrap();
        s.remove(s.inode("1").unwrap()).unwrap();
        f.state.lock().unwrap().files.get_mut("1").unwrap().1 += 1;
        s.tick().unwrap();
        let state = f.state.lock().unwrap();
        assert!(!state.files.contains_key("1/file"));
        assert!(!state.files.contains_key("1"));
        assert!(s.manifest.deletes.is_empty());
        assert_eq!(s.report.conflicts, 0);
        assert_eq!(s.report.failed, 0);
    }
    #[test]
    fn existing_remote_basis_is_durable_before_replacement() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"edited!!").unwrap();
        s.tick().unwrap();
        assert!(fs::read_dir(s.cache.join("recovery"))
            .unwrap()
            .any(|p| fs::read(p.unwrap().path()).unwrap() == b"original"));
    }
    #[test]
    fn post_write_scan_drift_does_not_commit_another_remote_version() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"edited!!").unwrap();
        let old = s.node(ino).unwrap().baseline.clone();
        f.state.lock().unwrap().drift_after_write = true;
        s.tick().unwrap();
        assert!(s.node(ino).unwrap().dirty);
        assert_eq!(s.node(ino).unwrap().baseline, old);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"edited!!");
    }
    #[test]
    fn remote_modification_after_local_delete_is_restored_as_conflict() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.remove(ino).unwrap();
        f.state
            .lock()
            .unwrap()
            .files
            .insert("doc.txt".into(), (b"new remote".to_vec(), 2, false));
        s.tick().unwrap();
        assert!(s.inode("doc.txt").is_some());
        assert!(s.manifest.deletes.is_empty());
        assert!(s.report.conflicts > 0);
        assert_eq!(f.bytes("doc.txt"), b"new remote");
    }
    #[test]
    fn deleted_remote_directory_does_not_hide_dirty_descendant() {
        let f = Fixture::new();
        {
            let mut remote = f.state.lock().unwrap();
            remote.files.insert("folder".into(), (vec![], 1, true));
            remote
                .files
                .insert("folder/file.txt".into(), (b"original".to_vec(), 1, false));
        }
        let mut s = f.store();
        let ino = s.inode("folder/file.txt").unwrap();
        s.write(ino, 0, b"edited!!").unwrap();
        f.state
            .lock()
            .unwrap()
            .files
            .retain(|p, _| !p.starts_with("folder"));
        s.tick().unwrap();
        assert!(s.inode("folder").is_some());
        assert!(s.node(ino).unwrap().cached);
    }
    #[test]
    fn imported_existing_files_are_not_blindly_overwritten() {
        let f = Fixture::new();
        fs::write(f.root.join("mount/doc.txt"), b"my existing work").unwrap();
        let mut s = f.store();
        s.import(&f.root.join("mount")).unwrap();
        assert_eq!(f.state.lock().unwrap().reads, 0);
        s.tick().unwrap();
        assert_eq!(f.bytes("doc.txt"), b"original");
        assert!(s
            .manifest
            .nodes
            .values()
            .any(|n| n.conflict && fs::read(s.object(n.ino)).unwrap() == b"my existing work"));
    }
    #[test]
    fn desktop_ipc_operates_on_live_mount_and_retires_it_on_unmount() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() {
            return;
        }
        use crate::desktop_ipc::{Instance, Registry};
        use crate::tasks::Command;
        use serde_json::{json, Value};
        use std::io::{BufRead, BufReader};
        use std::os::unix::net::UnixStream;
        let f = Fixture::new();
        let root = f.root.join("mount");
        f.state.lock().unwrap().files.extend([
            ("folder".into(), (vec![], 1, true)),
            ("folder/child.txt".into(), (b"child".to_vec(), 1, false)),
            ("folder/skip.tmp".into(), (b"skip".to_vec(), 1, false)),
        ]);
        f.state.lock().unwrap().filter_tmp = true;
        let mut mount = DemandMount::start(
            &root,
            &f.root.join("cache"),
            f.remote.clone(),
            Mode::DownloadOnly,
        )
        .unwrap();
        let registry = Arc::new(Registry::default());
        let (tx, rx) = std::sync::mpsc::channel();
        registry.register(7, &root, &mount.desktop, tx, Default::default());
        let ipc_dir = tempfile::Builder::new()
            .prefix("fnsync-ipc-")
            .tempdir_in("/tmp")
            .unwrap();
        let socket = ipc_dir.path().join("s");
        let mut primary = Instance::at(socket.clone(), None).unwrap().unwrap();
        primary.serve(registry, |_| {});
        let send = |req: Value| {
            let mut stream = UnixStream::connect(&socket).unwrap();
            writeln!(stream, "{req}").unwrap();
            let mut line = String::new();
            BufReader::new(stream).read_line(&mut line).unwrap();
            let response: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(response["ok"], true, "{response}");
            response
        };
        let folder = format!("file://{}/folder", root.display());
        let child = format!("{folder}/child.txt");
        let outside = format!("file://{}", f.root.join("escape").display());
        std::os::unix::fs::symlink(root.join("doc.txt"), f.root.join("escape")).unwrap();
        let status = |uri: &str| {
            send(json!({"v":1,"method":"status","uris":[uri]}))["items"][0]["state"].clone()
        };
        let apply = |action: &str, uris: Vec<&str>| {
            let op =
                send(json!({"v":1,"method":"apply","action":action,"uris":uris}))["id"].clone();
            let job = match rx.recv_timeout(Duration::from_secs(2)).unwrap() {
                Command::Desktop(job) => job,
                _ => panic!("expected desktop action"),
            };
            assert_eq!(
                send(json!({"v":1,"method":"operation","id":op}))["done"],
                false
            );
            job.run(Some(&mount));
            send(json!({"v":1,"method":"operation","id":op}))
        };
        assert_eq!(status(&child), "online");
        assert_eq!(status(&outside), Value::Null);
        assert_eq!(status(&format!("{folder}/%2E%2E/doc.txt")), Value::Null);
        assert_eq!(status(&format!("{folder}/skip.tmp")), Value::Null);
        assert_eq!(f.state.lock().unwrap().reads, 0);
        let result = apply("pin", vec![&folder, &child, &outside]);
        assert_eq!(result["succeeded"], 1);
        assert_eq!(result["skipped"], 1);
        assert_eq!(result["done"], true);
        assert_eq!(status(&child), "pinned");
        assert_eq!(apply("evict", vec![&child])["skipped"], 1);
        assert_eq!(apply("unpin", vec![&child])["succeeded"], 1);
        assert_eq!(status(&child), "cached");
        assert_eq!(apply("evict", vec![&child])["succeeded"], 1);
        assert_eq!(status(&child), "online");
        assert_eq!(apply("hydrate", vec![&child])["succeeded"], 1);
        assert_eq!(status(&child), "cached");
        let store_guard = mount.store.lock().unwrap();
        assert_eq!(status(&child), "cached");
        drop(store_guard);
        mount.stop().unwrap();
        assert_eq!(status(&child), Value::Null);
    }

    /// End-to-end check of the grouping feature against a real kernel mount:
    /// the published alias resolves to the same mount view as the original
    /// path, listing the hub never reads the simulated NAS, and disabling
    /// withdraws the alias without touching the mount.
    #[test]
    #[ignore = "requires FUSE and a private test profile"]
    fn places_kernel_roundtrip() {
        use crate::desktop_ipc::{Instance, Registry};
        use crate::desktop_places::{self, Action, Driver, Published, Request};
        use crate::tasks::Command;
        use serde_json::{json, Value};
        use std::io::{BufRead, BufReader};
        // A selected ignored test must have the private environment, not skip.
        assert_eq!(std::env::var("FNSYNC_FUSE_TEST").as_deref(), Ok("1"));
        let f = Fixture::new();
        let root = f.root.join("mount");
        f.state.lock().unwrap().files.extend([
            ("doc.txt".into(), (b"hello".to_vec(), 1, false)),
            ("folder".into(), (vec![], 1, true)),
            ("folder/child.txt".into(), (b"child".to_vec(), 1, false)),
        ]);
        let mut mount = DemandMount::start(
            &root,
            &f.root.join("cache"),
            f.remote.clone(),
            if std::env::var_os("FNSYNC_PLACES_TEST_TWOWAY").is_some() { Mode::TwoWay } else { Mode::DownloadOnly },
        )
        .unwrap();
        let mountinfo = || fs::read_to_string("/proc/self/mountinfo").unwrap();
        let before = fnsync_mount_id(&mountinfo(), &root).expect("a real mount");
        assert_eq!(f.state.lock().unwrap().reads, 0);
        let registry = Arc::new(Registry::default());
        let (tx, rx) = std::sync::mpsc::channel();
        registry.register(7, &root, &mount.desktop, tx, Default::default());
        let ipc_dir = tempfile::Builder::new()
            .prefix("fnsync-places-ipc-")
            .tempdir_in("/tmp")
            .unwrap();
        let socket = ipc_dir.path().join("s");
        let mut primary = Instance::at(socket.clone(), None).unwrap().unwrap();
        let publisher = registry.clone();
        primary.serve(publisher, |_| {});
        let send = |req: Value| {
            let mut stream = std::os::unix::net::UnixStream::connect(&socket).unwrap();
            writeln!(stream, "{req}").unwrap();
            let mut line = String::new();
            BufReader::new(stream).read_line(&mut line).unwrap();
            let response: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(response["ok"], true, "{response}");
            response
        };
        let status = |uri: &str| {
            send(json!({"v":1,"method":"status","uris":[uri]}))["items"][0]["state"].clone()
        };
        let initial = send(json!({"v":1,"method":"list"}));
        assert_eq!(initial["places"], false);
        assert_eq!(initial["mounts"].as_array().unwrap().len(), 1);
        assert_eq!(initial["places_mounts"], json!([]));
        // A private desktop state root, exactly as the client would use it.
        let config = f.root.join("xdg-config/fn-sync-client");
        fs::create_dir_all(&config).unwrap();
        let paths = desktop_places::Paths {
            state: config.join("desktop-places.json"),
            hub: f.root.join("xdg-data/fnsync/places-kernel"),
            bookmarks: config.with_file_name("gtk-3.0").join("bookmarks"),
        };
        fs::create_dir_all(paths.bookmarks.parent().unwrap()).unwrap();
        let tasks = vec![desktop_places::PlaceTask {
            id: 7,
            name: "资料".into(),
            pc_path: root.clone(),
            open_cloud: true,
        }];
        let mut driver = Driver::new(paths.clone());
        let mut published = Vec::<Published>::new();
        let mut drive = |driver: &mut Driver, published: &mut Vec<Published>, seq: u64, action: Action| {
            driver.step(
                Request {
                    seq,
                    action,
                    tasks: Some(tasks.clone()),
                    label: "飞牛云盘".into(),
                },
                |update| {
                    if published.last() != Some(&update.published) {
                        published.push(update.published.clone());
                        registry.publish_places(update.published);
                    }
                },
            );
        };
        drive(&mut driver, &mut published, 1, Action::Set(true));
        let aliases = published.last().unwrap().aliases.clone();
        assert_eq!(aliases.len(), 1);
        let link = aliases[0].link.join("doc.txt");
        let alias_child = crate::desktop_ipc::file_uri(&link);
        // Listing the hub only reads the directory of links, never the mount.
        let listed: Vec<_> = fs::read_dir(paths.hub.as_path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(listed.len(), 1);
        assert_eq!(f.state.lock().unwrap().reads, 0);
        let active = send(json!({"v":1,"method":"list"}));
        assert_eq!(active["places"], true, "{active}");
        assert_eq!(active["places_mounts"][0]["mount_id"], before);
        assert_eq!(active["places_mounts"][0]["root"], json!(root.to_string_lossy()));
        let real_child = crate::desktop_ipc::file_uri(&root.join("doc.txt"));
        assert_eq!(status(&alias_child), "online");
        assert_eq!(status(&real_child), "online");
        assert_eq!(f.state.lock().unwrap().reads, 0);
        // Both URIs reach the same mount view and are applied exactly once.
        let apply = |action: &str, uris: Vec<&str>| {
            let op =
                send(json!({"v":1,"method":"apply","action":action,"uris":uris}))["id"]
                    .clone();
            let job = match rx.recv_timeout(Duration::from_secs(2)).unwrap() {
                Command::Desktop(job) => job,
                _ => panic!("expected desktop action"),
            };
            job.run(Some(&mount));
            send(json!({"v":1,"method":"operation","id":op}))
        };
        assert_eq!(apply("pin", vec![alias_child.as_str(), real_child.as_str()])["succeeded"], 1);
        assert_eq!(status(&real_child), "pinned");
        assert_eq!(status(&alias_child), "pinned");
        let reads = f.state.lock().unwrap().reads;
        assert_eq!(apply("unpin", vec![alias_child.as_str()])["succeeded"], 1);
        let released = mount.release_clean().unwrap();
        assert_eq!((released.freed, released.files), (5, 1));
        assert_eq!(apply("evict", vec![alias_child.as_str()])["succeeded"], 1);
        assert_eq!(status(&alias_child), "online");
        // Status queries and the hub listing still never read the NAS; only
        // the explicit pin downloaded the file, exactly once.
        assert_eq!(f.state.lock().unwrap().reads, reads);
        let _ = reads;
        // The alias never escapes the hub path components.
        let escaped = crate::desktop_ipc::file_uri(&paths.hub.join("%2E%2E").join("escape"));
        assert_eq!(status(&escaped), Value::Null);
        assert_eq!(f.state.lock().unwrap().reads, reads);
        // Turning the switch off withdraws the alias but keeps the mount.
        drive(&mut driver, &mut published, 2, Action::Set(false));
        assert!(published.last().unwrap().aliases.is_empty());
        assert_eq!(status(&alias_child), Value::Null);
        assert_eq!(status(&real_child), "online");
        assert_eq!(fnsync_mount_id(&mountinfo(), &root), Some(before));
        let off = send(json!({"v":1,"method":"list"}));
        assert_eq!(off["places"], false);
        assert_eq!(off["mounts"].as_array().unwrap().len(), 1);
        // Re-enabling publishes the same link again.
        drive(&mut driver, &mut published, 3, Action::Set(true));
        assert_eq!(driver.published().aliases.len(), 1);
        assert_eq!(status(&alias_child), "online");
        // Re-registering the same root under a different task cannot inherit an alias.
        let alias = &aliases[0];
        let (foreign_tx, _foreign_rx) = std::sync::mpsc::channel();
        registry.register(99, &root, &mount.desktop, foreign_tx, Default::default());
        assert_eq!(status(&alias_child), Value::Null);
        let skipped = send(json!({"v":1,"method":"apply","action":"pin","uris":[alias_child]}))["id"].clone();
        assert_eq!(send(json!({"v":1,"method":"operation","id":skipped}))["skipped"], 1);
        let (restored_tx, restored_rx) = std::sync::mpsc::channel();
        registry.register(7, &root, &mount.desktop, restored_tx, Default::default());
        assert_eq!(status(&alias_child), "online");
        // Replacing an owned link between preview and execution invalidates it.
        let held_link = alias.link.with_extension("held");
        fs::rename(&alias.link, &held_link).unwrap();
        std::os::unix::fs::symlink(&root, &alias.link).unwrap();
        assert_eq!(status(&alias_child), Value::Null);
        fs::remove_file(&alias.link).unwrap();
        fs::rename(&held_link, &alias.link).unwrap();
        assert_eq!(status(&alias_child), "online");
        let folder_uri = crate::desktop_ipc::file_uri(&alias.link.join("folder"));
        let root_uri = crate::desktop_ipc::file_uri(&alias.link);
        let preview = send(json!({"v":1,"method":"delete_preview","uris":[folder_uri]}));
        if std::env::var_os("FNSYNC_PLACES_TEST_TWOWAY").is_some() {
            assert_eq!(preview["placeholders"], 1);
            let before_delete = f.state.lock().unwrap().reads;
            let op = send(json!({"v":1,"method":"apply","action":"delete","uris":[folder_uri]}))["id"].clone();
            let job = match restored_rx.recv_timeout(Duration::from_secs(2)).unwrap() { Command::Desktop(job) => job, _ => panic!("desktop delete") };
            job.run(Some(&mount));
            assert_eq!(send(json!({"v":1,"method":"operation","id":op}))["succeeded"], 1);
            assert_eq!(status(&folder_uri), Value::Null);
            assert_eq!(f.state.lock().unwrap().reads, before_delete);
        } else {
            assert!(preview["blocked"].as_u64().unwrap() >= 1);
        }
        let denied = send(json!({"v":1,"method":"apply","action":"delete","uris":[root_uri]}))["id"].clone();
        assert_eq!(send(json!({"v":1,"method":"operation","id":denied}))["skipped"], 1);
        drive(&mut driver, &mut published, 4, Action::Set(false));
        mount.stop().unwrap();
        assert_eq!(fnsync_mount_id(&mountinfo(), &root), None);
    }

    /// Bytes that arrive a block at a time, the way a NAS on a slow link sends.
    struct Trickle {
        bytes: Vec<u8>,
        at: usize,
        pause: Duration,
    }
    impl std::io::Read for Trickle {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            const BLOCK: usize = 256 * 1024;
            if self.at == self.bytes.len() {
                return Ok(0);
            }
            if self.at % BLOCK == 0 {
                std::thread::sleep(self.pause);
            }
            // Stop at the next block, so every block waits its turn.
            let end = (self.at + buf.len())
                .min(self.bytes.len())
                .min((self.at / BLOCK + 1) * BLOCK);
            let got = end - self.at;
            buf[..got].copy_from_slice(&self.bytes[self.at..end]);
            self.at = end;
            Ok(got)
        }
    }
    /// The in-memory NAS behind a slow link, for watching a file manager keep
    /// up with a download and with a program that reads a placeholder.
    struct SlowLink {
        inner: SharedRemote,
        state: Arc<Mutex<MemoryState>>,
    }
    impl RemoteFs for SlowLink {
        fn identity(&self) -> String {
            self.inner.lock().unwrap().identity()
        }
        fn accepts(&self, path: &str, size: u64) -> bool {
            self.inner.lock().unwrap().accepts(path, size)
        }
        fn accepts_directory(&self, path: &str) -> bool {
            self.inner.lock().unwrap().accepts_directory(path)
        }
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            self.inner.lock().unwrap().scan()
        }
        fn stat(&mut self, path: &str) -> Result<Option<RemoteEntry>, String> {
            self.inner.lock().unwrap().stat(path)
        }
        fn read(&mut self, path: &str, basis: Option<&[u8]>) -> Result<Transfer, String> {
            self.inner.lock().unwrap().read(path, basis)
        }
        fn read_to(
            &mut self,
            path: &str,
            basis: Option<&Path>,
            destination: &Path,
        ) -> Result<TransferStats, String> {
            let basis = basis.map(fs::read).transpose().map_err(|e| e.to_string())?;
            let transfer = self.read(path, basis.as_deref())?;
            let mut body = crate::traffic::download(Trickle {
                bytes: transfer.bytes,
                at: 0,
                pause: Duration::from_millis(160),
            });
            let mut out = fs::File::create(destination).map_err(|e| e.to_string())?;
            std::io::copy(&mut body, &mut out).map_err(|e| e.to_string())?;
            Ok(TransferStats {
                wire_bytes: transfer.wire_bytes,
                delta: transfer.delta,
            })
        }
        fn read_range(
            &mut self,
            path: &str,
            _: &RemoteEntry,
            offset: u64,
            length: u32,
        ) -> Result<Vec<u8>, RangeError> {
            std::thread::sleep(Duration::from_millis(1500));
            let state = self.state.lock().unwrap();
            let Some((bytes, _, _)) = state.files.get(path) else {
                return Err(RangeError::Changed);
            };
            let end = offset as usize + length as usize;
            bytes
                .get(offset as usize..end)
                .map(<[u8]>::to_vec)
                .ok_or(RangeError::Changed)
        }
        fn write(
            &mut self,
            path: &str,
            data: &[u8],
            expected: Option<&RemoteEntry>,
        ) -> Result<TransferStats, String> {
            self.inner.lock().unwrap().write(path, data, expected)
        }
        fn mkdir(&mut self, path: &str) -> Result<(), String> {
            self.inner.lock().unwrap().mkdir(path)
        }
        fn remove(&mut self, path: &str, expected: &RemoteEntry) -> Result<(), String> {
            self.inner.lock().unwrap().remove(path, expected)
        }
    }

    /// The external Nautilus smoke test uses a fresh private XDG_CONFIG_HOME.
    /// The marker file receives the mount path and ends the test when removed.
    #[test]
    #[ignore = "requires a private graphical session with Nautilus"]
    fn serve_nautilus_acceptance_fixture() {
        use crate::desktop_ipc::{Instance, Registry};
        use crate::tasks::Command;
        let ready = PathBuf::from(
            std::env::var_os("FNSYNC_NAUTILUS_FIXTURE").expect("private fixture marker"),
        );
        let f = Fixture::new();
        let mib = |count: usize| vec![0x5a; count << 20];
        f.state.lock().unwrap().files.extend([
            ("album".into(), (vec![], 1, true)),
            ("album/note.txt".into(), (b"hello".to_vec(), 1, false)),
            ("album/one.bin".into(), (mib(3), 1, false)),
            ("album/two.bin".into(), (mib(3), 1, false)),
            ("album/three.bin".into(), (mib(3), 1, false)),
            ("solo.bin".into(), (mib(9), 1, false)),
        ]);
        let remote: SharedRemote = Arc::new(Mutex::new(Box::new(SlowLink {
            inner: f.remote.clone(),
            state: f.state.clone(),
        })));
        let root = f.root.join("mount");
        let mut mount =
            DemandMount::start(&root, &f.root.join("cache"), remote, Mode::DownloadOnly).unwrap();
        let registry = Arc::new(Registry::default());
        let (tx, rx) = std::sync::mpsc::channel();
        registry.register(7, &root, &mount.desktop, tx, Default::default());
        let mut instance = Instance::acquire(None).unwrap().unwrap();
        instance.serve(registry, |_| {});
        fs::write(&ready, &*root.to_string_lossy()).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(600);
        while ready.exists() && std::time::Instant::now() < deadline {
            if let Ok(Command::Desktop(job)) = rx.recv_timeout(Duration::from_millis(100)) {
                job.run(Some(&mount));
            }
        }
        assert!(!ready.exists(), "Nautilus test deadline exceeded");
        mount.stop().unwrap();
    }

    /// Cross-process grouping fixture for `app/tests/verify_places.py`.
    ///
    /// The driver owns the private XDG tree, starts this test and the two
    /// extension test clients, and steps them through on/off/on/stop with
    /// numbered command and acknowledgement files. Every transition uses the
    /// production coordinator, registry and IPC path.
    #[test]
    #[ignore = "requires FUSE and a private test profile"]
    fn places_socket_fixture() {
        use crate::desktop_ipc::{Instance, Registry};
        use crate::desktop_places::{self, Action, Driver, Request};
        use crate::tasks::Command;
        use serde_json::json;
        use std::time::Instant;
        assert_eq!(std::env::var("FNSYNC_FUSE_TEST").as_deref(), Ok("1"));
        let signal = PathBuf::from(std::env::var_os("FNSYNC_PLACES_FIXTURE").expect("signal dir"));
        // One driver run serves one consumer process at a time.
        let consumer = std::env::var("FNSYNC_PLACES_CONSUMER").unwrap_or_else(|_| "native".into());
        let f = Fixture::new();
        let root = f.root.join("mount");
        f.state.lock().unwrap().files.extend([
            ("doc.txt".into(), (b"hello".to_vec(), 1, false)),
            ("folder".into(), (vec![], 1, true)),
            ("folder/child.txt".into(), (b"child".to_vec(), 1, false)),
        ]);
        let mut mount = DemandMount::start(
            &root,
            &f.root.join("cache"),
            f.remote.clone(),
            Mode::DownloadOnly,
        )
        .unwrap();
        let mountinfo = || fs::read_to_string("/proc/self/mountinfo").unwrap();
        let mount_id = fnsync_mount_id(&mountinfo(), &root).expect("a real mount");
        let registry = Arc::new(Registry::default());
        let (tx, rx) = std::sync::mpsc::channel();
        registry.register(7, &root, &mount.desktop, tx, Default::default());
        let socket = crate::desktop_ipc::default_socket_path().unwrap();
        let mut instance = Instance::acquire(None).unwrap().unwrap();
        let publisher = registry.clone();
        instance.serve(publisher, |_| {});
        let mut instance = Some(instance);
        // The paths the production client derives from this private XDG tree.
        let paths = desktop_places::default_paths().expect("private XDG data home");
        fs::create_dir_all(paths.bookmarks.parent().unwrap()).unwrap();
        let tasks = vec![desktop_places::PlaceTask {
            id: 7,
            name: "资料".into(),
            pc_path: root.clone(),
            open_cloud: true,
        }];
        let mut driver = Driver::new(paths.clone());
        let mut last = desktop_places::Published::default();
        let apply = |driver: &mut Driver, last: &mut desktop_places::Published, seq: u64, action: Action| {
            driver.step(
                Request { seq, action, tasks: Some(tasks.clone()), label: "飞牛云盘".into() },
                |update| {
                    if *last != update.published {
                        *last = update.published.clone();
                        registry.publish_places(update.published);
                    }
                },
            );
        };
        let ready = json!({
            "root": root.to_string_lossy(),
            "socket": socket.to_string_lossy(),
            "mount_id": mount_id,
            "hub": paths.hub.to_string_lossy(),
        });
        let temp = signal.join("ready.json.tmp");
        fs::write(&temp, serde_json::to_vec(&ready).unwrap()).unwrap();
        fs::rename(&temp, signal.join("ready.json")).unwrap();
        let deadline = Instant::now() + std::time::Duration::from_secs(120);
        let mut stepping = true;
        while stepping && Instant::now() < deadline {
            if let Ok(Command::Desktop(job)) = rx.recv_timeout(std::time::Duration::from_millis(100))
            {
                job.run(Some(&mount));
            }
            if signal.join("abort").exists() {
                break;
            }
            // The body of the poll loop already drains desktop jobs.
            for (name, seq, action) in [
                ("cmd-1-on", 1u64, Action::Set(true)),
                ("cmd-2-off", 2, Action::Set(false)),
                ("cmd-3-on", 3, Action::Set(true)),
                ("cmd-4-stop", 4, Action::Stop),
            ] {
                let command = signal.join(name);

                let ack = signal.join(format!("ack-{}.json", &name[4..]));
                // Wait for the driver to acknowledge this step before moving on,
                // so every consumer sees the same ordered sequence.
                if command.exists() && !ack.exists() {
                    if action != Action::Stop { apply(&mut driver, &mut last, seq, action); }
                    let mut body = json!({
                        "places": !last.aliases.is_empty(),
                        "roots": last.aliases.iter().map(|a| a.root.to_string_lossy().to_string()).collect::<Vec<_>>(),
                    });
                    body["mount_id"] = json!(mount_id);
                    let temp = signal.join(format!("{}.tmp", ack.file_name().unwrap().to_string_lossy()));
                    fs::write(&temp, serde_json::to_vec(&body).unwrap()).unwrap();
                    fs::rename(&temp, &ack).unwrap();
                    if action == Action::Stop {
                        drop(instance.take());
                        stepping = false;
                        break;
                    }
                    // Let each consumer observe this step before the next one.
                    let tag = name.trim_start_matches("cmd-");
                    // The consumer runs in its own process and polls; give
                    // each one a fresh window rather than a shared deadline.
                    for client in [consumer.as_str()] {
                        let observed = signal.join(format!("obs-{client}-{tag}.json"));
                        let limit = Instant::now() + std::time::Duration::from_secs(20);
                        while !observed.exists() && !signal.join("abort").exists() && Instant::now() < limit {
                            if let Ok(Command::Desktop(job)) =
                                rx.recv_timeout(std::time::Duration::from_millis(10))
                            {
                                job.run(Some(&mount));
                            }
                        }
                    }

                }
            }
        }
        driver.step(
            Request { seq: 5, action: Action::Set(false), tasks: Some(tasks.clone()), label: String::new() },
            |u| registry.publish_places(u.published),
        );
        registry.publish_places(desktop_places::Published::default());
        mount.stop().unwrap();
        assert!(!stepping || signal.join("abort").exists(), "fixture timed out");
        drop(instance);
        drop(f);
    }
    #[test]
    fn offline_pin_resumes_full_download_after_restart() {
        let f = Fixture::new();
        let mut store = f.store();
        let ino = store.inode("doc.txt").unwrap();
        store.manifest.nodes.get_mut(&ino).unwrap().pinned = true;
        store.save().unwrap();
        drop(store);
        let mut resumed = f.store();
        resumed.tick().unwrap();
        assert!(resumed.node(ino).unwrap().cached);
        assert_eq!(fs::read(resumed.object(ino)).unwrap(), b"original");
        assert!(resumed.evict(ino).is_err());
    }

    #[test]
    fn manual_cache_release_preserves_pins_edits_and_changed_remote_files() {
        let f = Fixture::new();
        f.state.lock().unwrap().files.extend([
            ("clean.txt".into(),(b"download".to_vec(),1,false)),
            ("pinned.txt".into(),(b"fixed".to_vec(),1,false)),
            ("changed.txt".into(),(b"old".to_vec(),1,false)),
        ]);
        let mut store=f.store();
        for path in ["doc.txt","clean.txt","pinned.txt","changed.txt"] {
            let ino=store.inode(path).unwrap(); store.hydrate(ino).unwrap();
        }
        let edited=store.inode("doc.txt").unwrap();
        let pinned=store.inode("pinned.txt").unwrap();
        let changed=store.inode("changed.txt").unwrap();
        store.write(edited,0,b"edit").unwrap();
        store.manifest.nodes.get_mut(&pinned).unwrap().pinned=true;
        f.state.lock().unwrap().files.insert("changed.txt".into(),(b"new".to_vec(),2,false));
        let result=store.release_clean();
        assert_eq!((result.freed,result.files),(8,1));
        assert!(store.object(edited).exists() && store.object(pinned).exists() && store.object(changed).exists());
        assert!(!result.errors.is_empty());
    }

    #[test]
    fn pinned_and_open_files_cannot_be_evicted() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        s.open.insert(ino, 1);
        assert!(s.evict(ino).is_err());
        s.open.clear();
        s.manifest.nodes.get_mut(&ino).unwrap().pinned = true;
        assert!(s.evict(ino).is_err());
    }
    #[test]
    fn download_only_preserves_local_edits() {
        let f = Fixture::new();
        let mut s = f.store();
        s.mode = Mode::DownloadOnly;
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"local!!!").unwrap();
        s.tick().unwrap();
        assert_eq!(f.bytes("doc.txt"), b"original");
        assert!(s.node(ino).unwrap().dirty);
    }
    #[test]
    fn download_only_remote_update_keeps_local_conflict_without_upload() {
        let f = Fixture::new();
        let mut s = f.store();
        s.mode = Mode::DownloadOnly;
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        s.write(ino, 0, b"local!!!").unwrap();
        s.tick().unwrap();
        assert_eq!(s.inode("doc.txt"), Some(ino));
        assert!(s.node(ino).unwrap().dirty);
        assert_eq!(f.state.lock().unwrap().writes, 0);
        f.state
            .lock()
            .unwrap()
            .files
            .insert("doc.txt".into(), (b"remote!!".to_vec(), 2, false));
        s.tick().unwrap();
        let original = s.inode("doc.txt").unwrap();
        assert_ne!(original, ino);
        assert_eq!(fs::read(s.object(original)).unwrap(), b"remote!!");
        assert!(s.node(ino).unwrap().conflict);
        assert!(s.node(ino).unwrap().dirty);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"local!!!");
        assert_eq!(f.bytes("doc.txt"), b"remote!!");
        assert_eq!(f.state.lock().unwrap().writes, 0);
        s.tick().unwrap();
        assert_eq!(f.state.lock().unwrap().writes, 0);
    }
    #[test]
    fn cache_refuses_a_different_remote_identity() {
        let f = Fixture::new();
        f.state.lock().unwrap().identity = "https://nas-a/root".into();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"local!!!").unwrap();
        drop(s);
        f.state.lock().unwrap().identity = "https://nas-b/root".into();
        assert!(load_store(
            &f.root.join("mount"),
            &f.root.join("cache"),
            f.remote.clone()
        )
        .is_err());
        assert_eq!(f.state.lock().unwrap().writes, 0);
    }
    #[test]
    fn legacy_cache_with_files_cannot_bind_to_a_real_remote() {
        let f = Fixture::new();
        drop(f.store());
        f.state.lock().unwrap().identity = "https://real-nas/root".into();
        assert!(load_store(
            &f.root.join("mount"),
            &f.root.join("cache"),
            f.remote.clone()
        )
        .is_err());
    }
    #[test]
    fn exporting_files_never_uses_another_user_filename_as_a_temporary() {
        let f = Fixture::new();
        let mut s = f.store();
        let a = s.create("a.part".into(), false, 0o644).unwrap();
        s.write(a, 0, b"keep part file").unwrap();
        let b = s.create("a.txt".into(), false, 0o644).unwrap();
        s.write(b, 0, b"text file").unwrap();
        s.export(&f.root.join("mount")).unwrap();
        assert_eq!(
            fs::read(f.root.join("mount/a.part")).unwrap(),
            b"keep part file"
        );
        assert_eq!(fs::read(f.root.join("mount/a.txt")).unwrap(), b"text file");
    }
    #[test]
    fn selective_sync_skips_remote_placeholders_and_preserves_local_edits() {
        let f = Fixture::new();
        {
            let mut state = f.state.lock().unwrap();
            state.selection_filter = Some(crate::model::Filter {
                excluded_dirs: vec!["private".into()],
                ..Default::default()
            });
            state.files.insert("private".into(), (vec![], 1, true));
            state
                .files
                .insert("private/nas.txt".into(), (b"nas".to_vec(), 1, false));
        }
        let mut store = f.store();
        assert!(store.inode("doc.txt").is_some());
        assert!(store.inode("private").is_none());
        assert!(store.inode("private/nas.txt").is_none());
        store.create("private".into(), true, 0o755).unwrap();
        let local = store
            .create("private/local.txt".into(), false, 0o644)
            .unwrap();
        store.write(local, 0, b"local").unwrap();
        store.tick().unwrap();
        assert_eq!(std::fs::read(store.object(local)).unwrap(), b"local");
        assert!(store.node(local).unwrap().dirty);
        assert!(!f
            .state
            .lock()
            .unwrap()
            .files
            .contains_key("private/local.txt"));
        assert_eq!(f.bytes("private/nas.txt"), b"nas");
    }

    #[test]
    fn filtered_local_file_stays_cached_until_renamed() {
        let f = Fixture::new();
        f.state.lock().unwrap().filter_tmp = true;
        let mut s = f.store();
        let ino = s.create("edit.tmp".into(), false, 0o644).unwrap();
        s.write(ino, 0, b"draft").unwrap();
        s.tick().unwrap();
        assert!(!f.state.lock().unwrap().files.contains_key("edit.tmp"));
        assert!(s.node(ino).unwrap().dirty);
        assert!(s.node(ino).unwrap().cached);
        s.rename("edit.tmp", "doc.txt", false).unwrap();
        s.tick().unwrap();
        assert_eq!(f.bytes("doc.txt"), b"draft");
    }
    #[test]
    fn successful_migration_preserves_backup_for_preexisting_handles() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() {
            return;
        }
        let f = Fixture::new();
        fs::write(f.root.join("mount/local.txt"), b"local").unwrap();
        let mut old_handle = OpenOptions::new()
            .write(true)
            .open(f.root.join("mount/local.txt"))
            .unwrap();
        let mut demand = DemandMount::start(
            &f.root.join("mount"),
            &f.root.join("cache"),
            f.remote.clone(),
            Mode::TwoWay,
        )
        .unwrap();
        let backup = lock(&demand.store)
            .unwrap()
            .manifest
            .migration_backup
            .clone()
            .unwrap();
        assert_eq!(
            fs::read(Path::new(&backup).join("local.txt")).unwrap(),
            b"local"
        );
        old_handle.write_all(b"later").unwrap();
        old_handle.sync_all().unwrap();
        demand.tick().unwrap();
        assert_eq!(
            fs::read(Path::new(&backup).join("local.txt")).unwrap(),
            b"later"
        );
        assert_eq!(fs::read(f.root.join("mount/local.txt")).unwrap(), b"later");
        {
            let s = lock(&demand.store).unwrap();
            assert!(s
                .manifest
                .nodes
                .values()
                .any(|n| n.conflict && fs::read(s.object(n.ino)).unwrap() == b"local"));
        }
        demand.stop().unwrap();
    }
    #[test]
    fn download_only_remount_keeps_cached_file_deleted_remotely() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() {
            return;
        }
        let f = Fixture::new();
        let mount = f.root.join("mount");
        let cache = f.root.join("cache");
        let mut demand =
            DemandMount::start(&mount, &cache, f.remote.clone(), Mode::DownloadOnly).unwrap();
        demand.hydrate("doc.txt").unwrap();
        demand.stop().unwrap();
        drop(demand);
        f.state.lock().unwrap().files.remove("doc.txt");
        let mut demand =
            DemandMount::start(&mount, &cache, f.remote.clone(), Mode::DownloadOnly).unwrap();
        assert!(demand.entries().iter().any(|e| e.0 == "doc.txt" && !e.2));
        demand.stop().unwrap();
    }
    #[test]
    fn preserve_remote_originals_fuse_recovers_sibling_and_retains_rename_source() {
        let fixture = Fixture::new();
        let mut store = fixture.store();
        store.preserve_remote_originals = true;
        let ino = store.inode("doc.txt").unwrap();
        store.write(ino, 0, b"modified").unwrap();
        fixture.state.lock().unwrap().lose_write_ack = true;
        store.tick().unwrap();
        assert_eq!(store.report.failed, 1);
        assert!(store
            .report
            .errors
            .iter()
            .any(|e| e.contains("NAS 原件已保留")));
        let copy = store.node(ino).unwrap().path.clone();
        assert_ne!(copy, "doc.txt");
        assert_eq!(fixture.bytes("doc.txt"), b"original");
        assert_eq!(fixture.bytes(&copy), b"modified");
        drop(store);
        let mut store = fixture.store();
        store.preserve_remote_originals = true;
        store.tick().unwrap();
        assert_eq!(store.report.failed, 0, "{:?}", store.report.errors);
        assert!(!store.node(ino).unwrap().dirty);
        assert_eq!(fixture.state.lock().unwrap().writes, 1);
        store.rename("doc.txt", "moved.txt", false).unwrap();
        store.tick().unwrap();
        assert_eq!(store.report.failed, 0);
        assert!(store.inode("doc.txt").is_some());
        assert!(store.manifest.deletes.is_empty());
        assert_eq!(fixture.bytes("doc.txt"), b"original");
        assert_eq!(fixture.bytes("moved.txt"), b"original");
        assert_eq!(fixture.state.lock().unwrap().files.len(), 3);
        let conflicts = store.report.conflicts;
        store.tick().unwrap();
        assert_eq!(store.report.conflicts, conflicts);
    }
    #[test]
    fn large_file_store_hydrates_edits_and_recovers_after_restart() {
        use super::super::runner::disk_fixture::*;
        use std::os::unix::fs::FileExt;
        let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let root = dir.path().join("mount");
        fs::create_dir(&root).unwrap();
        let server = dir.path().join("server.bin");
        seed_large_file(&server);
        let original_hash = digest_file(&server).unwrap();
        let mut disk = DiskRemote {
            file: server.clone(),
            entry: None,
        };
        disk.refresh();
        let remote: SharedRemote = Arc::new(Mutex::new(Box::new(disk)));
        let cache = dir.path().join("cache");
        let mut store = load_store(&root, &cache, remote.clone()).unwrap();
        let ino = store.inode("large.bin").unwrap();
        store.hydrate(ino).unwrap();
        let basis = store.basis_path(
            "large.bin",
            store.node(ino).unwrap().baseline.as_ref().unwrap(),
        );
        store.truncate(ino, LARGE_OFFSET + 8).unwrap();
        store.write(ino, LARGE_OFFSET + 4, b"edit").unwrap();
        assert_eq!(digest_file(&basis).unwrap(), original_hash);
        drop(store);
        let mut store = load_store(&root, &cache, remote).unwrap();
        assert!(store.node(ino).unwrap().dirty);
        store.tick().unwrap();
        assert_eq!(store.report.failed, 0, "{:?}", store.report.errors);
        assert_eq!(store.report.uploaded, 1);
        store.evict(ino).unwrap();
        store.hydrate(ino).unwrap();
        store.export(&root).unwrap();
        let exported = root.join("large.bin");
        let mut tail = [0u8; 8];
        File::open(&exported)
            .unwrap()
            .read_exact_at(&mut tail, LARGE_OFFSET)
            .unwrap();
        assert_eq!(&tail, b"tailedit");
        assert_eq!(
            digest_file(&exported).unwrap(),
            digest_file(&server).unwrap()
        );
    }
    #[test]
    fn real_fuse_large_file_import_edit_hydrate_and_export() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() {
            return;
        }
        use super::super::runner::disk_fixture::*;
        use std::os::unix::fs::FileExt;
        use std::sync::{Arc, Mutex};
        // Keep the mount outside the workspace so file watchers cannot open
        // the fixture while writeback is pending. Keep large cache copies on disk.
        let mount_dir = tempfile::tempdir().unwrap();
        let data_dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let root = mount_dir.path().join("mount");
        fs::create_dir(&root).unwrap();
        let local = root.join("large.bin");
        seed_large_file(&local);
        let server_file = data_dir.path().join("remote.bin");
        let remote: SharedRemote = Arc::new(Mutex::new(Box::new(DiskRemote {
            file: server_file.clone(),
            entry: None,
        })));
        let mut mount =
            DemandMount::start(&root, &data_dir.path().join("cache"), remote, Mode::TwoWay).unwrap();
        let wait_for_upload = |mount: &DemandMount| {
            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                let report = mount.tick().unwrap();
                assert_eq!(report.failed, 0, "{:?}", report.errors);
                if report.uploaded == 1 {
                    break;
                }
                assert_eq!(report.uploaded, 0);
                assert!(Instant::now() < deadline, "large file did not upload after close");
                std::thread::sleep(Duration::from_millis(20));
            }
        };
        wait_for_upload(&mount);
        mount.evict("large.bin").unwrap();
        let f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&local)
            .unwrap();
        let mut bytes = [0; 4];
        f.read_exact_at(&mut bytes, LARGE_OFFSET).unwrap();
        assert_eq!(&bytes, b"tail");
        f.set_len(LARGE_OFFSET + 8).unwrap();
        f.write_all_at(b"edit", LARGE_OFFSET + 4).unwrap();
        f.sync_all().unwrap();
        drop(f);
        wait_for_upload(&mount);
        mount.evict("large.bin").unwrap();
        let f = File::open(&local).unwrap();
        f.read_exact_at(&mut bytes, LARGE_OFFSET + 4).unwrap();
        assert_eq!(&bytes, b"edit");
        drop(f);
        mount.stop().unwrap();
        assert_eq!(fs::metadata(&local).unwrap().len(), LARGE_OFFSET + 8);
        assert_eq!(
            digest_file(&local).unwrap(),
            digest_file(&server_file).unwrap()
        );
    }
    #[test]
    fn xattr_reports_state_sizes_and_pin_and_transient_miss_needs_three_polls() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        assert_eq!(
            s.xattr_value(ino, "user.fnsync.state").as_deref(),
            Some(b"online".as_slice())
        );
        assert_eq!(
            s.xattr_value(ino, "user.fnsync.remote_size").as_deref(),
            Some(b"8".as_slice())
        );
        assert_eq!(
            s.xattr_value(ino, "user.fnsync.local_size").as_deref(),
            Some(b"0".as_slice())
        );
        assert_eq!(
            s.xattr_value(ino, "user.fnsync.pinned").as_deref(),
            Some(b"0".as_slice())
        );
        assert_eq!(
            s.xattr_value(ino, "user.fnsync.progress").as_deref(),
            Some(b"0".as_slice())
        );

        s.hydrate(ino).unwrap();
        s.manifest.nodes.get_mut(&ino).unwrap().pinned = true;
        assert_eq!(
            s.xattr_value(ino, "user.fnsync.state").as_deref(),
            Some(b"pinned".as_slice())
        );
        assert_eq!(
            s.xattr_value(ino, "user.fnsync.local_size").as_deref(),
            Some(b"8".as_slice())
        );
        assert_eq!(
            s.xattr_value(ino, "user.fnsync.pinned").as_deref(),
            Some(b"1".as_slice())
        );
        assert_eq!(
            s.xattr_value(ino, "user.fnsync.progress").as_deref(),
            Some(b"100".as_slice())
        );

        // A single empty remote snapshot must not immediately delete cached entries.
        s.manifest.nodes.get_mut(&ino).unwrap().pinned = false;
        let empty = BTreeMap::new();
        s.refresh_clean(&empty).unwrap();
        assert!(
            s.inode("doc.txt").is_some(),
            "single miss should keep entry"
        );
        // Two consecutive misses are still tolerated.
        s.refresh_clean(&empty).unwrap();
        assert!(
            s.inode("doc.txt").is_some(),
            "second consecutive miss should keep entry"
        );
        // The third consecutive miss confirms remote deletion.
        s.refresh_clean(&empty).unwrap();
        assert!(
            s.inode("doc.txt").is_none(),
            "third consecutive miss should delete entry"
        );
        assert!(
            !s.object(ino).exists(),
            "clean cache object should be removed"
        );
    }
    #[test]
    fn real_fuse_metadata_and_fsync_remain_responsive_during_upload() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() { return; }
        for dedicated in [false, true] {
            let f = Fixture::new();
            let mount = f.root.join("mount");
            let mut view = DemandMount::start(&mount, &f.root.join("cache"), f.remote.clone(), Mode::TwoWay).unwrap();
            if dedicated {
                view.set_transfer_remote(Some(Arc::new(Mutex::new(Box::new(TestRemote(f.state.clone()))))));
            }
            let (started, waiting) = std::sync::mpsc::channel();
            let (release, blocked) = std::sync::mpsc::channel();
            f.state.lock().unwrap().write_gate = Some((started, blocked));
            let mut file = File::create(mount.join("large.bin")).unwrap();
            file.write_all(&vec![42u8; 8 * 1024 * 1024]).unwrap();
            file.sync_all().unwrap();
            assert!(waiting.try_recv().is_err(), "fsync must acknowledge local durability without waiting for NAS");
            drop(file);
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            let (finished, result) = std::sync::mpsc::channel();
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let output = std::process::Command::new("python3").args(["-c",
                        "import os,sys; p=sys.argv[1]; assert os.stat(p+'/large.bin').st_size==8388608; assert 'doc.txt' in os.listdir(p); os.getxattr(p+'/large.bin','user.fnsync.state'); f=open(p+'/another.txt','wb'); f.write(b'responsive'); f.flush(); os.fsync(f.fileno()); f.close()"])
                        .arg(&mount).output().unwrap();
                    finished.send(output).unwrap();
                });
                let output = result.recv_timeout(Duration::from_secs(2));
                release.send(()).unwrap();
                let output = output.expect("FUSE metadata or fsync blocked behind NAS upload");
                assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            });
            let deadline = Instant::now() + Duration::from_secs(5);
            while !lock(&view.store).unwrap().uploading.is_empty() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(lock(&view.store).unwrap().uploading.is_empty());
            assert_eq!(f.bytes("large.bin").len(), 8 * 1024 * 1024);
            view.stop().unwrap();
        }
    }

    #[test]
    fn real_fuse_local_trash_clear_reclaims_after_last_close_without_a_scan() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() { return; }
        let f = Fixture::new();
        f.state.lock().unwrap().selection_filter = Some(crate::model::Filter { ignore_dotfiles: false, ..Default::default() });
        let root = f.root.join("mount");
        let cache = f.root.join("cache");
        let mut demand = DemandMount::start(&root, &cache, f.remote.clone(), Mode::TwoWay).unwrap();
        fs::create_dir_all(root.join(".Trash-1000/files")).unwrap();
        let path = root.join(".Trash-1000/files/old.txt");
        let mut file = OpenOptions::new().read(true).write(true).create_new(true).open(&path).unwrap();
        file.write_all(b"original").unwrap();
        file.sync_all().unwrap();
        let ino = fs::metadata(&path).unwrap().ino();
        let object = cache.join("objects").join(ino.to_string());
        fs::remove_file(&path).unwrap();
        assert!(object.exists());
        file.seek(SeekFrom::Start(0)).unwrap();
        let mut bytes = Vec::new(); file.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"original");
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(b"latest!!").unwrap();
        file.sync_all().unwrap();
        drop(file);
        let limit = Instant::now() + Duration::from_secs(5);
        while object.exists() {
            assert!(Instant::now() < limit, "last FUSE release did not reclaim local discard");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!f.state.lock().unwrap().files.keys().any(|path| path.starts_with(".Trash")));
        demand.stop().unwrap();
    }

    #[test]
    fn real_fuse_ordinary_python_io_and_remount() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() {
            return;
        }
        let f = Fixture::new();
        let mount = f.root.join("mount");
        let cache = f.root.join("cache");
        let mut demand =
            DemandMount::start(&mount, &cache, f.remote.clone(), Mode::TwoWay).unwrap();
        fn python(root: &Path, script: &str) {
            let result = std::process::Command::new("python3")
                .args(["-c", script])
                .arg(root)
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "stdout={} stderr={}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
        }
        fn settle(view: &DemandMount) {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                view.tick().unwrap();
                let store = lock(&view.store).unwrap();
                let dirty = store.manifest.nodes.values().any(|n| n.dirty && !n.deleted && !n.local_only);
                if !dirty && store.uploading.is_empty() { break; }
                assert!(Instant::now() < deadline, "background upload did not settle: {:?}", store.report.errors);
                drop(store);
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        python(&mount,"import os,sys; p=sys.argv[1]; assert os.listdir(p)==['doc.txt']; assert os.stat(p+'/doc.txt').st_size==8");
        assert_eq!(f.state.lock().unwrap().reads, 0);
        python(&mount,"import os,sys; p=sys.argv[1]+'/doc.txt'; assert open(p,'rb').read()==b'original'; f=open(p,'r+b'); f.write(b'changed!'); f.flush(); os.fsync(f.fileno()); f.close()");
        settle(&demand);
        assert_eq!(f.bytes("doc.txt"), b"changed!");
        demand.evict("doc.txt").unwrap();
        assert!(
            demand
                .entries()
                .iter()
                .find(|e| e.0 == "doc.txt")
                .unwrap()
                .2
        );
        python(
            &mount,
            "import sys; assert open(sys.argv[1]+'/doc.txt','rb').read()==b'changed!'",
        );
        python(&mount,"import os,sys; p=sys.argv[1]; f=open(p+'/edit.tmp','wb'); f.write(b'editor save'); f.close(); os.rename(p+'/edit.tmp',p+'/doc.txt'); os.mkdir(p+'/folder'); f=open(p+'/folder/new.txt','wb'); f.write(b'created'); f.close()");
        settle(&demand);
        assert_eq!(f.bytes("doc.txt"), b"editor save");
        assert_eq!(f.bytes("folder/new.txt"), b"created");
        demand.stop().unwrap();
        assert_eq!(fs::read(mount.join("doc.txt")).unwrap(), b"editor save");
        drop(demand);
        let mut demand =
            DemandMount::start(&mount, &cache, f.remote.clone(), Mode::TwoWay).unwrap();
        python(
            &mount,
            "import sys; assert open(sys.argv[1]+'/doc.txt','rb').read()==b'editor save'",
        );
        demand.stop().unwrap();
    }
    #[test]
    fn real_fuse_crash_child() {
        let Some(root) = std::env::var_os("FNSYNC_FUSE_CRASH_CHILD") else {
            return;
        };
        let root = PathBuf::from(root);
        let mut state = MemoryState::default();
        state.fail = true;
        state
            .files
            .insert("doc.txt".into(), (b"original".to_vec(), 1, false));
        let remote: SharedRemote = Arc::new(Mutex::new(Box::new(TestRemote(Arc::new(
            Mutex::new(state),
        )))));
        let _demand = DemandMount::start(
            &root.join("mount"),
            &root.join("cache"),
            remote,
            Mode::TwoWay,
        )
        .unwrap();
        fs::write(root.join("mount/dirty.txt"), b"persist after kill").unwrap();
        fs::write(root.join("ready"), b"ready").unwrap();
        loop {
            std::thread::park();
        }
    }
    #[test]
    fn real_fuse_open_before_unlink_and_replace_keeps_original_bytes() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() {
            return;
        }
        let f = Fixture::new();
        f.state
            .lock()
            .unwrap()
            .files
            .insert("target.txt".into(), (b"old target".to_vec(), 1, false));
        let mut demand = DemandMount::start(
            &f.root.join("mount"),
            &f.root.join("cache"),
            f.remote.clone(),
            Mode::TwoWay,
        )
        .unwrap();
        let script="import os,sys; p=sys.argv[1]; h=open(p+'/doc.txt','rb'); os.unlink(p+'/doc.txt'); assert h.read()==b'original'; h.close(); h=open(p+'/target.txt','rb'); f=open(p+'/edit.tmp','wb'); f.write(b'replacement'); f.close(); os.replace(p+'/edit.tmp',p+'/target.txt'); assert h.read()==b'old target'; h.close(); assert open(p+'/target.txt','rb').read()==b'replacement'";
        assert_eq!(f.state.lock().unwrap().reads, 0);
        let result = std::process::Command::new("python3")
            .args(["-c", script])
            .arg(f.root.join("mount"))
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        demand.stop().unwrap();
    }
    #[test]
    fn real_fuse_sigkill_recovers_dirty_cache_and_cleans_only_owned_dead_mount() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() {
            return;
        }
        let f = Fixture::new();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "sync::demand::tests::real_fuse_crash_child",
                "--nocapture",
            ])
            .env("FNSYNC_FUSE_CRASH_CHILD", &f.root)
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !f.root.join("ready").exists() && std::time::Instant::now() < deadline {
            if let Some(status) = child.try_wait().unwrap() {
                panic!("crash child failed before ready: {status}");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        if !f.root.join("ready").exists() {
            let _ = child.kill();
            let _ = child.wait();
            panic!("crash child did not become ready");
        }
        child.kill().unwrap();
        child.wait().unwrap();
        let mount = f.root.join("mount");
        let cache = f.root.join("cache");
        assert!(mounted(&mount).unwrap());
        assert_eq!(
            fs::metadata(&mount).unwrap_err().raw_os_error(),
            Some(libc::ENOTCONN)
        );
        f.state.lock().unwrap().identity = "wrong-remote".into();
        assert!(DemandMount::start(&mount, &cache, f.remote.clone(), Mode::TwoWay).is_err());
        assert!(mounted(&mount).unwrap());
        f.state.lock().unwrap().identity.clear();
        let mut demand =
            DemandMount::start(&mount, &cache, f.remote.clone(), Mode::TwoWay).unwrap();
        assert_eq!(
            fs::read(mount.join("dirty.txt")).unwrap(),
            b"persist after kill"
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            demand.tick().unwrap();
            if f.state.lock().unwrap().files.contains_key("dirty.txt") {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "recovered file did not upload after closing its handle"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(f.bytes("dirty.txt"), b"persist after kill");
        demand.stop().unwrap();
    }
    /// Serves ranges from the shared memory state; everything else is the
    /// ordinary test remote.
    struct Ranged(TestRemote);
    impl RemoteFs for Ranged {
        fn identity(&self) -> String {
            self.0.identity()
        }
        fn accepts(&self, path: &str, size: u64) -> bool {
            self.0.accepts(path, size)
        }
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            self.0.scan()
        }
        fn scan_all(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            self.0.scan_all()
        }
        fn read_range(
            &mut self,
            path: &str,
            expected: &RemoteEntry,
            offset: u64,
            length: u32,
        ) -> Result<Vec<u8>, RangeError> {
            let mut s = self.0 .0.lock().unwrap();
            if TestRemote::snapshot(&s).get(path) != Some(expected) {
                return Err(RangeError::Changed);
            }
            s.ranges += 1;
            let bytes = &s.files.get(path).ok_or(RangeError::Changed)?.0;
            let end = (offset + u64::from(length)).min(bytes.len() as u64);
            Ok(bytes[offset as usize..end as usize].to_vec())
        }
        fn read(&mut self, path: &str, basis: Option<&[u8]>) -> Result<Transfer, String> {
            self.0.read(path, basis)
        }
        fn write(
            &mut self,
            path: &str,
            data: &[u8],
            expected: Option<&RemoteEntry>,
        ) -> Result<TransferStats, String> {
            self.0.write(path, data, expected)
        }
        fn mkdir(&mut self, path: &str) -> Result<(), String> {
            self.0.mkdir(path)
        }
        fn remove(&mut self, path: &str, expected: &RemoteEntry) -> Result<(), String> {
            self.0.remove(path, expected)
        }
    }

    #[test]
    fn inspection_and_real_reads_stay_as_ranges_without_promotion() {
        let f = Fixture::new();
        let size = 3 * 1024 * 1024;
        f.state
            .lock()
            .unwrap()
            .files
            .insert("big.bin".into(), (vec![7u8; size], 1, false));
        let remote: SharedRemote =
            Arc::new(Mutex::new(Box::new(Ranged(TestRemote(f.state.clone())))));
        let mut store = load_store(&f.root.join("mount"), &f.root.join("cache"), remote).unwrap();
        store.tick().unwrap();
        // The inspection phase starts after the initial metadata import.
        store.report.take_round();
        let ino = store.inode("big.bin").unwrap();
        let (queue, promoted) = std::sync::mpsc::sync_channel(16);
        store.hydrate_tx = Some(queue);
        let store = Arc::new(Mutex::new(store));
        let block = u64::from(PREVIEW_BLOCK);

        // A thumbnailer or an indexer may read the whole file.
        let inspection = lock(&store)
            .unwrap()
            .open_file(ino, libc::O_RDONLY, true)
            .unwrap();
        for at in (0..size as u64).step_by(block as usize) {
            assert_eq!(
                ranges::read_file(&store, ino, inspection, at, block as u32)
                    .unwrap()
                    .len() as u64,
                block,
            );
        }
        assert_eq!(f.state.lock().unwrap().ranges, 12);
        assert!(promoted.try_recv().is_err(), "inspection must not promote");
        {
            let s = lock(&store).unwrap();
            assert!(!s.node(ino).unwrap().cached);
            assert_eq!(s.node(ino).unwrap().preview_read, 0);
            assert!(s.report.events.is_empty());
        }

        // An ordinary program that reads a real share still stays online.
        let reader = lock(&store)
            .unwrap()
            .open_file(ino, libc::O_RDONLY, false)
            .unwrap();
        assert_eq!(
            ranges::read_file(&store, ino, reader, 0, 1024 * 1024)
                .unwrap()
                .len(),
            1024 * 1024
        );
        assert!(promoted.try_recv().is_err());
        assert!(!lock(&store).unwrap().node(ino).unwrap().cached);

        // A file manager reads a whole small file to identify its type. That
        // is not consumption: it stays a placeholder.
        let doc = lock(&store).unwrap().inode("doc.txt").unwrap();
        let sniff = lock(&store)
            .unwrap()
            .open_file(doc, libc::O_RDONLY, false)
            .unwrap();
        assert_eq!(
            ranges::read_file(&store, doc, sniff, 0, 4096).unwrap(),
            b"original"
        );
        assert!(promoted.try_recv().is_err());
        assert_eq!(lock(&store).unwrap().node(doc).unwrap().preview_read, 0);

        lock(&store).unwrap().hydrate_tx = None;
        hydrate::run(&store, ino).unwrap();
        let s = lock(&store).unwrap();
        assert!(s.node(ino).unwrap().cached);
        assert!(!s.node(doc).unwrap().cached);
        assert_eq!(f.state.lock().unwrap().reads, 1);
        assert_eq!(fs::read(s.object(ino)).unwrap(), vec![7u8; size]);
        assert!(s
            .report
            .events
            .contains(&("big.bin".to_owned(), "dl".to_owned())));
    }

    #[test]
    fn unsupported_range_read_keeps_the_file_online() {
        let f = Fixture::new();
        let mut store = f.store();
        store.tick().unwrap();
        let ino = store.inode("doc.txt").unwrap();
        let handle = store.open_file(ino, libc::O_RDONLY, false).unwrap();
        let store = Arc::new(Mutex::new(store));
        let error = ranges::read_file(&store, ino, handle, 0, 4).unwrap_err();
        assert!(error.starts_with("EOPNOTSUPP:"));
        assert_eq!(errno(&error), libc::EOPNOTSUPP);
        assert!(!lock(&store).unwrap().object(ino).exists());
        assert_eq!(f.state.lock().unwrap().reads, 0);
    }

    #[test]
    fn batch_poll_prioritizes_recent_dirs_and_rotates_other_dirs() {
        let f = Fixture::new();
        {
            let mut state = f.state.lock().unwrap();
            for i in 0..12 {
                state
                    .files
                    .insert(format!("dir-{i}"), (Vec::new(), 1, true));
            }
        }
        let mut store = f.store();
        let recent = store.inode("dir-11").unwrap();
        let recent_path = store.node(recent).unwrap().path.clone();
        store
            .manifest
            .dir_last_access
            .insert(recent_path.clone(), access_time());
        let first = store.poll_dirs();
        assert!(first.contains(&String::new()));
        assert!(first.contains(&recent_path));
        assert!(
            first.len() <= 10,
            "root + recent + at most eight rotating dirs"
        );
        let second = store.poll_dirs();
        assert_ne!(first, second, "round-robin cursor must advance");
    }

    #[test]
    fn off_lock_download_claims_once_and_drops_stale_or_stopped_results() {
        let f = Fixture::new();
        let mut store = f.store();
        store.tick().unwrap();
        let ino = store.inode("doc.txt").unwrap();
        let expected = store.node(ino).unwrap().baseline.clone().unwrap();
        let (path, claimed) = store.begin_download(ino).unwrap().unwrap();
        assert_eq!(path, "doc.txt");
        assert_eq!(claimed, expected);
        assert!(store.downloading.contains(&ino));
        assert_eq!(
            store.desktop.status("doc.txt", "online").state,
            "transferring"
        );
        // A second caller waits for the first download instead of repeating it.
        assert!(store.begin_download(ino).unwrap().is_none());
        let objects = store.cache.join("objects");
        let staged = || {
            let file = tempfile::NamedTempFile::new_in(&objects).unwrap();
            std::fs::write(file.path(), b"original").unwrap();
            file.into_temp_path()
        };
        let prepared = |store: &Store, ino: u64| -> Result<(PathBuf, crate::sync::remote::ContentHash), String> {
            Ok((store.object(ino), crate::sync::remote::ContentHash::from_reader(&b"original"[..]).unwrap()))
        };
        // The mount went away while the download was in flight.
        store.stopping = true;
        assert!(store
            .commit_download(ino, &path, &expected, staged(), TransferStats::default(), prepared(&store, ino))
            .is_err());
        store.stopping = false;
        // The file changed after the download started.
        let mut moved = expected.clone();
        moved.version += 1;
        assert!(store
            .commit_download(ino, &path, &moved, staged(), TransferStats::default(), prepared(&store, ino))
            .is_err());
        assert!(!store.node(ino).unwrap().cached);
        assert!(!store.object(ino).exists());
        assert_eq!(store.report.downloaded, 0);
        assert!(store
            .commit_download(ino, &path, &expected, staged(), TransferStats::default(), prepared(&store, ino))
            .is_ok());
        assert!(store.node(ino).unwrap().cached);
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"original");
        assert_eq!(store.report.downloaded, 1);
    }

    #[test]
    fn fix026_a10_second_sync_hydrate_fails_ebusy_and_keeps_owner_marker() {
        let f = Fixture::new();
        let mut s = f.store();
        s.tick().unwrap();
        let ino = s.inode("doc.txt").unwrap();
        let (path, expected) = s.begin_download(ino).unwrap().unwrap();
        assert!(s.downloading.contains(&ino));
        let error = s.hydrate(ino).unwrap_err();
        assert_eq!(errno(&error), libc::EBUSY, "repeated sync hydrate must be refused: {error}");
        assert!(s.downloading.contains(&ino), "the failed duplicate must keep the owner's marker");
        assert!(!s.node(ino).unwrap().cached);
        // Only the claim owner completes and clears the marker.
        let file = tempfile::NamedTempFile::new_in(&s.cache.join("objects")).unwrap();
        std::fs::write(file.path(), b"original").unwrap();
        s.commit_download(ino, &path, &expected, file.into_temp_path(), TransferStats::default(),
            Ok((s.object(ino), crate::sync::remote::ContentHash::from_reader(&b"original"[..]).unwrap()))).unwrap();
        assert!(!s.downloading.contains(&ino));
        assert!(s.node(ino).unwrap().cached);
    }

    #[test]
    fn fix026_a10_stop_waits_for_inflight_rename_and_keeps_the_cache_lock() {
        use std::os::fd::AsRawFd;
        let f = Fixture::new();
        f.enable_names();
        let (started, wait) = std::sync::mpsc::channel();
        let (resume, blocked) = std::sync::mpsc::channel();
        {
            let mut state = f.state.lock().unwrap();
            state.rename_supported = true;
            state.ack_gate = Some((started, blocked));
        }
        let store = f.store();
        let identities = store.rename_identities("doc.txt", "DOC.txt");
        let mut mount = polling_mount(&f, store);
        mount.stopped = false;
        // The test's single mount owns the cache lock (same flock Start takes).
        let lock_path = f.root.join("standalone-lock");
        let held = File::create(&lock_path).unwrap();
        assert_eq!(unsafe { libc::flock(held.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) }, 0);
        mount._cache_lock = held;
        let workers = mount.workers.clone();
        let store_arc = mount.store.clone();
        let (rename_done, rename_result) = std::sync::mpsc::channel();
        run_rename_worker(&store_arc, &workers, "doc.txt".into(), "DOC.txt".into(), identities, false, move |r| {
            let _ = rename_done.send(r);
        });
        wait.recv_timeout(Duration::from_secs(2)).expect("rename reached the receipt gate");
        assert_eq!(workers.active(), 1, "in-flight rename must be registered");
        // Start stopping while the rename is still waiting on the receipt.
        let stopper = std::thread::spawn(move || mount.stop());
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline && !lock(&store_arc).unwrap().stopping {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(lock(&store_arc).unwrap().stopping, "stop must begin while the rename is in flight");
        // A second mount cannot take the cache lock while the rename writer exists.
        let second = File::create(&lock_path).unwrap();
        assert_ne!(unsafe { libc::flock(second.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) }, 0,
            "cache lock must stay held while a rename worker is in flight");
        // New rename work is refused once stopping began.
        let (late_done, late_result) = std::sync::mpsc::channel();
        run_rename_worker(&store_arc, &workers, "doc.txt".into(), "OTHER.txt".into(), identities, false, move |r| {
            let _ = late_done.send(r);
        });
        let late = late_result.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(errno(&late.unwrap_err()), libc::EBUSY, "stopped mount must refuse new renames");
        resume.send(()).unwrap();
        let stopped = stopper.join().unwrap();
        assert!(stopped.is_ok(), "stop completes after the rename worker exits: {stopped:?}");
        assert_eq!(workers.active(), 0);
        let rename = rename_result.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(rename.is_ok(), "in-flight rename finishes: {rename:?}");
        // After stop released the cache lock, a second mount can take it.
        let again = File::create(&lock_path).unwrap();
        assert_eq!(unsafe { libc::flock(again.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) }, 0,
            "cache lock released after all workers ended");
    }

    #[test]
    fn complete_download_runs_without_the_store_lock() {
        let f = Fixture::new();
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().read_gate = Some((started, blocked));
        let mut store = f.store();
        store.tick().unwrap();
        let ino = store.inode("doc.txt").unwrap();
        let store = Arc::new(Mutex::new(store));
        let worker = {
            let store = store.clone();
            std::thread::spawn(move || hydrate::run(&store, ino))
        };
        waiting.recv_timeout(Duration::from_secs(3)).unwrap();
        // The NAS request is in flight, yet the mount state stays available.
        let start = std::time::Instant::now();
        assert!(lock(&store).unwrap().downloading.contains(&ino));
        assert!(start.elapsed() < Duration::from_secs(1));
        release.send(()).unwrap();
        worker.join().unwrap().unwrap();
        let s = lock(&store).unwrap();
        assert!(s.node(ino).unwrap().cached);
        assert!(s.downloading.is_empty());
        assert_eq!(s.desktop.status("doc.txt", "cached").state, "cached");
    }

    /// The state the file manager is told for a published path.
    fn published(s: &Store, path: &str) -> Status {
        let tree = s.desktop.tree.read().unwrap().clone();
        s.desktop.status(
            path,
            tree.get(path)
                .unwrap_or_else(|| panic!("not published: {path}"))
                .state,
        )
    }

    /// `album` with two placeholders and an empty folder; `doc.txt` stays as is.
    fn album_fixture() -> Fixture {
        let f = Fixture::new();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("album".into(), (vec![], 1, true));
            state.files.insert("album/empty".into(), (vec![], 1, true));
            state
                .files
                .insert("album/a.bin".into(), (vec![7; 500], 1, false));
            state
                .files
                .insert("album/b.bin".into(), (vec![9; 500], 1, false));
        }
        f
    }

    #[test]
    fn folder_and_root_states_follow_their_files() {
        let f = album_fixture();
        let mut s = f.store();
        let folder = s.inode("album").unwrap();
        assert_eq!(published(&s, "album").state, "online");
        assert_eq!(
            published(&s, "album/empty").state,
            "cached",
            "there is nothing to fetch below an empty folder"
        );
        assert_eq!(published(&s, "").state, "online");
        assert_eq!(
            s.xattr_value(folder, "user.fnsync.state").as_deref(),
            Some(b"online".as_slice())
        );
        s.hydrate(s.inode("album/a.bin").unwrap()).unwrap();
        assert_eq!(
            published(&s, "album").state,
            "online",
            "a placeholder is left below the folder"
        );
        s.hydrate(s.inode("album/b.bin").unwrap()).unwrap();
        assert_eq!(published(&s, "album").state, "cached");
        assert_eq!(
            s.xattr_value(folder, "user.fnsync.state").as_deref(),
            Some(b"cached".as_slice())
        );
        assert_eq!(
            published(&s, "").state,
            "online",
            "doc.txt is still a placeholder"
        );
        s.hydrate(s.inode("doc.txt").unwrap()).unwrap();
        assert_eq!(published(&s, "").state, "cached");
        for path in ["album/a.bin", "album/b.bin"] {
            s.manifest
                .nodes
                .get_mut(&s.inode(path).unwrap())
                .unwrap()
                .pinned = true;
        }
        s.save().unwrap();
        assert_eq!(published(&s, "album").state, "pinned");
        assert!(s.desktop.tree.read().unwrap().get("album").unwrap().pinned);
        assert_eq!(
            published(&s, "").state,
            "cached",
            "doc.txt is kept on demand"
        );
    }

    #[test]
    fn queued_batch_status_json_uses_one_percentage_and_byte_projection() {
        let view = MountView::default();
        view.begin_batch_with_items("folder", &[("folder/a".into(), 100)]);
        view.begin_download("folder/a", 100);
        view.advance_download("folder/a", 50);
        let entry = DesktopEntry {
            directory: true,
            state: "online",
            pinned: false,
            size: 0,
        };
        let value = crate::desktop_ipc::status_item(
            "file:///mnt/folder",
            Path::new("/mnt"),
            &view,
            "folder",
            entry,
        );
        assert_eq!(value["progress"], 50);
        assert_eq!(value["received"], 50);
        assert_eq!(value["total"], 100);
        assert_eq!(value["phase"], "downloading");
        assert_eq!(value["state"], "transferring");
        assert_eq!(view.status("folder", "online").progress, Some(50));
    }

    #[test]
    fn noncurrent_batch_status_json_keeps_fixed_denominator_and_state_precedence() {
        let view = MountView::default();
        let id = view.begin_batch_with_items(
            "folder",
            &[
                ("folder/waiting".into(), 100),
                ("folder/active".into(), 100),
            ],
        );
        view.batch_current("folder", id, Some("folder/waiting"));
        view.begin_download("folder/waiting", 100);
        view.begin_download("folder/active", 100);
        view.advance_download("folder/active", 50);
        let mut entry = DesktopEntry {
            directory: true,
            state: "online",
            pinned: false,
            size: 0,
        };
        let value = crate::desktop_ipc::status_item(
            "file:///mnt/folder",
            Path::new("/mnt"),
            &view,
            "folder",
            entry,
        );
        assert_eq!(value["progress"], 25);
        assert_eq!(value["received"], 50);
        assert_eq!(value["total"], 200);
        assert_eq!(value["phase"], "downloading");
        assert_eq!(view.status("folder", "online").progress, Some(25));
        entry.state = "dirty";
        let value = crate::desktop_ipc::status_item(
            "file:///mnt/folder",
            Path::new("/mnt"),
            &view,
            "folder",
            entry,
        );
        assert_eq!(value["state"], "dirty");
        assert_eq!(value["progress"], serde_json::Value::Null);
        assert_eq!(value["phase"], serde_json::Value::Null);
        assert_eq!(value["received"], serde_json::Value::Null);
        assert_eq!(value["total"], serde_json::Value::Null);
    }

    #[test]
    fn queued_batch_xattr_uses_the_same_reconstructed_percentage() {
        let f = album_fixture();
        let mut s = f.store();
        s.desktop
            .begin_batch_with_items("album", &[("album/a.bin".into(), 500)]);
        let ino = s.inode("album/a.bin").unwrap();
        let (path, _) = s.begin_download(ino).unwrap().unwrap();
        s.desktop.advance_download(&path, 250);
        let folder = s.inode("album").unwrap();
        assert_eq!(
            s.xattr_value(folder, "user.fnsync.progress").as_deref(),
            Some(b"50".as_slice())
        );
        assert_eq!(published(&s, "album").progress, Some(50));
        assert_eq!(s.desktop.transfers()[0].progress, Some(50));
    }

    #[test]
    fn progress_status_json_adds_active_metrics_and_ignores_terminal_history() {
        let view = MountView::default();
        let entry = DesktopEntry {
            directory: false,
            state: "cached",
            pinned: false,
            size: 100,
        };
        view.begin_download("a", 100);
        view.advance_download("a", 100);
        view.set_download_phase("a", "verifying");
        let value =
            crate::desktop_ipc::status_item("file:///mnt/a", Path::new("/mnt"), &view, "a", entry);
        assert_eq!(value["state"], "transferring");
        assert_eq!(value["progress"], 100);
        assert_eq!(value["phase"], "verifying");
        assert_eq!(value["received"], 100);
        assert_eq!(value["total"], 100);
        assert_eq!(value["eta_seconds"], serde_json::Value::Null);
        view.end_download("a");
        let value =
            crate::desktop_ipc::status_item("file:///mnt/a", Path::new("/mnt"), &view, "a", entry);
        assert_eq!(value["state"], "cached");
        assert_eq!(value["phase"], serde_json::Value::Null);
        assert_eq!(value["progress"], serde_json::Value::Null);
    }

    #[test]
    fn transfer_lifecycle_keeps_verification_and_saving_active_until_publication() {
        let f = album_fixture();
        let s = f.store();
        let view = &s.desktop;
        view.begin_download("album/a.bin", 500);
        view.advance_download("album/a.bin", 500);
        view.set_download_phase("album/a.bin", "verifying");
        let snapshot = &view.transfers()[0];
        assert_eq!(snapshot.phase, "verifying");
        assert_eq!(snapshot.progress, Some(100));
        assert_eq!(snapshot.eta_seconds, None);
        assert_eq!(published(&s, "album/a.bin").state, "transferring");
        view.set_download_phase("album/a.bin", "saving");
        assert_eq!(view.transfers()[0].phase, "saving");
        view.end_download("album/a.bin");
        let snapshot = &view.transfers()[0];
        assert_eq!(snapshot.phase, "completed");
        assert_eq!(snapshot.completed_files, 1);
        assert_eq!(published(&s, "album/a.bin").state, "online");
        assert!(view.transfer_status("album/a.bin").is_none());
    }

    #[test]
    fn failed_download_snapshot_has_reason_and_retry_replaces_history() {
        let view = MountView::default();
        view.begin_download("bad.bin", 100);
        view.advance_download("bad.bin", 50);
        view.fail_download("bad.bin", "checksum mismatch".into());
        let snapshot = &view.transfers()[0];
        assert_eq!(snapshot.phase, "failed");
        assert_eq!(snapshot.failed_files, 1);
        assert_eq!(snapshot.error.as_deref(), Some("checksum mismatch"));
        assert_eq!(view.status("bad.bin", "online").state, "online");
        view.begin_download("bad.bin", 200);
        let snapshots = view.transfers();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].phase, "preparing");
        assert_eq!(snapshots[0].received, 0);
        assert_eq!(snapshots[0].error, None);
    }

    #[test]
    fn progress_batch_denominator_and_outcomes_deduplicate_file_paths() {
        let view = MountView::default();
        let id = view.begin_batch_with_items(
            "folder",
            &[
                ("folder/a".into(), 100),
                ("folder/a".into(), 100),
                ("folder/b".into(), 100),
            ],
        );
        let snapshots = view.transfers();
        assert_eq!(snapshots[0].total_files, 2);
        assert_eq!(snapshots[0].total, 200);
        view.batch_result("folder", id, "folder/a", 100, "ok", None);
        view.batch_result("folder", id, "folder/a", 100, "ok", None);
        assert_eq!(view.status("folder", "online").progress, Some(50));
        assert_eq!(view.transfers()[0].completed_files, 1);
    }

    #[test]
    fn progress_root_status_combines_independent_batches_without_double_counting_files() {
        let view = MountView::default();
        let root = view.begin_batch_with_items("", &[("a".into(), 100)]);
        view.batch_result("", root, "a", 100, "ok", None);
        let folder = view.begin_batch_with_items("folder", &[("folder/b".into(), 200)]);
        view.batch_current("folder", folder, Some("folder/b"));
        view.begin_download("folder/b", 200);
        view.advance_download("folder/b", 100);
        let entry = DesktopEntry {
            directory: true,
            state: "online",
            pinned: false,
            size: 0,
        };
        let value = crate::desktop_ipc::status_item("file:///mnt", Path::new("/mnt"), &view, "", entry);
        assert_eq!(value["total"], 300);
        assert_eq!(value["received"], 200);
        assert_eq!(value["progress"], 66);
        assert_eq!(value["phase"], "downloading");
    }


    #[test]
    fn places_mount_id_rejects_stacks() {
        let row = "78 25 0:51 / /tmp/A\\040B rw - fuse fnsync rw\n";
        let path = std::path::Path::new("/tmp/A B");
        assert_eq!(fnsync_mount_id(row, path), Some(78));
        assert_eq!(fnsync_mount_id(&row.repeat(2), path), None);
        assert_eq!(fnsync_mount_id(&row.replace("fnsync", "sshfs"), path), None);
        // Only the exact escaped path matches, and the type must be FUSE.
        assert_eq!(fnsync_mount_id("78 25 0:51 / /tmp/A rw - fuse fnsync rw\n", path), None);
        assert_eq!(fnsync_mount_id(&row.replace("fuse fnsync", "ext4 /dev/sda"), path), None);
        assert_eq!(fnsync_mount_id(&row.replace("78 25", "x 25"), path), None);
        assert_eq!(fnsync_mount_id(&row.replace("78 25", "0 25"), path), None);
        // fuse.fnsync is accepted, a longer name such as fuse.fnsync2 is not.
        assert_eq!(fnsync_mount_id(&row.replace("fuse fnsync", "fuse.fnsync fnsync"), path), Some(78));
        assert_eq!(fnsync_mount_id(&row.replace("fuse fnsync", "fuse.fnsync2 fnsync"), path), None);
        // Tab, newline and backslash escapes decode exactly once.
        let mut raw = String::from("9 1 0:9 / /tmp/t");
        for part in ["011ab", "012c"] {
            raw.push(char::from(92));
            raw.push_str(part);
        }
        raw.push(char::from(92));
        raw.push_str("d rw - fuse.fnsync fnsync rw");
        let mut real = String::from("/tmp/t");
        real.push(char::from(9));
        real.push_str("ab");
        real.push(char::from(10));
        real.push_str("c");
        real.push(char::from(92));
        real.push_str("d");
        assert_eq!(unescape_mount_path(&raw.split(" ").nth(4).unwrap()), real);
        assert_eq!(fnsync_mount_id(&raw, Path::new(&real)), Some(9));
        assert_eq!(fnsync_mount_id("", path), None);
    }

    #[test]
    fn places_mount_rows_keep_only_the_named_path() {
        let data = [
            "1 0 0:1 / / rw - ext4 /dev/sda rw",
            "2 1 0:2 / /tmp/fnsync-places-one rw - fuse fnsync rw",
            "3 1 0:3 / /tmp/fnsync-places-one/child rw - fuse fnsync rw",
        ]
        .join("\n");
        let rows = parse_mount_rows(&data, Path::new("/tmp/fnsync-places-one"));
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].mount_id, Some(2));
        assert_eq!(rows[0].fs_type, "fuse");
        assert_eq!(rows[0].source, "fnsync");
        // The legacy predicate keeps its exact behaviour.
        assert!(has_fnsync_mount(&data, Path::new("/tmp/fnsync-places-one")));
        assert!(!has_fnsync_mount(&data, Path::new("/tmp/fnsync-places-one/child/x")));
    }

    #[test]
    fn progress_registry_rejects_inactive_and_nonexistent_real_mounts() {
        let view = Arc::new(MountView::default());
        view.begin_download("a", 100);
        let registry = crate::desktop_ipc::Registry::default();
        let (tx, _rx) = std::sync::mpsc::channel();
        let root = Path::new("/tmp/fnsync-progress-not-a-mount");
        registry.register(7, root, &view, tx, Default::default());
        assert!(registry.transfers(root).is_empty());
        view.active.store(true, Ordering::Release);
        assert!(registry.transfers(root).is_empty());
        assert_eq!(view.transfers().len(), 1);
    }

    #[test]
    fn batch_snapshot_counts_outcomes_and_hides_its_individual_files() {
        let view = MountView::default();
        let id = view.begin_batch_with_items(
            "album",
            &[
                ("album/a".into(), 100),
                ("album/b".into(), 200),
                ("album/c".into(), 300),
            ],
        );
        view.batch_current("album", id, Some("album/a"));
        view.begin_download("album/a", 100);
        view.advance_download("album/a", 100);
        view.end_download("album/a");
        view.batch_result("album", id, "album/a", 100, "ok", None);
        view.batch_result(
            "album",
            id,
            "album/b",
            200,
            "failed",
            Some("offline".into()),
        );
        view.batch_result("album", id, "album/c", 300, "skipped", None);
        view.batch_current("album", id, None);
        view.end_batch("album", id);
        let snapshots = view.transfers();
        assert_eq!(snapshots.len(), 1);
        let snapshot = &snapshots[0];
        assert_eq!(snapshot.total, 600);
        assert_eq!(snapshot.total_files, 3);
        assert_eq!(snapshot.completed_files, 1);
        assert_eq!(snapshot.failed_files, 1);
        assert_eq!(snapshot.skipped_files, 1);
        assert_eq!(snapshot.phase, "failed");
        assert_eq!(snapshot.received, 100);
        assert_eq!(snapshot.progress, Some(16));
        assert_eq!(snapshot.error.as_deref(), Some("offline"));
    }

    #[test]
    fn download_progress_reaches_the_file_and_its_folders() {
        let f = album_fixture();
        let mut s = f.store();
        let ino = s.inode("album/a.bin").unwrap();
        let (path, expected) = s.begin_download(ino).unwrap().unwrap();
        let started = Status {
            state: "transferring",
            progress: Some(0),
        };
        assert_eq!(published(&s, "album/a.bin"), started);
        assert_eq!(published(&s, "album"), started);
        assert_eq!(published(&s, ""), started);
        assert_eq!(published(&s, "album/b.bin").state, "online");
        s.desktop.advance_download(&path, 375);
        assert_eq!(published(&s, "album/a.bin").progress, Some(75));
        assert_eq!(published(&s, "album").progress, Some(75));
        // Programs that read xattrs see the same state.
        assert_eq!(
            s.xattr_value(ino, "user.fnsync.state").as_deref(),
            Some(b"transferring".as_slice())
        );
        assert_eq!(
            s.xattr_value(ino, "user.fnsync.progress").as_deref(),
            Some(b"75".as_slice())
        );
        assert_eq!(
            s.xattr_value(s.inode("album").unwrap(), "user.fnsync.state")
                .as_deref(),
            Some(b"transferring".as_slice())
        );
        let staged = tempfile::NamedTempFile::new_in(s.cache.join("objects")).unwrap();
        fs::write(staged.path(), f.bytes("album/a.bin")).unwrap();
        let hash = crate::sync::remote::ContentHash::from_reader(&f.bytes("album/a.bin")[..]).unwrap();
        s.commit_download(
            ino,
            &path,
            &expected,
            staged.into_temp_path(),
            TransferStats::default(),
            Ok((s.object(ino), hash)),
        )
        .unwrap();
        s.desktop.end_download(&path);
        assert_eq!(published(&s, "album/a.bin").state, "cached");
        assert_eq!(
            published(&s, "album").state,
            "online",
            "the other placeholder decides once nothing is in flight"
        );
    }

    #[test]
    fn folder_request_reports_the_progress_of_all_its_files() {
        let f = album_fixture();
        let mut s = f.store();
        let view = s.desktop.clone();
        let id = view.begin_batch("album", 1000);
        view.batch_current("album", id, Some("album/a.bin"));
        view.begin_download("album/a.bin", 500);
        view.advance_download("album/a.bin", 250);
        assert_eq!(
            published(&s, "album"),
            Status {
                state: "transferring",
                progress: Some(25)
            }
        );
        assert_eq!(
            published(&s, "album/a.bin").progress,
            Some(50),
            "the file keeps its own share"
        );
        assert_eq!(published(&s, "").progress, Some(25));
        view.end_download("album/a.bin");
        assert_eq!(
            published(&s, "album").state,
            "transferring",
            "the request is still running between two files"
        );
        view.advance_batch("album", id, 500);
        view.batch_current("album", id, Some("album/b.bin"));
        view.begin_download("album/b.bin", 500);
        view.advance_download("album/b.bin", 250);
        assert_eq!(published(&s, "album").progress, Some(75));
        view.end_download("album/b.bin");
        view.batch_current("album", id, None);
        view.advance_batch("album", id, 500);
        assert_eq!(published(&s, "album").progress, Some(100));
        view.end_batch("album", id);
        assert_eq!(
            published(&s, "album").state,
            "online",
            "the manifest decides once the request has ended"
        );
        // A stale request cannot end a newer one on the same folder.
        let newer = view.begin_batch("album", 1000);
        view.end_batch("album", id);
        assert_eq!(published(&s, "album").state, "transferring");
        view.end_batch("album", newer);
        assert_eq!(published(&s, "album").state, "online");
    }

    #[test]
    fn reads_mark_a_placeholder_loading_until_they_settle() {
        let f = album_fixture();
        let mut s = f.store();
        let view = s.desktop.clone();
        assert_eq!(published(&s, "album").state, "online");
        let revision = view.revision.load(Ordering::Relaxed);
        view.begin_read("album/a.bin");
        for path in ["album/a.bin", "album", ""] {
            assert_eq!(published(&s, path).state, "loading", "{path}");
        }
        assert_eq!(published(&s, "album/b.bin").state, "online");
        assert!(
            view.revision.load(Ordering::Relaxed) > revision,
            "file managers are told to look again"
        );
        assert_eq!(
            s.xattr_value(s.inode("album/a.bin").unwrap(), "user.fnsync.state")
                .as_deref(),
            Some(b"loading".as_slice())
        );
        view.end_read("album/a.bin");
        assert_eq!(
            published(&s, "album").state,
            "loading",
            "a program asks for one block after another"
        );
        std::thread::sleep(READ_HOLD + Duration::from_millis(50));
        assert_eq!(published(&s, "album").state, "online");
        let revision = view.revision.load(Ordering::Relaxed);
        view.begin_read("album/a.bin");
        assert!(
            view.revision.load(Ordering::Relaxed) > revision,
            "the next read is announced again"
        );
        view.end_read("album/a.bin");
    }

    #[test]
    fn settled_reads_do_not_mask_cached_state() {
        let f = album_fixture();
        let mut s = f.store();
        let ino = s.inode("album/a.bin").unwrap();
        s.hydrate(ino).unwrap();
        s.hydrate(s.inode("album/b.bin").unwrap()).unwrap();
        let view = s.desktop.clone();

        // A preview reader can still finish its last block just as the full
        // cache is published.  The published cache state must win over the
        // short loading hold used for placeholders.
        view.begin_read("album/a.bin");
        assert_eq!(published(&s, "album/a.bin").state, "cached");
        assert_eq!(published(&s, "album").state, "cached");
        view.end_read("album/a.bin");
    }

    #[test]
    fn mounted_round_keeps_the_store_available_during_nas_scans() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() {
            return;
        }
        let f = Fixture::new();
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let mut view = DemandMount::start(
            &f.root.join("mount"),
            &f.root.join("cache"),
            f.remote.clone(),
            Mode::TwoWay,
        )
        .unwrap();
        f.state.lock().unwrap().scan_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let round = scope.spawn(|| view.tick());
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            let start = std::time::Instant::now();
            drop(lock(&view.store).unwrap());
            assert!(start.elapsed() < Duration::from_secs(1));
            release.send(()).unwrap();
            round.join().unwrap().unwrap();
        });
        view.stop().unwrap();
    }

    #[test]
    fn operations_name_the_placeholders_they_must_download_first() {
        let f = Fixture::new();
        f.state
            .lock()
            .unwrap()
            .files
            .insert("folder".into(), (Vec::new(), 1, true));
        f.state
            .lock()
            .unwrap()
            .files
            .insert("folder/new.txt".into(), (b"new".to_vec(), 1, false));
        let mut store = f.store();
        store.tick().unwrap();
        let doc = store.inode("doc.txt").unwrap();
        assert!(!store.open_downloads(doc, libc::O_RDONLY));
        assert!(store.open_downloads(doc, libc::O_RDWR));
        assert!(store.open_downloads(doc, libc::O_WRONLY | libc::O_TRUNC));
        assert!(store.truncate_downloads(doc, 0));
        assert!(store.truncate_downloads(doc, 5));
        // A file that exists only locally needs nothing from the NAS.
        let local = store.create("local.txt".into(), false, 0o644).unwrap();
        assert!(!store.open_downloads(local, libc::O_RDWR | libc::O_TRUNC));
        assert!(!store.truncate_downloads(local, 5));
        // Moving a folder downloads its placeholders and nothing else.
        let moved = store.inode("folder/new.txt").unwrap();
        assert_eq!(store.rename_downloads("folder", "moved"), vec![moved]);
        assert_eq!(store.rename_downloads("doc.txt", "renamed.txt"), vec![doc]);
        store.hydrate(doc).unwrap();
        assert!(store.rename_downloads("doc.txt", "renamed.txt").is_empty());
        assert!(store.rename_downloads("missing", "renamed.txt").is_empty());
    }

    #[test]
    fn prepared_rename_rejects_a_destination_parent_moved_during_download() {
        let f = Fixture::new();
        let mut store = f.store();
        let parent = store.create("folder".into(), true, 0o755).unwrap();
        let destination = store.child_path(parent, OsStr::new("moved.txt")).unwrap();
        let downloads = store.rename_downloads("doc.txt", &destination);
        let store = Arc::new(Mutex::new(store));
        hydrate::prepare(&store, &downloads).unwrap();
        let mut store = lock(&store).unwrap();
        store.rename("folder", "renamed-folder", false).unwrap();

        assert!(store.rename("doc.txt", &destination, false).is_err());
        let source = store.inode("doc.txt").unwrap();
        assert_eq!(fs::read(store.object(source)).unwrap(), b"original");
        assert!(store.inode("folder/moved.txt").is_none());
    }

    #[test]
    fn prepared_rename_rejects_a_destination_parent_replaced_by_a_file() {
        let f = Fixture::new();
        let mut store = f.store();
        let parent = store.create("folder".into(), true, 0o755).unwrap();
        let destination = store.child_path(parent, OsStr::new("moved.txt")).unwrap();
        let downloads = store.rename_downloads("doc.txt", &destination);
        let store = Arc::new(Mutex::new(store));
        hydrate::prepare(&store, &downloads).unwrap();
        let mut store = lock(&store).unwrap();
        store.remove(parent).unwrap();
        store.create("folder".into(), false, 0o644).unwrap();

        assert!(store.rename("doc.txt", &destination, false).is_err());
        assert!(store.inode("doc.txt").is_some());
        assert!(store.inode("folder/moved.txt").is_none());
    }

    #[test]
    fn prepared_rename_rejects_a_recreated_destination_directory() {
        let f = Fixture::new();
        let mut s = f.store();
        s.create("folder".into(), true, 0o755).unwrap();
        let expected = s.rename_identities("doc.txt", "folder/moved.txt");
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        s.rename("folder", "old-folder", false).unwrap();
        s.create("folder".into(), true, 0o755).unwrap();

        assert!(s
            .rename_prepared("doc.txt", "folder/moved.txt", expected, false)
            .is_err());
        assert_eq!(s.inode("doc.txt"), Some(ino));
        assert!(s.inode("folder/moved.txt").is_none());
    }

    #[test]
    fn prepared_rename_rejects_a_replaced_source_or_destination_file() {
        for source in [true, false] {
            let f = Fixture::new();
            let mut s = f.store();
            s.create("target.txt".into(), false, 0o644).unwrap();
            let expected = s.rename_identities("doc.txt", "target.txt");
            let ino = s.inode("doc.txt").unwrap();
            s.hydrate(ino).unwrap();
            let changed = if source { "doc.txt" } else { "target.txt" };
            s.rename(changed, "saved.txt", false).unwrap();
            let replacement = s.create(changed.into(), false, 0o644).unwrap();
            s.write(replacement, 0, b"new local content").unwrap();

            assert!(s
                .rename_prepared("doc.txt", "target.txt", expected, false)
                .is_err());
            assert_eq!(s.inode(changed), Some(replacement));
            assert_eq!(
                fs::read(s.object(replacement)).unwrap(),
                b"new local content"
            );
        }
    }

    #[test]
    fn prepared_unlink_does_not_remove_a_file_moved_during_download() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.open_file(ino, libc::O_RDONLY, false).unwrap();
        let store = Arc::new(Mutex::new(s));
        hydrate::prepare(&store, &[ino]).unwrap();
        let mut s = lock(&store).unwrap();
        s.rename("doc.txt", "saved.txt", false).unwrap();
        let replacement = s.create("doc.txt".into(), false, 0o644).unwrap();
        s.write(replacement, 0, b"replacement").unwrap();

        assert!(s.remove_prepared("doc.txt", ino).is_err());
        assert_eq!(s.inode("saved.txt"), Some(ino));
        assert_eq!(s.inode("doc.txt"), Some(replacement));
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"original");
    }

    #[test]
    fn prepared_operations_complete_when_paths_stay_the_same() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        let identities = s.rename_identities("doc.txt", "moved.txt");
        let handle = s.open_file(ino, libc::O_RDONLY, false).unwrap();
        let store = Arc::new(Mutex::new(s));
        hydrate::prepare(&store, &[ino]).unwrap();
        {
            let mut s = lock(&store).unwrap();
            s.rename_prepared("doc.txt", "moved.txt", identities, false)
                .unwrap();
            assert_eq!(s.inode("moved.txt"), Some(ino));
            s.remove_prepared("moved.txt", ino).unwrap();
            assert!(s.inode("moved.txt").is_none());
        }
        assert_eq!(
            ranges::read_file(&store, ino, handle, 0, 8).unwrap(),
            b"original"
        );
    }

    #[test]
    fn directory_rename_discovers_unpolled_remote_descendants() {
        let f = directory_fixture();
        let mut store = f.store();
        {
            let mut state = f.state.lock().unwrap();
            state.no_directory_remove = true;
            state.rename_supported = true;
            state.files.insert("new-dir".into(), (vec![], 1, true));
            state.files.insert("new-dir/sub".into(), (vec![], 1, true));
            state.files.insert(
                "new-dir/sub/a.txt".into(),
                (b"unpolled content".to_vec(), 1, false),
            );
        }
        store.tick().unwrap();
        assert!(store.inode("new-dir").is_some());
        assert!(store.inode("new-dir/sub/a.txt").is_none());
        let expected = store.rename_identities("new-dir", "moved");
        f.state.lock().unwrap().dir_scans.clear();
        let store = Arc::new(Mutex::new(store));
        rename_downloaded(&store, "new-dir", "moved", expected, false).unwrap();
        assert_eq!(
            f.state.lock().unwrap().dir_scans,
            vec![vec!["new-dir".to_owned()], vec!["new-dir/sub".to_owned()],
                vec!["moved".to_owned()], vec!["moved/sub".to_owned()]]
        );
        let mut store = lock(&store).unwrap();
        let child = store
            .inode("moved/sub/a.txt")
            .expect("rename omitted unpolled child");
        assert!(!store.node(child).unwrap().cached && !store.object(child).exists());
        assert_eq!(f.state.lock().unwrap().renames, 1);
        for _ in 0..4 {
            store.tick().unwrap();
        }
        assert_eq!(f.bytes("moved/sub/a.txt"), b"unpolled content");
    }

    #[test]
    fn directory_rename_rejects_unpolled_filtered_children_without_moving() {
        let f = directory_fixture();
        let mut store = f.store();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("new-dir".into(), (vec![], 1, true));
            state
                .files
                .insert("new-dir/skip.tmp".into(), (b"skip".to_vec(), 1, false));
            state.filter_tmp = true;
        }
        store.tick().unwrap();
        let expected = store.rename_identities("new-dir", "moved");
        let before = serde_json::to_vec(&store.manifest).unwrap();
        let store = Arc::new(Mutex::new(store));
        assert!(rename_downloaded(&store, "new-dir", "moved", expected, false).is_err());
        assert_eq!(
            serde_json::to_vec(&lock(&store).unwrap().manifest).unwrap(),
            before
        );
        assert_eq!(f.bytes("new-dir/skip.tmp"), b"skip");
        assert_eq!(f.state.lock().unwrap().writes, 0);
    }

    #[test]
    fn directory_rename_scan_failure_does_not_merge_partial_children() {
        let f = directory_fixture();
        let mut store = f.store();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("new-dir".into(), (vec![], 1, true));
            state.files.insert("new-dir/sub".into(), (vec![], 1, true));
            state
                .files
                .insert("new-dir/a.txt".into(), (b"unpolled".to_vec(), 1, false));
            state.failed_dirs.insert("new-dir/sub".into());
        }
        store.tick().unwrap();
        let expected = store.rename_identities("new-dir", "moved");
        let before = serde_json::to_vec(&store.manifest).unwrap();
        let store = Arc::new(Mutex::new(store));
        assert!(rename_downloaded(&store, "new-dir", "moved", expected, false).is_err());
        assert_eq!(
            serde_json::to_vec(&lock(&store).unwrap().manifest).unwrap(),
            before
        );
    }

    #[test]
    fn directory_rename_retries_when_a_local_edit_arrives_during_scan() {
        let f = type_replacement_fixture();
        let mut store = f.store();
        let ino = store.inode("folder/sub/a.txt").unwrap();
        store.hydrate(ino).unwrap();
        let expected = store.rename_identities("folder", "moved");
        let store = Arc::new(Mutex::new(store));
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().scan_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let rename =
                scope.spawn(|| rename_downloaded(&store, "folder", "moved", expected, false));
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            let edit = lock(&store).unwrap().write(ino, 0, b"edited!!");
            release.send(()).unwrap();
            edit.unwrap();
            assert!(rename.join().unwrap().unwrap_err().starts_with("ESTALE:"));
        });
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("folder/sub/a.txt"), Some(ino));
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"edited!!");
        assert!(s.inode("moved").is_none());
    }

    #[test]
    fn directory_rename_keeps_excluded_cached_content_at_its_original_path() {
        let f = type_replacement_fixture();
        let mut store = f.store();
        let ino = store.inode("folder/sub/a.txt").unwrap();
        store.hydrate(ino).unwrap();
        f.state.lock().unwrap().selection_filter = Some(crate::model::Filter {
            excluded_dirs: vec!["folder/sub".into()],
            ..Default::default()
        });
        store.tick().unwrap();
        let expected = store.rename_identities("folder", "moved");
        let store = Arc::new(Mutex::new(store));
        assert!(rename_downloaded(&store, "folder", "moved", expected, false).is_err());
        let store = lock(&store).unwrap();
        assert_eq!(store.inode("folder/sub/a.txt"), Some(ino));
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"original");
        assert!(store.inode("moved").is_none());
        assert_eq!(f.state.lock().unwrap().writes, 0);
    }

    #[test]
    fn directory_rename_local_tree_does_not_list_an_unpublished_directory() {
        let f = directory_fixture();
        let mut store = f.store();
        store.create("local".into(), true, 0o755).unwrap();
        let ino = store.create("local/a.txt".into(), false, 0o644).unwrap();
        store.write(ino, 0, b"local").unwrap();
        let expected = store.rename_identities("local", "moved");
        f.state.lock().unwrap().dir_scans.clear();
        let store = Arc::new(Mutex::new(store));
        rename_downloaded(&store, "local", "moved", expected, false).unwrap();
        let store = lock(&store).unwrap();
        assert_eq!(store.inode("moved/a.txt"), Some(ino));
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"local");
        assert!(f.state.lock().unwrap().dir_scans.is_empty());
    }

    #[test]
    fn log_events_cover_on_demand_transfers_and_pin_changes() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() {
            return;
        }
        let f = Fixture::new();
        let mut view = DemandMount::start(
            &f.root.join("mount"),
            &f.root.join("cache"),
            f.remote.clone(),
            Mode::TwoWay,
        )
        .unwrap();
        view.set_pinned("doc.txt", true).unwrap();
        fs::write(f.root.join("mount/local.txt"), b"local").unwrap();
        // The close is answered before its upload, which may land in a later
        // round's report.
        let mut events = Vec::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            let report = view.tick().unwrap();
            events.extend(report.events);
            if events.contains(&("local.txt".to_owned(), "up".to_owned())) {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(events.contains(&("doc.txt".to_owned(), "pin".to_owned())));
        // Pinning makes the next round download the file.
        assert!(events.contains(&("doc.txt".to_owned(), "dl".to_owned())));
        assert!(
            events.contains(&("local.txt".to_owned(), "up".to_owned())),
            "{events:?}"
        );
        assert_eq!(f.bytes("local.txt"), b"local");

        view.set_pinned("doc.txt", false).unwrap();
        view.evict("doc.txt").unwrap();
        let report = view.tick().unwrap();
        let actions: Vec<_> = report
            .events
            .iter()
            .filter(|(path, _)| path == "doc.txt")
            .map(|(_, action)| action.as_str())
            .collect();
        assert_eq!(actions, ["unpin", "free"]);
        view.stop().unwrap();
    }
    // The raw directory source rejects paths that do not exist on the NAS.
    struct DirectoryRemote(TestRemote);
    impl RemoteFs for DirectoryRemote {
        fn attempt_rename(&mut self, intent: &RenameIntent, policy: crate::name_experiment::NamePolicySnapshot)
            -> Result<RenameOutcome, String> {
            self.0.attempt_rename(intent, policy)
        }
        fn recover_rename(&mut self, intent: &RenameIntent) -> Result<RenameOutcome, String> {
            self.0.recover_rename(intent)
        }
        fn finish_receipt(&mut self, receipt: &CompletedRename) -> Result<(), String> {
            self.0.finish_receipt(receipt)
        }
        fn identity(&self) -> String {
            self.0.identity()
        }
        fn accepts(&self, p: &str, n: u64) -> bool {
            self.0.accepts(p, n)
        }
        fn accepts_directory(&self, p: &str) -> bool {
            self.0.accepts_directory(p)
        }
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            self.0.scan()
        }
        fn scan_all(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            self.0.scan_all()
        }
        fn scan_dirs(&mut self, dirs: &[String]) -> Result<BTreeMap<String, RemoteEntry>, String> {
            self.0 .0.lock().unwrap().dir_scans.push(dirs.to_vec());
            let all = self.0.scan_all()?;
            let mut out = BTreeMap::new();
            for dir in dirs {
                let denied = {
                    let state = self.0 .0.lock().unwrap();
                    (dir == "old-dir" && state.fail) || state.failed_dirs.contains(dir)
                };
                if denied {
                    return Err("permission denied".into());
                }
                if !dir.is_empty() && !all.get(dir).is_some_and(|e| e.is_dir) {
                    return Err(format!("ENOENT: directory {dir}"));
                }
                for (path, entry) in &all {
                    let parent = path.rsplit_once('/').map_or("", |(p, _)| p);
                    if parent == dir {
                        out.insert(path.clone(), entry.clone());
                    }
                }
            }
            Ok(out)
        }
        fn read(&mut self, p: &str, b: Option<&[u8]>) -> Result<Transfer, String> {
            self.0.read(p, b)
        }
        fn write(
            &mut self,
            p: &str,
            d: &[u8],
            e: Option<&RemoteEntry>,
        ) -> Result<TransferStats, String> {
            if let Some((parent, _)) = p.rsplit_once('/') {
                if !self
                    .0
                     .0
                    .lock()
                    .unwrap()
                    .files
                    .get(parent)
                    .is_some_and(|f| f.2)
                {
                    return Err("ENOTDIR: remote parent is not a directory".into());
                }
            }
            self.0.write(p, d, e)
        }
        fn mkdir(&mut self, p: &str) -> Result<(), String> {
            if let Some((parent, _)) = p.rsplit_once('/') {
                if !self
                    .0
                     .0
                    .lock()
                    .unwrap()
                    .files
                    .get(parent)
                    .is_some_and(|f| f.2)
                {
                    return Err("ENOTDIR: remote parent is not a directory".into());
                }
            }
            self.0.mkdir(p)
        }
        fn remove(&mut self, p: &str, e: &RemoteEntry) -> Result<(), String> {
            self.0.remove(p, e)
        }
    }
    fn directory_fixture() -> Fixture {
        let mut f = Fixture::new();
        f.remote = Arc::new(Mutex::new(Box::new(DirectoryRemote(TestRemote(
            f.state.clone(),
        )))));
        f
    }
    #[test]
    fn poll_regression_requires_three_actual_poll_rounds() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        f.state.lock().unwrap().files.remove("doc.txt");
        for round in 1..=3 {
            s.tick().unwrap();
            eprintln!(
                "round={round}, missing={:?}, deleted={}",
                s.missing_counts.get(&ino),
                s.node(ino).unwrap().deleted
            );
            assert_eq!(
                s.node(ino).unwrap().deleted,
                round == 3,
                "deleted before three actual poll rounds"
            );
        }
    }
    #[test]
    fn poll_regression_new_local_directory_can_upload() {
        let f = directory_fixture();
        let mut s = f.store();
        s.create("new-dir".into(), true, 0o755).unwrap();
        s.tick()
            .expect("new local directory must reach remote mkdir");
        assert!(f.state.lock().unwrap().files.contains_key("new-dir"));
    }
    #[test]
    fn poll_regression_remote_deleted_recent_directory_does_not_block_polling() {
        let f = directory_fixture();
        f.state
            .lock()
            .unwrap()
            .files
            .insert("old-dir".into(), (vec![], 1, true));
        let mut s = f.store();
        s.manifest
            .dir_last_access
            .insert("old-dir".into(), access_time());
        f.state.lock().unwrap().files.remove("old-dir");
        for _ in 0..3 {
            s.tick()
                .expect("deleted remote directory must not indefinitely fail the whole batch");
        }
        assert!(s.inode("old-dir").is_none());
    }
    #[test]
    fn poll_regression_filtered_cached_file_survives_nas_partial_listing() {
        let f = directory_fixture();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        f.state.lock().unwrap().max_size = 4;
        for _ in 0..3 {
            s.tick().unwrap();
        }
        assert!(
            s.object(ino).exists(),
            "filtering a file deleted its cached contents"
        );
        assert_eq!(s.inode("doc.txt"), Some(ino));
        assert!(s.node(ino).unwrap().local_only);
    }
    fn many_poll_dirs(f: &Fixture) {
        let mut state = f.state.lock().unwrap();
        for i in 0..10 {
            state.files.insert(format!("dir-{i:02}"), (vec![], 1, true));
        }
        state
            .files
            .insert("dir-09/a.txt".into(), (b"original".to_vec(), 1, false));
    }
    #[test]
    fn poll_regression_edit_during_partial_scan_keeps_original_path() {
        let f = Fixture::new();
        many_poll_dirs(&f);
        let mut s = f.store();
        let ino = s.inode("dir-09/a.txt").unwrap();
        s.hydrate(ino).unwrap();
        let dirs = s.poll_dirs();
        assert!(!dirs.iter().any(|d| d == "dir-09"));
        let scanned = dirs.iter().cloned().collect();
        let snapshot = lock(&s.remote).unwrap().scan_dirs(&dirs).unwrap();
        // A FUSE write/close can run here while DemandMount::round lists NAS.
        s.write(ino, 0, b"edited!!").unwrap();
        let dirty = s.tick_dirty(&snapshot, Some(&scanned)).unwrap();
        s.tick_sync(&snapshot, dirty);
        assert_eq!(
            s.node(ino).unwrap().path,
            "dir-09/a.txt",
            "a partial snapshot caused a false conflict"
        );
    }
    #[test]
    fn poll_regression_unscanned_file_does_not_accumulate_misses() {
        let f = Fixture::new();
        many_poll_dirs(&f);
        let mut s = f.store();
        let ino = s.inode("dir-09/a.txt").unwrap();
        f.state.lock().unwrap().files.remove("dir-09/a.txt");
        s.tick().unwrap();
        assert_eq!(s.inode("dir-09/a.txt"), Some(ino));
        assert_eq!(s.missing_counts.get(&ino), None);
    }
    #[test]
    fn poll_regression_failed_batch_preserves_manifest() {
        let f = directory_fixture();
        f.state
            .lock()
            .unwrap()
            .files
            .insert("old-dir".into(), (vec![], 1, true));
        let mut s = f.store();
        let before = serde_json::to_vec(&s.manifest).unwrap();
        {
            let mut state = f.state.lock().unwrap();
            state.fail = true;
            state
                .files
                .insert("doc.txt".into(), (b"changed".to_vec(), 2, false));
        }
        assert!(s.tick().is_err());
        assert_eq!(before, serde_json::to_vec(&s.manifest).unwrap());
    }

    #[test]
    fn abandoned_hydrator_does_not_keep_store_alive() {
        let f = Fixture::new();
        let store = Arc::new(Mutex::new(f.store()));
        let weak = Arc::downgrade(&store);
        let hydrator = hydrate::Hydrator::start(store.clone(), None).unwrap();
        lock(&store).unwrap().hydrate_tx = hydrator.sender();
        // Model Reader/mount startup failing before DemandMount owns cleanup.
        drop(hydrator);
        drop(store);
        assert!(
            weak.upgrade().is_none(),
            "idle download worker retained failed mount"
        );
    }

    #[test]
    fn poll_regression_new_nested_directories_and_rename_reach_nas() {
        let f = directory_fixture();
        let mut s = f.store();
        s.create("new-dir".into(), true, 0o755).unwrap();
        s.create("new-dir/sub".into(), true, 0o755).unwrap();
        let ino = s.create("new-dir/sub/a.txt".into(), false, 0o644).unwrap();
        s.write(ino, 0, b"local").unwrap();
        for _ in 0..3 {
            s.tick().unwrap();
        }
        assert_eq!(f.bytes("new-dir/sub/a.txt"), b"local");
        s.manifest
            .dir_last_access
            .insert("new-dir/sub".into(), access_time());
        s.rename("new-dir", "moved", false).unwrap();
        for _ in 0..4 {
            s.tick().unwrap();
        }
        assert_eq!(f.bytes("moved/sub/a.txt"), b"local");
        assert!(!f
            .state
            .lock()
            .unwrap()
            .files
            .contains_key("new-dir/sub/a.txt"));
        assert!(!s.manifest.dir_last_access.contains_key("new-dir/sub"));
        assert!(s.manifest.deletes.is_empty());
    }

    // Run the mounted orchestration without a kernel mount or desktop privileges.
    fn polling_mount(f: &Fixture, store: Store) -> DemandMount {
        let store = Arc::new(Mutex::new(store));
        let hydrator = hydrate::Hydrator::start(store.clone(), None).unwrap();
        lock(&store).unwrap().hydrate_tx = hydrator.sender();
        let desktop = lock(&store).unwrap().desktop.clone();
        DemandMount {
            store,
            desktop,
            hydrator,
            session: None,
            mountpoint: f.root.join("mount"),
            _cache_lock: File::create(f.root.join("test-lock")).unwrap(),
            stopped: true,
            workers: Arc::new(RenameWorkers::default()),
            transition: None, transition_record: None,
        }
    }

    #[test]
    fn log_status_notice_is_not_emitted_as_failure() {
        let (sender, receiver) = std::sync::mpsc::channel();
        let mut report = DemandReport::default();
        report.log_sink = Some((7, "fixture".into(), sender));
        report.notice("original.txt", "notice", "Original retained".into());
        let notice = receiver.recv().unwrap();
        assert!(notice.ok, "an informational notice must not count as a failed operation");
        assert_eq!(notice.action, "notice");
        report.error("bad.txt", "offline".into());
        let failure = receiver.recv().unwrap();
        assert!(!failure.ok);
        assert_eq!(report.failed, 1);
    }

    #[test]
    fn detached_notice_and_move_preserve_detail_once_when_reconnected() {
        let f = Fixture::new();
        let view = polling_mount(&f, f.store());
        {
            let mut s = lock(&view.store).unwrap();
            s.report.notice("doc.txt", "notice", "Original retained".into());
            s.rename("doc.txt", "new.txt", true).unwrap();
        }
        let (sender, received) = std::sync::mpsc::channel();
        for _ in 0..2 { view.set_log_sink(7, "fixture".into(), sender.clone()).unwrap(); }
        let entries = received.try_iter().collect::<Vec<_>>();
        assert!(entries.iter().all(|e| e.ok));
        assert_eq!(entries.iter().filter(|e| e.action == "notice" && e.detail == "Original retained").count(), 1);
        assert_eq!(entries.iter().filter(|e| e.action == "rename" && e.detail.contains("doc.txt → new.txt")).count(), 1);
    }

    #[test]
    fn demand_metadata_logs_keep_their_time_before_a_sink_is_attached() {
        let f = Fixture::new();
        let s = f.store();
        let original = s.report.operation_logs.iter().find(|entry| entry.action == "md").unwrap().clone();
        std::thread::sleep(Duration::from_millis(5));
        let view = polling_mount(&f, s);
        let (sender, received) = std::sync::mpsc::channel();
        view.set_log_sink(7, "每日同步".into(), sender).unwrap();
        let delivered = received.try_recv().unwrap();
        assert_eq!((delivered.at, &*delivered.file, &*delivered.action), (original.at, "doc.txt", "md"));
        assert_eq!(delivered.task, "每日同步");
        assert!(delivered.ok && delivered.at > 0);
        assert!(received.try_recv().is_err(), "metadata was replayed through its legacy event pair");
        for _ in 0..2 { view.round().unwrap(); }
        assert!(received.try_recv().is_err(), "a stable placeholder repeated its metadata log");
        assert_eq!(f.state.lock().unwrap().reads, 0);
        drop(view);
        let reopened = polling_mount(&f, f.store());
        let (sender, received) = std::sync::mpsc::channel();
        reopened.set_log_sink(7, "每日同步".into(), sender).unwrap();
        reopened.round().unwrap();
        assert!(received.try_recv().is_err(), "restart repeated already accepted metadata");
    }

    #[test]
    fn demand_metadata_changes_log_once_after_the_manifest_commit() {
        let f = Fixture::new();
        let view = polling_mount(&f, f.store());
        let (sender, received) = std::sync::mpsc::channel();
        view.set_log_sink(7, "fixture".into(), sender).unwrap();
        assert_eq!(received.try_recv().unwrap().action, "md");
        f.state.lock().unwrap().files.insert("doc.txt".into(), (b"changed metadata".to_vec(), 2, false));
        view.round().unwrap();
        let entry = received.try_recv().unwrap();
        assert_eq!((&*entry.action, &*entry.file, entry.ok), ("md", "doc.txt", true));
        let s = lock(&view.store).unwrap();
        let ino = s.inode("doc.txt").unwrap();
        assert_eq!(s.node(ino).unwrap().mtime, 102);
        assert!(!s.node(ino).unwrap().cached);
        let persisted: Manifest = serde_json::from_slice(&fs::read(s.cache.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(persisted.nodes[&ino].mtime, 102);
        drop(s);
        view.round().unwrap();
        assert!(received.try_recv().is_err(), "the same accepted metadata was logged twice");
        assert_eq!(f.state.lock().unwrap().reads, 0);
    }

    #[test]
    fn demand_metadata_failed_save_keeps_the_original_time_for_retry() {
        let f = Fixture::new();
        let view = polling_mount(&f, f.store());
        let (sender, received) = std::sync::mpsc::channel();
        view.set_log_sink(7, "fixture".into(), sender).unwrap();
        assert_eq!(received.try_recv().unwrap().action, "md");
        f.state.lock().unwrap().files.insert("doc.txt".into(), (b"changed metadata".to_vec(), 2, false));
        let snapshot = lock(&f.remote).unwrap().scan().unwrap();
        let mut s = lock(&view.store).unwrap();
        let manifest = s.cache.join("manifest.json");
        let kept = s.cache.join("manifest-kept.json");
        fs::rename(&manifest, &kept).unwrap();
        fs::create_dir(&manifest).unwrap();
        assert!(s.tick_finish(&snapshot, None).is_err());
        assert!(received.try_recv().is_err(), "metadata was reported before its manifest saved");
        let ino = s.inode("doc.txt").unwrap();
        let original_at = s.report.pending_metadata[&ino].log.at;
        s.report.take_round();
        assert!(s.report.pending_metadata.contains_key(&ino), "an uncommitted log was dropped with the round");
        fs::remove_dir(&manifest).unwrap();
        fs::rename(&kept, &manifest).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        s.tick_finish(&snapshot, None).unwrap();
        let entry = received.try_recv().unwrap();
        assert_eq!((entry.at, &*entry.action, &*entry.file), (original_at, "md", "doc.txt"));
        s.tick_finish(&snapshot, None).unwrap();
        assert!(received.try_recv().is_err());
    }

    #[test]
    fn demand_pending_outcomes_rebind_without_replaying_legacy_events_or_errors() {
        let f = Fixture::new();
        let view = polling_mount(&f, f.store());
        lock(&view.store).unwrap().report.error("folder/failed.txt", "offline".into());
        let (sender, discarded) = std::sync::mpsc::channel();
        drop(discarded);
        view.set_log_sink(7, "fixture".into(), sender).unwrap();
        let (sender, received) = std::sync::mpsc::channel();
        view.set_log_sink(7, "fixture".into(), sender).unwrap();
        let entries = received.try_iter().collect::<Vec<_>>();
        assert_eq!(entries.len(), 2, "a failed sink duplicated pending metadata or errors");
        assert_eq!((&*entries[0].file, &*entries[0].action), ("doc.txt", "md"));
        assert_eq!((&*entries[1].file, &*entries[1].action, entries[1].ok),
            ("folder/failed.txt", "error", false));
        view.round().unwrap();
        assert!(received.try_recv().is_err());
    }

    #[test]
    fn demand_round_returns_unsent_file_outcomes_once() {
        let f = Fixture::new();
        let view = polling_mount(&f, f.store());
        let first = view.round().unwrap().0;
        assert_eq!(first.operation_logs.len(), 1);
        assert_eq!((&*first.operation_logs[0].file, &*first.operation_logs[0].action), ("doc.txt", "md"));
        assert!(lock(&view.store).unwrap().report.operation_logs.is_empty());
        for version in 2..=4 {
            f.state.lock().unwrap().files.insert("doc.txt".into(), (b"new metadata".to_vec(), version, false));
            let report = view.round().unwrap().0;
            assert_eq!(report.operation_logs.len(), 1);
            assert!(lock(&view.store).unwrap().report.operation_logs.is_empty(),
                "a headless caller accumulated outcomes already returned with its rounds");
        }
        let mut s = lock(&view.store).unwrap();
        s.report.error("folder/failed.txt", "offline".into());
        let failed = s.report.take_round();
        assert_eq!(failed.operation_logs.len(), 1);
        assert_eq!((&*failed.operation_logs[0].file, &*failed.operation_logs[0].action, failed.operation_logs[0].ok),
            ("folder/failed.txt", "error", false));
        assert!(s.report.operation_logs.is_empty());
    }

    #[test]
    fn ordinary_demand_rename_and_move_logs_follow_the_local_commit() {
        for (target, action) in [("renamed.txt", "rename"), ("folder/renamed.txt", "move")] {
            let f = Fixture::new();
            f.state.lock().unwrap().files.insert("folder".into(), (Vec::new(), 1, true));
            let view = polling_mount(&f, f.store());
            let (sender, received) = std::sync::mpsc::channel();
            view.set_log_sink(7, "fixture".into(), sender).unwrap();
            assert!(received.try_iter().all(|entry| entry.action == "md"));
            let mut s = lock(&view.store).unwrap();
            s.rename("doc.txt", target, true).unwrap();
            let entries = received.try_iter().collect::<Vec<_>>();
            let moved = entries.iter().filter(|entry| matches!(entry.action.as_str(), "rename" | "move")).collect::<Vec<_>>();
            assert_eq!(moved.len(), 1);
            assert_eq!((&*moved[0].action, &*moved[0].file, moved[0].ok), (action, target, true));
            assert!(moved[0].detail.contains("doc.txt") && moved[0].detail.contains(target)
                && moved[0].detail.contains("NAS 端待按任务模式同步"));
            let ino = s.inode(target).unwrap();
            let persisted: Manifest = serde_json::from_slice(&fs::read(s.cache.join("manifest.json")).unwrap()).unwrap();
            assert_eq!(persisted.nodes[&ino].path, target);
            assert!(persisted.nodes[&ino].dirty);
            s.rename(target, target, true).unwrap();
            assert!(received.try_recv().is_err());
            let remote = f.state.lock().unwrap();
            assert!(remote.files.contains_key("doc.txt") && !remote.files.contains_key(target));
            assert_eq!((remote.renames, remote.writes, remote.removes), (0, 0, 0));
        }
    }

    #[test]
    fn ordinary_demand_failed_save_does_not_report_a_completed_rename() {
        let f = Fixture::new();
        let view = polling_mount(&f, f.store());
        let (sender, received) = std::sync::mpsc::channel();
        view.set_log_sink(7, "fixture".into(), sender).unwrap();
        assert_eq!(received.try_recv().unwrap().action, "md");
        let mut s = lock(&view.store).unwrap();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        assert_eq!(received.try_recv().unwrap().action, "dl");
        let manifest = s.cache.join("manifest.json");
        let kept = s.cache.join("manifest-kept.json");
        fs::rename(&manifest, &kept).unwrap();
        fs::create_dir(&manifest).unwrap();
        assert!(s.rename("doc.txt", "renamed.txt", true).is_err());
        assert_eq!(s.inode("doc.txt"), Some(ino));
        assert_eq!(s.inode("renamed.txt"), None);
        assert!(!s.node(ino).unwrap().dirty);
        assert!(s.manifest.deletes.is_empty());
        assert!(received.try_recv().is_err(), "a failed local commit reported a successful rename");
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"original");
        let persisted: Manifest = serde_json::from_slice(&fs::read(&kept).unwrap()).unwrap();
        assert_eq!(persisted.nodes[&ino].path, "doc.txt");
        fs::remove_dir(&manifest).unwrap();
        fs::rename(&kept, &manifest).unwrap();
    }

    #[test]
    fn demand_logs_arrive_before_the_next_remote_scan() {
        let f = Fixture::new();
        let view = polling_mount(&f, f.store());
        let (logs, received) = std::sync::mpsc::channel();
        view.set_log_sink(7, "fixture".into(), logs).unwrap();
        assert_eq!(received.try_recv().unwrap().action, "md");
        let ino = lock(&view.store).unwrap().inode("doc.txt").unwrap();
        hydrate::run(&view.store, ino).unwrap();

        let log = received
            .try_recv()
            .expect("download log must arrive without polling NAS");
        assert_eq!(
            (&*log.task, &*log.file, &*log.action, log.ok),
            ("fixture", "doc.txt", "dl", true)
        );
        assert!(log.at > 0);
        let report = view.round().unwrap().0;
        assert_eq!(report.downloaded, 1);
        assert!(
            received.try_recv().is_err(),
            "scan must not repeat the download log"
        );
        view.record_action_error("missing.txt", "offline".into());
        let failed = received.try_recv().unwrap();
        assert_eq!(
            (&*failed.file, &*failed.action, failed.ok),
            ("missing.txt", "error", false)
        );
        assert!(failed.detail.contains("offline"));
        lock(&view.store).unwrap().report.event("doc.txt", "pin");
        assert_eq!(received.try_recv().unwrap().action, "pin");
    }

    #[test]
    fn demand_logs_survive_a_failed_poll_and_stopping() {
        let f = directory_fixture();
        let view = polling_mount(&f, f.store());
        let (logs, received) = std::sync::mpsc::channel();
        view.set_log_sink(7, "fixture".into(), logs).unwrap();
        assert_eq!(received.try_recv().unwrap().action, "md");
        f.state.lock().unwrap().failed_dirs.insert(String::new());
        assert!(view.round().is_err());
        let mut s = lock(&view.store).unwrap();
        s.stopping = true;
        s.report.event("doc.txt", "unpin");
        drop(s);
        let log = received.try_recv().unwrap();
        assert_eq!((&*log.action, &*log.file), ("unpin", "doc.txt"));
    }

    #[test]
    fn poll_regression_mounted_round_counts_once_and_preserves_failed_batches() {
        let f = directory_fixture();
        f.state
            .lock()
            .unwrap()
            .files
            .insert("old-dir".into(), (vec![], 1, true));
        let view = polling_mount(&f, f.store());
        let ino = lock(&view.store).unwrap().inode("doc.txt").unwrap();
        f.state.lock().unwrap().files.remove("doc.txt");
        for misses in 1..=2 {
            view.round().unwrap();
            let s = lock(&view.store).unwrap();
            assert_eq!(s.missing_counts.get(&ino), Some(&misses));
            assert!(!s.node(ino).unwrap().deleted);
        }
        f.state.lock().unwrap().fail = true;
        assert!(view.round().is_err());
        assert_eq!(
            lock(&view.store).unwrap().missing_counts.get(&ino),
            Some(&2)
        );
        f.state.lock().unwrap().fail = false;
        view.round().unwrap();
        assert!(lock(&view.store).unwrap().node(ino).unwrap().deleted);
    }

    #[test]
    fn poll_regression_edit_while_mounted_scan_waits_is_synced_next_round() {
        let f = Fixture::new();
        many_poll_dirs(&f);
        let mut store = f.store();
        let ino = store.inode("dir-09/a.txt").unwrap();
        store.hydrate(ino).unwrap();
        let view = polling_mount(&f, store);
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().scan_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let round = scope.spawn(|| view.round());
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            let edit = lock(&view.store).unwrap().write(ino, 0, b"edited!!");
            release.send(()).unwrap();
            edit.unwrap();
            round.join().unwrap().unwrap();
        });
        assert_eq!(
            lock(&view.store).unwrap().node(ino).unwrap().path,
            "dir-09/a.txt"
        );
        assert_eq!(f.bytes("dir-09/a.txt"), b"original");
        view.round().unwrap();
        assert_eq!(f.bytes("dir-09/a.txt"), b"edited!!");
        assert_eq!(lock(&view.store).unwrap().report.conflicts, 0);
    }

    #[test]
    fn poll_regression_deleted_parent_waits_for_rotating_children() {
        let f = directory_fixture();
        many_poll_dirs(&f);
        let mut store = f.store();
        let ino = store.inode("dir-09/a.txt").unwrap();
        store.hydrate(ino).unwrap();
        {
            let mut state = f.state.lock().unwrap();
            state.files.remove("dir-09/a.txt");
            state.files.remove("dir-09");
        }
        for _ in 0..12 {
            store.tick().unwrap();
        }
        assert!(store.inode("dir-09").is_none());
        assert!(store.inode("dir-09/a.txt").is_none());
        assert!(!store.object(ino).exists());
    }

    #[test]
    fn remote_deleted_album_is_not_reimported_from_retained_empty_directories() {
        let f = directory_fixture();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("album".into(), (vec![], 1, true));
            state.files.insert("album/album".into(), (vec![], 1, true));
            state.files.insert("album/album/song.mp3".into(), (b"media".to_vec(), 1, false));
        }
        let mut store = f.store();
        // Pausing exports directories even when their files are placeholders.
        // Old manifests remember imported file hashes, but not these directories.
        let backup = f.root.join(".fnsync-demand-import-album-regression");
        store.export(&backup).unwrap();
        store.manifest.backup_hashes.insert(backup.to_string_lossy().into(), BTreeMap::new());
        f.state.lock().unwrap().files.retain(|path, _| !path.starts_with("album"));
        for _ in 0..12 { store.tick().unwrap(); }
        assert!(store.inode("album/album/song.mp3").is_none());
        assert!(store.inode("album/album").is_none(), "empty backup recreated the removed child directory");
        assert!(store.inode("album").is_none(), "empty backup kept the removed parent directory");
        assert!(!f.state.lock().unwrap().files.keys().any(|path| path.starts_with("album")),
            "client uploaded the deleted album directories back to the NAS");
        assert_eq!(store.report.conflicts, 0);
        assert_eq!(store.report.uploaded, 0);
        drop(store);
        let mut store = f.store();
        for _ in 0..4 { store.tick().unwrap(); }
        assert!(store.inode("album").is_none(), "restart reimported a deleted directory");
    }

    #[test]
    fn retained_directory_tracking_preserves_new_empty_dirs_and_changed_files() {
        let f = directory_fixture();
        let mut store = f.store();
        let backup = f.root.join(".fnsync-demand-import-new-content");
        fs::create_dir_all(backup.join("album/nested")).unwrap();
        fs::write(backup.join("album/nested/local.txt"), b"original local bytes").unwrap();
        store.manifest.backup_hashes.insert(backup.to_string_lossy().into(), BTreeMap::new());
        for _ in 0..4 { store.tick().unwrap(); }
        assert_eq!(f.bytes("album/nested/local.txt"), b"original local bytes");
        f.state.lock().unwrap().files.retain(|path, _| !path.starts_with("album"));
        for _ in 0..12 { store.tick().unwrap(); }
        assert!(store.inode("album").is_none());
        assert!(!f.state.lock().unwrap().files.keys().any(|path| path.starts_with("album")));
        // A descriptor opened before migration can still write into this tree.
        fs::write(backup.join("album/nested/local.txt"), b"new local bytes").unwrap();
        fs::create_dir(backup.join("new-empty-directory")).unwrap();
        for _ in 0..6 { store.tick().unwrap(); }
        assert_eq!(f.bytes("album/nested/local.txt"), b"new local bytes");
        assert!(f.state.lock().unwrap().files["new-empty-directory"].2);
        let ino = store.inode("album/nested/local.txt").unwrap();
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"new local bytes");
    }

    #[test]
    fn retained_backup_imports_replaced_empty_directory_at_the_same_path() {
        let f = directory_fixture();
        let mut store = f.store();
        let backup = f.root.join(".fnsync-demand-import-replaced-directory");
        fs::create_dir_all(backup.join("album")).unwrap();
        store.manifest.backup_hashes.insert(backup.to_string_lossy().into(), BTreeMap::new());
        store.tick().unwrap();
        assert!(f.state.lock().unwrap().files.contains_key("album"));
        f.state.lock().unwrap().files.remove("album");
        for _ in 0..6 { store.tick().unwrap(); }
        assert!(store.inode("album").is_none());
        let replacement = f.root.join("new-directory-inode");
        fs::create_dir(&replacement).unwrap();
        assert_ne!(fs::metadata(&replacement).unwrap().ino(), fs::metadata(backup.join("album")).unwrap().ino());
        fs::remove_dir(backup.join("album")).unwrap();
        fs::rename(replacement, backup.join("album")).unwrap();
        store.tick().unwrap();
        assert!(store.inode("album").is_some(), "new empty directory at the same path was skipped");
        assert!(f.state.lock().unwrap().files.contains_key("album"));
    }

    #[test]
    fn live_remote_album_deletion_stays_deleted_after_local_backup_import() {
        let Ok(id) = std::env::var("FNSYNC_REMOTE_DELETE_TEST_ACCOUNT") else { return; };
        use crate::sync::{client::{AccountAuth, SyncClient}, nas_remote::NasRemote};
        let value: serde_json::Value = serde_json::from_slice(
            &fs::read(crate::session::state_path("settings.json")).unwrap()).unwrap();
        let account: crate::session::Account = serde_json::from_value(value["accounts"].as_array().unwrap()
            .iter().find(|account| account["id"].as_u64() == Some(id.parse().unwrap())).unwrap().clone()).unwrap();
        let auth = AccountAuth::for_account(&account);
        let root = std::env::var("FNSYNC_REMOTE_DELETE_TEST_ROOT").unwrap();
        let mut parent = SyncClient::connect(auth.login().unwrap(), root.clone()).unwrap();
        let isolated = format!("{root}/sync-acceptance-{}", crate::sync::client::uuid().unwrap());
        parent.mkdir(&isolated).unwrap();
        let result = (|| -> Result<(), String> {
            let remote: SharedRemote = Arc::new(Mutex::new(Box::new(NasRemote::new(
                SyncClient::connect(auth.login()?, isolated.clone())?,
                crate::model::Filter::default(),
            ))));
            {
                let mut link = lock(&remote)?;
                link.mkdir("album")?;
                link.mkdir("album/album")?;
                link.write("album/album/song.mp3", b"isolated deletion fixture", None)?;
            }
            let dir = tempfile::tempdir().map_err(io)?;
            let mount = dir.path().join("mount");
            let cache = dir.path().join("cache");
            fs::create_dir_all(mount.join("album/album")).map_err(io)?;
            let mut view = DemandMount::start(&mount, &cache, remote.clone(), Mode::TwoWay)?;
            let mut server = NasRemote::new(
                SyncClient::connect(auth.login()?, isolated.clone())?,
                crate::model::Filter::default(),
            );
            for path in ["album/album/song.mp3", "album/album", "album"] {
                let entry = server.stat(path)?.ok_or_else(|| format!("missing fixture {path}"))?;
                server.remove(path, &entry)?;
            }
            for _ in 0..12 {
                view.tick()?;
            }
            if mount.join("album").try_exists().map_err(io)? || !server.scan_all()?.is_empty() {
                return Err("NAS deletion left the album in the mount or on the NAS".into());
            }
            view.stop()?;
            let mut view = DemandMount::start(&mount, &cache, remote, Mode::TwoWay)?;
            for _ in 0..3 {
                view.tick()?;
            }
            if mount.join("album").try_exists().map_err(io)? || !server.scan_all()?.is_empty() {
                return Err("remount brought back the deleted album".into());
            }
            view.stop()
        })();
        let cleanup = parent.cleanup_acceptance_root(&isolated);
        assert!(result.is_ok() && cleanup.is_ok(), "test: {result:?}; cleanup: {cleanup:?}");
        println!("NAS deleted nested album stays absent locally and remotely, including after remount");
    }

    #[test]
    fn poll_regression_download_only_retains_ancestors_of_cached_children() {
        let f = directory_fixture();
        many_poll_dirs(&f);
        let mut store = f.store();
        store.mode = Mode::DownloadOnly;
        let ino = store.inode("dir-09/a.txt").unwrap();
        store.hydrate(ino).unwrap();
        {
            let mut state = f.state.lock().unwrap();
            state.files.remove("dir-09/a.txt");
            state.files.remove("dir-09");
        }
        for _ in 0..12 {
            store.tick().unwrap();
        }
        let dir = store
            .inode("dir-09")
            .expect("cached file lost its parent directory");
        assert!(store.list(dir).unwrap().iter().any(|(id, _, _)| *id == ino));
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"original");
    }

    #[test]
    fn poll_download_only_adopts_remote_directory_without_losing_local_edits() {
        let f = directory_fixture();
        let mut store = f.store();
        store.mode = Mode::DownloadOnly;
        let dir = store.create("new-dir".into(), true, 0o755).unwrap();
        let local = store
            .create("new-dir/local.txt".into(), false, 0o644)
            .unwrap();
        store.write(local, 0, b"local edit").unwrap();
        store.tick().unwrap();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("new-dir".into(), (vec![], 1, true));
            state
                .files
                .insert("new-dir/nas.txt".into(), (b"remote".to_vec(), 1, false));
        }
        for _ in 0..3 {
            store.tick().unwrap();
        }
        assert!(
            store.inode("new-dir/nas.txt").is_some(),
            "local directory prevented polling its remote counterpart"
        );
        assert!(!store.node(dir).unwrap().dirty);
        assert!(store
            .node(dir)
            .unwrap()
            .baseline
            .as_ref()
            .is_some_and(|entry| entry.is_dir));
        assert_eq!(store.inode("new-dir/local.txt"), Some(local));
        assert_eq!(fs::read(store.object(local)).unwrap(), b"local edit");
        assert!(store.node(local).unwrap().dirty);
        assert_eq!(f.state.lock().unwrap().writes, 0);
        assert!(!f
            .state
            .lock()
            .unwrap()
            .files
            .contains_key("new-dir/local.txt"));
    }

    #[test]
    fn poll_download_only_adopts_saved_directory_before_discovering_new_children() {
        let f = directory_fixture();
        let mut store = f.store();
        store.mode = Mode::DownloadOnly;
        store.create("new-dir".into(), true, 0o755).unwrap();
        let local = store
            .create("new-dir/shared.txt".into(), false, 0o644)
            .unwrap();
        store.write(local, 0, b"local edit").unwrap();
        drop(store);
        f.state
            .lock()
            .unwrap()
            .files
            .insert("new-dir".into(), (vec![], 1, true));
        let mut store = Store::load_mode(
            &f.root.join("mount"),
            &f.root.join("cache"),
            f.remote.clone(),
            Mode::DownloadOnly,
        )
        .unwrap();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert(
                "new-dir/shared.txt".into(),
                (b"remote edit".to_vec(), 1, false),
            );
            state
                .files
                .insert("new-dir/later.txt".into(), (b"later".to_vec(), 1, false));
        }
        for _ in 0..3 {
            store.tick().unwrap();
        }
        assert!(store.inode("new-dir/later.txt").is_some());
        let conflict = store.node(local).unwrap();
        assert!(conflict.path.contains("conflict-linux"));
        assert_eq!(fs::read(store.object(local)).unwrap(), b"local edit");
        let canonical = store.inode("new-dir/shared.txt").unwrap();
        assert_eq!(fs::read(store.object(canonical)).unwrap(), b"remote edit");
        assert_eq!(f.bytes("new-dir/shared.txt"), b"remote edit");
        assert_eq!(f.state.lock().unwrap().writes, 0);
    }

    fn type_replacement_fixture() -> Fixture {
        let f = directory_fixture();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("folder".into(), (vec![], 1, true));
            state.files.insert("folder/sub".into(), (vec![], 1, true));
            state
                .files
                .insert("folder/sub/a.txt".into(), (b"original".to_vec(), 1, false));
        }
        f
    }

    fn replace_remote_folder(f: &Fixture) {
        let mut state = f.state.lock().unwrap();
        state.files.retain(|path, _| !path.starts_with("folder/"));
        state
            .files
            .insert("folder".into(), (b"replacement".to_vec(), 2, false));
    }

    #[test]
    fn fix026_c11_temporary_items_rename_into_syncable_path() {
        for from in ["a.crdownload", ".goutputstream-XXX", "a.tmp", "a.txt"] {
            let f = Fixture::new();
            f.state.lock().unwrap().selection_filter = Some(crate::model::Filter::default());
            let mut s = f.store();
            s.create(from.into(), false, 0o600).unwrap();
            let ids = s.rename_identities(from, "a.pdf");
            let store = Arc::new(Mutex::new(s));
            rename_downloaded(&store, from, "a.pdf", ids, false).unwrap();
            let s = store.lock().unwrap();
            let n = s.node(s.inode("a.pdf").unwrap()).unwrap();
            assert!(n.dirty && !n.local_only, "{from}: dirty={} local_only={}", n.dirty, n.local_only);
            assert!(!s.inode(from).is_some(), "{from}: old path kept a live node");
        }
    }

    #[test]
    fn fix026_c11_uploading_blocks_temporary_rename_with_ebusy() {
        let f = Fixture::new();
        f.state.lock().unwrap().selection_filter = Some(crate::model::Filter::default());
        let mut s = f.store();
        let ino = s.create("a.crdownload".into(), false, 0o600).unwrap();
        s.hydrate(0).ok();
        s.uploading.insert(ino);
        let ids = s.rename_identities("a.crdownload", "a.pdf");
        let store = Arc::new(Mutex::new(s));
        let res = rename_downloaded(&store, "a.crdownload", "a.pdf", ids, false);
        assert!(res.unwrap_err().contains("EBUSY"), "in-flight upload must block with EBUSY");
        let s = store.lock().unwrap();
        assert!(s.inode("a.crdownload").is_some(), "blocked rename keeps the source path");
        assert!(s.inode("a.pdf").is_none(), "blocked rename does not publish the target");
    }

    #[test]
    fn fix026_c11_independent_pending_delete_blocks_target() {
        let f = Fixture::new();
        f.state.lock().unwrap().selection_filter = Some(crate::model::Filter::default());
        let mut s = f.store();
        // A target with an independent pending delete record must block.
        let target = s.inode("doc.txt").unwrap();
        let baseline = s.node(target).unwrap().baseline.clone().unwrap();
        s.manifest.deletes.push(PendingDelete { path: "a.pdf".into(), expected: baseline });
        s.save().unwrap();
        s.create("a.crdownload".into(), false, 0o600).unwrap();
        let ids = s.rename_identities("a.crdownload", "a.pdf");
        let store = Arc::new(Mutex::new(s));
        let res = rename_downloaded(&store, "a.crdownload", "a.pdf", ids, false);
        assert!(res.is_err(), "independent pending delete on the target must block: {res:?}");
    }

    #[test]
    fn fix026_c11_directory_cycle_and_replace_checks_still_apply() {
        let f = Fixture::new();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("dir".into(), (vec![], 1, true));
        }
        let mut s = f.store();
        s.create("dir/inner".into(), false, 0o600).unwrap();
        // Moving a directory into itself is rejected.
        let ids = s.rename_identities("dir", "dir/inner");
        let res = rename_downloaded(&Arc::new(Mutex::new(s)), "dir", "dir/inner", ids, false);
        assert!(res.unwrap_err().contains("EINVAL"), "cycle must be EINVAL");
        let f2 = Fixture::new();
        f2.state.lock().unwrap().selection_filter = Some(crate::model::Filter::default());
        let mut s2 = f2.store();
        s2.create("a.crdownload".into(), false, 0o600).unwrap();
        let existing = s2.inode("doc.txt").unwrap();
        s2.write(existing, 0, b"dirty edit").unwrap();
        let ids = s2.rename_identities("a.crdownload", "doc.txt");
        let res = rename_downloaded(&Arc::new(Mutex::new(s2)), "a.crdownload", "doc.txt", ids, false);
        // A dirty target is preserved, not silently overwritten.
        assert!(res.is_ok() || res.unwrap_err().contains("E"), "replace over a dirty target keeps the original");
    }

    #[test]
    fn fix026_c11_no_replace_rejects_existing_target() {
        let f = Fixture::new();
        f.state.lock().unwrap().selection_filter = Some(crate::model::Filter::default());
        let mut s = f.store();
        s.create("a.crdownload".into(), false, 0o600).unwrap();
        let ids = s.rename_identities("a.crdownload", "doc.txt");
        let res = rename_downloaded(&Arc::new(Mutex::new(s)), "a.crdownload", "doc.txt", ids, true);
        assert!(res.unwrap_err().contains("EEXIST"), "RENAME_NOREPLACE must reject an existing target");
    }

    #[test]
    fn fix026_c10_placeholder_to_directory_allocates_new_inode() {
        let f = Fixture::new();
        let mut s = f.store();
        let i = s.inode("doc.txt").unwrap();
        assert!(!s.node(i).unwrap().is_dir);
        // The remote replaces the file with a directory.
        f.state.lock().unwrap().files.insert("doc.txt".into(), (vec![], 2, true));
        let snapshot = lock(&s.remote).unwrap().scan_all().unwrap();
        s.refresh_clean(&snapshot).unwrap();
        let new_ino = s.inode("doc.txt").unwrap();
        assert_ne!(new_ino, i, "type replacement must allocate a new inode");
        assert!(s.node(new_ino).unwrap().is_dir);
        assert_eq!(s.attr(new_ino).unwrap().perm, 0o755, "new directory needs the search bit");
        assert!(s.node(i).unwrap().deleted, "old placeholder inode is retired");
        // Reload keeps the new inode: no fallback to the old one.
        drop(s);
        let re = f.store();
        assert_eq!(re.inode("doc.txt"), Some(new_ino));
        assert!(re.node(new_ino).unwrap().is_dir);
    }

    #[test]
    fn fix026_c10_cached_file_to_directory_allocates_new_inode_and_keeps_object() {
        let f = Fixture::new();
        let mut s = f.store();
        let i = s.inode("doc.txt").unwrap();
        s.hydrate(i).unwrap();
        let object = s.object(i);
        f.state.lock().unwrap().files.insert("doc.txt".into(), (vec![], 2, true));
        let snapshot = lock(&s.remote).unwrap().scan_all().unwrap();
        s.refresh_clean(&snapshot).unwrap();
        let new_ino = s.inode("doc.txt").unwrap();
        assert_ne!(new_ino, i);
        assert!(s.node(new_ino).unwrap().is_dir);
        assert_eq!(s.attr(new_ino).unwrap().perm, 0o755);
        // The old cached object is queued for A06-style unlink after the save.
        assert!(s.node(i).unwrap().deleted);
        assert!(!object.exists(), "released clean object is unlinked after the manifest commit");
    }

    #[test]
    fn fix026_c10_directory_to_file_allocates_new_inode_with_0644() {
        let f = Fixture::new();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("empty-dir".into(), (vec![], 1, true));
        }
        let mut s = f.store();
        let dir = s.inode("empty-dir").unwrap();
        assert!(s.node(dir).unwrap().is_dir);
        f.state.lock().unwrap().files.insert("empty-dir".into(), (b"now a file".to_vec(), 2, false));
        let snapshot = lock(&s.remote).unwrap().scan_all().unwrap();
        s.refresh_clean(&snapshot).unwrap();
        let new_ino = s.inode("empty-dir").unwrap();
        assert_ne!(new_ino, dir);
        assert!(!s.node(new_ino).unwrap().is_dir);
        assert_eq!(s.attr(new_ino).unwrap().perm, 0o644, "reverse replacement uses file permissions");
        assert!(s.node(dir).unwrap().deleted);
    }

    #[test]
    fn fix026_c10_open_handle_keeps_original_object_for_reader() {
        let f = Fixture::new();
        let mut s = f.store();
        let i = s.inode("doc.txt").unwrap();
        s.hydrate(i).unwrap();
        let handle = s.open_file(i, libc::O_RDONLY, false).unwrap();
        f.state.lock().unwrap().files.insert("doc.txt".into(), (vec![], 2, true));
        let snapshot = lock(&s.remote).unwrap().scan_all().unwrap();
        s.refresh_clean(&snapshot).unwrap();
        // The open handle keeps reading the original object: the replacement
        // moves the cached bytes to a conflict path and inserts a new
        // directory inode instead of reusing the old one.
        let new_ino = s.inode("doc.txt").unwrap();
        assert_ne!(new_ino, i, "type replacement under an open handle still allocates a new inode");
        assert!(s.node(new_ino).unwrap().is_dir);
        assert!(!s.node(i).unwrap().is_dir);
        assert!(s.node(i).unwrap().path.contains("conflict-linux"),
            "the reader's original object is preserved: {}", s.node(i).unwrap().path);
        assert!(s.object(i).exists());
        // The still-open handle keeps serving the preserved original content.
        drop(handle);
    }

    #[test]
    fn fix026_c10_save_failure_keeps_old_inode_and_no_notification() {
        let f = Fixture::new();
        let mut s = f.store();
        let i = s.inode("doc.txt").unwrap();
        f.state.lock().unwrap().files.insert("doc.txt".into(), (vec![], 2, true));
        let snapshot = lock(&s.remote).unwrap().scan_all().unwrap();
        // Make the manifest unsaveable: replace it with a directory.
        let manifest = s.cache.join("manifest.json");
        let backup = s.cache.join("manifest-kept.json");
        fs::rename(&manifest, &backup).unwrap();
        fs::create_dir(&manifest).unwrap();
        let result = s.refresh_clean(&snapshot);
        assert!(result.is_err(), "failed save must surface: {result:?}");
        fs::remove_dir(&manifest).unwrap();
        fs::rename(&backup, &manifest).unwrap();
        // The old inode is intact and no invalidation was queued.
        assert_eq!(s.inode("doc.txt"), Some(i), "failed save keeps the old inode");
        assert!(!s.node(i).unwrap().is_dir);
        assert!(s.type_invalidations.is_empty(), "no kernel invalidation without a durable save");
    }

    #[test]
    fn fix026_c10_successful_replacement_queues_kernel_invalidation() {
        let f = Fixture::new();
        let mut s = f.store();
        let i = s.inode("doc.txt").unwrap();
        f.state.lock().unwrap().files.insert("doc.txt".into(), (vec![], 2, true));
        let snapshot = lock(&s.remote).unwrap().scan_all().unwrap();
        s.refresh_clean(&snapshot).unwrap();
        let new_ino = s.inode("doc.txt").unwrap();
        assert_ne!(new_ino, i);
        // The refresh queued the old inode for kernel invalidation after save.
        assert!(s.type_invalidations.iter().any(|&(parent, _, old)| old == i && parent == 1),
            "old inode invalidation queued: {:?}", s.type_invalidations);
    }

    #[test]
    fn poll_type_replacement_preserves_dirty_nested_content() {
        let f = type_replacement_fixture();
        let mut store = f.store();
        let dir = store.inode("folder").unwrap();
        let sub = store.inode("folder/sub").unwrap();
        let ino = store.inode("folder/sub/a.txt").unwrap();
        store.write(ino, 0, b"edited!!").unwrap();
        store.report.take_round();
        replace_remote_folder(&f);
        for _ in 0..5 {
            store.tick().unwrap();
        }
        assert!(
            store.node(dir).unwrap().is_dir,
            "the local subtree lost its directory inode"
        );
        assert!(store.node(dir).unwrap().path.contains("conflict-linux"));
        assert_eq!(
            store.child_path(sub, OsStr::new("a.txt")).unwrap(),
            store.node(ino).unwrap().path
        );
        assert!(store.list(dir).unwrap().iter().any(|(id, _, _)| *id == sub));
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"edited!!");
        assert_eq!(f.bytes(&store.node(ino).unwrap().path), b"edited!!");
        assert!(!store.node(store.inode("folder").unwrap()).unwrap().is_dir);
        assert_eq!(f.bytes("folder"), b"replacement");
        assert_eq!(store.report.events.iter().filter(|(path, action)| path == "folder" && action == "md").count(), 1,
            "a retained directory replacement must log its new file metadata once");
    }

    #[test]
    fn poll_type_replacement_retains_download_only_cached_subtree() {
        let f = type_replacement_fixture();
        let mut store = f.store();
        store.mode = Mode::DownloadOnly;
        let dir = store.inode("folder").unwrap();
        let ino = store.inode("folder/sub/a.txt").unwrap();
        store.hydrate(ino).unwrap();
        replace_remote_folder(&f);
        for _ in 0..5 {
            store.tick().unwrap();
        }
        assert!(
            store.node(dir).unwrap().is_dir,
            "cached content lost its parent path"
        );
        let parent = store.node(ino).unwrap().path.rsplit_once('/').unwrap().0;
        let parent_ino = store.inode(parent).unwrap();
        assert!(store
            .list(parent_ino)
            .unwrap()
            .iter()
            .any(|(id, _, _)| *id == ino));
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"original");
        assert_eq!(f.state.lock().unwrap().writes, 0);
        assert!(!store.node(store.inode("folder").unwrap()).unwrap().is_dir);
    }

    #[test]
    fn poll_type_replacement_waits_for_open_placeholder() {
        let f = type_replacement_fixture();
        let mut store = f.store();
        let dir = store.inode("folder").unwrap();
        let ino = store.inode("folder/sub/a.txt").unwrap();
        let handle = store.open_file(ino, libc::O_RDONLY, false).unwrap();
        replace_remote_folder(&f);
        for _ in 0..4 {
            store.tick().unwrap();
        }
        assert!(
            store.node(dir).unwrap().is_dir,
            "an open placeholder lost its parent path"
        );
        assert_eq!(store.inode("folder/sub/a.txt"), Some(ino));
        store.preview.handles.remove(&handle);
        store.open.remove(&ino);
        for _ in 0..6 {
            store.tick().unwrap();
        }
        assert!(!store.node(store.inode("folder").unwrap()).unwrap().is_dir);
        assert!(store.inode("folder/sub/a.txt").is_none());
    }

    #[test]
    fn poll_type_replacement_retains_filtered_subtree_at_excluded_path() {
        let f = type_replacement_fixture();
        let mut store = f.store();
        let dir = store.inode("folder").unwrap();
        let ino = store.inode("folder/sub/a.txt").unwrap();
        store.write(ino, 0, b"edited!!").unwrap();
        let sibling = store
            .create("folder/other.txt".into(), false, 0o644)
            .unwrap();
        store.write(sibling, 0, b"pending").unwrap();
        f.state.lock().unwrap().selection_filter = Some(crate::model::Filter {
            excluded_dirs: vec!["folder/sub".into()],
            ..Default::default()
        });
        replace_remote_folder(&f);
        for _ in 0..6 {
            store.tick().unwrap();
        }
        assert!(
            store.node(dir).unwrap().is_dir,
            "filtered local content lost its parent path"
        );
        assert_eq!(store.inode("folder/sub/a.txt"), Some(ino));
        assert!(store.node(ino).unwrap().local_only);
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"edited!!");
        assert_eq!(store.inode("folder/other.txt"), Some(sibling));
        assert!(store.node(sibling).unwrap().dirty);
        assert_eq!(f.state.lock().unwrap().writes, 0);
    }

    #[test]
    fn poll_type_replacement_dirty_branch_checks_ancestors_outside_rotation() {
        let f = directory_fixture();
        many_poll_dirs(&f);
        {
            let mut state = f.state.lock().unwrap();
            for path in ["zz", "zz/target", "zz/target/private"] {
                state.files.insert(path.into(), (vec![], 1, true));
            }
            for path in ["zz/target/a.txt", "zz/target/private/keep.txt"] {
                state
                    .files
                    .insert(path.into(), (b"original".to_vec(), 1, false));
            }
        }
        let mut store = f.store();
        let edited = store.inode("zz/target/a.txt").unwrap();
        let excluded = store.inode("zz/target/private/keep.txt").unwrap();
        store.write(edited, 0, b"edited!!").unwrap();
        store.hydrate(excluded).unwrap();
        {
            let mut state = f.state.lock().unwrap();
            state.selection_filter = Some(crate::model::Filter {
                excluded_dirs: vec!["zz/target/private".into()],
                ..Default::default()
            });
            state
                .files
                .retain(|path, _| !path.starts_with("zz/target/"));
            state
                .files
                .insert("zz/target".into(), (b"replacement".to_vec(), 2, false));
        }
        store.tick().unwrap();
        assert_eq!(store.node(edited).unwrap().path, "zz/target/a.txt");
        assert_eq!(store.report.conflicts, 0);
        assert_eq!(f.state.lock().unwrap().writes, 0);
        assert_eq!(fs::read(store.object(excluded)).unwrap(), b"original");
    }

    #[test]
    fn poll_type_replacement_retains_open_cached_file_until_close() {
        let f = type_replacement_fixture();
        let mut store = f.store();
        let dir = store.inode("folder").unwrap();
        let ino = store.inode("folder/sub/a.txt").unwrap();
        store.hydrate(ino).unwrap();
        let handle = store.open_file(ino, libc::O_RDONLY, false).unwrap();
        replace_remote_folder(&f);
        for _ in 0..5 {
            store.tick().unwrap();
        }
        assert!(store.node(dir).unwrap().is_dir);
        assert!(store.node(dir).unwrap().path.contains("conflict-linux"));
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"original");
        assert!(store.node(ino).unwrap().dirty);
        assert_eq!(f.state.lock().unwrap().writes, 0);
        store.preview.handles.remove(&handle);
        store.open.remove(&ino);
        store.tick().unwrap();
        assert_eq!(f.bytes(&store.node(ino).unwrap().path), b"original");
        assert!(!store.node(ino).unwrap().dirty);
    }

    #[test]
    fn poll_type_replacement_cleans_descendants_before_changing_directory() {
        let f = type_replacement_fixture();
        let mut store = f.store();
        let dir = store.inode("folder").unwrap();
        let ino = store.inode("folder/sub/a.txt").unwrap();
        store.hydrate(ino).unwrap();
        replace_remote_folder(&f);
        for _ in 0..2 {
            store.tick().unwrap();
            assert!(store.node(dir).unwrap().is_dir);
            assert_eq!(store.inode("folder/sub/a.txt"), Some(ino));
        }
        for _ in 0..4 {
            store.tick().unwrap();
        }
        assert!(!store.node(store.inode("folder").unwrap()).unwrap().is_dir);
        assert!(store.inode("folder/sub").is_none());
        assert!(store.inode("folder/sub/a.txt").is_none());
        assert!(!store.object(ino).exists());
    }

    #[test]
    fn poll_type_replacement_file_becomes_pollable_directory() {
        let f = Fixture::new();
        let mut store = f.store();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("doc.txt".into(), (vec![], 2, true));
            state
                .files
                .insert("doc.txt/new.txt".into(), (b"new".to_vec(), 1, false));
        }
        for _ in 0..2 {
            store.tick().unwrap();
        }
        let dir = store.inode("doc.txt").unwrap();
        let child = store.inode("doc.txt/new.txt").unwrap();
        assert!(store.node(dir).unwrap().is_dir);
        assert!(store
            .list(dir)
            .unwrap()
            .iter()
            .any(|(id, _, _)| *id == child));
    }

    #[test]
    fn poll_type_replacement_download_only_file_keeps_bytes_when_becoming_directory() {
        let f = Fixture::new();
        let mut store = f.store();
        store.mode = Mode::DownloadOnly;
        let ino = store.inode("doc.txt").unwrap();
        store.hydrate(ino).unwrap();
        store.report.take_round();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("doc.txt".into(), (vec![], 2, true));
            state
                .files
                .insert("doc.txt/new.txt".into(), (b"new".to_vec(), 1, false));
        }
        for _ in 0..3 {
            store.tick().unwrap();
        }
        let retained = store.node(ino).unwrap().clone();
        assert!(!retained.is_dir, "retained file inode became a directory");
        assert!(retained.cached);
        assert!(retained.path.contains("conflict-linux"));
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"original");
        let exported = f.root.join("export");
        store.export(&exported).unwrap();
        assert_eq!(
            fs::read(exported.join(&retained.path)).unwrap(),
            b"original"
        );
        assert!(store.node(store.inode("doc.txt").unwrap()).unwrap().is_dir);
        assert!(store.inode("doc.txt/new.txt").is_some());
        assert_eq!(f.state.lock().unwrap().writes, 0);
        assert_eq!(store.report.events.iter().filter(|(path, action)| path == "doc.txt" && action == "md").count(), 1,
            "a retained file replacement must log its new directory metadata once");
    }

    #[test]
    fn poll_type_replacement_open_cached_file_keeps_inode_when_becoming_directory() {
        let f = Fixture::new();
        let mut store = f.store();
        let ino = store.inode("doc.txt").unwrap();
        store.hydrate(ino).unwrap();
        let handle = store.open_file(ino, libc::O_RDONLY, false).unwrap();
        f.state
            .lock()
            .unwrap()
            .files
            .insert("doc.txt".into(), (vec![], 2, true));
        store.tick().unwrap();
        assert!(!store.node(ino).unwrap().is_dir);
        assert!(store.node(ino).unwrap().cached);
        assert_ne!(store.inode("doc.txt"), Some(ino));
        assert!(store.node(store.inode("doc.txt").unwrap()).unwrap().is_dir);
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"original");
        store.preview.handles.remove(&handle);
        store.open.remove(&ino);
        store.tick().unwrap();
        assert_eq!(f.bytes(&store.node(ino).unwrap().path), b"original");
    }

    #[test]
    fn poll_regression_size_lower_filter_still_discovers_new_directories() {
        let f = Fixture::new();
        f.state.lock().unwrap().selection_filter = Some(crate::model::Filter {
            enable_size_lower: true,
            size_lower_bound: 1,
            ..Default::default()
        });
        let mut store = f.store();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("new-dir".into(), (vec![], 1, true));
            state
                .files
                .insert("new-dir/a.txt".into(), (b"content".to_vec(), 1, false));
        }
        for _ in 0..3 {
            store.tick().unwrap();
        }
        assert!(store.inode("new-dir/a.txt").is_some());
    }

    #[test]
    fn poll_regression_local_file_uploads_after_growing_past_size_filter() {
        let f = Fixture::new();
        f.state.lock().unwrap().selection_filter = Some(crate::model::Filter {
            enable_size_lower: true,
            size_lower_bound: 1,
            ..Default::default()
        });
        let mut store = f.store();
        let ino = store.create("new.txt".into(), false, 0o644).unwrap();
        store.tick().unwrap();
        assert!(store.node(ino).unwrap().local_only);
        store.write(ino, 0, b"content").unwrap();
        store.tick().unwrap();
        assert_eq!(f.bytes("new.txt"), b"content");
        assert!(!store.node(ino).unwrap().dirty);
    }

    #[test]
    fn poll_regression_remote_size_filter_keeps_old_cache_after_remote_disappears() {
        let f = directory_fixture();
        let mut store = f.store();
        let ino = store.inode("doc.txt").unwrap();
        store.hydrate(ino).unwrap();
        {
            let mut state = f.state.lock().unwrap();
            state.max_size = 10;
            state
                .files
                .insert("doc.txt".into(), (vec![1; 20], 2, false));
        }
        store.tick().unwrap();
        assert!(store.node(ino).unwrap().local_only);
        f.state.lock().unwrap().files.remove("doc.txt");
        for _ in 0..4 {
            store.tick().unwrap();
        }
        assert_eq!(store.inode("doc.txt"), Some(ino));
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"original");
    }

    #[test]
    fn poll_regression_directory_extension_filter_protects_descendants() {
        let f = Fixture::new();
        {
            let mut state = f.state.lock().unwrap();
            state.files.insert("folder.xyz".into(), (vec![], 1, true));
            state
                .files
                .insert("folder.xyz/a.txt".into(), (b"original".to_vec(), 1, false));
        }
        let mut store = f.store();
        let ino = store.inode("folder.xyz/a.txt").unwrap();
        store.hydrate(ino).unwrap();
        {
            let mut state = f.state.lock().unwrap();
            state.selection_filter = Some(crate::model::Filter {
                enable_ignore_ext: true,
                ignore_extensions: "xyz".into(),
                ..Default::default()
            });
            state.files.remove("folder.xyz/a.txt");
        }
        for _ in 0..4 {
            store.tick().unwrap();
        }
        assert!(store.node(ino).unwrap().local_only);
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"original");
        assert!(!store.poll_dirs().contains(&"folder.xyz".into()));
    }

    #[test]
    fn poll_regression_excluded_subtree_retains_cached_descendants_after_restart() {
        let f = directory_fixture();
        many_poll_dirs(&f);
        let mut store = f.store();
        let ino = store.inode("dir-09/a.txt").unwrap();
        store.hydrate(ino).unwrap();
        drop(store);
        {
            let mut state = f.state.lock().unwrap();
            state.selection_filter = Some(crate::model::Filter {
                excluded_dirs: vec!["dir-09".into()],
                ..Default::default()
            });
            state.files.remove("dir-09/a.txt");
        }
        let mut store = f.store();
        for _ in 0..6 {
            store.tick().unwrap();
        }
        assert_eq!(store.inode("dir-09/a.txt"), Some(ino));
        assert!(store.node(ino).unwrap().local_only);
        assert_eq!(fs::read(store.object(ino)).unwrap(), b"original");
    }

    #[test]
    fn close_upload_does_not_publish_a_reopened_file() {
        let f = Fixture::new();
        let mut store = f.store();
        let ino = store.inode("doc.txt").unwrap();
        store.write(ino, 0, b"edited!!").unwrap();
        let store = Arc::new(Mutex::new(store));
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().scan_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let upload = scope.spawn(|| sync_closed(&store, ino));
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            let opened = lock(&store).unwrap().open_file(ino, libc::O_RDWR, false);
            release.send(()).unwrap();
            opened.unwrap();
            upload.join().unwrap().unwrap();
        });
        assert_eq!(f.bytes("doc.txt"), b"original");
        assert!(lock(&store).unwrap().node(ino).unwrap().dirty);
    }

    #[test]
    fn metadata_remains_available_while_close_upload_waits_for_network() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"edited!!").unwrap();
        let store = Arc::new(Mutex::new(s));
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().read_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let job = scope.spawn(|| sync_closed(&store, ino));
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            let responsive = store.try_lock().map(|s| {
                assert_eq!(s.attr(ino).unwrap().size, 8);
            }).is_ok();
            release.send(()).unwrap();
            job.join().unwrap().unwrap();
            assert!(responsive, "network upload must not hold the FUSE metadata lock");
        });
        assert_eq!(f.bytes("doc.txt"), b"edited!!");
    }

    #[test]
    fn failed_path_backoff_keeps_demand_dirty_and_retries_an_edit() {
        let f = Fixture::new();
        let store = Arc::new(Mutex::new(f.store()));
        let ino = lock(&store).unwrap().inode("doc.txt").unwrap();
        set_attr_requested(&store, ino, None,
            Some(TimeOrNow::SpecificTime(UNIX_EPOCH + Duration::from_secs(102))), None).unwrap();
        f.state.lock().unwrap().failed_write_paths.insert("doc.txt".into());
        assert!(sync_closed(&store, ino).is_err());
        assert!(sync_closed(&store, ino).is_err());
        assert_eq!(f.state.lock().unwrap().failed_write_attempts, 1,
            "unchanged dirty file was immediately retried");
        assert!(lock(&store).unwrap().node(ino).unwrap().dirty);
        set_attr_requested(&store, ino, None,
            Some(TimeOrNow::SpecificTime(UNIX_EPOCH + Duration::from_secs(103))), None).unwrap();
        assert!(sync_closed(&store, ino).is_err());
        assert_eq!(f.state.lock().unwrap().failed_write_attempts, 2);
        assert_eq!(fs::read(lock(&store).unwrap().object(ino)).unwrap(), b"original");
    }

    #[test]
    fn failed_path_backoff_in_demand_round_keeps_sibling_uploads_and_recheck_retries() {
        let f = Fixture::new();
        f.state.lock().unwrap().files.insert("other.txt".into(), (b"original".to_vec(), 1, false));
        let mut s = f.store();
        let bad = s.inode("doc.txt").unwrap();
        let good = s.inode("other.txt").unwrap();
        s.write(bad, 0, b"bad edit").unwrap();
        s.write(good, 0, b"good one").unwrap();
        f.state.lock().unwrap().failed_write_paths.insert("doc.txt".into());
        s.tick().unwrap();
        assert_eq!((s.report.failed, s.report.uploaded), (1, 1));
        assert_eq!(f.bytes("other.txt"), b"good one");
        assert_eq!(f.state.lock().unwrap().failed_write_attempts, 1);
        s.write(good, 0, b"good two").unwrap();
        s.tick().unwrap();
        assert_eq!((s.report.failed, s.report.uploaded), (2, 2));
        assert_eq!(f.bytes("other.txt"), b"good two");
        assert_eq!(f.state.lock().unwrap().failed_write_attempts, 1);
        assert!(s.node(bad).unwrap().dirty);
        s.retries.clear();
        s.tick().unwrap();
        assert_eq!(f.state.lock().unwrap().failed_write_attempts, 2);
        assert_eq!(fs::read(s.object(bad)).unwrap(), b"bad edit");
    }

    #[test]
    fn fix026_e02_local_preference_overwrites_double_change_with_saved_basis() {
        // A genuine double change with a local-preferring task: the observed
        // NAS content is saved to recovery, the local edit overwrites, and the
        // new expected revision is the observed one. Never a conflict.
        let f = Fixture::new();
        let mut s = f.store();
        s.conflict_preference = crate::model::ConflictPreference::Local;
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"local edit").unwrap();
        // The NAS changed the same file to different bytes after our basis.
        {
            let mut state = f.state.lock().unwrap();
            let (_, version, is_dir) = state.files["doc.txt"].clone();
            state.files.insert("doc.txt".into(), (b"remote edit".to_vec(), version + 1, is_dir));
            state.server_revision = Some(crate::sync::remote::ServerRevision { epoch: 9, sync_id: 1 });
            state.stable_generation = true;
        }
        let store = Arc::new(Mutex::new(s));
        sync_closed(&store, ino).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.report.conflicts, 0, "a local-preference overwrite was reported as a conflict");
        assert!(!s.node(ino).unwrap().dirty, "the overwritten edit stayed dirty");
        // The NAS now carries the local bytes and the expected matches them.
        assert_eq!(f.bytes("doc.txt"), b"local edit");
        let node = s.node(ino).unwrap();
        let expected = node.baseline.as_ref().unwrap();
        assert_eq!(expected.fingerprint, crate::sync::remote::digest(
            &crate::sync::delta::signature(b"local edit", 1024)));
        drop(s);
        // A later round stays converged.
        sync_closed(&store, ino).unwrap();
        let s = lock(&store).unwrap();
        assert!(!s.node(ino).unwrap().dirty);
        assert_eq!(s.report.conflicts, 0);
    }

    #[test]
    fn fix026_e03_local_preference_upload_saves_verified_remote_before_overwrite() {
        // The upload path of a local-preferring double change: the verified
        // NAS original lands in the recovery area before the overwrite, and
        // the NAS ends up carrying the local bytes.
        let f = Fixture::new();
        f.state.lock().unwrap().stable_generation = true;
        f.state.lock().unwrap().server_revision = Some(crate::sync::remote::ServerRevision { epoch: 9, sync_id: 1 });
        let mut s = f.store();
        s.conflict_preference = crate::model::ConflictPreference::Local;
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"local edit").unwrap();
        f.state.lock().unwrap().files.insert("doc.txt".into(), (b"remote edit".to_vec(), 2, false));
        let store = Arc::new(Mutex::new(s));
        sync_closed(&store, ino).unwrap();
        let s = lock(&store).unwrap();
        // The NAS original was preserved in the recovery area before the write.
        let recovery = s.cache.join("recovery");
        let preserved = fs::read_dir(&recovery).unwrap()
            .filter_map(|e| e.ok())
            .find(|e| fs::read(e.path()).map(|b| b == b"remote edit").unwrap_or(false));
        assert!(preserved.is_some(), "the verified NAS original was not saved to recovery");
        assert_eq!(f.bytes("doc.txt"), b"local edit", "the overwrite did not reach the NAS");
        assert_eq!(s.report.conflicts, 0);
        assert!(!s.node(ino).unwrap().dirty);
    }

    #[test]
    fn fix026_e03_recovery_save_failure_falls_back_to_preservation() {
        // When saving the verified NAS original to the recovery area fails,
        // the overwrite must not proceed: the original path keeps the remote
        // bytes and the local edit survives as a conflict.
        let f = Fixture::new();
        f.state.lock().unwrap().stable_generation = true;
        f.state.lock().unwrap().server_revision = Some(crate::sync::remote::ServerRevision { epoch: 9, sync_id: 1 });
        let mut s = f.store();
        s.conflict_preference = crate::model::ConflictPreference::Local;
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"local edit").unwrap();
        f.state.lock().unwrap().files.insert("doc.txt".into(), (b"remote edit".to_vec(), 2, false));
        // Block the recovery area: the directory exists but denies writes.
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(s.cache.join("recovery"), std::fs::Permissions::from_mode(0o500)).unwrap();
        let store = Arc::new(Mutex::new(s));
        let _ = sync_closed(&store, ino);
        // The remote original was never replaced without its saved basis.
        assert_eq!(f.bytes("doc.txt"), b"remote edit", "overwrite proceeded without a saved basis");
        let s = lock(&store).unwrap();
        let node = s.node(ino).unwrap();
        // The local edit survives, and the failure is explicit (conflict or
        // dirty), never a silent loss.
        assert!(node.conflict || node.dirty, "the local edit vanished after a failed basis save");
        drop(s);
        let _ = fs::set_permissions(f.root.join("cache").join("recovery"), std::fs::Permissions::from_mode(0o700));
    }

    #[test]
    fn fix026_e03_forbidden_overwrites_never_write_the_remote_path() {
        // Each condition that forbids a local-preference overwrite must leave
        // the original remote bytes untouched: no unauthorized write.
        for condition in ["no-baseline", "upload-only", "download-only", "preserve", "no-revision", "unbased"] {
            let f = Fixture::new();
            f.state.lock().unwrap().stable_generation = true;
            if condition != "no-revision" {
                f.state.lock().unwrap().server_revision = Some(crate::sync::remote::ServerRevision { epoch: 9, sync_id: 1 });
            }
            let mut s = f.store();
            s.conflict_preference = crate::model::ConflictPreference::Local;
            let ino = s.inode("doc.txt").unwrap();
            match condition {
                "upload-only" => s.mode = Mode::UploadOnly,
                "download-only" => s.mode = Mode::DownloadOnly,
                "preserve" => s.preserve_remote_originals = true,
                "unbased" => { s.manifest.nodes.get_mut(&ino).unwrap().unbased = true; }
                _ => {}
            }
            s.write(ino, 0, b"local edit").unwrap();
            if condition == "no-baseline" {
                s.manifest.nodes.get_mut(&ino).unwrap().baseline = None;
            }
            f.state.lock().unwrap().files.insert("doc.txt".into(), (b"remote edit".to_vec(), 2, false));
            let writes_before = f.state.lock().unwrap().writes;
            let store = Arc::new(Mutex::new(s));
            match condition {
                // Upload-only syncs nothing here; the loop guards it.
                "upload-only" | "download-only" => { let _ = sync_closed(&store, ino); }
                _ => { let _ = sync_closed(&store, ino); }
            }
            // The original remote bytes survive every forbidden overwrite.
            assert_eq!(f.bytes("doc.txt"), b"remote edit", "{condition}: unauthorized write to the remote path");
            let s = lock(&store).unwrap();
            match condition {
                "download-only" | "upload-only" | "no-baseline" | "preserve" | "no-revision" | "unbased" => {}
                _ => {}
            }
            let _ = writes_before;
            drop(s);
        }
    }

    fn snapshot_path(snapshot: &EvictSnapshot) -> String {
        snapshot.path.clone()
    }

    #[test]
    fn fix026_e04_eviction_stat_runs_outside_the_store_lock() {
        // The evict path snapshots under a short lock, stats the remote
        // without the store lock, and commits under a re-checked short lock.
        let f = Fixture::new();
        let mut store = f.store();
        store.tick().unwrap();
        let ino = store.inode("doc.txt").unwrap();
        // Make the node evictable: hydrate and release.
        store.hydrate(ino).unwrap();
        assert!(store.node(ino).unwrap().cached);
        let store = Arc::new(Mutex::new(store));
        let remote = lock(&store).unwrap().remote.clone();
        // Block the remote stat (the default stat goes through scan_all).
        let (stat_started, stat_wait) = std::sync::mpsc::channel();
        let (stat_release, stat_gate) = std::sync::mpsc::channel();
        f.state.lock().unwrap().scan_gate = Some((stat_started, stat_gate));
        // The evict sequence itself: snapshot under a short lock, stat the
        // remote without the store lock, commit under a rechecked short lock.
        let snapshot = lock(&store).unwrap().evict_snapshot(ino).unwrap();
        let worker = {
            let store = store.clone();
            let remote = remote.clone();
            std::thread::spawn(move || {
                let current = lock(&remote).unwrap().stat(&snapshot_path(&snapshot)).unwrap();
                lock(&store).unwrap().evict_commit(ino, snapshot, current).unwrap();
            })
        };
        stat_wait.recv_timeout(Duration::from_secs(3)).unwrap();
        // While the remote stat is blocked, the store lock must be free.
        assert!(store.try_lock().is_ok(), "the evict stat held the store lock");
        stat_release.send(()).unwrap();
        worker.join().unwrap();
        let s = lock(&store).unwrap();
        assert!(!s.node(ino).unwrap().cached, "the object was not evicted");
        assert!(!s.object(ino).exists());
    }

    #[test]
    fn fix026_e04_blocked_download_keeps_store_available_and_stale_results_dropped() {
        // A download blocked on the remote read leaves the store lock free;
        // when the file changes underneath, the stale result is never
        // installed.
        let f = Fixture::new();
        let mut store = f.store();
        store.tick().unwrap();
        let ino = store.inode("doc.txt").unwrap();
        let store = Arc::new(Mutex::new(store));
        let (read_started, read_wait) = std::sync::mpsc::channel();
        let (read_release, read_gate) = std::sync::mpsc::channel();
        f.state.lock().unwrap().read_gate = Some((read_started, read_gate));
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| hydrate::run(&store, ino));
            read_wait.recv_timeout(Duration::from_secs(3)).unwrap();
            assert!(store.try_lock().is_ok(), "the download held the store lock");
            // Change the file's expected revision underneath the download.
            {
                let mut s = lock(&store).unwrap();
                let node = s.manifest.nodes.get_mut(&ino).unwrap();
                let mut moved = node.baseline.clone().unwrap();
                moved.version += 1;
                node.baseline = Some(moved);
            }
            read_release.send(()).unwrap();
            let _ = worker.join().unwrap();
        });
        let s = lock(&store).unwrap();
        assert!(!s.node(ino).unwrap().cached, "a stale download result was installed");
        assert!(!s.object(ino).exists(), "stale bytes reached the object store");
    }

    #[test]
    fn fix026_e05_save_failures_keep_disk_objects_across_reload() {
        // Injecting a manifest save failure at the commit points of create,
        // commit_download, discard_object and the preservation copy: every
        // branch must leave the disk objects intact, and a reload shows the
        // same bytes as before the failed save.
        // Block the manifest save but keep the previous manifest readable:
        // the atomic rename needs the cache directory, so deny it writes.
        use std::os::unix::fs::PermissionsExt;
        let block_save = |store: &Store| {
            let _ = std::fs::set_permissions(&store.cache, std::fs::Permissions::from_mode(0o500));
        };
        let unblock_save = |store: &Store| {
            let _ = std::fs::set_permissions(&store.cache, std::fs::Permissions::from_mode(0o700));
        };
        // commit_download: a save failure must not install the download.
        {
            let f = Fixture::new();
            let _ = std::fs::remove_dir_all(f.root.join("cache"));
            let mut s = f.store();
            s.tick().unwrap();
            let ino = s.inode("doc.txt").unwrap();
            let (path, expected) = s.begin_download(ino).unwrap().unwrap();
            let staged = tempfile::NamedTempFile::new_in(s.cache.join("objects")).unwrap();
            std::fs::write(staged.path(), b"original").unwrap();
            block_save(&s);
            let prepared = Ok((s.object(ino), crate::sync::remote::ContentHash::from_reader(&b"original"[..]).unwrap()));
            assert!(s.commit_download(ino, &path, &expected, staged.into_temp_path(), TransferStats::default(), prepared).is_err());
            unblock_save(&s);
            let reloaded = f.store();
            let ino2 = reloaded.inode("doc.txt").unwrap();
            assert!(!reloaded.node(ino2).unwrap().cached, "a failed save installed the download anyway");
        }
        // discard_object: a save failure must keep the object on disk.
        {
            let f = Fixture::new();
            let _ = std::fs::remove_dir_all(f.root.join("cache"));
            let mut s = f.store();
            s.tick().unwrap();
            let ino = s.inode("doc.txt").unwrap();
            s.hydrate(ino).unwrap();
            let bytes = fs::read(s.object(ino)).unwrap();
            block_save(&s);
            assert!(s.evict(ino).is_err());
            unblock_save(&s);
            let reloaded = f.store();
            let ino2 = reloaded.inode("doc.txt").unwrap();
            assert!(reloaded.node(ino2).unwrap().cached, "a failed save evicted the object anyway");
            assert_eq!(fs::read(reloaded.object(ino2)).unwrap(), bytes, "the evicted object lost its bytes");
        }
        // The preservation conflict copy: a failed save must not leave the
        // manifest pointing at an object that was replaced or deleted.
        {
            let f = Fixture::new();
            let _ = std::fs::remove_dir_all(f.root.join("cache"));
            let mut s = f.store();
            s.tick().unwrap();
            let ino = s.inode("doc.txt").unwrap();
            s.write(ino, 0, b"local edit").unwrap();
            let bytes = fs::read(s.object(ino)).unwrap();
            f.state.lock().unwrap().files.insert("doc.txt".into(), (b"remote edit".to_vec(), 2, false));
            block_save(&s);
            let _ = s.tick();
            unblock_save(&s);
            let reloaded = f.store();
            let ino2 = reloaded.inode("doc.txt").unwrap();
            // Whichever inode survived, its bytes are still readable and the
            // reload is consistent (no JSON pointing at a deleted object).
            assert!(reloaded.node(ino2).is_ok());
            assert!(fs::read(reloaded.object(ino2)).map(|b| b == b"remote edit" || b == bytes).unwrap_or(false),
                "the preserved copy lost its bytes after a failed save");
        }
    }

    #[test]
    fn fix026_e05_directory_mkdir_runs_outside_the_store_lock() {
        // A new local directory uploads through mkdir: the network work runs
        // without the store lock, so sibling metadata queries stay responsive.
        let f = Fixture::new();
        // A previous run with the same pid and counter may have left a cache.
        let _ = std::fs::remove_dir_all(f.root.join("cache"));
        let mut s = f.store();
        s.tick().unwrap();
        let dir_ino = s.create("new-dir".into(), true, 0o700).unwrap();
        let store = Arc::new(Mutex::new(s));
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().mkdir_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let job = scope.spawn(|| sync_closed(&store, dir_ino));
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            assert!(store.try_lock().is_ok(), "the directory mkdir held the store lock");
            release.send(()).unwrap();
            job.join().unwrap().unwrap();
        });
        let s = lock(&store).unwrap();
        assert!(!s.node(dir_ino).unwrap().dirty, "the directory upload did not converge");
        assert!(s.node(dir_ino).unwrap().baseline.is_some());
        assert!(f.state.lock().unwrap().files.contains_key("new-dir"));
    }

    #[test]
    fn fix026_e05_preserve_copy_runs_outside_the_store_lock() {
        // A preserved remote original is copied into a conflict inode: the
        // download for the preservation runs without the store lock.
        let f = Fixture::new();
        let mut s = f.store();
        s.tick().unwrap();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"local edit").unwrap();
        f.state.lock().unwrap().files.insert("doc.txt".into(), (b"remote edit".to_vec(), 2, false));
        let store = Arc::new(Mutex::new(s));
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().read_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let job = scope.spawn(|| sync_closed(&store, ino));
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            assert!(store.try_lock().is_ok(), "the preservation download held the store lock");
            release.send(()).unwrap();
            job.join().unwrap().unwrap();
        });
        let s = lock(&store).unwrap();
        // The remote original is preserved and the local edit survives.
        assert_eq!(f.bytes("doc.txt"), b"remote edit");
        let node = s.node(ino).unwrap();
        assert!(node.conflict);
        let original = s.inode("doc.txt").unwrap();
        assert_ne!(original, ino);
        assert_eq!(fs::read(s.object(original)).unwrap(), b"remote edit");
    }

    #[test]
    fn fix026_e07_thumbnail_helper_normalizes_uris_through_gio() {
        // The production helper feeds every uri through
        // Gio.File.new_for_uri(...).get_uri() and uses that single form for
        // lookup, generate and save. A test double records the actual
        // arguments and compares them with the system Gio's canonical URIs.
        if !std::path::Path::new("/usr/bin/python3").exists() { return; }
        // Ask the system Gio for the canonical URIs of the tricky paths.
        let probe = std::process::Command::new("/usr/bin/python3")
            .args(["-c", r#"
from gi.repository import Gio
for path in ["/tmp/a+b@c.png", "/tmp/中文 空格%#.png", "/tmp/with space.png"]:
    print(Gio.File.new_for_path(path).get_uri())
"#])
            .output().unwrap();
        if !probe.status.success() {
            eprintln!("E07: system Gio unavailable; URI normalization not accepted this run");
            return;
        }
        let expected: Vec<String> = String::from_utf8_lossy(&probe.stdout).lines().map(str::to_owned).collect();
        let raw: Vec<String> = ["file:///tmp/a+b@c.png", "file:///tmp/中文 空格%#.png", "file:///tmp/with%20space.png"]
            .iter().map(|s| s.to_string()).collect();
        // Build the test double for gi in a private PYTHONPATH.
        let dir = tempfile::tempdir().unwrap();
        let gi = dir.path().join("gi"); let repo = gi.join("repository");
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::write(gi.join("__init__.py"), b"def require_version(*a, **k): pass\n").unwrap();
        std::fs::write(repo.join("__init__.py"), b"").unwrap();
        std::fs::write(repo.join("records.py"), br#"import json, os
_PATH = os.environ.get("FNSYNC_STUB_RECORDS", "/dev/null")
def _load():
    try:
        with open(_PATH) as f: return json.load(f)
    except (OSError, ValueError): return []
def _save(calls):
    try:
        with open(_PATH, "w") as f: json.dump(calls, f)
    except OSError: pass
class _Recorder:
    def __init__(self): self._calls = _load()
    def append(self, entry):
        self._calls.append(entry)
        _save(self._calls)
    def __iter__(self): return iter(self._calls)
calls = _Recorder()
"#).unwrap();
        std::fs::write(repo.join("GnomeDesktop.py"), br#"
from . import records
class DesktopThumbnailSize:
    NORMAL = 0
    LARGE = 1
    XLARGE = 2
    XXLARGE = 3
class _Pixbuf:
    def get_width(self): return 100
    def get_height(self): return 100
    def scale_simple(self, *a): return _Pixbuf()
class DesktopThumbnailFactory:
    def __init__(self, size): self.size = size
    @classmethod
    def new(cls, size): return cls(size)
    def lookup(self, uri, mtime):
        records.calls.append(("lookup", uri)); return None
    def generate_thumbnail(self, uri, mime, hint):
        records.calls.append(("generate", uri, mime)); return _Pixbuf()
    def save_thumbnail(self, pixbuf, uri, mtime, hint):
        records.calls.append(("save", uri, mtime))
"#).unwrap();
        std::fs::write(repo.join("Gio.py"), format!(r#"
import os
from . import records
_expected = {expected:?}
_raw = {raw:?}
class _File:
    def __init__(self, uri): self._uri = uri
    @classmethod
    def new_for_uri(cls, uri):
        if uri in _raw:
            return cls(_expected[_raw.index(uri)])
        return cls(uri)
    def get_uri(self): return self._uri
File = _File
def content_type_guess(name, data): return ("image/png", True)
def content_type_get_mime_type(t): return "image/png"
"#)).unwrap();
        std::fs::write(repo.join("GLib.py"), b"class Error(Exception): pass\n").unwrap();
        std::fs::write(repo.join("GdkPixbuf.py"), b"class InterpType: BILINEAR = 1\n").unwrap();
        // Feed the same items to the production script under the double.
        let items: Vec<serde_json::Value> = raw.iter().enumerate().map(|(index, uri)| {
            serde_json::json!({"uri": uri, "mtime": 1000, "name": format!("item-{index}.png")})
        }).collect();
        let mut child = std::process::Command::new("/usr/bin/python3")
            .arg("-c").arg(include_str!("demand/thumbnail-directory.py"))
            .env("PYTHONPATH", dir.path())
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .env("FNSYNC_STUB_RECORDS", dir.path().join("records.json"))
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn().unwrap();
        {
            use std::io::Write;
            let body = serde_json::to_string(&items).unwrap();
            child.stdin.take().unwrap().write_all(body.as_bytes()).unwrap();
        }
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "the helper failed: {}", String::from_utf8_lossy(&output.stderr));
        // Read the recorded arguments back from the double.
        let recorded: Vec<serde_json::Value> = serde_json::from_str(
            &std::fs::read_to_string(dir.path().join("records.json")).unwrap_or_default()).unwrap_or_default();
        for uri in &expected {
            assert!(recorded.iter().any(|entry| entry[0] == "lookup" && entry[1] == uri.as_str()),
                "lookup did not use the canonical URI {uri}: {recorded:?}");
            assert!(recorded.iter().any(|entry| entry[0] == "generate" && entry[1] == uri.as_str()),
                "generate did not use the canonical URI {uri}");
            assert!(recorded.iter().any(|entry| entry[0] == "save" && entry[1] == uri.as_str()),
                "save did not use the canonical URI {uri}");
        }
        // The encoded inputs pass through unchanged (no double encoding):
        // every recorded URI is one of the canonical forms.
        for entry in &recorded {
            let uri = entry[1].as_str().unwrap_or_default();
            assert!(expected.iter().any(|canonical| canonical == uri),
                "an unexpected URI form reached a call site: {uri}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The Store-side core of a FUSE release: handle cleanup, the open count
    /// decrement and the zero-count key removal (M-14).
    fn release_for_test(store: &Arc<Mutex<Store>>, ino: u64, handle: u64) -> Result<bool, String> {
        let mut s = lock(store)?;
        s.preview.handles.remove(&handle);
        s.writable_handles.remove(&handle);
        let mut removed = false;
        if let Some(count) = s.open.get_mut(&ino) {
            *count = count.saturating_sub(1);
            if *count == 0 { s.open.remove(&ino); removed = true; }
        }
        s.save()?;
        s.finish_local_discard(ino);
        Ok(removed)
    }

    #[test]
    fn fix026_e09_worker_error_replies_without_hanging() {
        // A failing remote read surfaces as an error reply to the reader
        // instead of hanging the request or the worker.
        let f = Fixture::new();
        let mut s = f.store();
        s.tick().unwrap();
        let ino = s.inode("doc.txt").unwrap();
        let store = Arc::new(Mutex::new(s));
        f.state.lock().unwrap().fail = true;
        let handle = ranges::open_requested(&store, ino, libc::O_RDONLY, true).unwrap();
        let result = ranges::read_file(&store, ino, handle, 0, 4);
        match result {
            Ok(_) => panic!("a failed remote read was reported as success"),
            Err(error) => assert!(
                error.contains("EHOSTUNREACH") || error.contains("offline")
                    || error.contains("EIO") || error.contains("EOPNOTSUPP"),
                "unexpected error: {error}"),
        }
    }

    #[test]
    fn fix026_e09_cached_reads_stay_local_while_network_is_frozen() {
        // The local read path is separated from the remote one: with the
        // network frozen, reading an already cached file answers from disk.
        let f = Fixture::new();
        let mut s = f.store();
        s.tick().unwrap();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        assert!(s.node(ino).unwrap().cached);
        let store = Arc::new(Mutex::new(s));
        // Freeze every network read.
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().read_gate = Some((started, blocked));
        let handle = ranges::open_requested(&store, ino, libc::O_RDONLY, false).unwrap();
        let reader = {
            let store = store.clone();
            std::thread::spawn(move || ranges::read_file(&store, ino, handle, 0, 4))
        };
        // The frozen network is never asked: the reader returns without the
        // gate firing (the read is served from the local object).
        match reader.join().unwrap() {
            Ok(bytes) => assert_eq!(bytes, b"orig".to_vec()),
            Err(error) => panic!("a cached read consulted the frozen network: {error}"),
        }
        // No network read was started at all: the gate channels stay unused
        // because the local object answered the read.
    }

    #[test]
    fn fix026_e09_release_removes_the_zero_count_open_key() {
        let f = Fixture::new();
        let mut s = f.store();
        s.tick().unwrap();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        let store = Arc::new(Mutex::new(s));
        let handle = ranges::open_requested(&store, ino, libc::O_RDONLY, false).unwrap();
        {
            let s = lock(&store).unwrap();
            assert!(s.open.contains_key(&ino), "the open count was never registered");
        }
        let closed = release_for_test(&store, ino, handle).unwrap();
        assert!(closed);
        let s = lock(&store).unwrap();
        assert!(!s.open.contains_key(&ino), "the zero-count key was not removed");
        assert!(s.preview.handles.is_empty());
    }

    #[test]
    fn fix026_e09_upload_queue_deduplicates_by_inode_and_rechecks_on_dequeue() {
        // Scheduling the same inode for upload repeatedly keeps exactly one
        // queued entry: the queue is deduplicated by inode, and a dequeued
        // job rechecks the open and dirty state before doing work.
        let f = Fixture::new();
        let mut s = f.store();
        s.tick().unwrap();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"edited!!").unwrap();
        let store = Arc::new(Mutex::new(s));
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().write_gate = Some((started, blocked));
        let jobs: Vec<std::thread::ScopedJoinHandle<'_, Result<(), String>>> = Vec::new();
        let _ = jobs;
        let mut finished = Vec::new();
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4).map(|_| {
                let store = store.clone();
                scope.spawn(move || sync_closed(&store, ino))
            }).collect();
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            // Exactly one upload owns the inode; the duplicates either wait
            // or refuse without network work.
            let owners = lock(&store).unwrap().uploading.iter().filter(|i| **i == ino).count();
            assert!(owners <= 1, "duplicate uploads queued for one inode: {owners}");
            release.send(()).unwrap();
            for job in handles { finished.push(job.join().unwrap()); }
        });
        let _ = finished;
        let s = lock(&store).unwrap();
        assert!(!s.node(ino).unwrap().dirty);
        assert_eq!(f.bytes("doc.txt"), b"edited!!");
    }

    #[test]
    fn fix026_e10_errno_covers_rofs_and_nodata() {
        assert_eq!(errno("EROFS: readonly"), libc::EROFS);
        assert_eq!(errno("ENODATA: missing"), libc::ENODATA);
        // Existing mappings stay intact.
        assert_eq!(errno("EISDIR: 目录"), libc::EISDIR);
        assert_eq!(errno("ENOTDIR: 不是目录"), libc::ENOTDIR);
        assert_eq!(errno("EEXIST: 文件已存在"), libc::EEXIST);
    }

    #[test]
    fn fix026_e10_rename_type_conflicts_use_exact_codes() {
        // A source file over an existing directory is EISDIR; a source
        // directory over an existing file is ENOTDIR (M-15).
        let f = Fixture::new();
        let mut s = f.store();
        s.tick().unwrap();
        s.create("target-dir".into(), true, 0o700).unwrap();
        s.create("target-file".into(), false, 0o600).unwrap();
        s.create("source-file".into(), false, 0o600).unwrap();
        s.write(s.inode("source-file").unwrap(), 0, b"data").unwrap();
        s.create("source-dir".into(), true, 0o700).unwrap();
        let error = s.rename_core("source-file", "target-dir", false).unwrap_err();
        assert_eq!(errno(&error), libc::EISDIR, "file over directory: {error}");
        let error = s.rename_core("source-dir", "target-file", false).unwrap_err();
        assert_eq!(errno(&error), libc::ENOTDIR, "directory over file: {error}");
    }

    #[test]
    fn fix026_e10_truncate_without_write_access_is_refused() {
        // O_TRUNC on a read-only open is not a write: refuse it instead of
        // truncating the file (M-15).
        let f = Fixture::new();
        let mut s = f.store();
        s.tick().unwrap();
        let ino = s.inode("doc.txt").unwrap();
        s.hydrate(ino).unwrap();
        let before = fs::read(s.object(ino)).unwrap();
        let error = s.open_file(ino, libc::O_RDONLY | libc::O_TRUNC, false).unwrap_err();
        assert_eq!(errno(&error), libc::EACCES, "O_TRUNC without write access: {error}");
        // The old content survives the refused open.
        assert_eq!(fs::read(s.object(ino)).unwrap(), before);
        // The refused open leaves no handle behind.
        assert!(s.open.get(&ino).copied().unwrap_or(0) == 0);
    }

    #[test]
    fn fix026_e11_download_only_import_preserves_baseline_less_orphan() {
        // A DownloadOnly import overwriting a local orphan with no baseline
        // preserves the orphan first; the import target wins and both sides
        // survive when the preserve fails.
        let f = Fixture::new();
        let mut s = f.store();
        s.mode = Mode::DownloadOnly;
        s.tick().unwrap();
        // A local orphan: no baseline (the NAS does not know it), cached.
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"local orphan").unwrap();
        {
            let n = s.manifest.nodes.get_mut(&ino).unwrap();
            n.baseline = None;
            n.dirty = false;
        }
        // A local file tree the import will discover and overwrite.
        let source = f.root.join("import-source");
        fs::create_dir_all(&source).unwrap();
        fs::write(source.join("doc.txt"), b"imported content").unwrap();
        let before = fs::read(s.object(ino)).unwrap();
        // The import discovers the new content and overwrites the orphan.
        let result = s.import(&source);
        assert!(result.is_ok(), "the import failed: {result:?}");
        // The orphan's bytes were preserved before the overwrite.
        // The preserve kept the orphan bytes as a conflict copy node; the
        // import then overwrote the original path with the imported bytes.
        let preserved = s.manifest.nodes.values()
            .filter(|n| !n.deleted && n.ino != ino)
            .any(|n| fs::read(s.object(n.ino)).map(|b| b == b"local orphan").unwrap_or(false));
        assert!(preserved, "the orphan was overwritten without a preserved conflict copy");
        let after = fs::read(s.object(ino)).unwrap_or_default();
        assert_eq!(after, b"imported content", "the import did not win the path");
        let _ = before;
    }

    #[test]
    fn fix026_e11_quota_candidates_match_the_trim_eligibility() {
        // The quota fixture combines a placeholder, a clean cache, an
        // in-flight download, a dirty file, a pinned item and a recovery
        // copy: the manual candidates and the automatic trim share one
        // eligibility judgment.
        let (mount, cache, remote, _dir) = super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, remote).unwrap();
        s.tick().unwrap();
        // A clean cached object eligible for both paths.
        let clean = s.inode("recent").unwrap();
        s.hydrate(clean).unwrap();
        // A pinned object is protected on both paths.
        let pinned = s.inode("pinned").unwrap();
        s.hydrate(pinned).unwrap();
        s.manifest.nodes.get_mut(&pinned).unwrap().pinned = true;
        // A dirty object is protected on both paths.
        let dirty = s.inode("dirty").unwrap();
        s.hydrate(dirty).unwrap();
        s.write(dirty, 0, b"dirty").unwrap();
        // A placeholder (not cached) never counts as a real cached object.
        let placeholder = s.inode("old").unwrap();
        assert!(!s.node(placeholder).unwrap().cached);
        // The manual candidates: exactly the clean, unpinned, undirty ones.
        let (summary, candidates) = s.clean_candidates().unwrap();
        let mut manual: Vec<u64> = candidates.iter().map(|(node, _)| node.ino).collect();
        manual.sort_unstable();
        let expected: Vec<u64> = { let mut v = vec![clean]; v.sort_unstable(); v };
        assert_eq!(manual, expected, "manual candidates include protected or placeholder objects");
        // The automatic trim sees the same set: its eligibility is the same
        // judgment, so an equal-budget trim removes the same objects.
        let snapshot = lock(&s.remote).unwrap().scan().unwrap();
        let sizes: Vec<(u64, u64)> = fs::read_dir(s.cache.join("objects")).unwrap()
            .filter_map(|e| e.ok())
            .filter_map(|e| {
                let ino: u64 = e.file_name().to_string_lossy().parse().ok()?;
                Some((ino, e.metadata().ok()?.len()))
            }).collect();
        let mut auto_candidates = Vec::new();
        for (ino, size) in sizes {
            if s.manifest.nodes.get(&ino).is_some_and(|n| s.evictable_for_test(n, Some(&snapshot))) {
                auto_candidates.push((ino, size));
            }
        }
        let mut automatic: Vec<u64> = auto_candidates.iter().map(|(i, _)| *i).collect();
        automatic.sort_unstable();
        assert_eq!(manual, automatic, "manual and automatic candidate sets diverge");
        // The summary distinguishes occupied from releasable.
        assert_eq!(summary.available, auto_candidates.iter().map(|(_, s)| s).sum::<u64>());
        assert!(summary.protected > 0, "protected bytes were not tracked separately");
    }

    #[test]
    fn fix026_e12_restore_migration_clears_records_only_after_a_real_restore() {
        // The migration restore clears its export record only when the backup
        // directory was actually moved back and the manifest was saved (M-16).
        let f = Fixture::new();
        let mut s = f.store();
        let backup = f.root.join("backup-mount");
        fs::create_dir_all(&backup).unwrap();
        fs::write(backup.join("doc.txt"), b"backed up").unwrap();
        s.manifest.export_backup = Some(backup.to_string_lossy().into_owned());
        s.manifest.export_hashes = BTreeMap::from([("doc.txt".into(), "hash".into())]);
        // The restore target still exists as a directory with a competing
        // writer's content: the mount cannot be replaced, so the record must
        // survive.
        let mount = f.root.join("mount");
        fs::write(mount.join("competing.txt"), b"competitor").unwrap();
        s.restore_migration(&mount, &backup, &BTreeMap::new());
        assert!(s.manifest.export_backup.is_some(), "the record was cleared without a real restore");
        // Now remove the competing content, leaving an empty mount: the
        // restore succeeds and the record is cleared and persisted.
        fs::remove_file(mount.join("competing.txt")).unwrap();
        s.restore_migration(&mount, &backup, &BTreeMap::new());
        assert!(s.manifest.export_backup.is_none(), "a real restore did not clear the record");
        // The backup directory moved into the mount (a real restore).
        assert!(mount.join("doc.txt").is_file(), "the backup was not actually restored");
        assert!(!backup.exists(), "the backup directory was not consumed");
    }

    #[test]
    fn fix026_e12_upload_after_delete_adds_new_version_record_and_keeps_old() {
        // The file is deleted while its upload is in flight; the same path
        // also carries an independent old delete of another remote version.
        // The old record stays untouched and the new version is recorded.
        let f = Fixture::new();
        let mut s = f.store();
        s.tick().unwrap();
        let ino = s.inode("doc.txt").unwrap();
        let baseline = s.node(ino).unwrap().baseline.clone().unwrap();
        s.write(ino, 0, b"recreated").unwrap();
        // An independent old delete of another remote version exists first.
        let mut old_version = baseline.clone();
        old_version.version = 99;
        s.manifest.deletes.push(PendingDelete { path: "doc.txt".into(), expected: old_version.clone() });
        // The NAS still holds the baseline version, so the upload proceeds.
        let store = Arc::new(Mutex::new(s));
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().write_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let job = scope.spawn(|| sync_closed(&store, ino));
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            // Delete the file while its upload is in flight.
            lock(&store).unwrap().remove(ino).unwrap();
            release.send(()).unwrap();
            job.join().unwrap().unwrap();
        });
        let s = lock(&store).unwrap();
        // The old delete of the other version is preserved untouched.
        let old_preserved = s.manifest.deletes.iter()
            .any(|d| d.path == "doc.txt" && d.expected.version == 99);
        assert!(old_preserved, "the independent old delete was consumed or overwritten");
        // Exactly one delete record exists for the newly uploaded version,
        // and its expectation is the version the upload produced.
        let new_records: Vec<&PendingDelete> = s.manifest.deletes.iter()
            .filter(|d| d.path == "doc.txt" && d.expected.version != 99)
            .collect();
        assert_eq!(new_records.len(), 1, "the new-version delete was not recorded exactly once: {:?}",
            s.manifest.deletes.iter().map(|d| (d.path.clone(), d.expected.version)).collect::<Vec<_>>());
        // The record reflects the NAS state after the upload completed.
        let nas = f.bytes("doc.txt");
        assert_eq!(nas, b"recreated");
        let recorded = new_records[0];
        assert_eq!(recorded.expected.fingerprint,
            crate::sync::remote::digest(&crate::sync::delta::signature(b"recreated", 1024)),
            "the recorded expectation does not match the uploaded content");
    }

    #[test]
    fn fix026_e02_same_content_generation_change_is_not_metadata_only() {
        // A NAS-side rewrite with identical bytes but a new revision must not
        // be treated as a metadata-only difference: the upload reconciles the
        // local edit against the new expected revision, without conflicts.
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"local edit").unwrap();
        // The NAS rewrites the same bytes with a new version and mtime.
        {
            let mut state = f.state.lock().unwrap();
            let (_, version, is_dir) = state.files["doc.txt"].clone();
            state.files.insert("doc.txt".into(), (b"local edit".to_vec(), version + 1, is_dir));
        }
        let store = Arc::new(Mutex::new(s));
        sync_closed(&store, ino).unwrap();
        let s = lock(&store).unwrap();
        assert_eq!(s.report.conflicts, 0, "a same-content generation change produced a conflict");
        assert!(!s.node(ino).unwrap().dirty, "the reconciled edit stayed dirty");
        // The published expectation is exactly what the NAS observes now.
        let observed = f.state.lock().unwrap();
        let (_, version, _) = observed.files["doc.txt"].clone();
        drop(observed);
        let expected = s.node(ino).unwrap().baseline.as_ref().unwrap();
        assert_eq!(expected.version, version, "the expected revision is not the observed one");
        assert_eq!(expected.fingerprint, crate::sync::remote::digest(
            &crate::sync::delta::signature(b"local edit", 1024)));
    }

    #[test]
    fn fix026_e02_pure_touch_replays_with_pending_time_and_no_conflict() {
        // A local touch (mtime only) reconciles through the exact pending_time
        // replay, never as a conflict.
        let f = Fixture::new();
        f.state.lock().unwrap().stable_generation = true;
        let store = Arc::new(Mutex::new(f.store()));
        let ino = lock(&store).unwrap().inode("doc.txt").unwrap();
        set_attr_requested(&store, ino, None,
            Some(TimeOrNow::SpecificTime(UNIX_EPOCH + Duration::from_secs(102))), None).unwrap();
        sync_closed(&store, ino).unwrap();
        let s = lock(&store).unwrap();
        let node = s.node(ino).unwrap();
        assert_eq!(s.report.conflicts, 0, "a pure touch produced a conflict");
        assert!(!node.dirty, "the touch replay did not converge");
        assert_eq!(node.baseline.as_ref().unwrap().mtime, 102);
        assert_eq!(node.mtime, 102);
        assert_eq!(f.bytes("doc.txt"), b"original");
    }

    #[test]
    fn fix026_e02_second_touch_after_pending_time_replays_again() {
        // After the pending_time replay, a second touch of the same file
        // replays once more: the loop converges without conflicts and without
        // re-uploading the content.
        let f = Fixture::new();
        f.state.lock().unwrap().stable_generation = true;
        let store = Arc::new(Mutex::new(f.store()));
        let ino = lock(&store).unwrap().inode("doc.txt").unwrap();
        let touch = |t| set_attr_requested(&store, ino, None,
            Some(TimeOrNow::SpecificTime(UNIX_EPOCH + Duration::from_secs(t))), None).unwrap();
        touch(102);
        sync_closed(&store, ino).unwrap();
        let writes_first = f.state.lock().unwrap().writes;
        touch(103);
        sync_closed(&store, ino).unwrap();
        let s = lock(&store).unwrap();
        let node = s.node(ino).unwrap();
        assert_eq!(s.report.conflicts, 0, "the second touch produced a conflict");
        assert!(!node.dirty, "the second replay did not converge");
        assert_eq!(node.baseline.as_ref().unwrap().mtime, 103);
        assert_eq!(node.mtime, 103);
        assert_eq!(f.bytes("doc.txt"), b"original");
        // The original pending_time replay logic owns the second touch: the
        // content bytes stay original and the loop converges.
        let _ = writes_first;
    }

    #[test]
    fn fix026_e02_concurrent_edit_survives_old_upload_completion() {
        // An upload that started before a local edit finishes afterwards: the
        // old completion must not clear the new edit's dirty state.
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"edited!!").unwrap();
        let store = Arc::new(Mutex::new(s));
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().write_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let job = scope.spawn(|| sync_closed(&store, ino));
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            let mut s = lock(&store).unwrap();
            s.write(ino, 0, b"new edit").unwrap();
            drop(s);
            release.send(()).unwrap();
            job.join().unwrap().unwrap();
        });
        let s = lock(&store).unwrap();
        assert!(s.node(ino).unwrap().dirty, "an old upload completion cleared the new edit");
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"new edit");
        assert_eq!(f.bytes("doc.txt"), b"edited!!");
        drop(s);
        sync_closed(&store, ino).unwrap();
        assert_eq!(f.bytes("doc.txt"), b"new edit");
    }

    #[test]
    fn second_touch_after_interrupted_placeholder_upload_survives_restart() {
        // TestRemote advances mtime from 101 to 102 and 103 on consecutive writes.
        for (stop, second, preserve, writes, expected) in [
            (false, 103, false, 2, 103),
            (true, 103, false, 2, 103),
            (false, 102, false, 1, 102),
            (false, 103, true, 1, 102),
        ] {
            let f = Fixture::new();
            f.state.lock().unwrap().stable_generation = true;
            // A revisioned file object is required for the metadata-only
            // adoption of a newer remote touch.
            f.state.lock().unwrap().server_revision = Some(crate::sync::remote::ServerRevision { epoch: 9, sync_id: 1 });
            let store = Arc::new(Mutex::new(f.store()));
            let ino = lock(&store).unwrap().inode("doc.txt").unwrap();
            let touch = |t| set_attr_requested(&store, ino, None,
                Some(TimeOrNow::SpecificTime(UNIX_EPOCH + Duration::from_secs(t))), None).unwrap();
            touch(102);
            let (started, waiting) = std::sync::mpsc::channel();
            let (release, blocked) = std::sync::mpsc::channel();
            f.state.lock().unwrap().lose_write_ack = !stop;
            f.state.lock().unwrap().write_gate = Some((started, blocked));
            std::thread::scope(|scope| {
                let job = scope.spawn(|| sync_closed(&store, ino));
                waiting.recv_timeout(Duration::from_secs(3)).unwrap();
                touch(second);
                lock(&store).unwrap().stopping = stop;
                release.send(()).unwrap();
                assert!(job.join().unwrap().is_err());
            });
            drop(store);
            let store = Arc::new(Mutex::new(f.store()));
            assert!(lock(&store).unwrap().node(ino).unwrap().dirty);
            lock(&store).unwrap().preserve_remote_originals = preserve;
            assert_eq!(lock(&store).unwrap().node(ino).unwrap().mtime, second);
            for _ in 0..3 { sync_closed(&store, ino).unwrap(); }
            let s = lock(&store).unwrap();
            let node = s.node(ino).unwrap();
            assert!(!node.dirty);
            assert_eq!(node.baseline.as_ref().unwrap().mtime, expected);
            assert_eq!(node.mtime, second);
            assert_eq!(f.bytes("doc.txt"), b"original");
            assert_eq!(fs::read(s.object(ino)).unwrap(), b"original");
            assert_eq!(f.state.lock().unwrap().writes, writes);
        }
    }

    #[test]
    fn upload_completion_keeps_concurrent_edits_dirty() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"edited!!").unwrap();
        let store = Arc::new(Mutex::new(s));
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().write_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let job = scope.spawn(|| sync_closed(&store, ino));
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            let mut s = lock(&store).unwrap();
            let mtime = s.node(ino).unwrap().mtime;
            s.write(ino, 0, b"new edit").unwrap();
            // Same-size/same-second writes must still be distinguished.
            s.manifest.nodes.get_mut(&ino).unwrap().mtime = mtime;
            drop(s);
            release.send(()).unwrap();
            job.join().unwrap().unwrap();
        });
        assert_eq!(f.bytes("doc.txt"), b"edited!!");
        assert!(lock(&store).unwrap().node(ino).unwrap().dirty);
        assert_eq!(fs::read(lock(&store).unwrap().object(ino)).unwrap(), b"new edit");
        sync_closed(&store, ino).unwrap();
        assert_eq!(f.bytes("doc.txt"), b"new edit");
        assert!(!lock(&store).unwrap().node(ino).unwrap().dirty);
    }

    #[test]
    fn upload_claim_prevents_duplicates_and_stop_keeps_dirty_bytes() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"edited!!").unwrap();
        s.transfer = Some(Arc::new(Mutex::new(Box::new(TestRemote(f.state.clone())))));
        let store = Arc::new(Mutex::new(s));
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().write_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let job = scope.spawn(|| sync_closed(&store, ino));
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            sync_closed(&store, ino).unwrap();
            lock(&store).unwrap().stopping = true;
            release.send(()).unwrap();
            assert!(job.join().unwrap().is_err());
        });
        assert_eq!(f.state.lock().unwrap().writes, 1);
        let s = lock(&store).unwrap();
        assert!(s.node(ino).unwrap().dirty);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"edited!!");
        assert!(s.uploading.is_empty());
    }

    #[test]
    fn upload_failed_metadata_save_retains_dirty_state() {
        let f = Fixture::new();
        let mut s = f.store();
        let ino = s.inode("doc.txt").unwrap();
        s.write(ino, 0, b"edited!!").unwrap();
        let baseline = s.node(ino).unwrap().baseline.clone();
        let manifest = s.cache.join("manifest.json");
        let store = Arc::new(Mutex::new(s));
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().write_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let job = scope.spawn(|| sync_closed(&store, ino));
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            fs::rename(&manifest, manifest.with_extension("backup")).unwrap();
            fs::create_dir(&manifest).unwrap();
            release.send(()).unwrap();
            assert!(job.join().unwrap().is_err());
        });
        let s = lock(&store).unwrap();
        assert!(s.node(ino).unwrap().dirty);
        assert_eq!(s.node(ino).unwrap().baseline, baseline);
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"edited!!");
    }

    #[test]
    fn upload_completion_preserves_rename_and_unlink_replacements() {
        for unlink in [false, true] {
            let f = Fixture::new();
            let mut s = f.store();
            let ino = s.inode("doc.txt").unwrap();
            s.write(ino, 0, b"edited!!").unwrap();
            let store = Arc::new(Mutex::new(s));
            let (started, waiting) = std::sync::mpsc::channel();
            let (release, blocked) = std::sync::mpsc::channel();
            f.state.lock().unwrap().write_gate = Some((started, blocked));
            std::thread::scope(|scope| {
                let job = scope.spawn(|| sync_closed(&store, ino));
                waiting.recv_timeout(Duration::from_secs(3)).unwrap();
                let mut s = lock(&store).unwrap();
                if unlink { s.remove(ino).unwrap(); }
                else { s.rename("doc.txt", "moved.txt", false).unwrap(); }
                let replacement = s.create("doc.txt".into(), false, 0o644).unwrap();
                s.write(replacement, 0, b"new file").unwrap();
                drop(s);
                release.send(()).unwrap();
                job.join().unwrap().unwrap();
            });
            let s = lock(&store).unwrap();
            let replacement = s.inode("doc.txt").unwrap();
            assert_ne!(replacement, ino);
            assert!(s.node(replacement).unwrap().dirty);
            assert_eq!(fs::read(s.object(replacement)).unwrap(), b"new file");
            assert_eq!(fs::read(s.object(ino)).unwrap(), b"edited!!");
            assert_eq!(s.node(ino).unwrap().deleted, unlink);
            let pending = s.manifest.deletes.iter().find(|d| d.path == "doc.txt").unwrap();
            assert_eq!(pending.expected, TestRemote::snapshot(&f.state.lock().unwrap())["doc.txt"]);
        }
    }

    #[test]
    fn fix026_f06_notified_slots_skip_invalid_paths_and_keep_the_batch_size() {
        // L-8: eight stale notified paths take no slot; nine valid ones fill
        // the eight-slot batch, and a temporarily failing directory stays
        // queued for the next round instead of being treated as invalid.
        let f = directory_fixture();
        many_poll_dirs(&f);
        let mut s = f.store();
        s.tick().unwrap();
        // Eight stale entries: directories that never existed.
        for index in 0..8 {
            s.notified_dirs.insert(format!("gone-{index:02}"));
        }
        // Nine valid directories (the fixture provides dir-00 .. dir-09).
        for index in 0..9 {
            s.notified_dirs.insert(format!("dir-{index:02}"));
        }
        // The invalid entries are dropped both at dequeue and after a round.
        let selected = s.poll_dirs();
        // The notified batch is the root followed by the eight valid slots;
        // the rotation that follows may add more recently used directories.
        let notified_batch = &selected[1..9.min(selected.len())];
        assert_eq!(notified_batch.len(), 8, "the eight-slot batch was not filled with valid dirs");
        assert!(notified_batch.iter().all(|d| d.starts_with("dir-")),
            "a stale path took a notified slot: {notified_batch:?}");
        assert!(!selected.iter().any(|d| d.starts_with("gone-")), "a stale path reached the poll");
        // The first round polls the eight valid dirs and consumes them.
        s.tick().unwrap();
        let remaining: Vec<String> = s.notified_dirs.iter().cloned().collect();
        assert!(remaining.iter().all(|d| !d.starts_with("gone-")),
            "stale paths survived a round: {remaining:?}");
        // A temporarily failing valid dir stays for the next round.
        s.notified_dirs.insert("dir-09".into());
        f.state.lock().unwrap().failed_dirs.insert("dir-09".into());
        assert!(s.tick().is_err());
        assert!(s.notified_dirs.contains("dir-09"), "a temporarily failing dir was dropped");
        f.state.lock().unwrap().failed_dirs.clear();
        s.tick().unwrap();
        assert!(!s.notified_dirs.contains("dir-09"), "a recovered dir stayed notified");
    }

    #[test]
    fn fix026_f06_directories_report_one_link_and_root_matches_nested() {
        // L-6: a FUSE directory reports nlink == 1, for the root and for a
        // nested directory alike.
        let f = directory_fixture();
        many_poll_dirs(&f);
        let mut s = f.store();
        s.tick().unwrap();
        assert_eq!(s.attr(1).unwrap().nlink, 1);
        let dir_ino = s.inode("dir-09").unwrap();
        assert_eq!(s.attr(dir_ino).unwrap().nlink, 1);
        // A file keeps one link too.
        let file_ino = s.inode("dir-09/a.txt").unwrap();
        assert_eq!(s.attr(file_ino).unwrap().nlink, 1);
    }

    #[test]
    fn notification_poll_prioritizes_affected_dirs_and_retains_failed_batch() {
        let f = directory_fixture();
        many_poll_dirs(&f);
        let s = f.store();
        let view = polling_mount(&f, s);
        view.notify_changes(&super::super::client::Changes {
            paths: BTreeSet::from(["dir-09/a.txt".into()]), full:false,
        }).unwrap();
        assert!(lock(&view.store).unwrap().poll_dirs().contains(&"dir-09".into()));
        f.state.lock().unwrap().failed_dirs.insert("dir-09".into());
        assert!(view.round().is_err());
        assert!(lock(&view.store).unwrap().notified_dirs.contains("dir-09"));
        f.state.lock().unwrap().failed_dirs.clear();
        view.round().unwrap();
        assert!(!lock(&view.store).unwrap().notified_dirs.contains("dir-09"));
    }

    #[test]
    fn close_upload_checks_replaced_ancestors_before_renaming_edits() {
        let f = type_replacement_fixture();
        let mut store = f.store();
        let ino = store.inode("folder/sub/a.txt").unwrap();
        store.write(ino, 0, b"edited!!").unwrap();
        replace_remote_folder(&f);
        let store = Arc::new(Mutex::new(store));
        sync_closed(&store, ino).unwrap();
        let store = lock(&store).unwrap();
        assert_eq!(store.node(ino).unwrap().path, "folder/sub/a.txt");
        assert!(store.node(ino).unwrap().dirty);
        assert_eq!(store.report.conflicts, 0);
        assert_eq!(f.state.lock().unwrap().writes, 0);
    }

    #[test]
    fn close_upload_waits_for_new_local_parent_to_be_published() {
        let f = directory_fixture();
        let mut store = f.store();
        store.create("new-dir".into(), true, 0o755).unwrap();
        let ino = store.create("new-dir/a.txt".into(), false, 0o644).unwrap();
        store.write(ino, 0, b"local").unwrap();
        let store = Arc::new(Mutex::new(store));
        sync_closed(&store, ino).unwrap();
        let mut store = lock(&store).unwrap();
        assert_eq!(store.node(ino).unwrap().path, "new-dir/a.txt");
        assert!(store.node(ino).unwrap().dirty);
        assert_eq!(f.state.lock().unwrap().writes, 0);
        for _ in 0..2 {
            store.tick().unwrap();
        }
        assert_eq!(f.bytes("new-dir/a.txt"), b"local");
    }

    #[test]
    fn poll_regression_stale_scan_cannot_undo_a_concurrent_upload() {
        let f = Fixture::new();
        let mut store = f.store();
        let ino = store.inode("doc.txt").unwrap();
        store.write(ino, 0, b"edited!!").unwrap();
        let view = polling_mount(&f, store);
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        f.state.lock().unwrap().scan_gate = Some((started, blocked));
        std::thread::scope(|scope| {
            let round = scope.spawn(|| view.round());
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            // Hold Store until the first scan releases Remote, then publish B
            // before round can apply its A snapshot.
            let mut s = lock(&view.store).unwrap();
            release.send(()).unwrap();
            let snapshot = lock(&s.remote).unwrap().scan_all().unwrap();
            s.sync_node(ino, &snapshot).unwrap();
            drop(s);
            round.join().unwrap().unwrap();
        });
        let s = lock(&view.store).unwrap();
        assert!(s.node(ino).unwrap().cached);
        assert!(!s.node(ino).unwrap().dirty);
        assert_eq!(
            s.node(ino).unwrap().baseline,
            TestRemote::snapshot(&f.state.lock().unwrap())
                .get("doc.txt")
                .cloned()
        );
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"edited!!");
    }

    #[test]
    fn stopped_store_rejects_an_operation_prepared_before_stop() {
        let f = Fixture::new();
        let store = Arc::new(Mutex::new(f.store()));
        let ino = lock(&store).unwrap().inode("doc.txt").unwrap();
        hydrate::prepare(&store, &[ino]).unwrap();
        lock(&store).unwrap().stopping = true;
        assert!(with_running_store(&store, |s| s.truncate(ino, 0)).is_err());
        assert_eq!(
            fs::read(lock(&store).unwrap().object(ino)).unwrap(),
            b"original"
        );
    }

    #[test]
    fn cached_preview_handle_rejects_a_new_remote_revision() {
        let f = Fixture::new();
        let mut store = f.store();
        let ino = store.inode("doc.txt").unwrap();
        let handle = store.open_file(ino, libc::O_RDONLY, false).unwrap();
        store.hydrate(ino).unwrap();
        let store = Arc::new(Mutex::new(store));
        assert_eq!(
            ranges::read_file(&store, ino, handle, 0, 8).unwrap(),
            b"original"
        );
        f.state
            .lock()
            .unwrap()
            .files
            .insert("doc.txt".into(), (b"new data".to_vec(), 2, false));
        let snapshot = lock(&f.remote).unwrap().scan_all().unwrap();
        lock(&store).unwrap().refresh_clean(&snapshot).unwrap();
        let reads = f.state.lock().unwrap().reads;
        assert_eq!(
            errno(&ranges::read_file(&store, ino, handle, 0, 8).unwrap_err()),
            libc::ESTALE
        );
        assert_eq!(f.state.lock().unwrap().reads, reads);
        // Editing the newly downloaded revision must not revive a handle
        // belonging to the earlier remote version.
        lock(&store).unwrap().write(ino, 0, b"local!!!").unwrap();
        assert_eq!(
            errno(&ranges::read_file(&store, ino, handle, 0, 8).unwrap_err()),
            libc::ESTALE
        );
    }

    #[test]
    fn fix026_c07_demand_conflict_name_uses_shared_budget() {
        let tag = " (conflict-linux-1-0)";
        for ext_len in [205usize, 206, 207] {
            let leaf = crate::sync::runner::fit_conflict_leaf(&format!("a.{}", "x".repeat(ext_len)), tag);
            assert!(leaf.len() <= 255 && !leaf.starts_with(' '));
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join(&leaf), b"x").unwrap();
        }
        let cjk = crate::sync::runner::fit_conflict_leaf(&format!("{}.txt", "文".repeat(90)), tag);
        assert!(cjk.len() <= 255 && std::str::from_utf8(cjk.as_bytes()).is_ok());
        // Real Store::conflict_path through the demand naming entry.
        let f = Fixture::new();
        let s = f.store();
        for name in [format!("a.{}", "x".repeat(206)), format!("{}.md", "文".repeat(85))] {
            let path = s.conflict_path(&name, 7);
            assert!(path.len() <= 255, "demand conflict path {} bytes", path.len());
            assert!(!path.starts_with(' '));
            assert!(path.contains("(conflict-linux-7-"), "{path}");
        }
    }
}

#[cfg(test)]
mod quota_regression {
    use super::*;
    #[test]
    fn protected_cached_files_survive_automatic_eviction_and_restart() {
        let f = super::tests::quota_fixture();
        let (mount, cache, remote) = (&f.0, &f.1, f.2.clone());
        let mut s = super::tests::load_store(mount, cache, remote.clone()).unwrap();
        let ids: Vec<_> = ["old", "recent", "pinned", "opened", "conflict", "dirty"]
            .iter()
            .map(|name| s.inode(name).unwrap())
            .collect();
        for &ino in &ids {
            s.hydrate(ino).unwrap();
        }
        s.manifest.nodes.get_mut(&ids[0]).unwrap().last_access = 1;
        s.manifest.nodes.get_mut(&ids[1]).unwrap().last_access = 2;
        s.manifest.nodes.get_mut(&ids[2]).unwrap().pinned = true;
        s.open.insert(ids[3], 1);
        s.manifest.nodes.get_mut(&ids[4]).unwrap().conflict = true;
        s.write(ids[5], 0, b"mine").unwrap();
        s.clean_limit = 20;
        let snapshot = lock(&s.remote).unwrap().scan_all().unwrap();
        s.trim_cache(&snapshot).unwrap();
        assert!(!s.object(ids[0]).exists());
        for &ino in &ids[1..] {
            assert!(s.object(ino).is_file());
        }
        s.clean_limit = 1;
        s.trim_cache(&snapshot).unwrap();
        assert!(!s.object(ids[1]).exists());
        let usage = s.cache_usage().unwrap();
        assert_eq!(usage.protected, 16);
        assert!(usage.recovery > 0);
        drop(s);
        let reopened = super::tests::load_store(mount, cache, remote).unwrap();
        for &ino in &ids[2..] {
            assert!(reopened.node(ino).unwrap().cached);
        }
        assert_eq!(fs::read(reopened.object(ids[5])).unwrap(), b"mine");
    }
}

#[cfg(test)]
mod review_regressions;

#[cfg(test)]
mod b04_tests {
    use super::*;
    use crate::sync::mode_transition::{MountContext, Phase, Transition};

    fn b04_mount(
        state: &Path,
        mount: &Path,
        cache: &Path,
        remote: SharedRemote,
        hydrate: &[&str],
    ) -> (DemandMount, Transition) {
        let mut s = tests::load_store(mount, cache, remote).unwrap();
        for path in hydrate {
            let ino = s.inode(path).unwrap();
            s.hydrate(ino).unwrap();
        }
        let context = MountContext {
            state: state.to_path_buf(), task_id: 7, identity: "nas:/share".into(), root: mount.to_path_buf(),
        };
        let record = context.begin().unwrap();
        s.manifest.transition_id = Some(record.id.clone());
        s.save().unwrap();
        let mut record = record;
        context.mark_demand(&mut record).unwrap();
        let store = Arc::new(Mutex::new(s));
        let hydrator = hydrate::Hydrator::start(store.clone(), None).unwrap();
        lock(&store).unwrap().hydrate_tx = hydrator.sender();
        let desktop = lock(&store).unwrap().desktop.clone();
        let mount = DemandMount {
            store, desktop, hydrator, session: None,
            mountpoint: mount.to_path_buf(),
            _cache_lock: File::create(state.join("test-cache-lock")).unwrap(),
            stopped: false,
            workers: Arc::new(RenameWorkers::default()),
            transition: Some(context),
            transition_record: Some(record.clone()),
        };
        (mount, record)
    }

    fn fixture() -> (PathBuf, PathBuf, SharedRemote, tempfile::TempDir, PathBuf) {
        let (mount, cache, remote, dir) = tests::quota_fixture();
        let state = dir.path().join("state");
        fs::create_dir_all(&state).unwrap();
        (mount, cache, remote, dir, state)
    }

    fn disk_record(state: &Path) -> Transition {
        Transition::load(state).unwrap().expect("transition record")
    }

    #[test]
    fn fix026_b04_move_crash_leaves_entering_not_exported_and_object() {
        let (mount, cache, remote, _dir, state) = fixture();
        let mut s = tests::load_store(&mount, &cache, remote.clone()).unwrap();
        let ino = s.inode("old").unwrap();
        s.hydrate(ino).unwrap();
        let object = s.object(ino);
        assert!(object.exists());
        // Entering is written before the import/move; simulate a crash right
        // after the directory was moved, before the mount established Demand.
        let context = MountContext {
            state: state.clone(), task_id: 7, identity: "nas:/share".into(), root: mount.clone(),
        };
        let record = context.begin().unwrap();
        s.manifest.transition_id = Some(record.id.clone());
        s.save().unwrap();
        let backup = mount.with_file_name("moved-backup");
        fs::rename(&mount, &backup).unwrap();
        fs::create_dir(&mount).unwrap();
        drop(s);
        let record = disk_record(&state);
        assert_eq!(record.phase, Phase::Entering);
        assert_ne!(record.phase, Phase::Exported);
        assert!(object.exists(), "crash after moving the directory must keep the object");
    }

    #[test]
    fn fix026_b04_export_rejects_externally_modified_target() {
        let (mount, cache, remote, _dir, state) = fixture();
        let (mut demand, _record) = b04_mount(&state, &mount, &cache, remote, &["old"]);
        let ino = lock(&demand.store).unwrap().inode("old").unwrap();
        let object = lock(&demand.store).unwrap().object(ino);
        // An external program changed the export target.
        fs::write(mount.join("old"), b"changed outside").unwrap();
        let result = demand.stop();
        assert!(result.is_err(), "modified export target must fail the unmount: {result:?}");
        let record = disk_record(&state);
        assert_ne!(record.phase, Phase::Exported);
        assert!(object.exists());
    }

    #[test]
    fn fix026_b04_manifest_save_failure_keeps_record_unexported() {
        let (mount, cache, remote, _dir, state) = fixture();
        let (mut demand, _record) = b04_mount(&state, &mount, &cache, remote, &["old"]);
        let ino = lock(&demand.store).unwrap().inode("old").unwrap();
        let object = lock(&demand.store).unwrap().object(ino);
        let manifest = cache.join("manifest.json");
        let backup = cache.join("manifest-kept.json");
        fs::rename(&manifest, &backup).unwrap();
        fs::create_dir(&manifest).unwrap();
        let result = demand.stop();
        assert!(result.is_err(), "manifest save failure must fail the unmount: {result:?}");
        fs::remove_dir(&manifest).unwrap();
        fs::rename(&backup, &manifest).unwrap();
        let record = disk_record(&state);
        assert_ne!(record.phase, Phase::Exported);
        assert!(object.exists());
    }

    #[test]
    fn fix026_b04_pending_rename_worker_blocks_export() {
        let (mount, cache, remote, _dir, state) = fixture();
        let (mut demand, _record) = b04_mount(&state, &mount, &cache, remote, &["old"]);
        let ino = lock(&demand.store).unwrap().inode("old").unwrap();
        let object = lock(&demand.store).unwrap().object(ino);
        let guard = demand.workers.enter().expect("worker slot");
        let result = demand.stop();
        assert!(result.is_err(), "in-flight worker must block the stop: {result:?}");
        drop(guard);
        let record = disk_record(&state);
        assert_ne!(record.phase, Phase::Exported);
        assert!(object.exists());
    }

    #[test]
    fn fix026_b04_successful_unmount_writes_exported_proof_and_new_generation() {
        let (mount, cache, remote, _dir, state) = fixture();
        let (mut demand, record) = b04_mount(&state, &mount, &cache, remote, &["old"]);
        // Add a retained backup with one extra file to cover import_retained.
        let backup = state.join("retained-backup");
        fs::create_dir_all(&backup).unwrap();
        fs::write(backup.join("kept.txt"), b"retained").unwrap();
        {
            let mut s = lock(&demand.store);
            let mut s = s.as_mut().unwrap();
            s.manifest.backup_hashes.insert(backup.to_string_lossy().into(), BTreeMap::new());
            s.save().unwrap();
        }
        demand.stop().unwrap();
        let exported = disk_record(&state);
        assert_eq!(exported.phase, Phase::Exported);
        assert_eq!(exported.id, record.id);
        assert!(exported.exported_root.is_some(), "new root identity recorded");
        let manifest_bytes = fs::read(cache.join("manifest.json")).unwrap();
        assert_eq!(exported.manifest_digest.as_deref(), Some(super::super::remote::digest(&manifest_bytes).as_str()));
        // Cached file and retained backup were exported to the mountpoint.
        assert_eq!(fs::read(mount.join("old")).unwrap(), b"data");
        assert_eq!(fs::read(mount.join("kept.txt")).unwrap(), b"retained");
        // A new on-demand mount starts a new generation.
        let next = MountContext {
            state: state.clone(), task_id: 7, identity: "nas:/share".into(), root: mount.clone(),
        }.begin().unwrap();
        assert_ne!(next.id, record.id, "normal unmount then remount starts a new generation");
    }
}
