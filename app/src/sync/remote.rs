//! Shared, relative-path transfer interface for the task engine and FUSE view.
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ScanStats {
    pub directory_requests: u64,
    pub signature_hits: u64,
    pub signature_refreshes: u64,
    pub directory_retries: u64,
    pub fallback_directories: u64,
    /// Why the observation took the path it did, recorded where it decided.
    pub reason: ScanReason,
    /// Monotonic time spent in each part of the observation.
    #[serde(rename = "stages_ms")]
    pub stages: ScanStages,
}

/// Why a remote observation took the path it did. Each value is a real
/// decision branch; none is inferred from an error or from timing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ScanReason {
    /// The observation ended before it chose a path.
    #[default]
    Undecided,
    /// An authenticated page confirmed the persisted snapshot is current.
    WarmNoChange,
    /// Pages named changed paths; only those levels were listed again.
    IncrementalChanges,
    /// The observation ran the complete periodic walk.
    PeriodicFull,
    /// The interval elapsed on a healthy feed: the snapshot was extended
    /// incrementally and the periodic walk is owed by the task's next pass.
    PeriodicDeferred,
    /// No snapshot existed for this task and configuration.
    InitialFull,
    /// The server reset the event stream or changed its epoch.
    FeedReset,
    /// The server cannot pull changes, so directories were listed classically.
    FeedUnavailable,
    /// The task configuration no longer matches the persisted snapshot.
    FingerprintChanged,
    /// The local publication journal requires a complete view.
    LocalJournalFull,
    /// A rename or an approved deletion fenced the previous snapshot.
    ReconcileRequired,
    /// The persisted snapshot held an inconsistent path and was discarded.
    InvalidSnapshot,
    /// A page carried events whose paths could not be interpreted.
    UnknownEvents,
    /// A complete listing was requested outside the event feed decision.
    ClassicFull,
    /// A mounted task polled direct children without using a feed snapshot.
    ClassicBatch,
}

/// Monotonic time spent in one part of a remote observation. Stages lie
/// inside the caller's remote-scan or first-check total; they are not added
/// to it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ScanStages {
    /// Event pages pulled from the server.
    #[serde(rename = "event_pull_ms", serialize_with = "milliseconds")]
    pub event_pull: Duration,
    /// Directory listings, including the re-lists that verify a batch.
    #[serde(rename = "directory_ms", serialize_with = "milliseconds")]
    pub directory: Duration,
    /// Signature requests for listed files.
    #[serde(rename = "signature_ms", serialize_with = "milliseconds")]
    pub signature: Duration,
    /// Reading and writing the snapshot record, stamps and startup anchors.
    #[serde(rename = "checkpoint_ms", serialize_with = "milliseconds")]
    pub checkpoint: Duration,
}

fn milliseconds<S: serde::Serializer>(value: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_u64(value.as_millis().min(u64::MAX as u128) as u64)
}
use super::rename_types::{CleanupState, CompletedRename, LegacyRenameRecovery, NoSendReason, RenameIntent, RenameOutcome};
use crate::name_experiment::NamePolicySnapshot;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

/// A server-owned node revision, independent of local edit counters and legacy mtime versions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerRevision {
    pub epoch: u64,
    pub sync_id: u64,
}

impl ServerRevision {
    pub fn parse(epoch: Option<&str>, id: Option<&str>) -> Result<Option<Self>, String> {
        match (epoch, id) {
            (None, None) => Ok(None),
            (Some(epoch), Some(id)) => {
                let number = |value: &str| {
                    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) { return Err("服务端节点版本无效".to_owned()); }
                    value.parse::<u64>().map_err(|_| "服务端节点版本溢出".to_owned())
                };
                Ok(Some(Self { epoch: number(epoch)?, sync_id: number(id)? }))
            }
            _ => Err("服务端节点版本不完整".into()),
        }
    }
    pub fn base_headers(self) -> Vec<(&'static str, String)> {
        vec![("x-sync-base-epoch", self.epoch.to_string()), ("x-sync-base-id", self.sync_id.to_string())]
    }
}

/// Full-file BLAKE3, independent of the rsync signature fingerprint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ContentHash(String);
impl ContentHash {
    pub(crate) fn parse(value: &str) -> Result<Self, String> {
        if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("原厂内容摘要不是完整 BLAKE3".into());
        }
        Ok(Self(value.to_ascii_lowercase()))
    }
    pub(crate) fn as_str(&self) -> &str { &self.0 }
    pub(crate) fn from_reader(mut reader: impl std::io::Read) -> Result<Self, String> {
        let mut hash = blake3::Hasher::new();
        let mut bytes = [0; 65536];
        loop {
            crate::traffic::checkpoint().map_err(super::local_error::describe)?;
            let n = reader.read(&mut bytes).map_err(super::local_error::describe)?;
            if n == 0 { break; }
            hash.update(&bytes[..n]);
        }
        Ok(Self(hash.finalize().to_hex().to_string()))
    }
}
impl<'de> Deserialize<'de> for ContentHash {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RemoteEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_hash: Option<ContentHash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_revision: Option<ServerRevision>,
    pub path: String,
    pub is_dir: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directory_birth_time: Option<u64>,
    pub size: u64,
    pub mtime: u64,
    pub fingerprint: String,
    pub version: u64,
    pub content_version: u64,
    pub generation: u64,
}
// Enriching a previously observed node with verified content evidence does not
// create a new node version. Existing observation guards retain their semantics;
// matches_reader additionally enforces any known native content hash.
impl PartialEq for RemoteEntry {
    fn eq(&self, other: &Self) -> bool {
        self.server_revision == other.server_revision && self.path == other.path
            && self.is_dir == other.is_dir && self.directory_birth_time == other.directory_birth_time
            && self.size == other.size && self.mtime == other.mtime && self.fingerprint == other.fingerprint
            && self.version == other.version && self.content_version == other.content_version && self.generation == other.generation
    }
}
impl Eq for RemoteEntry {}
impl RemoteEntry {
    pub(crate) fn same_file_content(&self, other: &Self) -> bool {
        !self.is_dir && !other.is_dir && self.size == other.size
            && !self.fingerprint.is_empty() && self.fingerprint == other.fingerprint
    }

    /// Child changes may alter mtime, but deletion still needs the original directory identity.
    pub(crate) fn same_directory_identity(&self, current: &Self) -> bool {
        self.is_dir && current.is_dir
            && self.directory_birth_time.filter(|time| *time != 0)
                .is_some_and(|time| current.directory_birth_time == Some(time))
    }

    pub fn matches_reader(
        &self,
        mut reader: impl std::io::Read,
        canonical: Option<&str>,
    ) -> Result<bool, String> {
        self.matches_reader_inner(&mut reader, canonical)
    }

    fn matches_reader_inner(&self, mut reader: &mut dyn std::io::Read, canonical: Option<&str>) -> Result<bool, String> {
        if let Some(hash) = &self.content_hash {
            if let Some(canonical) = canonical.filter(|_| !self.fingerprint.starts_with("rsync-")) {
                return Ok(canonical == self.fingerprint && ContentHash::from_reader(reader)? == *hash);
            }
            struct Hashed<'a, R>(&'a mut R, &'a mut blake3::Hasher);
            impl<R: std::io::Read> std::io::Read for Hashed<'_, R> {
                fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
                    let n = self.0.read(bytes)?; self.1.update(&bytes[..n]); Ok(n)
                }
            }
            let mut hasher = blake3::Hasher::new();
            let mut signature_only = self.clone(); signature_only.content_hash = None;
            let matches = signature_only.matches_reader_inner(&mut Hashed(&mut reader, &mut hasher), None)?;
            return Ok(matches && hasher.finalize().to_hex().as_str() == hash.as_str());
        }
        let (block, expected) = if let Some(rest) = self.fingerprint.strip_prefix("rsync-") {
            let (n, hash) = rest.split_once('-').ok_or("无效的远端签名")?;
            (n.parse().map_err(|_| "无效的签名块大小")?, hash)
        } else if let Some(hash) = canonical {
            return Ok(hash == self.fingerprint);
        } else {
            (1024, self.fingerprint.as_str())
        };
        Ok(super::delta::fingerprint_reader(reader, block).map_err(|e| e.to_string())? == expected)
    }
}
pub const PREVIEW_THRESHOLD: u64 = 16 * 1024 * 1024;
pub const PREVIEW_BLOCK: u32 = 256 * 1024;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RangeError {
    Unsupported,
    Changed,
    Denied,
    Offline,
    Invalid,
}

pub struct Transfer {
    pub bytes: Vec<u8>,
    pub wire_bytes: u64,
    pub delta: bool,
}
#[derive(Clone, Copy, Debug, Default)]
pub struct TransferStats {
    pub wire_bytes: u64,
    pub delta: bool,
}
pub trait RemoteFs: Send {
    /// Rules fixed for this task's current adapter, available without network I/O.
    fn sync_filter(&self) -> Option<crate::model::Filter> { None }
    /// Includes failures returned inside a successful per-file report.
    fn needs_reconnect(&self) -> bool { false }
    /// Stop this adapter before registering its stable identity again.
    fn retire_connection(&mut self) {}
    fn set_demand_mode(&mut self, _enabled: bool) {}
    fn set_name_policy_snapshot(&mut self, _snapshot: NamePolicySnapshot) {}
    /// Manual recheck bypasses volatile signature delays, including before mount.
    fn clear_scan_retries(&mut self) {}
    /// Drop listing knowledge contradicted by a transfer's own validation.
    fn invalidate_stamp(&mut self, _path: &str) {}
    /// Caller proved these complete bytes match this observed remote node.
    fn remember_content(&mut self, _path: &str, _expected: &RemoteEntry, _hash: ContentHash) -> Result<(), String> { Ok(()) }
    fn read_range(
        &mut self,
        _path: &str,
        _expected: &RemoteEntry,
        _offset: u64,
        _length: u32,
    ) -> Result<Vec<u8>, RangeError> {
        Err(RangeError::Unsupported)
    }
    fn supports_directory_remove(&self) -> bool {
        true
    }
    fn transfer_identity(&self) -> String { self.identity() }
    fn identity(&self) -> String {
        String::new()
    }
    fn accepts(&self, _path: &str, _size: u64) -> bool {
        true
    }
    fn accepts_directory(&self, path: &str) -> bool {
        self.accepts(path, 0)
    }
    /// This backend checks live names after its other preflight work.
    fn validates_names_at_submit(&self) -> bool { false }
    /// Compare original sibling names, including excluded entries. For a
    /// backend without its own final guard, call just before the mutation.
    fn check_names(&mut self, path: &str) -> Result<(), String> {
        if !valid_relative(path) { return Err("同步路径无效".into()); }
        let mut dirs = vec![String::new()];
        dirs.extend(path.match_indices('/').map(|(at, _)| path[..at].to_owned()));
        let entries = self.scan_dirs(&dirs)?;
        super::path_rules::NameIndex::new(entries.into_values().map(|e| (e.path, e.is_dir))).check(path)
    }
    fn supports_rename(&self) -> bool { false }
    /// An explicit identity-bearing rename, never a content-based inference.
    /// Backends must persist submission and verify uncertain results before retry.
    fn rename(&mut self, _from: &str, _to: &str, _expected: &RemoteEntry) -> Result<RemoteEntry, String> {
        Err("远端不支持安全改名；已保留待处理意图".into())
    }
    /// Bind later local cleanup to this verified rename epoch. A token is a
    /// backend-local receipt identity, never a remote item identity.
    fn rename_with_receipt(&mut self, from: &str, to: &str, expected: &RemoteEntry) -> Result<(RemoteEntry, Option<String>), String> {
        self.rename(from, to, expected).map(|entry| (entry, None))
    }
    /// Acknowledge only after the caller durably moved its baseline and intent.
    fn finish_rename(&mut self, _from: &str, _to: &str) -> Result<(), String> { Ok(()) }
    fn finish_rename_receipt(&mut self, from: &str, to: &str, _receipt: Option<&str>) -> Result<(), String> {
        self.finish_rename(from, to)
    }
    fn attempt_rename(&mut self, _intent: &RenameIntent, _policy: NamePolicySnapshot) -> Result<RenameOutcome, String> {
        Ok(RenameOutcome::not_submitted(NoSendReason::Unsupported))
    }
    fn recover_rename(&mut self, _intent: &RenameIntent) -> Result<RenameOutcome, String> {
        Err("远端不支持读取已有改名记录".into())
    }
    fn recover_legacy_rename(&mut self, _from: &str, _to: &str, _expected: &RemoteEntry) -> Result<LegacyRenameRecovery, String> {
        Err("无法证明遗留改名的提交状态".into())
    }
    fn cancel_unsubmitted(&mut self, _intent: &RenameIntent) -> Result<CleanupState, String> {
        Err("远端无法验证改名清理记录".into())
    }
    fn finish_receipt(&mut self, completed: &CompletedRename) -> Result<(), String> {
        if completed.receipt.is_none() {
            return Err("缺少已核实改名的回执，已保留恢复记录".into());
        }
        Err("远端不支持核实改名回执".into())
    }
    fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String>;
    fn scan_startup(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.scan_all()
    }
    fn startup_scan_stats(&self) -> ScanStats { ScanStats::default() }
    /// The next observation is the periodic walk that timer expiry deferred.
    /// The feed still decides whether that walk is due and safe to run.
    fn request_anti_entropy(&mut self) {}
    /// Whether such a walk is still waiting for its observation.
    fn anti_entropy_requested(&self) -> bool { false }
    /// Whether ordinary observations can use the remote's persistent change
    /// feed instead of invalidating and re-listing rotating directory batches.
    /// Backends without a durable, complete snapshot keep the classic path.
    fn supports_feed_observation(&self) -> bool { false }
    #[cfg(test)]
    fn test_feed_progress(&self) -> Option<(u64, u64)> { None }
    /// Take the note that an observation served a timer expiry incrementally,
    /// so the task owes a complete verified walk before the interval restarts.
    fn take_anti_entropy_due(&mut self) -> bool { false }
    /// Consume a successful bounded checkpoint that still has event pages
    /// to process. A server that is merely busy leaves the normal delay intact.
    fn take_feed_continuation(&mut self) -> bool { false }
    /// The snapshot a previous run persisted, for a first screen to show while
    /// the first observation of this run verifies it. `None` unless its
    /// fingerprint matches and the feed can resume from it. Display only:
    /// reconciliation waits for a complete observation.
    fn persisted_snapshot(&mut self) -> Option<BTreeMap<String, RemoteEntry>> { None }

    fn scan_all(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.scan()
    }
    /// Pending rename trees need server signatures before ordinary scanning can
    /// rebuild path-specific canonical fingerprints. Other paths scan normally.
    fn scan_for_rename(&mut self, _protected: &[String]) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.scan_all()
    }
    /// The caller has matched this observed signature against a local basis.
    /// Remember its canonical fingerprint at the original observed path.
    fn remember_verified_signature(&mut self, _path: &str, _entry: &RemoteEntry, _canonical: &str) -> Result<(), String> {
        Ok(())
    }
    /// Read direct children, including metadata for excluded entries so callers
    /// can distinguish filtering from deletion. The empty path is the sync root.
    /// The default keeps non-NAS test remotes compatible.
    fn scan_dirs(&mut self, dirs: &[String]) -> Result<BTreeMap<String, RemoteEntry>, String> {
        let all = self.scan_all()?;
        Ok(all
            .into_iter()
            .filter(|(path, _)| {
                dirs.iter().any(|dir| {
                    if dir.is_empty() {
                        !path.contains('/')
                    } else {
                        path.strip_prefix(&(dir.clone() + "/"))
                            .is_some_and(|rest| !rest.contains('/'))
                    }
                })
            })
            .collect())
    }
    fn stat(&mut self, path: &str) -> Result<Option<RemoteEntry>, String> {
        Ok(self.scan_all()?.remove(path))
    }
    fn read(&mut self, path: &str, basis: Option<&[u8]>) -> Result<Transfer, String>;
    /// Reconstruct at destination. Implementations used with large files stream to disk.
    fn read_to(
        &mut self,
        path: &str,
        basis: Option<&Path>,
        destination: &Path,
    ) -> Result<TransferStats, String> {
        let basis = basis
            .map(std::fs::read)
            .transpose()
            .map_err(|e| e.to_string())?;
        let transfer = self.read(path, basis.as_deref())?;
        use std::io::Write;
        crate::traffic::download_output(
            std::fs::File::create(destination).map_err(|e| e.to_string())?,
        )
        .write_all(&transfer.bytes)
        .map_err(|e| e.to_string())?;
        Ok(TransferStats {
            wire_bytes: transfer.wire_bytes,
            delta: transfer.delta,
        })
    }
    /// None requires a new path; Some requires an unchanged existing target.
    fn write(
        &mut self,
        path: &str,
        data: &[u8],
        expected: Option<&RemoteEntry>,
    ) -> Result<TransferStats, String>;
    fn write_from(
        &mut self,
        path: &str,
        source: &Path,
        expected: Option<&RemoteEntry>,
    ) -> Result<TransferStats, String> {
        self.write(
            path,
            &std::fs::read(source).map_err(|e| e.to_string())?,
            expected,
        )
    }
    fn mkdir(&mut self, path: &str) -> Result<(), String>;
    fn mkdir_new(&mut self, path: &str) -> Result<(), String> {
        if self.stat(path)?.is_some() { return Err("NAS 目标已存在".into()); }
        self.mkdir(path)
    }
    fn remove(&mut self, path: &str, expected: &RemoteEntry) -> Result<(), String>;
}
pub type SharedRemote = Arc<Mutex<Box<dyn RemoteFs>>>;

/// Directory exclusions apply to all descendants, including exclusions based
/// on the directory's extension (which a child's basename alone cannot detect).
pub fn accepts_entry(remote: &dyn RemoteFs, path: &str, size: Option<u64>) -> bool {
    if crate::model::is_desktop_trash_path(path) { return false; }
    let accepted = match size {
        Some(size) => remote.accepts(path, size),
        None => remote.accepts_directory(path),
    };
    accepted
        && path
            .match_indices('/')
            .all(|(at, _)| remote.accepts_directory(&path[..at]))
}

/// Retry a failed batch only after independently confirming that some requested
/// directories no longer exist. Permission/transport failures keep the old view.
pub fn scan_dirs_confirmed(
    remote: &mut dyn RemoteFs,
    dirs: &[String],
) -> Result<BTreeMap<String, RemoteEntry>, String> {
    let error = match remote.scan_dirs(dirs) {
        Ok(snapshot) => return Ok(snapshot),
        Err(error) => error,
    };
    let mut existing = Vec::new();
    for dir in dirs {
        // A missing sync root is an error, never an empty successful snapshot.
        if dir.is_empty() || remote.stat(dir)?.is_some_and(|entry| entry.is_dir) {
            existing.push(dir.clone());
        }
    }
    if existing.len() == dirs.len() {
        return Err(error);
    }
    remote.scan_dirs(&existing)
}

pub fn valid_relative(path: &str) -> bool {
    valid_observed_relative(path) && !path.contains('\\')
}

/// Enumeration preserves literal Linux/NAS basenames, including Windows-invalid
/// backslashes, for name protection. This does not authorize requesting a path.
pub fn valid_observed_relative(path: &str) -> bool {
    !path.is_empty()
        && !path.contains('\0')
        && !path.starts_with('/')
        && path
            .split('/')
            .all(|p| !p.is_empty() && p != "." && p != "..")
}

pub fn digest(bytes: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[cfg(test)]
mod server_revision_tests {
    use super::*;

    fn native_entry(hash: &str) -> serde_json::Value {
        serde_json::json!({"path":"doc","is_dir":false,"size":3,"mtime":1,
            "fingerprint":digest(&super::super::delta::signature(b"abc",1024)),"version":1,"content_version":1,"generation":0,
            "content_hash":hash,"server_revision":{"epoch":18446744073709551615u64,"sync_id":7}})
    }

    #[test]
    fn alignment_native_content_hash_survives_remote_snapshot_roundtrip() {
        let hash="6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85";
        let entry:RemoteEntry=serde_json::from_value(native_entry(hash)).unwrap();
        assert!(entry.matches_reader(b"abc".as_slice(),None).unwrap());
        assert_eq!(serde_json::to_value(&entry).unwrap()["content_hash"],hash);
        let pair:super::super::reconcile::Pair=serde_json::from_value(serde_json::json!({"remote_content_hash":hash})).unwrap();
        assert_eq!(serde_json::to_value(pair).unwrap()["remote_content_hash"],hash);
    }

    #[test]
    fn alignment_native_content_hash_rejects_corrupt_evidence() {
        for hash in ["rsync-1024-deadbeef","", "0123"] {
            assert!(serde_json::from_value::<RemoteEntry>(native_entry(hash)).is_err());
        }
        let entry:RemoteEntry=serde_json::from_value(native_entry(&"0".repeat(64))).unwrap();
        assert!(!entry.matches_reader(b"abc".as_slice(),None).unwrap(),"a wrong native hash must not override valid rsync evidence");
    }

    #[test]
    fn revision_headers_distinguish_legacy_from_real_unsigned_zero() {
        assert_eq!(ServerRevision::parse(None, None).unwrap(), None);
        assert_eq!(ServerRevision::parse(Some("18446744073709551615"), Some("0")).unwrap(),
            Some(ServerRevision { epoch: u64::MAX, sync_id: 0 }));
        for pair in [(Some("1"), None), (None, Some("1")), (Some("-1"), Some("0")),
            (Some("18446744073709551616"), Some("1")), (Some(" 1"), Some("1"))] {
            assert!(ServerRevision::parse(pair.0, pair.1).is_err());
        }
        let headers = ServerRevision { epoch: u64::MAX, sync_id: 17 }.base_headers();
        assert_eq!(headers, [("x-sync-base-epoch", "18446744073709551615".into()),
            ("x-sync-base-id", "17".into())]);
    }
}

#[cfg(test)]
mod scan_statistics_tests {
    use super::*;

    #[test]
    fn scan_statistics_log_the_reason_and_stage_milliseconds_without_losing_counters() {
        let stats = ScanStats {
            directory_requests: 81,
            signature_refreshes: 10000,
            reason: ScanReason::PeriodicFull,
            stages: ScanStages {
                event_pull: Duration::from_micros(1_499_999),
                signature: Duration::from_millis(650_000),
                ..Default::default()
            },
            ..Default::default()
        };
        let logged = serde_json::to_value(&stats).unwrap();
        // Earlier readers keep their counters; the new fields are additive.
        assert_eq!(logged["directory_requests"], 81);
        assert_eq!(logged["signature_refreshes"], 10000);
        assert_eq!(logged["signature_hits"], 0);
        assert_eq!(logged["directory_retries"], 0);
        assert_eq!(logged["fallback_directories"], 0);
        assert_eq!(logged["reason"], "periodic_full");
        assert_eq!(
            logged["stages_ms"],
            serde_json::json!({"event_pull_ms": 1499, "directory_ms": 0, "signature_ms": 650000, "checkpoint_ms": 0})
        );
        assert_eq!(ScanStats::default().reason, ScanReason::Undecided);
    }

    #[test]
    fn every_scan_reason_has_a_stable_lowercase_name() {
        let names: Vec<_> = [
            ScanReason::Undecided,
            ScanReason::WarmNoChange,
            ScanReason::IncrementalChanges,
            ScanReason::PeriodicFull,
            ScanReason::InitialFull,
            ScanReason::FeedReset,
            ScanReason::FeedUnavailable,
            ScanReason::FingerprintChanged,
            ScanReason::LocalJournalFull,
            ScanReason::ReconcileRequired,
            ScanReason::InvalidSnapshot,
            ScanReason::UnknownEvents,
            ScanReason::ClassicFull,
        ]
        .iter()
        .map(|reason| {
            serde_json::to_value(reason)
                .unwrap()
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
        assert_eq!(
            names,
            [
                "undecided",
                "warm_no_change",
                "incremental_changes",
                "periodic_full",
                "initial_full",
                "feed_reset",
                "feed_unavailable",
                "fingerprint_changed",
                "local_journal_full",
                "reconcile_required",
                "invalid_snapshot",
                "unknown_events",
                "classic_full",
            ]
        );
        assert_eq!(
            names
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            names.len(),
            "reason names must stay distinct"
        );
    }
}
