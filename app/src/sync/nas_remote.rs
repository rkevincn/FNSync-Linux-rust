//! NAS adapter shared by full sync and the on-demand filesystem.
use super::client::{RemoteFile, SyncClient};
use super::remote::{valid_observed_relative, valid_relative, RemoteEntry, RemoteFs, ScanReason, Transfer, TransferStats};
use crate::model::Filter;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

mod startup;
#[cfg(test)]
mod signature_tests;
mod feed;
#[cfg(test)]
pub(crate) mod live_performance_tests;
#[cfg(test)]
mod live_event_origin_tests;

/// Seconds a stamp is reused while the listing shows the file unchanged. A
/// rewrite that keeps the size and both times is seen after this at the
/// latest, or at once when a transfer of that file fails its own checks.
/// `FNSYNC_STAMP_TTL` overrides it; `0` takes a stamp every round.
fn stamp_ttl() -> u64 {
    std::env::var("FNSYNC_STAMP_TTL")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(6 * 60 * 60)
}

fn unix_time() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The NAS reports times in whole seconds. A file written twice within one
/// second looks unchanged to the listing, so one written this recently is
/// stamped every round until its second has certainly passed. The window also
/// absorbs a clock difference between the NAS and this computer.
const RECENT_WRITES: u64 = 30;

fn is_recent(mtime: u64, btim: u64, now: u64) -> bool {
    let limit = now.saturating_sub(RECENT_WRITES);
    mtime >= limit || btim >= limit
}

/// Excluded entries still prove existence. They need metadata, not signatures.
fn listing_entry(
    path: &str,
    file: &RemoteFile,
    excluded: bool,
    invalid: bool,
    stamp: impl FnOnce() -> Result<RemoteEntry, String>,
) -> Result<RemoteEntry, String> {
    if file.is_dir {
        return Ok(file.directory_entry(path.to_owned()));
    }
    if excluded || invalid {
        Ok(RemoteEntry { content_hash: None,
            server_revision: None,
            path: path.to_owned(),
            is_dir: false,
            directory_birth_time: None,
            size: file.size,
            mtime: file.mtime,
            fingerprint: String::new(),
            version: 0,
            content_version: 0,
            generation: 0,
        })
    } else {
        stamp()
    }
}

fn invalid_observed_name(path: &str, enabled: bool) -> bool {
    !valid_relative(path) || (enabled && super::path_rules::NameIndex::new([(path.to_owned(), false)]).blocked(path))
}

/// What earlier rounds learned about each file. A directory listing shows
/// whether a file changed since, so an unchanged file needs no signature.
#[derive(Default, Serialize, Deserialize)]
struct Stamps {
    /// A delay belongs to this adapter only, never to a persisted snapshot.
    #[serde(skip)]
    retries: super::retry::PathRetries,
    /// Verified startup chunks and their invalidation anchor are saved together.
    #[serde(default)]
    startup_anchor: Option<feed::StartupAnchor>,
    /// Large-file fingerprints use a different format in on-demand mode.
    /// Older cache files did not record it and cannot be reused safely.
    #[serde(default)]
    demand_mode: Option<bool>,
    #[serde(default)]
    entries: BTreeMap<String, Stamp>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Stamp {
    size: u64,
    mtime: u64,
    btim: u64,
    /// Unix time the stamp was taken.
    at: u64,
    entry: RemoteEntry,
}

impl Stamps {
    fn set_demand_mode(&mut self, enabled: bool) -> bool {
        if self.demand_mode == Some(enabled) {
            return false;
        }
        self.entries.clear();
        self.retries.clear();
        self.demand_mode = Some(enabled);
        true
    }

    /// Called only on a cache miss. A failed refresh revokes even a matching
    /// older stamp (e.g. a file about to age out of the recent-write window).
    fn refresh(
        &mut self,
        path: &str,
        file: &RemoteFile,
        dirty: &mut bool,
        request: impl FnOnce() -> Result<RemoteEntry, String>,
    ) -> Result<RemoteEntry, String> {
        let observation = format!("{}:{}:{}", file.size, file.mtime, file.btim);
        if let Some(error) = self.retries.waiting(path, &observation, Instant::now()) {
            return Err(error);
        }
        let result = request();
        match &result {
            Ok(_) => self.retries.succeeded(path),
            Err(error) => {
                *dirty |= self.entries.remove(path).is_some();
                self.retries.failed(path, observation, error, Instant::now());
            }
        }
        result
    }

    fn invalidate(&mut self, changes: &super::client::Changes) -> bool {
        if changes.is_empty() { return false; }
        // A generic wakeup is not evidence that a delayed file changed.
        self.retries.retain(|path| !feed::affected_path(path, &changes.paths));
        let before = self.entries.len();
        self.entries.retain(|path, _| !changes.full && !feed::affected_path(path, &changes.paths));
        self.entries.len() != before
    }

    /// Retrying an unstable listing invalidates positive cache entries only.
    fn discard_level(&mut self, parent: &str) -> bool {
        let before = self.entries.len();
        self.entries.retain(|path, _| path.rsplit_once('/').map_or("", |(p, _)| p) != parent);
        self.entries.len() != before
    }

    /// `None` is a complete listing; an empty scoped batch observed nothing.
    fn retain_seen(&mut self, seen: &BTreeSet<String>, dirs: Option<&[String]>) -> bool {
        let keep = |path: &str| {
            let parent = path.rsplit_once('/').map_or("", |(p, _)| p);
            dirs.is_some_and(|dirs| !dirs.iter().any(|dir| dir == parent)) || seen.contains(path)
        };
        self.retries.retain(keep);
        let before = self.entries.len();
        self.entries.retain(|path, _| keep(path));
        self.entries.len() != before
    }

    fn get(
        &self,
        path: &str,
        size: u64,
        mtime: u64,
        btim: u64,
        now: u64,
        ttl: u64,
    ) -> Option<RemoteEntry> {
        let stamp = self.entries.get(path)?;
        (stamp.size == size
            && stamp.mtime == mtime
            && stamp.btim == btim
            && now.saturating_sub(stamp.at) < ttl)
            .then(|| stamp.entry.clone())
    }

    /// Returns whether the stored knowledge changed and is worth saving.
    fn remember(&mut self, path: &str, btim: u64, entry: RemoteEntry, now: u64) -> bool {
        self.retries.succeeded(path);
        let stamp = Stamp {
            size: entry.size,
            mtime: entry.mtime,
            btim,
            at: now,
            entry,
        };
        match self.entries.insert(path.to_owned(), stamp) {
            None => true,
            Some(old) => old.at != now || old.btim != btim || old.entry != self.entries[path].entry
                || old.entry.content_hash != self.entries[path].entry.content_hash,
        }
    }
}

/// Only transient signature errors allow further observation. The caller
/// must reject the incomplete view before pruning paths or advancing a feed.
#[derive(Default)]
struct ScanFailures(Option<String>);

impl ScanFailures {
    fn defer(&mut self, error: String) -> Result<(), String> {
        if !super::retry::retryable(&error) {
            return Err(error);
        }
        self.0.get_or_insert(error);
        Ok(())
    }

    fn incomplete(&self) -> bool { self.0.is_some() }

    /// Returns true when the incoming batch must be discarded.
    fn merge(&mut self, other: Self) -> bool {
        let failed = other.incomplete();
        if self.0.is_none() { self.0 = other.0; }
        failed
    }

    fn finish(self) -> Result<(), String> {
        self.0.map_or(Ok(()), Err)
    }
}

#[derive(Default)]
struct Scan {
    entries: BTreeMap<String, RemoteEntry>,
    seen: BTreeSet<String>,
    failures: ScanFailures,
}

impl Scan {
    fn complete(self) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.failures.finish()?;
        Ok(self.entries)
    }
}

pub struct NasRemote {
    feed: feed::Feed,
    names_enabled: bool,
    pub client: SyncClient,
    filter: Filter,
    stamps: Stamps,
    stamps_file: Option<PathBuf>,
    stamps_dirty: bool,
    scan_stats: super::remote::ScanStats,
    /// Test hook: replaces the parent `stat` of the incremental refresh.
    #[cfg(test)]
    pub(super) stat_hook_for_test: Option<std::sync::Arc<dyn Fn(&str) -> Result<Option<super::remote::RemoteEntry>, String> + Send + Sync>>,
    // Volatile notes between the feed and the task loop; the durable state of
    // a deferred walk is its anchor, its stamps and the record's own age.
    anti_entropy_requested: bool,
    anti_entropy_due: bool,
    feed_continuation: bool,
}
impl NasRemote {
    pub fn new(client: SyncClient, filter: Filter) -> Self {
        Self {
            feed: Default::default(),
            names_enabled: false,
            client,
            filter,
            stamps: Stamps::default(),
            stamps_file: None,
            stamps_dirty: false,
            scan_stats: Default::default(),
            #[cfg(test)]
            stat_hook_for_test: None,
            anti_entropy_requested: false,
            anti_entropy_due: false,
            feed_continuation: false,
        }
    }

    /// Begins the statistics of one top-level observation.
    fn start_stats(&mut self, reason: ScanReason) {
        self.scan_stats = Default::default();
        self.scan_stats.reason = reason;
    }

    /// A complete listing outside the event feed decision. The caller begins
    /// the statistics, so a nested walk keeps the reason that led to it.
    fn scan_classic(&mut self, startup: bool) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.names_enabled = self.client.name_policy_snapshot().enabled;
        if startup {
            self.stamps_dirty |= self.stamps.set_demand_mode(self.client.demand_mode);
            return startup::scan(self);
        }
        self.scan_walk(&[])
    }
    fn scan_walk(&mut self, protected: &[String]) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.names_enabled = self.client.name_policy_snapshot().enabled;
        if protected.iter().any(|path| !valid_relative(path)) { return Err("改名保护路径无效".into()); }
        self.invalidate_notifications();
        let mut scan = Scan::default();
        self.walk("", &mut scan, Some(protected))?;
        scan.failures.finish()?;
        self.settle(&scan.seen);
        Ok(scan.entries)
    }
    fn scan_dirs_classic(&mut self, dirs: &[String]) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.invalidate_notifications();
        self.scan_dirs_observed(dirs)?.complete()
    }

    /// An authenticated feed page already identified the paths to invalidate.
    /// Keep WS hints for scheduling and for a later classic fallback; an outer
    /// feed notice alone must not invalidate every verified sibling stamp.
    /// The incremental parent refresh's `stat`, injectable in tests.
    pub(super) fn stat_for_feed(&mut self, parent: &str) -> Result<Option<super::remote::RemoteEntry>, String> {
        #[cfg(test)]
        if let Some(hook) = self.stat_hook_for_test.clone() {
            return hook(parent);
        }
        super::remote::RemoteFs::stat(self, parent)
    }

    fn scan_dirs_observed(&mut self, dirs: &[String]) -> Result<Scan, String> {
        self.names_enabled = self.client.name_policy_snapshot().enabled;
        let mut scan = Scan::default();
        for parent in dirs {
            self.walk(parent, &mut scan, None)?;
        }
        if !scan.failures.incomplete() {
            self.settle_scoped(&scan.seen, Some(dirs));
        }
        Ok(scan)
    }
    pub fn set_name_policy_source(&mut self, source: crate::name_experiment::NamePolicySource) {
        self.client.set_name_policy_source(source);
    }

    /// Keeps the stamps of earlier runs in `path`, so a restart does not ask
    /// the NAS to sign every file again.
    pub fn persist_stamps(mut self, path: PathBuf) -> Self {
        if let Ok(bytes) = std::fs::read(&path) {
            if let Ok(stamps) = serde_json::from_slice::<Stamps>(&bytes) {
                self.stamps = stamps;
            }
        }
        if self.client.server_info().settings.as_ref().is_some_and(|settings| settings.event_pull) {
            self.stamps.entries.retain(|_, stamp| stamp.entry.is_dir || stamp.entry.server_revision.is_some());
        }
        for (name, stamp) in &self.stamps.entries {
            if let Some(hash) = &stamp.entry.content_hash {
                if let Ok(absolute) = self.absolute(name) {
                    let _ = self.client.remember_content(&absolute, &stamp.entry, hash.clone());
                }
            }
        }
        self.feed.path = Some(path.with_file_name("remote-feed.json"));
        self.stamps_file = Some(path);
        self
    }

    fn invalidate_notifications(&mut self) {
        let changes = self.client.changes().take_stamps();
        self.stamps_dirty |= self.stamps.invalidate(&changes);
    }

    fn absolute(&self, path: &str) -> Result<String, String> {
        if !valid_relative(path) {
            return Err("同步路径无效".into());
        }
        Ok(format!("{}/{path}", self.client.root()))
    }

    /// The file's stamp from an earlier round, or a fresh one.
    fn stamped(
        &mut self,
        path: &str,
        file: &RemoteFile,
        absolute: &str,
    ) -> Result<RemoteEntry, String> {
        let (now, ttl) = (unix_time(), stamp_ttl());
        if !is_recent(file.mtime, file.btim, now) {
            let cached = self
                .stamps
                .get(path, file.size, file.mtime, file.btim, now, ttl);
            if let Some(entry) = cached {
                self.scan_stats.signature_hits += 1;
                return Ok(entry);
            }
        }
        let entry = self.stamps.refresh(path, file, &mut self.stamps_dirty, || {
            self.scan_stats.signature_refreshes += 1;
            self.scan_stats.directory_requests += 1;
            let started = Instant::now();
            let entry = self.client.file_stamp(absolute, file.size);
            self.scan_stats.stages.signature += started.elapsed();
            entry
        })?;
        // `file_stamp` lists the directory a second time; its times describe
        // the entry. A change in between is caught by the next round.
        self.stamps_dirty |= self.stamps.remember(path, file.btim, entry.clone(), unix_time());
        Ok(entry)
    }

    /// Runs a request about one file. When it fails, the file may no longer
    /// match its stamp, so the next round takes a new one.
    fn checked<T>(
        &mut self,
        path: &str,
        request: impl FnOnce(&mut SyncClient, String) -> Result<T, String>,
    ) -> Result<T, String> {
        let absolute = self.absolute(path)?;
        let mut result = request(&mut self.client, absolute);
        if let Err(error) = &mut result {
            if let Err(fence) = self.feed.require_reconcile() {
                error.push_str(&format!("；保存重新观察标记失败：{fence}"));
            }
            self.forget(path);
        }
        result
    }

    fn forget(&mut self, path: &str) {
        self.stamps.retries.changed(path);
        self.stamps_dirty |= self.stamps.entries.remove(path).is_some();
    }

    /// Forgets files that are gone and writes the stamps out when they changed.
    fn settle(&mut self, seen: &BTreeSet<String>) {
        self.settle_scoped(seen, None);
    }

    fn settle_scoped(&mut self, seen: &BTreeSet<String>, dirs: Option<&[String]>) {
        self.stamps_dirty |= self.stamps.retain_seen(seen, dirs);
        if !self.stamps_dirty {
            return;
        }
        let Some(path) = &self.stamps_file else {
            return;
        };
        let started = Instant::now();
        let saved = serde_json::to_vec(&self.stamps)
            .map_err(|error| error.to_string())
            .and_then(|bytes| super::runner::atomic_write(path, &bytes));
        self.scan_stats.stages.checkpoint += started.elapsed();
        if saved.is_ok() {
            self.stamps_dirty = false;
        }
    }

    /// None lists only this level. Some walks descendants and uses native
    /// rename signatures under the supplied protected roots.
    fn walk(
        &mut self,
        parent: &str,
        scan: &mut Scan,
        protected: Option<&[String]>,
    ) -> Result<(), String> {
        // Check loaded stamps before the first file, even on a protected walk.
        self.stamps_dirty |= self.stamps.set_demand_mode(self.client.demand_mode);
        let absolute = if parent.is_empty() {
            self.client.root().to_owned()
        } else {
            self.absolute(parent)?
        };
        self.scan_stats.directory_requests += 1;
        let started = Instant::now();
        let listed = self.client.list_at(&absolute);
        self.scan_stats.stages.directory += started.elapsed();
        for file in listed? {
            crate::traffic::checkpoint().map_err(|e| e.to_string())?;
            let path = if parent.is_empty() {
                file.name.clone()
            } else {
                format!("{parent}/{}", file.name)
            };
            if !valid_observed_relative(&path) { return Err("目录返回了无效同步路径".into()); }
            let invalid = invalid_observed_name(&path, self.names_enabled);
            let excluded = self
                .filter
                .exclude(&path, if file.is_dir { None } else { Some(file.size) })
                .is_some();
            // Keep excluded metadata in every view. A missing path would
            // authorize reconciliation to delete its previously synced copy.
            let entry = listing_entry(&path, &file, excluded, invalid, || {
                scan.seen.insert(path.clone());
                let absolute = self.absolute(&path)?;
                if protected.unwrap_or_default().iter().any(|root| path == *root || path.strip_prefix(root).is_some_and(|rest| rest.starts_with('/'))) {
                    self.stamps.refresh(&path, &file, &mut self.stamps_dirty, || {
                        self.scan_stats.signature_refreshes += 1;
                        let started = Instant::now();
                        let entry = self.client.rename_stamp(&absolute, &file);
                        self.scan_stats.stages.signature += started.elapsed();
                        entry
                    })
                } else {
                    self.stamped(&path, &file, &absolute)
                }
            });
            match entry {
                Ok(entry) => { scan.entries.insert(path.clone(), entry); }
                Err(error) => scan.failures.defer(error)?,
            }
            if protected.is_some() && file.is_dir && !excluded && !invalid {
                self.walk(&path, scan, protected)?;
            }
        }
        Ok(())
    }
}
impl NasRemote {
    fn invalidate_rename_stamps(&mut self, from: &str, to: &str) {
        self.stamps.retries.changed(from);
        self.stamps.retries.changed(to);
        let before = self.stamps.entries.len();
        let prefixes = [format!("{from}/"), format!("{to}/")];
        self.stamps.entries.retain(|path, _| path != from && path != to && !prefixes.iter().any(|prefix| path.starts_with(prefix)));
        self.stamps_dirty |= before != self.stamps.entries.len();
    }
}

impl RemoteFs for NasRemote {
    fn remember_content(&mut self, path: &str, expected: &RemoteEntry, hash: super::remote::ContentHash) -> Result<(), String> {
        self.client.remember_content(&self.absolute(path)?, expected, hash.clone())?;
        if let Some(stamp) = self.stamps.entries.get_mut(path).filter(|stamp| stamp.entry == *expected) {
            self.stamps_dirty |= stamp.entry.content_hash.as_ref() != Some(&hash);
            stamp.entry.content_hash = Some(hash);
        }
        Ok(())
    }
    fn retire_connection(&mut self) { self.client.retire_connection(); }
    fn sync_filter(&self) -> Option<Filter> { Some(self.filter.clone()) }
    fn set_name_policy_snapshot(&mut self, snapshot: crate::name_experiment::NamePolicySnapshot) {
        self.client.set_name_policy_snapshot(snapshot);
    }
    fn validates_names_at_submit(&self) -> bool { true }
    fn check_names(&mut self, path: &str) -> Result<(), String> {
        self.client.check_names(&self.absolute(path)?)
    }
    fn supports_rename(&self) -> bool { true }
    fn rename(&mut self, from: &str, to: &str, expected: &RemoteEntry) -> Result<RemoteEntry, String> {
        self.rename_with_receipt(from, to, expected).map(|(entry, _)| entry)
    }
    fn rename_with_receipt(&mut self, from: &str, to: &str, expected: &RemoteEntry) -> Result<(RemoteEntry, Option<String>), String> {
        self.feed.require_reconcile()?;
        let result = self.client.rename_with_receipt(&self.absolute(from)?, &self.absolute(to)?, expected, &self.filter)
            .map(|(entry, receipt)| (entry, Some(receipt)));
        self.invalidate_rename_stamps(from, to);
        result
    }
    #[cfg(test)]
    fn finish_rename(&mut self, from: &str, to: &str) -> Result<(), String> {
        self.client.finish_rename(&self.absolute(from)?, &self.absolute(to)?)
    }
    fn finish_rename_receipt(&mut self, from: &str, to: &str, receipt: Option<&str>) -> Result<(), String> {
        self.client.finish_rename_receipt(&self.absolute(from)?, &self.absolute(to)?, receipt)
    }
    fn attempt_rename(
        &mut self, intent: &super::rename_types::RenameIntent, policy: crate::name_experiment::NamePolicySnapshot,
    ) -> Result<super::rename_types::RenameOutcome, String> {
        self.feed.require_reconcile()?;
        use super::rename_types::{NoSendReason, RenameOutcome};
        let (from, to) = match self.absolute(&intent.remote_from).and_then(|from| {
            self.absolute(&intent.to).map(|to| (from, to))
        }) {
            Ok(paths) => paths,
            Err(error) => return Ok(RenameOutcome::not_submitted(NoSendReason::PreflightFailed(error))),
        };
        let result = self.client.attempt_rename(&from, &to, intent, policy, &self.filter);
        self.invalidate_rename_stamps(&intent.remote_from, &intent.to);
        result
    }

    fn recover_rename(&mut self, intent: &super::rename_types::RenameIntent) -> Result<super::rename_types::RenameOutcome, String> {
        self.feed.require_reconcile()?;
        let result = self.client.recover_rename(&self.absolute(&intent.remote_from)?, &self.absolute(&intent.to)?, intent);
        self.invalidate_rename_stamps(&intent.remote_from, &intent.to);
        result
    }

    fn recover_legacy_rename(&mut self, from: &str, to: &str, expected: &RemoteEntry) -> Result<super::rename_types::LegacyRenameRecovery, String> {
        self.feed.require_reconcile()?;
        let result = self.client.recover_legacy_rename(&self.absolute(from)?, &self.absolute(to)?, expected);
        self.invalidate_rename_stamps(from, to);
        result
    }

    fn cancel_unsubmitted(&mut self, intent: &super::rename_types::RenameIntent) -> Result<super::rename_types::CleanupState, String> {
        self.client.cancel_unsubmitted(&self.absolute(&intent.remote_from)?, &self.absolute(&intent.to)?, intent)
    }

    fn finish_receipt(&mut self, completed: &super::rename_types::CompletedRename) -> Result<(), String> {
        self.client.finish_receipt(&self.absolute(&completed.from)?, &self.absolute(&completed.to)?, completed)
    }
    fn remember_verified_signature(&mut self, path: &str, entry: &RemoteEntry, canonical: &str) -> Result<(), String> {
        if path != entry.path { return Err("已核实签名的原始路径不一致".into()); }
        self.client.remember_verified_signature(&self.absolute(path)?, entry, canonical)
    }
    fn needs_reconnect(&self) -> bool { self.client.needs_reconnect() }
    fn clear_scan_retries(&mut self) { self.stamps.retries.clear(); }
    fn invalidate_stamp(&mut self, path: &str) {
        let _ = self.feed.require_reconcile();
        self.forget(path);
    }
    fn set_demand_mode(&mut self, enabled: bool) {
        self.client.demand_mode = enabled;
        self.stamps_dirty |= self.stamps.set_demand_mode(enabled);
    }
    fn read_range(
        &mut self,
        path: &str,
        expected: &RemoteEntry,
        offset: u64,
        length: u32,
    ) -> Result<Vec<u8>, super::remote::RangeError> {
        use super::remote::RangeError;
        if path != expected.path || !self.accepts(path, expected.size) {
            return Err(RangeError::Denied);
        }
        let absolute = self.absolute(path).map_err(|_| RangeError::Denied)?;
        let result = self.client.read_range(&absolute, expected, offset, length);
        // The NAS has another version than the stamp claims.
        if matches!(result, Err(RangeError::Changed)) {
            self.feed.require_reconcile().map_err(|_| RangeError::Invalid)?;
            self.forget(path);
        }
        result
    }
    fn supports_directory_remove(&self) -> bool {
        true
    }
    fn transfer_identity(&self) -> String { self.client.transfer_identity() }
    fn identity(&self) -> String {
        self.client.identity()
    }
    fn accepts(&self, path: &str, size: u64) -> bool {
        self.filter.exclude(path, Some(size)).is_none()
    }
    fn accepts_directory(&self, path: &str) -> bool {
        self.filter.exclude(path, None).is_none()
    }
    fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> { feed::scan(self, false) }
    fn scan_all(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.start_stats(ScanReason::ClassicFull);
        self.scan_walk(&[])
    }
    fn scan_startup(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> { feed::scan(self, true) }
    fn startup_scan_stats(&self) -> super::remote::ScanStats { self.scan_stats }
    fn request_anti_entropy(&mut self) { self.anti_entropy_requested = true; }
    fn anti_entropy_requested(&self) -> bool { self.anti_entropy_requested }
    fn supports_feed_observation(&self) -> bool {
        feed::enabled(self) && self.feed.can_poll()
    }
    fn take_anti_entropy_due(&mut self) -> bool { std::mem::take(&mut self.anti_entropy_due) }
    fn take_feed_continuation(&mut self) -> bool { std::mem::take(&mut self.feed_continuation) }
    #[cfg(test)]
    fn test_feed_progress(&self) -> Option<(u64, u64)> { feed::test_progress(self) }
    fn persisted_snapshot(&mut self) -> Option<BTreeMap<String, RemoteEntry>> { feed::persisted_snapshot(self) }
    fn scan_for_rename(&mut self, protected: &[String]) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.start_stats(ScanReason::ClassicFull);
        self.scan_walk(protected)
    }
    fn scan_dirs(&mut self, dirs: &[String]) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.start_stats(ScanReason::ClassicBatch);
        self.feed.require_reconcile()?;
        self.scan_dirs_classic(dirs)
    }
    fn stat(&mut self, path: &str) -> Result<Option<RemoteEntry>, String> {
        self.absolute(path)?;
        let mut parent = self.client.root().to_owned();
        let parts: Vec<_> = path.split('/').collect();
        for (i, name) in parts.iter().enumerate() {
            self.scan_stats.directory_requests += 1;
            let started = Instant::now();
            let listed = self.client.list_at(&parent);
            self.scan_stats.stages.directory += started.elapsed();
            let Some(file) = listed?.into_iter().find(|f| f.name == *name) else {
                return Ok(None);
            };
            parent.push('/');
            parent.push_str(name);
            if i + 1 == parts.len() {
                let btim = file.btim;
                return if file.is_dir {
                    Ok(Some(file.directory_entry(path.into())))
                } else {
                    // file_stamp re-lists the file before requesting its signature.
                    self.scan_stats.directory_requests += 1;
                    self.scan_stats.signature_refreshes += 1;
                    let started = Instant::now();
                    let entry = self.client.file_stamp(&parent, file.size);
                    self.scan_stats.stages.signature += started.elapsed();
                    let entry = entry?;
                    self.stamps_dirty |= self.stamps.set_demand_mode(self.client.demand_mode);
                    self.stamps_dirty |=
                        self.stamps.remember(path, btim, entry.clone(), unix_time());
                    Ok(Some(entry))
                };
            }
            if !file.is_dir {
                return Ok(None);
            }
        }
        Ok(None)
    }
    fn read(&mut self, path: &str, basis: Option<&[u8]>) -> Result<Transfer, String> {
        self.checked(path, |client, absolute| {
            client.download_delta(&absolute, basis)
        })
    }
    fn read_to(
        &mut self,
        path: &str,
        basis: Option<&Path>,
        destination: &Path,
    ) -> Result<TransferStats, String> {
        self.checked(path, |client, absolute| {
            client.download_to(&absolute, basis, destination)
        })
    }
    fn write_from(
        &mut self,
        path: &str,
        source: &Path,
        expected: Option<&RemoteEntry>,
    ) -> Result<TransferStats, String> {
        self.feed.require_reconcile()?;
        let mtime = std::fs::metadata(source)
            .and_then(|m| m.modified())
            .map_err(|e| e.to_string())?
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        self.checked(path, |client, absolute| {
            client.upload_from(&absolute, source, mtime, expected)
        })
    }
    fn write(
        &mut self,
        path: &str,
        data: &[u8],
        expected: Option<&RemoteEntry>,
    ) -> Result<TransferStats, String> {
        self.feed.require_reconcile()?;
        let now = unix_time();
        self.checked(path, |client, absolute| {
            client.upload_bytes(&absolute, data, now, expected)
        })
    }
    fn mkdir(&mut self, path: &str) -> Result<(), String> {
        self.feed.require_reconcile()?;
        self.checked(path, |client, absolute| client.mkdir(&absolute))
    }
    fn mkdir_new(&mut self, path: &str) -> Result<(), String> {
        self.feed.require_reconcile()?;
        self.checked(path, |client, absolute| client.mkdir_new(&absolute))
    }
    fn remove(&mut self, path: &str, expected: &RemoteEntry) -> Result<(), String> {
        self.feed.require_reconcile()?;
        // A removed file has nothing left to stamp.
        self.forget(path);
        self.checked(path, |client, absolute| client.remove(&absolute, expected))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_windows_listing_keeps_metadata_without_requesting_signature() {
        let file = RemoteFile { name: "bad\\name.txt".into(), size: 8, is_dir: false, mtime: 100, btim: 101 };
        let entry = listing_entry("dir/bad\\name.txt", &file, false, true, || {
            panic!("invalid observed names must not request signatures")
        }).unwrap();
        assert_eq!(entry.path, "dir/bad\\name.txt");
        assert_eq!(entry.size, 8);
        assert!(entry.fingerprint.is_empty());
    }

    #[test]
    fn excluded_listing_keeps_existence_without_requesting_a_signature() {
        let file = RemoteFile {
            name: "a.tmp".into(),
            size: 8,
            is_dir: false,
            mtime: 100,
            btim: 101,
        };
        let filter = Filter::default();
        let excluded = filter.exclude(&file.name, Some(file.size)).is_some();
        assert!(excluded);
        let entry = listing_entry("dir/a.tmp", &file, excluded, false, || {
            panic!("excluded files must not request signatures")
        })
        .unwrap();
        assert_eq!(entry.path, "dir/a.tmp");
        assert_eq!(entry.size, 8);
        assert_eq!(entry.mtime, 100);
        assert!(entry.fingerprint.is_empty());
    }

    fn entry(path: &str, size: u64, mtime: u64) -> RemoteEntry {
        RemoteEntry { content_hash: None,
            server_revision: None,
            path: path.into(),
            is_dir: false,
            directory_birth_time: None,
            size,
            mtime,
            fingerprint: digest_of(size),
            version: 1,
            content_version: 1,
            generation: 1,
        }
    }
    fn digest_of(size: u64) -> String {
        format!("{size:064x}")
    }

    #[test]
    fn stamp_is_reused_only_while_the_listing_is_unchanged() {
        let mut stamps = Stamps::default();
        let now = 1_000;
        assert!(stamps.remember("a", 7, entry("a", 10, 3), now));
        // An actual recheck must persist its time even at the same version.
        assert!(stamps.remember("a", 7, entry("a", 10, 3), now + 1));
        let same = |size, mtime, btim, at| stamps.get("a", size, mtime, btim, at, 3600);
        assert_eq!(same(10, 3, 7, now + 1), Some(entry("a", 10, 3)));
        for (size, mtime, btim) in [(11, 3, 7), (10, 4, 7), (10, 3, 8)] {
            assert_eq!(same(size, mtime, btim, now), None, "{size} {mtime} {btim}");
        }
        // After its lifetime the file is stamped again, also for other files.
        assert_eq!(same(10, 3, 7, now + 1 + 3600), None);
        assert_eq!(stamps.get("b", 10, 3, 7, now, u64::MAX), None);
        // A lifetime of zero disables reuse.
        assert_eq!(stamps.get("a", 10, 3, 7, now, 0), None);
    }

    #[test]
    fn full_listing_forgets_disappeared_stamps() {
        let mut stamps = Stamps::default();
        stamps.remember("a", 7, entry("a", 10, 3), 5);
        stamps.remember("dir/b", 7, entry("dir/b", 10, 3), 5);
        assert!(stamps.retain_seen(&BTreeSet::from(["dir/b".into()]), None));
        assert_eq!(stamps.get("a", 10, 3, 7, 6, 3600), None);
        assert_eq!(
            stamps.get("dir/b", 10, 3, 7, 6, 3600),
            Some(entry("dir/b", 10, 3))
        );
    }

    #[test]
    fn rechecked_same_version_survives_restart_without_extending_cache_hits() {
        let mut stamps = Stamps::default();
        stamps.set_demand_mode(true);
        stamps.remember("a", 7, entry("a", 10, 3), 100);
        assert!(stamps.remember("a", 7, entry("a", 10, 3), 4000));
        let restored: Stamps = serde_json::from_slice(&serde_json::to_vec(&stamps).unwrap()).unwrap();
        assert!(restored.get("a", 10, 3, 7, 4001, 3600).is_some());
        assert_eq!(restored.entries["a"].at, 4000);
        assert!(restored.get("a", 10, 3, 7, 7600, 3600).is_none());
    }

    #[test]
    fn scoped_listing_retains_unscanned_stamps() {
        let mut stamps = Stamps::default();
        for path in ["a", "dir/b", "dir/c", "other/d"] {
            stamps.remember(path, 7, entry(path, 10, 3), 5);
        }
        assert!(stamps.retain_seen(&BTreeSet::from(["dir/b".into()]), Some(&["dir".into()])));
        assert_eq!(stamps.get("dir/c", 10, 3, 7, 6, 3600), None);
        for path in ["a", "dir/b", "other/d"] {
            assert_eq!(
                stamps.get(path, 10, 3, 7, 6, 3600),
                Some(entry(path, 10, 3))
            );
        }
    }

    #[test]
    fn empty_scoped_listing_retains_all_stamps() {
        let mut stamps = Stamps::default();
        for path in ["a", "dir/b"] {
            stamps.remember(path, 7, entry(path, 10, 3), 5);
        }
        assert!(!stamps.retain_seen(&BTreeSet::new(), Some(&[])));
        for path in ["a", "dir/b"] {
            assert_eq!(
                stamps.get(path, 10, 3, 7, 6, 3600),
                Some(entry(path, 10, 3))
            );
        }
    }

    #[test]
    fn persisted_stamps_cannot_cross_fingerprint_modes() {
        for mode in [false, true] {
            let mut stamps = Stamps::default();
            stamps.set_demand_mode(mode);
            stamps.remember("a", 7, entry("a", 10, 3), 5);
            let bytes = serde_json::to_vec(&stamps).unwrap();
            let mut restored: Stamps = serde_json::from_slice(&bytes).unwrap();
            assert!(!restored.set_demand_mode(mode));
            assert_eq!(
                restored.get("a", 10, 3, 7, 6, 3600),
                Some(entry("a", 10, 3))
            );
            assert!(restored.set_demand_mode(!mode));
            assert_eq!(restored.get("a", 10, 3, 7, 6, 3600), None);
        }
    }

    #[test]
    fn legacy_stamps_have_no_trusted_fingerprint_mode() {
        let mut stamps = Stamps::default();
        stamps.remember("a", 7, entry("a", 10, 3), 5);
        let mut value = serde_json::to_value(&stamps).unwrap();
        value.as_object_mut().unwrap().remove("demand_mode");
        for mode in [false, true] {
            let mut restored: Stamps = serde_json::from_value(value.clone()).unwrap();
            restored.set_demand_mode(mode);
            assert_eq!(restored.get("a", 10, 3, 7, 6, 3600), None);
        }
    }

    #[test]
    fn recently_written_files_are_stamped_again() {
        let now = 1_800_000_000;
        // An old upload keeps its original modification time.
        assert!(!is_recent(1_500_000_000, now - 3600, now));
        assert!(!is_recent(now - 31, 0, now));
        // Written during the last half minute on either clock.
        assert!(is_recent(now - 30, 0, now));
        assert!(is_recent(1_500_000_000, now - 1, now));
        assert!(is_recent(now, now, now));
        // A NAS clock that runs ahead only means more fresh stamps.
        assert!(is_recent(now + 500, now + 500, now));
    }

    #[test]
    fn stamps_survive_a_restart_and_a_damaged_file_only_costs_stamps() {
        let mut stamps = Stamps::default();
        stamps.remember("dir/a", 7, entry("dir/a", 10, 3), 5);
        let bytes = serde_json::to_vec(&stamps).unwrap();
        let mut restored: Stamps = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            restored.get("dir/a", 10, 3, 7, 6, 3600),
            Some(entry("dir/a", 10, 3))
        );
        // A file that is gone takes its stamp with it.
        let seen = BTreeSet::from(["b".to_owned()]);
        restored.retain_seen(&seen, None);
        assert!(restored.entries.is_empty());
        assert!(serde_json::from_slice::<Stamps>(b"{not json").is_err());
        assert_eq!(
            serde_json::from_slice::<Stamps>(b"{}")
                .unwrap()
                .entries
                .len(),
            0
        );
    }
}
