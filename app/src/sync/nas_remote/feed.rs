//! Commit an observed remote tree and its cursor together; events never directly delete local data.
use super::*;
use crate::sync::client::feed::{changed_paths_after, full_pull_can_resume, next_cursor, PullResponse};
use std::time::Instant;
mod storage;

const FULL_INTERVAL: u64 = 30 * 60;

#[cfg(test)]
pub(super) fn test_progress(remote: &NasRemote) -> Option<(u64, u64)> {
    remote.stamps.startup_anchor.as_ref().map(|anchor| (anchor.epoch, anchor.cursor))
        .or_else(|| remote.feed.test_progress())
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct StartupAnchor {
    fingerprint: String,
    epoch: u64,
    cursor: u64,
    /// Server sequence where an interrupted full pull started. Only persisted
    /// for an interrupted full pull so its next attempt can send
    /// `x-event-start-floor` (and restart from scratch if server `gc_floor` overtook it).
    #[serde(default)]
    start_floor: Option<u64>,
    at: u64,
    local_cursor: crate::sync::client::LocalPublicationCursor,
}

fn checkpoint_startup(remote: &mut NasRemote, anchor: StartupAnchor) -> Result<(), String> {
    let started = Instant::now();
    let saved = save_startup_anchor(remote, anchor);
    remote.scan_stats.stages.checkpoint += started.elapsed();
    saved
}

fn save_startup_anchor(remote: &mut NasRemote, anchor: StartupAnchor) -> Result<(), String> {
    let previous = remote.stamps.startup_anchor.replace(anchor);
    if let Some(path) = &remote.stamps_file {
        let saved = serde_json::to_vec(&remote.stamps).map_err(|error| error.to_string())
            .and_then(|bytes| super::super::runner::atomic_write(path, &bytes));
        if let Err(error) = saved {
            remote.stamps.startup_anchor = previous;
            return Err(error);
        }
        remote.stamps_dirty = false;
    }
    Ok(())
}

/// Reconcile all invalidations before reusing an interrupted startup's stamps.
/// Keep the old disk anchor until the cleared cache and new anchor can be saved
/// together. Failed or incomplete event pulls cannot authorize a scan.
fn recover_startup(remote: &mut NasRemote, anchor: &StartupAnchor,
    reply: &mut crate::sync::client::feed::PullResponse,
    local_paths: &BTreeSet<String>, local_full: bool) -> Result<bool, String> {
    if local_full { return Ok(false); }
    let before = remote.stamps.entries.len();
    remote.stamps.entries.retain(|path, stamp| valid_observed_relative(path)
        && stamp.entry.path == *path && stamp.entry.size == stamp.size && stamp.entry.mtime == stamp.mtime
        && stamp.entry.server_revision.as_ref().is_some_and(|revision| revision.epoch == anchor.epoch));
    remote.stamps_dirty |= remote.stamps.entries.len() != before;
    let mut cursor = anchor.cursor;
    for page in 0..16 {
        if reply.reset || reply.epoch != anchor.epoch { return Ok(false); }
        let next = next_cursor(reply, cursor)?;
        let Some(mut paths) = changed_paths_after(reply, remote.client.root(), cursor) else { return Ok(false); };
        remote.stamps.retries.retain(|path| !affected_path(path, &paths));
        paths.extend(local_paths.iter().cloned());
        let before = remote.stamps.entries.len();
        remote.stamps.entries.retain(|path, _| !affected_path(path, &paths));
        remote.stamps_dirty |= remote.stamps.entries.len() != before;
        if !reply.more { return Ok(true); }
        if page == 15 {
            let mut checkpoint = anchor.clone();
            // Keep the original age and local cursor so the next attempt
            // checks local publications against the original scan anchor.
            checkpoint.cursor = next;
            checkpoint_startup(remote, checkpoint)?;
            remote.feed_continuation = next > anchor.cursor;
            // M-6: a periodic full walk whose page recovery saved its anchor
            // stays due, so the next round immediately resumes from the
            // unconsumed anchor instead of waiting for a new trigger.
            remote.anti_entropy_due |= remote.feed_continuation;
            return Err("同步视图正在构建：启动恢复事件积压，已保存核验位置".into());
        }
        cursor = next;
        *reply = pull(remote, anchor.epoch, next, false)?.ok_or("服务端停止支持变化拉取")?;
    }
    unreachable!()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Record {
    fingerprint: String,
    epoch: u64,
    cursor: u64,
    full_at: u64,
    requires_full: bool,
    #[serde(default)]
    pending: bool,
    #[serde(default)]
    local_cursor: Option<crate::sync::client::LocalPublicationCursor>,
    snapshot: BTreeMap<String, RemoteEntry>,
}

#[derive(Default)]
pub(super) struct Feed {
    pub record: Option<Record>,
    pub path: Option<PathBuf>,
    revision: Option<String>,
    loaded: bool,
    disabled: bool,
    fence_saved: bool,
    // Volatile only. A failed page may be replayed from the durable cursor.
    // Only events newer than those already seen can wake a delayed signature.
    retry_events: Option<(u64, u64)>,
    retry_local: Option<crate::sync::client::LocalPublicationCursor>,
}

impl Feed {
    #[cfg(test)]
    pub(super) fn test_progress(&self) -> Option<(u64, u64)> {
        self.record.as_ref().filter(|record| record.pending).map(|record| (record.epoch, record.cursor))
    }

    // A mutation or independent directory read fenced this snapshot. Keep
    // polling directories until the next startup or explicitly requested walk
    // rebuilds it. A write must not trigger a cold tree walk on every close.
    pub(super) fn can_poll(&self) -> bool {
        self.record.as_ref().is_none_or(|record| !record.requires_full)
    }

    fn wake_signatures(&mut self, retries: &mut super::super::retry::PathRetries,
        reply: &PullResponse, root: &str, committed: u64, next: u64) {
        let seen = match self.retry_events {
            Some((epoch, seq)) if epoch == reply.epoch => seq.max(committed),
            _ => committed,
        };
        if next > seen && !retries.is_empty() {
            match changed_paths_after(reply, root, seen) {
                Some(paths) => retries.retain(|path| !affected_path(path, &paths)),
                None => retries.clear(),
            }
        }
        self.retry_events = Some((reply.epoch, seen.max(next)));
    }

    fn load(&mut self) -> Result<(), String> {
        if self.loaded { return Ok(()); }
        if let Some(path) = &self.path {
            let (record, revision) = storage::load(path)?;
            self.record = record;
            self.revision = revision;
        }
        self.loaded = true;
        self.fence_saved = false;
        Ok(())
    }

    fn checkpoint(&mut self, record: &Record) -> Result<(), String> {
        // A previously rejected page must be observed again. Reloading a newer
        // revision here would give stale computed path changes new authority.
        if !self.loaded && self.record.is_some() { return Err("远端快照需要重新观察，已保留上次进度".into()); }
        self.load()?;
        // A failed directory sync may follow a successful rename. Do not
        // assume the previous fence is still on disk after any save attempt.
        self.fence_saved = false;
        if let Some(path) = &self.path {
            match storage::save(path, self.revision.as_deref(), self.record.as_ref(), record) {
                Ok(revision) => self.revision = Some(revision),
                Err(error) => { self.loaded = false; return Err(error); }
            }
        }
        self.record = Some(record.clone());
        self.loaded = true;
        Ok(())
    }

    pub fn require_reconcile(&mut self) -> Result<(), String> {
        // Explicit delete approval and rename paths can bypass the first pull.
        self.load()?;
        if let Some(record) = &mut self.record {
            if self.fence_saved && record.requires_full {
                if let Some(path) = &self.path {
                    if let Err(error) = storage::check(path, self.revision.as_deref()) {
                        self.loaded = false; return Err(error);
                    }
                }
                return Ok(());
            }
            record.requires_full = true;
            if let Some(path) = &self.path {
                match storage::save(path, self.revision.as_deref(), Some(record), record) {
                    Ok(revision) => self.revision = Some(revision),
                    Err(error) => { self.loaded = false; return Err(error); }
                }
                self.fence_saved = true;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
fn save(path: &Path, record: &Record) -> Result<(), String> {
    let bytes = serde_json::to_vec(record).map_err(|e| e.to_string())?;
    super::super::runner::atomic_write(path, &bytes)
}

#[cfg(test)]
fn read_record(path: &Path) -> Result<Record, String> {
    storage::load(path)?.0.ok_or("持久远端快照不存在".into())
}

fn fingerprint(remote: &NasRemote) -> Result<String, String> {
    // Older snapshots could omit filtered entries, making an existing
    // remote file indistinguishable from a deletion on the first warm pull.
    let config = serde_json::to_vec(&("include-filtered-metadata-v1", remote.client.transfer_identity(), &remote.filter,
        remote.client.demand_mode, remote.names_enabled)).map_err(|e| e.to_string())?;
    Ok(super::super::remote::digest(&config))
}

fn within(path: &str, parent: &str) -> bool {
    parent.is_empty() || path == parent || path.strip_prefix(parent).is_some_and(|p| p.starts_with('/'))
}

// Start at the first unknown or excluded component. A child event may be
// the only notice for a newly created tree, including its other children.
fn observable_path<'a>(remote: &NasRemote, snapshot: &BTreeMap<String, RemoteEntry>, path: &'a str) -> &'a str {
    for end in path.match_indices('/').map(|(index, _)| index) {
        let parent = &path[..end];
        if !snapshot.get(parent).is_some_and(|entry| entry.is_dir)
            || !remote.accepts_directory(parent) || invalid_observed_name(parent, remote.names_enabled) {
            return parent;
        }
    }
    path
}

pub(super) fn affected_path(path: &str, changes: &BTreeSet<String>) -> bool {
    if changes.contains("") || changes.contains(path) {
        return true;
    }
    path.match_indices('/').any(|(index, _)| changes.contains(&path[..index]))
}

fn remove_descendants(snapshot: &mut BTreeMap<String, RemoteEntry>, path: &str) {
    let prefix = format!("{path}/");
    let descendants: Vec<_> = snapshot.range(prefix.clone()..)
        .take_while(|(path, _)| path.starts_with(&prefix))
        .map(|(path, _)| path.clone())
        .collect();
    for path in descendants {
        snapshot.remove(&path);
    }
}

/// Replace only a successfully listed directory level, preserving unchanged descendants.
fn replace_level(snapshot: &mut BTreeMap<String, RemoteEntry>, parent: &str,
    fresh: BTreeMap<String, RemoteEntry>) -> Vec<String> {
    let old_children: Vec<_> = snapshot.keys().filter(|path|
        path.rsplit_once('/').map_or("", |(p, _)| p) == parent).cloned().collect();
    for old in old_children {
        if !fresh.contains_key(&old) {
            snapshot.remove(&old);
            remove_descendants(snapshot, &old);
        }
    }
    let mut new_directories = Vec::new();
    for (path, entry) in fresh {
        if entry.is_dir && !snapshot.get(&path).is_some_and(|old| old.same_directory_identity(&entry)) {
            remove_descendants(snapshot, &path);
            new_directories.push(path.clone());
        } else if !entry.is_dir {
            remove_descendants(snapshot, &path);
        }
        snapshot.insert(path, entry);
    }
    new_directories
}

/// Why a persisted snapshot cannot be extended and must be discarded.
fn discarded_reason(record: &Record, fingerprint: &str) -> Option<ScanReason> {
    if record.fingerprint != fingerprint {
        return Some(ScanReason::FingerprintChanged);
    }
    record
        .snapshot
        .iter()
        .any(|(path, entry)| path != &entry.path || !valid_observed_relative(path)
            || path.rsplit_once('/').is_some_and(|(parent, _)|
                !record.snapshot.get(parent).is_some_and(|entry| entry.is_dir)))
        .then_some(ScanReason::InvalidSnapshot)
}

/// Why an observation must rebuild before it may serve any snapshot.
/// Several causes can hold at once; the first one listed would force the
/// rebuild even if every other cause were removed. Timer expiry is not one of
/// them: a healthy feed is caught up first and the periodic walk follows as
/// the task's own pass, resumable through its anchor.
fn full_reason(
    record: Option<&Record>,
    discarded: Option<ScanReason>,
    local_full: bool,
    server_reset: bool,
) -> Option<ScanReason> {
    discarded.or(match record {
        None => Some(ScanReason::InitialFull),
        Some(_) if server_reset => Some(ScanReason::FeedReset),
        Some(_) if local_full => Some(ScanReason::LocalJournalFull),
        Some(record) if record.requires_full => Some(ScanReason::ReconcileRequired),
        Some(_) => None,
    })
}

pub(super) fn enabled(remote: &NasRemote) -> bool {
    remote.feed.path.is_some() && !remote.feed.disabled
        && remote.client.server_info().settings.as_ref().is_some_and(|s| s.event_pull)
}

/// The snapshot a previous run persisted, for a first screen to show while the
/// first observation of this run verifies it. Display only: nothing is pulled
/// or listed, and reconciliation still waits for a complete observation.
/// Another configuration's snapshot is not shown as this one's.
pub(super) fn persisted_snapshot(remote: &mut NasRemote) -> Option<BTreeMap<String, RemoteEntry>> {
    if !enabled(remote) {
        return None;
    }
    // The same configuration identity an observation would compare.
    remote.names_enabled = remote.client.name_policy_snapshot().enabled;
    remote.feed.load().ok()?;
    if let Some(path) = &remote.feed.path {
        if storage::check(path, remote.feed.revision.as_deref()).is_err() {
            // Another round changed the storage. The next observation reloads it.
            remote.feed.loaded = false;
            return None;
        }
    }
    let fingerprint = fingerprint(remote).ok()?;
    // A page checkpoint may include only part of a series of changes.
    let record = remote.feed.record.as_ref().filter(|record| !record.pending)?;
    (discarded_reason(record, &fingerprint).is_none()).then(|| record.snapshot.clone())
}

fn expired(record: Option<&Record>) -> bool {
    record.is_some_and(|record| unix_time().saturating_sub(record.full_at) >= FULL_INTERVAL)
}

/// Pull one event page and add its time to the current observation.
fn pull(
    remote: &mut NasRemote,
    epoch: u64,
    cursor: u64,
    full: bool,
) -> Result<Option<PullResponse>, String> {
    pull_with_floor(remote, epoch, cursor, full, None)
}

fn pull_with_floor(
    remote: &mut NasRemote,
    epoch: u64,
    cursor: u64,
    full: bool,
    start_floor: Option<u64>,
) -> Result<Option<PullResponse>, String> {
    let started = Instant::now();
    let reply = remote.client.pull_changes_with_floor(epoch, cursor, full, start_floor);
    remote.scan_stats.stages.event_pull += started.elapsed();
    reply
}

/// Save one verified page and add its time to the current observation.
fn checkpoint(remote: &mut NasRemote, record: &Record) -> Result<(), String> {
    let started = Instant::now();
    let saved = remote.feed.checkpoint(record);
    remote.scan_stats.stages.checkpoint += started.elapsed();
    saved
}

/// Refresh one changed parent under the same rules a full scan applies
/// (M-5): filtered or invalid-observed-name parents never reach
/// `RemoteFs::stat` (no wasted signatures either); a new directory record
/// updates the snapshot's directory identity (birth time); a type change to
/// a file clears the expired descendants before recording the replacement.
/// A missing parent is only ever treated as deletion when the NAS proves the
/// entry absent: errors propagate and leave the snapshot untouched.
pub(super) fn refresh_parent(
    remote: &mut NasRemote,
    record: &mut Record,
    parent: &str,
    failures: &mut ScanFailures,
) -> Result<(), String> {
    // Reuse the full scan's exclusion and observation rules first.
    if !parent.is_empty()
        && (!remote.accepts_directory(parent) || invalid_observed_name(parent, remote.names_enabled))
    {
        return Ok(());
    }
    if !parent.is_empty() {
        let entry = remote.stat_for_feed(parent)?;
        match entry {
            None => {
                // The NAS answered that the path is absent: remove it and its
                // descendants. Errors above propagated without touching it.
                record.snapshot.retain(|p, _| !within(p, parent));
                return Ok(());
            }
            Some(entry) if !entry.is_dir => {
                // A file replaced the directory: clear expired descendants
                // before recording the replacement.
                record.snapshot.retain(|p, _| !within(p, parent));
                record.snapshot.insert(parent.to_owned(), entry);
                return Ok(());
            }
            Some(entry) => {
                // A new directory record refreshes the identity (birth time).
                record.snapshot.insert(parent.to_owned(), entry);
            }
        }
    }
    let level = remote.scan_dirs_observed(std::slice::from_ref(&parent.to_owned().clone()))?;
    if failures.merge(level.failures) { return Ok(()); }
    for directory in replace_level(&mut record.snapshot, parent, level.entries) {
        if !remote.accepts_directory(&directory) || invalid_observed_name(&directory, remote.names_enabled) {
            continue;
        }
        let mut subtree = Scan::default();
        remote.walk(&directory, &mut subtree, Some(&[]))?;
        if failures.merge(subtree.failures) { continue; }
        record.snapshot.extend(subtree.entries);
    }
    Ok(())
}

pub(super) fn scan(remote: &mut NasRemote, startup: bool) -> Result<BTreeMap<String, RemoteEntry>, String> {
    // Every top-level observation reports its own work. A classic walk nested
    // in it must not erase the decision that led there.
    remote.feed_continuation = false;
    remote.start_stats(ScanReason::Undecided);
    remote.names_enabled = remote.client.name_policy_snapshot().enabled;
    let requested = std::mem::take(&mut remote.anti_entropy_requested);
    if !enabled(remote) {
        remote.scan_stats.reason = ScanReason::FeedUnavailable;
        return remote.scan_classic(startup);
    }
    let fingerprint = fingerprint(remote)?;
    let persisted = Instant::now();
    remote.feed.load()?;
    if let Some(path) = &remote.feed.path {
        if let Err(error) = storage::check(path, remote.feed.revision.as_deref()) {
            remote.feed.loaded = false;
            return Err(error);
        }
    }
    remote.scan_stats.stages.checkpoint += persisted.elapsed();
    let discarded = remote
        .feed
        .record
        .as_ref()
        .and_then(|record| discarded_reason(record, &fingerprint));
    if let Some(reason) = discarded {
        remote.scan_stats.reason = reason;
        remote.feed.record = None;
    }
    let initial = remote.feed.record.clone();
    // The task asks for the periodic walk that timer expiry deferred. An
    // unfinished event backlog still comes first: pages precede the walk.
    let walk = requested
        && expired(initial.as_ref())
        && initial.as_ref().is_some_and(|r| !r.pending);
    let full = walk || full_reason(initial.as_ref(), discarded, false, false).is_some();
    let resume = if full { remote.stamps.startup_anchor.clone().filter(|anchor|
        anchor.fingerprint == fingerprint && anchor.at <= unix_time()
            && unix_time().saturating_sub(anchor.at) < FULL_INTERVAL) } else { None };
    let local_cursor = resume.as_ref().map(|anchor| &anchor.local_cursor)
        .or_else(|| initial.as_ref().and_then(|record| record.local_cursor.as_ref()));
    let local = remote.client.local_publications(local_cursor, remote.feed.retry_local.as_ref())?;
    remote.feed.retry_local = Some(local.cursor.clone());
    remote.stamps.retries.retain(|path| !local.new_changes.full && !affected_path(path, &local.new_changes.paths));
    let (epoch, cursor) = resume.as_ref().map(|anchor| (anchor.epoch, anchor.cursor))
        .unwrap_or_else(|| initial.as_ref().map_or((0, 0), |r| (r.epoch, r.cursor)));
    // Full pull carries a start floor in `x-event-start-floor` so an interrupted
    // backlog can later resume from it; delta pulls leave it None.
    let mut start_floor = if full { resume.as_ref().and_then(|a| a.start_floor).or(Some(cursor)) } else { None };
    let fresh_full_no_floor = full && resume.as_ref().is_none() || (full && resume.as_ref().is_some_and(|a| a.start_floor.is_none()));
    if fresh_full_no_floor { start_floor = Some(cursor); }
    let mut reply_opt = pull_with_floor(remote, epoch, cursor, full, start_floor);
    if let (Some(floor), Some(reply)) = (start_floor, reply_opt.as_ref().ok().and_then(|r| r.as_ref())) {
        // Official 0.2.7: restart full pull from beginning when the start floor
        // was garbage-collected by the server or epoch reset made it stale.
        // A first full pull has no prior epoch to compare against: the
        // server's epoch is being learned, not changed. Only a pull with a
        // known epoch (anchor or existing record) can be invalidated by an
        // epoch reset here.
        let epoch_changed = epoch != 0 && reply.epoch != epoch;
        if !full_pull_can_resume(cursor, floor, reply.gc_floor) || epoch_changed {
            remote.stamps_dirty |= !remote.stamps.entries.is_empty();
            remote.stamps.entries.clear();
            start_floor = None;
            reply_opt = pull_with_floor(remote, 0, 0, true, None);
        }
    }
    let Some(mut reply) = reply_opt? else {
        remote.feed.disabled = true;
        remote.scan_stats.reason = ScanReason::FeedUnavailable;
        return remote.scan_classic(startup);
    };
    // A first pull learns the server's epoch; only a known epoch can be
    // reset. Treating the initial 0 -> epoch transition as a reset would mark
    // every fresh feed as rebuilt and suppress the incremental/deferred path.
    let epoch_changed = epoch != 0 && reply.epoch != epoch;
    let reset = full || local.full || reply.reset || epoch_changed;
    let rebuild = full_reason(
        initial.as_ref(),
        discarded,
        local.full,
        reply.reset || epoch_changed,
    );
    match rebuild {
        Some(reason) => remote.scan_stats.reason = reason,
        None if walk => remote.scan_stats.reason = ScanReason::PeriodicFull,
        _ => {}
    }
    // Only a healthy feed serves timer expiry incrementally: the cursor is
    // continuous, the epoch and configuration match and the local journal
    // still covers this client's publications.
    let deferred = !reset && rebuild.is_none() && expired(initial.as_ref());
    // An interrupted walk can lose its anchor (epoch reset, compacted local
    // journal or unknown event). Drain remaining pages just like a fresh walk
    // before treating the head as a complete new anchor.
    let recovered = if let Some(anchor) = &resume {
        recover_startup(remote, anchor, &mut reply, &local.paths, local.full)?
    } else { false };
    if reset && !recovered {
        let mut pull_cursor = if reply.reset || epoch_changed { 0 } else { cursor };
        for page in 0..16 {
            let next = next_cursor(&reply, pull_cursor)?;
            if !reply.more {
                break;
            }
            if page == 15 {
                // This cursor precedes a new full scan. Previous stamps must
                // not gain authority from a newly advanced event anchor.
                remote.stamps_dirty |= !remote.stamps.entries.is_empty();
                remote.stamps.entries.clear();
                let floor = start_floor.unwrap_or(if reply.reset { 0 } else { cursor });
                checkpoint_startup(remote, StartupAnchor { fingerprint: fingerprint.clone(),
                    epoch: reply.epoch, cursor: next, start_floor: Some(floor),
                    at: unix_time(), local_cursor: local.cursor.clone() })?;
                remote.feed_continuation = next > pull_cursor;
                // M-6: a periodic full scan that saved its anchor keeps the
                // anti-entropy request due, so the next round immediately
                // resumes from `resume = Some(anchor)` instead of waiting for
                // a new scheduling trigger. An invalid epoch or a changed
                // configuration still takes the ordinary rebuild path: the
                // anchor's fingerprint and age gates cover that.
                remote.anti_entropy_due |= remote.feed_continuation;
                return Err("同步视图正在构建：全量事件积压，已保存续接位置".into());
            }
            let pull_epoch = reply.epoch;
            let following =
                pull(remote, pull_epoch, next, false)?.ok_or("服务端停止支持变化拉取")?;
            if following.reset || following.epoch != pull_epoch {
                return Err("同步视图正在构建：全量拉取期间服务端版本改变".into());
            }
            pull_cursor = next;
            reply = following;
        }
    }
    if !reset && reply.head == cursor && reply.events.is_empty() && !reply.more
        && local.paths.is_empty() && !local.pending
        && initial.as_ref().is_some_and(|r| !r.pending) {
        remote.anti_entropy_due |= deferred;
        remote.scan_stats.reason = if deferred {
            ScanReason::PeriodicDeferred
        } else {
            ScanReason::WarmNoChange
        };
        return Ok(initial.unwrap().snapshot);
    }
    let mut record = if reset {
        // Anchor before a full scan: modifications during the walk are pulled next time.
        if !recovered {
            remote.stamps_dirty |= !remote.stamps.entries.is_empty();
            remote.stamps.entries.clear();
        }
        if remote.feed.retry_events.is_some_and(|(epoch, _)| epoch != reply.epoch) {
            remote.stamps.retries.clear();
        }
        remote.feed.retry_events = Some((reply.epoch, reply.head));
        // Ordinary and on-demand rebuilds both start from a verified anchor.
        // The directory observer re-lists batches before publishing stamps.
        checkpoint_startup(remote, StartupAnchor { fingerprint: fingerprint.clone(),
            epoch: reply.epoch, cursor: reply.head, start_floor: None, at: unix_time(), local_cursor: local.cursor.clone() })?;
        remote.stamps_dirty |= remote.stamps.set_demand_mode(remote.client.demand_mode);
        let snapshot = super::startup::scan_with_anchor(remote, Some((reply.epoch, reply.head, local.cursor.clone())))?;
        Record { fingerprint, epoch: reply.epoch, cursor: reply.head, full_at: unix_time(),
            requires_full: false, pending: true, local_cursor: Some(local.cursor.clone()), snapshot }
    } else {
        remote.scan_stats.reason = ScanReason::IncrementalChanges;
        initial.expect("a non-full pull has a complete previous snapshot")
    };
    if reset {
        checkpoint(remote, &record)?;
        remote.stamps_dirty |= remote.stamps.startup_anchor.take().is_some();
        reply =
            pull(remote, record.epoch, record.cursor, false)?.ok_or("服务端停止支持变化拉取")?;
    }
    {
        for page in 0..16 {
            if reply.reset || reply.epoch != record.epoch { remote.feed.require_reconcile()?; return Err("远端同步库变化，请重新观察".into()); }
            let cursor = match next_cursor(&reply, record.cursor) {
                Ok(cursor) => cursor, Err(error) => { remote.feed.require_reconcile()?; return Err(error); }
            };
            let root = remote.client.root().to_owned();
            // next_cursor treats seq <= cursor as already processed. Apply
            // the same fence before interpreting paths, including unknown events.
            remote.feed.wake_signatures(&mut remote.stamps.retries, &reply, &root, record.cursor, cursor);
            if let Some(mut paths) = changed_paths_after(&reply, &root, record.cursor) {
                if !reset || local.pending {paths.extend(local.paths.iter().cloned());}
                let paths: BTreeSet<_> = paths.iter()
                    .map(|path| observable_path(remote, &record.snapshot, path).to_owned())
                    .collect();
                let mut parents = BTreeSet::new();
                for path in &paths {
                    parents.insert(path.rsplit_once('/').map_or("", |(p, _)| p).to_owned());
                    if record.snapshot.get(path).is_some_and(|entry| entry.is_dir)
                        && remote.accepts_directory(path) && !invalid_observed_name(path, remote.names_enabled)
                    {
                        parents.insert(path.to_owned());
                    }
                }
                let before = remote.stamps.entries.len();
                remote.stamps.entries.retain(|path, _| !affected_path(path, &paths));
                remote.stamps_dirty |= remote.stamps.entries.len() != before;
                let mut failures = ScanFailures::default();
                for parent in parents {
                    refresh_parent(remote, &mut record, &parent, &mut failures)?;
                }
                failures.finish()?;
            } else {
                // Unknown events are safe invalidations, not invented deletion operations.
                remote.scan_stats.reason = ScanReason::UnknownEvents;
                remote.stamps_dirty |= !remote.stamps.entries.is_empty();
                remote.stamps.entries.clear();
                record.snapshot = remote.scan_classic(false)?;
                record.full_at = unix_time();
            }
            let advanced = cursor > record.cursor;
            record.cursor = cursor;
            record.pending = reply.more || local.pending;
            record.local_cursor = Some(local.cursor.clone());
            checkpoint(remote, &record)?;
            if !reply.more || page == 15 {
                // Pending local publications can remain unresolved across
                // many rounds. Only advancing server pages justify a retry.
                remote.feed_continuation = advanced && reply.more && !local.pending;
                break;
            }
            reply = pull(remote, record.epoch, record.cursor, false)?
                .ok_or("服务端停止支持变化拉取")?;
        }
    }
    if record.pending { return Err("同步视图正在构建：远端事件积压，已保存续接位置".into()); }
    // The walk is owed only once a complete page sequence was actually served
    // while the interval was over.
    remote.anti_entropy_due |= deferred && expired(Some(&record));
    if deferred {
        remote.scan_stats.reason = ScanReason::PeriodicDeferred;
    }
    Ok(record.snapshot)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::client::reconnect_tests::{ScriptedNas, ScriptedNotes, ScriptedPage};
    use std::sync::Arc;

    #[test]
    fn ordinary_nas_size_exclusion_preserves_the_synced_local_copy() {
        use crate::model::Mode;
        use crate::proto::addr::Target;
        use crate::sync::client::{LoginSession, reconnect_tests::{serve_task_control_listing, sync_watch}};
        use crate::sync::runner::{Runner, disk_fixture::DiskRemote};
        use std::{fs, net::TcpListener, time::Duration};

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("local");
        let state = dir.path().join("state");
        let filter = Filter { enable_size_upper: true, size_upper_bound: 10, ..Default::default() };
        let mut runner = Runner::new(&root, &state, "fixture".into(), Mode::TwoWay, filter.clone()).unwrap();
        let mut disk = DiskRemote { file: dir.path().join("remote"), entry: None };
        let local = root.join("large.bin");
        fs::write(&local, b"small").unwrap();
        assert_eq!(runner.run(&mut disk).unwrap().uploaded, 1);

        // A NAS without event pull still returns existence metadata when a
        // previously synced file grows beyond the configured limit.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
        let (finish, done) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let files = serde_json::json!([{"name":"large.bin","size":20,"dir":0,"mtim":2,"btim":1}]);
            let control = serve_task_control_listing(listener.accept().unwrap().0, Default::default(), files);
            let mut event = listener.accept().unwrap().0;
            sync_watch(&mut event);
            drop(listener); // A filtered entry must not trigger a signature request.
            done.recv_timeout(Duration::from_secs(5)).unwrap();
            drop(event);
            control.join().unwrap();
        });
        let login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
        let mut remote = NasRemote::new(SyncClient::connect(login, "/share".into()).unwrap(), filter)
            .persist_stamps(state.join("remote-stamps.json"));
        let result = runner.run(&mut remote);
        // A NAS without change pulls reports why it listed classically, and the
        // runner keeps the timing of the round's own observation.
        let (reason, timed) = (
            remote.scan_stats.reason,
            runner
                .scan_timing()
                .map(|timing| timing.remote_stats.reason),
        );
        drop(remote);
        finish.send(()).unwrap();
        server.join().unwrap();
        assert_eq!(
            (reason, timed),
            (
                ScanReason::FeedUnavailable,
                Some(ScanReason::FeedUnavailable)
            )
        );
        assert_eq!(fs::read(local).ok().as_deref(), Some(&b"small"[..]), "size limit treated as deletion");
        let report = result.unwrap();
        assert_eq!((report.deleted, report.downloaded, report.uploaded, report.failed), (0, 0, 0, 0));
    }

    #[test]
    fn invalidation_matches_only_exact_paths_and_component_ancestors() {
        let changes = BTreeSet::from(["dir".into(), "other/file".into(), "中文/目录".into()]);
        for path in ["dir", "dir/file", "dir/nested/file", "other/file", "other/file/child", "中文/目录/文件"] {
            assert!(affected_path(path, &changes), "{path}");
        }
        for path in ["dir-other/file", "other", "other/file-sibling", "中文/目录邻居/文件", "unrelated"] {
            assert!(!affected_path(path, &changes), "{path}");
        }
        assert!(affected_path("any/path", &BTreeSet::from([String::new()])));
        assert!(!affected_path("any/path", &BTreeSet::new()));
    }

    #[test]
    fn interrupted_event_page_keeps_verified_cursor_and_snapshot_for_retry() {
        interrupted_event_fixture(false, false, false, false);
    }

    #[test]
    fn interrupted_full_scan_followup_keeps_anchor_and_snapshot_for_restart() {
        interrupted_event_fixture(true, false, false, false);
    }

    #[test]
    fn replayed_old_event_does_not_invalidate_a_verified_snapshot_after_restart() {
        interrupted_event_fixture(false, true, false, false);
    }

    #[test]
    fn full_checkpoint_does_not_replay_already_observed_local_publications() {
        interrupted_event_fixture(true, true, true, false);
    }

    #[test]
    fn incomplete_full_pull_does_not_scan_or_replace_the_previous_snapshot() {
        interrupted_event_fixture(true, true, false, true);
    }

    fn interrupted_event_fixture(full: bool, replay: bool, local_publication: bool, catch_up: bool) {
        use crate::sync::client::{LoginSession, SyncClient, reconnect_tests::{frame,send,serve_task_control_counted}};
        use crate::sync::wire::{Context,KeyExchange};
        use crate::proto::{addr::Target,fnos_ws::b64_decode,ws::accept_key};
        use std::{io::{Read,Write},net::TcpListener,time::{Duration,Instant}};
        let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();
        let target=Target{host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
        let (finish,done)=std::sync::mpsc::channel();
        let server=std::thread::spawn(move || {
            let accept=|| {
                let deadline=Instant::now()+Duration::from_secs(5);
                loop {if let Ok((socket,_))=listener.accept(){socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();return socket;}assert!(Instant::now()<deadline,"event fixture accept timed out");std::thread::sleep(Duration::from_millis(2));}
            };
            let directory_reads=std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let control=serve_task_control_counted(accept(),directory_reads.clone());
            let mut event=accept();let mut bytes=Vec::new();
            while !bytes.ends_with(b"\r\n\r\n"){let mut byte=[0];event.read_exact(&mut byte).unwrap();bytes.push(byte[0]);}
            let head=String::from_utf8(bytes).unwrap();
            let header=|name:&str| head.lines().find_map(|line|line.split_once(':').filter(|(key,_)|key.eq_ignore_ascii_case(name)).map(|(_,value)|value.trim())).unwrap();
            write!(event,"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\nx-server-settings: CAEQACAB\r\n\r\n",accept_key(header("Sec-WebSocket-Key"))).unwrap();
            let fixed=Context::fixed().unwrap();let key=fixed.decrypt(&b64_decode(header("x-client")).unwrap()).unwrap();let exchange=KeyExchange::new().unwrap();
            let encrypted=fixed.encrypt(&exchange.public_key).unwrap();let mut peer=vec![0x0a,encrypted.len() as u8];peer.extend(encrypted);let mut envelope=vec![0x12,peer.len() as u8];envelope.extend(peer);send(&mut event,2,&envelope);
            let ctx=exchange.finish(&key).unwrap();assert_eq!(ctx.decrypt(&frame(&mut event).unwrap().1).unwrap(),b"\x1a\x00");send(&mut event,2,&ctx.encrypt(b"\x22\x05\x0a\x03nas").unwrap());assert_eq!(ctx.decrypt(&frame(&mut event).unwrap().1).unwrap(),b"\x2a\x00");
            let watch=ctx.decrypt(&frame(&mut event).unwrap().1).unwrap();assert!(watch.contains(&0x22));send(&mut event,2,&ctx.encrypt(b"\x32\x04\x08\x01\x2a\x00").unwrap());
            let mut cursors=Vec::new();
            for index in 0..if catch_up { 4 } else { 3 } {
                let mut socket=accept();let mut head=Vec::new();
                while !head.ends_with(b"\r\n\r\n"){let mut byte=[0];socket.read_exact(&mut byte).unwrap();head.push(byte[0]);}
                let head=String::from_utf8(head).unwrap();assert!(head.starts_with("POST /sync/event/pull "));
                let header=|name:&str| head.lines().find_map(|line|line.split_once(':').filter(|(key,_)|key.eq_ignore_ascii_case(name)).map(|(_,value)|value.trim())).unwrap();
                cursors.push(header("x-event-cursor").parse::<u64>().unwrap());
                if index==1 {write!(socket,"HTTP/1.1 500 Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();continue;}
                let sequence=if index==0 {6} else if full {8} else {7};
                let head=if full && index>=2 {8} else {7};
                let events=if catch_up && index==3 {vec![]} else if replay {
                    vec![serde_json::json!({"seq":5,"ops_hash":1,"event":{"Remove":[{"File":"/share/gone"}]}}),
                        serde_json::json!({"seq":sequence,"ops_hash":1,"event":{"Create":[{"File":"/outside/real"},1,1]}})]
                } else {vec![serde_json::json!({"seq":sequence,"ops_hash":1,"event":{"Remove":[{"File":"/share/gone"}]}})]};
                let plain=serde_json::json!({"epoch":9,"head":head,"events":events,"more":index==0 && (!full || catch_up),"reset":false}).to_string();
                let body=ctx.encrypt(plain.as_bytes()).unwrap();write!(socket,"HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).unwrap();socket.write_all(&body).unwrap();
            }
            done.recv_timeout(Duration::from_secs(4)).unwrap();drop(event);control.join().unwrap();(cursors,directory_reads.load(std::sync::atomic::Ordering::Relaxed))
        });
        let client=SyncClient::connect(LoginSession::login_password(target,"fixture","fixture").unwrap(),"/share".into()).unwrap();
        let dir=tempfile::tempdir().unwrap();let mut remote=NasRemote::new(client,Default::default()).persist_stamps(dir.path().join("stamps.json"));
        if local_publication { remote.client.local_publications(None, None).unwrap(); }
        let original=Record{fingerprint:fingerprint(&remote).unwrap(),epoch:9,cursor:5,full_at:unix_time(),requires_full:full,pending:false,local_cursor:None,snapshot:BTreeMap::from([("gone".into(),file("gone",false))])};
        save(remote.feed.path.as_ref().unwrap(),&original).unwrap();remote.feed.load().unwrap();
        if local_publication {
            let journal=remote.client.local_journal_for_test().unwrap();
            journal.begin("fixture-owner","/share/gone").unwrap();journal.finish("fixture-owner","/share/gone").unwrap();
        }
        let failed=scan(&mut remote,catch_up);assert!(failed.is_err());
        let persisted = read_record(remote.feed.path.as_ref().unwrap()).unwrap();
        let progress=(persisted.cursor,persisted.pending,persisted.snapshot.is_empty());
        assert_eq!(remote.feed.record.as_ref().unwrap().cursor,persisted.cursor);
        remote.feed.record=None;remote.feed.loaded=false;
        let recovered=scan(&mut remote,catch_up).unwrap();assert_eq!(recovered.is_empty(),!replay || full);
        drop(remote);finish.send(()).unwrap();let (cursors,directory_reads)=server.join().unwrap();
        if catch_up {
            assert_eq!(progress, (5, false, false), "incomplete full pages replaced the previous snapshot");
            assert_eq!(cursors, [5, 6, 5, 8]);
            assert_eq!(directory_reads, 1, "full scan began before the event pages caught up");
            return;
        }
        let anchor=if full {7} else {6};
        assert_eq!(progress,(anchor,true,!replay || full),"verified checkpoint was lost after the next page failed");
        assert_eq!(cursors,[5,anchor,anchor],"restart ignored the durable verified cursor");
        if local_publication {assert_eq!(directory_reads,1,"full snapshot replayed local changes already covered by its anchor");}
    }

    #[test]
    fn full_startup_recovers_verified_stamps_after_disk_restart() {
        startup_recovery_fixture(RecoveryCase::Resume);
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum RecoveryCase { Resume, Reset, Epoch, Path, Unknown, Config, Expired, Backlog, InitialBacklog, CheckpointFailure, Malformed, Paged, Local, InvalidCache, Excluded, FeedHint, ClassicHint, SignatureBackoff,
        Warm, Periodic, PeriodicBacklog, FeedReset, StaleJournal, Fingerprint, NoFeed }

    #[test]
    fn signature_backoff_distinguishes_replayed_events_from_new_same_path_changes() {
        startup_recovery_fixture(RecoveryCase::SignatureBackoff);
    }

    #[test]
    fn authenticated_incremental_page_keeps_unchanged_stamps_despite_a_ws_full_hint() {
        startup_recovery_fixture(RecoveryCase::FeedHint);
    }

    #[test]
    fn classic_scan_still_invalidates_stamps_from_a_ws_full_hint() {
        startup_recovery_fixture(RecoveryCase::ClassicHint);
    }

    #[test]
    fn ordinary_feed_observes_filter_boundaries_without_reading_excluded_subtrees() {
        startup_recovery_fixture(RecoveryCase::Excluded);
    }

    #[test]
    fn full_startup_reset_discards_verified_stamps() { startup_recovery_fixture(RecoveryCase::Reset); }
    #[test]
    fn full_startup_changed_epoch_discards_verified_stamps() { startup_recovery_fixture(RecoveryCase::Epoch); }
    #[test]
    fn full_startup_path_event_discards_unchanged_metadata_stamp() { startup_recovery_fixture(RecoveryCase::Path); }
    #[test]
    fn full_startup_unknown_event_discards_verified_stamps() { startup_recovery_fixture(RecoveryCase::Unknown); }
    #[test]
    fn full_startup_changed_config_discards_verified_stamps() { startup_recovery_fixture(RecoveryCase::Config); }
    #[test]
    fn full_startup_expired_anchor_discards_verified_stamps() { startup_recovery_fixture(RecoveryCase::Expired); }
    #[test]
    fn fix026_d10_periodic_full_backlog_resumes_from_the_saved_anchor() {
        startup_recovery_fixture(RecoveryCase::PeriodicBacklog);
    }
    #[test]
    fn full_startup_backlog_resumes_from_the_last_verified_page_on_disk() {
        startup_recovery_fixture(RecoveryCase::Backlog);
    }
    #[test]
    fn failed_startup_checkpoint_keeps_the_previous_memory_and_disk_anchor() {
        startup_recovery_fixture(RecoveryCase::CheckpointFailure);
    }
    #[test]
    fn initial_full_backlog_persists_empty_stamps_and_resumes_ordinary_scan() {
        startup_recovery_fixture(RecoveryCase::InitialBacklog);
    }
    #[test]
    fn full_startup_malformed_page_never_starts_directory_scan() { startup_recovery_fixture(RecoveryCase::Malformed); }
    #[test]
    fn full_startup_recovers_only_after_all_event_pages() { startup_recovery_fixture(RecoveryCase::Paged); }
    #[test]
    fn full_startup_local_publication_discards_unchanged_metadata_stamp() { startup_recovery_fixture(RecoveryCase::Local); }
    #[test]
    fn full_startup_mismatched_cached_path_is_never_reused() { startup_recovery_fixture(RecoveryCase::InvalidCache); }

    #[test]
    fn warm_startup_reports_no_directory_or_signature_work() {
        startup_recovery_fixture(RecoveryCase::Warm);
    }
    #[test]
    fn expired_interval_is_reported_as_deferred_by_the_first_observation() {
        startup_recovery_fixture(RecoveryCase::Periodic);
    }
    #[test]
    fn server_reset_with_a_persisted_snapshot_is_reported_as_feed_reset() {
        startup_recovery_fixture(RecoveryCase::FeedReset);
    }
    #[test]
    fn compacted_local_journal_is_reported_as_the_full_scan_cause() {
        startup_recovery_fixture(RecoveryCase::StaleJournal);
    }
    #[test]
    fn changed_configuration_is_reported_as_fingerprint_change() {
        startup_recovery_fixture(RecoveryCase::Fingerprint);
    }
    #[test]
    fn server_without_change_pull_is_reported_as_feed_unavailable() {
        startup_recovery_fixture(RecoveryCase::NoFeed);
    }

    struct AntiEntropy {
        remote: NasRemote,
        /// Keeps the directory holding the stamps and the feed on disk.
        #[allow(dead_code)]
        dir: tempfile::TempDir,
        path: PathBuf,
        nas: Arc<ScriptedNas>,
        server: std::thread::JoinHandle<()>,
    }
    impl AntiEntropy {
        fn close(self) -> ScriptedNotes {
            drop(self.remote);
            self.nas.stop();
            self.server.join().unwrap();
            self.nas.notes()
        }
        /// Leave only the durable state a process restart would find.
        fn restart(&mut self) {
            self.remote.feed.record = None;
            self.remote.feed.loaded = false;
            self.remote.stamps = serde_json::from_slice(&std::fs::read(&self.path).unwrap()).unwrap();
            self.remote.stamps_dirty = false;
        }
        fn persisted(&self) -> Record {
            read_record(self.remote.feed.path.as_ref().unwrap()).unwrap()
        }
    }

    fn listed(name: &str, directory: bool) -> serde_json::Value {
        if directory {
            serde_json::json!({"name":name,"dir":1,"size":0,"mtim":1,"btim":9})
        } else {
            serde_json::json!({"name":name,"size":1,"dir":0,"mtim":1,"btim":1})
        }
    }

    /// A remote tree with a persisted snapshot last verified at `full_at`.
    fn anti_entropy_fixture(
        listing: &[(&str, Vec<serde_json::Value>)],
        pages: Vec<ScriptedPage>,
        signatures: Vec<bool>,
    ) -> AntiEntropy {
        use crate::sync::client::{LoginSession, SyncClient, reconnect_tests::serve_scripted_nas};
        use crate::proto::addr::Target;
        use std::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
        let root = format!("/share/startup-{}", crate::sync::client::uuid().unwrap());
        let nas = ScriptedNas::new(pages, signatures);
        let server = serve_scripted_nas(listener, root.clone(),
            listing.iter().map(|(dir, files)| ((*dir).to_owned(), serde_json::Value::Array(files.clone()))).collect(), nas.clone());
        let client = SyncClient::connect(LoginSession::login_password(target, "fixture", "fixture").unwrap(), root).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stamps.json");
        let remote = NasRemote::new(client, Default::default()).persist_stamps(path.clone());
        AntiEntropy { remote, dir, path, nas, server }
    }

    /// Persist a complete snapshot last verified at `full_at`, with stamps.
    fn seed(fixture: &mut AntiEntropy, snapshot: &[(&str, bool)], full_at: u64) {
        let local = fixture.remote.client.local_publications(None, None).unwrap();
        let mut stamps = serde_json::Map::new();
        let mut record = BTreeMap::new();
        for &(name, directory) in snapshot {
            let mut entry = file(name, directory);
            entry.server_revision = Some(crate::sync::remote::ServerRevision { epoch: 9, sync_id: 1 });
            stamps.insert(name.to_owned(), serde_json::json!({"size": 1, "mtime": 1, "btim": 1, "at": unix_time(), "entry": entry}));
            record.insert(name.to_owned(), entry);
        }
        std::fs::write(&fixture.path, serde_json::json!({"demand_mode": false, "entries": stamps}).to_string()).unwrap();
        fixture.remote.stamps = serde_json::from_slice(&std::fs::read(&fixture.path).unwrap()).unwrap();
        save(fixture.remote.feed.path.as_ref().unwrap(), &Record {
            fingerprint: fingerprint(&fixture.remote).unwrap(), epoch: 9, cursor: 5, full_at,
            requires_full: false, pending: false, local_cursor: Some(local.cursor), snapshot: record,
        }).unwrap();
        fixture.remote.feed.load().unwrap();
    }


    #[test]
    #[ignore = "local 10000 entry timing comparison"]
    fn readonly_ten_thousand_restarts_without_kernel_mount() {
        let mut fixture = anti_entropy_fixture(&[], vec![ScriptedPage::quiet(5)], vec![]);
        fixture.remote.set_demand_mode(true);
        let names: Vec<_> = (0..10000).map(|i| format!("sample-{i:05}")).collect();
        let files: Vec<_> = names.iter().map(|name| (name.as_str(), false)).collect();
        seed(&mut fixture, &files, unix_time());
        let remote: crate::sync::remote::SharedRemote = Arc::new(std::sync::Mutex::new(Box::new(fixture.remote)));
        for sample in 0..5 {
            let n = crate::sync::demand::measure_readonly_rounds(fixture.dir.path(), remote.clone(), sample).unwrap();
            assert_eq!(n, 10000);
        }
        drop(remote);
        fixture.nas.stop();
        fixture.server.join().unwrap();
        let notes = fixture.nas.notes();
        assert_eq!((notes.pulls.len(), notes.reads, notes.signatures), (20, 0, 0));
    }

    #[test]
    fn anchored_walk_verifies_outside_events_without_losing_catchup() {
        let foreign = || ScriptedPage {
            events: r#"[{"seq":6,"ops_hash":1,"event":{"File":"/elsewhere/other"}}]"#.into(),
            ..ScriptedPage::quiet(6)
        };
        let mut fixture = anti_entropy_fixture(&[("", vec![listed("a", false)])],
            vec![ScriptedPage::quiet(5), foreign(), foreign()], vec![]);
        fixture.remote.client.test_feed_notice(9, 6);
        let tree = fixture.remote.scan_startup().unwrap();
        assert!(tree.contains_key("a"));
        assert!(fixture.remote.client.changes().take().full);
        assert_eq!(fixture.persisted().cursor, 6);
        let notes = fixture.close();
        assert_eq!(notes.pulls, [("0", "1"), ("5", "0"), ("5", "0")]
            .map(|(cursor, full)| (cursor.to_owned(), full.to_owned())));
        assert_eq!(notes.signatures, 1);
    }

    #[test]
    fn incremental_child_event_discovers_missing_ancestors_and_siblings() {
        let mut fixture = anti_entropy_fixture(&[
            ("", vec![listed("new", true)]),
            ("new", vec![listed("sub", true), listed("sibling", false)]),
            ("new/sub", vec![listed("leaf", false)]),
        ], vec![ScriptedPage {
            events: r#"[{"seq":6,"ops_hash":1,"event":{"File":"{root}/new/sub/leaf"}}]"#.into(),
            ..ScriptedPage::quiet(6)
        }], vec![]);
        seed(&mut fixture, &[], unix_time());
        let tree = fixture.remote.scan().unwrap();
        assert_eq!(fixture.persisted().snapshot, tree);
        let stats = fixture.remote.scan_stats;
        let notes = fixture.close();
        assert_eq!(tree.into_keys().collect::<Vec<_>>(), ["new", "new/sibling", "new/sub", "new/sub/leaf"]);
        assert_eq!(stats.directory_requests, notes.reads as u64);
    }

    #[test]
    fn invalidated_startup_anchor_waits_for_the_last_page_before_walking() {
        let mut fixture = anti_entropy_fixture(&[("", vec![])], vec![
            ScriptedPage {
                events: r#"[{"seq":6,"ops_hash":1,"event":{"File":"{root}/a"}}]"#.into(),
                more: true,
                ..ScriptedPage::quiet(10)
            },
            ScriptedPage { status: 500, ..ScriptedPage::quiet(10) },
        ], vec![]);
        let local = fixture.remote.client.local_publications(None, None).unwrap();
        let anchor = StartupAnchor {
            fingerprint: fingerprint(&fixture.remote).unwrap(),
            epoch: 8, cursor: 20, start_floor: None, at: unix_time(), local_cursor: local.cursor,
        };
        checkpoint_startup(&mut fixture.remote, anchor).unwrap();
        assert!(fixture.remote.scan_startup().is_err());
        assert!(fixture.remote.feed.record.is_none());
        let notes = fixture.close();
        assert_eq!(notes.reads, 0);
        assert_eq!(notes.pulls, [("20".into(), "1".into()), ("0".into(), "1".into())]);
    }

    #[test]
    fn partial_event_checkpoint_is_not_a_display_snapshot() {
        let mut fixture = anti_entropy_fixture(&[], vec![
            ScriptedPage { more: true, ..ScriptedPage::quiet(6) },
            ScriptedPage { status: 500, ..ScriptedPage::quiet(7) },
        ], vec![]);
        seed(&mut fixture, &[("old", false)], unix_time());
        assert!(fixture.remote.scan().is_err());
        assert!(fixture.persisted().pending);
        fixture.restart();
        let displayed = fixture.remote.persisted_snapshot();
        fixture.close();
        assert!(displayed.is_none());
    }

    #[test]
    fn bounded_feed_progress_resumes_full_recovery_and_incremental_pages_once() {
        for warm in [false, true] {
            let mut pages: Vec<_> = (6..=37).map(|head| ScriptedPage {
                more: true, ..ScriptedPage::quiet(head)
            }).collect();
            pages.extend([ScriptedPage::quiet(38), ScriptedPage::quiet(38)]);
            let mut fixture = anti_entropy_fixture(&[("", vec![])], pages, vec![]);
            if warm { seed(&mut fixture, &[], unix_time()); }
            for _ in 0..2 {
                let err = fixture.remote.scan_startup().unwrap_err();
                assert!(crate::sync::client::feed::view_building(&err));
                assert!(fixture.remote.take_feed_continuation());
                assert!(!fixture.remote.take_feed_continuation());
            }
            assert!(fixture.remote.scan_startup().unwrap().is_empty());
            assert_eq!(fixture.persisted().cursor, 38);
            assert!(!fixture.persisted().pending);
            assert!(!fixture.remote.take_feed_continuation());
            fixture.close();
        }
    }

    #[test]
    fn gc_overtaking_a_saved_full_pull_restarts_without_reusing_old_snapshot() {
        let mut pages: Vec<_> = (6..=21).map(|head| ScriptedPage {
            more: true, ..ScriptedPage::quiet(head)
        }).collect();
        pages.extend([
            ScriptedPage { gc_floor: 1, more: true, ..ScriptedPage::quiet(22) },
            ScriptedPage::quiet(22),
        ]);
        let mut fixture = anti_entropy_fixture(&[("", vec![])], pages, vec![]);
        // Model an existing empty stamp file so restart exercises the durable anchor.
        std::fs::write(&fixture.path, r#"{"demand_mode":false,"entries":{}}"#).unwrap();
        assert!(fixture.remote.scan_startup().unwrap_err().contains("同步视图正在构建"));
        let anchor = fixture.remote.stamps.startup_anchor.as_ref().unwrap();
        assert_eq!((anchor.cursor, anchor.start_floor), (21, Some(0)));
        fixture.restart();

        assert!(fixture.remote.scan_startup().unwrap().is_empty());
        assert_eq!(fixture.persisted().cursor, 22);
        assert!(!fixture.persisted().pending);
        let notes = fixture.close();
        let full_pulls: Vec<_> = notes.pulls.iter().zip(&notes.start_floors)
            .filter(|(pull, _)| pull.1 == "1").collect();
        assert_eq!(full_pulls.len(), 3, "expected initial, resumed and restarted full pulls");
        assert_eq!((full_pulls[0].0.0.as_str(), full_pulls[0].1.as_str()), ("0", "0"));
        assert_eq!((full_pulls[1].0.0.as_str(), full_pulls[1].1.as_str()), ("21", "0"));
        assert_eq!((full_pulls[2].0.0.as_str(), full_pulls[2].1.as_str()), ("0", ""));
        assert!(notes.pulls.iter().zip(&notes.start_floors)
            .filter(|(pull, _)| pull.1 == "0").all(|(_, floor)| floor.is_empty()),
            "delta pulls must omit x-event-start-floor");
    }

    #[test]
    fn busy_server_or_unadvanced_page_keeps_normal_poll_delay() {
        for page in [
            ScriptedPage { status: 503, ..ScriptedPage::quiet(5) },
            ScriptedPage { more: true, ..ScriptedPage::quiet(5) },
        ] {
            let mut fixture = anti_entropy_fixture(&[("", vec![])], vec![page], vec![]);
            seed(&mut fixture, &[], unix_time());
            assert!(fixture.remote.scan_startup().is_err());
            assert!(!fixture.remote.take_feed_continuation());
            fixture.close();
        }
    }

    #[test]
    fn mounted_poll_keeps_the_next_startup_warm_and_respects_write_fences() {
        let mut fixture = anti_entropy_fixture(&[("", vec![listed("dir", true)])],
            (0..4).map(|_| ScriptedPage::quiet(5)).collect(), vec![]);
        fixture.remote.set_demand_mode(true);
        seed(&mut fixture, &[("dir", true), ("dir/child", false)], unix_time());
        let dirs = [String::new()];
        for _ in 0..2 {
            fixture.restart();
            assert_eq!(fixture.remote.scan_startup().unwrap().len(), 2);
            assert_eq!(fixture.remote.scan_stats.reason, ScanReason::WarmNoChange);
            let (batch, scope) = crate::sync::demand::observe_round(&mut fixture.remote, &dirs).unwrap();
            assert_eq!(batch.into_keys().collect::<Vec<_>>(), ["dir"]);
            assert_eq!(scope, BTreeSet::from([String::new()]));
            assert_eq!(fixture.remote.scan_stats.reason, ScanReason::WarmNoChange);
            let disk = fixture.persisted();
            assert!(!disk.requires_full && !disk.pending);
            assert_eq!(disk.snapshot.len(), 2);
        }
        let notes = fixture.nas.notes();
        assert_eq!((notes.pulls.len(), notes.reads, notes.signatures), (4, 0, 0));
        fixture.remote.feed.require_reconcile().unwrap();
        assert!(!fixture.remote.supports_feed_observation());
        crate::sync::demand::observe_round(&mut fixture.remote, &dirs).unwrap();
        assert!(fixture.persisted().requires_full);
        let notes = fixture.close();
        assert_eq!((notes.pulls.len(), notes.reads), (4, 1));
    }

    #[test]
    fn mounted_poll_rejects_a_failed_pull_without_falling_back_to_a_listing() {
        let mut fixture = anti_entropy_fixture(&[("", vec![])],
            vec![ScriptedPage { status: 500, ..ScriptedPage::quiet(5) }], vec![]);
        fixture.remote.set_demand_mode(true);
        seed(&mut fixture, &[("kept", false)], unix_time());
        let result = crate::sync::demand::observe_round(&mut fixture.remote, &[String::new()]);
        assert!(result.is_err());
        assert!(fixture.persisted().snapshot.contains_key("kept"));
        let notes = fixture.close();
        assert_eq!((notes.pulls.len(), notes.reads), (1, 0));
    }

    #[test]
    fn timer_expiry_is_served_incrementally_and_walks_only_when_requested() {
        let mut fixture = anti_entropy_fixture(&[("", vec![listed("kept", false)])],
            vec![ScriptedPage::quiet(5), ScriptedPage::quiet(7), ScriptedPage::quiet(7)], vec![]);
        let expired = unix_time() - FULL_INTERVAL - 1;
        seed(&mut fixture, &[("kept", false)], expired);
        // Healthy cursor, no change, interval elapsed: one page answers it.
        let started = unix_time();
        let first = scan(&mut fixture.remote, false).unwrap();
        assert_eq!(first.into_keys().collect::<Vec<_>>(), ["kept"]);
        let stats = fixture.remote.scan_stats;
        assert_eq!(stats.reason, ScanReason::PeriodicDeferred, "timer expiry blocked the observation with a walk");
        assert_eq!((stats.directory_requests, stats.signature_hits, stats.signature_refreshes), (0, 0, 0));
        assert_eq!((fixture.persisted().cursor, fixture.persisted().full_at), (5, expired), "the served page restarted the interval");
        assert!(fixture.remote.stamps.startup_anchor.is_none(), "no walk was anchored");
        assert!(fixture.remote.take_anti_entropy_due(), "the task was not told a walk is owed");

        // The task's own pass runs the walk.
        fixture.remote.request_anti_entropy();
        let walked = scan(&mut fixture.remote, false).unwrap();
        assert_eq!(walked.into_keys().collect::<Vec<_>>(), ["kept"]);
        let stats = fixture.remote.scan_stats;
        assert_eq!(stats.reason, ScanReason::PeriodicFull);
        assert_eq!((stats.directory_requests, stats.signature_refreshes, stats.signature_hits), (2, 1, 0));
        let persisted = fixture.persisted();
        assert_eq!((persisted.cursor, persisted.requires_full, persisted.pending), (7, false, false));
        assert!(persisted.full_at >= started, "the walk did not restart the interval");
        assert!(!fixture.remote.take_anti_entropy_due(), "a finished walk is still owed");
        let notes = fixture.close();
        assert_eq!(notes.pulls, [("5", "0"), ("5", "1"), ("7", "0")].map(|(cursor, full)| (cursor.to_owned(), full.to_owned())));
        assert_eq!((notes.reads, notes.signatures), (2, 1), "the walk must list, verify and re-list once");
    }

    #[test]
    fn anchor_of_a_completed_walk_is_too_old_to_replay_when_the_interval_elapses() {
        let mut fixture = anti_entropy_fixture(&[("", vec![listed("kept", false)])],
            vec![ScriptedPage::quiet(5), ScriptedPage::quiet(7), ScriptedPage::quiet(7)], vec![]);
        let expired = unix_time() - FULL_INTERVAL - 1;
        seed(&mut fixture, &[("kept", false)], expired);
        // A finished walk leaves its anchor on disk until the stamps are next
        // written. It dates from that walk, so it is as old as the interval.
        let local = fixture.remote.client.local_publications(None, None).unwrap();
        let mut stamps: serde_json::Value = serde_json::from_slice(&std::fs::read(&fixture.path).unwrap()).unwrap();
        stamps["startup_anchor"] = serde_json::json!({"fingerprint": fingerprint(&fixture.remote).unwrap(), "epoch": 9,
            "cursor": 5, "at": expired, "local_cursor": local.cursor});
        std::fs::write(&fixture.path, stamps.to_string()).unwrap();
        fixture.remote.stamps = serde_json::from_slice(&std::fs::read(&fixture.path).unwrap()).unwrap();
        assert!(fixture.remote.stamps.startup_anchor.is_some());
        scan(&mut fixture.remote, false).unwrap();
        assert!(fixture.remote.take_anti_entropy_due());
        fixture.remote.request_anti_entropy();
        scan(&mut fixture.remote, false).unwrap();
        let stats = fixture.remote.scan_stats;
        // Only a recent attempt may resume with its verified stamps.
        assert_eq!((stats.reason, stats.signature_hits, stats.signature_refreshes), (ScanReason::PeriodicFull, 0, 1),
            "the deferred walk replayed the stamps of the completed walk");
        let notes = fixture.close();
        assert_eq!(notes.pulls, [("5", "0"), ("5", "1"), ("7", "0")].map(|(cursor, full)| (cursor.to_owned(), full.to_owned())));
    }

    #[test]
    fn persisted_snapshot_is_display_only_and_requires_a_matching_configuration() {
        let mut fixture = anti_entropy_fixture(&[("", vec![listed("kept", false), listed("dir", true)]),
            ("dir", vec![listed("a.bin", false)])], vec![ScriptedPage::quiet(5)], vec![]);
        assert_eq!(persisted_snapshot(&mut fixture.remote), None, "a first run has nothing to show");
        seed(&mut fixture, &[("kept", false), ("dir", true), ("dir/a.bin", false)], unix_time() - 10);
        // The next run starts from the durable state alone.
        fixture.restart();
        let persisted = fixture.persisted();
        // The first screen shows exactly what the last run verified.
        assert_eq!(persisted_snapshot(&mut fixture.remote), Some(persisted.snapshot.clone()));
        // Showing it left the observation untouched: the next page is a quiet one.
        scan(&mut fixture.remote, false).unwrap();
        assert_eq!(fixture.remote.scan_stats.reason, ScanReason::WarmNoChange);
        // A fenced record still shows its last complete view. Only the
        // observation decides what to rebuild.
        fixture.remote.feed.require_reconcile().unwrap();
        assert_eq!(persisted_snapshot(&mut fixture.remote), Some(persisted.snapshot.clone()));
        // Another configuration's snapshot is not shown as this one's, and a
        // feed that cannot resume has no snapshot to vouch for the list.
        crate::sync::remote::RemoteFs::set_demand_mode(&mut fixture.remote, true);
        assert_eq!(persisted_snapshot(&mut fixture.remote), None);
        crate::sync::remote::RemoteFs::set_demand_mode(&mut fixture.remote, false);
        fixture.remote.feed.disabled = true;
        assert_eq!(persisted_snapshot(&mut fixture.remote), None);
        fixture.remote.feed.disabled = false;
        assert_eq!(persisted_snapshot(&mut fixture.remote), Some(persisted.snapshot));
        let notes = fixture.close();
        assert_eq!(notes.pulls, [("5".to_owned(), "0".to_owned())], "the display read pulled a page");
        assert_eq!((notes.reads, notes.signatures), (0, 0), "the display read listed or verified anything");
    }

    #[test]
    fn events_arriving_after_expiry_are_processed_before_the_deferred_walk() {
        let mut fixture = anti_entropy_fixture(&[("", vec![listed("kept", false)])],
            vec![ScriptedPage { events: r#"[{"seq":6,"ops_hash":1,"event":{"Remove":["{root}/gone",1]}}]"#.into(), ..ScriptedPage::quiet(6) },
                ScriptedPage::quiet(7), ScriptedPage::quiet(7)], vec![]);
        seed(&mut fixture, &[("kept", false), ("gone", false)], unix_time() - FULL_INTERVAL - 1);
        let first = scan(&mut fixture.remote, false).unwrap();
        assert_eq!(first.into_keys().collect::<Vec<_>>(), ["kept"], "the event waited for the walk");
        assert_eq!(fixture.remote.scan_stats.reason, ScanReason::PeriodicDeferred);
        assert_eq!(fixture.persisted().cursor, 6);
        assert!(fixture.remote.take_anti_entropy_due());
        fixture.remote.request_anti_entropy();
        scan(&mut fixture.remote, false).unwrap();
        assert_eq!(fixture.remote.scan_stats.reason, ScanReason::PeriodicFull);
        let notes = fixture.close();
        assert_eq!(notes.pulls.iter().map(|pull| pull.0.as_str()).collect::<Vec<_>>(), ["5", "6", "7"]);
        assert_eq!(notes.signatures, 1, "the deferred walk did not verify the remaining file");
    }

    #[test]
    fn interrupted_deferred_walk_keeps_the_complete_view_and_resumes_from_its_anchor() {
        let listing = vec![("", vec![listed("dir1", true), listed("dir2", true)]),
            ("dir1", vec![listed("a", false)]), ("dir2", vec![listed("b", false)])];
        // First visit: warm page, anchor page. The walk fails in dir2.
        // Restart: warm page, resume page, page after the resumed walk.
        let mut fixture = anti_entropy_fixture(&listing,
            vec![ScriptedPage::quiet(5), ScriptedPage::quiet(7), ScriptedPage::quiet(5), ScriptedPage::quiet(7), ScriptedPage::quiet(7)], vec![true, false, true]);
        seed(&mut fixture, &[("dir1", true), ("dir1/a", false), ("dir2", true), ("dir2/b", false)],
            unix_time() - FULL_INTERVAL - 1);
        scan(&mut fixture.remote, false).unwrap();
        assert!(fixture.remote.take_anti_entropy_due());
        fixture.remote.request_anti_entropy();
        assert!(scan(&mut fixture.remote, false).is_err(), "a failed signature completed the walk");
        // The complete view and its cursor remain the durable baseline, while
        // the anchor and the verified directory are what the restart resumes.
        let persisted = fixture.persisted();
        assert_eq!((persisted.cursor, persisted.snapshot.len()), (5, 4), "a partial walk replaced the complete view");
        let stamps: Stamps = serde_json::from_slice(&std::fs::read(&fixture.path).unwrap()).unwrap();
        assert_eq!(stamps.startup_anchor.as_ref().map(|anchor| anchor.cursor), Some(7));
        assert!(stamps.entries.contains_key("dir1/a"), "the verified directory was lost");
        assert!(!stamps.entries.contains_key("dir2/b"), "an unverified signature was kept");

        fixture.restart();
        let first = scan(&mut fixture.remote, false).unwrap();
        assert_eq!(first.len(), 4);
        assert_eq!(fixture.remote.scan_stats.reason, ScanReason::PeriodicDeferred);
        assert_eq!(fixture.remote.scan_stats.directory_requests, 0, "the pending anchor delayed the first observation");
        assert!(fixture.remote.take_anti_entropy_due());
        fixture.remote.request_anti_entropy();
        let walked = scan(&mut fixture.remote, false).unwrap();
        assert_eq!(walked.len(), 4);
        let stats = fixture.remote.scan_stats;
        assert_eq!((stats.reason, stats.signature_hits, stats.signature_refreshes), (ScanReason::PeriodicFull, 1, 1));
        assert_eq!(fixture.persisted().cursor, 7);
        let notes = fixture.close();
        assert_eq!(notes.signatures, 3, "one per attempt of each file: a once, b twice");
    }

    #[test]
    fn epoch_change_during_a_deferred_observation_rebuilds_before_it_is_served() {
        let mut fixture = anti_entropy_fixture(&[("", vec![listed("kept", false)])],
            vec![ScriptedPage { epoch: 10, ..ScriptedPage::quiet(9) }, ScriptedPage { epoch: 10, ..ScriptedPage::quiet(9) }], vec![]);
        seed(&mut fixture, &[("kept", false)], unix_time() - FULL_INTERVAL - 1);
        let observed = scan(&mut fixture.remote, false).unwrap();
        assert_eq!(observed.into_keys().collect::<Vec<_>>(), ["kept"]);
        let stats = fixture.remote.scan_stats;
        assert_eq!(stats.reason, ScanReason::FeedReset);
        assert_eq!((stats.directory_requests, stats.signature_refreshes), (2, 1), "a changed epoch was served from the old snapshot");
        assert_eq!((fixture.persisted().epoch, fixture.persisted().cursor), (10, 9));
        assert!(!fixture.remote.take_anti_entropy_due());
        let notes = fixture.close();
        assert_eq!(notes.pulls, [("5", "0"), ("9", "0")].map(|(cursor, full)| (cursor.to_owned(), full.to_owned())));
    }

    #[test]
    fn failed_backlog_page_of_a_deferred_observation_is_retried_before_the_walk() {
        let backlog = r#"[{"seq":SEQ,"ops_hash":1,"event":{"Create":[{"File":"/outside/real"},1,1]}}]"#;
        let mut fixture = anti_entropy_fixture(&[("", vec![listed("kept", false)])],
            vec![ScriptedPage { events: backlog.replace("SEQ", "6"), more: true, ..ScriptedPage::quiet(100) },
                ScriptedPage { status: 500, ..ScriptedPage::quiet(100) },
                ScriptedPage { events: backlog.replace("SEQ", "7"), ..ScriptedPage::quiet(100) },
                ScriptedPage::quiet(100), ScriptedPage::quiet(100)], vec![]);
        seed(&mut fixture, &[("kept", false)], unix_time() - FULL_INTERVAL - 1);
        assert!(scan(&mut fixture.remote, false).is_err());
        assert!(!fixture.remote.take_anti_entropy_due(), "an incomplete page authorized the walk");
        let persisted = fixture.persisted();
        assert_eq!((persisted.cursor, persisted.pending), (6, true), "the verified page was not kept for the retry");
        scan(&mut fixture.remote, false).unwrap();
        assert_eq!(fixture.remote.scan_stats.reason, ScanReason::PeriodicDeferred);
        assert!(fixture.remote.take_anti_entropy_due());
        fixture.remote.request_anti_entropy();
        scan(&mut fixture.remote, false).unwrap();
        assert_eq!(fixture.remote.scan_stats.reason, ScanReason::PeriodicFull);
        let notes = fixture.close();
        assert_eq!(notes.pulls.iter().map(|pull| pull.0.as_str()).collect::<Vec<_>>(), ["5", "6", "6", "100", "100"]);
    }

    #[test]
    fn compacted_local_journal_still_rebuilds_within_the_observation() {
        let mut fixture = anti_entropy_fixture(&[("", vec![listed("kept", false)])],
            vec![ScriptedPage::quiet(7), ScriptedPage::quiet(7)], vec![]);
        seed(&mut fixture, &[("kept", false)], unix_time() - FULL_INTERVAL - 1);
        // A local cursor from before the journal was compacted no longer
        // proves which paths this client published.
        let compacted = serde_json::from_value(serde_json::json!({"generation": "compacted", "sequence": 1})).unwrap();
        fixture.remote.feed.record.as_mut().unwrap().local_cursor = Some(compacted);
        let observed = scan(&mut fixture.remote, false).unwrap();
        assert_eq!(observed.into_keys().collect::<Vec<_>>(), ["kept"]);
        let stats = fixture.remote.scan_stats;
        assert_eq!(stats.reason, ScanReason::LocalJournalFull);
        assert_eq!((stats.directory_requests, stats.signature_refreshes), (2, 1), "a compacted journal was served incrementally");
        assert!(!fixture.remote.take_anti_entropy_due());
    }

    #[test]
    fn pending_local_publication_is_reobserved_before_the_deferred_walk() {
        let mut fixture = anti_entropy_fixture(&[("", vec![listed("kept", false), listed("mine", false)])],
            vec![ScriptedPage::quiet(5), ScriptedPage::quiet(7), ScriptedPage::quiet(7)], vec![]);
        seed(&mut fixture, &[("kept", false)], unix_time() - FULL_INTERVAL - 1);
        // This client published a file after the snapshot's local cursor.
        let path = format!("{}/mine", fixture.remote.client.root());
        let journal = fixture.remote.client.local_journal_for_test().unwrap();
        journal.begin("deferred-owner", &path).unwrap();
        journal.finish("deferred-owner", &path).unwrap();
        let observed = scan(&mut fixture.remote, false).unwrap();
        assert_eq!(observed.into_keys().collect::<Vec<_>>(), ["kept", "mine"], "the publication waited for the walk");
        let stats = fixture.remote.scan_stats;
        assert_eq!(stats.reason, ScanReason::PeriodicDeferred);
        // The published level is listed again, and its new signature lists
        // the level once more on its own behalf.
        assert_eq!((stats.directory_requests, stats.signature_refreshes), (2, 1), "the published level was not observed again");
        assert!(fixture.remote.take_anti_entropy_due());
        fixture.remote.request_anti_entropy();
        scan(&mut fixture.remote, false).unwrap();
        assert_eq!(fixture.remote.scan_stats.reason, ScanReason::PeriodicFull);
        let notes = fixture.close();
        assert_eq!(notes.signatures, 3, "mine once in the page, then both files in the walk");
    }

    #[test]
    fn legacy_record_without_optional_fields_is_served_before_its_walk() {
        let mut fixture = anti_entropy_fixture(&[("", vec![listed("kept", false)])],
            vec![ScriptedPage::quiet(5), ScriptedPage::quiet(7), ScriptedPage::quiet(7)], vec![]);
        // A record written before `pending` and `local_cursor` existed.
        let mut legacy = serde_json::to_value(Record {
            fingerprint: fingerprint(&fixture.remote).unwrap(), epoch: 9, cursor: 5,
            full_at: unix_time() - FULL_INTERVAL - 1, requires_full: false, pending: false,
            local_cursor: None, snapshot: BTreeMap::from([("kept".into(), file("kept", false))]),
        }).unwrap();
        legacy.as_object_mut().unwrap().remove("pending");
        legacy.as_object_mut().unwrap().remove("local_cursor");
        std::fs::write(fixture.remote.feed.path.as_ref().unwrap(), legacy.to_string()).unwrap();
        std::fs::write(&fixture.path, serde_json::json!({"demand_mode": false, "entries": {}}).to_string()).unwrap();
        fixture.remote.stamps = serde_json::from_slice(&std::fs::read(&fixture.path).unwrap()).unwrap();
        let first = scan(&mut fixture.remote, false).unwrap();
        assert_eq!(first.into_keys().collect::<Vec<_>>(), ["kept"]);
        assert_eq!(fixture.remote.scan_stats.reason, ScanReason::PeriodicDeferred, "a migrated record was blocked by a walk");
        assert!(fixture.remote.take_anti_entropy_due());
        fixture.remote.request_anti_entropy();
        scan(&mut fixture.remote, false).unwrap();
        assert_eq!(fixture.remote.scan_stats.reason, ScanReason::PeriodicFull);
    }

    #[test]
    fn scan_reason_reports_the_first_cause_that_alone_forces_a_complete_walk() {
        let now = unix_time();
        let record = |full_at: u64, requires_full: bool| Record {
            fingerprint: "task".into(),
            epoch: 9,
            cursor: 5,
            full_at,
            requires_full,
            pending: false,
            local_cursor: None,
            snapshot: BTreeMap::new(),
        };
        let fresh = record(now, false);
        let expired = record(now - FULL_INTERVAL, false);
        // Nothing forces a complete walk: the snapshot is extended incrementally.
        assert_eq!(full_reason(Some(&fresh), None, false, false), None);
        assert_eq!(
            full_reason(Some(&record(now, true)), None, false, false),
            Some(ScanReason::ReconcileRequired)
        );
        // Timer expiry alone no longer forces the rebuild; a healthy feed is
        // served first and the walk is deferred to the task's next pass.
        assert_eq!(full_reason(Some(&expired), None, false, false), None);
        assert!(super::expired(Some(&expired)) && !super::expired(Some(&fresh)));
        assert_eq!(
            full_reason(None, None, false, false),
            Some(ScanReason::InitialFull)
        );
        assert_eq!(
            full_reason(Some(&fresh), None, true, false),
            Some(ScanReason::LocalJournalFull)
        );
        assert_eq!(
            full_reason(Some(&fresh), None, false, true),
            Some(ScanReason::FeedReset)
        );
        // When several causes hold, the one that would still force the walk by
        // itself wins.
        assert_eq!(
            full_reason(Some(&expired), None, true, true),
            Some(ScanReason::FeedReset)
        );
        assert_eq!(
            full_reason(Some(&expired), None, true, false),
            Some(ScanReason::LocalJournalFull)
        );
        assert_eq!(
            full_reason(Some(&record(now - FULL_INTERVAL, true)), None, false, false),
            Some(ScanReason::ReconcileRequired)
        );
        // The first scan is initial even when the server also resets, and a
        // discarded snapshot explains itself.
        assert_eq!(
            full_reason(None, None, true, true),
            Some(ScanReason::InitialFull)
        );
        assert_eq!(
            full_reason(
                Some(&fresh),
                Some(ScanReason::FingerprintChanged),
                true,
                true
            ),
            Some(ScanReason::FingerprintChanged)
        );
        assert_eq!(
            full_reason(None, Some(ScanReason::InvalidSnapshot), false, false),
            Some(ScanReason::InvalidSnapshot)
        );
    }

    #[test]
    fn discarded_snapshot_distinguishes_configuration_change_from_inconsistent_path() {
        let mut record = Record {
            fingerprint: "task".into(),
            epoch: 9,
            cursor: 5,
            full_at: 1,
            requires_full: false,
            pending: false,
            local_cursor: None,
            snapshot: BTreeMap::from([("kept".into(), file("kept", false))]),
        };
        assert_eq!(discarded_reason(&record, "task"), None);
        record.snapshot.insert("missing/child".into(), file("missing/child", false));
        assert_eq!(discarded_reason(&record, "task"), Some(ScanReason::InvalidSnapshot));
        record.snapshot.remove("missing/child");
        assert_eq!(
            discarded_reason(&record, "other-task"),
            Some(ScanReason::FingerprintChanged)
        );
        record.snapshot.get_mut("kept").unwrap().path = "different".into();
        assert_eq!(
            discarded_reason(&record, "task"),
            Some(ScanReason::InvalidSnapshot)
        );
        record.fingerprint = "other-task".into();
        assert_eq!(
            discarded_reason(&record, "task"),
            Some(ScanReason::FingerprintChanged)
        );
    }

    fn startup_recovery_fixture(case: RecoveryCase) {
        use crate::sync::client::{LoginSession, SyncClient, reconnect_tests::{frame,send,serve_task_control_listing}};
        use crate::sync::wire::{Context,KeyExchange};
        use crate::proto::{addr::Target,fnos_ws::b64_decode,ws::accept_key};
        use std::{io::{Read,Write},net::TcpListener,time::{Duration,Instant}};
        let listener=TcpListener::bind("127.0.0.1:0").unwrap();listener.set_nonblocking(true).unwrap();
        let target=Target{host:"127.0.0.1".into(),port:listener.local_addr().unwrap().port(),https:false};
        let root=format!("/share/startup-{}",crate::sync::client::uuid().unwrap());
        let server_root=root.clone();
        let (finish,done)=std::sync::mpsc::channel();
        let server=std::thread::spawn(move || {
            let accept=|| {
                let deadline=Instant::now()+Duration::from_secs(5);
                loop {if let Ok((socket,_))=listener.accept(){socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();return socket;}assert!(Instant::now()<deadline,"startup fixture accept timed out");std::thread::sleep(Duration::from_millis(2));}
            };
            let reads=std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let server_reads=reads.clone();
            let mut files = vec![serde_json::json!({"name":"kept","size":1,"dir":0,"mtim":1,"btim":1})];
            if case == RecoveryCase::Excluded {
                files.push(serde_json::json!({"name":".private","dir":1,"size":0,"mtim":1,"btim":1}));
            }
            let control=serve_task_control_listing(accept(),reads,serde_json::Value::Array(files));
            let mut event=accept();let mut bytes=Vec::new();
            while !bytes.ends_with(b"\r\n\r\n"){let mut byte=[0];event.read_exact(&mut byte).unwrap();bytes.push(byte[0]);}
            let head=String::from_utf8(bytes).unwrap();
            let header=|name:&str| head.lines().find_map(|line|line.split_once(':').filter(|(key,_)|key.eq_ignore_ascii_case(name)).map(|(_,value)|value.trim())).unwrap();
            write!(event,"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\nx-server-settings: CAEQACAB\r\n\r\n",accept_key(header("Sec-WebSocket-Key"))).unwrap();
            let fixed=Context::fixed().unwrap();let key=fixed.decrypt(&b64_decode(header("x-client")).unwrap()).unwrap();let exchange=KeyExchange::new().unwrap();
            let encrypted=fixed.encrypt(&exchange.public_key).unwrap();let mut peer=vec![0x0a,encrypted.len() as u8];peer.extend(encrypted);let mut envelope=vec![0x12,peer.len() as u8];envelope.extend(peer);send(&mut event,2,&envelope);
            let ctx=exchange.finish(&key).unwrap();assert_eq!(ctx.decrypt(&frame(&mut event).unwrap().1).unwrap(),b"\x1a\x00");send(&mut event,2,&ctx.encrypt(b"\x22\x05\x0a\x03nas").unwrap());assert_eq!(ctx.decrypt(&frame(&mut event).unwrap().1).unwrap(),b"\x2a\x00");
            let watch=ctx.decrypt(&frame(&mut event).unwrap().1).unwrap();assert!(watch.contains(&0x22));send(&mut event,2,&ctx.encrypt(b"\x32\x04\x08\x01\x2a\x00").unwrap());
            if case == RecoveryCase::SignatureBackoff {
                // A failed page is replayed from the committed cursor. Add a
                // sibling event, then a genuinely new event for the same file.
                let mut pulls = 0usize;
                let mut requests = Vec::new();
                let deadline = Instant::now() + Duration::from_secs(10);
                loop {
                    assert!(Instant::now() < deadline);
                    let Ok((mut socket, _)) = listener.accept() else {
                        if done.recv_timeout(Duration::from_millis(2)).is_ok() { break; }
                        continue;
                    };
                    socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
                    let mut bytes = Vec::new();
                    while !bytes.ends_with(b"\r\n\r\n") {
                        let mut byte = [0];
                        socket.read_exact(&mut byte).unwrap();
                        bytes.push(byte[0]);
                    }
                    let head = String::from_utf8(bytes).unwrap();
                    if head.starts_with("GET /sync/upload ") {
                        requests.push((format!("signature after pull {pulls}"), None));
                        write!(socket, "HTTP/1.1 503 Busy\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                        continue;
                    }
                    assert!(head.starts_with("POST /sync/event/pull "));
                    assert!(head.to_lowercase().contains("x-event-cursor: 5\r\n"));
                    pulls += 1;
                    let events: Vec<_> = ["kept", "gone/child", "kept"].iter()
                        .take(pulls.saturating_sub(1).clamp(1, 3)).enumerate().map(|(n, path)| {
                            serde_json::json!({"seq":6+n,"ops_hash":1,
                                "event":{"Remove":[format!("{server_root}/{path}"),1]}})
                        }).collect();
                    let reply = serde_json::json!({"epoch":9,"head":5+events.len(),
                        "events":events,"more":false,"reset":false});
                    let body = ctx.encrypt(reply.to_string().as_bytes()).unwrap();
                    write!(socket, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
                    socket.write_all(&body).unwrap();
                }
                drop(event);
                control.join().unwrap();
                return (requests, server_reads.load(std::sync::atomic::Ordering::Relaxed));
            }
            let mut requests=Vec::new();
            let limit=if case==RecoveryCase::Epoch {3} else if matches!(case,RecoveryCase::FeedHint|RecoveryCase::ClassicHint|RecoveryCase::Warm|RecoveryCase::Periodic|RecoveryCase::NoFeed) {1} else if matches!(case,RecoveryCase::Backlog|RecoveryCase::InitialBacklog|RecoveryCase::PeriodicBacklog) {18} else if case==RecoveryCase::CheckpointFailure {16} else if case==RecoveryCase::Paged {3} else {2};
            for index in 0..limit {
                let mut socket=accept();let mut head=Vec::new();
                while !head.ends_with(b"\r\n\r\n"){let mut byte=[0];socket.read_exact(&mut byte).unwrap();head.push(byte[0]);}
                let head=String::from_utf8(head).unwrap();
                let header=|name:&str| head.lines().find_map(|line|line.split_once(':').filter(|(key,_)|key.eq_ignore_ascii_case(name)).map(|(_,value)|value.trim()));
                requests.push((head.lines().next().unwrap().to_owned(),header("x-event-cursor").map(str::to_owned)));
                // The NAS stops offering change pulls mid-session.
                if case == RecoveryCase::NoFeed && index == 0 {
                    write!(
                        socket,
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                    .unwrap();
                    continue;
                }
                if !head.starts_with("POST /sync/event/pull ") {write!(socket,"HTTP/1.1 500 Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();break;}
                let sequence=6+index;
                let more=(matches!(case,RecoveryCase::Backlog|RecoveryCase::InitialBacklog|RecoveryCase::CheckpointFailure|RecoveryCase::PeriodicBacklog) && index<16) || (index==0 && matches!(case,RecoveryCase::Malformed|RecoveryCase::Paged));
                let events=if index==0 && case==RecoveryCase::Path {vec![serde_json::json!({"seq":6,"ops_hash":1,"event":{"Remove":[{"File":format!("{server_root}/kept")}]}})]}
                    else if case==RecoveryCase::FeedHint {vec![serde_json::json!({"seq":6,"ops_hash":1,"event":{"Remove":[format!("{server_root}/gone"),1]}})]}
                    else if index==1 && case==RecoveryCase::Excluded {vec![
                        serde_json::json!({"seq":8,"ops_hash":1,"event":{"Create":[{"File":format!("{server_root}/.private/nested")},1,1]}}),
                        serde_json::json!({"seq":9,"ops_hash":1,"event":{"Remove":[format!("{server_root}/gone"),1]}})]}
                    else if index==0 && matches!(case,RecoveryCase::Backlog|RecoveryCase::CheckpointFailure|RecoveryCase::PeriodicBacklog) {vec![serde_json::json!({"seq":6,"ops_hash":1,"event":{"Remove":[{"File":format!("{server_root}/invalidated")}]}})]}
                    else if index==0 && case==RecoveryCase::Unknown {vec![serde_json::json!({"seq":6,"ops_hash":1,"event":{"Unrecognized":[]}})]}
                    else if more || case==RecoveryCase::Paged {vec![serde_json::json!({"seq":sequence,"ops_hash":1,"event":{"Create":[{"File":"/outside/real"},1,1]}})]} else {vec![]};
                let head=if matches!(case,RecoveryCase::Warm|RecoveryCase::Periodic) {5} else if case==RecoveryCase::Malformed && index==1 {5} else if matches!(case,RecoveryCase::Backlog|RecoveryCase::InitialBacklog|RecoveryCase::CheckpointFailure|RecoveryCase::PeriodicBacklog) {100} else if case==RecoveryCase::Paged {10} else if case==RecoveryCase::Excluded && index==1 {9} else {7};
                let plain=serde_json::json!({"epoch":if case==RecoveryCase::Epoch {10} else {9},"head":head,"events":events,
                    "more":more,"reset":matches!(case,RecoveryCase::Reset|RecoveryCase::FeedReset)}).to_string();
                let body=ctx.encrypt(plain.as_bytes()).unwrap();write!(socket,"HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).unwrap();socket.write_all(&body).unwrap();
            }
            done.recv_timeout(Duration::from_secs(4)).unwrap();drop(event);control.join().unwrap();(requests,server_reads.load(std::sync::atomic::Ordering::Relaxed))
        });
        let client=SyncClient::connect(LoginSession::login_password(target,"fixture","fixture").unwrap(),root.clone()).unwrap();
        let dir=tempfile::tempdir().unwrap();let path=dir.path().join("stamps.json");let mut remote=NasRemote::new(client,Default::default()).persist_stamps(path.clone());
        if case == RecoveryCase::Excluded {
            remote.filter = Filter { enable_size_lower: true, size_lower_bound: 2, ..Default::default() };
            let snapshot = remote.scan().unwrap();
            drop(remote);
            finish.send(()).unwrap();
            let (requests, reads) = server.join().unwrap();
            assert_eq!(requests.len(), 2);
            assert_eq!(reads, 2, "only the root should be listed on initial scan and root event");
            assert_eq!(snapshot.into_keys().collect::<Vec<_>>(), [".private", "kept"]);
            return;
        }
        let local=remote.client.local_publications(None, None).unwrap();let mut kept=file("kept",false);
        if case==RecoveryCase::InvalidCache {kept.path="different".into();}
        kept.server_revision=Some(crate::sync::remote::ServerRevision{epoch:9,sync_id:1});
        let mut saved=serde_json::json!({"demand_mode":false,"entries":{"kept":{"size":1,"mtime":1,"btim":1,"at":unix_time(),"entry":kept}},
            "startup_anchor":{"fingerprint":if matches!(case,RecoveryCase::Config|RecoveryCase::InitialBacklog) {"other-task".into()} else {fingerprint(&remote).unwrap()},"epoch":9,"cursor":5,
                "at":if case==RecoveryCase::Expired {unix_time()-FULL_INTERVAL-1} else {unix_time()},"local_cursor":local.cursor}});
        if matches!(case, RecoveryCase::Backlog | RecoveryCase::CheckpointFailure) {
            let mut invalidated = saved["entries"]["kept"].clone();
            invalidated["entry"]["path"] = serde_json::json!("invalidated");
            saved["entries"]["invalidated"] = invalidated;
        }
        if case==RecoveryCase::Local {let journal=remote.client.local_journal_for_test().unwrap();
            let owner=format!("startup-owner-{}",crate::sync::client::uuid().unwrap());
            journal.begin(&owner,&format!("{root}/kept")).unwrap();journal.finish(&owner,&format!("{root}/kept")).unwrap();}
        // A finished snapshot has already consumed its startup anchor.
        let finished = matches!(
            case,
            RecoveryCase::Warm
                | RecoveryCase::Periodic
                | RecoveryCase::FeedReset
                | RecoveryCase::StaleJournal
                | RecoveryCase::Fingerprint
                | RecoveryCase::NoFeed
        );
        if finished {
            saved.as_object_mut().unwrap().remove("startup_anchor");
        }
        std::fs::write(&path,saved.to_string()).unwrap();
        remote.stamps=serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        if matches!(case, RecoveryCase::FeedHint | RecoveryCase::ClassicHint | RecoveryCase::SignatureBackoff) || finished {
            if case != RecoveryCase::ClassicHint {
                // A local cursor from before the journal was compacted no longer
                // proves which paths this client published.
                let mut compacted = serde_json::to_value(&local.cursor).unwrap();
                compacted["generation"] = "compacted".into();
                let original = Record {
                    fingerprint: if case == RecoveryCase::Fingerprint {
                        "other-task".into()
                    } else {
                        fingerprint(&remote).unwrap()
                    },
                    epoch: 9,
                    cursor: 5,
                    full_at: if matches!(case, RecoveryCase::Periodic | RecoveryCase::PeriodicBacklog) {
                        unix_time() - FULL_INTERVAL - 1
                    } else {
                        unix_time()
                    },
                    requires_full: false,
                    pending: false,
                    local_cursor: Some(if case == RecoveryCase::StaleJournal {
                        serde_json::from_value(compacted).unwrap()
                    } else {
                        local.cursor.clone()
                    }),
                    snapshot: BTreeMap::from([("kept".into(), kept)]),
                };
                save(remote.feed.path.as_ref().unwrap(), &original).unwrap();
            }
            if case == RecoveryCase::SignatureBackoff {
                let journal = remote.client.local_journal_for_test().unwrap();
                let owner = crate::sync::client::uuid().unwrap();
                for round in 0..7 {
                    if matches!(round, 4 | 6) {
                        let path = if round == 4 { "gone" } else { "kept" };
                        let path = format!("{root}/{path}");
                        journal.begin(&owner, &path).unwrap();
                        journal.finish(&owner, &path).unwrap();
                    }
                    let error = remote.scan().unwrap_err();
                    assert!(error.contains("HTTP 503"), "{error}");
                    let saved = read_record(remote.feed.path.as_ref().unwrap()).unwrap();
                    assert_eq!(saved.cursor, 5);
                    assert!(saved.snapshot.contains_key("kept"));
                }
                drop(remote);
                finish.send(()).unwrap();
                let (requests, reads) = server.join().unwrap();
                assert_eq!(requests, [1, 4, 7].map(|pull| (format!("signature after pull {pull}"), None)));
                // Seven root listings and three signature rechecks. The root
                // listing already covers the missing ancestor of gone/child.
                assert_eq!(reads, 10);
                return;
            }
            if matches!(case, RecoveryCase::FeedHint | RecoveryCase::ClassicHint) {
                remote.client.changes().rescan();
            }
        }
        if case == RecoveryCase::PeriodicBacklog {
            // The periodic expiry asks for a walk through the task's own
            // scheduling flag: no other full-scan trigger is provided.
            crate::sync::remote::RemoteFs::request_anti_entropy(&mut remote);
        }
        if case == RecoveryCase::CheckpointFailure {
            remote.stamps_file = Some(dir.path().to_owned());
        }
        let observed = Instant::now();
        let mut result=if case==RecoveryCase::ClassicHint {remote.scan_classic(false)} else {scan(&mut remote,case!=RecoveryCase::InitialBacklog)};
        let wall = observed.elapsed();
        if case == RecoveryCase::FeedHint {
            assert!(remote.client.changes().take().full, "feed consumed a pending scheduling hint");
            assert!(remote.client.changes().take_stamps().full, "feed consumed the classic fallback's hint");
        }
        if case == RecoveryCase::CheckpointFailure {
            assert!(result.is_err());
            assert_eq!(remote.stamps.startup_anchor.as_ref().unwrap().cursor, 5);
            assert!(!remote.stamps.entries.contains_key("invalidated"));
            assert!(remote.stamps_dirty);
            let persisted: Stamps = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            assert_eq!(persisted.startup_anchor.unwrap().cursor, 5);
            assert!(persisted.entries.contains_key("invalidated"));
        }
        let backlog_checkpoint = if matches!(case,RecoveryCase::Backlog|RecoveryCase::InitialBacklog|RecoveryCase::PeriodicBacklog) {
            assert!(result.as_ref().is_err_and(|err| crate::sync::client::view_building(err)));
            let persisted: Stamps = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            let checkpoint = (persisted.startup_anchor.as_ref().unwrap().cursor,
                persisted.entries.contains_key("invalidated"));
            if case == RecoveryCase::PeriodicBacklog {
                // M-6: the periodic walk that saved its anchor keeps the
                // anti-entropy request due so the next round consumes it.
                assert!(remote.anti_entropy_requested() || remote.take_anti_entropy_due(),
                    "the interrupted periodic walk was not kept due");
            }
            remote.stamps = persisted;
            remote.stamps_dirty = false;
            result = scan(&mut remote, case!=RecoveryCase::InitialBacklog);
            Some(checkpoint)
        } else { None };
        let hits=remote.scan_stats.signature_hits;
        let stats = remote.scan_stats;
        let remote_due=remote.take_anti_entropy_due();
        drop(remote);finish.send(()).unwrap();let (requests,reads)=server.join().unwrap();
        if case == RecoveryCase::FeedHint {
            assert!(result.is_ok(), "full WS hint discarded an unchanged stamp: {result:?}");
            assert_eq!(
                stats.reason,
                ScanReason::IncrementalChanges,
                "an incremental page was not reported as such"
            );
            assert_eq!(hits,1);assert_eq!(reads,1);assert_eq!(requests.len(),1);
            assert_eq!(requests[0].1.as_deref(),Some("5"));
            return;
        } else if case == RecoveryCase::ClassicHint {
            assert!(result.is_err());assert_eq!(hits,0);assert_eq!(reads,2);
            assert_eq!(requests.len(),1);assert!(requests[0].0.contains("/sync/upload"));
            return;
        } else if case == RecoveryCase::InitialBacklog {
            assert_eq!(backlog_checkpoint, Some((21, false)));
            assert_eq!(requests[16].1.as_deref(), Some("21"));
            assert!(requests[17].0.contains("/sync/upload"), "unverified old stamps were reused");
            let interrupted: Stamps = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            assert_eq!(interrupted.startup_anchor.unwrap().cursor, 100,
                "ordinary scan lost the caught-up anchor when the first signature failed");
            assert_eq!(reads, 1, "ordinary scan redundantly listed the directory before the first signature");
            assert_eq!(hits, 0);
            assert!(result.is_err());
        } else if case == RecoveryCase::PeriodicBacklog {
            assert_eq!(backlog_checkpoint, Some((21, false)), "16 committed pages must checkpoint cursor 21");
            assert_eq!(requests[16].1.as_deref(), Some("21"), "the next periodic scan replayed page one");
            assert_eq!(requests[17].1.as_deref(), Some("100"));
            assert_eq!(reads, 1, "the directory should be scanned once after catching up");
            assert_eq!(hits, 1);
            assert_eq!(result.unwrap().into_keys().collect::<Vec<_>>(), ["kept"]);
        } else if case == RecoveryCase::Backlog {
            assert_eq!(backlog_checkpoint, Some((21, false)));
            assert_eq!(requests[16].1.as_deref(), Some("21"), "the next scan replayed page one");
            assert_eq!(requests[17].1.as_deref(), Some("100"));
            assert_eq!(reads, 1, "the directory should be scanned once after catching up");
            assert_eq!(hits, 1);
            assert_eq!(result.unwrap().into_keys().collect::<Vec<_>>(), ["kept"]);
        } else if matches!(case,RecoveryCase::Malformed|RecoveryCase::CheckpointFailure) {
            assert!(result.is_err());assert_eq!(reads,0,"unverified event pages started a directory scan");
            assert!(requests.iter().all(|request|request.0.starts_with("POST /sync/event/pull ")));
        } else if matches!(case,RecoveryCase::Resume|RecoveryCase::Paged) {
            assert!(result.is_ok(),"disk restart lost verified startup cache: {result:?}; requests={requests:?}");assert_eq!(hits,1);assert_eq!(result.unwrap().len(),1);
        } else if case == RecoveryCase::Epoch {
            assert!(result.is_err());
            assert_eq!(requests.len(), 3);
            assert!(requests[1].0.starts_with("POST /sync/event/pull "), "epoch reset did not restart the full pull");
            assert!(requests[2].0.contains("/sync/upload"), "the stale stamp was reused after epoch reset");
        } else if matches!(case, RecoveryCase::Warm | RecoveryCase::Periodic) {
            assert_eq!(result.unwrap().into_keys().collect::<Vec<_>>(), ["kept"]);
            // The log form of a warm reconnect claims no listing or signature
            // work, and its stages nest inside the wall time of the scan.
            // An expired interval is served the same way; only its reason
            // tells that the task still owes the periodic walk.
            assert_eq!(
                (reads, requests.len(), hits),
                (0, 1, 0),
                "a warm reconnect listed a directory"
            );
            assert_eq!(
                remote_due,
                case == RecoveryCase::Periodic,
                "the task was told the wrong walk is owed"
            );
            let logged = serde_json::to_value(stats).unwrap();
            assert_eq!(
                logged["reason"],
                if case == RecoveryCase::Warm { "warm_no_change" } else { "periodic_deferred" }
            );
            for key in [
                "directory_requests",
                "signature_hits",
                "signature_refreshes",
            ] {
                assert_eq!(logged[key], 0, "{key}");
            }
            for stage in ["directory_ms", "signature_ms"] {
                assert_eq!(logged["stages_ms"][stage], 0, "{stage}");
            }
            assert!(
                stats.stages.event_pull
                    + stats.stages.directory
                    + stats.stages.signature
                    + stats.stages.checkpoint
                    <= wall
            );
        } else if case == RecoveryCase::NoFeed {
            assert_eq!(result.unwrap().into_keys().collect::<Vec<_>>(), ["kept"]);
            // The classic fallback still reuses a verified stamp: the root is
            // listed once and no signature is requested again.
            assert_eq!((reads, hits, stats.signature_refreshes), (1, 1, 0));
            assert_eq!(
                requests.len(),
                1,
                "change pulls were asked for again after the NAS stopped offering them"
            );
            assert!(requests[0].0.starts_with("POST /sync/event/pull "));
            assert_eq!(stats.stages.signature, Duration::ZERO);
        } else {assert!(result.is_err(),"invalidated cache was reused");assert_eq!(hits,0);assert!(requests[1].0.contains("/sync/upload"));}
        let first=if matches!(case,RecoveryCase::Config|RecoveryCase::Expired|RecoveryCase::InitialBacklog|RecoveryCase::Fingerprint) {"0"} else {"5"};
        assert_eq!(requests[0].1.as_deref(),Some(first),"restart ignored the persisted event anchor");
        if case==RecoveryCase::Paged {assert_eq!(requests[1].1.as_deref(),Some("6"));assert_eq!(requests[2].1.as_deref(),Some("10"));}
        // The reason is the branch that decided, never the error that ended the scan.
        let expected = match case {
            RecoveryCase::Resume
            | RecoveryCase::Reset
            | RecoveryCase::Epoch
            | RecoveryCase::Expired
            | RecoveryCase::Config => Some(ScanReason::InitialFull),
            RecoveryCase::FeedHint => Some(ScanReason::IncrementalChanges),
            RecoveryCase::Warm => Some(ScanReason::WarmNoChange),
            RecoveryCase::Periodic => Some(ScanReason::PeriodicDeferred),
            RecoveryCase::FeedReset => Some(ScanReason::FeedReset),
            RecoveryCase::StaleJournal => Some(ScanReason::LocalJournalFull),
            RecoveryCase::Fingerprint => Some(ScanReason::FingerprintChanged),
            RecoveryCase::NoFeed => Some(ScanReason::FeedUnavailable),
            _ => None,
        };
        if let Some(expected) = expected {
            assert_eq!(stats.reason, expected, "{case:?}");
        }
    }

    fn file(path: &str, directory: bool) -> RemoteEntry {
        RemoteEntry { content_hash: None, path: path.into(), is_dir: directory, directory_birth_time: directory.then_some(9),
            server_revision: None, size: 1, mtime: 1, fingerprint: "known".into(),
            version: 1, content_version: 1, generation: 1 }
    }

    /// A real client on a loopback scripted NAS: enough sessions for NasRemote
    /// construction and the incremental refresh in unit tests. Returns the
    /// client and the fixture handle to stop after the assertions.
    fn feed_unit_client() -> (crate::sync::client::SyncClient, std::sync::Arc<ScriptedNas>, std::thread::JoinHandle<()>) {
        use crate::sync::client::{LoginSession, SyncClient, reconnect_tests::{ScriptedNas, ScriptedPage, serve_scripted_nas}};
        use crate::proto::addr::Target;
        use std::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let target = Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
        let nas = ScriptedNas::new(vec![ScriptedPage::quiet(6)], vec![]);
        let listing = std::collections::BTreeMap::from([
            (String::new(), serde_json::json!([])),
        ]);
        let server = serve_scripted_nas(listener.try_clone().unwrap(), "/share".into(), listing, nas.clone());
        let login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
        let client = SyncClient::connect(login, "/share".into()).unwrap();
        (client, nas, server)
    }

    // ------------------------------------------------------------------
    // D09: the incremental parent refresh follows the full-scan rules.
    // ------------------------------------------------------------------
    #[test]
    fn fix026_d09_excluded_or_invalid_parent_never_reaches_stat() {
        use crate::model::Filter;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        // The exclusion rules of a full scan: the blocked directory is
        // filtered and the trailing-dot name is an invalid observed name.
        let (client, nas, server) = feed_unit_client();
        let mut remote = NasRemote::new(client,
            Filter { excluded_dirs: vec!["blocked".into()], ..Default::default() });
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        remote.stat_hook_for_test = Some(Arc::new(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
            panic!("excluded or invalid parents must never reach stat")
        }));
        let mut record = Record {
            fingerprint: "fixture".into(), epoch: 9, cursor: 5, full_at: unix_time(),
            requires_full: false, pending: false, local_cursor: None,
            snapshot: BTreeMap::from([("blocked".into(), file("blocked", true))]),
        };
        for parent in ["blocked", "a/../b"] {
            refresh_parent(&mut remote, &mut record, parent, &mut ScanFailures::default()).unwrap();
        }
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        nas.stop(); server.join().unwrap();
    }

    #[test]
    fn fix026_d09_new_directory_record_updates_identity_and_type_change_clears_descendants() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (client, nas, server) = feed_unit_client();
        let mut remote = NasRemote::new(client, Default::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        // stat answers: a fresh directory for "dir" (birth time 10), a file
        // where a directory used to be for "swap".
        remote.stat_hook_for_test = Some(Arc::new(move |parent| {
            counter.fetch_add(1, Ordering::Relaxed);
            match parent {
                "dir" => {
                    let mut entry = file("dir", true);
                    entry.directory_birth_time = Some(10);
                    Ok(Some(entry))
                }
                "swap" => Ok(Some(file("swap", false))),
                _ => Ok(None),
            }
        }));
        let mut record = Record {
            fingerprint: "fixture".into(), epoch: 9, cursor: 5, full_at: unix_time(),
            requires_full: false, pending: false, local_cursor: None,
            snapshot: BTreeMap::from([
                ("dir".into(), file("dir", true)),
                ("dir/child".into(), file("dir/child", false)),
                ("swap".into(), file("swap", true)),
                ("swap/child".into(), file("swap/child", false)),
            ]),
        };
        refresh_parent(&mut remote, &mut record, "dir", &mut ScanFailures::default()).unwrap();
        let updated = record.snapshot.get("dir").unwrap();
        assert!(updated.is_dir);
        assert_eq!(updated.directory_birth_time, Some(10), "the directory identity must be refreshed");
        // The empty fixture listing proves the child gone: the level walk
        // owns descendants, stat only refreshed the identity above. Either
        // way the snapshot never keeps stale unverified children.

        refresh_parent(&mut remote, &mut record, "swap", &mut ScanFailures::default()).unwrap();
        assert!(!record.snapshot.get("swap").unwrap().is_dir, "the file replacement must be recorded");
        assert!(record.snapshot.get("swap/child").is_none(), "expired descendants must be cleared");
        assert!(calls.load(Ordering::Relaxed) >= 2);
        nas.stop(); server.join().unwrap();
    }

    #[test]
    fn successful_level_keeps_unchanged_descendants_and_removes_only_proven_missing_children() {
        let mut snapshot = BTreeMap::from([
            ("root/keep".into(), file("root/keep", true)),
            ("root/keep/child".into(), file("root/keep/child", false)),
            ("root/gone".into(), file("root/gone", true)),
            ("root/gone/child".into(), file("root/gone/child", false)),
            ("root/gone-sibling".into(), file("root/gone-sibling", true)),
            ("root/gone-sibling/child".into(), file("root/gone-sibling/child", false)),
            ("root/replaced".into(), file("root/replaced", true)),
            ("root/replaced/child".into(), file("root/replaced/child", false)),
            ("root/type-change".into(), file("root/type-change", true)),
            ("root/type-change/child".into(), file("root/type-change/child", false)),
            ("root-other/file".into(), file("root-other/file", false)),
        ]);
        let mut replaced = file("root/replaced", true);
        replaced.directory_birth_time = Some(10);
        let fresh = BTreeMap::from([
            ("root/keep".into(), file("root/keep", true)),
            ("root/gone-sibling".into(), file("root/gone-sibling", true)),
            ("root/replaced".into(), replaced),
            ("root/type-change".into(), file("root/type-change", false)),
            ("root/new".into(), file("root/new", true)),
        ]);
        assert_eq!(replace_level(&mut snapshot, "root", fresh), ["root/new", "root/replaced"]);
        assert_eq!(snapshot.into_keys().collect::<Vec<_>>(), [
            "root-other/file", "root/gone-sibling", "root/gone-sibling/child", "root/keep",
            "root/keep/child", "root/new", "root/replaced", "root/type-change",
        ]);
    }

    #[test]
    fn independent_feed_writers_cannot_replace_a_newer_verified_page() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("remote-feed.json");
        let mut writer = Feed { path: Some(path.clone()), ..Default::default() };
        let mut record = Record { fingerprint: "task".into(), epoch: u64::MAX, cursor: 5,
            full_at: 1, requires_full: false, pending: false, local_cursor: None,
            snapshot: BTreeMap::from([("keep".into(), file("keep", false))]) };
        writer.checkpoint(&record).unwrap();
        let mut stale = Feed { path: Some(path.clone()), ..Default::default() };
        stale.load().unwrap();
        record.cursor = 6;
        record.pending = true;
        record.snapshot.insert("new".into(), file("new", false));
        writer.checkpoint(&record).unwrap();
        assert!(stale.require_reconcile().is_err(), "old adapter replaced the newer page");
        let stale_page=stale.record.clone().unwrap();
        assert!(stale.checkpoint(&stale_page).is_err(),"reloading gave a rejected old page fresh authority");
        let mut restarted = Feed { path: Some(path), ..Default::default() };
        restarted.load().unwrap();
        let restored = restarted.record.unwrap();
        assert_eq!((restored.epoch, restored.cursor, restored.pending), (u64::MAX, 6, true));
        assert_eq!(restored.snapshot, record.snapshot);
    }

    #[test]
    fn sqlite_page_failure_rolls_back_path_changes_and_both_cursors() {
        let dir = tempfile::tempdir().unwrap(); let path = dir.path().join("feed.json");
        let mut feed = Feed { path: Some(path.clone()), ..Default::default() };
        let old = Record { fingerprint: "task".into(), epoch: u64::MAX, cursor: 5,
            full_at: 1, requires_full: false, pending: false, local_cursor: None,
            snapshot: BTreeMap::from([("kept".into(),file("kept",false)),("gone".into(),file("gone",false))]) };
        feed.checkpoint(&old).unwrap();
        let connection = rusqlite::Connection::open(path.with_extension("sqlite3")).unwrap();
        connection.execute_batch("CREATE TRIGGER fail_checkpoint BEFORE UPDATE ON checkpoint BEGIN SELECT RAISE(ABORT,'fixture write failure'); END;").unwrap();
        let mut page = old.clone(); page.cursor=6; page.pending=true; page.snapshot.remove("gone");
        page.snapshot.insert("new".into(),file("new",false));
        assert!(feed.checkpoint(&page).is_err());
        let restored = read_record(&path).unwrap();
        assert_eq!((restored.epoch,restored.cursor,restored.pending),(u64::MAX,5,false));
        assert_eq!(restored.local_cursor,old.local_cursor);
        assert_eq!(restored.snapshot,old.snapshot);
        assert_eq!(feed.record.as_ref().unwrap().cursor,5);
        connection.execute_batch("DROP TRIGGER fail_checkpoint;").unwrap();
        feed.load().unwrap();
        feed.checkpoint(&page).unwrap();
        let restored = read_record(&path).unwrap();
        assert_eq!((restored.cursor,restored.pending),(6,true));
        assert_eq!(restored.snapshot,page.snapshot);
    }

    #[test]
    fn sqlite_single_path_page_keeps_unchanged_rows_and_verified_hash_enrichment() {
        let dir = tempfile::tempdir().unwrap(); let path = dir.path().join("feed.json");
        let mut feed = Feed { path: Some(path.clone()), ..Default::default() };
        let mut old = Record { fingerprint: "task".into(), epoch: 9, cursor: 5,
            full_at: 1, requires_full: false, pending: false, local_cursor: None,
            snapshot: BTreeMap::from([("kept".into(),file("kept",false)),("changed".into(),file("changed",false))]) };
        feed.checkpoint(&old).unwrap();
        let connection = rusqlite::Connection::open(path.with_extension("sqlite3")).unwrap();
        connection.execute_batch("CREATE TRIGGER keep_row BEFORE UPDATE ON entries WHEN OLD.path='kept' BEGIN SELECT RAISE(ABORT,'unchanged row rewritten'); END;").unwrap();
        old.cursor=6;
        let hash = crate::sync::remote::ContentHash::parse(&"a".repeat(64)).unwrap();
        old.snapshot.get_mut("changed").unwrap().content_hash=Some(hash.clone());
        feed.checkpoint(&old).unwrap();
        let restored=read_record(&path).unwrap();
        assert_eq!(restored.cursor,6);
        assert_eq!(restored.snapshot["changed"].content_hash,Some(hash));
        assert_eq!(restored.snapshot["kept"],file("kept",false));
    }

    #[test]
    fn sqlite_migration_preserves_legacy_bytes_pending_and_rejects_a_later_old_writer() {
        let dir=tempfile::tempdir().unwrap(); let path=dir.path().join("feed.json");
        let old=Record { fingerprint:"task".into(),epoch:u64::MAX,cursor:5,full_at:1,
            requires_full:false,pending:true,local_cursor:None,
            snapshot:BTreeMap::from([("kept".into(),file("kept",false))]) };
        save(&path,&old).unwrap(); let bytes=std::fs::read(&path).unwrap();
        let restored=read_record(&path).unwrap();
        assert_eq!((restored.epoch,restored.cursor,restored.pending),(u64::MAX,5,true));
        assert!(!path.exists());
        let backup=path.with_extension(format!("before-sqlite-{}.json",crate::sync::remote::digest(&bytes)));
        assert_eq!(std::fs::read(backup).unwrap(),bytes);
        let mut newer=old.clone();newer.cursor=6;
        save(&path,&newer).unwrap();
        assert!(read_record(&path).unwrap_err().contains("旧版客户端"));
        assert_eq!(std::fs::read(&path).unwrap(),serde_json::to_vec(&newer).unwrap());
        std::fs::remove_file(&path).unwrap();
        assert_eq!(read_record(&path).unwrap().cursor,5);
    }

    #[test]
    fn page_checkpoint_rename_failure_preserves_previous_memory_and_durable_progress() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("feed.json");
        let original = Record { fingerprint: "task".into(), epoch: 9, cursor: 5,
            full_at: 1, requires_full: false, pending: false, local_cursor: None,
            snapshot: BTreeMap::from([("gone".into(), file("gone", false))]) };
        save(&path, &original).unwrap();
        let mut feed = Feed { path: Some(path.clone()), ..Default::default() };feed.load().unwrap();
        feed.path=Some(dir.path().to_owned());
        let mut page = original; page.cursor = 6; page.pending = true; page.snapshot.clear();
        assert!(feed.checkpoint(&page).is_err());
        let memory = feed.record.as_ref().unwrap();
        let disk = read_record(&path).unwrap();
        for record in [memory, &disk] {
            assert_eq!((record.cursor, record.pending), (5, false));
            assert!(record.snapshot.contains_key("gone"));
        }
        feed.path = Some(path.clone()); feed.load().unwrap();feed.checkpoint(&page).unwrap();
        let restored = read_record(&path).unwrap();
        assert_eq!((restored.cursor, restored.pending), (6, true));
        assert!(restored.snapshot.is_empty());
    }

    #[test]
    fn sqlite_migration_retries_after_backup_failure_without_losing_the_source() {
        let dir=tempfile::tempdir().unwrap(); let path=dir.path().join("feed.json");
        let old=Record { fingerprint:"task".into(),epoch:9,cursor:5,full_at:1,
            requires_full:false,pending:true,local_cursor:None,
            snapshot:BTreeMap::from([("kept".into(),file("kept",false))]) };
        save(&path,&old).unwrap(); let bytes=std::fs::read(&path).unwrap();
        let backup=path.with_extension(format!("before-sqlite-{}.json",crate::sync::remote::digest(&bytes)));
        std::fs::create_dir(&backup).unwrap();
        let mut feed=Feed { path:Some(path.clone()),..Default::default() };
        assert!(feed.load().is_err());
        assert!(!feed.loaded);assert!(feed.record.is_none());
        assert_eq!(std::fs::read(&path).unwrap(),bytes);
        std::fs::remove_dir(&backup).unwrap();
        feed.load().unwrap();
        let restored=feed.record.unwrap();
        assert_eq!((restored.cursor,restored.pending),(5,true));
        assert_eq!(restored.snapshot,old.snapshot);
        assert_eq!(std::fs::read(backup).unwrap(),bytes);
        assert!(!path.exists());
    }

    #[test]
    fn sqlite_deleted_snapshot_row_is_an_error_and_does_not_install_an_empty_view() {
        let dir=tempfile::tempdir().unwrap(); let path=dir.path().join("feed.json");
        let mut feed=Feed { path:Some(path.clone()),..Default::default() };
        let record=Record { fingerprint:"task".into(),epoch:9,cursor:5,full_at:1,
            requires_full:false,pending:false,local_cursor:None,
            snapshot:BTreeMap::from([("kept".into(),file("kept",false))]) };
        feed.checkpoint(&record).unwrap();
        let connection=rusqlite::Connection::open(path.with_extension("sqlite3")).unwrap();
        connection.execute("DELETE FROM entries",[]).unwrap();
        let mut restarted=Feed { path:Some(path),..Default::default() };
        assert!(restarted.load().unwrap_err().contains("条目缺失"));
        assert!(restarted.record.is_none());assert!(!restarted.loaded);
    }

    #[test]
    #[ignore="Measures local 10k snapshot persistence; no NAS network timing"]
    fn sqlite_ten_thousand_snapshot_single_change_write_cost() {
        use std::time::Instant;
        fn io() -> BTreeMap<String,u64> {
            std::fs::read_to_string("/proc/thread-self/io").unwrap().lines()
                .filter_map(|line| line.split_once(':').and_then(|(key,value)|value.trim().parse().ok().map(|v|(key.to_owned(),v)))).collect()
        }
        let dir=tempfile::tempdir().unwrap(); let path=dir.path().join("feed.json");
        let record=Record { fingerprint:"task".into(),epoch:9,cursor:5,full_at:1,
            requires_full:false,pending:false,local_cursor:None,
            snapshot:(0..10000).map(|i| {let path=format!("file-{i:05}");(path.clone(),file(&path,false))}).collect() };
        let mut page=record.clone();page.cursor=6;page.pending=true;
        page.snapshot.get_mut("file-05000").unwrap().mtime=2;
        let mut feed=Feed { path:Some(path.clone()),..Default::default() };
        feed.checkpoint(&record).unwrap();
        let before=io();let began=Instant::now();
        feed.checkpoint(&page).unwrap();
        let sqlite_us=began.elapsed().as_micros();let after=io();
        let sqlite: BTreeMap<_,_>=after.iter().map(|(k,v)|(k.clone(),v-before[k])).collect();
        let json_path=dir.path().join("legacy.json");
        save(&json_path,&record).unwrap();
        let before=io();let began=Instant::now();save(&json_path,&page).unwrap();
        let json_us=began.elapsed().as_micros();let after=io();
        let json: BTreeMap<_,_>=after.iter().map(|(k,v)|(k.clone(),v-before[k])).collect();
        assert_eq!(read_record(&path).unwrap().snapshot,page.snapshot);
        assert!(sqlite["wchar"] < json["wchar"] / 10,"single path page rewrote a full snapshot");
        println!("{}",serde_json::json!({"files":10000,"changed_paths":1,"sqlite_us":sqlite_us,"json_us":json_us,"sqlite_io":sqlite,"json_io":json,"units":"local thread I/O counters; excludes NAS and concurrent threads"}));
    }

    #[test]
    fn mutation_before_first_pull_fences_the_previous_disk_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("feed.json");
        let record = Record { fingerprint: "task".into(), epoch: 9, cursor: 7,
            full_at: 1, requires_full: false, pending: false, local_cursor: None,
            snapshot: BTreeMap::from([("old".into(), file("old", false))]) };
        save(&path, &record).unwrap();
        // Reconnect, then rename or approve a deletion before the first pull.
        let mut feed = Feed { path: Some(path.clone()), ..Default::default() };
        feed.require_reconcile().unwrap();
        let disk = read_record(&path).unwrap();
        assert!(disk.requires_full, "restart would reuse a pre-mutation snapshot");
        assert_eq!(disk.cursor, 7);
        assert!(disk.snapshot.contains_key("old"));
    }

    #[test]
    fn malformed_persisted_feed_stops_before_an_empty_snapshot_can_be_used() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("remote-feed.json");
        std::fs::write(&path, b"{\"cursor\":").unwrap();
        let mut feed = Feed { path: Some(path), ..Default::default() };
        let error = feed.load().unwrap_err();
        assert!(error.contains("快照编码无效"));
        assert!(!feed.loaded, "a corrupt cache must remain uncommitted in memory");
        assert!(feed.record.is_none());
    }

    #[test]
    fn repeated_mutations_do_not_rewrite_a_fenced_snapshot_until_the_next_checkpoint() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("feed.json");
        let record = Record { fingerprint: "task".into(), epoch: 9, cursor: 7,
            full_at: 1, requires_full: false, pending: false, local_cursor: None,
            snapshot: BTreeMap::from([("old".into(), file("old", false))]) };
        let mut feed = Feed { path: Some(path.clone()), ..Default::default() };
        feed.checkpoint(&record).unwrap();
        for cursor in [7, 8] {
            feed.require_reconcile().unwrap();
            let first = std::fs::File::open(path.with_extension("sqlite3")).unwrap();
            let disk = read_record(&path).unwrap();
            assert!(disk.requires_full);
            assert_eq!(disk.cursor, cursor);
            let connection=rusqlite::Connection::open(path.with_extension("sqlite3")).unwrap();
            connection.execute_batch("CREATE TRIGGER no_second_fence BEFORE UPDATE ON checkpoint BEGIN SELECT RAISE(ABORT,'duplicate fence'); END;").unwrap();
            feed.require_reconcile().unwrap();
            connection.execute_batch("DROP TRIGGER no_second_fence;").unwrap();
            assert_eq!(first.metadata().unwrap().ino(), std::fs::metadata(path.with_extension("sqlite3")).unwrap().ino(),
                "second mutation replaced an already durable fence");
            feed.checkpoint(&Record { cursor: cursor + 1, ..record.clone() }).unwrap();
        }
    }

    #[test]
    fn failed_fence_save_must_be_retried_before_any_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let record = Record { fingerprint: "task".into(), epoch: 1, cursor: 7,
            full_at: 1, requires_full: false, pending: false, local_cursor: None, snapshot: BTreeMap::new() };
        let mut feed = Feed { path: Some(dir.path().to_owned()), record: Some(record), ..Default::default() };
        assert!(feed.require_reconcile().is_err());
        assert!(feed.require_reconcile().is_err(), "a previous failed save cannot authorize mutation");
    }

    #[test]
    fn mutation_fence_and_cursor_snapshot_survive_restart_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("feed.json");
        let record = Record { fingerprint: "task".into(), epoch: u64::MAX, cursor: 7,
            full_at: 1, requires_full: false, pending: false, local_cursor: None, snapshot: BTreeMap::from([("a".into(), file("a", false))]) };
        save(&path, &record).unwrap();
        let mut feed = Feed { path: Some(path.clone()), record: Some(record), ..Default::default() };
        feed.require_reconcile().unwrap();
        let restored = read_record(&path).unwrap();
        assert!(restored.requires_full);
        assert_eq!((restored.epoch, restored.cursor), (u64::MAX, 7));
        assert_eq!(restored.snapshot["a"].fingerprint, "known");
    }

    #[test]
    #[ignore = "Requires private NAS account; probes epoch mismatch/restart without changing the server database"]
    fn live_026_epoch_reset_and_restart_reconcile_only_verified_directory_changes() {
        use crate::sync::client::{SyncClient, uuid};
        // Environment credentials keep the password out of every file.
        let (auth, target) = crate::sync::nas_remote::live_performance_tests::live_account();
        let login = auth.login().unwrap();
        let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
        let evidence = PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
        std::fs::create_dir_all(&evidence).unwrap();
        let name = format!("fnsync-epoch-restart-{}", uuid().unwrap());
        let isolated = format!("{root}/{name}");
        std::fs::write(evidence.join("nas-path.txt"), &isolated).unwrap();
        let mut parent = SyncClient::connect(login.clone(), root.clone()).unwrap();
        parent.mkdir_new(&isolated).unwrap();
        let result = (|| -> Result<(), String> {
            let mut writer = SyncClient::connect(login.clone(), isolated.clone())?;
            writer.upload_new(&format!("{isolated}/keep.txt"), b"before", 1)?;
            writer.upload_new(&format!("{isolated}/gone.txt"), b"delete only this fixture", 1)?;
            let local = tempfile::tempdir().map_err(|e|e.to_string())?;
            let stamps = local.path().join("remote-stamps.json");
            let mut remote = NasRemote::new(SyncClient::connect(login.clone(), isolated.clone())?, Default::default()).persist_stamps(stamps.clone());
            let first = remote.scan_startup()?;
            if first.len() != 2 || !first.contains_key("keep.txt") || !first.contains_key("gone.txt") { return Err("initial epoch fixture not fully observed".into()); }
            let original = read_record(&local.path().join("remote-feed.json"))?;
            let wrong_epoch = original.epoch ^ u64::MAX;
            let reset = remote.client.pull_changes(wrong_epoch, original.cursor, false)?.ok_or("reset pull unavailable")?;
            std::fs::write(evidence.join("epoch-mismatch-response.json"),serde_json::to_vec_pretty(&reset).unwrap()).map_err(|e|e.to_string())?;
            if !reset.reset || reset.epoch != original.epoch { return Err("NAS did not explicitly signal the mismatched epoch reset".into()); }
            drop(remote);
            let mut old = original.clone(); old.epoch = wrong_epoch;
            let fixture_path=local.path().join("remote-feed.json");
            let (_, revision)=storage::load(&fixture_path)?;
            storage::save(&fixture_path,revision.as_deref(),Some(&original),&old)?;
            let gone = writer.file_stamp(&format!("{isolated}/gone.txt"), 24)?;
            writer.remove(&format!("{isolated}/gone.txt"), &gone)?;
            let keep = writer.file_stamp(&format!("{isolated}/keep.txt"), 6)?;
            writer.upload_update(&format!("{isolated}/keep.txt"), b"after!", 2, &keep)?;
            writer.mkdir_new(&format!("{isolated}/new-dir"))?;
            writer.upload_new(&format!("{isolated}/new-dir/new.txt"), b"new child", 1)?;
            let mut remote = NasRemote::new(SyncClient::connect(login.clone(), isolated.clone())?, Default::default()).persist_stamps(stamps);
            let observed = remote.scan_startup()?;
            if observed.len() != 3 || observed.contains_key("gone.txt") || !observed.contains_key("new-dir/new.txt") {
                return Err("epoch reset failed to observe exact create/delete state".into());
            }
            let updated = observed.get("keep.txt").ok_or("updated file absent")?;
            if updated.mtime != 2 || updated.same_file_content(&first["keep.txt"]) { return Err("epoch reset accepted stale file content baseline".into()); }
            let out = evidence.join("keep-readback.bin");
            remote.read_to("keep.txt", None, &out)?;
            if std::fs::read(out).map_err(|e|e.to_string())? != b"after!" { return Err("reset content readback incorrect".into()); }
            let record = read_record(&local.path().join("remote-feed.json"))?;
            if record.epoch != original.epoch || record.pending || record.requires_full || record.snapshot != observed { return Err("epoch/cursor/snapshot commit did not converge".into()); }
            std::fs::write(evidence.join("epoch-restart.json"),serde_json::to_vec_pretty(&serde_json::json!({"before":original,"restored":record,"observed":observed,"server_database_modified":false,"complete_readback_matches":true})).unwrap()).map_err(|e|e.to_string())?;
            Ok(())
        })();
        let cleanup = (|| -> Result<(), String> {
            let mut client = SyncClient::connect(login.clone(), isolated.clone())?;
            for entry in client.list_at(&isolated)? {
                if entry.is_dir {
                    if entry.name != "new-dir" { return Err("unexpected epoch fixture directory".into()); }
                    let dir = format!("{isolated}/new-dir");
                    for child in client.list_at(&dir)? {
                        if child.name != "new.txt" || child.is_dir { return Err("unexpected epoch fixture child".into()); }
                        let path = format!("{dir}/new.txt"); let stamp = client.file_stamp(&path,child.size)?; client.remove(&path,&stamp)?;
                    }
                    client.remove(&dir,&entry.directory_entry("new-dir".into()))?;
                } else {
                    if !matches!(entry.name.as_str(),"keep.txt"|"gone.txt") { return Err("unexpected epoch fixture file".into()); }
                    let path = format!("{isolated}/{}",entry.name); let stamp = client.file_stamp(&path,entry.size)?; client.remove(&path,&stamp)?;
                }
            }
            drop(client);
            let entry = parent.list_at(&root)?.into_iter().find(|entry|entry.name==name).ok_or("epoch fixture directory absent")?.directory_entry(name);
            parent.remove(&isolated,&entry)?;drop(parent);
            let form=auth.current_form()?;
            let rows=crate::tasks::connection_tests::device_api(&target,&form.token,"GET",&format!("page=1&pageSize=100&q={}",form.username))?;
            for row in rows["devices"].as_array().ok_or("device rows absent")?.iter().filter(|row|row["deviceId"]==form.device_id()&&row["username"]==form.username) {
                crate::tasks::connection_tests::device_api(&target,&form.token,"DELETE",&format!("connid={}",row["connid"].as_str().ok_or("connid absent")?))?;
            }
            std::fs::write(evidence.join("cleanup.json"),b"{\"own_fixture_and_rows_removed\":true,\"server_database_modified\":false}").map_err(|e|e.to_string())?;
            Ok(())
        })();
        println!("epoch reset/restart={result:?}; cleanup={cleanup:?}");result.unwrap();cleanup.unwrap();
    }
}
