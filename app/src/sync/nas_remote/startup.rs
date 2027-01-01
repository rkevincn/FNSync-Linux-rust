//! Verified directory batches for feed rebuilds and on-demand mount startup.
use super::*;
use crate::sync::{client::Changes, remote::ScanStats};

trait Source {
    fn list(&mut self, parent: &str) -> Result<Vec<RemoteFile>, String>;
    fn stamp(
        &mut self,
        path: &str,
        file: &RemoteFile,
        checked: bool,
    ) -> Result<RemoteEntry, String>;
    /// Stamp the files a batch could not serve from stamps, each on its own
    /// request. Results keep the order of `files`; the error ends the batch.
    fn stamp_many(&mut self, files: &[(String, RemoteFile)], checked: bool)
        -> Result<Vec<Result<RemoteEntry, String>>, String> {
        stamp_serially(self, files, checked)
    }
    fn changes(&mut self) -> Changes;
}
/// One request at a time, in the order of `files`.
fn stamp_serially<S: Source + ?Sized>(source: &mut S, files: &[(String, RemoteFile)], checked: bool)
    -> Result<Vec<Result<RemoteEntry, String>>, String> {
    let mut stamped = Vec::with_capacity(files.len());
    for (path, file) in files {
        crate::traffic::checkpoint().map_err(|e| e.to_string())?;
        stamped.push(source.stamp(path, file, checked));
    }
    Ok(stamped)
}
struct WalkSource<'a> {
    client: &'a mut SyncClient,
    // This cursor only proves notifications irrelevant. Durable catchup
    // always replays from the original anchor after the entire walk.
    anchor: Option<(u64, u64, crate::sync::client::LocalPublicationCursor)>,
    pull_time: std::time::Duration,
}
impl WalkSource<'_> {
    fn unaffected(&mut self, epoch: u64, high: u64) -> Result<bool, String> {
        use crate::sync::client::feed::{changed_paths_after, next_cursor};
        let Some((expected, cursor, local)) = &mut self.anchor else { return Ok(false); };
        if *expected != epoch { return Ok(false); }
        if high > *cursor {
            let Some(page) = self.client.pull_changes(epoch, *cursor, false)? else { return Ok(false); };
            if page.epoch != epoch || page.reset || page.more { return Ok(false); }
            let next = next_cursor(&page, *cursor)?;
            if next < high || !changed_paths_after(&page, self.client.root(), *cursor)
                .is_some_and(|paths| paths.is_empty()) { return Ok(false); }
            *cursor = next;
        }
        let journal = self.client.local_publications(Some(local), None)?;
        Ok(!journal.full && !journal.pending && journal.paths.is_empty())
    }
}
impl Source for WalkSource<'_> {
    fn list(&mut self, parent: &str) -> Result<Vec<RemoteFile>, String> {
        let absolute = if parent.is_empty() {
            self.client.root().to_owned()
        } else {
            format!("{}/{parent}", self.client.root())
        };
        self.client.list_at(&absolute)
    }
    fn stamp(
        &mut self,
        path: &str,
        file: &RemoteFile,
        checked: bool,
    ) -> Result<RemoteEntry, String> {
        let absolute = format!("{}/{path}", self.client.root());
        if checked {
            self.client.file_stamp(&absolute, file.size)
        } else {
            self.client.file_stamp_listed(&absolute, file)
        }
    }
    fn changes(&mut self) -> Changes {
        let hints = self.client.changes();
        if self.anchor.is_none() { return hints.take_stamps(); }
        let (mut changes, notice) = hints.take_walk_hints();
        if let Some((epoch, high)) = notice {
            let started = Instant::now();
            changes.full |= !self.unaffected(epoch, high).unwrap_or(false);
            self.pull_time += started.elapsed();
        }
        changes
    }
    fn stamp_many(&mut self, files: &[(String, RemoteFile)], checked: bool)
        -> Result<Vec<Result<RemoteEntry, String>>, String> {
        // A recheck lists each file again through the account session, which stays serial.
        // So does the serial bound: it is the client's own path, renewal included.
        if checked || crate::sync::client::signature_concurrency() == 1 { return stamp_serially(self, files, checked); }
        SyncClient::stamp_many(self.client, files)
    }
}

/// A directory's verification outcome: completed entries, or a listing that
/// changed mid-verification (M-7). The change is a retryable signal for the
/// owning walk, never a hard scan failure; permission and network errors
/// keep propagating as `Err`.
enum DirectoryScan {
    Entries(Batch),
    Changed,
}

#[derive(Default)]
struct Batch {
    entries: BTreeMap<String, RemoteEntry>,
    fresh: Vec<(String, u64, RemoteEntry, u64)>,
    seen: BTreeSet<String>,
    failures: ScanFailures,
}

struct Observer<'a, S> {
    source: &'a mut S,
    stamps: &'a mut Stamps,
    dirty: &'a mut bool,
    file: Option<&'a Path>,
    filter: &'a Filter,
    names: bool,
    stats: &'a mut ScanStats,
    completed: usize,
    checkpoint: usize,
}
fn affects(changes: &Changes, parent: &str) -> bool {
    changes.full
        || changes.paths.iter().any(|path| {
            parent.is_empty()
                || path == parent
                || path
                    .strip_prefix(parent)
                    .is_some_and(|s| s.starts_with('/'))
                || parent
                    .strip_prefix(path)
                    .is_some_and(|s| s.starts_with('/'))
        })
}
fn same_listing(a: &[RemoteFile], b: &[RemoteFile]) -> bool {
    let keys = |files: &[RemoteFile]| {
        let mut keys: Vec<_> = files
            .iter()
            .map(|f| (f.name.clone(), f.is_dir, f.size, f.mtime, f.btim))
            .collect();
        keys.sort();
        keys
    };
    keys(a) == keys(b)
}
impl<S: Source> Observer<'_, S> {
    fn walk(&mut self, parent: &str, out: &mut BTreeMap<String, RemoteEntry>, all_seen: &mut BTreeSet<String>) -> Result<(), String> {
        let mut failures = ScanFailures::default();
        let result = self.walk_directory(parent, out, all_seen, &mut failures);
        // Only complete, independently verified batches entered Stamps.
        self.persist();
        result.and_then(|()| failures.finish())
    }
    fn invalidate(&mut self) -> Changes {
        let changes = self.source.changes();
        *self.dirty |= self.stamps.invalidate(&changes);
        changes
    }
    fn list(&mut self, parent: &str) -> Result<Vec<RemoteFile>, String> {
        crate::traffic::checkpoint().map_err(|e| e.to_string())?;
        self.stats.directory_requests += 1;
        let started = Instant::now();
        let files = self.source.list(parent);
        self.stats.stages.directory += started.elapsed();
        files
    }
    fn persist(&mut self) {
        if !*self.dirty {
            return;
        }
        let Some(file) = self.file else {
            return;
        };
        let started = Instant::now();
        let saved = serde_json::to_vec(self.stamps)
            .map_err(|e| e.to_string())
            .and_then(|bytes| super::super::runner::atomic_write(file, &bytes));
        self.stats.stages.checkpoint += started.elapsed();
        if saved.is_ok() {
            *self.dirty = false;
        }
    }
    /// One directory's batch result, with a change of the listing during
    /// large-directory verification reported distinctly (M-7): the walk
    /// retries and degrades to checked files instead of failing the scan.
    fn batch(
        &mut self,
        parent: &str,
        files: &[RemoteFile],
        checked: bool,
    ) -> Result<DirectoryScan, String> {
        let mut batch = Batch::default();
        if files.len() > 256 && !checked {
            let mut refreshed = 0usize;
            let mut checkpoint = 128usize;
            for chunk in files.chunks(128) {
                let part = match self.batch(parent, chunk, false)? {
                    DirectoryScan::Entries(part) => part,
                    DirectoryScan::Changed => return Ok(DirectoryScan::Changed),
                };
                if batch.failures.merge(part.failures) {
                    continue;
                }
                let fresh = part.fresh;
                if !fresh.is_empty() {
                    let after = self.list(parent)?;
                    if affects(&self.invalidate(), parent) || !same_listing(files, &after) {
                        // Completed chunks cannot authorize reuse after a
                        // metadata-preserving change notification or new listing.
                        // Discard the unverified chunks and hand the change
                        // back as a retryable outcome for the owning walk.
                        *self.dirty |= self.stamps.discard_level(parent);
                        return Ok(DirectoryScan::Changed);
                    }
                    refreshed += fresh.len();
                    for (path, btim, entry, at) in fresh {
                        *self.dirty |= self.stamps.remember(&path, btim, entry, at);
                    }
                    if refreshed >= checkpoint {
                        self.persist();
                        checkpoint = checkpoint.saturating_mul(2);
                    }
                }
                batch.entries.extend(part.entries);
                batch.seen.extend(part.seen);
            }
            // Every fresh chunk was independently re-listed. The complete
            // view and disappearance pruning still wait for directory success.
            return Ok(DirectoryScan::Entries(batch));
        }
        // Files a listing cannot serve from stamps are stamped together, each
        // on its own request and bounded by the source, before any result is
        // trusted. The directory is listed again afterwards as before.
        let mut pending: Vec<(String, RemoteFile)> = Vec::new();
        for file in files {
            crate::traffic::checkpoint().map_err(|e| e.to_string())?;
            let path = if parent.is_empty() {
                file.name.clone()
            } else {
                format!("{parent}/{}", file.name)
            };
            if !valid_observed_relative(&path) {
                return Err("目录返回了无效同步路径".into());
            }
            let excluded = self
                .filter
                .exclude(&path, if file.is_dir { None } else { Some(file.size) })
                .is_some();
            let invalid = invalid_observed_name(&path, self.names);
            if file.is_dir || excluded || invalid {
                let entry = listing_entry(&path, file, excluded, invalid, || -> Result<RemoteEntry, String> {
                    unreachable!("an entry without a signature never asks for one")
                })?;
                batch.entries.insert(path, entry);
                continue;
            }
            batch.seen.insert(path.clone());
            let observation = format!("{}:{}:{}", file.size, file.mtime, file.btim);
            let now = unix_time();
            if !checked && !is_recent(file.mtime, file.btim, now) {
                if let Some(entry) =
                    self.stamps
                        .get(&path, file.size, file.mtime, file.btim, now, stamp_ttl())
                {
                    self.stats.signature_hits += 1;
                    batch.entries.insert(path, entry);
                    continue;
                }
            }
            // An earlier failed attempt delays this file; it is not asked again.
            if let Some(error) = self.stamps.retries.waiting(&path, &observation, Instant::now()) {
                batch.failures.defer(error)?;
                continue;
            }
            self.stats.signature_refreshes += 1;
            if checked {
                self.stats.directory_requests += 1;
            }
            pending.push((path, file.clone()));
        }
        if !pending.is_empty() {
            let started = Instant::now();
            let stamped = self.source.stamp_many(&pending, checked);
            self.stats.stages.signature += started.elapsed();
            for ((path, file), stamped) in pending.into_iter().zip(stamped?) {
                let observation = format!("{}:{}:{}", file.size, file.mtime, file.btim);
                match stamped {
                    Ok(entry) => {
                        self.stamps.retries.succeeded(&path);
                        batch.fresh.push((path.clone(), file.btim, entry.clone(), unix_time()));
                        batch.entries.insert(path, entry);
                    }
                    Err(error) => {
                        // A failed refresh revokes even a matching older stamp.
                        *self.dirty |= self.stamps.entries.remove(&path).is_some();
                        self.stamps.retries.failed(&path, observation, &error, Instant::now());
                        batch.failures.defer(error)?;
                    }
                }
            }
        }
        Ok(DirectoryScan::Entries(batch))
    }
    fn walk_directory(
        &mut self,
        parent: &str,
        out: &mut BTreeMap<String, RemoteEntry>,
        all_seen: &mut BTreeSet<String>,
        failures: &mut ScanFailures,
    ) -> Result<(), String> {
        self.invalidate();
        let mut files = self.list(parent)?;
        let batch = 'batch: {
            // M-7: a large directory that changed while its chunks were being
            // verified reports the change distinctly and re-enters this same
            // retry and checked-degradation path.
            let (mut batch, batch_changed) = match self.batch(parent, &files, false)? {
                DirectoryScan::Changed => (Batch::default(), true),
                DirectoryScan::Entries(batch) => (batch, false),
            };
            let after = if batch.fresh.is_empty() && !batch_changed {
                None
            } else {
                Some(self.list(parent)?)
            };
            let changed = batch_changed
                || affects(&self.invalidate(), parent)
                || after
                    .as_ref()
                    .is_some_and(|after| !same_listing(&files, after));
            if !changed {
                break 'batch batch;
            }
            // Do not allow metadata-preserving changes to reuse this directory's
            // old signatures on the retry, or commit any unverified fresh ones.
            *self.dirty |= self.stamps.discard_level(parent);
            self.stats.directory_retries += 1;
            files = match after {
                Some(files) => files,
                None => self.list(parent)?,
            };
            let (retry, retry_changed) = match self.batch(parent, &files, false)? {
                // Another mid-verification change: degrade to the checked
                // per-file walk below on the newest listing.
                DirectoryScan::Changed => (Batch::default(), true),
                DirectoryScan::Entries(retry) => (retry, false),
            };
            let after = if retry.fresh.is_empty() && !retry_changed {
                None
            } else {
                Some(self.list(parent)?)
            };
            let changed = retry_changed
                || affects(&self.invalidate(), parent)
                || after
                    .as_ref()
                    .is_some_and(|after| !same_listing(&files, after));
            if !changed {
                break 'batch retry;
            }
            *self.dirty |= self.stamps.discard_level(parent);
            self.stats.fallback_directories += 1;
            files = match after {
                Some(files) => files,
                None => self.list(parent)?,
            };
            match self.batch(parent, &files, true)? {
                // The checked walk relists per file; a changed listing there
                // surfaces through its own per-file comparison.
                DirectoryScan::Entries(checked) => checked,
                DirectoryScan::Changed => Batch::default(),
            }
        };
        if !failures.merge(batch.failures) {
            for (path, btim, entry, at) in batch.fresh {
                *self.dirty |= self.stamps.remember(&path, btim, entry, at);
            }
            *self.dirty |= self.stamps.retain_seen(&batch.seen, Some(&[parent.into()]));
            self.completed += 1;
            if self.completed >= self.checkpoint {
                self.persist();
                self.checkpoint = self.checkpoint.saturating_mul(2);
            }
            all_seen.extend(batch.seen);
            out.extend(batch.entries);
        }
        for file in files.iter().filter(|f| f.is_dir) {
            let path = if parent.is_empty() {
                file.name.clone()
            } else {
                format!("{parent}/{}", file.name)
            };
            if self.filter.exclude(&path, None).is_none()
                && !invalid_observed_name(&path, self.names)
            {
                self.walk_directory(&path, out, all_seen, failures)?;
            }
        }
        Ok(())
    }
}
pub(super) fn scan(remote: &mut NasRemote) -> Result<BTreeMap<String, RemoteEntry>, String> {
    scan_with_anchor(remote, None)
}

pub(super) fn scan_with_anchor(
    remote: &mut NasRemote,
    anchor: Option<(u64, u64, crate::sync::client::LocalPublicationCursor)>,
) -> Result<BTreeMap<String, RemoteEntry>, String> {
    let mut source = WalkSource { client: &mut remote.client, anchor, pull_time: Default::default() };
    let mut observer = Observer {
        source: &mut source,
        stamps: &mut remote.stamps,
        dirty: &mut remote.stamps_dirty,
        file: remote.stamps_file.as_deref(),
        filter: &remote.filter,
        names: remote.names_enabled,
        stats: &mut remote.scan_stats,
        completed: 0,
        checkpoint: 64,
    };
    let mut out = BTreeMap::new();
    let mut seen = BTreeSet::new();
    let walked = observer.walk("", &mut out, &mut seen);
    observer.stats.stages.event_pull += observer.source.pull_time;
    walked?;
    *observer.dirty |= observer.stamps.retain_seen(&seen, None);
    observer.persist();
    Ok(out)
}

#[cfg(test)]
#[test]
fn cursor_hint_cannot_clear_a_change_inside_the_task_or_an_unconfirmed_page() {
    use crate::sync::client::reconnect_tests::{ScriptedNas, ScriptedPage, serve_scripted_nas};
    use crate::sync::client::LoginSession;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let target = crate::proto::addr::Target { host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false };
    let root = format!("/share/check-{}", crate::sync::client::uuid().unwrap());
    let nas = ScriptedNas::new(vec![
        ScriptedPage { events: r#"[{"seq":6,"ops_hash":1,"event":{"File":"{root}/a"}}]"#.into(), ..ScriptedPage::quiet(6) },
        ScriptedPage::quiet(5),
        ScriptedPage { status:500, ..ScriptedPage::quiet(6) },
        ScriptedPage { events:r#"[{"seq":6,"ops_hash":1,"event":{"Future":1}}]"#.into(), ..ScriptedPage::quiet(6) },
        ScriptedPage::quiet(6),
    ], vec![]);
    let server = serve_scripted_nas(listener, root.clone(), Default::default(), nas.clone());
    let mut client = SyncClient::connect(LoginSession::login_password(target, "fixture", "fixture").unwrap(), root).unwrap();
    let local = client.local_publications(None, None).unwrap();
    let mut source = WalkSource { client:&mut client, anchor:Some((9, 5, local.cursor)), pull_time:Default::default() };
    for epoch in [10, 9, 9, 9, 9] {
        source.client.test_feed_notice(epoch, 6);
        assert!(source.changes().full);
    }
    source.client.test_feed_notice(9, 6);
    assert!(source.changes().is_empty());
    source.client.test_feed_notice(9, 6);
    assert!(source.changes().is_empty());
    assert_eq!(nas.pulls().len(), 5);
    drop(client);
    nas.stop();
    server.join().unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::time::Duration;
    struct Fake {
        lists: VecDeque<Vec<RemoteFile>>,
        current: Vec<RemoteFile>,
        checked: usize,
        hints: crate::sync::client::ChangeHints,
        notify: bool,
        fail: bool,
        unavailable: Option<String>,
        changes: Changes,
        requested: Vec<String>,
        /// A floor for every simulated request, so stage timing can be checked.
        delay: Duration,
    }
    fn files(version: u64) -> Vec<RemoteFile> {
        (0..20)
            .map(|n| RemoteFile {
                name: format!("file-{n}"),
                is_dir: false,
                size: 7,
                mtime: version,
                btim: 1,
            })
            .collect()
    }
    impl Source for Fake {
        fn list(&mut self, _: &str) -> Result<Vec<RemoteFile>, String> {
            std::thread::sleep(self.delay);
            if let Some(files) = self.lists.pop_front() {
                self.current = files;
            }
            Ok(self.current.clone())
        }
        fn stamp(
            &mut self,
            path: &str,
            file: &RemoteFile,
            checked: bool,
        ) -> Result<RemoteEntry, String> {
            std::thread::sleep(self.delay);
            self.requested.push(path.into());
            if self.unavailable.as_deref() == Some(path) {
                return Err("signature: HTTP 503".into());
            }
            if self.fail {
                return Err("signature unavailable".into());
            }
            if checked {
                self.checked += 1;
            }
            if self.notify {
                self.hints.rescan();
                self.notify = false;
            }
            Ok(RemoteEntry { content_hash: None,
                server_revision: None,
                path: path.into(),
                is_dir: false,
                directory_birth_time: None,
                size: file.size,
                mtime: file.mtime,
                fingerprint: "verified-content".into(),
                version: file.mtime,
                content_version: 9,
                generation: 10,
            })
        }
        fn changes(&mut self) -> Changes {
            if !self.changes.is_empty() {
                return std::mem::take(&mut self.changes);
            }
            self.hints.take_stamps()
        }
    }
    fn fake(lists: Vec<Vec<RemoteFile>>) -> Fake {
        Fake {
            lists: lists.into(),
            current: vec![],
            checked: 0,
            hints: Default::default(),
            notify: false,
            fail: false,
            unavailable: None,
            changes: Changes::default(),
            requested: Vec::new(),
            delay: Duration::ZERO,
        }
    }
    fn observe(
        source: &mut Fake,
        stamps: &mut Stamps,
        file: Option<&Path>,
    ) -> (Result<BTreeMap<String, RemoteEntry>, String>, ScanStats) {
        let mut dirty = false;
        let filter = Filter::default();
        let mut stats = ScanStats::default();
        let mut out = BTreeMap::new();
        let mut observer = Observer {
            source,
            stamps,
            dirty: &mut dirty,
            file,
            filter: &filter,
            names: true,
            stats: &mut stats,
            completed: 0,
            checkpoint: 64,
        };
        let result = observer
            .walk("", &mut out, &mut BTreeSet::new())
            .map(|()| out);
        (result, stats)
    }
    #[test]
    fn stable_directory_uses_two_lists_then_one_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("remote-stamps.json");
        let mut stamps = Stamps::default();
        stamps.set_demand_mode(true);
        let mut source = fake(vec![files(100)]);
        let (result, stats) = observe(&mut source, &mut stamps, Some(&file));
        assert_eq!(result.unwrap().len(), 20);
        assert_eq!(stats.directory_requests, 2);
        assert_eq!(stats.signature_refreshes, 20);
        let mut restored: Stamps = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
        let before = restored.entries["file-0"].at;
        let (result, stats) = observe(&mut source, &mut restored, None);
        assert_eq!(result.unwrap()["file-0"].generation, 10);
        assert_eq!(stats.directory_requests, 1);
        assert_eq!(stats.signature_hits, 20);
        assert_eq!(stats.signature_refreshes, 0);
        assert_eq!(restored.entries["file-0"].at, before);
    }
    fn files_n(version: u64, count: usize) -> Vec<RemoteFile> {
        (0..count)
            .map(|n| RemoteFile {
                name: format!("file-{n:03}"),
                is_dir: false,
                size: 7,
                mtime: version,
                btim: 1,
            })
            .collect()
    }

    #[test]
    fn fix026_d11_large_directory_change_retries_and_recovers() {
        // 257 entries: the first chunk is fresh, the directory changed while
        // verifying it. The batch reports the change as a distinct retryable
        // outcome; the walk relists and completes instead of failing hard.
        let mut source = fake(vec![
            files_n(100, 257), files_n(101, 257), files_n(101, 257), files_n(101, 257),
        ]);
        let mut stamps = Stamps::default();
        let (result, stats) = observe(&mut source, &mut stamps, None);
        let view = result.unwrap();
        assert_eq!(view.len(), 257);
        assert_eq!(view["file-000"].version, 101, "the snapshot must match the final listing");
        assert!(stats.directory_retries >= 1, "a changed large directory must be retried: {stats:?}");
    }

    #[test]
    fn fix026_d11_persistently_changing_large_directory_falls_back_to_checked_files() {
        // The listing keeps changing while chunks verify: the walk degrades
        // to per-file checked stamps on the final stable listing.
        let mut source = fake(vec![
            files_n(100, 257), files_n(101, 257), files_n(102, 257),
            files_n(103, 257), files_n(103, 257),
        ]);
        let mut stamps = Stamps::default();
        let (result, stats) = observe(&mut source, &mut stamps, None);
        let view = result.unwrap();
        assert_eq!(view.len(), 257);
        assert_eq!(view["file-000"].version, 103, "the snapshot must match the final listing");
        assert_eq!(stats.fallback_directories, 1, "persistent changes must degrade to checked files");
        assert!(source.checked >= 128, "checked fallback must verify the files: {}", source.checked);
        // Unverified results never reach the stamps on disk.
        assert!(stamps.entries.is_empty() || stamps.entries.values().all(|s| s.entry.version == 103),
            "an unverified chunk was persisted");
    }

    #[test]
    fn fix026_d11_boundary_256_and_257_both_complete() {
        for count in [256, 257] {
            let mut source = fake(vec![files_n(100, count)]);
            let mut stamps = Stamps::default();
            let (result, _) = observe(&mut source, &mut stamps, None);
            let view = result.unwrap();
            assert_eq!(view.len(), count, "{count} entries must complete");
            assert_eq!(view["file-000"].version, 100);
        }
    }

    #[test]
    fn changing_listing_discards_first_batch_and_retries() {
        let mut source = fake(vec![files(100), files(101), files(101)]);
        let mut stamps = Stamps::default();
        let (result, stats) = observe(&mut source, &mut stamps, None);
        assert_eq!(result.unwrap()["file-0"].version, 101);
        assert_eq!(stamps.entries["file-0"].entry.version, 101);
        assert_eq!(stats.directory_requests, 3);
        assert_eq!(stats.directory_retries, 1);
        assert_eq!(stats.signature_refreshes, 40);
    }
    #[test]
    fn repeatedly_changing_directory_falls_back_to_checked_files() {
        let mut source = fake(vec![files(100), files(101), files(102)]);
        let mut stamps = Stamps::default();
        let (result, stats) = observe(&mut source, &mut stamps, None);
        assert_eq!(result.unwrap()["file-0"].version, 102);
        assert_eq!(stats.fallback_directories, 1);
        assert_eq!(source.checked, 20);
        assert_eq!(stats.directory_requests, 23);
    }
    #[test]
    fn notification_discards_batch_without_consuming_scheduler_hint() {
        let mut source = fake(vec![files(100)]);
        source.notify = true;
        let mut stamps = Stamps::default();
        let (result, stats) = observe(&mut source, &mut stamps, None);
        assert!(result.is_ok());
        assert_eq!(stats.directory_retries, 1);
        assert!(source.hints.take().full);
    }
    #[test]
    fn signature_backoff_skips_only_the_unchanged_failure_and_keeps_the_view_incomplete() {
        let mut source = fake(vec![files(100)[..2].to_vec()]);
        source.unavailable = Some("file-0".into());
        let mut stamps = Stamps::default();
        let (first, _) = observe(&mut source, &mut stamps, None);
        assert_eq!(first.unwrap_err(), "signature: HTTP 503");
        source.unavailable = None;
        source.current[1].mtime += 1;
        let (second, stats) = observe(&mut source, &mut stamps, None);
        assert_eq!(source.requested, ["file-0", "file-1", "file-1"]);
        assert_eq!(stats.signature_refreshes, 1);
        assert_eq!(second.unwrap_err(), "signature: HTTP 503");

        source.current[0].btim += 1;
        let (recovered, _) = observe(&mut source, &mut stamps, None);
        let view = recovered.unwrap();
        assert_eq!(view.len(), 2);
        assert_eq!(view["file-1"].mtime, 101);
    }
    #[test]
    fn signature_backoff_ends_on_exact_notification_or_disappearance_but_not_sibling_hints() {
        let mut source = fake(vec![files(100)[..1].to_vec()]);
        let mut stamps = Stamps::default();
        source.unavailable = Some("file-0".into());
        assert!(observe(&mut source, &mut stamps, None).0.is_err());
        source.changes.paths.insert("file-01".into());
        assert!(observe(&mut source, &mut stamps, None).0.is_err());
        assert_eq!(source.requested.len(), 1);
        source.changes.paths.insert("file-0".into());
        assert!(observe(&mut source, &mut stamps, None).0.is_err());
        assert_eq!(source.requested.len(), 2);
        source.current.clear();
        assert!(observe(&mut source, &mut stamps, None).0.unwrap().is_empty());
        source.unavailable = None;
        source.current = files(100)[..1].to_vec();
        assert_eq!(observe(&mut source, &mut stamps, None).0.unwrap().len(), 1);
    }
    #[test]
    fn failed_signature_does_not_commit_batch() {
        let mut source = fake(vec![files(100)]);
        source.fail = true;
        let mut stamps = Stamps::default();
        let (result, _) = observe(&mut source, &mut stamps, None);
        assert!(result.is_err());
        assert!(stamps.entries.is_empty());
    }
    #[test]
    fn failed_persistence_retries_on_next_successful_directory() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("stamps.json");
        std::fs::create_dir(&file).unwrap();
        let mut source = fake(vec![files(100)]);
        let mut stamps = Stamps::default();
        let mut dirty = false;
        let filter = Filter::default();
        let mut stats = ScanStats::default();
        let mut observer = Observer {
            source: &mut source,
            stamps: &mut stamps,
            dirty: &mut dirty,
            file: Some(&file),
            filter: &filter,
            names: false,
            stats: &mut stats,
            completed: 0,
            checkpoint: 64,
        };
        observer
            .walk("", &mut BTreeMap::new(), &mut BTreeSet::new())
            .unwrap();
        assert!(*observer.dirty);
        std::fs::remove_dir(&file).unwrap();
        observer
            .walk("", &mut BTreeMap::new(), &mut BTreeSet::new())
            .unwrap();
        assert!(!*observer.dirty);
        assert_eq!(
            serde_json::from_slice::<Stamps>(&std::fs::read(file).unwrap())
                .unwrap()
                .entries
                .len(),
            20
        );
    }
    #[test]
    fn excluded_and_protected_names_never_request_signatures() {
        let mut source = fake(vec![vec![
            RemoteFile {
                name: "file.tmp".into(),
                is_dir: false,
                size: 7,
                mtime: 100,
                btim: 1,
            },
            RemoteFile {
                name: "bad\\name".into(),
                is_dir: false,
                size: 7,
                mtime: 100,
                btim: 1,
            },
        ]]);
        let (result, stats) = observe(&mut source, &mut Stamps::default(), None);
        assert_eq!(result.unwrap().len(), 2);
        assert_eq!(stats.signature_refreshes, 0);
        assert_eq!(stats.directory_requests, 1);
    }

    #[test]
    fn stage_timing_attributes_elapsed_time_to_the_request_that_spent_it() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("remote-stamps.json");
        let mut stamps = Stamps::default();
        stamps.set_demand_mode(true);
        let mut source = fake(vec![files(100)]);
        // Every request takes at least 2 ms: two listings, then twenty signatures.
        source.delay = Duration::from_millis(2);
        let (result, stats) = observe(&mut source, &mut stamps, Some(&file));
        assert_eq!(result.unwrap().len(), 20);
        assert_eq!(
            (stats.directory_requests, stats.signature_refreshes),
            (2, 20)
        );
        assert!(
            stats.stages.directory >= Duration::from_millis(4),
            "{:?}",
            stats.stages
        );
        assert!(
            stats.stages.signature >= Duration::from_millis(40),
            "{:?}",
            stats.stages
        );
        assert!(
            serde_json::to_value(stats).unwrap()["stages_ms"]["signature_ms"]
                .as_u64()
                .unwrap()
                >= 40
        );
        // The observer never decides why it walks, so it reports no reason.
        assert_eq!(stats.reason, ScanReason::Undecided);
        // A warm directory is listed once and takes no signature at all.
        let mut restored: Stamps = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        let (result, warm) = observe(&mut source, &mut restored, None);
        assert_eq!(result.unwrap().len(), 20);
        assert_eq!(
            (
                warm.directory_requests,
                warm.signature_refreshes,
                warm.signature_hits
            ),
            (1, 0, 20)
        );
        assert_eq!(warm.stages.signature, Duration::ZERO);
        assert!(warm.stages.directory >= Duration::from_millis(2));
    }

    struct DirectoryWorkload {
        files: usize,
        fail_path: Option<String>,
        changed: bool,
    }
    impl Source for DirectoryWorkload {
        fn list(&mut self, parent: &str) -> Result<Vec<RemoteFile>, String> {
            let directory = parent.is_empty();
            let count = if directory { 100 } else { self.files / 100 };
            Ok((0..count).map(|index| RemoteFile {
                name: format!("{index:04}"), is_dir: directory, size: if directory { 0 } else { 7 },
                mtime: if self.changed && parent == "0099" && index == count - 1 { 101 } else { 100 }, btim: 1,
            }).collect())
        }
        fn stamp(&mut self, path: &str, file: &RemoteFile, _: bool) -> Result<RemoteEntry, String> {
            if self.fail_path.as_deref() == Some(path) { return Err("workload signature unavailable".into()); }
            Ok(RemoteEntry {
                path: path.into(), size: 7, mtime: file.mtime, is_dir: false, directory_birth_time: None,
                fingerprint: "verified-seven-bytes".into(), version: file.mtime, content_version: 2, generation: 0,
                content_hash: None, server_revision: Some(crate::sync::remote::ServerRevision { epoch: 9, sync_id: file.mtime }),
            })
        }
        fn changes(&mut self) -> Changes { Changes::default() }
    }
    fn thread_written_bytes() -> u64 {
        std::fs::read_to_string("/proc/thread-self/io").unwrap().lines()
            .find_map(|line| line.strip_prefix("wchar: ")?.parse().ok()).unwrap()
    }
    fn workload_observe(source: &mut DirectoryWorkload, stamps: &mut Stamps, file: &Path)
        -> (Result<BTreeMap<String, RemoteEntry>, String>, ScanStats) {
        let mut dirty = false;
        let filter = Filter::default();
        let mut stats = ScanStats::default();
        let mut observer = Observer { source, stamps, dirty: &mut dirty, file: Some(file), filter: &filter, names: false, stats: &mut stats, completed: 0, checkpoint: 64 };
        let mut out = BTreeMap::new();
        let result = observer.walk("", &mut out, &mut BTreeSet::new()).map(|()| out);
        (result, stats)
    }
    #[test]
    fn alignment_many_directories_bound_persistent_snapshot_writes() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("stamps.json");
        let mut source = DirectoryWorkload { files: 1000, fail_path: None, changed: false };
        let mut stamps = Stamps::default();
        let before = thread_written_bytes();
        let (result, _) = workload_observe(&mut source, &mut stamps, &file);
        assert_eq!(result.unwrap().len(), 1100);
        let written = thread_written_bytes() - before;
        let final_size = std::fs::metadata(&file).unwrap().len();
        assert!(written <= final_size * 4 + 65536, "100 directories rewrote the whole snapshot excessively: written={written}, final={final_size}");
        let saved: Stamps = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
        assert_eq!(saved.entries.len(), 1000);
    }
    #[test]
    fn alignment_directory_failure_persists_completed_work_for_restart() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("stamps.json");
        let mut source = DirectoryWorkload { files: 1000, fail_path: Some("0099/0000".into()), changed: false };
        let mut stamps = Stamps::default();
        let (result, _) = workload_observe(&mut source, &mut stamps, &file);
        assert!(result.is_err());
        let mut restored: Stamps = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        assert_eq!(restored.entries.len(), 990, "failed final directory lost earlier verified work");
        assert!(!restored.entries.contains_key("0099/0000"));
        source.fail_path = None;
        let (result, stats) = workload_observe(&mut source, &mut restored, &file);
        assert_eq!(result.unwrap().len(), 1100);
        assert_eq!(stats.signature_hits, 990);
        assert_eq!(stats.signature_refreshes, 10);
        assert_eq!(serde_json::from_slice::<Stamps>(&std::fs::read(file).unwrap()).unwrap().entries.len(), 1000);
    }
    struct SingleDirectory {
        count: usize,
        fail_at: Option<usize>,
    }
    impl Source for SingleDirectory {
        fn list(&mut self, _: &str) -> Result<Vec<RemoteFile>,String> {
            Ok((0..self.count).map(|index|RemoteFile{name:format!("{index:05}.bin"),is_dir:false,size:7,mtime:100,btim:1}).collect())
        }
        fn stamp(&mut self, path:&str,file:&RemoteFile,_:bool)->Result<RemoteEntry,String> {
            if self.fail_at.is_some_and(|index|path==format!("{index:05}.bin")) {return Err("single directory interrupted".into());}
            Ok(RemoteEntry{path:path.into(),size:file.size,mtime:file.mtime,is_dir:false,directory_birth_time:None,
                fingerprint:"verified-seven-bytes".into(),version:file.mtime,content_version:2,generation:0,content_hash:None,
                server_revision:Some(crate::sync::remote::ServerRevision{epoch:9,sync_id:file.mtime})})
        }
        fn changes(&mut self)->Changes {Changes::default()}
    }
    fn single_observe(source:&mut SingleDirectory,stamps:&mut Stamps,file:&Path)->(Result<BTreeMap<String,RemoteEntry>,String>,ScanStats) {
        let mut dirty=false;let filter=Filter::default();let mut stats=ScanStats::default();let mut out=BTreeMap::new();
        let mut observer=Observer{source,stamps,dirty:&mut dirty,file:Some(file),filter:&filter,names:false,stats:&mut stats,completed:0,checkpoint:64};
        let result=observer.walk("",&mut out,&mut BTreeSet::new()).map(|()|out);(result,stats)
    }
    #[test]
    fn interrupted_single_directory_persists_only_relisted_chunks_for_restart() {
        let dir=tempfile::tempdir().unwrap();let path=dir.path().join("stamps.json");let mut stamps=Stamps::default();
        let mut source=SingleDirectory{count:1024,fail_at:Some(768)};
        let (result,_)=single_observe(&mut source,&mut stamps,&path);assert!(result.is_err());
        let bytes=std::fs::read(&path).unwrap_or_default();
        let mut restored:Stamps=serde_json::from_slice(&bytes).unwrap_or_default();
        assert_eq!(restored.entries.len(),768,"verified chunks were lost on a later file failure");
        assert!(!restored.entries.contains_key("00768.bin"));source.fail_at=None;
        let (result,stats)=single_observe(&mut source,&mut restored,&path);assert_eq!(result.unwrap().len(),1024);
        assert_eq!(stats.signature_hits,768);assert_eq!(stats.signature_refreshes,256);
    }

    #[test]
    fn signature_backoff_keeps_later_verified_chunks_and_does_not_survive_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stamps.json");
        let listing = (0..384).map(|index| RemoteFile {
            name: format!("{index:05}.bin"), is_dir: false, size: 7, mtime: 100, btim: 1,
        }).collect();
        let mut source = fake(vec![listing]);
        source.unavailable = Some("00129.bin".into());
        let mut stamps = Stamps::default();
        let (result, stats) = observe(&mut source, &mut stamps, Some(&path));
        assert!(result.is_err());
        assert_eq!(stats.signature_refreshes, 384);
        source.unavailable = None;
        let (result, stats) = observe(&mut source, &mut stamps, Some(&path));
        assert!(result.is_err());
        assert_eq!((stats.signature_hits, stats.signature_refreshes), (256, 127));

        let mut restored: Stamps = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        source.requested.clear();
        let (result, stats) = observe(&mut source, &mut restored, None);
        assert_eq!(result.unwrap().len(), 384);
        assert_eq!((stats.signature_hits, stats.signature_refreshes), (256, 128));
        assert_eq!(source.requested.first().unwrap(), "00128.bin");
        assert_eq!(source.requested.last().unwrap(), "00255.bin");
    }

    #[test]
    fn single_directory_relisting_change_never_commits_unverified_chunks() {
        let files=|mtime|(0..1024).map(|index|RemoteFile{name:format!("{index:05}.bin"),is_dir:false,size:7,mtime,btim:1}).collect();
        let dir=tempfile::tempdir().unwrap();let path=dir.path().join("stamps.json");let mut source=fake(vec![files(100),files(101)]);
        let mut stamps=Stamps::default();let (result,stats)=observe(&mut source,&mut stamps,Some(&path));
        // M-7: a changed large directory retries on the newest listing and
        // completes; only entries verified against it are committed.
        let view=result.unwrap();
        assert_eq!(view.len(),1024);
        assert_eq!(view["00000.bin"].version,101,"the snapshot must match the newest listing");
        assert!(stats.directory_retries>=1,"the changed listing must be retried: {stats:?}");
        assert!(stamps.entries.len()==1024,"every entry must be re-verified: {}", stamps.entries.len());
        assert!(stamps.entries.values().all(|stamp| stamp.entry.version==101),
            "a chunk verified against the discarded listing was committed");
        let persisted=std::fs::read(path).ok().and_then(|bytes|serde_json::from_slice::<Stamps>(&bytes).ok()).unwrap_or_default();
        assert!(persisted.entries.values().all(|stamp| stamp.entry.version==101),
            "a chunk from the discarded listing reached the disk");
    }

    #[test]
    fn single_directory_notifications_invalidate_candidate_chunks_before_commit() {
        let files=(0..1024).map(|index|RemoteFile{name:format!("{index:05}.bin"),is_dir:false,size:7,mtime:100,btim:1}).collect();
        let mut source=fake(vec![files]);source.notify=true;let mut stamps=Stamps::default();
        let (result,stats)=observe(&mut source,&mut stamps,None);
        // M-7: the notification invalidates the candidate chunks, the walk
        // re-verifies them and completes, and the scheduler hint stays intact.
        assert!(result.is_ok());
        assert!(stats.directory_retries>=1,"a notification must invalidate the candidate chunks: {stats:?}");
        assert!(stamps.entries.len()==1024,"every entry must be re-verified: {}", stamps.entries.len());
        assert!(stamps.entries.values().all(|stamp| stamp.entry.version==100),
            "a chunk from the discarded batch was committed");
        assert!(source.hints.take().full,"observer must not consume scheduler notification");
    }

    #[test]
    #[ignore = "Measures local observer I/O for 1k/10k synthetic metadata; no NAS network timing"]
    fn alignment_directory_workload_cold_warm_and_backlog_io() {
        for count in [1000, 10000] {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("stamps.json");
            let mut source = DirectoryWorkload { files: count, fail_path: None, changed: false };
            let mut stamps = Stamps::default();
            for scenario in ["cold", "warm_restart", "backlog_one_file"] {
                if scenario != "cold" { stamps = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap(); }
                source.changed = scenario == "backlog_one_file";
                let written = thread_written_bytes();
                let started = std::time::Instant::now();
                let (result, stats) = workload_observe(&mut source, &mut stamps, &file);
                assert_eq!(result.unwrap().len(), count + 100);
                println!("observer files={count} scenario={scenario} elapsed_ms={} written_bytes={} snapshot_bytes={} stats={}", started.elapsed().as_millis(), thread_written_bytes() - written, std::fs::metadata(&file).unwrap().len(), serde_json::to_string(&stats).unwrap());
            }
        }
    }
}
