//! Complete downloads run outside the FUSE store lock. Listing and attribute
//! requests are served while a file is being fetched; only the short install
//! step takes the lock again.
use super::*;
use crate::sync::remote::TransferStats;
use std::sync::mpsc::{sync_channel, SyncSender};

/// A placeholder claimed for download. The claim ends when the result is
/// installed, and also when the download is abandoned or its thread unwinds.
pub(super) struct Download {
    store: Arc<Mutex<Store>>,
    ino: u64,
    path: String,
    expected: RemoteEntry,
    link: SharedRemote,
    finished: bool,
}

impl Drop for Download {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        if let Ok(mut s) = lock(&self.store) {
            if s.downloading.remove(&self.ino) {
                s.desktop.fail_download(&self.path, "按需下载已中断".into());
            }
        }
    }
}

enum Claim {
    Download(Download),
    InFlight,
    Local,
}

/// Claims `ino` for the calling thread. `Local` means there is nothing to do;
/// `InFlight` means another thread is downloading it.
fn claim(store: &Arc<Mutex<Store>>, ino: u64) -> Result<Claim, String> {
    let mut s = lock(store)?;
    match s.begin_download(ino)? {
        Some((path, expected)) => Ok(Claim::Download(Download {
            store: store.clone(),
            ino,
            path,
            expected,
            link: s.link(true),
            finished: false,
        })),
        // Decided under the same lock as the claim, so a download that just
        // ended cannot be mistaken for one that never started.
        None if s.downloading.contains(&ino) => Ok(Claim::InFlight),
        None => Ok(Claim::Local),
    }
}

fn fetch(job: &Download) -> Result<(tempfile::TempPath, TransferStats), String> {
    let (object, objects, view) = {
        let s = lock(&job.store)?;
        (
            s.object(job.ino),
            s.cache.join("objects"),
            s.desktop.clone(),
        )
    };
    // The connection lock is held for the transfer only. The store lock stays
    // free, so the file manager keeps listing and reading other files.
    let mut remote = lock(&job.link)?;
    // One file is checked, not the whole tree: other rounds keep scanning.
    if remote.stat(&job.path)?.as_ref() != Some(&job.expected) {
        return Err("远端文件已变化，请刷新任务后重试".into());
    }
    tracked_download(
        &mut **remote,
        &view,
        &job.path,
        &job.expected,
        object.is_file().then_some(object.as_path()),
        &objects,
    )
}

/// A complete download whose arriving bytes are reported for the progress
/// emblem. Only a delta from the NAS can report fewer bytes than the file has.
pub(super) fn tracked_download(
    remote: &mut dyn crate::sync::remote::RemoteFs,
    view: &Arc<MountView>,
    path: &str,
    expected: &RemoteEntry,
    basis: Option<&Path>,
    dir: &Path,
) -> Result<(tempfile::TempPath, TransferStats), String> {
    let arrived = Arc::new(AtomicU64::new(0));
    let (view, path) = (Arc::clone(view), path.to_owned());
    let report: Arc<dyn Fn(u64) + Send + Sync> = {
        let arrived = Arc::clone(&arrived);
        let (view, path) = (view.clone(), path.clone());
        Arc::new(move |bytes| {
            let total = arrived.fetch_add(bytes, Ordering::Relaxed) + bytes;
            view.advance_download(&path, total);
        })
    };
    let payload: Arc<dyn Fn(u64) + Send + Sync> = {
        let (view, path) = (view.clone(), path.clone());
        Arc::new(move |bytes| view.download_payload(&path, bytes))
    };
    let phase: Arc<dyn Fn(&'static str) + Send + Sync> =
        Arc::new(move |phase| view.set_download_phase(&path, phase));
    crate::traffic::download_metrics(payload, phase, || {
        crate::traffic::download_progress(report, || {
            verified_download(remote, expected, basis, dir)
        })
    })
}

fn commit(
    mut job: Download,
    result: Result<(tempfile::TempPath, TransferStats), String>,
) -> Result<(), String> {
    // Hashing and publishing the staged bytes run outside the Store lock
    // (H-13/S6): only the state rechecks and the atomic commit stay locked.
    let prepared = match &result {
        Ok((temp, _)) => {
            let (object, objects) = {
                let s = lock(&job.store)?;
                (s.object(job.ino), s.cache.join("objects"))
            };
            crate::sync::remote::ContentHash::from_reader(std::fs::File::open(temp).map_err(io)?)
                .map(|hash| (object, hash))
                .map_err(|error| error.to_string())
                .or_else(|error| {
                    // The staged file may have vanished; report as a failed
                    // transfer without holding the lock either.
                    let _ = &objects;
                    Err(error)
                })
        }
        Err(_) => Err(String::new()),
    };
    let mut s = lock(&job.store)?;
    job.finished = true;
    s.downloading.remove(&job.ino);
    let outcome = match result {
        Ok((temp, transfer)) => {
            // The whole file arrived, so the ring is complete until it is local.
            s.desktop.advance_download(&job.path, u64::MAX);
            s.desktop.set_download_phase(&job.path, "saving");
            s.commit_download(job.ino, &job.path, &job.expected, temp, transfer, prepared)
        }
        Err(error) => {
            // Leave the Store lock before touching the remote connection:
            // the stamp invalidation runs outside, then the failure is
            // reported (fail-closed, the stale result is never installed).
            s.discard_failed_transfer(&job.link);
            let (remote, bump) = (s.remote.clone(), true);
            drop(s);
            if let Ok(mut link) = lock(&remote) {
                link.invalidate_stamp(&job.path);
            }
            let mut s = lock(&job.store)?;
            if bump { s.remote_revision = s.remote_revision.wrapping_add(1); }
            s.desktop.fail_download(&job.path, error.clone());
            job.finished = true;
            return Err(error);
        }
    };
    // Ended after the manifest is published, so the file manager never shows
    // a downloaded file as a placeholder between the two.
    match &outcome {
        Ok(()) => s.desktop.end_download(&job.path),
        Err(error) => s.desktop.fail_download(&job.path, error.clone()),
    }
    outcome
}

impl Store {
    /// Fall back to the primary after a dedicated connection fails. A newer
    /// connection installed while the old download ran must remain available.
    pub(super) fn discard_failed_transfer(&mut self, failed: &SharedRemote) {
        if self
            .transfer
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, failed))
        {
            self.transfer = None;
        }
    }

    /// A transfer can use its own connection and learn that the listing's
    /// cached stamp is stale. Invalidate the primary connection as well, and
    /// reject snapshots that were taken before this correction.
    pub(super) fn invalidate_download_stamp(&mut self, path: &str) -> Result<(), String> {
        lock(&self.remote)?.invalidate_stamp(path);
        self.remote_revision = self.remote_revision.wrapping_add(1);
        Ok(())
    }
}

/// Downloads `ino` to completion, waiting for a download another thread started.
pub(super) fn run(store: &Arc<Mutex<Store>>, ino: u64) -> Result<(), String> {
    loop {
        crate::traffic::checkpoint().map_err(io)?;
        match claim(store, ino)? {
            Claim::Download(job) => {
                let result = fetch(&job);
                return commit(job, result);
            }
            Claim::InFlight => std::thread::sleep(Duration::from_millis(20)),
            Claim::Local => return Ok(()),
        }
    }
}

/// Downloads `ino` unless it is local or a download of it is already in flight.
pub(super) fn run_once(store: &Arc<Mutex<Store>>, ino: u64) -> Result<(), String> {
    match claim(store, ino)? {
        Claim::Download(job) => {
            let result = fetch(&job);
            commit(job, result)
        }
        _ => Ok(()),
    }
}

/// Downloads the placeholders an operation is about to change, before that
/// operation takes the store lock.
pub(super) fn prepare(store: &Arc<Mutex<Store>>, inos: &[u64]) -> Result<(), String> {
    crate::traffic::checkpoint().map_err(io)?;
    let pending: Vec<u64> = {
        let s = lock(store)?;
        inos.iter()
            .copied()
            .filter(|ino| s.placeholder(*ino))
            .collect()
    };
    for ino in pending {
        run(store, ino)?;
    }
    Ok(())
}

/// Reports a failed mounted download and leaves its placeholder available.
pub(super) fn record(store: &Mutex<Store>, ino: u64, error: String) {
    if let Ok(mut s) = lock(store) {
        let path = s.node(ino).map(|n| n.path.clone()).unwrap_or_default();
        if let Some(n) = s.manifest.nodes.get_mut(&ino) {
            n.preview_read = 0;
        }
        s.report.error(&path, error);
    }
}

/// Serial download worker owned by the mount. Range reads never enqueue here.
pub(super) struct Hydrator {
    tx: Option<SyncSender<u64>>,
}
impl Hydrator {
    pub(super) fn start(
        store: Arc<Mutex<Store>>,
        cancel: Option<Arc<crate::traffic::Cancellation>>,
    ) -> Result<Self, String> {
        let (tx, rx) = sync_channel::<u64>(256);
        // Store owns a sender. A strong reference here would keep both Store
        // and this idle receiver alive forever if mount startup fails.
        let store = Arc::downgrade(&store);
        std::thread::Builder::new()
            .name("fnsync-hydrate".into())
            .spawn(move || {
                if let Some(flag) = cancel {
                    crate::traffic::bind(flag);
                }
                while let Ok(ino) = rx.recv() {
                    let Some(store) = store.upgrade() else {
                        break;
                    };
                    // The claim is released even when the download panics.
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        run_once(&store, ino)
                    }))
                    .unwrap_or_else(|_| Err("后台下载线程异常退出".into()));
                    if let Err(error) = result {
                        record(&store, ino, error);
                    }
                }
            })
            .map_err(io)?;
        Ok(Self { tx: Some(tx) })
    }
    pub(super) fn sender(&self) -> Option<SyncSender<u64>> {
        self.tx.clone()
    }
    pub(super) fn stop(&mut self) {
        self.tx = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::runner::disk_fixture::CachedDiskRemote;

    struct FailedTransfer;
    impl crate::sync::remote::RemoteFs for FailedTransfer {
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            Err("transfer connection closed".into())
        }
        fn read(
            &mut self,
            _: &str,
            _: Option<&[u8]>,
        ) -> Result<crate::sync::remote::Transfer, String> {
            Err("transfer connection closed".into())
        }
        fn write(
            &mut self,
            _: &str,
            _: &[u8],
            _: Option<&RemoteEntry>,
        ) -> Result<TransferStats, String> {
            Err("transfer connection closed".into())
        }
        fn mkdir(&mut self, _: &str) -> Result<(), String> {
            Err("transfer connection closed".into())
        }
        fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> {
            Err("transfer connection closed".into())
        }
    }

    #[test]
    fn failed_transfer_falls_back_to_the_healthy_primary() {
        let (mount, cache, primary, _dir) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, primary.clone()).unwrap();
        let ino = s.inode("old").unwrap();
        s.transfer = Some(Arc::new(Mutex::new(Box::new(FailedTransfer))));
        let store = Arc::new(Mutex::new(s));
        assert!(run(&store, ino).is_err());
        run(&store, ino).expect("the next download must use the still-healthy primary");
        let s = lock(&store).unwrap();
        assert!(Arc::ptr_eq(&s.remote, &primary));
        assert!(s.transfer.is_none());
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"data");
    }

    #[test]
    fn progress_real_failed_claim_reports_failure_and_retry_publishes_completion() {
        let (mount, cache, primary, _dir) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, primary).unwrap();
        let ino = s.inode("old").unwrap();
        let view = s.desktop.clone();
        s.transfer = Some(Arc::new(Mutex::new(Box::new(FailedTransfer))));
        let store = Arc::new(Mutex::new(s));
        assert!(run(&store, ino).is_err());
        let snapshots = view.transfers();
        assert_eq!(snapshots[0].phase, "failed");
        assert!(snapshots[0].error.as_ref().unwrap().contains("closed"));
        run(&store, ino).unwrap();
        let snapshots = view.transfers();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].phase, "completed");
        assert_eq!(snapshots[0].completed_files, 1);
        assert!(lock(&store).unwrap().node(ino).unwrap().cached);
    }

    #[test]
    fn progress_abandoned_claim_releases_download_and_never_reports_success() {
        let (mount, cache, primary, _dir) = super::super::tests::quota_fixture();
        let s = Store::load(&mount, &cache, primary).unwrap();
        let ino = s.inode("old").unwrap();
        let view = s.desktop.clone();
        let store = Arc::new(Mutex::new(s));
        let Claim::Download(job) = claim(&store, ino).unwrap() else {
            panic!("not claimed");
        };
        drop(job);
        assert!(lock(&store).unwrap().downloading.is_empty());
        assert_eq!(view.transfers()[0].phase, "failed");
        assert_eq!(view.transfers()[0].completed_files, 0);
    }

    #[test]
    fn failed_synchronous_transfer_falls_back_to_the_healthy_primary() {
        let (mount, cache, primary, _dir) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, primary.clone()).unwrap();
        let ino = s.inode("old").unwrap();
        s.transfer = Some(Arc::new(Mutex::new(Box::new(FailedTransfer))));
        assert!(s.hydrate(ino).is_err());
        s.hydrate(ino)
            .expect("the next synchronous download must use the healthy primary");
        assert!(Arc::ptr_eq(&s.remote, &primary));
        assert!(s.transfer.is_none());
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"data");
    }

    #[test]
    fn failed_old_transfer_keeps_a_reconnected_transfer() {
        let (mount, cache, primary, _dir) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, primary.clone()).unwrap();
        let ino = s.inode("old").unwrap();
        s.transfer = Some(Arc::new(Mutex::new(Box::new(FailedTransfer))));
        let store = Arc::new(Mutex::new(s));
        let Claim::Download(job) = claim(&store, ino).unwrap() else {
            panic!("placeholder should claim its download");
        };
        let result = fetch(&job);
        assert!(result.is_err());
        lock(&store).unwrap().transfer = Some(primary.clone());
        assert!(commit(job, result).is_err());
        assert!(lock(&store)
            .unwrap()
            .transfer
            .as_ref()
            .is_some_and(|link| Arc::ptr_eq(link, &primary)));
        run(&store, ino).unwrap();
    }

    #[test]
    fn changed_download_refreshes_the_primary_listing_before_retry() {
        retry_after_change(false);
    }

    #[test]
    fn changed_synchronous_download_refreshes_the_primary_listing_before_retry() {
        retry_after_change(true);
    }

    fn retry_after_change(synchronous: bool) {
        use crate::sync::runner::disk_fixture::{CachedDiskRemote, DiskRemote};
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("remote.bin");
        fs::write(&file, b"before").unwrap();
        let mut disk = DiskRemote {
            file: file.clone(),
            entry: None,
        };
        disk.refresh();
        let old = disk.entry.clone();
        let primary: SharedRemote = Arc::new(Mutex::new(Box::new(CachedDiskRemote {
            disk,
            listing: old.clone(),
        })));
        let mount = dir.path().join("mount");
        fs::create_dir(&mount).unwrap();
        let mut s = Store::load(&mount, &dir.path().join("cache"), primary).unwrap();
        s.transfer = Some(Arc::new(Mutex::new(Box::new(CachedDiskRemote {
            disk: DiskRemote {
                file: file.clone(),
                entry: old.clone(),
            },
            listing: old,
        }))));
        let ino = s.inode("large.bin").unwrap();
        let store = Arc::new(Mutex::new(s));
        fs::write(file, b"after!").unwrap();

        let download = || {
            if synchronous {
                lock(&store).unwrap().hydrate(ino)
            } else {
                run(&store, ino)
            }
        };
        assert!(download().is_err());
        assert!(!lock(&store).unwrap().node(ino).unwrap().cached);
        lock(&store).unwrap().tick().unwrap();
        download().unwrap();
        assert_eq!(
            fs::read(lock(&store).unwrap().object(ino)).unwrap(),
            b"after!"
        );
    }

    #[test]
    fn classification_matches_process_names_only() {
        // Process names are matched as substrings of comm and cmdline; the
        // caller decides which pid to inspect.
        assert!(ranges::is_background_reader("gst-audio-thumb"));
        assert!(ranges::is_background_reader(
            "/usr/bin/python3\0/usr/bin/gnome-desktop-thumbnailer\0-s\0256\0file:///a.mp4\0"
        ));
        assert!(ranges::is_background_reader("tracker-miner-f"));
        // A file manager copies what the user asked for; it is not an indexer.
        assert!(!ranges::is_background_reader(
            "nautilus --gapplication-service"
        ));
        assert!(!ranges::is_background_reader("mpv /home/me/FNdrive/a.mkv"));
        assert!(!ranges::is_background_reader(""));
    }

    /// Serves a download the way the NAS client does: a metered body streamed
    /// to the destination. `share` is how much of the file the body carries.
    struct Metered(
        CachedDiskRemote,
        f64,
        Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
    );
    impl crate::sync::remote::RemoteFs for Metered {
        fn invalidate_stamp(&mut self, path: &str) {
            self.0.invalidate_stamp(path)
        }
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            self.0.scan()
        }
        fn stat(&mut self, path: &str) -> Result<Option<RemoteEntry>, String> {
            self.0.stat(path)
        }
        fn read(
            &mut self,
            path: &str,
            basis: Option<&[u8]>,
        ) -> Result<crate::sync::remote::Transfer, String> {
            self.0.read(path, basis)
        }
        fn read_to(
            &mut self,
            _: &str,
            _: Option<&Path>,
            dest: &Path,
        ) -> Result<TransferStats, String> {
            let length = fs::metadata(&self.0.disk.file).map_err(io)?.len();
            let mut body = crate::traffic::download(
                File::open(&self.0.disk.file)
                    .map_err(io)?
                    .take((length as f64 * self.1) as u64),
            );
            let mut out = crate::traffic::download_output(File::create(dest).map_err(io)?);
            let mut copied = 0;
            if let Some((arrived, resume)) = self.2.take() {
                copied += std::io::copy(&mut (&mut body).take(length / 2), &mut out).map_err(io)?;
                arrived.send(()).unwrap();
                resume
                    .recv_timeout(Duration::from_secs(5))
                    .map_err(|e| e.to_string())?;
            }
            copied += std::io::copy(&mut body, &mut out).map_err(io)?;
            if copied != length {
                return Err("下载长度与远端元数据不符".into());
            }
            Ok(TransferStats {
                wire_bytes: copied,
                delta: false,
            })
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
    fn tracked_download_reports_the_bytes_that_arrive() {
        use crate::sync::runner::disk_fixture::DiskRemote;
        // A complete body, then one that stops halfway: the ring shows what arrived.
        for (share, complete, progress) in [(1.0, true, 100), (0.5, false, 50)] {
            let dir = tempfile::tempdir().unwrap();
            let objects = dir.path().join("objects");
            fs::create_dir(&objects).unwrap();
            let mut disk = DiskRemote {
                file: dir.path().join("remote.bin"),
                entry: None,
            };
            fs::write(&disk.file, vec![23; 4096]).unwrap();
            disk.refresh();
            let entry = disk.entry.clone().unwrap();
            let mut remote = Metered(
                CachedDiskRemote {
                    disk,
                    listing: Some(entry.clone()),
                },
                share,
                None,
            );
            let view = Arc::new(MountView::default());
            view.begin_download("large.bin", entry.size);
            let result = tracked_download(&mut remote, &view, "large.bin", &entry, None, &objects);
            assert_eq!(result.is_ok(), complete, "{result:?}");
            assert_eq!(view.status("large.bin", "online").progress, Some(progress));
            if complete {
                assert_eq!(view.transfers()[0].phase, "verifying");
                assert_eq!(view.transfers()[0].eta_seconds, None);
            }
            if let Ok((temp, _)) = result {
                assert_eq!(fs::read(&temp).unwrap(), vec![23; 4096]);
            }
        }
    }

    #[test]
    fn application_open_reports_partial_progress_then_cached_completion() {
        use crate::sync::runner::disk_fixture::DiskRemote;
        let dir = tempfile::tempdir().unwrap();
        let mount = dir.path().join("mount");
        fs::create_dir(&mount).unwrap();
        let mut disk = DiskRemote {
            file: dir.path().join("remote.bin"),
            entry: None,
        };
        fs::write(&disk.file, vec![23; 4096]).unwrap();
        disk.refresh();
        let entry = disk.entry.clone();
        let (arrived, waiting) = std::sync::mpsc::channel();
        let (resume, paused) = std::sync::mpsc::channel();
        let remote: SharedRemote = Arc::new(Mutex::new(Box::new(Metered(
            CachedDiskRemote {
                disk,
                listing: entry,
            },
            1.0,
            Some((arrived, paused)),
        ))));
        let s = Store::load(&mount, &dir.path().join("cache"), remote).unwrap();
        let ino = s.inode("large.bin").unwrap();
        let view = s.desktop.clone();
        let store = Arc::new(Mutex::new(s));
        std::thread::scope(|scope| {
            let opening =
                scope.spawn(|| ranges::open_requested(&store, ino, libc::O_RDONLY, false));
            waiting.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(
                view.status("large.bin", "online"),
                Status {
                    state: "transferring",
                    progress: Some(50)
                }
            );
            resume.send(()).unwrap();
            opening.join().unwrap().unwrap();
        });
        let entry = *view.tree.read().unwrap().get("large.bin").unwrap();
        assert_eq!(view.status("large.bin", entry.state).state, "cached");
        assert!(lock(&store).unwrap().node(ino).unwrap().cached);
    }
}
