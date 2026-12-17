//! Upload a stable cache snapshot without holding the FUSE metadata lock.
use super::*;
use crate::name_experiment::{NamePolicySnapshot, NamePolicySource};

struct Job {
    store: Arc<Mutex<Store>>,
    node: Node,
    object: PathBuf,
    cache: PathBuf,
    link: SharedRemote,
    view: Arc<MountView>,
    preserve: bool,
    mode: Mode,
    name_policy: NamePolicySource,
    name_snapshot: NamePolicySnapshot,
}
impl Drop for Job {
    fn drop(&mut self) {
        if let Ok(mut s) = lock(&self.store) {
            s.uploading.remove(&self.node.ino);
            s.remote_revision = s.remote_revision.wrapping_add(1);
        }
    }
}
impl Job {
    fn unchanged(&self, s: &Store) -> bool {
        !s.stopping
            && !s.name_blocked(&self.node.path)
            && s.manifest.nodes.get(&self.node.ino).is_some_and(|n| {
                !n.deleted
                    && n.path == self.node.path
                    && n.baseline == self.node.baseline
                    && n.edit_revision == self.node.edit_revision
                    && n.size == self.node.size
                    && n.mtime == self.node.mtime
            })
    }
    fn basis(&self, entry: &RemoteEntry) -> PathBuf {
        self.cache.join("recovery").join(format!(
            "{}-{}",
            super::super::remote::digest(self.node.path.as_bytes()),
            super::super::remote::digest(entry.fingerprint.as_bytes())
        ))
    }
}

pub(super) fn retry_observation(store: &Store, ino: u64, snapshot: &BTreeMap<String, RemoteEntry>) -> Result<(String, String), String> {
    let node = store.node(ino)?;
    let path = node.path.clone();
    let observation = super::super::remote::digest(&serde_json::to_vec(&(
        node.ino, &node.path, node.size, node.mtime, node.perm, node.edit_revision,
        &node.baseline, node.deleted, node.local_only, node.unbased, snapshot.get(&path),
        store.mode, store.preserve_remote_originals, store.conflict_preference, store.name_snapshot,
    )).map_err(|error| error.to_string())?);
    Ok((path, observation))
}

pub(super) fn sync(
    store: &Arc<Mutex<Store>>,
    ino: u64,
    snapshot: &BTreeMap<String, RemoteEntry>,
) -> Result<(), String> {
    refresh_store_policy(store)?;
    let (transfer, path, observation) = {
        let mut s = lock(store)?;
        let (path, observation) = retry_observation(&s, ino, snapshot)?;
        if let Some(error) = s.retries.waiting(&path, &observation, Instant::now()) { return Err(error); }
        (s.transfer.clone(), path, observation)
    };
    let result = sync_inner(store, ino, snapshot);
    {
        let mut s = lock(store)?;
        match &result {
            Err(error) => s.retries.failed(&path, observation, error, Instant::now()),
            Ok(()) => s.retries.succeeded(&path),
        }
    }
    if result.is_err() {
        if let Some(link) = transfer {
            let failed = lock(&link).is_ok_and(|remote| remote.needs_reconnect());
            if failed {
                lock(store)?.discard_failed_transfer(&link);
            }
        }
    }
    result
}

fn sync_inner(
    store: &Arc<Mutex<Store>>,
    ino: u64,
    snapshot: &BTreeMap<String, RemoteEntry>,
) -> Result<(), String> {
    let job = {
        let mut s = lock(store)?;
        let n = s.node(ino)?.clone();
        if s.stopping
            || s.mode == Mode::UploadOnly
            || !n.dirty
            || n.deleted
            || n.local_only
            || s.name_blocked(&n.path)
            || s.open.get(&ino).copied().unwrap_or(0) > 0
            || s.uploading.contains(&ino)
        {
            return Ok(());
        }
        if n.is_dir {
            return s.sync_node(ino, snapshot);
        }
        if n.path
            .match_indices('/')
            .any(|(at, _)| snapshot.get(&n.path[..at]).is_some_and(|e| !e.is_dir))
        {
            return Ok(());
        }
        s.uploading.insert(ino);
        s.remote_revision = s.remote_revision.wrapping_add(1);
        Job {
            store: store.clone(),
            object: s.object(ino),
            cache: s.cache.clone(),
            link: s.link(true),
            view: s.desktop.clone(),
            preserve: s.preserve_remote_originals,
            mode: s.mode,
            name_policy: s.name_policy.clone(),
            name_snapshot: s.name_snapshot,
            node: n,
        }
    };
    // Reflink where supported; copying and hashing otherwise run without Store.
    let source = stage_in(&job.cache.join("uploads"))?;
    {
        let mut input = File::open(&job.object).map_err(io)?;
        let mut output = OpenOptions::new().write(true).open(&source).map_err(io)?;
        if unsafe {
            libc::ioctl(
                output.as_raw_fd(),
                0x40049409 as libc::c_ulong,
                input.as_raw_fd(),
            )
        } != 0
        {
            std::io::copy(&mut input, &mut output).map_err(io)?;
        }
        output.sync_all().map_err(io)?;
        output
            .set_modified(UNIX_EPOCH + Duration::from_secs(job.node.mtime))
            .map_err(io)?;
    }
    {
        let s = lock(store)?;
        if !job.unchanged(&s) || s.open.get(&ino).copied().unwrap_or(0) > 0 {
            return Ok(());
        }
    }
    let mut remote = lock(&job.link)?;
    if !accepts_entry(&**remote, &job.node.path, Some(job.node.size)) {
        return Ok(());
    }
    let current = remote.stat(&job.node.path)?;
    let mismatch =
        ((job.node.unbased || job.preserve) && current.is_some()) || current != job.node.baseline;
    if mismatch {
        let downloaded = if let Some(entry) = current.as_ref().filter(|e| !e.is_dir) {
            let (temp, stats) =
                verified_download(&mut **remote, entry, None, &job.cache.join("uploads"))?;
            Some((temp, stats))
        } else {
            None
        };
        drop(remote);
        let identical = if let Some((temp, _)) = downloaded.as_ref() {
            digest_file(temp)? == digest_file(&source)?
        } else {
            false
        };
        let mut s = lock(store)?;
        if !job.unchanged(&s) || s.open.get(&ino).copied().unwrap_or(0) > 0 {
            return Ok(());
        }
        let before = s.manifest.clone();
        if identical {
            let n = s.manifest.nodes.get_mut(&ino).unwrap();
            // Verified bytes alone do not acknowledge a newer local touch.
            // Bind the replay to the same remote object and the exact time
            // we submitted. Never replay a protected or imported file.
            let newer_touch = job.mode == Mode::TwoWay && !job.preserve && !n.unbased
                && current.as_ref().zip(n.baseline.as_ref()).is_some_and(|(entry, base)| {
                    entry.path == base.path && entry.generation == base.generation
                        && entry.same_file_content(base) && n.pending_time == Some(entry.mtime)
                        && n.mtime != entry.mtime
                });
            n.baseline = current;
            n.dirty = newer_touch;
            n.pending_time = None;
            n.unbased = false;
            return save_or_restore(&mut s, before);
        }
        // Preserve edits as a conflict inode. Its upload is handled by the next
        // round after publishing the new path; no network work under Store.
        let path = if job.preserve {
            super::super::runner::revision_name(&job.node.path)?
        } else {
            s.conflict_path(&job.node.path, ino)
        };
        let n = s.manifest.nodes.get_mut(&ino).unwrap();
        n.path = path;
        n.baseline = None;
        n.pending_time = None;
        n.unbased = false;
        n.conflict = true;
        n.pinned = true;
        let mut downloaded_stats = None;
        if let Some(entry) = current {
            let original = s.insert(job.node.path.clone(), entry.is_dir, Some(entry));
            if let Some((temp, stats)) = downloaded {
                if let Err(error) = publish(temp, &s.object(original), true) {
                    s.manifest = before;
                    return Err(error);
                }
                s.manifest.nodes.get_mut(&original).unwrap().cached = true;
                downloaded_stats = Some(stats);
            }
        }
        save_or_restore(&mut s, before)?;
        if let Some(stats) = downloaded_stats {
            s.report
                .transfer(job.node.size, stats.wire_bytes, stats.delta);
            s.report.downloaded += 1;
            s.report.event(&job.node.path, "dl");
        }
        s.report.conflicts += 1;
        s.report.event(&job.node.path, "conflict");
        return Ok(());
    }
    if job.mode != Mode::TwoWay {
        return Ok(());
    }
    if let Some(base) = job.node.baseline.as_ref() {
        if base.mtime != job.node.mtime && base.size == job.node.size
            && matches_entry(&source, base)? && job.node.pending_time != Some(job.node.mtime)
        {
            // Never acquire Store while holding a transfer link. write_from
            // checks the expected revision again under the publication lock.
            drop(remote);
            {
                let mut s = lock(store)?;
                if !job.unchanged(&s) || s.open.get(&ino).copied().unwrap_or(0) > 0 {
                    return Ok(());
                }
                let before = s.manifest.clone();
                s.manifest.nodes.get_mut(&ino).unwrap().pending_time = Some(job.node.mtime);
                save_or_restore(&mut s, before)?;
            }
            remote = lock(&job.link)?;
            if !accepts_entry(&**remote, &job.node.path, Some(job.node.size)) {
                return Ok(());
            }
        }
    }
    progress::upload(job.view.progress.clone(), &job.node.path, || {
        if let Some(expected) = &job.node.baseline {
            let basis = job.basis(expected);
            if !matches_entry(&basis, expected)? {
                let (saved, _) =
                    verified_download(&mut **remote, expected, None, &job.cache.join("recovery"))?;
                publish(saved, &basis, true)?;
            }
        }
        names::admit_remote_mutation(&mut **remote, &job.name_policy, job.name_snapshot, &job.node.path)?;
        let sent = remote.write_from(&job.node.path, &source, job.node.baseline.as_ref())?;
        crate::traffic::upload_phase("verifying");
        let verify = stage_in(&job.cache.join("uploads"))?;
        let received = remote.read_to(&job.node.path, None, &verify)?;
        if digest_file(&verify)? != digest_file(&source)? {
            return Err("上传回读校验失败，dirty 缓存已保留".into());
        }
        let mut updated = remote.stat(&job.node.path)?.ok_or("上传文件未出现在远端")?;
        if updated.is_dir || !matches_entry(&source, &updated)? {
            return Err("上传回读后远端再次变化，dirty 缓存已保留".into());
        }
        let hash = crate::sync::remote::ContentHash::from_reader(File::open(&source).map_err(io)?)?;
        remote.remember_content(&job.node.path, &updated, hash.clone())?;
        updated.content_hash = Some(hash);
        // The uploaded bytes become recovery basis even if a concurrent editor
        // has already changed the live object. Never overwrite that live object.
        let saved = copy_in(&job.cache.join("recovery"), &source)?;
        publish(saved, &job.basis(&updated), true)?;
        drop(remote);
        crate::traffic::upload_phase("saving");
        let mut s = lock(store)?;
        if s.stopping {
            return Err("挂载已停止，上传结果将在恢复后核对，dirty 缓存已保留".into());
        }
        let before = s.manifest.clone();
        let unchanged = job.unchanged(&s) && s.open.get(&ino).copied().unwrap_or(0) == 0;
        let n = s
            .manifest
            .nodes
            .get_mut(&ino)
            .ok_or("上传期间本地文件已移除")?;
        if n.deleted || n.path != job.node.path {
            if let Some(pending) = s
                .manifest
                .deletes
                .iter_mut()
                .find(|d| d.path == job.node.path)
            {
                if pending.expected == job.node.baseline.clone().unwrap_or_else(|| updated.clone())
                {
                    pending.expected = updated;
                }
            } else {
                s.manifest.deletes.push(PendingDelete {
                    path: job.node.path.clone(),
                    expected: updated,
                });
            }
        } else if n.baseline == job.node.baseline {
            n.baseline = Some(updated);
            n.pending_time = None;
            n.unbased = false;
            n.dirty = !unchanged;
            if unchanged {
                n.size = n.baseline.as_ref().unwrap().size;
                n.mtime = n.baseline.as_ref().unwrap().mtime;
            }
        }
        save_or_restore(&mut s, before)?;
        s.report
            .transfer(job.node.size, sent.wire_bytes, sent.delta);
        s.report
            .transfer(job.node.size, received.wire_bytes, received.delta);
        s.report.uploaded += 1;
        s.report.event(&job.node.path, "up");
        Ok(())
    })
}

/// Publishing success is conditional on durable metadata. A failed save must
/// leave the live object dirty as well as the on-disk journal.
fn save_or_restore(store: &mut Store, before: Manifest) -> Result<(), String> {
    store.remote_revision = store.remote_revision.wrapping_add(1);
    if let Err(error) = store.save() {
        store.manifest = before;
        return Err(error);
    }
    Ok(())
}
