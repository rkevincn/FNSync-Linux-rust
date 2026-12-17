//! Durable NAS rename and move. A submitted operation is never replayed.
use super::{publication::PublicationLock, streaming::signature_body, SyncClient};
use crate::{
    model::Filter,
    name_experiment::{NamePolicySnapshot, PolicyAdmissionError, PolicyRequirement},
    sync::{path_rules::NameIndex, remote::{digest, RemoteEntry}, rename_types::*, runner::atomic_write},
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fs::{self, File, OpenOptions}, os::fd::AsRawFd, path::{Path, PathBuf}};

#[derive(Serialize, Deserialize)]
struct Intent {
    #[serde(default)]
    format: u32,
    #[serde(default)]
    request: Option<RenameIntent>,
    from: String,
    to: String,
    expected: RemoteEntry,
    tree: BTreeMap<String, RemoteEntry>,
    locks: Vec<PublicationLock>,
    phase: RenamePhase,
    #[serde(default)]
    cancelled: Option<NoSendReason>,
    released: usize,
    #[serde(default)]
    parents: BTreeMap<String, u64>,
}
impl Intent {
    fn save(&self, path: &Path) -> Result<(), String> {
        atomic_write(path, &serde_json::to_vec(self).map_err(|e| e.to_string())?)
    }
}
#[derive(Debug)]
enum RpcError { NotSubmitted(NoSendReason), Uncertain(String) }

fn remove_intent(path: &Path) -> Result<(), String> {
    match fs::remove_file(path) {
        Ok(()) => {},
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {},
        Err(e) => return Err(e.to_string()),
    }
    File::open(path.parent().ok_or("改名记录缺少父目录")?).and_then(|f| f.sync_all()).map_err(|e| e.to_string())
}
fn journal_lock(path: &Path) -> Result<File, String> {
    let guard = OpenOptions::new().create(true).truncate(false).read(true).write(true)
        .open(path.with_extension("guard")).map_err(|e| e.to_string())?;
    if unsafe { libc::flock(guard.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err("另一进程正在核实此改名，已暂停相关路径".into());
    }
    Ok(guard)
}
fn same_tree(before: &BTreeMap<String, RemoteEntry>, after: &BTreeMap<String, RemoteEntry>) -> bool {
    before == after
}

fn same_moved_tree(before: &BTreeMap<String, RemoteEntry>, after: &BTreeMap<String, RemoteEntry>) -> bool {
    before.len() == after.len() && before.iter().all(|(path, old)| after.get(path).is_some_and(|new| {
        old.is_dir == new.is_dir && (old.is_dir || (old.size == new.size && old.mtime == new.mtime && old.fingerprint == new.fingerprint))
    }))
}

fn receipt_authorized(current: Option<&str>, receipt: Option<&str>) -> Result<bool, String> {
    let receipt = receipt.ok_or("缺少本次改名的本地回执，不能清理未知记录")?;
    let current = current.ok_or("改名记录缺少本地回执标识")?;
    Ok(receipt == current)
}

fn begin_rename_publications(journal: &super::local_changes::Journal,
    locks: &[PublicationLock], from: &str, to: &str) -> Result<(), String> {
    let mut targets = [from, to];
    targets.sort();
    for (lock, target) in locks.iter().zip(targets) { journal.begin(&lock.owner, target)?; }
    Ok(())
}

impl SyncClient {
    fn rename_journal(&self, from: &str, to: &str) -> Result<PathBuf, String> {
        self.user_path(from)?;
        self.user_path(to)?;
        if from == to || to.starts_with(&(from.to_owned() + "/")) || from.starts_with(&(to.to_owned() + "/")) {
            return Err("移动路径相同或存在祖先重叠".into());
        }
        let dir = crate::session::state_path("rename-intents");
        fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let key = serde_json::to_vec(&(self.identity(), from, to)).map_err(|e| e.to_string())?;
        Ok(dir.join(format!("{}.json", digest(&key))))
    }

    /// The server's own block signature avoids reconstructing file contents,
    /// even when an ordinary-sync canonical signature uses a different block.
    pub(crate) fn rename_stamp(&mut self, path: &str, file: &super::RemoteFile) -> Result<RemoteEntry, String> {
        if file.is_dir {
            return Ok(file.directory_entry(path[self.root.len()+1..].into()));
        }
        if file.size == 0 { return self.file_stamp(path, 0); }
        let (mut sig, mut versions) = self.signature_from_nas(path, file.size, file.size, file.mtime, &mut signature_body(None)?)?;
        self.verify_signature_revision(path, file.size, &mut sig, &mut versions, file.mtime)?;
        Ok(RemoteEntry {
            content_hash: None,
            server_revision: versions.server_revision, path: path[self.root.len()+1..].into(), is_dir: false, directory_birth_time: None, size: file.size,
            mtime: file.mtime, fingerprint: format!("rsync-{}-{}", sig.block, sig.fingerprint),
            version: versions.file, content_version: versions.content, generation: versions.generation })
    }

    fn rename_tree(&mut self, path: &str) -> Result<Option<BTreeMap<String, RemoteEntry>>, String> {
        self.read_rename_tree(path, None).map_err(|error| error.to_string())
    }

    fn read_rename_tree(&mut self, path: &str, destination: Option<(&str, &Filter)>)
        -> Result<Option<BTreeMap<String, RemoteEntry>>, NoSendReason>
    {
        let error = NoSendReason::PreflightFailed;
        let (parent, name) = path.rsplit_once('/').ok_or_else(|| error("改名源缺少父目录".into()))?;
        let Some(root) = self.login.list(parent).map_err(error)?.into_iter().find(|f| f.name == name) else { return Ok(None); };
        let relative = self.root.len() + 1;
        let check_filter = |child: &str, file: &super::RemoteFile| {
            if let Some((to, filter)) = destination {
                let size = (!file.is_dir).then_some(file.size);
                let target = format!("{}{}", &to[relative..], &child[path.len()..]);
                if filter.exclude(&child[relative..], size).is_some() || filter.exclude(&target, size).is_some() {
                    return Err(NoSendReason::ModeDenied);
                }
            }
            Ok(())
        };
        let is_dir = root.is_dir;
        check_filter(path, &root)?;
        let mut tree = BTreeMap::from([(String::new(), self.rename_stamp(path, &root).map_err(error)?)]);
        let mut dirs = if is_dir { vec![path.to_owned()] } else { Vec::new() };
        while let Some(dir) = dirs.pop() {
            // Do not hide excluded entries or publication locks inside a moved
            // directory. Any child writer must finish before this snapshot.
            let files = self.login.list(&dir).map_err(error)?;
            if files.iter().any(|f| super::is_publication_artifact(&f.name)) {
                return Err(error("改名目录内有未完成提交锁，已保留原目录与改名意图".into()));
            }
            for file in files {
                let child = format!("{dir}/{}", file.name);
                check_filter(&child, &file)?;
                if file.is_dir { dirs.push(child.clone()); }
                tree.insert(child[path.len()+1..].to_owned(), self.rename_stamp(&child, &file).map_err(error)?);
            }
        }
        Ok(Some(tree))
    }

    fn release_rename_locks(&mut self, intent: &mut Intent, path: &Path) -> Result<(), String> {
        let mut first_error = None;
        for released in intent.released..intent.locks.len() {
            let lock = &intent.locks[intent.locks.len() - 1 - released];
            if let Err(error) = lock.release_if_owned(self) {
                first_error.get_or_insert(error);
                continue;
            }
            // Persist only the contiguous progress. A later retry can observe
            // already released locks as absent or belonging to a new owner.
            if first_error.is_none() {
                intent.released += 1;
                if let Err(error) = intent.save(path) {
                    first_error = Some(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn load_rename(path: &Path, from: &str, to: &str) -> Result<Option<Intent>, String> {
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.to_string()),
        };
        let record: Intent = serde_json::from_slice(&bytes)
            .map_err(|e| format!("改名记录损坏，已暂停：{e}"))?;
        let mut targets = [from, to];
        targets.sort();
        if record.from != from
            || record.to != to
            || !matches!((record.format, &record.request), (0, None) | (2, Some(_)))
            || record.tree.get("").is_none()
            || record.locks.len() != 2
            || record.released > 2
            || record.locks.iter().zip(targets).any(|(lock, target)| {
                let (parent, name) = target.rsplit_once('/').unwrap();
                lock.path != format!("{parent}/.fnsync-publish-{}", digest(name.as_bytes()))
                    || !lock.owner.starts_with("owner-")
                    || lock.owner.contains(['/', '\\', '\0'])
            })
        {
            return Err("改名记录或锁信息与原始路径不一致，已暂停".into());
        }
        Ok(Some(record))
    }

    fn check_rename_route(&mut self, from: &str, to: &str, kind: RenameKind, submitted: bool, check_names: bool)
        -> Result<BTreeMap<String, u64>, NoSendReason>
    {
        let from = &from[self.root.len()+1..];
        let to = &to[self.root.len()+1..];
        let temporary = format!("{from}.x17895_SYNC.tmp");
        if to == temporary || to.starts_with(&format!("{temporary}/")) {
            return Err(NoSendReason::PreflightFailed("移动目标与 NAS 临时路径重叠".into()));
        }
        let mut parents = std::collections::BTreeSet::from([""]);
        for path in [from, to] {
            parents.extend(path.match_indices('/').map(|(at, _)| &path[..at]));
        }
        let mut identities = BTreeMap::new();
        let mut names = Vec::new();
        for &dir in &parents {
            let parent = if dir.is_empty() {
                self.root.clone()
            } else {
                if !identities.contains_key(dir) { return Err(NoSendReason::SourceChanged); }
                if check_names {
                    NameIndex::new(names.iter().cloned()).check(dir).map_err(NoSendReason::NameConflict)?;
                }
                format!("{}/{dir}", self.root)
            };
            let entries = self.login.list(&parent).map_err(NoSendReason::PreflightFailed)?;
            for file in entries {
                let absolute = format!("{parent}/{}", file.name);
                let path = &absolute[self.root.len()+1..];
                // The official server first uses ordinary rename into this
                // fixed path. Never replace or claim a preexisting temp.
                // This preflight cannot close the server's subsequent race.
                if path == temporary {
                    return Err(NoSendReason::PreflightFailed(format!(
                        "NAS 改名临时路径已存在，已保留原件并停止提交：{temporary}")));
                }
                if super::is_publication_artifact(&file.name) { continue; }
                if path == to && !submitted { return Err(NoSendReason::TargetExists); }
                if path == from && (kind == RenameKind::UserRepair || submitted) { continue; }
                if parents.contains(path) {
                    if !file.is_dir || (kind == RenameKind::NativeMove && file.btim == 0) {
                        return Err(NoSendReason::PreflightFailed(format!("无法确认 NAS 移动父目录身份：{path}")));
                    }
                    identities.insert(path.to_owned(), file.btim);
                }
                if check_names { names.push((path.to_owned(), file.is_dir)); }
            }
        }
        if check_names {
            let index = NameIndex::new(names);
            if kind != RenameKind::UserRepair && !submitted {
                index.check(from).map_err(NoSendReason::NameConflict)?;
            }
            index.check_excluding(to, from).map_err(NoSendReason::NameConflict)?;
        }
        if kind != RenameKind::NativeMove { identities.clear(); }
        Ok(identities)
    }

    fn clean_cancelled(&mut self, record: &mut Intent, path: &Path) -> CleanupState {
        // Prepared proves that the mutation entry point has not been reached.
        // Persist that evidence before attempting to release any owned locks.
        record.phase = RenamePhase::CleanupOnly;
        if record.save(path).is_err() {
            return CleanupState::RetryOwnedArtifacts;
        }
        if crate::traffic::finish_cleanup(|| self.release_rename_locks(record, path)).is_err() {
            return CleanupState::RetryOwnedArtifacts;
        }
        record.phase = RenamePhase::CancelledNoSend;
        if record.save(path).is_err() || remove_intent(path).is_err() {
            return CleanupState::RetryOwnedArtifacts;
        }
        CleanupState::Complete
    }

    fn verify_rename(&mut self, record: &mut Intent, path: &Path, kind: RenameKind) -> Result<(RemoteEntry, RenameReceipt), String> {
        let (from, to) = (record.from.as_str(), record.to.as_str());
        let entry = crate::traffic::finish_cleanup(|| -> Result<RemoteEntry, String> {
            if self.needs_reconnect() { self.renew_sync_session()?; }
            let parents = self.check_rename_route(from, to, kind, true, kind != RenameKind::NativeMove)
                .map_err(|e| e.to_string())?;
            if parents != record.parents { return Err("NAS 移动父目录身份已变化，保留记录待核实".into()); }
            if self.rename_tree(from)?.is_some() {
                return Err("旧名称仍存在，不能确认改名已完成".into());
            }
            let target = self.rename_tree(to)?.ok_or("新名称不存在，改名结果待核实")?;
            if !same_moved_tree(&record.tree, &target) {
                return Err("新名称的内容或子树与改名前不一致".into());
            }
            let moved: Vec<_> = self.canonical.keys()
                .filter(|p| *p == from || p.starts_with(&format!("{from}/")))
                .cloned().collect();
            for old in moved {
                if let Some(value) = self.canonical.remove(&old) {
                    self.canonical.insert(format!("{to}{}", &old[from.len()..]), value);
                }
            }
            let root = target.get("").ok_or("核实快照缺少根")?.clone();
            if root.is_dir { Ok(root) } else { self.file_stamp(to, root.size) }
        })?;
        record.phase = RenamePhase::Verified;
        record.save(path)?;
        Ok((entry, RenameReceipt(record.locks[0].owner.clone())))
    }

    fn rpc_rename(&mut self, from: &str, to: &str, expected: &RemoteEntry) -> Result<(), RpcError> {
        use crate::sync::gateway::{encode_path, Endpoint};
        let before_send = |error| RpcError::NotSubmitted(NoSendReason::PreflightFailed(error));
        self.user_path(from).map_err(before_send)?;
        self.user_path(to).map_err(before_send)?;
        let mut headers = vec![("x-src", encode_path(from)), ("x-dst", encode_path(to)),
            ("x-sync-no-replace", "1".into())];
        if let Some(version) = expected.server_revision {
            headers.push(("x-sync-base-epoch", version.epoch.to_string()));
            headers.push(("x-sync-base-id", version.sync_id.to_string()));
        }
        let response = self.request_classified(Endpoint::Rename, "POST", from, Vec::new(), &headers, 4096)
            .map_err(|error| match error {
                super::RequestFailure::BeforeSend(detail) => before_send(detail),
                super::RequestFailure::Uncertain(detail) => RpcError::Uncertain(detail),
            })?;
        match response.status {
            200 => Ok(()),
            // Verified against the official NAS with both originals retained.
            // Other conflicts may be ambiguous and must keep the intent.
            409 if response.text() == format!("rename target exists: {to}") =>
                Err(RpcError::NotSubmitted(NoSendReason::TargetExists)),
            status => Err(RpcError::Uncertain(format!("NAS 改名响应未确认：HTTP {status}"))),
        }
    }

    pub(crate) fn attempt_rename(
        &mut self, from: &str, to: &str, request: &RenameIntent, policy: NamePolicySnapshot, filter: &Filter,
    ) -> Result<RenameOutcome, String> {
        self.attempt_rename_with(from, to, request, policy, filter, |client| client.rpc_rename(from, to, &request.expected))
    }

    fn attempt_rename_with(
        &mut self, from: &str, to: &str, request: &RenameIntent, policy: NamePolicySnapshot, filter: &Filter,
        send: impl FnOnce(&mut Self) -> Result<(), RpcError>,
    ) -> Result<RenameOutcome, String> {
        let path = match self.rename_journal(from, to) {
            Ok(path) => path,
            Err(err) => return Ok(RenameOutcome::not_submitted(NoSendReason::PreflightFailed(err))),
        };
        let _guard = match journal_lock(&path) {
            Ok(guard) => guard,
            Err(_) => return Ok(RenameOutcome::not_submitted(NoSendReason::Busy)),
        };
        if let Some(mut record) = Self::load_rename(&path, from, to)? {
            if record.request.as_ref() == Some(request) {
                return self.recover_record(request, &mut record, &path);
            }
            if record.request.is_some() || record.phase != RenamePhase::CancelledNoSend
                || record.released != record.locks.len()
            {
                return Ok(RenameOutcome::not_submitted(NoSendReason::Busy));
            }
        }
        if !policy.enabled && request.kind != RenameKind::NativeMove {
            return Ok(RenameOutcome::not_submitted(NoSendReason::ExperimentalDisabled));
        }
        let same_parent = from.rsplit_once('/').map(|(parent, _)| parent) == to.rsplit_once('/').map(|(parent, _)| parent);
        if (!same_parent && request.kind != RenameKind::NativeMove)
            || (request.kind == RenameKind::NativeMove && crate::sync::path_rules::case_only_rename(&request.remote_from, &request.to)) {
            return Ok(RenameOutcome::not_submitted(NoSendReason::Unsupported));
        }
        if request.remote_from != from[self.root.len()+1..]
            || request.to != to[self.root.len()+1..]
            || request.expected.path != request.remote_from
            || request.id.0.is_empty()
        {
            return Ok(RenameOutcome::not_submitted(NoSendReason::PreflightFailed(
                "改名请求与原始路径或版本不一致".into(),
            )));
        }
        let prepared = (|| -> Result<Intent, NoSendReason> {
            let parents = self.check_rename_route(from, to, request.kind, false, policy.enabled)?;
            if parents != request.remote_parents { return Err(NoSendReason::SourceChanged); }
            let tree = self.read_rename_tree(from, Some((to, filter)))?
                .ok_or(NoSendReason::SourceChanged)?;
            let root = tree.get("").ok_or(NoSendReason::SourceChanged)?;
            let expected = &request.expected;
            if root.is_dir != expected.is_dir || root.mtime != expected.mtime || root.size != expected.size
                || expected.directory_birth_time.is_some() && root.directory_birth_time != expected.directory_birth_time {
                return Err(NoSendReason::SourceChanged);
            }
            if !expected.is_dir && self.file_stamp(from, root.size).map_err(NoSendReason::PreflightFailed)? != *expected {
                return Err(NoSendReason::SourceChanged);
            }
            let mut targets = [from, to];
            targets.sort();
            let locks = targets.into_iter()
                .map(PublicationLock::new)
                .collect::<Result<Vec<_>, _>>()
                .map_err(NoSendReason::PreflightFailed)?;
            Ok(Intent {
                format: 2, request: Some(request.clone()), from: from.into(), to: to.into(),
                expected: expected.clone(), tree, locks, phase: RenamePhase::Prepared,
                cancelled: None, released: 0,
                parents,
            })
        })();
        let mut record = match prepared {
            Ok(record) => record,
            Err(reason) => return Ok(RenameOutcome::not_submitted(reason)),
        };
        if let Err(err) = record.save(&path) {
            return Ok(RenameOutcome::NotSubmitted {
                reason: NoSendReason::PersistFailed(err),
                cleanup: CleanupState::RetryOwnedArtifacts,
            });
        }
        let preflight = (|| -> Result<_, NoSendReason> {
            crate::traffic::checkpoint().map_err(|e| NoSendReason::PreflightFailed(e.to_string()))?;
            for lock in &record.locks {
                crate::traffic::finish_cleanup(|| lock.acquire_or_resume(self))
                    .map_err(NoSendReason::PreflightFailed)?;
            }
            #[cfg(test)]
            tests::before_final_proof(self).map_err(NoSendReason::PreflightFailed)?;
            let current = self.read_rename_tree(from, Some((to, filter)))?
                .ok_or(NoSendReason::SourceChanged)?;
            if !same_tree(&record.tree, &current) { return Err(NoSendReason::SourceChanged); }
            for lock in &record.locks {
                lock.check(self).map_err(NoSendReason::PreflightFailed)?;
            }
            #[cfg(test)]
            tests::after_subtree_proof(self).map_err(NoSendReason::PreflightFailed)?;
            if self.check_rename_route(from, to, request.kind, false, policy.enabled)? != record.parents {
                return Err(NoSendReason::SourceChanged);
            }
            let requirement = if request.kind == RenameKind::NativeMove { PolicyRequirement::Core }
                else { PolicyRequirement::Experimental };
            let permit = self.name_policy.admit(policy, requirement)
                .map_err(|err| match err {
                    PolicyAdmissionError::Changed { .. } => NoSendReason::PolicyChanged,
                    PolicyAdmissionError::ExperimentalDisabled => NoSendReason::ExperimentalDisabled,
                    other => NoSendReason::PreflightFailed(other.to_string()),
                })?;
            record.phase = RenamePhase::Submitting;
            let journal=self.local_journal().map_err(NoSendReason::PersistFailed)?;
            begin_rename_publications(&journal, &record.locks, from, to)
                .map_err(NoSendReason::PersistFailed)?;
            record.save(&path).map_err(NoSendReason::PersistFailed)?;
            Ok(permit)
        })();
        let permit = match preflight {
            Ok(permit) => permit,
            Err(reason) => {
                record.cancelled = Some(reason.clone());
                let cleanup = self.clean_cancelled(&mut record, &path);
                return Ok(RenameOutcome::NotSubmitted { reason, cleanup });
            }
        };
        permit.consume();
        let receipt = match send(self) {
            Ok(()) => None,
            Err(RpcError::Uncertain(detail)) => Some(detail),
            Err(RpcError::NotSubmitted(reason)) => {
                record.cancelled = Some(reason.clone());
                let cleanup = self.clean_cancelled(&mut record, &path);
                return Ok(RenameOutcome::NotSubmitted { reason, cleanup });
            }
        };
        record.phase = RenamePhase::Submitted;
        // A durable Submitting record remains an uncertain outcome if this write fails.
        let _ = record.save(&path);
        let mut outcome = self.recover_record(request, &mut record, &path)?;
        if let (Some(error), RenameOutcome::Pending { detail, .. }) = (receipt, &mut outcome) {
            detail.push_str(&format!("；{error}"));
        }
        Ok(outcome)
    }

    fn recover_record(&mut self, request: &RenameIntent, record: &mut Intent, path: &Path) -> Result<RenameOutcome, String> {
        match record.phase {
            RenamePhase::Prepared | RenamePhase::CancelledNoSend | RenamePhase::CleanupOnly => {
                let reason = record.cancelled.clone()
                    .unwrap_or_else(|| NoSendReason::PreflightFailed("恢复了尚未发送的改名准备记录".into()));
                record.cancelled = Some(reason.clone());
                let cleanup = self.clean_cancelled(record, path);
                Ok(RenameOutcome::NotSubmitted { reason, cleanup })
            }
            RenamePhase::Submitting | RenamePhase::Submitted | RenamePhase::Verified => {
                Ok(match self.verify_rename(record, path, request.kind) {
                    Ok((entry, receipt)) => RenameOutcome::Verified(VerifiedRename {
                        operation: request.id.clone(), entry, receipt,
                    }),
                    Err(detail) => RenameOutcome::Pending { operation: request.id.clone(), detail },
                })
            }
            RenamePhase::Queued => Err("后端改名记录阶段无效".into()),
        }
    }

    pub(crate) fn recover_rename(&mut self, from: &str, to: &str, request: &RenameIntent) -> Result<RenameOutcome, String> {
        let path = self.rename_journal(from, to)?;
        let _guard = journal_lock(&path)?;
        let Some(mut record) = Self::load_rename(&path, from, to)? else {
            return Ok(RenameOutcome::Pending {
                operation: request.id.clone(), detail: "未找到原改名提交记录，无法确认是否发送".into(),
            });
        };
        if record.request.as_ref() != Some(request) {
            return Err("改名恢复记录属于另一操作".into());
        }
        self.recover_record(request, &mut record, &path)
    }

    pub(crate) fn recover_legacy_rename(&mut self, from: &str, to: &str, expected: &RemoteEntry) -> Result<LegacyRenameRecovery, String> {
        let path = self.rename_journal(from, to)?;
        let _guard = journal_lock(&path)?;
        let mut record = Self::load_rename(&path, from, to)?.ok_or("未找到遗留 NAS 改名记录")?;
        if record.request.is_some() || record.expected != *expected {
            return Err("遗留改名记录与当前源版本不一致，已保留原名和缓存".into());
        }
        match record.phase {
            RenamePhase::Submitted | RenamePhase::Verified => self.verify_rename(&mut record, &path, RenameKind::CaseOptimization)
                .map(|(entry, receipt)| LegacyRenameRecovery::Verified(entry, receipt)),
            RenamePhase::Prepared | RenamePhase::CleanupOnly => {
                // Legacy code saved Submitted before touching the mutation
                // socket. Keep the unsubmitted evidence for the legacy caller.
                let reason = NoSendReason::PreflightFailed("遗留改名准备中断".into());
                record.cancelled = Some(reason.clone());
                let cleaned = (|| {
                    record.phase = RenamePhase::CleanupOnly;
                    record.save(&path)?;
                    crate::traffic::finish_cleanup(|| self.release_rename_locks(&mut record, &path))?;
                    record.phase = RenamePhase::CancelledNoSend;
                    record.save(&path)
                })();
                let cleanup = if cleaned.is_ok() { CleanupState::Complete } else { CleanupState::RetryOwnedArtifacts };
                Ok(LegacyRenameRecovery::NotSubmitted { reason, cleanup })
            }
            RenamePhase::CancelledNoSend if record.released == record.locks.len() => {
                File::open(path.parent().ok_or("改名记录缺少父目录")?).and_then(|dir| dir.sync_all())
                    .map_err(|error| error.to_string())?;
                let reason = record.cancelled.unwrap_or_else(||
                    NoSendReason::PreflightFailed("遗留改名准备中断".into()));
                Ok(LegacyRenameRecovery::NotSubmitted { reason, cleanup: CleanupState::Complete })
            }
            _ => Err("遗留记录不能证明已提交，已保留原名和缓存".into()),
        }
    }

    pub(crate) fn cancel_unsubmitted(&mut self, from: &str, to: &str, request: &RenameIntent) -> Result<CleanupState, String> {
        let path = self.rename_journal(from, to)?;
        let _guard = journal_lock(&path)?;
        let Some(mut record) = Self::load_rename(&path, from, to)? else {
            remove_intent(&path)?;
            return Ok(CleanupState::Complete);
        };
        if record.request.as_ref() != Some(request) {
            return Ok(CleanupState::Complete);
        }
        if !matches!(record.phase, RenamePhase::Prepared | RenamePhase::CancelledNoSend | RenamePhase::CleanupOnly) {
            return Err("改名可能已经提交，只能核实结果".into());
        }
        Ok(self.clean_cancelled(&mut record, &path))
    }

    pub(crate) fn finish_receipt(&mut self, from: &str, to: &str, completed: &CompletedRename) -> Result<(), String> {
        let token = completed.receipt.as_ref().ok_or("缺少本次改名的本地回执")?;
        self.finish_rename_record(from, to, |intent| {
            if completed.operation_id.as_ref() != intent.request.as_ref().map(|request| &request.id) {
                return Ok(false);
            }
            receipt_authorized(intent.locks.first().map(|lock| lock.owner.as_str()), Some(&token.0))
        })
    }

    // Existing callers can recover their legacy record. They never send a request
    // already represented by a Submitted or Verified record.
    pub(crate) fn rename_with_receipt(&mut self, from: &str, to: &str, expected: &RemoteEntry, filter: &Filter) -> Result<(RemoteEntry, String), String> {
        self.rename_receipt_with(from, to, expected, filter, |client| client.rpc_rename(from, to, expected))
    }

    #[cfg(test)]
    fn rename_with(&mut self, from: &str, to: &str, expected: &RemoteEntry,
        send: impl FnOnce(&mut Self) -> Result<(), RpcError>) -> Result<RemoteEntry, String> {
        self.rename_receipt_with(from, to, expected, &Filter::default(), send).map(|(entry, _)| entry)
    }

    fn rename_receipt_with(&mut self, from: &str, to: &str, expected: &RemoteEntry, filter: &Filter,
        send: impl FnOnce(&mut Self) -> Result<(), RpcError>) -> Result<(RemoteEntry, String), String> {
        let path = self.rename_journal(from, to)?;
        let known = Self::load_rename(&path, from, to)?;
        let request = match known {
            Some(ref record) => match &record.request {
                Some(request) if request.expected == *expected => request.clone(),
                Some(_) => return Err("已有改名与当前源版本不一致".into()),
                None => return match self.recover_legacy_rename(from, to, expected)? {
                    LegacyRenameRecovery::Verified(entry, receipt) => Ok((entry, receipt.0)),
                    LegacyRenameRecovery::NotSubmitted { reason, .. } => Err(reason.to_string()),
                },
            },
            None => RenameIntent {
                id: RenameOperationId(super::uuid()?), local_current: expected.path.clone(),
                remote_from: from[self.root.len()+1..].into(), to: to[self.root.len()+1..].into(),
                object: LocalObjectIdentity::Native { device: 0, inode: 0, created: None, changed: (0, 0) },
                expected: expected.clone(), kind: RenameKind::CaseOptimization,
                remote_parents: BTreeMap::new(),
            },
        };
        let policy = self.name_policy.current().snapshot;
        match self.attempt_rename_with(from, to, &request, policy, filter, send)? {
            RenameOutcome::Verified(verified) => Ok((verified.entry, verified.receipt.0)),
            RenameOutcome::Pending { detail, .. } => Err(detail),
            RenameOutcome::NotSubmitted { reason, .. } => Err(reason.to_string()),
            RenameOutcome::LocalOnly => Err("远端返回了本地改名结果".into()),
        }
    }

    #[cfg(test)]
    pub fn finish_rename(&mut self, from: &str, to: &str) -> Result<(), String> {
        self.finish_rename_record(from, to, |_| Ok(true))
    }

    pub(crate) fn finish_rename_receipt(&mut self, from: &str, to: &str, receipt: Option<&str>) -> Result<(), String> {
        self.finish_rename_record(from, to, |intent| {
            receipt_authorized(intent.locks.first().map(|lock| lock.owner.as_str()), receipt)
        })
    }

    fn finish_rename_record(&mut self, from: &str, to: &str,
        authorize: impl FnOnce(&Intent) -> Result<bool, String>) -> Result<(), String> {
        let path = self.rename_journal(from, to)?;
        let _guard = journal_lock(&path)?;
        let Some(mut record) = Self::load_rename(&path, from, to)? else {
            return remove_intent(&path);
        };
        if !authorize(&record)? { return Ok(()); }
        if record.phase != RenamePhase::Verified {
            return Err("改名未完成核实，不能删除恢复记录".into());
        }
        crate::traffic::finish_cleanup(|| self.release_rename_locks(&mut record, &path))?;
        remove_intent(&path)
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::*;
    use crate::sync::{nas_remote::NasRemote, remote::RemoteFs};

    type ProofGate = Box<dyn FnOnce(&mut SyncClient) -> Result<(), String>>;
    thread_local! {
        static PROOF_GATE: std::cell::RefCell<Option<ProofGate>> = const { std::cell::RefCell::new(None) };
        static BEFORE_FINAL_PROOF: std::cell::RefCell<Option<ProofGate>> = const { std::cell::RefCell::new(None) };
    }
    pub(super) fn before_final_proof(client: &mut SyncClient) -> Result<(), String> {
        match BEFORE_FINAL_PROOF.with(|slot| slot.take()) { Some(gate) => gate(client), None => Ok(()) }
    }
    pub(super) fn after_subtree_proof(client: &mut SyncClient) -> Result<(), String> {
        match PROOF_GATE.with(|slot| slot.take()) { Some(gate) => gate(client), None => Ok(()) }
    }

    fn native_wire_fixture(reply: Option<&'static [u8]>, revision: Option<crate::sync::remote::ServerRevision>)
        -> (Result<(), RpcError>, Vec<String>) {
        native_wire_fixture_before_send(reply, revision, || {})
    }

    fn native_wire_fixture_before_send(reply: Option<&'static [u8]>, revision: Option<crate::sync::remote::ServerRevision>,
        before_send: impl FnOnce()) -> (Result<(), RpcError>, Vec<String>) {
        use std::{io::{Read, Write}, net::TcpListener, time::{Duration, Instant}};
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let target = crate::proto::addr::Target {
            host: "127.0.0.1".into(), port: listener.local_addr().unwrap().port(), https: false,
        };
        let server = std::thread::spawn(move || {
            let accept = || {
                let deadline = Instant::now() + Duration::from_secs(3);
                loop {
                    if let Ok((socket, _)) = listener.accept() { return Some(socket); }
                    if Instant::now() >= deadline { return None; }
                    std::thread::sleep(Duration::from_millis(5));
                }
            };
            let control = reconnect_tests::serve_task_control(accept().unwrap());
            let mut event = accept().unwrap();
            reconnect_tests::sync_watch(&mut event);
            let mut requests = Vec::new();
            if let Some(mut http) = accept() {
                http.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    let mut byte = [0];
                    http.read_exact(&mut byte).unwrap();
                    request.push(byte[0]);
                }
                requests.push(String::from_utf8(request).unwrap());
                if let Some(reply) = reply { http.write_all(reply).unwrap(); }
                drop(http);
                // A lost reply or unconfirmed HTTP status must not cause a
                // second mutation request or a control-API fallback.
                let deadline = Instant::now() + Duration::from_millis(200);
                while Instant::now() < deadline {
                    if listener.accept().is_ok() { requests.push("unexpected replay".into()); }
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            drop(event);
            let _ = control.join();
            requests
        });
        let login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
        let mut client = SyncClient::connect(login, "/share".into()).unwrap();
        let expected = RemoteEntry { content_hash: None, server_revision: revision,
            path: "原名.txt".into(), is_dir: false, directory_birth_time: None, size: 7, mtime: 1,
            fingerprint: "content".into(), version: 19, content_version: 9, generation: 2 };
        before_send();
        let result = client.rpc_rename("/share/原名.txt", "/share/新名.txt", &expected);
        drop(client);
        (result, server.join().unwrap())
    }

    #[test]
    fn native_rename_sends_no_replace_with_the_expected_revision() {
        let (result, requests) = native_wire_fixture(Some(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
            Some(crate::sync::remote::ServerRevision { epoch: u64::MAX, sync_id: 7 }));
        assert!(result.is_ok(), "native rename failed: {result:?}");
        assert_eq!(requests.len(), 1);
        let wire = &requests[0];
        assert!(wire.starts_with("POST /sync/rename HTTP/1.1\r\n"));
        for (key, value) in [("x-src", crate::sync::gateway::encode_path("/share/原名.txt")),
            ("x-dst", crate::sync::gateway::encode_path("/share/新名.txt")),
            ("x-sync-no-replace", "1".into()), ("x-magic", "3225959".into()),
            ("x-sync-base-epoch", u64::MAX.to_string()), ("x-sync-base-id", "7".into())] {
            assert!(wire.lines().any(|line| line == format!("{key}: {value}")), "missing {key}");
        }
    }

    #[test]
    fn native_rename_keeps_ambiguous_results_without_replay_or_unknown_versions() {
        for reply in [None, Some(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".as_slice())] {
            let (result, requests) = native_wire_fixture(reply, None);
            assert!(matches!(result, Err(RpcError::Uncertain(_))));
            assert_eq!(requests.len(), 1, "ambiguous rename was not sent once via HTTP");
            assert!(!requests[0].contains("x-sync-base-epoch:"));
            assert!(!requests[0].contains("x-sync-base-id:"));
        }
    }

    #[test]
    fn native_rename_recognizes_only_the_verified_target_conflict() {
        let (result, requests) = native_wire_fixture(Some(
            b"HTTP/1.1 409 Conflict\r\nContent-Length: 39\r\nConnection: close\r\n\r\nrename target exists: /share/\xe6\x96\xb0\xe5\x90\x8d.txt"), None);
        assert!(matches!(result, Err(RpcError::NotSubmitted(NoSendReason::TargetExists))), "{result:?}");
        assert_eq!(requests.len(), 1);
        let (result, requests) = native_wire_fixture(Some(
            b"HTTP/1.1 409 Conflict\r\nContent-Length: 7\r\nConnection: close\r\n\r\nunknown"), None);
        assert!(matches!(result, Err(RpcError::Uncertain(_))));
        assert_eq!(requests.len(), 1);
    }

    #[test]
    fn native_rename_pause_before_http_is_known_not_submitted() {
        let cancellation = Arc::new(crate::traffic::Cancellation::default());
        let before_send = cancellation.clone();
        let (result, requests) = native_wire_fixture_before_send(None, None, move || {
            crate::traffic::bind(before_send.clone());
            before_send.pause();
        });
        cancellation.resume();
        assert!(requests.is_empty(), "paused preparation sent a mutation request");
        assert!(matches!(result, Err(RpcError::NotSubmitted(NoSendReason::PreflightFailed(_)))),
            "a transport checkpoint before HTTP must not become a permanent pending rename: {result:?}");
    }

    #[test]
    fn native_move_checks_both_routes_even_with_name_experiment_disabled() {
        use std::{io::Read, net::TcpListener, sync::{Arc, atomic::{AtomicUsize, Ordering}}};
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = crate::proto::addr::Target { host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(), https: false };
        let reads = Arc::new(AtomicUsize::new(0));
        let server_reads = reads.clone();
        let server = std::thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            let control = reconnect_tests::serve_task_control_listing(socket, server_reads, serde_json::json!([
                {"name":"A","dir":1,"size":0,"mtim":1,"btim":11},
                {"name":"B","dir":1,"size":0,"mtim":1,"btim":22},
                {"name":"a","dir":1,"size":0,"mtim":1,"btim":33},
                {"name":"item","dir":0,"size":1,"mtim":1,"btim":1},
                {"name":"unknown","dir":1,"size":0,"mtim":1,"btim":0}
            ]));
            let (mut event, _) = listener.accept().unwrap();
            reconnect_tests::sync_watch(&mut event);
            let _ = event.read(&mut [0]);
            control.join().unwrap();
        });
        let login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
        let mut client = SyncClient::connect(login, "/share".into()).unwrap();
        let mut route = |from: &str, to: &str, names| {
            client.check_rename_route(from, to, RenameKind::NativeMove, false, names)
        };
        assert_eq!(route("/share/A/item", "/share/B/new", false).unwrap(),
            BTreeMap::from([("A".into(), 11), ("B".into(), 22)]));
        assert_eq!(reads.load(Ordering::Relaxed), 3);
        assert!(matches!(route("/share/A/item", "/share/B/new", true), Err(NoSendReason::NameConflict(_))));
        assert!(matches!(route("/share/A/item", "/share/B/item", false), Err(NoSendReason::TargetExists)));
        assert!(route("/share/missing/item", "/share/B/new", false).is_err());
        assert!(route("/share/A/item", "/share/item/new", false).is_err());
        assert!(route("/share/A/item", "/share/unknown/new", false).is_err());
        drop(client);
        server.join().unwrap();
    }

    #[test]
    fn native_rename_route_refuses_existing_temporary_files_and_directories() {
        use std::{net::TcpListener, sync::{Arc, atomic::{AtomicUsize, Ordering}}};
        for directory in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let target = crate::proto::addr::Target { host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(), https: false };
            let reads = Arc::new(AtomicUsize::new(0));
            let server_reads = reads.clone();
            let server = std::thread::spawn(move || {
                let (socket, _) = listener.accept().unwrap();
                let control = reconnect_tests::serve_task_control_listing(socket, server_reads, serde_json::json!([
                    {"name":"报告.txt","dir":0,"size":7,"mtim":1,"btim":1},
                    {"name":"报告.txt.x17895_SYNC.tmp","dir":u8::from(directory),"size":7,"mtim":1,"btim":1}
                ]));
                let (mut event, _) = listener.accept().unwrap();
                reconnect_tests::sync_watch(&mut event);
                let mut byte = [0];
                use std::io::Read;
                // The client only makes its two route observations, then closes.
                let _ = event.read(&mut byte);
                drop(event);
                control.join().unwrap();
                listener.set_nonblocking(true).unwrap();
                assert!(listener.accept().is_err(), "route guard sent a mutation");
            });
            let login = LoginSession::login_password(target, "fixture", "fixture").unwrap();
            let mut client = SyncClient::connect(login, "/share".into()).unwrap();
            for _ in 0..2 {
                let result = client.check_rename_route("/share/报告.txt", "/share/report.txt", RenameKind::UserRepair, false, true);
                assert!(matches!(result, Err(NoSendReason::PreflightFailed(ref detail))
                    if detail.contains("报告.txt.x17895_SYNC.tmp")), "existing server temp was accepted: {result:?}");
            }
            drop(client);
            server.join().unwrap();
            assert_eq!(reads.load(Ordering::Relaxed), 2);
        }
    }

    fn experimental_source() -> (tempfile::TempDir, crate::name_experiment::NamePolicySource) {
        let dir = tempfile::tempdir().unwrap();
        let source = crate::name_experiment::NamePolicySource::new(dir.path().join("name-compatibility.json"));
        assert!(matches!(source.save_confirmed(true), crate::name_experiment::PolicySaveOutcome::Saved(_)));
        (dir, source)
    }

    fn live_account() -> Option<(String, crate::session::Account)> {
        let root = std::env::var("FNSYNC_NAME_TEST_ROOT").ok()?;
        let id: u64 = std::env::var("FNSYNC_NAME_TEST_ACCOUNT").unwrap().parse().unwrap();
        let value: serde_json::Value = serde_json::from_slice(
            &std::fs::read(crate::session::state_path("settings.json")).unwrap()).unwrap();
        let saved = value["accounts"].as_array().unwrap().iter()
            .find(|account| account["id"].as_u64() == Some(id)).unwrap();
        Some((root, serde_json::from_value(saved.clone()).unwrap()))
    }

    fn cleanup_fixture(client: &mut SyncClient, fixture: &str) -> Result<(), String> {
        client.cleanup_acceptance_root(fixture)?;
        let root = client.root().to_owned();
        let name = fixture.rsplit_once('/').ok_or("fixture has no parent")?.1;
        let wait_for_absence = |client: &mut SyncClient| -> Result<bool, String> {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(8);
            loop {
                if !client.login.list(&root)?.iter().any(|file| file.name == name) {
                    return Ok(true);
                }
                if std::time::Instant::now() >= deadline {
                    return Ok(false);
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        };
        if wait_for_absence(client)? { return Ok(()); }
        // Gateway cleanup can leave an empty invocation-owned UUID directory.
        // The control path can remove that directory even if its reply is lost.
        let response = client.login.account.call("file.rm", serde_json::json!({
            "files": [fixture.trim_start_matches('/')], "moveToTrashbin": false
        }), false);
        if wait_for_absence(client)? { return Ok(()); }
        match response {
            Ok(response) => Err(format!("NAS still lists {fixture} after control cleanup, errno={:?}", response.errno)),
            Err(error) => Err(format!("NAS still lists {fixture} after control cleanup: {error}")),
        }
    }

    #[test]
    fn case_rename_pending_publications_follow_the_surviving_lock_after_partial_cleanup() {
        for (from,to) in [("/share/Music","/share/music"),("/share/music","/share/Music")] {
            let dir=tempfile::tempdir().unwrap();
            let journal=super::super::local_changes::Journal::at(dir.path().join("publications.json"));
            let upper=PublicationLock::new("/share/Music").unwrap();
            let lower=PublicationLock::new("/share/music").unwrap();
            // The caller acquires locks in sorted target order, in both directions.
            let locks=[upper.clone(),lower];
            begin_rename_publications(&journal,&locks,from,to).unwrap();
            // release_rename_locks continues after one cleanup fails. Only the
            // uppercase target's owner completed; the lowercase lock remains.
            journal.finish_owner(&upper.owner).unwrap();
            let finished=journal.observe(None,"/share").unwrap();
            let remaining=journal.observe(Some(&finished.cursor),"/share").unwrap();
            assert!(remaining.pending);
            assert_eq!(remaining.paths,std::collections::BTreeSet::from(["music".into()]),
                "pending invalidation was attached to a different surviving lock: {from} -> {to}");
        }
    }

    #[test]
    fn source_proof_rejects_version_only_replacement() {
        let original = RemoteEntry { content_hash: None,
            server_revision: None,
            path: "Music/track".into(), is_dir: false, directory_birth_time: None, size: 7, mtime: 1,
            fingerprint: "same-content".into(), version: 19, content_version: 9, generation: 2,
        };
        let before = BTreeMap::from([("track".into(), original.clone())]);
        for replacement in [
            RemoteEntry { version: 20, ..original.clone() },
            RemoteEntry { content_version: 10, ..original.clone() },
            RemoteEntry { generation: 3, ..original.clone() },
        ] {
            assert!(!same_tree(&before, &BTreeMap::from([("track".into(), replacement)])));
        }
    }

    #[test]
    fn live_nas_legacy_prepared_rename_cleans_only_its_owned_lock() {
        let Some((root, account)) = live_account() else { return; };
        let mut client = SyncClient::connect(AccountAuth::for_account(&account).login().unwrap(), root.clone()).unwrap();
        let fixture = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        client.mkdir(&fixture).unwrap();
        let from = format!("{fixture}/Music");
        let to = format!("{fixture}/music");
        let journal = client.rename_journal(&from, &to).unwrap();
        let checked = (|| -> Result<(), String> {
            client.mkdir(&from)?;
            let tree = client.rename_tree(&from)?.ok_or("source missing")?;
            let expected = tree.get("").ok_or("source root missing")?.clone();
            let first = PublicationLock::new(&from)?;
            let second = PublicationLock::new(&to)?;
            let foreign = PublicationLock::new(&to)?;
            foreign.acquire_or_resume(&mut client)?;
            first.acquire_or_resume(&mut client)?;
            Intent {
                format: 0, request: None, from: from.clone(), to: to.clone(), expected: expected.clone(),
                tree, locks: vec![first.clone(), second], phase: RenamePhase::Prepared, cancelled: None, released: 0,
                parents: BTreeMap::new(),
            }.save(&journal)?;

            if !matches!(client.recover_legacy_rename(&from, &to, &expected)?,
                LegacyRenameRecovery::NotSubmitted { cleanup: CleanupState::Complete, .. })
            {
                return Err("legacy preflight did not report a completed cancellation".into());
            }
            foreign.check(&mut client)?;
            let record = SyncClient::load_rename(&journal, &from, &to)?.ok_or("legacy cancellation proof vanished")?;
            if record.phase != RenamePhase::CancelledNoSend || record.request.is_some() || record.released != 2 {
                return Err("legacy cancellation proof was not persisted".into());
            }
            if client.login.list(&fixture)?.iter().any(|file| format!("{fixture}/{}", file.name) == first.path)
                || client.rename_tree(&from)?.is_none() || client.rename_tree(&to)?.is_some()
            {
                return Err("legacy cancellation stranded an owned lock or moved user data".into());
            }
            Ok(())
        })();
        cleanup_fixture(&mut client, &fixture).unwrap();
        remove_intent(&journal).unwrap();
        assert!(checked.is_ok(), "{fixture}: {checked:?}");
    }

    #[test]
    fn live_nas_user_repair_moves_only_the_selected_name() {
        let Some((root, account)) = live_account() else { return; };
        let dir = tempfile::tempdir().unwrap();
        let policy = crate::name_experiment::NamePolicySource::new(dir.path().join("name-compatibility.json"));
        let mut cleanup = SyncClient::connect(AccountAuth::for_account(&account).login().unwrap(), root.clone()).unwrap();
        cleanup.set_name_policy_source(policy.clone());
        let fixture = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        cleanup.mkdir(&fixture).unwrap();
        let mut journal = None;
        let checked = (|| -> Result<(), String> {
            let mut client = SyncClient::connect(AccountAuth::for_account(&account).login()?, fixture.clone())?;
            client.set_name_policy_source(policy.clone());
            for (name, bytes) in [("A.txt", &b"selected"[..]), ("a.txt", &b"independent"[..]), ("other.txt", &b"unrelated"[..])] {
                client.upload_new(&format!("{fixture}/{name}"), bytes, 1)?;
            }
            journal = Some(client.rename_journal(&format!("{fixture}/A.txt"), &format!("{fixture}/fixed.txt"))?);
            if !matches!(policy.save_confirmed(true), crate::name_experiment::PolicySaveOutcome::Saved(_)) {
                return Err("could not enable the isolated test policy".into());
            }
            let mut remote = NasRemote::new(client, Filter::default());
            let expected = remote.stat("A.txt")?.ok_or("selected file missing")?;
            let intent = RenameIntent {
                id: RenameOperationId(uuid()?), local_current: "A.txt".into(), remote_from: "A.txt".into(),
                to: "fixed.txt".into(), object: LocalObjectIdentity::FuseInode(1), expected, kind: RenameKind::UserRepair,
                remote_parents: BTreeMap::new(),
            };
            let outcome = remote.attempt_rename(&intent, policy.current().snapshot)?;
            let RenameOutcome::Verified(verified) = outcome else { return Err(format!("repair failed: {outcome:?}")); };
            remote.finish_receipt(&CompletedRename {
                operation_id: Some(verified.operation), from: intent.remote_from, to: intent.to, receipt: Some(verified.receipt),
            })?;
            if remote.stat("A.txt")?.is_some() { return Err("old selected name still exists".into()); }
            for (name, bytes) in [("fixed.txt", &b"selected"[..]), ("a.txt", &b"independent"[..]), ("other.txt", &b"unrelated"[..])] {
                if remote.read(name, None)?.bytes != bytes { return Err(format!("wrong bytes at {name}")); }
            }
            Ok(())
        })();
        cleanup_fixture(&mut cleanup, &fixture).unwrap();
        if let Some(path) = journal { remove_intent(&path).unwrap(); }
        assert!(checked.is_ok(), "{fixture}: {checked:?}");
    }

    #[test]
    fn live_nas_rename_contention_releases_first_owned_lock() {
        let Some((root, account)) = live_account() else { return; };
        let (_policy_dir, policy) = experimental_source();
        let mut client = SyncClient::connect(AccountAuth::for_account(&account).login().unwrap(), root.clone()).unwrap();
        client.set_name_policy_source(policy);
        let fixture = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        client.mkdir(&fixture).unwrap();
        let from = format!("{fixture}/Music");
        let to = format!("{fixture}/music");
        let journal = client.rename_journal(&from, &to).unwrap();
        let checked = (|| -> Result<(), String> {
            client.mkdir(&from)?;
            let expected = client.rename_tree(&from)?.ok_or("source missing")?.remove("").unwrap();
            let first = PublicationLock::new(&from)?;
            let foreign = PublicationLock::new(&to)?;
            foreign.acquire_or_resume(&mut client)?;

            let sent = std::cell::Cell::new(false);
            let result = client.rename_with(&from, &to, &expected, |_| {
                sent.set(true);
                Err(RpcError::Uncertain("submitted while the second lock was busy".into()))
            });
            if result.is_ok() || sent.get() {
                return Err("contention allowed a rename submission".into());
            }
            foreign.check(&mut client)?;
            let names = client.login.list(&fixture)?;
            if names.iter().any(|file| format!("{fixture}/{}", file.name) == first.path) || journal.exists() {
                return Err("contention stranded the first publication lock or cancelled journal".into());
            }
            Ok(())
        })();
        cleanup_fixture(&mut client, &fixture).unwrap();
        remove_intent(&journal).unwrap();
        assert!(checked.is_ok(), "{fixture}: {checked:?}");
    }

    #[test]
    fn live_nas_rename_rechecks_destination_subtree_filter() {
        let Some((root, account)) = live_account() else { return; };
        let (_policy_dir, policy) = experimental_source();
        let mut cleanup = SyncClient::connect(AccountAuth::for_account(&account).login().unwrap(), root.clone()).unwrap();
        let fixture = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        cleanup.mkdir(&fixture).unwrap();
        let checked = (|| -> Result<(), String> {
            let client = SyncClient::connect(AccountAuth::for_account(&account).login()?, fixture.clone())?;
            let filter = crate::model::Filter { excluded_dirs: vec!["music/inside/excluded".into()], ..Default::default() };
            let mut remote = NasRemote::new(client, filter);
            remote.set_name_policy_source(policy.clone());
            remote.mkdir("Music")?;
            remote.mkdir("Music/inside")?;
            let expected = remote.stat("Music")?.ok_or("missing source directory")?;
            // An independent device adds a descendant after the caller's preflight.
            let result = cleanup.login.account.call("file.mkdir", serde_json::json!({
                "path":format!("{fixture}/Music/inside/excluded").trim_start_matches('/')
            }), false)?;
            if !result.is_ok() { return Err("could not inject excluded directory".into()); }
            let request = RenameIntent {
                id: RenameOperationId(uuid()?), local_current: "Music".into(), remote_from: "Music".into(), to: "music".into(),
                object: LocalObjectIdentity::FuseInode(1), expected, kind: RenameKind::UserRepair,
                remote_parents: BTreeMap::new(),
            };
            let result = remote.attempt_rename(&request, policy.current().snapshot)?;
            if !matches!(result, RenameOutcome::NotSubmitted { reason: NoSendReason::ModeDenied, cleanup: CleanupState::Complete }) {
                let journal = remote.client.rename_journal(&format!("{fixture}/Music"), &format!("{fixture}/music"))?;
                remove_intent(&journal)?;
                return Err(format!("rename bypassed the destination subtree filter: {result:?}"));
            }
            if remote.stat("music")?.is_some() || remote.stat("Music/inside/excluded")?.is_none() {
                return Err("filter rejection changed original paths".into());
            }
            Ok(())
        })();
        cleanup_fixture(&mut cleanup, &fixture).unwrap();
        assert!(checked.is_ok(), "{fixture}: {checked:?}");
    }

    #[test]
    fn live_nas_name_collision_after_subtree_proof_never_submits() {
        let Some((root, account)) = live_account() else { return; };
        let (_policy_dir, policy) = experimental_source();
        let login = AccountAuth::for_account(&account).login().unwrap();
        let mut client = SyncClient::connect(login, root.clone()).unwrap();
        client.set_name_policy_source(policy.clone());
        let fixture = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        client.mkdir(&fixture).unwrap();
        let from = format!("{fixture}/Music");
        let to = format!("{fixture}/music");
        let journal = client.rename_journal(&from, &to).unwrap();
        let checked = (|| -> Result<(), String> {
            client.mkdir(&from)?;
            client.upload_new(&format!("{from}/track.txt"), b"final sibling guard", 1)?;
            let expected = NasRemote::new(
                SyncClient::connect(AccountAuth::for_account(&account).login()?, root.clone())?,
                crate::model::Filter::default()).stat(&format!("{}/Music", &fixture[root.len()+1..]))?.ok_or("source missing")?;
            let sibling = format!("{fixture}/MUSIC");
            PROOF_GATE.with(|slot| slot.replace(Some(Box::new(move |c| {
                let response = c.login.account.call("file.mkdir", serde_json::json!({"path":sibling.trim_start_matches('/')}), false)?;
                if response.is_ok() { Ok(()) } else { Err("could not inject final sibling".into()) }
            }))));
            let submitted = std::cell::Cell::new(0);
            let result = client.rename_with(&from, &to, &expected, |_| {
                submitted.set(submitted.get()+1);
                Err(RpcError::Uncertain("test must not reach mutation".into()))
            });
            PROOF_GATE.with(|slot| slot.take());
            if submitted.get() != 0 { return Err("rename submitted after a compatible sibling appeared during subtree proof".into()); }
            if result.is_ok() { return Err("rename accepted final compatible sibling".into()); }
            let names = client.login.list(&fixture)?;
            if !names.iter().any(|f| f.name == "Music") || !names.iter().any(|f| f.name == "MUSIC")
                || names.iter().any(|f| f.name == "music") { return Err("final name guard changed original paths".into()); }
            Ok(())
        })();
        // Explicit cancellation owns only this invocation's fixture and journal.
        if let Ok(bytes) = fs::read(&journal) {
            let mut intent: Intent = serde_json::from_slice(&bytes).unwrap();
            client.release_rename_locks(&mut intent, &journal).unwrap();
            remove_intent(&journal).unwrap();
        }
        cleanup_fixture(&mut client, &fixture).unwrap();
        assert!(checked.is_ok(), "{checked:?}");
    }

    #[test]
    fn live_nas_rename_preflight_source_change_is_not_submitted_and_cancelable() {
        let Some((root, account)) = live_account() else { return; };
        let (_policy_dir, policy) = experimental_source();
        let mut client = SyncClient::connect(AccountAuth::for_account(&account).login().unwrap(), root.clone()).unwrap();
        client.set_name_policy_source(policy.clone());
        let fixture = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        client.mkdir(&fixture).unwrap();
        let from = format!("{fixture}/Music");
        let to = format!("{fixture}/music");
        let journal = client.rename_journal(&from, &to).unwrap();
        let checked = (|| -> Result<(), String> {
            client.mkdir(&from)?;
            let expected = client.rename_tree(&from)?.ok_or("source missing")?.remove("").unwrap();
            let gate_source = from.clone();
            BEFORE_FINAL_PROOF.with(|slot| slot.replace(Some(Box::new(move |c| c.mkdir(&format!("{gate_source}/new-child"))))));
            let ran = std::cell::Cell::new(false);
            let result = client.rename_with(&from, &to, &expected, |_| {
                ran.set(true);
                Err(RpcError::Uncertain("unexpected mutation".into()))
            });
            BEFORE_FINAL_PROOF.with(|slot| slot.take());
            if ran.get() || result.is_ok() || journal.exists() {
                return Err(format!("source change must cancel before send with no prepared journal left: sent={}, journal={}", ran.get(), journal.exists()));
            }
            if client.rename_tree(&to)?.is_some() || !client.rename_tree(&from)?.is_some_and(|entries| entries.contains_key("new-child")) {
                return Err("failed preflight changed original paths".into());
            }
            Ok(())
        })();
        if let Ok(bytes) = fs::read(&journal) {
            let mut intent: Intent = serde_json::from_slice(&bytes).unwrap();
            client.release_rename_locks(&mut intent, &journal).unwrap();
            remove_intent(&journal).unwrap();
        }
        cleanup_fixture(&mut client, &fixture).unwrap();
        assert!(checked.is_ok(), "{checked:?}");
    }

    #[test]
    fn live_nas_stale_receipt_cannot_remove_later_verified_rename_epoch() {
        let Some((root, account)) = live_account() else { return; };
        let (_policy_dir, policy) = experimental_source();
        let mut cleanup = SyncClient::connect(AccountAuth::for_account(&account).login().unwrap(), root.clone()).unwrap();
        cleanup.set_name_policy_source(policy.clone());
        let fixture = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        cleanup.mkdir(&fixture).unwrap();
        let mut journals = Vec::new();
        let checked = (|| -> Result<(), String> {
            let mut remote = NasRemote::new(SyncClient::connect(AccountAuth::for_account(&account).login()?, fixture.clone())?, crate::model::Filter::default());
            remote.set_name_policy_source(policy.clone());
            remote.client.upload_new(&format!("{fixture}/Report.txt"), b"receipt epoch fixture", 1)?;
            let forward = remote.client.rename_journal(&format!("{fixture}/Report.txt"), &format!("{fixture}/report.txt"))?;
            let reverse = remote.client.rename_journal(&format!("{fixture}/report.txt"), &format!("{fixture}/Report.txt"))?;
            journals.extend([forward.clone(), reverse.clone()]);
            let expected = remote.stat("Report.txt")?.ok_or("first epoch source missing")?;
            let (_, returned) = remote.rename_with_receipt("Report.txt", "report.txt", &expected)?;
            let old: Intent = serde_json::from_slice(&fs::read(&forward).map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
            let old_token = old.locks[0].owner.clone();
            if returned.as_deref() != Some(old_token.as_str()) { return Err("verified rename returned another local epoch token".into()); }
            remote.finish_rename_receipt("Report.txt", "report.txt", Some(&old_token))?;
            let expected = remote.stat("report.txt")?.ok_or("reverse source missing")?;
            remote.rename("report.txt", "Report.txt", &expected)?;
            remote.finish_rename("report.txt", "Report.txt")?;
            let expected = remote.stat("Report.txt")?.ok_or("second epoch source missing")?;
            let (_, returned) = remote.rename_with_receipt("Report.txt", "report.txt", &expected)?;
            let before = fs::read(&forward).map_err(|e| e.to_string())?;
            let new: Intent = serde_json::from_slice(&before).map_err(|e| e.to_string())?;
            let new_token = new.locks[0].owner.clone();
            if old_token == new_token { return Err("later rename reused its local receipt identity".into()); }
            if returned.as_deref() != Some(new_token.as_str()) { return Err("later verified rename returned another local token".into()); }
            if remote.finish_rename_receipt("Report.txt", "report.txt", None).is_ok() {
                return Err("missing token acknowledged an existing unknown epoch".into());
            }
            // The new caller has not saved its migration yet. A delayed E1
            // acknowledgement must leave E2's complete journal byte-for-byte.
            remote.finish_rename_receipt("Report.txt", "report.txt", Some(&old_token))?;
            if fs::read(&forward).ok().as_deref() != Some(before.as_slice()) {
                return Err("stale acknowledgement removed or changed the newer verified epoch".into());
            }
            drop(remote);
            let mut resumed = SyncClient::connect(AccountAuth::for_account(&account).login()?, fixture.clone())?;
            resumed.set_name_policy_source(policy.clone());
            let (_, recovered) = resumed.rename_receipt_with(&format!("{fixture}/Report.txt"), &format!("{fixture}/report.txt"), &expected, &Filter::default(),
                |_| panic!("replayed a verified epoch after stale acknowledgement"))?;
            if recovered != new_token { return Err("restart changed the verified local epoch token".into()); }
            resumed.finish_rename_receipt(&format!("{fixture}/Report.txt"), &format!("{fixture}/report.txt"), Some(&new_token))?;
            if forward.exists() { return Err("matching epoch acknowledgement retained receipt".into()); }
            resumed.finish_rename_receipt(&format!("{fixture}/Report.txt"), &format!("{fixture}/report.txt"), None)?;
            Ok(())
        })();
        for path in journals.into_iter().filter(|path| path.exists()) {
            let mut intent: Intent = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            cleanup.release_rename_locks(&mut intent, &path).unwrap();
            remove_intent(&path).unwrap();
        }
        cleanup_fixture(&mut cleanup, &fixture).unwrap();
        assert!(checked.is_ok(), "{checked:?}");
    }

    #[test]
    fn live_nas_invalid_backslash_names_remain_metadata_and_other_files_scan() {
        let Some((root, account)) = live_account() else { return; };
        let (_policy_dir, policy) = experimental_source();
        let mut cleanup = SyncClient::connect(AccountAuth::for_account(&account).login().unwrap(), root.clone()).unwrap();
        cleanup.set_name_policy_source(policy.clone());
        let fixture = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        cleanup.mkdir(&fixture).unwrap();
        let checked = (|| -> Result<(), String> {
            cleanup.upload_new(&format!("{fixture}/bad.txt"), b"invalid name metadata", 1)?;
            let response = cleanup.login.account.call("file.rename", serde_json::json!({
                "path":format!("{fixture}/bad.txt").trim_start_matches('/'), "newName":"bad\\name.txt"
            }), false)?;
            if !response.is_ok() { return Err("NAS refused raw backslash fixture rename".into()); }
            for path in [format!("{fixture}/bad\\dir"), format!("{fixture}/bad\\dir/nested")] {
                let response = cleanup.login.account.call("file.mkdir", serde_json::json!({"path":path.trim_start_matches('/')}), false)?;
                if !response.is_ok() { return Err("NAS refused raw backslash directory fixture".into()); }
            }
            cleanup.upload_new(&format!("{fixture}/ordinary.txt"), b"ordinary", 1)?;
            let mut remote = NasRemote::new(SyncClient::connect(AccountAuth::for_account(&account).login()?, fixture.clone())?, crate::model::Filter::default());
            remote.set_name_policy_source(policy.clone());
            let observed = remote.scan_all()?;
            if !observed["bad\\name.txt"].fingerprint.is_empty() || !observed["bad\\dir"].is_dir
                || observed.contains_key("bad\\dir/nested") || observed["ordinary.txt"].fingerprint.is_empty() {
                return Err("invalid observed names were requested or unrelated metadata was lost".into());
            }
            if remote.stat("bad\\name.txt").is_ok() || remote.mkdir("bad\\dir/new").is_ok() {
                return Err("enumerated invalid name authorized a mutation or content request".into());
            }
            Ok(())
        })();
        cleanup_fixture(&mut cleanup, &fixture).unwrap();
        assert!(checked.is_ok(), "{checked:?}");
    }

    #[test]
    fn live_nas_pending_scan_registers_verified_signature_without_content() {
        let Some((root, account)) = live_account() else { return; };
        let (_policy_dir, policy) = experimental_source();
        let mut cleanup = SyncClient::connect(AccountAuth::for_account(&account).login().unwrap(), root.clone()).unwrap();
        cleanup.set_name_policy_source(policy.clone());
        let fixture = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        cleanup.mkdir(&fixture).unwrap();
        let checked = (|| -> Result<(), String> {
            cleanup.mkdir(&format!("{fixture}/Music"))?;
            let large = tempfile::NamedTempFile::new().map_err(|e| e.to_string())?;
            large.as_file().set_len(crate::sync::remote::PREVIEW_THRESHOLD+9).map_err(|e| e.to_string())?;
            cleanup.upload_from(&format!("{fixture}/Music/large.bin"), large.path(), 1, None)?;
            cleanup.upload_new(&format!("{fixture}/ordinary.txt"), b"ordinary", 1)?;
            let mut remote = NasRemote::new(SyncClient::connect(AccountAuth::for_account(&account).login()?, fixture.clone())?, crate::model::Filter::default());
            remote.set_name_policy_source(policy.clone());
            let before = crate::traffic::totals();
            let observed = remote.scan_for_rename(&["Music".into(), "music".into()])?;
            let entry = observed.get("Music/large.bin").ok_or("raw scan lost large child")?;
            let received = crate::traffic::totals().1-before.1;
            if !entry.fingerprint.starts_with("rsync-") || received >= crate::sync::remote::PREVIEW_THRESHOLD as i64 {
                return Err(format!("pending scan reconstructed large content: {received} bytes"));
            }
            if !entry.matches_reader(File::open(large.path()).map_err(|e| e.to_string())?, None)? {
                return Err("raw signature does not match the local basis".into());
            }
            let canonical = crate::sync::delta::fingerprint_reader(File::open(large.path()).map_err(|e| e.to_string())?, 1024).map_err(|e| e.to_string())?;
            remote.remember_verified_signature("Music/large.bin", entry, &canonical)?;
            let before = crate::traffic::totals();
            let ordinary = remote.scan_all()?;
            let received = crate::traffic::totals().1-before.1;
            if ordinary["Music/large.bin"].fingerprint != canonical || received >= crate::sync::remote::PREVIEW_THRESHOLD as i64 {
                return Err(format!("registered signature reconstructed content or changed mode: {received} bytes"));
            }
            // Exercise a different block size with a real signature derived
            // from the same local basis, independently of this NAS's choice.
            let mut signature = tempfile::tempfile().map_err(|e| e.to_string())?;
            crate::sync::delta::signature_to(File::open(large.path()).map_err(|e| e.to_string())?, 64*1024, &mut signature).map_err(|e| e.to_string())?;
            use std::io::Seek;
            signature.rewind().map_err(|e| e.to_string())?;
            let mut signature = crate::sync::delta::copy_signature(signature, tempfile::tempfile().map_err(|e| e.to_string())?, entry.size).map_err(|e| e.to_string())?;
            let mut alternate = entry.clone();
            alternate.fingerprint = format!("rsync-65536-{}", signature.fingerprint);
            if !alternate.matches_reader(File::open(large.path()).map_err(|e| e.to_string())?, None)? { return Err("alternate local signature mismatch".into()); }
            remote.remember_verified_signature("Music/large.bin", &alternate, &canonical)?;
            if remote.remember_verified_signature("wrong.bin", &alternate, &canonical).is_ok() { return Err("signature seeded a different original path".into()); }
            let before_body = super::super::streaming::canonical_body_bytes();
            let cached = remote.client.canonical_fingerprint(&format!("{fixture}/Music/large.bin"), entry.size, &mut signature,
                &mut super::super::streaming::Versions { resume: Default::default(), server_revision: entry.server_revision, file: entry.version, content: entry.content_version, generation: entry.generation }, entry.mtime)?;
            if cached != canonical || super::super::streaming::canonical_body_bytes() != before_body { return Err("alternate verified signature reconstructed canonical content".into()); }
            println!("pending raw scan and verified ordinary scan: {received} received bytes; no large body");
            Ok(())
        })();
        cleanup_fixture(&mut cleanup, &fixture).unwrap();
        assert!(checked.is_ok(), "{checked:?}");
    }

    #[test]
    fn local_receipt_authorization_requires_exact_epoch_and_rejects_missing_tokens() {
        assert_eq!(receipt_authorized(Some("owner-new-epoch"), Some("owner-old-epoch")), Ok(false));
        assert_eq!(receipt_authorized(Some("owner-new-epoch"), Some("owner-new-epoch")), Ok(true));
        assert!(receipt_authorized(Some("owner-new-epoch"), None).is_err());
        assert!(receipt_authorized(None, Some("owner-new-epoch")).is_err());
    }

    #[test]
    fn receipt_removal_retries_when_file_is_already_absent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("receipt.json");
        fs::write(&path, b"verified").unwrap();
        remove_intent(&path).unwrap();
        assert!(remove_intent(&path).is_ok());
    }

    #[test]
    fn subtree_verification_keeps_exact_names_and_rejects_child_changes() {
        let file = RemoteEntry { content_hash: None,
                server_revision: None, path: "Music/a.txt".into(), is_dir: false, directory_birth_time: None, size: 4, mtime: 7,
            fingerprint: "original signature".into(), version: 1, content_version: 2, generation: 3 };
        let before = BTreeMap::from([("a.txt".into(), file.clone())]);
        let mut moved = file.clone();
        moved.path = "music/a.txt".into();
        moved.version = 99;
        moved.generation = 100;
        assert!(same_moved_tree(&before, &BTreeMap::from([("a.txt".into(), moved.clone())])));
        assert!(!same_moved_tree(&before, &BTreeMap::from([("A.txt".into(), moved.clone())])));
        moved.fingerprint = "new child content".into();
        assert!(!same_moved_tree(&before, &BTreeMap::from([("a.txt".into(), moved)])));
        assert!(!same_moved_tree(&before, &BTreeMap::new()));
    }

    #[test]
    fn rename_journal_excludes_concurrent_local_processes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("intent.json");
        let first = journal_lock(&path).unwrap();
        assert!(journal_lock(&path).is_err());
        drop(first);
        assert!(journal_lock(&path).is_ok());
    }

    #[test]
    fn live_nas_runner_continues_cancelled_directory_rename_as_ordinary_sync() {
        use crate::{model::Mode, name_experiment::PolicySaveOutcome, sync::runner::{queue_rename_for_test, Runner}};

        let Some((root, account)) = live_account() else { return; };
        let (temp, policy) = experimental_source();
        let mut cleanup = SyncClient::connect(AccountAuth::for_account(&account).login().unwrap(), root.clone()).unwrap();
        cleanup.set_name_policy_source(policy.clone());
        let fixture = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        cleanup.mkdir(&fixture).unwrap();
        let checked = (|| -> Result<(), String> {
            let local = temp.path().join("local");
            let state = temp.path().join("state");
            fs::create_dir_all(local.join("Music/Album")).map_err(|error| error.to_string())?;
            fs::write(local.join("Music/Album/song.txt"), b"local song").map_err(|error| error.to_string())?;
            let client = SyncClient::connect(AccountAuth::for_account(&account).login()?, fixture.clone())?;
            let mut remote = NasRemote::new(client, Filter::default());
            remote.set_name_policy_source(policy.clone());
            let identity = remote.identity();
            let mut runner = Runner::new(&local, &state, identity.clone(), Mode::TwoWay, Filter::default())?;
            runner.set_name_policy_source(policy.clone());
            let initial = runner.run(&mut remote)?;
            if initial.uploaded != 1 || initial.failed != 0 {
                return Err(format!("initial upload failed: {:?}", initial.errors));
            }
            fs::rename(local.join("Music"), local.join("music")).map_err(|error| error.to_string())?;
            queue_rename_for_test(&mut runner, &mut remote)?;
            if !matches!(policy.save_confirmed(false), PolicySaveOutcome::Saved(_)) {
                return Err("could not turn off the experiment".into());
            }
            let cancelled = runner.run(&mut remote)?;
            if !cancelled.name_issues.iter().any(|issue| issue.from == "Music"
                && issue.state == NameIssueState::NotSubmitted && issue.ordinary_continue_allowed)
                || remote.stat("music")?.is_some()
            {
                return Err(format!("queued rename was not safely cancelled: {:?}", cancelled.errors));
            }
            runner.recover_name(&mut remote, "Music", NameRecoveryAction::ContinueOrdinary)?;
            drop(runner);
            let mut runner = Runner::new(&local, &state, identity, Mode::TwoWay, Filter::default())?;
            runner.set_name_policy_source(policy.clone());
            let continued = runner.run(&mut remote)?;
            if continued.uploaded != 1 || continued.failed != 0
                || !continued.name_issues.is_empty()
                || remote.stat("Music")?.is_some()
                || remote.read("music/Album/song.txt", None)?.bytes != b"local song"
            {
                return Err(format!("ordinary continuation failed: {:?}", continued.errors));
            }
            Ok(())
        })();
        cleanup_fixture(&mut cleanup, &fixture).unwrap();
        assert!(checked.is_ok(), "{checked:?}");
    }

    #[test]
    fn live_nas_runner_directory_rename_recovers_after_restart_without_body_or_recreation() {
        let Some((root, account)) = live_account() else { return; };
        let (_policy_dir, policy) = experimental_source();
        let mut cleanup = SyncClient::connect(AccountAuth::for_account(&account).login().unwrap(), root.clone()).unwrap();
        cleanup.set_name_policy_source(policy.clone());
        let fixture = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        cleanup.mkdir(&fixture).unwrap();
        let temp = tempfile::tempdir().unwrap();
        let local = temp.path().join("local");
        let state = temp.path().join("state");
        let mut journal = None;
        let checked = (|| -> Result<(), String> {
            fs::create_dir_all(local.join("Music")).map_err(|e| e.to_string())?;
            let large = File::create(local.join("Music/large.bin")).map_err(|e| e.to_string())?;
            large.set_len(crate::sync::remote::PREVIEW_THRESHOLD+9).map_err(|e| e.to_string())?;
            fs::write(local.join("Music/track.txt"), b"runner rename keeps the basis").map_err(|e| e.to_string())?;
            let mut remote = NasRemote::new(SyncClient::connect(AccountAuth::for_account(&account).login()?, fixture.clone())?, crate::model::Filter::default());
            remote.set_name_policy_source(policy.clone());
            let identity = remote.identity();
            let mut runner = crate::sync::runner::Runner::new(&local, &state, identity.clone(), crate::model::Mode::TwoWay, crate::model::Filter::default())?;
            runner.set_name_policy_source(policy.clone());
            let initial = runner.run(&mut remote)?;
            if initial.failed != 0 { return Err(format!("initial Runner fixture failed: {:?}", initial.errors)); }
            fs::rename(local.join("Music"), local.join("music")).map_err(|e| e.to_string())?;
            runner.invalidate(&crate::watch::Changes { full: true, paths: Default::default(),
                renames: vec![(local.join("Music"), local.join("music"))] });
            let expected = crate::sync::runner::prepare_rename_for_test(&mut runner, &mut remote, "Music")?;
            let path = remote.client.rename_journal(&format!("{fixture}/Music"), &format!("{fixture}/music"))?;
            journal = Some(path.clone());
            let before_body = super::super::streaming::canonical_body_bytes();
            let outcome = remote.attempt_rename(&expected, policy.current().snapshot)?;
            if !matches!(outcome, RenameOutcome::Verified(_)) {
                return Err(format!("fixture rename did not verify: {outcome:?}"));
            }
            if !path.exists() { return Err("backend receipt removed before caller saved its baseline".into()); }
            // Lose the caller's acceptance after a real verified submission.
            // A new NAS connection drops all process-local canonical knowledge.
            drop(runner);
            drop(remote);
            let mut remote = NasRemote::new(SyncClient::connect(AccountAuth::for_account(&account).login()?, fixture.clone())?, crate::model::Filter::default());
            remote.set_name_policy_source(policy.clone());
            let mut runner = crate::sync::runner::Runner::new(&local, &state, identity, crate::model::Mode::TwoWay, crate::model::Filter::default())?;
            runner.set_name_policy_source(policy.clone());
            let before = crate::traffic::totals();
            let report = runner.run(&mut remote)?;
            let received = crate::traffic::totals().1-before.1;
            if super::super::streaming::canonical_body_bytes() != before_body {
                return Err("Runner rename recovery reconstructed a canonical content body".into());
            }
            if (report.uploaded, report.downloaded, report.deleted, report.failed, report.conflicts) != (0,0,0,0,0) {
                return Err(format!("Runner recreated or changed renamed subtree: {} {:?}", report.summary(), report.errors));
            }
            if path.exists() { return Err("Runner did not acknowledge the durable receipt after saving".into()); }
            let ledger: serde_json::Value = serde_json::from_slice(&fs::read(state.join("ledger.json")).map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
            if !ledger["baseline"].get("music/large.bin").is_some() || ledger["baseline"].get("Music/large.bin").is_some()
                || ledger["pending_renames"].as_object().is_none_or(|p| !p.is_empty()) {
                return Err("Runner failed to durably migrate the original directory basis".into());
            }
            if remote.stat("Music")?.is_some() || !remote.stat("music")?.is_some_and(|e| e.is_dir) {
                return Err("Runner recovery changed the exact directory result".into());
            }
            let stable = runner.run(&mut remote)?;
            if (stable.uploaded, stable.downloaded, stable.deleted, stable.failed) != (0,0,0,0) {
                return Err("Runner repeated work after recovered rename".into());
            }
            println!("Runner directory rename restart: {received} received bytes; no canonical body, uploads, downloads or deletes");
            Ok(())
        })();
        if let Some(path) = journal.filter(|path| path.exists()) {
            let mut intent: Intent = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            cleanup.release_rename_locks(&mut intent, &path).unwrap();
            remove_intent(&path).unwrap();
        }
        cleanup_fixture(&mut cleanup, &fixture).unwrap();
        assert!(checked.is_ok(), "{checked:?}");
    }

    #[test]
    fn live_nas_safe_rename_and_final_name_guard() {
        let Ok(root) = std::env::var("FNSYNC_NAME_TEST_ROOT") else { return; };
        let (_policy_dir, policy) = experimental_source();
        let id: u64 = std::env::var("FNSYNC_NAME_TEST_ACCOUNT").unwrap().parse().unwrap();
        let value: serde_json::Value = serde_json::from_slice(
            &std::fs::read(crate::session::state_path("settings.json")).unwrap()).unwrap();
        let saved = value["accounts"].as_array().unwrap().iter()
            .find(|account| account["id"].as_u64() == Some(id)).unwrap();
        let account: crate::session::Account = serde_json::from_value(saved.clone()).unwrap();
        let auth = AccountAuth::for_account(&account);
        let login = auth.login().unwrap();
        let mut client = SyncClient::connect(login, root.clone()).unwrap();
        client.set_name_policy_source(policy.clone());
        let fixture = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        client.mkdir(&fixture).unwrap();
        let relative = fixture[root.len()+1..].to_owned();
        let checked = (|| -> Result<(), String> {
            client.mkdir(&format!("{fixture}/Music"))?;
            client.upload_new(&format!("{fixture}/Music/track.txt"), b"rename keeps the content", 1)?;
            let mut large = tempfile::NamedTempFile::new().map_err(|e| e.to_string())?;
            large.as_file_mut().set_len(crate::sync::remote::PREVIEW_THRESHOLD + 9).map_err(|e| e.to_string())?;
            client.upload_from(&format!("{fixture}/Music/large.bin"), large.path(), 1, None)?;
            let mut remote = NasRemote::new(client, crate::model::Filter::default());
            remote.set_name_policy_source(policy.clone());
            let from = format!("{relative}/Music");
            let to = format!("{relative}/music");
            let expected = remote.stat(&from)?.ok_or("source missing")?;
            let payload = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let count = payload.clone();
            let before_traffic = crate::traffic::totals();
            let moved = crate::traffic::download_progress(Arc::new(move |n| {
                count.fetch_add(n, Ordering::Relaxed);
            }), || remote.rename(&from, &to, &expected))?;
            if !moved.is_dir || remote.stat(&from)?.is_some() || remote.stat(&to)?.is_none() {
                return Err("rename did not preserve the exact target tree".into());
            }
            if payload.load(Ordering::Relaxed) != 0 { return Err("rename hydrated child content".into()); }
            let after_traffic = crate::traffic::totals();
            let received = after_traffic.1 - before_traffic.1;
            if received >= crate::sync::remote::PREVIEW_THRESHOLD as i64 {
                return Err(format!("rename reconstructed large file contents: {received} received bytes"));
            }
            println!("directory rename: {} bytes sent, {received} received; no file payload", after_traffic.0-before_traffic.0);
            remote.finish_rename(&from, &to)?;
            if remote.client.download(&format!("{fixture}/music/track.txt"))? != b"rename keeps the content" {
                return Err("rename damaged content".into());
            }
            let track = format!("{fixture}/music/track.txt");
            let track_stamp = remote.client.file_stamp(&track, 24)?;
            // Raw NAS creation bypasses our policy to model another device.
            let result = remote.client.login.account.call("file.mkdir", serde_json::json!({
                "path":format!("{fixture}/Music").trim_start_matches('/')
            }), false)?;
            if !result.is_ok() { return Err("NAS could not create collision fixture".into()); }
            // A successful mkdir ACK alone does not prove the listing used by
            // the name guard has observed both case-distinct directories.
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            loop {
                let names = remote.client.list_at(&fixture)?;
                if ["Music", "music"].iter().all(|name| names.iter().any(|file| file.is_dir && file.name == *name)) { break; }
                if std::time::Instant::now() >= deadline { return Err("collision fixture never appeared in the NAS listing".into()); }
                std::thread::sleep(Duration::from_millis(50));
            }
            if remote.client.upload_new(&format!("{fixture}/music/new.txt"), b"must not upload", 1).is_ok()
                || remote.client.mkdir(&format!("{fixture}/Music/new")).is_ok() {
                return Err("final submission ignored ancestor name collision".into());
            }
            let removal = remote.client.remove(&track, &track_stamp);
            let upload = remote.client.upload_update(&track, b"must not overwrite", 1, &track_stamp);
            if removal.is_ok() || upload.is_ok() {
                return Err(format!("ancestor collision allowed removal or overwrite: remove={removal:?}, upload={upload:?}, policy={:?}", remote.client.name_policy_snapshot()));
            }
            if remote.client.download(&format!("{fixture}/music/track.txt"))? != b"rename keeps the content" {
                return Err("conflict protection damaged content".into());
            }
            let file_from = format!("{fixture}/Report.txt");
            let file_to = format!("{fixture}/report.txt");
            remote.client.upload_new(&file_from, b"lost reply fixture", 1)?;
            let expected = remote.client.file_stamp(&file_from, 18)?;
            let moved = remote.client.rename_with(&file_from, &file_to, &expected, |c| {
                let response = c.login.account.call("file.rename", serde_json::json!({
                    "path":file_from.trim_start_matches('/'), "newName":"report.txt"
                }), false).map_err(RpcError::Uncertain)?;
                if !response.is_ok() { return Err(RpcError::Uncertain("fault fixture rename rejected".into())); }
                // Drop a real successful acknowledgement at the RPC boundary.
                Err(RpcError::Uncertain("injected lost acknowledgement".into()))
            })?;
            if moved.path != format!("{relative}/report.txt") { return Err("lost reply recovery changed target".into()); }
            // Durable receipt recovery must not invoke the mutation closure.
            let replay_login = auth.login()?;
            let mut resumed = SyncClient::connect(replay_login, root.clone())?;
            resumed.set_name_policy_source(policy.clone());
            resumed.rename_with(&file_from, &file_to, &expected, |_| panic!("replayed submitted rename"))?;
            resumed.finish_rename(&file_from, &file_to)?;
            if remote.client.download(&file_to)? != b"lost reply fixture" { return Err("lost reply recovery damaged content".into()); }

            let pending_from = format!("{fixture}/Pending.txt");
            let pending_to = format!("{fixture}/pending.txt");
            resumed.upload_new(&pending_from, b"never duplicate an uncertain request", 1)?;
            let expected = resumed.file_stamp(&pending_from, 36)?;
            let pending_path = resumed.rename_journal(&pending_from, &pending_to)?;
            let result = resumed.rename_with(&pending_from, &pending_to, &expected, |_| {
                Err(RpcError::Uncertain("injected request loss before application".into()))
            });
            if result.is_ok() { return Err("unknown request with old source present was accepted".into()); }
            let replay_login = auth.login()?;
            let mut restarted = SyncClient::connect(replay_login, root.clone())?;
            restarted.set_name_policy_source(policy.clone());
            if restarted.rename_with(&pending_from, &pending_to, &expected, |_| panic!("replayed unknown request")).is_ok() {
                return Err("restart accepted an unconfirmed rename".into());
            }
            if restarted.download(&pending_from)? != b"never duplicate an uncertain request" {
                return Err("unknown request lost original content".into());
            }
            // Tests own the complete UUID tree and the journal path; removing
            // this fixture is the explicit cancellation of its pending intent.
            remove_intent(&pending_path)?;
            Ok(())
        })();
        // The client was moved into the adapter; use an independent session for
        // cleanup of this invocation's UUID fixture even on a failed assertion.
        let login = auth.login().unwrap();
        let mut cleanup = SyncClient::connect(login, root.clone()).unwrap();
        cleanup.set_name_policy_source(policy.clone());
        cleanup_fixture(&mut cleanup, &fixture).unwrap();
        assert!(checked.is_ok(), "{checked:?}");
    }
}
