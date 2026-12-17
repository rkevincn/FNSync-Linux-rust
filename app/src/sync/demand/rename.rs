//! Explicit inode-bound renames never become a create/download/delete cycle.
use super::*;
use crate::name_experiment::NamePolicySnapshot;
use crate::sync::rename_types::{
    CleanupState, LegacyRenameRecovery, LocalObjectIdentity, NameIssueState, NoSendReason, RenameIntent,
    RenameKind, RenameOperationId, RenameOutcome, RenamePhase, VerifiedRename,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct DemandRename {
    pub(super) intent: RenameIntent,
    policy: NamePolicySnapshot,
    phase: RenamePhase,
    #[serde(default)]
    no_send: Option<NoSendReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    parents: Option<Vec<ParentIdentity>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ParentIdentity {
    path: String,
    ino: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct LegacyRename {
    ino: u64,
    from: String,
    to: String,
    expected: RemoteEntry,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cleanup_pending: Option<NoSendReason>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub(super) enum PendingRename {
    Operation(DemandRename),
    Legacy(LegacyRename),
}

impl PendingRename {
    pub(super) fn from(&self) -> &str {
        match self {
            Self::Operation(rename) => &rename.intent.local_current,
            Self::Legacy(rename) => &rename.from,
        }
    }

    pub(super) fn to(&self) -> &str {
        match self {
            Self::Operation(rename) => &rename.intent.to,
            Self::Legacy(rename) => &rename.to,
        }
    }

    fn inode(&self) -> Result<u64, String> {
        match self {
            Self::Operation(rename) => match rename.intent.object {
                LocalObjectIdentity::FuseInode(ino) => Ok(ino),
                _ => Err("按需改名记录缺少 FUSE 文件身份".into()),
            },
            Self::Legacy(rename) => Ok(rename.ino),
        }
    }

    pub(super) fn protects_paths(&self) -> bool {
        !matches!(self, Self::Operation(rename) if rename.phase == RenamePhase::CancelledNoSend)
    }

    pub(super) fn cleanup_only(&self) -> bool {
        match self {
            Self::Legacy(rename) => rename.cleanup_pending.is_some(),
            Self::Operation(rename) => rename.phase == RenamePhase::CleanupOnly,
        }
    }

    pub(super) fn native_move(&self) -> bool {
        matches!(self, Self::Operation(rename) if rename.intent.kind == RenameKind::NativeMove)
    }

    pub(super) fn name_status(&self) -> (NameIssueState, String) {
        match self {
            Self::Legacy(rename) => match &rename.cleanup_pending {
                Some(reason) => (NameIssueState::Cleanup, format!("{}；仍需清理准备记录", no_send_error(reason))),
                None => (NameIssueState::Legacy, "遗留改名缺少提交证明，已保留原名称和缓存".into()),
            },
            Self::Operation(rename) => match rename.phase {
                RenamePhase::CancelledNoSend => (NameIssueState::NotSubmitted,
                    rename.no_send.as_ref().map(no_send_error).unwrap_or_else(|| "改名未提交".into())),
                RenamePhase::CleanupOnly => (NameIssueState::Cleanup,
                    rename.no_send.as_ref().map_or_else(|| "改名未提交，仍需清理准备记录".into(),
                        |reason| format!("{}；仍需清理准备记录", no_send_error(reason)))),
                _ => (NameIssueState::Pending, "远端改名结果待核实，已保留原名称和缓存".into()),
            },
        }
    }
}

enum RenameRun {
    FirstAttempt,
    Recovery,
}

fn no_send_error(reason: &NoSendReason) -> String {
    let errno = match reason {
        NoSendReason::ExperimentalDisabled | NoSendReason::Unsupported | NoSendReason::ModeDenied => "ENOTSUP",
        NoSendReason::PolicyChanged | NoSendReason::SourceChanged | NoSendReason::LocalIdentityChanged => "ESTALE",
        NoSendReason::TargetExists => "EEXIST",
        NoSendReason::Busy | NoSendReason::NameConflict(_) => "EBUSY",
        _ => "EIO",
    };
    format!("{errno}: 远端改名未提交：{reason}")
}

pub(super) fn same_basis(original: &RemoteEntry, entry: &RemoteEntry) -> bool {
    entry.is_dir == original.is_dir && (entry.is_dir ||
        (entry.size == original.size && entry.mtime == original.mtime && entry.fingerprint == original.fingerprint))
}

impl Store {
    fn preserve_rename_bases(&mut self, from: &str, to: &str) -> Result<(), String> {
        let bases: Vec<_> = self.manifest.nodes.values().filter(|node| !node.deleted && names::within(&node.path, from))
            .filter_map(|node| node.baseline.as_ref().map(|entry| (node.path.clone(), entry.clone())))
            .filter(|(_, entry)| !entry.is_dir).collect();
        for (path, entry) in bases {
            let original = self.basis_path(&path, &entry);
            if !original.is_file() { continue; }
            if !matches_entry(&original, &entry)? { return Err("EIO: 移动缓存基准内容不符，已保留原件".into()); }
            let target = format!("{to}{}", &path[from.len()..]);
            let mut moved = entry.clone();
            moved.path = target.clone();
            let destination = self.basis_path(&target, &moved);
            if destination.exists() {
                if !destination.is_file() || !matches_entry(&destination, &entry)? {
                    return Err("EEXIST: 移动目标缓存基准已存在且内容不同".into());
                }
                continue;
            }
            let staged = copy_in(&self.cache.join("recovery"), &original)?;
            if !matches_entry(&staged, &entry)? { return Err("EIO: 暂存移动基准时内容变化".into()); }
            publish(staged, &destination, false)?;
        }
        Ok(())
    }

    fn rename_parent_identities(&self, from: &str, to: &str) -> Result<Vec<ParentIdentity>, String> {
        let mut paths = BTreeSet::new();
        for path in [from, to] {
            for (at, _) in path.match_indices('/') { paths.insert(path[..at].to_owned()); }
        }
        let mut parents = Vec::new();
        for path in paths {
            let ino = self.inode(&path).ok_or("ENOENT: 移动父目录不存在")?;
            let node = self.node(ino)?;
            if !node.is_dir { return Err("ENOTDIR: 移动父路径不是目录".into()); }
            if node.local_only || self.sync_filter.as_ref().is_some_and(|filter| filter.exclude(&path, None).is_some()) {
                return Err("ENOTSUP: 移动父目录被排除，原路径已保留".into());
            }
            parents.push(ParentIdentity { path, ino });
        }
        parents.sort_by_key(|parent| parent.path.matches('/').count());
        Ok(parents)
    }

    fn check_rename_parents(&self, rename: &DemandRename) -> Result<(), String> {
        let Some(parents) = &rename.parents else {
            return if rename.intent.kind == RenameKind::NativeMove {
                Err("ESTALE: 原生移动记录缺少父目录身份，已保留原件".into())
            } else { Ok(()) };
        };
        let current = self.rename_parent_identities(&rename.intent.local_current, &rename.intent.to)?;
        if &current != parents { return Err("ESTALE: 移动父目录已被替换或换绑".into()); }
        Ok(())
    }

    pub(super) fn prepare_case_rename(&mut self, from: &str, to: &str, _no_replace: bool) -> Result<Option<DemandRename>, String> {
        if !self.name_snapshot.enabled { return Err("ENOTSUP: 实验性远端改名已关闭，未准备新操作".into()); }
        self.check_rename_names(from, to)?;
        self.prepare_rename_operation(from, to, RenameKind::CaseOptimization, None)
    }

    pub(super) fn prepare_rename_operation(
        &mut self, from: &str, to: &str, kind: RenameKind, current: Option<RemoteEntry>,
    ) -> Result<Option<DemandRename>, String> {
        if kind == RenameKind::NativeMove {
            if !valid_relative(from) || !valid_relative(to) || to.starts_with(&(from.to_owned() + "/")) {
                return Err("EINVAL: 移动路径无效或目标位于源子目录内".into());
            }
            self.check_rename_names(from, to)?;
            if self.manifest.deletes.iter().any(|deletion| names::within(&deletion.path, to) || names::within(to, &deletion.path)) {
                return Err("EBUSY: 移动目标有独立删除基准，原路径已保留".into());
            }
        }
        if self.inode(to).is_some() { return Err("EEXIST: 改名目标已存在，两个原名均已保留".into()); }
        let ino = self.inode(from).ok_or("ENOENT: 源文件不存在")?;
        if self.manifest.nodes.values().any(|n| !n.deleted
            && (n.path == from || n.path.starts_with(&(from.to_owned() + "/")))
            && (self.uploading.contains(&n.ino) || self.downloading.contains(&n.ino))) {
            return Err("EBUSY: 源路径正在传输，请传输完成后重试改名".into());
        }
        let node = self.node(ino)?.clone();
        for child in self.manifest.nodes.values().filter(|child| !child.deleted && names::within(&child.path, from)) {
                if self.local_delete_busy(&child.path) || (kind == RenameKind::NativeMove
                    && (child.local_only || self.sync_filter.as_ref().is_some_and(|filter|
                        filter.exclude(&child.path, (!child.is_dir).then_some(child.size)).is_some()))) {
                    return Err("EBUSY: 移动源含被排除或正在回收的内容，原路径已保留".into());
                }
        }
        if let Some(expected) = node.baseline {
            if self.mode != Mode::TwoWay || node.local_only || self.preserve_remote_originals {
                return Err("ENOTSUP: 此模式不能提交远端改名或移动，原路径和缓存已保留".into());
            }
            let pending = DemandRename {
                intent: RenameIntent {
                    id: RenameOperationId(crate::sync::client::uuid()?),
                    local_current: from.into(),
                    remote_from: from.into(),
                    to: to.into(),
                    object: LocalObjectIdentity::FuseInode(ino),
                    expected: current.unwrap_or(expected),
                    kind,
                    remote_parents: BTreeMap::new(),
                },
                policy: self.name_snapshot,
                phase: RenamePhase::Queued,
                no_send: None,
                parents: Some(self.rename_parent_identities(from, to)?),
            };
            let before = self.manifest.clone();
            self.manifest.renames.retain(|rename| rename.from() != from || rename.protects_paths());
            self.manifest.renames.push(PendingRename::Operation(pending.clone()));
            self.remote_revision = self.remote_revision.wrapping_add(1);
            if let Err(error) = self.save() { self.manifest = before; return Err(error); }
            Ok(Some(pending))
        } else {
            if self.manifest.nodes.values().any(|node| !node.deleted && names::within(&node.path, from)
                && node.baseline.is_some()) {
                return Err("EBUSY: 本地目录含已有 NAS 基准的子项，需核实后再移动".into());
            }
            self.rename_parent_identities(from, to)?;
            // Unpublished local entries have no NAS identity to move. Keep their
            // inode/object and existing dirty flags, including unopened children.
            let before = self.manifest.clone();
            for child in self.manifest.nodes.values_mut().filter(|n| !n.deleted && (n.path == from || n.path.starts_with(&(from.to_owned() + "/")))) {
                child.path = format!("{to}{}", &child.path[from.len()..]);
                child.edit_revision = child.edit_revision.wrapping_add(1);
            }
            self.remote_revision = self.remote_revision.wrapping_add(1);
            self.log_names();
            if let Err(error) = self.save() { self.manifest = before; return Err(error); }
            self.record_name_invalidations(from, to, ino);
            Ok(None)
        }
    }

    pub(super) fn move_rename_nodes(&mut self, from: &str, to: &str, entries: &BTreeMap<String, RemoteEntry>) {
        let moved: Vec<_> = self.manifest.nodes.values().filter(|n| !n.deleted && (n.path == from || n.path.starts_with(&(from.to_owned() + "/"))))
            .map(|n| n.ino).collect();
        for ino in moved {
            self.localize_preview_handles(ino);
            let n = self.manifest.nodes.get_mut(&ino).unwrap();
            n.path = format!("{to}{}", &n.path[from.len()..]);
            if let Some(mut original) = n.baseline.clone() {
                original.path = n.path.clone();
                // A writer may modify a child after the backend verifies the moved
                // tree. That newer listing is not the basis of our cached edits.
                // Preserve the original content basis so the next round detects it.
                n.baseline = Some(entries.get(&n.path).filter(|entry| same_basis(&original, entry))
                    .cloned().unwrap_or(original));
            }
            n.edit_revision = n.edit_revision.wrapping_add(1);
            self.missing_counts.remove(&ino);
        }
        // Known tombstones below a directory move along with its remote contents.
        for deletion in &mut self.manifest.deletes {
            if deletion.path.starts_with(&(from.to_owned() + "/")) {
                deletion.path = format!("{to}{}", &deletion.path[from.len()..]);
                deletion.expected.path = deletion.path.clone();
                if let Some(entry) = entries.get(&deletion.path).filter(|entry| same_basis(&deletion.expected, entry)) {
                    deletion.expected = entry.clone();
                }
            }
        }
        self.manifest.remote_names.retain(|p, _| p != from && !p.starts_with(&(from.to_owned() + "/")));
        for (path, entry) in entries { self.manifest.remote_names.insert(path.clone(), entry.is_dir); }
        for (path, entry) in entries {
            if self.inode(path).is_none() && !self.manifest.deletes.iter().any(|deletion| deletion.path == *path) {
                self.insert(path.clone(), entry.is_dir, Some(entry.clone()));
            }
        }
    }

    pub(super) fn arm_rename(&mut self, mut queued: DemandRename) -> Result<DemandRename, String> {
        self.check_rename_parents(&queued)?;
        let record = PendingRename::Operation(queued.clone());
        let ino = record.inode()?;
        if self.inode(record.from()) != Some(ino) || self.inode(record.to()).is_some() {
            return Err("ESTALE: 本地改名路径已经变化".into());
        }
        let index = self.manifest.renames.iter().position(|rename| rename == &record)
            .filter(|_| queued.phase == RenamePhase::Queued)
            .ok_or("ESTALE: 找不到本次改名的待处理记录")?;
        if queued.intent.kind == RenameKind::NativeMove {
            for parent in queued.parents.as_deref().ok_or("ESTALE: 缺少移动父目录身份")? {
                let birth = self.node(parent.ino)?.baseline.as_ref()
                    .filter(|e| e.path == parent.path && e.is_dir)
                    .and_then(|e| e.directory_birth_time).filter(|time| *time != 0)
                    .ok_or("ESTALE: 无法确认 NAS 父目录身份")?;
                queued.intent.remote_parents.insert(parent.path.clone(), birth);
            }
        }
        queued.phase = RenamePhase::Submitting;
        self.manifest.renames[index] = PendingRename::Operation(queued.clone());
        if let Err(error) = self.save() {
            self.manifest.renames[index] = record;
            return Err(error);
        }
        self.renaming.insert(queued.intent.id.0.clone());
        Ok(queued)
    }
}

fn no_send(
    store: &Arc<Mutex<Store>>,
    pending: &PendingRename,
    reason: NoSendReason,
    cleanup: CleanupState,
) -> Result<(), String> {
    let mut s = lock(store)?;
    let Some(index) = s.manifest.renames.iter().position(|rename| rename == pending) else {
        return Ok(());
    };
    let PendingRename::Operation(mut rename) = pending.clone() else {
        return Err("遗留改名记录缺少未提交证明".into());
    };
    rename.phase = match cleanup {
        CleanupState::Complete => RenamePhase::CancelledNoSend,
        CleanupState::RetryOwnedArtifacts => RenamePhase::CleanupOnly,
    };
    rename.no_send = Some(reason);
    s.manifest.renames[index] = PendingRename::Operation(rename);
    if let Err(error) = s.save() {
        s.manifest.renames[index] = pending.clone();
        return Err(error);
    }
    Ok(())
}

/// Publish existing local parent nodes before the rename reaches Submitting.
/// The queued record protects both routes while network I/O releases Store.
pub(super) fn prepare_parents(store: &Arc<Mutex<Store>>, queued: &DemandRename) -> Result<(), String> {
    let parents = {
        let s = lock(store)?;
        s.check_rename_parents(queued)?;
        queued.parents.clone().ok_or("ESTALE: 移动父目录证明缺失")?
    };
    for parent in parents {
        let (link, source, policy, baseline) = {
            let s = lock(store)?;
            if s.stopping || !s.manifest.renames.contains(&PendingRename::Operation(queued.clone())) {
                return Err("ESTALE: 移动请求已变化或挂载已停止".into());
            }
            s.check_rename_parents(queued)?;
            (s.remote.clone(), s.name_policy.clone(), s.name_snapshot, s.node(parent.ino)?.baseline.clone())
        };
        let observed = {
            let mut remote = lock(&link)?;
            let current = remote.stat(&parent.path)?;
            match (&baseline, current) {
                (Some(expected), Some(current)) if expected.path == parent.path
                    && expected.same_directory_identity(&current) => current,
                (Some(_), _) => return Err("ESTALE: NAS 移动父目录已变化，未提交移动".into()),
                (None, Some(_)) => return Err("EEXIST: 未发布的本地父目录已有独立 NAS 条目".into()),
                (None, None) => {
                    if names::within(&queued.intent.remote_from, &parent.path) {
                        return Err("ESTALE: NAS 移动源父目录不存在".into());
                    }
                    names::admit_remote_mutation(&mut **remote, &source, policy, &parent.path)?;
                    remote.mkdir_new(&parent.path)?;
                    remote.stat(&parent.path)?.filter(|entry| entry.is_dir
                        && entry.directory_birth_time.is_some_and(|time| time != 0))
                        .ok_or("EIO: 新父目录创建结果待核实，未提交移动")?
                }
            }
        };
        let mut s = lock(store)?;
        if s.stopping || !s.manifest.renames.contains(&PendingRename::Operation(queued.clone())) {
            return Err("ESTALE: 父目录准备期间移动请求已变化".into());
        }
        s.check_rename_parents(queued)?;
        let previous = s.node(parent.ino)?.clone();
        if previous.baseline != baseline { return Err("ESTALE: 父目录基准已变化".into()); }
        let node = s.manifest.nodes.get_mut(&parent.ino).unwrap();
        node.baseline = Some(observed);
        node.dirty = false;
        node.unbased = false;
        s.remote_revision = s.remote_revision.wrapping_add(1);
        if let Err(error) = s.save() {
            s.manifest.nodes.insert(parent.ino, previous);
            return Err(error);
        }
    }
    Ok(())
}

pub(super) fn cancel_prepared(store: &Arc<Mutex<Store>>, queued: DemandRename, error: String) -> Result<(), String> {
    let reason = NoSendReason::PreflightFailed(error);
    let id = queued.intent.id.0.clone();
    let result = no_send(store, &PendingRename::Operation(queued), reason.clone(), CleanupState::Complete);
    lock(store)?.renaming.remove(&id);
    result?;
    Err(no_send_error(&reason))
}

pub(super) fn check_native_source(store: &Arc<Mutex<Store>>, from: &str, to: &str,
    identities: [Option<u64>; 4]) -> Result<(), String> {
    let (link, expected, local_versions, revision) = {
        let s = lock(store)?;
        if s.stopping || s.rename_identities(from, to) != identities {
            return Err("ESTALE: 移动路径已变化，请重试".into());
        }
        s.check_rename_names(from, to)?;
        let node = s.node(s.inode(from).ok_or("ENOENT: 移动源不存在")?)?;
        if node.baseline.is_some() && (s.mode != Mode::TwoWay || s.preserve_remote_originals || node.local_only) {
            return Err("ENOTSUP: 当前模式不能提交 NAS 原生移动".into());
        }
        (s.remote.clone(), node.baseline.clone(), s.rename_versions(from), s.remote_revision)
    };
    if let Some(expected) = expected {
        let mut remote = lock(&link)?;
        if remote.stat(from)?.as_ref() != Some(&expected) {
            return Err("ESTALE: NAS 移动源已变化，请重试".into());
        }
        let check = |remote: &dyn super::super::remote::RemoteFs, path: &str, entry: &RemoteEntry| -> Result<(), String> {
            let target = format!("{to}{}", &path[from.len()..]);
            let size = (!entry.is_dir).then_some(entry.size);
            if !accepts_entry(remote, path, size) || !accepts_entry(remote, &target, size) {
                return Err("ENOTSUP: 移动包含被排除的源或目标条目".into());
            }
            Ok(())
        };
        check(&**remote, from, &expected)?;
        let mut dirs = if expected.is_dir { vec![from.to_owned()] } else { Vec::new() };
        while let Some(dir) = dirs.pop() {
            crate::traffic::checkpoint().map_err(io)?;
            for (path, entry) in remote.scan_dirs(std::slice::from_ref(&dir))? {
                if !valid_relative(&path) || path != entry.path || path.rsplit_once('/').map_or("", |(parent, _)| parent) != dir {
                    return Err("ESTALE: NAS 移动子项路径无效".into());
                }
                check(&**remote, &path, &entry)?;
                if entry.is_dir { dirs.push(path); }
            }
        }
        if remote.stat(from)?.as_ref() != Some(&expected) {
            return Err("ESTALE: 扫描期间 NAS 移动源已变化，请重试".into());
        }
    }
    let s = lock(store)?;
    if s.stopping || s.remote_revision != revision || s.rename_identities(from, to) != identities
        || s.rename_versions(from) != local_versions {
        return Err("ESTALE: 扫描期间本地移动路径或内容已变化".into());
    }
    Ok(())
}

pub(super) fn submit(store: &Arc<Mutex<Store>>, armed: DemandRename) -> Result<(), String> {
    let id = armed.intent.id.0.clone();
    let pending = PendingRename::Operation(armed);
    let result = run(store, &pending, RenameRun::FirstAttempt);
    let mut s = lock(store)?;
    s.renaming.remove(&id);
    if let Err(error) = &result {
        s.report.error(pending.from(), error.clone());
    }
    result
}

fn run(store: &Arc<Mutex<Store>>, pending: &PendingRename, run: RenameRun) -> Result<(), String> {
    let from = pending.from();
    let to = pending.to();
    let ino = pending.inode()?;
    let (link, view, stopping) = {
        let s = lock(store)?;
        if !s.manifest.renames.contains(pending) { return Ok(()); }
        if matches!(run, RenameRun::FirstAttempt) && (s.inode(from) != Some(ino) || s.inode(to).is_some()) {
            drop(s);
            no_send(store, pending, NoSendReason::LocalIdentityChanged, CleanupState::Complete)?;
            return Err(no_send_error(&NoSendReason::LocalIdentityChanged));
        }
        if let PendingRename::Operation(rename) = pending {
            if let Err(error) = s.check_rename_parents(rename) {
                drop(s);
                if matches!(run, RenameRun::FirstAttempt) {
                    no_send(store, pending, NoSendReason::LocalIdentityChanged, CleanupState::Complete)?;
                }
                return Err(error);
            }
        }
        (s.remote.clone(), s.desktop.clone(), s.stopping)
    };
    if stopping {
        if matches!(run, RenameRun::FirstAttempt) {
            let reason = NoSendReason::PreflightFailed("按需挂载已停止".into());
            no_send(store, pending, reason.clone(), CleanupState::Complete)?;
            return Err(no_send_error(&reason));
        }
        return Err("EIO: 按需挂载已停止，改名意图已保留".into());
    }
    let _activity = progress::operation(&view.progress);
    let mut remote = lock(&link)?;
    let (root, completed, expected) = match pending {
        PendingRename::Operation(rename) => {
            let intent = &rename.intent;
            let outcome = match run {
                RenameRun::FirstAttempt => remote.attempt_rename(intent, rename.policy),
                RenameRun::Recovery => remote.recover_rename(intent),
            }?;
            match outcome {
                RenameOutcome::NotSubmitted { reason, cleanup } => {
                    drop(remote);
                    no_send(store, pending, reason.clone(), cleanup)?;
                    return Err(no_send_error(&reason));
                }
                RenameOutcome::Pending { operation, detail } if operation == intent.id => return Err(detail),
                RenameOutcome::Verified(VerifiedRename { operation, entry, receipt }) if operation == intent.id => (
                    entry,
                    CompletedRename {
                        operation_id: Some(operation),
                        from: intent.remote_from.clone(),
                        to: intent.to.clone(),
                        receipt: Some(receipt),
                    },
                    &intent.expected,
                ),
                _ => return Err("ESTALE: 后端改名结果的操作身份不符，改名意图已保留".into()),
            }
        }
        PendingRename::Legacy(rename) => {
            match remote.recover_legacy_rename(from, to, &rename.expected)? {
                LegacyRenameRecovery::Verified(entry, receipt) => (entry, CompletedRename {
                    operation_id: None,
                    from: from.to_owned(),
                    to: to.to_owned(),
                    receipt: Some(receipt),
                }, &rename.expected),
                LegacyRenameRecovery::NotSubmitted { reason, cleanup } => {
                    drop(remote);
                    let mut s = lock(store)?;
                    let Some(index) = s.manifest.renames.iter().position(|entry| entry == pending) else {
                        return Ok(());
                    };
                    if s.inode(from) != Some(rename.ino) || s.inode(to).is_some() {
                        return Err("遗留改名的本地对象已改变，已保留恢复记录".into());
                    }
                    let before = s.manifest.renames.clone();
                    match cleanup {
                        CleanupState::Complete => { s.manifest.renames.remove(index); }
                        CleanupState::RetryOwnedArtifacts => {
                            let mut updated = rename.clone();
                            updated.cleanup_pending = Some(reason.clone());
                            s.manifest.renames[index] = PendingRename::Legacy(updated);
                        }
                    }
                    if let Err(error) = s.save() {
                        s.manifest.renames = before;
                        return Err(error);
                    }
                    s.report.notice(from, "name-recovered", no_send_error(&reason));
                    return Ok(());
                }
            }
        }
    };
    if root.path != to || root.is_dir != expected.is_dir {
        return Err("ESTALE: 远端改名返回了不一致的条目，改名意图已保留".into());
    }
    let mut dirs = if root.is_dir { vec![to.to_owned()] } else { Vec::new() };
    let mut entries = BTreeMap::from([(to.to_owned(), root)]);
    while let Some(dir) = dirs.pop() {
        for (path, entry) in remote.scan_dirs(std::slice::from_ref(&dir))? {
            if !valid_relative(&path) || entry.path != path || path.rsplit_once('/').map_or("", |(p, _)| p) != dir {
                return Err("远端改名后返回了无效的子项路径，改名意图已保留".into());
            }
            if entry.is_dir { dirs.push(path.clone()); }
            entries.insert(path, entry);
        }
    }
    drop(remote);

    let mut s = lock(store)?;
    if !s.manifest.renames.contains(pending) {
        return Ok(());
    }
    if s.stopping || s.inode(from) != Some(ino) || s.inode(to).is_some() {
        return Err("ESTALE: 核实期间本地路径已变化，改名意图已保留".into());
    }
    if let PendingRename::Operation(rename) = pending { s.check_rename_parents(rename)?; }
    let before = s.manifest.clone();
    s.preserve_rename_bases(from, to)?;
    s.move_rename_nodes(from, to, &entries);
    s.manifest.completed_receipts.push(completed.clone());
    s.manifest.renames.retain(|rename| rename != pending);
    s.remote_revision = s.remote_revision.wrapping_add(1);
    s.log_names();
    if let Err(error) = s.save() { s.manifest = before; return Err(error); }
    s.record_name_invalidations(from, to, ino);
    let action = if from.rsplit_once('/').map(|(parent, _)| parent)
        == to.rsplit_once('/').map(|(parent, _)| parent) { "rename" } else { "move" };
    s.report.event_detail(to, action, format!("{from} → {to}"));
    drop(s);
    // The durable manifest now owns the migrated identities. Only now may the
    // backend remove its verified receipt and accept a future rename intent.
    if let Err(error) = acknowledge(store, &completed) {
        lock(store)?.report.error(to, error);
    }
    Ok(())
}

pub(super) fn acknowledge(store: &Arc<Mutex<Store>>, pending: &CompletedRename) -> Result<(), String> {
    let link = lock(store)?.remote.clone();
    let mut remote = lock(&link)?;
    {
        // A cloned poll/FUSE job can be delayed behind an earlier ACK. Check
        // the exact epoch under remote exclusion before touching its journal.
        // Never wait for Store while holding Remote: ordinary metadata polls
        // may currently hold Store and be waiting for this same connection.
        let s = store.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => "EBUSY: 元数据操作正在进行，已保留改名收据以便重试".to_owned(),
            std::sync::TryLockError::Poisoned(_) => "EIO: 按需引擎锁不可用，改名收据已保留".to_owned(),
        })?;
        if !s.manifest.completed_receipts.contains(pending) { return Ok(()); }
        // A process may reopen a visible manifest after its replacement was
        // interrupted before directory fsync. Make that receipt durable first.
        File::open(&s.cache).and_then(|directory| directory.sync_all()).map_err(io)?;
    }
    // No Store lock during the backend request. The connection exclusion
    // lasts until queue removal is durable; a busy Store leaves the barrier
    // intact for ACK-only retry rather than admitting a new rename epoch.
    if pending.receipt.is_none() {
        return Err("缺少已核实改名的回执，已保留恢复记录".into());
    }
    remote.finish_receipt(pending)?;
    let mut s = store.try_lock().map_err(|error| match error {
        std::sync::TryLockError::WouldBlock => "EBUSY: 元数据操作正在进行，已保留改名收据以便重试".to_owned(),
        std::sync::TryLockError::Poisoned(_) => "EIO: 按需引擎锁不可用，改名收据已保留".to_owned(),
    })?;
    if !s.manifest.completed_receipts.contains(pending) { return Ok(()); }
    let before = s.manifest.clone();
    s.manifest.completed_receipts.retain(|receipt| receipt != pending);
    if let Err(error) = s.save() { s.manifest = before; return Err(error); }
    Ok(())
}

pub(super) fn resume(store: &Arc<Mutex<Store>>) -> Result<(), String> {
    let receipts = lock(store)?.manifest.completed_receipts.clone();
    for receipt in receipts {
        if let Err(error) = acknowledge(store, &receipt) {
            lock(store)?.report.error(&receipt.to, error);
        }
    }
    let pending = {
        let s = lock(store)?;
        s.manifest.renames.iter().filter(|pending| pending.protects_paths()
            && !matches!(pending, PendingRename::Operation(rename) if s.renaming.contains(&rename.intent.id.0)))
            .cloned().collect::<Vec<_>>()
    };
    for pending in pending {
        if let Err(error) = recover(store, &pending) {
            lock(store)?.report.error(pending.from(), error);
        }
    }
    Ok(())
}

fn recover(store: &Arc<Mutex<Store>>, pending: &PendingRename) -> Result<(), String> {
    if let PendingRename::Operation(rename) = pending {
        match rename.phase {
            RenamePhase::Queued => {
                // The caller must persist Submitting before calling the backend.
                // An interrupted, queued FUSE request is safe to cancel.
                let reason = NoSendReason::PreflightFailed("改名请求在提交前中断，请重试".into());
                no_send(store, pending, reason.clone(), CleanupState::Complete)?;
                return Err(no_send_error(&reason));
            }
            RenamePhase::CleanupOnly => {
                let reason = rename.no_send.clone().ok_or("改名清理记录缺少未提交原因")?;
                let link = lock(store)?.remote.clone();
                let cleanup = lock(&link)?.cancel_unsubmitted(&rename.intent)?;
                if cleanup == CleanupState::RetryOwnedArtifacts {
                    return Err(format!("{}；仍需清理准备记录", no_send_error(&reason)));
                }
                return no_send(store, pending, reason, cleanup);
            }
            RenamePhase::CancelledNoSend => return Ok(()),
            _ => {}
        }
    }
    run(store, pending, RenameRun::Recovery)
}
