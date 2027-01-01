//! User-authorized name repair and read-only evidence for external changes.
use super::names::within;
use super::*;
use crate::sync::path_rules::NameIndex;
use crate::sync::remote::RemoteFs;
use crate::sync::rename_types::{NameIssue, NameIssueState, NameRecoveryAction, RenameKind};

fn parent(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(dir, _)| dir)
}

fn route_dirs(path: &str) -> Vec<String> {
    std::iter::once(String::new())
        .chain(path.match_indices('/').map(|(at, _)| path[..at].to_owned()))
        .collect()
}

pub(super) struct NameInvalidation {
    pub(super) from: (u64, String),
    pub(super) to: (u64, String),
    ino: u64,
}

impl NameInvalidation {
    pub(super) fn invalidate(self, notifier: &fuser::Notifier) {
        let _ = notifier.inval_entry(self.from.0, OsStr::new(&self.from.1));
        let _ = notifier.inval_entry(self.to.0, OsStr::new(&self.to.1));
        let _ = notifier.inval_inode(self.from.0, -1, 0);
        if self.to.0 != self.from.0 {
            let _ = notifier.inval_inode(self.to.0, -1, 0);
        }
        let _ = notifier.inval_inode(self.ino, -1, 0);
    }
}

pub(super) fn invalidate_names(store: &Mutex<Store>) -> Result<(), String> {
    let (notifier, changes) = {
        let mut s = lock(store)?;
        (
            s.name_notifier.clone(),
            std::mem::take(&mut s.name_invalidations),
        )
    };
    if let Some(notifier) = notifier {
        for change in changes {
            change.invalidate(&notifier);
        }
    }
    Ok(())
}

impl Store {
    pub(super) fn record_name_invalidations(&mut self, from: &str, to: &str, ino: u64) {
        let entry = |path: &str| -> Option<(u64, String)> {
            match path.rsplit_once('/') {
                Some((dir, name)) => Some((self.inode(dir)?, name.to_owned())),
                None => Some((1, path.to_owned())),
            }
        };
        if let (Some(from), Some(to)) = (entry(from), entry(to)) {
            self.name_invalidations
                .push(NameInvalidation { from, to, ino });
        }
    }

    pub(super) fn explicit_name_issue(&self, from: &str) -> bool {
        self.name_snapshot.enabled
            && (self.manifest.name_issues.contains_key(from) || self.name_index().blocked(from))
    }

    pub(super) fn validate_explicit_repair(
        &self,
        selection: &RepairSelection,
    ) -> Result<(), String> {
        let (from, to) = (&selection.from, &selection.target);
        if !self.name_snapshot.enabled {
            return Err("ENOTSUP: 实验性名称修复已关闭".into());
        }
        if self.stopping {
            return Err("EIO: 按需挂载已停止".into());
        }
        if !valid_relative(from) || !valid_relative(to) || from == to || parent(from) != parent(to)
        {
            return Err("EINVAL: 请选择同一目录中的新名称".into());
        }
        self.check_rename_interlocks(from, to)?;
        let LocalObjectIdentity::FuseInode(ino) = selection.object else {
            return Err("ESTALE: 修复请求缺少当前挂载的文件身份".into());
        };
        if self.inode(from) != Some(ino) {
            return Err("ESTALE: 修复源已变化，请重新选择".into());
        }
        if self.manifest.ambiguous_names.values().any(|issue| {
            [from, to].iter().any(|path| {
                [&issue.original.path, &issue.observed]
                    .iter()
                    .any(|recorded| within(path, recorded) || within(recorded, path))
            })
        }) {
            return Err("EBUSY: 源路径有未经证实的外部改名，请先重新核实".into());
        }
        for ancestor in route_dirs(from).into_iter().skip(1) {
            self.check_automatic_mutation(&ancestor)
                .map_err(|reason| format!("EBUSY: 请先修复祖先目录 {ancestor}：{reason}"))?;
        }
        if self.inode(to).is_some() || self.manifest.deletes.iter().any(|entry| entry.path == *to) {
            return Err("EEXIST: 修复目标已存在，两个原名已保留".into());
        }
        let source = self.node(ino)?;
        if source.baseline.is_some() && !self.remote_repair_allowed(source) {
            return Err("ENOTSUP: 请在 NAS 端修正原名称后重新核实".into());
        }
        if source.is_dir
            && source.baseline.is_none()
            && self
                .manifest
                .nodes
                .values()
                .any(|node| !node.deleted && within(&node.path, from) && node.baseline.is_some())
        {
            return Err("EBUSY: 本地目录包含已有 NAS 基准的子项，请先重新核实".into());
        }
        // Reject locally known collisions without hydrating the source. A later
        // successful sibling listing replaces our remote name observations.
        let local_names = self
            .manifest
            .nodes
            .values()
            .filter(|node| !node.deleted && !within(&node.path, from))
            .map(|node| (node.path.clone(), node.is_dir));
        NameIndex::new(local_names)
            .check(to)
            .map_err(|detail| format!("EBUSY: {detail}"))
    }

    fn remote_repair_allowed(&self, node: &Node) -> bool {
        self.mode == Mode::TwoWay && !node.local_only && !self.preserve_remote_originals
    }

    pub(super) fn name_issue_snapshot(&self) -> Vec<NameIssue> {
        let mut rows = BTreeMap::new();
        let enabled = self.name_snapshot.enabled;
        for (from, detail) in &self.manifest.name_issues {
            let ino = self.inode(from);
            let observed = self.manifest.ambiguous_names.get(from);
            let repair_allowed = enabled
                && observed.is_none()
                && valid_relative(from)
                && ino.and_then(|ino| self.node(ino).ok()).is_some_and(|node| {
                    node.baseline.is_none() || self.remote_repair_allowed(node)
                });
            rows.insert(
                from.clone(),
                NameIssue {
                    from: from.clone(),
                    to: observed.map(|issue| issue.observed.clone()),
                    detail: detail.clone(),
                    state: if enabled && observed.is_none() {
                        NameIssueState::Collision
                    } else {
                        NameIssueState::Legacy
                    },
                    object: ino.map(LocalObjectIdentity::FuseInode),
                    repair_allowed,
                    adopt_allowed: observed.is_some() && self.observed_issue(from).is_ok(),
                    local_restore_allowed: false,
                    ordinary_continue_allowed: false,
                    enabled,
                    remote_delete_allowed: false,
                    remote_delete_plan_id: None,
                },
            );
        }
        for pending in &self.manifest.renames {
            let from = pending.from();
            let (state, detail) = pending.name_status();
            let native = pending.native_move();
            rows.insert(
                from.to_owned(),
                NameIssue {
                    from: from.to_owned(),
                    to: Some(pending.to().to_owned()),
                    detail,
                    state,
                    object: self.inode(from).map(LocalObjectIdentity::FuseInode),
                    repair_allowed: (enabled || native) && state == NameIssueState::NotSubmitted,
                    adopt_allowed: false,
                    local_restore_allowed: false,
                    ordinary_continue_allowed: false,
                    enabled: enabled || native,
                    remote_delete_allowed: false,
                    remote_delete_plan_id: None,
                },
            );
        }
        for completed in &self.manifest.completed_receipts {
            rows.insert(
                completed.from.clone(),
                NameIssue {
                    from: completed.from.clone(),
                    to: Some(completed.to.clone()),
                    detail: "已核实改名，仍需确认本地收据".into(),
                    state: NameIssueState::Cleanup,
                    object: self
                        .inode(&completed.to)
                        .map(LocalObjectIdentity::FuseInode),
                    repair_allowed: false,
                    adopt_allowed: false,
                    local_restore_allowed: false,
                    ordinary_continue_allowed: false,
                    enabled,
                    remote_delete_allowed: false,
                    remote_delete_plan_id: None,
                },
            );
        }
        rows.into_values().collect()
    }
}

pub(super) fn repair_name(
    store: &Arc<Mutex<Store>>,
    selection: &RepairSelection,
) -> Result<(), String> {
    refresh_store_policy(store)?;
    let (link, policy, revision, expected) = {
        let s = lock(store)?;
        s.validate_explicit_repair(selection)?;
        let ino = s.inode(&selection.from).ok_or("ENOENT: 修复源不存在")?;
        (
            s.remote.clone(),
            s.name_snapshot,
            s.remote_revision,
            s.node(ino)?.baseline.clone(),
        )
    };
    let dirs = route_dirs(&selection.from);
    let (siblings, current) = {
        let mut remote = lock(&link)?;
        let siblings = scan_dirs_confirmed(&mut **remote, &dirs)?;
        let current = if let Some(expected) = &expected {
            let current = remote
                .stat(&selection.from)?
                .ok_or("ESTALE: NAS 原名称已改变")?;
            let same_listing = current.is_dir == expected.is_dir
                && current.size == expected.size
                && current.mtime == expected.mtime;
            // An invalid transport-safe name can have a metadata-only baseline.
            // In that case, take an exact fresh stamp for the backend proof.
            if !same_listing || (!expected.fingerprint.is_empty() && &current != expected) {
                return Err("ESTALE: NAS 源版本已改变，请重新核实后选择源文件".into());
            }
            let size = (!current.is_dir).then_some(current.size);
            if !accepts_entry(&**remote, &selection.from, size)
                || !accepts_entry(&**remote, &selection.target, size)
            {
                return Err("ENOTSUP: 筛选规则阻止此名称修复，请在 NAS 端修正".into());
            }
            if current.is_dir {
                check_repair_tree_filter(&mut **remote, &selection.from, &selection.target)?;
            }
            Some(current)
        } else {
            if siblings.contains_key(&selection.from) {
                return Err("ESTALE: 本地源已有未经确认的 NAS 条目，请先重新核实".into());
            }
            None
        };
        (siblings, current)
    };
    if siblings.contains_key(&selection.target) {
        return Err("EEXIST: NAS 上的修复目标已存在".into());
    }
    let remote_names = siblings
        .into_values()
        .filter(|entry| entry.path != selection.from)
        .map(|entry| (entry.path, entry.is_dir));
    NameIndex::new(remote_names)
        .check(&selection.target)
        .map_err(|detail| format!("EBUSY: {detail}"))?;
    refresh_store_policy(store)?;
    let armed = {
        let mut s = lock(store)?;
        s.validate_explicit_repair(selection)?;
        let ino = s.inode(&selection.from).ok_or("ENOENT: 修复源不存在")?;
        if s.remote_revision != revision
            || s.name_snapshot != policy
            || s.node(ino)?.baseline != expected
        {
            return Err("ESTALE: 名称策略或修复源已变化，请重试".into());
        }
        let Some(queued) = s.prepare_rename_operation(
            &selection.from,
            &selection.target,
            RenameKind::UserRepair,
            current,
        )?
        else {
            return Ok(());
        };
        s.arm_rename(queued)?
    };
    rename::submit(store, armed)
}

fn check_repair_tree_filter(remote: &mut dyn RemoteFs, from: &str, to: &str) -> Result<(), String> {
    let mut dirs = vec![from.to_owned()];
    while let Some(dir) = dirs.pop() {
        crate::traffic::checkpoint().map_err(io)?;
        for (path, entry) in remote.scan_dirs(std::slice::from_ref(&dir))? {
            if !valid_relative(&path) || entry.path != path || parent(&path) != dir {
                return Err("NAS 返回无效的修复子项路径".into());
            }
            let target = format!("{to}{}", &path[from.len()..]);
            let size = (!entry.is_dir).then_some(entry.size);
            if !accepts_entry(remote, &path, size) || !accepts_entry(remote, &target, size) {
                return Err("ENOTSUP: 目录包含被排除的子项，请在 NAS 端修正原名称".into());
            }
            if entry.is_dir {
                dirs.push(path);
            }
        }
    }
    Ok(())
}

fn read_observed_tree(
    remote: &mut dyn RemoteFs,
    original: &str,
    observed: &str,
) -> Result<BTreeMap<String, RemoteEntry>, String> {
    let route = route_dirs(original);
    let siblings = remote.scan_dirs(&route)?;
    if siblings.contains_key(original) {
        return Err("ESTALE: NAS 上的原名称已重新出现".into());
    }
    let root = siblings
        .get(observed)
        .cloned()
        .ok_or("ESTALE: NAS 上的新名称已变化")?;
    NameIndex::new(
        siblings
            .into_values()
            .map(|entry| (entry.path, entry.is_dir)),
    )
    .check(observed)
    .map_err(|detail| format!("EBUSY: {detail}"))?;
    let mut dirs = if root.is_dir {
        vec![observed.to_owned()]
    } else {
        Vec::new()
    };
    let mut tree = BTreeMap::from([(observed.to_owned(), root)]);
    while let Some(dir) = dirs.pop() {
        for (path, entry) in remote.scan_dirs(std::slice::from_ref(&dir))? {
            if !valid_observed_relative(&path) || entry.path != path || parent(&path) != dir {
                return Err("NAS 返回的改名子树有无效路径".into());
            }
            if entry.is_dir {
                dirs.push(path.clone());
            }
            tree.insert(path, entry);
        }
    }
    // Resolve eligible file stamps again at their observed paths to detect
    // changes in the complete read-only confirmation.
    for (path, entry) in &tree {
        if !entry.is_dir
            && (entry.fingerprint.is_empty() || remote.stat(path)?.as_ref() != Some(entry))
        {
            return Err("ESTALE: NAS 新名称的内容尚不能核实".into());
        }
    }
    let current = remote.scan_dirs(&route)?;
    if current.contains_key(original)
        || current.get(observed) != tree.get(observed)
        || NameIndex::new(
            current
                .into_values()
                .map(|entry| (entry.path, entry.is_dir)),
        )
        .blocked(observed)
    {
        return Err("ESTALE: 核实期间 NAS 名称或版本已变化".into());
    }
    Ok(tree)
}

impl Store {
    fn observed_issue(&self, original: &str) -> Result<&AmbiguousName, String> {
        if !self.name_snapshot.enabled || self.stopping {
            return Err("ENOTSUP: 当前不能采用 NAS 端的名称".into());
        }
        let issue = self
            .manifest
            .ambiguous_names
            .get(original)
            .ok_or("ESTALE: 名称问题已变化")?;
        if !valid_relative(original)
            || !valid_relative(&issue.observed)
            || parent(original) != parent(&issue.observed)
        {
            return Err("EINVAL: 此名称问题不能直接绑定".into());
        }
        if self.inode(original).is_none() {
            return Err("ESTALE: 原名称的本地对象已变化".into());
        }
        self.check_rename_interlocks(original, &issue.observed)?;
        self.check_observed_target(issue)?;
        Ok(issue)
    }

    fn check_observed_target(&self, issue: &AmbiguousName) -> Result<(), String> {
        if self
            .manifest
            .deletes
            .iter()
            .any(|entry| within(&entry.path, &issue.observed))
            || self
                .manifest
                .dir_last_access
                .keys()
                .any(|path| within(path, &issue.observed))
        {
            return Err("EBUSY: 新名称保存了独立的使用或删除记录".into());
        }
        for node in self
            .manifest
            .nodes
            .values()
            .filter(|node| !node.deleted && within(&node.path, &issue.observed))
        {
            if node.path != issue.observed
                || issue.imported != Some(node.ino)
                || node.dirty
                || node.cached
                || node.pinned
                || node.local_only
                || node.conflict
                || node.unbased
                || node.edit_revision != 0
                || node.last_access != 0
                || self.open.contains_key(&node.ino)
                || self.downloading.contains(&node.ino)
                || self.uploading.contains(&node.ino)
                || self.object(node.ino).exists()
            {
                return Err("EBUSY: 新名称已有独立本地对象、缓存或使用记录，已保留两份".into());
            }
        }
        Ok(())
    }

    fn check_observed_basis(
        &self,
        issue: &AmbiguousName,
        tree: &BTreeMap<String, RemoteEntry>,
    ) -> Result<(), String> {
        let original = &issue.original.path;
        let root = self
            .inode(original)
            .ok_or("ESTALE: 原名称的本地对象已变化")?;
        if self.node(root)?.baseline.as_ref() != Some(&issue.original) {
            return Err("ESTALE: 原名称的已保存基准已变化".into());
        }
        let known: BTreeMap<_, _> = self
            .manifest
            .nodes
            .values()
            .filter(|node| !node.deleted && within(&node.path, original))
            .filter_map(|node| {
                node.baseline
                    .as_ref()
                    .map(|basis| (node.path.as_str(), basis))
            })
            .chain(
                self.manifest
                    .deletes
                    .iter()
                    .filter(|entry| within(&entry.path, original))
                    .map(|entry| (entry.path.as_str(), &entry.expected)),
            )
            .collect();
        if known.len() != tree.len()
            || known.iter().any(|(path, basis)| {
                tree.get(&format!("{}{}", issue.observed, &path[original.len()..]))
                    .is_none_or(|entry| !rename::same_basis(basis, entry))
            })
        {
            return Err("ESTALE: NAS 的内容或完整子树与原基准不同，已保留两份".into());
        }
        Ok(())
    }
}

pub(super) fn observed_name_decision(
    store: &Arc<Mutex<Store>>,
    original: &str,
) -> Result<ObservedNameDecision, String> {
    refresh_store_policy(store)?;
    let (link, issue, revision) = {
        let mut s = lock(store)?;
        let mut issue = s.observed_issue(original)?.clone();
        if issue.id.is_empty() {
            issue.id = crate::sync::client::uuid()?;
            let before = s
                .manifest
                .ambiguous_names
                .insert(original.to_owned(), issue.clone())
                .unwrap();
            if let Err(error) = s.save() {
                s.manifest
                    .ambiguous_names
                    .insert(original.to_owned(), before);
                return Err(error);
            }
        }
        (s.remote.clone(), issue, s.remote_revision)
    };
    let tree = read_observed_tree(&mut **lock(&link)?, original, &issue.observed)?;
    let s = lock(store)?;
    if s.remote_revision != revision || s.observed_issue(original)? != &issue {
        return Err("ESTALE: 核实期间名称问题已变化".into());
    }
    s.check_observed_basis(&issue, &tree)?;
    Ok(ObservedNameDecision {
        issue_id: issue.id,
        original: original.to_owned(),
        observed: issue.observed,
        confirmed_tree: tree,
    })
}

pub(super) fn adopt_observed_name_after_confirmation(
    store: &Arc<Mutex<Store>>,
    decision: &ObservedNameDecision,
) -> Result<(), String> {
    refresh_store_policy(store)?;
    let (link, issue, revision, policy) = {
        let s = lock(store)?;
        let issue = s.observed_issue(&decision.original)?.clone();
        if issue.id.is_empty()
            || issue.id != decision.issue_id
            || issue.observed != decision.observed
        {
            return Err("ESTALE: 这不是当前待确认的名称问题".into());
        }
        (s.remote.clone(), issue, s.remote_revision, s.name_snapshot)
    };
    let mut remote = lock(&link)?;
    let tree = read_observed_tree(&mut **remote, &decision.original, &decision.observed)?;
    if tree != decision.confirmed_tree {
        return Err("ESTALE: 自确认后 NAS 的内容或子树已变化".into());
    }
    let mut s = store
        .try_lock()
        .map_err(|_| "EBUSY: 按需元数据正在改变，请重新核实")?;
    if s.remote_revision != revision
        || s.name_policy.current().snapshot != policy
        || s.observed_issue(&decision.original)? != &issue
    {
        return Err("ESTALE: 核实期间名称问题或策略已变化".into());
    }
    s.check_observed_basis(&issue, &tree)?;
    let ino = s
        .inode(&decision.original)
        .ok_or("ESTALE: 原名称的本地对象已变化")?;
    let before = s.manifest.clone();
    if let Some(placeholder) = s.inode(&decision.observed) {
        s.manifest.nodes.remove(&placeholder);
    }
    s.move_rename_nodes(&decision.original, &decision.observed, &tree);
    s.manifest.ambiguous_names.remove(&decision.original);
    s.manifest.adopted_names.insert(
        decision.original.clone(),
        AdoptedName {
            id: issue.id,
            original: decision.original.clone(),
            observed: decision.observed.clone(),
            tree,
        },
    );
    s.log_names();
    if let Err(error) = s.save() {
        s.manifest = before;
        return Err(error);
    }
    s.remote_revision = s.remote_revision.wrapping_add(1);
    s.record_name_invalidations(&decision.original, &decision.observed, ino);
    s.report.notice(
        &decision.observed,
        "name-recovered",
        "已根据确认采用 NAS 端名称，本地修改已保留".into(),
    );
    Ok(())
}

pub(super) fn recover_name(
    mount: &DemandMount,
    from: &str,
    action: NameRecoveryAction,
) -> Result<(), String> {
    let (issue, cache) = {
        let s = lock(&mount.store)?;
        let issue = s
            .name_issue_snapshot()
            .into_iter()
            .find(|issue| issue.from == from)
            .ok_or("ESTALE: 名称问题已变化")?;
        (issue, s.cache.clone())
    };
    match action {
        NameRecoveryAction::Export => {
            let path = cache
                .join("recovery")
                .join(format!("name-{}.json", crate::sync::client::uuid()?));
            persist(
                &path,
                &serde_json::to_vec_pretty(&issue).map_err(|error| error.to_string())?,
            )?;
            lock(&mount.store)?.report.notice(
                from,
                "name-recovered",
                format!("恢复信息已导出到 {}", path.display()),
            );
            Ok(())
        }
        NameRecoveryAction::Retry => {
            if issue.state == NameIssueState::NotSubmitted && issue.repair_allowed {
                let native = {
                    let s = lock(&mount.store)?;
                    s.manifest.renames.iter().find(|pending| pending.from() == from && pending.native_move())
                        .map(|pending| (pending.to().to_owned(), s.rename_identities(from, pending.to())))
                };
                if let Some((target, identities)) = native {
                    rename_downloaded(&mount.store, from, &target, identities, true)?;
                    return mount.invalidate_name_changes();
                }
                if let (Some(object), Some(target)) = (issue.object, issue.to) {
                    return mount.repair_name(&RepairSelection {
                        object,
                        from: from.to_owned(),
                        target,
                    });
                }
            }
            mount.round().map(|_| ())
        }
        NameRecoveryAction::RestoreLocal if issue.state == NameIssueState::NotSubmitted => Ok(()),
        NameRecoveryAction::ContinueOrdinary | NameRecoveryAction::RestoreLocal
        | NameRecoveryAction::DeleteRemote { .. } => {
            Err("EBUSY: 按需窗口中的原名已保留，请先核实路径状态，再从文件管理器重新命名".into())
        }
    }
}
