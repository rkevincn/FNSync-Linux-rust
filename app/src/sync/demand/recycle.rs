//! Offline journal foundation. No NAS requests or native Delete activation.
use super::*;
use crate::sync::recycle::{
    RecoveryObject, RecycleContent, RecycleDirectory, RecycleId, RecycleItem, RecycleOwner,
    RecyclePhase, RecycleRecord,
};
use std::{
    ffi::CString,
    os::{fd::FromRawFd, unix::fs::OpenOptionsExt},
};

#[derive(Deserialize)]
struct OwnerBinding {
    schema: u32,
    task_id: u32,
    nas_id: String,
    uid: i64,
    nas_root: String,
    local_root: PathBuf,
    identity: String,
}

fn validate_owner(store: &Store, owner: &RecycleOwner) -> Result<(), String> {
    let normal_absolute = |path: &Path| {
        path.is_absolute()
            && path.components().all(|component| {
                matches!(
                    component,
                    std::path::Component::RootDir | std::path::Component::Normal(_)
                )
            })
    };
    if owner.task_id == 0
        || owner.nas_id.is_empty()
        || owner.uid <= 0
        || !normal_absolute(Path::new(&owner.nas_root))
        || !normal_absolute(&owner.local_root)
        || owner.local_root.to_string_lossy() != store.manifest.mountpoint
        || owner.mount_id == Some(0)
    {
        return Err("ESTALE: 回收任务身份不匹配，清单和内容已保留".into());
    }
    // This proof is written by the existing authenticated task binding flow,
    // independently of the recycle manifest. Reading it does not activate owner.
    let path = store
        .cache
        .parent()
        .ok_or("ESTALE: 缓存没有任务目录")?
        .join("binding.json");
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open(&path)
        .map_err(|_| "ESTALE: 缺少独立的回收任务身份绑定，清单已保留")?;
    let meta = file.metadata().map_err(io)?;
    if !meta.is_file()
        || meta.uid() != unsafe { libc::geteuid() }
        || meta.nlink() != 1
        || meta.mode() & 0o022 != 0
    {
        return Err("ESTALE: 回收任务身份绑定文件不可信，清单已保留".into());
    }
    let binding: OwnerBinding =
        serde_json::from_reader(file).map_err(|_| "ESTALE: 回收任务身份绑定损坏，清单已保留")?;
    if binding.schema != 1
        || binding.task_id != owner.task_id
        || binding.nas_id != owner.nas_id
        || binding.uid != owner.uid
        || binding.nas_root != owner.nas_root
        || binding.local_root != owner.local_root
        || binding.identity.is_empty()
        || binding.identity != store.manifest.remote_identity
    {
        return Err("ESTALE: 回收记录与独立任务身份不匹配，清单和内容已保留".into());
    }
    if store
        .recycle_owner
        .as_ref()
        .is_some_and(|current| current != owner)
    {
        return Err("ESTALE: 回收记录属于另一活动任务身份，清单已保留".into());
    }
    Ok(())
}

fn owner(store: &Store) -> Result<RecycleOwner, String> {
    let owner = store
        .recycle_owner
        .clone()
        .ok_or("ENOTSUP: 此挂载未启用离线回收")?;
    validate_owner(store, &owner)?;
    Ok(owner)
}

fn parents(store: &Store, path: &str, private: bool) -> Result<Vec<RecycleDirectory>, String> {
    let mut result = Vec::new();
    for (offset, _) in path.match_indices('/') {
        let parent = &path[..offset];
        let ino = store
            .inode(parent)
            .ok_or("ESTALE: 回收路径的父目录缺失，内容已保留")?;
        let node = store.node(ino)?;
        if !node.is_dir
            || (private && (node.perm != 0o700 || !node.local_only || node.baseline.is_some()))
        {
            return Err("ESTALE: 回收路径的父目录不可信，内容已保留".into());
        }
        result.push(RecycleDirectory {
            path: parent.into(),
            ino,
        });
    }
    Ok(result)
}

fn alias_parents(store: &Store, alias: &str) -> Result<Vec<RecycleDirectory>, String> {
    let root = format!(".Trash-{}", unsafe { libc::geteuid() });
    let prefix = format!("{root}/files/");
    let leaf = alias
        .strip_prefix(&prefix)
        .ok_or("EINVAL: 回收别名不属于当前本地用户的 files 目录")?;
    if leaf.is_empty() || leaf.contains('/') || !valid_relative(leaf) {
        return Err("EINVAL: 回收别名必须是 files 下的直接文件项".into());
    }
    parents(store, alias, true)
}

fn validate_parents(store: &Store, item: &RecycleItem, source: bool) -> Result<(), String> {
    if alias_parents(store, &item.alias)? != item.alias_parents
        || (source && parents(store, &item.path, false)? != item.source_parents)
    {
        return Err("ESTALE: 回收路径的父目录身份已变化，内容已保留".into());
    }
    Ok(())
}

fn open_object(store: &Store, ino: u64, size: u64) -> Result<(File, File, RecoveryObject), String> {
    let path = store.cache.join("objects");
    let directory = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY | libc::O_CLOEXEC)
        .open(&path)
        .map_err(io)?;
    let directory_meta = directory.metadata().map_err(io)?;
    let current_directory = fs::symlink_metadata(&path).map_err(io)?;
    if directory_meta.uid() != unsafe { libc::geteuid() }
        || current_directory.file_type().is_symlink()
        || (directory_meta.dev(), directory_meta.ino())
            != (current_directory.dev(), current_directory.ino())
        || fs::canonicalize(&path).map_err(io)? != path
    {
        return Err("ESTALE: 回收对象目录身份已变化，内容已保留".into());
    }
    let name = CString::new(ino.to_string()).map_err(|error| error.to_string())?;
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(io(std::io::Error::last_os_error()));
    }
    let file = unsafe { File::from_raw_fd(fd) };
    let meta = file.metadata().map_err(io)?;
    let current =
        fs::symlink_metadata(store.cache.join("objects").join(ino.to_string())).map_err(io)?;
    if !meta.is_file()
        || meta.uid() != unsafe { libc::geteuid() }
        || meta.nlink() != 1
        || meta.dev() != directory_meta.dev()
        || meta.len() != size
        || current.file_type().is_symlink()
        || (current.dev(), current.ino()) != (meta.dev(), meta.ino())
    {
        return Err("ESTALE: 回收对象不完整或身份已变化，内容已保留".into());
    }
    let identity = RecoveryObject {
        ino,
        device: meta.dev(),
        object_inode: meta.ino(),
        size,
        ctime: (meta.ctime(), meta.ctime_nsec()),
        hash: None,
    };
    Ok((file, directory, identity))
}

fn object_identity(store: &Store, ino: u64, size: u64) -> Result<RecoveryObject, String> {
    let (file, directory, identity) = open_object(store, ino, size)?;
    file.sync_all().map_err(io)?;
    directory.sync_all().map_err(io)?;
    Ok(identity)
}

fn verified_object(store: &Store, object: &RecoveryObject) -> Result<File, String> {
    let (file, _directory, current) = open_object(store, object.ino, object.size)?;
    if (current.device, current.object_inode, current.ctime)
        != (object.device, object.object_inode, object.ctime)
    {
        return Err("ESTALE: 回收对象已被替换或修改，内容已保留".into());
    }
    Ok(file)
}

fn check_object(store: &Store, object: &RecoveryObject) -> Result<(), String> {
    verified_object(store, object).map(|_| ())
}

#[derive(Debug)]
enum PublishError {
    Before(String),
    Published(String),
}

#[cfg(test)]
#[derive(Clone, Copy)]
pub(super) enum PublishFault {
    BeforeRename,
    AfterRename,
}

/// Recycle transitions must never roll back memory after replacing the journal.
/// Parent open is before publication; any later fsync error retains the new
/// manifest and stops this Store until restart can verify the persisted state.
fn publish_manifest(store: &mut Store) -> Result<(), PublishError> {
    let prepare = (|| -> Result<(tempfile::TempPath, File), String> {
        if store.manifest.nodes.values().any(|node| {
            node.baseline
                .as_ref()
                .is_some_and(|entry| entry.content_hash.is_some())
        }) {
            super::super::runner::backup_before_revisions(
                &store.cache.join("manifest.json"),
                &store.cache.join("manifest-before-native-content.json"),
            )?;
        }
        if store.manifest.nodes.values().any(|node| {
            node.baseline
                .as_ref()
                .is_some_and(|entry| entry.server_revision.is_some())
        }) {
            super::super::runner::backup_before_revisions(
                &store.cache.join("manifest.json"),
                &store.cache.join("manifest-before-revisions.json"),
            )?;
        }
        let directory = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY | libc::O_CLOEXEC)
            .open(&store.cache)
            .map_err(io)?;
        let temp = stage_in(&store.cache)?;
        let mut file = File::create(&temp).map_err(io)?;
        file.write_all(
            &serde_json::to_vec_pretty(&store.manifest).map_err(|error| error.to_string())?,
        )
        .map_err(io)?;
        file.sync_all().map_err(io)?;
        Ok((temp, directory))
    })();
    let (temp, directory) = prepare.map_err(PublishError::Before)?;
    #[cfg(test)]
    if matches!(
        store.recycle_publish_fault,
        Some(PublishFault::BeforeRename)
    ) {
        store.recycle_publish_fault = None;
        return Err(PublishError::Before("EIO: 注入清单发布前失败".into()));
    }
    temp.persist(store.cache.join("manifest.json"))
        .map_err(|error| PublishError::Before(io(error.error)))?;
    let sync = (|| -> Result<(), String> {
        #[cfg(test)]
        if matches!(store.recycle_publish_fault, Some(PublishFault::AfterRename)) {
            store.recycle_publish_fault = None;
            return Err("注入清单发布后目录同步失败".into());
        }
        directory.sync_all().map_err(io)
    })();
    store.desktop.publish(&store.manifest);
    if let Err(error) = sync {
        store.stopping = true;
        return Err(PublishError::Published(format!(
            "EIO: 回收清单已发布但持久化待核实；保留当前状态并停止挂载，请重新加载：{error}"
        )));
    }
    Ok(())
}

fn commit_manifest(store: &mut Store, before: Manifest) -> Result<(), String> {
    if let Err(error) = validate_records(store) {
        store.manifest = before;
        return Err(error);
    }
    match publish_manifest(store) {
        Ok(()) => Ok(()),
        Err(PublishError::Before(error)) => {
            store.manifest = before;
            Err(error)
        }
        Err(PublishError::Published(error)) => Err(error),
    }
}

pub(super) fn accept(
    store: &Arc<Mutex<Store>>,
    source: &str,
    alias: &str,
) -> Result<RecycleId, String> {
    accept_many(store, &[(source.to_owned(), alias.to_owned())])
}

/// An explicitly selected file batch is one publication, never N partial accepts.
pub(super) fn accept_many(
    store: &Arc<Mutex<Store>>,
    selections: &[(String, String)],
) -> Result<RecycleId, String> {
    let mut s = lock(store)?;
    let owner = owner(&s)?;
    validate_records(&s)?;
    if s.stopping {
        return Err("EIO: 挂载已停止".into());
    }
    if selections.is_empty() {
        return Err("EINVAL: 回收选择为空".into());
    }
    let mut sources = BTreeSet::new();
    let mut aliases = BTreeSet::new();
    let mut selected = Vec::new();
    for (source, alias) in selections {
        s.check_automatic_mutation(source)?;
        s.check_automatic_mutation(alias)?;
        if !crate::model::is_desktop_trash_path(alias)
            || crate::model::is_desktop_trash_path(source)
            || source == alias
            || !sources.insert(source.clone())
            || !aliases.insert(alias.clone())
        {
            return Err("EINVAL: 回收源或别名无效".into());
        }
        let alias_guards = alias_parents(&s, alias)?;
        let source_guards = parents(&s, source, false)?;
        let parent = alias
            .rsplit_once('/')
            .map(|(parent, _)| parent)
            .ok_or("EINVAL: 回收别名没有父目录")?;
        if !s
            .inode(parent)
            .is_some_and(|ino| s.node(ino).is_ok_and(|node| node.is_dir))
        {
            return Err("ENOENT: 回收目录不存在".into());
        }
        if s.manifest
            .recycle_records
            .iter()
            .flat_map(|record| &record.items)
            .any(|item| item.alias == *alias)
            || s.inode(alias).is_some()
        {
            return Err("EEXIST: 回收别名已存在".into());
        }
        let ino = s.inode(source).ok_or("ENOENT: 回收源不存在")?;
        let node = s.node(ino)?.clone();
        if node.is_dir {
            return Err("ENOTSUP: 离线基础仅接受明确选择的文件".into());
        }
        if node.local_only && node.baseline.is_some() {
            return Err("EBUSY: 此源为被排除的远端路径，内容已保留".into());
        }
        if node.conflict
            || node.unbased
            || node.local_discard.is_some()
            || s.recycle_referenced(ino)
            || s.manifest.deletes.iter().any(|entry| entry.path == *source)
            || s.downloading.contains(&ino)
            || s.uploading.contains(&ino)
            || s.writable_handles.values().any(|writing| *writing == ino)
            || (!node.cached && s.open.get(&ino).copied().unwrap_or(0) > 0)
        {
            return Err("EBUSY: 回收源仍在使用或待核实，内容已保留".into());
        }
        if node
            .baseline
            .as_ref()
            .is_some_and(|expected| expected.path != *source || expected.is_dir)
            || (!node.cached && (node.dirty || node.baseline.is_none()))
        {
            return Err("ESTALE: 回收源没有完整的本地编辑对象或有效基准".into());
        }
        let object = node
            .cached
            .then(|| object_identity(&s, ino, node.size))
            .transpose()?;
        selected.push((node, alias.clone(), object, alias_guards, source_guards));
    }
    let id = RecycleId(crate::sync::client::uuid()?);
    let before = s.manifest.clone();
    let mut items = Vec::new();
    for (node, alias, object, alias_parents, source_parents) in selected {
        let alias_ino = s.insert(alias.clone(), false, None);
        let mut view = node.clone();
        view.ino = alias_ino;
        view.path = alias.clone();
        view.baseline = None;
        view.local_only = true;
        view.dirty = false;
        view.pinned = true;
        view.perm = 0o400;
        view.pending_time = None;
        s.manifest.nodes.insert(alias_ino, view);
        let content = if node.baseline.is_none() {
            RecycleContent::LocalOnly
        } else if node.dirty {
            RecycleContent::LocalEdit
        } else if node.cached {
            RecycleContent::Cached
        } else {
            RecycleContent::Placeholder
        };
        let phase = if node.baseline.is_none() {
            RecyclePhase::LocalRecycled
        } else {
            RecyclePhase::Queued
        };
        let source = s.manifest.nodes.get_mut(&node.ino).unwrap();
        source.deleted = true;
        source.dirty = false;
        items.push(RecycleItem {
            path: node.path,
            ino: node.ino,
            alias_ino,
            alias_parents,
            source_parents,
            edit_revision: node.edit_revision,
            revision: 1,
            expected: node.baseline,
            content,
            alias,
            object,
            phase,
            original_dirty: node.dirty,
            receipt: None,
            error: None,
        });
    }
    s.manifest.recycle_records.push(RecycleRecord {
        id: id.clone(),
        owner,
        revision: 1,
        items,
        created_at_ms: access_time(),
        next_attempt_ms: 0,
        local_entry_cleared: false,
    });
    commit_manifest(&mut s, before)?;
    let inos: Vec<_> = s
        .manifest
        .recycle_records
        .last()
        .unwrap()
        .items
        .iter()
        .map(|item| item.ino)
        .collect();
    for ino in inos {
        s.localize_preview_handles(ino);
    }
    Ok(id)
}

fn check_bindings(store: &Store, item: &RecycleItem) -> Result<(), String> {
    validate_parents(store, item, false)?;
    let source = store.node(item.ino)?;
    let alias = store.node(item.alias_ino)?;
    if source.path != item.path
        || source.edit_revision != item.edit_revision
        || source.baseline != item.expected
        || !source.deleted
        || alias.path != item.alias
        || alias.deleted
        || !alias.local_only
        || alias.is_dir
        || alias.edit_revision != item.edit_revision
        || alias.dirty
        || alias.size != source.size
        || alias.cached != item.object.is_some()
    {
        return Err("ESTALE: 回收源或别名绑定已变化，内容已保留".into());
    }
    if let Some(object) = &item.object {
        if object.ino != item.ino || object.size != source.size {
            return Err("ESTALE: 回收对象绑定不匹配".into());
        }
        check_object(store, object)?;
    }
    Ok(())
}

pub(super) fn undo(store: &Arc<Mutex<Store>>, id: &RecycleId) -> Result<(), String> {
    let mut s = lock(store)?;
    let owner = owner(&s)?;
    if s.stopping {
        return Err("EIO: 挂载已停止".into());
    }
    let index = s
        .manifest
        .recycle_records
        .iter()
        .position(|record| record.id == *id)
        .ok_or("ENOENT: 回收记录不存在")?;
    let record = s.manifest.recycle_records[index].clone();
    if record.owner != owner {
        return Err("ESTALE: 回收记录属于另一任务身份".into());
    }
    for item in &record.items {
        if !item.phase.can_undo() {
            return Err("EBUSY: 回收已开始发送或待核实，不能本地撤销".into());
        }
        if s.inode(&item.path).is_some() {
            return Err("EEXIST: 原路径已被新文件占用".into());
        }
        s.check_automatic_mutation(&item.path)?;
        validate_parents(&s, item, true)?;
        check_bindings(&s, item)?;
    }
    let before = s.manifest.clone();
    for item in &record.items {
        let source = s.manifest.nodes.get_mut(&item.ino).unwrap();
        source.deleted = false;
        source.dirty = item.original_dirty;
        s.manifest.nodes.get_mut(&item.alias_ino).unwrap().deleted = true;
    }
    let record = &mut s.manifest.recycle_records[index];
    record.revision += 1;
    for item in &mut record.items {
        item.phase = if item.phase == RecyclePhase::LocalRecycled {
            RecyclePhase::Restored
        } else {
            RecyclePhase::Cancelled
        };
        item.revision += 1;
    }
    commit_manifest(&mut s, before)?;
    Ok(())
}

/// Future sender claims serialize with undo and are durable before any I/O.
/// This is a state transition only; no sender is activated by this foundation.
#[cfg(test)]
pub(super) fn claim_send(store: &Arc<Mutex<Store>>, id: &RecycleId) -> Result<(), String> {
    let mut s = lock(store)?;
    if s.stopping {
        return Err("EIO: 挂载已停止".into());
    }
    let owner = owner(&s)?;
    let index = s
        .manifest
        .recycle_records
        .iter()
        .position(|record| record.id == *id)
        .ok_or("ENOENT: 回收记录不存在")?;
    let record = &s.manifest.recycle_records[index];
    if record.owner != owner
        || record
            .items
            .iter()
            .any(|item| item.phase != RecyclePhase::Queued)
    {
        return Err("EBUSY: 回收记录已改变".into());
    }
    for item in &record.items {
        check_bindings(&s, item)?;
    }
    let before = s.manifest.clone();
    let record = &mut s.manifest.recycle_records[index];
    record.revision += 1;
    for item in &mut record.items {
        item.phase = RecyclePhase::Sending;
        item.revision += 1;
    }
    commit_manifest(&mut s, before)?;
    Ok(())
}

fn valid_id(id: &RecycleId) -> bool {
    id.0.len() == 36
        && id.0.bytes().enumerate().all(|(offset, byte)| {
            if [8, 13, 18, 23].contains(&offset) {
                byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        })
}

fn valid_parent_guards(path: &str, guards: &[RecycleDirectory]) -> bool {
    let expected: Vec<_> = path
        .match_indices('/')
        .map(|(offset, _)| &path[..offset])
        .collect();
    guards.len() == expected.len()
        && guards
            .iter()
            .zip(expected)
            .all(|(guard, expected)| guard.path == expected && guard.ino >= 2)
}

pub(super) fn validate_records(store: &Store) -> Result<(), String> {
    let mut ids = BTreeSet::new();
    let mut identities = BTreeSet::new();
    let mut aliases = BTreeSet::new();
    for record in &store.manifest.recycle_records {
        validate_owner(store, &record.owner)?;
        if !valid_id(&record.id)
            || !ids.insert(&record.id.0)
            || record.items.is_empty()
            || record.revision == 0
        {
            return Err("ESTALE: 回收记录编号或任务绑定无效，清单已保留".into());
        }
        let mut paths = BTreeSet::new();
        for item in &record.items {
            let prefix = format!(".Trash-{}/files/", unsafe { libc::geteuid() });
            let leaf = item.alias.strip_prefix(&prefix);
            if !valid_relative(&item.path)
                || crate::model::is_desktop_trash_path(&item.path)
                || !leaf.is_some_and(|name| valid_relative(name) && !name.contains('/'))
                || !paths.insert(&item.path)
                || !aliases.insert(&item.alias)
                || item.ino < 2
                || item.alias_ino < 2
                || item.ino == item.alias_ino
                || !identities.insert(item.ino)
                || !identities.insert(item.alias_ino)
                || !valid_parent_guards(&item.path, &item.source_parents)
                || !valid_parent_guards(&item.alias, &item.alias_parents)
                || item.revision == 0
                || item
                    .expected
                    .as_ref()
                    .is_some_and(|expected| expected.path != item.path || expected.is_dir)
                || item.object.as_ref().is_some_and(|object| {
                    object.ino != item.ino
                        || object.object_inode == 0
                        || object.size > i64::MAX as u64
                        || !(0..1_000_000_000).contains(&object.ctime.1)
                })
                || (item.content == RecycleContent::Placeholder) != item.object.is_none()
                || !store.manifest.nodes.contains_key(&item.ino)
                || !store
                    .manifest
                    .nodes
                    .get(&item.alias_ino)
                    .is_some_and(|alias| alias.path == item.alias && !alias.is_dir)
            {
                return Err("ESTALE: 回收项路径、编号或对象映射无效，清单和内容已保留".into());
            }
            if item.phase.hides_source() {
                check_bindings(store, item)?;
            }
        }
    }
    Ok(())
}

pub(super) fn recover(store: &mut Store) -> Result<(), String> {
    validate_records(store)?;
    let before = store.manifest.clone();
    let mut changed = false;
    for record in &mut store.manifest.recycle_records {
        for item in &mut record.items {
            let phase = match item.phase {
                RecyclePhase::Sending => Some(RecyclePhase::Checking),
                RecyclePhase::RestoreSending => Some(RecyclePhase::RestoreChecking),
                _ => None,
            };
            if let Some(phase) = phase {
                item.phase = phase;
                item.revision += 1;
                record.revision += 1;
                changed = true;
            }
        }
    }
    if changed {
        commit_manifest(store, before)?;
    }
    Ok(())
}

impl Store {
    pub(super) fn recycle_object_ino(&self, ino: u64) -> u64 {
        self.manifest
            .recycle_records
            .iter()
            .flat_map(|record| &record.items)
            .find(|item| item.alias_ino == ino)
            .and_then(|item| item.object.as_ref())
            .map_or(ino, |object| object.ino)
    }
    /// Records retain references even after a terminal phase. Reclaiming them
    /// requires a separate proof that views, other records and old handles ended.
    pub(super) fn recycle_referenced(&self, ino: u64) -> bool {
        self.manifest
            .recycle_records
            .iter()
            .flat_map(|record| &record.items)
            .any(|item| {
                item.ino == ino
                    || item.alias_ino == ino
                    || item.object.as_ref().is_some_and(|object| object.ino == ino)
            })
    }
    pub(super) fn recycle_alias(&self, ino: u64) -> bool {
        self.manifest
            .recycle_records
            .iter()
            .flat_map(|record| &record.items)
            .any(|item| item.alias_ino == ino)
    }
    pub(super) fn open_recycle_object(&self, ino: u64) -> Result<Option<File>, String> {
        if self.recycle_referenced(ino) {
            validate_records(self)?;
        }
        let Some((record, item)) = self.manifest.recycle_records.iter().find_map(|record| {
            record
                .items
                .iter()
                .find(|item| {
                    item.alias_ino == ino
                        || (item.ino == ino && self.node(ino).is_ok_and(|node| node.deleted))
                })
                .map(|item| (record, item))
        }) else {
            return Ok(None);
        };
        validate_owner(self, &record.owner)?;
        validate_parents(self, item, false)?;
        if let Some(object) = &item.object {
            return verified_object(self, object).map(Some);
        }
        Err("ENODATA: 回收占位内容在本地不可用；尚无 NAS 回执，不能下载".into())
    }
    pub(super) fn check_recycle_read(&self, ino: u64) -> Result<(), String> {
        self.open_recycle_object(ino).map(|_| ())
    }
    pub(super) fn check_recycle_rename(&self, from: &str, to: &str) -> Result<(), String> {
        if self.stopping {
            return Err("EIO: 挂载已停止，回收清单待重新加载".into());
        }
        for node in self.manifest.nodes.values().filter(|node| {
            !node.deleted
                && (node.path == from
                    || node.path.starts_with(&(from.to_owned() + "/"))
                    || node.path == to
                    || node.path.starts_with(&(to.to_owned() + "/")))
        }) {
            self.check_recycle_mutation(node.ino)?;
        }
        Ok(())
    }
    pub(super) fn check_recycle_mutation(&self, ino: u64) -> Result<(), String> {
        if self.stopping {
            return Err("EIO: 挂载已停止，回收清单待重新加载".into());
        }
        if self.recycle_alias(ino) || (self.recycle_referenced(ino) && self.node(ino)?.deleted) {
            return Err("EROFS: 回收内容只读，原对象已保留".into());
        }
        Ok(())
    }
    /// H-15/M-16: attribute updates (chmod/setattr) additionally refuse the
    /// active alias_parents directories — changing their mode would disturb
    /// the recorded directory identity the undo relies on. Content writes
    /// under them (ordinary siblings) stay allowed.
    pub(super) fn check_recycle_attrs(&self, ino: u64) -> Result<(), String> {
        if self.stopping {
            return Err("EIO: 挂载已停止，回收清单待重新加载".into());
        }
        self.check_recycle_mutation(ino)?;
        if self.recycle_alias_parent(ino) {
            return Err("EROFS: 回收别名父目录身份受保护，属性修改已拒绝".into());
        }
        Ok(())
    }
    /// Whether `ino` is a parent directory of any active recycle alias: the
    /// trash root or the files directory that an active record's alias lives
    /// under. Historical (terminal-phase) records follow the retention
    /// policy instead of extending the protection.
    pub(super) fn recycle_alias_parent(&self, ino: u64) -> bool {
        let Some(path) = self.manifest.nodes.get(&ino).map(|n| n.path.as_str()) else { return false };
        let root = format!(".Trash-{}", unsafe { libc::geteuid() });
        let files = format!("{root}/files");
        if path != root && path != files {
            return false;
        }
        self.manifest.recycle_records.iter().any(|record| {
            record.items.iter().any(|item| item.alias.starts_with(&files))
        })
    }
    /// Only the captured remote version is hidden. A newer observation remains
    /// visible at the original path and turns the intent into a conflict.
    pub(super) fn recycle_observation(&mut self, path: &str, entry: &RemoteEntry) -> bool {
        let mut hidden = false;
        for record in &mut self.manifest.recycle_records {
            for item in &mut record.items {
                if item.path != path || !item.phase.hides_source() {
                    continue;
                }
                if item.expected.as_ref() == Some(entry) {
                    // Only the exact captured version hides the source.
                    hidden = true;
                } else if item.expected.is_some() && item.phase == RecyclePhase::Queued {
                    // H-15/R10: only a Queued intent with an expected turns
                    // Conflict on a different version, bumping the item and
                    // record revisions exactly once. Every other phase keeps
                    // its stage and revision: a repeated observation of the
                    // conflict state never increments again.
                    item.phase = RecyclePhase::Conflict;
                    item.error = Some("NAS 原路径出现不同版本；回收意图未发送".into());
                    item.revision += 1;
                    record.revision += 1;
                }
            }
        }
        hidden
    }
}
