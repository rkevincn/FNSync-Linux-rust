//! Owned directory links inside the aggregation hub.
//!
//! Every rule here exists to keep the hub, the links and the cleanup from
//! touching anything this feature did not create in this session's record.

use super::{Alias, LinkRecord, Paths, PlaceTask, Record};
use std::fs;
use std::os::unix::{fs::{MetadataExt, OpenOptionsExt, PermissionsExt}, ffi::OsStrExt};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

/// Longest entry name the filesystems FNSync targets reliably accept.
const MAX_NAME: usize = 255;
/// Bound kept under a single component before suffixes are added.
const MAX_BASE: usize = 200;
/// Upper bound for the conflicting-name suffix search.
const MAX_SUFFIX: u32 = 512;

/// Reject anything that is not exactly one ordinary path component.
pub(crate) fn single_component(name: &str) -> Option<&str> {
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\0') {
        return None;
    }
    Some(name)
}

fn sanitize_base(name: &str) -> String {
    // Slash, backslash and control characters would either leave the hub or
    // break the GTK line format; leading dots would hide or escape the entry.
    let mut out = String::with_capacity(name.len());
    for c in name.trim().chars() {
        out.push(match c {
            '/' | '\\' => '_',
            c if c.is_control() => '_',
            c => c,
        });
    }
    let trimmed = out.trim_start_matches('.').trim();
    if trimmed.is_empty() {
        return String::new();
    }
    // Never split a UTF-8 sequence: char boundaries decide the cut.
    if trimmed.len() > MAX_BASE {
        let end = (0..=MAX_BASE).rev().find(|i| trimmed.is_char_boundary(*i)).unwrap_or(0);
        return trimmed[..end].trim_end().to_string();
    }
    trimmed.to_string()
}

/// `资料 (7)`, `资料 (7-2)`, ... Each candidate stays a single component and
/// never starts with a dot.
pub(crate) fn entry_name(name: &str, id: u32, nth: u32) -> String {
    let base = sanitize_base(name);
    let base = if base.is_empty() { "FNSync".to_string() } else { base };
    let suffix = if nth <= 1 {
        format!(" ({id})")
    } else {
        format!(" ({id}-{nth})")
    };
    let mut out = base;
    // Leave room for an escalating suffix so the 255-byte component bound
    // holds for every nth.
    let budget = MAX_NAME.saturating_sub(suffix.len() + 12);
    if out.len() > budget {
        let end = (0..=budget).rev().find(|i| out.is_char_boundary(*i)).unwrap_or(0);
        out.truncate(end);
        out = out.trim_end().to_string();
    }
    if out.is_empty() {
        out = "FNSync".to_string();
    }
    format!("{out}{suffix}")
}

/// Why a target may be refused before any write happens.
pub(crate) fn target_problem(hub: &Path, root: &Path) -> Option<&'static str> {
    if !root.is_absolute() || !hub.is_absolute() {
        return Some("同步目录必须是绝对路径");
    }
    if root == Path::new("/") {
        return Some("拒绝把根目录作为同步入口");
    }
    if root == hub || root.starts_with(hub) || hub.starts_with(root) {
        return Some("汇总目录与同步目录重叠");
    }
    None
}

/// The writable plan for one round.
#[derive(Debug, Default)]
pub(crate) struct Plan {
    pub create: Vec<(u32, String, PathBuf)>,
    pub drop: Vec<LinkRecord>,
    pub conflicts: Vec<u32>,
}

pub(crate) fn prepare_tasks(paths: &Paths, tasks: &[PlaceTask]) -> Result<Vec<PlaceTask>, String> {
    let hub = super::resolved_path(&paths.hub).ok_or("无法验证汇总目录")?;
    let state = super::resolved_path(&paths.state).ok_or("无法验证状态文件位置")?;
    let bookmarks = super::resolved_path(&paths.bookmarks).ok_or("无法验证书签位置")?;
    let mut prepared = Vec::<PlaceTask>::new();
    for task in tasks {
        if task.id == 0 || prepared.iter().any(|t| t.id == task.id) { return Err("重复或无效任务号".into()); }
        let root = normalized_root(&task.pc_path).ok_or("无法验证同步目录")?;
        if target_problem(&hub, &root).is_some() || state.starts_with(&root) || bookmarks.starts_with(&root)
            || prepared.iter().any(|t| root.starts_with(&t.pc_path) || t.pc_path.starts_with(&root)) {
            return Err("桌面入口与同步目录重叠".into());
        }
        let mut next = task.clone(); next.pc_path = root; prepared.push(next);
    }
    let cache = paths.state.parent().ok_or("状态文件没有父目录")?.join("tasks");
    let cache = super::resolved_path(&cache).ok_or("无法验证缓存目录")?;
    if hub.starts_with(&cache) || cache.starts_with(&hub) { return Err("汇总目录与缓存重叠".into()); }
    Ok(prepared)
}

pub(crate) fn state_in_task(paths: &Paths, tasks: &[PlaceTask]) -> bool {
    let Some(state) = super::resolved_path(&paths.state) else { return true; };
    tasks.iter().any(|task| normalized_root(&task.pc_path).is_none_or(|root| state.starts_with(root)))
}

fn normalized_root(path: &Path) -> Option<PathBuf> {
    if !path.is_absolute() || path.components().any(|c| matches!(c, std::path::Component::ParentDir)) { return None; }
    Some(super::resolved_path(path.parent()?)?.join(path.file_name()?))
}

fn candidate_taken(hub: &Path, name: &str, used: &std::collections::HashSet<String>) -> bool {
    used.contains(name) || fs::symlink_metadata(hub.join(name)).is_ok()
}

/// Decide names for every task without touching the disk.
pub(crate) fn plan(record: &Record, tasks: &[PlaceTask], hub: &Path) -> Plan {
    let mut plan = Plan::default();
    let mut sorted: Vec<&PlaceTask> = tasks.iter().collect();
    sorted.sort_by_key(|task| task.id);
    let mut seen_ids = std::collections::HashSet::new();
    let mut used_names: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut seen_roots: std::collections::HashSet<PathBuf> = std::collections::HashSet::new();
    let mut kept: Vec<(u32, String, PathBuf)> = Vec::new();
    for task in sorted {
        if !seen_ids.insert(task.id) {
            plan.conflicts.push(task.id);
            continue;
        }
        if let Some(previous) = record.links.iter().find(|l| l.id == task.id) {
            if previous.target != task.pc_path {
                plan.drop.push(previous.clone());
            }
        }
        if target_problem(hub, &task.pc_path).is_some() || !seen_roots.insert(task.pc_path.clone()) {
            // Conflicting or unsafe roots never get a desktop entry. An
            // existing link for this task is dropped, never retargeted.
            if let Some(previous) = record.links.iter().find(|l| l.id == task.id) {
                if !plan.drop.iter().any(|d| d.id == task.id) {
                    plan.drop.push(previous.clone());
                }
            }
            plan.conflicts.push(task.id);
            continue;
        }
        // A previous assignment is kept verbatim, so deleting a neighbour or
        // reordering tasks never renumbers another entry - even after a
        // restart, where a live link cannot be re-identified from merely its
        // name and target. Only a name that is still in use by another kept
        // task needs a replacement.
        if let Some(previous) = record.links.iter().find(|l| l.id == task.id) {
            if previous.target == task.pc_path
                && single_component(&previous.name).is_some()
                && !used_names.contains(&previous.name)
                && (1..=MAX_SUFFIX).any(|n| previous.name == entry_name(&task.name, task.id, n))
                && link_matches(&hub.join(&previous.name), previous.dev, previous.ino, &previous.target).unwrap_or(false)
            {
                used_names.insert(previous.name.clone());
                kept.push((task.id, previous.name.clone(), task.pc_path.clone()));
                continue;
            }
        }
        let mut nth = 1;
        loop {
            let candidate = entry_name(&task.name, task.id, nth);
            let reusable = record.links.iter().any(|l| l.id == task.id && l.name == candidate
                && link_matches(&hub.join(&l.name), l.dev, l.ino, &l.target).unwrap_or(false));
            if !used_names.contains(&candidate) && (reusable || !candidate_taken(hub, &candidate, &used_names)) {
                used_names.insert(candidate.clone());
                kept.push((task.id, candidate, task.pc_path.clone()));
                break;
            }
            nth += 1;
            if nth > MAX_SUFFIX {
                plan.conflicts.push(task.id);
                break;
            }
        }
    }
    for (id, name, target) in kept {
        let unchanged = record.links.iter().any(|l| l.id == id && l.name == name && l.target == target
            && link_matches(&hub.join(&l.name), l.dev, l.ino, &l.target).unwrap_or(false));
        if !unchanged {
            plan.create.push((id, name, target));
        }
    }
    plan
}

/// Validate the hub itself: a real directory owned by this user, or nothing.
pub(crate) fn ensure_hub(paths: &Paths, record: &mut Record) -> Result<(), String> {
    super::validate_parent(&paths.hub)?;
    if let Some(root) = record.hub.as_ref() {
        if root != &paths.hub {
            // The path formula changed (different home/XDG). Keep the old
            // objects and refuse to operate on an unproven location.
            return Err("汇总目录位置已变化，保留原入口并停止写入".into());
        }
    }
    let meta = match fs::symlink_metadata(&paths.hub) {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if record.hub.is_some() { return Err("汇总目录已消失，拒绝重新认领".into()); }
            let parent = paths.hub.parent().ok_or("汇总目录没有上级目录")?;
            fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            fs::create_dir(&paths.hub).map_err(|e| e.to_string())?;
            fs::set_permissions(&paths.hub, fs::Permissions::from_mode(0o700))
                .map_err(|e| e.to_string())?;
            record.hub_created = true;
            fs::symlink_metadata(&paths.hub).map_err(|e| e.to_string())?
        }
        Err(error) => return Err(error.to_string()),
    };
    if !meta.is_dir() || meta.file_type().is_symlink() {
        return Err("汇总目录不是普通目录".into());
    }
    if meta.uid() != unsafe { libc::geteuid() } {
        return Err("汇总目录不属于当前用户".into());
    }
    if record.hub.as_ref() == Some(&paths.hub) && (record.hub_dev, record.hub_ino) != (meta.dev(), meta.ino()) {
        return Err("汇总目录身份已变化".into());
    }
    Ok(())
}

/// Verify the hub and store the filesystem identity the record keeps.
pub(crate) fn adopt_hub(paths: &Paths, record: &mut Record) -> Result<(), String> {
    ensure_hub(paths, record)?;
    if !paths.hub.is_absolute() {
        return Err("汇总目录不是绝对路径".into());
    }
    let meta = fs::symlink_metadata(&paths.hub).map_err(|e| e.to_string())?;
    if !meta.is_dir() || meta.file_type().is_symlink() {
        return Err("汇总目录不是目录".into());
    }
    if meta.uid() != unsafe { libc::geteuid() } {
        return Err("汇总目录不属于当前用户".into());
    }
    record.hub = Some(paths.hub.clone());
    record.hub_dev = meta.dev();
    record.hub_ino = meta.ino();
    Ok(())
}

fn link_matches(link: &Path, dev: u64, ino: u64, root: &Path) -> std::io::Result<bool> {
    let meta = fs::symlink_metadata(link)?;
    if !meta.file_type().is_symlink() || (meta.dev(), meta.ino()) != (dev, ino) {
        return Ok(false);
    }
    Ok(fs::read_link(link)?.as_os_str() == root.as_os_str())
}

impl Alias {
    /// True only while the link is still the one this session created.
    pub(crate) fn still_owned(&self) -> bool {
        if !self.link.is_absolute() {
            return false;
        }
        let Some(hub) = self.link.parent() else {
            return false;
        };
        let Ok(meta) = fs::symlink_metadata(hub) else {
            return false;
        };
        if !meta.is_dir() || (meta.dev(), meta.ino()) != (self.hub_dev, self.hub_ino) {
            return false;
        }
        link_matches(&self.link, self.dev, self.ino, &self.root).unwrap_or(false)
    }
}

fn same_object(meta: &fs::Metadata, dev: u64, ino: u64) -> bool {
    meta.dev() == dev && meta.ino() == ino
}

/// Remove one verified link under a checked hub handle.
pub(crate) fn remove_link(record: &Record, link: &LinkRecord) -> Result<bool, String> {
    let Some(hub) = record.hub.as_ref() else {
        return Ok(false);
    };
    if single_component(&link.name).is_none() {
        return Err("入口名不是单一文件名".into());
    }
    super::validate_parent(hub)?;
    let directory = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(hub)
        .map_err(|e| e.to_string())?;
    let meta = directory.metadata().map_err(|e| e.to_string())?;
    if !same_object(&meta, record.hub_dev, record.hub_ino) {
        return Err("汇总目录身份已变化".into());
    }
    // O_PATH | O_NOFOLLOW inspects the entry itself, never its target.
    let name = std::ffi::CString::new(link.name.as_bytes()).map_err(|e| e.to_string())?;
    let fd = directory.as_raw_fd();
    for _ in 0..2 {
        let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
        if unsafe { libc::fstatat(fd, name.as_ptr(), st.as_mut_ptr(), libc::AT_SYMLINK_NOFOLLOW) } != 0 {
            let e = std::io::Error::last_os_error();
            return if e.kind() == std::io::ErrorKind::NotFound { Ok(true) } else { Err(e.to_string()) };
        }
        let st = unsafe { st.assume_init() };
        if st.st_mode & libc::S_IFMT != libc::S_IFLNK || (st.st_dev, st.st_ino) != (link.dev, link.ino) { return Ok(false); }
        let mut target = vec![0u8; link.target.as_os_str().as_bytes().len() + 1];
        let n = unsafe { libc::readlinkat(fd, name.as_ptr(), target.as_mut_ptr().cast(), target.len()) };
        if n < 0 { return Err(std::io::Error::last_os_error().to_string()); }
        target.truncate(n as usize);
        if target != link.target.as_os_str().as_bytes() { return Ok(false); }
    }
    if unsafe { libc::unlinkat(fd, name.as_ptr(), 0) } == 0 { Ok(true) }
    else { Err(std::io::Error::last_os_error().to_string()) }
}

/// Create the planned links and record their identity.
pub(crate) fn apply(record: &mut Record, plan: Plan) -> Result<(), String> {
    let Some(hub) = record.hub.clone() else {
        return Err("没有汇总目录".into());
    };
    for old in plan.drop {
        remove_link(record, &old)?;
        record.links.retain(|l| !(l.id == old.id && l.name == old.name));
    }
    super::validate_parent(&hub)?;
    let directory = fs::OpenOptions::new().read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW).open(&hub).map_err(|e| e.to_string())?;
    let meta = directory.metadata().map_err(|e| e.to_string())?;
    if !same_object(&meta, record.hub_dev, record.hub_ino) { return Err("汇总目录身份已变化".into()); }
    let fd = directory.as_raw_fd();
    for (id, name, target) in plan.create {
        if let Some(previous) = record.links.iter().find(|l| l.id == id).cloned() {
            // The entry name or target changed: drop the old link only if it
            // is still ours, then allocate the new one.
            remove_link(record, &previous)?;
            record.links.retain(|l| !(l.id == previous.id && l.name == previous.name));
        }
        let component = single_component(&name).ok_or("入口名不是单一文件名")?;
        let cname = std::ffi::CString::new(component).map_err(|e| e.to_string())?;
        let ctarget = std::ffi::CString::new(target.as_os_str().as_bytes()).map_err(|e| e.to_string())?;
        super::validate_parent(&hub)?;
        if !hub_ready(record) { return Err("汇总目录身份已变化".into()); }
        if unsafe { libc::symlinkat(ctarget.as_ptr(), fd, cname.as_ptr()) } != 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::AlreadyExists {
                // Something else took the name between planning and now:
                // keep it and let the next round pick another suffix.
                continue;
            }
            return Err(error.to_string());
        }
        let mut meta = std::mem::MaybeUninit::<libc::stat>::uninit();
        if unsafe { libc::fstatat(fd, cname.as_ptr(), meta.as_mut_ptr(), libc::AT_SYMLINK_NOFOLLOW) } != 0 {
            return Err(std::io::Error::last_os_error().to_string());
        }
        let meta = unsafe { meta.assume_init() };
        if meta.st_mode & libc::S_IFMT != libc::S_IFLNK { return Err("新入口已被替换".into()); }
        let mut actual = vec![0u8; target.as_os_str().as_bytes().len() + 1];
        let n = unsafe { libc::readlinkat(fd, cname.as_ptr(), actual.as_mut_ptr().cast(), actual.len()) };
        if n < 0 || actual[..n as usize] != *target.as_os_str().as_bytes() { return Err("新入口目标已变化".into()); }
        record.links.push(LinkRecord {
            id,
            name,
            target,
            dev: meta.st_dev,
            ino: meta.st_ino,
        });
    }
    record.links.sort_by_key(|l| l.id);
    Ok(())
}

/// True when the hub is present and still the directory recorded earlier.
pub(crate) fn hub_ready(record: &Record) -> bool {
    let Some(hub) = record.hub.as_ref() else {
        return false;
    };
    if super::validate_parent(hub).is_err() { return false; }
    match fs::symlink_metadata(hub) {
        Ok(meta) => meta.is_dir() && same_object(&meta, record.hub_dev, record.hub_ino),
        Err(_) => false,
    }
}

/// Build the aliases handed to the IPC layer. Only links that still match a
/// live task and are provably ours are published.
pub(crate) fn aliases(record: &Record, tasks: &[PlaceTask]) -> Vec<Alias> {
    if !record.enabled {
        return Vec::new();
    }
    let Some(hub) = record.hub.as_ref() else {
        return Vec::new();
    };
    if !hub_ready(record) {
        return Vec::new();
    }
    let mut out = Vec::new();
    for link in &record.links {
        if !tasks.iter().any(|task| task.id == link.id && task.pc_path == link.target) {
            continue;
        }
        if single_component(&link.name).is_none() {
            continue;
        }
        let path = hub.join(&link.name);
        if link_matches(&path, link.dev, link.ino, &link.target).unwrap_or(false) {
            out.push(Alias {
                id: link.id,
                link: path,
                root: link.target.clone(),
                dev: link.dev,
                ino: link.ino,
                hub_dev: record.hub_dev,
                hub_ino: record.hub_ino,
            });
        }
    }
    out
}

/// Remove the owned hub when it is empty and no bookmark still points there.
pub(crate) fn remove_empty_hub(record: &mut Record, bookmarks_reference: bool) -> Result<(), String> {
    if bookmarks_reference {
        return Ok(());
    }
    let Some(hub) = record.hub.clone() else {
        return Ok(());
    };
    super::validate_parent(&hub)?;
    if !record.hub_created {
        return Ok(());
    }
    let meta = match fs::symlink_metadata(&hub) {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            record.hub = None;
            record.hub_created = false;
            record.hub_dev = 0;
            record.hub_ino = 0;
            return Ok(());
        }
        Err(error) => return Err(error.to_string()),
    };
    if !meta.is_dir() || !same_object(&meta, record.hub_dev, record.hub_ino) {
        return Ok(());
    }
    match fs::remove_dir(&hub) {
        Ok(()) => {
            record.hub = None;
            record.hub_created = false;
            record.hub_dev = 0;
            record.hub_ino = 0;
            Ok(())
        }
        // Non-empty: somebody put files there. Leave it alone.
        Err(error) if error.kind() == std::io::ErrorKind::DirectoryNotEmpty => Ok(()),
        Err(error) => Err(error.to_string()),
    }
}

#[cfg(test)]
pub(crate) fn existing_ancestor(path: &Path) -> Option<PathBuf> {
    let mut current = path.parent();
    while let Some(candidate) = current {
        if candidate.exists() {
            return Some(candidate.to_path_buf());
        }
        current = candidate.parent();
    }
    None
}
