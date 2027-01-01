//! Reclaim reproducible objects belonging to removed tasks. Recovery state is
//! retained; task records are re-read before writes and live cache locks win.
use crate::sync::remote::{valid_relative, RemoteEntry};
use serde_json::Value;
use std::{collections::BTreeSet, fs::{self, File, OpenOptions}, io::{Seek, SeekFrom}, os::unix::{ffi::OsStrExt, fs::{DirBuilderExt, MetadataExt, OpenOptionsExt}, io::AsRawFd}, path::Path, time::{Duration, SystemTime, UNIX_EPOCH}};

#[derive(Clone, Debug, Default)]
pub(crate) struct Summary {
    pub available: u64,
    pub protected: u64,
    pub freed: u64,
    pub files: u64,
    pub skipped_tasks: u64,
    pub errors: Vec<String>,
}

impl Summary {
    pub fn merge(&mut self, other: Self) {
        self.available = self.available.saturating_add(other.available);
        self.protected = self.protected.saturating_add(other.protected);
        self.freed = self.freed.saturating_add(other.freed);
        self.files += other.files;
        self.skipped_tasks += other.skipped_tasks;
        self.errors.extend(other.errors);
    }
}

fn directory(path: &Path) -> Result<(), String> {
    let meta = fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    if !meta.is_dir() || meta.file_type().is_symlink() || meta.uid() != unsafe { libc::geteuid() }
        || fs::canonicalize(path).map_err(|e| e.to_string())? != path {
        return Err("缓存目录身份无法确认，已保留数据".into());
    }
    Ok(())
}

fn regular(path: &Path, writable: bool) -> Result<File, String> {
    let file = OpenOptions::new().read(true).write(writable)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK).open(path).map_err(|e| e.to_string())?;
    let meta = file.metadata().map_err(|e| e.to_string())?;
    if !meta.is_file() || meta.uid() != unsafe { libc::geteuid() } || meta.nlink() != 1 {
        return Err("缓存文件身份无法确认，已保留数据".into());
    }
    Ok(file)
}

fn read_json(path: &Path) -> Result<(Value, fs::Metadata), String> {
    let mut file = regular(path, false)?;
    let metadata = file.metadata().map_err(|e| e.to_string())?;
    let value = serde_json::from_reader(&mut file).map_err(|e| e.to_string())?;
    Ok((value, metadata))
}

fn same_file(path: &Path, before: &fs::Metadata) -> bool {
    fs::symlink_metadata(path).is_ok_and(|m| m.is_file()
        && (m.dev(),m.ino(),m.len(),m.mtime(),m.mtime_nsec()) == (before.dev(),before.ino(),before.len(),before.mtime(),before.mtime_nsec()))
}

fn saved_tasks(config: &Path) -> Result<BTreeSet<u32>, String> {
    let path = config.join("tasks.json");
    if !path.exists() { return Err("任务清单无法读取，已停止清理".into()); }
    let (value, _) = read_json(&path)?;
    let tasks = value.get("tasks").and_then(Value::as_array).ok_or("任务清单无法确认，已停止清理")?;
    tasks.iter().map(|task| {
        let root = task.get("pc_path").and_then(Value::as_str).ok_or("任务目录无法确认")?;
        let root = Path::new(root);
        validate_task_root(config, root)?;
        task.get("id").and_then(Value::as_u64).and_then(|n| u32::try_from(n).ok()).filter(|n| *n > 0).ok_or("任务编号无法确认".into())
    }).collect()
}

pub(crate) fn validate_task_root(config: &Path, root: &Path) -> Result<(), String> {
    if !root.is_absolute() || root.components().any(|c| matches!(c, std::path::Component::ParentDir)) {
        return Err("同步目录无法确认，已停止清理".into());
    }
    let name = root.file_name().ok_or("同步目录无法确认")?;
    let parent = root.parent().and_then(crate::desktop_places::resolved_path).ok_or("同步目录无法确认")?;
    let root = parent.join(name);
    if root.starts_with(config) || config.starts_with(root) { return Err("配置与同步目录重叠，已停止清理".into()); }
    Ok(())
}

fn task_id(path: &Path) -> Option<u32> {
    let text = path.file_name()?.to_str()?.strip_prefix("task-")?;
    let n: u32 = text.parse().ok()?;
    (n > 0 && text == n.to_string()).then_some(n)
}

fn cache_lock(cache: &Path) -> Result<File, String> {
    let file = regular(&cache.join("lock"), true)?;
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err("缓存正在使用，已跳过".into());
    }
    Ok(file)
}

fn mount_inside(data: &str, cache: &Path) -> bool {
    data.lines().filter_map(|line| line.split_whitespace().nth(4)).any(|field| {
        let field = field.replace("\\040", " ").replace("\\011", "\t").replace("\\012", "\n").replace("\\134", "\\");
        Path::new(&field).starts_with(cache)
    })
}

fn pending(manifest: &Value) -> bool {
    ["renames", "deletes", "local_deletes", "completed_receipts", "recycle_records"].iter().any(|key| {
        manifest.get(key).is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty()))
    }) || ["migration_backup", "export_backup"].iter().any(|key| manifest.get(key).is_some_and(|v| !v.is_null()))
}

fn baseline(node: &Value, ino: u64, blocked: bool) -> Option<RemoteEntry> {
    if blocked || node.get("ino")?.as_u64()? != ino || node.get("cached")?.as_bool()? != true
        || node.get("is_dir")?.as_bool()? != false { return None; }
    for flag in ["pinned", "dirty", "deleted", "conflict", "unbased", "local_only"] {
        if node.get(flag).and_then(Value::as_bool) != Some(false) { return None; }
    }
    if node.get("pending_time").is_some_and(|v| !v.is_null()) { return None; }
    let entry: RemoteEntry = serde_json::from_value(node.get("baseline")?.clone()).ok()?;
    let path = node.get("path")?.as_str()?;
    (!entry.is_dir && valid_relative(path) && entry.path == path && !entry.fingerprint.is_empty()
        && node.get("size")?.as_u64()? == entry.size).then_some(entry)
}

pub(crate) fn clean(config: &Path, additional_tasks: &[u32], minimum_age: Duration, inspect: bool) -> Result<Summary, String> {
    clean_with_hook(config, additional_tasks, minimum_age, inspect, |_| {})
}

fn rename_new(from: &Path, to: &Path) -> Result<(), String> {
    let from = std::ffi::CString::new(from.as_os_str().as_bytes()).map_err(|e| e.to_string())?;
    let to = std::ffi::CString::new(to.as_os_str().as_bytes()).map_err(|e| e.to_string())?;
    if unsafe { libc::renameat2(libc::AT_FDCWD, from.as_ptr(), libc::AT_FDCWD, to.as_ptr(), libc::RENAME_NOREPLACE) } != 0 {
        return Err(std::io::Error::last_os_error().to_string());
    }
    Ok(())
}

fn retain_changed(manifest: &mut Value, record: &Path, object: &Path, retired: &Path, name: &str, summary: &mut Summary, before: &fs::Metadata) -> String {
    // Never overwrite a new object. Keep the recovery inode even if publishing
    // the protected state fails; later downloads cannot overwrite this copy.
    summary.available = summary.available.saturating_sub(before.len());
    summary.protected = summary.protected.saturating_add(fs::symlink_metadata(retired).map_or(before.len(), |meta| meta.len()));
    let _ = fs::hard_link(retired, object);
    if let Some(node) = manifest["nodes"].get_mut(name) {
        node["cached"] = Value::Bool(true);
        node["dirty"] = Value::Bool(true);
        if let Ok(meta) = fs::symlink_metadata(object) { if meta.is_file() { node["size"] = Value::from(meta.len()); } }
    }
    if let Ok(bytes) = serde_json::to_vec(manifest) { let _ = crate::sync::runner::atomic_write(record, &bytes); }
    format!("缓存清理未能完成，文件已保留在恢复目录：{}", retired.display())
}

fn clean_with_hook(config: &Path, additional_tasks: &[u32], minimum_age: Duration, inspect: bool,
    mut after_commit: impl FnMut(&Path)) -> Result<Summary, String> {
    if !config.is_absolute() { return Err("配置目录必须为绝对路径".into()); }
    directory(config)?;
    let mut known = saved_tasks(config)?;
    known.extend(additional_tasks);
    let tasks_dir = config.join("tasks");
    if !tasks_dir.exists() { return Ok(Summary::default()); }
    directory(&tasks_dir)?;
    let mountinfo = fs::read_to_string("/proc/self/mountinfo").map_err(|e| e.to_string())?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    let mut summary = Summary::default();
    for dir in fs::read_dir(&tasks_dir).map_err(|e| e.to_string())? {
        let dir = dir.map_err(|e| e.to_string())?.path();
        let Some(id) = task_id(&dir) else { continue; };
        if known.contains(&id) { continue; }
        let result = (|| -> Result<(), String> {
            directory(&dir)?;
            let cache = dir.join("cache");
            if !cache.exists() { return Ok(()); }
            directory(&cache)?;
            if mount_inside(&mountinfo, &cache) { return Err("缓存目录包含挂载，已跳过".into()); }
            let _lock = cache_lock(&cache)?;
            let path = cache.join("manifest.json");
            let (mut manifest, mut identity) = read_json(&path)?;
            if manifest.get("recycle_schema").is_some_and(|schema| schema.as_u64() != Some(crate::sync::recycle::schema_version() as u64)) { return Err("回收格式未知，已保留数据".into()); }
            if manifest.get("format").and_then(Value::as_u64) != Some(1) { return Err("缓存格式未知，已保留数据".into()); }
            let root = manifest.get("mountpoint").and_then(Value::as_str).ok_or("缓存挂载路径未知")?;
            if crate::sync::demand::has_fnsync_mount(&mountinfo, Path::new(root)) { return Err("缓存仍在挂载，已跳过".into()); }
            let objects = cache.join("objects");
            directory(&objects)?;
            let blocked = pending(&manifest) || manifest.get("name_issues").and_then(Value::as_object).is_some_and(|m| !m.is_empty())
                || manifest.get("ambiguous_names").and_then(Value::as_object).is_some_and(|m| !m.is_empty());
            for item in fs::read_dir(&objects).map_err(|e| e.to_string())? {
                let item = item.map_err(|e| e.to_string())?.path();
                let name = item.file_name().and_then(|n| n.to_str()).unwrap_or("").to_string();
                let meta = fs::symlink_metadata(&item).map_err(|e| e.to_string())?;
                let ino = name.parse::<u64>().ok().filter(|n| name == n.to_string());
                let node = manifest.get("nodes").and_then(Value::as_object).and_then(|m| m.get(&name));
                let entry = ino.and_then(|ino| node.and_then(|node| baseline(node, ino, blocked)));
                let age_time = node.and_then(|n| n.get("last_access")).and_then(Value::as_u64).unwrap_or(0).max(meta.mtime().max(0) as u64);
                let young = minimum_age != Duration::ZERO && now.saturating_sub(age_time) < minimum_age.as_secs();
                if !meta.is_file() || entry.is_none() || young {
                    summary.protected = summary.protected.saturating_add(meta.len()); continue;
                }
                let entry = entry.unwrap();
                let mut file = regular(&item, false)?;
                let before = file.metadata().map_err(|e| e.to_string())?;
                if before.len() != entry.size || !entry.matches_reader(&mut file, None)? || !same_file(&item, &before) {
                    summary.protected = summary.protected.saturating_add(before.len()); continue;
                }
                summary.available = summary.available.saturating_add(before.len());
                if inspect { continue; }
                // A failed task save cannot make a current task an orphan.
                if saved_tasks(config)?.contains(&id) || !same_file(&path, &identity) { return Err("任务或缓存清单已变化，已停止清理".into()); }
                let recovery = cache.join("recovery");
                match fs::DirBuilder::new().mode(0o700).create(&recovery) {
                    Ok(()) => {}, Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}, Err(e) => return Err(e.to_string()),
                }
                directory(&recovery)?;
                let guard = tempfile::Builder::new().prefix(&format!("cache-cleanup-{name}-")).tempfile_in(&recovery).map_err(|e| e.to_string())?;
                let (guard_file, retired) = guard.keep().map_err(|e| e.error.to_string())?;
                if !same_file(&retired, &guard_file.metadata().map_err(|e| e.to_string())?) { return Err("恢复目录对象已变化".into()); }
                fs::remove_file(&retired).map_err(|e| e.to_string())?;
                rename_new(&item, &retired)?;
                if !same_file(&retired, &before) { return Err(retain_changed(&mut manifest, &path, &item, &retired, &name, &mut summary, &before)); }
                if File::open(&objects).and_then(|f| f.sync_all()).and_then(|_| File::open(&recovery)?.sync_all()).is_err() {
                    return Err(retain_changed(&mut manifest, &path, &item, &retired, &name, &mut summary, &before));
                }
                let node = manifest["nodes"].get_mut(&name).ok_or("缓存节点已变化")?;
                node["cached"] = Value::Bool(false);
                if crate::sync::runner::atomic_write(&path, &serde_json::to_vec(&manifest).map_err(|e| e.to_string())?).is_err() {
                    return Err(retain_changed(&mut manifest, &path, &item, &retired, &name, &mut summary, &before));
                }
                identity = regular(&path, false)?.metadata().map_err(|e| e.to_string())?;
                after_commit(&retired);
                file.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
                let source_absent = matches!(fs::symlink_metadata(&item), Err(error) if error.kind() == std::io::ErrorKind::NotFound);
                if !source_absent || !same_file(&retired, &before) || !entry.matches_reader(&mut file, None)? {
                    return Err(retain_changed(&mut manifest, &path, &item, &retired, &name, &mut summary, &before));
                }
                if fs::remove_file(&retired).is_err() { return Err(retain_changed(&mut manifest, &path, &item, &retired, &name, &mut summary, &before)); }
                File::open(&recovery).and_then(|f| f.sync_all()).map_err(|e| e.to_string())?;
                summary.freed = summary.freed.saturating_add(before.len());
                summary.files += 1;
            }
            Ok(())
        })();
        if let Err(error) = result { summary.skipped_tasks += 1; summary.errors.push(error); }
    }
    Ok(summary)
}

pub(crate) fn compact_logs(config: &Path) -> Result<u64, String> {
    directory(config)?;
    let path = config.join("logs.sqlite3");
    if !path.exists() { return Ok(0); }
    let before = regular(&path, false)?.metadata().map_err(|e| e.to_string())?.len();
    // H-18: the compaction shares the in-process write mutex with the log
    // archive writes; a caller that cannot take it defers instead of
    // blocking the main thread.
    let guard = crate::ui::log_archive::try_write_lock()?;
    let db = rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE).map_err(|e| e.to_string())?;
    db.busy_timeout(Duration::from_millis(250)).map_err(|e| e.to_string())?;
    db.execute_batch("VACUUM").map_err(|e| e.to_string())?;
    drop(guard);
    Ok(before.saturating_sub(regular(&path, false)?.metadata().map_err(|e| e.to_string())?.len()))
}

#[cfg(test)]
mod tests;
