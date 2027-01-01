//! Recover ordinary files without weakening full-content checks of old handles.
use super::*;
use std::os::unix::fs::OpenOptionsExt;
use tempfile::TempPath;

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub(crate) struct LocalIoStats {
    pub hash_files: u64,
    pub read_bytes: u64,
    pub cache_hash_files: u64,
    /// Import entries skipped because an external file sat at an active
    /// recycle alias path (M-16/C-7): kept in place and reported.
    pub conflict_reports: u64,
}

fn same_file(a: &fs::Metadata, b: &fs::Metadata) -> bool {
    a.is_file()
        && b.is_file()
        && a.dev() == b.dev()
        && a.ino() == b.ino()
        && a.len() == b.len()
        && a.mtime() == b.mtime()
        && a.mtime_nsec() == b.mtime_nsec()
        && a.ctime() == b.ctime()
        && a.ctime_nsec() == b.ctime_nsec()
}
fn open_source(
    path: &Path,
    expected: Option<&fs::Metadata>,
) -> Result<(File, fs::Metadata), String> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(io)?;
    let before = file.metadata().map_err(io)?;
    if !before.is_file() || expected.is_some_and(|meta| !same_file(meta, &before)) {
        return Err("迁移期间源文件被修改或替换，原文件已保留".into());
    }
    Ok((file, before))
}
fn validate_source(file: &File, path: &Path, before: &fs::Metadata) -> Result<(), String> {
    if !same_file(before, &file.metadata().map_err(io)?)
        || !same_file(before, &fs::symlink_metadata(path).map_err(io)?)
    {
        return Err("迁移期间源文件被修改或替换，原文件已保留".into());
    }
    Ok(())
}
fn read_hashed(
    file: &mut File,
    mut destination: Option<&mut File>,
    stats: &mut LocalIoStats,
) -> Result<String, String> {
    let mut context = ring::digest::Context::new(&ring::digest::SHA256);
    let mut bytes = [0; 64 * 1024];
    stats.hash_files += 1;
    loop {
        crate::traffic::checkpoint().map_err(|e| e.to_string())?;
        let n = file.read(&mut bytes).map_err(io)?;
        if n == 0 {
            break;
        }
        context.update(&bytes[..n]);
        stats.read_bytes += n as u64;
        if let Some(out) = destination.as_mut() {
            out.write_all(&bytes[..n]).map_err(io)?;
        }
    }
    Ok(context
        .finish()
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}
fn hash_source(
    path: &Path,
    expected: Option<&fs::Metadata>,
    stats: &mut LocalIoStats,
) -> Result<(String, fs::Metadata), String> {
    let (mut file, before) = open_source(path, expected)?;
    let hash = read_hashed(&mut file, None, stats)?;
    validate_source(&file, path, &before)?;
    Ok((hash, before))
}
fn copy_hashed(
    dir: &Path,
    path: &Path,
    expected: Option<&fs::Metadata>,
    hash: Option<&str>,
    stats: &mut LocalIoStats,
) -> Result<(TempPath, String, u64), String> {
    let (mut source, before) = open_source(path, expected)?;
    let temp = stage_in(dir)?;
    let mut destination = File::create(&temp).map_err(io)?;
    let copied_hash = read_hashed(&mut source, Some(&mut destination), stats)?;
    validate_source(&source, path, &before)?;
    if hash.is_some_and(|hash| hash != copied_hash)
        || destination.metadata().map_err(io)?.len() != before.len()
    {
        return Err("迁移期间本地文件发生变化，原目录已保留".into());
    }
    destination.sync_all().map_err(io)?;
    Ok((temp, copied_hash, before.len()))
}

pub(super) struct RestoreMigration {
    store: Arc<Mutex<Store>>,
    mount: PathBuf,
    backup: Option<PathBuf>,
    exports: BTreeMap<String, String>,
}
impl RestoreMigration {
    pub(super) fn new(
        store: Arc<Mutex<Store>>,
        mount: PathBuf,
        backup: Option<PathBuf>,
        exports: BTreeMap<String, String>,
    ) -> Self {
        Self {
            store,
            mount,
            backup,
            exports,
        }
    }
    pub(super) fn disarm(&mut self) {
        self.backup = None;
    }
}
impl Drop for RestoreMigration {
    fn drop(&mut self) {
        if let Some(backup) = &self.backup {
            if let Ok(mut store) = self.store.lock() {
                store.restore_migration(&self.mount, backup, &self.exports);
            }
        }
    }
}

/// Keep the owner able to finish children, then restore the directory's
/// final mode even when an export exits early. Descriptors remain usable
/// after a parent is made read-only or inaccessible.
struct ExportDirectory {
    file: File,
    mode: Option<u32>,
}
impl ExportDirectory {
    fn prepare(path: &Path, mode: u32) -> Result<Self, String> {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new().recursive(true).mode(0o700).create(path).map_err(io)?;
        let file = OpenOptions::new().read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY).open(path).map_err(io)?;
        let guard = Self { file, mode: Some(mode) };
        guard.file.set_permissions(fs::Permissions::from_mode(mode | 0o700)).map_err(io)?;
        Ok(guard)
    }
    fn restore(&mut self) -> Result<(), String> {
        if let Some(mode) = self.mode {
            self.file.set_permissions(fs::Permissions::from_mode(mode)).map_err(io)?;
            self.file.sync_all().map_err(io)?;
            self.mode = None;
        }
        Ok(())
    }
}
impl Drop for ExportDirectory {
    fn drop(&mut self) { let _ = self.restore(); }
}

impl Store {
    pub(super) fn restore_migration(
        &mut self,
        mount: &Path,
        backup: &Path,
        exports: &BTreeMap<String, String>,
    ) {
        // Restore only into an empty, unmounted directory. A competing writer's
        // replacement is retained alongside the backup rather than overwritten.
        if backup.is_dir() && fs::remove_dir(mount).is_ok() && fs::rename(backup, mount).is_ok() {
            self.manifest.export_hashes = exports.clone();
            self.manifest.export_backup = None;
            if self.manifest.migration_backup.as_deref() == backup.to_str() {
                self.manifest.migration_backup = None;
            }
            let _ = self.save();
        }
    }
    pub(super) fn import(&mut self, root: &Path) -> Result<bool, String> {
        let result = self.import_inner(root);
        // Partial imports can leave durable dirty files even when a later
        // entry fails. Publish their protection before releasing Store.
        self.log_names();
        if let Err(error) = self.save() {
            return Err(match result {
                Err(original) => format!("{original}；名称保护元数据保存失败：{error}"),
                Ok(_) => error,
            });
        }
        result
    }

    fn import_inner(&mut self, root: &Path) -> Result<bool, String> {
        let backup_key = root.to_string_lossy().to_string();
        let mut known = self.manifest.backup_hashes.get(&backup_key).cloned();
        let exported = root == Path::new(&self.manifest.mountpoint)
            || self.manifest.export_backup.as_deref() == Some(backup_key.as_str());
        let mut paths = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            for entry in fs::read_dir(dir).map_err(io)? {
                let path = entry.map_err(io)?.path();
                let meta = fs::symlink_metadata(&path).map_err(io)?;
                if !meta.is_dir() && !meta.is_file() {
                    return Err(format!(
                        "按需迁移不支持特殊文件，原目录未移动：{}",
                        path.display()
                    ));
                }
                let rel = path
                    .strip_prefix(root)
                    .map_err(|e| e.to_string())?
                    .to_str()
                    .ok_or("本地文件路径必须为 UTF-8，原目录未移动")?
                    .replace(std::path::MAIN_SEPARATOR, "/");
                if !valid_observed_relative(&rel) {
                    return Err("本地文件路径无效，原目录未移动".into());
                }
                if meta.is_dir() {
                    stack.push(path.clone());
                }
                paths.push((rel, path, meta));
            }
        }
        paths.sort_by(|a, b| a.0.cmp(&b.0));
        for (rel, path, meta) in &paths {
            crate::traffic::checkpoint().map_err(|e| e.to_string())?;
            if meta.is_dir() {
                if let Some(known) = known.as_mut() {
                    let previous = known.get(rel);
                    let marker = format!("directory:{}:{}", meta.dev(), meta.ino());
                    // Legacy backups never recorded directories. Existing or
                    // tombstoned nodes prove that this scaffold was imported.
                    let already_imported = previous
                        .is_some_and(|value| value == &marker || value == "directory")
                        || previous.is_none()
                            && self
                                .manifest
                                .nodes
                                .values()
                                .any(|node| node.path == *rel && node.is_dir);
                    known.insert(rel.clone(), marker);
                    if already_imported {
                        continue;
                    }
                }
            }
            let hash = if meta.is_file() {
                let (hash, _) = hash_source(path, Some(meta), &mut self.local_io)?;
                if exported && self.manifest.export_hashes.get(rel) == Some(&hash) {
                    if let Some(known) = known.as_mut() {
                        known.insert(rel.clone(), hash);
                    }
                    continue;
                }
                if let Some(known) = known.as_mut() {
                    if known.get(rel) == Some(&hash) {
                        continue;
                    }
                }
                Some(hash)
            } else {
                None
            };
            // A real new/changed backup entry may need ancestors that a remote
            // deletion removed. Recreate them only for that new local content.
            for (at, _) in rel.match_indices('/') {
                let parent = &rel[..at];
                let ino = self
                    .inode(parent)
                    .unwrap_or_else(|| self.insert(parent.into(), true, None));
                if !self.node(ino)?.is_dir {
                    return Err(format!("本地/远端父目录类型冲突，原目录已保留：{parent}"));
                }
                if self.node(ino)?.baseline.is_none() && !self.node(ino)?.dirty {
                    self.dirty(ino)?;
                }
            }
            let ino = self
                .inode(rel)
                .unwrap_or_else(|| self.insert(rel.clone(), meta.is_dir(), None));
            if self.recycle_alias(ino) {
                self.local_io.conflict_reports += 1;
                continue;
            }
            if self.node(ino)?.is_dir != meta.is_dir() {
                return Err(format!("本地/远端文件类型冲突，原目录已保留：{rel}"));
            }
            let Some(hash) = hash else {
                self.manifest.nodes.get_mut(&ino).unwrap().perm = (meta.mode() & 0o777) as u16;
                if self.node(ino)?.baseline.is_none() {
                    self.dirty(ino)?;
                }
                continue;
            };
            // M-16/C-7: an external file at an active recycle alias path
            // keeps its original location and is reported; importing it would
            // write external content into the recovery object.
            if self.recycle_alias(ino) {
                self.local_io.conflict_reports += 1;
                continue;
            }
            let object = self.object(ino);
            if self.node(ino)?.cached {
                self.local_io.cache_hash_files += 1;
                let (object_hash, _) = hash_source(&object, None, &mut self.local_io)?;
                if object_hash == hash {
                    if let Some(known) = known.as_mut() {
                        known.insert(rel.clone(), hash);
                    }
                    continue;
                }
            }
            let (staged, _, size) = copy_hashed(
                &self.cache.join("objects"),
                path,
                Some(meta),
                Some(&hash),
                &mut self.local_io,
            )?;
            if self.node(ino)?.cached && self.node(ino)?.dirty {
                self.preserve(ino)?;
            }
            // M-16: a local orphan without any baseline would be overwritten
            // by the import. Keep a preserved copy first (DownloadOnly imports
            // are the case where the NAS version legitimately wins); a failed
            // preserve keeps both sides untouched.
            if self.node(ino)?.cached && self.node(ino)?.baseline.is_none() && !self.node(ino)?.dirty {
                self.preserve(ino)?;
            }
            publish(staged, &object, true)?;
            let n = self.manifest.nodes.get_mut(&ino).unwrap();
            n.cached = true;
            n.dirty = true;
            n.unbased = n.baseline.is_some();
            n.size = size;
            n.perm = (meta.mode() & 0o777) as u16;
            n.mtime = meta.mtime().max(0) as u64;
            self.log_names();
            self.save()?;
            if let Some(known) = known.as_mut() {
                known.insert(rel.clone(), hash);
            }
        }
        if let Some(known) = known {
            self.manifest
                .backup_hashes
                .insert(backup_key.clone(), known);
            if self.manifest.export_backup.as_deref() == Some(backup_key.as_str()) {
                self.manifest.export_hashes.clear();
                self.manifest.export_backup = None;
            }
            self.save()?;
        }
        Ok(!paths.is_empty())
    }
    pub(super) fn import_retained(&mut self) -> Result<(), String> {
        let backups: Vec<_> = self
            .manifest
            .backup_hashes
            .keys()
            .map(PathBuf::from)
            .collect();
        for backup in backups {
            if backup.exists() {
                self.import(&backup)?;
            }
        }
        Ok(())
    }
    pub(super) fn export(&mut self, root: &Path) -> Result<(), String> {
        let record_exports = root == Path::new(&self.manifest.mountpoint);
        let mode = if record_exports { self.manifest.mount_perm.unwrap_or(0o755) as u32 }
            else { fs::metadata(root).map(|meta| meta.mode() & 0o777).unwrap_or(0o700) };
        let mut directories = vec![ExportDirectory::prepare(root, mode)?];
        if record_exports {
            self.manifest.export_hashes.clear();
            self.manifest.export_backup = None;
        }
        let mut nodes: Vec<_> = self
            .manifest
            .nodes
            .values()
            .filter(|n| !n.deleted)
            .cloned()
            .collect();
        nodes.sort_by(|a, b| a.path.cmp(&b.path));
        for n in nodes {
            let path = root.join(&n.path);
            // M-16/C-7: a recycle alias is recovery metadata, not exported
            // content — the export never materializes it into an ordinary
            // tree. Ordinary siblings under the same parent still export.
            if self.recycle_alias(n.ino) {
                continue;
            }
            if n.is_dir {
                directories.push(ExportDirectory::prepare(&path, n.perm as u32)?);
            } else if n.cached {
                fs::create_dir_all(path.parent().unwrap()).map_err(io)?;
                let object = self.object(n.ino);
                let hash = if fs::symlink_metadata(&path).is_ok() {
                    self.local_io.cache_hash_files += 1;
                    let (object_hash, _) = hash_source(&object, None, &mut self.local_io)?;
                    let (target_hash, _) = hash_source(&path, None, &mut self.local_io)?;
                    if target_hash != object_hash {
                        return Err(format!(
                            "卸载恢复目标已被其他程序修改，缓存已保留：{}",
                            path.display()
                        ));
                    }
                    target_hash
                } else {
                    let (staged, hash, _) = copy_hashed(
                        path.parent().unwrap(),
                        &object,
                        None,
                        None,
                        &mut self.local_io,
                    )?;
                    publish_with_mode(staged, &path, false, n.perm as u32)?;
                    hash
                };
                if record_exports {
                    self.manifest.export_hashes.insert(n.path.clone(), hash);
                }
            }
        }
        for directory in directories.iter_mut().rev() { directory.restore()?; }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn copy_rejects_same_name_replacement_and_removes_temporary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        fs::write(&path, b"original").unwrap();
        let old = fs::metadata(&path).unwrap();
        fs::rename(&path, dir.path().join("kept")).unwrap();
        fs::write(&path, b"original").unwrap();
        assert!(copy_hashed(
            dir.path(),
            &path,
            Some(&old),
            None,
            &mut LocalIoStats::default()
        )
        .is_err());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
        assert_eq!(fs::read(path).unwrap(), b"original");
    }
    #[test]
    fn copy_rejects_changed_content_and_keeps_source() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        fs::write(&path, b"changed").unwrap();
        let meta = fs::metadata(&path).unwrap();
        let result = copy_hashed(
            dir.path(),
            &path,
            Some(&meta),
            Some("original-hash"),
            &mut LocalIoStats::default(),
        );
        assert!(result.is_err());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        assert_eq!(fs::read(path).unwrap(), b"changed");
    }
    #[test]
    fn unchanged_metadata_cannot_hide_old_handle_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        fs::write(&path, b"original").unwrap();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let meta = file.metadata().unwrap();
        let times = fs::FileTimes::new().set_modified(meta.modified().unwrap());
        let (original, _) = hash_source(&path, None, &mut LocalIoStats::default()).unwrap();
        file.write_all(b"modified").unwrap();
        file.set_times(times).unwrap();
        let (changed, _) = hash_source(&path, None, &mut LocalIoStats::default()).unwrap();
        assert_ne!(original, changed);
        assert_eq!(file.metadata().unwrap().len(), meta.len());
        assert_eq!(
            file.metadata().unwrap().modified().unwrap(),
            meta.modified().unwrap()
        );
    }
}
