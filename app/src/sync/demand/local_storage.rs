//! Local deletion is bound to an object identity and a durable quarantine name.
//! Unknown old records never imply permission to reclaim file content.
use super::*;
use std::{ffi::CString, os::{fd::FromRawFd, unix::fs::OpenOptionsExt}};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct DiscardIntent {
    identity: Option<(u64, u64)>,
    stage: String,
}

fn regular_at(directory: &File, name: &str) -> Result<Option<File>, String> {
    let name = CString::new(name).map_err(|error| error.to_string())?;
    let fd = unsafe { libc::openat(directory.as_raw_fd(), name.as_ptr(),
        libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC) };
    if fd < 0 {
        let error = std::io::Error::last_os_error();
        return if error.kind() == std::io::ErrorKind::NotFound { Ok(None) } else { Err(io(error)) };
    }
    let file = unsafe { File::from_raw_fd(fd) };
    let meta = file.metadata().map_err(io)?;
    if !meta.is_file() || meta.uid() != unsafe { libc::geteuid() } || meta.nlink() != 1
        || meta.dev() != directory.metadata().map_err(io)?.dev() {
        return Err("本地删除对象身份无法确认，内容已保留".into());
    }
    Ok(Some(file))
}

fn identity(file: &File) -> Result<(u64, u64), String> {
    let meta = file.metadata().map_err(io)?;
    Ok((meta.dev(), meta.ino()))
}

impl Store {
    pub(super) fn local_path(&self, path: &str, size: Option<u64>) -> bool {
        crate::model::is_desktop_trash_path(path)
            || self.sync_filter.as_ref().is_some_and(|filter| filter.exclude(path, size).is_some())
    }

    fn object_directory(&self) -> Result<File, String> {
        let path = self.cache.join("objects");
        let directory = OpenOptions::new().read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY | libc::O_CLOEXEC).open(&path).map_err(io)?;
        let meta = directory.metadata().map_err(io)?;
        let current = fs::symlink_metadata(&path).map_err(io)?;
        if !meta.is_dir() || meta.uid() != unsafe { libc::geteuid() }
            || current.file_type().is_symlink() || (meta.dev(), meta.ino()) != (current.dev(), current.ino())
            || fs::canonicalize(&path).map_err(io)? != path {
            return Err("本地删除对象目录身份无法确认，内容已保留".into());
        }
        Ok(directory)
    }

    pub(super) fn prepare_local_discard(&self, ino: u64) -> Result<DiscardIntent, String> {
        let directory = self.object_directory()?;
        let object = regular_at(&directory, &ino.to_string())?;
        Ok(DiscardIntent {
            identity: object.as_ref().map(identity).transpose()?,
            stage: format!(".fnsync-discard-{ino}-{}", crate::sync::client::uuid()?),
        })
    }

    fn reclaim_local_discard(&mut self, ino: u64) -> Result<(), String> {
        let node = self.node(ino)?.clone();
        let Some(intent) = &node.local_discard else { return Ok(()); };
        if self.recycle_referenced(ino) || !node.deleted || !node.local_only || node.is_dir
            || self.open.get(&ino).copied().unwrap_or(0) > 0
            || self.downloading.contains(&ino) || self.uploading.contains(&ino)
            || self.local_delete_busy(&node.path) || self.pending_name(&node.path)
            || self.rename_ancestor_busy(&node.path) {
            return Ok(());
        }
        let prefix = format!(".fnsync-discard-{ino}-");
        if !intent.stage.strip_prefix(&prefix).is_some_and(|suffix|
            suffix.len() == 36 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit() || byte == b'-')) {
            return Err("本地删除隔离记录无法确认，内容已保留".into());
        }
        let directory = self.object_directory()?;
        let name = ino.to_string();
        let mut staged = regular_at(&directory, &intent.stage)?;
        let source = regular_at(&directory, &name)?;
        if staged.is_some() && source.is_some() {
            return Err("本地删除后出现同名对象，原对象与隔离副本已保留".into());
        }
        if staged.is_none() {
            if let Some(source) = source {
                if Some(identity(&source)?) != intent.identity {
                    return Err("本地删除对象已被替换，内容已保留".into());
                }
                let from = CString::new(name.as_str()).map_err(|error| error.to_string())?;
                let to = CString::new(intent.stage.as_str()).map_err(|error| error.to_string())?;
                if unsafe { libc::renameat2(directory.as_raw_fd(), from.as_ptr(), directory.as_raw_fd(),
                    to.as_ptr(), libc::RENAME_NOREPLACE) } != 0 { return Err(io(std::io::Error::last_os_error())); }
                directory.sync_all().map_err(io)?;
                staged = regular_at(&directory, &intent.stage)?;
            }
        }
        if let Some(staged) = staged {
            if Some(identity(&staged)?) != intent.identity || regular_at(&directory, &name)?.is_some() {
                return Err("本地删除隔离对象已变化，内容已保留".into());
            }
            let stage = CString::new(intent.stage.as_str()).map_err(|error| error.to_string())?;
            if unsafe { libc::unlinkat(directory.as_raw_fd(), stage.as_ptr(), 0) } != 0 {
                return Err(io(std::io::Error::last_os_error()));
            }
            directory.sync_all().map_err(io)?;
        }
        let current = self.manifest.nodes.get_mut(&ino).unwrap();
        current.cached = false;
        current.local_discard = None;
        // An explicitly discarded local inode has no pending NAS time update.
        current.pending_time = None;
        if let Err(error) = self.save() {
            self.manifest.nodes.insert(ino, node);
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn finish_local_discard(&mut self, ino: u64) {
        if let Err(error) = self.reclaim_local_discard(ino) {
            let path = self.node(ino).map(|node| node.path.clone()).unwrap_or_default();
            self.report.error(&path, error);
        }
    }

    pub(super) fn collect_local_discards(&mut self) {
        let pending: Vec<_> = self.manifest.nodes.values()
            .filter(|node| node.local_discard.is_some() && node.deleted && node.local_only)
            .map(|node| node.ino).collect();
        for ino in pending { self.finish_local_discard(ino); }
    }
}
