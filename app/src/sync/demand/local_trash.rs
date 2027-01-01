//! Private, descriptor-relative freedesktop Trash storage. Sources are never removed.
use ring::digest;
use std::{
    collections::BTreeMap,
    ffi::{CStr, CString, OsStr},
    fs::File,
    io::{Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::ffi::OsStrExt,
    },
    path::{Component, Path, PathBuf},
};

/// Opaque metadata proof tied to the names that were content-verified.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Receipt {
    data: BTreeMap<String, Snapshot>,
    info: Snapshot,
    containers: [(u64, u64); 3],
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    dev: u64,
    ino: u64,
    mode: u32,
    uid: u32,
    links: u64,
    size: i64,
    ctime: (i64, i64),
    mtime: (i64, i64),
}
impl Snapshot {
    fn from_stat(s: &libc::stat) -> Self {
        Self {
            dev: s.st_dev,
            ino: s.st_ino,
            mode: s.st_mode,
            uid: s.st_uid,
            links: u64::from(s.st_nlink),
            size: s.st_size,
            ctime: (s.st_ctime, s.st_ctime_nsec),
            mtime: (s.st_mtime, s.st_mtime_nsec),
        }
    }
}

pub(super) struct Trash {
    location: PathBuf,
    root: File,
    files: File,
    info: File,
}

fn error() -> String {
    std::io::Error::last_os_error().to_string()
}
fn c(value: &OsStr) -> Result<CString, String> {
    CString::new(value.as_bytes()).map_err(|_| "NUL in path".into())
}
fn name(value: &str) -> Result<CString, String> {
    if value.is_empty() || value == "." || value == ".." || value.contains('/') {
        return Err("invalid Trash name".into());
    }
    c(OsStr::new(value))
}
fn stage(id: &str) -> Result<String, String> {
    if id.is_empty()
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err("invalid Trash transaction ID".into());
    }
    Ok(format!(".fnsync-{id}"))
}
fn stat(file: &File) -> Result<libc::stat, String> {
    let mut s = std::mem::MaybeUninit::uninit();
    if unsafe { libc::fstat(file.as_raw_fd(), s.as_mut_ptr()) } != 0 {
        return Err(error());
    }
    Ok(unsafe { s.assume_init() })
}
fn openat(dir: &File, n: &CStr, flags: i32, mode: u32) -> Result<File, String> {
    let fd = unsafe {
        libc::openat(
            dir.as_raw_fd(),
            n.as_ptr(),
            flags | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            mode,
        )
    };
    if fd < 0 {
        Err(error())
    } else {
        Ok(unsafe { File::from_raw_fd(fd) })
    }
}
fn dirat(dir: &File, n: &CStr, create: bool) -> Result<File, String> {
    if create {
        let rc = unsafe { libc::mkdirat(dir.as_raw_fd(), n.as_ptr(), 0o700) };
        if rc == 0 {
            sync(dir)?;
        } else if std::io::Error::last_os_error().raw_os_error() != Some(libc::EEXIST) {
            return Err(error());
        }
    }
    openat(dir, n, libc::O_RDONLY | libc::O_DIRECTORY, 0)
}

fn private(file: &File) -> Result<(), String> {
    let s = stat(file)?;
    if s.st_uid != unsafe { libc::geteuid() }
        || s.st_mode & 0o077 != 0
        || s.st_mode & 0o700 != 0o700
        || s.st_mode & libc::S_IFMT != libc::S_IFDIR
    {
        return Err("Trash directory must be owned by current user and private".into());
    }
    Ok(())
}
fn absolute_dir(path: &Path, create: bool) -> Result<File, String> {
    if !path.is_absolute() {
        return Err("Trash path must be absolute".into());
    }
    let mut fd = File::open("/").map_err(|e| e.to_string())?;
    for part in path.components() {
        match part {
            Component::RootDir => (),
            Component::Normal(n) => {
                fd = dirat(&fd, &c(n)?, create)?;
            }
            _ => return Err("non-normal Trash path".into()),
        }
    }
    Ok(fd)
}
fn sync(fd: &File) -> Result<(), String> {
    fd.sync_all().map_err(|e| e.to_string())
}

/// Prefer the physical filesystem containing the mount's parent, outside FUSE.
pub(super) fn choose(mountpoint: &Path) -> Result<PathBuf, String> {
    let parent = mountpoint.parent().ok_or("mountpoint has no parent")?;
    let mut top = parent.to_path_buf();
    let dev = stat(&absolute_dir(&top, false)?)?.st_dev;
    while let Some(p) = top.parent() {
        if stat(&absolute_dir(p, false)?)?.st_dev != dev {
            break;
        }
        top = p.to_path_buf();
    }
    let candidate = top.join(format!(".Trash-{}", unsafe { libc::geteuid() }));
    // Existing unsafe roots are errors, never silently redirected elsewhere.
    match std::fs::symlink_metadata(&candidate) {
        Ok(_) => {
            Trash::open(&candidate)?;
            return Ok(candidate);
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let top_fd = absolute_dir(&top, false)?;
            let candidate_name = c(candidate.file_name().ok_or("invalid volume Trash")?)?;
            let rc = unsafe { libc::mkdirat(top_fd.as_raw_fd(), candidate_name.as_ptr(), 0o700) };
            if rc == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EEXIST) {
                // Once present, an unsafe or unusable root is a hard error.
                Trash::open(&candidate)?;
                sync(&top_fd)?;
                return Ok(candidate);
            }
            match std::io::Error::last_os_error().raw_os_error() {
                Some(libc::EACCES) | Some(libc::EPERM) | Some(libc::EROFS) => (),
                _ => return Err(error()),
            }
        }
        Err(e) => return Err(e.to_string()),
    }
    let home = std::env::var_os("XDG_DATA_HOME")
        .filter(|v| Path::new(v).is_absolute())
        .or_else(|| {
            std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/share").into_os_string())
        })
        .ok_or("no absolute home Trash location")?;
    let fallback = PathBuf::from(home).join("Trash");
    if fallback.starts_with(mountpoint) {
        return Err("Trash cannot be inside FUSE mount".into());
    }
    Trash::open(&fallback)?;
    Ok(fallback)
}

impl Trash {
    pub(super) fn open(root: &Path) -> Result<Self, String> {
        let location = root.to_path_buf();
        let root = absolute_dir(root, true)?;
        private(&root)?;
        let files = dirat(&root, &name("files")?, true)?;
        private(&files)?;
        let info = dirat(&root, &name("info")?, true)?;
        private(&info)?;
        sync(&root)?;
        Ok(Self {
            location,
            root,
            files,
            info,
        })
    }
    pub(super) fn prepare(&self, id: &str, is_dir: bool) -> Result<(), String> {
        let n = name(&stage(id)?)?;
        if is_dir {
            if unsafe { libc::mkdirat(self.files.as_raw_fd(), n.as_ptr(), 0o700) } != 0 {
                return Err(error());
            }
        } else {
            sync(&openat(
                &self.files,
                &n,
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
                0o600,
            )?)?;
        }
        sync(&self.files)
    }
    pub(super) fn copy(
        &self,
        id: &str,
        relative: &str,
        source: &Path,
        perm: u16,
    ) -> Result<String, String> {
        let parent = source.parent().ok_or("invalid source path")?;
        let base = c(source.file_name().ok_or("invalid source name")?)?;
        let source_dir = absolute_dir(parent, false)?;
        let mut input = openat(&source_dir, &base, libc::O_RDONLY | libc::O_NONBLOCK, 0)?;
        let before = stat(&input)?;
        if before.st_mode & libc::S_IFMT != libc::S_IFREG {
            return Err("cache source is not an ordinary file".into());
        }
        let stage_name = name(&stage(id)?)?;
        let (mut output, parent_fd) = if relative.is_empty() {
            let out = openat(&self.files, &stage_name, libc::O_WRONLY, 0)?;
            let s = stat(&out)?;
            if s.st_mode & libc::S_IFMT != libc::S_IFREG
                || s.st_nlink != 1
                || s.st_uid != unsafe { libc::geteuid() }
                || s.st_size != 0
            {
                return Err("invalid file stage".into());
            }
            (out, self.files.try_clone().map_err(|e| e.to_string())?)
        } else {
            let parts = relative_parts(relative)?;
            let mut dir = dirat(&self.files, &stage_name, false)?;
            private(&dir)?;
            for part in &parts[..parts.len() - 1] {
                dir = dirat(&dir, &c(part)?, true)?;
                private(&dir)?;
                sync(&dir)?;
            }
            let out = openat(
                &dir,
                &c(parts[parts.len() - 1])?,
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
                0o600,
            )?;
            (out, dir)
        };
        let mut hash = digest::Context::new(&digest::SHA256);
        let mut buf = [0u8; 64 * 1024];
        let mut bytes = 0u64;
        loop {
            checkpoint()?;
            let n = input.read(&mut buf).map_err(|e| e.to_string())?;
            if n == 0 {
                break;
            }
            output.write_all(&buf[..n]).map_err(|e| e.to_string())?;
            hash.update(&buf[..n]);
            bytes += n as u64;
        }
        let after = stat(&input)?;
        let current_source_dir = absolute_dir(parent, false)?;
        let path_after = stat(&openat(
            &current_source_dir,
            &base,
            libc::O_RDONLY | libc::O_NONBLOCK,
            0,
        )?)?;
        if !stable(&before, &after)
            || !stable(&before, &path_after)
            || bytes != before.st_size as u64
        {
            return Err("cache source changed while copying".into());
        }
        // Only rwx bits: never propagate set-id bits. The owner always keeps
        // read so a non-root recovery verification can still hash the copy.
        if unsafe { libc::fchmod(output.as_raw_fd(), ((perm & 0o777) | 0o400) as libc::mode_t) } != 0 {
            return Err(error());
        }
        sync(&output)?;
        sync(&parent_fd)?;
        Ok(hex(hash.finish().as_ref()))
    }
    pub(super) fn publish(
        &self,
        id: &str,
        final_name: &str,
        original: &Path,
        is_dir: bool,
        hashes: &BTreeMap<String, String>,
    ) -> Result<(), String> {
        let src = name(&stage(id)?)?;
        let dst = name(final_name)?;
        if final_name.starts_with(".fnsync-") {
            return Err("reserved Trash name".into());
        }
        checkpoint()?;
        let stage_exists = exists(&self.files, &src)?;
        if stage_exists {
            if exists(&self.files, &dst)? {
                return Err("Trash destination already exists".into());
            }
            verify(&self.files, &src, is_dir, hashes)?;
            checkpoint()?;
            let rc = unsafe {
                libc::renameat2(
                    self.files.as_raw_fd(),
                    src.as_ptr(),
                    self.files.as_raw_fd(),
                    dst.as_ptr(),
                    libc::RENAME_NOREPLACE,
                )
            };
            if rc != 0 {
                return Err(error());
            }
            sync(&self.files)?;
        }
        verify(&self.files, &dst, is_dir, hashes)?;
        let data = openat(
            &self.files,
            &dst,
            libc::O_RDONLY | if is_dir { libc::O_DIRECTORY } else { 0 },
            0,
        )?;
        let expected = trashinfo(original, stat(&data)?.st_mtime)?;
        let info_name = name(&format!("{final_name}.trashinfo"))?;
        if exists(&self.info, &info_name)? {
            verify_info(&self.info, &info_name, &expected)?;
            sync(&self.files)?;
            sync(&self.info)?;
            return sync(&self.root);
        }
        checkpoint()?;
        let tmp = name(&format!(".fnsync-{id}.trashinfo"))?;
        // Recovery may reuse only the exact transaction-owned metadata.
        if exists(&self.info, &tmp)? {
            verify_info(&self.info, &tmp, &expected)?;
        } else {
            let mut info = openat(
                &self.info,
                &tmp,
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
                0o600,
            )?;
            info.write_all(expected.as_bytes())
                .map_err(|e| e.to_string())?;
            sync(&info)?;
        }
        checkpoint()?;
        if unsafe {
            libc::renameat2(
                self.info.as_raw_fd(),
                tmp.as_ptr(),
                self.info.as_raw_fd(),
                info_name.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        } != 0
        {
            return Err(error());
        }
        sync(&self.files)?;
        sync(&self.info)?;
        sync(&self.root)
    }
    /// Return only a receipt that brackets full content and metadata verification.
    pub(super) fn publish_checked(
        &self,
        id: &str,
        final_name: &str,
        original: &Path,
        is_dir: bool,
        hashes: &BTreeMap<String, String>,
    ) -> Result<Receipt, String> {
        self.publish(id, final_name, original, is_dir, hashes)?;
        let before = self.receipt(final_name, is_dir)?;
        verify(&self.files, &name(final_name)?, is_dir, hashes)?;
        let data = before.data.get("").ok_or("missing Trash root receipt")?;
        let expected = trashinfo(original, data.mtime.0)?;
        verify_info(
            &self.info,
            &name(&format!("{final_name}.trashinfo"))?,
            &expected,
        )?;
        checkpoint()?;
        self.validate_receipt(final_name, is_dir, &before)?;
        Ok(before)
    }

    /// Metadata only. Use publish_checked to obtain the initial content proof.
    pub(super) fn receipt(&self, final_name: &str, is_dir: bool) -> Result<Receipt, String> {
        // Rebind the durable descriptors to their publicly visible names.
        let current_root = absolute_dir(&self.location, false)?;
        let current_files = dirat(&current_root, &name("files")?, false)?;
        let current_info = dirat(&current_root, &name("info")?, false)?;
        let mut containers = [(0, 0); 3];
        for (index, (current, held)) in [
            (&current_root, &self.root),
            (&current_files, &self.files),
            (&current_info, &self.info),
        ]
        .into_iter()
        .enumerate()
        {
            private(current)?;
            let a = stat(current)?;
            let b = stat(held)?;
            if a.st_dev != b.st_dev || a.st_ino != b.st_ino {
                return Err("Trash storage directory was replaced".into());
            }
            containers[index] = (a.st_dev, a.st_ino);
        }
        let n = name(final_name)?;
        let mut data = BTreeMap::new();
        collect_receipt(&self.files, &n, "", is_dir, &mut data)?;
        let info_name = name(&format!("{final_name}.trashinfo"))?;
        let info_file = openat(&self.info, &info_name, libc::O_RDONLY | libc::O_NONBLOCK, 0)?;
        let info = stat(&info_file)?;
        if info.st_mode & libc::S_IFMT != libc::S_IFREG
            || info.st_uid != unsafe { libc::geteuid() }
            || info.st_nlink != 1
        {
            return Err("invalid Trash receipt metadata".into());
        }
        let info = Snapshot::from_stat(&info);
        if info != snapshot_at(&self.info, &info_name)? {
            return Err("Trash metadata changed during receipt".into());
        }
        Ok(Receipt {
            data,
            info,
            containers,
        })
    }

    /// Quick nofollow identity/state check; performs no content reads or pause waits.
    pub(super) fn validate_receipt(
        &self,
        final_name: &str,
        is_dir: bool,
        proof: &Receipt,
    ) -> Result<(), String> {
        if &self.receipt(final_name, is_dir)? != proof {
            return Err("published Trash changed before delete commit".into());
        }
        Ok(())
    }

    #[cfg(test)]
    fn discard_stage(&self, id: &str) -> Result<(), String> {
        let n = name(&stage(id)?)?;
        if exists(&self.files, &n)? {
            remove_at(&self.files, &n)?;
        }
        let meta = name(&format!(".fnsync-{id}.trashinfo"))?;
        if exists(&self.info, &meta)? {
            if unsafe { libc::unlinkat(self.info.as_raw_fd(), meta.as_ptr(), 0) } != 0 {
                return Err(error());
            }
            sync(&self.info)?;
        }
        sync(&self.files)
    }
}
fn checkpoint() -> Result<(), String> {
    crate::traffic::checkpoint().map_err(|e| e.to_string())
}

fn snapshot_at(dir: &File, n: &CStr) -> Result<Snapshot, String> {
    let mut s = std::mem::MaybeUninit::<libc::stat>::uninit();
    if unsafe {
        libc::fstatat(
            dir.as_raw_fd(),
            n.as_ptr(),
            s.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        return Err(error());
    }
    Ok(Snapshot::from_stat(&unsafe { s.assume_init() }))
}

fn collect_receipt(
    dir: &File,
    n: &CStr,
    relative: &str,
    is_dir: bool,
    result: &mut BTreeMap<String, Snapshot>,
) -> Result<(), String> {
    let file = openat(
        dir,
        n,
        libc::O_RDONLY | libc::O_NONBLOCK | if is_dir { libc::O_DIRECTORY } else { 0 },
        0,
    )?;
    let s = stat(&file)?;
    if is_dir {
        private(&file)?;
    } else if s.st_mode & libc::S_IFMT != libc::S_IFREG
        || s.st_nlink != 1
        || s.st_uid != unsafe { libc::geteuid() }
    {
        return Err("invalid Trash receipt data".into());
    }
    let before = Snapshot::from_stat(&s);
    if is_dir {
        for child in entries(&file)? {
            let text = child.to_str().map_err(|_| "non-UTF8 Trash child")?;
            let path = if relative.is_empty() {
                text.to_owned()
            } else {
                format!("{relative}/{text}")
            };
            let child_state = snapshot_at(&file, &child)?;
            collect_receipt(
                &file,
                &child,
                &path,
                child_state.mode & libc::S_IFMT == libc::S_IFDIR,
                result,
            )?;
        }
    }
    if before != Snapshot::from_stat(&stat(&file)?) || before != snapshot_at(dir, n)? {
        return Err("Trash data changed during receipt".into());
    }
    result.insert(relative.to_owned(), before);
    Ok(())
}

fn stable(a: &libc::stat, b: &libc::stat) -> bool {
    a.st_dev == b.st_dev
        && a.st_ino == b.st_ino
        && a.st_size == b.st_size
        && a.st_ctime == b.st_ctime
        && a.st_ctime_nsec == b.st_ctime_nsec
        && a.st_mtime == b.st_mtime
        && a.st_mtime_nsec == b.st_mtime_nsec
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn relative_parts(value: &str) -> Result<Vec<&OsStr>, String> {
    let parts: Result<Vec<_>, _> = Path::new(value)
        .components()
        .map(|p| match p {
            Component::Normal(n) => Ok(n),
            _ => Err("invalid Trash relative path".to_string()),
        })
        .collect();
    let parts = parts?;
    if parts.is_empty() {
        return Err("empty Trash relative path".into());
    }
    Ok(parts)
}
fn exists(dir: &File, n: &CStr) -> Result<bool, String> {
    let mut s = std::mem::MaybeUninit::<libc::stat>::uninit();
    if unsafe {
        libc::fstatat(
            dir.as_raw_fd(),
            n.as_ptr(),
            s.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } == 0
    {
        return Ok(true);
    }
    if std::io::Error::last_os_error().raw_os_error() == Some(libc::ENOENT) {
        Ok(false)
    } else {
        Err(error())
    }
}
fn entries(dir: &File) -> Result<Vec<CString>, String> {
    // A new open description avoids sharing readdir offsets with the durable fd.
    let reader = dirat(dir, &name_dot(), false)?;
    let raw = unsafe { libc::dup(reader.as_raw_fd()) };
    if raw < 0 {
        return Err(error());
    }
    let stream = unsafe { libc::fdopendir(raw) };
    if stream.is_null() {
        unsafe { libc::close(raw) };
        return Err(error());
    }
    let mut result = Vec::new();
    loop {
        unsafe { *libc::__errno_location() = 0 };
        let entry = unsafe { libc::readdir(stream) };
        if entry.is_null() {
            let errno = unsafe { *libc::__errno_location() };
            unsafe { libc::closedir(stream) };
            return if errno == 0 {
                Ok(result)
            } else {
                Err(std::io::Error::from_raw_os_error(errno).to_string())
            };
        }
        let n = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
        if n.to_bytes() != b"." && n.to_bytes() != b".." {
            result.push(n.to_owned());
        }
    }
}
fn name_dot() -> CString {
    CString::new(".").unwrap()
}
fn hash_file(mut file: File) -> Result<String, String> {
    let before = stat(&file)?;
    if before.st_mode & libc::S_IFMT != libc::S_IFREG || before.st_nlink != 1 {
        return Err("invalid Trash file".into());
    }
    let mut hash = digest::Context::new(&digest::SHA256);
    let mut buf = [0u8; 64 * 1024];
    loop {
        checkpoint()?;
        let n = file.read(&mut buf).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
    }
    if !stable(&before, &stat(&file)?) {
        return Err("Trash data changed during verification".into());
    }
    sync(&file)?;
    Ok(hex(hash.finish().as_ref()))
}
fn verify(
    dir: &File,
    n: &CStr,
    is_dir: bool,
    hashes: &BTreeMap<String, String>,
) -> Result<(), String> {
    let mut actual = BTreeMap::new();
    if is_dir {
        let root = dirat(dir, n, false)?;
        private(&root)?;
        walk_hashes(&root, "", &mut actual)?;
        sync(&root)?;
    } else {
        actual.insert(
            String::new(),
            hash_file(openat(dir, n, libc::O_RDONLY | libc::O_NONBLOCK, 0)?)?,
        );
    }
    if &actual != hashes {
        return Err("Trash content does not match transaction hashes".into());
    }
    Ok(())
}
fn walk_hashes(
    dir: &File,
    prefix: &str,
    result: &mut BTreeMap<String, String>,
) -> Result<(), String> {
    for n in entries(dir)? {
        checkpoint()?;
        let text = n.to_str().map_err(|_| "non-UTF8 Trash child")?;
        let path = if prefix.is_empty() {
            text.to_string()
        } else {
            format!("{prefix}/{text}")
        };
        let f = openat(dir, &n, libc::O_RDONLY | libc::O_NONBLOCK, 0)?;
        if stat(&f)?.st_mode & libc::S_IFMT == libc::S_IFDIR {
            private(&f)?;
            walk_hashes(&f, &path, result)?;
            sync(&f)?;
        } else {
            result.insert(path, hash_file(f)?);
        }
    }
    Ok(())
}
fn trashinfo(original: &Path, time: libc::time_t) -> Result<String, String> {
    if !original.is_absolute() {
        return Err("original Trash path must be absolute".into());
    }
    let mut encoded = String::new();
    for b in original.as_os_str().as_bytes() {
        if b.is_ascii_alphanumeric() || b"/-._~".contains(b) {
            encoded.push(*b as char)
        } else {
            encoded.push_str(&format!("%{b:02X}"))
        }
    }
    let mut tm = std::mem::MaybeUninit::<libc::tm>::uninit();
    if unsafe { libc::localtime_r(&time, tm.as_mut_ptr()) }.is_null() {
        return Err("cannot encode deletion time".into());
    }
    let tm = unsafe { tm.assume_init() };
    let mut date = [0 as libc::c_char; 32];
    let format = CString::new("%Y-%m-%dT%H:%M:%S").unwrap();
    if unsafe { libc::strftime(date.as_mut_ptr(), date.len(), format.as_ptr(), &tm) } == 0 {
        return Err("cannot format deletion time".into());
    }
    Ok(format!(
        "[Trash Info]\nPath={encoded}\nDeletionDate={}\n",
        unsafe { CStr::from_ptr(date.as_ptr()) }.to_string_lossy()
    ))
}
fn verify_info(dir: &File, n: &CStr, expected: &str) -> Result<(), String> {
    let mut f = openat(dir, n, libc::O_RDONLY | libc::O_NONBLOCK, 0)?;
    let s = stat(&f)?;
    if s.st_mode & libc::S_IFMT != libc::S_IFREG
        || s.st_uid != unsafe { libc::geteuid() }
        || s.st_nlink != 1
        || s.st_size > 64 * 1024
    {
        return Err("invalid existing Trash metadata".into());
    }
    let mut contents = String::new();
    f.read_to_string(&mut contents).map_err(|e| e.to_string())?;
    if contents != expected {
        return Err("Trash metadata collision".into());
    }
    sync(&f)
}
#[cfg(test)]
fn remove_at(dir: &File, n: &CStr) -> Result<(), String> {
    let mut s = std::mem::MaybeUninit::<libc::stat>::uninit();
    if unsafe {
        libc::fstatat(
            dir.as_raw_fd(),
            n.as_ptr(),
            s.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        return Err(error());
    }
    let s = unsafe { s.assume_init() };
    let is_dir = s.st_mode & libc::S_IFMT == libc::S_IFDIR;
    if is_dir {
        let child = dirat(dir, n, false)?;
        private(&child)?;
        for entry in entries(&child)? {
            remove_at(&child, &entry)?;
        }
    }
    if unsafe {
        libc::unlinkat(
            dir.as_raw_fd(),
            n.as_ptr(),
            if is_dir { libc::AT_REMOVEDIR } else { 0 },
        )
    } != 0
    {
        return Err(error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};

    #[test]
    fn publishes_subset_and_resumes_without_overwriting() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("Trash");
        let trash = Trash::open(&root).unwrap();
        let source = temp.path().join("source");
        std::fs::write(&source, b"cached bytes").unwrap();
        trash.prepare("transaction", true).unwrap();
        let hash = trash
            .copy("transaction", "sub/file", &source, 0o600)
            .unwrap();
        let hashes = BTreeMap::from([("sub/file".into(), hash)]);
        trash
            .publish(
                "transaction",
                "entry",
                Path::new("/original/a b"),
                true,
                &hashes,
            )
            .unwrap();
        trash
            .publish(
                "transaction",
                "entry",
                Path::new("/original/a b"),
                true,
                &hashes,
            )
            .unwrap();
        assert_eq!(
            std::fs::read(root.join("files/entry/sub/file")).unwrap(),
            b"cached bytes"
        );
        assert!(std::fs::read_to_string(root.join("info/entry.trashinfo"))
            .unwrap()
            .contains("Path=/original/a%20b\n"));
        assert!(source.exists());
        trash.prepare("second", false).unwrap();
        let h = trash.copy("second", "", &source, 0o600).unwrap();
        assert!(trash
            .publish(
                "second",
                "entry",
                Path::new("/original/a b"),
                false,
                &BTreeMap::from([("".into(), h)])
            )
            .is_err());
    }
    #[test]
    fn rejects_symlink_roots_sources_and_relative_escape() {
        let temp = tempfile::tempdir().unwrap();
        let real = temp.path().join("real");
        std::fs::create_dir(&real).unwrap();
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o700)).unwrap();
        let alias = temp.path().join("alias");
        symlink(&real, &alias).unwrap();
        assert!(Trash::open(&alias).is_err());
        let trash = Trash::open(&temp.path().join("Trash")).unwrap();
        trash.prepare("test", true).unwrap();
        std::fs::write(real.join("file"), b"safe").unwrap();
        symlink(real.join("file"), temp.path().join("source")).unwrap();
        assert!(trash
            .copy("test", "file", &temp.path().join("source"), 0o600)
            .is_err());
        assert!(trash
            .copy("test", "../escape", &real.join("file"), 0o600)
            .is_err());
        assert!(!temp.path().join("escape").exists());
    }
    #[test]
    fn rejects_hash_mismatch_and_discards_without_following_links() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("Trash");
        let trash = Trash::open(&root).unwrap();
        trash.prepare("test", true).unwrap();
        let outside = temp.path().join("outside");
        std::fs::write(&outside, b"keep").unwrap();
        symlink(&outside, root.join("files/.fnsync-test/link")).unwrap();
        assert!(trash
            .publish(
                "test",
                "entry",
                Path::new("/source"),
                true,
                &BTreeMap::new()
            )
            .is_err());
        trash.discard_stage("test").unwrap();
        assert_eq!(std::fs::read(&outside).unwrap(), b"keep");
        assert!(!root.join("files/.fnsync-test").exists());
        trash.prepare("bad_hash", false).unwrap();
        trash.copy("bad_hash", "", &outside, 0o600).unwrap();
        assert!(trash
            .publish(
                "bad_hash",
                "entry",
                Path::new("/source"),
                false,
                &BTreeMap::from([("".into(), "bad".into())])
            )
            .is_err());
        assert!(!root.join("files/entry").exists());
    }
    #[test]
    fn resumes_after_data_rename_and_rejects_metadata_collision() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("Trash");
        let trash = Trash::open(&root).unwrap();
        let source = temp.path().join("source");
        std::fs::write(&source, b"data").unwrap();
        trash.prepare("test", false).unwrap();
        let hash = trash.copy("test", "", &source, 0o600).unwrap();
        std::fs::rename(root.join("files/.fnsync-test"), root.join("files/entry")).unwrap();
        let hashes = BTreeMap::from([("".into(), hash)]);
        trash
            .publish("test", "entry", Path::new("/source"), false, &hashes)
            .unwrap();
        std::fs::write(root.join("info/entry.trashinfo"), b"unrelated").unwrap();
        assert!(trash
            .publish("test", "entry", Path::new("/source"), false, &hashes)
            .is_err());
        assert_eq!(
            std::fs::read(root.join("info/entry.trashinfo")).unwrap(),
            b"unrelated"
        );
    }
    #[test]
    fn receipt_rejects_changed_replaced_missing_and_symlink_data_or_info() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("Trash");
        let trash = Trash::open(&root).unwrap();
        let source = temp.path().join("source");
        std::fs::write(&source, b"data").unwrap();
        trash.prepare("receipt", true).unwrap();
        let hash = trash.copy("receipt", "sub/file", &source, 0o600).unwrap();
        let hashes = BTreeMap::from([("sub/file".into(), hash)]);
        let proof = trash
            .publish_checked("receipt", "entry", Path::new("/source"), true, &hashes)
            .unwrap();
        trash.validate_receipt("entry", true, &proof).unwrap();
        let file = root.join("files/entry/sub/file");
        std::fs::write(&file, b"evil").unwrap();
        assert!(trash.validate_receipt("entry", true, &proof).is_err());
        // Equal bytes on a new inode must not satisfy the original proof.
        std::fs::remove_file(&file).unwrap();
        std::fs::write(&file, b"data").unwrap();
        assert!(trash.validate_receipt("entry", true, &proof).is_err());
        std::fs::remove_file(&file).unwrap();
        assert!(trash.validate_receipt("entry", true, &proof).is_err());
        symlink(&source, &file).unwrap();
        assert!(trash.validate_receipt("entry", true, &proof).is_err());
        std::fs::remove_file(&file).unwrap();
        std::fs::write(&file, b"data").unwrap();
        let fresh = trash
            .publish_checked("receipt", "entry", Path::new("/source"), true, &hashes)
            .unwrap();
        std::fs::write(root.join("info/entry.trashinfo"), b"altered").unwrap();
        assert!(trash.validate_receipt("entry", true, &fresh).is_err());
    }
}
