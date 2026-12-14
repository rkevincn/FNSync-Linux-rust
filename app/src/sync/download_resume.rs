//! Durable plain-file downloads via revision-verified range reads.
use super::remote::{RemoteFs, RemoteEntry, TransferStats, RangeError, PREVIEW_BLOCK};
use super::runner::{atomic_write, private_directory, matches_entry};
use serde::{Serialize, Deserialize};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

#[derive(Serialize, Deserialize)]
struct Record { identity: String, expected: RemoteEntry, verified: u64, checksum: String }
fn io(e: std::io::Error) -> String { super::local_error::describe(e) }

struct ResumeLock(File);

impl ResumeLock {
    fn acquire(file: File) -> Result<Self, String> {
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            let error = std::io::Error::last_os_error();
            return Err(if error.kind() == std::io::ErrorKind::WouldBlock {
                "下载恢复正在由另一个读取任务处理".into()
            } else {
                io(error)
            });
        }
        Ok(Self(file))
    }
}

impl Drop for ResumeLock {
    fn drop(&mut self) {
        // A concurrent fork can keep our open file description alive until exec.
        unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN); }
    }
}

fn checksum(context: &ring::digest::Context) -> String {
    context.clone().finish().as_ref().iter().map(|b| format!("{b:02x}")).collect()
}
fn hash_prefix(file: &mut File, length: u64) -> Result<ring::digest::Context, String> {
    file.rewind().map_err(io)?;
    let mut context = ring::digest::Context::new(&ring::digest::SHA256);
    let mut remaining = length;
    let mut bytes = [0u8; 65536];
    while remaining > 0 {
        let read = file.read(&mut bytes[..remaining.min(65536) as usize]).map_err(io)?;
        if read == 0 { return Err("下载恢复记录超过部分文件长度".into()); }
        context.update(&bytes[..read]); remaining -= read as u64;
    }
    Ok(context)
}

pub(super) fn has_pending(directory: &Path, path: &str) -> bool {
    let key = super::remote::digest(path.as_bytes());
    directory.join("download-resume").join(format!("{key}.part")).is_file()
}

pub(super) fn download(remote: &mut dyn RemoteFs, expected: &RemoteEntry,
    destination: &Path, directory: &Path) -> Result<Option<TransferStats>, String> {
    let identity = remote.transfer_identity();
    if identity.is_empty() || expected.is_dir || expected.size == 0 { return Ok(None); }
    let directory = directory.join("download-resume");
    private_directory(&directory)?;
    let key = super::remote::digest(expected.path.as_bytes());
    let metadata = directory.join(format!("{key}.json"));
    let partial = directory.join(format!("{key}.part"));
    let lock = OpenOptions::new().read(true).write(true).create(true).truncate(false)
        .mode(0o600).custom_flags(libc::O_NOFOLLOW).open(directory.join(format!("{key}.lock"))).map_err(io)?;
    let _lock = ResumeLock::acquire(lock)?;
    let restored: Option<Record> = File::open(&metadata).ok().and_then(|f| serde_json::from_reader(f.take(16384)).ok());
    let mut file = OpenOptions::new().read(true).write(true).create(true).truncate(false)
        .mode(0o600).custom_flags(libc::O_NOFOLLOW).open(&partial).map_err(io)?;
    let mut record = restored.filter(|r| r.identity == identity && r.expected == *expected
        && r.verified <= expected.size && (r.verified % u64::from(PREVIEW_BLOCK) == 0 || r.verified == expected.size));
    let mut context = if let Some(r) = &record {
        match hash_prefix(&mut file, r.verified) {
            Ok(context) if checksum(&context) == r.checksum => context,
            _ => { record = None; ring::digest::Context::new(&ring::digest::SHA256) }
        }
    } else { ring::digest::Context::new(&ring::digest::SHA256) };
    let mut record = record.unwrap_or_else(|| Record { identity, expected: expected.clone(), verified: 0, checksum: checksum(&context) });
    file.set_len(record.verified).map_err(io)?;
    file.seek(SeekFrom::Start(record.verified)).map_err(io)?;
    let remove = || -> Result<(), String> {
        for path in [&metadata, &partial] {
            match std::fs::remove_file(path) { Ok(()) => {}, Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}, Err(e) => return Err(io(e)) }
        }
        File::open(&directory).and_then(|f| f.sync_all()).map_err(io)
    };
    let mut wire_bytes = 0;
    while record.verified < expected.size {
        crate::traffic::checkpoint().map_err(io)?;
        let length = (expected.size - record.verified).min(u64::from(PREVIEW_BLOCK)) as u32;
        let bytes = match remote.read_range(&expected.path, expected, record.verified, length) {
            Ok(bytes) if bytes.len() == length as usize => bytes,
            Ok(_) | Err(RangeError::Invalid) => { remove()?; return Err("下载范围校验失败，部分内容已失效".into()); },
            Err(RangeError::Changed) => { remove()?; remote.invalidate_stamp(&expected.path); return Err("下载恢复绑定失效，远端版本已变化".into()); },
            Err(RangeError::Unsupported) => { remove()?; return Ok(None); },
            Err(RangeError::Denied) => return Err("下载权限被拒绝，恢复内容已保留".into()),
            Err(RangeError::Offline) => return Err("io: connection closed；下载恢复位置已保留".into()),
        };
        crate::traffic::download_phase("downloading");
        crate::traffic::download_output(&mut file).write_all(&bytes).map_err(io)?;
        wire_bytes += bytes.len() as u64;
        file.sync_data().map_err(io)?;
        context.update(&bytes);
        record.verified += bytes.len() as u64;
        record.checksum = checksum(&context);
        atomic_write(&metadata, &serde_json::to_vec(&record).map_err(|e| e.to_string())?)?;
    }
    crate::traffic::download_phase("verifying");
    if !matches_entry(&partial, expected)? { remove()?; remote.invalidate_stamp(&expected.path); return Err("下载恢复完整内容签名不符".into()); }
    if remote.stat(&expected.path)?.as_ref() != Some(expected) {
        remove()?; remote.invalidate_stamp(&expected.path); return Err("下载恢复期间远端版本已变化".into());
    }
    std::fs::copy(&partial, destination).map_err(io)?;
    super::runner::restore_mtime(destination, expected.mtime)?;
    File::open(destination).and_then(|f| f.sync_all()).map_err(io)?;
    remove()?;
    Ok(Some(TransferStats { wire_bytes, delta: false }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::remote::{Transfer, digest};
    use std::collections::BTreeMap;
    struct Ranged {
        bytes: Vec<u8>, entry: RemoteEntry, offline_at: Option<u64>, offsets: Vec<u64>, identity: String, delta_fail: bool,
    }
    impl RemoteFs for Ranged {
        fn identity(&self) -> String { self.identity.clone() }
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> { Ok(BTreeMap::from([("a".into(), self.entry.clone())])) }
        fn read_range(&mut self, _: &str, expected: &RemoteEntry, offset: u64, length: u32) -> Result<Vec<u8>, RangeError> {
            if expected != &self.entry { return Err(RangeError::Changed); }
            self.offsets.push(offset);
            if self.offline_at == Some(offset) { return Err(RangeError::Offline); }
            Ok(self.bytes[offset as usize..offset as usize + length as usize].to_vec())
        }
        fn read_to(&mut self, _: &str, _: Option<&Path>, destination: &Path) -> Result<TransferStats, String> {
            assert!(self.delta_fail, "range recovery must not restart the old body");
            std::fs::write(destination, b"incomplete delta").unwrap();
            Err("io: connection closed".into())
        }
        fn read(&mut self, _: &str, _: Option<&[u8]>) -> Result<Transfer, String> { panic!("must use verified ranges") }
        fn write(&mut self, _: &str, _: &[u8], _: Option<&RemoteEntry>) -> Result<TransferStats, String> { panic!("download cannot write NAS") }
        fn mkdir(&mut self, _: &str) -> Result<(), String> { unreachable!() }
        fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> { unreachable!() }
    }
    fn remote() -> Ranged {
        let bytes = vec![b'a'; 2 * PREVIEW_BLOCK as usize + 17];
        let entry = RemoteEntry { content_hash: None, path: "a".into(), is_dir: false, directory_birth_time: None,
            size: bytes.len() as u64, mtime: 1, fingerprint: digest(&super::super::delta::signature(&bytes, 1024)),
            version: 1, content_version: 1, generation: 1,
            server_revision: Some(super::super::remote::ServerRevision { epoch: 2, sync_id: 7 }) };
        Ranged { bytes, entry, offline_at: Some(PREVIEW_BLOCK as u64), offsets: vec![], identity: "user/nas/root".into(), delta_fail: false }
    }
    #[test]
    fn interrupted_delta_download_recovers_as_verified_plain_ranges_in_ordinary_runner() {
        let dir = tempfile::tempdir().unwrap();
        let basis = dir.path().join("basis");
        std::fs::write(&basis, b"old basis").unwrap();
        let mut remote = remote();
        remote.bytes.resize(super::super::remote::PREVIEW_THRESHOLD as usize + 17, b'b');
        remote.entry.size = remote.bytes.len() as u64;
        remote.entry.fingerprint = digest(&super::super::delta::signature(&remote.bytes, 1024));
        remote.delta_fail = true;
        let expected = remote.entry.clone();
        assert!(super::super::runner::verified_download(&mut remote, &expected, Some(&basis), dir.path()).is_err());
        remote.offline_at = None; remote.offsets.clear();
        let (complete, stats) = super::super::runner::verified_download(&mut remote, &expected, Some(&basis), dir.path()).unwrap();
        assert_eq!(std::fs::read(complete).unwrap(), remote.bytes);
        assert_eq!(remote.offsets[0], u64::from(PREVIEW_BLOCK));
        assert_eq!(stats.wire_bytes, expected.size - u64::from(PREVIEW_BLOCK));
        assert_eq!(std::fs::read(basis).unwrap(), b"old basis");
    }

    #[test]
    fn download_retry_can_reacquire_lock_while_an_inherited_descriptor_is_open() {
        let lock = tempfile::NamedTempFile::new().unwrap();
        let file = lock.reopen().unwrap();
        // A duplicate shares the same open file description as a forked child.
        let inherited = file.try_clone().unwrap();
        let owner = ResumeLock::acquire(file).unwrap();
        assert!(ResumeLock::acquire(lock.reopen().unwrap()).is_err());
        drop(owner);
        let _retry = ResumeLock::acquire(lock.reopen().unwrap()).unwrap();
        drop(inherited);
    }

    #[test]
    fn alignment_resumed_download_preserves_verified_remote_mtime() {
        let dir=tempfile::tempdir().unwrap(); let target=dir.path().join("output");
        let mut remote=remote(); let expected=remote.entry.clone();
        assert!(download(&mut remote,&expected,&target,dir.path()).is_err());
        remote.offline_at=None;
        assert!(download(&mut remote,&expected,&target,dir.path()).unwrap().is_some());
        assert_eq!(std::fs::read(&target).unwrap(),remote.bytes);
        assert_eq!(std::fs::metadata(&target).unwrap().modified().unwrap().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs(),1);
    }

    #[test]
    fn interrupted_download_resumes_verified_bytes_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("output");
        let mut remote = remote();
        let expected = remote.entry.clone();
        assert!(download(&mut remote, &expected, &target, dir.path()).is_err());
        assert!(!target.exists());
        remote.offline_at = None;
        remote.offsets.clear();
        let stats = download(&mut remote, &expected, &target, dir.path()).unwrap().unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), remote.bytes);
        assert_eq!(stats.wire_bytes, expected.size - u64::from(PREVIEW_BLOCK));
        assert_eq!(remote.offsets[0], u64::from(PREVIEW_BLOCK));
    }
    #[test]
    fn download_binding_change_and_corrupt_prefix_restart_from_zero() {
        for change in ["revision", "account", "corrupt"] {
            let dir = tempfile::tempdir().unwrap();
            let target = dir.path().join("output");
            let mut remote = remote();
            let expected = remote.entry.clone();
            assert!(download(&mut remote, &expected, &target, dir.path()).is_err());
            match change {
                "revision" => { remote.entry.version += 1; remote.entry.server_revision.as_mut().unwrap().sync_id += 1; }
                "account" => remote.identity = "other/nas/root".into(),
                _ => {
                    let partial = std::fs::read_dir(dir.path().join("download-resume")).unwrap().map(|e| e.unwrap().path())
                        .find(|p| p.extension().is_some_and(|s| s == "part")).unwrap();
                    std::fs::write(partial, vec![b'x'; PREVIEW_BLOCK as usize]).unwrap();
                }
            }
            remote.offline_at = None; remote.offsets.clear();
            let expected = remote.entry.clone();
            assert!(download(&mut remote, &expected, &target, dir.path()).unwrap().is_some());
            assert_eq!(std::fs::read(target).unwrap(), remote.bytes);
            assert_eq!(remote.offsets[0], 0, "{change}");
        }
    }
}
