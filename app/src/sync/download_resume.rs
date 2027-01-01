//! Durable plain-file downloads via revision-verified range reads.
use super::remote::{RemoteFs, RemoteEntry, TransferStats, RangeError, PREVIEW_BLOCK};
use super::runner::{atomic_write, private_directory, matches_entry};
use serde::{Serialize, Deserialize};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

#[derive(Clone, Serialize, Deserialize)]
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

/// Only a readable record with non-zero progress that does not exceed the
/// expected total, whose fragment length covers the verified prefix, and whose
/// .part actually exists counts as resumable progress. Empty parts, damaged
/// records, oversized progress or uncovered fragments are not pending.
pub(super) fn has_pending(directory: &Path, path: &str) -> bool {
    let key = super::remote::digest(path.as_bytes());
    let resume = directory.join("download-resume");
    let part = resume.join(format!("{key}.part"));
    if !part.is_file() { return false; }
    let Ok(bytes) = std::fs::read(part) else { return false };
    let Ok(data) = std::fs::read(resume.join(format!("{key}.json"))) else { return false };
    let Ok(record) = serde_json::from_slice::<Record>(&data) else { return false };
    if record.verified == 0 { return false; }
    let total = record.expected.size;
    if record.verified > total { return false; }
    if record.verified != total
        && record.verified % u64::from(PREVIEW_BLOCK) != 0 { return false; }
    (bytes.len() as u64) >= record.verified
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
        error_at: Option<(u64, RangeError)>,
        gate: Option<(u64, std::sync::Arc<std::sync::atomic::AtomicBool>)>,
    }
    impl RemoteFs for Ranged {
        fn identity(&self) -> String { self.identity.clone() }
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> { Ok(BTreeMap::from([("a".into(), self.entry.clone())])) }
        fn read_range(&mut self, _: &str, expected: &RemoteEntry, offset: u64, length: u32) -> Result<Vec<u8>, RangeError> {
            if expected != &self.entry { return Err(RangeError::Changed); }
            self.offsets.push(offset);
            if self.offline_at == Some(offset) { return Err(RangeError::Offline); }
            if let Some((at, error)) = self.error_at {
                if at == offset { return Err(error); }
            }
            if let Some((at, release)) = &self.gate {
                if *at == offset {
                    while !release.load(std::sync::atomic::Ordering::Acquire) {
                        std::thread::sleep(std::time::Duration::from_millis(1));
                    }
                }
            }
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
        Ranged { bytes, entry, offline_at: Some(PREVIEW_BLOCK as u64), offsets: vec![], identity: "user/nas/root".into(), delta_fail: false, error_at: None, gate: None }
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
    fn fix026_c08_has_pending_ignores_empty_or_invalid_records() {
        let dir = tempfile::tempdir().unwrap();
        let resume = dir.path().join("download-resume");
        std::fs::create_dir_all(&resume).unwrap();
        let key = digest(b"a");
        let part = resume.join(format!("{key}.part"));
        let json = resume.join(format!("{key}.json"));
        // No files at all: nothing pending.
        assert!(!has_pending(dir.path(), "a"));
        // First-block failure leaves an empty .part without a usable record:
        // it must not show as recoverable progress.
        std::fs::write(&part, b"").unwrap();
        assert!(!has_pending(dir.path(), "a"), "empty part without a record is not pending");
        // A readable record with zero verified progress is not pending either.
        let record = Record { identity: "user/nas/root".into(), expected: remote().entry, verified: 0,
            checksum: String::new() };
        std::fs::write(&json, serde_json::to_vec(&record).unwrap()).unwrap();
        assert!(!has_pending(dir.path(), "a"), "zero verified progress is not pending");
        // A damaged record file is not pending.
        std::fs::write(&json, b"{broken").unwrap();
        assert!(!has_pending(dir.path(), "a"), "corrupt record is not pending");
        // Verified progress beyond the total size is not pending.
        let mut big = record.clone();
        big.verified = 10 * u64::from(PREVIEW_BLOCK);
        std::fs::write(&json, serde_json::to_vec(&big).unwrap()).unwrap();
        assert!(!has_pending(dir.path(), "a"), "progress beyond the total size is not pending");
        // Non-block-aligned fragments that do not cover the whole size are invalid.
        let mut odd = record.clone();
        odd.verified = u64::from(PREVIEW_BLOCK) + 3;
        odd.expected.size = 10 * u64::from(PREVIEW_BLOCK);
        std::fs::write(&json, serde_json::to_vec(&odd).unwrap()).unwrap();
        assert!(!has_pending(dir.path(), "a"), "fragment length not covering progress is not pending");
        // A valid prefix record with matching .part length is pending.
        let mut valid = record;
        valid.verified = u64::from(PREVIEW_BLOCK);
        valid.expected.size = 10 * u64::from(PREVIEW_BLOCK);
        std::fs::write(&json, serde_json::to_vec(&valid).unwrap()).unwrap();
        std::fs::write(&part, vec![b'a'; PREVIEW_BLOCK as usize]).unwrap();
        assert!(has_pending(dir.path(), "a"), "valid verified prefix is pending");
    }

    #[test]
    fn fix026_c08_first_block_failure_leaves_empty_part_without_pending() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("output");
        let mut remote = remote();
        // Fail on the very first block: leaves a .part of length 0 and a
        // record with verified == 0.
        remote.offline_at = Some(0);
        let expected = remote.entry.clone();
        let result = download(&mut remote, &expected, &target, dir.path());
        assert!(result.is_err() || result.as_ref().is_ok_and(|s| s.is_none()));
        assert!(!has_pending(dir.path(), "a"), "empty progress must not display as resumable");
        // A later interruption after real verified progress leaves a resumable prefix.
        remote.offline_at = Some(2 * u64::from(PREVIEW_BLOCK));
        assert!(download(&mut remote, &expected, &target, dir.path()).is_err());
        assert!(has_pending(dir.path(), "a"), "a verified prefix displays as resumable");
        // Finishing the download removes the part and record.
        remote.offline_at = None;
        let stats = download(&mut remote, &expected, &target, dir.path()).unwrap().unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), remote.bytes);
        assert!(stats.wire_bytes > 0);
        assert!(!has_pending(dir.path(), "a"), "completed download leaves nothing pending");
    }

    #[test]
    fn fix026_c08_lock_survives_part_removal_and_blocks_third_opener() {
        let dir = tempfile::tempdir().unwrap();
        let resume = dir.path().join("download-resume");
        std::fs::create_dir_all(&resume).unwrap();
        let key = digest(b"a");
        let lock_path = resume.join(format!("{key}.lock"));
        // A unlocks after use, B keeps the original inode, C reopens the path.
        let first = OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .mode(0o600).custom_flags(libc::O_NOFOLLOW).open(&lock_path).unwrap();
        let owner = ResumeLock::acquire(first).unwrap();
        let second = OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .mode(0o600).custom_flags(libc::O_NOFOLLOW).open(&lock_path).unwrap();
        assert!(ResumeLock::acquire(second.try_clone().unwrap()).is_err(), "held lock must block");
        drop(owner);
        // A unlocked; B (holding the original inode via its own open) acquires
        // it, then C (a fresh open of the same path) must fail to lock.
        let holder = ResumeLock::acquire(second).unwrap();
        let third = OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .mode(0o600).custom_flags(libc::O_NOFOLLOW).open(&lock_path).unwrap();
        assert!(ResumeLock::acquire(third).is_err(), "third opener must be blocked while B holds the lock");
        // After B releases, a fresh open can acquire again.
        drop(holder);
        let fourth = OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .mode(0o600).custom_flags(libc::O_NOFOLLOW).open(&lock_path).unwrap();
        let _reacquired = ResumeLock::acquire(fourth).unwrap();
        // The stable .lock file stays behind; a cleanup of .part/.json keeps it.
        assert!(lock_path.is_file());
    }

    #[test]
    fn fix026_d04_offline_and_pause_keep_the_verified_prefix_resumable() {
        let mut offline_remote = remote();
        offline_remote.offline_at = Some(2 * u64::from(PREVIEW_BLOCK));
        {
            let dir = tempfile::tempdir().unwrap();
            let target = dir.path().join("output");
            let expected = offline_remote.entry.clone();
            let error = download(&mut offline_remote, &expected, &target, dir.path()).unwrap_err();
            assert!(error.contains("下载恢复位置已保留"), "offline: unexpected error {error:?}");
            assert!(has_pending(dir.path(), "a"), "offline: the verified prefix must stay pending");
        }
        // Pause after the first verified block: the checkpoint between blocks
        // surfaces the pause and the verified prefix stays resumable. The
        // second range read blocks on a gate until the pauser observed the
        // committed record, so the ordering is deterministic.
        {
            let dir = tempfile::tempdir().unwrap();
            let target = dir.path().join("output");
            let mut remote = remote();
            remote.offline_at = None;
            let release = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            remote.gate = Some((2 * u64::from(PREVIEW_BLOCK), release.clone()));
            let cancel = std::sync::Arc::new(crate::traffic::Cancellation::default());
            crate::traffic::bind(cancel.clone());
            let trigger = cancel.clone();
            let resume_dir = dir.path().join("download-resume");
            let pauser = std::thread::spawn(move || {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                while std::time::Instant::now() < deadline {
                    let landed = resume_dir.read_dir().is_ok_and(|mut entries| entries.any(|e| {
                        e.is_ok_and(|e| e.path().extension().is_some_and(|x| x == "json"))
                    }));
                    if landed {
                        trigger.pause();
                        release.store(true, std::sync::atomic::Ordering::Release);
                        return;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            });
            let expected = remote.entry.clone();
            let error = download(&mut remote, &expected, &target, dir.path()).unwrap_err();
            assert!(error.contains("暂停") || error.contains("恢复") || error.contains("下载恢复位置已保留"),
                "paused: unexpected error {error:?}");
            assert!(has_pending(dir.path(), "a"), "paused: the verified prefix must stay pending");
            pauser.join().unwrap();
        }
    }

    #[test]
    fn fix026_d04_invalid_content_discards_progress_without_reuse() {
        for error in [RangeError::Invalid, RangeError::Changed, RangeError::Unsupported] {
            let dir = tempfile::tempdir().unwrap();
            let target = dir.path().join("output");
            let mut remote = remote();
            remote.offline_at = None;
            remote.error_at = Some((2 * u64::from(PREVIEW_BLOCK), error));
            let expected = remote.entry.clone();
            let _ = download(&mut remote, &expected, &target, dir.path());
            // Ineffective content is never reusable: no resumable prefix remains.
            assert!(!has_pending(dir.path(), "a"), "{error:?}: stale content must not stay pending");
        }
    }

    #[test]
    fn fix026_d04_denied_keeps_partial_progress_without_network_retry() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("output");
        let mut remote = remote();
        remote.offline_at = None;
        remote.error_at = Some((2 * u64::from(PREVIEW_BLOCK), RangeError::Denied));
        let expected = remote.entry.clone();
        let error = download(&mut remote, &expected, &target, dir.path()).unwrap_err();
        assert!(error.contains("下载权限被拒绝"), "unexpected error: {error:?}");
        // Permission refusal preserves the verified prefix for a later grant,
        // but the loop stops immediately: no further range request happens.
        assert_eq!(remote.offsets.len(), 3, "no extra network retry after a refusal");
        assert!(has_pending(dir.path(), "a"), "the verified prefix survives a permission refusal");
    }

    #[test]
    fn fix026_d04_http_transport_failure_mid_body_is_offline_not_invalid() {
        use std::io::Write as _;
        use std::net::TcpListener;
        // A loopback HTTP server sends a valid 206 header, part of the body,
        // then closes the connection: the transport failure must classify as
        // Offline so any verified prefix stays resumable.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let mut socket = listener.accept().unwrap().0;
            let mut buf = [0u8; 4096];
            let _ = std::io::Read::read(&mut socket, &mut buf);
            let head = "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-7/16\r\nContent-Length: 8\r\nContent-Encoding: identity\r\n\r\n";
            socket.write_all(head.as_bytes()).unwrap();
            socket.write_all(b"four").unwrap();
            socket.shutdown(std::net::Shutdown::Both).unwrap();
        });
        let error = crate::proto::http::get_range(&format!("http://127.0.0.1:{port}/f"), 0, 8, 16, false).unwrap_err();
        server.join().unwrap();
        eprintln!("MIDBODY-DEBUG error={error:?}");
        assert!(matches!(error, RangeError::Offline), "mid-body transport failure must be Offline: {error:?}");
    }

    #[test]
    fn fix026_d04_protocol_violations_remain_invalid() {
        use std::io::Write as _;
        use std::net::TcpListener;
        // Wrong Content-Range header: protocol mismatch is Invalid.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let mut socket = listener.accept().unwrap().0;
            let mut buf = [0u8; 4096];
            let _ = std::io::Read::read(&mut socket, &mut buf);
            let head = "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-7/17\r\nContent-Length: 8\r\n\r\n";
            socket.write_all(head.as_bytes()).unwrap();
            socket.write_all(b"12345678").unwrap();
        });
        let error = crate::proto::http::get_range(&format!("http://127.0.0.1:{port}/f"), 0, 8, 16, false).unwrap_err();
        server.join().unwrap();
        assert!(matches!(error, RangeError::Invalid));
        // More bytes than the declared interval is a protocol violation.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let mut socket = listener.accept().unwrap().0;
            let mut buf = [0u8; 4096];
            let _ = std::io::Read::read(&mut socket, &mut buf);
            let head = "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-7/16\r\nContent-Length: 9\r\n\r\n";
            socket.write_all(head.as_bytes()).unwrap();
            socket.write_all(b"123456789").unwrap();
        });
        let error = crate::proto::http::get_range(&format!("http://127.0.0.1:{port}/f"), 0, 8, 16, false).unwrap_err();
        server.join().unwrap();
        assert!(matches!(error, RangeError::Invalid), "over-length body must be Invalid: {error:?}");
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
