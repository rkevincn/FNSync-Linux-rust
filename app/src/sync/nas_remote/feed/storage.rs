//! Incremental local persistence for a verified remote feed.
use super::{Record, RemoteEntry};
use crate::sync::client::uuid;
use rusqlite::{
    params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior,
};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::Path,
    time::{Duration, Instant},
};

const STALE: &str = "远端快照已由另一轮同步更新，请重新读取";
const PENDING_CAPTURE: &str = "remote-feed.pending-sqlite-capture-";
const COMPLETED_CAPTURE: &str = "remote-feed.before-sqlite-captured-";
type Result<T> = std::result::Result<T, String>;

#[derive(Serialize, Deserialize)]
struct Header {
    fingerprint: String,
    epoch: u64,
    cursor: u64,
    full_at: u64,
    requires_full: bool,
    pending: bool,
    local_cursor: Option<crate::sync::client::LocalPublicationCursor>,
    count: usize,
}

impl From<&Record> for Header {
    fn from(record: &Record) -> Self {
        Self {
            fingerprint: record.fingerprint.clone(),
            epoch: record.epoch,
            cursor: record.cursor,
            full_at: record.full_at,
            requires_full: record.requires_full,
            pending: record.pending,
            local_cursor: record.local_cursor.clone(),
            count: record.snapshot.len(),
        }
    }
}

fn error(value: impl std::fmt::Display) -> String {
    format!("远端快照存储失败：{value}")
}
fn valid(path: &str, entry: &RemoteEntry) -> bool {
    crate::sync::remote::valid_observed_relative(path) && entry.path == path
}

struct Guard(File);
impl Drop for Guard {
    fn drop(&mut self) {
        unsafe {
            libc::flock(self.0.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

fn private_file(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .map_err(error)?;
    let metadata = file.metadata().map_err(error)?;
    if !metadata.is_file() || metadata.uid() != unsafe { libc::geteuid() } {
        return Err("远端快照存储不属于当前用户或不是普通文件".into());
    }
    Ok(file)
}

fn locked<T>(path: &Path, work: impl FnOnce() -> Result<T>) -> Result<T> {
    let file = private_file(&path.with_extension("feed-lock"))?;
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        crate::traffic::checkpoint().map_err(error)?;
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
            break;
        }
        let failure = std::io::Error::last_os_error();
        if failure.kind() != std::io::ErrorKind::WouldBlock {
            return Err(error(failure));
        }
        if Instant::now() >= deadline {
            return Err("远端快照正由另一轮同步处理，请稍后重试".into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let _guard = Guard(file);
    work()
}

fn open(path: &Path) -> Result<Connection> {
    let database = path.with_extension("sqlite3");
    let _file = private_file(&database)?;
    let connection = Connection::open_with_flags(
        &database,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(error)?;
    connection
        .busy_timeout(Duration::from_millis(100))
        .map_err(error)?;
    connection.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA synchronous=EXTRA;
        CREATE TABLE IF NOT EXISTS checkpoint (id INTEGER PRIMARY KEY CHECK(id=1), revision TEXT NOT NULL, header BLOB NOT NULL, legacy_hash TEXT);
        CREATE TABLE IF NOT EXISTS entries (path TEXT PRIMARY KEY, entry BLOB NOT NULL) WITHOUT ROWID;").map_err(error)?;
    Ok(connection)
}

fn revision(tx: &Transaction<'_>) -> Result<Option<String>> {
    tx.query_row("SELECT revision FROM checkpoint WHERE id=1", [], |row| {
        row.get(0)
    })
    .optional()
    .map_err(error)
}

fn header(tx: &Transaction<'_>, record: &Record, legacy_hash: Option<&str>) -> Result<String> {
    let revision = uuid()?;
    tx.execute(
        "INSERT INTO checkpoint(id,revision,header,legacy_hash) VALUES(1,?1,?2,?3)
        ON CONFLICT(id) DO UPDATE SET revision=excluded.revision,header=excluded.header",
        params![
            revision,
            serde_json::to_vec(&Header::from(record)).map_err(error)?,
            legacy_hash
        ],
    )
    .map_err(error)?;
    Ok(revision)
}

fn entries(tx: &Transaction<'_>, previous: Option<&Record>, record: &Record) -> Result<()> {
    let previous =
        previous.filter(|old| old.epoch == record.epoch && old.fingerprint == record.fingerprint);
    if previous.is_none() {
        tx.execute("DELETE FROM entries", []).map_err(error)?;
    }
    let mut remove = tx
        .prepare("DELETE FROM entries WHERE path=?1")
        .map_err(error)?;
    if let Some(old) = previous {
        for path in old
            .snapshot
            .keys()
            .filter(|path| !record.snapshot.contains_key(*path))
        {
            remove.execute([path]).map_err(error)?;
        }
    }
    let mut put = tx
        .prepare(
            "INSERT INTO entries(path,entry) VALUES(?1,?2)
        ON CONFLICT(path) DO UPDATE SET entry=excluded.entry",
        )
        .map_err(error)?;
    for (path, entry) in &record.snapshot {
        crate::traffic::checkpoint().map_err(error)?;
        if !valid(path, entry) {
            return Err("远端快照条目路径不一致".into());
        }
        if previous
            .and_then(|old| old.snapshot.get(path))
            .is_some_and(|old| old == entry && old.content_hash == entry.content_hash)
        {
            continue;
        }
        put.execute(params![path, serde_json::to_vec(entry).map_err(error)?])
            .map_err(error)?;
    }
    Ok(())
}

fn finish_capture(path: &Path, directory: &Path, expected: Option<&str>) -> Result<()> {
    let parent = path.parent().ok_or("远端快照缺少父目录")?;
    let captured = directory.join("remote-feed.json");
    let bytes = match fs::read(&captured) {
        Ok(bytes) => bytes,
        // A crash before rename leaves only an unused directory reservation.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(error(e)),
    };
    if Some(crate::sync::remote::digest(&bytes).as_str()) != expected {
        let restore = match fs::hard_link(&captured, path) {
            Ok(()) => String::new(),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => String::new(),
            Err(e) => format!("；恢复活动文件名失败：{e}"),
        };
        File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(error)?;
        return Err(format!(
            "旧版客户端在迁移期间更改远端快照，已保留 {}{restore}",
            captured.display()
        ));
    }
    let suffix = directory
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix(PENDING_CAPTURE))
        .ok_or("远端快照捕获目录无效")?;
    fs::rename(
        directory,
        parent.join(format!("{COMPLETED_CAPTURE}{suffix}")),
    )
    .map_err(error)?;
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(error)
}

fn retire_legacy(path: &Path, bytes: &[u8], after_capture: impl FnOnce()) -> Result<()> {
    let parent = path.parent().ok_or("远端快照缺少父目录")?;
    let directory = tempfile::Builder::new()
        .prefix(PENDING_CAPTURE)
        .tempdir_in(parent)
        .map_err(error)?
        .keep();
    // The legacy client does not use our lock. Capture the exact inode before
    // inspecting it, and retain it even if a writer still holds that inode.
    // Never unlink the active filename after an observation of its contents.
    fs::rename(path, directory.join("remote-feed.json")).map_err(error)?;
    File::open(directory.join("remote-feed.json"))
        .and_then(|file| file.sync_all())
        .map_err(error)?;
    File::open(&directory)
        .and_then(|directory| directory.sync_all())
        .map_err(error)?;
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(error)?;
    after_capture();
    finish_capture(path, &directory, Some(&crate::sync::remote::digest(bytes)))?;
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(error(e)),
        Ok(_) => Err("旧版客户端在迁移期间重新写入远端快照，请停止旧版后重试".into()),
    }
}

fn migrate(connection: &mut Connection, path: &Path) -> Result<()> {
    let imported: Option<String> = connection
        .query_row("SELECT legacy_hash FROM checkpoint WHERE id=1", [], |row| {
            row.get(0)
        })
        .optional()
        .map_err(error)?
        .flatten();
    for entry in fs::read_dir(path.parent().ok_or("远端快照缺少父目录")?).map_err(error)? {
        let entry = entry.map_err(error)?;
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(PENDING_CAPTURE))
        {
            finish_capture(path, &entry.path(), imported.as_deref())?;
        }
    }
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(error(e)),
    };
    let digest = crate::sync::remote::digest(&bytes);
    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(error)?;
    if revision(&tx)?.is_none() {
        let record: Record =
            serde_json::from_slice(&bytes).map_err(|_| "远端快照编码无效，已停止同步")?;
        entries(&tx, None, &record)?;
        header(&tx, &record, Some(&digest))?;
    } else {
        let imported: Option<String> = tx
            .query_row("SELECT legacy_hash FROM checkpoint WHERE id=1", [], |row| {
                row.get(0)
            })
            .map_err(error)?;
        if imported.as_deref() != Some(&digest) {
            return Err("旧版客户端重新写入远端快照，请停止旧版后重试".into());
        }
    }
    tx.commit().map_err(error)?;
    // Keep the source bytes before retiring the legacy filename. A crash
    // between the commit and rename repeats the same idempotent import.
    let backup = path.with_extension(format!("before-sqlite-{digest}.json"));
    match fs::read(&backup) {
        Ok(saved) if saved != bytes => return Err("远端快照迁移备份与原记录不同".into()),
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            crate::sync::runner::atomic_write(&backup, &bytes)?
        }
        Err(e) => return Err(error(e)),
    }
    retire_legacy(path, &bytes, || {})
}

pub(super) fn load(path: &Path) -> Result<(Option<Record>, Option<String>)> {
    locked(path, || {
        let mut connection = open(path)?;
        migrate(&mut connection, path)?;
        let tx = connection.transaction().map_err(error)?;
        let Some(revision) = revision(&tx)? else {
            let count: i64 = tx
                .query_row("SELECT COUNT(*) FROM entries", [], |row| row.get(0))
                .map_err(error)?;
            if count != 0 {
                return Err("远端快照游标缺失，已停止同步".into());
            }
            return Ok((None, None));
        };
        let bytes: Vec<u8> = tx
            .query_row("SELECT header FROM checkpoint WHERE id=1", [], |row| {
                row.get(0)
            })
            .map_err(error)?;
        let h: Header =
            serde_json::from_slice(&bytes).map_err(|_| "远端快照编码无效，已停止同步")?;
        let mut snapshot = std::collections::BTreeMap::new();
        let mut statement = tx
            .prepare("SELECT path,entry FROM entries ORDER BY path")
            .map_err(error)?;
        let mut rows = statement.query([]).map_err(error)?;
        while let Some(row) = rows.next().map_err(error)? {
            crate::traffic::checkpoint().map_err(error)?;
            let path: String = row.get(0).map_err(error)?;
            let bytes: Vec<u8> = row.get(1).map_err(error)?;
            let entry: RemoteEntry =
                serde_json::from_slice(&bytes).map_err(|_| "远端快照条目编码无效，已停止同步")?;
            if !valid(&path, &entry) {
                return Err("远端快照条目路径不一致".into());
            }
            snapshot.insert(path, entry);
        }
        if snapshot.len() != h.count {
            return Err("远端快照条目缺失，已停止同步".into());
        }
        Ok((
            Some(Record {
                fingerprint: h.fingerprint,
                epoch: h.epoch,
                cursor: h.cursor,
                full_at: h.full_at,
                requires_full: h.requires_full,
                pending: h.pending,
                local_cursor: h.local_cursor,
                snapshot,
            }),
            Some(revision),
        ))
    })
}

pub(super) fn save(
    path: &Path,
    expected: Option<&str>,
    previous: Option<&Record>,
    record: &Record,
) -> Result<String> {
    locked(path, || {
        let mut connection = open(path)?;
        migrate(&mut connection, path)?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(error)?;
        if revision(&tx)?.as_deref() != expected {
            return Err(STALE.into());
        }
        entries(&tx, previous, record)?;
        let revision = header(&tx, record, None)?;
        tx.commit().map_err(error)?;
        Ok(revision)
    })
}

pub(super) fn check(path: &Path, expected: Option<&str>) -> Result<()> {
    locked(path, || {
        let mut connection = open(path)?;
        migrate(&mut connection, path)?;
        let tx = connection.transaction().map_err(error)?;
        if revision(&tx)?.as_deref() != expected {
            return Err(STALE.into());
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_writer_during_retirement_keeps_the_new_active_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("remote-feed.json");
        fs::write(&path, b"imported snapshot").unwrap();
        let result = retire_legacy(&path, b"imported snapshot", || {
            crate::sync::runner::atomic_write(&path, b"new legacy snapshot").unwrap();
        });
        assert!(
            result.is_err(),
            "migration accepted a concurrent legacy writer"
        );
        assert_eq!(fs::read(&path).unwrap(), b"new legacy snapshot");
        let captured = fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|candidate| candidate != &path)
            .unwrap();
        assert_eq!(
            fs::read(captured.join("remote-feed.json")).unwrap(),
            b"imported snapshot"
        );
    }

    #[test]
    fn changed_legacy_snapshot_is_preserved_and_restored_without_overwriting_a_new_writer() {
        for concurrent in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("remote-feed.json");
            fs::write(&path, b"changed before capture").unwrap();
            let result = retire_legacy(&path, b"previously imported snapshot", || {
                if concurrent {
                    crate::sync::runner::atomic_write(&path, b"newer active snapshot").unwrap();
                }
            });
            assert!(result.unwrap_err().contains("已保留"));
            let expected = if concurrent {
                b"newer active snapshot".as_slice()
            } else {
                b"changed before capture".as_slice()
            };
            assert_eq!(fs::read(&path).unwrap(), expected);
            let captured = fs::read_dir(dir.path())
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .find(|candidate| candidate != &path)
                .unwrap();
            assert_eq!(
                fs::read(captured.join("remote-feed.json")).unwrap(),
                b"changed before capture"
            );
        }
    }

    #[test]
    fn interrupted_capture_is_rechecked_before_accepting_the_migrated_database() {
        for changed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("remote-feed.json");
            let record = Record {
                fingerprint: "task".into(),
                epoch: 1,
                cursor: 5,
                full_at: 1,
                requires_full: false,
                pending: false,
                local_cursor: None,
                snapshot: Default::default(),
            };
            let bytes = serde_json::to_vec(&record).unwrap();
            crate::sync::runner::atomic_write(&path, &bytes).unwrap();
            assert_eq!(load(&path).unwrap().0.unwrap().cursor, 5);
            let mut newer = record;
            newer.cursor = 6;
            fs::write(
                &path,
                if changed {
                    serde_json::to_vec(&newer).unwrap()
                } else {
                    bytes.clone()
                },
            )
            .unwrap();
            let interrupted = std::panic::catch_unwind(|| {
                let _ = retire_legacy(&path, &bytes, || panic!("fixture crash after capture"));
            });
            assert!(interrupted.is_err());
            assert!(!path.exists());
            if changed {
                assert!(load(&path).unwrap_err().contains("已保留"));
                assert_eq!(
                    fs::read(&path).unwrap(),
                    serde_json::to_vec(&newer).unwrap()
                );
            } else {
                assert_eq!(load(&path).unwrap().0.unwrap().cursor, 5);
                assert!(!path.exists());
            }
        }
    }

    #[test]
    fn unused_capture_reservation_does_not_block_an_uninitialized_database() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join(format!("{PENDING_CAPTURE}fixture"))).unwrap();
        assert!(load(&dir.path().join("remote-feed.json"))
            .unwrap()
            .0
            .is_none());
    }
}
