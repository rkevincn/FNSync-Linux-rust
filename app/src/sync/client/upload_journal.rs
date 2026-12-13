//! Bind a NAS temporary upload to a durable, complete entity identity.
use super::resume::UploadResume;
use crate::sync::remote::RemoteEntry;
use serde::{Deserialize, Serialize};
use std::{fs::File, io::{Read, Seek, Write}, path::PathBuf};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct NativeBase {
    pub entry: RemoteEntry,
    pub hash: String,
}
impl NativeBase {
    pub fn headers(&self) -> Vec<(&'static str, String)> {
        let mut headers = vec![
            ("x-sync-base-hash", self.hash.clone()),
            ("x-sync-base-size", self.entry.size.to_string()),
            ("x-sync-base-meta-size", self.entry.size.to_string()),
            ("x-sync-base-mtime", self.entry.mtime.to_string()),
        ];
        if let Some(revision) = self.entry.server_revision { headers.extend(revision.base_headers()); }
        headers
    }
}

pub(super) fn hash_file(file: &mut File) -> Result<String, String> {
    file.rewind().map_err(crate::sync::local_error::describe)?;
    let mut hash = blake3::Hasher::new();
    let mut bytes = [0; 65536];
    loop {
        crate::traffic::checkpoint().map_err(crate::sync::local_error::describe)?;
        let n = file.read(&mut bytes).map_err(crate::sync::local_error::describe)?;
        if n == 0 { break; }
        hash.update(&bytes[..n]);
    }
    file.rewind().map_err(crate::sync::local_error::describe)?;
    Ok(hash.finalize().to_hex().to_string())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct UploadEntity {
    pub identity: String,
    pub path: String,
    pub connid: u64,
    pub ops: u64,
    pub mtime: u64,
    pub delta: bool,
    pub size: u64,
    pub hash: String,
    pub content_hash: String,
    pub expected: Option<RemoteEntry>,
    pub base: Option<NativeBase>,
}

pub(super) struct UploadJournal { pub file: PathBuf }
#[derive(Serialize, Deserialize)]
struct StoredUpload { schema: u32, entity: UploadEntity, eligible: bool }
impl UploadJournal {
    pub(super) fn pending_connection(directory: &std::path::Path, identity: &str, connid: u64, ops: u64) -> Result<bool, String> {
        let entries = match std::fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(crate::sync::local_error::describe(error)),
        };
        for (index, entry) in entries.enumerate() {
            if index >= 10000 { return Err("上传恢复记录过多，无法安全切换连接".into()); }
            let path = entry.map_err(crate::sync::local_error::describe)?.path();
            if path.extension().is_none_or(|extension| extension != "json") { continue; }
            let Some(record) = (Self { file: path }).read()? else { return Err("上传恢复记录损坏，保留原连接".into()); };
            if record.entity.identity == identity && record.entity.connid == connid && record.entity.ops == ops { return Ok(true); }
        }
        Ok(false)
    }
    pub fn for_entity(entity: &UploadEntity) -> Result<Self, String> {
        let dir = crate::session::config_dir().join("upload-resume");
        std::fs::create_dir_all(&dir).map_err(crate::sync::local_error::describe)?;
        let key = serde_json::to_vec(&(&entity.identity, &entity.path, entity.connid, entity.ops)).map_err(|e| e.to_string())?;
        Ok(Self { file: dir.join(format!("{}.json", crate::sync::remote::digest(&key))) })
    }
    fn read(&self) -> Result<Option<StoredUpload>, String> {
        let file = match File::open(&self.file) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(crate::sync::local_error::describe(error)),
        };
        let mut bytes = Vec::new();
        file.take(65537).read_to_end(&mut bytes).map_err(crate::sync::local_error::describe)?;
        if bytes.len() > 65536 { return Ok(None); }
        Ok(serde_json::from_slice::<StoredUpload>(&bytes).ok().filter(|record| record.schema == 1))
    }
    fn save(&self, record: &StoredUpload) -> Result<(), String> {
        let dir = self.file.parent().ok_or("上传恢复记录缺少目录")?;
        let mut tmp = tempfile::NamedTempFile::new_in(dir).map_err(crate::sync::local_error::describe)?;
        tmp.write_all(&serde_json::to_vec(record).map_err(|e| e.to_string())?).map_err(crate::sync::local_error::describe)?;
        tmp.as_file().sync_all().map_err(crate::sync::local_error::describe)?;
        tmp.persist(&self.file).map_err(|e| crate::sync::local_error::describe(e.error))?;
        File::open(dir).and_then(|file| file.sync_all()).map_err(crate::sync::local_error::describe)
    }
    pub fn prepare(&self, entity: &UploadEntity, offer: &UploadResume, body: &mut File) -> Result<u64, String> {
        let same = self.read()?.is_some_and(|record| record.entity == *entity && record.eligible);
        let offset = if same { offer.verified_offset(body)? } else { 0 };
        // A changed intent must not authorize an old temp after a crash before
        // its zero-offset POST. A clean preflight or explicit partial ACK is needed.
        self.save(&StoredUpload { schema: 1, entity: entity.clone(), eligible: same || offer.offset == 0 })?;
        Ok(offset)
    }
    pub fn acknowledge_partial(&self, entity: &UploadEntity) -> Result<(), String> {
        self.save(&StoredUpload { schema: 1, entity: entity.clone(), eligible: true })
    }
    pub fn clear(&self) -> Result<(), String> {
        match std::fs::remove_file(&self.file) {
            Ok(()) => File::open(self.file.parent().ok_or("上传恢复记录缺少目录")?).and_then(|file| file.sync_all()).map_err(crate::sync::local_error::describe),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(crate::sync::local_error::describe(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    fn entity() -> UploadEntity {
        UploadEntity { identity: "nas/uid=1/root".into(), path: "/root/file".into(), connid: 1, ops: 2,
            mtime: 3, delta: false, size: 6, hash: "whole-entity".into(), content_hash: "whole-content".into(), expected: None, base: None }
    }
    fn body() -> File {
        let mut file = tempfile::tempfile().unwrap(); file.write_all(b"abcnew").unwrap(); file
    }
    fn offer() -> UploadResume {
        UploadResume::from_headers(Some("3"), Some("900150983cd24fb0d6963f7d28e17f72"), None)
    }
    #[test]
    fn journal_restores_only_the_same_complete_entity_after_restart() {
        let dir = tempfile::tempdir().unwrap(); let path = dir.path().join("upload.json");
        let journal = UploadJournal { file: path.clone() };
        assert_eq!(journal.prepare(&entity(), &UploadResume::default(), &mut body()).unwrap(), 0);
        let restarted = UploadJournal { file: path };
        assert_eq!(restarted.prepare(&entity(), &offer(), &mut body()).unwrap(), 3);
    }
    #[test]
    fn journal_cannot_resume_an_unsubmitted_replacement_of_an_old_temp() {
        let dir = tempfile::tempdir().unwrap(); let journal = UploadJournal { file: dir.path().join("upload.json") };
        journal.prepare(&entity(), &UploadResume::default(), &mut body()).unwrap();
        let mut changed = entity(); changed.hash = "changed-outside-md5-window".into();
        assert_eq!(journal.prepare(&changed, &offer(), &mut body()).unwrap(), 0);
        // Crash after persisting intent, before the zero-offset request resets the old NAS temp.
        assert_eq!(journal.prepare(&changed, &offer(), &mut body()).unwrap(), 0);
    }
    #[test]
    fn journal_missing_corrupt_and_cross_account_records_restart() {
        let dir = tempfile::tempdir().unwrap(); let journal = UploadJournal { file: dir.path().join("upload.json") };
        assert_eq!(journal.prepare(&entity(), &offer(), &mut body()).unwrap(), 0);
        std::fs::write(&journal.file, "broken").unwrap();
        assert_eq!(journal.prepare(&entity(), &offer(), &mut body()).unwrap(), 0);
        journal.prepare(&entity(), &UploadResume::default(), &mut body()).unwrap();
        let mut changed = entity(); changed.identity = "nas/uid=2/root".into();
        assert_eq!(journal.prepare(&changed, &offer(), &mut body()).unwrap(), 0);
    }
    #[test]
    fn journal_save_failure_prevents_submission() {
        let dir = tempfile::tempdir().unwrap(); let journal = UploadJournal { file: dir.path().join("missing/upload.json") };
        assert!(journal.prepare(&entity(), &UploadResume::default(), &mut body()).is_err());
    }
    #[test]
    fn sharing_waits_for_pending_upload_bound_to_old_connection() {
        let dir=tempfile::tempdir().unwrap();let first=entity();let journal=UploadJournal {file:dir.path().join("old.json")};
        journal.prepare(&first,&UploadResume::default(),&mut body()).unwrap();
        assert!(UploadJournal::pending_connection(dir.path(),&first.identity,1,2).unwrap());
        assert!(!UploadJournal::pending_connection(dir.path(),"other-nas/uid=2/root",1,2).unwrap());
        assert!(!UploadJournal::pending_connection(dir.path(),&first.identity,9,2).unwrap());
        journal.clear().unwrap();assert!(!UploadJournal::pending_connection(dir.path(),&first.identity,1,2).unwrap());
        std::fs::write(dir.path().join("broken.json"),b"broken").unwrap();
        assert!(UploadJournal::pending_connection(dir.path(),&first.identity,1,2).is_err(),"broken recovery evidence must not authorize migration");
    }

    #[test]
    fn native_full_content_hash_uses_blake3_and_rewinds() {
        use std::io::{Seek, Read};
        let mut file = tempfile::tempfile().unwrap(); file.write_all(b"abc").unwrap();
        assert_eq!(hash_file(&mut file).unwrap(), "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85");
        assert_eq!(file.stream_position().unwrap(), 0);
        let mut bytes = Vec::new(); file.read_to_end(&mut bytes).unwrap(); assert_eq!(bytes, b"abc");
    }
    #[test]
    fn native_base_headers_bind_full_hash_size_mtime_and_u64_revision() {
        let entry: RemoteEntry = serde_json::from_value(serde_json::json!({ "path":"file", "is_dir":false, "size":1048576,
            "mtime":1797100511u64, "fingerprint":"rsync-signature", "version":1797100511u64, "content_version":1797100513u64,
            "generation":0, "server_revision": {"epoch":11137870735350550415u64, "sync_id":4} })).unwrap();
        let base = NativeBase { entry, hash:"dd9bad226ffe7010cba00004893305f247fef24c9a1a9aef7019bd0787bf260e".into() };
        let headers: std::collections::BTreeMap<_,_> = base.headers().into_iter().collect();
        assert_eq!(headers.get("x-sync-base-hash").map(String::as_str), Some("dd9bad226ffe7010cba00004893305f247fef24c9a1a9aef7019bd0787bf260e"));
        assert_eq!(headers.get("x-sync-base-epoch").map(String::as_str), Some("11137870735350550415"));
        assert_eq!(headers.get("x-sync-base-id").map(String::as_str), Some("4"));
        assert_eq!(headers.get("x-sync-base-size").map(String::as_str), Some("1048576"));
        assert_eq!(headers.get("x-sync-base-meta-size").map(String::as_str), Some("1048576"));
        assert_eq!(headers.get("x-sync-base-mtime").map(String::as_str), Some("1797100511"));
    }
    #[test]
    fn journal_rejects_changed_bytes_outside_a_matching_window() {
        use std::io::{Seek, SeekFrom};
        let dir = tempfile::tempdir().unwrap(); let journal = UploadJournal { file: dir.path().join("upload.json") };
        let mut file = tempfile::tempfile().unwrap(); file.write_all(&[b'a'; 4096]).unwrap(); file.write_all(&[b'b'; 4096]).unwrap(); file.write_all(b"suffix").unwrap();
        let mut first = entity(); first.size = 8198; first.hash = hash_file(&mut file).unwrap();
        journal.prepare(&first, &UploadResume::default(), &mut file).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap(); file.write_all(b"x").unwrap();
        let mut changed = first; changed.hash = hash_file(&mut file).unwrap();
        let offered = UploadResume::from_headers(Some("8192"), Some("bdb166b6061ee9331efe719dcee62b41"), None);
        assert_eq!(offered.verified_offset(&mut file).unwrap(), 8192);
        assert_eq!(journal.prepare(&changed, &offered, &mut file).unwrap(), 0);
    }
    #[test]
    fn journal_partial_ack_binds_replacement_and_success_removes_record() {
        let dir = tempfile::tempdir().unwrap(); let journal = UploadJournal { file: dir.path().join("upload.json") };
        assert_eq!(journal.prepare(&entity(), &offer(), &mut body()).unwrap(), 0);
        journal.acknowledge_partial(&entity()).unwrap();
        assert_eq!(journal.prepare(&entity(), &offer(), &mut body()).unwrap(), 3);
        journal.clear().unwrap();
        assert!(!journal.file.exists());
        assert_eq!(journal.prepare(&entity(), &offer(), &mut body()).unwrap(), 0);
    }
    #[test]
    fn journal_does_not_treat_malformed_offsets_as_a_clean_temporary_file() {
        let dir = tempfile::tempdir().unwrap(); let journal = UploadJournal { file: dir.path().join("upload.json") };
        for offset in ["bad", "18446744073709551616", "-1", "+3", ""] {
            let bad = UploadResume::from_headers(Some(offset), None, None);
            assert_eq!(journal.prepare(&entity(), &bad, &mut body()).unwrap(), 0);
            assert_eq!(journal.prepare(&entity(), &offer(), &mut body()).unwrap(), 0);
        }
    }
}
