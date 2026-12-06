//! Shared global policy for unverified name extensions.
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    os::fd::AsRawFd,
    path::{Path, PathBuf},
};

struct PolicyControlLock(File);
impl Drop for PolicyControlLock {
    fn drop(&mut self) {
        // flock belongs to the open file description, which a concurrently
        // forked child may inherit until exec. Release ownership explicitly.
        unsafe {
            libc::flock(self.0.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamePolicySnapshot {
    pub enabled: bool,
    pub revision: u64,
}
#[derive(Clone, Debug)]
pub struct NamePolicyRead {
    pub snapshot: NamePolicySnapshot,
    pub diagnostic: Option<String>,
}
#[derive(Clone)]
pub struct NamePolicySource {
    path: PathBuf,
}
pub struct SubmissionPermit {
    snapshot: NamePolicySnapshot,
}
impl SubmissionPermit {
    pub(crate) fn consume(self) -> NamePolicySnapshot {
        self.snapshot
    }
}
#[derive(Clone, Copy)]
pub enum PolicyRequirement {
    Core,
    Experimental,
}
#[derive(Debug)]
pub enum PolicyAdmissionError {
    Changed {
        expected: NamePolicySnapshot,
        actual: NamePolicySnapshot,
    },
    ExperimentalDisabled,
    ReadFailed(String),
    SaveUncertain(String),
}
impl std::fmt::Display for PolicyAdmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Changed { expected, actual } => write!(
                f,
                "名称实验策略已改变：{} → {}",
                expected.revision, actual.revision
            ),
            Self::ExperimentalDisabled => f.write_str("实验性名称处理策略已关闭，未提交新操作"),
            Self::ReadFailed(detail) => write!(f, "名称实验策略读取失败：{detail}"),
            Self::SaveUncertain(detail) => write!(f, "名称实验策略保存结果待核实：{detail}"),
        }
    }
}
#[derive(Debug)]
pub enum PolicySaveOutcome {
    Saved(NamePolicySnapshot),
    NotSaved(String),
    Uncertain(String),
}
#[derive(Serialize, Deserialize)]
pub enum PolicyWriteStage {
    Prepared,
    Replaced,
    Persisted,
}
#[derive(Serialize, Deserialize)]
pub struct PolicyWriteTransaction {
    pub transaction_id: String,
    pub previous: NamePolicySnapshot,
    pub confirmed_request: NamePolicySnapshot,
    pub stage: PolicyWriteStage,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    previous_unverified: bool,
}
#[derive(Serialize, Deserialize)]
struct Config {
    format: u64,
    enabled: bool,
    revision: u64,
}
impl Default for NamePolicySource {
    fn default() -> Self {
        Self::new(crate::session::state_path("name-compatibility.json"))
    }
}
impl NamePolicySource {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }
    fn pending_path(&self) -> PathBuf {
        self.path.with_extension("pending.json")
    }
    fn parent(&self) -> Result<&Path, String> {
        self.path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .ok_or_else(|| "配置文件缺少父目录".into())
    }
    // Readers/admission never wait on a settings writer while a caller owns a
    // connection. The writer never accesses Store or any network connection.
    fn control_lock(&self, flags: libc::c_int) -> Result<PolicyControlLock, String> {
        fs::create_dir_all(self.parent()?).map_err(|e| e.to_string())?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(self.path.with_extension("lock"))
            .map_err(|e| e.to_string())?;
        if unsafe { libc::flock(file.as_raw_fd(), flags) } != 0 {
            return Err(format!(
                "策略控制锁忙或不可用：{}",
                std::io::Error::last_os_error()
            ));
        }
        Ok(PolicyControlLock(file))
    }
    fn disk(&self) -> Result<NamePolicySnapshot, String> {
        let bytes = match fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(NamePolicySnapshot::default())
            }
            Err(e) => return Err(e.to_string()),
        };
        let c: Config = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        if c.format != 1 {
            return Err(format!("不支持的名称策略格式：{}", c.format));
        }
        Ok(NamePolicySnapshot {
            enabled: c.enabled,
            revision: c.revision,
        })
    }
    fn transaction(&self) -> Result<Option<PolicyWriteTransaction>, String> {
        let bytes = match fs::read(self.pending_path()) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.to_string()),
        };
        let t: PolicyWriteTransaction =
            serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        if t.transaction_id.is_empty()
            || if t.previous_unverified {
                t.confirmed_request.revision <= t.previous.revision
            } else {
                t.previous.revision.checked_add(1) != Some(t.confirmed_request.revision)
            }
        {
            return Err("名称策略确认事务无效".into());
        }
        Ok(Some(t))
    }
    fn committed(&self) -> Result<NamePolicySnapshot, PolicyAdmissionError> {
        let pending = self
            .transaction()
            .map_err(PolicyAdmissionError::SaveUncertain)?;
        let value = self.disk().map_err(|detail| {
            if pending.is_some() {
                PolicyAdmissionError::SaveUncertain(detail)
            } else {
                PolicyAdmissionError::ReadFailed(detail)
            }
        })?;
        if let Some(t) = pending {
            if !matches!(t.stage, PolicyWriteStage::Persisted) || value != t.confirmed_request {
                return Err(PolicyAdmissionError::SaveUncertain(
                    "存在未完成的确认保存事务".into(),
                ));
            }
            // A durable successful value is not made uncertain by receipt cleanup.
        }
        Ok(value)
    }
    fn read_committed(&self) -> Result<NamePolicyRead, PolicyAdmissionError> {
        self.committed().map(|snapshot| NamePolicyRead {
            snapshot,
            diagnostic: self
                .pending_path()
                .exists()
                .then(|| "名称策略已保存；确认事务清理待重试".into()),
        })
    }
    pub(crate) fn read_for_settings(&self) -> Result<NamePolicyRead, PolicyAdmissionError> {
        // The settings thread can wait for a writer instead of reporting a busy
        // control lock as a broken configuration.
        let _guard = self
            .control_lock(libc::LOCK_SH)
            .map_err(PolicyAdmissionError::ReadFailed)?;
        self.read_committed()
    }
    pub(crate) fn settings_reconfirmation_available(&self) -> bool {
        let Ok(_guard) = self.control_lock(libc::LOCK_SH) else {
            return false;
        };
        let Ok(value) = self.disk() else {
            return false;
        };
        match self.transaction() {
            Ok(Some(t)) => Self::requires_fresh_confirmation(&t, value),
            Ok(None) => false,
            Err(_) => fs::read(self.pending_path()).is_ok(),
        }
    }
    fn requires_fresh_confirmation(t: &PolicyWriteTransaction, value: NamePolicySnapshot) -> bool {
        value != t.confirmed_request && (value != t.previous || t.previous_unverified)
    }
    pub fn current(&self) -> NamePolicyRead {
        let result = self
            .control_lock(libc::LOCK_SH | libc::LOCK_NB)
            .map_err(PolicyAdmissionError::ReadFailed)
            .and_then(|_guard| self.read_committed());
        result.unwrap_or_else(|error| NamePolicyRead {
            snapshot: NamePolicySnapshot::default(),
            diagnostic: Some(error.to_string()),
        })
    }
    pub fn admit(
        &self,
        expected: NamePolicySnapshot,
        requirement: PolicyRequirement,
    ) -> Result<SubmissionPermit, PolicyAdmissionError> {
        // Keep admission ordered with settings writers. Core can continue on
        // an invalid optional value, but a valid newer view requires preflight.
        let _guard = self
            .control_lock(libc::LOCK_SH | libc::LOCK_NB)
            .map_err(PolicyAdmissionError::ReadFailed)?;
        let actual = match self.committed() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                if matches!(requirement, PolicyRequirement::Core)
                    && matches!(
                        &error,
                        PolicyAdmissionError::ReadFailed(_)
                            | PolicyAdmissionError::SaveUncertain(_)
                    )
                {
                    return Ok(SubmissionPermit { snapshot: expected });
                }
                return Err(error);
            }
        };
        if expected != actual {
            return Err(PolicyAdmissionError::Changed { expected, actual });
        }
        if matches!(requirement, PolicyRequirement::Experimental) && !actual.enabled {
            return Err(PolicyAdmissionError::ExperimentalDisabled);
        }
        Ok(SubmissionPermit { snapshot: actual })
    }
    fn sync_parent(&self) -> Result<(), String> {
        #[cfg(test)]
        tests::before_parent_sync()?;
        File::open(self.parent()?)
            .and_then(|f| f.sync_all())
            .map_err(|e| e.to_string())
    }
    fn write_transaction(&self, transaction: &PolicyWriteTransaction) -> Result<(), String> {
        #[cfg(test)]
        if matches!(transaction.stage, PolicyWriteStage::Persisted) {
            tests::before_receipt_cleanup_io()?;
        }
        let bytes = serde_json::to_vec(transaction).map_err(|e| e.to_string())?;
        let mut temp =
            tempfile::NamedTempFile::new_in(self.parent()?).map_err(|e| e.to_string())?;
        temp.write_all(&bytes)
            .and_then(|_| temp.as_file().sync_all())
            .map_err(|e| e.to_string())?;
        temp.persist(self.pending_path())
            .map_err(|e| e.to_string())?;
        self.sync_parent()
    }
    fn clear_transaction(&self) -> Result<(), String> {
        #[cfg(test)]
        tests::before_receipt_cleanup_io()?;
        match fs::remove_file(self.pending_path()) {
            Ok(()) => self.sync_parent(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.to_string()),
        }
    }
    pub fn save_confirmed(&self, enabled: bool) -> PolicySaveOutcome {
        let _guard = match self.control_lock(libc::LOCK_EX) {
            Ok(g) => g,
            Err(e) => return PolicySaveOutcome::NotSaved(e),
        };
        let journal = self.transaction();
        let previous = match self.disk() {
            Ok(s) => s,
            Err(e) if matches!(journal, Ok(None)) => return PolicySaveOutcome::NotSaved(e),
            Err(e) => return PolicySaveOutcome::Uncertain(e),
        };
        let (previous_unverified, latest_revision) = match journal {
            Ok(None) => (false, previous.revision),
            Ok(Some(t)) if Self::requires_fresh_confirmation(&t, previous) => {
                (true, previous.revision.max(t.confirmed_request.revision))
            }
            Ok(Some(_)) => return PolicySaveOutcome::Uncertain("先核实已有确认保存事务".into()),
            Err(_) => (true, previous.revision),
        };
        if previous_unverified && !enabled {
            return PolicySaveOutcome::Uncertain("已有保存无法核实，需要重新确认".into());
        }
        let Some(revision) = latest_revision.checked_add(1) else {
            let detail = "名称策略 revision 已耗尽".into();
            return if previous_unverified {
                PolicySaveOutcome::Uncertain(detail)
            } else {
                PolicySaveOutcome::NotSaved(detail)
            };
        };
        let request = NamePolicySnapshot { enabled, revision };
        if previous_unverified {
            if let Err(detail) = self.archive_unverified_save() {
                return PolicySaveOutcome::Uncertain(detail);
            }
        }
        let mut t = PolicyWriteTransaction {
            transaction_id: match crate::sync::client::uuid() {
                Ok(id) => id,
                Err(e) if previous_unverified => return PolicySaveOutcome::Uncertain(e),
                Err(e) => return PolicySaveOutcome::NotSaved(e),
            },
            previous,
            confirmed_request: request,
            stage: PolicyWriteStage::Prepared,
            previous_unverified,
        };
        let prepared = (|| -> Result<tempfile::NamedTempFile, String> {
            self.write_transaction(&t)?;
            let bytes = serde_json::to_vec(&Config {
                format: 1,
                enabled,
                revision,
            })
            .map_err(|e| e.to_string())?;
            let mut temp =
                tempfile::NamedTempFile::new_in(self.parent()?).map_err(|e| e.to_string())?;
            temp.write_all(&bytes)
                .and_then(|_| temp.as_file().sync_all())
                .map_err(|e| e.to_string())?;
            Ok(temp)
        })();
        let temp = match prepared {
            Ok(temp) => temp,
            Err(e) => return self.failed_before_replace(e, previous_unverified),
        };
        if let Err(e) = temp.persist(&self.path) {
            return self.failed_before_replace(e.to_string(), previous_unverified);
        }
        if let Err(e) = self.sync_parent() {
            return PolicySaveOutcome::Uncertain(e);
        }
        self.finish_confirmed_save(&mut t)
    }
    fn failed_before_replace(
        &self,
        detail: String,
        previous_unverified: bool,
    ) -> PolicySaveOutcome {
        if previous_unverified {
            // A new journal must never make the unverified original value
            // admissible after a failed or interrupted recovery.
            return PolicySaveOutcome::Uncertain(detail);
        }
        let _ = self.clear_transaction();
        PolicySaveOutcome::NotSaved(detail)
    }
    fn archive_unverified_save(&self) -> Result<(), String> {
        #[derive(Serialize)]
        struct UnverifiedSave {
            config: Option<Vec<u8>>,
            pending: Vec<u8>,
        }
        let config = match fs::read(&self.path) {
            Ok(bytes) => Some(bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.to_string()),
        };
        let pending = fs::read(self.pending_path()).map_err(|e| e.to_string())?;
        let bytes =
            serde_json::to_vec(&UnverifiedSave { config, pending }).map_err(|e| e.to_string())?;
        let mut archive = tempfile::Builder::new()
            .prefix("name-compatibility.recovery-")
            .suffix(".json")
            .tempfile_in(self.parent()?)
            .map_err(|e| e.to_string())?;
        archive
            .write_all(&bytes)
            .and_then(|_| archive.as_file().sync_all())
            .map_err(|e| e.to_string())?;
        archive.keep().map_err(|e| e.to_string())?;
        self.sync_parent()
    }
    fn try_clear_saved_transaction(&self) {
        if let Err(detail) = self.clear_transaction() {
            eprintln!("名称策略已保存；确认事务清理待重试：{detail}");
        }
    }
    fn finish_confirmed_save(&self, t: &mut PolicyWriteTransaction) -> PolicySaveOutcome {
        // The main configuration is already durable. A persisted receipt lets
        // readers use it even if cleanup fails.
        t.stage = PolicyWriteStage::Persisted;
        let marked = self.write_transaction(t);
        if let Err(detail) = &marked {
            eprintln!("名称策略已保存；确认事务标记失败：{detail}");
        }
        self.try_clear_saved_transaction();
        if let Err(detail) = marked {
            // If marking failed before the atomic replacement and cleanup
            // also failed, the remaining Prepared record still gates readers.
            if let Err(error) = self.committed() {
                return PolicySaveOutcome::Uncertain(format!("{detail}; {error}"));
            }
        }
        PolicySaveOutcome::Saved(t.confirmed_request)
    }
    pub fn recheck_save(&self) -> PolicySaveOutcome {
        let _guard = match self.control_lock(libc::LOCK_EX) {
            Ok(g) => g,
            Err(e) => return PolicySaveOutcome::Uncertain(e),
        };
        let mut t = match self.transaction() {
            Ok(Some(t)) => t,
            Ok(None) => {
                return match self.disk() {
                    Ok(s) => PolicySaveOutcome::Saved(s),
                    Err(e) => PolicySaveOutcome::NotSaved(e),
                }
            }
            Err(e) => return PolicySaveOutcome::Uncertain(e),
        };
        let value = match self.disk() {
            Ok(s) => s,
            Err(e) => return PolicySaveOutcome::Uncertain(e),
        };
        if value == t.previous && !t.previous_unverified {
            return match self.clear_transaction() {
                Ok(()) => PolicySaveOutcome::NotSaved("确认的保存未替换原值".into()),
                Err(e) => PolicySaveOutcome::Uncertain(e),
            };
        }
        if value != t.confirmed_request {
            return PolicySaveOutcome::Uncertain("当前配置与确认事务不匹配，原文件已保留".into());
        }
        if matches!(t.stage, PolicyWriteStage::Persisted) {
            self.try_clear_saved_transaction();
            return PolicySaveOutcome::Saved(value);
        }
        if let Err(e) = File::open(&self.path)
            .and_then(|f| f.sync_all())
            .map_err(|e| e.to_string())
            .and_then(|_| self.sync_parent())
        {
            return PolicySaveOutcome::Uncertain(e);
        }
        self.finish_confirmed_save(&mut t)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    thread_local! { static FAIL_PARENT_SYNC: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) }; }
    thread_local! {
        static FAIL_RECEIPT_CLEANUP_IO: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    pub(super) fn before_receipt_cleanup_io() -> Result<(), String> {
        if FAIL_RECEIPT_CLEANUP_IO.get() {
            return Err("injected receipt marking or cleanup I/O failure".into());
        }
        Ok(())
    }

    pub(super) fn before_parent_sync() -> Result<(), String> {
        FAIL_PARENT_SYNC.with(|count| match count.get() {
            Some(1) => {
                count.set(None);
                Err("injected parent fsync failure".into())
            }
            Some(n) => {
                count.set(Some(n - 1));
                Ok(())
            }
            None => Ok(()),
        })
    }

    #[test]
    fn experimental_names_post_replace_save_failure_is_uncertain_until_readonly_recheck() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("name-compatibility.json");
        let source = NamePolicySource::new(path.clone());
        FAIL_PARENT_SYNC.with(|count| count.set(Some(2)));
        let outcome = source.save_confirmed(true);
        FAIL_PARENT_SYNC.with(|count| count.set(None));
        match outcome {
            PolicySaveOutcome::Uncertain(detail) => assert!(!detail.is_empty()),
            other => panic!("not uncertain: {other:?}"),
        }
        let saved: serde_json::Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(saved["enabled"], true);
        assert!(!source.current().snapshot.enabled);
        assert!(matches!(
            source.admit(
                NamePolicySnapshot {
                    enabled: true,
                    revision: 1
                },
                PolicyRequirement::Experimental
            ),
            Err(PolicyAdmissionError::SaveUncertain(_))
        ));
        assert!(matches!(
            source.recheck_save(),
            PolicySaveOutcome::Saved(NamePolicySnapshot {
                enabled: true,
                revision: 1
            })
        ));
        assert!(source.current().snapshot.enabled);
    }

    #[test]
    fn experimental_names_receipt_sync_failure_after_durable_config_keeps_committed_value() {
        for sync in [3, 4] {
            let dir = tempfile::tempdir().unwrap();
            let source = NamePolicySource::new(dir.path().join("name-compatibility.json"));
            // Receipt marking and cleanup run once the main configuration is durable.
            FAIL_PARENT_SYNC.with(|count| count.set(Some(sync)));
            let outcome = source.save_confirmed(true);
            FAIL_PARENT_SYNC.with(|count| count.set(None));
            assert!(
                matches!(
                    outcome,
                    PolicySaveOutcome::Saved(NamePolicySnapshot {
                        enabled: true,
                        revision: 1
                    })
                ),
                "{outcome:?}"
            );
            let committed = source.current();
            assert!(committed.snapshot.enabled);
            assert!(source
                .admit(committed.snapshot, PolicyRequirement::Experimental)
                .is_ok());
        }
    }

    #[test]
    fn experimental_names_readers_share_committed_view_and_writer_stays_exclusive() {
        let d = tempfile::tempdir().unwrap();
        let source = NamePolicySource::new(d.path().join("name-compatibility.json"));
        assert!(matches!(
            source.save_confirmed(true),
            PolicySaveOutcome::Saved(_)
        ));
        let reader = source.control_lock(libc::LOCK_SH | libc::LOCK_NB).unwrap();
        let read = source.current();
        let admission = source.admit(
            NamePolicySnapshot {
                enabled: true,
                revision: 1,
            },
            PolicyRequirement::Experimental,
        );
        drop(reader);
        assert_eq!(
            read.snapshot,
            NamePolicySnapshot {
                enabled: true,
                revision: 1
            },
            "concurrent reader rejected: {:?}",
            read.diagnostic
        );
        assert!(admission.is_ok());
        assert!(matches!(
            source.save_confirmed(false),
            PolicySaveOutcome::Saved(NamePolicySnapshot {
                enabled: false,
                revision: 2
            })
        ));
    }

    #[test]
    fn experimental_names_control_lock_release_is_not_delayed_by_forked_child() {
        let d = tempfile::tempdir().unwrap();
        let source = NamePolicySource::new(d.path().join("name-compatibility.json"));
        assert!(matches!(
            source.save_confirmed(true),
            PolicySaveOutcome::Saved(_)
        ));
        let guard = source.control_lock(libc::LOCK_EX).unwrap();
        let mut ready = [0; 2];
        let mut release = [0; 2];
        assert_eq!(unsafe { libc::pipe(ready.as_mut_ptr()) }, 0);
        assert_eq!(unsafe { libc::pipe(release.as_mut_ptr()) }, 0);
        let child = unsafe { libc::fork() };
        assert!(child >= 0);
        if child == 0 {
            // Only async-signal-safe syscalls run between fork and _exit.
            let mut byte = 1u8;
            unsafe {
                libc::write(ready[1], (&byte as *const u8).cast(), 1);
                libc::read(release[0], (&mut byte as *mut u8).cast(), 1);
                libc::_exit(0);
            }
        }
        let mut byte = 0u8;
        assert_eq!(
            unsafe { libc::read(ready[0], (&mut byte as *mut u8).cast(), 1) },
            1
        );
        drop(guard);
        let read = source.current();
        unsafe {
            libc::write(release[1], (&byte as *const u8).cast(), 1);
            libc::waitpid(child, std::ptr::null_mut(), 0);
            for fd in ready.into_iter().chain(release) {
                libc::close(fd);
            }
        }
        assert_eq!(
            read.snapshot,
            NamePolicySnapshot {
                enabled: true,
                revision: 1
            },
            "parent lock remained held by child: {:?}",
            read.diagnostic
        );
    }

    #[test]
    fn task2_review_fresh_confirmation_preserves_unverified_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("name-compatibility.json");
        let pending = path.with_extension("pending.json");
        let source = NamePolicySource::new(path.clone());
        let original = br#"{"format":1,"enabled":true,"revision":9}"#;
        let receipt = b"corrupt previous receipt";
        fs::write(&path, original).unwrap();
        fs::write(&pending, receipt).unwrap();

        assert!(matches!(
            source.recheck_save(),
            PolicySaveOutcome::Uncertain(_)
        ));
        assert!(!source.current().snapshot.enabled);
        assert_eq!(fs::read(&path).unwrap(), original);
        assert_eq!(fs::read(&pending).unwrap(), receipt);

        let outcome = source.save_confirmed(true);
        assert!(
            matches!(
                outcome,
                PolicySaveOutcome::Saved(NamePolicySnapshot {
                    enabled: true,
                    revision: 10
                })
            ),
            "{outcome:?}"
        );
        assert!(source.current().snapshot.enabled);
        assert!(!pending.exists());
        let archive = fs::read_dir(dir.path())
            .unwrap()
            .map(|item| item.unwrap().path())
            .find(|item| {
                item.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("name-compatibility.recovery-")
            })
            .expect("no preserved original data");
        let recovery: serde_json::Value =
            serde_json::from_slice(&fs::read(archive).unwrap()).unwrap();
        assert_eq!(recovery["config"], serde_json::json!(original.to_vec()));
        assert_eq!(recovery["pending"], serde_json::json!(receipt.to_vec()));
    }

    #[test]
    fn task2_review_failed_reconfirmation_leaves_the_unproven_value_gated() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("name-compatibility.json");
        let pending = path.with_extension("pending.json");
        let source = NamePolicySource::new(path.clone());
        let original = br#"{"format":1,"enabled":true,"revision":9}"#;
        let receipt = br#"{"transaction_id":"old","previous":{"enabled":false,"revision":15},"confirmed_request":{"enabled":true,"revision":16},"stage":"Replaced"}"#;
        fs::write(&path, original).unwrap();
        fs::write(&pending, receipt).unwrap();
        FAIL_PARENT_SYNC.set(Some(2));
        let outcome = source.save_confirmed(true);
        let fault_reached = FAIL_PARENT_SYNC.replace(None).is_none();
        assert!(
            fault_reached,
            "fresh confirmation did not reach journal fsync"
        );
        assert!(matches!(outcome, PolicySaveOutcome::Uncertain(_)));
        assert_eq!(fs::read(&path).unwrap(), original);
        assert!(matches!(
            source.recheck_save(),
            PolicySaveOutcome::Uncertain(_)
        ));
        assert!(!source.current().snapshot.enabled);
        assert!(pending.exists());
        assert!(matches!(
            source.save_confirmed(true),
            PolicySaveOutcome::Saved(NamePolicySnapshot {
                enabled: true,
                revision: 17..
            })
        ));
    }

    #[test]
    fn task2_review_settings_reader_shares_a_read_lock() {
        let dir = tempfile::tempdir().unwrap();
        let source = NamePolicySource::new(dir.path().join("name-compatibility.json"));
        let reader = source.control_lock(libc::LOCK_SH | libc::LOCK_NB).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            tx.send(source.read_for_settings()).unwrap();
        });
        let result = rx.recv_timeout(std::time::Duration::from_secs(1));
        drop(reader);
        worker.join().unwrap();
        assert!(result.unwrap().is_ok());
    }

    #[test]
    fn task2_review_unreadable_config_with_pending_save_is_uncertain() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("name-compatibility.json");
        let pending = path.with_extension("pending.json");
        let source = NamePolicySource::new(path.clone());
        let receipt = br#"{"transaction_id":"confirmed","previous":{"enabled":false,"revision":0},"confirmed_request":{"enabled":true,"revision":1},"stage":"Prepared"}"#;
        fs::write(&path, b"invalid").unwrap();
        fs::write(&pending, receipt).unwrap();

        assert!(matches!(
            source.read_for_settings(),
            Err(PolicyAdmissionError::SaveUncertain(_))
        ));
        assert!(matches!(
            source.admit(
                NamePolicySnapshot {
                    enabled: true,
                    revision: 1
                },
                PolicyRequirement::Experimental
            ),
            Err(PolicyAdmissionError::SaveUncertain(_))
        ));
        assert_eq!(fs::read(path).unwrap(), b"invalid");
        assert_eq!(fs::read(pending).unwrap(), receipt);
    }

    #[test]
    fn task2_review_persisted_receipt_remains_committed_when_cleanup_sync_fails() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("name-compatibility.json");
        let source = NamePolicySource::new(path.clone());
        fs::write(&path, br#"{"format":1,"enabled":true,"revision":1}"#).unwrap();
        fs::write(path.with_extension("pending.json"), br#"{"transaction_id":"confirmed","previous":{"enabled":false,"revision":0},"confirmed_request":{"enabled":true,"revision":1},"stage":"Persisted"}"#).unwrap();

        FAIL_PARENT_SYNC.with(|count| count.set(Some(1)));
        let outcome = source.recheck_save();
        FAIL_PARENT_SYNC.with(|count| count.set(None));
        assert!(matches!(
            outcome,
            PolicySaveOutcome::Saved(NamePolicySnapshot {
                enabled: true,
                revision: 1
            })
        ));
        let committed = source.current();
        assert!(source
            .admit(committed.snapshot, PolicyRequirement::Experimental)
            .is_ok());
    }

    #[test]
    fn task2_review_durable_write_still_blocked_by_prepared_receipt_reports_uncertain() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("name-compatibility.json");
        let source = NamePolicySource::new(path.clone());
        FAIL_RECEIPT_CLEANUP_IO.set(true);
        let outcome = source.save_confirmed(true);
        FAIL_RECEIPT_CLEANUP_IO.set(false);

        assert!(
            matches!(outcome, PolicySaveOutcome::Uncertain(_)),
            "{outcome:?}"
        );
        assert!(matches!(
            source.read_for_settings(),
            Err(PolicyAdmissionError::SaveUncertain(_))
        ));
        assert!(path.with_extension("pending.json").exists());
        assert!(matches!(
            source.recheck_save(),
            PolicySaveOutcome::Saved(NamePolicySnapshot {
                enabled: true,
                revision: 1
            })
        ));
    }

    #[test]
    fn experimental_names_persisted_save_reports_cleanup_without_revoking_enable() {
        let d = tempfile::tempdir().unwrap();
        let source = NamePolicySource::new(d.path().join("name-compatibility.json"));
        fs::write(
            d.path().join("name-compatibility.json"),
            br#"{"format":1,"enabled":true,"revision":1}"#,
        )
        .unwrap();
        fs::write(d.path().join("name-compatibility.pending.json"), br#"{"transaction_id":"confirmed","previous":{"enabled":false,"revision":0},"confirmed_request":{"enabled":true,"revision":1},"stage":"Persisted"}"#).unwrap();
        let read = source.current();
        assert_eq!(
            read.snapshot,
            NamePolicySnapshot {
                enabled: true,
                revision: 1
            }
        );
        assert!(
            read.diagnostic.is_some(),
            "durable-save cleanup failure was hidden"
        );
        assert!(source
            .admit(read.snapshot, PolicyRequirement::Experimental)
            .is_ok());
        assert!(matches!(
            source.recheck_save(),
            PolicySaveOutcome::Saved(NamePolicySnapshot {
                enabled: true,
                revision: 1
            })
        ));
        assert!(source.current().diagnostic.is_none());
    }

    #[test]
    fn experimental_names_policy_reads_missing_saved_and_invalid_without_overwriting() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("name-compatibility.json");
        let source = NamePolicySource::new(path.clone());
        let missing = source.current();
        assert_eq!(
            missing.snapshot,
            NamePolicySnapshot {
                enabled: false,
                revision: 0
            }
        );
        assert!(missing.diagnostic.is_none());
        assert!(!path.exists());
        for (bytes, enabled, revision, error) in [
            (
                r#"{"format":1,"enabled":false,"revision":7}"#,
                false,
                7,
                false,
            ),
            (
                r#"{"format":1,"enabled":true,"revision":8}"#,
                true,
                8,
                false,
            ),
            (
                r#"{"format":2,"enabled":true,"revision":9}"#,
                false,
                0,
                true,
            ),
            (
                r#"{"format":1,"enabled":"true","revision":9}"#,
                false,
                0,
                true,
            ),
            (r#"{"format":1,"enabled":true}"#, false, 0, true),
            ("broken", false, 0, true),
        ] {
            fs::write(&path, bytes).unwrap();
            let read = source.current();
            assert_eq!(read.snapshot, NamePolicySnapshot { enabled, revision });
            assert_eq!(read.diagnostic.is_some(), error);
            assert_eq!(fs::read_to_string(&path).unwrap(), bytes);
        }
    }

    #[test]
    fn experimental_names_policy_confirmation_revisions_are_shared_and_stale_permits_rejected() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("name-compatibility.json");
        let source = NamePolicySource::new(path.clone());
        let other = NamePolicySource::new(path);
        assert!(matches!(
            source.admit(
                NamePolicySnapshot::default(),
                PolicyRequirement::Experimental
            ),
            Err(PolicyAdmissionError::ExperimentalDisabled)
        ));
        let enabled = match source.save_confirmed(true) {
            PolicySaveOutcome::Saved(s) => s,
            _ => panic!("confirmation was not saved"),
        };
        assert_eq!(
            enabled,
            NamePolicySnapshot {
                enabled: true,
                revision: 1
            }
        );
        assert_eq!(other.current().snapshot, enabled);
        assert!(other
            .admit(enabled, PolicyRequirement::Experimental)
            .is_ok());
        assert!(matches!(
            other.save_confirmed(false),
            PolicySaveOutcome::Saved(NamePolicySnapshot {
                enabled: false,
                revision: 2
            })
        ));
        assert!(matches!(
            source.admit(enabled, PolicyRequirement::Experimental),
            Err(PolicyAdmissionError::Changed { .. })
        ));
    }

    #[test]
    fn review_round1_core_admission_rejects_valid_revision_change() {
        let d = tempfile::tempdir().unwrap();
        let source = NamePolicySource::new(d.path().join("name-compatibility.json"));
        let planned = source.current().snapshot;
        assert!(matches!(
            source.save_confirmed(true),
            PolicySaveOutcome::Saved(NamePolicySnapshot {
                enabled: true,
                revision: 1
            })
        ));
        assert!(matches!(
            source.admit(planned, PolicyRequirement::Core),
            Err(PolicyAdmissionError::Changed {
                expected: NamePolicySnapshot {
                    enabled: false,
                    revision: 0
                },
                actual: NamePolicySnapshot {
                    enabled: true,
                    revision: 1
                },
            })
        ));
        assert!(source
            .admit(
                NamePolicySnapshot {
                    enabled: true,
                    revision: 1
                },
                PolicyRequirement::Core
            )
            .is_ok());
    }

    #[test]
    fn review_round1_core_admission_does_not_pass_an_active_writer() {
        let d = tempfile::tempdir().unwrap();
        let source = NamePolicySource::new(d.path().join("name-compatibility.json"));
        let writer = source.control_lock(libc::LOCK_EX).unwrap();
        let admission = source.admit(NamePolicySnapshot::default(), PolicyRequirement::Core);
        drop(writer);
        assert!(matches!(
            admission,
            Err(PolicyAdmissionError::ReadFailed(_))
        ));
        assert!(source
            .admit(NamePolicySnapshot::default(), PolicyRequirement::Core)
            .is_ok());
    }

    #[test]
    fn experimental_names_core_admission_survives_corrupt_and_pending_policy() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("name-compatibility.json");
        let source = NamePolicySource::new(path.clone());
        fs::write(&path, b"broken").unwrap();
        assert!(source
            .admit(NamePolicySnapshot::default(), PolicyRequirement::Core)
            .is_ok());
        assert!(matches!(
            source.admit(
                NamePolicySnapshot::default(),
                PolicyRequirement::Experimental
            ),
            Err(PolicyAdmissionError::ReadFailed(_))
        ));
        fs::write(&path, br#"{"format":1,"enabled":true,"revision":1}"#).unwrap();
        fs::write(d.path().join("name-compatibility.pending.json"), br#"{"transaction_id":"confirmed","previous":{"enabled":false,"revision":0},"confirmed_request":{"enabled":true,"revision":1},"stage":"Replaced"}"#).unwrap();
        assert!(source
            .admit(NamePolicySnapshot::default(), PolicyRequirement::Core)
            .is_ok());
        assert!(!source.current().snapshot.enabled);
        assert!(matches!(
            source.admit(
                NamePolicySnapshot {
                    enabled: true,
                    revision: 1
                },
                PolicyRequirement::Experimental
            ),
            Err(PolicyAdmissionError::SaveUncertain(_))
        ));
        assert!(matches!(
            source.recheck_save(),
            PolicySaveOutcome::Saved(NamePolicySnapshot {
                enabled: true,
                revision: 1
            })
        ));
        assert!(source.current().snapshot.enabled);
    }

    #[test]
    fn experimental_names_policy_recheck_never_invents_or_overwrites_confirmation() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("name-compatibility.json");
        let pending = d.path().join("name-compatibility.pending.json");
        let source = NamePolicySource::new(path.clone());
        assert!(matches!(
            source.recheck_save(),
            PolicySaveOutcome::Saved(NamePolicySnapshot {
                enabled: false,
                revision: 0
            })
        ));
        assert!(!path.exists());
        fs::write(&path, br#"{"format":1,"enabled":false,"revision":9}"#).unwrap();
        fs::write(&pending, br#"{"transaction_id":"confirmed","previous":{"enabled":false,"revision":0},"confirmed_request":{"enabled":true,"revision":1},"stage":"Prepared"}"#).unwrap();
        let original = fs::read(&path).unwrap();
        assert!(matches!(
            source.recheck_save(),
            PolicySaveOutcome::Uncertain(_)
        ));
        assert_eq!(fs::read(&path).unwrap(), original);
        assert!(pending.exists());
        assert!(!source.current().snapshot.enabled);
    }

    #[test]
    fn experimental_names_policy_failed_replace_preserves_previous_and_revision_overflow() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("name-compatibility.json");
        let source = NamePolicySource::new(path.clone());
        fs::write(
            &path,
            br#"{"format":1,"enabled":false,"revision":18446744073709551615}"#,
        )
        .unwrap();
        let original = fs::read(&path).unwrap();
        match source.save_confirmed(true) {
            PolicySaveOutcome::NotSaved(detail) => assert!(!detail.is_empty()),
            other => panic!("not a no-save: {other:?}"),
        }
        assert_eq!(fs::read(&path).unwrap(), original);
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        match source.save_confirmed(true) {
            PolicySaveOutcome::NotSaved(detail) => assert!(!detail.is_empty()),
            other => panic!("not a no-save: {other:?}"),
        }
        assert!(path.is_dir());
    }
}
