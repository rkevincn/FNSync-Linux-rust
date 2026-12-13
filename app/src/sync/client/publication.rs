//! Cooperative publication exclusion shared by clients watching the same NAS path.
//! A failed or ambiguous acquisition never grants ownership. A crashed holder
//! leaves a visible-to-the-administrator lock for explicit recovery.
use super::{uuid, RemoteFile, SyncClient};
use crate::sync::{gateway::Endpoint, remote::digest};

const PREFIX: &str = ".fnsync-publish-";
const UNCONFIRMED: &str = "NAS 提交结果待核实，已保留提交锁";

pub(crate) fn unconfirmed_publication(error: &str) -> bool {
    error.contains(UNCONFIRMED)
}

pub(crate) fn is_publication_artifact(name: &str) -> bool {
    name.strip_prefix(PREFIX).is_some_and(|hash| {
        hash.len() == 64
            && hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

fn is_owner_marker(name: &str) -> bool {
    name.strip_prefix("owner-").is_some_and(|id| {
        id.len() == 36 && id.bytes().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) { byte == b'-' } else { byte.is_ascii_hexdigit() }
        })
    })
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct PublicationLock {
    pub(super) path: String,
    pub(super) owner: String,
}

impl PublicationLock {
    pub(super) fn new(target: &str) -> Result<Self, String> {
        let (parent, name) = target.rsplit_once('/').ok_or("提交目标缺少父目录")?;
        Ok(Self {
            path: format!("{parent}/{PREFIX}{}", digest(name.as_bytes())),
            owner: format!("owner-{}", uuid()?),
        })
    }
    fn marker(&self) -> String {
        format!("{}/{}", self.path, self.owner)
    }
    fn check_entries(&self, entries: &[RemoteFile], children: &[RemoteFile]) -> Result<(), String> {
        if entries.len() != 1
            || !entries[0].is_dir
            || entries[0].name != self.owner
            || !children.is_empty()
        {
            return Err(format!(
                "提交锁内容或持有者已变化，保留目录供检查：{}",
                self.path
            ));
        }
        Ok(())
    }
    pub(super) fn check(&self, client: &mut SyncClient) -> Result<(), String> {
        let entries = client.login.list(&self.path)?;
        let children = client.login.list(&self.marker())?;
        self.check_entries(&entries, &children)
    }
    pub(super) fn release(&self, client: &mut SyncClient) -> Result<(), String> {
        if client.needs_reconnect() {
            client.renew_sync_session()?;
        }
        self.check(client)?;
        self.delete_verified(client)
    }

    pub(super) fn release_if_owned(&self, client: &mut SyncClient) -> Result<(), String> {
        if client.needs_reconnect() {
            client.renew_sync_session()?;
        }
        let (parent, name) = self.path.rsplit_once('/').ok_or("提交锁缺少父目录")?;
        if !client.login.list(parent)?.iter().any(|file| file.name == name) {
            client.local_journal()?.finish_owner(&self.owner)?;
            return Ok(());
        }
        let entries = client.login.list(&self.path)?;
        if let [owner] = entries.as_slice() {
            if owner.is_dir && owner.name != self.owner && is_owner_marker(&owner.name) {
                client.local_journal()?.finish_owner(&self.owner)?;
                return Ok(());
            }
        }
        let children = if entries.iter().any(|file| file.name == self.owner && file.is_dir) {
            client.login.list(&self.marker())?
        } else {
            Vec::new()
        };
        self.check_entries(&entries, &children)?;
        self.delete_verified(client)
    }

    fn delete_verified(&self, client: &mut SyncClient) -> Result<(), String> {
        // No cooperative writer can populate this directory or take it over.
        // Never retry an ambiguous DELETE: the next owner may already hold it.
        let response = client.request(
            Endpoint::Delete,
            "DELETE",
            &self.path,
            Vec::new(),
            &[],
            4096,
        )?;
        if response.status != 200 {
            return Err(format!(
                "释放提交锁失败：HTTP {}，保留目录供检查：{}",
                response.status, self.path
            ));
        }
        client.local_journal()?.finish_owner(&self.owner)?;
        Ok(())
    }

    /// Only the persisted owner may resume a rename lock. Unknown owners and
    /// an acquisition with a missing owner marker remain closed for recovery.
    pub(super) fn acquire_or_resume(&self, client: &mut SyncClient) -> Result<(), String> {
        let (parent, name) = self.path.rsplit_once('/').ok_or("提交锁缺少父目录")?;
        if client.login.list(parent)?.iter().any(|f| f.name == name) {
            return self.check(client);
        }
        client.mkdir_exclusive(&self.path)?;
        client.mkdir_exclusive(&self.marker())?;
        self.check(client)
    }
}

impl SyncClient {
    fn mkdir_exclusive(&mut self, path: &str) -> Result<(), String> {
        let result = self
            .login
            .account
            .call(
                "file.mkdir",
                serde_json::json!({"path":path.trim_start_matches('/')}),
                false,
            )
            .map_err(|_| format!("无法确认独占目录创建结果，保留目录供检查：{path}"))?;
        if !result.is_ok() || result.errno.is_some_and(|e| e != 0) {
            return Err(format!(
                "NAS 拒绝独占创建（可能有其他设备正在提交），errno={:?}：{path}",
                result.errno
            ));
        }
        Ok(())
    }

    pub(super) fn with_publication_lock<T>(
        &mut self,
        path: &str,
        operation: impl FnOnce(&mut Self) -> Result<T, String>,
    ) -> Result<T, String> {
        crate::traffic::checkpoint().map_err(|e| e.to_string())?;
        self.event.check()?;
        let lock = PublicationLock::new(path)?;
        crate::traffic::finish_cleanup(|| {
            self.mkdir_exclusive(&lock.path)?;
            self.mkdir_exclusive(&lock.marker())?;
            lock.check(self)
        })?;
        if let Err(error)=self.local_journal().and_then(|journal|journal.begin(&lock.owner,path)) {
            let cleanup=crate::traffic::finish_cleanup(||lock.release(self));
            return Err(match cleanup {Ok(())=>error,Err(cleanup)=>format!("{error}；{cleanup}")});
        }
        self.publication_uncertain = false;
        let result = operation(self);
        if std::mem::take(&mut self.publication_uncertain) {
            return Err(format!(
                "{UNCONFIRMED} {}：{}",
                lock.path, result.err().unwrap_or_else(|| "远端状态未确认".into()),
            ));
        }
        match (result, crate::traffic::finish_cleanup(|| lock.release(self))) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(e), Ok(())) => Err(e),
            (Ok(_), Err(e)) => Err(format!("远端操作已完成；{e}")),
            (Err(e), Err(cleanup)) => Err(format!("{e}；{cleanup}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_upload_recovers_rejected_token_and_releases_owned_lock() {
        let Ok(host) = std::env::var("FNSYNC_UPLOAD_RECOVERY_TEST_HOST") else { return; };
        let root = std::env::var("FNSYNC_UPLOAD_RECOVERY_TEST_ROOT").unwrap();
        let mut login = if let Ok(id) = std::env::var("FNSYNC_UPLOAD_RECOVERY_TEST_ACCOUNT") {
            let value: serde_json::Value = serde_json::from_slice(
                &std::fs::read(crate::session::state_path("settings.json")).unwrap()).unwrap();
            let id: u64 = id.parse().unwrap();
            let saved = value["accounts"].as_array().unwrap().iter()
                .find(|account| account["id"].as_u64() == Some(id)).unwrap();
            let account: crate::session::Account = serde_json::from_value(saved.clone()).unwrap();
            assert_eq!(account.target.host, host);
            super::super::AccountAuth::for_account(&account).login().unwrap()
        } else {
            let credentials = std::env::var("FNSYNC_UPLOAD_RECOVERY_TEST_CREDENTIALS").unwrap();
            super::super::LoginSession::login(
                crate::proto::addr::Target { host, port: 5667, https: true },
                std::path::Path::new(&credentials),
            ).unwrap()
        };
        let mut inspected_lock = None;
        if let Ok(file) = std::env::var("FNSYNC_UPLOAD_RECOVERY_INSPECT_FILE") {
            assert!(!file.contains('/'));
            let path = format!("{root}/{file}");
            let lock = PublicationLock::new(&path).unwrap();
            let entries = login.list(&root).unwrap();
            println!("original upload target exists: {}", entries.iter().any(|entry| entry.name == file));
            if entries.iter().any(|entry| format!("{root}/{}", entry.name) == lock.path) {
                let owners = login.list(&lock.path).unwrap();
                println!("original publication lock {}: {}", lock.path, serde_json::to_string(&owners).unwrap());
                for owner in owners.iter().filter(|owner| owner.is_dir && owner.name.starts_with("owner-")) {
                    let children = login.list(&format!("{}/{}", lock.path, owner.name)).unwrap();
                    println!("original owner marker children: {}", children.len());
                }
                if let Ok(owner) = std::env::var("FNSYNC_UPLOAD_RECOVERY_RELEASE_OWNER") {
                    assert!(!entries.iter().any(|entry| entry.name == file), "target now exists; recovery must be reviewed again");
                    assert_eq!(owners.len(), 1);
                    let mtime: u64 = std::env::var("FNSYNC_UPLOAD_RECOVERY_RELEASE_MTIME").unwrap().parse().unwrap();
                    assert_eq!(owners[0].name, owner);
                    assert_eq!(owners[0].mtime, mtime);
                    inspected_lock = Some(PublicationLock { path: lock.path, owner });
                }
            } else {
                println!("original publication lock absent");
            }
        }
        let mut client = SyncClient::connect(login, root.clone()).unwrap();
        if let Some(lock) = inspected_lock {
            // Explicit invocation-only recovery after matching the observed owner
            // and timestamp. release rechecks ownership and empty contents.
            lock.release(&mut client).unwrap();
            assert!(!client.login.list(&root).unwrap().iter().any(|entry| format!("{root}/{}", entry.name) == lock.path));
            println!("released inspected original publication lock");
        }
        let sub = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        client.mkdir(&sub).unwrap();
        let path = format!("{sub}/upload.bin");
        let data = b"upload authentication recovery fixture";
        let mut source = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut source, data).unwrap();
        // Keep a valid control session and watch, but force the first HTTP
        // preflight to receive 401. Recovery must rebuild the data session.
        client.login.info.token = "deliberately-rejected-upload-test-token".into();
        let previous_connection = client.connid;
        let result = client.upload_from(&path, source.path(), 1, None);
        assert!(result.is_ok(), "fixture preserved at {sub}: {result:?}");
        assert_ne!(client.connid, previous_connection, "forced HTTP 401 must rebuild the sync watch");
        assert_eq!(client.download(&path).unwrap(), data);
        let entries = client.login.list(&sub).unwrap();
        assert_eq!(entries.len(), 1, "publication lock leaked in {sub}");
        let current = client.file_stamp(&path, data.len() as u64).unwrap();
        client.remove(&path, &current).unwrap();
        assert!(client.login.list(&sub).unwrap().is_empty());
        client.cleanup_acceptance_root(&sub).unwrap();
    }
    #[test]
    fn only_exact_lock_names_are_reserved() {
        let lock = PublicationLock::new("/vol1/42/share/report.txt").unwrap();
        assert!(is_publication_artifact(
            lock.path.rsplit('/').next().unwrap()
        ));
        assert!(!is_publication_artifact(".fnsync-publish-notes"));
        let file = |name: &str, is_dir| RemoteFile {
            name: name.into(),
            size: 0,
            mtime: 0,
            btim: 0,
            is_dir,
        };
        let owned = [file(&lock.owner, true)];
        assert!(lock.check_entries(&owned, &[]).is_ok());
        assert!(lock
            .check_entries(&[file("owner-other", true)], &[])
            .is_err());
        assert!(lock
            .check_entries(&owned, &[file("user.txt", false)])
            .is_err());
        assert!(lock
            .check_entries(&[file(&lock.owner, true), file("user.txt", false)], &[])
            .is_err());
    }

    #[test]
    fn live_independent_sessions_exclude_writes_and_release() {
        let Ok(host) = std::env::var("FNSYNC_PUBLICATION_TEST_HOST") else {
            return;
        };
        let credentials = std::env::var("FNSYNC_PUBLICATION_TEST_CREDENTIALS").unwrap();
        let root = std::env::var("FNSYNC_PUBLICATION_TEST_ROOT").unwrap();
        let connect = || -> Result<SyncClient, String> {
            let target = crate::proto::addr::Target {
                host: host.clone(),
                port: 5667,
                https: true,
            };
            let login =
                super::super::LoginSession::login(target, std::path::Path::new(&credentials))?;
            SyncClient::connect(login, root.clone())
        };
        let mut a = connect().unwrap();
        let mut b = connect().unwrap();
        let sub = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        a.mkdir_exclusive(&sub).unwrap();
        let path = format!("{sub}/entry");
        let check = (|| -> Result<(), String> {
            let predicted = PublicationLock::new(&path)?;
            a.with_publication_lock(&path, |a| {
                if b.with_publication_lock(&path, |_| Ok(())).is_ok() {
                    return Err("第二个会话获得了同一提交锁".into());
                }
                if b.upload_new(&path, b"unexpected", 1).is_ok() || b.mkdir(&path).is_ok() {
                    return Err("其他会话在持锁期间创建了目标".into());
                }
                if !b.list_at(&sub)?.is_empty() {
                    return Err("提交锁出现在用户目录列表中".into());
                }
                let entries = a.login.list(&sub)?;
                if entries.len() != 1
                    || !entries[0].is_dir
                    || entries[0].name != predicted.path.rsplit('/').next().unwrap()
                {
                    return Err(format!("锁目录未按预期创建，目录条目数 {}", entries.len()));
                }
                Ok(())
            })?;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            b.upload_new(&path, b"base", now)?;
            let original = b.file_stamp(&path, 4)?;
            a.with_publication_lock(&path, |_| {
                if b.upload_update(&path, b"lost", now, &original).is_ok()
                    || b.remove(&path, &original).is_ok()
                {
                    return Err("其他会话在持锁期间修改了目标".into());
                }
                Ok(())
            })?;
            b.upload_update(&path, b"edit", now, &original)?;
            if a.upload_update(&path, b"lost", now, &original).is_ok()
                || a.remove(&path, &original).is_ok()
            {
                return Err("旧基准仍可替换或删除较新版本".into());
            }
            let current = a.file_stamp(&path, 4)?;
            if a.download(&path)? != b"edit" {
                return Err("较新版本在并发更新后被改变".into());
            }
            b.remove(&path, &current)?;
            if !a.login.list(&sub)?.is_empty() {
                return Err("释放后仍有锁目录".into());
            }
            Ok(())
        })();
        // This invocation created the entire unique fixture. On a failed check,
        // report its name for inspection rather than deleting unexpected entries.
        assert!(check.is_ok(), "{sub}: {check:?}");
        a.cleanup_acceptance_root(&sub).unwrap();
    }
}
