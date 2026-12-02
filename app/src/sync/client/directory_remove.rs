//! Empty directory deletions stay recoverable in the NAS trash. The sync
//! gateway's permanent recursive DELETE is never used for user directories.
use super::{RemoteFile, SyncClient};
use std::time::{Duration, Instant};

fn check_empty(entries: &[RemoteFile]) -> Result<(), String> {
    if entries.is_empty() {
        Ok(())
    } else {
        Err("ENOTEMPTY: NAS 目录仍有内容（含隐藏或排除文件），已保留目录".into())
    }
}

impl SyncClient {
    pub(super) fn remove_empty_directory(&mut self, path: &str, policy: crate::name_experiment::NamePolicySnapshot) -> Result<(), String> {
        self.user_path(path)?;
        let (parent, name) = path.rsplit_once('/').ok_or("目录缺少父路径")?;
        let entries = self.login.list(parent)?;
        let Some(current) = entries.iter().find(|file| file.name == name) else {
            return self.admit_user_mutation(path, policy);
        };
        if !current.is_dir { return Err("删除前远端目录已被文件替换，保留冲突内容".into()); }
        // Use the unfiltered listing: publication locks and excluded files count.
        check_empty(&self.login.list(path)?)?;
        crate::traffic::checkpoint().map_err(|e| e.to_string())?;
        self.admit_user_mutation(path, policy)?;
        self.publication_uncertain = true;
        let result = self.login.account.call("file.rm", serde_json::json!({
            "files": [path.trim_start_matches('/')], "moveToTrashbin": true
        }), false);
        if let Ok(response) = &result {
            if !response.is_ok() || response.errno.is_some_and(|code| code != 0) {
                self.publication_uncertain = false;
                return Err(format!("NAS 回收站删除目录被拒绝：errno={:?}", response.errno));
            }
        }
        // A lost response is not replayed. Only disappearance confirms completion.
        crate::traffic::finish_cleanup(|| {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if !self.login.list(parent)?.iter().any(|file| file.name == name) {
                    self.publication_uncertain = false;
                    return Ok(());
                }
                if Instant::now() >= deadline {
                    return Err(result.err().unwrap_or_else(|| "目录回收站删除后仍存在".into()));
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directory_removal_checks_unfiltered_children() {
        assert!(check_empty(&[]).is_ok());
        for name in ["new.txt", ".hidden", ".fnsync-publish-lock"] {
            assert!(check_empty(&[RemoteFile { name: name.into(), size: 0,
                is_dir: false, mtime: 1, btim: 1 }]).is_err());
        }
    }

    #[test]
    fn live_nas_directory_delete_is_recoverable_and_keeps_nonempty_targets() {
        let Ok(account_id) = std::env::var("FNSYNC_DIRECTORY_TEST_ACCOUNT") else { return; };
        let value: serde_json::Value = serde_json::from_slice(
            &std::fs::read(crate::session::state_path("settings.json")).unwrap()).unwrap();
        let saved = value["accounts"].as_array().unwrap().iter()
            .find(|account| account["id"].as_u64() == Some(account_id.parse().unwrap())).unwrap();
        let account: crate::session::Account = serde_json::from_value(saved.clone()).unwrap();
        let login = super::super::AccountAuth::for_account(&account).login().unwrap();
        let root = std::env::var("FNSYNC_DIRECTORY_TEST_ROOT").unwrap();
        let mut client = SyncClient::connect(login, root.clone()).unwrap();
        let test_root = format!("{root}/sync-acceptance-{}", super::super::uuid().unwrap());
        client.mkdir(&test_root).unwrap();
        let folder = format!("{test_root}/1");
        client.mkdir(&folder).unwrap();
        let file = format!("{folder}/.hidden");
        client.upload_new(&file, b"keep until explicitly deleted", 1).unwrap();
        let dir_entry = crate::sync::remote::RemoteEntry { path: folder.clone(), is_dir: true,
            size: 0, mtime: 0, fingerprint: String::new(), version: 0, content_version: 0, generation: 0 };
        assert!(client.remove(&folder, &dir_entry).is_err());
        assert_eq!(client.download(&file).unwrap(), b"keep until explicitly deleted");
        let stamp = client.file_stamp(&file, 29).unwrap();
        client.remove(&file, &stamp).unwrap();
        client.remove(&folder, &dir_entry).unwrap();
        assert!(client.login.list(&test_root).unwrap().is_empty());
        client.cleanup_acceptance_root(&test_root).unwrap();
        println!("isolated NAS directory deletion passed; empty directory moved to NAS trash");
    }
}
