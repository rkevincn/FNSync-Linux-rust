//! Empty directory deletions stay recoverable in the NAS trash. The sync
//! gateway's permanent recursive DELETE is never used for user directories.
use super::{RemoteFile, SyncClient};
use crate::sync::remote::RemoteEntry;
use std::time::{Duration, Instant};

fn check_empty(entries: &[RemoteFile]) -> Result<(), String> {
    if entries.is_empty() {
        Ok(())
    } else {
        Err("ENOTEMPTY: NAS 目录仍有内容（含隐藏或排除文件），已保留目录".into())
    }
}

fn check_directory(entry: &RemoteFile, expected: &RemoteEntry) -> Result<(), String> {
    if !entry.is_dir {
        return Err("删除前远端目录已被文件替换，保留冲突内容".into());
    }
    let birth_time = expected.directory_birth_time.filter(|time| *time != 0)
        .ok_or("ESTALE: 删除前无法确认原目录身份，已保留当前目录")?;
    if entry.btim == 0 {
        return Err("ESTALE: 删除前无法确认当前目录身份，已保留目录".into());
    }
    if birth_time != entry.btim {
        return Err("删除前远端目录已被替换，保留当前目录".into());
    }
    Ok(())
}

fn confirm_present_and_empty(
    list: &mut dyn FnMut(&str) -> Result<Vec<RemoteFile>, String>,
    parent: &str,
    name: &str,
    path: &str,
    expected: &RemoteEntry,
) -> Result<bool, String> {
    let Some(current) = list(parent)?.into_iter().find(|file| file.name == name) else {
        return Ok(false);
    };
    check_directory(&current, expected)?;
    // Unfiltered listings retain hidden files, publication locks and excluded entries.
    check_empty(&list(path)?)?;
    Ok(true)
}

impl SyncClient {
    pub(super) fn remove_empty_directory(
        &mut self,
        path: &str,
        expected: &RemoteEntry,
        policy: crate::name_experiment::NamePolicySnapshot,
    ) -> Result<(), String> {
        self.user_path(path)?;
        let (parent, name) = path.rsplit_once('/').ok_or("目录缺少父路径")?;
        if !confirm_present_and_empty(&mut |path| self.login.list(path), parent, name, path, expected)? {
            return self.admit_user_mutation(path, policy);
        }
        crate::traffic::checkpoint().map_err(|e| e.to_string())?;
        self.admit_user_mutation(path, policy)?;
        if !confirm_present_and_empty(&mut |path| self.login.list(path), parent, name, path, expected)? {
            return Ok(());
        }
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
    use crate::sync::{nas_remote::NasRemote, remote::RemoteFs};

    fn live_client() -> Option<SyncClient> {
        let account_id = std::env::var("FNSYNC_DIRECTORY_TEST_ACCOUNT").ok()?;
        let value: serde_json::Value = serde_json::from_slice(
            &std::fs::read(crate::session::state_path("settings.json")).unwrap()).unwrap();
        let saved = value["accounts"].as_array().unwrap().iter()
            .find(|account| account["id"].as_u64() == Some(account_id.parse().unwrap())).unwrap();
        let account: crate::session::Account = serde_json::from_value(saved.clone()).unwrap();
        let login = super::super::AccountAuth::for_account(&account).login().unwrap();
        let root = std::env::var("FNSYNC_DIRECTORY_TEST_ROOT").unwrap();
        Some(SyncClient::connect(login, root).unwrap())
    }

    #[test]
    fn directory_removal_rechecks_children_after_name_admission() {
        use std::collections::VecDeque;
        let folder = || RemoteFile { name: "folder".into(), size: 0, is_dir: true, mtime: 1, btim: 111 };
        let expected = folder().directory_entry("folder".into());
        let mut replies = VecDeque::from([
            ("/root", vec![folder()]),
            ("/root/folder", vec![]),
            ("/root", vec![folder()]),
            ("/root/folder", vec![RemoteFile { name: "late.txt".into(), size: 1, is_dir: false, mtime: 1, btim: 1 }]),
        ]);
        let mut list = |path: &str| {
            let (want, entries) = replies.pop_front().unwrap();
            assert_eq!(path, want);
            Ok(entries)
        };
        assert!(confirm_present_and_empty(&mut list, "/root", "folder", "/root/folder", &expected).unwrap());
        assert!(confirm_present_and_empty(&mut list, "/root", "folder", "/root/folder", &expected).unwrap_err().contains("ENOTEMPTY"));
        assert!(replies.is_empty());
    }

    #[test]
    fn directory_removal_requires_known_birth_time() {
        let current = RemoteFile { name: "folder".into(), size: 0, is_dir: true, mtime: 1, btim: 111 };
        let mut expected = current.directory_entry("folder".into());
        assert!(check_directory(&current, &expected).is_ok());
        for birth in [None, Some(0), Some(222)] {
            expected.directory_birth_time = birth;
            assert!(check_directory(&current, &expected).is_err(), "unknown or changed identity: {birth:?}");
        }
        expected.directory_birth_time = Some(111);
        let missing = RemoteFile { btim: 0, ..current };
        assert!(check_directory(&missing, &expected).is_err());
    }

    #[test]
    fn directory_removal_checks_unfiltered_children() {
        assert!(check_empty(&[]).is_ok());
        for name in ["new.txt", ".hidden", ".fnsync-publish-lock"] {
            assert!(check_empty(&[RemoteFile { name: name.into(), size: 0,
                is_dir: false, mtime: 1, btim: 1 }]).is_err());
        }
    }

    #[test]
    fn live_nas_directory_delete_preserves_same_name_replacement() {
        let Some(mut client) = live_client() else { return; };
        let root = format!("{}/sync-acceptance-{}", client.root(), super::super::uuid().unwrap());
        client.mkdir(&root).unwrap();
        let result = (|| -> Result<(), String> {
            let target = format!("{root}/folder");
            client.mkdir(&target)?;
            let mut remote = NasRemote::new(
                SyncClient::connect(client.login.clone(), root.clone())?,
                Default::default(),
            );
            let expected = remote.stat("folder")?.ok_or("missing original directory")?;
            let original = client.list_at(&root)?.into_iter().find(|file| file.name == "folder")
                .ok_or("missing original directory metadata")?;
            std::thread::sleep(Duration::from_millis(1100));
            let path = format!("{target}/child.txt");
            client.upload_new(&path, b"fixture", 1)?;
            let with_child = client.list_at(&root)?.into_iter().find(|file| file.name == "folder")
                .ok_or("missing directory after child upload")?;
            let child = client.file_stamp(&path, 7)?;
            client.remove(&path, &child)?;
            let after_child = client.list_at(&root)?.into_iter().find(|file| file.name == "folder")
                .ok_or("missing directory after child removal")?;
            let moved = client.login.account.call("file.rename", serde_json::json!({
                "path": target.trim_start_matches('/'), "newName": "original",
            }), false)?;
            if !moved.is_ok() { return Err("failed to move the fixture directory".into()); }
            client.mkdir(&target)?;
            let replacement = client.list_at(&root)?.into_iter().find(|file| file.name == "folder")
                .ok_or("missing replacement directory")?;
            println!("Directory timestamps (mtim, btim): original={:?}, child added={:?}, child removed={:?}, replacement={:?}",
                (original.mtime, original.btim), (with_child.mtime, with_child.btim),
                (after_child.mtime, after_child.btim), (replacement.mtime, replacement.btim));
            let removed = remote.remove("folder", &expected);
            if removed.is_ok() || remote.stat("folder")?.is_none() {
                return Err("the stale directory removal did not preserve the replacement".into());
            }
            Ok(())
        })();
        client.cleanup_acceptance_root(&root).unwrap();
        result.unwrap();
    }

    #[test]
    fn live_nas_directory_delete_is_recoverable_and_keeps_nonempty_targets() {
        let Some(mut client) = live_client() else { return; };
        let test_root = format!("{}/sync-acceptance-{}", client.root(), super::super::uuid().unwrap());
        client.mkdir(&test_root).unwrap();
        let folder = format!("{test_root}/1");
        client.mkdir(&folder).unwrap();
        let file = format!("{folder}/.hidden");
        client.upload_new(&file, b"keep until explicitly deleted", 1).unwrap();
        let dir_entry = client.list_at(&test_root).unwrap().into_iter()
            .find(|entry| entry.name == "1").unwrap().directory_entry(folder.clone());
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
