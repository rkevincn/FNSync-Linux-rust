//! Explicit NAS evidence for the recovered Windows rename constructor.
use super::*;
use crate::sync::gateway::Endpoint;
use std::path::PathBuf;

#[test]
#[ignore = "Requires private NAS credentials; creates and removes only its own UUID fixture"]
fn live_026_native_rename_preserves_an_existing_target() {
    let evidence = PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let (_, _, accounts) = crate::session::load_saved();
    let account = accounts.first().unwrap();
    let auth = AccountAuth::for_account(account);
    let login = auth.login().unwrap();
    let name = format!("sync-acceptance-{}", uuid().unwrap());
    let isolated = format!("{root}/{name}");
    std::fs::write(evidence.join("nas-path.txt"), &isolated).unwrap();
    let mut parent = SyncClient::connect(login.clone(), root.clone()).unwrap();
    let mut connections = std::collections::BTreeSet::from([parent.connid]);
    parent.mkdir_new(&isolated).unwrap();
    let mut client = SyncClient::connect(login.clone(), isolated.clone()).unwrap();
    connections.insert(client.connid);
    let source = format!("{isolated}/source.txt");
    let target = format!("{isolated}/target.txt");
    let result = (|| -> Result<(), String> {
        client.upload_new(&source, b"rename source", 1)?;
        client.upload_new(&target, b"keep target", 1)?;
        let stamp = client.file_stamp(&source, 13)?;
        let mut headers = vec![("x-src", crate::sync::gateway::encode_path(&source)),
            ("x-dst", crate::sync::gateway::encode_path(&target)),
            ("x-sync-no-replace", "1".into())];
        if let Some(version) = stamp.server_revision {
            headers.push(("x-sync-base-epoch", version.epoch.to_string()));
            headers.push(("x-sync-base-id", version.sync_id.to_string()));
        }
        let rejected = client.request(Endpoint::Rename, "POST", &source, Vec::new(), &headers, 4096)?;
        let unchanged = client.download(&source)? == b"rename source" && client.download(&target)? == b"keep target";
        std::fs::write(evidence.join("existing-target.json"), serde_json::to_vec_pretty(&serde_json::json!({
            "status": rejected.status, "body": rejected.text(), "both_originals_preserved": unchanged,
            "source_revision": stamp.server_revision
        })).unwrap()).map_err(|e| e.to_string())?;
        if rejected.status == 200 || !unchanged { return Err("native no-replace did not preserve both originals".into()); }
        let target_stamp = client.file_stamp(&target, 11)?;
        client.remove(&target, &target_stamp)?;
        let accepted = client.request(Endpoint::Rename, "POST", &source, Vec::new(), &headers, 4096)?;
        let source_absent = !client.list()?.iter().any(|file| file.name == "source.txt");
        let target_matches = client.download(&target)? == b"rename source";
        std::fs::write(evidence.join("new-target.json"), serde_json::to_vec_pretty(&serde_json::json!({
            "status": accepted.status, "body": accepted.text(), "source_absent": source_absent,
            "target_content_matches": target_matches
        })).unwrap()).map_err(|e| e.to_string())?;
        if accepted.status != 200 || !source_absent || !target_matches { return Err("native rename did not converge".into()); }

        let policy = crate::name_experiment::NamePolicySource::new(evidence.join("name-policy.json"));
        if !matches!(policy.save_confirmed(true), crate::name_experiment::PolicySaveOutcome::Saved(_)) {
            return Err("could not enable fixture rename policy".into());
        }
        client.set_name_policy_source(policy.clone());
        let renamed = format!("{isolated}/renamed.txt");
        let expected = client.file_stamp(&target, 13)?;
        let (entry, receipt) = client.rename_with_receipt(&target, &renamed, &expected, &crate::model::Filter::default())?;
        if entry.path != "renamed.txt" || client.download(&renamed)? != b"rename source" {
            return Err("production file rename did not verify".into());
        }
        // Replace the adapter while the submitted intent is still on disk.
        // Recovery must observe the result rather than send another mutation.
        client = SyncClient::connect(login.clone(), isolated.clone())?;
        connections.insert(client.connid);
        client.set_name_policy_source(policy.clone());
        let (restored, restored_receipt) = client.rename_with_receipt(&target, &renamed, &expected, &crate::model::Filter::default())?;
        if restored != entry || restored_receipt != receipt { return Err("file rename receipt changed after adapter restart".into()); }
        client.finish_rename(&target, &renamed)?;

        let directory = format!("{isolated}/Music");
        let moved_directory = format!("{isolated}/music");
        client.mkdir_new(&directory)?;
        client.upload_new(&format!("{directory}/child.txt"), b"payload", 1)?;
        let expected = client.list()?.into_iter().find(|file| file.name == "Music")
            .ok_or("directory source absent")?.directory_entry("Music".into());
        let (entry, _) = client.rename_with_receipt(&directory, &moved_directory, &expected, &crate::model::Filter::default())?;
        if !entry.is_dir || entry.path != "music" || client.download(&format!("{moved_directory}/child.txt"))? != b"payload" {
            return Err("production directory rename did not verify".into());
        }
        client.finish_rename(&directory, &moved_directory)?;
        std::fs::write(evidence.join("production-renames.json"), b"{\"file_verified\":true,\"receipt_survived_adapter_restart\":true,\"directory_verified\":true,\"child_content_matches\":true}")
            .map_err(|e| e.to_string())?;
        Ok(())
    })();
    let cleanup = (|| -> Result<(), String> {
        let files = client.list()?;
        if files.iter().any(|file| !matches!((file.name.as_str(), file.is_dir),
            ("source.txt" | "target.txt" | "renamed.txt", false) | ("Music" | "music", true))) {
            return Err("unexpected fixture entry; preserve it".into());
        }
        for file in files {
            let path = format!("{isolated}/{}", file.name);
            if file.is_dir {
                let children = client.list_at(&path)?;
                if children.iter().any(|child| child.is_dir || child.name != "child.txt") { return Err("unexpected directory child; preserve it".into()); }
                for child in children {
                    if client.download(&format!("{path}/{}", child.name))? != b"payload" { return Err("directory child changed; preserve it".into()); }
                }
                continue;
            }
            let bytes = client.download(&path)?;
            if !matches!(bytes.as_slice(), b"rename source" | b"keep target") { return Err("fixture content changed; preserve it".into()); }
        }
        parent.cleanup_acceptance_root(&isolated)?;
        if parent.list()?.iter().any(|file| file.name == name) { return Err("fixture remains".into()); }
        Ok(())
    })();
    drop(client);
    drop(parent);
    let device_cleanup = (|| -> Result<(), String> {
        let form = auth.current_form()?;
        for connection in connections {
            crate::tasks::connection_tests::device_api(&account.target, &form.token, "DELETE", &format!("connid=0x{connection:x}"))?;
        }
        Ok(())
    })();
    std::fs::write(evidence.join("cleanup.json"), serde_json::to_vec_pretty(&serde_json::json!({
        "fixture_removed": cleanup.is_ok(), "own_connection_rows_removed": device_cleanup.is_ok(),
        "fixture_error": cleanup.as_ref().err(), "connection_error": device_cleanup.as_ref().err()
    })).unwrap()).unwrap();
    println!("native rename={result:?}; fixture={cleanup:?}; own connections={device_cleanup:?}");
    result.unwrap();
    cleanup.unwrap();
    device_cleanup.unwrap();
}
