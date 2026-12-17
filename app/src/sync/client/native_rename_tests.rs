//! Explicit NAS evidence for the recovered Windows rename constructor.
use super::*;
use crate::sync::gateway::Endpoint;
use std::path::PathBuf;

fn rename_contract(client: &mut SyncClient, from: &str, to: &str,
    revision: Option<crate::sync::remote::ServerRevision>) -> Result<crate::proto::http::Response, String> {
    let mut headers = vec![("x-src", crate::sync::gateway::encode_path(from)),
        ("x-dst", crate::sync::gateway::encode_path(to)), ("x-sync-no-replace", "1".into())];
    if let Some(revision) = revision {
        headers.push(("x-sync-base-epoch", revision.epoch.to_string()));
        headers.push(("x-sync-base-id", revision.sync_id.to_string()));
    }
    client.request(Endpoint::Rename, "POST", from, Vec::new(), &headers, 4096)
}

#[test]
#[ignore = "Requires private NAS credentials; validates rename plus touch in its own UUID fixture"]
fn live_026_runner_rename_and_touch_keeps_time_after_restart() {
    use crate::sync::{nas_remote::NasRemote, runner::{restore_mtime, Runner}};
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
    parent.mkdir_new(&isolated).unwrap();
    let mut connections = std::collections::BTreeSet::from([parent.connid]);
    let result = (|| -> Result<(), String> {
        let workspace = tempfile::tempdir().map_err(|e| e.to_string())?;
        let local = workspace.path().join("local");
        let state = workspace.path().join("state");
        std::fs::create_dir_all(&local).map_err(|e| e.to_string())?;
        std::fs::write(local.join("Report.txt"), b"rename touch").map_err(|e| e.to_string())?;
        restore_mtime(&local.join("Report.txt"), 1)?;
        let policy = crate::name_experiment::NamePolicySource::new(workspace.path().join("names.json"));
        if !matches!(policy.save_confirmed(true), crate::name_experiment::PolicySaveOutcome::Saved(_)) {
            return Err("fixture policy was not enabled".into());
        }
        let client = SyncClient::connect(login.clone(), isolated.clone())?;
        connections.insert(client.connid);
        let identity = client.identity();
        let mut remote = NasRemote::new(client, crate::model::Filter::default()).persist_stamps(state.join("remote-stamps.json"));
        remote.set_name_policy_source(policy.clone());
        let mut runner = Runner::new(&local, &state, identity.clone(), crate::model::Mode::TwoWay, crate::model::Filter::default())?;
        runner.set_name_policy_source(policy.clone());
        let run = |runner: &mut Runner, remote: &mut NasRemote| {
            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            loop {
                match runner.run(remote) {
                    Err(error) if view_building(&error) && std::time::Instant::now() < deadline =>
                        std::thread::sleep(Duration::from_millis(100)),
                    result => return result,
                }
            }
        };
        let first = run(&mut runner, &mut remote)?;
        if first.failed != 0 || first.uploaded != 1 { return Err(format!("fixture initial sync failed: {:?}", first.errors)); }
        std::fs::rename(local.join("Report.txt"), local.join("report.txt")).map_err(|e| e.to_string())?;
        restore_mtime(&local.join("report.txt"), 2)?;
        runner.invalidate(&crate::watch::Changes { full: true, paths: Default::default(),
            renames: vec![(local.join("Report.txt"), local.join("report.txt"))] });
        let changed = run(&mut runner, &mut remote)?;
        if changed.failed != 0 { return Err(format!("rename plus touch failed: {:?}", changed.errors)); }
        let path = format!("{isolated}/report.txt");
        let stamp = remote.client.file_stamp(&path, 12)?;
        if stamp.mtime != 2 || remote.client.download(&path)? != b"rename touch"
            || remote.client.list()?.iter().any(|file| file.name == "Report.txt") {
            return Err("same-round touch was lost after native rename".into());
        }
        drop(runner);
        drop(remote);
        let client = SyncClient::connect(login.clone(), isolated.clone())?;
        connections.insert(client.connid);
        let mut remote = NasRemote::new(client, crate::model::Filter::default()).persist_stamps(state.join("remote-stamps.json"));
        remote.set_name_policy_source(policy.clone());
        let mut runner = Runner::new(&local, &state, identity, crate::model::Mode::TwoWay, crate::model::Filter::default())?;
        runner.set_name_policy_source(policy);
        let resumed = run(&mut runner, &mut remote)?;
        let local_time = std::fs::metadata(local.join("report.txt")).map_err(|e| e.to_string())?.modified().map_err(|e| e.to_string())?
            .duration_since(UNIX_EPOCH).map_err(|e| e.to_string())?.as_secs();
        if resumed.failed != 0 || resumed.uploaded != 0 || resumed.downloaded != 0 || local_time != 2
            || remote.client.file_stamp(&path, 12)?.mtime != 2 {
            return Err(format!("metadata restart did not converge: {:?}", resumed.errors));
        }
        std::fs::write(evidence.join("rename-touch.json"), serde_json::to_vec_pretty(&serde_json::json!({
            "mtime": stamp.mtime, "local_mtime_after_restart": local_time,
            "changed_uploads": changed.uploaded, "restart_uploads": resumed.uploaded,
            "restart_downloads": resumed.downloaded, "native_content_preserved": true
        })).unwrap()).map_err(|e| e.to_string())?;
        Ok(())
    })();
    let cleanup = (|| -> Result<(), String> {
        for file in parent.login.list(&isolated)? {
            if file.is_dir || !matches!(file.name.as_str(), "Report.txt" | "report.txt")
                || parent.download(&format!("{isolated}/{}", file.name))? != b"rename touch" {
                return Err("unexpected fixture content; preserve it".into());
            }
        }
        parent.cleanup_acceptance_root(&isolated)?;
        if parent.list()?.iter().any(|file| file.name == name) { return Err("fixture remains".into()); }
        Ok(())
    })();
    drop(parent);
    let devices = (|| -> Result<(), String> {
        let form = auth.current_form()?;
        for connection in connections {
            crate::tasks::connection_tests::device_api(&account.target, &form.token, "DELETE", &format!("connid=0x{connection:x}"))?;
        }
        Ok(())
    })();
    std::fs::write(evidence.join("cleanup.json"), serde_json::to_vec_pretty(&serde_json::json!({
        "fixture_removed": cleanup.is_ok(), "own_connection_rows_removed": devices.is_ok(),
        "fixture_error": cleanup.as_ref().err(), "connection_error": devices.as_ref().err()
    })).unwrap()).unwrap();
    println!("rename plus touch={result:?}; fixture={cleanup:?}; own connections={devices:?}");
    result.unwrap();
    cleanup.unwrap();
    devices.unwrap();
}

#[test]
#[ignore = "Requires private NAS credentials; probes only its own cross-directory UUID fixture"]
fn live_026_native_cross_directory_rename_contract() {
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
    let mut client = SyncClient::connect(login, isolated.clone()).unwrap();
    connections.insert(client.connid);
    let source = format!("{isolated}/src/file.bin");
    let target = format!("{isolated}/dst/file.bin");
    let missing_source = format!("{isolated}/src/missing-source.bin");
    let missing_target = format!("{isolated}/missing/file.bin");
    let payload = b"native cross move";
    let existing = b"keep destination";
    let result = (|| -> Result<(), String> {
        client.mkdir_new(&format!("{isolated}/src"))?;
        client.mkdir_new(&format!("{isolated}/dst"))?;
        client.upload_new(&source, payload, 1)?;
        client.upload_new(&target, existing, 1)?;
        let expected = client.file_stamp(&source, payload.len() as u64)?;
        let rejected = rename_contract(&mut client, &source, &target, expected.server_revision)?;
        let preserved = client.download(&source)? == payload && client.download(&target)? == existing;
        std::fs::write(evidence.join("cross-existing-target.json"), serde_json::to_vec_pretty(&serde_json::json!({
            "status": rejected.status, "body": rejected.text(), "both_originals_preserved": preserved
        })).unwrap()).map_err(|e| e.to_string())?;
        if rejected.status != 409 || !preserved { return Err("cross-directory no-replace failed".into()); }

        client.upload_new(&missing_source, payload, 1)?;
        let expected_missing = client.file_stamp(&missing_source, payload.len() as u64)?;
        let missing = rename_contract(&mut client, &missing_source, &missing_target, expected_missing.server_revision)?;
        let source_exists = client.list_at(&format!("{isolated}/src"))?.iter().any(|file| file.name == "missing-source.bin");
        let parent_exists = client.list()?.iter().any(|file| file.is_dir && file.name == "missing");
        let target_exists = parent_exists && client.list_at(&format!("{isolated}/missing"))?.iter().any(|file| file.name == "file.bin");
        let missing_content_preserved = if source_exists { client.download(&missing_source)? == payload }
            else if target_exists { client.download(&missing_target)? == payload } else { false };
        std::fs::write(evidence.join("missing-parent.json"), serde_json::to_vec_pretty(&serde_json::json!({
            "status": missing.status, "body": missing.text(), "source_exists": source_exists,
            "destination_parent_exists": parent_exists, "target_exists": target_exists,
            "content_preserved": missing_content_preserved
        })).unwrap()).map_err(|e| e.to_string())?;
        if !missing_content_preserved || !(source_exists && !target_exists || missing.status == 200 && !source_exists && target_exists) {
            return Err("missing-parent rename has an ambiguous or damaged result".into());
        }

        let target_stamp = client.file_stamp(&target, existing.len() as u64)?;
        client.remove(&target, &target_stamp)?;
        let accepted = rename_contract(&mut client, &source, &target, expected.server_revision)?;
        let source_absent = !client.list_at(&format!("{isolated}/src"))?.iter().any(|file| file.name == "file.bin");
        let actual = client.file_stamp(&target, payload.len() as u64)?;
        let matches = client.download(&target)? == payload && actual.mtime == 1;
        std::fs::write(evidence.join("cross-file.json"), serde_json::to_vec_pretty(&serde_json::json!({
            "status": accepted.status, "body": accepted.text(), "source_absent": source_absent,
            "target_content_and_mtime_match": matches
        })).unwrap()).map_err(|e| e.to_string())?;
        if accepted.status != 200 || !source_absent || !matches { return Err("cross-directory file rename failed".into()); }

        let directory = format!("{isolated}/src/目录");
        let moved = format!("{isolated}/dst/目录");
        client.mkdir_new(&directory)?;
        client.upload_new(&format!("{directory}/child.txt"), b"payload", 1)?;
        let accepted = rename_contract(&mut client, &directory, &moved, None)?;
        let source_absent = !client.list_at(&format!("{isolated}/src"))?.iter().any(|file| file.name == "目录");
        let child_matches = client.download(&format!("{moved}/child.txt"))? == b"payload";
        std::fs::write(evidence.join("cross-directory.json"), serde_json::to_vec_pretty(&serde_json::json!({
            "status": accepted.status, "body": accepted.text(), "source_absent": source_absent,
            "child_content_matches": child_matches
        })).unwrap()).map_err(|e| e.to_string())?;
        if accepted.status != 200 || !source_absent || !child_matches { return Err("cross-directory tree rename failed".into()); }
        Ok(())
    })();
    let cleanup = (|| -> Result<(), String> {
        let mut stack = vec![(isolated.clone(), String::new())];
        while let Some((directory, relative)) = stack.pop() {
            for file in client.login.list(&directory)? {
                let path = format!("{directory}/{}", file.name);
                let relative = if relative.is_empty() { file.name.clone() } else { format!("{relative}/{}", file.name) };
                if file.is_dir {
                    if !matches!(relative.as_str(), "src" | "dst" | "missing" | "src/目录" | "dst/目录") {
                        return Err("unexpected fixture directory; preserve it".into());
                    }
                    stack.push((path, relative));
                } else {
                    let expected: &[&[u8]] = match relative.as_str() {
                        "src/file.bin" | "src/missing-source.bin" | "missing/file.bin" => &[payload],
                        "dst/file.bin" => &[payload, existing],
                        "src/目录/child.txt" | "dst/目录/child.txt" => &[b"payload"],
                        _ => return Err("unexpected fixture file; preserve it".into()),
                    };
                    let content = client.download(&path)?;
                    if !expected.iter().any(|expected| *expected == content) { return Err("fixture file changed; preserve it".into()); }
                }
            }
        }
        parent.cleanup_acceptance_root(&isolated)?;
        if parent.list()?.iter().any(|file| file.name == name) { return Err("fixture remains".into()); }
        Ok(())
    })();
    drop(client);
    drop(parent);
    let devices = (|| -> Result<(), String> {
        let form = auth.current_form()?;
        for connection in connections {
            crate::tasks::connection_tests::device_api(&account.target, &form.token, "DELETE", &format!("connid=0x{connection:x}"))?;
        }
        Ok(())
    })();
    std::fs::write(evidence.join("cleanup.json"), serde_json::to_vec_pretty(&serde_json::json!({
        "fixture_removed": cleanup.is_ok(), "own_connection_rows_removed": devices.is_ok(),
        "fixture_error": cleanup.as_ref().err(), "connection_error": devices.as_ref().err()
    })).unwrap()).unwrap();
    println!("cross-directory contract={result:?}; fixture={cleanup:?}; own connections={devices:?}");
    result.unwrap();
    cleanup.unwrap();
    devices.unwrap();
}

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

#[test]
#[ignore = "Requires private NAS credentials; observes an existing rename temp only in its own UUID fixture"]
fn live_026_native_rename_observes_an_existing_temporary_file() {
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
    let source = format!("{isolated}/source.txt");
    let target = format!("{isolated}/target.txt");
    // Recovered from the native 0x4aedc0 pathname constructor: it appends
    // this suffix to the full basename, including the original extension.
    let temporary = format!("{source}.x17895_SYNC.tmp");
    let source_bytes = b"native rename source payload";
    let temporary_bytes = b"preexisting interrupted temp payload";
    let result = (|| -> Result<(), String> {
        let mut client = SyncClient::connect(login, isolated.clone())?;
        connections.insert(client.connid);
        client.upload_new(&source, source_bytes, 1)?;
        client.upload_new(&temporary, temporary_bytes, 1)?;
        let before = client.login.list(&isolated)?;
        let prepared = before.len() == 2 && before.iter().all(|file| !file.is_dir
            && matches!(file.name.as_str(), "source.txt" | "source.txt.x17895_SYNC.tmp"))
            && client.download(&source)? == source_bytes
            && client.download(&temporary)? == temporary_bytes;
        std::fs::write(evidence.join("temporary-file-before.json"), serde_json::to_vec_pretty(&serde_json::json!({
            "source": source, "target": target, "temporary": temporary,
            "entries": before, "two_distinct_originals_verified": prepared,
            "source_content": String::from_utf8_lossy(source_bytes),
            "temporary_content": String::from_utf8_lossy(temporary_bytes)
        })).unwrap()).map_err(|error| error.to_string())?;
        if !prepared { return Err("temporary collision fixture was not prepared; do not send rename".into()); }
        let expected = client.file_stamp(&source, source_bytes.len() as u64)?;
        // Send exactly one contract call, without the production rename guard
        // or a retry intended to converge an ambiguous mutation.
        let response = rename_contract(&mut client, &source, &target, expected.server_revision);
        let after = client.login.list(&isolated)?;
        let read = |client: &mut SyncClient, file_name: &str| -> Result<Option<Vec<u8>>, String> {
            match after.iter().find(|file| file.name == file_name) {
                Some(file) if file.is_dir => Err(format!("fixture file became a directory: {file_name}")),
                Some(_) => client.download(&format!("{isolated}/{file_name}")).map(Some),
                None => Ok(None),
            }
        };
        let source_content = read(&mut client, "source.txt")?;
        let target_content = read(&mut client, "target.txt")?;
        let temporary_content = read(&mut client, "source.txt.x17895_SYNC.tmp")?;
        let status = response.as_ref().ok().map(|reply| reply.status);
        let overwritten = status == Some(200) && source_content.is_none()
            && target_content.as_deref() == Some(source_bytes.as_slice()) && temporary_content.is_none();
        let rejected_preserved = status.is_some_and(|status| status != 200)
            && source_content.as_deref() == Some(source_bytes.as_slice()) && target_content.is_none()
            && temporary_content.as_deref() == Some(temporary_bytes.as_slice());
        let renamed_preserved = status == Some(200) && source_content.is_none()
            && target_content.as_deref() == Some(source_bytes.as_slice())
            && temporary_content.as_deref() == Some(temporary_bytes.as_slice());
        let preserved = rejected_preserved || renamed_preserved;
        let outcome = if overwritten { "preexisting_temp_overwritten" }
            else if renamed_preserved { "rename_succeeded_temp_preserved" }
            else if rejected_preserved { "rename_rejected_both_originals_preserved" } else { "ambiguous" };
        std::fs::write(evidence.join("temporary-file-after.json"), serde_json::to_vec_pretty(&serde_json::json!({
            "status": status, "body": response.as_ref().ok().map(|reply| reply.text()),
            "request_error": response.as_ref().err(), "entries": after, "outcome": outcome,
            "source_exists": source_content.is_some(), "target_exists": target_content.is_some(),
            "temporary_exists": temporary_content.is_some(),
            "source_content": source_content.as_ref().map(|bytes| String::from_utf8_lossy(bytes).into_owned()),
            "target_content": target_content.as_ref().map(|bytes| String::from_utf8_lossy(bytes).into_owned()),
            "temporary_content": temporary_content.as_ref().map(|bytes| String::from_utf8_lossy(bytes).into_owned()),
            "preexisting_temp_overwritten": overwritten, "both_originals_preserved": preserved
        })).unwrap()).map_err(|error| error.to_string())?;
        if !overwritten && !preserved { return Err("temporary collision has an ambiguous or damaged result".into()); }

        // Recreate only this invocation's known files if the raw native
        // contract consumed them, then exercise the real production adapter.
        if source_content.is_none() { client.upload_new(&source, source_bytes, 1)?; }
        if temporary_content.is_none() { client.upload_new(&temporary, temporary_bytes, 1)?; }
        let guard_target = format!("{isolated}/guard-target.txt");
        if client.login.list(&isolated)?.iter().any(|file| file.name == "guard-target.txt") {
            return Err("production guard target unexpectedly exists; do not submit".into());
        }
        if client.download(&source)? != source_bytes || client.download(&temporary)? != temporary_bytes {
            return Err("production guard originals were not restored; do not submit".into());
        }
        let policy_dir = tempfile::tempdir().map_err(|error| error.to_string())?;
        let policy = crate::name_experiment::NamePolicySource::new(policy_dir.path().join("name-policy.json"));
        if !matches!(policy.save_confirmed(true), crate::name_experiment::PolicySaveOutcome::Saved(_)) {
            return Err("could not enable the isolated production guard policy".into());
        }
        client.set_name_policy_source(policy.clone());
        use crate::sync::rename_types::{CleanupState, LocalObjectIdentity, NoSendReason,
            RenameIntent, RenameKind, RenameOperationId, RenameOutcome};
        let request = RenameIntent {
            id: RenameOperationId(uuid()?), local_current: "source.txt".into(), remote_from: "source.txt".into(),
            to: "guard-target.txt".into(),
            // SyncClient validates the remote route; local object validation
            // belongs to the caller and is not part of this NAS guard probe.
            object: LocalObjectIdentity::Native { device: 0, inode: 0, created: None, changed: (0, 0) },
            expected: client.file_stamp(&source, source_bytes.len() as u64)?, kind: RenameKind::UserRepair,
            remote_parents: Default::default(),
        };
        let guarded = client.attempt_rename(&source, &guard_target, &request,
            policy.current().snapshot, &crate::model::Filter::default());
        let rejected = matches!(&guarded, Ok(RenameOutcome::NotSubmitted {
            reason: NoSendReason::PreflightFailed(detail), cleanup: CleanupState::Complete
        }) if detail.contains("source.txt.x17895_SYNC.tmp"));
        let guard_entries = client.login.list(&isolated)?;
        let guard_source = if guard_entries.iter().any(|file| file.name == "source.txt" && !file.is_dir) {
            Some(client.download(&source)?)
        } else { None };
        let guard_temporary = if guard_entries.iter().any(|file| file.name == "source.txt.x17895_SYNC.tmp" && !file.is_dir) {
            Some(client.download(&temporary)?)
        } else { None };
        let source_preserved = guard_source.as_deref() == Some(source_bytes.as_slice());
        let temporary_preserved = guard_temporary.as_deref() == Some(temporary_bytes.as_slice());
        let guard_target_absent = !guard_entries.iter().any(|file| file.name == "guard-target.txt");
        std::fs::write(evidence.join("temporary-production-guard.json"), serde_json::to_vec_pretty(&serde_json::json!({
            "outcome": format!("{guarded:?}"), "not_submitted_for_temporary_collision": rejected,
            "cleanup_complete": matches!(&guarded, Ok(RenameOutcome::NotSubmitted { cleanup: CleanupState::Complete, .. })),
            "source_preserved": source_preserved, "temporary_preserved": temporary_preserved,
            "guard_target_absent": guard_target_absent, "entries": guard_entries,
            "source_content": guard_source.as_ref().map(|bytes| String::from_utf8_lossy(bytes).into_owned()),
            "temporary_content": guard_temporary.as_ref().map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        })).unwrap()).map_err(|error| error.to_string())?;
        if !rejected || !source_preserved || !temporary_preserved || !guard_target_absent {
            return Err("production temporary guard did not reject without changing the originals".into());
        }
        Ok(())
    })();
    // The fixture client and its writers have been dropped before cleanup.
    // A temp from another invocation is never eligible for this cleanup.
    let cleanup = (|| -> Result<(), String> {
        for file in parent.login.list(&isolated)? {
            if file.is_dir || !matches!(file.name.as_str(),
                "source.txt" | "target.txt" | "guard-target.txt" | "source.txt.x17895_SYNC.tmp") {
                return Err("unexpected fixture entry; preserve it".into());
            }
            let content = parent.download(&format!("{isolated}/{}", file.name))?;
            let known = if file.name == "source.txt.x17895_SYNC.tmp" {
                content == temporary_bytes || content == source_bytes
            } else { content == source_bytes };
            if !known { return Err("fixture content changed; preserve it".into()); }
        }
        let removed = parent.cleanup_acceptance_root(&isolated);
        if !parent.login.list(&root)?.iter().any(|file| file.name == name) { return Ok(()); }
        // Native cleanup can leave the now-empty invocation-owned directory.
        // Only that empty UUID directory is eligible for the control fallback.
        if !parent.login.list(&isolated)?.is_empty() {
            return Err(removed.err().unwrap_or_else(|| "fixture content remains after cleanup; preserve it".into()));
        }
        let control = parent.login.account.call("file.rm", serde_json::json!({
            "files": [isolated.trim_start_matches('/')], "moveToTrashbin": false
        }), false);
        let deadline = std::time::Instant::now() + Duration::from_secs(8);
        loop {
            if !parent.login.list(&root)?.iter().any(|file| file.name == name) { return Ok(()); }
            if std::time::Instant::now() >= deadline {
                return Err(format!("fixture remains after cleanup: native={removed:?}; control_errno={:?}; control_error={:?}",
                    control.as_ref().ok().and_then(|reply| reply.errno), control.as_ref().err()));
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    })();
    drop(parent);
    let devices = (|| -> Result<(), String> {
        let form = auth.current_form()?;
        for connection in connections {
            crate::tasks::connection_tests::device_api(&account.target, &form.token, "DELETE", &format!("connid=0x{connection:x}"))?;
        }
        Ok(())
    })();
    std::fs::write(evidence.join("cleanup.json"), serde_json::to_vec_pretty(&serde_json::json!({
        "fixture_removed": cleanup.is_ok(), "own_connection_rows_removed": devices.is_ok(),
        "fixture_error": cleanup.as_ref().err(), "connection_error": devices.as_ref().err(),
        "probe_error": result.as_ref().err()
    })).unwrap()).unwrap();
    println!("temporary collision={result:?}; fixture={cleanup:?}; own connections={devices:?}");
    result.unwrap();
    cleanup.unwrap();
    devices.unwrap();
}

/// Explicit opt-in only. Select the sole personal share of the signed-in UID.
/// Never use a team share or an existing directory as a test workspace.
#[test]
#[ignore = "Requires one isolated test account and explicit personal folder write consent"]
fn live_026_picker_and_runner_move_after_restart() -> Result<(), String> {
    use crate::sync::{nas_remote::NasRemote, runner::Runner};
    let evidence = PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    let (_, _, accounts) = crate::session::load_saved();
    assert_eq!(accounts.len(), 1);
    let account = &accounts[0];
    assert_eq!(std::env::var("FNSYNC_TEST_PERSONAL_WRITES").as_deref(), Ok(account.target.host.as_str()));
    let auth = AccountAuth::for_account(account);
    let mut login = auth.login()?;
    let roots = login.private_shares()?;
    if roots.len() != 1 || roots[0].split('/').nth(2) != Some(&login.uid().to_string()) {
        return Err("expected exactly one personal root owned by this account".into());
    }
    let name = format!("sync-acceptance-{}", uuid()?);
    let root = &roots[0];
    let isolated = format!("{root}/{name}");
    let mut parent = SyncClient::connect(login.clone(), root.clone())?;
    let mut connections = std::collections::BTreeSet::from([parent.connid]);
    let mut created = false;
    let payload = b"native move after restart";
    let result = (|| -> Result<(), String> {
        parent.mkdir_new(&isolated)?;
        created = true;
        let src = login.create_picker_folder(&isolated, "src")?;
        if !matches!(login.create_picker_folder(&isolated, "src"), Err(e) if e == "folder.exists")
            || src != format!("{isolated}/src") {
            return Err("picker failed to detect an existing subdirectory".into());
        }
        let workspace = tempfile::tempdir().map_err(|e| e.to_string())?;
        let local = workspace.path().join("local");
        let state = workspace.path().join("state");
        std::fs::create_dir_all(local.join("src")).map_err(|e| e.to_string())?;
        std::fs::write(local.join("src/item"), payload).map_err(|e| e.to_string())?;
        let policy = crate::name_experiment::NamePolicySource::new(workspace.path().join("names.json"));
        if !matches!(policy.save_confirmed(true), crate::name_experiment::PolicySaveOutcome::Saved(_)) {
            return Err("fixture policy was not enabled".into());
        }
        let mut open = || -> Result<_, String> {
            let client = SyncClient::connect(login.clone(), isolated.clone())?;
            connections.insert(client.connid);
            let mut runner = Runner::new(&local, &state, client.identity(), crate::model::Mode::TwoWay,
                crate::model::Filter::default())?;
            let mut remote = NasRemote::new(client, crate::model::Filter::default())
                .persist_stamps(state.join("remote-stamps.json"));
            runner.set_name_policy_source(policy.clone());
            remote.set_name_policy_source(policy.clone());
            Ok((runner, remote))
        };
        let run = |runner: &mut Runner, remote: &mut NasRemote| {
            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                match runner.run(remote) {
                    Err(error) if view_building(&error) && Instant::now() < deadline =>
                        std::thread::sleep(Duration::from_millis(100)),
                    result => return result,
                }
            }
        };
        let (mut runner, mut remote) = open()?;
        let first = run(&mut runner, &mut remote)?;
        if first.failed != 0 || first.uploaded != 1 { return Err(format!("initial sync: {:?}", first.errors)); }
        std::fs::create_dir_all(local.join("dst/nested")).map_err(|e| e.to_string())?;
        let pair = (local.join("src/item"), local.join("dst/nested/renamed"));
        std::fs::rename(&pair.0, &pair.1).map_err(|e| e.to_string())?;
        runner.invalidate(&crate::watch::Changes { full: true, paths: Default::default(), renames: vec![pair] });
        let queued = run(&mut runner, &mut remote)?;
        drop((runner, remote));
        let (mut runner, mut remote) = open()?;
        let resumed = run(&mut runner, &mut remote)?;
        let stable = run(&mut runner, &mut remote)?;
        let mut moves = 0;
        for report in [&queued, &resumed, &stable] {
            if report.failed + report.uploaded + report.downloaded + report.deleted != 0 {
                return Err(format!("unexpected transfer or failure: {:?}", report.errors));
            }
            moves += report.events.iter().filter(|(_, action)| action == "move").count();
        }
        if moves != 1 || !remote.client.list_at(&src)?.is_empty()
            || remote.client.download(&format!("{isolated}/dst/nested/renamed"))? != payload {
            return Err(format!("invalid final state, move events={moves}"));
        }
        Ok(())
    })();
    let cleanup = (|| -> Result<(), String> {
        if !created { return Ok(()); }
        let mut dirs = vec![String::new()];
        while let Some(relative) = dirs.pop() {
            let directory = format!("{isolated}{relative}");
            for file in parent.login.list(&directory)? {
                let rel = format!("{relative}/{}", file.name);
                if file.is_dir && matches!(rel.as_str(), "/src" | "/dst" | "/dst/nested") {
                    dirs.push(rel);
                } else if file.is_dir || !matches!(rel.as_str(), "/src/item" | "/dst/nested/renamed")
                    || parent.download(&format!("{isolated}{rel}"))? != payload {
                    return Err("unexpected fixture content, preserved".into());
                }
            }
        }
        parent.cleanup_acceptance_root(&isolated)?;
        if parent.list()?.iter().any(|f| f.name == name) { return Err("fixture remains".into()); }
        Ok(())
    })();
    drop(parent);
    let form = auth.current_form()?;
    let mut devices_ok = true;
    for connection in connections {
        devices_ok &= crate::tasks::connection_tests::device_api(&account.target, &form.token,
            "DELETE", &format!("connid=0x{connection:x}")).is_ok();
    }
    std::fs::write(evidence.join("picker-runner.json"), serde_json::to_vec_pretty(&serde_json::json!({
        "fixture_id":name, "created":created, "picker_and_move_verified":result.is_ok(),
        "fixture_removed":created && cleanup.is_ok(), "own_connections_removed":devices_ok,
        "team_writes":0,
    })).unwrap()).map_err(|e| e.to_string())?;
    cleanup?;
    result?;
    if !devices_ok { return Err("test connection cleanup failed".into()); }
    Ok(())
}
