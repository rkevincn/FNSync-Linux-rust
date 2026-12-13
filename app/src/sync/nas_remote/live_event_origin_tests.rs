//! Certify event suppression boundaries with only invocation-owned files.
use super::*;
use crate::sync::client::{AccountAuth, uuid};

#[test]
#[ignore="Requires private NAS account; compares same-channel and independent-device event visibility"]
fn live_026_event_pull_excludes_same_connection_writes_but_observes_external_device() {
    let (_,_,accounts)=crate::session::load_saved();let account=accounts.first().unwrap();
    let auth=AccountAuth::for_account(account);let login=auth.login().unwrap();
    let root=std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let evidence=PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap());
    std::fs::create_dir_all(&evidence).unwrap();
    let name=format!("sync-acceptance-{}",uuid().unwrap());let isolated=format!("{root}/{name}");
    std::fs::write(evidence.join("nas-path.txt"),&isolated).unwrap();
    let mut parent=SyncClient::connect(login.clone(),root.clone()).unwrap();parent.mkdir_new(&isolated).unwrap();
    let mut external=None;
    let result=(||->Result<(),String>{
        let local=tempfile::tempdir().map_err(|e|e.to_string())?;
        let mut writer=SyncClient::connect(login.clone(),isolated.clone())?;
        writer.upload_new(&format!("{isolated}/file.bin"),b"before",1)?;
        let mut remote=NasRemote::new(SyncClient::connect(login.clone(),isolated.clone())?,Default::default())
            .persist_stamps(local.path().join("remote-stamps.json"));
        let original=remote.scan_startup()?.get("file.bin").cloned().ok_or("initial file missing")?;
        // The reader is offline when a peer on the same account channel writes.
        // Its feed resumes from disk and cannot depend on an in-memory notice.
        drop(remote);
        writer.upload_update(&format!("{isolated}/file.bin"),b"same!!",2,&original)?;
        let mut remote=NasRemote::new(SyncClient::connect(login.clone(),isolated.clone())?,Default::default())
            .persist_stamps(local.path().join("remote-stamps.json"));
        let mut own_views=Vec::new();
        for _ in 0..5 {
            let view=remote.scan_startup()?;own_views.push(view.get("file.bin").cloned());
            std::thread::sleep(std::time::Duration::from_millis(300));
        }
        // Same UID on another physical installation/DID, using fresh account
        // state: it must not share connid with the first device.
        let mut other=account.clone();other.id=0;other.form.auth_device_id=uuid()?.replace('-',"");
        for value in [&mut other.form.token,&mut other.form.secret,&mut other.form.cookie,&mut other.form.long_token] {value.clear();}
        let other_auth=AccountAuth::for_account(&other);let other_login=other_auth.login()?;
        external=Some((other_auth.clone(),other_auth.current_form()?.device_id()));
        let mut outside=SyncClient::connect(other_login,isolated.clone())?;
        let own_connection=writer.connection_for_test();let external_connection=outside.connection_for_test();
        if own_connection==external_connection {return Err("independent device reused original connid".into());}
        let expected=outside.file_stamp(&format!("{isolated}/file.bin"),6)?;
        outside.upload_update(&format!("{isolated}/file.bin"),b"after!",3,&expected)?;
        let mut external_views=Vec::new();let deadline=std::time::Instant::now()+std::time::Duration::from_secs(10);
        loop {
            let view=remote.scan_startup()?;let last=view.get("file.bin").cloned();
            let ready=last.as_ref().is_some_and(|entry|entry.mtime==3&&!entry.same_file_content(&original));external_views.push(last);
            if ready {break;}if std::time::Instant::now()>=deadline {return Err("external device event did not converge within10s".into());}
            std::thread::sleep(std::time::Duration::from_millis(300));
        }
        let suppressed=own_views.iter().all(|view|view.as_ref().is_some_and(|entry|entry.mtime==1));
        let locally_converged=own_views.last().is_some_and(|view|view.as_ref().is_some_and(|entry|entry.mtime==2));
        std::fs::write(evidence.join("event-origin.json"),serde_json::to_vec_pretty(&serde_json::json!({
            "own_connection":own_connection,"external_connection":external_connection,"own_views":own_views,
            "external_views":external_views,"same_connection_suppressed":suppressed,"external_device_converged":true,
            "reader_restarted_from_disk":true})).unwrap()).map_err(|e|e.to_string())?;
        println!("same connection suppressed={suppressed}; external device converged");
        if !locally_converged {return Err("same account shared-connection publication was not invalidated locally".into());}Ok(())
    })();
    let cleanup=(||->Result<(),String>{
        let mut check=SyncClient::connect(login.clone(),isolated.clone())?;
        if check.list_at(&isolated)?.iter().any(|entry|entry.is_dir||entry.name!="file.bin") {return Err("unexpected origin fixture content".into());}
        drop(check);parent.cleanup_acceptance_root(&isolated)?;drop(parent);
        let mut owned=vec![(auth.clone(),auth.current_form()?.device_id())];if let Some(other)=external {owned.push(other);}
        for (auth,did) in owned {
            let form=auth.current_form()?;let rows=crate::tasks::connection_tests::device_api(&account.target,&form.token,"GET",&format!("page=1&pageSize=100&q={}",form.username))?;
            for row in rows["devices"].as_array().ok_or("device rows absent")?.iter().filter(|row|row["deviceId"]==did&&row["username"]==form.username) {
                crate::tasks::connection_tests::device_api(&account.target,&form.token,"DELETE",&format!("connid={}",row["connid"].as_str().ok_or("connid absent")?))?;
            }
        }
        std::fs::write(evidence.join("cleanup.json"),b"{\"own_fixture_and_two_test_devices_removed\":true}").map_err(|e|e.to_string())?;Ok(())
    })();println!("event origin={result:?}; cleanup={cleanup:?}");result.unwrap();cleanup.unwrap();
}
