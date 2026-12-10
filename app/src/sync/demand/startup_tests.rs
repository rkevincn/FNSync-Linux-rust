//! Opt-in measurements: only mutate an invocation-owned acceptance directory.
use super::*;
use crate::sync::{
    client::{uuid, AccountAuth, SyncClient},
    nas_remote::NasRemote,
    remote::RemoteFs,
};

#[test]
fn live_on_demand_startup_comparison() {
    let Ok(account_id) = std::env::var("FNSYNC_STARTUP_TEST_ACCOUNT") else {
        return;
    };
    let parent_path = std::env::var("FNSYNC_STARTUP_TEST_ROOT").unwrap();
    let value: serde_json::Value =
        serde_json::from_slice(&fs::read(crate::session::state_path("settings.json")).unwrap())
            .unwrap();
    let account: crate::session::Account = serde_json::from_value(
        value["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"].as_u64() == Some(account_id.parse().unwrap()))
            .unwrap()
            .clone(),
    )
    .unwrap();
    let login = AccountAuth::for_account(&account).login().unwrap();
    let mut parent = SyncClient::connect(login.clone(), parent_path.clone()).unwrap();
    let remote_path = format!("{parent_path}/sync-acceptance-{}", uuid().unwrap());
    parent.mkdir(&remote_path).unwrap();
    let result = (|| -> Result<serde_json::Value, String> {
        let mut seed = SyncClient::connect(login.clone(), remote_path.clone())?;
        seed.mkdir(&format!("{remote_path}/files"))?;
        let payload = vec![b'x'; 1024 * 1024];
        for n in 0..8 {
            seed.upload_new(&format!("{remote_path}/files/file-{n}"), &payload, 100)?;
        }
        drop(seed);
        // Let the existing recent-write rule expire; production TTL is unchanged.
        std::thread::sleep(Duration::from_secs(31));
        let local = tempfile::tempdir().map_err(io)?;
        let mount = local.path().join("mount");
        fs::create_dir(&mount).map_err(io)?;
        let cache = local.path().join("cache");
        let stamps = local.path().join("remote-stamps.json");
        let connect = || -> Result<SharedRemote, String> {
            let mut remote = NasRemote::new(
                SyncClient::connect(login.clone(), remote_path.clone())?,
                crate::model::Filter::default(),
            )
            .persist_stamps(stamps.clone());
            remote.set_demand_mode(true);
            Ok(Arc::new(Mutex::new(Box::new(remote))))
        };
        let mut measurements = Vec::new();
        for scenario in [
            "first_mount",
            "short_restart",
            "expired_restart",
            "pause_resume",
            "normal_exit",
        ] {
            for repeat in 0..5 {
                if scenario == "first_mount" {
                    let _ = fs::remove_dir_all(&cache);
                    let _ = fs::remove_file(&stamps);
                    // First mount exercises safe migration of existing content.
                    let _ = fs::remove_dir_all(&mount);
                    fs::create_dir(&mount).map_err(io)?;
                    fs::write(mount.join("existing.txt"), b"initial local bytes").map_err(io)?;
                } else if scenario == "expired_restart" {
                    let mut value: serde_json::Value =
                        serde_json::from_slice(&fs::read(&stamps).map_err(io)?)
                            .map_err(|e| e.to_string())?;
                    for entry in value["entries"]
                        .as_object_mut()
                        .ok_or("missing stamps")?
                        .values_mut()
                    {
                        entry["at"] = 0.into();
                    }
                    persist(
                        &stamps,
                        &serde_json::to_vec(&value).map_err(|e| e.to_string())?,
                    )?;
                }
                let remote = connect()?;
                let started = Instant::now();
                let mut demand = DemandMount::start(&mount, &cache, remote.clone(), Mode::TwoWay)?;
                let startup_ms = elapsed_ms(started);
                let checked = Instant::now();
                demand.tick()?;
                let first_check_ms = elapsed_ms(checked);
                let mut stats = demand.startup_stats()?;
                stats.stages_ms.insert("first_check".into(), first_check_ms);
                // Verify a placeholder actually exposes content before measuring exit.
                if fs::read(mount.join("files/file-0")).map_err(io)? != payload {
                    return Err("placeholder content changed".into());
                }
                demand.set_pinned("files/file-0", true)?;
                let stopped = Instant::now();
                demand.stop()?;
                let exit_ms = elapsed_ms(stopped);
                let exported = fs::read(mount.join("files/file-0")).map_err(io)?;
                if exported != payload {
                    return Err("export lost cached content".into());
                }
                let mut sample = serde_json::json!({"scenario":scenario,"repeat":repeat,"startup_ms":startup_ms,
                    "first_check_ms":first_check_ms,"exit_ms":exit_ms,"stats":stats});
                if scenario == "pause_resume" {
                    let resumed = Instant::now();
                    let mut demand = DemandMount::start(&mount, &cache, remote, Mode::TwoWay)?;
                    sample["resume_ms"] = elapsed_ms(resumed).into();
                    sample["resume_stats"] =
                        serde_json::to_value(demand.startup_stats()?).map_err(|e| e.to_string())?;
                    let pinned = {
                        let store = lock(&demand.store)?;
                        store
                            .node(store.inode("files/file-0").ok_or("lost inode")?)?
                            .pinned
                    };
                    if !pinned {
                        return Err("pin did not survive resume".into());
                    }
                    demand.stop()?;
                }
                measurements.push(sample);
            }
        }
        // Same remote tree with expired stamps: compare the existing full scan
        // with the startup observer, using independent empty stamp caches.
        let mut scans = Vec::new();
        for optimized in [false, true] {
            for _ in 0..5 {
                let mut remote = NasRemote::new(
                    SyncClient::connect(login.clone(), remote_path.clone())?,
                    crate::model::Filter::default(),
                );
                remote.set_demand_mode(true);
                let started = Instant::now();
                let tree = if optimized {
                    remote.scan_startup()?
                } else {
                    remote.scan_all()?
                };
                if tree.len() < 9 {
                    return Err("scan omitted files".into());
                }
                scans.push(serde_json::json!({"optimized":optimized,"elapsed_ms":elapsed_ms(started),"stats":remote.startup_scan_stats()}));
            }
        }
        Ok(
            serde_json::json!({"repetitions":5,"file_bytes":payload.len(),"remote_files":8,"samples":measurements,"scan_comparison":scans}),
        )
    })();
    let cleanup = parent.cleanup_acceptance_root(&remote_path);
    let mut result = result.unwrap();
    cleanup.unwrap();
    result["remote_cleanup"] = true.into();
    if let Ok(output) = std::env::var("FNSYNC_STARTUP_TEST_OUTPUT") {
        persist(
            Path::new(&output),
            &serde_json::to_vec_pretty(&result).unwrap(),
        )
        .unwrap();
    }
    println!("{}", serde_json::to_string(&result).unwrap());
}

#[test]
fn live_startup_directory_scan_comparison() {
    let Ok(account_id) = std::env::var("FNSYNC_STARTUP_SCAN_TEST_ACCOUNT") else {
        return;
    };
    let parent_path = std::env::var("FNSYNC_STARTUP_SCAN_TEST_ROOT").unwrap();
    let value: serde_json::Value =
        serde_json::from_slice(&fs::read(crate::session::state_path("settings.json")).unwrap())
            .unwrap();
    let account: crate::session::Account = serde_json::from_value(
        value["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"].as_u64() == Some(account_id.parse().unwrap()))
            .unwrap()
            .clone(),
    )
    .unwrap();
    let login = AccountAuth::for_account(&account).login().unwrap();
    let mut parent = SyncClient::connect(login.clone(), parent_path.clone()).unwrap();
    let remote_path = format!("{parent_path}/sync-acceptance-{}", uuid().unwrap());
    parent.mkdir(&remote_path).unwrap();
    let result = (|| -> Result<serde_json::Value, String> {
        let mut seed = SyncClient::connect(login.clone(), remote_path.clone())?;
        for n in 0..32 {
            seed.upload_new(&format!("{remote_path}/empty-{n}"), b"", 100)?;
        }
        drop(seed);
        std::thread::sleep(Duration::from_secs(31));
        let mut samples = Vec::new();
        for repeat in 0..5 {
            // Alternate order within each pair to expose NAS timing drift.
            for optimized in if repeat % 2 == 0 {
                [false, true]
            } else {
                [true, false]
            } {
                let mut remote = NasRemote::new(
                    SyncClient::connect(login.clone(), remote_path.clone())?,
                    crate::model::Filter::default(),
                );
                remote.set_demand_mode(true);
                let started = Instant::now();
                let snapshot = if optimized {
                    remote.scan_startup()?
                } else {
                    remote.scan_all()?
                };
                if snapshot.len() != 32
                    || snapshot
                        .values()
                        .any(|e| e.size != 0 || e.fingerprint.is_empty())
                {
                    return Err("empty file scan lost entries or signatures".into());
                }
                let stats = remote.startup_scan_stats();
                if stats.directory_requests != if optimized { 2 } else { 33 }
                    || stats.signature_refreshes != 32
                {
                    return Err("directory requests did not match verified batch behavior".into());
                }
                samples.push(serde_json::json!({"repeat":repeat,"optimized":optimized,"elapsed_ms":elapsed_ms(started),"stats":stats}));
            }
        }
        let local = tempfile::tempdir().map_err(io)?;
        let stamps = local.path().join("stamps.json");
        let mut first = NasRemote::new(
            SyncClient::connect(login.clone(), remote_path.clone())?,
            crate::model::Filter::default(),
        )
        .persist_stamps(stamps.clone());
        first.set_demand_mode(true);
        first.scan_startup()?;
        let mut value: serde_json::Value =
            serde_json::from_slice(&fs::read(&stamps).map_err(io)?).map_err(|e| e.to_string())?;
        for entry in value["entries"]
            .as_object_mut()
            .ok_or("missing stamps")?
            .values_mut()
        {
            entry["at"] = 0.into();
        }
        persist(
            &stamps,
            &serde_json::to_vec(&value).map_err(|e| e.to_string())?,
        )?;
        let mut expired = NasRemote::new(
            SyncClient::connect(login.clone(), remote_path.clone())?,
            crate::model::Filter::default(),
        )
        .persist_stamps(stamps.clone());
        expired.set_demand_mode(true);
        expired.scan_startup()?;
        if expired.startup_scan_stats().signature_refreshes != 32 {
            return Err("expired signatures were not refreshed".into());
        }
        let mut restarted = NasRemote::new(
            SyncClient::connect(login.clone(), remote_path.clone())?,
            crate::model::Filter::default(),
        )
        .persist_stamps(stamps);
        restarted.set_demand_mode(true);
        restarted.scan_startup()?;
        let warm = restarted.startup_scan_stats();
        if warm.signature_refreshes != 0
            || warm.signature_hits != 32
            || warm.directory_requests != 1
        {
            return Err("same-version refreshed timestamps did not survive restart".into());
        }
        Ok(
            serde_json::json!({"remote_files":32,"repetitions":5,"samples":samples,"restart_stats":warm}),
        )
    })();
    let cleanup = parent.cleanup_acceptance_root(&remote_path);
    cleanup.unwrap();
    let mut result = result.unwrap();
    result["remote_cleanup"] = true.into();
    if let Ok(output) = std::env::var("FNSYNC_STARTUP_SCAN_TEST_OUTPUT") {
        persist(
            Path::new(&output),
            &serde_json::to_vec_pretty(&result).unwrap(),
        )
        .unwrap();
    }
    println!("{}", serde_json::to_string(&result).unwrap());
}
