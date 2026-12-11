//! Native suffix upload coverage. Temporary prefix read-back is test evidence;
//! it does not enable automatic resume or replace production checksum checks.
use super::*;
use crate::sync::{delta, gateway::Endpoint};
use std::sync::atomic::AtomicU64;

fn report(label: &str, response: &Response) {
    let values: Vec<_> = [
        "x-offset",
        "x-diffmd5",
        "x-version",
        "x-sync-content-version",
        "x-path-generation",
        "x-sync-epoch",
        "x-sync-id",
        "x-sync-content-hash",
        "x-result",
    ]
    .into_iter()
    .filter_map(|key| response.header(key).map(|v| (key, v)))
    .collect();
    println!(
        "{label} header names: {:?}",
        response.headers.iter().map(|(k, _)| k).collect::<Vec<_>>()
    );
    println!(
        "{label}: status={} headers={values:?} guard_len={} body_len={}",
        response.status,
        response.header("x-sync-guard").map_or(0, str::len),
        response.body.len()
    );
    if response.status != 200 && response.body.len() < 1024 {
        println!("{label} error: {}", String::from_utf8_lossy(&response.body));
    }
}

#[test]
fn live_026_native_nonzero_upload_suffix_with_verified_temp() {
    if std::env::var("FNSYNC_026_SUFFIX_PROBE").as_deref() != Ok("1") {
        return;
    }
    let (_, _, accounts) = crate::session::load_saved();
    let login = AccountAuth::for_account(accounts.first().unwrap())
        .login()
        .unwrap();
    let root = std::env::var("FNSYNC_026_READONLY_ROOT").unwrap();
    let name = format!("fnsync-026-suffix-{}", uuid().unwrap());
    let isolated = format!("{root}/{name}");
    let evidence = std::path::PathBuf::from(std::env::var("FNSYNC_026_TRANSFER_EVIDENCE").unwrap())
        .join(&name);
    std::fs::create_dir_all(&evidence).unwrap();
    std::fs::write(evidence.join("nas-path.txt"), &isolated).unwrap();
    let mut parent = SyncClient::connect(login.clone(), root.clone()).unwrap();
    parent.mkdir_new(&isolated).unwrap();
    let dir = parent
        .login
        .list(&root)
        .unwrap()
        .into_iter()
        .find(|f| f.name == name)
        .unwrap()
        .directory_entry(name);
    let hints = ChangeHints::for_task(&evidence.join("connection.json"), &isolated).unwrap();
    let mut client = SyncClient::connect_with_hints(login, isolated.clone(), hints).unwrap();
    let generate = |mut state: u64, n| -> Vec<u8> {
        (0..n)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    };
    let original = generate(8311, 1024 * 1024);
    let replacement = generate(19822, 2 * 1024 * 1024);
    let source = evidence.join("original.bin");
    let update = evidence.join("replacement.bin");
    std::fs::write(&source, &original).unwrap();
    std::fs::write(&update, &replacement).unwrap();
    let target = format!("{isolated}/payload.bin");
    let cancel = Arc::new(crate::traffic::Cancellation::default());
    crate::traffic::bind(cancel.clone());
    let result = (|| -> Result<(), String> {
        client.upload_from(&target, &source, 1, None)?;
        let before = client.file_stamp(&target, original.len() as u64)?;
        let count = Arc::new(AtomicU64::new(0));
        let meter = count.clone();
        let interruption = cancel.clone();
        let stopped = crate::traffic::upload_metrics(
            Arc::new(move |event| {
                if let crate::traffic::UploadEvent::Sent(n) = event {
                    if meter.fetch_add(n, Ordering::Relaxed) + n >= 1048576 {
                        interruption.pause();
                    }
                }
            }),
            || client.upload_from(&target, &update, 2, Some(&before)),
        );
        cancel.resume();
        if stopped.is_ok() {
            return Err("fixture did not interrupt".into());
        }
        std::thread::sleep(Duration::from_millis(500));
        let cached = client.versions[&target];
        let reply = client.request(
            Endpoint::GenSign,
            "POST",
            &target,
            delta::signature(b"", 1024),
            &[
                ("x-fmtime", "2".into()),
                ("x-version", cached.0.to_string()),
                ("x-sync-base-version", cached.1.to_string()),
                ("x-sync-conflict-mode", "base-v1".into()),
            ],
            1024 * 1024,
        )?;
        report("suffix signature", &reply);
        if reply.status != 200 {
            return Err("native signature rejected".into());
        }
        let offset = reply
            .header("x-offset")
            .ok_or("no resume offset")?
            .parse::<u64>()
            .map_err(|_| "invalid offset")?;
        if offset == 0 || offset >= replacement.len() as u64 {
            return Err("no nonzero prefix to certify".into());
        }
        let checksum = reply
            .header("x-diffmd5")
            .ok_or("no native checksum")?
            .to_owned();
        let guard = reply
            .header("x-sync-guard")
            .ok_or("no publication guard")?
            .to_owned();
        let candidates: Vec<_> = client
            .login
            .list(&isolated)?
            .into_iter()
            .filter(|f| {
                !f.is_dir && f.name.starts_with('.') && f.name.ends_with(".tmp") && f.size == offset
            })
            .collect();
        if candidates.len() != 1 {
            return Err("cannot identify the sole native temporary prefix".into());
        }
        let temporary = format!("{isolated}/{}", candidates[0].name);
        let downloaded = evidence.join("verified-temp.bin");
        client.download_to(&temporary, None, &downloaded)?;
        let prefix = std::fs::read(&downloaded).map_err(|e| e.to_string())?;
        if prefix != replacement[..offset as usize] {
            return Err("temporary file does not match actual source prefix".into());
        }
        println!(
            "verified native prefix bytes={} standard_md5={} native_checksum={}",
            offset,
            crate::proto::authx::md5_hex(&prefix),
            checksum
        );
        if client.file_stamp(&target, before.size)? != before {
            return Err("target changed before suffix submission".into());
        }
        let mut body = std::fs::File::open(&update).map_err(|e| e.to_string())?;
        let remaining = replacement.len() as u64 - offset;
        let lock = publication::PublicationLock::new(&target)?;
        std::fs::write(
            evidence.join("publication-lock.json"),
            serde_json::to_vec(&lock).unwrap(),
        )
        .map_err(|e| e.to_string())?;
        lock.acquire_or_resume(&mut client)?;
        let submitted = (|| -> Result<(), String> {
            let extras = [
                ("x-version", cached.0.to_string()),
                ("x-sync-base-version", cached.1.to_string()),
                ("x-offset", offset.to_string()),
                ("x-fmtime", "2".into()),
                ("x-file-ct", "0".into()),
                ("x-path-generation", before.generation.to_string()),
                ("x-need-rsync", "false".into()),
                ("x-sync-conflict-mode", "base-v1".into()),
                ("x-sync-guard", guard),
                ("x-checksum", checksum),
            ];
            let complete = std::cell::Cell::new(false);
            let mut response =
                client.post_upload(&target, &mut body, remaining, &extras, &complete, offset)?;
            let status = response.status().as_u16();
            let data = response
                .body_mut()
                .with_config()
                .limit(4096)
                .read_to_vec()
                .map_err(|e| e.to_string())?;
            println!("native suffix submitted offset={} Content-Length/x-bodylen={} status={} complete={} detail={}",offset,remaining,status,complete.get(),String::from_utf8_lossy(&data));
            if status != 200 {
                return Err(format!("suffix rejected: HTTP {status}"));
            }
            let output = evidence.join("completed-download.bin");
            client.download_to(&target, None, &output)?;
            if std::fs::read(&output).map_err(|e| e.to_string())? != replacement {
                return Err("accepted suffix content mismatch".into());
            }
            println!(
                "native nonzero suffix full-content verification passed; saved_bytes={offset}"
            );
            Ok(())
        })();
        if submitted.is_ok() {
            lock.release(&mut client)?;
        } else {
            println!("publication owner retained for explicit verification");
        }
        submitted
    })();
    cancel.resume();
    let cleanup = (|| -> Result<(), String> {
        let entries = client.login.list(&isolated)?;
        if entries.iter().any(|f| f.is_dir || f.name != "payload.bin") {
            return Err("temporary file or publication lock remains; preserve fixture".into());
        }
        for file in entries {
            let path = format!("{isolated}/{}", file.name);
            let stamp = client.file_stamp(&path, file.size)?;
            client.remove(&path, &stamp)?;
        }
        if !client.login.list(&isolated)?.is_empty() {
            return Err("fixture not empty".into());
        }
        parent.remove(&isolated, &dir)?;
        if parent
            .login
            .list(&root)?
            .iter()
            .any(|f| format!("{root}/{}", f.name) == isolated)
        {
            return Err("fixture remains after cleanup".into());
        }
        Ok(())
    })();
    println!(
        "suffix cleanup={cleanup:?}; evidence={}",
        evidence.display()
    );
    result.unwrap();
    cleanup.unwrap();
}
