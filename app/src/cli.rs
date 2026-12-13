//! Headless entry point for real file transfers and sync tasks.
use crate::sync::client::{LoginSession, SyncClient};
use std::path::{Path, PathBuf};

use crate::sync::runner::{copy_in, digest_file, publish, stage_in};

fn output_parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

const HELP: &str = "FNSync Linux（省略 --transfer/--ctl 启动 GUI）
  --version                                应用版本和同步协议声明
  --ctl status|download|free|pin|unpin|watch|list <路径...>  控制运行中的 GUI 按需挂载
  --transfer shares|list|download|upload|update|sync|mount|mkdir|delete|self-test|verify-sync
  --host HOST --port 5667 [--http] --credentials user.wd
  --root /volN/UID/共享目录
  --file 相对路径 --input 本地文件           upload 创建；update 更新并核验
  --file 相对路径 --output 本地新文件         download 不覆盖本地目标
  --local 本地目录 --mode two-way|upload|download --state 基准目录
  --preserve-remote                        sync/mount 保留 NAS 原件，修改另存副本
  --conflict-preference remote|local       sync/mount 冲突偏好，默认 remote
  --duration 秒                            mount持续时间；sync持续轮询时间
  --approve-remote-deletes PLAN_ID         单轮双向同步确认本批 NAS 删除

sync 默认执行一轮；mount 默认运行至 Ctrl+C，文件在普通程序读取时下载。
双向冲突保留两份并标记；仅上传/仅下载保留对侧删除的文件。
mkdir/delete 操作根下单一路径；delete 删除普通文件，空目录核对后移入 NAS 回收站。
verify-sync 仅在唯一测试子目录验证增量、双向、冲突及普通 FUSE I/O，完成后清理。
大文件分块读写，更新前保存原版本，传输后核验内容。";

pub fn run(args: &[String]) -> Result<(), String> {
    if args.iter().any(|a| a == "--help") {
        println!("{HELP}");
        return Ok(());
    }
    let mut command = String::new();
    let mut host = String::new();
    let mut port = 5667;
    let mut https = true;
    let mut credentials = PathBuf::from("user.wd");
    let mut root = String::new();
    let mut remote = String::new();
    let mut input: Option<PathBuf> = None;
    let mut output: Option<PathBuf> = None;
    let mut local: Option<PathBuf> = None;
    let mut state: Option<PathBuf> = None;
    let mut mode = crate::model::Mode::TwoWay;
    let mut duration: Option<u64> = None;
    let mut preserve_remote = false;
    let mut conflict_preference = crate::model::ConflictPreference::Remote;
    let mut approved_deletes = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if arg == "--preserve-remote" {
            preserve_remote = true;
            continue;
        }
        if arg == "--http" {
            https = false;
            continue;
        }
        let (key, value) = if let Some((k, v)) = arg.split_once('=') {
            (k, v)
        } else {
            (
                arg.as_str(),
                args.next()
                    .ok_or_else(|| format!("参数缺少值：{arg}"))?
                    .as_str(),
            )
        };
        match key {
            "--transfer" => command = value.into(),
            "--host" => host = value.into(),
            "--port" => {
                port = value
                    .parse::<u16>()
                    .ok()
                    .filter(|p| *p != 0)
                    .ok_or("端口无效")?
            }
            "--credentials" => credentials = PathBuf::from(value),
            "--root" => root = value.into(),
            "--file" => remote = value.into(),
            "--input" => input = Some(PathBuf::from(value)),
            "--output" => output = Some(PathBuf::from(value)),
            "--local" => local = Some(PathBuf::from(value)),
            "--state" => state = Some(PathBuf::from(value)),
            "--mode" => {
                mode = match value {
                    "two-way" => crate::model::Mode::TwoWay,
                    "upload" => crate::model::Mode::UploadOnly,
                    "download" => crate::model::Mode::DownloadOnly,
                    _ => return Err("模式需为 two-way/upload/download".into()),
                }
            }
            "--conflict-preference" => {
                conflict_preference = match value {
                    "remote" => crate::model::ConflictPreference::Remote,
                    "local" => crate::model::ConflictPreference::Local,
                    _ => return Err("冲突偏好需为 remote/local".into()),
                };
            }
            "--duration" => duration = Some(value.parse().map_err(|_| "duration需为秒数")?),
            "--approve-remote-deletes" => {
                if approved_deletes.is_some()
                    || value.len() != 64
                    || !value.bytes().all(|byte| byte.is_ascii_hexdigit())
                {
                    return Err("--approve-remote-deletes 需要一个 64 字符的十六进制计划标识".into());
                }
                approved_deletes = Some(value.to_ascii_lowercase());
            }
            _ => return Err(format!("未知参数：{key}；使用 --help 查看用法")),
        }
    }
    if ![
        "shares",
        "list",
        "download",
        "upload",
        "update",
        "sync",
        "mount",
        "mkdir",
        "delete",
        "self-test",
        "verify-sync",
    ]
    .contains(&command.as_str())
    {
        return Err("无效的传输命令；使用 --help 查看用法".into());
    }
    if preserve_remote && !matches!(command.as_str(), "sync" | "mount") {
        return Err("--preserve-remote 适用于 sync/mount 任务".into());
    }
    if approved_deletes.is_some()
        && (command != "sync" || mode != crate::model::Mode::TwoWay || duration.is_some() || preserve_remote)
    {
        return Err("--approve-remote-deletes 仅适用于单轮双向同步，且不能与 --preserve-remote 同用".into());
    }
    if host.is_empty() || host.contains(['/', '\r', '\n']) {
        return Err("请用 --host 指定 NAS 主机地址".into());
    }
    if command != "shares"
        && (!root.starts_with('/')
            || root[1..]
                .split('/')
                .any(|p| p.is_empty() || p == "." || p == ".."))
    {
        return Err("请用 --root 指定规范的 NAS 绝对目录".into());
    }
    let path = format!("{root}/{remote}");
    if ["download", "upload", "update", "mkdir", "delete"].contains(&command.as_str()) {
        if remote.is_empty() || remote.starts_with('/') {
            return Err("请用 --file 指定根下的相对文件路径".into());
        }
        crate::sync::client::checked_path(&root, &path)?;
    }
    if command == "download" {
        let output = output.as_ref().ok_or("download 需要 --output")?;
        if std::fs::symlink_metadata(output).is_ok() {
            return Err("下载目标已存在，请指定新路径".into());
        }
    }
    let upload = if command == "upload" || command == "update" {
        let input = input.as_ref().ok_or("upload 需要 --input")?;
        let meta = std::fs::symlink_metadata(input).map_err(|e| e.to_string())?;
        if !meta.is_file() {
            return Err("上传输入必须是普通文件".into());
        }
        let mtime = meta
            .modified()
            .map_err(|e| e.to_string())?
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_secs();
        Some((input, mtime))
    } else {
        None
    };
    let target = crate::proto::addr::Target { host, port, https };
    if command == "verify-sync" {
        return crate::sync::acceptance::run(target, &credentials, &root);
    }
    if command == "sync" || command == "mount" {
        let local = local.ok_or("sync/mount需要 --local")?;
        let identity = format!(
            "{}://{}:{}/{}",
            if https { "https" } else { "http" },
            target.host,
            port,
            root
        );
        let state = state.unwrap_or_else(|| {
            crate::session::config_dir()
                .join("cli-tasks")
                .join(digest(identity.as_bytes()))
        });
        crate::sync::runner::private_directory(&state)?;
        let login = LoginSession::login(target, &credentials)?;
        let binding = serde_json::to_string(&(login.uid(), &identity, &local)).map_err(|e| e.to_string())?;
        let hints = crate::sync::client::ChangeHints::for_task(&state.join("connection.json"), &binding)?;
        let client = SyncClient::connect_task(login, root, hints, mode, Some(identity.clone()))?;
        let mut adapter = crate::sync::nas_remote::NasRemote::new(client, crate::model::Filter::default())
            .persist_stamps(state.join("remote-stamps.json"));
        adapter.set_name_policy_source(Default::default());
        STOP.store(false, std::sync::atomic::Ordering::Relaxed);
        unsafe {
            libc::signal(libc::SIGINT, stop_signal as *const () as libc::sighandler_t);
            libc::signal(
                libc::SIGTERM,
                stop_signal as *const () as libc::sighandler_t,
            );
        }
        let started = std::time::Instant::now();
        if command == "sync" {
            let mut runner = crate::sync::runner::Runner::new(
                &local,
                &state,
                identity,
                mode,
                crate::model::Filter::default(),
            )?;
            runner.set_name_policy_source(Default::default());
            runner.set_preserve_remote_originals(preserve_remote);
            runner.set_conflict_preference(conflict_preference);
            if let Some(plan_id) = approved_deletes {
                runner.approve_remote_deletes_once(plan_id);
            }
            loop {
                let report = runner.run(&mut adapter)?;
                println!(
                    "{}",
                    serde_json::to_string(&report).map_err(|e| e.to_string())?
                );
                if report.failed > 0 {
                    return Err(report.errors.join("；"));
                }
                if report.blocked_remote_deletes.is_some() {
                    return Err("本轮普通同步已暂停，检查 JSON 中的 blocked_remote_deletes 后可确认本批 NAS 删除".into());
                }
                if report.stale_remote_delete_approval {
                    return Err("删除计划已过期，请重新检查同步任务".into());
                }
                if duration.is_none()
                    || STOP.load(std::sync::atomic::Ordering::Relaxed)
                    || started.elapsed().as_secs() >= duration.unwrap()
                {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_secs(2));
            }
        } else {
            let shared: crate::sync::remote::SharedRemote =
                std::sync::Arc::new(std::sync::Mutex::new(Box::new(adapter)));
            let mut mount = crate::sync::demand::DemandMount::start_with_policy(
                &local,
                &state.join("cache"),
                shared,
                mode,
                preserve_remote,
            )?;
            mount.set_conflict_preference(conflict_preference)?;
            println!(
                "{}",
                serde_json::json!({"mounted":local,"entries":mount.entries().len(),"on_demand":true})
            );
            while !STOP.load(std::sync::atomic::Ordering::Relaxed)
                && duration.is_none_or(|s| started.elapsed().as_secs() < s)
            {
                let report = mount.tick()?;
                if report.failed > 0
                    || report.uploaded > 0
                    || report.downloaded > 0
                    || report.conflicts > 0
                {
                    println!(
                        "{}",
                        serde_json::json!({"uploaded":report.uploaded,"downloaded":report.downloaded,"failed":report.failed,"conflicts":report.conflicts,"errors":report.errors})
                    );
                }
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
            mount.stop()?;
        }
        return Ok(());
    }
    let mut login = LoginSession::login(target, &credentials)?;
    if command == "shares" {
        println!(
            "{}",
            serde_json::to_string_pretty(&login.shares()?).map_err(|e| e.to_string())?
        );
        return Ok(());
    }
    let operation_mode = if matches!(command.as_str(), "download" | "list") { crate::model::Mode::DownloadOnly } else { crate::model::Mode::TwoWay };
    let mut sync = SyncClient::connect_task(login, root.clone(), crate::sync::client::ChangeHints::default(), operation_mode, None)?;
    sync.travel()?;
    match command.as_str() {
        "list" => println!(
            "{}",
            serde_json::to_string_pretty(&sync.list()?).map_err(|e| e.to_string())?
        ),
        "download" => {
            let output = output.unwrap();
            let parent = output_parent(&output);
            let temp = stage_in(parent)?;
            sync.download_to(&path, None, &temp)?;
            let bytes = std::fs::metadata(&temp).map_err(|e| e.to_string())?.len();
            let sha256 = digest_file(&temp)?;
            publish(
                temp,
                parent
                    .join(output.file_name().ok_or("下载文件名为空")?)
                    .as_path(),
                false,
            )?;
            println!(
                "{}",
                serde_json::json!({"downloaded_bytes":bytes,"sha256":sha256,"output":output})
            );
        }
        "upload" | "update" => {
            let (input, mtime) = upload.unwrap();
            let temp_dir = crate::session::config_dir().join("transfer-tmp");
            crate::sync::runner::private_directory(&temp_dir)?;
            let source = copy_in(&temp_dir, input)?;
            let size = std::fs::metadata(&source).map_err(|e| e.to_string())?.len();
            if command == "upload" {
                sync.upload_from(&path, &source, mtime, None)?;
                let returned = stage_in(&temp_dir)?;
                sync.download_to(&path, None, &returned)?;
                let sha256 = digest_file(&source)?;
                if digest_file(&returned)? != sha256 {
                    return Err("上传后回读内容不一致，文件保留供检查".into());
                }
                println!(
                    "{}",
                    serde_json::json!({"uploaded_bytes":size,"sha256":sha256,"readback_matches":true,"path":path})
                );
            } else {
                let meta = sync
                    .list_at(path.rsplit_once('/').unwrap().0)?
                    .into_iter()
                    .find(|f| f.name == remote.rsplit('/').next().unwrap() && !f.is_dir)
                    .ok_or("更新目标不存在")?;
                let expected = sync.file_stamp(&path, meta.size)?;
                let backups = crate::session::config_dir().join("recovery");
                crate::sync::runner::private_directory(&backups)?;
                let old = stage_in(&backups)?;
                sync.download_to(&path, None, &old)?;
                if crate::sync::delta::fingerprint_file(&old)? != expected.fingerprint {
                    return Err("备份期间 NAS 版本改变，请重试".into());
                }
                let backup = backups.join(format!(
                    "{}-{}",
                    digest(path.as_bytes()),
                    digest_file(&old)?
                ));
                publish(old, &backup, true)?;
                let stats = sync.upload_from(&path, &source, mtime, Some(&expected))?;
                println!(
                    "{}",
                    serde_json::json!({"updated_bytes":size,"wire_bytes":stats.wire_bytes,"delta":stats.delta,"saved_bytes":size.saturating_sub(stats.wire_bytes),"signature_verified":true,"path":path})
                );
            }
        }
        "mkdir" => {
            sync.mkdir(&path)?;
            println!("{}", serde_json::json!({"directory_created":path}));
        }
        "delete" => {
            let meta = sync
                .list_at(path.rsplit_once('/').unwrap().0)?
                .into_iter()
                .find(|f| f.name == remote.rsplit('/').next().unwrap())
                .ok_or("删除目标不存在")?;
            let expected = if meta.is_dir {
                meta.directory_entry(remote.clone())
            } else {
                sync.file_stamp(&path, meta.size)?
            };
            sync.remove(&path, &expected)?;
            println!("{}", serde_json::json!({"deleted":path}));
        }
        "self-test" => println!(
            "{}",
            serde_json::json!({"self_test_bytes":sync.self_test()?,"readback_matches":true,"test_file_deleted":true})
        ),
        _ => unreachable!(),
    }
    Ok(())
}

static STOP: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
extern "C" fn stop_signal(_: libc::c_int) {
    STOP.store(true, std::sync::atomic::Ordering::Relaxed);
}

fn digest(bytes: &[u8]) -> String {
    crate::proto::fnos_ws::sha256(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn download_publication_never_overwrites_an_existing_destination() {
        let dir = std::env::temp_dir().join(format!(
            "fnsync-output-{}",
            crate::sync::client::uuid().unwrap()
        ));
        std::fs::create_dir(&dir).unwrap();
        let output = dir.join("file.txt");
        std::fs::write(&output, b"original").unwrap();
        let tmp = stage_in(&dir).unwrap();
        std::fs::write(&tmp, b"replacement").unwrap();
        assert!(publish(tmp, &output, false).is_err());
        assert_eq!(std::fs::read(&output).unwrap(), b"original");
        let new = dir.join("new.txt");
        let tmp = stage_in(&dir).unwrap();
        std::fs::write(&tmp, b"complete").unwrap();
        publish(tmp, &new, false).unwrap();
        assert_eq!(std::fs::read(&new).unwrap(), b"complete");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 2);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn deletion_approval_is_limited_to_one_ordinary_two_way_round() {
        let plan = "a".repeat(64);
        for (command, other) in [
            ("mount", vec![]),
            ("sync", vec!["--duration", "10"]),
            ("sync", vec!["--preserve-remote"]),
            ("sync", vec!["--mode", "upload"]),
        ] {
            let mut args = vec!["--transfer", command, "--approve-remote-deletes", &plan];
            args.extend(other);
            let error = run(&args.into_iter().map(String::from).collect::<Vec<_>>()).unwrap_err();
            assert!(error.contains("仅适用于单轮双向同步"), "{error}");
        }
    }

    #[test]
    fn invalid_cli_arguments_fail_before_any_network_connection() {
        for args in [
            vec!["--transfer", "upload"],
            vec!["--transfer", "download", "--host", "localhost"],
            vec!["--transfer", "delete", "--host", "localhost"],
            vec!["--transfer", "shares", "--unknown"],
        ] {
            assert!(run(&args.into_iter().map(String::from).collect::<Vec<_>>()).is_err());
        }
    }
}
