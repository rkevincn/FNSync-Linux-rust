//! Opt-in live acceptance. Every mutation stays in a newly created UUID root.
use super::{
    client::{uuid, LoginSession, SyncClient},
    demand::DemandMount,
    nas_remote::NasRemote,
    remote::{RemoteEntry, RemoteFs, SharedRemote, Transfer, TransferStats},
    runner::Runner,
};
use crate::{
    model::{Filter, Mode},
    proto::addr::Target,
};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
fn require(ok: bool, msg: &str) -> Result<(), String> {
    if ok {
        Ok(())
    } else {
        Err(msg.into())
    }
}
struct Counted {
    inner: NasRemote,
    reads: Arc<AtomicUsize>,
}
impl RemoteFs for Counted {
    fn supports_directory_remove(&self) -> bool {
        self.inner.supports_directory_remove()
    }
    fn accepts(&self, path: &str, size: u64) -> bool {
        self.inner.accepts(path, size)
    }
    fn identity(&self) -> String {
        self.inner.identity()
    }
    fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.inner.scan()
    }
    fn scan_all(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.inner.scan_all()
    }
    fn stat(&mut self, path: &str) -> Result<Option<RemoteEntry>, String> {
        self.inner.stat(path)
    }
    fn read_to(
        &mut self,
        path: &str,
        basis: Option<&Path>,
        destination: &Path,
    ) -> Result<TransferStats, String> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.read_to(path, basis, destination)
    }
    fn write_from(
        &mut self,
        path: &str,
        source: &Path,
        expected: Option<&RemoteEntry>,
    ) -> Result<TransferStats, String> {
        self.inner.write_from(path, source, expected)
    }
    fn read(&mut self, p: &str, b: Option<&[u8]>) -> Result<Transfer, String> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.read(p, b)
    }
    fn write(
        &mut self,
        p: &str,
        b: &[u8],
        e: Option<&RemoteEntry>,
    ) -> Result<TransferStats, String> {
        self.inner.write(p, b, e)
    }
    fn mkdir(&mut self, p: &str) -> Result<(), String> {
        self.inner.mkdir(p)
    }
    fn remove(&mut self, p: &str, e: &RemoteEntry) -> Result<(), String> {
        self.inner.remove(p, e)
    }
}
fn connect(target: &Target, credentials: &Path, root: &str) -> Result<NasRemote, String> {
    Ok(NasRemote::new(
        SyncClient::connect(
            LoginSession::login(target.clone(), credentials)?,
            root.into(),
        )?,
        Filter::default(),
    ))
}
// Parent protection must cover excluded user files and directories as well.
// Task filtering applies only to the new acceptance root's sync operations.
fn full_snapshot(remote: &mut NasRemote) -> Result<BTreeMap<String, RemoteEntry>, String> {
    let root = remote.client.root().to_owned();
    let mut pending = vec![root.clone()];
    let mut tree = BTreeMap::new();
    while let Some(parent) = pending.pop() {
        for file in remote.client.list_at(&parent)? {
            let absolute = format!("{parent}/{}", file.name);
            let path = absolute
                .strip_prefix(&format!("{root}/"))
                .ok_or("快照路径越界")?
                .to_owned();
            if file.is_dir {
                tree.insert(
                    path.clone(),
                    RemoteEntry { content_hash: None,
                        server_revision: None,
                        path,
                        is_dir: true,
                        directory_birth_time: None,
                        size: 0,
                        mtime: file.mtime,
                        fingerprint: String::new(),
                        version: 0,
                        content_version: 0,
                        generation: 0,
                    },
                );
                pending.push(absolute);
            } else {
                tree.insert(path, remote.client.file_stamp(&absolute, file.size)?);
            }
        }
    }
    Ok(tree)
}
pub fn run(target: Target, credentials: &Path, root: &str) -> Result<(), String> {
    let mut parent = connect(&target, credentials, root)?;
    eprintln!("验收：只读核对共享目录");
    let before = full_snapshot(&mut parent)?;
    let name = format!("sync-acceptance-{}", uuid()?);
    parent.mkdir(&name)?;
    let test_root = format!("{root}/{name}");
    let dir = std::env::temp_dir().join(format!("fnsync-acceptance-{}", uuid()?));
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let mut verified = None;
    let result = (|| -> Result<(), String> {
        let mut remote = connect(&target, credentials, &test_root)?;
        let local = dir.join("local");
        let state = dir.join("state");
        let mut runner = Runner::new(
            &local,
            &state,
            test_root.clone(),
            Mode::TwoWay,
            Filter::default(),
        )?;
        let data: Vec<u8> = (0..32768)
            .map(|i| ((i * 19 + i / 113) % 251) as u8)
            .collect();
        std::fs::write(local.join("data.bin"), &data).map_err(|e| e.to_string())?;
        eprintln!("验收：首次上传");
        let first = runner.run(&mut remote)?;
        require(first.uploaded == 1 && first.failed == 0, "首次真实上传失败")?;
        let mut pc = data.clone();
        pc[4096..4160].fill(87);
        std::fs::write(local.join("data.bin"), &pc).map_err(|e| e.to_string())?;
        eprintln!("验收：已有文件增量上传");
        let update = runner.run(&mut remote)?;
        require(
            update.uploaded == 1 && update.failed == 0 && update.delta_saved_bytes > 0,
            "增量上传或同大小修改失败",
        )?;
        require(
            remote.read("data.bin", None)?.bytes == pc,
            "增量上传回读不一致",
        )?;
        let mut nas = pc.clone();
        nas[16384..16448].fill(92);
        let entry = remote.scan()?["data.bin"].clone();
        remote.write("data.bin", &nas, Some(&entry))?;
        eprintln!("验收：增量下载");
        let download = runner.run(&mut remote)?;
        require(
            download.downloaded == 1 && download.failed == 0 && download.delta_saved_bytes > 0,
            "增量下载失败",
        )?;
        require(
            std::fs::read(local.join("data.bin")).map_err(|e| e.to_string())? == nas,
            "增量下载本地不一致",
        )?;
        let mut a = nas.clone();
        a[20000..20064].fill(47);
        std::fs::write(local.join("data.bin"), &a).map_err(|e| e.to_string())?;
        let mut b = nas.clone();
        b[24000..24064].fill(53);
        let entry = remote.scan()?["data.bin"].clone();
        remote.write("data.bin", &b, Some(&entry))?;
        eprintln!("验收：两侧修改冲突");
        let conflict = runner.run(&mut remote)?;
        require(
            conflict.conflicts == 1 && conflict.failed == 0,
            "双方修改没有正确保留冲突",
        )?;
        let tree = remote.scan()?;
        let copy = tree
            .keys()
            .find(|p| p.starts_with("data - Conflicted Copy ") && p.ends_with(".bin"))
            .ok_or("NAS缺少冲突副本")?
            .clone();
        require(remote.read(&copy, None)?.bytes == a, "NAS冲突副本内容错误")?;
        require(
            std::fs::read(local.join(&copy)).map_err(|e| e.to_string())? == a,
            "本地冲突副本错误",
        )?;
        require(
            std::fs::read(local.join("data.bin")).map_err(|e| e.to_string())? == b,
            "本地NAS原版本没有保留",
        )?;
        drop(runner);
        let mut restart = Runner::new(
            &local,
            &state,
            test_root.clone(),
            Mode::TwoWay,
            Filter::default(),
        )?;
        let steady = restart.run(&mut remote)?;
        require(
            steady.uploaded == 0
                && steady.downloaded == 0
                && steady.conflicts == 0
                && steady.failed == 0,
            "重启基准未稳定",
        )?;
        std::fs::remove_file(local.join(&copy)).map_err(|e| e.to_string())?;
        let delete = restart.run(&mut remote)?;
        require(
            delete.deleted == 1 && delete.failed == 0 && !remote.scan()?.contains_key(&copy),
            "本地删除未传播NAS",
        )?;
        std::fs::create_dir(local.join("folder")).map_err(|e| e.to_string())?;
        std::fs::write(local.join("folder/child.txt"), b"nested").map_err(|e| e.to_string())?;
        require(restart.run(&mut remote)?.failed == 0, "嵌套目录上传失败")?;
        std::fs::remove_dir_all(local.join("folder")).map_err(|e| e.to_string())?;
        let removed = restart.run(&mut remote)?;
        require(
            removed.failed == 0
                && removed.retained_dirs == 1
                && !remote.scan()?.contains_key("folder/child.txt"),
            "子文件删除/安全保留目录失败",
        )?;
        let reads = Arc::new(AtomicUsize::new(0));
        let shared: SharedRemote = Arc::new(Mutex::new(Box::new(Counted {
            inner: remote,
            reads: reads.clone(),
        })));
        let mountpoint = dir.join("mnt");
        let cache = dir.join("cache");
        eprintln!("验收：普通进程的FUSE按需读写");
        let mut mount = DemandMount::start(&mountpoint, &cache, shared.clone(), Mode::TwoWay)?;
        let mut stage = "占位元数据";
        let fuse_result = (|| -> Result<(), String> {
            require(
                std::fs::read_dir(&mountpoint)
                    .map_err(|e| e.to_string())?
                    .count()
                    == 2,
                "按需目录没有显示远端文件",
            )?;
            require(
                std::fs::metadata(mountpoint.join("data.bin"))
                    .map_err(|e| e.to_string())?
                    .len()
                    == b.len() as u64,
                "占位元数据大小错误",
            )?;
            require(
                reads.load(Ordering::Relaxed) == 0,
                "metadata扫描意外下载内容",
            )?;
            stage = "首次读取";
            eprintln!("FUSE验收：{stage}");
            require(
                std::fs::read(mountpoint.join("data.bin")).map_err(|e| e.to_string())? == b,
                "普通应用第一次read内容不符",
            )?;
            let once = reads.load(Ordering::Relaxed);
            require(once == 1, "首读应下载一次")?;
            stage = "缓存命中";
            require(
                std::fs::read(mountpoint.join("data.bin")).map_err(|e| e.to_string())? == b
                    && reads.load(Ordering::Relaxed) == once,
                "第二次read未命中缓存",
            )?;
            stage = "释放缓存后读取";
            eprintln!("FUSE验收：{stage}");
            mount.evict("data.bin")?;
            require(
                mount
                    .entries()
                    .iter()
                    .any(|(p, _, placeholder)| p == "data.bin" && *placeholder),
                "释放缓存未回占位",
            )?;
            require(
                std::fs::read(mountpoint.join("data.bin")).map_err(|e| e.to_string())? == b
                    && reads.load(Ordering::Relaxed) == once + 1,
                "释放后未重新下载",
            )?;
            let mut edit = b.clone();
            edit[1000..1064].fill(62);
            stage = "已有文件写回";
            eprintln!("FUSE验收：{stage}");
            {
                use std::io::Write;
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .truncate(true)
                    .open(mountpoint.join("data.bin"))
                    .map_err(|e| e.to_string())?;
                file.write_all(&edit).map_err(|e| e.to_string())?;
                file.sync_all().map_err(|e| e.to_string())?;
            }
            let report = mount.tick()?;
            require(
                report.errors.is_empty(),
                &format!("写回错误：{:?}", report.errors),
            )?;
            require(
                shared
                    .lock()
                    .map_err(|_| "remote poisoned")?
                    .read("data.bin", None)?
                    .bytes
                    == edit,
                "普通文件编辑未写回NAS",
            )?;
            stage = "新文件创建与写回";
            eprintln!("FUSE验收：{stage}");
            std::fs::write(mountpoint.join("new.txt"), b"new through FUSE")
                .map_err(|e| e.to_string())?;
            // close(2) may return before FUSE RELEASE reaches the worker.
            // Exercise ordinary close and wait for scheduled writeback, without
            // assuming the file is already closed on the FUSE side at tick #1.
            let mut appeared = false;
            for _ in 0..20 {
                let report = mount.tick()?;
                require(
                    report.errors.is_empty(),
                    &format!("新建错误：{:?}", report.errors),
                )?;
                if shared
                    .lock()
                    .map_err(|_| "remote poisoned")?
                    .stat("new.txt")?
                    .is_some()
                {
                    appeared = true;
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            require(appeared, "普通close后新文件未在调度期间上传")?;
            require(
                shared
                    .lock()
                    .map_err(|_| "remote poisoned")?
                    .read("new.txt", None)?
                    .bytes
                    == b"new through FUSE",
                "FUSE新建未上传",
            )?;
            stage = "重命名写回";
            eprintln!("FUSE验收：{stage}");
            std::fs::rename(mountpoint.join("new.txt"), mountpoint.join("renamed.txt"))
                .map_err(|e| e.to_string())?;
            let report = mount.tick()?;
            require(
                report.errors.is_empty(),
                &format!("重命名错误：{:?}", report.errors),
            )?;
            require(
                shared
                    .lock()
                    .map_err(|_| "remote poisoned")?
                    .scan()?
                    .contains_key("renamed.txt"),
                "FUSE重命名未写回",
            )?;
            stage = "删除写回";
            eprintln!("FUSE验收：{stage}");
            std::fs::remove_file(mountpoint.join("renamed.txt")).map_err(|e| e.to_string())?;
            let report = mount.tick()?;
            require(
                report.errors.is_empty(),
                &format!("删除错误：{:?}", report.errors),
            )?;
            require(
                !shared
                    .lock()
                    .map_err(|_| "remote poisoned")?
                    .scan()?
                    .contains_key("renamed.txt"),
                "FUSE删除未写回",
            )?;
            Ok(())
        })();
        let stop = mount.stop();
        fuse_result.map_err(|e| format!("FUSE验收/{stage}：{e}"))?;
        stop?;
        eprintln!("验收：空文件创建、更新及清空");
        {
            let mut r = shared.lock().map_err(|_| "remote poisoned")?;
            r.write("empty.txt", b"", None)?;
            require(
                r.read("empty.txt", None)?.bytes.is_empty(),
                "空文件下载失败",
            )?;
            let entry = r.stat("empty.txt")?.ok_or("空文件创建后不存在")?;
            r.write("empty.txt", b"nonempty", Some(&entry))?;
            require(
                r.read("empty.txt", None)?.bytes == b"nonempty",
                "空文件更新失败",
            )?;
            let entry = r.stat("empty.txt")?.ok_or("更新文件不存在")?;
            r.write("empty.txt", b"", Some(&entry))?;
            require(r.read("empty.txt", None)?.bytes.is_empty(), "清空文件失败")?;
            let entry = r.stat("empty.txt")?.ok_or("清空文件不存在")?;
            r.remove("empty.txt", &entry)?;
        }
        let gui = std::env::var_os("FNSYNC_VERIFY_GUI").is_some();
        if gui {
            eprintln!("验收：真实GUI普通同步与按需同步");
            let mut command = std::process::Command::new("python3");
            command
                .arg("analysis/gui_acceptance.py")
                .arg("--binary")
                .arg(std::env::current_exe().map_err(|e| e.to_string())?)
                .arg("--credentials")
                .arg(std::fs::canonicalize(credentials).map_err(|e| e.to_string())?)
                .arg("--host")
                .arg(&target.host)
                .arg("--port")
                .arg(target.port.to_string())
                .arg("--root")
                .arg(&test_root)
                .arg("--workdir")
                .arg(dir.join("gui"));
            if !target.https {
                command.arg("--http");
            }
            let status = command.status().map_err(|e| e.to_string())?;
            require(status.success(), "GUI验收失败；见子进程错误")?;
        }
        verified = Some(
            serde_json::json!({"first_upload":first,"incremental_upload":update,"incremental_download":download,"conflict":conflict,"restart_steady":true,"delete":delete,"empty_file_lifecycle":true,"gui_verified":gui,"fuse":{"metadata_reads":0,"first_read_downloads":1,"second_read_cached":true,"evict_rehydrates":true,"ordinary_write_verified":true,"create_rename_delete_verified":true,"unmounted":true}}),
        );
        Ok(())
    })();
    // All writers have stopped. Remove only this invocation's root.
    let cleanup = (|| -> Result<(), String> {
        parent.client.cleanup_acceptance_root(&test_root)?;
        require(
            full_snapshot(&mut parent)? == before,
            "原共享的元数据或签名改变",
        )?;
        Ok(())
    })();
    let _ = std::fs::remove_dir_all(&dir);
    if let Err(e) = cleanup {
        return Err(format!("验收清理失败：{e}；请检查 {test_root}"));
    }
    result?;
    let mut details = verified.ok_or("验收没有生成结果")?;
    details["cleanup_verified"] = true.into();
    details["original_shared_files"] = before.values().filter(|e| !e.is_dir).count().into();
    details["original_shared_bytes"] = before
        .values()
        .filter(|e| !e.is_dir)
        .map(|e| e.size)
        .sum::<u64>()
        .into();
    details["original_shared_unchanged"] = true.into();
    details["original_shared_snapshot_complete"] = true.into();
    std::fs::write(
        "analysis/complete-sync-results.json",
        serde_json::to_vec_pretty(&details).map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    println!("{details}");
    Ok(())
}

#[cfg(test)]
mod large_live {
    use super::*;
    use std::io::{Seek, SeekFrom, Write};

    #[test]
    fn preserve_originals_on_nas() {
        let Ok(host) = std::env::var("FNSYNC_PUBLICATION_TEST_HOST") else {
            return;
        };
        let root = std::env::var("FNSYNC_PUBLICATION_TEST_ROOT").unwrap();
        let credentials = std::env::var("FNSYNC_PUBLICATION_TEST_CREDENTIALS").unwrap();
        let target = Target {
            host,
            port: 5667,
            https: true,
        };
        let session = |root: &str| connect(&target, Path::new(&credentials), root);
        let mut parent = session(&root).unwrap();
        let name = format!("sync-acceptance-{}", uuid().unwrap());
        let test_root = format!("{root}/{name}");
        let dir = tempfile::tempdir().unwrap();
        parent.mkdir(&name).unwrap();
        let check = (|| -> Result<(), String> {
            let mut editor = session(&test_root)?;
            let mut task = session(&test_root)?;
            editor.write("report.txt", b"original", None)?;
            let local = dir.path().join("files");
            let mut runner = Runner::new(
                &local,
                &dir.path().join("state"),
                test_root.clone(),
                Mode::TwoWay,
                Filter::default(),
            )?;
            runner.set_preserve_remote_originals(true);
            require(runner.run(&mut task)?.failed == 0, "首次下载失败")?;
            let path = local.join("report.txt");
            std::fs::write(&path, b"PC edit").map_err(|e| e.to_string())?;
            let base = editor.stat("report.txt")?.ok_or("原件缺失")?;
            editor.write("report.txt", b"NAS edit", Some(&base))?;
            let pass = runner.run(&mut task)?;
            require(
                pass.failed == 0 && pass.conflicts == 1,
                "并发编辑未保留副本",
            )?;
            let tree = editor.scan_all()?;
            require(tree.len() == 2, "并发编辑后的文件数不符")?;
            let sibling = tree
                .keys()
                .find(|p| p.starts_with("report - Conflicted Copy ") && p.ends_with(".txt"))
                .ok_or("缺少冲突副本")?;
            require(
                editor.read("report.txt", None)?.bytes == b"NAS edit"
                    && editor.read(sibling, None)?.bytes == b"PC edit"
                    && std::fs::read(&path).map_err(|e| e.to_string())? == b"NAS edit",
                "冲突内容不符",
            )?;
            std::fs::write(&path, b"second edit").map_err(|e| e.to_string())?;
            let pass = runner.run(&mut task)?;
            require(
                pass.failed == 0 && pass.conflicts == 1,
                "单侧编辑未另存副本",
            )?;
            let tree = editor.scan_all()?;
            let next = tree
                .keys()
                .find(|p| {
                    p.starts_with("report - Conflicted Copy ")
                        && p.ends_with(".txt")
                        && *p != sibling
                })
                .ok_or("缺少第二个副本")?;
            require(
                tree.len() == 3 && editor.read(next, None)?.bytes == b"second edit",
                "第二个副本内容不符",
            )?;
            std::fs::remove_file(&path).map_err(|e| e.to_string())?;
            require(
                runner.run(&mut task)?.failed == 0
                    && editor.read("report.txt", None)?.bytes == b"NAS edit",
                "本地删除影响了 NAS 原件",
            )?;
            let remote: SharedRemote = Arc::new(Mutex::new(Box::new(task)));
            super::super::demand::verify_live_cache(
                dir.path(),
                remote,
                next,
                b"second edit",
                b"cache edit",
            )?;
            require(
                editor.read(next, None)?.bytes == b"cache edit"
                    && editor.read("report.txt", None)?.bytes == b"NAS edit",
                "按需写回副本后远端内容不符",
            )?;
            Ok(())
        })();
        parent.client.cleanup_acceptance_root(&test_root).unwrap();
        assert!(check.is_ok(), "{check:?}");
    }

    #[test]
    fn large_file_roundtrip_on_nas() {
        let Ok(host) = std::env::var("FNSYNC_LARGE_TEST_HOST") else {
            return;
        };
        let root = std::env::var("FNSYNC_LARGE_TEST_ROOT").unwrap();
        let credentials = std::env::var("FNSYNC_LARGE_TEST_CREDENTIALS").unwrap();
        let target = Target {
            host,
            port: 5667,
            https: true,
        };
        let mut parent = connect(&target, Path::new(&credentials), &root).unwrap();
        let before = full_snapshot(&mut parent).unwrap();
        let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let source = dir.path().join("source.bin");
        let output = dir.path().join("output.bin");
        let mut file = std::fs::File::create(&source).unwrap();
        let length = 257_u64 * 1024 * 1024 + 17;
        file.set_len(length).unwrap();
        file.seek(SeekFrom::End(-6)).unwrap();
        file.write_all(b"ending").unwrap();
        file.sync_all().unwrap();
        let name = format!("sync-acceptance-{}", uuid().unwrap());
        let test_root = format!("{root}/{name}");
        parent.mkdir(&name).unwrap();
        let check = (|| -> Result<(u64, u64), String> {
            let mut remote = connect(&target, Path::new(&credentials), &test_root)?;
            eprintln!("large NAS: uploading {length} bytes");
            remote.write_from("large.bin", &source, None)?;
            eprintln!("large NAS: full readback");
            remote.read_to("large.bin", None, &output)?;
            let hash = |p: &Path| super::super::runner::digest_file(p);
            require(hash(&source)? == hash(&output)?, "大文件首次回读不一致")?;
            let initial = remote.stat("large.bin")?.ok_or("上传目标不存在")?;
            file.seek(SeekFrom::Start(256 * 1024 * 1024 + 1))
                .map_err(|e| e.to_string())?;
            file.write_all(b"tail edit").map_err(|e| e.to_string())?;
            file.sync_all().map_err(|e| e.to_string())?;
            eprintln!("large NAS: updating tail");
            let up = remote.write_from("large.bin", &source, Some(&initial))?;
            let patched = dir.path().join("patched.bin");
            eprintln!("large NAS: delta readback");
            let down = remote.read_to("large.bin", Some(&output), &patched)?;
            require(hash(&source)? == hash(&patched)?, "大文件增量回读不一致")?;
            require(
                up.delta && down.delta && up.wire_bytes < length && down.wire_bytes < length,
                "大文件修改未走增量路径",
            )?;
            Ok((up.wire_bytes, down.wire_bytes))
        })();
        if let Err(e) = &check {
            eprintln!("大文件验收失败：{e}");
        }
        let mut parent = connect(&target, Path::new(&credentials), &root).unwrap();
        parent.client.cleanup_acceptance_root(&test_root).unwrap();
        assert_eq!(full_snapshot(&mut parent).unwrap(), before);
        let (up, down) = check.unwrap();
        println!("large NAS verified: file={length}, upload_delta={up}, download_delta={down}, original_entries={}",before.len());
    }
}
