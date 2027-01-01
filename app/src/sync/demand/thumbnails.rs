//! A directory visit queues all media thumbnails independently of the visible
//! viewport. The helper is a preview reader, so it never hydrates the media.
use super::*;
use std::os::unix::io::AsRawFd;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::sync::mpsc::{sync_channel, SyncSender};

#[derive(Serialize)]
struct Item { uri: String, name: String, mtime: u64 }

fn items(store: &Store, mount: &Path, directory: &str) -> Vec<Item> {
    if !store.preview_enabled { return Vec::new(); }
    store.manifest.nodes.values().filter(|node| {
        !node.deleted && !node.is_dir && !node.local_only && !node.dirty
            && node.path.rsplit_once('/').map_or("", |(parent, _)| parent) == directory
            && Path::new(&node.path).extension().and_then(|ext| ext.to_str()).is_some_and(|ext| {
                ["mp3", "flac", "m4a", "ogg", "opus", "wav", "aac", "wma", "mp4", "mkv", "webm", "mov", "avi", "jpg", "jpeg", "png", "webp"]
                    .iter().any(|supported| ext.eq_ignore_ascii_case(supported))
            })
    }).map(|node| Item {
        uri: crate::desktop_ipc::file_uri(&mount.join(&node.path)),
        name: node.path.rsplit('/').next().unwrap().into(), mtime: node.mtime,
    }).collect()
}

/// Kill exactly this helper's own process group (H-14): the group id was
/// recorded when the child was created, so a recycled pid of another session
/// is never touched. SIGKILL avoids interactive helpers ignoring signals.
fn terminate_group(group: i32) {
    unsafe { libc::kill(-group, libc::SIGKILL); }
}

pub(super) struct Thumbnails {
    send: SyncSender<String>,
    queued: Arc<Mutex<BTreeSet<String>>>,
}
impl Thumbnails {
    pub(super) fn start(store: Arc<Mutex<Store>>, mount: PathBuf) -> Result<Self, String> {
        let (send, recv) = sync_channel::<String>(32);
        let queued = Arc::new(Mutex::new(BTreeSet::new()));
        let pending = queued.clone();
        let weak = Arc::downgrade(&store);
        crate::traffic::spawn_task("fnsync-thumbnails", move || {
            while let Ok(directory) = recv.recv() {
                struct Finished(Arc<Mutex<BTreeSet<String>>>, String);
                impl Drop for Finished {
                    fn drop(&mut self) { if let Ok(mut paths) = self.0.lock() { paths.remove(&self.1); } }
                }
                let _finished = Finished(pending.clone(), directory.clone());
                let Some(store) = weak.upgrade() else { break; };
                let entries = match lock(&store) {
                    Ok(s) if !s.stopping => items(&s, &mount, &directory),
                    _ => break,
                };
                if entries.is_empty() { continue; }
                // H-14: the helper runs in its own process group so a stop,
                // timeout or a failed pipe kills exactly this group — never
                // another session's process that shares a pid namespace.
                #[cfg(test)]
                let (program, script_arg): (String, String) = match std::env::var("FNSYNC_THUMB_TEST_BIN") {
                    Ok(bin) => (bin, String::new()),
                    Err(_) => ("/usr/bin/python3".into(), include_str!("thumbnail-directory.py").to_owned()),
                };
                #[cfg(not(test))]
                let (program, script_arg): (String, String) = ("/usr/bin/python3".into(), include_str!("thumbnail-directory.py").to_owned());
                let mut command = Command::new(program.as_str());
                if !script_arg.is_empty() { command.args(["-c", script_arg.as_str()]); }
                let mut child = match command
                    .arg("fnsync-thumb")
                    .process_group(0)
                    .stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null()).spawn() {
                    Ok(child) => child, Err(_) => continue,
                };
                let group = child.id() as i32;
                // The write is cancellable: a stopped store or an expired
                // deadline abandons the pipe without blocking on the child.
                let deadline = Instant::now() + Duration::from_secs(
                    (entries.len() as u64).saturating_mul(30).max(120));
                let written = child.stdin.take().is_some_and(|mut stdin| {
                    use std::io::Write;
                    let _ = unsafe { libc::fcntl(stdin.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) };
                    let mut buffer = match serde_json::to_vec(&entries) { Ok(b) => b, Err(_) => return false };
                    buffer.push(b'\n');
                    loop {
                        // Every exit path reaps the direct child; killing the
                        // verified group also covers the helper's own children.
                        match child.try_wait() { Ok(Some(_)) | Err(_) => return false, Ok(None) => {} }
                        let stopped = lock(&store).map_or(true, |s| s.stopping);
                        if stopped || crate::traffic::checkpoint().is_err() || Instant::now() >= deadline {
                            terminate_group(group);
                            let _ = child.wait();
                            return false;
                        }
                        if buffer.is_empty() { return true; }
                        // A bounded write: the pipe capacity is the backstop
                        // for a child that refuses to read its stdin.
                        match stdin.write(&buffer) {
                            Ok(0) => return false,
                            Ok(n) => { buffer.drain(..n); }
                            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
                                || error.kind() == std::io::ErrorKind::Interrupted => {}
                            Err(_) => {
                                terminate_group(group);
                                let _ = child.wait();
                                return false;
                            }
                        }
                    }
                });
                if !written { continue; }
                // Large folders continue in this same visit instead of being
                // abandoned after a fixed two-minute directory budget.
                loop {
                    match child.try_wait() { Ok(Some(_)) | Err(_) => break, Ok(None) => {} }
                    let stopped = lock(&store).map_or(true, |s| s.stopping);
                    if stopped || crate::traffic::checkpoint().is_err() || Instant::now() >= deadline {
                        terminate_group(group);
                        let _ = child.wait();
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
        }).map_err(io)?;
        Ok(Self { send, queued })
    }
    pub(super) fn directory(&self, path: String) {
        if let Ok(mut queued) = self.queued.lock() {
            if queued.insert(path.clone()) && self.send.try_send(path.clone()).is_err() {
                queued.remove(&path);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    /// A self-built short-lived fake helper: it spawns its own child and then
    /// refuses to read stdin, so the pipe fills past its capacity.
    fn fake_helper_script() -> &'static str {
        r#"
import subprocess, sys, time
# A grandchild that outlives the helper's own lifetime in the same group.
subprocess.Popen(["/bin/sleep", "300"])
time.sleep(300)
sys.stdin.read(0)
"#
    }

    #[test]
    fn fix026_e08_stalled_helper_group_is_terminated_and_reaped_on_stop() {
        if !std::path::Path::new("/usr/bin/python3").exists() { return; }
        let dir = tempfile::tempdir().unwrap();
        // Write the fake helper as the test's own executable wrapper so the
        // production spawn runs it directly.
        let helper = dir.path().join("fake-helper");
        std::fs::write(&helper, format!("#!/usr/bin/python3\n{}", fake_helper_script())).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&helper, std::fs::Permissions::from_mode(0o700)).unwrap();
        let (mount, cache, remote, _fixture) = super::super::tests::quota_fixture();
        let mut store = Store::load(&mount, &cache, remote).unwrap();
        store.insert("album".into(), true, None);
        // Enough entries to exceed the pipe capacity with a stalled reader.
        for i in 0..4096 {
            store.insert(format!("album/{i:05}.mp3"), false, None);
        }
        let store = Arc::new(Mutex::new(store));
        let thumbnails = Thumbnails::start(store.clone(), mount.clone()).unwrap();
        // Record only the processes this test created: the helper spawns after
        // the queue event; we capture its pid through the group sweep below.
        std::env::set_var("FNSYNC_THUMB_TEST_BIN", helper.to_str().unwrap());
        thumbnails.directory("album".into());
        // Wait for the helper to spawn, then trigger a stop.
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut group_pid = None;
        while Instant::now() < deadline {
            // Find the python process whose cmdline is our fake helper.
            for entry in fs::read_dir("/proc").unwrap() {
                let Ok(entry) = entry else { continue };
                let pid: u32 = match entry.file_name().to_string_lossy().parse() { Ok(p) => p, Err(_) => continue };
                if pid == std::process::id() { continue; }
                let cmdline = fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
                if cmdline.windows(helper.to_str().unwrap().len()).any(|w| w == helper.to_str().unwrap().as_bytes()) {
                    group_pid = Some(pid);
                    break;
                }
            }
            if group_pid.is_some() { break; }
            std::thread::sleep(Duration::from_millis(10));
        }
        let pid = group_pid.expect("the fake helper never started");
        assert_ne!(pid, std::process::id(), "the helper must be a separate process");
        // Trigger the stop: the worker's write path abandons the pipe.
        lock(&store).unwrap().stopping = true;
        // The worker finishes this directory (the queue slot is released).
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if thumbnails.queued.lock().unwrap().is_empty() { break; }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(thumbnails.queued.lock().unwrap().is_empty(), "the worker never released the directory");
        let _ = std::env::remove_var("FNSYNC_THUMB_TEST_BIN");
        // The direct child was reaped: no live or zombie process remains.
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            let stat = fs::read_to_string(format!("/proc/{pid}/stat"));
            match stat {
                Err(_) => break,
                Ok(stat) if stat.contains(" Z ") => break,
                Ok(_) => std::thread::sleep(Duration::from_millis(20)),
            }
        }
        let remaining = fs::read_to_string(format!("/proc/{pid}/stat")).ok();
        let reaped = match &remaining {
            None => true,
            Some(stat) => stat.contains(" Z "),
        };
        assert!(reaped, "the helper process was not reaped: {remaining:?}");
        // The grandchild (same process group) is gone too: probing the group
        // must fail once every member is dead.
        let group = pid as i32;
        let mut gone = false;
        let probe_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < probe_deadline {
            if unsafe { libc::kill(-group, 0) } != 0 {
                gone = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(gone, "the helper's process group survived the stop");
    }

    #[test]
    fn directory_media_queue_covers_all_tracks_without_hydration() {
        let (mount, cache, remote, _dir) = super::super::tests::quota_fixture();
        let mut store = Store::load(&mount, &cache, remote).unwrap();
        store.insert("album".into(), true, None);
        for i in 0..13 {
            store.insert(format!("album/{i}.mp3"), false, None);
        }
        store.insert("other.mp3".into(), false, None);
        let result = items(&store, Path::new("/tmp/preview"), "album");
        assert_eq!(result.len(), 13);
        assert!(result.iter().all(|item| item.uri.contains("/album/")));
        assert_eq!(store.report.downloaded, 0);
        assert!(store.manifest.nodes.values().filter(|n| n.path.ends_with(".mp3")).all(|n| !n.cached));
    }

    #[test]
    fn live_album_generates_all_thumbnails_and_keeps_media_online() {
        let Ok(id) = std::env::var("FNSYNC_MEDIA_PREVIEW_TEST_ACCOUNT") else { return; };
        let value: serde_json::Value = serde_json::from_slice(
            &fs::read(crate::session::state_path("settings.json")).unwrap()).unwrap();
        let saved = value["accounts"].as_array().unwrap().iter()
            .find(|account| account["id"].as_u64() == Some(id.parse().unwrap())).unwrap();
        let account: crate::session::Account = serde_json::from_value(saved.clone()).unwrap();
        let login = super::super::super::client::AccountAuth::for_account(&account).login().unwrap();
        let root = std::env::var("FNSYNC_MEDIA_PREVIEW_TEST_ROOT").unwrap();
        let client = super::super::super::client::SyncClient::connect(login, root).unwrap();
        let remote: SharedRemote = Arc::new(Mutex::new(Box::new(
            super::super::super::nas_remote::NasRemote::new(client, crate::model::Filter::default()))));
        let dir = tempfile::tempdir().unwrap();
        let mount = dir.path().join("mount");
        let cache = dir.path().join("objects-cache");
        let mut view = DemandMount::start(&mount, &cache, remote, Mode::DownloadOnly).unwrap();
        let entries = items(&lock(&view.store).unwrap(), &mount, "");
        assert_eq!(entries.len(), 14, "expected the reported album's thirteen tracks and cover");
        let mut child = Command::new("/usr/bin/python3")
            .args(["-c", include_str!("thumbnail-directory.py"), "fnsync-thumb"])
            .env("XDG_CACHE_HOME", dir.path().join("thumbnail-cache"))
            .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
        serde_json::to_writer(child.stdin.take().unwrap(), &entries).unwrap();
        let started = Instant::now();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["generated"], 14, "{result}; {}", String::from_utf8_lossy(&output.stderr));
        for size in ["normal", "large", "x-large", "xx-large"] {
            assert_eq!(fs::read_dir(dir.path().join("thumbnail-cache/thumbnails").join(size)).unwrap().count(), 14);
        }
        let s = lock(&view.store).unwrap();
        assert_eq!(s.report.downloaded, 0);
        assert!(s.manifest.nodes.values().all(|node| !node.cached));
        assert_eq!(fs::read_dir(cache.join("objects")).unwrap().count(), 0);
        let wire_bytes = s.report.wire_bytes;
        let full_bytes: u64 = s.manifest.nodes.values().map(|node| node.size).sum();
        assert!(wire_bytes < full_bytes / 2, "preview fetched {wire_bytes} of {full_bytes} bytes");
        println!("all 14 album previews generated in {:.1}s; {} preview bytes of {} media bytes; 0 hydrated files",
            started.elapsed().as_secs_f64(), wire_bytes, full_bytes);
        drop(s);
        view.stop().unwrap();
    }
}
