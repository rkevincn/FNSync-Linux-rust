//! A directory visit queues all media thumbnails independently of the visible
//! viewport. The helper is a preview reader, so it never hydrates the media.
use super::*;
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
                let mut child = match Command::new("/usr/bin/python3")
                    .args(["-c", include_str!("thumbnail-directory.py")])
                    .arg("fnsync-thumb")
                    .stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null()).spawn() {
                    Ok(child) => child, Err(_) => continue,
                };
                let written = child.stdin.take().is_some_and(|mut stdin| {
                    serde_json::to_writer(&mut stdin, &entries).is_ok()
                });
                if !written { let _ = child.kill(); }
                // Large folders continue in this same visit instead of being
                // abandoned after a fixed two-minute directory budget.
                let deadline = Instant::now() + Duration::from_secs(
                    (entries.len() as u64).saturating_mul(30).max(120));
                loop {
                    match child.try_wait() { Ok(Some(_)) | Err(_) => break, Ok(None) => {} }
                    let stopped = lock(&store).map_or(true, |s| s.stopping);
                    if stopped || crate::traffic::checkpoint().is_err() || Instant::now() >= deadline {
                        let _ = child.kill(); let _ = child.wait(); break;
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
