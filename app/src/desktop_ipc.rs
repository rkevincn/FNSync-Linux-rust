//! Version 1 desktop protocol: one newline-delimited JSON request and reply per
//! connection. The task worker owns all file mutations. Status queries only
//! consult the active mount's published metadata.
use crate::model::Filter;
use crate::sync::demand::{DemandMount, DesktopEntry, MountView, TransferSnapshot};
use crate::tasks::Command;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::{
    ffi::OsStrExt,
    fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    net::{UnixListener, UnixStream},
};
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    mpsc::Sender,
    Arc, Mutex, Weak,
};
use std::time::{Duration, Instant};

const MAX_REQUEST: u64 = 512 * 1024;
const MAX_URIS: usize = 512;

fn local_path(uri: &str) -> Option<PathBuf> {
    let path = uri.strip_prefix("file://")?;
    let path = path
        .strip_prefix("localhost/")
        .map(|rest| format!("/{rest}"))
        .unwrap_or_else(|| path.to_owned());
    if !path.starts_with('/') || path.starts_with("//") || path.contains(['?', '#']) {
        return None;
    }
    let path = percent_encoding::percent_decode_str(&path)
        .decode_utf8()
        .ok()?;
    if path.contains(['\0', '\\']) || path.split('/').any(|c| c == "." || c == "..") {
        return None;
    }
    Some(PathBuf::from(path.as_ref()))
}

pub(crate) fn file_uri(path: &Path) -> String {
    // Keep separators readable; encode all other non-alphanumerics including
    // literal percent signs, so the result round-trips through local_path.
    let components: Vec<_> = path
        .as_os_str()
        .as_bytes()
        .split(|c| *c == b'/')
        .map(|s| {
            percent_encoding::percent_encode(s, percent_encoding::NON_ALPHANUMERIC).to_string()
        })
        .collect();
    format!("file://{}", components.join("/"))
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileAction {
    Hydrate,
    Pin,
    Unpin,
    Evict,
    Delete,
}

#[derive(Default)]
struct Progress {
    action: Option<&'static str>,
    pending: usize,
    results: Vec<Value>,
    succeeded: usize,
    skipped: usize,
    failed: usize,
}
impl Progress {
    fn record(&mut self, uri: String, status: &str, reason: Option<String>) {
        match status {
            "ok" => self.succeeded += 1,
            "skipped" => self.skipped += 1,
            _ => self.failed += 1,
        }
        self.results
            .push(json!({"uri":uri, "result":status, "reason":reason}));
    }
}

/// A file a request acts on. `folder` is set when the request was made on a
/// folder rather than on files picked one by one.
struct Target {
    path: String,
    uri: String,
    folder: Option<String>,
    size: u64,
}

/// A request to download a folder. Its folder reports the progress of the whole
/// request, which outlives the download of any single file in it.
struct FolderBatch {
    view: Arc<MountView>,
    folder: String,
    id: u64,
}
impl FolderBatch {
    fn begin(view: Arc<MountView>, folder: String, items: &[(String, u64)]) -> Self {
        let id = view.begin_batch_with_items(&folder, items);
        Self { view, folder, id }
    }
    fn current(&self, path: Option<&str>) {
        self.view.batch_current(&self.folder, self.id, path);
    }
}
impl Drop for FolderBatch {
    fn drop(&mut self) {
        self.view.end_batch(&self.folder, self.id);
    }
}

/// A task may stop after accepting a batch. Dropping a queued job completes
/// any remaining items so clients can distinguish failure from pending work.
pub struct FileJob {
    view: Weak<MountView>,
    action: FileAction,
    paths: Vec<Target>,
    progress: Arc<Mutex<Progress>>,
    batches: BTreeMap<String, FolderBatch>,
}
impl FileJob {
    fn new(
        view: &Arc<MountView>,
        action: FileAction,
        mut paths: Vec<Target>,
        progress: Arc<Mutex<Progress>>,
    ) -> Self {
        let mut batches = BTreeMap::new();
        if matches!(action, FileAction::Hydrate | FileAction::Pin) {
            // A multiple-file selection also has a fixed denominator at the root.
            if paths
                .iter()
                .filter(|target| target.folder.is_none())
                .count()
                > 1
            {
                for target in paths.iter_mut().filter(|target| target.folder.is_none()) {
                    target.folder = Some(String::new());
                }
            }
            let mut items: BTreeMap<String, Vec<(String, u64)>> = BTreeMap::new();
            for target in &paths {
                if let Some(folder) = &target.folder {
                    items
                        .entry(folder.clone())
                        .or_default()
                        .push((target.path.clone(), target.size));
                }
            }
            for (folder, items) in items {
                batches.insert(
                    folder.clone(),
                    FolderBatch::begin(view.clone(), folder, &items),
                );
            }
        }
        Self {
            view: Arc::downgrade(view),
            action,
            paths,
            progress,
            batches,
        }
    }
    pub fn run(mut self, mount: Option<&DemandMount>) {
        let Some(mount) =
            mount.filter(|m| self.view.ptr_eq(&Arc::downgrade(&m.desktop)) && m.desktop.active())
        else {
            return;
        };
        while let Some(target) = self.paths.pop() {
            let batch = target
                .folder
                .as_ref()
                .and_then(|folder| self.batches.get(folder));
            if let Some(batch) = batch {
                batch.current(Some(&target.path));
            }
            let result = match self.action {
                FileAction::Hydrate => mount.hydrate(&target.path),
                FileAction::Pin => mount
                    .set_pinned(&target.path, true)
                    .and_then(|_| mount.hydrate(&target.path)),
                FileAction::Unpin => mount.set_pinned(&target.path, false),
                FileAction::Evict => mount.evict(&target.path),
                FileAction::Delete => mount.delete(&target.path),
            };
            let status = match &result {
                Ok(_) => "ok",
                Err(e) if e.starts_with("EBUSY") => "skipped",
                Err(_) => "failed",
            };
            if let Some(batch) = batch {
                batch.view.batch_result(
                    &batch.folder,
                    batch.id,
                    &target.path,
                    target.size,
                    status,
                    result.as_ref().err().cloned(),
                );
                batch.current(None);
            }
            if let Err(error) = &result {
                if status == "failed" {
                    mount.record_action_error(&target.path, error.clone());
                }
            }
            let mut progress = self.progress.lock().unwrap();
            progress.record(target.uri, status, result.err());
            progress.pending -= 1;
        }
    }
}
impl Drop for FileJob {
    fn drop(&mut self) {
        let mut progress = self.progress.lock().unwrap();
        for target in self.paths.drain(..) {
            if let Some(batch) = target
                .folder
                .as_ref()
                .and_then(|folder| self.batches.get(folder))
            {
                batch.view.batch_result(
                    &batch.folder,
                    batch.id,
                    &target.path,
                    target.size,
                    "failed",
                    Some("按需挂载已停止".into()),
                );
            }
            progress.record(target.uri, "failed", Some("按需挂载已停止".into()));
            progress.pending -= 1;
        }
    }
}

struct Registration {
    task_id: u32,
    root: PathBuf,
    view: Weak<MountView>,
    command: Sender<Command>,
    filter: Filter,
    /// The kernel mount ID observed when this registration was made.
    registered_mount_id: Option<u64>,
}
#[derive(Default)]
pub struct Registry {
    mounts: Mutex<Vec<Registration>>,
    operations: Mutex<BTreeMap<u64, Arc<Mutex<Progress>>>>,
    sequence: AtomicU64,
    epoch: AtomicU64,
    /// The immutable alias snapshot the desktop coordinator published. Only
    /// a snapshot whose links and mounts are both still verifiably ours may
    /// hide a device row or accept a path alias.
    places: std::sync::RwLock<Arc<crate::desktop_places::Published>>,
}

struct Mounted {
    task_id: u32,
    root: PathBuf,
    /// The ID recorded at registration and the one seen in this read.
    registered_mount_id: Option<u64>,
    current_mount_id: Option<u64>,
    view: Arc<MountView>,
    tree: Arc<BTreeMap<String, DesktopEntry>>,
    command: Sender<Command>,
    filter: Filter,
}
impl Mounted {
    fn entry(&self, path: &str) -> Option<DesktopEntry> {
        // Filters never exclude the sync root, which stands for the whole tree.
        if path.is_empty() {
            return self.tree.get(path).copied();
        }
        self.tree.get(path).copied().filter(|e| {
            self.filter
                .exclude(path, (!e.directory).then_some(e.size))
                .is_none()
        })
    }
}

pub(crate) fn status_item(
    uri: &str,
    root: &Path,
    view: &MountView,
    path: &str,
    entry: DesktopEntry,
) -> Value {
    let status = view.status(path, entry.state);
    let transfer = (status.state == "transferring")
        .then(|| view.transfer_status(path))
        .flatten();
    let progress = transfer.as_ref().map_or(status.progress, |s| s.progress);
    json!({"uri":uri, "state":status.state, "progress":progress,
        "direction":transfer.as_ref().map(|s| s.direction),
        "phase":transfer.as_ref().map(|s| s.phase),
        "received":transfer.as_ref().map(|s| s.received), "total":transfer.as_ref().map(|s| s.total),
        "speed_bps":transfer.as_ref().and_then(|s| s.speed_bps), "eta_seconds":transfer.as_ref().and_then(|s| s.eta_seconds),
        "completed_files":transfer.as_ref().map(|s| s.completed_files), "total_files":transfer.as_ref().map(|s| s.total_files),
        "failed_files":transfer.as_ref().map(|s| s.failed_files), "skipped_files":transfer.as_ref().map(|s| s.skipped_files),
        "error":transfer.as_ref().and_then(|s| s.error.as_deref()),
        "directory":entry.directory, "pinned":entry.pinned, "size":entry.size,
        "root":root, "rel_path":path, "delete_allowed": !path.is_empty() && view.delete_allowed()})
}

/// Display state can be conflict even for an uncached placeholder. Recovery
/// counts use the separately published deletion metadata, with busy taking
/// precedence and unknown metadata refusing optimistic recovery claims.
fn delete_preview_class(class: Option<&'static str>, state: &str) -> &'static str {
    if matches!(state, "transferring" | "loading") {
        return "blocked";
    }
    match class {
        Some("placeholder") => "placeholder",
        Some("local") => "local",
        Some("directory") => "directory",
        _ => "blocked",
    }
}

impl Registry {
    /// Progress for the currently registered, real and active mount at root.
    pub fn transfers(&self, root: &Path) -> Vec<TransferSnapshot> {
        self.mounted()
            .into_iter()
            .find(|m| m.root == root)
            .map_or_else(Vec::new, |m| m.view.transfers())
    }
    pub fn register(
        &self,
        task_id: u32,
        root: &Path,
        view: &Arc<MountView>,
        command: Sender<Command>,
        filter: Filter,
    ) {
        let registered_mount_id = self.current_mount_id(root);
        let mut mounts = self.mounts.lock().unwrap();
        mounts.retain(|m| m.root != root && m.view.strong_count() > 0);
        mounts.push(Registration {
            task_id,
            root: root.into(),
            view: Arc::downgrade(view),
            command,
            filter,
            registered_mount_id,
        });
        self.epoch.fetch_add(1, Ordering::Relaxed);
    }

    /// Kernel mount ID of the FNSync mount at `root` right now, if unique.
    fn current_mount_id(&self, root: &Path) -> Option<u64> {
        let mountinfo = fs::read_to_string("/proc/self/mountinfo").ok()?;
        crate::sync::demand::fnsync_mount_id(&mountinfo, root)
    }

    /// Replace the published alias snapshot. Identical snapshots are ignored
    /// so a repeated check never wakes subscribers.
    pub fn publish_places(&self, next: crate::desktop_places::Published) {
        let mut slot = self.places.write().unwrap();
        if slot.as_ref() != &next {
            *slot = Arc::new(next);
            self.epoch.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn published_places(&self) -> Arc<crate::desktop_places::Published> {
        self.places.read().unwrap().clone()
    }

    /// The revision and the hiding authorisation read at the same instant.
    /// The epoch is re-read around the snapshot; a concurrent publication
    /// makes the pair stale and it is taken again.
    pub(crate) fn subscription_state(&self) -> (String, bool) {
        loop {
            let before = self.epoch.load(Ordering::Acquire);
            let mounts = self.mounted();
            let published = self.published_places();
            let revision = self.revision_for(&mounts);
            let places = !published.aliases.is_empty();
            if self.epoch.load(Ordering::Acquire) == before {
                return (revision, places);
            }
        }
    }
    fn mounted(&self) -> Vec<Mounted> {
        self.mounted_from(&fs::read_to_string("/proc/self/mountinfo").unwrap_or_default())
    }

    /// External unmounts also retire the exported state. Never stat a path
    /// inside FUSE, since even getattr can wait behind an active download.
    fn mounted_from(&self, mountinfo: &str) -> Vec<Mounted> {
        let mounts = self.mounts.lock().unwrap();
        if mounts.is_empty() {
            return Vec::new();
        }
        mounts
            .iter()
            .filter_map(|m| {
                let view = m.view.upgrade()?;
                if !view.active() || !crate::sync::demand::has_fnsync_mount(mountinfo, &m.root) {
                    return None;
                }
                let current_mount_id = crate::sync::demand::fnsync_mount_id(mountinfo, &m.root);
                let tree = view.tree.read().unwrap().clone();
                Some(Mounted {
                    task_id: m.task_id,
                    root: m.root.clone(),
                    registered_mount_id: m.registered_mount_id,
                    current_mount_id,
                    tree,
                    view,
                    command: m.command.clone(),
                    filter: m.filter.clone(),
                })
            })
            .collect()
    }
    fn handle(&self, request: Request) -> Result<Value, String> {
        if request.uris.len() > MAX_URIS {
            return Err("too many URIs".into());
        }
        if request.method == "operation" {
            let ops = self.operations.lock().unwrap();
            let progress = ops
                .get(&request.id.ok_or("missing operation id")?)
                .ok_or("unknown operation")?
                .lock()
                .unwrap();
            let offset = request
                .offset
                .unwrap_or_default()
                .min(progress.results.len());
            let end = (offset + 128).min(progress.results.len());
            return Ok(
                json!({"done":progress.pending==0,"pending":progress.pending,
                "action":progress.action,
                "message": (progress.action == Some("delete")).then(|| format!("本地删除已登记 {} 项，等待同步到 NAS；跳过 {}，失败 {}", progress.succeeded, progress.skipped, progress.failed)),
                "succeeded":progress.succeeded,"skipped":progress.skipped,"failed":progress.failed,
                "items":progress.results[offset..end],"next":end,"total":progress.results.len()}),
            );
        }
        let mounts = self.mounted();
        let published = self.published_places();
        let resolve = |uri: &str| -> Option<(usize, String, DesktopEntry)> {
            let path = local_path(uri)?;
            let direct = mounts.iter().enumerate().find_map(|(i, m)| {
                let relative = path.strip_prefix(&m.root).ok()?.to_str()?;
                Some((i, relative.into(), m.entry(relative)?))
            });
            direct.or_else(|| {
                // Only a link that is still verifiably ours, whose task is
                // still the one registered for that exact root, and whose
                // kernel mount ID is unchanged, may act as a path alias.
                published.aliases.iter().find_map(|a| {
                    let relative = path.strip_prefix(&a.link).ok()?.to_str()?;
                    if !a.still_owned() {
                        return None;
                    }
                    let index = mounts.iter().position(|m| {
                        m.task_id == a.id
                            && m.root == a.root
                            && m.registered_mount_id.is_some()
                            && m.registered_mount_id == m.current_mount_id
                    })?;
                    Some((index, relative.to_owned(), mounts[index].entry(relative)?))
                })
            })
        };
        match request.method.as_str() {
            "changes" => Ok(json!({"revision": self.revision_for(&mounts)})),
            "status" => {
                let items: Vec<_> = request
                    .uris
                    .iter()
                    .map(|uri| {
                        if let Some((i, path, entry)) = resolve(uri) {
                            status_item(uri, &mounts[i].root, &mounts[i].view, &path, entry)
                        } else {
                            json!({"uri":uri,"state":null,"phase":null})
                        }
                    })
                    .collect();
                Ok(json!({"items":items}))
            }
            "delete_preview" => {
                let mut selected = Vec::new();
                let mut blocked = 0usize;
                for uri in &request.uris {
                    if let Some((i, path, _)) = resolve(uri) {
                        if !path.is_empty() && mounts[i].view.delete_allowed() {
                            selected.push((i, path));
                        } else {
                            blocked += 1;
                        }
                    } else {
                        blocked += 1;
                    }
                }
                let mut visited = HashSet::new();
                let mut dirs = 0usize;
                let mut placeholders = 0usize;
                let mut local_files = 0usize;
                for (i, path) in selected {
                    let prefix = format!("{path}/");
                    for (child, entry) in mounts[i]
                        .tree
                        .iter()
                        .filter(|(k, _)| *k == &path || k.starts_with(&prefix))
                    {
                        if !visited.insert((i, child.clone())) {
                            continue;
                        }
                        if mounts[i].entry(child).is_none() {
                            blocked += 1;
                            continue;
                        }
                        let status = mounts[i].view.status(child, entry.state);
                        match delete_preview_class(mounts[i].view.delete_class(child), status.state)
                        {
                            "placeholder" => placeholders += 1,
                            "local" => local_files += 1,
                            "directory" => dirs += 1,
                            _ => blocked += 1,
                        }
                    }
                }
                Ok(
                    json!({"placeholders":placeholders,"local_files":local_files,"blocked":blocked,"dirs":dirs}),
                )
            }
            "apply" => {
                let action = request.action.ok_or("missing action")?;
                let mut seen = HashSet::new();
                let mut batches = BTreeMap::<usize, Vec<Target>>::new();
                let mut progress = Progress::default();
                if matches!(action, FileAction::Delete) {
                    progress.action = Some("delete");
                }
                for uri in request.uris {
                    let Some((i, path, entry)) = resolve(&uri) else {
                        progress.record(uri, "skipped", Some("不在活动同步目录中".into()));
                        continue;
                    };
                    let mount = &mounts[i];
                    if matches!(action, FileAction::Delete) {
                        if path.is_empty() || !mount.view.delete_allowed() {
                            progress.record(uri, "skipped", Some("此位置不支持删除".into()));
                            continue;
                        }
                        if seen.iter().any(|(mi, p): &(usize, String)| {
                            *mi == i && (p == &path || path.starts_with(&format!("{p}/")))
                        }) {
                            continue;
                        }
                        // An ancestor replaces already selected descendants, irrespective of URI order.
                        if let Some(paths) = batches.get_mut(&i) {
                            paths.retain(|t| !t.path.starts_with(&format!("{path}/")));
                        }
                        seen.retain(|(mi, p)| *mi != i || !p.starts_with(&format!("{path}/")));
                        seen.insert((i, path.clone()));
                        batches.entry(i).or_default().push(Target {
                            path,
                            uri,
                            folder: None,
                            size: entry.size,
                        });
                        continue;
                    }
                    let batch = batches.entry(i).or_default();
                    let target = |folder: Option<String>| Target {
                        path: path.clone(),
                        uri: uri.clone(),
                        folder,
                        size: entry.size,
                    };
                    if entry.directory {
                        let prefix = if path.is_empty() {
                            String::new()
                        } else {
                            format!("{path}/")
                        };
                        let mut found = false;
                        for (child, entry) in mount
                            .tree
                            .range(prefix.clone()..)
                            .take_while(|(k, _)| k.starts_with(&prefix))
                        {
                            if entry.directory || mount.entry(child).is_none() {
                                continue;
                            }
                            found = true;
                            if seen.insert((i, child.clone())) {
                                batch.push(Target {
                                    path: child.clone(),
                                    uri: file_uri(&mount.root.join(child)),
                                    folder: Some(path.clone()),
                                    size: entry.size,
                                });
                            }
                        }
                        if !found {
                            progress.record(uri, "skipped", Some("目录没有可操作的文件".into()));
                        }
                    } else if seen.insert((i, path.clone())) {
                        batch.push(target(None));
                    }
                }
                progress.pending = seen.len();
                let progress = Arc::new(Mutex::new(progress));
                let sequence = self.sequence.fetch_add(1, Ordering::Relaxed) + 1;
                let id = (u64::from(std::process::id()) << 32) | sequence;
                {
                    let mut ops = self.operations.lock().unwrap();
                    while ops.len() >= 64 {
                        let done = ops
                            .iter()
                            .find(|(_, p)| p.lock().unwrap().pending == 0)
                            .map(|(k, _)| *k);
                        if let Some(key) = done {
                            ops.remove(&key);
                        } else {
                            return Err("too many pending operations".into());
                        }
                    }
                    ops.insert(id, progress.clone());
                }
                for (i, paths) in batches {
                    if paths.is_empty() {
                        continue;
                    }
                    let job = FileJob::new(&mounts[i].view, action, paths, progress.clone());
                    let _ = mounts[i].command.send(Command::Desktop(job));
                }
                Ok(json!({"id":id}))
            }
            "list" => {
                // The original array keeps its shape and meaning for every
                // existing client; the new fields are purely additive.
                let list: Vec<Value> = mounts
                    .iter()
                    .map(|m| {
                        let entries = m.tree.len();
                        json!({"root":m.root,"entries":entries})
                    })
                    .collect();
                let candidates: Vec<Value> = published
                    .aliases
                    .iter()
                    .filter_map(|a| {
                        if !a.still_owned() {
                            return None;
                        }
                        let mount = mounts.iter().find(|m| {
                            m.task_id == a.id
                                && m.root == a.root
                                && m.registered_mount_id.is_some()
                                && m.registered_mount_id == m.current_mount_id
                        })?;
                        let mount_id = mount.current_mount_id?;
                        Some(json!({"root":a.root,"mount_id":mount_id}))
                    })
                    .collect();
                let places = !candidates.is_empty();
                Ok(json!({"mounts":list,"places":places,"places_mounts":candidates}))
            }
            _ => Err("unknown method".into()),
        }
    }

    fn revision_for(&self, mounts: &[Mounted]) -> String {
        let mut revision = format!(
            "{}:{}",
            std::process::id(),
            self.epoch.load(Ordering::Relaxed)
        );
        for m in mounts {
            revision.push_str(&format!(":{}", m.view.revision.load(Ordering::Relaxed)));
            revision.push_str(&format!(":{}", m.view.transfer_revision()));
        }
        revision
    }

    pub(crate) fn current_revision(&self) -> String {
        let mounts = self.mounted();
        self.revision_for(&mounts)
    }
}

#[derive(Deserialize)]
struct Request {
    v: u8,
    method: String,
    #[serde(default)]
    uris: Vec<String>,
    action: Option<FileAction>,
    id: Option<u64>,
    offset: Option<usize>,
    token: Option<String>,
}

fn peer_uid(stream: &UnixStream) -> io::Result<u32> {
    let mut cred = std::mem::MaybeUninit::<libc::ucred>::uninit();
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    let rc = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            cred.as_mut_ptr().cast(),
            &mut len,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { cred.assume_init() }.uid)
}

fn read_message(stream: &UnixStream) -> io::Result<Vec<u8>> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut line = Vec::new();
    BufReader::new(stream.take(MAX_REQUEST + 1)).read_until(b'\n', &mut line)?;
    if line.len() as u64 > MAX_REQUEST || line.last() != Some(&b'\n') {
        return Err(io::Error::other("invalid desktop message length"));
    }
    Ok(line)
}

fn write_message(mut stream: &UnixStream, data: &Value) -> io::Result<()> {
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let mut bytes = serde_json::to_vec(data)?;
    bytes.push(b'\n');
    stream.write_all(&bytes)
}

pub struct Instance {
    _lock: File,
    path: PathBuf,
    listener: Option<UnixListener>,
    stopping: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

pub fn default_socket_path() -> io::Result<PathBuf> {
    let uid = unsafe { libc::geteuid() };
    let runtime = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(format!("/run/user/{uid}")));
    let meta = fs::symlink_metadata(&runtime)?;
    if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(io::Error::other(
            "XDG_RUNTIME_DIR must be a private user directory",
        ));
    }
    let config = crate::session::config_dir();
    crate::sync::runner::private_directory(&config).map_err(io::Error::other)?;
    let digest = crate::sync::remote::digest(fs::canonicalize(config)?.as_os_str().as_bytes());
    Ok(runtime.join(format!("fnsync-{}.sock", &digest[..16])))
}

/// Send one v1 JSON request to a running FNSync desktop instance and return its reply.
pub fn ctl_request(socket: &Path, payload: &Value) -> Result<Value, String> {
    let stream = UnixStream::connect(socket)
        .map_err(|e| format!("无法连接运行中的 FNSync 实例（{}）：{e}", socket.display()))?;
    let uid = peer_uid(&stream).map_err(|e| e.to_string())?;
    if uid != unsafe { libc::geteuid() } {
        return Err("FNSync 套接字属主不匹配".into());
    }
    write_message(&stream, payload).map_err(|e| e.to_string())?;
    let bytes = read_message(&stream).map_err(|e| e.to_string())?;
    let reply: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    if reply.get("v").and_then(Value::as_u64) != Some(1) {
        return Err("不支持的桌面协议版本".into());
    }
    if reply.get("ok").and_then(Value::as_bool) != Some(true) {
        let err = reply
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("请求失败");
        return Err(err.to_string());
    }
    Ok(reply)
}

const MAX_SUBSCRIBERS: u64 = 16;

struct SubscriberSlot(Arc<AtomicU64>);
impl Drop for SubscriberSlot {
    fn drop(&mut self) { self.0.fetch_sub(1, Ordering::AcqRel); }
}

fn subscriber_disconnected(stream: &UnixStream) -> bool {
    let mut descriptor = libc::pollfd {
        fd: stream.as_raw_fd(), events: libc::POLLIN, revents: 0,
    };
    let ready = unsafe { libc::poll(&mut descriptor, 1, 0) };
    if ready < 0 { return std::io::Error::last_os_error().kind() != io::ErrorKind::Interrupted; }
    if ready == 0 { return false; }
    if descriptor.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0 { return true; }
    // Subscribers only receive events after their one request. A readable
    // socket is EOF or unexpected client input; both terminate this stream.
    descriptor.revents & libc::POLLIN != 0
}

impl Instance {
    pub fn acquire(token: Option<&str>) -> io::Result<Option<Self>> {
        Self::at(default_socket_path()?, token)
    }
    pub(crate) fn at(path: PathBuf, token: Option<&str>) -> io::Result<Option<Self>> {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path.with_extension("lock"))?;
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
                match fs::symlink_metadata(&path) {
                    Ok(m) if m.file_type().is_socket() => fs::remove_file(&path)?,
                    Ok(_) => {
                        return Err(io::Error::other("unexpected file at desktop socket path"))
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                    Err(e) => return Err(e),
                }
                let listener = UnixListener::bind(&path)?;
                fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
                return Ok(Some(Self {
                    _lock: lock,
                    path,
                    listener: Some(listener),
                    stopping: Arc::default(),
                    thread: None,
                }));
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::WouldBlock {
                return Err(error);
            }
            if let Ok(stream) = UnixStream::connect(&path) {
                if peer_uid(&stream)? != unsafe { libc::geteuid() } {
                    return Err(io::Error::other("unexpected desktop socket owner"));
                }
                if write_message(&stream, &json!({"v":1,"method":"activate","token":token})).is_ok()
                    && read_message(&stream)
                        .ok()
                        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                        .is_some_and(|r| r["ok"] == true)
                {
                    return Ok(None);
                }
            }
            if Instant::now() >= deadline {
                return Err(io::Error::other(
                    "existing desktop instance is not responding",
                ));
            }
            std::thread::sleep(Duration::from_millis(40));
        }
    }
    pub fn serve(
        &mut self,
        registry: Arc<Registry>,
        activate: impl Fn(Option<String>) + Send + 'static,
    ) {
        let listener = self.listener.take().unwrap();
        let stopping = self.stopping.clone();
        let subscribers = Arc::new(AtomicU64::new(0));
        self.thread = Some(std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                if stopping.load(Ordering::Acquire) {
                    break;
                }
                if peer_uid(&stream).ok() != Some(unsafe { libc::geteuid() }) {
                    continue;
                }
                let parsed = (|| -> Result<Request, String> {
                    let bytes = read_message(&stream).map_err(|e| e.to_string())?;
                    let request: Request =
                        serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
                    if request.v != 1 {
                        return Err("unsupported desktop protocol version".into());
                    }
                    Ok(request)
                })();
                match parsed {
                    Ok(req) if req.method == "subscribe" => {
                        let prev = subscribers.fetch_add(1, Ordering::AcqRel);
                        if prev >= MAX_SUBSCRIBERS {
                            subscribers.fetch_sub(1, Ordering::AcqRel);
                            let _ = write_message(
                                &stream,
                                &json!({"v":1,"ok":false,"error":"too many subscribers"}),
                            );
                            continue;
                        }
                        let reg = registry.clone();
                        let stop = stopping.clone();
                        let slot = SubscriberSlot(subscribers.clone());
                        let _ = std::thread::Builder::new()
                            .name("fnsync-ipc-sub".into())
                            .spawn(move || {
                                let _slot = slot;
                                // The revision and the hiding authorisation
                                // always come from the same instant.
                                let (mut last, mut places) = reg.subscription_state();
                                if write_message(
                                    &stream,
                                    &json!({"v":1,"ok":true,"revision":last,"places":places}),
                                )
                                .is_ok()
                                {
                                    while !stop.load(Ordering::Acquire) {
                                        std::thread::sleep(Duration::from_millis(200));
                                        if subscriber_disconnected(&stream) { break; }
                                        let (cur, now) = reg.subscription_state();
                                        if cur != last || now != places {
                                            last = cur.clone();
                                            places = now;
                                            if write_message(
                                                &stream,
                                                &json!({"v":1,"event":"changes","revision":cur,"places":now}),
                                            )
                                            .is_err()
                                            {
                                                break;
                                            }
                                        }
                                    }
                                }
                            });
                    }
                    Ok(request) => {
                        let response = if request.method == "activate" {
                            activate(request.token);
                            Ok(json!({}))
                        } else {
                            registry.handle(request)
                        };
                        let mut reply = match response {
                            Ok(mut v) => {
                                v["ok"] = json!(true);
                                v
                            }
                            Err(e) => json!({"ok":false, "error":e}),
                        };
                        reply["v"] = json!(1);
                        let _ = write_message(&stream, &reply);
                    }
                    Err(e) => {
                        let _ = write_message(&stream, &json!({"v":1,"ok":false,"error":e}));
                    }
                }
            }
        }));
    }
}
impl Drop for Instance {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            let _ = UnixStream::connect(&self.path);
            let _ = thread.join();
        }
        let _ = fs::remove_file(&self.path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delete_preview_uses_recovery_metadata_even_when_display_state_is_conflict() {
        assert_eq!(
            delete_preview_class(Some("placeholder"), "conflict"),
            "placeholder"
        );
        assert_eq!(delete_preview_class(Some("local"), "conflict"), "local");
        assert_eq!(delete_preview_class(Some("blocked"), "cached"), "blocked");
        assert_eq!(delete_preview_class(None, "cached"), "blocked");
        assert_eq!(delete_preview_class(Some("future"), "online"), "blocked");
    }

    #[test]
    fn delete_preview_busy_entries_are_counted_only_as_blocked() {
        for class in ["placeholder", "local", "directory"] {
            for state in ["loading", "transferring"] {
                assert_eq!(delete_preview_class(Some(class), state), "blocked");
            }
        }
        assert_eq!(
            delete_preview_class(Some("directory"), "online"),
            "directory"
        );
    }

    #[test]
    fn fix026_c12_ipc_boundary_rejects_513_independent_uris() {
        let registry = Registry::default();
        // 513 distinct, non-overlapping URIs: each request must be refused by
        // the server-side boundary before any preview or apply work happens.
        let uris: Vec<String> = (0..513).map(|i| format!("file:///sync/item-{i}")).collect();
        for (method, extra) in [
            ("delete_preview", serde_json::Value::Null),
            ("apply", json!({"action": "delete"})),
        ] {
            let mut body = json!({"v": 1, "method": method, "uris": uris});
            if !extra.is_null() {
                body["action"] = extra["action"].clone();
            }
            let err = registry.handle(serde_json::from_value(body).unwrap()).unwrap_err();
            assert_eq!(err, "too many URIs", "{method} must reject 513 URIs");
        }
        // Exactly 512 distinct URIs pass the boundary (empty registry still
        // resolves nothing, but the limit check itself succeeds).
        let uris: Vec<String> = (0..512).map(|i| format!("file:///sync/item-{i}")).collect();
        let preview = registry
            .handle(serde_json::from_value(json!({"v":1,"method":"delete_preview","uris":uris})).unwrap())
            .unwrap();
        assert_eq!(preview["blocked"], json!(512));
    }

    #[test]
    fn delete_request_is_deserialized_and_keeps_directory_target_without_download_batch() {
        let request: Request = serde_json::from_value(
            json!({"v":1,"method":"apply","action":"delete","uris":["file:///sync/folder"]}),
        )
        .unwrap();
        assert!(matches!(request.action, Some(FileAction::Delete)));
        let view = Arc::new(MountView::default());
        let progress = Arc::new(Mutex::new(Progress {
            pending: 1,
            ..Default::default()
        }));
        let job = FileJob::new(
            &view,
            FileAction::Delete,
            vec![Target {
                path: "folder".into(),
                uri: "file:///sync/folder".into(),
                folder: None,
                size: 0,
            }],
            progress.clone(),
        );
        assert_eq!(job.paths.len(), 1);
        assert_eq!(job.paths[0].path, "folder");
        assert!(job.batches.is_empty());
        assert!(view.transfers().is_empty());
        drop(job);
        assert_eq!(progress.lock().unwrap().pending, 0);
    }

    #[test]
    fn delete_status_is_explicitly_disabled_for_default_view_and_root() {
        let entry = DesktopEntry {
            directory: true,
            state: "online",
            pinned: false,
            size: 0,
        };
        let status = status_item(
            "file:///sync",
            Path::new("/sync"),
            &MountView::default(),
            "",
            entry,
        );
        assert_eq!(status["delete_allowed"], false);
    }

    #[test]
    fn progress_accepted_folder_job_has_fixed_totals_and_drop_marks_remaining_failed() {
        let view = Arc::new(MountView::default());
        let progress = Arc::new(Mutex::new(Progress {
            pending: 2,
            ..Default::default()
        }));
        let paths = vec![
            Target {
                path: "folder/a".into(),
                uri: "file:///mnt/folder/a".into(),
                folder: Some("folder".into()),
                size: 10,
            },
            Target {
                path: "folder/b".into(),
                uri: "file:///mnt/folder/b".into(),
                folder: Some("folder".into()),
                size: 20,
            },
        ];
        let job = FileJob::new(&view, FileAction::Hydrate, paths, progress.clone());
        let snapshots = view.transfers();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].total, 30);
        assert_eq!(snapshots[0].total_files, 2);
        assert_eq!(snapshots[0].phase, "preparing");
        drop(job);
        let snapshots = view.transfers();
        assert_eq!(snapshots[0].phase, "failed");
        assert_eq!(snapshots[0].failed_files, 2);
        assert_eq!(snapshots[0].completed_files, 0);
        assert_eq!(progress.lock().unwrap().pending, 0);
    }

    #[test]
    fn progress_multiple_selected_files_have_a_fixed_root_batch() {
        let view = Arc::new(MountView::default());
        let progress = Arc::new(Mutex::new(Progress {
            pending: 2,
            ..Default::default()
        }));
        let paths = vec![
            Target {
                path: "a".into(),
                uri: "file:///mnt/a".into(),
                folder: None,
                size: 10,
            },
            Target {
                path: "b".into(),
                uri: "file:///mnt/b".into(),
                folder: None,
                size: 20,
            },
        ];
        let job = FileJob::new(&view, FileAction::Hydrate, paths, progress);
        let snapshots = view.transfers();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].path, "");
        assert_eq!(snapshots[0].total, 30);
        assert_eq!(snapshots[0].total_files, 2);
        drop(job);
        assert_eq!(view.transfers()[0].failed_files, 2);
    }

    #[test]
    fn stale_socket_is_recovered_only_by_the_lock_owner_and_secondary_activates() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let socket = dir.path().join("desktop.sock");
        drop(UnixListener::bind(&socket).unwrap());
        let mut primary = Instance::at(socket.clone(), None).unwrap().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let other = socket.clone();
        let secondary = std::thread::spawn(move || {
            Instance::at(other, Some("activation-test"))
                .unwrap()
                .is_none()
        });
        std::thread::sleep(Duration::from_millis(40));
        primary.serve(Arc::default(), move |token| tx.send(token).unwrap());
        assert!(secondary.join().unwrap());
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(1)).unwrap().as_deref(),
            Some("activation-test")
        );
        assert!(fs::metadata(&socket).unwrap().file_type().is_socket());
        drop(primary);
        assert!(!socket.exists());
        assert!(Instance::at(socket.clone(), None).unwrap().is_some());
    }

    #[test]
    fn file_uris_decode_once_and_only_accept_local_absolute_paths() {
        for uri in [
            "https://host/file",
            "file://host/path",
            "file:///mnt/share/%2e%2e/x",
            "file:///mnt/%00",
            "file:///x?y",
        ] {
            assert!(local_path(uri).is_none(), "{uri}");
        }
        let path = Path::new("/tmp/测试文件 # 100%?.txt");
        assert_eq!(local_path(&file_uri(path)).as_deref(), Some(path));
    }

    #[test]
    fn subscribe_pushes_revision_changes_to_connected_client() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let socket = dir.path().join("sub.sock");
        let mut primary = Instance::at(socket.clone(), None).unwrap().unwrap();
        let registry = Arc::new(Registry::default());
        primary.serve(registry.clone(), |_| {});

        let stream = UnixStream::connect(&socket).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        write_message(&stream, &json!({"v":1,"method":"subscribe"})).unwrap();
        let mut reader = BufReader::new(&stream);
        let mut ack_line = String::new();
        reader.read_line(&mut ack_line).unwrap();
        let ack: Value = serde_json::from_str(&ack_line).unwrap();
        assert_eq!(ack["ok"], true);
        let initial = ack["revision"].as_str().unwrap().to_string();

        registry.epoch.fetch_add(1, Ordering::AcqRel);
        let mut event_line = String::new();
        reader.read_line(&mut event_line).unwrap();
        let event: Value = serde_json::from_str(&event_line).unwrap();
        assert_eq!(event["event"], "changes");
        assert_ne!(event["revision"].as_str().unwrap(), initial);

        drop(stream);
        drop(primary);
    }
}

#[cfg(test)]
mod review_regressions {
    use super::*;
    #[test]
    fn review_disconnected_idle_subscriptions_release_slots() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("review.sock");
        let mut server = Instance::at(path.clone(), None).unwrap().unwrap();
        server.serve(Arc::new(Registry::default()), |_| {});
        for i in 0..17 {
            let stream = UnixStream::connect(&path).unwrap();
            write_message(&stream, &json!({"v":1,"method":"subscribe"})).unwrap();
            let ack: Value = serde_json::from_slice(&read_message(&stream).unwrap()).unwrap();
            println!("subscribe {i}: {ack}");
            assert_eq!(
                ack["ok"], true,
                "closed idle connections must not consume all subscription slots"
            );
            drop(stream);
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    #[test]
    fn active_subscriptions_are_limited_and_a_closed_slot_can_be_reused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("limit.sock");
        let mut server = Instance::at(path.clone(), None).unwrap().unwrap();
        server.serve(Arc::new(Registry::default()), |_| {});
        let subscribe = || {
            let stream = UnixStream::connect(&path).unwrap();
            write_message(&stream, &json!({"v":1,"method":"subscribe"})).unwrap();
            let reply: Value = serde_json::from_slice(&read_message(&stream).unwrap()).unwrap();
            (stream, reply)
        };
        let mut active = Vec::new();
        for _ in 0..16 {
            let (stream, reply) = subscribe();
            assert_eq!(reply["ok"], true);
            active.push(stream);
        }
        let (rejected, reply) = subscribe();
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["error"], "too many subscribers");
        drop(rejected);
        drop(active.pop());
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let (replacement, reply) = subscribe();
            if reply["ok"] == true {
                active.push(replacement);
                break;
            }
            assert!(
                Instant::now() < deadline,
                "disconnected subscriber slot was not released"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

#[cfg(test)]
mod places_tests {
    use super::*;
    use crate::desktop_places::{Alias, LinkRecord, Paths, PlaceTask, Published, Record};
    use std::os::unix::fs::symlink;

    fn alias_fixture() -> (tempfile::TempDir, Paths, Record, Vec<PlaceTask>) {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path();
        std::fs::create_dir_all(base.join("A/文档")).unwrap();
        std::fs::create_dir_all(base.join("data/fnsync")).unwrap();
        let paths = Paths {
            state: base.join("config/fn-sync-client/desktop-places.json"),
            hub: base.join("data/fnsync/places-test"),
            bookmarks: base.join("config/gtk-3.0/bookmarks"),
        };
        let mut record = Record { enabled: true, ..Default::default() };
        crate::desktop_places::links::ensure_hub(&paths, &mut record).unwrap();
        crate::desktop_places::links::adopt_hub(&paths, &mut record).unwrap();
        symlink(base.join("A/文档"), paths.hub.join("资料 (7)")).unwrap();
        let meta = std::fs::symlink_metadata(paths.hub.join("资料 (7)")).unwrap();
        use std::os::unix::fs::MetadataExt;
        record.links.push(LinkRecord {
            id: 7,
            name: "资料 (7)".into(),
            target: base.join("A/文档"),
            dev: meta.dev(),
            ino: meta.ino(),
        });
        let tasks = vec![PlaceTask {
            id: 7,
            name: "资料".into(),
            pc_path: base.join("A/文档"),
            open_cloud: true,
        }];
        (tmp, paths, record, tasks)
    }

    fn alias_line(root: &str) -> Value {
        json!({"id": 7, "link": root, "root": root})
    }

    /// Publish an alias for the fixture and return the child URI under it.
    fn publish(registry: &Registry, record: &Record, tasks: &[PlaceTask]) -> String {
        let aliases = crate::desktop_places::links::aliases(record, tasks);
        assert_eq!(aliases.len(), 1);
        registry.publish_places(Published { aliases });
        let link = record
            .hub
            .as_ref()
            .unwrap()
            .join(&record.links[0].name);
        file_uri(&link.join("doc.txt"))
    }

    #[test]
    fn places_old_list_and_new_fields_coexist() {
        let r = Registry::default();
        let req: Request = serde_json::from_str(r#"{"v":1,"method":"list"}"#).unwrap();
        let v = r.handle(req).unwrap();
        assert_eq!(v["mounts"], json!([]));
        assert_eq!(v["places"], false);
        assert_eq!(v["places_mounts"], json!([]));
    }

    #[test]
    fn places_aliases_need_a_matching_registered_mount() {
        let (_tmp, _paths, record, tasks) = alias_fixture();
        let registry = Registry::default();
        let uri = publish(&registry, &record, &tasks);
        // No live mount, so nothing is hidden and nothing resolves.
        let list = registry.handle(serde_json::from_str(r#"{"v":1,"method":"list"}"#).unwrap()).unwrap();
        assert_eq!(list["places"], false);
        assert_eq!(list["places_mounts"], json!([]));
        let status = registry
            .handle(serde_json::from_value(json!({"v":1,"method":"status","uris":[uri]})).unwrap())
            .unwrap();
        assert_eq!(status["items"][0]["state"], Value::Null);
    }

    #[test]
    fn places_alias_requires_the_same_task_and_mount_id() {
        use crate::model::Filter;
        use crate::sync::demand::MountView;
        let (_tmp, _paths, record, tasks) = alias_fixture();
        let root = tasks[0].pc_path.clone();
        let mut mounted = Mounted {
            task_id: 7,
            root: root.clone(),
            registered_mount_id: Some(78),
            current_mount_id: Some(78),
            view: Arc::new(MountView::default()),
            tree: Arc::new(BTreeMap::from_iter([(
                "doc.txt".to_string(),
                DesktopEntry { directory: false, state: "online", pinned: false, size: 3 },
            )])),
            command: { let (tx, _rx) = std::sync::mpsc::channel(); tx },
            filter: Filter::default(),
        };
        let alias = Alias {
            id: 7,
            link: record.hub.as_ref().unwrap().join("资料 (7)"),
            root: root.clone(),
            dev: record.links[0].dev,
            ino: record.links[0].ino,
            hub_dev: record.hub_dev,
            hub_ino: record.hub_ino,
        };
        let uri = file_uri(&alias.link.join("doc.txt"));
        // A matching task and mount resolves through the link.
        assert!(alias.still_owned());
        let best = |m: &Mounted| -> Option<usize> {
            (m.task_id == alias.id
                && m.root == alias.root
                && m.registered_mount_id.is_some()
                && m.registered_mount_id == m.current_mount_id
                && alias.still_owned())
                .then_some(0)
        };
        assert_eq!(best(&mounted), Some(0));
        // A new registration for the same path under another task never
        // inherits the old alias.
        mounted.task_id = 99;
        assert_eq!(best(&mounted), None);
        // A replaced mount (same path, new kernel ID) is refused as well.
        mounted.task_id = 7;
        mounted.current_mount_id = Some(79);
        assert_eq!(best(&mounted), None);
        // The old URI keeps working only while the direct root matches.
        let direct = alias.link.starts_with(&mounted.root);
        assert!(!direct);
        let _ = uri;
    }

    #[test]
    fn places_publish_is_idempotent_and_bumps_the_epoch_once() {
        let registry = Registry::default();
        let (_tmp, _paths, record, tasks) = alias_fixture();
        let before = registry.epoch.load(Ordering::Relaxed);
        publish(&registry, &record, &tasks);
        let after_first = registry.epoch.load(Ordering::Relaxed);
        assert_eq!(after_first, before + 1);
        // Same snapshot again: no further wake-up.
        publish(&registry, &record, &tasks);
        assert_eq!(registry.epoch.load(Ordering::Relaxed), after_first);
        // An empty snapshot is a change.
        registry.publish_places(Published::default());
        assert_eq!(registry.epoch.load(Ordering::Relaxed), after_first + 1);
    }

    #[test]
    fn places_subscription_state_pairs_revision_and_authorisation() {
        let registry = Registry::default();
        let (revision, places) = registry.subscription_state();
        assert!(!places);
        let (_tmp, _paths, record, tasks) = alias_fixture();
        publish(&registry, &record, &tasks);
        let (next, places) = registry.subscription_state();
        // The flag and the revision come from the same instant. A published
        // snapshot is the authorisation candidate set; the extension must
        // still match a live mount before it hides anything.
        assert!(places);
        let snapshot = registry.published_places();
        assert_eq!(snapshot.aliases.len(), 1);
        assert_ne!(revision, next);
    }

    #[test]
    fn places_list_only_reports_verified_candidates() {
        let registry = Registry::default();
        let (_tmp, _paths, mut record, tasks) = alias_fixture();
        publish(&registry, &record, &tasks);
        // Replacing the link makes the snapshot unusable without removing it.
        let link = record.hub.as_ref().unwrap().join(&record.links[0].name);
        std::fs::remove_file(&link).unwrap();
        std::fs::write(&link, b"not a link").unwrap();
        let list = registry
            .handle(serde_json::from_str(r#"{"v":1,"method":"list"}"#).unwrap())
            .unwrap();
        assert_eq!(list["places"], false);
        assert_eq!(list["places_mounts"], json!([]));
        let _ = alias_line("/tmp/x");
        record.links.clear();
    }
}
