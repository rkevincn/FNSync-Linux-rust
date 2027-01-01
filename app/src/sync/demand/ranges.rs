//! File-manager inspection uses range blocks without creating offline copies.
//! An application opening a file downloads its complete object first, allowing
//! existing programs to read it normally and the desktop to show cache progress.
use super::*;
use crate::sync::remote::{RangeError, PREVIEW_BLOCK};
use std::collections::VecDeque;
use std::sync::mpsc::{sync_channel, SyncSender};
/// Programs that read files without a user asking for their content: to
/// describe them, index them or back them up. Their reads are served from
/// range blocks and never turn the placeholder into a local copy.
/// `FNSYNC_BACKGROUND_READERS=a,b` adds more name fragments.
const BACKGROUND_READERS: [&str; 15] = [
    "fnsync-thumb",
    // The kernel truncates `comm` to 15 characters: `gst-audio-thumb`.
    "thumb",
    "tracker-miner",
    "tracker-extract",
    "localsearch",
    "baloo_file",
    "updatedb",
    "recoll",
    "tumbler",
    "deja-dup",
    "duplicity",
    "clam",
    "restic",
    "borg",
    "rdiff",
];

pub(super) fn is_background_reader(names: &str) -> bool {
    let extra = std::env::var("FNSYNC_BACKGROUND_READERS").unwrap_or_default();
    BACKGROUND_READERS
        .iter()
        .copied()
        .chain(extra.split(',').filter(|s| !s.is_empty()))
        .any(|mark| names.contains(mark))
}

/// The kernel reports which process issued the FUSE request. Its short name
/// lives in `comm`; the full `cmdline` also covers helpers started by another
/// program, whose own name says nothing about what they read.
pub(super) fn background_reader(pid: u32) -> bool {
    pid != 0
        && ["comm", "cmdline"].iter().any(|name| {
            std::fs::read_to_string(format!("/proc/{pid}/{name}"))
                .is_ok_and(|names| is_background_reader(&names))
        })
}

pub(super) fn is_preview_reader(names: &str) -> bool {
    is_preview_reader_bytes(names.as_bytes())
}

/// The built-in thumbnail helper's exact marker: the interpreter, the -c
/// switch, the embedded script, and the fnsync-thumb kind as argv[3].
const THUMB_HELPER: [&[u8]; 4] = [
    b"python3",
    b"-c",
    include_str!("thumbnail-directory.py").as_bytes(),
    b"fnsync-thumb",
];

/// Classify a requester from its comm and NUL-separated command bytes
/// (M-13/S3): the comm, the executable basename, or an interpreter script
/// name match the known readers. The built-in helper matches only the exact
/// four-part sequence; ordinary filename arguments never participate.
pub(super) fn is_preview_reader_bytes(cmdline: &[u8]) -> bool {
    // Split once on NUL: every part is an argument, never a filename filter.
    let parts: Vec<&[u8]> = cmdline.split(|b| *b == 0).filter(|p| !p.is_empty()).collect();
    // Background readers match by the comm or the executable only (M-13):
    // ordinary filename arguments never participate in the classification.
    if parts.first().is_some_and(|part| {
        let part = String::from_utf8_lossy(part);
        let base = part.rsplit('/').next().unwrap_or(&part);
        is_background_reader(base)
    }) {
        return true;
    }
    // The built-in thumbnail helper: python3, -c, <script>, fnsync-thumb.
    if parts.len() >= 4
        && parts[0].ends_with(THUMB_HELPER[0])
        && parts[1] == THUMB_HELPER[1]
        && parts[2] == THUMB_HELPER[2]
        && parts[3] == THUMB_HELPER[3]
    {
        return true;
    }
    // File managers match by comm or executable basename only.
    const FILE_MANAGERS: [&[u8]; 8] = [
        b"nautilus",
        b"nemo",
        b"caja",
        b"dolphin",
        b"thunar",
        b"pcmanfm",
        b"peony",
        b"dde-file-manage",
    ];
    FILE_MANAGERS
        .iter()
        .any(|name| {
            parts.iter().take(2).any(|part| {
                part.rsplit(|b| *b == b'/').next().is_some_and(|base| base == *name)
            })
        })
}

pub(super) fn preview_reader(pid: u32) -> bool {
    if background_reader(pid) {
        return true;
    }
    // Unknown requesters stay on the non-hydrating path. File managers match
    // process names, not filenames passed as arguments to a viewer.
    let comm = fs::read_to_string(format!("/proc/{pid}/comm")).ok();
    let executable = fs::read(format!("/proc/{pid}/cmdline"))
        .ok()
        .and_then(|bytes| {
            bytes
                .split(|b| *b == 0)
                .next()
                .map(|arg| String::from_utf8_lossy(arg).into_owned())
        });
    match (comm, executable) {
        (None, None) => true,
        (comm, executable) => is_preview_reader(&format!(
            "{}\0{}",
            comm.unwrap_or_default(),
            executable.unwrap_or_default()
        )),
    }
}

#[derive(Default)]
pub(super) struct Preview {
    blocks: VecDeque<(RemoteEntry, u64, Arc<Vec<u8>>)>,
    pub(super) handles: BTreeMap<u64, PreviewHandle>,
    pub(super) supported: Option<bool>,
}

pub(super) struct PreviewHandle {
    ino: u64,
    version: Option<RemoteEntry>,
    /// Opened by a program that only inspects content.
    background: bool,
}

impl Preview {
    pub(super) fn preview_only(&self, ino: u64, open: usize) -> bool {
        open != 0 && self.handles.values().filter(|h| h.ino == ino).count() == open
    }
    fn get(&mut self, version: &RemoteEntry, offset: u64) -> Option<Arc<Vec<u8>>> {
        let i = self
            .blocks
            .iter()
            .position(|(v, at, _)| v == version && *at == offset)?;
        let hit = self.blocks.remove(i)?;
        let data = hit.2.clone();
        self.blocks.push_front(hit);
        Some(data)
    }
    fn put(&mut self, version: RemoteEntry, offset: u64, data: Vec<u8>) -> Arc<Vec<u8>> {
        let data = Arc::new(data);
        self.blocks.push_front((version, offset, data.clone()));
        // 16 MiB bounds memory while retaining cover/header/tail blocks for an album.
        self.blocks.truncate(64);
        self.supported = Some(true);
        data
    }
}

impl Store {
    /// A local edit or rename keeps existing readers on the complete inode.
    /// Handles already made stale by a remote refresh must stay stale.
    pub(super) fn localize_preview_handles(&mut self, ino: u64) {
        let Some(node) = self
            .manifest
            .nodes
            .get(&ino)
            .filter(|n| n.cached && !n.is_dir)
        else {
            return;
        };
        self.preview.handles.retain(|_, handle| {
            handle.ino != ino
                || handle.version.is_none()
                || handle.version.as_ref() != node.baseline.as_ref()
        });
    }

    pub(super) fn open_file(
        &mut self,
        ino: u64,
        flags: i32,
        background: bool,
    ) -> Result<u64, String> {
        if self.stopping { return Err("EIO: 挂载已停止，回收清单待重新加载".into()); }
        self.check_recycle_read(ino)?;
        if flags & libc::O_ACCMODE != libc::O_RDONLY || flags & libc::O_TRUNC != 0 { self.check_recycle_mutation(ino)?; }
        let node = self.node(ino)?;
        if self.local_delete_busy(&node.path) {
            return Err("EBUSY: 文件正在准备本地回收".into());
        }
        if node.is_dir {
            return Err("EISDIR: 不能将目录作为文件打开".into());
        }
        let version = if flags & libc::O_TRUNC != 0 {
            // M-15: truncating requires write access; a read-only O_TRUNC is
            // refused without touching the old content.
            if flags & libc::O_ACCMODE == libc::O_RDONLY {
                return Err("EACCES: 只读打开不能截断文件".into());
            }
            self.truncate(ino, 0)?;
            None
        } else if flags & libc::O_ACCMODE != libc::O_RDONLY {
            self.hydrate(ino)?;
            None
        } else if self.preview_enabled && !node.cached && !node.dirty && !node.local_only {
            node.baseline.clone()
        } else {
            None
        };
        let handle = self.next_handle;
        self.next_handle += 1;
        if let Some(version) = version {
            self.preview.handles.insert(
                handle,
                PreviewHandle {
                    ino,
                    version: Some(version),
                    background,
                },
            );
        }
        if flags & libc::O_ACCMODE != libc::O_RDONLY { self.writable_handles.insert(handle, ino); }
        *self.open.entry(ino).or_default() += 1;
        self.manifest.nodes.get_mut(&ino).unwrap().last_access = access_time();
        Ok(handle)
    }
}

pub(super) fn open_requested(
    store: &Arc<Mutex<Store>>,
    ino: u64,
    flags: i32,
    preview: bool,
) -> Result<u64, String> {
    { let s = lock(store)?; s.check_recycle_read(ino)?;
        if flags & libc::O_ACCMODE != libc::O_RDONLY || flags & libc::O_TRUNC != 0 { s.check_recycle_mutation(ino)?; } }
    if !preview || lock(store)?.open_downloads(ino, flags) {
        hydrate::prepare(store, &[ino])?;
    }
    with_running_store(store, |s| s.open_file(ino, flags, preview))
}

fn check_handle(
    store: &Store,
    ino: u64,
    handle: u64,
    expected: &RemoteEntry,
) -> Result<(), String> {
    let n = store.node(ino)?;
    if store
        .preview
        .handles
        .get(&handle)
        .and_then(|h| h.version.as_ref())
        == Some(expected)
        && !n.dirty
        && !n.local_only
        && n.path == expected.path
        && n.baseline.as_ref() == Some(expected)
    {
        Ok(())
    } else {
        Err("ESTALE: 请重新打开文件".into())
    }
}

fn read_object(s: &mut Store, ino: u64, offset: u64, size: u32) -> Result<Vec<u8>, String> {
    read_object_with_checked(s, ino, offset, size, |_| {})
}

pub(super) fn read_object_with_checked(s: &mut Store, ino: u64, offset: u64, size: u32,
    checked: impl FnOnce(&Path)) -> Result<Vec<u8>, String> {
    // Read the same O_NOFOLLOW descriptor whose recovery identity was checked.
    // Ordinary objects keep their existing hydration path.
    let file = match s.open_recycle_object(ino)? {
        Some(file) => file,
        None => { s.hydrate(ino)?; File::open(s.object(ino)).map_err(io)? }
    };
    checked(&s.object(ino));
    read_descriptor(file, offset, size)
}

fn read_descriptor(mut file: File, offset: u64, size: u32) -> Result<Vec<u8>, String> {
    file.seek(SeekFrom::Start(offset)).map_err(io)?;
    let mut bytes = Vec::new();
    file.take(u64::from(size)).read_to_end(&mut bytes).map_err(io)?;
    Ok(bytes)
}

/// A local mutation can move this handle to the complete object while a
/// range request is in flight. Restart the entire read from that object so
/// already collected remote blocks cannot mix with the edited contents.
fn read_if_localized(
    s: &mut Store,
    ino: u64,
    handle: u64,
    offset: u64,
    size: u32,
) -> Result<Option<Vec<u8>>, String> {
    if !s.preview.handles.contains_key(&handle) && s.node(ino)?.cached {
        return read_object(s, ino, offset, size).map(Some);
    }
    Ok(None)
}

/// Serves a read from the complete object, downloading the placeholder first
/// without holding the store lock.
fn read_full(
    store: &Arc<Mutex<Store>>,
    ino: u64,
    offset: u64,
    size: u32,
) -> Result<Vec<u8>, String> {
    if lock(store)?.placeholder(ino) {
        hydrate::run(store, ino)?;
    }
    let mut s = lock(store)?;
    read_object(&mut s, ino, offset, size)
}

enum Need {
    Object,
    Cached(Vec<u8>),
    Empty,
    Range {
        expected: RemoteEntry,
        remote: SharedRemote,
        view: Arc<MountView>,
        /// Thumbnailers and indexers do not make the file look like it loads.
        background: bool,
    },
}

pub(super) fn read_file(
    store: &Arc<Mutex<Store>>,
    ino: u64,
    handle: u64,
    offset: u64,
    size: u32,
) -> Result<Vec<u8>, String> {
    let need = (|| -> Result<Need, String> {
        let mut s = lock(store)?;
        s.check_recycle_read(ino)?;
        // Opened for writing, or before range serving was available.
        let Some(h) = s.preview.handles.get(&handle) else {
            return Ok(Need::Object);
        };
        let Some(expected) = h.version.clone() else {
            return Err("ESTALE: 请重新打开文件".into());
        };
        let background = h.background;
        check_handle(&s, ino, handle, &expected)?;
        if offset >= expected.size || size == 0 {
            return Ok(Need::Empty);
        }
        if s.node(ino)?.cached {
            // Check the handle and serve the cached object under one lock.
            // Dropping it here would let a refresh switch to another version.
            return Ok(Need::Cached(read_object(&mut s, ino, offset, size)?));
        }
        Ok(Need::Range {
            expected,
            remote: s.remote.clone(),
            view: s.desktop.clone(),
            background,
        })
    })()?;
    let (expected, remote, view, background) = match need {
        Need::Empty => return Ok(Vec::new()),
        Need::Cached(bytes) => return Ok(bytes),
        Need::Object => return read_full(store, ino, offset, size),
        Need::Range {
            expected,
            remote,
            view,
            background,
        } => (expected, remote, view, background),
    };
    let mut out = Vec::new();
    let end = expected.size.min(offset.saturating_add(u64::from(size)));
    let block = u64::from(PREVIEW_BLOCK);
    let mut at = offset / block * block;
    while at < end {
        let want = (expected.size - at).min(block) as u32;
        let data = if let Some(data) = {
            let mut s = lock(store)?;
            s.preview.get(&expected, at)
        } {
            data
        } else {
            // Drop the transport guard before acquiring the mount state.
            crate::traffic::checkpoint().map_err(io)?;
            if !background {
                view.begin_read(&expected.path);
            }
            let fetched =
                lock(&remote).map(|mut link| link.read_range(&expected.path, &expected, at, want));
            if !background {
                view.end_read(&expected.path);
            }
            let result = fetched?;
            let mut s = lock(store)?;
            if let Some(bytes) = read_if_localized(&mut s, ino, handle, offset, size)? {
                return Ok(bytes);
            }
            check_handle(&s, ino, handle, &expected)?;
            match result {
                Ok(bytes) if bytes.len() == want as usize => {
                    s.report.wire_bytes += bytes.len() as u64;
                    s.preview.put(expected.clone(), at, bytes)
                }
                Err(RangeError::Unsupported) => {
                    return Err("EOPNOTSUPP: NAS 不支持范围预览，请选择下载到本机".into());
                }
                Err(RangeError::Changed) => {
                    for h in s.preview.handles.values_mut() {
                        if h.version.as_ref() == Some(&expected) {
                            h.version = None;
                        }
                    }
                    return Err("ESTALE: 远端版本已变化，请重新打开文件".into());
                }
                Err(RangeError::Denied) => return Err("EACCES: NAS 拒绝范围读取".into()),
                Err(RangeError::Offline) => return Err("EHOSTUNREACH: 无法连接 NAS".into()),
                _ => return Err("EIO: 范围响应无效，请使用下载到本机".into()),
            }
        };
        let from = offset.saturating_sub(at) as usize;
        let to = (end - at).min(data.len() as u64) as usize;
        out.extend_from_slice(&data[from..to]);
        at += block;
    }
    {
        let mut s = lock(store)?;
        if let Some(bytes) = read_if_localized(&mut s, ino, handle, offset, size)? {
            return Ok(bytes);
        }
        check_handle(&s, ino, handle, &expected)?;
    }
    Ok(out)
}

struct ReadJob {
    ino: u64,
    handle: u64,
    offset: u64,
    size: u32,
    reply: ReplyData,
}

pub(super) struct Reader(SyncSender<ReadJob>);
impl Reader {
    pub(super) fn start(store: Arc<Mutex<Store>>) -> Result<Self, String> {
        let (send, recv) = sync_channel::<ReadJob>(64);
        let cancel = crate::traffic::cancel_flag();
        std::thread::Builder::new()
            .name("fnsync-preview".into())
            .spawn(move || {
                if let Some(flag) = cancel {
                    crate::traffic::bind(flag);
                }
                // File reads are queued on a separate thread. Concurrent requests
                // for the same block share the first result. Metadata operations
                // continue on the FUSE dispatch thread while the request is in flight.
                while let Ok(job) = recv.recv() {
                    match read_file(&store, job.ino, job.handle, job.offset, job.size) {
                        Ok(bytes) => job.reply.data(&bytes),
                        Err(e) => job.reply.error(errno(&e)),
                    }
                }
            })
            .map_err(io)?;
        Ok(Self(send))
    }
    pub(super) fn submit(&self, ino: u64, handle: u64, offset: u64, size: u32, reply: ReplyData) {
        // M-14: a momentarily full queue is not an immediate EAGAIN for an
        // ordinary file. Bounded backpressure waits for the workers to drain
        // one slot; only a queue that stays full past the budget refuses.
        let mut job = ReadJob { ino, handle, offset, size, reply };
        let deadline = Instant::now() + Duration::from_millis(500);
        loop {
            match self.0.try_send(job) {
                Ok(()) => return,
                Err(std::sync::mpsc::TrySendError::Disconnected(job)) => {
                    job.reply.error(libc::EIO);
                    return;
                }
                Err(std::sync::mpsc::TrySendError::Full(kept)) => {
                    job = kept;
                    if Instant::now() >= deadline {
                        job.reply.error(libc::EAGAIN);
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::{
        client::{uuid, LoginSession, SyncClient},
        nas_remote::NasRemote,
        remote::RemoteFs,
    };
    use crate::{model::Filter, proto::addr::Target};
    use std::os::unix::fs::FileExt;

    #[test]
    fn album_preview_reopens_reuse_blocks_without_hydration() {
        let mut preview = Preview::default();
        let entry = |i| RemoteEntry { content_hash: None,
            server_revision: None,
            path: format!("album/{i}.mp3"), is_dir: false, directory_birth_time: None, size: 12 * 1024 * 1024,
            mtime: 1, fingerprint: format!("revision-{i}"), version: 1,
            content_version: 1, generation: 0,
        };
        // Thirteen tracks need their embedded-cover header and tail metadata.
        for i in 0..13 {
            for offset in [0, 12 * 1024 * 1024 - u64::from(PREVIEW_BLOCK)] {
                preview.put(entry(i), offset, vec![i as u8; PREVIEW_BLOCK as usize]);
            }
        }
        for i in 0..13 {
            assert!(preview.get(&entry(i), 0).is_some(), "album track {i} header was evicted");
        }
    }

    #[test]
    fn application_open_downloads_and_publishes_cached_state() {
        let (mount, cache, remote, _dir) = super::super::tests::quota_fixture();
        let s = Store::load(&mount, &cache, remote).unwrap();
        let ino = s.inode("old").unwrap();
        let store = Arc::new(Mutex::new(s));
        let handle = open_requested(&store, ino, libc::O_RDONLY, false).unwrap();
        let s = lock(&store).unwrap();
        assert!(s.node(ino).unwrap().cached);
        assert_eq!(s.desktop.status("old", "cached").state, "cached");
        assert_eq!(fs::read(s.object(ino)).unwrap(), b"data");
        drop(s);
        assert_eq!(read_file(&store, ino, handle, 0, 16).unwrap(), b"data");
    }

    #[test]
    fn fix026_e07_builtin_thumbnail_helper_is_matched_exactly() {
        // The built-in helper is identified by its exact four-part command:
        // python3, -c, the embedded script, and fnsync-thumb as argv[3].
        let script = include_str!("thumbnail-directory.py");
        let helper = format!("python3\0-c\0{script}\0fnsync-thumb\0");
        assert!(is_preview_reader(&helper), "the built-in helper must stay non-hydrating");
        // Each part alone is not the helper.
        assert!(!is_preview_reader("python3"), "a bare python3 is a normal program");
        assert!(!is_preview_reader(&format!("python3\0-c\0{script}")), "three parts are not the helper");
        // A process literally named fnsync-thumb is a background reader by
        // its own comm; the exact helper check is what protects ordinary
        // python3 programs from the marker alone.
        assert!(is_preview_reader("fnsync-thumb"));
        assert!(!is_preview_reader(&format!("python3\0-c\0other-script\0fnsync-thumb")), "a different script is not the helper");
        // A viewer whose ordinary filename argument contains thumb stays a
        // normal program: filenames never participate in the classification.
        assert!(!is_preview_reader("evince\0/tmp/thumb.png"), "a filename argument was used for classification");
        assert!(!is_preview_reader("mpv\0/tmp/a fnsync-thumb b.png"), "a filename argument was used for classification");
        // The comm plus a file-manager path still matches as before.
        assert!(is_preview_reader("nautilus\0--gapplication-service"));
        // Non-UTF-8 byte arguments classify the same way: the classifier
        // receives raw NUL-separated bytes.
        let raw: Vec<&[u8]> = vec![b"python3", b"-c", script.as_bytes(), b"fnsync-thumb"];
        let joined = raw.join(&0u8);
        assert!(is_preview_reader_bytes(&joined), "byte arguments failed to classify the helper");
    }

    #[test]
    fn preview_reader_classification_keeps_inspection_online() {
        for name in [
            "nautilus",
            "/usr/bin/nautilus\0--gapplication-service",
            "gst-audio-thumb",
            "tracker-miner-f",
            "thunar",
        ] {
            assert!(is_preview_reader(name), "{name}");
        }
        for name in ["mpv", "/usr/bin/evince", "gedit", "python3"] {
            assert!(!is_preview_reader(name), "{name}");
        }
    }

    #[test]
    fn file_manager_open_keeps_placeholder_without_a_complete_download() {
        let (mount, cache, remote, _dir) = super::super::tests::quota_fixture();
        let s = Store::load(&mount, &cache, remote).unwrap();
        let ino = s.inode("old").unwrap();
        let store = Arc::new(Mutex::new(s));
        open_requested(&store, ino, libc::O_RDONLY, true).unwrap();
        let s = lock(&store).unwrap();
        assert!(!s.node(ino).unwrap().cached);
        assert!(!s.object(ino).exists());
    }

    #[test]
    fn preview_handle_follows_local_rename() {
        let (mount, cache, remote, _dir) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, remote).unwrap();
        let ino = s.inode("old").unwrap();
        let handle = s.open_file(ino, libc::O_RDONLY, false).unwrap();
        let store = Arc::new(Mutex::new(s));
        hydrate::prepare(&store, &[ino]).unwrap();
        with_running_store(&store, |s| s.rename("old", "renamed", false)).unwrap();
        assert_eq!(read_file(&store, ino, handle, 0, 16).unwrap(), b"data");
    }

    #[test]
    fn preview_handle_reads_local_writes_from_another_handle() {
        let (mount, cache, remote, _dir) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, remote).unwrap();
        let ino = s.inode("old").unwrap();
        let handle = s.open_file(ino, libc::O_RDONLY, false).unwrap();
        let store = Arc::new(Mutex::new(s));
        hydrate::prepare(&store, &[ino]).unwrap();
        with_running_store(&store, |s| {
            s.open_file(ino, libc::O_RDWR, false)?;
            s.write(ino, 0, b"updated data")
        })
        .unwrap();
        assert_eq!(
            read_file(&store, ino, handle, 0, 16).unwrap(),
            b"updated data"
        );
        assert_eq!(read_file(&store, ino, handle, 4, 16).unwrap(), b"ted data");
    }

    #[test]
    fn preview_handle_keeps_cached_inode_when_remote_file_becomes_directory() {
        let (mount, cache, remote, _dir) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, remote.clone()).unwrap();
        let ino = s.inode("old").unwrap();
        let handle = s.open_file(ino, libc::O_RDONLY, false).unwrap();
        s.hydrate(ino).unwrap();
        let mut snapshot = lock(&remote).unwrap().scan_all().unwrap();
        let entry = snapshot.get_mut("old").unwrap();
        entry.is_dir = true;
        entry.size = 0;
        entry.fingerprint.clear();
        s.refresh_clean(&snapshot).unwrap();
        assert_ne!(s.inode("old"), Some(ino));
        assert!(s.node(s.inode("old").unwrap()).unwrap().is_dir);
        let store = Arc::new(Mutex::new(s));
        assert_eq!(read_file(&store, ino, handle, 0, 16).unwrap(), b"data");
    }

    #[test]
    fn in_flight_preview_follows_a_concurrent_local_edit_or_rename() {
        for edit in [false, true] {
            let (mount, cache, remote, _dir) = super::super::tests::quota_fixture();
            let mut s = Store::load(&mount, &cache, remote.clone()).unwrap();
            let ino = s.inode("old").unwrap();
            let handle = s.open_file(ino, libc::O_RDONLY, false).unwrap();
            let (started, waiting) = std::sync::mpsc::channel();
            let (release, blocked) = std::sync::mpsc::channel();
            s.transfer = Some(remote);
            s.remote = Arc::new(Mutex::new(Box::new(DelayedFile {
                entry: s.node(ino).unwrap().baseline.clone().unwrap(),
                started,
                release: blocked,
                fetches: Arc::default(),
            })));
            let store = Arc::new(Mutex::new(s));
            std::thread::scope(|scope| {
                let read = scope.spawn(|| read_file(&store, ino, handle, 0, 16));
                waiting.recv_timeout(Duration::from_secs(3)).unwrap();
                hydrate::prepare(&store, &[ino]).unwrap();
                {
                    let mut s = lock(&store).unwrap();
                    if edit {
                        s.write(ino, 0, b"updated data").unwrap();
                    } else {
                        s.rename("old", "renamed", false).unwrap();
                    }
                }
                release.send(()).unwrap();
                assert_eq!(
                    read.join().unwrap().unwrap(),
                    if edit {
                        b"updated data".as_slice()
                    } else {
                        b"data".as_slice()
                    }
                );
            });
        }
    }

    #[test]
    fn in_flight_preview_restarts_without_mixing_remote_and_local_blocks() {
        use crate::sync::runner::disk_fixture::DiskRemote;
        let dir = tempfile::tempdir().unwrap();
        let mount = dir.path().join("mount");
        fs::create_dir(&mount).unwrap();
        let file = dir.path().join("remote.bin");
        let size = PREVIEW_BLOCK as usize * 2;
        fs::write(&file, vec![23; size]).unwrap();
        let mut disk = DiskRemote { file, entry: None };
        disk.refresh();
        let remote: SharedRemote = Arc::new(Mutex::new(Box::new(disk)));
        let mut s = Store::load(&mount, &dir.path().join("cache"), remote.clone()).unwrap();
        let ino = s.inode("large.bin").unwrap();
        let handle = s.open_file(ino, libc::O_RDONLY, false).unwrap();
        let entry = s.node(ino).unwrap().baseline.clone().unwrap();
        s.preview
            .put(entry.clone(), 0, vec![23; PREVIEW_BLOCK as usize]);
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        s.transfer = Some(remote);
        s.remote = Arc::new(Mutex::new(Box::new(DelayedFile {
            entry,
            started,
            release: blocked,
            fetches: Arc::default(),
        })));
        let store = Arc::new(Mutex::new(s));
        std::thread::scope(|scope| {
            let read = scope.spawn(|| read_file(&store, ino, handle, 0, size as u32));
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            hydrate::prepare(&store, &[ino]).unwrap();
            lock(&store).unwrap().write(ino, 0, &vec![9; size]).unwrap();
            release.send(()).unwrap();
            assert_eq!(read.join().unwrap().unwrap(), vec![9; size]);
        });
    }

    #[test]
    fn reads_show_loading_for_programs_but_not_for_thumbnailers() {
        for background in [false, true] {
            let (mount, cache, remote, _dir) = super::super::tests::quota_fixture();
            let mut s = Store::load(&mount, &cache, remote).unwrap();
            let ino = s.inode("old").unwrap();
            let handle = s.open_file(ino, libc::O_RDONLY, background).unwrap();
            let (started, waiting) = std::sync::mpsc::channel();
            let (release, blocked) = std::sync::mpsc::channel();
            s.remote = Arc::new(Mutex::new(Box::new(DelayedFile {
                entry: s.node(ino).unwrap().baseline.clone().unwrap(),
                started,
                release: blocked,
                fetches: Arc::default(),
            })));
            let store = Arc::new(Mutex::new(s));
            std::thread::scope(|scope| {
                let read = scope.spawn(|| read_file(&store, ino, handle, 0, 16));
                // The block is on its way from the NAS.
                waiting.recv_timeout(Duration::from_secs(3)).unwrap();
                let state = lock(&store).unwrap().desktop.status("old", "online").state;
                assert_eq!(state, if background { "online" } else { "loading" });
                release.send(()).unwrap();
                // The read stops at the end of the four-byte file.
                assert_eq!(read.join().unwrap().unwrap(), vec![17; 4]);
            });
        }
    }

    struct DelayedFile {
        entry: RemoteEntry,
        started: std::sync::mpsc::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
        fetches: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl RemoteFs for DelayedFile {
        fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
            Ok(BTreeMap::from([(
                self.entry.path.clone(),
                self.entry.clone(),
            )]))
        }
        fn read_range(
            &mut self,
            _: &str,
            expected: &RemoteEntry,
            _: u64,
            length: u32,
        ) -> Result<Vec<u8>, RangeError> {
            assert_eq!(*expected, self.entry);
            self.fetches.fetch_add(1, Ordering::Relaxed);
            self.started.send(()).unwrap();
            self.release
                .recv_timeout(Duration::from_secs(8))
                .map_err(|_| RangeError::Offline)?;
            Ok(vec![17; length as usize])
        }
        fn read(
            &mut self,
            _: &str,
            _: Option<&[u8]>,
        ) -> Result<crate::sync::remote::Transfer, String> {
            Err("unexpected full download".into())
        }
        fn write(
            &mut self,
            _: &str,
            _: &[u8],
            _: Option<&RemoteEntry>,
        ) -> Result<crate::sync::remote::TransferStats, String> {
            Err("read-only".into())
        }
        fn mkdir(&mut self, _: &str) -> Result<(), String> {
            Err("read-only".into())
        }
        fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> {
            Err("read-only".into())
        }
    }

    #[test]
    fn real_fuse_lists_during_preview_and_coalesces_concurrent_readers() {
        if std::env::var_os("FNSYNC_FUSE_TEST").is_none() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let mount = dir.path().join("mount");
        let entry = RemoteEntry { content_hash: None,
            server_revision: None,
            path: "file".into(),
            is_dir: false,
            directory_birth_time: None,
            size: 4 << 30,
            mtime: 1,
            fingerprint: "test".into(),
            version: 1,
            content_version: 1,
            generation: 1,
        };
        let (started, waiting) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let fetches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let remote: SharedRemote = Arc::new(Mutex::new(Box::new(DelayedFile {
            entry,
            started,
            release: blocked,
            fetches: fetches.clone(),
        })));
        let mut view = DemandMount::start(
            &mount,
            &dir.path().join("cache"),
            remote,
            Mode::DownloadOnly,
        )
        .unwrap();
        std::thread::scope(|scope| {
            let read = || {
                let file = File::open(mount.join("file")).unwrap();
                let mut buf = [0; 4096];
                file.read_exact_at(&mut buf, 0).unwrap();
                assert_eq!(buf, [17; 4096]);
            };
            // An ordinary application open hydrates the whole file.
            let preview = || std::thread::Builder::new().name("nautilus".into())
                .spawn_scoped(scope, read).unwrap();
            let first = preview();
            waiting.recv_timeout(Duration::from_secs(3)).unwrap();
            let second = preview();
            let start = std::time::Instant::now();
            assert_eq!(fs::read_dir(&mount).unwrap().count(), 1);
            assert!(start.elapsed() < Duration::from_secs(2));
            release.send(()).unwrap();
            first.join().unwrap();
            second.join().unwrap();
        });
        assert_eq!(fetches.load(Ordering::Relaxed), 1);
        view.stop().unwrap();
    }

    fn remote_preview_entry(remote: &SharedRemote) -> Result<RemoteEntry, String> {
        lock(remote)?
            .stat("fixture.bin")?
            .ok_or("missing fixture".into())
    }
    #[test]
    fn nas_4gib_authorized_preview() {
        let Ok(host) = std::env::var("FNSYNC_4G_RANGE_TEST_HOST") else {
            return;
        };
        let root = std::env::var("FNSYNC_RANGE_TEST_ROOT").unwrap();
        let credentials = std::env::var("FNSYNC_RANGE_TEST_CREDENTIALS").unwrap();
        let target = Target {
            host,
            port: 5667,
            https: true,
        };
        let connect = |root: String| -> Result<SyncClient, String> {
            SyncClient::connect(
                LoginSession::login(target.clone(), Path::new(&credentials))?,
                root,
            )
        };
        let mut parent = connect(root.clone()).unwrap();
        let isolated = format!("{root}/sync-acceptance-{}", uuid().unwrap());
        parent.mkdir(&isolated).unwrap();
        let result = (|| -> Result<(), String> {
            let dir = tempfile::tempdir().map_err(io)?;
            let mut remote = NasRemote::new(connect(isolated.clone())?, Filter::default());
            remote.set_demand_mode(true);
            let path = dir.path().join("fixture.bin");
            let size = 4u64 * 1024 * 1024 * 1024;
            let source = File::create(&path).map_err(io)?;
            source.set_len(size).map_err(io)?;
            let positions = [0, size / 2, size - 4096];
            for (value, offset) in positions.into_iter().enumerate() {
                source
                    .write_all_at(&vec![value as u8 + 17; 4096], offset)
                    .map_err(io)?;
            }
            source.sync_all().map_err(io)?;
            eprintln!("4 GiB preview: uploading isolated fixture");
            remote.write_from("fixture.bin", &path, None)?;
            let mount = dir.path().join("mount");
            let cache = dir.path().join("cache");
            let shared: SharedRemote = Arc::new(Mutex::new(Box::new(remote)));
            fs::create_dir_all(&mount).map_err(io)?;
            let entry = remote_preview_entry(&shared)?;
            println!(
                "4 GiB signature block={} versions={}/{}/{}",
                entry
                    .fingerprint
                    .strip_prefix("rsync-")
                    .and_then(|s| s.split_once('-'))
                    .map(|v| v.0)
                    .unwrap_or("1024"),
                entry.version,
                entry.content_version,
                entry.generation
            );
            let mut view = if std::env::var_os("FNSYNC_FUSE_TEST").is_some() {
                Some(DemandMount::start(
                    &mount,
                    &cache,
                    shared.clone(),
                    Mode::DownloadOnly,
                )?)
            } else {
                None
            };
            let (store, file, inode, handle) = if let Some(view) = &view {
                (
                    view.store.clone(),
                    Some(File::open(mount.join("fixture.bin")).map_err(io)?),
                    0,
                    0,
                )
            } else {
                let mut store = Store::load_mode(&mount, &cache, shared, Mode::DownloadOnly)?;
                let ino = store.inode("fixture.bin").ok_or("missing fixture")?;
                let fh = store.open_file(ino, libc::O_RDONLY, false)?;
                (Arc::new(Mutex::new(store)), None, ino, fh)
            };
            let read = |offset| -> Result<Vec<u8>, String> {
                if let Some(file) = &file {
                    let mut bytes = vec![0; 4096];
                    file.read_exact_at(&mut bytes, offset).map_err(io)?;
                    Ok(bytes)
                } else {
                    read_file(&store, inode, handle, offset, 4096)
                }
            };
            let start_rx = crate::traffic::received_bytes();
            for (value, offset) in positions.into_iter().enumerate() {
                if read(offset)? != [value as u8 + 17; 4096] {
                    return Err("range data mismatch".into());
                }
            }
            let total_rx = crate::traffic::received_bytes() - start_rx;
            let (body, blocks, cached) = {
                let s = lock(&store)?;
                let ino = s.inode("fixture.bin").ok_or("missing placeholder")?;
                (
                    s.report.wire_bytes,
                    s.preview.blocks.len(),
                    s.object(ino).exists(),
                )
            };
            if body != 786432 || blocks != 3 || cached {
                return Err(format!(
                    "body={body} hot_blocks={blocks} whole_object={cached}"
                ));
            }
            read(0)?;
            if crate::traffic::received_bytes() - start_rx != total_rx {
                return Err("hot read hit network".into());
            }
            drop(file);
            let kernel_fuse = view.is_some();
            if let Some(view) = &mut view {
                view.stop()?;
            }
            println!("live NAS 4 GiB: body={body} counted_rx={total_rx} hot_blocks={blocks} whole_object={cached} kernel_fuse={kernel_fuse}");
            Ok(())
        })();
        parent.cleanup_acceptance_root(&isolated).unwrap();
        assert!(!parent
            .list()
            .unwrap()
            .iter()
            .any(|f| isolated == format!("{root}/{}", f.name)));
        result.unwrap();
    }
}
