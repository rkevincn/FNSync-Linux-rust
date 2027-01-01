//! Unified file-manager entry for FNSync sync folders.
//!
//! This module owns three side effects that must never be guessed: the
//! preference record (`desktop-places.json`), the directory of owned symbolic
//! links and one line in the GTK bookmarks file. Everything here is driven by
//! saved task summaries and is only ever cleaned up when ownership can still
//! be proved from the record and from `lstat`/`readlink`.

pub(crate) mod bookmarks;
pub(crate) mod links;

use crate::desktop_ipc::file_uri;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use std::os::unix::{ffi::OsStrExt, fs::{MetadataExt, OpenOptionsExt}};

/// The part of a saved task the desktop integration needs. Deliberately
/// excludes remote state, credentials and the file listings.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PlaceTask {
    pub id: u32,
    pub name: String,
    pub pc_path: PathBuf,
    pub open_cloud: bool,
}

/// A published link that the IPC layer may resolve as a path alias.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Alias {
    pub id: u32,
    pub link: PathBuf,
    pub root: PathBuf,
    pub dev: u64,
    pub ino: u64,
    pub hub_dev: u64,
    pub hub_ino: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Published {
    pub aliases: Vec<Alias>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Paths {
    pub state: PathBuf,
    pub hub: PathBuf,
    pub bookmarks: PathBuf,
}

pub(crate) const RECORD_VERSION: u32 = 1;

/// One owned shortcut. `dev`/`ino` are the identity of the link itself, taken
/// from `symlink_metadata` after creation, never from the target.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct LinkRecord {
    pub id: u32,
    pub name: String,
    pub target: PathBuf,
    #[serde(default)]
    pub dev: u64,
    #[serde(default)]
    pub ino: u64,
}

/// Ownership of the single bookmarks line this feature writes.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum BookmarkKind {
    /// Never registered in this or any earlier session.
    New,
    /// The line is ours and still present.
    Owned,
    /// Somebody else owns the entry for the same directory.
    External,
    /// Ours once, now gone: respected until the user switches off and on.
    Removed,
}

impl Default for BookmarkKind {
    fn default() -> Self {
        BookmarkKind::New
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct BookmarkRecord {
    #[serde(default)]
    pub kind: BookmarkKind,
    #[serde(default)]
    pub line: Option<String>,
    #[serde(default)]
    pub created_file: bool,
    #[serde(default)]
    pub added_lf: bool,
    #[serde(default)]
    pub previous_sha256: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct Record {
    pub version: u32,
    pub enabled: bool,
    #[serde(default)]
    pub hub: Option<PathBuf>,
    #[serde(default)]
    pub hub_created: bool,
    #[serde(default)]
    pub hub_dev: u64,
    #[serde(default)]
    pub hub_ino: u64,
    #[serde(default)]
    pub bookmark: BookmarkRecord,
    #[serde(default)]
    pub links: Vec<LinkRecord>,
}

impl Default for Record {
    fn default() -> Self {
        Self {
            version: RECORD_VERSION,
            enabled: false,
            hub: None,
            hub_created: false,
            hub_dev: 0,
            hub_ino: 0,
            bookmark: BookmarkRecord::default(),
            links: Vec::new(),
        }
    }
}

impl Record {
    /// True when the record still names objects this feature may have to
    /// clean up. An `enabled:false` record without leftovers is minimal.
    pub(crate) fn has_leftovers(&self) -> bool {
        self.hub.is_some()
            || self.hub_created
            || !self.links.is_empty()
            || matches!(
                self.bookmark.kind,
                BookmarkKind::Owned | BookmarkKind::External
            )
            || self.bookmark.line.is_some()
    }
}

fn describe(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// Read the preference record. A missing file is an explicit, read-only
/// "never enabled" answer: nothing is created for the default.
pub(crate) fn load(path: &Path) -> Result<Record, String> {
    let raw = match read_record(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Record::default()),
        Err(error) => return Err(format!("读取桌面入口设置失败：{}", describe(error))),
    };
    let value: Record = serde_json::from_slice(&raw)
        .map_err(|error| format!("桌面入口设置无法解析：{error}"))?;
    if value.version != RECORD_VERSION {
        return Err(format!(
            "桌面入口设置版本 {} 不受支持",
            value.version
        ));
    }
    let mut seen = std::collections::HashSet::new();
    for link in &value.links {
        if !seen.insert(link.id) {
            return Err(format!("桌面入口设置含重复任务号 {}", link.id));
        }
        if link.id == 0 || !link.target.is_absolute() || links::single_component(&link.name).is_none() {
            return Err(format!(
                "桌面入口设置含无效入口名 {:?}",
                link.name
            ));
        }
    }
    if value.hub.as_ref().is_some_and(|p| !p.is_absolute()) {
        return Err("桌面入口目录必须是绝对路径".into());
    }
    Ok(value)
}

fn read_record(path: &Path) -> std::io::Result<Vec<u8>> {
    use std::io::Read;
    validate_parent(path).map_err(std::io::Error::other)?;
    let mut file = std::fs::OpenOptions::new().read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK).open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.uid() != unsafe { libc::geteuid() } {
        return Err(std::io::Error::other("桌面入口设置不是当前用户的普通文件"));
    }
    let mut raw = Vec::new();
    file.read_to_end(&mut raw)?;
    Ok(raw)
}

/// The outcome of a write, classified by reading the file back. Callers must
/// never report success without one of the two confirmed states.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SaveOutcome {
    /// The new value is on disk and was read back.
    Saved,
    /// The new value was read back, but synchronizing it reported an error.
    SavedWithWarning,
    /// The previous value is provably still on disk.
    Previous,
    /// Neither value could be confirmed; further writes must stop.
    Unknown,
}

pub(crate) fn save(path: &Path, value: &Record) -> Result<SaveOutcome, String> {
    save_with(path, value, crate::sync::runner::atomic_write)
}

fn save_with(path: &Path, value: &Record, write: impl FnOnce(&Path, &[u8]) -> Result<(), String>) -> Result<SaveOutcome, String> {
    let data = serde_json::to_vec_pretty(value).map_err(describe)?;
    let previous = match read_record(path) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.to_string()),
    };
    if previous.as_deref() == Some(data.as_slice()) {
        return Ok(SaveOutcome::Saved);
    }
    validate_parent(path)?;
    let result = write(path, &data);
    let read_back = read_record(path).ok();
    let matches = read_back.as_deref() == Some(data.as_slice());
    if result.is_ok() && matches {
        return Ok(SaveOutcome::Saved);
    }
    match read_back {
        // A stale copy of the previous value is the honest state to report.
        Some(bytes) if bytes == data => Ok(SaveOutcome::SavedWithWarning),
        other if other == previous && result.is_err() => Ok(SaveOutcome::Previous),
        _ => Ok(SaveOutcome::Unknown),
    }
}

/// `${XDG_DATA_HOME:-$HOME/.local/share}/fnsync/places-<key>`.
///
/// The key matches `desktop_ipc::default_socket_path`, so two configurations
/// can never share one set of links. A relative or missing XDG data home is
/// invalid; fall back to an absolute home instead of guessing.
pub(crate) fn hub_path(config: &Path) -> Option<PathBuf> {
    let config = resolved_path(config)?;
    let digest = crate::sync::remote::digest(config.as_os_str().as_bytes());
    let data_home = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| std::env::var_os("HOME").map(PathBuf::from).filter(|p| p.is_absolute())
            .map(|p| p.join(".local/share")))?;
    Some(
        resolved_path(&data_home)?
            .join("fnsync")
            .join(format!("places-{}", &digest[..16])),
    )
}

/// Resolve only existing ancestors, leaving missing final components intact.
pub(crate) fn resolved_path(path: &Path) -> Option<PathBuf> {
    if !path.is_absolute() || path.components().any(|c| matches!(c, std::path::Component::ParentDir)) { return None; }
    let mut ancestor = path.to_path_buf();
    let mut missing = Vec::new();
    let mut result = loop {
        match std::fs::canonicalize(&ancestor) {
            Ok(p) => break p,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                missing.push(ancestor.file_name()?.to_os_string());
                if !ancestor.pop() { return None; }
            }
            Err(_) => return None,
        }
    };
    for part in missing.into_iter().rev() { result.push(part); }
    Some(result)
}

/// Production paths are resolved once. A later redirected ancestor must not
/// turn a saved location into permission to write somewhere else.
pub(crate) fn validate_parent(path: &Path) -> Result<(), String> {
    let parent = path.parent().ok_or("路径没有父目录")?;
    if resolved_path(parent).as_deref() != Some(parent) {
        return Err("桌面入口的上级目录已变化，停止写入".into());
    }
    Ok(())
}

/// The production `Paths`, or `None` when no safe absolute location exists.
pub(crate) fn default_paths() -> Option<Paths> {
    let config = resolved_path(&crate::session::config_dir())?;
    let hub = hub_path(&config)?;
    Some(Paths {
        state: config.join("desktop-places.json"),
        hub,
        bookmarks: config.with_file_name("gtk-3.0").join("bookmarks"),
    })
}

/// The bookmark line for a hub: `<file uri> <label>\n` uses a single ASCII
/// space as separator, matching GTK's own format.
pub(crate) fn bookmark_line(hub: &Path, label: &str) -> String {
    // GTK's own reader treats an embedded newline in a label as a new line.
    let label: String = label
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    format!("{} {}", file_uri(hub), label.trim())
}

// ---------------------------------------------------------------- driver

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Action {
    /// Re-read the record after startup.
    Start,
    /// The user flipped the switch.
    Set(bool),
    /// The trusted task summary changed.
    Tasks,
    /// The three-second read-only re-check.
    Check,
    /// Retry after a reported failure. Never changes the user's intent.
    Retry,
    /// The client is going away: the last request is handled and the
    /// thread ends.
    Stop,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Request {
    pub seq: u64,
    pub action: Action,
    /// `None` means the task list could not be read and is therefore unknown.
    pub tasks: Option<Vec<PlaceTask>>,
    pub label: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Update {
    pub seq: u64,
    pub enabled: bool,
    pub published: Published,
    pub notice: Option<&'static str>,
    pub done: bool,
}

pub(crate) const NOTICE_SAVE_FAILED: &str = "places.saveFailed";
pub(crate) const NOTICE_UNCERTAIN: &str = "places.uncertain";
pub(crate) const NOTICE_UNAVAILABLE: &str = "places.unavailable";
pub(crate) const NOTICE_REMOVED: &str = "places.removed";
pub(crate) const NOTICE_CLEANUP: &str = "places.cleanupPending";
pub(crate) const NOTICE_SAVED_WARNING: &str = "places.savedWarning";

/// Serial coordinator. One request at a time, one publication per round.
pub(crate) struct Driver {
    paths: Paths,
    record: Record,
    tasks: Option<Vec<PlaceTask>>,
    seq: u64,
    last_update: Update,
    /// A failed write is not retried until the user asks for it.
    stopped_writes: bool,
    tasks_conflict: bool,
    state_in_task: bool,
    save_warning: bool,
}

fn empty_update(seq: u64, enabled: bool) -> Update {
    Update {
        seq,
        enabled,
        published: Published::default(),
        notice: None,
        done: true,
    }
}

impl Driver {
    pub(crate) fn new(paths: Paths) -> Self {
        Self {
            paths,
            record: Record::default(),
            tasks: None,
            seq: 0,
            last_update: empty_update(0, false),
            stopped_writes: false,
            tasks_conflict: false,
            state_in_task: false,
            save_warning: false,
        }
    }

    pub(crate) fn published(&self) -> &Published {
        &self.last_update.published
    }

    #[cfg(test)]
    pub(crate) fn enabled(&self) -> bool {
        self.record.enabled
    }

    fn emit(&mut self, update: Update, emit: &mut impl FnMut(Update)) {
        self.last_update = update.clone();
        emit(update);
    }

    fn publish(
        &mut self,
        seq: u64,
        aliases: Vec<Alias>,
        notice: Option<&'static str>,
        emit: &mut impl FnMut(Update),
    ) {
        let update = Update {
            seq,
            enabled: self.record.enabled,
            published: Published { aliases },
            notice: notice.or(self.save_warning.then_some(NOTICE_SAVED_WARNING)),
            done: true,
        };
        self.emit(update, emit);
    }

    /// Reload the record. Returns false when it is unusable.
    fn reload(&mut self) -> bool {
        match load(&self.paths.state) {
            Ok(record) => {
                self.record = record;
                self.stopped_writes = false;
                true
            }
            Err(_) => {
                // Keep the original file; hide nothing and claim nothing.
                self.record = Record::default();
                self.stopped_writes = true;
                false
            }
        }
    }

    /// Persist the record and classify the result.
    fn persist(&mut self) -> SaveOutcome {
        self.persist_with(crate::sync::runner::atomic_write)
    }

    fn persist_with(&mut self, write: impl FnOnce(&Path, &[u8]) -> Result<(), String>) -> SaveOutcome {
        if self.state_in_task {
            // The preference file itself is now inside a saved sync root.
            // Keep the last trustworthy desire and never write into that task.
            if let Ok(previous) = load(&self.paths.state) { self.record = previous; }
            return SaveOutcome::Previous;
        }
        if self.stopped_writes {
            return SaveOutcome::Unknown;
        }
        let previous = load(&self.paths.state).unwrap_or_else(|_| self.record.clone());
        match save_with(&self.paths.state, &self.record, write) {
            Ok(SaveOutcome::Saved) => SaveOutcome::Saved,
            Ok(SaveOutcome::SavedWithWarning) => { self.save_warning = true; SaveOutcome::Saved },
            Ok(SaveOutcome::Previous) => {
                // The old value is on disk: keep it as the live desire.
                self.record = previous;
                SaveOutcome::Previous
            }
            _ => {
                self.stopped_writes = true;
                SaveOutcome::Unknown
            }
        }
    }

    pub(crate) fn step(&mut self, request: Request, mut emit: impl FnMut(Update)) {
        self.seq = request.seq;
        // Restore the user's preference before checking entry availability.
        // An unsafe task summary must not turn a saved enable into a false UI
        // value, or prevent a new enable from saving its intent.
        if matches!(request.action, Action::Start | Action::Retry | Action::Set(_)) && !self.reload() {
            self.publish(request.seq, Vec::new(), Some(NOTICE_UNCERTAIN), &mut emit);
            return;
        }
        if matches!(request.action, Action::Start | Action::Retry | Action::Set(_) | Action::Tasks)
            && (request.tasks.is_some() || request.action != Action::Set(false)) {
            self.tasks_conflict = false;
            self.state_in_task = request.tasks.as_ref().is_some_and(|tasks| links::state_in_task(&self.paths, tasks));
            self.tasks = match request.tasks {
                Some(tasks) => match links::prepare_tasks(&self.paths, &tasks) {
                    Ok(tasks) => Some(tasks),
                    Err(_) => { self.tasks_conflict = true; None },
                },
                None => None,
            };
        }
        match request.action {
            Action::Stop => {}
            Action::Start | Action::Retry => {
                if request.action == Action::Retry && self.save_warning && !self.state_in_task {
                    let synced = std::fs::OpenOptions::new().read(true)
                        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK).open(&self.paths.state)
                        .and_then(|file| file.sync_all())
                        .and_then(|_| std::fs::File::open(self.paths.state.parent().unwrap())?.sync_all());
                    if synced.is_ok() { self.save_warning = false; }
                }
                self.round(request.seq, &request.label, false, &mut emit);
            }
            Action::Set(enabled) => {
                self.record.enabled = enabled;
                let persisted = self.persist();
                match persisted {
                    SaveOutcome::Saved | SaveOutcome::SavedWithWarning => self.round(request.seq, &request.label, false, &mut emit),
                    SaveOutcome::Previous => {
                        // Report the value that is really on disk.
                        self.publish(
                            request.seq,
                            self.current_aliases(),
                            Some(NOTICE_SAVE_FAILED),
                            &mut emit,
                        );
                    }
                    SaveOutcome::Unknown => {
                        self.publish(request.seq, Vec::new(), Some(NOTICE_UNCERTAIN), &mut emit);
                    }
                }
            }
            Action::Tasks => {
                if !self.record.enabled {
                    self.publish(request.seq, Vec::new(), self.last_update.notice, &mut emit);
                    return;
                }
                self.round(request.seq, &request.label, false, &mut emit);
            }
            Action::Check => {
                if !self.record.enabled || self.stopped_writes {
                    self.publish(request.seq, Vec::new(), self.last_update.notice, &mut emit);
                    return;
                }
                self.round(request.seq, &request.label, true, &mut emit);
            }
        }
    }

    fn current_aliases(&self) -> Vec<Alias> {
        match self.tasks.as_deref() {
            Some(tasks) => links::aliases(&self.record, tasks),
            None => Vec::new(),
        }
    }

    /// Publish an empty set and drop every owned object. The publication
    /// always happens before the first removal so extensions release first.
    fn release(&mut self, emit: &mut impl FnMut(Update)) {
        let seq = self.seq;
        let enabled = self.record.enabled;
        if self.tasks_conflict {
            self.publish(seq, Vec::new(), Some(NOTICE_CLEANUP), emit);
            return;
        }
        let removed = enabled && self.record.bookmark.kind == BookmarkKind::Removed;
        if self.record.hub.as_ref().is_some_and(|hub| hub != &self.paths.hub) {
            self.publish(seq, Vec::new(), Some(NOTICE_CLEANUP), emit);
            return;
        }
        self.emit(Update { seq, enabled, published: Published::default(), notice: None, done: false }, emit);
        let mut failure = false;
        // M-17: the removal's own answer decides whether the hub directory is
        // still referenced — a line that another writer already re-added keeps
        // its group; an error keeps everything (never deletes on failure).
        let mut referenced = None;
        match bookmarks::update(&self.paths, &mut self.record, bookmarks::Intent::Remove, "") {
            Ok(present) => referenced = Some(present),
            Err(_) => failure = true,
        }
        let owned = self.record.links.clone();
        for link in &owned {
            match links::remove_link(&self.record, link) {
                Ok(_) => {
                    self.record.links.retain(|l| !(l.id == link.id && l.name == link.name));
                }
                Err(_) => failure = true,
            }
        }
        // On a failed bookmark removal the hub is still referenced: an error
        // must never delete the directory.
        let referenced = referenced.unwrap_or(true);
        if links::remove_empty_hub(&mut self.record, referenced).is_err() {
            failure = true;
        }
        if failure {
            let saved = self.persist();
            if saved == SaveOutcome::Unknown {
                self.publish(seq, Vec::new(), Some(NOTICE_UNCERTAIN), emit);
                return;
            }
            self.publish(seq, Vec::new(), Some(NOTICE_CLEANUP), emit);
        } else {
            self.record = Record { enabled, bookmark: BookmarkRecord {
                kind: if removed { BookmarkKind::Removed } else { BookmarkKind::New },
                ..Default::default()
            }, ..Default::default() };
            let notice = match self.persist() {
                SaveOutcome::Saved | SaveOutcome::SavedWithWarning => None,
                SaveOutcome::Previous => Some(NOTICE_CLEANUP),
                SaveOutcome::Unknown => Some(NOTICE_UNCERTAIN),
            };
            self.publish(seq, Vec::new(), notice, emit);
        }
    }

    /// One enable/refresh round. `checking` selects the read-only re-check.
    fn round(
        &mut self,
        seq: u64,
        label: &str,
        checking: bool,
        mut emit: &mut impl FnMut(Update),
    ) {
        if !self.record.enabled {
            if self.record.has_leftovers() {
                self.release(&mut emit);
            } else {
                self.publish(seq, Vec::new(), None, emit);
            }
            return;
        }
        // An explicit disable cleans owned objects even when tasks are unknown.
        let Some(tasks) = self.tasks.clone() else {
            self.publish(seq, Vec::new(), Some(NOTICE_UNAVAILABLE), emit);
            return;
        };
        if tasks.is_empty() {
            // A trusted empty set: no entry, but the switch stays on.
            if !checking {
                self.release(&mut emit);
            } else {
                self.publish(seq, Vec::new(), self.last_update.notice, emit);
            }
            return;
        }
        if checking {
            // Read-only re-check of the bookmark and of every owned link.
            let before = self.record.clone();
            match bookmarks::update(&self.paths, &mut self.record, bookmarks::Intent::Inspect, "") {
                Ok(true) => {}
                Ok(false) => {
                    if self.record != before && self.persist() != SaveOutcome::Saved {
                        self.publish(seq, Vec::new(), Some(NOTICE_UNCERTAIN), emit);
                        return;
                    }
                    self.publish(seq, Vec::new(), Some(NOTICE_REMOVED), emit);
                    return;
                }
                Err(_) => {
                    self.publish(seq, Vec::new(), Some(NOTICE_UNAVAILABLE), emit);
                    return;
                }
            }
            if self.record != before && self.persist() != SaveOutcome::Saved {
                self.publish(seq, Vec::new(), Some(NOTICE_UNCERTAIN), emit);
                return;
            }
        } else {
            if links::ensure_hub(&self.paths, &mut self.record).is_err()
                || links::adopt_hub(&self.paths, &mut self.record).is_err()
            {
                self.publish(seq, Vec::new(), Some(NOTICE_UNAVAILABLE), emit);
                return;
            }
            let plan = links::plan(&self.record, &tasks, &self.paths.hub);
            if links::apply(&mut self.record, plan).is_err() {
                let _ = self.persist();
                self.publish(seq, Vec::new(), Some(NOTICE_UNAVAILABLE), emit);
                return;
            }
            // Entries for tasks that disappeared belong to nobody now.
            let live: Vec<u32> = tasks.iter().map(|t| t.id).collect();
            let gone: Vec<LinkRecord> = self
                .record
                .links
                .iter()
                .filter(|l| !live.contains(&l.id))
                .cloned()
                .collect();
            for link in &gone {
                match links::remove_link(&self.record, link) {
                    Ok(_) => self.record.links.retain(|l| l != link),
                    Err(_) => {
                        let notice = if self.persist() == SaveOutcome::Saved { NOTICE_CLEANUP } else { NOTICE_UNCERTAIN };
                        self.publish(seq, Vec::new(), Some(notice), emit);
                        return;
                    }
                }
            }
            if self.persist() != SaveOutcome::Saved {
                self.publish(seq, Vec::new(), Some(NOTICE_UNCERTAIN), emit);
                return;
            }
            match bookmarks::update(
                &self.paths,
                &mut self.record,
                bookmarks::Intent::Ensure,
                label,
            ) {
                Ok(true) => {}
                Ok(false) => {
                    let _ = self.persist();
                    self.publish(seq, Vec::new(), Some(NOTICE_REMOVED), emit);
                    return;
                }
                Err(_) => {
                    let _ = self.persist();
                    self.publish(seq, Vec::new(), Some(NOTICE_UNAVAILABLE), emit);
                    return;
                }
            }
            if self.persist() != SaveOutcome::Saved {
                self.publish(seq, Vec::new(), Some(NOTICE_UNCERTAIN), emit);
                return;
            }
        }
        let aliases = links::aliases(&self.record, &tasks);
        self.publish(seq, aliases, None, emit);
    }

}

impl BookmarkKind {
    /// The bookmarks file may still mention the hub.
    pub(crate) fn needs_removal(self) -> bool {
        matches!(self, BookmarkKind::Owned | BookmarkKind::External)
    }
}

/// The background thread that owns every write.
pub(crate) struct Controller {
    requests: std::sync::mpsc::Sender<Request>,
    updates: std::sync::mpsc::Receiver<Update>,
    stop: Arc<std::sync::atomic::AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Controller {
    pub(crate) fn start(
        paths: Paths,
        publish: impl Fn(Published) + Send + 'static,
    ) -> Result<Self, String> {
        let (requests, incoming) = std::sync::mpsc::channel::<Request>();
        let (outgoing, updates) = std::sync::mpsc::channel::<Update>();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = stop.clone();
        let thread = std::thread::Builder::new()
            .name("fnsync-places".into())
            .spawn(move || {
                let mut driver = Driver::new(paths);
                loop {
                    let first = match incoming.recv() {
                        Ok(request) => request,
                        Err(_) => break,
                    };
                    let stopping = first.action == Action::Stop;
                    let mut last_published = driver.published().clone();
                    driver.step(first, |update| {
                        if update.published != last_published {
                            last_published = update.published.clone();
                            publish(update.published.clone());
                        }
                        let _ = outgoing.send(update);
                    });
                    if stopping {
                        break;
                    }
                }
                publish(Published::default());
                flag.store(true, std::sync::atomic::Ordering::Release);
            })
            .map_err(|e| e.to_string())?;
        Ok(Self {
            requests,
            updates,
            stop,
            thread: Some(thread),
        })
    }

    pub(crate) fn send(&mut self, request: Request) -> Result<(), String> {
        self.requests.send(request).map_err(|e| e.to_string())
    }

    pub(crate) fn poll(&mut self) -> Option<Update> {
        match self.updates.try_recv() {
            Ok(update) => Some(update),
            Err(std::sync::mpsc::TryRecvError::Empty) => None,
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                if self.thread.is_some() {
                    // The worker ended unexpectedly: make that visible.
                    if let Some(thread) = self.thread.take() { let _ = thread.join(); }
                    Some(Update {
                        seq: 0,
                        enabled: false,
                        published: Published::default(),
                        notice: Some(NOTICE_UNCERTAIN),
                        done: true,
                    })
                } else {
                    None
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn poll_until(
        &mut self,
        limit: Duration,
        mut accept: impl FnMut(&Update) -> bool,
    ) -> Option<Update> {
        let deadline = std::time::Instant::now() + limit;
        loop {
            if let Ok(update) = self.updates.recv_timeout(Duration::from_millis(50)) {
                if accept(&update) {
                    return Some(update);
                }
            }
            if std::time::Instant::now() >= deadline {
                return None;
            }
        }
    }

    /// Ask the worker to stop after the requests already sent.
    pub(crate) fn finish(mut self) -> Result<(), String> {
        self.shutdown();
        Ok(())
    }

    fn shutdown(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        let stopping = Request {
            seq: u64::MAX,
            action: Action::Stop,
            tasks: None,
            label: String::new(),
        };
        let _ = self.requests.send(stopping);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Controller {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
mod tests;
