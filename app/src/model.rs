use serde::{Deserialize, Serialize};

pub const TASK_NAME_MAX: usize = 32;
pub const LOG_RETENTION_DAYS: i64 = 360;
pub const LOG_RETENTION_COUNT: usize = 1_000_000;
/// Marker written into a placeholder file so the app can recognise it.
#[allow(dead_code)]
pub const PLACEHOLDER_MAGIC: &str = "FNSYNC-PLACEHOLDER";

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Mode {
    TwoWay,
    UploadOnly,
    DownloadOnly,
}

impl Mode {
    pub fn label_key(self) -> &'static str {
        match self {
            Mode::TwoWay => "sync.mode.twoWay",
            Mode::UploadOnly => "sync.mode.uploadOnly",
            Mode::DownloadOnly => "sync.mode.downloadOnly",
        }
    }
    pub fn all() -> [Mode; 3] {
        [Mode::TwoWay, Mode::UploadOnly, Mode::DownloadOnly]
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Status {
    Monitoring,
    Checking,
    Syncing,
    Connecting,
    Completed,
    Paused,
    Pausing,
    Failed,
    PartialSuccess,
    Waiting,
    AccountError,
    SecurityCodeError,
}

impl Status {
    pub fn label_key(self) -> &'static str {
        match self {
            Status::Monitoring => "sync.status.monitoring",
            Status::Checking => "sync.status.preparing",
            Status::Syncing => "sync.status.syncing",
            Status::Connecting => "sync.status.connectingDots",
            Status::Completed => "sync.status.completed",
            Status::Paused => "sync.status.paused",
            Status::Pausing => "sync.status.pausing",
            Status::Failed => "sync.status.failed",
            Status::PartialSuccess => "sync.status.partialSuccess",
            Status::Waiting => "sync.status.waitingFile",
            Status::AccountError => "sync.status.accountError",
            Status::SecurityCodeError => "sync.status.securityCodeError",
        }
    }
    pub fn color(self, p: &crate::theme::Palette) -> egui::Color32 {
        match self {
            Status::Syncing | Status::Connecting | Status::Checking => p.accent_text,
            Status::Completed | Status::Monitoring => p.ok,
            Status::Paused | Status::Pausing => p.text_dim,
            Status::Failed | Status::AccountError | Status::SecurityCodeError => p.danger,
            Status::PartialSuccess | Status::Waiting => p.warn,
        }
    }

    pub fn soft_bg(self, p: &crate::theme::Palette) -> egui::Color32 {
        match self {
            Status::Syncing | Status::Connecting | Status::Checking => p.accent_soft,
            Status::Completed | Status::Monitoring => p.ok_soft,
            Status::Paused | Status::Pausing => p.disabled_bg,
            Status::Failed | Status::AccountError | Status::SecurityCodeError => p.danger_soft,
            Status::PartialSuccess | Status::Waiting => p.warn_soft,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ThemeMode {
    #[default]
    System,
    Light,
    Dark,
}

impl ThemeMode {
    pub fn all() -> [ThemeMode; 3] {
        [ThemeMode::System, ThemeMode::Light, ThemeMode::Dark]
    }

    pub fn label_key(self) -> &'static str {
        match self {
            ThemeMode::System => "settings.themeSystem",
            ThemeMode::Light => "settings.themeLight",
            ThemeMode::Dark => "settings.themeDark",
        }
    }

    pub fn next(self) -> Self {
        match self {
            ThemeMode::System => ThemeMode::Light,
            ThemeMode::Light => ThemeMode::Dark,
            ThemeMode::Dark => ThemeMode::System,
        }
    }

    pub fn from_arg(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "system" | "auto" => Some(ThemeMode::System),
            "light" => Some(ThemeMode::Light),
            "dark" => Some(ThemeMode::Dark),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Filter {
    pub ignore_dotfiles: bool,
    pub enable_ignore_ext: bool,
    pub ignore_extensions: String,
    pub enable_size_lower: bool,
    pub size_lower_bound: u64,
    pub enable_size_upper: bool,
    pub size_upper_bound: u64,
    /// Relative directories omitted by selective sync, on both sides.
    #[serde(default)]
    pub excluded_dirs: Vec<String>,
}

impl Default for Filter {
    fn default() -> Self {
        Self {
            ignore_dotfiles: true,
            enable_ignore_ext: true,
            ignore_extensions: "lnk, pst, swp".into(),
            enable_size_lower: false,
            size_lower_bound: 0,
            enable_size_upper: false,
            size_upper_bound: 0,
            excluded_dirs: Vec::new(),
        }
    }
}

/// Temporary and CAD lock file extensions excluded regardless of the user filter.
pub const ALWAYS_FILTERED: [&str; 5] = ["tmp", "temp", "crdownload", "dwl", "dwl2"];

/// Freedesktop Trash at a volume root belongs to the local desktop, regardless
/// of the user's setting for ordinary hidden files.
pub(crate) fn is_desktop_trash_path(path: &str) -> bool {
    let root = path.split('/').next().unwrap_or_default();
    root == ".Trash" || root.strip_prefix(".Trash-").is_some_and(|uid|
        !uid.is_empty() && uid.bytes().all(|byte| byte.is_ascii_digit()))
}

/// Built-in system/editor temporary file patterns excluded regardless of user
/// dotfile or extension toggles (adapted from official & Linux editor conventions).
pub fn is_builtin_excluded_part(part: &str) -> bool {
    part == "Icon\r"
        || part == ".download"
        || part.contains("sync_temp_dir")
        || part.contains("FNSYNC")
        || part.starts_with(".goutputstream-")
        || part.starts_with(".~lock.")
        || part.starts_with("~$")
        || part.starts_with('#')
        || part.contains(".~#")
}

impl Filter {
    pub fn extensions(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .ignore_extensions
            .split(',')
            .map(|s| s.trim().trim_start_matches('.').to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        for a in ALWAYS_FILTERED {
            if !v.iter().any(|e| e == a) {
                v.push(a.to_string());
            }
        }
        v
    }

    /// Returns Some(reason) when the entry must not be synced.
    ///
    /// `name` 是相对同步根目录的路径，可能含子目录：
    /// `"Photos/2024/.thumbnails.db"` 也应当因隐藏而排除——所以按**路径组件**
    /// 逐个判断，而不是只看整串开头。
    pub fn exclude(&self, name: &str, size: Option<u64>) -> Option<&'static str> {
        if is_desktop_trash_path(name) { return Some("builtin"); }
        if self.excluded_dirs.iter().any(|dir| {
            name == dir || name.strip_prefix(dir).is_some_and(|suffix| suffix.starts_with('/'))
        }) {
            return Some("directory");
        }
        if name.split('/').any(is_builtin_excluded_part) {
            return Some("builtin");
        }
        if self.ignore_dotfiles
            && name
                .split('/')
                .any(|part| part.len() > 1 && part.starts_with('.'))
        {
            return Some("hidden");
        }
        let ext = name
            .rsplit_once('.')
            .map(|(_, e)| e.to_ascii_lowercase())
            .unwrap_or_default();

        // Built-in temporary extensions are excluded with either filter setting.
        if !ext.is_empty() && ALWAYS_FILTERED.iter().any(|e| *e == ext) {
            return Some("extension");
        }
        if self.enable_ignore_ext && !ext.is_empty() && self.extensions().iter().any(|e| *e == ext)
        {
            return Some("extension");
        }
        if let Some(sz) = size {
            if self.enable_size_lower && sz < self.size_lower_bound {
                return Some("size");
            }
            if self.enable_size_upper && self.size_upper_bound > 0 && sz > self.size_upper_bound {
                return Some("size");
            }
        }
        None
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Nas {
    pub name: String,
    pub address: String,
    pub conn_type: String,
    pub username: String,
    pub https: bool,
    pub port: u16,
}

impl Nas {
    pub fn conn_label(&self) -> String {
        format!("{} · {}", self.name, self.conn_type)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunIntent { Running, Paused }

/// Preference only applies to guarded file conflicts; original protection takes precedence.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictPreference { #[default] Remote, Local }

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Task {
    pub id: u32,
    pub nas_id: u32,
    pub name: String,
    pub mode: Mode,
    pub nas_path: String,
    pub pc_path: String,
    pub status: Status,
    /// User intent survives errors, cleanup events and application shutdown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_intent: Option<RunIntent>,
    pub open_cloud: bool,
    #[serde(default)]
    pub preserve_remote_originals: bool,
    #[serde(default)]
    pub conflict_preference: ConflictPreference,
    #[serde(default)]
    pub cache_limit_mib: u64,
    pub is_init_sync: bool,
    pub filter: Filter,
    /// Files known on the NAS side: (relative path, size in bytes)
    pub remote: Vec<(String, u64)>,
    /// Files currently on the computer: relative path -> local state
    pub local: Vec<LocalFile>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LocalFile {
    pub path: String,
    pub size: u64,
    pub placeholder: bool,
}

impl Task {
    pub fn wants_running(&self) -> bool {
        self.run_intent.map_or(
            !matches!(self.status, Status::Paused | Status::Pausing),
            |intent| intent == RunIntent::Running,
        )
    }

    pub fn downloaded_count(&self) -> usize {
        self.local.iter().filter(|f| !f.placeholder).count()
    }
    pub fn placeholder_count(&self) -> usize {
        self.local.iter().filter(|f| f.placeholder).count()
    }
    pub fn synced_bytes(&self) -> u64 {
        self.local.iter().filter(|f| !f.placeholder).map(|f| f.size).sum()
    }
    pub fn placeholder_bytes(&self) -> u64 {
        self.local.iter().filter(|f| f.placeholder).map(|f| f.size).sum()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LogEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<u32>,
    pub at: i64,
    pub task: String,
    pub file: String,
    /// Persisted operation code; old engines used different rename/move aliases.
    pub action: String,
    pub ok: bool,
    pub detail: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncLogEvent { MetadataDownload, Download, Delete, Rename, Upload, Move, Exception }

impl SyncLogEvent {
    pub const ALL: [Self; 7] = [Self::MetadataDownload, Self::Download, Self::Delete,
        Self::Rename, Self::Upload, Self::Move, Self::Exception];

    pub fn from_action(action: &str) -> Option<Self> {
        Some(match action {
            "md" => Self::MetadataDownload,
            "dl" => Self::Download,
            "del" | "local-delete" => Self::Delete,
            "rename" | "renamed" => Self::Rename,
            "up" => Self::Upload,
            "move" | "moved" => Self::Move,
            "error" | "conflict" | "name-conflict" => Self::Exception,
            _ => return None,
        })
    }

    pub fn action(self) -> &'static str {
        match self {
            Self::MetadataDownload => "md", Self::Download => "dl", Self::Delete => "del",
            Self::Rename => "rename", Self::Upload => "up", Self::Move => "move", Self::Exception => "error",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::MetadataDownload => "log.metaCreate", Self::Download => "log.downloaded",
            Self::Delete => "log.deleted", Self::Rename => "log.renamed", Self::Upload => "log.uploaded",
            Self::Move => "log.moved", Self::Exception => "log.error",
        }
    }
}

/// History records outcomes; transient transfer phases live in the progress tracker.
/// Derived from the persisted action/ok pair to keep older logs readable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LogStatus { Completed, Skipped, Conflict, Preserved, Notice, Failed }
impl LogStatus {
    pub const ALL: [Self; 6] = [Self::Completed, Self::Skipped, Self::Conflict, Self::Preserved, Self::Notice, Self::Failed];
    pub fn label(self) -> &'static str {
        match self {
            Self::Completed => "log.status.completed",
            Self::Skipped => "log.status.skipped",
            Self::Conflict => "log.status.conflict",
            Self::Preserved => "log.status.preserved",
            Self::Notice => "log.status.notice",
            Self::Failed => "log.status.failed",
        }
    }
}

impl LogEntry {
    pub fn sync_event(&self) -> Option<SyncLogEvent> {
        if !self.ok { Some(SyncLogEvent::Exception) } else { SyncLogEvent::from_action(&self.action) }
    }

    pub fn file_name(&self) -> &str {
        self.file.rsplit('/').next().filter(|name| !name.is_empty()).unwrap_or("—")
    }

    pub fn status(&self) -> LogStatus {
        Self::operation_status(&self.action, self.ok)
    }

    pub(crate) fn operation_status(action: &str, ok: bool) -> LogStatus {
        if !ok || action == "error" { return LogStatus::Failed; }
        match action {
            "skip" => LogStatus::Skipped,
            "conflict" | "name-conflict" => LogStatus::Conflict,
            "kept-remote" | "kept-dir" => LogStatus::Preserved,
            "md" | "up" | "dl" | "del" | "local-delete" | "rename" | "renamed" | "move" | "moved"
                | "free" | "pin" | "unpin" => LogStatus::Completed,
            _ => LogStatus::Notice,
        }
    }
    pub fn action_label(&self) -> &'static str {
        if let Some(event) = self.sync_event() {
            return match event {
                SyncLogEvent::MetadataDownload => "Download metadata", SyncLogEvent::Download => "Download",
                SyncLogEvent::Delete => "Delete", SyncLogEvent::Rename => "Rename", SyncLogEvent::Upload => "Upload",
                SyncLogEvent::Move => "Move", SyncLogEvent::Exception => "Exception",
            };
        }
        match self.action.as_str() {
            "skip" => "Skipped by filter",
            "free" => "Freed up space",
            _ => "Event",
        }
    }
}

pub const DEFAULT_UPLOAD_LIMIT_KB: u32 = 1024;
pub const DEFAULT_DOWNLOAD_LIMIT_KB: u32 = 2048;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub auto_start: bool,
    pub auto_update: bool,
    pub auto_check_updates: bool,
    pub minimal_tray_icon: bool,
    pub auto_cache_cleanup: bool,
    pub reject_network_sync_roots: bool,
    pub language: String,
    pub theme: ThemeMode,
    pub upload_limit_kb: u32,
    pub download_limit_kb: u32,
    pub speed_limit_paused: bool,
    pub log_retention_days: i64,
    pub log_retention_count: usize,
}

impl Settings {
    pub fn has_speed_limit_values(&self) -> bool {
        self.upload_limit_kb > 0 || self.download_limit_kb > 0
    }

    pub fn speed_limit_active(&self) -> bool {
        self.has_speed_limit_values() && !self.speed_limit_paused
    }

    pub fn effective_speed_limits(&self) -> (u32, u32) {
        if self.speed_limit_active() {
            (self.upload_limit_kb, self.download_limit_kb)
        } else {
            (0, 0)
        }
    }
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            auto_start: false,
            auto_update: true,
            auto_check_updates: true,
            minimal_tray_icon: false,
            auto_cache_cleanup: false,
            reject_network_sync_roots: true,
            language: "English".into(),
            theme: ThemeMode::System,
            upload_limit_kb: 0,
            download_limit_kb: 0,
            speed_limit_paused: false,
            log_retention_days: LOG_RETENTION_DAYS,
            log_retention_count: LOG_RETENTION_COUNT,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct State {
    pub nas: Nas,
    pub connected: bool,
    pub tasks: Vec<Task>,
    pub logs: Vec<LogEntry>,
    pub settings: Settings,
}

impl Default for State {
    fn default() -> Self {
        Self {
            nas: Nas {
                name: "FygoOS NAS".into(),
                address: "192.0.2.10".into(),
                conn_type: "LAN".into(),
                username: "admin".into(),
                https: true,
                port: 5667,
            },
            connected: false,
            tasks: Vec::new(),
            logs: Vec::new(),
            settings: Settings::default(),
        }
    }
}

pub fn human_bytes(n: u64) -> String {
    const U: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut f = n as f64;
    let mut i = 0;
    while f >= 1024.0 && i < U.len() - 1 {
        f /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{} {}", n, U[0])
    } else {
        format!("{:.1} {}", f, U[i])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persisted_rename_and_move_events_are_completed_operations() {
        for action in ["rename", "renamed", "move", "moved"] {
            let entry: LogEntry = serde_json::from_value(serde_json::json!({
                "at":1,"task":"任务名称","file":"nested/file.txt","action":action,"ok":true,"detail":"done"
            })).unwrap();
            assert_eq!(entry.status(), LogStatus::Completed, "{action} was mislabeled as a notice");
        }
    }

    #[test]
    fn log_status_legacy_failure_overrides_an_operation_name() {
        for action in ["up", "dl", "skip", "conflict", "kept-remote", "notice"] {
            let entry: LogEntry = serde_json::from_value(serde_json::json!({
                "at":0,"task":"legacy","file":"file.txt","action":action,"ok":false,"detail":"failed"
            })).unwrap();
            assert_eq!(entry.status(),LogStatus::Failed);
            let saved = serde_json::to_value(&entry).unwrap();
            let loaded: LogEntry = serde_json::from_value(saved).unwrap();
            assert_eq!(loaded.status(),LogStatus::Failed);
        }
    }


    #[test]
    fn selective_sync_skips_only_the_chosen_subtree_after_reload() {
        let mut saved = serde_json::to_value(Filter::default()).unwrap();
        saved["excluded_dirs"] = serde_json::json!(["work/private"]);
        let filter: Filter = serde_json::from_value(saved).unwrap();
        assert_eq!(filter.exclude("work/private", None), Some("directory"));
        assert_eq!(filter.exclude("work/private/a/b.pdf", Some(20)), Some("directory"));
        assert_eq!(filter.exclude("work/private-copy/b.pdf", Some(20)), None);
        assert_eq!(filter.exclude("private/b.pdf", Some(20)), None);
    }

    #[test]
    fn builtin_temp_and_editor_files_are_excluded_even_with_dotfiles_enabled() {
        let filter = Filter {
            ignore_dotfiles: false,
            enable_ignore_ext: false,
            ..Filter::default()
        };
        for sample in [
            ".goutputstream-ABCDEF",
            "docs/.~lock.report.docx#",
            "docs/~$report.docx",
            "docs/#autosave#",
            "docs/report.doc.~#0",
            "Icon\r",
            ".download/part1",
            "sync_temp_dir/x",
            "FNSYNC_lock",
            "draft.tmp",
            "draft.TEMP",
        ] {
            assert!(
                filter.exclude(sample, Some(128)).is_some(),
                "expected {sample} to be excluded"
            );
        }
        assert_eq!(filter.exclude(".env", Some(128)), None);
        assert_eq!(filter.exclude("docs/report.docx", Some(128)), None);
    }

    /// 子目录里的隐藏文件也必须被排除。
    #[test]
    fn nested_hidden_files_are_excluded() {
        let f = Filter::default();
        assert_eq!(f.exclude(".DS_Store", None), Some("hidden"));
        assert_eq!(f.exclude("Photos/2024/.thumbnails.db", None), Some("hidden"));
        assert_eq!(f.exclude("a/b/.hidden", None), Some("hidden"));
        // 不是隐藏的正常文件不能被误杀
        assert_eq!(f.exclude("Photos/a.jpg", None), None);
        assert_eq!(f.exclude("a.b/c.txt", None), None);
    }

    #[test]
    fn temporary_extensions_are_always_filtered() {
        let mut f = Filter::default();
        f.enable_ignore_ext = false;
        assert_eq!(f.exclude("build.tmp", None), Some("extension"));
        assert_eq!(f.exclude("x.temp", None), Some("extension"));
        assert_eq!(f.exclude("X.TMP", None), Some("extension"));
        assert_eq!(f.exclude("movie.iso.crdownload", None), Some("extension"));
        assert_eq!(f.exclude("movie.iso.CRDOWNLOAD", None), Some("extension"));
        assert_eq!(f.exclude("movie.iso.crdownload.txt", None), None);
        assert_eq!(f.exclude("movie - Conflicted Copy 2026.iso", None), None);
        assert_eq!(f.exclude("a.exe", None), None);
    }

    #[test]
    fn cad_lock_extensions_are_always_filtered_without_excluding_recovery_files() {
        for enabled in [false, true] {
            let filter = Filter {
                ignore_dotfiles: false,
                enable_ignore_ext: enabled,
                ..Filter::default()
            };
            for path in ["drawing.dwl", "drawing.DWL", "cad/drawing.dwl2", "cad/drawing.DwL2"] {
                assert_eq!(filter.exclude(path, Some(128)), Some("extension"), "{path}");
            }
            for path in ["drawing.dwg", "drawing.bak", "drawing.sv$", "report.asd", "report.wbk", "drawing.dwl.txt", "drawing.dwl2_backup"] {
                assert_eq!(filter.exclude(path, Some(128)), None, "{path}");
            }
        }
    }

    #[test]
    fn desktop_trash_is_local_even_when_hidden_files_are_synced() {
        let filter = Filter { ignore_dotfiles: false, enable_ignore_ext: false, ..Filter::default() };
        for path in [".Trash", ".Trash/1000/files/doc.txt", ".Trash-1000", ".Trash-1000/files/doc.txt", ".Trash-0/info/a.trashinfo"] {
            assert_eq!(filter.exclude(path, None), Some("builtin"), "{path}");
        }
        for path in [".Trash-notes/doc.txt", ".Trash-/doc.txt", "notes/.Trash-1000/doc.txt", ".config/doc.txt"] {
            assert_eq!(filter.exclude(path, None), None, "{path}");
        }
    }

    #[test]
    fn size_bounds_apply_when_enabled() {
        let mut f = Filter::default();
        f.enable_size_lower = true;
        f.size_lower_bound = 100;
        assert_eq!(f.exclude("a.bin", Some(50)), Some("size"));
        assert_eq!(f.exclude("a.bin", Some(150)), None);
    }
}
