mod device;
mod edit;
mod files;
mod folders;
mod home;
mod logs;
pub(crate) mod log_archive;
mod log_export;
mod name_experiment;
mod name_recovery;
mod places;
mod cache_cleanup;
mod transfer_progress;
mod update_check;
mod task_control;
mod reconnect;
#[cfg(test)]
mod reconnect_tests;
mod wizard;

use crate::i18n::{self, Lang};
use crate::model::*;
use crate::proto::addr::{parse_target, ConnType, Target};
use crate::session::{self, Account, ConnectForm, Shared};
use crate::theme::{
    card_frame, danger_button, draw_divider, page_header, panel_frame, pill, primary_button,
    secondary_button, setting_row, setting_row_with_tip, toggle_switch, Palette,
};
use egui::{vec2, Align, Layout, RichText, Stroke};

#[derive(PartialEq, Eq, Clone, Copy, Hash)]
pub enum Tab {
    Tasks,
    Logs,
    Settings,
}

const NAV_ITEMS: [(Tab, &str); 3] = [
            (Tab::Tasks, "nav.syncTasks"),
            (Tab::Logs, "nav.syncLogs"),
            (Tab::Settings, "nav.settings"),
        ];

// Disable background widgets and scrolling without tinting their shapes individually.
fn dialog_background(covered: bool) -> egui::UiBuilder {
    let builder = egui::UiBuilder::new();
    if covered { builder.disabled() } else { builder }
}

fn paint_account_avatar(
    painter: &egui::Painter,
    center: egui::Pos2,
    username: &str,
    radius: f32,
    color: egui::Color32,
) {
    painter.circle_filled(center, radius, color);
    painter.text(
        center,
        egui::Align2::CENTER_CENTER,
        username.trim().chars().next().unwrap_or('N'),
        egui::FontId::proportional(radius * 0.95),
        egui::Color32::WHITE,
    );
}

/// Copy card/editor metadata without copying either file snapshot.
fn task_summary(task: &Task) -> Task {
    Task { id:task.id,nas_id:task.nas_id,name:task.name.clone(),mode:task.mode,
        nas_path:task.nas_path.clone(),pc_path:task.pc_path.clone(),status:task.status,
        run_intent:task.run_intent,open_cloud:task.open_cloud,
        preserve_remote_originals:task.preserve_remote_originals,conflict_preference:task.conflict_preference,
        cache_limit_mib:task.cache_limit_mib,is_init_sync:task.is_init_sync,filter:task.filter.clone(),
        remote:Vec::new(),local:Vec::new() }
}

pub struct App {
    pub st: State,
    name_recovery: name_recovery::NameRecoveryUi,
    name_experiment: name_experiment::NameExperimentUiState,
    name_experiment_rx: Option<std::sync::mpsc::Receiver<name_experiment::NamePolicyUpdate>>,
    places: places::PlacesUi,
    cache_cleanup: cache_cleanup::CacheCleanupUi,
    update_check: update_check::UpdateUi,
    pub tab: Tab,
    pub selected: Option<u32>,
    pub new_task: bool,
    device: device::DeviceFlow,
    wizard: wizard::Wizard,
    picker: Option<folders::FolderPicker>,
    log_export: log_export::LogExport,
    guide_page: usize,
    guide_art: Option<egui::TextureHandle>,
    pub draft: Draft,
    pub toast: Option<(String, i64)>,
    pub frames: u32,
    pub screenshot: Option<std::path::PathBuf>,
    pub shot_requested: bool,
    pub log_filter: String,
    pub lang: Lang,
    accounts: Vec<Account>,
    account_auth: std::collections::HashMap<u32, std::sync::Arc<crate::sync::client::AccountAuth>>,
    pub form: ConnectForm,
    pub session: Shared,
    pub login_rx: Option<std::sync::mpsc::Receiver<session::LoginOutcome>>,
    /// 最近一次对任务本地目录的真实扫描结果。
    pub scan: Option<(u32, crate::sync::runner::Report)>,
    cache_usage: std::collections::HashMap<u32, crate::sync::demand::CacheUsage>,
    blocked_remote_deletes: std::collections::HashMap<u32, crate::sync::runner::BlockedRemoteDeletes>,
    confirming_remote_deletes: Option<(u32, String)>,
    pub manager: crate::tasks::Manager,
    pub deleting: std::collections::HashSet<u32>,
    pub restore_tasks: bool,
    task_retries: std::collections::HashMap<u32, reconnect::TaskRetry>,
    next_log_cleanup: std::time::Instant,
    transfer_progress: transfer_progress::Panel,
    /// 启动自检：第一次绘制时执行扫描。
    pub want_scan: bool,
    /// Task whose settings are being edited while paused.
    pub editing: Option<u32>,
    file_windows: std::collections::BTreeMap<u32, files::FileWindow>,
    editor: edit::EditorState,
    /// Paused tasks whose worker is exiting so edited settings can apply.
    pub restarting: std::collections::HashSet<u32>,
    pub log_filter_event: Option<String>,
    pub log_filter_status: Option<LogStatus>,
    log_filter_task: Option<log_archive::TaskFilter>,
    log_filter_days: Option<i64>,
    pub log_page: usize,
    log_index: logs::LogIndex,
    log_archive: log_archive::Archive,
    recent_logs: Vec<LogEntry>,
    pub removing_account: Option<u32>,
    pub confirming_delete: Option<u32>,
    pub confirming_clear_logs: bool,
    shutting_down: bool,
    startup_tasks: std::collections::BTreeMap<u32, Status>,
    shutdown_statuses: std::collections::BTreeMap<u32, Status>,
}

#[derive(Clone)]
pub struct Draft {
    pub name: String,
    pub mode: Mode,
    pub nas_path: String,
    pub pc_path: String,
    pub open_cloud: bool,
    pub preserve_remote_originals: bool,
    pub conflict_preference: crate::model::ConflictPreference,
    pub filter: Filter,
    pub cache_limit_mib: u64,
}

impl Default for Draft {
    fn default() -> Self {
        Self {
            name: String::new(),
            mode: Mode::TwoWay,
            nas_path: String::new(),
            pc_path: String::new(),
            open_cloud: false,
            preserve_remote_originals: false,
            conflict_preference: Default::default(),
            filter: Filter::default(),
            cache_limit_mib: 0,
        }
    }
}

impl App {
    pub(super) fn conflict_preference_field(&mut self, ui: &mut egui::Ui) {
        let remote = self.t("ui.conflictRemote");
        let local = self.t("ui.conflictLocal");
        ui.horizontal(|ui| {
            ui.label(self.t("ui.conflictPreference"));
            egui::ComboBox::from_id_salt("conflict-preference")
                .selected_text(if self.draft.conflict_preference == crate::model::ConflictPreference::Local { &local } else { &remote })
                .show_ui(ui, |ui| {
                    ui.selectable_value(&mut self.draft.conflict_preference, crate::model::ConflictPreference::Remote, remote);
                    ui.selectable_value(&mut self.draft.conflict_preference, crate::model::ConflictPreference::Local, local);
                });
        }).response.on_hover_text(self.t("ui.conflictPreferenceHint"));
    }

    #[cfg(test)]
    pub fn new(screenshot: Option<std::path::PathBuf>) -> Self {
        Self::load(screenshot, |_| {})
    }

    pub fn load(screenshot: Option<std::path::PathBuf>, mut progress: impl FnMut(&'static str)) -> Self {
        progress("lifecycle.settings");
        let (form, lang, mut accounts) = session::load_saved();
        let mut tab = Tab::Tasks;
        let mut selected = None;
        if screenshot.is_some() {
            if let Ok(kind) = std::env::var("FNSYNC_SHOT_TAB") {
                match kind.as_str() {
                    "logs" => tab = Tab::Logs,
                    "settings" => tab = Tab::Settings,
                    _ => tab = Tab::Tasks,
                }
            }
        }
        progress("lifecycle.tasks");
        let (saved_state, log_archive) = log_archive::Archive::open(&session::state_path("tasks.json"));
        let places_tasks_trusted = saved_state.is_some()
            || std::fs::symlink_metadata(session::state_path("tasks.json"))
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound);
        let saved_nas = saved_state.as_ref().map(|s| s.nas.clone());
        let mut st = saved_state.unwrap_or_default();
        for task in &mut st.tasks {
            task.run_intent = Some(if task.wants_running() { RunIntent::Running } else { RunIntent::Paused });
            if task.status == Status::Pausing { task.status = Status::Paused; }
        }
        st.connected = false;
        st.settings.auto_start = crate::desktop_settings::autostart_enabled();
        let (up_limit, down_limit) = st.settings.effective_speed_limits();
        crate::traffic::configure(up_limit, down_limit);
        let initial_recent = collect_recent_logs(&st.logs);
        if screenshot.is_some() && std::env::var("FNSYNC_SHOT_EXPAND").as_deref() == Ok("1") {
            selected = st.tasks.first().map(|t| t.id);
        }
        st.settings.language = lang.code().to_string();
        let session = session::shared();
        if accounts.is_empty() && (form.has_saved_login() || form.can_start_task()) {
            // Before the device list existed every task referred to account 1.
            let target = if form.conn_type == ConnType::Proxy {
                saved_nas.filter(|n| n.conn_type == "RELAY" && n.username == form.username)
                    .map(|n| Target { host: n.address, port: n.port, https: n.https })
            } else {
                parse_target(&form.address, form.conn_type, form.https, form.effective_port()).ok()
            };
            if let Some(target) = target {
                accounts.push(Account { id: 1, form: form.clone(), target });
            }
        }
        if let Some(account) = accounts.iter().find(|a| a.has_address(&form)) {
            session.lock().unwrap().target = Some(account.target.clone());
        }
        let account_auth = accounts.iter().map(|account| {
            (account.id, crate::sync::client::AccountAuth::for_account(account))
        }).collect();
        Self {
            account_auth,
            name_recovery: Default::default(),
            name_experiment: name_experiment::NameExperimentUiState::loading(),
            name_experiment_rx: None,
            places: places::PlacesUi { tasks_trusted: places_tasks_trusted, ..Default::default() },
            cache_cleanup: Default::default(),
            update_check: Default::default(),
            st,
            tab,
            selected,
            new_task: false,
            device: Default::default(),
            wizard: Default::default(),
            picker: None,
            log_export: Default::default(),
            guide_page: 0,
            guide_art: None,
            draft: Draft::default(),
            toast: None,
            frames: 0,
            screenshot,
            shot_requested: false,
            log_filter: String::new(),
            lang,
            accounts,
            form,
            session,
            login_rx: None,
            scan: None,
            cache_usage: Default::default(),
            blocked_remote_deletes: Default::default(),
            confirming_remote_deletes: None,
            manager: crate::tasks::Manager::default(),
            deleting: std::collections::HashSet::new(),
            restore_tasks: true,
            task_retries: Default::default(),
            next_log_cleanup: std::time::Instant::now(),
            transfer_progress: Default::default(),
            want_scan: false,
            editing: None,
            file_windows: Default::default(),
            editor: Default::default(),
            restarting: std::collections::HashSet::new(),
            log_filter_event: None,
            log_filter_status: None,
            log_filter_task: None,
            log_filter_days: None,
            log_page: 0,
            log_index: Default::default(),
            log_archive,
            recent_logs: initial_recent,
            removing_account: None,
            confirming_delete: None,
            confirming_clear_logs: false,
            shutting_down: false,
            startup_tasks: Default::default(),
            shutdown_statuses: Default::default(),
        }
    }

    pub(super) fn palette(&self, ctx: &egui::Context) -> Palette {
        Palette::resolve(ctx, self.st.settings.theme)
    }

    /// Translate a key in the active language.
    fn t(&self, key: &str) -> String {
        i18n::t(self.lang, key)
    }

    fn set_lang(&mut self, lang: Lang) {
        self.lang = lang;
        self.st.settings.language = lang.code().to_string();
        self.save_preferences();
    }

    fn save_preferences(&mut self) {
        if let Err(e) = session::save_settings(&self.form, self.lang, &self.accounts) {
            self.toast(e.to_string());
        }
    }

    fn remember_login(&mut self, form: &ConnectForm, target: &Target) -> Result<u32, String> {
        let mut accounts = self.accounts.clone();
        let existing_id = if let Some(id) = self.device.updating_account {
            let account = accounts.iter().find(|account| account.id == id)
                .ok_or_else(|| self.t("account.notFound"))?;
            // An FN ID or username cannot prove that a legacy route still
            // belongs to the original NAS account after its address changes.
            let verified_identity = |form: &ConnectForm| !form.server_machine_id.is_empty()
                && form.uid.parse::<u32>().is_ok_and(|uid| uid > 0);
            if !verified_identity(&account.form) || !verified_identity(form)
                || !account.matches(form, target) {
                return Err(self.t("account.updateIdentityMismatch"));
            }
            Some(id)
        } else {
            accounts.iter().find(|account| account.matches(form, target)).map(|account| account.id)
        };
        let id = if let Some(existing) = accounts.iter_mut().find(|account| Some(account.id) == existing_id) {
            if existing.target != *target {
                crate::tasks::remember_account_bindings(existing, &self.st.tasks, &session::config_dir())?;
            }
            existing.form = form.clone();
            existing.target = target.clone();
            existing.id
        } else {
            let recover_legacy = !accounts.iter().any(|a| a.id == 1) && self.st.tasks.iter().any(|t| t.nas_id == 1)
                && self.st.nas.username == form.username && self.st.nas.address.eq_ignore_ascii_case(&target.host)
                && self.st.nas.port == target.port && self.st.nas.https == target.https;
            let id = if recover_legacy { 1 } else {
                accounts.iter().map(|a| a.id).chain(self.st.tasks.iter().map(|t| t.nas_id))
                    .max().unwrap_or(0).checked_add(1).ok_or("NAS ID 已耗尽")?
            };
            accounts.push(Account { id, form: form.clone(), target: target.clone() });
            id
        };
        session::save_settings(form, self.lang, &accounts).map_err(|e| e.to_string())?;
        self.accounts = accounts;
        Ok(id)
    }

    fn save_tasks(&mut self) {
        if let Err(error) = self.write_tasks() {
            eprintln!("保存任务失败：{error}");
        }
    }

    fn write_tasks(&mut self) -> Result<(), String> {
        let snapshot = self.task_snapshot();
        self.log_archive.save(&session::state_path("tasks.json"), &mut self.st, snapshot)?;
        // Only a saved task file changes which folders should exist; a failed
        // write never rolls back what the user already confirmed.
        self.places_saved();
        Ok(())
    }

    fn clear_logs(&mut self) -> Result<(), String> {
        // H-18/M-17: an in-flight export keeps the records it is reading;
        // clearing is deferred until it finishes.
        if self.log_export.is_busy() {
            return Err("日志导出进行中，清空已暂缓".into());
        }
        self.log_archive.clear(&session::state_path("tasks.json"), &self.task_snapshot())?;
        self.st.logs = Vec::new();
        self.recent_logs.clear();
        self.log_index.invalidate();
        self.log_filter_task = None;
        self.log_page = 0;
        self.places_saved();
        Ok(())
    }

    pub(crate) fn seed_recent_logs(&mut self) {
        if !self.recent_logs.is_empty() {
            return;
        }
        let Some(span) = self.log_archive.span() else {
            return;
        };
        let path = session::state_path("tasks.json");
        if let Ok(mut entries) = log_archive::query_recent(&path, span, 12) {
            entries.reverse();
            self.record_recent_logs(&entries);
        }
    }

    fn record_recent_logs(&mut self, incoming: &[LogEntry]) {
        for entry in incoming {
            if entry.file.trim().is_empty() {
                continue;
            }
            self.recent_logs.insert(0, entry.clone());
        }
        // Keep newest entries first by timestamp while preserving order for equal timestamps.
        self.recent_logs.sort_by(|a, b| b.at.cmp(&a.at));
        self.recent_logs.truncate(10);
    }

    pub fn toggle_speed_limit(&mut self) {
        if self.st.settings.speed_limit_active() {
            self.st.settings.speed_limit_paused = true;
        } else {
            if !self.st.settings.has_speed_limit_values() {
                self.st.settings.upload_limit_kb = DEFAULT_UPLOAD_LIMIT_KB;
                self.st.settings.download_limit_kb = DEFAULT_DOWNLOAD_LIMIT_KB;
            }
            self.st.settings.speed_limit_paused = false;
        }
        let (up, down) = self.st.settings.effective_speed_limits();
        crate::traffic::configure(up, down);
        self.save_tasks();
    }

    #[cfg(target_os = "linux")]
    pub fn tray_snapshot(&self) -> crate::tray::TraySnapshot {
        let mut tasks = Vec::with_capacity(self.st.tasks.len());
        let mut alert_count = 0usize;
        let mut running_tasks = 0usize;
        let mut syncing_tasks = 0usize;
        for task in &self.st.tasks {
            let displayed = self.manager.display_status(task.id, task.status);
            let action = self.task_action(task);
            let alert = matches!(
                displayed,
                Status::Failed
                    | Status::AccountError
                    | Status::SecurityCodeError
                    | Status::PartialSuccess
            ) || self.name_recovery.has_task_issues(task.id)
                || self.blocked_remote_deletes.contains_key(&task.id);
            let syncing = matches!(
                displayed,
                Status::Syncing | Status::Checking | Status::Connecting
            );
            let paused = matches!(displayed, Status::Paused | Status::Pausing);
            let running = !paused && !alert;
            if alert {
                alert_count += 1;
            }
            if syncing {
                syncing_tasks += 1;
            }
            if running {
                running_tasks += 1;
            }
            tasks.push(crate::tray::TrayTask {
                id: task.id,
                name: task.name.clone(),
                pc_path: std::path::PathBuf::from(&task.pc_path),
                running,
                syncing,
                paused,
                alert,
                can_pause: matches!(action, task_control::TaskAction::Pause),
                can_resume: matches!(
                    action,
                    task_control::TaskAction::Resume | task_control::TaskAction::Retry
                ),
                can_recheck: task.wants_running()
                    && !self.task_busy(task.id)
                    && self.manager.contains(task.id),
            });
        }
        let has_alert = alert_count > 0
            || self.name_recovery.has_issues()
            || !self.blocked_remote_deletes.is_empty();
        let (up, down) = crate::traffic::TrafficCounter::new().load();
        let (up_u, down_u) = (up.max(0) as u64, down.max(0) as u64);
        let active_rates = (up_u > 0 || down_u > 0).then(|| {
            format!(
                "↑ {} · ↓ {}",
                crate::traffic::speed_label(up_u),
                crate::traffic::speed_label(down_u),
            )
        });
        let places_hub = if self.places.enabled {
            self.places
                .paths
                .as_ref()
                .map(|paths| paths.hub.clone())
                .filter(|hub| hub.is_dir())
        } else {
            None
        };
        let recent = self
            .recent_logs
            .iter()
            .take(5)
            .map(|entry| {
                let icon = if !entry.ok
                    || SyncLogEvent::from_action(&entry.action) == Some(SyncLogEvent::Exception)
                {
                    "⚠"
                } else {
                    match entry.action.as_str() {
                        "dl" | "md" => "↓",
                        "up" => "↑",
                        "rename" | "renamed" | "move" | "moved" => "⇄",
                        "del" | "local-delete" => "×",
                        "free" => "☁",
                        _ => "•",
                    }
                };
                let base = entry
                    .file
                    .rsplit(['/', '\\'])
                    .next()
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&entry.file);
                let short_name = truncate_chars(base, 28);
                let time = fmt_hhmm(entry.at);
                let label = format!("{icon} {short_name} · {time}");
                let open_path = self.resolve_log_folder(entry);
                crate::tray::TrayRecentEntry { label, open_path }
            })
            .collect();
        crate::tray::TraySnapshot {
            lang: self.lang,
            minimal: self.st.settings.minimal_tray_icon,
            has_alert,
            alert_count,
            total_tasks: self.st.tasks.len(),
            running_tasks,
            syncing_tasks,
            active_rates,
            tooltip_rates: crate::traffic::rate_label(),
            tasks,
            places_hub,
            recent,
            speed_limit_active: self.st.settings.speed_limit_active(),
            upload_limit_kb: self.st.settings.upload_limit_kb,
            download_limit_kb: self.st.settings.download_limit_kb,
        }
    }

    #[cfg(target_os = "linux")]
    fn resolve_log_folder(&self, entry: &LogEntry) -> Option<std::path::PathBuf> {
        // H-13: the tray snapshot runs on the UI thread and must never stat
        // a FUSE mountpoint. The path is derived from published task state
        // alone; existence is checked by the background open, not here.
        let task = entry
            .task_id
            .and_then(|id| self.st.tasks.iter().find(|t| t.id == id))
            .or_else(|| self.st.tasks.iter().find(|t| t.name == entry.task))?;
        let root = std::path::PathBuf::from(&task.pc_path);
        if crate::sync::remote::valid_relative(&entry.file) {
            let full = root.join(&entry.file);
            if let Some(parent) = full.parent() {
                return Some(parent.to_path_buf());
            }
        }
        Some(root)
    }

    #[cfg(target_os = "linux")]
    pub fn handle_tray_background_action(&mut self, action: crate::tray::Action) {
        if self.shutting_down {
            return;
        }
        match action {
            crate::tray::Action::OpenFolder(path) => {
                // H-13: the UI thread never stats the mountpoint. The open
                // (and its directory existence checks) runs on a background
                // thread; only the toast returns to the UI loop.
                let task_root = self.st.tasks.iter().find(|t| {
                    std::path::Path::new(&t.pc_path) == path
                        || path.starts_with(&t.pc_path)
                }).map(|t| t.id);
                std::thread::spawn(move || {
                    let target = if path.is_dir() {
                        Some(path)
                    } else {
                        path.parent().filter(|p| p.is_dir()).map(std::path::Path::to_path_buf)
                    };
                    if let Some(dir) = target {
                        // Returning here validates the task and root identity:
                        // a mount that vanished in between just fails to open.
                        let _ = task_root;
                        if let Err(error) = files::open_directory(&dir) {
                            // The UI thread owns toasts; a background failure
                            // is logged for the sync log instead of blocking.
                            eprintln!("托盘打开文件夹失败: {error}");
                        }
                    }
                });
            }
            crate::tray::Action::PauseAll => {
                let ids: Vec<u32> = self
                    .st
                    .tasks
                    .iter()
                    .filter(|t| matches!(self.task_action(t), task_control::TaskAction::Pause))
                    .map(|t| t.id)
                    .collect();
                for id in ids {
                    self.pause_task(id);
                }
            }
            crate::tray::Action::ResumeAll => {
                let ids: Vec<u32> = self
                    .st
                    .tasks
                    .iter()
                    .filter(|t| {
                        matches!(
                            self.task_action(t),
                            task_control::TaskAction::Resume | task_control::TaskAction::Retry
                        )
                    })
                    .map(|t| t.id)
                    .collect();
                for id in ids {
                    self.activate_task(id);
                }
            }
            crate::tray::Action::RecheckAll => {
                let ids: Vec<u32> = self
                    .st
                    .tasks
                    .iter()
                    .filter(|t| {
                        t.wants_running() && !self.task_busy(t.id) && self.manager.contains(t.id)
                    })
                    .map(|t| t.id)
                    .collect();
                for id in ids {
                    self.recheck_task(id);
                }
            }
            crate::tray::Action::ToggleSpeedLimit => self.toggle_speed_limit(),
            _ => {}
        }
    }

    fn task_snapshot(&self) -> State {
        State {
            nas: self.st.nas.clone(), connected: self.st.connected, tasks: self.st.tasks.clone(),
            logs: Vec::new(), settings: self.st.settings.clone(),
        }
    }

    #[cfg(test)]
    pub(crate) fn pump_channels_for_test(&mut self) { self.pump_channels(); }

    fn pump_channels(&mut self) {
        let logs = self.manager.poll_logs();
        let mut changed = !logs.is_empty();
        if changed {
            self.log_page = 0;
            self.record_recent_logs(&logs);
            self.st.logs.extend(logs);
        }
        for event in self.manager.poll() {
            changed = true;
            self.accept_task_event(event);
        }
        let final_logs = self.manager.poll_logs();
        if !final_logs.is_empty() {
            changed = true;
            self.log_page = 0;
            self.record_recent_logs(&final_logs);
            self.st.logs.extend(final_logs);
        }
        if changed || std::time::Instant::now() >= self.next_log_cleanup {
            // H-18/M-17: an in-flight export keeps the records it is reading;
            // the retention trim is deferred for another window.
            if self.log_export.is_busy() {
                self.next_log_cleanup = std::time::Instant::now() + std::time::Duration::from_secs(60);
            } else {
                let had_pending = !self.st.logs.is_empty();
                if had_pending { self.log_index.invalidate(); }
                self.log_archive.prune(&mut self.st, crate::desktop_settings::now_ms());
                self.next_log_cleanup = std::time::Instant::now() + std::time::Duration::from_secs(60);
                if !self.shutting_down && (changed || had_pending || self.log_archive.needs_cleanup()) {
                    self.save_tasks();
                }
            }
        }

        if self.shutting_down { return; }
        if let Some(rx) = &self.login_rx {
            let outcome = match rx.try_recv() {
                Ok(out) => Some(out),
                Err(std::sync::mpsc::TryRecvError::Empty) => None,
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    self.login_rx = None;
                    self.report_login_error(self.t("connection.handshakeFailed"));
                    None
                }
            };
            if let Some(out) = outcome {
                self.login_rx = None;
                let updating = self.device.updating_account.is_some();
                if out.ok {
                    let Some(target) = out.target.as_ref() else {
                        self.report_login_error(self.t("connection.handshakeFailed"));
                        return;
                    };
                    let id = match self.remember_login(&out.form, target) {
                        Ok(id) => id,
                        Err(error) => { self.report_login_error(error); return; }
                    };
                    let auth = out.auth.unwrap_or_else(|| crate::sync::client::AccountAuth::new(target.clone(), &out.form));
                    auth.bind_account(id);
                    for task in self.st.tasks.iter().filter(|t| t.nas_id == id && self.manager.contains(t.id)) {
                        let _ = self.manager.send(task.id, crate::tasks::Command::Reauthorize(auth.clone()));
                    }
                    self.account_auth.insert(id, auth);
                    if self.new_task {
                        self.select_wizard_account(Some(id));
                        self.wizard.step = wizard::Step::Rules;
                        self.wizard.error.clear();
                    }
                    self.st.connected = true;
                    self.st.nas.address = target.host.clone();
                    self.st.nas.username = out.form.username.clone();
                    self.st.nas.port = target.port;
                    self.st.nas.https = target.https;
                    self.device = Default::default();
                    self.st.nas.conn_type = match out.form.conn_type {
                        ConnType::Lan => "LAN",
                        ConnType::Proxy => "RELAY",
                        ConnType::P2P => "P2P",
                    }
                    .to_string();
                    self.form = out.form.clone();
                    let pending: Vec<_> = self.st.tasks.iter().filter(|t| t.nas_id == id && t.wants_running() && !self.manager.contains(t.id)).map(|t| t.id).collect();
                    for id in pending { self.run_real_scan(id); }
                    self.save_tasks();
                    let msg = self.t(if updating { "connection.updateSuccess" } else { "login.connectedToNas" });
                    self.toast(msg);
                } else {
                    let key = out.message.clone();
                    // The message is either an i18n key or raw detail.
                    let shown = if key.contains('.') && !key.contains(' ') {
                        self.t(&key)
                    } else {
                        key
                    };
                    self.report_login_error(shown);
                }
            }
        }
    }

    fn toast(&mut self, msg: impl Into<String>) {
        self.toast = Some((msg.into(), self.frames as i64));
    }

    pub fn background_update(&mut self) {
        // A switch pressed in the previous frame is applied only now, so the
        // label already shows what the user asked for.
        self.flush_places_toggle();
        self.poll_places();
        self.poll_cache_cleanup();
        self.poll_update_check();
        self.poll_log_export();
        self.poll_name_policy_result();
        self.pump_channels();
        self.poll_name_recovery();
        if self.shutting_down { return; }
        self.retry_failed_tasks();
        if self.restore_tasks {
            self.restore_tasks = false;
            if !self.accounts.is_empty() {
                for task in &mut self.st.tasks {
                    if task.wants_running() && !self.accounts.iter().any(|a| a.id == task.nas_id && a.form.can_start_task()) {
                        task.status = Status::AccountError;
                    }
                }
                let ids: Vec<_> = self.st.tasks.iter().filter(|t| t.wants_running() && self.accounts.iter().any(|a| a.id == t.nas_id && a.form.can_start_task())).map(|t| t.id).collect();
                for id in ids {
                    self.startup_tasks.insert(id, Status::Connecting);
                    self.run_real_scan(id);
                    if let Some(task) = self.st.tasks.iter().find(|task| task.id == id) {
                        self.startup_tasks.insert(id, task.status);
                    }
                }
            }
        }

        if self.want_scan {
            self.want_scan = false;
            if let Some(id) = self.st.tasks.first().map(|t| t.id) {
                if self.manager.contains(id) { self.recheck_task(id); } else { self.run_real_scan(id); }
            }
        }

    }

    fn draw_toast(&mut self, ctx: &egui::Context, p: &Palette) {
        let Some((msg, at)) = self.toast.clone() else {
            return;
        };
        if self.frames as i64 - at > 180 {
            self.toast = None;
            return;
        }
        egui::Area::new(egui::Id::new("toast"))
            .order(egui::Order::Tooltip)
            .anchor(egui::Align2::CENTER_BOTTOM, vec2(0.0, -36.0))
            .show(ctx, |ui| {
                egui::Frame::none()
                    .fill(p.card)
                    .stroke(Stroke::new(1.0_f32, p.accent_text))
                    .rounding(egui::Rounding::same(10.0))
                    .shadow(egui::epaint::Shadow {
                        offset: vec2(0.0, 6.0),
                        blur: 18.0,
                        spread: 0.0,
                        color: egui::Color32::from_black_alpha(if p.dark { 130 } else { 36 }),
                    })
                    .inner_margin(egui::Margin::symmetric(16.0, 10.0))
                    .show(ui, |ui| {
                        ui.set_max_width((ctx.screen_rect().width() - 80.0).clamp(180.0, 560.0));
                        ui.horizontal(|ui| {
                            let (dot, _) = ui.allocate_exact_size(vec2(8.0, 8.0), egui::Sense::hover());
                            ui.painter().circle_filled(dot.center(), 4.0, p.accent_text);
                            ui.label(RichText::new(msg).size(12.5).color(p.text));
                        });
                    });
            });
    }


    pub fn start_login(&mut self) {
        self.login_rx = Some(session::connect_async(
            self.session.clone(),
            self.form.clone(),
        ));
    }

    /// 自检入口：对第一个任务做一次真实扫描。
    pub fn scan_first_task(&mut self) {
        // 自检时直接切到任务页，否则首启动会停在连接页，看不到扫描结果。
        self.tab = Tab::Tasks;
        self.want_scan = true;
    }

    pub fn begin_shutdown(&mut self) {
        if self.shutting_down { return; }
        self.shutdown_statuses = self.st.tasks.iter()
            .filter(|task| self.manager.contains(task.id))
            .map(|task| (task.id, task.status))
            .collect();
        self.shutting_down = true;
        self.file_windows.clear();
        self.restore_tasks = false;
        self.want_scan = false;
        self.manager.request_stop_all();
    }

    pub fn shutdown_io_pending(&self) -> bool {
        self.name_experiment_rx.is_some()
            || self.name_recovery.is_working()
            || self.log_export.is_busy()
            || self.places_io_pending()
            || self.cache_cleanup.receiver.is_some()
    }

    pub fn save_for_shutdown(&mut self) -> Result<(), String> {
        let mut state = self.task_snapshot();
        for task in &mut state.tasks {
            if let Some(status) = self.shutdown_statuses.get(&task.id) {
                task.status = if *status == Status::Pausing { Status::Paused } else { *status };
            }
        }
        let result = self.log_archive.save(&session::state_path("tasks.json"), &mut self.st, state);
        if result.is_ok() {
            self.places_saved();
        }
        result
    }

    pub(super) fn draw_startup_tasks_banner(&mut self, ui: &mut egui::Ui, p: &Palette) {
        if self.startup_tasks.is_empty() {
            return;
        }
        let mut rows = Vec::new();
        let mut pending_fraction = 0.0_f32;
        for (id, status) in &self.startup_tasks {
            let Some(activity) = self.manager.activity(*id) else {
                continue;
            };
            if activity.phase != crate::task_activity::WorkerPhase::Starting {
                continue;
            }
            let (done, total) = activity.steps();
            if total > 0 {
                pending_fraction += (done as f32 / total as f32).clamp(0.0, 1.0);
            }
            if let Some(task) = self.st.tasks.iter().find(|task| task.id == *id) {
                let step = if activity.step.is_empty() {
                    self.t(status.label_key())
                } else {
                    self.t(activity.step)
                };
                rows.push((task.name.clone(), step));
            }
        }
        if rows.is_empty() {
            self.startup_tasks.clear();
            return;
        }
        ui.ctx()
            .request_repaint_after(std::time::Duration::from_millis(120));
        // On the Tasks page with a single restoring task, the task card itself
        // already displays the detailed step progress; avoid showing a duplicate banner.
        let total = self.startup_tasks.len();
        if self.tab == Tab::Tasks && total <= 1 {
            return;
        }
        let done_tasks = total.saturating_sub(rows.len());
        let fraction = ((done_tasks as f32 + pending_fraction) / total.max(1) as f32)
            .clamp(0.06, 1.0);
        let summary = if rows.len() == 1 {
            format!("· {} · {}", rows[0].0, rows[0].1)
        } else {
            format!("· {} · {} (+{})", rows[0].0, rows[0].1, rows.len() - 1)
        };
        egui::Frame::none()
            .fill(p.panel)
            .stroke(Stroke::new(1.0_f32, p.border))
            .rounding(egui::Rounding::same(10.0))
            .inner_margin(egui::Margin::symmetric(14.0, 10.0))
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 6.0;
                ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = 8.0;
                    ui.add(egui::Spinner::new().size(13.0));
                    ui.label(
                        RichText::new(self.t("lifecycle.restoring"))
                            .size(12.5)
                            .strong()
                            .color(p.text),
                    );
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.label(
                            RichText::new(format!("{done_tasks} / {total}"))
                                .monospace()
                                .size(11.5)
                                .color(p.text_dim),
                        );
                        let avail = ui.available_width().max(40.0);
                        ui.allocate_ui_with_layout(
                            vec2(avail, 18.0),
                            Layout::left_to_right(Align::Center),
                            |ui| {
                                ui.set_max_width(avail);
                                ui.add(
                                    egui::Label::new(
                                        RichText::new(&summary)
                                            .size(12.0)
                                            .color(p.text_secondary),
                                    )
                                    .truncate(),
                                )
                                .on_hover_text(&summary);
                            },
                        );
                    });
                });
                ui.scope(|ui| {
                    ui.visuals_mut().extreme_bg_color = p.border_subtle;
                    ui.add(
                        egui::ProgressBar::new(fraction)
                            .desired_width(ui.available_width())
                            .desired_height(4.0)
                            .rounding(egui::Rounding::same(2.0))
                            .fill(p.accent),
                    );
                });
            });
        ui.add_space(10.0);
    }

    fn task_detail(&mut self, ui: &mut egui::Ui, t: &Task, p: &Palette) {
        let id = t.id;

        let progress_eligible = transfer_progress::task_is_active(t.status)
            && self.manager.progress_active(id)
            && !self.deleting.contains(&id)
            && !self.restarting.contains(&id);
        if self.transfer_progress
            .show(ui, id, progress_eligible, self.lang, p, || self.manager.transfers(id))
            .is_some()
        {
            ui.add_space(8.0);
        }

        if let Some((sid, report)) = &self.scan {
            if *sid == id {
                egui::Frame::none()
                    .fill(p.card)
                    .stroke(Stroke::new(1.0_f32, p.border_subtle))
                    .rounding(egui::Rounding::same(8.0))
                    .inner_margin(egui::Margin::symmetric(12.0, 9.0))
                    .show(ui, |ui| {
                        ui.set_width(ui.available_width());
                        ui.label(
                            RichText::new(i18n::tf(
                                self.lang,
                                "ui.report",
                                &[
                                    ("up", &report.uploaded.to_string()),
                                    ("down", &report.downloaded.to_string()),
                                    ("deleted", &report.deleted.to_string()),
                                    ("conflicts", &report.conflicts.to_string()),
                                    ("failed", &report.failed.to_string()),
                                    ("size", &human_bytes(report.wire_bytes)),
                                    ("saved", &human_bytes(report.delta_saved_bytes)),
                                ],
                            ))
                            .size(12.0)
                            .color(p.text_secondary),
                        );
                        if report.retained_dirs > 0 {
                            ui.label(
                                RichText::new(i18n::tf(
                                    self.lang,
                                    "ui.retainedDirs",
                                    &[("count", &report.retained_dirs.to_string())],
                                ))
                                .size(11.5)
                                .color(p.text_dim),
                            );
                        }
                        for error in report.errors.iter().take(5) {
                            ui.label(RichText::new(error).size(11.5).color(p.warn));
                        }
                    });
                ui.add_space(8.0);
            }
        }

        self.draw_task_name_recovery(ui, t, p);
        self.draw_blocked_remote_deletes(ui, t, p);

        if t.open_cloud {
            if let Some(usage) = self.cache_usage.get(&id) {
                ui.label(
                    RichText::new(i18n::tf(
                        self.lang,
                        "cache.usage",
                        &[
                            ("clean", &human_bytes(usage.clean)),
                            ("protected", &human_bytes(usage.protected)),
                            ("backup", &human_bytes(usage.backups)),
                            ("recovery", &human_bytes(usage.recovery)),
                        ],
                    ))
                    .size(11.5)
                    .color(p.text_dim),
                );
            }
        }

        // Row 1: Primary action buttons + isolated danger delete confirmation
        let narrow_actions = ui.available_width() < 540.;
        let confirming = self.confirming_delete == Some(id);
        ui.horizontal_wrapped(|ui| {
            ui.spacing_mut().item_spacing.x = 8.0;
            let action = self.task_action(t);
            if ui
                .add_enabled_ui(action.enabled(), |ui| {
                    primary_button(ui, p, self.t(action.key()), vec2(0.0, 30.0))
                })
                .inner
                .clicked()
            {
                self.activate_task(id);
            }
            let ready = self.can_recheck(id);
            if ready {
                let key = if matches!(t.status, Status::Failed | Status::PartialSuccess) {
                    "task.retrySync"
                } else {
                    "task.recheck"
                };
                if secondary_button(ui, p, self.t(key), vec2(0.0, 30.0)).clicked() {
                    self.recheck_task(id);
                }
            } else if t.wants_running() && !self.manager.contains(id) && !self.task_busy(id) {
                if secondary_button(ui, p, self.t("task.pause"), vec2(0.0, 30.0)).clicked() {
                    self.pause_task(id);
                }
            }
            if secondary_button(ui, p, self.t("task.settings"), vec2(0., 30.)).clicked() {
                self.confirming_delete = None;
                self.begin_edit(id);
                return;
            }
            if !t.pc_path.is_empty()
                && secondary_button(ui, p, self.t("task.openLocalFolder"), vec2(0.0, 30.0))
                    .on_hover_text(&t.pc_path)
                    .clicked()
            {
                let path = std::path::PathBuf::from(&t.pc_path);
                let opened = std::fs::metadata(&path).is_ok_and(|m| m.is_dir())
                    && (std::process::Command::new("xdg-open")
                        .arg(&path)
                        .stdin(std::process::Stdio::null())
                        .stdout(std::process::Stdio::null())
                        .stderr(std::process::Stdio::null())
                        .spawn()
                        .is_ok());
                if !opened {
                    self.toast(self.t("ui.openFolderFailed"));
                }
            }

            if !narrow_actions && !confirming {
                self.draw_task_delete(ui, id, p);
            }
        });

        if confirming {
            self.draw_task_delete_banner(ui, t, p);
        } else if narrow_actions {
            ui.horizontal(|ui| {
                self.draw_task_delete(ui, id, p);
            });
        }

        let f = &t.filter;
        ui.horizontal_wrapped(|ui| {
            ui.spacing_mut().item_spacing.x = 10.0;
            ui.label(
                RichText::new(self.t("settings.filterRules"))
                    .size(11.5)
                    .strong()
                    .color(p.text_secondary),
            );
            if f.ignore_dotfiles {
                pill(ui, &self.t("filter.excludeHiddenFiles"), p.text_secondary, p.panel);
            }
            let extensions = if f.enable_ignore_ext {
                f.extensions().join(", ")
            } else {
                ALWAYS_FILTERED.join(", ")
            };
            ui.label(
                RichText::new(format!("{} · {extensions}", self.t("filter.excludeFileTypes")))
                    .size(11.5)
                    .color(p.text_dim),
            );
            for (key, enabled, bytes) in [
                ("filter.excludeSmallerThan", f.enable_size_lower, f.size_lower_bound),
                ("filter.excludeLargerThan", f.enable_size_upper, f.size_upper_bound),
            ] {
                if enabled {
                    ui.label(
                        RichText::new(format!("{} {}", self.t(key), human_bytes(bytes)))
                            .size(11.5)
                            .color(p.text_dim),
                    );
                }
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let collapse = ui
                    .add(
                        egui::Button::new(
                            RichText::new(format!("{} ▲", self.t("action.hideDetails")))
                                .size(11.5)
                                .color(p.text_dim),
                        )
                        .frame(false),
                    )
                    .on_hover_cursor(egui::CursorIcon::PointingHand);
                if collapse.clicked() {
                    self.selected = None;
                }
            });
        });
    }

    // --------------------------------------------------------------- settings
    fn settings_page(&mut self, ui: &mut egui::Ui, p: &Palette) {
        let previous = self.st.settings.clone();
        page_header(
            ui,
            p,
            &self.t("nav.settings"),
            Some(&self.t("app.tagline")),
            |ui| {
                pill(ui, &format!("v{} · Linux", crate::updates::VERSION), p.accent_text, p.accent_soft);
            },
        );

        let max_w = ui.available_width().min(740.0);
        ui.allocate_ui(vec2(max_w, 0.0), |ui| {
            ui.set_width(max_w);
            ui.spacing_mut().item_spacing.y = 12.0;

            // Keep active name recovery issues visible at the top when present.
            self.draw_name_recovery_link(ui, p);

            // Card 1: General & Updates
            card_frame(p).show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 10.0;
                ui.label(
                    RichText::new(self.t("ui.general"))
                        .size(14.5)
                        .strong()
                        .color(p.text),
                );
                let auto_title = self.t("settings.autoStart");
                let auto_start = self.st.settings.auto_start;
                let mut auto_toggled = false;
                setting_row(ui, p, &auto_title, None, |ui| {
                    auto_toggled = ui
                        .push_id("autostart-switch", |ui| {
                            toggle_switch(ui, p, auto_start, &auto_title, None)
                        })
                        .inner
                        .clicked();
                });
                if auto_toggled {
                    self.st.settings.auto_start = !auto_start;
                    if let Err(error) =
                        crate::desktop_settings::set_autostart(self.st.settings.auto_start)
                    {
                        self.st.settings.auto_start =
                            crate::desktop_settings::autostart_enabled();
                        self.toast(error);
                    }
                }
                draw_divider(ui, p);
                self.draw_update_settings(ui, p);
                draw_divider(ui, p);
                let network_title = self.t("settings.rejectNetworkSyncRoots");
                let network_description = self.t("settings.rejectNetworkSyncRootsDesc");
                let network_enabled = self.st.settings.reject_network_sync_roots;
                let mut network_toggled = false;
                setting_row_with_tip(ui, p, &network_title, None, Some(&network_description), |ui| {
                    network_toggled = ui.push_id("reject-network-sync-roots-switch", |ui| {
                        toggle_switch(ui, p, network_enabled, &network_title, None)
                    }).inner.clicked();
                });
                if network_toggled {
                    self.st.settings.reject_network_sync_roots = !network_enabled;
                    if let Err(error) = self.write_tasks() {
                        self.st.settings.reject_network_sync_roots = network_enabled;
                        self.toast(error);
                    }
                }
            });

            // Card 2: Appearance & Display
            card_frame(p).show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 10.0;
                ui.label(
                    RichText::new(self.t("settings.appearance"))
                        .size(14.5)
                        .strong()
                        .color(p.text),
                );
                let theme_title = self.t("settings.theme");
                let theme_desc = self.t("settings.themeDesc");
                let narrow_theme = ui.available_width() < 460.0;
                setting_row(
                    ui,
                    p,
                    &theme_title,
                    if narrow_theme { None } else { Some(&theme_desc) },
                    |ui| {
                        egui::Frame::none()
                            .fill(p.panel)
                            .stroke(Stroke::new(1.0_f32, p.border))
                            .rounding(egui::Rounding::same(8.0))
                            .inner_margin(egui::Margin::same(3.0))
                            .show(ui, |ui| {
                                ui.horizontal(|ui| {
                                    ui.spacing_mut().item_spacing.x = 3.0;
                                    // Parent row is right_to_left, so emit in reverse to display System | Light | Dark left-to-right cleanly hugged.
                                    for mode in ThemeMode::all().into_iter().rev() {
                                        let active = self.st.settings.theme == mode;
                                        let label = self.t(mode.label_key());
                                        let btn = egui::Button::new(
                                            RichText::new(label)
                                                .size(12.5)
                                                .color(if active { p.on_accent } else { p.text }),
                                        )
                                        .fill(if active {
                                            p.accent
                                        } else {
                                            egui::Color32::TRANSPARENT
                                        })
                                        .stroke(Stroke::NONE)
                                        .rounding(6.0)
                                        .min_size(vec2(64.0, 26.0));
                                        if ui
                                            .add(btn)
                                            .on_hover_cursor(egui::CursorIcon::PointingHand)
                                            .clicked()
                                        {
                                            self.st.settings.theme = mode;
                                        }
                                    }
                                });
                            });
                    },
                );
                if narrow_theme {
                    ui.label(RichText::new(&theme_desc).size(11.5).color(p.text_dim));
                }
                draw_divider(ui, p);
                let lang_title = self.t("settings.language");
                let current = self.lang;
                let mut chosen = current;
                setting_row(ui, p, &lang_title, None, |ui| {
                    egui::ComboBox::from_id_salt("lang")
                        .width(150.0)
                        .selected_text(current.native_name())
                        .show_ui(ui, |ui| {
                            for l in Lang::all() {
                                if ui
                                    .selectable_label(l == current, l.native_name())
                                    .clicked()
                                {
                                    chosen = l;
                                }
                            }
                        });
                });
                if chosen != current {
                    self.set_lang(chosen);
                }
                draw_divider(ui, p);
                let tray_title = self.t("trayMinimal.title");
                let tray_short = self.t("trayMinimal.shortDesc");
                let tray_full = self.t("trayMinimal.description");
                let minimal = self.st.settings.minimal_tray_icon;
                let blocked = self.name_experiment.is_confirming();
                let mut tray_toggled = false;
                setting_row_with_tip(ui, p, &tray_title, Some(&tray_short), Some(&tray_full), |ui| {
                    tray_toggled = ui
                        .push_id("tray-minimal-switch", |ui| {
                            ui.add_enabled_ui(!blocked && !self.shutting_down, |ui| {
                                toggle_switch(ui, p, minimal, &tray_title, None)
                            })
                            .inner
                        })
                        .inner
                        .clicked();
                });
                if tray_toggled {
                    let old = self.st.settings.minimal_tray_icon;
                    self.st.settings.minimal_tray_icon = !old;
                    if let Err(error) = self.write_tasks() {
                        self.st.settings.minimal_tray_icon = old;
                        self.toast(error);
                    }
                }
            });

            // Card 3: Global Speed Limit
            card_frame(p).show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 10.0;
                let limit_title = self.t("settings.speedLimitEnable");
                let limit_on = self.st.settings.speed_limit_active();
                let mut limit_toggled = false;
                ui.horizontal(|ui| {
                    ui.vertical(|ui| {
                        ui.spacing_mut().item_spacing.y = 2.0;
                        ui.label(
                            RichText::new(self.t("settings.globalSpeedLimit"))
                                .size(14.5)
                                .strong()
                                .color(p.text),
                        );
                        ui.label(
                            RichText::new(self.t("ui.speedLimitHint"))
                                .size(11.5)
                                .color(p.text_dim),
                        );
                    });
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        limit_toggled = ui
                            .push_id("speed-limit-switch", |ui| {
                                toggle_switch(ui, p, limit_on, &limit_title, None)
                            })
                            .inner
                            .clicked();
                        ui.label(RichText::new(&limit_title).size(12.0).color(p.text_dim));
                    });
                });
                if limit_toggled {
                    if limit_on {
                        self.st.settings.speed_limit_paused = true;
                    } else {
                        if !self.st.settings.has_speed_limit_values() {
                            self.st.settings.upload_limit_kb = DEFAULT_UPLOAD_LIMIT_KB;
                            self.st.settings.download_limit_kb = DEFAULT_DOWNLOAD_LIMIT_KB;
                        }
                        self.st.settings.speed_limit_paused = false;
                    }
                }
                let up_title = self.t("settings.maxUploadSpeed");
                let unlimited = self.t("common.unlimited");
                setting_row(ui, p, &up_title, None, |ui| {
                    ui.add_sized(
                        vec2(126.0, 28.0),
                        egui::DragValue::new(&mut self.st.settings.upload_limit_kb)
                            .range(0..=1_000_000)
                            .suffix(" KB/s"),
                    );
                    if self.st.settings.upload_limit_kb == 0 {
                        ui.label(RichText::new(&unlimited).size(11.5).color(p.text_dim));
                    }
                });
                draw_divider(ui, p);
                let down_title = self.t("settings.maxDownloadSpeed");
                setting_row(ui, p, &down_title, None, |ui| {
                    ui.add_sized(
                        vec2(126.0, 28.0),
                        egui::DragValue::new(&mut self.st.settings.download_limit_kb)
                            .range(0..=1_000_000)
                            .suffix(" KB/s"),
                    );
                    if self.st.settings.download_limit_kb == 0 {
                        ui.label(RichText::new(&unlimited).size(11.5).color(p.text_dim));
                    }
                });
            });

            // Card 4: Log Cleanup & Diagnostics
            card_frame(p).show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 10.0;
                ui.label(
                    RichText::new(self.t("settings.logCleanupRules"))
                        .size(14.5)
                        .strong()
                        .color(p.text),
                );
                let time_title = self.t("settings.logRetentionTime");
                let days_suffix = self.t("settings.daysSuffix");
                setting_row(ui, p, &time_title, None, |ui| {
                    ui.add_sized(
                        vec2(126.0, 28.0),
                        egui::DragValue::new(&mut self.st.settings.log_retention_days)
                            .range(1..=3650)
                            .suffix(days_suffix),
                    );
                });
                draw_divider(ui, p);
                let count_title = self.t("settings.logRetentionCount");
                let entries_suffix = self.t("settings.entriesSuffix");
                setting_row(ui, p, &count_title, None, |ui| {
                    ui.add_sized(
                        vec2(126.0, 28.0),
                        egui::DragValue::new(&mut self.st.settings.log_retention_count)
                            .range(100..=1_000_000)
                            .suffix(entries_suffix),
                    );
                });
                draw_divider(ui, p);
                ui.horizontal_wrapped(|ui| {
                    ui.spacing_mut().item_spacing.x = 8.0;
                    if ui
                        .add_enabled_ui(!self.log_export.is_busy(), |ui| {
                            secondary_button(ui, p, self.t("settings.exportLogs"), vec2(0.0, 30.0))
                        })
                        .inner
                        .on_hover_cursor(egui::CursorIcon::PointingHand)
                        .clicked()
                    {
                        self.open_log_export(crate::desktop_settings::ExportKind::Logs);
                    }
                    if ui
                        .add_enabled_ui(!self.log_export.is_busy(), |ui| {
                            secondary_button(
                                ui,
                                p,
                                self.t("settings.exportDiagnostics"),
                                vec2(0.0, 30.0),
                            )
                        })
                        .inner
                        .on_hover_cursor(egui::CursorIcon::PointingHand)
                        .clicked()
                    {
                        self.open_log_export(crate::desktop_settings::ExportKind::Diagnostics);
                    }
                    if self.log_export.is_busy() {
                        ui.add(egui::Spinner::new().size(14.));
                        ui.label(self.t("logExport.inProgress"));
                    }
                    if !self.confirming_clear_logs {
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            if ui
                                .add_enabled_ui(self.log_archive.unavailable.is_none() && !self.log_export.is_busy(), |ui| {
                                    danger_button(ui, p, self.t("common.clearAll"), false, vec2(0.0, 30.0))
                                })
                                .inner
                                .on_disabled_hover_text(self.t("log.archiveUnavailable"))
                                .clicked()
                            {
                                self.confirming_clear_logs = true;
                            }
                        });
                    }
                });
                if self.confirming_clear_logs {
                    panel_frame(p).show(ui, |ui| {
                        ui.set_width(ui.available_width());
                        ui.horizontal_wrapped(|ui| {
                            ui.label(
                                RichText::new(self.t("confirm.clearAllLogs"))
                                    .size(12.0)
                                    .color(p.text_secondary),
                            );
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                if ui
                                    .add_enabled_ui(self.log_archive.unavailable.is_none(), |ui| {
                                        danger_button(
                                            ui,
                                            p,
                                            self.t("ui.confirmClearLogs"),
                                            true,
                                            vec2(0.0, 28.0),
                                        )
                                    })
                                    .inner
                                    .clicked()
                                {
                                    self.confirming_clear_logs = false;
                                    match self.clear_logs() {
                                        Ok(()) => self.toast(self.t("ui.logsCleared")),
                                        Err(error) => self.toast(error),
                                    }
                                }
                                if secondary_button(ui, p, self.t("common.cancel"), vec2(0.0, 28.0))
                                    .clicked()
                                {
                                    self.confirming_clear_logs = false;
                                }
                            });
                        });
                    });
                }
            });

            // Card 5: Cache Storage (maintenance, placed after log rules)
            self.draw_cache_cleanup(ui, p);

            // Card 6: Connected Devices
            let mut open_connect = false;
            let mut edit_account = None;
            card_frame(p).show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 10.0;
                ui.horizontal(|ui| {
                    ui.vertical(|ui| {
                        ui.spacing_mut().item_spacing.y = 2.0;
                        ui.label(
                            RichText::new(self.t("ui.connectedDevices"))
                                .size(14.5)
                                .strong()
                                .color(p.text),
                        );
                        let on = self.st.tasks.iter().filter(|t| t.open_cloud).count();
                        let on_demand_desc = i18n::tf(
                            self.lang,
                            "ui.usingOnDemand",
                            &[
                                ("count", &on.to_string()),
                                ("tasks", &self.st.tasks.len().to_string()),
                            ],
                        );
                        ui.label(RichText::new(on_demand_desc).size(11.5).color(p.text_dim));
                    });
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if ui
                            .add_enabled_ui(!self.shutting_down, |ui| {
                                secondary_button(ui, p, self.t("nav.connect"), vec2(0.0, 28.0))
                            })
                            .inner
                            .on_hover_cursor(egui::CursorIcon::PointingHand)
                            .clicked()
                        {
                            open_connect = true;
                        }
                    });
                });
                for account in &self.accounts {
                    draw_divider(ui, p);
                    let kind = match account.form.conn_type {
                        ConnType::Lan => "connection.lan",
                        ConnType::Proxy => "connection.relay",
                        ConnType::P2P => "connection.p2p",
                    };
                    let conn = self.t(kind);
                    let authority = account.target.authority();
                    let username = account.form.username.clone();
                    let acc_id = account.id;
                    ui.horizontal(|ui| {
                        ui.spacing_mut().item_spacing.x = 8.0;
                        let (av, _) = ui.allocate_exact_size(vec2(24.0, 24.0), egui::Sense::hover());
                        paint_account_avatar(ui.painter(), av.center(), &username, 11.5, p.avatar_bg);
                        ui.label(RichText::new(&username).size(13.5).strong().color(p.text));
                        pill(ui, &conn, p.accent_text, p.accent_soft);
                        ui.label(RichText::new(&authority).monospace().size(12.0).color(p.text_dim));
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            if ui
                                .add_enabled_ui(!self.shutting_down, |ui| {
                                    secondary_button(
                                        ui,
                                        p,
                                        self.t("connection.update"),
                                        vec2(0.0, 26.0),
                                    )
                                })
                                .inner
                                .on_hover_cursor(egui::CursorIcon::PointingHand)
                                .clicked()
                            {
                                edit_account = Some(acc_id);
                            }
                        });
                    });
                }
            });
            if open_connect {
                self.begin_device();
            } else if let Some(acc_id) = edit_account {
                self.begin_connection_update(acc_id);
            }

            // Card 7: Experimental features (placed last, one compact row per feature)
            let mut name_action = None;
            let mut places_action = None;
            card_frame(p).show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 10.0;
                ui.horizontal_wrapped(|ui| {
                    ui.label(
                        RichText::new(self.t("nameExperiment.card"))
                            .size(14.5)
                            .strong()
                            .color(p.text),
                    );
                    pill(ui, &self.t("places.badge"), p.accent_text, p.accent_soft);
                });
                name_action = name_experiment::draw_name_experiment_settings(
                    ui,
                    p,
                    &mut self.name_experiment,
                );
                let blocked = self.name_experiment.is_confirming();
                places_action =
                    places::draw_places_settings(ui, p, self.lang, &self.places, blocked);
            });
            if let Some(action) = name_action {
                self.process_name_setting_action(ui.ctx(), action);
            }
            match places_action {
                Some(places::PlacesSettingAction::Toggle) => self.toggle_places(),
                Some(places::PlacesSettingAction::Retry) => self.retry_places(),
                None => {}
            }
        });

        if self.st.settings != previous {
            if (self.st.settings.upload_limit_kb != previous.upload_limit_kb
                || self.st.settings.download_limit_kb != previous.download_limit_kb)
                && self.st.settings.has_speed_limit_values()
            {
                self.st.settings.speed_limit_paused = false;
            }
            let (up_limit, down_limit) = self.st.settings.effective_speed_limits();
            crate::traffic::configure(up_limit, down_limit);
            self.log_archive.prune(&mut self.st, crate::desktop_settings::now_ms());
            self.log_index.invalidate();
            self.save_tasks();
        }
    }
}

fn collect_recent_logs(logs: &[LogEntry]) -> Vec<LogEntry> {
    let mut recent: Vec<LogEntry> = logs
        .iter()
        .filter(|e| !e.file.trim().is_empty())
        .cloned()
        .collect();
    recent.sort_by(|a, b| b.at.cmp(&a.at));
    recent.truncate(10);
    recent
}

#[cfg(target_os = "linux")]
fn truncate_chars(text: &str, max_chars: usize) -> String {
    let count = text.chars().count();
    if count <= max_chars {
        return text.to_string();
    }
    let prefix: String = text.chars().take(max_chars.saturating_sub(1)).collect();
    format!("{prefix}…")
}

#[cfg(target_os = "linux")]
fn fmt_hhmm(ms: i64) -> String {
    let secs = (ms / 1000).max(0) as libc::time_t;
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    if unsafe { !libc::localtime_r(&secs, &mut tm).is_null() } {
        return format!("{:02}:{:02}", tm.tm_hour, tm.tm_min);
    }
    let adjusted = (secs as u64) % 86_400;
    format!("{:02}:{:02}", adjusted / 3600, (adjusted % 3600) / 60)
}

fn fmt_time(ms: i64) -> String {
    let secs = (ms / 1000).max(0) as libc::time_t;
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let ok = unsafe { !libc::localtime_r(&secs, &mut tm).is_null() };
    if ok {
        return format!(
            "{:02}-{:02} {:02}:{:02}:{:02}",
            tm.tm_mon + 1,
            tm.tm_mday,
            tm.tm_hour,
            tm.tm_min,
            tm.tm_sec
        );
    }
    let adjusted = (secs as u64) % 86_400;
    format!(
        "{:02}:{:02}:{:02}",
        adjusted / 3600,
        (adjusted % 3600) / 60,
        adjusted % 60
    )
}

#[cfg(test)]
pub(crate) fn account_folder_requests_for_test(
    app: &mut App,
    account: Account,
) -> Vec<std::sync::mpsc::Receiver<folders::Listing>> {
    app.wizard.account = Some(account.id);
    app.account_auth.insert(account.id, crate::sync::client::AccountAuth::for_account(&account));
    app.accounts.push(account);
    (0..2).map(|_| app.folder_listing(false, String::new())).collect()
}
