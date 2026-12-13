mod device;
mod edit;
mod folders;
mod home;
mod logs;
mod log_export;
mod name_experiment;
mod name_recovery;
mod transfer_progress;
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
    secondary_button, setting_row, Palette,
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

pub struct App {
    pub st: State,
    name_recovery: name_recovery::NameRecoveryUi,
    name_experiment: name_experiment::NameExperimentUiState,
    name_experiment_rx: Option<std::sync::mpsc::Receiver<name_experiment::NamePolicyUpdate>>,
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
    /// Paused tasks whose worker is exiting so edited settings can apply.
    pub restarting: std::collections::HashSet<u32>,
    pub log_filter_event: Option<String>,
    pub log_filter_status: Option<LogStatus>,
    pub log_filter_task: String,
    pub log_page: usize,
    pub removing_account: Option<u32>,
    pub confirming_delete: Option<u32>,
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
        let saved_state = std::fs::read(session::state_path("tasks.json")).ok().and_then(|b| serde_json::from_slice::<State>(&b).ok());
        let saved_nas = saved_state.as_ref().map(|s| s.nas.clone());
        let mut st = saved_state.unwrap_or_default();
        for task in &mut st.tasks {
            task.run_intent = Some(if task.wants_running() { RunIntent::Running } else { RunIntent::Paused });
            if task.status == Status::Pausing { task.status = Status::Paused; }
        }
        st.connected = false;
        st.settings.auto_start = crate::desktop_settings::autostart_enabled();
        crate::traffic::configure(st.settings.upload_limit_kb, st.settings.download_limit_kb);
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
            restarting: std::collections::HashSet::new(),
            log_filter_event: None,
            log_filter_status: None,
            log_filter_task: String::new(),
            log_page: 0,
            removing_account: None,
            confirming_delete: None,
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
        let id = if let Some(existing) = accounts.iter_mut().find(|a| a.matches(form, target)) {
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

    fn save_tasks(&self) {
        if let Err(error) = self.write_tasks() {
            eprintln!("保存任务失败：{error}");
        }
    }

    fn write_tasks(&self) -> Result<(), String> {
        let data = serde_json::to_vec_pretty(&self.st).map_err(|error| error.to_string())?;
        crate::sync::runner::atomic_write(&session::state_path("tasks.json"), &data)
    }

    fn pump_channels(&mut self) {
        let logs = self.manager.poll_logs();
        let mut changed = !logs.is_empty();
        if changed {
            self.log_page = 0;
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
            self.st.logs.extend(final_logs);
        }
        if changed || std::time::Instant::now() >= self.next_log_cleanup {
            let previous = self.st.logs.len();
            crate::desktop_settings::prune(&mut self.st.logs, &self.st.settings, crate::desktop_settings::now_ms());
            self.next_log_cleanup = std::time::Instant::now() + std::time::Duration::from_secs(60);
            if !self.shutting_down && (changed || self.st.logs.len() != previous) { self.save_tasks(); }
        }

        if self.shutting_down { return; }
        if let Some(rx) = &self.login_rx {
            let outcome = match rx.try_recv() {
                Ok(out) => Some(out),
                Err(std::sync::mpsc::TryRecvError::Empty) => None,
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    self.login_rx = None;
                    self.toast(self.t("connection.handshakeFailed"));
                    None
                }
            };
            if let Some(out) = outcome {
                self.login_rx = None;
                if out.ok {
                    let Some(target) = out.target.as_ref() else { return; };
                    let id = match self.remember_login(&out.form, target) {
                        Ok(id) => id,
                        Err(error) => { self.toast(error); return; }
                    };
                    let auth = out.auth.unwrap_or_else(|| crate::sync::client::AccountAuth::new(target.clone(), &out.form));
                    auth.bind_account(id);
                    for task in self.st.tasks.iter().filter(|t| t.nas_id == id && self.manager.contains(t.id)) {
                        let _ = self.manager.send(task.id, crate::tasks::Command::Reauthorize(auth.clone()));
                    }
                    self.account_auth.insert(id, auth);
                    if self.new_task {
                        self.select_wizard_account(id);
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
                    let msg = self.t("login.connectedToNas");
                    self.toast(msg);
                } else {
                    let key = out.message.clone();
                    // The message is either an i18n key or raw detail.
                    let shown = if key.contains('.') && !key.contains(' ') {
                        self.t(&key)
                    } else {
                        key
                    };
                    self.toast(shown);
                }
            }
        }
    }

    fn toast(&mut self, msg: impl Into<String>) {
        self.toast = Some((msg.into(), self.frames as i64));
    }

    pub fn background_update(&mut self) {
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
        self.restore_tasks = false;
        self.want_scan = false;
        self.manager.request_stop_all();
    }

    pub fn shutdown_io_pending(&self) -> bool {
        self.name_experiment_rx.is_some() || self.name_recovery.is_working() || self.log_export.is_busy()
    }

    pub fn state_for_shutdown(&self) -> State {
        let mut state = self.st.clone();
        for task in &mut state.tasks {
            if let Some(status) = self.shutdown_statuses.get(&task.id) {
                task.status = if *status == Status::Pausing { Status::Paused } else { *status };
            }
        }
        state
    }

    pub(super) fn draw_startup_tasks(&mut self, ctx: &egui::Context, p: &Palette) {
        let pending = self.startup_tasks.iter().filter(|(id, _)|
            self.manager.activity(**id).is_some_and(|activity|
                activity.phase == crate::task_activity::WorkerPhase::Starting));
        let rows: Vec<_> = pending.filter_map(|(id, status)| {
            self.st.tasks.iter().find(|task| task.id == *id)
                .map(|task| {
                    let step = self.manager.activity(*id).map_or_else(|| self.t(status.label_key()),
                        |activity| self.t(activity.step));
                    (task.name.clone(), step)
                })
        }).collect();
        if rows.is_empty() { self.startup_tasks.clear(); return; }
        egui::TopBottomPanel::top("startup-tasks").frame(egui::Frame::none()
            .fill(p.panel).inner_margin(egui::Margin::symmetric(18.0, 12.0))).show(ctx, |ui| {
                ui.label(RichText::new(self.t("lifecycle.restoring")).strong().color(p.text));
                ui.add(egui::ProgressBar::new((self.startup_tasks.len() - rows.len()) as f32 / self.startup_tasks.len() as f32)
                    .text(i18n::tf(self.lang, "lifecycle.completed", &[("done", &(self.startup_tasks.len()-rows.len()).to_string()),
                        ("total", &self.startup_tasks.len().to_string())])));
                for (name, step) in &rows {
                    ui.horizontal(|ui| {
                        ui.spinner();
                        ui.label(RichText::new(name).color(p.text));
                        ui.label(RichText::new(step).color(p.text_secondary));
                    });
                }
            });
        ctx.request_repaint_after(std::time::Duration::from_millis(120));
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

        // Row 1: Primary action buttons + isolated danger delete confirmation
        let narrow_actions = ui.available_width() < 540.;
        ui.horizontal_wrapped(|ui| {
            ui.spacing_mut().item_spacing.x = 8.0;
            let action = self.task_action(t);
            if ui.add_enabled_ui(action.enabled(), |ui| {
                primary_button(ui, p, self.t(action.key()), vec2(0.0, 30.0))
            }).inner.clicked() {
                self.activate_task(id);
            }
            let ready = t.wants_running() && !self.task_busy(id)
                && self.manager.activity(id).is_some_and(|activity|
                    activity.phase == crate::task_activity::WorkerPhase::Running);
            if ready {
                let key = if matches!(t.status, Status::Failed | Status::PartialSuccess) {
                    "task.retrySync"
                } else { "task.recheck" };
                if secondary_button(ui, p, self.t(key), vec2(0.0, 30.0)).clicked() {
                    self.recheck_task(id);
                }
            } else if t.wants_running() && !self.manager.contains(id) && !self.task_busy(id) {
                if secondary_button(ui, p, self.t("task.pause"), vec2(0.0, 30.0)).clicked() {
                    self.pause_task(id);
                }
            }
            if ui
                .add_enabled_ui(self.task_editable(t), |ui| {
                    secondary_button(ui, p, self.t("task.editSettings"), vec2(0.0, 30.0))
                })
                .inner
                .on_disabled_hover_text(self.t("ui.pauseToChange"))
                .clicked()
            {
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

            if !narrow_actions { self.draw_task_delete(ui, id, p); }

        });

        if narrow_actions {
            ui.add_space(4.);
            ui.horizontal(|ui| { self.draw_task_delete(ui, id, p); });
        }

        ui.add_space(8.0);
        // Row 2: Task behavior toggles & cache limit
        egui::Frame::none()
            .fill(p.card)
            .stroke(Stroke::new(1.0_f32, p.border_subtle))
            .rounding(egui::Rounding::same(8.0))
            .inner_margin(egui::Margin::symmetric(12.0, 9.0))
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.horizontal_wrapped(|ui| {
                    ui.spacing_mut().item_spacing.x = 16.0;
                    // On-demand sync toggle
                    let mut oc = t.open_cloud;
                    if ui
                        .add_enabled_ui(
                            t.mode != Mode::UploadOnly
                                && !self.task_busy(id)
                                && !(t.open_cloud
                                    && matches!(t.status, Status::Paused | Status::Pausing)),
                            |ui| wizard::checkbox(ui, p, &mut oc, self.t("feature.onDemandSync")),
                        )
                        .inner
                        .on_disabled_hover_text(self.t("ui.onDemandModes"))
                        .on_hover_text(self.t("ui.showAsPlaceholders"))
                        .changed()
                    {
                        if self.manager.contains(id) {
                            if let Err(error) =
                                self.manager.send(id, crate::tasks::Command::OnDemand(oc))
                            {
                                self.toast(error);
                            }
                        } else if let Some(task) =
                            self.st.tasks.iter_mut().find(|task| task.id == id)
                        {
                            task.open_cloud = oc;
                            self.save_tasks();
                        }
                    }
                    if t.mode != Mode::DownloadOnly {
                        let mut enabled = t.preserve_remote_originals;
                        if ui
                            .add_enabled_ui(self.task_editable(t), |ui| {
                                wizard::checkbox(ui, p, &mut enabled, self.t("ui.preserveRemote"))
                            })
                            .inner
                            .on_hover_text(self.t("ui.preserveRemoteHint"))
                            .on_disabled_hover_text(self.t("ui.pauseToChange"))
                            .changed()
                        {
                            if self.manager.contains(id) {
                                if let Err(e) = self
                                    .manager
                                    .send(id, crate::tasks::Command::PreserveRemote(enabled))
                                {
                                    self.toast(e);
                                    return;
                                }
                            }
                            if let Some(task) = self.st.tasks.iter_mut().find(|task| task.id == id)
                            {
                                task.preserve_remote_originals = enabled;
                            }
                            self.save_tasks();
                        }
                    }
                });
                if t.open_cloud {
                    ui.add_space(6.0);
                    draw_divider(ui, p);
                    ui.add_space(6.0);
                    ui.horizontal_wrapped(|ui| {
                        ui.label(
                            RichText::new(self.t("cache.limit"))
                                .size(12.0)
                                .color(p.text_secondary),
                        );
                        let mut mib = t.cache_limit_mib;
                        if ui.add(egui::DragValue::new(&mut mib).suffix(" MiB")).changed() {
                            if let Some(task) = self.st.tasks.iter_mut().find(|task| task.id == id)
                            {
                                task.cache_limit_mib = mib;
                            }
                            let _ = self
                                .manager
                                .send(id, crate::tasks::Command::CacheLimit(mib));
                            self.save_tasks();
                        }
                    });
                    if let Some(usage) = self
                        .scan
                        .as_ref()
                        .filter(|(current, _)| *current == id)
                        .and_then(|(_, report)| report.cache_usage.as_ref())
                    {
                        if usage.whole_file_preview {
                            ui.label(
                                RichText::new(self.t("cache.fullPreview"))
                                    .size(11.5)
                                    .color(p.text_dim),
                            );
                        }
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
            });

        ui.add_space(10.0);
        // Row 3: Files list header & compact rows
        let local_count = t.downloaded_count();
        let cloud_count = t.placeholder_count();
        ui.horizontal(|ui| {
            ui.label(
                RichText::new(self.t("task.files"))
                    .size(12.5)
                    .strong()
                    .color(p.text),
            );
            if !t.local.is_empty() {
                ui.label(
                    RichText::new(i18n::tf(
                        self.lang,
                        "ui.fileCount",
                        &[
                            ("total", &t.local.len().to_string()),
                            ("local", &local_count.to_string()),
                            ("cloud", &cloud_count.to_string()),
                        ],
                    ))
                    .size(11.5)
                    .color(p.text_dim),
                );
            }
        });
        ui.add_space(4.0);
        egui::Frame::none()
            .fill(p.card)
            .stroke(Stroke::new(1.0_f32, p.border_subtle))
            .rounding(egui::Rounding::same(8.0))
            .inner_margin(egui::Margin::symmetric(10.0, 6.0))
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                egui::ScrollArea::vertical()
                    .id_salt(("files", id))
                    .max_height(200.0)
                    .show(ui, |ui| {
                        if t.local.is_empty() {
                            ui.add_space(6.0);
                            ui.label(
                                RichText::new(self.t("ui.emptyFiles"))
                                    .size(12.0)
                                    .color(p.text_dim),
                            );
                            ui.add_space(6.0);
                        }
                        for (idx, f) in t.local.iter().enumerate() {
                            if idx > 0 {
                                draw_divider(ui, p);
                            }
                            ui.horizontal(|ui| {
                                ui.set_min_height(28.0);
                                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                    ui.spacing_mut().item_spacing.x = 8.0;
                                    if f.placeholder {
                                        if secondary_button(ui, p, self.t("ui.open"), vec2(54.0, 22.0))
                                            .clicked()
                                        {
                                            if let Err(e) = self.manager.send(
                                                id,
                                                crate::tasks::Command::Open(f.path.clone()),
                                            ) {
                                                self.toast(e);
                                            }
                                        }
                                    } else if t.open_cloud
                                        && secondary_button(
                                            ui,
                                            p,
                                            self.t("feature.freeDiskSpace"),
                                            vec2(0.0, 22.0),
                                        )
                                        .clicked()
                                    {
                                        if let Err(e) = self.manager.send(
                                            id,
                                            crate::tasks::Command::Evict(f.path.clone()),
                                        ) {
                                            self.toast(e);
                                        }
                                    }
                                    ui.label(
                                        RichText::new(human_bytes(f.size))
                                            .monospace()
                                            .size(11.5)
                                            .color(p.text_dim),
                                    );
                                    let (tag, fg, bg) = if f.placeholder {
                                        ("ui.placeholderTag", p.warn, p.warn_soft)
                                    } else {
                                        ("ui.onDiskTag", p.ok, p.ok_soft)
                                    };
                                    pill(ui, &self.t(tag), fg, bg);
                                    ui.with_layout(Layout::left_to_right(Align::Center), |ui| {
                                        ui.add(
                                            egui::Label::new(
                                                RichText::new(&f.path).size(12.5).color(p.text),
                                            )
                                            .truncate(),
                                        )
                                        .on_hover_text(&f.path);
                                    });
                                });
                            });
                        }
                    });
            });

        ui.add_space(8.0);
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
                pill(ui, &self.t("filter.excludeHiddenFiles"), p.text_secondary, p.card);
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
                pill(ui, &format!("v{} · Linux", env!("CARGO_PKG_VERSION")), p.accent_text, p.accent_soft);
            },
        );

        let max_w = ui.available_width().min(740.0);
        ui.allocate_ui(vec2(max_w, 0.0), |ui| {
            ui.set_width(max_w);
            ui.spacing_mut().item_spacing.y = 12.0;

            if let Some(action) = name_experiment::draw_name_experiment_settings(ui, p, &mut self.name_experiment) {
                self.process_name_setting_action(ui.ctx(), action);
            }

            self.draw_name_recovery_link(ui, p);

            // Card 1: Appearance & Language
            card_frame(p).show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 12.0;
                ui.label(
                    RichText::new(self.t("settings.appearance"))
                        .size(14.5)
                        .strong()
                        .color(p.text),
                );
                let theme_title = self.t("settings.theme");
                let theme_desc = self.t("settings.themeDesc");
                setting_row(ui, p, &theme_title, Some(&theme_desc), |ui| {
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
                });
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
            });

            // Card 2: General & Updates
            card_frame(p).show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 12.0;
                ui.label(
                    RichText::new(self.t("ui.general"))
                        .size(14.5)
                        .strong()
                        .color(p.text),
                );
                let auto_title = self.t("settings.autoStart");
                let mut auto_start = self.st.settings.auto_start;
                let mut auto_changed = false;
                setting_row(ui, p, &auto_title, None, |ui| {
                    auto_changed = wizard::checkbox(ui, p, &mut auto_start, String::new()).changed();
                });
                if auto_changed {
                    self.st.settings.auto_start = auto_start;
                    if let Err(error) =
                        crate::desktop_settings::set_autostart(self.st.settings.auto_start)
                    {
                        self.st.settings.auto_start =
                            crate::desktop_settings::autostart_enabled();
                        self.toast(error);
                    }
                }
                draw_divider(ui, p);
                let ver_title = self.t("settings.currentVersion");
                let pkg_desc = self.t("settings.packageUpdates");
                setting_row(ui, p, &ver_title, Some(&pkg_desc), |ui| {
                    ui.label(
                        RichText::new(format!("{} (Linux)", env!("CARGO_PKG_VERSION")))
                            .monospace()
                            .size(12.5)
                            .color(p.text_secondary),
                    );
                });
            });

            // Card 3: Global Speed Limit
            card_frame(p).show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 12.0;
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
                ui.spacing_mut().item_spacing.y = 12.0;
                ui.label(
                    RichText::new(self.t("settings.logCleanupRules"))
                        .size(14.5)
                        .strong()
                        .color(p.text),
                );
                let time_title = self.t("settings.logRetentionTime");
                setting_row(ui, p, &time_title, None, |ui| {
                    ui.add_sized(
                        vec2(126.0, 28.0),
                        egui::DragValue::new(&mut self.st.settings.log_retention_days)
                            .range(1..=3650)
                            .suffix(" days"),
                    );
                });
                draw_divider(ui, p);
                let count_title = self.t("settings.logRetentionCount");
                setting_row(ui, p, &count_title, None, |ui| {
                    ui.add_sized(
                        vec2(126.0, 28.0),
                        egui::DragValue::new(&mut self.st.settings.log_retention_count)
                            .range(100..=1_000_000)
                            .suffix(" entries"),
                    );
                });
                draw_divider(ui, p);
                ui.horizontal_wrapped(|ui| {
                    ui.spacing_mut().item_spacing.x = 8.0;
                    if ui.add_enabled_ui(!self.log_export.is_busy(), |ui| {
                        secondary_button(ui, p, self.t("settings.exportLogs"), vec2(0.0, 30.0))
                    }).inner.clicked()
                    {
                        self.open_log_export(crate::desktop_settings::ExportKind::Logs);
                    }
                    if ui.add_enabled_ui(!self.log_export.is_busy(), |ui| {
                        secondary_button(ui, p, self.t("settings.exportDiagnostics"), vec2(0.0, 30.0))
                    }).inner.clicked()
                    {
                        self.open_log_export(crate::desktop_settings::ExportKind::Diagnostics);
                    }
                    if self.log_export.is_busy() {
                        ui.add(egui::Spinner::new().size(14.));
                        ui.label(self.t("logExport.inProgress"));
                    }
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if danger_button(ui, p, self.t("common.clearAll"), false, vec2(0.0, 30.0))
                            .clicked()
                        {
                            self.st.logs.clear();
                            self.save_tasks();
                            self.toast(self.t("ui.logsCleared"));
                        }
                    });
                });
            });

            // Card 5: On-Demand Sync & NAS Connection
            card_frame(p).show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 12.0;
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
                let connect_title = if self.accounts.is_empty() {
                    self.t("nav.connect")
                } else {
                    let list: Vec<String> = self
                        .accounts
                        .iter()
                        .map(|a| format!("{} ({})", a.form.username, a.target.authority()))
                        .collect();
                    format!("{} · {}", self.t("nav.connect"), list.join(" / "))
                };
                setting_row(ui, p, &connect_title, Some(&on_demand_desc), |_| {});
            });
        });

        if self.st.settings != previous {
            crate::traffic::configure(
                self.st.settings.upload_limit_kb,
                self.st.settings.download_limit_kb,
            );
            crate::desktop_settings::prune(
                &mut self.st.logs,
                &self.st.settings,
                crate::desktop_settings::now_ms(),
            );
            self.save_tasks();
        }
    }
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
) -> Vec<std::sync::mpsc::Receiver<Result<Vec<String>, String>>> {
    app.wizard.account = Some(account.id);
    app.account_auth.insert(account.id, crate::sync::client::AccountAuth::for_account(&account));
    app.accounts.push(account);
    (0..2).map(|_| app.folder_listing(false, String::new())).collect()
}
