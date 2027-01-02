//! Shared task actions for cards, details, restoration and settings rebuilds.
use super::*;
use crate::task_activity::WorkerPhase;
use crate::tasks::{Command, Event};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TaskAction {
    Pause,
    Resume,
    Retry,
    Repair,
    Busy(&'static str),
}

impl TaskAction {
    pub(super) fn key(self) -> &'static str {
        match self {
            Self::Pause => "task.pause",
            Self::Resume => "task.resume",
            Self::Retry => "task.retrySync",
            Self::Repair => "task.repairConnection",
            Self::Busy(key) => key,
        }
    }
    pub(super) fn enabled(self) -> bool {
        !matches!(self, Self::Busy(_))
    }
}

// Old reports still carry string pairs; consume their matching structured
// outcomes once, then retain any legacy events and global error messages.
fn report_logs(id: u32, task: &str, report: &crate::sync::runner::Report) -> Vec<LogEntry> {
    use std::collections::BTreeMap;
    let mut events = BTreeMap::<(String, String), usize>::new();
    let mut errors = BTreeMap::<String, usize>::new();
    let mut logs = report.operation_logs.clone();
    for entry in &mut logs {
        entry.task_id = Some(id);
        if entry.task.is_empty() { entry.task = task.into(); }
    }
    if report.log_sink.is_some() { return logs; }
    for entry in &logs {
        if entry.ok { *events.entry((entry.file.clone(), entry.action.clone())).or_default() += 1; }
        else { *errors.entry(entry.detail.clone()).or_default() += 1; }
    }
    for (file, action) in &report.events {
        if let Some(count) = events.get_mut(&(file.clone(), action.clone())).filter(|count| **count > 0) {
            *count -= 1;
            continue;
        }
        logs.push(LogEntry { task_id: Some(id), at: crate::desktop_settings::now_ms(), task: task.into(), file: file.clone(),
            action: action.clone(), ok: true, detail: report.summary() });
    }
    for detail in &report.errors {
        if let Some(count) = errors.get_mut(detail).filter(|count| **count > 0) {
            *count -= 1;
            continue;
        }
        logs.push(LogEntry { task_id: Some(id), at: crate::desktop_settings::now_ms(), task: task.into(), file: String::new(),
            action: "error".into(), ok: false, detail: detail.clone() });
    }
    logs
}

impl App {
    pub(super) fn accept_task_event(&mut self, event: Event) {
        self.record_task_retry(&event);
        if let Some(status) = self.startup_tasks.get_mut(&event.id) {
            *status = event.status;
        }
        let deleting = self.deleting.contains(&event.id);
        // Capture rebuild ownership before any branch can clear `restarting`:
        // a rebuilding worker's events (stopped or not) must not write the
        // saved mode back; the settings page owns that intent.
        let rebuilding = self.restarting.contains(&event.id);
        let rebuild = event.stopped && rebuilding;
        let successful = event.report.is_ok();
        let expired = event.report.as_ref().is_ok_and(|report| report.stale_remote_delete_approval)
            .then(|| self.t("task.remoteDeletesExpired"));
        let phase = self
            .manager
            .activity(event.id)
            .map(|activity| activity.phase);
        if !event.stopped && !event.on_demand && self.st.tasks.iter().any(|task| task.id == event.id) {
            if let Some(plan) = event.report.as_ref().ok().and_then(|report| report.blocked_remote_deletes.as_ref()) {
                self.blocked_remote_deletes.insert(event.id, plan.clone());
            } else if event.status != Status::Checking && event.status != Status::Connecting {
                self.blocked_remote_deletes.remove(&event.id);
            }
        } else {
            self.blocked_remote_deletes.remove(&event.id);
        }
        if self.confirming_remote_deletes.as_ref().is_some_and(|(id, plan_id)| {
            *id == event.id && self.blocked_remote_deletes.get(id).is_none_or(|plan| plan.plan_id != *plan_id)
        }) {
            self.confirming_remote_deletes = None;
        }
        if let Some(t) = self.st.tasks.iter_mut().find(|t| t.id == event.id) {
            if let Some(message) = expired.filter(|_| !event.on_demand) {
                self.toast = Some((message, self.frames as i64));
            }
            let stale_pause = event.status == Status::Paused
                && !event.stopped
                && t.wants_running()
                && matches!(phase, Some(WorkerPhase::Starting | WorkerPhase::Running));
            if !stale_pause
                && (t.status != Status::Pausing || event.status == Status::Paused || event.stopped)
            {
                t.status = event.status;
            }
            // Only a running, non-rebuilding worker reports the live mode.
            // Stopped events and rebuild tails keep the saved intent untouched.
            if !event.stopped && !rebuilding {
                t.open_cloud = event.on_demand;
            }
            match event.report {
                Ok(report) => {
                    // The first round of a run publishes the snapshot it is
                    // verifying. The list is display state until that round's
                    // own result replaces it.
                    if event.status == Status::Checking && !event.stopped {
                        if let Some(snapshot) = &report.persisted_snapshot { t.remote = snapshot.clone(); }
                    }
                    if let Some(usage) = &report.cache_usage {
                        self.cache_usage.insert(event.id, usage.clone());
                    }
                    let policy_paused = report.blocked_remote_deletes.is_some()
                        || report.stale_remote_delete_approval;
                    if !event.on_demand {
                        self.st.logs.extend(report_logs(t.id, &t.name, &report));
                    } else {
                        for mut entry in report.operation_logs.iter().cloned() {
                            if entry.task.is_empty() { entry.task = t.name.clone(); }
                            entry.task_id = Some(t.id);
                            self.st.logs.push(entry);
                        }
                    }
                    if !event.stopped
                        && matches!(
                            event.status,
                            Status::Completed
                                | Status::PartialSuccess
                                | Status::Waiting
                                | Status::Monitoring
                                | Status::Failed
                        )
                    {
                        self.name_recovery
                            .update_issues(event.id, report.name_issues.clone());
                    }
                    if matches!(
                        event.status,
                        Status::Completed | Status::PartialSuccess | Status::Waiting | Status::Monitoring
                    ) {
                        // A quiet poll must not erase the details of an unresolved failure.
                        if !policy_paused {
                            t.local = report.local.clone();
                            t.remote = report.remote.clone();
                            t.is_init_sync = true;
                            if let Some(window)=self.file_windows.get_mut(&t.id) {
                                window.update(&t.local,true);
                                // A verified list replaces the failure shown with the old one.
                                window.error = None;
                            }
                            if event.status != Status::PartialSuccess
                                || report.failed > 0
                                || report.conflicts > 0
                            {
                                self.scan = Some((event.id, report));
                            }
                        }
                    }
                    if event.stopped && deleting {
                        self.cache_usage.remove(&event.id);
                        self.name_recovery.remove_task(event.id);
                        self.st.tasks.retain(|t| t.id != event.id);
                        self.deleting.remove(&event.id);
                        // The asynchronous completion clears the selection
                        // only when it pointed at this task.
                        if self.selected == Some(event.id) { self.selected = None; }
                    }
                }
                Err(error) => {
                    if let Some(window)=self.file_windows.get_mut(&event.id) { window.error=Some(error.clone()); }
                    self.st.logs.push(LogEntry {
                        task_id: Some(t.id),
                        at: crate::desktop_settings::now_ms(),
                        task: t.name.clone(),
                        file: String::new(),
                        action: "error".into(),
                        ok: false,
                        detail: error.clone(),
                    });
                    self.toast = Some((error, self.frames as i64));
                    if event.stopped {
                        self.deleting.remove(&event.id);
                    }
                }
            }
        }
        if rebuild {
            if successful {
                self.edit_worker_stopped(event.id);
            } else {
                self.restarting.remove(&event.id);
            }
        }
    }

    pub(super) fn draw_blocked_remote_deletes(&mut self, ui: &mut egui::Ui, task: &Task, p: &Palette) {
        let id = task.id;
        let Some(plan) = self.blocked_remote_deletes.get(&id).cloned() else { return };
        if task.open_cloud || task.mode != Mode::TwoWay || task.preserve_remote_originals
            || !task.wants_running() || self.deleting.contains(&id) {
            return;
        }
        ui.label(RichText::new(i18n::tf(self.lang, "task.remoteDeletesBlocked", &[
            ("count", &plan.count.to_string()),
            ("limit", &plan.limit.to_string()),
        ])).color(p.warn));
        let reviewing = self.confirming_remote_deletes.as_ref().is_some_and(|(task_id, plan_id)| {
            *task_id == id && *plan_id == plan.plan_id
        });
        let show_paths = |ui: &mut egui::Ui| {
            for path in &plan.sample_paths {
                ui.label(path);
            }
        };
        if reviewing {
            ui.label(self.t("task.remoteDeletesSample"));
            show_paths(ui);
        } else {
            ui.collapsing(self.t("task.remoteDeletesSample"), show_paths);
        }
        let ready = !self.task_busy(id) && self.manager.activity(id)
            .is_some_and(|activity| activity.phase == WorkerPhase::Running);
        if ready {
            if reviewing {
                ui.horizontal_wrapped(|ui| {
                    if secondary_button(ui, p, self.t("common.cancel"), vec2(0.0, 30.0)).clicked() {
                        self.confirming_remote_deletes = None;
                    }
                    if primary_button(ui, p, self.t("task.remoteDeletesConfirm"), vec2(0.0, 30.0)).clicked() {
                        self.confirming_remote_deletes = None;
                        match self.manager.send(id, Command::ApproveRemoteDeletes(plan.plan_id)) {
                            Ok(()) => {
                                self.blocked_remote_deletes.remove(&id);
                                if let Some(task) = self.st.tasks.iter_mut().find(|task| task.id == id) {
                                    task.status = Status::Checking;
                                }
                            }
                            Err(error) => self.toast(error),
                        }
                    }
                });
            } else if secondary_button(ui, p, self.t("task.remoteDeletesReview"), vec2(0.0, 30.0)).clicked() {
                self.confirming_remote_deletes = Some((id, plan.plan_id.clone()));
            }
        }
        ui.add_space(8.0);
    }

    pub(super) fn task_busy(&self, id: u32) -> bool {
        self.shutting_down
            || self.deleting.contains(&id)
            || self.restarting.contains(&id)
            || self.manager.activity(id).is_some_and(|activity| {
                matches!(activity.phase, WorkerPhase::Pausing | WorkerPhase::Stopping)
            })
    }

    fn task_account_ready(&self, task: &Task) -> bool {
        self.accounts
            .iter()
            .any(|a| a.id == task.nas_id && a.form.can_start_task())
            && self.account_auth.contains_key(&task.nas_id)
    }

    pub(super) fn task_action(&self, task: &Task) -> TaskAction {
        if self.shutting_down {
            return TaskAction::Busy("task.stopping");
        }
        if self.deleting.contains(&task.id) {
            return TaskAction::Busy("task.removing");
        }
        if self.restarting.contains(&task.id) {
            return TaskAction::Busy("task.applyingSettings");
        }
        let phase = self
            .manager
            .activity(task.id)
            .map(|activity| activity.phase);
        if phase == Some(WorkerPhase::Stopping) {
            return TaskAction::Busy("task.stopping");
        }
        if phase == Some(WorkerPhase::Pausing) || task.status == Status::Pausing {
            return TaskAction::Busy("task.pausing");
        }
        if !task.wants_running() {
            return TaskAction::Resume;
        }
        if matches!(
            task.status,
            Status::AccountError | Status::SecurityCodeError
        ) || (phase.is_none() && !self.task_account_ready(task))
        {
            return TaskAction::Repair;
        }
        if task.status == Status::Failed && phase == Some(WorkerPhase::Running) {
            TaskAction::Retry
        } else if matches!(phase, Some(WorkerPhase::Starting | WorkerPhase::Running)) {
            TaskAction::Pause
        } else {
            TaskAction::Retry
        }
    }

    pub(super) fn task_editable(&self, task: &Task) -> bool {
        let task = self
            .st
            .tasks
            .iter()
            .find(|t| t.id == task.id)
            .unwrap_or(task);
        !task.wants_running()
            && !self.task_busy(task.id)
            && self
                .manager
                .activity(task.id)
                .is_none_or(|activity| activity.phase == WorkerPhase::Paused)
    }

    pub(super) fn activate_task(&mut self, id: u32) {
        let Some(task) = self.st.tasks.iter().find(|t| t.id == id) else {
            return;
        };
        let action = self.task_action(task);
        self.confirming_delete = None;
        match action {
            TaskAction::Pause => self.pause_task(id),
            TaskAction::Resume => self.run_real_scan(id),
            TaskAction::Retry if self.manager.contains(id) => self.recheck_task(id),
            TaskAction::Retry => self.run_real_scan(id),
            TaskAction::Repair => {
                if let Some(account) = self.accounts.iter().find(|a| a.id == task.nas_id) {
                    self.form = account.form.clone();
                }
                self.begin_device();
            }
            TaskAction::Busy(_) => {}
        }
    }

    pub(super) fn draw_task_delete_banner(&mut self, ui: &mut egui::Ui, task: &Task, p: &Palette) {
        let id = task.id;
        let hint_key = if task.open_cloud {
            "task.deleteOpenCloudConfirm"
        } else {
            "task.deleteConfirm"
        };
        panel_frame(p).show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.spacing_mut().item_spacing.y = 6.0;
            ui.add(
                egui::Label::new(RichText::new(self.t(hint_key)).size(11.5).color(p.text_secondary))
                    .wrap(),
            );
            ui.horizontal(|ui| self.draw_task_delete(ui, id, p));
        });
    }

    pub(super) fn draw_task_delete(&mut self, ui: &mut egui::Ui, id: u32, p: &Palette) {
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            if self.confirming_delete == Some(id) {
                if ui
                    .add_enabled_ui(!self.task_busy(id), |ui| {
                        danger_button(ui, p, self.t("ui.confirmDelete"), true, vec2(0.0, 30.0))
                    })
                    .inner
                    .clicked()
                {
                    self.delete_task(id);
                }
                if secondary_button(ui, p, self.t("common.cancel"), vec2(0.0, 30.0)).clicked() {
                    self.confirming_delete = None;
                }
            } else if ui
                .add_enabled_ui(!self.task_busy(id), |ui| {
                    danger_button(ui, p, self.t("task.delete"), false, vec2(0.0, 30.0))
                })
                .inner
                .clicked()
            {
                self.confirming_delete = Some(id);
            }
        });
    }

    pub(super) fn delete_task(&mut self, id: u32) {
        if self.task_busy(id) {
            return;
        }
        self.confirming_delete = None;
        if !self.manager.contains(id) {
            self.cache_usage.remove(&id);
            self.name_recovery.remove_task(id);
            self.blocked_remote_deletes.remove(&id);
            if self.confirming_remote_deletes.as_ref().is_some_and(|(task_id, _)| *task_id == id) {
                self.confirming_remote_deletes = None;
            }
            self.st.tasks.retain(|t| t.id != id);
            // Only the removed task's own selection clears: another selected
            // task must survive the delete.
            if self.selected == Some(id) { self.selected = None; }
            self.save_tasks();
            self.toast(self.t("task.removedKeepingFiles"));
            return;
        }
        match self.manager.send(id, Command::Stop) {
            Ok(()) => {
                if let Some(task) = self.st.tasks.iter_mut().find(|t| t.id == id) {
                    task.run_intent = Some(RunIntent::Paused);
                }
                self.deleting.insert(id);
                self.save_tasks();
                self.toast(self.t("task.removingKeepingFiles"));
            }
            Err(error) => self.toast(error),
        }
    }

    pub(super) fn pause_task(&mut self, id: u32) {
        if self.task_busy(id) {
            return;
        }
        let result = if self.manager.contains(id) {
            self.manager.send(id, Command::Pause)
        } else {
            Ok(())
        };
        match result {
            Ok(()) => {
                if let Some(task) = self.st.tasks.iter_mut().find(|t| t.id == id) {
                    task.run_intent = Some(RunIntent::Paused);
                    task.status = if self.manager.contains(id) {
                        Status::Pausing
                    } else {
                        Status::Paused
                    };
                }
                self.save_tasks();
            }
            Err(error) => self.toast(error),
        }
    }

    /// Idempotent startup/resume. Rechecking an active task uses a separate command.
    pub(super) fn run_real_scan(&mut self, id: u32) {
        if self.shutting_down || self.deleting.contains(&id) {
            return;
        }
        if self.restarting.contains(&id) {
            if let Some(task) = self.st.tasks.iter_mut().find(|t| t.id == id) {
                task.run_intent = Some(RunIntent::Running);
            }
            self.save_tasks();
            return;
        }
        if self.task_busy(id) {
            return;
        }
        let Some(mut task) = self.st.tasks.iter().find(|t| t.id == id).cloned() else {
            return;
        };
        if self.manager.activity(id).is_some_and(|activity| {
            matches!(activity.phase, WorkerPhase::Starting | WorkerPhase::Running)
        }) {
            return;
        }
        task.run_intent = Some(RunIntent::Running);
        let account_ready = self.task_account_ready(&task);
        let result = (|| {
            crate::tasks::validate_tasks_with_network_policy(&task, &self.st.tasks, self.st.settings.reject_network_sync_roots)?;
            let account = self
                .accounts
                .iter()
                .find(|a| a.id == task.nas_id)
                .ok_or_else(|| self.t("login.connectToNas"))?;
            if !account.form.can_start_task() {
                return Err(self.t("login.connectToNas"));
            }
            let auth = self
                .account_auth
                .get(&account.id)
                .ok_or_else(|| self.t("login.connectToNas"))?;
            self.manager.start(
                task,
                account.target.clone(),
                auth.clone(),
                session::config_dir(),
            )
        })();
        if let Some(task) = self.st.tasks.iter_mut().find(|t| t.id == id) {
            task.run_intent = Some(RunIntent::Running);
            task.status = if result.is_ok() {
                Status::Connecting
            } else if !account_ready {
                Status::AccountError
            } else {
                Status::Failed
            };
        }
        self.save_tasks();
        if let Err(error) = result {
            self.toast(error);
        }
    }

    /// L-2: the single recheck decision shared by the home buttons, the tray
    /// and the actual dispatch. A worker still starting cannot accept a
    /// recheck; only a Running worker can (wants_running and the busy states
    /// stay required).
    pub(super) fn can_recheck(&self, id: u32) -> bool {
        if self.task_busy(id) {
            return false;
        }
        let Some(task) = self.st.tasks.iter().find(|t| t.id == id) else { return false };
        task.wants_running()
            && self
                .manager
                .activity(id)
                .is_some_and(|activity| activity.phase == WorkerPhase::Running)
    }

    pub(super) fn recheck_task(&mut self, id: u32) {
        if !self.can_recheck(id) {
            return;
        }
        if !self
            .st
            .tasks
            .iter()
            .any(|t| t.id == id && t.wants_running())
        {
            return;
        }
        match self.manager.send(id, Command::Recheck) {
            Ok(()) => {
                if let Some(task) = self.st.tasks.iter_mut().find(|t| t.id == id) {
                    task.status = Status::Checking;
                }
            }
            Err(error) => self.toast(error),
        }
    }

    pub(super) fn draw_task_activity(&self, ui: &mut egui::Ui, task: &Task, p: &Palette) {
        let Some(activity) = self.manager.activity(task.id) else {
            return;
        };
        let (done, total) = activity.steps();
        if total == 0 {
            return;
        }
        let elapsed_secs = activity.started.elapsed().as_secs();
        let meta = if elapsed_secs >= 2 {
            format!("{done} / {total} · {elapsed_secs}s")
        } else {
            format!("{done} / {total}")
        };
        ui.add_space(6.);
        ui.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 6.;
            ui.add(egui::Spinner::new().size(13.));
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.label(RichText::new(meta).monospace().size(11.).color(p.text_dim));
                let avail = ui.available_width().max(40.);
                ui.allocate_ui_with_layout(
                    vec2(avail, 18.),
                    Layout::left_to_right(Align::Center),
                    |ui| {
                        ui.set_max_width(avail);
                        ui.add(
                            egui::Label::new(
                                RichText::new(self.t(activity.step))
                                    .size(12.)
                                    .color(p.text_secondary),
                            )
                            .truncate(),
                        );
                    },
                );
            });
        });
        ui.add_space(4.);
        let fraction = (done as f32 / total as f32).clamp(0.06, 1.0);
        ui.scope(|ui| {
            ui.visuals_mut().extreme_bg_color = p.border_subtle;
            ui.add(
                egui::ProgressBar::new(fraction)
                    .desired_width(ui.available_width())
                    .desired_height(4.5)
                    .rounding(egui::Rounding::same(2.5))
                    .fill(p.accent),
            );
        });
        ui.ctx()
            .request_repaint_after(std::time::Duration::from_millis(120));
    }
}

#[cfg(test)]
mod tests;
