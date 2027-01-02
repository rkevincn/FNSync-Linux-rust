//! Edit an existing task's name, mode, sync folders and filter rules.
//!
//! Viewing is allowed while running; saving requires a stable pause. The task keeps its id, account,
//! baseline and cache; only the user-visible settings change, and the worker is
//! recreated the next time the task resumes.
use super::wizard::{button, checkbox, labeled, mode_card, FilterEditor};
use super::App;
use crate::i18n;
use crate::model::Mode;
use crate::theme::{danger_button, modal_frame, paint_window_close_button, secondary_button, Palette};
use egui::{pos2, vec2, Align2, Rect, RichText, Stroke};

#[derive(Default)]
pub(super) struct EditorState {
    tab: usize,
    initial: Option<super::Draft>,
    initial_filter: Option<crate::model::Filter>,
    filter: Option<FilterEditor>,
    confirm_close: bool,
    waiting_for_pause: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{RunIntent, Status, Task};
    fn isolated(name: &str, body: impl FnOnce()) {
        const CHILD: &str = "FNSYNC_TEST_TASK_EDITOR";
        if std::env::var_os(CHILD).is_some() {
            body();
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("ui::edit::tests::{name}"),
                "--nocapture",
            ])
            .env("XDG_CONFIG_HOME", dir.path())
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
    }
    fn fixture() -> App {
        let mut app = App::new(None);
        app.restore_tasks = false;
        app.st.tasks = vec![Task {
            id: 71,
            nas_id: 1,
            name: "original settings".into(),
            mode: Mode::TwoWay,
            pc_path: "/tmp/editor-fixture".into(),
            nas_path: "/vol1/1/editor".into(),
            status: Status::Paused,
            run_intent: Some(RunIntent::Paused),
            open_cloud: false,
            preserve_remote_originals: false,
            conflict_preference: Default::default(),
            cache_limit_mib: 42,
            is_init_sync: true,
            filter: Default::default(),
            local: vec![],
            remote: vec![],
        }];
        app.begin_edit(71);
        app
    }
    #[test]
    fn task_ui_editor_saves_cache_limit_and_keeps_task_identity_and_pause() {
        isolated(
            "task_ui_editor_saves_cache_limit_and_keeps_task_identity_and_pause",
            || {
                let mut app = fixture();
                app.draft.name = "updated settings".into();
                app.draft.cache_limit_mib = 256;
                app.apply_edit().unwrap();
                let saved = App::new(None);
                let task = &saved.st.tasks[0];
                assert_eq!(task.cache_limit_mib, 256);
                assert_eq!(task.name, "updated settings");
                assert_eq!((task.id, task.nas_id), (71, 1));
                assert!(!task.wants_running());
                assert_eq!(task.pc_path, "/tmp/editor-fixture");
                assert_eq!(task.nas_path, "/vol1/1/editor");
            },
        );
    }
    #[test]
    fn task_ui_editor_save_failure_retains_original_and_unsaved_draft() {
        isolated(
            "task_ui_editor_save_failure_retains_original_and_unsaved_draft",
            || {
                let mut app = fixture();
                app.draft.name = "unsaved name".into();
                app.draft.cache_limit_mib = 256;
                std::fs::create_dir_all(crate::session::state_path("tasks.json")).unwrap();
                assert!(app.apply_edit().is_err());
                assert_eq!(app.st.tasks[0].name, "original settings");
                assert_eq!(app.st.tasks[0].cache_limit_mib, 42);
                assert_eq!(app.draft.name, "unsaved name");
                assert_eq!(app.editing, Some(71));
            },
        );
    }
    #[test]
    fn task_ui_editor_unchanged_close_and_unsaved_close_have_distinct_behavior() {
        isolated(
            "task_ui_editor_unchanged_close_and_unsaved_close_have_distinct_behavior",
            || {
                let mut app = fixture();
                app.request_edit_close();
                assert!(app.editing.is_none());
                app.begin_edit(71);
                app.draft.name = "pending change".into();
                app.request_edit_close();
                assert_eq!(app.editing, Some(71));
                assert!(app.editor.confirm_close);
                app.cancel_edit();
                assert_eq!(app.st.tasks[0].name, "original settings");
            },
        );
    }

    #[test]
    fn task_ui_editor_keeps_unloaded_exclusions_across_source_changes_and_save() {
        isolated("task_ui_editor_keeps_unloaded_exclusions_across_source_changes_and_save", || {
            let mut app = fixture();
            app.st.tasks[0].filter.excluded_dirs = vec!["unopened/private".into()];
            app.begin_edit(71);
            app.draft.name = "three page draft".into();
            for tab in [1, 2, 0, 2] {
                app.editor.tab = tab;
                app.editor.filter.as_mut().unwrap().set_local(tab == 0);
                assert_eq!(app.st.tasks[0].name, "original settings");
                assert_eq!(app.draft.name, "three page draft");
            }
            app.apply_edit().unwrap();
            let saved = App::new(None);
            assert_eq!(saved.st.tasks[0].filter.excluded_dirs, ["unopened/private"]);
            assert!(!saved.st.tasks[0].wants_running());
        });
    }

    #[test]
    fn task_ui_editor_shows_transition_settings_and_locks_unscanned_roots() {
        isolated("task_ui_editor_shows_transition_settings_and_locks_unscanned_roots", || {
            let mut app = fixture();
            app.restarting.insert(71);
            app.begin_edit(71);
            assert_eq!(app.editing, Some(71));
            assert!(app.apply_edit().is_err());
            app.restarting.clear();
            app.st.tasks[0].is_init_sync = false;
            app.draft.pc_path = "/tmp/another-root".into();
            assert!(app.apply_edit().is_err());
            assert_eq!(app.st.tasks[0].pc_path, "/tmp/editor-fixture");
            assert_eq!(app.st.tasks[0].nas_id, 1);
        });
    }
}

impl App {
    /// Open settings without changing the task intent; saving checks the worker state.
    pub(super) fn begin_edit(&mut self, id: u32) {
        let Some(task) = self
            .st
            .tasks
            .iter()
            .find(|t| t.id == id)
            .map(super::task_summary)
        else {
            return;
        };
        if self.shutting_down {
            return;
        }
        self.wizard = Default::default();
        self.select_wizard_account(Some(task.nas_id));
        self.draft = super::Draft {
            name: task.name.clone(),
            mode: task.mode,
            nas_path: task.nas_path.clone(),
            pc_path: task.pc_path.clone(),
            open_cloud: task.open_cloud,
            preserve_remote_originals: task.preserve_remote_originals,
            conflict_preference: task.conflict_preference,
            filter: task.filter.clone(),
            cache_limit_mib: task.cache_limit_mib,
        };
        self.wizard.selection_roots = Some((task.pc_path.clone(), task.nas_path.clone()));
        self.editing = Some(id);
        let filter = FilterEditor::new(&task.filter, task.mode == Mode::UploadOnly);
        self.editor = EditorState {
            initial: Some(self.draft.clone()),
            initial_filter: filter.apply().ok(),
            filter: Some(filter),
            ..Default::default()
        };
    }

    fn cancel_edit(&mut self) {
        self.picker = None;
        self.wizard = Default::default();
        self.editing = None;
        self.editor = Default::default();
    }

    fn apply_edit(&mut self) -> Result<(), String> {
        if let Some(mut filter) = self.editor.filter.take() {
            filter.collect_extensions();
            let value = filter.apply().map_err(|key| self.t(key));
            self.editor.filter = Some(filter);
            self.draft.filter = value?;
        }
        self.validate_selected_access()?;
        let id = self.editing.ok_or("no task is being edited")?;
        let name = self.draft.name.trim().to_owned();
        if name.is_empty() {
            return Err(self.t("validate.enterTaskName"));
        }
        if name.chars().count() > crate::model::TASK_NAME_MAX {
            return Err(self.t("error.taskNameTooLong"));
        }
        if self.st.tasks.iter().any(|t| t.id != id && t.name == name) {
            return Err(i18n::tf(
                self.lang,
                "task.nameExistsWithName",
                &[("name", &name)],
            ));
        }
        if self.draft.pc_path.trim().is_empty() {
            return Err(self.t("validate.selectPcPath"));
        }
        if self.draft.nas_path.trim().is_empty() {
            return Err(self.t("validate.selectNasPath"));
        }
        let index = self
            .st
            .tasks
            .iter()
            .position(|t| t.id == id)
            .ok_or("task no longer exists")?;
        if !self.task_editable(&self.st.tasks[index]) {
            return Err(self.t("ui.pauseToChange"));
        }
        // Validate the updated task against every other task before touching the saved state.
        let previous = self.st.tasks[index].clone();
        let mut updated = previous.clone();
        updated.name = name;
        updated.mode = self.draft.mode;
        // The ledger and cache are bound to the original pair of folders.
        let pc_path = self.draft.pc_path.trim().to_owned();
        let nas_path = self.draft.nas_path.trim().to_owned();
        if pc_path != previous.pc_path || nas_path != previous.nas_path {
            return Err(self.t("ui.pathsLocked"));
        }
        updated.pc_path = pc_path;
        updated.nas_path = nas_path;
        updated.open_cloud = self.draft.open_cloud && self.draft.mode != Mode::UploadOnly;
        updated.preserve_remote_originals =
            self.draft.preserve_remote_originals && self.draft.mode != Mode::DownloadOnly;
        updated.conflict_preference = self.draft.conflict_preference;
        updated.filter = self.draft.filter.clone();
        updated.cache_limit_mib = self.draft.cache_limit_mib;
        crate::tasks::validate_tasks_with_network_policy(&updated, &self.st.tasks, self.st.settings.reject_network_sync_roots)?;
        // Recreate the worker on resume so new events use the updated task name.
        let engine_changed = updated.name != previous.name
            || updated.mode != previous.mode
            || updated.pc_path != previous.pc_path
            || updated.nas_path != previous.nas_path
            || updated.open_cloud != previous.open_cloud
            || updated.conflict_preference != previous.conflict_preference
            || updated.preserve_remote_originals != previous.preserve_remote_originals
            || updated.cache_limit_mib != previous.cache_limit_mib
            || serde_json::to_value(&updated.filter).ok()
                != serde_json::to_value(&previous.filter).ok();
        self.st.tasks[index] = updated;
        if let Err(error) = self.write_tasks() {
            self.st.tasks[index] = previous;
            return Err(error);
        }
        if engine_changed && self.manager.contains(id) {
            if let Err(error) = self.manager.send(id, crate::tasks::Command::Stop) {
                self.st.tasks[index] = previous;
                return Err(match self.write_tasks() {
                    Ok(()) => error,
                    Err(rollback) => format!("{error}\n{rollback}"),
                });
            }
            self.restarting.insert(id);
        }
        self.cancel_edit();
        self.toast(self.t("edit.savedPaused"));
        Ok(())
    }

    /// A paused task stopped so edited settings take effect. Restart it only
    /// if the user resumed it while the previous worker was still exiting.
    pub(super) fn edit_worker_stopped(&mut self, id: u32) {
        if self.restarting.remove(&id)
            && self
                .st
                .tasks
                .iter()
                .any(|t| t.id == id && t.wants_running())
        {
            self.run_real_scan(id);
        }
    }

    fn edit_dirty(&self) -> bool {
        let Some(initial) = &self.editor.initial else {
            return false;
        };
        let d = &self.draft;
        initial.name != d.name
            || initial.mode != d.mode
            || initial.pc_path != d.pc_path
            || initial.nas_path != d.nas_path
            || initial.open_cloud != d.open_cloud
            || initial.preserve_remote_originals != d.preserve_remote_originals
            || initial.conflict_preference != d.conflict_preference
            || initial.cache_limit_mib != d.cache_limit_mib
            || serde_json::to_value(&initial.filter).ok() != serde_json::to_value(&d.filter).ok()
            || self.editor.filter.as_ref().is_some_and(|filter| {
                filter.has_pending_extensions()
                    || filter.apply().map_or(true, |value| {
                        serde_json::to_value(value).ok()
                            != self
                                .editor
                                .initial_filter
                                .as_ref()
                                .and_then(|filter| serde_json::to_value(filter).ok())
                    })
            })
    }
    fn request_edit_close(&mut self) {
        if self.edit_dirty() {
            self.editor.confirm_close = true;
        } else {
            self.cancel_edit();
        }
    }
    pub(super) fn draw_task_editor(&mut self, ctx: &egui::Context) {
        let Some(id) = self.editing else { return };
        let Some(task) = self
            .st
            .tasks
            .iter()
            .find(|t| t.id == id)
            .map(super::task_summary)
        else {
            self.cancel_edit();
            return;
        };
        let editable = self.task_editable(&task);
        if self.editor.waiting_for_pause && editable {
            let tab = self.editor.tab;
            self.begin_edit(id);
            self.editor.tab = tab;
        }
        let p = self.palette(ctx);
        let screen = ctx.screen_rect();
        let nav = if screen.width() < 690. { 44. } else { 0. };
        let size = vec2(
            (screen.width() - 20.).min(680.),
            (screen.height() - nav - 16.).min(600.),
        );
        let compact = size.x < 530.;
        let title = format!("{} - {}", self.t("task.edit"), task.name);
        egui::Window::new(&title)
            .id(egui::Id::new("task-editor"))
            .title_bar(false)
            .collapsible(false)
            .interactable(!self.editor.confirm_close)
            .resizable(false)
            .movable(false)
            .frame(modal_frame(&p))
            .anchor(Align2::CENTER_CENTER, vec2(0., nav / 2.))
            .fixed_size(size)
            .show(ctx, |ui| {
                let (outer, _) = ui.allocate_exact_size(size, egui::Sense::hover());
                let head = Rect::from_min_size(outer.min, vec2(size.x, 46.));
                ui.painter().text(
                    head.center(),
                    Align2::CENTER_CENTER,
                    &title,
                    egui::FontId::proportional(14.5),
                    p.text,
                );
                let close =
                    Rect::from_center_size(head.right_center() - vec2(24., 0.), vec2(28., 28.));
                let clicked = paint_window_close_button(ui, &p, close, &self.t("ui.close"));
                if clicked
                    || ui.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape))
                {
                    self.request_edit_close();
                }
                ui.painter().hline(
                    head.x_range(),
                    head.bottom(),
                    Stroke::new(1., p.border_subtle),
                );
                let pad = if compact { 14. } else { 22. };
                let inner = outer.shrink2(vec2(pad, 0.));
                let footer =
                    Rect::from_min_max(inner.left_bottom() - vec2(0., 62.), inner.right_bottom());
                let tabs = Rect::from_min_max(
                    pos2(inner.left(), head.bottom() + 8.),
                    pos2(inner.right(), head.bottom() + 48.),
                );
                let mut tab_ui =
                    ui.new_child(egui::UiBuilder::new().id_salt("editor-tabs").max_rect(tabs));
                tab_ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = if compact { 6. } else { 18. };
                    for (index, key) in [
                        "task.settings",
                        "settings.ruleSettings",
                        "settings.selectiveSync",
                    ]
                    .into_iter()
                    .enumerate()
                    {
                        let active = self.editor.tab == index;
                        let response = ui.add(
                            egui::Button::new(
                                RichText::new(self.t(key)).strong().color(if active {
                                    p.text
                                } else {
                                    p.text_dim
                                }),
                            )
                            .frame(false),
                        );
                        if response.clicked() {
                            self.editor.tab = index;
                        }
                        if active {
                            ui.painter().hline(
                                response.rect.x_range(),
                                tabs.bottom() - 1.,
                                Stroke::new(2., p.accent),
                            );
                        }
                    }
                });
                ui.painter().hline(
                    tabs.x_range(),
                    tabs.bottom(),
                    Stroke::new(1., p.border_subtle),
                );
                let body = Rect::from_min_max(
                    pos2(inner.left(), tabs.bottom() + 12.),
                    pos2(inner.right(), footer.top() - 8.),
                );
                let mut content =
                    ui.new_child(egui::UiBuilder::new().id_salt("editor-body").max_rect(body));
                egui::ScrollArea::vertical()
                    .id_salt(("editor-tab", self.editor.tab))
                    .auto_shrink([false, false])
                    .show(&mut content, |ui| {
                        if !editable {
                            ui.label(RichText::new(self.t("edit.readOnly")).color(p.text_dim));
                            ui.label(self.t(self.manager.display_status(id, task.status).label_key()));
                            if ui
                                .add_enabled(
                                    !self.task_busy(id),
                                    egui::Button::new(self.t("edit.pause")),
                                )
                                .clicked()
                            {
                                self.pause_task(id);
                                self.editor.waiting_for_pause = true;
                            }
                            ui.add_space(8.);
                        }
                        ui.add_enabled_ui(editable, |ui| {
                            if self.editor.tab == 0 {
                                self.editor_fields(ui, &p, compact);
                            } else if let Some(mut filter) = self.editor.filter.take() {
                                self.embedded_filter(ui, &p, &mut filter, self.editor.tab == 2);
                                self.editor.filter = Some(filter);
                            }
                        });
                        if !self.wizard.error.is_empty() {
                            ui.colored_label(p.danger, &self.wizard.error);
                        }
                    });
                ui.painter().hline(
                    outer.x_range(),
                    footer.top(),
                    Stroke::new(1., p.border_subtle),
                );
                let mut bar = ui.new_child(
                    egui::UiBuilder::new()
                        .id_salt("editor-footer")
                        .max_rect(footer),
                );
                bar.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    ui.spacing_mut().item_spacing.x = 8.;
                    if ui
                        .add_enabled_ui(editable, |ui| {
                            button(ui, &p, self.t("common.confirm"), true, compact)
                        })
                        .inner
                        .clicked()
                    {
                        if let Err(error) = self.apply_edit() {
                            self.wizard.error = error;
                        }
                    }
                    if button(ui, &p, self.t("common.cancel"), false, compact).clicked() {
                        self.request_edit_close();
                    }
                });
            });
        if self.editor.confirm_close {
            let width = (screen.width() - 40.0).min(360.0);
            egui::Window::new(self.t("edit.discard"))
                .id(egui::Id::new("discard-task-edit"))
                .order(egui::Order::Foreground)
                .title_bar(false)
                .collapsible(false)
                .resizable(false)
                .movable(false)
                .frame(modal_frame(&p).inner_margin(egui::Margin::same(18.0)))
                .anchor(Align2::CENTER_CENTER, vec2(0., 0.))
                .default_width(width)
                .min_width(width)
                .max_width(width)
                .show(ctx, |ui| {
                    ui.spacing_mut().item_spacing.y = 14.0;
                    ui.label(
                        RichText::new(self.t("edit.discard"))
                            .size(15.0)
                            .strong()
                            .color(p.text),
                    );
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        ui.spacing_mut().item_spacing.x = 8.0;
                        if danger_button(ui, &p, self.t("edit.discardButton"), true, vec2(0.0, 30.0))
                            .on_hover_cursor(egui::CursorIcon::PointingHand)
                            .clicked()
                        {
                            self.cancel_edit();
                        }
                        if secondary_button(ui, &p, self.t("edit.keep"), vec2(0.0, 30.0))
                            .on_hover_cursor(egui::CursorIcon::PointingHand)
                            .clicked()
                        {
                            self.editor.confirm_close = false;
                        }
                    });
                });
        }
    }
    fn editor_fields(&mut self, ui: &mut egui::Ui, p: &Palette, compact: bool) {
        labeled(ui, self.t("task.name"), compact, |ui| {
            ui.horizontal(|ui| {
                let width = (ui.available_width() - 65.).max(80.);
                ui.add(
                    egui::TextEdit::singleline(&mut self.draft.name)
                        .id_salt("edit-task-name")
                        .char_limit(crate::model::TASK_NAME_MAX)
                        .margin(egui::Margin::symmetric(10., 6.))
                        .desired_width(width),
                );
                ui.label(
                    RichText::new(format!("{} / 32", self.draft.name.chars().count()))
                        .color(p.text_dim),
                );
            });
        });
        ui.add_space(14.);
        ui.label(RichText::new(self.t("task.mode")).strong());
        ui.add_space(6.);
        let width = (ui.available_width() - 16.) / 3.;
        let previous = self.draft.mode;
        ui.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 8.;
            for mode in [Mode::TwoWay, Mode::DownloadOnly, Mode::UploadOnly] {
                if mode_card(
                    ui,
                    p,
                    mode,
                    self.draft.mode,
                    self.lang,
                    width,
                    if compact { 90. } else { 126. },
                ) {
                    self.draft.mode = mode;
                }
            }
        });
        if previous != self.draft.mode {
            if self.draft.mode == Mode::UploadOnly {
                self.draft.open_cloud = false;
            }
            if self.draft.mode == Mode::DownloadOnly {
                self.draft.preserve_remote_originals = false;
            }
            if let Some(filter) = &mut self.editor.filter {
                filter.set_local(self.draft.mode == Mode::UploadOnly);
            }
        }
        ui.add_space(6.);
        ui.label(
            RichText::new(self.t(&format!("{}.desc", self.draft.mode.label_key())))
                .color(p.text_dim),
        );
        ui.separator();
        let label = self.t("task.typedetails");
        ui.add_enabled_ui(self.draft.mode != Mode::UploadOnly, |ui| {
            checkbox(ui, p, &mut self.draft.open_cloud, label)
        });
        ui.add_space(8.);
        if let Some(account) = self.accounts.iter().find(|account| Some(account.id) == self.wizard.account) {
            ui.label(format!("{} · {}", account.form.username, account.form.address));
        }
        for (key, path) in [
            ("task.path.pc", &self.draft.pc_path),
            ("task.path.nas", &self.draft.nas_path),
        ] {
            ui.horizontal_wrapped(|ui| {
                ui.label(RichText::new(self.t(key)).color(p.text_dim));
                ui.label(path).on_hover_text(path);
            });
        }
        ui.label(
            RichText::new(self.t("ui.pathsLocked"))
                .size(11.)
                .color(p.text_dim),
        );
        egui::CollapsingHeader::new(self.t("edit.more")).show(ui, |ui| {
            ui.add_enabled_ui(self.draft.mode != Mode::DownloadOnly, |ui| {
                self.conflict_preference_field(ui);
                let label = self.t("ui.preserveRemote");
                checkbox(ui, p, &mut self.draft.preserve_remote_originals, label)
                    .on_hover_text(self.t("ui.preserveRemoteHint"));
            });
            if self.draft.mode == Mode::DownloadOnly {
                ui.weak(self.t("edit.downloadOptions"));
            }
            ui.add_enabled_ui(self.draft.open_cloud, |ui| {
                ui.horizontal_wrapped(|ui| {
                    ui.label(self.t("cache.limit"));
                    ui.add(egui::DragValue::new(&mut self.draft.cache_limit_mib).suffix(" MiB"));
                });
            });
            if !self.draft.open_cloud {
                ui.weak(self.t("edit.cacheOptions"));
            }
            if let Some(usage) = self.editing.and_then(|id| self.cache_usage.get(&id)) {
                ui.label(i18n::tf(self.lang, "cache.usage", &[
                    ("clean", &crate::model::human_bytes(usage.clean)),
                    ("protected", &crate::model::human_bytes(usage.protected)),
                    ("backup", &crate::model::human_bytes(usage.backups)),
                    ("recovery", &crate::model::human_bytes(usage.recovery)),
                ]));
                if usage.whole_file_preview {
                    ui.weak(self.t("cache.fullPreview"));
                }
            } else if self.draft.open_cloud {
                ui.weak(self.t("cache.notObserved"));
            }
        });
    }
}
