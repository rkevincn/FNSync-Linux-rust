//! Edit an existing task's name, mode, sync folders and filter rules.
//!
//! Editing requires the task to be paused. The task keeps its id, account,
//! baseline and cache; only the user-visible settings change, and the worker is
//! recreated the next time the task resumes.
use super::wizard::{button, checkbox, labeled, FilterEditor};
use super::App;
use crate::i18n;
use crate::model::Mode;
use crate::theme::{draw_divider, modal_frame, paint_window_close_button, Palette};
use egui::{pos2, vec2, Align2, Rect, RichText, Rounding, Stroke};

impl App {
    /// Open the editor for `id`. The caller has already checked that it is paused.
    pub(super) fn begin_edit(&mut self, id: u32) {
        let Some(task) = self.st.tasks.iter().find(|t| t.id == id).cloned() else {
            return;
        };
        if !self.task_editable(&task) { return; }
        self.draft = super::Draft {
            name: task.name.clone(),
            mode: task.mode,
            nas_path: task.nas_path.clone(),
            pc_path: task.pc_path.clone(),
            open_cloud: task.open_cloud,
            preserve_remote_originals: task.preserve_remote_originals,
            conflict_preference: task.conflict_preference,
            filter: task.filter.clone(),
        };
        self.wizard = Default::default();
        self.select_wizard_account(task.nas_id);
        self.wizard.selection_roots = Some((task.pc_path.clone(), task.nas_path.clone()));
        self.picker = None;
        self.editing = Some(id);
    }

    fn cancel_edit(&mut self) {
        self.picker = None;
        self.wizard = Default::default();
        self.editing = None;
    }

    fn apply_edit(&mut self) -> Result<(), String> {
        let id = self.editing.ok_or("no task is being edited")?;
        let name = self.draft.name.trim().to_owned();
        if name.is_empty() {
            return Err(self.t("validate.enterTaskName"));
        }
        if name.chars().count() > crate::model::TASK_NAME_MAX {
            return Err(self.t("error.taskNameTooLong"));
        }
        if self.st.tasks.iter().any(|t| t.id != id && t.name == name) {
            return Err(i18n::tf(self.lang, "task.nameExistsWithName", &[("name", &name)]));
        }
        if self.draft.pc_path.trim().is_empty() {
            return Err(self.t("validate.selectPcPath"));
        }
        if self.draft.nas_path.trim().is_empty() {
            return Err(self.t("validate.selectNasPath"));
        }
        let index = self.st.tasks.iter().position(|t| t.id == id).ok_or("task no longer exists")?;
        if !self.task_editable(&self.st.tasks[index]) { return Err(self.t("ui.pauseToChange")); }
        // Validate the updated task against every other task before touching the saved state.
        let previous = self.st.tasks[index].clone();
        let mut updated = previous.clone();
        updated.name = name;
        updated.mode = self.draft.mode;
        // The ledger and cache are bound to the original pair of folders.
        let pc_path = self.draft.pc_path.trim().to_owned();
        let nas_path = self.draft.nas_path.trim().to_owned();
        if (pc_path != previous.pc_path || nas_path != previous.nas_path) && previous.is_init_sync {
            return Err(self.t("ui.pathsLocked"));
        }
        updated.pc_path = pc_path;
        updated.nas_path = nas_path;
        updated.open_cloud = self.draft.open_cloud && self.draft.mode != Mode::UploadOnly;
        updated.preserve_remote_originals =
            self.draft.preserve_remote_originals && self.draft.mode != Mode::DownloadOnly;
        updated.conflict_preference = self.draft.conflict_preference;
        updated.filter = self.draft.filter.clone();
        crate::tasks::validate_tasks(&updated, &self.st.tasks)?;
        // Name-only edits keep the paused worker. Anything the engine reads is
        // picked up by the worker created the next time the task resumes.
        let engine_changed = updated.mode != previous.mode
            || updated.pc_path != previous.pc_path || updated.nas_path != previous.nas_path
            || updated.open_cloud != previous.open_cloud
            || updated.conflict_preference != previous.conflict_preference
            || updated.preserve_remote_originals != previous.preserve_remote_originals
            || serde_json::to_value(&updated.filter).ok() != serde_json::to_value(&previous.filter).ok();
        self.st.tasks[index] = updated;
        self.write_tasks()?;
        if engine_changed && self.manager.contains(id) {
            self.manager.send(id, crate::tasks::Command::Stop)?;
            self.restarting.insert(id);
        }
        self.cancel_edit();
        self.toast(self.t("ui.editApplied"));
        Ok(())
    }

    /// A paused task stopped so edited settings take effect. Restart it only
    /// if the user resumed it while the previous worker was still exiting.
    pub(super) fn edit_worker_stopped(&mut self, id: u32) {
        if self.restarting.remove(&id)
            && self.st.tasks.iter().any(|t| t.id == id && t.wants_running())
        {
            self.run_real_scan(id);
        }
    }

    pub(super) fn draw_task_editor(&mut self, ctx: &egui::Context) {
        let p = self.palette(ctx);
        let Some(id) = self.editing else { return };
        let paused = self
            .st
            .tasks
            .iter()
            .any(|t| t.id == id && self.task_editable(t));
        if !paused {
            // The task was resumed from elsewhere; editing is no longer safe.
            self.cancel_edit();
            return;
        }
        let covered = self.wizard.filter_open() || self.picker.is_some();
        let screen = ctx.screen_rect();
        let nav_space = if screen.width() < 690. { 44. } else { 0. };
        let size = vec2(
            (screen.width() - 20.0).min(646.0),
            (screen.height() - nav_space - 16.0).min(560.0),
        );
        let compact = size.x < 530.0;
        let title = self.t("task.edit");
        let frame = modal_frame(&p);
        egui::Window::new(&title)
            .id(egui::Id::new("task-editor"))
            .order(egui::Order::Middle)
            .interactable(!covered)
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .movable(false)
            .frame(frame)
            .anchor(Align2::CENTER_CENTER, vec2(0.0, nav_space / 2.0))
            .fixed_size(size)
            .show(ctx, |ui| {
                ui.scope_builder(super::dialog_background(covered), |ui| {
                    let (outer, _) = ui.allocate_exact_size(size, egui::Sense::hover());
                    let head = Rect::from_min_size(outer.min, vec2(size.x, 46.0));
                    ui.painter().text(
                        head.center(),
                        Align2::CENTER_CENTER,
                        title,
                        egui::FontId::proportional(14.5),
                        p.text,
                    );
                    let close = Rect::from_center_size(
                        head.right_center() - vec2(24.0, 0.0),
                        vec2(28.0, 28.0),
                    );
                    let mut close_clicked =
                        paint_window_close_button(ui, &p, close, &self.t("ui.close"));
                    if !covered
                        && ui.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape))
                    {
                        close_clicked = true;
                    }
                    ui.painter().hline(
                        head.left()..=head.right(),
                        head.bottom(),
                        Stroke::new(1.0_f32, p.border_subtle),
                    );
                    if close_clicked {
                        self.cancel_edit();
                        return;
                    }
                    let pad = if compact { 14.0 } else { 22.0 };
                    let inner = outer.shrink2(vec2(pad, 0.0));
                    let footer = Rect::from_min_max(
                        inner.left_bottom() - vec2(0.0, 62.0),
                        inner.right_bottom(),
                    );
                    let body = Rect::from_min_max(
                        pos2(inner.left(), head.bottom() + 14.0),
                        pos2(inner.right(), footer.top() - 8.0),
                    );
                    let mut content = ui.new_child(
                        egui::UiBuilder::new()
                            .id_salt("task-editor-body")
                            .max_rect(body),
                    );
                    egui::ScrollArea::vertical()
                        .id_salt("task-editor-scroll")
                        .auto_shrink([false, false])
                        .show(&mut content, |ui| {
                            self.editor_fields(ui, &p, compact);
                            if !self.wizard.error.is_empty() {
                                ui.add_space(6.0);
                                ui.colored_label(p.danger, &self.wizard.error);
                            }
                        });
                    ui.painter().hline(
                        outer.left()..=outer.right(),
                        footer.top(),
                        Stroke::new(1.0_f32, p.border_subtle),
                    );
                    let mut bar = ui.new_child(
                        egui::UiBuilder::new()
                            .id_salt("task-editor-footer")
                            .max_rect(footer),
                    );
                    bar.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        ui.spacing_mut().item_spacing.x = 8.0;
                        if button(ui, &p, self.t("common.save"), true, compact).clicked() {
                            if let Err(error) = self.apply_edit() {
                                self.wizard.error = error;
                            }
                        }
                        if button(ui, &p, self.t("settings.filterRules"), false, compact).clicked()
                        {
                            self.wizard.filter = Some(FilterEditor::new(
                                &self.draft.filter,
                                self.draft.mode == Mode::UploadOnly
                                    || self.draft.nas_path.trim().is_empty(),
                            ));
                        }
                        if button(ui, &p, self.t("common.cancel"), false, compact).clicked() {
                            self.cancel_edit();
                        }
                    });
                });
            });
    }

    fn editor_fields(&mut self, ui: &mut egui::Ui, p: &Palette, compact: bool) {
        let title = self.t("task.name");
        labeled(ui, title, compact, |ui| {
            let hint = self.t("validate.enterTaskName");
            ui.add(
                egui::TextEdit::singleline(&mut self.draft.name)
                    .id_salt("edit-task-name")
                    .char_limit(crate::model::TASK_NAME_MAX)
                    .margin(egui::Margin::symmetric(10.0, 6.0))
                    .desired_width(ui.available_width())
                    .hint_text(RichText::new(hint).color(p.text_dim)),
            );
        });
        ui.add_space(12.0);
        ui.label(
            RichText::new(self.t("task.mode"))
                .size(13.0)
                .strong()
                .color(p.text),
        );
        ui.add_space(4.0);
        egui::Frame::none()
            .fill(p.panel)
            .stroke(Stroke::new(1.0_f32, p.border))
            .rounding(Rounding::same(8.0))
            .inner_margin(egui::Margin::same(3.0))
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                let width = ((ui.available_width() - 8.0) / 3.0).max(60.0);
                ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = 4.0;
                    for mode in [Mode::TwoWay, Mode::UploadOnly, Mode::DownloadOnly] {
                        let selected = mode == self.draft.mode;
                        let text = RichText::new(self.t(mode.label_key())).color(if selected {
                            p.on_accent
                        } else {
                            p.text
                        });
                        if ui
                            .add(
                                egui::Button::new(text)
                                    .fill(if selected {
                                        p.accent
                                    } else {
                                        egui::Color32::TRANSPARENT
                                    })
                                    .stroke(Stroke::NONE)
                                    .rounding(6.0)
                                    .min_size(vec2(width, 32.0)),
                            )
                            .on_hover_cursor(egui::CursorIcon::PointingHand)
                            .clicked()
                        {
                            self.draft.mode = mode;
                            if mode == Mode::UploadOnly {
                                self.draft.open_cloud = false;
                            }
                            if mode == Mode::DownloadOnly {
                                self.draft.preserve_remote_originals = false;
                            }
                        }
                    }
                });
            });
        ui.add_space(4.0);
        ui.label(
            RichText::new(self.t(&format!("{}.desc", self.draft.mode.label_key())))
                .size(12.0)
                .color(p.text_dim),
        );
        ui.add_space(10.0);
        draw_divider(ui, p);
        ui.add_space(10.0);
        egui::Frame::none()
            .fill(p.panel)
            .stroke(Stroke::new(1.0_f32, p.border_subtle))
            .rounding(Rounding::same(8.0))
            .inner_margin(egui::Margin::symmetric(12.0, 9.0))
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 6.0;
                for (key, value) in [
                    ("task.path.pc", self.draft.pc_path.clone()),
                    ("task.path.nas", self.draft.nas_path.clone()),
                ] {
                    ui.horizontal(|ui| {
                        ui.label(
                            RichText::new(self.t(key))
                                .size(12.0)
                                .color(p.text_dim),
                        );
                        ui.add(
                            egui::Label::new(RichText::new(&value).size(12.5).color(p.text))
                                .truncate(),
                        )
                        .on_hover_text(&value);
                    });
                }
                ui.label(
                    RichText::new(self.t("ui.pathsLocked"))
                        .size(11.0)
                        .color(p.text_dim),
                );
            });
        ui.add_space(10.0);
        let enabled = self.draft.mode != Mode::UploadOnly;
        let oc_label = self.t("task.typedetails");
        ui.add_enabled_ui(enabled, |ui| {
            checkbox(ui, p, &mut self.draft.open_cloud, oc_label)
        })
        .inner
        .on_disabled_hover_text(self.t("ui.onDemandModes"));
        if self.draft.mode != Mode::DownloadOnly {
            self.conflict_preference_field(ui);
            let pr_label = self.t("ui.preserveRemote");
            checkbox(ui, p, &mut self.draft.preserve_remote_originals, pr_label)
                .on_hover_text(self.t("ui.preserveRemoteHint"));
        }
        ui.add_space(8.0);
        let filter = &self.draft.filter;
        ui.label(
            RichText::new(format!(
                "{} · {}",
                self.t("settings.ruleSettings"),
                filter.extensions().join(", ")
            ))
            .size(11.5)
            .color(p.text_dim),
        );
        if !filter.excluded_dirs.is_empty() {
            ui.label(
                RichText::new(format!(
                    "{} · {}",
                    self.t("settings.selectiveSync"),
                    filter.excluded_dirs.join(", ")
                ))
                .size(11.5)
                .color(p.text_dim),
            );
        }
    }
}

