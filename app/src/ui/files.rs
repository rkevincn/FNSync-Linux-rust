//! Task file snapshots displayed in independent native windows.
use super::{App, Palette};
use crate::{
    i18n,
    model::{human_bytes, LocalFile, Task},
    theme::{draw_divider, panel_frame, pill, secondary_button},
};
use egui::{vec2, Align, Layout, RichText, Rounding, Sense, Stroke};
use std::{path::Path, sync::Arc};

/// The list a task holds was verified by an earlier round while its worker is
/// starting or rechecking: it is shown, and marked as not verified yet.
fn verifying(status: crate::model::Status) -> bool {
    matches!(status, crate::model::Status::Checking | crate::model::Status::Connecting)
}

/// The task card's wording for the file list it already holds.
pub(super) fn known_files_key(task: &Task) -> &'static str {
    match (task.is_init_sync, verifying(task.status)) {
        (false, _) => "files.pending",
        (true, true) => "files.knownVerifying",
        (true, false) => "files.knownCount",
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Filter {
    #[default]
    All,
    Local,
    Cloud,
}
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Sort {
    #[default]
    Name,
    Directory,
    Size,
    State,
}

pub(super) struct FileWindow {
    snapshot: Arc<[LocalFile]>,
    known: bool,
    query: String,
    filter: Filter,
    sort: Sort,
    descending: bool,
    rows: Vec<usize>,
    changed: bool,
    widths: [f32; 5],
    focus: bool,
    pub(super) error: Option<String>,
}
impl FileWindow {
    fn new(task: &Task) -> Self {
        Self {
            snapshot: task.local.clone().into(),
            known: task.is_init_sync,
            query: String::new(),
            filter: Filter::All,
            sort: Sort::Name,
            descending: false,
            rows: Vec::new(),
            changed: true,
            widths: [210., 300., 100., 115., 120.],
            focus: true,
            error: None,
        }
    }
    /// What the shown rows are: the last verified list, or that same list
    /// while the task verifies it again.
    fn origin(&self, status: crate::model::Status) -> &'static str {
        if !self.known { "files.notChecked" }
        else if verifying(status) { "files.verifying" }
        else { "files.snapshot" }
    }
    pub(super) fn update(&mut self, files: &[LocalFile], known: bool) {
        if self.snapshot.len() != files.len()
            || self.snapshot.iter().zip(files).any(|(a, b)| {
                a.path != b.path || a.size != b.size || a.placeholder != b.placeholder
            })
        {
            self.snapshot = files.to_vec().into();
            self.changed = true;
        }
        self.known = known;
    }
    fn refresh_rows(&mut self) {
        if !self.changed {
            return;
        }
        let query = self.query.trim().to_lowercase();
        self.rows = self
            .snapshot
            .iter()
            .enumerate()
            .filter(|(_, file)| {
                (self.filter == Filter::All || (self.filter == Filter::Cloud) == file.placeholder)
                    && (query.is_empty() || file.path.to_lowercase().contains(&query))
            })
            .map(|(index, _)| index)
            .collect();
        let files = &self.snapshot;
        let sort = self.sort;
        self.rows.sort_by_cached_key(|index| {
            let file = &files[*index];
            let path = Path::new(&file.path);
            let label = match sort {
                Sort::Name => path
                    .file_name()
                    .map(|s| s.to_string_lossy().to_lowercase())
                    .unwrap_or_default(),
                Sort::Directory => path
                    .parent()
                    .and_then(Path::to_str)
                    .unwrap_or("")
                    .to_lowercase(),
                _ => String::new(),
            };
            (
                if sort == Sort::State {
                    u8::from(file.placeholder)
                } else {
                    0
                },
                if sort == Sort::Size { file.size } else { 0 },
                label,
                file.path.to_lowercase(),
            )
        });
        if self.descending {
            self.rows.reverse();
        }
        self.changed = false;
    }
    fn draw(
        &mut self,
        ui: &mut egui::Ui,
        task: &Task,
        p: &Palette,
        lang: i18n::Lang,
        active: bool,
        can_recheck: bool,
    ) -> Vec<Action> {
        let t = |key| i18n::t(lang, key);
        let mut actions = Vec::new();
        panel_frame(p).show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal_wrapped(|ui| {
                ui.spacing_mut().item_spacing = vec2(8., 6.);
                self.changed |= ui
                    .add(
                        egui::TextEdit::singleline(&mut self.query)
                            .hint_text(RichText::new(t("files.search")).color(p.text_dim))
                            .margin(egui::Margin::symmetric(10., 6.))
                            .desired_width(250.),
                    )
                    .changed();
                egui::Frame::none()
                    .fill(p.card)
                    .stroke(Stroke::new(1.0_f32, p.border))
                    .rounding(Rounding::same(7.))
                    .inner_margin(egui::Margin::same(2.5))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            ui.spacing_mut().item_spacing.x = 2.;
                            for (value, key) in [
                                (Filter::All, "files.all"),
                                (Filter::Local, "ui.onDiskTag"),
                                (Filter::Cloud, "ui.placeholderTag"),
                            ] {
                                let selected = self.filter == value;
                                let btn = egui::Button::new(
                                    RichText::new(t(key)).size(12.).color(if selected {
                                        p.on_accent
                                    } else {
                                        p.text
                                    }),
                                )
                                .fill(if selected {
                                    p.accent
                                } else {
                                    egui::Color32::TRANSPARENT
                                })
                                .stroke(Stroke::NONE)
                                .rounding(5.)
                                .min_size(vec2(48., 24.));
                                if ui
                                    .add(btn)
                                    .on_hover_cursor(egui::CursorIcon::PointingHand)
                                    .clicked()
                                    && !selected
                                {
                                    self.filter = value;
                                    self.changed = true;
                                }
                            }
                        });
                    });
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    ui.spacing_mut().item_spacing.x = 8.;
                    if secondary_button(ui, p, t("task.openLocalFolder"), vec2(0., 28.))
                        .on_hover_cursor(egui::CursorIcon::PointingHand)
                        .clicked()
                    {
                        actions.push(Action::Folder);
                    }
                    if ui
                        .add_enabled_ui(can_recheck, |ui| {
                            secondary_button(ui, p, t("task.recheck"), vec2(0., 28.))
                        })
                        .inner
                        .clicked()
                    {
                        actions.push(Action::Recheck);
                    }
                });
            });
        });
        ui.add_space(6.);
        ui.horizontal_wrapped(|ui| {
            ui.spacing_mut().item_spacing.x = 8.;
            pill(
                ui,
                &t(task.status.label_key()),
                task.status.color(p),
                task.status.soft_bg(p),
            );
            ui.label(
                RichText::new(t(self.origin(task.status)))
                .size(12.)
                .color(p.text_secondary),
            );
            ui.label(
                RichText::new(format!("{} · {}", task.pc_path, task.nas_path))
                    .size(11.5)
                    .color(p.text_dim),
            );
        });
        if let Some(error) = &self.error {
            ui.colored_label(p.danger, error);
        }
        self.refresh_rows();
        ui.add_space(6.);
        let footer = 30.;
        let height = (ui.available_height() - footer).max(60.);
        let mut widths = self.widths;
        let extra = (ui.available_width() - widths.iter().sum::<f32>() - 2.).max(0.);
        widths[0] += extra * 0.35;
        widths[1] += extra * 0.65;
        egui::Frame::none()
            .fill(p.card)
            .stroke(Stroke::new(1.0_f32, p.border))
            .rounding(Rounding::same(10.))
            .show(ui, |ui| {
                ui.spacing_mut().item_spacing.y = 0.;
                egui::ScrollArea::horizontal()
                    .id_salt("file-columns")
                    .max_height(height)
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        let total_w = widths.iter().sum::<f32>();
                        ui.set_min_width(total_w);
                        let (header, _) =
                            ui.allocate_exact_size(vec2(total_w, 32.), Sense::hover());
                        ui.painter().rect_filled(
                            header,
                            Rounding {
                                nw: 9.,
                                ne: 9.,
                                sw: 0.,
                                se: 0.,
                            },
                            p.panel,
                        );
                        let mut x = header.left();
                        for (col, (key, sort)) in [
                            ("files.name", Some(Sort::Name)),
                            ("files.directory", Some(Sort::Directory)),
                            ("files.size", Some(Sort::Size)),
                            ("files.state", Some(Sort::State)),
                            ("files.actions", None),
                        ]
                        .into_iter()
                        .enumerate()
                        {
                            let rect = egui::Rect::from_min_size(
                                egui::pos2(x, header.top()),
                                vec2(widths[col] - 5., 32.),
                            );
                            let label = if sort == Some(self.sort) {
                                format!("{} {}", t(key), if self.descending { "↓" } else { "↑" })
                            } else {
                                t(key)
                            };
                            let mut response =
                                ui.interact(rect, ui.id().with(("column", col)), Sense::click());
                            if sort.is_some() {
                                response = response.on_hover_cursor(egui::CursorIcon::PointingHand);
                            }
                            ui.painter().text(
                                rect.left_center() + vec2(10., 0.),
                                egui::Align2::LEFT_CENTER,
                                label,
                                egui::FontId::proportional(12.),
                                if sort == Some(self.sort) {
                                    p.text
                                } else {
                                    p.text_dim
                                },
                            );
                            if response.clicked() {
                                if let Some(sort) = sort {
                                    if self.sort == sort {
                                        self.descending = !self.descending;
                                    } else {
                                        self.sort = sort;
                                        self.descending = false;
                                    }
                                    self.changed = true;
                                }
                            }
                            x += widths[col];
                            let divider = egui::Rect::from_center_size(
                                egui::pos2(x, header.center().y),
                                vec2(7., 32.),
                            );
                            let drag = ui
                                .interact(divider, ui.id().with(("resize", col)), Sense::drag())
                                .on_hover_cursor(egui::CursorIcon::ResizeHorizontal);
                            if drag.dragged() {
                                self.widths[col] =
                                    (self.widths[col] + ui.input(|i| i.pointer.delta().x)).max(70.);
                            }
                            ui.painter()
                                .vline(x, header.y_range(), Stroke::new(1.0_f32, p.border_subtle));
                        }
                        draw_divider(ui, p);
                        self.refresh_rows();
                        let rows = &self.rows;
                        let files = &self.snapshot;
                        egui::ScrollArea::vertical()
                            .id_salt("file-rows")
                            .max_height((height - 35.).max(26.))
                            .auto_shrink([false, false])
                            .show_rows(ui, 34., rows.len(), |ui, range| {
                                for row in range {
                                    let file = &files[rows[row]];
                                    ui.push_id(&file.path, |ui| {
                                        ui.horizontal(|ui| {
                                            ui.spacing_mut().item_spacing.x = 0.;
                                            let path = Path::new(&file.path);
                                            let name = path
                                                .file_name()
                                                .map(|s| s.to_string_lossy())
                                                .unwrap_or_default();
                                            let parent =
                                                path.parent().and_then(Path::to_str).unwrap_or("");
                                            for (col, value) in [
                                                name.to_string(),
                                                parent.to_owned(),
                                                human_bytes(file.size),
                                            ]
                                            .into_iter()
                                            .enumerate()
                                            {
                                                ui.allocate_ui_with_layout(
                                                    vec2(widths[col], 32.),
                                                    Layout::left_to_right(Align::Center),
                                                    |ui| {
                                                        ui.set_min_size(vec2(widths[col], 32.));
                                                        ui.set_max_width(widths[col]);
                                                        ui.add_space(10.);
                                                        let text = if col == 2 {
                                                            RichText::new(value)
                                                                .monospace()
                                                                .size(11.5)
                                                                .color(p.text_dim)
                                                        } else {
                                                            RichText::new(value).size(12.).color(
                                                                if col == 0 {
                                                                    p.text
                                                                } else {
                                                                    p.text_secondary
                                                                },
                                                            )
                                                        };
                                                        let response = ui
                                                            .add(egui::Label::new(text).truncate())
                                                            .on_hover_text(&file.path);
                                                        response.context_menu(|ui| {
                                                            if ui.button(t("files.copyPath")).clicked() {
                                                                ui.output_mut(|o| {
                                                                    o.copied_text =
                                                                        file.path.clone()
                                                                });
                                                                ui.close_menu();
                                                            }
                                                        });
                                                    },
                                                );
                                            }
                                            ui.allocate_ui_with_layout(
                                                vec2(widths[3], 32.),
                                                Layout::left_to_right(Align::Center),
                                                |ui| {
                                                    ui.set_min_size(vec2(widths[3], 32.));
                                                    ui.set_max_width(widths[3]);
                                                    ui.add_space(8.);
                                                    let (tag, fg, bg) = if file.placeholder {
                                                        (
                                                            t("ui.placeholderTag"),
                                                            p.accent_text,
                                                            p.accent_soft,
                                                        )
                                                    } else {
                                                        (t("ui.onDiskTag"), p.ok, p.ok_soft)
                                                    };
                                                    pill(ui, &tag, fg, bg);
                                                },
                                            );
                                            ui.allocate_ui_with_layout(
                                                vec2(widths[4], 32.),
                                                Layout::left_to_right(Align::Center),
                                                |ui| {
                                                    ui.set_min_size(vec2(widths[4], 32.));
                                                    ui.add_space(6.);
                                                    ui.spacing_mut().item_spacing.x = 6.;
                                                    if ui
                                                        .add_enabled_ui(
                                                            !file.placeholder || active,
                                                            |ui| {
                                                                secondary_button(
                                                                    ui,
                                                                    p,
                                                                    t("ui.open"),
                                                                    vec2(0., 24.),
                                                                )
                                                            },
                                                        )
                                                        .inner
                                                        .clicked()
                                                    {
                                                        actions.push(Action::Open(
                                                            file.path.clone(),
                                                            file.placeholder,
                                                        ));
                                                    }
                                                    ui.menu_button("⋯", |ui| {
                                                        if ui.button(t("files.copyPath")).clicked() {
                                                            ui.output_mut(|o| {
                                                                o.copied_text = file.path.clone()
                                                            });
                                                            ui.close_menu();
                                                        }
                                                        if task.open_cloud
                                                            && !file.placeholder
                                                            && ui
                                                                .add_enabled(
                                                                    active,
                                                                    egui::Button::new(t(
                                                                        "feature.freeDiskSpace",
                                                                    )),
                                                                )
                                                                .clicked()
                                                        {
                                                            actions.push(Action::Evict(
                                                                file.path.clone(),
                                                            ));
                                                            ui.close_menu();
                                                        }
                                                    });
                                                },
                                            );
                                        });
                                    });
                                }
                            });
                    });
            });
        ui.add_space(4.);
        ui.horizontal(|ui| {
            ui.label(
                RichText::new(if self.known {
                    i18n::tf(
                        lang,
                        "files.count",
                        &[
                            ("shown", &self.rows.len().to_string()),
                            ("total", &self.snapshot.len().to_string()),
                        ],
                    )
                } else {
                    t("files.notChecked")
                })
                .size(12.)
                .color(p.text_dim),
            );
            if self.rows.is_empty() && self.known {
                ui.label(
                    RichText::new(format!(
                        "· {}",
                        t(if self.snapshot.is_empty() {
                            "ui.emptyFiles"
                        } else {
                            "files.noMatches"
                        })
                    ))
                    .size(12.)
                    .color(p.text_secondary),
                );
            }
        });
        actions
    }
}
enum Action {
    Open(String, bool),
    Evict(String),
    Recheck,
    Folder,
}

impl App {
    pub(super) fn open_task_files(&mut self, id: u32) {
        if self.shutting_down || self.deleting.contains(&id) {
            return;
        }
        let Some(task) = self.st.tasks.iter().find(|task| task.id == id) else {
            return;
        };
        self.file_windows
            .entry(id)
            .and_modify(|window| window.focus = true)
            .or_insert_with(|| FileWindow::new(task));
    }
    pub fn file_windows_open(&self) -> bool {
        !self.file_windows.is_empty()
    }
    pub fn draw_file_windows(&mut self, ctx: &egui::Context) {
        let ids: Vec<_> = self.file_windows.keys().copied().collect();
        for id in ids {
            let Some(task) = self
                .st
                .tasks
                .iter()
                .find(|task| task.id == id)
                .map(super::task_summary)
            else {
                self.file_windows.remove(&id);
                continue;
            };
            let mut window = self.file_windows.remove(&id).unwrap();
            let account = self
                .accounts
                .iter()
                .find(|a| a.id == task.nas_id)
                .map(|a| a.form.username.as_str())
                .unwrap_or("NAS");
            let title = format!("{} — {} · {}", self.t("task.files"), task.name, account);
            let viewport = egui::ViewportId::from_hash_of(("task-files", id));
            let active = task.open_cloud
                && task.wants_running()
                && !self.task_busy(id)
                && self.manager.activity(id).is_some_and(|activity| {
                    activity.phase == crate::task_activity::WorkerPhase::Running
                });
            let can_recheck = task.wants_running()
                && !self.task_busy(id)
                && self
                    .manager
                    .activity(id)
                    .is_some_and(|a| a.phase == crate::task_activity::WorkerPhase::Running);
            let lang = self.lang;
            let p = self.palette(ctx);
            let monitor = ctx
                .input(|i| i.viewport().monitor_size)
                .unwrap_or(vec2(1280., 800.));
            let size = vec2(1000., 680.).min(monitor * 0.9);
            let mut closed = false;
            let actions = ctx.show_viewport_immediate(
                viewport,
                egui::ViewportBuilder::default()
                    .with_title(&title)
                    .with_inner_size(size)
                    .with_min_inner_size(vec2(500., 340.))
                    .with_resizable(true)
                    .with_maximize_button(true),
                |ctx, class| {
                    p.apply(ctx);
                    if class != egui::ViewportClass::Embedded
                        && ctx.input(|i| i.viewport().close_requested())
                    {
                        closed = true;
                        return Vec::new();
                    }
                    if ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape)) {
                        closed = true;
                        return Vec::new();
                    }
                    if window.focus {
                        ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
                        window.focus = false;
                    }
                    ctx.request_repaint_after(std::time::Duration::from_millis(250));
                    if class == egui::ViewportClass::Embedded {
                        egui::Window::new(&title)
                            .id(egui::Id::new(("embedded-files", id)))
                            .resizable(true)
                            .default_size(size)
                            .show(ctx, |ui| {
                                window.draw(ui, &task, &p, lang, active, can_recheck)
                            })
                            .and_then(|r| r.inner)
                            .unwrap_or_default()
                    } else {
                        egui::CentralPanel::default()
                            .frame(egui::Frame::none().fill(p.bg).inner_margin(16.))
                            .show(ctx, |ui| {
                                window.draw(ui, &task, &p, lang, active, can_recheck)
                            })
                            .inner
                    }
                },
            );
            for action in actions {
                window.error = None;
                let result = match action {
                    Action::Open(path, true) => {
                        self.manager.send(id, crate::tasks::Command::Open(path))
                    }
                    Action::Open(path, false) => open_local(&task.pc_path, Some(&path)),
                    Action::Evict(path) => {
                        self.manager.send(id, crate::tasks::Command::Evict(path))
                    }
                    Action::Recheck => {
                        self.recheck_task(id);
                        Ok(())
                    }
                    Action::Folder => open_local(&task.pc_path, None),
                };
                if let Err(error) = result {
                    window.error = Some(error);
                }
            }
            if !closed && !self.shutting_down {
                self.file_windows.insert(id, window);
            }
        }
    }
}
pub(super) fn open_local(root: &str, path: Option<&str>) -> Result<(), String> {
    if path.is_some_and(|path| !crate::sync::remote::valid_relative(path)) {
        return Err("Invalid file path".into());
    }
    let base = std::fs::canonicalize(root).map_err(|e| e.to_string())?;
    let target = std::fs::canonicalize(path.map_or_else(|| base.clone(), |path| base.join(path)))
        .map_err(|e| e.to_string())?;
    if !target.starts_with(&base) {
        return Err("File path is outside the sync folder".into());
    }
    std::process::Command::new("xdg-open")
        .arg(target)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map(|_| ())
        .map_err(|e| e.to_string())
}

#[cfg(target_os = "linux")]
pub(super) fn open_directory(path: &std::path::Path) -> Result<(), String> {
    let target = std::fs::canonicalize(path).map_err(|e| e.to_string())?;
    std::process::Command::new("xdg-open")
        .arg(target)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map(|_| ())
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn task_ui_file_windows_reuse_state_and_keep_snapshots_on_pause_and_failure() {
        const CHILD: &str = "FNSYNC_TEST_FILE_WINDOWS";
        if std::env::var_os(CHILD).is_none() {
            let dir = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "ui::files::tests::task_ui_file_windows_reuse_state_and_keep_snapshots_on_pause_and_failure", "--nocapture"])
                .env("XDG_CONFIG_HOME", dir.path()).env(CHILD, "1").status().unwrap();
            assert!(status.success());
            return;
        }
        let mut app = App::new(None);
        app.restore_tasks = false;
        app.st.tasks = [11, 12].into_iter().map(|id| serde_json::from_value(serde_json::json!({
            "id": id, "nas_id": id, "name": format!("task {id}"), "mode": "TwoWay",
            "nas_path": format!("/vol1/1/{id}"), "pc_path": format!("/tmp/files-{id}"),
            "status": "Paused", "run_intent": "paused", "open_cloud": false, "is_init_sync": true,
            "filter": crate::model::Filter::default(), "local": [{"path": format!("{id}/known.txt"), "size": 1, "placeholder": false}], "remote": []
        })).unwrap()).collect();
        app.open_task_files(11);
        app.file_windows.get_mut(&11).unwrap().query = "known".into();
        app.open_task_files(12);
        app.open_task_files(11);
        assert_eq!(app.file_windows.len(), 2);
        assert_eq!(app.file_windows[&11].query, "known");
        assert_eq!(app.file_windows[&12].snapshot[0].path, "12/known.txt");
        for report in [Ok(crate::sync::runner::Report::default()), Err("offline fixture".into())] {
            app.accept_task_event(crate::tasks::Event { id: 11, status: crate::model::Status::Paused,
                report, stopped: false, on_demand: false });
            assert_eq!(app.file_windows[&11].snapshot[0].path, "11/known.txt");
        }
        assert_eq!(app.file_windows[&11].error.as_deref(), Some("offline fixture"));
        app.delete_task(11);
        let ctx = egui::Context::default();
        let _ = ctx.run(Default::default(), |ctx| app.draw_file_windows(ctx));
        assert!(!app.file_windows.contains_key(&11));
        assert!(app.file_windows.contains_key(&12));
        app.begin_shutdown();
        assert!(!app.file_windows_open());
    }

    #[test]
    fn task_ui_large_file_table_draws_visible_rows_and_can_find_the_last_file() {
        let task = Task {
            id: 81,
            nas_id: 1,
            name: "large file fixture".into(),
            mode: crate::model::Mode::TwoWay,
            pc_path: "/tmp/large-files".into(),
            nas_path: "/vol1/1/large-files".into(),
            status: crate::model::Status::Paused,
            run_intent: Some(crate::model::RunIntent::Paused),
            open_cloud: false,
            preserve_remote_originals: false,
            conflict_preference: Default::default(),
            cache_limit_mib: 0,
            is_init_sync: true,
            filter: Default::default(),
            local: (0..10000)
                .map(|i| LocalFile {
                    path: format!("folder/{i:08}.txt"),
                    size: i,
                    placeholder: i % 2 == 1,
                })
                .collect(),
            remote: vec![],
        };
        let mut window = FileWindow::new(&task);
        let ctx = egui::Context::default();
        let output = ctx.run(
            egui::RawInput {
                screen_rect: Some(egui::Rect::from_min_size(
                    egui::Pos2::ZERO,
                    vec2(1000., 680.),
                )),
                ..Default::default()
            },
            |ctx| {
                let p = Palette::for_dark(false);
                p.apply(ctx);
                egui::CentralPanel::default().show(ctx, |ui| {
                    window.draw(ui, &task, &p, i18n::Lang::En, false, false);
                });
            },
        );
        assert_eq!(window.rows.len(), 10000);
        assert!(
            output.shapes.len() < 1000,
            "all file rows were drawn instead of the visible range"
        );
        window.query = "00009999".into();
        window.filter = Filter::Cloud;
        window.changed = true;
        window.refresh_rows();
        assert_eq!(window.rows, [9999]);
        assert_eq!(window.snapshot[window.rows[0]].path, "folder/00009999.txt");
    }
    #[test]
    fn task_ui_file_search_and_sort_preserve_paths_and_refresh_snapshot() {
        let mut window = FileWindow {
            snapshot: vec![
                LocalFile {
                    path: "b/clip.txt".into(),
                    size: 20,
                    placeholder: false,
                },
                LocalFile {
                    path: "a/clip.txt".into(),
                    size: 10,
                    placeholder: true,
                },
                LocalFile {
                    path: "other/data.bin".into(),
                    size: 40,
                    placeholder: false,
                },
            ]
            .into(),
            known: true,
            query: "CLIP".into(),
            filter: Filter::Cloud,
            sort: Sort::Size,
            descending: true,
            rows: vec![],
            changed: true,
            widths: [100.; 5],
            focus: false,
            error: None,
        };
        window.refresh_rows();
        assert_eq!(
            window
                .rows
                .iter()
                .map(|i| window.snapshot[*i].path.as_str())
                .collect::<Vec<_>>(),
            ["a/clip.txt"]
        );
        window.filter = Filter::All;
        window.changed = true;
        window.refresh_rows();
        assert_eq!(window.rows, [0, 1]);
        window.update(
            &[LocalFile {
                path: "new/clip.txt".into(),
                size: 50,
                placeholder: false,
            }],
            true,
        );
        window.refresh_rows();
        assert_eq!(window.snapshot[window.rows[0]].path, "new/clip.txt");
    }

    const FIRST_SCREEN: &str = "FNSYNC_TEST_FIRST_SCREEN";
    fn first_screen_task(on_demand: bool) -> Task {
        Task {
            id: 21,
            nas_id: 21,
            name: "first screen".into(),
            mode: crate::model::Mode::TwoWay,
            nas_path: "/vol1/1/first-screen".into(),
            pc_path: "/tmp/first-screen".into(),
            status: crate::model::Status::Monitoring,
            run_intent: None,
            open_cloud: on_demand,
            preserve_remote_originals: false,
            conflict_preference: Default::default(),
            cache_limit_mib: 0,
            is_init_sync: true,
            filter: Default::default(),
            // What the previous run verified and the application persisted.
            remote: vec![("old/kept.txt".into(), 10)],
            local: vec![LocalFile { path: "old/kept.txt".into(), size: 10, placeholder: on_demand }],
        }
    }

    /// Ordinary and on-demand tasks show the same first screen: the list of
    /// the previous run stays visible and is marked unverified until the first
    /// round of this run replaces it as a whole.
    #[test]
    fn task_ui_first_screen_keeps_the_old_snapshot_marked_verifying_until_the_round_replaces_it() {
        use crate::model::Status;
        use crate::sync::runner::Report;
        if std::env::var_os(FIRST_SCREEN).is_none() {
            let dir = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "ui::files::tests::task_ui_first_screen_keeps_the_old_snapshot_marked_verifying_until_the_round_replaces_it", "--nocapture"])
                .env("XDG_CONFIG_HOME", dir.path()).env(FIRST_SCREEN, "1").status().unwrap();
            assert!(status.success());
            return;
        }
        let file = |path: &str, size: u64, placeholder: bool| LocalFile { path: path.into(), size, placeholder };
        for on_demand in [false, true] {
            let mut app = App::new(None);
            app.restore_tasks = false;
            app.st.tasks = vec![first_screen_task(on_demand)];
            let event = |status, report| crate::tasks::Event { id: 21, status, report, stopped: false, on_demand };
            let task = |app: &App| app.st.tasks[0].clone();
            let rows = |files: &[LocalFile]| files.iter().map(|f| (f.path.clone(), f.size, f.placeholder)).collect::<Vec<_>>();

            // Startup: the previous run's list is shown at once, marked as not
            // yet verified by this run.
            app.accept_task_event(event(Status::Connecting, Ok(Report::default())));
            assert_eq!(known_files_key(&task(&app)), "files.knownVerifying");
            app.open_task_files(21);
            assert_eq!(app.file_windows[&21].origin(Status::Connecting), "files.verifying");
            assert_eq!(app.file_windows[&21].snapshot.len(), 1, "the old snapshot was not shown first");

            // The first round publishes the persisted remote snapshot while it
            // verifies it. It is display state only: the local list is not
            // invented from it and nothing is logged as transferred.
            let persisted = Report { persisted_snapshot: Some(vec![("old/kept.txt".into(), 10), ("old/added.txt".into(), 5)]), ..Default::default() };
            app.accept_task_event(event(Status::Checking, Ok(persisted)));
            let shown = task(&app);
            assert_eq!((shown.status, shown.remote.clone()),
                (Status::Checking, vec![("old/kept.txt".to_owned(), 10), ("old/added.txt".to_owned(), 5)]));
            assert_eq!(rows(&shown.local), [("old/kept.txt".to_owned(), 10, on_demand)]);
            assert_eq!(known_files_key(&shown), "files.knownVerifying");
            assert_eq!(app.file_windows[&21].origin(Status::Checking), "files.verifying");
            assert!(app.st.logs.is_empty(), "an unverified view produced transfer logs");

            // Without a matching snapshot the status still says verifying, and
            // the stale remote list is not published as this run's view.
            app.accept_task_event(event(Status::Checking, Ok(Report::default())));
            assert_eq!(known_files_key(&task(&app)), "files.knownVerifying");

            // Failure: the old snapshot and the original error stay.
            app.accept_task_event(event(Status::Failed, Err("offline fixture".into())));
            let failed = task(&app);
            assert_eq!((failed.status, rows(&failed.local)), (Status::Failed, vec![("old/kept.txt".to_owned(), 10, on_demand)]));
            assert_eq!(app.file_windows[&21].error.as_deref(), Some("offline fixture"));
            assert_eq!(app.file_windows[&21].snapshot.len(), 1, "a failed check dropped the old snapshot");
            assert_eq!((known_files_key(&failed), app.file_windows[&21].origin(Status::Failed)), ("files.knownCount", "files.snapshot"));

            // Verified: both lists are replaced together and the old error goes.
            let verified = Report { local: vec![file("new.txt", 20, on_demand)], remote: vec![("new.txt".into(), 20)], ..Default::default() };
            app.accept_task_event(event(Status::Monitoring, Ok(verified)));
            let done = task(&app);
            assert_eq!(rows(&done.local), [("new.txt".to_owned(), 20, on_demand)]);
            assert_eq!(done.remote, vec![("new.txt".into(), 20)]);
            let window = &app.file_windows[&21];
            assert_eq!((window.snapshot.len(), window.snapshot[0].path.as_str(), window.error.as_deref()), (1, "new.txt", None));
            assert_eq!((known_files_key(&done), window.origin(Status::Monitoring)), ("files.knownCount", "files.snapshot"));
        }
    }
}
