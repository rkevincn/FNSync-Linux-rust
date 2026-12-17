//! Task file snapshots displayed in independent native windows.
use super::{App, Palette};
use crate::{
    i18n,
    model::{human_bytes, LocalFile, Task},
};
use egui::{vec2, Align, Layout, RichText, Sense, Stroke};
use std::{path::Path, sync::Arc};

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
        ui.horizontal_wrapped(|ui| {
            self.changed |= ui
                .add(
                    egui::TextEdit::singleline(&mut self.query)
                        .hint_text(t("files.search"))
                        .desired_width(270.),
                )
                .changed();
            for (value, key) in [
                (Filter::All, "files.all"),
                (Filter::Local, "ui.onDiskTag"),
                (Filter::Cloud, "ui.placeholderTag"),
            ] {
                if ui
                    .selectable_value(&mut self.filter, value, t(key))
                    .changed()
                {
                    self.changed = true;
                }
            }
            if ui
                .add_enabled(can_recheck, egui::Button::new(t("task.recheck")))
                .clicked()
            {
                actions.push(Action::Recheck);
            }
            if ui.button(t("task.openLocalFolder")).clicked() {
                actions.push(Action::Folder);
            }
        });
        ui.label(
            RichText::new(if self.known {
                t("files.snapshot")
            } else {
                t("files.notChecked")
            })
            .color(p.text_dim),
        );
        ui.label(RichText::new(t(task.status.label_key())).color(task.status.color(p)));
        ui.label(
            RichText::new(format!("{} · {}", task.pc_path, task.nas_path))
                .size(11.)
                .color(p.text_dim),
        );
        if let Some(error) = &self.error {
            ui.colored_label(p.danger, error);
        }
        self.refresh_rows();
        ui.separator();
        let footer = 32.;
        let height = (ui.available_height() - footer).max(60.);
        let mut widths = self.widths;
        let extra = (ui.available_width() - widths.iter().sum::<f32>()).max(0.);
        widths[0] += extra * 0.35;
        widths[1] += extra * 0.65;
        egui::ScrollArea::horizontal()
            .id_salt("file-columns")
            .max_height(height)
            .auto_shrink([false, false])
            .show(ui, |ui| {
                ui.set_min_width(widths.iter().sum::<f32>());
                let (header, _) =
                    ui.allocate_exact_size(vec2(widths.iter().sum(), 30.), Sense::hover());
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
                        vec2(widths[col] - 5., 30.),
                    );
                    let label = if sort == Some(self.sort) {
                        format!("{} {}", t(key), if self.descending { "↓" } else { "↑" })
                    } else {
                        t(key)
                    };
                    let response = ui.interact(rect, ui.id().with(("column", col)), Sense::click());
                    ui.painter().text(
                        rect.left_center() + vec2(5., 0.),
                        egui::Align2::LEFT_CENTER,
                        label,
                        egui::FontId::proportional(12.),
                        p.text,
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
                        vec2(7., 30.),
                    );
                    let drag = ui
                        .interact(divider, ui.id().with(("resize", col)), Sense::drag())
                        .on_hover_cursor(egui::CursorIcon::ResizeHorizontal);
                    if drag.dragged() {
                        self.widths[col] =
                            (self.widths[col] + ui.input(|i| i.pointer.delta().x)).max(70.);
                    }
                    ui.painter()
                        .vline(x, header.y_range(), Stroke::new(1., p.border_subtle));
                }
                self.refresh_rows();
                let rows = &self.rows;
                let files = &self.snapshot;
                egui::ScrollArea::vertical()
                    .id_salt("file-rows")
                    .max_height(height - 34.)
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
                                    let parent = path.parent().and_then(Path::to_str).unwrap_or("");
                                    for (col, value) in [
                                        name.to_string(),
                                        parent.to_owned(),
                                        human_bytes(file.size),
                                        t(if file.placeholder {
                                            "ui.placeholderTag"
                                        } else {
                                            "ui.onDiskTag"
                                        }),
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
                                                let response = ui
                                                    .add(
                                                        egui::Label::new(
                                                            RichText::new(value)
                                                                .size(12.)
                                                                .color(p.text),
                                                        )
                                                        .truncate(),
                                                    )
                                                    .on_hover_text(&file.path);
                                                response.context_menu(|ui| {
                                                    if ui.button(t("files.copyPath")).clicked() {
                                                        ui.output_mut(|o| {
                                                            o.copied_text = file.path.clone()
                                                        });
                                                        ui.close_menu();
                                                    }
                                                });
                                            },
                                        );
                                    }
                                    ui.allocate_ui_with_layout(
                                        vec2(widths[4], 32.),
                                        Layout::left_to_right(Align::Center),
                                        |ui| {
                                            ui.set_min_size(vec2(widths[4], 32.));
                                            if ui
                                                .add_enabled(
                                                    !file.placeholder || active,
                                                    egui::Button::new(t("ui.open")),
                                                )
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
                                                    actions.push(Action::Evict(file.path.clone()));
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
        if self.rows.is_empty() && self.known {
            ui.label(t(if self.snapshot.is_empty() {
                "ui.emptyFiles"
            } else {
                "files.noMatches"
            }));
        }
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
            .color(p.text_dim),
        );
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
}
