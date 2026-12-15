use super::App;
use crate::i18n::{self, Lang};
use crate::theme::{modal_frame, paint_window_close_button, primary_button, secondary_button};
use egui::{pos2, vec2, Align, Align2, Context, FontId, Frame, Layout, Margin, Rect, RichText, Rounding, Sense, Stroke, Ui};
use std::path::Path;
use std::sync::mpsc::{self, Receiver, TryRecvError};

pub(crate) type Listing = Result<FolderListing, String>;
#[derive(Debug)]
pub(crate) struct FolderListing {
    pub(super) folders: Vec<String>,
    pub(super) warning: Option<String>,
}
impl FolderListing {
    fn complete(folders: Vec<String>) -> Self { Self { folders, warning: None } }
    #[cfg(test)]
    pub(crate) fn into_folders(self) -> Vec<String> { self.folders }
}
#[derive(Clone, Copy)]
enum FolderPurpose { SyncPath, LogExport(crate::desktop_settings::ExportKind) }
pub(super) struct FolderPicker {
    local: bool,
    purpose: FolderPurpose,
    path: String,
    address: String,
    history: Vec<String>,
    folders: Vec<String>,
    pending: Option<Receiver<Listing>>,
    error: Option<String>,
    warning: Option<String>,
    creating_folder: bool,
    new_folder_name: String,
}

impl FolderPicker {
    fn back_target(&self) -> Option<String> {
        match self.purpose {
            FolderPurpose::LogExport(_) => Path::new(&self.path).parent()
                .map(|parent| parent.to_string_lossy().into_owned()),
            FolderPurpose::SyncPath if self.path.is_empty() && self.history.is_empty() => None,
            FolderPurpose::SyncPath => Some(self.history.last().cloned().unwrap_or_default()),
        }
    }
}

impl App {
    pub(super) fn open_export_picker(&mut self, kind: crate::desktop_settings::ExportKind, directory: String) {
        self.picker = Some(FolderPicker {
            local: true, purpose: FolderPurpose::LogExport(kind),
            path: directory.clone(), address: directory.clone(), history: vec![], folders: vec![],
            pending: Some(self.folder_listing(true, directory)), error: None, warning: None,
            creating_folder: false, new_folder_name: String::new(),
        });
    }
    pub(super) fn folder_listing(&self, local: bool, path: String) -> Receiver<Listing> {
        let (tx, rx) = mpsc::channel();
        let account = self
            .wizard
            .account
            .and_then(|id| self.account_auth.get(&id))
            .cloned();
        std::thread::spawn(move || {
            let list = (|| -> Listing {
                if local {
                    if path.is_empty() {
                        let mut entries = vec!["/".to_owned()];
                        if let Some(home) =
                            std::env::var_os("HOME").and_then(|h| h.into_string().ok())
                        {
                            if home != "/" {
                                entries.insert(0, home);
                            }
                        }
                        return Ok(FolderListing::complete(entries));
                    }
                    if !Path::new(&path).is_absolute() {
                        return Err("folder.absolutePathRequired".into());
                    }
                    let mut dirs = Vec::new();
                    for item in std::fs::read_dir(&path).map_err(|e| e.to_string())? {
                        let entry = item.map_err(|e| e.to_string())?;
                        if entry.file_type().map_err(|e| e.to_string())?.is_dir() {
                            if let Ok(name) = entry.path().into_os_string().into_string() {
                                dirs.push(name);
                            }
                        }
                    }
                    dirs.sort();
                    return Ok(FolderListing::complete(dirs));
                }
                let account = account.ok_or("连接 NAS 后可浏览目录")?;
                let mut auth = account.login()?;
                if path.is_empty() {
                    let catalog = auth.catalog()?;
                    return Ok(FolderListing { folders: catalog.roots, warning: catalog.warning });
                }
                let shares = auth.shares_for_path(&path)?;
                if !shares.iter().any(|s| Path::new(&path).starts_with(s))
                    || Path::new(&path)
                        .components()
                        .any(|c| matches!(c, std::path::Component::ParentDir))
                {
                    return Err("请选择账号可访问的 NAS 共享目录".into());
                }
                let mut result: Vec<_> = auth
                    .list(&path)?
                    .into_iter()
                    .filter(|f| f.is_dir && !crate::sync::client::is_publication_artifact(&f.name))
                    .map(|f| format!("{}/{}", path.trim_end_matches('/'), f.name))
                    .collect();
                result.sort();
                Ok(FolderListing::complete(result))
            })();
            let _ = tx.send(list);
        });
        rx
    }

    pub(super) fn pick_folder(&mut self, ui: &mut Ui, local: bool) {
        let p = self.palette(ui.ctx());
        let hint = self.t(if local {
            "validate.selectPcPath"
        } else {
            "validate.selectNasPath"
        });
        let path = if local {
            &self.draft.pc_path
        } else {
            &self.draft.nas_path
        };
        let (rect, response) =
            ui.allocate_exact_size(vec2(ui.available_width(), 38.), Sense::click());
        let label = if path.is_empty() {
            hint
        } else if local {
            path.clone()
        } else {
            nas_folder_label(self.lang, path)
        };
        response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, true, &label));
        let response = response
            .on_hover_cursor(egui::CursorIcon::PointingHand)
            .on_hover_text(if path.is_empty() { &label } else { path });
        let active = response.hovered() || response.has_focus();
        ui.painter().rect(
            rect,
            7.,
            if active { p.surface_hover } else { p.input_bg },
            Stroke::new(1.0_f32, if active { p.accent_text } else { p.border }),
        );
        let color = if path.is_empty() { p.text_dim } else { p.text };
        let galley = egui::WidgetText::from(RichText::new(label).color(color)).into_galley(
            ui,
            Some(egui::TextWrapMode::Truncate),
            (rect.width() - 44.).max(0.),
            egui::TextStyle::Button,
        );
        ui.painter().galley(
            rect.left_center() + vec2(12., -galley.size().y / 2.),
            galley,
            color,
        );
        paint_folder_glyph(
            ui.painter(),
            rect.right_center() - vec2(18., 0.),
            if active { p.accent_text } else { p.text_dim },
        );
        if response.clicked() {
            self.picker = Some(FolderPicker {
                local,
                purpose: FolderPurpose::SyncPath,
                path: path.clone(),
                address: path.clone(),
                pending: Some(self.folder_listing(local, path.clone())),
                folders: vec![],
                history: vec![],
                error: None,
                warning: None,
                creating_folder: false,
                new_folder_name: String::new(),
            });
        }
    }

    pub(super) fn draw_folder_picker(&mut self, ctx: &Context) {
        let p = self.palette(ctx);
        let Some(mut state) = self.picker.take() else {
            return;
        };
        if let Some(rx) = &state.pending {
            match rx.try_recv() {
                Ok(Ok(listing)) => {
                    state.folders = listing.folders;
                    state.warning = listing.warning;
                    state.error = None;
                    state.pending = None;
                }
                Ok(Err(e)) => {
                    state.error = Some(self.t(&e));
                    state.warning = None;
                    state.pending = None;
                }
                Err(TryRecvError::Disconnected) => {
                    state.error = Some(self.t("connection.handshakeFailed"));
                    state.warning = None;
                    state.pending = None;
                }
                Err(TryRecvError::Empty) => {
                    ctx.request_repaint_after(std::time::Duration::from_millis(100))
                }
            }
        }
        let mut accept = false;
        let mut navigate = None;
        let mut back = false;
        let mut create_folder = false;
        let mut cancel = !state.creating_folder && ctx.input(|i| i.key_pressed(egui::Key::Escape));
        let title = self.t(match state.purpose {
            FolderPurpose::LogExport(kind) => kind.directory_title(),
            FolderPurpose::SyncPath if state.local => "task.pcPath",
            FolderPurpose::SyncPath => "task.nasPath",
        });
        let width = (ctx.screen_rect().width() - 40.).clamp(240., 540.);
        egui::Window::new(&title)
            .id("folder-picker".into())
            .order(egui::Order::Foreground)
            .anchor(Align2::CENTER_CENTER, [0., 0.])
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .movable(false)
            .frame(modal_frame(&p))
            .show(ctx, |ui| {
                ui.set_width(width);
                ui.spacing_mut().item_spacing = vec2(0.0, 0.0);
                let (header, _) =
                    ui.allocate_exact_size(vec2(ui.available_width(), 44.0), Sense::hover());
                ui.painter().text(
                    header.center(),
                    Align2::CENTER_CENTER,
                    &title,
                    FontId::proportional(14.5),
                    p.text,
                );
                let close = Rect::from_center_size(
                    pos2(header.right() - 24.0, header.center().y),
                    vec2(28.0, 28.0),
                );
                if paint_window_close_button(ui, &p, close, &self.t("ui.close")) {
                    cancel = true;
                }
                ui.painter().line_segment(
                    [header.left_bottom(), header.right_bottom()],
                    Stroke::new(1.0_f32, p.border_subtle),
                );

                Frame::none()
                    .inner_margin(Margin::symmetric(16.0, 12.0))
                    .show(ui, |ui| {
                        ui.spacing_mut().item_spacing = vec2(8.0, 10.0);
                        if matches!(state.purpose, FolderPurpose::LogExport(_)) {
                            ui.label(RichText::new(self.t("logExport.directoryHint")).size(12.).color(p.text_secondary));
                        }
                        ui.horizontal(|ui| {
                            if ui
                                .add_enabled(
                                    state.back_target().is_some(),
                                    egui::Button::new("‹").min_size(vec2(30.0, 30.0)),
                                )
                                .on_hover_text(self.t(if matches!(state.purpose, FolderPurpose::LogExport(_)) {
                                    "logExport.parentDirectory"
                                } else { "action.previous" }))
                                .clicked()
                            {
                                back = true;
                            }
                            let field_w = (ui.available_width() - 78.).max(100.);
                            let field = ui.add(
                                egui::TextEdit::singleline(&mut state.address)
                                    .margin(Margin::symmetric(8.0, 6.0))
                                    .desired_width(field_w)
                                    .hint_text(RichText::new(&title).color(p.text_dim)),
                            );
                            if (field.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)))
                                || secondary_button(ui, &p, self.t("ui.open"), vec2(62.0, 30.0))
                                    .clicked()
                            {
                                navigate = Some(state.address.clone());
                            }
                        });

                        Frame::none()
                            .fill(p.panel)
                            .stroke(Stroke::new(1.0_f32, p.border_subtle))
                            .rounding(Rounding::same(8.0))
                            .inner_margin(Margin::symmetric(8.0, 6.0))
                            .show(ui, |ui| {
                                ui.set_width(ui.available_width());
                                egui::ScrollArea::vertical()
                                    .id_salt(&state.path)
                                    .min_scrolled_height(120.)
                                    .max_height((ctx.screen_rect().height() - 210.).clamp(120., 280.))
                                    .auto_shrink([false, false])
                                    .show(ui, |ui| {
                                        ui.spacing_mut().item_spacing.y = 2.0;
                                        if let Some(warning) = &state.warning {
                                            ui.colored_label(p.warn, self.t(warning));
                                        }
                                        if let Some(e) = &state.error {
                                            ui.colored_label(p.danger, e);
                                        } else if state.pending.is_some() {
                                            ui.horizontal(|ui| {
                                                ui.spinner();
                                                ui.label(
                                                    RichText::new(self.t("task.preparing"))
                                                        .color(p.text_dim),
                                                );
                                            });
                                        } else if state.folders.is_empty() {
                                            ui.add_space(16.0);
                                            ui.vertical_centered(|ui| {
                                                ui.label(
                                                    RichText::new(self.t("wizard.noFolders"))
                                                        .color(p.text_dim),
                                                );
                                            });
                                            ui.add_space(16.0);
                                        }
                                        for path in &state.folders {
                                            let label = if state.path.is_empty() && !state.local {
                                                nas_folder_label(self.lang, path)
                                            } else if state.path.is_empty() {
                                                path.clone()
                                            } else {
                                                path.rsplit('/').next().unwrap_or(path).to_owned()
                                            };
                                            let (r, resp) = ui.allocate_exact_size(
                                                vec2(ui.available_width(), 32.0),
                                                Sense::click(),
                                            );
                                            let hov = resp.hovered() || resp.has_focus();
                                            if hov {
                                                ui.painter().rect_filled(
                                                    r,
                                                    Rounding::same(6.0),
                                                    p.surface_hover,
                                                );
                                            }
                                            paint_folder_glyph(
                                                ui.painter(),
                                                r.left_center() + vec2(15.0, 0.0),
                                                if hov { p.accent_text } else { p.text_secondary },
                                            );
                                            let galley = egui::WidgetText::from(
                                                RichText::new(&label).size(13.0).color(p.text),
                                            )
                                            .into_galley(
                                                ui,
                                                Some(egui::TextWrapMode::Truncate),
                                                (r.width() - 40.0).max(20.0),
                                                egui::TextStyle::Body,
                                            );
                                            ui.painter().galley(
                                                r.left_center()
                                                    + vec2(32.0, -galley.size().y / 2.0),
                                                galley,
                                                p.text,
                                            );
                                            if resp
                                                .on_hover_cursor(egui::CursorIcon::PointingHand)
                                                .on_hover_text(path)
                                                .clicked()
                                            {
                                                navigate = Some(path.clone());
                                            }
                                        }
                                    });
                            });

                        if state.local && state.creating_folder {
                            ui.horizontal(|ui| {
                                let input_w = (ui.available_width() - 144.0).max(100.0);
                                let resp = ui.add(
                                    egui::TextEdit::singleline(&mut state.new_folder_name)
                                        .id_salt("picker-new-folder")
                                        .margin(Margin::symmetric(8.0, 6.0))
                                        .desired_width(input_w)
                                        .hint_text(
                                            RichText::new(self.t("wizard.newFolderHint"))
                                                .color(p.text_dim),
                                        ),
                                );
                                if ui.input(|i| i.key_pressed(egui::Key::Escape)) {
                                    state.creating_folder = false;
                                    state.new_folder_name.clear();
                                } else if (resp.lost_focus()
                                    && ui.input(|i| i.key_pressed(egui::Key::Enter)))
                                    || primary_button(
                                        ui,
                                        &p,
                                        self.t("common.confirm"),
                                        vec2(64.0, 30.0),
                                    )
                                    .clicked()
                                {
                                    create_folder = true;
                                }
                                if secondary_button(
                                    ui,
                                    &p,
                                    self.t("common.cancel"),
                                    vec2(64.0, 30.0),
                                )
                                .clicked()
                                {
                                    state.creating_folder = false;
                                    state.new_folder_name.clear();
                                }
                            });
                        }
                    });

                ui.painter().line_segment(
                    [
                        pos2(ui.min_rect().left(), ui.cursor().top()),
                        pos2(ui.min_rect().right(), ui.cursor().top()),
                    ],
                    Stroke::new(1.0_f32, p.border_subtle),
                );
                Frame::none()
                    .inner_margin(Margin::symmetric(16.0, 12.0))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            if state.local {
                                let can_create = !state.path.is_empty()
                                    && state.pending.is_none()
                                    && !state.creating_folder;
                                if ui
                                    .add_enabled_ui(can_create, |ui| {
                                        secondary_button(
                                            ui,
                                            &p,
                                            self.t("wizard.newFolder"),
                                            vec2(96.0, 32.0),
                                        )
                                    })
                                    .inner
                                    .clicked()
                                {
                                    state.creating_folder = true;
                                    state.new_folder_name.clear();
                                    state.error = None;
                                }
                            }
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                ui.spacing_mut().item_spacing.x = 8.0;
                                let can_confirm = !state.path.is_empty()
                                    && state.path == state.address
                                    && state.pending.is_none()
                                    && state.error.is_none();
                                accept = ui
                                    .add_enabled_ui(can_confirm, |ui| {
                                        primary_button(
                                            ui,
                                            &p,
                                            self.t(if matches!(state.purpose, FolderPurpose::LogExport(_)) {
                                                "logExport.saveHere"
                                            } else { "common.confirm" }),
                                            vec2(84.0, 32.0),
                                        )
                                    })
                                    .inner
                                    .clicked();
                                if secondary_button(
                                    ui,
                                    &p,
                                    self.t("common.cancel"),
                                    vec2(84.0, 32.0),
                                )
                                .clicked()
                                {
                                    cancel = true;
                                }
                            });
                        });
                    });
            });
        if accept {
            match state.purpose {
                FolderPurpose::LogExport(kind) => self.start_log_export(kind, state.path),
                FolderPurpose::SyncPath if state.local => self.draft.pc_path = state.path,
                FolderPurpose::SyncPath => self.draft.nas_path = state.path,
            }
        } else if !cancel {
            if create_folder && state.local {
                let name = state.new_folder_name.trim();
                if name.is_empty()
                    || name == "."
                    || name == ".."
                    || name.contains('/')
                    || name.contains('\0')
                {
                    state.error = Some(self.t("wizard.invalidFolderName"));
                } else {
                    let target = Path::new(&state.path).join(name);
                    match std::fs::create_dir(&target) {
                        Ok(()) => {
                            state.creating_folder = false;
                            state.new_folder_name.clear();
                            state.error = None;
                            state.pending = Some(self.folder_listing(true, state.path.clone()));
                        }
                        Err(e) => {
                            state.error = Some(i18n::tf(
                                self.lang,
                                "wizard.createFolderFailed",
                                &[("error", &e.to_string())],
                            ));
                        }
                    }
                }
            }
            if back {
                navigate = state.back_target();
                if matches!(state.purpose, FolderPurpose::SyncPath) { state.history.pop(); }
            }
            if let Some(next) = navigate {
                if !back && next != state.path && matches!(state.purpose, FolderPurpose::SyncPath) {
                    state.history.push(state.path);
                }
                state.creating_folder = false;
                state.new_folder_name.clear();
                state.pending = Some(self.folder_listing(state.local, next.clone()));
                state.address.clone_from(&next);
                state.path = next;
                state.error = None;
                state.warning = None;
                state.folders.clear();
            }
            self.picker = Some(state);
        }
    }
}

fn paint_folder_glyph(painter: &egui::Painter, center: egui::Pos2, color: egui::Color32) {
    let outline = [
        (-7., -5.),
        (-2., -5.),
        (0., -3.),
        (7., -3.),
        (7., 5.),
        (-7., 5.),
        (-7., -5.),
    ];
    painter.add(egui::Shape::line(
        outline.into_iter().map(|(x, y)| center + vec2(x, y)).collect(),
        Stroke::new(1.35_f32, color),
    ));
}

/// Display the storage volume and folder category without exposing an owner UID.
pub(super) fn nas_folder_label(lang: Lang, path: &str) -> String {
    if let Some((volume, owner_and_folder)) = path
        .strip_prefix("/vol")
        .and_then(|tail| tail.split_once('/'))
    {
        if let Some((owner, folder)) = owner_and_folder.split_once('/') {
            if volume.parse::<u64>().is_ok() && (owner.parse::<u64>().is_ok() || owner == "@team") {
                let storage = i18n::tf(lang, "folder.storage", &[("id", volume)]);
                if owner == "@team" {
                    return format!("{storage} / {} / {folder}", i18n::t(lang, "folder.teamFiles"));
                }
                return format!("{storage} / {folder}");
            }
        }
    }
    path.to_owned()
}

#[cfg(test)]
mod tests;
