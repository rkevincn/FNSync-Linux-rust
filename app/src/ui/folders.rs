use super::App;
use crate::i18n::{self, Lang};
use crate::theme::{modal_frame, paint_window_close_button, primary_button, secondary_button};
use egui::{
    pos2, vec2, Align, Align2, Context, FontId, Frame, Layout, Margin, Rect, RichText, Sense,
    Stroke, Ui,
};
use std::path::Path;
use std::sync::mpsc::{self, Receiver, TryRecvError};

pub(crate) type Listing = Result<FolderListing, String>;
#[derive(Debug)]
pub(crate) struct FolderListing {
    pub(super) folders: Vec<String>,
    pub(super) warning: Option<String>,
    read_only: bool,
}
impl FolderListing {
    fn complete(folders: Vec<String>) -> Self {
        Self {
            folders,
            warning: None,
            read_only: false,
        }
    }
    #[cfg(test)]
    pub(crate) fn into_folders(self) -> Vec<String> {
        self.folders
    }
}
#[derive(Clone, Copy)]
enum FolderPurpose {
    SyncPath,
    LogExport(crate::desktop_settings::ExportKind),
}
pub(super) struct FolderPicker {
    browser: Browser,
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

mod tree;
pub(super) use tree::FolderTree;

#[derive(Default)]
struct Browser {
    tree: FolderTree,
    confirming: bool,
    read_only: bool,
    catalog_warning: Option<String>,
    roots: Vec<String>,
    team: bool,
    selected: Option<String>,
    show_hidden: bool,
    volume: String,
    create_result: Option<Receiver<Result<String, String>>>,
    places: Vec<(String, String)>,
}

impl FolderPicker {
    fn new(app: &App, local: bool, purpose: FolderPurpose, initial: String) -> Self {
        let path = if local && initial.is_empty() {
            std::env::var("HOME").unwrap_or_else(|_| "/".into())
        } else if local {
            initial.clone()
        } else {
            String::new()
        };
        let mut browser = Browser::default();
        if local {
            browser.places = local_places(app.lang);
        } else {
            browser.team = is_team(&initial);
            browser.tree.reveal(&initial);
            browser.selected = (!initial.is_empty()).then_some(initial);
        }
        Self {
            local,
            purpose,
            address: path.clone(),
            history: vec![],
            folders: vec![],
            pending: Some(app.folder_listing(local, path.clone())),
            path,
            error: None,
            warning: None,
            creating_folder: false,
            new_folder_name: String::new(),
            browser,
        }
    }

    fn allows_selection(&self, mode: crate::model::Mode) -> bool {
        !self.path.is_empty() && self.address == self.path && self.pending.is_none()
            && self.error.is_none()
            && (!self.browser.read_only || mode == crate::model::Mode::DownloadOnly)
    }

    fn navigate(&mut self, app: &App, path: String) {
        self.browser.read_only = false;
        self.creating_folder = false;
        self.new_folder_name.clear();
        self.pending = Some(app.folder_listing(self.local, path.clone()));
        if self.path != path { self.folders.clear(); }
        self.address.clone_from(&path);
        self.path = path;
        self.error = None;
        self.warning = None;
    }

    fn selection(&self) -> &str {
        self.browser.selected.as_deref().unwrap_or(&self.path)
    }

    fn poll(&mut self, app: &App, ctx: &Context) {
        self.browser.tree.poll(ctx);
        if let Some(rx) = &self.browser.create_result {
            match rx.try_recv() {
                Ok(Ok(path)) => {
                    self.browser.create_result = None;
                    if self.local {
                        let parent = self.selection().to_owned();
                        if self.path != parent {
                            self.history.push(self.path.clone());
                        }
                        self.browser.selected = Some(path);
                        self.navigate(app, parent);
                    } else {
                        self.browser = Browser {
                            team: is_team(&path),
                            selected: Some(path.clone()),
                            ..Default::default()
                        };
                        self.browser.tree.reveal(&path);
                        self.navigate(app, String::new());
                    }
                }
                Err(TryRecvError::Empty) => {
                    ctx.request_repaint_after(std::time::Duration::from_millis(60))
                }
                result => {
                    self.browser.create_result = None;
                    let message = result.ok().and_then(Result::err)
                        .unwrap_or_else(|| "folder.unverified".into());
                    if !self.local && message.starts_with("folder.readOnly") {
                        self.browser.read_only = true;
                    }
                    self.error = Some(folder_message(app, &message));
                }
            }
        }
        let Some(rx) = &self.pending else {
            return;
        };
        let result = match rx.try_recv() {
            Ok(listing) => listing,
            Err(TryRecvError::Disconnected) => Err("connection.handshakeFailed".into()),
            Err(TryRecvError::Empty) => {
                ctx.request_repaint_after(std::time::Duration::from_millis(60));
                return;
            }
        };
        self.pending = None;
        match result {
            Ok(listing) => {
                self.warning = listing.warning.map(|w| folder_message(app, &w));
                self.browser.read_only = listing.read_only;
                self.error = None;
                if self.local {
                    self.folders = listing.folders;
                } else if self.path.is_empty() {
                    self.browser.catalog_warning.clone_from(&self.warning);
                    self.browser.roots = listing.folders;
                    if let Some(path) = self.browser.selected.take() {
                        if self
                            .browser
                            .roots
                            .iter()
                            .any(|r| Path::new(&path).starts_with(r))
                        {
                            self.navigate(app, path);
                        } else {
                            self.error = Some(app.t("folder.unavailable"));
                        }
                    } else if !self.browser.roots.is_empty()
                        && self.browser.roots.iter().all(|r| is_team(r))
                    {
                        self.browser.team = true;
                    }
                } else {
                    self.browser.tree.set_children(&self.path, listing.folders);
                }
            }
            Err(error) => self.error = Some(folder_message(app, &error)),
        }
    }

    fn create(&mut self, app: &App) {
        if self.browser.read_only { return; }
        let name = self.new_folder_name.trim().to_owned();
        if matches!(name.as_str(), "" | "." | "..") || name.contains(['/', '\0']) {
            self.error = Some(app.t("wizard.invalidFolderName"));
            return;
        }
        let parent = if self.path.is_empty() {
            self.browser.volume.clone()
        } else {
            self.selection().to_owned()
        };
        if parent.is_empty() {
            return;
        }
        let local = self.local;
        let auth = app
            .wizard
            .account
            .and_then(|id| app.account_auth.get(&id))
            .cloned();
        let (tx, rx) = mpsc::channel();
        self.browser.create_result = Some(rx);
        self.error = None;
        std::thread::spawn(move || {
            let result = if local {
                let target = Path::new(&parent).join(&name);
                std::fs::create_dir(&target)
                    .map(|_| target.to_string_lossy().into_owned())
                    .map_err(|e| e.to_string())
            } else {
                auth.ok_or_else(|| "folder.unavailable".to_owned())
                    .and_then(|auth| auth.login()?.create_picker_folder(&parent, &name))
            };
            let _ = tx.send(result);
        });
    }
}

fn is_team(path: &str) -> bool {
    path.split('/').nth(2) == Some("@team")
}

fn local_places(lang: Lang) -> Vec<(String, String)> {
    let mut places = Vec::new();
    if let Ok(home) = std::env::var("HOME") {
        places.push((i18n::t(lang, "folder.home"), home.clone()));
        let config = std::env::var_os("XDG_CONFIG_HOME")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| Path::new(&home).join(".config"));
        let dirs = std::fs::read_to_string(config.join("user-dirs.dirs")).unwrap_or_default();
        for (key, fallback) in [
            ("DESKTOP", "Desktop"),
            ("DOCUMENTS", "Documents"),
            ("DOWNLOAD", "Downloads"),
            ("PICTURES", "Pictures"),
            ("VIDEOS", "Videos"),
        ] {
            let prefix = format!("XDG_{key}_DIR=");
            let target = dirs
                .lines()
                .find_map(|line| line.strip_prefix(&prefix))
                .map(|p| p.trim_matches('"').replace("$HOME", &home))
                .unwrap_or_else(|| format!("{home}/{fallback}"));
            if Path::new(&target).is_absolute()
                && Path::new(&target).is_dir()
                && !places.iter().any(|(_, p)| *p == target)
            {
                places.push((i18n::t(lang, &format!("folder.{key}")), target));
            }
        }
    }
    places.push((i18n::t(lang, "folder.filesystem"), "/".into()));
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
    for (label, path) in local_mount_places(&mountinfo) {
        if !places.iter().any(|(_, p)| *p == path) {
            places.push((label, path));
        }
    }
    places
}

fn local_mount_places(mountinfo: &str) -> Vec<(String, String)> {
    let mut places = Vec::new();
    for line in mountinfo.lines() {
        let Some((before, after)) = line.split_once(" - ") else {
            continue;
        };
        let Some(raw) = before.split_ascii_whitespace().nth(4) else {
            continue;
        };
        let Some(fs_type) = after.split_ascii_whitespace().next() else { continue };
        if crate::tasks::is_network_filesystem(fs_type) { continue; }
        let path = decode_mount_field(raw);
        if ["/media/", "/run/media/", "/mnt/"]
            .iter()
            .any(|prefix| path.starts_with(prefix))
        {
            places.push((path.rsplit('/').next().unwrap().to_owned(), path));
        }
    }
    places
}

fn decode_mount_field(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\\' && index + 3 < bytes.len()
            && bytes[index + 1..index + 4].iter().all(u8::is_ascii_digit) {
            decoded.push((bytes[index + 1] - b'0') * 64 + (bytes[index + 2] - b'0') * 8 + (bytes[index + 3] - b'0'));
            index += 4;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

#[cfg(test)]
mod local_mount_tests {
    use super::local_mount_places;

    #[test]
    fn recommended_mount_places_omit_network_filesystems() {
        let mountinfo = "31 1 8:1 / /media/local\\040disk rw - ext4 /dev/sda1 rw\n32 1 0:42 / /mnt/team rw - cifs //nas/share rw\n33 1 0:44 / /mnt/ssh rw - fuse.sshfs user@nas:/ rw\n";
        assert_eq!(local_mount_places(mountinfo), vec![("local disk".into(), "/media/local disk".into())]);
    }
}

pub(super) fn pc_folder_label(lang: Lang, path: &str) -> String {
    if let Ok(home) = std::env::var("HOME") {
        if !home.is_empty() && home != "/" {
            if let Ok(rel) = Path::new(path).strip_prefix(&home) {
                let mut label = i18n::t(lang, "folder.home");
                for part in rel.iter() {
                    label.push_str(" / ");
                    label.push_str(&part.to_string_lossy());
                }
                return label;
            }
        }
    }
    path.to_string()
}

pub(super) fn fit_path(ui: &Ui, label: &str, size: f32, width: f32) -> String {
    let fits = |s: &str| {
        ui.fonts(|f| {
            f.layout_no_wrap(s.into(), FontId::proportional(size), egui::Color32::WHITE)
                .size()
                .x
                <= width
        })
    };
    if fits(label) {
        return label.to_owned();
    }
    let chars: Vec<_> = label.chars().collect();
    let mut lo = 0;
    let mut hi = chars.len();
    let shorten = |n: usize| {
        let head = n / 3;
        format!(
            "{}…{}",
            chars[..head].iter().collect::<String>(),
            chars[chars.len() - (n - head)..].iter().collect::<String>()
        )
    };
    while lo + 1 < hi {
        let mid = (lo + hi) / 2;
        if fits(&shorten(mid)) {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    shorten(lo)
}

impl FolderPicker {
    fn back_target(&self) -> Option<String> {
        match self.purpose {
            FolderPurpose::LogExport(_) => Path::new(&self.path)
                .parent()
                .map(|parent| parent.to_string_lossy().into_owned()),
            FolderPurpose::SyncPath => self.history.last().cloned(),
        }
    }
}

impl App {
    pub(super) fn open_export_picker(
        &mut self,
        kind: crate::desktop_settings::ExportKind,
        directory: String,
    ) {
        self.picker = Some(FolderPicker::new(
            self,
            true,
            FolderPurpose::LogExport(kind),
            directory,
        ));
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
                    return Ok(FolderListing {
                        folders: catalog.roots,
                        warning: catalog.warning,
                        read_only: false,
                    });
                }
                let (files, read_only) = auth.picker_listing(&path)?;
                let mut result: Vec<_> = files
                    .into_iter()
                    .filter(|f| f.is_dir && !crate::sync::client::is_publication_artifact(&f.name))
                    .map(|f| format!("{}/{}", path.trim_end_matches('/'), f.name))
                    .collect();
                result.sort();
                Ok(FolderListing { folders: result, warning: None, read_only })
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
            ui.allocate_exact_size(vec2(ui.available_width(), 36.), Sense::click());
        let label = if path.is_empty() {
            hint
        } else if local {
            pc_folder_label(self.lang, path)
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
            8.,
            if active { p.surface_hover } else { p.input_bg },
            Stroke::new(1.0_f32, if active { p.accent_text } else { p.border }),
        );
        let color = if path.is_empty() { p.text_dim } else { p.text };
        let galley = egui::WidgetText::from(
            RichText::new(fit_path(ui, &label, 13.5, rect.width() - 44.))
                .size(13.5)
                .color(color),
        )
        .into_galley(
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
            self.picker = Some(FolderPicker::new(
                self,
                local,
                FolderPurpose::SyncPath,
                path.clone(),
            ));
        }
    }

    pub(super) fn draw_folder_picker(&mut self, ctx: &Context) {
        let p = self.palette(ctx);
        let Some(mut s) = self.picker.take() else {
            return;
        };
        s.poll(self, ctx);
        let busy = s.browser.create_result.is_some();
        let verifying = s.browser.confirming;
        let verified = verifying && s.allows_selection(self.draft.mode);
        if s.pending.is_none() {
            s.browser.confirming = false;
        }
        let mut accept = verified;
        let mut cancel = false;
        let mut change_account = false;
        let mut go = None;
        let mut back = false;
        let mut create = false;
        let escape = ctx.input(|i| i.key_pressed(egui::Key::Escape));
        if escape && !busy {
            if s.creating_folder {
                s.creating_folder = false;
                s.error = None;
            } else {
                cancel = true;
            }
        }
        let title = self.t(match s.purpose {
            FolderPurpose::LogExport(kind) => kind.directory_title(),
            FolderPurpose::SyncPath if s.local => "task.pcPath",
            _ => "action.selectFolder",
        });
        let width = (ctx.screen_rect().width() - 32.).clamp(270., 680.);
        let height = (ctx.screen_rect().height() - 32.).clamp(285., 516.);
        let compact = width < 475.;
        egui::Window::new(&title)
            .id("folder-picker".into())
            .order(egui::Order::Foreground)
            .anchor(Align2::CENTER_CENTER, [0., 0.])
            .title_bar(false)
            .resizable(false)
            .movable(false)
            .frame(modal_frame(&p))
            .show(ctx, |ui| {
                ui.set_width(width);
                ui.spacing_mut().item_spacing = vec2(6., 0.);
                let (head, _) = ui.allocate_exact_size(vec2(width, 42.), Sense::hover());
                ui.painter().text(
                    head.center(),
                    Align2::CENTER_CENTER,
                    &title,
                    FontId::proportional(14.5),
                    p.text,
                );
                if !busy
                    && paint_window_close_button(
                        ui,
                        &p,
                        Rect::from_center_size(head.right_center() - vec2(22., 0.), vec2(28., 28.)),
                        &self.t("ui.close"),
                    )
                {
                    cancel = true;
                }
                ui.painter().line_segment(
                    [head.left_bottom(), head.right_bottom()],
                    Stroke::new(1.0_f32, p.border_subtle),
                );
                Frame::none()
                    .inner_margin(Margin::symmetric(16., 10.))
                    .show(ui, |ui| {
                        ui.set_width(width - 32.);
                        ui.spacing_mut().item_spacing = vec2(6., 6.);
                        let body_width = ui.available_width();
                        let editing = s.creating_folder;
                        ui.add_enabled_ui(!editing && !verifying, |ui| {
                            if s.local {
                                if matches!(s.purpose, FolderPurpose::LogExport(_)) {
                                    ui.label(
                                        RichText::new(self.t("logExport.directoryHint"))
                                            .size(12.)
                                            .color(p.text_secondary),
                                    );
                                }
                                ui.horizontal(|ui| {
                                    if ui
                                        .add_enabled(
                                            s.back_target().is_some(),
                                            egui::Button::new("←"),
                                        )
                                        .on_hover_text(self.t("action.previous"))
                                        .clicked()
                                    {
                                        back = true;
                                        go = s.back_target();
                                    }
                                    let parent = Path::new(&s.path).parent();
                                    if ui
                                        .add_enabled(parent.is_some(), egui::Button::new("↑"))
                                        .on_hover_text(self.t("wizard.parent"))
                                        .clicked()
                                    {
                                        go = parent.map(|dir| dir.to_string_lossy().into_owned());
                                    }
                                    let field = ui.add(
                                        egui::TextEdit::singleline(&mut s.address)
                                            .desired_width((ui.available_width() - 112.).max(50.))
                                            .margin(Margin::symmetric(7., 6.)),
                                    );
                                    if secondary_button(ui, &p, self.t("ui.open"), vec2(50., 28.))
                                        .clicked()
                                        || field.lost_focus()
                                            && ui.input(|i| i.key_pressed(egui::Key::Enter))
                                    {
                                        go = Some(s.address.clone());
                                    }
                                    if ui
                                        .button("⟳")
                                        .on_hover_text(self.t("folder.refresh"))
                                        .clicked()
                                    {
                                        go = Some(s.path.clone());
                                    }
                                });
                                ui.horizontal(|ui| {
                                    let w = (ui.available_width() - 115.).max(64.);
                                    ui.allocate_ui_with_layout(
                                        vec2(w, 24.),
                                        Layout::left_to_right(Align::Center),
                                        |ui| {
                                            egui::ScrollArea::horizontal()
                                                .id_salt("crumbs")
                                                .max_width(w)
                                                .stick_to_right(true)
                                                .show(ui, |ui| {
                                                    ui.horizontal(|ui| {
                                                        for dir in Path::new(&s.path)
                                                            .ancestors()
                                                            .collect::<Vec<_>>()
                                                            .into_iter()
                                                            .rev()
                                                        {
                                                            if dir != Path::new("/") {
                                                                ui.weak("›");
                                                            }
                                                            let name = dir
                                                                .file_name()
                                                                .and_then(|x| x.to_str())
                                                                .unwrap_or("/");
                                                            if ui.link(name).clicked() {
                                                                go = Some(
                                                                    dir.to_string_lossy()
                                                                        .into_owned(),
                                                                );
                                                            }
                                                        }
                                                    });
                                                });
                                        },
                                    );
                                    if ui
                                        .checkbox(
                                            &mut s.browser.show_hidden,
                                            self.t("folder.hidden"),
                                        )
                                        .changed()
                                    {
                                        s.browser.selected = None;
                                    }
                                });
                            } else {
                                ui.horizontal(|ui| {
                                    let can_switch = self.new_task && self.accounts.len() > 1;
                                    if let Some(account) = self
                                        .accounts
                                        .iter()
                                        .find(|a| Some(a.id) == self.wizard.account)
                                    {
                                        let name = &account.form.username;
                                        let label = format!("{} · {}", name, account.target.authority());
                                        let (r, _) =
                                            ui.allocate_exact_size(vec2(24., 24.), Sense::hover());
                                        super::paint_account_avatar(ui.painter(), r.center(), name, 12., p.avatar_bg);
                                        ui.label(
                                            RichText::new(fit_path(
                                                ui,
                                                &label,
                                                13.,
                                                body_width - if can_switch { 198. } else { 78. },
                                            ))
                                            .size(13.)
                                            .color(p.text_secondary),
                                        )
                                        .on_hover_text(label);
                                    }
                                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                        if ui
                                            .button("⟳")
                                            .on_hover_text(self.t("folder.refresh"))
                                            .clicked()
                                        {
                                            let path = s.path.clone();
                                            s.browser.tree = FolderTree::default();
                                            s.browser.roots.clear();
                                            s.browser.tree.reveal(&path);
                                            s.browser.selected = (!path.is_empty()).then_some(path);
                                            s.navigate(self, String::new());
                                        }
                                        if can_switch && ui.link(self.t("folder.switchAccount")).clicked() {
                                            change_account = true;
                                        }
                                    });
                                });
                            }
                            let list_h = (height
                                - if s.local { 219. } else { 178. }
                                - if editing { if s.path.is_empty() { 78. } else { 42. } } else { 0. }
                                - if s.browser.read_only || s.error.is_some() { 30. } else { 0. }
                                - if compact { 34. } else { 0. })
                            .max(70.);
                            let places = if s.local {
                                s.browser.places.clone()
                            } else {
                                vec![
                                    (self.t("folder.myFiles"), "personal".into()),
                                    (self.t("folder.teamFiles"), "team".into()),
                                ]
                            };
                            let side_width = if compact { 0. } else { 142. };
                            let mut category = None;
                            let mut shortcut = None;
                            let mut place = |ui: &mut Ui, label: &str, target: &str| {
                                let active = if s.local {
                                    target == s.path
                                } else {
                                    (target == "team") == s.browser.team
                                };
                                let button = egui::Button::new(
                                    RichText::new(label)
                                        .color(if active { p.accent_text } else { p.text })
                                        .size(13.),
                                )
                                .fill(if active {
                                    p.accent_soft
                                } else {
                                    egui::Color32::TRANSPARENT
                                })
                                .stroke(Stroke::NONE)
                                .rounding(6.)
                                .truncate();
                                if ui
                                    .add_sized(
                                        [if compact { 105. } else { side_width - 8. }, 30.],
                                        button,
                                    )
                                    .on_hover_text(label)
                                    .clicked()
                                {
                                    if s.local {
                                        shortcut = Some(target.to_owned());
                                    } else {
                                        category = Some(target == "team");
                                    }
                                }
                            };
                            if compact {
                                egui::ScrollArea::horizontal()
                                    .id_salt("quick-horizontal")
                                    .show(ui, |ui| {
                                        ui.horizontal(|ui| {
                                            for (label, path) in &places {
                                                place(ui, label, path);
                                            }
                                        });
                                    });
                            }
                            ui.horizontal_top(|ui| {
                                if !compact {
                                    ui.allocate_ui_with_layout(
                                        vec2(side_width, list_h),
                                        Layout::top_down(Align::Min),
                                        |ui| {
                                            ui.set_width(side_width);
                                            ui.spacing_mut().item_spacing.y = 3.;
                                            egui::ScrollArea::vertical()
                                                .id_salt("places")
                                                .max_height(list_h)
                                                .auto_shrink([false, false])
                                                .show(ui, |ui| {
                                                    for (label, path) in &places {
                                                        place(ui, label, path);
                                                    }
                                                });
                                        },
                                    );
                                    let pos = ui.cursor().left_top();
                                    ui.painter().line_segment(
                                        [pos, pos + vec2(0., list_h)],
                                        Stroke::new(1.0_f32, p.border_subtle),
                                    );
                                    ui.add_space(6.);
                                }
                                ui.vertical(|ui| {
                                    ui.set_width(ui.available_width());
                                    egui::ScrollArea::vertical()
                                        .id_salt((
                                            "folders",
                                            s.local,
                                            s.browser.team,
                                            if s.local { &s.path } else { "" },
                                        ))
                                        .auto_shrink([false, false])
                                        .max_height(list_h)
                                        .show(ui, |ui| {
                                            if let Some(warn) = &s.warning {
                                                ui.horizontal_wrapped(|ui| {
                                                    ui.colored_label(p.warn, warn);
                                                    if ui.button(self.t("task.retry")).clicked() {
                                                        go = Some(String::new());
                                                    }
                                                });
                                            }
                                            if s.pending.is_some() {
                                                ui.spinner();
                                            }
                                            if s.local {
                                                let mut count = 0;
                                                ui.spacing_mut().item_spacing.y = 2.;
                                                for path in &s.folders {
                                                    let label =
                                                        path.rsplit('/').next().unwrap_or(path);
                                                    if !s.browser.show_hidden
                                                        && label.starts_with('.')
                                                    {
                                                        continue;
                                                    }
                                                    count += 1;
                                                    let (r, resp) = ui.allocate_exact_size(
                                                        vec2(ui.available_width(), 31.),
                                                        Sense::click(),
                                                    );
                                                    if !ui.is_rect_visible(r) && !resp.has_focus() {
                                                        continue;
                                                    }
                                                    let selected =
                                                        s.browser.selected.as_ref() == Some(path);
                                                    if selected
                                                        || resp.hovered()
                                                        || resp.has_focus()
                                                    {
                                                        ui.painter().rect_filled(
                                                            r,
                                                            5.,
                                                            if selected {
                                                                p.accent_soft
                                                            } else {
                                                                p.surface_hover
                                                            },
                                                        );
                                                    }
                                                    let color = if selected {
                                                        p.accent_text
                                                    } else {
                                                        p.text
                                                    };
                                                    paint_folder_glyph(
                                                        ui.painter(),
                                                        r.left_center() + vec2(16., 0.),
                                                        if selected {
                                                            color
                                                        } else {
                                                            p.text_secondary
                                                        },
                                                    );
                                                    ui.painter().text(
                                                        r.left_center() + vec2(32., 0.),
                                                        Align2::LEFT_CENTER,
                                                        fit_path(ui, label, 13.5, r.width() - 43.),
                                                        FontId::proportional(13.5),
                                                        color,
                                                    );
                                                    if resp.double_clicked() {
                                                        go = Some(path.clone());
                                                    } else if resp.clicked() {
                                                        s.browser.selected = Some(path.clone());
                                                    }
                                                    resp.on_hover_text(path).on_hover_cursor(
                                                        egui::CursorIcon::PointingHand,
                                                    );
                                                }
                                                if count == 0
                                                    && s.pending.is_none()
                                                    && s.error.is_none()
                                                {
                                                    ui.weak(self.t("wizard.noFolders"));
                                                }
                                            } else {
                                                let roots: Vec<_> = s
                                                    .browser
                                                    .roots
                                                    .iter()
                                                    .filter(|x| is_team(x) == s.browser.team)
                                                    .cloned()
                                                    .collect();
                                                if roots.is_empty()
                                                    && s.pending.is_none()
                                                    && s.error.is_none()
                                                    && s.warning.is_none()
                                                {
                                                    ui.weak(self.t("wizard.noFolders"));
                                                }
                                                go = s.browser.tree.rows(ui, self, false, &roots, &s.path, None).or(go.take());
                                            }
                                        });
                                });
                            });
                            if shortcut.is_some() {
                                go = shortcut;
                            }
                            if let Some(team) = category {
                                s.browser.team = team;
                                s.browser.read_only = false;
                                s.browser.selected = None;
                                go = None;
                                s.pending = None;
                                s.path.clear();
                                s.address.clear();
                                s.warning.clone_from(&s.browser.catalog_warning);
                                s.error = None;
                                if s.browser.roots.is_empty() {
                                    s.navigate(self, String::new());
                                }
                            }
                        });
                        ui.separator();
                        let selected = s.selection();
                        let label = if selected.is_empty() {
                            self.t("action.selectFolder")
                        } else if s.local {
                            pc_folder_label(self.lang, selected)
                        } else {
                            nas_folder_label(self.lang, selected)
                        };
                        ui.label(
                            RichText::new(fit_path(ui, &label, 13., body_width - 6.))
                                .size(13.)
                                .color(p.text_secondary),
                        )
                        .on_hover_text(selected);
                        if s.browser.read_only && s.error.is_none() {
                            let hint = self.t("folder.readOnly");
                            ui.colored_label(p.warn, fit_path(ui, &hint, 12., body_width - 12.)).on_hover_text(hint);
                        }
                        if let Some(error) = &s.error {
                            ui.horizontal(|ui| {
                                ui.label(
                                    RichText::new(fit_path(ui, error, 12., body_width - 74.))
                                        .size(12.)
                                        .color(p.danger),
                                )
                                .on_hover_text(error);
                                if !editing && ui.button(self.t("task.retry")).clicked() {
                                    go = Some(s.path.clone());
                                }
                            });
                        }
                        let mut volumes: Vec<_> = s
                            .browser
                            .roots
                            .iter()
                            .filter(|path| !is_team(path))
                            .filter_map(|r| r.rsplit_once('/').map(|(v, _)| v.to_owned()))
                            .collect();
                        volumes.dedup();
                        let top =
                            !s.local && s.path.is_empty() && !s.browser.team && !volumes.is_empty();
                        if editing {
                            if top {
                                let label = |v: &str| {
                                    i18n::tf(
                                        self.lang,
                                        "folder.storage",
                                        &[(
                                            "id",
                                            v.trim_start_matches("/vol")
                                                .split('/')
                                                .next()
                                                .unwrap_or(""),
                                        )],
                                    )
                                };
                                egui::ComboBox::from_id_salt("folder-volume")
                                    .selected_text(label(&s.browser.volume))
                                    .show_ui(ui, |ui| {
                                        for v in &volumes {
                                            ui.selectable_value(
                                                &mut s.browser.volume,
                                                v.clone(),
                                                label(v),
                                            );
                                        }
                                    });
                            }
                            let field = ui.add_enabled(
                                !busy,
                                egui::TextEdit::singleline(&mut s.new_folder_name)
                                    .desired_width(f32::INFINITY)
                                    .hint_text(self.t("wizard.newFolderHint"))
                                    .margin(Margin::symmetric(8., 6.)),
                            );
                            create = !busy
                                && field.lost_focus()
                                && ui.input(|i| i.key_pressed(egui::Key::Enter));
                        }
                        ui.horizontal(|ui| {
                            if !editing {
                                let can_create = (!s.path.is_empty() || top)
                                    && !s.browser.read_only
                                    && !verifying
                                    && s.pending.is_none()
                                    && s.error.is_none()
                                    && s.path == s.address;
                                let new_folder = ui
                                    .add_enabled_ui(can_create, |ui| {
                                        secondary_button(
                                            ui,
                                            &p,
                                            if compact {
                                                "+".into()
                                            } else {
                                                self.t("wizard.newFolder")
                                            },
                                            vec2(if compact { 28. } else { 94. }, 32.),
                                        )
                                    })
                                    .inner
                                    .on_hover_text(self.t("wizard.newFolder"));
                                if s.browser.read_only {
                                    new_folder.on_disabled_hover_text(self.t("folder.readOnly"));
                                } else if !s.local && s.browser.team && s.path.is_empty() {
                                    new_folder.on_disabled_hover_text(self.t("folder.teamRootHint"));
                                } else if new_folder.clicked() {
                                    s.creating_folder = true;
                                    s.browser.volume = volumes.first().cloned().unwrap_or_default();
                                    s.new_folder_name.clear();
                                }
                            }
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                let can_confirm = !verifying && s.allows_selection(self.draft.mode);
                                let key = if !editing
                                    && matches!(s.purpose, FolderPurpose::LogExport(_))
                                {
                                    "logExport.saveHere"
                                } else if s.local && !editing {
                                    "folder.chooseHere"
                                } else {
                                    "common.confirm"
                                };
                                let size = vec2(if compact { 58. } else { 84. }, 32.);
                                if ui
                                    .add_enabled_ui(
                                        if editing {
                                            !busy && !s.browser.read_only && !s.new_folder_name.trim().is_empty()
                                        } else {
                                            can_confirm
                                        },
                                        |ui| primary_button(ui, &p, self.t(key), size),
                                    )
                                    .inner
                                    .clicked()
                                {
                                    if editing {
                                        create = true;
                                    } else {
                                        accept = true;
                                    }
                                }
                                if ui
                                    .add_enabled_ui(!busy, |ui| {
                                        secondary_button(ui, &p, self.t("common.cancel"), size)
                                    })
                                    .inner
                                    .clicked()
                                {
                                    if editing {
                                        s.creating_folder = false;
                                        s.error = None;
                                    } else {
                                        cancel = true;
                                    }
                                }
                                if busy {
                                    ui.spinner();
                                }
                            });
                        });
                    });
            });
        if change_account {
            self.wizard.step = super::wizard::Step::Devices;
            self.wizard.error.clear();
            return;
        }
        if accept && s.local && !Path::new(s.selection()).is_dir() {
            s.error = Some(self.t("folder.unavailable"));
            accept = false;
        }
        if accept && !cancel && !s.local && !verified {
            // A selected directory can disappear or lose access while the dialog is open.
            s.browser.confirming = true;
            s.pending = Some(self.folder_listing(false, s.path.clone()));
            self.picker = Some(s);
            ctx.request_repaint();
        } else if accept && !cancel {
            let target = s.selection().to_owned();
            match s.purpose {
                FolderPurpose::LogExport(kind) => self.start_log_export(kind, target),
                FolderPurpose::SyncPath if s.local => self.draft.pc_path = target,
                FolderPurpose::SyncPath => {
                    self.wizard.read_only_root = s.browser.read_only.then(|| target.clone());
                    self.draft.nas_path = target;
                }
            }
        } else if !cancel {
            if create {
                s.create(self);
            }
            if let Some(path) = go {
                if back {
                    s.history.pop();
                } else if s.local && path != s.path {
                    s.history.push(s.path.clone());
                }
                s.browser.selected = None;
                s.navigate(self, path);
            }
            self.picker = Some(s);
        }
    }
}

fn folder_message(app: &App, message: &str) -> String {
    message.split(' ').map(|part| {
        if part.starts_with("folder.") || part.starts_with("connection.") || part.starts_with("wizard.") {
            app.t(part)
        } else { part.to_owned() }
    }).collect::<Vec<_>>().join(" ")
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
        outline
            .into_iter()
            .map(|(x, y)| center + vec2(x, y))
            .collect(),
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
                    return format!(
                        "{storage} / {} / {folder}",
                        i18n::t(lang, "folder.teamFiles")
                    );
                }
                return format!("{storage} / {} / {folder}", i18n::t(lang, "folder.myFiles"));
            }
        }
    }
    path.to_owned()
}

#[cfg(test)]
mod tests;
