use crate::i18n::{self, Lang};
use ksni::{
    blocking::TrayMethods,
    menu::{CheckmarkItem, StandardItem, SubMenu},
    Icon, MenuItem,
};
use std::path::PathBuf;
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};
use wayland_client::{globals::GlobalListContents, protocol::wl_registry::WlRegistry};
use wayland_protocols::xdg::activation::v1::client::xdg_activation_v1::XdgActivationV1;

const RATE_REFRESH_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub enum Action {
    Open(Option<String>),
    OpenLogs(Option<String>),
    OpenSettings(Option<String>),
    OpenFolder(PathBuf),
    PauseAll,
    ResumeAll,
    RecheckAll,
    ToggleSpeedLimit,
    Quit(Option<String>),
}

impl Action {
    pub fn is_background(&self) -> bool {
        matches!(
            self,
            Action::OpenFolder(_)
                | Action::PauseAll
                | Action::ResumeAll
                | Action::RecheckAll
                | Action::ToggleSpeedLimit
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrayTask {
    pub id: u32,
    pub name: String,
    pub pc_path: PathBuf,
    pub running: bool,
    pub syncing: bool,
    pub paused: bool,
    pub alert: bool,
    pub can_pause: bool,
    pub can_resume: bool,
    pub can_recheck: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrayRecentEntry {
    pub label: String,
    pub open_path: Option<PathBuf>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraySnapshot {
    pub lang: Lang,
    pub minimal: bool,
    pub has_alert: bool,
    pub alert_count: usize,
    pub total_tasks: usize,
    pub running_tasks: usize,
    pub syncing_tasks: usize,
    pub active_rates: Option<String>,
    pub tooltip_rates: String,
    pub tasks: Vec<TrayTask>,
    pub places_hub: Option<PathBuf>,
    pub recent: Vec<TrayRecentEntry>,
    pub speed_limit_active: bool,
    pub upload_limit_kb: u32,
    pub download_limit_kb: u32,
}

impl Default for TraySnapshot {
    fn default() -> Self {
        Self {
            lang: Lang::En,
            minimal: false,
            has_alert: false,
            alert_count: 0,
            total_tasks: 0,
            running_tasks: 0,
            syncing_tasks: 0,
            active_rates: None,
            tooltip_rates: String::new(),
            tasks: Vec::new(),
            places_hub: None,
            recent: Vec::new(),
            speed_limit_active: false,
            upload_limit_kb: 0,
            download_limit_kb: 0,
        }
    }
}

impl TraySnapshot {
    /// True when only live transfer rates changed relative to `other`.
    fn only_rates_changed(&self, other: &Self) -> bool {
        self.lang == other.lang
            && self.minimal == other.minimal
            && self.has_alert == other.has_alert
            && self.alert_count == other.alert_count
            && self.total_tasks == other.total_tasks
            && self.running_tasks == other.running_tasks
            && self.syncing_tasks == other.syncing_tasks
            && self.tasks == other.tasks
            && self.places_hub == other.places_hub
            && self.recent == other.recent
            && self.speed_limit_active == other.speed_limit_active
            && self.upload_limit_kb == other.upload_limit_kb
            && self.download_limit_kb == other.download_limit_kb
            && (self.active_rates != other.active_rates || self.tooltip_rates != other.tooltip_rates)
    }
}

/// Escape underscores so DBusMenu displays literal `_` instead of mnemonics.
fn escape_menu_label(text: &str) -> String {
    text.replace('_', "__")
}

fn format_speed_limit_label(snap: &TraySnapshot) -> String {
    let limits = match (snap.upload_limit_kb > 0, snap.download_limit_kb > 0) {
        (true, true) => Some(format!(
            "↑ {} · ↓ {}",
            crate::traffic::speed_label(u64::from(snap.upload_limit_kb) * 1024),
            crate::traffic::speed_label(u64::from(snap.download_limit_kb) * 1024),
        )),
        (true, false) => Some(format!(
            "↑ {}",
            crate::traffic::speed_label(u64::from(snap.upload_limit_kb) * 1024),
        )),
        (false, true) => Some(format!(
            "↓ {}",
            crate::traffic::speed_label(u64::from(snap.download_limit_kb) * 1024),
        )),
        (false, false) => None,
    };
    match limits {
        Some(limits) => i18n::t(snap.lang, "tray.speedLimitActive").replace("{limits}", &limits),
        None => i18n::t(snap.lang, "tray.speedLimit"),
    }
}

fn format_status_summary(snap: &TraySnapshot) -> String {
    if snap.has_alert {
        let count = snap.alert_count.max(1);
        return i18n::t(snap.lang, "tray.statusAlert").replace("{count}", &count.to_string());
    }
    if snap.total_tasks == 0 {
        return i18n::t(snap.lang, "tray.statusNoTasks");
    }
    if let Some(rates) = &snap.active_rates {
        return i18n::t(snap.lang, "tray.statusSyncingRates").replace("{rates}", rates);
    }
    if snap.syncing_tasks > 0 {
        return i18n::t(snap.lang, "tray.statusSyncing")
            .replace("{count}", &snap.syncing_tasks.to_string());
    }
    if snap.running_tasks > 0 {
        return if snap.running_tasks == 1 {
            i18n::t(snap.lang, "tray.statusMonitoringOne")
        } else {
            i18n::t(snap.lang, "tray.statusMonitoring")
                .replace("{count}", &snap.running_tasks.to_string())
        };
    }
    if snap.total_tasks == 1 {
        i18n::t(snap.lang, "tray.statusPausedOne")
    } else {
        i18n::t(snap.lang, "tray.statusPaused").replace("{count}", &snap.total_tasks.to_string())
    }
}

struct Item {
    snapshot: TraySnapshot,
    icons: Vec<Icon>,
    icons_alert: Vec<Icon>,
    minimal_icons: Vec<Icon>,
    minimal_icons_alert: Vec<Icon>,
    activation: ActivationSender,
    online: Arc<std::sync::atomic::AtomicBool>,
}

struct LiveWindow {
    ctx: egui::Context,
    surface: Option<WaylandSurface>,
    x11_window: Option<u32>,
}

#[derive(Clone)]
pub struct ActivationSender {
    sender: mpsc::Sender<Action>,
    window: Arc<Mutex<Option<LiveWindow>>>,
}

impl ActivationSender {
    pub fn send(&self, mut action: Action) {
        let window = self.window.lock().unwrap();
        if let (
            Action::Open(token)
            | Action::OpenLogs(token)
            | Action::OpenSettings(token)
            | Action::Quit(token),
            Some(window),
        ) = (&mut action, window.as_ref())
        {
            // A covered/minimized Wayland window can be waiting on a frame
            // callback. Request activation before waking egui's renderer.
            if let Some(surface) = &window.surface {
                if let Some(token) = token.take() {
                    surface.activate(token);
                }
            } else if let Some(id) = window.x11_window {
                // An iconified window cannot paint the queued egui commands
                // until the WM has mapped it in response to a MapRequest.
                let _ = restore_x11(id);
            }
        }
        let _ = self.sender.send(action);
        if let Some(window) = window.as_ref() {
            window.ctx.request_repaint();
        }
    }
}

impl Item {
    fn activation_token() -> Option<String> {
        ksni::current_xdg_activation_token().or_else(|| {
            // Some hosts deliver the token just after the click event.
            std::thread::sleep(Duration::from_millis(1));
            ksni::current_xdg_activation_token()
        })
    }

    fn open(&self) {
        self.activation.send(Action::Open(Self::activation_token()));
    }

    fn open_logs(&self) {
        self.activation
            .send(Action::OpenLogs(Self::activation_token()));
    }

    fn open_settings(&self) {
        self.activation
            .send(Action::OpenSettings(Self::activation_token()));
    }

    fn quit(&self) {
        self.activation.send(Action::Quit(Self::activation_token()));
    }
}

impl ksni::Tray for Item {
    fn id(&self) -> String {
        "fnsync".into()
    }
    fn title(&self) -> String {
        i18n::t(self.snapshot.lang, "app.name")
    }
    fn tool_tip(&self) -> ksni::ToolTip {
        let description = if self.snapshot.tooltip_rates.is_empty() {
            format_status_summary(&self.snapshot)
        } else {
            format!(
                "{}\n{}",
                format_status_summary(&self.snapshot),
                self.snapshot.tooltip_rates
            )
        };
        ksni::ToolTip {
            title: self.title(),
            description,
            ..Default::default()
        }
    }
    fn icon_pixmap(&self) -> Vec<Icon> {
        match (self.snapshot.minimal, self.snapshot.has_alert) {
            (false, false) => self.icons.clone(),
            (false, true) => self.icons_alert.clone(),
            (true, false) => self.minimal_icons.clone(),
            (true, true) => self.minimal_icons_alert.clone(),
        }
    }
    fn activate(&mut self, _: i32, _: i32) {
        self.open();
    }
    fn menu(&self) -> Vec<MenuItem<Self>> {
        let snap = &self.snapshot;
        let lang = snap.lang;
        let mut items: Vec<MenuItem<Self>> = Vec::new();

        // 1. Live status & transfer summary row
        items.push(
            StandardItem {
                label: escape_menu_label(&format_status_summary(snap)),
                enabled: false,
                ..Default::default()
            }
            .into(),
        );
        items.push(MenuItem::Separator);

        // 2. Quick task folder opener + pause/resume all + recheck
        if snap.tasks.len() == 1 {
            let task = &snap.tasks[0];
            let path = task.pc_path.clone();
            let label = i18n::t(lang, "tray.openFolderOne")
                .replace("{name}", &escape_menu_label(&task.name));
            items.push(
                StandardItem {
                    label,
                    activate: Box::new(move |item: &mut Self| {
                        item.activation.send(Action::OpenFolder(path.clone()));
                    }),
                    ..Default::default()
                }
                .into(),
            );
        } else if snap.tasks.len() > 1 {
            let mut folder_items: Vec<MenuItem<Self>> = snap
                .tasks
                .iter()
                .map(|task| {
                    let prefix = if task.alert {
                        "⚠ "
                    } else if task.syncing {
                        "⇅ "
                    } else if task.paused {
                        "⏸ "
                    } else {
                        "● "
                    };
                    let path = task.pc_path.clone();
                    StandardItem {
                        label: format!("{prefix}{}", escape_menu_label(&task.name)),
                        activate: Box::new(move |item: &mut Self| {
                            item.activation.send(Action::OpenFolder(path.clone()));
                        }),
                        ..Default::default()
                    }
                    .into()
                })
                .collect();
            if let Some(hub) = snap.places_hub.clone() {
                folder_items.push(MenuItem::Separator);
                folder_items.push(
                    StandardItem {
                        label: escape_menu_label(&i18n::t(lang, "places.bookmark")),
                        activate: Box::new(move |item: &mut Self| {
                            item.activation.send(Action::OpenFolder(hub.clone()));
                        }),
                        ..Default::default()
                    }
                    .into(),
                );
            }
            items.push(
                SubMenu {
                    label: escape_menu_label(&i18n::t(lang, "tray.openFolders")),
                    submenu: folder_items,
                    ..Default::default()
                }
                .into(),
            );
        }

        if !snap.tasks.is_empty() {
            let any_pause = snap.tasks.iter().any(|t| t.can_pause);
            let any_resume = snap.tasks.iter().any(|t| t.can_resume);
            let any_recheck = snap.tasks.iter().any(|t| t.can_recheck);
            if any_pause {
                items.push(
                    StandardItem {
                        label: escape_menu_label(&i18n::t(lang, "tray.pauseAll")),
                        activate: Box::new(|item: &mut Self| {
                            item.activation.send(Action::PauseAll);
                        }),
                        ..Default::default()
                    }
                    .into(),
                );
            } else {
                items.push(
                    StandardItem {
                        label: escape_menu_label(&i18n::t(lang, "tray.resumeAll")),
                        enabled: any_resume,
                        activate: Box::new(|item: &mut Self| {
                            item.activation.send(Action::ResumeAll);
                        }),
                        ..Default::default()
                    }
                    .into(),
                );
            }
            items.push(
                StandardItem {
                    label: escape_menu_label(&i18n::t(lang, "tray.recheckAll")),
                    enabled: any_recheck,
                    activate: Box::new(|item: &mut Self| {
                        item.activation.send(Action::RecheckAll);
                    }),
                    ..Default::default()
                }
                .into(),
            );
            items.push(MenuItem::Separator);
        }

        // 3. Recent sync activity submenu + speed limit checkmark
        let mut recent_items: Vec<MenuItem<Self>> = if snap.recent.is_empty() {
            vec![StandardItem {
                label: escape_menu_label(&i18n::t(lang, "tray.noRecent")),
                enabled: false,
                ..Default::default()
            }
            .into()]
        } else {
            snap.recent
                .iter()
                .map(|entry| {
                    let open_path = entry.open_path.clone();
                    StandardItem {
                        label: escape_menu_label(&entry.label),
                        activate: Box::new(move |item: &mut Self| match &open_path {
                            Some(path) => item.activation.send(Action::OpenFolder(path.clone())),
                            None => item.open_logs(),
                        }),
                        ..Default::default()
                    }
                    .into()
                })
                .collect()
        };
        recent_items.push(MenuItem::Separator);
        recent_items.push(
            StandardItem {
                label: escape_menu_label(&i18n::t(lang, "tray.viewLogs")),
                activate: Box::new(|item: &mut Self| item.open_logs()),
                ..Default::default()
            }
            .into(),
        );
        items.push(
            SubMenu {
                label: escape_menu_label(&i18n::t(lang, "tray.recentSync")),
                submenu: recent_items,
                ..Default::default()
            }
            .into(),
        );

        items.push(
            CheckmarkItem {
                label: escape_menu_label(&format_speed_limit_label(snap)),
                checked: snap.speed_limit_active,
                activate: Box::new(|item: &mut Self| {
                    item.activation.send(Action::ToggleSpeedLimit);
                }),
                ..Default::default()
            }
            .into(),
        );

        items.push(MenuItem::Separator);

        // 4. App window shortcuts & quit
        items.push(
            StandardItem {
                label: escape_menu_label(&i18n::t(lang, "action.openApp")),
                activate: Box::new(|item: &mut Self| item.open()),
                ..Default::default()
            }
            .into(),
        );
        items.push(
            StandardItem {
                label: escape_menu_label(&i18n::t(lang, "tray.preferences")),
                activate: Box::new(|item: &mut Self| item.open_settings()),
                ..Default::default()
            }
            .into(),
        );
        items.push(
            StandardItem {
                label: escape_menu_label(&i18n::t(lang, "action.quit")),
                activate: Box::new(|item: &mut Self| item.quit()),
                ..Default::default()
            }
            .into(),
        );

        items
    }
    fn watcher_offline(&self, _: ksni::OfflineReason) -> bool {
        self.online
            .store(false, std::sync::atomic::Ordering::Release);
        self.activation.send(Action::Open(None));
        true
    }
    fn watcher_online(&self) {
        self.online
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

pub struct Tray {
    last_snapshot: std::cell::RefCell<TraySnapshot>,
    last_rate_push: std::cell::Cell<Instant>,
    handle: Option<ksni::blocking::Handle<Item>>,
    pub activation: ActivationSender,
    actions: mpsc::Receiver<Action>,
    window: Arc<Mutex<Option<LiveWindow>>>,
    online: Arc<std::sync::atomic::AtomicBool>,
}

fn icon_pixmaps(image: &image::RgbaImage) -> Vec<Icon> {
    [16, 22, 32, 48, 64]
        .into_iter()
        .map(|size| {
            let resized =
                image::imageops::resize(image, size, size, image::imageops::FilterType::Lanczos3);
            let mut data = resized.into_raw();
            for pixel in data.chunks_exact_mut(4) {
                pixel.rotate_right(1);
            }
            Icon {
                width: size as i32,
                height: size as i32,
                data,
            }
        })
        .collect()
}

/// Overlay a crisp alert dot in the bottom-right corner for warning/error states.
fn with_alert_badge(source: &image::RgbaImage) -> image::RgbaImage {
    let mut out = source.clone();
    let (w, h) = out.dimensions();
    let dim = w.min(h) as f32;
    let cx = dim * 0.805;
    let cy = dim * 0.805;
    let r_fill = dim * 0.135;
    let r_ring = dim * 0.168;
    let aa = 1.5_f32;
    let x0 = ((cx - r_ring - aa).floor().max(0.0)) as u32;
    let x1 = ((cx + r_ring + aa).ceil().min((w.saturating_sub(1)) as f32)) as u32;
    let y0 = ((cy - r_ring - aa).floor().max(0.0)) as u32;
    let y1 = ((cy + r_ring + aa).ceil().min((h.saturating_sub(1)) as f32)) as u32;

    for y in y0..=y1 {
        for x in x0..=x1 {
            let dx = x as f32 + 0.5 - cx;
            let dy = y as f32 + 0.5 - cy;
            let dist = (dx * dx + dy * dy).sqrt();
            if dist >= r_ring + aa {
                continue;
            }
            let outer_a = ((r_ring + aa - dist) / (2.0 * aa)).clamp(0.0, 1.0);
            let inner_t = ((r_fill + aa * 0.5 - dist) / aa).clamp(0.0, 1.0);
            // Vivid red (#EF4444) core with clean white halo for light & dark top bars.
            let sr = 255.0 * (1.0 - inner_t) + 239.0 * inner_t;
            let sg = 255.0 * (1.0 - inner_t) + 68.0 * inner_t;
            let sb = 255.0 * (1.0 - inner_t) + 68.0 * inner_t;
            let sa = outer_a * (0.96 * (1.0 - inner_t) + 1.0 * inner_t);

            let dst = out.get_pixel_mut(x, y);
            let da = dst.0[3] as f32 / 255.0;
            let out_a = sa + da * (1.0 - sa);
            if out_a <= 0.0 {
                continue;
            }
            let blend = |sc: f32, dc: u8| -> u8 {
                ((sc * sa + dc as f32 * da * (1.0 - sa)) / out_a)
                    .round()
                    .clamp(0.0, 255.0) as u8
            };
            dst.0 = [
                blend(sr, dst.0[0]),
                blend(sg, dst.0[1]),
                blend(sb, dst.0[2]),
                (out_a * 255.0).round().clamp(0.0, 255.0) as u8,
            ];
        }
    }
    out
}

impl Tray {
    pub fn start(snapshot: TraySnapshot, image: &image::RgbaImage) -> Self {
        let (sender, actions) = mpsc::channel();
        let window = Arc::new(Mutex::new(None));
        let online = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let icons = icon_pixmaps(image);
        let icons_alert = icon_pixmaps(&with_alert_badge(image));
        let minimal_image =
            image::load_from_memory(include_bytes!("../assets/fnsync-tray-minimal.png"))
                .expect("embedded minimal tray icon")
                .to_rgba8();
        let minimal_icons = icon_pixmaps(&minimal_image);
        let minimal_icons_alert = icon_pixmaps(&with_alert_badge(&minimal_image));
        let activation = ActivationSender {
            sender,
            window: window.clone(),
        };
        let item = Item {
            snapshot: snapshot.clone(),
            icons,
            icons_alert,
            minimal_icons,
            minimal_icons_alert,
            activation: activation.clone(),
            online: online.clone(),
        };
        let handle = item
            .assume_sni_available(true)
            .spawn()
            .map_err(|error| {
                eprintln!("System tray unavailable: {error}");
            })
            .ok();
        Self {
            last_snapshot: std::cell::RefCell::new(snapshot),
            last_rate_push: std::cell::Cell::new(Instant::now()),
            handle,
            activation,
            actions,
            window,
            online,
        }
    }

    pub fn sync_app(&self, app: &crate::ui::App) {
        let next = app.tray_snapshot();
        {
            let prev = self.last_snapshot.borrow();
            if *prev == next {
                return;
            }
            if next.only_rates_changed(&prev)
                && self.last_rate_push.get().elapsed() < RATE_REFRESH_INTERVAL
            {
                return;
            }
        }
        self.last_snapshot.replace(next.clone());
        self.last_rate_push.set(Instant::now());
        if let Some(handle) = &self.handle {
            handle.update(|item| item.snapshot = next);
        }
    }

    pub fn attach_window(
        &self,
        handles: &(impl raw_window_handle::HasWindowHandle + raw_window_handle::HasDisplayHandle),
        ctx: &egui::Context,
        token: Option<String>,
    ) {
        use raw_window_handle::RawWindowHandle;
        let x11_window = match handles.window_handle().ok().map(|h| h.as_raw()) {
            Some(RawWindowHandle::Xlib(window)) => u32::try_from(window.window).ok(),
            Some(RawWindowHandle::Xcb(window)) => Some(window.window.get()),
            _ => None,
        };
        *self.window.lock().unwrap() = Some(LiveWindow {
            ctx: ctx.clone(),
            surface: WaylandSurface::from_window(handles),
            x11_window,
        });
        if let Some(token) = token {
            self.activate(token);
        }
    }

    // An Open may have arrived between native windows, before attach_window.
    pub fn activate(&self, token: String) {
        let window = self.window.lock().unwrap();
        if let Some(window) = window.as_ref() {
            if let Some(surface) = &window.surface {
                surface.activate(token);
            } else if let Some(id) = window.x11_window {
                let _ = finish_x11_startup(id, &token);
            }
        }
    }

    pub fn detach_window(&self) {
        if let Some(window) = self.window.lock().unwrap().take() {
            if let Some(surface) = window.surface {
                surface.unmap();
            }
        }
    }

    pub fn shutdown_background(&self) -> impl FnOnce() + Send + 'static {
        let handle = self.handle.clone();
        move || {
            if let Some(handle) = handle { handle.shutdown().wait(); }
        }
    }
    pub fn available(&self) -> bool {
        self.online.load(std::sync::atomic::Ordering::Acquire)
            && self
                .handle
                .as_ref()
                .is_some_and(|handle| !handle.is_closed())
    }
    pub fn poll(&self) -> Option<Action> {
        self.actions.try_recv().ok()
    }

    // A hidden Wayland surface cannot reliably receive redraws. The main thread
    // owns the same task manager while the native window is closed.
    pub fn wait(&self, app: &mut crate::ui::App) -> Action {
        self.sync_app(app);
        loop {
            if !self.available() {
                return Action::Open(None);
            }
            match self.actions.recv_timeout(Duration::from_millis(500)) {
                Ok(action) if action.is_background() => {
                    app.handle_tray_background_action(action);
                    self.sync_app(app);
                }
                Ok(action) => return action,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    app.background_update();
                    self.sync_app(app);
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => return Action::Open(None),
            }
        }
    }
}

fn restore_x11(window: u32) -> Result<(), Box<dyn std::error::Error>> {
    use x11rb::protocol::xproto::ConnectionExt;
    let (connection, _) = x11rb::connect(None)?;
    connection.map_window(window)?.check()?;
    Ok(())
}

// Desktop launchers use the startup-notification protocol on X11. A reused
// window must also tell the host when the launch feedback can end.
fn finish_x11_startup(window: u32, token: &str) -> Result<(), Box<dyn std::error::Error>> {
    use x11rb::connection::Connection;
    use x11rb::protocol::xproto::{
        AtomEnum, ClientMessageEvent, ConnectionExt, EventMask, PropMode,
    };
    use x11rb::wrapper::ConnectionExt as _;

    let (conn, screen) = x11rb::connect(None)?;
    let root = conn.setup().roots[screen].root;
    let startup_id = conn.intern_atom(false, b"_NET_STARTUP_ID")?.reply()?.atom;
    let first = conn
        .intern_atom(false, b"_NET_STARTUP_INFO_BEGIN")?
        .reply()?
        .atom;
    let next = conn.intern_atom(false, b"_NET_STARTUP_INFO")?.reply()?.atom;
    conn.change_property8(
        PropMode::REPLACE,
        window,
        startup_id,
        AtomEnum::STRING,
        token.as_bytes(),
    )?;

    let escaped = token.replace('\\', "\\\\").replace('"', "\\\"");
    let message = format!("remove: ID=\"{escaped}\"\0");
    for (index, part) in message.as_bytes().chunks(20).enumerate() {
        let mut bytes = [0; 20];
        bytes[..part.len()].copy_from_slice(part);
        let atom = if index == 0 { first } else { next };
        let event = ClientMessageEvent::new(8, window, atom, bytes);
        conn.send_event(false, root, EventMask::PROPERTY_CHANGE, event)?;
    }
    // This connection is short-lived. Wait for the server before closing it.
    conn.get_input_focus()?.reply()?;
    Ok(())
}

struct Activation;
impl wayland_client::Dispatch<WlRegistry, GlobalListContents> for Activation {
    fn event(
        _: &mut Self,
        _: &WlRegistry,
        _: wayland_client::protocol::wl_registry::Event,
        _: &GlobalListContents,
        _: &wayland_client::Connection,
        _: &wayland_client::QueueHandle<Self>,
    ) {
    }
}
wayland_client::delegate_noop!(Activation: XdgActivationV1);

struct WaylandSurface {
    surface: wayland_client::protocol::wl_surface::WlSurface,
    connection: wayland_client::Connection,
    activation: std::sync::OnceLock<Option<XdgActivationV1>>,
}

impl WaylandSurface {
    pub fn from_window(cc: &(impl raw_window_handle::HasDisplayHandle + raw_window_handle::HasWindowHandle)) -> Option<Self> {
        use raw_window_handle::{
            RawDisplayHandle, RawWindowHandle,
        };
        use wayland_client::{
            backend::{Backend, ObjectId},
            protocol::wl_surface::WlSurface,
            Connection, Proxy,
        };
        let RawDisplayHandle::Wayland(display) = cc.display_handle().ok()?.as_raw() else {
            return None;
        };
        let RawWindowHandle::Wayland(window) = cc.window_handle().ok()?.as_raw() else {
            return None;
        };
        // eframe owns both handles. It runs our on_exit before destroying its
        // window, and we drop these borrowed Wayland proxies inside on_exit.
        let backend = unsafe { Backend::from_foreign_display(display.display.as_ptr().cast()) };
        let connection = Connection::from_backend(backend);
        let id =
            unsafe { ObjectId::from_ptr(WlSurface::interface(), window.surface.as_ptr().cast()) }
                .ok()?;
        let surface = WlSurface::from_id(&connection, id).ok()?;
        Some(Self {
            surface,
            connection,
            activation: Default::default(),
        })
    }

    fn activate(&self, token: String) {
        let activation = self.activation.get_or_init(|| {
            let (globals, queue) =
                wayland_client::globals::registry_queue_init::<Activation>(&self.connection)
                    .ok()?;
            let activation = globals.bind(&queue.handle(), 1..=1, ()).ok();
            globals.destroy();
            activation
        });
        if let Some(activation) = activation {
            activation.activate(token, &self.surface);
            let _ = self.connection.flush();
        }
    }

    // winit defers destruction until the next event-loop iteration. Unmap
    // before pausing the event loop in the tray.
    fn unmap(self) {
        if let Some(Some(activation)) = self.activation.into_inner() {
            activation.destroy();
        }
        self.surface.attach(None, 0, 0);
        self.surface.commit();
        let _ = self.connection.flush();
    }
}

#[cfg(test)]
mod minimal_tests {
    use super::*;
    #[test]
    fn minimal_tray_preserves_transparency_and_sni_byte_order() {
        let source=image::load_from_memory(include_bytes!("../assets/fnsync-tray-minimal.png")).unwrap().to_rgba8();
        assert_eq!(source.get_pixel(0,0).0[3],0);
        assert!(source.pixels().any(|p|p.0==[255,255,255,255]));
        assert!(source.pixels().any(|p|p.0==[0,0,0,255]));
        let (mut min_x, mut max_x, mut min_y, mut max_y) = (source.width(), 0, source.height(), 0);
        for (x, y, p) in source.enumerate_pixels() {
            if p.0[3] > 0 {
                min_x = min_x.min(x);
                max_x = max_x.max(x);
                min_y = min_y.min(y);
                max_y = max_y.max(y);
            }
        }
        assert!((max_x - min_x + 1) * 100 >= source.width() * 90, "minimal tray glyph should fill >=90% width");
        assert!((max_y - min_y + 1) * 100 >= source.height() * 64, "minimal tray glyph should fill >=64% height");
        let icons=icon_pixmaps(&source);
        assert_eq!(icons.iter().map(|i|i.width).collect::<Vec<_>>(),[16,22,32,48,64]);
        for icon in icons {
            assert_eq!(icon.data.len(),(icon.width*icon.height*4)as usize);
            assert_eq!(&icon.data[..4],&[0,0,0,0]);
            assert!(icon.data.chunks_exact(4).any(|p|p[0]>0 && p[1]>240 && p[2]>240 && p[3]>240));
        }
        let (sender,_receive)=mpsc::channel();
        let activation=ActivationSender { sender, window:Arc::new(Mutex::new(None)) };
        let normal_img = image::load_from_memory(include_bytes!("../assets/fnsync.png")).unwrap().to_rgba8();
        let normal_alert_img = with_alert_badge(&normal_img);
        let minimal_alert_img = with_alert_badge(&source);
        assert_eq!(minimal_alert_img.get_pixel(0, 0).0[3], 0);
        assert!(minimal_alert_img.get_pixel(206, 206).0[0] > 220);
        assert!(minimal_alert_img.get_pixel(206, 206).0[1] < 90);
        assert_eq!(minimal_alert_img.get_pixel(206, 206).0[3], 255);
        let mut item=Item {
            snapshot: TraySnapshot { lang: Lang::En, minimal: false, ..Default::default() },
            icons: icon_pixmaps(&normal_img),
            icons_alert: icon_pixmaps(&normal_alert_img),
            minimal_icons: icon_pixmaps(&source),
            minimal_icons_alert: icon_pixmaps(&minimal_alert_img),
            activation,
            online: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        };
        let normal=ksni::Tray::icon_pixmap(&item);
        item.snapshot.minimal=true;
        let minimal=ksni::Tray::icon_pixmap(&item);
        assert_ne!(minimal[2].data,normal[2].data);
        item.snapshot.has_alert=true;
        let minimal_alert=ksni::Tray::icon_pixmap(&item);
        assert_ne!(minimal_alert[2].data,minimal[2].data);
        item.snapshot.minimal=false;
        let normal_alert=ksni::Tray::icon_pixmap(&item);
        assert_ne!(normal_alert[2].data,normal[2].data);
    }

    #[test]
    fn rich_tray_menu_reflects_tasks_recent_speed_limit_and_escapes_underscores() {
        let (sender, receive) = mpsc::channel();
        let activation = ActivationSender { sender, window: Arc::new(Mutex::new(None)) };
        let item = Item {
            snapshot: TraySnapshot {
                lang: Lang::ZhCn,
                minimal: true,
                has_alert: false,
                alert_count: 0,
                total_tasks: 1,
                running_tasks: 1,
                syncing_tasks: 0,
                active_rates: None,
                tooltip_rates: "↑ 0 B/s    ↓ 0 B/s".into(),
                tasks: vec![TrayTask {
                    id: 1,
                    name: "FN_Drive".into(),
                    pc_path: PathBuf::from("/home/demo/FN_Drive"),
                    running: true,
                    syncing: false,
                    paused: false,
                    alert: false,
                    can_pause: true,
                    can_resume: false,
                    can_recheck: true,
                }],
                places_hub: None,
                recent: vec![TrayRecentEntry {
                    label: "↓ report_2026.pdf · 12:30".into(),
                    open_path: Some(PathBuf::from("/home/demo/FN_Drive/docs")),
                }],
                speed_limit_active: true,
                upload_limit_kb: 1024,
                download_limit_kb: 2048,
            },
            icons: Vec::new(),
            icons_alert: Vec::new(),
            minimal_icons: Vec::new(),
            minimal_icons_alert: Vec::new(),
            activation,
            online: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        };
        let menu = ksni::Tray::menu(&item);
        let labels: Vec<String> = menu
            .iter()
            .filter_map(|m| match m {
                MenuItem::Standard(s) => Some(s.label.clone()),
                MenuItem::SubMenu(s) => Some(s.label.clone()),
                MenuItem::Checkmark(c) => Some(c.label.clone()),
                _ => None,
            })
            .collect();
        assert!(labels.iter().any(|l| l.contains("监测中 · 1 个任务")), "{labels:?}");
        assert!(labels.iter().any(|l| l.contains("FN__Drive")), "underscores must be escaped: {labels:?}");
        assert!(labels.iter().any(|l| l == "暂停所有任务"), "{labels:?}");
        assert!(labels.iter().any(|l| l == "立即重新检查"), "{labels:?}");
        assert!(labels.iter().any(|l| l == "最近同步"), "{labels:?}");
        assert!(labels.iter().any(|l| l.contains("全局限速") && l.contains("1.0 MB/s")), "{labels:?}");
        assert!(labels.iter().any(|l| l == "偏好设置"), "{labels:?}");

        // Verify recent submenu escapes underscores and holds the View Logs footer.
        let recent_sub = menu.iter().find_map(|m| match m {
            MenuItem::SubMenu(s) if s.label == "最近同步" => Some(&s.submenu),
            _ => None,
        }).expect("recent submenu present");
        let recent_labels: Vec<String> = recent_sub.iter().filter_map(|m| match m {
            MenuItem::Standard(s) => Some(s.label.clone()),
            _ => None,
        }).collect();
        assert!(recent_labels.iter().any(|l| l.contains("report__2026.pdf")), "{recent_labels:?}");
        assert!(recent_labels.iter().any(|l| l == "查看完整同步日志"), "{recent_labels:?}");

        // Verify toggling speed limit checkmark emits ToggleSpeedLimit background action.
        let mut item = item;
        for m in ksni::Tray::menu(&item) {
            if let MenuItem::Checkmark(c) = m {
                assert!(c.checked);
                (c.activate)(&mut item);
            }
        }
        assert!(matches!(receive.try_recv(), Ok(Action::ToggleSpeedLimit)));
    }
}
