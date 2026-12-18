use crate::i18n::{self, Lang};
use ksni::{blocking::TrayMethods, menu::StandardItem, Icon, MenuItem};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;
use wayland_client::{globals::GlobalListContents, protocol::wl_registry::WlRegistry};
use wayland_protocols::xdg::activation::v1::client::xdg_activation_v1::XdgActivationV1;

#[derive(Debug)]
pub enum Action {
    Open(Option<String>),
    Quit(Option<String>),
}

struct Item {
    rates: String,
    lang: Lang,
    icons: Vec<Icon>,
    minimal_icons: Vec<Icon>,
    minimal: bool,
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
        if let (Action::Open(token) | Action::Quit(token), Some(window)) = (&mut action, window.as_ref()) {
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
    fn action(&self, quit: bool) {
        let token = ksni::current_xdg_activation_token().or_else(|| {
            // Some hosts deliver the token just after the click event.
            std::thread::sleep(Duration::from_millis(1));
            ksni::current_xdg_activation_token()
        });
        self.activation.send(if quit { Action::Quit(token) } else { Action::Open(token) });
    }

    fn open(&self) {
        self.action(false);
    }
}

impl ksni::Tray for Item {
    fn id(&self) -> String {
        "fnsync".into()
    }
    fn title(&self) -> String {
        i18n::t(self.lang, "app.name")
    }
    fn tool_tip(&self) -> ksni::ToolTip {
        ksni::ToolTip { title: self.title(), description: self.rates.clone(), ..Default::default() }
    }
    fn icon_pixmap(&self) -> Vec<Icon> {
        if self.minimal { self.minimal_icons.clone() } else { self.icons.clone() }
    }
    fn activate(&mut self, _: i32, _: i32) {
        self.open();
    }
    fn menu(&self) -> Vec<MenuItem<Self>> {
        vec![
            StandardItem {
                label: i18n::t(self.lang, "action.openApp"),
                activate: Box::new(|item: &mut Self| item.open()),
                ..Default::default()
            }
            .into(),
            StandardItem {
                label: i18n::t(self.lang, "action.quit"),
                activate: Box::new(|item: &mut Self| item.action(true)),
                ..Default::default()
            }
            .into(),
        ]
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
    last_rates: std::cell::RefCell<String>,
    minimal: std::cell::Cell<bool>,
    handle: Option<ksni::blocking::Handle<Item>>,
    pub activation: ActivationSender,
    actions: mpsc::Receiver<Action>,
    window: Arc<Mutex<Option<LiveWindow>>>,
    online: Arc<std::sync::atomic::AtomicBool>,
}

fn icon_pixmaps(image: &image::RgbaImage) -> Vec<Icon> {
    [16, 22, 32, 48, 64].into_iter().map(|size| {
        let resized = image::imageops::resize(image, size, size, image::imageops::FilterType::Lanczos3);
        let mut data = resized.into_raw();
        for pixel in data.chunks_exact_mut(4) { pixel.rotate_right(1); }
        Icon { width: size as i32, height: size as i32, data }
    }).collect()
}

impl Tray {
    pub fn start(lang: Lang, image: &image::RgbaImage, minimal: bool) -> Self {
        let (sender, actions) = mpsc::channel();
        let window = Arc::new(Mutex::new(None));
        let online = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let icons = icon_pixmaps(image);
        let minimal_image = image::load_from_memory(include_bytes!("../assets/fnsync-tray-minimal.png"))
            .expect("embedded minimal tray icon").to_rgba8();
        let minimal_icons = icon_pixmaps(&minimal_image);
        let activation = ActivationSender {
            sender,
            window: window.clone(),
        };
        let item = Item {
            rates: crate::traffic::rate_label(),
            lang,
            icons,
            minimal_icons,
            minimal,
            activation: activation.clone(),
            online: online.clone(),
        };
        let handle = item.assume_sni_available(true).spawn()
            .map_err(|error| { eprintln!("System tray unavailable: {error}"); }).ok();
        Self { last_rates: Default::default(), minimal: std::cell::Cell::new(minimal), handle, activation, actions, window, online }
    }

    pub fn set_minimal(&self, minimal: bool) {
        if self.minimal.replace(minimal) != minimal {
            if let Some(handle) = &self.handle { handle.update(|item| item.minimal = minimal); }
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
    pub fn set_lang(&self, language: Lang) {
        if let Some(handle) = &self.handle {
            handle.update(|tray| tray.lang = language);
        }
    }
    fn update_rates(&self) {
        if let Some(handle) = &self.handle {
            let label = crate::traffic::rate_label();
            if *self.last_rates.borrow() != label {
                self.last_rates.replace(label.clone());
                handle.update(|item| item.rates = label);
            }
        }
    }
    pub fn poll(&self) -> Option<Action> {
        self.update_rates();
        self.actions.try_recv().ok()
    }

    // A hidden Wayland surface cannot reliably receive redraws. The main thread
    // owns the same task manager while the native window is closed.
    pub fn wait(&self, app: &mut crate::ui::App) -> Action {
        loop {
            self.set_minimal(app.st.settings.minimal_tray_icon);
            if !self.available() {
                return Action::Open(None);
            }
            match self.actions.recv_timeout(Duration::from_millis(500)) {
                Ok(action) => return action,
                Err(mpsc::RecvTimeoutError::Timeout) => { app.background_update(); self.update_rates(); },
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
        let mut item=Item { rates:String::new(),lang:Lang::En,icons:icon_pixmaps(&image::load_from_memory(include_bytes!("../assets/fnsync.png")).unwrap().to_rgba8()),
            minimal_icons:icon_pixmaps(&source),minimal:false,activation,online:Arc::new(std::sync::atomic::AtomicBool::new(true)) };
        let normal=ksni::Tray::icon_pixmap(&item);
        item.minimal=true;
        assert_ne!(ksni::Tray::icon_pixmap(&item)[2].data,normal[2].data);
    }
}
