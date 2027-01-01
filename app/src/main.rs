mod cli;
mod ctl;
mod desktop_ipc;
mod desktop_places;
mod engine;
mod fonts;
mod i18n;
mod lifecycle;
mod mdns;
mod model;
mod netwatch;
mod power;
mod name_experiment;
mod oauth;
mod proto;
mod session;
mod sync;
mod tasks;
mod task_activity;
mod theme;
mod traffic;
mod desktop_settings;
mod upgrade;
mod updates;
mod watch;
#[cfg(target_os = "linux")]
mod tray;
mod cache_cleanup;
mod ui;

use eframe::egui;

/// Split the arguments after `--ctl`/`--ctl=`: a non-empty action after the
/// equals sign is prepended to the remaining arguments, preserving their
/// order (L-1). `--ctl=status /tmp/a` and `--ctl status /tmp/a` split alike.
fn ctl_rest(command_args: &[String], position: usize) -> Vec<String> {
    let rest: Vec<String> = command_args[position + 1..].to_vec();
    match command_args[position].strip_prefix("--ctl=") {
        Some(action) if !action.is_empty() => {
            let mut joined = vec![action.to_string()];
            joined.extend(rest);
            joined
        }
        _ => rest,
    }
}

fn main() {
    let command_args: Vec<String> = std::env::args().skip(1).collect();
    if command_args.iter().any(|arg| arg == "--version") {
        println!("FNSync {}{} (sync protocol {})", updates::VERSION,
            if updates::COMMIT.is_empty() { String::new() } else { format!(" ({})", updates::COMMIT) },
            sync::gateway::CLIENT_PROTOCOL_VERSION);
        return;
    }
    // `--ctl` only talks to a running desktop instance; it never opens a window.
    if let Some(position) = command_args
        .iter()
        .position(|a| a == "--ctl" || a.starts_with("--ctl="))
    {
        let rest = ctl_rest(&command_args, position);
        if let Err(error) = ctl::run(&rest) {
            eprintln!("FNSync: {error}");
            std::process::exit(1);
        }
        return;
    }
    if command_args
        .iter()
        .any(|a| a == "--transfer" || a.starts_with("--transfer=") || a == "--help")
    {
        if let Err(error) = cli::run(&command_args) {
            eprintln!("FNSync: {error}");
            std::process::exit(1);
        }
        return;
    }
    let mut screenshot: Option<std::path::PathBuf> = None;
    let mut theme_override: Option<model::ThemeMode> = None;
    let mut auto_connect = false;
    let mut auto_scan = false;
    let mut autostart = std::env::args().skip(1).any(|a| a == "--autostart");
    if autostart && !crate::desktop_settings::autostart_enabled() {
        // The entry was removed while the session was still logging in.
        autostart = false;
    }
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        if a == "--screenshot" {
            screenshot = args.next().map(std::path::PathBuf::from);
        } else if let Some(rest) = a.strip_prefix("--screenshot=") {
            screenshot = Some(std::path::PathBuf::from(rest));
        } else if a == "--theme" {
            theme_override = args.next().and_then(|v| model::ThemeMode::from_arg(&v));
        } else if let Some(rest) = a.strip_prefix("--theme=") {
            theme_override = model::ThemeMode::from_arg(rest);
        } else if a == "--auto-scan" {
            // 自检用：启动后立刻对任务目录做一次真实扫描。
            auto_scan = true;
        } else if a == "--auto-connect" {
            // Used by the checks: log in with the saved form immediately so a
            // screenshot can show the connected state.
            auto_connect = true;
        }
    }

    let image = image::load_from_memory(include_bytes!("../assets/fnsync.png"))
        .expect("embedded application icon")
        .to_rgba8();
    let icon = std::sync::Arc::new(egui::IconData {
        width: image.width(),
        height: image.height(),
        rgba: image.as_raw().clone(),
    });
    let check = screenshot.is_some();
    #[cfg(target_os = "linux")]
    let mut activation = std::env::var("XDG_ACTIVATION_TOKEN")
        .or_else(|_| std::env::var("DESKTOP_STARTUP_ID"))
        .ok();
    #[cfg(target_os = "linux")]
    let mut instance = if check {
        None
    } else {
        match desktop_ipc::Instance::acquire(activation.as_deref()) {
            Ok(Some(primary)) => Some(primary),
            Ok(None) => return,
            Err(e) => { eprintln!("FNSync desktop service: {e}"); std::process::exit(1) }
        }
    };
    let (startup_lang, startup_theme) = session::load_startup_prefs();
    let mut startup = Some(lifecycle::Startup::start(screenshot.clone(), theme_override, image.clone()));
    let mut initialized: Option<lifecycle::Initialized> = None;
    let mut size = egui::vec2(900.0, 640.0);
    let mut exit_requested = false;

    // Login autostart can prepare services without opening a native window.
    #[cfg(target_os = "linux")]
    if autostart {
        let preparing = startup.take().unwrap();
        for event in preparing.events {
            if let lifecycle::StartupEvent::Ready(result) = event {
                match result {
                    Ok(mut ready) => {
                        if let (Some(instance), Some(tray)) = (&mut instance, &ready.tray) {
                            let sender = tray.activation.clone();
                            instance.serve(ready.app.as_ref().unwrap().manager.desktop.clone(), move |token| sender.send(tray::Action::Open(token)));
                        }
                        if let Some(tray) = &ready.tray {
                            if tray.available() {
                                let app = ready.app.as_mut().unwrap();
                                app.background_update();
                                match tray.wait(app) {
                                    tray::Action::Open(token) => activation = token,
                                    tray::Action::OpenLogs(token) => {
                                        app.tab = ui::Tab::Logs;
                                        activation = token;
                                    }
                                    tray::Action::OpenSettings(token) => {
                                        app.tab = ui::Tab::Settings;
                                        activation = token;
                                    }
                                    tray::Action::Quit(token) => {
                                        activation = token;
                                        exit_requested = true;
                                    }
                                    _ => {}
                                }
                            }
                        }
                        initialized = Some(ready);
                    }
                    Err(error) => {
                        eprintln!("FNSync initialization failed: {error}");
                        std::process::exit(1);
                    }
                }
                break;
            }
        }
    }

    loop {
        let viewport = egui::ViewportBuilder::default()
            .with_inner_size(size)
            .with_min_inner_size([420.0, 320.0])
            .with_app_id("fnsync")
            .with_icon(icon.clone())
            .with_title("FNSync")
            .with_active(!check);
        let options = eframe::NativeOptions { viewport, ..Default::default() };
        let mut quit = exit_requested;
        let result = eframe::run_native(
            "FNSync",
            options,
            Box::new(|cc| {
                if check { cc.egui_ctx.set_pixels_per_point(1.0); }
                let fonts_ready = initialized.is_some();
                if fonts_ready { fonts::install(&cc.egui_ctx); }
                let logo = cc.egui_ctx.load_texture(
                    "fnsync",
                    egui::ColorImage::from_rgba_unmultiplied(
                        [icon.width as usize, icon.height as usize], &icon.rgba,
                    ),
                    egui::TextureOptions::LINEAR,
                );
                #[cfg(target_os = "linux")]
                if let Some(tray) = initialized.as_ref().and_then(|ready| ready.tray.as_ref()) {
                    tray.attach_window(cc, &cc.egui_ctx, activation.take());
                }
                Ok(Box::new(Window {
                    initialized: &mut initialized,
                    startup: &mut startup,
                    logo,
                    size: &mut size,
                    quit: &mut quit,
                    screenshot: screenshot.clone(),
                    theme_override,
                    startup_lang,
                    startup_theme,
                    fonts_ready,
                    image: image.clone(),
                    auto_connect,
                    auto_scan,
                    shutdown: None,
                    #[cfg(target_os = "linux")]
                    instance: &mut instance,
                    #[cfg(target_os = "linux")]
                    activation: &mut activation,
                    #[cfg(target_os = "linux")]
                    can_hide: {
                        use raw_window_handle::{HasWindowHandle, RawWindowHandle};
                        matches!(cc.window_handle().map(|w| w.as_raw()),
                            Ok(RawWindowHandle::Xlib(_) | RawWindowHandle::Xcb(_)))
                    },
                    #[cfg(target_os = "linux")]
                    hidden: false,
                }))
            }),
        );
        if let Err(error) = result {
            eprintln!("FNSync failed to start: {error}");
            std::process::exit(1);
        }
        #[cfg(target_os = "linux")]
        if let Some(ready) = initialized.as_mut() {
            if let Some(tray) = &ready.tray {
                if !quit && tray.available() {
                    let app = ready.app.as_mut().unwrap();
                    match tray.wait(app) {
                        tray::Action::Open(token) => activation = token,
                        tray::Action::OpenLogs(token) => {
                            app.tab = ui::Tab::Logs;
                            activation = token;
                        }
                        tray::Action::OpenSettings(token) => {
                            app.tab = ui::Tab::Settings;
                            activation = token;
                        }
                        tray::Action::Quit(token) => {
                            activation = token;
                            exit_requested = true;
                        }
                        _ => {}
                    }
                    continue;
                }
            }
        }
        break;
    }
}

struct Shutdown {
    started: std::time::Instant,
    progress: std::sync::Arc<std::sync::Mutex<ShutdownProgress>>,
    retry: std::sync::mpsc::Sender<()>,
    lang: i18n::Lang,
    theme: model::ThemeMode,
}

struct ShutdownProgress {
    completed: usize,
    total: usize,
    rows: Vec<(String, String)>,
    error: Option<String>,
    done: bool,
}

struct Window<'a> {
    initialized: &'a mut Option<lifecycle::Initialized>,
    startup: &'a mut Option<lifecycle::Startup>,
    logo: egui::TextureHandle,
    size: &'a mut egui::Vec2,
    quit: &'a mut bool,
    screenshot: Option<std::path::PathBuf>,
    theme_override: Option<model::ThemeMode>,
    startup_lang: i18n::Lang,
    startup_theme: model::ThemeMode,
    fonts_ready: bool,
    image: image::RgbaImage,
    auto_connect: bool,
    auto_scan: bool,
    shutdown: Option<Shutdown>,
    #[cfg(target_os = "linux")]
    instance: &'a mut Option<desktop_ipc::Instance>,
    #[cfg(target_os = "linux")]
    activation: &'a mut Option<String>,
    #[cfg(target_os = "linux")]
    can_hide: bool,
    #[cfg(target_os = "linux")]
    hidden: bool,
}

impl Window<'_> {
    fn poll_startup(&mut self, ctx: &egui::Context, frame: &eframe::Frame) {
        let Some(startup) = self.startup.as_mut() else { return; };
        let mut outcome = None;
        loop {
            match startup.events.try_recv() {
                Ok(lifecycle::StartupEvent::Step(step)) => startup.step = step,
                Ok(lifecycle::StartupEvent::Fonts(fonts)) => {
                    if let Some(fonts) = fonts {
                        ctx.set_fonts(fonts);
                    }
                    self.fonts_ready = true;
                }
                Ok(lifecycle::StartupEvent::Ready(result)) => { outcome = Some(result); break; }
                Err(std::sync::mpsc::TryRecvError::Empty) => break,
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    self.fonts_ready = true;
                    if startup.error.is_none() {
                        startup.error = Some(i18n::t(self.startup_lang, "lifecycle.startFailed"));
                    }
                    break;
                }
            }
        }
        if let Some(result) = outcome {
            match result {
                Ok(mut ready) => {
                    #[cfg(target_os = "linux")]
                    if let Some(tray) = &ready.tray {
                        if let Some(instance) = self.instance {
                            let sender = tray.activation.clone();
                            instance.serve(ready.app.as_ref().unwrap().manager.desktop.clone(), move |token| sender.send(tray::Action::Open(token)));
                        }
                        tray.attach_window(frame, ctx, self.activation.take());
                    }
                    if self.auto_connect { ready.app.as_mut().unwrap().start_login(); }
                    if self.auto_scan { ready.app.as_mut().unwrap().scan_first_task(); }
                    *self.initialized = Some(ready);
                    *self.startup = None;
                }
                Err(error) => startup.error = Some(error),
            }
        }
    }

    fn begin_shutdown(&mut self, ctx: &egui::Context) {
        *self.quit = true;
        #[cfg(target_os = "linux")]
        { self.hidden = false; }
        ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
        ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(false));
        if self.shutdown.is_some() { return; }
        let ready = self.initialized.as_mut().unwrap();
        let mut app = ready.app.take().unwrap();
        let total = app.manager.shutdown_steps().len();
        let lang = app.lang;
        let theme = app.st.settings.theme;
        app.begin_shutdown();
        let progress = std::sync::Arc::new(std::sync::Mutex::new(ShutdownProgress {
            completed: 0, total: total + 2,
            rows: vec![(String::new(), "lifecycle.waitOperations".into())], error: None, done: false,
        }));
        let shared = progress.clone();
        let context = ctx.clone();
        let (retry, retries) = std::sync::mpsc::channel();
        #[cfg(target_os = "linux")]
        let instance = self.instance.take();
        #[cfg(target_os = "linux")]
        let stop_tray = ready.tray.as_ref().map(|tray| tray.shutdown_background());
        std::thread::spawn(move || {
            loop {
                app.background_update();
                let steps = app.manager.shutdown_steps();
                let rows = if steps.is_empty() {
                    vec![(String::new(), "lifecycle.waitingSettings".into())]
                } else {
                    steps.iter().map(|(id, step)| (app.st.tasks.iter().find(|task| task.id == *id)
                        .map_or_else(String::new, |task| task.name.clone()), (*step).into())).collect()
                };
                {
                    let mut update = shared.lock().unwrap();
                    update.completed = total - steps.len();
                    update.rows = rows;
                }
                context.request_repaint();
                if steps.is_empty() && !app.shutdown_io_pending() { break; }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            loop {
                {
                    let mut update = shared.lock().unwrap();
                    update.rows = vec![(String::new(), "lifecycle.saveState".into())];
                    update.completed = total;
                    update.error = None;
                }
                context.request_repaint();
                let result = app.save_for_shutdown();
                if let Err(error) = result {
                    shared.lock().unwrap().error = Some(error);
                    context.request_repaint();
                    if retries.recv().is_err() { return; }
                } else { break; }
            }
            {
                let mut update = shared.lock().unwrap();
                update.completed = total + 1;
                update.rows = vec![(String::new(), "lifecycle.stopServices".into())];
            }
            // The final task snapshot is on disk; the desktop coordinator now
            // finishes its last accepted work before the process exits.
                    app.finish_places();
                    app.finish_cache_cleanup();
            context.request_repaint();
            #[cfg(target_os = "linux")]
            {
                drop(instance);
                if let Some(stop) = stop_tray { stop(); }
            }
            drop(app);
            {
                let mut update = shared.lock().unwrap();
                update.completed = total + 2;
                update.rows.clear();
                update.done = true;
            }
            context.send_viewport_cmd(egui::ViewportCommand::Close);
            context.request_repaint();
            // A covered Wayland surface may stop redraws before eframe can
            // process Close. All task data and services are finished here.
            std::thread::sleep(std::time::Duration::from_secs(2));
            std::process::exit(0);
        });
        self.shutdown = Some(Shutdown { started: std::time::Instant::now(), progress, retry, lang, theme });
    }

    fn shutdown_ui(&mut self, ctx: &egui::Context) {
        let shutdown = self.shutdown.as_ref().unwrap();
        let progress = shutdown.progress.lock().unwrap();
        let p = theme::Palette::resolve(ctx, shutdown.theme);
        let retry = lifecycle::progress_screen(
            ctx,
            &p,
            shutdown.lang,
            Some(&self.logo),
            "lifecycle.stopping",
            progress.completed,
            progress.total,
            shutdown.started.elapsed(),
            &progress.rows,
            progress.error.as_deref(),
            true,
            true,
        );
        if retry { let _ = shutdown.retry.send(()); }
        if progress.done { ctx.send_viewport_cmd(egui::ViewportCommand::Close); }
    }

}

impl eframe::App for Window<'_> {
    #[cfg(target_os = "linux")]
    fn on_exit(&mut self, _: Option<&eframe::glow::Context>) {
        if let Some(tray) = self.initialized.as_ref().and_then(|ready| ready.tray.as_ref()) {
            tray.detach_window();
        }
    }

    fn clear_color(&self, visuals: &egui::Visuals) -> [f32; 4] {
        let mode = self
            .initialized
            .as_ref()
            .and_then(|ready| ready.app.as_ref())
            .map(|app| app.st.settings.theme)
            .or(self.theme_override)
            .unwrap_or(self.startup_theme);
        let dark = match mode {
            model::ThemeMode::Light => false,
            model::ThemeMode::Dark => true,
            model::ThemeMode::System => visuals.dark_mode,
        };
        let p = theme::Palette::for_dark(dark);
        let [r, g, b, _] = p.bg.to_array();
        [r as f32 / 255.0, g as f32 / 255.0, b as f32 / 255.0, 1.0]
    }

    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        let bounds = ctx.screen_rect();
        if bounds.is_positive() { *self.size = bounds.size(); }
        self.poll_startup(ctx, frame);
        if self.initialized.is_none() {
            if ctx.input(|input| input.viewport().close_requested()) {
                *self.quit = true;
                if self.startup.as_ref().is_some_and(|startup| startup.error.is_some()) { return; }
                ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
            }
            let startup = self.startup.as_ref().unwrap();
            let completed = lifecycle::STARTUP_STEPS.iter().position(|step| *step == startup.step).unwrap_or(0);
            let mode = self.theme_override.unwrap_or(self.startup_theme);
            let p = theme::Palette::resolve(ctx, mode);
            if lifecycle::progress_screen(
                ctx,
                &p,
                self.startup_lang,
                Some(&self.logo),
                "lifecycle.starting",
                completed,
                lifecycle::STARTUP_STEPS.len(),
                startup.started.elapsed(),
                &[(String::new(), startup.step.into())],
                startup.error.as_deref(),
                self.fonts_ready,
                false,
            ) {
                self.fonts_ready = false;
                *self.startup = Some(lifecycle::Startup::start(
                    self.screenshot.clone(),
                    self.theme_override,
                    self.image.clone(),
                ));
            }
            return;
        }

        if *self.quit { self.begin_shutdown(ctx); }
        #[cfg(target_os = "linux")]
        {
            let mut request_quit = false;
            if let Some(ready) = self.initialized.as_mut() {
                if let Some(tray) = ready.tray.as_ref() {
                    if self.shutdown.is_none()
                        && self.can_hide
                        && tray.available()
                        && ctx.input(|input| input.viewport().close_requested())
                    {
                        ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
                        ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
                        self.hidden = true;
                    }
                    if self.hidden && !tray.available() {
                        ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
                        self.hidden = false;
                    }
                    let show_window = |token: Option<String>, hidden: &mut bool| {
                        if let Some(token) = token {
                            tray.activate(token);
                        }
                        *hidden = false;
                        ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
                        ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(false));
                        ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
                    };
                    while let Some(action) = tray.poll() {
                        match action {
                            tray::Action::Open(token) => show_window(token, &mut self.hidden),
                            tray::Action::OpenLogs(token) => {
                                if let Some(app) = ready.app.as_mut() {
                                    app.tab = ui::Tab::Logs;
                                }
                                show_window(token, &mut self.hidden);
                            }
                            tray::Action::OpenSettings(token) => {
                                if let Some(app) = ready.app.as_mut() {
                                    app.tab = ui::Tab::Settings;
                                }
                                show_window(token, &mut self.hidden);
                            }
                            tray::Action::Quit(token) => {
                                if let Some(token) = token {
                                    tray.activate(token);
                                }
                                request_quit = true;
                            }
                            other if other.is_background() => {
                                if let Some(app) = ready.app.as_mut() {
                                    app.handle_tray_background_action(other);
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
            if request_quit {
                self.begin_shutdown(ctx);
            }
        }
        if self.screenshot.is_none() && ctx.input(|input| input.viewport().close_requested()) {
            #[cfg(target_os = "linux")]
            let tray_available = self.initialized.as_ref().and_then(|ready| ready.tray.as_ref()).is_some_and(|tray| tray.available());
            #[cfg(not(target_os = "linux"))]
            let tray_available = false;
            let done = self.shutdown.as_ref().is_some_and(|shutdown| shutdown.progress.lock().unwrap().done);
            if !done && (self.shutdown.is_some() || !tray_available) {
                ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
                self.begin_shutdown(ctx);
            }
        }
        if self.shutdown.is_some() {
            self.shutdown_ui(ctx);
            return;
        }
        #[cfg(target_os = "linux")]
        if self.hidden {
            let ready = self.initialized.as_mut().unwrap();
            let app = ready.app.as_mut().unwrap();
            app.background_update();
            if app.file_windows_open() { app.draw_file_windows(ctx); }
            if let Some(tray) = &ready.tray {
                tray.sync_app(app);
            }
            // While the switch is on, a hidden window must still notice a
            // user who edits the bookmarks file.
            let wait = app
                .places_repaint_hint()
                .map_or(500, |hint| hint.as_millis().min(500) as u64);
            ctx.request_repaint_after(std::time::Duration::from_millis(wait));
            return;
        }

        let ready = self.initialized.as_mut().unwrap();
        let app = ready.app.as_mut().unwrap();
        app.ui(ctx, &self.logo);
        #[cfg(target_os = "linux")]
        if let Some(tray) = &ready.tray {
            tray.sync_app(app);
        }
        let app = self.initialized.as_mut().unwrap().app.as_mut().unwrap();
        let Some(path) = app.screenshot.clone() else { return; };
        ctx.request_repaint();
        if app.frames >= 120 && !app.shot_requested {
            app.shot_requested = true;
            ctx.send_viewport_cmd(egui::ViewportCommand::Screenshot);
        }
        let shot = ctx.input(|input| input.events.iter().find_map(|event| {
            if let egui::Event::Screenshot { image, .. } = event { Some(image.clone()) } else { None }
        }));
        if let Some(image) = shot {
            match save_png(&path, &image) {
                Ok((w, h)) => println!("saved {} ({}x{})", path.display(), w, h),
                Err(error) => eprintln!("screenshot failed: {error}"),
            }
            app.screenshot = None;
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
        }
        if app.frames > 600 {
            eprintln!("no frame arrived, not saving");
            app.screenshot = None;
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
        }
    }
}

fn save_png(path: &std::path::Path, img: &egui::ColorImage) -> Result<(usize, usize), String> {
    if let Some(dir) = path.parent() {
        if !dir.as_os_str().is_empty() {
            std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        }
    }
    let (w, h) = (img.width(), img.height());
    let mut buf = Vec::with_capacity(w * h * 4);
    for px in &img.pixels {
        let [r, g, b, a] = px.to_array();
        buf.extend_from_slice(&[r, g, b, a]);
    }
    let file = std::fs::File::create(path).map_err(|e| e.to_string())?;
    let w_ = std::io::BufWriter::new(file);
    let enc = image::codecs::png::PngEncoder::new(w_);
    use image::ImageEncoder;
    enc.write_image(&buf, w as u32, h as u32, image::ExtendedColorType::Rgba8)
        .map_err(|e| e.to_string())?;
    Ok((w, h))
}

#[cfg(test)]
mod tests {
    use super::ctl_rest;

    #[test]
    fn fix026_f03_ctl_rest_prepends_the_equals_action_and_keeps_order() {
        // `--ctl=status /tmp/a`: the equals action lands first, the rest keeps
        // its order.
        let args: Vec<String> = ["fnsync", "--ctl=status", "/tmp/a"].iter().map(|s| s.to_string()).collect();
        let position = args.iter().position(|a| a.starts_with("--ctl=")).unwrap();
        let rest = ctl_rest(&args, position);
        assert_eq!(rest, ["status".to_string(), "/tmp/a".to_string()]);
        // `--ctl status /tmp/a` splits the same way.
        let args: Vec<String> = ["fnsync", "--ctl", "status", "/tmp/a"].iter().map(|s| s.to_string()).collect();
        let position = args.iter().position(|a| a == "--ctl").unwrap();
        let rest = ctl_rest(&args, position);
        assert_eq!(rest, ["status".to_string(), "/tmp/a".to_string()]);
        // An empty action after the equals sign is not prepended.
        let args: Vec<String> = ["fnsync", "--ctl=", "status", "/tmp/a"].iter().map(|s| s.to_string()).collect();
        let position = args.iter().position(|a| a.starts_with("--ctl=")).unwrap();
        let rest = ctl_rest(&args, position);
        assert_eq!(rest, ["status".to_string(), "/tmp/a".to_string()]);
        // A path with spaces survives the split.
        let args: Vec<String> = ["fnsync", "--ctl=status", "/tmp/with space/a"].iter().map(|s| s.to_string()).collect();
        let position = args.iter().position(|a| a.starts_with("--ctl=")).unwrap();
        let rest = ctl_rest(&args, position);
        assert_eq!(rest, ["status".to_string(), "/tmp/with space/a".to_string()]);
        // An empty action with no rest: nothing is prepended.
        let args: Vec<String> = ["fnsync", "--ctl="].iter().map(|s| s.to_string()).collect();
        let position = args.iter().position(|a| a.starts_with("--ctl=")).unwrap();
        let rest = ctl_rest(&args, position);
        assert!(rest.is_empty());
    }

    #[test]
    fn fix026_f03_ctl_help_is_recognized_before_options_are_removed() {
        // A bare --help prints the usage without opening a window or touching
        // the socket.
        assert!(crate::ctl::run(&["--help".to_string()]).is_ok());
        // An empty action list also shows the help (as an error carrying it).
        assert!(crate::ctl::run(&[]).is_err());
    }
}
