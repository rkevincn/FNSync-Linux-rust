//! Desktop initialization and shutdown feedback while background work is running.
use crate::{i18n::{self, Lang}, model::ThemeMode, theme::Palette, ui::App};
use egui::{vec2, Align, Layout, RichText};
use std::{sync::mpsc::{self, Receiver, Sender}, time::{Duration, Instant}};

pub const STARTUP_STEPS: &[&str] = &[
    "lifecycle.fonts", "lifecycle.backup", "lifecycle.settings", "lifecycle.tasks", "lifecycle.services",
];

pub struct Initialized {
    pub app: Option<App>,
    #[cfg(target_os = "linux")]
    pub tray: Option<crate::tray::Tray>,
}

pub enum StartupEvent {
    Step(&'static str),
    Fonts(egui::FontDefinitions),
    Ready(Result<Initialized, String>),
}

pub struct Startup {
    pub events: Receiver<StartupEvent>,
    pub step: &'static str,
    pub started: Instant,
    pub error: Option<String>,
}

impl Startup {
    pub fn start(screenshot: Option<std::path::PathBuf>, mode: Option<ThemeMode>, image: image::RgbaImage) -> Self {
        let (tx, events) = mpsc::channel();
        std::thread::spawn(move || {
            let initialized = initialize(screenshot, mode, image, &tx);
            let _ = tx.send(StartupEvent::Ready(initialized));
        });
        Self { events, step: STARTUP_STEPS[0], started: Instant::now(), error: None }
    }
}

fn initialize(
    screenshot: Option<std::path::PathBuf>, mode: Option<ThemeMode>, image: image::RgbaImage,
    tx: &Sender<StartupEvent>,
) -> Result<Initialized, String> {
    let step = |key| { let _ = tx.send(StartupEvent::Step(key)); };
    step("lifecycle.fonts");
    if let Some((_, fonts)) = crate::fonts::load() {
        let _ = tx.send(StartupEvent::Fonts(fonts));
    }
    step("lifecycle.backup");
    let check = screenshot.is_some();
    if !check {
        crate::upgrade::snapshot(&crate::session::config_dir()).map_err(|error| error.to_string())?;
    }
    let mut app = App::load(screenshot, step);
    if let Some(mode) = mode { app.st.settings.theme = mode; }
    // Desktop side effects only in a real interactive instance: the
    // screenshot mode and the CLI never create shortcuts.
    if !check {
        app.start_places();
        app.start_cache_maintenance();
    }
    step("lifecycle.services");
    crate::netwatch::start();
    #[cfg(target_os = "linux")]
    let tray = (!check).then(|| crate::tray::Tray::start(app.lang, &image, app.st.settings.minimal_tray_icon));
    Ok(Initialized { app: Some(app), #[cfg(target_os = "linux")] tray })
}

pub fn progress_content(
    ui: &mut egui::Ui, p: &Palette, lang: Lang, title: &str,
    completed: usize, total: usize, elapsed: Duration,
    rows: &[(String, String)], error: Option<&str>,
) {
    ui.label(RichText::new(i18n::t(lang, title)).size(22.0).strong().color(p.text));
    ui.add_space(10.0);
    let count = i18n::tf(lang, "lifecycle.completed", &[("done", &completed.to_string()), ("total", &total.to_string())]);
    ui.label(RichText::new(count).size(13.0).color(p.text_secondary));
    ui.scope(|ui| {
        ui.visuals_mut().extreme_bg_color = p.border_subtle;
        ui.add(egui::ProgressBar::new(completed as f32 / total.max(1) as f32)
            .desired_width(ui.available_width()).desired_height(8.0).fill(p.accent));
    });
    ui.add_space(14.0);
    for (name, step) in rows {
        ui.horizontal_wrapped(|ui| {
            if error.is_none() { ui.spinner(); }
            if !name.is_empty() { ui.label(RichText::new(name).color(p.text)); }
            ui.label(RichText::new(i18n::t(lang, step)).color(p.text_secondary));
        });
    }
    ui.add_space(12.0);
    ui.label(RichText::new(i18n::tf(lang, "lifecycle.elapsed", &[("seconds", &elapsed.as_secs().to_string())]))
        .size(12.0).color(p.text_dim));
    if let Some(error) = error {
        ui.add_space(10.0);
        ui.label(RichText::new(error).color(p.danger));
    }
}

pub fn progress_screen(
    ctx: &egui::Context, p: &Palette, lang: Lang, title: &str, completed: usize,
    total: usize, elapsed: Duration, rows: &[(String, String)], error: Option<&str>,
) -> bool {
    p.apply(ctx);
    let mut retry = false;
    egui::CentralPanel::default().frame(egui::Frame::none().fill(p.bg)).show(ctx, |_| {});
    egui::Area::new(egui::Id::new("lifecycle-progress")).anchor(egui::Align2::CENTER_CENTER, vec2(0.0, -35.0))
        .show(ctx, |ui| {
            egui::Frame::none().fill(p.card).rounding(12.0).inner_margin(24.0).show(ui, |ui| {
                ui.with_layout(Layout::top_down(Align::Min), |ui| {
                let width = (ctx.screen_rect().width() - 80.0).clamp(240.0, 440.0);
                ui.set_width(width);
                progress_content(ui, p, lang, title, completed, total, elapsed, rows, error);
                if error.is_some() {
                    ui.add_space(10.0);
                    retry = crate::theme::primary_button(ui, p, i18n::t(lang, "lifecycle.retry"), vec2(0.0, 32.0)).clicked();
                }
                });
            });
    });
    ctx.request_repaint_after(Duration::from_millis(100));
    retry
}
