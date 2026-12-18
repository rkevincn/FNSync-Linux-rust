//! Desktop initialization and shutdown feedback while background work is running.
use crate::{
    i18n::{self, Lang},
    model::ThemeMode,
    theme::{modal_frame, primary_button, Palette},
    ui::App,
};
use egui::{vec2, Align, Layout, Margin, Rect, RichText, Rounding, Sense, TextureHandle};
use std::{
    sync::mpsc::{self, Receiver, Sender},
    time::{Duration, Instant},
};

pub const STARTUP_STEPS: &[&str] = &[
    "lifecycle.fonts",
    "lifecycle.backup",
    "lifecycle.settings",
    "lifecycle.tasks",
    "lifecycle.services",
];

/// Delay before revealing step counters and elapsed seconds during normal startup,
/// keeping fast launches visually calm.
const SLOW_STARTUP_THRESHOLD: Duration = Duration::from_millis(1500);

pub struct Initialized {
    pub app: Option<App>,
    #[cfg(target_os = "linux")]
    pub tray: Option<crate::tray::Tray>,
}

pub enum StartupEvent {
    Step(&'static str),
    Fonts(Option<egui::FontDefinitions>),
    Ready(Result<Initialized, String>),
}

pub struct Startup {
    pub events: Receiver<StartupEvent>,
    pub step: &'static str,
    pub started: Instant,
    pub error: Option<String>,
}

impl Startup {
    pub fn start(
        screenshot: Option<std::path::PathBuf>,
        mode: Option<ThemeMode>,
        image: image::RgbaImage,
    ) -> Self {
        let (tx, events) = mpsc::channel();
        std::thread::spawn(move || {
            let initialized = initialize(screenshot, mode, image, &tx);
            let _ = tx.send(StartupEvent::Ready(initialized));
        });
        Self {
            events,
            step: STARTUP_STEPS[0],
            started: Instant::now(),
            error: None,
        }
    }
}

fn initialize(
    screenshot: Option<std::path::PathBuf>,
    mode: Option<ThemeMode>,
    image: image::RgbaImage,
    tx: &Sender<StartupEvent>,
) -> Result<Initialized, String> {
    let step = |key| {
        let _ = tx.send(StartupEvent::Step(key));
    };
    step("lifecycle.fonts");
    let fonts = crate::fonts::load().map(|(_, fonts)| fonts);
    let _ = tx.send(StartupEvent::Fonts(fonts));
    step("lifecycle.backup");
    let check = screenshot.is_some();
    if !check {
        crate::upgrade::snapshot(&crate::session::config_dir())
            .map_err(|error| error.to_string())?;
    }
    let mut app = App::load(screenshot, step);
    if let Some(mode) = mode {
        app.st.settings.theme = mode;
    }
    // Desktop side effects only in a real interactive instance: the
    // screenshot mode and the CLI never create shortcuts.
    if !check {
        app.start_places();
        app.start_cache_maintenance();
        app.start_update_checks();
        app.seed_recent_logs();
    }
    step("lifecycle.services");
    crate::netwatch::start();
    #[cfg(target_os = "linux")]
    let tray = (!check).then(|| crate::tray::Tray::start(app.tray_snapshot(), &image));
    Ok(Initialized {
        app: Some(app),
        #[cfg(target_os = "linux")]
        tray,
    })
}

fn paint_indeterminate_bar(ui: &mut egui::Ui, p: &Palette) {
    let width = ui.available_width().max(80.0);
    let (rect, _) = ui.allocate_exact_size(vec2(width, 5.0), Sense::hover());
    let pen = ui.painter();
    pen.rect_filled(rect, Rounding::same(2.5), p.border_subtle);
    let phase = ((ui.input(|i| i.time) * 0.85) % 1.0) as f32;
    let seg_w = (width * 0.34).max(36.0);
    let travel = width + seg_w;
    let left = (rect.left() - seg_w + travel * phase).max(rect.left());
    let right = (rect.left() - seg_w + travel * phase + seg_w).min(rect.right());
    if right > left {
        pen.rect_filled(
            Rect::from_min_max(egui::pos2(left, rect.top()), egui::pos2(right, rect.bottom())),
            Rounding::same(2.5),
            p.accent,
        );
    }
}

pub fn progress_content(
    ui: &mut egui::Ui,
    p: &Palette,
    lang: Lang,
    logo: Option<&TextureHandle>,
    title: &str,
    completed: usize,
    total: usize,
    elapsed: Duration,
    rows: &[(String, String)],
    error: Option<&str>,
    fonts_ready: bool,
    show_details: bool,
) {
    // Before CJK fonts finish loading, show only vector/ASCII brand chrome
    // so non-Latin locales never flash tofu boxes.
    if !fonts_ready && error.is_none() {
        ui.vertical_centered(|ui| {
            ui.spacing_mut().item_spacing.y = 10.0;
            if let Some(logo) = logo {
                let (box_rect, _) = ui.allocate_exact_size(vec2(56.0, 56.0), Sense::hover());
                ui.painter()
                    .rect_filled(box_rect, Rounding::same(14.0), p.accent_soft);
                let inner = Rect::from_center_size(box_rect.center(), vec2(36.0, 36.0));
                ui.painter().image(
                    logo.id(),
                    inner,
                    Rect::from_min_max(egui::pos2(0.0, 0.0), egui::pos2(1.0, 1.0)),
                    egui::Color32::WHITE,
                );
            }
            ui.label(RichText::new("FNSync").size(18.0).strong().color(p.text));
            ui.label(
                RichText::new(format!("v{} · Linux", env!("CARGO_PKG_VERSION")))
                    .size(11.5)
                    .color(p.text_dim),
            );
            ui.add_space(4.0);
            paint_indeterminate_bar(ui, p);
        });
        return;
    }

    ui.horizontal(|ui| {
        ui.spacing_mut().item_spacing.x = 12.0;
        if let Some(logo) = logo {
            let (box_rect, _) = ui.allocate_exact_size(vec2(42.0, 42.0), Sense::hover());
            ui.painter()
                .rect_filled(box_rect, Rounding::same(10.0), p.accent_soft);
            let inner = Rect::from_center_size(box_rect.center(), vec2(28.0, 28.0));
            ui.painter().image(
                logo.id(),
                inner,
                Rect::from_min_max(egui::pos2(0.0, 0.0), egui::pos2(1.0, 1.0)),
                egui::Color32::WHITE,
            );
        }
        ui.vertical(|ui| {
            ui.spacing_mut().item_spacing.y = 2.0;
            ui.label(
                RichText::new(i18n::t(lang, title))
                    .size(17.5)
                    .strong()
                    .color(p.text),
            );
            ui.label(
                RichText::new(format!("FNSync {} · Linux", env!("CARGO_PKG_VERSION")))
                    .size(11.5)
                    .color(p.text_dim),
            );
        });
    });

    ui.add_space(14.0);
    if total == 0 || (completed == 0 && !show_details && error.is_none()) {
        paint_indeterminate_bar(ui, p);
    } else {
        let fraction = (completed as f32 / total.max(1) as f32).clamp(0.06, 1.0);
        ui.scope(|ui| {
            ui.visuals_mut().extreme_bg_color = p.border_subtle;
            ui.add(
                egui::ProgressBar::new(fraction)
                    .desired_width(ui.available_width())
                    .desired_height(5.0)
                    .rounding(Rounding::same(2.5))
                    .fill(if error.is_some() { p.danger } else { p.accent }),
            );
        });
    }

    ui.add_space(12.0);
    for (name, step) in rows {
        ui.horizontal_wrapped(|ui| {
            ui.spacing_mut().item_spacing.x = 8.0;
            if error.is_none() {
                ui.add(egui::Spinner::new().size(13.0));
            }
            if !name.is_empty() {
                ui.label(RichText::new(name).size(12.5).strong().color(p.text));
            }
            ui.label(
                RichText::new(i18n::t(lang, step))
                    .size(12.5)
                    .color(p.text_secondary),
            );
        });
    }

    if show_details || error.is_some() || elapsed >= SLOW_STARTUP_THRESHOLD {
        ui.add_space(10.0);
        let count = i18n::tf(
            lang,
            "lifecycle.completed",
            &[
                ("done", &completed.to_string()),
                ("total", &total.to_string()),
            ],
        );
        let time = i18n::tf(
            lang,
            "lifecycle.elapsed",
            &[("seconds", &elapsed.as_secs().to_string())],
        );
        ui.label(
            RichText::new(format!("{count} · {time}"))
                .size(11.5)
                .color(p.text_dim),
        );
    }

    if let Some(error) = error {
        ui.add_space(10.0);
        egui::Frame::none()
            .fill(p.danger_soft)
            .rounding(Rounding::same(8.0))
            .inner_margin(Margin::symmetric(12.0, 8.0))
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.add(
                    egui::Label::new(RichText::new(error).size(12.0).color(p.danger)).wrap(),
                );
            });
    }
}

pub fn progress_screen(
    ctx: &egui::Context,
    p: &Palette,
    lang: Lang,
    logo: Option<&TextureHandle>,
    title: &str,
    completed: usize,
    total: usize,
    elapsed: Duration,
    rows: &[(String, String)],
    error: Option<&str>,
    fonts_ready: bool,
    show_details: bool,
) -> bool {
    p.apply(ctx);
    let mut retry = false;
    egui::CentralPanel::default()
        .frame(egui::Frame::none().fill(p.bg))
        .show(ctx, |_| {});
    egui::Area::new(egui::Id::new("lifecycle-progress"))
        .anchor(egui::Align2::CENTER_CENTER, vec2(0.0, -24.0))
        .show(ctx, |ui| {
            modal_frame(p)
                .rounding(Rounding::same(14.0))
                .inner_margin(Margin::symmetric(26.0, 22.0))
                .show(ui, |ui| {
                    ui.with_layout(Layout::top_down(Align::Min), |ui| {
                        let width = (ctx.screen_rect().width() - 80.0).clamp(240.0, 400.0);
                        ui.set_width(width);
                        progress_content(
                            ui,
                            p,
                            lang,
                            logo,
                            title,
                            completed,
                            total,
                            elapsed,
                            rows,
                            error,
                            fonts_ready,
                            show_details,
                        );
                        if error.is_some() {
                            ui.add_space(12.0);
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                retry = primary_button(
                                    ui,
                                    p,
                                    i18n::t(lang, "lifecycle.retry"),
                                    vec2(0.0, 32.0),
                                )
                                .on_hover_cursor(egui::CursorIcon::PointingHand)
                                .clicked();
                            });
                        }
                    });
                });
        });
    let repaint = if !fonts_ready || (completed == 0 && !show_details && error.is_none()) {
        Duration::from_millis(32)
    } else {
        Duration::from_millis(100)
    };
    ctx.request_repaint_after(repaint);
    retry
}

#[cfg(test)]
mod tests {
    use super::*;

    fn collect_texts(shape: &egui::epaint::Shape, out: &mut Vec<String>) {
        match shape {
            egui::Shape::Text(text) => out.push(text.galley.text().to_owned()),
            egui::Shape::Vec(shapes) => shapes.iter().for_each(|s| collect_texts(s, out)),
            _ => {}
        }
    }

    fn rendered_texts(output: &egui::FullOutput) -> Vec<String> {
        let mut out = Vec::new();
        for shape in &output.shapes {
            collect_texts(&shape.shape, &mut out);
        }
        out
    }

    #[test]
    fn splash_avoids_cjk_before_fonts_ready_and_defers_elapsed_until_slow() {
        let ctx = egui::Context::default();
        let p = Palette::dark();
        let raw = egui::RawInput {
            screen_rect: Some(Rect::from_min_size(egui::Pos2::ZERO, vec2(900.0, 640.0))),
            ..Default::default()
        };

        // Run two passes so egui::Area completes its centered anchor sizing.
        let mut run_screen = |completed, elapsed, step: &str, fonts_ready| {
            let mut out = egui::FullOutput::default();
            for _ in 0..2 {
                out = ctx.run(raw.clone(), |ctx| {
                    progress_screen(
                        ctx,
                        &p,
                        Lang::ZhCn,
                        None,
                        "lifecycle.starting",
                        completed,
                        STARTUP_STEPS.len(),
                        elapsed,
                        &[(String::new(), step.into())],
                        None,
                        fonts_ready,
                        false,
                    );
                });
            }
            rendered_texts(&out)
        };

        // Before fonts arrive: only Latin-1 brand chrome (built into egui), zero CJK glyphs.
        let before_texts = run_screen(0, Duration::from_millis(80), "lifecycle.fonts", false);
        assert!(
            before_texts.iter().any(|t| t == "FNSync"),
            "missing brand name in pre-font splash: {before_texts:?}"
        );
        assert!(
            before_texts
                .iter()
                .all(|t| t.chars().all(|c| (c as u32) <= 0xFF)),
            "pre-font splash must not render CJK glyphs before fonts load: {before_texts:?}"
        );

        // Fast startup after fonts arrive: hides elapsed timer & step counter.
        let fast_texts = run_screen(2, Duration::from_millis(400), "lifecycle.settings", true);
        assert!(fast_texts.iter().any(|t| t == "正在启动飞牛同步"));
        assert!(fast_texts.iter().any(|t| t == "读取设置"));
        assert!(
            !fast_texts.iter().any(|t| t.contains("已用时")),
            "fast startup should stay clean without elapsed debug counter: {fast_texts:?}"
        );

        // Slow startup (>= 1.5s): progressively discloses counter & elapsed time.
        let slow_texts = run_screen(2, Duration::from_secs(2), "lifecycle.settings", true);
        assert!(
            slow_texts
                .iter()
                .any(|t| t.contains("已完成 2 / 5") && t.contains("已用时 2 秒")),
            "slow startup must show progress details: {slow_texts:?}"
        );
    }
}
