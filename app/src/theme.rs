use crate::model::ThemeMode;
use egui::{pos2, vec2, Align, Align2, Color32, Context, FontId, Frame, Layout, Margin, Rect, RichText, Rounding, Sense, Stroke, Ui};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex, OnceLock,
};
use std::time::{Duration, Instant};

/// Semantic desktop palette supporting both Light and Dark themes with WCAG AA contrast.
#[derive(Clone, Copy, Debug)]
pub struct Palette {
    pub dark: bool,
    pub bg: Color32,
    pub sidebar: Color32,
    pub card: Color32,
    pub panel: Color32,
    pub surface_hover: Color32,
    pub input_bg: Color32,
    pub border: Color32,
    pub border_subtle: Color32,
    pub text: Color32,
    pub text_secondary: Color32,
    pub text_dim: Color32,
    pub accent: Color32,
    pub accent_text: Color32,
    pub accent_soft: Color32,
    pub on_accent: Color32,
    pub ok: Color32,
    pub ok_soft: Color32,
    pub warn: Color32,
    pub warn_soft: Color32,
    pub danger: Color32,
    pub danger_soft: Color32,
    pub scrim: Color32,
    pub disabled_bg: Color32,
    pub disabled_text: Color32,
    pub avatar_bg: Color32,
    pub illus_outline: Color32,
    pub illus_outline_selected: Color32,
    pub illus_fill: Color32,
    pub illus_fill_selected: Color32,
}

impl Palette {
    pub fn light() -> Self {
        Self {
            dark: false,
            bg: Color32::from_rgb(245, 247, 251),
            sidebar: Color32::from_rgb(236, 241, 247),
            card: Color32::from_rgb(255, 255, 255),
            panel: Color32::from_rgb(248, 250, 253),
            surface_hover: Color32::from_rgb(237, 243, 252),
            input_bg: Color32::from_rgb(255, 255, 255),
            border: Color32::from_rgb(218, 226, 238),
            border_subtle: Color32::from_rgb(233, 239, 247),
            text: Color32::from_rgb(23, 32, 51),
            text_secondary: Color32::from_rgb(71, 85, 105),
            text_dim: Color32::from_rgb(100, 116, 139),
            accent: Color32::from_rgb(37, 99, 235),
            accent_text: Color32::from_rgb(37, 99, 235),
            accent_soft: Color32::from_rgb(235, 243, 255),
            on_accent: Color32::WHITE,
            ok: Color32::from_rgb(21, 128, 61),
            ok_soft: Color32::from_rgb(232, 248, 238),
            warn: Color32::from_rgb(180, 83, 9),
            warn_soft: Color32::from_rgb(254, 243, 199),
            danger: Color32::from_rgb(185, 28, 28),
            danger_soft: Color32::from_rgb(254, 226, 226),
            scrim: Color32::from_rgba_unmultiplied(15, 23, 42, 92),
            disabled_bg: Color32::from_rgb(236, 241, 248),
            disabled_text: Color32::from_rgb(140, 155, 176),
            avatar_bg: Color32::from_rgb(92, 168, 122),
            illus_outline: Color32::from_rgb(214, 223, 235),
            illus_outline_selected: Color32::from_rgb(147, 180, 236),
            illus_fill: Color32::from_rgb(242, 246, 251),
            illus_fill_selected: Color32::from_rgb(228, 238, 253),
        }
    }

    pub fn dark() -> Self {
        Self {
            dark: true,
            bg: Color32::from_rgb(17, 21, 28),
            sidebar: Color32::from_rgb(22, 27, 36),
            card: Color32::from_rgb(26, 32, 43),
            panel: Color32::from_rgb(32, 40, 54),
            surface_hover: Color32::from_rgb(39, 50, 68),
            input_bg: Color32::from_rgb(20, 25, 34),
            border: Color32::from_rgb(46, 57, 76),
            border_subtle: Color32::from_rgb(36, 45, 61),
            text: Color32::from_rgb(237, 242, 247),
            text_secondary: Color32::from_rgb(182, 196, 216),
            text_dim: Color32::from_rgb(141, 157, 181),
            accent: Color32::from_rgb(47, 111, 237),
            accent_text: Color32::from_rgb(107, 165, 255),
            accent_soft: Color32::from_rgb(30, 50, 82),
            on_accent: Color32::WHITE,
            ok: Color32::from_rgb(74, 222, 128),
            ok_soft: Color32::from_rgb(22, 51, 38),
            warn: Color32::from_rgb(251, 191, 36),
            warn_soft: Color32::from_rgb(54, 42, 20),
            danger: Color32::from_rgb(248, 113, 113),
            danger_soft: Color32::from_rgb(58, 29, 34),
            scrim: Color32::from_rgba_unmultiplied(4, 7, 13, 165),
            disabled_bg: Color32::from_rgb(33, 41, 54),
            disabled_text: Color32::from_rgb(104, 118, 140),
            avatar_bg: Color32::from_rgb(54, 128, 92),
            illus_outline: Color32::from_rgb(66, 80, 105),
            illus_outline_selected: Color32::from_rgb(93, 148, 238),
            illus_fill: Color32::from_rgb(35, 43, 58),
            illus_fill_selected: Color32::from_rgb(33, 54, 88),
        }
    }

    pub fn for_dark(dark: bool) -> Self {
        if dark {
            Self::dark()
        } else {
            Self::light()
        }
    }

    pub fn resolve(ctx: &Context, mode: ThemeMode) -> Self {
        Self::for_dark(is_dark(ctx, mode))
    }

    pub fn apply(&self, ctx: &Context) {
        let mut v = if self.dark {
            egui::Visuals::dark()
        } else {
            egui::Visuals::light()
        };
        v.override_text_color = Some(self.text);
        v.panel_fill = self.bg;
        v.window_fill = self.card;
        v.hyperlink_color = self.accent_text;
        v.extreme_bg_color = self.input_bg;
        v.faint_bg_color = self.panel;
        v.code_bg_color = self.panel;
        v.error_fg_color = self.danger;
        v.warn_fg_color = self.warn;

        v.widgets.noninteractive.bg_fill = self.card;
        v.widgets.noninteractive.weak_bg_fill = self.panel;
        v.widgets.noninteractive.bg_stroke = Stroke::new(1.0_f32, self.border);
        v.widgets.noninteractive.fg_stroke = Stroke::new(1.0_f32, self.text);
        v.widgets.noninteractive.rounding = Rounding::same(5.0);

        v.widgets.inactive.bg_fill = self.panel;
        v.widgets.inactive.weak_bg_fill = self.card;
        v.widgets.inactive.bg_stroke = Stroke::new(1.0_f32, self.border);
        v.widgets.inactive.fg_stroke = Stroke::new(1.2_f32, self.text);
        v.widgets.inactive.rounding = Rounding::same(5.0);

        v.widgets.hovered.bg_fill = self.surface_hover;
        v.widgets.hovered.weak_bg_fill = self.surface_hover;
        v.widgets.hovered.bg_stroke = Stroke::new(1.0_f32, self.accent_text);
        v.widgets.hovered.fg_stroke = Stroke::new(1.5_f32, self.text);
        v.widgets.hovered.rounding = Rounding::same(5.0);
        v.widgets.hovered.expansion = 0.0;

        v.widgets.active.bg_fill = self.accent_soft;
        v.widgets.active.weak_bg_fill = self.accent_soft;
        v.widgets.active.bg_stroke = Stroke::new(1.2_f32, self.accent);
        v.widgets.active.fg_stroke = Stroke::new(1.5_f32, self.text);
        v.widgets.active.rounding = Rounding::same(5.0);
        v.widgets.active.expansion = 0.0;

        v.widgets.open.bg_fill = self.surface_hover;
        v.widgets.open.weak_bg_fill = self.surface_hover;
        v.widgets.open.bg_stroke = Stroke::new(1.0_f32, self.accent_text);
        v.widgets.open.fg_stroke = Stroke::new(1.5_f32, self.text);
        v.widgets.open.rounding = Rounding::same(5.0);

        v.selection.bg_fill = self.accent_soft;
        v.selection.stroke = Stroke::new(1.0_f32, self.accent_text);
        v.window_stroke = Stroke::new(1.0_f32, self.border);
        v.window_rounding = Rounding::same(12.0);
        v.menu_rounding = Rounding::same(8.0);
        v.window_shadow = egui::epaint::Shadow {
            offset: vec2(0.0, 10.0),
            blur: 28.0,
            spread: 0.0,
            color: Color32::from_black_alpha(if self.dark { 130 } else { 42 }),
        };
        v.popup_shadow = egui::epaint::Shadow {
            offset: vec2(0.0, 6.0),
            blur: 18.0,
            spread: 0.0,
            color: Color32::from_black_alpha(if self.dark { 115 } else { 32 }),
        };
        ctx.set_visuals(v);

        let mut s = (*ctx.style()).clone();
        s.spacing.item_spacing = vec2(10.0, 8.0);
        s.spacing.button_padding = vec2(12.0, 6.0);
        s.spacing.interact_size = vec2(36.0, 30.0);
        s.spacing.combo_height = 240.0;
        s.spacing.scroll.bar_width = 7.0;
        s.spacing.scroll.bar_inner_margin = 3.0;
        s.spacing.scroll.bar_outer_margin = 2.0;
        s.text_styles
            .insert(egui::TextStyle::Heading, FontId::proportional(20.0));
        s.text_styles
            .insert(egui::TextStyle::Body, FontId::proportional(13.5));
        s.text_styles
            .insert(egui::TextStyle::Button, FontId::proportional(13.0));
        s.text_styles
            .insert(egui::TextStyle::Small, FontId::proportional(11.5));
        s.text_styles
            .insert(egui::TextStyle::Monospace, FontId::monospace(12.0));
        ctx.set_style(s);
    }
}

pub fn is_dark(ctx: &Context, mode: ThemeMode) -> bool {
    match mode {
        ThemeMode::Light => false,
        ThemeMode::Dark => true,
        ThemeMode::System => {
            if let Ok(env) = std::env::var("FNSYNC_THEME") {
                if let Some(parsed) = ThemeMode::from_arg(&env) {
                    if parsed != ThemeMode::System {
                        return parsed == ThemeMode::Dark;
                    }
                }
            }
            if let Some(sys) = ctx.system_theme() {
                return sys == egui::Theme::Dark;
            }
            detect_linux_dark_cached()
        }
    }
}

/// Detect Linux desktop theme without blocking UI frames.
pub fn detect_linux_dark_cached() -> bool {
    static DARK: AtomicBool = AtomicBool::new(false);
    static STATE: OnceLock<Mutex<ProbeState>> = OnceLock::new();
    struct ProbeState {
        initialized: bool,
        in_flight: bool,
        last_checked: Instant,
    }
    let state = STATE.get_or_init(|| {
        let initial = probe_linux_dark();
        DARK.store(initial, Ordering::Relaxed);
        Mutex::new(ProbeState {
            initialized: true,
            in_flight: false,
            last_checked: Instant::now(),
        })
    });
    if let Ok(mut guard) = state.try_lock() {
        if guard.initialized
            && !guard.in_flight
            && guard.last_checked.elapsed() >= Duration::from_secs(4)
        {
            guard.in_flight = true;
            guard.last_checked = Instant::now();
            std::thread::spawn(move || {
                let detected = probe_linux_dark();
                DARK.store(detected, Ordering::Relaxed);
                if let Ok(mut g) = state.lock() {
                    g.in_flight = false;
                    g.last_checked = Instant::now();
                }
            });
        }
    }
    DARK.load(Ordering::Relaxed)
}

fn probe_linux_dark() -> bool {
    if let Ok(theme) = std::env::var("GTK_THEME") {
        let lower = theme.to_ascii_lowercase();
        if lower.contains("dark") {
            return true;
        }
        if lower.contains("light") {
            return false;
        }
    }
    if let Ok(output) = std::process::Command::new("gsettings")
        .args(["get", "org.gnome.desktop.interface", "color-scheme"])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
    {
        if output.status.success() {
            let text = String::from_utf8_lossy(&output.stdout).to_ascii_lowercase();
            if text.contains("prefer-dark") {
                return true;
            }
            if text.contains("prefer-light") {
                return false;
            }
        }
    }
    if let Ok(output) = std::process::Command::new("gsettings")
        .args(["get", "org.gnome.desktop.interface", "gtk-theme"])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
    {
        if output.status.success() {
            let text = String::from_utf8_lossy(&output.stdout).to_ascii_lowercase();
            if text.contains("dark") {
                return true;
            }
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        let kde = std::path::Path::new(&home).join(".config/kdeglobals");
        if let Ok(content) = std::fs::read_to_string(kde) {
            for line in content.lines() {
                let trimmed = line.trim();
                if let Some(val) = trimmed.strip_prefix("ColorScheme=") {
                    if val.to_ascii_lowercase().contains("dark") {
                        return true;
                    }
                }
            }
        }
    }
    false
}

pub fn card_frame(p: &Palette) -> Frame {
    Frame::none()
        .fill(p.card)
        .stroke(Stroke::new(1.0_f32, p.border))
        .rounding(Rounding::same(10.0))
        .inner_margin(Margin::symmetric(18.0, 16.0))
}

pub fn panel_frame(p: &Palette) -> Frame {
    Frame::none()
        .fill(p.panel)
        .stroke(Stroke::new(1.0_f32, p.border_subtle))
        .rounding(Rounding::same(8.0))
        .inner_margin(Margin::symmetric(14.0, 10.0))
}

pub fn modal_frame(p: &Palette) -> Frame {
    Frame::none()
        .fill(p.card)
        .stroke(Stroke::new(1.0_f32, p.border))
        .rounding(Rounding::same(12.0))
        .shadow(egui::epaint::Shadow {
            offset: vec2(0.0, 12.0),
            blur: 32.0,
            spread: 0.0,
            color: Color32::from_black_alpha(if p.dark { 150 } else { 52 }),
        })
        .inner_margin(0.0)
}

pub fn draw_scrim(ctx: &Context, p: &Palette) {
    let screen = ctx.screen_rect();
    egui::Area::new(egui::Id::new("modal-scrim"))
        .order(egui::Order::Middle)
        .fixed_pos(screen.min)
        .interactable(false)
        .show(ctx, |ui| {
            let (rect, _) = ui.allocate_exact_size(screen.size(), Sense::hover());
            ui.painter().rect_filled(rect, 0.0, p.scrim);
        });
}

pub fn pill(ui: &mut Ui, text: &str, fg: Color32, bg: Color32) {
    let galley = ui
        .painter()
        .layout_no_wrap(text.to_string(), FontId::proportional(11.0), fg);
    let size = vec2(galley.size().x + 16.0, 21.0);
    let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
    ui.painter().rect_filled(rect, Rounding::same(10.5), bg);
    ui.painter()
        .galley(rect.center() - galley.size() / 2.0, galley, fg);
}

pub fn primary_button(
    ui: &mut Ui,
    p: &Palette,
    text: impl Into<String>,
    min_size: egui::Vec2,
) -> egui::Response {
    ui.add(
        egui::Button::new(RichText::new(text.into()).color(p.on_accent).strong())
            .fill(p.accent)
            .stroke(Stroke::NONE)
            .rounding(7.0)
            .min_size(min_size),
    )
}

pub fn secondary_button(
    ui: &mut Ui,
    p: &Palette,
    text: impl Into<String>,
    min_size: egui::Vec2,
) -> egui::Response {
    ui.add(
        egui::Button::new(RichText::new(text.into()).color(p.text))
            .fill(p.card)
            .stroke(Stroke::new(1.0_f32, p.border))
            .rounding(7.0)
            .min_size(min_size),
    )
}

pub fn danger_button(
    ui: &mut Ui,
    p: &Palette,
    text: impl Into<String>,
    filled: bool,
    min_size: egui::Vec2,
) -> egui::Response {
    let (fg, fill, stroke) = if filled {
        (Color32::WHITE, p.danger, Stroke::NONE)
    } else {
        (p.danger, p.danger_soft, Stroke::new(1.0_f32, p.danger.linear_multiply(0.45)))
    };
    ui.add(
        egui::Button::new(RichText::new(text.into()).color(fg))
            .fill(fill)
            .stroke(stroke)
            .rounding(7.0)
            .min_size(min_size),
    )
}

pub fn page_header(
    ui: &mut Ui,
    p: &Palette,
    title: &str,
    subtitle: Option<&str>,
    right: impl FnOnce(&mut Ui),
) {
    ui.horizontal(|ui| {
        ui.vertical(|ui| {
            ui.spacing_mut().item_spacing.y = 2.0;
            ui.label(RichText::new(title).size(20.0).strong().color(p.text));
            if let Some(sub) = subtitle {
                if !sub.is_empty() {
                    ui.label(RichText::new(sub).size(12.0).color(p.text_dim));
                }
            }
        });
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            right(ui);
        });
    });
    ui.add_space(12.0);
}

pub fn paint_theme_icon(
    painter: &egui::Painter,
    center: egui::Pos2,
    mode: ThemeMode,
    color: Color32,
    bg: Color32,
) {
    let stroke = Stroke::new(1.4_f32, color);
    match mode {
        ThemeMode::Light => {
            painter.circle_stroke(center, 3.6, stroke);
            for i in 0..8 {
                let dir = egui::Vec2::angled(i as f32 * std::f32::consts::FRAC_PI_4);
                painter.line_segment([center + dir * 5.2, center + dir * 7.0], stroke);
            }
        }
        ThemeMode::Dark => {
            // Smooth crescent moon: outer filled circle cut by an offset circle matching the real surface behind it.
            painter.circle_filled(center, 6.2, color);
            painter.circle_filled(center + vec2(3.2, -2.0), 5.2, bg);
        }
        ThemeMode::System => {
            painter.circle_stroke(center, 6.0, stroke);
            let mut half = Vec::with_capacity(14);
            for i in 0..=12 {
                let a = -std::f32::consts::FRAC_PI_2 + (i as f32 / 12.0) * std::f32::consts::PI;
                half.push(center + vec2(a.cos(), a.sin()) * 5.6);
            }
            painter.add(egui::Shape::convex_polygon(half, color, Stroke::NONE));
        }
    }
}

pub fn theme_cycle_button(ui: &mut Ui, p: &Palette, mode: ThemeMode, label: &str, hint: &str) -> bool {
    let width = ui.available_width();
    let (rect, response) = ui.allocate_exact_size(vec2(width, 32.0), Sense::click());
    let hovered = response.hovered() || response.has_focus();
    let fill = if hovered { p.surface_hover } else { p.card };
    let border = if hovered { p.accent_text } else { p.border };
    ui.painter()
        .rect(rect, Rounding::same(7.0), fill, Stroke::new(1.0_f32, border));
    paint_theme_icon(
        ui.painter(),
        rect.left_center() + vec2(16.0, 0.0),
        mode,
        p.text_secondary,
        fill,
    );
    ui.painter().text(
        rect.left_center() + vec2(32.0, 0.0),
        Align2::LEFT_CENTER,
        label,
        FontId::proportional(12.5),
        p.text,
    );
    response
        .on_hover_cursor(egui::CursorIcon::PointingHand)
        .on_hover_text(hint)
        .clicked()
}

pub fn draw_divider(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 1.0), Sense::hover());
    ui.painter().rect_filled(rect, 0.0, p.border_subtle);
}

/// Unified pill toggle switch used across settings rows.
pub fn toggle_switch(
    ui: &mut Ui,
    p: &Palette,
    enabled: bool,
    accessible_name: &str,
    label: Option<&str>,
) -> egui::Response {
    let active = ui.is_enabled();
    let galley = label.map(|text| {
        ui.painter().layout_no_wrap(
            text.to_owned(),
            FontId::proportional(12.5),
            if active { p.text_secondary } else { p.disabled_text },
        )
    });
    let width = match &galley {
        Some(g) => 42.0 + g.size().x,
        None => 36.0,
    };
    let height = galley
        .as_ref()
        .map_or(24.0, |g| 24.0_f32.max(g.size().y));
    let (rect, response) = ui.allocate_exact_size(vec2(width, height), Sense::click());
    response.widget_info(|| {
        egui::WidgetInfo::selected(
            egui::WidgetType::Checkbox,
            active,
            enabled,
            accessible_name,
        )
    });
    let track = Rect::from_center_size(rect.left_center() + vec2(18.0, 0.0), vec2(34.0, 18.0));
    let fill = if !active {
        p.disabled_bg
    } else if enabled {
        p.accent
    } else {
        p.panel
    };
    let border = if active && (response.has_focus() || response.hovered()) {
        p.accent_text
    } else {
        p.border
    };
    ui.painter()
        .rect(track, 9.0, fill, Stroke::new(1.0_f32, border));
    let thumb = track.center() + vec2(if enabled { 8.0 } else { -8.0 }, 0.0);
    let thumb_fill = if !active {
        p.disabled_text
    } else if enabled {
        p.on_accent
    } else {
        p.text_secondary
    };
    ui.painter().circle_filled(thumb, 5.5, thumb_fill);
    if let Some(galley) = galley {
        let text_top = rect.center().y - galley.size().y / 2.0;
        ui.painter().galley(
            pos2(rect.left() + 42.0, text_top),
            galley,
            if active { p.text_secondary } else { p.disabled_text },
        );
    }
    if active {
        response.on_hover_cursor(egui::CursorIcon::PointingHand)
    } else {
        response
    }
}

pub fn setting_row(
    ui: &mut Ui,
    p: &Palette,
    title: &str,
    desc: Option<&str>,
    control: impl FnOnce(&mut Ui),
) {
    setting_row_with_tip(ui, p, title, desc, None, control);
}

pub fn setting_row_with_tip(
    ui: &mut Ui,
    p: &Palette,
    title: &str,
    desc: Option<&str>,
    tip: Option<&str>,
    control: impl FnOnce(&mut Ui),
) {
    let row_width = ui.available_width();
    let has_desc = desc.is_some_and(|d| !d.is_empty());
    let min_h = if has_desc { 38.0 } else { 32.0 };
    ui.allocate_ui_with_layout(
        vec2(row_width, min_h),
        Layout::right_to_left(Align::Center),
        |ui| {
            ui.set_width(row_width);
            ui.spacing_mut().item_spacing.x = 12.0;
            control(ui);
            let text_width = ui.available_width().max(80.0);
            let resp = if has_desc {
                let d = desc.unwrap_or_default();
                ui.allocate_ui_with_layout(
                    vec2(text_width, min_h),
                    Layout::top_down(Align::Min),
                    |ui| {
                        ui.set_width(text_width);
                        ui.spacing_mut().item_spacing.y = 2.0;
                        ui.add(
                            egui::Label::new(RichText::new(title).size(13.5).color(p.text)).wrap(),
                        );
                        ui.add(
                            egui::Label::new(RichText::new(d).size(11.5).color(p.text_dim)).wrap(),
                        );
                    },
                )
                .response
            } else {
                ui.allocate_ui_with_layout(
                    vec2(text_width, min_h),
                    Layout::left_to_right(Align::Center),
                    |ui| {
                        ui.set_max_width(text_width);
                        ui.add(
                            egui::Label::new(RichText::new(title).size(13.5).color(p.text)).wrap(),
                        );
                    },
                )
                .response
            };
            if let Some(tip) = tip.filter(|t| !t.is_empty()) {
                resp.on_hover_text(tip);
            }
        },
    );
}

pub fn paint_window_close_button(ui: &mut Ui, p: &Palette, rect: Rect, tooltip: &str) -> bool {
    let response = ui
        .allocate_rect(rect, Sense::click())
        .on_hover_cursor(egui::CursorIcon::PointingHand)
        .on_hover_text(tooltip);
    let pen = ui.painter();
    if response.hovered() || response.has_focus() {
        pen.rect_filled(rect, Rounding::same(6.0), p.surface_hover);
    }
    let c = rect.center();
    let d = 4.8;
    let color = if response.hovered() { p.text } else { p.text_dim };
    let stroke = Stroke::new(1.5_f32, color);
    pen.line_segment([pos2(c.x - d, c.y - d), pos2(c.x + d, c.y + d)], stroke);
    pen.line_segment([pos2(c.x + d, c.y - d), pos2(c.x - d, c.y + d)], stroke);
    response.clicked()
}
