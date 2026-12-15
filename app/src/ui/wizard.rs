use super::{App, Draft, Tab};
use crate::i18n::{self, Lang};
use crate::model::{Filter, Mode, Status, Task, TASK_NAME_MAX};
use crate::theme::{
    danger_button, modal_frame, paint_window_close_button, secondary_button, Palette,
};
use egui::{pos2, vec2, Align, Align2, Color32, FontId, Rect, RichText, Rounding, Sense, Stroke, Ui};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(super) enum Step {
    #[default]
    Devices,
    Rules,
    Paths,
}

#[derive(Default)]
pub(super) struct Wizard {
    pub(super) step: Step,
    pub(super) account: Option<u32>,
    pub(super) from_guide: bool,
    pub(super) filter: Option<FilterEditor>,
    pub(super) selection_roots: Option<(String, String)>,
    details: bool,
    pub(super) error: String,
}

impl Wizard {
    pub(super) fn filter_open(&self) -> bool {
        self.filter.is_some()
    }
}

#[derive(Default)]
struct Selection {
    local: bool,
    path: String,
    folders: Vec<String>,
    pending: Option<std::sync::mpsc::Receiver<super::folders::Listing>>,
    error: String,
    loaded: bool,
}

pub(super) struct FilterEditor {
    value: Filter,
    extra_extensions: String,
    lower: SizeLimit,
    upper: SizeLimit,
    selective: bool,
    selection: Selection,
    error: String,
}

#[derive(Clone, Copy)]
struct SizeLimit {
    number: u64,
    unit: usize,
}

const UNITS: [&str; 4] = ["B", "KB", "MB", "GB"];

impl SizeLimit {
    fn from_bytes(bytes: u64, default_unit: usize) -> Self {
        if bytes == 0 {
            return Self {
                number: 10,
                unit: default_unit,
            };
        }
        let mut number = bytes;
        let mut unit = 0;
        while number % 1024 == 0 && unit + 1 < UNITS.len() {
            number /= 1024;
            unit += 1;
        }
        Self { number, unit }
    }

    fn bytes(self) -> Option<u64> {
        self.number.checked_mul(1 << (10 * self.unit))
    }
}

impl FilterEditor {
    pub(super) fn new(value: &Filter, local: bool) -> Self {
        Self {
            extra_extensions: String::new(),
            lower: SizeLimit::from_bytes(value.size_lower_bound, 1),
            upper: SizeLimit::from_bytes(value.size_upper_bound, 3),
            value: value.clone(),
            selective: false,
            selection: Selection {
                local,
                ..Default::default()
            },
            error: String::new(),
        }
    }

    fn collect_extensions(&mut self) {
        let mut extensions: Vec<String> = self
            .value
            .ignore_extensions
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        for ext in self
            .extra_extensions
            .split(',')
            .map(|s| s.trim().trim_start_matches('.').to_ascii_lowercase())
        {
            if !ext.is_empty() && !extensions.contains(&ext) {
                extensions.push(ext);
            }
        }
        self.extra_extensions.clear();
        self.value.ignore_extensions = extensions.join(", ");
    }

    fn apply(&self) -> Result<Filter, &'static str> {
        let mut value = self.value.clone();
        value.size_lower_bound = self.lower.bytes().ok_or("validate.integerRange")?;
        value.size_upper_bound = self.upper.bytes().ok_or("validate.integerRange")?;
        if value.enable_size_lower
            && value.enable_size_upper
            && value.size_lower_bound > value.size_upper_bound
        {
            return Err("validate.maxCannotLessThanMin");
        }
        if value.enable_ignore_ext {
            for ext in value
                .ignore_extensions
                .split(',')
                .map(|e| e.trim().trim_start_matches('.'))
            {
                if !ext
                    .bytes()
                    .all(|c| c.is_ascii_graphic() && !b"/\\,".contains(&c))
                {
                    return Err("validate.extensionFormat");
                }
            }
        }
        Ok(value)
    }
}

pub(super) fn button(
    ui: &mut Ui,
    p: &Palette,
    text: String,
    primary: bool,
    compact: bool,
) -> egui::Response {
    let color = if primary { p.on_accent } else { p.text };
    ui.add(
        egui::Button::new(
            RichText::new(text)
                .color(color)
                .size(if compact { 12.0 } else { 13.5 }),
        )
        .fill(if primary { p.accent } else { p.panel })
        .stroke(Stroke::new(
            1.0_f32,
            if primary { p.accent } else { p.border },
        ))
        .rounding(7.0)
        .min_size(vec2(
            if compact { 56.0 } else { 90.0 },
            if compact { 30.0 } else { 36.0 },
        )),
    )
    .on_hover_cursor(egui::CursorIcon::PointingHand)
}

pub(super) fn checkbox(
    ui: &mut Ui,
    p: &Palette,
    checked: &mut bool,
    text: String,
) -> egui::Response {
    let label = egui::WidgetText::from(&text).color(p.text);
    ui.scope(|ui| {
        if *checked {
            let widgets = &mut ui.visuals_mut().widgets;
            for state in [
                &mut widgets.inactive,
                &mut widgets.hovered,
                &mut widgets.active,
            ] {
                state.bg_fill = p.accent;
                state.bg_stroke = Stroke::new(1.0_f32, p.accent);
                state.fg_stroke.color = p.on_accent;
            }
        }
        ui.checkbox(checked, label)
    })
    .inner
}

fn section(ui: &mut Ui, rect: Rect, id: &str) -> Ui {
    ui.new_child(egui::UiBuilder::new().id_salt(id).max_rect(rect))
}

fn line(ui: &Ui, p: &Palette, y: f32, left: f32, right: f32) {
    ui.painter().line_segment(
        [pos2(left, y), pos2(right, y)],
        Stroke::new(1.0_f32, p.border_subtle),
    );
}

fn steps(ui: &mut Ui, p: &Palette, area: Rect, lang: Lang, step: Step) {
    let width = area.width() / 3.0;
    let current_idx = match step {
        Step::Devices => 0,
        Step::Rules => 1,
        Step::Paths => 2,
    };
    for (i, key) in ["task.syncDevice", "settings.ruleSettings", "task.syncPath"]
        .iter()
        .enumerate()
    {
        let active = i == current_idx;
        let done = i < current_idx;
        let font = FontId::proportional(if area.width() < 480.0 { 12.0 } else { 13.5 });
        let color = if active || done { p.text } else { p.text_dim };
        let label = ui
            .painter()
            .layout_no_wrap(i18n::t(lang, key), font.clone(), color);
        let center = pos2(area.left() + width * (i as f32 + 0.5), area.center().y);
        let start = center.x - (26.0 + label.size().x) / 2.0;
        let dot = pos2(start + 11.0, center.y);
        if done {
            ui.painter().circle_filled(dot, 10.5, p.ok_soft);
            ui.painter().circle_stroke(dot, 10.5, Stroke::new(1.0_f32, p.ok));
            let s = Stroke::new(1.8_f32, p.ok);
            ui.painter()
                .line_segment([dot + vec2(-4.0, 0.2), dot + vec2(-1.0, 3.4)], s);
            ui.painter()
                .line_segment([dot + vec2(-1.0, 3.4), dot + vec2(4.5, -3.2)], s);
        } else if active {
            ui.painter().circle_filled(dot, 10.5, p.accent);
            ui.painter().text(
                dot,
                Align2::CENTER_CENTER,
                (i + 1).to_string(),
                font,
                p.on_accent,
            );
        } else {
            ui.painter()
                .circle(dot, 10.5, p.panel, Stroke::new(1.0_f32, p.border));
            ui.painter().text(
                dot,
                Align2::CENTER_CENTER,
                (i + 1).to_string(),
                font,
                p.text_dim,
            );
        }
        ui.painter().galley(
            pos2(start + 28.0, center.y - label.size().y / 2.0),
            label,
            color,
        );
        if i < 2 {
            let x = area.left() + width * (i as f32 + 1.0);
            let arrow_color = if done { p.ok } else { p.text_dim };
            ui.painter().line_segment(
                [pos2(x - 2.0, center.y - 4.0), pos2(x + 2.0, center.y)],
                Stroke::new(1.3_f32, arrow_color),
            );
            ui.painter().line_segment(
                [pos2(x + 2.0, center.y), pos2(x - 2.0, center.y + 4.0)],
                Stroke::new(1.3_f32, arrow_color),
            );
        }
    }
    line(ui, p, area.bottom(), area.left(), area.right());
}

fn mode_card(
    ui: &mut Ui,
    p: &Palette,
    mode: Mode,
    current: Mode,
    lang: Lang,
    width: f32,
    height: f32,
) -> bool {
    let selected = mode == current;
    let label = i18n::t(lang, mode.label_key());
    let (rect, response) = ui.allocate_exact_size(vec2(width, height), Sense::click());
    response.widget_info(|| {
        egui::WidgetInfo::selected(egui::WidgetType::RadioButton, true, selected, &label)
    });
    let pen = ui.painter();
    let hovered = response.hovered() || response.has_focus();
    let border = if selected {
        p.accent
    } else if hovered {
        p.accent_text
    } else {
        p.border
    };
    let card_bg = if selected {
        p.accent_soft
    } else if hovered {
        p.surface_hover
    } else {
        p.card
    };
    pen.rect(
        rect,
        9.0,
        card_bg,
        Stroke::new(if selected { 1.5_f32 } else { 1.0_f32 }, border),
    );
    let pad = if width < 120.0 { 7.0 } else { 12.0 };
    let radio = rect.right_top() + vec2(-pad - 6.0, 22.0);
    pen.circle(
        radio,
        7.5,
        if selected { p.accent } else { p.panel },
        Stroke::new(1.0_f32, border),
    );
    if selected {
        pen.circle_filled(radio, 2.5, p.on_accent);
    }
    let font = FontId::proportional(if width < 140.0 { 12.0 } else { 15.0 });
    let text = pen.layout(label, font, p.text, (width - 2.0 * pad - 20.0).max(36.0));
    pen.galley(rect.left_top() + vec2(pad, 13.0), text, p.text);

    let scale = ((width - 22.0) / 116.0).min(if height < 100.0 { 0.55 } else { 1.0 });
    let origin = pos2(
        rect.center().x - 58.0 * scale,
        rect.bottom() - (if height < 100.0 { 7.0 } else { 25.0 }) - 47.0 * scale,
    );
    let point = |x, y| origin + vec2(x * scale, y * scale);
    let outline = if selected {
        p.illus_outline_selected
    } else {
        p.illus_outline
    };
    let fill = if selected {
        p.illus_fill_selected
    } else {
        p.illus_fill
    };
    pen.rect(
        Rect::from_two_pos(point(4.0, 4.0), point(69.0, 43.0)),
        2.5,
        p.card,
        Stroke::new(2.2_f32 * scale, outline),
    );
    for i in 0..5 {
        pen.rect_filled(
            Rect::from_two_pos(
                point(8.0, 8.0 + 5.0 * i as f32),
                point(13.0, 11.0 + 5.0 * i as f32),
            ),
            0.0,
            fill,
        );
    }
    pen.rect_filled(
        Rect::from_two_pos(point(0.0, 43.0), point(74.0, 47.0)),
        2.0,
        outline,
    );
    for i in 0..3 {
        let y = 17.0 + i as f32 * 10.5;
        pen.rect(
            Rect::from_two_pos(point(82.0, y), point(114.0, y + 8.5)),
            2.0,
            fill,
            Stroke::new(scale, outline),
        );
        pen.circle_filled(point(109.0, y + 4.0), 1.3 * scale, outline);
    }
    let center = point(77.0, 14.0);
    pen.circle_filled(center, 12.0 * scale, if selected { p.ok } else { outline });
    let stroke = Stroke::new(2.0_f32 * scale, Color32::WHITE);
    match mode {
        Mode::TwoWay => {
            pen.arrow(
                center + vec2(-6.0, -3.0) * scale,
                vec2(11.0, 0.0) * scale,
                stroke,
            );
            pen.arrow(
                center + vec2(6.0, 3.0) * scale,
                vec2(-11.0, 0.0) * scale,
                stroke,
            );
        }
        mode => {
            let dy = if mode == Mode::UploadOnly { -1.0 } else { 1.0 };
            pen.arrow(
                center + vec2(0.0, -6.0 * dy) * scale,
                vec2(0.0, 12.0 * dy) * scale,
                stroke,
            );
        }
    }
    response
        .on_hover_cursor(egui::CursorIcon::PointingHand)
        .clicked()
}

impl App {
    fn cancel_wizard(&mut self) {
        self.cancel_device();
        self.picker = None;
        self.wizard = Wizard::default();
        self.new_task = false;
    }

    pub(super) fn draw_task_wizard(&mut self, ctx: &egui::Context, filter: bool) {
        let p = self.palette(ctx);
        let covered = !filter
            && (self.picker.is_some()
                || self.wizard.filter_open()
                || self.removing_account.is_some());
        if !filter && !covered {
            ctx.move_to_top(egui::LayerId::new(
                egui::Order::Middle,
                egui::Id::new("sync-task-wizard"),
            ));
        }
        let step = self.wizard.step;
        let screen = ctx.screen_rect();
        let nav_space = if screen.width() < 690. { 44. } else { 0. };
        let size = vec2(
            (screen.width() - 20.0).min(660.0),
            (screen.height() - nav_space - 16.0).min(if filter { 516.0 } else { 536.0 }),
        );
        let compact = size.x < 530.0;
        let short = size.y < 435.0;
        let pad = if compact { 14.0 } else { 22.0 };
        let title = self.t(if filter {
            "settings.filterRules"
        } else {
            "task.createSyncTask"
        });
        let frame = modal_frame(&p);
        egui::Window::new(&title)
            .id(egui::Id::new(if filter {
                "task-filter"
            } else {
                "sync-task-wizard"
            }))
            .order(if filter {
                egui::Order::Foreground
            } else {
                egui::Order::Middle
            })
            .interactable(!covered)
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .movable(false)
            .frame(frame)
            .anchor(Align2::CENTER_CENTER, vec2(0.0, nav_space / 2.0))
            .fixed_size(size)
            .show(ctx, |ui| {
                ui.scope_builder(super::dialog_background(covered), |ui| {
                    let (outer, _) = ui.allocate_exact_size(size, Sense::hover());
                    let head = Rect::from_min_size(
                        outer.min,
                        vec2(size.x, if short { 36.0 } else { 46.0 }),
                    );
                    ui.painter().text(
                        head.center(),
                        Align2::CENTER_CENTER,
                        title,
                        FontId::proportional(14.5),
                        p.text,
                    );
                    let close = Rect::from_center_size(
                        head.right_center() - vec2(24.0, 0.0),
                        vec2(28.0, 28.0),
                    );
                    if paint_window_close_button(ui, &p, close, &self.t("ui.close"))
                        || (!covered
                            && ui.input_mut(|i| {
                                i.consume_key(egui::Modifiers::NONE, egui::Key::Escape)
                            }))
                    {
                        if filter {
                            self.wizard.filter = None;
                        } else {
                            self.cancel_wizard();
                        }
                        return;
                    }
                    line(ui, &p, head.bottom(), head.left(), head.right());
                    let inner = outer.shrink2(vec2(pad, 0.0));
                    let tabs = Rect::from_min_size(
                        pos2(inner.left(), head.bottom()),
                        vec2(inner.width(), if short { 38.0 } else { 52.0 }),
                    );
                    let foot_h = if short { 48.0 } else { 68.0 };
                    let footer = Rect::from_min_max(
                        pos2(inner.left(), outer.bottom() - foot_h),
                        inner.right_bottom(),
                    );
                    let body = Rect::from_min_max(
                        pos2(inner.left(), tabs.bottom() + if short { 8.0 } else { 18.0 }),
                        pos2(inner.right(), footer.top() - 8.0),
                    );

                    if filter {
                        self.filter_dialog(ui, &p, tabs, body, footer, compact);
                        return;
                    }
                    steps(ui, &p, tabs, self.lang, step);
                    let mut content = section(ui, body, "task-body");
                    egui::ScrollArea::vertical()
                        .id_salt(("wizard-body", step))
                        .auto_shrink([false, false])
                        .show(&mut content, |ui| {
                            match step {
                                Step::Devices if self.device.is_open() => {
                                    self.draw_device_content(ui, ctx);
                                }
                                Step::Devices => self.device_list(ui, &p),
                                Step::Rules => self.rule_fields(ui, &p, compact, short),
                                Step::Paths => self.path_fields(ui, compact),
                            }
                            if !self.wizard.error.is_empty() {
                                ui.add_space(6.0);
                                ui.colored_label(p.danger, &self.wizard.error);
                            }
                        });
                    line(ui, &p, footer.top(), outer.left(), outer.right());
                    let mut bar = section(ui, footer, "wizard-footer");
                    bar.with_layout(egui::Layout::left_to_right(Align::Center), |ui| {
                        ui.spacing_mut().item_spacing.x = if compact { 6.0 } else { 8.0 };
                        if step == Step::Devices && self.device.is_open() {
                            if !self.accounts.is_empty()
                                && button(
                                    ui,
                                    &p,
                                    self.t("login.connectedNasAndAccount"),
                                    false,
                                    compact,
                                )
                                .clicked()
                            {
                                self.cancel_device();
                            }
                        } else if step == Step::Devices {
                            let link = egui::Button::new(
                                RichText::new(self.t("login.connectToNas")).color(p.accent_text),
                            )
                            .fill(p.card)
                            .stroke(Stroke::new(1.0_f32, p.border))
                            .rounding(7.)
                            .min_size(vec2(
                                if compact { 84. } else { 120. },
                                if compact { 30. } else { 36. },
                            ));
                            if ui
                                .add(link)
                                .on_hover_cursor(egui::CursorIcon::PointingHand)
                                .clicked()
                            {
                                self.begin_device();
                            }
                        } else if button(ui, &p, self.t("action.previous"), false, compact)
                            .clicked()
                        {
                            self.wizard.step = if step == Step::Paths {
                                Step::Rules
                            } else {
                                Step::Devices
                            };
                            self.wizard.error.clear();
                        }
                        if step == Step::Paths
                            && button(ui, &p, self.t("settings.filterRules"), false, compact)
                                .clicked()
                        {
                            self.wizard.filter = Some(FilterEditor::new(
                                &self.draft.filter,
                                self.draft.mode == Mode::UploadOnly
                                    || self.draft.nas_path.trim().is_empty(),
                            ));
                        }
                        ui.with_layout(egui::Layout::right_to_left(Align::Center), |ui| {
                            let key = if step == Step::Paths {
                                "action.create"
                            } else {
                                "action.next"
                            };
                            let can_advance = match step {
                                Step::Devices => self.wizard.account.is_some(),
                                Step::Rules => true,
                                Step::Paths => {
                                    !self.draft.pc_path.is_empty()
                                        && !self.draft.nas_path.is_empty()
                                }
                            };
                            if !self.device.is_open()
                                && ui
                                    .add_enabled_ui(can_advance, |ui| {
                                        button(ui, &p, self.t(key), true, compact)
                                    })
                                    .inner
                                    .clicked()
                            {
                                self.wizard.error.clear();
                                match step {
                                    Step::Devices => {
                                        if let Some(account) = self
                                            .accounts
                                            .iter()
                                            .find(|a| Some(a.id) == self.wizard.account)
                                        {
                                            if !account.form.can_start_task() {
                                                let form = account.form.clone();
                                                self.begin_device();
                                                self.device.prefill(&form);
                                            } else {
                                                self.wizard.step = Step::Rules;
                                            }
                                        }
                                    }
                                    Step::Rules => match self.validate_wizard_name() {
                                        Ok(()) => self.wizard.step = Step::Paths,
                                        Err(e) => self.wizard.error = e,
                                    },
                                    Step::Paths => {
                                        if let Err(e) = self.finish_wizard() {
                                            self.wizard.error = e;
                                        }
                                    }
                                }
                            }
                            if button(ui, &p, self.t("common.cancel"), false, compact).clicked() {
                                self.cancel_wizard();
                            }
                        });
                    });
                })
            });
        if !filter && self.removing_account.is_some() {
            self.draw_remove_account_confirm(ctx);
        }
    }

    pub(super) fn select_wizard_account(&mut self, id: u32) {
        if self.wizard.account != Some(id) {
            self.draft.nas_path.clear();
            self.draft.filter.excluded_dirs.clear();
            self.wizard.selection_roots = None;
            self.wizard.account = Some(id);
        }
    }

    fn device_list(&mut self, ui: &mut Ui, p: &Palette) {
        ui.add_space(4.);
        ui.label(
            RichText::new(self.t("login.connectedNasAndAccount"))
                .size(15.)
                .strong()
                .color(p.text),
        );
        ui.add_space(8.);
        let mut selected = self.wizard.account;
        let mut remove_clicked = None;
        for account in &self.accounts {
            let name = &account.form.username;
            let address = account.target.authority();
            let active = selected == Some(account.id);
            let (r, _) = ui.allocate_exact_size(vec2(ui.available_width(), 54.), Sense::hover());
            let del_rect = Rect::from_center_size(
                r.right_center() - vec2(22., 0.),
                vec2(30., 30.),
            );
            let row_rect = Rect::from_min_max(r.min, pos2(del_rect.left() - 6., r.max.y));
            let del_resp = ui
                .interact(
                    del_rect,
                    ui.id().with(("wizard-del-account", account.id)),
                    Sense::click(),
                )
                .on_hover_cursor(egui::CursorIcon::PointingHand)
                .on_hover_text(self.t("action.delete"));
            let response = ui
                .interact(
                    row_rect,
                    ui.id().with(("wizard-select-account", account.id)),
                    Sense::click(),
                );
            response.widget_info(|| {
                egui::WidgetInfo::selected(
                    egui::WidgetType::RadioButton,
                    true,
                    active,
                    format!("{name}  {address}"),
                )
            });
            let pen = ui.painter().with_clip_rect(r.intersect(ui.clip_rect()));
            let hovered = response.hovered() || response.has_focus();
            let row_fill = if active {
                p.accent_soft
            } else if hovered {
                p.surface_hover
            } else {
                p.panel
            };
            let row_stroke = if active { p.accent } else { p.border_subtle };
            pen.rect(r, Rounding::same(8.), row_fill, Stroke::new(1.0_f32, row_stroke));
            let radio = r.left_center() + vec2(18., 0.);
            pen.circle(
                radio,
                7.5,
                if active { p.accent } else { p.card },
                Stroke::new(1.0_f32, if active { p.accent } else { p.text_dim }),
            );
            if active {
                pen.circle_filled(radio, 2.5, p.on_accent);
            }
            let avatar = r.left_center() + vec2(50., 0.);
            pen.circle_filled(avatar, 16., p.avatar_bg);
            pen.text(
                avatar,
                Align2::CENTER_CENTER,
                name.chars().next().unwrap_or(' '),
                FontId::proportional(14.),
                Color32::WHITE,
            );
            let at = r.left_center() + vec2(78., -9.);
            pen.text(
                at,
                Align2::LEFT_CENTER,
                name,
                FontId::proportional(14.),
                p.text,
            );
            pen.text(
                at + vec2(0., 18.),
                Align2::LEFT_CENTER,
                &address,
                FontId::monospace(12.),
                p.text_dim,
            );
            let del_hov = del_resp.hovered() || del_resp.has_focus();
            if del_hov {
                pen.rect_filled(del_rect, Rounding::same(6.), p.danger_soft);
            }
            paint_trash_icon(&pen, del_rect.center(), if del_hov { p.danger } else { p.text_dim });
            if del_resp.clicked() {
                remove_clicked = Some(account.id);
            } else if response
                .on_hover_cursor(egui::CursorIcon::PointingHand)
                .on_hover_text(format!("{name}  {address}"))
                .clicked()
            {
                selected = Some(account.id);
            }
            ui.add_space(6.);
        }
        if let Some(id) = selected {
            self.select_wizard_account(id);
        }
        if let Some(id) = remove_clicked {
            self.removing_account = Some(id);
        }
    }

    fn draw_remove_account_confirm(&mut self, ctx: &egui::Context) {
        let Some(id) = self.removing_account else {
            return;
        };
        let p = self.palette(ctx);
        let account_label = self
            .accounts
            .iter()
            .find(|a| a.id == id)
            .map(|a| format!("{} · {}", a.form.username, a.target.authority()))
            .unwrap_or_default();
        let title = self.t("account.confirmRemoveTitle");
        let desc = i18n::tf(
            self.lang,
            "account.confirmRemoveDesc",
            &[("account", &account_label)],
        );
        let mut confirm = false;
        let mut cancel = ctx.input(|i| i.key_pressed(egui::Key::Escape));
        egui::Window::new(&title)
            .id(egui::Id::new("wizard-confirm-remove-account"))
            .order(egui::Order::Foreground)
            .anchor(Align2::CENTER_CENTER, [0.0, 0.0])
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .movable(false)
            .frame(modal_frame(&p))
            .show(ctx, |ui| {
                ui.set_width(360.0);
                egui::Frame::none()
                    .inner_margin(egui::Margin::symmetric(20.0, 16.0))
                    .show(ui, |ui| {
                        ui.spacing_mut().item_spacing.y = 12.0;
                        ui.label(RichText::new(&title).size(15.0).strong().color(p.text));
                        ui.label(RichText::new(&desc).size(13.0).color(p.text_secondary));
                        ui.add_space(4.0);
                        ui.with_layout(egui::Layout::right_to_left(Align::Center), |ui| {
                            ui.spacing_mut().item_spacing.x = 8.0;
                            if danger_button(
                                ui,
                                &p,
                                self.t("action.delete"),
                                true,
                                vec2(80.0, 32.0),
                            )
                            .clicked()
                            {
                                confirm = true;
                            }
                            if secondary_button(ui, &p, self.t("common.cancel"), vec2(80.0, 32.0))
                                .clicked()
                            {
                                cancel = true;
                            }
                        });
                    });
            });
        if confirm {
            self.remove_account(id);
            if self.wizard.account == Some(id) {
                self.wizard.account = self.accounts.first().map(|a| a.id);
            }
        } else if cancel {
            self.removing_account = None;
        }
    }

    fn validate_wizard_name(&self) -> Result<(), String> {
        let name = self.draft.name.trim();
        if name.is_empty() {
            return Ok(());
        }
        if name.chars().count() > TASK_NAME_MAX {
            return Err(self.t("error.taskNameTooLong"));
        }
        if self.st.tasks.iter().any(|t| t.name == name) {
            return Err(i18n::tf(
                self.lang,
                "task.nameExistsWithName",
                &[("name", name)],
            ));
        }
        Ok(())
    }

    fn auto_task_name(&self, pc_path: &str, nas_path: &str) -> String {
        let folder_name = nas_path
            .trim_end_matches('/')
            .rsplit('/')
            .next()
            .filter(|s| !s.is_empty())
            .or_else(|| {
                pc_path
                    .trim_end_matches('/')
                    .rsplit('/')
                    .next()
                    .filter(|s| !s.is_empty())
            });
        let base_raw = folder_name
            .map(|s| s.to_owned())
            .unwrap_or_else(|| self.t("task.name"));
        let base: String = base_raw.chars().take(TASK_NAME_MAX).collect();
        if !base.is_empty() && !self.st.tasks.iter().any(|t| t.name == base) {
            return base;
        }
        for n in 1..=9999 {
            let suffix = format!(" {n}");
            let max_base = TASK_NAME_MAX.saturating_sub(suffix.chars().count());
            let prefix: String = base.chars().take(max_base).collect();
            let candidate = format!("{prefix}{suffix}");
            if !self.st.tasks.iter().any(|t| t.name == candidate) {
                return candidate;
            }
        }
        base
    }

    pub(super) fn finish_wizard(&mut self) -> Result<(), String> {
        self.validate_wizard_name()?;
        let Draft {
            name,
            mode,
            nas_path,
            pc_path,
            open_cloud,
            preserve_remote_originals,
            conflict_preference,
            filter,
        } = &self.draft;
        let resolved_name = if name.trim().is_empty() {
            self.auto_task_name(pc_path, nas_path)
        } else {
            name.trim().to_owned()
        };
        if pc_path.is_empty() {
            return Err(self.t("validate.selectPcPath"));
        }
        if !std::path::Path::new(pc_path).is_dir() {
            return Err(self.t("wizard.localFolderUnavailable"));
        }
        if nas_path.is_empty() {
            return Err(self.t("validate.selectNasPath"));
        }
        let nas_id = self
            .wizard
            .account
            .filter(|id| {
                self.accounts
                    .iter()
                    .any(|account| account.id == *id && account.form.can_start_task())
            })
            .ok_or_else(|| self.t("login.connectToNas"))?;
        let mut task = Task {
            id: 0,
            nas_id,
            name: resolved_name,
            mode: *mode,
            nas_path: nas_path.clone(),
            pc_path: pc_path.clone(),
            status: Status::Connecting, run_intent: None,
            open_cloud: *open_cloud && *mode != Mode::UploadOnly,
            preserve_remote_originals: *preserve_remote_originals && *mode != Mode::DownloadOnly,
            conflict_preference: *conflict_preference,
            cache_limit_mib: 0,
            is_init_sync: false,
            filter: filter.clone(),
            remote: vec![],
            local: vec![],
        };
        crate::tasks::validate_tasks(&task, &self.st.tasks)?;
        let id = crate::tasks::next_id(&self.st.tasks)?;
        task.id = id;
        self.st.tasks.push(task);
        if let Err(error) = self.write_tasks() {
            self.st.tasks.pop();
            return Err(i18n::tf(
                self.lang,
                "wizard.saveFailed",
                &[("error", &error)],
            ));
        }
        self.selected = None;
        self.new_task = false;
        self.tab = Tab::Tasks;
        self.run_real_scan(id);
        Ok(())
    }

    fn rule_fields(&mut self, ui: &mut Ui, p: &Palette, compact: bool, short: bool) {
        labeled(ui, self.t("task.name"), compact, |ui| {
            egui::Frame::none()
                .fill(p.input_bg)
                .stroke(Stroke::new(1.0_f32, p.border))
                .rounding(7.0)
                .inner_margin(egui::Margin::symmetric(10.0, 6.0))
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        let width = (ui.available_width() - 56.0).max(48.0);
                        let hint = self.t("validate.enterTaskName");
                        ui.add(
                            egui::TextEdit::singleline(&mut self.draft.name)
                                .id_salt("wizard-task-name")
                                .char_limit(TASK_NAME_MAX)
                                .frame(false)
                                .hint_text(RichText::new(hint).color(p.text_dim))
                                .desired_width(width),
                        );
                        ui.label(
                            RichText::new(format!(
                                "{} / {}",
                                self.draft.name.chars().count(),
                                TASK_NAME_MAX
                            ))
                            .monospace()
                            .size(11.5)
                            .color(p.text_dim),
                        );
                    });
                });
        });
        ui.add_space(6.0);
        labeled(ui, self.t("task.syncMode"), compact, |ui| {
            ui.horizontal(|ui| {
                let gap = if compact { 6.0 } else { 12.0 };
                ui.spacing_mut().item_spacing.x = gap;
                let w = (ui.available_width() - 2.0 * gap) / 3.0;
                for mode in [Mode::TwoWay, Mode::DownloadOnly, Mode::UploadOnly] {
                    if mode_card(
                        ui,
                        p,
                        mode,
                        self.draft.mode,
                        self.lang,
                        w,
                        if short {
                            78.0
                        } else if compact {
                            130.0
                        } else {
                            176.0
                        },
                    ) {
                        self.draft.mode = mode;
                        if mode == Mode::UploadOnly {
                            self.draft.open_cloud = false;
                        }
                        if mode == Mode::DownloadOnly {
                            self.draft.preserve_remote_originals = false;
                        }
                    }
                }
            });
            ui.add_space(4.0);
            ui.label(
                RichText::new(self.t(&format!("{}.desc", self.draft.mode.label_key())))
                    .size(12.5)
                    .color(p.text_dim),
            );
            ui.add_space(4.0);
            crate::theme::draw_divider(ui, p);
            ui.add_space(6.0);
            ui.horizontal_wrapped(|ui| {
                let title = self.t("task.typedetails");
                let enabled = self.draft.mode != Mode::UploadOnly;
                ui.add_enabled_ui(enabled, |ui| {
                    checkbox(ui, p, &mut self.draft.open_cloud, title)
                })
                .inner
                .on_disabled_hover_text(self.t("ui.onDemandModes"));
                if ui.link(self.t("action.moreDetails")).clicked() {
                    self.wizard.details = !self.wizard.details;
                }
            });
            if self.wizard.details {
                ui.label(
                    RichText::new(self.t("ui.showAsPlaceholders"))
                        .size(12.0)
                        .color(p.text_dim),
                );
            }
            if self.draft.mode != Mode::DownloadOnly {
                self.conflict_preference_field(ui);
                let title = self.t("ui.preserveRemote");
                checkbox(ui, p, &mut self.draft.preserve_remote_originals, title)
                    .on_hover_text(self.t("ui.preserveRemoteHint"));
            }
        });
    }

    fn path_fields(&mut self, ui: &mut Ui, compact: bool) {
        for (local, key) in [(true, "task.path.pc"), (false, "task.path.nas")] {
            labeled(ui, self.t(key), compact, |ui| self.pick_folder(ui, local));
            ui.add_space(10.0);
        }
        if let Some((pc, nas)) = &self.wizard.selection_roots {
            if *pc != self.draft.pc_path || *nas != self.draft.nas_path {
                self.draft.filter.excluded_dirs.clear();
                self.wizard.selection_roots = None;
            }
        }
    }

    fn filter_dialog(
        &mut self,
        ui: &mut Ui,
        p: &Palette,
        tabs: Rect,
        body: Rect,
        footer: Rect,
        compact: bool,
    ) {
        let Some(mut editor) = self.wizard.filter.take() else {
            return;
        };
        let mut nav = section(ui, tabs, "filter-tabs");
        nav.with_layout(egui::Layout::left_to_right(Align::Center), |ui| {
            ui.spacing_mut().item_spacing.x = 16.0;
            for (selective, key) in [
                (false, "settings.ruleSettings"),
                (true, "settings.selectiveSync"),
            ] {
                let active = selective == editor.selective;
                let response = ui
                    .add(
                        egui::Button::new(RichText::new(self.t(key)).strong().color(if active {
                            p.accent_text
                        } else {
                            p.text_dim
                        }))
                        .frame(false),
                    )
                    .on_hover_cursor(egui::CursorIcon::PointingHand);
                if active {
                    let rect = response.rect;
                    ui.painter().line_segment(
                        [
                            pos2(rect.left(), tabs.bottom() - 1.0),
                            pos2(rect.right(), tabs.bottom() - 1.0),
                        ],
                        Stroke::new(2.0_f32, p.accent),
                    );
                }
                if response.clicked() {
                    editor.selective = selective;
                }
            }
        });
        line(ui, p, tabs.bottom(), tabs.left(), tabs.right());
        let mut content = section(ui, body, "filter-content");
        egui::ScrollArea::vertical()
            .auto_shrink([false, false])
            .id_salt(("filter-scroll", editor.selective))
            .show(&mut content, |ui| {
                ui.spacing_mut().item_spacing.y = 10.0;
                if editor.selective {
                    self.select_folders(ui, p, &mut editor);
                } else {
                    size_row(
                        ui,
                        p,
                        self.lang,
                        "filter.excludeSmallerThan",
                        &mut editor.value.enable_size_lower,
                        &mut editor.lower,
                    );
                    size_row(
                        ui,
                        p,
                        self.lang,
                        "filter.excludeLargerThan",
                        &mut editor.value.enable_size_upper,
                        &mut editor.upper,
                    );
                    checkbox(
                        ui,
                        p,
                        &mut editor.value.ignore_dotfiles,
                        self.t("filter.excludeHiddenFilesDesc"),
                    );
                    checkbox(
                        ui,
                        p,
                        &mut editor.value.enable_ignore_ext,
                        self.t("filter.excludeFileTypes"),
                    );
                    ui.indent("extensions", |ui| {
                        ui.add_enabled_ui(editor.value.enable_ignore_ext, |ui| {
                            egui::Frame::none()
                                .fill(p.input_bg)
                                .stroke(Stroke::new(1.0_f32, p.border))
                                .rounding(7.0)
                                .inner_margin(egui::Margin::symmetric(8.0, 6.0))
                                .show(ui, |ui| {
                                    ui.set_width(ui.available_width());
                                    ui.horizontal_wrapped(|ui| {
                                        ui.spacing_mut().item_spacing.x = 6.0;
                                        let mut extensions: Vec<_> = editor
                                            .value
                                            .ignore_extensions
                                            .split(',')
                                            .map(str::trim)
                                            .filter(|s| !s.is_empty())
                                            .map(str::to_owned)
                                            .collect();
                                        let mut remove = None;
                                        for (i, ext) in extensions.iter().enumerate() {
                                            if ui
                                                .add(
                                                    egui::Button::new(
                                                        RichText::new(format!("{ext}  ×"))
                                                            .size(12.0)
                                                            .color(p.text),
                                                    )
                                                    .fill(p.panel)
                                                    .stroke(Stroke::new(1.0_f32, p.border))
                                                    .rounding(5.0),
                                                )
                                                .clicked()
                                            {
                                                remove = Some(i);
                                            }
                                        }
                                        if let Some(i) = remove {
                                            extensions.remove(i);
                                            editor.value.ignore_extensions = extensions.join(", ");
                                        }
                                        let entry = ui.add(
                                            egui::TextEdit::singleline(
                                                &mut editor.extra_extensions,
                                            )
                                            .frame(false)
                                            .desired_width(
                                                (ui.available_width() - 16.0).clamp(65.0, 164.0),
                                            ),
                                        );
                                        if entry.lost_focus() {
                                            editor.collect_extensions();
                                        }
                                    });
                                });
                            ui.label(
                                RichText::new(self.t("filter.extensionsHint"))
                                    .size(12.0)
                                    .color(p.text_dim),
                            );
                        });
                    });
                }
                if !editor.error.is_empty() {
                    ui.colored_label(p.danger, &editor.error);
                }
            });
        let mut keep_open = true;
        line(ui, p, footer.top(), tabs.left() - 22.0, tabs.right() + 22.0);
        let mut bar = section(ui, footer, "filter-footer");
        bar.with_layout(egui::Layout::right_to_left(Align::Center), |ui| {
            if button(ui, p, self.t("common.confirm"), true, compact).clicked() {
                editor.collect_extensions();
                match editor.apply() {
                    Ok(value) => {
                        self.draft.filter = value;
                        self.wizard.selection_roots =
                            Some((self.draft.pc_path.clone(), self.draft.nas_path.clone()));
                        keep_open = false;
                    }
                    Err(key) => editor.error = self.t(key),
                }
            }
            if button(ui, p, self.t("common.cancel"), false, compact).clicked() {
                keep_open = false;
            }
        });
        if keep_open {
            self.wizard.filter = Some(editor);
        }
    }

    fn select_folders(&self, ui: &mut Ui, p: &Palette, editor: &mut FilterEditor) {
        let selection = &mut editor.selection;
        ui.label(RichText::new(self.t("wizard.selectFolders")).size(12.5).color(p.text_dim));
        ui.horizontal_wrapped(|ui| {
            for (local, key) in [(true, "task.pcPath"), (false, "task.nasPath")] {
                if ui
                    .selectable_label(selection.local == local, self.t(key))
                    .clicked()
                    && selection.local != local
                {
                    *selection = Selection {
                        local,
                        ..Default::default()
                    };
                }
            }
        });
        let root = if selection.local {
            &self.draft.pc_path
        } else {
            &self.draft.nas_path
        };
        if root.trim().is_empty() {
            ui.label(
                RichText::new(self.t(if selection.local {
                    "validate.selectPcPath"
                } else {
                    "validate.selectNasPath"
                }))
                .color(p.text_dim),
            );
            return;
        }
        if selection.path.is_empty() {
            selection.path = root.clone();
        }
        ui.horizontal(|ui| {
            if ui
                .add_enabled(selection.path != *root, egui::Button::new("↑"))
                .on_hover_text(self.t("wizard.parent"))
                .clicked()
            {
                if let Some(parent) = std::path::Path::new(&selection.path).parent() {
                    selection.path = parent.to_string_lossy().into_owned();
                    selection.loaded = false;
                }
            }
            ui.add(
                egui::Label::new(
                    RichText::new(&selection.path)
                        .monospace()
                        .size(12.0)
                        .color(p.text_secondary),
                )
                .truncate(),
            )
            .on_hover_text(&selection.path);
        });
        if !selection.loaded {
            selection.pending = Some(self.folder_listing(selection.local, selection.path.clone()));
            selection.folders.clear();
            selection.error.clear();
            selection.loaded = true;
        }
        if let Some(rx) = &selection.pending {
            use std::sync::mpsc::TryRecvError;
            match rx.try_recv() {
                Ok(result) => {
                    match result {
                        Ok(listing) => selection.folders = listing.folders,
                        Err(err) => selection.error = err,
                    }
                    selection.pending = None;
                }
                Err(TryRecvError::Empty) => {
                    ui.spinner();
                    ui.ctx()
                        .request_repaint_after(std::time::Duration::from_millis(60));
                    return;
                }
                Err(TryRecvError::Disconnected) => {
                    selection.error = self.t("task.getNodeFailed");
                    selection.pending = None;
                }
            }
        }
        if !selection.error.is_empty() {
            ui.colored_label(p.danger, &selection.error);
            if ui.button(self.t("task.retry")).clicked() {
                selection.loaded = false;
            }
            return;
        }
        if selection.folders.is_empty() {
            ui.label(RichText::new(self.t("wizard.noFolders")).color(p.text_dim));
        }
        for path in &selection.folders {
            let folder = std::path::Path::new(path);
            let Some(relative) = folder.strip_prefix(root).ok().and_then(|p| p.to_str()) else {
                continue;
            };
            if !crate::sync::remote::valid_relative(relative) {
                continue;
            }
            let Some(name) = folder.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            ui.horizontal(|ui| {
                let mut included = !editor.value.excluded_dirs.iter().any(|p| p == relative);
                if checkbox(ui, p, &mut included, name.to_owned()).changed() {
                    if included {
                        editor.value.excluded_dirs.retain(|p| p != relative);
                    } else {
                        editor.value.excluded_dirs.push(relative.to_owned());
                    }
                }
                ui.with_layout(egui::Layout::right_to_left(Align::Center), |ui| {
                    if ui
                        .add_enabled(included, egui::Button::new("›"))
                        .on_hover_text(self.t("wizard.openFolder"))
                        .clicked()
                    {
                        selection.path = path.clone();
                        selection.loaded = false;
                    }
                });
            });
        }
    }
}

pub(super) fn labeled(ui: &mut Ui, label: String, compact: bool, add: impl FnOnce(&mut Ui)) {
    if compact {
        ui.label(RichText::new(label).strong());
        add(ui);
    } else {
        ui.horizontal_top(|ui| {
            ui.allocate_ui_with_layout(
                vec2(112.0, 32.0),
                egui::Layout::left_to_right(Align::Center),
                |ui| {
                    ui.set_min_width(112.0);
                    ui.label(RichText::new(label).strong());
                },
            );
            ui.vertical(|ui| {
                ui.set_width(ui.available_width());
                add(ui);
            });
        });
    }
}

fn size_row(
    ui: &mut Ui,
    p: &Palette,
    lang: Lang,
    key: &str,
    enabled: &mut bool,
    limit: &mut SizeLimit,
) {
    ui.horizontal_wrapped(|ui| {
        checkbox(ui, p, enabled, i18n::t(lang, key));
        ui.add_enabled_ui(*enabled, |ui| {
            ui.add_sized(
                vec2(74.0, 30.0),
                egui::DragValue::new(&mut limit.number)
                    .range(1..=9999)
                    .clamp_existing_to_range(false),
            );
            egui::ComboBox::from_id_salt(key)
                .width(56.0)
                .selected_text(UNITS[limit.unit])
                .show_ui(ui, |ui| {
                    for (i, name) in UNITS.iter().enumerate() {
                        ui.selectable_value(&mut limit.unit, i, *name);
                    }
                });
        });
        ui.label(RichText::new(i18n::t(lang, "filter.files")).color(p.text_secondary));
    });
}

fn paint_trash_icon(painter: &egui::Painter, center: egui::Pos2, color: Color32) {
    let s = Stroke::new(1.4_f32, color);
    // Lid
    painter.line_segment([center + vec2(-6.0, -4.5), center + vec2(6.0, -4.5)], s);
    painter.rect_stroke(
        Rect::from_min_max(center + vec2(-2.2, -7.0), center + vec2(2.2, -4.5)),
        Rounding::same(1.0),
        s,
    );
    // Body
    painter.rect_stroke(
        Rect::from_min_max(center + vec2(-4.5, -4.5), center + vec2(4.5, 6.5)),
        Rounding::same(1.5),
        s,
    );
    // Inner vertical bars
    painter.line_segment([center + vec2(-1.6, -1.8), center + vec2(-1.6, 3.8)], s);
    painter.line_segment([center + vec2(1.6, -1.8), center + vec2(1.6, 3.8)], s);
}
