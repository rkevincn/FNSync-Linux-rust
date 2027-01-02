use super::{App, Draft, Tab, NAV_ITEMS};
use crate::i18n;
use crate::model::{human_bytes, Status};
use crate::session;
use crate::theme::{
    draw_divider, draw_scrim, page_header, paint_theme_icon, pill, primary_button,
    secondary_button, Palette,
};
use egui::{
    pos2, vec2, Align, Align2, Button, Color32, Context, FontId, Frame, Layout, Margin, Rect,
    RichText, Rounding, Sense, Stroke, TextureHandle, Ui,
};

fn guide_illustration(panel: Rect, counter_right: f32, copy_bottom: f32) -> Rect {
    // Reserve the dark backdrop (6 px) and a gap to the caption in both themes.
    let corner = panel.right_bottom() - vec2(14., 12.);
    let scale = (panel.width() / 580.)
        .min((corner.x - counter_right - 18.) / 396.)
        .min((corner.y - copy_bottom - 14.) / 146.)
        .max(0.);
    let size = vec2(396., 146.) * scale;
    Rect::from_min_size(corner - size, size)
}

/// Keep direction labels as well as color; the shared counter is sampled once.
fn traffic_rates(ui: &mut Ui, p: &Palette, lang: i18n::Lang, stacked: bool) {
    let (up, down) = crate::traffic::TrafficCounter::new().load();
    let rows = [
        ("↑", "transfer.upload", up, p.danger),
        ("↓", "transfer.download", down, p.ok),
    ];
    let rate = |bytes: i64| crate::traffic::speed_label(bytes.max(0) as u64);
    if stacked {
        ui.scope(|ui| {
            // The sidebar flows upwards. Keep these text rows compact and add download first.
            ui.spacing_mut().interact_size.y = 16.;
            ui.spacing_mut().item_spacing.y = 0.;
            for (arrow, key, bytes, active_color) in rows.into_iter().rev() {
                let color = if bytes > 0 { active_color } else { p.text_dim };
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(format!("{arrow} {}", i18n::t(lang, key)))
                            .size(12.)
                            .color(color),
                    );
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.label(RichText::new(rate(bytes)).monospace().size(12.).color(color));
                    });
                });
            }
        });
    } else {
        ui.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 12.;
            // Caller sits in a right_to_left header slot; emit download first so upload shows left of download.
            for (arrow, key, bytes, active_color) in rows.into_iter().rev() {
                let color = if bytes > 0 { active_color } else { p.text_dim };
                ui.label(
                    RichText::new(format!("{arrow} {} {}", i18n::t(lang, key), rate(bytes)))
                        .size(12.)
                        .color(color),
                );
            }
        });
    }
}

impl App {
    fn create_flow(&mut self) {
        self.draft = Draft::default();
        self.wizard = Default::default();
        self.picker = None;
        self.new_task = true;
        self.wizard.from_guide = self.accounts.is_empty() && self.st.tasks.is_empty();
        let id = self
            .accounts
            .iter()
            .find(|a| a.has_address(&self.form))
            .or_else(|| self.accounts.first())
            .map(|a| a.id);
        self.select_wizard_account(id);
        if id.is_none() {
            self.begin_device();
        }
    }

    pub fn ui(&mut self, ctx: &Context, logo: &TextureHandle) {
        let p = self.palette(ctx);
        p.apply(ctx);
        self.frames += 1;
        self.background_update();
        self.prepare_name_policy_ui(ctx);
        if self.device.is_open() {
            self.poll_device(ctx);
        }
        let modal = self.device.is_open() || self.new_task || self.editing.is_some()
            || self.picker.is_some()
            || self.name_experiment.is_confirming() || self.name_recovery.is_confirming();
        if self.login_rx.is_some() || self.manager.active() || self.toast.is_some()
            || self.name_recovery.is_working() || self.log_export.is_busy()
        {
            ctx.request_repaint_after(std::time::Duration::from_millis(120));
        }
        if let Some(wait) = self.places_repaint_hint() { ctx.request_repaint_after(wait); }
        if let Some(wait) = self.cache_cleanup_repaint_hint() { ctx.request_repaint_after(wait); }
        if let Some(wait) = self.update_repaint_hint() { ctx.request_repaint_after(wait); }
        if !self.task_retries.is_empty() {
            ctx.request_repaint_after(std::time::Duration::from_millis(500));
        }
        let compact = ctx.screen_rect().width() < 690.;
        if compact {
            egui::TopBottomPanel::top("compact-nav")
                .frame(
                    Frame::none()
                        .fill(p.sidebar)
                        .stroke(Stroke::new(1.0_f32, p.border_subtle))
                        .inner_margin(Margin::symmetric(12., 8.)),
                )
                .show(ctx, |ui| {
                    ui.scope_builder(super::dialog_background(modal), |ui| {
                        ui.horizontal(|ui| {
                            ui.image((logo.id(), vec2(24., 24.)));
                            ui.add_space(2.);
                            for (tab, key) in NAV_ITEMS {
                                let active = tab == self.tab;
                                if nav_button(ui, &p, &self.t(key), active, None).clicked() {
                                    self.tab = tab;
                                    self.confirming_clear_logs = false;
                                }
                            }
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                if primary_button(ui, &p, "＋", vec2(30., 28.))
                                    .on_hover_text(self.t("task.createSyncTask"))
                                    .clicked()
                                {
                                    self.create_flow();
                                }
                                let (r, resp) =
                                    ui.allocate_exact_size(vec2(28., 28.), Sense::click());
                                let hov = resp.hovered() || resp.has_focus();
                                paint_theme_icon(
                                    ui.painter(),
                                    r.center(),
                                    self.st.settings.theme,
                                    if hov { p.accent_text } else { p.text_secondary },
                                    p.sidebar,
                                );
                                if resp
                                    .on_hover_cursor(egui::CursorIcon::PointingHand)
                                    .on_hover_text(self.t("ui.switchThemeHint"))
                                    .clicked()
                                {
                                    self.st.settings.theme = self.st.settings.theme.next();
                                    self.save_tasks();
                                }
                            });
                        })
                    });
                });
        } else {
            egui::SidePanel::left("sidebar")
                .exact_width(196.)
                .resizable(false)
                .frame(
                    Frame::none()
                        .fill(p.sidebar)
                        .inner_margin(Margin::symmetric(12., 16.)),
                )
                .show(ctx, |ui| {
                    // Edge-to-edge 1px right divider
                    let panel_rect = ui.clip_rect();
                    ui.painter().vline(
                        panel_rect.right() - 0.5,
                        panel_rect.top()..=panel_rect.bottom(),
                        Stroke::new(1.0_f32, p.border),
                    );
                    ui.scope_builder(super::dialog_background(modal), |ui| {
                        ui.horizontal(|ui| {
                            ui.add_space(4.);
                            ui.image((logo.id(), vec2(28., 28.)));
                            ui.add_space(2.);
                            ui.vertical(|ui| {
                                ui.spacing_mut().item_spacing.y = 0.;
                                ui.label(
                                    RichText::new(self.t("app.name"))
                                        .size(15.5)
                                        .strong()
                                        .color(p.text),
                                );
                                ui.label(
                                    RichText::new(format!("Linux · {}", env!("CARGO_PKG_VERSION")))
                                        .size(10.5)
                                        .color(p.text_dim),
                                );
                            });
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                let mode = self.st.settings.theme;
                                let (r, resp) =
                                    ui.allocate_exact_size(vec2(26., 26.), Sense::click());
                                let hov = resp.hovered() || resp.has_focus();
                                paint_theme_icon(
                                    ui.painter(),
                                    r.center(),
                                    mode,
                                    if hov { p.accent_text } else { p.text_secondary },
                                    p.sidebar,
                                );
                                if resp
                                    .on_hover_cursor(egui::CursorIcon::PointingHand)
                                    .on_hover_text(format!(
                                        "{} · {}",
                                        self.t(mode.label_key()),
                                        self.t("ui.switchThemeHint")
                                    ))
                                    .clicked()
                                {
                                    self.st.settings.theme = mode.next();
                                    self.save_tasks();
                                }
                            });
                        });
                        ui.add_space(18.);
                        ui.spacing_mut().item_spacing.y = 4.;
                        for (tab, key) in NAV_ITEMS {
                            let active = tab == self.tab;
                            if nav_button(ui, &p, &self.t(key), active, Some(tab)).clicked() {
                                self.tab = tab;
                                self.confirming_clear_logs = false;
                            }
                        }

                        ui.with_layout(Layout::bottom_up(Align::Min), |ui| {
                            ui.spacing_mut().item_spacing.y = 8.;
                            if primary_button(
                                ui,
                                &p,
                                format!("＋  {}", self.t("task.createSyncTask")),
                                vec2(ui.available_width(), 34.),
                            )
                            .on_hover_cursor(egui::CursorIcon::PointingHand)
                            .clicked()
                            {
                                self.create_flow();
                            }

                            if !self.st.tasks.is_empty() {
                                let placeholders: usize = self
                                    .st
                                    .tasks
                                    .iter()
                                    .map(|t| t.placeholder_count())
                                    .sum();
                                let saved: u64 = self
                                    .st
                                    .tasks
                                    .iter()
                                    .map(|t| t.placeholder_bytes())
                                    .sum();
                                Frame::none()
                                    .fill(p.card)
                                    .stroke(Stroke::new(1.0_f32, p.border_subtle))
                                    .rounding(Rounding::same(8.))
                                    .inner_margin(Margin::symmetric(10., 8.))
                                    .show(ui, |ui| {
                                        ui.set_width(ui.available_width());
                                        ui.spacing_mut().item_spacing.y = 3.;
                                        traffic_rates(ui, &p, self.lang, true);
                                        ui.label(
                                            RichText::new(i18n::tf(
                                                self.lang,
                                                "ui.sidebarStorage",
                                                &[
                                                    ("count", &placeholders.to_string()),
                                                    ("size", &human_bytes(saved)),
                                                ],
                                            ))
                                            .size(11.5)
                                            .color(p.text_dim),
                                        );
                                    });
                            }
                        });
                    });
                });
        }
        egui::CentralPanel::default()
            .frame(
                Frame::none()
                    .fill(p.bg)
                    .inner_margin(Margin {
                        left: if compact { 14. } else { 24. },
                        right: if compact { 6. } else { 12. },
                        top: 18.,
                        bottom: 14.,
                    }),
            )
            .show(ctx, |ui| {
                ui.scope_builder(super::dialog_background(modal), |ui| {
                    let height = ui.available_height();
                    egui::ScrollArea::vertical()
                        .id_salt(("page", self.tab))
                        .auto_shrink([false, false])
                        .show(ui, |ui| {
                            Frame::none()
                                .inner_margin(Margin {
                                    right: if compact { 10. } else { 14. },
                                    ..Default::default()
                                })
                                .show(ui, |ui| {
                                    self.draw_startup_tasks_banner(ui, &p);
                                    self.draw_update_reminder(ui, &p);
                                    match self.tab {
                                        Tab::Tasks
                                            if self.st.tasks.is_empty()
                                                && (self.accounts.is_empty()
                                                    || (self.new_task && self.wizard.from_guide)) =>
                                        {
                                            page_header(ui, &p, &self.t("nav.syncTasks"), None, |_| {});
                                            self.guide(ui, (height - 48.).max(200.), logo, &p)
                                        }
                                        Tab::Tasks => self.tasks_page(ui, &p, compact),
                                        Tab::Logs => self.logs_page(ui, &p),
                                        Tab::Settings => self.settings_page(ui, &p),
                                    }
                                });
                        });
                });
            });
        let modal = self.device.is_open() || self.new_task || self.editing.is_some()
            || self.name_recovery.is_confirming() || self.picker.is_some();
        if modal {
            draw_scrim(ctx, &p);
        }
        if self.name_experiment.is_confirming() {
            if let Some(action) = super::name_experiment::draw_name_experiment_confirmation(ctx, &p, &mut self.name_experiment) {
                self.process_name_setting_action(ctx, action);
            }
        } else if self.name_recovery.is_confirming() {
            self.draw_name_recovery_modal(ctx, &p);
        } else if self.new_task {
            self.draw_task_wizard(ctx, false);
            if self.wizard.filter_open() {
                self.draw_task_wizard(ctx, true);
            }
            if self.picker.is_some() {
                self.draw_folder_picker(ctx);
            }
        } else if self.device.is_open() {
            self.draw_device(ctx);
        } else if self.editing.is_some() {
            self.draw_task_editor(ctx);
            if self.wizard.filter_open() {
                self.draw_task_wizard(ctx, true);
            }
            if self.picker.is_some() {
                self.draw_folder_picker(ctx);
            }
        } else if self.picker.is_some() {
            self.draw_folder_picker(ctx);
        }
        self.draw_toast(ctx, &p);
        self.draw_file_windows(ctx);
    }

    fn guide(&mut self, ui: &mut Ui, height: f32, logo: &TextureHandle, p: &Palette) {
        let width = ui.available_width().min(580.);
        let panel_height = (width * 0.44).max(204.);
        ui.add_space(((height - panel_height - 54.) / 2.).max(12.));
        ui.vertical_centered(|ui| {
            ui.set_max_width(width);
            let (rect, _) = ui.allocate_exact_size(vec2(width, panel_height), Sense::hover());
            let painter = ui.painter().with_clip_rect(rect);
            painter.rect_filled(rect, 12., p.card);
            let factor = (width / 580.).min(panel_height / 252.);
            if self.guide_page != 0 {
                let at = rect.right_bottom() - vec2(96., 76.) * factor;
                painter.circle_filled(at, 44. * factor, p.accent_soft);
                painter.image(
                    logo.id(),
                    Rect::from_center_size(at, vec2(46., 46.) * factor),
                    Rect::from_min_max(pos2(0., 0.), pos2(1., 1.)),
                    Color32::WHITE,
                );
            }
            let (heading, l1, l2) = match self.guide_page {
                0 => (
                    "guide.beforeStart",
                    "guide.goToAppCenter",
                    "guide.downloadFnSync",
                ),
                1 => (
                    "guide.fnSyncCan",
                    "guide.connectToNas",
                    "guide.keepDataInSync",
                ),
                _ => (
                    "guide.fnSyncCanAlso",
                    "feature.onDemandSync",
                    "ui.showAsPlaceholders",
                ),
            };
            let origin = rect.left_top() + vec2(24., 22.);
            painter.text(
                origin,
                Align2::LEFT_TOP,
                self.t(heading),
                FontId::proportional(12.5),
                p.accent_text,
            );
            let text_width = if self.guide_page == 2 {
                width - 150.
            } else {
                width - 48.
            };
            let copy = format!("{}\n{}", self.t(l1), self.t(l2));
            let galley = painter.layout(
                copy,
                FontId::proportional(15.5),
                p.text,
                text_width.max(150.),
            );
            let copy_origin = origin + vec2(0., 24.);
            let copy_bottom = copy_origin.y + galley.size().y;
            painter.galley(copy_origin, galley, p.text);

            // Step pagination dots + counter
            let base = rect.left_bottom() + vec2(24., -22.);
            for i in 0..3 {
                let active = i == self.guide_page;
                let x = base.x + i as f32 * 16.;
                if active {
                    painter.rect_filled(
                        Rect::from_center_size(pos2(x + 4., base.y), vec2(14., 6.)),
                        3.,
                        p.accent,
                    );
                } else {
                    painter.circle_filled(pos2(x + if i > self.guide_page { 8. } else { 0. }, base.y), 3., p.border);
                }
            }
            let counter = painter.text(
                pos2(base.x + 62., base.y),
                Align2::LEFT_CENTER,
                format!("{} / 3", self.guide_page + 1),
                FontId::proportional(11.5),
                p.text_dim,
            );
            let art = guide_illustration(rect, counter.right(), copy_bottom);
            if self.guide_page == 0 && art.is_positive() {
                let image = self.guide_art.get_or_insert_with(|| {
                    let im = image::load_from_memory(include_bytes!(
                        "../../assets/guide-app-center.png"
                    ))
                    .expect("embedded guide illustration")
                    .into_rgba8();
                    ui.ctx().load_texture(
                        "guide-app-center",
                        egui::ColorImage::from_rgba_unmultiplied(
                            [im.width() as usize, im.height() as usize],
                            im.as_raw(),
                        ),
                        egui::TextureOptions::LINEAR,
                    )
                });
                if p.dark {
                    painter.rect_filled(art.expand(6.), 10., Color32::from_rgb(230, 236, 245));
                }
                painter.image(
                    image.id(),
                    art,
                    Rect::from_min_max(pos2(0.03, 0.04), pos2(1., 1.)),
                    Color32::WHITE,
                );
            }
            painter.rect_stroke(rect, 12., Stroke::new(1.0_f32, p.border));

            ui.add_space(14.);
            ui.allocate_ui_with_layout(
                vec2(width, 36.),
                Layout::left_to_right(Align::Center),
                |ui| {
                    let link = if self.guide_page == 0 {
                        "action.learnMore"
                    } else {
                        "action.previous"
                    };
                    if secondary_button(ui, p, self.t(link), vec2(96., 34.))
                        .on_hover_cursor(egui::CursorIcon::PointingHand)
                        .clicked()
                    {
                        if self.guide_page == 0 {
                            self.guide_page = 1;
                        } else {
                            self.guide_page -= 1;
                        }
                    }
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        let text = self.t(if self.guide_page == 2 {
                            "task.createSyncTask"
                        } else {
                            "action.next"
                        });
                        if primary_button(ui, p, text, vec2(width.min(160.), 34.))
                            .on_hover_cursor(egui::CursorIcon::PointingHand)
                            .clicked()
                        {
                            if self.guide_page < 2 {
                                self.guide_page += 1;
                            } else {
                                self.create_flow();
                            }
                        }
                    });
                },
            );
        });
    }

    fn tasks_page(&mut self, ui: &mut Ui, p: &Palette, compact: bool) {
        let active_count = self
            .st
            .tasks
            .iter()
            .filter(|t| matches!(t.status, Status::Syncing | Status::Connecting | Status::Completed | Status::Monitoring | Status::Checking))
            .count();
        let subtitle = if self.st.tasks.is_empty() {
            self.t("app.tagline")
        } else {
            i18n::tf(
                self.lang,
                "ui.tasksSummary",
                &[
                    ("active", &active_count.to_string()),
                    ("total", &self.st.tasks.len().to_string()),
                ],
            )
        };
        let mut start_create = false;
        page_header(ui, p, &self.t("nav.syncTasks"), Some(&subtitle), |ui| {
            if compact {
                if primary_button(
                    ui,
                    p,
                    format!("＋ {}", self.t("task.createSyncTask")),
                    vec2(0., 30.),
                )
                .clicked()
                {
                    start_create = true;
                }
                if self.manager.active() {
                    traffic_rates(ui, p, self.lang, false);
                }
            }
        });
        if start_create {
            self.create_flow();
        }

        if self.st.tasks.is_empty() {
            ui.add_space(40.);
            Frame::none()
                .fill(p.card)
                .stroke(Stroke::new(1.0_f32, p.border))
                .rounding(12.)
                .inner_margin(Margin::symmetric(24., 36.))
                .show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    ui.vertical_centered(|ui| {
                        ui.spacing_mut().item_spacing.y = 12.;
                        ui.label(
                            RichText::new(self.t("sync.noTasks"))
                                .size(15.0)
                                .strong()
                                .color(p.text),
                        );
                        ui.label(
                            RichText::new(self.t("app.tagline"))
                                .size(12.5)
                                .color(p.text_dim),
                        );
                        if primary_button(ui, p, self.t("task.createSyncTask"), vec2(150., 36.))
                            .clicked()
                        {
                            self.create_flow();
                        }
                    });
                });
            return;
        }

        let mut devices = std::collections::BTreeMap::<u32, Vec<u32>>::new();
        for task in &self.st.tasks {
            devices.entry(task.nas_id).or_default().push(task.id);
        }
        for (nas_id, ids) in devices {
            self.device_heading(ui, nas_id, p);
            ui.add_space(6.);
            for id in ids {
                ui.push_id(id, |ui| self.task_card(ui, id));
                ui.add_space(10.);
            }
            ui.add_space(6.);
        }
    }

    fn device_heading(&mut self, ui: &mut Ui, id: u32, p: &Palette) {
        let used = self.st.tasks.iter().any(|t| t.nas_id == id);
        let account = self.accounts.iter().find(|account| account.id == id);
        let (name, address, conn, healthy) = if let Some(account) = account {
            let kind = match account.form.conn_type {
                crate::proto::addr::ConnType::Lan => "connection.lan",
                crate::proto::addr::ConnType::Proxy => "connection.relay",
                crate::proto::addr::ConnType::P2P => "connection.p2p",
            };
            (
                account.form.username.clone(),
                account.target.authority(),
                self.t(kind),
                true,
            )
        } else {
            (
                format!("NAS #{id}"),
                String::new(),
                self.t("sync.status.accountError"),
                false,
            )
        };
        ui.horizontal_wrapped(|ui| {
            ui.spacing_mut().item_spacing.x = 8.;
            let (av, _) = ui.allocate_exact_size(vec2(24., 24.), Sense::hover());
            super::paint_account_avatar(
                ui.painter(), av.center(), &name, 11.5, if healthy { p.avatar_bg } else { p.danger },
            );
            ui.label(RichText::new(name).size(14.0).strong().color(p.text));
            if healthy {
                pill(ui, &conn, p.accent_text, p.accent_soft);
            } else {
                pill(ui, &conn, p.danger, p.danger_soft);
            }
            if !address.is_empty() {
                ui.label(
                    RichText::new(address)
                        .monospace()
                        .size(12.)
                        .color(p.text_dim),
                );
                if ghost_icon_button(
                    ui,
                    p,
                    !self.shutting_down,
                    IconGlyph::Edit,
                    &self.t("account.updateConnectionAndCredentials"),
                    24.,
                ) {
                    self.begin_connection_update(id);
                }
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if self.removing_account == Some(id) {
                    if crate::theme::danger_button(
                        ui,
                        p,
                        self.t("action.delete"),
                        true,
                        vec2(0., 26.),
                    )
                    .on_hover_text(self.t("account.removeConfirm"))
                    .clicked()
                    {
                        self.remove_account(id);
                    }
                    if secondary_button(ui, p, self.t("common.cancel"), vec2(0., 26.)).clicked() {
                        self.removing_account = None;
                    }
                } else if !used
                    && secondary_button(ui, p, self.t("account.remove"), vec2(0., 26.)).clicked()
                {
                    self.removing_account = Some(id);
                }
            });
        });
    }

    pub(super) fn remove_account(&mut self, id: u32) {
        self.removing_account = None;
        if self.st.tasks.iter().any(|t| t.nas_id == id) {
            self.toast(self.t("account.inUse"));
            return;
        }
        let removed_is_current = self
            .accounts
            .iter()
            .find(|a| a.id == id)
            .is_some_and(|a| a.has_address(&self.form));
        let accounts: Vec<_> = self.accounts.iter().filter(|a| a.id != id).cloned().collect();
        let next_form = if accounts.is_empty() {
            session::ConnectForm::default()
        } else if removed_is_current {
            accounts[0].form.clone()
        } else {
            self.form.clone()
        };
        if let Err(error) = session::save_settings(&next_form, self.lang, &accounts) {
            self.toast(
                i18n::t(self.lang, "account.deleteFailed")
                    .replace("{error}", &error.to_string()),
            );
            return;
        }
        self.form = next_form;
        self.accounts = accounts;
        self.account_auth.remove(&id);
        if self.wizard.account == Some(id) {
            self.select_wizard_account(self.accounts.first().map(|a| a.id));
        }
        if self.accounts.is_empty() {
            self.session.lock().unwrap().target = None;
            self.st.connected = false;
        } else if removed_is_current {
            self.session.lock().unwrap().target = Some(self.accounts[0].target.clone());
        }
        if self.st.tasks.is_empty() {
            self.st.connected = false;
        }
        self.toast(self.t("account.removed"));
    }

    pub(super) fn show_task_logs(&mut self,id:u32) {
        self.tab=Tab::Logs;
        self.log_filter_task=Some(super::log_archive::TaskFilter::Id(id));
        self.log_filter.clear();self.log_filter_event=None;self.log_filter_status=None;self.log_filter_days=None;self.log_page=0;
    }
    pub(super) fn task_card(&mut self, ui: &mut Ui, id: u32) {
        let Some((t, count, local, cloud)) = self.st.tasks.iter().find(|task| task.id == id).map(
            |task| {
                (
                    super::task_summary(task),
                    task.local.len(),
                    task.downloaded_count(),
                    task.placeholder_count(),
                )
            },
        ) else {
            return;
        };
        let p = self.palette(ui.ctx());
        let expanded = self.selected == Some(id);
        let displayed = self.manager.display_status(id, t.status);
        let action = self.task_action(&t);
        let mut run = false;
        let mut menu = None;
        let mut open_folder = false;
        let mut toggle_detail = false;
        let card_border = if expanded { p.accent_text } else { p.border };
        Frame::none()
            .fill(p.card)
            .stroke(Stroke::new(1.0_f32, card_border))
            .rounding(10.)
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 0.;
                let mut action_rect = Rect::NOTHING;
                let mut menu_rect = Rect::NOTHING;
                let mut name_hovered = false;
                let header = ui.scope_builder(
                    egui::UiBuilder::new()
                        .id_salt(("task-header", id))
                        .sense(Sense::click()),
                    |ui| {
                        let bg_idx = ui.painter().add(egui::Shape::Noop);
                        let inner = Frame::none()
                            .inner_margin(Margin::symmetric(14., 12.))
                            .show(ui, |ui| {
                                ui.horizontal(|ui| {
                                    let (icon, _) =
                                        ui.allocate_exact_size(vec2(34., 34.), Sense::hover());
                                    ui.painter().rect_filled(icon.shrink(2.), 6., p.accent_soft);
                                    ui.painter().rect_filled(
                                        Rect::from_min_size(icon.min + vec2(7., 11.), vec2(21., 16.)),
                                        3.,
                                        p.accent,
                                    );
                                    ui.painter().rect_filled(
                                        Rect::from_min_size(icon.min + vec2(7., 7.), vec2(11., 6.)),
                                        2.,
                                        p.accent,
                                    );
                                    ui.painter().circle_filled(
                                        icon.right_bottom() - vec2(3., 3.),
                                        6.,
                                        p.panel,
                                    );
                                    ui.painter().circle_filled(
                                        icon.right_bottom() - vec2(3., 3.),
                                        4.3,
                                        displayed.color(&p),
                                    );
                                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                        ui.spacing_mut().item_spacing.x = 6.;
                                        let menu_resp = icon_menu_button(
                                            ui,
                                            &p,
                                            ui.id().with(("task-menu", id)),
                                            |ui| {
                                                ui.spacing_mut().button_padding = vec2(12., 6.);
                                                ui.spacing_mut().interact_size = vec2(36., 28.);
                                                for (key, value) in [
                                                    ("task.settings", 0),
                                                    ("nav.syncLogs", 1),
                                                    ("action.delete", 2),
                                                ] {
                                                    let label = RichText::new(self.t(key)).color(
                                                        if value == 2 {
                                                            p.danger
                                                        } else {
                                                            p.text
                                                        },
                                                    );
                                                    if ui
                                                        .add_enabled(
                                                            value <= 1 || !self.task_busy(id),
                                                            Button::new(label).frame(false),
                                                        )
                                                        .clicked()
                                                    {
                                                        menu = Some(value);
                                                        ui.close_menu();
                                                    }
                                                }
                                                ui.separator();
                                                let detail_key = if expanded {
                                                    "action.hideDetails"
                                                } else {
                                                    "action.viewDetails"
                                                };
                                                for (key, value) in [
                                                    ("task.recheck", 3),
                                                    (detail_key, 4),
                                                    ("task.openLocalFolder", 5),
                                                ] {
                                                    let enabled = value != 3
                                                        || t.wants_running()
                                                            && !self.task_busy(id)
                                                            && self.manager.contains(id);
                                                    if ui
                                                        .add_enabled(
                                                            enabled,
                                                            Button::new(self.t(key)).frame(false),
                                                        )
                                                        .clicked()
                                                    {
                                                        menu = Some(value);
                                                        ui.close_menu();
                                                    }
                                                }
                                            },
                                        );
                                        menu_rect = menu_resp.rect;
                                        let (clicked, rect) = icon_action_button_rect(
                                            ui,
                                            &p,
                                            action.enabled(),
                                            match action {
                                                super::task_control::TaskAction::Pause => {
                                                    IconGlyph::Pause
                                                }
                                                super::task_control::TaskAction::Retry => {
                                                    IconGlyph::Retry
                                                }
                                                super::task_control::TaskAction::Repair => {
                                                    IconGlyph::Settings
                                                }
                                                super::task_control::TaskAction::Busy(_) => {
                                                    IconGlyph::Working
                                                }
                                                _ => IconGlyph::Play,
                                            },
                                            &self.t(action.key()),
                                        );
                                        run = clicked;
                                        action_rect = rect;
                                        let width = ui.available_width().max(30.);
                                        ui.allocate_ui_with_layout(
                                            vec2(width, 38.),
                                            Layout::top_down(Align::Min),
                                            |ui| {
                                                ui.set_max_width(width);
                                                ui.spacing_mut().item_spacing.y = 3.;
                                                let name_resp = ui
                                                    .add(
                                                        egui::Label::new(
                                                            RichText::new(&t.name)
                                                                .size(14.)
                                                                .strong()
                                                                .color(p.text),
                                                        )
                                                        .truncate(),
                                                    )
                                                    .on_hover_text(&t.name);
                                                name_hovered = name_resp.hovered();
                                                ui.label(
                                                    RichText::new(self.t(displayed.label_key()))
                                                        .size(12.)
                                                        .color(displayed.color(&p)),
                                                );
                                            },
                                        );
                                    });
                                });
                            });
                        (bg_idx, inner.response.rect)
                    },
                );
                let (bg_idx, header_rect) = header.inner;
                let pointer_pos =
                    ui.input(|i| i.pointer.hover_pos().or_else(|| i.pointer.interact_pos()));
                let over_buttons = pointer_pos
                    .is_some_and(|pos| action_rect.contains(pos) || menu_rect.contains(pos));
                let header_hovered = !over_buttons && header.response.hovered();
                let header_fill = if header_hovered {
                    p.surface_hover
                } else {
                    p.panel
                };
                ui.painter().set(
                    bg_idx,
                    egui::epaint::RectShape::filled(
                        header_rect,
                        Rounding {
                            nw: 9.,
                            ne: 9.,
                            sw: 0.,
                            se: 0.,
                        },
                        header_fill,
                    ),
                );
                if !over_buttons {
                    let tip = self.t(if expanded {
                        "ui.doubleClickCollapse"
                    } else {
                        "ui.doubleClickExpand"
                    });
                    let mut resp = header.response;
                    if !name_hovered {
                        resp = resp.on_hover_text(tip);
                    }
                    if resp.double_clicked() {
                        toggle_detail = true;
                    }
                }
                draw_divider(ui, &p);
                Frame::none()
                    .inner_margin(Margin::symmetric(14., 10.))
                    .show(ui, |ui| {
                        let mode = format!(
                            "{}{}",
                            self.t(t.mode.label_key()),
                            if t.open_cloud {
                                format!(" · {}", self.t("task.typedetails"))
                            } else {
                                String::new()
                            }
                        );
                        let pc = super::folders::pc_folder_label(self.lang, &t.pc_path);
                        let nas = super::folders::nas_folder_label(self.lang, &t.nas_path);
                        let fields = [
                            ("task.path.pc", pc.as_str(), t.pc_path.as_str()),
                            ("task.path.nas", nas.as_str(), t.nas_path.as_str()),
                            ("settings.ruleSettings", mode.as_str(), mode.as_str()),
                        ];
                        let mut show = |ui: &mut Ui, (key, value, full): (&str, &str, &str), compact: bool| {
                            let is_pc = key == "task.path.pc";
                            let mut draw_value = |ui: &mut Ui| {
                                let label_text =
                                    super::folders::fit_path(ui, value, 12.5, ui.available_width());
                                let rich = RichText::new(label_text)
                                    .size(12.5)
                                    .color(if is_pc { p.accent_text } else { p.text });
                                let mut response = ui.add(
                                    egui::Label::new(rich)
                                        .truncate()
                                        .sense(Sense::click()),
                                );
                                if is_pc {
                                    response =
                                        response.on_hover_cursor(egui::CursorIcon::PointingHand);
                                    if response.hovered() {
                                        let rect = response.rect;
                                        ui.painter().hline(
                                            rect.x_range(),
                                            rect.bottom() - 1.0,
                                            Stroke::new(1.0_f32, p.accent_text),
                                        );
                                    }
                                    if response.clicked() {
                                        open_folder = true;
                                    }
                                }
                                response.on_hover_text(full).context_menu(|ui| {
                                    if ui.button(self.t("files.copyPath")).clicked() {
                                        ui.output_mut(|o| o.copied_text = full.into());
                                        ui.close_menu();
                                    }
                                });
                            };
                            if compact {
                                ui.horizontal(|ui| {
                                    ui.allocate_ui_with_layout(
                                        vec2(112., 20.),
                                        Layout::left_to_right(Align::Center),
                                        |ui| {
                                            ui.label(
                                                RichText::new(self.t(key))
                                                    .size(11.)
                                                    .color(p.text_dim),
                                            );
                                        },
                                    );
                                    draw_value(ui);
                                });
                                return;
                            }
                            ui.label(RichText::new(self.t(key)).size(11.).color(p.text_dim));
                            draw_value(ui);
                        };
                        let width = ui.available_width();
                        if width < 480. {
                            for field in fields {
                                show(ui, field, true);
                                ui.add_space(4.);
                            }
                        } else {
                            ui.horizontal(|ui| {
                                ui.spacing_mut().item_spacing.x = 16.;
                                let width = width - 32.;
                                for (field, fraction) in fields.into_iter().zip([0.4, 0.4, 0.2]) {
                                    ui.allocate_ui_with_layout(
                                        vec2(width * fraction, 34.),
                                        Layout::top_down(Align::Min),
                                        |ui| {
                                            ui.set_width(width * fraction);
                                            show(ui, field, false);
                                        },
                                    );
                                }
                            });
                        }
                        self.draw_task_activity(ui, &t, &p);
                        ui.add_space(6.);
                        ui.horizontal_wrapped(|ui| {
                            ui.spacing_mut().item_spacing.x = 10.;
                            if secondary_button(ui, &p, self.t("files.view"), vec2(0., 28.))
                                .on_hover_cursor(egui::CursorIcon::PointingHand)
                                .clicked()
                            {
                                self.open_task_files(id);
                            }
                            ui.label(
                                RichText::new({
                                    let known = super::files::known_files_key(&t);
                                    if known == "files.pending" {
                                        self.t(known)
                                    } else {
                                        i18n::tf(
                                            self.lang,
                                            known,
                                            &[
                                                ("total", &count.to_string()),
                                                ("local", &local.to_string()),
                                                ("cloud", &cloud.to_string()),
                                            ],
                                        )
                                    }
                                })
                                .size(11.5)
                                .color(p.text_dim),
                            );
                        });
                        if self.confirming_delete == Some(id) && !expanded {
                            ui.add_space(6.);
                            self.draw_task_delete_banner(ui, &t, &p);
                        }
                    });
                if expanded {
                    draw_divider(ui, &p);
                    Frame::none()
                        .inner_margin(Margin::symmetric(14., 12.))
                        .show(ui, |ui| {
                            ui.spacing_mut().item_spacing.y = 8.;
                            self.task_detail(ui, &t, &p);
                        });
                }
            });
        if run {
            self.activate_task(id);
        }
        if open_folder {
            if let Err(error) = super::files::open_local(&t.pc_path, None) {
                self.toast(error);
            }
        }
        if toggle_detail {
            self.confirming_delete = None;
            self.selected = if self.selected == Some(id) {
                None
            } else {
                Some(id)
            };
        }
        match menu {
            Some(0) => self.begin_edit(id),
            Some(1) => self.show_task_logs(id),
            Some(2) => self.confirming_delete = Some(id),
            Some(3) => self.recheck_task(id),
            Some(4) => {
                self.confirming_delete = None;
                self.selected = if self.selected == Some(id) {
                    None
                } else {
                    Some(id)
                };
            }
            Some(5) => {
                if let Err(error) = super::files::open_local(&t.pc_path, None) {
                    self.toast(error);
                }
            }
            _ => {}
        }
    }

}

#[derive(Clone, Copy)]
enum IconGlyph {
    Play,
    Pause,
    Retry,
    Settings,
    Edit,
    Working,
}

fn paint_glyph(ui: &Ui, pen: &egui::Painter, c: egui::Pos2, glyph: IconGlyph, fg: Color32) {
    match glyph {
        IconGlyph::Play => {
            let tri = vec![
                pos2(c.x - 3.5, c.y - 5.2),
                pos2(c.x - 3.5, c.y + 5.2),
                pos2(c.x + 5.2, c.y),
            ];
            pen.add(egui::Shape::convex_polygon(tri, fg, Stroke::NONE));
        }
        IconGlyph::Pause => {
            pen.rect_filled(
                Rect::from_center_size(pos2(c.x - 3.0, c.y), vec2(2.6, 10.0)),
                1.0,
                fg,
            );
            pen.rect_filled(
                Rect::from_center_size(pos2(c.x + 3.0, c.y), vec2(2.6, 10.0)),
                1.0,
                fg,
            );
        }
        IconGlyph::Retry => {
            let line = Stroke::new(1.5_f32, fg);
            let points: Vec<_> = (0..20)
                .map(|i| c + egui::Vec2::angled(0.5 + i as f32 * 5.1 / 19.) * 5.3)
                .collect();
            pen.add(egui::Shape::line(points, line));
            pen.line_segment([c + vec2(4., -4.5), c + vec2(4., -0.8)], line);
            pen.line_segment([c + vec2(4., -0.8), c + vec2(0.8, -2.)], line);
        }
        IconGlyph::Settings => {
            let line = Stroke::new(1.5_f32, fg);
            pen.circle_stroke(c, 4., line);
            pen.circle_stroke(c, 1.5, line);
            for i in 0..8 {
                let dir = egui::Vec2::angled(i as f32 * std::f32::consts::FRAC_PI_4);
                pen.line_segment([c + dir * 4., c + dir * 6.], line);
            }
        }
        IconGlyph::Edit => {
            let s = Stroke::new(1.4_f32, fg);
            pen.line_segment([c + vec2(-4.5, 4.5), c + vec2(-3.5, 1.)], s);
            pen.line_segment([c + vec2(-3.5, 1.), c + vec2(2.5, -5.)], s);
            pen.line_segment([c + vec2(2.5, -5.), c + vec2(5., -2.5)], s);
            pen.line_segment([c + vec2(5., -2.5), c + vec2(-1., 3.5)], s);
            pen.line_segment([c + vec2(-1., 3.5), c + vec2(-4.5, 4.5)], s);
            pen.line_segment([c + vec2(-4.5, 6.2), c + vec2(5.2, 6.2)], s);
        }
        IconGlyph::Working => {
            let angle = ui.input(|input| input.time) as f32 * 3.;
            let points: Vec<_> = (0..20)
                .map(|i| c + egui::Vec2::angled(angle + i as f32 * 4.5 / 19.) * 5.)
                .collect();
            pen.add(egui::Shape::line(points, Stroke::new(1.5_f32, fg)));
        }
    }
}

fn icon_menu_button(
    ui: &mut Ui,
    p: &Palette,
    bar_id: egui::Id,
    add_contents: impl FnOnce(&mut Ui),
) -> egui::Response {
    let mut bar_state = egui::menu::BarState::load(ui.ctx(), bar_id);
    let (rect, response) = ui.allocate_exact_size(vec2(30., 30.), Sense::click());
    let is_open = bar_state.as_ref().is_some_and(|root| root.id == response.id);
    let active = is_open || response.hovered() || response.has_focus();
    let fill = if active { p.surface_hover } else { p.card };
    let border = if active { p.accent_text } else { p.border };
    let fg = if active { p.accent_text } else { p.text_secondary };
    let pen = ui.painter();
    pen.rect(rect, Rounding::same(7.), fill, Stroke::new(1.0_f32, border));
    pen.text(
        rect.center(),
        Align2::CENTER_CENTER,
        "⋯",
        FontId::proportional(14.),
        fg,
    );
    response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, true, "⋯"));
    let response = response.on_hover_cursor(egui::CursorIcon::PointingHand);
    bar_state.bar_menu(&response, add_contents);
    bar_state.store(ui.ctx(), bar_id);
    response
}

fn icon_action_button_rect(
    ui: &mut Ui,
    p: &Palette,
    enabled: bool,
    glyph: IconGlyph,
    tooltip: &str,
) -> (bool, Rect) {
    let sense = if enabled {
        Sense::click()
    } else {
        Sense::hover()
    };
    let (rect, response) = ui.allocate_exact_size(vec2(30., 30.), sense);
    let hovered = enabled && (response.hovered() || response.has_focus());
    let fill = if hovered { p.surface_hover } else { p.card };
    let border = if hovered { p.accent_text } else { p.border };
    let fg = if !enabled {
        p.disabled_text
    } else if hovered {
        p.accent_text
    } else {
        p.text_secondary
    };
    let pen = ui.painter();
    pen.rect(rect, Rounding::same(7.), fill, Stroke::new(1.0_f32, border));
    paint_glyph(ui, pen, rect.center(), glyph, fg);
    let response = if enabled {
        response.on_hover_cursor(egui::CursorIcon::PointingHand)
    } else {
        response
    };
    response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, enabled, tooltip));
    (response.on_hover_text(tooltip).clicked(), rect)
}

fn ghost_icon_button(
    ui: &mut Ui,
    p: &Palette,
    enabled: bool,
    glyph: IconGlyph,
    tooltip: &str,
    size: f32,
) -> bool {
    let sense = if enabled {
        Sense::click()
    } else {
        Sense::hover()
    };
    let (rect, response) = ui.allocate_exact_size(vec2(size, size), sense);
    let hovered = enabled && (response.hovered() || response.has_focus());
    let fg = if !enabled {
        p.disabled_text
    } else if hovered {
        p.accent_text
    } else {
        p.text_dim
    };
    let pen = ui.painter();
    if hovered {
        pen.rect(
            rect,
            Rounding::same(6.),
            p.surface_hover,
            Stroke::new(1.0_f32, p.border),
        );
    }
    paint_glyph(ui, pen, rect.center(), glyph, fg);
    let response = if enabled {
        response.on_hover_cursor(egui::CursorIcon::PointingHand)
    } else {
        response
    };
    response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, enabled, tooltip));
    response.on_hover_text(tooltip).clicked()
}

fn nav_button(
    ui: &mut Ui,
    p: &Palette,
    text: &str,
    active: bool,
    tab: Option<Tab>,
) -> egui::Response {
    let color = if active { p.on_accent } else { p.text };
    let Some(tab) = tab else {
        return ui
            .add(
                Button::new(RichText::new(text).size(13.0).color(color))
                    .fill(if active { p.accent } else { p.sidebar })
                    .stroke(Stroke::NONE)
                    .rounding(7.)
                    .min_size(vec2(0., 28.)),
            )
            .on_hover_cursor(egui::CursorIcon::PointingHand);
    };
    let width = ui.available_width();
    let (r, response) = ui.allocate_exact_size(vec2(width, 36.), Sense::click());
    let pen = ui.painter();
    if active {
        pen.rect_filled(r, Rounding::same(8.), p.accent);
    } else if response.hovered() || response.has_focus() {
        pen.rect_filled(r, Rounding::same(8.), p.surface_hover);
    }
    let c = r.left_center() + vec2(18., 0.);
    let icon_color = if active { p.on_accent } else { p.accent_text };
    let line = Stroke::new(1.45_f32, icon_color);
    match tab {
        Tab::Tasks => {
            pen.circle_stroke(c, 6.8, line);
            pen.line_segment([c + vec2(-3.0, 0.), c + vec2(3.0, 0.)], line);
            pen.line_segment([c + vec2(0.5, -2.6), c + vec2(3.0, 0.)], line);
            pen.line_segment([c + vec2(0.5, 2.6), c + vec2(3.0, 0.)], line);
        }
        Tab::Logs => {
            pen.rect_stroke(Rect::from_center_size(c, vec2(11., 13.5)), 2.2, line);
            for y in [-2.4, 1.4] {
                pen.line_segment([c + vec2(-3.0, y), c + vec2(3.0, y)], line);
            }
        }
        Tab::Settings => {
            pen.circle_stroke(c, 4.8, line);
            pen.circle_stroke(c, 1.8, line);
            for i in 0..8 {
                let dir = egui::Vec2::angled(i as f32 * std::f32::consts::FRAC_PI_4);
                pen.line_segment([c + dir * 4.8, c + dir * 7.0], line);
            }
        }
    }
    pen.text(
        c + vec2(16., 0.),
        Align2::LEFT_CENTER,
        text,
        FontId::proportional(13.5),
        color,
    );
    response.widget_info(|| {
        egui::WidgetInfo::selected(egui::WidgetType::SelectableLabel, true, active, text)
    });
    response.on_hover_cursor(egui::CursorIcon::PointingHand)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn task_ui_delete_confirmation_keeps_the_next_task_visible() {
        in_isolated_experimental_settings("task_ui_delete_confirmation_keeps_the_next_task_visible", || {
            let mut view = ExperimentalSettings::new();
            view.app.tab = Tab::Tasks;
            view.app.restore_tasks = false;
            view.app.st.tasks = [1, 2].into_iter().map(|id| serde_json::from_value(serde_json::json!({
                "id": id, "nas_id": 1, "name": format!("visible task {id}"), "mode": "TwoWay",
                "nas_path": format!("/vol1/1/{id}"), "pc_path": format!("/tmp/task-ui-{id}"),
                "status": "Paused", "run_intent": "paused", "open_cloud": false, "is_init_sync": true,
                "filter": crate::model::Filter::default(), "local": [], "remote": []
            })).unwrap()).collect();
            view.app.confirming_delete = Some(1);
            view.frame(vec![]);
            view.frame(vec![]);
            let position = view.text("visible task 2").expect("next task should remain visible");
            assert!(position.y < 600., "delete confirmation consumed the available page height");
        });
    }
    #[test]
    fn task_ui_menu_opens_settings_and_filters_logs_for_its_task() {
        in_isolated_experimental_settings("task_ui_menu_opens_settings_and_filters_logs_for_its_task", || {
            let mut view=ExperimentalSettings::new();
            view.app.tab=Tab::Tasks;
            view.app.restore_tasks=false;
            view.app.st.tasks=vec![crate::model::Task {
                id:93,nas_id:1,name:"menu fixture".into(),mode:crate::model::Mode::TwoWay,
                pc_path:"/tmp/menu-fixture".into(),nas_path:"/vol1/1/menu".into(),status:Status::Paused,
                run_intent:Some(crate::model::RunIntent::Paused),open_cloud:false,preserve_remote_originals:false,
                conflict_preference:Default::default(),cache_limit_mib:0,is_init_sync:true,
                filter:Default::default(),local:vec![],remote:vec![],
            }];
            view.frame(vec![]);
            view.click("⋯");
            view.click(&view.app.t("task.settings"));
            assert_eq!(view.app.editing,Some(93));
            view.click(&view.app.t("common.cancel"));
            assert!(view.app.editing.is_none(),"unchanged settings should close without a discard prompt");
            view.frame(vec![]);
            view.click("⋯");
            let label=view.app.t("nav.syncLogs");
            let point=view.output.shapes.iter().rev().find_map(|shape|match &shape.shape {
                egui::Shape::Text(text) if text.galley.text()==label=>Some(text.visual_bounding_rect().center()),_=>None,
            }).unwrap();
            view.click_at(point);
            assert!(view.app.tab==Tab::Logs);
            assert_eq!(view.app.log_filter_task,Some(super::super::log_archive::TaskFilter::Id(93)));
        });
    }
    #[test]
    fn task_ui_file_button_is_available_without_expanding_task() {
        in_isolated_experimental_settings("task_ui_file_button_is_available_without_expanding_task", || {
            let mut view = ExperimentalSettings::new();
            view.app.tab = Tab::Tasks;
            view.app.restore_tasks = false;
            view.app.st.tasks = vec![crate::model::Task {
                id: 91, nas_id: 1, name: "file window fixture".into(),
                mode: crate::model::Mode::TwoWay, pc_path: "/tmp/file-window-fixture".into(),
                nas_path: "/vol1/1/fixture".into(), status: Status::Paused,
                run_intent: Some(crate::model::RunIntent::Paused), open_cloud: false,
                preserve_remote_originals: false, conflict_preference: Default::default(),
                cache_limit_mib: 0, is_init_sync: true, filter: Default::default(),
                local: vec![crate::model::LocalFile { path: "nested/known.txt".into(), size: 9, placeholder: false }],
                remote: vec![],
            }];
            view.frame(Vec::new());
            assert!(view.app.selected.is_none());
            view.wait_for("View files");
            assert!(view.text("nested/known.txt").is_none(), "files should open separately from the card");
        });
    }

    #[test]
    fn task_ui_running_settings_can_be_viewed_without_resuming_or_pausing() {
        in_isolated_experimental_settings("task_ui_running_settings_can_be_viewed_without_resuming_or_pausing", || {
            let mut app = App::new(None);
            app.restore_tasks = false;
            let task = crate::model::Task {
                id: 92, nas_id: 1, name: "running settings".into(), mode: crate::model::Mode::TwoWay,
                pc_path: "/tmp/running-settings".into(), nas_path: "/vol1/1/settings".into(),
                status: Status::Monitoring, run_intent: Some(crate::model::RunIntent::Running),
                open_cloud: false, preserve_remote_originals: false, conflict_preference: Default::default(),
                cache_limit_mib: 42, is_init_sync: true, filter: Default::default(), local: vec![], remote: vec![],
            };
            app.st.tasks = vec![task];
            app.begin_edit(92);
            assert_eq!(app.editing, Some(92), "running settings must remain viewable");
            assert!(app.st.tasks[0].wants_running());
            assert!(!app.task_editable(&app.st.tasks[0]));
            assert_eq!(app.draft.name, "running settings");
        });
    }

    #[test]
    fn guide_backdrop_clears_page_number_and_wrapped_copy() {
        for width in [360_f32, 392., 400., 430., 520., 580.] {
            let panel = Rect::from_min_size(pos2(14., 138.), vec2(width, (width * 0.44).max(204.)));
            let counter_right = panel.left() + 112.;
            for copy_bottom in [panel.top() + 82., panel.top() + 118.] {
                let art = guide_illustration(panel, counter_right, copy_bottom);
                let backdrop = art.expand(6.);
                assert!(panel.contains_rect(backdrop));
                assert!(backdrop.left() >= counter_right + 11.);
                assert!(backdrop.top() >= copy_bottom + 7.);
                assert!(art.width() > 150.);
            }
        }
    }

    use crate::model::Task;
    use crate::proto::addr::{parse_target, ConnType, Target};
    use crate::session::{self, ConnectForm, LoginOutcome};
    use crate::ui::wizard::Step;

    #[test]
    fn multi_account_same_nas_keeps_tasks_when_one_account_is_renamed_or_removed() {
        const CHILD: &str = "FNSYNC_TEST_MULTI_ACCOUNT_SAME_NAS";
        if std::env::var_os(CHILD).is_none() {
            let dir = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "ui::home::tests::multi_account_same_nas_keeps_tasks_when_one_account_is_renamed_or_removed"])
                .env("XDG_CONFIG_HOME", dir.path()).env(CHILD, "1").status().unwrap();
            assert!(status.success());
            return;
        }
        let mut app = App::new(None);
        let target = Target { host: "192.0.2.10".into(), port: 5667, https: true };
        let first = ConnectForm { address: target.authority(), username: "first".into(),
            uid: "17".into(), server_machine_id: "same-nas".into(), token: "first-access".into(),
            secret: crate::proto::fnos_ws::b64_encode(&[7;16]), port: 5667, https: true, ..Default::default() };
        let mut second = first.clone();
        second.username = "second".into(); second.uid = "18".into(); second.token = "second-access".into();
        let first_id = app.remember_login(&first, &target).unwrap();
        let second_id = app.remember_login(&second, &target).unwrap();
        assert_ne!(first_id, second_id);
        app.st.tasks.push(Task { id: 7, nas_id: first_id, name: "paused-first".into(),
            mode: crate::model::Mode::TwoWay, nas_path: "/vol1/17/photos".into(), pc_path: "/fixture/photos".into(),
            status: Status::Paused, run_intent: Some(crate::model::RunIntent::Paused), open_cloud: false, preserve_remote_originals: true,
            conflict_preference: Default::default(), cache_limit_mib: 0, is_init_sync: false,
            filter: Default::default(), remote: vec![], local: vec![] });
        app.save_tasks();
        let alias_target = Target { host: "nas.example".into(), port: 443, https: true };
        let mut alias = first.clone(); alias.username = "renamed-first".into(); alias.address = "nas.example".into();
        alias.port = 443;
        assert_eq!(app.remember_login(&alias, &alias_target).unwrap(), first_id);
        assert_eq!(app.accounts.len(), 2);
        app.form = second.clone();
        app.select_wizard_account(Some(first_id));
        app.draft.nas_path = "/vol1/17/photos".into();
        app.remove_account(first_id);
        assert_eq!(app.wizard.account, Some(first_id));
        assert_eq!(app.draft.nas_path, "/vol1/17/photos");
        app.select_wizard_account(Some(second_id));
        app.draft.nas_path = "/vol1/18/private".into();
        app.draft.filter.excluded_dirs.push("secret".into());
        app.remove_account(second_id);
        assert_eq!(app.wizard.account, Some(first_id));
        assert!(app.draft.nas_path.is_empty());
        assert!(app.draft.filter.excluded_dirs.is_empty());
        let reopened = App::new(None);
        assert_eq!(reopened.accounts.len(), 1);
        assert_eq!(reopened.accounts[0].id, first_id);
        assert_eq!(reopened.accounts[0].form.username, "renamed-first");
        assert_eq!(reopened.accounts[0].form.token, "first-access");
        assert_eq!(reopened.st.tasks[0].nas_id, first_id);
        assert_eq!(reopened.st.tasks[0].status, Status::Paused);
        assert_eq!(reopened.st.tasks[0].run_intent, Some(crate::model::RunIntent::Paused));
        assert!(reopened.st.tasks[0].preserve_remote_originals);
    }

    #[test]
    fn connection_edit_heading_opens_original_account_without_changing_tasks() {
        in_isolated_experimental_settings(
            "connection_edit_heading_opens_original_account_without_changing_tasks", || {
            let mut view = ExperimentalSettings::new();
            view.app.tab = Tab::Tasks;
            view.app.restore_tasks = false;
            let target = Target { host: "127.0.0.1".into(), port: 5666, https: false };
            let first = ConnectForm { address: target.authority(), username: "first".into(),
                password: "fixture".into(), uid: "17".into(), server_machine_id: "fixture-nas".into(),
                port: 5666, https: false, ..Default::default() };
            let second = ConnectForm { username: "second".into(), uid: "18".into(), ..first.clone() };
            view.app.accounts = vec![session::Account { id: 11, form: first, target: target.clone() },
                session::Account { id: 12, form: second.clone(), target }];
            view.app.form = second;
            view.app.st.tasks = vec![Task { id: 71, nas_id: 11, name: "kept task".into(),
                mode: crate::model::Mode::TwoWay, pc_path: "/tmp/connection-ui-fixture".into(),
                nas_path: "/vol1/17/docs".into(), status: Status::Paused,
                run_intent: Some(crate::model::RunIntent::Paused), open_cloud: false,
                preserve_remote_originals: true, conflict_preference: Default::default(),
                cache_limit_mib: 256, is_init_sync: false, filter: Default::default(),
                local: vec![], remote: vec![] }];
            session::save_settings(&view.app.form, view.app.lang, &view.app.accounts).unwrap();
            let original = std::fs::read(session::state_path("settings.json")).unwrap();
            let task = serde_json::to_value(&view.app.st.tasks[0]).unwrap();
            for _ in 0..8 { view.frame(Vec::new()); }
            let address = view.output.shapes.iter().find_map(|shape| match &shape.shape {
                egui::Shape::Text(text) if text.galley.text() == "127.0.0.1:5666" =>
                    Some(text.visual_bounding_rect()),
                _ => None,
            }).expect("server address must be visible");
            // 地址与按钮之间 8 px，现有按钮宽 30 px。
            view.click_at(pos2(address.right() + 23.0, address.center().y));
            assert_eq!(view.app.device.updating_account, Some(11));
            let title = view.app.t("account.updateConnectionAndCredentials");
            view.wait_for(&title);
            assert_eq!(view.app.form.username, "second");
            view.press(egui::Key::Escape, egui::Modifiers::NONE);
            assert!(!view.app.device.is_open());
            assert_eq!(std::fs::read(session::state_path("settings.json")).unwrap(), original);
            assert_eq!(serde_json::to_value(&view.app.st.tasks[0]).unwrap(), task);
        });
    }

    #[test]
    fn shutdown_keeps_saved_running_intent_and_last_worker_logs() {
        const CHILD: &str = "FNSYNC_TEST_SHUTDOWN_STATE";
        if std::env::var_os(CHILD).is_none() {
            let dir = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "ui::home::tests::shutdown_keeps_saved_running_intent_and_last_worker_logs"])
                .env("XDG_CONFIG_HOME", dir.path()).env(CHILD, "1").status().unwrap();
            assert!(status.success());
            return;
        }
        let mut app = App::new(None);
        app.begin_shutdown();
        app.shutdown_statuses.insert(7, Status::Monitoring);
        app.st.tasks = vec![Task { id: 7, nas_id: 1, name: "saved".into(),
            mode: crate::model::Mode::TwoWay, nas_path: "/vol1/1/test".into(), pc_path: "/tmp/test".into(),
            status: Status::Paused, run_intent: None, open_cloud: false, preserve_remote_originals: false, conflict_preference: Default::default(),
            cache_limit_mib: 0, is_init_sync: true, filter: Default::default(), remote: vec![], local: vec![] }];
        app.manager.log_sender_for_test().send(crate::model::LogEntry {
            task_id: None,
            at: crate::desktop_settings::now_ms(), task: "saved".into(), file: "edit.txt".into(),
            action: "notice".into(), ok: true, detail: "final cleanup".into(),
        }).unwrap();
        app.background_update();
        app.save_for_shutdown().unwrap();
        let saved = App::new(None);
        assert_eq!(saved.st.tasks[0].status, Status::Monitoring);
        let logs = super::super::log_archive::restore(
            &session::state_path("tasks.json"), saved.log_archive.span().unwrap(),
        ).unwrap();
        assert_eq!(logs.last().unwrap().detail, "final cleanup");
        assert!(!app.manager.active());
        assert!(!app.restore_tasks);
    }

    struct ExperimentalSettings {
        app: App,
        ctx: Context,
        logo: TextureHandle,
        output: egui::FullOutput,
        time: f64,
        screen: egui::Vec2,
    }

    impl ExperimentalSettings {
        fn new() -> Self {
            let mut app = App::new(None);
            app.tab = Tab::Settings;
            app.lang = crate::i18n::Lang::En;
            let ctx = Context::default();
            let logo = ctx.load_texture("test-logo", egui::ColorImage::example(), Default::default());
            let mut view = Self {
                app,
                ctx,
                logo,
                output: Default::default(),
                time: 0.0,
                screen: vec2(1040.0, 1080.0),
            };
            view.frame(Vec::new());
            view
        }

        fn frame(&mut self, events: Vec<egui::Event>) {
            self.time += 0.016;
            let input = egui::RawInput {
                screen_rect: Some(Rect::from_min_size(egui::Pos2::ZERO, self.screen)),
                time: Some(self.time),
                events,
                ..Default::default()
            };
            self.output = self.ctx.run(input, |ctx| self.app.ui(ctx, &self.logo));
        }

        fn text(&self, label: &str) -> Option<egui::Pos2> {
            self.text_rect(label).map(|r| r.center())
        }

        fn text_rect(&self, label: &str) -> Option<Rect> {
            self.output.shapes.iter().find_map(|shape| match &shape.shape {
                egui::Shape::Text(text) if text.galley.text() == label => {
                    Some(text.visual_bounding_rect())
                }
                _ => None,
            })
        }

        fn text_count(&self, label: &str) -> usize {
            self.output
                .shapes
                .iter()
                .filter(|shape| match &shape.shape {
                    egui::Shape::Text(text) => text.galley.text() == label,
                    _ => false,
                })
                .count()
        }

        fn scroll_to(&mut self, label: &str) -> Option<egui::Pos2> {
            self.frame(Vec::new());
            for _ in 0..16 {
                if let Some(point) = self.text(label) {
                    if point.y >= 10.0 && point.y < self.screen.y - 50.0 {
                        return Some(point);
                    }
                }
                let pointer = egui::pos2(self.screen.x * 0.65, self.screen.y * 0.75);
                self.frame(vec![
                    egui::Event::PointerMoved(pointer),
                    egui::Event::MouseWheel {
                        unit: egui::MouseWheelUnit::Point,
                        delta: vec2(0.0, -180.0),
                        modifiers: egui::Modifiers::NONE,
                    },
                ]);
                self.frame(Vec::new());
            }
            self.text(label)
        }

        fn wait_for(&mut self, label: &str) -> egui::Pos2 {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
            loop {
                if let Some(point) = self.text(label) {
                    if point.y >= 0.0 && point.y < self.screen.y - 30.0 {
                        return point;
                    }
                }
                if let Some(point) = self.scroll_to(label) {
                    if point.y >= 0.0 && point.y < self.screen.y - 30.0 {
                        return point;
                    }
                }
                assert!(std::time::Instant::now() < deadline, "missing UI control: {label}");
                std::thread::sleep(std::time::Duration::from_millis(5));
                self.frame(Vec::new());
            }
        }

        fn switch_for(&self, row_title: &str) -> Option<(egui::Pos2, bool)> {
            let title_rect = self.text_rect(row_title)?;
            let light_accent = Palette::light().accent;
            let dark_accent = Palette::dark().accent;
            self.output.shapes.iter().find_map(|shape| match &shape.shape {
                egui::Shape::Rect(rect)
                    if (rect.rect.width() - 34.0).abs() < 0.5
                        && (rect.rect.height() - 18.0).abs() < 0.5
                        && rect.rect.center().y >= title_rect.top() - 12.0
                        && rect.rect.center().y <= title_rect.bottom() + 28.0 =>
                {
                    let on = rect.fill == light_accent || rect.fill == dark_accent;
                    Some((rect.rect.center(), on))
                }
                _ => None,
            })
        }

        fn wait_switch(&mut self, row_title: &str, expected_on: bool) -> egui::Pos2 {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
            let _ = self.scroll_to(row_title);
            loop {
                if let Some((point, on)) = self.switch_for(row_title) {
                    if on == expected_on && point.y >= 0.0 && point.y < self.screen.y - 30.0 {
                        return point;
                    }
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "switch for {row_title:?} did not reach expected state {expected_on}"
                );
                std::thread::sleep(std::time::Duration::from_millis(5));
                self.frame(Vec::new());
            }
        }

        fn click_switch(&mut self, row_title: &str) {
            if row_title == "Group sync folders in file manager" {
                let limit = std::time::Instant::now() + std::time::Duration::from_secs(10);
                while self.app.places_io_pending() && std::time::Instant::now() < limit {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    self.frame(Vec::new());
                }
                self.frame(Vec::new());
            }
            // Wrapped labels and vertically centered controls can enter the
            // viewport at different times. Scroll the actual click target.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
            loop {
                let _ = self.wait_for(row_title);
                let (point, _) = self
                    .switch_for(row_title)
                    .unwrap_or_else(|| panic!("missing toggle switch for row: {row_title}"));
                if point.y >= 0.0 && point.y < self.screen.y - 30.0 {
                    self.click_at(point);
                    break;
                }
                assert!(std::time::Instant::now() < deadline, "switch remains offscreen: {row_title}");
                self.frame(vec![
                    egui::Event::PointerMoved(pos2(self.screen.x * 0.65, self.screen.y * 0.75)),
                    egui::Event::MouseWheel {
                        unit: egui::MouseWheelUnit::Point,
                        delta: vec2(0.0, if point.y < 0.0 { 100.0 } else { -100.0 }),
                        modifiers: egui::Modifiers::NONE,
                    },
                ]);
                self.frame(Vec::new());
            }
        }

        fn click(&mut self, label: &str) {
            if self.app.name_experiment.is_confirming() {
                let point = self.wait_for(label);
                self.click_at(point);
                return;
            }
            let point = self.wait_for(label);
            assert!(
                point.y < self.screen.y - 30.0,
                "control remains offscreen: {label}"
            );
            self.click_at(point);
        }

        fn click_at(&mut self, point: egui::Pos2) {
            self.frame(vec![egui::Event::PointerMoved(point), Self::pointer(point, true)]);
            self.frame(vec![Self::pointer(point, false)]);
        }

        fn double_click_at(&mut self, point: egui::Pos2) {
            self.time += 1.0;
            self.click_at(point);
            self.click_at(point);
        }

        fn pointer(pos: egui::Pos2, pressed: bool) -> egui::Event {
            egui::Event::PointerButton {
                pos,
                pressed,
                button: egui::PointerButton::Primary,
                modifiers: egui::Modifiers::NONE,
            }
        }

        fn key(key: egui::Key, pressed: bool, modifiers: egui::Modifiers) -> egui::Event {
            egui::Event::Key {
                key,
                physical_key: None,
                pressed,
                repeat: false,
                modifiers,
            }
        }

        fn press(&mut self, key: egui::Key, modifiers: egui::Modifiers) {
            self.frame(vec![Self::key(key, true, modifiers), Self::key(key, false, modifiers)]);
        }
    }

    fn in_isolated_experimental_settings(test: &str, exercise: impl FnOnce()) {
        const CHILD: &str = "FNSYNC_TEST_NAME_EXPERIMENT_SETTINGS";
        if std::env::var_os(CHILD).is_some() {
            exercise();
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let name = format!("ui::home::tests::{test}");
        // A real private tree keeps the desktop integration from ever seeing
        // the developer's own config, data or runtime directory.
        for leaf in ["home", "config", "data", "cache", "run"] {
            let path = dir.path().join(leaf);
            std::fs::create_dir(&path).unwrap();
            std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o700))
                .unwrap();
        }
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--nocapture"])
            .env("HOME", dir.path().join("home"))
            .env("XDG_CONFIG_HOME", dir.path().join("config"))
            .env("XDG_DATA_HOME", dir.path().join("data"))
            .env("XDG_CACHE_HOME", dir.path().join("cache"))
            .env("XDG_RUNTIME_DIR", dir.path().join("run"))
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
    }


    #[test]
    fn cache_cleanup_rejects_overlap_before_dispatching_active_release() {
        in_isolated_experimental_settings("cache_cleanup_rejects_overlap_before_dispatching_active_release", || {
            let mut view = ExperimentalSettings::new();
            view.app.start_cache_maintenance();
            view.app.st.tasks = vec![Task {
                id: 7, nas_id: 1, name: "overlap".into(), mode: crate::model::Mode::TwoWay,
                pc_path: session::config_dir().to_string_lossy().into(), nas_path: "/doc".into(),
                status: Status::Monitoring, run_intent: Some(crate::model::RunIntent::Running),
                open_cloud: true, preserve_remote_originals: false, conflict_preference: Default::default(),
                cache_limit_mib: 0, is_init_sync: true, filter: Default::default(), local: vec![], remote: vec![],
            }];
            let (commands, release) = crate::tasks::control_test_support::worker(&mut view.app.manager, crate::task_activity::WorkerPhase::Running, true);
            view.app.start_cache_cleanup(super::super::cache_cleanup::Mode::Manual);
            view.app.finish_cache_cleanup();
            let dispatched = commands.try_recv().is_ok();
            release.send(()).unwrap();
            assert!(!dispatched, "overlapping roots must be rejected before an active cache command is sent");
        });
    }

    #[test]
    fn cache_maintenance_schedules_idle_repaints_on_the_tasks_page() {
        in_isolated_experimental_settings("cache_maintenance_schedules_idle_repaints_on_the_tasks_page", || {
            let mut view=ExperimentalSettings::new();
            view.app.start_cache_maintenance();
            view.app.st.settings.auto_cache_cleanup=true;
            view.app.write_tasks().unwrap();
            view.app.tab=Tab::Tasks;
            for _ in 0..30 { std::thread::sleep(std::time::Duration::from_millis(5)); view.frame(Vec::new()); }
            assert!(view.output.viewport_output[&egui::ViewportId::ROOT].repaint_delay <= std::time::Duration::from_secs(60));
            view.app.finish_cache_cleanup();
        });
    }

    #[test]
    fn update_check_switch_persists_independently_and_reminders_open_settings() {
        in_isolated_experimental_settings("update_check_switch_persists_independently_and_reminders_open_settings", || {
            let mut view = ExperimentalSettings::new();
            assert!(view.app.st.settings.auto_check_updates);
            let legacy = view.app.st.settings.auto_update;
            view.click_switch("Automatically check for updates");
            assert!(!view.app.st.settings.auto_check_updates);
            assert_eq!(view.app.st.settings.auto_update, legacy);
            assert!(view.text("Check for updates").is_some());
            let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(session::state_path("tasks.json")).unwrap()).unwrap();
            assert_eq!(saved["settings"]["auto_check_updates"], false);
            assert_eq!(saved["settings"]["auto_update"], legacy);
            let reopened = App::new(None);
            assert!(!reopened.st.settings.auto_check_updates);

            let release = crate::updates::Release {
                version: "99.0.0-20261219".into(),
                url: format!("{}/tag/v99.0.0-20261219", crate::updates::RELEASES_URL),
                notes: "A release with sync fixes.".into(), compatible_asset: true,
            };
            // A pending manual job does not require the automatic switch.
            // Deliver a result locally, without making any network requests.
            let (send, receive) = std::sync::mpsc::channel();
            view.app.update_check.receiver = Some(receive);
            view.frame(Vec::new());
            assert!(view.text("Checking…").is_some());
            let unknown = crate::updates::Cache::default();
            send.send((unknown, Ok(crate::updates::CheckResult::Available(release)))).unwrap();
            view.frame(Vec::new());
            assert!(view.app.update_check.receiver.is_none());
            assert!(view.text("Open release page").is_some());
            view.click("Open release page");
            assert_eq!(view.output.platform_output.open_url.as_ref().unwrap().url,
                format!("{}/tag/v99.0.0-20261219", crate::updates::RELEASES_URL));
            view.app.tab = Tab::Logs;
            view.frame(Vec::new());
            assert!(view.text("View update").is_some());
            view.click("View update");
            assert!(view.app.tab == Tab::Settings);
            assert!(view.text("Release notes").is_some());
        });
    }

    #[test]
    fn network_mount_rejection_setting_is_optional_persistent_and_defaults_on() {
        in_isolated_experimental_settings("network_mount_rejection_setting_is_optional_persistent_and_defaults_on", || {
            let mut view = ExperimentalSettings::new();
            assert!(view.app.st.settings.reject_network_sync_roots);
            assert!(view.text("Reject network locations").is_some());
            view.click_switch("Reject network locations");
            assert!(!view.app.st.settings.reject_network_sync_roots);
            let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(session::state_path("tasks.json")).unwrap()).unwrap();
            assert_eq!(saved["settings"]["reject_network_sync_roots"], false);
            let reopened = App::new(None);
            assert!(!reopened.st.settings.reject_network_sync_roots);
            let legacy: crate::model::Settings = serde_json::from_str("{}").unwrap();
            assert!(legacy.reject_network_sync_roots);
        });
    }

    #[test]
    fn update_check_rows_fit_narrow_windows_and_show_errors() {
        in_isolated_experimental_settings("update_check_rows_fit_narrow_windows_and_show_errors", || {
            let mut view = ExperimentalSettings::new();
            for width in [1040.0_f32, 420.0_f32] {
                view.screen = vec2(width, 2200.0);
                view.frame(Vec::new()); view.frame(Vec::new());
                let title = view.text_rect("Automatically check for updates").unwrap();
                let (switch, _) = view.switch_for("Automatically check for updates").unwrap();
                assert!(title.right() < switch.x - 16.0, "update switch overlap at {width}");
                let title = view.text_rect("Current Version").unwrap();
                let button = view.text_rect("Check for updates").unwrap();
                assert!(title.right() < button.left(), "version row overlap at {width}");
                assert!(button.right() < width, "update button clipped at {width}");
            }
            let (send, receive) = std::sync::mpsc::channel();
            view.app.update_check.receiver = Some(receive);
            send.send((crate::updates::Cache::default(), Err(crate::updates::Error::RateLimited))).unwrap();
            view.frame(Vec::new());
            assert!(view.text("GitHub has temporarily limited requests. Try again later.").is_some());
            assert!(view.text("Already the latest version").is_none());
            assert!(view.app.toast.is_none(), "automatic failures must stay quiet");
        });
    }

    #[test]
    fn update_check_restores_cached_reminder_without_network() {
        in_isolated_experimental_settings("update_check_restores_cached_reminder_without_network", || {
            let tag = "v99.0.0-20261219";
            let cache = crate::updates::Cache {
                last_attempt: crate::updates::now(),
                release: Some(crate::updates::Metadata {
                    tag_name: tag.into(), html_url: format!("{}/tag/{tag}", crate::updates::RELEASES_URL),
                    body: Some("Cached release notes".into()), draft: false, prerelease: false,
                    assets: vec![crate::updates::Asset { name: "fnsync_99.0.0-20261219_amd64.deb".into() }],
                }),
                last_notified: Some("99.0.0-20261219".into()), ..Default::default()
            };
            cache.save(&session::state_path("update-check.json")).unwrap();
            let mut view = ExperimentalSettings::new();
            view.app.start_update_checks();
            view.app.st.settings.auto_check_updates = false;
            view.app.tab = Tab::Logs;
            view.frame(Vec::new());
            assert!(view.text("View update").is_some());
            assert!(view.app.update_check.receiver.is_none());
            assert!(view.app.toast.is_none(), "cached reminders do not repeatedly toast");
            view.click("View update");
            assert!(view.text("Cached release notes").is_some());
        });
    }

    #[test]
    fn minimal_tray_and_cache_settings_persist_independently() {
        in_isolated_experimental_settings("minimal_tray_and_cache_settings_persist_independently", || {
            let mut view = ExperimentalSettings::new();
            view.app.start_places();
            view.app.start_cache_maintenance();
            view.frame(Vec::new());
            let policy = std::fs::read(session::state_path("name-compatibility.json")).ok();
            view.click_switch("Minimal system tray icon");
            assert!(view.app.st.settings.minimal_tray_icon);
            assert!(!view.app.st.settings.auto_cache_cleanup && !view.app.places_enabled());
            view.click_switch("Auto-clean old cache");
            assert!(view.app.st.settings.auto_cache_cleanup);
            let limit = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while view.app.cache_cleanup.receiver.is_some() && std::time::Instant::now() < limit {
                std::thread::sleep(std::time::Duration::from_millis(10)); view.frame(Vec::new());
            }
            let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(session::state_path("tasks.json")).unwrap()).unwrap();
            assert_eq!(saved["settings"]["minimal_tray_icon"], true);
            assert_eq!(saved["settings"]["auto_cache_cleanup"], true);
            assert_eq!(std::fs::read(session::state_path("name-compatibility.json")).ok(), policy);
            view.app.finish_cache_cleanup(); view.app.finish_places(); drop(view);
            let reopened = ExperimentalSettings::new();
            assert!(reopened.app.st.settings.minimal_tray_icon && reopened.app.st.settings.auto_cache_cleanup);
        });
    }

    #[test]
    fn places_switch_is_independent() {
        in_isolated_experimental_settings("places_switch_is_independent", || {
            let mut v = ExperimentalSettings::new();
            v.app.start_places();
            v.frame(Vec::new());
            v.wait_switch("Group sync folders in file manager", false);
            let policy = session::state_path("name-compatibility.json");
            let before = std::fs::read(&policy).ok();
            let state = session::state_path("desktop-places.json");
            // A fresh install never wrote a preference file.
            assert!(!state.exists());
            // Turning the grouping switch on saves it at once: no second
            // confirmation, no global save button, no change to the name
            // experiment policy.
            v.click_switch("Group sync folders in file manager");
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while v.app.places_io_pending() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(20));
                v.frame(Vec::new());
            }
            // The switch is saved at once, without a confirmation dialog.
            v.frame(Vec::new());
            let saved = std::fs::read_to_string(&state).unwrap();
            assert_eq!(serde_json::from_str::<serde_json::Value>(&saved).unwrap()["enabled"], true);
            assert!(v.app.places_enabled());
            assert!(v.text("Confirm enable").is_none());
            assert_eq!(std::fs::read(&policy).ok(), before);
            v.wait_switch("Group sync folders in file manager", true);
            v.click_switch("Group sync folders in file manager");
            v.wait_switch("Group sync folders in file manager", false);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while std::fs::read_to_string(&state).map_or(true, |s| !s.contains("\"enabled\": false"))
                && std::time::Instant::now() < deadline
            {
                std::thread::sleep(std::time::Duration::from_millis(20));
                v.frame(Vec::new());
            }
            let saved = std::fs::read_to_string(&state).unwrap();
            assert!(saved.contains("\"enabled\": false"), "{saved}");
            assert_eq!(std::fs::read(&policy).ok(), before);
            v.app.finish_places();
        });
    }
    #[test]
    fn places_switch_ignores_the_name_confirmation_layer() {
        in_isolated_experimental_settings("places_switch_ignores_the_name_confirmation_layer", || {
            let mut v = ExperimentalSettings::new();
            v.app.start_places();
            v.frame(Vec::new());
            v.wait_switch("Group sync folders in file manager", false);
            let policy = session::state_path("name-compatibility.json");
            let before = std::fs::read(&policy).ok();
            let state = session::state_path("desktop-places.json");
            // Both rows are independently usable: the grouping switch saves
            // immediately while the name experiment waits for its dialog.
            v.click_switch("Group sync folders in file manager");
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !state.exists() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(20));
                v.frame(Vec::new());
            }
            // The name policy was not touched, and the modal is not shown by
            // the grouping switch.
            assert_eq!(std::fs::read(&policy).ok(), before);
            assert!(!v.app.name_experiment.is_confirming());
            // Only the preference file matters here: the coordinator result
            // needs one more frame, which the previous test covers.
            let saved = std::fs::read_to_string(&state).unwrap();
            assert!(saved.contains("enabled"), "{saved}");
            v.click_switch("Name compatibility & rename optimization");
            v.wait_for("Confirm enable");
            assert!(v.app.name_experiment.is_confirming());
            let grouping = v.app.places_enabled();
            v.press(egui::Key::Escape, egui::Modifiers::NONE);
            v.frame(Vec::new());
            assert!(!v.app.name_experiment.is_confirming());
            assert_eq!(v.app.places_enabled(), grouping);
            assert_eq!(std::fs::read(&policy).ok(), before);
            v.app.finish_places();
        });
    }

    #[test]
    fn places_never_writes_before_it_is_started() {
        in_isolated_experimental_settings("places_never_writes_before_it_is_started", || {
            let mut v = ExperimentalSettings::new();
            v.wait_switch("Group sync folders in file manager", false);
            assert!(session::state_path("desktop-places.json").exists() == false);
            let data = std::env::var_os("XDG_DATA_HOME").map(std::path::PathBuf::from).unwrap();
            assert!(!data.join("fnsync").exists());
            let bookmarks = session::config_dir().with_file_name("gtk-3.0").join("bookmarks");
            assert!(!bookmarks.exists());
        });
    }

    #[test]
    fn places_four_setting_combinations_survive_restart() {
        in_isolated_experimental_settings("places_four_setting_combinations_survive_restart", || {
            let policy = crate::name_experiment::NamePolicySource::default();
            for (names, grouping) in [(false, false), (false, true), (true, true), (true, false)] {
                let mut view = ExperimentalSettings::new();
                view.app.start_places();
                view.frame(Vec::new());
                let limit = std::time::Instant::now() + std::time::Duration::from_secs(10);
                while view.app.places_io_pending() && std::time::Instant::now() < limit {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                    view.frame(Vec::new());
                }
                view.wait_switch(
                    "Name compatibility & rename optimization",
                    policy.current().snapshot.enabled,
                );
                if policy.current().snapshot.enabled != names {
                    view.click_switch("Name compatibility & rename optimization");
                    view.wait_for("Confirm enable");
                    view.click("Confirm enable");
                    view.wait_switch("Name compatibility & rename optimization", true);
                }
                let revision = policy.current().snapshot.revision;
                view.app.set_places(grouping);
                let limit = std::time::Instant::now() + std::time::Duration::from_secs(10);
                while view.app.places_io_pending() && std::time::Instant::now() < limit {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                    view.frame(Vec::new());
                }
                assert_eq!(view.app.places_enabled(), grouping);
                assert_eq!(policy.current().snapshot.enabled, names);
                assert_eq!(policy.current().snapshot.revision, revision);
                view.app.finish_places();
                drop(view);
                let mut reopened = ExperimentalSettings::new();
                reopened.app.start_places();
                let limit = std::time::Instant::now() + std::time::Duration::from_secs(10);
                while reopened.app.places_io_pending() && std::time::Instant::now() < limit {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                    reopened.frame(Vec::new());
                }
                assert_eq!(reopened.app.places_enabled(), grouping);
                assert_eq!(policy.current().snapshot.enabled, names);
                reopened.app.finish_places();
            }
        });
    }

    #[test]
    fn places_saved_during_enable_reaches_the_worker() {
        in_isolated_experimental_settings("places_saved_during_enable_reaches_the_worker", || {
            let mut v = ExperimentalSettings::new();
            v.app.start_places();
            v.app.set_places(true);
            assert!(v.app.places_io_pending());
            assert!(!v.app.places_enabled());
            let mut task = v.app.st.tasks.first().cloned().unwrap_or_else(|| Task {
                id: 7, nas_id: 1, name: "saved while enabling".into(),
                mode: crate::model::Mode::TwoWay, nas_path: "/doc".into(), pc_path: String::new(),
                status: Status::Paused, run_intent: Some(crate::model::RunIntent::Paused),
                open_cloud: false, preserve_remote_originals: false, conflict_preference: Default::default(),
                cache_limit_mib: 0, is_init_sync: false, filter: Default::default(), remote: vec![], local: vec![],
            });
            let root = tempfile::tempdir().unwrap();
            task.pc_path = root.path().to_string_lossy().into();
            v.app.st.tasks = vec![task];
            v.app.write_tasks().unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while v.app.places_io_pending() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(10));
                v.frame(Vec::new());
            }
            let state = crate::desktop_places::load(&session::state_path("desktop-places.json")).unwrap();
            assert_eq!(state.links.len(), 1);
            assert_eq!(state.links[0].target, root.path());
            v.app.finish_places();
        });
    }

    #[test]
    fn places_switch_reaches_a_saved_task_list() {
        in_isolated_experimental_settings("places_switch_reaches_a_saved_task_list", || {
            let mut v = ExperimentalSettings::new();
            v.app.start_places();
            v.frame(Vec::new());
            v.wait_switch("Group sync folders in file manager", false);
            let root = tempfile::tempdir().unwrap();
            let task = crate::model::Task {
                id: 7,
                nas_id: 1,
                name: "资料".into(),
                mode: crate::model::Mode::TwoWay,
                nas_path: "/remote/doc".into(),
                pc_path: root.path().to_string_lossy().to_string(),
                status: crate::model::Status::Paused,
                run_intent: Some(crate::model::RunIntent::Paused),
                open_cloud: false,
                preserve_remote_originals: false,
                conflict_preference: Default::default(),
                cache_limit_mib: 0,
                is_init_sync: false,
                filter: Default::default(),
                remote: Vec::new(),
                local: Vec::new(),
            };
            v.app.st.tasks.push(task);
            v.app.write_tasks().unwrap();
            v.click_switch("Group sync folders in file manager");
            v.wait_switch("Group sync folders in file manager", true);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let bookmarks = session::config_dir().with_file_name("gtk-3.0").join("bookmarks");
            while !bookmarks.exists() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(20));
                v.frame(Vec::new());
            }
            let text = std::fs::read_to_string(&bookmarks).unwrap();
            assert!(text.contains("FNSync Drive"), "{text}");
            v.click_switch("Group sync folders in file manager");
            v.wait_switch("Group sync folders in file manager", false);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while bookmarks.exists() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(20));
                v.frame(Vec::new());
            }
            assert!(!bookmarks.exists());
            v.app.finish_places();
        });
    }

    #[test]
    fn editing_keeps_nas_path_and_unopened_exclusions_across_views() {
        in_isolated_experimental_settings("editing_keeps_nas_path_and_unopened_exclusions_across_views", || {
            let mut view = ExperimentalSettings::new();
            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir(dir.path().join("Photos")).unwrap();
            std::fs::create_dir(dir.path().join("Others")).unwrap();
            let nas = "/vol3/@team/Reports";
            let local = dir.path().to_str().unwrap();
            let mut task = Task {
                id: 7, nas_id: 2, name: "saved".into(), mode: crate::model::Mode::TwoWay,
                nas_path: nas.into(), pc_path: local.into(), status: Status::Paused,
                run_intent: None, open_cloud: false, preserve_remote_originals: false,
                conflict_preference: Default::default(), cache_limit_mib: 0, is_init_sync: true,
                filter: Default::default(), remote: vec![], local: vec![],
            };
            task.filter.excluded_dirs = vec!["Photos/raw".into(), "NAS-only/deep".into()];
            view.app.st.tasks = vec![task];
            view.app.select_wizard_account(Some(1));
            view.app.begin_edit(7);
            assert_eq!(view.app.wizard.account, Some(2));
            assert_eq!(view.app.draft.nas_path, nas);
            assert_eq!(view.app.draft.filter.excluded_dirs, ["Photos/raw", "NAS-only/deep"]);
            view.app.draft.filter.excluded_dirs.clear();
            view.click(&view.app.t("common.cancel"));
            view.click(&view.app.t("edit.discardButton"));
            assert!(view.app.editing.is_none());
            view.app.begin_edit(7);
            view.click(&view.app.t("settings.selectiveSync"));
            view.click(&view.app.t("task.pcPath"));
            view.click("Others");
            view.click(&view.app.t("task.nasPath"));
            view.click(&view.app.t("task.settings"));
            view.app.draft.name = "renamed".into();
            view.click(&view.app.t("common.confirm"));
            assert!(view.app.editing.is_none(), "{}", view.app.wizard.error);
            let reopened = App::new(None);
            let task = &reopened.st.tasks[0];
            assert_eq!(task.name, "renamed");
            assert_eq!(task.nas_id, 2);
            assert_eq!(task.pc_path, local);
            assert_eq!(task.nas_path, nas);
            assert_eq!(task.filter.excluded_dirs, ["Photos/raw", "NAS-only/deep", "Others"]);
        });
    }

    #[test]
    fn log_export_archive_button_opens_a_picker_and_cancel_writes_nothing() {
        in_isolated_experimental_settings("log_export_archive_button_opens_a_picker_and_cancel_writes_nothing", || {
            let mut view = ExperimentalSettings::new();
            view.app.draft.pc_path = "/tmp/keep-sync-path".into();
            let label = view.app.t("settings.exportLogs");
            view.click(&label);
            assert!(view.app.picker.is_some());
            view.press(egui::Key::Escape, egui::Modifiers::NONE);
            assert!(view.app.picker.is_none());
            assert_eq!(view.app.draft.pc_path, "/tmp/keep-sync-path");
            // Exports land in the user's home or a remembered directory, so
            // the isolated home is the place that must stay clean.
            let root = std::env::var_os("HOME").map(std::path::PathBuf::from)
                .unwrap_or_else(|| std::path::PathBuf::from("/tmp"));
            let exports = std::fs::read_dir(&root).map(|entries| entries.filter_map(Result::ok)
                .filter(|entry| entry.file_name().to_string_lossy().starts_with("fnsync-logs-")).count()).unwrap_or(0);
            assert_eq!(exports, 0);
        });
    }

    #[test]
    fn log_export_summary_button_opens_a_picker_and_cancel_writes_nothing() {
        in_isolated_experimental_settings("log_export_summary_button_opens_a_picker_and_cancel_writes_nothing", || {
            let mut view = ExperimentalSettings::new();
            let label = view.app.t("settings.exportDiagnostics");
            view.click(&label);
            assert!(view.app.picker.is_some());
            view.press(egui::Key::Escape, egui::Modifiers::NONE);
            assert!(view.app.picker.is_none());
            assert!(!crate::session::config_dir().join("diagnostics.json").exists());
        });
    }

    #[test]
    fn experimental_enable_requires_confirmation() {
        in_isolated_experimental_settings("experimental_enable_requires_confirmation", || {
            let policy = crate::name_experiment::NamePolicySource::default();
            let path = session::state_path("name-compatibility.json");
            let mut view = ExperimentalSettings::new();
            let toggle = view.wait_switch("Name compatibility & rename optimization", false);
            view.frame(vec![
                egui::Event::PointerMoved(toggle),
                ExperimentalSettings::pointer(toggle, true),
            ]);
            view.frame(vec![
                ExperimentalSettings::pointer(toggle, false),
                ExperimentalSettings::key(egui::Key::Enter, true, egui::Modifiers::NONE),
            ]);
            view.wait_for("Confirm enable");
            assert!(!path.exists());
            assert!(!policy.current().snapshot.enabled);

            // Navigation wraps inside the modal. Both traversal directions
            // reach Confirm from Cancel without activating the background.
            view.press(egui::Key::Tab, egui::Modifiers::NONE);
            view.press(egui::Key::Tab, egui::Modifiers::NONE);
            view.press(egui::Key::Tab, egui::Modifiers::SHIFT);
            // The original Enter is still down and cannot activate Confirm.
            view.frame(vec![
                ExperimentalSettings::key(egui::Key::Enter, true, egui::Modifiers::NONE),
                ExperimentalSettings::key(egui::Key::Enter, false, egui::Modifiers::NONE),
            ]);
            assert!(!path.exists());
            view.press(egui::Key::Enter, egui::Modifiers::NONE);
            view.wait_switch("Name compatibility & rename optimization", true);
            assert!(policy.current().snapshot.enabled);
            assert_eq!(policy.current().snapshot.revision, 1);
            drop(view);
            let mut reopened = ExperimentalSettings::new();
            reopened.wait_switch("Name compatibility & rename optimization", true);
            assert!(reopened.text("Confirm enable").is_none());

            reopened.click_switch("Name compatibility & rename optimization");
            reopened.wait_switch("Name compatibility & rename optimization", false);
            assert!(!policy.current().snapshot.enabled);
            assert_eq!(policy.current().snapshot.revision, 2);
            reopened.click_switch("Name compatibility & rename optimization");
            reopened.wait_for("Confirm enable");
            assert!(!policy.current().snapshot.enabled);
            assert_eq!(policy.current().snapshot.revision, 2);
        });
    }

    #[test]
    fn experimental_cancel_never_persists() {
        in_isolated_experimental_settings("experimental_cancel_never_persists", || {
            let path = session::state_path("name-compatibility.json");
            let mut view = ExperimentalSettings::new();
            let logs_tab = view.wait_for("Sync Logs");
            view.click_switch("Name compatibility & rename optimization");
            view.wait_for("Confirm enable");
            // The default Cancel focus handles Enter, then focus returns to the switch.
            view.press(egui::Key::Enter, egui::Modifiers::NONE);
            view.frame(Vec::new());
            assert_eq!(
                view.switch_for("Name compatibility & rename optimization").map(|(_, on)| on),
                Some(false)
            );
            assert!(view.text("Confirm enable").is_none());
            view.press(egui::Key::Enter, egui::Modifiers::NONE);
            view.wait_for("Confirm enable");
            view.click_at(logs_tab);
            view.frame(Vec::new());
            assert!(view.app.tab == Tab::Settings);
            assert!(view.text("Confirm enable").is_none());

            view.click_switch("Name compatibility & rename optimization");
            view.press(egui::Key::Escape, egui::Modifiers::NONE);
            view.frame(Vec::new());
            assert!(view.text("Confirm enable").is_none());
            view.click_switch("Name compatibility & rename optimization");
            view.click("Cancel");
            view.frame(Vec::new());
            assert!(view.text("Confirm enable").is_none());

            view.click_switch("Name compatibility & rename optimization");
            view.wait_for("Confirm enable");
            let dialog = view.ctx.memory(|memory| {
                memory.area_rect(egui::Id::new("name-experiment-confirmation"))
            }).unwrap();
            view.click_at(dialog.right_top() + vec2(-30.0, 30.0));
            view.frame(Vec::new());
            assert!(view.text("Confirm enable").is_none());
            assert!(!path.exists());
        });
    }

    #[test]
    fn task2_review_uncertain_receipt_offers_fresh_confirmation() {
        in_isolated_experimental_settings("task2_review_uncertain_receipt_offers_fresh_confirmation", || {
            let path = session::state_path("name-compatibility.json");
            let pending = path.with_extension("pending.json");
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let original = br#"{"format":1,"enabled":true,"revision":9}"#;
            let evidence = b"an unverified pending write";
            std::fs::write(&path, original).unwrap();
            std::fs::write(&pending, evidence).unwrap();
            let mut view = ExperimentalSettings::new();
            view.click("Confirm a new save");
            view.wait_for("Confirm enable");
            assert_eq!(std::fs::read(&path).unwrap(), original);
            view.click("Cancel");
            view.frame(Vec::new());
            assert_eq!(std::fs::read(&pending).unwrap(), evidence);
            view.press(egui::Key::Enter, egui::Modifiers::NONE);
            view.click("Confirm enable");
            view.wait_switch("Name compatibility & rename optimization", true);
            let read = crate::name_experiment::NamePolicySource::default().current();
            assert_eq!(read.snapshot.revision, 10);
            assert!(read.snapshot.enabled);
        });
    }

    #[test]
    fn task2_review_hidden_desktop_drains_save_without_drawing() {
        in_isolated_experimental_settings("task2_review_hidden_desktop_drains_save_without_drawing", || {
            let mut view = ExperimentalSettings::new();
            view.click_switch("Name compatibility & rename optimization");
            view.click("Confirm enable");
            let frames = view.app.frames;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
            while !view.app.name_experiment.committed.snapshot.enabled {
                assert!(std::time::Instant::now() < deadline, "background update did not publish the saved value while the window was hidden");
                std::thread::sleep(std::time::Duration::from_millis(5));
                view.app.background_update();
            }
            assert_eq!(view.app.name_experiment.committed.snapshot.revision, 1);
            assert_eq!(view.app.frames, frames);
            assert!(view.app.name_experiment_rx.is_none());
        });
    }

    #[test]
    fn experimental_enable_failed_save_keeps_the_switch_off() {
        in_isolated_experimental_settings("experimental_enable_failed_save_keeps_the_switch_off", || {
            let path = session::state_path("name-compatibility.json");
            let mut view = ExperimentalSettings::new();
            view.wait_switch("Name compatibility & rename optimization", false);
            // Make the real destination unreadable as a file after the initial read.
            std::fs::create_dir(&path).unwrap();
            view.click_switch("Name compatibility & rename optimization");
            view.click("Confirm enable");
            view.wait_for("Could not save name compatibility settings.");
            assert_eq!(
                view.switch_for("Name compatibility & rename optimization").map(|(_, on)| on),
                Some(false)
            );
            assert!(path.is_dir());
        });
    }

    #[test]
    fn experimental_enable_pending_save_is_visible_on_restart() {
        in_isolated_experimental_settings("experimental_enable_pending_save_is_visible_on_restart", || {
            let path = session::state_path("name-compatibility.json");
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, br#"{"format":1,"enabled":true,"revision":1}"#).unwrap();
            let pending = path.with_extension("pending.json");
            std::fs::write(&pending, br#"{"transaction_id":"confirmed","previous":{"enabled":false,"revision":0},"confirmed_request":{"enabled":true,"revision":1},"stage":"Replaced"}"#).unwrap();
            let mut view = ExperimentalSettings::new();
            view.wait_for("Save result needs verification");
            assert!(view.switch_for("Name compatibility & rename optimization").is_none());
            assert!(pending.exists());
            view.click("Recheck save");
            view.wait_switch("Name compatibility & rename optimization", true);
            assert!(!pending.exists());
            assert!(crate::name_experiment::NamePolicySource::default().current().snapshot.enabled);
        });
    }

    #[test]
    fn task_card_double_click_header_toggles_details_without_button_conflict() {
        in_isolated_experimental_settings("task_card_double_click_header_toggles_details_without_button_conflict", || {
            let mut view = ExperimentalSettings::new();
            view.app.tab = Tab::Tasks;
            view.app.restore_tasks = false;
            view.app.st.tasks = vec![Task {
                id: 55,
                nas_id: 1,
                name: "FNDrive".into(),
                mode: crate::model::Mode::TwoWay,
                pc_path: "/tmp/fndrive-fixture".into(),
                nas_path: "/vol3/1/FNDrive".into(),
                status: Status::Pausing,
                run_intent: Some(crate::model::RunIntent::Paused),
                open_cloud: true,
                preserve_remote_originals: false,
                conflict_preference: Default::default(),
                cache_limit_mib: 0,
                is_init_sync: true,
                filter: Default::default(),
                local: vec![],
                remote: vec![],
            }];
            view.frame(Vec::new());
            assert!(view.app.selected.is_none());
            let title_rect = view.text_rect("FNDrive").expect("task title visible");
            let menu_rect = view.text_rect("⋯").expect("menu button visible");
            let mut button_frames = Vec::new();
            fn collect_button_frames(shape: &egui::Shape, out: &mut Vec<Rect>) {
                match shape {
                    egui::Shape::Rect(rect)
                        if rect.rounding == Rounding::same(7.)
                            && (rect.rect.height() - 30.0).abs() < 0.5 =>
                    {
                        out.push(rect.rect);
                    }
                    egui::Shape::Vec(shapes) => {
                        for child in shapes {
                            collect_button_frames(child, out);
                        }
                    }
                    _ => {}
                }
            }
            for clipped in &view.output.shapes {
                collect_button_frames(&clipped.shape, &mut button_frames);
            }
            let menu_frame = button_frames
                .iter()
                .copied()
                .find(|r| r.contains(menu_rect.center()))
                .expect("menu button 30px frame visible");
            let action_frame = button_frames
                .iter()
                .copied()
                .find(|r| *r != menu_frame && (r.center().y - menu_frame.center().y).abs() < 1.0)
                .expect("pause/action button 30px frame visible");
            assert!(
                (menu_frame.width() - action_frame.width()).abs() < 0.1
                    && (menu_frame.width() - 30.0).abs() < 0.1
                    && (menu_frame.height() - action_frame.height()).abs() < 0.1,
                "menu button {menu_frame:?} must match pause/action button size {action_frame:?}"
            );
            // Double-click empty area of the lighter header strip between title and buttons.
            let header_blank = pos2((title_rect.right() + menu_rect.left()) * 0.5, title_rect.center().y);
            view.double_click_at(header_blank);
            view.frame(Vec::new());
            assert_eq!(view.app.selected, Some(55), "double-clicking card header must expand details");
            assert_eq!(
                view.text_count("View files"),
                1,
                "expanded card must not render a duplicate View files button"
            );
            assert!(
                view.text("Hide details ▲").is_some(),
                "expanded detail must expose a lightweight collapse control"
            );

            // Double-clicking a disabled/busy action button (left of ⋯) must NOT collapse the card.
            let busy_button = pos2(menu_rect.left() - 22.0, menu_rect.center().y);
            view.double_click_at(busy_button);
            view.frame(Vec::new());
            assert_eq!(
                view.app.selected,
                Some(55),
                "double-clicking over the action button must not toggle details"
            );

            // Opening ⋯ while expanded shows "Hide details" instead of "View details".
            view.click("⋯");
            view.frame(Vec::new());
            assert!(view.text("Hide details").is_some());
            assert!(view.text("View details").is_none());
            // Close menu by pressing Escape.
            view.press(egui::Key::Escape, egui::Modifiers::NONE);
            view.frame(Vec::new());

            // Double-click header again to collapse.
            view.double_click_at(header_blank);
            view.frame(Vec::new());
            assert!(view.app.selected.is_none(), "double-clicking card header again must collapse details");

            // Expand again, then collapse via the detail footer link.
            view.double_click_at(header_blank);
            view.frame(Vec::new());
            assert_eq!(view.app.selected, Some(55));
            view.click("Hide details ▲");
            view.frame(Vec::new());
            assert!(view.app.selected.is_none());
        });
    }

    #[test]
    fn settings_order_compact_experimental_rows_and_clear_logs_confirmation() {
        in_isolated_experimental_settings("settings_order_compact_experimental_rows_and_clear_logs_confirmation", || {
            let mut view = ExperimentalSettings::new();
            view.screen = vec2(1040.0, 2200.0);
            view.app.st.logs.push(crate::model::LogEntry {
                task_id: Some(1),
                at: crate::desktop_settings::now_ms(),
                task: "FNDrive".into(),
                file: "doc.txt".into(),
                action: "up".into(),
                ok: true,
                detail: String::new(),
            });
            view.frame(Vec::new());
            view.frame(Vec::new());

            let order = [
                "General",
                "Appearance & Display",
                "Minimal system tray icon",
                "Global Speed Limit Settings",
                "Sync Log Cleanup Rules",
                "Cache storage",
                "Connected Devices",
                "Experimental features",
            ];
            let ys: Vec<f32> = order
                .iter()
                .map(|label| {
                    view.text(label)
                        .unwrap_or_else(|| panic!("missing settings heading/item: {label}"))
                        .y
                })
                .collect();
            for pair in ys.windows(2).zip(order.windows(2)) {
                assert!(
                    pair.0[0] < pair.0[1],
                    "expected '{}' (y={}) above '{}' (y={})",
                    pair.1[0],
                    pair.0[0],
                    pair.1[1],
                    pair.0[1]
                );
            }

            // Verify experimental switches stay aligned on one row without overlapping left text
            // in both wide and narrow windows.
            for width in [1040.0_f32, 420.0_f32] {
                view.screen = vec2(width, 2200.0);
                view.frame(Vec::new());
                for title in [
                    "Name compatibility & rename optimization",
                    "Group sync folders in file manager",
                ] {
                    let title_rect = view.text_rect(title).expect("experimental row title");
                    let (switch_center, _) = view
                        .switch_for(title)
                        .unwrap_or_else(|| panic!("missing aligned toggle for {title} at {width}px"));
                    assert!(
                        title_rect.right() < switch_center.x - 16.0,
                        "title '{title}' overlapped toggle at {width}px: title={title_rect:?}, switch={switch_center:?}"
                    );
                }
            }

            // Verify Clear all logs requires two-step confirmation.
            view.screen = vec2(1040.0, 2200.0);
            view.frame(Vec::new());
            view.click("Clear all logs");
            assert!(view.app.confirming_clear_logs);
            assert_eq!(view.app.st.logs.len(), 1, "first click must not clear logs immediately");
            assert!(view.text("Confirm clear").is_some());
            view.click("Cancel");
            assert!(!view.app.confirming_clear_logs);
            assert_eq!(view.app.st.logs.len(), 1);
            view.click("Clear all logs");
            view.click("Confirm clear");
            assert!(!view.app.confirming_clear_logs);
            assert!(view.app.st.logs.is_empty());
        });
    }

    #[test]
    fn startup_tasks_banner_deduplicates_single_task_and_keeps_sidebar_fixed() {
        in_isolated_experimental_settings(
            "startup_tasks_banner_deduplicates_single_task_and_keeps_sidebar_fixed",
            || {
                let mut view = ExperimentalSettings::new();
                view.app.tab = Tab::Tasks;
                view.app.restore_tasks = false;
                view.app.st.tasks = vec![Task {
                    id: 7,
                    nas_id: 1,
                    name: "FNDrive".into(),
                    mode: crate::model::Mode::TwoWay,
                    pc_path: "/tmp/fndrive-startup".into(),
                    nas_path: "/vol1/1/FNDrive".into(),
                    status: Status::Connecting,
                    run_intent: Some(crate::model::RunIntent::Running),
                    open_cloud: true,
                    preserve_remote_originals: false,
                    conflict_preference: Default::default(),
                    cache_limit_mib: 0,
                    is_init_sync: true,
                    filter: Default::default(),
                    local: vec![],
                    remote: vec![],
                }];
                let (_commands, release) = crate::tasks::control_test_support::worker(
                    &mut view.app.manager,
                    crate::task_activity::WorkerPhase::Starting,
                    true,
                );
                view.app.startup_tasks.insert(7, Status::Connecting);
                view.frame(Vec::new());

                let sidebar_nav_y = view
                    .text("Sync Logs")
                    .expect("sidebar navigation visible")
                    .y;
                assert!(
                    view.text("Restoring sync tasks").is_none(),
                    "single restoring task on Tasks tab must not duplicate banner above the card"
                );
                assert!(
                    view.text("Connecting to NAS").is_some(),
                    "single task card must still show its startup phase progress"
                );

                // Switching to Settings reveals the inline banner inside the content pane without shifting the sidebar.
                view.app.tab = Tab::Settings;
                view.frame(Vec::new());
                let banner = view
                    .text_rect("Restoring sync tasks")
                    .expect("inline banner visible on non-Tasks tab");
                assert!(
                    banner.left() > 196.0,
                    "restoration banner must live inside content pane, not above sidebar: {banner:?}"
                );
                assert!(
                    (view.text("Sync Logs").unwrap().y - sidebar_nav_y).abs() < 1.0,
                    "sidebar must not shift vertically when banner appears"
                );

                // With multiple startup tasks (1 done, 1 still starting), Tasks tab shows the compact inline summary.
                view.app.startup_tasks.insert(8, Status::Monitoring);
                view.app.tab = Tab::Tasks;
                view.frame(Vec::new());
                let multi_banner = view
                    .text_rect("Restoring sync tasks")
                    .expect("multi-task restoration banner visible on Tasks tab");
                assert!(multi_banner.left() > 196.0);
                assert!(view.text("1 / 2").is_some());
                assert!((view.text("Sync Logs").unwrap().y - sidebar_nav_y).abs() < 1.0);

                let _ = release.send(());
            },
        );
    }

    #[test]
    fn startup_prefs_loads_saved_theme_and_language_before_app_init() {
        in_isolated_experimental_settings(
            "startup_prefs_loads_saved_theme_and_language_before_app_init",
            || {
                let mut app = App::new(None);
                app.lang = crate::i18n::Lang::Ja;
                app.st.settings.language = "ja".into();
                app.st.settings.theme = crate::model::ThemeMode::Dark;
                app.save_preferences();
                app.save_tasks();
                let (lang, theme) = session::load_startup_prefs();
                assert_eq!(lang, crate::i18n::Lang::Ja);
                assert_eq!(theme, crate::model::ThemeMode::Dark);
            },
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn tray_snapshot_tracks_recent_logs_alert_badge_and_speed_limit_toggle() {
        in_isolated_experimental_settings(
            "tray_snapshot_tracks_recent_logs_alert_badge_and_speed_limit_toggle",
            || {
                let mut app = App::new(None);
                app.restore_tasks = false;
                let dir = tempfile::tempdir().unwrap();
                let sub = dir.path().join("docs");
                std::fs::create_dir_all(&sub).unwrap();
                app.st.tasks = vec![Task {
                    id: 1,
                    nas_id: 1,
                    name: "FNDrive".into(),
                    mode: crate::model::Mode::TwoWay,
                    pc_path: dir.path().to_string_lossy().into(),
                    nas_path: "/vol1/1/FNDrive".into(),
                    status: Status::Monitoring,
                    run_intent: Some(crate::model::RunIntent::Running),
                    open_cloud: true,
                    preserve_remote_originals: false,
                    conflict_preference: Default::default(),
                    cache_limit_mib: 0,
                    is_init_sync: true,
                    filter: Default::default(),
                    local: vec![],
                    remote: vec![],
                }];

                let snap = app.tray_snapshot();
                assert!(!snap.has_alert);
                assert!(!snap.speed_limit_active);
                assert_eq!(snap.running_tasks, 1);
                assert!(snap.recent.is_empty());

                // Toggling speed limit ON from (0, 0) applies default limits and persists.
                app.handle_tray_background_action(crate::tray::Action::ToggleSpeedLimit);
                let snap = app.tray_snapshot();
                assert!(snap.speed_limit_active);
                assert_eq!(snap.upload_limit_kb, crate::model::DEFAULT_UPLOAD_LIMIT_KB);
                assert_eq!(snap.download_limit_kb, crate::model::DEFAULT_DOWNLOAD_LIMIT_KB);

                // Toggling OFF pauses limits while keeping saved numbers intact.
                app.handle_tray_background_action(crate::tray::Action::ToggleSpeedLimit);
                let snap = app.tray_snapshot();
                assert!(!snap.speed_limit_active);
                assert_eq!(snap.upload_limit_kb, crate::model::DEFAULT_UPLOAD_LIMIT_KB);
                assert_eq!(snap.download_limit_kb, crate::model::DEFAULT_DOWNLOAD_LIMIT_KB);

                // Incoming log populates tray recent list with resolved parent directory.
                app.manager
                    .log_sender_for_test()
                    .send(crate::model::LogEntry {
                        task_id: Some(1),
                        at: crate::desktop_settings::now_ms(),
                        task: "FNDrive".into(),
                        file: "docs/spec.pdf".into(),
                        action: "dl".into(),
                        ok: true,
                        detail: String::new(),
                    })
                    .unwrap();
                app.pump_channels();
                let snap = app.tray_snapshot();
                assert_eq!(snap.recent.len(), 1);
                assert!(snap.recent[0].label.contains("spec.pdf"), "{:?}", snap.recent);
                assert_eq!(snap.recent[0].open_path.as_deref(), Some(sub.as_path()));

                // Task error activates tray alert badge.
                app.st.tasks[0].status = Status::Failed;
                let snap = app.tray_snapshot();
                assert!(snap.has_alert);
                assert_eq!(snap.alert_count, 1);

                // Clearing logs empties recent list.
                app.clear_logs().unwrap();
                assert!(app.tray_snapshot().recent.is_empty());
            },
        );
    }

    #[test]
    fn on_demand_logs_are_saved_while_task_is_still_syncing() {
        const CHILD: &str = "FNSYNC_TEST_LIVE_DEMAND_LOG";
        if std::env::var_os(CHILD).is_none() {
            let dir = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "ui::home::tests::on_demand_logs_are_saved_while_task_is_still_syncing"])
                .env("XDG_CONFIG_HOME", dir.path()).env(CHILD, "1").status().unwrap();
            assert!(status.success());
            return;
        }
        let mut app = App::new(None);
        app.log_page = 2;
        app.manager.log_sender_for_test().send(crate::model::LogEntry {
            task_id: None,
            at: crate::desktop_settings::now_ms(), task: "FNDrive".into(),
            file: "song.flac".into(), action: "dl".into(), ok: true,
            detail: "按需文件已下载到本地缓存".into(),
        }).unwrap();
        app.pump_channels();
        assert_eq!(app.log_page, 0);
        assert!(app.st.logs.is_empty());
        let (total, records) = app.log_page_records(Default::default());
        assert_eq!(total, 1);
        assert_eq!(records[0].file, "song.flac");
        app.pump_channels();
        let mut reloaded = App::new(None);
        assert!(reloaded.st.logs.is_empty());
        let (total, records) = reloaded.log_page_records(Default::default());
        assert_eq!(total, 1);
        assert_eq!(records[0].action, "dl");
        let json: serde_json::Value = serde_json::from_slice(
            &std::fs::read(session::state_path("tasks.json")).unwrap(),
        ).unwrap();
        assert_eq!(json["logs"], serde_json::json!([]));
        assert_eq!(json["log_archive"]["count"], 1);
        assert!(session::state_path("logs.sqlite3").is_file());
    }

    #[test]
    fn task_creation_keeps_the_draft_until_saved_and_restores_the_card() {
        const CHILD: &str = "FNSYNC_TEST_WIZARD_SAVE";
        if std::env::var_os(CHILD).is_none() {
            let dir = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "ui::home::tests::task_creation_keeps_the_draft_until_saved_and_restores_the_card"])
                .env("XDG_CONFIG_HOME", dir.path())
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }

        let mut app = App::new(None);
        app.create_flow();
        app.draft.name = "Project Library".into();
        let form = ConnectForm {
            address: "127.0.0.1:9".into(),
            username: "fixture".into(),
            password: "fixture".into(),
            ..Default::default()
        };
        let (tx, rx) = std::sync::mpsc::channel();
        app.login_rx = Some(rx);
        tx.send(LoginOutcome {
            auth: None,
            ok: true,
            target: Some(parse_target(&form.address, ConnType::Lan, false, 9).unwrap()),
            form,
            message: String::new(),
            session_id: String::new(),
        })
        .unwrap();
        app.pump_channels();
        assert_eq!(app.wizard.step, Step::Rules);
        assert_eq!(app.draft.name, "Project Library");

        app.wizard.step = Step::Paths;
        let local = tempfile::tempdir().unwrap();
        app.draft.pc_path = local.path().to_str().unwrap().to_owned();
        app.draft.nas_path = "/vol3/12/share/photos".into();
        app.draft.filter.excluded_dirs = vec!["raw".into()];
        let path = session::state_path("tasks.json");
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(app.finish_wizard().is_err());
        assert!(app.new_task);
        assert!(app.st.tasks.is_empty());
        assert!(!app.manager.active());
        assert_eq!(app.draft.name, "Project Library");
        assert_eq!(app.wizard.step, Step::Paths);

        std::fs::remove_dir(path).unwrap();
        app.finish_wizard().unwrap();
        assert!(!app.new_task);
        assert_eq!(app.st.tasks.len(), 1);
        for width in [420., 900.] {
            let ctx = Context::default();
            let raw = egui::RawInput {
                screen_rect: Some(Rect::from_min_size(pos2(0., 0.), vec2(width, 640.))),
                ..Default::default()
            };
            let _ = ctx.run(raw, |ctx| {
                egui::CentralPanel::default().show(ctx, |ui| {
                    let card = ui.scope(|ui| app.task_card(ui, app.st.tasks[0].id));
                    assert!(
                        (85. ..250.).contains(&card.response.rect.height()),
                        "task card at {width}px is {}px high",
                        card.response.rect.height()
                    );
                });
            });
        }
        let reopened = App::new(None);
        assert_eq!(reopened.st.tasks[0].name, "Project Library");
        assert_eq!(reopened.st.tasks[0].nas_id, 1);
        assert_eq!(reopened.st.tasks[0].filter.excluded_dirs, ["raw"]);
    }

    #[test]
    fn adding_an_account_keeps_legacy_tasks_bound_after_restart() {
        // The desktop uses XDG paths. Isolate them from other tests and the user's settings.
        const CHILD: &str = "FNSYNC_TEST_ACCOUNT_RESTART";
        if std::env::var_os(CHILD).is_none() {
            let dir = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "ui::home::tests::adding_an_account_keeps_legacy_tasks_bound_after_restart",
                ])
                .env("XDG_CONFIG_HOME", dir.path())
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }

        let mut app = App::new(None);
        app.tab = Tab::Logs;
        app.create_flow();
        assert!(
            app.tab == Tab::Logs,
            "the page behind the wizard should stay in place"
        );
        assert!(app.device.is_open());
        assert_eq!(app.wizard.step, Step::Devices);
        assert!(app.wizard.from_guide);
        let form = ConnectForm {
            address: "192.0.2.10:5666".into(),
            username: "first".into(),
            password: "first-fixture".into(),
            ..Default::default()
        };
        session::save_settings(&form, app.lang, &[]).unwrap();
        let mut app = App::new(None);
        app.create_flow();
        assert_eq!(app.wizard.step, Step::Devices);
        assert_eq!(app.wizard.account, Some(1));
        assert!(!app.device.is_open());
        app.st.tasks.push(Task {
            id: 7,
            nas_id: 1,
            name: "Photos".into(),
            mode: crate::model::Mode::TwoWay,
            nas_path: "/vol1/photos".into(),
            pc_path: "/fixture/photos".into(),
            status: Status::Paused, run_intent: None,
            open_cloud: false,
            preserve_remote_originals: false, conflict_preference: Default::default(),
            cache_limit_mib: 0,
            is_init_sync: false,
            filter: Default::default(),
            remote: vec![],
            local: vec![],
        });
        app.save_tasks();
        app.begin_device();
        let second = ConnectForm {
            address: "192.0.2.11:5666".into(),
            username: "second".into(),
            password: "second-fixture".into(),
            ..form.clone()
        };
        let target = parse_target(&second.address, ConnType::Lan, false, 5666).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        app.login_rx = Some(rx);
        tx.send(LoginOutcome {
            auth: None,
            ok: true,
            target: Some(target),
            form: second,
            message: String::new(),
            session_id: String::new(),
        })
        .unwrap();
        app.pump_channels();
        assert_eq!(app.wizard.account, Some(2));
        assert_eq!(app.wizard.step, Step::Rules);
        let mut reopened = App::new(None);
        reopened.create_flow();
        assert_eq!(reopened.wizard.account, Some(2));
        let original = reopened
            .accounts
            .iter()
            .find(|a| a.id == reopened.st.tasks[0].nas_id)
            .unwrap();
        assert_eq!(original.target.authority(), form.address);
        assert_eq!(original.form.username, form.username);
        assert!(!std::fs::read_to_string(session::state_path("tasks.json"))
            .unwrap()
            .contains("fixture\""));
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(session::state_path("settings.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );

        let mut expired = form;
        expired.password.clear();
        expired.token = "expired-fixture".into();
        session::save_settings(&expired, reopened.lang, &[]).unwrap();
        reopened.st.tasks[0].status = Status::Completed;
        reopened.st.tasks[0].run_intent = Some(crate::model::RunIntent::Running);
        reopened.save_tasks();
        let mut reopened = App::new(None);
        reopened.background_update();
        assert_eq!(reopened.st.tasks[0].status, Status::AccountError);
        assert!(!reopened.manager.contains(7));
    }
}

#[cfg(test)]
mod live_account_tests {
    use super::*;
    use crate::session::ConnectForm;
    use crate::sync::client::SyncClient;
    use std::path::Path;
    use std::time::Duration;

    #[test]
    #[ignore = "requires a NAS account and dedicated sync root"]
    fn interactive_account_and_restored_account_can_each_start_two_data_sessions() {
        const CHILD: &str = "FNSYNC_LIVE_ACCOUNT_CHILD";
        let check = std::env::var(CHILD);
        if check.is_err() {
            let config = tempfile::tempdir().unwrap();
            for phase in ["interactive", "restart"] {
                let status = std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "ui::home::live_account_tests::interactive_account_and_restored_account_can_each_start_two_data_sessions", "--ignored"])
                    .env("XDG_CONFIG_HOME", config.path())
                    .env(CHILD, phase)
                    .status().unwrap();
                assert!(status.success());
            }
            return;
        }
        let root = std::env::var("FNSYNC_LARGE_TEST_ROOT").unwrap();
        let mut app = App::new(None);
        if check.as_deref() == Ok("interactive") {
            let host = std::env::var("FNSYNC_LARGE_TEST_HOST").unwrap();
            let file = std::env::var("FNSYNC_LARGE_TEST_CREDENTIALS").unwrap();
            let (username, password) =
                crate::proto::fnos_session::load_credentials(Path::new(&file)).unwrap();
            app.form = ConnectForm {
                address: host,
                port: 5667,
                https: true,
                username,
                password,
                ..ConnectForm::default()
            };
            app.start_login();
            let deadline = std::time::Instant::now() + Duration::from_secs(40);
            while app.login_rx.is_some() && std::time::Instant::now() < deadline {
                app.pump_channels();
                std::thread::sleep(Duration::from_millis(15));
            }
            assert!(app.st.connected, "interactive account sign-in failed");
        }
        assert_eq!(app.accounts.len(), 1);
        let auth = app.account_auth.get(&1).unwrap();
        let mut first = SyncClient::connect(auth.login().unwrap(), root.clone()).unwrap();
        let mut second = SyncClient::connect(auth.login().unwrap(), root).unwrap();
        assert!(first.list().is_ok());
        assert!(second.list().is_ok());
    }
}

#[cfg(test)]
mod name_recovery_entry_tests {
    use super::*;

    #[test]
    fn task4_name_recovery_renders_issues_for_the_selected_task() {
        const CHILD: &str = "FNSYNC_TEST_TASK4_NAME_DETAILS";
        if std::env::var_os(CHILD).is_none() {
            let dir = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "ui::home::name_recovery_entry_tests::task4_name_recovery_renders_issues_for_the_selected_task", "--nocapture"])
                .env("XDG_CONFIG_HOME", dir.path())
                .env(CHILD, "1")
                .status().unwrap();
            assert!(status.success());
            return;
        }

        use crate::model::{Filter, Mode, Task};
        use crate::sync::rename_types::{NameIssue, NameIssueState};

        let mut app = App::new(None);
        app.lang = i18n::Lang::En;
        let task = Task {
            id: 37, nas_id: 1, name: "Test project".into(), mode: Mode::TwoWay,
            nas_path: "/vol1/Test project".into(), pc_path: "/local/Test project".into(),
            status: Status::Paused, run_intent: None, open_cloud: false, preserve_remote_originals: false, conflict_preference: Default::default(),
            cache_limit_mib: 0, is_init_sync: true, filter: Filter::default(),
            remote: Vec::new(), local: Vec::new(),
        };
        app.name_recovery.update_issues(task.id, vec![NameIssue {
                from: "Music".into(), to: Some("music".into()), detail: "Waiting for verification".into(),
                state: NameIssueState::Pending, object: None, repair_allowed: false, enabled: false, adopt_allowed: false,
                local_restore_allowed: false, ordinary_continue_allowed: false,
                remote_delete_allowed: false, remote_delete_plan_id: None,
            }]);
        let ctx = Context::default();
        let p = app.palette(&ctx);
        let output = ctx.run(egui::RawInput {
            screen_rect: Some(Rect::from_min_size(egui::Pos2::ZERO, vec2(850.0, 780.0))),
            ..Default::default()
        }, |ctx| {
            egui::CentralPanel::default().show(ctx, |ui| app.task_detail(ui, &task, &p));
        });
        let text = output.shapes.into_iter().filter_map(|shape| match shape.shape {
            egui::Shape::Text(text) => Some(text.galley.text().to_owned()),
            _ => None,
        }).collect::<Vec<_>>().join("\n");
        assert!(text.contains("Result unknown"), "{text}");
        assert!(text.contains("Music"), "{text}");
        assert!(text.contains("music"), "{text}");
        assert!(text.contains("Export recovery information"), "{text}");
        assert!(!text.contains("Continue with ordinary sync"), "{text}");
    }
}
