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
            for (arrow, key, bytes, color) in rows.into_iter().rev() {
                ui.horizontal(|ui| {
                    ui.label(RichText::new(format!("{arrow} {}", i18n::t(lang,key))).size(12.).color(color));
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.label(RichText::new(rate(bytes)).monospace().size(12.).color(color));
                    });
                });
            }
        });
    } else {
        ui.horizontal(|ui| {
            for (arrow,key,bytes,color) in rows {
                ui.label(RichText::new(format!("{arrow} {} {}",i18n::t(lang,key),rate(bytes))).size(12.).color(color));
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
        if let Some(id) = id {
            self.select_wizard_account(id);
        } else {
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
        if !self.task_retries.is_empty() {
            ctx.request_repaint_after(std::time::Duration::from_millis(500));
        }
        let compact = ctx.screen_rect().width() < 690.;
        self.draw_startup_tasks(ctx, &p);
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
                                .show(ui, |ui| match self.tab {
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
            if self.guide_page == 0 {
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
                let size = vec2(396., 146.) * factor;
                let art = Rect::from_min_size(rect.right_bottom() - size - vec2(14., 12.), size);
                if p.dark {
                    painter.rect_filled(art.expand(6.), 10., Color32::from_rgb(230, 236, 245));
                }
                painter.image(
                    image.id(),
                    art,
                    Rect::from_min_max(pos2(0.03, 0.04), pos2(1., 1.)),
                    Color32::WHITE,
                );
            } else {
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
            painter.galley(origin + vec2(0., 24.), galley, p.text);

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
            painter.text(
                pos2(base.x + 62., base.y),
                Align2::LEFT_CENTER,
                format!("{} / 3", self.guide_page + 1),
                FontId::proportional(11.5),
                p.text_dim,
            );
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
            } else if self.manager.active() {
                traffic_rates(ui, p, self.lang, false);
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
            ui.painter()
                .circle_filled(av.center(), 11.5, if healthy { p.avatar_bg } else { p.danger });
            ui.painter().text(
                av.center(),
                Align2::CENTER_CENTER,
                name.chars().next().unwrap_or('N'),
                FontId::proportional(11.5),
                Color32::WHITE,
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

    pub(super) fn task_card(&mut self, ui: &mut Ui, id: u32) {
        let Some(t) = self.st.tasks.iter().find(|task| task.id == id).cloned() else {
            return;
        };
        let p = self.palette(ui.ctx());
        let expanded = self.selected == Some(id);
        let displayed = self.manager.display_status(id, t.status);
        let state_color = displayed.color(&p);
        let state_soft = displayed.soft_bg(&p);
        let action = self.task_action(&t);
        let mut toggle = false;
        let mut run = false;
        let card_border = if expanded { p.accent_text } else { p.border };
        Frame::none()
            .fill(p.card)
            .stroke(Stroke::new(1.0_f32, card_border))
            .rounding(10.)
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 0.;
                Frame::none()
                    .fill(p.panel)
                    .rounding(Rounding {
                        nw: 9.,
                        ne: 9.,
                        ..Default::default()
                    })
                    .inner_margin(Margin::symmetric(14., 9.))
                    .show(ui, |ui| {
                        ui.allocate_ui_with_layout(
                            vec2(ui.available_width(), 38.),
                            Layout::left_to_right(Align::Center),
                            |ui| {
                                // Folder badge icon with status dot
                                let (icon, _) =
                                    ui.allocate_exact_size(vec2(36., 36.), Sense::hover());
                                let pen = ui.painter();
                                pen.rect_filled(icon, 8., p.accent_soft);
                                pen.rect_stroke(
                                    Rect::from_min_size(icon.min + vec2(9., 12.), vec2(18., 13.)),
                                    2.5,
                                    Stroke::new(1.5_f32, p.accent_text),
                                );
                                pen.hline(
                                    icon.left() + 10. ..=icon.left() + 16.,
                                    icon.top() + 9.5,
                                    Stroke::new(1.5_f32, p.accent_text),
                                );
                                let indicator = icon.right_bottom() - vec2(4.5, 4.5);
                                pen.circle_filled(indicator, 5.8, p.panel);
                                pen.circle_filled(indicator, 4.1, state_color);

                                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                    ui.spacing_mut().item_spacing.x = 6.;
                                    toggle |= icon_action_button(
                                        ui,
                                        &p,
                                        true,
                                        if expanded {
                                            IconGlyph::ChevronUp
                                        } else {
                                            IconGlyph::ChevronDown
                                        },
                                        &self.t("action.viewDetails"),
                                    );
                                    run = icon_action_button(
                                        ui,
                                        &p,
                                        action.enabled(),
                                        match action {
                                            super::task_control::TaskAction::Pause => IconGlyph::Pause,
                                            super::task_control::TaskAction::Retry => IconGlyph::Retry,
                                            super::task_control::TaskAction::Repair => IconGlyph::Settings,
                                            super::task_control::TaskAction::Busy(_) => IconGlyph::Working,
                                            _ => IconGlyph::Play,
                                        },
                                        &self.t(action.key()),
                                    );
                                    let width = (ui.available_width() - 4.).max(40.);
                                    ui.allocate_ui_with_layout(
                                        vec2(width, 38.),
                                        Layout::top_down(Align::Min),
                                        |ui| {
                                            ui.set_max_width(width);
                                            ui.spacing_mut().item_spacing.y = 2.;
                                            ui.horizontal(|ui| {
                                                ui.spacing_mut().item_spacing.x = 8.;
                                                let name_resp = ui
                                                    .add(
                                                        egui::Label::new(
                                                            RichText::new(&t.name)
                                                                .size(14.0)
                                                                .strong()
                                                                .color(p.text),
                                                        )
                                                        .truncate()
                                                        .sense(Sense::click()),
                                                    )
                                                    .on_hover_cursor(egui::CursorIcon::PointingHand);
                                                toggle |= name_resp.clicked();
                                            });
                                            ui.horizontal(|ui| {
                                                ui.spacing_mut().item_spacing.x = 6.;
                                                pill(
                                                    ui,
                                                    &self.t(displayed.label_key()),
                                                    state_color,
                                                    state_soft,
                                                );
                                                if t.open_cloud {
                                                    pill(
                                                        ui,
                                                        &self.t("task.typedetails"),
                                                        p.accent_text,
                                                        p.accent_soft,
                                                    );
                                                }
                                            });
                                        },
                                    );
                                });
                            },
                        );
                    });

                draw_divider(ui, &p);
                Frame::none()
                    .inner_margin(Margin::symmetric(14., 9.))
                    .show(ui, |ui| {
                        let mode = self.t(t.mode.label_key());
                        let nas_path = super::folders::nas_folder_label(self.lang, &t.nas_path);
                        let fields = [
                            ("task.path.pc", t.pc_path.as_str(), t.pc_path.as_str()),
                            ("task.path.nas", nas_path.as_str(), t.nas_path.as_str()),
                            ("settings.ruleSettings", mode.as_str(), mode.as_str()),
                        ];
                        let show =
                            |ui: &mut Ui, (label, value, full): (&str, &str, &str), compact| {
                                ui.label(
                                    RichText::new(self.t(label))
                                        .size(11.0)
                                        .color(p.text_dim),
                                );
                                let text =
                                    egui::Label::new(RichText::new(value).size(12.5).color(p.text));
                                let response = ui.add(if compact {
                                    text.wrap()
                                } else {
                                    text.truncate()
                                });
                                response.on_hover_text(full);
                            };
                        let width = ui.available_width();
                        if width < 480. {
                            ui.spacing_mut().item_spacing.y = 2.;
                            for field in fields {
                                show(ui, field, true);
                                ui.add_space(3.);
                            }
                        } else {
                            ui.horizontal(|ui| {
                                ui.spacing_mut().item_spacing.x = 16.;
                                let usable = width - 2. * ui.spacing().item_spacing.x;
                                for (field, fraction) in fields.into_iter().zip([0.40, 0.40, 0.20])
                                {
                                    ui.allocate_ui_with_layout(
                                        vec2(usable * fraction, 32.),
                                        Layout::top_down(Align::Min),
                                        |ui| {
                                            ui.set_width(usable * fraction);
                                            ui.spacing_mut().item_spacing.y = 2.;
                                            show(ui, field, false);
                                        },
                                    );
                                }
                            });
                        }
                        self.draw_task_activity(ui, &t, &p);
                    });

                if expanded {
                    draw_divider(ui, &p);
                    Frame::none()
                        .fill(p.panel)
                        .rounding(Rounding {
                            sw: 9.,
                            se: 9.,
                            ..Default::default()
                        })
                        .inner_margin(Margin::symmetric(14., 12.))
                        .show(ui, |ui| {
                            ui.set_width(ui.available_width());
                            ui.spacing_mut().item_spacing.y = 6.;
                            self.task_detail(ui, &t, &p);
                        });
                }
            });
        if run {
            self.activate_task(id);
        }
        if toggle {
            self.confirming_delete = None;
            self.selected = if self.selected == Some(id) {
                None
            } else {
                Some(id)
            };
        }
    }
}

#[derive(Clone, Copy)]
enum IconGlyph {
    Play,
    Pause,
    Retry,
    Settings,
    Working,
    ChevronDown,
    ChevronUp,
}

fn icon_action_button(
    ui: &mut Ui,
    p: &Palette,
    enabled: bool,
    glyph: IconGlyph,
    tooltip: &str,
) -> bool {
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
    let c = rect.center();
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
            let points: Vec<_> = (0..20).map(|i| c + egui::Vec2::angled(
                0.5 + i as f32 * 5.1 / 19.) * 5.3).collect();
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
        IconGlyph::Working => {
            let angle = ui.input(|input| input.time) as f32 * 3.;
            let points: Vec<_> = (0..20).map(|i| c + egui::Vec2::angled(angle + i as f32 * 4.5 / 19.) * 5.).collect();
            pen.add(egui::Shape::line(points, Stroke::new(1.5_f32, fg)));
        }
        IconGlyph::ChevronDown => {
            let s = Stroke::new(1.6_f32, fg);
            pen.line_segment([pos2(c.x - 4.5, c.y - 2.0), pos2(c.x, c.y + 2.6)], s);
            pen.line_segment([pos2(c.x, c.y + 2.6), pos2(c.x + 4.5, c.y - 2.0)], s);
        }
        IconGlyph::ChevronUp => {
            let s = Stroke::new(1.6_f32, fg);
            pen.line_segment([pos2(c.x - 4.5, c.y + 2.0), pos2(c.x, c.y - 2.6)], s);
            pen.line_segment([pos2(c.x, c.y - 2.6), pos2(c.x + 4.5, c.y + 2.0)], s);
        }
    }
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
        app.remove_account(second_id);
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
            at: crate::desktop_settings::now_ms(), task: "saved".into(), file: "edit.txt".into(),
            action: "notice".into(), ok: true, detail: "final cleanup".into(),
        }).unwrap();
        app.background_update();
        let saved = app.state_for_shutdown();
        assert_eq!(saved.tasks[0].status, Status::Monitoring);
        assert_eq!(saved.logs.last().unwrap().detail, "final cleanup");
        assert!(!app.manager.active());
        assert!(!app.restore_tasks);
    }

    struct ExperimentalSettings {
        app: App,
        ctx: Context,
        logo: TextureHandle,
        output: egui::FullOutput,
    }

    impl ExperimentalSettings {
        fn new() -> Self {
            let mut app = App::new(None);
            app.tab = Tab::Settings;
            app.lang = crate::i18n::Lang::En;
            let ctx = Context::default();
            let logo = ctx.load_texture("test-logo", egui::ColorImage::example(), Default::default());
            let mut view = Self { app, ctx, logo, output: Default::default() };
            view.frame(Vec::new());
            view
        }

        fn frame(&mut self, events: Vec<egui::Event>) {
            let input = egui::RawInput {
                screen_rect: Some(Rect::from_min_size(egui::Pos2::ZERO, vec2(1040.0, 1080.0))),
                events,
                ..Default::default()
            };
            self.output = self.ctx.run(input, |ctx| self.app.ui(ctx, &self.logo));
        }

        fn text(&self, label: &str) -> Option<egui::Pos2> {
            self.output.shapes.iter().find_map(|shape| match &shape.shape {
                egui::Shape::Text(text) if text.galley.text() == label => {
                    Some(text.visual_bounding_rect().center())
                }
                _ => None,
            })
        }

        fn wait_for(&mut self, label: &str) -> egui::Pos2 {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
            loop {
                if let Some(point) = self.text(label) {
                    return point;
                }
                assert!(std::time::Instant::now() < deadline, "missing UI control: {label}");
                std::thread::sleep(std::time::Duration::from_millis(5));
                self.frame(Vec::new());
            }
        }

        fn click(&mut self, label: &str) {
            let point = self.wait_for(label);
            self.click_at(point);
        }

        fn click_at(&mut self, point: egui::Pos2) {
            self.frame(vec![egui::Event::PointerMoved(point), Self::pointer(point, true)]);
            self.frame(vec![Self::pointer(point, false)]);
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
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--nocapture"])
            .env("XDG_CONFIG_HOME", dir.path())
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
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
            let root = crate::session::config_dir();
            let exports = std::fs::read_dir(root).map(|entries| entries.filter_map(Result::ok)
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
            let toggle = view.wait_for("Off");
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
            view.wait_for("On");
            assert!(policy.current().snapshot.enabled);
            assert_eq!(policy.current().snapshot.revision, 1);
            drop(view);
            let mut reopened = ExperimentalSettings::new();
            reopened.wait_for("On");
            assert!(reopened.text("Confirm enable").is_none());

            reopened.click("On");
            reopened.wait_for("Off");
            assert!(!policy.current().snapshot.enabled);
            assert_eq!(policy.current().snapshot.revision, 2);
            reopened.click("Off");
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
            view.click("Off");
            view.wait_for("Confirm enable");
            // The default Cancel focus handles Enter, then focus returns to the switch.
            view.press(egui::Key::Enter, egui::Modifiers::NONE);
            view.frame(Vec::new());
            assert!(view.text("Off").is_some());
            assert!(view.text("Confirm enable").is_none());
            view.press(egui::Key::Enter, egui::Modifiers::NONE);
            view.wait_for("Confirm enable");
            view.click_at(logs_tab);
            view.frame(Vec::new());
            assert!(view.app.tab == Tab::Settings);
            assert!(view.text("Confirm enable").is_none());

            view.click("Off");
            view.press(egui::Key::Escape, egui::Modifiers::NONE);
            view.frame(Vec::new());
            assert!(view.text("Confirm enable").is_none());
            view.click("Off");
            view.click("Cancel");
            view.frame(Vec::new());
            assert!(view.text("Confirm enable").is_none());

            view.click("Off");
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
            view.wait_for("On");
            let read = crate::name_experiment::NamePolicySource::default().current();
            assert_eq!(read.snapshot.revision, 10);
            assert!(read.snapshot.enabled);
        });
    }

    #[test]
    fn task2_review_hidden_desktop_drains_save_without_drawing() {
        in_isolated_experimental_settings("task2_review_hidden_desktop_drains_save_without_drawing", || {
            let mut view = ExperimentalSettings::new();
            view.click("Off");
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
            view.wait_for("Off");
            // Make the real destination unreadable as a file after the initial read.
            std::fs::create_dir(&path).unwrap();
            view.click("Off");
            view.click("Confirm enable");
            view.wait_for("Could not save name compatibility settings.");
            assert!(view.text("Off").is_some());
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
            assert!(view.text("On").is_none());
            assert!(view.text("Off").is_none());
            assert!(pending.exists());
            view.click("Recheck save");
            view.wait_for("On");
            assert!(!pending.exists());
            assert!(crate::name_experiment::NamePolicySource::default().current().snapshot.enabled);
        });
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
            at: crate::desktop_settings::now_ms(), task: "FNDrive".into(),
            file: "song.flac".into(), action: "dl".into(), ok: true,
            detail: "按需文件已下载到本地缓存".into(),
        }).unwrap();
        app.pump_channels();
        assert_eq!(app.log_page, 0);
        assert_eq!(app.st.logs.len(), 1);
        assert_eq!(app.st.logs[0].file, "song.flac");
        app.pump_channels();
        assert_eq!(app.st.logs.len(), 1);
        let reloaded = App::new(None);
        assert_eq!(reloaded.st.logs.len(), 1);
        assert_eq!(reloaded.st.logs[0].action, "dl");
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
