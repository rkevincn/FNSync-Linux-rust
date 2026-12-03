use super::*;

impl App {
    pub(super) fn logs_page(&mut self, ui: &mut egui::Ui, p: &Palette) {
        let retention = i18n::tf(
            self.lang,
            "ui.retention",
            &[
                ("days", &self.st.settings.log_retention_days.to_string()),
                ("entries", &self.st.settings.log_retention_count.to_string()),
            ],
        );
        let has_filter = !self.log_filter.is_empty()
            || !self.log_filter_task.is_empty()
            || self.log_filter_event.is_some()
            || self.log_filter_status.is_some();

        let mut reset_filters = false;
        page_header(ui, p, &self.t("nav.syncLogs"), Some(&retention), |ui| {
            if has_filter
                && secondary_button(ui, p, self.t("ui.resetFilters"), vec2(0.0, 30.0)).clicked()
            {
                reset_filters = true;
            }
        });
        if reset_filters {
            self.log_filter.clear();
            self.log_filter_task.clear();
            self.log_filter_event = None;
            self.log_filter_status = None;
            self.log_page = 0;
        }

        let filters_before = (
            self.log_filter.clone(),
            self.log_filter_task.clone(),
            self.log_filter_event.clone(),
            self.log_filter_status,
        );
        panel_frame(p).show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal_wrapped(|ui| {
                ui.spacing_mut().item_spacing = vec2(10.0, 8.0);
                let hint_filter = self.t("log.searchHint");
                ui.add(
                    egui::TextEdit::singleline(&mut self.log_filter)
                        .hint_text(RichText::new(hint_filter).color(p.text_dim))
                        .margin(egui::Margin::symmetric(10.0, 6.0))
                        .desired_width(190.0),
                );
                let mut tasks: Vec<String> = self.st.logs.iter().map(|e| e.task.clone()).collect();
                tasks.sort();
                tasks.dedup();
                egui::ComboBox::from_id_salt("log-task")
                    .selected_text(if self.log_filter_task.is_empty() {
                        self.t("log.filter.task")
                    } else {
                        self.log_filter_task.clone()
                    })
                    .show_ui(ui, |ui| {
                        let all = self.t("log.filter.task");
                        if ui
                            .selectable_label(self.log_filter_task.is_empty(), &all)
                            .clicked()
                        {
                            self.log_filter_task.clear();
                        }
                        for task in tasks {
                            let active = self.log_filter_task == task;
                            if ui.selectable_label(active, &task).clicked() {
                                self.log_filter_task = task;
                            }
                        }
                    });
                let mut events: Vec<String> =
                    self.st.logs.iter().map(|e| e.action.clone()).collect();
                events.sort();
                events.dedup();
                egui::ComboBox::from_id_salt("log-event")
                    .selected_text(
                        self.log_filter_event
                            .as_deref()
                            .map(|action| self.event_label(action))
                            .unwrap_or_else(|| self.t("log.filter.event")),
                    )
                    .show_ui(ui, |ui| {
                        let all = self.t("log.filter.event");
                        if ui
                            .selectable_label(self.log_filter_event.is_none(), &all)
                            .clicked()
                        {
                            self.log_filter_event = None;
                        }
                        for action in events {
                            let active = self.log_filter_event.as_deref() == Some(action.as_str());
                            if ui
                                .selectable_label(active, self.event_label(&action))
                                .clicked()
                            {
                                self.log_filter_event = Some(action);
                            }
                        }
                    });
                let all = self.t("log.filter.status");
                egui::ComboBox::from_id_salt("log-status")
                    .selected_text(
                        self.log_filter_status
                            .map(|s| self.t(s.label()))
                            .unwrap_or_else(|| all.clone()),
                    )
                    .show_ui(ui, |ui| {
                        ui.selectable_value(&mut self.log_filter_status, None, all);
                        for status in LogStatus::ALL {
                            let label = self.t(status.label());
                            ui.selectable_value(&mut self.log_filter_status, Some(status), label);
                        }
                    });
            });
        });
        if filters_before
            != (
                self.log_filter.clone(),
                self.log_filter_task.clone(),
                self.log_filter_event.clone(),
                self.log_filter_status,
            )
        {
            self.log_page = 0;
        }
        ui.add_space(10.0);

        let needle = self.log_filter.to_lowercase();
        let mut matched: Vec<&LogEntry> = self
            .st
            .logs
            .iter()
            .rev()
            .filter(|entry| {
                needle.is_empty()
                    || entry.file.to_lowercase().contains(&needle)
                    || entry.task.to_lowercase().contains(&needle)
                    || entry.detail.to_lowercase().contains(&needle)
            })
            .filter(|entry| self.log_filter_task.is_empty() || entry.task == self.log_filter_task)
            .filter(|entry| {
                self.log_filter_event
                    .as_deref()
                    .map_or(true, |a| a == entry.action)
            })
            .filter(|entry| {
                self.log_filter_status.is_none() || Some(entry.status()) == self.log_filter_status
            })
            .collect();
        let total = matched.len();
        const PAGE: usize = 100;
        let pages = total.div_ceil(PAGE).max(1);
        self.log_page = self.log_page.min(pages - 1);
        let first = self.log_page * PAGE;
        matched.truncate((first + PAGE).min(total));
        let rows = matched.iter().skip(first).copied();

        egui::Frame::none()
            .fill(p.card)
            .stroke(Stroke::new(1.0_f32, p.border))
            .rounding(egui::Rounding::same(10.0))
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 0.0;
                if ui.available_width() < 580.0 {
                    egui::Frame::none()
                        .inner_margin(egui::Margin::symmetric(14.0, 10.0))
                        .show(ui, |ui| {
                            let mut empty = true;
                            for (idx, entry) in rows.enumerate() {
                                if !empty {
                                    ui.add_space(6.0);
                                    draw_divider(ui, p);
                                    ui.add_space(6.0);
                                }
                                empty = false;
                                ui.horizontal(|ui| {
                                    let badge_width = ui
                                        .painter()
                                        .layout_no_wrap(
                                            self.t(entry.status().label()),
                                            egui::FontId::proportional(11.),
                                            p.text,
                                        )
                                        .size()
                                        .x
                                        + 16.;
                                    ui.add_sized(
                                        vec2(
                                            (ui.available_width() - badge_width - 12.).max(20.),
                                            22.,
                                        ),
                                        egui::Label::new(
                                            RichText::new(&entry.task).strong().color(p.text),
                                        )
                                        .truncate(),
                                    )
                                    .on_hover_text(&entry.task);
                                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                        status_badge(ui, p, self.lang, entry);
                                    });
                                });
                                if !entry.file.is_empty() {
                                    ui.label(
                                        RichText::new(&entry.file)
                                            .size(12.5)
                                            .color(p.text_secondary),
                                    );
                                }
                                ui.horizontal_wrapped(|ui| {
                                    ui.label(
                                        RichText::new(fmt_time(entry.at))
                                            .monospace()
                                            .size(11.5)
                                            .color(p.text_dim),
                                    );
                                    ui.label(
                                        RichText::new(self.event_label(&entry.action))
                                            .size(11.5)
                                            .color(p.text_dim),
                                    );
                                });
                                details(ui, p, self.lang, entry, first + idx);
                            }
                            if empty {
                                ui.add_space(28.0);
                                ui.vertical_centered(|ui| {
                                    ui.label(
                                        RichText::new(self.t("log.noLogs"))
                                            .size(13.5)
                                            .color(p.text_dim),
                                    );
                                });
                                ui.add_space(28.0);
                            }
                        });
                } else {
                    let usable = (ui.available_width() - 28.0 - 4.0 * 10.0).max(200.0);
                    let status_width = LogStatus::ALL
                        .into_iter()
                        .map(|status| {
                            ui.painter()
                                .layout_no_wrap(
                                    self.t(status.label()),
                                    egui::FontId::proportional(11.),
                                    p.text,
                                )
                                .size()
                                .x
                                + 16.
                        })
                        .fold(72., f32::max);
                    let remaining = (usable - status_width).max(120.);
                    let widths = [
                        remaining * 0.24,
                        remaining * 0.18,
                        remaining * 0.34,
                        remaining * 0.24,
                        status_width,
                    ];
                    egui::Frame::none()
                        .fill(p.panel)
                        .rounding(egui::Rounding {
                            nw: 9.0,
                            ne: 9.0,
                            ..Default::default()
                        })
                        .inner_margin(egui::Margin::symmetric(14.0, 9.0))
                        .show(ui, |ui| {
                            ui.set_width(ui.available_width());
                            ui.horizontal(|ui| {
                                ui.spacing_mut().item_spacing.x = 10.0;
                                for (key, width) in [
                                    "log.time",
                                    "log.task",
                                    "log.fileName",
                                    "log.event",
                                    "log.status",
                                ]
                                .into_iter()
                                .zip(widths)
                                {
                                    ui.allocate_ui_with_layout(
                                        vec2(width, 20.0),
                                        Layout::left_to_right(Align::Center),
                                        |ui| {
                                            ui.set_min_size(vec2(width, 20.0));
                                            ui.set_max_width(width);
                                            ui.add(
                                                egui::Label::new(
                                                    RichText::new(self.t(key))
                                                        .size(12.0)
                                                        .strong()
                                                        .color(p.text_dim),
                                                )
                                                .truncate(),
                                            );
                                        },
                                    );
                                }
                            });
                        });
                    draw_divider(ui, p);
                    let mut rows = rows.peekable();
                    if rows.peek().is_none() {
                        ui.add_space(34.0);
                        ui.vertical_centered(|ui| {
                            ui.label(
                                RichText::new(self.t("log.noLogs"))
                                    .size(13.5)
                                    .color(p.text_dim),
                            );
                        });
                        ui.add_space(34.0);
                    }
                    for (idx, entry) in rows.enumerate() {
                        if idx > 0 {
                            draw_divider(ui, p);
                        }
                        let row_bg = if idx % 2 == 1 {
                            p.panel.linear_multiply(0.45)
                        } else {
                            p.card
                        };
                        egui::Frame::none()
                            .fill(row_bg)
                            .inner_margin(egui::Margin::symmetric(14.0, 7.0))
                            .show(ui, |ui| {
                                ui.set_width(ui.available_width());
                                ui.horizontal(|ui| {
                                    ui.spacing_mut().item_spacing.x = 10.0;
                                    let time_str = fmt_time(entry.at);
                                    ui.allocate_ui_with_layout(
                                        vec2(widths[0], 22.0),
                                        Layout::left_to_right(Align::Center),
                                        |ui| {
                                            ui.set_min_size(vec2(widths[0], 22.0));
                                            ui.set_max_width(widths[0]);
                                            ui.add(
                                                egui::Label::new(
                                                    RichText::new(&time_str)
                                                        .monospace()
                                                        .size(11.5)
                                                        .color(p.text_dim),
                                                )
                                                .truncate(),
                                            )
                                            .on_hover_text(&time_str);
                                        },
                                    );
                                    ui.allocate_ui_with_layout(
                                        vec2(widths[1], 22.0),
                                        Layout::left_to_right(Align::Center),
                                        |ui| {
                                            ui.set_min_size(vec2(widths[1], 22.0));
                                            ui.set_max_width(widths[1]);
                                            ui.add(
                                                egui::Label::new(
                                                    RichText::new(&entry.task)
                                                        .size(12.5)
                                                        .color(p.text),
                                                )
                                                .truncate(),
                                            )
                                            .on_hover_text(&entry.task);
                                        },
                                    );
                                    ui.allocate_ui_with_layout(
                                        vec2(widths[2], 22.0),
                                        Layout::left_to_right(Align::Center),
                                        |ui| {
                                            ui.set_min_size(vec2(widths[2], 22.0));
                                            ui.set_max_width(widths[2]);
                                            ui.add(
                                                egui::Label::new(
                                                    RichText::new(&entry.file)
                                                        .size(12.5)
                                                        .color(p.text_secondary),
                                                )
                                                .truncate(),
                                            )
                                            .on_hover_text(&entry.file);
                                        },
                                    );
                                    let ev = self.event_label(&entry.action);
                                    let ev_tip = if entry.detail.is_empty() {
                                        ev.clone()
                                    } else {
                                        format!("{ev} · {}", entry.detail)
                                    };
                                    ui.allocate_ui_with_layout(
                                        vec2(widths[3], 22.0),
                                        Layout::left_to_right(Align::Center),
                                        |ui| {
                                            ui.set_min_size(vec2(widths[3], 22.0));
                                            ui.set_max_width(widths[3]);
                                            ui.add(
                                                egui::Label::new(
                                                    RichText::new(&ev).size(12.0).color(p.text),
                                                )
                                                .truncate(),
                                            )
                                            .on_hover_text(&ev_tip);
                                        },
                                    );
                                    ui.allocate_ui_with_layout(
                                        vec2(widths[4], 22.0),
                                        Layout::left_to_right(Align::Center),
                                        |ui| {
                                            ui.set_min_size(vec2(widths[4], 22.0));
                                            ui.set_max_width(widths[4]);
                                            status_badge(ui, p, self.lang, entry);
                                        },
                                    );
                                });
                                details(ui, p, self.lang, entry, first + idx);
                            });
                    }
                }
            });
        if total > PAGE {
            ui.add_space(10.0);
            ui.horizontal(|ui| {
                let shown_from = if total == 0 { 0 } else { first + 1 };
                let shown_to = (first + PAGE).min(total);
                ui.label(
                    RichText::new(i18n::tf(
                        self.lang,
                        "ui.logCount",
                        &[
                            ("total", &total.to_string()),
                            ("from", &shown_from.to_string()),
                            ("to", &shown_to.to_string()),
                        ],
                    ))
                    .size(12.0)
                    .color(p.text_dim),
                );
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if ui
                        .add_enabled_ui(self.log_page + 1 < pages, |ui| {
                            secondary_button(ui, p, self.t("ui.nextPage"), vec2(0.0, 28.0))
                        })
                        .inner
                        .clicked()
                    {
                        self.log_page += 1;
                    }
                    ui.label(
                        RichText::new(i18n::tf(
                            self.lang,
                            "ui.pageIndicator",
                            &[
                                ("page", &(self.log_page + 1).to_string()),
                                ("pages", &pages.to_string()),
                            ],
                        ))
                        .size(12.0)
                        .color(p.text_secondary),
                    );
                    if ui
                        .add_enabled_ui(self.log_page > 0, |ui| {
                            secondary_button(ui, p, self.t("ui.previousPage"), vec2(0.0, 28.0))
                        })
                        .inner
                        .clicked()
                    {
                        self.log_page -= 1;
                    }
                });
            });
        }
    }

    fn event_label(&self, action: &str) -> String {
        let key = match action {
            "md" => Some("log.metaCreate"),
            "up" => Some("log.uploaded"),
            "dl" => Some("log.downloaded"),
            "del" => Some("log.deleted"),
            "skip" => Some("log.skipped"),
            "free" => Some("log.freed"),
            "conflict" => Some("log.conflict"),
            "error" => Some("log.error"),
            "pin" => Some("log.pinned"),
            "unpin" => Some("log.unpinned"),
            "kept-remote" => Some("log.keptRemote"),
            "kept-dir" => Some("log.keptDirectory"),
            "notice" => Some("log.notice"),
            _ => None,
        };
        key.map(|k| self.t(k)).unwrap_or_else(|| action.to_owned())
    }
}

fn status_badge(ui: &mut egui::Ui, p: &Palette, lang: Lang, entry: &LogEntry) {
    let status = entry.status();
    let (fg, bg) = match status {
        LogStatus::Completed => (p.ok, p.ok_soft),
        LogStatus::Skipped => (p.text_secondary, p.panel),
        LogStatus::Conflict => (p.warn, p.warn_soft),
        LogStatus::Preserved | LogStatus::Notice => (p.accent_text, p.accent_soft),
        LogStatus::Failed => (p.danger, p.danger_soft),
    };
    pill(ui, &i18n::t(lang, status.label()), fg, bg);
}

fn details(ui: &mut egui::Ui, p: &Palette, lang: Lang, entry: &LogEntry, row: usize) {
    if entry.detail.is_empty() {
        return;
    }
    egui::CollapsingHeader::new(
        RichText::new(i18n::t(lang, "log.details"))
            .size(11.)
            .color(p.text_secondary),
    )
    .id_salt((
        "log-detail",
        entry.at,
        &entry.task,
        &entry.file,
        &entry.action,
        row,
    ))
    .default_open(entry.status() == LogStatus::Failed)
    .show(ui, |ui| {
        ui.add(
            egui::Label::new(
                RichText::new(&entry.detail)
                    .size(12.)
                    .color(p.text_secondary),
            )
            .wrap()
            .selectable(true),
        );
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    fn texts(shape: &egui::epaint::Shape, output: &mut Vec<String>) {
        match shape {
            egui::epaint::Shape::Text(t) => output.push(t.galley.job.text.clone()),
            egui::epaint::Shape::Vec(v) => v.iter().for_each(|s| texts(s, output)),
            _ => {}
        }
    }
    fn history() -> Vec<LogEntry> {
        serde_json::from_value(serde_json::json!([
            {"at":1,"task":"Fixture","file":"upload.txt","action":"up","ok":true,"detail":"done"},
            {"at":2,"task":"Fixture","file":"filtered.txt","action":"skip","ok":true,"detail":"filter rule"},
            {"at":3,"task":"Fixture","file":"conflict.txt","action":"conflict","ok":true,"detail":"Both copies retained"},
            {"at":4,"task":"Fixture","file":"original.txt","action":"kept-remote","ok":true,"detail":"NAS original retained"},
            {"at":5,"task":"Fixture","file":"notice.txt","action":"notice","ok":true,"detail":"Informational notice"},
            {"at":6,"task":"Fixture","file":"failed.txt","action":"up","ok":false,"detail":"Content verification failed"}
        ])).unwrap()
    }
    fn render(app: &mut App, width: f32, dark: bool) -> String {
        let ctx = egui::Context::default();
        let palette = Palette::for_dark(dark);
        palette.apply(&ctx);
        let mut output = Default::default();
        for _ in 0..3 {
            output = ctx.run(
                egui::RawInput {
                    screen_rect: Some(egui::Rect::from_min_size(
                        egui::Pos2::ZERO,
                        vec2(width, 1000.),
                    )),
                    ..Default::default()
                },
                |ctx| {
                    egui::CentralPanel::default().show(ctx, |ui| app.logs_page(ui, &palette));
                },
            );
        }
        let mut labels = Vec::new();
        for shape in output.shapes {
            texts(&shape.shape, &mut labels);
        }
        labels.join("\n")
    }
    #[test]
    fn log_status_filter_search_and_failure_reason_use_the_record_outcome() {
        let mut app = App::new(None);
        app.lang = Lang::En;
        app.st.logs = history();
        for (status, file) in [
            (LogStatus::Completed, "upload.txt"),
            (LogStatus::Skipped, "filtered.txt"),
            (LogStatus::Conflict, "conflict.txt"),
            (LogStatus::Preserved, "original.txt"),
            (LogStatus::Notice, "notice.txt"),
            (LogStatus::Failed, "failed.txt"),
        ] {
            app.log_filter_status = Some(status);
            let rendered = render(&mut app, 1000., true);
            assert!(rendered.contains(file), "{rendered}");
            for other in history().iter().filter(|entry| entry.file != file) {
                assert!(
                    !rendered.contains(&other.file),
                    "unexpected {} in {rendered}",
                    other.file
                );
            }
        }
        app.log_filter_status = None;
        app.log_filter = "verification".into();
        let rendered = render(&mut app, 500., false);
        assert!(
            rendered.contains("Content verification failed"),
            "failure details should be visible by default: {rendered}"
        );
        assert!(!rendered.contains("original.txt"));
    }

    #[test]
    fn log_status_history_distinguishes_nontransfer_outcomes() {
        let mut app = App::new(None);
        app.lang = Lang::En;
        app.st.logs = history();
        for width in [500., 1000.] {
            let rendered = render(&mut app, width, false);
            for label in [
                "Completed",
                "Skipped",
                "Conflict preserved",
                "Original preserved",
                "Notice",
                "Failed",
            ] {
                assert!(rendered.contains(label), "missing {label}: {rendered}");
            }
            assert!(
                !rendered.contains("Success"),
                "nontransfer outcomes must not be called success"
            );
        }
    }
}
