use super::*;

#[cfg(test)]
mod archive_trial;

use super::log_archive::{self, Filter, Span, TaskFilter};
use std::sync::{Arc, atomic::{AtomicBool, Ordering}, mpsc};

const PAGE: usize = 100;

struct CachedPage {
    span: Span,
    filter: Filter,
    page: usize,
    total: usize,
    records: Vec<LogEntry>,
}

struct PendingPage {
    span: Span,
    filter: Filter,
    page: usize,
    cancelled: Arc<AtomicBool>,
    result: mpsc::Receiver<Result<CachedPage, String>>,
}

impl Drop for PendingPage {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Relaxed);
    }
}

#[derive(Default)]
pub(super) struct LogIndex {
    rows: Vec<usize>,
    tasks: Vec<(TaskFilter, String)>,
    task_key: Option<(Option<Span>, usize, Lang, u64)>,
    key: Option<(usize, Filter)>,
    cached_page: Option<CachedPage>,
    pending: Option<PendingPage>,
}

impl LogIndex {
    pub(super) fn invalidate(&mut self) {
        self.key = None;
        self.task_key = None;
        self.cached_page = None;
        self.pending = None;
    }
}

impl App {
    fn log_filter(&self) -> Filter {
        let minute = crate::desktop_settings::now_ms() / 60_000 * 60_000;
        Filter {
            search: self.log_filter.to_lowercase(),
            task: self.log_filter_task.clone(),
            event: self.log_filter_event.clone(),
            status: self.log_filter_status,
            since: self.log_filter_days.map(|days| minute.saturating_sub(days * 86_400_000)),
        }
    }

    fn index_log_tasks(&mut self) {
        use std::hash::{Hash,Hasher};
        let mut task_names=std::collections::hash_map::DefaultHasher::new();
        for task in &self.st.tasks {task.id.hash(&mut task_names);task.name.hash(&mut task_names);}
        let key = (self.log_archive.span(), self.st.logs.len(), self.lang,task_names.finish());
        if self.log_index.task_key == Some(key) {
            return;
        }
        let mut names = std::collections::BTreeMap::new();
        if let Some(span) = key.0.filter(|_| self.log_archive.unavailable.is_none()) {
            match log_archive::task_names(&session::state_path("tasks.json"), span) {
                Ok(tasks) => names = tasks,
                Err(error) => self.log_archive.unavailable = Some(error),
            }
        }
        for entry in self.st.logs.iter().filter(|entry| entry.sync_event().is_some()) {
            names.insert(TaskFilter::for_entry(entry), entry.task.clone());
        }
        for task in &self.st.tasks {
            names.insert(TaskFilter::Id(task.id),task.name.clone());
        }
        if self.log_filter_task.as_ref().is_some_and(|key| !names.contains_key(key)
            && !matches!(key,log_archive::TaskFilter::Id(id) if self.st.tasks.iter().any(|task|task.id==*id))) {
            self.log_filter_task = None;
            self.log_page = 0;
        }
        self.log_index.tasks = names.into_iter().map(|(key, name)| {
            let label = match &key {
                TaskFilter::Id(id) => format!("{name} (#{id})"),
                TaskFilter::LegacyName(_) => format!("{name} ({})", self.t("log.legacyTask")),
            };
            (key, label)
        }).collect();
        self.log_index.tasks.sort_by(|a, b| a.1.cmp(&b.1));
        self.log_index.task_key = Some(key);
    }

    fn index_logs(&mut self, filter: Filter) {
        let len = self.st.logs.len();
        if self.log_index.key.as_ref().is_some_and(|key| key.0 == len && key.1 == filter) {
            return;
        }
        self.log_index.rows = self.st.logs.iter().enumerate()
            .filter_map(|(index, entry)| filter.matches(entry).then_some(index)).collect();
        self.log_index.rows.sort_unstable_by_key(|&i| std::cmp::Reverse((self.st.logs[i].at, i)));
        self.log_index.key = Some((len, filter));
    }

    #[cfg(test)]
    pub(super) fn log_page_records(&mut self, filter: Filter) -> (usize, Vec<LogEntry>) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if let Some(rows) = self.poll_log_page(filter.clone()) { return rows; }
            assert!(std::time::Instant::now() < deadline, "log page timed out");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    fn poll_log_page(&mut self, filter: Filter) -> Option<(usize, Vec<LogEntry>)> {
        let span = self.log_archive.span().filter(|_| self.log_archive.unavailable.is_none());
        let page = self.log_page;
        if self.log_index.pending.as_ref().is_some_and(|job|
            Some(job.span) != span || job.filter != filter || job.page != page
        ) {
            self.log_index.pending = None;
        }
        if let Some(job) = &self.log_index.pending {
            let result = match job.result.try_recv() {
                Ok(result) => result,
                Err(mpsc::TryRecvError::Empty) => return None,
                Err(mpsc::TryRecvError::Disconnected) => Err("Log query stopped".into()),
            };
            self.log_index.pending = None;
            match result {
                Ok(result) => {
                    self.log_page = result.page;
                    self.log_index.cached_page = Some(result);
                }
                Err(error) => {
                    self.log_archive.unavailable = Some(error);
                    self.log_index.invalidate();
                }
            }
        }
        if let Some(span) = span.filter(|_| self.log_archive.unavailable.is_none()) {
            let cached = self.log_index.cached_page.as_ref()
                .filter(|entry| entry.span == span && entry.filter == filter);
            if let Some(entry) = cached.filter(|entry| entry.page == self.log_page) {
                return Some((entry.total, entry.records.clone()));
            }
            let total = cached.map(|entry| entry.total);
            let path = session::state_path("tasks.json");
            let tail = self.st.logs.clone();
            let cancelled = Arc::new(AtomicBool::new(false));
            let (sender, result) = mpsc::channel();
            self.log_index.pending = Some(PendingPage {
                span, filter: filter.clone(), page, cancelled: cancelled.clone(), result,
            });
            std::thread::spawn(move || {
                let result = if tail.is_empty() {
                    log_archive::query_page(&path, span, &filter, page, PAGE, total, Some(cancelled))
                } else {
                    // A failed task-file publication may leave an unsaved tail.
                    log_archive::restore(&path, span).map(|mut records| {
                        records.extend(tail);
                        records.retain(|entry| filter.matches(entry));
                        records.reverse();
                        records.sort_by_key(|entry| std::cmp::Reverse(entry.at));
                        let total = records.len();
                        let page = page.min(total.div_ceil(PAGE).saturating_sub(1));
                        (total, page, records.into_iter().skip(page * PAGE).take(PAGE).collect())
                    })
                };
                let _ = sender.send(result.map(|(total, page, records)| CachedPage {
                    span, filter, page, total, records,
                }));
            });
            return None;
        }
        self.index_logs(filter);
        let rows = &self.log_index.rows;
        let total = rows.len();
        self.log_page = self.log_page.min(total.div_ceil(PAGE).saturating_sub(1));
        let first = self.log_page * PAGE;
        let records = rows[first..(first + PAGE).min(total)].iter()
            .map(|&index| self.st.logs[index].clone()).collect();
        Some((total, records))
    }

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
            || self.log_filter_task.is_some()
            || self.log_filter_event.is_some()
            || self.log_filter_status.is_some()
            || self.log_filter_days.is_some();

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
            self.log_filter_task = None;
            self.log_filter_event = None;
            self.log_filter_status = None;
            self.log_filter_days = None;
            self.log_page = 0;
        }

        self.index_log_tasks();
        if let Some(error) = self.log_archive.unavailable.clone() {
            ui.horizontal_wrapped(|ui| {
                ui.colored_label(p.warn, self.t("log.archiveUnavailable")).on_hover_text(error);
                if ui.button(self.t("lifecycle.retry")).clicked() {
                    self.log_archive.retry(&session::state_path("tasks.json"));
                    self.log_index.invalidate();
                    if self.log_archive.unavailable.is_none() {
                        self.save_tasks();
                        self.index_log_tasks();
                    }
                }
            });
        }
        let filters_before = self.log_filter();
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
                let all = self.t("log.filter.task");
                let selected = self.log_index.tasks.iter()
                    .find(|(key, _)| self.log_filter_task.as_ref() == Some(key))
                    .map(|(_, label)| label.clone())
                    .unwrap_or_else(|| all.clone());
                egui::ComboBox::from_id_salt("log-task")
                    .selected_text(selected)
                    .show_ui(ui, |ui| {
                        if ui.selectable_label(self.log_filter_task.is_none(), all).clicked() {
                            self.log_filter_task = None;
                        }
                        for (key, label) in &self.log_index.tasks {
                            let active = self.log_filter_task.as_ref() == Some(key);
                            if ui.selectable_label(active, label).clicked() {
                                self.log_filter_task = Some(key.clone());
                            }
                        }
                    });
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
                        for event in crate::model::SyncLogEvent::ALL {
                            let action = event.action();
                            let active = self.log_filter_event.as_deref() == Some(action);
                            if ui
                                .selectable_label(active, self.t(event.label()))
                                .clicked()
                            {
                                self.log_filter_event = Some(action.into());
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
                let time_filters = [
                    (None, "log.filter.time"),
                    (Some(1), "log.period.day"),
                    (Some(7), "log.period.week"),
                    (Some(30), "log.period.month"),
                ];
                let time_label = time_filters.iter().find(|(days, _)| *days == self.log_filter_days)
                    .map_or("log.filter.time", |(_, key)| *key);
                egui::ComboBox::from_id_salt("log-period")
                    .selected_text(self.t(time_label))
                    .show_ui(ui, |ui| {
                        for (days, key) in time_filters {
                            let label = self.t(key);
                            ui.selectable_value(&mut self.log_filter_days, days, label);
                        }
                    });
            });
        });
        let filter = self.log_filter();
        if filters_before != filter {
            self.log_page = 0;
        }
        ui.add_space(10.0);

        let empty_label = if filter == Filter::default() { "log.noLogs" } else { "log.noMatches" };
        let Some((total, records)) = self.poll_log_page(filter) else {
            ui.vertical_centered(|ui| { ui.spinner(); });
            ui.ctx().request_repaint_after(std::time::Duration::from_millis(16));
            return;
        };
        let pages = total.div_ceil(PAGE).max(1);
        let first = self.log_page * PAGE;
        let rows = records.iter();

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
                                    let badge_width = ui.painter().layout_no_wrap(self.t(entry.status().label()),
                                        egui::FontId::proportional(11.), p.text).size().x + 16.;
                                    ui.add_sized(vec2((ui.available_width() - badge_width - 12.).max(20.), 22.),
                                        egui::Label::new(RichText::new(entry.file_name()).strong().color(p.text)).truncate())
                                        .on_hover_text(&entry.file);
                                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| status_badge(ui, p, self.lang, entry));
                                });
                                if !entry.task.is_empty() {
                                    ui.label(RichText::new(&entry.task).size(12.5).color(p.text_secondary));
                                }
                                ui.horizontal_wrapped(|ui| {
                                    ui.label(RichText::new(fmt_time(entry.at)).monospace().size(11.5).color(p.text_dim));
                                    ui.label(RichText::new(self.event_label(entry.sync_event().unwrap().action())).size(11.5).color(p.text_dim));
                                });
                                details(ui, p, self.lang, entry, first + idx);
                            }
                            if empty {
                                ui.add_space(28.0);
                                ui.vertical_centered(|ui| {
                                    ui.label(
                                        RichText::new(self.t(empty_label))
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
                        remaining * 0.34,
                        remaining * 0.20,
                        remaining * 0.26,
                        status_width,
                        remaining * 0.20,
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
                                    "log.fileName",
                                    "log.task",
                                    "log.time",
                                    "log.status",
                                    "log.event",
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
                                RichText::new(self.t(empty_label))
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
                                    let time = fmt_time(entry.at);
                                    let event = self.event_label(entry.sync_event().unwrap().action());
                                    let event_tip = if entry.detail.is_empty() { event.clone() }
                                        else { format!("{event} · {}", entry.detail) };
                                    let fields = [(entry.file_name(), entry.file.as_str()),
                                        (entry.task.as_str(), entry.task.as_str()), (time.as_str(), time.as_str()),
                                        ("", ""), (event.as_str(), event_tip.as_str())];
                                    for (column, (&width, &(value, tip))) in widths.iter().zip(&fields).enumerate() {
                                        ui.allocate_ui_with_layout(vec2(width, 22.0), Layout::left_to_right(Align::Center), |ui| {
                                            ui.set_min_size(vec2(width, 22.0));
                                            ui.set_max_width(width);
                                            if column == 3 { status_badge(ui, p, self.lang, entry); }
                                            else {
                                                let color = match column { 0 => p.text_secondary, 2 => p.text_dim, _ => p.text };
                                                let text = if column == 2 { RichText::new(value).monospace().size(11.5) }
                                                    else { RichText::new(value).size(12.5) };
                                                ui.add(egui::Label::new(text.color(color)).truncate()).on_hover_text(tip);
                                            }
                                        });
                                    }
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
        crate::model::SyncLogEvent::from_action(action).map(|event| self.t(event.label()))
            .unwrap_or_else(|| action.to_owned())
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
    // These synchronous render tests supply their own in-memory history.
    // A real archive would start an asynchronous query and mix in user rows.
    fn log_fixture() -> App {
        let mut app = App::new(None);
        app.log_archive = Default::default();
        app.st.tasks.clear();
        app
    }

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
    #[test]
    fn official_log_columns_and_seven_events_use_file_names() {
        let mut app = log_fixture();
        app.lang = Lang::ZhCn;
        app.st.logs = ["md", "dl", "del", "renamed", "up", "moved", "error"].into_iter()
            .enumerate().map(|(index, action)| LogEntry {
                task_id: None,
                at: index as i64, task: "日常资料同步".into(), file: format!("folder/file-{index}.txt"),
                action: action.into(), ok: action != "error", detail: "fixture".into(),
            }).collect();
        let rendered = render(&mut app, 1200., false);
        let positions: Vec<_> = ["文件名", "任务", "时间", "状态", "事件"].into_iter()
            .map(|name| rendered.find(&format!("\n{name}\n")).unwrap_or_else(|| panic!("missing column {name}: {rendered}")))
            .collect();
        assert!(positions.windows(2).all(|pair| pair[0] < pair[1]), "column order differs: {rendered}");
        for label in ["下载元数据", "下载", "删除", "重命名", "上传", "移动", "异常", "日常资料同步"] {
            assert!(rendered.lines().any(|line| line == label), "missing {label}: {rendered}");
        }
        assert!(rendered.lines().any(|line| line == "file-0.txt"), "file column must display the basename: {rendered}");
        assert!(!rendered.lines().any(|line| line == "folder/file-0.txt"));
    }

    #[test]
    fn log_event_filter_groups_persisted_rename_aliases() {
        let mut app = log_fixture();
        app.lang = Lang::ZhCn;
        app.st.logs = ["rename", "renamed", "move"].into_iter().enumerate().map(|(index, action)| LogEntry {
            task_id: None,
            at: index as i64, task: "资料".into(), file: format!("entry-{index}.txt"),
            action: action.into(), ok: true, detail: String::new(),
        }).collect();
        app.log_filter_event = Some("rename".into());
        let rendered = render(&mut app, 1000., false);
        assert!(rendered.contains("entry-0.txt") && rendered.contains("entry-1.txt"), "both engines must share the rename filter: {rendered}");
        assert!(!rendered.contains("entry-2.txt"));
    }

    #[test]
    fn log_filter_refreshes_after_same_length_retention_rotation() {
        let mut app = log_fixture();
        app.st.logs = history();
        app.log_filter_task = Some(TaskFilter::for_entry(app.st.logs.last().unwrap()));
        app.index_logs(app.log_filter());
        let initial = app.log_index.rows.len();
        assert!(initial > 0);
        app.st.logs.last_mut().unwrap().task = "replacement-task".into();
        app.log_index.invalidate();
        app.index_logs(app.log_filter());
        assert_eq!(app.log_index.rows.len(), initial - 1);
        app.index_log_tasks();
        assert!(app.log_index.tasks.iter().any(|(key, _)|
            key == &TaskFilter::LegacyName("replacement-task".into())
        ));
    }

    #[test]
    fn sync_log_page_keeps_auxiliary_records_in_the_archive() {
        let mut app = log_fixture();
        app.st.logs = ["up", "free", "pin", "startup-timing"].into_iter().enumerate().map(|(index, action)| LogEntry {
            task_id: None,
            at: index as i64, task: "fixture".into(), file: format!("entry-{index}.txt"),
            action: action.into(), ok: true, detail: "diagnostic".into(),
        }).collect();
        let rendered = render(&mut app, 1000., false);
        assert!(rendered.contains("entry-0.txt"));
        for index in 1..4 { assert!(!rendered.contains(&format!("entry-{index}.txt")), "auxiliary event mixed into file history: {rendered}"); }
        assert_eq!(app.st.logs.len(), 4, "display filtering must preserve the archive");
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
        let mut app = log_fixture();
        app.lang = Lang::En;
        app.st.logs = history();
        for (status, file) in [
            (LogStatus::Completed, "upload.txt"),
            (LogStatus::Conflict, "conflict.txt"),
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
        let mut app = log_fixture();
        app.lang = Lang::En;
        app.st.logs = history();
        for width in [500., 1000.] {
            let rendered = render(&mut app, width, false);
            for label in [
                "Completed",
                "Conflict preserved",
                "Failed",
            ] {
                assert!(rendered.contains(label), "missing {label}: {rendered}");
            }
            for auxiliary in ["filtered.txt", "original.txt", "notice.txt"] {
                assert!(!rendered.contains(auxiliary), "auxiliary row in file history: {rendered}");
            }
            for entry in history().iter().filter(|entry| entry.sync_event().is_none()) {
                assert!(matches!(entry.status(), LogStatus::Skipped | LogStatus::Preserved | LogStatus::Notice));
            }
            assert!(
                !rendered.contains("Success"),
                "nontransfer outcomes must not be called success"
            );
        }
    }
}
