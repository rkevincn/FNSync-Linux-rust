use super::*;
use crate::cache_cleanup::Summary;
use std::{sync::mpsc::{self, Receiver}, time::{Duration, Instant, SystemTime, UNIX_EPOCH}};

#[derive(Clone, Copy)]
pub(super) enum Mode { Inspect, Manual, Automatic }

pub(super) struct CacheCleanupUi {
    primary: bool,
    result: Option<Summary>,
    error: Option<String>,
    pub(super) receiver: Option<Receiver<Result<Summary, String>>>,
    thread: Option<std::thread::JoinHandle<()>>,
    next_automatic: Instant,
}

impl Default for CacheCleanupUi {
    fn default() -> Self { Self { primary: false, result: None, error: None, receiver: None, thread: None, next_automatic: Instant::now() } }
}

impl App {
    pub(crate) fn start_cache_maintenance(&mut self) { self.cache_cleanup.primary = self.screenshot.is_none(); }

    pub(super) fn start_cache_cleanup(&mut self, mode: Mode) {
        if !self.cache_cleanup.primary || self.cache_cleanup.receiver.is_some() || self.shutting_down { return; }
        let ids: Vec<_> = self.st.tasks.iter().map(|task| task.id).collect();
        let roots: Vec<_> = self.st.tasks.iter().map(|task| std::path::PathBuf::from(&task.pc_path)).collect();
        // M-17: the cleanup path is the same canonical directory the
        // background cleanup uses, so different spellings of the same path
        // (symlinks, relative entries) converge on one identity.
        let config = crate::desktop_places::resolved_path(&session::config_dir())
            .unwrap_or_else(session::config_dir);
        // Reject unsafe roots before dispatching any active-cache mutation.
        for root in &roots {
            if let Err(error) = crate::cache_cleanup::validate_task_root(&config, root) {
                self.cache_cleanup.error = Some(error);
                return;
            }
        }
        let mut live = Vec::new();
        if matches!(mode, Mode::Manual) {
            for task in self.st.tasks.iter().filter(|task| task.open_cloud && self.manager.contains(task.id)) {
                let (reply, receive) = mpsc::channel();
                if self.manager.send(task.id, crate::tasks::Command::ReleaseClean(reply)).is_ok() { live.push(receive); }
            }
        }
        let active_usage: Vec<_> = if matches!(mode, Mode::Inspect) { self.cache_usage.values().cloned().collect() } else { Vec::new() };
        let (reply, receive) = mpsc::channel();
        self.cache_cleanup.error = None;
        self.cache_cleanup.next_automatic = Instant::now() + Duration::from_secs(3600);
        let thread = std::thread::Builder::new().name("fnsync-cache-cleanup".into()).spawn(move || {
            let result = (|| {
                for root in roots { crate::cache_cleanup::validate_task_root(&config, &root)?; }
                let stamp = config.join("cache-cleanup-last.json");
                let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
                if matches!(mode, Mode::Automatic) && std::fs::read(&stamp).ok()
                    .and_then(|s| serde_json::from_slice::<u64>(&s).ok()).is_some_and(|last| now.saturating_sub(last) < 86400) {
                    return Ok(Summary::default());
                }
                let age = if matches!(mode, Mode::Automatic) { Duration::from_secs(7 * 86400) } else { Duration::ZERO };
                let mut result = crate::cache_cleanup::clean(&config, &ids, age, matches!(mode, Mode::Inspect))?;
                for usage in active_usage {
                    result.available = result.available.saturating_add(usage.clean);
                    result.protected = result.protected.saturating_add(usage.protected);
                }
                for receive in live {
                    match receive.recv_timeout(Duration::from_secs(10)) {
                        Ok(Ok(part)) => result.merge(part),
                        Ok(Err(error)) => result.errors.push(error),
                        Err(_) => result.errors.push("任务正在处理其他操作，本次未能收集其缓存清理结果".into()),
                    }
                }
                if matches!(mode, Mode::Manual) {
                    result.available = result.available.saturating_sub(result.freed);
                    match crate::cache_cleanup::compact_logs(&config) {
                        Ok(bytes) => result.freed = result.freed.saturating_add(bytes),
                        Err(error) => result.errors.push(error),
                    }
                }
                if matches!(mode, Mode::Automatic) && result.errors.is_empty() {
                    crate::sync::runner::atomic_write(&stamp, &serde_json::to_vec(&now).map_err(|e| e.to_string())?)?;
                }
                Ok::<_, String>(result)
            })();
            let _ = reply.send(result);
        });
        match thread {
            Ok(thread) => { self.cache_cleanup.thread = Some(thread); self.cache_cleanup.receiver = Some(receive); }
            Err(error) => self.cache_cleanup.error = Some(error.to_string()),
        }
    }

    pub(super) fn poll_cache_cleanup(&mut self) {
        if let Some(receive) = &self.cache_cleanup.receiver {
            let result = match receive.try_recv() {
                Ok(result) => Some(result),
                Err(mpsc::TryRecvError::Disconnected) => Some(Err("缓存维护线程已结束".into())),
                Err(mpsc::TryRecvError::Empty) => None,
            };
            if let Some(result) = result {
                self.cache_cleanup.receiver = None;
                if let Some(thread) = self.cache_cleanup.thread.take() { let _ = thread.join(); }
                match result {
                    Ok(result) => self.cache_cleanup.result = Some(result),
                    Err(error) => self.cache_cleanup.error = Some(error),
                }
            }
        }
        if self.cache_cleanup.primary && self.st.settings.auto_cache_cleanup && !self.shutting_down
            && self.cache_cleanup.receiver.is_none() && Instant::now() >= self.cache_cleanup.next_automatic {
            self.start_cache_cleanup(Mode::Automatic);
        }
    }

    pub(crate) fn finish_cache_cleanup(&mut self) {
        if let Some(thread) = self.cache_cleanup.thread.take() { let _ = thread.join(); }
        self.cache_cleanup.receiver = None;
    }

    pub(super) fn cache_cleanup_repaint_hint(&self) -> Option<Duration> {
        if !self.cache_cleanup.primary { return None; }
        if self.cache_cleanup.receiver.is_some() { Some(Duration::from_millis(100)) }
        else if self.st.settings.auto_cache_cleanup { Some(Duration::from_secs(60)) }
        else { None }
    }

    pub(super) fn draw_cache_cleanup(&mut self, ui: &mut egui::Ui, p: &Palette) {
        card_frame(p).show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.spacing_mut().item_spacing.y = 10.0;
            ui.vertical(|ui| {
                ui.spacing_mut().item_spacing.y = 2.0;
                ui.label(
                    RichText::new(self.t("cacheCleanup.title"))
                        .size(14.5)
                        .strong()
                        .color(p.text),
                );
                ui.label(
                    RichText::new(self.t("cacheCleanup.description"))
                        .size(11.5)
                        .color(p.text_dim),
                );
            });
            let auto_title = self.t("cacheCleanup.automatic");
            let schedule_desc = self.t("cacheCleanup.schedule");
            let auto = self.st.settings.auto_cache_cleanup;
            let mut toggled = false;
            setting_row(ui, p, &auto_title, Some(&schedule_desc), |ui| {
                toggled = ui
                    .push_id("cache-cleanup-switch", |ui| {
                        crate::theme::toggle_switch(ui, p, auto, &auto_title, None)
                    })
                    .inner
                    .clicked();
            });
            if toggled {
                let old = self.st.settings.auto_cache_cleanup;
                self.st.settings.auto_cache_cleanup = !old;
                if let Err(error) = self.write_tasks() {
                    self.st.settings.auto_cache_cleanup = old;
                    self.toast(error);
                } else {
                    self.cache_cleanup.next_automatic = Instant::now();
                }
            }
            if let Some(result) = &self.cache_cleanup.result {
                panel_frame(p).show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    ui.label(
                        RichText::new(i18n::tf(
                            self.lang,
                            "cacheCleanup.summary",
                            &[
                                ("available", &human_bytes(result.available)),
                                ("protected", &human_bytes(result.protected)),
                                ("freed", &human_bytes(result.freed)),
                            ],
                        ))
                        .size(12.0)
                        .color(p.text_secondary),
                    );
                    if !result.errors.is_empty() {
                        ui.label(
                            RichText::new(i18n::tf(
                                self.lang,
                                "cacheCleanup.skipped",
                                &[("count", &result.errors.len().to_string())],
                            ))
                            .size(11.5)
                            .color(p.warn),
                        );
                    }
                });
            }
            if let Some(error) = &self.cache_cleanup.error {
                ui.label(RichText::new(error).size(11.5).color(p.warn));
            }
            draw_divider(ui, p);
            let busy = self.cache_cleanup.receiver.is_some();
            let mut action = None;
            ui.add_enabled_ui(
                self.cache_cleanup.primary && !busy && !self.log_export.is_busy() && !self.shutting_down,
                |ui| {
                    ui.horizontal_wrapped(|ui| {
                        ui.spacing_mut().item_spacing.x = 8.0;
                        if secondary_button(ui, p, self.t("cacheCleanup.inspect"), vec2(0.0, 30.0))
                            .on_hover_cursor(egui::CursorIcon::PointingHand)
                            .clicked()
                        {
                            action = Some(Mode::Inspect);
                        }
                        if secondary_button(ui, p, self.t("cacheCleanup.clean"), vec2(0.0, 30.0))
                            .on_hover_cursor(egui::CursorIcon::PointingHand)
                            .clicked()
                        {
                            action = Some(Mode::Manual);
                        }
                        if busy {
                            ui.add(egui::Spinner::new().size(14.0));
                            ui.label(
                                RichText::new(self.t("cacheCleanup.busy"))
                                    .size(12.0)
                                    .color(p.text_dim),
                            );
                        }
                    });
                },
            );
            if let Some(action) = action {
                self.start_cache_cleanup(action);
            }
        });
    }
}
