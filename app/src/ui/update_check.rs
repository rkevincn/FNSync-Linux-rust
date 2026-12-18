//! Update controls and background jobs, separate from synchronization workers.
use super::*;
use crate::updates::{self, Cache, CheckResult, Error};
use std::{
    path::PathBuf,
    sync::mpsc::{self, Receiver, TryRecvError},
    time::{Duration, Instant},
};

type Reply = (Cache, Result<CheckResult, Error>);

pub(super) struct UpdateUi {
    active: bool,
    cache: Cache,
    pub(super) result: Option<CheckResult>,
    error: Option<Error>,
    pub(super) receiver: Option<Receiver<Reply>>,
    manual: bool,
    next_automatic: Instant,
}

impl Default for UpdateUi {
    fn default() -> Self {
        Self {
            active: false,
            cache: Cache::default(),
            result: None,
            error: None,
            receiver: None,
            manual: false,
            next_automatic: Instant::now() + Duration::from_secs(20),
        }
    }
}

fn cache_path() -> PathBuf {
    session::state_path("update-check.json")
}

impl App {
    pub(crate) fn start_update_checks(&mut self) {
        if self.screenshot.is_some() {
            return;
        }
        self.update_check.active = true;
        self.update_check.cache = Cache::load(&cache_path());
        self.update_check.result = self.update_check.cache.result();
        self.update_check.next_automatic = Instant::now() + Duration::from_secs(20);
    }

    pub(super) fn start_update_check(&mut self, manual: bool) {
        if self.shutting_down
            || self.screenshot.is_some()
            || self.update_check.receiver.is_some()
            || (!manual && (!self.update_check.active || !self.st.settings.auto_check_updates))
        {
            return;
        }
        self.update_check.manual = manual;
        self.update_check.error = None;
        self.update_check.cache.last_attempt = updates::now();
        self.update_check.next_automatic = Instant::now() + Duration::from_secs(60);
        let cache = self.update_check.cache.clone();
        let path = cache_path();
        let (send, receive) = mpsc::channel();
        match std::thread::Builder::new()
            .name("fnsync-update-check".into())
            .spawn(move || {
                let _ = send.send(updates::check(cache, &path));
            }) {
            Ok(_) => self.update_check.receiver = Some(receive),
            Err(_) => self.update_check.error = Some(Error::WorkerStopped),
        }
    }

    pub(super) fn poll_update_check(&mut self) {
        if self.shutting_down {
            return;
        }
        let reply =
            self.update_check
                .receiver
                .as_ref()
                .and_then(|receive| match receive.try_recv() {
                    Ok(reply) => Some(reply),
                    Err(TryRecvError::Empty) => None,
                    Err(TryRecvError::Disconnected) => {
                        Some((self.update_check.cache.clone(), Err(Error::WorkerStopped)))
                    }
                });
        if let Some((cache, result)) = reply {
            self.update_check.receiver = None;
            self.update_check.cache = cache;
            match result {
                Ok(result) => {
                    let notify = self.update_check.cache.should_notify(&result);
                    if let Some(release) = result.available() {
                        if self.update_check.manual || notify {
                            self.toast(i18n::tf(
                                self.lang,
                                "update.availableVersion",
                                &[("version", &release.version)],
                            ));
                        }
                    } else if self.update_check.manual {
                        self.toast(self.t(match &result {
                            CheckResult::Current => "update.alreadyLatest",
                            _ => "update.developmentUnknown",
                        }));
                    }
                    self.update_check.result = Some(result);
                    let _ = self.update_check.cache.save(&cache_path());
                }
                Err(error) => {
                    self.update_check.error = Some(error);
                    if self.update_check.manual {
                        self.toast(self.t(error.key()));
                    }
                }
            }
        }
        if self.update_check.active
            && self.st.settings.auto_check_updates
            && self.update_check.receiver.is_none()
            && Instant::now() >= self.update_check.next_automatic
        {
            self.update_check.next_automatic = Instant::now() + Duration::from_secs(60);
            if self.update_check.cache.automatic_due(updates::now()) {
                self.start_update_check(false);
            }
        }
    }

    pub(super) fn update_repaint_hint(&self) -> Option<Duration> {
        if self.update_check.receiver.is_some() {
            Some(Duration::from_millis(100))
        } else if self.update_check.active && self.st.settings.auto_check_updates {
            Some(Duration::from_secs(20))
        } else {
            None
        }
    }

    pub(super) fn draw_update_settings(&mut self, ui: &mut egui::Ui, p: &Palette) {
        let title = self.t("settings.autoCheckUpdates");
        let description = self.t("update.autoDescription");
        let enabled = self.st.settings.auto_check_updates;
        let mut toggled = false;
        setting_row_with_tip(ui, p, &title, None, Some(&description), |ui| {
            toggled = ui
                .push_id("update-check-switch", |ui| {
                    ui.add_enabled_ui(!self.shutting_down, |ui| {
                        toggle_switch(ui, p, enabled, &title, None)
                    })
                    .inner
                })
                .inner
                .clicked();
        });
        if toggled {
            self.st.settings.auto_check_updates = !enabled;
            if let Err(error) = self.write_tasks() {
                self.st.settings.auto_check_updates = enabled;
                self.toast(error);
            } else if !enabled {
                self.update_check.next_automatic = Instant::now() + Duration::from_secs(20);
            }
        }
        draw_divider(ui, p);
        let mut version = updates::VERSION.to_owned();
        if !updates::COMMIT.is_empty() {
            version.push_str(&format!(" ({})", updates::COMMIT));
        }
        if updates::Version::parse(updates::VERSION).is_some_and(|v| v.is_development()) {
            version.push_str(&format!(" · {}", self.t("update.developmentBuild")));
        }
        let busy = self.update_check.receiver.is_some();
        let label = self.t(if busy {
            "update.checking"
        } else {
            "action.checkUpdate"
        });
        let mut clicked = false;
        setting_row(
            ui,
            p,
            &self.t("settings.currentVersion"),
            Some(&version),
            |ui| {
                clicked = ui
                    .add_enabled_ui(
                        !busy && !self.shutting_down && self.screenshot.is_none(),
                        |ui| primary_button(ui, p, &label, vec2(0.0, 28.0)),
                    )
                    .inner
                    .clicked();
            },
        );
        if clicked {
            self.start_update_check(true);
        }
        if let Some(error) = self.update_check.error {
            ui.label(RichText::new(self.t(error.key())).size(12.0).color(p.warn));
        }
        match self.update_check.result.as_ref() {
            Some(CheckResult::Current) if self.update_check.error.is_none() && !busy => {
                ui.label(
                    RichText::new(self.t("update.alreadyLatest"))
                        .size(12.0)
                        .color(p.text_secondary),
                );
            }
            Some(CheckResult::Available(release) | CheckResult::Development(release)) => {
                let known = matches!(self.update_check.result, Some(CheckResult::Available(_)));
                let text = i18n::tf(
                    self.lang,
                    "update.availableVersion",
                    &[("version", &release.version)],
                );
                ui.label(
                    RichText::new(if known {
                        text
                    } else {
                        self.t("update.developmentUnknown")
                    })
                    .size(12.5)
                    .color(p.accent_text),
                );
                if !known {
                    ui.label(
                        RichText::new(i18n::tf(
                            self.lang,
                            "update.latestRelease",
                            &[("version", &release.version)],
                        ))
                        .size(12.0)
                        .color(p.text_secondary),
                    );
                }
                if !release.compatible_asset {
                    ui.label(
                        RichText::new(self.t("update.noCompatiblePackage"))
                            .size(12.0)
                            .color(p.warn),
                    );
                }
                if !release.notes.trim().is_empty() {
                    ui.label(
                        RichText::new(self.t("update.releaseNotes"))
                            .size(12.0)
                            .strong()
                            .color(p.text),
                    );
                    egui::ScrollArea::vertical()
                        .id_salt("release-notes")
                        .max_height(140.0)
                        .show(ui, |ui| {
                            ui.add(
                                egui::Label::new(
                                    RichText::new(&release.notes)
                                        .size(12.0)
                                        .color(p.text_secondary),
                                )
                                .wrap(),
                            );
                        });
                }
                if secondary_button(ui, p, self.t("update.openRelease"), vec2(0.0, 28.0)).clicked()
                {
                    ui.ctx()
                        .open_url(egui::OpenUrl::new_tab(release.url.clone()));
                }
            }
            _ => {}
        }
    }

    pub(super) fn draw_update_reminder(&mut self, ui: &mut egui::Ui, p: &Palette) {
        if self.tab == Tab::Settings {
            return;
        }
        let Some(release) = self
            .update_check
            .result
            .as_ref()
            .and_then(CheckResult::available)
        else {
            return;
        };
        let text = i18n::tf(
            self.lang,
            "update.availableVersion",
            &[("version", &release.version)],
        );
        let mut show = false;
        card_frame(p).show(ui, |ui| {
            setting_row(ui, p, &text, None, |ui| {
                show =
                    secondary_button(ui, p, self.t("update.viewUpdate"), vec2(0.0, 28.0)).clicked();
            });
        });
        if show {
            self.tab = Tab::Settings;
        }
        ui.add_space(10.0);
    }
}
