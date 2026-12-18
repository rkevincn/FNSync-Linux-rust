//! Settings state for the experimental "group sync folders" switch and the
//! thin UI glue around the background coordinator.

use super::App;
use crate::desktop_places::{self, Published, Request, Update};
use crate::theme::{secondary_button, setting_row_with_tip, toggle_switch, Palette};
use egui::{vec2, RichText, Ui};

pub(super) struct PlacesUi {
    /// Only the primary instance writes desktop state.
    pub(super) primary: bool,
    pub(super) enabled: bool,
    pub(super) pending: bool,
    pub(super) notice: Option<String>,
    pub(super) seq: u64,
    /// The one in-flight request; a newer summary waits for its result.
    pub(super) in_flight: Option<u64>,
    pub(super) deferred_tasks: Option<Vec<desktop_places::PlaceTask>>,
    pub(super) last_tasks: Option<Vec<desktop_places::PlaceTask>>,
    pub(super) controller: Option<desktop_places::Controller>,
    pub(super) paths: Option<desktop_places::Paths>,
    pub(super) published: Published,
    pub(super) check_due: Option<std::time::Instant>,
    pub(super) retry_available: bool,
    /// A toggle the user just requested, applied after this frame drew.
    pub(super) queued_toggle: Option<bool>,
    pub(super) tasks_trusted: bool,
}

impl Default for PlacesUi {
    fn default() -> Self {
        Self {
            primary: false,
            enabled: false,
            pending: false,
            notice: None,
            seq: 0,
            in_flight: None,
            deferred_tasks: None,
            last_tasks: None,
            controller: None,
            paths: None,
            published: Published::default(),
            check_due: None,
            retry_available: false,
            queued_toggle: None,
            tasks_trusted: false,
        }
    }
}

/// Interval between the read-only re-checks while the switch is on.
const CHECK_INTERVAL: std::time::Duration = std::time::Duration::from_millis(3000);

impl App {
    /// The lightweight summary handed to the desktop worker: never remote
    /// state, credentials or file listings.
    pub(super) fn place_tasks(&self) -> Vec<desktop_places::PlaceTask> {
        let mut tasks: Vec<_> = self
            .st
            .tasks
            .iter()
            .map(|task| desktop_places::PlaceTask {
                id: task.id,
                name: task.name.clone(),
                pc_path: std::path::PathBuf::from(&task.pc_path),
                open_cloud: task.open_cloud,
            })
            .collect();
        tasks.sort_by_key(|task| task.id);
        tasks
    }

    /// Start the coordinator. Only a real desktop instance does this; the
    /// screenshot mode, the CLI and tests build an `App` without it.
    pub(crate) fn start_places(&mut self) {
        if !self.placesui_start() {
            return;
        }
        if self.places.controller.is_some() {
            let tasks = self.places.last_tasks.clone();
            self.places_send(desktop_places::Action::Start, tasks);
        }
    }

    fn placesui_start(&mut self) -> bool {
        if self.places.primary || self.screenshot.is_some() {
            return self.places.primary;
        }
        let Some(paths) = desktop_places::default_paths() else {
            return false;
        };
        self.places.paths = Some(paths);
        self.places.primary = true;
        if self.places.tasks_trusted { self.places.last_tasks = Some(self.place_tasks()); }
        // Default-off must not start a periodic worker or create any state.
        if std::fs::symlink_metadata(self.places.paths.as_ref().unwrap().state.as_path()).is_ok() {
            self.ensure_places_controller();
        }
        true
    }

    fn ensure_places_controller(&mut self) -> bool {
        if self.places.controller.is_some() { return true; }
        let Some(paths) = self.places.paths.clone() else { return false; };
        let registry = self.manager.desktop.clone();
        match desktop_places::Controller::start(paths, move |p| registry.publish_places(p)) {
            Ok(controller) => { self.places.controller = Some(controller); true }
            Err(error) => { self.places.notice = Some(error); false }
        }
    }

    pub(super) fn places_send(&mut self, action: desktop_places::Action, tasks: Option<Vec<desktop_places::PlaceTask>>) {
        if !self.places.primary {
            return;
        }
        if !self.ensure_places_controller() { return; }
        // One in-flight request at a time; the newest summary waits for the
        // explicit switch or retry to finish so it cannot steal its sequence.
        if self.places.in_flight.is_some() {
            if matches!(action, desktop_places::Action::Tasks) {
                self.places.deferred_tasks = tasks;
            }
            return;
        }
        let Some(controller) = self.places.controller.as_mut() else {
            return;
        };
        self.places.seq += 1;
        let seq = self.places.seq;
        let request = Request {
            seq,
            action,
            tasks: tasks.clone(),
            label: crate::i18n::t(self.lang, "places.bookmark"),
        };
        let action = request.action;
        if controller.send(request).is_err() {
            self.places.notice = Some(crate::i18n::t(self.lang, "places.uncertain"));
            self.manager.desktop.publish_places(Published::default());
            return;
        }
        if let Some(tasks) = tasks {
            self.places.last_tasks = Some(tasks);
        }
        self.places.in_flight = Some(seq);
        // Only a user-visible change shows progress; the periodic re-check
        // and a task refresh must not.
        self.places.pending = matches!(
            action,
            desktop_places::Action::Set(_) | desktop_places::Action::Retry
        );
        self.context_wake();
    }

    /// Ask for a repaint without holding an egui context (the tray path
    /// calls `background_update` outside a frame).
    pub(super) fn context_wake(&mut self) {
        self.frames = self.frames.wrapping_add(1);
    }

    /// One click on the switch. Ignored while another request is in flight.
    /// The extension needs the request only after the board repainted, so
    /// the switch label already shows the value the user asked for.
    pub(super) fn flush_places_toggle(&mut self) {
        let Some(next) = self.places.queued_toggle.take() else {
            return;
        };
        self.set_places(next);
    }

    pub(super) fn toggle_places(&mut self) {
        if self.places.in_flight.is_some() {
            return;
        }
        let next = !self.places.enabled;
        self.set_places(next);
    }

    pub(super) fn set_places(&mut self, enabled: bool) {
        if !self.places.primary || self.places.in_flight.is_some() {
            return;
        }
        self.places.notice = None;
        self.places_send(desktop_places::Action::Set(enabled), self.places.last_tasks.clone());
    }

    pub(super) fn retry_places(&mut self) {
        if !self.places.primary || self.places.in_flight.is_some() {
            return;
        }
        self.places.retry_available = false;
        self.places.notice = None;
        self.places_send(desktop_places::Action::Retry, self.places.last_tasks.clone());
    }

    /// A task file was saved successfully: hand the new summary to the
    /// coordinator. A failed write never reaches this point.
    pub(super) fn places_saved(&mut self) {
        if !self.places.primary {
            return;
        }
        let tasks = self.place_tasks();
        self.places.tasks_trusted = true;
        if self.places.last_tasks.as_ref() == Some(&tasks) {
            return;
        }
        if self.places.in_flight.is_none() && !self.places.enabled && self.places_notice_free_start() {
            // Nothing to maintain while the switch is off.
            self.places.last_tasks = Some(tasks);
            return;
        }
        self.places_send(desktop_places::Action::Tasks, Some(tasks));
    }

    fn places_notice_free_start(&self) -> bool {
        !self.places.enabled && self.places.published.aliases.is_empty()
    }

    pub(super) fn poll_places(&mut self) {
        let mut updates = Vec::new();
        if let Some(controller) = self.places.controller.as_mut() {
            while let Some(update) = controller.poll() {
                updates.push(update);
            }
        }
        for update in updates {
            self.apply_places_update(update);
        }
        if !self.shutting_down && self.places.primary && self.places.enabled
            && self.places.last_tasks.as_ref().is_some_and(|tasks| !tasks.is_empty())
            && self.places.in_flight.is_none() {
            let due = self.places.check_due.is_none_or(|due| std::time::Instant::now() >= due);
            if due {
                self.places.check_due = Some(std::time::Instant::now() + CHECK_INTERVAL);
                self.places_send(desktop_places::Action::Check, None);
            }
        }
    }

    /// The last committed preference, as the settings row shows it.
    #[cfg(test)]
    pub(crate) fn places_enabled(&self) -> bool {
        self.places.enabled
    }

    // -------------------------------------------------------------- results

    fn apply_places_update(&mut self, update: Update) {
        if update.seq != 0 && update.seq < self.places.seq {
            // A stale result never revives an older decision.
            return;
        }
        self.places.enabled = update.enabled;
        self.places.published = update.published;
        self.places.notice = update.notice.map(|key| crate::i18n::t(self.lang, key));
        self.places.retry_available = matches!(
            update.notice,
            Some(desktop_places::NOTICE_SAVE_FAILED)
                | Some(desktop_places::NOTICE_UNCERTAIN)
                | Some(desktop_places::NOTICE_UNAVAILABLE)
                | Some(desktop_places::NOTICE_CLEANUP)
                | Some(desktop_places::NOTICE_SAVED_WARNING)
        );
        if update.done && (self.places.in_flight == Some(update.seq) || update.seq == 0) {
            self.places.in_flight = None;
            self.places.pending = false;
        }
        // A summary taken before a switch finished is sent afterwards.
        if self.places.in_flight.is_none() {
            if let Some(tasks) = self.places.deferred_tasks.take() {
                if self.places.last_tasks.as_ref() != Some(&tasks) {
                    self.places_send(desktop_places::Action::Tasks, Some(tasks));
                }
            }
        }
        self.frames = self.frames.wrapping_add(1);
    }

    /// Called on the shutdown thread after the final task snapshot saved.
    pub(crate) fn finish_places(&mut self) {
        if let Some(tasks) = self.places.deferred_tasks.take() {
            if let Some(controller) = self.places.controller.as_mut() {
                self.places.seq += 1;
                let _ = controller.send(Request { seq: self.places.seq, action: desktop_places::Action::Tasks,
                    tasks: Some(tasks), label: crate::i18n::t(self.lang, "places.bookmark") });
            }
        }
        if let Some(controller) = self.places.controller.take() {
            let _ = controller.finish();
        }
        self.places.primary = false;
        self.places.in_flight = None;
        self.places.pending = false;
    }

    /// The shutdown loop waits for a request it already accepted.
    pub(crate) fn places_io_pending(&self) -> bool {
        self.places.in_flight.is_some()
    }

    /// A hidden window still has to notice a user who edits the bookmarks.
    pub(crate) fn places_repaint_hint(&self) -> Option<std::time::Duration> {
        if !self.places.primary {
            return None;
        }
        if self.places.in_flight.is_some() || self.places.enabled {
            return Some(std::time::Duration::from_millis(300));
        }
        None
    }

}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PlacesSettingAction {
    Toggle,
    Retry,
}

/// The switch row inside the existing experimental card.
fn places_switch(ui: &mut Ui, p: &Palette, enabled: bool, title: &str) -> egui::Response {
    toggle_switch(ui, p, enabled, title, None)
}

/// The independent switch, rendered on a single compact row.
pub(super) fn draw_places_settings(
    ui: &mut Ui,
    p: &Palette,
    lang: crate::i18n::Lang,
    state: &PlacesUi,
    blocked: bool,
) -> Option<PlacesSettingAction> {
    let t = |key: &str| crate::i18n::t(lang, key);
    crate::theme::draw_divider(ui, p);
    let busy = state.pending || state.queued_toggle.is_some();
    let shown = state.queued_toggle.unwrap_or(state.enabled);
    let title = t("places.title");
    let short_desc = t("places.shortDesc");
    let full_desc = t("places.description");
    let mut clicked = false;
    setting_row_with_tip(ui, p, &title, Some(&short_desc), Some(&full_desc), |ui| {
        let resp = ui
            .push_id("places-switch", |ui| {
                ui.add_enabled_ui(
                    state.primary && !blocked && state.in_flight.is_none(),
                    |ui| places_switch(ui, p, shown, &title),
                )
                .inner
            })
            .inner;
        clicked = resp.clicked();
        if busy {
            ui.add(egui::Spinner::new().size(14.0));
        }
    });
    if busy {
        ui.label(RichText::new(t("places.saving")).size(11.5).color(p.text_dim));
    }
    if let Some(note) = &state.notice {
        ui.label(RichText::new(note).size(11.5).color(p.text_secondary));
    }
    if state.retry_available
        && secondary_button(ui, p, t("places.retry"), vec2(0.0, 28.0)).clicked()
    {
        return Some(PlacesSettingAction::Retry);
    }
    clicked.then_some(PlacesSettingAction::Toggle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn places_switch_accepts_tab_space_and_enter() {
        let ctx = egui::Context::default();
        let palette = Palette::light();
        let mut enabled = false;
        let mut id = egui::Id::NULL;
        let mut frame = |events: Vec<egui::Event>| {
            let _ = ctx.run(egui::RawInput { events, ..Default::default() }, |ctx| {
                egui::CentralPanel::default().show(ctx, |ui| {
                    let response = places_switch(ui, &palette, enabled, "Group sync folders");
                    id = response.id;
                    if response.clicked() { enabled = !enabled; }
                });
            });
            (enabled, id)
        };
        let key = |key, pressed| egui::Event::Key {
            key, physical_key: None, pressed, repeat: false, modifiers: egui::Modifiers::NONE,
        };
        frame(Vec::new());
        let (_, focus) = frame(vec![key(egui::Key::Tab, true), key(egui::Key::Tab, false)]);
        assert!(ctx.memory(|m| m.has_focus(focus)));
        frame(vec![key(egui::Key::Space, true)]);
        assert!(frame(vec![key(egui::Key::Space, false)]).0);
        frame(vec![key(egui::Key::Enter, true)]);
        assert!(!frame(vec![key(egui::Key::Enter, false)]).0);
    }
}
