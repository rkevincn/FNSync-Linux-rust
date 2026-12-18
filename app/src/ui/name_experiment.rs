use super::App;
use crate::{
    i18n::{self, Lang},
    name_experiment::{NamePolicyRead, NamePolicySource, PolicyAdmissionError, PolicySaveOutcome},
    theme::{
        modal_frame, paint_window_close_button, primary_button, secondary_button,
        setting_row_with_tip, toggle_switch, Palette,
    },
};
use egui::{
    vec2, Align, Align2, Context, Event, Id, Key, Layout, Modifiers, RichText, Sense, Ui,
};
use std::sync::mpsc::{self, TryRecvError};

#[derive(Clone, Copy)]
pub(super) enum NameSettingAction {
    RequestEnable,
    CancelEnable,
    ConfirmEnable,
    Disable,
    RecheckSave,
}

pub(super) enum NameSettingPhase {
    Loading,
    Stable,
    ConfirmEnable {
        opened_frame: u64,
        recovery: Option<String>,
    },
    Saving,
    SaveUncertain(String),
}

pub(super) struct NameExperimentUiState {
    pub committed: NamePolicyRead,
    pub phase: NameSettingPhase,
    notice: Option<&'static str>,
    modal_buttons: Option<(Id, Id)>,
    restore_focus: bool,
    reconfirmation_available: bool,
    lang: Lang,
}

impl NameExperimentUiState {
    pub fn new(committed: NamePolicyRead) -> Self {
        Self {
            committed,
            phase: NameSettingPhase::Stable,
            notice: None,
            modal_buttons: None,
            restore_focus: false,
            reconfirmation_available: false,
            lang: Lang::En,
        }
    }

    pub fn loading() -> Self {
        let mut state = Self::new(NamePolicyRead {
            snapshot: Default::default(),
            diagnostic: None,
        });
        state.phase = NameSettingPhase::Loading;
        state
    }

    pub fn is_confirming(&self) -> bool {
        matches!(self.phase, NameSettingPhase::ConfirmEnable { .. })
    }

    pub fn apply(&mut self, action: NameSettingAction, frame: u64) -> bool {
        use NameSettingAction as Action;
        use NameSettingPhase as Phase;

        match (&self.phase, action) {
            (Phase::Stable, Action::RequestEnable) if !self.committed.snapshot.enabled => {
                self.phase = Phase::ConfirmEnable {
                    opened_frame: frame,
                    recovery: None,
                };
            }
            (Phase::SaveUncertain(error), Action::RequestEnable)
                if self.reconfirmation_available =>
            {
                self.phase = Phase::ConfirmEnable {
                    opened_frame: frame,
                    recovery: Some(error.clone()),
                };
            }
            (Phase::ConfirmEnable { recovery, .. }, Action::CancelEnable) => {
                self.phase = recovery.clone().map_or(Phase::Stable, Phase::SaveUncertain);
                self.close_confirmation();
            }
            (Phase::ConfirmEnable { opened_frame, .. }, Action::ConfirmEnable)
                if frame > *opened_frame =>
            {
                self.close_confirmation();
                self.phase = Phase::Saving;
                return true;
            }
            (Phase::Stable, Action::Disable) if self.committed.snapshot.enabled => {
                self.restore_focus = true;
                self.phase = Phase::Saving;
                return true;
            }
            _ => {}
        }
        false
    }

    fn close_confirmation(&mut self) {
        self.modal_buttons = None;
        self.restore_focus = true;
    }

    pub fn apply_save_outcome(&mut self, outcome: PolicySaveOutcome) {
        match outcome {
            PolicySaveOutcome::Saved(snapshot) => {
                self.committed = NamePolicyRead {
                    snapshot,
                    diagnostic: None,
                };
                self.phase = NameSettingPhase::Stable;
                self.notice = (!snapshot.enabled).then_some("nameExperiment.disabled");
            }
            PolicySaveOutcome::NotSaved(error) => {
                self.committed.diagnostic = Some(error);
                self.phase = NameSettingPhase::Stable;
                self.notice = Some("nameExperiment.saveFailed");
            }
            PolicySaveOutcome::Uncertain(error) => {
                self.phase = NameSettingPhase::SaveUncertain(error);
                self.notice = None;
            }
        }
    }

    fn can_recheck(&self) -> bool {
        matches!(self.phase, NameSettingPhase::SaveUncertain(_))
            || matches!(self.phase, NameSettingPhase::Stable)
                && self.notice == Some("nameExperiment.cleanupPending")
    }
}

pub(super) struct NamePolicyUpdate {
    result: NamePolicyResult,
    reconfirmation_available: bool,
}

enum NamePolicyResult {
    Loaded(Result<NamePolicyRead, PolicyAdmissionError>),
    Saved(PolicySaveOutcome, Option<NamePolicyRead>),
}

enum NamePolicyIo {
    Load,
    Save(bool),
    Recheck,
}

impl App {
    fn start_name_policy_io(&mut self, ctx: &Context, op: NamePolicyIo) {
        let (tx, rx) = mpsc::channel();
        let ctx = ctx.clone();
        self.name_experiment_rx = Some(rx);
        std::thread::spawn(move || {
            let source = NamePolicySource::default();
            let result = match op {
                NamePolicyIo::Load => NamePolicyResult::Loaded(source.read_for_settings()),
                NamePolicyIo::Save(enabled) => {
                    let outcome = source.save_confirmed(enabled);
                    let read = if matches!(outcome, PolicySaveOutcome::Saved(_)) {
                        source.read_for_settings().ok()
                    } else {
                        None
                    };
                    NamePolicyResult::Saved(outcome, read)
                }
                NamePolicyIo::Recheck => {
                    let outcome = source.recheck_save();
                    // Recheck can establish that a failed write left a previous
                    // value that this GUI did not see before restart.
                    let read = source.read_for_settings().ok();
                    NamePolicyResult::Saved(outcome, read)
                }
            };
            let reconfirmation_available = matches!(
                result,
                NamePolicyResult::Loaded(Err(PolicyAdmissionError::SaveUncertain(_)))
                    | NamePolicyResult::Saved(PolicySaveOutcome::Uncertain(_), _)
            ) && source.settings_reconfirmation_available();
            let _ = tx.send(NamePolicyUpdate {
                result,
                reconfirmation_available,
            });
            ctx.request_repaint();
        });
    }

    pub(super) fn prepare_name_policy_ui(&mut self, ctx: &Context) {
        self.name_experiment.lang = self.lang;
        if matches!(self.name_experiment.phase, NameSettingPhase::Loading)
            && self.name_experiment_rx.is_none()
        {
            self.start_name_policy_io(ctx, NamePolicyIo::Load);
        }
    }

    pub(super) fn poll_name_policy_result(&mut self) {
        let Some(rx) = self.name_experiment_rx.as_ref() else {
            return;
        };
        let state = &mut self.name_experiment;
        let result = match rx.try_recv() {
            Ok(update) => {
                state.reconfirmation_available = update.reconfirmation_available;
                update.result
            }
            Err(TryRecvError::Empty) => return,
            Err(TryRecvError::Disconnected) => {
                let error = i18n::t(self.lang, "nameExperiment.workerUnavailable");
                if matches!(state.phase, NameSettingPhase::Loading) {
                    NamePolicyResult::Loaded(Err(PolicyAdmissionError::ReadFailed(error)))
                } else {
                    NamePolicyResult::Saved(PolicySaveOutcome::Uncertain(error), None)
                }
            }
        };
        self.name_experiment_rx = None;
        match result {
            NamePolicyResult::Loaded(result) => match result {
                Ok(read) => {
                    state.notice = read
                        .diagnostic
                        .as_ref()
                        .map(|_| "nameExperiment.cleanupPending");
                    state.committed = read;
                    state.phase = NameSettingPhase::Stable;
                }
                Err(PolicyAdmissionError::SaveUncertain(detail)) => {
                    state.phase = NameSettingPhase::SaveUncertain(detail);
                }
                Err(error) => {
                    state.committed.diagnostic = Some(error.to_string());
                    state.notice = Some("nameExperiment.readFailed");
                    state.phase = NameSettingPhase::Stable;
                }
            },
            NamePolicyResult::Saved(outcome, read) => {
                if let (PolicySaveOutcome::NotSaved(_), Some(read)) = (&outcome, &read) {
                    state.committed.snapshot = read.snapshot;
                }
                let saved = matches!(outcome, PolicySaveOutcome::Saved(_));
                state.apply_save_outcome(outcome);
                if saved {
                    if let Some(read) = read.filter(|r| r.snapshot == state.committed.snapshot) {
                        if read.diagnostic.is_some() {
                            state.committed.diagnostic = read.diagnostic;
                            state.notice = Some("nameExperiment.cleanupPending");
                        }
                    }
                    self.manager.notify_name_policy_changed();
                }
            }
        }
    }

    pub(super) fn process_name_setting_action(&mut self, ctx: &Context, action: NameSettingAction) {
        if matches!(action, NameSettingAction::RecheckSave) && self.name_experiment.can_recheck() {
            self.name_experiment.phase = NameSettingPhase::Saving;
            self.start_name_policy_io(ctx, NamePolicyIo::Recheck);
        } else if self.name_experiment.apply(action, ctx.cumulative_pass_nr()) {
            self.start_name_policy_io(
                ctx,
                NamePolicyIo::Save(matches!(action, NameSettingAction::ConfirmEnable)),
            );
        }
        ctx.request_repaint();
    }
}

/// The inner content of the experimental card: a single compact setting row
/// plus optional status/recovery controls shown only when needed.
pub(super) fn draw_name_experiment_settings(
    ui: &mut Ui,
    p: &Palette,
    state: &mut NameExperimentUiState,
) -> Option<NameSettingAction> {
    let lang = state.lang;
    let t = |key| i18n::t(lang, key);
    let title = t("nameExperiment.title");
    let short_desc = t("nameExperiment.shortDesc");
    let full_desc = t("nameExperiment.description");
    let mut action = None;

    ui.set_width(ui.available_width());
    setting_row_with_tip(ui, p, &title, Some(&short_desc), Some(&full_desc), |ui| {
        match &state.phase {
            NameSettingPhase::Loading => {
                ui.add(egui::Spinner::new().size(14.0));
            }
            NameSettingPhase::Saving => {
                ui.label(RichText::new(t("nameExperiment.saving")).size(12.0).color(p.text_dim));
                ui.add(egui::Spinner::new().size(14.0));
            }
            NameSettingPhase::SaveUncertain(_)
            | NameSettingPhase::ConfirmEnable {
                recovery: Some(_),
                ..
            } => {
                ui.label(RichText::new(t("nameExperiment.uncertain")).size(12.0).color(p.danger));
            }
            NameSettingPhase::Stable | NameSettingPhase::ConfirmEnable { .. } => {
                let enabled = state.committed.snapshot.enabled;
                let response = ui
                    .push_id("name-experiment-switch", |ui| {
                        toggle_switch(ui, p, enabled, &title, None)
                    })
                    .inner;
                if state.restore_focus && ui.is_enabled() {
                    response.request_focus();
                    state.restore_focus = false;
                }
                if response.clicked() {
                    action = Some(if enabled {
                        NameSettingAction::Disable
                    } else {
                        NameSettingAction::RequestEnable
                    });
                }
            }
        }
    });

    match &state.phase {
        NameSettingPhase::SaveUncertain(detail)
        | NameSettingPhase::ConfirmEnable {
            recovery: Some(detail),
            ..
        } => {
            ui.label(RichText::new(detail).size(11.5).color(p.text_dim));
        }
        NameSettingPhase::Stable | NameSettingPhase::ConfirmEnable { .. } => {
            if let Some(key) = state.notice {
                ui.label(RichText::new(t(key)).size(11.5).color(p.text_secondary));
            }
            if let Some(detail) = &state.committed.diagnostic {
                ui.label(RichText::new(detail).size(11.5).color(p.text_dim));
            }
        }
        NameSettingPhase::Loading | NameSettingPhase::Saving => {}
    }

    let show_recheck = state.can_recheck();
    let show_reconfirm = state.reconfirmation_available
        && matches!(state.phase, NameSettingPhase::SaveUncertain(_));
    if show_recheck || show_reconfirm {
        ui.add_space(4.0);
        ui.horizontal_wrapped(|ui| {
            if show_recheck
                && secondary_button(ui, p, t("nameExperiment.recheck"), vec2(0.0, 28.0)).clicked()
            {
                action = Some(NameSettingAction::RecheckSave);
            }
            if show_reconfirm {
                let response =
                    secondary_button(ui, p, t("nameExperiment.reconfirm"), vec2(0.0, 28.0));
                if state.restore_focus && ui.is_enabled() {
                    response.request_focus();
                    state.restore_focus = false;
                }
                if response.clicked() {
                    action = Some(NameSettingAction::RequestEnable);
                }
            }
        });
    }
    action
}

pub(super) fn draw_name_experiment_confirmation(
    ctx: &Context,
    p: &Palette,
    state: &mut NameExperimentUiState,
) -> Option<NameSettingAction> {
    let NameSettingPhase::ConfirmEnable {
        opened_frame,
        recovery,
    } = &state.phase
    else {
        return None;
    };
    let recovering = recovery.is_some();
    let opened_frame = *opened_frame;
    let lang = state.lang;
    let t = |key| i18n::t(lang, key);
    let screen = ctx.screen_rect();
    let first_frame = ctx.cumulative_pass_nr() == opened_frame;
    // Handle navigation and activation here so focus cannot travel to
    // background widgets or reuse the keyboard event that opened the dialog.
    let (tab, activate, escape) = ctx.input_mut(|input| {
        let mut tab = false;
        let mut activate = false;
        let mut escape = false;
        input.events.retain(|event| {
            let Event::Key {
                key,
                pressed: true,
                repeat,
                modifiers,
                ..
            } = event
            else {
                return true;
            };
            match key {
                Key::Tab => tab = true,
                Key::Enter | Key::Space => activate |= !repeat && *modifiers == Modifiers::NONE,
                Key::Escape => escape = true,
                _ => return true,
            }
            false
        });
        (tab, activate, escape)
    });
    let focus_confirm = state
        .modal_buttons
        .is_some_and(|(_, confirm)| ctx.memory(|m| m.had_focus_last_frame(confirm)) != tab);

    let backdrop = egui::Area::new(Id::new("name-experiment-backdrop"))
        .order(egui::Order::Middle)
        .fixed_pos(screen.min)
        .movable(false)
        .show(ctx, |ui| {
            let sense = Sense {
                focusable: false,
                ..Sense::click()
            };
            let (rect, response) = ui.allocate_exact_size(screen.size(), sense);
            ui.painter().rect_filled(rect, 0.0, p.scrim);
            response
        });
    let width = (screen.width() - 28.0).min(510.0).max(0.0);
    let title = t("nameExperiment.confirmTitle");
    let window = egui::Window::new(&title)
        .id(Id::new("name-experiment-confirmation"))
        .order(egui::Order::Foreground)
        .frame(modal_frame(p).inner_margin(egui::Margin::same(16.0)))
        .title_bar(false)
        .resizable(false)
        .movable(false)
        .anchor(Align2::CENTER_CENTER, egui::Vec2::ZERO)
        .default_width(width)
        .min_width(width)
        .max_width(width)
        .show(ctx, |ui| {
            let mut close = false;
            ui.horizontal(|ui| {
                let heading_width = (ui.available_width() - 36.0).max(0.0);
                ui.add_sized(
                    vec2(heading_width, 28.0),
                    egui::Label::new(RichText::new(&title).size(16.0).strong().color(p.text)),
                );
                let (rect, _) = ui.allocate_exact_size(vec2(28.0, 28.0), Sense::hover());
                close = paint_window_close_button(ui, p, rect, &t("ui.close"));
            });
            ui.add_space(8.0);
            egui::ScrollArea::vertical()
                .auto_shrink([false, true])
                .max_height((screen.height() - 140.0).max(48.0))
                .show(ui, |ui| {
                    if recovering {
                        ui.label(RichText::new(t("nameExperiment.reconfirmDetail")).color(p.text));
                    }
                    ui.label(RichText::new(t("nameExperiment.confirmIntro")).color(p.text));
                    for key in [
                        "nameExperiment.confirmNames",
                        "nameExperiment.confirmProtection",
                        "nameExperiment.confirmScope",
                        "nameExperiment.confirmDisable",
                    ] {
                        ui.label(RichText::new(format!("• {}", t(key))).color(p.text));
                    }
                    ui.add_space(6.0);
                    ui.label(
                        RichText::new(t("nameExperiment.confirmAdvice")).color(p.text_secondary),
                    );
                });
            ui.add_space(10.0);
            let (cancel, confirm) = ui
                .with_layout(Layout::right_to_left(Align::Center), |ui| {
                    let confirm =
                        primary_button(ui, p, t("nameExperiment.confirm"), vec2(0.0, 32.0));
                    let cancel =
                        secondary_button(ui, p, t("nameExperiment.cancel"), vec2(0.0, 32.0));
                    (cancel, confirm)
                })
                .inner;

            if first_frame
                || state.modal_buttons.is_none()
                || tab
                || !(cancel.has_focus() || confirm.has_focus())
            {
                if focus_confirm {
                    confirm.request_focus();
                } else {
                    cancel.request_focus();
                }
            }
            state.modal_buttons = Some((cancel.id, confirm.id));
            if close || cancel.clicked() {
                Some(NameSettingAction::CancelEnable)
            } else if confirm.clicked() {
                Some(NameSettingAction::ConfirmEnable)
            } else {
                None
            }
        });

    if escape || backdrop.inner.clicked() {
        Some(NameSettingAction::CancelEnable)
    } else if first_frame {
        None
    } else if activate && !tab {
        Some(if focus_confirm {
            NameSettingAction::ConfirmEnable
        } else {
            NameSettingAction::CancelEnable
        })
    } else {
        window.and_then(|window| window.inner.flatten())
    }
}
