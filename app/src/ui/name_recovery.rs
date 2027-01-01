use super::{App, Tab};
use crate::{
    i18n::{self, Lang},
    model::Task,
    sync::{
        remote::valid_relative,
        rename_types::{
            LocalObjectIdentity, NameIssue, NameIssueState, NameRecoveryAction,
            ObservedNameDecision, RepairSelection,
        },
    },
    tasks::{Command, NameTaskRequest, NameTaskResponse},
    theme::{draw_divider, modal_frame, panel_frame, primary_button, secondary_button, Palette},
};
use egui::{vec2, Align, Align2, Context, Key, Layout, Modifiers, RichText, Ui};
use std::{
    collections::BTreeMap,
    sync::mpsc::{self, Receiver, TryRecvError},
};

#[derive(Default)]
pub(super) struct NameRecoveryUi {
    issues: BTreeMap<u32, Vec<NameIssue>>,
    confirmation: Option<Confirmation>,
    request: Option<(u32, Receiver<Result<NameTaskResponse, String>>)>,
}

struct Confirmation {
    task_id: u32,
    choice: NameChoice,
    focus_on_open: bool,
}

enum NameChoice {
    Repair {
        from: String,
        object: LocalObjectIdentity,
        basename: String,
    },
    Recovery {
        from: String,
        to: Option<String>,
        action: NameRecoveryAction,
    },
    Adopt(ObservedNameDecision),
}

impl NameChoice {
    fn request(&self) -> Option<NameTaskRequest> {
        match self {
            Self::Repair {
                from,
                object,
                basename,
            } => {
                if basename.contains('/') || !valid_relative(basename) {
                    return None;
                }
                let target = from.rsplit_once('/').map_or_else(
                    || basename.clone(),
                    |(parent, _)| format!("{parent}/{basename}"),
                );
                (target != *from).then(|| {
                    NameTaskRequest::Repair(RepairSelection {
                        object: object.clone(),
                        from: from.clone(),
                        target,
                    })
                })
            }
            Self::Recovery { from, action, .. } => Some(NameTaskRequest::Recover {
                from: from.clone(),
                action: action.clone(),
            }),
            Self::Adopt(decision) => Some(NameTaskRequest::Adopt(decision.clone())),
        }
    }
}

impl NameRecoveryUi {
    pub(super) fn is_confirming(&self) -> bool {
        self.confirmation.is_some()
    }

    pub(super) fn is_working(&self) -> bool {
        self.request.is_some()
    }

    #[cfg(target_os = "linux")]
    pub(super) fn has_task_issues(&self, id: u32) -> bool {
        self.issues.contains_key(&id)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn has_issues(&self) -> bool {
        !self.issues.is_empty()
    }

    pub(super) fn update_issues(&mut self, id: u32, issues: Vec<NameIssue>) {
        if issues.is_empty() {
            self.issues.remove(&id);
        } else {
            self.issues.insert(id, issues);
        }
    }

    pub(super) fn remove_task(&mut self, id: u32) {
        self.issues.remove(&id);
        if self
            .confirmation
            .as_ref()
            .is_some_and(|confirmation| confirmation.task_id == id)
        {
            self.confirmation = None;
        }
    }

    fn confirm(&mut self, task_id: u32, choice: NameChoice) {
        self.confirmation = Some(Confirmation {
            task_id,
            choice,
            focus_on_open: true,
        });
    }
}

impl App {
    fn name_task_active(&self, task: &Task) -> bool {
        super::transfer_progress::task_is_active(task.status)
            && self.manager.progress_active(task.id)
            && !self.deleting.contains(&task.id)
            && !self.restarting.contains(&task.id)
    }

    fn send_name_request(&mut self, id: u32, request: NameTaskRequest) {
        let Some(task) = self.st.tasks.iter().find(|task| task.id == id) else {
            return;
        };
        if self.name_recovery.request.is_some() || !self.name_task_active(task) {
            self.toast(self.t("nameRecovery.resume"));
            return;
        }
        let (tx, rx) = mpsc::channel();
        match self.manager.send(id, Command::NameAction(request, tx)) {
            Ok(()) => self.name_recovery.request = Some((id, rx)),
            Err(error) => self.toast(error),
        }
    }

    pub(super) fn poll_name_recovery(&mut self) {
        let Some((id, receiver)) = &self.name_recovery.request else {
            return;
        };
        let id = *id;
        let response = match receiver.try_recv() {
            Ok(response) => response,
            Err(TryRecvError::Empty) => return,
            Err(TryRecvError::Disconnected) => Err(self.t("nameRecovery.workerStopped")),
        };
        self.name_recovery.request = None;
        match response {
            Ok(NameTaskResponse::Completed) => self.toast(self.t("nameRecovery.refreshed")),
            Ok(NameTaskResponse::RecheckQueued) => self.toast(self.t("nameRecovery.recheckQueued")),
            Ok(NameTaskResponse::Exported(path)) => self.toast(i18n::tf(
                self.lang,
                "nameRecovery.exported",
                &[("path", &path.display().to_string())],
            )),
            Ok(NameTaskResponse::Pending(detail)) => {
                self.toast(format!("{} · {detail}", self.t("nameRecovery.pending")));
            }
            Ok(NameTaskResponse::NotSubmitted(detail)) => {
                self.toast(format!(
                    "{} · {detail}",
                    self.t("nameRecovery.notSubmitted")
                ));
            }
            Ok(NameTaskResponse::AdoptionPreview(decision)) => {
                // An asynchronous preview must not replace another dialog.
                if self.tab == Tab::Tasks
                    && self.selected == Some(id)
                    && self.editing.is_none()
                    && !self.new_task
                    && !self.device.is_open()
                {
                    self.name_recovery.confirm(id, NameChoice::Adopt(decision));
                }
            }
            Err(error) => self.toast(error),
        }
    }

    pub(super) fn draw_name_recovery_link(&mut self, ui: &mut Ui, p: &Palette) {
        let Some(id) = self.name_recovery.issues.keys().next().copied() else {
            return;
        };
        let count: usize = self.name_recovery.issues.values().map(Vec::len).sum();
        if secondary_button(
            ui,
            p,
            i18n::tf(
                self.lang,
                "nameRecovery.openIssues",
                &[("count", &count.to_string())],
            ),
            vec2(0.0, 30.0),
        )
        .clicked()
        {
            self.tab = Tab::Tasks;
            self.selected = Some(id);
        }
    }

    pub(super) fn draw_task_name_recovery(&mut self, ui: &mut Ui, task: &Task, p: &Palette) {
        let Some(issues) = self.name_recovery.issues.get(&task.id) else {
            return;
        };
        let active = self.name_task_active(task);
        let idle = self.name_recovery.request.is_none();
        let lang = self.lang;
        let selected = panel_frame(p)
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.label(
                    RichText::new(i18n::t(lang, "nameRecovery.title"))
                        .strong()
                        .color(p.text),
                );
                if !active {
                    ui.label(RichText::new(i18n::t(lang, "nameRecovery.resume")).color(p.text_dim));
                } else if !idle {
                    ui.label(
                        RichText::new(i18n::t(lang, "nameRecovery.working")).color(p.text_dim),
                    );
                }
                egui::ScrollArea::vertical()
                    .id_salt(("name-issues", task.id))
                    .auto_shrink([false, true])
                    .max_height(285.0)
                    .show(ui, |ui| {
                        let mut selected = None;
                        for (index, issue) in issues.iter().enumerate() {
                            if index > 0 {
                                draw_divider(ui, p);
                            }
                            let action = ui
                                .push_id(index, |ui| {
                                    draw_issue(ui, p, lang, issue, active && idle, idle)
                                })
                                .inner;
                            if let Some(action) = action {
                                selected = Some((issue.clone(), action));
                            }
                        }
                        selected
                    })
                    .inner
            })
            .inner;
        if let Some((issue, action)) = selected {
            self.handle_name_issue(task.id, issue, action);
        }
        ui.add_space(8.0);
    }

    fn handle_name_issue(&mut self, id: u32, issue: NameIssue, action: IssueAction) {
        match action {
            IssueAction::Repair => {
                if let Some(object) = issue.object {
                    self.name_recovery.confirm(
                        id,
                        NameChoice::Repair {
                            from: issue.from,
                            object,
                            basename: String::new(),
                        },
                    );
                }
            }
            IssueAction::Recover(
                action @ (NameRecoveryAction::RestoreLocal | NameRecoveryAction::ContinueOrdinary
                    | NameRecoveryAction::DeleteRemote { .. }),
            ) => {
                self.name_recovery.confirm(
                    id,
                    NameChoice::Recovery {
                        from: issue.from,
                        to: issue.to,
                        action,
                    },
                );
            }
            IssueAction::Recheck => self.send_name_request(id, NameTaskRequest::Recheck),
            IssueAction::Recover(action) => self.send_name_request(
                id,
                NameTaskRequest::Recover {
                    from: issue.from,
                    action,
                },
            ),
            IssueAction::PreviewAdoption => {
                self.send_name_request(id, NameTaskRequest::PreviewAdoption(issue.from));
            }
            IssueAction::Export => {
                let (tx, rx) = mpsc::channel();
                self.name_recovery.request = Some((id, rx));
                std::thread::spawn(move || {
                    let _ = tx.send(export_name_issue(id, issue).map(NameTaskResponse::Exported));
                });
            }
        }
    }

    pub(super) fn draw_name_recovery_modal(&mut self, ctx: &Context, p: &Palette) {
        let Some(confirmation) = self.name_recovery.confirmation.as_mut() else {
            return;
        };
        let lang = self.lang;
        let first_frame = confirmation.focus_on_open;
        confirmation.focus_on_open = false;
        if first_frame {
            ctx.input_mut(|input| {
                input.consume_key(Modifiers::NONE, Key::Enter);
                input.consume_key(Modifiers::NONE, Key::Space);
            });
        }
        let screen = ctx.screen_rect();
        let width = (screen.width() - 54.0).clamp(100.0, 460.0);
        let mut visible = true;
        let window = egui::Window::new(i18n::t(lang, "nameRecovery.confirmTitle"))
            .id(egui::Id::new("name-recovery-confirmation"))
            .open(&mut visible)
            .order(egui::Order::Foreground)
            .frame(modal_frame(p).inner_margin(egui::Margin::same(16.0)))
            .resizable(false)
            .collapsible(false)
            .movable(false)
            .anchor(Align2::CENTER_CENTER, egui::Vec2::ZERO)
            .default_width(width)
            .min_width(width)
            .max_width(width)
            .show(ctx, |ui| {
                egui::ScrollArea::vertical()
                    .auto_shrink([false, true])
                    .max_height((screen.height() - 135.0).max(66.0))
                    .show(ui, |ui| confirmation.choice.draw(ui, p, lang));
                let request = confirmation.choice.request();
                ui.add_space(6.0);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    let confirm = ui
                        .add_enabled_ui(request.is_some() && !first_frame, |ui| {
                            primary_button(
                                ui,
                                p,
                                i18n::t(lang, "nameRecovery.confirm"),
                                vec2(0.0, 32.0),
                            )
                        })
                        .inner;
                    let cancel = secondary_button(
                        ui,
                        p,
                        i18n::t(lang, "nameRecovery.cancel"),
                        vec2(0.0, 32.0),
                    );
                    if first_frame {
                        cancel.request_focus();
                    }
                    (
                        cancel.clicked(),
                        confirm.clicked().then_some(request).flatten(),
                    )
                })
                .inner
            });
        let escape = ctx.input_mut(|input| input.consume_key(Modifiers::NONE, Key::Escape));
        let (cancel, request) = window.and_then(|result| result.inner).unwrap_or_default();
        if escape || cancel || !visible {
            self.name_recovery.confirmation = None;
        } else if let Some(request) = request {
            let id = confirmation.task_id;
            self.name_recovery.confirmation = None;
            self.send_name_request(id, request);
        }
    }
}

impl NameChoice {
    fn draw(&mut self, ui: &mut Ui, p: &Palette, lang: Lang) {
        match self {
            Self::Repair { from, basename, .. } => {
                path_label(ui, p, lang, "nameRecovery.original", from);
                ui.label(i18n::t(lang, "nameRecovery.newBasename"));
                let response =
                    ui.add(egui::TextEdit::singleline(basename).desired_width(f32::INFINITY));
                if response.changed() && (basename.contains('/') || !valid_relative(basename)) {
                    ui.label(
                        RichText::new(i18n::t(lang, "nameRecovery.invalidBasename")).color(p.warn),
                    );
                }
            }
            Self::Recovery { from, to, action } => {
                path_label(ui, p, lang, "nameRecovery.original", from);
                if let Some(to) = to {
                    path_label(ui, p, lang, "nameRecovery.related", to);
                }
                let key = match action {
                    NameRecoveryAction::RestoreLocal => "nameRecovery.restoreDescription",
                    NameRecoveryAction::DeleteRemote { .. } => "nameRecovery.deleteRemoteDescription",
                    _ => "nameRecovery.ordinaryDescription",
                };
                ui.label(i18n::t(lang, key));
            }
            Self::Adopt(decision) => {
                path_label(ui, p, lang, "nameRecovery.original", &decision.original);
                path_label(ui, p, lang, "nameRecovery.related", &decision.observed);
                ui.label(i18n::t(lang, "nameRecovery.adoptDescription"));
            }
        }
    }
}

enum IssueAction {
    Repair,
    Recheck,
    Recover(NameRecoveryAction),
    PreviewAdoption,
    Export,
}

fn draw_issue(
    ui: &mut Ui,
    p: &Palette,
    lang: Lang,
    issue: &NameIssue,
    active: bool,
    idle: bool,
) -> Option<IssueAction> {
    let t = |key| i18n::t(lang, key);
    let status = match issue.state {
        NameIssueState::Collision => "nameRecovery.collision",
        NameIssueState::Legacy => "nameRecovery.legacy",
        NameIssueState::NotSubmitted => "nameRecovery.notSubmitted",
        NameIssueState::Pending => "nameRecovery.pending",
        NameIssueState::Cleanup => "nameRecovery.cleanup",
    };
    ui.horizontal_wrapped(|ui| {
        ui.label(RichText::new(t(status)).strong().color(p.text));
        ui.label(
            RichText::new(t(if issue.enabled {
                "nameRecovery.experimentOn"
            } else {
                "nameRecovery.experimentOff"
            }))
            .color(p.text_dim),
        );
    });
    path_label(ui, p, lang, "nameRecovery.original", &issue.from);
    if let Some(to) = &issue.to {
        path_label(ui, p, lang, "nameRecovery.related", to);
    }
    ui.label(RichText::new(&issue.detail).color(p.text_secondary));
    if matches!(
        issue.state,
        NameIssueState::Pending | NameIssueState::Legacy
    ) && !issue.adopt_allowed
    {
        ui.label(RichText::new(t("nameRecovery.verifyOnly")).color(p.text_dim));
    }
    let mut action = None;
    ui.horizontal_wrapped(|ui| {
        let mut button = |ui: &mut Ui, enabled, key, result| {
            if ui
                .add_enabled_ui(enabled, |ui| {
                    secondary_button(ui, p, t(key), vec2(0.0, 29.0))
                })
                .inner
                .clicked()
            {
                action = Some(result);
            }
        };
        if issue.state == NameIssueState::NotSubmitted && issue.enabled && !issue.repair_allowed {
            button(
                ui,
                active,
                "nameRecovery.retry",
                IssueAction::Recover(NameRecoveryAction::Retry),
            );
        } else {
            button(ui, active, "nameRecovery.recheck", IssueAction::Recheck);
        }
        if issue.repair_allowed
            && issue.object.is_some()
            && matches!(
                issue.state,
                NameIssueState::Collision | NameIssueState::Legacy | NameIssueState::NotSubmitted
            )
        {
            button(ui, active, "nameRecovery.repair", IssueAction::Repair);
        }
        if issue.local_restore_allowed && issue.state == NameIssueState::NotSubmitted {
            button(
                ui,
                active,
                "nameRecovery.restore",
                IssueAction::Recover(NameRecoveryAction::RestoreLocal),
            );
        }
        if issue.ordinary_continue_allowed && issue.state == NameIssueState::NotSubmitted {
            button(
                ui,
                active,
                "nameRecovery.ordinary",
                IssueAction::Recover(NameRecoveryAction::ContinueOrdinary),
            );
        }
        if issue.remote_delete_allowed && issue.state == NameIssueState::NotSubmitted {
            if let Some(plan_id) = issue.remote_delete_plan_id.clone() {
                button(
                    ui,
                    active,
                    "nameRecovery.deleteRemote",
                    IssueAction::Recover(NameRecoveryAction::DeleteRemote { plan_id }),
                );
            }
        }
        if issue.adopt_allowed && issue.state == NameIssueState::Legacy {
            button(
                ui,
                active,
                "nameRecovery.adopt",
                IssueAction::PreviewAdoption,
            );
        }
        button(ui, idle, "nameRecovery.export", IssueAction::Export);
    });
    action
}

fn path_label(ui: &mut Ui, p: &Palette, lang: Lang, key: &str, path: &str) {
    ui.horizontal_wrapped(|ui| {
        ui.label(RichText::new(i18n::t(lang, key)).color(p.text_dim));
        ui.label(RichText::new(path).color(p.text).monospace());
    });
}

fn export_name_issue(id: u32, mut issue: NameIssue) -> Result<std::path::PathBuf, String> {
    issue.detail = crate::desktop_settings::redact(&issue.detail);
    let suffix = crate::sync::client::uuid()?;
    let dest = crate::session::state_path(&format!("name-recovery-{id}-{suffix}.json"));
    let data = serde_json::to_vec_pretty(&issue).map_err(|error| error.to_string())?;
    crate::sync::runner::atomic_write(&dest, &data)?;
    Ok(dest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task4_name_recovery_request_keeps_the_selected_identity() {
        let mut panel = NameRecoveryUi::default();
        let original = LocalObjectIdentity::FuseInode(11);
        panel.confirm(
            37,
            NameChoice::Repair {
                from: "archive/Original.txt".into(),
                object: original.clone(),
                basename: "independent.txt".into(),
            },
        );
        // Another poll can observe replacement of the row while the dialog
        // is open. Submission must still refer to the original selected inode.
        panel.update_issues(
            37,
            vec![NameIssue {
                from: "archive/Original.txt".into(),
                to: None,
                detail: String::new(),
                state: NameIssueState::Collision,
                object: Some(LocalObjectIdentity::FuseInode(16)),
                repair_allowed: true,
                enabled: true,
                adopt_allowed: false,
                local_restore_allowed: false,
                ordinary_continue_allowed: false,
                remote_delete_allowed: false,
                remote_delete_plan_id: None,
            }],
        );
        let dialog = panel.confirmation.unwrap();
        let Some(NameTaskRequest::Repair(selection)) = dialog.choice.request() else {
            panic!("independent rename never produced a repair request");
        };
        assert_eq!(dialog.task_id, 37);
        assert_eq!(selection.object, original);
        assert_eq!(selection.from, "archive/Original.txt");
        assert_eq!(selection.target, "archive/independent.txt");
    }

    #[test]
    fn task4_name_recovery_rejects_cross_parent_and_noop_inputs() {
        for basename in [
            "../escape",
            ".",
            "Original.txt",
            "dir/escape",
            "with\\slash",
            "",
        ] {
            let choice = NameChoice::Repair {
                from: "archive/Original.txt".into(),
                object: LocalObjectIdentity::FuseInode(11),
                basename: basename.into(),
            };
            assert!(choice.request().is_none(), "{basename:?}");
        }
    }
}
