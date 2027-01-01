use super::super::*;
use super::{TaskAction, WorkerPhase};
use crate::tasks::{control_test_support, Command, Event};

fn isolated(name: &str, exercise: impl FnOnce()) {
    const CHILD: &str = "FNSYNC_TEST_TASK_CONTROL";
    if std::env::var_os(CHILD).is_some() {
        exercise();
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            &format!("ui::task_control::tests::{name}"),
            "--nocapture",
        ])
        .env("XDG_CONFIG_HOME", dir.path())
        .env(CHILD, "1")
        .status()
        .unwrap();
    assert!(status.success());
}

fn fixture(status: Status) -> App {
    let mut app = App::new(None);
    app.restore_tasks = false;
    app.lang = Lang::En;
    app.accounts.clear();
    app.st.tasks = vec![Task {
        id: 7,
        nas_id: 1,
        name: "control fixture".into(),
        mode: Mode::TwoWay,
        nas_path: "/vol1/1/fixture".into(),
        pc_path: "/tmp/fixture".into(),
        status,
        run_intent: None,
        open_cloud: false,
        preserve_remote_originals: false, conflict_preference: Default::default(),
        cache_limit_mib: 0,
        is_init_sync: true,
        filter: Default::default(),
        remote: vec![],
        local: vec![],
    }];
    app
}

#[test]
fn fix026_e06_tray_snapshot_never_stats_the_mountpoint() {
    isolated("fix026_e06_tray_snapshot_inner", || {
        let mut app = fixture(Status::Monitoring);
        // The task root does not exist and is never created: any stat would
        // be visible as a missing-path result on the old behavior.
        app.st.tasks[0].pc_path = "/tmp/fnsync-e06-nonexistent-root".into();
        app.recent_logs = vec![crate::model::LogEntry {
            task_id: Some(7), at: 0, task: "control fixture".into(),
            file: "sub/文档.txt".into(), action: "up".into(), ok: true, detail: String::new(),
        }];
        // Publishing the snapshot is a pure view over the task list and the
        // log entries: no filesystem access on the UI thread.
        let snapshot = app.tray_snapshot();
        let entry = snapshot.recent.first().expect("a recent entry was dropped");
        // The folder is derived by pure path joining, even though the root
        // does not exist on this machine.
        assert_eq!(
            entry.open_path.as_deref(),
            Some(std::path::Path::new("/tmp/fnsync-e06-nonexistent-root/sub")),
            "the tray snapshot consulted the filesystem for the log folder"
        );
    });
}

#[test]
fn fix026_e06_tray_snapshot_inner() {}

#[test]
fn fix026_f04_can_recheck_follows_the_worker_phase() {
    use crate::task_activity::WorkerPhase;
    use crate::tasks::control_test_support::worker;
    isolated("fix026_f04_can_recheck_inner", || {
        for (phase, expected) in [
            (WorkerPhase::Starting, false),
            (WorkerPhase::Running, true),
            (WorkerPhase::Paused, false),
            (WorkerPhase::Stopping, false),
        ] {
            let mut app = fixture(Status::Monitoring);
            app.st.tasks[0].run_intent = Some(crate::model::RunIntent::Running);
            let (_commands, release) = worker(&mut app.manager, phase, false);
            let can = app.can_recheck(7);
            assert_eq!(can, expected, "can_recheck for {phase:?}");
            // A click while starting must not deliver a command.
            let before = app.st.tasks[0].status;
            app.recheck_task(7);
            if !expected {
                assert_eq!(app.st.tasks[0].status, before, "a refused recheck changed the status for {phase:?}");
            }
            drop(release);
        }
    });
}

#[test]
fn fix026_f04_can_recheck_inner() {}

#[test]
fn fix026_f04_deleting_one_task_keeps_another_selection() {
    use crate::tasks::control_test_support::worker;
    isolated("fix026_f04_selection_inner", || {
        let mut app = fixture(Status::Monitoring);
        // Task 7 is running (can be deleted); task 8 exists and is selected.
        let mut second = app.st.tasks[0].clone();
        second.id = 8;
        second.name = "second fixture".into();
        second.pc_path = "/tmp/fixture-two".into();
        app.st.tasks.push(second);
        app.st.tasks[0].run_intent = Some(crate::model::RunIntent::Running);
        let (_commands, release) = worker(&mut app.manager, crate::task_activity::WorkerPhase::Running, false);
        app.selected = Some(8);
        app.delete_task(7);
        // The async delete of task 7 keeps the selection on task 8.
        assert_eq!(app.selected, Some(8), "deleting another task cleared the selection");
        // The stopping event for task 7 must not clear task 8's selection.
        crate::tasks::control_test_support::emit(&app.manager, crate::tasks::Event {
            id: 7, status: Status::Paused, report: Ok(Default::default()), stopped: true, on_demand: false,
        });
        let mut polled = false;
        for _ in 0..50 {
            app.pump_channels_for_test();
            if !app.deleting.contains(&7) { polled = true; break; }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert!(polled, "the stopped event was never processed");
        assert_eq!(app.selected, Some(8), "the stop completion cleared another task's selection");
        assert!(!app.st.tasks.iter().any(|t| t.id == 7), "task 7 was not removed");
        assert!(app.st.tasks.iter().any(|t| t.id == 8), "task 8 was removed");
        drop(release);
    });
}

#[test]
fn fix026_f04_selection_inner() {}

#[test]
fn failed_round_keeps_completed_file_events_and_task_names() {
    isolated("failed_round_keeps_completed_file_events_and_task_names", || {
        let mut app = fixture(Status::Monitoring);
        app.st.tasks[0].name = "每日资料同步".into();
        app.accept_task_event(Event {
            id: 7, status: Status::Failed, stopped: false, on_demand: false,
            report: Ok(crate::sync::runner::Report {
                failed: 1, events: vec![("folder/finished.txt".into(), "up".into())],
                errors: vec!["folder/failed.txt：权限不足".into()], ..Default::default()
            }),
        });
        assert_eq!(app.st.logs.len(), 2, "a failed round lost its file outcomes");
        assert!(app.st.logs.iter().all(|entry| entry.task == "每日资料同步" && entry.task_id == Some(7)));
        assert_eq!(app.st.logs[0].file, "folder/finished.txt");
        assert!(app.st.logs[0].ok);
        assert_eq!(app.st.logs[1].action, "error");
        assert!(!app.st.logs[1].ok);
        assert_eq!(app.st.logs[1].detail, "folder/failed.txt：权限不足");
    });
}

#[test]
fn file_outcomes_keep_their_time_path_and_are_not_logged_twice() {
    isolated("file_outcomes_keep_their_time_path_and_are_not_logged_twice", || {
        let mut app = fixture(Status::Monitoring);
        let mut report = crate::sync::runner::Report::default();
        report.record_event_detail("nested/done.txt", "rename", "old.txt → nested/done.txt".into());
        report.record_error("nested/failed.txt", "nested/failed.txt：permission denied".into());
        report.operation_logs[0].at = 1234;
        report.operation_logs[1].at = 5678;
        report.failed = 1;
        app.accept_task_event(Event { id: 7, status: Status::PartialSuccess,
            stopped: false, on_demand: false, report: Ok(report) });
        assert_eq!(app.st.logs.len(), 2);
        assert_eq!((app.st.logs[0].at, app.st.logs[1].at), (1234, 5678));
        assert_eq!(app.st.logs[0].file, "nested/done.txt");
        assert_eq!(app.st.logs[1].file, "nested/failed.txt");
        assert_eq!(app.st.logs[0].detail, "old.txt → nested/done.txt");
        assert!(app.st.logs.iter().all(|entry| entry.task == "control fixture"));
    });
}

#[test]
fn delivered_file_logs_are_not_recreated_from_the_round_summary() {
    isolated("delivered_file_logs_are_not_recreated_from_the_round_summary", || {
        let mut app = fixture(Status::Monitoring);
        let (sender, delivered) = std::sync::mpsc::channel();
        let mut report = crate::sync::runner::Report {
            log_sink: Some((7, "control fixture".into(), sender)), ..Default::default()
        };
        report.record_event("done.txt", "up");
        report.record_error("failed.txt", "permission denied".into());
        app.st.logs.extend(delivered.try_iter());
        assert_eq!(app.st.logs.len(), 2);
        assert!(app.st.logs.iter().all(|entry| entry.task_id == Some(7)));
        app.accept_task_event(Event { id: 7, status: Status::PartialSuccess,
            stopped: false, on_demand: false, report: Ok(report) });
        assert_eq!(app.st.logs.len(), 2);
    });
}

fn ready_account(app: &mut App) {
    let form = session::ConnectForm {
        address: "127.0.0.1:9".into(),
        username: "fixture".into(),
        password: "fixture".into(),
        ..Default::default()
    };
    let target = Target {
        host: "127.0.0.1".into(),
        port: 9,
        https: false,
    };
    app.account_auth.insert(
        1,
        crate::sync::client::AccountAuth::new(target.clone(), &form),
    );
    app.accounts = vec![session::Account {
        id: 1,
        form,
        target,
    }];
}

fn click_detail(app: &mut App, key: &str) {
    let ctx = egui::Context::default();
    let mut frame = |events| {
        ctx.run(
            egui::RawInput {
                screen_rect: Some(egui::Rect::from_min_size(
                    egui::Pos2::ZERO,
                    vec2(900., 900.),
                )),
                events,
                ..Default::default()
            },
            |ctx| {
                let task = app.st.tasks[0].clone();
                let palette = app.palette(ctx);
                egui::CentralPanel::default().show(ctx, |ui| app.task_detail(ui, &task, &palette));
            },
        )
    };
    let label = crate::i18n::t(Lang::En, key);
    let output = frame(Vec::new());
    let point = output
        .shapes
        .iter()
        .find_map(|shape| match &shape.shape {
            egui::Shape::Text(text) if text.galley.text() == label => {
                Some(text.visual_bounding_rect().center())
            }
            _ => None,
        })
        .expect("the expected detail control should be visible");
    for pressed in [true, false] {
        frame(vec![
            egui::Event::PointerMoved(point),
            egui::Event::PointerButton {
                pos: point,
                pressed,
                button: egui::PointerButton::Primary,
                modifiers: Default::default(),
            },
        ]);
    }
}

#[test]
fn task_control_confirms_only_the_current_deletion_plan() {
    isolated("task_control_confirms_only_the_current_deletion_plan", || {
        use crate::sync::runner::{BlockedRemoteDeletes, Report};
        let mut app = fixture(Status::PartialSuccess);
        let (commands, _release) =
            control_test_support::worker(&mut app.manager, WorkerPhase::Running, false);
        let show_plan = |app: &mut App, plan_id: String| {
            app.accept_task_event(Event {
                id: 7, status: Status::PartialSuccess, stopped: false, on_demand: false,
                report: Ok(Report {
                    blocked_remote_deletes: Some(BlockedRemoteDeletes {
                        count: 6, limit: 5, sample_paths: vec!["file.txt".into()], plan_id,
                    }),
                    ..Report::default()
                }),
            });
        };
        show_plan(&mut app, "a".repeat(64));
        click_detail(&mut app, "task.remoteDeletesReview");
        assert!(commands.try_recv().is_err());
        let next = "b".repeat(64);
        show_plan(&mut app, next.clone());
        assert!(app.confirming_remote_deletes.is_none());
        click_detail(&mut app, "task.remoteDeletesReview");
        click_detail(&mut app, "task.remoteDeletesConfirm");
        assert!(matches!(commands.try_recv().unwrap(), Command::ApproveRemoteDeletes(id) if id == next));
        assert!(!app.blocked_remote_deletes.contains_key(&7));
        assert_eq!(app.st.tasks[0].status, Status::Checking);
    });
}

fn deletion_plan() -> crate::sync::runner::BlockedRemoteDeletes {
    crate::sync::runner::BlockedRemoteDeletes {
        count: 6, limit: 5, sample_paths: vec!["file.txt".into()], plan_id: "a".repeat(64),
    }
}

fn detail_texts(app: &mut App) -> Vec<String> {
    let ctx = egui::Context::default();
    let output = ctx.run(egui::RawInput {
        screen_rect: Some(egui::Rect::from_min_size(egui::Pos2::ZERO, vec2(900., 900.))),
        ..Default::default()
    }, |ctx| {
        let task = app.st.tasks[0].clone();
        let palette = app.palette(ctx);
        egui::CentralPanel::default().show(ctx, |ui| app.task_detail(ui, &task, &palette));
    });
    output.shapes.iter().filter_map(|shape| match &shape.shape {
        egui::Shape::Text(text) => Some(text.galley.text().to_owned()),
        _ => None,
    }).collect()
}

#[test]
fn task_control_blocked_round_keeps_name_issues_and_logs_events() {
    isolated("task_control_blocked_round_keeps_name_issues_and_logs_events", || {
        use crate::model::LocalFile;
        use crate::sync::{rename_types::{NameIssue, NameIssueState}, runner::Report};
        let mut app = fixture(Status::Monitoring);
        app.st.tasks[0].local = vec![LocalFile { path: "previous.txt".into(), size: 3, placeholder: false }];
        app.st.tasks[0].remote = vec![("previous.txt".into(), 3)];
        app.scan = Some((7, Report { events: vec![("previous.txt".into(), "up".into())], ..Report::default() }));
        let issue = NameIssue {
            from: "A.txt".into(), to: None, detail: "unresolved name collision".into(),
            state: NameIssueState::Collision, object: None, repair_allowed: false,
            adopt_allowed: false, local_restore_allowed: false, ordinary_continue_allowed: false, enabled: true,
            remote_delete_allowed: false, remote_delete_plan_id: None,
        };
        app.name_recovery.update_issues(7, vec![issue.clone()]);
        let logs = app.st.logs.len();
        app.accept_task_event(Event {
            id: 7, status: Status::PartialSuccess, stopped: false, on_demand: false,
            report: Ok(Report {
                blocked_remote_deletes: Some(deletion_plan()), name_issues: vec![issue],
                events: vec![("renamed.txt".into(), "renamed".into())],
                errors: vec!["new collision".into()], ..Report::default()
            }),
        });
        assert_eq!(app.st.logs.len(), logs + 2);
        assert_eq!(app.st.logs[logs].file, "renamed.txt");
        assert_eq!(app.st.logs[logs + 1].detail, "new collision");
        assert_eq!(app.st.tasks[0].local[0].path, "previous.txt");
        assert_eq!(app.st.tasks[0].remote, vec![("previous.txt".into(), 3)]);
        assert_eq!(app.scan.as_ref().unwrap().1.events[0].0, "previous.txt");
        assert!(detail_texts(&mut app).iter().any(|text| text == "unresolved name collision"));
    });
}

#[test]
fn task_control_expired_approval_notifies_and_keeps_snapshot() {
    isolated("task_control_expired_approval_notifies_and_keeps_snapshot", || {
        use crate::model::LocalFile;
        use crate::sync::runner::Report;
        let mut app = fixture(Status::Checking);
        app.st.tasks[0].local = vec![LocalFile { path: "previous.txt".into(), size: 3, placeholder: false }];
        app.st.tasks[0].remote = vec![("previous.txt".into(), 3)];
        app.scan = Some((7, Report { events: vec![("previous.txt".into(), "up".into())], ..Report::default() }));
        app.blocked_remote_deletes.insert(7, deletion_plan());
        app.confirming_remote_deletes = Some((7, "a".repeat(64)));
        let logs = app.st.logs.len();
        app.accept_task_event(Event {
            id: 7, status: Status::PartialSuccess, stopped: false, on_demand: false,
            report: Ok(Report {
                stale_remote_delete_approval: true,
                errors: vec!["删除计划已过期，请重新检查同步任务".into()], ..Report::default()
            }),
        });
        assert_eq!(app.toast.as_ref().unwrap().0, crate::i18n::t(Lang::En, "task.remoteDeletesExpired"));
        assert_eq!(app.st.logs.len(), logs + 1);
        assert!(app.st.logs[logs].detail.contains("删除计划已过期"));
        assert!(app.blocked_remote_deletes.is_empty());
        assert!(app.confirming_remote_deletes.is_none());
        assert_eq!(app.st.tasks[0].local[0].path, "previous.txt");
        assert_eq!(app.st.tasks[0].remote, vec![("previous.txt".into(), 3)]);
        assert_eq!(app.scan.as_ref().unwrap().1.events[0].0, "previous.txt");
    });
}

#[test]
fn task_control_delete_without_worker_clears_delete_plan_state() {
    isolated("task_control_delete_without_worker_clears_delete_plan_state", || {
        let mut app = fixture(Status::Paused);
        app.blocked_remote_deletes.insert(7, deletion_plan());
        app.confirming_remote_deletes = Some((7, "a".repeat(64)));
        app.delete_task(7);
        assert!(app.st.tasks.is_empty());
        assert!(app.blocked_remote_deletes.is_empty());
        assert!(app.confirming_remote_deletes.is_none());
    });
}

#[test]
fn task_control_hides_delete_plan_for_inapplicable_tasks() {
    isolated("task_control_hides_delete_plan_for_inapplicable_tasks", || {
        for (mode, preserve) in [(Mode::TwoWay, true), (Mode::UploadOnly, false), (Mode::DownloadOnly, false)] {
            let mut app = fixture(Status::PartialSuccess);
            app.st.tasks[0].mode = mode;
            app.st.tasks[0].preserve_remote_originals = preserve;
            app.blocked_remote_deletes.insert(7, deletion_plan());
            assert!(!detail_texts(&mut app).iter().any(|text| text.contains("This sync round was blocked")));
        }
    });
}

#[test]
fn task_control_delete_send_failure_keeps_the_task() {
    isolated("task_control_delete_send_failure_keeps_the_task", || {
        let mut app = fixture(Status::Paused);
        app.confirming_delete = Some(7);
        let (commands, _release) =
            control_test_support::worker(&mut app.manager, WorkerPhase::Paused, false);
        drop(commands);
        click_detail(&mut app, "ui.confirmDelete");
        assert_eq!(app.st.tasks.len(), 1);
        assert!(!app.deleting.contains(&7));
        assert!(app.toast.is_some());
    });
}

#[test]
fn task_control_delete_is_disabled_during_settings_rebuild() {
    isolated(
        "task_control_delete_is_disabled_during_settings_rebuild",
        || {
            let mut app = fixture(Status::Paused);
            app.confirming_delete = Some(7);
            app.restarting.insert(7);
            let (commands, _release) =
                control_test_support::worker(&mut app.manager, WorkerPhase::Paused, false);
            click_detail(&mut app, "ui.confirmDelete");
            assert!(commands.try_recv().is_err());
            assert_eq!(app.st.tasks.len(), 1);
        },
    );
}

#[test]
fn failed_running_task_retries_without_a_pause_cycle() {
    isolated("failed_running_task_retries_without_a_pause_cycle", || {
        let mut app = fixture(Status::Failed);
        ready_account(&mut app);
        app.st.tasks[0].run_intent = Some(RunIntent::Running);
        let (commands, _release) = control_test_support::worker(&mut app.manager, WorkerPhase::Running, false);
        assert_eq!(app.task_action(&app.st.tasks[0]), TaskAction::Retry);
        app.activate_task(7);
        assert!(matches!(commands.recv_timeout(std::time::Duration::from_secs(1)).unwrap(), Command::Recheck));
        assert_eq!(app.st.tasks[0].run_intent, Some(RunIntent::Running));
    });
}

#[test]
fn task_control_actions_follow_intent_and_actual_worker_phase() {
    isolated(
        "task_control_actions_follow_intent_and_actual_worker_phase",
        || {
            let cases = [
                (
                    Status::Connecting,
                    Some(WorkerPhase::Starting),
                    RunIntent::Running,
                    TaskAction::Pause,
                ),
                (
                    Status::Failed,
                    Some(WorkerPhase::Running),
                    RunIntent::Running,
                    TaskAction::Retry,
                ),
                (
                    Status::Paused,
                    Some(WorkerPhase::Paused),
                    RunIntent::Paused,
                    TaskAction::Resume,
                ),
                (
                    Status::Paused,
                    Some(WorkerPhase::Pausing),
                    RunIntent::Paused,
                    TaskAction::Busy("task.pausing"),
                ),
                (Status::Failed, None, RunIntent::Running, TaskAction::Retry),
                (
                    Status::AccountError,
                    None,
                    RunIntent::Running,
                    TaskAction::Repair,
                ),
            ];
            for (status, phase, intent, expected) in cases {
                let mut app = fixture(status);
                ready_account(&mut app);
                app.st.tasks[0].run_intent = Some(intent);
                let _worker =
                    phase.map(|phase| control_test_support::worker(&mut app.manager, phase, false));
                assert_eq!(app.task_action(&app.st.tasks[0]), expected);
            }
        },
    );
}

#[test]
fn task_control_recheck_does_not_resume_or_change_intent() {
    isolated(
        "task_control_recheck_does_not_resume_or_change_intent",
        || {
            let mut app = fixture(Status::Failed);
            app.st.tasks[0].run_intent = Some(RunIntent::Running);
            let (commands, _release) =
                control_test_support::worker(&mut app.manager, WorkerPhase::Running, false);
            app.recheck_task(7);
            assert!(matches!(commands.try_recv().unwrap(), Command::Recheck));
            assert!(commands.try_recv().is_err());
            assert_eq!(app.st.tasks[0].status, Status::Checking);
            assert!(app.st.tasks[0].wants_running());
        },
    );
}

#[test]
fn task_control_resume_waits_for_settings_rebuild() {
    isolated("task_control_resume_waits_for_settings_rebuild", || {
        let mut app = fixture(Status::Paused);
        app.st.tasks[0].run_intent = Some(RunIntent::Paused);
        app.restarting.insert(7);
        let (commands, _release) =
            control_test_support::worker(&mut app.manager, WorkerPhase::Stopping, false);
        app.run_real_scan(7);
        assert!(app.st.tasks[0].wants_running());
        assert!(commands.try_recv().is_err());
    });
}

#[test]
fn task_control_stale_pause_does_not_undo_a_later_resume() {
    isolated(
        "task_control_stale_pause_does_not_undo_a_later_resume",
        || {
            let mut app = fixture(Status::Connecting);
            app.st.tasks[0].run_intent = Some(RunIntent::Running);
            let (_commands, _release) =
                control_test_support::worker(&mut app.manager, WorkerPhase::Starting, false);
            control_test_support::emit(
                &app.manager,
                Event {
                    id: 7,
                    status: Status::Paused,
                    report: Ok(Default::default()),
                    stopped: false,
                    on_demand: false,
                },
            );
            app.pump_channels();
            assert_eq!(app.st.tasks[0].status, Status::Connecting);
            assert!(app.st.tasks[0].wants_running());
        },
    );
}

#[test]
fn task_control_legacy_status_migrates_without_erasing_explicit_intent() {
    isolated(
        "task_control_legacy_status_migrates_without_erasing_explicit_intent",
        || {
            for (status, expected) in [
                (Status::Paused, false),
                (Status::Pausing, false),
                (Status::Failed, true),
            ] {
                let mut app = fixture(status);
                app.st.tasks[0].run_intent = None;
                app.save_tasks();
                let restored = App::new(None);
                assert_eq!(restored.st.tasks[0].wants_running(), expected);
            }
        },
    );
}

#[test]
fn task_control_phase_progress_is_visible_in_collapsed_cards() {
    isolated(
        "task_control_phase_progress_is_visible_in_collapsed_cards",
        || {
            for language in Lang::all() {
                for width in [420., 900.] {
                    let mut app = fixture(Status::Connecting);
                    app.lang = language;
                    app.st.tasks[0].open_cloud = true;
                    let (_commands, _release) =
                        control_test_support::worker(&mut app.manager, WorkerPhase::Starting, true);
                    let ctx = egui::Context::default();
                    let output = ctx.run(
                        egui::RawInput {
                            screen_rect: Some(egui::Rect::from_min_size(
                                egui::Pos2::ZERO,
                                vec2(width, 700.),
                            )),
                            ..Default::default()
                        },
                        |ctx| {
                            egui::CentralPanel::default().show(ctx, |ui| app.task_card(ui, 7));
                        },
                    );
                    let label = app.t("task.phase.connect");
                    assert!(output.shapes.iter().any(|shape| matches!(&shape.shape,
                    egui::Shape::Text(text) if text.galley.text() == label)));
                }
            }
        },
    );
}

#[test]
fn task_control_can_pause_a_failed_task_without_a_worker() {
    isolated(
        "task_control_can_pause_a_failed_task_without_a_worker",
        || {
            let mut app = fixture(Status::Failed);
            app.pause_task(7);
            assert!(!app.st.tasks[0].wants_running());
            let restored = App::new(None);
            assert!(!restored.st.tasks[0].wants_running());
        },
    );
}

#[test]
fn task_control_failed_round_does_not_restore_an_explicitly_paused_task() {
    isolated(
        "task_control_failed_round_does_not_restore_an_explicitly_paused_task",
        || {
            let mut app = fixture(Status::Paused);
            app.st.tasks[0].run_intent = Some(RunIntent::Paused);
            control_test_support::emit(
                &app.manager,
                Event {
                    id: 7,
                    status: Status::Failed,
                    report: Err("connection interrupted".into()),
                    stopped: true,
                    on_demand: false,
                },
            );
            app.pump_channels();
            let mut restored = App::new(None);
            restored.accounts.push(session::Account {
                id: 1,
                form: Default::default(),
                target: Target {
                    host: "127.0.0.1".into(),
                    port: 9,
                    https: false,
                },
            });
            restored.background_update();
            assert_eq!(restored.st.tasks[0].status, Status::Failed);
            assert!(!restored.manager.active());
        },
    );
}

#[test]
fn task_control_rebuild_uses_intent_after_the_old_worker_exits() {
    isolated(
        "task_control_rebuild_uses_intent_after_the_old_worker_exits",
        || {
            let mut app = fixture(Status::Connecting);
            app.st.tasks[0].run_intent = Some(RunIntent::Running);
            app.restarting.insert(7);
            control_test_support::emit(
                &app.manager,
                Event {
                    id: 7,
                    status: Status::Paused,
                    report: Ok(Default::default()),
                    stopped: true,
                    on_demand: false,
                },
            );
            app.pump_channels();
            assert_ne!(
                app.st.tasks[0].status,
                Status::Paused,
                "the resume request must be attempted"
            );
            assert!(app.st.tasks[0].wants_running());
            assert!(!app.restarting.contains(&7));
        },
    );
}

#[test]
fn task_control_failed_cleanup_releases_the_rebuild_wait() {
    isolated(
        "task_control_failed_cleanup_releases_the_rebuild_wait",
        || {
            let mut app = fixture(Status::Paused);
            app.restarting.insert(7);
            control_test_support::emit(
                &app.manager,
                Event {
                    id: 7,
                    status: Status::Failed,
                    report: Err("unmount failed".into()),
                    stopped: true,
                    on_demand: false,
                },
            );
            app.pump_channels();
            assert!(!app.restarting.contains(&7));
            assert_eq!(app.st.tasks[0].status, Status::Failed);
            assert!(!app.manager.active());
        },
    );
}

#[test]
fn task_control_settings_remain_read_only_while_being_rebuilt() {
    isolated(
        "task_control_settings_remain_read_only_while_being_rebuilt",
        || {
            let mut app = fixture(Status::Paused);
            app.restarting.insert(7);
            app.begin_edit(7);
            assert_eq!(app.editing, Some(7));
            assert!(!app.task_editable(&app.st.tasks[0]));
        },
    );
}

#[test]
fn task_control_detail_has_one_resume_action_and_no_redundant_start() {
    isolated(
        "task_control_detail_has_one_resume_action_and_no_redundant_start",
        || {
            let mut app = fixture(Status::Paused);
            let task = app.st.tasks[0].clone();
            let ctx = egui::Context::default();
            let output = ctx.run(
                egui::RawInput {
                    screen_rect: Some(egui::Rect::from_min_size(
                        egui::Pos2::ZERO,
                        vec2(900., 700.),
                    )),
                    ..Default::default()
                },
                |ctx| {
                    let palette = app.palette(ctx);
                    egui::CentralPanel::default()
                        .show(ctx, |ui| app.task_detail(ui, &task, &palette));
                },
            );
            let texts: Vec<_> = output
                .shapes
                .iter()
                .filter_map(|shape| match &shape.shape {
                    egui::Shape::Text(text) => Some(text.galley.text()),
                    _ => None,
                })
                .collect();
            assert!(!texts.contains(&app.t("task.start").as_str()));
            assert_eq!(
                texts
                    .iter()
                    .filter(|text| **text == app.t("task.resume"))
                    .count(),
                1
            );
        },
    );
}

#[test]
fn fix026_b01_stale_stop_event_does_not_restore_cloud_setting() {
    isolated("fix026_b01_stale_stop_event_does_not_restore_cloud_setting", || {
        let mut app = fixture(Status::Paused);
        // The settings page already saved the new intent: cloud off.
        assert!(!app.st.tasks[0].open_cloud);
        app.restarting.insert(7);
        app.accept_task_event(Event {
            id: 7, status: Status::Paused, stopped: true, on_demand: true,
            report: Ok(crate::sync::runner::Report::default()),
        });
        assert!(!app.st.tasks[0].open_cloud, "rebuild stop event must not restore the old open_cloud");
        assert!(!app.restarting.contains(&7));
    });
}

#[test]
fn fix026_b01_rebuilding_worker_non_stop_tail_does_not_write_on_demand() {
    isolated("fix026_b01_rebuilding_worker_non_stop_tail_does_not_write_on_demand", || {
        let mut app = fixture(Status::Paused);
        app.restarting.insert(7);
        app.accept_task_event(Event {
            id: 7, status: Status::Paused, stopped: false, on_demand: true,
            report: Ok(crate::sync::runner::Report::default()),
        });
        assert!(!app.st.tasks[0].open_cloud, "a non-stop tail from a rebuilding worker must not sync on_demand");
        assert!(app.restarting.contains(&7), "non-stop events never finish the rebuild");
    });
}

#[test]
fn fix026_b01_rebuild_stop_failure_keeps_intent_and_clears_restarting() {
    isolated("fix026_b01_rebuild_stop_failure_keeps_intent_and_clears_restarting", || {
        let mut app = fixture(Status::Paused);
        app.restarting.insert(7);
        app.accept_task_event(Event {
            id: 7, status: Status::Failed, stopped: true, on_demand: true,
            report: Err("stop failed".into()),
        });
        assert!(!app.st.tasks[0].open_cloud, "failed rebuild stop must not restore open_cloud");
        assert!(!app.restarting.contains(&7));
        assert!(app.st.logs.iter().any(|entry| entry.action == "error" && entry.detail == "stop failed"));
    });
}

#[test]
fn fix026_b01_normal_on_demand_event_still_syncs_mode_and_stopped_does_not() {
    isolated("fix026_b01_normal_on_demand_event_still_syncs_mode_and_stopped_does_not", || {
        let mut app = fixture(Status::Monitoring);
        app.accept_task_event(Event {
            id: 7, status: Status::Monitoring, stopped: false, on_demand: true,
            report: Ok(crate::sync::runner::Report::default()),
        });
        assert!(app.st.tasks[0].open_cloud, "an active on-demand worker must keep the UI in on-demand mode");
        // A stopped event from a current worker must not write the saved mode.
        let mut app = fixture(Status::Monitoring);
        app.accept_task_event(Event {
            id: 7, status: Status::Paused, stopped: true, on_demand: true,
            report: Ok(crate::sync::runner::Report::default()),
        });
        assert!(!app.st.tasks[0].open_cloud, "a stopped event must not overwrite the saved on-demand intent");
    });
}
