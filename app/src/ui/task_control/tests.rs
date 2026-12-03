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
        preserve_remote_originals: false,
        cache_limit_mib: 0,
        is_init_sync: true,
        filter: Default::default(),
        remote: vec![],
        local: vec![],
    }];
    app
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
                    TaskAction::Pause,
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
fn task_control_cannot_edit_while_settings_are_being_rebuilt() {
    isolated(
        "task_control_cannot_edit_while_settings_are_being_rebuilt",
        || {
            let mut app = fixture(Status::Paused);
            app.restarting.insert(7);
            app.begin_edit(7);
            assert!(app.editing.is_none());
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
