use super::*;
use crate::{desktop_settings::ExportKind, model::LogEntry};

#[test]
fn team_folder_labels_show_the_team_category_without_a_numeric_owner() {
    assert_eq!(nas_folder_label(Lang::ZhCn, "/vol5/@team/团队工程"), "存储空间 5 / 团队文件 / 团队工程");
    assert_eq!(nas_folder_label(Lang::En, "/vol2/@team/Reports"), "Volume 2 / Team Files / Reports");
}

fn app_with_nas_account(target: crate::proto::addr::Target) -> App {
    let mut app = App::new(None);
    app.restore_tasks = false;
    app.wizard.account = Some(7);
    let auth = crate::sync::client::AccountAuth::new(target, &crate::session::ConnectForm {
        username:"fixture".into(), password:"fixture".into(), uid:"17".into(),
        server_machine_id:"nas".into(), auth_device_id:"team-directory-fixture".into(), ..Default::default()
    });
    app.account_auth.insert(7, auth);
    app
}

#[test]
fn nas_folder_listing_uses_the_selected_account_and_team_catalog() {
    isolated("nas_folder_listing_uses_the_selected_account_and_team_catalog", || {
        use crate::sync::client::team_folder_tests::fixture;
        use serde_json::json;
        let (target, server) = fixture(vec![
            ("file.team.lsDir", vec![json!({"files":[{"name":"Reports","v":5}]}), json!({"result":"succ"})]),
            ("file.ls", vec![json!({"files":[{"name":"资料","dir":1,"size":0,"mtim":1,"btim":1}]}),
                json!({"result":"succ"})]),
        ]);
        let other = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        other.set_nonblocking(true).unwrap();
        let mut app = app_with_nas_account(target);
        app.account_auth.insert(8, crate::sync::client::AccountAuth::new(crate::proto::addr::Target {
            host:"127.0.0.1".into(), port:other.local_addr().unwrap().port(), https:false
        }, &crate::session::ConnectForm { username:"other".into(), password:"fixture".into(),
            uid:"18".into(), server_machine_id:"nas".into(), ..Default::default() }));
        let result = app.folder_listing(false, "/vol5/@team/Reports".into())
            .recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        drop(app);
        let requests = server.join().unwrap();
        assert_eq!(result.unwrap().folders, ["/vol5/@team/Reports/资料"]);
        assert_eq!(requests, ["file.team.lsDir", "file.ls"]);
        assert!(other.accept().is_err(), "directory browsing contacted an unselected account");
    });
}

#[test]
fn nas_folder_listing_rejects_team_sibling_prefixes_and_parent_components() {
    isolated("nas_folder_listing_rejects_team_sibling_prefixes_and_parent_components", || {
        use crate::sync::client::team_folder_tests::fixture;
        use serde_json::json;
        for (path, should_query, detail) in [
            ("/vol5/@team/Reports-copy", true, "账号可访问"),
            ("/vol5/@team/Reports/../private", false, "规范的绝对路径"),
        ] {
            let replies = if should_query { vec![("file.team.lsDir", vec![
                json!({"files":[{"name":"Reports","v":5}]}), json!({"result":"succ"})])] } else { vec![] };
            let (target, server) = fixture(replies);
            let app = app_with_nas_account(target);
            let result = app.folder_listing(false, path.into()).recv_timeout(std::time::Duration::from_secs(5)).unwrap();
            drop(app);
            let requests = server.join().unwrap();
            assert!(result.as_ref().is_err_and(|error| error.contains(detail)), "{result:?}");
            assert_eq!(requests, if should_query { vec!["file.team.lsDir"] } else { vec![] });
        }
    });
}

#[test]
fn nas_root_catalog_warning_keeps_personal_navigation_and_confirmation_available() {
    isolated("nas_root_catalog_warning_keeps_personal_navigation_and_confirmation_available", || {
        use crate::sync::client::team_folder_tests::{fixture, personal};
        use serde_json::json;
        let (target, server) = fixture(vec![personal(),
            ("file.team.lsDir", vec![json!({"result":"fail", "errno":9001})]), personal(),
            ("file.ls", vec![json!({"files":[], "result":"succ"})]),
        ]);
        let mut app = app_with_nas_account(target);
        app.lang = Lang::En;
        let listing = app.folder_listing(false, String::new());
        app.picker = Some(FolderPicker { local:false, purpose:FolderPurpose::SyncPath,
            path:String::new(), address:String::new(), history:vec![], folders:vec![],
            pending:Some(listing), error:None, warning:None, creating_folder:false, new_folder_name:String::new() });
        let ctx = Context::default();
        let frame = |app: &mut App, events| ctx.run(egui::RawInput {
            screen_rect:Some(Rect::from_min_size(egui::Pos2::ZERO, vec2(1000., 760.))), events, ..Default::default()
        }, |ctx| app.draw_folder_picker(ctx));
        let loaded = |app: &mut App| {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
            loop {
                frame(app, vec![]);
                if app.picker.as_ref().unwrap().pending.is_none() { return frame(app, vec![]); }
                assert!(std::time::Instant::now() < deadline, "NAS directory picker did not finish loading");
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        };
        let point = |output: &egui::FullOutput, label: &str| output.shapes.iter().find_map(|shape| match &shape.shape {
            egui::Shape::Text(text) if text.galley.text() == label => Some(text.visual_bounding_rect().center()),
            _ => None,
        }).unwrap_or_else(|| panic!("NAS picker label was not visible: {label}"));
        let click = |app: &mut App, point: egui::Pos2| {
            for pressed in [true, false] {
                frame(app, vec![egui::Event::PointerMoved(point), egui::Event::PointerButton {
                    pos:point, pressed, button:egui::PointerButton::Primary, modifiers:Default::default()
                }]);
            }
        };
        let output = loaded(&mut app);
        assert!(app.picker.as_ref().unwrap().warning.as_ref().is_some_and(|warning| warning.contains("9001")));
        assert!(app.picker.as_ref().unwrap().error.is_none());
        let folder = point(&output, "Volume 3 / Documents");
        click(&mut app, folder);
        let output = loaded(&mut app);
        let picker = app.picker.as_ref().unwrap();
        assert_eq!(picker.path, "/vol3/17/Documents");
        assert!(picker.warning.is_none() && picker.error.is_none());
        let confirm = point(&output, &app.t("common.confirm"));
        click(&mut app, confirm);
        assert!(app.picker.is_none(), "a catalog warning blocked a verified personal directory");
        assert_eq!(app.draft.nas_path, "/vol3/17/Documents");
        drop(app);
        assert_eq!(server.join().unwrap(), ["file.lsDir", "file.team.lsDir", "file.lsDir", "file.ls"]);
    });
}

#[test]
fn log_export_navigation_uses_parent_and_stops_at_root() {
    for (path, parent) in [
        ("/home/demo", Some("/home")),
        ("/a/b", Some("/a")),
        ("/", None),
        ("", None),
    ] {
        let state = FolderPicker {
            local: true,
            purpose: FolderPurpose::LogExport(ExportKind::Logs),
            path: path.into(),
            address: path.into(),
            history: vec!["/previous/place".into()],
            folders: vec![],
            pending: None,
            error: None,
            warning: None,
            creating_folder: false,
            new_folder_name: String::new(),
        };
        assert_eq!(state.back_target().as_deref(), parent);
    }
    let state = FolderPicker {
        local: true,
        purpose: FolderPurpose::SyncPath,
        path: "/a/b".into(),
        address: "/a/b".into(),
        history: vec!["/previous/place".into()],
        folders: vec![],
        pending: None,
        error: None,
        warning: None,
        creating_folder: false,
        new_folder_name: String::new(),
    };
    assert_eq!(state.back_target().as_deref(), Some("/previous/place"));
}

fn isolated(name: &str, exercise: impl FnOnce()) {
    const CHILD: &str = "FNSYNC_TEST_EXPORT_DIRECTORY";
    if std::env::var_os(CHILD).is_some() {
        exercise();
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            &format!("ui::folders::tests::{name}"),
            "--nocapture",
        ])
        .env("XDG_CONFIG_HOME", root.path())
        .env(CHILD, "1")
        .status()
        .unwrap();
    assert!(status.success());
}

fn confirm_directory(app: &mut App, directory: &Path, kind: Option<ExportKind>) {
    app.open_log_export(kind.unwrap_or(ExportKind::Logs));
    let path = directory.to_string_lossy().into_owned();
    let listing = app.folder_listing(true, path.clone());
    let state = app.picker.as_mut().unwrap();
    state.path = path.clone();
    state.address = path;
    state.pending = Some(listing);
    if kind.is_none() {
        state.purpose = FolderPurpose::SyncPath;
    }
    let ctx = Context::default();
    let mut frame = |app: &mut App, events| {
        ctx.run(
            egui::RawInput {
                screen_rect: Some(Rect::from_min_size(egui::Pos2::ZERO, vec2(900., 760.))),
                events,
                ..Default::default()
            },
            |ctx| app.draw_folder_picker(ctx),
        )
    };
    let end = std::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        frame(app, vec![]);
        if app.picker.as_ref().unwrap().pending.is_none() {
            break;
        }
        assert!(std::time::Instant::now() < end);
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    let label = app.t(if kind.is_some() {
        "logExport.saveHere"
    } else {
        "common.confirm"
    });
    let output = frame(app, vec![]);
    let point = output
        .shapes
        .iter()
        .find_map(|shape| match &shape.shape {
            egui::Shape::Text(text) if text.galley.text() == label => {
                Some(text.visual_bounding_rect().center())
            }
            _ => None,
        })
        .expect("save action is visible");
    for pressed in [true, false] {
        frame(
            app,
            vec![
                egui::Event::PointerMoved(point),
                egui::Event::PointerButton {
                    pos: point,
                    pressed,
                    button: egui::PointerButton::Primary,
                    modifiers: Default::default(),
                },
            ],
        );
    }
}

#[test]
fn log_export_confirmation_uses_selected_directory_and_finishes_during_shutdown() {
    isolated(
        "log_export_confirmation_uses_selected_directory_and_finishes_during_shutdown",
        || {
            for kind in [ExportKind::Logs, ExportKind::Diagnostics] {
                let directory = tempfile::tempdir().unwrap();
                let mut app = App::new(None);
                app.lang = Lang::En;
                app.restore_tasks = false;
                app.draft.pc_path = "/tmp/original-sync-path".into();
                app.draft.nas_path = "/vol1/1/original-share".into();
                app.st.logs = vec![LogEntry {
                    at: crate::desktop_settings::now_ms(),
                    task: "fixture".into(),
                    file: "a.txt".into(),
                    action: "up".into(),
                    ok: true,
                    detail: "token=private-token".into(),
                }];
                confirm_directory(&mut app, directory.path(), Some(kind));
                assert!(app.picker.is_none());
                assert_eq!(app.draft.pc_path, "/tmp/original-sync-path");
                assert_eq!(app.draft.nas_path, "/vol1/1/original-share");
                assert!(app.shutdown_io_pending());
                app.begin_shutdown();
                let end = std::time::Instant::now() + std::time::Duration::from_secs(3);
                while app.shutdown_io_pending() {
                    app.background_update();
                    assert!(std::time::Instant::now() < end);
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                let files: Vec<_> = std::fs::read_dir(directory.path()).unwrap().collect();
                assert_eq!(files.len(), 1);
                let path = files[0].as_ref().unwrap().path();
                assert!(app
                    .toast
                    .as_ref()
                    .unwrap()
                    .0
                    .contains(path.to_str().unwrap()));
                assert!(path.is_file());
            }
        },
    );
}

#[test]
fn log_export_picker_routing_keeps_sync_directory_selection_working() {
    isolated(
        "log_export_picker_routing_keeps_sync_directory_selection_working",
        || {
            let directory = tempfile::tempdir().unwrap();
            let mut app = App::new(None);
            app.lang = Lang::En;
            app.restore_tasks = false;
            confirm_directory(&mut app, directory.path(), None);
            assert!(app.picker.is_none());
            assert_eq!(app.draft.pc_path, directory.path().to_str().unwrap());
            assert!(!app.log_export.is_busy());
            assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
        },
    );
}
