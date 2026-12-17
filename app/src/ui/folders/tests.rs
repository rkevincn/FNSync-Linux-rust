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
fn local_creation_uses_the_selected_parent_and_selects_the_result() {
    isolated("local_creation_uses_the_selected_parent_and_selects_the_result", || {
        let app = App::new(None);
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().join("chosen");
        std::fs::create_dir(&parent).unwrap();
        let mut picker = FolderPicker::new(&app, true, FolderPurpose::SyncPath, dir.path().display().to_string());
        picker.browser.selected = Some(parent.display().to_string());
        picker.new_folder_name = "child".into();
        picker.create(&app);
        let ctx = Context::default();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(4);
        while picker.browser.create_result.is_some() || picker.pending.is_some() {
            picker.poll(&app, &ctx);
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        assert!(picker.error.is_none());
        assert_eq!(Path::new(picker.selection()), parent.join("child"));
        assert!(parent.join("child").is_dir());
        assert!(!dir.path().join("child").exists());
        assert_eq!(picker.folders, [picker.selection()]);
    });
}

#[test]
fn cancelling_confirmation_ignores_late_directory_results() {
    isolated("cancelling_confirmation_ignores_late_directory_results", || {
        let mut app = App::new(None);
        app.draft.nas_path = "/vol3/17/original".into();
        let (send, pending) = mpsc::channel();
        let mut picker = FolderPicker::new(&app, false, FolderPurpose::SyncPath, String::new());
        picker.path = "/vol3/17/other".into();
        picker.address.clone_from(&picker.path);
        picker.browser.confirming = true;
        picker.pending = Some(pending);
        app.picker = Some(picker);
        let ctx = Context::default();
        let _ = ctx.run(egui::RawInput {
            events: vec![egui::Event::Key {
                key: egui::Key::Escape, physical_key: None, pressed: true,
                repeat: false, modifiers: Default::default(),
            }],
            ..Default::default()
        }, |ctx| app.draw_folder_picker(ctx));
        assert!(app.picker.is_none());
        assert!(send.send(Ok(FolderListing::complete(vec![]))).is_err());
        assert_eq!(app.draft.nas_path, "/vol3/17/original");
    });
}

#[test]
fn switching_from_the_picker_reopens_devices_and_discards_old_requests() {
    isolated("switching_from_the_picker_reopens_devices_and_discards_old_requests", || {
        use crate::ui::wizard::Step;
        let mut app = App::new(None);
        app.new_task = true;
        app.lang = Lang::En;
        app.wizard.step = Step::Paths;
        app.select_wizard_account(Some(7));
        app.accounts = [7, 8].map(|id| crate::session::Account {
            id, target: crate::proto::addr::Target { host: "example.test".into(), port: 5667, https: true },
            form: crate::session::ConnectForm { username: format!("user-{id}"), ..Default::default() }
        }).to_vec();
        app.draft.pc_path = "/tmp/local".into();
        app.draft.nas_path = "/vol3/17/original".into();
        let (send, pending) = mpsc::channel();
        let mut picker = FolderPicker::new(&app, false, FolderPurpose::SyncPath, String::new());
        picker.pending = Some(pending);
        app.picker = Some(picker);
        let ctx = Context::default();
        let frame = |app: &mut App, events| ctx.run(egui::RawInput {
            screen_rect: Some(Rect::from_min_size(egui::Pos2::ZERO, vec2(430., 445.))),
            events, ..Default::default()
        }, |ctx| app.draw_folder_picker(ctx));
        for _ in 0..3 { frame(&mut app, vec![]); }
        let output = frame(&mut app, vec![]);
        let pos = output.shapes.iter().find_map(|s| match &s.shape {
            egui::Shape::Text(t) if t.galley.text() == "Switch account" => Some(t.visual_bounding_rect().center()),
            _ => None,
        }).expect("account switch in NAS picker");
        for pressed in [true, false] {
            frame(&mut app, vec![egui::Event::PointerMoved(pos), egui::Event::PointerButton {
                pos, pressed, button: egui::PointerButton::Primary, modifiers: Default::default(),
            }]);
        }
        assert_eq!(app.wizard.step, Step::Devices);
        assert!(app.picker.is_none());
        assert!(send.send(Ok(FolderListing::complete(vec![]))).is_err());
        assert_eq!(app.draft.nas_path, "/vol3/17/original");
        app.select_wizard_account(Some(8));
        assert!(app.draft.nas_path.is_empty());
        assert_eq!(app.draft.pc_path, "/tmp/local");
    });
}

#[test]
fn account_switch_discards_pending_tree_and_selection() {
    isolated("account_switch_discards_pending_tree_and_selection", || {
        let mut app = App::new(None);
        app.select_wizard_account(Some(7));
        app.draft.nas_path = "/vol1/17/private".into();
        app.draft.filter.excluded_dirs.push("docs".into());
        let (tx, rx) = mpsc::channel();
        let mut picker = FolderPicker::new(&app, false, FolderPurpose::SyncPath, app.draft.nas_path.clone());
        picker.pending = Some(rx);
        app.picker = Some(picker);
        app.select_wizard_account(Some(8));
        assert!(tx.send(Ok(FolderListing::complete(vec!["/vol1/17/private".into()]))).is_err());
        assert!(app.picker.is_none());
        assert!(app.draft.nas_path.is_empty() && app.draft.filter.excluded_dirs.is_empty());
    });
}

#[test]
fn picker_create_rechecks_the_directory_and_never_resends_a_rejection() {
    use crate::sync::client::{LoginSession, team_folder_tests::{fixture,personal}};
    use serde_json::json;
    for ok in [true,false] {
        let mut replies = vec![personal(), ("file.ls",vec![json!({"result":"succ","files":[]})]),
            ("file.mkdir", vec![if ok {json!({"result":"succ"})} else {json!({"result":"fail","errno":9001})}])];
        if ok {
            replies.push(("file.ls",vec![json!({"result":"succ","files":[{"name":"New","dir":1,"size":0,"mtim":1,"btim":1}]})]));
        }
        let (target,server) = fixture(replies);
        let mut login = LoginSession::login_password(target,"fixture","fixture").unwrap();
        assert!(login.create_picker_folder("/vol3/17/Documents","../outside").is_err());
        let result = login.create_picker_folder("/vol3/17/Documents","New");
        drop(login);
        let calls = server.join().unwrap();
        assert_eq!(calls.iter().filter(|s| *s=="file.mkdir").count(),1);
        if ok { assert_eq!(result.unwrap(),"/vol3/17/Documents/New"); }
        else { assert!(result.is_err()); }
    }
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
            ("file.lsDir", vec![json!({"files":[], "result":"succ"})]),
            personal(), ("file.ls", vec![json!({"files":[], "result":"succ"})]),
            personal(), ("file.ls", vec![json!({"files":[], "result":"succ"})]),
        ]);
        let mut app = app_with_nas_account(target);
        app.lang = Lang::En;
        app.draft.nas_path = "/vol3/17/original".into();
        let listing = app.folder_listing(false, String::new());
        app.picker = Some(FolderPicker { browser:Browser::default(), local:false, purpose:FolderPurpose::SyncPath,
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
        let folder = point(&output, "Volume 3 / My Files / Documents");
        click(&mut app, folder);
        let output = loaded(&mut app);
        let picker = app.picker.as_ref().unwrap();
        assert_eq!(picker.path, "/vol3/17/Documents");
        assert!(picker.warning.is_none() && picker.error.is_none());
        let confirm = point(&output, &app.t("common.confirm"));
        click(&mut app, confirm);
        assert!(app.picker.is_some(), "unverified selection closed the dialog");
        let output = loaded(&mut app);
        assert!(app.picker.as_ref().unwrap().error.is_some());
        assert_eq!(app.draft.nas_path, "/vol3/17/original");
        let retry = point(&output, &app.t("task.retry"));
        click(&mut app, retry);
        let output = loaded(&mut app);
        let confirm = point(&output, &app.t("common.confirm"));
        click(&mut app, confirm);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        while app.picker.as_ref().is_some_and(|s| s.pending.is_some()) {
            frame(&mut app, vec![]);
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        assert!(app.picker.is_none(), "a catalog warning blocked a verified personal directory");
        assert_eq!(app.draft.nas_path, "/vol3/17/Documents");
        drop(app);
        assert_eq!(server.join().unwrap(), ["file.lsDir", "file.team.lsDir", "file.lsDir", "file.ls",
            "file.lsDir", "file.lsDir", "file.ls", "file.lsDir", "file.ls"]);
    });
}

#[test]
fn reveal_deep_selection_in_ten_thousand_siblings() {
    isolated("reveal_deep_selection_in_ten_thousand_siblings", || {
        let mut app = App::new(None);
        app.lang = Lang::En;
        let mut picker = FolderPicker::new(&app, false, FolderPurpose::SyncPath, String::new());
        picker.pending = None;
        let root = "/vol3/17/Documents";
        picker.browser.roots = vec![root.into()];
        let dirs = (0..10_000).map(|i| format!("{root}/group-{i:04}")).collect();
        let tree = &mut picker.browser.tree;
        tree.set_children(root, dirs);
        tree.set_children(&format!("{root}/group-0000"), vec![format!("{root}/group-0000/Target")]);
        let mut path = format!("{root}/group-9999");
        for name in ["one", "two", "three", "four", "five", "six", "seven", "Target"] {
            let next = format!("{path}/{name}");
            tree.set_children(&path, vec![next.clone()]);
            path = next;
        }
        tree.set_children(&path, vec![]);
        tree.reveal(&path);
        picker.path.clone_from(&path);
        picker.address.clone_from(&path);
        app.picker = Some(picker);
        let ctx = Context::default();
        let mut visible = false;
        for _ in 0..8 {
            let output = ctx.run(egui::RawInput {
                screen_rect: Some(Rect::from_min_size(egui::Pos2::ZERO, vec2(920., 720.))),
                ..Default::default()
            }, |ctx| app.draw_folder_picker(ctx));
            visible = output.shapes.iter().any(|s| match &s.shape {
                egui::Shape::Text(t) if t.galley.text() == "Target" => {
                    s.clip_rect.contains(t.visual_bounding_rect().center())
                }
                _ => false,
            });
            if visible { break; }
        }
        let picker = app.picker.as_ref().unwrap();
        assert!(visible, "selected leaf was not scrolled into view");
        assert_eq!(picker.selection(), path);
        assert!(picker.error.is_none() && picker.pending.is_none());
    });
}

#[test]
fn directory_picker_layout_keeps_actions_visible_in_both_themes() {
    isolated("directory_picker_layout_keeps_actions_visible_in_both_themes", || {
        use crate::model::ThemeMode;
        let mut app = App::new(None);
        app.lang = Lang::En;
        for (size, theme, scale) in [
            (vec2(920., 720.), ThemeMode::Light, 1.),
            (vec2(920., 720.), ThemeMode::Dark, 2.),
            (vec2(430., 445.), ThemeMode::Light, 1.25),
            (vec2(430., 445.), ThemeMode::Dark, 1.),
            (vec2(430., 445.), ThemeMode::Dark, 1.5),
        ] {
            app.st.settings.theme = theme;
            for local in [true, false] {
                let ctx = Context::default();
                let mut picker = FolderPicker::new(&app,local,FolderPurpose::SyncPath,String::new());
                picker.pending = None;
                if local {
                    picker.folders = vec!["/tmp/example".into()];
                } else {
                    picker.browser.roots = vec!["/vol1/17/Documents".into(),"/vol2/@team/Reports".into()];
                    picker.path = "/vol1/17/Documents".into();
                    picker.address.clone_from(&picker.path);
                }
                app.picker = Some(picker);
                let frame = |app:&mut App| {
                    let mut input = egui::RawInput {screen_rect:Some(Rect::from_min_size(egui::Pos2::ZERO,size)),..Default::default()};
                    input.viewports.get_mut(&egui::ViewportId::ROOT).unwrap().native_pixels_per_point=Some(scale);
                    ctx.run(input,|ctx|app.draw_folder_picker(ctx))
                };
                for _ in 0..3 {frame(&mut app);}
                let output = frame(&mut app);
                let bounds = Rect::from_min_size(egui::Pos2::ZERO,size);
                let label = |key:&str| output.shapes.iter().find_map(|shape|match &shape.shape {
                    egui::Shape::Text(t) if t.galley.text()==app.t(key) => Some(t.visual_bounding_rect()),
                    _=>None
                }).unwrap_or_else(||panic!("missing {key}, local={local}, size={size:?}"));
                let confirm=label(if local {"folder.chooseHere"} else {"common.confirm"});
                let cancel=label("common.cancel");
                assert!(bounds.contains_rect(confirm) && bounds.contains_rect(cancel) && cancel.right()<confirm.left(),
                    "local={local}, {bounds:?}: {confirm:?}, {cancel:?}");
            }
        }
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
            browser: Browser::default(),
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
        browser: Browser::default(),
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
        "folder.chooseHere"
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
                app.clear_logs().unwrap();
                app.st.logs = vec![LogEntry {
                    task_id: Some(17),
                    at: crate::desktop_settings::now_ms(),
                    task: "fixture".into(),
                    file: "a.txt".into(),
                    action: "up".into(),
                    ok: true,
                    detail: "token=private-token".into(),
                }];
                app.write_tasks().unwrap();
                assert!(app.st.logs.is_empty());
                app.st.logs.push(LogEntry {
                    task_id: Some(17), at: crate::desktop_settings::now_ms(),
                    task: "renamed".into(), file: "pending.txt".into(),
                    action: "dl".into(), ok: true, detail: String::new(),
                });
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
                match kind {
                    ExportKind::Logs => {
                        use std::io::Read;
                        let mut decoded = String::new();
                        flate2::read::GzDecoder::new(std::fs::File::open(path).unwrap())
                            .read_to_string(&mut decoded).unwrap();
                        assert!(!decoded.contains("private-token"));
                        let lines: Vec<serde_json::Value> = decoded.lines()
                            .map(|line| serde_json::from_str(line).unwrap()).collect();
                        assert_eq!(lines.len(), 2);
                        assert_eq!(lines[0]["file"], "pending.txt");
                        assert_eq!(lines[1]["file"], "a.txt");
                        assert!(lines.iter().all(|row| row["task_id"] == 17));
                    }
                    ExportKind::Diagnostics => {
                        let summary: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
                        assert_eq!(summary["events"], 2);
                        assert_eq!(summary["actions"]["up"], 1);
                        assert_eq!(summary["actions"]["dl"], 1);
                    }
                }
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

#[test]
fn permission_change_at_confirmation_keeps_draft_and_allows_only_download() {
    isolated("permission_change_at_confirmation_keeps_draft_and_allows_only_download", || {
        use crate::model::Mode;
        use crate::sync::client::team_folder_tests::{fixture,personal};
        use serde_json::json;
        let (target, server) = fixture(vec![personal(), ("file.ls", vec![
            json!({"result":"succ","readOnly":true,"files":[]})])]);
        let mut app = app_with_nas_account(target);
        app.draft.mode = Mode::TwoWay;
        app.draft.nas_path = "/vol3/17/previous".into();
        let path = "/vol3/17/Documents".to_owned();
        let mut picker = FolderPicker::new(&app,true,FolderPurpose::SyncPath,"/".into());
        picker.local = false;
        picker.browser.confirming = true;
        picker.navigate(&app, path.clone());
        app.picker = Some(picker);
        let ctx = Context::default();
        let start = std::time::Instant::now();
        while app.picker.as_ref().is_some_and(|s| s.pending.is_some()) {
            let _ = ctx.run(egui::RawInput::default(), |ctx| app.draw_folder_picker(ctx));
            assert!(start.elapsed().as_secs() < 5);
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let picker = app.picker.as_ref().unwrap();
        assert!(picker.browser.read_only);
        assert!(picker.allows_selection(Mode::DownloadOnly));
        assert!(!picker.allows_selection(Mode::TwoWay));
        assert!(!picker.allows_selection(Mode::UploadOnly));
        assert_eq!(app.draft.nas_path, "/vol3/17/previous");
        app.wizard.read_only_root = Some(path.clone());
        app.draft.nas_path = path;
        app.draft.mode = Mode::DownloadOnly;
        assert!(app.validate_selected_access().is_ok());
        app.draft.mode = Mode::TwoWay;
        assert!(app.finish_wizard().is_err());
        assert!(app.validate_selected_access().is_err());
        app.select_wizard_account(Some(8));
        assert!(app.wizard.read_only_root.is_none());
        drop(app);
        assert_eq!(server.join().unwrap(), ["file.lsDir","file.ls"]);
    });
}
