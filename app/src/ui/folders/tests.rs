use super::*;
use crate::{desktop_settings::ExportKind, model::LogEntry};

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
