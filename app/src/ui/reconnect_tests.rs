use super::*;
use crate::tasks::Event;
use std::net::TcpListener;
use std::time::{Duration, Instant};

fn isolated(name: &str, exercise: impl FnOnce()) {
    const CHILD: &str = "FNSYNC_TEST_RECONNECT";
    if std::env::var_os(CHILD).is_some() {
        exercise();
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            &format!("ui::reconnect_tests::{name}"),
            "--nocapture",
        ])
        .env("XDG_CONFIG_HOME", dir.path())
        .env(CHILD, "1")
        .status()
        .unwrap();
    assert!(status.success());
}

fn fixture(listener: &TcpListener, root: &std::path::Path) -> App {
    let mut app = App::new(None);
    app.restore_tasks = false;
    let target = Target {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
        https: false,
    };
    let form = ConnectForm {
        address: target.authority(),
        username: "fixture".into(),
        password: "fixture".into(),
        https: false,
        ..Default::default()
    };
    app.account_auth.clear();
    app.account_auth.insert(
        1,
        crate::sync::client::AccountAuth::new(target.clone(), &form),
    );
    app.accounts = vec![Account {
        id: 1,
        target,
        form,
    }];
    app.st.tasks = vec![Task {
        id: 7,
        nas_id: 1,
        name: "network recovery".into(),
        mode: Mode::DownloadOnly,
        nas_path: "/vol1/fixture".into(),
        pc_path: root.join("sync").to_string_lossy().into_owned(),
        status: Status::Connecting,
        run_intent: Some(RunIntent::Running),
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

fn failed(app: &mut App, error: &str) {
    app.accept_task_event(Event {
        id: 7,
        status: Status::Failed,
        report: Err(error.into()),
        stopped: true,
        on_demand: false,
    });
}

fn expect_connection(app: &mut App, listener: &TcpListener) {
    assert!(
        app.manager.contains(7),
        "network recovery must restart the exited worker automatically"
    );
    let deadline = Instant::now() + Duration::from_secs(2);
    listener.set_nonblocking(true).unwrap();
    let socket = loop {
        if let Ok((socket, _)) = listener.accept() {
            break socket;
        }
        assert!(
            Instant::now() < deadline,
            "the restarted task must reach the real TCP listener"
        );
        std::thread::sleep(Duration::from_millis(5));
    };
    app.manager.request_stop_all();
    drop(socket);
}

#[test]
fn closed_event_channel_restarts_without_exiting_the_app() {
    isolated("closed_event_channel_restarts_without_exiting_the_app", || {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let root = tempfile::tempdir().unwrap();
        let mut app = fixture(&listener, root.path());
        failed(&mut app, "同步事件通道已关闭");
        crate::netwatch::bump_for_test();
        app.background_update();
        expect_connection(&mut app, &listener);
    });
}

#[test]
fn route_change_restarts_worker_after_no_route_to_host() {
    isolated(
        "route_change_restarts_worker_after_no_route_to_host",
        || {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let root = tempfile::tempdir().unwrap();
            let mut app = fixture(&listener, root.path());
            failed(
                &mut app,
                "握手失败: io: 192.168.1.56:5667: No route to host (os error 113)",
            );
            app.background_update();
            assert!(
                !app.manager.contains(7),
                "retries must wait instead of spinning each UI update"
            );
            crate::netwatch::bump_for_test();
            app.background_update();
            expect_connection(&mut app, &listener);
        },
    );
}

#[test]
fn unchanged_routes_still_retry_after_transient_connection_failure() {
    isolated(
        "unchanged_routes_still_retry_after_transient_connection_failure",
        || {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let root = tempfile::tempdir().unwrap();
            let mut app = fixture(&listener, root.path());
            failed(
                &mut app,
                "握手失败: io: 127.0.0.1:5667: Connection refused (os error 111)",
            );
            std::thread::sleep(Duration::from_millis(2100));
            app.background_update();
            expect_connection(&mut app, &listener);
        },
    );
}

#[test]
fn recovery_respects_pause_and_permanent_errors() {
    isolated("recovery_respects_pause_and_permanent_errors", || {
        for error in [
            "保存的 NAS 授权不可用，请重新登录",
            "握手失败: tls: invalid peer certificate",
            "io: Permission denied (os error 13)",
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let root = tempfile::tempdir().unwrap();
            let mut app = fixture(&listener, root.path());
            failed(&mut app, error);
            crate::netwatch::bump_for_test();
            app.background_update();
            assert!(
                !app.manager.contains(7),
                "must not automatically retry {error}"
            );
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let root = tempfile::tempdir().unwrap();
        let mut app = fixture(&listener, root.path());
        failed(&mut app, "握手失败: io: No route to host (os error 113)");
        app.pause_task(7);
        crate::netwatch::bump_for_test();
        app.background_update();
        assert!(!app.manager.contains(7));
        assert_eq!(app.st.tasks[0].status, Status::Paused);
    });
}

#[test]
fn waiting_for_network_keeps_idle_window_ticking_without_a_toast() {
    isolated(
        "waiting_for_network_keeps_idle_window_ticking_without_a_toast",
        || {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let root = tempfile::tempdir().unwrap();
            let mut app = fixture(&listener, root.path());
            failed(&mut app, "握手失败: io: No route to host (os error 113)");
            app.toast = None;
            app.name_experiment.phase = name_experiment::NameSettingPhase::Stable;
            let ctx = egui::Context::default();
            let logo =
                ctx.load_texture("test-logo", egui::ColorImage::example(), Default::default());
            let mut draw = || {
                ctx.run(
                    egui::RawInput {
                        screen_rect: Some(egui::Rect::from_min_size(
                            egui::Pos2::ZERO,
                            vec2(900., 700.),
                        )),
                        ..Default::default()
                    },
                    |ctx| app.ui(ctx, &logo),
                )
            };
            for _ in 0..5 {
                let _ = draw();
            }
            let output = draw();
            let delay = output.viewport_output[&egui::ViewportId::ROOT].repaint_delay;
            assert!(
                delay <= Duration::from_secs(1),
                "waiting for recovery must keep scheduling background updates, got {delay:?}"
            );
            app.task_retries.clear();
            for _ in 0..3 {
                let _ = ctx.run(Default::default(), |ctx| app.ui(ctx, &logo));
            }
            let idle = ctx.run(Default::default(), |ctx| app.ui(ctx, &logo));
            assert!(
                idle.viewport_output[&egui::ViewportId::ROOT].repaint_delay
                    > Duration::from_secs(1)
            );
        },
    );
}

#[test]
fn stalled_websocket_handshake_reports_a_retryable_timeout() {
    use std::io::{BufRead, BufReader};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let mut reader = BufReader::new(socket);
        let mut request = String::new();
        reader.read_line(&mut request).unwrap();
        assert!(request.starts_with("GET /websocket?type=main "));
        std::thread::sleep(Duration::from_millis(150));
    });
    let error = crate::proto::ws::WsClient::connect_with_verify(
        "127.0.0.1",
        port,
        false,
        "/websocket?type=main",
        "",
        &[],
        Duration::from_millis(50),
        false,
    )
    .err()
    .expect("a silent server must time out");
    server.join().unwrap();
    assert!(
        matches!(error, crate::proto::ws::WsError::Timeout),
        "handshake timeouts must be normalized, got {error}"
    );
    assert!(crate::netwatch::transient_transport_error(&format!(
        "握手失败: {error}"
    )));
}

#[test]
fn stalled_tls_handshake_reports_a_retryable_timeout() {
    use std::io::Read;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let mut header = [0; 5];
        socket.read_exact(&mut header).unwrap();
        assert_eq!(header[0], 22, "client must start a TLS handshake");
        assert_eq!(header[1], 3);
        let mut hello = vec![0; usize::from(u16::from_be_bytes([header[3], header[4]]))];
        socket.read_exact(&mut hello).unwrap();
        std::thread::sleep(Duration::from_millis(150));
    });
    let error = crate::proto::ws::WsClient::connect_with_verify(
        "127.0.0.1",
        port,
        true,
        "/websocket?type=main",
        "",
        &[],
        Duration::from_millis(50),
        false,
    )
    .err()
    .expect("a silent TLS server must time out");
    server.join().unwrap();
    assert!(
        matches!(error, crate::proto::ws::WsError::Timeout),
        "TLS handshake timeouts must be normalized, got {error}"
    );
    assert!(crate::netwatch::transient_transport_error(&format!(
        "握手失败: {error}"
    )));
}
