use super::*;
use axum::{extract::ws::WebSocketUpgrade, http::StatusCode};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

async fn nas() -> (crate::proto::addr::Target, tokio::task::JoinHandle<()>) {
    let router = axum::Router::new()
        .route("/login", axum::routing::get(|| async {
            ([ ("content-type", "text/html") ], "<!doctype html><html><head><script type=\"module\" src=\"/assets/login.js\"></script></head></html>")
        }))
        .route("/headers", axum::routing::post(|headers: axum::http::HeaderMap, body: String| async move {
            axum::Json(serde_json::json!({"cookie":headers["cookie"].to_str().unwrap(), "body":body}))
        }))
        .route("/redirect", axum::routing::get(|| async { (StatusCode::FOUND, [("location", "/login")]) }))
        .route("/escape", axum::routing::get(|| async { (StatusCode::FOUND, [("location", "https://other.example/login")]) }))
        .route("/websocket", axum::routing::get(|ws: WebSocketUpgrade| async move {
            ws.on_upgrade(|mut socket| async move {
                while let Some(Ok(message)) = socket.recv().await {
                    if socket.send(message).await.is_err() { break; }
                }
            })
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = crate::proto::addr::Target {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
        https: false,
    };
    let handle = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (target, handle)
}

async fn open(proxy: &OauthProxy, client: &reqwest::Client) -> (String, String) {
    let response = client.get(proxy.local_url()).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    let cookie = response.headers()["set-cookie"]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    (format!("http://127.0.0.1:{}", proxy.port), cookie)
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
}

fn callback() -> Value {
    serde_json::json!({"cmd":"put_auth_result", "args":{"data":{
        "user":"admin", "uid":7, "token":"token", "secret":"c2VjcmV0",
        "long_token":"long", "machine_id":"server-id"
    }}})
}

#[tokio::test]
async fn multi_account_web_authorization_windows_use_independent_temporary_devices() {
    let (target, server) = nas().await;
    let first = OauthProxy::start(ConnectForm::default(), target.clone()).unwrap();
    let second = OauthProxy::start(ConnectForm::default(), target).unwrap();
    let http = client();
    let mut devices = Vec::new();
    for proxy in [&first, &second] {
        let (base, cookie) = open(proxy, &http).await;
        let device: Value = http.post(format!("{base}/__ipc"))
            .header("origin", &base).header("cookie", &cookie)
            .header("x-fnsync-transaction", &proxy.transaction)
            .json(&serde_json::json!({"cmd":"get_device_id"})).send().await.unwrap().json().await.unwrap();
        let did = device["value"].as_str().unwrap().to_string();
        assert_eq!(did.len(), 32);
        let response = http.post(format!("{base}/__ipc"))
            .header("origin", &base).header("cookie", &cookie)
            .header("x-fnsync-transaction", &proxy.transaction)
            .json(&callback()).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let form = proxy.try_recv().unwrap().unwrap();
        assert_eq!(form.device_id(), did);
        devices.push(did);
    }
    assert_ne!(devices[0], devices[1]);
    server.abort();
}

#[tokio::test]
async fn callbacks_are_bound_to_the_transaction_origin_and_accepted_once() {
    let (target, server) = nas().await;
    let proxy = OauthProxy::start(ConnectForm::default(), target).unwrap();
    let http = client();
    let (base, cookie) = open(&proxy, &http).await;
    for (origin, key) in [
        ("https://attacker.example", proxy.transaction.as_str()),
        (base.as_str(), "wrong"),
    ] {
        let response = http
            .post(format!("{base}/__ipc"))
            .header("origin", origin)
            .header("cookie", &cookie)
            .header("x-fnsync-transaction", key)
            .json(&callback())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert!(matches!(
            proxy.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
    }
    let response = http
        .post(format!("{base}/__ipc"))
        .header("origin", &base)
        .header("cookie", &cookie)
        .header("x-fnsync-transaction", &proxy.transaction)
        .json(&callback())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let result = proxy.try_recv().unwrap().unwrap();
    assert_eq!(result.username, "admin");
    assert_eq!(result.server_machine_id, "server-id");
    assert!(result.password.is_empty());
    let duplicate = http
        .post(format!("{base}/__ipc"))
        .header("origin", &base)
        .header("cookie", &cookie)
        .header("x-fnsync-transaction", &proxy.transaction)
        .json(&callback())
        .send()
        .await
        .unwrap();
    assert_eq!(duplicate.status(), StatusCode::GONE);
    server.abort();
}

#[tokio::test]
async fn proxy_forwards_http_and_keeps_redirects_on_the_selected_nas() {
    let (target, server) = nas().await;
    let proxy = OauthProxy::start(ConnectForm::default(), target).unwrap();
    let http = client();
    let (base, cookie) = open(&proxy, &http).await;
    let html = http
        .get(format!("{base}/login"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(html.find("__TAURI_INTERNALS__").unwrap() < html.find("type=\"module\"").unwrap());
    let response: Value = http
        .post(format!("{base}/headers"))
        .header("cookie", format!("{cookie}; nas-cookie=value"))
        .body("login payload")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(response["cookie"], "nas-cookie=value; mode=relay");
    assert_eq!(response["body"], "login payload");
    let redirect = http
        .get(format!("{base}/redirect"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(redirect.headers()["location"], "/login");
    let escape = http
        .get(format!("{base}/escape"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(escape.status(), StatusCode::BAD_GATEWAY);
    let forbidden = http.get(format!("{base}/login")).send().await.unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);
    server.abort();
}

#[tokio::test]
async fn websocket_forwards_text_and_binary_and_cancel_closes_the_proxy() {
    let (target, server) = nas().await;
    let proxy = OauthProxy::start(ConnectForm::default(), target).unwrap();
    let http = client();
    let (base, cookie) = open(&proxy, &http).await;
    let mut request = format!("ws://127.0.0.1:{}/websocket?type=main", proxy.port)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("cookie", cookie.parse().unwrap());
    request
        .headers_mut()
        .insert("origin", base.parse().unwrap());
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
    for message in [
        tokio_tungstenite::tungstenite::Message::Text("hello NAS".into()),
        tokio_tungstenite::tungstenite::Message::Binary(vec![0, 1, 2, 255].into()),
    ] {
        socket.send(message.clone()).await.unwrap();
        assert_eq!(socket.next().await.unwrap().unwrap(), message);
    }
    drop(proxy);
    let closed = tokio::time::timeout(std::time::Duration::from_secs(2), socket.next()).await;
    assert!(
        closed.is_ok(),
        "cancel must terminate active websocket forwarding"
    );
    let response = http
        .get(format!("{base}/login"))
        .header("cookie", cookie)
        .send()
        .await;
    assert!(response.is_err() || response.unwrap().status() == StatusCode::GONE);
    server.abort();
}
