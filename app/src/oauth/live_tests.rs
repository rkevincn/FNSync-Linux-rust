//! Opt-in acceptance against the owner's NAS and a real isolated WebKit window.
use super::*;
use crate::proto::addr::Target;
use crate::sync::client::{AccountAuth, SyncClient};
use std::io::Write;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[test]
fn live_webkit_authorization_verifies_and_opens_two_passwordless_sync_watches() {
    let Ok(host) = std::env::var("FNSYNC_OAUTH_WEBKIT_HOST") else { return; };
    let path = std::env::var("FNSYNC_OAUTH_WEBKIT_CREDENTIALS").expect("credentials file required");
    let probe = std::env::var("FNSYNC_OAUTH_WEBKIT_PROBE").expect("WebKit probe required");
    let (user, password) = crate::proto::fnos_session::load_credentials(std::path::Path::new(&path)).expect("credentials unavailable");
    let target = Target { host, port:5667, https:true };
    let form = ConnectForm { address:target.authority(), port:target.port, https:true,
        accept_self_signed:true, ..ConnectForm::default() };
    let proxy = OauthProxy::start(form, target.clone()).expect("authorization proxy failed");
    let mut browser = Command::new("/usr/bin/python3").args(["-I", &probe])
        .stdin(Stdio::piped()).stdout(Stdio::inherit()).stderr(Stdio::null()).spawn().expect("WebKit unavailable");
    let input = serde_json::json!({"url":proxy.local_url(),"username":user,"password":password});
    browser.stdin.take().unwrap().write_all(serde_json::to_string(&input).unwrap().as_bytes()).expect("probe input failed");
    let deadline = Instant::now() + Duration::from_secs(75);
    let result = loop {
        if let Ok(result) = proxy.try_recv() { break result.expect("authorization callback rejected"); }
        if browser.try_wait().unwrap().is_some() || Instant::now() > deadline {
            let _ = browser.kill(); let _ = browser.wait();
            panic!("WebKit authorization did not return credentials");
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let _ = browser.kill(); let _ = browser.wait(); drop(proxy);
    assert!(result.password.is_empty());
    assert!(result.can_start_task(), "webpage result must authorize tasks");
    assert!(!result.long_token.is_empty(), "webpage result needs renewable credentials");
    println!("real WebKit NAS login: authorization callback received with password empty");
    let outcome = crate::session::connect_to_async(crate::session::shared(), result, Some(target.clone()))
        .recv_timeout(Duration::from_secs(40)).expect("client verification timed out");
    assert!(outcome.ok, "webpage token client verification failed");
    assert!(outcome.form.password.is_empty());
    let restarted = AccountAuth::new(target, &outcome.form);
    let mut login = restarted.login().expect("restored authorization failed");
    let root = login.shares().expect("directory query failed").into_iter().next().expect("readable share required");
    let tasks: Vec<_> = (0..2).map(|_| {
        let account = restarted.clone(); let root = root.clone();
        std::thread::spawn(move || {
            let login = account.login()?;
            let mut watch = SyncClient::connect(login, root)?;
            watch.travel()
        })
    }).collect();
    for task in tasks { assert!(task.join().unwrap().is_ok(), "passwordless task data watch failed"); }
    println!("real WebKit NAS login: client verification, restart and two token-only data watches passed; no file mutations");
}
