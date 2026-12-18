use super::*;
use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::mpsc,
};

pub(crate) fn metadata(tag: &str) -> Metadata {
    Metadata {
        tag_name: tag.into(),
        html_url: format!("{RELEASES_URL}/tag/{tag}"),
        body: Some("修复同步问题。".into()),
        draft: false,
        prerelease: false,
        assets: vec![Asset {
            name: format!("fnsync_{}_amd64.deb", tag.trim_start_matches('v')),
        }],
    }
}

#[test]
fn numeric_versions_include_package_revisions() {
    for (old, new) in [
        ("0.2.6-20261217.2", "v0.2.6-20261217.10"),
        ("0.2.6-20261217.10", "v0.2.6-20261218"),
        ("0.2.6-20261218", "v0.3.0"),
        ("0.2.6-20261218", "v0.2.10-20260101"),
        ("0.2.3", "v0.2.6-20261217"),
    ] {
        assert!(
            matches!(
                evaluate(&metadata(new), old, "x86_64").unwrap(),
                CheckResult::Available(_)
            ),
            "{old} -> {new}"
        );
        assert!(
            matches!(
                evaluate(&metadata(old), new, "x86_64").unwrap(),
                CheckResult::Current
            ),
            "{new} -> {old}"
        );
    }
    assert!(matches!(
        evaluate(&metadata("v0.2.6-20261217.0"), "0.2.6-20261217", "x86_64").unwrap(),
        CheckResult::Current
    ));
}

#[test]
fn source_build_does_not_guess_same_version_revision() {
    assert!(matches!(
        evaluate(&metadata("v0.2.6-20261217"), "0.2.6", "x86_64").unwrap(),
        CheckResult::Development(_)
    ));
    assert!(matches!(
        evaluate(&metadata("v0.2.6"), "0.2.6", "x86_64").unwrap(),
        CheckResult::Development(_)
    ));
    assert!(matches!(
        evaluate(&metadata("v0.2.3"), "0.2.6", "x86_64").unwrap(),
        CheckResult::Current
    ));
}

#[test]
fn plain_release_tags_resolve_consistent_dated_packages() {
    let mut release = metadata("v0.2.6");
    release.assets = vec![
        Asset {
            name: "fnsync_0.2.6-20261219.10_amd64.deb".into(),
        },
        Asset {
            name: "fnsync-0.2.6-20261219.10-aarch64.AppImage".into(),
        },
    ];
    let result = evaluate(&release, "0.2.6-20261219.2", "x86_64").unwrap();
    let found = result.available().unwrap();
    assert_eq!(found.version, "0.2.6-20261219.10");
    assert!(found.compatible_asset);
    assert_eq!(found.url, format!("{RELEASES_URL}/tag/v0.2.6"));
    assert!(matches!(
        evaluate(&release, "0.2.6-20261219.10", "aarch64").unwrap(),
        CheckResult::Current
    ));
    release.assets.push(Asset {
        name: "fnsync_0.2.6-20261219.11_arm64.deb".into(),
    });
    assert_eq!(
        evaluate(&release, "0.2.6-20261219.2", "x86_64").unwrap_err(),
        Error::InvalidRelease
    );
}

#[test]
fn versions_reject_non_release_formats_and_overflow() {
    for tag in [
        "",
        "1.2",
        "v0.2.6-beta.1",
        "0.2.6-",
        "0.2.6-20261217..1",
        "0.2.6-20261217.a",
        "0.2.6-123",
        "0.2.6+meta",
        "0.2.6-20261217.18446744073709551616",
        "0.2.6/other",
        "0.2.6-20261217\n",
    ] {
        assert!(Version::parse(tag).is_none(), "accepted {tag}");
    }
}

#[test]
fn only_stable_releases_from_our_repository_are_accepted() {
    let mut release = metadata("v0.3.0-20261219");
    for url in [
        "http://github.com/rkevincn/FNSync-Linux-rust/releases/tag/v0.3.0-20261219",
        "https://github.com/other/repo/releases/tag/v0.3.0-20261219",
        "https://example.com/update",
        "javascript:alert(1)",
    ] {
        release.html_url = url.into();
        assert_eq!(
            evaluate(&release, VERSION, "x86_64").unwrap_err(),
            Error::InvalidRelease
        );
    }
    release = metadata("v0.3.0-20261219");
    release.draft = true;
    assert_eq!(
        evaluate(&release, VERSION, "x86_64").unwrap_err(),
        Error::InvalidRelease
    );
    release.draft = false;
    release.prerelease = true;
    assert_eq!(
        evaluate(&release, VERSION, "x86_64").unwrap_err(),
        Error::InvalidRelease
    );
}

#[test]
fn incompatible_architecture_is_not_reported_as_current() {
    let release = metadata("v0.3.0-20261219");
    let CheckResult::Available(found) = evaluate(&release, "0.2.6", "aarch64").unwrap() else {
        panic!("new release missing");
    };
    assert!(!found.compatible_asset);
    assert!(
        evaluate(&release, "0.2.6", "x86_64")
            .unwrap()
            .available()
            .unwrap()
            .compatible_asset
    );
    let mut arm = release;
    arm.assets = vec![Asset {
        name: "fnsync-0.3.0-20261219-aarch64.AppImage".into(),
    }];
    assert!(
        evaluate(&arm, "0.2.6", "aarch64")
            .unwrap()
            .available()
            .unwrap()
            .compatible_asset
    );
}

#[test]
fn daily_checkpoint_and_reminders_survive_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("check.json");
    let mut cache = Cache {
        last_attempt: 1000,
        release: Some(metadata("v99.0.0-20261219")),
        ..Default::default()
    };
    assert!(!cache.automatic_due(1001));
    assert!(!cache.automatic_due(1000 + DAY - 1));
    assert!(cache.automatic_due(1000 + DAY));
    assert!(cache.automatic_due(999));
    let result = cache.result().unwrap();
    assert!(cache.should_notify(&result));
    cache.save(&path).unwrap();
    let mut restored = Cache::load(&path);
    assert!(!restored.automatic_due(1001));
    assert!(!restored.should_notify(&result));
    assert!(restored.result().unwrap().available().is_some());
    std::fs::write(&path, "broken").unwrap();
    assert!(Cache::load(&path).automatic_due(1001));
}

fn fixture(
    status: &str,
    extra: &str,
    body: Vec<u8>,
) -> (String, mpsc::Receiver<String>, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/release", listener.local_addr().unwrap());
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n",
        body.len()
    );
    let (send, request) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut bytes = Vec::new();
        let mut chunk = [0; 4096];
        while !bytes.windows(4).any(|s| s == b"\r\n\r\n") {
            let size = stream.read(&mut chunk).unwrap();
            if size == 0 {
                break;
            }
            bytes.extend_from_slice(&chunk[..size]);
        }
        send.send(String::from_utf8_lossy(&bytes).to_lowercase())
            .unwrap();
        let _ = stream.write_all(response.as_bytes());
        let _ = stream.write_all(&body);
    });
    (url, request, thread)
}

fn get(url: &str, cache: &Cache) -> Result<(Metadata, Option<String>), Error> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .user_agent("FNSync/test")
        .build()
        .unwrap();
    runtime.block_on(fetch(&client, url, cache))
}

#[test]
fn public_request_uses_etag_without_credentials() {
    let metadata = metadata("v99.0.0-20261219");
    let (url, request, server) = fixture(
        "200 OK",
        "ETag: \"release-1\"\r\n",
        serde_json::to_vec(&metadata).unwrap(),
    );
    let (release, etag) = get(&url, &Cache::default()).unwrap();
    let headers = request.recv().unwrap();
    server.join().unwrap();
    assert!(headers.contains("user-agent: fnsync/test"));
    assert!(headers.contains("application/vnd.github+json"));
    assert!(headers.contains("x-github-api-version: 2022-11-28"));
    assert!(
        !headers.contains("authorization:")
            && !headers.contains("cookie:")
            && !headers.contains("x-sign:")
    );
    assert_eq!(etag.as_deref(), Some("\"release-1\""));
    let cache = Cache {
        release: Some(release),
        etag,
        ..Default::default()
    };
    let (url, request, server) = fixture("304 Not Modified", "", vec![]);
    let (release, _) = get(&url, &cache).unwrap();
    assert!(request
        .recv()
        .unwrap()
        .contains("if-none-match: \"release-1\""));
    server.join().unwrap();
    assert_eq!(release.tag_name, metadata.tag_name);
}

#[test]
fn http_failures_are_not_latest_and_do_not_erase_cached_release() {
    let cache = Cache {
        release: Some(metadata("v99.0.0-20261219")),
        ..Default::default()
    };
    for (status, expected) in [
        ("403 Forbidden", Error::RateLimited),
        ("429 Too Many Requests", Error::RateLimited),
        ("404 Not Found", Error::NoRelease),
        ("500 Error", Error::Network),
    ] {
        let (url, request, server) = fixture(status, "", vec![]);
        assert_eq!(get(&url, &cache).unwrap_err(), expected);
        request.recv().unwrap();
        server.join().unwrap();
        assert!(cache.result().unwrap().available().is_some());
    }
    let (url, request, server) = fixture("304 Not Modified", "", vec![]);
    assert_eq!(
        get(&url, &Cache::default()).unwrap_err(),
        Error::InvalidRelease
    );
    request.recv().unwrap();
    server.join().unwrap();
}

#[test]
fn malformed_and_oversized_metadata_are_rejected() {
    for (body, expected) in [
        (b"not JSON".to_vec(), Error::InvalidRelease),
        (vec![b' '; MAX_METADATA + 1], Error::TooLarge),
    ] {
        let (url, request, server) = fixture("200 OK", "", body);
        assert_eq!(get(&url, &Cache::default()).unwrap_err(), expected);
        request.recv().unwrap();
        server.join().unwrap();
    }
}

#[test]
fn chunked_metadata_is_bounded_without_content_length() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/release", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut request = [0; 4096];
        let _ = stream.read(&mut request);
        let _ = stream.write_all(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
        );
        let body = vec![b' '; MAX_METADATA + 1];
        let _ = write!(stream, "{:x}\r\n", body.len());
        let _ = stream.write_all(&body);
        let _ = stream.write_all(b"\r\n0\r\n\r\n");
    });
    assert_eq!(get(&url, &Cache::default()).unwrap_err(), Error::TooLarge);
    server.join().unwrap();
}

#[test]
fn timeout_is_a_network_error() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/release", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0; 4096];
        let _ = stream.read(&mut request);
        std::thread::sleep(Duration::from_millis(100));
        let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
    });
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(30))
        .build()
        .unwrap();
    assert_eq!(
        runtime
            .block_on(fetch(&client, &url, &Cache::default()))
            .unwrap_err(),
        Error::Network
    );
    server.join().unwrap();
}

#[test]
fn legacy_auto_update_does_not_control_check_preference() {
    let settings: crate::model::Settings =
        serde_json::from_str(r#"{"auto_update":false}"#).unwrap();
    assert!(settings.auto_check_updates);
    assert!(!settings.auto_update);
    let settings: crate::model::Settings =
        serde_json::from_str(r#"{"auto_update":true,"auto_check_updates":false}"#).unwrap();
    assert!(!settings.auto_check_updates);
    assert!(settings.auto_update);
}

#[test]
#[ignore = "explicit public GitHub check; never run in the offline regression suite"]
fn live_github_release_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let (cache, result) = check(Cache::default(), &dir.path().join("check.json"));
    let result = result.unwrap();
    let release = cache.release.unwrap();
    println!("GitHub release: {} ({result:?})", release.tag_name);
    assert!(release.html_url.starts_with(RELEASES_URL));
}
