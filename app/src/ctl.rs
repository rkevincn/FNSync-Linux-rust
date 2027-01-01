//! `--ctl`: control the on-demand mounts of a running desktop instance.
//!
//! Talks to the same version 1 Unix socket the file manager extension uses, so
//! scripts can query state or queue download / free / pin / unpin without a GUI.
use crate::desktop_ipc::{ctl_request, default_socket_path, file_uri};
use serde_json::{json, Value};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const HELP: &str = "FNSync --ctl 控制 GUI 实例的按需同步目录（需 FNSync 正在运行）
  --ctl status  <路径或 file:// URI>...     查询状态（online/cached/pinned/waiting/transferring/dirty/conflict）
  --ctl download <路径>...                   下载到本机（别名 hydrate）
  --ctl free <路径>...                       释放本地空间（别名 evict）
  --ctl pin <路径>... / --ctl unpin <路径>... 始终保留 / 取消固定
  --ctl watch                                持续输出状态变化（Ctrl+C 结束）
  --ctl list                                 列出当前活动的按需挂载目录

路径须位于某个正在运行的按需同步任务目录内。";

fn uri_for(input: &str) -> Result<String, String> {
    let text = input.trim();
    if text.starts_with("file://") {
        return Ok(text.to_string());
    }
    let path = Path::new(text);
    if !path.is_absolute() {
        return Err(format!("路径须为绝对路径或 file:// URI：{text}"));
    }
    let resolved: PathBuf = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    Ok(file_uri(&resolved))
}

fn print(value: &Value) {
    println!("{value}");
}

fn wait_operation(socket: &Path, id: u64, quiet: bool) -> Result<Value, String> {
    let deadline = Instant::now() + Duration::from_secs(24 * 3600);
    let mut offset = 0usize;
    loop {
        let reply = ctl_request(
            socket,
            &json!({"v":1,"method":"operation","id":id,"offset":offset}),
        )?;
        let done = reply["done"].as_bool().unwrap_or(true);
        let items = reply["items"].as_array().cloned().unwrap_or_default();
        if !quiet {
            for item in &items {
                eprintln!(
                    "{}  {}  {}",
                    item["result"].as_str().unwrap_or("?"),
                    item["uri"].as_str().unwrap_or("?"),
                    item["reason"].as_str().unwrap_or("")
                );
            }
        }
        offset = reply["next"].as_u64().unwrap_or(offset as u64) as usize;
        if done {
            if !quiet {
                eprintln!(
                    "succeeded={} skipped={} failed={}",
                    reply["succeeded"], reply["skipped"], reply["failed"]
                );
            }
            return Ok(reply);
        }
        if Instant::now() >= deadline {
            return Err("操作超时".into());
        }
        std::thread::sleep(Duration::from_millis(400));
    }
}

fn watch(socket: &Path) -> Result<(), String> {
    let mut last: Option<String> = None;
    loop {
        match ctl_request(socket, &json!({"v":1,"method":"changes"})) {
            Ok(reply) => {
                let revision = reply["revision"].as_str().unwrap_or("").to_string();
                if last.as_deref() != Some(revision.as_str()) {
                    last = Some(revision.clone());
                    print(&json!({"revision":revision,"time":crate::desktop_settings::now_ms()}));
                    let _ = std::io::stdout().flush();
                }
            }
            Err(error) => {
                print(&json!({"error":error}));
                let _ = std::io::stdout().flush();
            }
        }
        std::thread::sleep(Duration::from_millis(1000));
    }
}

pub fn run(args: &[String]) -> Result<(), String> {
    // L-1: help is recognized before any option is removed, so a bare
    // --help prints the usage instead of falling through to the action
    // lookup. It never opens a window or touches the socket.
    if args.iter().any(|a| a == "--help" || a == "help") {
        println!("{HELP}");
        return Ok(());
    }
    let positional: Vec<&String> = args
        .iter()
        .filter(|a| !a.starts_with("--ctl") && !a.starts_with("--"))
        .collect();
    let action = positional
        .first()
        .map(|s| s.as_str())
        .ok_or_else(|| format!("{HELP}"))?;
    if action == "help" || action == "--help" {
        println!("{HELP}");
        return Ok(());
    }
    let socket = default_socket_path().map_err(|e| e.to_string())?;
    let known = [
        "status", "download", "hydrate", "free", "evict", "pin", "unpin", "watch", "list",
    ];
    if !known.contains(&action) {
        return Err(format!("未知的 --ctl 操作：{action}\n{HELP}"));
    }
    if action == "watch" {
        return watch(&socket);
    }
    if action == "list" {
        let reply = ctl_request(&socket, &json!({"v":1,"method":"list"}))?;
        print(&reply["mounts"]);
        return Ok(());
    }
    let inputs = &positional[1..];
    if inputs.is_empty() {
        return Err(format!("{action} 需要至少一个路径\n{HELP}"));
    }
    let uris: Vec<String> = inputs.iter().map(|s| uri_for(s)).collect::<Result<_, _>>()?;
    if action == "status" {
        let mut offset = 0;
        let mut items = Vec::new();
        while offset < uris.len() {
            let batch: Vec<&String> = uris[offset..(offset + 512).min(uris.len())].iter().collect();
            let reply = ctl_request(&socket, &json!({"v":1,"method":"status","uris":batch}))?;
            items.extend(reply["items"].as_array().cloned().unwrap_or_default());
            offset += 512;
        }
        print(&json!({"items":items}));
        return Ok(());
    }
    let method = match action {
        "download" | "hydrate" => "hydrate",
        "free" | "evict" => "evict",
        "pin" => "pin",
        _ => "unpin",
    };
    let mut failed = 0u64;
    let mut ids = Vec::new();
    for batch in uris.chunks(256) {
        let reply = ctl_request(
            &socket,
            &json!({"v":1,"method":"apply","action":method,"uris":batch}),
        )?;
        ids.push(reply["id"].as_u64().ok_or("实例未返回操作 ID")?);
    }
    let mut any_failure = false;
    for id in ids {
        let summary = wait_operation(&socket, id, false)?;
        if summary["failed"].as_u64().unwrap_or(0) > 0 {
            any_failure = true;
        }
        failed += summary["failed"].as_u64().unwrap_or(0);
    }
    print(&json!({"failed":failed}));
    if any_failure {
        std::process::exit(2);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uri_for_accepts_absolute_paths_and_file_uris_and_rejects_relative() {
        assert_eq!(uri_for("file:///tmp/a.txt").unwrap(), "file:///tmp/a.txt");
        assert!(uri_for("relative/path.txt").is_err());
        let uri = uri_for("/tmp/test file.txt").unwrap();
        assert!(uri.starts_with("file:///tmp/"), "{uri}");
        assert!(uri.contains("test%20file"), "{uri}");
    }
}

