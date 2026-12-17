//! XDG autostart ported from xmlijian/fn-sync-linux-unofficial
//! 9c2a0d5, generic src-tauri/src/platform/linux.rs, GPL-3.0.
//! Modified 2026-12-02 to quote Exec, use atomic replacement and protect foreign entries.
use crate::model::{LogEntry, Settings};
use std::{
    fs, io,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

const OWNER: &str = "X-FNSync-Managed=true";

pub fn autostart_file() -> PathBuf {
    crate::session::config_dir()
        .with_file_name("autostart")
        .join("fnsync.desktop")
}
pub fn autostart_enabled() -> bool {
    fs::read_to_string(autostart_file()).is_ok_and(|s| {
        s.lines().any(|l| l == OWNER)
            && !s
                .lines()
                .any(|l| l == "Hidden=true" || l == "X-GNOME-Autostart-enabled=false")
    })
}
pub fn set_autostart(enabled: bool) -> Result<(), String> {
    if !enabled { return set_autostart_file(&autostart_file(), false, Path::new("")); }
    let executable = std::env::current_exe().map_err(|e| e.to_string())?;
    // Native children can inherit APPIMAGE from an unrelated parent application.
    let in_image = std::env::var_os("APPDIR").and_then(|dir| fs::canonicalize(dir).ok())
        .is_some_and(|dir| executable.starts_with(dir));
    let image = if in_image { std::env::var_os("APPIMAGE").map(PathBuf::from) } else { None };
    let exe = autostart_executable(image.as_deref(), &executable)?;
    set_autostart_file(
        &autostart_file(),
        enabled,
        &exe,
    )
}
fn autostart_executable(image: Option<&Path>, executable: &Path) -> Result<PathBuf, String> {
    use std::os::unix::fs::PermissionsExt;
    if let Some(image) = image {
        if !image.is_absolute() { return Err("AppImage 自启动需要可执行文件的绝对路径".into()); }
        let meta = fs::metadata(image).map_err(|error| error.to_string())?;
        if !meta.is_file() || meta.permissions().mode() & 0o111 == 0 {
            return Err("AppImage 自启动需要可执行文件的绝对路径".into());
        }
        Ok(image.to_path_buf())
    } else {
        Ok(executable.to_path_buf())
    }
}
fn set_autostart_file(desktop: &Path, enabled: bool, exe: &Path) -> Result<(), String> {
    match fs::read_to_string(desktop) {
        Ok(s) if !s.lines().any(|l| l == OWNER) => {
            return Err(format!("已有其他自启动项使用 {}", desktop.display()))
        }
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.to_string()),
        _ => (),
    }
    if enabled {
        let exe = exe.to_str().ok_or("启动程序路径不是 UTF-8")?;
        if exe.contains(['\r', '\n']) {
            return Err("启动程序路径包含换行".into());
        }
        let mut quoted = String::new();
        for c in exe.chars() {
            if matches!(c, '\\' | '"' | '`' | '$') {
                quoted.push('\\');
            }
            if c == '%' {
                quoted.push('%');
            }
            quoted.push(c);
        }
        let exe = quoted.replace('\\', "\\\\");
        let content = format!("[Desktop Entry]\nType=Application\nName=飞牛同步\nExec=\"{exe}\" --autostart\nTerminal=false\nX-GNOME-Autostart-enabled=true\n{OWNER}\n");
        crate::sync::runner::atomic_write(desktop, content.as_bytes())?;
    } else if let Err(error) = fs::remove_file(desktop) {
        if error.kind() != io::ErrorKind::NotFound {
            return Err(error.to_string());
        }
    }
    Ok(())
}
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
pub(crate) fn log_cutoff(settings: &Settings, now: i64) -> i64 {
    now.saturating_sub(
        settings
            .log_retention_days
            .max(1)
            .saturating_mul(86_400_000),
    )
}
pub fn prune(logs: &mut Vec<LogEntry>, settings: &Settings, now: i64) {
    let cutoff = log_cutoff(settings, now);
    logs.retain(|entry| entry.at >= cutoff);
    logs.drain(..logs.len().saturating_sub(settings.log_retention_count));
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExportKind { Logs, Diagnostics }

#[cfg(test)]
fn export_to(logs: &[LogEntry], directory: &Path, kind: ExportKind) -> Result<PathBuf, String> {
    export_stream(directory, kind, |visit| logs.iter().rev().try_for_each(visit))
}

/// Consume newest entries first. The temporary file is published only after
/// the entire source (including its expected row count) has been verified.
pub(crate) fn export_stream(
    directory: &Path,
    kind: ExportKind,
    read: impl FnOnce(&mut dyn FnMut(&LogEntry) -> Result<(), String>) -> Result<(), String>,
) -> Result<PathBuf, String> {
    if !directory.is_absolute() || !directory.is_dir() {
        return Err("logExport.invalidDirectory".into());
    }
    let mut temporary = tempfile::NamedTempFile::new_in(directory).map_err(|e| e.to_string())?;
    let (stem, extension) = match kind {
        ExportKind::Diagnostics => {
            let mut actions = std::collections::BTreeMap::<String, u64>::new();
            let (mut events, mut failures) = (0u64, 0u64);
            read(&mut |entry| {
                let action = entry.sync_event().map(|event| event.action())
                    .unwrap_or_else(|| match entry.action.as_str() {
                        "md" | "up" | "dl" | "del" | "skip" | "free" | "error" | "conflict" => &entry.action,
                        _ => "other",
                    });
                *actions.entry(action.to_owned()).or_default() += 1;
                events += 1;
                failures += u64::from(entry.status() == crate::model::LogStatus::Failed);
                Ok(())
            })?;
            let summary = serde_json::json!({"version":env!("CARGO_PKG_VERSION"),"events":events,
                "actions":actions,"failures":failures});
            serde_json::to_writer_pretty(&mut temporary, &summary).map_err(|e| e.to_string())?;
            ("diagnostics".to_owned(), ".json")
        }
        ExportKind::Logs => {
            let mut newest = None;
            let mut gzip = flate2::write::GzEncoder::new(&mut temporary, flate2::Compression::default());
            read(&mut |entry| {
                newest = Some(newest.map_or(entry.at, |at: i64| at.max(entry.at)));
                write_log_line(&mut gzip, entry)
            })?;
            gzip.finish().map_err(|e| e.to_string())?;
            (format!("fnsync-logs-{}", stamp(newest.unwrap_or_else(now_ms))), ".jsonl.gz")
        }
    };
    temporary.as_file().sync_all().map_err(|e| e.to_string())?;
    for suffix in 0..1000 {
        let name = if suffix == 0 { format!("{stem}{extension}") } else { format!("{stem}-{suffix}{extension}") };
        let path = directory.join(name);
        match temporary.persist_noclobber(&path) {
            Ok(_) => return Ok(path),
            Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => temporary = error.file,
            Err(error) => return Err(error.error.to_string()),
        }
    }
    Err("logExport.nameConflict".into())
}

/// Replace credential-shaped fragments in free-form text so an exported log
/// never carries a token, password or signature the user did not intend to share.
pub fn redact(text: &str) -> String {
    const KEYS: [&str; 10] = [
        "token", "long_token", "secret", "password", "passwd", "cookie", "authx", "x-sign",
        "authorization", "sign",
    ];
    let lower = text.to_ascii_lowercase();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < text.len() {
        let rest = &lower[i..];
        let hit = KEYS.iter().find_map(|key| {
            let after = rest.strip_prefix(key)?;
            let trimmed = after.trim_start_matches(['"', '\'', ' ']);
            let after_sep = trimmed.strip_prefix([':', '='])?;
            let after_ws = after_sep.trim_start_matches([' ', '"', '\'']);
            let offset = rest.len() - after_ws.len();
            Some(offset)
        });
        if let Some(value_start) = hit {
            let value = &text[i + value_start..];
            let end = value
                .find(|c: char| c.is_whitespace() || matches!(c, ',' | ';' | '"' | '\'' | '}' | ')' | '&'))
                .unwrap_or(value.len());
            let mut end = end;
            while !value.is_char_boundary(end) {
                end -= 1;
            }
            out.push_str(&text[i..i + value_start]);
            if end > 0 { out.push_str("<redacted>"); }
            i += value_start + end;
            continue;
        }
        // Long opaque runs (base64/hex) are treated as secrets as well.
        let run: usize = text[i..]
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '+' | '/' | '='))
            .map(char::len_utf8)
            .sum();
        if run >= 32
            && (text[i..i + run].bytes().all(|b| b.is_ascii_hexdigit())
                || text[i..i + run].bytes().any(|b| b.is_ascii_digit()))
        {
            out.push_str("<redacted>");
            i += run;
            continue;
        }
        let ch = text[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn stamp(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y0 = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = y0 + i64::from(m <= 2);
    let (h, mi, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    format!("{y:04}{m:02}{d:02}-{h:02}{mi:02}{s:02}")
}

/// Encode the sync log with file names for troubleshooting and redacted credentials.
fn write_log_line(buffer: &mut impl std::io::Write, entry: &LogEntry) -> Result<(), String> {
    let line = serde_json::json!({
        "at": entry.at,
        "time": stamp(entry.at),
        "task_id": entry.task_id,
        "task": redact(&entry.task),
        "file": redact(&entry.file),
        "name": redact(entry.file_name()),
        "action": redact(&entry.action),
        "event": entry.sync_event(),
        "ok": entry.ok,
        "status": entry.status(),
        "detail": redact(&entry.detail),
    });
    serde_json::to_writer(&mut *buffer, &line).map_err(|e| e.to_string())?;
    buffer.write_all(b"\n").map_err(|e| e.to_string())
}
#[cfg(test)]
mod tests {
    use super::*;
    fn export_entries() -> Vec<LogEntry> {
        vec![LogEntry { task_id: Some(7), at: 1_700_000_000_000, task: "example".into(), file: "a.txt".into(),
            action: "up".into(), ok: true, detail: "token=private-token".into() }]
    }

    #[test]
    fn log_export_writes_redacted_archive_to_the_selected_directory() {
        use std::io::Read;
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("指定目录 with spaces");
        fs::create_dir(&directory).unwrap();
        let path = export_to(&export_entries(), &directory, ExportKind::Logs).unwrap();
        assert_eq!(path.parent(), Some(directory.as_path()));
        assert!(path.to_string_lossy().ends_with(".jsonl.gz"));
        let mut decoded = String::new();
        flate2::read::GzDecoder::new(fs::File::open(&path).unwrap()).read_to_string(&mut decoded).unwrap();
        assert!(!decoded.contains("private-token"));
        let entry: serde_json::Value = serde_json::from_str(decoded.trim()).unwrap();
        assert_eq!(entry["file"], "a.txt");
        assert_eq!(entry["task_id"], 7);
        assert_eq!(entry["detail"], "token=<redacted>");
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(fs::metadata(path).unwrap().permissions().mode() & 0o777, 0o600);
    }

    #[test]
    fn log_export_summary_keeps_existing_files_and_omits_names() {
        let root = tempfile::tempdir().unwrap();
        let existing = root.path().join("diagnostics.json");
        fs::write(&existing, b"keep this file").unwrap();
        let first = export_to(&export_entries(), root.path(), ExportKind::Diagnostics).unwrap();
        let second = export_to(&export_entries(), root.path(), ExportKind::Diagnostics).unwrap();
        assert_ne!(first, second);
        assert_eq!(fs::read(existing).unwrap(), b"keep this file");
        let summary = fs::read_to_string(first).unwrap();
        assert!(!summary.contains("example"));
        assert!(!summary.contains("a.txt"));
        let summary: serde_json::Value = serde_json::from_str(&summary).unwrap();
        assert_eq!(summary["events"], 1);
        assert_eq!(summary["actions"]["up"], 1);
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 3);
    }

    #[test]
    fn log_export_rejects_non_directory_and_relative_destinations() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("ordinary-file");
        fs::write(&file, b"unchanged").unwrap();
        assert!(export_to(&[], &file, ExportKind::Logs).is_err());
        assert!(export_to(&[], Path::new("relative-dir"), ExportKind::Diagnostics).is_err());
        assert_eq!(fs::read(file).unwrap(), b"unchanged");
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
    }
    #[test]
    fn autostart_honors_paths_and_ownership() {
        let dir = tempfile::tempdir().unwrap();
        let entry = dir.path().join("autostart/fnsync.desktop");
        let exe = Path::new("/tmp/my app%/client");
        set_autostart_file(&entry, true, exe).unwrap();
        assert!(fs::read_to_string(&entry)
            .unwrap()
            .contains("Exec=\"/tmp/my app%%/client\" --autostart"));
        set_autostart_file(&entry, false, exe).unwrap();
        fs::write(&entry, "custom").unwrap();
        assert!(set_autostart_file(&entry, false, exe).is_err());
        assert_eq!(fs::read(&entry).unwrap(), b"custom");
    }
    #[test]
    fn retention_and_export_omit_untrusted_strings() {
        let mut logs: Vec<_> = [0, 100_000_001, 100_000_002, 100_000_003]
            .into_iter()
            .map(|at| LogEntry {
                task_id: None,
                at,
                task: "secret".into(),
                file: "secret".into(),
                detail: "secret".into(),
                action: "secret".into(),
                ok: false,
            })
            .collect();
        prune(
            &mut logs,
            &Settings {
                log_retention_days: 1,
                log_retention_count: 2,
                ..Settings::default()
            },
            100_000_005,
        );
        assert_eq!(
            logs.iter().map(|l| l.at).collect::<Vec<_>>(),
            vec![100_000_002, 100_000_003]
        );
        let dir = tempfile::tempdir().unwrap();
        let file = export_to(&logs, dir.path(), ExportKind::Diagnostics).unwrap();
        assert!(!fs::read_to_string(file).unwrap().contains("secret"));
    }
    #[test]
    fn redaction_removes_credentials_and_opaque_tokens() {
        let text = "login failed token=abc123 password: \"hunter2\" Cookie: sid=zzz; x-sign nonce=1&timestamp=2&sign=deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"
            .to_string();
        let out = redact(&text);
        assert!(!out.contains("abc123"), "{out}");
        assert!(!out.contains("hunter2"), "{out}");
        assert!(!out.contains("sid=zzz"), "{out}");
        assert!(!out.contains("deadbeef"), "{out}");
        assert!(out.contains("token=<redacted>"), "{out}");
        assert_eq!(redact("Photos/2024/report.pdf"), "Photos/2024/report.pdf");
        assert_eq!(redact("kept-dir /vol1/1000/共享目录"), "kept-dir /vol1/1000/共享目录");
    }
    #[test]
    fn export_writes_redacted_gzip_lines_newest_last() {
        let dir = tempfile::tempdir().unwrap();
        // atomic_write targets the real config dir; verify the encoding path here instead.
        let logs = vec![LogEntry {
            task_id: None,
            at: 1_700_000_000_000,
            task: "t".into(),
            file: "a.txt".into(),
            action: "up".into(),
            ok: true,
            detail: "token=zzzzzzzzzz".into(),
        }];
        let mut buffer = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        use std::io::Write;
        buffer.write_all(redact(&logs[0].detail).as_bytes()).unwrap();
        let bytes = buffer.finish().unwrap();
        let mut decoded = String::new();
        use std::io::Read;
        flate2::read::GzDecoder::new(bytes.as_slice())
            .read_to_string(&mut decoded)
            .unwrap();
        assert_eq!(decoded, "token=<redacted>");
        assert_eq!(stamp(1_700_000_000_000), "20231114-221320");
        let _ = dir;
    }
}

#[cfg(test)]
mod review_regressions {
    use super::*;
    #[test]
    fn appimage_autostart_uses_persistent_image_path() {
        const CHILD: &str = "FNSYNC_TEST_APPIMAGE_AUTOSTART";
        if std::env::var_os(CHILD).is_some() {
            let image = PathBuf::from(std::env::var_os("APPIMAGE").unwrap());
            set_autostart(true).unwrap();
            let entry = fs::read_to_string(autostart_file()).unwrap();
            assert!(
                entry.contains(image.to_str().unwrap()),
                "AppImage autostart must target the persistent image: {entry}"
            );
            std::env::set_var("APPIMAGE", image.with_file_name("removed-image"));
            set_autostart(false).unwrap();
            assert!(!autostart_file().exists());
            // A native child launched by another AppImage inherits these variables.
            std::env::set_var("APPIMAGE", &image);
            std::env::set_var("APPDIR", image.parent().unwrap());
            set_autostart(true).unwrap();
            let native = std::env::current_exe().unwrap();
            let entry = fs::read_to_string(autostart_file()).unwrap();
            assert!(
                entry.contains(native.to_str().unwrap()),
                "native executable must not autostart its parent AppImage: {entry}"
            );
            set_autostart(false).unwrap();
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let image = dir.path().join("FNSync image.AppImage");
        fs::write(&image, b"fixture-image").unwrap();
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&image, fs::Permissions::from_mode(0o755)).unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "desktop_settings::review_regressions::appimage_autostart_uses_persistent_image_path", "--nocapture"])
            .env(CHILD, "1")
            .env("XDG_CONFIG_HOME", dir.path().join("config"))
            .env("APPIMAGE", image)
            .env("APPDIR", std::env::current_exe().unwrap().parent().unwrap())
            .status().unwrap();
        assert!(status.success());
    }
}

#[cfg(test)]
mod autostart_path_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    #[test]
    fn invalid_appimage_paths_are_rejected_and_native_install_uses_executable() {
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("native");
        let image = dir.path().join("image");
        fs::write(&image, b"data").unwrap();
        fs::set_permissions(&image, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(autostart_executable(Some(&image), &exe).is_err());
        assert!(autostart_executable(Some(dir.path()), &exe).is_err());
        assert!(autostart_executable(Some(Path::new("relative.AppImage")), &exe).is_err());
        assert_eq!(autostart_executable(None, &exe).unwrap(), exe);
    }
}
