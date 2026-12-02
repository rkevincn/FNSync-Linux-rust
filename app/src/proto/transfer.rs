//! File transfer primitives.
//!
//! The header vocabulary here matches the shipped client:
//!
//! ```text
//! x-version  x-session  x-agent  x-body-len  x-sync-base-version
//! x-checksum  x-file-ctx-filesize  x-base-version  x-src  x-dst
//! x-travel-type  x-check-acl  x-need-rsync  x-path-generation  x-diff-md5
//! x-origin-len  x-content-len  Range  x-comm-action
//! ```
//!
//! What is *not* recovered is the exact set of `x-comm-action` values beyond
//! `query_nas_os_edition`, and the `x-sign` digest. Both are recorded as open
//! questions rather than guessed, and the code keeps them in one place so a
//! later pass only has to fill them in.
//!
//! The public surface is exercised by unit tests and is used by the sync engine
//! in the next stage, so unused-in-binary warnings are expected until then.
#![allow(dead_code)]

use std::path::Path;

use crate::proto::addr::Target;
use crate::proto::http::{self, HttpError};

/// The protocol version the original advertises.
pub const PROTOCOL_VERSION: &str = "1.0";

/// Travel modes the server understands (`normal` / `shallow`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Travel {
    Normal,
    Shallow,
}

impl Travel {
    pub fn key(self) -> &'static str {
        match self {
            Travel::Normal => "normal",
            Travel::Shallow => "shallow",
        }
    }
}

/// Per-file metadata carried on the wire.
#[derive(Clone, Debug, Default)]
pub struct FileCtx {
    pub size: u64,
    pub mtime_ms: i64,
    pub checksum: String,
}

/// Build the header set for an upload. Every name matches the client; the
/// values are the derived ones that protocol requires.
pub fn upload_headers(
    session: &str,
    agent: &str,
    path: &str,
    ctx: &FileCtx,
    base_version: &str,
    need_rsync: bool,
    body_len: u64,
) -> Vec<(String, String)> {
    let mut h = vec![
        ("x-version".into(), PROTOCOL_VERSION.into()),
        ("x-agent".into(), agent.into()),
    ];
    if !session.is_empty() {
        h.push(("x-session".into(), session.into()));
    }
    h.push(("x-src".into(), path.into()));
    h.push(("x-dst".into(), path.into()));
    h.push(("x-travel-type".into(), Travel::Normal.key().into()));
    h.push(("x-check-acl".into(), "0".into()));
    h.push(("x-file-ctx-filesize".into(), ctx.size.to_string()));
    h.push(("x-checksum".into(), ctx.checksum.clone()));
    h.push(("x-body-len".into(), body_len.to_string()));
    h.push(("x-content-len".into(), body_len.to_string()));
    h.push(("x-origin-len".into(), ctx.size.to_string()));
    if !base_version.is_empty() {
        h.push(("x-base-version".into(), base_version.into()));
        h.push(("x-sync-base-version".into(), base_version.into()));
    }
    if need_rsync {
        h.push(("x-need-rsync".into(), "1".into()));
    }
    h
}

/// Build the header set for a control call on `/sync/comm`.
pub fn comm_headers(session: &str, agent: &str, action: &str) -> Vec<(String, String)> {
    let mut h = vec![
        ("Content-Type".into(), "application/json".into()),
        ("x-version".into(), PROTOCOL_VERSION.into()),
        ("x-agent".into(), agent.into()),
        ("x-comm-action".into(), action.into()),
    ];
    if !session.is_empty() {
        h.push(("x-session".into(), session.into()));
    }
    h
}

/// A simple non-cryptographic checksum in the shape the protocol prints.
///
/// The original uses an MD5-family digest for `x-diff-md5` and `x-checksum`;
/// without the signing code the server-side comparison cannot be verified end
/// to end, so this produces a stable digest for local change detection and is
/// clearly marked as not wire-identical.
pub fn digest(bytes: &[u8]) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("{:016x}", h)
}

/// Metadata for one local file.
pub fn file_ctx(path: &Path) -> std::io::Result<FileCtx> {
    let md = std::fs::metadata(path)?;
    let mtime_ms = md
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    Ok(FileCtx {
        size: md.len(),
        mtime_ms,
        checksum: String::new(),
    })
}

/// Record what a transfer attempt did, so a failed upload is retried rather
/// than silently forgotten — the original's `download need to restart` and
/// `travel: network unvalible, retry...` behaviour.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Succ,
    NoDiff,
    Skipped,
    Retry,
    Failed,
}

impl Outcome {
    pub fn key(self) -> &'static str {
        match self {
            Outcome::Succ => "status.success",
            Outcome::NoDiff => "status.success",
            Outcome::Skipped => "status.success",
            Outcome::Retry => "connection.timeout",
            Outcome::Failed => "status.error",
        }
    }

    pub fn is_ok(self) -> bool {
        matches!(self, Outcome::Succ | Outcome::NoDiff | Outcome::Skipped)
    }
}

/// Send one control action to `/sync/comm` and return the parsed reply.
pub fn comm(
    target: &Target,
    session: &str,
    agent: &str,
    action: &str,
    payload: &serde_json::Value,
    timeout: std::time::Duration,
) -> Result<serde_json::Value, HttpError> {
    let body = serde_json::to_vec(payload).unwrap_or_else(|_| b"{}".to_vec());
    let resp = http::request(
        "POST",
        &target.comm_url(),
        &comm_headers(session, agent, action),
        Some(body),
        timeout,
    )?;
    if resp.status != 200 {
        return Err(HttpError::new(
            http::HttpErrorKind::Status(resp.status),
            resp.excerpt(200),
        ));
    }
    resp.json()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_headers_carry_every_documented_name() {
        let ctx = FileCtx {
            size: 1234,
            mtime_ms: 0,
            checksum: "abc".into(),
        };
        let h = upload_headers("sess", "linux", "/a/b.txt", &ctx, "v7", true, 1234);
        let names: Vec<&str> = h.iter().map(|(k, _)| k.as_str()).collect();
        for want in [
            "x-version",
            "x-agent",
            "x-session",
            "x-src",
            "x-dst",
            "x-travel-type",
            "x-check-acl",
            "x-file-ctx-filesize",
            "x-checksum",
            "x-body-len",
            "x-content-len",
            "x-origin-len",
            "x-base-version",
            "x-sync-base-version",
            "x-need-rsync",
        ] {
            assert!(names.contains(&want), "missing {}", want);
        }
        let get = |k: &str| h.iter().find(|(a, _)| a == k).unwrap().1.clone();
        assert_eq!(get("x-travel-type"), "normal");
        assert_eq!(get("x-body-len"), "1234");
        assert_eq!(get("x-base-version"), "v7");
    }

    #[test]
    fn upload_without_base_version_omits_it() {
        let ctx = FileCtx::default();
        let h = upload_headers("", "", "/a", &ctx, "", false, 0);
        assert!(!h.iter().any(|(k, _)| k == "x-base-version"));
        assert!(!h.iter().any(|(k, _)| k == "x-session"));
        assert!(!h.iter().any(|(k, _)| k == "x-need-rsync"));
    }

    #[test]
    fn comm_headers_include_the_action() {
        let h = comm_headers("s", "linux", "query_nas_os_edition");
        assert!(h.iter().any(|(k, v)| k == "x-comm-action" && v == "query_nas_os_edition"));
    }

    #[test]
    fn digest_is_stable_and_sensitive() {
        assert_eq!(digest(b"abc"), digest(b"abc"));
        assert_ne!(digest(b"abc"), digest(b"abd"));
    }

    #[test]
    fn file_ctx_reads_real_metadata() {
        let dir = std::env::temp_dir().join("fn_ctx_test");
        let _ = std::fs::create_dir_all(&dir);
        let p = dir.join("x.bin");
        std::fs::write(&p, b"hello").unwrap();
        let c = file_ctx(&p).unwrap();
        assert_eq!(c.size, 5);
        let _ = std::fs::remove_file(&p);
    }
}
