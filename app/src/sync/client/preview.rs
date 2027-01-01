//! Bind a single-file NAS download grant to the revision held by the open
//! handle, using sync signature records or a second snapshot for partial records.
use super::{streaming::signature_body, SyncClient};
use crate::sync::{
    delta,
    remote::{RangeError, RemoteEntry, PREVIEW_BLOCK},
};
use std::io::{Read, Seek, SeekFrom};
use std::collections::HashMap;
use std::time::{Duration, Instant};

const GRANT_TTL: Duration = Duration::from_secs(5);
const MAX_GRANTS: usize = 32;

struct Grant {
    expected: RemoteEntry,
    signature: delta::DiskSignature,
    url: String,
    at: Instant,
    revision: u64,
}

#[derive(Default)]
pub(super) struct PreviewGrants(HashMap<String, Grant>);

impl PreviewGrants {
    fn take(&mut self, path: &str, expected: &RemoteEntry, revision: u64) -> Option<Grant> {
        self.0.remove(path).filter(|grant| {
            &grant.expected == expected && grant.revision == revision && grant.at.elapsed() < GRANT_TTL
        })
    }
    fn put(&mut self, path: String, grant: Grant) {
        if self.0.len() >= MAX_GRANTS {
            if let Some(oldest) = self.0.iter().min_by_key(|(_, grant)| grant.at)
                .map(|(path, _)| path.clone()) {
                self.0.remove(&oldest);
            }
        }
        self.0.insert(path, grant);
    }
}

/// Classify a preview-path error message: a missing or resized remote file,
/// or a type change, is `Changed`; an authenticated permission refusal is
/// `Denied`; anything else is a transport failure (`Offline`).
pub(crate) fn classify_preview_error(error: &str) -> RangeError {
    if error.contains("远端文件不存在")
        || error.contains("是目录")
        || error.contains("版本")
        || error.contains("已变化")
        || error.contains("404")
        || error.contains("412")
    {
        return RangeError::Changed;
    }
    if error.contains("403") || error.contains("权限") || error.contains("拒绝访问") {
        return RangeError::Denied;
    }
    RangeError::Offline
}

fn grant_url(base: &str, uri: &str) -> Result<String, RangeError> {
    let relative = uri.strip_prefix(base).unwrap_or(uri);
    if !relative.starts_with('/')
        || relative.starts_with("//")
        || relative.contains(['\\', '#'])
        || relative.bytes().any(|b| b.is_ascii_control())
    {
        return Err(RangeError::Invalid);
    }
    Ok(format!("{base}{relative}"))
}

impl SyncClient {
    fn preview_grant(&mut self, path: &str, expected: &RemoteEntry) -> Result<Grant, RangeError> {
        let revision = self.changes.revision();
        if let Some(grant) = self.preview_grants.take(path, expected, revision) { return Ok(grant); }
        let meta = self.listed_file(path).map_err(|error| classify_preview_error(&error))?;
        if meta.size != expected.size || meta.mtime != expected.mtime {
            return Err(RangeError::Changed);
        }
        let (mut sig, mut versions) = self
            .signature_from_nas(
                path,
                meta.size,
                meta.size,
                meta.mtime,
                &mut signature_body(None).map_err(|_| RangeError::Invalid)?,
            )
            .map_err(|error| classify_preview_error(&error))?;
        if (
            expected.version,
            expected.content_version,
            expected.generation,
        ) != (versions.file, versions.content, versions.generation)
        {
            return Err(RangeError::Changed);
        }
        if expected.server_revision.is_some() && versions.server_revision.is_none() {
            let current = self.file_stamp(path, expected.size).map_err(|_| RangeError::Changed)?;
            if current != *expected { return Err(RangeError::Changed); }
            versions.server_revision = current.server_revision;
        }
        if expected.server_revision.is_some() && expected.server_revision != versions.server_revision {
            return Err(RangeError::Changed);
        }
        let fingerprint = if sig.block == 1024 {
            sig.fingerprint.clone()
        } else if expected.fingerprint.starts_with("rsync-") {
            format!("rsync-{}-{}", sig.block, sig.fingerprint)
        } else {
            self.canonical_fingerprint(path, meta.size, &mut sig, &mut versions, meta.mtime)
                .map_err(|_| RangeError::Changed)?
        };
        if expected.fingerprint != fingerprint {
            return Err(RangeError::Changed);
        }

        let response = self
            .login
            .directory_read(
                "file.download",
                serde_json::json!({
                    "files": [path.trim_start_matches('/')]
                }),
            )
            .map_err(|_| RangeError::Offline)?;
        if !response.is_ok() {
            return Err(RangeError::Denied);
        }
        let grant = response
            .extra
            .get("download")
            .and_then(|v| v.as_array())
            .filter(|list| list.len() == 1)
            .and_then(|list| list.first())
            .ok_or(RangeError::Unsupported)?;
        if grant
            .get("errno")
            .and_then(|v| v.as_i64())
            .is_some_and(|code| code != 0)
        {
            return Err(RangeError::Denied);
        }
        let uri = grant
            .get("uri")
            .and_then(|v| v.as_str())
            .ok_or(RangeError::Unsupported)?;
        let url = grant_url(&self.login.target.http_base(), uri)?;
        Ok(Grant { expected: expected.clone(), signature: sig, url, at: Instant::now(), revision })
    }

    pub(crate) fn read_range(
        &mut self, path: &str, expected: &RemoteEntry, offset: u64, length: u32,
    ) -> Result<Vec<u8>, RangeError> {
        self.user_path(path).map_err(|_| RangeError::Denied)?;
        self.event.check().map_err(|_| RangeError::Offline)?;
        if path.strip_prefix(&format!("{}/", self.root)) != Some(expected.path.as_str()) || expected.is_dir {
            return Err(RangeError::Denied);
        }
        let end = offset.checked_add(length as u64)
            .filter(|end| *end <= expected.size && *end > offset).ok_or(RangeError::Invalid)?;
        if length > PREVIEW_BLOCK { return Err(RangeError::Invalid); }
        let mut grant = self.preview_grant(path, expected)?;
        let block = u64::from(grant.signature.block);
        let complete_records = offset % block == 0 && (end % block == 0 || end == expected.size);
        // Partial rsync records still require fresh snapshots around every read.
        if !complete_records && self.file_stamp(path, expected.size).map_err(|_| RangeError::Offline)? != *expected {
            return Err(RangeError::Changed);
        }
        let bytes =
            crate::proto::http::get_range(&grant.url, offset, length, expected.size, self.login.verify)?;
        if complete_records {
            let actual = delta::signature(&bytes, grant.signature.block);
            let mut records = vec![0; actual.len() - 12];
            grant.signature.file
                .seek(SeekFrom::Start(12 + offset / block * 20))
                .and_then(|_| grant.signature.file.read_exact(&mut records))
                .map_err(|_| RangeError::Invalid)?;
            if actual[12..] != records {
                return Err(RangeError::Changed);
            }
        } else {
            let after = self
                .file_stamp(path, expected.size)
                .map_err(|_| RangeError::Offline)?;
            if &after != expected {
                return Err(RangeError::Changed);
            }
        }
        self.preview_grants.put(path.into(), grant);
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fix026_d04_preview_error_classification() {
        use crate::sync::remote::RangeError;
        // Remote identity changes: size, mtime or type became different.
        for message in ["远端文件不存在或是目录", "文件版本已变化", "预检 412 冲突", "404 not found"] {
            assert!(matches!(classify_preview_error(message), RangeError::Changed), "{message}");
        }
        // Permission refusals must not reach a network retry.
        for message in ["403 Forbidden", "权限不足", "拒绝访问"] {
            assert!(matches!(classify_preview_error(message), RangeError::Denied), "{message}");
        }
        // Transport failures stay resumable.
        for message in ["io: connection closed", "/sync/gensign: 请求失败", "超时"] {
            assert!(matches!(classify_preview_error(message), RangeError::Offline), "{message}");
        }
    }

    #[test]
    fn grant_is_bound_to_the_account_origin() {
        let base = "https://nas.local:5667";
        assert!(grant_url(base, "/dl/test?grant=sample").is_ok());
        assert!(grant_url(base, "https://nas.local:5667/dl/test").is_ok());
        for uri in [
            "//other/dl",
            "/\\other",
            "https://nas.local:5667.evil/dl",
            "http://nas.local:5667/dl",
        ] {
            assert!(grant_url(base, uri).is_err());
        }
    }
    #[test]
    fn preview_grants_are_bound_to_revision_and_expire_without_sliding() {
        fn grant() -> Grant {
            let data = b"content";
            let signature = delta::copy_signature(
                std::io::Cursor::new(delta::signature(data, 1024)), tempfile::tempfile().unwrap(), data.len() as u64).unwrap();
            Grant { expected: RemoteEntry { content_hash: None,
                    server_revision: None, path: "a".into(), is_dir: false, directory_birth_time: None, size: 7,
                mtime: 1, fingerprint: signature.fingerprint.clone(), version: 1, content_version: 1, generation: 0 },
                signature, url: "https://nas.local/dl".into(), at: Instant::now(), revision: 1 }
        }
        let mut cache = PreviewGrants::default();
        let original = grant(); let expected = original.expected.clone(); let at = original.at;
        cache.put("a".into(), original);
        let reused = cache.take("a", &expected, 1).unwrap();
        assert_eq!(reused.at, at);
        cache.put("a".into(), reused);
        assert!(cache.take("a", &expected, 2).is_none());
        let mut old = grant(); old.at -= GRANT_TTL;
        cache.put("a".into(), old);
        assert!(cache.take("a", &expected, 1).is_none());
        let mut changed = expected.clone(); changed.version += 1;
        cache.put("a".into(), grant());
        assert!(cache.take("a", &changed, 1).is_none());
        for i in 0..MAX_GRANTS + 4 { cache.put(i.to_string(), grant()); }
        assert_eq!(cache.0.len(), MAX_GRANTS);
    }
}
