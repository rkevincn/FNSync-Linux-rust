//! The single GTK bookmarks line owned by this feature.
//!
//! The file belongs to the user and may be edited by Nautilus at any time, so
//! every write keeps the original bytes, re-reads before replacing and gives up
//! (reporting why) instead of clobbering somebody else's edit.

use super::{bookmark_line, BookmarkKind, BookmarkRecord, Paths, Record};
use std::fs;
use std::io::Write;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;

/// Upper bound on the read-merge-write attempts.
const MERGE_ATTEMPTS: u32 = 3;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Intent {
    /// Add the line when it is not there yet. `Ok(true)` means an entry for
    /// the hub is present afterwards, whoever owns it.
    Ensure,
    /// Remove the owned line only when it is still exactly ours.
    Remove,
    /// Read-only: refresh ownership knowledge, never change the file.
    Inspect,
}

/// Split one raw line into its URI and label, the way GTK does.
fn split_line(line: &str) -> Option<(&str, &str)> {
    match line.split_once(' ') {
        Some((uri, label)) => Some((uri, label)),
        // A URI without a label is legal for GTK: the name defaults to the
        // directory name.
        None if line.starts_with("file://") => Some((line, "")),
        None => None,
    }
}

/// Decode a `file://` URI once into the local path it names.
pub(crate) fn uri_path(uri: &str) -> Option<std::path::PathBuf> {
    let path = uri.strip_prefix("file://")?;
    let path = path
        .strip_prefix("localhost/")
        .map(|rest| format!("/{rest}"))
        .unwrap_or_else(|| path.to_owned());
    if !path.starts_with('/') || path.starts_with("//") || path.contains(['?', '#']) {
        return None;
    }
    let decoded = percent_encoding::percent_decode_str(&path).decode_utf8().ok()?;
    if decoded.contains('\0') || decoded.split('/').any(|c| c == "." || c == "..") {
        return None;
    }
    Some(std::path::PathBuf::from(decoded.as_ref()))
}

fn line_is_for(line: &str, hub: &Path) -> bool {
    split_line(line)
        .and_then(|(uri, _)| uri_path(uri))
        .is_some_and(|path| path == hub)
}

fn sha256(bytes: &[u8]) -> String {
    crate::sync::remote::digest(bytes)
}

fn read_bytes(path: &Path) -> Result<Option<Vec<u8>>, String> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err("GTK 书签文件是符号链接，拒绝写入".into());
            }
            if !meta.is_file() {
                return Err("GTK 书签路径不是普通文件，拒绝写入".into());
            }
            fs::read(path).map(Some).map_err(|e| e.to_string())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

/// Append the owned line, preserving every other byte.
fn merged_with_line(original: &[u8], line: &str, added_lf: &mut bool) -> Vec<u8> {
    let mut next = original.to_vec();
    *added_lf = !next.is_empty() && !next.ends_with(b"\n");
    if *added_lf {
        next.push(b'\n');
    }
    next.extend_from_slice(line.as_bytes());
    next.push(b'\n');
    next
}

/// Drop exactly one copy of `line` and the separator that was added with it.
fn merged_without_line(original: &[u8], line: &str) -> Option<Vec<u8>> {
    let ends_with_newline = original.ends_with(b"\n");
    let body = if ends_with_newline { &original[..original.len() - 1] } else { original };
    let mut parts: Vec<&[u8]> = if body.is_empty() { Vec::new() } else { body.split(|b| *b == b'\n').collect() };
    let index = parts.iter().position(|part| *part == line.as_bytes())?;
    parts.remove(index);
    if parts.is_empty() {
        return Some(Vec::new());
    }
    let mut next = Vec::with_capacity(original.len());
    for (position, part) in parts.iter().enumerate() {
        if position > 0 {
            next.push(b'\n');
        }
        next.extend_from_slice(part);
    }
    if ends_with_newline {
        next.push(b'\n');
    }
    Some(next)
}
fn write_atomically(path: &Path, data: &[u8], original: Option<&fs::Metadata>) -> Result<(), String> {
    let parent = path.parent().ok_or("书签文件没有上级目录")?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    let mut temp = tempfile::Builder::new()
        .prefix(".bookmarks-")
        .tempfile_in(parent)
        .map_err(|e| e.to_string())?;
    temp.write_all(data).map_err(|e| e.to_string())?;
    temp.flush().map_err(|e| e.to_string())?;
    let mode = original.map_or(0o600, |meta| meta.mode() & 0o7777);
    temp.as_file()
        .set_permissions(fs::Permissions::from_mode(mode))
        .map_err(|e| e.to_string())?;
    temp.as_file().sync_all().map_err(|e| e.to_string())?;
    // persist() is a rename inside the same directory: atomic for readers.
    temp.persist(path).map_err(|e| e.error.to_string())?;
    fs::File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// True when the file still holds exactly the bytes we compared against.
fn identity_unchanged(path: &Path, original: Option<&fs::Metadata>, content: &Option<Vec<u8>>) -> Result<bool, String> {
    // Both object identity and bytes must match the version we read.
    if original.is_none() && fs::symlink_metadata(path).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) {
        return Ok(true);
    }
    let current = fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    Ok(original.is_some_and(|m| (m.dev(),m.ino(),m.mode()) == (current.dev(),current.ino(),current.mode()))
        && &read_bytes(path)? == content)
}

impl BookmarkRecord {
    /// Forget ownership without claiming the entry was removed.
    fn release(&mut self) {
        self.kind = BookmarkKind::External;
        self.line = None;
        self.created_file = false;
        self.added_lf = false;
        self.previous_sha256 = None;
    }
}

/// Bring the bookmarks file in line with `intent`. Returns whether an entry
/// for the hub is available afterwards.
pub(crate) fn update(
    paths: &Paths,
    record: &mut Record,
    intent: Intent,
    label: &str,
) -> Result<bool, String> {
    update_with_hook(paths, record, intent, label, |_| {})
}

pub(crate) fn update_with_hook(
    paths: &Paths,
    record: &mut Record,
    intent: Intent,
    label: &str,
    mut before_compare: impl FnMut(&Path),
) -> Result<bool, String> {
    if intent != Intent::Inspect && record.hub.as_ref() != Some(&paths.hub) {
        // The line always names the computed hub, and nothing outside a
        // record that owns this hub may be written.
        return Ok(false);
    }
    let hub = paths.hub.clone();
    let desired = bookmark_line(&hub, label);
    for _ in 0..MERGE_ATTEMPTS {
        let before_meta = fs::symlink_metadata(&paths.bookmarks).ok();
        let original = match read_bytes(&paths.bookmarks) {
            Ok(bytes) => bytes,
            Err(error) => return Err(error),
        };
        let present = connect(&original, &hub, &desired, record, intent)?;
        match intent {
            Intent::Inspect => return Ok(present),
            Intent::Ensure => {
                if present {
                    if record.bookmark.kind == BookmarkKind::New {
                        record.bookmark.kind = BookmarkKind::External;
                    }
                    return Ok(true);
                }
                if matches!(
                    record.bookmark.kind,
                    BookmarkKind::Removed | BookmarkKind::External
                ) {
                    // A user who removed or renamed the entry keeps that
                    // decision for the rest of this enabled session.
                    return Ok(false);
                }
                let original = original.unwrap_or_default();
                let mut added_lf = false;
                let next = merged_with_line(&original, &desired, &mut added_lf);
                before_compare(&paths.bookmarks);
                if !identity_unchanged(&paths.bookmarks, before_meta.as_ref(), &Some(original.clone()))? {
                    continue;
                }
                write_atomically(&paths.bookmarks, &next, before_meta.as_ref())?;
                record.bookmark = BookmarkRecord {
                    kind: BookmarkKind::Owned,
                    line: Some(desired.clone()),
                    created_file: before_meta.is_none(),
                    added_lf,
                    previous_sha256: (!original.is_empty()).then(|| sha256(&original)),
                };
                return Ok(true);
            }
            Intent::Remove => {
                if !matches!(record.bookmark.kind, BookmarkKind::Owned | BookmarkKind::External) {
                    return Ok(present);
                }
                let Some(original) = original else {
                    record.bookmark.kind = BookmarkKind::Removed;
                    record.bookmark.line = None;
                    return Ok(false);
                };
                let Some(line) = record.bookmark.line.clone() else {
                    record.bookmark.kind = BookmarkKind::Removed;
                    return Ok(present);
                };
                let Some(mut next) = merged_without_line(&original, &line) else {
                    record.bookmark.kind = BookmarkKind::Removed;
                    record.bookmark.line = None;
                    return Ok(present);
                };
                // Undo the separator the insert added: the remaining bytes
                // must be exactly the prefix recorded before the insert.
                if record.bookmark.added_lf {
                    let mut without_separator = next.clone();
                    without_separator.pop();
                    if record.bookmark.previous_sha256.as_deref()
                        == Some(sha256(&without_separator).as_str())
                    {
                        next = without_separator;
                    }
                }
                before_compare(&paths.bookmarks);
                if !identity_unchanged(&paths.bookmarks, before_meta.as_ref(), &Some(original.clone()))? {
                    continue;
                }
                if next.is_empty() && record.bookmark.created_file {
                    match fs::remove_file(&paths.bookmarks) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.to_string()),
                    }
                } else {
                    write_atomically(&paths.bookmarks, &next, before_meta.as_ref())?;
                }
                record.bookmark = BookmarkRecord::default();
                return Ok(false);
            }
        }
    }
    Err("GTK 书签文件同时被其他程序修改，已保留用户版本，请稍后重试".into())
}
/// Work out who owns the entry for the hub and keep the record in step.
fn connect(
    original: &Option<Vec<u8>>,
    hub: &Path,
    _desired: &str,
    record: &mut Record,
    intent: Intent,
) -> Result<bool, String> {
    let Some(bytes) = original else {
        if record.bookmark.kind == BookmarkKind::Owned && intent == Intent::Inspect {
            record.bookmark.kind = BookmarkKind::Removed;
            record.bookmark.line = None;
        }
        return Ok(false);
    };
    let mut matches = Vec::new();
    for line in bytes.split(|b| *b == b'\n') {
        let Ok(line) = std::str::from_utf8(line.strip_suffix(b"\r").unwrap_or(line)) else {
            // Byte-preserved; an invalid line can never be ours.
            continue;
        };
        if line_is_for(line, hub) {
            matches.push(line.to_string());
        }
    }
    if matches.is_empty() {
        if record.bookmark.kind == BookmarkKind::Owned {
            record.bookmark.kind = BookmarkKind::Removed;
            record.bookmark.line = None;
        }
        return Ok(false);
    }
    if intent == Intent::Remove && !matches!(record.bookmark.kind, BookmarkKind::Owned | BookmarkKind::External) {
        // Nothing to remove when the entry was never registered, but a line
        // that appeared meanwhile is still not ours to delete.
        return Ok(true);
    }
    match record.bookmark.kind {
        BookmarkKind::Owned | BookmarkKind::External => {
            let still_exact = matches.len() == 1
                && record
                    .bookmark
                    .line
                    .as_deref()
                    .is_some_and(|line| line == matches[0].as_str())
                ;
            if still_exact {
                return Ok(true);
            }
            // Any edit or ambiguity relinquishes ownership in every path.
            record.bookmark.release();
            return Ok(true);
        }
        BookmarkKind::New | BookmarkKind::Removed => {
            if record.bookmark.kind == BookmarkKind::New {
                record.bookmark.kind = BookmarkKind::External;
            }
            return Ok(true);
        }
    }
}
