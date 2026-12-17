//! Short, in-memory delays for repeated failures of an unchanged path.
use std::{collections::BTreeMap, time::{Duration, Instant}};

const MAX_PATHS: usize = 2048;
const MAX_DELAY: Duration = Duration::from_secs(60);

#[derive(Default)]
pub(crate) struct PathRetries {
    paths: BTreeMap<String, Failure>,
}
struct Failure {
    observation: String,
    error: String,
    attempts: u32,
    next: Instant,
    updated: Instant,
}
impl PathRetries {
    pub(crate) fn waiting(&mut self, path: &str, observation: &str, now: Instant) -> Option<String> {
        if self.paths.get(path).is_some_and(|failure| failure.observation != observation) {
            self.paths.remove(path);
        }
        self.paths.get(path).filter(|failure| now < failure.next).map(|failure| failure.error.clone())
    }
    pub(crate) fn failed(&mut self, path: &str, observation: String, error: &str, now: Instant) {
        if !retryable(error) {
            self.paths.remove(path);
            return;
        }
        let attempts = self.paths.get(path).filter(|failure| failure.observation == observation)
            .map_or(1, |failure| failure.attempts.saturating_add(1));
        let delay = Duration::from_secs(2u64.saturating_mul(1u64 << attempts.saturating_sub(1).min(5)))
            .min(MAX_DELAY);
        if !self.paths.contains_key(path) && self.paths.len() >= MAX_PATHS {
            if let Some(oldest) = self.paths.iter().min_by_key(|(_, failure)| failure.updated)
                .map(|(path, _)| path.clone()) {
                self.paths.remove(&oldest);
            }
        }
        self.paths.insert(path.into(), Failure {
            observation, error: error.into(), attempts, next: now + delay, updated: now,
        });
    }
    pub(crate) fn succeeded(&mut self, path: &str) { self.paths.remove(path); }
    pub(super) fn is_empty(&self) -> bool { self.paths.is_empty() }
    pub(super) fn retain(&mut self, mut keep: impl FnMut(&str) -> bool) {
        self.paths.retain(|path, _| keep(path));
    }
    pub(crate) fn clear(&mut self) { self.paths.clear(); }
    pub(crate) fn changed(&mut self, path: &str) {
        self.paths.retain(|candidate, _| candidate != path
            && !candidate.strip_prefix(path).is_some_and(|suffix| suffix.starts_with('/'))
            && !path.strip_prefix(candidate).is_some_and(|suffix| suffix.starts_with('/')));
    }
}

pub(super) fn retryable(error: &str) -> bool {
    if super::client::unconfirmed_publication(error) { return false; }
    if super::local_error::waiting(error) { return true; }
    if error.match_indices("HTTP ").any(|(start, _)| {
        let value = &error[start + 5..];
        value.get(..3).and_then(|code| code.parse::<u16>().ok()).is_some_and(|code|
            (code == 429 || (500..600).contains(&code))
                && value.as_bytes().get(3).is_none_or(|next| !next.is_ascii_digit()))
    }) { return true; }
    let error = error.to_ascii_lowercase();
    ["timed out", "timeout", "connection reset", "connection refused", "broken pipe",
        "network is unreachable", "no route to host", "unexpected end of file"]
        .iter().any(|message| error.contains(message))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unchanged_failure_waits_expires_and_caps_while_edits_and_success_reset_it() {
        let mut retries = PathRetries::default();
        let now = Instant::now();
        retries.failed("a", "one".into(), "upload failed: HTTP 503", now);
        assert!(retries.waiting("a", "one", now + Duration::from_secs(1)).is_some());
        assert!(retries.waiting("b", "one", now).is_none());
        assert!(retries.waiting("a", "one", now + Duration::from_secs(2)).is_none());
        retries.failed("a", "one".into(), "upload failed: HTTP 503", now + Duration::from_secs(2));
        assert!(retries.waiting("a", "one", now + Duration::from_secs(5)).is_some());
        assert!(retries.waiting("a", "two", now + Duration::from_secs(3)).is_none());
        for _ in 0..20 { retries.failed("a", "two".into(), "upload failed: HTTP 503", now); }
        assert!(retries.waiting("a", "two", now + Duration::from_secs(59)).is_some());
        assert!(retries.waiting("a", "two", now + Duration::from_secs(60)).is_none());
        retries.succeeded("a");
        assert!(retries.waiting("a", "two", now).is_none());
    }
    #[test]
    fn only_transient_errors_delay_and_path_changes_do_not_clear_siblings() {
        let now = Instant::now();
        let mut retries = PathRetries::default();
        for error in ["HTTP 429", "HTTP 500", "read timed out", "Connection reset by peer",
            "local-file-busy: occupied"] {
            retries.failed("dir/a", "one".into(), error, now);
            assert_eq!(retries.waiting("dir/a", "one", now).as_deref(), Some(error));
        }
        for error in ["HTTP 403", "HTTP 5030", "ledger save failed", "EBUSY: rename pending",
            "NAS 提交结果待核实，已保留提交锁: HTTP 503"] {
            retries.failed("dir/a", "one".into(), error, now);
            assert!(retries.waiting("dir/a", "one", now).is_none());
        }
        for path in ["dir/a", "dir/b", "directory/c"] {
            retries.failed(path, "one".into(), "HTTP 503", now);
        }
        retries.changed("dir/a");
        assert!(retries.waiting("dir/a", "one", now).is_none());
        assert!(retries.waiting("dir/b", "one", now).is_some());
        retries.changed("dir");
        assert!(retries.waiting("dir/b", "one", now).is_none());
        assert!(retries.waiting("directory/c", "one", now).is_some());
        retries.clear();
        assert!(retries.waiting("directory/c", "one", now).is_none());
        for index in 0..MAX_PATHS + 1 { retries.failed(&index.to_string(), "one".into(), "HTTP 503", now); }
        assert_eq!(retries.paths.len(), MAX_PATHS);
    }
}
