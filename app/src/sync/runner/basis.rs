//! Basis objects live under a task-owned directory and have path-independent keys.
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::PathBuf,
};

use super::{digest, io, path_within};
use crate::sync::{client::uuid, rename_types::CompletedRename};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub(super) struct CacheKey(String);

impl CacheKey {
    pub(super) fn parse(value: String) -> Result<Self, String> {
        if value.is_empty() || matches!(value.as_str(), "." | "..") || value.contains(['/', '\\', '\0']) {
            return Err("同步基准的缓存键无效".into());
        }
        Ok(Self(value))
    }
}

impl TryFrom<String> for CacheKey {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> { Self::parse(value) }
}

impl From<CacheKey> for String {
    fn from(key: CacheKey) -> Self { key.0 }
}

pub(super) struct BasisStore {
    root: PathBuf,
}

impl BasisStore {
    pub(super) fn new(root: PathBuf) -> Self { Self { root } }

    pub(super) fn legacy_key(raw_path: &str) -> CacheKey { CacheKey(digest(raw_path.as_bytes())) }

    pub(super) fn new_key(&self) -> Result<CacheKey, String> {
        CacheKey::parse(format!("object-{}", uuid()?))
    }

    pub(super) fn path(&self, key: &CacheKey) -> PathBuf { self.root.join(&key.0) }

    pub(super) fn resolve(&self, refs: &BTreeMap<String, CacheKey>, raw_path: &str) -> PathBuf {
        if let Some(key) = refs.get(raw_path) {
            return self.path(key);
        }
        let legacy = Self::legacy_key(raw_path);
        if refs.values().any(|key| key == &legacy) {
            // This spelling has been reused after moving its legacy object.
            return self.root.join(format!("unbound-{}", legacy.0));
        }
        self.path(&legacy)
    }

    pub(super) fn move_verified_refs(
        &self,
        refs: &mut BTreeMap<String, CacheKey>,
        baseline_paths: &[String],
        receipt: &CompletedRename,
    ) -> Result<(), String> {
        if receipt.receipt.is_none() || receipt.from == receipt.to {
            return Err("仅可迁移已核实改名的基准引用".into());
        }
        let mut moves = Vec::new();
        for from in baseline_paths {
            if !path_within(from, &receipt.from) {
                return Err("基准不属于改名源".into());
            }
            let to = format!("{}{}", receipt.to, &from[receipt.from.len()..]);
            if refs.contains_key(&to) {
                return Err("改名目标已有独立基准".into());
            }
            let key = refs.get(from).cloned().or_else(|| {
                let legacy = Self::legacy_key(from);
                (self.path(&legacy).is_file() && !refs.values().any(|key| key == &legacy)).then_some(legacy)
            });
            if let Some(key) = key { moves.push((from, to, key)); }
        }
        for (from, to, key) in moves {
            refs.remove(from);
            refs.insert(to, key);
        }
        Ok(())
    }

    pub(super) fn retain_saved_references(
        &self, saved: &BTreeSet<CacheKey>, owned: &BTreeSet<CacheKey>,
    ) -> Result<usize, String> {
        let mut removed = 0;
        for key in owned.difference(saved) {
            match fs::remove_file(self.path(key)) {
                Ok(()) => removed += 1,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(io(error)),
            }
        }
        Ok(removed)
    }
}
