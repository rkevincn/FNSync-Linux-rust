//! The quota only removes complete, reproducible objects. Retained backups
//! and recovery copies are measured separately and never used as candidates.
use super::*;

#[derive(Debug, Default, Clone)]
pub struct CacheUsage {
    pub whole_file_preview: bool,
    pub clean: u64,
    pub protected: u64,
    pub backups: u64,
    pub recovery: u64,
}

fn tree_bytes(root: &Path) -> Result<u64, String> {
    let mut bytes = 0u64;
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        let meta = match fs::symlink_metadata(&path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            result => result.map_err(io)?,
        };
        if meta.is_dir() {
            for child in fs::read_dir(path).map_err(io)? {
                pending.push(child.map_err(io)?.path());
            }
        } else if meta.is_file() {
            bytes = bytes.saturating_add(meta.len());
        }
    }
    Ok(bytes)
}

impl Store {
    /// The single eligibility judgment shared by the quota statistics, the
    /// manual clean candidates and the automatic trim (M-16): a real cached
    /// ordinary object that is neither protected nor in flight.
    #[cfg(test)]
    pub(super) fn evictable_for_test(&self, n: &Node, snapshot: Option<&BTreeMap<String, RemoteEntry>>) -> bool {
        self.evictable(n, snapshot)
    }

    fn evictable(&self, n: &Node, snapshot: Option<&BTreeMap<String, RemoteEntry>>) -> bool {
        !self.protected(n)
            && n.cached
            && snapshot.is_none_or(|snapshot| snapshot.get(&n.path) == n.baseline.as_ref())
    }

    pub(super) fn clean_candidates(&self) -> Result<(crate::cache_cleanup::Summary, Vec<(Node, u64)>), String> {
        let mut summary = crate::cache_cleanup::Summary::default();
        let mut candidates = Vec::new();
        for (ino, bytes) in self.object_sizes()? {
            match self.manifest.nodes.get(&ino).filter(|n| self.evictable(n, None)) {
                Some(node) => { summary.available = summary.available.saturating_add(bytes); candidates.push((node.clone(), bytes)); }
                None => summary.protected = summary.protected.saturating_add(bytes),
            }
        }
        Ok((summary, candidates))
    }

    #[cfg(test)]
    pub(super) fn release_clean(&mut self) -> crate::cache_cleanup::Summary {
        let mut summary = crate::cache_cleanup::Summary::default();
        let sizes = match self.object_sizes() { Ok(sizes) => sizes, Err(error) => { summary.errors.push(error); return summary; } };
        for (ino, size) in sizes {
            if self.manifest.nodes.get(&ino).is_none_or(|n| self.protected(n) || !n.cached) {
                summary.protected = summary.protected.saturating_add(size);
                continue;
            }
            summary.available = summary.available.saturating_add(size);
            match self.evict(ino) {
                Ok(()) => { summary.freed = summary.freed.saturating_add(size); summary.files += 1; }
                Err(error) => summary.errors.push(error),
            }
        }
        summary
    }

    pub(super) fn protected(&self, n: &Node) -> bool {
        self.recycle_referenced(n.ino)
            || n.pinned
            || self.name_blocked(&n.path)
            || n.dirty
            || n.conflict
            || n.deleted
            || n.local_only
            || n.unbased
            || n.baseline.is_none()
            || self.open.get(&n.ino).copied().unwrap_or(0) > 0
    }

    fn object_sizes(&self) -> Result<Vec<(u64, u64)>, String> {
        let mut sizes = Vec::new();
        for entry in fs::read_dir(self.cache.join("objects")).map_err(io)? {
            let entry = entry.map_err(io)?;
            if let Some(ino) = entry
                .file_name()
                .to_str()
                .and_then(|s| s.parse::<u64>().ok())
            {
                if entry.file_type().map_err(io)?.is_file() {
                    sizes.push((ino, entry.metadata().map_err(io)?.len()));
                }
            }
        }
        Ok(sizes)
    }

    pub(super) fn cache_usage(&self) -> Result<CacheUsage, String> {
        let mut usage = CacheUsage {
            whole_file_preview: !self.preview_enabled,
            ..CacheUsage::default()
        };
        for (ino, bytes) in self.object_sizes()? {
            if self
                .manifest
                .nodes
                .get(&ino)
                .is_some_and(|n| !self.protected(n))
            {
                usage.clean = usage.clean.saturating_add(bytes);
            } else {
                usage.protected = usage.protected.saturating_add(bytes);
            }
        }
        for backup in self.manifest.backup_hashes.keys() {
            usage.backups = usage.backups.saturating_add(tree_bytes(Path::new(backup))?);
        }
        usage.recovery = tree_bytes(&self.cache.join("recovery"))?;
        Ok(usage)
    }

    pub(super) fn trim_cache(
        &mut self,
        snapshot: &BTreeMap<String, RemoteEntry>,
    ) -> Result<(), String> {
        if self.clean_limit == 0 {
            return Ok(());
        }
        // Occupied and releasable are distinct (M-16): the budget counts the
        // whole cache occupation; only the eligible subset is releasable.
        let mut occupied = 0u64;
        let mut candidates = Vec::new();
        for (ino, size) in self.object_sizes()? {
            let Some(n) = self.manifest.nodes.get(&ino) else {
                continue;
            };
            if !n.cached {
                // A placeholder's staging is not a real cached ordinary object.
                continue;
            }
            occupied = occupied.saturating_add(size);
            // The same eligibility judgment as clean_candidates: only objects
            // that are neither protected nor remotely changed are releasable.
            if self.evictable(n, Some(snapshot)) {
                candidates.push((n.last_access, ino, size));
            }
        }
        candidates.sort_unstable();
        for (_, ino, size) in candidates {
            if occupied <= self.clean_limit {
                break;
            }
            // Recheck the eligibility before deleting: the node may have
            // become protected or dirty since the list was built.
            if !self.manifest.nodes.get(&ino).is_some_and(|n| self.evictable(n, Some(snapshot))) {
                continue;
            }
            self.discard_object(ino)?;
            occupied = occupied.saturating_sub(size);
        }
        Ok(())
    }
}
