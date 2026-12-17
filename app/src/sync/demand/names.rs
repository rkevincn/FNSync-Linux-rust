//! Keep complete sibling names independently of filtered/cached file metadata.
use super::*;
use crate::name_experiment::{NamePolicySnapshot, NamePolicySource, PolicyRequirement};
use crate::sync::path_rules::{compatible_key, NameIndex};
use crate::sync::remote::RemoteFs;

pub(super) fn admit_remote_mutation(
    remote: &mut dyn RemoteFs, source: &NamePolicySource, snapshot: NamePolicySnapshot, path: &str,
) -> Result<(), String> {
    remote.set_name_policy_snapshot(snapshot);
    if remote.validates_names_at_submit() {
        return Ok(());
    }
    if snapshot.enabled {
        remote.check_names(path)?;
    }
    source.admit(snapshot, PolicyRequirement::Core).map_err(|error| error.to_string())?.consume();
    Ok(())
}

fn sibling_key(path: &str) -> (String, String) {
    let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
    (parent.into(), compatible_key(name))
}

pub(super) fn within(path: &str, root: &str) -> bool {
    path == root || path.strip_prefix(root).is_some_and(|suffix| suffix.starts_with('/'))
}

impl Store {
    fn name_entries(&self) -> Vec<(String, bool)> {
        self.manifest.remote_names.iter().map(|(p, d)| (p.clone(), *d))
            .chain(self.manifest.nodes.values().filter(|n| !n.deleted && (n.dirty || n.baseline.is_none()))
                .map(|n| (n.path.clone(), n.is_dir)))
            .chain(self.manifest.ambiguous_names.values().map(|a| (a.original.path.clone(), a.original.is_dir)))
            .collect()
    }
    pub(super) fn name_index(&self) -> NameIndex { NameIndex::new(self.name_entries()) }
    pub(super) fn pending_name(&self, path: &str) -> bool {
        self.manifest.renames.iter().any(|rename| {
            rename.protects_paths() && !rename.cleanup_only()
                && (within(path, rename.from()) || within(path, rename.to())
                    || within(path, &format!("{}.x17895_SYNC.tmp", rename.from())))
        })
    }
    pub(super) fn rename_ancestor_busy(&self, path: &str) -> bool {
        self.manifest.renames.iter().any(|rename| rename.protects_paths()
            && (within(rename.from(), path) || within(rename.to(), path)))
            || self.manifest.completed_receipts.iter().any(|receipt|
                within(&receipt.from, path) || within(&receipt.to, path))
    }
    fn rename_cleanup_pending(&self, path: &str) -> bool {
        self.manifest.renames.iter().any(|rename| {
            rename.cleanup_only() && (within(path, rename.from()) || within(path, rename.to()))
        })
    }
    /// Missing clean nodes do not perpetuate a resolved coexistence collision.
    /// Unproven spelling transitions retain their separate durable evidence.
    fn legacy_name_blocked(&self, path: &str) -> bool {
        self.manifest.name_issues.keys().any(|root| {
            (path == root || path.starts_with(&(root.clone() + "/")))
                && (self.manifest.nodes.values().any(|n| !n.deleted
                    && (n.path == *root || n.path.starts_with(&(root.clone() + "/")))
                    && (n.dirty || n.cached || n.baseline.is_some()))
                    || self.manifest.deletes.iter().any(|d| d.path == *root || d.path.starts_with(&(root.clone() + "/"))))
        })
    }
    pub(super) fn name_blocked(&self, path: &str) -> bool {
        !valid_relative(path) || self.local_delete_busy(path) || self.pending_name(path) || self.rename_cleanup_pending(path)
            || self.legacy_name_blocked(path)
            || (self.name_snapshot.enabled && self.manifest.name_issues.keys()
                .any(|p| path == p || path.starts_with(&(p.clone() + "/"))))
    }
    pub(super) fn check_automatic_mutation(&self, path: &str) -> Result<(), String> {
        if self.local_delete_busy(path) {
            return Err("EBUSY: 此路径正在准备本地回收，原内容已保留".into());
        }
        if self.pending_name(path) {
            return Err("EBUSY: 此路径的远端改名结果待核实，已暂停修改与同步".into());
        }
        if self.rename_ancestor_busy(path) {
            return Err("EBUSY: 子路径的远端移动尚待核实，已保留父目录".into());
        }
        if self.rename_cleanup_pending(path) {
            return Err("EBUSY: 上次改名未提交，仍需清理其准备记录".into());
        }
        if !valid_relative(path) { return Err("EINVAL: 同步路径无效".into()); }
        if !self.name_snapshot.enabled {
            if self.legacy_name_blocked(path) { return Err("EBUSY: 遗留名称问题的缓存或基准已保留，需先恢复".into()); }
            return Ok(());
        }
        self.name_index().check(path).map_err(|e| format!("EBUSY: {e}"))
    }
    pub(super) fn check_rename_names(&self, from: &str, to: &str) -> Result<(), String> {
        self.check_rename_interlocks(from, to)?;
        self.check_automatic_mutation(from)?;
        if self.manifest.name_issues.keys().any(|p| p.starts_with(&(from.to_owned() + "/"))
            && (self.name_snapshot.enabled || self.legacy_name_blocked(p))) {
            return Err("EBUSY: 源子目录存在名称兼容问题，已暂停整个改名".into());
        }
        if !self.name_snapshot.enabled { return self.check_automatic_mutation(to); }
        let index = NameIndex::new(self.name_entries().into_iter()
            .filter(|(p, _)| p != from && !p.starts_with(&(from.to_owned() + "/"))));
        index.check(to).map_err(|e| format!("EBUSY: {e}"))
    }
    pub(super) fn check_rename_interlocks(&self, from: &str, to: &str) -> Result<(), String> {
        let overlaps = |a: &str, b: &str| within(a, b) || within(b, a);
        if self.manifest.completed_receipts.iter().any(|receipt| {
            [from, to].iter().any(|path| overlaps(path, &receipt.from) || overlaps(path, &receipt.to))
        }) {
            return Err("EBUSY: 此路径的上次改名收据尚未完成持久清理，请自动重试完成后再改名".into());
        }
        if let Some(pending) = self.manifest.renames.iter().find(|rename| {
            rename.protects_paths() && [from, to].iter()
                .any(|path| overlaps(path, rename.from()) || overlaps(path, rename.to()))
        }) {
            return Err(if pending.cleanup_only() {
                "EBUSY: 上次改名未提交，仍需清理其准备记录".into()
            } else {
                "EBUSY: 此路径的远端改名尚待处理或核实".into()
            });
        }
        Ok(())
    }
    pub(super) fn refresh_names(&mut self, snapshot: &BTreeMap<String, RemoteEntry>, scanned: Option<&BTreeSet<String>>) -> Result<(), String> {
        for (path, entry) in snapshot {
            if !valid_observed_relative(path) || entry.path != *path { return Err("远端返回了无效的相对路径".into()); }
        }
        if self.name_snapshot.enabled { self.track_ambiguous_names(snapshot, scanned)?; }
        self.manifest.remote_names.retain(|path, _| scanned.is_some_and(|dirs| {
            !dirs.contains(path.rsplit_once('/').map_or("", |(p, _)| p))
        }));
        for (path, entry) in snapshot {
            if scanned.is_none_or(|dirs| dirs.contains(path.rsplit_once('/').map_or("", |(p, _)| p))) {
                self.manifest.remote_names.insert(path.clone(), entry.is_dir);
            }
        }
        self.log_names();
        Ok(())
    }
    fn track_ambiguous_names(&mut self, snapshot: &BTreeMap<String, RemoteEntry>, scanned: Option<&BTreeSet<String>>) -> Result<(), String> {
        let in_scope = |path: &str| scanned.is_none_or(|dirs| dirs.contains(path.rsplit_once('/').map_or("", |(p, _)| p)));
        let mut current: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
        for path in snapshot.keys().filter(|p| in_scope(p)) {
            current.entry(sibling_key(path)).or_default().push(path.clone());
        }
        let mut resolved = BTreeSet::new();
        self.manifest.ambiguous_names.retain(|path, ambiguous| {
            if !in_scope(path) { return true; }
            let key = sibling_key(path);
            let names = current.get(&key);
            if names.is_none_or(|names| names.contains(path)) {
                // Restoring the original spelling, or removing every spelling,
                // resolves this uncertainty. Do not immediately infer a reverse
                // transition from the formerly observed replacement.
                resolved.insert(key);
                return false;
            }
            let names = names.unwrap();
            if !names.contains(&ambiguous.observed) {
                ambiguous.observed = names[0].clone();
                ambiguous.id.clear();
                ambiguous.imported = None;
            }
            true
        });
        let mut previous = self.manifest.remote_names.clone();
        if previous.is_empty() {
            // Upgrade old format-1 manifests that predate complete sibling sets.
            previous.extend(self.manifest.nodes.values().filter(|n| !n.deleted && n.baseline.is_some())
                .map(|n| (n.path.clone(), n.is_dir)));
        }
        let mut groups: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
        for path in previous.keys().filter(|p| in_scope(p)) {
            groups.entry(sibling_key(path)).or_default().push(path.clone());
        }
        for (key, old_names) in groups {
            if old_names.len() != 1 || resolved.contains(&key) { continue; }
            let original = &old_names[0];
            let Some(new_names) = current.get(&key) else { continue; };
            if new_names.contains(original) || self.pending_name(original) { continue; }
            let Some(observed) = new_names.iter().find(|p| !previous.contains_key(*p) && !self.pending_name(p)) else { continue; };
            let Some(baseline) = self.manifest.nodes.values().find(|n| !n.deleted && n.path == *original)
                .and_then(|n| n.baseline.clone()) else { continue; };
            if !self.manifest.ambiguous_names.contains_key(original) {
                self.manifest.ambiguous_names.insert(original.clone(), AmbiguousName {
                    original: baseline,
                    observed: observed.clone(),
                    id: crate::sync::client::uuid()?,
                    imported: None,
                });
            }
        }
        Ok(())
    }
    pub(super) fn log_names(&mut self) {
        let mut issues = if self.name_snapshot.enabled { self.name_index().issues().clone() } else {
            self.manifest.name_issues.iter().filter(|(p, _)| self.legacy_name_blocked(p)).map(|(p, e)| (p.clone(), e.clone())).collect()
        };
        for ambiguous in self.manifest.ambiguous_names.values() {
            let detail = format!("远端名称变化待确认：{} 与 {}；缺少条目身份，已保留旧基准和缓存并暂停相关同步", ambiguous.original.path, ambiguous.observed);
            issues.insert(ambiguous.original.path.clone(), detail.clone());
            issues.insert(ambiguous.observed.clone(), detail);
        }
        let mut logged = BTreeSet::new();
        for (path, detail) in &issues {
            if self.manifest.name_issues.get(path) != Some(detail) && logged.insert(detail.clone()) {
                self.report.conflicts += 1;
                self.report.notice(path, "name-conflict", detail.clone());
            }
        }
        for path in self.manifest.name_issues.keys().filter(|p| !issues.contains_key(*p)) {
            self.report.notice(path, "name-recovered", format!("名称兼容问题已修正：{path}；自动同步已恢复"));
        }
        self.manifest.name_issues = issues;
    }
}
