//! Conservative cross-platform checks. Original names remain access keys.
use caseless::Caseless;
use std::collections::{BTreeMap, BTreeSet};
use unicode_normalization::UnicodeNormalization;

pub fn compatible_key(name: &str) -> String {
    name.nfc().default_case_fold().nfc().collect()
}
pub fn case_only_rename(from: &str, to: &str) -> bool {
    let (fp, f) = from.rsplit_once('/').unwrap_or(("", from));
    let (tp, t) = to.rsplit_once('/').unwrap_or(("", to));
    fp == tp
        && f != t
        && !f.is_empty()
        && !t.is_empty()
        && f.chars()
            .default_case_fold()
            .eq(t.chars().default_case_fold())
}

fn invalid_name(name: &str) -> Option<&'static str> {
    if name.is_empty() || matches!(name, "." | "..") {
        return Some("名称为空或为保留路径组件");
    }
    if name
        .chars()
        .any(|c| c <= '\u{1f}' || "<>:\"/\\|?*".contains(c))
    {
        return Some("包含 Windows 禁用字符");
    }
    if name.ends_with([' ', '.']) {
        return Some("Windows 不支持名称尾部的空格或句点");
    }
    let stem = name
        .split('.')
        .next()
        .unwrap_or(name)
        .trim_end_matches(' ')
        .to_ascii_uppercase();
    if matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        || ["COM", "LPT"].iter().any(|prefix| {
            stem.strip_prefix(prefix).is_some_and(|s| {
                matches!(
                    s,
                    "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                )
            })
        })
    {
        return Some("Windows 设备保留名");
    }
    None
}
#[derive(Default)]
pub struct NameIndex {
    issues: BTreeMap<String, String>,
    groups: BTreeMap<(String, String), BTreeSet<String>>,
}
impl NameIndex {
    pub fn new(entries: impl IntoIterator<Item = (String, bool)>) -> Self {
        let mut index = Self::default();
        // Infer ancestors as well: a partial tree can contain a child without
        // its directory entry, but the directory name still exists.
        let mut paths = BTreeSet::new();
        for (path, _) in entries {
            let mut part = String::new();
            for name in path.split('/') {
                if !part.is_empty() {
                    part.push('/');
                }
                part.push_str(name);
                paths.insert(part.clone());
            }
        }
        for path in paths {
            let (parent, name) = path.rsplit_once('/').unwrap_or(("", &path));
            if let Some(reason) = invalid_name(name) {
                index.issues.insert(
                    path.clone(),
                    format!("名称兼容问题：{path}：{reason}；已暂停自动同步"),
                );
            }
            index
                .groups
                .entry((parent.into(), compatible_key(name)))
                .or_default()
                .insert(path);
        }
        for names in index.groups.values().filter(|names| names.len() > 1) {
            let message = format!("名称冲突：{} 在 Windows/macOS 上可能指向同一路径；已暂停这些条目及子目录的自动同步", names.iter().cloned().collect::<Vec<_>>().join(" 与 "));
            for path in names {
                index.issues.insert(path.clone(), message.clone());
            }
        }
        index
    }
    pub fn blocked(&self, path: &str) -> bool {
        self.check(path).is_err()
    }
    pub fn check(&self, path: &str) -> Result<(), String> {
        let mut parent = String::new();
        for name in path.split('/') {
            let part = if parent.is_empty() {
                name.into()
            } else {
                format!("{parent}/{name}")
            };
            if let Some(issue) = self.issues.get(&part) {
                return Err(issue.clone());
            }
            if let Some(reason) = invalid_name(name) {
                return Err(format!("名称兼容问题：{part}：{reason}；已暂停自动同步"));
            }
            if let Some(names) = self.groups.get(&(parent.clone(), compatible_key(name))) {
                if names.iter().any(|existing| existing != &part) {
                    return Err(format!(
                        "名称冲突：{part} 与 {}；已暂停自动同步",
                        names.iter().cloned().collect::<Vec<_>>().join(" 与 ")
                    ));
                }
            }
            parent = part;
        }
        Ok(())
    }
    /// Validate a target after the selected source leaves its sibling group.
    pub fn check_excluding(&self, path: &str, source: &str) -> Result<(), String> {
        let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
        if !parent.is_empty() { self.check(parent)?; }
        if let Some(reason) = invalid_name(name) {
            return Err(format!("名称兼容问题：{path}：{reason}"));
        }
        if let Some(group) = self.groups.get(&(parent.to_owned(), compatible_key(name))) {
            if let Some(other) = group.iter().find(|other| other.as_str() != source && other.as_str() != path) {
                return Err(format!("名称冲突：{path} 与 {other}"));
            }
        }
        Ok(())
    }
    pub fn issues(&self) -> &BTreeMap<String, String> {
        &self.issues
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn canonical_and_full_case_folding_collisions_keep_original_names() {
        assert_eq!(compatible_key("Straße"), "strasse");
        assert_eq!(compatible_key("cafe\u{301}"), "café");
        let index = NameIndex::new([
            ("A.txt".into(), false),
            ("a.txt".into(), false),
            ("Straße".into(), false),
            ("STRASSE".into(), false),
            ("café".into(), false),
            ("cafe\u{301}".into(), false),
            ("left/A.txt".into(), false),
            ("right/a.txt".into(), false),
        ]);
        for path in ["A.txt", "a.txt", "Straße", "STRASSE", "café", "cafe\u{301}"] {
            assert!(index.blocked(path), "{path}");
            assert!(index.issues().contains_key(path));
        }
        assert!(!index.blocked("left/A.txt"));
        assert!(!index.blocked("right/a.txt"));
        assert!(index.check("A.txt").unwrap_err().contains("a.txt"));
    }
    #[test]
    fn directory_collision_protects_descendants_and_new_children() {
        let index = NameIndex::new([("Music/song.txt".into(), false), ("music".into(), true)]);
        assert!(index.blocked("Music/song.txt"));
        assert!(index.blocked("music/new/subtree.txt"));
        assert!(!index.blocked("musical/song.txt"));
        assert!(index.check("Music").unwrap_err().contains("music"));
    }
    #[test]
    fn windows_invalid_components_block_subtrees_without_rewriting_names() {
        let index = NameIndex::new([
            ("safe".into(), true),
            ("CON.txt".into(), false),
            ("trailing.".into(), true),
            ("question?.txt".into(), false),
            ("space ".into(), false),
            ("COM¹.txt".into(), false),
        ]);
        for path in [
            "CON.txt",
            "trailing./x",
            "question?.txt",
            "space ",
            "COM¹.txt",
            "safe/LPT9.txt",
            "safe/control\u{1f}",
        ] {
            assert!(index.blocked(path), "{path}");
        }
        for path in ["safe/normal.txt", "console.txt", "COM0.txt", "文件.txt"] {
            assert!(!index.blocked(path), "{path}");
        }
    }
    #[test]
    fn case_only_rename_requires_same_parent_and_case_change() {
        assert!(case_only_rename("Music", "music"));
        assert!(case_only_rename("dir/Report.txt", "dir/report.txt"));
        assert!(case_only_rename("Straße", "STRASSE"));
        assert!(!case_only_rename("dir/A", "Dir/a"));
        assert!(!case_only_rename("same", "same"));
        assert!(!case_only_rename("café", "cafe\u{301}"));
    }
}
