//! 遗留：文本基准版本表（当前生产链路未调用本模块）。
//!
//! **调用边界（L-10 复核，2026-12-30）**：`BaseStore` 只在 `sync::base` 自身与其
//! 测试中被引用；`src/sync/runner.rs` 已改用 `sync::reconcile::{Ledger, Pair, Stamp}`
//! 与 `reconcile::plan` 记录并核对两侧状态，不再读写本模块的文本基准。保留本模块是
//! 为了旧格式与历史用例，勿据此改动生产行为。
//!
//! 基准版本表：记住「上次同步完成时两边长什么样」。
//!
//! 这是同步引擎能区分「新增」和「删除」的前提。没有它，双向同步会把
//! NAS 上的删除当成本地新增又传回去（见 `sync::plan` 的说明）。
//!
//! 存储格式刻意选了简单、可手查的文本而非 SQLite：
//! 每条记录一行 `path\tsize\tmtime_ms\tis_dir`，路径里的制表符与换行
//! 用百分号转义。这样调试时能直接 `cat`，也不会因为引入依赖而拖长构建。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::Entry;

/// 一个同步任务的基准快照。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BaseStore {
    entries: BTreeMap<String, Entry>,
    /// 这份基准对应的同步根与远端根，用于防止任务被改指向后误用旧基准。
    pub local_root: String,
    pub remote_root: String,
}

fn escape(s: &str) -> String {
    s.replace('%', "%25").replace('\t', "%09").replace('\n', "%0A")
}

fn unescape(s: &str) -> String {
    s.replace("%09", "\t").replace("%0A", "\n").replace("%25", "%")
}

impl BaseStore {
    pub fn new(local_root: impl Into<String>, remote_root: impl Into<String>) -> Self {
        Self {
            entries: BTreeMap::new(),
            local_root: local_root.into(),
            remote_root: remote_root.into(),
        }
    }

    pub fn entries(&self) -> &BTreeMap<String, Entry> {
        &self.entries
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// 首次同步时为空——此时 `plan` 会把所有远端文件都当成 Created，
    /// 这正是"全量下载"的语义。
    pub fn replace(&mut self, snap: &BTreeMap<String, Entry>) {
        self.entries = snap.clone();
    }

    pub fn to_text(&self) -> String {
        let mut out = String::new();
        out.push_str("# fn-sync base v1\n");
        out.push_str(&format!("local\t{}\n", escape(&self.local_root)));
        out.push_str(&format!("remote\t{}\n", escape(&self.remote_root)));
        for e in self.entries.values() {
            out.push_str(&format!(
                "{}\t{}\t{}\t{}\n",
                escape(&e.path),
                e.size,
                e.mtime_ms,
                if e.is_dir { 1 } else { 0 }
            ));
        }
        out
    }

    pub fn from_text(text: &str) -> Option<Self> {
        let mut it = text.lines();
        let header = it.next()?;
        if !header.starts_with("# fn-sync base v1") {
            return None;
        }
        let mut store = BaseStore::default();
        for line in it {
            if line.is_empty() {
                continue;
            }
            let mut parts = line.split('\t');
            match parts.next()? {
                "local" => store.local_root = unescape(parts.next()?),
                "remote" => store.remote_root = unescape(parts.next()?),
                path => {
                    let size: u64 = parts.next()?.parse().ok()?;
                    let mtime_ms: i64 = parts.next()?.parse().ok()?;
                    let is_dir = parts.next()? == "1";
                    let path = unescape(path);
                    store.entries.insert(
                        path.clone(),
                        Entry {
                            path,
                            size,
                            mtime_ms,
                            is_dir,
                        },
                    );
                }
            }
        }
        Some(store)
    }

    pub fn load(path: &Path) -> Option<Self> {
        let text = std::fs::read_to_string(path).ok()?;
        Self::from_text(&text)
    }

    /// 先写临时文件再 rename，避免掉电/崩溃留下半份基准。
    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, self.to_text())?;
        std::fs::rename(&tmp, path)
    }

    /// 该任务的基准文件路径（放在配置目录下，按任务 id 命名）。
    pub fn path_for(config_dir: &Path, task_id: u32) -> PathBuf {
        config_dir.join("base").join(format!("{}.db", task_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> BaseStore {
        let mut b = BaseStore::new("/home/u/FNSync", "/MyFiles");
        b.replace(
            &[
                (
                    "a.txt".to_string(),
                    Entry {
                        path: "a.txt".into(),
                        size: 5,
                        mtime_ms: 1234,
                        is_dir: false,
                    },
                ),
                (
                    "sub".to_string(),
                    Entry {
                        path: "sub".into(),
                        size: 0,
                        mtime_ms: 99,
                        is_dir: true,
                    },
                ),
            ]
            .into_iter()
            .collect(),
        );
        b
    }

    #[test]
    fn roundtrip_through_text() {
        let b = sample();
        let back = BaseStore::from_text(&b.to_text()).expect("应能解析");
        assert_eq!(back, b);
        assert_eq!(back.entries()["a.txt"].size, 5);
        assert!(back.entries()["sub"].is_dir);
    }

    #[test]
    fn rejects_foreign_format() {
        assert!(BaseStore::from_text("garbage\n").is_none());
        assert!(BaseStore::from_text("").is_none());
    }

    /// 路径里的制表符、换行、百分号必须能原样往返。
    #[test]
    fn escapes_awkward_paths() {
        let mut b = BaseStore::new("/r", "/rr");
        let weird = "a\tb\nc%25.txt";
        b.replace(
            &[(
                weird.to_string(),
                Entry {
                    path: weird.to_string(),
                    size: 1,
                    mtime_ms: 0,
                    is_dir: false,
                },
            )]
            .into_iter()
            .collect(),
        );
        let back = BaseStore::from_text(&b.to_text()).unwrap();
        assert!(back.entries().contains_key(weird), "{:?}", back.entries().keys());
    }

    #[test]
    fn save_and_load_roundtrip() {
        let dir = std::env::temp_dir().join("fn_base_test");
        let _ = std::fs::remove_dir_all(&dir);
        let path = BaseStore::path_for(&dir, 7);
        let b = sample();
        b.save(&path).unwrap();
        let loaded = BaseStore::load(&path).unwrap();
        assert_eq!(loaded, b);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn empty_store_parses() {
        let b = BaseStore::new("/l", "/r");
        let back = BaseStore::from_text(&b.to_text()).unwrap();
        assert!(back.is_empty());
        assert_eq!(back.local_root, "/l");
    }
}
