//! 真实同步引擎的基础设施：本地扫描、基准版本表、变更判定。
//!
//! 这一层不依赖 NAS，可以独立测试。它解决的是原版里
//! `client/src/tasks/base_version_store.rs` + `file_base_versions` 表
//! 所负责的问题：
//!
//! > 怎么判断一个文件是"新增"、"修改"还是"删除"？
//!
//! 答案是维护一张**上次同步完成时的快照**（base version）。没有它，
//! 双向同步就无法区分"用户在 NAS 上删了"和"用户在本地新建了"，
//! 结果是把删除当成新增又传回去，删除永远不生效。
//!
//! 原版的表结构：
//!
//! ```sql
//! CREATE TABLE file_base_versions (
//!   local_root TEXT, remote_root TEXT,
//!   local_path TEXT, remote_path TEXT,
//!   server_version TEXT, content_version TEXT,
//!   updated_at INTEGER,
//!   PRIMARY KEY (local_root, remote_root, local_path)
//! );
//! ```

pub mod acceptance;
pub mod path_rules;
pub mod nas_remote;
pub mod remote;
pub(crate) mod recycle;
pub mod rename_types;
pub mod delta;
pub mod reconcile;
pub mod runner;
mod download_resume;
pub(crate) mod local_error;
pub(crate) mod retry;
pub(crate) mod mode_transition;
pub mod progress;
pub mod demand;
pub mod base;
pub mod crypt;
pub mod gateway;
pub mod wire;
pub mod client;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// 一条文件记录（本地扫描结果或基准表里的一行）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// 相对同步根的路径，始终用 `/` 分隔。
    pub path: String,
    pub size: u64,
    pub mtime_ms: i64,
    /// 目录标记。
    pub is_dir: bool,
}

/// 一次本地扫描的结果。
#[derive(Debug, Default, Clone)]
pub struct Snapshot {
    pub entries: BTreeMap<String, Entry>,
    /// 扫描期间被跳过的条目（过滤器命中、权限错误等）。
    pub skipped: Vec<(String, &'static str)>,
}

/// 把绝对路径转成相对同步根的 `/` 分隔路径。
pub fn relative_key(root: &Path, full: &Path) -> Option<String> {
    let rel = full.strip_prefix(root).ok()?;
    let mut s = String::new();
    for comp in rel.components() {
        use std::path::Component;
        match comp {
            Component::Normal(c) => {
                if !s.is_empty() {
                    s.push('/');
                }
                s.push_str(&c.to_string_lossy());
            }
            _ => return None,
        }
    }
    Some(s)
}

/// 递归扫描本地目录。
///
/// `filter` 收到的路径是相对同步根的 `/` 分隔串；返回 `Some(原因)` 即跳过。
/// 不会跟随符号链接（避免环与越界）。
pub fn scan_local<F>(root: &Path, mut filter: F) -> std::io::Result<Snapshot>
where
    F: FnMut(&str, Option<u64>) -> Option<&'static str>,
{
    let mut snap = Snapshot::default();
    if !root.exists() {
        return Ok(snap);
    }
    let mut stack: Vec<PathBuf> = vec![root.to_path_buf()];

    while let Some(dir) = stack.pop() {
        let rd = match std::fs::read_dir(&dir) {
            Ok(r) => r,
            Err(_) => {
                if let Some(k) = relative_key(root, &dir) {
                    snap.skipped.push((k, "unreadable"));
                }
                continue;
            }
        };
        for ent in rd.flatten() {
            let full = ent.path();
            let Some(key) = relative_key(root, &full) else {
                continue;
            };
            if key.is_empty() {
                continue;
            }
            let md = match std::fs::symlink_metadata(&full) {
                Ok(m) => m,
                Err(_) => {
                    snap.skipped.push((key, "stat"));
                    continue;
                }
            };
            // 符号链接不同步：既避免环，也避免把同步根之外的内容带进来。
            if md.file_type().is_symlink() {
                snap.skipped.push((key, "symlink"));
                continue;
            }
            let is_dir = md.is_dir();
            let size = if is_dir { 0 } else { md.len() };
            if let Some(reason) = filter(&key, if is_dir { None } else { Some(size) }) {
                snap.skipped.push((key, reason));
                continue;
            }
            let mtime_ms = md
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);

            snap.entries.insert(
                key.clone(),
                Entry {
                    path: key.clone(),
                    size,
                    mtime_ms,
                    is_dir,
                },
            );
            if is_dir {
                stack.push(full);
            }
        }
    }
    Ok(snap)
}

/// 一次变更加上它的方向。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    /// 基准里没有，现在有。
    Created(Entry),
    /// 基准里有，现在内容变了（大小或 mtime 不同）。
    Modified { before: Entry, now: Entry },
    /// 基准里有，现在没有了。
    Deleted(Entry),
}

/// 对比「上次快照」与「现在」，得出变更列表。
///
/// 这是双向同步能正确识别删除的关键：只有跟基准比，
/// 才知道一个文件是"消失了"而不是"从来没有过"。
pub fn diff(base: &BTreeMap<String, Entry>, now: &BTreeMap<String, Entry>) -> Vec<Change> {
    let mut out = Vec::new();
    for (k, cur) in now {
        match base.get(k) {
            None => out.push(Change::Created(cur.clone())),
            Some(old) => {
                let changed = old.size != cur.size
                    || old.mtime_ms != cur.mtime_ms
                    || old.is_dir != cur.is_dir;
                if changed {
                    out.push(Change::Modified {
                        before: old.clone(),
                        now: cur.clone(),
                    });
                }
            }
        }
    }
    for (k, old) in base {
        if !now.contains_key(k) {
            out.push(Change::Deleted(old.clone()));
        }
    }
    out
}

/// 一次同步的方向，决定如何处理某一侧的变更。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    TwoWay,
    UploadOnly,
    DownloadOnly,
}

/// 一条待执行的同步动作。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Upload(Entry),
    Download(Entry),
    /// 删除本地文件。
    DeleteLocal(Entry),
    /// 删除远端文件。
    DeleteRemote(Entry),
    /// 目录：本地建、远端建。
    MkDirLocal(Entry),
    MkDirRemote(Entry),
}

/// 把两侧的变更合成为动作列表。
///
/// 规则来自原版对三种模式的描述：
///
/// | 模式 | 本侧改动 | 对侧改动 |
/// | --- | --- | --- |
/// | 双向 | 推到对侧 | 拉到本侧，删除也同步 |
/// | 仅上传 | 推上去 | **不动**（删除保留） |
/// | 仅下载 | **不动**（删除保留） | 拉下来 |
/// 遗留：早期的纯函数规划器（当前生产链路未调用）。
///
/// **调用边界（L-10 复核，2026-12-30）**：`src/` 内没有对 `sync::plan` 的生产
/// 调用；`sync::runner` 只用 `reconcile::plan(mode, base, current)` 生成操作。
/// 本函数与其 `Change`/`Action` 类型保留历史用例与文档价值，修改前请先核对
/// 主链路确实不依赖它。
pub fn plan(
    mode: Mode,
    local_changes: &[Change],
    remote_changes: &[Change],
) -> Vec<Action> {
    let mut acts = Vec::new();

    let push_local = matches!(mode, Mode::TwoWay | Mode::UploadOnly);
    let pull_remote = matches!(mode, Mode::TwoWay | Mode::DownloadOnly);

    if push_local {
        for c in local_changes {
            match c {
                Change::Created(e) | Change::Modified { now: e, .. } => {
                    acts.push(if e.is_dir {
                        Action::MkDirRemote(e.clone())
                    } else {
                        Action::Upload(e.clone())
                    });
                }
                Change::Deleted(e) => {
                    // 仅上传模式下，本地删除不删远端（原版明确"保留"）。
                    if mode == Mode::TwoWay {
                        acts.push(Action::DeleteRemote(e.clone()));
                    }
                }
            }
        }
    }

    if pull_remote {
        for c in remote_changes {
            match c {
                Change::Created(e) | Change::Modified { now: e, .. } => {
                    acts.push(if e.is_dir {
                        Action::MkDirLocal(e.clone())
                    } else {
                        Action::Download(e.clone())
                    });
                }
                Change::Deleted(e) => {
                    if mode == Mode::TwoWay {
                        acts.push(Action::DeleteLocal(e.clone()));
                    }
                }
            }
        }
    }

    acts
}

#[cfg(test)]
mod tests {
    use super::*;

    fn e(path: &str, size: u64, mtime: i64) -> Entry {
        Entry {
            path: path.into(),
            size,
            mtime_ms: mtime,
            is_dir: false,
        }
    }

    fn d(path: &str) -> Entry {
        Entry {
            path: path.into(),
            size: 0,
            mtime_ms: 0,
            is_dir: true,
        }
    }

    fn snap(items: Vec<Entry>) -> BTreeMap<String, Entry> {
        items.into_iter().map(|x| (x.path.clone(), x)).collect()
    }

    #[test]
    fn detects_created_modified_deleted() {
        let base = snap(vec![
            e("keep.txt", 10, 100),
            e("mod.txt", 10, 100),
            e("gone.txt", 10, 100),
        ]);
        let now = snap(vec![
            e("keep.txt", 10, 100),
            e("mod.txt", 20, 200),
            e("new.txt", 5, 300),
        ]);
        let changes = diff(&base, &now);
        let kinds: Vec<&str> = changes
            .iter()
            .map(|c| match c {
                Change::Created(_) => "created",
                Change::Modified { .. } => "modified",
                Change::Deleted(_) => "deleted",
            })
            .collect();
        assert!(kinds.contains(&"created"));
        assert!(kinds.contains(&"modified"));
        assert!(kinds.contains(&"deleted"));
        assert_eq!(changes.len(), 3);
    }

    #[test]
    fn identical_snapshots_produce_no_changes() {
        let s = snap(vec![e("a", 1, 1)]);
        assert!(diff(&s, &s).is_empty());
    }

    /// 双向模式：本地删除要删远端。
    #[test]
    fn two_way_propagates_local_delete() {
        let local = vec![Change::Deleted(e("x.txt", 1, 1))];
        let acts = plan(Mode::TwoWay, &local, &[]);
        assert_eq!(acts, vec![Action::DeleteRemote(e("x.txt", 1, 1))]);
    }

    /// 仅上传模式：本地删除**不能**删远端（原版说"保留"）。
    #[test]
    fn upload_only_keeps_remote_on_local_delete() {
        let local = vec![Change::Deleted(e("x.txt", 1, 1))];
        let acts = plan(Mode::UploadOnly, &local, &[]);
        assert!(acts.is_empty(), "仅上传不应删除远端: {:?}", acts);
    }

    /// 仅下载模式：远端删除不能删本地。
    #[test]
    fn download_only_keeps_local_on_remote_delete() {
        let remote = vec![Change::Deleted(e("x.txt", 1, 1))];
        let acts = plan(Mode::DownloadOnly, &[], &remote);
        assert!(acts.is_empty(), "仅下载不应删除本地: {:?}", acts);
    }

    #[test]
    fn upload_only_ignores_remote_creations() {
        let remote = vec![Change::Created(e("nas.txt", 9, 9))];
        assert!(plan(Mode::UploadOnly, &[], &remote).is_empty());
    }

    #[test]
    fn download_only_ignores_local_creations() {
        let local = vec![Change::Created(e("pc.txt", 9, 9))];
        assert!(plan(Mode::DownloadOnly, &local, &[]).is_empty());
    }

    #[test]
    fn directories_become_mkdir() {
        let local = vec![Change::Created(d("newdir"))];
        let acts = plan(Mode::UploadOnly, &local, &[]);
        assert_eq!(acts, vec![Action::MkDirRemote(d("newdir"))]);
    }

    #[test]
    fn real_directory_scan() {
        let root = std::env::temp_dir().join("fn_scan_test");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("sub")).unwrap();
        std::fs::write(root.join("a.txt"), b"hello").unwrap();
        std::fs::write(root.join("sub/b.txt"), b"world!").unwrap();
        std::fs::write(root.join("skip.tmp"), b"x").unwrap();

        let snap = scan_local(&root, |p, _| {
            if p.ends_with(".tmp") {
                Some("extension")
            } else {
                None
            }
        })
        .unwrap();

        assert!(snap.entries.contains_key("a.txt"));
        assert!(snap.entries.contains_key("sub/b.txt"), "子目录文件要扫到");
        assert!(snap.entries.get("sub").map(|e| e.is_dir).unwrap_or(false));
        assert!(!snap.entries.contains_key("skip.tmp"), "过滤规则要生效");
        assert_eq!(snap.entries["a.txt"].size, 5);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn relative_key_uses_forward_slashes() {
        let root = Path::new("/data/sync");
        let full = Path::new("/data/sync/a/b/c.txt");
        assert_eq!(relative_key(root, full).as_deref(), Some("a/b/c.txt"));
        // 不在根下的路径返回 None
        assert_eq!(relative_key(root, Path::new("/other/x")), None);
    }
}

/// 执行一次真实同步的干跑：扫描本地目录、对比基准、给出动作列表。
///
/// 这是引擎的第一个可用形态——它真的读磁盘、真的比较，但**不**动网络。
/// 有了它，UI 可以显示"将会发生什么"，也为下一步接 NAS 传输打好基础。
pub struct DryRunReport {
    pub scanned: usize,
    pub skipped: usize,
    /// 与基准相比产生的本地变更。
    pub changes: Vec<Change>,
    pub actions: Vec<Action>,
}

impl DryRunReport {
    pub fn summary(&self) -> String {
        format!(
            "扫描 {} 个条目（跳过 {}），本地变更 {}，计划动作 {}",
            self.scanned,
            self.skipped,
            self.changes.len(),
            self.actions.len()
        )
    }
}

/// 对本地目录做一次扫描并与基准对比。
///
/// `remote_changes` 由调用方从 NAS 侧取得；为空时等同于"仅上传"。
pub fn dry_run<F>(
    mode: Mode,
    local_root: &Path,
    base: &BTreeMap<String, Entry>,
    remote_changes: &[Change],
    filter: F,
) -> std::io::Result<DryRunReport>
where
    F: FnMut(&str, Option<u64>) -> Option<&'static str>,
{
    let snap = scan_local(local_root, filter)?;
    let changes = diff(base, &snap.entries);
    let actions = plan(mode, &changes, remote_changes);
    Ok(DryRunReport {
        scanned: snap.entries.len(),
        skipped: snap.skipped.len(),
        changes,
        actions,
    })
}

#[cfg(test)]
mod dry_run_tests {
    use super::*;

    /// 端到端：建真实目录 → 扫描 → 首次同步（基准为空，应全部视为新增）→
    /// 写基准 → 再扫一次应无变更。
    #[test]
    fn first_sync_then_steady_state() {
        let root = std::env::temp_dir().join("fn_dryrun_test");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("docs")).unwrap();
        std::fs::write(root.join("notes.txt"), b"hello world").unwrap();
        std::fs::write(root.join("docs/report.md"), b"# report").unwrap();

        // 首次：基准为空
        let base = BTreeMap::new();
        let r1 = dry_run(Mode::UploadOnly, &root, &base, &[], |_, _| None).unwrap();
        assert_eq!(r1.scanned, 3, "两个文件 + 一个目录");
        assert_eq!(r1.actions.len(), 3, "全部视为新增");

        // 写基准，再来一次
        let snap = scan_local(&root, |_, _| None).unwrap();
        let r2 = dry_run(Mode::UploadOnly, &root, &snap.entries, &[], |_, _| None).unwrap();
        assert!(r2.changes.is_empty(), "稳态不应有变更: {:?}", r2.changes);
        assert!(r2.actions.is_empty());

        // 改了内容，应该只有这一处变更
        std::fs::write(root.join("notes.txt"), b"hello world!!").unwrap();
        let r3 = dry_run(Mode::UploadOnly, &root, &snap.entries, &[], |_, _| None).unwrap();
        assert_eq!(r3.changes.len(), 1, "{:?}", r3.changes);
        assert!(matches!(r3.changes[0], Change::Modified { .. }));

        // 删掉一个文件，双向模式要产生删除动作
        std::fs::remove_file(root.join("docs/report.md")).unwrap();
        let r4 = dry_run(Mode::TwoWay, &root, &snap.entries, &[], |_, _| None).unwrap();
        assert!(r4.actions.iter().any(|a| matches!(a, Action::DeleteRemote(_))));

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn report_summary_is_readable() {
        let r = DryRunReport {
            scanned: 5,
            skipped: 2,
            changes: vec![],
            actions: vec![],
        };
        let s = r.summary();
        assert!(s.contains("扫描 5"), "{}", s);
        assert!(s.contains("跳过 2"), "{}", s);
    }
}

#[cfg(test)]
mod scan_cli_test {
    use super::*;

    /// 供手工验证用：`FNSYNC_SCAN_DIR=/tmp/fntest cargo test scan_a_real_dir -- --nocapture`
    #[test]
    fn scan_a_real_dir() {
        let Ok(dir) = std::env::var("FNSYNC_SCAN_DIR") else {
            eprintln!("FNSYNC_SCAN_DIR 未设置，跳过");
            return;
        };
        let root = Path::new(&dir);
        let r = dry_run(
            Mode::TwoWay,
            root,
            &BTreeMap::new(),
            &[],
            |p, _| if p.ends_with(".tmp") { Some("extension") } else { None },
        )
        .expect("扫描应成功");
        eprintln!("{}", r.summary());
        for c in &r.changes {
            match c {
                Change::Created(e) => eprintln!("  + {}", e.path),
                Change::Modified { now, .. } => eprintln!("  ~ {}", now.path),
                Change::Deleted(e) => eprintln!("  - {}", e.path),
            }
        }
        assert!(r.scanned > 0, "真实目录应有条目");
    }
}
