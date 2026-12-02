//! Ported from xmlijian/fn-sync-linux-unofficial, generic src-tauri/src/tasks/watch.rs
//! (9c2a0d5, GPL-3.0). Modified 2026-12-02 to coalesce paths in bounded space,
//! propagate watcher loss and use the synchronous task scheduler.
use notify::{
    event::{ModifyKind, RenameMode},
    EventKind, RecommendedWatcher, RecursiveMode, Watcher,
};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

#[derive(Default)]
pub struct Changes {
    pub full: bool,
    pub paths: BTreeSet<PathBuf>,
    pub renames: Vec<(PathBuf, PathBuf)>,
}
pub struct LocalWatcher {
    _watcher: RecommendedWatcher,
    changes: Arc<Mutex<Changes>>,
}
impl LocalWatcher {
    pub fn start(root: &Path) -> notify::Result<Self> {
        let changes = Arc::new(Mutex::new(Changes::default()));
        let pending = changes.clone();
        let dir = root.to_path_buf();
        let mut watcher =
            notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
                let mut changes = pending.lock().unwrap();
                match res {
                    Ok(ev) if !ev.need_rescan() => {
                        if matches!(
                            ev.kind,
                            EventKind::Modify(ModifyKind::Name(RenameMode::Both))
                        ) && ev.paths.len() == 2
                        {
                            if let (Ok(from), Ok(to)) = (
                                ev.paths[0].strip_prefix(&dir),
                                ev.paths[1].strip_prefix(&dir),
                            ) {
                                if !from.as_os_str().is_empty()
                                    && !to.as_os_str().is_empty()
                                    && changes.renames.len() < 2048
                                {
                                    changes.renames.push((from.into(), to.into()));
                                }
                            }
                        }
                        // Structural events may already require a full scan;
                        // still retain subsequently observed explicit pairs.
                        if changes.full {
                            return;
                        }
                        match ev.kind {
                            EventKind::Access(_) => return,
                            EventKind::Create(_) | EventKind::Remove(_) | EventKind::Modify(_) => {
                                ()
                            }
                            _ => {
                                changes.full = true;
                                return;
                            }
                        }
                        if matches!(ev.kind, EventKind::Modify(ModifyKind::Name(_))) {
                            changes.full = true;
                        }
                        for path in ev.paths {
                            match path.strip_prefix(&dir) {
                                Ok(rel) if !rel.as_os_str().is_empty() => {
                                    changes.paths.insert(rel.to_owned());
                                }
                                _ => changes.full = true,
                            }
                            if changes.paths.len() >= 2048 {
                                changes.full = true;
                                break;
                            }
                        }
                    }
                    _ => changes.full = true,
                }
            })?;
        watcher.watch(root, RecursiveMode::Recursive)?;
        Ok(Self {
            _watcher: watcher,
            changes,
        })
    }
    pub fn take(&self) -> Changes {
        std::mem::take(&mut *self.changes.lock().unwrap())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nested_edit_seen_before_poll_interval() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir(temp.path().join("nested")).unwrap();
        let watcher = LocalWatcher::start(temp.path()).unwrap();
        std::fs::write(temp.path().join("nested/file"), "edit").unwrap();
        let start = std::time::Instant::now();
        loop {
            if watcher.take().paths.contains(Path::new("nested/file")) {
                break;
            }
            assert!(start.elapsed().as_secs() < 2);
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
    #[test]
    fn paired_case_rename_keeps_both_original_spellings() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(temp.path().join("Music"), "song").unwrap();
        let watcher = LocalWatcher::start(temp.path()).unwrap();
        std::fs::rename(temp.path().join("Music"), temp.path().join("music")).unwrap();
        let start = std::time::Instant::now();
        loop {
            let changes = watcher.take();
            if changes
                .renames
                .contains(&(PathBuf::from("Music"), PathBuf::from("music")))
            {
                assert!(changes.full);
                break;
            }
            assert!(
                start.elapsed().as_secs() < 2,
                "watcher discarded paired rename identity"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
}

#[cfg(test)]
mod scheduling_benchmark;
