use crate::model::*;

/// What one pass over a task changed.
#[derive(Default, Debug, Clone)]
pub struct PassSummary {
    pub uploaded: usize,
    pub downloaded: usize,
    pub meta: usize,
    pub deleted: usize,
    pub skipped: usize,
    pub failed: usize,
}

fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn push_logs(st: &mut State, new: Vec<LogEntry>) {
    st.logs.extend(new);
    // Sync Log Cleanup Rules: keep at most log_retention_count entries.
    let cap = st.settings.log_retention_count.clamp(100, 20_000);
    if st.logs.len() > cap {
        let drop = st.logs.len() - cap;
        st.logs.drain(0..drop);
    }
}

fn entry(task: &str, file: &str, action: &str, ok: bool, detail: &str) -> LogEntry {
    LogEntry {
        task_id: None,
        at: now_ms(),
        task: task.to_string(),
        file: file.to_string(),
        action: action.to_string(),
        ok,
        detail: detail.to_string(),
    }
}

/// Run one sync pass for a task.
///
/// Rules taken from the original's three mode descriptions:
///  * two-way: changes on either side are pushed to the other side.
///  * upload-only: only computer data goes up; a file deleted on the NAS is kept locally.
///  * download-only: only NAS data comes down; a file deleted locally is kept on the NAS.
///
/// With on-demand sync (`open_cloud`) on, a NAS file that was never opened is created
/// locally as a placeholder instead of being downloaded.
pub fn run_pass(st: &mut State, task_id: u32) -> PassSummary {
    let mut sum = PassSummary::default();
    let Some(idx) = st.tasks.iter().position(|t| t.id == task_id) else {
        return sum;
    };

    let mut task = st.tasks[idx].clone();
    let name = task.name.clone();
    let mode = task.mode;
    let open_cloud = task.open_cloud;
    let filter = task.filter.clone();

    let mut remote: Vec<(String, u64)> = task
        .remote
        .iter()
        .filter(|(p, _)| filter.exclude(p, None).is_none())
        .cloned()
        .collect();
    let mut local = task.local.clone();
    let mut logs: Vec<LogEntry> = Vec::new();

    // ---- computer -> NAS -------------------------------------------------
    if mode != Mode::DownloadOnly {
        for loc in local.clone() {
            if loc.placeholder {
                continue; // a placeholder has no content to upload yet
            }
            match remote.iter_mut().find(|(p, _)| *p == loc.path) {
                Some(slot) => {
                    if slot.1 != loc.size {
                        slot.1 = loc.size;
                        sum.uploaded += 1;
                        logs.push(entry(&name, &loc.path, "up", true, "changed"));
                    }
                }
                None => {
                    remote.push((loc.path.clone(), loc.size));
                    sum.uploaded += 1;
                    logs.push(entry(&name, &loc.path, "up", true, "created"));
                }
            }
        }
    }

    // ---- NAS -> computer -------------------------------------------------
    let remote_names: Vec<String> = remote.iter().map(|(p, _)| p.clone()).collect();
    if mode != Mode::UploadOnly {
        for (path, size) in remote.clone() {
            if filter.exclude(&path, Some(size)).is_some() {
                sum.skipped += 1;
                logs.push(entry(&name, &path, "skip", true, "filter rule"));
                continue;
            }
            match local.iter().position(|l| l.path == path) {
                Some(i) => {
                    if !local[i].placeholder && local[i].size != size {
                        local[i].size = size;
                        sum.downloaded += 1;
                        logs.push(entry(&name, &path, "dl", true, "changed"));
                    }
                }
                None => {
                    if open_cloud {
                        local.push(LocalFile {
                            path: path.clone(),
                            size,
                            placeholder: true,
                        });
                        sum.meta += 1;
                        logs.push(entry(&name, &path, "md", true, "placeholder"));
                    } else {
                        local.push(LocalFile {
                            path: path.clone(),
                            size,
                            placeholder: false,
                        });
                        sum.downloaded += 1;
                        logs.push(entry(&name, &path, "dl", true, "created"));
                    }
                }
            }
        }
    }

    // ---- deletions -------------------------------------------------------
    if mode == Mode::TwoWay {
        let keep: Vec<LocalFile> = local
            .iter()
            .filter(|l| remote_names.iter().any(|p| *p == l.path))
            .cloned()
            .collect();
        for gone in local.iter().filter(|l| !keep.iter().any(|k| k.path == l.path)) {
            sum.deleted += 1;
            logs.push(entry(&name, &gone.path, "del", true, "removed on NAS"));
        }
        local = keep;
    }

    task.local = local;
    task.remote = remote;
    task.is_init_sync = true;
    task.status = if sum.failed > 0 {
        Status::PartialSuccess
    } else {
        Status::Completed
    };
    st.tasks[idx] = task;
    push_logs(st, logs);
    sum
}

/// "Free Up Space": drop the local content, keep the placeholder.
pub fn free_up_space(st: &mut State, task_id: u32, path: &str) -> bool {
    let open_cloud = match st.tasks.iter().find(|t| t.id == task_id) {
        Some(t) => t.open_cloud,
        None => return false,
    };
    if !open_cloud {
        return false;
    }
    let name = st
        .tasks
        .iter()
        .find(|t| t.id == task_id)
        .map(|t| t.name.clone())
        .unwrap_or_default();
    let mut done = false;
    if let Some(task) = st.tasks.iter_mut().find(|t| t.id == task_id) {
        if let Some(f) = task.local.iter_mut().find(|f| f.path == path) {
            if !f.placeholder {
                f.placeholder = true;
                done = true;
            }
        }
    }
    if done {
        push_logs(st, vec![entry(&name, path, "free", true, "content removed")]);
    }
    done
}

/// Opening a placeholder fetches it (the original's createDemandWriter).
pub fn fetch_placeholder(st: &mut State, task_id: u32, path: &str) -> bool {
    let name = st
        .tasks
        .iter()
        .find(|t| t.id == task_id)
        .map(|t| t.name.clone())
        .unwrap_or_default();
    let mut done = false;
    if let Some(task) = st.tasks.iter_mut().find(|t| t.id == task_id) {
        if let Some(f) = task.local.iter_mut().find(|f| f.path == path) {
            if f.placeholder {
                f.placeholder = false;
                done = true;
            }
        }
    }
    if done {
        push_logs(st, vec![entry(&name, path, "dl", true, "fetched on open")]);
    }
    done
}

/// Deleting an on-demand task: downloaded files stay, undownloaded placeholders go.
pub fn delete_task_with_placeholders(st: &mut State, task_id: u32) -> (usize, usize) {
    let Some(pos) = st.tasks.iter().position(|t| t.id == task_id) else {
        return (0, 0);
    };
    let task = st.tasks.remove(pos);
    if !task.open_cloud {
        return (task.downloaded_count(), 0);
    }
    let kept = task.downloaded_count();
    let removed = task.placeholder_count();
    push_logs(
        st,
        vec![entry(
            &task.name,
            "",
            "del",
            true,
            &format!("task deleted: {} kept, {} placeholders removed", kept, removed),
        )],
    );
    (kept, removed)
}

/// A sample folder as it would look on a NAS, used for the demo tasks.
pub fn demo_remote() -> Vec<(String, u64)> {
    vec![
        ("Photos/2024/city.jpg".into(), 3_400_000),
        ("Photos/2024/river.jpg".into(), 2_850_000),
        ("Photos/2024/.thumbnails.db".into(), 40_960),
        ("Photos/notes.txt".into(), 2_048),
        ("Docs/budget.xlsx".into(), 184_320),
        ("Docs/report.pdf".into(), 1_240_000),
        ("Docs/draft.tmp".into(), 51_200),
        ("Video/trip.mp4".into(), 892_000_000),
        ("Music/track01.flac".into(), 48_300_000),
    ]
}

/// 初始状态。
///
/// 若设置了 `FNSYNC_DEMO_DIR`，任务会指向那个**真实目录**，
/// 界面上的「同步」按钮就会真的去读磁盘；否则用占位路径，
/// 按钮会明确提示目录不存在，而不是假装同步成功。
pub fn demo_state() -> State {
    let real_dir = std::env::var("FNSYNC_DEMO_DIR").ok().filter(|d| !d.is_empty());
    let mut st = State::default();
    st.connected = true;
    st.tasks.push(Task {
        id: 1,
        nas_id: 1,
        name: "Photos".into(),
        mode: Mode::TwoWay,
        nas_path: "/My Files/Photos".into(),
        pc_path: real_dir
            .clone()
            .unwrap_or_else(|| "/home/me/FNSync/Photos".into()),
        status: Status::Completed, run_intent: None,
        open_cloud: true,
        preserve_remote_originals: false, conflict_preference: Default::default(),
        cache_limit_mib: 0,
        is_init_sync: true,
        filter: Filter::default(),
        remote: demo_remote(),
        local: Vec::new(),
    });
    st.tasks.push(Task {
        id: 2,
        nas_id: 1,
        name: "Work Documents".into(),
        mode: Mode::DownloadOnly,
        nas_path: "/Team Files/Work".into(),
        pc_path: "/home/me/FNSync/Work".into(),
        status: Status::Paused, run_intent: None,
        open_cloud: false,
        preserve_remote_originals: false, conflict_preference: Default::default(),
        cache_limit_mib: 0,
        is_init_sync: false,
        filter: Filter {
            enable_ignore_ext: false,
            ignore_dotfiles: true,
            ..Filter::default()
        },
        remote: vec![
            ("contracts/signed.pdf".into(), 640_000),
            ("contracts/template.docx".into(), 92_000),
            ("2024/plan.md".into(), 12_400),
        ],
        local: Vec::new(),
    });
    run_pass(&mut st, 1);
    run_pass(&mut st, 2);
    if let Some(t) = st.tasks.iter_mut().find(|t| t.id == 2) {
        t.status = Status::Paused;
    }
    st
}
