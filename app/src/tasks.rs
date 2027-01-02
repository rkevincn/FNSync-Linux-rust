//! Background task owners. GUI and CLI use the same verified transfer engine.
pub(crate) mod binding;

/// Freeze authenticated legacy identities before a successful login changes routes.
pub(crate) fn remember_account_bindings(account: &crate::session::Account, tasks: &[Task], config: &std::path::Path) -> Result<(), String> {
    let Ok(uid) = account.form.uid.parse::<i64>() else { return Ok(()); };
    if uid <= 0 || account.form.server_machine_id.is_empty() { return Ok(()); }
    for task in tasks.iter().filter(|task| task.nas_id == account.id) {
        let state = config.join("tasks").join(format!("task-{}", task.id));
        if !state.exists() { continue; }
        let root = binding::local_root(std::path::Path::new(&task.pc_path))?;
        binding::resolve(&state, task, &account.target, &root, &account.form.server_machine_id, uid)?;
    }
    Ok(())
}
#[cfg(test)]
pub(crate) mod connection_tests;
use crate::sync::{
    client::{AccountAuth, SyncClient},
    demand::DemandMount,
    nas_remote::NasRemote,
    remote::{RemoteEntry, ScanStats, SharedRemote},
    rename_types::{NameRecoveryAction, ObservedNameDecision, RenameOutcome, RepairSelection},
    runner::{Report, Runner, ScanTiming},
};
use crate::{
    model::{LocalFile, Mode, Status, Task},
    proto::addr::Target,
    task_activity::{Activity, WorkerPhase},
};
use std::{
    collections::{BTreeMap, HashMap},
    path::PathBuf,
    sync::{
        mpsc::{self, Receiver, Sender},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

pub enum Command {
    Recheck,
    ApproveRemoteDeletes(String),
    Pause,
    Resume,
    NamePolicyChanged,
    NameAction(NameTaskRequest, Sender<Result<NameTaskResponse, String>>),
    Reauthorize(Arc<AccountAuth>),
    OnDemand(bool),
    PreserveRemote(bool),
    CacheLimit(u64),
    Open(String),
    Desktop(crate::desktop_ipc::FileJob),
    Evict(String),
    ReleaseClean(Sender<Result<crate::cache_cleanup::Summary, String>>),
    Stop,
}

fn round_transport_failed(report: &Result<Report, String>) -> bool {
    match report {
        Err(error) => crate::netwatch::transient_transport_error(error),
        Ok(report) => report.errors.iter().any(|error| crate::netwatch::transient_transport_error(error)),
    }
}

/// H-18: the worker's exit classification. A failure that arrived while the
/// user was stopping the worker is an ordinary stop — but only when the
/// unmount and its cleanup completed without errors. A failure that arrived
/// while the task was paused keeps the pause intent instead of a hard exit.
fn classify_worker_exit(
    result: Result<(), String>,
    stopping: bool,
    cleanup_ok: bool,
    paused: bool,
) -> Result<(), String> {
    match (&result, stopping) {
        (Err(_), true) if cleanup_ok => Ok(()),
        (Err(error), _) if paused => Err(format!("已按暂停保留任务：{error}")),
        _ => result,
    }
}

fn round_transport_only(report: &Result<Report, String>) -> bool {
    match report {
        Err(error) => crate::netwatch::transient_transport_error(error),
        Ok(report) => report.failed > 0 && report.conflicts == 0 && !report.errors.is_empty()
            && report.blocked_remote_deletes.is_none() && !report.stale_remote_delete_approval
            && report.errors.iter().all(|error| crate::netwatch::transient_transport_error(error)),
    }
}

/// First-round timing of an ordinary task, written to the `startup-timing`
/// task log. Aggregates only: no path, file name, connection identity or address.
#[derive(serde::Serialize)]
struct StartupTiming {
    stages_ms: BTreeMap<&'static str, u64>,
    remote: ScanStats,
    /// A failed round still reports where its time went.
    round_completed: bool,
}

fn startup_timing(
    connection_ms: u64,
    load: Duration,
    timing: ScanTiming,
    first_check: Duration,
    round_completed: bool,
) -> StartupTiming {
    let ms = |value: Duration| value.as_millis().min(u64::MAX as u128) as u64;
    StartupTiming {
        stages_ms: [
            ("connect", connection_ms),
            ("load", ms(load)),
            ("local", ms(timing.local)),
            ("remote", ms(timing.remote)),
            ("first_check", ms(first_check)),
        ]
        .into_iter()
        .collect(),
        remote: timing.remote_stats,
        round_completed,
    }
}

/// A timing record carries aggregates only, never a path, name or identity.
fn log_startup_timing(
    log_sender: &mpsc::Sender<crate::model::LogEntry>,
    task: &Task,
    detail: String,
) {
    let _ = log_sender.send(crate::model::LogEntry {
        task_id: Some(task.id),
        at: crate::desktop_settings::now_ms(),
        task: task.name.clone(),
        file: String::new(),
        action: "startup-timing".into(),
        ok: true,
        detail,
    });
}

pub enum NameTaskRequest {
    Recheck,
    Repair(RepairSelection),
    Recover { from: String, action: NameRecoveryAction },
    PreviewAdoption(String),
    Adopt(ObservedNameDecision),
}

pub enum NameTaskResponse {
    Completed,
    RecheckQueued,
    Exported(PathBuf),
    Pending(String),
    NotSubmitted(String),
    AdoptionPreview(ObservedNameDecision),
}

fn execute_name_action(
    request: NameTaskRequest,
    runner: Option<&mut Runner>,
    demand: Option<&DemandMount>,
    remote: &SharedRemote,
) -> Result<NameTaskResponse, String> {
    if matches!(request, NameTaskRequest::Recheck) {
        return Ok(NameTaskResponse::RecheckQueued);
    }
    if let Some(mount) = demand {
        match request {
            NameTaskRequest::Recheck => unreachable!(),
            NameTaskRequest::Repair(selection) => mount.repair_name(&selection)?,
            NameTaskRequest::Recover { from, action } => mount.recover_name(&from, action)?,
            NameTaskRequest::PreviewAdoption(from) => {
                return mount.observed_name_decision(&from).map(NameTaskResponse::AdoptionPreview);
            }
            NameTaskRequest::Adopt(decision) => mount.adopt_observed_name_after_confirmation(&decision)?,
        }
        return Ok(NameTaskResponse::Completed);
    }
    let runner = runner.ok_or("同步任务尚未准备好，请稍后重试")?;
    let mut remote = remote.lock().map_err(|_| "同步连接锁不可用")?;
    match request {
        NameTaskRequest::Recheck => unreachable!(),
        NameTaskRequest::Repair(selection) => match runner.repair_name(remote.as_mut(), &selection)? {
            RenameOutcome::Verified(_) | RenameOutcome::LocalOnly => Ok(NameTaskResponse::Completed),
            RenameOutcome::Pending { detail, .. } => Ok(NameTaskResponse::Pending(detail)),
            RenameOutcome::NotSubmitted { reason, .. } => Ok(NameTaskResponse::NotSubmitted(reason.to_string())),
        },
        NameTaskRequest::Recover { from, action } => {
            runner.recover_name(remote.as_mut(), &from, action)?;
            Ok(NameTaskResponse::Completed)
        }
        NameTaskRequest::PreviewAdoption(_) | NameTaskRequest::Adopt(_) => {
            Err("采用 NAS 当前名称需要正在运行的按需挂载".into())
        }
    }
}

/// Files of a display-only snapshot, under the task's own filter.
fn displayed(snapshot: &BTreeMap<String, RemoteEntry>, filter: &crate::model::Filter) -> Vec<(String, u64)> {
    snapshot.iter()
        .filter(|(path, entry)| !entry.is_dir && filter.exclude(path, Some(entry.size)).is_none())
        .map(|(path, entry)| (path.clone(), entry.size))
        .collect()
}

pub struct Event {
    pub id: u32,
    pub status: Status,
    pub report: Result<Report, String>,
    pub stopped: bool,
    pub on_demand: bool,
}
fn round_status(report: &Result<Report, String>, previous: Status) -> Status {
    match report {
        Err(_) => Status::Failed,
        Ok(r) if r.blocked_remote_deletes.is_some() || r.stale_remote_delete_approval => Status::PartialSuccess,
        Ok(r) if r.failed > 0 || r.conflicts > 0 => Status::PartialSuccess,
        Ok(r) if r.uploaded > 0 || r.downloaded > 0 || r.deleted > 0 || !r.events.is_empty() => Status::Completed,
        // A successful check resolves a failed round even without file changes.
        // Partial outcomes can belong to paths outside this round's scan.
        Ok(_) if previous == Status::PartialSuccess => previous,
        Ok(_) => Status::Monitoring,
    }
}
fn round_status_with_power(report: &Result<Report, String>, previous: Status, transition: bool) -> Status {
    let network_only = round_transport_only(report);
    let busy = match report {
        Err(error) => crate::sync::local_error::waiting(error),
        Ok(report) => report.failed > 0 && report.conflicts == 0 && !report.errors.is_empty()
            && report.errors.iter().all(|error| crate::sync::local_error::waiting(error)),
    };
    if busy { return Status::Waiting; }
    let building = report.as_ref().err().is_some_and(|error| crate::sync::client::view_building(error));
    if building || transition && network_only { Status::Connecting } else { round_status(report, previous) }
}

fn resume_if_current(activity: &Mutex<Activity>, cancel: &crate::traffic::Cancellation) -> bool {
    let activity = activity.lock().unwrap();
    if activity.phase != WorkerPhase::Starting { return false; }
    cancel.resume();
    true
}
struct Worker {
    root: PathBuf,
    cancel: Arc<crate::traffic::Cancellation>,
    progress: crate::sync::progress::SharedTracker,
    tx: Sender<Command>,
    thread: Option<std::thread::JoinHandle<()>>,
    activity: Arc<Mutex<Activity>>,
    stopping: Arc<std::sync::atomic::AtomicBool>,
}
pub struct Manager {
    pub desktop: Arc<crate::desktop_ipc::Registry>,
    workers: HashMap<u32, Worker>,
    tx: Sender<Event>,
    rx: Receiver<Event>,
    log_tx: Sender<crate::model::LogEntry>,
    log_rx: Receiver<crate::model::LogEntry>,
    pending_events: Vec<Event>,
}
impl Default for Manager {
    fn default() -> Self {
        let (tx, rx) = mpsc::channel();
        let (log_tx, log_rx) = mpsc::channel();
        Self {
            desktop: Arc::default(),
            workers: HashMap::new(),
            tx,
            rx,
            log_tx,
            log_rx,
            pending_events: Vec::new(),
        }
    }
}
impl Manager {
    pub fn activity(&self, id: u32) -> Option<Activity> {
        self.workers.get(&id).map(|worker| worker.activity.lock().unwrap().clone())
    }
    pub(crate) fn display_status(&self, id: u32, saved: Status) -> Status {
        if self.progress_active(id) && !matches!(saved, Status::Pausing | Status::Paused | Status::AccountError | Status::SecurityCodeError)
            && self.workers.get(&id).is_some_and(|w| w.progress.lock().unwrap().busy()) {
            Status::Syncing
        } else { saved }
    }
    /// Read worker cancellation before displaying a cached progress snapshot.
    pub fn progress_active(&self, id: u32) -> bool {
        self.workers.get(&id).is_some_and(|worker| !worker.cancel.is_paused())
    }
    /// Read the task's shared transfer snapshots without touching local or FUSE paths.
    pub fn transfers(&self, id: u32) -> Vec<crate::sync::demand::TransferSnapshot> {
        self.workers.get(&id)
            .filter(|worker| !worker.cancel.is_paused())
            .map_or_else(Vec::new, |worker| worker.progress.lock().unwrap().snapshots(Instant::now()))
    }
    pub fn poll_logs(&self) -> Vec<crate::model::LogEntry> {
        self.log_rx.try_iter().collect()
    }
    #[cfg(test)]
    pub(crate) fn log_sender_for_test(&self) -> Sender<crate::model::LogEntry> {
        self.log_tx.clone()
    }
    pub fn contains(&self, id: u32) -> bool {
        self.workers.contains_key(&id)
    }
    pub fn active(&self) -> bool {
        !self.workers.is_empty()
    }

    pub fn shutdown_steps(&self) -> Vec<(u32, &'static str)> {
        self.workers.iter().map(|(id, worker)| (*id, worker.activity.lock().unwrap().step)).collect()
    }

    /// Ask every worker to stop while the UI remains visible. The worker
    /// completion events are reaped by `poll`, so callers can show shutdown
    /// progress instead of blocking in `Drop` behind a closed window.
    pub fn request_stop_all(&self) {
        for id in self.workers.keys() { let _ = self.send(*id, Command::Stop); }
    }
    pub fn poll(&mut self) -> Vec<Event> {
        let mut events = std::mem::take(&mut self.pending_events);
        events.extend(self.rx.try_iter());
        let finished: Vec<_> = self.workers.iter()
            .filter(|(_, worker)| worker.thread.as_ref().is_some_and(|thread| thread.is_finished()))
            .map(|(id, _)| *id).collect();
        for id in finished {
            let mut worker = self.workers.remove(&id).unwrap();
            if worker.thread.take().unwrap().join().is_err() {
                events.push(Event { id, status: Status::Failed, report: Err("同步线程异常退出，恢复数据已保留".into()),
                    stopped: true, on_demand: false });
            }
        }
        events.extend(self.rx.try_iter());
        let mut ready = Vec::new();
        for event in events {
            if event.stopped && self.workers.contains_key(&event.id) {
                self.pending_events.push(event);
            } else {
                ready.push(event);
            }
        }
        ready
    }
    pub fn send(&self, id: u32, c: Command) -> Result<(), String> {
        let worker = self.workers.get(&id).ok_or("任务尚未启动")?;
        if worker.stopping.load(std::sync::atomic::Ordering::Acquire) && !matches!(c, Command::Stop) {
            return Err("任务正在停止，请等待当前操作完成".into());
        }
        {
            let mut activity = worker.activity.lock().unwrap();
            match &c {
                Command::Stop => {
                    activity.begin(WorkerPhase::Stopping, "lifecycle.waitOperations");
                    worker.stopping.store(true, std::sync::atomic::Ordering::Release);
                }
                Command::Pause => {
                    if matches!(activity.phase, WorkerPhase::Pausing | WorkerPhase::Paused) { return Ok(()); }
                    activity.begin(WorkerPhase::Pausing, "lifecycle.waitOperations");
                }
                Command::Resume => match activity.phase {
                    WorkerPhase::Starting | WorkerPhase::Running => return Ok(()),
                    WorkerPhase::Paused => {
                        let restore = if activity.cloud { "task.phase.mount" } else { "task.phase.load" };
                        activity.begin(WorkerPhase::Starting, restore);
                    }
                    _ => return Err("任务正在结束当前操作，请稍后重试".into()),
                },
                Command::Recheck | Command::ApproveRemoteDeletes(_) => {
                    if activity.phase != WorkerPhase::Running { return Err("任务尚未准备好，请稍后重试".into()); }
                    if matches!(c, Command::ApproveRemoteDeletes(_)) && activity.cloud {
                        return Err("仅普通双向同步支持确认批量删除".into());
                    }
                    activity.begin(WorkerPhase::Starting, "task.phase.check");
                }
                _ => {}
            }
        }
        if matches!(c, Command::Stop) { worker.cancel.stop(); }
        if matches!(c, Command::Pause) { worker.cancel.pause(); }
        worker.tx
            .send(c)
            .map_err(|_| "任务已停止".into())
    }
    pub fn notify_name_policy_changed(&self) {
        for worker in self.workers.values() {
            let _ = worker.tx.send(Command::NamePolicyChanged);
        }
    }

    pub fn start(
        &mut self,
        task: Task,
        target: Target,
        mut auth: Arc<AccountAuth>,
        config: PathBuf,
    ) -> Result<(), String> {
        if let Some(activity) = self.activity(task.id) {
            return match activity.phase {
                WorkerPhase::Starting | WorkerPhase::Running => Ok(()),
                WorkerPhase::Paused => self.send(task.id, Command::Resume),
                _ => Err("任务正在结束当前操作，请稍后重试".into()),
            };
        }
        if task.open_cloud && task.mode == Mode::UploadOnly {
            return Err("仅上传任务不支持按需下载".into());
        }
        let path = std::path::Path::new(&task.pc_path);
        let name = path.file_name().ok_or("不能将文件系统根用作同步目录")?.to_os_string();
        let parent = path.parent().ok_or("本地同步目录缺少上级目录")?.to_path_buf();
        let state = config.join("tasks").join(format!("task-{}", task.id));
        for existing in self.workers.keys() {
            // Persistent task validation in UI handles stopped tasks as well.
            if *existing == task.id {
                return Err("任务重复".into());
            }
        }
        let (tx, rx) = mpsc::channel();
        let registry = self.desktop.clone();
        let worker_commands = tx.clone();
        let events = self.tx.clone();
        let log_sender = self.log_tx.clone();
        let id = task.id;
        let cancel = Arc::new(crate::traffic::Cancellation::default());
        let interrupt = cancel.clone();
        let progress = crate::sync::progress::SharedTracker::default();
        let task_progress = progress.clone();
        let activity = Arc::new(Mutex::new(Activity::new(task.open_cloud)));
        let worker_activity = activity.clone();
        let stopping = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let worker_stopping = stopping.clone();
        // The worker performs the root identity/creation and the task-level
        // lock acquisition itself, not the UI thread. It reports the resolved
        // canonical root before doing anything else; UI checks overlaps and
        // answers go/abort.
        let (ready_tx, ready_rx) = mpsc::channel::<Result<PathBuf, String>>();
        let (go_tx, go_rx) = mpsc::channel::<bool>();
        let accept_root = ready_rx;
        let thread = std::thread::spawn(move || {
            crate::traffic::bind(interrupt.clone());
            // Fixed order: mode -> runner -> cache; the lease lives for the
            // whole worker lifetime.
            let lease = match crate::sync::mode_transition::TaskLease::acquire(&state) {
                Ok(lease) => lease,
                Err(error) => { let _ = ready_tx.send(Err(error)); return; }
            };
            if let Err(error) = crate::sync::runner::private_directory(&state) {
                let _ = ready_tx.send(Err(error));
                return;
            }
            let root = (|| -> Result<PathBuf, String> {
                std::fs::create_dir_all(&parent).map_err(|e| e.to_string())?;
                let root = std::fs::canonicalize(&parent).map_err(|e| e.to_string())?.join(&name);
                if std::fs::symlink_metadata(&root).is_ok_and(|m| m.file_type().is_symlink()) {
                    return Err("本地同步根不能是符号链接".into());
                }
                Ok(root)
            })();
            let root = match root {
                Ok(root) => root,
                Err(error) => { let _ = ready_tx.send(Err(error)); return; }
            };
            if ready_tx.send(Ok(root.clone())).is_err() { return; }
            if !go_rx.recv().unwrap_or(false) { return; }
            let mut lease = lease;
            let mut ordinary_root = None;
            let mut runner: Option<Runner> = None;
            let mut watcher = None;
            let mut last_pass = Instant::now();
            let mut next_poll = Duration::from_secs(2);
            let mut demand: Option<DemandMount> = None;
            let mut cloud = task.open_cloud;
            let mut cache_limit = task.cache_limit_mib;
            let mut preserve_remote = task.preserve_remote_originals;
            let mut paused = false;
            let mut pause_error = None;
            let result = (|| -> Result<(), String> {
                events
                    .send(Event {
                        id,
                        status: Status::Connecting,
                        report: Ok(Report::default()),
                        stopped: false,
                        on_demand: cloud,
                    })
                    .ok();
                let connect_started = Instant::now();
                let mut login = auth.login()?;
                let binding = binding::resolve(&state, &task, &target, &root, login.nas_id(), login.uid())?;
                if !task.open_cloud {
                    // Provide the root only for a fresh task without ledger history.
                    if !state.join("ledger.json").exists() && !root.exists() {
                        std::fs::create_dir_all(&root).map_err(|e| e.to_string())?;
                    }
                    ordinary_root = Some(Runner::root_identity(&root)?);
                }
                let identity = binding.identity;
                let hints = crate::sync::client::ChangeHints::for_task(&state.join("connection.json"), &binding.connection_binding)?;
                let client = SyncClient::connect_task(login.clone(), task.nas_path.clone(), hints, task.mode, Some(identity.clone()))?;
                let notifications = client.changes();
                let mut adapter = NasRemote::new(client, task.filter.clone()).persist_stamps(state.join("remote-stamps.json"));
                adapter.set_name_policy_source(Default::default());
                crate::sync::remote::RemoteFs::set_demand_mode(&mut adapter, cloud);
                let remote: SharedRemote = Arc::new(Mutex::new(Box::new(adapter)));
                let mut connection_ms = connect_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                let mut force = true;
                let mut first_pass = true;
                // Timer expiry is served by ordinary pages; the complete walk
                // it defers is the very next pass of this same task.
                let mut anti_entropy = false;
                let mut continue_pages = false;
                let mut settled = Status::Monitoring;
                let mut was_blocked_by_deletions = false;
                let mut reconnect = false;
                let mut transport_failed = false;
                let mut approved_deletes = None;
                let mut net_gen = crate::netwatch::generation();
                loop {
                    if worker_stopping.load(std::sync::atomic::Ordering::Acquire) { break; }
                    if !paused && force && !interrupt.is_paused() && !crate::power::sleeping() {
                        // A wake or route change can arrive while paused, or
                        // just before Resume/Recheck bypasses the next timeout.
                        // Consume it only when this worker can actually reconnect.
                        let current_net = crate::netwatch::generation();
                        if current_net != net_gen {
                            net_gen = current_net;
                            reconnect = true;
                        }
                        let approval = approved_deletes.take();
                        'pass: {
                            let pass_started = Instant::now();
                            // Consume a saved page only once we actually attempt
                            // the next pass, not when another command wins the wait.
                            continue_pages = false;
                            if reconnect { worker_activity.lock().unwrap().begin(WorkerPhase::Starting, "task.phase.connect"); }
                            let activity_started = worker_activity.lock().unwrap().started;
                            if reconnect {
                                let connect_started = Instant::now();
                                // The old adapter retains journals and intent, but its
                                // stable connection ID must be free before registration.
                                remote.lock().map_err(|_| "同步连接锁不可用")?.retire_connection();
                                match auth.reconnect(&login).and_then(|next| {
                                    login = next;
                                    SyncClient::connect_task(login.clone(), task.nas_path.clone(), notifications.clone(), task.mode, Some(identity.clone()))
                                })
                                {
                                    Ok(c) => {
                                        notifications.rescan();
                                        let mut adapter = NasRemote::new(c, task.filter.clone())
                                            .persist_stamps(state.join("remote-stamps.json"));
                                        adapter.set_name_policy_source(Default::default());
                                        crate::sync::remote::RemoteFs::set_demand_mode(&mut adapter, cloud);
                                        *remote.lock().map_err(|_| "同步连接锁不可用")? =
                                            Box::new(adapter);
                                        connection_ms = connect_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                                        reconnect = false;
                                        if transport_failed { settled = Status::Monitoring; transport_failed = false; }
                                    }
                                    Err(e) => {
                                        // A failed reconnect is still a completed attempt.
                                        // Start its existing poll wait again instead of
                                        // remaining overdue on every idle queue timeout.
                                        last_pass = Instant::now();
                                        // The expired snapshot will schedule the walk
                                        // again after the connection is healthy.
                                        anti_entropy = false;
                                        worker_activity.lock().unwrap().finish_round(activity_started);
                                        events
                                            .send(Event {
                                                id,
                                                status: round_status_with_power(&Err(e.clone()), settled, crate::power::in_transition()),
                                                report: Err(e),
                                                stopped: false,
                                                on_demand: cloud,
                                            })
                                            .ok();
                                        force = false;
                                        break 'pass;
                                    }
                                }
                            }
                            if first_pass {
                                // A first screen may show the snapshot the previous run
                                // verified while this round verifies it. Only the round's
                                // own result reaches reconciliation.
                                let persisted = remote
                                    .lock()
                                    .ok()
                                    .and_then(|mut link| link.persisted_snapshot())
                                    .map(|snapshot| displayed(&snapshot, &task.filter));
                                events
                                    .send(Event {
                                        id,
                                        status: Status::Checking,
                                        report: Ok(Report { persisted_snapshot: persisted, ..Report::default() }),
                                        stopped: false,
                                        on_demand: cloud,
                                    })
                                    .ok();
                            }
                            if anti_entropy {
                                remote.lock().map_err(|_| "同步连接锁不可用")?.request_anti_entropy();
                            }
                            let round_started = Instant::now();
                            let mut load_ms = Duration::ZERO;
                            let r = (|| -> Result<Report, String> {
                                if cloud {
                                    let mounting = demand.is_none();
                                    if demand.is_none() {
                                        crate::sync::mode_transition::engine_gate(&state, &root, &identity, true)?;
                                        let mount = DemandMount::start_with_held_lock(
                                            &root,
                                            &state.join("cache"),
                                            remote.clone(),
                                            task.mode,
                                            preserve_remote,
                                            task_progress.clone(),
                                            |stage| worker_activity.lock().unwrap().startup_step(stage),
                                            match lease.take_cache_lock() {
                                                Some(lock) => Some(lock),
                                                None => Some(crate::sync::mode_transition::acquire_cache_lock(&state)?),
                                            },
                                            Some(crate::sync::mode_transition::MountContext {
                                                state: state.clone(),
                                                task_id: task.id,
                                                identity: identity.clone(),
                                                root: root.clone(),
                                            }),
                                        )?;
                                        mount.set_conflict_preference(task.conflict_preference)?;
                                        // Complete downloads use this task's
                                        // authenticated primary remote. They do
                                        // not register another NAS client.
                                        mount.set_log_sink(task.id, task.name.clone(), log_sender.clone())?;
                                        registry.register(task.id, &root, &mount.desktop, worker_commands.clone(), task.filter.clone());
                                        demand = Some(mount);
                                    }
                                    let mount = demand.as_ref().unwrap();
                                    worker_activity.lock().unwrap().startup_step("task.phase.firstCheck");
                                    mount.set_clean_limit(cache_limit.saturating_mul(1024 * 1024))?;
                                    let check_started = Instant::now();
                                    let d = mount.tick_with_checked(|| {
                                        worker_activity.lock().unwrap().finish_round(activity_started);
                                    })?;
                                    if mounting {
                                        let mut stats = mount.startup_stats()?;
                                        stats.stages_ms.insert("connect".into(), connection_ms);
                                        stats.stages_ms.insert("first_check".into(), check_started.elapsed().as_millis().min(u64::MAX as u128) as u64);
                                        if let Ok(detail) = serde_json::to_string(&stats) {
                                            log_startup_timing(&log_sender, &task, detail);
                                        }
                                    }
                                    let mut r = Report {
                                        uploaded: d.uploaded,
                                        downloaded: d.downloaded,
                                        deleted: d.deleted,
                                        conflicts: d.conflicts,
                                        failed: d.failed,
                                        wire_bytes: d.wire_bytes,
                                        delta_saved_bytes: d.delta_saved_bytes,
                                        errors: d.errors,
                                        events: d.events,
                                        operation_logs: d.operation_logs,
                                        name_issues: d.name_issues,
                                        cache_usage: Some(mount.cache_usage()?),
                                        ..Report::default()
                                    };
                                    r.local = mount
                                        .entries()
                                        .into_iter()
                                        .map(|(path, size, placeholder)| LocalFile {
                                            path,
                                            size,
                                            placeholder,
                                        })
                                        .collect();
                                    r.remote =
                                        r.local.iter().map(|f| (f.path.clone(), f.size)).collect();
                                    Ok(r)
                                } else {
                                    if runner.is_none() {
                                        crate::sync::mode_transition::engine_gate(&state, &root, &identity, false)?;
                                        worker_activity.lock().unwrap().startup_step("task.phase.load");
                                        let load_started = Instant::now();
                                        let current_root = Runner::root_identity(&root)?;
                                        if ordinary_root.is_some_and(|saved| current_root != saved) {
                                            return Err("本地同步根目录已被移动或替换".into());
                                        }
                                        ordinary_root = Some(current_root);
                                        if std::env::var_os("FNSYNC_DISABLE_WATCH").is_none() {
                                            watcher = crate::watch::LocalWatcher::start(&root).ok();
                                        }
                                        let runner_lock = match lease.take_runner_lock() {
                                            Some(lock) => lock,
                                            None => crate::sync::mode_transition::acquire_runner_lock(&state)?,
                                        };
                                        let mut created = Runner::new_with_lock(
                                            &root, &state, identity.clone(), task.mode, task.filter.clone(), runner_lock,
                                        )?;
                                        created.set_name_policy_source(Default::default());
                                        created.set_log_sink(task.id, task.name.clone(), log_sender.clone());
                                        runner = Some(created);
                                        load_ms = load_started.elapsed();
                                    }
                                    let runner = runner.as_mut().unwrap();
                                    if let Some(plan_id) = approval {
                                        runner.approve_remote_deletes_once(plan_id);
                                    }
                                    worker_activity.lock().unwrap().startup_step("task.phase.check");
                                    runner.set_progress(task_progress.clone());
                                    runner.set_preserve_remote_originals(preserve_remote);
                                    runner.set_conflict_preference(task.conflict_preference);
                                    runner.run_with_checked(
                                        remote.lock().map_err(|_| "同步连接锁不可用")?.as_mut(),
                                        || { worker_activity.lock().unwrap().finish_round(activity_started); },
                                    )
                                }
                            })();
                            if first_pass {
                                // Written whether or not the round succeeded. It is a
                                // measurement record and never replaces the round's result.
                                if let Some(timing) =
                                    runner.as_ref().and_then(|runner| runner.scan_timing())
                                {
                                    let detail = startup_timing(
                                        connection_ms,
                                        load_ms,
                                        timing,
                                        round_started.elapsed(),
                                        r.is_ok(),
                                    );
                                    if let Ok(detail) = serde_json::to_string(&detail) {
                                        log_startup_timing(&log_sender, &task, detail);
                                    }
                                }
                            }
                            if interrupt.is_paused() {
                                pause_error = match r {
                                    Err(error) if crate::sync::client::unconfirmed_publication(&error) => Some(error),
                                    Ok(report) => report.errors.into_iter().find(|error|
                                        crate::sync::client::unconfirmed_publication(error)),
                                    _ => None,
                                };
                                force = false;
                                break 'pass;
                            }
                            let previous = if was_blocked_by_deletions { Status::Monitoring } else { settled };
                            let status = round_status_with_power(&r, previous, crate::power::in_transition());
                            was_blocked_by_deletions = r.as_ref().is_ok_and(|report| {
                                report.blocked_remote_deletes.is_some() || report.stale_remote_delete_approval
                            });
                            worker_activity.lock().unwrap().finish_round(activity_started);
                            settled = status;
                            transport_failed = round_transport_only(&r);
                            first_pass = false;
                            // Business/local failures do not invalidate the shared
                            // account channel. HTTP requests retry independently;
                            // only the adapter's connection state retires sibling watches.
                            reconnect = remote.lock().map_or(true, |link| link.needs_reconnect())
                                || round_transport_failed(&r);
                            if reconnect { runner = None; watcher = None; }
                            let r_needs_pages = r.as_ref().is_err_and(|error|
                                crate::sync::client::event_pages_pending(error));
                            let elapsed = pass_started.elapsed();
                            last_pass = Instant::now();
                            next_poll = if cloud {
                                elapsed.max(Duration::from_secs(2)).min(Duration::from_secs(60))
                            } else {
                                Duration::from_secs(30)
                            };
                            // A walk that failed or was cancelled is owed
                            // again only once an ordinary round defers a new one.
                            if let Ok(mut link) = remote.lock() {
                                anti_entropy = link.take_anti_entropy_due();
                                let saved = link.take_feed_continuation();
                                continue_pages = saved && r_needs_pages;
                            } else {
                                anti_entropy = false;
                            }
                            // A durable page with more work is progress. Avoid
                            // emitting a failure toast and log entry for each page.
                            events.send(Event {
                                id,
                                status: if continue_pages { Status::Checking } else { status },
                                report: if continue_pages { Ok(Report::default()) } else { r },
                                stopped: false,
                                on_demand: cloud,
                            }).ok();
                            force = false;
                        }
                    }
                    // Service queued pause/stop commands before continuing an
                    // incomplete view. No new thread or parallel scanner.
                    let resume_pages = continue_pages && !paused && !interrupt.is_paused() && !crate::power::sleeping();
                    let wait = if resume_pages { Duration::from_millis(10) } else { Duration::from_millis(250) };
                    let command = rx.recv_timeout(wait);
                    if worker_stopping.load(std::sync::atomic::Ordering::Acquire) { break; }
                    match command {
                        Ok(Command::Stop) => break,
                        Ok(Command::Pause) => {
                            approved_deletes = None;
                            paused = true;
                            runner = None;
                            watcher = None;
                            if let Some(mut m) = demand.take() {
                                crate::traffic::finish_cleanup(|| m.stop_with_progress(|stage| {
                                    worker_activity.lock().unwrap().cleanup_step(stage);
                                }))?;
                            }
                            worker_activity.lock().unwrap().begin(WorkerPhase::Paused, "sync.status.paused");
                            events
                                .send(Event {
                                    id,
                                    status: Status::Paused,
                                    report: pause_error.take().map_or_else(|| Ok(Report::default()), Err),
                                    stopped: false,
                                    on_demand: cloud,
                                })
                                .ok();
                        }
                        Ok(Command::NamePolicyChanged) => {
                            force = !paused;
                        }
                        Ok(Command::NameAction(request, reply)) => {
                            if paused || interrupt.is_paused() {
                                let _ = reply.send(Err("任务已暂停".into()));
                                continue;
                            }
                            let refresh = !matches!(&request, NameTaskRequest::PreviewAdoption(_));
                            let result = execute_name_action(request, runner.as_mut(), demand.as_ref(), &remote);
                            let _ = reply.send(result);
                            force = refresh;
                        }
                        Ok(Command::Reauthorize(updated)) => {
                            auth = updated;
                            reconnect = true;
                            force = !paused;
                        }
                        Ok(Command::Resume) => {
                            if !resume_if_current(&worker_activity, &interrupt) { continue; }
                            runner = None;
                            watcher = None;
                            paused = false;
                            reconnect |= remote.lock().map_or(true, |link| link.needs_reconnect());
                            if reconnect { auth.retry_transport_failure()?; }
                            force = true;
                            first_pass = true;
                            worker_activity.lock().unwrap().startup_step(if cloud { "task.phase.cache" } else { "task.phase.load" });
                        }
                        Ok(Command::ApproveRemoteDeletes(plan_id)) => {
                            if !paused && !interrupt.is_paused() && !cloud {
                                approved_deletes = Some(plan_id);
                                force = true;
                            }
                        }
                        Ok(Command::Recheck) => {
                            if paused || interrupt.is_paused() { continue; }
                            auth.retry_transport_failure()?;
                            remote.lock().map_err(|_| "同步连接锁不可用")?.clear_scan_retries();
                            if let Some(mount) = &demand { mount.clear_retries()?; }
                            worker_activity.lock().unwrap().begin(WorkerPhase::Starting, if cloud { "task.phase.firstCheck" } else { "task.phase.check" });
                            runner = None;
                            watcher = None;
                            first_pass = true;
                            force = true;
                        }
                        Ok(Command::CacheLimit(mib)) => {
                            cache_limit = mib;
                            force = true;
                        }
                        Ok(Command::PreserveRemote(enable)) => {
                            approved_deletes = None;
                            if let Some(mut mount) = demand.take() {
                                mount.stop()?;
                            }
                            preserve_remote = enable;
                            force = !paused;
                        }
                        Ok(Command::OnDemand(enable)) => {
                            approved_deletes = None;
                            // Switching must pass the same handover gate as a new
                            // worker. Ordinary->demand checks ordinary pending work;
                            // demand->ordinary requires a completed stop/export first.
                            if enable {
                                if let Err(error) = crate::sync::mode_transition::engine_gate(&state, &root, &identity, true) {
                                    events.send(Event {
                                        id, status: Status::Failed, report: Err(error),
                                        stopped: false, on_demand: cloud,
                                    }).ok();
                                    continue;
                                }
                            }
                            if enable && task.mode == Mode::UploadOnly {
                                events
                                    .send(Event {
                                        id,
                                        status: Status::Failed,
                                        report: Err("仅上传任务不支持按需下载".into()),
                                        stopped: false,
                                        on_demand: cloud,
                                    })
                                    .ok();
                                continue;
                            }
                            if !enable {
                                if let Some(m) = &demand {
                                    for (p, _, placeholder) in m.entries() {
                                        if placeholder {
                                            m.hydrate(&p)?;
                                        }
                                    }
                                }
                                if let Some(mut m) = demand.take() {
                                    m.stop()?;
                                }
                                if let Err(error) = crate::sync::mode_transition::engine_gate(&state, &root, &identity, false) {
                                    cloud = enable;
                                    force = !paused;
                                    let _ = events.send(Event {
                                        id, status: Status::Failed, report: Err(error),
                                        stopped: false, on_demand: cloud,
                                    });
                                    continue;
                                }
                                ordinary_root = None;
                            }
                            runner = None;
                            watcher = None;
                            cloud = enable;
                            worker_activity.lock().unwrap().cloud = cloud;
                            force = !paused;
                            if paused {
                                let _ = events.send(Event {
                                    id, status: Status::Paused, report: Ok(Report::default()),
                                    stopped: false, on_demand: cloud,
                                });
                            }
                        }
                        Ok(Command::Desktop(job)) => {
                            job.run(demand.as_ref());
                            force = !paused;
                        }
                        Ok(Command::Open(p)) => {
                            let r = demand.as_ref().ok_or_else(|| "按需挂载已停止".to_owned()).and_then(|m| {
                                if !crate::sync::remote::valid_relative(&p) {
                                    return Err("无效的文件路径".into());
                                }
                                m.hydrate(&p)?;
                                std::process::Command::new("xdg-open").arg(root.join(&p))
                                    .spawn().map(|_| ()).map_err(|e| e.to_string())
                            });
                            if let Err(e) = r {
                                events
                                    .send(Event {
                                        id,
                                        status: Status::PartialSuccess,
                                        report: Err(e),
                                        stopped: false,
                                        on_demand: cloud,
                                    })
                                    .ok();
                            }
                            force = true;
                        }
                        Ok(Command::Evict(p)) => {
                            if let Some(m) = &demand {
                                if let Err(e) = m.evict(&p) {
                                    events
                                        .send(Event {
                                            id,
                                            status: Status::PartialSuccess,
                                            report: Err(e),
                                            stopped: false,
                                            on_demand: cloud,
                                        })
                                        .ok();
                                }
                            }
                            force = true;
                        }
                        Ok(Command::ReleaseClean(reply)) => {
                            let result = demand.as_ref().ok_or_else(|| "任务当前没有活动按需挂载，缓存已保留".to_string())
                                .and_then(DemandMount::release_clean);
                            let _ = reply.send(result);
                            force = !paused;
                        }
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            if paused || interrupt.is_paused() || crate::power::sleeping() { continue; }
                            if crate::netwatch::generation() != net_gen {
                                force = true;
                                continue;
                            }
                            let remote_changes = notifications.take();
                            let remote_dirty = !remote_changes.is_empty();
                            if let Some(mount) = &demand { mount.notify_changes(&remote_changes)?; }
                            let changes = watcher.as_ref().map(crate::watch::LocalWatcher::take);
                            let dirty = changes.as_ref().is_some_and(|c| c.full || !c.paths.is_empty());
                            if let (Some(r), Some(c)) = (&mut runner, changes.as_ref()) { r.invalidate(c); }
                            if changes.as_ref().is_some_and(|c| c.full) {
                                // Invalidate already forces a complete local walk.
                                // Keep the runner and its explicit rename pairs
                                // even when the filesystem watch needs replacing.
                                watcher = crate::watch::LocalWatcher::start(&root).ok();
                            }
                            let poll = if cloud || watcher.is_none() {
                                next_poll
                            } else {
                                Duration::from_secs(30)
                            };
                            let due = last_pass.elapsed() >= poll;
                            force = dirty || remote_dirty || due || anti_entropy || resume_pages;
                        }
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
                if let Some(mut m) = demand.take() {
                    crate::traffic::finish_cleanup(|| m.stop_with_progress(|stage| {
                        worker_activity.lock().unwrap().cleanup_step(stage);
                    }))?;
                }
                Ok(())
            })();
            let cleanup_ok = if let Some(mut m) = demand.take() {
                crate::traffic::finish_cleanup(|| m.stop_with_progress(|stage| {
                    worker_activity.lock().unwrap().cleanup_step(stage);
                })).is_ok()
            } else {
                true
            };
            // H-18: a failure that arrived while the user was stopping the
            // worker is an ordinary stop, not a task failure — but only when
            // the unmount and its cleanup completed without errors. A failure
            // that arrived while the task was paused keeps the pause intent.
            let result = classify_worker_exit(result,
                worker_stopping.load(std::sync::atomic::Ordering::Acquire),
                cleanup_ok,
                interrupt.is_paused());
            events
                .send(Event {
                    id,
                    status: if result.is_ok() {
                        Status::Paused
                    } else {
                        Status::Failed
                    },
                    report: result.map(|_| Report::default()),
                    stopped: true,
                    on_demand: cloud,
                })
                .ok();
        });
        let root = match accept_root.recv_timeout(Duration::from_secs(10)) {
            Ok(Ok(root)) => root,
            Ok(Err(error)) => return Err(error),
            Err(_) => return Err("任务启动准备超时".into()),
        };
        if let Some(worker) = self.workers.values().find(|worker| {
            root.starts_with(&worker.root) || worker.root.starts_with(&root)
        }) {
            let _ = worker;
            let _ = go_tx.send(false);
            let _ = thread.join();
            return Err("同步任务的本地目录不能重叠".into());
        }
        if go_tx.send(true).is_err() {
            return Err("任务启动准备失败".into());
        }
        self.workers.insert(
            id,
            Worker {
                root,
                cancel,
                progress,
                tx,
                thread: Some(thread),
                activity,
                stopping,
            },
        );
        Ok(())
    }
}
impl Drop for Manager {
    fn drop(&mut self) {
        self.request_stop_all();
        for (_, mut w) in self.workers.drain() {
            if let Some(t) = w.thread.take() {
                let _ = t.join();
            }
        }
    }
}

pub fn validate_tasks(task: &Task, tasks: &[Task]) -> Result<(), String> {
    validate_tasks_with_network_policy(task, tasks, true)
}

pub fn validate_tasks_with_network_policy(task: &Task, tasks: &[Task], reject_network_mounts: bool) -> Result<(), String> {
    let mountinfo = if reject_network_mounts {
        Some(std::fs::read_to_string("/proc/self/mountinfo")
            .map_err(|error| format!("无法检查本地挂载类型：{error}"))?)
    } else { None };
    validate_tasks_with_mountinfo(task, tasks, reject_network_mounts, mountinfo.as_deref())
}

fn validate_tasks_with_mountinfo(task: &Task, tasks: &[Task], reject_network_mounts: bool, mountinfo: Option<&str>) -> Result<(), String> {
    if task.pc_path.trim().is_empty() {
        return Err("本地目录不能为空".into());
    }
    let path = PathBuf::from(&task.pc_path);
    if !path.is_absolute() {
        return Err("本地同步目录必须是绝对路径".into());
    }
    let path = resolved_local_root(&path)?;
    if path == PathBuf::from("/") {
        return Err("不能将文件系统根目录用作同步目录".into());
    }
    if reject_network_mounts {
        let mountinfo = mountinfo.ok_or("本地挂载类型信息不可用")?;
        if let Some(fs_type) = mount_filesystem_for_path(&path, mountinfo).filter(|kind| is_network_filesystem(kind)) {
            return Err(format!("网络挂载（{fs_type}）不能作为本地同步目录，请在设置中关闭此限制或选择本机磁盘目录"));
        }
    }
    if task.nas_path.ends_with('/') || !task.nas_path.starts_with('/') {
        return Err("NAS目录须为 /volN/UID/共享目录 形式，末尾不要加 /".into());
    }
    if task.open_cloud && task.mode == Mode::UploadOnly {
        return Err("按需同步需要双向或仅下载模式".into());
    }
    for t in tasks.iter().filter(|t| t.id != task.id) {
        let other = resolved_local_root(std::path::Path::new(&t.pc_path))?;
        if path.starts_with(&other) || other.starts_with(&path) {
            return Err("同步任务的本地目录不能重叠".into());
        }
    }
    Ok(())
}

fn decode_mount_field(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\\' && index + 3 < bytes.len()
            && bytes[index + 1..index + 4].iter().all(u8::is_ascii_digit) {
            let octal = (bytes[index + 1] - b'0') * 64 + (bytes[index + 2] - b'0') * 8 + (bytes[index + 3] - b'0');
            decoded.push(octal);
            index += 4;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

fn mount_filesystem_for_path(path: &std::path::Path, mountinfo: &str) -> Option<String> {
    mountinfo.lines().filter_map(|line| {
        let (before, after) = line.split_once(" - ")?;
        let fields: Vec<_> = before.split_ascii_whitespace().collect();
        let mountpoint = std::path::PathBuf::from(decode_mount_field(*fields.get(4)?));
        if !path.starts_with(&mountpoint) { return None; }
        after.split_ascii_whitespace().next().map(|fs| (mountpoint.components().count(), fs.to_owned()))
    }).max_by_key(|(depth, _)| *depth).map(|(_, fs)| fs)
}

pub(crate) fn is_network_filesystem(fs_type: &str) -> bool {
    matches!(fs_type,
        "cifs" | "smbfs" | "smb3" | "nfs" | "nfs4" | "9p" | "davfs" | "davfs2" | "curlftpfs"
        | "fuse.sshfs" | "fuse.davfs2" | "fuse.rclone" | "fuse.fnsync" | "fuse.fnsync-demand")
}

/// Resolve existing symlinks before comparing roots, including new folders
/// whose final components have not been created yet.
fn resolved_local_root(path: &std::path::Path) -> Result<PathBuf, String> {
    let mut ancestor = path.to_path_buf();
    let mut missing = Vec::new();
    let mut resolved = loop {
        match std::fs::canonicalize(&ancestor) {
            Ok(path) => break path,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let part = ancestor.components().next_back().ok_or("本地同步目录无效")?;
                missing.push(part.as_os_str().to_owned());
                if !ancestor.pop() { return Err("本地同步目录无效".into()); }
            }
            Err(error) => return Err(error.to_string()),
        }
    };
    for part in missing.into_iter().rev() {
        if part == ".." { resolved.pop(); } else if part != "." { resolved.push(part); }
    }
    Ok(resolved)
}

pub fn next_id(tasks: &[Task]) -> Result<u32, String> {
    let marker = crate::session::state_path("next-task-id");
    let stored = match std::fs::read_to_string(&marker) {
        Ok(s) => s.trim().parse::<u32>().map_err(|_| "任务ID记录损坏")?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => return Err(e.to_string()),
    };
    let mut max = stored.max(tasks.iter().map(|t| t.id).max().unwrap_or(0));
    if let Ok(entries) = std::fs::read_dir(crate::session::config_dir().join("tasks")) {
        for entry in entries.flatten() {
            if let Some(id) = entry
                .file_name()
                .to_str()
                .and_then(|n| n.strip_prefix("task-"))
                .and_then(|n| n.parse::<u32>().ok())
            {
                max = max.max(id);
            }
        }
    }
    let id = max.checked_add(1).ok_or("任务ID已耗尽")?;
    crate::sync::runner::atomic_write(&marker, id.to_string().as_bytes())?;
    Ok(id)
}

#[cfg(test)]
pub(crate) mod control_test_support {
    pub fn emit(manager: &super::Manager, event: super::Event) {
        manager.tx.send(event).unwrap();
    }
    pub fn worker(manager: &mut super::Manager, phase: super::WorkerPhase, cloud: bool)
        -> (super::Receiver<super::Command>, super::Sender<()>)
    {
        let (tx, commands) = super::mpsc::channel();
        let (release, wait) = super::mpsc::channel();
        let cancel = super::Arc::new(crate::traffic::Cancellation::default());
        if matches!(phase, super::WorkerPhase::Paused | super::WorkerPhase::Pausing) { cancel.pause(); }
        manager.workers.insert(7, super::Worker { root: super::PathBuf::new(), cancel,
            progress: Default::default(), tx, thread: Some(std::thread::spawn(move || { let _ = wait.recv(); })),
            activity: super::Arc::new(super::Mutex::new(super::Activity { phase, ..super::Activity::new(cloud) })),
            stopping: super::Arc::new(std::sync::atomic::AtomicBool::new(phase == super::WorkerPhase::Stopping)) });
        (commands, release)
    }
}

#[cfg(test)]
mod progress_tests {
    use super::*;

    fn control_task() -> Task {
        Task {
            id: 7, nas_id: 1, name: "control fixture".into(), mode: Mode::TwoWay,
            nas_path: "/vol1/1/fixture".into(), pc_path: "/tmp/fnsync-control-fixture".into(),
            status: Status::Monitoring, run_intent: None, open_cloud: false, preserve_remote_originals: false, conflict_preference: Default::default(),
            cache_limit_mib: 0, is_init_sync: true, filter: Default::default(), remote: vec![], local: vec![],
        }
    }

    fn control_worker() -> (Manager, Receiver<Command>) {
        let mut manager = Manager::default();
        let (tx, commands) = mpsc::channel();
        manager.workers.insert(7, Worker { root: PathBuf::new(), cancel: Arc::default(),
            progress: Default::default(), tx, thread: Some(std::thread::spawn(|| {})),
            activity: Arc::new(Mutex::new(Activity { phase: WorkerPhase::Running, ..Activity::new(false) })), stopping: Arc::default() });
        (manager, commands)
    }

    #[test]
    fn task_control_start_is_idempotent_for_a_running_worker() {
        let (mut manager, commands) = control_worker();
        let target = Target { host: "127.0.0.1".into(), port: 9, https: false };
        let form = crate::session::ConnectForm::default();
        let auth = crate::sync::client::AccountAuth::new(target.clone(), &form);
        manager.start(control_task(), target, auth, PathBuf::new()).unwrap();
        assert!(commands.try_recv().is_err(), "starting an active task must not queue Resume");
    }

    #[test]
    fn task_control_resume_is_rejected_until_pause_cleanup_finishes() {
        let (manager, _commands) = control_worker();
        manager.send(7, Command::Pause).unwrap();
        assert!(manager.send(7, Command::Resume).is_err());
    }

    #[test]
    fn task_control_resume_is_rejected_after_terminal_stop() {
        let (manager, _commands) = control_worker();
        manager.send(7, Command::Stop).unwrap();
        assert!(manager.send(7, Command::Resume).is_err());
    }

    #[test]
    fn task_control_a_queued_resume_cannot_undo_a_newer_pause() {
        let (mut manager, commands) = control_worker();
        let worker = manager.workers.get_mut(&7).unwrap();
        worker.activity.lock().unwrap().begin(WorkerPhase::Paused, "sync.status.paused");
        worker.cancel.pause();
        manager.send(7, Command::Resume).unwrap();
        manager.send(7, Command::Pause).unwrap();
        assert!(matches!(commands.recv().unwrap(), Command::Resume));
        let worker = manager.workers.get(&7).unwrap();
        assert!(!resume_if_current(&worker.activity, &worker.cancel));
        assert!(worker.cancel.is_paused());
        assert_eq!(worker.activity.lock().unwrap().phase, WorkerPhase::Pausing);
    }

    #[test]
    fn task_control_persisted_pause_is_independent_of_a_failed_round() {
        let mut saved = serde_json::to_value(control_task()).unwrap();
        saved["status"] = "Failed".into();
        saved["run_intent"] = "paused".into();
        let restored: Task = serde_json::from_value(saved).unwrap();
        assert_eq!(serde_json::to_value(restored).unwrap()["run_intent"], "paused");
    }

    #[test]
    fn shutdown_poll_waits_for_thread_cleanup_without_blocking_the_window() {
        let mut manager = Manager::default();
        let (release, wait) = mpsc::channel();
        let (completed, event_sent) = mpsc::channel();
        let events = manager.tx.clone();
        let thread = std::thread::spawn(move || {
            events.send(Event { id: 8, status: Status::Paused, report: Ok(Report::default()),
                stopped: true, on_demand: false }).unwrap();
            completed.send(()).unwrap();
            wait.recv().unwrap();
        });
        manager.workers.insert(8, Worker { root: PathBuf::new(), cancel: Arc::default(),
            progress: Default::default(), tx: mpsc::channel().0, thread: Some(thread),
            activity: Arc::new(Mutex::new(Activity { phase: WorkerPhase::Running, ..Activity::new(false) })), stopping: Arc::default() });
        event_sent.recv().unwrap();
        let started = Instant::now();
        assert!(manager.poll().is_empty());
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(manager.contains(8));
        release.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while manager.active() && Instant::now() < deadline {
            let events = manager.poll();
            if !manager.active() {
                assert_eq!(events.len(), 1);
                assert!(events[0].stopped);
            }
            std::thread::yield_now();
        }
        assert!(!manager.active());
    }

    #[test]
    fn round_status_treats_expired_approval_as_paused_round() {
        let expired = Ok(Report { stale_remote_delete_approval: true, ..Report::default() });
        assert_eq!(round_status(&expired, Status::Monitoring), Status::PartialSuccess);
        assert_eq!(round_status(&Ok(Report::default()), Status::Monitoring), Status::Monitoring);
        assert_eq!(round_status(&Ok(Report { conflicts: 1, ..Report::default() }), Status::Monitoring), Status::PartialSuccess);
    }

    #[test]
    fn startup_timing_log_keeps_a_warm_first_round_idle_and_free_of_paths() {
        use crate::sync::remote::{ScanReason, ScanStages};
        let stats = ScanStats {
            reason: ScanReason::WarmNoChange,
            stages: ScanStages {
                event_pull: Duration::from_millis(3),
                ..Default::default()
            },
            ..Default::default()
        };
        let timing = ScanTiming {
            local: Duration::from_millis(12),
            remote: Duration::from_micros(1_500),
            remote_stats: stats,
        };
        let detail = serde_json::to_value(startup_timing(
            820,
            Duration::from_millis(40),
            timing,
            Duration::from_millis(20),
            true,
        ))
        .unwrap();
        assert_eq!(
            detail["stages_ms"],
            serde_json::json!({"connect":820,"load":40,"local":12,"remote":1,"first_check":20})
        );
        assert_eq!(detail["remote"]["reason"], "warm_no_change");
        assert_eq!(
            detail["remote"]["stages_ms"],
            serde_json::json!({"event_pull_ms":3,"directory_ms":0,"signature_ms":0,"checkpoint_ms":0})
        );
        assert_eq!(detail["remote"]["directory_requests"], 0);
        assert_eq!(detail["round_completed"], true);
        // Only stage names, counts and durations reach the log.
        assert_eq!(
            detail.as_object().unwrap().keys().collect::<Vec<_>>(),
            ["remote", "round_completed", "stages_ms"]
        );
        assert!(
            !detail.to_string().contains('/'),
            "a path reached the startup log"
        );
        // A failed first round still reports where its time went.
        let failed = serde_json::to_value(startup_timing(
            0,
            Duration::ZERO,
            ScanTiming::default(),
            Duration::ZERO,
            false,
        ))
        .unwrap();
        assert_eq!(failed["round_completed"], false);
        assert_eq!(failed["remote"]["reason"], "undecided");
    }

    #[test]
    fn quiet_poll_clears_failed_but_preserves_unresolved_file_outcomes() {
        let empty = Ok(Report::default());
        assert_eq!(round_status(&empty, Status::Monitoring), Status::Monitoring);
        assert_eq!(round_status(&empty, Status::PartialSuccess), Status::PartialSuccess);
        let previous = round_status(&Err("io: peer closed connection without sending TLS close_notify".into()), Status::Monitoring);
        assert_eq!(previous, Status::Failed);
        assert_eq!(round_status(&empty, previous), Status::Monitoring);
        let changed = Ok(Report { uploaded: 1, ..Report::default() });
        assert_eq!(round_status(&changed, Status::Failed), Status::Completed);
        let failed = Ok(Report { failed: 1, ..Report::default() });
        assert_eq!(round_status(&failed, Status::Monitoring), Status::PartialSuccess);
    }

    #[test]
    fn progress_uses_resolved_worker_root_for_saved_symlink_parent_path() {
        let dir = tempfile::tempdir().unwrap();
        let real_parent = dir.path().join("real-parent");
        std::fs::create_dir(&real_parent).unwrap();
        let alias = dir.path().join("alias-parent");
        std::os::unix::fs::symlink(&real_parent, &alias).unwrap();
        let saved_path = alias.join("sync").to_str().unwrap().to_owned();
        let task = Task {
            id: 7,
            nas_id: 1,
            name: "Progress fixture".into(),
            mode: Mode::DownloadOnly,
            nas_path: "/vol1/fixture/share".into(),
            pc_path: saved_path.clone(),
            status: Status::Syncing, run_intent: None,
            open_cloud: true,
            preserve_remote_originals: false, conflict_preference: Default::default(),
            cache_limit_mib: 0,
            is_init_sync: false,
            filter: crate::model::Filter::default(),
            remote: Vec::new(),
            local: Vec::new(),
        };
        // Explicit empty credentials fail locally before any socket/auth/config operation.
        // ConnectForm::default would resolve/persist the user's machine id, so do not use it.
        let form = crate::session::ConnectForm {
            conn_type: crate::proto::addr::ConnType::Lan,
            address: String::new(),
            username: String::new(),
            password: String::new(),
            https: false,
            port: 9,
            accept_self_signed: true,
            token: String::new(),
            secret: String::new(),
            long_token: String::new(),
            cookie: String::new(),
            uid: String::new(),
            machine_id: "progress-fixture-machine".into(),
            auth_device_id: String::new(),
            server_machine_id: String::new(),
        };
        let target = Target {
            host: "127.0.0.1".into(),
            port: 9,
            https: false,
        };
        let auth = AccountAuth::new(target.clone(), &form);
        let mut manager = Manager::default();
        assert!(manager.transfers(task.id).is_empty());
        assert!(!manager.progress_active(task.id));
        manager.start(task.clone(), target, auth, dir.path().join("isolated-state")).unwrap();
        assert_eq!(task.pc_path, saved_path, "saved task spelling stays intact");
        assert_eq!(manager.workers[&task.id].root, real_parent.join("sync"));
        assert!(manager.progress_active(task.id));
        manager.workers[&task.id].cancel.pause();
        assert!(!manager.progress_active(task.id));
        assert!(manager.transfers(task.id).is_empty());
        manager.workers[&task.id].cancel.resume();
        assert!(manager.progress_active(task.id));
        assert!(
            manager.transfers(task.id).is_empty(),
            "unregistered worker must not expose synthetic progress"
        );
        let stopped = loop {
            let event = manager.rx.recv_timeout(Duration::from_secs(2)).unwrap();
            if event.stopped {
                break event;
            }
        };
        assert!(stopped.report.unwrap_err().contains("保存的 NAS 授权不可用"));
        manager.tx.send(Event {
            report: Err("fixture authorization unavailable".into()),
            ..stopped
        }).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while manager.contains(task.id) && Instant::now() < deadline {
            manager.poll();
            std::thread::yield_now();
        }
        assert!(!manager.contains(task.id));
        assert!(!manager.progress_active(task.id));
        assert!(manager.transfers(task.id).is_empty());
    }
}

#[cfg(test)]
mod review_regressions {
    use super::*;
    fn task(id: u32, path: PathBuf) -> Task {
        Task {
            id,
            nas_id: 1,
            name: format!("task-{id}"),
            mode: Mode::TwoWay,
            nas_path: format!("/vol1/1/share-{id}"),
            pc_path: path.to_str().unwrap().into(),
            status: Status::Paused,
            run_intent: None,
            open_cloud: false,
            preserve_remote_originals: false, conflict_preference: Default::default(),
            cache_limit_mib: 0,
            is_init_sync: false,
            filter: Default::default(),
            local: vec![],
            remote: vec![],
        }
    }
    #[test]
    fn review_symlink_parent_aliases_cannot_overlap_tasks() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        let alias = dir.path().join("alias");
        std::fs::create_dir_all(real.join("sync")).unwrap();
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        let existing = task(1, real.join("sync"));
        for path in [
            alias.join("sync"),
            alias.join("sync/new/child"),
            real.join("missing/../sync"),
        ] {
            assert!(validate_tasks(&task(2, path), std::slice::from_ref(&existing)).is_err());
        }
        assert!(validate_tasks(&task(2, alias.join("separate/new")), &[existing]).is_ok());
    }
    #[test]
    fn network_root_policy_is_optional_and_matches_the_deepest_mount() {
        let dir = tempfile::tempdir().unwrap();
        let mounts = format!("36 25 0:32 / / rw,relatime - ext4 /dev/root rw\n37 36 0:41 / {} rw,relatime - cifs //nas/share rw\n38 37 0:42 / {}/local rw,relatime - ext4 /dev/local rw\n",
            dir.path().display(), dir.path().display());
        let network = dir.path().join("subdir");
        assert_eq!(mount_filesystem_for_path(&network, &mounts).as_deref(), Some("cifs"));
        assert_eq!(mount_filesystem_for_path(&dir.path().join("local/task"), &mounts).as_deref(), Some("ext4"));
        assert!(is_network_filesystem("nfs4"));
        assert!(is_network_filesystem("fuse.sshfs"));
        assert!(is_network_filesystem("fuse.fnsync"));
        assert!(!is_network_filesystem("ext4"));
        assert!(validate_tasks_with_network_policy(&task(1, dir.path().join("share/subdir")), &[], true).is_ok(),
            "ordinary local roots remain valid when no network mount contains them");
        assert!(validate_tasks_with_mountinfo(&task(2, network.clone()), &[], true, Some(&mounts)).is_err());
        assert!(validate_tasks_with_mountinfo(&task(3, network), &[], false, None).is_ok());
    }
    #[test]
    fn manager_rejects_overlap_before_starting_another_worker() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        let alias = dir.path().join("alias");
        std::fs::create_dir_all(real.join("sync")).unwrap();
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        let mut manager = Manager::default();
        manager.workers.insert(
            1,
            Worker {
                root: real.join("sync"),
                cancel: Arc::default(),
                progress: Default::default(),
                tx: mpsc::channel().0,
                thread: Some(std::thread::spawn(|| {})),
                activity: Arc::new(Mutex::new(Activity::new(false))),
                stopping: Arc::default(),
            },
        );
        let form = crate::session::ConnectForm {
            conn_type: crate::proto::addr::ConnType::Lan,
            address: String::new(),
            username: String::new(),
            password: String::new(),
            https: false,
            port: 9,
            accept_self_signed: true,
            token: String::new(),
            secret: String::new(),
            long_token: String::new(),
            cookie: String::new(),
            uid: String::new(),
            machine_id: "test-local-device".into(),
            auth_device_id: String::new(),
            server_machine_id: String::new(),
        };
        let target = Target {
            host: "127.0.0.1".into(),
            port: 9,
            https: false,
        };
        let auth = AccountAuth::new(target.clone(), &form);
        let error = manager
            .start(
                task(2, alias.join("sync")),
                target,
                auth,
                dir.path().join("config"),
            )
            .unwrap_err();
        assert!(error.contains("不能重叠"), "{error}");
        assert!(!manager.contains(2));
    }
}

#[cfg(test)]
mod power_status_tests {
    use super::*;
    #[test]
    fn local_file_busy_waits_without_hiding_internal_or_permission_errors() {
        let busy = Err("local-file-busy: 文件被占用，等待重试".into());
        assert_eq!(round_status_with_power(&busy, Status::Monitoring, false), Status::Waiting);
        let internal = Err("EBUSY: rename transaction requires recovery".into());
        assert_eq!(round_status_with_power(&internal, Status::Monitoring, false), Status::Failed);
        let denied = Err("本地权限不足".into());
        assert_eq!(round_status_with_power(&denied, Status::Monitoring, false), Status::Failed);
    }
    #[test]
    fn sleep_network_failure_is_connecting_but_access_denial_still_fails() {
        let offline = Err("io: connection closed".into());
        assert_eq!(round_status_with_power(&offline, Status::Monitoring, true), Status::Connecting);
        assert_eq!(round_status_with_power(&offline, Status::Monitoring, false), Status::Failed);
        let denied = Err("本地权限不足".into());
        assert_eq!(round_status_with_power(&denied, Status::Monitoring, true), Status::Failed);
        let conflicts = Ok(Report { conflicts: 1, ..Default::default() });
        assert_eq!(round_status_with_power(&conflicts, Status::Monitoring, true), Status::PartialSuccess);
    }
}
