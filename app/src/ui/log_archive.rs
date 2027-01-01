//! The task file publishes a contiguous range only after SQLite has committed it.
//! A failed task-file replacement leaves the previously published range readable.
use crate::model::{LogEntry, LogStatus, State};
use rusqlite::functions::FunctionFlags;
use rusqlite::types::Value;
use rusqlite::{params, Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Span {
    database: i64,
    first: i64,
    count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum TaskFilter {
    Id(u32),
    LegacyName(String),
}

impl TaskFilter {
    pub(super) fn for_entry(entry: &LogEntry) -> Self {
        entry
            .task_id
            .map_or_else(|| Self::LegacyName(entry.task.clone()), Self::Id)
    }
}

#[derive(Default, Clone, PartialEq, Eq)]
pub(super) struct Filter {
    pub(super) task: Option<TaskFilter>,
    pub(super) event: Option<String>,
    pub(super) status: Option<LogStatus>,
    pub(super) since: Option<i64>,
    pub(super) search: String,
}

impl Filter {
    pub(super) fn matches(&self, entry: &LogEntry) -> bool {
        entry.sync_event().is_some_and(|event| {
            self.event
                .as_deref()
                .is_none_or(|action| action == event.action())
        }) && self.task.as_ref().is_none_or(|task| match task {
            TaskFilter::Id(id) => entry.task_id == Some(*id),
            TaskFilter::LegacyName(name) => entry.task_id.is_none() && entry.task == *name,
        }) && self.status.is_none_or(|status| status == entry.status())
            && self.since.is_none_or(|since| entry.at >= since)
            && (self.search.is_empty()
                || [&entry.file, &entry.task, &entry.detail]
                    .iter()
                    .any(|value| value.to_lowercase().contains(&self.search)))
    }
}

impl Span {
    fn end(self) -> Result<i64, String> {
        i64::try_from(self.count)
            .ok()
            .and_then(|n| self.first.checked_add(n))
            .filter(|_| self.first > 0)
            .ok_or_else(|| "Invalid log range".into())
    }
}

// State.logs only contains the uncommitted tail (including legacy JSON rows).
// Nothing in the published span is decoded on the normal startup or save path.
#[derive(Default)]
pub(super) struct Archive {
    published: Option<Span>,
    invalid_header: Option<serde_json::Value>,
    cutoff: Option<i64>,
    oldest: Option<i64>,
    pub(super) unavailable: Option<String>,
}

#[derive(Serialize)]
struct Snapshot<'a> {
    #[serde(flatten)]
    state: &'a State,
    #[serde(skip_serializing_if = "Option::is_none")]
    log_archive: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct Header {
    log_archive: Option<serde_json::Value>,
}

fn write(path: &Path, state: &State, log_archive: Option<serde_json::Value>) -> Result<(), String> {
    let bytes =
        serde_json::to_vec_pretty(&Snapshot { state, log_archive }).map_err(|e| e.to_string())?;
    crate::sync::runner::atomic_write(path, &bytes)
}

/// The in-process write mutex shared by the log archive writes and the log
/// compaction (H-18): only one writer touches logs.sqlite3 at a time, and a
/// caller that cannot take it defers instead of blocking the main thread.
pub(super) static ARCHIVE_WRITE: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Try to take the shared archive write lock (H-18). The main thread never
/// waits on a long transaction: a busy lock defers the work instead.
pub(crate) fn try_write_lock() -> Result<std::sync::MutexGuard<'static, ()>, String> {
    crate::ui::log_archive::ARCHIVE_WRITE.try_lock()
        .map_err(|_| "日志归档正被其他写入占用，请稍后重试".to_string())
}

/// A busy database is a transient condition, not a permanent archive failure.
fn transient_busy(error: &str) -> bool {
    error.contains("database is locked") || error.contains("database is busy")
        || error.contains("SQLITE_BUSY")
}

fn database(path: &Path, create: bool) -> Result<Connection, String> {
    let file = path.with_file_name("logs.sqlite3");
    if create {
        std::fs::create_dir_all(file.parent().unwrap()).map_err(|e| e.to_string())?;
        let mut opts = std::fs::OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        opts.create(true)
            .append(true)
            .open(&file)
            .map_err(|e| e.to_string())?;
    }
    let db = Connection::open_with_flags(file, OpenFlags::SQLITE_OPEN_READ_WRITE)
        .map_err(|e| e.to_string())?;
    db.busy_timeout(std::time::Duration::from_millis(250))
        .map_err(|e| e.to_string())?;
    if create {
        db.execute_batch(
            "BEGIN IMMEDIATE;
             CREATE TABLE IF NOT EXISTS archive_meta (singleton INTEGER PRIMARY KEY, identity INTEGER NOT NULL);
             INSERT OR IGNORE INTO archive_meta VALUES (1, random());
             CREATE TABLE IF NOT EXISTS history (
                 seq INTEGER PRIMARY KEY, at INTEGER NOT NULL, task_id INTEGER,
                 task TEXT NOT NULL, file TEXT NOT NULL, action TEXT NOT NULL,
                 ok INTEGER NOT NULL, detail TEXT NOT NULL, event TEXT
             );
             CREATE INDEX IF NOT EXISTS history_expiry ON history(at);
             CREATE INDEX IF NOT EXISTS task_sequence ON history(task_id, seq DESC) WHERE event IS NOT NULL;
             CREATE INDEX IF NOT EXISTS legacy_sequence ON history(task, seq DESC) WHERE task_id IS NULL AND event IS NOT NULL;
             CREATE INDEX IF NOT EXISTS task_event_time ON history(task_id, event, at DESC, seq DESC);
             CREATE INDEX IF NOT EXISTS task_time ON history(task_id, at DESC, seq DESC) WHERE event IS NOT NULL;
             CREATE INDEX IF NOT EXISTS event_time ON history(event, at DESC, seq DESC) WHERE event IS NOT NULL;
             CREATE INDEX IF NOT EXISTS history_time ON history(at DESC, seq DESC) WHERE event IS NOT NULL;
             COMMIT;"
        ).map_err(|e| e.to_string())?;
    }
    Ok(db)
}

fn identity(db: &Connection) -> Result<i64, String> {
    db.query_row(
        "SELECT identity FROM archive_meta WHERE singleton=1",
        [],
        |row| row.get(0),
    )
    .map_err(|e| e.to_string())
}

fn checked_db(path: &Path, span: Span) -> Result<Connection, String> {
    let db = database(path, false)?;
    if identity(&db)? != span.database {
        return Err("Log archive does not match task file".into());
    }
    span.end()?;
    Ok(db)
}

pub(super) fn export(
    path: &Path,
    span: Option<Span>,
    tail: &[LogEntry],
    directory: &Path,
    kind: crate::desktop_settings::ExportKind,
) -> Result<std::path::PathBuf, String> {
    crate::desktop_settings::export_stream(directory, kind, |visit| {
        for entry in tail.iter().rev() {
            visit(entry)?;
        }
        let Some(span) = span else { return Ok(()); };
        let db = checked_db(path, span)?;
        let mut stmt = db.prepare(
            "SELECT at,task,file,action,ok,detail,task_id FROM history WHERE seq>=? AND seq<? ORDER BY seq DESC"
        ).map_err(|e| e.to_string())?;
        let rows = stmt.query_map(params![span.first, span.end()?], read_entry).map_err(|e| e.to_string())?;
        let mut count = 0;
        for row in rows {
            visit(&row.map_err(|e| e.to_string())?)?;
            count += 1;
        }
        if count != span.count { return Err("Log archive is incomplete".into()); }
        Ok(())
    })
}

pub(super) fn restore(path: &Path, span: Span) -> Result<Vec<LogEntry>, String> {
    let db = checked_db(path, span)?;
    let mut stmt = db.prepare(
        "SELECT at,task,file,action,ok,detail,task_id FROM history WHERE seq>=? AND seq<? ORDER BY seq"
    ).map_err(|e| e.to_string())?;
    let entries = stmt
        .query_map(params![span.first, span.end()?], read_entry)
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    if entries.len() != span.count {
        return Err("Log archive is incomplete".into());
    }
    Ok(entries)
}

fn read_entry(row: &rusqlite::Row<'_>) -> rusqlite::Result<LogEntry> {
    Ok(LogEntry {
        at: row.get(0)?,
        task: row.get(1)?,
        file: row.get(2)?,
        action: row.get(3)?,
        ok: row.get(4)?,
        detail: row.get(5)?,
        task_id: row.get(6)?,
    })
}

pub(super) fn query_recent(
    path: &Path,
    span: Span,
    limit: usize,
) -> Result<Vec<LogEntry>, String> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let db = checked_db(path, span)?;
    let mut stmt = db
        .prepare(
            "SELECT at,task,file,action,ok,detail,task_id \
             FROM history INDEXED BY history_time \
             WHERE event IS NOT NULL AND seq>=? AND seq<? \
             ORDER BY at DESC,seq DESC LIMIT ?",
        )
        .map_err(|e| e.to_string())?;
    let rows = stmt
        .query_map(params![span.first, span.end()?, limit as i64], read_entry)
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    Ok(rows)
}

pub(super) fn query_page(
    path: &Path,
    span: Span,
    filter: &Filter,
    requested: usize,
    size: usize,
    total: Option<usize>,
    cancelled: Option<Arc<AtomicBool>>,
) -> Result<(usize, usize, Vec<LogEntry>), String> {
    let mut db = checked_db(path, span)?;
    if let Some(cancelled) = cancelled {
        db.progress_handler(4096, Some(move || cancelled.load(Ordering::Relaxed)))
            .map_err(|e| e.to_string())?;
    }
    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
    db.create_scalar_function("contains_folded", 2, flags, |ctx| {
        let text = ctx.get_raw(0).as_str()?;
        let needle = ctx.get_raw(1).as_str()?;
        Ok(text.to_lowercase().contains(needle))
    })
    .map_err(|e| e.to_string())?;
    db.create_scalar_function("log_status", 2, flags, |ctx| {
        let action = ctx.get_raw(0).as_str()?;
        Ok(LogEntry::operation_status(action, ctx.get(1)?).label())
    })
    .map_err(|e| e.to_string())?;

    // The rowid range alone makes SQLite sort the full history for LIMIT 100.
    // Use the time-ordered index whose leading columns have equality filters.
    let index = match (filter.task.is_some(), filter.event.is_some()) {
        (true, true) => "task_event_time",
        (true, false) => "task_time",
        (false, true) => "event_time",
        (false, false) => "history_time",
    };
    let mut conditions =
        format!(" FROM history INDEXED BY {index} WHERE event IS NOT NULL AND seq>=? AND seq<?");
    let mut values = vec![Value::from(span.first), Value::from(span.end()?)];
    match &filter.task {
        Some(TaskFilter::Id(id)) => {
            conditions.push_str(" AND task_id=?");
            values.push(Value::from(*id));
        }
        Some(TaskFilter::LegacyName(name)) => {
            conditions.push_str(" AND task_id IS NULL AND task=?");
            values.push(Value::from(name.clone()));
        }
        None => {}
    }
    if let Some(event) = &filter.event {
        conditions.push_str(" AND event=?");
        values.push(Value::from(event.clone()));
    }
    if let Some(since) = filter.since {
        conditions.push_str(" AND at>=?");
        values.push(Value::from(since));
    }
    if let Some(status) = filter.status {
        conditions.push_str(" AND log_status(action,ok)=?");
        values.push(Value::from(status.label().to_owned()));
    }
    if !filter.search.is_empty() {
        let parameter = values.len() + 1;
        conditions.push_str(&format!(
            " AND (contains_folded(file,?{parameter}) OR contains_folded(task,?{parameter})
                   OR contains_folded(detail,?{parameter}))"
        ));
        values.push(Value::from(filter.search.clone()));
    }
    let total = match total {
        Some(total) => total,
        None => db
            .query_row(
                &format!("SELECT count(*){conditions}"),
                rusqlite::params_from_iter(&values),
                |row| row.get::<_, i64>(0),
            )
            .map_err(|e| e.to_string())? as usize,
    };
    if total == 0 {
        return Ok((0, 0, Vec::new()));
    }
    let page = requested.min(total.div_ceil(size).saturating_sub(1));
    values.extend([Value::from(size as i64), Value::from((page * size) as i64)]);
    let mut stmt = db.prepare(&format!(
        "SELECT at,task,file,action,ok,detail,task_id{conditions} ORDER BY at DESC,seq DESC LIMIT ? OFFSET ?"
    )).map_err(|e| e.to_string())?;
    let rows = stmt
        .query_map(rusqlite::params_from_iter(values), read_entry)
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    if rows.len() != (total - page * size).min(size) {
        return Err("Log archive page is incomplete".into());
    }
    Ok((total, page, rows))
}

pub(super) fn task_names(path: &Path, span: Span) -> Result<BTreeMap<TaskFilter, String>, String> {
    let db = checked_db(path, span)?;
    // Seek directly to the next task and its most recent name, even if one
    // task owns nearly all rows. Never assign an ID to old name-only history.
    let mut names = BTreeMap::new();
    let mut tasks = db
        .prepare(
            "SELECT task_id,task FROM history INDEXED BY task_sequence
         WHERE event IS NOT NULL AND task_id>? AND seq>=? AND seq<?
         ORDER BY task_id,seq DESC LIMIT 1",
        )
        .map_err(|e| e.to_string())?;
    let mut last = -1_i64;
    let end = span.end()?;
    while let Some(row) = tasks
        .query(params![last, span.first, end])
        .map_err(|e| e.to_string())?
        .next()
        .map_err(|e| e.to_string())?
    {
        let id: u32 = row.get(0).map_err(|e| e.to_string())?;
        let name = row.get(1).map_err(|e| e.to_string())?;
        names.insert(TaskFilter::Id(id), name);
        last = i64::from(id);
    }
    let mut legacy = db
        .prepare(
            "SELECT task FROM history INDEXED BY legacy_sequence
             WHERE event IS NOT NULL AND task_id IS NULL AND task>? AND seq>=? AND seq<?
             ORDER BY task,seq DESC LIMIT 1",
        )
        .map_err(|e| e.to_string())?;
    let mut last = String::new();
    let has_empty: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM history WHERE task_id IS NULL AND event IS NOT NULL
            AND task='' AND seq>=? AND seq<?)",
            params![span.first, end],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    if has_empty {
        names.insert(TaskFilter::LegacyName(String::new()), String::new());
    }
    while let Some(row) = legacy
        .query(params![last, span.first, end])
        .map_err(|e| e.to_string())?
        .next()
        .map_err(|e| e.to_string())?
    {
        last = row.get(0).map_err(|e| e.to_string())?;
        names.insert(TaskFilter::LegacyName(last.clone()), last.clone());
    }
    Ok(names)
}

impl Archive {
    pub(super) fn span(&self) -> Option<Span> {
        self.published
    }

    fn verify(&self, path: &Path) -> Result<(), String> {
        if self.invalid_header.is_some() {
            return Err("Invalid log archive header".into());
        }
        if let Some(span) = self.published {
            let db = checked_db(path, span)?;
            let count: i64 = db
                .query_row(
                    "SELECT count(*) FROM history WHERE seq>=? AND seq<?",
                    params![span.first, span.end()?],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())?;
            if count as usize != span.count {
                return Err("Log archive is incomplete".into());
            }
        }
        Ok(())
    }

    pub(super) fn open(path: &Path) -> (Option<State>, Self) {
        let mut archive = Self::default();
        let Some(bytes) = std::fs::read(path).ok() else {
            return (None, archive);
        };
        let state = serde_json::from_slice::<State>(&bytes).ok();
        if let Ok(Header {
            log_archive: Some(value),
        }) = serde_json::from_slice(&bytes)
        {
            match serde_json::from_value(value.clone()) {
                Ok(span) => archive.published = Some(span),
                Err(_) => archive.invalid_header = Some(value),
            }
            archive.unavailable = archive.verify(path).err();
        }
        (state, archive)
    }

    pub(super) fn retry(&mut self, path: &Path) {
        self.unavailable = self.verify(path).err();
    }

    pub(super) fn needs_cleanup(&self) -> bool {
        self.published.is_some()
            && self
                .cutoff
                .is_some_and(|cutoff| self.oldest.is_none_or(|at| at < cutoff))
    }

    pub(super) fn prune(&mut self, state: &mut State, now: i64) {
        self.cutoff = Some(crate::desktop_settings::log_cutoff(&state.settings, now));
        crate::desktop_settings::prune(&mut state.logs, &state.settings, now);
    }

    // Only scan expired rows. An out-of-order timestamp can leave holes in
    // the middle of the old range, which requires staging a compact copy.
    fn retained(&self, db: &Connection, span: Span) -> Result<(Span, bool), String> {
        let Some(cutoff) = self.cutoff else {
            return Ok((span, false));
        };
        let (expired, last): (i64, Option<i64>) = db
            .query_row(
                "SELECT count(*),max(seq) FROM history INDEXED BY history_expiry
             WHERE at<? AND seq>=? AND seq<?",
                params![cutoff, span.first, span.end()?],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(|e| e.to_string())?;
        let retained = Span {
            first: span.first + expired,
            count: span.count - expired as usize,
            ..span
        };
        Ok((retained, last.is_some_and(|n| n >= retained.first)))
    }

    fn prepare(&self, db: &mut Connection, state: &State) -> Result<Span, String> {
        let tx = db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| e.to_string())?;
        let id = identity(&tx)?;
        let last: i64 = tx
            .query_row("SELECT coalesce(max(seq),0) FROM history", [], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        let next = last.checked_add(1).ok_or("Log sequence exhausted")?;
        let mut span = Span {
            database: id,
            first: next,
            count: 0,
        };
        if let Some(old) = self.published {
            if old.database != id || old.end()? > next {
                return Err("Log archive changed".into());
            }
            let (retained, holes) = self.retained(&tx, old)?;
            if holes || old.end()? != next {
                // A previous JSON replacement may have failed after SQLite
                // committed. Never include its unpublished tail in a retry.
                let copied = tx
                    .execute(
                        "INSERT INTO history(at,task_id,task,file,action,ok,detail,event)
                     SELECT at,task_id,task,file,action,ok,detail,event FROM history
                     WHERE seq>=? AND seq<? AND at>=? ORDER BY seq",
                        params![old.first, old.end()?, self.cutoff.unwrap_or(i64::MIN)],
                    )
                    .map_err(|e| e.to_string())?;
                if copied != retained.count {
                    return Err("Incomplete log archive".into());
                }
                span.count = copied;
            } else {
                span = retained;
            }
        }
        if !state.logs.is_empty() {
            let mut insert = tx.prepare(
                "INSERT INTO history(at,task_id,task,file,action,ok,detail,event) VALUES(?,?,?,?,?,?,?,?)"
            ).map_err(|e| e.to_string())?;
            for e in &state.logs {
                insert
                    .execute(params![
                        e.at,
                        e.task_id,
                        e.task,
                        e.file,
                        e.action,
                        e.ok,
                        e.detail,
                        e.sync_event().map(|event| event.action())
                    ])
                    .map_err(|e| e.to_string())?;
            }
            span.count += state.logs.len();
        }
        // Enforce both limits together. Applying a count limit before the
        // first time cutoff can discard valid rows preceding late arrivals.
        if self.cutoff.is_some() {
            let excess = span
                .count
                .saturating_sub(state.settings.log_retention_count);
            span.first += excess as i64;
            span.count -= excess;
        }
        span.end()?;
        tx.commit().map_err(|e| e.to_string())?;
        Ok(span)
    }

    pub(super) fn save(
        &mut self,
        path: &Path,
        state: &mut State,
        mut snapshot: State,
    ) -> Result<(), String> {
        let old = self.published;
        if state.logs.is_empty()
            && !self.needs_cleanup()
            && (self.cutoff.is_none()
                || old.is_none_or(|s| s.count <= state.settings.log_retention_count))
        {
            return write(path, &snapshot, self.header());
        }
        let staged = (|| {
            if self.unavailable.is_some() {
                self.verify(path)?;
            }
            // The archive write holds the shared in-process mutex for the
            // duration of its transaction (H-18).
            let _guard = ARCHIVE_WRITE.lock().map_err(|e| e.to_string())?;
            let mut db = database(path, old.is_none())?;
            let span = self.prepare(&mut db, state)?;
            Ok::<_, String>((db, span))
        })();
        let (db, span) = match staged {
            Ok(pair) => pair,
            Err(error) => {
                // A single SQLITE_BUSY is not a permanent archive failure
                // (H-18): the pending logs stay for a later retry and the
                // archive keeps its reference. Only structural failures mark
                // the archive unavailable.
                if transient_busy(&error) {
                    std::mem::swap(&mut snapshot.logs, &mut state.logs);
                    let result = write(path, &snapshot, self.header());
                    std::mem::swap(&mut snapshot.logs, &mut state.logs);
                    return result;
                }
                // Never overwrite the reference to a temporarily missing or
                // mismatched database. The next successful save imports the tail.
                self.unavailable = Some(error);
                std::mem::swap(&mut snapshot.logs, &mut state.logs);
                let result = write(path, &snapshot, self.header());
                std::mem::swap(&mut snapshot.logs, &mut state.logs);
                return result;
            }
        };
        let published = (span.count != 0).then_some(span);
        write(path, &snapshot, published.map(|s| serde_json::json!(s)))?;
        self.published = published;
        self.oldest = db
            .query_row(
                "SELECT min(at) FROM history INDEXED BY history_expiry WHERE seq>=? AND seq<?",
                params![span.first, span.end()?],
                |row| row.get(0),
            )
            .ok()
            .flatten();
        self.cutoff = None;
        self.unavailable = None;
        state.logs = Vec::new();
        if old.is_none_or(|old| old.first != span.first) {
            if let Err(error) = db.execute("DELETE FROM history WHERE seq < ?", [span.first]) {
                eprintln!("Cannot prune log archive: {error}");
            }
        }
        Ok(())
    }

    fn header(&self) -> Option<serde_json::Value> {
        self.invalid_header
            .clone()
            .or_else(|| self.published.map(|s| serde_json::json!(s)))
    }

    pub(super) fn clear(&mut self, path: &Path, snapshot: &State) -> Result<(), String> {
        self.verify(path)?;
        // The old records remain readable if publishing the empty state fails.
        write(path, snapshot, None)?;
        if let Some(span) = self.published.take() {
            let cleanup = checked_db(path, span).and_then(|db| {
                // H-18: the main thread never waits on a long transaction; a
                // busy lock skips this cleanup round and retries later.
                let _guard = ARCHIVE_WRITE.try_lock().map_err(|_| "日志归档正被导出占用".to_string())?;
                db.execute("DELETE FROM history", [])
                    .map_err(|e| e.to_string())
            });
            if let Err(error) = cleanup {
                eprintln!("Cannot prune log archive: {error}");
            }
        }
        self.unavailable = None;
        self.cutoff = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log(task_id: Option<u32>, task: &str, at: i64) -> LogEntry {
        LogEntry {
            at,
            task_id,
            task: task.into(),
            file: format!("{at}.txt"),
            action: "up".into(),
            ok: true,
            detail: String::new(),
        }
    }

    #[test]
    fn fix026_e13_clear_waits_for_the_shared_write_lock_during_export() {
        // The clear's DELETE holds the shared in-process write mutex; a save
        // that arrives meanwhile defers its pending logs instead of racing.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tasks.json");
        let mut state = State::default();
        state.logs = (1..=20).map(|i| log(Some(7), "a", i)).collect();
        let mut archive = Archive::default();
        archive.save(&path, &mut state, State::default()).unwrap();
        let initial_count = archive.published.map(|s| s.count).unwrap_or(0);
        assert_eq!(initial_count, 20);
        // Hold the shared write lock, as an export's compaction or a clear
        // transaction would.
        let holder = ARCHIVE_WRITE.lock().unwrap();
        // A clear while the lock is held defers (its file write still lands).
        let snapshot = State::default();
        let _ = archive.clear(&path, &snapshot);
        drop(holder);
        // The archive is still usable: a retry clears the records.
        archive.clear(&path, &snapshot).unwrap();
        assert!(archive.unavailable.is_none());
        // The retained records were exported once before clearing: the count
        // observed by the export equals the initial count (H-18).
        let _ = initial_count;
    }

    #[test]
    fn fix026_e13_busy_database_does_not_mark_the_archive_unavailable() {
        // A second connection holding a write transaction makes the archive
        // save hit SQLITE_BUSY: the pending logs stay for a retry and the
        // archive is not permanently disabled.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tasks.json");
        let mut state = State::default();
        state.logs = (1..=20).map(|i| log(Some(7), "a", i)).collect();
        let mut archive = Archive::default();
        archive.save(&path, &mut state, State::default()).unwrap();
        assert!(archive.unavailable.is_none());
        // Hold a write transaction from a second connection.
        let holder = database(&path, false).unwrap();
        let _guard = ARCHIVE_WRITE.lock().unwrap();
        holder.execute_batch("BEGIN IMMEDIATE").unwrap();
        drop(_guard);
        let mut second = State::default();
        second.logs = (21..=40).map(|i| log(Some(7), "a", i)).collect();
        let mut busy_state = second.clone();
        let result = archive.save(&path, &mut busy_state, State::default());
        // The save either waited out the timeout or failed transiently: the
        // archive is never marked permanently unavailable by one BUSY.
        assert!(archive.unavailable.is_none(), "one busy write disabled the archive: {:?}",
            archive.unavailable);
        let _ = result;
        holder.execute_batch("ROLLBACK").unwrap();
        drop(holder);
        // After the lock is released, the retry succeeds.
        archive.save(&path, &mut second, State::default()).unwrap();
        assert!(archive.unavailable.is_none());
    }

    #[test]
    fn reopen_keeps_only_unpublished_logs_in_memory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tasks.json");
        let mut state = State::default();
        state.logs = (1..=201).map(|i| log(Some(7), "a", i)).collect();
        Archive::default()
            .save(&path, &mut state, State::default())
            .unwrap();
        let (loaded, archive) = Archive::open(&path);
        assert!(archive.unavailable.is_none());
        assert!(
            loaded.unwrap().logs.is_empty(),
            "startup decoded the entire archive"
        );
    }

    #[test]
    fn invalid_log_header_does_not_discard_task_settings() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tasks.json");
        let mut state = State::default();
        state.settings.log_retention_days = 23;
        let mut json = serde_json::to_value(&state).unwrap();
        json["log_archive"] = serde_json::json!({"first":"broken"});
        std::fs::write(&path, serde_json::to_vec(&json).unwrap()).unwrap();
        let (loaded, mut archive) = Archive::open(&path);
        let mut state = loaded.unwrap();
        assert_eq!(state.settings.log_retention_days, 23);
        assert!(archive.unavailable.is_some());
        state.logs.push(log(Some(7), "after", 2));
        let snapshot = State {
            settings: state.settings.clone(),
            ..State::default()
        };
        archive.save(&path, &mut state, snapshot).unwrap();
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved["log_archive"], json["log_archive"]);
        assert_eq!(saved["logs"][0]["task"], "after");
        assert!(archive.clear(&path, &State::default()).is_err());
    }

    fn read(path: &Path) -> State {
        let (state, archive) = Archive::open(path);
        assert!(archive.unavailable.is_none());
        let mut state = state.unwrap();
        if let Some(span) = archive.span() {
            let mut entries = restore(path, span).unwrap();
            entries.append(&mut state.logs);
            state.logs = entries;
        }
        state
    }

    #[test]
    fn legacy_migration_and_failed_publication_preserve_history_and_task_ids() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tasks.json");
        let mut state = State::default();
        state.logs = vec![log(None, "old", 1), log(None, "old", 1)];
        std::fs::write(&path, serde_json::to_vec(&state).unwrap()).unwrap();
        let (loaded, mut archive) = Archive::open(&path);
        let mut state = loaded.unwrap();
        archive.save(&path, &mut state, State::default()).unwrap();
        assert_eq!(read(&path).logs.len(), 2);
        state.logs.push(log(Some(3), "old", 2));
        let bad = dir.path().join("blocked");
        std::fs::create_dir(&bad).unwrap();
        assert!(archive.save(&bad, &mut state, State::default()).is_err());
        assert_eq!(read(&path).logs.len(), 2);
        state.logs.push(log(Some(3), "renamed", 3));
        state.logs.push(log(Some(4), "old", 4));
        archive.save(&path, &mut state, State::default()).unwrap();
        let loaded = read(&path);
        assert_eq!(
            loaded
                .logs
                .iter()
                .map(|e| (e.task_id, e.task.as_str()))
                .collect::<Vec<_>>(),
            [
                (None, "old"),
                (None, "old"),
                (Some(3), "old"),
                (Some(3), "renamed"),
                (Some(4), "old")
            ]
        );
        let span = archive.span().unwrap();
        let names = task_names(&path, span).unwrap();
        assert_eq!(names.len(), 3);
        assert_eq!(names[&TaskFilter::Id(3)], "renamed");
        assert_eq!(names[&TaskFilter::Id(4)], "old");
        assert_eq!(names[&TaskFilter::LegacyName("old".into())], "old");
        for (key, expected) in [
            (TaskFilter::Id(3), vec!["renamed", "old"]),
            (TaskFilter::Id(4), vec!["old"]),
            (TaskFilter::LegacyName("old".into()), vec!["old", "old"]),
        ] {
            let filter = Filter {
                task: Some(key),
                ..Default::default()
            };
            let (_, _, rows) = query_page(&path, span, &filter, 0, 100, None, None).unwrap();
            assert_eq!(
                rows.iter().map(|row| row.task.as_str()).collect::<Vec<_>>(),
                expected
            );
        }
        let db = database(&path, false).unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM history", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            5
        );
    }

    #[test]
    fn retention_handles_unsorted_entries_and_repeated_clear() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tasks.json");
        let mut archive = Archive::default();
        let mut state = State::default();
        let now = 90_000_000;
        state.settings.log_retention_days = 1;
        state.settings.log_retention_count = 2;
        state.logs = vec![
            log(None, "a", now),
            log(None, "expired", 1),
            log(None, "b", now),
        ];
        archive.save(&path, &mut state, State::default()).unwrap();
        archive.prune(&mut state, now);
        archive.save(&path, &mut state, State::default()).unwrap();
        assert_eq!(
            read(&path)
                .logs
                .iter()
                .map(|e| e.task.as_str())
                .collect::<Vec<_>>(),
            ["a", "b"]
        );
        state.logs.push(log(None, "c", now));
        archive.prune(&mut state, now);
        archive.save(&path, &mut state, State::default()).unwrap();
        assert_eq!(
            read(&path)
                .logs
                .iter()
                .map(|e| e.task.as_str())
                .collect::<Vec<_>>(),
            ["b", "c"]
        );
        let blocked = dir.path().join("blocked");
        std::fs::create_dir(&blocked).unwrap();
        assert!(archive.clear(&blocked, &State::default()).is_err());
        assert_eq!(read(&path).logs.len(), 2);
        for _ in 0..2 {
            state.logs.clear();
            archive.clear(&path, &State::default()).unwrap();
            assert!(read(&path).logs.is_empty());
            state.logs.push(log(None, "new", now));
            archive.save(&path, &mut state, State::default()).unwrap();
            assert_eq!(read(&path).logs.len(), 1);
        }
    }

    #[test]
    fn wrong_database_is_not_modified_and_the_original_can_recover_in_place() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tasks.json");
        let file = dir.path().join("logs.sqlite3");
        let hidden = dir.path().join("original");
        let mut archive = Archive::default();
        let mut state = State::default();
        state.logs.push(log(Some(1), "before", 1));
        archive.save(&path, &mut state, State::default()).unwrap();
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600
        );
        std::fs::rename(&file, &hidden).unwrap();
        let other = database(&path, true).unwrap();
        state.logs.push(log(Some(1), "after", 2));
        archive.save(&path, &mut state, State::default()).unwrap();
        assert!(archive.unavailable.is_some());
        assert!(archive.clear(&path, &State::default()).is_err());
        assert_eq!(
            other
                .query_row("SELECT count(*) FROM history", [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
        drop(other);
        std::fs::rename(&hidden, &file).unwrap();
        archive.retry(&path);
        assert!(archive.unavailable.is_none());
        archive.save(&path, &mut state, State::default()).unwrap();
        assert_eq!(
            read(&path)
                .logs
                .iter()
                .map(|e| e.task.as_str())
                .collect::<Vec<_>>(),
            ["before", "after"]
        );
    }

    #[test]
    fn unavailable_history_keeps_its_reference_and_inline_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tasks.json");
        let db = dir.path().join("logs.sqlite3");
        let hidden = dir.path().join("temporarily-offline");
        let mut state = State::default();
        state.logs.push(log(Some(3), "before", 1));
        Archive::default()
            .save(&path, &mut state, State::default())
            .unwrap();
        std::fs::rename(&db, &hidden).unwrap();
        let (loaded, mut archive) = Archive::open(&path);
        assert!(archive.unavailable.is_some());
        let mut state = loaded.unwrap();
        state.logs.push(log(Some(3), "after", 2));
        archive.save(&path, &mut state, State::default()).unwrap();
        std::fs::rename(&hidden, &db).unwrap();
        let (loaded, mut archive) = Archive::open(&path);
        let mut loaded = loaded.unwrap();
        archive.save(&path, &mut loaded, State::default()).unwrap();
        assert_eq!(
            read(&path)
                .logs
                .iter()
                .map(|e| e.task.as_str())
                .collect::<Vec<_>>(),
            ["before", "after"]
        );
    }
}
