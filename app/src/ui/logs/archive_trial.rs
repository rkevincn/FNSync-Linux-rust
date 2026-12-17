//! Exercise the production archive and page queries only in temporary directories.
use super::log_archive::Archive;
use super::*;

fn append(path: &std::path::Path, archive: &mut Archive, logs: Vec<LogEntry>) {
    let mut state = State {
        logs,
        ..State::default()
    };
    archive.save(path, &mut state, State::default()).unwrap();
    assert!(archive.unavailable.is_none(), "{:?}", archive.unavailable);
    assert!(state.logs.is_empty());
}

fn sample(i: i64) -> LogEntry {
    LogEntry {
        task_id: Some((i % 8) as u32),
        at: i / 4,
        task: "Docs".into(),
        file: format!("folder/item-{i}.txt"),
        action: if i % 3 == 0 { "up" } else { "dl" }.into(),
        ok: true,
        detail: String::new(),
    }
}

#[test]
fn database_and_pending_filters_match_across_ties_and_page_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tasks.json");
    let mut archive = Archive::default();
    let mut logs = (0..305).map(sample).collect::<Vec<_>>();
    // Include late arrivals, auxiliary entries, aliases and a literal Unicode search.
    for (i, action) in [
        "pin",
        "renamed",
        "rename",
        "conflict",
        "up",
        "startup-timing",
    ]
    .iter()
    .enumerate()
    {
        logs.push(LogEntry {
            action: action.to_string(),
            ok: i < 4,
            detail: "Été 100%_晴".into(),
            task_id: Some(7),
            at: 40,
            ..sample(1000 + i as i64)
        });
    }
    append(&path, &mut archive, logs.clone());
    let span = archive.span().unwrap();
    for filter in [
        Filter::default(),
        Filter {
            event: Some("rename".into()),
            ..Default::default()
        },
        Filter {
            task: Some(TaskFilter::Id(7)),
            since: Some(40),
            status: Some(LogStatus::Failed),
            search: "été 100%_晴".into(),
            event: Some("error".into()),
        },
        Filter {
            status: Some(LogStatus::Conflict),
            ..Default::default()
        },
        Filter {
            search: "no such text".into(),
            ..Default::default()
        },
        Filter {
            since: Some(55),
            ..Default::default()
        },
    ] {
        let mut expected = logs
            .iter()
            .rev()
            .filter(|entry| filter.matches(entry))
            .collect::<Vec<_>>();
        expected.sort_by_key(|entry| std::cmp::Reverse(entry.at));
        let mut total = None;
        for request in [0, 1, 2, 3, usize::MAX] {
            let (count, page, rows) =
                log_archive::query_page(&path, span, &filter, request, PAGE, total, None).unwrap();
            assert_eq!(count, expected.len());
            assert_eq!(page, request.min(count.div_ceil(PAGE).saturating_sub(1)));
            let wanted = expected
                .iter()
                .skip(page * PAGE)
                .take(PAGE)
                .collect::<Vec<_>>();
            assert_eq!(
                serde_json::to_value(rows).unwrap(),
                serde_json::to_value(wanted).unwrap()
            );
            total = Some(count);
        }
    }
}

#[test]
fn published_page_cache_tracks_renames_selection_and_clear() {
    const CHILD: &str = "FNSYNC_TEST_LOG_ARCHIVE_PAGE";
    if std::env::var_os(CHILD).is_none() {
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "ui::logs::archive_trial::published_page_cache_tracks_renames_selection_and_clear",
                "--nocapture",
            ])
            .env("XDG_CONFIG_HOME", dir.path())
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let mut app = App::new(None);
    app.lang = Lang::En;
    app.st.logs = (0..=100)
        .map(|i| LogEntry {
            task_id: Some(7),
            ..sample(i)
        })
        .collect();
    app.st.logs.push(LogEntry {
        task_id: Some(8),
        ..sample(102)
    });
    app.st.logs.push(LogEntry {
        task_id: None,
        ..sample(103)
    });
    app.write_tasks().unwrap();
    app.index_log_tasks();
    assert_eq!(app.log_index.tasks.len(), 3);
    app.log_filter_task = Some(TaskFilter::Id(7));
    let (total, rows) = app.log_page_records(app.log_filter());
    assert_eq!((total, rows.len()), (101, PAGE));
    assert_eq!(rows[0].file, sample(100).file);
    app.log_page = 1;
    let (_, last) = app.log_page_records(app.log_filter());
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].file, sample(0).file);
    app.st.logs.push(LogEntry {
        task_id: Some(7),
        task: "renamed".into(),
        ..sample(104)
    });
    app.write_tasks().unwrap();
    app.index_log_tasks();
    assert!(app
        .log_index
        .tasks
        .contains(&(TaskFilter::Id(7), "renamed (#7)".into())));
    app.log_page = 0;
    let (total, rows) = app.log_page_records(app.log_filter());
    assert_eq!(total, 102);
    assert_eq!(rows[0].task, "renamed");
    assert_eq!(rows[1].task, "Docs");
    let old = Filter {
        search: "item-50.txt".into(),
        ..Default::default()
    };
    assert!(app.poll_log_page(old).is_none());
    let cancelled = app.log_index.pending.as_ref().unwrap().cancelled.clone();
    let new = Filter {
        search: "item-104.txt".into(),
        ..Default::default()
    };
    assert!(app.poll_log_page(new.clone()).is_none());
    assert!(cancelled.load(Ordering::Relaxed));
    let (total, rows) = app.log_page_records(new);
    assert_eq!(total, 1);
    assert_eq!(rows[0].file, "folder/item-104.txt");
    assert!(app.poll_log_page(Filter::default()).is_none());
    let cancelled = app.log_index.pending.as_ref().unwrap().cancelled.clone();
    app.clear_logs().unwrap();
    assert!(cancelled.load(Ordering::Relaxed));
    assert!(app.log_filter_task.is_none());
    assert_eq!(app.log_page_records(app.log_filter()).0, 0);
    let mut reopened = App::new(None);
    assert_eq!(reopened.log_page_records(Filter::default()).0, 0);
}

#[test]
#[ignore = "Explicit 1M row SQLite paging trial in a temporary database"]
fn million_log_paging() {
    use std::time::Instant;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tasks.json");
    let mut archive = Archive::default();
    let started = Instant::now();
    for start in (1..=1_000_000).step_by(10_000) {
        append(
            &path,
            &mut archive,
            (start..start + 10_000).map(sample).collect(),
        );
    }
    let written = started.elapsed();
    let start = Instant::now();
    let (loaded, reopened) = Archive::open(&path);
    assert!(loaded.unwrap().logs.is_empty());
    assert!(reopened.unavailable.is_none());
    let span = reopened.span().unwrap();
    let opened = start.elapsed();
    let start = Instant::now();
    assert_eq!(log_archive::task_names(&path, span).unwrap().len(), 8);
    let tasks = start.elapsed();
    let start = Instant::now();
    let (total, _, rows) =
        log_archive::query_page(&path, span, &Filter::default(), 0, PAGE, None, None).unwrap();
    assert_eq!(total, 1_000_000);
    assert_eq!(rows[0].file, sample(1_000_000).file);
    let first = start.elapsed();
    let filter = Filter {
        task: Some(TaskFilter::Id(1)),
        event: Some("up".into()),
        since: Some(125_000),
        ..Default::default()
    };
    let mut expected = (500_000..=1_000_000)
        .rev()
        .filter(|i| i % 8 == 1 && i % 3 == 0);
    let count = expected.clone().count();
    let start = Instant::now();
    let mut total = None;
    for request in 0..10 {
        let (matched, page, rows) =
            log_archive::query_page(&path, span, &filter, request, PAGE, total, None).unwrap();
        assert_eq!((matched, page, rows.len()), (count, request, PAGE));
        for row in rows {
            assert_eq!(row.file, sample(expected.next().unwrap()).file);
        }
        total = Some(matched);
    }
    eprintln!("1M production archive: append {written:?}, reopen {opened:?}, tasks {tasks:?}, first page with total {first:?}, ten filtered 100-row pages including count {:?}, tasks.json {} bytes, database {} bytes",
        start.elapsed(), path.metadata().unwrap().len(), dir.path().join("logs.sqlite3").metadata().unwrap().len());
    let start = Instant::now();
    let search = Filter {
        search: "item-1000000.txt".into(),
        ..Default::default()
    };
    let (count, _, rows) =
        log_archive::query_page(&path, span, &search, 0, PAGE, None, None).unwrap();
    assert_eq!(count, 1);
    assert_eq!(rows[0].file, sample(1_000_000).file);
    eprintln!(
        "1M literal substring search including count {:?}",
        start.elapsed()
    );
    let start = Instant::now();
    let output = log_archive::export(&path, Some(span), &[], dir.path(), crate::desktop_settings::ExportKind::Logs).unwrap();
    let duration = start.elapsed();
    use std::io::BufRead;
    let reader = flate2::read::GzDecoder::new(std::fs::File::open(&output).unwrap());
    let mut lines = 0;
    for line in std::io::BufReader::new(reader).lines() {
        line.unwrap();
        lines += 1;
    }
    assert_eq!(lines, 1_000_000);
    eprintln!("1M gzip export {duration:?}, {} bytes, {lines} decoded rows", output.metadata().unwrap().len());
}

#[test]
fn stream_export_keeps_tail_order_and_never_publishes_a_partial_archive() {
    use crate::desktop_settings::ExportKind;
    use std::io::BufRead;
    let work = tempfile::tempdir().unwrap();
    let output = tempfile::tempdir().unwrap();
    let path = work.path().join("tasks.json");
    let mut archive = Archive::default();
    append(&path, &mut archive, vec![sample(1), sample(2), sample(3)]);
    let span = archive.span();
    let run = |kind| log_archive::export(&path, span, &[sample(4)], output.path(), kind);
    let file = run(ExportKind::Logs).unwrap();
    let reader = flate2::read::GzDecoder::new(std::fs::File::open(file).unwrap());
    let rows: Vec<_> = std::io::BufReader::new(reader).lines().map(|line| {
        serde_json::from_str::<serde_json::Value>(&line.unwrap()).unwrap()["file"].clone()
    }).collect();
    assert_eq!(rows, [sample(4).file, sample(3).file, sample(2).file, sample(1).file]);
    let stats = std::fs::read(run(ExportKind::Diagnostics).unwrap()).unwrap();
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&stats).unwrap()["events"], 4);
    let db = rusqlite::Connection::open(work.path().join("logs.sqlite3")).unwrap();
    db.execute("DELETE FROM history WHERE seq=(SELECT min(seq) FROM history)", []).unwrap();
    assert!(run(ExportKind::Logs).is_err());
    assert!(run(ExportKind::Diagnostics).is_err());
    assert_eq!(std::fs::read_dir(output.path()).unwrap().count(), 2);
}
