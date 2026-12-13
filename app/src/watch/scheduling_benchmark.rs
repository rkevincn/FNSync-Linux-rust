//! Warm 10,000-file scheduling benchmark. The empty, read-only remote records
//! interface calls without requiring a NAS or storing 10,000 test files there.
use super::LocalWatcher;
use crate::model::{Filter, Mode};
use crate::sync::{
    reconcile::{Ledger, Pair},
    remote::{RemoteEntry, RemoteFs, Transfer, TransferStats},
    runner::{file_stamp, Runner},
};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Default)]
struct EmptyRemote {
    scans: u64,
    stats: u64,
}

impl RemoteFs for EmptyRemote {
    fn scan(&mut self) -> Result<BTreeMap<String, RemoteEntry>, String> {
        self.scans += 1;
        Ok(BTreeMap::new())
    }
    fn stat(&mut self, _: &str) -> Result<Option<RemoteEntry>, String> {
        self.stats += 1;
        Ok(None)
    }
    fn read(&mut self, _: &str, _: Option<&[u8]>) -> Result<Transfer, String> {
        panic!("unexpected download")
    }
    fn write(
        &mut self,
        _: &str,
        _: &[u8],
        _: Option<&RemoteEntry>,
    ) -> Result<TransferStats, String> {
        panic!("unexpected upload")
    }
    fn mkdir(&mut self, _: &str) -> Result<(), String> {
        panic!("unexpected mkdir")
    }
    fn remove(&mut self, _: &str, _: &RemoteEntry) -> Result<(), String> {
        panic!("unexpected remove")
    }
}

// Called at the two measurement boundaries in a single-test process. ptrace
// can add substantial per-syscall latency, so use the kernel's task I/O counters.
fn rchar() -> u64 {
    fs::read_to_string("/proc/thread-self/io")
        .unwrap()
        .lines()
        .find_map(|l| l.strip_prefix("rchar: ")?.parse().ok())
        .unwrap()
}

#[test]
#[ignore = "one real-time minute per schedule with 10,000 files"]
fn warm_ten_thousand_file_idle_minute() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("data");
    let state = temp.path().join("state");
    fs::create_dir_all(&root).unwrap();
    fs::create_dir_all(&state).unwrap();
    let mut ledger = Ledger::new();
    let payload = [42_u8; 4096];
    for n in 0..10_000 {
        let name = format!("{n:05}.bin");
        let path = root.join(&name);
        fs::write(&path, payload).unwrap();
        ledger.insert(
            name,
            Pair { remote_content_hash: None,
                remote_revision: None,
                local: file_stamp(&path).unwrap(),
                remote: None,
            },
        );
    }
    let stored = serde_json::json!({"identity":"benchmark", "local_root":root, "baseline":ledger});
    fs::write(
        state.join("ledger.json"),
        serde_json::to_vec_pretty(&stored).unwrap(),
    )
    .unwrap();
    let open = || {
        Runner::new(
            &root,
            &state,
            "benchmark".into(),
            Mode::DownloadOnly,
            Filter::default(),
        )
        .unwrap()
    };
    let mut remote = EmptyRemote::default();
    let mut runner = open();
    assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
    let watcher = LocalWatcher::start(&root).unwrap();
    let mut last_pass = Instant::now();
    let mut passes = 0;
    let start = Instant::now();
    let baseline_bytes = rchar();
    let base_scans = remote.scans;
    let base_stats = remote.stats;
    let legacy = std::env::var_os("FNSYNC_BENCH_COLD_POLL").is_some();
    while start.elapsed() < Duration::from_secs(60) {
        let timeout = if legacy {
            Duration::from_secs(2)
        } else {
            Duration::from_millis(250)
        };
        thread::sleep(timeout.min(Duration::from_secs(60).saturating_sub(start.elapsed())));
        if legacy {
            drop(runner);
            runner = open();
        } else {
            let changes = watcher.take();
            assert!(
                !changes.full && changes.paths.is_empty(),
                "unexpected idle filesystem event"
            );
            if last_pass.elapsed() < Duration::from_secs(30) {
                continue;
            }
        }
        assert_eq!(runner.run(&mut remote).unwrap().failed, 0);
        passes += 1;
        last_pass = Instant::now();
    }
    let idle_bytes = rchar() - baseline_bytes;
    let remote_scans = remote.scans - base_scans;
    let remote_stats = remote.stats - base_stats;

    // Use a fixed local ledger and isolated directory, including for the edit.
    let edit = Instant::now();
    fs::write(root.join("09999.bin"), [43_u8; 4096]).unwrap();
    if legacy {
        thread::sleep(Duration::from_secs(2));
        drop(runner);
        runner = open();
    } else {
        loop {
            thread::sleep(Duration::from_millis(250));
            let changes = watcher.take();
            if changes.full || changes.paths.contains(Path::new("09999.bin")) {
                runner.invalidate(&changes);
                break;
            }
            assert!(edit.elapsed() < Duration::from_secs(2));
        }
    }
    let detection = edit.elapsed();
    let edit_bytes = rchar();
    let report = runner.run(&mut remote).unwrap();
    assert_eq!(report.failed, 0);
    let edited = rchar() - edit_bytes;
    assert_eq!(report.local.len(), 10_000);
    if !legacy {
        assert!(
            idle_bytes < 4096,
            "idle thread read more than procfs counters"
        );
        assert!(detection < Duration::from_secs(2));
    }
    eprintln!("scheduler={} files=10000 idle_passes={passes} idle_thread_rchar={idle_bytes} remote_scans={remote_scans} remote_stats={remote_stats} edit_detection_ms={:.1} edit_complete_ms={:.1} edit_thread_rchar={edited}",
        if legacy {"cold_poll"} else {"watcher"}, detection.as_secs_f64()*1000., edit.elapsed().as_secs_f64()*1000.);
}
