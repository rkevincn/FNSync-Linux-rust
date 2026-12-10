//! Background lifecycle snapshots. Reading them never touches a FUSE path.
use std::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerPhase {
    Starting,
    Running,
    Pausing,
    Paused,
    Stopping,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn demand_startup_stages_preserve_start_time_and_cleanup_priority() {
        let mut activity = Activity::new(true);
        let started = activity.started;
        for (index, stage) in ["task.phase.connect", "task.phase.cache", "task.phase.remote",
            "task.phase.local", "task.phase.mount", "task.phase.firstCheck"].into_iter().enumerate() {
            activity.startup_step(stage);
            assert_eq!(activity.steps(), (index, 6));
            assert_eq!(activity.started, started);
        }
        for phase in [WorkerPhase::Pausing, WorkerPhase::Stopping] {
            activity.begin(phase, "lifecycle.waitOperations");
            activity.startup_step("task.phase.mount");
            activity.finish_round(started);
            assert_eq!(activity.phase, phase);
            assert_eq!(activity.step, "lifecycle.waitOperations");
        }
    }
}

#[derive(Clone, Debug)]
pub struct Activity {
    pub phase: WorkerPhase,
    pub step: &'static str,
    pub started: Instant,
    pub cloud: bool,
}

impl Activity {
    pub fn new(cloud: bool) -> Self {
        Self {
            phase: WorkerPhase::Starting,
            step: "task.phase.connect",
            started: Instant::now(),
            cloud,
        }
    }

    pub fn begin(&mut self, phase: WorkerPhase, step: &'static str) {
        // Cleanup callbacks and a completed round cannot undo a pending stop/pause.
        if self.phase == WorkerPhase::Stopping && phase != WorkerPhase::Stopping {
            return;
        }
        if self.phase == WorkerPhase::Pausing
            && matches!(phase, WorkerPhase::Starting | WorkerPhase::Running)
        {
            return;
        }
        if self.phase != phase {
            self.started = Instant::now();
        }
        self.phase = phase;
        self.step = step;
    }

    pub fn startup_step(&mut self, step: &'static str) {
        if self.phase == WorkerPhase::Starting {
            self.step = step;
        }
    }

    pub fn cleanup_step(&mut self, step: &'static str) {
        if matches!(self.phase, WorkerPhase::Pausing | WorkerPhase::Stopping) {
            self.step = step;
        }
    }

    pub fn finish_round(&mut self, started: Instant) {
        // A new recheck may have been queued while the preceding pass was finishing.
        if self.phase == WorkerPhase::Starting && self.started == started {
            self.begin(WorkerPhase::Running, "sync.status.monitoring");
        }
    }

    pub fn steps(&self) -> (usize, usize) {
        let startup: &[&str] = if self.cloud {
            &["task.phase.connect", "task.phase.cache", "task.phase.remote",
                "task.phase.local", "task.phase.mount", "task.phase.firstCheck"]
        } else {
            &["task.phase.connect", "task.phase.load", "task.phase.check"]
        };
        let cleanup = [
            "lifecycle.waitOperations",
            "lifecycle.saveCache",
            "lifecycle.unmount",
            "lifecycle.exportCache",
        ];
        let steps: &[&str] = match self.phase {
            WorkerPhase::Starting => startup,
            WorkerPhase::Pausing | WorkerPhase::Stopping if self.cloud => &cleanup,
            WorkerPhase::Pausing | WorkerPhase::Stopping => &cleanup[..1],
            _ => return (0, 0),
        };
        (
            steps
                .iter()
                .position(|step| *step == self.step)
                .unwrap_or(0),
            steps.len(),
        )
    }
}
