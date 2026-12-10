//! Restart workers which exited before the existing worker reconnect loop began.
use super::*;
use std::time::{Duration, Instant};

pub(super) struct TaskRetry {
    failures: u32,
    next: Instant,
    generation: u64,
}

impl App {
    pub(super) fn record_task_retry(&mut self, event: &crate::tasks::Event) {
        if !event.stopped {
            if event.report.is_ok()
                && matches!(
                    event.status,
                    Status::Checking
                        | Status::Completed
                        | Status::PartialSuccess
                        | Status::Monitoring
                )
            {
                self.task_retries.remove(&event.id);
            }
            return;
        }
        let retryable = event
            .report
            .as_ref()
            .err()
            .is_some_and(|error| crate::netwatch::transient_transport_error(error));
        if retryable
            && !self.task_busy(event.id)
            && self
                .st
                .tasks
                .iter()
                .any(|task| task.id == event.id && task.wants_running())
        {
            let retry = self.task_retries.entry(event.id).or_insert(TaskRetry {
                failures: 0,
                next: Instant::now(),
                generation: crate::netwatch::generation(),
            });
            retry.failures = retry.failures.saturating_add(1);
            let seconds = (1u64 << retry.failures.min(6)).min(60);
            retry.next = Instant::now() + Duration::from_secs(seconds);
            retry.generation = crate::netwatch::generation();
        } else {
            self.task_retries.remove(&event.id);
        }
    }

    pub(super) fn retry_failed_tasks(&mut self) {
        let now = Instant::now();
        let generation = crate::netwatch::generation();
        self.task_retries.retain(|id, _| {
            !self.deleting.contains(id)
                && !self.restarting.contains(id)
                && self.st.tasks.iter().any(|task| {
                    task.id == *id
                        && task.wants_running()
                        && self.accounts.iter().any(|account| {
                            account.id == task.nas_id && account.form.can_start_task()
                        })
                        && self.account_auth.contains_key(&task.nas_id)
                })
        });
        let due: Vec<_> = self
            .task_retries
            .iter()
            .filter_map(|(id, retry)| {
                (!self.manager.contains(*id)
                    && !self.task_busy(*id)
                    && (now >= retry.next || generation != retry.generation))
                    .then_some(*id)
            })
            .collect();
        for id in due {
            self.run_real_scan(id);
            if self.manager.contains(id) {
                // Connecting does not clear the failure count; a healthy round does.
                let retry = self.task_retries.get_mut(&id).unwrap();
                retry.next = now + Duration::from_secs(60);
                retry.generation = generation;
            } else {
                // Local validation failed before a worker could be started.
                self.task_retries.remove(&id);
            }
        }
    }
}
