//! Directory selection and background publication of the two log exports.
use super::App;
use crate::desktop_settings::ExportKind;
use std::{
    path::PathBuf,
    sync::mpsc::{self, Receiver, TryRecvError},
};

struct ExportJob {
    kind: ExportKind,
    result: Receiver<Result<PathBuf, String>>,
}

#[derive(Default)]
pub(super) struct LogExport {
    job: Option<ExportJob>,
    last_directory: Option<String>,
}

impl LogExport {
    pub(super) fn is_busy(&self) -> bool {
        self.job.is_some()
    }
}

impl ExportKind {
    pub(super) fn directory_title(self) -> &'static str {
        match self {
            Self::Logs => "logExport.logsDirectory",
            Self::Diagnostics => "logExport.diagnosticsDirectory",
        }
    }
    fn success_key(self) -> &'static str {
        match self {
            Self::Logs => "settings.logsExported",
            Self::Diagnostics => "settings.exported",
        }
    }
}

impl App {
    pub(super) fn open_log_export(&mut self, kind: ExportKind) {
        if self.shutting_down || self.log_export.is_busy() || self.picker.is_some() {
            return;
        }
        let directory = self
            .log_export
            .last_directory
            .clone()
            .unwrap_or_else(|| std::env::var("HOME").unwrap_or_else(|_| "/".into()));
        self.open_export_picker(kind, directory);
    }

    pub(super) fn start_log_export(&mut self, kind: ExportKind, directory: String) {
        if self.shutting_down || self.log_export.is_busy() {
            return;
        }
        if let Some(error) = self.log_archive.unavailable.as_ref() {
            self.toast(format!("{} · {error}", self.t("log.archiveUnavailable")));
            return;
        }
        let span = self.log_archive.span();
        let path = crate::session::state_path("tasks.json");
        let tail = self.st.logs.clone();
        self.log_export.last_directory = Some(directory.clone());
        let (sender, result) = mpsc::channel();
        std::thread::spawn(move || {
            let result = super::log_archive::export(&path, span, &tail, &PathBuf::from(directory), kind);
            let _ = sender.send(result);
        });
        self.log_export.job = Some(ExportJob { kind, result });
        self.toast(self.t("logExport.inProgress"));
    }

    pub(super) fn poll_log_export(&mut self) {
        let Some(job) = &self.log_export.job else {
            return;
        };
        let result = match job.result.try_recv() {
            Ok(result) => result,
            Err(TryRecvError::Empty) => return,
            Err(TryRecvError::Disconnected) => Err("logExport.workerStopped".into()),
        };
        let kind = job.kind;
        self.log_export.job = None;
        match result {
            Ok(path) => self.toast(format!(
                "{} · {}",
                self.t(kind.success_key()),
                path.display()
            )),
            Err(error) => self.toast(self.t(&error)),
        }
    }
}
