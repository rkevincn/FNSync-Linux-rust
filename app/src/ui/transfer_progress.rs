//! Transfer feedback and snapshot acquisition for an expanded task.

use crate::i18n::{self, Lang};
use crate::model::human_bytes;
use crate::sync::demand::TransferSnapshot;
use crate::theme::{draw_divider, Palette};
use egui::{vec2, RichText, Stroke};
use std::time::Duration;

pub(super) fn task_is_active(status: crate::model::Status) -> bool {
    use crate::model::Status;
    matches!(
        status,
        Status::Syncing
            | Status::Monitoring
            | Status::Checking
            | Status::Connecting
            | Status::Completed
            | Status::PartialSuccess
            | Status::Waiting
            | Status::Failed
    )
}

#[derive(Default)]
pub(super) struct Panel {
    task_id: Option<u32>,
    snapshots: Vec<TransferSnapshot>,
    last_query: Option<f64>,
    height: f32,
}

impl Panel {
    pub(super) fn show(
        &mut self,
        ui: &mut egui::Ui,
        task_id: u32,
        eligible: bool,
        lang: Lang,
        palette: &Palette,
        query: impl FnOnce() -> Vec<TransferSnapshot>,
    ) -> Option<egui::Response> {
        if !eligible {
            *self = Self::default();
            return None;
        }
        if self.task_id != Some(task_id) {
            *self = Self {
                task_id: Some(task_id),
                ..Self::default()
            };
        }
        // Keep the cached height when clipped so hiding a card does not collapse its layout.
        // Without a previous panel, only its visible insertion point may trigger acquisition.
        let bounds = egui::Rect::from_min_size(
            ui.cursor().min,
            vec2(ui.available_width(), self.height.max(1.0)),
        );
        let visible = ui.is_rect_visible(bounds);
        let now = ui.input(|input| input.time);
        if visible
            && self
                .last_query
                .is_none_or(|last| now < last || now - last >= self.interval())
        {
            self.snapshots = query();
            self.last_query = Some(now);
        }
        let response = draw(ui, &self.snapshots, lang, palette);
        self.height = response
            .as_ref()
            .map_or(0.0, |response| response.rect.height());
        if visible {
            let remaining = self
                .last_query
                .map_or(0.0, |last| (last + self.interval() - now).max(0.0));
            ui.ctx()
                .request_repaint_after(Duration::from_secs_f64(remaining));
        }
        response
    }

    fn interval(&self) -> f64 {
        if self.snapshots.iter().any(|snapshot| !terminal(snapshot)) {
            0.3
        } else {
            1.0
        }
    }
}

pub(super) fn draw(
    ui: &mut egui::Ui,
    snapshots: &[TransferSnapshot],
    lang: Lang,
    palette: &Palette,
) -> Option<egui::Response> {
    if snapshots.is_empty() {
        return None;
    }
    let active = snapshots.iter().any(|snapshot| !terminal(snapshot));
    let response = egui::Frame::none()
        .fill(palette.card)
        .stroke(Stroke::new(1.0_f32, palette.border_subtle))
        .rounding(8.0)
        .inner_margin(egui::Margin::symmetric(12.0, 9.0))
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.spacing_mut().item_spacing.y = 5.0;
            let heading = if active {
                "transfer.active"
            } else {
                "transfer.recent"
            };
            ui.label(
                RichText::new(i18n::t(lang, heading))
                    .size(12.5)
                    .strong()
                    .color(palette.text),
            );
            egui::ScrollArea::vertical()
                .id_salt("transfer_progress")
                .max_height(240.0)
                .auto_shrink([false, true])
                .show(ui, |ui| {
                    let mut first = true;
                    for snapshot in snapshots.iter().filter(|snapshot| !terminal(snapshot)) {
                        if !first {
                            draw_divider(ui, palette);
                        }
                        draw_transfer(ui, snapshot, lang, palette);
                        first = false;
                    }
                    if active && snapshots.iter().any(terminal) {
                        draw_divider(ui, palette);
                        ui.label(
                            RichText::new(i18n::t(lang, "transfer.recent"))
                                .size(12.0)
                                .strong()
                                .color(palette.text_secondary),
                        );
                        first = true;
                    }
                    for snapshot in snapshots.iter().filter(|snapshot| terminal(snapshot)) {
                        if !first {
                            draw_divider(ui, palette);
                        }
                        draw_transfer(ui, snapshot, lang, palette);
                        first = false;
                    }
                });
        })
        .response;
    if ui.is_rect_visible(response.rect) {
        ui.ctx().request_repaint_after(if active {
            Duration::from_millis(300)
        } else {
            Duration::from_secs(1)
        });
    }
    Some(response)
}

fn terminal(snapshot: &TransferSnapshot) -> bool {
    matches!(snapshot.phase, "completed" | "failed")
}

fn draw_transfer(ui: &mut egui::Ui, snapshot: &TransferSnapshot, lang: Lang, palette: &Palette) {
    let path = if snapshot.path.is_empty() {
        i18n::t(lang, "transfer.rootBatch")
    } else {
        snapshot.path.clone()
    };
    ui.add(
        egui::Label::new(RichText::new(&path).size(12.5).strong().color(palette.text)).truncate(),
    )
    .on_hover_text(&path);
    let phase_key = match snapshot.phase {
        "uploading" => "transfer.phase.uploading",
        "downloading" => "transfer.phase.downloading",
        "verifying" => "transfer.phase.verifying",
        "saving" => "transfer.phase.saving",
        "completed" => "transfer.phase.completed",
        "failed" => "transfer.phase.failed",
        _ => "transfer.phase.preparing",
    };
    let color = match snapshot.phase {
        "completed" => palette.ok,
        "failed" => palette.danger,
        _ => palette.accent_text,
    };
    ui.horizontal_wrapped(|ui| {
        ui.spacing_mut().item_spacing.x = 5.0;
        if !terminal(snapshot)
            && (!matches!(snapshot.phase, "downloading" | "uploading")
                || snapshot.progress.is_none()
                || snapshot.total == 0)
        {
            // egui::Spinner requests immediate repaints; keep snapshot polling at 300 ms.
            let (rect, _) = ui.allocate_exact_size(vec2(12.0, 12.0), egui::Sense::hover());
            let start = ui.input(|input| input.time as f32) * 3.0;
            let points = (0..16)
                .map(|i| {
                    let angle = start + i as f32 / 15.0 * std::f32::consts::TAU * 0.75;
                    rect.center() + vec2(angle.cos(), angle.sin()) * 4.5
                })
                .collect();
            ui.painter()
                .add(egui::Shape::line(points, Stroke::new(1.5_f32, color)));
        }
        let mut phase = i18n::t(lang, phase_key);
        if matches!(snapshot.phase, "downloading" | "uploading" | "completed")
            && (snapshot.total > 0 || snapshot.phase == "completed")
        {
            if let Some(progress) = snapshot.progress {
                phase.push_str(&format!(" {}%", progress.min(100)));
            }
        }
        let direction = i18n::t(
            lang,
            if snapshot.direction == "upload" {
                "transfer.upload"
            } else {
                "transfer.download"
            },
        );
        ui.label(
            RichText::new(format!("{direction} · {phase}"))
                .size(12.0)
                .color(color),
        );
    });
    if snapshot.total > 0 && !matches!(snapshot.phase, "preparing" | "failed") {
        if let Some(progress) = snapshot.progress {
            ui.add(
                egui::ProgressBar::new(f32::from(progress.min(100)) / 100.0)
                    .desired_width(ui.available_width())
                    .desired_height(6.0)
                    .fill(color)
                    .rounding(3.0),
            );
        }
    }
    let mut metrics = if snapshot.total > 0 || snapshot.phase == "completed" {
        format!(
            "{} / {}",
            human_bytes(snapshot.received),
            human_bytes(snapshot.total)
        )
    } else {
        i18n::tf(
            lang,
            if snapshot.direction == "upload" {
                "transfer.sent"
            } else {
                "transfer.received"
            },
            &[("bytes", &human_bytes(snapshot.received))],
        )
    };
    if matches!(snapshot.phase, "downloading" | "uploading") {
        if let Some(speed) = snapshot.speed_bps.filter(|speed| *speed > 0) {
            metrics.push_str(&format!(
                " · {}",
                crate::traffic::speed_label(speed)
            ));
        }
        if let Some(seconds) = snapshot.eta_seconds.filter(|seconds| *seconds > 0) {
            metrics.push_str(&format!(
                " · {}",
                i18n::tf(lang, "transfer.eta", &[("seconds", &seconds.to_string())])
            ));
        }
    }
    ui.add(
        egui::Label::new(
            RichText::new(metrics)
                .size(11.5)
                .color(palette.text_secondary),
        )
        .wrap(),
    );
    if snapshot.total_files > 1 || snapshot.path.is_empty() {
        let counts = i18n::tf(
            lang,
            "transfer.batch",
            &[
                ("completed", &snapshot.completed_files.to_string()),
                ("total", &snapshot.total_files.to_string()),
                ("failed", &snapshot.failed_files.to_string()),
                ("skipped", &snapshot.skipped_files.to_string()),
            ],
        );
        ui.add(
            egui::Label::new(
                RichText::new(counts)
                    .size(11.5)
                    .color(palette.text_secondary),
            )
            .wrap(),
        );
    }
    if let Some(error) = snapshot.error.as_deref().filter(|error| !error.is_empty()) {
        ui.add(egui::Label::new(RichText::new(error).size(11.5).color(palette.danger)).wrap())
            .on_hover_text(error);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use egui::{pos2, vec2, Rect, Shape};

    #[test]
    fn upload_shows_direction_body_progress_and_rate() {
        let mut upload = file("uploading");
        upload.direction = "upload";
        let rendered = render(&[upload], Lang::En, 700., 400., true);
        let text = text(&rendered);
        assert!(text.contains("Uploading 68%"), "{text}");
        assert!(text.contains("12.0 MB/s"), "{text}");
        assert!(text.contains("14"), "{text}");
    }

    fn file(phase: &'static str) -> TransferSnapshot {
        TransferSnapshot {
            path: "Documents/design.pdf".into(),
            direction: "download",
            phase,
            received: 340 * 1024 * 1024,
            total: 500 * 1024 * 1024,
            progress: Some(68),
            speed_bps: Some(12 * 1024 * 1024),
            eta_seconds: Some(14),
            completed_files: 0,
            total_files: 1,
            failed_files: 0,
            skipped_files: 0,
            error: None,
        }
    }

    struct Rendered {
        output: egui::FullOutput,
        rect: Option<Rect>,
    }

    fn render(
        snapshots: &[TransferSnapshot],
        lang: Lang,
        width: f32,
        height: f32,
        dark: bool,
    ) -> Rendered {
        let ctx = egui::Context::default();
        crate::fonts::install(&ctx);
        let palette = Palette::for_dark(dark);
        palette.apply(&ctx);
        let mut rect = None;
        let mut output = egui::FullOutput::default();
        for frame in 0..5 {
            let input = egui::RawInput {
                screen_rect: Some(Rect::from_min_size(pos2(0., 0.), vec2(width, height))),
                time: Some(frame as f64 * 0.3),
                ..Default::default()
            };
            output = ctx.run(input, |ctx| {
                egui::CentralPanel::default().show(ctx, |ui| {
                    rect = draw(ui, snapshots, lang, &palette).map(|response| response.rect);
                });
            });
        }
        Rendered { output, rect }
    }

    fn text_shapes(shape: &Shape, out: &mut Vec<String>) {
        match shape {
            Shape::Text(text) => out.push(text.galley.job.text.clone()),
            Shape::Vec(shapes) => shapes.iter().for_each(|shape| text_shapes(shape, out)),
            _ => {}
        }
    }

    fn text(rendered: &Rendered) -> String {
        let mut labels = Vec::new();
        for shape in &rendered.output.shapes {
            text_shapes(&shape.shape, &mut labels);
        }
        labels.join("\n")
    }

    // Missing the metric row, percentage, or phase must fail at the real drawing boundary.
    #[test]
    fn active_download_renders_phase_percentage_and_valid_metrics() {
        let rendered = render(&[file("downloading")], Lang::En, 420., 320., false);
        let text = text(&rendered);
        for label in [
            "Transfers",
            "Documents/design.pdf",
            "Downloading",
            "68%",
            "340.0 MB / 500.0 MB",
            "12.0 MB/s",
            "About 14 s remaining",
        ] {
            assert!(text.contains(label), "missing {label:?} in {text:?}");
        }
        assert!(rendered.rect.is_some());
    }

    // Stale snapshot estimates must not leak into the verification/saving UI.
    #[test]
    fn nondownloading_phases_hide_speed_and_eta() {
        for (phase, label) in [
            ("preparing", "Preparing"),
            ("verifying", "Verifying"),
            ("saving", "Saving"),
        ] {
            let rendered = render(&[file(phase)], Lang::En, 420., 320., true);
            let text = text(&rendered);
            assert!(text.contains(label), "{text}");
            assert!(!text.contains("MB/s"), "{text}");
            assert!(!text.contains("remaining"), "{text}");
        }
    }

    // A failed result must remain failed and explain why, even with 100% bytes.
    #[test]
    fn recent_failure_shows_reason_without_claiming_completion() {
        let mut snapshot = file("failed");
        snapshot.progress = Some(100);
        snapshot.error = Some("Content verification failed".into());
        let rendered = render(&[snapshot], Lang::En, 420., 320., false);
        let text = text(&rendered);
        assert!(text.contains("Recent results"), "{text}");
        assert!(text.contains("Failed"), "{text}");
        assert!(text.contains("Content verification failed"), "{text}");
        assert!(!text.contains("Completed"), "{text}");
        assert!(!text.contains("100%"), "{text}");
        assert!(!text.contains("remaining"), "{text}");
    }

    #[test]
    fn empty_snapshots_allocate_no_panel() {
        let rendered = render(&[], Lang::En, 420., 320., false);
        assert!(rendered.rect.is_none());
        assert!(text(&rendered).is_empty());
    }

    #[test]
    fn root_batch_renders_fixed_denominator_and_outcome_counts() {
        let mut snapshot = file("downloading");
        snapshot.path.clear();
        snapshot.completed_files = 23;
        snapshot.total_files = 100;
        snapshot.failed_files = 1;
        snapshot.skipped_files = 2;
        let rendered = render(&[snapshot], Lang::En, 420., 320., false);
        let text = text(&rendered);
        assert!(text.contains("Selected files"), "{text}");
        assert!(
            text.contains("Completed 23 / 100 files · Failed 1 · Skipped 2"),
            "{text}"
        );
    }

    fn progress_rects(rendered: &Rendered, fill: egui::Color32) -> Vec<Rect> {
        rendered
            .output
            .shapes
            .iter()
            .filter_map(|shape| match &shape.shape {
                Shape::Rect(rect)
                    if rect.fill == fill && (rect.rect.height() - 6.0).abs() < 0.1 =>
                {
                    Some(rect.rect)
                }
                _ => None,
            })
            .collect()
    }

    #[test]
    fn known_size_download_renders_the_reconstructed_fraction_as_a_bar() {
        let rendered = render(&[file("downloading")], Lang::En, 420., 320., false);
        let bars = progress_rects(&rendered, Palette::light().accent_text);
        assert_eq!(bars.len(), 1, "expected a filled download bar");
        let tracks = progress_rects(&rendered, Palette::light().input_bg);
        assert_eq!(tracks.len(), 1);
        assert!((bars[0].width() / tracks[0].width() - 0.68).abs() < 0.001);
    }

    #[test]
    fn unknown_size_and_preparing_use_loading_feedback_without_a_false_bar() {
        for phase in ["downloading", "preparing"] {
            let mut snapshot = file(phase);
            snapshot.total = 0;
            snapshot.progress = None;
            snapshot.received = 128;
            snapshot.speed_bps = Some(0);
            snapshot.eta_seconds = Some(0);
            let rendered = render(&[snapshot], Lang::En, 420., 320., true);
            let text = text(&rendered);
            assert!(text.contains("128 B downloaded"), "{text}");
            assert!(!text.contains('%'), "{text}");
            assert!(!text.contains("/s"), "{text}");
            assert!(!text.contains("remaining"), "{text}");
            assert!(progress_rects(&rendered, Palette::dark().accent_text).is_empty());
            assert!(rendered.output.shapes.iter().any(|shape| matches!(&shape.shape, Shape::Path(path) if path.stroke.color == egui::epaint::ColorMode::Solid(Palette::dark().accent_text))), "missing loading arc");
        }
    }

    #[test]
    fn completed_zero_byte_file_renders_success_without_estimates() {
        let mut snapshot = file("completed");
        snapshot.received = 0;
        snapshot.total = 0;
        snapshot.progress = Some(100);
        let rendered = render(&[snapshot], Lang::En, 420., 320., false);
        let text = text(&rendered);
        assert!(text.contains("Completed 100%"), "{text}");
        assert!(text.contains("0 B / 0 B"), "{text}");
        assert!(!text.contains("remaining"), "{text}");
        assert!(!text.contains("/s"), "{text}");
    }

    #[test]
    fn panel_feedback_is_localized_in_all_three_languages() {
        for (lang, active, recent, failed, counts, eta) in [
            (
                Lang::ZhCn,
                "下载中",
                "最近结果",
                "失败",
                "完成 23 / 100 项 · 失败 1 · 跳过 0",
                "约剩余 14 秒",
            ),
            (
                Lang::En,
                "Downloading",
                "Recent results",
                "Failed",
                "Completed 23 / 100 files · Failed 1 · Skipped 0",
                "About 14 s remaining",
            ),
            (
                Lang::Ja,
                "ダウンロード中",
                "最近の結果",
                "失敗",
                "完了 23 / 100 件 · 失敗 1 · スキップ 0",
                "残り約 14 秒",
            ),
        ] {
            let mut snapshot = file("downloading");
            snapshot.completed_files = 23;
            snapshot.total_files = 100;
            snapshot.failed_files = 1;
            let rendered = render(&[snapshot, file("failed")], lang, 900., 640., false);
            let text = text(&rendered);
            for label in [active, recent, failed, counts, eta] {
                assert!(text.contains(label), "missing {label:?} in {text:?}");
            }
            assert!(!text.contains("transfer."), "untranslated label: {text}");
            assert!(!text.contains("{seconds}"), "{text}");
        }
    }

    #[test]
    fn long_paths_and_many_results_stay_bounded_in_both_sizes_and_themes() {
        let mut snapshots = vec![file("downloading"); 32];
        for (index, snapshot) in snapshots.iter_mut().enumerate() {
            snapshot.path = format!(
                "documents/{index}/{}report.pdf",
                "very-long-folder-name/".repeat(12)
            );
            snapshot.total_files = 100;
            snapshot.error = Some(
                "A long error reason that should wrap instead of making the panel wider. "
                    .repeat(4),
            );
        }
        for lang in Lang::all() {
            for (width, height) in [(420., 320.), (900., 640.)] {
                for dark in [false, true] {
                    let rendered = render(&snapshots, lang, width, height, dark);
                    let rect = rendered.rect.unwrap();
                    assert!(rect.is_finite(), "{rect:?}");
                    assert!(
                        rect.left() >= 0. && rect.right() <= width + 0.5,
                        "panel overflow at {width}: {rect:?}"
                    );
                    assert!(rect.height() <= 290., "unbounded results: {rect:?}");
                    for shape in &rendered.output.shapes {
                        let bounds = shape.shape.visual_bounding_rect();
                        if bounds.is_positive() {
                            assert!(bounds.is_finite(), "nonfinite shape: {bounds:?}");
                            assert!(
                                bounds.left() >= -0.5 && bounds.right() <= width + 0.5,
                                "horizontal overflow at {width}/{lang:?}/{dark}: {bounds:?}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn paused_tasks_hide_progress_and_both_sync_modes_show_it() {
        use crate::model::Status;
        for status in [
            Status::Paused,
            Status::Pausing,
            Status::AccountError,
            Status::SecurityCodeError,
        ] {
            assert!(!task_is_active(status), "{status:?}");
        }
        for status in [
            Status::Syncing,
            Status::Connecting,
            Status::Completed,
            Status::PartialSuccess,
            Status::Failed,
        ] {
            assert!(task_is_active(status), "{status:?}");
        }
    }

    #[test]
    fn a_live_task_sync_failure_keeps_active_and_recent_failure_feedback() {
        let ctx = egui::Context::default();
        let mut panel = Panel::default();
        let mut failed = file("failed");
        failed.error = Some("Content verification failed".into());
        let rendered = cached_frame(
            &ctx,
            &mut panel,
            0.,
            7,
            task_is_active(crate::model::Status::Failed),
            0.,
            || vec![file("downloading"), failed.clone()],
        );
        let text = text(&rendered);
        assert!(text.contains("Downloading 68%"), "{text}");
        assert!(text.contains("Recent results"), "{text}");
        assert!(text.contains("Content verification failed"), "{text}");
    }

    fn cached_frame(
        ctx: &egui::Context,
        panel: &mut Panel,
        time: f64,
        task_id: u32,
        eligible: bool,
        offset: f32,
        mut query: impl FnMut() -> Vec<TransferSnapshot>,
    ) -> Rendered {
        let mut rect = None;
        let output = ctx.run(
            egui::RawInput {
                screen_rect: Some(Rect::from_min_size(pos2(0., 0.), vec2(420., 320.))),
                time: Some(time),
                ..Default::default()
            },
            |ctx| {
                // Match the existing App's independent event-channel repaint schedule.
                ctx.request_repaint_after(Duration::from_millis(120));
                egui::CentralPanel::default().show(ctx, |ui| {
                    ui.add_space(offset);
                    rect = panel
                        .show(
                            ui,
                            task_id,
                            eligible,
                            Lang::En,
                            &Palette::light(),
                            &mut query,
                        )
                        .map(|response| response.rect);
                });
            },
        );
        Rendered { output, rect }
    }

    #[test]
    fn competing_app_repaints_do_not_requery_active_snapshots_before_300ms() {
        let ctx = egui::Context::default();
        let mut panel = Panel::default();
        let mut queries = Vec::new();
        for (time, expected_record) in [
            (0., 1),
            (0.12, 1),
            (0.24, 1),
            (0.36, 2),
            (0.48, 2),
            (0.60, 2),
            (0.72, 3),
            (0.84, 3),
            (0.96, 3),
            (1.08, 4),
            (1.20, 4),
        ] {
            let rendered = cached_frame(&ctx, &mut panel, time, 7, true, 0., || {
                queries.push(time);
                let mut snapshot = file("downloading");
                snapshot.path = format!("download-{}.pdf", queries.len());
                vec![snapshot]
            });
            assert!(
                text(&rendered).contains(&format!("download-{expected_record}.pdf")),
                "cached record missing at {time}"
            );
        }
        assert_eq!(queries, [0., 0.36, 0.72, 1.08]);
    }

    #[test]
    fn competing_app_repaints_do_not_requery_terminal_history_before_one_second() {
        let ctx = egui::Context::default();
        let mut panel = Panel::default();
        let mut queries = Vec::new();
        for time in [
            0., 0.12, 0.24, 0.36, 0.48, 0.60, 0.72, 0.84, 0.96, 1.08, 1.20,
        ] {
            let rendered = cached_frame(&ctx, &mut panel, time, 7, true, 0., || {
                queries.push(time);
                let mut snapshot = file("failed");
                snapshot.error = Some("Content verification failed".into());
                vec![snapshot]
            });
            assert!(text(&rendered).contains("Content verification failed"));
        }
        assert_eq!(queries, [0., 1.08]);
    }

    #[test]
    fn clipped_detail_never_queries_and_resumes_with_a_fresh_snapshot() {
        let ctx = egui::Context::default();
        let mut panel = Panel::default();
        let mut queries = 0;
        for time in [0., 0.12, 0.24] {
            cached_frame(&ctx, &mut panel, time, 7, true, 400., || {
                queries += 1;
                vec![file("downloading")]
            });
        }
        assert_eq!(queries, 0, "initially clipped provider must not run");
        cached_frame(&ctx, &mut panel, 0.36, 7, true, 0., || {
            queries += 1;
            vec![file("downloading")]
        });
        for (time, offset) in [(0.72, 400.), (1.08, -400.), (1.44, 400.)] {
            cached_frame(&ctx, &mut panel, time, 7, true, offset, || {
                queries += 1;
                vec![file("downloading")]
            });
        }
        assert_eq!(
            queries, 1,
            "cached clipped provider must not run after its deadline"
        );
        let rendered = cached_frame(&ctx, &mut panel, 1.56, 7, true, 0., || {
            queries += 1;
            let mut snapshot = file("downloading");
            snapshot.path = "fresh.pdf".into();
            vec![snapshot]
        });
        assert_eq!(queries, 2);
        assert!(text(&rendered).contains("fresh.pdf"));
    }

    #[test]
    fn task_switch_and_lifecycle_suppression_discard_cached_records() {
        let ctx = egui::Context::default();
        let mut panel = Panel::default();
        let mut queries = 0;
        let first = cached_frame(&ctx, &mut panel, 0., 7, true, 0., || {
            queries += 1;
            vec![file("downloading")]
        });
        assert!(first.rect.is_some());
        let hidden = cached_frame(&ctx, &mut panel, 0.12, 7, false, 0., || {
            queries += 1;
            vec![file("downloading")]
        });
        assert!(hidden.rect.is_none());
        let resumed = cached_frame(&ctx, &mut panel, 0.24, 7, true, 0., || {
            queries += 1;
            let mut snapshot = file("downloading");
            snapshot.path = "resumed.pdf".into();
            vec![snapshot]
        });
        assert!(text(&resumed).contains("resumed.pdf"));
        let switched = cached_frame(&ctx, &mut panel, 0.36, 8, true, 0., || {
            queries += 1;
            let mut snapshot = file("downloading");
            snapshot.path = "other-task.pdf".into();
            vec![snapshot]
        });
        assert!(text(&switched).contains("other-task.pdf"));
        assert!(!text(&switched).contains("resumed.pdf"));
        assert_eq!(queries, 3);
    }

    #[test]
    fn visible_activity_refreshes_without_an_immediate_spinner_repaint() {
        for phase in ["preparing", "downloading", "verifying", "saving"] {
            let rendered = render(&[file(phase)], Lang::En, 420., 320., false);
            let delay = rendered.output.viewport_output[&egui::ViewportId::ROOT].repaint_delay;
            assert!(
                (Duration::from_millis(250)..=Duration::from_millis(300)).contains(&delay),
                "{phase}: {delay:?}"
            );
        }
        let rendered = render(&[file("completed")], Lang::En, 420., 320., false);
        let delay = rendered.output.viewport_output[&egui::ViewportId::ROOT].repaint_delay;
        assert!(
            (Duration::from_millis(900)..=Duration::from_secs(1)).contains(&delay),
            "terminal: {delay:?}"
        );
        let rendered = render(&[], Lang::En, 420., 320., false);
        assert_eq!(
            rendered.output.viewport_output[&egui::ViewportId::ROOT].repaint_delay,
            Duration::MAX
        );
    }

    #[test]
    fn an_offscreen_panel_does_not_keep_polling() {
        let ctx = egui::Context::default();
        let palette = Palette::light();
        palette.apply(&ctx);
        let mut output = egui::FullOutput::default();
        for frame in 0..5 {
            output = ctx.run(
                egui::RawInput {
                    screen_rect: Some(Rect::from_min_size(pos2(0., 0.), vec2(420., 320.))),
                    time: Some(frame as f64 * 0.3),
                    ..Default::default()
                },
                |ctx| {
                    egui::CentralPanel::default().show(ctx, |ui| {
                        ui.add_space(400.);
                        draw(ui, &[file("downloading")], Lang::En, &palette);
                    });
                },
            );
        }
        assert_eq!(
            output.viewport_output[&egui::ViewportId::ROOT].repaint_delay,
            Duration::MAX
        );
    }

    /// Generate a main-thread preview executable recipe instead of adding winit as a dependency.
    #[test]
    #[ignore = "Writes a standalone preview harness to /tmp; run its recipe with desktop display access"]
    fn write_standalone_preview_harness() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let modules = [
            ("i18n", "i18n.rs"),
            ("model", "model.rs"),
            ("theme", "theme.rs"),
            ("fonts", "fonts.rs"),
            ("transfer_progress", "ui/transfer_progress.rs"),
        ];
        let mut source = String::new();
        for (module, file) in modules {
            source.push_str(&format!(
                "#[path = {:?}] mod {module};\n",
                root.join("src").join(file)
            ));
        }
        let definition = std::fs::read_to_string(root.join("src/sync/progress.rs")).unwrap();
        let definition = definition.split("use std::collections").next().unwrap();
        source.push_str(&format!(
            "mod sync {{ pub mod demand {{ {definition} }} }}\n"
        ));
        source.push_str(r#"
use sync::demand::TransferSnapshot;
use std::sync::{Arc, Mutex};

fn fixtures() -> Vec<TransferSnapshot> {
    vec![
        TransferSnapshot {
            path: "设计资料/2026/项目评审与交付说明/最终确认版本/方案说明.pdf".into(),
            direction: "upload", phase: "uploading", received: 340 * 1024 * 1024, total: 500 * 1024 * 1024,
            progress: Some(68), speed_bps: Some(12 * 1024 * 1024), eta_seconds: Some(14),
            completed_files: 23, total_files: 100, failed_files: 1, skipped_files: 0, error: None,
        },
        TransferSnapshot {
            path: "设计资料/待复核附件.pdf".into(), direction: "download", phase: "failed",
            received: 10 * 1024 * 1024, total: 10 * 1024 * 1024, progress: Some(100),
            speed_bps: None, eta_seconds: None, completed_files: 0, total_files: 1,
            failed_files: 1, skipped_files: 0, error: Some("内容校验失败：文件未发布到缓存。".into()),
        },
    ]
}

struct Preview {
    snapshots: Vec<TransferSnapshot>, palette: theme::Palette, frames: u32,
    path: String, saved: Arc<Mutex<bool>>,
}
impl eframe::App for Preview {
    fn update(&mut self, ctx: &egui::Context, _: &mut eframe::Frame) {
        egui::CentralPanel::default().show(ctx, |ui| {
            transfer_progress::draw(ui, &self.snapshots, i18n::Lang::ZhCn, &self.palette);
        });
        self.frames += 1;
        if self.frames == 5 {
            ctx.send_viewport_cmd(egui::ViewportCommand::Screenshot);
        }
        let screenshot = ctx.input(|input| input.events.iter().find_map(|event| {
            if let egui::Event::Screenshot { image, .. } = event { Some(image.clone()) } else { None }
        }));
        if let Some(image) = screenshot {
            let pixels: Vec<u8> = image.pixels.iter().flat_map(|color| color.to_array()).collect();
            image::save_buffer_with_format(&self.path, &pixels, image.size[0] as u32,
                image.size[1] as u32, image::ColorType::Rgba8, image::ImageFormat::Png).unwrap();
            println!("saved {} ({}x{})", self.path, image.size[0], image.size[1]);
            *self.saved.lock().unwrap() = true;
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
        }
        if self.frames > 120 { ctx.send_viewport_cmd(egui::ViewportCommand::Close); }
        ctx.request_repaint();
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    for (width, height) in [(420, 320), (900, 640)] {
        for dark in [false, true] {
            let name = if dark { "dark" } else { "light" };
            let path = format!("/tmp/fnsync-transfer-progress-{name}-{width}x{height}.png");
            let saved = Arc::new(Mutex::new(false));
            let saved_check = saved.clone();
            let palette = theme::Palette::for_dark(dark);
            let options = eframe::NativeOptions {
                viewport: egui::ViewportBuilder::default().with_inner_size([width as f32, height as f32])
                    .with_resizable(false), persist_window: false,
                persistence_path: Some(std::path::PathBuf::from("/tmp/fnsync-transfer-progress-preview-state")),
                ..Default::default()
            };
            eframe::run_native("FNSync transfer progress preview", options, Box::new(move |cc| {
                cc.egui_ctx.set_pixels_per_point(1.0);
                fonts::install(&cc.egui_ctx);
                palette.apply(&cc.egui_ctx);
                Ok(Box::new(Preview { snapshots: fixtures(), palette, frames: 0, path, saved }))
            })).map_err(|error| error.to_string())?;
            if !*saved_check.lock().unwrap() { return Err("Preview closed without a screenshot".into()); }
        }
    }
    Ok(())
}
"#);
        std::fs::write("/tmp/fnsync-transfer-progress-preview.rs", source).unwrap();

        // Read Cargo's current dependency fingerprints, so cached versions are not mixed.
        let fingerprint_dir = std::env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("fingerprint");
        let fingerprint: serde_json::Value = serde_json::from_slice(
            &std::fs::read(fingerprint_dir.join("test-bin-fnsync.json")).unwrap(),
        )
        .unwrap();
        let build = fingerprint_dir
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let mut command = std::process::Command::new("rustc");
        command.args([
            "--edition=2021",
            "--crate-name",
            "fnsync_transfer_progress_preview",
            "-A",
            "dead_code",
        ]);
        // Cargo on this host stores rlibs and native build outputs beneath build/<crate>/<hash>/out.
        for package in std::fs::read_dir(build).unwrap().flatten() {
            if !package.path().is_dir() {
                continue;
            }
            for artifact in std::fs::read_dir(package.path()).unwrap().flatten() {
                let out = artifact.path().join("out");
                if out.is_dir() {
                    command
                        .arg("-L")
                        .arg(format!("dependency={}", out.display()));
                    command.arg("-L").arg(format!("native={}", out.display()));
                }
            }
        }
        for dependency in ["eframe", "egui", "image", "serde", "serde_json"] {
            let wanted = fingerprint["deps"]
                .as_array()
                .unwrap()
                .iter()
                .find(|dep| dep[1].as_str() == Some(dependency))
                .unwrap()[3]
                .as_u64()
                .unwrap();
            let artifact = std::fs::read_dir(build.join(dependency))
                .unwrap()
                .flatten()
                .find(|entry| {
                    let fingerprint = entry
                        .path()
                        .join("fingerprint")
                        .join(format!("lib-{dependency}"));
                    std::fs::read_to_string(fingerprint)
                        .ok()
                        .and_then(|hex| u64::from_str_radix(&hex, 16).ok())
                        .is_some_and(|hash| hash.swap_bytes() == wanted)
                })
                .unwrap();
            let rlib = artifact.path().join("out").join(format!(
                "lib{dependency}-{}.rlib",
                artifact.file_name().to_str().unwrap()
            ));
            command
                .arg("--extern")
                .arg(format!("{dependency}={}", rlib.display()));
        }
        command.args([
            "/tmp/fnsync-transfer-progress-preview.rs",
            "-o",
            "/tmp/fnsync-transfer-progress-preview",
        ]);
        let args: Vec<String> = command
            .get_args()
            .map(|arg| arg.to_str().unwrap().to_owned())
            .collect();
        let mut recipe = String::from("#!/usr/bin/env python3\nimport subprocess\nsubprocess.run(");
        recipe.push_str(
            &serde_json::to_string(
                &std::iter::once("rustc".to_owned())
                    .chain(args)
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        recipe.push_str(", check=True)\nprint('/tmp/fnsync-transfer-progress-preview')\n");
        std::fs::write("/tmp/fnsync-transfer-progress-preview-build.py", recipe).unwrap();
        println!("Generated /tmp/fnsync-transfer-progress-preview.rs and /tmp/fnsync-transfer-progress-preview-build.py");
    }
}
