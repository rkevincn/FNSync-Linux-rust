//! Real Wayland window-lifecycle regression fixture. No accounts or tasks.
struct Window {
    started: std::time::Instant,
}

impl eframe::App for Window {
    fn update(&mut self, ctx: &egui::Context, _: &mut eframe::Frame) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.label("FNSync window cleanup test");
        });
        if self.started.elapsed() > std::time::Duration::from_millis(250) {
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
        }
        ctx.request_repaint_after(std::time::Duration::from_millis(50));
    }
}

fn main() -> eframe::Result {
    for cycle in 0..3 {
        eprintln!("CLEANUP_CYCLE_START {cycle}");
        eframe::run_native(
            "FNSync window cleanup test",
            eframe::NativeOptions {
                viewport: egui::ViewportBuilder::default()
                    .with_app_id("fnsync-cleanup-test")
                    .with_inner_size([300.0, 150.0]),
                ..Default::default()
            },
            Box::new(|_| {
                Ok(Box::new(Window {
                    started: std::time::Instant::now(),
                }))
            }),
        )?;
        eprintln!("CLEANUP_IDLE_START {cycle}");
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    Ok(())
}
