# FNSync 本地修正

来源：eframe 0.29.1（egui 提交 `fe368bacc4a15697e347607e73a56c0299b3d42d`）。许可为 MIT 或 Apache-2.0，原文见本目录的 `LICENSE-MIT` 与 `LICENSE-APACHE`。

唯一功能修正位于 `src/native/run.rs`：Linux 上 `run_app_on_demand` 返回后释放应用，再执行一轮不创建窗口的事件循环，完成 winit 排队的窗口销毁。

FNSync 关闭窗口后会在托盘等待。未经修正时，Wayland 窗口销毁要等到重新打开窗口才执行，桌面可能留下“未知”条目或无响应提示。

验证：在 Wayland 桌面运行 `python3 app/tests/verify_wayland_window_cleanup.py`。该检查使用独立窗口，确认三次关闭／重开时，进入后台等待前均已向合成器发送窗口销毁请求。
