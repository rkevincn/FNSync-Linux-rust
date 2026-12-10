# README 图片来源

截图更新于 2026-12-08，使用客户端 `0.2.3-20261208.2`。

| 文件 | 内容 | 根 README 使用 |
| --- | --- | --- |
| `tasks-dark.png` | 深色任务页 | 是 |
| `task-details-dark.png` | 深色按需任务详情 | 是 |
| `download-progress-dark.png` | 深色传输进度组件 | 是 |
| `logs-light.png` | 浅色日志页 | 是 |
| `on-demand-lifecycle.png` | 按需文件状态生命周期图（实际角标绘制） | 是 |
| `log-export-light.png` | 浅色日志保存目录窗口 | 否，备用 |
| `download-progress-light.png` | 浅色传输进度组件 | 否，备用 |
| `settings-light.png` | 浅色设置页 | 否，备用 |

任务、详情、日志和设置截图使用客户端 `--screenshot` 模式生成。通过独立的 `XDG_CONFIG_HOME`、`XDG_DATA_HOME` 和 `XDG_CACHE_HOME` 加载演示配置，账号不含凭据，全部任务暂停。账号、域名、路径和日志均为演示数据。

传输进度截图使用独立 eframe 渲染器和演示 `TransferSnapshot` 绘制当前实际进度组件，并裁去窗口下方空白。渲染器不加载账号、任务或 NAS 会话。

日志保存目录截图裁切自当前版本的真实 GUI 窗口，使用隔离的临时演示目录。

以上图片用于界面说明，不代表一次真实 NAS 或 FUSE 验收。`on-demand-lifecycle.svg` 和同名 PNG 使用 `app/desktop/nautilus/emblems/` 中实际角标绘制，PNG 已在根 README 引用，SVG 留作源文件。素材来源与许可说明见 [NOTICE.md](../../app/licenses/NOTICE.md)。
