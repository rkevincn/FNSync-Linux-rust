# FNSync · 飞牛同步 Linux 客户端

在 Linux 电脑与 fnOS NAS 之间同步文件，支持双向同步、仅上传、仅下载和按需缓存。

这是社区维护的非官方客户端。使用前，请在 NAS 应用中心安装并启用「飞牛同步」。

## 预编译产物

GitHub Actions 自动构建（[工作流](.github/workflows/build.yml)），产物在 ubuntu:22.04 容器中编译，GLIBC 符号基线锁在 2.35：

| 产物 | 架构 | 适用 |
| --- | --- | --- |
| `.deb` | amd64 | Ubuntu 22.04/24.04+、Debian 12+、Mint 21+ |
| `.deb` | arm64 | 同上的 arm64 系统 |
| `.AppImage` | x86_64 / aarch64 | 任意 glibc ≥ 2.35 的发行版 |

**验证状态**：x86_64 已在 Ubuntu 26.04（Nautilus 50.2.2）实机验证；arm64 产物仅经 CI 构建，未做实机验证，欢迎反馈问题。MIPS 等其他架构暂不支持（依赖栈无官方支持）。

## 与官方客户端的不同

核心用途相同：在电脑与 NAS 之间同步文件。FNSync 为 Linux 重新实现了界面、缓存管理和桌面集成。

|         | 官方 Windows / macOS 客户端 | FNSync                      |
| ------- | ---------------------- | --------------------------- |
| 运行平台    | Windows、macOS          | Linux，当前主要验证 Ubuntu 26.04   |
| 文件管理器集成 | 使用对应系统的文件管理器和占位文件机制    | Nautilus 角标、右键菜单与 FUSE 按需目录 |
| 维护与更新   | 飞牛官方发布和维护              | 社区维护，使用 `.deb` 安装和更新        |

名称兼容检查与改名恢复由 Linux 版独立实现，作为实验功能默认关闭。

## 关键功能

### 多任务同步

按 NAS 账号管理多个任务，选择双向、仅上传或仅下载；通过同一个按钮暂停和继续同步。

![多账号与三种同步方向的任务界面](docs/images/tasks-dark.png)

### 按需缓存与传输进度

打开文件时下载，可固定到本机、释放空间或设置缓存上限。传输时显示当前阶段、进度、速度和剩余时间。

![按需任务的缓存设置与文件状态](docs/images/task-details-dark.png)

![上传与下载进度面板](docs/images/download-progress-dark.png)

### 同步日志

按任务、事件和结果筛选日志，查看文件操作与失败原因。

![同步日志与筛选界面](docs/images/logs-light.png)

### 文件管理器中的文件状态

Nautilus 里按需同步的文件状态一目了然：未打开的文件只是云端占位，几乎不占本地空间；双击打开时角标圆圈随下载进度填充，下载校验完成转为已缓存；固定到本机后离线可用。释放空间回到云端占位，取消固定保留缓存；冲突文件有独立角标提示。

![按需同步的文件状态生命周期](docs/images/on-demand-lifecycle.png)

*以上为当前版本的演示界面，账号、路径、日志和传输进度均使用示例数据。*

[设计文档](docs/DESIGN.md) · [安装与构建](docs/INSTALL.md) · [详细使用说明](docs/COMPLETE-SYNC.md) · [命令行](docs/TRANSFER-CLI.md) · [来源与许可](app/licenses/NOTICE.md)
