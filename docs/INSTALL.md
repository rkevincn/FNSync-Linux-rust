# 安装与构建

当前应用版本为 **0.2.6**。`fnsync --version` 同时显示应用版本与独立的同步协议声明。安装或更新使用社区 deb/AppImage 包，NAS 端继续使用官方飞牛同步。

当前修订为 `0.2.6-20261217.1`，新增目录扫描的逐路径签名退避。暂时无法取得文件签名时，客户端继续检查其他路径，等到结果完整后再使用新视图。服务器地址编辑与原账号身份核验、三页任务编辑、独立文件窗口和原有同步功能继续保留。

请跳过存在过滤误删风险的中间修订 `.19`。升级前退出旧版，再启动新版，同一任务状态不支持两个版本同时运行。首次同步自动迁移远端快照并保留备份，旧格式仍会重新核验，大目录可能需要较长时间。原有账号、任务基线和未上传内容继续保留。

## 检查新版本

在「设置 → 常规」点击“检查更新”，可查看本项目 GitHub 的最新正式发布。自动检查默认开启，启动后延迟检查，此后每天最多一次，关闭后仍可手动检查。发现更新时显示版本号、说明和发布页入口；应用不会下载安装包或自动重启。升级时按下方安装步骤操作，并先退出旧版。

打包脚本把完整版本（例如 `0.2.6-20261219.1`）通过 `FNSYNC_BUILD_VERSION` 写入程序，`--version` 和设置页显示同一版本。直接使用 Cargo 构建时未指定该变量，会显示开发构建并避免猜测同主版本下的修订先后。使用 `BIN_PATH` 打包已有二进制时，应确保该二进制也以对应的 `FNSYNC_BUILD_VERSION` 编译。

## 安装

### 使用 `.deb` 安装包

本轮在隔离的 **Ubuntu 22.04.5 和 26.04 amd64** 虚拟机验证了对应 deb 的安装、桌面启动、文件管理器扩展及卸载。两个 amd64 包文件名相同，请从对应目录选择。本机直接构建的 `0.2.6-20261217.1` 包要求 `glibc ≥ 2.43`。在其他发行版上使用前，请查看[兼容范围](#兼容范围)。

获得安装包后，在它所在的目录运行。以下以本机当前修订为例，其他版本请替换文件名：

```bash
sudo apt install ./fnsync_0.2.6-20261217.1_amd64.deb
```

如果同目录提供 `SHA256SUMS`，可先校验文件：

```bash
sha256sum -c SHA256SUMS
```

安装后，从应用菜单打开「飞牛同步」，或运行：

```bash
fnsync
```

主包已经包含 Nautilus 原生扩展、Python 兼容扩展和状态图标。`apt` 默认安装推荐依赖，包含本机网页登录所需的 WebKitGTK 组件与中文字体。升级后，请退出并重新启动 FNSync；让文件管理器加载新版扩展可运行：

```bash
nautilus -q
```

随后重新打开「文件」。

### 在文件管理器中合并显示同步目录

该入口只作用于加载了 FNSync 扩展的 Nautilus：43 及以上的原生扩展（`libfnsync-nautilus.so`），以及 42 等版本的 Python 兼容扩展。扩展只在当前会话隐藏 FNSync 自己的按需挂载行，不改挂载位置、不改系统挂载配置，也不禁止命令行卸载；其他文件管理器和文件选择器仍会显示这些设备。

升级后如侧栏没有出现「飞牛云盘」，请确认已在设置中开启该开关、运行过程中至少保存过一个任务，并重新启动「文件」以加载新版扩展。AppImage 独立运行时扩展不会自动安装，此时入口和链接仍可使用，设备行保持原样显示。

如需回退到不认识此开关的旧版本，请先在当前版本关闭开关并确认书签和链接已清理。不要用清空用户配置、删除缓存或强制卸载的方式来回退。

### 使用前准备

源码新增「设置 → 缓存空间」的空间检查、手动清理和默认关闭的定期维护。自动维护每天检查一次，仅整理已移除任务超过 7 天未使用的下载缓存；固定文件、未上传修改及恢复数据会保留。手动清理也会请求活动按需任务释放可重下缓存，并压缩日志数据库的空闲页，保留日志记录。请勿直接删除整个 `~/.config/fn-sync-client`。

实验性功能中的「极简系统托盘图标」可独立启用，切换立即生效。断网恢复修复和这些界面改动需要使用新源码构建，已安装的 `0.2.6-20261217.1` 不会自动改变。

同步根的系统回收站始终属于本地桌面，不受普通隐藏文件开关影响。清空回收站后，明确删除的缓存对象等最后一个文件句柄关闭再释放；未核验的历史副本不自动删除。

1. 在 NAS 的应用中心安装并启用「飞牛同步」，确认账号有目标文件夹的访问权限。
2. 确认电脑能够访问 NAS 地址；连接窗口也支持发现局域网设备及输入 FN ID。
3. 使用按需同步时，系统需要 `/dev/fuse`、`fusermount3` 或 `fusermount`，以及 FUSE 挂载权限。`.deb` 会安装 FUSE 依赖；容器和受限环境可能还需要单独开放设备与挂载权限。

## 源码构建

在仓库根目录执行。需要 Rust stable（`cargo`、`rustc`）、C 编译工具与相关系统开发库。Ubuntu / Debian 可安装：

```bash
sudo apt install build-essential pkg-config dpkg-dev binutils xz-utils \
  libglib2.0-dev libx11-dev libxcb1-dev libxcursor-dev libxi-dev \
  libxrandr-dev libxkbcommon-dev libwayland-dev libegl-dev libgl-dev fuse3
```

### 构建并运行

```bash
cargo build --locked --release --manifest-path app/Cargo.toml
app/target/release/fnsync
```

### 构建 `.deb`

```bash
bash packaging/debian/build.sh
```

脚本自动构建程序与 Nautilus 扩展，输出到 `.work/fusion/dist/`，同时生成 `SHA256SUMS`。默认版本由 Cargo 读取，当前为 `0.2.6-日期`；可用 `REVISION` 指定同一天的修订号。

需要较低 glibc 基线时，可使用 Docker 或 Podman 运行容器构建：

```bash
bash packaging/debian/build-container.sh
```

容器脚本默认使用 Ubuntu 22.04，并检查 `GLIBC ≤ 2.35` 的符号基线，也提供 `ARCH=arm64` 构建选项。当前 amd64 源码已在隔离 Ubuntu 22.04.5 环境完成构建、桌面、FUSE 和 Nautilus 验收。ARM64 已完成交叉构建、包核验和 QEMU 版本入口检查，真机验收按用户 2026-12-16 的要求取消，不作为本轮完成条件。

### 运行测试

```bash
cargo test --locked --manifest-path app/Cargo.toml -- --test-threads=2
bash app/desktop/nautilus/test-native.sh
python3 -m unittest discover -s app/desktop/nautilus -p 'test_fnsync.py'
```

真实 FUSE、NAS 和桌面验收需要额外设备权限、隔离测试目录与账号授权，默认不会全部执行。测试方法和既有验收记录见[完整同步说明](COMPLETE-SYNC.md)与[命令行说明](TRANSFER-CLI.md)。

## 兼容范围

| 项目 | 当前情况 |
| --- | --- |
| Ubuntu 26.04 amd64 | 已有安装、升级、卸载和桌面运行验证记录 |
| fnOS | 已在 fnOS 1.2.1202 上验证网页授权、同步与缓存流程 |
| Nautilus | 已有 Nautilus 50.2.2 的角标、菜单与真实挂载验证记录 |
| Ubuntu 22.04 amd64 | GLIBC_2.35，虚拟机内通过桌面启动、Nautilus 42.6 扩展实例化和 15 项 FUSE 挂载测试 |
| arm64 | Ubuntu22.04交叉构建、GLIBC_2.35与QEMU版本/解包入口通过；真机安装、桌面和内核挂载验收按用户要求延期 |
| 其他发行版、文件管理器 | 需核对库依赖、FUSE 权限及桌面扩展支持 |

既有 NAS、FUSE 与桌面验收记录见[完整同步说明](COMPLETE-SYNC.md)。其他发行版和构建目标需核对库依赖与桌面集成支持。
