# 安装与构建

## 安装

### 使用 `.deb` 安装包

当前安装兼容性验证覆盖 **Ubuntu 26.04 amd64**。本机直接构建的包依赖该系统的库版本；例如 `0.2.3-20261208.2` 包要求 `glibc ≥ 2.43`。在其他发行版上使用前，请查看[兼容范围](#兼容范围)。

获得安装包后，在它所在的目录运行。以下以 `0.2.3-20261208.2` 为例，其他版本请替换文件名：

```bash
sudo apt install ./fnsync_0.2.3-20261208.2_amd64.deb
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

### 使用前准备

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

脚本自动构建程序与 Nautilus 扩展，输出到 `.work/fusion/dist/`，同时生成 `SHA256SUMS`。默认版本为 `0.2.3-日期`；可用 `REVISION` 指定同一天的修订号。

需要较低 glibc 基线时，可使用 Docker 或 Podman 运行容器构建：

```bash
bash packaging/debian/build-container.sh
```

容器脚本默认使用 Ubuntu 22.04，并检查 `GLIBC ≤ 2.35` 的符号基线；也提供 `ARCH=arm64` 构建选项。这些构建目标仍需在目标系统上验收。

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
| Ubuntu 22.04 容器构建、arm64 | 提供构建脚本，目标系统兼容性仍需验证 |
| 其他发行版、文件管理器 | 需核对库依赖、FUSE 权限及桌面扩展支持 |

既有 NAS、FUSE 与桌面验收记录见[完整同步说明](COMPLETE-SYNC.md)。其他发行版和构建目标需核对库依赖与桌面集成支持。
