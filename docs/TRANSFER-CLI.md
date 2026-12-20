# Linux 同步命令行

安装客户端后，在终端直接运行 `fnsync`，无需进入源码目录。安装方法见[安装与构建](INSTALL.md)。省略 `--transfer` 启动 GUI，完整参数见 `fnsync --help`。

以下示例使用 HTTPS、5667 端口，请将 NAS 地址、共享路径和本地路径替换为自己的。凭据默认从**当前目录**的 `user.wd` 读取，文件格式为：

```text
user=你的NAS用户名
password=你的NAS密码
```

也可在任意 `--transfer` 命令中添加 `--credentials "$HOME/.config/fnsync/user.wd"` 指定已准备好的凭据文件。CLI 独立传输使用凭据文件。如果 NAS 要求两步验证，请在图形界面使用网页授权。

先查询可访问的 NAS 共享根：

```bash
fnsync --transfer shares --host 192.0.2.10
fnsync --transfer list --host 192.0.2.10 --root '/vol1/1000/示例共享'
```

## 双向任务

```bash
fnsync --transfer sync --host 192.0.2.10 --root '/vol1/1000/示例共享' --local "$HOME/FNSync/示例共享" --mode two-way --state "$HOME/.local/state/fnsync/示例共享"
```

默认执行一轮；加 `--duration 3600` 持续轮询一小时。GUI 会持续执行，并在事件通道断开后重新建立会话。`--mode upload` 仅上传，`--mode download` 仅下载；单向模式保留源端删除的文件。

普通双向任务若计划删除的 NAS 条目超过基准远端条目数的 20%（阈值至少为 5），会暂停本轮常规操作。CLI 输出 `blocked_remote_deletes` 后以非零状态结束，包含删除数量、阈值、最多 20 条路径和计划标识。请先核对本地目录或挂载盘是否正常。确认清单后可使用同一 NAS、目录和基准执行一轮，将输出中的 `blocked_remote_deletes.plan_id` 替换到下例。

```bash
fnsync --transfer sync --host 192.0.2.10 --root '/vol1/1000/示例共享' --local "$HOME/FNSync/示例共享" --mode two-way --state "$HOME/.local/state/fnsync/示例共享" --approve-remote-deletes PLAN_ID
```

如果删除清单或候选条目的版本已经变化，请核对 CLI 重新计算的结果。GUI 的普通任务详情也可核对并确认同一批删除。`--approve-remote-deletes` 只适用于单轮双向同步。

如果旧批准对应的计划已经消失（例如恢复本地文件后待删数降回上限内），本轮后续普通同步不执行。JSON 输出 `stale_remote_delete_approval: true` 和过期原因，CLI 以非零状态结束。下一次运行按默认保护重新检查；GUI 保留连接并在下一轮恢复核对。

首次已有不同内容和两侧同时修改均标记冲突并保留两份。双向任务在两侧保存 NAS 原名版本与电脑冲突副本；仅下载只在电脑保存冲突副本；仅上传向 NAS 上传电脑副本，保留 NAS 原名版本或删除状态。基准绑定 NAS 地址、共享根、本地目录；同一任务始终使用同一 `--state`。

若其他人也用网页、SMB 或原版客户端编辑此目录，可给 `sync` 或 `mount` 加 `--preserve-remote`。本地对已有文件的修改另存带唯一名称的副本，本地删除或重命名会保留 NAS 原件。默认按所选模式更新原名文件。

## 按需同步

```bash
fnsync --transfer mount --host 192.0.2.10 --root '/vol1/1000/示例共享' --local "$HOME/FNSync/按需示例共享" --mode two-way --state "$HOME/.local/state/fnsync/按需示例共享"
```

运行期间，文件管理器和普通应用可以直接打开目录。支持范围下载的 NAS 上，已识别的文件管理器、缩略图与索引进程按 256 KiB 分块读取在线文件，每个挂载最多保留 16 个内存块；不再使用 16 MiB 的文件大小门槛。普通应用打开、写打开、下载到本机及离线保留会下载并校验整个文件。GUI 配合 Nautilus 扩展时，下载显示进度圆圈，完成后显示已缓存标识，并及时记录操作日志。服务端缺少范围读取能力时，预览会退回完整下载。使用环境变量 `FNSYNC_RANGE_PREVIEW=0` 启动客户端可以恢复整文件预览。

桌面任务详情可以设置缓存上限（MiB）。0 表示关闭自动回收。超限时优先释放最近较少使用且远端版本仍可核验的缓存对象。任务详情分别计量可释放对象、保护中的对象、迁移备份和恢复数据。

本次开发分支的挂载轮次在元数据锁外执行普通文件远端删除；NAS 删除失败时保留待删记录。此修复不改变普通文件删除的远端语义，也未启用云回收或新的原生 Delete 行为。离线日志基础尚无 CLI／GUI 操作入口，不能视为已支持离线云回收。

`Ctrl+C` 正常卸载并导出已缓存内容；未读取文件仍在 NAS，下次挂载重新显示。可加 `--duration 60` 进行限时运行。

需要 `/dev/fuse` 与 `fusermount3`；本机已通过实际挂载测试。仅上传模式不支持按需下载。缓存位于指定 state 的 `cache/`，包含未上传编辑、冲突和恢复记录，不能在有待上传内容时删除。

## 单文件操作

```bash
# 下载到尚不存在的本地目标
fnsync --transfer download --host 192.0.2.10 --root '/vol1/1000/示例共享' --file '示例.pdf' --output './示例-下载.pdf'

# 创建新文件；同名目标存在时拒绝
fnsync --transfer upload --host 192.0.2.10 --root '/vol1/1000/示例共享' --file '待上传.txt' --input './待上传.txt'

# 更新已有文件，优先传输 COPY/LITERAL 增量，核验提交结果
fnsync --transfer update --host 192.0.2.10 --root '/vol1/1000/示例共享' --file '待上传.txt' --input './修改后.txt'
```

`--file` 是共享根内的相对路径。`mkdir` 创建目录，`delete` 删除普通文件并核验；空目录先核对未过滤的内容，再移入 NAS 回收站，非空目录保留。

## 限制与验证

- 单文件上传、下载、更新、任务同步和按需缓存均分块处理。临时文件、基准和恢复副本需要足够的本地磁盘空间。已在真实 NAS 上验证 257 MiB 加 17 字节文件的完整传输和增量更新。
- 新版客户端按远端目标名称独占提交。在两个独立会话间，持锁期间的写入会被拒绝，旧版本也会在提交前被识别。使用者只需普通 NAS 账号。对于网页、SMB 或原版客户端的同时写入，原名更新仍存在竞争窗口。持锁进程异常退出后需确认所有相关写入已停止，再按报错路径检查残留锁。
- 文件和空目录删除正常同步。目录删除使用 NAS 回收站，执行前检查隐藏文件和被排除内容；并发出现的内容随目录进入回收站，仍可从 NAS 恢复。没有安全目录删除能力的其他后端保留目录并报告 `kept-dir`。
- GUI 使用后台轮询，CLI `sync` 的连接失败会报错结束；保留 state 后重跑即可继续。
- 传输统计记录文件内容/增量与恢复数据，不包含所有握手、HTTP 和签名开销。

完整运行说明见 [COMPLETE-SYNC.md](COMPLETE-SYNC.md)，实现说明见 [DESIGN.md](DESIGN.md)。

```bash
# 验收结果写入当前目录的 analysis/，先创建输出目录
mkdir -p analysis

# 在唯一临时 NAS 子目录完成增量、冲突、删除与普通 FUSE 读写，随后清理
fnsync --transfer verify-sync --host 192.0.2.10 --root '/vol1/1000/示例共享'
```

验收成功记录在当前目录的 `analysis/complete-sync-results.json`。鉴权、token、密钥与同步正文不会写入 trace。

GUI 验收另外依赖源码仓库中的 `analysis/gui_acceptance.py` 和桌面会话，需要在源码根目录执行；仍可使用已安装的程序：

```bash
FNSYNC_VERIFY_GUI=1 fnsync --transfer verify-sync --host 192.0.2.10 --root '/vol1/1000/示例共享'
```

GUI 验收结果写入 `analysis/gui-sync-results.json`。源码构建与测试命令见[安装与构建](INSTALL.md#运行测试)。

真实 NAS 的大文件回归测试名为 `large_file_roundtrip_on_nas`，需设置 `FNSYNC_LARGE_TEST_HOST`、`FNSYNC_LARGE_TEST_ROOT`、`FNSYNC_LARGE_TEST_CREDENTIALS`。双会话互斥和保留原件测试分别为 `live_independent_sessions_exclude_writes_and_release` 和 `preserve_originals_on_nas`，使用对应的 `FNSYNC_PUBLICATION_TEST_*` 变量。每次在共享根创建唯一临时子目录。比较共享快照时应单独运行大文件测试。
