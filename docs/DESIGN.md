# FNSync 设计文档

修订 `0.2.6-20261217.1` 在远端适配器中独立记录目录扫描的签名失败。内存等待表按相对路径区分文件，使用大小、修改时间和创建时间判断是否需要提前重试。完整批次可单独保存签名缓存，只有完整视图才能用于同步。增量拉取将本轮已见事件位置和已持久化的游标分开，避免重放失败页时反复请求同一个文件。

地址修改核验原 NAS/UID，缺少证明时保留原连接。联网内核挂载与 NAS 移动沿用既有验收，本轮未新增 NAS 实测。ARM64 真机与不同 fnOS 版本兼容性验收按用户要求取消，交叉构建、包验证和现有兼容逻辑保持。以下按日期保留历史架构细节。

2026-12-14当前设计补记：同一机器/同一NAS支持多个账号；按已认证NAS/UID区分授权DID与通道，同账号多任务共用WS。普通/按需长期基线、mtime、原厂精确签名节点、Token保活与事件分页检查点均已实施；大目录file.ls多数据帧必须全部追加，不完整元数据重读保持暂停/错误保护；原厂不回送同connid写入，本机发布日志保持共享任务和重启后的变化可见性。下文的历史架构细节按上述补记理解。


## Linux 0.2.6 当前实现

2026-12-16 任务界面已采用官方式卡片与更多菜单。任务编辑的三个页签共用草稿，运行与过渡阶段可只读查看，保存等待稳定暂停并保持暂停。文件列表使用按任务 ID 管理的原生子视口，共享只读快照、缓存筛选排序结果并仅绘制可见行。主窗隐藏、改名、删除与退出分别处理子窗口生命周期。账号、根路径、同步基线与引擎保持既有绑定。

新增设置/设备上报、可选 ServerRevision、两种冲突偏好、持久化事件快照/游标、绑定完整上传实体和 4 KiB 窗口的恢复、原厂 BLAKE3 base/content 头与独立 Range 下载恢复。默认 NAS 优先；本机优先限于有版本证据的既有文件内容冲突，覆盖前保存 NAS 内容；原件保护优先。目录/删除/新文件同名冲突保留原保护。Linux login1 睡眠信号与真实文件占用分类接入任务状态。


本设计书描述 FNSync 0.2.3 的整体设计：连接与账号、通信协议、同步引擎、按需缓存、名称兼容、桌面集成、界面、命令行、打包与测试。配套文档：[使用说明](COMPLETE-SYNC.md)、[安装与构建](INSTALL.md)、[命令行](TRANSFER-CLI.md)、[来源与许可](../app/licenses/NOTICE.md)。

## 1. 定位与目标

FNSync 是社区维护的非官方飞牛同步 Linux 客户端，在 Linux 电脑与 fnOS NAS 之间同步文件。首个目标环境为 Ubuntu 26.04 LTS（GNOME、Nautilus 50.2.2），分发 amd64 `.deb` 与 AppImage。

它与官方 Windows / macOS 客户端使用同一套 NAS 服务与账号，围绕同一组任务语义实现：

| 能力 | 官方客户端 | FNSync |
| --- | --- | --- |
| 运行平台 | Windows、macOS | Linux |
| 按需同步载体 | Windows 占位机制 / macOS File Provider | FUSE 挂载 |
| 文件管理器集成 | 各系统自带机制 | Nautilus 角标与右键菜单 |
| 分发与升级 | 飞牛官方发布 | `.deb` / AppImage，包管理器升级 |

官方客户端的登录页、任务模式、过滤规则、状态值与日志语义作为行为参照；界面、缓存管理与桌面集成由本项目独立实现。

## 2. 总体架构

单进程 GUI（含托盘）加可独立运行的 CLI，Rust + egui 实现。`app/src/` 按层划分：

| 模块 | 职责 |
| --- | --- |
| `proto/` | 地址与连接类型、登录、鉴权头、WebSocket 帧、事件定义 |
| `oauth/` | NAS 登录页的本地代理与页面桥接 |
| `session.rs` | 账号、会话与本地持久化（`settings.json`、`machine_id`） |
| `sync/client/` | 登录、加密会话、流式上传下载、事件与重连 |
| `sync/delta/` | librsync 兼容的增量签名与差分 |
| `sync/demand/` | FUSE 按需缓存、写回、进度与名称动作 |
| `sync/runner/` | 真实文件操作、原子账本、基准与恢复 |
| `sync/`（其余） | 网关编码、远端接口、对账、写锁、传输编码 |
| `ui/` | 向导、任务页、日志页、设置页与组件 |
| `tray.rs`、`lifecycle.rs` | 托盘、启动/关机流程与单实例激活 |
| `watch.rs` | 本地文件监听与事件合并 |
| `desktop_ipc.rs`、`desktop_settings.rs` | 单实例 IPC、XDG 自启动与设置脱敏 |

外部配套：

- `app/desktop/nautilus/` — Nautilus 原生扩展（C）与 Python 兼容层；
- `app/vendor/eframe/` — 修补过的 eframe 0.29.1（改动说明见 [FNSYNC-PATCH.md](../app/vendor/eframe/FNSYNC-PATCH.md)）；
- `packaging/` — Debian 与 AppImage 打包；
- `analysis/` — GUI 与完整同步的验收记录。

数据流：GUI / CLI → 任务（`tasks.rs`）→ 会话（`session.rs`）→ 协议层 → NAS。按需任务由 FUSE 挂载承接本地文件系统操作；Nautilus 扩展经 Unix 套接字查询 GUI 进程内的状态快照。

## 3. 连接与账号

### 3.1 连接类型

地址层支持官方的三种连接类型（`proto/addr.rs` 的 `ConnType`）：

- `FnLan`：局域网直连 IP / 域名，HTTPS 可开关、端口可调；
- `FnProxy`：FnConnect 中继。地址是 FnConnect ID（fnid），先经 `https://{fnid_host}/api/v1/fn/con` 解析为真实地址；中继 WebSocket 请求附加 `Cookie: mode=relay`；
- `FnP2P`：官方端由连接 SDK 打洞后直连；本客户端在地址与端口处理上与直连一致。

局域网设备可用 mDNS 发现（`mdns.rs`）。

### 3.2 登录与账号

创建任务时在 NAS 提供的登录页完成授权：客户端启动本地代理承载登录页，只接收本次授权窗口、用户所选 NAS 来源与当前一次性事务的结果；关闭、超时或取消即作废。验证通过后原子保存长期凭据，继承当前私有文件权限（0600）。

账号字段与官方一致：`token`、`secret`、`long_token`、`cookie`、`uid`、`machine_id`，另兼容密码登录。同一账号的凭据续期由单个请求执行，其他任务等待其结果；网络断开进入退避重试；授权被撤销仅将该账号提示「需重新授权」。已保存账号再次创建任务仍从「同步设备」开始；更换账号必须显式选择绑定，旧任务不会被转向新账号。

## 4. 通信协议

### 4.1 通道

客户端使用两条 WebSocket 与一组 HTTP 端点：

| 通道 | 用途 |
| --- | --- |
| `wss://{host}:{port}/websocket?type=main` | 控制 / 系统 API 主通道，握手 10 秒超时，忽略证书错误（自签证书 NAS 可用） |
| `wss://{host}:{port}/sync/event/register` | 事件推送，携带 `x-session` 会话 ID |

事件通道帧格式：`base64(HMAC-SHA256(secret, json)) + json`，`secret` 为登录返回的 base64 16 字节密钥；`reqid` 共 28 位 = 秒级 hex(8) + 会话 hex(8) + 递增计数(12)。未签名请求会被服务端以 `65534 E_REQ_SIGN` 拒绝。

### 4.2 同步网关 `/sync/*`

同步数据不走 WebSocket，走独立的 HTTP 端点（`sync/gateway.rs`）：

| 端点 | 用途 | `x-magic` 操作码 |
| --- | --- | --- |
| `/sync/comm` | 探活与动作指令（`x-comm-action`） | — |
| `/sync/event/register` | 事件通道升级 | — |
| `/sync/travel` | 目录遍历 | `465302` |
| `/sync/upload` | 请求上传，`x-need-rsync` 决定全量或增量 | `137510` |
| `/sync/gensign` | 计算签名 / 版本 | `563334` |
| `/sync/genapply` | 提交数据 | `30869` |
| `/sync/gendiff` | 差异计算 | `37766` |
| `/sync/delete` | 删除 | `362308` |

请求要点：

- 路径放在 `x-file` / `x-watch-root`：base64 的 UTF-8 绝对路径；
- 用户内容位于 `/vol{n}/{uid}/{共享名}/...`，卷与 UID 从共享目录响应获取；
- 通用头：`authorization: Bearer <token>`、`x-connid`、`x-trace-id`、`x-ops-hash`、`x-uid`、`x-sync-mode`（2 = 只下载，3 = 双向或只上传）、`x-nonce`、`x-tm`、`x-user-token`、`x-bodylen`；
- 遍历请求体是 protobuf：递归深度、是否含隐藏文件、排除的扩展名（可重复）；
- `Range` 支持断点续传；`x-path-generation` 参与重命名冲突处理。

### 4.3 请求签名 `x-sign`

```text
nonce    100000..1000000 随机数
joined   [SIGN_SECRET, path, nonce, timestamp, md5(payload), apiKey] 以 "_" 连接
输出     nonce=..&timestamp=..&sign=<md5(joined)>
```

GET 请求对排序后的 query string 签名，其余对原始 body 文本签名；盐与 apiKey 与 NAS 自带 Web 端一致（`proto/sign.rs`、`proto/authx.rs`）。

### 4.4 会话加密

`/sync/*` 响应在会话建立后自动加密，需要先完成握手：

- 密钥协商 X25519，载荷加密 ChaCha20-Poly1305（`sync/wire.rs`），帧头携带方向与递增序号；
- `sync/crypt.rs` 另提供 frp 风格的 PBKDF2-HMAC-SHA1 → AES-128-CFB 原语（64 轮、16 字节输出、key 作 IV），作为兼容备用的原语模块，不在主流程默认启用。

### 4.5 版本模型

每个文件有 `server_version` 与 `content_version` 两条版本号，持久化于任务基准（本地根、远端根、本地路径、远端路径、两条版本、更新时间）。服务端不强制拒绝过期版本，因此客户端在写入前重新核对远端签名（见 5.4）。

## 5. 同步引擎

### 5.1 任务模型

一个任务绑定 NAS 路径与本地文件夹，含同步模式、状态与按需开关（`open_cloud`）。三种模式语义与官方一致：

| 模式 | 规则 |
| --- | --- |
| 双向同步 | 两侧修改实时同步到对方 |
| 仅上传 | 仅电脑数据同步到 NAS；电脑删除不删除 NAS 文件 |
| 仅下载 | 仅 NAS 数据同步到电脑；NAS 删除不删除电脑文件 |

单向模式中的「保留」是刻意语义：另一侧的删除不镜像回来。

### 5.2 过滤规则

每个任务可配置隐藏文件、扩展名、文件大小上下限和时间范围。扩展名用逗号分隔，`tmp`、`temp`、`crdownload` 及 CAD 锁文件后缀 `dwl`、`dwl2` 始终排除，不区分大小写，也不受自定义后缀过滤开关影响。被过滤的文件不参与同步，按需任务中也不显示为占位文件。

### 5.3 增量传输

纯 Rust 实现 librsync 兼容差分（`sync/delta.rs`）：CRC31/MD4 签名、COPY/LITERAL 差分与流式重建；差分生成输入窗口最大 4 MiB，输出上限 256 MiB 并校验目标长度。上传流程：本地计算签名 → 服务端差异计算 → 客户端重建落地；无差异时服务端返回无需传输。

### 5.4 基准、三方合并与冲突

- 每个路径独立保存本地与远端基准，绑定本地根、NAS 根与服务端地址，防止错误 NAS 根复用基准；
- 双向同步按两侧相对基准的变更做三方合并：单侧修改传播，单侧删除同步删除；两侧内容相同直接合并；
- 不同修改 → 保留 NAS 原件与本地冲突副本，副本同时上传，两侧都能看到两个版本；修改/删除冲突保留修改内容并报告；
- 只有执行并核验成功的操作才提交基准；失败项保留旧基准供重试；扫描失败、权限错误不得当作删除；
- 版本判定使用内容签名摘要，能检测同大小、同秒修改，不依赖秒级 mtime。

### 5.5 提交与并发

- 更新前暂存源文件并保存旧内容；
- 使用 NAS 原生「独占建目录」按目标名加锁（`sync/client/publication.rs`），记录持有者身份，锁内复查版本与内容签名后再提交；
- 所有新版客户端对同一名称的建目录、写入和删除共享此锁；
- 异常断开时无法确认释放结果则保留锁供人工检查；
- 服务器对跨客户端（网页、SMB、官方客户端）的陈旧版本缺少强制校验，锁只协调参与本协议的写入者；
- 远端用户目录的递归删除会影响其他客户端新创建的子文件，执行器保留此类目录并报告。

### 5.6 回收站过滤

本地回收站元数据（`.Trash-1000/info/*.trashinfo` 等）被任务过滤规则命中时，替换与删除保持本地语义：不产生冲突副本、不影响 NAS 内容；非过滤文件仍执行原有内容保护。

## 6. 按需同步（FUSE）

### 6.1 架构

Linux 没有 File Provider，按需同步以 FUSE 挂载实现（fuser 0.16，内核协商 ABI 7.31）。挂载点呈现完整远端目录、大小与时间；`list` / `stat` 不下载内容；普通程序 `read` 才取内容到持久缓存。首次启用前把已有本地文件迁入缓存，不遮盖、不丢弃原文件。

### 6.2 缓存模型

- manifest：目录树与条目元数据；
- objects：完整下载或持久编辑的内容；
- journal：崩溃恢复记录；
- 固定（pin）意图持久化记录：断网时显示等待，重启后续传；
- 磁盘配额按任务设置干净缓存上限，超限按最近访问顺序安全释放；固定、脏、冲突、打开中的缓存一律保留。

### 6.3 读取与预览

- 只读打开走范围读取（Range），16 MiB 预览上限、256 KiB 读取块、热块缓存；范围预览不改变持久缓存状态；
- 写打开、截断、改名、移动、显式下载和固定仍先完整下载；
- 读取期间同版本只获取一次；远端版本变化使干净缓存失效；dirty 与远端变化冲突时保留两份。

### 6.4 目录轮询

大目录树分批核对：每轮根目录 + 最近访问的 32 个目录 + 最多 8 个轮转目录；目录列表失败不提交部分结果，继续沿用上一份 manifest；远端缺失连续 3 轮确认才从视图删除。NAS 不支持范围读取时，按需预览回退为完整下载并提示。

挂载前按目录复核签名：稳定目录的未命中文件共用两次列表，全命中目录只列一次；列表变化或 NAS 通知会丢弃该批新签名，重试一次后回退逐文件核验。成功复核时间原子保存到 `remote-stamps.json`，命中不延长有效期，暂停继续保留按需签名模式，实际切换任务模式仍使旧签名失效。

正常卸载把成功导出的文件 SHA-256 写入 manifest。再挂载时识别原样导出的旧副本，即使 NAS 已更新也不把它当成本地编辑；导出记录绑定到本次迁移目录，在移动后全文复查与备份哈希一同落盘后消费。新内容复制时同时哈希并核对文件身份、元数据和路径；保留备份在挂载后继续全文检查，以捕获旧描述符与共享映射写入。挂载失败尝试恢复原目录，缓存与未上传编辑仍保留。

启动活动依次显示连接、读取缓存清单、核对 NAS 目录、核对本地文件、挂载和首轮检查。`startup-timing` 任务日志记录各阶段毫秒数、目录请求数、签名命中/重取数、哈希文件数和读取字节；仅包含任务标识和汇总数据。

### 6.5 写回与恢复

- 写操作进入缓存与持久 dirty 状态，`close` / `fsync` / 调度器触发远端写回；失败保留可恢复内容并报告；
- 卸载导出已缓存内容，不把未读取文件伪装成完整本地文件；
- 恢复仅操作身份相符、持有缓存锁、mountinfo 精确匹配且 `ENOTCONN` 的死挂载。

### 6.6 进度与状态

`TransferSnapshot` 按阶段发布：`preparing` / `downloading` / `verifying` / `saving` / `completed` / `failed`。速度按传输正文的网络字节计，不计协议字节；剩余时间按近期速率估算。Nautilus 角标与客户端任务详情使用同一份状态。

## 7. 跨平台名称兼容

### 7.1 目标

与官方 Windows / macOS 客户端共用 NAS 目录时，检测大小写与名称兼容冲突，避免覆盖、误删、合并不同目录或重新上传已删除目录。

### 7.2 兼容键与保护模式

- 保留原始路径用于 NAS 请求、本地访问与旧基准；兼容键仅用于发现冲突（`sync/path_rules.rs`）；
- 兼容键：Unicode NFC → 完整 case folding → 再次 NFC，使用维护完整的 Unicode 数据实现，不用 `to_lowercase` 代替；
- 默认保护模式：冲突双方内容与名称保留，仅停止涉及路径的自动修改并提示原因（例如「Music 与 music 在 Windows/macOS 上可能指向同一路径」），其他路径继续同步；
- 同目录 `A.txt` 与 `a.txt` 判冲突；父目录有碰撞时保护整个子树；
- 检查 Windows 禁用字符、控制字符、设备保留名与尾部空格 / 句点，逐项报告原因，不自动替换字符。

### 7.3 持久改名

远端改名使用 NAS 文件管理 RPC `file.rename`（字段：源路径、新 basename，限同父目录）。仅改大小写（`Music → music`）作为独立的服务端重命名处理，不使用复制加删除。`rename-intents/` 持久记录操作 UUID、源 / 目标原名、预期基准与阶段（`prepared` → `submitted` → `verified`）：

- 先将 `submitted` 落盘再发送 RPC；已提交记录恢复时只读核实，不重发；
- 响应超时后保留原内容与记录，下轮核实源 / 目标；只有确认旧名消失、新名唯一存在且内容一致，才迁移路径映射与基准；
- 已核实收据进入清理队列，确认锁清理后才移除，避免旧收据阻碍后续同路径改名。

### 7.4 实验开关

未被原厂证据确认的扩展策略由单一实验开关「实验性名称兼容与改名优化」控制（默认关闭）：大小写碰撞冻结、Unicode 兼容、Windows 禁名阻塞、歧义拼写长期保护、NAS 大小写改名优化。普通改名、路径 / 版本校验、对象身份、内容冲突保留不随开关失效。配置持久化于 `name-compatibility.json`，是 GUI、后台任务、FUSE 与 CLI 的唯一开关来源；写入采用控制锁、临时文件、fsync 与原子替换。

## 8. 桌面集成

### 8.1 Nautilus 扩展

原生扩展（`fnsync-nautilus.c`）与 Python 兼容层（`fnsync.py`）通过当前用户运行目录内的 Unix 套接字与 GUI 进程通信：批量查询状态、提交动作、接收状态变化。服务端校验同一用户身份、活动挂载与根内相对路径；状态来自内存快照，列目录不登录 NAS、不读文件内容；连接失败时隐藏动作并清除过期角标。

按需任务内的文件与目录右键菜单：

| 菜单 | 行为 |
| --- | --- |
| 下载到本机 | 后台完整下载、校验、落盘，完成后显示「已缓存」 |
| 始终保留在本机 | 持久记录固定意图，下载完整内容后显示「离线可用」 |
| 释放本地空间 | 仅释放可安全恢复的干净缓存；正在使用、已固定、冲突、待上传的文件给出具体原因 |

角标状态：在线、已缓存、已固定、待上传、冲突、传输中（进度圆圈 50 档）、加载中（8 帧动画）、等待中。挂载暂停或卸载后停止发布该挂载的文件状态。

### 8.2 托盘与窗口

- 托盘支持 X11 与 Wayland，唤回主窗口；
- 重复启动通过同一入口激活原有窗口（`desktop_ipc.rs`，支持 `XDG_ACTIVATION_TOKEN`）；
- 关闭窗口先销毁窗口再等待托盘操作完成（`tray.rs`）；
- eframe 0.29.1 修正版修复 Linux 关闭窗口后 Dock 条目残留的问题（`app/vendor/eframe/`，见 [FNSYNC-PATCH.md](../app/vendor/eframe/FNSYNC-PATCH.md)）。

### 8.3 自启动与生命周期

开机自启写入 XDG 用户自启动目录；启动与关机显示进度提示。「暂停」立即反馈，并在处理完在途操作、保存缓存、卸载按需目录、导出已缓存文件后完成。

## 9. 用户界面

egui 单窗口界面，三语词条（zh-CN 默认，另有 en、ja，`locales/`），明暗主题跟随系统：

- **向导**：连接 NAS（地址 / FnConnect / mDNS 发现）→ NAS 登录页 → 规则设置；
- **任务页**：多账号分组与三种同步方向的任务卡片；
- **任务控制**：用户意图（RunIntent：running / paused）与后台阶段（Starting / Running / Pausing / Paused / Stopping）分离；卡片与详情页共用同一动作映射（继续同步 / 暂停同步 / 重试同步 / 修复连接）；启动阶段提示「连接 NAS → 加载同步记录或恢复缓存并挂载 → 核对两端文件」；
- **任务详情**：按需任务展示缓存设置、文件状态与传输进度（阶段、百分比、速度、剩余时间、批量统计）；
- **日志页**：按任务、事件与结果筛选；导出日志或保存脱敏诊断摘要前选择目录，同名文件保留、新文件自动加序号；
- **设置页**：界面、速度限制、日志清理、开机自启、实验性名称兼容开关与更新方式。

界面截图用 `--screenshot` 模式与隔离的 `XDG_CONFIG_HOME` / `XDG_DATA_HOME` 演示配置生成，账号、路径、日志与传输进度均为示例数据（见 [图片说明](images/README.md)）。

## 10. 命令行

`fnsync --transfer` 独立执行真实传输，与 GUI 共用引擎与任务锁：`shares`、`list`、`sync`、`mount`、`download`、`upload`、`update`、`verify-sync`。凭据使用 key=value 文本文件（默认 `user.wd`，见 `cli.rs`）。完整用法与验收命令见 [TRANSFER-CLI.md](TRANSFER-CLI.md)。

## 11. 打包与分发

- Debian：`packaging/debian/`（容器构建 `build-container.sh`，本机构建 `build.sh`），amd64 `.deb`，主程序、图标与启动器（`fnsync.desktop`）安装到稳定路径，升级走包管理器；
- AppImage：`packaging/appimage/build-appimage.sh`；
- `app/install-desktop.py` 负责桌面文件、图标与 Nautilus 扩展的安装与登记；
- 扩展包声明对应发行版的 Python / GI 依赖。

## 12. 安全与隐私

- 账号凭据仅存于 `settings.json`（0600 权限）与 `machine_id`，继承私有文件权限；
- 日志、角标与诊断导出经统一脱敏（`desktop_settings.rs`）：`token=<redacted>`，密码、Cookie、Authorization 与签名值不落日志；
- 传输层会话使用 X25519 + ChaCha20-Poly1305 认证加密；
- 按需范围预览不改变持久缓存状态；界面截图与验收数据均使用演示或临时数据。

## 13. 测试与验收

分层验证，机器生成的验收记录保存在 `analysis/`：

- 单元测试覆盖协议编解码、签名、差分、三方合并、基准事务、缓存状态机与 FUSE 回调；真实文件系统挂载用例默认不运行，须显式 `FNSYNC_FUSE_TEST=1`；
- 面向真实 NAS 的测试（`app/src/oauth/live_tests.rs`）以 `FNSYNC_LIVE=<host:port>` 环境变量开启，串行执行；GUI 联动验收加 `FNSYNC_VERIFY_GUI=1`；
- GUI / 完整同步 / 按需挂载验收脚本 `analysis/gui_acceptance.py`，产物即 [complete-sync-results.json](../analysis/complete-sync-results.json)、[gui-sync-results.json](../analysis/gui-sync-results.json) 与 [complete-sync-verification.json](../analysis/complete-sync-verification.json)；
- 基准测试：`traffic/loopback_benchmark.rs`（吞吐）、`watch/scheduling_benchmark.rs`（调度）；
- 测试只在临时 / UUID 隔离目录内创建与清理内容，不影响用户已有文件。

## 14. 许可与来源

本项目整体采用 GPL-3.0（根目录 [LICENSE](../LICENSE)）。开发过程对照参考项目 [xmlijian/fn-sync-linux-unofficial](https://github.com/xmlijian/fn-sync-linux-unofficial)（GPL-3.0），部分模块保留来源注释，对照关系见 [NOTICE.md](../app/licenses/NOTICE.md)。内置的 eframe 0.29.1 修正版采用 MIT / Apache-2.0 双许可。应用图标与引导图来自飞牛客户端或其界面，权利属于原权利人；Nautilus 角标与进度圆圈由本项目绘制。

---

文档对应版本：FNSync 0.2.3（2026-12-08）。
