# 来源与许可说明

FNSync 是社区维护的非官方 Linux 客户端，使用 Rust、egui 和 FUSE 实现界面与同步功能，与飞牛官方无隶属关系。

## 参考项目与部分代码来源

开发过程中参考过 [xmlijian/fn-sync-linux-unofficial](https://github.com/xmlijian/fn-sync-linux-unofficial/tree/9c2a0d59c6fc39acb568a35344146ae743c2d38a)项目代码，参考版本为 `9c2a0d5`。参考的部分代码如下：

| 本地位置                                | 来源记录                                         |
| ----------------------------------- | -------------------------------------------- |
| `app/src/traffic.rs`                | 流量采样与限速预约算法；采样实现保留了与参考版本可对应的代码片段。            |
| `app/src/oauth.rs`、`app/src/oauth/` | 网页授权与本地代理保留了参考版本的来源注释。                       |
| `app/src/proto/http.rs`             | FN ID 中继解析部分保留了参考版本的来源注释。                    |
| `app/src/watch.rs`                  | 文件监听模块保留了参考版本的来源注释。                          |
| `app/src/desktop_settings.rs`       | XDG 自动启动部分保留了参考版本的来源注释。                      |
| `app/desktop/nautilus/fnsync.py`    | Python 兼容扩展保留了参考版本的来源注释；本项目另有原生 Nautilus 扩展。 |

参考项目采用 GPL-3.0，相关来源代码的著作权属于原贡献者。许可原文保存在 [fn-sync-linux-unofficial-GPL-3.0.txt](fn-sync-linux-unofficial-GPL-3.0.txt)，保留英文。上述记录不表示这些文件的全部代码来自对方；第三方依赖遵循各自的许可。

本项目内置了 eframe 0.29.1 的本地修正版，用于修复 Linux 关闭窗口后残留 Dock 条目的问题。该依赖采用 MIT 或 Apache-2.0，来源、改动与许可原文见[修正说明](../vendor/eframe/FNSYNC-PATCH.md)。

SQLite 远端快照使用 rusqlite 与 libsqlite3-sys，二者采用 MIT 许可，许可副本随发行包提供。内嵌 SQLite 属于公有领域，来源为 SQLite 项目。

## 图标与图片

当前程序仍使用 `app/assets/fnsync.png` 应用图标和 `app/assets/guide-app-center.png` 引导图片，素材来自飞牛客户端或其界面，权利属于原权利人。

Nautilus 状态角标、传输进度圆圈和加载圆圈由本项目绘制。README 中的客户端截图使用演示数据，来源见[图片说明](../../docs/images/README.md)。

本说明记录当前使用的来源和素材，不代表获得飞牛官方的授权或合作。
