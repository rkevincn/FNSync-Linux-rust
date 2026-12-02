//! fnOS 系统 WebSocket 协议（实测自 0.9.3）。
//!
//! 这是桌面客户端真正要说的语言，和早期推测的 HTTP 接口不同。
//! 以下帧格式依据公开 Web 客户端的行为验证：
//!
//! ```json
//! // 请求
//! {"req":"appcgi.resmon.gen","reqid":"6b0d3ec86b0d3ec80000000f002e","rev":"0.1","data":{}}
//! // 响应
//! {"req":"appcgi.resmon.gen","reqid":"6b0d3ec86b0d3ec80000000f002e","result":"succ",
//!  "rev":"0.1","data":{"item":{"cpuBusy":5,"memPercent":28}}}
//! // 心跳
//! {"res":"pong"}
//! // 首帧（会话建立）
//! {"si":"123456789012","result":"succ","reqid":"6b0d3ec86b0d3ec80000000f002c"}
//! ```
//!
//! ## 端点
//!
//! Web 端用 `/websocket`，并按用途分成多个：
//!
//! | 路径 | 用途 |
//! | --- | --- |
//! | `/websocket?type=main` | 主通道 |
//! | `/websocket?type=timer` | 定时轮询（资源监视等） |
//!
//! 桌面客户端同样使用 `/websocket?type=main`，两者一致。
//!
//! ## 命名
//!
//! `req` 的名字是 `appcgi.<模块>.<版本>.<方法>`，例如
//! `appcgi.sac.ups.v1.list`、`appcgi.resmon.gen`。
//! 旧式命名（`user.login` 这种不带 `appcgi.` 前缀的）也在使用，
//! 属于另一套 HTTP 路由，两者不要混用。
//!
//! ## reqid
//!
//! 形如 `6b0d3ec86b0d3ec80000000f002e`：前 16 位 hex 是会话/时间戳前缀，
//! 后面是递增计数器。客户端只要求唯一，服务端原样回传，所以本地实现
//! 可以用「毫秒时间戳 + 计数器」生成，不必完全一致。

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

/// 协议版本，实测固定为 `0.1`。
pub const REV: &str = "0.1";

/// 请求信封。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Request {
    pub req: String,
    pub reqid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rev: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

impl Request {
    pub fn new(req: impl Into<String>, data: serde_json::Value) -> Self {
        Self {
            req: req.into(),
            reqid: next_reqid(),
            rev: Some(REV.to_string()),
            data: Some(data),
        }
    }

    /// 无 `data` 的请求（心跳、登录等）。
    pub fn bare(req: impl Into<String>) -> Self {
        Self {
            req: req.into(),
            reqid: next_reqid(),
            rev: Some(REV.to_string()),
            data: None,
        }
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}

/// 响应信封。`data` 的形态取决于 `req`。
#[derive(Debug, Clone, Deserialize)]
pub struct Response {
    #[serde(default)]
    pub req: String,
    #[serde(default)]
    pub reqid: String,
    #[serde(default)]
    pub result: String,
    #[serde(default)]
    pub errmsg: Option<String>,
    #[serde(default)]
    pub errno: Option<i64>,
    #[serde(default)]
    pub data: Option<serde_json::Value>,
    /// 首帧的会话 id。
    #[serde(default)]
    pub si: Option<String>,
    #[serde(default)]
    pub res: Option<String>,
    /// 有些响应把业务字段直接放在顶层（如 `user.info` 的 `userInfo`），
    /// 不在 `data` 里。这里保留原始对象以便按需读取。
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

impl Response {
    pub fn is_ok(&self) -> bool {
        self.result == "succ"
    }

    /// 心跳应答。
    pub fn is_pong(&self) -> bool {
        self.res.as_deref() == Some("pong")
    }
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

thread_local! {
    /// 会话前缀：真实客户端用同一会话内稳定的 8 位 hex。
    static SESSION_PREFIX: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// 设置本线程的 reqid 会话前缀（首次调用 `next_reqid` 时自动生成）。
pub fn set_session_prefix(p: u32) {
    SESSION_PREFIX.with(|c| c.set(p));
}

fn session_prefix() -> u32 {
    SESSION_PREFIX.with(|c| {
        let mut v = c.get();
        if v == 0 {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.subsec_nanos())
                .unwrap_or(1);
            v = nanos | 1;
            c.set(v);
        }
        v
    })
}

/// 生成一个 `reqid`。
///
/// 格式实测为「8 位秒级 hex + 4 位十六进制计数 + 若干 0」，**总长 32 位**。
/// 之前用「毫秒 + 计数器」拼 32 位，服务端把能回显的 reqid 截成了 31 位，
/// 导致按 reqid 匹配时永远对不上、请求看似超时。
pub fn next_reqid() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed) & 0xffff_ffff_ffff;
    // 真实客户端实测用 28 位：
    //   8 位秒级 hex + 8 位会话前缀 + 12 位递增计数
    // 例：6b0e538f6b0e538f000000a30004
    //
    // 之前用 31 位（秒+计数+补零）虽然服务端也接受，但和真实格式不同，
    // 不能依赖它行为一致。
    let session = session_prefix();
    format!("{:08x}{:08x}{:012x}", secs, session, n)
}

/// Web 端连接的两条通道。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Channel {
    Main,
    Timer,
}

impl Channel {
    pub fn query(self) -> &'static str {
        match self {
            Channel::Main => "main",
            Channel::Timer => "timer",
        }
    }

    pub fn path(self) -> String {
        format!("/websocket?type={}", self.query())
    }
}

/// 已知的 `appcgi.*` 方法名，按用途分组。
///
/// 这些是从 Web 端代码里直接读出的字符串常量，不是推测；
/// 但**没有逐个对真实服务端验证**，因此调用失败时要按服务端返回的
/// `errmsg` 处理，而不是假设它们都存在。
pub mod req {
    // 用户（注意：登录用旧式 `user.login`，不是 `appcgi.user.login`）
    pub const USER_LOGIN: &str = "appcgi.user.login";
    pub const USER_LOGOUT: &str = "appcgi.user.logout";
    pub const USER_INFO: &str = "appcgi.user.info";
    pub const USER_LIST: &str = "appcgi.user.list";

    // 资源监视（已实测可用）
    pub const RESMON_GEN: &str = "appcgi.resmon.gen";

    // 桌面
    pub const DESKTOP_CONFIG: &str = "appcgi.sac.desktop.v1.getConfig";

    // ---------------------------------------------------------------------
    // 备份与同步（`BackupAndSync` 前端模块里读出的方法名）
    // ---------------------------------------------------------------------
    //
    // 实测状态（管理员账号，fnOS 0.9.3 / 备份应用未安装）：
    //   * `nas.find`、`storage.list` → result=succ，但**没有 data**
    //   * `task.list` → errno=100000002 E_PARAM_ERROR
    //   * 其余 → 同样的参数错误或不存在
    //
    // 参数 `task.list` 是 `{direction: "BackupLocalData"}`，
    // 但服务端仍报参数错误，因此这里只记录方法名，调用方需按服务端
    // 返回如实处理，不要假定它们可用。

    /// 备份任务列表。参数 `{direction}`，见 [`BackupDirection`]。
    pub const BACKUP_TASK_LIST: &str = "appcgi.backup.task.list";
    pub const BACKUP_TASK_ADD: &str = "appcgi.backup.task.add";
    pub const BACKUP_TASK_UPDATE: &str = "appcgi.backup.task.update";
    pub const BACKUP_TASK_DELETE: &str = "appcgi.backup.task.delete";
    pub const BACKUP_TASK_RUN: &str = "appcgi.backup.task.run";
    pub const BACKUP_TASK_STOP: &str = "appcgi.backup.task.stop";
    pub const BACKUP_TASK_ENABLE: &str = "appcgi.backup.task.enable";
    pub const BACKUP_TASK_DISABLE: &str = "appcgi.backup.task.disable";
    pub const BACKUP_TASK_DETAIL: &str = "appcgi.backup.task.detail";
    pub const BACKUP_TASK_OPERATIONS: &str = "appcgi.backup.task.operations";

    /// 备份存储（远端 NAS / 网盘等）。
    pub const BACKUP_STORAGE_LIST: &str = "appcgi.backup.storage.list";
    pub const BACKUP_STORAGE_ADD: &str = "appcgi.backup.storage.add";
    pub const BACKUP_STORAGE_UPDATE: &str = "appcgi.backup.storage.update";
    pub const BACKUP_STORAGE_DELETE: &str = "appcgi.backup.storage.delete";
    pub const BACKUP_STORAGE_QUOTA: &str = "appcgi.backup.storage.getQuota";
    pub const BACKUP_STORAGE_LIST_DIR: &str = "appcgi.backup.storage.listDir";
    pub const BACKUP_STORAGE_CREATE_DIR: &str = "appcgi.backup.storage.createDir";
    pub const BACKUP_STORAGE_CHECK: &str = "appcgi.backup.storage.checkConnection";

    pub const BACKUP_NAS_FIND: &str = "appcgi.backup.nas.find";

    // ---------------------------------------------------------------------
    // 文件系统（实测：登录可用，但目录列举语义受限）
    // ---------------------------------------------------------------------

    /// 列出目录。
    ///
    /// **实测注意**：在 fnOS 0.9.3 上，无论 `path` 传什么（`/`、`/vol1`、
    /// `/vol1/1000`，甚至不存在的路径），都只返回同一个共享根条目。
    /// 两个不同账号（管理员/普通用户）结果完全一致，因此这不是权限问题，
    /// 而是该接口在本固件上的实际语义就是「列出我的共享根」。
    ///
    /// 响应是**两帧**：数据帧 `{files:[...], uver}` 和完成帧 `{result:"succ"}`。
    pub const FILE_LS_DIR: &str = "file.lsDir";
    /// 与 `lsDir` 同义，实测行为一致。
    pub const FILE_LS: &str = "file.ls";
    /// 文件属性，参数 `{files:[...]}`。
    pub const FILE_PROP: &str = "file.prop";
    /// 递归列举应用共享目录，实测返回真实条目
    /// `{name,size,mtim,dir,path}`，是当前唯一能拿到真实文件清单的接口。
    pub const FILE_GET_APP_DIR_LIST: &str = "appcgi.filestor.getAppDirList";
    /// 系统分区容量 `{fssize,frsize,type}`。
    pub const FILE_GET_SYS_PART_INFO: &str = "appcgi.filestor.getSysPartInfo";
    pub const BACKUP_LOGGER_LIST: &str = "appcgi.backup.logger.list";

    // 用户
    pub const USER_IS_ADMIN: &str = "user.isAdmin";

    // UPS
    pub const UPS_STATUS: &str = "appcgi.sac.ups.v1.status";
    pub const UPS_LIST: &str = "appcgi.sac.ups.v1.list";
}

/// 备份列表的 `direction` 参数取值。
///
/// 从 `BackupAndSync` 模块的枚举里读出，大小写敏感。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupDirection {
    /// 本机数据备份到别处。
    LocalData,
    /// 远端数据备份回来。
    RemoteData,
}

impl BackupDirection {
    pub fn as_str(self) -> &'static str {
        match self {
            BackupDirection::LocalData => "BackupLocalData",
            BackupDirection::RemoteData => "BackupRemoteData",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_serialises_like_the_observed_frames() {
        let r = Request::new(req::RESMON_GEN, serde_json::json!({}));
        let v: serde_json::Value = serde_json::from_str(&r.to_json()).unwrap();
        assert_eq!(v["req"], "appcgi.resmon.gen");
        assert_eq!(v["rev"], "0.1");
        assert!(v["reqid"].as_str().unwrap().len() >= 16);
        assert_eq!(v["data"], serde_json::json!({}));
    }

    #[test]
    fn bare_request_omits_data() {
        let r = Request::bare("appcgi.user.logout");
        let v: serde_json::Value = serde_json::from_str(&r.to_json()).unwrap();
        assert!(v.get("data").is_none());
        assert_eq!(v["rev"], "0.1");
    }

    /// 用三帧实测样本做解析测试，确保字段名没错。
    #[test]
    fn parses_real_observed_frames() {
        let pong = r#"{"res":"pong"}"#;
        let p: Response = serde_json::from_str(pong).unwrap();
        assert!(p.is_pong());

        let first = r#"{"si":"123456789012","result":"succ","reqid":"6b0d3ec86b0d3ec80000000f002c"}"#;
        let f: Response = serde_json::from_str(first).unwrap();
        assert!(f.is_ok());
        assert_eq!(f.si.as_deref(), Some("123456789012"));

        let resmon = r#"{"data":{"item":{"storeSpeed":{"read":0,"write":0},"netSpeed":{"transmit":7626,"receive":17117},"cpuBusy":5,"memPercent":28}},"reqid":"6b0d3ec86b0d3ec80000000f001e","result":"succ","rev":"0.1","req":"appcgi.resmon.gen"}"#;
        let r: Response = serde_json::from_str(resmon).unwrap();
        assert!(r.is_ok());
        assert_eq!(r.req, "appcgi.resmon.gen");
        assert_eq!(r.data.unwrap()["item"]["cpuBusy"], 5);
    }

    #[test]
    fn failure_response_carries_errmsg() {
        let bad = r#"{"reqid":"x","result":"fail","errmsg":"no such req","errno":-13}"#;
        let r: Response = serde_json::from_str(bad).unwrap();
        assert!(!r.is_ok());
        assert_eq!(r.errmsg.as_deref(), Some("no such req"));
        assert_eq!(r.errno, Some(-13));
    }

    #[test]
    fn reqids_are_unique_and_ordered() {
        let a = next_reqid();
        let b = next_reqid();
        assert_ne!(a, b);
        // 实测服务端只回显 31 位，发 32 位会被截断导致匹配失败。
        assert_eq!(a.len(), 28, "{}", a);
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn reqid_format_test() {
        let a = next_reqid();
        let b = next_reqid();
        // 真实客户端用 28 位：秒(8) + 会话(8) + 计数(12)
        assert_eq!(a.len(), 28, "{}", a);
        assert_eq!(b.len(), 28, "{}", b);
        assert_ne!(a, b);
        // 前 8 位是秒级 hex
        assert!(u64::from_str_radix(&a[..8], 16).is_ok());
        // 后 20 位必须是 0（服务端按此长度回显）
        // 同一会话内前缀必须一致
        assert_eq!(&a[8..16], &b[8..16], "会话前缀应稳定");
    }

    #[test]
    fn backup_direction_values_are_exact() {
        // 服务端大小写敏感；写错会得到 100000002 参数错误。
        assert_eq!(BackupDirection::LocalData.as_str(), "BackupLocalData");
        assert_eq!(BackupDirection::RemoteData.as_str(), "BackupRemoteData");
    }

    #[test]
    fn backup_task_list_request_shape() {
        let r = Request::new(
            req::BACKUP_TASK_LIST,
            serde_json::json!({"direction": BackupDirection::LocalData.as_str()}),
        );
        let v: serde_json::Value = serde_json::from_str(&r.to_json()).unwrap();
        assert_eq!(v["req"], "appcgi.backup.task.list");
        assert_eq!(v["data"]["direction"], "BackupLocalData");
    }

    #[test]
    fn channel_paths_match_the_observed_urls() {
        assert_eq!(Channel::Main.path(), "/websocket?type=main");
        assert_eq!(Channel::Timer.path(), "/websocket?type=timer");
    }
}

// ---------------------------------------------------------------------------
// 请求签名（HMAC-SHA256 + base64，签名直接拼在 JSON 正文之前）
// ---------------------------------------------------------------------------

/// 用会话密钥给一帧 JSON 签名。
///
/// 依据公开 Web 客户端的行为验证：线上帧是 `base64(hmac) || json`，
/// 不是 JSON 字段。
/// 密钥是登录后下发的 `fnos-Secret`（16 字节，base64 存储）。
pub fn sign_frame(secret: &[u8], body_json: &str) -> String {
    let sig = hmac_sha256(secret, body_json.as_bytes());
    format!("{}{}", b64_encode(&sig), body_json)
}

/// 把一帧拆成（签名, 正文）。
pub fn split_frame(frame: &str) -> Option<(&str, &str)> {
    let idx = frame.find('{')?;
    Some((&frame[..idx], &frame[idx..]))
}

/// 验证一帧的签名；没有密钥时只返回正文。
pub fn verify_frame(secret: &[u8], frame: &str) -> Option<String> {
    let (sig, body) = split_frame(frame)?;
    let expect = b64_encode(&hmac_sha256(secret, body.as_bytes()));
    if sig == expect {
        Some(body.to_string())
    } else {
        None
    }
}

/// HMAC-SHA256（RFC 2104），密钥为任意长度。
pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut k = [0u8; BLOCK];
    if key.len() > BLOCK {
        let h = sha256(key);
        k[..32].copy_from_slice(&h);
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; BLOCK];
    let mut opad = [0x5cu8; BLOCK];
    for i in 0..BLOCK {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    let mut inner = Vec::with_capacity(BLOCK + msg.len());
    inner.extend_from_slice(&ipad);
    inner.extend_from_slice(msg);
    let ih = sha256(&inner);

    let mut outer = Vec::with_capacity(BLOCK + 32);
    outer.extend_from_slice(&opad);
    outer.extend_from_slice(&ih);
    sha256(&outer)
}

/// SHA-256（FIPS 180-4）。
pub fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in msg.chunks(64) {
        let mut w = [0u32; 64];
        for (i, c) in chunk.chunks(4).enumerate() {
            w[i] = u32::from_be_bytes([c[0], c[1], c[2], c[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let mut v = h;
        for i in 0..64 {
            let s1 = v[4].rotate_right(6) ^ v[4].rotate_right(11) ^ v[4].rotate_right(25);
            let ch = (v[4] & v[5]) ^ ((!v[4]) & v[6]);
            let t1 = v[7]
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = v[0].rotate_right(2) ^ v[0].rotate_right(13) ^ v[0].rotate_right(22);
            let maj = (v[0] & v[1]) ^ (v[0] & v[2]) ^ (v[1] & v[2]);
            let t2 = s0.wrapping_add(maj);
            v[7] = v[6];
            v[6] = v[5];
            v[5] = v[4];
            v[4] = v[3].wrapping_add(t1);
            v[3] = v[2];
            v[2] = v[1];
            v[1] = v[0];
            v[0] = t1.wrapping_add(t2);
        }
        for i in 0..8 {
            h[i] = h[i].wrapping_add(v[i]);
        }
    }

    let mut out = [0u8; 32];
    for (i, x) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&x.to_be_bytes());
    }
    out
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// 标准 base64（带 `=` 填充），与 JS 的 `toString('base64')` 一致。
pub fn b64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity((data.len() + 2) / 3 * 4);
    for chunk in data.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(B64[(n >> 18) as usize & 63] as char);
        out.push(B64[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 { B64[(n >> 6) as usize & 63] as char } else { '=' });
        out.push(if chunk.len() > 2 { B64[n as usize & 63] as char } else { '=' });
    }
    out
}

/// base64 解码，忽略填充错误。
pub fn b64_decode(s: &str) -> Option<Vec<u8>> {
    let mut acc: u32 = 0;
    let mut bits = 0;
    let mut out = Vec::new();
    for c in s.bytes() {
        if c == b'=' {
            break;
        }
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'\n' | b'\r' | b' ' => continue,
            _ => return None,
        } as u32;
        acc = (acc << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    Some(out)
}

#[cfg(test)]
mod sign_tests {
    use super::*;

    #[test]
    fn sha256_matches_fips_vectors() {
        assert_eq!(
            hex(&sha256(b"")),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            hex(&sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn hmac_sha256_matches_rfc4231() {
        // RFC 4231 test case 2
        assert_eq!(
            hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        // 16-byte key, matching fnos-Secret size
        let k = b"\x1a\x97\xda\x98\xe3\xeb\x07\xb5\xac\xfb\x43\x82\xad\x9b\x4b\x6f";
        let out = hmac_sha256(k, b"{}");
        assert_eq!(out.len(), 32);
    }

    #[test]
    fn frame_is_signature_then_json() {
        let secret = b"0123456789abcdef";
        let body = r#"{"req":"appcgi.resmon.gen","reqid":"abc"}"#;
        let frame = sign_frame(secret, body);
        assert!(frame.ends_with(body), "frame must end with the json");
        assert_eq!(frame.len(), 44 + body.len(), "base64 of 32 bytes is 44 chars");
        let (sig, got) = split_frame(&frame).unwrap();
        assert_eq!(got, body);
        assert_eq!(sig, b64_encode(&hmac_sha256(secret, body.as_bytes())));
    }

    #[test]
    fn verify_roundtrip() {
        let secret = [7u8; 16];
        let frame = sign_frame(&secret, r#"{"req":"x"}"#);
        assert_eq!(verify_frame(&secret, &frame).as_deref(), Some(r#"{"req":"x"}"#));
        assert!(verify_frame(b"wrong-key", &frame).is_none());
    }

    #[test]
    fn b64_roundtrip() {
        for n in 0..40usize {
            let data: Vec<u8> = (0..n as u8).collect();
            let enc = b64_encode(&data);
            assert_eq!(b64_decode(&enc).unwrap(), data, "len {}", n);
        }
    }

    #[test]
    fn b64_matches_known_values() {
        assert_eq!(b64_encode(b""), "");
        assert_eq!(b64_encode(b"f"), "Zg==");
        assert_eq!(b64_encode(b"fo"), "Zm8=");
        assert_eq!(b64_encode(b"foo"), "Zm9v");
    }

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{:02x}", x)).collect()
    }
}
