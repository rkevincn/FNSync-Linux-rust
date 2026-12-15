//! 同步网关 `/sync/*`：路径编码、操作码、protobuf 请求体。
//!
//! 全部依据公开 Windows 客户端的行为验证。
//! 协议总览见 `docs/DESIGN.md`。

use crate::proto::fnos_ws::b64_encode;

/// Legacy wire compatibility declaration; independent of the Linux app release.
pub const CLIENT_PROTOCOL_VERSION: &str = "0.20.11";

/// 同步网关的各个端点。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Endpoint {
    /// 探活，返回 200 空 body。
    Comm,
    /// WebSocket 升级，接收推送。
    EventRegister,
    /// Revision-bound remote event pull.
    EventPull,
    /// 目录遍历。
    Travel,
    /// 请求上传，`x-need-rsync` 决定全量还是增量传输。
    Upload,
    /// 计算版本/签名。
    GenSign,
    /// 提交数据。
    GenApply,
    /// 差异计算。
    GenDiff,
    /// 删除。
    Delete,
    GenDir,
    /// NAS rename; the caller requests no-replace through a header.
    Rename,
}

impl Endpoint {
    pub fn path(self) -> &'static str {
        match self {
            Endpoint::Comm => "/sync/comm",
            Endpoint::EventRegister => "/sync/event/register",
            Endpoint::EventPull => "/sync/event/pull",
            Endpoint::Travel => "/sync/travel",
            Endpoint::Upload => "/sync/upload",
            Endpoint::GenSign => "/sync/gensign",
            Endpoint::GenApply => "/sync/genapply",
            Endpoint::GenDiff => "/sync/gendiff",
            Endpoint::Delete => "/sync/delete",
            Endpoint::GenDir => "/sync/gendir",
            Endpoint::Rename => "/sync/rename",
        }
    }

    /// 端点对应的固定操作码（请求头 `x-magic`）。
    ///
    /// 实测每种端点恒定；数字本身看不出规律，按常量使用。
    /// `Comm` 和 `EventRegister` 不带这个头，返回 `None`。
    pub fn magic(self) -> Option<u32> {
        Some(match self {
            Endpoint::Travel => 465_302,
            Endpoint::GenDiff => 37_766,
            Endpoint::Upload => 137_510,
            Endpoint::GenSign => 563_334,
            Endpoint::GenApply => 30_869,
            Endpoint::Delete => 362_308,
            Endpoint::GenDir => 399_668,
            // Windows 0.2.6 action 9, network-order table entry 00 31 39 67.
            Endpoint::Rename => 3_225_959,
            Endpoint::Comm | Endpoint::EventRegister | Endpoint::EventPull => return None,
        })
    }
}

/// `x-travel-type` 的取值。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TravelType {
    /// 只看一层。
    Shallow,
    /// 递归。
    Normal,
}

impl TravelType {
    pub fn as_str(self) -> &'static str {
        match self {
            TravelType::Shallow => "shallow",
            TravelType::Normal => "normal",
        }
    }
}

/// 同步模式（请求头 `x-sync-mode`）。
///
/// 实测会话里固定为 `3`，对应双向。其它取值未确认，
/// 所以这里只提供已知的常量，而不是枚举。
pub const SYNC_MODE_TWO_WAY: u8 = 3;

/// 路径编码：base64 的 UTF-8 绝对路径。
///
/// 示例：
/// ```text
/// /vol3/1000/示例共享          → L3ZvbDMvMTAwMC/npLrkvovlhbHkuqs=
/// /vol3/1000/示例共享/示例.pdf → L3ZvbDMvMTAwMC/npLrkvovlhbHkuqsv56S65L6LLnBkZg==
/// ```
pub fn encode_path(path: &str) -> String {
    b64_encode(path.as_bytes())
}

/// 用户目录路径。
///
/// 用户内容在 `<vol>/<uid>/<共享名>/...`，卷和 UID 必须从共享目录响应获取。
pub fn user_dir(vol: u8, uid: i64, share: &str) -> String {
    format!("/vol{}/{}/{}", vol, uid, share)
}

/// 遍历请求的 protobuf body。
///
/// 结构（40 字节样本实测验证）：
///
/// ```text
/// field 1 (varint)  递归/深度
/// field 2 (varint)  是否含隐藏文件
/// field 3 (string)  排除的扩展名，可重复
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TravelRequest {
    pub depth: u64,
    pub include_hidden: bool,
    pub excluded_extensions: Vec<String>,
}

impl TravelRequest {
    /// 客户端默认的排除列表（原样保留）。
    pub fn default_shallow() -> Self {
        Self {
            depth: 1,
            include_hidden: true,
            excluded_extensions: ["lnk", "temp", "pst", "swp", "tmp", "~#0", "swx"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_varint_field(&mut out, 1, self.depth);
        put_varint_field(&mut out, 2, if self.include_hidden { 1 } else { 0 });
        for ext in &self.excluded_extensions {
            put_string_field(&mut out, 3, ext);
        }
        out
    }
}

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_varint_field(out: &mut Vec<u8>, field: u32, v: u64) {
    put_varint(out, (field as u64) << 3);
    put_varint(out, v);
}

fn put_string_field(out: &mut Vec<u8>, field: u32, s: &str) {
    put_varint(out, ((field as u64) << 3) | 2);
    put_varint(out, s.len() as u64);
    out.extend_from_slice(s.as_bytes());
}

/// `/sync/upload` 的响应里我们关心的事。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadDecision {
    /// 是否需要 rsync 增量流。false 表示发送全量内容，不能跳过上传。
    pub need_rsync: bool,
    /// 路径世代，提交时要带回去。
    pub path_generation: u64,
}

impl UploadDecision {
    /// 旧接口的宽松解析；实际上传须使用 client 中的严格响应校验。
    pub fn from_headers(headers: &[(String, String)]) -> Self {
        let mut need = true;
        let mut gen = 0;
        for (k, v) in headers {
            match k.to_ascii_lowercase().as_str() {
                "x-need-rsync" => need = v.trim().eq_ignore_ascii_case("true"),
                "x-path-generation" => gen = v.trim().parse().unwrap_or(0),
                _ => {}
            }
        }
        Self {
            need_rsync: need,
            path_generation: gen,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoints_map_to_paths() {
        assert_eq!(Endpoint::Travel.path(), "/sync/travel");
        assert_eq!(Endpoint::Upload.path(), "/sync/upload");
        assert_eq!(Endpoint::GenApply.path(), "/sync/genapply");
        assert_eq!(Endpoint::Delete.path(), "/sync/delete");
    }

    /// 操作码必须与服务端约定完全一致，写错会被拒绝。
    #[test]
    fn magic_numbers_match_the_session() {
        assert_eq!(Endpoint::Travel.magic(), Some(465_302));
        assert_eq!(Endpoint::GenDiff.magic(), Some(37_766));
        assert_eq!(Endpoint::Upload.magic(), Some(137_510));
        assert_eq!(Endpoint::GenSign.magic(), Some(563_334));
        assert_eq!(Endpoint::GenApply.magic(), Some(30_869));
        assert_eq!(Endpoint::Delete.magic(), Some(362_308));
        assert_eq!(Endpoint::Comm.magic(), None);
        assert_eq!(Endpoint::EventRegister.magic(), None);
    }

    /// 用样本路径验证编码。
    #[test]
    fn path_encoding_matches_the_session() {
        assert_eq!(
            encode_path("/vol3/1000/示例共享"),
            "L3ZvbDMvMTAwMC/npLrkvovlhbHkuqs="
        );
        assert_eq!(
            encode_path("/vol3/1000/示例共享/示例.pdf"),
            "L3ZvbDMvMTAwMC/npLrkvovlhbHkuqsv56S65L6LLnBkZg=="
        );
    }

    /// 遍历 body 必须逐字节等于 40 字节样本。
    #[test]
    fn travel_body_matches_recorded_sample() {
        let req = TravelRequest::default_shallow();
        let got = req.encode();
        let want = hex(
            "080110011a036c6e6b1a0474656d701a037073741a037377701a03746d701a037e23301a03737778",
        );
        assert_eq!(got, want, "got {:?}", hex_str(&got));
        assert_eq!(got.len(), 40);
    }

    #[test]
    fn user_dir_uses_vol3() {
        // 期望拼接结果：/vol3/1000/示例共享
        assert_eq!(user_dir(3, 1000, "示例共享"), "/vol3/1000/示例共享");
    }

    #[test]
    fn upload_decision_parses_headers() {
        let h = vec![
            ("x-need-rsync".to_string(), "true".to_string()),
            ("x-path-generation".to_string(), "0".to_string()),
        ];
        let d = UploadDecision::from_headers(&h);
        assert!(d.need_rsync);
        assert_eq!(d.path_generation, 0);

        let h2 = vec![("X-Need-Rsync".to_string(), "false".to_string())];
        assert!(!UploadDecision::from_headers(&h2).need_rsync);
    }

    #[test]
    fn missing_need_rsync_defaults_to_true() {
        // 旧接口默认认为需要 rsync；实际传输不接受缺失的响应头。
        assert!(UploadDecision::from_headers(&[]).need_rsync);
    }

    fn hex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    fn hex_str(b: &[u8]) -> String {
        b.iter().map(|x| format!("{:02x}", x)).collect()
    }
}
