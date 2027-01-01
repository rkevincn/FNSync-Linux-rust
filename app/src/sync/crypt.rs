//! 遗留原语：frp 风格的流加密（当前生产链路未启用）。
//!
//! **调用边界（L-10 复核，2026-12-30）**：`src/` 内除本模块与其测试外没有
//! `crypt::` 调用方；登录与同步的连接加密走 `sync::wire`（ECDH 会话）与
//! `proto::authx` 的签名路径。本模块保留算法、接口与历史用例，不作主流程默认。
//!
//! frp 风格的流加密：PBKDF2-HMAC-SHA1 → AES-128-CFB。
//!
//! 方案依据公开客户端的行为验证，与 frp 的 `pkg/util/crypto` 完全一致：
//! key = PBKDF2(password, salt, 64 轮, 16 字节, SHA1)，然后用 key 本身
//! 作为 CFB 的 IV。
//!
//! ## 为什么默认不启用
//!
//! 实测 `/sync/*` 的响应体是加密的，但请求头里没有任何「启用加密」
//! 的开关，说明服务端在会话建立后自动加密。要解密必须先完成 ECDH 握手，
//! 而握手用的曲线/参数还没完全确定。
//!
//! 所以本模块提供**原语**并配有测试，但不在主流程里默认启用——
//! 在拿不到正确密钥时假装能解密只会制造更难查的错误。

use crate::proto::ws::sha1;

/// PBKDF2 的轮数（与 frp 一致）。
const PBKDF2_ITER: u32 = 64;

/// 从口令和盐派生 AES-128 密钥。
///
/// 参数与 frp 保持一致：64 轮、16 字节输出、HMAC-SHA1。
pub fn derive_key(password: &[u8], salt: &[u8]) -> [u8; 16] {
    pbkdf2_sha1(password, salt, PBKDF2_ITER, 16)
}

/// PBKDF2-HMAC-SHA1（RFC 2898）。
pub fn pbkdf2_sha1(password: &[u8], salt: &[u8], iterations: u32, out_len: usize) -> [u8; 16] {
    // 本用途只需要 16 字节，一个 block 就够。
    let mut block = Vec::with_capacity(salt.len() + 4);
    block.extend_from_slice(salt);
    block.extend_from_slice(&1u32.to_be_bytes());

    let mut u = hmac_sha1(password, &block);
    let mut out = u;
    for _ in 1..iterations {
        u = hmac_sha1(password, &u);
        for (a, b) in out.iter_mut().zip(u.iter()) {
            *a ^= *b;
        }
    }
    let mut key = [0u8; 16];
    key.copy_from_slice(&out[..out_len.min(20)]);
    key
}

/// HMAC-SHA1（RFC 2104）。
pub fn hmac_sha1(key: &[u8], msg: &[u8]) -> [u8; 20] {
    const BLOCK: usize = 64;
    let mut k = [0u8; BLOCK];
    if key.len() > BLOCK {
        k[..20].copy_from_slice(&sha1(key));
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
    let ih = sha1(&inner);

    let mut outer = Vec::with_capacity(BLOCK + 20);
    outer.extend_from_slice(&opad);
    outer.extend_from_slice(&ih);
    sha1(&outer)
}

/// AES-128 CFB 加解密流。
///
/// CFB 是对称的：加密和解密用同一段代码，只是方向相反。
/// frp 用 key 自身作为 IV。
pub struct Aes128Cfb {
    round_keys: [[u8; 16]; 11],
    iv: [u8; 16],
    keystream: [u8; 16],
    pos: usize,
}

impl Aes128Cfb {
    pub fn new(key: &[u8; 16]) -> Self {
        Self {
            round_keys: expand_key(key),
            iv: *key,
            keystream: [0u8; 16],
            pos: 16,
        }
    }

    pub fn apply(&mut self, data: &mut [u8]) {
        for b in data.iter_mut() {
            if self.pos == 16 {
                self.keystream = encrypt_block(&self.round_keys, &self.iv);
                self.iv = self.keystream;
                self.pos = 0;
            }
            *b ^= self.keystream[self.pos];
            self.pos += 1;
        }
    }
}

/// 用口令+盐直接加/解密一段数据。
pub fn encrypt(password: &str, salt: &str, data: &mut [u8]) {
    let key = derive_key(password.as_bytes(), salt.as_bytes());
    Aes128Cfb::new(&key).apply(data);
}

/// 解密（CFB 对称，等价于加密）。
pub fn decrypt(password: &str, salt: &str, data: &mut [u8]) {
    encrypt(password, salt, data);
}

// ---------------------------------------------------------------- AES-128

const SBOX: [u8; 256] = [
    0x63, 0x7c, 0x77, 0x7b, 0xf2, 0x6b, 0x6f, 0xc5, 0x30, 0x01, 0x67, 0x2b, 0xfe, 0xd7, 0xab, 0x76,
    0xca, 0x82, 0xc9, 0x7d, 0xfa, 0x59, 0x47, 0xf0, 0xad, 0xd4, 0xa2, 0xaf, 0x9c, 0xa4, 0x72, 0xc0,
    0xb7, 0xfd, 0x93, 0x26, 0x36, 0x3f, 0xf7, 0xcc, 0x34, 0xa5, 0xe5, 0xf1, 0x71, 0xd8, 0x31, 0x15,
    0x04, 0xc7, 0x23, 0xc3, 0x18, 0x96, 0x05, 0x9a, 0x07, 0x12, 0x80, 0xe2, 0xeb, 0x27, 0xb2, 0x75,
    0x09, 0x83, 0x2c, 0x1a, 0x1b, 0x6e, 0x5a, 0xa0, 0x52, 0x3b, 0xd6, 0xb3, 0x29, 0xe3, 0x2f, 0x84,
    0x53, 0xd1, 0x00, 0xed, 0x20, 0xfc, 0xb1, 0x5b, 0x6a, 0xcb, 0xbe, 0x39, 0x4a, 0x4c, 0x58, 0xcf,
    0xd0, 0xef, 0xaa, 0xfb, 0x43, 0x4d, 0x33, 0x85, 0x45, 0xf9, 0x02, 0x7f, 0x50, 0x3c, 0x9f, 0xa8,
    0x51, 0xa3, 0x40, 0x8f, 0x92, 0x9d, 0x38, 0xf5, 0xbc, 0xb6, 0xda, 0x21, 0x10, 0xff, 0xf3, 0xd2,
    0xcd, 0x0c, 0x13, 0xec, 0x5f, 0x97, 0x44, 0x17, 0xc4, 0xa7, 0x7e, 0x3d, 0x64, 0x5d, 0x19, 0x73,
    0x60, 0x81, 0x4f, 0xdc, 0x22, 0x2a, 0x90, 0x88, 0x46, 0xee, 0xb8, 0x14, 0xde, 0x5e, 0x0b, 0xdb,
    0xe0, 0x32, 0x3a, 0x0a, 0x49, 0x06, 0x24, 0x5c, 0xc2, 0xd3, 0xac, 0x62, 0x91, 0x95, 0xe4, 0x79,
    0xe7, 0xc8, 0x37, 0x6d, 0x8d, 0xd5, 0x4e, 0xa9, 0x6c, 0x56, 0xf4, 0xea, 0x65, 0x7a, 0xae, 0x08,
    0xba, 0x78, 0x25, 0x2e, 0x1c, 0xa6, 0xb4, 0xc6, 0xe8, 0xdd, 0x74, 0x1f, 0x4b, 0xbd, 0x8b, 0x8a,
    0x70, 0x3e, 0xb5, 0x66, 0x48, 0x03, 0xf6, 0x0e, 0x61, 0x35, 0x57, 0xb9, 0x86, 0xc1, 0x1d, 0x9e,
    0xe1, 0xf8, 0x98, 0x11, 0x69, 0xd9, 0x8e, 0x94, 0x9b, 0x1e, 0x87, 0xe9, 0xce, 0x55, 0x28, 0xdf,
    0x8c, 0xa1, 0x89, 0x0d, 0xbf, 0xe6, 0x42, 0x68, 0x41, 0x99, 0x2d, 0x0f, 0xb0, 0x54, 0xbb, 0x16,
];

const RCON: [u8; 10] = [0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80, 0x1b, 0x36];

fn expand_key(key: &[u8; 16]) -> [[u8; 16]; 11] {
    let mut w = [0u8; 176];
    w[..16].copy_from_slice(key);
    for i in 4..44 {
        let mut t = [w[(i - 1) * 4], w[(i - 1) * 4 + 1], w[(i - 1) * 4 + 2], w[(i - 1) * 4 + 3]];
        if i % 4 == 0 {
            t = [
                SBOX[t[1] as usize] ^ RCON[i / 4 - 1],
                SBOX[t[2] as usize],
                SBOX[t[3] as usize],
                SBOX[t[0] as usize],
            ];
        }
        for j in 0..4 {
            w[i * 4 + j] = w[(i - 4) * 4 + j] ^ t[j];
        }
    }
    let mut rk = [[0u8; 16]; 11];
    for r in 0..11 {
        rk[r].copy_from_slice(&w[r * 16..r * 16 + 16]);
    }
    rk
}

fn xtime(b: u8) -> u8 {
    (b << 1) ^ if b & 0x80 != 0 { 0x1b } else { 0 }
}

fn encrypt_block(rk: &[[u8; 16]; 11], block: &[u8; 16]) -> [u8; 16] {
    let mut s = *block;
    add_round_key(&mut s, &rk[0]);
    for round in 1..10 {
        sub_bytes(&mut s);
        shift_rows(&mut s);
        mix_columns(&mut s);
        add_round_key(&mut s, &rk[round]);
    }
    sub_bytes(&mut s);
    shift_rows(&mut s);
    add_round_key(&mut s, &rk[10]);
    s
}

fn add_round_key(s: &mut [u8; 16], k: &[u8; 16]) {
    for i in 0..16 {
        s[i] ^= k[i];
    }
}

fn sub_bytes(s: &mut [u8; 16]) {
    for b in s.iter_mut() {
        *b = SBOX[*b as usize];
    }
}

fn shift_rows(s: &mut [u8; 16]) {
    // 状态按列存储：s[c*4 + r]
    let t = *s;
    for r in 1..4 {
        for c in 0..4 {
            s[c * 4 + r] = t[((c + r) % 4) * 4 + r];
        }
    }
}

fn mix_columns(s: &mut [u8; 16]) {
    for c in 0..4 {
        let a = [s[c * 4], s[c * 4 + 1], s[c * 4 + 2], s[c * 4 + 3]];
        s[c * 4] = xtime(a[0]) ^ (xtime(a[1]) ^ a[1]) ^ a[2] ^ a[3];
        s[c * 4 + 1] = a[0] ^ xtime(a[1]) ^ (xtime(a[2]) ^ a[2]) ^ a[3];
        s[c * 4 + 2] = a[0] ^ a[1] ^ xtime(a[2]) ^ (xtime(a[3]) ^ a[3]);
        s[c * 4 + 3] = (xtime(a[0]) ^ a[0]) ^ a[1] ^ a[2] ^ xtime(a[3]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{:02x}", x)).collect()
    }

    /// RFC 6070 的 PBKDF2-HMAC-SHA1 测试向量（截取 16 字节）。
    #[test]
    fn pbkdf2_matches_rfc6070() {
        // c=1
        assert_eq!(
            hex(&pbkdf2_sha1(b"password", b"salt", 1, 16)),
            "0c60c80f961f0e71f3a9b524af601206"
        );
        // c=2
        assert_eq!(
            hex(&pbkdf2_sha1(b"password", b"salt", 2, 16)),
            "ea6c014dc72d6f8ccd1ed92ace1d41f0"
        );
        // c=4096
        assert_eq!(
            hex(&pbkdf2_sha1(b"password", b"salt", 4096, 16)),
            "4b007901b765489abead49d926f721d0"
        );
    }

    /// HMAC-SHA1 的 RFC 2202 测试向量。
    #[test]
    fn hmac_sha1_matches_rfc2202() {
        assert_eq!(
            hex(&hmac_sha1(&[0x0b; 20], b"Hi There")),
            "b617318655057264e28bc0b6fb378c8ef146be00"
        );
        assert_eq!(
            hex(&hmac_sha1(b"Jefe", b"what do ya want for nothing?")),
            "effcdf6ae5eb2fa2d27416d5f184df9c259a7c79"
        );
    }

    /// AES-128 单块的 FIPS-197 附录 B 测试向量。
    #[test]
    fn aes128_block_matches_fips197() {
        let mut key = [0u8; 16];
        for (i, b) in key.iter_mut().enumerate() {
            *b = i as u8;
        }
        let rk = expand_key(&key);
        let pt: [u8; 16] = [
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff,
        ];
        assert_eq!(
            hex(&encrypt_block(&rk, &pt)),
            "69c4e0d86a7b0430d8cdb78070b4c55a"
        );
    }

    /// CFB 是自反的：同一段数据加两次等于原文。
    #[test]
    fn cfb_roundtrip() {
        let key = derive_key(b"secret", b"nacl");
        let orig = b"the quick brown fox jumps over the lazy dog".to_vec();

        let mut enc = orig.clone();
        Aes128Cfb::new(&key).apply(&mut enc);
        assert_ne!(enc, orig, "必须真的加密");

        let mut dec = enc.clone();
        Aes128Cfb::new(&key).apply(&mut dec);
        assert_eq!(dec, orig, "必须能还原");
    }

    /// 流式处理与一次性处理结果必须一致（CFB 的状态要跨调用保持）。
    #[test]
    fn streaming_matches_one_shot() {
        let key = derive_key(b"pw", b"saltsalt");
        let data: Vec<u8> = (0..100u8).collect();

        let mut a = data.clone();
        Aes128Cfb::new(&key).apply(&mut a);

        let mut b = data.clone();
        let mut c = Aes128Cfb::new(&key);
        c.apply(&mut b[..37]);
        c.apply(&mut b[37..61]);
        c.apply(&mut b[61..]);

        assert_eq!(a, b);
    }

    #[test]
    fn derive_key_is_deterministic_and_16_bytes() {
        let a = derive_key(b"pw", b"salt");
        let b = derive_key(b"pw", b"salt");
        let c = derive_key(b"pw", b"other");
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert_eq!(a.len(), 16);
    }
}
