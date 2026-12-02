//! X25519 / ChaCha20-Poly1305 envelopes used by the sync SDK.

use ring::{aead, agreement, rand::SystemRandom};
use std::sync::atomic::{AtomicU64, Ordering};

/// Public protocol constants from security::gen_sign, verified against all
/// seven recorded event handshakes. Separate from Web authx.
pub fn sign_with(path: &str, payload: &[u8], nonce: u32, timestamp_ms: u64) -> String {
    use crate::proto::fnos_ws::{sha256, hmac_sha256};
    let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{:02x}", b)).collect::<String>();
    let message = format!("Fb93ZNftshbftT9143nbFtf8Md_{}_{}_{}_{}",
        path, nonce, timestamp_ms, hex(&sha256(payload)));
    let sign = hex(&hmac_sha256(b"zF01TfcmzRhmcs3qlzk4zh36nC", message.as_bytes()));
    format!("nonce={}&timestamp={}&sign={}", nonce, timestamp_ms, sign)
}

pub fn sign(path: &str, payload: &[u8]) -> Result<String, String> {
    use ring::rand::SecureRandom;
    let mut random = [0; 4];
    SystemRandom::new().fill(&mut random).map_err(|_| "无法生成签名随机数")?;
    let nonce = 10_000 + u32::from_le_bytes(random) % 99_990_000;
    let timestamp = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| "系统时间错误")?.as_millis() as u64;
    Ok(sign_with(path, payload, nonce, timestamp))
}

/// A session key and its outgoing nonce counter. Never formats key material.
pub struct Context {
    key: aead::LessSafeKey,
    counter: AtomicU64,
}

impl Context {
    pub fn fixed() -> Result<Self, String> {
        Self::new(&[65, 101, 102, 55, 50, 109, 57, 83, 49, 51, 94, 112, 79, 109, 122, 51, 55, 80, 82, 104, 49, 48, 73, 78, 116, 50, 118, 48, 120, 35, 98, 110])
    }

    pub fn new(key: &[u8; 32]) -> Result<Self, String> {
        let key = aead::UnboundKey::new(&aead::CHACHA20_POLY1305, key)
            .map_err(|_| "无法初始化同步加密密钥")?;
        Ok(Self { key: aead::LessSafeKey::new(key), counter: AtomicU64::new(0) })
    }

    pub fn encrypt(&self, plaintext: &[u8]) -> Result<Vec<u8>, String> {
        let counter = self.counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed,
            |value| value.checked_add(1)).map_err(|_| "同步加密计数器已耗尽")?;
        let mut nonce = [0; 12];
        nonce[4..].copy_from_slice(&counter.to_le_bytes());
        let mut ciphertext = plaintext.to_vec();
        self.key.seal_in_place_append_tag(aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::empty(), &mut ciphertext).map_err(|_| "同步数据加密失败")?;
        let mut wire = nonce.to_vec();
        wire.extend(ciphertext);
        Ok(wire)
    }

    pub fn decrypt(&self, wire: &[u8]) -> Result<Vec<u8>, String> {
        if wire.len() < 28 { return Err("同步加密数据不完整".into()); }
        let nonce: [u8; 12] = wire[..12].try_into().unwrap();
        let mut ciphertext = wire[12..].to_vec();
        let plaintext = self.key.open_in_place(aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::empty(), &mut ciphertext).map_err(|_| "同步数据认证失败")?;
        Ok(plaintext.to_vec())
    }
}

pub struct KeyExchange {
    private: agreement::EphemeralPrivateKey,
    pub public_key: [u8; 32],
}

impl KeyExchange {
    pub fn new() -> Result<Self, String> {
        let private = agreement::EphemeralPrivateKey::generate(&agreement::X25519, &SystemRandom::new())
            .map_err(|_| "无法生成同步密钥")?;
        let public = private.compute_public_key().map_err(|_| "无法生成同步公钥")?;
        let public_key = public.as_ref().try_into().map_err(|_| "同步公钥长度错误")?;
        Ok(Self { private, public_key })
    }

    pub fn finish(self, peer: &[u8]) -> Result<Context, String> {
        if peer.len() != 32 { return Err("服务端同步公钥长度错误".into()); }
        let peer = agreement::UnparsedPublicKey::new(&agreement::X25519, peer);
        agreement::agree_ephemeral(self.private, &peer, |shared| {
            Context::new(shared.try_into().unwrap())
        }).map_err(|_| "同步密钥交换失败".to_string())?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Independent Python cryptography fixture: key=bytes(range(32)), nonce=0,
    // plaintext="wire fixture", empty AAD. Catches wrong nonce/tag framing.
    fn fixture() -> Vec<u8> {
        let hex = "0000000000000000000000006fd130548d80cfa967142e04aa19c963df53ee2209d76fb6680f6f64";
        (0..hex.len()).step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect()
    }

    #[test]
    fn decrypts_independent_wire_fixture() {
        let key = std::array::from_fn(|i| i as u8);
        let context = Context::new(&key).unwrap();
        assert_eq!(context.decrypt(&fixture()).unwrap(), b"wire fixture");
    }

    #[test]
    fn corrupt_tag_is_rejected() {
        let key = std::array::from_fn(|i| i as u8);
        let context = Context::new(&key).unwrap();
        let mut wire = fixture();
        *wire.last_mut().unwrap() ^= 1;
        assert!(context.decrypt(&wire).is_err());
        assert!(context.decrypt(&[0; 12]).is_err());
    }

    #[test]
    fn encrypts_independent_fixture_then_advances_nonce() {
        let key = std::array::from_fn(|i| i as u8);
        let context = Context::new(&key).unwrap();
        assert_eq!(context.encrypt(b"wire fixture").unwrap(), fixture());
        let second = context.encrypt(b"second").unwrap();
        assert_eq!(&second[..12], &[0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(context.decrypt(&second).unwrap(), b"second");
    }

    #[test]
    fn fresh_x25519_peers_share_a_working_context() {
        let a = KeyExchange::new().unwrap();
        let b = KeyExchange::new().unwrap();
        let a_public = a.public_key;
        let b_public = b.public_key;
        let a = a.finish(&b_public).unwrap();
        let b = b.finish(&a_public).unwrap();
        assert_eq!(b.decrypt(&a.encrypt(b"shared").unwrap()).unwrap(), b"shared");
        assert!(KeyExchange::new().unwrap().finish(&[0; 31]).is_err());
        assert!(KeyExchange::new().unwrap().finish(&[0; 32]).is_err());
    }

    #[test]
    fn event_auth_binds_session_uuid_using_independent_hmac_fixture() {
        let sign = sign_with("/sync/event/register", b"12345678-1234-4321-8765-123456789abc",
            12_345_678, 1_796_123_271_000);
        assert_eq!(sign, "nonce=12345678&timestamp=1796123271000&sign=de36aed4beed206f1ba26ae29f84f056bd36be1aeb3c124b5ca10a579ceddd5f");
        assert_ne!(sign_with("/sync/event/register", b"changed", 12_345_678, 1_796_123_271_000), sign);
    }
}
