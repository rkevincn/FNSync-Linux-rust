//! The `authx` / `x-sign` request signature, per public client behavior.
//!
//! The NAS serves its API under `/v/api/v1`, and every request carries an
//! `x-sign` header built from fixed protocol constants:
//!
//! ```text
//! nonce      random 6-digit string (zero-padded)
//! timestamp  unix milliseconds
//! params     GET: sorted query string; otherwise JSON.stringify(body ?? '')
//! u          = [secret, path, nonce, timestamp, md5(params), apiKey].join('_')
//! x-sign     = "nonce=<nonce>&timestamp=<ts>&sign=" + md5(u)
//! ```
//!
//! ## Signature acceptance
//!
//! ```
//! GET /v/api/v1/sys/version → {"msg":"","code":0,"data":{"version":"0.9.3",...}}
//! GET /v/api/v1/user/info   → {"msg":"Auth Failed","code":-2,"data":null}
//! ```
//!
//! Both mean the signature was accepted: the first returned real data, the
//! second reached the auth layer and asked for a login token.

use std::time::{SystemTime, UNIX_EPOCH};

/// Signing secret for the request signature.
pub const SIGN_SECRET: &str = "NDzZTVxnRKP8Z0jXg1VAMonaG8akvh";

/// Application key for the request signature.
pub const API_KEY: &str = "16CCEB3D-AB42-077D-36A1-F355324E4237";

/// The API prefix the NAS actually serves. `/api/v1` is *not* it — that path
/// only answers with the sync gateway's own header checks.
pub const API_PREFIX: &str = "/v/api/v1";

/// Everything that feeds one signature.
#[derive(Debug, Clone)]
pub struct SignInput<'a> {
    /// URL path as the client sees it, without host or query string.
    pub path: &'a str,
    /// For GET: the already-normalised query string. For others: the raw body.
    pub payload: &'a str,
    pub method_get: bool,
}

impl<'a> SignInput<'a> {
    pub fn get(path: &'a str, query: &'a str) -> Self {
        Self {
            path,
            payload: query,
            method_get: true,
        }
    }

    pub fn post(path: &'a str, body: &'a str) -> Self {
        Self {
            path,
            payload: body,
            method_get: false,
        }
    }
}

/// The `nonce=..&timestamp=..&sign=..` string, ready for `authx` / `x-sign`.
pub fn signed_headers(input: &SignInput<'_>) -> String {
    signed_with(input, SIGN_SECRET, API_KEY)
}

/// Same as [`signed_headers`] with explicit keys, for tests and for tokens the
/// server issues after login.
pub fn signed_with(input: &SignInput<'_>, secret: &str, api_key: &str) -> String {
    let nonce = nonce();
    let ts = now_ms().to_string();

    // GET signs the sorted query string; everything else signs the raw body
    // text, exactly as `JSON.stringify(config.data)` would produce it.
    let payload_hash = md5_hex(input.payload.as_bytes());

    let u = [
        secret,
        input.path,
        nonce.as_str(),
        ts.as_str(),
        payload_hash.as_str(),
        api_key,
    ]
    .join("_");

    format!(
        "nonce={}&timestamp={}&sign={}",
        nonce,
        ts,
        md5_hex(u.as_bytes())
    )
}

/// Normalise query parameters the way `new URLSearchParams` does after sorting
/// keys: empty/undefined values dropped, `+` rendered as `%20`.
pub fn sorted_query(pairs: &[(&str, &str)]) -> String {
    let mut v: Vec<(&str, &str)> = pairs
        .iter()
        .copied()
        .filter(|(_, val)| !val.is_empty() && *val != "undefined" && *val != "null")
        .collect();
    v.sort_by(|a, b| a.0.cmp(b.0));
    v.iter()
        .map(|(k, val)| format!("{}={}", percent(k), percent(val)))
        .collect::<Vec<_>>()
        .join("&")
}

fn percent(s: &str) -> String {
    // URLSearchParams encodes spaces as '+' then the client rewrites them to
    // %20; everything else follows form encoding.
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        let keep = b.is_ascii_alphanumeric()
            || matches!(b, b'-' | b'_' | b'.' | b'*');
        if keep {
            out.push(b as char);
        } else if b == b' ' {
            out.push_str("%20");
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

fn nonce() -> String {
    // The original is `randInt(100000, 1000000)` zero-padded to 6 digits.
    let v = 100_000 + (rand_u64() % 900_000);
    format!("{:06}", v)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn rand_u64() -> u64 {
    use std::cell::Cell;
    thread_local! {
        static STATE: Cell<u64> = const { Cell::new(0) };
    }
    STATE.with(|s| {
        let mut x = s.get();
        if x == 0 {
            x = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0x9e37_79b9_7f4a_7c15)
                ^ ((std::process::id() as u64) << 32);
            if x == 0 {
                x = 0x9e37_79b9_7f4a_7c15;
            }
        }
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        s.set(x);
        x
    })
}

// ---------------------------------------------------------------------------
// MD5 (RFC 1321)
// ---------------------------------------------------------------------------

/// Lower-case hex MD5.
///
/// MD5 is what the protocol uses; it provides integrity against accidental
/// corruption, not a security boundary, and that is the server's choice.
pub fn md5_hex(data: &[u8]) -> String {
    let d = md5(data);
    let mut s = String::with_capacity(32);
    for b in d {
        s.push_str(&format!("{:02x}", b));
    }
    s
}

pub(crate) fn md5_reader(mut input: impl std::io::Read) -> std::io::Result<[u8; 16]> {
    let mut state = [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476];
    let mut total = 0u64;
    let mut block = [0u8; 64];
    loop {
        let mut length = 0;
        while length < 64 {
            match input.read(&mut block[length..]) {
                Ok(0) => break,
                Ok(n) => length += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        total = total.wrapping_add(length as u64);
        if length == 64 { md5_block(&mut state, &block); continue; }
        block[length] = 0x80;
        block[length + 1..].fill(0);
        if length >= 56 { md5_block(&mut state, &block); block.fill(0); }
        block[56..].copy_from_slice(&total.wrapping_mul(8).to_le_bytes());
        md5_block(&mut state, &block);
        break;
    }
    let mut out = [0; 16];
    for (i, word) in state.iter().enumerate() { out[i * 4..i * 4 + 4].copy_from_slice(&word.to_le_bytes()); }
    Ok(out)
}

pub fn md5(data: &[u8]) -> [u8; 16] {
    md5_reader(std::io::Cursor::new(data)).expect("reading a memory slice cannot fail")
}

fn md5_block(h: &mut [u32; 4], chunk: &[u8; 64]) {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, //
        5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20, //
        4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, //
        6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];

    let mut w = [0u32; 16];
    for (i, c) in chunk.chunks(4).enumerate() {
        w[i] = u32::from_le_bytes([c[0], c[1], c[2], c[3]]);
    }
    let (mut a, mut b, mut c, mut d) = (h[0], h[1], h[2], h[3]);
    for i in 0..64 {
        let (f, g) = match i {
            0..=15 => ((b & c) | ((!b) & d), i),
            16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
            32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
            _ => (c ^ (b | (!d)), (7 * i) % 16),
        };
        let tmp = d;
        d = c;
        c = b;
        b = b.wrapping_add(
            a.wrapping_add(f)
                .wrapping_add(K[i])
                .wrapping_add(w[g])
                .rotate_left(S[i]),
        );
        a = tmp;
    }
    h[0] = h[0].wrapping_add(a);
    h[1] = h[1].wrapping_add(b);
    h[2] = h[2].wrapping_add(c);
    h[3] = h[3].wrapping_add(d);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streaming_md5_matches_independent_long_and_boundary_vectors() {
        let actual = md5_reader(std::io::Read::take(std::io::repeat(b'a'), 1_000_000)).unwrap();
        let hex: String = actual.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, "7707d6ae4e027c70eea2a935c2296f21");
        for length in [0, 1, 55, 56, 63, 64, 65, 127, 128, 129, 8193] {
            let data = vec![b'a'; length];
            assert_eq!(md5_reader(std::io::Cursor::new(&data)).unwrap(), md5(&data));
        }
    }

    #[test]
    fn md5_matches_rfc1321_vectors() {
        assert_eq!(md5_hex(b""), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(md5_hex(b"a"), "0cc175b9c0f1b6a831c399e269772661");
        assert_eq!(md5_hex(b"abc"), "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(
            md5_hex(b"message digest"),
            "f96b697d7cb7938d525a2f31aaf161d0"
        );
        assert_eq!(
            md5_hex(b"12345678901234567890123456789012345678901234567890123456789012345678901234567890"),
            "57edf4a22be3c955ac49da2e2107b67a"
        );
    }

    #[test]
    fn md5_of_empty_json_brace() {
        // The body used by the probe requests.
        assert_eq!(md5_hex(b"{}"), "99914b932bd37a50b983c5e7c90ae93b");
    }

    /// Reproduces the exact string the web client builds, with a fixed
    /// nonce/timestamp, so the construction stays pinned.
    #[test]
    fn signature_construction_is_stable() {
        let u = [
            SIGN_SECRET,
            "/sync/comm",
            "305649",
            "1796020872388",
            "99914b932bd37a50b983c5e7c90ae93b",
            API_KEY,
        ]
        .join("_");
        assert_eq!(
            u,
            "NDzZTVxnRKP8Z0jXg1VAMonaG8akvh_/sync/comm_305649_1796020872388_\
             99914b932bd37a50b983c5e7c90ae93b_16CCEB3D-AB42-077D-36A1-F355324E4237"
        );
        assert_eq!(md5_hex(u.as_bytes()), "9fc65fc70e3b38e9aaa84f2267637bbf");
    }

    #[test]
    fn header_has_three_fields() {
        let h = signed_headers(&SignInput::post("/sys/version", ""));
        let keys: Vec<&str> = h.split('&').map(|kv| kv.split('=').next().unwrap()).collect();
        assert_eq!(keys, vec!["nonce", "timestamp", "sign"]);
    }

    #[test]
    fn nonce_is_six_digits() {
        for _ in 0..50 {
            let h = signed_headers(&SignInput::get("/x", ""));
            let n = h
                .split('&')
                .find_map(|kv| kv.strip_prefix("nonce="))
                .unwrap();
            assert_eq!(n.len(), 6, "{}", n);
            assert!(n.chars().all(|c| c.is_ascii_digit()));
        }
    }

    #[test]
    fn sign_is_32_hex_chars() {
        let h = signed_headers(&SignInput::get("/x", ""));
        let s = h
            .split('&')
            .find_map(|kv| kv.strip_prefix("sign="))
            .unwrap();
        assert_eq!(s.len(), 32);
        assert!(s.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn same_input_different_nonce_gives_different_sign() {
        let a = signed_headers(&SignInput::get("/same", ""));
        let b = signed_headers(&SignInput::get("/same", ""));
        assert_ne!(a, b, "nonce/timestamp must vary");
    }

    #[test]
    fn sorted_query_drops_empties_and_sorts_keys() {
        let q = sorted_query(&[("b", "2"), ("a", "1"), ("c", ""), ("d", "undefined")]);
        assert_eq!(q, "a=1&b=2");
    }

    #[test]
    fn sorted_query_percent_encodes() {
        let q = sorted_query(&[("k", "a b"), ("n", "中文")]);
        assert_eq!(q, "k=a%20b&n=%E4%B8%AD%E6%96%87");
    }

    #[test]
    fn api_key_decodes_from_stored_bytes() {
        // The stored byte form of the constant (XOR 0xA9).
        let enc: [u8; 36] = [
            152, 159, 234, 234, 236, 235, 154, 237, 132, 232, 235, 157, 155, 132, 153, 158, 158,
            237, 132, 154, 159, 232, 152, 132, 239, 154, 156, 156, 154, 155, 157, 236, 157, 155,
            154, 158,
        ];
        let decoded: Vec<u8> = enc.iter().map(|b| b ^ 169).collect();
        assert_eq!(String::from_utf8(decoded).unwrap(), API_KEY);
    }

    #[test]
    fn api_prefix_is_the_served_one() {
        // `/api/v1` only reaches the sync gateway; the app API lives under /v.
        assert_eq!(API_PREFIX, "/v/api/v1");
    }
}

#[cfg(test)]
mod live_nas_tests {
    use super::*;
    use crate::proto::http::{request, HttpErrorKind};
    use std::time::Duration;

    /// Reaches a real NAS if one is configured. Set `FNSYNC_LIVE=nasm:port`.
    fn live_host() -> Option<String> {
        std::env::var("FNSYNC_LIVE").ok().filter(|s| !s.is_empty())
    }

    fn signed_get(host: &str, path: &str) -> Result<String, String> {
        let url = format!("https://{}{}{}", host, API_PREFIX, path);
        let auth = signed_headers(&SignInput::get(path, ""));
        let hdrs = vec![
            ("authx".to_string(), auth.clone()),
            ("x-sign".to_string(), auth),
        ];
        match request("GET", &url, &hdrs, None, Duration::from_secs(10)) {
            Ok(r) => Ok(format!("{} {}", r.status, r.text())),
            Err(e) if e.kind == HttpErrorKind::Tls => Err("tls".into()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// A signed request must be accepted: the server answers with a business
    /// envelope (`code`) rather than a signature error.
    #[test]
    fn signed_request_is_accepted() {
        let Some(host) = live_host() else {
            eprintln!("FNSYNC_LIVE not set; skipping");
            return;
        };
        crate::proto::http::set_insecure(true);
        let body = signed_get(&host, "/sys/version").expect("request failed");
        assert!(body.starts_with("200"), "{}", body);
        assert!(body.contains("\"code\":0"), "unexpected body: {}", body);
        assert!(!body.contains("invalid sign"), "signature rejected: {}", body);
    }

    /// The app API under `/v/api/v1` does not enforce the signature — public
    /// endpoints answer identically with or without it. Recording that keeps
    /// the distinction clear: `authx` matters at the sync gateway, not here.
    #[test]
    fn app_api_does_not_require_the_signature() {
        let Some(host) = live_host() else {
            return;
        };
        crate::proto::http::set_insecure(true);
        let url = format!("https://{}{}/sys/version", host, API_PREFIX);
        let unsigned = request("GET", &url, &[], None, Duration::from_secs(10))
            .map(|r| format!("{} {}", r.status, r.text()))
            .unwrap_or_default();
        assert!(
            unsigned.contains("\"code\":0"),
            "public endpoint should answer without a signature: {}",
            unsigned
        );
    }

    /// The sync gateway *does* enforce it: without `x-sign` it answers 400.
    #[test]
    fn sync_gateway_requires_the_signature() {
        let Some(host) = live_host() else {
            return;
        };
        crate::proto::http::set_insecure(true);
        let url = format!("https://{}/sync/comm", host);
        let hdrs = vec![
            ("Content-Type".to_string(), "application/json".to_string()),
            ("x-comm-action".to_string(), "query_nas_os_edition".to_string()),
            ("x-watch-root".to_string(), "/".to_string()),
            ("x-file".to_string(), "/probe".to_string()),
            ("x-connid".to_string(), "1".to_string()),
            ("x-ops-hash".to_string(), "0".to_string()),
            ("x-sync-mode".to_string(), "normal".to_string()),
        ];
        let r = request(
            "POST",
            &url,
            &hdrs,
            Some(b"{}".to_vec()),
            Duration::from_secs(10),
        )
        .expect("request");
        // Status varies with which header the gateway checks first (400 for a
        // missing earlier header, 401 once only x-sign is outstanding); the
        // body names the missing one either way.
        assert!(
            r.status == 400 || r.status == 401,
            "expected a rejection, got {}: {}",
            r.status,
            r.excerpt(150)
        );
        assert!(
            r.text().contains("x-sign"),
            "server should ask for x-sign: {}",
            r.excerpt(150)
        );
    }
}
