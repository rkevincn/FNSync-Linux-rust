//! Server settings are protobuf in a base64 handshake header, not a release-number guess.
use super::{Fields, Value};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ServerSettings {
    pub schema_version: u64,
    pub modify_missing_as_create: bool,
    pub token_keepalive: bool,
    pub event_pull: bool,
    pub detached_session: bool,
}

impl ServerSettings {
    pub fn decode(header: &str) -> Result<Self, String> {
        let header = header.trim();
        if header.len() > 4096 { return Err("服务端设置过长".into()); }
        let bytes = crate::proto::fnos_ws::b64_decode(header).ok_or("服务端设置不是 base64")?;
        if crate::proto::fnos_ws::b64_encode(&bytes) != header { return Err("服务端设置 base64 无效".into()); }
        let fields = Fields::parse(&bytes)?;
        let schema_version = fields.number(1)?.ok_or("服务端设置缺少版本")?;
        if schema_version != 1 { return Err("不支持的服务端设置版本".into()); }
        let boolean = |tag| match fields.value(tag)? {
            None | Some(Value::Number(0)) => Ok(false),
            Some(Value::Number(1)) => Ok(true),
            _ => Err("服务端设置布尔字段无效".to_owned()),
        };
        Ok(Self { schema_version, modify_missing_as_create: boolean(2)?, token_keepalive: boolean(3)?,
            event_pull: boolean(4)?, detached_session: boolean(5)? })
    }
}

pub(super) fn identity_headers(device_id: &str, name: &str, username: &str) -> Vec<(String, String)> {
    let mut headers = vec![("x-client-app-version".into(), env!("CARGO_PKG_VERSION").into())];
    for (key, value) in [("x-device-id", device_id), ("x-device-name", name), ("x-username", username)] {
        let value = value.trim();
        if !value.is_empty() && value.len() <= 512 && !value.bytes().any(|b| b.is_ascii_control()) {
            // The native registry decodes these two fields from standard
            // Base64 before UTF-8 conversion. Device IDs remain opaque text.
            let value = if key == "x-device-id" { value.into() }
                else { crate::proto::fnos_ws::b64_encode(value.as_bytes()) };
            headers.push((key.into(), value));
        }
    }
    headers
}

#[derive(Clone, Debug, Default)]
pub struct ServerInfo {
    pub version: Option<[u64; 3]>,
    pub response_marker: Option<String>,
    pub settings: Option<ServerSettings>,
}

impl ServerInfo {
    pub(super) fn from_handshake(ws: &crate::proto::ws::WsClient) -> Self {
        let version = ws.handshake_header("x-server-version").and_then(|value| {
            let values = value.trim().split('.').map(str::parse::<u64>).collect::<Result<Vec<_>, _>>().ok()?;
            values.try_into().ok()
        });
        Self {
            version,
            response_marker: ws.handshake_header("x-sync-server-response").filter(|v| v.len() <= 128).map(str::to_owned),
            settings: ws.handshake_header("x-server-settings").and_then(|v| ServerSettings::decode(v).ok()),
        }
    }
}

pub(super) fn device_name() -> String {
    use std::io::Read;
    let mut name = String::new();
    if let Ok(file) = std::fs::File::open("/etc/hostname") { let _ = file.take(256).read_to_string(&mut name); }
    let name = name.trim();
    if name.is_empty() { "Linux computer".into() } else { name.into() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_026_encodes_the_hostname_for_the_server_decoder() {
        let headers = identity_headers("local-installation", "linux-desktop", "alice");
        assert!(headers.contains(&("x-device-name".into(), "bGludXgtZGVza3RvcA==".into())));
        assert!(headers.contains(&("x-username".into(), "YWxpY2U=".into())));
        assert!(headers.contains(&("x-device-id".into(), "local-installation".into())));
    }
    #[test]
    fn identity_026_unicode_survives_the_actual_websocket_headers() {
        use std::{io::{Read, Write}, net::TcpListener, time::Duration};
        let listener = TcpListener::bind("127.0.0.1:0").unwrap(); let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap(); stream.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") { let mut byte = [0]; stream.read_exact(&mut byte).unwrap(); bytes.push(byte[0]); }
            stream.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
            String::from_utf8(bytes).unwrap()
        });
        let headers = identity_headers("local-installation", "我的电脑", "测试用户");
        let _ = crate::proto::ws::WsClient::connect("127.0.0.1", address.port(), false, "/sync/event/register", "", &headers, Duration::from_secs(3));
        let wire = server.join().unwrap();
        for (key, expected) in [("x-device-name", "我的电脑"), ("x-username", "测试用户")] {
            let value = wire.lines().find_map(|line| line.strip_prefix(&format!("{key}: "))).unwrap();
            let decoded = crate::proto::fnos_ws::b64_decode(value).and_then(|bytes| String::from_utf8(bytes).ok());
            assert_eq!(decoded.as_deref(), Some(expected));
        }
        assert!(wire.lines().any(|line| line == "x-device-id: local-installation"));
    }

    #[test]
    fn settings_decode_the_independent_server_02017_literal() {
        // Server fn 0x45d540 writes 08 01 10 00 18 01 20 01 28 01 before base64.
        let settings = ServerSettings::decode("CAEQABgBIAEoAQ==").unwrap();
        assert_eq!(settings.schema_version, 1);
        assert!(!settings.modify_missing_as_create);
        assert!(settings.token_keepalive && settings.event_pull && settings.detached_session);
    }

    #[test]
    fn old_settings_do_not_enable_new_operations() {
        let settings = ServerSettings::decode("CAEQAA==").unwrap();
        assert!(!settings.token_keepalive && !settings.event_pull && !settings.detached_session);
        for invalid in ["!", "CAEIARgB", "CAEYAiABKAE=", "EgEA"] {
            assert!(ServerSettings::decode(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn identity_026_reports_local_device_and_rejects_header_injection() {
        let headers = identity_headers("local-installation", "Linux desktop", "alice");
        assert!(headers.contains(&("x-device-id".into(), "local-installation".into())));
        assert!(headers.contains(&("x-device-name".into(), "TGludXggZGVza3RvcA==".into())));
        assert!(headers.contains(&("x-username".into(), "YWxpY2U=".into())));
        assert!(headers.iter().any(|(key, value)| key == "x-client-app-version" && !value.is_empty()));
        let bad = identity_headers("bad\r\nInjected: yes", "bad\nname", "alice");
        assert!(!bad.iter().any(|(_, value)| value.contains(['\r', '\n'])));
    }
}
