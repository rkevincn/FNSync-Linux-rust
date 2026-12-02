//! Address handling for the three connection modes the original uses.
//!
//! Mirrors the connection model of the original client: a `conn_type` enum
//! with the variants `FnLan`, `FnProxy` and `FnP2P`, and a
//! `NasConnectionConfig { host, username, password }` struct.
//! Its error keys are reproduced verbatim here so a user sees the same wording
//! as the macOS build:
//!
//! * `connection.hostPortRequired`  — "Host connection type requires a port"
//! * `connection.invalidIpAddressFormat`
//! * `connection.ipPortRequired`
//! * `connection.invalidPortFormat`
//! * `connection.invalidIpv6Port`
//! * `connection.invalidIpv6AddressFormat`
//! * `connection.invalidIpv6MissingBracket`
//! * `connection.addressRequired`

use std::fmt;

/// How the client reaches a NAS.
#[derive(Clone, Copy, PartialEq, Eq, Debug, serde::Serialize, serde::Deserialize)]
pub enum ConnType {
    /// Direct IP or hostname on the local network.
    Lan,
    /// FnConnect relay, addressed by a FnConnect id that must be resolved
    /// through `/api/v1/fn/con`.
    Proxy,
    /// Direct NAT-traversed connection.
    P2P,
}

impl ConnType {
    pub fn key(self) -> &'static str {
        match self {
            ConnType::Lan => "FnLan",
            ConnType::Proxy => "FnProxy",
            ConnType::P2P => "FnP2P",
        }
    }

    pub fn from_key(s: &str) -> Option<ConnType> {
        match s {
            "FnLan" => Some(ConnType::Lan),
            "FnProxy" => Some(ConnType::Proxy),
            "FnP2P" => Some(ConnType::P2P),
            _ => None,
        }
    }
}

/// A parsed `host:port` target.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Target {
    pub host: String,
    pub port: u16,
    pub https: bool,
}

impl Target {
    pub fn authority(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    pub fn http_base(&self) -> String {
        let scheme = if self.https { "https" } else { "http" };
        format!("{}://{}", scheme, self.authority())
    }

    /// `/websocket?type=main`, the control channel the original opens.
    pub fn control_ws_url(&self) -> String {
        let scheme = if self.https { "wss" } else { "ws" };
        format!("{}://{}/websocket?type=main", scheme, self.authority())
    }

    /// `/sync/event/register`, the push-only event channel.
    pub fn event_ws_url(&self) -> String {
        let scheme = if self.https { "wss" } else { "ws" };
        format!("{}://{}/sync/event/register", scheme, self.authority())
    }

    /// `POST /sync/comm`, the control RPC endpoint.
    ///
    /// The gateway is mounted under the app API prefix (`/v/api/v1`); posting
    /// to the bare `/sync/comm` is answered with `invalid sign` no matter how
    /// the request is signed, because that path belongs to a different
    /// middleware. Verified against fnOS 0.9.3.
    pub fn comm_url(&self) -> String {
        format!("{}{}/sync/comm", self.http_base(), crate::proto::authx::API_PREFIX)
    }

    /// The path used when signing a `/sync/comm` request (without the prefix).
    pub fn comm_sign_path(&self) -> &'static str {
        "/sync/comm"
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AddressError {
    AddressRequired,
    HostPortRequired,
    IpPortRequired,
    InvalidIpAddressFormat,
    InvalidPortFormat,
    InvalidIpv6Port,
    InvalidIpv6AddressFormat,
    InvalidIpv6MissingBracket,
    UnresolvedFnId,
}

impl AddressError {
    /// The i18n key the original uses for this failure.
    pub fn key(&self) -> &'static str {
        match self {
            AddressError::AddressRequired => "connection.addressRequired",
            AddressError::HostPortRequired => "connection.hostPortRequired",
            AddressError::IpPortRequired => "connection.ipPortRequired",
            AddressError::InvalidIpAddressFormat => "connection.invalidIpAddressFormat",
            AddressError::InvalidPortFormat => "connection.invalidPortFormat",
            AddressError::InvalidIpv6Port => "connection.invalidIpv6Port",
            AddressError::InvalidIpv6AddressFormat => "connection.invalidIpv6AddressFormat",
            AddressError::InvalidIpv6MissingBracket => "connection.invalidIpv6MissingBracket",
            AddressError::UnresolvedFnId => "connection.fnIdResolveFailed",
        }
    }
}

impl fmt::Display for AddressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.key())
    }
}

/// Split `host[:port]`, honouring bracketed IPv6.
fn split_host_port(input: &str) -> Result<(String, Option<u16>), AddressError> {
    let s = input.trim();
    if s.is_empty() {
        return Err(AddressError::AddressRequired);
    }

    if let Some(rest) = s.strip_prefix('[') {
        let Some(close) = rest.find(']') else {
            return Err(AddressError::InvalidIpv6MissingBracket);
        };
        let host = &rest[..close];
        let after = &rest[close + 1..];
        if host.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(AddressError::InvalidIpv6AddressFormat);
        }
        if after.is_empty() {
            return Ok((host.to_string(), None));
        }
        let Some(port_str) = after.strip_prefix(':') else {
            return Err(AddressError::InvalidIpv6AddressFormat);
        };
        let port = port_str
            .parse::<u16>()
            .map_err(|_| AddressError::InvalidIpv6Port)?;
        return Ok((host.to_string(), Some(port)));
    }

    // Bare IPv6 without brackets: treat the whole thing as a host.
    if s.matches(':').count() > 1 {
        if s.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(AddressError::InvalidIpv6AddressFormat);
        }
        return Ok((s.to_string(), None));
    }

    match s.rsplit_once(':') {
        Some((host, port)) => {
            if host.is_empty() {
                return Err(AddressError::HostPortRequired);
            }
            let port = port
                .parse::<u16>()
                .map_err(|_| AddressError::InvalidPortFormat)?;
            Ok((host.to_string(), Some(port)))
        }
        None => Ok((s.to_string(), None)),
    }
}

/// Parse what the user typed into a `Target`.
///
/// `default_port` comes from the connection method: the original's
/// `login.adjustHttpsPort` hint implies an HTTPS port is stored separately.
pub fn parse_target(
    input: &str,
    conn_type: ConnType,
    https: bool,
    default_port: u16,
) -> Result<Target, AddressError> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(AddressError::AddressRequired);
    }

    // Accept a full URL too — the original shows examples for both forms.
    let (without_scheme, https) = if let Some(rest) = trimmed.strip_prefix("https://") {
        (rest.split('/').next().unwrap_or(rest), true)
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        (rest.split('/').next().unwrap_or(rest), false)
    } else {
        (trimmed, https)
    };

    let (host, port) = split_host_port(without_scheme)?;

    match conn_type {
        ConnType::Proxy => {
            // A FnConnect id is not a host; it has to be resolved first.
            Err(AddressError::UnresolvedFnId)
        }
        ConnType::Lan | ConnType::P2P => {
            let looks_like_ip = host.parse::<std::net::IpAddr>().is_ok();
            match port {
                Some(p) => Ok(Target {
                    host,
                    port: p,
                    https,
                }),
                None => {
                    let is_hostname = host.contains('.') || host.parse::<std::net::IpAddr>().is_ok();
                    if is_hostname {
                        Ok(Target {
                            host,
                            port: default_port,
                            https,
                        })
                    } else if looks_like_ip {
                        Err(AddressError::IpPortRequired)
                    } else {
                        Err(AddressError::HostPortRequired)
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ipv4_with_port() {
        let t = parse_target("192.0.2.10:5666", ConnType::Lan, false, 80).unwrap();
        assert_eq!(t.host, "192.0.2.10");
        assert_eq!(t.port, 5666);
        assert_eq!(t.comm_url(), "http://192.0.2.10:5666/v/api/v1/sync/comm");
    }

    #[test]
    fn ipv4_default_port() {
        let t = parse_target("192.0.2.10", ConnType::Lan, true, 5667).unwrap();
        assert_eq!(t.port, 5667);
        assert!(t.https);
        assert_eq!(t.control_ws_url(), "wss://192.0.2.10:5667/websocket?type=main");
    }

    #[test]
    fn ipv6_bracketed() {
        let t = parse_target("[fd00::1]:5666", ConnType::Lan, false, 80).unwrap();
        assert_eq!(t.host, "fd00::1");
        assert_eq!(t.port, 5666);
        assert_eq!(t.authority(), "[fd00::1]:5666");
    }

    #[test]
    fn ipv6_missing_bracket() {
        let e = parse_target("[fd00::1", ConnType::Lan, false, 80).unwrap_err();
        assert_eq!(e, AddressError::InvalidIpv6MissingBracket);
    }

    #[test]
    fn empty_is_address_required() {
        let e = parse_target("   ", ConnType::Lan, false, 80).unwrap_err();
        assert_eq!(e, AddressError::AddressRequired);
    }

    #[test]
    fn full_url() {
        let t = parse_target("https://nas.example.com:5667/", ConnType::Lan, false, 80).unwrap();
        assert_eq!(t.host, "nas.example.com");
        assert_eq!(t.port, 5667);
        assert!(t.https);
    }

    #[test]
    fn proxy_needs_resolution() {
        let e = parse_target("abc12345", ConnType::Proxy, true, 5667).unwrap_err();
        assert_eq!(e, AddressError::UnresolvedFnId);
    }

    #[test]
    fn bad_port() {
        let e = parse_target("192.0.2.10:99999", ConnType::Lan, false, 80).unwrap_err();
        assert_eq!(e, AddressError::InvalidPortFormat);
    }
}
