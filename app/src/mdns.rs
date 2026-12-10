//! Native Rust mDNS discovery for fnOS NAS devices (`_trim._tcp.local.`).
//!
//! Replaces the previous Python/Avahi D-Bus helper script so LAN discovery works
//! without `python3-dbus` or `avahi-daemon`, and honours the `https` TXT port.

use mdns_sd::{ServiceDaemon, ServiceEvent};
use std::collections::BTreeSet;
use std::net::IpAddr;
use std::time::{Duration, Instant};

const SERVICE_TYPE: &str = "_trim._tcp.local.";

fn is_usable_addr(addr: IpAddr) -> bool {
    match addr {
        IpAddr::V4(v4) => !v4.is_loopback() && !v4.is_link_local() && !v4.is_unspecified(),
        IpAddr::V6(v6) => {
            let seg0 = v6.segments()[0];
            let link_local = (seg0 & 0xffc0) == 0xfe80;
            !v6.is_loopback() && !link_local && !v6.is_unspecified()
        }
    }
}

/// Choose scheme and port from mDNS TXT properties (`https`) and SRV port.
fn select_endpoint(properties: &mdns_sd::TxtProperties, srv_port: u16) -> (&'static str, u16) {
    if let Some(p) = txt_https_port(properties) {
        return ("https", p);
    }
    if srv_port == 5667 || srv_port == 443 {
        ("https", srv_port)
    } else if srv_port > 0 {
        ("http", srv_port)
    } else {
        ("https", 5667)
    }
}

fn valid_https_port(value: &str) -> Option<u16> {
    value.trim().parse::<u16>().ok().filter(|&p| p > 0)
}

/// Pick the `https` port advertised in mDNS TXT properties.
///
/// fnOS devices may pack several segments into a single TXT string
/// (`machineId=demo;inited=1;https=8443` or `inited;https=8443`). mdns-sd
/// splits only at the first `=`, so reconstruct the record before splitting
/// its segments. A valid standalone `https` property wins over packed ones;
/// multiple distinct valid ports inside packed segments are ambiguous and
/// fall back to the SRV port.
fn txt_https_port(properties: &mdns_sd::TxtProperties) -> Option<u16> {
    for property in properties.iter() {
        let value = property.val_str();
        if property.key().trim().eq_ignore_ascii_case("https") && !value.contains(';') {
            if let Some(port) = valid_https_port(value) {
                return Some(port);
            }
        }
    }
    let mut packed_ports: Vec<u16> = Vec::new();
    for property in properties.iter() {
        let key = property.key();
        let value = property.val_str();
        if !key.contains(';') && !value.contains(';') {
            continue;
        }
        let packed = if property.val().is_some() {
            format!("{key}={value}")
        } else {
            key.to_owned()
        };
        for (key, val) in packed
            .split(';')
            .filter_map(|segment| segment.split_once('='))
        {
            if key.trim().eq_ignore_ascii_case("https") {
                if let Some(port) = valid_https_port(val) {
                    if !packed_ports.contains(&port) {
                        packed_ports.push(port);
                    }
                }
            }
        }
    }
    match packed_ports.as_slice() {
        [only] => Some(*only),
        _ => None,
    }
}

fn format_url(scheme: &str, addr: IpAddr, port: u16) -> String {
    match addr {
        IpAddr::V4(v4) => format!("{scheme}://{v4}:{port}"),
        IpAddr::V6(v6) => format!("{scheme}://[{v6}]:{port}"),
    }
}

fn display_name(fullname: &str, hostname: &str) -> String {
    let instance = fullname
        .strip_suffix(SERVICE_TYPE)
        .unwrap_or(fullname)
        .trim_end_matches('.');
    if !instance.is_empty() {
        instance.to_string()
    } else {
        hostname.trim_end_matches('.').to_string()
    }
}

/// Browse the local network for fnOS NAS devices advertising `_trim._tcp.local.`.
pub fn discover_nas(timeout: Duration) -> Result<Vec<(String, String)>, String> {
    let daemon = ServiceDaemon::new().map_err(|_| "mdns.checkService".to_string())?;
    let receiver = daemon
        .browse(SERVICE_TYPE)
        .map_err(|_| "mdns.checkService".to_string())?;
    let deadline = Instant::now() + timeout;
    let mut found: BTreeSet<(String, String)> = BTreeSet::new();

    loop {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        if remaining.is_zero() {
            break;
        }
        let step = remaining.min(Duration::from_millis(200));
        match receiver.recv_timeout(step) {
            Ok(ServiceEvent::ServiceResolved(info)) => {
                let (scheme, port) = select_endpoint(info.get_properties(), info.get_port());
                let name = display_name(info.get_fullname(), info.get_hostname());
                for scoped in info.get_addresses() {
                    let addr = scoped.to_ip_addr();
                    if !is_usable_addr(addr) {
                        continue;
                    }
                    found.insert((name.clone(), format_url(scheme, addr, port)));
                }
            }
            Ok(_) => {}
            Err(flume_or_timeout) => {
                if flume_or_timeout.to_string().contains("disconnected") {
                    break;
                }
            }
        }
    }

    let _ = daemon.stop_browse(SERVICE_TYPE);
    let _ = daemon.shutdown();
    Ok(found.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    /// Build `TxtProperties` from raw DNS TXT strings so tests exercise the
    /// real decoder, exactly like the daemon does for resolved services.
    fn txt_properties(items: &[&[u8]]) -> mdns_sd::TxtProperties {
        let mut raw = Vec::new();
        for item in items {
            assert!(item.len() < 256, "TXT string too long for one record");
            raw.push(item.len() as u8);
            raw.extend_from_slice(item);
        }
        mdns_sd::TxtProperties::from(raw.as_slice())
    }

    #[test]
    fn prefers_https_txt_port_over_srv_port() {
        assert_eq!(
            select_endpoint(&txt_properties(&[b"https=5667"]), 5666),
            ("https", 5667)
        );
        assert_eq!(
            select_endpoint(&txt_properties(&[b"https=8443"]), 5666),
            ("https", 8443)
        );
        // Zero or unparsable values keep the SRV fallback.
        assert_eq!(
            select_endpoint(&txt_properties(&[b"https=0"]), 5666),
            ("http", 5666)
        );
        assert_eq!(
            select_endpoint(&txt_properties(&[b"https=65536"]), 5666),
            ("http", 5666)
        );
        // No TXT at all.
        assert_eq!(select_endpoint(&txt_properties(&[]), 5667), ("https", 5667));
        assert_eq!(select_endpoint(&txt_properties(&[]), 5666), ("http", 5666));
    }

    #[test]
    fn packed_txt_https_port_is_used() {
        let item = b"machineId=demo;inited=1;https=8443";
        let raw = [&[item.len() as u8], item.as_slice()].concat();
        let properties = mdns_sd::TxtProperties::from(raw.as_slice());
        assert_eq!(select_endpoint(&properties, 5666), ("https", 8443));
    }

    #[test]
    fn review_fix_packed_txt_accepts_valueless_segments_before_https() {
        for (item, endpoint) in [
            (b"inited;https=8443".as_slice(), ("https", 8443)),
            (
                b"inited;https=8443;machineId=demo".as_slice(),
                ("https", 8443),
            ),
            (b"inited;https".as_slice(), ("http", 5666)),
            (b"inited;https=8443;https=9999".as_slice(), ("http", 5666)),
            (b"inited;https=8443;https=8443".as_slice(), ("https", 8443)),
        ] {
            assert_eq!(select_endpoint(&txt_properties(&[item]), 5666), endpoint);
        }
    }

    #[test]
    fn review_fix_standalone_https_wins_over_ambiguous_valueless_packed_txt() {
        assert_eq!(
            select_endpoint(
                &txt_properties(&[b"inited;https=8443;https=9999", b"https=443"]),
                5666,
            ),
            ("https", 443),
        );
    }

    #[test]
    fn packed_txt_accepts_https_anywhere_and_ignores_noise() {
        // `https` leading the packed record pairs with the property key.
        assert_eq!(
            select_endpoint(&txt_properties(&[b"https=8443;machineId=demo"]), 5666),
            ("https", 8443)
        );
        // Case-insensitive key match.
        assert_eq!(
            select_endpoint(&txt_properties(&[b"machineId=demo;HTTPS=8443"]), 5666),
            ("https", 8443)
        );
        // Unrelated packed keys and `nothttps` never contribute.
        assert_eq!(
            select_endpoint(&txt_properties(&[b"machineId=demo;nothttps=8443"]), 5666),
            ("http", 5666)
        );
        // Invalid ports fall back to SRV.
        assert_eq!(
            select_endpoint(&txt_properties(&[b"machineId=demo;https=0"]), 5666),
            ("http", 5666)
        );
        assert_eq!(
            select_endpoint(&txt_properties(&[b"machineId=demo;https=65536"]), 5666),
            ("http", 5666)
        );
    }

    #[test]
    fn standalone_https_property_wins_over_packed_values() {
        assert_eq!(
            select_endpoint(
                &txt_properties(&[b"https=8443", b"machineId=demo;https=9999"]),
                5666
            ),
            ("https", 8443)
        );
    }

    #[test]
    fn conflicting_packed_https_ports_fall_back_to_srv() {
        // Two different valid ports inside packed segments are ambiguous.
        assert_eq!(
            select_endpoint(
                &txt_properties(&[b"machineId=demo;https=8443", b"inited=1;https=9999"]),
                5666
            ),
            ("http", 5666)
        );
        // The same port repeated is not a conflict.
        assert_eq!(
            select_endpoint(
                &txt_properties(&[b"machineId=demo;https=8443", b"inited=1;https=8443"]),
                5666
            ),
            ("https", 8443)
        );
    }

    #[test]
    fn filters_link_local_and_loopback_addresses() {
        assert!(is_usable_addr(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10))));
        assert!(!is_usable_addr(IpAddr::V4(Ipv4Addr::new(169, 254, 1, 2))));
        assert!(!is_usable_addr(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(!is_usable_addr(IpAddr::V6("fe80::1".parse::<Ipv6Addr>().unwrap())));
        assert!(is_usable_addr(IpAddr::V6("fd00::1".parse::<Ipv6Addr>().unwrap())));
    }

    #[test]
    fn formats_ipv4_and_bracketed_ipv6_urls() {
        assert_eq!(
            format_url("https", IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5)), 5667),
            "https://10.0.0.5:5667"
        );
        assert_eq!(
            format_url("https", IpAddr::V6("fd00::1".parse().unwrap()), 5667),
            "https://[fd00::1]:5667"
        );
    }

    #[test]
    fn strips_service_type_from_display_name() {
        assert_eq!(
            display_name("MyNAS._trim._tcp.local.", "mynas.local."),
            "MyNAS"
        );
        assert_eq!(display_name("", "mynas.local."), "mynas.local");
    }
}
