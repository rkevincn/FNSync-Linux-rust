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

/// Choose scheme and port from mDNS TXT attributes (`https` / `http`) and SRV port.
fn select_endpoint(https_txt: Option<&str>, srv_port: u16) -> (&'static str, u16) {
    if let Some(p) = https_txt.and_then(|v| v.trim().parse::<u16>().ok()).filter(|&p| p > 0) {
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
                let (scheme, port) =
                    select_endpoint(info.get_property_val_str("https"), info.get_port());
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

    #[test]
    fn prefers_https_txt_port_over_srv_port() {
        assert_eq!(select_endpoint(Some("5667"), 5666), ("https", 5667));
        assert_eq!(select_endpoint(Some("8443"), 5666), ("https", 8443));
        assert_eq!(select_endpoint(Some("0"), 5666), ("http", 5666));
        assert_eq!(select_endpoint(None, 5667), ("https", 5667));
        assert_eq!(select_endpoint(None, 5666), ("http", 5666));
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
