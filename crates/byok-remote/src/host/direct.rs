//! The direct way in, over the local network or a tailnet: off by default, and only for phones that are
//! paired already. The sessions are the same as on the other ways in.

use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::watch;

use super::listener::{Surface, accept_loop};
use super::service::SharedState;
use crate::routes::{DirectRoute, ROUTES, RouteKind, classify_direct_ip, is_direct_ip};

/// Opt-in configuration for the desktop `LAN / Tailnet Direct` listener (default **OFF**).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LanDirectConfig {
    pub enabled: bool,
    pub preferred_port: u16,
    /// Optional explicit Tailnet address (`ip:port` or bare `ip`) for userspace Tailscale modes
    /// such as Surge or Loon where no OS utun interface appears in `if-addrs`.
    pub manual_tailnet_addr: Option<String>,
}

pub(crate) fn make_routes_frame(routes: &[DirectRoute]) -> Value {
    json!({ ROUTES: routes })
}

/// Parses a `manual_tailnet_addr` (`"ip:port"` or bare `"ip"` combined with `fallback_port`).
/// `None` for an address that a phone would not try, see [`is_direct_ip`].
pub fn parse_manual_tailnet_addr(raw: &str, fallback_port: u16) -> Option<SocketAddr> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(sock) = trimmed.parse::<SocketAddr>() {
        return (sock.port() != 0 && is_direct_ip(sock.ip())).then_some(sock);
    }
    if fallback_port == 0 {
        return None;
    }
    let ip: IpAddr = trimmed.parse().ok()?;
    is_direct_ip(ip).then(|| SocketAddr::new(ip, fallback_port))
}

/// Discovers local RFC1918 LAN, Tailscale CGNAT `100.64.0.0/10`, global unicast IPv6, and optional
/// manual Tailnet addresses using safe Rust (`if-addrs`), sorted with `Tailnet` first.
pub fn discover_direct_routes(port: u16, manual_tailnet_addr: Option<&str>) -> Vec<DirectRoute> {
    let mut seen = std::collections::HashSet::new();
    let mut routes = Vec::new();

    if let Some(raw) = manual_tailnet_addr
        && let Some(sock) = parse_manual_tailnet_addr(raw, port)
        && seen.insert(sock)
    {
        routes.push(DirectRoute {
            addr: sock.to_string(),
            kind: RouteKind::Tailnet,
        });
    }

    if port > 0
        && let Ok(ifaces) = if_addrs::get_if_addrs()
    {
        for iface in ifaces {
            if iface.is_loopback() {
                continue;
            }
            let ip = iface.ip();
            if let Some(kind) = classify_direct_ip(ip) {
                let sock = SocketAddr::new(ip, port);
                if seen.insert(sock) {
                    routes.push(DirectRoute {
                        addr: sock.to_string(),
                        kind,
                    });
                }
            }
        }
    }

    routes.sort_by_key(|r| r.kind.priority_rank());
    routes
}

pub(crate) struct LanDirectHandle {
    pub(crate) local_addr: SocketAddr,
    pub(crate) shutdown_tx: watch::Sender<bool>,
    pub(crate) tasks: Vec<tokio::task::JoinHandle<()>>,
}

pub(crate) async fn start_lan_direct_listener(
    shared: Arc<SharedState>,
    config: &LanDirectConfig,
) -> io::Result<(LanDirectHandle, Vec<DirectRoute>)> {
    let bind_v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), config.preferred_port);
    let listener_v4 = TcpListener::bind(bind_v4).await?;
    let local_addr = listener_v4.local_addr()?;
    let routes = discover_direct_routes(local_addr.port(), config.manual_tailnet_addr.as_deref());

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut tasks = Vec::new();
    tasks.push(tokio::spawn(accept_loop(
        listener_v4,
        Surface::Direct,
        Arc::clone(&shared),
        shutdown_rx.clone(),
    )));

    // Bind any discovered global unicast IPv6 addresses separately so IPv4 remains unaffected
    // when dual-stack behavior differs across OSes.
    for route in &routes {
        if let Ok(sock) = route.addr.parse::<SocketAddr>()
            && sock.is_ipv6()
            && let Ok(listener_v6) = TcpListener::bind(sock).await
        {
            tasks.push(tokio::spawn(accept_loop(
                listener_v6,
                Surface::Direct,
                Arc::clone(&shared),
                shutdown_rx.clone(),
            )));
        }
    }

    Ok((
        LanDirectHandle {
            local_addr,
            shutdown_tx,
            tasks,
        },
        routes,
    ))
}

#[cfg(test)]
mod tests {
    use std::net::Ipv6Addr;

    use super::*;

    #[test]
    fn only_private_and_global_addresses_are_routes() {
        assert_eq!(
            classify_direct_ip(IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1))),
            Some(RouteKind::Tailnet)
        );
        assert_eq!(
            classify_direct_ip(IpAddr::V4(Ipv4Addr::new(100, 127, 255, 254))),
            Some(RouteKind::Tailnet)
        );
        assert_eq!(
            classify_direct_ip(IpAddr::V4(Ipv4Addr::new(100, 63, 255, 255))),
            None
        );
        assert_eq!(
            classify_direct_ip(IpAddr::V4(Ipv4Addr::new(100, 128, 0, 0))),
            None
        );
        assert_eq!(
            classify_direct_ip(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10))),
            Some(RouteKind::Lan)
        );
        assert_eq!(
            classify_direct_ip(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5))),
            Some(RouteKind::Lan)
        );
        assert_eq!(
            classify_direct_ip(IpAddr::V4(Ipv4Addr::new(172, 16, 0, 1))),
            Some(RouteKind::Lan)
        );
        assert_eq!(
            classify_direct_ip(IpAddr::V4(Ipv4Addr::new(172, 31, 255, 255))),
            Some(RouteKind::Lan)
        );
        assert_eq!(
            classify_direct_ip(IpAddr::V4(Ipv4Addr::new(172, 32, 0, 1))),
            None
        );
        assert_eq!(classify_direct_ip(IpAddr::V4(Ipv4Addr::LOCALHOST)), None);
        assert_eq!(
            classify_direct_ip(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))),
            None
        );
        assert_eq!(
            classify_direct_ip(IpAddr::V6(
                "2606:4700::1".parse::<Ipv6Addr>().expect("an address")
            )),
            Some(RouteKind::Ipv6)
        );
        assert_eq!(
            classify_direct_ip(IpAddr::V6(
                "2001:db8::1".parse::<Ipv6Addr>().expect("an address")
            )),
            None
        );
        assert_eq!(
            classify_direct_ip(IpAddr::V6(
                "fe80::1".parse::<Ipv6Addr>().expect("an address")
            )),
            None
        );
        assert_eq!(classify_direct_ip(IpAddr::V6(Ipv6Addr::LOCALHOST)), None);
    }
}
