//! The direct addresses that a host offers to a phone inside an encrypted session.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Category of an advertised direct-connect address.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RouteKind {
    Lan,
    Tailnet,
    Ipv6,
}

impl RouteKind {
    pub const fn priority_rank(self) -> u8 {
        match self {
            Self::Tailnet => 0,
            Self::Lan => 1,
            Self::Ipv6 => 2,
        }
    }
}

/// One advertised direct WebSocket candidate (`ws://<addr>/remote/v1/ws`).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DirectRoute {
    pub addr: String,
    pub kind: RouteKind,
}

/// More than a computer has addresses. The phone tries them one after another.
const MAX_ROUTES: usize = 16;

/// Whether a phone tries the address that a host offers: one of a local network, of a tailnet, or a
/// global IPv6 address. Not the phone itself, and nothing that only the link knows.
pub fn is_direct_ip(ip: IpAddr) -> bool {
    // Tailscale also gives every computer a unique local address.
    let unique_local = matches!(ip, IpAddr::V6(v6) if v6.is_unique_local());
    unique_local || classify_direct_ip(ip).is_some()
}

/// Classifies an interface IP into `Lan` (RFC1918), `Tailnet` (CGNAT `100.64.0.0/10`), or
/// global unicast `Ipv6`. Loopback, link-local, unspecified, multicast, ULA, and public IPv4
/// return `None`.
pub fn classify_direct_ip(ip: IpAddr) -> Option<RouteKind> {
    match ip {
        IpAddr::V4(v4) => classify_ipv4(v4),
        IpAddr::V6(v6) => classify_ipv6(v6),
    }
}

fn classify_ipv4(v4: Ipv4Addr) -> Option<RouteKind> {
    let [a, b, _, _] = v4.octets();
    if a == 100 && (64..=127).contains(&b) {
        return Some(RouteKind::Tailnet);
    }
    if a == 10 || (a == 172 && (16..=31).contains(&b)) || (a == 192 && b == 168) {
        return Some(RouteKind::Lan);
    }
    None
}

fn classify_ipv6(v6: Ipv6Addr) -> Option<RouteKind> {
    let segs = v6.segments();
    // Global unicast `2000::/3`, excluding documentation range `2001:db8::/32`.
    if (segs[0] & 0xe000) == 0x2000 && !(segs[0] == 0x2001 && segs[1] == 0x0db8) {
        Some(RouteKind::Ipv6)
    } else {
        None
    }
}

/// The only member of the control frame with the routes.
pub(crate) const ROUTES: &str = "__bokiRoutes";

/// Extracts candidate routes if `value` is a `{"__bokiRoutes":[...]}` control frame.
pub fn parse_routes_frame(value: &Value) -> Option<Vec<DirectRoute>> {
    let obj = value.as_object()?;
    if obj.len() != 1 {
        return None;
    }
    let arr = obj.get(ROUTES)?.as_array()?;
    let mut out = Vec::new();
    for item in arr.iter().take(MAX_ROUTES) {
        if let Ok(route) = serde_json::from_value::<DirectRoute>(item.clone())
            && route.addr.parse::<SocketAddr>().is_ok_and(|s| s.port() > 0)
        {
            out.push(route);
        }
    }
    out.sort_by_key(|r| r.kind.priority_rank());
    Some(out)
}
