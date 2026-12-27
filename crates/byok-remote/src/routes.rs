//! The direct addresses that a host offers to a phone inside an encrypted session.

use std::net::SocketAddr;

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

/// The only member of the control frame with the routes.
pub(crate) const ROUTES: &str = "__bokiRoutes";

/// Extracts candidate routes if `value` is a `{"__bokiRoutes":[...]}` control frame.
pub fn parse_routes_frame(value: &Value) -> Option<Vec<DirectRoute>> {
    let obj = value.as_object()?;
    if obj.len() != 1 {
        return None;
    }
    let arr = obj.get(ROUTES)?.as_array()?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        if let Ok(route) = serde_json::from_value::<DirectRoute>(item.clone())
            && route.addr.parse::<SocketAddr>().is_ok_and(|s| s.port() > 0)
        {
            out.push(route);
        }
    }
    out.sort_by_key(|r| r.kind.priority_rank());
    Some(out)
}
