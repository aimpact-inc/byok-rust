//! Reaching a host from a phone: pairing by QR code, the encrypted sessions, and the three ways in.
//!
//! | Way in | What it needs |
//! | --- | --- |
//! | Loopback | The user's own HTTPS tunnel, which forwards to `127.0.0.1` |
//! | Relay | A relay server that speaks `byok-relay-wire`. The host connects out |
//! | Direct | The same local network or tailnet, and a phone that is paired already |
//!
//! All three are off until the product turns them on, and all carry the same session of
//! [`byok_wire::direct_channel`]. What a phone may call and what it sees is up to the product, through
//! [`PhoneBridge`]. The crate knows no method, no UI and no notification service.
//!
//! On iOS and Android there is only the phone's side.

mod client;
mod connection;
mod framing;
#[cfg(not(any(target_os = "ios", target_os = "android")))]
mod host;
mod host_key;
mod routes;
mod scheduler;
mod transport;

pub use client::{
    ClientError, PhoneClient, PhoneInbound, RemoteEndpoint, StoredPhonePairing,
    generate_phone_keypair, pair_with_host, resolve_paired_endpoint, resolve_pairing_endpoint,
};
pub use connection::{
    ActiveTransportRoute, PhoneConnection, PhoneConnectionOptions, connect_managed,
    connect_managed_with_options,
};
pub use framing::{MOBILE_REMOTE_PAIR_PATH, MOBILE_REMOTE_WS_PATH};
#[cfg(not(any(target_os = "ios", target_os = "android")))]
pub use host::*;
pub use host_key::{HostKeyError, HostKeyMaterial};
pub use routes::{DirectRoute, RouteKind};
pub use scheduler::{HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT};

use getrandom::SysRng;
use getrandom::rand_core::{CryptoRng, UnwrapErr};

/// The random numbers of the system. It panics when the system has none: a key or a nonce that is
/// not random must not exist.
fn rng() -> impl CryptoRng {
    UnwrapErr(SysRng)
}

/// The time in milliseconds since 1970.
pub fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}
