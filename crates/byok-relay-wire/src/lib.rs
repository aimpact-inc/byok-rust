//! The contract between a host and a relay that cannot read what it forwards.
//!
//! A relay keeps one room for each host, named by `SHA-256(domain || host_sign || host_kem)`. The
//! host proves with [`HostHello`] that it owns the room. Pairing bodies and the frames of the direct
//! channel pass through as they are.
//!
//! A relay server links this crate. It must never link code that opens a frame, so this crate
//! depends on no other `byok` crate.

mod auth;
mod wire;

pub use auth::{
    AuthError, VerifiedHost, host_hello_signing_bytes, sign_host_hello, verify_host_hello,
};
pub use wire::{
    CLOSE_CODE_HOST_OFFLINE, CLOSE_CODE_HOST_RECONNECTED, CLOSE_CODE_RECONNECTED_SAME_INSTANCE,
    CLOSE_CODE_ROOM_FULL, CLOSE_CODE_SUPERSEDED, CLOSE_CODE_UNAUTHORIZED_HOST,
    CLOSE_REASON_HOST_OFFLINE, CLOSE_REASON_HOST_RECONNECTED,
    CLOSE_REASON_RECONNECTED_SAME_INSTANCE, CLOSE_REASON_ROOM_FULL, CLOSE_REASON_SUPERSEDED,
    CLOSE_REASON_UNAUTHORIZED_HOST, FrameKind, HOST_HELLO_MAX_CLOCK_SKEW_MS,
    HOST_HELLO_TIMEOUT_SECS, HOST_KEY_ID_DOMAIN, HOST_KEY_ID_ENCODED_LEN, HostHello, HostReady,
    HostToRelayMessage, MAX_INSTANCE_ID_LEN, MAX_PAIR_BODY_BYTES, MAX_PHONES_PER_ROOM,
    MAX_WAKE_ENDPOINT_LEN, MAX_WAKE_TOKEN_LEN, P256_PUBLIC_KEY_SEC1_LEN, P256_SIGNATURE_LEN,
    PAIR_REQUEST_TIMEOUT_SECS, PushWakeProvider, PushWakeTarget, RELAY_AUTH_DOMAIN,
    RELAY_PROTOCOL_VERSION, RelayToHostMessage, WireError, compute_host_key_id, decode_base64url,
    encode_base64url, host_ws_url, room_path, room_url, validate_host_key_id, validate_instance_id,
    validate_wake_target,
};
