//! The messages, limits, close codes and addresses of protocol version 1.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use thiserror::Error;
use url::Url;

/// Relay wire protocol version.
pub const RELAY_PROTOCOL_VERSION: u8 = 1;
/// The same domain separator as `byok_wire::direct_channel::HostIdentity::id()`. This crate must not
/// link the direct channel, so a test of `byok-remote` holds the two together.
pub const HOST_KEY_ID_DOMAIN: &[u8] = b"byok-direct-host-key-id-v1\n";
/// Domain separator for `HostHello` ECDSA-P256-SHA256 authentication. Relays that are deployed check
/// these bytes, so another text is another protocol version.
pub const RELAY_AUTH_DOMAIN: &[u8] = b"boki-relay-host-auth-v1\n";

/// Exact character length of a base64url-no-pad encoded 32-byte `HostKeyId`.
pub const HOST_KEY_ID_ENCODED_LEN: usize = 43;
/// Exact byte length of an uncompressed SEC1 P-256 public key (`0x04 || X || Y`).
pub const P256_PUBLIC_KEY_SEC1_LEN: usize = 65;
/// Exact byte length of a fixed-width IEEE P1363 ECDSA-P256 signature (`r || s`).
pub const P256_SIGNATURE_LEN: usize = 64;
/// Maximum allowed length for `HostHello.instanceId`.
pub const MAX_INSTANCE_ID_LEN: usize = 64;
/// Maximum allowed clock skew between relay and host for `HostHello.timestampMs` (5 minutes).
pub const HOST_HELLO_MAX_CLOCK_SKEW_MS: u64 = 300_000;
/// Maximum seconds to wait for the initial `HostHello` frame after Host WS upgrade.
pub const HOST_HELLO_TIMEOUT_SECS: u64 = 10;
/// Maximum seconds to wait for `pair_response` from the online Host WS.
pub const PAIR_REQUEST_TIMEOUT_SECS: u64 = 10;
/// Maximum body size accepted by `POST /relay/v1/room/<id>/remote/v1/pair`.
pub const MAX_PAIR_BODY_BYTES: usize = 64 * 1024;
/// Maximum concurrent phone WebSockets permitted in a single room.
pub const MAX_PHONES_PER_ROOM: usize = 16;
/// Maximum length accepted for `PushWakeTarget.endpoint`.
pub const MAX_WAKE_ENDPOINT_LEN: usize = 2048;
/// Maximum length accepted for `PushWakeTarget.opaqueToken`.
pub const MAX_WAKE_TOKEN_LEN: usize = 1024;

/// Close code sent to an older Host WS replaced by a newer host with a different `instanceId`.
pub const CLOSE_CODE_SUPERSEDED: u16 = 4000;
pub const CLOSE_REASON_SUPERSEDED: &str = "superseded_by_newer_host";
/// Close code sent when `HostHello` is missing, malformed, expired, mismatched, or fails ECDSA.
pub const CLOSE_CODE_UNAUTHORIZED_HOST: u16 = 4001;
pub const CLOSE_REASON_UNAUTHORIZED_HOST: &str = "unauthorized_host";
/// Close code sent to an older Host WS replaced by the same `instanceId`.
pub const CLOSE_CODE_RECONNECTED_SAME_INSTANCE: u16 = 4002;
pub const CLOSE_REASON_RECONNECTED_SAME_INSTANCE: &str = "reconnected_same_instance";
/// Close code sent to phone sockets attached to a Host WS that was replaced.
pub const CLOSE_CODE_HOST_RECONNECTED: u16 = 1012;
pub const CLOSE_REASON_HOST_RECONNECTED: &str = "host_reconnected";
/// Close code sent when a room already has [`MAX_PHONES_PER_ROOM`] concurrent phone sockets.
pub const CLOSE_CODE_ROOM_FULL: u16 = 1013;
pub const CLOSE_REASON_ROOM_FULL: &str = "room_full";
/// Close code sent when no authenticated Host WS is online for the room.
pub const CLOSE_CODE_HOST_OFFLINE: u16 = 1013;
pub const CLOSE_REASON_HOST_OFFLINE: &str = "host_offline";

/// Errors produced when validating pure relay wire values or building room URLs.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum WireError {
    #[error("invalid base64url-no-pad encoding")]
    InvalidBase64Url,
    #[error("invalid hostKeyId: must be 43-char canonical base64url-no-pad encoding of 32 bytes")]
    InvalidHostKeyId,
    #[error("invalid instanceId: must be 1..=64 printable non-whitespace ASCII characters")]
    InvalidInstanceId,
    #[error("invalid relay base URL")]
    InvalidRelayUrl,
    #[error("invalid push wake target")]
    InvalidWakeTarget,
}

/// Encodes bytes as canonical RFC 4648 base64url without `=` padding.
pub fn encode_base64url(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

/// Decodes canonical RFC 4648 base64url without `=` padding (rejects padding and trailing bits).
pub fn decode_base64url(text: &str) -> Result<Vec<u8>, WireError> {
    URL_SAFE_NO_PAD
        .decode(text)
        .map_err(|_| WireError::InvalidBase64Url)
}

/// Validates a 43-char canonical base64url-no-pad `hostKeyId` and returns its raw 32 bytes.
pub fn validate_host_key_id(id: &str) -> Result<[u8; 32], WireError> {
    if id.len() != HOST_KEY_ID_ENCODED_LEN {
        return Err(WireError::InvalidHostKeyId);
    }
    let decoded = decode_base64url(id).map_err(|_| WireError::InvalidHostKeyId)?;
    decoded.try_into().map_err(|_| WireError::InvalidHostKeyId)
}

/// Validates that `instance_id` is 1..=64 printable non-whitespace ASCII bytes (`0x21..=0x7e`).
pub fn validate_instance_id(instance_id: &str) -> Result<(), WireError> {
    if instance_id.is_empty()
        || instance_id.len() > MAX_INSTANCE_ID_LEN
        || !instance_id.bytes().all(|b| (0x21..=0x7e).contains(&b))
    {
        return Err(WireError::InvalidInstanceId);
    }
    Ok(())
}

/// Computes `base64url_no_pad(SHA-256(b"byok-direct-host-key-id-v1\n" || sign_65 || kem_65))`.
pub fn compute_host_key_id(
    host_sign_sec1_65: &[u8; P256_PUBLIC_KEY_SEC1_LEN],
    host_kem_sec1_65: &[u8; P256_PUBLIC_KEY_SEC1_LEN],
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(HOST_KEY_ID_DOMAIN);
    hasher.update(host_sign_sec1_65);
    hasher.update(host_kem_sec1_65);
    let digest: [u8; 32] = hasher.finalize().into();
    encode_base64url(&digest)
}

/// Builds the canonical room base URL `<relay_base>/relay/v1/room/<host_key_id>`.
///
/// Preserves the input scheme (`http`, `https`, `ws`, or `wss`) and rejects credentials, query
/// strings, and fragments.
pub fn room_url(relay_base: &str, host_key_id: &str) -> Result<String, WireError> {
    validate_host_key_id(host_key_id)?;
    let parsed = Url::parse(relay_base.trim()).map_err(|_| WireError::InvalidRelayUrl)?;
    match parsed.scheme() {
        "http" | "https" | "ws" | "wss" => {}
        _ => return Err(WireError::InvalidRelayUrl),
    }
    if parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(WireError::InvalidRelayUrl);
    }
    let normalized = parsed.as_str().trim_end_matches('/');
    Ok(format!("{normalized}{}", room_path(host_key_id)))
}

/// The path of a room below the relay base URL.
pub fn room_path(host_key_id: &str) -> String {
    format!("/relay/v1/room/{host_key_id}")
}

/// Builds the Host WebSocket URL `<ws|wss>://<relay>/relay/v1/room/<host_key_id>/host`.
pub fn host_ws_url(relay_base: &str, host_key_id: &str) -> Result<String, WireError> {
    let base = room_url(relay_base, host_key_id)?;
    let ws_base = if let Some(rest) = base.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = base.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        base
    };
    Ok(format!("{ws_base}/host"))
}

/// Validates a keyless [`PushWakeTarget`] before storing it in room state.
pub fn validate_wake_target(target: &PushWakeTarget) -> Result<(), WireError> {
    if target.endpoint.len() > MAX_WAKE_ENDPOINT_LEN
        || target.opaque_token.len() > MAX_WAKE_TOKEN_LEN
    {
        return Err(WireError::InvalidWakeTarget);
    }
    if target.opaque_token.bytes().any(|b| b < 0x20 || b == 0x7f)
        || target.endpoint.bytes().any(|b| b < 0x20 || b == 0x7f)
    {
        return Err(WireError::InvalidWakeTarget);
    }
    match target.provider {
        PushWakeProvider::Noop => Ok(()),
        PushWakeProvider::Webhook => {
            if target.opaque_token.is_empty() {
                return Err(WireError::InvalidWakeTarget);
            }
            let parsed = Url::parse(&target.endpoint).map_err(|_| WireError::InvalidWakeTarget)?;
            if !matches!(parsed.scheme(), "http" | "https")
                || parsed.host_str().is_none()
                || !parsed.username().is_empty()
                || parsed.password().is_some()
                || parsed.fragment().is_some()
            {
                return Err(WireError::InvalidWakeTarget);
            }
            Ok(())
        }
        PushWakeProvider::ApnsStub | PushWakeProvider::FcmStub => {
            if target.opaque_token.is_empty() {
                return Err(WireError::InvalidWakeTarget);
            }
            Ok(())
        }
    }
}

/// First text JSON message sent by a Host on `GET /relay/v1/room/<host_key_id>/host`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "HostHelloEnvelope", into = "HostHelloEnvelope")]
pub struct HostHello {
    pub version: u8,
    pub host_key_id: String,
    pub host_sign_public_key: String,
    pub host_kem_public_key: String,
    pub instance_id: String,
    pub timestamp_ms: u64,
    pub signature: String,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum HostHelloEnvelope {
    #[serde(rename_all = "camelCase")]
    HostHello {
        version: u8,
        host_key_id: String,
        host_sign_public_key: String,
        host_kem_public_key: String,
        instance_id: String,
        timestamp_ms: u64,
        signature: String,
    },
}

impl From<HostHelloEnvelope> for HostHello {
    fn from(envelope: HostHelloEnvelope) -> Self {
        match envelope {
            HostHelloEnvelope::HostHello {
                version,
                host_key_id,
                host_sign_public_key,
                host_kem_public_key,
                instance_id,
                timestamp_ms,
                signature,
            } => Self {
                version,
                host_key_id,
                host_sign_public_key,
                host_kem_public_key,
                instance_id,
                timestamp_ms,
                signature,
            },
        }
    }
}

impl From<HostHello> for HostHelloEnvelope {
    fn from(hello: HostHello) -> Self {
        Self::HostHello {
            version: hello.version,
            host_key_id: hello.host_key_id,
            host_sign_public_key: hello.host_sign_public_key,
            host_kem_public_key: hello.host_kem_public_key,
            instance_id: hello.instance_id,
            timestamp_ms: hello.timestamp_ms,
            signature: hello.signature,
        }
    }
}

/// Relay acknowledgement sent to a newly authenticated Host WebSocket.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "HostReadyEnvelope", into = "HostReadyEnvelope")]
pub struct HostReady {
    pub version: u8,
    pub host_key_id: String,
    pub superseded_previous: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum HostReadyEnvelope {
    #[serde(rename_all = "camelCase")]
    HostReady {
        version: u8,
        host_key_id: String,
        superseded_previous: bool,
    },
}

impl From<HostReadyEnvelope> for HostReady {
    fn from(envelope: HostReadyEnvelope) -> Self {
        match envelope {
            HostReadyEnvelope::HostReady {
                version,
                host_key_id,
                superseded_previous,
            } => Self {
                version,
                host_key_id,
                superseded_previous,
            },
        }
    }
}

impl From<HostReady> for HostReadyEnvelope {
    fn from(ready: HostReady) -> Self {
        Self::HostReady {
            version: ready.version,
            host_key_id: ready.host_key_id,
            superseded_previous: ready.superseded_previous,
        }
    }
}

/// Payload type of a multiplexed phone WebSocket frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FrameKind {
    Text,
    Binary,
}

/// Keyless push wake provider kind registered by a Host.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PushWakeProvider {
    Noop,
    Webhook,
    ApnsStub,
    FcmStub,
}

/// Opaque wake target stored per room. Holds no APNs/FCM certificates or signing secrets.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PushWakeTarget {
    pub provider: PushWakeProvider,
    pub endpoint: String,
    pub opaque_token: String,
}

/// Without the token: whoever has it can wake the phone.
impl std::fmt::Debug for PushWakeTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PushWakeTarget")
            .field("provider", &self.provider)
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

/// Messages sent from the desktop Host to the relay after `HostHello` authentication.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum HostToRelayMessage {
    #[serde(rename_all = "camelCase")]
    PairResponse {
        req_id: String,
        status: u16,
        #[serde(default)]
        retry_after_secs: Option<u64>,
        body: String,
    },
    #[serde(rename_all = "camelCase")]
    Frame {
        conn_id: String,
        kind: FrameKind,
        data: String,
    },
    #[serde(rename_all = "camelCase")]
    PhoneClose {
        conn_id: String,
        code: u16,
        reason: String,
    },
    #[serde(rename_all = "camelCase")]
    WakeRegister {
        target: Option<PushWakeTarget>,
    },
    Ping {
        ts: u64,
    },
    Pong {
        ts: u64,
    },
}

/// Messages sent from the relay to the authenticated desktop Host WebSocket.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum RelayToHostMessage {
    #[serde(rename_all = "camelCase")]
    HostReady {
        version: u8,
        host_key_id: String,
        superseded_previous: bool,
    },
    #[serde(rename_all = "camelCase")]
    PairRequest {
        req_id: String,
        body: String,
    },
    #[serde(rename_all = "camelCase")]
    PhoneOpen {
        conn_id: String,
    },
    #[serde(rename_all = "camelCase")]
    Frame {
        conn_id: String,
        kind: FrameKind,
        data: String,
    },
    #[serde(rename_all = "camelCase")]
    PhoneClose {
        conn_id: String,
        code: u16,
        reason: String,
    },
    #[serde(rename_all = "camelCase")]
    WakeAck {
        registered: bool,
    },
    Ping {
        ts: u64,
    },
    Pong {
        ts: u64,
    },
}
