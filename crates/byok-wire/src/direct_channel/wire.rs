//! The JSON messages. Every rule that one field can carry is checked while it is read, and
//! unknown or repeated fields are refused.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use serde_json::{Map, Value};

use super::framing::PROTOCOL_MAX_FRAMES_PER_KEY;
use super::keys::{HostKeyId, PhoneId};
use super::session::SessionId;
use super::{Error, VERSION};
use crate::hpke::P256PublicKey;
use crate::object;

/// JavaScript cannot hold a larger integer exactly.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// Bytes as base64url without padding. The decoder takes the canonical form only.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Base64<const N: usize>(pub [u8; N]);

impl<const N: usize> Base64<N> {
    pub fn decode(text: &str) -> Option<Self> {
        let mut bytes = [0; N];
        let length = URL_SAFE_NO_PAD.decode_slice(text, &mut bytes).ok()?;
        (length == N).then_some(Self(bytes))
    }
}

impl<const N: usize> fmt::Display for Base64<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&URL_SAFE_NO_PAD.encode(self.0))
    }
}

impl<const N: usize> fmt::Debug for Base64<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl<const N: usize> Serialize for Base64<N> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de, const N: usize> Deserialize<'de> for Base64<N> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::decode(&String::deserialize(deserializer)?)
            .ok_or_else(|| de::Error::custom("not canonical base64url of the right length"))
    }
}

#[derive(Debug)]
pub(super) struct Ciphertext(pub Vec<u8>);

impl Serialize for Ciphertext {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&URL_SAFE_NO_PAD.encode(&self.0))
    }
}

impl<'de> Deserialize<'de> for Ciphertext {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        URL_SAFE_NO_PAD
            .decode(String::deserialize(deserializer)?)
            .map(Self)
            .map_err(de::Error::custom)
    }
}

pub(super) mod point {
    use super::{Base64, Deserialize, Deserializer, P256PublicKey, Serialize, Serializer, de};

    pub fn serialize<S: Serializer>(key: &P256PublicKey, serializer: S) -> Result<S::Ok, S::Error> {
        Base64(key.to_bytes()).serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<P256PublicKey, D::Error> {
        let bytes = Base64::<65>::deserialize(deserializer)?;
        P256PublicKey::from_bytes(&bytes.0).map_err(de::Error::custom)
    }
}

/// An optional key that may be absent but not `null`.
mod optional_point {
    use super::{Deserializer, P256PublicKey, Serializer, point};

    pub fn serialize<S: Serializer>(
        key: &Option<P256PublicKey>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match key {
            Some(key) => point::serialize(key, serializer),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<P256PublicKey>, D::Error> {
        point::deserialize(deserializer).map(Some)
    }
}

/// `v: 1`.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(try_from = "u8", into = "u8")]
pub(super) struct V1;

impl TryFrom<u8> for V1 {
    type Error = &'static str;

    fn try_from(version: u8) -> Result<Self, Self::Error> {
        (version == VERSION)
            .then_some(Self)
            .ok_or("unsupported version")
    }
}

impl From<V1> for u8 {
    fn from(_: V1) -> Self {
        VERSION
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(super) enum Suite {
    #[serde(rename = "byok-direct-v1.p256.hkdf-sha256.aes-256-gcm")]
    V1,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(super) enum TrustMode {
    #[serde(rename = "qr-pinned")]
    QrPinned,
}

/// Milliseconds since the Unix epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub(super) struct Millis(u64);

impl Millis {
    pub const MAX: Self = Self(MAX_SAFE_INTEGER);

    pub fn get(self) -> u64 {
        self.0
    }

    pub fn to_be_bytes(self) -> [u8; 8] {
        self.0.to_be_bytes()
    }
}

impl TryFrom<u64> for Millis {
    type Error = Error;

    fn try_from(value: u64) -> Result<Self, Error> {
        (value <= MAX_SAFE_INTEGER)
            .then_some(Self(value))
            .ok_or(Error::InvalidInput)
    }
}

impl From<Millis> for u64 {
    fn from(value: Millis) -> Self {
        value.0
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub(super) struct MaxFrames(u32);

impl TryFrom<u32> for MaxFrames {
    type Error = Error;

    fn try_from(value: u32) -> Result<Self, Error> {
        (1..=PROTOCOL_MAX_FRAMES_PER_KEY)
            .contains(&value)
            .then_some(Self(value))
            .ok_or(Error::InvalidInput)
    }
}

impl From<MaxFrames> for u32 {
    fn from(value: MaxFrames) -> Self {
        value.0
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Message {
    PairingRequest(PairingRequest),
    PairingConfirmation(PairingConfirmation),
    ServerChallenge(ServerChallenge),
    ClientHello(Box<ClientHello>),
    ServerHello(Box<ServerHello>),
    ClientConfirm(ClientConfirm),
    ServerActivate(ServerActivate),
    RevocationNotice(RevocationNotice),
}

impl Message {
    pub fn decode(text: &str) -> Option<Self> {
        object::from_str(text).ok()
    }

    pub fn encode(&self) -> String {
        serde_json::to_string(self).expect("every field has a JSON form")
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PairingRequest {
    pub v: V1,
    pub suite: Suite,
    pub trust_mode: TrustMode,
    pub host_key_id: HostKeyId,
    #[serde(with = "point")]
    pub phone_pair_eph_pub: P256PublicKey,
    pub client_pairing_nonce: Base64<32>,
    pub issued_at_ms: Millis,
    pub ciphertext: Ciphertext,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PairingConfirmation {
    pub v: V1,
    pub suite: Suite,
    pub trust_mode: TrustMode,
    pub host_key_id: HostKeyId,
    pub ciphertext: Ciphertext,
    pub host_confirm_sig: Base64<64>,
}

/// The sealed content of a pairing request.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PairingIdentity {
    #[serde(with = "point")]
    pub phone_sign_public_key: P256PublicKey,
    pub phone_label: String,
    pub phone_pop_sig: Base64<64>,
}

/// The sealed content of a pairing confirmation.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PairingReceipt {
    pub committed_at_ms: Millis,
    pub host_metadata: Map<String, Value>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ServerChallenge {
    pub v: V1,
    pub suite: Suite,
    pub host_key_id: HostKeyId,
    pub server_nonce: Base64<32>,
    pub issued_at_ms: Millis,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ClientHello {
    pub v: V1,
    pub suite: Suite,
    pub trust_mode: TrustMode,
    pub host_key_id: HostKeyId,
    pub phone_id: PhoneId,
    #[serde(with = "point")]
    pub phone_eph_pub: P256PublicKey,
    pub client_nonce: Base64<32>,
    pub phone_auth_sig: Base64<64>,
    #[serde(
        default,
        with = "optional_point",
        skip_serializing_if = "Option::is_none"
    )]
    pub phone_sign_public_key: Option<P256PublicKey>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ServerHello {
    pub v: V1,
    pub suite: Suite,
    pub trust_mode: TrustMode,
    pub session_id: SessionId,
    pub host_key_id: HostKeyId,
    pub phone_id: PhoneId,
    #[serde(with = "point")]
    pub host_eph_pub: P256PublicKey,
    pub server_nonce: Base64<32>,
    pub client_nonce: Base64<32>,
    pub max_frames_per_key: MaxFrames,
    pub host_auth_sig: Base64<64>,
    pub server_key_confirm: Base64<32>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ClientConfirm {
    pub v: V1,
    pub session_id: SessionId,
    pub client_key_confirm: Base64<32>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ServerActivate {
    pub v: V1,
    pub session_id: SessionId,
    pub host_activate_mac: Base64<32>,
    pub host_activate_sig: Base64<64>,
}

/// Bound to the nonces of a handshake or to a session, never to neither.
#[derive(Debug, Serialize, Deserialize)]
#[serde(
    tag = "bindingKind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(super) enum RevocationNotice {
    Handshake {
        v: V1,
        host_key_id: HostKeyId,
        phone_id: PhoneId,
        server_nonce: Base64<32>,
        client_nonce: Base64<32>,
        revoked_at_ms: Millis,
        host_revocation_sig: Base64<64>,
    },
    Session {
        v: V1,
        host_key_id: HostKeyId,
        phone_id: PhoneId,
        session_id: SessionId,
        revoked_at_ms: Millis,
        host_revocation_sig: Base64<64>,
    },
}

/// A TypeScript peer refuses these keys at any depth, because they reach the prototype of an
/// object. The host must find out before the commit spends the pairing secret.
pub(super) fn has_forbidden_key(members: &Map<String, Value>) -> bool {
    fn inside(value: &Value) -> bool {
        match value {
            Value::Array(items) => items.iter().any(inside),
            Value::Object(members) => has_forbidden_key(members),
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => false,
        }
    }
    members.iter().any(|(key, value)| {
        matches!(key.as_str(), "__proto__" | "constructor" | "prototype") || inside(value)
    })
}
