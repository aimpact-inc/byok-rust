//! The HTTP bodies and queries of `http-api.ts` that the golden lines cover.
//!
//! These are not envelopes. A batch keeps each envelope as the received bytes: the receiver reads
//! it with [`Envelope::decode`](super::Envelope::decode), so one bad entry is refused on its own.

use super::common::{ClientVersion, ConfiguredToolsets, Uuid};
use super::conn::{HarnessInfo, Inventory, ProtocolVersions, UnavailableHarness};
use super::format::{length, matches};
use super::json::{Json, Object};
use super::schema::{
    Count, Int, List, Nullable, PayloadError, Positive, Result, Rule, SafeInteger, Wire, closed,
    object, record, text,
};
use crate::base64url::decoded_length;
use crate::scalar::{MAX_SAFE_INTEGER, is_digest, is_trimmed};
use serde_json::value::RawValue;
use std::collections::BTreeMap;
use std::fmt;
use zeroize::Zeroizing;

/// A body of one HTTP surface.
///
/// The text given to `decode`, the text that `encode` returns and any buffer that was outgrown while
/// reading or writing it are not wiped. Whoever holds a body with a secret owns those copies.
pub trait Body: Sized {
    fn decode(text: &str) -> Result<Self, PayloadError>;
    /// The bytes that a TypeScript peer makes of the same body.
    fn encode(&self) -> String;
}

macro_rules! bodies {
    ($($name:ident),+) => {$(
        impl Body for $name {
            fn decode(text: &str) -> Result<Self, PayloadError> {
                Self::read(parse(text)?)
            }

            fn encode(&self) -> String {
                let tree = self.write();
                let text = tree.to_text();
                // The tree of a pairing or token body holds a copy of its secret.
                tree.wipe();
                text
            }
        }
    )+};
}

bodies!(
    PairRequest,
    PairResponse,
    PairSupersededResponse,
    PairingCodeInvalidResponse,
    DeviceNotRegisteredResponse,
    ChallengeRequest,
    ChallengeResponse,
    TokenRequest,
    TokenResponse,
    PresencePublishRequest,
    EventsPollQuery,
    MessagesSendResponse
);

mod blob;
mod preparation;
mod projection;
pub use blob::{BlobDownloadUrlResponse, CreateBlobRequest, CreateBlobResponse};
pub use preparation::{
    InputPreparationCompletionRequest, InputPreparationReadback, InputPreparationReadbackState,
};
pub use projection::{
    HomeProjectionCompletion, HomeProjectionOutcome, HomeProjectionReadback, HomeProjectionStatus,
};

fn parse(text: &str) -> Result<Json, PayloadError> {
    Json::parse(text).map_err(|error| Rule::Json(error.to_string()).into())
}

/// A pairing code, an access token or the signature that buys one. `Debug` does not print it, and
/// the text is wiped on drop.
///
/// Only this copy is wiped. The input text, the result of [`Body::encode`] and a buffer that was
/// outgrown are not.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretText(Zeroizing<String>);

impl SecretText {
    pub fn new(secret: impl Into<String>) -> Self {
        Self(Zeroizing::new(secret.into()))
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretText(..)")
    }
}

impl Wire for SecretText {
    fn read(json: Json) -> Result<Self> {
        String::read(json).map(Self::new)
    }

    fn write(&self) -> Json {
        Json::String(self.expose().to_owned())
    }
}

/// The rule of every text that a pairing stores. It counts UTF-16 code units.
fn pairing_text(text: &str, units: usize) -> Result<(), Rule> {
    let valid = !text.is_empty()
        && text.encode_utf16().count() <= units
        && !text.contains(char::is_control);
    matches(valid, "text of a bounded size without control characters")
}

text! {
    DeviceName = |text| pairing_text(text, 64);
    DeviceId = |text| pairing_text(text, 64);
    TenantId = |text| {
        pairing_text(text, 200)?;
        matches(is_trimmed(text), "text without space at its ends")
    };
    /// A lowercase hex SHA-256 of the product and the machine identity.
    MachineId = |text| {
        matches(is_digest(text, ""), "64 lowercase hexadecimal digits")
    };
    /// Names the current device of one machine.
    DeviceDigest = |text| {
        matches(decoded_length(text) == Some(32), "canonical unpadded base64url of 32 bytes")
    };
    PresenceDetail = |text| length(text, 0, 512);
}

record! {
    /// `POST /byok/pair`.
    strip PairRequest {
        pairing_code: SecretText = "pairingCode",
        device_name: DeviceName = "deviceName",
        device_public_key: String = "devicePublicKey",
        machine_id: Option<MachineId> = "machineId",
        /// `null` when the client knows no current device. It is never absent.
        expected_device_digest: Nullable<DeviceDigest> = "expectedDeviceDigest",
    }
}

record! {
    strip PairResponse {
        device_id: DeviceId = "deviceId",
        access_token: SecretText = "accessToken",
        refresh_hint: Option<String> = "refreshHint",
        /// Seconds from the receipt of this response.
        expires_in: Positive = "expiresIn",
        tenant_id: TenantId = "tenantId",
    }
}

closed! { SupersededError { Superseded = "pairing superseded", } }
closed! { SupersededCode { Superseded = "pairing_superseded", } }
closed! { InvalidCodeError { Invalid = "invalid pairing code", } }
closed! { InvalidCodeCode { Invalid = "pairing_code_invalid", } }

record! {
    /// `409` of a pairing.
    strip PairSupersededResponse {
        error: SupersededError = "error",
        code: SupersededCode = "code",
        current_device_digest: Nullable<DeviceDigest> = "currentDeviceDigest",
    }
}

record! {
    /// `401` of a pairing: the code is unknown, expired or used.
    strip PairingCodeInvalidResponse {
        error: InvalidCodeError = "error",
        code: InvalidCodeCode = "code",
    }
}

closed! { DeviceNotRegisteredCode { NotRegistered = "device_not_registered", } }

record! {
    /// The one typed `401` of a challenge and a token request: the id names no registration,
    /// because it never did or because the device was revoked. Any other `401` is not a
    /// revocation.
    strip DeviceNotRegisteredResponse {
        error: String = "error",
        code: DeviceNotRegisteredCode = "code",
    }
}

record! {
    strip ChallengeRequest {
        device_id: String = "deviceId",
    }
}

record! {
    strip ChallengeResponse {
        nonce: String = "nonce",
    }
}

record! {
    strip TokenRequest {
        device_id: String = "deviceId",
        nonce: String = "nonce",
        signature: SecretText = "signature",
    }
}

record! {
    strip TokenResponse {
        access_token: SecretText = "accessToken",
        expires_in: Positive = "expiresIn",
    }
}

closed! {
    PresenceLevel {
        Online = "online",
        Thinking = "thinking",
        Working = "working",
        Error = "error",
        Offline = "offline",
    }
}

record! {
    /// `PUT /byok/presence`. An absent field is unknown.
    strip PresencePublishRequest {
        level: PresenceLevel = "level",
        detail: Option<PresenceDetail> = "detail",
        configured_toolsets: Option<ConfiguredToolsets> = "configuredToolsets",
        client_version: Option<ClientVersion> = "clientVersion",
        protocol_versions: Option<ProtocolVersions> = "protocolVersions",
        harnesses: Option<Inventory<HarnessInfo>> = "harnesses",
        runtime_unavailable: Option<Inventory<UnavailableHarness>> = "runtimeUnavailable",
    }
}

record! {
    /// The query of `GET /byok/events`.
    strip EventsPollQuery {
        /// Reads ahead and acknowledges nothing.
        after_seq: Option<Count> = "afterSeq",
        cursor: Option<Count> = "cursor",
    }
}

impl EventsPollQuery {
    /// How far `afterSeq` may be ahead of `cursor`: `MAILBOX_READ_AHEAD_MAX_SEQS` of `version.ts`.
    pub const MAX_AHEAD: u64 = 4096;
}

record! {
    /// The limits of the deployment on activity.
    strip ActivityIngress {
        activity_max_events: Positive = "activityMaxEvents",
        activity_max_bytes: Int<2, { MAX_SAFE_INTEGER as i64 }> = "activityMaxBytes",
    }
}

/// An envelope of a batch, as the received bytes.
#[derive(Clone, Debug)]
pub struct Entry(Box<RawValue>);

impl Entry {
    pub fn new(text: &str) -> Result<Self, PayloadError> {
        RawValue::from_string(text.to_owned())
            .map(Self)
            .map_err(|error| Rule::Json(error.to_string()).into())
    }

    pub fn text(&self) -> &str {
        self.0.get()
    }
}

fn not_json(error: serde_json::Error) -> PayloadError {
    Rule::Json(error.to_string()).into()
}

/// The entries of the array `name`, and the other members of the object.
fn split(text: &str, name: &str) -> Result<(Vec<Entry>, Object), PayloadError> {
    if !text.trim_start().starts_with('{') {
        // Invalid JSON keeps its own error.
        object(parse(text)?)?;
    }
    let mut members: BTreeMap<String, &RawValue> = serde_json::from_str(text).map_err(not_json)?;
    let entries = members
        .remove(name)
        .ok_or_else(|| PayloadError::from(Rule::Missing).at(name))?;
    if !entries.get().starts_with('[') {
        return Err(PayloadError::from(Rule::Type("an array")).at(name));
    }
    let entries: Vec<Box<RawValue>> = serde_json::from_str(entries.get()).map_err(not_json)?;
    let rest = members
        .into_iter()
        .map(|(key, value)| Ok((key, parse(value.get())?)))
        .collect::<Result<Object>>()?;
    Ok((entries.into_iter().map(Entry).collect(), rest))
}

fn join(name: &str, entries: &[Entry], rest: &Json) -> String {
    let entries: Vec<&str> = entries.iter().map(Entry::text).collect();
    let rest = rest.to_text();
    let rest = &rest[1..rest.len() - 1];
    let comma = if rest.is_empty() { "" } else { "," };
    format!(r#"{{"{name}":[{}]{comma}{rest}}}"#, entries.join(","))
}

record! {
    strip PollTail {
        cursor: SafeInteger = "cursor",
        ingress: ActivityIngress = "ingress",
    }
}

/// The page of `GET /byok/events`.
#[derive(Clone, Debug)]
pub struct EventsPollResponse {
    /// Not yet decoded. An entry that does not decode stalls its own sequence only.
    pub events: Vec<Entry>,
    pub cursor: SafeInteger,
    pub ingress: ActivityIngress,
}

impl Body for EventsPollResponse {
    fn decode(text: &str) -> Result<Self, PayloadError> {
        let (events, rest) = split(text, "events")?;
        let PollTail { cursor, ingress } = PollTail::read(Json::Object(rest))?;
        Ok(Self {
            events,
            cursor,
            ingress,
        })
    }

    fn encode(&self) -> String {
        let tail = PollTail {
            cursor: self.cursor,
            ingress: self.ingress.clone(),
        };
        join("events", &self.events, &tail.write())
    }
}

/// The batch of `POST /byok/messages`.
#[derive(Clone, Debug)]
pub struct MessagesSendRequest {
    messages: Vec<Entry>,
}

impl MessagesSendRequest {
    /// `MAX_MESSAGES_PER_BATCH`.
    pub const MAX_MESSAGES: usize = 256;
    /// The limit of the encoded body in bytes, `MESSAGES_SEND_MAX_BODY_BYTES`. A server answers 413
    /// above it, before anything is decoded.
    pub const MAX_BODY: usize = 2 * 1024 * 1024;

    /// Each entry is an object with a positive wire major `v` and a UUID `id`. Another major passes,
    /// so that the server can answer it on its own.
    pub fn new(messages: Vec<Entry>) -> Result<Self, PayloadError> {
        if messages.len() > Self::MAX_MESSAGES {
            return Err(PayloadError::from(Rule::Items(0, Self::MAX_MESSAGES)).at("messages"));
        }
        for (index, entry) in messages.iter().enumerate() {
            correlation(entry.text()).map_err(|error| error.at(index).at("messages"))?;
        }
        Ok(Self { messages })
    }

    pub fn messages(&self) -> &[Entry] {
        &self.messages
    }
}

/// Reads `v` and `id` and nothing below them, which the entry's own decoding does.
fn correlation(entry: &str) -> Result<(), PayloadError> {
    if !entry.starts_with('{') {
        return Err(Rule::Type("an object").into());
    }
    let members: BTreeMap<String, &RawValue> = serde_json::from_str(entry).map_err(not_json)?;
    let member = |name: &str| {
        members
            .get(name)
            .map(|value| parse(value.get()))
            .transpose()
    };
    Positive::read_member(member("v")?).map_err(|error| error.at("v"))?;
    Uuid::read_member(member("id")?).map_err(|error| error.at("id"))?;
    Ok(())
}

impl Body for MessagesSendRequest {
    fn decode(text: &str) -> Result<Self, PayloadError> {
        let (messages, _) = split(text, "messages")?;
        Self::new(messages)
    }

    fn encode(&self) -> String {
        join("messages", &self.messages, &Json::Object(Object::default()))
    }
}

closed! { SendOutcome { Accepted = "accepted", Duplicate = "duplicate", Rejected = "rejected", } }

/// Why the server rejected an envelope. A reason that this version does not know reads as
/// `unknown`, and encodes as `unknown`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefusalReason {
    PayloadInvalid,
    NotPermitted,
    LimitExceeded,
    StateConflict,
    Unsupported,
    ProtocolVersionUnsupported,
    TypeUnsupported,
    Unknown,
}

impl RefusalReason {
    const KNOWN: [Self; 7] = [
        Self::PayloadInvalid,
        Self::NotPermitted,
        Self::LimitExceeded,
        Self::StateConflict,
        Self::Unsupported,
        Self::ProtocolVersionUnsupported,
        Self::TypeUnsupported,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::PayloadInvalid => "payload_invalid",
            Self::NotPermitted => "not_permitted",
            Self::LimitExceeded => "limit_exceeded",
            Self::StateConflict => "state_conflict",
            Self::Unsupported => "unsupported",
            Self::ProtocolVersionUnsupported => "protocol_version_unsupported",
            Self::TypeUnsupported => "type_unsupported",
            Self::Unknown => "unknown",
        }
    }
}

impl Wire for RefusalReason {
    fn read(json: Json) -> Result<Self> {
        let text = String::read(json)?;
        length(&text, 0, 64)?;
        let known = Self::KNOWN
            .into_iter()
            .find(|reason| reason.as_str() == text);
        Ok(known.unwrap_or(Self::Unknown))
    }

    fn write(&self) -> Json {
        Json::String(self.as_str().to_owned())
    }
}

record! {
    strip MessageOutcome {
        id: Uuid = "id",
        outcome: SendOutcome = "outcome",
        reason: Option<RefusalReason> = "reason",
    }
}

record! {
    /// The answer of `POST /byok/messages`. The client checks it against the batch that it posted.
    strip MessagesSendResponse {
        accepted: Count = "accepted",
        rejected: Option<Count> = "rejected",
        ingress: Option<ActivityIngress> = "ingress",
        outcomes: List<MessageOutcome, 0, { MessagesSendRequest::MAX_MESSAGES }> = "outcomes",
    }
}
