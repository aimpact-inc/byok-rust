//! The `agent.*` messages of reliable egress, Agent messages, content reads and home projections.

use super::common::{
    AgentRef, BlobRef, ContentHash, ContentReadPolicy, HomeAgentRef, MessageContentType,
    MessageContract, MimeType, PolicyRevision, RuntimeId, SessionRef, Uuid,
};
use super::format::{bytes, length, matches};
use super::json::{Json, Object};
use super::schema::{
    Check, Count, Fields, FreeJson, Int, PayloadError, Positive, Result, Rule, True, Wire, closed,
    member, open, put_member, record, text,
};
use super::sealed::{ContentMac, SealedAgentMessage, error};
use crate::scalar::has_control;

const MAX_MESSAGE_BYTES: i64 = 256 * 1024;

/// JSON that the Host does not interpret, bounded by the bytes of its `JSON.stringify` text. As
/// `z.json()`, it has no `__proto__` member.
#[derive(Clone, Debug, PartialEq)]
pub struct OpaqueJson<const MAX_BYTES: usize>(FreeJson<1>);

impl<const MAX_BYTES: usize> OpaqueJson<MAX_BYTES> {
    pub fn new(json: Json) -> Result<Self, PayloadError> {
        // The depth is checked before the copy, which recurses.
        let json = FreeJson::<1>::new(json)?;
        let json = FreeJson::new(without_proto(json.json()))?;
        if json.json().to_text().len() > MAX_BYTES {
            return Err(Rule::Bytes(MAX_BYTES).into());
        }
        Ok(Self(json))
    }

    pub fn json(&self) -> &Json {
        self.0.json()
    }
}

fn without_proto(json: &Json) -> Json {
    match json {
        Json::Array(items) => Json::Array(items.iter().map(without_proto).collect()),
        Json::Object(object) => Json::Object(
            object
                .iter()
                .filter(|(key, _)| *key != "__proto__")
                .map(|(key, value)| (key.to_owned(), without_proto(value)))
                .collect::<Object>(),
        ),
        Json::Null | Json::Bool(_) | Json::Number(_) | Json::String(_) => json.clone(),
    }
}

impl<const MAX_BYTES: usize> Wire for OpaqueJson<MAX_BYTES> {
    fn read(json: Json) -> Result<Self> {
        Self::new(json)
    }

    fn write(&self) -> Json {
        self.0.write()
    }
}

pub type EgressByteCount = Int<0, MAX_MESSAGE_BYTES>;

record! {
    /// installation -> server: one item of the reliable lane, as the Agent produced it.
    strict EgressReliable {
        agent_ref: AgentRef = "agentRef",
        session_ref: SessionRef = "sessionRef",
        policy_revision: PolicyRevision = "policyRevision",
        event_id: Uuid = "eventId",
        cursor: Positive = "cursor",
        payload: OpaqueJson<262_144> = "payload",
        content_hash: ContentHash = "contentHash",
        byte_count: EgressByteCount = "byteCount",
    }
}

record! {
    /// server -> installation: the acknowledgement of one reliable item.
    strict EgressAck {
        agent_ref: AgentRef = "agentRef",
        session_ref: SessionRef = "sessionRef",
        policy_revision: PolicyRevision = "policyRevision",
        event_id: Uuid = "eventId",
        cursor: Positive = "cursor",
        receipt_id: Uuid = "receiptId",
    }
}

text! {
    DraftText = |text| bytes(text, 16 * 1024);
    MessageBody = |text| {
        matches(!text.is_empty(), "text that is not empty")?;
        bytes(text, 256 * 1024)
    };
    ReasonCode = |text| {
        length(text, 1, 160)?;
        let valid = text.starts_with(|first: char| first.is_ascii_alphanumeric())
            && text.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-')
            });
        matches(valid, "a portable code")
    };
}

record! {
    /// installation -> server: text to display before the message exists. `offset` counts UTF-8
    /// bytes within one revision.
    strict MessageDraft {
        agent_ref: AgentRef = "agentRef",
        revision: Positive = "revision",
        offset: Count = "offset",
        text: DraftText = "text",
        overflow: Option<True> = "overflow",
    }
}

record! {
    /// What names one Agent message.
    group MessageIdentity {
        agent_ref: AgentRef = "agentRef",
        session_ref: SessionRef = "sessionRef",
        contract: MessageContract = "contract",
        message_id: Uuid = "messageId",
        cursor: Positive = "cursor",
    }
}

record! {
    strict PlainMessage {
        identity: MessageIdentity = ..,
        content_type: MessageContentType = "contentType",
        body: MessageBody = "body",
        content_hash: ContentHash = "contentHash",
        byte_count: Int<1, MAX_MESSAGE_BYTES> = "byteCount",
    }
}

impl Check for PlainMessage {
    fn check(&self) -> Result<(), PayloadError> {
        if usize::try_from(self.byte_count.get()) != Ok(self.body.as_str().len()) {
            return Err(error("byteCount", "must equal the UTF-8 bytes of the body"));
        }
        Ok(())
    }
}

record! {
    strict SealedMessage {
        identity: MessageIdentity = ..,
        content_type: MessageContentType = "contentType",
        sealed: SealedAgentMessage = "sealed",
    }
}

/// installation -> server: one message that the Agent wrote.
#[derive(Clone, Debug, PartialEq)]
#[allow(clippy::large_enum_variant)] // `Payload` boxes it.
pub enum MessagePublish {
    Plain(super::schema::Checked<PlainMessage>),
    Sealed(SealedMessage),
}

impl Wire for MessagePublish {
    fn read(json: Json) -> Result<Self> {
        let object = super::schema::object(json)?;
        if object.get("sealed").is_some() {
            SealedMessage::read(Json::Object(object)).map(Self::Sealed)
        } else {
            Wire::read(Json::Object(object)).map(Self::Plain)
        }
    }

    fn write(&self) -> Json {
        match self {
            Self::Plain(message) => message.write(),
            Self::Sealed(message) => message.write(),
        }
    }
}

closed! { Disposition { Accepted = "accepted", Held = "held", Refused = "refused", } }

/// Names the content of a message: its hash, or the MAC of its sealed form.
#[derive(Clone, Debug, PartialEq)]
pub enum MessageDigest {
    Plain(ContentHash),
    Sealed(ContentMac),
}

impl Fields for MessageDigest {
    fn take(object: &mut Object) -> Result<Self> {
        let hash: Option<ContentHash> = member(object, "contentHash")?;
        let mac: Option<ContentMac> = member(object, "contentMac")?;
        match (hash, mac) {
            (Some(hash), None) => Ok(Self::Plain(hash)),
            (None, Some(mac)) => Ok(Self::Sealed(mac)),
            _ => Err(
                Rule::Relation("must have exactly one of `contentHash` and `contentMac`").into(),
            ),
        }
    }

    fn put(&self, object: &mut Object) {
        match self {
            Self::Plain(hash) => put_member(object, "contentHash", hash),
            Self::Sealed(mac) => put_member(object, "contentMac", mac),
        }
    }
}

record! {
    /// server -> installation: what the Host did with one message.
    strict MessageDisposition {
        identity: MessageIdentity = ..,
        outcome: Disposition = "outcome",
        receipt_id: Uuid = "receiptId",
        reason_code: Option<ReasonCode> = "reasonCode",
        digest: MessageDigest = ..,
    }
}

closed! { ContentSurface { Workspace = "workspace", Transcript = "transcript", Artifact = "artifact", } }
closed! { ActorKind { User = "user", Agent = "agent", System = "system", } }
closed! { DecodeAs { Bytes = "bytes", Utf8 = "utf8", } }

fn single_line(text: &str, maximum: usize) -> Result<(), Rule> {
    length(text, 1, maximum)?;
    matches(!has_control(text), "text without control characters")
}

fn is_absolute(path: &str) -> bool {
    path.starts_with('/')
        || matches!(path.as_bytes(), [drive, b':', b'\\' | b'/', ..] if drive.is_ascii_alphabetic())
}

text! {
    ActorId = |text| single_line(text, 512);
    /// A portable relative path without dot segments.
    ContentTarget = |text| {
        single_line(text, 1024)?;
        let portable = !text.contains('\\')
            && text.split('/').all(|segment| !matches!(segment, "" | "." | ".."));
        matches(portable, "a portable relative path")
    };
    AbsoluteCwd = |text| {
        single_line(text, 4096)?;
        matches(is_absolute(text), "an absolute path")
    };
}

record! {
    strict Actor {
        kind: ActorKind = "kind",
        id: ActorId = "id",
    }
}

record! {
    /// What one content read names. Its receipt repeats it.
    group ContentRequest {
        surface: ContentSurface = "surface",
        actor: Actor = "actor",
        agent_ref: AgentRef = "agentRef",
        session_ref: SessionRef = "sessionRef",
        runtime: RuntimeId = "runtime",
        cwd: AbsoluteCwd = "cwd",
        policy_revision: PolicyRevision = "policyRevision",
        target: ContentTarget = "target",
        mime_type: MimeType = "mimeType",
        decode_as: DecodeAs = "decodeAs",
    }
}

record! {
    /// server -> installation: read one content.
    strict ContentReadRequest {
        request_id: Uuid = "requestId",
        content: ContentRequest = ..,
        policy: ContentReadPolicy = "policy",
    }
}

open! {
    /// Why a device refused a content read.
    DenialReason {
        InvalidRequest = "invalid-request",
        PolicyDisabled = "policy-disabled",
        CapabilityMissing = "capability-missing",
        PolicyRevisionMismatch = "policy-revision-mismatch",
        AbsoluteTarget = "absolute-target",
        NonRelativeTarget = "non-relative-target",
        DotSegment = "dot-segment",
        SensitiveName = "sensitive-name",
        RootNotAllowlisted = "root-not-allowlisted",
        RootInvalid = "root-invalid",
        PathEscape = "path-escape",
        TargetMissing = "target-missing",
        Symlink = "symlink",
        NotRegularFile = "not-regular-file",
        ByteLimit = "byte-limit",
        MimeNotAllowlisted = "mime-not-allowlisted",
        TextNotAllowlisted = "text-not-allowlisted",
        TextDecodeFailed = "text-decode-failed",
        IdentityMismatch = "identity-mismatch",
    }
}

/// The decision of a content read and what it carries.
#[derive(Clone, Debug, PartialEq)]
pub enum ContentDecision {
    Allowed {
        byte_count: Count,
        content_hash: ContentHash,
        blob_ref: BlobRef,
    },
    Denied {
        reason: DenialReason,
    },
}

impl Fields for ContentDecision {
    fn take(object: &mut Object) -> Result<Self> {
        let decision: String = member(object, "decision")?;
        match decision.as_str() {
            "allowed" => Ok(Self::Allowed {
                byte_count: member(object, "byteCount")?,
                content_hash: member(object, "contentHash")?,
                blob_ref: member(object, "blobRef")?,
            }),
            "denied" => {
                // A refused read carried nothing.
                let _: Int<0, 0> = member(object, "byteCount")?;
                Ok(Self::Denied {
                    reason: member(object, "reason")?,
                })
            }
            _ => Err(PayloadError::from(Rule::Vocabulary).at("decision")),
        }
    }

    fn put(&self, object: &mut Object) {
        let text = |text: &str| Json::String(text.to_owned());
        match self {
            Self::Allowed {
                byte_count,
                content_hash,
                blob_ref,
            } => {
                object.put("decision", text("allowed"));
                put_member(object, "byteCount", byte_count);
                put_member(object, "contentHash", content_hash);
                put_member(object, "blobRef", blob_ref);
            }
            Self::Denied { reason } => {
                object.put("decision", text("denied"));
                object.put("byteCount", Json::Number(super::json::Number::integer(0)));
                put_member(object, "reason", reason);
            }
        }
    }
}

record! {
    /// installation -> server: the audit fact of one content read. It has no content.
    strict ContentReceipt {
        request_id: Uuid = "requestId",
        /// Names the reliable delivery of this receipt.
        event_id: Uuid = "eventId",
        cursor: Positive = "cursor",
        content: ContentRequest = ..,
        decision: ContentDecision = ..,
    }
}

impl Check for ContentReceipt {
    fn check(&self) -> Result<(), PayloadError> {
        let ContentDecision::Allowed {
            byte_count,
            content_hash,
            blob_ref,
        } = &self.decision
        else {
            return Ok(());
        };
        let blob = |field, relation| Err(error(field, relation).at("blobRef"));
        if blob_ref.size != *byte_count {
            return blob("size", "must equal `byteCount`");
        }
        if blob_ref.content_hash != *content_hash {
            return blob("contentHash", "must equal `contentHash`");
        }
        if blob_ref.content_type != self.content.mime_type.as_str() {
            return blob("contentType", "must equal `mimeType`");
        }
        Ok(())
    }
}

record! {
    /// server -> installation: the projection of one Agent home.
    strict HomeProjectionPush {
        request_id: Uuid = "requestId",
        agent_ref: HomeAgentRef = "agentRef",
        /// Orders two projections of one profile revision. Absent means 0.
        host_revision: Option<Count> = "hostRevision",
        projection_hash: ContentHash = "projectionHash",
        projection: OpaqueJson<65_536> = "projection",
    }
}
