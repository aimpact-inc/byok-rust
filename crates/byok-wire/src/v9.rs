//! Wire v9.
//!
//! The frame owns the version, the identity and timestamp formats, and which message carries
//! `task_id` and `seq`. An envelope keeps its payload as the received bytes, so it can relay them.
//! [`Envelope::typed`] reads the payload as the type of its message, and [`http`] has the bodies of
//! the HTTP surfaces.
//! `tests/golden/README.md` lists the input that TypeScript accepts and this codec refuses.

pub mod agent;
pub mod common;
pub mod conn;
pub mod event;
mod failure_reason;
mod format;
pub mod http;
pub mod input_preparation;
pub mod json;
pub mod lifecycle;
pub mod notice;
pub mod offer;
mod payload;
mod result_schema;
mod schema;
pub mod sealed;
pub mod terminal;

pub use failure_reason::FailureReason;
pub use payload::Payload;
pub use result_schema::ResultSchema;
pub use schema::{
    Check, Checked, Count, FreeJson, Int, List, Nullable, PayloadError, Positive, Rule,
    SafeInteger, True, UniqueList, UnrecognizedToken,
};

use crate::object;
use format::{Fraction, Zone, is_date_time, is_uuid};
use schema::MAX_SAFE_INTEGER;
use serde::de::IntoDeserializer;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

pub const VERSION: u64 = 9;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    /// Neither inbound nor outbound: `conn.hello` is a capability snapshot of the connection.
    Connection,
    ToInstallation,
    FromInstallation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TaskId {
    Required,
    Optional,
    Forbidden,
}

macro_rules! message_types {
    ($($variant:ident = $name:literal, $direction:ident, $task_id:ident;)+) => {
        /// Every message type of wire v9.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub enum MessageType {
            $(#[serde(rename = $name)] $variant,)+
        }

        impl MessageType {
            pub const ALL: &'static [Self] = &[$(Self::$variant,)+];

            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $name,)+ }
            }

            pub fn direction(self) -> Direction {
                match self { $(Self::$variant => Direction::$direction,)+ }
            }

            fn task_id(self) -> TaskId {
                match self { $(Self::$variant => TaskId::$task_id,)+ }
            }
        }
    };
}

message_types! {
    ConnHello = "conn.hello", Connection, Optional;

    TaskOffer = "task.offer", ToInstallation, Required;
    AgentEgressAck = "agent.egress.ack", ToInstallation, Optional;
    AgentMessageDisposition = "agent.message.disposition", ToInstallation, Required;
    AgentContentRead = "agent.content.read", ToInstallation, Optional;
    AgentHomeProjection = "agent.home.projection", ToInstallation, Forbidden;
    AgentInputPreparation = "agent.input.preparation", ToInstallation, Forbidden;
    ProviderProvisioningAvailable = "provider.provisioning.available", ToInstallation, Forbidden;
    AgentMemoryIntentAvailable = "agent.memory.intent.available", ToInstallation, Forbidden;
    TaskApprove = "task.approve", ToInstallation, Required;
    TaskReject = "task.reject", ToInstallation, Required;
    TaskCancel = "task.cancel", ToInstallation, Required;
    TaskSteer = "task.steer", ToInstallation, Required;
    E2eeKeyPackageAvailable = "e2ee.key_package.available", ToInstallation, Forbidden;

    TaskClaim = "task.claim", FromInstallation, Required;
    TaskStarted = "task.started", FromInstallation, Required;
    TaskDecline = "task.decline", FromInstallation, Required;
    TaskProgress = "task.progress", FromInstallation, Required;
    TaskArtifact = "task.artifact", FromInstallation, Required;
    TaskAwaitApproval = "task.await_approval", FromInstallation, Required;
    TaskComplete = "task.complete", FromInstallation, Required;
    TaskFail = "task.fail", FromInstallation, Required;
    TaskCancelled = "task.cancelled", FromInstallation, Required;
    TaskApprovalResolved = "task.approval_resolved", FromInstallation, Required;
    TaskSteerRefused = "task.steer_refused", FromInstallation, Required;
    AgentEgressReliable = "agent.egress.reliable", FromInstallation, Optional;
    AgentMessageDraft = "agent.message.draft", FromInstallation, Required;
    AgentMessagePublish = "agent.message.publish", FromInstallation, Required;
    AgentContentReceipt = "agent.content.receipt", FromInstallation, Optional;
}

/// A frame that passed every frame rule. Fields that v9 does not define are dropped.
#[derive(Clone, Debug, Serialize)]
pub struct Envelope {
    v: u64,
    id: String,
    ts: String,
    #[serde(rename = "type")]
    message_type: MessageType,
    #[serde(skip_serializing_if = "Option::is_none")]
    task_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    seq: Option<i64>,
    payload: Box<RawValue>,
}

/// The frame fields that a sender chooses. The payload decides the message type.
#[derive(Clone, Debug)]
pub struct Header {
    pub id: String,
    pub ts: String,
    /// Some message types require it and some forbid it.
    pub task_id: Option<String>,
    pub session_ref: Option<String>,
    /// Required from the server.
    pub seq: Option<i64>,
}

#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("the envelope is not valid JSON of the v9 frame: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unsupported protocol version {0}")]
    Version(u64),
    #[error("`id` is not a UUID")]
    Id,
    #[error("`ts` is not an ISO 8601 date-time with an offset")]
    Timestamp,
    #[error("`{0}` requires `task_id`")]
    TaskIdMissing(&'static str),
    #[error("`{0}` must not carry `task_id`")]
    TaskIdForbidden(&'static str),
    #[error("`{0}` requires `seq`")]
    SeqMissing(&'static str),
    #[error("`seq` {0} is outside the safe integers of JavaScript")]
    SeqRange(i64),
}

/// Distinguishes an absent field from `null`, which v9 rejects.
fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// A string only. The derived form also reads `{"task.cancel":null}`.
fn message_type<'de, D>(deserializer: D) -> Result<MessageType, D::Error>
where
    D: serde::Deserializer<'de>,
{
    MessageType::deserialize(String::deserialize(deserializer)?.into_deserializer())
}

#[derive(Deserialize)]
struct Frame {
    v: u64,
    id: String,
    ts: String,
    #[serde(rename = "type", deserialize_with = "message_type")]
    message_type: MessageType,
    #[serde(default, deserialize_with = "present")]
    task_id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    session_ref: Option<String>,
    #[serde(default, deserialize_with = "present")]
    seq: Option<i64>,
    payload: Box<RawValue>,
}

impl Envelope {
    pub fn decode(text: &str) -> Result<Self, DecodeError> {
        // The version is read first, so a newer peer gets a version error and not a shape error.
        #[derive(Deserialize)]
        struct Version {
            v: u64,
        }
        let Version { v } = object::from_str(text)?;
        if v != VERSION {
            return Err(DecodeError::Version(v));
        }

        object::from_str::<Frame>(text)?.check()
    }

    /// Frames a payload. The same rules hold as for a received envelope.
    pub fn new(header: Header, payload: &Payload) -> Result<Self, DecodeError> {
        let Header {
            id,
            ts,
            task_id,
            session_ref,
            seq,
        } = header;
        Frame {
            v: VERSION,
            id,
            ts,
            message_type: payload.message_type(),
            task_id,
            session_ref,
            seq,
            payload: RawValue::from_string(payload.encode())?,
        }
        .check()
    }

    pub fn encode(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn message_type(&self) -> MessageType {
        self.message_type
    }

    pub fn task_id(&self) -> Option<&str> {
        self.task_id.as_deref()
    }

    pub fn seq(&self) -> Option<i64> {
        self.seq
    }

    /// The payload exactly as it was received.
    pub fn payload(&self) -> &str {
        self.payload.get()
    }

    /// The payload as the type of its message.
    pub fn typed(&self) -> Result<Payload, PayloadError> {
        Payload::decode(self.message_type, self.payload())
    }
}

impl Frame {
    fn check(self) -> Result<Envelope, DecodeError> {
        let frame = self;
        let name = frame.message_type.as_str();
        if !is_uuid(&frame.id) {
            return Err(DecodeError::Id);
        }
        if !is_date_time(&frame.ts, Zone::UtcOrOffset, Fraction::Any) {
            return Err(DecodeError::Timestamp);
        }
        match (frame.message_type.task_id(), frame.task_id.as_deref()) {
            (TaskId::Required, None) | (TaskId::Required | TaskId::Optional, Some("")) => {
                return Err(DecodeError::TaskIdMissing(name));
            }
            (TaskId::Forbidden, Some(_)) => return Err(DecodeError::TaskIdForbidden(name)),
            _ => {}
        }
        if frame.message_type.direction() == Direction::ToInstallation && frame.seq.is_none() {
            return Err(DecodeError::SeqMissing(name));
        }
        if let Some(seq) = frame
            .seq
            .filter(|seq| seq.unsigned_abs() > MAX_SAFE_INTEGER.unsigned_abs())
        {
            return Err(DecodeError::SeqRange(seq));
        }
        Ok(Envelope {
            v: frame.v,
            id: frame.id,
            ts: frame.ts,
            message_type: frame.message_type,
            task_id: frame.task_id,
            session_ref: frame.session_ref,
            seq: frame.seq,
            payload: frame.payload,
        })
    }
}
