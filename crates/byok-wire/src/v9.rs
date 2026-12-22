//! Wire v9: the envelope frame.
//!
//! The frame owns the version, the identity and timestamp formats, and which message carries
//! `task_id` and `seq`. The payload stays as received bytes until the payload types land (M1).

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

pub const VERSION: u64 = 9;

/// The v9 schema bounds every sequence number by this, because a TypeScript peer cannot hold more.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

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

#[derive(Deserialize)]
struct Frame {
    v: u64,
    id: String,
    ts: String,
    #[serde(rename = "type")]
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
        let Version { v } = serde_json::from_str(text)?;
        if v != VERSION {
            return Err(DecodeError::Version(v));
        }

        let frame: Frame = serde_json::from_str(text)?;
        let name = frame.message_type.as_str();
        if !is_uuid(&frame.id) {
            return Err(DecodeError::Id);
        }
        if !is_date_time(&frame.ts) {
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
            .filter(|seq| seq.unsigned_abs() > MAX_SAFE_INTEGER)
        {
            return Err(DecodeError::SeqRange(seq));
        }
        Ok(Self {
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
}

/// RFC 9562 versions 1 to 8 with the standard variant, or the nil and max values.
fn is_uuid(text: &str) -> bool {
    let bytes = text.as_bytes();
    let shaped = bytes.len() == 36
        && bytes.iter().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => *byte == b'-',
            _ => byte.is_ascii_hexdigit(),
        });
    shaped
        && ((matches!(bytes[14], b'1'..=b'8')
            && matches!(bytes[19], b'8' | b'9' | b'a' | b'b' | b'A' | b'B'))
            || text == "00000000-0000-0000-0000-000000000000"
            || text == "ffffffff-ffff-ffff-ffff-ffffffffffff")
}

/// `YYYY-MM-DDTHH:MM[:SS[.fraction]]` followed by `Z` or `±HH:MM`, with a date that exists.
fn is_date_time(text: &str) -> bool {
    fn number(text: &str, digits: usize) -> Option<u32> {
        (text.len() == digits && text.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| text.parse().ok())
            .flatten()
    }
    fn hour_minute(text: &str) -> bool {
        text.split_once(':').is_some_and(|(hour, minute)| {
            number(hour, 2).is_some_and(|hour| hour < 24)
                && number(minute, 2).is_some_and(|minute| minute < 60)
        })
    }
    fn date(text: &str) -> bool {
        let mut parts = text.split('-');
        let (Some(year), Some(month), Some(day), None) = (
            parts.next().and_then(|part| number(part, 4)),
            parts.next().and_then(|part| number(part, 2)),
            parts.next().and_then(|part| number(part, 2)),
            parts.next(),
        ) else {
            return false;
        };
        let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        let days = match month {
            2 => 28 + u32::from(leap),
            4 | 6 | 9 | 11 => 30,
            1..=12 => 31,
            _ => return false,
        };
        (1..=days).contains(&day)
    }

    let Some((day, rest)) = text.split_once('T') else {
        return false;
    };
    let time = if let Some(time) = rest.strip_suffix('Z') {
        time
    } else {
        let Some(split) = rest.rfind(['+', '-']) else {
            return false;
        };
        if !hour_minute(&rest[split + 1..]) {
            return false;
        }
        &rest[..split]
    };
    let Some((minutes, seconds)) = time.get(..5).zip(time.get(5..)) else {
        return false;
    };
    let seconds_valid = seconds.is_empty()
        || seconds.strip_prefix(':').is_some_and(|seconds| {
            let (whole, fraction) = seconds.split_once('.').unwrap_or((seconds, "0"));
            number(whole, 2).is_some_and(|second| second < 60)
                && !fraction.is_empty()
                && fraction.bytes().all(|byte| byte.is_ascii_digit())
        });
    date(day) && hour_minute(minutes) && seconds_valid
}
