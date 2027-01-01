//! Which fields of a message a sealed task moves into the ciphertext, `SEALED_SPLIT_TABLE` of the
//! TypeScript SDK. The rules of the fields that stay are those of the message types.

use super::common::{InputImages, NonEmpty};
use super::json::{Json, Object};
use super::lifecycle::SealedSteer;
use super::offer::{Instruction, Offer, PlainOffer, SealedOffer};
use super::schema::{Checked, Result, Wire, member, refuse_unknown};
use super::sealed::{SealedCategory, SealedFields};
use super::{MessageType, Payload};
use crate::sealed::{IdentityValue, OpenError, Opened};

/// A message of an installation, as a task that seals its output may send it.
#[derive(Clone, Debug, PartialEq)]
pub enum Output {
    /// Nothing in it is content: the message has no such field, only a closed code is in it, or it is
    /// already sealed.
    Plain(Payload),
    /// The content goes out sealed, or not at all.
    Split(Split),
}

/// A message without its content.
#[derive(Clone, Debug, PartialEq)]
pub struct Split {
    message_type: MessageType,
    /// What to seal.
    pub content: Object,
    /// The field that names this one write beside the task, for the binding.
    pub identity: Option<(&'static str, IdentityValue)>,
    rest: Object,
}

struct Rules {
    moved: &'static [&'static str],
    identity: Option<&'static str>,
    /// What the reason may say in plain. `None`: the type has no plain form.
    codes: Option<&'static [&'static str]>,
}

/// `None` for a type that such a task must not send at all.
fn rules(message_type: MessageType) -> Option<Rules> {
    let (moved, identity, codes): (&[_], _, Option<&[_]>) = match message_type {
        MessageType::TaskComplete => (&["summary", "finalMessage", "document"], None, None),
        MessageType::TaskFail => (
            &["reason"],
            None,
            Some(&["daemon_interrupted", "sealed_key_unavailable"]),
        ),
        MessageType::TaskDecline => (
            &["reason"],
            None,
            Some(&[
                "sealed_key_unavailable",
                "sealed_open_failed",
                "sealed_content_mac_mismatch",
                "sealing_policy_mismatch",
                "native_sessions_unsupported",
            ]),
        ),
        MessageType::TaskCancelled => (&["reason"], None, Some(&[])),
        MessageType::TaskProgress => (&["events"], Some("seq"), None),
        MessageType::TaskAwaitApproval => (&["summary"], Some("approvalId"), None),
        MessageType::ConnHello
        | MessageType::TaskOffer
        | MessageType::AgentEgressAck
        | MessageType::AgentMessageDisposition
        | MessageType::AgentContentRead
        | MessageType::AgentHomeProjection
        | MessageType::AgentInputPreparation
        | MessageType::ProviderProvisioningAvailable
        | MessageType::AgentMemoryIntentAvailable
        | MessageType::TaskApprove
        | MessageType::TaskReject
        | MessageType::TaskCancel
        | MessageType::TaskSteer
        | MessageType::E2eeKeyPackageAvailable
        | MessageType::TaskClaim
        | MessageType::TaskStarted
        | MessageType::TaskArtifact
        | MessageType::TaskApprovalResolved
        | MessageType::TaskSteerRefused
        | MessageType::AgentEgressReliable
        | MessageType::AgentMessageDraft
        | MessageType::AgentMessagePublish
        | MessageType::AgentContentReceipt => return None,
    };
    Some(Rules {
        moved,
        identity,
        codes,
    })
}

impl Payload {
    /// How a task that seals its output sends this message. `None` when it must not: an artifact,
    /// because this version gives it no id to bind, and every message with content that has no sealed
    /// form for a task output.
    ///
    /// It is for a task that seals no `memory-projection`: that category would also move the evidence of
    /// the memory, which stays in plain here. A device has to decline such an offer.
    pub fn into_output(self) -> Option<Output> {
        let message_type = self.message_type();
        if matches!(
            message_type,
            MessageType::TaskClaim
                | MessageType::TaskStarted
                | MessageType::TaskApprovalResolved
                | MessageType::TaskSteerRefused
        ) {
            return Some(Output::Plain(self));
        }
        let rules = rules(message_type)?;
        let Json::Object(mut rest) = self.to_json() else {
            return None;
        };
        if rest.get("sealed").is_some() || is_closed(&rules, message_type, &rest) {
            return Some(Output::Plain(self));
        }
        let identity = match rules.identity {
            Some(field) => Some((field, identity(rest.get(field)?)?)),
            None => None,
        };
        let mut content = Object::default();
        for field in rules.moved {
            if let Some(value) = rest.take(field) {
                content.put(field, value);
            }
        }
        Some(Output::Split(Split {
            message_type,
            content,
            identity,
            rest,
        }))
    }
}

/// `isSealedTaskPlainOutput` of TypeScript. A prepared observation has no place in a sealed task.
fn is_closed(rules: &Rules, message_type: MessageType, payload: &Object) -> bool {
    let Some(codes) = rules.codes else {
        return false;
    };
    let reason = match payload.get("reason") {
        None => return payload.get("preparedObservation").is_none(),
        Some(Json::String(reason)) => reason,
        Some(_) => return false,
    };
    let names_code = message_type != MessageType::TaskDecline
        || payload.get("code") == Some(&Json::String(reason.clone()));
    codes.contains(&reason.as_str()) && names_code && payload.get("preparedObservation").is_none()
}

fn identity(value: &Json) -> Option<IdentityValue> {
    match value {
        Json::String(text) => NonEmpty::new(text.as_str()).ok().map(IdentityValue::Text),
        // The payload was read, so the number is a safe integer.
        Json::Number(number) if number.get() >= 0.0 => {
            Some(IdentityValue::Number(number.get() as u64))
        }
        Json::Number(_) | Json::Null | Json::Bool(_) | Json::Array(_) | Json::Object(_) => None,
    }
}

impl Split {
    pub fn message_type(&self) -> MessageType {
        self.message_type
    }

    /// The message with its sealed content. It fails for a message with a field that a sealed task
    /// does not have, such as a reference to a plain blob.
    pub fn finish(self, sealed: &SealedFields) -> Result<Payload> {
        let mut payload = self.rest;
        payload.put("sealed", sealed.write());
        Payload::from_json(self.message_type, Json::Object(payload))
    }
}

/// The text and the images of an opened steer. TypeScript puts no limit on the text of a sealed one,
/// so it is not a `PlainSteer`.
#[derive(Clone, Debug, PartialEq)]
pub struct OpenedSteer {
    pub text: String,
    pub images: Option<InputImages>,
}

impl SealedSteer {
    pub fn plain(opened: &Opened<'_>) -> Result<OpenedSteer, OpenError> {
        read(opened, |fields| {
            Ok(OpenedSteer {
                text: member(fields, "text")?,
                images: member(fields, "images")?,
            })
        })
    }
}

impl SealedOffer {
    /// The offer that the client wrote. `opened` is there exactly when the task seals its input.
    pub fn plain(&self, opened: Option<&Opened<'_>>) -> Result<Offer, OpenError> {
        if self.sealing.categories.contains(SealedCategory::TaskInput) != opened.is_some() {
            return Err(OpenError::OpenFailed);
        }
        let mut offer = PlainOffer {
            instruction: self.instruction.clone(),
            coordinator: None,
            terms: self.terms.clone(),
        };
        if let Some(opened) = opened {
            (offer.instruction, offer.terms.images) = read(opened, |fields| {
                Ok((member(fields, "instruction")?, member(fields, "images")?))
            })?;
            // Nothing seals the bytes of a blob, so a sealed instruction is a text.
            if matches!(offer.instruction, Some(Instruction::Blob(_))) {
                return Err(OpenError::PolicyMismatch);
            }
        }
        let offer = Checked::new(offer).map_err(|_| OpenError::OpenFailed)?;
        Ok(Offer::Plain(offer))
    }
}

/// Reads the fields of an opened content, which has no others.
fn read<T>(
    opened: &Opened<'_>,
    fields: impl FnOnce(&mut Object) -> Result<T>,
) -> Result<T, OpenError> {
    let Ok(Json::Object(mut object)) = Json::parse(opened.as_json()) else {
        return Err(OpenError::OpenFailed);
    };
    fields(&mut object)
        .and_then(|value| refuse_unknown(&object).map(|()| value))
        .map_err(|_| OpenError::OpenFailed)
}
