//! One durable Agent message per attempt. The reservation pins the exact payload
//! before calling a product. The final CAS writes the decision and its delivery together.

use super::Runs;
use crate::http::secret;
use async_trait::async_trait;
use byok_kernel::attempt::Attempt;
use byok_kernel::{AttemptId, InstallationId, RunId, TenantId};
use byok_store::runs::{AGENT_MESSAGES, RowChange, tell, write_rows};
use byok_store::{Applied, StoreError};
use byok_wire::v10::agent::{
    Disposition, MessageDigest, MessageDisposition, MessagePublish, PlainMessage, ReasonCode,
};
use byok_wire::v10::common::{AgentRef, Uuid};
use byok_wire::v10::offer::{Offer, SessionSelection};
use byok_wire::v10::{Checked, MessageType, Payload};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const MAX_CONFLICTS: usize = 32;

/// Authenticated binding plus untrusted device content. Only the run, never
/// the sender's body, identifies the product destination.
pub struct AgentMessageInput<'a> {
    pub tenant: &'a TenantId,
    pub installation: &'a InstallationId,
    pub run: &'a RunId,
    pub attempt: &'a AttemptId,
    pub payload: &'a PlainMessage,
}

impl std::fmt::Debug for AgentMessageInput<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentMessageInput")
            .field("attempt", self.attempt)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct AgentMessageDecision {
    pub outcome: Disposition,
    pub reason_code: Option<ReasonCode>,
}

/// The product durably deduplicates by tenant, attempt and message id. Concurrent
/// delivery and retry after an uncertain product commit can call it again.
/// Return an error to keep the reservation pending, not a guessed disposition.
#[async_trait]
pub trait AgentMessageConsumer: Send + Sync {
    async fn consume(
        &self,
        input: AgentMessageInput<'_>,
    ) -> Result<AgentMessageDecision, StoreError>;
}

/// Transmission evidence, not a product-authored reply. A pending reservation
/// has no disposition. The body disappears when the run is forgotten.
#[derive(Clone, PartialEq)]
pub struct TaskAgentMessage {
    pub payload: Checked<PlainMessage>,
    pub disposition: Option<MessageDisposition>,
}

impl std::fmt::Debug for TaskAgentMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskAgentMessage")
            .field("outcome", &self.disposition.as_ref().map(|d| d.outcome))
            .finish_non_exhaustive()
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum NotPublished {
    #[error("not bound to this installation and offer")]
    NotPermitted,
    #[error("a different message was reserved or the attempt closed")]
    Conflict,
    #[error("invalid message digest")]
    Invalid,
    #[error("message exceeds the offered limit")]
    TooLarge,
    #[error(transparent)]
    Store(#[from] StoreError),
}

#[derive(Serialize, Deserialize)]
struct Record {
    payload: String,
    decision: Option<String>,
    at: u64,
}

fn corrupt() -> StoreError {
    StoreError::Backend("invalid stored agent message".into())
}

fn row(key: &str, expected: Option<u64>, body: String) -> RowChange {
    RowChange {
        area: AGENT_MESSAGES.into(),
        key: key.into(),
        expected,
        body,
        ..RowChange::default()
    }
}

fn validate(offer: &Offer, payload: &PlainMessage) -> Result<(), NotPublished> {
    let Offer::Plain(offer) = offer else {
        return Err(NotPublished::NotPermitted);
    };
    let terms = &offer.terms;
    let requirement = terms
        .message_egress
        .as_ref()
        .ok_or(NotPublished::NotPermitted)?;
    let identity = &payload.identity;
    if terms.agent_ref != identity.agent_ref
        || requirement.contract != identity.contract
        || requirement.content_type != payload.content_type
        || matches!(&terms.session, SessionSelection::Resume { session_ref } if session_ref != &identity.session_ref)
    {
        return Err(NotPublished::NotPermitted);
    }
    if payload.byte_count.get() > requirement.max_bytes.get() {
        return Err(NotPublished::TooLarge);
    }
    if secret::content_hash(payload.body.as_str()) != payload.content_hash.as_str() {
        return Err(NotPublished::Invalid);
    }
    Ok(())
}

impl Record {
    fn encode(&self) -> Result<String, StoreError> {
        serde_json::to_string(self).map_err(|_| corrupt())
    }

    fn decode(&self, offer: &Offer) -> Result<TaskAgentMessage, StoreError> {
        let Ok(Payload::AgentMessagePublish(message)) =
            Payload::decode(MessageType::AgentMessagePublish, &self.payload)
        else {
            return Err(corrupt());
        };
        let MessagePublish::Plain(payload) = *message else {
            return Err(corrupt());
        };
        validate(offer, &payload).map_err(|_| corrupt())?;
        let disposition = match &self.decision {
            None => None,
            Some(text) => {
                let Ok(Payload::AgentMessageDisposition(reply)) =
                    Payload::decode(MessageType::AgentMessageDisposition, text)
                else {
                    return Err(corrupt());
                };
                if reply.identity != payload.identity
                    || reply.digest != MessageDigest::Plain(payload.content_hash.clone())
                {
                    return Err(corrupt());
                }
                Some(*reply)
            }
        };
        Ok(TaskAgentMessage {
            payload,
            disposition,
        })
    }
}

impl Runs {
    pub fn with_agent_messages(mut self, consumer: Arc<dyn AgentMessageConsumer>) -> Self {
        self.consumer = Some(consumer);
        self
    }

    /// Reads the exact reservation, including its decision when available. Wrong
    /// tenant, installation or agent revision gives no access to its contents.
    pub async fn agent_message(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        attempt: &AttemptId,
        agent: &AgentRef,
    ) -> Result<Option<TaskAgentMessage>, StoreError> {
        let Some(task) = self.store.load(tenant, attempt).await? else {
            return Ok(None);
        };
        if task.value.installation() != installation {
            return Ok(None);
        }
        let Some(offer) = self.offer(tenant, attempt).await? else {
            return Ok(None);
        };
        if &offer.terms().agent_ref != agent {
            return Ok(None);
        }
        Ok(self
            .message_record(tenant, attempt, &offer)
            .await?
            .map(|(message, _)| message))
    }

    async fn message_record(
        &self,
        tenant: &TenantId,
        attempt: &AttemptId,
        offer: &Offer,
    ) -> Result<Option<(TaskAgentMessage, u64)>, StoreError> {
        let Some(stored) = self
            .store
            .load_row(tenant, AGENT_MESSAGES, attempt.as_str())
            .await?
        else {
            return Ok(None);
        };
        if stored.value.is_empty() {
            return Ok(None);
        }
        let record: Record = serde_json::from_str(&stored.value).map_err(|_| corrupt())?;
        Ok(Some((record.decode(offer)?, record.at)))
    }

    pub(crate) async fn message_delivery(
        &self,
        tenant: &TenantId,
        by: &InstallationId,
        attempt: &AttemptId,
        version: &str,
    ) -> Result<Option<(MessageDisposition, u64)>, StoreError> {
        let Some(task) = self.store.load(tenant, attempt).await? else {
            return Ok(None);
        };
        if task.value.installation() != by {
            return Ok(None);
        }
        let Some(offer) = self.offer(tenant, attempt).await? else {
            return Ok(None);
        };
        let Some((message, at)) = self.message_record(tenant, attempt, &offer).await? else {
            return Ok(None);
        };
        Ok(message
            .disposition
            .filter(|d| d.receipt_id.as_str() == version)
            .map(|d| (d, at)))
    }

    pub(crate) async fn accepts_completion(
        &self,
        tenant: &TenantId,
        attempt: &AttemptId,
        offer: &Offer,
        said: Option<&Payload>,
    ) -> Result<bool, StoreError> {
        if offer.terms().message_egress.is_none() {
            return Ok(true);
        }
        let Some(Payload::TaskComplete(complete)) = said else {
            return Ok(false);
        };
        let byok_wire::v10::terminal::Complete::Plain(complete) = &**complete else {
            return Ok(false);
        };
        let Some((message, _)) = self.message_record(tenant, attempt, offer).await? else {
            return Ok(false);
        };
        Ok(message.disposition.is_some_and(|d| {
            d.outcome == Disposition::Accepted
                && complete.session_ref == d.identity.session_ref.as_str()
        }))
    }

    /// A racing cancellation or settlement must win against a first reservation
    /// based on a stale claim. Existing reservations keep their exact retry path.
    pub(super) async fn close_messages(
        &self,
        tenant: &TenantId,
        attempt: &Attempt,
    ) -> Result<Option<RowChange>, StoreError> {
        if attempt.admits_calls(attempt.installation()).is_ok() {
            return Ok(None);
        }
        let Some(offer) = self.offer(tenant, attempt.id()).await? else {
            return Ok(None);
        };
        if offer.terms().message_egress.is_none() {
            return Ok(None);
        }
        let key = attempt.id().as_str();
        Ok(self
            .store
            .load_row(tenant, AGENT_MESSAGES, key)
            .await?
            .is_none()
            .then(|| row(key, None, String::new())))
    }

    pub(crate) async fn publish(
        &self,
        tenant: &TenantId,
        attempt: &Attempt,
        payload: &Checked<PlainMessage>,
        now: u64,
    ) -> Result<Applied, NotPublished> {
        let by = attempt.installation();
        let run = attempt.run().ok_or(NotPublished::NotPermitted)?;
        let offer = self
            .offer(tenant, attempt.id())
            .await?
            .ok_or(NotPublished::NotPermitted)?;
        validate(&offer, payload)?;
        if !self
            .greeting(tenant, by)
            .await?
            .is_some_and(|g| g.value.messages)
        {
            return Err(NotPublished::NotPermitted);
        }
        let key = attempt.id().as_str();
        let text = Payload::from(MessagePublish::Plain(payload.clone())).encode();
        let mut record = Record {
            payload: text,
            decision: None,
            at: now,
        };
        for _ in 0..MAX_CONFLICTS {
            let current = self.store.load_row(tenant, AGENT_MESSAGES, key).await?;
            let revision = if let Some(current) = current {
                if current.value.is_empty() {
                    return Err(NotPublished::Conflict);
                }
                let saved: Record = serde_json::from_str(&current.value).map_err(|_| corrupt())?;
                if saved.payload != record.payload {
                    return Err(NotPublished::Conflict);
                }
                if saved.decode(&offer)?.disposition.is_some() {
                    return Ok(Applied::Replayed);
                }
                current.revision
            } else {
                attempt
                    .admits_calls(by)
                    .map_err(|_| NotPublished::NotPermitted)?;
                let pending = row(key, None, record.encode()?);
                match write_rows(self.store(), tenant, vec![], vec![pending]).await {
                    Err(StoreError::Conflict) => continue,
                    Err(error) => return Err(error.into()),
                    Ok(()) => 1,
                }
            };
            let consumer = self
                .consumer
                .as_ref()
                .ok_or_else(|| StoreError::Backend("agent message consumer unavailable".into()))?;
            let decision = consumer
                .consume(AgentMessageInput {
                    tenant,
                    installation: by,
                    run,
                    attempt: attempt.id(),
                    payload,
                })
                .await?;
            let receipt = secret::uuid_of(&[
                "agent-message-disposition",
                tenant.as_str(),
                by.as_str(),
                key,
                payload.identity.message_id.as_str(),
            ]);
            let disposition = MessageDisposition {
                identity: payload.identity.clone(),
                receipt_id: Uuid::new(&receipt).map_err(|_| corrupt())?,
                digest: MessageDigest::Plain(payload.content_hash.clone()),
                reason_code: decision.reason_code,
                outcome: decision.outcome,
            };
            record.decision = Some(Payload::from(disposition).encode());
            let change = row(key, Some(revision), record.encode()?);
            match tell(self.store(), tenant, by, change, receipt).await {
                Err(StoreError::Conflict) => continue,
                Err(error) => return Err(error.into()),
                Ok(()) => return Ok(Applied::Committed),
            }
        }
        Err(StoreError::Conflict.into())
    }
}
