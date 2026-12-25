//! Coordinator-side input preparation requests, device completion receipts, and status readback
//! (`ADR-0015` Part 5).
//!
//! Each record is keyed by `(installation, agent_ref, request_id)` inside `extension_rows`,
//! delivered over `GET /byok/events` via `Mail::Row` while pending, and finalized first-write-wins
//! on `PUT /byok/input-preparations/{requestId}/completion`.

use super::Runs;
use crate::http::secret::uuid_of;
use byok_kernel::{InstallationId, TenantId};
use byok_store::runs::{Place, RowChange, RunStore, tell, write_rows};
use byok_store::{StoreError, Versioned};
use byok_wire::v9::common::{AgentRef, NonEmpty, Timestamp, Uuid};
use byok_wire::v9::http::{
    Body as _, InputPreparationCompletionRequest, InputPreparationReadback,
    InputPreparationReadbackState,
};
use byok_wire::v9::input_preparation::InputPreparation;
use byok_wire::v9::{MessageType, Payload, date_time};
use serde::{Deserialize, Serialize};

pub(crate) const AREA: &str = "input-preparations";
const BY_DEVICE: &str = "device";
const MAX_CONFLICTS: usize = 16;

/// Stored preparation request and optional first-write-wins device completion.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Record {
    installation: InstallationId,
    request_id: String,
    request: String,
    asked_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    completion: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    completed_at: Option<u64>,
    #[serde(default)]
    forgotten: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum PreparationHostError {
    #[error("the program on the device does not support input preparation")]
    Unable,
    #[error("a different input preparation request already exists for this key")]
    RequestConflict,
    #[error(transparent)]
    Store(#[from] StoreError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreparationNotTaken {
    NotFound,
    ReceiptMismatch,
    CompletionConflict,
}

impl Record {
    pub(crate) fn request_id(&self) -> &str {
        &self.request_id
    }

    pub(crate) fn asked_at(&self) -> u64 {
        self.asked_at
    }

    /// Returns the wire push only while the request is still pending and not forgotten.
    pub(crate) fn request_payload(&self) -> Result<Option<InputPreparation>, StoreError> {
        if self.forgotten || self.completion.is_some() {
            return Ok(None);
        }
        decode_request(&self.request).map(Some)
    }

    fn row(&self, key: String, expected: Option<u64>) -> Result<RowChange, StoreError> {
        Ok(RowChange {
            area: AREA.into(),
            key,
            expected,
            body: serde_json::to_string(self).map_err(backend)?,
            places: if self.forgotten {
                Vec::new()
            } else {
                vec![Place {
                    index: BY_DEVICE.into(),
                    group: self.installation.to_string(),
                    at: 0,
                }]
            },
            ..RowChange::default()
        })
    }
}

pub(crate) fn record_key(
    installation: &InstallationId,
    agent_ref: &AgentRef,
    request_id: &Uuid,
) -> String {
    uuid_of(&[
        "byok-input-preparation-v1",
        installation.as_str(),
        agent_ref.agent_id.as_str(),
        agent_ref.profile_revision.as_str(),
        request_id.as_str(),
    ])
}

fn backend(error: impl std::error::Error + Send + Sync + 'static) -> StoreError {
    StoreError::Backend(error.into())
}

fn decode_request(text: &str) -> Result<InputPreparation, StoreError> {
    let payload = Payload::decode(MessageType::AgentInputPreparation, text).map_err(backend)?;
    if let Payload::AgentInputPreparation(request) = payload {
        Ok(*request)
    } else {
        Err(StoreError::Backend(
            "stored preparation payload has unexpected message type".into(),
        ))
    }
}

fn readback(tenant: &TenantId, record: &Record) -> Result<InputPreparationReadback, StoreError> {
    let request = decode_request(&record.request)?;
    let state = match (&record.completion, record.completed_at) {
        (None, _) => InputPreparationReadbackState::Pending,
        (Some(text), completed_at) => {
            let completion = InputPreparationCompletionRequest::decode(text).map_err(backend)?;
            let timestamp = Timestamp::new(date_time(completed_at.unwrap_or(record.asked_at)))
                .map_err(backend)?;
            match completion {
                InputPreparationCompletionRequest::Prepared { receipt, .. } => {
                    InputPreparationReadbackState::Prepared {
                        receipt,
                        completed_at: timestamp,
                    }
                }
                InputPreparationCompletionRequest::Rejected { reason, .. } => {
                    InputPreparationReadbackState::Rejected {
                        reason,
                        completed_at: timestamp,
                    }
                }
            }
        }
    };
    Ok(InputPreparationReadback {
        tenant_id: NonEmpty::new(tenant.as_str()).map_err(backend)?,
        device_id: NonEmpty::new(record.installation.as_str()).map_err(backend)?,
        request_id: request.request_id,
        agent_ref: request.agent_ref,
        profile_id: request.profile_id,
        policy_revision: request.policy_revision,
        state,
    })
}

async fn load(
    store: &dyn RunStore,
    tenant: &TenantId,
    key: &str,
) -> Result<Option<Versioned<Record>>, StoreError> {
    let Some(row) = store.load_row(tenant, AREA, key).await? else {
        return Ok(None);
    };
    Ok(Some(Versioned {
        revision: row.revision,
        value: serde_json::from_str(&row.value).map_err(backend)?,
    }))
}

impl Runs {
    pub(crate) async fn load_preparation(
        &self,
        tenant: &TenantId,
        key: &str,
    ) -> Result<Option<Versioned<Record>>, StoreError> {
        load(&*self.store, tenant, key).await
    }

    /// Persists and queues one `agent.input.preparation` push for an installation.
    ///
    /// Replaying an identical request returns the stored readback without re-queueing.
    pub async fn prepare_input(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        request: &InputPreparation,
        now: u64,
    ) -> Result<InputPreparationReadback, PreparationHostError> {
        let greeting = self.greeting(tenant, installation).await?;
        if greeting.is_some_and(|greeting| !greeting.value.takes_preparations) {
            return Err(PreparationHostError::Unable);
        }
        let encoded = Payload::from(request.clone()).encode();
        let key = record_key(installation, &request.agent_ref, &request.request_id);
        for _ in 0..MAX_CONFLICTS {
            if let Some(existing) = load(&*self.store, tenant, &key).await? {
                if existing.value.forgotten || existing.value.request != encoded {
                    return Err(PreparationHostError::RequestConflict);
                }
                return Ok(readback(tenant, &existing.value)?);
            }
            let record = Record {
                installation: installation.clone(),
                request_id: request.request_id.as_str().to_owned(),
                request: encoded.clone(),
                asked_at: now,
                completion: None,
                completed_at: None,
                forgotten: false,
            };
            let row = record.row(key.clone(), None)?;
            match tell(
                &*self.store,
                tenant,
                installation,
                row,
                request.request_id.as_str().to_owned(),
            )
            .await
            {
                Ok(()) => return Ok(readback(tenant, &record)?),
                Err(StoreError::Conflict) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Records the first completion reported by a device for one preparation request.
    pub async fn take_preparation(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        said: &InputPreparationCompletionRequest,
        now: u64,
    ) -> Result<Result<InputPreparationReadback, PreparationNotTaken>, StoreError> {
        let (request_id, agent_ref, profile_id, policy_revision) = match said {
            InputPreparationCompletionRequest::Prepared {
                request_id,
                agent_ref,
                profile_id,
                policy_revision,
                ..
            }
            | InputPreparationCompletionRequest::Rejected {
                request_id,
                agent_ref,
                profile_id,
                policy_revision,
                ..
            } => (request_id, agent_ref, profile_id, policy_revision),
        };
        let key = record_key(installation, agent_ref, request_id);
        let encoded = said.encode();
        for _ in 0..MAX_CONFLICTS {
            let Some(row) = load(&*self.store, tenant, &key).await? else {
                return Ok(Err(PreparationNotTaken::NotFound));
            };
            if row.value.forgotten || row.value.installation != *installation {
                return Ok(Err(PreparationNotTaken::NotFound));
            }
            let request = decode_request(&row.value.request)?;
            if request.request_id != *request_id
                || request.agent_ref != *agent_ref
                || request.profile_id != *profile_id
                || request.policy_revision != *policy_revision
            {
                return Ok(Err(PreparationNotTaken::ReceiptMismatch));
            }
            if let Some(stored) = &row.value.completion {
                let previous =
                    InputPreparationCompletionRequest::decode(stored).map_err(backend)?;
                return if previous == *said {
                    Ok(Ok(readback(tenant, &row.value)?))
                } else {
                    Ok(Err(PreparationNotTaken::CompletionConflict))
                };
            }
            let mut next = row.value;
            next.completion = Some(encoded.clone());
            next.completed_at = Some(now);
            let output = readback(tenant, &next)?;
            let mut rows = vec![next.row(key.clone(), Some(row.revision))?];
            let extra = self
                .follower
                .preparation(&*self.store, tenant, installation, &output, now)
                .await?;
            rows.extend(extra);
            match write_rows(&*self.store, tenant, Vec::new(), rows).await {
                Ok(()) => return Ok(Ok(output)),
                Err(StoreError::Conflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(StoreError::Conflict)
    }

    /// Reads the current pending or terminal status of one preparation request.
    pub async fn preparation_status(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        request_id: &Uuid,
        agent_ref: &AgentRef,
    ) -> Result<Option<InputPreparationReadback>, StoreError> {
        let key = record_key(installation, agent_ref, request_id);
        let Some(row) = load(&*self.store, tenant, &key).await? else {
            return Ok(None);
        };
        if row.value.forgotten || row.value.installation != *installation {
            return Ok(None);
        }
        Ok(Some(readback(tenant, &row.value)?))
    }

    /// Clears stored input preparation records for a revoked installation.
    pub(crate) async fn forget_preparations(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<(), StoreError> {
        loop {
            let store = &*self.store;
            let device = installation.as_str();
            let page = store.places(tenant, AREA, BY_DEVICE, device, None, 1);
            let Some((_, key)) = page.await?.pop() else {
                return Ok(());
            };
            let Some(mut row) = load(store, tenant, &key).await? else {
                return Ok(());
            };
            row.value.request.clear();
            row.value.completion = None;
            row.value.completed_at = None;
            row.value.forgotten = true;
            let change = row.value.row(key, Some(row.revision))?;
            match write_rows(store, tenant, Vec::new(), vec![change]).await {
                Ok(()) | Err(StoreError::Conflict) => {}
                Err(error) => return Err(error),
            }
        }
    }
}
