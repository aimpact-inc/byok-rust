//! The `0..=1` head tool approval of one attempt, stored in `extension_rows`.
//!
//! Only `byok_kernel::approval` inspects `attempt.phase()` and decides transitions. This module
//! keeps the serialized `HeadApproval`, bounded replay history, the opaque wire
//! `AwaitApproval` request while waiting, and bounded decided verdicts so `GET /byok/events` can
//! render each `Mail::Row` deterministically even if a later approval replaces the head slot.

use super::Runs;
use byok_kernel::approval::{self, Command, Decision, HeadApproval};
use byok_kernel::run::Change;
use byok_kernel::{ApprovalId, AttemptId, IdError, RunId, TenantId};
use byok_store::runs::{RowChange, RunStore, tell, write_rows};
use byok_store::{Applied, StoreError, Versioned};
use byok_wire::v9::lifecycle::AwaitApproval;
use byok_wire::v9::{MessageType, Payload};
use serde::{Deserialize, Serialize};

pub use byok_kernel::approval::Verdict as ApprovalVerdict;

pub(crate) const AREA: &str = "approvals";
const MAX_CONFLICTS: usize = 32;
/// Bounds how many decided verdicts stay stored in one attempt row for deterministic event delivery.
const MAX_VERDICTS: usize = 128;

/// The head tool approval that currently awaits a decision from the Host.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingApproval {
    pub attempt: AttemptId,
    pub approval_id: ApprovalId,
    /// Raw wire v9 request. A sealed request stays opaque to the Host.
    pub request: AwaitApproval,
    pub asked_at: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum ApprovalError {
    #[error("the attempt does not exist")]
    NotFound,
    #[error(transparent)]
    InvalidId(#[from] IdError),
    #[error(transparent)]
    Refused(#[from] approval::Refusal),
    #[error(transparent)]
    Store(#[from] StoreError),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredVerdict {
    pub approval_id: String,
    pub verdict: ApprovalVerdict,
    pub decided_at: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Record {
    head: HeadApproval,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    history: Vec<ApprovalId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    asked_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    request: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    verdicts: Vec<StoredVerdict>,
}

fn backend(error: impl std::error::Error + Send + Sync + 'static) -> StoreError {
    StoreError::Backend(error.into())
}

fn row(key: String, expected: Option<u64>, record: &Record) -> Result<RowChange, StoreError> {
    Ok(RowChange {
        area: AREA.into(),
        key,
        expected,
        body: serde_json::to_string(record).map_err(backend)?,
        ..RowChange::default()
    })
}

fn request_id(request: &AwaitApproval) -> &str {
    match request {
        AwaitApproval::Plain(plain) => plain.approval_id.as_str(),
        AwaitApproval::Sealed(sealed) => sealed.approval_id.as_str(),
    }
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

pub(crate) async fn load_verdict(
    store: &dyn RunStore,
    tenant: &TenantId,
    attempt: &str,
    approval_id: &str,
) -> Result<Option<StoredVerdict>, StoreError> {
    let Some(loaded) = load(store, tenant, attempt).await? else {
        return Ok(None);
    };
    if loaded.value.head.is_closed() {
        return Ok(None);
    }
    Ok(loaded
        .value
        .verdicts
        .into_iter()
        .find(|entry| entry.approval_id == approval_id))
}

/// Closes the head approval row in the same commit that moves an attempt into `Cancelling` or
/// `Settled`. When no row exists yet, writes a `Closed` tombstone so a concurrent `await_approval`
/// collides on `expected: None` instead of opening a phantom approval on a closed attempt.
pub(super) async fn closing(
    runs: &Runs,
    tenant: &TenantId,
    change: &Change,
) -> Result<Option<RowChange>, StoreError> {
    let Some(next_attempt) = &change.attempt else {
        return Ok(None);
    };
    if !approval::should_close(next_attempt) {
        return Ok(None);
    }
    let key = next_attempt.id().as_str();
    let loaded = load(&*runs.store, tenant, key).await?;
    let (revision, record) = match loaded {
        Some(loaded) => (Some(loaded.revision), loaded.value),
        None => (None, Record::default()),
    };
    let decision = approval::decide(next_attempt, &record.head, Command::Close).map_err(backend)?;
    let Decision::Commit { next, .. } = decision else {
        return Ok(None);
    };
    let closed = Record {
        head: next,
        ..Record::default()
    };
    row(key.to_owned(), revision, &closed).map(Some)
}

fn push_verdict(verdicts: &mut Vec<StoredVerdict>, entry: StoredVerdict) {
    verdicts.retain(|existing| existing.approval_id != entry.approval_id);
    verdicts.push(entry);
    if verdicts.len() > MAX_VERDICTS {
        let excess = verdicts.len() - MAX_VERDICTS;
        verdicts.drain(..excess);
    }
}

impl Runs {
    /// Returns the waiting head tool approval for `run`, if one is currently pending.
    pub async fn pending_approval(
        &self,
        tenant: &TenantId,
        run: &RunId,
    ) -> Result<Option<PendingApproval>, StoreError> {
        let Some(run) = self.store.load_run(tenant, run).await? else {
            return Ok(None);
        };
        let Some(attempt) = run.attempt() else {
            return Ok(None);
        };
        let Some(loaded) = load(&*self.store, tenant, attempt.as_str()).await? else {
            return Ok(None);
        };
        let record = loaded.value;
        let Some(approval_id) = record.head.waiting_id().cloned() else {
            return Ok(None);
        };
        let raw = record
            .request
            .ok_or_else(|| StoreError::Backend("waiting approval has no stored request".into()))?;
        let asked_at = record
            .asked_at
            .ok_or_else(|| StoreError::Backend("waiting approval has no timestamp".into()))?;
        let request = match Payload::decode(MessageType::TaskAwaitApproval, &raw) {
            Ok(Payload::TaskAwaitApproval(request)) => *request,
            Ok(_) => {
                return Err(StoreError::Backend(
                    "stored approval request has wrong message type".into(),
                ));
            }
            Err(error) => return Err(backend(error)),
        };
        Ok(Some(PendingApproval {
            attempt,
            approval_id,
            request,
            asked_at,
        }))
    }

    /// Records a device's `task.await_approval` request for the head slot.
    pub(crate) async fn await_approval(
        &self,
        tenant: &TenantId,
        attempt_id: &AttemptId,
        request: &AwaitApproval,
        now: u64,
    ) -> Result<Applied, ApprovalError> {
        let approval_id = ApprovalId::new(request_id(request))?;
        let encoded = Payload::from(request.clone()).encode();
        let key = attempt_id.as_str();
        for _ in 0..MAX_CONFLICTS {
            let attempt = self
                .store
                .load(tenant, attempt_id)
                .await?
                .ok_or(ApprovalError::NotFound)?
                .value;
            let loaded = load(&*self.store, tenant, key).await?;
            let (revision, mut record) = match loaded {
                Some(loaded) => (Some(loaded.revision), loaded.value),
                None => (None, Record::default()),
            };
            let command = Command::Await {
                approval_id: approval_id.clone(),
            };
            let decision =
                approval::decide_with_history(&attempt, &record.head, &record.history, command)?;
            let Decision::Commit { next, .. } = decision else {
                return Ok(Applied::Replayed);
            };
            approval::remember_settled(&mut record.history, &record.head, &next);
            record.head = next;
            record.asked_at = Some(now);
            record.request = Some(encoded.clone());
            let change = row(key.to_owned(), revision, &record)?;
            match write_rows(&*self.store, tenant, Vec::new(), vec![change]).await {
                Ok(()) => return Ok(Applied::Committed),
                Err(StoreError::Conflict) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Records a device's `task.approval_resolved` notification for the head slot.
    pub(crate) async fn resolve_approval_local(
        &self,
        tenant: &TenantId,
        attempt_id: &AttemptId,
        approval_id: ApprovalId,
        verdict: ApprovalVerdict,
    ) -> Result<Applied, ApprovalError> {
        let key = attempt_id.as_str();
        for _ in 0..MAX_CONFLICTS {
            let attempt = self
                .store
                .load(tenant, attempt_id)
                .await?
                .ok_or(ApprovalError::NotFound)?
                .value;
            let loaded = load(&*self.store, tenant, key).await?;
            let (revision, mut record) = match loaded {
                Some(loaded) => (Some(loaded.revision), loaded.value),
                None => (None, Record::default()),
            };
            let command = Command::ResolveLocal {
                approval_id: approval_id.clone(),
                verdict: verdict.clone(),
            };
            let decision =
                approval::decide_with_history(&attempt, &record.head, &record.history, command)?;
            let Decision::Commit { next, .. } = decision else {
                return Ok(Applied::Replayed);
            };
            record.head = next;
            record.asked_at = None;
            record.request = None;
            record
                .verdicts
                .retain(|entry| entry.approval_id != approval_id.as_str());
            let change = row(key.to_owned(), revision, &record)?;
            match write_rows(&*self.store, tenant, Vec::new(), vec![change]).await {
                Ok(()) => return Ok(Applied::Committed),
                Err(StoreError::Conflict) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Commits the Host's decision for the waiting head approval and atomically enqueues
    /// `Mail::Row` for delivery to the device via `byok_store::runs::tell`.
    pub async fn decide_approval(
        &self,
        tenant: &TenantId,
        attempt_id: &AttemptId,
        approval_id: &str,
        verdict: ApprovalVerdict,
        now: u64,
    ) -> Result<Applied, ApprovalError> {
        let approval_id = ApprovalId::new(approval_id)?;
        let key = attempt_id.as_str();
        for _ in 0..MAX_CONFLICTS {
            let attempt = self
                .store
                .load(tenant, attempt_id)
                .await?
                .ok_or(ApprovalError::NotFound)?
                .value;
            let loaded = load(&*self.store, tenant, key).await?;
            let (revision, mut record) = match loaded {
                Some(loaded) => (Some(loaded.revision), loaded.value),
                None => (None, Record::default()),
            };
            let command = Command::Decide {
                approval_id: approval_id.clone(),
                verdict: verdict.clone(),
            };
            let decision =
                approval::decide_with_history(&attempt, &record.head, &record.history, command)?;
            let Decision::Commit { next, send_verdict } = decision else {
                return Ok(Applied::Replayed);
            };
            record.head = next;
            record.asked_at = None;
            record.request = None;
            let version = approval_id.as_str().to_owned();
            let written = if send_verdict {
                push_verdict(
                    &mut record.verdicts,
                    StoredVerdict {
                        approval_id: version.clone(),
                        verdict: verdict.clone(),
                        decided_at: now,
                    },
                );
                let change = row(key.to_owned(), revision, &record)?;
                tell(
                    &*self.store,
                    tenant,
                    attempt.installation(),
                    change,
                    version,
                )
                .await
            } else {
                let change = row(key.to_owned(), revision, &record)?;
                write_rows(&*self.store, tenant, Vec::new(), vec![change]).await
            };
            match written {
                Ok(()) => return Ok(Applied::Committed),
                Err(StoreError::Conflict) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }
}
