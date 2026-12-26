//! The `0..=1` head tool approval of one attempt, stored in `extension_rows`.
//!
//! Only `byok_kernel::approval` inspects `attempt.phase()` and decides transitions. This module
//! keeps the serialized `HeadApproval`, bounded replay history, the opaque wire
//! `AwaitApproval` request while waiting, and bounded decided verdicts so `GET /byok/events` can
//! render each `Mail::Row` deterministically even if a later approval replaces the head slot.

use super::{Added, ApprovalEvent, RowOverlay, Runs};
use byok_kernel::approval::{self, Command, Decision, HeadApproval};
use byok_kernel::run::Change;
use byok_kernel::{ApprovalId, AttemptId, IdError, RunId, TenantId};
use byok_store::runs::{RowChange, RowCheck, RunStore, tell_with, write_rows};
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

pub(super) fn next_revision(row: &RowChange) -> Option<u64> {
    match row.expected {
        None => Some(1),
        Some(revision) => revision.checked_add(1),
    }
}

/// Validates and merges rows produced by `Follower::approval` into a pending commit.
///
/// Chained writes whose `expected` matches the uncommitted revision produced by an earlier write
/// to the same `(area, key)` are coalesced into one row change, and redundant checks on that
/// uncommitted revision are dropped so `check_row` (which runs before `put_row`) does not falsely
/// conflict.
pub(super) fn merge_added(
    approval_key: &str,
    checks: &mut Vec<RowCheck>,
    rows: &mut Vec<RowChange>,
    extra: Added,
) -> Result<(), StoreError> {
    if !extra.work.is_empty() {
        return Err(StoreError::Backend(
            "follower approval hook cannot submit runs".into(),
        ));
    }
    if extra
        .rows
        .iter()
        .any(|row| row.area == AREA && row.key == approval_key)
    {
        return Err(StoreError::Backend(
            "follower approval hook cannot write the approval row".into(),
        ));
    }
    for check in extra.checks {
        let covered = rows
            .iter()
            .rev()
            .find(|row| row.area == check.area && row.key == check.key)
            .is_some_and(|row| next_revision(row) == Some(check.revision));
        if !covered {
            checks.push(check);
        }
    }
    for row in extra.rows {
        if let Some(prev) = rows
            .iter_mut()
            .rev()
            .find(|prev| prev.area == row.area && prev.key == row.key)
            && row.expected == next_revision(prev)
        {
            prev.body = row.body;
            prev.places = row.places;
            prev.wake = row.wake;
            continue;
        }
        rows.push(row);
    }
    Ok(())
}

/// Closes the head approval row in the same commit that moves an attempt into `Cancelling` or
/// `Settled`. When no row exists yet, writes a `Closed` tombstone so a concurrent `await_approval`
/// collides on `expected: None` instead of opening a phantom approval on a closed attempt.
pub(super) async fn closing(
    runs: &Runs,
    tenant: &TenantId,
    change: &Change,
    pending_rows: &[RowChange],
    now: u64,
) -> Result<Option<(String, RowChange, Added)>, StoreError> {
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
    let extra = if matches!(record.head, HeadApproval::Idle) {
        Added::default()
    } else {
        let overlay = RowOverlay {
            store: &*runs.store,
            tenant,
            rows: pending_rows,
        };
        runs.follower
            .approval(
                &overlay,
                tenant,
                next_attempt.id(),
                ApprovalEvent::Closed,
                now,
            )
            .await?
    };
    let closed = Record {
        head: next,
        ..Record::default()
    };
    let closed_row = row(key.to_owned(), revision, &closed)?;
    Ok(Some((key.to_owned(), closed_row, extra)))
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
            let extra = self
                .follower
                .approval(
                    &*self.store,
                    tenant,
                    attempt_id,
                    ApprovalEvent::Waiting {
                        approval_id: &approval_id,
                        asked_at: now,
                    },
                    now,
                )
                .await?;
            let mut checks = Vec::new();
            let mut rows = vec![change];
            merge_added(key, &mut checks, &mut rows, extra)?;
            match write_rows(&*self.store, tenant, checks, rows).await {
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
        now: u64,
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
            let extra = self
                .follower
                .approval(
                    &*self.store,
                    tenant,
                    attempt_id,
                    ApprovalEvent::ResolvedLocal {
                        approval_id: &approval_id,
                    },
                    now,
                )
                .await?;
            let mut checks = Vec::new();
            let mut rows = vec![change];
            merge_added(key, &mut checks, &mut rows, extra)?;
            match write_rows(&*self.store, tenant, checks, rows).await {
                Ok(()) => return Ok(Applied::Committed),
                Err(StoreError::Conflict) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Commits the Host's decision for the waiting head approval and atomically enqueues
    /// `Mail::Row` for delivery to the device via `byok_store::runs::tell_with`.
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
            if send_verdict {
                push_verdict(
                    &mut record.verdicts,
                    StoredVerdict {
                        approval_id: version.clone(),
                        verdict: verdict.clone(),
                        decided_at: now,
                    },
                );
            }
            let change = row(key.to_owned(), revision, &record)?;
            let extra = self
                .follower
                .approval(
                    &*self.store,
                    tenant,
                    attempt_id,
                    ApprovalEvent::Decided {
                        approval_id: &approval_id,
                    },
                    now,
                )
                .await?;
            let mut checks = Vec::new();
            let mut extra_rows = Vec::new();
            merge_added(key, &mut checks, &mut extra_rows, extra)?;
            let written = if send_verdict {
                tell_with(
                    &*self.store,
                    tenant,
                    attempt.installation(),
                    change,
                    version,
                    checks,
                    extra_rows,
                )
                .await
            } else {
                let mut rows = vec![change];
                rows.extend(extra_rows);
                write_rows(&*self.store, tenant, checks, rows).await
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
