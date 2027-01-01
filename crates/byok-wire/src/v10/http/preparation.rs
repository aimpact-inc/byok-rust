//! What a device answers to `agent.input.preparation`, and the Host readback of that record.

use super::{Body, parse};
use crate::v10::common::{AgentRef, NonEmpty, OpaqueId, Timestamp, Uuid};
use crate::v10::input_preparation::{PreparationReceipt, PreparationRejectionReason};
use crate::v10::json::Object;
use crate::v10::schema::{
    Checked, Fields, PayloadError, Result, Wire, closed, member, put_member, record, tagged,
};
use crate::v10::sealed::error;

bodies!(InputPreparationCompletionRequest, InputPreparationReadback);

tagged! {
    /// `PUT /byok/input-preparations/:requestId/completion`.
    strict InputPreparationCompletionRequest by "outcome" {
        Prepared = "prepared" {
            request_id: Uuid = "requestId",
            agent_ref: AgentRef = "agentRef",
            profile_id: OpaqueId = "profileId",
            policy_revision: OpaqueId = "policyRevision",
            receipt: Box<Checked<PreparationReceipt>> = "receipt",
        }
        Rejected = "rejected" {
            request_id: Uuid = "requestId",
            agent_ref: AgentRef = "agentRef",
            profile_id: OpaqueId = "profileId",
            policy_revision: OpaqueId = "policyRevision",
            reason: PreparationRejectionReason = "reason",
        }
    }
}

impl InputPreparationCompletionRequest {
    pub fn request_id(&self) -> &Uuid {
        match self {
            Self::Prepared { request_id, .. } | Self::Rejected { request_id, .. } => request_id,
        }
    }

    pub fn path(&self) -> String {
        // A UUID needs no escape.
        let id = self.request_id().as_str();
        format!("/byok/input-preparations/{id}/completion")
    }
}

closed! {
    InputPreparationStatus {
        Pending = "pending",
        Prepared = "prepared",
        Rejected = "rejected",
    }
}

/// Terminal or pending state of a stored input preparation record.
#[derive(Clone, Debug, PartialEq)]
pub enum InputPreparationReadbackState {
    Pending,
    Prepared {
        receipt: Box<Checked<PreparationReceipt>>,
        completed_at: Timestamp,
    },
    Rejected {
        reason: PreparationRejectionReason,
        completed_at: Timestamp,
    },
}

impl Fields for InputPreparationReadbackState {
    fn take(object: &mut Object) -> Result<Self> {
        let status: InputPreparationStatus = member(object, "status")?;
        let receipt: Option<Box<Checked<PreparationReceipt>>> = member(object, "receipt")?;
        let reason: Option<PreparationRejectionReason> = member(object, "reason")?;
        let completed_at: Option<Timestamp> = member(object, "completedAt")?;
        let expects_receipt = status == InputPreparationStatus::Prepared;
        let expects_reason = status == InputPreparationStatus::Rejected;
        if expects_receipt != receipt.is_some() {
            return Err(error(
                "receipt",
                "is present exactly when `status` is `prepared`",
            ));
        }
        if expects_reason != reason.is_some() {
            return Err(error(
                "reason",
                "is present exactly when `status` is `rejected`",
            ));
        }
        if (status != InputPreparationStatus::Pending) != completed_at.is_some() {
            return Err(error(
                "completedAt",
                "is present exactly when `status` is terminal",
            ));
        }
        match (status, receipt, reason, completed_at) {
            (InputPreparationStatus::Pending, None, None, None) => Ok(Self::Pending),
            (InputPreparationStatus::Prepared, Some(receipt), None, Some(completed_at)) => {
                Ok(Self::Prepared {
                    receipt,
                    completed_at,
                })
            }
            (InputPreparationStatus::Rejected, None, Some(reason), Some(completed_at)) => {
                Ok(Self::Rejected {
                    reason,
                    completed_at,
                })
            }
            _ => unreachable!("presence checks above exhaust every branch"),
        }
    }

    fn put(&self, object: &mut Object) {
        match self {
            Self::Pending => put_member(object, "status", &InputPreparationStatus::Pending),
            Self::Prepared {
                receipt,
                completed_at,
            } => {
                put_member(object, "status", &InputPreparationStatus::Prepared);
                put_member(object, "receipt", receipt);
                put_member(object, "completedAt", completed_at);
            }
            Self::Rejected {
                reason,
                completed_at,
            } => {
                put_member(object, "status", &InputPreparationStatus::Rejected);
                put_member(object, "reason", reason);
                put_member(object, "completedAt", completed_at);
            }
        }
    }
}

record! {
    /// Answer of `PUT /byok/input-preparations/:requestId/completion` and
    /// `GET /byok/input-preparations/:requestId`.
    strict InputPreparationReadback {
        tenant_id: NonEmpty = "tenantId",
        device_id: NonEmpty = "deviceId",
        request_id: Uuid = "requestId",
        agent_ref: AgentRef = "agentRef",
        profile_id: OpaqueId = "profileId",
        policy_revision: OpaqueId = "policyRevision",
        state: InputPreparationReadbackState = ..,
    }
}
