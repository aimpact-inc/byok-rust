//! What a device answers to `agent.home.projection`. It is a request of its own and no message, so
//! the device knows that the Host has the answer before it acknowledges the projection.

use super::{Body, parse};
use crate::v10::common::{ContentHash, HomeAgentRef, Timestamp, Uuid};
use crate::v10::schema::{PayloadError, Wire, closed, record};

bodies!(HomeProjectionCompletion, HomeProjectionReadback);

closed! {
    /// Projections are ordered by the profile revision and then by the revision of the Host.
    HomeProjectionOutcome {
        /// It is newer than what the device had.
        Applied = "applied",
        /// The device had it already.
        Idempotent = "idempotent",
        /// The device has a newer one, and keeps it.
        Stale = "stale",
        /// The device has another content of the same revision, and keeps it.
        Conflict = "conflict",
    }
}

closed! {
    HomeProjectionStatus {
        Pending = "pending",
        Applied = "applied",
        Idempotent = "idempotent",
        Stale = "stale",
        Conflict = "conflict",
    }
}

impl From<HomeProjectionOutcome> for HomeProjectionStatus {
    fn from(outcome: HomeProjectionOutcome) -> Self {
        match outcome {
            HomeProjectionOutcome::Applied => Self::Applied,
            HomeProjectionOutcome::Idempotent => Self::Idempotent,
            HomeProjectionOutcome::Stale => Self::Stale,
            HomeProjectionOutcome::Conflict => Self::Conflict,
        }
    }
}

record! {
    /// `PUT /byok/agent-home-projections/:requestId/completion`.
    strict HomeProjectionCompletion {
        request_id: Uuid = "requestId",
        agent_ref: HomeAgentRef = "agentRef",
        projection_hash: ContentHash = "projectionHash",
        outcome: HomeProjectionOutcome = "outcome",
    }
}

impl HomeProjectionCompletion {
    /// The limit of the encoded body in bytes. A server answers 413 above it.
    pub const MAX_BODY: usize = 16 * 1024;

    pub fn path(&self) -> String {
        // A UUID needs no escape.
        let id = self.request_id.as_str();
        format!("/byok/agent-home-projections/{id}/completion")
    }
}

record! {
    /// The answer: what the Host has stored.
    strict HomeProjectionReadback {
        tenant_id: String = "tenantId",
        device_id: String = "deviceId",
        request_id: Uuid = "requestId",
        agent_ref: HomeAgentRef = "agentRef",
        projection_hash: ContentHash = "projectionHash",
        status: HomeProjectionStatus = "status",
        /// Absent while it is pending.
        completed_at: Option<Timestamp> = "completedAt",
    }
}
