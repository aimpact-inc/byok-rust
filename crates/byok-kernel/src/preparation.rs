//! Pure lifecycle rules for `agent.input.preparation` records (`ADR-0015` Decisions 3–6).
//!
//! A preparation record moves monotonically from `Answered` to `Pinned` (atomically with claiming
//! the attempt that consumes it) or `Expired`. Re-submitting the same `request_id` replays the
//! stored record when `incoming_digest` matches and conflicts otherwise.

use crate::{AgentId, AttemptId, Digest};
use serde::{Deserialize, Serialize};

/// Permanent Host error codes that will never accept the stored completion (`ADR-0015` Decision 4).
pub const PERMANENT_HOST_ERROR_CODES: [&str; 5] = [
    "input_preparation_request_not_found",
    "input_preparation_request_conflict",
    "input_preparation_completion_conflict",
    "input_preparation_receipt_invalid",
    "input_preparation_receipt_mismatch",
];

/// Returns `true` when the Host answered with a coded permanent refusal that must be settled and
/// acknowledged rather than retried forever.
pub fn is_permanent_host_error(code: &str) -> bool {
    PERMANENT_HOST_ERROR_CODES.contains(&code)
}

/// Verified artifact persisted when a preparation succeeded with `ready: true`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PreparedArtifact {
    pub reference: String,
    pub agent: AgentId,
    pub profile_id: String,
    pub profile_revision: String,
    pub policy_revision: String,
    /// `binding.requestDigest` echoed on the offer.
    pub binding_request_digest: Digest,
    /// `artifact.envelopeDigest` checked against the offer.
    pub artifact_digest: Digest,
    pub agent_memory: String,
    pub runtime_name: String,
    pub runtime_version: String,
    pub runtime_commit: String,
    pub model_endpoint: String,
    pub model_id: String,
    pub tool_names: Vec<String>,
    pub tool_manifest_digest: Digest,
    pub session_id: String,
    /// 64 lowercase hexadecimal SHA-256 of the exact first request body bytes.
    pub body_sha256: String,
    pub body_bytes: u64,
    pub hide_built_in_tools: bool,
}

/// Durable result computed for one preparation request (`ADR-0015` Decision 3).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StoredPreparationOutcome {
    Ready(Box<PreparedArtifact>),
    NotReady { reference: String },
    Rejected,
}

/// Lifecycle state of one preparation record.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum PreparationPhase {
    Answered {
        outcome: StoredPreparationOutcome,
        host_settled: bool,
    },
    Pinned {
        artifact: Box<PreparedArtifact>,
        attempt: AttemptId,
        host_settled: bool,
    },
    Expired {
        host_settled: bool,
    },
}

/// Persisted state machine record for one `agent.input.preparation` request.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PreparationRecord {
    pub request_id: String,
    /// SHA-256 digest of the incoming request payload used to detect `request_conflict`.
    pub incoming_digest: Digest,
    /// Host `deadlineAt` in Unix epoch milliseconds.
    pub deadline_at: u64,
    /// Artifact expiry (`min(deadline_at, product_cap)`) in Unix epoch milliseconds.
    pub expires_at: u64,
    pub phase: PreparationPhase,
}

impl PreparationRecord {
    /// Returns the stored preparation reference when one exists (used as a journal index column).
    pub fn reference(&self) -> Option<&str> {
        match &self.phase {
            PreparationPhase::Answered {
                outcome: StoredPreparationOutcome::Ready(artifact),
                ..
            }
            | PreparationPhase::Pinned { artifact, .. } => Some(&artifact.reference),
            PreparationPhase::Answered {
                outcome: StoredPreparationOutcome::NotReady { reference },
                ..
            } => Some(reference),
            PreparationPhase::Answered {
                outcome: StoredPreparationOutcome::Rejected,
                ..
            }
            | PreparationPhase::Expired { .. } => None,
        }
    }

    pub fn host_settled(&self) -> bool {
        match &self.phase {
            PreparationPhase::Answered { host_settled, .. }
            | PreparationPhase::Pinned { host_settled, .. }
            | PreparationPhase::Expired { host_settled } => *host_settled,
        }
    }
}

/// Why an offer could not pin a preparation record (`ADR-0015` Decisions 3, 5, 6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, thiserror::Error)]
pub enum PreparationRefusal {
    #[error("the preparation record does not exist")]
    NotFound,
    #[error("the preparation record is not ready")]
    NotReady,
    #[error("the preparation record is already pinned to another attempt")]
    AlreadyPinned,
    #[error("the preparation agent does not match the offer")]
    AgentMismatch,
    #[error("the preparation profile revision does not match the offer")]
    ProfileRevisionMismatch,
    #[error("the preparation policy revision does not match the offer")]
    PolicyRevisionMismatch,
    #[error("the preparation binding request digest does not match the offer")]
    RequestDigestMismatch,
    #[error("the preparation artifact digest does not match the offer")]
    ArtifactDigestMismatch,
    #[error("the preparation agent memory mode does not match the offer")]
    AgentMemoryMismatch,
    #[error("the preparation runtime identity does not match the current runtime")]
    RuntimeIdentityMismatch,
    #[error("the current tool surface does not match the prepared tool set")]
    ToolSetMismatch,
    #[error("the prepared model endpoint or id is unavailable")]
    ModelUnavailable,
    #[error("the preparation record has expired")]
    Expired,
}

impl PreparationRefusal {
    pub fn code(self) -> &'static str {
        match self {
            Self::NotFound => "preparation_not_found",
            Self::NotReady => "preparation_not_ready",
            Self::AlreadyPinned => "preparation_already_pinned",
            Self::AgentMismatch => "preparation_agent_mismatch",
            Self::ProfileRevisionMismatch => "preparation_profile_revision_mismatch",
            Self::PolicyRevisionMismatch => "preparation_policy_revision_mismatch",
            Self::RequestDigestMismatch => "preparation_request_digest_mismatch",
            Self::ArtifactDigestMismatch => "preparation_artifact_digest_mismatch",
            Self::AgentMemoryMismatch => "preparation_agent_memory_mismatch",
            Self::RuntimeIdentityMismatch => "preparation_runtime_identity_mismatch",
            Self::ToolSetMismatch => "preparation_tool_set_mismatch",
            Self::ModelUnavailable => "model_unavailable",
            Self::Expired => "preparation_expired",
        }
    }
}

/// Decision for storing a newly computed preparation outcome.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordDecision {
    Commit(PreparationRecord),
    Replay(PreparationRecord),
    Conflict,
    Expired,
}

/// Stores a newly computed outcome, replays an identical `request_id`, or rejects a conflict.
pub fn decide_record(
    existing: Option<&PreparationRecord>,
    request_id: String,
    incoming_digest: Digest,
    deadline_at: u64,
    expires_at: u64,
    outcome: StoredPreparationOutcome,
    now: u64,
) -> RecordDecision {
    if let Some(record) = existing {
        return if record.incoming_digest == incoming_digest {
            RecordDecision::Replay(record.clone())
        } else {
            RecordDecision::Conflict
        };
    }
    if now >= deadline_at {
        return RecordDecision::Expired;
    }
    RecordDecision::Commit(PreparationRecord {
        request_id,
        incoming_digest,
        deadline_at,
        expires_at: expires_at.min(deadline_at),
        phase: PreparationPhase::Answered {
            outcome,
            host_settled: false,
        },
    })
}

/// Result of submitting the stored completion to the Host.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostReply {
    Accepted,
    /// `code` is `None` for uncoded failures (including bare HTTP 404), which are always retried.
    Refused {
        code: Option<String>,
    },
}

/// Decision after the Host answers a preparation completion upload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostReplyDecision {
    Commit {
        next: PreparationRecord,
        acknowledge: bool,
    },
    Retry,
    Replay {
        acknowledge: bool,
    },
}

/// Settles and acknowledges on acceptance or coded permanent Host refusal; retries otherwise.
pub fn decide_host_reply(record: &PreparationRecord, reply: &HostReply) -> HostReplyDecision {
    let settles = match reply {
        HostReply::Accepted => true,
        HostReply::Refused { code: Some(code) } => is_permanent_host_error(code),
        HostReply::Refused { code: None } => false,
    };
    if !settles {
        return HostReplyDecision::Retry;
    }
    if record.host_settled() {
        return HostReplyDecision::Replay { acknowledge: true };
    }
    let mut next = record.clone();
    match &mut next.phase {
        PreparationPhase::Answered { host_settled, .. }
        | PreparationPhase::Pinned { host_settled, .. }
        | PreparationPhase::Expired { host_settled } => *host_settled = true,
    }
    HostReplyDecision::Commit {
        next,
        acknowledge: true,
    }
}

/// All binding fields verified before pinning a preparation record to an attempt (`ADR-0015` §6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PinExpectation {
    pub attempt: AttemptId,
    pub agent: AgentId,
    pub profile_revision: String,
    pub policy_revision: String,
    pub binding_request_digest: Digest,
    pub artifact_digest: Digest,
    pub agent_memory: String,
    pub runtime_name: String,
    pub runtime_version: String,
    pub runtime_commit: String,
    pub model_endpoint: String,
    pub model_id: String,
    pub tool_names: Vec<String>,
    pub tool_manifest_digest: Digest,
    pub now: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PinDecision {
    Commit {
        next: PreparationRecord,
        artifact: Box<PreparedArtifact>,
    },
    Replay {
        artifact: Box<PreparedArtifact>,
    },
}

/// Verifies every binding invariant and atomically transitions `Answered(Ready)` to `Pinned`.
pub fn decide_pin(
    record: Option<&PreparationRecord>,
    expected: &PinExpectation,
) -> Result<PinDecision, PreparationRefusal> {
    let record = record.ok_or(PreparationRefusal::NotFound)?;
    match &record.phase {
        PreparationPhase::Pinned {
            artifact, attempt, ..
        } => {
            if attempt == &expected.attempt {
                Ok(PinDecision::Replay {
                    artifact: artifact.clone(),
                })
            } else {
                Err(PreparationRefusal::AlreadyPinned)
            }
        }
        PreparationPhase::Expired { .. } => Err(PreparationRefusal::Expired),
        PreparationPhase::Answered {
            outcome,
            host_settled,
        } => {
            if expected.now >= record.expires_at {
                return Err(PreparationRefusal::Expired);
            }
            let StoredPreparationOutcome::Ready(artifact) = outcome else {
                return Err(PreparationRefusal::NotReady);
            };
            verify_binding(artifact, expected)?;
            let mut next = record.clone();
            next.phase = PreparationPhase::Pinned {
                artifact: artifact.clone(),
                attempt: expected.attempt.clone(),
                host_settled: *host_settled,
            };
            Ok(PinDecision::Commit {
                next,
                artifact: artifact.clone(),
            })
        }
    }
}

fn verify_binding(
    artifact: &PreparedArtifact,
    expected: &PinExpectation,
) -> Result<(), PreparationRefusal> {
    if artifact.agent != expected.agent {
        return Err(PreparationRefusal::AgentMismatch);
    }
    if artifact.profile_revision != expected.profile_revision {
        return Err(PreparationRefusal::ProfileRevisionMismatch);
    }
    if artifact.policy_revision != expected.policy_revision {
        return Err(PreparationRefusal::PolicyRevisionMismatch);
    }
    if artifact.binding_request_digest != expected.binding_request_digest {
        return Err(PreparationRefusal::RequestDigestMismatch);
    }
    if artifact.artifact_digest != expected.artifact_digest {
        return Err(PreparationRefusal::ArtifactDigestMismatch);
    }
    if artifact.agent_memory != expected.agent_memory {
        return Err(PreparationRefusal::AgentMemoryMismatch);
    }
    if artifact.runtime_name != expected.runtime_name
        || artifact.runtime_version != expected.runtime_version
        || artifact.runtime_commit != expected.runtime_commit
    {
        return Err(PreparationRefusal::RuntimeIdentityMismatch);
    }
    if artifact.model_endpoint != expected.model_endpoint || artifact.model_id != expected.model_id
    {
        return Err(PreparationRefusal::ModelUnavailable);
    }
    if artifact.tool_names != expected.tool_names
        || artifact.tool_manifest_digest != expected.tool_manifest_digest
    {
        return Err(PreparationRefusal::ToolSetMismatch);
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExpireDecision {
    Commit(PreparationRecord),
    Keep,
}

/// Expires an unpinned record once `now >= expires_at`; pinned records stay until execution ends.
pub fn decide_expire(record: &PreparationRecord, now: u64) -> ExpireDecision {
    match &record.phase {
        PreparationPhase::Answered { host_settled, .. } if now >= record.expires_at => {
            let mut next = record.clone();
            next.phase = PreparationPhase::Expired {
                host_settled: *host_settled,
            };
            ExpireDecision::Commit(next)
        }
        PreparationPhase::Answered { .. }
        | PreparationPhase::Pinned { .. }
        | PreparationPhase::Expired { .. } => ExpireDecision::Keep,
    }
}

/// Whether an expired, host-settled row may be pruned after the Host's `deadlineAt` has elapsed.
pub fn can_prune(record: &PreparationRecord, now: u64) -> bool {
    matches!(
        record.phase,
        PreparationPhase::Expired { host_settled: true }
    ) && now >= record.deadline_at
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(tag: char) -> Digest {
        Digest::new(format!("sha256:{}", tag.to_string().repeat(64))).unwrap()
    }

    fn artifact() -> PreparedArtifact {
        PreparedArtifact {
            reference: "prep-1".into(),
            agent: AgentId::new("agent-1").unwrap(),
            profile_id: "profile-1".into(),
            profile_revision: "rev-1".into(),
            policy_revision: "pol-1".into(),
            binding_request_digest: digest('a'),
            artifact_digest: digest('b'),
            agent_memory: "none".into(),
            runtime_name: "pi-runtime".into(),
            runtime_version: "0.1.2".into(),
            runtime_commit: "0123456789abcdef0123456789abcdef01234567".into(),
            model_endpoint: "https://api.example/v1".into(),
            model_id: "model-x".into(),
            tool_names: vec!["tool_a".into()],
            tool_manifest_digest: digest('c'),
            session_id: "sess-1".into(),
            body_sha256: "d".repeat(64),
            body_bytes: 512,
            hide_built_in_tools: true,
        }
    }

    fn expectation(attempt: &str, now: u64) -> PinExpectation {
        let art = artifact();
        PinExpectation {
            attempt: AttemptId::new(attempt).unwrap(),
            agent: art.agent,
            profile_revision: art.profile_revision,
            policy_revision: art.policy_revision,
            binding_request_digest: art.binding_request_digest,
            artifact_digest: art.artifact_digest,
            agent_memory: art.agent_memory,
            runtime_name: art.runtime_name,
            runtime_version: art.runtime_version,
            runtime_commit: art.runtime_commit,
            model_endpoint: art.model_endpoint,
            model_id: art.model_id,
            tool_names: art.tool_names,
            tool_manifest_digest: art.tool_manifest_digest,
            now,
        }
    }

    #[test]
    fn record_replay_conflict_and_expiry_rules() {
        let ready = StoredPreparationOutcome::Ready(Box::new(artifact()));
        assert_eq!(
            decide_record(
                None,
                "req-1".into(),
                digest('1'),
                100,
                120,
                ready.clone(),
                100
            ),
            RecordDecision::Expired
        );
        let RecordDecision::Commit(saved) = decide_record(
            None,
            "req-1".into(),
            digest('1'),
            100,
            120,
            ready.clone(),
            50,
        ) else {
            panic!("expected commit");
        };
        assert_eq!(saved.expires_at, 100);
        assert_eq!(saved.reference(), Some("prep-1"));
        assert_eq!(
            decide_record(
                Some(&saved),
                "req-1".into(),
                digest('1'),
                100,
                120,
                ready.clone(),
                60
            ),
            RecordDecision::Replay(saved.clone())
        );
        assert_eq!(
            decide_record(
                Some(&saved),
                "req-1".into(),
                digest('2'),
                100,
                120,
                ready,
                60
            ),
            RecordDecision::Conflict
        );
    }

    #[test]
    fn host_reply_settles_only_on_accept_or_permanent_codes() {
        let RecordDecision::Commit(record) = decide_record(
            None,
            "req-1".into(),
            digest('1'),
            100,
            80,
            StoredPreparationOutcome::Rejected,
            10,
        ) else {
            panic!("expected commit");
        };
        assert_eq!(
            decide_host_reply(&record, &HostReply::Refused { code: None }),
            HostReplyDecision::Retry
        );
        assert_eq!(
            decide_host_reply(
                &record,
                &HostReply::Refused {
                    code: Some("temporary_unavailable".into()),
                }
            ),
            HostReplyDecision::Retry
        );
        for code in PERMANENT_HOST_ERROR_CODES {
            let HostReplyDecision::Commit { next, acknowledge } = decide_host_reply(
                &record,
                &HostReply::Refused {
                    code: Some(code.into()),
                },
            ) else {
                panic!("expected settle for {code}");
            };
            assert!(acknowledge);
            assert!(next.host_settled());
            assert_eq!(
                decide_host_reply(&next, &HostReply::Accepted),
                HostReplyDecision::Replay { acknowledge: true }
            );
        }
    }

    #[test]
    fn pin_checks_every_binding_field_and_prevents_double_pin() {
        let ready = StoredPreparationOutcome::Ready(Box::new(artifact()));
        let RecordDecision::Commit(record) =
            decide_record(None, "req-1".into(), digest('1'), 200, 100, ready, 10)
        else {
            panic!("expected commit");
        };
        assert_eq!(
            decide_pin(None, &expectation("a1", 20)),
            Err(PreparationRefusal::NotFound)
        );
        assert_eq!(
            decide_pin(Some(&record), &expectation("a1", 100)),
            Err(PreparationRefusal::Expired)
        );

        let not_ready = PreparationRecord {
            phase: PreparationPhase::Answered {
                outcome: StoredPreparationOutcome::NotReady {
                    reference: "prep-1".into(),
                },
                host_settled: true,
            },
            ..record.clone()
        };
        assert_eq!(
            decide_pin(Some(&not_ready), &expectation("a1", 20)),
            Err(PreparationRefusal::NotReady)
        );

        let checks = [
            (
                {
                    let mut e = expectation("a1", 20);
                    e.agent = AgentId::new("other").unwrap();
                    e
                },
                PreparationRefusal::AgentMismatch,
            ),
            (
                {
                    let mut e = expectation("a1", 20);
                    e.profile_revision = "rev-2".into();
                    e
                },
                PreparationRefusal::ProfileRevisionMismatch,
            ),
            (
                {
                    let mut e = expectation("a1", 20);
                    e.policy_revision = "pol-2".into();
                    e
                },
                PreparationRefusal::PolicyRevisionMismatch,
            ),
            (
                {
                    let mut e = expectation("a1", 20);
                    e.binding_request_digest = digest('z');
                    e
                },
                PreparationRefusal::RequestDigestMismatch,
            ),
            (
                {
                    let mut e = expectation("a1", 20);
                    e.artifact_digest = digest('z');
                    e
                },
                PreparationRefusal::ArtifactDigestMismatch,
            ),
            (
                {
                    let mut e = expectation("a1", 20);
                    e.agent_memory = "read".into();
                    e
                },
                PreparationRefusal::AgentMemoryMismatch,
            ),
            (
                {
                    let mut e = expectation("a1", 20);
                    e.runtime_version = "0.1.3".into();
                    e
                },
                PreparationRefusal::RuntimeIdentityMismatch,
            ),
            (
                {
                    let mut e = expectation("a1", 20);
                    e.model_id = "other-model".into();
                    e
                },
                PreparationRefusal::ModelUnavailable,
            ),
            (
                {
                    let mut e = expectation("a1", 20);
                    e.tool_names = vec!["tool_b".into()];
                    e
                },
                PreparationRefusal::ToolSetMismatch,
            ),
        ];
        for (exp, expected_err) in checks {
            assert_eq!(decide_pin(Some(&record), &exp), Err(expected_err));
        }

        let PinDecision::Commit { next, .. } =
            decide_pin(Some(&record), &expectation("a1", 20)).unwrap()
        else {
            panic!("expected commit");
        };
        assert!(matches!(
            decide_pin(Some(&next), &expectation("a1", 20)),
            Ok(PinDecision::Replay { .. })
        ));
        assert_eq!(
            decide_pin(Some(&next), &expectation("a2", 20)),
            Err(PreparationRefusal::AlreadyPinned)
        );
        // Pinned records do not expire while in use.
        assert_eq!(decide_expire(&next, 500), ExpireDecision::Keep);
    }

    #[test]
    fn expire_and_prune_respect_deadlines_and_settlement() {
        let RecordDecision::Commit(record) = decide_record(
            None,
            "req-1".into(),
            digest('1'),
            200,
            100,
            StoredPreparationOutcome::Rejected,
            10,
        ) else {
            panic!("expected commit");
        };
        assert_eq!(decide_expire(&record, 99), ExpireDecision::Keep);
        let ExpireDecision::Commit(expired) = decide_expire(&record, 100) else {
            panic!("expected expire");
        };
        assert!(!can_prune(&expired, 250));
        let HostReplyDecision::Commit { next: settled, .. } =
            decide_host_reply(&expired, &HostReply::Accepted)
        else {
            panic!("expected settle");
        };
        assert!(!can_prune(&settled, 199));
        assert!(can_prune(&settled, 200));
    }
}
