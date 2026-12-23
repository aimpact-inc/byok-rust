//! The messages between an offer and its terminal, and `task.decline`.

use super::common::{
    AgentRef, BlobRef, ClaimedExecutor, InputImages, NonEmpty, RuntimeCapabilities,
    RuntimeUnavailable, Timestamp, Uuid,
};
use super::event::ReceivedEvent;
use super::failure_reason::FailureReason;
use super::format::bytes;
use super::schema::{
    Check, Checked, Int, PayloadError, Result, Rule, SafeInteger, closed, open, record, text,
};
use super::sealed::{SealedInput, SealedOutput, error};
use sha2::{Digest as _, Sha256};

/// A message with a plain and a sealed form. The `sealed` field marks the sealed one.
macro_rules! sealable {
    ($($(#[$meta:meta])* $name:ident = $plain:ty | $sealed:ty;)+) => {$(
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq)]
        #[allow(clippy::large_enum_variant)] // `Payload` boxes it.
        pub enum $name {
            Plain($plain),
            Sealed($sealed),
        }

        impl $crate::v9::schema::Wire for $name {
            fn read(json: $crate::v9::json::Json) -> $crate::v9::schema::Result<Self> {
                let object = $crate::v9::schema::object(json)?;
                if object.get("sealed").is_some() {
                    return <$sealed>::read($crate::v9::json::Json::Object(object)).map(Self::Sealed);
                }
                // The plain form drops other unknown fields, but a sealing policy never belongs here.
                if object.get("sealing").is_some() {
                    let error = $crate::v9::schema::PayloadError::from(
                        $crate::v9::schema::Rule::UnknownField,
                    );
                    return Err(error.at("sealing"));
                }
                <$plain>::read($crate::v9::json::Json::Object(object)).map(Self::Plain)
            }

            fn write(&self) -> $crate::v9::json::Json {
                match self {
                    Self::Plain(message) => message.write(),
                    Self::Sealed(message) => message.write(),
                }
            }
        }
    )+};
}
pub(super) use sealable;

record! {
    /// server -> installation: the decision on one pending approval.
    strip Approve {
        approval_id: NonEmpty = "approvalId",
    }
}

record! {
    /// server -> installation: the refusal of one pending approval.
    strip Reject {
        reason: Option<String> = "reason",
        approval_id: NonEmpty = "approvalId",
    }
}

record! {
    /// server -> installation: stop the task.
    strip Cancel {
        reason: Option<String> = "reason",
    }
}

text! {
    SteerText = |text| bytes(text, 65_536);
    InlineArtifact = |text| bytes(text, 64 * 1024);
}

record! {
    strip PlainSteer {
        text: SteerText = "text",
        images: Option<InputImages> = "images",
    }
}

record! {
    strict SealedSteer {
        /// Names this steer in the AAD, so that a Host cannot replay an earlier one.
        steer_id: Uuid = "steerId",
        sealed: SealedInput = "sealed",
    }
}

sealable! {
    /// server -> installation: text for a running task.
    Steer = PlainSteer | SealedSteer;
}

/// Milliseconds, up to seven days.
pub type AdmissionMillis = Int<0, 604_800_000>;

record! {
    /// How long the device took to admit an offer. A phase is present only when it ran.
    strict AdmissionTimings {
        total_ms: AdmissionMillis = "totalMs",
        agent_home_wait_ms: Option<AdmissionMillis> = "agentHomeWaitMs",
        message_helper_preflight_ms: Option<AdmissionMillis> = "messageHelperPreflightMs",
        result_helper_preflight_ms: Option<AdmissionMillis> = "resultHelperPreflightMs",
        toolset_probe_ms: Option<AdmissionMillis> = "toolsetProbeMs",
        runtime_launch_ms: Option<AdmissionMillis> = "runtimeLaunchMs",
    }
}

record! {
    /// installation -> server: the device takes the task.
    strip Claim {
        device_id: String = "deviceId",
        agent_ref: Option<AgentRef> = "agentRef",
        executor: ClaimedExecutor = "executor",
        capabilities: Option<RuntimeCapabilities> = "capabilities",
        admission: Option<AdmissionTimings> = "admission",
    }
}

record! {
    /// installation -> server: the runtime session started.
    strip Started {}
}

open! {
    /// Why a device declined an offer. A code names device state and never user content.
    DeclineCode {
        AgentHomeWriterBusy = "agent_home_writer_busy",
        AgentHomeReaderBusy = "agent_home_reader_busy",
        SealedKeyUnavailable = "sealed_key_unavailable",
        SealedOpenFailed = "sealed_open_failed",
        SealedContentMacMismatch = "sealed_content_mac_mismatch",
        SealingPolicyMismatch = "sealing_policy_mismatch",
        NativeSessionsUnsupported = "native_sessions_unsupported",
        AgentMemorySelectionInvalid = "agent_memory_selection_invalid",
        NativeSessionsSelectionInvalid = "native_sessions_selection_invalid",
        InvalidRequest = "invalid_request",
        ModelUnavailable = "model_unavailable",
        RuntimeUnavailable = "runtime_unavailable",
        OfferCapabilityMissing = "offer_capability_missing",
        PreparationStoreUnavailable = "preparation_store_unavailable",
        AgentMemoryCommitUnavailable = "agent_memory_commit_unavailable",
        AgentMemoryUnavailable = "agent_memory_unavailable",
        ToolAuthorizationUnsupported = "tool_authorization_unsupported",
        FileScopeConflictsWithAll = "file_scope_conflicts_with_all",
        FileScopeUnsupported = "file_scope_unsupported",
        ResultContractUnknown = "result_contract_unknown",
        PreparationLaneUnconfigured = "preparation_lane_unconfigured",
        PreparationResultSchemaMismatch = "preparation_result_schema_mismatch",
        PreparationNotFound = "preparation_not_found",
        PreparationNotReady = "preparation_not_ready",
        PreparationDeviceMismatch = "preparation_device_mismatch",
        PreparationAgentMismatch = "preparation_agent_mismatch",
        PreparationProfileRevisionMismatch = "preparation_profile_revision_mismatch",
        PreparationPolicyRevisionMismatch = "preparation_policy_revision_mismatch",
        PreparationRequestDigestMismatch = "preparation_request_digest_mismatch",
        PreparationArtifactDigestMismatch = "preparation_artifact_digest_mismatch",
        AgentMemoryMismatch = "agent_memory_mismatch",
        PreparationRuntimeIdentityMismatch = "preparation_runtime_identity_mismatch",
        PreparationToolSetMismatch = "preparation_tool_set_mismatch",
        PreparationToolBindingDigestMismatch = "preparation_tool_binding_digest_mismatch",
        PreparationObservationDigestMismatch = "preparation_observation_digest_mismatch",
        PreparationToolSurfaceUnfingerprintable = "preparation_tool_surface_unfingerprintable",
        PreparationAlreadyPinned = "preparation_already_pinned",
        InputPreparationUnconfigured = "input_preparation_unconfigured",
        BadRequest = "bad_request",
        AuthorityUnavailable = "authority_unavailable",
        ScopeDenied = "scope_denied",
        PolicyRevisionMismatch = "policy_revision_mismatch",
        RuntimeIdentityUnavailable = "runtime_identity_unavailable",
        UnsupportedInput = "unsupported_input",
        LimitExceeded = "limit_exceeded",
        RequestConflict = "request_conflict",
        NotFound = "not_found",
        CounterUnavailable = "counter_unavailable",
        CounterInterrupted = "counter_interrupted",
        DurableWriteFailed = "durable_write_failed",
        Cancelled = "cancelled",
        ContextUnresolvable = "context_unresolvable",
        ContextHashMismatch = "context_hash_mismatch",
        ToolsetsUnobservable = "toolsets_unobservable",
        DeadlineElapsed = "deadline_elapsed",
        ObservationDrift = "observation_drift",
        RpcFrameTooLarge = "rpc_frame_too_large",
        InputPreparationRecordLogUnsupported = "input_preparation_record_log_unsupported",
        ReaderSessionUnavailable = "reader_session_unavailable",
        CoordinatorUnsupported = "coordinator_unsupported",
    }
}

impl DeclineCode {
    /// The codes of a device that cannot open the sealed input. Such a device often cannot seal a
    /// reason either, so these codes travel only in the plain form.
    fn is_sealed_refusal(&self) -> bool {
        // By text: a token of another vocabulary can be put into `Unrecognized`.
        matches!(
            self.as_str(),
            "sealed_key_unavailable"
                | "sealed_open_failed"
                | "sealed_content_mac_mismatch"
                | "sealing_policy_mismatch"
                | "native_sessions_unsupported"
        )
    }

    fn is_permanent(&self) -> bool {
        matches!(
            self.as_str(),
            "reader_session_unavailable" | "coordinator_unsupported"
        )
    }
}

record! {
    /// What a plain and a sealed decline share.
    group DeclineDetails {
        retryable: Option<bool> = "retryable",
        agent_ref: Option<AgentRef> = "agentRef",
        code: Option<DeclineCode> = "code",
        runtime_unavailable: Option<Checked<RuntimeUnavailable>> = "runtimeUnavailable",
        admission: Option<AdmissionTimings> = "admission",
    }
}

impl Check for DeclineDetails {
    fn check(&self) -> Result<(), PayloadError> {
        if self.retryable == Some(true) && self.code.as_ref().is_some_and(DeclineCode::is_permanent)
        {
            return Err(Rule::Relation("names a permanent code, so it is not retryable").into());
        }
        Ok(())
    }
}

record! {
    strip PlainDecline {
        reason: FailureReason = "reason",
        details: DeclineDetails = ..,
    }
}

impl Check for PlainDecline {
    fn check(&self) -> Result<(), PayloadError> {
        if let Some(code) = self
            .details
            .code
            .as_ref()
            .filter(|code| code.is_sealed_refusal())
            && (self.reason.as_str() != code.as_str() || self.details.retryable == Some(true))
        {
            return Err(Rule::Relation(
                "names a sealed code, so its reason is that code and it is not retryable",
            )
            .into());
        }
        self.details.check()
    }
}

record! {
    strict SealedDecline {
        sealed: SealedOutput = "sealed",
        details: DeclineDetails = ..,
    }
}

impl Check for SealedDecline {
    fn check(&self) -> Result<(), PayloadError> {
        if self
            .details
            .code
            .as_ref()
            .is_some_and(DeclineCode::is_sealed_refusal)
        {
            return Err(error("code", "travels only in the plain form"));
        }
        self.details.check()
    }
}

sealable! {
    /// installation -> server: the device refuses an offer before it claims the task.
    Decline = Checked<PlainDecline> | Checked<SealedDecline>;
}

record! {
    strip PlainProgress {
        seq: SafeInteger = "seq",
        events: Vec<ReceivedEvent> = "events",
    }
}

record! {
    strict SealedProgress {
        sealed: SealedOutput = "sealed",
        seq: SafeInteger = "seq",
    }
}

record! {
    strip PlainArtifact {
        name: String = "name",
        content_type: String = "contentType",
        inline: Option<InlineArtifact> = "inline",
        blob_ref: Option<BlobRef> = "blobRef",
    }
}

record! {
    strict SealedArtifact {
        sealed: SealedOutput = "sealed",
        name: String = "name",
        content_type: String = "contentType",
        /// Names this write in the AAD, because two artifacts may share a name.
        artifact_id: Uuid = "artifactId",
    }
}

record! {
    strip PlainAwaitApproval {
        summary: String = "summary",
        approval_id: NonEmpty = "approvalId",
    }
}

record! {
    strict SealedAwaitApproval {
        sealed: SealedOutput = "sealed",
        approval_id: NonEmpty = "approvalId",
    }
}

sealable! {
    /// installation -> server: a batch of agent events.
    Progress = PlainProgress | SealedProgress;
    /// installation -> server: something that the task produced.
    Artifact = PlainArtifact | SealedArtifact;
    /// installation -> server: the task waits for a decision.
    AwaitApproval = PlainAwaitApproval | SealedAwaitApproval;
}

closed! { ApprovalDecision { Approve = "approve", Reject = "reject", } }
closed! { ApprovalResolver { Local = "local", } }

record! {
    /// installation -> server: an approval was decided on the device.
    strip ApprovalResolved {
        approval_id: String = "approvalId",
        decision: ApprovalDecision = "decision",
        resolved_by: ApprovalResolver = "resolvedBy",
        at: Timestamp = "at",
    }
}

open! {
    /// Why a steer did not reach the runtime.
    SteerRefusalReason {
        InputTooLarge = "input_too_large",
        SteerUnsupported = "steer_unsupported",
        TaskNotActive = "task_not_active",
    }
}

record! {
    /// installation -> server: a steer did not reach the runtime.
    strict SteerRefused {
        steer_message_id: Uuid = "steerMessageId",
        reason: SteerRefusalReason = "reason",
    }
}

impl SteerRefused {
    /// The id that the envelope of this refusal must have, or the Host refuses it. Every repetition
    /// has the same one, so the first reason counts.
    pub fn envelope_id(&self) -> String {
        let steer = self.steer_message_id.as_str();
        let name = format!(r#"{{"domain":"byok:task-steer-refused","steerMessageId":"{steer}"}}"#);
        let mut bits = [0; 16];
        bits.copy_from_slice(&Sha256::digest(name)[..16]);
        // A UUID of version 8, see RFC 9562.
        bits[6] = bits[6] & 0x0f | 0x80;
        bits[8] = bits[8] & 0x3f | 0x80;
        let hex: String = bits.iter().map(|byte| format!("{byte:02x}")).collect();
        let parts = [
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..],
        ];
        parts.join("-")
    }
}
