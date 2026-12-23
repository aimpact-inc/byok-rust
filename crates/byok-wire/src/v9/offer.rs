//! `task.offer`.
//!
//! These are the structural rules of an offer. The selection rules, which a device answers with a
//! `task.decline`, are not part of decoding.

use super::common::{
    AgentRef, BlobRef, HarnessId, InputImages, OpaqueId, ProviderProfileBinding, ReasoningEffort,
    ServiceTier, SkillId, TerminalContract, ToolsetId, Uuid,
};
use super::format::{has_control, length, matches};
use super::json::{Json, Object};
use super::result_schema::ResultSchema;
use super::schema::{
    Check, Checked, Int, List, PayloadError, Positive, Result, Rule, SafeInteger, True, UniqueList,
    Wire, closed, object, record, tagged, text,
};
use super::sealed::{RoutineRef, SealedCategory, SealedInput, TaskSealing, error};

/// A signed 32-bit limit of the egress policy.
pub type Limit = Int<1, 2_147_483_647>;

text! {
    ModelId = |text| {
        length(text, 1, 160)?;
        matches(!text.contains(['\0', '\r', '\n']), "text without NUL and line breaks")
    };
    SessionRef = |text| length(text, 1, 512);
    PolicyRevision = |text| {
        length(text, 1, 160)?;
        matches(!has_control(text), "text without control characters")
    };
    MessageContract = |text| {
        length(text, 1, 160)?;
        let valid = text.starts_with(|first: char| first.is_ascii_alphanumeric())
            && text.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'/' | b'-')
            });
        matches(valid, "a portable identifier")
    };
    MimeType = |text| {
        length(text, 3, 255)?;
        let valid = text.split_once('/').is_some_and(|(kind, subtype)| {
            [kind, subtype].iter().all(|part| !part.is_empty() && part.chars().all(is_mime))
        });
        matches(valid, "a type/subtype value")
    };
}

/// The TypeScript pattern has the flags `iu`, so U+017F folds to `s` and U+212A folds to `k`.
fn is_mime(character: char) -> bool {
    character.is_ascii_alphanumeric() || "!#$&^_.+-\u{17f}\u{212a}".contains(character)
}

/// The instruction of a task, inline or in a blob.
#[derive(Clone, Debug, PartialEq)]
pub enum Instruction {
    Text(String),
    Blob(BlobRef),
}

record! {
    strict InstructionBlob {
        blob_ref: BlobRef = "blobRef",
    }
}

impl Wire for Instruction {
    fn read(json: Json) -> Result<Self> {
        match json {
            Json::String(text) => Ok(Self::Text(text)),
            Json::Object(_) => InstructionBlob::read(json).map(|blob| Self::Blob(blob.blob_ref)),
            Json::Null | Json::Bool(_) | Json::Number(_) | Json::Array(_) => {
                Err(Rule::Type("a string or an object").into())
            }
        }
    }

    fn write(&self) -> Json {
        match self {
            Self::Text(text) => text.write(),
            Self::Blob(blob) => InstructionBlob {
                blob_ref: blob.clone(),
            }
            .write(),
        }
    }
}

tagged! {
    strict SessionSelection by "mode" {
        Resume = "resume" {
            session_ref: SessionRef = "sessionRef",
        }
        /// The runtime makes the session after it starts.
        Fresh = "fresh" {}
    }
}

record! {
    /// Names an execution that the device already prepared and counted.
    strict PreparationBinding {
        reference: OpaqueId = "reference",
        request_digest: OpaqueId = "requestDigest",
        artifact_digest: Option<OpaqueId> = "artifactDigest",
    }
}

closed! {
    /// The Agent memory of one task. The `IfAdmitted` modes run as `none` without the memory tools.
    AgentMemory {
        None = "none",
        Read = "read",
        ReadWrite = "read-write",
        ReadIfAdmitted = "read-if-admitted",
        ReadWriteIfAdmitted = "read-write-if-admitted",
    }
}

closed! {
    /// When the memory writes of a task stay. Without it they stay at once.
    AgentMemoryCommit { OnSuccess = "on-success", }
}

closed! {
    /// Without it the task is the one writer of its Agent home.
    HomeAccess { MemoryReader = "memory-reader", }
}

record! {
    /// Native sessions that a task may read, in milliseconds since the epoch.
    strict NativeSessionWindow {
        from_ms: SafeInteger = "fromMs",
        to_ms: SafeInteger = "toMs",
    }
}

impl Check for NativeSessionWindow {
    fn check(&self) -> Result<(), PayloadError> {
        if self.from_ms > self.to_ms {
            return Err(Rule::Relation("must not end before it starts").into());
        }
        Ok(())
    }
}

tagged! {
    /// A model and the source of its credential.
    strict HarnessSelection by "mode" {
        DeviceDefault = "device-default" {}
        AdapterModel = "adapter-model" {
            model_id: Option<ModelId> = "modelId",
        }
        Subscription = "subscription" {
            model_id: ModelId = "modelId",
        }
        Byok = "byok" {
            provider_id: HarnessId = "providerId",
            model_id: Option<ModelId> = "modelId",
        }
        ByokProfile = "byok-profile" {
            provider_profile: ProviderProfileBinding = "providerProfile",
            model_id: Option<ModelId> = "modelId",
        }
    }
}

closed! { ServiceTierFallback { Default = "default", } }

record! {
    /// One advertised executor and how it must run.
    strict HarnessTarget {
        harness_id: HarnessId = "harnessId",
        selection: HarnessSelection = "selection",
        effort: Option<ReasoningEffort> = "effort",
        service_tier: Option<ServiceTier> = "serviceTier",
        service_tier_fallback: Option<ServiceTierFallback> = "serviceTierFallback",
        /// A sign-in that the device manages. Without it the executor uses its own default.
        account: Option<Uuid> = "account",
    }
}

impl Check for HarnessTarget {
    fn check(&self) -> Result<(), PayloadError> {
        if self.service_tier_fallback.is_some() && self.service_tier.is_none() {
            return Err(error("serviceTierFallback", "needs a `serviceTier`"));
        }
        Ok(())
    }
}

/// Which executor may take an offer.
#[derive(Clone, Debug, PartialEq)]
#[allow(clippy::large_enum_variant)] // `TaskPayload` boxes it.
pub enum ExecutionTarget {
    /// The device chooses.
    Auto,
    Harness(Checked<HarnessTarget>),
}

impl Wire for ExecutionTarget {
    fn read(json: Json) -> Result<Self> {
        let mut object = object(json)?;
        let lane: String = super::schema::member(&mut object, "lane")?;
        match lane.as_str() {
            "auto" => super::schema::refuse_unknown(&object).map(|()| Self::Auto),
            "harness" => Checked::read(Json::Object(object)).map(Self::Harness),
            _ => Err(PayloadError::from(Rule::Vocabulary).at("lane")),
        }
    }

    fn write(&self) -> Json {
        let mut object = Object::default();
        let lane = match self {
            Self::Auto => "auto",
            Self::Harness(_) => "harness",
        };
        object.put("lane", Json::String(lane.to_owned()));
        if let Self::Harness(target) = self {
            super::schema::Fields::put(&**target, &mut object);
        }
        Json::Object(object)
    }
}

tagged! {
    /// Whether a task must return one structured result.
    strict TerminalProjection by "mode" {
        None = "none" {}
        ResultDocument = "result-document" {
            contract: TerminalContract = "contract",
            schema: ResultSchema = "schema",
        }
    }
}

record! {
    strict TaskLimits {
        max_duration_ms: Option<Positive> = "maxDurationMs",
    }
}

closed! { ActivityDelivery { LatestValue = "latest-value", } }

record! {
    /// Limits of the activity lane, which keeps only the latest value.
    strict ActivityPolicy {
        delivery: ActivityDelivery = "delivery",
        max_coalesce_ms: Limit = "maxCoalesceMs",
        max_event_bytes: Limit = "maxEventBytes",
    }
}

record! {
    strict ReliableQuota {
        max_pending_events_per_agent: Limit = "maxPendingEventsPerAgent",
        max_pending_bytes_per_agent: Limit = "maxPendingBytesPerAgent",
        max_pending_bytes_per_tenant: Limit = "maxPendingBytesPerTenant",
    }
}

record! {
    strict ContentReadPolicy {
        max_bytes: Limit = "maxBytes",
        allowed_mime_types: List<MimeType, 1, 32> = "allowedMimeTypes",
    }
}

/// What the Host may read of one content surface.
#[derive(Clone, Debug, PartialEq)]
pub enum ContentRead {
    Disabled,
    Allowed(ContentReadPolicy),
}

impl Wire for ContentRead {
    fn read(json: Json) -> Result<Self> {
        if let Json::String(text) = &json {
            return if text == "disabled" {
                Ok(Self::Disabled)
            } else {
                Err(Rule::Vocabulary.into())
            };
        }
        ContentReadPolicy::read(json).map(Self::Allowed)
    }

    fn write(&self) -> Json {
        match self {
            Self::Disabled => Json::String("disabled".to_owned()),
            Self::Allowed(policy) => policy.write(),
        }
    }
}

record! {
    strict ContentTransfers {
        workspace: ContentRead = "workspace",
        transcript: ContentRead = "transcript",
        artifact: ContentRead = "artifact",
    }
}

record! {
    /// The transport limits of an Agent and the content that the Host may read.
    strict EgressPolicy {
        policy_revision: PolicyRevision = "policyRevision",
        activity: ActivityPolicy = "activity",
        reliable: ReliableQuota = "reliable",
        transfers: ContentTransfers = "transfers",
    }
}

closed! { MessageEgressMode { Required = "required", } }

closed! {
    MessageContentType { Plain = "text/plain", Markdown = "text/markdown", }
}

record! {
    /// The Agent must publish a message of its own.
    strict MessageEgress {
        mode: MessageEgressMode = "mode",
        contract: MessageContract = "contract",
        content_type: MessageContentType = "contentType",
        max_bytes: Int<1, 262_144> = "maxBytes",
    }
}

record! {
    /// The terms that a plain and a sealed offer share.
    group OfferTerms {
        agent_ref: AgentRef = "agentRef",
        session: SessionSelection = "session",
        images: Option<InputImages> = "images",
        preparation: Option<PreparationBinding> = "preparation",
        agent_memory: Option<AgentMemory> = "agentMemory",
        agent_memory_commit: Option<AgentMemoryCommit> = "agentMemoryCommit",
        native_sessions: Option<Checked<NativeSessionWindow>> = "nativeSessions",
        home_access: Option<HomeAccess> = "homeAccess",
        required_toolsets: Option<UniqueList<ToolsetId, 1, 17>> = "requiredToolsets",
        required_skills: Option<UniqueList<SkillId, 1, 16>> = "requiredSkills",
        target: ExecutionTarget = "target",
        terminal_projection: Option<TerminalProjection> = "terminalProjection",
        limits: Option<TaskLimits> = "limits",
        egress_policy: Option<EgressPolicy> = "egressPolicy",
        message_egress: Option<MessageEgress> = "messageEgress",
    }
}

impl OfferTerms {
    fn is_fresh(&self) -> bool {
        matches!(self.session, SessionSelection::Fresh {})
    }
}

impl Check for OfferTerms {
    fn check(&self) -> Result<(), PayloadError> {
        if self.egress_policy.is_none() {
            if self.is_fresh() || self.preparation.is_some() {
                return Err(error("egressPolicy", "is required on a fresh offer"));
            }
            if self.message_egress.is_some() {
                return Err(error("messageEgress", "needs an `egressPolicy`"));
            }
        }
        Ok(())
    }
}

record! {
    /// An offer whose task is not sealed.
    strict PlainOffer {
        /// Absent exactly on a prepared offer, whose frozen request already has it.
        instruction: Option<Instruction> = "instruction",
        coordinator: Option<True> = "coordinator",
        ..terms: OfferTerms,
    }
}

impl Check for PlainOffer {
    fn check(&self) -> Result<(), PayloadError> {
        let terms = &self.terms;
        if terms.preparation.is_some() {
            const FROZEN: &str = "is part of the frozen request of a prepared offer";
            if self.instruction.is_some() {
                return Err(error("instruction", FROZEN));
            }
            if terms.images.is_some() {
                return Err(error("images", FROZEN));
            }
            if terms.required_skills.is_some() {
                return Err(error("requiredSkills", FROZEN));
            }
            if !terms.is_fresh() {
                return Err(error("session", "must be fresh on a prepared offer"));
            }
            if !matches!(
                terms.agent_memory,
                Some(AgentMemory::None | AgentMemory::Read | AgentMemory::ReadWrite)
            ) {
                return Err(error(
                    "agentMemory",
                    "must be a prepared mode on a prepared offer",
                ));
            }
        } else if self.instruction.is_none() {
            return Err(error(
                "instruction",
                "is required unless the offer is prepared",
            ));
        }
        if self.coordinator.is_some()
            && (terms.preparation.is_some()
                || terms.home_access.is_some()
                || terms.native_sessions.is_some())
        {
            return Err(error("coordinator", "needs an ordinary writer offer"));
        }
        terms.check()
    }
}

record! {
    /// An offer whose task seals its input, its output or both.
    strict SealedOffer {
        /// Present exactly when the policy does not seal the input.
        instruction: Option<Instruction> = "instruction",
        sealing: TaskSealing = "sealing",
        sealed: Option<SealedInput> = "sealed",
        routine_ref: Option<RoutineRef> = "routineRef",
        ..terms: OfferTerms,
    }
}

impl Check for SealedOffer {
    fn check(&self) -> Result<(), PayloadError> {
        let terms = &self.terms;
        if terms.preparation.is_some() {
            return Err(error("preparation", "is never sealed"));
        }
        if self.routine_ref.is_some() && !terms.is_fresh() {
            return Err(error("routineRef", "needs a fresh session"));
        }
        terms.check()?;

        if !self.sealing.categories.contains(SealedCategory::TaskInput) {
            if self.routine_ref.is_some() {
                return Err(error("routineRef", "needs a task that seals its input"));
            }
            if self.sealed.is_some() {
                return Err(error("sealed", "needs a task that seals its input"));
            }
            if self.instruction.is_none() {
                return Err(error(
                    "instruction",
                    "is required when the input is not sealed",
                ));
            }
            return Ok(());
        }
        let Some(sealed) = &self.sealed else {
            return Err(error("sealed", "is required when the task seals its input"));
        };
        const ALSO_SEALED: &str = "must not travel beside its sealed form";
        if self.instruction.is_some() {
            return Err(error("instruction", ALSO_SEALED));
        }
        if terms.images.is_some() {
            return Err(error("images", ALSO_SEALED));
        }
        if sealed.scope.id != self.sealing.scope_id || sealed.scope.epoch != self.sealing.epoch {
            return Err(error("scope", "must be the scope and epoch of the task").at("sealed"));
        }
        Ok(())
    }
}

/// server -> installation: the one message that opens a task.
#[derive(Clone, Debug, PartialEq)]
#[allow(clippy::large_enum_variant)] // `TaskPayload` boxes it.
pub enum Offer {
    Plain(Checked<PlainOffer>),
    Sealed(Checked<SealedOffer>),
}

impl Offer {
    pub fn terms(&self) -> &OfferTerms {
        match self {
            Self::Plain(offer) => &offer.terms,
            Self::Sealed(offer) => &offer.terms,
        }
    }
}

impl Wire for Offer {
    fn read(json: Json) -> Result<Self> {
        let object = object(json)?;
        // `sealing` marks the sealed form: a task may seal only its output and have no `sealed`.
        if object.get("sealing").is_some() {
            Checked::read(Json::Object(object)).map(Self::Sealed)
        } else {
            Checked::read(Json::Object(object)).map(Self::Plain)
        }
    }

    fn write(&self) -> Json {
        match self {
            Self::Plain(offer) => offer.write(),
            Self::Sealed(offer) => offer.write(),
        }
    }
}
