//! `agent.input.preparation`. It carries no tools and no runtime identity, which only the device
//! can observe. Every object is strict, because it is control data.

use super::common::{AgentRef, BlobRef, ContentHash, OpaqueId, Timestamp, ToolsetId, Uuid};
use super::format::{bytes, length, matches};
use super::json::{Json, Number, Object, array_index};
use super::offer::TerminalProjection;
use super::schema::{
    Check, Checked, Count, Int, List, Nullable, PayloadError, Positive, Result, SafeInteger,
    UniqueList, Wire, closed, object, record, text,
};
use super::sealed::error;
use crate::scalar::{has_control, is_digest};
use indexmap::IndexMap;

fn is_tarball_integrity(text: &str) -> bool {
    let Some(rest) = text.strip_prefix("sha512-") else {
        return false;
    };
    let body = rest
        .strip_suffix("==")
        .or_else(|| rest.strip_suffix('='))
        .unwrap_or(rest);
    !body.is_empty()
        && body
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/'))
}

fn is_git_commit(text: &str) -> bool {
    text.len() == 40
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

text! {
    /// One line of opaque text, such as a base URL.
    OpaqueText = |text| {
        length(text, 1, 2048)?;
        matches(!has_control(text), "text without control characters")
    };
    /// The effort token of a provider for one thinking level.
    EffortToken = |text| {
        length(text, 1, 64)?;
        let valid = text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'));
        matches(valid, "letters, digits, `_` and `-`")
    };
    /// A context document of at most 64 KiB. A longer one travels as a blob.
    InlineContext = |text| bytes(text, 64 * 1024);
    /// 64 lowercase hexadecimal digits without a prefix.
    HexDigest = |text| matches(is_digest(text, ""), "64 lowercase hexadecimal digits");
    /// A full lowercase Git commit id.
    GitCommit = |text| matches(is_git_commit(text), "40 lowercase hexadecimal digits");
    /// Subresource integrity of an npm tarball (`sha512-...`).
    TarballIntegrity = |text| matches(is_tarball_integrity(text), "a `sha512-` base64 integrity");
    /// Optional reason text attached to counter coverage.
    CoverageReason = |text| length(text, 0, 512);
}

closed! {
    /// The memory mode of a preparation, which is never a default.
    PreparedMemory { None = "none", Read = "read", ReadWrite = "read-write", }
}
closed! { ModelApi { OpenaiCompletions = "openai-completions", } }
closed! { ModelInput { Text = "text", Image = "image", } }
closed! {
    MaxTokensField { MaxCompletionTokens = "max_completion_tokens", MaxTokens = "max_tokens", }
}
closed! {
    ThinkingFormat {
        Openai = "openai",
        Openrouter = "openrouter",
        Deepseek = "deepseek",
        Together = "together",
        Baseten = "baseten",
        Zai = "zai",
        Qwen = "qwen",
        ChatTemplate = "chat-template",
        QwenChatTemplate = "qwen-chat-template",
        StringThinking = "string-thinking",
        AntLing = "ant-ling",
    }
}
closed! { CacheRetention { None = "none", Short = "short", Long = "long", } }
closed! { ToolChoice { Auto = "auto", None = "none", } }
closed! {
    ThinkingLevel {
        Minimal = "minimal",
        Low = "low",
        Medium = "medium",
        High = "high",
        Xhigh = "xhigh",
        Max = "max",
    }
}

record! {
    strict ModelCost {
        input: Number = "input",
        output: Number = "output",
        cache_read: Number = "cacheRead",
        cache_write: Number = "cacheWrite",
    }
}

record! {
    /// All levels are present. `null` says that the model has no such level.
    strict ThinkingLevelMap {
        off: Nullable<EffortToken> = "off",
        minimal: Nullable<EffortToken> = "minimal",
        low: Nullable<EffortToken> = "low",
        medium: Nullable<EffortToken> = "medium",
        high: Nullable<EffortToken> = "high",
        xhigh: Nullable<EffortToken> = "xhigh",
        max: Nullable<EffortToken> = "max",
    }
}

record! {
    /// An absent flag is not `false`.
    strict ModelCompat {
        supports_store: Option<bool> = "supportsStore",
        supports_developer_role: Option<bool> = "supportsDeveloperRole",
        supports_reasoning_effort: Option<bool> = "supportsReasoningEffort",
        supports_usage_in_streaming: Option<bool> = "supportsUsageInStreaming",
        max_tokens_field: Option<MaxTokensField> = "maxTokensField",
        thinking_format: Option<ThinkingFormat> = "thinkingFormat",
        zai_tool_stream: Option<bool> = "zaiToolStream",
    }
}

record! {
    /// The exact model that the request compiles for.
    strict PreparationModel {
        id: OpaqueId = "id",
        name: OpaqueId = "name",
        api: ModelApi = "api",
        provider: OpaqueId = "provider",
        base_url: OpaqueText = "baseUrl",
        reasoning: bool = "reasoning",
        input: List<ModelInput, 1, 8> = "input",
        cost: ModelCost = "cost",
        context_window: Positive = "contextWindow",
        max_tokens: Positive = "maxTokens",
        thinking_level_map: Option<ThinkingLevelMap> = "thinkingLevelMap",
        compat: Option<ModelCompat> = "compat",
    }
}

record! {
    /// The options that change the request body.
    strict PreparationOptions {
        cache_retention: CacheRetention = "cacheRetention",
        max_tokens: Positive = "maxTokens",
        temperature: Option<Number> = "temperature",
        tool_choice: Option<ToolChoice> = "toolChoice",
        reasoning_effort: Option<ThinkingLevel> = "reasoningEffort",
    }
}

record! {
    strict PreparationSelection {
        model: PreparationModel = "model",
        options: PreparationOptions = "options",
    }
}

record! {
    /// The source snapshot of the Host, which the receipt repeats.
    strict PreparationSource {
        revision: OpaqueId = "revision",
        digest: OpaqueId = "digest",
    }
}

record! {
    strict CounterTarget {
        endpoint: OpaqueText = "endpoint",
        model_id: OpaqueId = "modelId",
    }
}

record! {
    /// The ruling of the Host on the parts of the request that its accounting already counts.
    strict AccountingPolicy {
        revision: OpaqueId = "revision",
        ruled_runtime: OpaqueId = "ruledRuntime",
        ruled_target: CounterTarget = "ruledTarget",
        ruled_residual_keys: List<OpaqueId, 0, 64> = "ruledResidualKeys",
    }
}

record! {
    strict InlineContextDocument {
        inline: InlineContext = "inline",
    }
}

record! {
    /// The device verifies the bytes against `contentHash`, not against what the store says.
    strict BlobContextDocument {
        blob_ref: BlobRef = "blobRef",
        content_hash: ContentHash = "contentHash",
    }
}

impl Check for BlobContextDocument {
    fn check(&self) -> Result<(), PayloadError> {
        if self.blob_ref.content_hash != self.content_hash {
            return Err(error("contentHash", "must equal `contentHash`").at("blobRef"));
        }
        Ok(())
    }
}

/// Where the context document of the Host is.
#[derive(Clone, Debug, PartialEq)]
pub enum ContextDocument {
    Inline(InlineContextDocument),
    Blob(Checked<BlobContextDocument>),
}

impl Wire for ContextDocument {
    fn read(json: Json) -> Result<Self> {
        let object = object(json)?;
        if object.get("inline").is_some() {
            InlineContextDocument::read(Json::Object(object)).map(Self::Inline)
        } else {
            Checked::read(Json::Object(object)).map(Self::Blob)
        }
    }

    fn write(&self) -> Json {
        match self {
            Self::Inline(document) => document.write(),
            Self::Blob(document) => document.write(),
        }
    }
}

record! {
    /// server -> installation: prepare one input. The tenant and the device come from the record of
    /// the device and never from here.
    strict InputPreparation {
        agent_memory: PreparedMemory = "agentMemory",
        request_id: Uuid = "requestId",
        agent_ref: AgentRef = "agentRef",
        profile_id: OpaqueId = "profileId",
        policy_revision: OpaqueId = "policyRevision",
        source: PreparationSource = "source",
        selection: PreparationSelection = "selection",
        deadline_at: Timestamp = "deadlineAt",
        context: ContextDocument = "context",
        required_toolsets: UniqueList<ToolsetId, 0, 17> = "requiredToolsets",
        accounting_policy_ref: Option<AccountingPolicy> = "accountingPolicyRef",
    }
}

closed! {
    /// Durable lifecycle state of one local preparation record.
    PreparationState {
        Reserved = "reserved",
        Counting = "counting",
        Prepared = "prepared",
        Cancelled = "cancelled",
        Failed = "failed",
        CounterInterrupted = "counter_interrupted",
    }
}

closed! {
    /// Why a preparation receipt is not ready. An empty list is the only thing that makes `ready`
    /// true.
    ReadinessReason {
        NotPrepared = "not_prepared",
        CounterInterrupted = "counter_interrupted",
        Cancelled = "cancelled",
        Failed = "failed",
        ArtifactExpired = "artifact_expired",
        CounterAuthorityNotProduction = "counter_authority_not_production",
        CounterCoverageIncomplete = "counter_coverage_incomplete",
        RequestContentNotText = "request_content_not_text",
        ProjectionUnknown = "projection_unknown",
        ResidualNotRuled = "residual_not_ruled",
        AccountingPolicyMissing = "accounting_policy_missing",
        AccountingPolicyInapplicable = "accounting_policy_inapplicable",
        RuntimeContractSuperseded = "runtime_contract_superseded",
    }
}

record! {
    /// The identity of a runtime that is an npm package closure.
    strict PackageRuntimeIdentity {
        package_name: OpaqueId = "packageName",
        package_version: OpaqueId = "packageVersion",
        tarball_integrity: TarballIntegrity = "tarballIntegrity",
        provenance_digest: HexDigest = "provenanceDigest",
        closure_digest: HexDigest = "closureDigest",
        upstream_commit: OpaqueId = "upstreamCommit",
        envelope_format: OpaqueId = "envelopeFormat",
        request_format: OpaqueId = "requestFormat",
        compiler_version: Count = "compilerVersion",
    }
}

record! {
    /// The identity of a runtime that is one program, such as `pi-runtime`.
    strict ProgramRuntimeIdentity {
        name: OpaqueId = "name",
        version: OpaqueId = "version",
        commit: GitCommit = "commit",
    }
}

/// Verified runtime identity reported by the device. Either an npm package closure or a single
/// program; a mix of fields from both forms is refused.
#[derive(Clone, Debug, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum RuntimeIdentity {
    Package(PackageRuntimeIdentity),
    Program(ProgramRuntimeIdentity),
}

impl RuntimeIdentity {
    const PACKAGE_KEYS: [&'static str; 9] = [
        "packageName",
        "packageVersion",
        "tarballIntegrity",
        "provenanceDigest",
        "closureDigest",
        "upstreamCommit",
        "envelopeFormat",
        "requestFormat",
        "compilerVersion",
    ];
    const PROGRAM_KEYS: [&'static str; 3] = ["name", "version", "commit"];
}

impl Wire for RuntimeIdentity {
    fn read(json: Json) -> Result<Self> {
        let object = object(json)?;
        let package = Self::PACKAGE_KEYS
            .into_iter()
            .filter(|key| object.get(key).is_some())
            .count();
        let program = Self::PROGRAM_KEYS
            .into_iter()
            .filter(|key| object.get(key).is_some())
            .count();
        if program > package {
            ProgramRuntimeIdentity::read(Json::Object(object)).map(Self::Program)
        } else {
            PackageRuntimeIdentity::read(Json::Object(object)).map(Self::Package)
        }
    }

    fn write(&self) -> Json {
        match self {
            Self::Package(identity) => identity.write(),
            Self::Program(identity) => identity.write(),
        }
    }
}

closed! {
    CounterAuthority {
        Provider = "provider",
        TestFixture = "test_fixture",
    }
}

record! {
    strict CounterCoverage {
        covered: bool = "covered",
        reason: Option<CoverageReason> = "reason",
    }
}

/// Usage fields reported by a counter provider, in JavaScript key order.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct UsageFields(IndexMap<OpaqueId, Number>);

impl UsageFields {
    pub fn new(entries: impl IntoIterator<Item = (OpaqueId, Number)>) -> Self {
        let mut map: IndexMap<OpaqueId, Number> = entries.into_iter().collect();
        if map.keys().any(|key| array_index(key.as_str()).is_some()) {
            map.sort_by_key(|key, _| array_index(key.as_str()).unwrap_or(u32::MAX));
        }
        Self(map)
    }

    pub fn get(&self, key: &str) -> Option<Number> {
        self.0
            .iter()
            .find(|(existing, _)| existing.as_str() == key)
            .map(|(_, value)| *value)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&OpaqueId, Number)> {
        self.0.iter().map(|(key, value)| (key, *value))
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl Wire for UsageFields {
    fn read(json: Json) -> Result<Self> {
        let object = object(json)?;
        let mut entries = Vec::new();
        for (key, value) in object.iter() {
            let parsed_key = OpaqueId::new(key).map_err(|error| error.at(key))?;
            let parsed_value = Number::read(value.clone()).map_err(|error| error.at(key))?;
            entries.push((parsed_key, parsed_value));
        }
        Ok(Self::new(entries))
    }

    fn write(&self) -> Json {
        let object: Object = self
            .0
            .iter()
            .map(|(key, value)| (key.as_str().to_owned(), value.write()))
            .collect();
        Json::Object(object)
    }
}

record! {
    strict CounterProviderAssertion {
        http_status: SafeInteger = "httpStatus",
        usage_fields: UsageFields = "usageFields",
        response_digest: OpaqueId = "responseDigest",
    }
}

record! {
    strict CounterProviderEvidence {
        projection_digest: HexDigest = "projectionDigest",
        endpoint: OpaqueText = "endpoint",
        model_id: OpaqueId = "modelId",
        asserted: CounterProviderAssertion = "asserted",
    }
}

record! {
    strict CounterEvidence {
        method: OpaqueId = "method",
        method_version: OpaqueId = "methodVersion",
        authority: CounterAuthority = "authority",
        value: Count = "value",
        coverage: CounterCoverage = "coverage",
        provider_evidence: CounterProviderEvidence = "providerEvidence",
        target: CounterTarget = "target",
        called_at: Timestamp = "calledAt",
        completed_at: Timestamp = "completedAt",
    }
}

closed! {
    ResidualValueClass {
        Constant = "constant",
        Boolean = "boolean",
        BoundedInteger = "bounded_integer",
        BoundedNumber = "bounded_number",
        FiniteNumber = "finite_number",
        ClosedEnum = "closed_enum",
        NonemptyString = "nonempty_string",
        ObjectShape = "object_shape",
    }
}

record! {
    strict ResidualKey {
        key: OpaqueId = "key",
        value_class: ResidualValueClass = "valueClass",
    }
}

closed! {
    ProjectionKind {
        ContentComplete = "content_complete",
        Unknown = "unknown",
    }
}

record! {
    strict PreparationProjection {
        version: Int<3, 3> = "version",
        kind: ProjectionKind = "kind",
        digest: HexDigest = "digest",
    }
}

record! {
    strict ArtifactSummary {
        request_digest: OpaqueId = "requestDigest",
        envelope_digest: OpaqueId = "envelopeDigest",
        tool_manifest_digest: OpaqueId = "toolManifestDigest",
        request_bytes: Count = "requestBytes",
        projection_bytes: Count = "projectionBytes",
        projection: PreparationProjection = "projection",
        residual: List<ResidualKey, 0, 64> = "residual",
        observation_digest: OpaqueId = "observationDigest",
        tool_binding_digest: OpaqueId = "toolBindingDigest",
        tool_names: Vec<OpaqueId> = "toolNames",
    }
}

record! {
    /// Immutable binding carried by a preparation receipt.
    strict ReceiptBinding {
        terminal_projection: Option<TerminalProjection> = "terminalProjection",
        agent_memory: PreparedMemory = "agentMemory",
        scope_id: OpaqueId = "scopeId",
        device_id: OpaqueId = "deviceId",
        agent_ref: OpaqueId = "agentRef",
        profile_id: OpaqueId = "profileId",
        profile_revision: OpaqueId = "profileRevision",
        source: PreparationSource = "source",
        target: CounterTarget = "target",
        policy_revision: OpaqueId = "policyRevision",
        runtime: RuntimeIdentity = "runtime",
        request_digest: OpaqueId = "requestDigest",
        accounting_policy_ref: Option<AccountingPolicy> = "accountingPolicyRef",
    }
}

record! {
    /// Receipt summary reported by a device after preparing an input.
    strict PreparationReceipt {
        reference: OpaqueId = "reference",
        state: PreparationState = "state",
        binding: ReceiptBinding = "binding",
        artifact: Option<ArtifactSummary> = "artifact",
        counter: Option<CounterEvidence> = "counter",
        ready: bool = "ready",
        readiness_reasons: List<ReadinessReason, 0, 16> = "readinessReasons",
        detail: Option<OpaqueId> = "detail",
        artifact_expires_at: Timestamp = "artifactExpiresAt",
    }
}

impl Check for PreparationReceipt {
    fn check(&self) -> Result<(), PayloadError> {
        if self.ready != self.readiness_reasons.is_empty() {
            return Err(error(
                "ready",
                "must be true exactly when `readinessReasons` is empty",
            ));
        }
        Ok(())
    }
}

closed! {
    /// Typed refusal reported when a device declines to prepare an input.
    PreparationRejectionReason {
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
    }
}
