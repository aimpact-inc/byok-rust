//! The terminals of a task: `task.complete`, `task.fail` and `task.cancelled`.

use super::common::{
    AgentRef, BlobRef, ClaimedExecutor, ClientVersion, ContentHash, HomeProfileRevision, ModelName,
    OpaqueId, RuntimeId, UtcMilliseconds, UtcTimestamp, Uuid,
};
use super::event::OpenObject;
use super::failure_reason::FailureReason;
use super::format::{length, matches};
use super::json::Json;
use super::lifecycle::sealable;
use super::schema::{
    Check, Checked, Count, FreeJson, Int, List, PayloadError, Result, Rule, True,
    UnrecognizedToken, Wire, closed, object, record, tagged, text,
};
use super::sealed::{SealedOutput, error};

pub type TokenCount = Int<0, 1_000_000_000>;

text! {
    ProviderName = |text| length(text, 1, 160);
    ChangedPath = |text| {
        length(text, 1, 1024)?;
        matches(!text.contains('\0'), "text without NUL")
    };
}

/// One JSON value that the task produced for the product. It keeps the received key order, because
/// the size limit and the hash of a stored terminal use the `JSON.stringify` text.
#[derive(Clone, Debug, PartialEq)]
pub struct ResultDocument(FreeJson<1>);

impl ResultDocument {
    const MAX_BYTES: usize = 1_048_576;

    pub fn new(document: Json) -> Result<Self, PayloadError> {
        let document = FreeJson::new(document)?;
        if document.json().to_text().len() > Self::MAX_BYTES {
            return Err(Rule::Bytes(Self::MAX_BYTES).into());
        }
        Ok(Self(document))
    }

    pub fn json(&self) -> &Json {
        self.0.json()
    }
}

impl Wire for ResultDocument {
    fn read(json: Json) -> Result<Self> {
        Self::new(json)
    }

    fn write(&self) -> Json {
        self.0.write()
    }
}

closed! { UsageScope { Root = "root", Subagent = "subagent", } }
closed! { StepGranularity { Step = "step", TurnAggregate = "turn_aggregate", } }

record! {
    strict UsageStep {
        scope: UsageScope = "scope",
        model: Option<ModelName> = "model",
        input_tokens: Option<TokenCount> = "inputTokens",
        cached_input_tokens: Option<TokenCount> = "cachedInputTokens",
        cache_write_input_tokens: Option<TokenCount> = "cacheWriteInputTokens",
        output_tokens: Option<TokenCount> = "outputTokens",
        reasoning_tokens: Option<TokenCount> = "reasoningTokens",
        total_tokens: Option<TokenCount> = "totalTokens",
    }
}

record! {
    /// What the runtime reported about its inference. It is telemetry and not a bill.
    strip InferenceUsage {
        runtime: RuntimeId = "runtime",
        provider: Option<ProviderName> = "provider",
        model: Option<ModelName> = "model",
        prompt_tokens: Option<TokenCount> = "promptTokens",
        completion_tokens: Option<TokenCount> = "completionTokens",
        cached_input_tokens: Option<TokenCount> = "cachedInputTokens",
        reasoning_tokens: Option<TokenCount> = "reasoningTokens",
        step_granularity: Option<StepGranularity> = "stepGranularity",
        steps: Option<List<UsageStep, 0, 256>> = "steps",
        steps_truncated: Option<True> = "stepsTruncated",
        duration_ms: Option<Int<0, 604_800_000>> = "durationMs",
        client_version: ClientVersion = "clientVersion",
        reported_at: UtcMilliseconds = "reportedAt",
    }
}

impl InferenceUsage {
    /// All tokens of the task, `None` when the runtime told no number. The totals beside the steps
    /// are those of the last request only.
    pub fn tokens(&self) -> Option<u64> {
        // Wire v9 keeps the count of each runtime: only Claude counts its input without the cache.
        let is_without_cache = match self.runtime {
            RuntimeId::Claude => true,
            RuntimeId::Pi | RuntimeId::Codex | RuntimeId::Agy => false,
        };
        let sum = |input, cache: [Option<TokenCount>; 2], output| {
            let cache = cache.into_iter().filter(|_| is_without_cache);
            total(cache.chain([input, output]))
        };
        let steps = self.steps.iter().flat_map(|steps| steps.iter());
        let steps = steps.map(|step| {
            let cache = [step.cached_input_tokens, step.cache_write_input_tokens];
            let whole = total([step.total_tokens]);
            whole.or_else(|| sum(step.input_tokens, cache, step.output_tokens))
        });
        let steps = steps.flatten().reduce(u64::saturating_add);
        let cache = [self.cached_input_tokens, None];
        steps.or_else(|| sum(self.prompt_tokens, cache, self.completion_tokens))
    }
}

/// `None` when none of the numbers is there.
fn total(counts: impl IntoIterator<Item = Option<TokenCount>>) -> Option<u64> {
    let counts = counts.into_iter().flatten();
    let counts = counts.map(|count| count.get().unsigned_abs());
    counts.reduce(u64::saturating_add)
}

record! {
    /// The prompt sizes of a prepared execution, bound to the frozen request that it ran.
    strict PreparedObservation {
        request_digest: OpaqueId = "requestDigest",
        initial_prompt_tokens: TokenCount = "initialPromptTokens",
        max_prompt_tokens: TokenCount = "maxPromptTokens",
    }
}

impl Check for PreparedObservation {
    fn check(&self) -> Result<(), PayloadError> {
        if self.max_prompt_tokens < self.initial_prompt_tokens {
            return Err(error(
                "maxPromptTokens",
                "must not be below `initialPromptTokens`",
            ));
        }
        Ok(())
    }
}

record! {
    /// The Agent home projection that the task ran with.
    strict HomeProjection {
        profile_revision: HomeProfileRevision = "profileRevision",
        projection_hash: ContentHash = "projectionHash",
    }
}

pub type ChangedPaths = List<ChangedPath, 1, 512>;

tagged! {
    /// Whether the memory files changed while a reader ran.
    strict MemoryChange by "outcome" {
        Unchanged = "unchanged" {}
        /// No writer overlapped this reader.
        ReaderAttributed = "reader-attributed" {
            paths: ChangedPaths = "paths",
        }
        /// A writer overlapped this reader, so the change has no single source.
        Unattributed = "unattributed" {
            paths: ChangedPaths = "paths",
        }
        Unmeasured = "unmeasured" {}
    }
}

record! {
    strict ResidentMemoryOverLimit {
        byte_count: Count = "byteCount",
    }
}

record! {
    /// What every terminal may say about the Agent of the task.
    group AgentEvidence {
        agent_ref: Option<AgentRef> = "agentRef",
        home_projection: Option<HomeProjection> = "agentHomeProjection",
        memory_change: Option<MemoryChange> = "agentHomeMemoryChange",
        resident_memory_over_limit: Option<ResidentMemoryOverLimit> = "residentMemoryOverLimit",
    }
}

record! {
    strip PlainComplete {
        executor: ClaimedExecutor = "executor",
        /// The text of the whole run.
        summary: String = "summary",
        /// The closing reply alone.
        final_message: Option<String> = "finalMessage",
        session_ref: String = "sessionRef",
        artifact_refs: Option<Vec<BlobRef>> = "artifactRefs",
        document: Option<ResultDocument> = "document",
        usage: Option<InferenceUsage> = "usage",
        prepared_observation: Option<Checked<PreparedObservation>> = "preparedObservation",
        evidence: AgentEvidence = ..,
    }
}

record! {
    strict SealedComplete {
        sealed: SealedOutput = "sealed",
        executor: ClaimedExecutor = "executor",
        session_ref: String = "sessionRef",
        usage: Option<InferenceUsage> = "usage",
        evidence: AgentEvidence = ..,
    }
}

closed! {
    /// The failure classes that a runtime reports, except `quota`, which has details.
    RuntimeFailure {
        Auth = "auth",
        RateLimited = "rate_limited",
        Billing = "billing",
        ModelUnavailable = "model_unavailable",
        InputTooLarge = "input_too_large",
        InvalidRequest = "invalid_request",
        Overloaded = "overloaded",
        Provider = "provider",
        RuntimeExited = "runtime_exited",
        LimitReached = "limit_reached",
        OutputSchema = "output_schema",
        /// The runtime gave no structured evidence.
        Unknown = "unknown",
    }
}

closed! {
    /// Why the memory of an Agent home kept a claimed task from starting.
    MemoryStartRefusal {
        ResidentOverLimit = "agent_memory_resident_over_limit",
        ResidentMultipleLinks = "agent_memory_resident_multiple_links",
        ResidentNotRegularFile = "agent_memory_resident_not_regular_file",
        ResidentNotUtf8 = "agent_memory_resident_not_utf8",
        SnapshotOverFileLimit = "agent_memory_snapshot_over_file_limit",
        SnapshotOverByteLimit = "agent_memory_snapshot_over_byte_limit",
        SnapshotRefused = "agent_memory_snapshot_refused",
    }
}

closed! { QuotaScope { Account = "account", Model = "model", } }

record! {
    /// A quota limit, with what the runtime reported about it.
    strict Quota {
        resets_at: Option<UtcTimestamp> = "resetsAt",
        scope: Option<QuotaScope> = "scope",
    }
}

/// The machine-readable failure of a `task.fail`.
#[derive(Clone, Debug, PartialEq)]
pub enum TaskFailure {
    Quota(Quota),
    Runtime(RuntimeFailure),
    MemoryStart(MemoryStartRefusal),
    /// A class that a newer device added, with every field beside it.
    Unrecognized(UnrecognizedFailure),
}

/// Only decoding makes one, so its class is well-formed and unknown to this version.
#[derive(Clone, Debug, PartialEq)]
pub struct UnrecognizedFailure {
    class: UnrecognizedToken,
    object: OpenObject,
}

impl UnrecognizedFailure {
    pub fn class(&self) -> &UnrecognizedToken {
        &self.class
    }

    pub fn object(&self) -> &OpenObject {
        &self.object
    }
}

record! {
    strict FailureClass {
        class: String = "class",
    }
}

impl Wire for TaskFailure {
    fn read(json: Json) -> Result<Self> {
        let mut object = object(json)?;
        let class = match object.get("class") {
            Some(value) => String::read(value.clone()),
            None => Err(Rule::Missing.into()),
        }
        .map_err(|error: PayloadError| error.at("class"))?;
        let known = RuntimeFailure::new(&class)
            .map(Self::Runtime)
            .or_else(|_| MemoryStartRefusal::new(&class).map(Self::MemoryStart));
        if class == "quota" {
            object.take("class");
            Quota::read(Json::Object(object)).map(Self::Quota)
        } else if let Ok(known) = known {
            FailureClass::read(Json::Object(object)).map(|_| known)
        } else {
            let class = UnrecognizedToken::new(&class).map_err(|error| error.at("class"))?;
            let object = OpenObject::new("class", object);
            Ok(Self::Unrecognized(UnrecognizedFailure { class, object }))
        }
    }

    fn write(&self) -> Json {
        let class = |class: &str| Json::String(class.to_owned());
        let mut object = super::json::Object::default();
        match self {
            Self::Unrecognized(failure) => return failure.object.write(),
            Self::Runtime(failure) => object.put("class", class(failure.as_str())),
            Self::MemoryStart(refusal) => object.put("class", class(refusal.as_str())),
            Self::Quota(quota) => {
                object.put("class", class("quota"));
                super::schema::Fields::put(quota, &mut object);
            }
        }
        Json::Object(object)
    }
}

closed! { RecoveryKind { DaemonInterrupted = "daemon_interrupted", } }

record! {
    /// The device was interrupted while it held this offer. It does not say that a claim exists.
    strict Recovery {
        kind: RecoveryKind = "kind",
        offer_id: Uuid = "offerId",
    }
}

record! {
    strip PlainFail {
        recovery: Option<Recovery> = "recovery",
        /// Absent when the task failed before a claim.
        executor: Option<ClaimedExecutor> = "executor",
        reason: FailureReason = "reason",
        retryable: Option<bool> = "retryable",
        failure: Option<TaskFailure> = "failure",
        usage: Option<InferenceUsage> = "usage",
        prepared_observation: Option<Checked<PreparedObservation>> = "preparedObservation",
        evidence: AgentEvidence = ..,
    }
}

record! {
    strict SealedFail {
        sealed: SealedOutput = "sealed",
        recovery: Option<Recovery> = "recovery",
        executor: Option<ClaimedExecutor> = "executor",
        retryable: Option<bool> = "retryable",
        failure: Option<TaskFailure> = "failure",
        usage: Option<InferenceUsage> = "usage",
        evidence: AgentEvidence = ..,
    }
}

record! {
    strip PlainCancelled {
        executor: Option<ClaimedExecutor> = "executor",
        reason: Option<String> = "reason",
        usage: Option<InferenceUsage> = "usage",
        evidence: AgentEvidence = ..,
    }
}

record! {
    strict SealedCancelled {
        sealed: SealedOutput = "sealed",
        executor: Option<ClaimedExecutor> = "executor",
        usage: Option<InferenceUsage> = "usage",
        evidence: AgentEvidence = ..,
    }
}

sealable! {
    /// installation -> server: the task finished.
    Complete = PlainComplete | SealedComplete;
    /// installation -> server: the task failed.
    Fail = PlainFail | SealedFail;
    /// installation -> server: the task stopped on purpose.
    Cancelled = PlainCancelled | SealedCancelled;
}
