//! `ADR-0015` pre-send input preparation, receipt upload, replay, expiry, and atomic offer pinning.
//!
//! Only one preparation computes at a time. The record and its fixed completion payload are written
//! to the device [`Journal`] before `PUT /byok/input-preparations/:requestId/completion` is sent,
//! and pinning happens in the same SQLite transaction that records the offer's claim.

use crate::connection::Session;
use crate::executions::{Declined, Refusal};
use crate::gateway::{Gateway, Limits, Listed, Serving, listed};
use crate::home::Homes;
use crate::http::{Ask, Request};
use crate::mailbox::Lost;
use crate::runtimes::Runtimes;
use crate::toolsets::Toolsets;
use async_trait::async_trait;
use base16ct::lower::encode_string as hex;
use byok_kernel::preparation::{
    ExpireDecision, HostReply, HostReplyDecision, PinDecision, PinExpectation, PreparationRefusal,
    PreparedArtifact, RecordDecision, StoredPreparationOutcome, can_prune, decide_expire,
    decide_host_reply, decide_pin, decide_record,
};
use byok_kernel::{AgentId, AttemptId, Digest};
use byok_runtime::{
    CacheRetention as RuntimeCacheRetention, PrepareInput, PreparedHistoryMessage, PreparedLaunch,
    PreparedOutput, PreparedReasoning, PreparedRole, Protocol, Provider,
};
use byok_store::{Journal, PreparationEntry, StoreError};
use byok_wire::v9::common::{AgentRef, OpaqueId, Timestamp, Uuid};
use byok_wire::v9::http::{Body as _, InputPreparationCompletionRequest, InputPreparationReadback};
use byok_wire::v9::input_preparation::{
    ArtifactSummary, CacheRetention, ContextDocument, GitCommit, HexDigest, InputPreparation,
    ModelApi, ModelInput, PreparationProjection, PreparationReceipt, PreparationRejectionReason,
    PreparationState, PreparedMemory, ProgramRuntimeIdentity, ProjectionKind, ReadinessReason,
    RuntimeIdentity,
};
use byok_wire::v9::lifecycle::DeclineCode;
use byok_wire::v9::offer::{ExecutionTarget, HarnessSelection, PreparationBinding};
use byok_wire::v9::{Checked, Count, Int, List, date_time};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;
use url::{Host, Url};

/// Capability advertised in `conn.hello` when the device handles `agent.input.preparation`.
pub const INPUT_PREPARATION_CAPABILITY: &str = "agent-input-preparation-v9";
/// Default device cap for how long an unpinned preparation artifact stays valid.
pub const DEFAULT_ARTIFACT_TTL: Duration = Duration::from_secs(15 * 60);

const UPLOAD_DEADLINE: Duration = Duration::from_secs(30);
const MOST_ANSWER_BYTES: usize = 64 * 1024;
const MAX_INLINE_MESSAGES: usize = 1024;

/// Host receipt upload and readback surface (`ADR-0015` Decision 4).
#[async_trait]
pub trait PreparationReceipts: Send + Sync {
    async fn complete(
        &self,
        request: &InputPreparationCompletionRequest,
    ) -> Result<(), PreparationUploadError>;

    async fn readback(
        &self,
        request_id: &str,
        agent_ref: &AgentRef,
    ) -> Result<InputPreparationReadback, PreparationUploadError>;
}

/// Optional product-level verification run before computing a preparation (`ADR-0015` Decision 7).
#[async_trait]
pub trait SourceVerifier: Send + Sync {
    /// Returns `Ok(true)` to proceed, `Ok(false)` to reject as `authority_unavailable`, or `Err`
    /// to fail closed (never treated as allowed).
    async fn verify(&self, push: &InputPreparation) -> Result<bool, String>;
}

#[derive(Debug, thiserror::Error)]
pub enum PreparationUploadError {
    /// Non-2xx reply; `code` is `Some` only when the Host returned a JSON `{ "error": "..." }` code.
    #[error("the Host refused the preparation completion (status {status})")]
    Refused { status: u16, code: Option<String> },
    #[error("the preparation completion could not reach the Host: {0}")]
    Unavailable(String),
}

#[derive(Debug, thiserror::Error)]
pub enum PreparationError {
    #[error("the Host has not settled the preparation completion yet: {0}")]
    Unavailable(String),
    #[error("the preparation journal could not be accessed: {0}")]
    Store(#[from] StoreError),
    #[error("the preparation record could not be encoded: {0}")]
    Codec(String),
}

/// Decoded and persisted inline context reused when launching a prepared `task.offer`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredContext {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<PreparedReasoning>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    pub system_prompt: String,
    pub history: Vec<PreparedHistoryMessage>,
    pub prompt: String,
    pub provider: Provider,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executable_sha256: Option<String>,
}

/// Everything admission needs after pinning a preparation record.
#[derive(Clone, Debug)]
pub(crate) struct PinnedPreparation {
    pub effort: Option<String>,
    pub entry: PreparationEntry,
    pub launch: PreparedLaunch,
    pub system_prompt: String,
    pub prompt: String,
    pub provider: Provider,
    #[allow(dead_code)]
    pub artifact: PreparedArtifact,
}

#[derive(Clone)]
pub struct Preparations {
    device_id: String,
    journal: Arc<dyn Journal>,
    receipts: Arc<dyn PreparationReceipts>,
    runtimes: Runtimes,
    homes: Arc<Homes>,
    env: BTreeMap<OsString, OsString>,
    toolsets: Option<Toolsets>,
    verifier: Option<Arc<dyn SourceVerifier>>,
    artifact_ttl: Duration,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    scratch_root: PathBuf,
    records_root: PathBuf,
    serialize: Arc<Mutex<()>>,
}

impl fmt::Debug for Preparations {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Preparations").finish_non_exhaustive()
    }
}

impl Preparations {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        device_id: String,
        journal: Arc<dyn Journal>,
        receipts: Arc<dyn PreparationReceipts>,
        runtimes: Runtimes,
        homes: &Homes,
        env: BTreeMap<OsString, OsString>,
        scratch_root: PathBuf,
        records_root: PathBuf,
    ) -> Self {
        Self {
            device_id,
            journal,
            receipts,
            runtimes,
            homes: Arc::new(homes.share()),
            env,
            toolsets: None,
            verifier: None,
            artifact_ttl: DEFAULT_ARTIFACT_TTL,
            clock: Arc::new(|| {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64
            }),
            scratch_root,
            records_root,
            serialize: Arc::new(Mutex::new(())),
        }
    }

    pub fn with_toolsets(mut self, toolsets: Toolsets) -> Self {
        self.toolsets = Some(toolsets);
        self
    }

    pub fn with_verifier(mut self, verifier: Arc<dyn SourceVerifier>) -> Self {
        self.verifier = Some(verifier);
        self
    }

    pub fn with_artifact_ttl(mut self, ttl: Duration) -> Self {
        self.artifact_ttl = ttl;
        self
    }

    pub fn with_clock(mut self, clock: Arc<dyn Fn() -> u64 + Send + Sync>) -> Self {
        self.clock = clock;
        self
    }

    pub(crate) fn now_ms(&self) -> u64 {
        (self.clock)()
    }

    /// Processes one `agent.input.preparation` request: serializes computation, persists the fixed
    /// record and completion payload before uploading, and settles only on acceptance or permanent
    /// Host error codes (`ADR-0015` Decisions 3, 4, 7, 9).
    pub async fn take(&self, push: InputPreparation) -> Result<(), PreparationError> {
        let _guard = self.serialize.lock().await;
        let now = self.now_ms();
        let request_id = push.request_id.as_str().to_owned();
        let incoming_digest = digest_incoming(&push)?;
        let deadline_at = parse_rfc3339_ms(push.deadline_at.as_str()).unwrap_or(0);

        if let Some(existing) = self.journal.load_preparation(&request_id).await? {
            if existing.record.incoming_digest != incoming_digest {
                let conflict =
                    rejected_completion(&push, PreparationRejectionReason::RequestConflict);
                return self.send_conflict_without_overwriting(&conflict).await;
            }
            return self.upload_and_settle(existing).await;
        }

        if let Some(verifier) = &self.verifier {
            match verifier.verify(&push).await {
                Ok(true) => {}
                Ok(false) | Err(_) => {
                    return self
                        .record_and_upload_rejection(
                            &push,
                            incoming_digest,
                            deadline_at,
                            now,
                            PreparationRejectionReason::AuthorityUnavailable,
                        )
                        .await;
                }
            }
        }

        if deadline_at <= now {
            return self
                .record_and_upload_rejection(
                    &push,
                    incoming_digest,
                    deadline_at,
                    now,
                    PreparationRejectionReason::DeadlineElapsed,
                )
                .await;
        }

        let context = match validate_and_parse(&push) {
            Ok(context) => context,
            Err(reason) => {
                return self
                    .record_and_upload_rejection(&push, incoming_digest, deadline_at, now, reason)
                    .await;
            }
        };

        let Some(candidate) = self.runtimes.preparer_for("pi").cloned() else {
            return self
                .record_and_upload_rejection(
                    &push,
                    incoming_digest,
                    deadline_at,
                    now,
                    PreparationRejectionReason::InputPreparationUnconfigured,
                )
                .await;
        };

        if push.selection.options.reasoning_effort.is_some()
            && !candidate.runtime.descriptor().effort
        {
            return self
                .record_and_upload_rejection(
                    &push,
                    incoming_digest,
                    deadline_at,
                    now,
                    PreparationRejectionReason::UnsupportedInput,
                )
                .await;
        }
        let provider = match provider_from_selection(&push) {
            Ok(provider) => provider,
            Err(reason) => {
                return self
                    .record_and_upload_rejection(&push, incoming_digest, deadline_at, now, reason)
                    .await;
            }
        };

        let work_dir = self.scratch_root.join(format!("prepare-{request_id}"));
        let scratch = work_dir.join("scratch");
        if let Err(error) = fs::create_dir_all(&scratch) {
            return self
                .record_and_upload_rejection(
                    &push,
                    incoming_digest,
                    deadline_at,
                    now,
                    PreparationRejectionReason::DurableWriteFailed,
                )
                .await
                .map_err(|_| PreparationError::Codec(error.to_string()));
        }

        let tool_ids = push.required_toolsets.to_vec();
        let attempt_stub = match AttemptId::new(format!("prepare-{request_id}")) {
            Ok(id) => id,
            Err(error) => {
                let _ = fs::remove_dir_all(&work_dir);
                return Err(PreparationError::Codec(error.to_string()));
            }
        };
        let (task_tools, servings, listed_tools) = match self
            .open_prepare_tools(&tool_ids, &attempt_stub, &push.agent_ref, &scratch)
            .await
        {
            Ok(opened) => opened,
            Err(reason) => {
                let _ = fs::remove_dir_all(&work_dir);
                return self
                    .record_and_upload_rejection(&push, incoming_digest, deadline_at, now, reason)
                    .await;
            }
        };

        let (tool_names, tool_manifest_digest) = match tool_surface(&listed_tools) {
            Ok(surface) => surface,
            Err(_) => {
                close_prepare_tools(servings, task_tools).await;
                let _ = fs::remove_dir_all(&work_dir);
                return self
                    .record_and_upload_rejection(
                        &push,
                        incoming_digest,
                        deadline_at,
                        now,
                        PreparationRejectionReason::ToolsetsUnobservable,
                    )
                    .await;
            }
        };

        let session_id = uuid::Uuid::new_v4().to_string();
        let mcp_servers = servings
            .iter()
            .map(|serving| serving.address().clone())
            .collect();
        let effort = push
            .selection
            .options
            .reasoning_effort
            .map(|level| level.as_str().to_owned());
        let input = PrepareInput {
            reasoning: context.reasoning.clone(),
            effort: effort.clone(),
            cwd: scratch.clone(),
            scratch: scratch.clone(),
            records: self.records_root.clone(),
            env: self.env.clone(),
            executable: candidate.executable.clone(),
            instructions: Some(context.system_prompt.clone()),
            provider: provider.clone(),
            mcp_servers,
            images: false,
            session_id: session_id.clone(),
            history: context.history.clone(),
            prompt: context.prompt.clone(),
            hide_built_in_tools: true,
        };
        let prepared = candidate.runtime.prepare(input).await;
        close_prepare_tools(servings, task_tools).await;
        let executable_sha256 = candidate
            .executable
            .as_deref()
            .and_then(|path| sha256_file(path).ok());
        let _ = fs::remove_dir_all(&work_dir);

        let output = match prepared {
            Ok(output) => output,
            Err(_) => {
                return self
                    .record_and_upload_rejection(
                        &push,
                        incoming_digest,
                        deadline_at,
                        now,
                        PreparationRejectionReason::RuntimeIdentityUnavailable,
                    )
                    .await;
            }
        };

        // Ensure the runtime saw the exact tool set exposed by the device gateway.
        let mut reported_names = output.tool_names.clone();
        reported_names.sort();
        if reported_names != tool_names {
            return self
                .record_and_upload_rejection(
                    &push,
                    incoming_digest,
                    deadline_at,
                    now,
                    PreparationRejectionReason::ObservationDrift,
                )
                .await;
        }

        let stored_context = StoredContext {
            reasoning: context.reasoning,
            effort,
            system_prompt: context.system_prompt,
            history: context.history,
            prompt: context.prompt,
            provider: provider.clone(),
            executable_sha256,
        };
        let ttl_ms = u64::try_from(self.artifact_ttl.as_millis()).unwrap_or(u64::MAX);
        let expires_at = now.saturating_add(ttl_ms).min(deadline_at);
        let reference = format!("prep-{}", uuid::Uuid::new_v4());
        let (outcome, completion) = match build_prepared_completion(
            &self.device_id,
            &push,
            &incoming_digest,
            &reference,
            &session_id,
            &provider,
            &output,
            &tool_names,
            &tool_manifest_digest,
            expires_at,
        ) {
            Ok(built) => built,
            Err(reason) => {
                return self
                    .record_and_upload_rejection(&push, incoming_digest, deadline_at, now, reason)
                    .await;
            }
        };

        let RecordDecision::Commit(record) = decide_record(
            None,
            request_id,
            incoming_digest,
            deadline_at,
            expires_at,
            outcome,
            now,
        ) else {
            return Err(PreparationError::Codec(
                "record could not be committed".into(),
            ));
        };
        let entry = PreparationEntry {
            record,
            completion: completion.encode(),
            context: Some(
                serde_json::to_string(&stored_context)
                    .map_err(|error| PreparationError::Codec(error.to_string()))?,
            ),
        };
        self.journal.commit_preparation(&entry).await?;
        self.upload_and_settle(entry).await
    }

    /// Replays unsettled completions, expires stale unpinned records (dropping stored context), and
    /// prunes expired host-settled rows past their Host `deadlineAt`.
    pub async fn recover_and_clean(&self) -> Result<(), PreparationError> {
        let now = self.now_ms();
        let records = self.journal.preparations().await?;
        let mut to_remove = Vec::new();
        for record in records {
            if can_prune(&record, now) {
                to_remove.push(record.request_id);
                continue;
            }
            let Some(mut entry) = self.journal.load_preparation(&record.request_id).await? else {
                continue;
            };
            if let ExpireDecision::Commit(expired) = decide_expire(&entry.record, now) {
                entry.record = expired;
                entry.context = None;
                self.journal.commit_preparation(&entry).await?;
            }
            if !entry.record.host_settled() {
                let _ = self.upload_and_settle(entry).await;
            }
        }
        if !to_remove.is_empty() {
            self.journal.remove_preparations(&to_remove).await?;
        }
        Ok(())
    }

    /// Verifies every `ADR-0015` Decision 6 binding field and returns the updated `Pinned` record
    /// ready for atomic commit via [`Journal::commit_with_preparation`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn prepare_pin(
        &self,
        attempt: &AttemptId,
        agent_ref: &AgentRef,
        policy_revision: &str,
        binding: &PreparationBinding,
        executable: Option<&Path>,
        chosen_provider: Option<&Provider>,
        requested_model_id: Option<&str>,
        requested_effort: Option<&str>,
        current_tool_names: &[String],
        current_tool_manifest_digest: &Digest,
        now: u64,
    ) -> Result<PinnedPreparation, Declined> {
        let loaded = self
            .journal
            .load_preparation_by_reference(binding.reference.as_str())
            .await
            .map_err(|_| {
                decline_code(
                    DeclineCode::PreparationStoreUnavailable,
                    "journal unavailable",
                    true,
                )
            })?;
        let Some(entry) = loaded else {
            return Err(decline_code(
                DeclineCode::PreparationNotFound,
                PreparationRefusal::NotFound.to_string(),
                false,
            ));
        };
        let Some(raw_context) = entry.context.as_deref() else {
            return Err(decline_code(
                DeclineCode::PreparationNotFound,
                "the preparation context has expired",
                false,
            ));
        };
        let stored_context: StoredContext = serde_json::from_str(raw_context).map_err(|_| {
            decline_code(
                DeclineCode::PreparationStoreUnavailable,
                "stored preparation context is unreadable",
                false,
            )
        })?;
        let agent = AgentId::new(agent_ref.agent_id.as_str()).map_err(|_| {
            decline_code(
                DeclineCode::PreparationAgentMismatch,
                "invalid agent id",
                false,
            )
        })?;
        let binding_request_digest =
            Digest::new(binding.request_digest.as_str()).map_err(|_| {
                decline_code(
                    DeclineCode::PreparationRequestDigestMismatch,
                    "invalid binding request digest",
                    false,
                )
            })?;
        let artifact_digest = binding
            .artifact_digest
            .as_ref()
            .ok_or_else(|| {
                decline_code(
                    DeclineCode::PreparationArtifactDigestMismatch,
                    "prepared offer omitted artifactDigest",
                    false,
                )
            })
            .and_then(|digest| {
                Digest::new(digest.as_str()).map_err(|_| {
                    decline_code(
                        DeclineCode::PreparationArtifactDigestMismatch,
                        "invalid artifact digest",
                        false,
                    )
                })
            })?;
        let agent_memory = "none".to_owned();

        // Check executable hash before pinning so a swapped binary fails closed with zero HTTP traffic.
        let (runtime_name, runtime_version, runtime_commit) = match &entry.record.phase {
            byok_kernel::preparation::PreparationPhase::Answered {
                outcome: StoredPreparationOutcome::Ready(art),
                ..
            }
            | byok_kernel::preparation::PreparationPhase::Pinned { artifact: art, .. } => {
                if let Some(expected_hash) = stored_context.executable_sha256.as_deref() {
                    let current_hash = executable.and_then(|path| sha256_file(path).ok());
                    if current_hash.as_deref() != Some(expected_hash) {
                        return Err(decline_code(
                            DeclineCode::PreparationRuntimeIdentityMismatch,
                            PreparationRefusal::RuntimeIdentityMismatch.to_string(),
                            false,
                        ));
                    }
                }
                (
                    art.runtime_name.clone(),
                    art.runtime_version.clone(),
                    art.runtime_commit.clone(),
                )
            }
            byok_kernel::preparation::PreparationPhase::Answered { .. }
            | byok_kernel::preparation::PreparationPhase::Expired { .. } => {
                (String::new(), String::new(), String::new())
            }
        };

        if requested_effort.is_some() && requested_effort != stored_context.effort.as_deref() {
            return Err(decline_code(
                DeclineCode::PreparationRequestDigestMismatch,
                "the requested effort differs from the prepared input",
                false,
            ));
        }
        let provider = match chosen_provider {
            Some(provider)
                if stored_context.effort.is_some()
                    && provider.vendor != stored_context.provider.vendor =>
            {
                return Err(decline_code(
                    DeclineCode::PreparationRequestDigestMismatch,
                    "the profile would change the prepared provider dialect",
                    false,
                ));
            }
            Some(provider) => provider.clone(),
            None => {
                if let Some(model_id) = requested_model_id
                    && model_id != stored_context.provider.model
                {
                    return Err(decline_code(
                        DeclineCode::ModelUnavailable,
                        PreparationRefusal::ModelUnavailable.to_string(),
                        false,
                    ));
                }
                stored_context.provider.clone()
            }
        };
        let expected = PinExpectation {
            attempt: attempt.clone(),
            agent,
            profile_revision: agent_ref.profile_revision.as_str().to_owned(),
            policy_revision: policy_revision.to_owned(),
            binding_request_digest,
            artifact_digest,
            agent_memory,
            runtime_name,
            runtime_version,
            runtime_commit,
            model_endpoint: provider.base_url.clone(),
            model_id: provider.model.clone(),
            tool_names: current_tool_names.to_vec(),
            tool_manifest_digest: current_tool_manifest_digest.clone(),
            now,
        };
        let (next_record, artifact) = match decide_pin(Some(&entry.record), &expected) {
            Ok(PinDecision::Commit { next, artifact }) => (next, *artifact),
            Ok(PinDecision::Replay { artifact }) => (entry.record.clone(), *artifact),
            Err(refusal) => {
                return Err(decline_code(
                    map_refusal(refusal),
                    refusal.to_string(),
                    false,
                ));
            }
        };
        let pinned_entry = PreparationEntry {
            record: next_record,
            completion: entry.completion,
            context: entry.context,
        };
        let launch = PreparedLaunch {
            reasoning: stored_context.reasoning,
            session_id: artifact.session_id.clone(),
            history: stored_context.history,
            expected_request_body_sha256: artifact.body_sha256.clone(),
            hide_built_in_tools: artifact.hide_built_in_tools,
        };
        Ok(PinnedPreparation {
            effort: stored_context.effort,
            entry: pinned_entry,
            launch,
            system_prompt: stored_context.system_prompt,
            prompt: stored_context.prompt,
            provider,
            artifact,
        })
    }

    async fn open_prepare_tools(
        &self,
        ids: &[byok_wire::v9::common::ToolsetId],
        attempt: &AttemptId,
        agent: &AgentRef,
        cwd: &Path,
    ) -> Result<
        (
            Option<crate::toolsets::TaskTools>,
            Vec<Serving>,
            Vec<Listed>,
        ),
        PreparationRejectionReason,
    > {
        if ids.is_empty() {
            return Ok((None, Vec::new(), Vec::new()));
        }
        let Some(toolsets) = &self.toolsets else {
            return Err(PreparationRejectionReason::ToolsetsUnobservable);
        };
        let task_tools = toolsets
            .of_task(ids, attempt, agent, cwd)
            .await
            .map_err(|_| PreparationRejectionReason::ToolsetsUnobservable)?;
        let gateway = Gateway::open_in(&self.homes, Limits::default())
            .await
            .map_err(|_| PreparationRejectionReason::ToolsetsUnobservable)?;
        let mut servings = Vec::new();
        let mut listed_tools = Vec::new();
        for server in task_tools
            .tools
            .iter()
            .cloned()
            .map(|t| {
                (
                    t.clone() as Arc<dyn crate::gateway::Tools>,
                    t as Arc<dyn crate::gateway::Permission>,
                )
            })
            .chain(task_tools.stdio.iter().cloned().map(|t| {
                (
                    t.clone() as Arc<dyn crate::gateway::Tools>,
                    t as Arc<dyn crate::gateway::Permission>,
                )
            }))
            .chain(task_tools.remote.iter().cloned().map(|t| {
                (
                    t.clone() as Arc<dyn crate::gateway::Tools>,
                    t as Arc<dyn crate::gateway::Permission>,
                )
            }))
        {
            let info = listed(&*server.0, false)
                .map_err(|_| PreparationRejectionReason::ToolsetsUnobservable)?;
            let serving = gateway
                .serve(server.0, server.1, false)
                .map_err(|_| PreparationRejectionReason::ToolsetsUnobservable)?;
            listed_tools.push(info);
            servings.push(serving);
        }
        Ok((Some(task_tools), servings, listed_tools))
    }

    async fn record_and_upload_rejection(
        &self,
        push: &InputPreparation,
        incoming_digest: Digest,
        deadline_at: u64,
        now: u64,
        reason: PreparationRejectionReason,
    ) -> Result<(), PreparationError> {
        let completion = rejected_completion(push, reason);
        let RecordDecision::Commit(record) = decide_record(
            None,
            push.request_id.as_str().to_owned(),
            incoming_digest,
            deadline_at.max(now.saturating_add(1)),
            now.saturating_add(1),
            StoredPreparationOutcome::Rejected,
            now,
        ) else {
            return Err(PreparationError::Codec(
                "rejection could not be recorded".into(),
            ));
        };
        let entry = PreparationEntry {
            record,
            completion: completion.encode(),
            context: None,
        };
        self.journal.commit_preparation(&entry).await?;
        self.upload_and_settle(entry).await
    }

    async fn send_conflict_without_overwriting(
        &self,
        request: &InputPreparationCompletionRequest,
    ) -> Result<(), PreparationError> {
        match self.receipts.complete(request).await {
            Ok(()) => Ok(()),
            Err(PreparationUploadError::Refused {
                code: Some(ref code),
                ..
            }) if byok_kernel::preparation::is_permanent_host_error(code) => Ok(()),
            Err(PreparationUploadError::Refused { status, .. }) => {
                Err(PreparationError::Unavailable(format!("status {status}")))
            }
            Err(PreparationUploadError::Unavailable(why)) => {
                Err(PreparationError::Unavailable(why))
            }
        }
    }

    async fn upload_and_settle(&self, mut entry: PreparationEntry) -> Result<(), PreparationError> {
        if entry.record.host_settled() {
            return Ok(());
        }
        let request = InputPreparationCompletionRequest::decode(&entry.completion)
            .map_err(|error| PreparationError::Codec(error.to_string()))?;
        let reply = match self.receipts.complete(&request).await {
            Ok(()) => HostReply::Accepted,
            Err(PreparationUploadError::Refused { code, .. }) => HostReply::Refused { code },
            Err(PreparationUploadError::Unavailable(why)) => {
                return Err(PreparationError::Unavailable(why));
            }
        };
        match decide_host_reply(&entry.record, &reply) {
            HostReplyDecision::Commit { next, .. } => {
                entry.record = next;
                self.journal.commit_preparation(&entry).await?;
                Ok(())
            }
            HostReplyDecision::Replay { .. } => Ok(()),
            HostReplyDecision::Retry => Err(PreparationError::Unavailable(
                "transient preparation receipt upload failure".into(),
            )),
        }
    }
}

async fn close_prepare_tools(
    servings: Vec<Serving>,
    task_tools: Option<crate::toolsets::TaskTools>,
) {
    for serving in servings {
        serving.close().await;
    }
    if let Some(tools) = task_tools {
        tools.close().await;
    }
}

/// Computes the canonical tool names and manifest digest from gateway [`Listed`] descriptors.
/// Shared by `Preparations::take` and offer admission so any schema/name drift is caught before claim.
pub(crate) fn tool_surface(listed_servers: &[Listed]) -> Result<(Vec<String>, Digest), ()> {
    let mut names = Vec::new();
    let mut entries = Vec::with_capacity(listed_servers.len());
    for server in listed_servers {
        let parsed: Vec<serde_json::Value> = serde_json::from_str(&server.tools).map_err(|_| ())?;
        for tool in parsed {
            let name = tool
                .get("name")
                .and_then(serde_json::Value::as_str)
                .ok_or(())?;
            names.push(format!("mcp__{}__{name}", server.server));
        }
        entries.push(serde_json::json!([server.server, server.tools]));
    }
    names.sort();
    let canonical = canonical_json(&serde_json::Value::Array(entries)).map_err(|_| ())?;
    let digest =
        Digest::new(format!("sha256:{}", hex(&Sha256::digest(canonical)))).map_err(|_| ())?;
    Ok((names, digest))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ContextDoc {
    prompt: ContextPrompt,
    messages: Vec<ContextMessage>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ContextPrompt {
    system_prompt: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ContextMessage {
    role: PreparedRole,
    text: String,
}

struct ParsedContext {
    reasoning: Option<PreparedReasoning>,
    system_prompt: String,
    history: Vec<PreparedHistoryMessage>,
    prompt: String,
}

fn prepared_reasoning(
    push: &InputPreparation,
) -> Result<Option<PreparedReasoning>, PreparationRejectionReason> {
    use byok_wire::v9::input_preparation::ThinkingLevel;
    let model = &push.selection.model;
    let Some(level) = push.selection.options.reasoning_effort else {
        return Ok(None);
    };
    if !model.reasoning {
        return Err(PreparationRejectionReason::UnsupportedInput);
    }
    let mapped_effort = model
        .thinking_level_map
        .as_ref()
        .map(|map| {
            let token = match level {
                ThinkingLevel::Minimal => &map.minimal,
                ThinkingLevel::Low => &map.low,
                ThinkingLevel::Medium => &map.medium,
                ThinkingLevel::High => &map.high,
                ThinkingLevel::Xhigh => &map.xhigh,
                ThinkingLevel::Max => &map.max,
            };
            token
                .0
                .as_ref()
                .map(|t| t.as_str().to_owned())
                .ok_or(PreparationRejectionReason::UnsupportedInput)
        })
        .transpose()?;
    let compat = model.compat.as_ref();
    let format = compat.and_then(|c| c.thinking_format);
    let supports = compat.and_then(|c| c.supports_reasoning_effort);
    if supports == Some(false) && format.is_none() {
        return Err(PreparationRejectionReason::UnsupportedInput);
    }
    Ok(Some(PreparedReasoning {
        mapped_effort,
        thinking_format: format.map(|f| f.as_str().to_owned()),
        supports_reasoning_effort: supports,
    }))
}

fn validate_and_parse(
    push: &InputPreparation,
) -> Result<ParsedContext, PreparationRejectionReason> {
    if push.agent_memory != PreparedMemory::None {
        return Err(PreparationRejectionReason::UnsupportedInput);
    }
    let selection = &push.selection;
    if selection.model.input.to_vec().contains(&ModelInput::Image) {
        return Err(PreparationRejectionReason::UnsupportedInput);
    }
    let reasoning = prepared_reasoning(push)?;
    if selection.options.temperature.is_some() || selection.options.tool_choice.is_some() {
        return Err(PreparationRejectionReason::UnsupportedInput);
    }
    if selection
        .model
        .compat
        .as_ref()
        .and_then(|compat| compat.zai_tool_stream)
        == Some(true)
    {
        return Err(PreparationRejectionReason::UnsupportedInput);
    }
    let ContextDocument::Inline(inline) = &push.context else {
        return Err(PreparationRejectionReason::UnsupportedInput);
    };
    let doc: ContextDoc = serde_json::from_str(inline.inline.as_str())
        .map_err(|_| PreparationRejectionReason::BadRequest)?;
    if doc.messages.is_empty() || doc.messages.len() > MAX_INLINE_MESSAGES {
        return Err(PreparationRejectionReason::BadRequest);
    }
    let mut messages = doc.messages;
    let last = messages
        .pop()
        .ok_or(PreparationRejectionReason::BadRequest)?;
    if last.role != PreparedRole::User || last.text.trim().is_empty() {
        return Err(PreparationRejectionReason::BadRequest);
    }
    let history = messages
        .into_iter()
        .map(|msg| PreparedHistoryMessage {
            role: msg.role,
            text: msg.text,
        })
        .collect();
    Ok(ParsedContext {
        reasoning,
        system_prompt: doc.prompt.system_prompt,
        history,
        prompt: last.text,
    })
}

fn provider_from_selection(
    push: &InputPreparation,
) -> Result<Provider, PreparationRejectionReason> {
    let model = &push.selection.model;
    let options = &push.selection.options;
    let protocol = match model.api {
        ModelApi::OpenaiCompletions => Protocol::OpenAiChat,
    };
    let base_url = model.base_url.as_str().to_owned();
    let allow_lan_http = is_loopback_url(&base_url);
    let cache_retention = match options.cache_retention {
        CacheRetention::None => Some(RuntimeCacheRetention::Off),
        // The prepared wire always includes the default. Pi emits "short" for None;
        // an explicit Short in a runtime profile instead requires a vendor cache hint.
        CacheRetention::Short => None,
        CacheRetention::Long => Some(RuntimeCacheRetention::Long),
    };
    Ok(Provider {
        protocol,
        // The model's provider is a logical binding ID, not a runtime preset.
        vendor: None,
        plan: None,
        base_url,
        model: model.id.as_str().to_owned(),
        context_tokens: model.context_window.get().unsigned_abs(),
        output_tokens: options.max_tokens.get().unsigned_abs(),
        cache_retention,
        allow_lan_http,
        ca_cert_path: None,
        headers: BTreeMap::new(),
    })
}

fn is_loopback_url(raw: &str) -> bool {
    let Ok(url) = Url::parse(raw) else {
        return false;
    };
    match url.host() {
        Some(Host::Domain(name)) => name == "localhost",
        Some(Host::Ipv4(addr)) => addr.is_loopback(),
        Some(Host::Ipv6(addr)) => addr.is_loopback(),
        None => false,
    }
}

#[allow(clippy::too_many_arguments)]
fn build_prepared_completion(
    device_id: &str,
    push: &InputPreparation,
    incoming_digest: &Digest,
    reference: &str,
    session_id: &str,
    provider: &Provider,
    output: &PreparedOutput,
    tool_names: &[String],
    tool_manifest_digest: &Digest,
    expires_at: u64,
) -> Result<(StoredPreparationOutcome, InputPreparationCompletionRequest), PreparationRejectionReason>
{
    let ruled_runtime = format!(
        "{}@{}+{}",
        output.runtime_name, output.runtime_version, output.runtime_commit
    );
    let mut readiness_reasons = Vec::new();
    match &push.accounting_policy_ref {
        None => readiness_reasons.push(ReadinessReason::AccountingPolicyMissing),
        Some(policy) => {
            if policy.ruled_runtime.as_str() != ruled_runtime {
                readiness_reasons.push(ReadinessReason::RuntimeContractSuperseded);
            } else if policy.ruled_target.endpoint.as_str() != provider.base_url
                || policy.ruled_target.model_id.as_str() != provider.model
            {
                readiness_reasons.push(ReadinessReason::AccountingPolicyInapplicable);
            }
        }
    }
    let ready = readiness_reasons.is_empty();

    let scope_id = push.agent_ref.agent_id.as_str();
    let binding_request_digest = sha256_canonical(&serde_json::json!([
        incoming_digest.as_str(),
        scope_id,
        ruled_runtime,
        push.policy_revision.as_str(),
    ]))?;
    let envelope_digest = sha256_canonical(&serde_json::json!([
        incoming_digest.as_str(),
        tool_manifest_digest.as_str(),
        session_id,
        ruled_runtime,
        output.body_sha256,
    ]))?;

    let device_id = opaque(device_id)?;
    let runtime = RuntimeIdentity::Program(ProgramRuntimeIdentity {
        name: opaque(&output.runtime_name)?,
        version: opaque(&output.runtime_version)?,
        commit: GitCommit::new(&output.runtime_commit)
            .map_err(|_| PreparationRejectionReason::RuntimeIdentityUnavailable)?,
    });
    let wire_tool_names: Vec<OpaqueId> = tool_names
        .iter()
        .map(|name| opaque(name))
        .collect::<Result<_, _>>()?;
    let body_hex = HexDigest::new(&output.body_sha256)
        .map_err(|_| PreparationRejectionReason::ObservationDrift)?;
    let byte_count = Count::new(
        i64::try_from(output.body_bytes).map_err(|_| PreparationRejectionReason::LimitExceeded)?,
    )
    .map_err(|_| PreparationRejectionReason::LimitExceeded)?;
    let artifact_summary = ArtifactSummary {
        request_digest: opaque(&output.body_sha256)?,
        envelope_digest: opaque(envelope_digest.as_str())?,
        tool_manifest_digest: opaque(tool_manifest_digest.as_str())?,
        request_bytes: byte_count,
        projection_bytes: byte_count,
        projection: PreparationProjection {
            version: Int::new(3).map_err(|_| PreparationRejectionReason::BadRequest)?,
            kind: ProjectionKind::ContentComplete,
            digest: body_hex,
        },
        residual: List::new(Vec::new()).map_err(|_| PreparationRejectionReason::BadRequest)?,
        observation_digest: opaque(tool_manifest_digest.as_str())?,
        tool_binding_digest: opaque(tool_manifest_digest.as_str())?,
        tool_names: wire_tool_names,
    };
    let receipt = PreparationReceipt {
        reference: opaque(reference)?,
        state: PreparationState::Prepared,
        binding: byok_wire::v9::input_preparation::ReceiptBinding {
            terminal_projection: None,
            agent_memory: push.agent_memory,
            scope_id: opaque(scope_id)?,
            device_id,
            agent_ref: opaque(push.agent_ref.agent_id.as_str())?,
            profile_id: push.profile_id.clone(),
            profile_revision: opaque(push.agent_ref.profile_revision.as_str())?,
            source: push.source.clone(),
            target: byok_wire::v9::input_preparation::CounterTarget {
                endpoint: push.selection.model.base_url.clone(),
                model_id: push.selection.model.id.clone(),
            },
            policy_revision: push.policy_revision.clone(),
            runtime,
            request_digest: opaque(binding_request_digest.as_str())?,
            accounting_policy_ref: push.accounting_policy_ref.clone(),
        },
        artifact: Some(artifact_summary),
        counter: None,
        ready,
        readiness_reasons: List::new(readiness_reasons)
            .map_err(|_| PreparationRejectionReason::BadRequest)?,
        detail: None,
        artifact_expires_at: Timestamp::new(date_time(expires_at))
            .map_err(|_| PreparationRejectionReason::BadRequest)?,
    };
    let checked = Checked::new(receipt).map_err(|_| PreparationRejectionReason::BadRequest)?;
    let completion = InputPreparationCompletionRequest::Prepared {
        request_id: push.request_id.clone(),
        agent_ref: push.agent_ref.clone(),
        profile_id: push.profile_id.clone(),
        policy_revision: push.policy_revision.clone(),
        receipt: Box::new(checked),
    };
    let outcome = if ready {
        let agent = AgentId::new(push.agent_ref.agent_id.as_str())
            .map_err(|_| PreparationRejectionReason::BadRequest)?;
        StoredPreparationOutcome::Ready(Box::new(PreparedArtifact {
            reference: reference.to_owned(),
            agent,
            profile_id: push.profile_id.as_str().to_owned(),
            profile_revision: push.agent_ref.profile_revision.as_str().to_owned(),
            policy_revision: push.policy_revision.as_str().to_owned(),
            binding_request_digest,
            artifact_digest: envelope_digest,
            agent_memory: "none".to_owned(),
            runtime_name: output.runtime_name.clone(),
            runtime_version: output.runtime_version.clone(),
            runtime_commit: output.runtime_commit.clone(),
            model_endpoint: provider.base_url.clone(),
            model_id: provider.model.clone(),
            tool_names: tool_names.to_vec(),
            tool_manifest_digest: tool_manifest_digest.clone(),
            session_id: session_id.to_owned(),
            body_sha256: output.body_sha256.clone(),
            body_bytes: output.body_bytes,
            hide_built_in_tools: true,
        }))
    } else {
        StoredPreparationOutcome::NotReady {
            reference: reference.to_owned(),
        }
    };
    Ok((outcome, completion))
}

fn rejected_completion(
    push: &InputPreparation,
    reason: PreparationRejectionReason,
) -> InputPreparationCompletionRequest {
    InputPreparationCompletionRequest::Rejected {
        request_id: push.request_id.clone(),
        agent_ref: push.agent_ref.clone(),
        profile_id: push.profile_id.clone(),
        policy_revision: push.policy_revision.clone(),
        reason,
    }
}

fn canonical_json(value: &serde_json::Value) -> Result<String, ()> {
    fn sort(value: &serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.iter().map(sort).collect())
            }
            serde_json::Value::Object(map) => {
                let mut pairs: Vec<(&String, serde_json::Value)> =
                    map.iter().map(|(k, v)| (k, sort(v))).collect();
                pairs.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
                let mut out = serde_json::Map::with_capacity(pairs.len());
                for (k, v) in pairs {
                    out.insert(k.clone(), v);
                }
                serde_json::Value::Object(out)
            }
            other @ (serde_json::Value::Null
            | serde_json::Value::Bool(_)
            | serde_json::Value::Number(_)
            | serde_json::Value::String(_)) => other.clone(),
        }
    }
    serde_json::to_string(&sort(value)).map_err(|_| ())
}

fn digest_incoming(push: &InputPreparation) -> Result<Digest, PreparationError> {
    let encoded = byok_wire::v9::Payload::from(push.clone()).encode();
    let parsed: serde_json::Value = serde_json::from_str(&encoded)
        .map_err(|error| PreparationError::Codec(error.to_string()))?;
    let canonical = canonical_json(&parsed)
        .map_err(|()| PreparationError::Codec("canonical json failed".into()))?;
    Digest::new(format!("sha256:{}", hex(&Sha256::digest(canonical))))
        .map_err(|error| PreparationError::Codec(error.to_string()))
}

fn sha256_canonical(value: &serde_json::Value) -> Result<Digest, PreparationRejectionReason> {
    let canonical =
        canonical_json(value).map_err(|()| PreparationRejectionReason::ObservationDrift)?;
    Digest::new(format!("sha256:{}", hex(&Sha256::digest(canonical))))
        .map_err(|_| PreparationRejectionReason::ObservationDrift)
}

fn sha256_file(path: &Path) -> std::io::Result<String> {
    let bytes = fs::read(path)?;
    Ok(hex(&Sha256::digest(&bytes)))
}

fn opaque(value: &str) -> Result<OpaqueId, PreparationRejectionReason> {
    OpaqueId::new(value).map_err(|_| PreparationRejectionReason::BadRequest)
}

fn map_refusal(refusal: PreparationRefusal) -> DeclineCode {
    match refusal {
        PreparationRefusal::NotFound | PreparationRefusal::Expired => {
            DeclineCode::PreparationNotFound
        }
        PreparationRefusal::NotReady => DeclineCode::PreparationNotReady,
        PreparationRefusal::AlreadyPinned => DeclineCode::PreparationAlreadyPinned,
        PreparationRefusal::AgentMismatch => DeclineCode::PreparationAgentMismatch,
        PreparationRefusal::ProfileRevisionMismatch => {
            DeclineCode::PreparationProfileRevisionMismatch
        }
        PreparationRefusal::PolicyRevisionMismatch => {
            DeclineCode::PreparationPolicyRevisionMismatch
        }
        PreparationRefusal::RequestDigestMismatch => DeclineCode::PreparationRequestDigestMismatch,
        PreparationRefusal::ArtifactDigestMismatch => {
            DeclineCode::PreparationArtifactDigestMismatch
        }
        PreparationRefusal::AgentMemoryMismatch => DeclineCode::AgentMemoryMismatch,
        PreparationRefusal::RuntimeIdentityMismatch => {
            DeclineCode::PreparationRuntimeIdentityMismatch
        }
        PreparationRefusal::ToolSetMismatch => DeclineCode::PreparationToolSetMismatch,
        PreparationRefusal::ModelUnavailable => DeclineCode::ModelUnavailable,
    }
}

fn decline_code(code: DeclineCode, reason: impl Into<String>, retryable: bool) -> Declined {
    Declined::Unable(Refusal {
        reason: reason.into(),
        code: Some(code),
        cause: None,
        retryable,
    })
}

/// Validates that a prepared offer targets a supported lane before pinning.
pub(crate) fn check_prepared_target(target: &ExecutionTarget) -> Result<(), Declined> {
    match target {
        ExecutionTarget::Harness(harness)
            if matches!(
                harness.selection,
                HarnessSelection::Byok { .. } | HarnessSelection::ByokProfile { .. }
            ) =>
        {
            Ok(())
        }
        ExecutionTarget::Auto | ExecutionTarget::Harness(_) => Err(decline_code(
            DeclineCode::PreparationLaneUnconfigured,
            "prepared offers require a BYOK or BYOK-profile harness target",
            false,
        )),
    }
}

/// `PUT /byok/input-preparations/:requestId/completion` and `GET /byok/input-preparations/:requestId`.
#[async_trait]
impl PreparationReceipts for Session {
    async fn complete(
        &self,
        request: &InputPreparationCompletionRequest,
    ) -> Result<(), PreparationUploadError> {
        let http_request = Request {
            path: &request.path(),
            token: None,
            ask: Ask::Put(&request.encode()),
            idempotency_key: None,
            deadline: UPLOAD_DEADLINE,
            max_answer_bytes: MOST_ANSWER_BYTES,
        };
        let answer = match self.ask(http_request).await {
            Ok(answer) => answer,
            Err(Lost::Refused(why) | Lost::Unavailable { reason: why, .. }) => {
                return Err(PreparationUploadError::Unavailable(why));
            }
            Err(Lost::Halt(halt)) => {
                return Err(PreparationUploadError::Unavailable(format!("{halt:?}")));
            }
        };
        if (200..300).contains(&answer.status) {
            return Ok(());
        }
        Err(PreparationUploadError::Refused {
            status: answer.status,
            code: refused_code(&answer.body),
        })
    }

    async fn readback(
        &self,
        request_id: &str,
        agent_ref: &AgentRef,
    ) -> Result<InputPreparationReadback, PreparationUploadError> {
        let uuid = Uuid::new(request_id)
            .map_err(|_| PreparationUploadError::Unavailable("invalid request id".into()))?;
        let path = format!(
            "/byok/input-preparations/{}?agentId={}&profileRevision={}",
            uuid.as_str(),
            pct_encode(agent_ref.agent_id.as_str()),
            pct_encode(agent_ref.profile_revision.as_str()),
        );
        let http_request = Request {
            path: &path,
            token: None,
            ask: Ask::Get,
            idempotency_key: None,
            deadline: UPLOAD_DEADLINE,
            max_answer_bytes: MOST_ANSWER_BYTES,
        };
        let answer = match self.ask(http_request).await {
            Ok(answer) => answer,
            Err(Lost::Refused(why) | Lost::Unavailable { reason: why, .. }) => {
                return Err(PreparationUploadError::Unavailable(why));
            }
            Err(Lost::Halt(halt)) => {
                return Err(PreparationUploadError::Unavailable(format!("{halt:?}")));
            }
        };
        if (200..300).contains(&answer.status) {
            return InputPreparationReadback::decode(&answer.body)
                .map_err(|error| PreparationUploadError::Unavailable(error.to_string()));
        }
        Err(PreparationUploadError::Refused {
            status: answer.status,
            code: refused_code(&answer.body),
        })
    }
}

fn refused_code(body: &str) -> Option<String> {
    #[derive(Deserialize)]
    struct Refused {
        error: String,
    }
    serde_json::from_str::<Refused>(body)
        .ok()
        .map(|reply| reply.error)
        .filter(|code| !code.is_empty())
}

fn pct_encode(raw: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0f) as usize] as char);
        }
    }
    out
}

/// Parses an RFC 3339 timestamp with `Z` or `±HH:MM` offset into Unix epoch milliseconds.
fn parse_rfc3339_ms(raw: &str) -> Option<u64> {
    let bytes = raw.as_bytes();
    if bytes.len() < 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || (bytes[10] != b'T' && bytes[10] != b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let year: i64 = parse_digits(&bytes[0..4])? as i64;
    let month: u32 = parse_digits(&bytes[5..7])? as u32;
    let day: u32 = parse_digits(&bytes[8..10])? as u32;
    let hour: u32 = parse_digits(&bytes[11..13])? as u32;
    let minute: u32 = parse_digits(&bytes[14..16])? as u32;
    let second: u32 = parse_digits(&bytes[17..19])? as u32;
    if !(1..=12).contains(&month)
        || day == 0
        || day > days_in_month(year, month)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }
    let mut index = 19;
    let mut millis: i64 = 0;
    if index < bytes.len() && bytes[index] == b'.' {
        index += 1;
        let start = index;
        let mut scale = 100i64;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            if scale > 0 {
                millis += i64::from(bytes[index] - b'0') * scale;
                scale /= 10;
            }
            index += 1;
        }
        if index == start {
            return None;
        }
    }
    let offset_secs: i64 = match bytes.get(index)? {
        b'Z' | b'z' if index + 1 == bytes.len() => 0,
        sign @ (b'+' | b'-') if index + 6 == bytes.len() && bytes[index + 3] == b':' => {
            let oh = parse_digits(&bytes[index + 1..index + 3])? as i64;
            let om = parse_digits(&bytes[index + 4..index + 6])? as i64;
            if oh > 23 || om > 59 {
                return None;
            }
            let total = oh * 3600 + om * 60;
            if *sign == b'+' { total } else { -total }
        }
        _ => return None,
    };
    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second)
        - offset_secs;
    if secs < 0 {
        return None;
    }
    u64::try_from(secs.checked_mul(1000)?.checked_add(millis)?).ok()
}

fn parse_digits(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let mut value = 0u64;
    for &byte in bytes {
        value = value.checked_mul(10)?.checked_add(u64::from(byte - b'0'))?;
    }
    Some(value)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
            if leap { 29 } else { 28 }
        }
        _ => 0,
    }
}

fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(month);
    let d = i64::from(day);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}
