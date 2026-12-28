//! Joins what an offer asks for with what this device can run.

use crate::blobs::{BlobError, Download};
use crate::executions::{Declined, Refusal, Work, prepared_tool_surface};
use crate::gateway::{GatePermission, Grant, Permission};
use crate::images::Images;
use crate::preparations::{Preparations, check_prepared_target};
use crate::runtimes::Runtimes;
use crate::skills::{Skills, skill_missing};
use crate::tasks::{Assignment, TaskOutbox};
use crate::toolsets::{TaskTools, Toolsets, WhileTaskRuns, not_here};
use crate::workspaces::{Admission, HomeUse, Place};
use async_trait::async_trait;
use byok_kernel::AttemptId;
use byok_kernel::device::Offer;
use byok_runtime::{FileRoot, McpServer, Skill, ToolGate, pipe};
use byok_wire::v9::common::{AgentRef, BlobRef, SkillId, ToolsetId};
use byok_wire::v9::lifecycle::DeclineCode;
use byok_wire::v9::offer::{ExecutionTarget, HarnessSelection, Instruction};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::watch;
use tokio::task::spawn_blocking;

/// A worker takes no longer prompt.
const MOST_INSTRUCTION_BYTES: usize = pipe::MAX_FRAME;

/// Takes every task that the device can do.
pub struct TaskAdmission {
    runtimes: Runtimes,
    env: BTreeMap<OsString, OsString>,
    host_approves: bool,
    blobs: Arc<dyn Download>,
    outbox: Arc<TaskOutbox>,
    toolsets: Option<Toolsets>,
    consent: watch::Receiver<bool>,
    skills: Option<Skills>,
    preparations: Option<Arc<Preparations>>,
    search_gate: Option<Arc<dyn ToolGate>>,
}

impl TaskAdmission {
    /// `env` is the environment of every agent. With `host_approves` the Host decides about each
    /// use of a tool, and a runtime that cannot wait for it takes no task. `outbox` is the one of the
    /// executions: what opens a sealed offer also seals the report.
    pub fn new(
        runtimes: Runtimes,
        env: BTreeMap<OsString, OsString>,
        host_approves: bool,
        blobs: Arc<dyn Download>,
        outbox: Arc<TaskOutbox>,
    ) -> Self {
        Self {
            runtimes,
            env,
            host_approves,
            blobs,
            outbox,
            toolsets: None,
            consent: watch::channel(false).1,
            skills: None,
            preparations: None,
            search_gate: None,
        }
    }

    /// Sets the [`ToolGate`] that checks product-path `byok_web_search` calls before any HTTP
    /// request is sent. Useful when `host_approves` is `false` for CLI runtimes.
    pub fn with_search_gate(mut self, gate: Arc<dyn ToolGate>) -> Self {
        self.search_gate = Some(gate);
        self
    }

    /// Enables pre-claim verification and atomic pinning of prepared offers (`ADR-0015`).
    pub fn with_preparations(mut self, preparations: Arc<Preparations>) -> Self {
        self.preparations = Some(preparations);
        self
    }

    /// While it is `true`, the user of this device lets the agents work without asking, see
    /// [`Launch::without_asking`](byok_runtime::Launch::without_asking). Only the user may change it, so
    /// nothing that comes from the Host may reach it. Every offer reads it again, and a task that runs
    /// keeps what it began with. Without this the agents follow the configuration of their user.
    pub fn with_consent(mut self, consent: watch::Receiver<bool>) -> Self {
        self.consent = consent;
        self
    }

    /// Say it to the Host too, with
    /// [`Introduction::with_toolsets`](crate::connection::Introduction::with_toolsets).
    pub fn with_toolsets(mut self, toolsets: Toolsets) -> Self {
        self.toolsets = Some(toolsets);
        self
    }

    /// Resolves `requiredSkills` offers against the device's local skill library and projects
    /// verified copies into each execution's scratch directory before claim. Say it to the Host
    /// too, with [`Introduction::with_skills`](crate::connection::Introduction::with_skills).
    pub fn with_skills(mut self, skills: Skills) -> Self {
        self.skills = Some(skills);
        self
    }

    async fn project_skills(
        &self,
        ids: &[SkillId],
        scratch: PathBuf,
    ) -> Result<Vec<Skill>, Refusal> {
        let Some(first) = ids.first() else {
            return Ok(Vec::new());
        };
        let Some(library) = self.skills.clone() else {
            return Err(skill_missing(first.as_str()));
        };
        let ids = ids.to_vec();
        spawn_blocking(move || library.project(&ids, &scratch))
            .await
            .map_err(|error| Refusal {
                reason: format!("skill projection task failed: {error}"),
                code: Some(DeclineCode::ContextHashMismatch),
                cause: None,
                retryable: false,
            })?
    }

    fn check_toolsets(&self, ids: &[ToolsetId]) -> Result<(), Refusal> {
        let Some(first) = ids.first() else {
            return Ok(());
        };
        let toolsets = self
            .toolsets
            .as_ref()
            .ok_or_else(|| not_here(first.as_str()))?;
        toolsets.check(ids)
    }

    async fn tools(
        &self,
        ids: &[ToolsetId],
        task: &AttemptId,
        agent: &AgentRef,
        cwd: &Path,
    ) -> Result<Option<TaskTools>, Refusal> {
        let Some(first) = ids.first() else {
            return Ok(None);
        };
        let toolsets = self
            .toolsets
            .as_ref()
            .ok_or_else(|| not_here(first.as_str()))?;
        toolsets.of_task(ids, task, agent, cwd).await.map(Some)
    }

    /// Before the claim, so a task without its instruction is offered again, here or elsewhere.
    async fn fetch(&self, blob: &BlobRef) -> Result<String, Declined> {
        let bytes = self.blobs.fetch(blob, MOST_INSTRUCTION_BYTES).await;
        let refused = |code: Option<DeclineCode>, why: String| {
            let retryable = code.is_none();
            Declined::Unable(Refusal {
                reason: format!("the instruction cannot be read: {why}"),
                code,
                cause: None,
                retryable,
            })
        };
        let bytes = bytes.map_err(|error| {
            let code = match error {
                BlobError::Unavailable(_) => None,
                BlobError::Missing => Some(DeclineCode::NotFound),
                BlobError::TooLong(_) => Some(DeclineCode::LimitExceeded),
                BlobError::Mismatch => Some(DeclineCode::InvalidRequest),
            };
            refused(code, error.to_string())
        })?;
        String::from_utf8(bytes).map_err(|_| {
            let code = Some(DeclineCode::InvalidRequest);
            refused(code, "it is not text".to_owned())
        })
    }
}

/// Without the environment, which holds secrets of the user.
impl fmt::Debug for TaskAdmission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskAdmission")
            .field("runtimes", &self.runtimes)
            .field("host_approves", &self.host_approves)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Admission for TaskAdmission {
    /// Opens a sealed offer, so the home is not held while that waits for the Host, and the answer
    /// that it is in use can be sealed.
    async fn home_use(&self, content: &str) -> Result<HomeUse, Declined> {
        let Assignment {
            is_reader,
            resume,
            memory,
            ..
        } = self.outbox.assignment(content).await?;
        Ok(HomeUse {
            is_reader,
            resume,
            memory,
            project: None,
        })
    }

    async fn admit(&self, offer: &Offer, content: &str, place: &Place) -> Result<Work, Declined> {
        let Assignment {
            agent,
            instruction,
            preparation,
            policy_revision,
            resume,
            target,
            time_limit,
            is_reader: _,
            coordinator,
            images,
            result,
            toolsets,
            skills,
            message,
            memory: _,
            needs_memory,
        } = self.outbox.assignment(content).await?;
        self.check_toolsets(&toolsets).map_err(Declined::Unable)?;
        let projected_skills = self
            .project_skills(&skills, place.scratch.clone())
            .await
            .map_err(Declined::Unable)?;
        let mut launch = place.launch(self.env.clone());
        let mut brief = self.outbox.profiles().brief(&agent).await?;
        if let Some(binding) = preparation {
            let Some(preparations) = &self.preparations else {
                return Err(Declined::Unable(Refusal {
                    reason: "this device prepares no input".into(),
                    code: Some(DeclineCode::InputPreparationUnconfigured),
                    cause: None,
                    retryable: false,
                }));
            };
            check_prepared_target(&target)?;
            launch.read_only = coordinator;
            launch.without_asking = !coordinator && *self.consent.borrow();
            launch.images = false;
            launch.skills = projected_skills;
            let (chosen_runtime, mut chosen_launch, chosen_provider, requested_model_id) =
                match &target {
                    ExecutionTarget::Harness(harness) => match &harness.selection {
                        HarnessSelection::Byok { model_id, .. } => {
                            let Some(candidate) =
                                self.runtimes.preparer_for(harness.harness_id.as_str())
                            else {
                                return Err(Declined::Unable(Refusal {
                                    reason: "no runtime on this device supports prepared input"
                                        .into(),
                                    code: Some(DeclineCode::PreparationLaneUnconfigured),
                                    cause: None,
                                    retryable: false,
                                }));
                            };
                            launch.executable.clone_from(&candidate.executable);
                            launch.effort = harness.effort.as_ref().map(|e| e.as_str().to_owned());
                            (
                                candidate.runtime.clone(),
                                launch,
                                None,
                                model_id.as_ref().map(|m| m.as_str().to_owned()),
                            )
                        }
                        HarnessSelection::ByokProfile { .. } => {
                            let chosen = self
                                .runtimes
                                .choose(&target, launch, self.host_approves)
                                .await
                                .map_err(Declined::Unable)?;
                            if !chosen.runtime.descriptor().prepare_input {
                                return Err(Declined::Unable(Refusal {
                                    reason: "selected runtime does not support prepared input"
                                        .into(),
                                    code: Some(DeclineCode::PreparationLaneUnconfigured),
                                    cause: None,
                                    retryable: false,
                                }));
                            }
                            let provider = chosen.launch.provider.clone();
                            (chosen.runtime, chosen.launch, provider, None)
                        }
                        HarnessSelection::DeviceDefault {}
                        | HarnessSelection::AdapterModel { .. }
                        | HarnessSelection::Subscription { .. } => {
                            unreachable!("checked by check_prepared_target")
                        }
                    },
                    ExecutionTarget::Auto => unreachable!("checked by check_prepared_target"),
                };
            let tools = self
                .tools(&toolsets, &offer.attempt, &agent, &place.home)
                .await
                .map_err(Declined::Unable)?;
            let (tool_names, tool_manifest_digest) =
                match prepared_tool_surface(tools.as_ref(), coordinator) {
                    Ok(surface) => surface,
                    Err(error) => {
                        if let Some(tools) = tools {
                            tools.close().await;
                        }
                        return Err(Declined::Unable(Refusal {
                            reason: error.to_string(),
                            code: Some(DeclineCode::PreparationToolSurfaceUnfingerprintable),
                            cause: None,
                            retryable: false,
                        }));
                    }
                };
            let pinned = match preparations
                .prepare_pin(
                    &offer.attempt,
                    &agent,
                    policy_revision.as_deref().unwrap_or_default(),
                    &binding,
                    chosen_launch.executable.as_deref(),
                    chosen_provider.as_ref(),
                    requested_model_id.as_deref(),
                    chosen_launch.effort.as_deref(),
                    &tool_names,
                    &tool_manifest_digest,
                    preparations.now_ms(),
                )
                .await
            {
                Ok(pinned) => pinned,
                Err(declined) => {
                    if let Some(tools) = tools {
                        tools.close().await;
                    }
                    return Err(declined);
                }
            };
            chosen_launch.effort = pinned.effort;
            chosen_launch.instructions = Some(pinned.system_prompt);
            chosen_launch.provider = Some(pinned.provider);
            chosen_launch.prepared = Some(pinned.launch);
            let runtime = match brief
                .bind(&offer.attempt, chosen_runtime, &chosen_launch)
                .await
            {
                Ok(runtime) => runtime,
                Err(declined) => {
                    if let Some(tools) = tools {
                        tools.close().await;
                    }
                    return Err(declined);
                }
            };
            return Ok(Work {
                runtime,
                prompt: pinned.prompt,
                host_approves: self.host_approves,
                time_limit,
                images: None,
                launch: chosen_launch,
                result: None,
                tools,
                message,
                memory: None,
                prepared_pin: Some(pinned.entry),
            });
        }
        launch.instructions = brief.instructions.take();
        launch.resume = resume;
        launch.read_only = coordinator;
        launch.without_asking = !coordinator && *self.consent.borrow();
        launch.images = images.is_some();
        launch.skills = projected_skills;
        if !toolsets.is_empty() || result.is_some() || message.is_some() || needs_memory {
            // Stands for the servers that the execution opens after the claim, so that an agent that
            // takes none is refused here.
            launch.mcp_servers.push(McpServer {
                name: String::new(),
                url: String::new(),
            });
        }
        let chosen = self.runtimes.choose(&target, launch, self.host_approves);
        let mut chosen = chosen.await.map_err(Declined::Unable)?;
        chosen.launch.mcp_servers.clear();
        // A scope needs somebody who decides about the commands, because it does not hold for them.
        if let Some(home) = &place.reads
            && self.host_approves
            && chosen.runtime.descriptor().file_scope
        {
            chosen.launch.file_scope = Some(vec![
                FileRoot {
                    path: home.clone(),
                    writable: false,
                },
                FileRoot {
                    path: place.home.clone(),
                    writable: true,
                },
            ]);
        }
        let Some(instruction) = instruction else {
            unreachable!("a non-prepared offer has an instruction")
        };
        let prompt = match instruction {
            Instruction::Text(text) => text,
            Instruction::Blob(blob) => self.fetch(&blob).await?,
        };
        // Before the tools of the product, because those may start programs. Whoever stores the key of
        // a search service allows its use, so a search that costs money needs no other consent
        // (ADR-0024 §3.2).
        let (right, grant) = Grant::new();
        let has_search_gate = self.search_gate.is_some();
        let permission: Arc<dyn Permission> = match &self.search_gate {
            Some(gate) => Arc::new(GatePermission::with_grant(gate.clone(), grant)),
            None => Arc::new(WhileTaskRuns(grant)),
        };
        let search = self
            .runtimes
            .search_tool(chosen.runtime.descriptor(), true, Some(permission))
            .await
            .map_err(Declined::Unable)?;
        let runtime = brief
            .bind(&offer.attempt, chosen.runtime, &chosen.launch)
            .await?;
        let mut tools = self
            .tools(&toolsets, &offer.attempt, &agent, &place.home)
            .await
            .map_err(Declined::Unable)?;
        if let Some(search) = search {
            tools = Some(TaskTools::with_search(
                tools,
                search,
                right,
                has_search_gate,
            ));
        }
        Ok(Work {
            runtime,
            prompt,
            host_approves: self.host_approves,
            time_limit,
            images: chosen
                .launch
                .images
                .then(|| Images::new(images, self.blobs.clone(), place.scratch.clone())),
            launch: chosen.launch,
            result,
            tools,
            message,
            memory: None,
            prepared_pin: None,
        })
    }
}
