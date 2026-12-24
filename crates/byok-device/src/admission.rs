//! Joins what an offer asks for with what this device can run.

use crate::blobs::{BlobError, Download};
use crate::executions::{Declined, Refusal, Work};
use crate::images::Images;
use crate::runtimes::Runtimes;
use crate::skills::{Skills, skill_missing};
use crate::tasks::{Assignment, TaskOutbox};
use crate::toolsets::{TaskTools, Toolsets, not_here};
use crate::workspaces::{Admission, HomeUse, Place};
use async_trait::async_trait;
use byok_kernel::AttemptId;
use byok_kernel::device::Offer;
use byok_runtime::{FileRoot, McpServer, Skill, pipe};
use byok_wire::v9::common::{AgentRef, BlobRef, SkillId, ToolsetId};
use byok_wire::v9::lifecycle::DeclineCode;
use byok_wire::v9::offer::Instruction;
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
        }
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
        })
    }

    async fn admit(&self, offer: &Offer, content: &str, place: &Place) -> Result<Work, Declined> {
        let Assignment {
            agent,
            instruction,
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
        let prompt = match instruction {
            Instruction::Text(text) => text,
            Instruction::Blob(blob) => self.fetch(&blob).await?,
        };
        let runtime = brief
            .bind(&offer.attempt, chosen.runtime, &chosen.launch)
            .await?;
        let tools = self
            .tools(&toolsets, &offer.attempt, &agent, &place.home)
            .await
            .map_err(Declined::Unable)?;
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
        })
    }
}
