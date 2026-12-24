//! The tools of the product's own service. No program on this machine runs them: the device sends
//! every call to one path of its Host, and vouches for the task with an assertion.
//!
//! `docs/architecture.md` has the contract that the service keeps. It lets the device repeat a call
//! whose answer got lost, because the service does the work of one request id once.

use crate::assertions::{Assertions, TaskAssertions, ToolAssertions};
use crate::executions::SendMessage;
use crate::gateway::{Grant, GrantHolder, Listed, Permission, SubmitResult, Tools};
use crate::http::{Ask, HttpError, Request};
use crate::memory::AgentMemory;
use crate::runtimes::Refusal;
use async_trait::async_trait;
use byok_kernel::AttemptId;
use byok_runtime::ToolCall;
use byok_wire::proof;
use byok_wire::v9::common::{AgentRef, ConfiguredToolsets, ToolsetId};
use serde::Serialize;
use serde_json::value::RawValue;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;
use uuid::Uuid;

/// Two of them and the pause fit into the time that the gateway gives a call.
const DEADLINE: Duration = Duration::from_secs(55);
const PAUSE: Duration = Duration::from_millis(500);
/// As much as the gateway passes on.
const MOST_ANSWER_BYTES: usize = 1024 * 1024;

/// Says that the tools of a task can prove to the service which task it is.
pub const TASK_CONTEXT_CAPABILITY: &str = "host-mcp-task-context";

const UNKNOWN: &str =
    "the service of this tool gave no answer, so nobody knows whether the tool ran";

/// What the program of a product says about one set of its tools. It is the same for every task.
#[derive(Clone, Debug)]
pub struct Toolset {
    /// What an offer asks for.
    pub id: ToolsetId,
    /// What a model reads, see [`Listed::new`].
    pub listed: Listed,
    /// One of those that the [`Assertions`] of the program know.
    pub audience: String,
    /// Of the service, on the Host of the device.
    pub path: String,
}

#[derive(Debug, thiserror::Error)]
pub enum BadToolset {
    #[error("there are two toolsets with the id {0}, or too many")]
    Id(String),
    /// An agent may write `-` as `_`, and some look at no case.
    #[error("the name of the server {0} belongs to another one, or differs only in - and _")]
    Server(String),
    #[error("the device makes no assertion for {0}")]
    Audience(String),
    #[error("{0} is not a path from the root, without a query")]
    Path(String),
}

/// The toolsets of this device.
#[derive(Clone, Debug)]
pub struct Toolsets {
    assertions: Assertions,
    all: BTreeMap<String, Arc<Toolset>>,
    ids: ConfiguredToolsets,
}

fn server_name(name: &str) -> String {
    name.replace('-', "_").to_ascii_lowercase()
}

impl Toolsets {
    pub fn new(assertions: Assertions, toolsets: Vec<Toolset>) -> Result<Self, BadToolset> {
        let own = [SubmitResult::NAME, SendMessage::NAME, AgentMemory::RECALL];
        let own = own.map(|name| name.split("__").nth(1));
        let mut servers: HashSet<_> = own.into_iter().flatten().map(server_name).collect();
        let ids: Vec<_> = toolsets.iter().map(|toolset| toolset.id.clone()).collect();
        let mut all = BTreeMap::new();
        for toolset in toolsets {
            let id = toolset.id.as_str().to_owned();
            if !servers.insert(server_name(&toolset.listed.server)) {
                return Err(BadToolset::Server(toolset.listed.server));
            }
            if !assertions.knows(&toolset.audience) {
                return Err(BadToolset::Audience(toolset.audience));
            }
            if !toolset.path.starts_with('/') || toolset.path.contains(['?', '#']) {
                return Err(BadToolset::Path(toolset.path));
            }
            if all.insert(id.clone(), Arc::new(toolset)).is_some() {
                return Err(BadToolset::Id(id));
            }
        }
        let last = all.keys().next_back().cloned().unwrap_or_default();
        Ok(Self {
            assertions,
            all,
            ids: ConfiguredToolsets::new(ids).map_err(|_| BadToolset::Id(last))?,
        })
    }

    /// For [`Introduction::configured_toolsets`](crate::connection::Introduction).
    pub fn ids(&self) -> &ConfiguredToolsets {
        &self.ids
    }

    /// The tools that an offer asks for. Without one of them the task would do something else than
    /// the Host meant, and another device may have it.
    pub(crate) fn of_task(
        &self,
        ids: &[ToolsetId],
        task: &AttemptId,
        agent: &AgentRef,
    ) -> Result<TaskTools, Refusal> {
        let agent = proof::AgentRef {
            agent_id: agent.agent_id.as_str().to_owned(),
            profile_revision: agent.profile_revision.as_str().to_owned(),
        };
        let assertions = self.assertions.for_task(task, agent);
        let assertions = assertions.map_err(|error| Refusal {
            reason: error.to_string(),
            code: None,
            cause: None,
            retryable: true,
        })?;
        let (holder, grant) = Grant::new();
        // The order of the offer says nothing, and a session must begin and go on with the same one.
        let ids: BTreeSet<_> = ids.iter().map(ToolsetId::as_str).collect();
        let tools = ids.into_iter().map(|id| {
            let toolset = self.all.get(id).ok_or_else(|| not_here(id))?;
            Ok(Arc::new(HostTools {
                toolset: toolset.clone(),
                assertions: assertions.toolset(toolset.id.clone()),
                device: self.assertions.clone(),
                grant: grant.clone(),
            }))
        });
        Ok(TaskTools {
            tools: tools.collect::<Result<_, Refusal>>()?,
            right: TaskRight {
                _grant: holder,
                _assertions: assertions,
            },
        })
    }
}

pub(crate) fn not_here(id: &str) -> Refusal {
    Refusal {
        // Wire v9 has no code for it.
        code: None,
        cause: None,
        reason: format!("the required toolset `{id}` is not configured on this device"),
        retryable: true,
    }
}

/// The tools of one task.
#[derive(Debug)]
pub struct TaskTools {
    pub tools: Vec<Arc<HostTools>>,
    pub right: TaskRight,
}

/// Dropping it ends the calls that run, and lets no other one start.
#[derive(Debug)]
pub struct TaskRight {
    _grant: GrantHolder,
    _assertions: TaskAssertions,
}

/// One toolset, for one task.
pub struct HostTools {
    toolset: Arc<Toolset>,
    assertions: ToolAssertions,
    device: Assertions,
    grant: Grant,
}

impl fmt::Debug for HostTools {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostTools")
            .field("toolset", &self.toolset.id)
            .finish_non_exhaustive()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Call<'a> {
    assertion: &'a RawValue,
    request_id: &'a str,
    toolset: &'a str,
    tool: &'a str,
    input: &'a RawValue,
}

enum Sent {
    /// The tool ran, or the service decided about the call for good.
    Answered(Result<String, String>),
    NotRun(String),
    /// The tool may have run.
    Lost,
}

impl HostTools {
    async fn send(&self, request_id: &str, tool: &str, arguments: &str) -> Sent {
        let assertion = match self.assertions.issue(&self.toolset.audience) {
            Ok(assertion) => assertion.encode(),
            Err(error) => return Sent::NotRun(error.to_string()),
        };
        let body = assertion.and_then(|assertion| {
            serde_json::to_string(&Call {
                assertion: serde_json::from_str(&assertion)?,
                request_id,
                toolset: self.toolset.id.as_str(),
                tool,
                input: serde_json::from_str(arguments)?,
            })
        });
        let body = match body {
            Ok(body) => body,
            Err(error) => return Sent::NotRun(format!("the call is no JSON: {error}")),
        };
        let request = Request {
            path: &self.toolset.path,
            token: None,
            idempotency_key: None,
            ask: Ask::Post(&body),
            deadline: DEADLINE,
            max_answer_bytes: MOST_ANSWER_BYTES,
        };
        let answer = match self.device.client().send(&request).await {
            Ok(answer) => answer,
            Err(error @ HttpError::Answer(_)) => return Sent::Answered(Err(unreadable(&error))),
            Err(HttpError::Network(_) | HttpError::ServerUrl(_)) => return Sent::Lost,
        };
        let said = read(&answer.body);
        match answer.status {
            200..=299 => Sent::Answered(
                said.unwrap_or_else(|| Err(unreadable("it is not what a tool answers"))),
            ),
            // Something between here and the service, or a service that has no time.
            408 | 425 | 429 => Sent::Lost,
            400..=499 => Sent::NotRun(match said {
                Some(Err(why)) => why,
                Some(Ok(_)) | None => {
                    format!("the service refused the call with status {}", answer.status)
                }
            }),
            _ => Sent::Lost,
        }
    }
}

fn unreadable(why: impl fmt::Display) -> String {
    format!("the tool ran, but nobody can read its answer: {why}")
}

/// `{"result": …}` or `{"error": "…"}`.
fn read(body: &str) -> Option<Result<String, String>> {
    let answer: BTreeMap<String, Box<RawValue>> = serde_json::from_str(body).ok()?;
    let [(name, value)] = &answer.iter().collect::<Vec<_>>()[..] else {
        return None;
    };
    let text = serde_json::from_str::<String>(value.get()).ok();
    match name.as_str() {
        // A model reads a text better without its quotes.
        "result" => Some(Ok(text.unwrap_or_else(|| value.get().to_owned()))),
        "error" => text.map(Err),
        _ => None,
    }
}

#[async_trait]
impl Tools for HostTools {
    fn listed(&self) -> Listed {
        self.toolset.listed.clone()
    }

    async fn call(&self, tool: &str, arguments: &str) -> Result<String, String> {
        let request_id = Uuid::new_v4().to_string();
        match self.send(&request_id, tool, arguments).await {
            Sent::Answered(answer) => return answer,
            Sent::NotRun(why) => return Err(format!("{why}, and the tool did not run")),
            Sent::Lost => sleep(PAUSE).await,
        }
        match self.send(&request_id, tool, arguments).await {
            Sent::Answered(answer) => answer,
            // A refusal now says nothing about the first request.
            Sent::NotRun(_) | Sent::Lost => Err(UNKNOWN.to_owned()),
        }
    }
}

/// The offer asked for these tools. When the Host wants to decide about every call, the gate of the
/// runtime has asked it already.
#[async_trait]
impl Permission for HostTools {
    async fn ask(&self, _: &ToolCall) -> Result<Grant, String> {
        Ok(self.grant.clone())
    }
}
