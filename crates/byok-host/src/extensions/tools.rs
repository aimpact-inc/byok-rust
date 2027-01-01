//! Tools that an agent calls without asking anybody, because they change nothing.

use super::{Connector, Credential, Definition, Unfit, object_schema, unfit};
use crate::http::Failure;
use crate::http::secret::content_hash;
use async_trait::async_trait;
use byok_kernel::{AgentId, AttemptId, Digest, RunId, TenantId};
use serde::Serialize;
use serde_json::value::RawValue;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// The longest name of a tool that every vendor takes.
const NAME_MAX: usize = 64;

/// The session that calls a tool. Whoever serves the session knows it, and nothing of it comes from
/// the model.
#[derive(Clone, Copy, Debug)]
pub struct Caller<'a> {
    pub tenant: &'a TenantId,
    /// Also the Bot, in Bot collaboration.
    pub agent: &'a AgentId,
    /// What the product asked for. The product chose this id, so it finds its own rows with it, such
    /// as the turn and the thread of a Bot.
    pub run: &'a RunId,
    pub attempt: &'a AttemptId,
}

/// A tool that changes nothing, here or elsewhere. An agent may call it side by side with others,
/// and again when an answer was lost. What changes something is no tool.
#[async_trait]
pub trait Tool: Send + Sync {
    /// Asked once, when the tool is registered.
    fn definition(&self) -> Definition;

    /// `arguments` is what the model wrote, and only the tool checks it. A tool never takes from it
    /// for whom it works. The credential is there when the toolset has a connector.
    async fn call(
        &self,
        caller: Caller<'_>,
        credential: Option<&Credential>,
        arguments: &str,
    ) -> Result<String, ToolError>;
}

/// Why a call has no result. The model may read the text of this error, but not its source.
#[derive(Debug, thiserror::Error)]
pub enum ToolError {
    /// Words for the model, which can call again with other arguments.
    #[error("{0}")]
    Refused(String),
    #[error("the tool failed")]
    Failed(#[source] Failure),
}

pub(super) struct Toolset {
    connector: Option<Arc<dyn Connector>>,
    tools: BTreeMap<String, Box<dyn Tool>>,
    /// The definitions as text, made once.
    listed: String,
    digest: Digest,
}

/// A tool in the answer to `tools/list` of MCP.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Listed {
    name: String,
    description: String,
    input_schema: Box<RawValue>,
    annotations: Annotations,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Annotations {
    read_only_hint: bool,
}

/// Lower case words with `-` or `_` between them. Toolset ids of wire v10 may also have dots, which no
/// vendor takes in the name of a tool. Without `__`, the full name of a tool has one meaning.
fn is_toolset_name(name: &str) -> bool {
    let is_word = |word: &str| {
        let mut bytes = word.bytes();
        !word.is_empty() && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    };
    name.split(['-', '_']).all(is_word)
}

fn is_tool_name(name: &str) -> bool {
    let is_part = |byte: u8| byte.is_ascii_alphanumeric() || b"_-".contains(&byte);
    !name.is_empty() && name.bytes().all(is_part)
}

impl Toolset {
    pub(super) fn has_connector(&self) -> bool {
        self.connector.is_some()
    }

    pub(super) fn new(
        name: &str,
        connector: Option<Arc<dyn Connector>>,
        tools: Vec<Box<dyn Tool>>,
    ) -> Result<Self, Unfit> {
        if !is_toolset_name(name) {
            return Err(unfit(name, "a toolset has lower case words with - or _"));
        }
        if tools.is_empty() {
            return Err(unfit(name, "it has no tool"));
        }
        let mut by_name = BTreeMap::new();
        for tool in tools {
            let definition = tool.definition();
            let full = format!("mcp__{name}__{}", definition.name);
            if !is_tool_name(&definition.name) || full.len() > NAME_MAX {
                let why = "its full name is not 1 to 64 letters, digits, _ and -";
                return Err(unfit(&full, why));
            }
            let Some(input_schema) = object_schema(&definition.input_schema) else {
                return Err(unfit(&full, "its input schema is not one of an object"));
            };
            let listed = Listed {
                name: definition.name.clone(),
                description: definition.description,
                input_schema,
                annotations: Annotations {
                    read_only_hint: true,
                },
            };
            if by_name.insert(definition.name, (tool, listed)).is_some() {
                return Err(unfit(&full, "the toolset has two tools with this name"));
            }
        }
        let listed: Vec<_> = by_name.values().map(|(_, listed)| listed).collect();
        let listed = serde_json::to_string(&listed).map_err(|_| unfit(name, "it is no JSON"))?;
        let tools = by_name.into_iter().map(|(name, (tool, _))| (name, tool));
        Ok(Self {
            connector,
            tools: tools.collect(),
            // No name has a space.
            digest: digest(&format!("{name} {listed}")),
            listed,
        })
    }
}

fn digest(text: &str) -> Digest {
    Digest::new(content_hash(text)).expect("a digest is not empty")
}

/// What a model reads about one toolset. It has to get exactly these bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ListedToolset<'a> {
    /// The name of the MCP server.
    pub name: &'a str,
    /// The JSON array `tools` in the answer to `tools/list`.
    pub tools: &'a str,
    /// Of the name and the tools.
    pub digest: &'a Digest,
}

/// The tools of one session, and nothing else that is registered.
///
/// A vendor charges the start of a conversation at a lower price only while its bytes stay the
/// same, and the definitions of the tools come first. They are the same for everybody who has the
/// same toolsets, until another version of the product starts. The session keeps
/// [`Tools::digest`], and one that finds another digest later has to start anew.
#[derive(Clone)]
pub struct Tools {
    /// Each with its connection.
    toolsets: BTreeMap<String, (Arc<Toolset>, Option<String>)>,
    digest: Digest,
}

impl fmt::Debug for Tools {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tools")
            .field("toolsets", &self.toolsets.keys())
            .field("digest", &self.digest)
            .finish()
    }
}

impl Tools {
    pub(super) fn new(toolsets: BTreeMap<String, (Arc<Toolset>, Option<String>)>) -> Self {
        // Every digest has the same length.
        let all: String = toolsets
            .values()
            .map(|(set, _)| set.digest.as_str())
            .collect();
        let digest = digest(&all);
        Self { toolsets, digest }
    }

    /// Of all toolsets of the session.
    pub fn digest(&self) -> &Digest {
        &self.digest
    }

    pub fn definitions(&self) -> impl Iterator<Item = ListedToolset<'_>> {
        self.toolsets
            .iter()
            .map(|(name, (toolset, _))| ListedToolset {
                name,
                tools: &toolset.listed,
                digest: &toolset.digest,
            })
    }

    pub async fn call(
        &self,
        caller: Caller<'_>,
        toolset: &str,
        tool: &str,
        arguments: &str,
    ) -> Result<String, ToolError> {
        let found = self.toolsets.get(toolset);
        let found =
            found.and_then(|(set, connection)| Some((set, connection, set.tools.get(tool)?)));
        let Some((set, connection, tool)) = found else {
            let why = format!("this session has no tool {tool:?} of {toolset:?}");
            return Err(ToolError::Refused(why));
        };
        let Some(connector) = &set.connector else {
            return tool.call(caller, None, arguments).await;
        };
        let credential = match connection {
            Some(connection) => connector.credential(caller.tenant, connection).await,
            None => Ok(None),
        };
        let credential = credential.map_err(|error| ToolError::Failed(error.into()))?;
        let Some(credential) = credential else {
            let why = "this tool has no connection to its account now, and the user has to sign in";
            return Err(ToolError::Refused(why.into()));
        };
        let answer = tool.call(caller, Some(&credential), arguments).await;
        credential.hide_answer(answer)
    }
}
