//! Tools that an agent calls without asking anybody, because they change nothing.

use super::{Unfit, unfit};
use crate::http::Failure;
use crate::http::secret::content_hash;
use async_trait::async_trait;
use byok_kernel::{Digest, TenantId};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// The longest name of a tool that every vendor takes.
const NAME_MAX: usize = 64;

/// What a model reads about a tool. It must not hold what changes, such as a date or the name of
/// an account.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Definition {
    pub name: String,
    pub description: String,
    /// JSON Schema of an object. The model gets these bytes.
    pub input_schema: String,
}

/// A tool that changes nothing, here or elsewhere. An agent may call it side by side with others,
/// and again when an answer was lost. What changes something is no tool.
#[async_trait]
pub trait Tool: Send + Sync {
    /// Asked once, when the tool is registered.
    fn definition(&self) -> Definition;

    /// `arguments` is what the model wrote. Only the tool checks it. The tenant is the one of the
    /// session. A tool never takes it from the arguments.
    async fn call(&self, tenant: &TenantId, arguments: &str) -> Result<String, ToolError>;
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
    tools: BTreeMap<String, Box<dyn Tool>>,
    /// The definitions as text, made once.
    listed: String,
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

/// Lower case words with `-` or `_` between them. That is a toolset id of wire v9 without dots, and
/// it holds no `__`, so the full name of a tool has one meaning.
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

/// The schema, when it is one of an object. A vendor refuses the whole request for any other.
fn object_schema(text: String) -> Option<Box<RawValue>> {
    #[derive(Deserialize)]
    struct Schema {
        r#type: String,
    }
    let schema: Schema = serde_json::from_str(&text).ok()?;
    let is_object = schema.r#type == "object";
    is_object.then(|| RawValue::from_string(text).ok())?
}

impl Toolset {
    pub(super) fn new(name: &str, tools: Vec<Box<dyn Tool>>) -> Result<Self, Unfit> {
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
            let Some(input_schema) = object_schema(definition.input_schema) else {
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
            tools: tools.collect(),
            listed,
        })
    }
}

/// The tools of one session, and nothing else that is registered.
///
/// A vendor charges the start of a conversation at a lower price only while its bytes stay the
/// same, and the definitions of the tools come first. They are the same for everybody who has the
/// same toolsets, until another version of the product starts. The session keeps
/// [`Tools::digest`], and one that finds another digest later has to start anew.
#[derive(Clone)]
pub struct Tools {
    toolsets: BTreeMap<String, Arc<Toolset>>,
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
    pub(super) fn new(toolsets: BTreeMap<String, Arc<Toolset>>) -> Self {
        let mut text = String::new();
        for (name, toolset) in &toolsets {
            // Neither a name nor a digest holds a space or the end of a line.
            text += &format!("{name} {}\n", content_hash(&toolset.listed));
        }
        let digest = Digest::new(content_hash(&text)).expect("a digest is not empty");
        Self { toolsets, digest }
    }

    pub fn digest(&self) -> &Digest {
        &self.digest
    }

    /// Each toolset with its tools, as the `tools` of an answer to `tools/list` of MCP. Send these
    /// bytes, and do not parse them on the way.
    pub fn definitions(&self) -> impl Iterator<Item = (&str, &str)> {
        let toolsets = self.toolsets.iter();
        toolsets.map(|(name, toolset)| (name.as_str(), toolset.listed.as_str()))
    }

    pub async fn call(
        &self,
        tenant: &TenantId,
        toolset: &str,
        tool: &str,
        arguments: &str,
    ) -> Result<String, ToolError> {
        let found = self.toolsets.get(toolset);
        let Some(tool) = found.and_then(|toolset| toolset.tools.get(tool)) else {
            let why = format!("this session has no tool {tool:?} of {toolset:?}");
            return Err(ToolError::Refused(why));
        };
        tool.call(tenant, arguments).await
    }
}
