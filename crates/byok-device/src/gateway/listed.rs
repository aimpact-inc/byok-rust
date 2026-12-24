use super::{Definition, Listed};
use byok_kernel::Digest;
use byok_runtime::OpenError;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use sha2::{Digest as _, Sha256};
use std::fmt::Write as _;

const FULL_NAME_LIMIT: usize = 64;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Tool<'a> {
    name: &'a str,
    description: &'a str,
    input_schema: &'a RawValue,
    annotations: Hints,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Hints {
    read_only_hint: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    destructive_hint: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    open_world_hint: Option<bool>,
}

/// What decides about an agent that only reads, in a list that came from anywhere.
#[derive(Deserialize)]
struct Known {
    name: String,
    #[serde(default)]
    annotations: Option<Value>,
}

impl Listed {
    /// Of tools that nobody has listed yet.
    pub fn new(server: &str, mut definitions: Vec<Definition>) -> Self {
        // A product that keeps its tools in a hash map would name them in another order every time.
        definitions.sort_by(|a, b| a.name.cmp(&b.name));
        let tools = definitions.iter().map(|tool| Tool {
            name: &tool.name,
            description: &tool.description,
            input_schema: &tool.input_schema,
            annotations: Hints {
                read_only_hint: tool.only_reads,
                // Without them a client takes the worst for granted.
                destructive_hint: tool.is_harmless.then_some(false),
                open_world_hint: tool.is_harmless.then_some(false),
            },
        });
        let Ok(tools) = serde_json::to_string(&tools.collect::<Vec<_>>()) else {
            unreachable!("texts and flags are always JSON")
        };
        Self::of(server.into(), tools)
    }

    /// Validates, canonically sorts, and digests tool objects discovered from an MCP server's
    /// `tools/list` response so prompt-cache stability (I12) holds even when an upstream server
    /// lists tools in an unstable order.
    pub(crate) fn from_mcp_tools(server: &str, tools: Vec<Value>) -> Result<Self, OpenError> {
        let is_plain = |byte: u8| byte.is_ascii_alphanumeric() || b"_-".contains(&byte);
        if server.is_empty() || !server.bytes().all(is_plain) {
            return Err(OpenError::Failed(format!(
                "invalid MCP server name `{server}`"
            )));
        }
        let mut named = Vec::with_capacity(tools.len());
        for tool in tools {
            let Some(object) = tool.as_object() else {
                return Err(OpenError::Failed(format!(
                    "the tools of {server} contain a non-object entry"
                )));
            };
            let Some(name) = object.get("name").and_then(Value::as_str) else {
                return Err(OpenError::Failed(format!(
                    "a tool of {server} has no string name"
                )));
            };
            let full = format!("mcp__{server}__{name}");
            if name.is_empty() || full.len() > FULL_NAME_LIMIT || !full.bytes().all(is_plain) {
                return Err(OpenError::Failed(format!(
                    "no model can call a tool with the name {full}"
                )));
            }
            if !object.get("inputSchema").is_some_and(Value::is_object) {
                return Err(OpenError::Failed(format!(
                    "tool {full} has no object inputSchema"
                )));
            }
            if let Some(annotations) = object.get("annotations")
                && !(annotations.is_object() || annotations.is_null())
            {
                return Err(OpenError::Failed(format!(
                    "tool {full} has invalid annotations"
                )));
            }
            named.push((name.to_owned(), tool));
        }
        named.sort_by(|(a, _), (b, _)| a.cmp(b));
        for pair in named.windows(2) {
            if pair[0].0 == pair[1].0 {
                let full = format!("mcp__{server}__{}", pair[0].0);
                return Err(OpenError::Failed(format!("two tools have the name {full}")));
            }
        }
        let sorted: Vec<Value> = named.into_iter().map(|(_, tool)| tool).collect();
        let Ok(tools) = serde_json::to_string(&sorted) else {
            unreachable!("serde_json::Value is always valid JSON")
        };
        Ok(Self::of(server.into(), tools))
    }

    fn of(server: String, tools: String) -> Self {
        let mut digest = String::new();
        // No name has a space.
        for byte in Sha256::digest(format!("{server} {tools}")) {
            let _ = write!(digest, "{byte:02x}");
        }
        let Ok(digest) = Digest::new(digest) else {
            unreachable!("it is not empty")
        };
        Self {
            server,
            tools,
            digest,
        }
    }

    /// Only the tools that say of themselves that they only read (when `trust_read_only_hint` is
    /// true), and those that are in `also`. What stays keeps its bytes.
    pub(super) fn for_read_only(
        self,
        trust_read_only_hint: bool,
        also: impl Fn(&str) -> bool,
    ) -> Result<Self, OpenError> {
        let all: Vec<&RawValue> =
            serde_json::from_str(&self.tools).map_err(|error| self.no_list(&error))?;
        let mut kept = Vec::with_capacity(all.len());
        for tool in &all {
            let known: Known =
                serde_json::from_str(tool.get()).map_err(|error| self.no_list(&error))?;
            let read_only_hint = trust_read_only_hint
                && known
                    .annotations
                    .as_ref()
                    .and_then(|annotations| annotations.get("readOnlyHint"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
            if read_only_hint || also(&known.name) {
                kept.push(tool.get());
            }
        }
        if kept.len() == all.len() {
            return Ok(self);
        }
        let kept = format!("[{}]", kept.join(","));
        Ok(Self::of(self.server, kept))
    }

    pub(super) fn no_list(&self, error: &serde_json::Error) -> OpenError {
        OpenError::Failed(format!("the tools of {} are no list: {error}", self.server))
    }
}
