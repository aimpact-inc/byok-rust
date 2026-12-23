//! Agent events, the content of a `task.progress`.

use super::common::{BlobRef, ModelName, NonEmpty, ServiceTier, ToolCallId};
use super::format::length;
use super::json::{Json, Object};
use super::schema::{
    Count, Fields, FreeJson, List, Positive, Result, Rule, Wire, closed, member, object,
    put_member, record, tagged, text,
};

text! {
    AgentPathSegment = |text| length(text, 1, 128);
    /// Why spilled bytes are not readable. It is a short diagnostic and never the bytes.
    UnstoredReason = |text| length(text, 1, 512);
}

/// The input or output of a tool. It sits in an event, in the list, in the payload.
pub type ToolValue = FreeJson<3>;

/// The subagents from the root to the one that made the event. A root event has none.
pub type AgentPath = List<AgentPathSegment, 1, 16>;

record! {
    /// The MCP server and tool behind a tool call.
    strict McpTool {
        server: NonEmpty = "server",
        tool: NonEmpty = "tool",
    }
}

closed! { SpilledField { Input = "input", Output = "output", } }
closed! { SpilledContentType { Json = "application/json", } }

record! {
    /// Says that the input or output beside it is only a preview.
    strict Spill {
        field: SpilledField = "field",
        total_bytes: Count = "totalBytes",
        omitted_bytes: Count = "omittedBytes",
        content_type: SpilledContentType = "contentType",
        bytes: SpilledBytes = ..,
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum SpilledBytes {
    Stored(BlobRef),
    NotStored(UnstoredReason),
}

impl Fields for SpilledBytes {
    fn take(object: &mut Object) -> Result<Self> {
        let blob: Option<BlobRef> = member(object, "blob")?;
        let reason: Option<UnstoredReason> = member(object, "unstoredReason")?;
        match (blob, reason) {
            (Some(blob), None) => Ok(Self::Stored(blob)),
            (None, Some(reason)) => Ok(Self::NotStored(reason)),
            _ => Err(Rule::Relation("must have exactly one of `blob` and `unstoredReason`").into()),
        }
    }

    fn put(&self, object: &mut Object) {
        match self {
            Self::Stored(blob) => put_member(object, "blob", blob),
            Self::NotStored(reason) => put_member(object, "unstoredReason", reason),
        }
    }
}

closed! { ContextSource { Provider = "provider", Estimate = "estimate", } }

tagged! {
    strip AgentEvent by "type" {
        Progress = "progress" {
            text: String = "text",
            agent_path: Option<AgentPath> = "agentPath",
        }
        ToolUse = "tool_use" {
            agent_path: Option<AgentPath> = "agentPath",
            tool: String = "tool",
            mcp: Option<McpTool> = "mcp",
            input: Option<ToolValue> = "input",
            tool_call_id: Option<ToolCallId> = "toolCallId",
            spill: Option<Spill> = "spill",
        }
        ToolResult = "tool_result" {
            agent_path: Option<AgentPath> = "agentPath",
            tool: String = "tool",
            mcp: Option<McpTool> = "mcp",
            output: Option<ToolValue> = "output",
            tool_call_id: Option<ToolCallId> = "toolCallId",
            is_error: Option<bool> = "isError",
            spill: Option<Spill> = "spill",
        }
        Artifact = "artifact" {
            name: String = "name",
            content_type: String = "contentType",
        }
        TurnEnd = "turn_end" {}
        ServiceTier = "service_tier" {
            service_tier: ServiceTier = "serviceTier",
        }
        Error = "error" {
            message: String = "message",
            agent_path: Option<AgentPath> = "agentPath",
        }
        SubagentStart = "subagent_start" {
            agent_path: AgentPath = "agentPath",
        }
        SubagentEnd = "subagent_end" {
            agent_path: AgentPath = "agentPath",
        }
        Usage = "usage" {
            agent_path: Option<AgentPath> = "agentPath",
            input_tokens: Option<Count> = "inputTokens",
            cached_input_tokens: Option<Count> = "cachedInputTokens",
            cache_write_input_tokens: Option<Count> = "cacheWriteInputTokens",
            output_tokens: Option<Count> = "outputTokens",
            reasoning_tokens: Option<Count> = "reasoningTokens",
            total_tokens: Option<Count> = "totalTokens",
            context_tokens: Option<Count> = "contextTokens",
            context_window: Option<Positive> = "contextWindow",
            context_source: Option<ContextSource> = "contextSource",
            /// The model that served the call, as the runtime reported it.
            model: Option<ModelName> = "model",
        }
    }
}

/// An event of a batch. A newer peer may send a type that this version does not know.
#[derive(Clone, Debug, PartialEq)]
pub enum ReceivedEvent {
    Known(Box<AgentEvent>),
    Unrecognized(OpenObject),
}

impl Wire for ReceivedEvent {
    fn read(json: Json) -> Result<Self> {
        let object = object(json)?;
        // A malformed event of a known type stays an error.
        match object.get("type") {
            Some(Json::String(name)) if !AgentEvent::TAGS.contains(&name.as_str()) => {
                Ok(Self::Unrecognized(OpenObject::new("type", object)))
            }
            _ => Box::<AgentEvent>::read(Json::Object(object)).map(Self::Known),
        }
    }

    fn write(&self) -> Json {
        match self {
            Self::Known(event) => event.write(),
            Self::Unrecognized(object) => object.write(),
        }
    }
}

/// An object of a kind that this version does not know, with every field that it came with.
#[derive(Clone, Debug, PartialEq)]
pub struct OpenObject(Object);

impl OpenObject {
    /// zod writes the field that it knows first, and never copies `__proto__`.
    pub(super) fn new(tag: &str, mut object: Object) -> Self {
        let tag_value = object.take(tag).map(|value| (tag.to_owned(), value));
        object.take("__proto__");
        let rest = object
            .iter()
            .map(|(key, value)| (key.to_owned(), value.clone()));
        Self(tag_value.into_iter().chain(rest).collect())
    }

    pub fn fields(&self) -> &Object {
        &self.0
    }

    pub(super) fn write(&self) -> Json {
        Json::Object(self.0.clone())
    }
}
