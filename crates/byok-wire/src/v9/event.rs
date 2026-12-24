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

/// Harness todo tools whose latest readable call folds into [`TodoProgress`].
pub const HARNESS_TODO_TOOLS: [&str; 3] = ["todo", "TodoWrite", "update_plan"];

/// Completed and total step counts folded from a task's latest readable harness todo list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TodoProgress {
    pub done: usize,
    pub total: usize,
}

/// Folds `task.progress` events into `{ done, total }` from the latest readable todo call in
/// [`HARNESS_TODO_TOOLS`]: Pi's `todo` once it succeeded (list in `output.result.details.tasks`),
/// Claude Code's `TodoWrite` (`input.todos`) and Codex's `update_plan` (`input.plan`) once they
/// did not fail. Spilled or malformed calls are skipped so the previous readable snapshot stays;
/// a readable empty list clears progress and yields `None`.
pub fn todo_progress<'a>(events: impl IntoIterator<Item = &'a AgentEvent>) -> Option<TodoProgress> {
    let mut pending_by_id: std::collections::HashMap<&'a str, &'a AgentEvent> =
        std::collections::HashMap::new();
    let mut last_unnamed: std::collections::HashMap<&'a str, &'a AgentEvent> =
        std::collections::HashMap::new();
    let mut latest: Option<Option<TodoProgress>> = None;

    for event in events {
        match event {
            AgentEvent::ToolUse {
                tool, tool_call_id, ..
            } if HARNESS_TODO_TOOLS.contains(&tool.as_str()) => {
                if let Some(id) = tool_call_id.as_ref() {
                    pending_by_id.insert(id.as_str(), event);
                } else {
                    last_unnamed.insert(tool.as_str(), event);
                }
            }
            AgentEvent::ToolResult {
                tool,
                output,
                tool_call_id,
                is_error,
                spill,
                ..
            } if HARNESS_TODO_TOOLS.contains(&tool.as_str()) => {
                let matched_use = tool_call_id
                    .as_ref()
                    .and_then(|id| pending_by_id.remove(id.as_str()))
                    .or_else(|| last_unnamed.remove(tool.as_str()));
                if let Some(parsed) = read_todo_result(
                    tool.as_str(),
                    matched_use,
                    output.as_ref(),
                    *is_error,
                    spill.as_ref(),
                ) {
                    latest = Some(parsed);
                }
            }
            AgentEvent::Progress { .. }
            | AgentEvent::ToolUse { .. }
            | AgentEvent::ToolResult { .. }
            | AgentEvent::Artifact { .. }
            | AgentEvent::TurnEnd {}
            | AgentEvent::ServiceTier { .. }
            | AgentEvent::Error { .. }
            | AgentEvent::SubagentStart { .. }
            | AgentEvent::SubagentEnd { .. }
            | AgentEvent::Usage { .. } => {}
        }
    }
    latest.flatten()
}

/// Folds wire [`ReceivedEvent`] batches into [`TodoProgress`], ignoring unrecognized event types.
pub fn received_todo_progress<'a>(
    events: impl IntoIterator<Item = &'a ReceivedEvent>,
) -> Option<TodoProgress> {
    todo_progress(events.into_iter().filter_map(|event| match event {
        ReceivedEvent::Known(known) => Some(known.as_ref()),
        ReceivedEvent::Unrecognized(_) => None,
    }))
}

/// Reports whether `result` (paired with its matching `ToolUse`, if any) is a readable harness
/// todo result that [`todo_progress`] will fold.
///
/// Both non-empty snapshots and readable empty clears return `true`; failed, spilled, or malformed
/// results return `false` so overflow buffers never evict a valid snapshot for an unreadable one.
pub fn is_readable_todo_result(result: &AgentEvent, matched_use: Option<&AgentEvent>) -> bool {
    let AgentEvent::ToolResult {
        tool,
        output,
        is_error,
        spill,
        ..
    } = result
    else {
        return false;
    };
    read_todo_result(
        tool.as_str(),
        matched_use,
        output.as_ref(),
        *is_error,
        spill.as_ref(),
    )
    .is_some()
}

fn read_todo_result(
    tool: &str,
    matched_use: Option<&AgentEvent>,
    output: Option<&ToolValue>,
    is_error: Option<bool>,
    result_spill: Option<&Spill>,
) -> Option<Option<TodoProgress>> {
    match tool {
        "todo" => {
            if is_error != Some(false) || result_spill.is_some() {
                return None;
            }
            let Json::Object(root) = output?.json() else {
                return None;
            };
            let Json::Object(result) = root.get("result")? else {
                return None;
            };
            let Json::Object(details) = result.get("details")? else {
                return None;
            };
            let Json::Array(tasks) = details.get("tasks")? else {
                return None;
            };
            count_todo_entries(tasks, true)
        }
        "TodoWrite" | "update_plan" => {
            if is_error == Some(true) {
                return None;
            }
            let Some(AgentEvent::ToolUse { input, spill, .. }) = matched_use else {
                return None;
            };
            if spill.is_some() {
                return None;
            }
            let Json::Object(root) = input.as_ref()?.json() else {
                return None;
            };
            let key = if tool == "TodoWrite" { "todos" } else { "plan" };
            let Json::Array(entries) = root.get(key)? else {
                return None;
            };
            count_todo_entries(entries, false)
        }
        _ => None,
    }
}

fn count_todo_entries(entries: &[Json], allow_deleted: bool) -> Option<Option<TodoProgress>> {
    let mut done = 0usize;
    let mut total = 0usize;
    for entry in entries {
        let Json::Object(row) = entry else {
            return None;
        };
        let Some(Json::String(status)) = row.get("status") else {
            return None;
        };
        match status.as_str() {
            "pending" | "in_progress" => total += 1,
            "completed" => {
                total += 1;
                done += 1;
            }
            "deleted" if allow_deleted => {}
            _ => return None,
        }
    }
    Some((total > 0).then_some(TodoProgress { done, total }))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn tool_use(tool: &str, call_id: &str, input: &str, spilled: bool) -> AgentEvent {
        let spill = spilled.then(|| Spill {
            field: SpilledField::Input,
            total_bytes: Count::new(100).unwrap(),
            omitted_bytes: Count::new(50).unwrap(),
            content_type: SpilledContentType::Json,
            bytes: SpilledBytes::NotStored(UnstoredReason::new("too long").unwrap()),
        });
        AgentEvent::ToolUse {
            agent_path: None,
            tool: tool.into(),
            mcp: None,
            input: Some(ToolValue::new(Json::parse(input).unwrap()).unwrap()),
            tool_call_id: Some(ToolCallId::new(call_id).unwrap()),
            spill,
        }
    }

    fn tool_result(
        tool: &str,
        call_id: &str,
        output: &str,
        is_error: Option<bool>,
        spilled: bool,
    ) -> AgentEvent {
        let spill = spilled.then(|| Spill {
            field: SpilledField::Output,
            total_bytes: Count::new(100).unwrap(),
            omitted_bytes: Count::new(50).unwrap(),
            content_type: SpilledContentType::Json,
            bytes: SpilledBytes::NotStored(UnstoredReason::new("too long").unwrap()),
        });
        AgentEvent::ToolResult {
            agent_path: None,
            tool: tool.into(),
            mcp: None,
            output: Some(ToolValue::new(Json::parse(output).unwrap()).unwrap()),
            tool_call_id: Some(ToolCallId::new(call_id).unwrap()),
            is_error,
            spill,
        }
    }

    #[test]
    fn folds_codex_claude_and_pi_todo_progress_and_skips_bad_or_failed_calls() {
        let events = vec![
            tool_use(
                "update_plan",
                "codex:update_plan:1",
                r#"{"plan":[
                    {"step":"one","status":"completed"},
                    {"step":"two","status":"completed"},
                    {"step":"three","status":"completed"},
                    {"step":"four","status":"in_progress"},
                    {"step":"five","status":"pending"}
                ]}"#,
                false,
            ),
            tool_result(
                "update_plan",
                "codex:update_plan:1",
                r#"{"status":"completed"}"#,
                Some(false),
                false,
            ),
            // Failed update must not overwrite the last readable 3/5 snapshot.
            tool_use(
                "update_plan",
                "codex:update_plan:2",
                r#"{"plan":[{"step":"bad","status":"pending"}]}"#,
                false,
            ),
            tool_result(
                "update_plan",
                "codex:update_plan:2",
                r#""err""#,
                Some(true),
                false,
            ),
            // Spilled input must also be skipped.
            tool_use(
                "TodoWrite",
                "toolu_spill",
                r#"{"todos":[{"content":"a","status":"completed"}]}"#,
                true,
            ),
            tool_result("TodoWrite", "toolu_spill", r#""ok""#, Some(false), false),
        ];
        assert_eq!(
            todo_progress(&events),
            Some(TodoProgress { done: 3, total: 5 })
        );

        // Claude Code TodoWrite with omitted isError still counts (list lives in input).
        let claude = vec![
            tool_use(
                "TodoWrite",
                "toolu_1",
                r#"{"todos":[
                    {"content":"a","status":"completed"},
                    {"content":"b","status":"completed"},
                    {"content":"c","status":"in_progress"},
                    {"content":"d","status":"pending"}
                ]}"#,
                false,
            ),
            tool_result("TodoWrite", "toolu_1", r#""ok""#, None, false),
        ];
        assert_eq!(
            todo_progress(&claude),
            Some(TodoProgress { done: 2, total: 4 })
        );

        // Empty readable plan clears progress to None.
        let cleared = vec![
            claude[0].clone(),
            claude[1].clone(),
            tool_use(
                "update_plan",
                "codex:update_plan:9",
                r#"{"plan":[]}"#,
                false,
            ),
            tool_result(
                "update_plan",
                "codex:update_plan:9",
                r#"{"status":"completed"}"#,
                Some(false),
                false,
            ),
        ];
        assert_eq!(todo_progress(&cleared), None);

        // Pi todo counts non-deleted tasks from output only on explicit is_error == Some(false).
        let pi_ok = vec![
            tool_use("todo", "p1", r#"{}"#, false),
            tool_result(
                "todo",
                "p1",
                r#"{"result":{"details":{"tasks":[
                    {"status":"completed"},
                    {"status":"deleted"},
                    {"status":"pending"}
                ]}}}"#,
                Some(false),
                false,
            ),
        ];
        assert_eq!(
            todo_progress(&pi_ok),
            Some(TodoProgress { done: 1, total: 2 })
        );
        let pi_unknown = vec![
            tool_use("todo", "p2", r#"{}"#, false),
            tool_result(
                "todo",
                "p2",
                r#"{"result":{"details":{"tasks":[{"status":"completed"}]}}}"#,
                None,
                false,
            ),
        ];
        assert_eq!(todo_progress(&pi_unknown), None);

        assert!(is_readable_todo_result(&pi_ok[1], Some(&pi_ok[0])));
        assert!(!is_readable_todo_result(
            &pi_unknown[1],
            Some(&pi_unknown[0])
        ));
        let pi_malformed = tool_result("todo", "p3", r#"{"result":"bad"}"#, Some(false), false);
        assert!(!is_readable_todo_result(&pi_malformed, None));
        let pi_clear = tool_result(
            "todo",
            "p4",
            r#"{"result":{"details":{"tasks":[]}}}"#,
            Some(false),
            false,
        );
        assert!(is_readable_todo_result(&pi_clear, None));
    }
}
