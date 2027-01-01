//! Session-scoped task list tool (`todo`) for the built-in Pi agent.
//!
//! Keeps an in-memory task list isolated to each [`Session`](super::Session) and returns a
//! structured `details` snapshot (`{ action, tasks, nextId }`) alongside human-readable text.
//! `pi-runtime` preserves the raw response in `tool_execution_end.result.details.externalToolResult`
//! without sending `details` to the model, and `byok-worker` projects it onto the wire `v10`
//! `output.result.details.tasks` shape that `byok_wire::v10::event::todo_progress` folds.

use super::{Answer, Call, Definition, Session, Stop, lock};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// Maximum number of tasks retained in one session's todo store.
const MAX_TASKS: usize = 200;
/// Per-field byte caps keep task text bounded so tool responses and progress snapshots never spill
/// the wire progress frame or approach the `pi-runtime` RPC line limit.
const MAX_SUBJECT_BYTES: usize = 512;
const MAX_ACTIVE_FORM_BYTES: usize = 256;
const MAX_OWNER_BYTES: usize = 256;
const MAX_DESCRIPTION_BYTES: usize = 16 * 1024;
/// Metadata bounds prevent deeply nested JSON from tripping `serde_json`'s 128-level recursion
/// limit across `pi-runtime` RPC envelopes and keep stored metadata compact.
const MAX_METADATA_KEYS: usize = 32;
const MAX_METADATA_KEY_BYTES: usize = 128;
const MAX_METADATA_DEPTH: usize = 8;
const MAX_METADATA_BYTES: usize = 4 * 1024;
/// Maximum display bytes returned in a single tool text response.
const MAX_CONTENT_BYTES: usize = 32 * 1024;
/// Maximum JSON-escaped bytes per string projected into the slim `details.tasks` progress snapshot
/// so 200 tasks stay well under the 64 KiB `task.progress` event budget.
const MAX_SNAPSHOT_SUBJECT_BYTES: usize = 100;
const MAX_SNAPSHOT_ACTIVE_FORM_BYTES: usize = 50;

/// Tool definition advertised to the built-in Pi agent.
///
/// `reads_only` is `false` because mutations change session state and must run sequentially
/// (`parallel: false`), while `super::is_for_read_only` still exposes `todo` in `Launch::read_only`
/// sessions because it touches nothing outside the session.
pub(super) fn definition() -> Definition {
    Definition {
        name: "todo".into(),
        description: "Manage a session-scoped task list to track multi-step progress. Actions: \
            create (add one task via subject, or multiple independent tasks via tasks[]), update \
            (change status, fields, or dependencies of a task by id), list (list tasks, optionally \
            filtered by status), get (inspect one task by id), delete (tombstone a task by id), \
            clear (remove all tasks). Statuses: pending, in_progress, completed, deleted."
            .into(),
        input_schema: json!({
            "type": "object",
            "required": ["action"],
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["create", "update", "list", "get", "delete", "clear"],
                    "description": "Operation to perform on the session task list"
                },
                "subject": {
                    "type": "string",
                    "description": "Task subject line (required for create unless tasks[] is set)"
                },
                "description": {
                    "type": "string",
                    "description": "Long-form task description"
                },
                "activeForm": {
                    "type": "string",
                    "description": "Present-continuous label shown while status is in_progress (e.g. 'writing tests')"
                },
                "status": {
                    "type": "string",
                    "enum": ["pending", "in_progress", "completed", "deleted"],
                    "description": "Target status on update, or status filter on list"
                },
                "blockedBy": {
                    "type": "array",
                    "items": { "type": "integer", "minimum": 1 },
                    "description": "Initial prerequisite task ids (create only)"
                },
                "addBlockedBy": {
                    "type": "array",
                    "items": { "type": "integer", "minimum": 1 },
                    "description": "Task ids to add to blockedBy (update only)"
                },
                "removeBlockedBy": {
                    "type": "array",
                    "items": { "type": "integer", "minimum": 1 },
                    "description": "Task ids to remove from blockedBy (update only)"
                },
                "owner": {
                    "type": "string",
                    "description": "Owner assigned to this task"
                },
                "metadata": {
                    "type": "object",
                    "description": "Arbitrary metadata; pass null for a key on update to delete that key"
                },
                "id": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Positive integer task id (required for update, get, delete)"
                },
                "includeDeleted": {
                    "type": "boolean",
                    "description": "If true, list returns deleted (tombstoned) tasks as well. Default: false."
                },
                "tasks": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["subject"],
                        "properties": {
                            "subject": {
                                "type": "string",
                                "description": "Task subject line"
                            },
                            "description": {
                                "type": "string",
                                "description": "Long-form task description"
                            },
                            "activeForm": {
                                "type": "string",
                                "description": "Present-continuous label shown while status is in_progress"
                            },
                            "blockedBy": {
                                "type": "array",
                                "items": { "type": "integer", "minimum": 1 },
                                "description": "Existing prerequisite task ids this item waits on"
                            },
                            "owner": {
                                "type": "string",
                                "description": "Owner assigned to this task"
                            },
                            "metadata": {
                                "type": "object",
                                "description": "Arbitrary metadata"
                            }
                        }
                    },
                    "description": "Batch create: independent tasks in one call (mutually exclusive with subject)"
                }
            }
        }),
        reads_only: false,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Action {
    Create,
    Update,
    List,
    Get,
    Delete,
    Clear,
}

impl Action {
    fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Update => "update",
            Self::List => "list",
            Self::Get => "get",
            Self::Delete => "delete",
            Self::Clear => "clear",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum TaskStatus {
    Pending,
    InProgress,
    Completed,
    Deleted,
}

impl TaskStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::InProgress => "in_progress",
            Self::Completed => "completed",
            Self::Deleted => "deleted",
        }
    }

    /// Four-state transition invariant: `completed` can only stay `completed` or move to `deleted`,
    /// and `deleted` is strictly terminal (matching `delete`, even `deleted → deleted` fails).
    /// Non-deleted same-status transitions remain idempotent no-ops.
    fn can_transition_to(self, target: Self) -> bool {
        match self {
            Self::Pending => matches!(
                target,
                Self::Pending | Self::InProgress | Self::Completed | Self::Deleted
            ),
            Self::InProgress => matches!(
                target,
                Self::Pending | Self::InProgress | Self::Completed | Self::Deleted
            ),
            Self::Completed => matches!(target, Self::Completed | Self::Deleted),
            Self::Deleted => false,
        }
    }
}

impl fmt::Display for TaskStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Task {
    id: u64,
    subject: String,
    description: Option<String>,
    active_form: Option<String>,
    status: TaskStatus,
    blocked_by: Vec<u64>,
    owner: Option<String>,
    metadata: BTreeMap<String, Value>,
}

/// Slim progress projection emitted in `Answer.details.tasks`.
///
/// Omits `description`, `metadata`, `owner`, and `blockedBy` so a full 200-task store stays well
/// under the 64 KiB `task.progress` event budget and never nests deep user metadata into RPC
/// envelopes.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SnapshotTask {
    id: u64,
    subject: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_form: Option<String>,
    status: TaskStatus,
}

/// Per-session in-memory todo state.
#[derive(Clone, Debug)]
pub(super) struct TodoStore {
    tasks: Vec<Task>,
    next_id: u64,
}

impl Default for TodoStore {
    fn default() -> Self {
        Self {
            tasks: Vec::new(),
            next_id: 1,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateTaskInput {
    subject: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    active_form: Option<String>,
    #[serde(default)]
    blocked_by: Option<Vec<u64>>,
    #[serde(default)]
    owner: Option<String>,
    #[serde(default)]
    metadata: Option<BTreeMap<String, Value>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Todo {
    action: Action,
    #[serde(default)]
    subject: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    active_form: Option<String>,
    #[serde(default)]
    status: Option<TaskStatus>,
    #[serde(default)]
    blocked_by: Option<Vec<u64>>,
    #[serde(default)]
    add_blocked_by: Option<Vec<u64>>,
    #[serde(default)]
    remove_blocked_by: Option<Vec<u64>>,
    #[serde(default)]
    owner: Option<String>,
    #[serde(default)]
    metadata: Option<BTreeMap<String, Value>>,
    #[serde(default)]
    id: Option<u64>,
    #[serde(default)]
    include_deleted: Option<bool>,
    #[serde(default)]
    tasks: Option<Vec<CreateTaskInput>>,
}

/// Strictly validates raw tool arguments with fail-closed semantics (no fuzzy type coercions,
/// no explicit `null` optionals, and no unknown fields).
pub(super) fn parse(arguments: Value) -> Result<Box<dyn Call>, String> {
    Ok(Box::new(parse_todo(arguments)?))
}

fn parse_todo(arguments: Value) -> Result<Todo, String> {
    let Some(object) = arguments.as_object() else {
        return Err("Validation failed for tool \"todo\": arguments must be a JSON object".into());
    };
    reject_null_fields(object, "")?;
    if let Some(Value::Array(items)) = object.get("tasks") {
        for (index, item) in items.iter().enumerate() {
            if let Some(item_object) = item.as_object() {
                reject_null_fields(item_object, &format!("tasks[{index}]."))?;
            }
        }
    }
    let call: Todo = serde_json::from_value(arguments)
        .map_err(|error| format!("Validation failed for tool \"todo\": {error}"))?;
    call.check()?;
    Ok(call)
}

fn reject_null_fields(object: &serde_json::Map<String, Value>, prefix: &str) -> Result<(), String> {
    for (key, value) in object {
        if value.is_null() {
            return Err(format!(
                "Validation failed for tool \"todo\": field \"{prefix}{key}\" must not be null"
            ));
        }
    }
    Ok(())
}

impl Todo {
    fn reject_unexpected_fields(&self, fields: &[(&str, bool)]) -> Result<(), String> {
        let unexpected: Vec<&str> = fields
            .iter()
            .filter_map(|(name, present)| present.then_some(*name))
            .collect();
        if unexpected.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "action \"{}\" does not accept field(s): {}",
                self.action.as_str(),
                unexpected.join(", ")
            ))
        }
    }

    fn check_positive_id(label: &str, id: u64) -> Result<(), String> {
        if id == 0 {
            return Err(format!("{label} must be a positive integer (>= 1)"));
        }
        Ok(())
    }

    fn check_ids(label: &str, ids: Option<&[u64]>) -> Result<(), String> {
        if let Some(ids) = ids {
            if ids.len() > MAX_TASKS {
                return Err(format!("{label} cannot exceed {MAX_TASKS} entries"));
            }
            for &id in ids {
                Self::check_positive_id(label, id)?;
            }
        }
        Ok(())
    }

    fn check_subject(label: &str, subject: &str, empty_message: &str) -> Result<(), String> {
        if subject.len() > MAX_SUBJECT_BYTES {
            return Err(format!("{label} exceeds {MAX_SUBJECT_BYTES} bytes"));
        }
        if sanitize_terminal_text(subject).trim().is_empty() {
            return Err(empty_message.into());
        }
        Ok(())
    }

    fn check_opt_len(label: &str, value: Option<&str>, max_bytes: usize) -> Result<(), String> {
        if let Some(text) = value
            && text.len() > max_bytes
        {
            return Err(format!("{label} exceeds {max_bytes} bytes"));
        }
        Ok(())
    }

    fn check_metadata_input(
        label: &str,
        metadata: Option<&BTreeMap<String, Value>>,
        allow_patch_headroom: bool,
    ) -> Result<(), String> {
        let Some(map) = metadata else {
            return Ok(());
        };
        if map.len() > MAX_METADATA_KEYS * 2 {
            return Err(format!("{label} exceeds {MAX_METADATA_KEYS} keys"));
        }
        for (key, value) in map {
            if key.len() > MAX_METADATA_KEY_BYTES {
                return Err(format!(
                    "{label} key exceeds {MAX_METADATA_KEY_BYTES} bytes"
                ));
            }
            if !value.is_null() && !within_json_depth(value, MAX_METADATA_DEPTH) {
                return Err(format!(
                    "{label}.{key} exceeds maximum nesting depth ({MAX_METADATA_DEPTH})"
                ));
            }
        }
        let raw_bytes = serde_json::to_vec(map)
            .map(|bytes| bytes.len())
            .unwrap_or(usize::MAX);
        if raw_bytes > MAX_METADATA_BYTES * 2 {
            return Err(format!("{label} exceeds {MAX_METADATA_BYTES} bytes"));
        }
        if !allow_patch_headroom {
            let stored: BTreeMap<&String, &Value> =
                map.iter().filter(|(_, value)| !value.is_null()).collect();
            validate_metadata_entries(label, &stored)?;
        }
        Ok(())
    }
}

fn validate_stored_metadata(label: &str, map: &BTreeMap<String, Value>) -> Result<(), String> {
    let entries: BTreeMap<&String, &Value> = map.iter().collect();
    validate_metadata_entries(label, &entries)
}

fn validate_metadata_entries(
    label: &str,
    entries: &BTreeMap<&String, &Value>,
) -> Result<(), String> {
    if entries.len() > MAX_METADATA_KEYS {
        return Err(format!("{label} exceeds {MAX_METADATA_KEYS} keys"));
    }
    for (key, value) in entries {
        if key.len() > MAX_METADATA_KEY_BYTES {
            return Err(format!(
                "{label} key exceeds {MAX_METADATA_KEY_BYTES} bytes"
            ));
        }
        if !within_json_depth(value, MAX_METADATA_DEPTH) {
            return Err(format!(
                "{label}.{key} exceeds maximum nesting depth ({MAX_METADATA_DEPTH})"
            ));
        }
    }
    let bytes = serde_json::to_vec(entries)
        .map(|encoded| encoded.len())
        .unwrap_or(usize::MAX);
    if bytes > MAX_METADATA_BYTES {
        return Err(format!("{label} exceeds {MAX_METADATA_BYTES} bytes"));
    }
    Ok(())
}

/// Iterative nesting depth check so deeply nested JSON cannot overflow the stack.
fn within_json_depth(root: &Value, max_depth: usize) -> bool {
    let mut stack = vec![(root, 0usize)];
    while let Some((value, depth)) = stack.pop() {
        match value {
            Value::Array(items) => {
                let next = depth + 1;
                if next > max_depth {
                    return false;
                }
                for item in items {
                    stack.push((item, next));
                }
            }
            Value::Object(entries) => {
                let next = depth + 1;
                if next > max_depth {
                    return false;
                }
                for entry in entries.values() {
                    stack.push((entry, next));
                }
            }
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
        }
    }
    true
}

impl Call for Todo {
    fn check(&self) -> Result<(), String> {
        match self.action {
            Action::Create => {
                self.reject_unexpected_fields(&[
                    ("id", self.id.is_some()),
                    ("status", self.status.is_some()),
                    ("addBlockedBy", self.add_blocked_by.is_some()),
                    ("removeBlockedBy", self.remove_blocked_by.is_some()),
                    ("includeDeleted", self.include_deleted.is_some()),
                ])?;
                match (&self.subject, &self.tasks) {
                    (Some(_), Some(_)) => {
                        return Err("create requires subject or tasks[], not both".into());
                    }
                    (None, None) => {
                        return Err("subject required for create".into());
                    }
                    (Some(subject), None) => {
                        Self::check_subject("subject", subject, "subject required for create")?;
                        Self::check_opt_len(
                            "description",
                            self.description.as_deref(),
                            MAX_DESCRIPTION_BYTES,
                        )?;
                        Self::check_opt_len(
                            "activeForm",
                            self.active_form.as_deref(),
                            MAX_ACTIVE_FORM_BYTES,
                        )?;
                        Self::check_opt_len("owner", self.owner.as_deref(), MAX_OWNER_BYTES)?;
                        Self::check_ids("blockedBy", self.blocked_by.as_deref())?;
                        Self::check_metadata_input("metadata", self.metadata.as_ref(), false)?;
                    }
                    (None, Some(batch)) => {
                        let top_level: Vec<&str> = [
                            ("description", self.description.is_some()),
                            ("activeForm", self.active_form.is_some()),
                            ("blockedBy", self.blocked_by.is_some()),
                            ("owner", self.owner.is_some()),
                            ("metadata", self.metadata.is_some()),
                        ]
                        .into_iter()
                        .filter_map(|(name, present)| present.then_some(name))
                        .collect();
                        if !top_level.is_empty() {
                            return Err(format!(
                                "create with tasks[] takes {} on each item, not at the top level",
                                top_level.join(", ")
                            ));
                        }
                        if batch.is_empty() {
                            return Err("tasks[] must be non-empty".into());
                        }
                        if batch.len() > MAX_TASKS {
                            return Err(format!(
                                "cannot exceed {MAX_TASKS} tasks; clear or consolidate tasks first"
                            ));
                        }
                        for (index, item) in batch.iter().enumerate() {
                            Self::check_subject(
                                &format!("tasks[{index}].subject"),
                                &item.subject,
                                &format!("tasks[{index}]: subject required for create"),
                            )?;
                            Self::check_opt_len(
                                &format!("tasks[{index}].description"),
                                item.description.as_deref(),
                                MAX_DESCRIPTION_BYTES,
                            )?;
                            Self::check_opt_len(
                                &format!("tasks[{index}].activeForm"),
                                item.active_form.as_deref(),
                                MAX_ACTIVE_FORM_BYTES,
                            )?;
                            Self::check_opt_len(
                                &format!("tasks[{index}].owner"),
                                item.owner.as_deref(),
                                MAX_OWNER_BYTES,
                            )?;
                            Self::check_ids(
                                &format!("tasks[{index}].blockedBy"),
                                item.blocked_by.as_deref(),
                            )?;
                            Self::check_metadata_input(
                                &format!("tasks[{index}].metadata"),
                                item.metadata.as_ref(),
                                false,
                            )?;
                        }
                    }
                }
            }
            Action::Update => {
                self.reject_unexpected_fields(&[
                    ("tasks", self.tasks.is_some()),
                    ("blockedBy", self.blocked_by.is_some()),
                    ("includeDeleted", self.include_deleted.is_some()),
                ])?;
                let id = self.id.ok_or("id required for update")?;
                Self::check_positive_id("id", id)?;
                Self::check_ids("addBlockedBy", self.add_blocked_by.as_deref())?;
                Self::check_ids("removeBlockedBy", self.remove_blocked_by.as_deref())?;
                if let Some(subject) = &self.subject {
                    Self::check_subject("subject", subject, "subject must not be empty")?;
                }
                Self::check_opt_len(
                    "description",
                    self.description.as_deref(),
                    MAX_DESCRIPTION_BYTES,
                )?;
                Self::check_opt_len(
                    "activeForm",
                    self.active_form.as_deref(),
                    MAX_ACTIVE_FORM_BYTES,
                )?;
                Self::check_opt_len("owner", self.owner.as_deref(), MAX_OWNER_BYTES)?;
                Self::check_metadata_input("metadata", self.metadata.as_ref(), true)?;
                let has_mutation = self.subject.is_some()
                    || self.description.is_some()
                    || self.active_form.is_some()
                    || self.status.is_some()
                    || self.owner.is_some()
                    || self.metadata.is_some()
                    || self
                        .add_blocked_by
                        .as_ref()
                        .is_some_and(|ids| !ids.is_empty())
                    || self
                        .remove_blocked_by
                        .as_ref()
                        .is_some_and(|ids| !ids.is_empty());
                if !has_mutation {
                    return Err(
                        "update requires at least one mutable field: subject, description, \
                        activeForm, status, owner, metadata, addBlockedBy, or removeBlockedBy"
                            .into(),
                    );
                }
            }
            Action::List => {
                self.reject_unexpected_fields(&[
                    ("subject", self.subject.is_some()),
                    ("description", self.description.is_some()),
                    ("activeForm", self.active_form.is_some()),
                    ("blockedBy", self.blocked_by.is_some()),
                    ("addBlockedBy", self.add_blocked_by.is_some()),
                    ("removeBlockedBy", self.remove_blocked_by.is_some()),
                    ("owner", self.owner.is_some()),
                    ("metadata", self.metadata.is_some()),
                    ("id", self.id.is_some()),
                    ("tasks", self.tasks.is_some()),
                ])?;
            }
            Action::Get | Action::Delete => {
                self.reject_unexpected_fields(&[
                    ("subject", self.subject.is_some()),
                    ("description", self.description.is_some()),
                    ("activeForm", self.active_form.is_some()),
                    ("status", self.status.is_some()),
                    ("blockedBy", self.blocked_by.is_some()),
                    ("addBlockedBy", self.add_blocked_by.as_deref().is_some()),
                    ("removeBlockedBy", self.remove_blocked_by.is_some()),
                    ("owner", self.owner.is_some()),
                    ("metadata", self.metadata.is_some()),
                    ("includeDeleted", self.include_deleted.is_some()),
                    ("tasks", self.tasks.is_some()),
                ])?;
                let what = match self.action {
                    Action::Get => "get",
                    Action::Delete => "delete",
                    Action::Create | Action::Update | Action::List | Action::Clear => {
                        unreachable!("outer match guarantees get or delete")
                    }
                };
                let id = self.id.ok_or_else(|| format!("id required for {what}"))?;
                Self::check_positive_id("id", id)?;
            }
            Action::Clear => {
                self.reject_unexpected_fields(&[
                    ("subject", self.subject.is_some()),
                    ("description", self.description.is_some()),
                    ("activeForm", self.active_form.is_some()),
                    ("status", self.status.is_some()),
                    ("blockedBy", self.blocked_by.is_some()),
                    ("addBlockedBy", self.add_blocked_by.is_some()),
                    ("removeBlockedBy", self.remove_blocked_by.is_some()),
                    ("owner", self.owner.is_some()),
                    ("metadata", self.metadata.is_some()),
                    ("id", self.id.is_some()),
                    ("includeDeleted", self.include_deleted.is_some()),
                    ("tasks", self.tasks.is_some()),
                ])?;
            }
        }
        Ok(())
    }

    fn run(self: Box<Self>, session: &Session, stop: &Stop) -> Result<Answer, String> {
        stop.check()?;
        let mut store = lock(&session.todos);
        stop.check()?;
        store.apply(*self)
    }
}

enum Op {
    Create {
        task_ids: Vec<u64>,
    },
    Update {
        id: u64,
        from_status: TaskStatus,
        to_status: TaskStatus,
        changed: bool,
    },
    Delete {
        id: u64,
        subject: String,
    },
    List {
        status_filter: Option<TaskStatus>,
        include_deleted: bool,
    },
    Get {
        task: Task,
    },
    Clear {
        count: usize,
    },
}

impl TodoStore {
    fn apply(&mut self, call: Todo) -> Result<Answer, String> {
        let action = call.action;
        let op = match action {
            Action::Create => self.create(call)?,
            Action::Update => self.update(call)?,
            Action::List => Op::List {
                status_filter: call.status,
                include_deleted: call.include_deleted.unwrap_or(false),
            },
            Action::Get => {
                let id = call.id.ok_or("id required for get")?;
                let task = self
                    .tasks
                    .iter()
                    .find(|task| task.id == id)
                    .cloned()
                    .ok_or_else(|| format!("#{id} not found"))?;
                Op::Get { task }
            }
            Action::Delete => self.delete(call)?,
            Action::Clear => {
                let count = self.tasks.len();
                self.tasks.clear();
                self.next_id = 1;
                Op::Clear { count }
            }
        };
        let text = format_content(&op, self);
        let details = json!({
            "action": action,
            "tasks": self.snapshot_tasks(),
            "nextId": self.next_id,
        });
        Ok(Answer {
            text,
            image: None,
            details: Some(details),
            failed: false,
        })
    }

    fn snapshot_tasks(&self) -> Vec<SnapshotTask> {
        self.tasks
            .iter()
            .map(|task| SnapshotTask {
                id: task.id,
                subject: truncate_json_bytes(
                    &sanitize_terminal_text(&task.subject),
                    MAX_SNAPSHOT_SUBJECT_BYTES,
                ),
                active_form: task.active_form.as_deref().map(|active| {
                    truncate_json_bytes(
                        &sanitize_terminal_text(active),
                        MAX_SNAPSHOT_ACTIVE_FORM_BYTES,
                    )
                }),
                status: task.status,
            })
            .collect()
    }

    fn clear_edges_for_deleted(&mut self, deleted_id: u64) {
        for task in &mut self.tasks {
            if task.id == deleted_id {
                task.blocked_by.clear();
            } else {
                task.blocked_by.retain(|&dep| dep != deleted_id);
            }
        }
    }

    fn create(&mut self, call: Todo) -> Result<Op, String> {
        let items: Vec<CreateTaskInput> = if let Some(batch) = call.tasks {
            batch
        } else {
            vec![CreateTaskInput {
                subject: call.subject.ok_or("subject required for create")?,
                description: call.description,
                active_form: call.active_form,
                blocked_by: call.blocked_by,
                owner: call.owner,
                metadata: call.metadata,
            }]
        };
        if self.tasks.len().saturating_add(items.len()) > MAX_TASKS {
            return Err(format!(
                "cannot exceed {MAX_TASKS} tasks; clear or consolidate tasks first"
            ));
        }
        let sibling_ids: BTreeSet<u64> = (0..items.len())
            .map(|offset| self.next_id + offset as u64)
            .collect();
        let mut created = Vec::with_capacity(items.len());
        for (offset, item) in items.into_iter().enumerate() {
            let blocked_by = self.validate_create_blocked_by(
                item.blocked_by.as_deref().unwrap_or(&[]),
                &sibling_ids,
            )?;
            let id = self.next_id + offset as u64;
            let metadata = item
                .metadata
                .unwrap_or_default()
                .into_iter()
                .filter(|(_, value)| !value.is_null())
                .collect();
            created.push(Task {
                id,
                subject: item.subject,
                description: non_empty(item.description),
                active_form: non_empty(item.active_form),
                status: TaskStatus::Pending,
                blocked_by,
                owner: non_empty(item.owner),
                metadata,
            });
        }
        let task_ids = created.iter().map(|task| task.id).collect();
        self.next_id += created.len() as u64;
        self.tasks.extend(created);
        Ok(Op::Create { task_ids })
    }

    fn validate_create_blocked_by(
        &self,
        blocked_by: &[u64],
        sibling_ids: &BTreeSet<u64>,
    ) -> Result<Vec<u64>, String> {
        let mut unique = Vec::with_capacity(blocked_by.len());
        for &dep in blocked_by {
            if sibling_ids.contains(&dep) {
                return Err(format!(
                    "blockedBy: #{dep} is another item in this batch; create the prerequisite \
                     first, then the dependent with blockedBy"
                ));
            }
            let dep_task = self
                .tasks
                .iter()
                .find(|task| task.id == dep)
                .ok_or_else(|| format!("blockedBy: #{dep} not found"))?;
            if dep_task.status == TaskStatus::Deleted {
                return Err(format!("blockedBy: #{dep} is deleted"));
            }
            if !unique.contains(&dep) {
                unique.push(dep);
            }
        }
        Ok(unique)
    }

    fn update(&mut self, call: Todo) -> Result<Op, String> {
        let id = call.id.ok_or("id required for update")?;
        let index = self
            .tasks
            .iter()
            .position(|task| task.id == id)
            .ok_or_else(|| format!("#{id} not found"))?;
        let current = &self.tasks[index];
        let mutates_non_status = call.subject.is_some()
            || call.description.is_some()
            || call.active_form.is_some()
            || call.owner.is_some()
            || call.metadata.is_some()
            || call
                .add_blocked_by
                .as_ref()
                .is_some_and(|ids| !ids.is_empty())
            || call
                .remove_blocked_by
                .as_ref()
                .is_some_and(|ids| !ids.is_empty());
        if current.status == TaskStatus::Deleted {
            if mutates_non_status {
                return Err(format!("#{id} is deleted and cannot be modified"));
            }
            if call.status == Some(TaskStatus::Deleted) {
                return Err(format!("#{id} is already deleted"));
            }
        }
        if call.status == Some(TaskStatus::Deleted) && mutates_non_status {
            return Err("cannot modify fields while deleting a task".into());
        }

        let new_status = match call.status {
            Some(target) => {
                if !current.status.can_transition_to(target) {
                    return Err(format!("illegal transition {} → {target}", current.status));
                }
                target
            }
            None => current.status,
        };

        let mut new_blocked_by = current.blocked_by.clone();
        if let Some(remove) = &call.remove_blocked_by {
            new_blocked_by.retain(|dep| !remove.contains(dep));
        }
        if let Some(add) = &call.add_blocked_by {
            for &dep in add {
                if dep == current.id {
                    return Err(format!("cannot block #{} on itself", current.id));
                }
                let dep_task = self
                    .tasks
                    .iter()
                    .find(|task| task.id == dep)
                    .ok_or_else(|| format!("addBlockedBy: #{dep} not found"))?;
                if dep_task.status == TaskStatus::Deleted {
                    return Err(format!("addBlockedBy: #{dep} is deleted"));
                }
                if !new_blocked_by.contains(&dep) {
                    new_blocked_by.push(dep);
                }
            }
            if detect_cycle(&self.tasks, current.id, &new_blocked_by) {
                return Err("addBlockedBy would create a cycle in the blockedBy graph".into());
            }
        }

        let mut new_metadata = current.metadata.clone();
        if let Some(patch) = call.metadata {
            for (key, value) in patch {
                if value.is_null() {
                    new_metadata.remove(&key);
                } else {
                    new_metadata.insert(key, value);
                }
            }
            validate_stored_metadata("metadata", &new_metadata)?;
        }

        let mut updated = current.clone();
        updated.status = new_status;
        if let Some(subject) = call.subject {
            updated.subject = subject;
        }
        if let Some(description) = call.description {
            updated.description = non_empty(Some(description));
        }
        if let Some(active_form) = call.active_form {
            updated.active_form = non_empty(Some(active_form));
        }
        if let Some(owner) = call.owner {
            updated.owner = non_empty(Some(owner));
        }
        updated.blocked_by = new_blocked_by;
        updated.metadata = new_metadata;

        let changed = &updated != current;
        let from_status = current.status;
        self.tasks[index] = updated;
        if new_status == TaskStatus::Deleted {
            self.clear_edges_for_deleted(id);
        }
        Ok(Op::Update {
            id,
            from_status,
            to_status: new_status,
            changed,
        })
    }

    fn delete(&mut self, call: Todo) -> Result<Op, String> {
        let id = call.id.ok_or("id required for delete")?;
        let index = self
            .tasks
            .iter()
            .position(|task| task.id == id)
            .ok_or_else(|| format!("#{id} not found"))?;
        if self.tasks[index].status == TaskStatus::Deleted {
            return Err(format!("#{id} is already deleted"));
        }
        self.tasks[index].status = TaskStatus::Deleted;
        let subject = self.tasks[index].subject.clone();
        self.clear_edges_for_deleted(id);
        Ok(Op::Delete { id, subject })
    }
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|text| !text.is_empty())
}

fn detect_cycle(tasks: &[Task], updated_id: u64, updated_blocked_by: &[u64]) -> bool {
    let mut edges: BTreeMap<u64, &[u64]> = BTreeMap::new();
    for task in tasks {
        if task.status == TaskStatus::Deleted {
            continue;
        }
        if task.id == updated_id {
            edges.insert(task.id, updated_blocked_by);
        } else {
            edges.insert(task.id, task.blocked_by.as_slice());
        }
    }
    let mut visiting = BTreeSet::new();
    let mut visited = BTreeSet::new();
    fn visit(
        node: u64,
        edges: &BTreeMap<u64, &[u64]>,
        visiting: &mut BTreeSet<u64>,
        visited: &mut BTreeSet<u64>,
    ) -> bool {
        if visiting.contains(&node) {
            return true;
        }
        if visited.contains(&node) {
            return false;
        }
        visiting.insert(node);
        if let Some(&neighbors) = edges.get(&node) {
            for &neighbor in neighbors {
                if visit(neighbor, edges, visiting, visited) {
                    return true;
                }
            }
        }
        visiting.remove(&node);
        visited.insert(node);
        false
    }
    edges
        .keys()
        .copied()
        .any(|node| visit(node, &edges, &mut visiting, &mut visited))
}

fn derive_blocks(tasks: &[Task], target_id: u64) -> Vec<u64> {
    tasks
        .iter()
        .filter(|task| task.status != TaskStatus::Deleted && task.blocked_by.contains(&target_id))
        .map(|task| task.id)
        .collect()
}

fn format_content(op: &Op, store: &TodoStore) -> String {
    let text = match op {
        Op::Create { task_ids } => task_ids
            .iter()
            .map(|&id| match store.tasks.iter().find(|task| task.id == id) {
                Some(task) => format!(
                    "Created #{}: {} ({})",
                    task.id,
                    sanitize_terminal_text(&task.subject),
                    task.status
                ),
                None => format!("Created #{id}"),
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Op::Update {
            id,
            from_status,
            to_status,
            changed,
        } => {
            if !changed {
                format!(
                    "No change: #{id} already matches the requested values (status: {to_status})"
                )
            } else if from_status != to_status {
                format!("Updated #{id} ({from_status} → {to_status})")
            } else {
                format!("Updated #{id}")
            }
        }
        Op::Delete { id, subject } => {
            format!("Deleted #{id}: {}", sanitize_terminal_text(subject))
        }
        Op::Clear { count } => format!("Cleared {count} tasks"),
        Op::List {
            status_filter,
            include_deleted,
        } => {
            let lines: Vec<String> = store
                .tasks
                .iter()
                .filter(|task| {
                    *include_deleted
                        || *status_filter == Some(TaskStatus::Deleted)
                        || task.status != TaskStatus::Deleted
                })
                .filter(|task| status_filter.is_none_or(|status| task.status == status))
                .map(format_list_line)
                .collect();
            if lines.is_empty() {
                "No tasks".into()
            } else {
                lines.join("\n")
            }
        }
        Op::Get { task } => format_get_lines(task, &store.tasks),
    };
    truncate_content(text)
}

fn truncate_content(mut text: String) -> String {
    const SUFFIX: &str = "\n... (truncated)";
    if text.len() <= MAX_CONTENT_BYTES {
        return text;
    }
    let keep = text.floor_char_boundary(MAX_CONTENT_BYTES - SUFFIX.len());
    text.truncate(keep);
    text.push_str(SUFFIX);
    text
}

/// Returns a prefix of `text` whose JSON-escaped UTF-8 representation fits in `max_json_bytes`
/// bytes (excluding the surrounding quotes). Appends `...` when truncated.
fn truncate_json_bytes(text: &str, max_json_bytes: usize) -> String {
    let escaped_len = |ch: char| match ch {
        '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
        '\0'..='\u{1f}' => 6,
        _ => ch.len_utf8(),
    };
    let total: usize = text.chars().map(escaped_len).sum();
    if total <= max_json_bytes {
        return text.to_owned();
    }
    let budget = max_json_bytes.saturating_sub(3);
    let mut used = 0usize;
    let mut end = 0usize;
    for (idx, ch) in text.char_indices() {
        let need = escaped_len(ch);
        if used + need > budget {
            break;
        }
        used += need;
        end = idx + ch.len_utf8();
    }
    let mut out = String::with_capacity(end + 3);
    out.push_str(&text[..end]);
    out.push_str("...");
    out
}

fn format_list_line(task: &Task) -> String {
    let form = match (&task.status, &task.active_form) {
        (TaskStatus::InProgress, Some(active)) => {
            format!(" ({})", sanitize_terminal_text(active))
        }
        (
            TaskStatus::Pending
            | TaskStatus::InProgress
            | TaskStatus::Completed
            | TaskStatus::Deleted,
            _,
        ) => String::new(),
    };
    let block = if task.blocked_by.is_empty() {
        String::new()
    } else {
        let deps = task
            .blocked_by
            .iter()
            .map(|id| format!("#{id}"))
            .collect::<Vec<_>>()
            .join(",");
        format!(" ⛓ {deps}")
    };
    format!(
        "[{}] #{} {}{form}{block}",
        task.status,
        task.id,
        sanitize_terminal_text(&task.subject)
    )
}

fn format_get_lines(task: &Task, tasks: &[Task]) -> String {
    let mut lines = vec![format!(
        "#{} [{}] {}",
        task.id,
        task.status,
        sanitize_terminal_text(&task.subject)
    )];
    if let Some(description) = &task.description {
        lines.push(format!(
            "  description: {}",
            sanitize_terminal_text(description)
        ));
    }
    if let Some(active_form) = &task.active_form {
        lines.push(format!(
            "  activeForm: {}",
            sanitize_terminal_text(active_form)
        ));
    }
    if !task.blocked_by.is_empty() {
        let deps = task
            .blocked_by
            .iter()
            .map(|id| format!("#{id}"))
            .collect::<Vec<_>>()
            .join(", ");
        lines.push(format!("  blockedBy: {deps}"));
    }
    let blocks = derive_blocks(tasks, task.id);
    if !blocks.is_empty() {
        let dependents = blocks
            .iter()
            .map(|id| format!("#{id}"))
            .collect::<Vec<_>>()
            .join(", ");
        lines.push(format!("  blocks: {dependents}"));
    }
    if let Some(owner) = &task.owner {
        lines.push(format!("  owner: {}", sanitize_terminal_text(owner)));
    }
    lines.join("\n")
}

/// Strips terminal escape sequences, control characters, and bidi overrides from model-supplied
/// strings before returning them in display text.
fn sanitize_terminal_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\u{1b}' => match chars.peek().copied() {
                Some('[') => {
                    chars.next();
                    skip_csi(&mut chars);
                }
                Some(']') => {
                    chars.next();
                    skip_osc(&mut chars);
                }
                Some(_) => {
                    chars.next();
                }
                None => {}
            },
            '\u{9b}' => skip_csi(&mut chars),
            '\u{9d}' => skip_osc(&mut chars),
            '\n' | '\r' | '\t' | '\u{2028}' | '\u{2029}' => out.push(' '),
            '\u{0000}'..='\u{001f}'
            | '\u{007f}'..='\u{009f}'
            | '\u{200e}'
            | '\u{200f}'
            | '\u{202a}'..='\u{202e}'
            | '\u{2066}'..='\u{2069}' => {}
            other => out.push(other),
        }
    }
    out
}

fn skip_csi(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) {
    while let Some(&ch) = chars.peek() {
        chars.next();
        if ('@'..='~').contains(&ch) {
            break;
        }
    }
}

fn skip_osc(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) {
    while let Some(ch) = chars.next() {
        if ch == '\u{07}' || ch == '\u{9c}' {
            break;
        }
        if ch == '\u{1b}' && chars.peek() == Some(&'\\') {
            chars.next();
            break;
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn run(store: &mut TodoStore, arguments: Value) -> Result<Answer, String> {
        let call = parse_todo(arguments)?;
        store.apply(call)
    }

    #[test]
    fn full_lifecycle_and_details_snapshot_fold_progress() {
        let mut store = TodoStore::default();

        // Batch create 5 tasks.
        let created = run(
            &mut store,
            json!({
                "action": "create",
                "tasks": [
                    {"subject": "Design"},
                    {"subject": "Implement", "description": "Core reducer"},
                    {"subject": "Wire"},
                    {"subject": "Test", "activeForm": "running tests"},
                    {"subject": "Document", "owner": "pi"}
                ]
            }),
        )
        .unwrap();
        assert!(!created.failed);
        assert!(created.text.contains("Created #1: Design (pending)"));
        assert!(created.text.contains("Created #5: Document (pending)"));
        let details = created.details.unwrap();
        assert_eq!(details["action"], "create");
        assert_eq!(details["nextId"], 6);
        assert_eq!(details["tasks"].as_array().unwrap().len(), 5);

        // Move 3 tasks to completed and 1 to in_progress.
        for id in [1_u64, 2, 3] {
            let answer = run(
                &mut store,
                json!({"action": "update", "id": id, "status": "completed"}),
            )
            .unwrap();
            assert_eq!(answer.text, format!("Updated #{id} (pending → completed)"));
        }
        let in_progress = run(
            &mut store,
            json!({
                "action": "update",
                "id": 4,
                "status": "in_progress",
                "activeForm": "running tests"
            }),
        )
        .unwrap();
        assert_eq!(in_progress.text, "Updated #4 (pending → in_progress)");

        // No-op update reports No change.
        let noop = run(
            &mut store,
            json!({"action": "update", "id": 4, "status": "in_progress"}),
        )
        .unwrap();
        assert!(noop.text.starts_with("No change: #4"), "{}", noop.text);

        // Filtered list still reports all 5 tasks in details.tasks so progress stays 3/5.
        let filtered = run(
            &mut store,
            json!({"action": "list", "status": "in_progress"}),
        )
        .unwrap();
        assert_eq!(filtered.text, "[in_progress] #4 Test (running tests)");
        let details = filtered.details.unwrap();
        let tasks = details["tasks"].as_array().unwrap();
        assert_eq!(tasks.len(), 5);
        let done = tasks.iter().filter(|t| t["status"] == "completed").count();
        assert_eq!(done, 3);

        // Get shows derived blocks after adding dependency.
        run(
            &mut store,
            json!({"action": "update", "id": 5, "addBlockedBy": [4], "metadata": {"prio": 1}}),
        )
        .unwrap();
        let got = run(&mut store, json!({"action": "get", "id": 4})).unwrap();
        assert!(got.text.contains("blocks: #5"), "{}", got.text);

        // Metadata null deletes a key.
        run(
            &mut store,
            json!({"action": "update", "id": 5, "metadata": {"prio": null}}),
        )
        .unwrap();
        assert!(store.tasks[4].metadata.is_empty());

        // Delete tombstones the task and hides it from default list.
        let deleted = run(&mut store, json!({"action": "delete", "id": 5})).unwrap();
        assert_eq!(deleted.text, "Deleted #5: Document");
        let list_visible = run(&mut store, json!({"action": "list"})).unwrap();
        assert!(!list_visible.text.contains("#5"));
        let list_all = run(
            &mut store,
            json!({"action": "list", "includeDeleted": true}),
        )
        .unwrap();
        assert!(list_all.text.contains("[deleted] #5 Document"));

        // Clear resets tasks and nextId.
        let cleared = run(&mut store, json!({"action": "clear"})).unwrap();
        assert_eq!(cleared.text, "Cleared 5 tasks");
        let details = cleared.details.unwrap();
        assert_eq!(details["tasks"], json!([]));
        assert_eq!(details["nextId"], 1);
        assert_eq!(
            run(&mut store, json!({"action": "list"})).unwrap().text,
            "No tasks"
        );
    }

    #[test]
    fn enforces_status_and_dependency_invariants_without_mutating_on_error() {
        let mut store = TodoStore::default();
        run(&mut store, json!({"action": "create", "subject": "One"})).unwrap();
        run(
            &mut store,
            json!({"action": "create", "subject": "Two", "blockedBy": [1]}),
        )
        .unwrap();
        run(
            &mut store,
            json!({"action": "update", "id": 1, "status": "completed"}),
        )
        .unwrap();
        let snapshot = store.tasks.clone();

        for (case, args) in [
            (
                "completed -> pending",
                json!({"action": "update", "id": 1, "status": "pending"}),
            ),
            (
                "completed -> in_progress",
                json!({"action": "update", "id": 1, "status": "in_progress"}),
            ),
            (
                "self block",
                json!({"action": "update", "id": 2, "addBlockedBy": [2]}),
            ),
            (
                "cycle",
                json!({"action": "update", "id": 1, "addBlockedBy": [2]}),
            ),
            (
                "missing dep",
                json!({"action": "update", "id": 2, "addBlockedBy": [99]}),
            ),
            (
                "batch sibling dep",
                json!({
                    "action": "create",
                    "tasks": [
                        {"subject": "A"},
                        {"subject": "B", "blockedBy": [3]}
                    ]
                }),
            ),
            (
                "missing id",
                json!({"action": "update", "id": 99, "status": "completed"}),
            ),
        ] {
            assert!(run(&mut store, args).is_err(), "{case} should fail");
            assert_eq!(store.tasks, snapshot, "{case} mutated state");
        }

        // Removing the blocking edge and adding the reverse edge in one call is valid (no cycle).
        run(
            &mut store,
            json!({"action": "update", "id": 2, "removeBlockedBy": [1]}),
        )
        .unwrap();
        run(
            &mut store,
            json!({"action": "update", "id": 1, "addBlockedBy": [2]}),
        )
        .unwrap();
        assert_eq!(store.tasks[0].blocked_by, vec![2]);

        // Deleting makes task terminal and rejects dependencies on it.
        run(&mut store, json!({"action": "delete", "id": 1})).unwrap();
        assert!(run(&mut store, json!({"action": "delete", "id": 1})).is_err());
        assert!(
            run(
                &mut store,
                json!({"action": "update", "id": 1, "status": "pending"})
            )
            .is_err()
        );
        assert!(
            run(
                &mut store,
                json!({"action": "create", "subject": "Three", "blockedBy": [1]})
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_malformed_arguments_strictly_and_caps_task_count() {
        for bad in [
            json!("not-an-object"),
            json!([]),
            json!({}),
            json!({"action": "bogus"}),
            json!({"action": "create"}),
            json!({"action": "create", "subject": "   "}),
            json!({"action": "create", "subject": 123}),
            json!({"action": "create", "subject": "x", "tasks": [{"subject": "y"}]}),
            json!({"action": "create", "tasks": []}),
            json!({"action": "create", "tasks": {"subject": "not-array"}}),
            json!({"action": "create", "tasks": [{"subject": "x"}], "owner": "top"}),
            json!({"action": "create", "subject": "x", "unknown": true}),
            json!({"action": "create", "subject": "x", "status": "completed"}),
            json!({"action": "update", "status": "completed"}),
            json!({"action": "update", "id": 0, "status": "completed"}),
            json!({"action": "update", "id": -1, "status": "completed"}),
            json!({"action": "update", "id": 1.5, "status": "completed"}),
            json!({"action": "update", "id": "1", "status": "completed"}),
            json!({"action": "update", "id": 1}),
            json!({"action": "update", "id": 1, "status": "done"}),
            json!({"action": "update", "id": 1, "subject": "  "}),
            json!({"action": "list", "includeDeleted": "true"}),
            json!({"action": "list", "id": 1}),
            json!({"action": "get"}),
            json!({"action": "get", "id": 0}),
            json!({"action": "delete", "id": 1, "status": "deleted"}),
            json!({"action": "clear", "id": 1}),
        ] {
            assert!(parse(bad.clone()).is_err(), "expected failure for {bad}");
        }

        let mut store = TodoStore::default();
        let batch: Vec<Value> = (0..MAX_TASKS)
            .map(|i| json!({"subject": format!("Task {i}")}))
            .collect();
        run(&mut store, json!({"action": "create", "tasks": batch})).unwrap();
        assert_eq!(store.tasks.len(), MAX_TASKS);
        assert!(
            run(
                &mut store,
                json!({"action": "create", "subject": "Overflow"})
            )
            .is_err()
        );
        assert_eq!(store.tasks.len(), MAX_TASKS);
    }

    #[test]
    fn sanitizes_terminal_control_sequences_in_output_text() {
        let cleaned = sanitize_terminal_text("\u{1b}[31mred\u{1b}[0m\nline\t\u{202e}bidi");
        assert_eq!(cleaned, "red line bidi");
    }

    #[test]
    fn exhaustive_status_transition_matrix() {
        let all = [
            TaskStatus::Pending,
            TaskStatus::InProgress,
            TaskStatus::Completed,
            TaskStatus::Deleted,
        ];
        let expected = |from: TaskStatus, to: TaskStatus| match from {
            TaskStatus::Pending | TaskStatus::InProgress => true,
            TaskStatus::Completed => matches!(to, TaskStatus::Completed | TaskStatus::Deleted),
            TaskStatus::Deleted => false,
        };
        for from in all {
            for to in all {
                let mut store = TodoStore::default();
                run(&mut store, json!({"action": "create", "subject": "Task"})).unwrap();
                match from {
                    TaskStatus::Pending => {}
                    TaskStatus::InProgress => {
                        run(
                            &mut store,
                            json!({"action": "update", "id": 1, "status": "in_progress"}),
                        )
                        .unwrap();
                    }
                    TaskStatus::Completed => {
                        run(
                            &mut store,
                            json!({"action": "update", "id": 1, "status": "completed"}),
                        )
                        .unwrap();
                    }
                    TaskStatus::Deleted => {
                        run(&mut store, json!({"action": "delete", "id": 1})).unwrap();
                    }
                }
                let before = store.tasks.clone();
                let res = run(
                    &mut store,
                    json!({"action": "update", "id": 1, "status": to.as_str()}),
                );
                let allowed = expected(from, to);
                assert_eq!(
                    from.can_transition_to(to),
                    allowed,
                    "can_transition_to({from}, {to})"
                );
                assert_eq!(res.is_ok(), allowed, "update({from} -> {to}) got {res:?}");
                if !allowed {
                    assert_eq!(
                        store.tasks, before,
                        "rejected transition {from} -> {to} mutated store"
                    );
                } else {
                    assert_eq!(store.tasks[0].status, to);
                }
            }
        }
    }

    #[test]
    fn deleting_cleans_dependency_edges_and_list_deleted_shows_tombstones() {
        for via_update in [false, true] {
            let mut store = TodoStore::default();
            run(&mut store, json!({"action": "create", "subject": "One"})).unwrap();
            run(
                &mut store,
                json!({"action": "create", "subject": "Two", "blockedBy": [1]}),
            )
            .unwrap();
            run(
                &mut store,
                json!({"action": "create", "subject": "Three", "blockedBy": [2]}),
            )
            .unwrap();

            // Mutating other fields while setting status=deleted must fail closed.
            let before = store.tasks.clone();
            assert!(
                run(
                    &mut store,
                    json!({"action": "update", "id": 2, "status": "deleted", "subject": "Sneaky"})
                )
                .is_err()
            );
            assert_eq!(store.tasks, before);

            if via_update {
                run(
                    &mut store,
                    json!({"action": "update", "id": 2, "status": "deleted"}),
                )
                .unwrap();
            } else {
                run(&mut store, json!({"action": "delete", "id": 2})).unwrap();
            }

            // #2's edges are cleared and #3 no longer references #2.
            assert!(store.tasks[1].blocked_by.is_empty());
            assert!(store.tasks[2].blocked_by.is_empty());
            assert!(
                !run(&mut store, json!({"action": "get", "id": 1}))
                    .unwrap()
                    .text
                    .contains("blocks:")
            );

            // No false cycle when #1 now depends on #3.
            run(
                &mut store,
                json!({"action": "update", "id": 1, "addBlockedBy": [3]}),
            )
            .unwrap();
            assert_eq!(store.tasks[0].blocked_by, vec![3]);

            // `list(status: "deleted")` returns deleted tasks without requiring `includeDeleted`.
            let deleted_only =
                run(&mut store, json!({"action": "list", "status": "deleted"})).unwrap();
            assert_eq!(deleted_only.text, "[deleted] #2 Two");
        }
    }

    #[test]
    fn rejects_null_fields_control_only_subjects_and_oversized_inputs() {
        let mut deep = json!(1);
        for _ in 0..120 {
            deep = json!({"a": deep});
        }
        let too_many_keys: serde_json::Map<String, Value> = (0..=MAX_METADATA_KEYS)
            .map(|i| (format!("k{i}"), json!(i)))
            .collect();

        for bad in [
            json!({"action": "clear", "id": null}),
            json!({"action": "update", "id": 1, "subject": null}),
            json!({"action": "create", "subject": "ok", "metadata": null}),
            json!({"action": "create", "tasks": [{"subject": "ok", "owner": null}]}),
            json!({"action": "create", "subject": "\u{1b}[31m\u{1b}[0m"}),
            json!({"action": "create", "subject": "\u{0000}\u{202e}   "}),
            json!({"action": "update", "id": 1, "subject": "\u{1b}]0;title\u{07}"}),
            json!({"action": "create", "subject": "x".repeat(MAX_SUBJECT_BYTES + 1)}),
            json!({"action": "create", "subject": "ok", "activeForm": "x".repeat(MAX_ACTIVE_FORM_BYTES + 1)}),
            json!({"action": "create", "subject": "ok", "owner": "x".repeat(MAX_OWNER_BYTES + 1)}),
            json!({"action": "create", "subject": "ok", "description": "x".repeat(MAX_DESCRIPTION_BYTES + 1)}),
            json!({"action": "create", "subject": "ok", "metadata": {"deep": deep}}),
            json!({"action": "create", "subject": "ok", "metadata": Value::Object(too_many_keys)}),
            json!({"action": "create", "subject": "ok", "metadata": {"big": "x".repeat(MAX_METADATA_BYTES)}}),
        ] {
            assert!(parse(bad.clone()).is_err(), "expected failure for {bad}");
        }

        // Merged metadata growth on update must also respect stored limits without mutating state.
        let mut store = TodoStore::default();
        run(
            &mut store,
            json!({"action": "create", "subject": "Meta", "metadata": {"a": "x".repeat(3000)}}),
        )
        .unwrap();
        let before = store.tasks.clone();
        assert!(
            run(
                &mut store,
                json!({"action": "update", "id": 1, "metadata": {"b": "y".repeat(3000)}})
            )
            .is_err()
        );
        assert_eq!(store.tasks, before);
        // Deleting a key while adding another stays within budget and succeeds.
        run(
            &mut store,
            json!({"action": "update", "id": 1, "metadata": {"a": null, "b": "y".repeat(3000)}}),
        )
        .unwrap();
        assert!(!store.tasks[0].metadata.contains_key("a"));
        assert!(store.tasks[0].metadata.contains_key("b"));
    }

    #[test]
    fn snapshot_stays_within_progress_event_budget_at_max_tasks() {
        let mut store = TodoStore::default();
        let noisy_subject = format!("\"{}\"", "\\\"".repeat(120));
        let noisy_active = format!("\"{}\"", "\\\"".repeat(60));
        let long_desc = "d".repeat(MAX_DESCRIPTION_BYTES);
        let batch: Vec<Value> = (0..MAX_TASKS)
            .map(|_| {
                json!({
                    "subject": noisy_subject,
                    "activeForm": noisy_active,
                    "description": long_desc,
                    "owner": "worker",
                    "metadata": {"k": "v".repeat(2000)}
                })
            })
            .collect();
        let created = run(&mut store, json!({"action": "create", "tasks": batch})).unwrap();
        let details = created.details.unwrap();
        let encoded = details.to_string();
        assert!(
            encoded.len() < 48 * 1024,
            "details snapshot too large: {} bytes",
            encoded.len()
        );
        let first = &details["tasks"][0];
        assert!(first.get("description").is_none());
        assert!(first.get("metadata").is_none());
        assert!(first.get("blockedBy").is_none());

        // Listing 200 long tasks caps display text cleanly too.
        let listed = run(&mut store, json!({"action": "list"})).unwrap();
        assert!(listed.text.len() <= MAX_CONTENT_BYTES);
        assert!(listed.text.ends_with("\n... (truncated)"));
    }
}
