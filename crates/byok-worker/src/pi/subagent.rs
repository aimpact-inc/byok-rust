//! Built-in `subagent` tool for the built-in Pi driver (ADR-0016).
//!
//! Spawns isolated `pi-runtime` child processes through the parent's shared `ProcessTrees`,
//! enforcing concurrency (`MAX_CONCURRENT_SUBAGENTS = 4`), bounded FIFO admission
//! (`MAX_IN_FLIGHT_SUBAGENTS = 16`), depth = 1, parent `ToolGate`, read-only / `file_scope` /
//! `without_asking` inheritance, live `Event::Usage` forwarding, I8 concurrent teardown, and I9
//! credential isolation.

use super::session::{Link, LinkConfig};
use super::tools::{HostTools, PiTools};
use super::{
    END_WITHIN, Pin, Tree, drain_stderr, release, send_startup_credential, until, verify_program,
};
use crate::redact::Redactor;
use crate::tools::text::{Limit, MAX_BYTES, head, size};
use crate::tools::{Answer, Tools};
use byok_platform::directory::Directory;
use byok_platform::process_tree::{OwnedTree, Pipes, ProcessTrees, Root, SpawnError};
use byok_runtime::{
    Event, FailureClass, McpServer, Protocol, ProviderKey, SearchKeys, SessionRef, StillRunning,
    ToolGate, TurnEnd,
};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::future::Future;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::Duration;
use tokio::io::BufReader;
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::task::{JoinSet, spawn_blocking};
use tokio::time::{Instant, timeout, timeout_at};
use uuid::Uuid;

pub(super) const SUBAGENT_TOOL: &str = "subagent";
pub(super) const MAX_CONCURRENT_SUBAGENTS: usize = 4;
pub(super) const MAX_IN_FLIGHT_SUBAGENTS: usize = 16;

const MAX_TASK_BYTES: usize = 64 * 1024;
const MIN_LABEL_BYTES: usize = 1;
const MAX_LABEL_BYTES: usize = 64;
const MIN_MAX_TURNS: u32 = 1;
const MAX_MAX_TURNS: u32 = 32;
const DEFAULT_MAX_TURNS: u32 = 16;
const MIN_TIMEOUT_SECONDS: u64 = 1;
const MAX_TIMEOUT_SECONDS: u64 = 900;
const DEFAULT_TIMEOUT_SECONDS: u64 = 300;

/// Maximum time to wait for a subagent `pi-runtime` to exit cleanly after closing stdin.
const SUBAGENT_EXIT_WITHIN: Duration = Duration::from_secs(1);
/// Shorter natural-exit grace when the whole parent session is closing so concurrent parent +
/// subagent reaping fits inside `CLOSE_WITHIN`.
const SUBAGENT_CLOSE_EXIT_WITHIN: Duration = Duration::from_millis(500);
/// Upper bound on text accumulated in memory from one subagent turn before redaction/spill.
const MAX_CAPTURED_BYTES: usize = 16 * 1024 * 1024;
const QUEUE_LIMIT_MESSAGE: &str =
    "subagent queue limit exceeded: at most 16 in-flight (4 concurrent)";
const EMPTY_REPLY_PLACEHOLDER: &str = "(subagent completed without text output)";

/// Static tool definition advertised to the parent Pi session only.
///
/// The description stays byte-for-byte stable across launches to preserve prompt-prefix caching
/// (I12). `parallel: true` is applied in `Link::start` via `PiTools::can_run_in_parallel` without
/// marking `subagent` as `reads_only`.
pub(super) fn definition() -> Value {
    json!({
        "name": SUBAGENT_TOOL,
        "description": "Delegate a self-contained subtask to an isolated subagent with its own \
            context window and return its concise final report. Up to 4 subagents run concurrently \
            (up to 16 in-flight including queued calls). Subagents cannot spawn nested subagents \
            or modify the parent todo list. To run multiple subagents in parallel, emit multiple \
            `subagent` calls (optionally alongside read-only tools like `read` or `web_fetch`) in \
            the same assistant turn and do NOT mix them with sequential tools (`bash`, `edit`, \
            `write`, `todo`) in the same reply, because mixing any sequential tool forces the \
            whole batch to run sequentially. Use for coarse-grained independent subtasks rather \
            than single file reads.",
        "inputSchema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["task"],
            "properties": {
                "task": {
                    "type": "string",
                    "description": "Complete self-contained objective and context for the subagent (required, non-empty, up to 64 KiB)"
                },
                "label": {
                    "type": "string",
                    "description": "Optional short label identifying this subtask (1-64 bytes, no control characters)"
                },
                "readOnly": {
                    "type": "boolean",
                    "description": "Optional override. Defaults to the parent session's read-only mode. Passing false when the parent is read-only is rejected; passing true in a writable parent restricts this subagent to `read` and `web_fetch` with no MCP tools."
                },
                "maxTurns": {
                    "type": "integer",
                    "minimum": MIN_MAX_TURNS,
                    "maximum": MAX_MAX_TURNS,
                    "description": "Maximum model turns for this subagent (1..=32, default 16)"
                },
                "timeoutSeconds": {
                    "type": "integer",
                    "minimum": MIN_TIMEOUT_SECONDS,
                    "maximum": MAX_TIMEOUT_SECONDS,
                    "description": "Execution timeout in seconds starting after a concurrency slot is acquired and the subagent starts (1..=900, default 300)"
                }
            }
        }
    })
}

#[derive(Debug, PartialEq, Eq)]
struct SubagentArgs {
    task: String,
    label: Option<String>,
    read_only: bool,
    allow_mcp: bool,
    max_turns: u32,
    timeout_seconds: u64,
}

/// Strictly validates `subagent` arguments with fail-closed semantics: no unknown fields, no
/// explicit `null` values, no fuzzy type coercions, and no privilege escalation over the parent.
fn parse_args(arguments: Value, parent_read_only: bool) -> Result<SubagentArgs, String> {
    let Some(object) = arguments.as_object() else {
        return Err(
            "Validation failed for tool \"subagent\": arguments must be a JSON object".into(),
        );
    };
    check_object_keys_and_nulls(object)?;

    let task = match object.get("task") {
        Some(Value::String(text)) => {
            if text.len() > MAX_TASK_BYTES {
                return Err(format!(
                    "Validation failed for tool \"subagent\": field \"task\" exceeds {MAX_TASK_BYTES} bytes"
                ));
            }
            if text.trim().is_empty() {
                return Err(
                    "Validation failed for tool \"subagent\": field \"task\" must not be empty"
                        .into(),
                );
            }
            text.clone()
        }
        Some(_) => {
            return Err(
                "Validation failed for tool \"subagent\": field \"task\" must be a string".into(),
            );
        }
        None => {
            return Err(
                "Validation failed for tool \"subagent\": required field \"task\" is missing"
                    .into(),
            );
        }
    };

    let label = match object.get("label") {
        None => None,
        Some(Value::String(text)) => {
            if text.len() < MIN_LABEL_BYTES || text.len() > MAX_LABEL_BYTES {
                return Err(format!(
                    "Validation failed for tool \"subagent\": field \"label\" must be between \
                     {MIN_LABEL_BYTES} and {MAX_LABEL_BYTES} bytes"
                ));
            }
            if text.chars().any(char::is_control) {
                return Err(
                    "Validation failed for tool \"subagent\": field \"label\" must not contain control characters"
                        .into(),
                );
            }
            Some(text.clone())
        }
        Some(_) => {
            return Err(
                "Validation failed for tool \"subagent\": field \"label\" must be a string".into(),
            );
        }
    };

    let requested_read_only = match object.get("readOnly") {
        None => None,
        Some(Value::Bool(value)) => Some(*value),
        Some(_) => {
            return Err(
                "Validation failed for tool \"subagent\": field \"readOnly\" must be a boolean"
                    .into(),
            );
        }
    };
    if parent_read_only && requested_read_only == Some(false) {
        return Err(
            "Validation failed for tool \"subagent\": \"readOnly\" cannot be false in a read-only session"
                .into(),
        );
    }
    let read_only = requested_read_only.unwrap_or(parent_read_only);
    // Per ADR-0013 #4 / ADR-0016 #3: when a writable parent narrows a single subagent with
    // `readOnly: true`, expose zero MCP tools because worker cannot distinguish trusted local
    // MCP servers from untrusted remote plugin MCP servers' `readOnlyHint`.
    let allow_mcp = parent_read_only || !read_only;

    let max_turns = match object.get("maxTurns") {
        None => DEFAULT_MAX_TURNS,
        Some(Value::Number(number)) => {
            let Some(value) = number.as_u64() else {
                return Err(
                    "Validation failed for tool \"subagent\": field \"maxTurns\" must be an integer"
                        .into(),
                );
            };
            if value < u64::from(MIN_MAX_TURNS) || value > u64::from(MAX_MAX_TURNS) {
                return Err(format!(
                    "Validation failed for tool \"subagent\": field \"maxTurns\" must be between \
                     {MIN_MAX_TURNS} and {MAX_MAX_TURNS}"
                ));
            }
            value as u32
        }
        Some(_) => {
            return Err(
                "Validation failed for tool \"subagent\": field \"maxTurns\" must be an integer"
                    .into(),
            );
        }
    };

    let timeout_seconds = match object.get("timeoutSeconds") {
        None => DEFAULT_TIMEOUT_SECONDS,
        Some(Value::Number(number)) => {
            let Some(value) = number.as_u64() else {
                return Err(
                    "Validation failed for tool \"subagent\": field \"timeoutSeconds\" must be an integer"
                        .into(),
                );
            };
            if !(MIN_TIMEOUT_SECONDS..=MAX_TIMEOUT_SECONDS).contains(&value) {
                return Err(format!(
                    "Validation failed for tool \"subagent\": field \"timeoutSeconds\" must be \
                     between {MIN_TIMEOUT_SECONDS} and {MAX_TIMEOUT_SECONDS}"
                ));
            }
            value
        }
        Some(_) => {
            return Err(
                "Validation failed for tool \"subagent\": field \"timeoutSeconds\" must be an integer"
                    .into(),
            );
        }
    };

    Ok(SubagentArgs {
        task,
        label,
        read_only,
        allow_mcp,
        max_turns,
        timeout_seconds,
    })
}

fn check_object_keys_and_nulls(object: &Map<String, Value>) -> Result<(), String> {
    const ALLOWED: [&str; 5] = ["task", "label", "readOnly", "maxTurns", "timeoutSeconds"];
    for (key, value) in object {
        if !ALLOWED.contains(&key.as_str()) {
            return Err(format!(
                "Validation failed for tool \"subagent\": unknown field \"{key}\""
            ));
        }
        if value.is_null() {
            return Err(format!(
                "Validation failed for tool \"subagent\": field \"{key}\" must not be null"
            ));
        }
    }
    Ok(())
}

/// Static subagent system prompt (never inherits parent `instructions` or `skills`).
fn subagent_system_prompt(cwd: &Path, read_only: bool) -> String {
    let mode = if read_only {
        "read-only (file edits, file writes, and shell commands are disabled)"
    } else {
        "read-write (changes share the parent workspace)"
    };
    format!(
        "You are an ephemeral subagent working on a delegated subtask for a parent agent.\n\
         Working directory: {}\n\
         Access mode: {mode}\n\
         Complete only the assigned task using your available tools. Do not attempt to spawn \
         further subagents or manage the parent's todo list. Return a concise, factual final \
         answer directly to the parent agent.",
        cwd.display()
    )
}

/// Parameters inherited from the parent session needed to spawn isolated subagent `pi-runtime`
/// children.
pub(super) struct SubagentConfig {
    pub(super) executable: PathBuf,
    pub(super) pin: Pin,
    pub(super) release: Option<&'static release::Pinned>,
    pub(super) trees: Arc<ProcessTrees>,
    /// Non-sensitive `service::config` + optional `inputModalities` with `search`, `instructions`,
    /// and `skills` omitted.
    pub(super) base_config: Value,
    pub(super) protocol: Option<Protocol>,
    pub(super) provider_key: Option<ProviderKey>,
    /// Retained solely for redaction and `Link::send` leak checks; never passed to subagents.
    pub(super) search_keys: SearchKeys,
    /// Retained solely for redaction of capability URLs.
    pub(super) mcp_servers: Vec<McpServer>,
    pub(super) gate: Option<Arc<dyn ToolGate>>,
    pub(super) parent_read_only: bool,
    pub(super) parent_tools: Tools,
    pub(super) parent_host: HostTools,
}

/// Coordinates all subagents belonging to one parent Pi session.
pub(super) struct SubagentRunner {
    executable: PathBuf,
    pin: Pin,
    release: Option<&'static release::Pinned>,
    trees: Arc<ProcessTrees>,
    base_config: Value,
    protocol: Option<Protocol>,
    provider_key: Option<ProviderKey>,
    search_keys: SearchKeys,
    mcp_servers: Vec<McpServer>,
    redactor: Redactor,
    gate: Option<Arc<dyn ToolGate>>,
    parent_read_only: bool,
    parent_tools: Tools,
    parent_host: HostTools,
    /// Weak reference back to parent `Link` for live `Event::Usage` forwarding without a cycle.
    parent_link: OnceLock<Weak<Link>>,
    slots: Arc<Semaphore>,
    in_flight: Arc<AtomicUsize>,
    closing: watch::Sender<bool>,
    registry: Arc<Mutex<Registry>>,
    registry_changed: Arc<Notify>,
}

#[derive(Debug)]
pub(super) struct CloseError {
    pub(super) error: StillRunning,
    /// `false` for non-retriable internal failures (e.g. a panicked reap task) that a Stage 3
    /// retry must never mask.
    pub(super) retriable: bool,
}

#[derive(Default)]
struct Registry {
    active: BTreeMap<Uuid, ActiveEntry>,
    spawning: usize,
}

struct ActiveEntry {
    tree: Tree,
    tools: Tools,
    /// Removed and deleted on disk once `tree.end_by` returns `Ok(())`.
    dir: Option<PathBuf>,
    link: Option<Arc<Link>>,
    tree_ended: bool,
    /// Owns both the concurrency permit and the in-flight admission slot from the moment
    /// `trees.spawn` succeeds until BOTH `tree_ended` AND `tools` are proven clean (idle with no
    /// remaining un-adopted leftovers), preventing premature release on cancel, error, or panic.
    _held: (OwnedSemaphorePermit, InFlightGuard),
}

struct InFlightGuard {
    in_flight: Arc<AtomicUsize>,
}

impl InFlightGuard {
    fn try_acquire(in_flight: &Arc<AtomicUsize>) -> Option<Self> {
        in_flight
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                (current < MAX_IN_FLIGHT_SUBAGENTS).then_some(current + 1)
            })
            .ok()
            .map(|_| Self {
                in_flight: in_flight.clone(),
            })
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

struct SpawningGuard {
    registry: Arc<Mutex<Registry>>,
    changed: Arc<Notify>,
}

impl SpawningGuard {
    fn enter(registry: &Arc<Mutex<Registry>>, changed: &Arc<Notify>) -> Self {
        lock_registry(registry).spawning += 1;
        Self {
            registry: registry.clone(),
            changed: changed.clone(),
        }
    }
}

impl Drop for SpawningGuard {
    fn drop(&mut self) {
        lock_registry(&self.registry).spawning -= 1;
        self.changed.notify_waiters();
    }
}

struct SpawnedSubagent {
    tree: Tree,
    pipes: Pipes,
}

impl SubagentRunner {
    pub(super) fn new(config: SubagentConfig) -> Arc<Self> {
        let redactor = Redactor::with_search(
            config.provider_key.as_ref(),
            &config.search_keys,
            &config.mcp_servers,
        );
        let (closing, _) = watch::channel(false);
        Arc::new(Self {
            executable: config.executable,
            pin: config.pin,
            release: config.release,
            trees: config.trees,
            base_config: config.base_config,
            protocol: config.protocol,
            provider_key: config.provider_key,
            search_keys: config.search_keys,
            mcp_servers: config.mcp_servers,
            redactor,
            gate: config.gate,
            parent_read_only: config.parent_read_only,
            parent_tools: config.parent_tools,
            parent_host: config.parent_host,
            parent_link: OnceLock::new(),
            slots: Arc::new(Semaphore::new(MAX_CONCURRENT_SUBAGENTS)),
            in_flight: Arc::new(AtomicUsize::new(0)),
            closing,
            registry: Arc::default(),
            registry_changed: Arc::new(Notify::new()),
        })
    }

    pub(super) fn attach_parent(&self, link: &Arc<Link>) {
        let _ = self.parent_link.set(Arc::downgrade(link));
    }

    pub(super) fn is_closing(&self) -> bool {
        *self.closing.borrow()
    }

    pub(super) fn has_active_or_spawning(&self) -> bool {
        let registry = lock_registry(&self.registry);
        !registry.active.is_empty() || registry.spawning > 0
    }

    /// Signals every queued and active subagent to stop immediately and closes active subagent
    /// stdin pipes so `pi-runtime` children begin exiting right away.
    pub(super) fn begin_close(&self) {
        self.closing.send_replace(true);
        let (links, tools): (Vec<Arc<Link>>, Vec<Tools>) = {
            let registry = lock_registry(&self.registry);
            let links = registry
                .active
                .values()
                .filter_map(|entry| entry.link.clone())
                .collect();
            let tools = registry
                .active
                .values()
                .map(|entry| entry.tools.clone_handle())
                .collect();
            (links, tools)
        };
        for link in links {
            link.close();
        }
        for tools in tools {
            tools.stop_calls();
        }
    }

    /// Records teardown outcomes for `id`:
    /// - On `!tools_ok`, adopts any currently recorded leftovers into `parent_tools`.
    /// - Considers `tools` clean only when `tools_ok` OR `(tools.is_idle() && !tools.has_leftovers())`.
    /// - Marks `tree_ended` and deletes `<scratch>/subagents/<id>/` as soon as `tree_ok` is true.
    /// - Removes `ActiveEntry` (releasing the concurrency permit and in-flight slot) ONLY once BOTH
    ///   `entry.tree_ended` AND `tools_clean` hold.
    ///
    /// Returns `tools_clean`.
    async fn finish_entry(&self, id: Uuid, tree_ok: bool, tools_ok: bool, tools: &Tools) -> bool {
        if !tools_ok {
            self.parent_tools.adopt_leftovers(tools);
        }
        let tools_clean = tools_ok || (tools.is_idle() && !tools.has_leftovers());
        let (dir_to_remove, removed) = {
            let mut registry = lock_registry(&self.registry);
            let Some(entry) = registry.active.get_mut(&id) else {
                return tools_clean;
            };
            let dir = if tree_ok {
                entry.tree_ended = true;
                entry.dir.take()
            } else {
                None
            };
            let remove_now = entry.tree_ended && tools_clean;
            let removed = if remove_now {
                registry.active.remove(&id)
            } else {
                None
            };
            (dir, removed)
        };
        if let Some(dir) = dir_to_remove {
            let _ = spawn_blocking(move || remove_subagent_dir(&dir)).await;
        }
        // Release permit & in-flight slot strictly AFTER both tree and tools are proven clean and
        // the subagent scratch directory has been removed.
        drop(removed);
        tools_clean
    }

    /// Concurrently reaps every active or unreaped subagent process tree and its tool trees before
    /// `deadline`. Returns `Err(CloseError)` if any spawn failed to settle, any tree could not be
    /// proven ended, or any subagent tool remained active.
    pub(super) async fn close(
        &self,
        deadline: Instant,
        os_deadline: std::time::Instant,
    ) -> Result<(), CloseError> {
        self.begin_close();
        let spawn_settled = timeout_at(deadline, self.wait_no_spawning()).await.is_ok();

        let snapshot: Vec<(Uuid, Tree, Tools, bool)> = {
            let registry = lock_registry(&self.registry);
            registry
                .active
                .iter()
                .map(|(id, entry)| {
                    (
                        *id,
                        entry.tree.clone(),
                        entry.tools.clone_handle(),
                        entry.tree_ended,
                    )
                })
                .collect()
        };

        let mut join_set = JoinSet::new();
        for (id, tree, tools, already_ended) in snapshot {
            join_set.spawn(async move {
                let end_tree = async {
                    if already_ended {
                        Ok(())
                    } else {
                        tree.end_by(os_deadline).await
                    }
                };
                let rest = deadline.saturating_duration_since(Instant::now());
                let (tree_res, tools_res) = tokio::join!(end_tree, tools.close(rest));
                (id, tools, tree_res, tools_res)
            });
        }

        let mut problems = Vec::new();
        let mut retriable = true;
        if !spawn_settled {
            problems.push("a subagent spawn did not settle in time".to_owned());
        }
        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok((id, tools, tree_res, tools_res)) => {
                    let tools_clean = self
                        .finish_entry(id, tree_res.is_ok(), tools_res.is_ok(), &tools)
                        .await;
                    if let Err(err) = tree_res {
                        problems.push(format!("subagent {id}: {err}"));
                    }
                    if let Err(err) = tools_res
                        && !tools_clean
                    {
                        problems.push(format!("subagent {id} tools: {err}"));
                    }
                }
                Err(err) => {
                    retriable = false;
                    problems.push(format!("subagent reap task failed: {err}"));
                }
            }
        }
        if !problems.is_empty() {
            return Err(CloseError {
                error: StillRunning(problems.join("; ")),
                retriable,
            });
        }
        if self.has_active_or_spawning() {
            return Err(CloseError {
                error: StillRunning("a subagent tree is still active".into()),
                retriable: true,
            });
        }
        Ok(())
    }

    async fn wait_no_spawning(&self) {
        loop {
            let notified = self.registry_changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if lock_registry(&self.registry).spawning == 0 {
                return;
            }
            notified.await;
        }
    }

    fn forward_usage(&self, event: Event) {
        if let Some(link) = self.parent_link.get().and_then(Weak::upgrade) {
            link.forward_usage(event);
        }
    }

    fn forward_if_usage(&self, event: Event) {
        match event {
            usage @ (Event::Usage { .. } | Event::RateLimits(_)) => self.forward_usage(usage),
            Event::Text { .. }
            | Event::ToolStarted { .. }
            | Event::ToolEnded { .. }
            | Event::TurnEnded(_) => {}
        }
    }

    /// Executes a single `subagent` tool call. Always returns an `Answer` (failures are isolated
    /// as `failed: true` with a redacted reason and `FailureClass` rather than failing the parent).
    pub(super) async fn call(
        &self,
        arguments: Value,
        cancelled: impl Future<Output = ()> + Send,
    ) -> Answer {
        let args = match parse_args(arguments, self.parent_read_only) {
            Ok(args) => args,
            Err(reason) => {
                return self.failed_answer(None, FailureClass::InvalidRequest, &reason);
            }
        };
        let label = args.label.as_deref();

        let mut cancelled = pin!(cancelled);
        if is_ready(&mut cancelled).await || self.is_closing() {
            return self.failed_answer(label, FailureClass::Unknown, "subagent cancelled");
        }

        let Some(in_flight) = InFlightGuard::try_acquire(&self.in_flight) else {
            return self.failed_answer(label, FailureClass::LimitReached, QUEUE_LIMIT_MESSAGE);
        };

        // Bounded FIFO wait for one of the 4 concurrency slots. `timeoutSeconds` does NOT tick
        // while queued, and cancellation wakes immediately without spawning a process.
        let permit = {
            let mut closing = self.closing.subscribe();
            let wait_close = async move {
                let _ = closing.wait_for(|closed| *closed).await;
            };
            tokio::select! {
                biased;
                () = &mut cancelled => {
                    return self.failed_answer(label, FailureClass::Unknown, "subagent cancelled while queued");
                }
                () = wait_close => {
                    return self.failed_answer(label, FailureClass::Unknown, "subagent cancelled: session closing");
                }
                acquired = self.slots.clone().acquire_owned() => match acquired {
                    Ok(permit) => permit,
                    Err(_) => {
                        return self.failed_answer(label, FailureClass::Unknown, "subagent runner closed");
                    }
                }
            }
        };

        if is_ready(&mut cancelled).await || self.is_closing() {
            return self.failed_answer(label, FailureClass::Unknown, "subagent cancelled");
        }

        let subagent_id = Uuid::new_v4();
        let session_ref = SessionRef(subagent_id.to_string());
        let sub_tools = self.parent_tools.for_subagent();

        // Spawn subagent `pi-runtime` inside `spawn_blocking` and register its `OwnedTree`
        // atomically before crossing an `.await` boundary so no drop can orphan a process.
        // Move `SpawningGuard` INTO the `spawn_blocking` closure (entered before checking
        // `is_closing()`) so dropping/aborting `call()` mid-spawn cannot let `close()` pass
        // `wait_no_spawning()` before `registry.active.insert` runs.
        let cancel_before_spawn = Arc::new(AtomicBool::new(false));
        let spawned = {
            let spawning = SpawningGuard::enter(&self.registry, &self.registry_changed);
            let executable = self.executable.clone();
            let pin = self.pin;
            let trees = self.trees.clone();
            let registry = self.registry.clone();
            let closing_rx = self.closing.subscribe();
            let cancel_flag = cancel_before_spawn.clone();
            let scratch = self.parent_tools.scratch().to_path_buf();
            let cwd = self.parent_tools.cwd().to_path_buf();
            let env = self.parent_tools.env().clone();
            let has_key = self.provider_key.is_some();
            let mut config = self.base_config.clone();
            let id_str = session_ref.0.clone();
            let sub_tools_entry = sub_tools.clone_handle();
            let max_turns = args.max_turns;
            let read_only = args.read_only;

            let spawn_task = spawn_blocking(move || {
                let _spawning = spawning;
                if *closing_rx.borrow() || cancel_flag.load(Ordering::Acquire) {
                    return Err("subagent cancelled before spawn".to_owned());
                }
                let (program, _) =
                    verify_program(Some(&executable), pin).map_err(|error| error.to_string())?;
                let subagent_dir = create_subagent_dir(&scratch, &id_str)?;
                let write_and_spawn = || -> Result<(OwnedTree, Pipes), String> {
                    let dir_str = subagent_dir
                        .to_str()
                        .ok_or_else(|| "the subagent session path is not Unicode".to_owned())?;
                    config["sessionDir"] = dir_str.into();
                    config["sessionId"] = id_str.clone().into();
                    config["systemPrompt"] = subagent_system_prompt(&cwd, read_only).into();
                    config["maxTurns"] = json!(max_turns);
                    // Subagents explicitly disable built-in search (no search credentials) and do
                    // not inherit parent skills.
                    config["search"] = Value::Bool(false);
                    if let Some(map) = config.as_object_mut() {
                        map.remove("skills");
                    }
                    let config_file = subagent_dir.join("pi.json");
                    fs::write(&config_file, config.to_string())
                        .map_err(|error| format!("failed to write subagent config: {error}"))?;
                    if *closing_rx.borrow() || cancel_flag.load(Ordering::Acquire) {
                        return Err("subagent cancelled before spawn".to_owned());
                    }
                    let mut cli_args: Vec<OsString> = vec![
                        "--mode".into(),
                        "rpc".into(),
                        "--host-config".into(),
                        config_file.into(),
                    ];
                    if has_key {
                        cli_args.push("--rpc-startup-credential".into());
                    }
                    let root = Root {
                        program,
                        args: cli_args,
                        env,
                        cwd,
                    };
                    trees.spawn(root).map_err(|error| match error {
                        SpawnError::Start(err) => format!("failed to start pi-runtime: {err}"),
                        SpawnError::Own(err) => format!("failed to own subagent tree: {err}"),
                    })
                };
                match write_and_spawn() {
                    Ok((owned_tree, pipes)) => {
                        let tree = Tree::new(owned_tree);
                        lock_registry(&registry).active.insert(
                            subagent_id,
                            ActiveEntry {
                                tree: tree.clone(),
                                tools: sub_tools_entry,
                                dir: Some(subagent_dir.clone()),
                                link: None,
                                tree_ended: false,
                                _held: (permit, in_flight),
                            },
                        );
                        Ok(SpawnedSubagent { tree, pipes })
                    }
                    Err(reason) => {
                        remove_subagent_dir(&subagent_dir);
                        Err(reason)
                    }
                }
            });
            // Keep awaiting `spawn_task` even if `cancelled` fires so the spawned tree is never
            // detached; set `cancel_before_spawn` immediately to abort pre-spawn if possible.
            tokio::pin!(spawn_task);
            let mut signalled = false;
            loop {
                tokio::select! {
                    biased;
                    () = &mut cancelled, if !signalled => {
                        signalled = true;
                        cancel_before_spawn.store(true, Ordering::Release);
                    }
                    joined = &mut spawn_task => {
                        break joined.map_err(|err| err.to_string()).and_then(|res| res);
                    }
                }
            }
        };

        let SpawnedSubagent { tree, pipes } = match spawned {
            Ok(spawned) => spawned,
            Err(reason) => {
                return self.failed_answer(label, FailureClass::RuntimeExited, &reason);
            }
        };

        // Execution timeout starts strictly AFTER acquiring permit and spawning `pi-runtime`.
        let deadline = Instant::now() + Duration::from_secs(args.timeout_seconds);
        let Pipes {
            stdin,
            stdout,
            stderr,
        } = pipes;
        let last_words = drain_stderr(stderr);

        let mut run_result = if cancel_before_spawn.load(Ordering::Acquire) || self.is_closing() {
            drop(stdin);
            drop(stdout);
            RunOutcome::Cancelled {
                link: None,
                events: None,
            }
        } else {
            self.run_spawned(
                subagent_id,
                &session_ref,
                &args,
                stdin,
                stdout,
                sub_tools.clone_handle(),
                deadline,
                &mut cancelled,
            )
            .await
        };

        // Always perform full teardown (close stdin, stop tools, drain final usage, reap process
        // tree + subagent bash trees) BEFORE releasing permit or returning.
        let (sub_link, mut sub_events) = match &mut run_result {
            RunOutcome::Finished { link, events, .. }
            | RunOutcome::TimedOut { link, events }
            | RunOutcome::Cancelled { link, events } => (link.take(), events.take()),
            RunOutcome::HandshakeFailed { .. } => (None, None),
        };

        if let Some(link) = &sub_link {
            link.close();
        }
        sub_tools.stop_calls();

        // Wait briefly for natural exit while draining any final `Event::Usage` frames.
        let grace = if self.is_closing() {
            SUBAGENT_CLOSE_EXIT_WITHIN
        } else {
            SUBAGENT_EXIT_WITHIN
        };
        if let Some(link) = &sub_link {
            let drain = async {
                let ended = link.ended();
                tokio::pin!(ended);
                loop {
                    tokio::select! {
                        () = &mut ended => break,
                        ev = recv_opt(&mut sub_events) => match ev {
                            Some(ev) => self.forward_if_usage(ev),
                            None => sub_events = None,
                        }
                    }
                }
            };
            let _ = timeout(grace, drain).await;
        }

        // Concurrently end the subagent `pi-runtime` tree and its `Tools` (bash trees) under one
        // shared `END_WITHIN` budget.
        let teardown_deadline = Instant::now() + END_WITHIN;
        let teardown_os_deadline = std::time::Instant::now() + END_WITHIN;
        let end_tools = async {
            let res = sub_tools.close(END_WITHIN).await;
            if let Some(link) = &sub_link {
                let _ = timeout_at(teardown_deadline, link.ended()).await;
                let _ = timeout_at(teardown_deadline, link.idle()).await;
            }
            res
        };
        let (tree_ended, tools_ended) = tokio::join!(tree.end_by(teardown_os_deadline), end_tools);

        // Drain any remaining buffered `Event::Usage` frames before resolving the tool call.
        if let Some(events) = &mut sub_events {
            while let Ok(ev) = events.try_recv() {
                self.forward_if_usage(ev);
            }
        }

        let _ = self
            .finish_entry(
                subagent_id,
                tree_ended.is_ok(),
                tools_ended.is_ok(),
                &sub_tools,
            )
            .await;

        match run_result {
            RunOutcome::Finished {
                end: TurnEnd::Completed,
                final_text,
                all_text,
                ..
            } => {
                let raw = if !final_text.trim().is_empty() {
                    final_text
                } else if !all_text.trim().is_empty() {
                    all_text
                } else {
                    EMPTY_REPLY_PLACEHOLDER.to_owned()
                };
                self.format_success(subagent_id, label, raw).await
            }
            RunOutcome::Finished {
                end:
                    TurnEnd::Failed {
                        message,
                        class,
                        evidence: _,
                    },
                ..
            } => {
                let stderr_tail = timeout(Duration::from_millis(200), last_words)
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .unwrap_or_default();
                let reason = if class == FailureClass::RuntimeExited && !stderr_tail.is_empty() {
                    format!("{message}: {stderr_tail}")
                } else {
                    message
                };
                self.failed_answer(label, class, &reason)
            }
            RunOutcome::Finished {
                end: TurnEnd::Interrupted,
                ..
            } => self.failed_answer(label, FailureClass::Unknown, "subagent interrupted"),
            RunOutcome::TimedOut { .. } => self.failed_answer(
                label,
                FailureClass::LimitReached,
                &format!("subagent timed out after {} seconds", args.timeout_seconds),
            ),
            RunOutcome::Cancelled { .. } => {
                self.failed_answer(label, FailureClass::Unknown, "subagent cancelled")
            }
            RunOutcome::HandshakeFailed { reason } => {
                let stderr_tail = timeout(Duration::from_millis(200), last_words)
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .unwrap_or_default();
                let full = if stderr_tail.is_empty() {
                    reason
                } else {
                    format!("{reason}: {stderr_tail}")
                };
                self.failed_answer(label, FailureClass::RuntimeExited, &full)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_spawned<F: Future<Output = ()> + Send>(
        &self,
        subagent_id: Uuid,
        session_ref: &SessionRef,
        args: &SubagentArgs,
        stdin: std::process::ChildStdin,
        stdout: std::process::ChildStdout,
        sub_tools: Tools,
        deadline: Instant,
        cancelled: &mut std::pin::Pin<&mut F>,
    ) -> RunOutcome {
        let mut closing = self.closing.subscribe();
        let wait_close = async move {
            let _ = closing.wait_for(|closed| *closed).await;
        };
        let mut wait_close = pin!(wait_close);
        let mut timer = pin!(tokio::time::sleep_until(deadline));

        let broken = |error: io::Error| error.to_string();
        let mut stdin = match ChildStdin::from_std(stdin) {
            Ok(stdin) => stdin,
            Err(error) => {
                return RunOutcome::HandshakeFailed {
                    reason: broken(error),
                };
            }
        };
        let mut stdout = match ChildStdout::from_std(stdout) {
            Ok(stdout) => BufReader::new(stdout),
            Err(error) => {
                return RunOutcome::HandshakeFailed {
                    reason: broken(error),
                };
            }
        };

        let handshake = async {
            if let Some(key) = &self.provider_key {
                send_startup_credential(&mut stdin, &mut stdout, key).await?;
            }
            let ready = until(&mut stdout, "ready").await?;
            release::verify_ready(&ready, session_ref, self.release)?;
            Ok::<Value, String>(ready)
        };
        let ready = tokio::select! {
            biased;
            () = &mut *cancelled => {
                return RunOutcome::Cancelled { link: None, events: None };
            }
            () = &mut wait_close => {
                return RunOutcome::Cancelled { link: None, events: None };
            }
            () = &mut timer => {
                return RunOutcome::TimedOut { link: None, events: None };
            }
            result = handshake => match result {
                Ok(ready) => ready,
                Err(reason) => return RunOutcome::HandshakeFailed { reason },
            }
        };

        let sub_pi_tools = PiTools::subagent(
            args.read_only,
            args.allow_mcp,
            sub_tools,
            self.parent_host.for_subagent(args.allow_mcp),
        );
        let sub_definitions = sub_pi_tools.definitions();
        let link_config = LinkConfig {
            protocol: self.protocol,
            secrets: self
                .provider_key
                .iter()
                .cloned()
                .chain(
                    self.search_keys
                        .slots()
                        .flat_map(|(_, list)| list.iter().cloned()),
                )
                .collect(),
            redactor: Redactor::with_search(
                self.provider_key.as_ref(),
                &self.search_keys,
                &self.mcp_servers,
            ),
            gate: self.gate.clone(),
            expected_request_body_sha256: None,
        };
        let (link, mut events) = Link::start(
            stdin,
            stdout,
            &ready,
            link_config,
            sub_pi_tools,
            sub_definitions,
        );

        // Register `link` immediately so `PiControl::close` can drop stdin without delay.
        if let Some(entry) = lock_registry(&self.registry).active.get_mut(&subagent_id) {
            entry.link = Some(link.clone());
        }
        if self.is_closing() {
            link.close();
            return RunOutcome::Cancelled {
                link: Some(link),
                events: Some(events),
            };
        }

        let prepared = tokio::select! {
            biased;
            () = &mut *cancelled => {
                return RunOutcome::Cancelled { link: Some(link), events: Some(events) };
            }
            () = &mut wait_close => {
                return RunOutcome::Cancelled { link: Some(link), events: Some(events) };
            }
            () = &mut timer => {
                return RunOutcome::TimedOut { link: Some(link), events: Some(events) };
            }
            res = link.prepare() => res,
        };
        if let Err(refused) = prepared {
            let reason = link.reason(&refused);
            return RunOutcome::Finished {
                link: Some(link),
                events: Some(events),
                end: TurnEnd::Failed {
                    message: reason,
                    evidence: byok_runtime::Evidence::Structured,
                    class: FailureClass::RuntimeExited,
                },
                final_text: String::new(),
                all_text: String::new(),
            };
        }

        if let Err(err) = link.prompt(Ok(json!({"message": args.task}))) {
            return RunOutcome::Finished {
                link: Some(link),
                events: Some(events),
                end: TurnEnd::Failed {
                    message: format!("failed to send subagent prompt: {err}"),
                    evidence: byok_runtime::Evidence::Structured,
                    class: FailureClass::RuntimeExited,
                },
                final_text: String::new(),
                all_text: String::new(),
            };
        }

        let mut all_text = String::new();
        let mut final_text = String::new();
        let end = loop {
            tokio::select! {
                biased;
                () = &mut *cancelled => {
                    return RunOutcome::Cancelled { link: Some(link), events: Some(events) };
                }
                () = &mut wait_close => {
                    return RunOutcome::Cancelled { link: Some(link), events: Some(events) };
                }
                () = &mut timer => {
                    return RunOutcome::TimedOut { link: Some(link), events: Some(events) };
                }
                received = events.recv() => match received {
                    Some(usage_event @ (Event::Usage { .. } | Event::RateLimits(_))) => {
                        self.forward_usage(usage_event);
                    }
                    Some(Event::Text { delta }) => {
                        push_bounded(&mut all_text, &delta, MAX_CAPTURED_BYTES);
                        push_bounded(&mut final_text, &delta, MAX_CAPTURED_BYTES);
                    }
                    Some(Event::ToolStarted { .. } | Event::ToolEnded { .. }) => {
                        final_text.clear();
                    }
                    Some(Event::TurnEnded(end)) => break end,
                    None => {
                        break TurnEnd::Failed {
                            message: "subagent exited unexpectedly".into(),
                            evidence: byok_runtime::Evidence::Structured,
                            class: FailureClass::RuntimeExited,
                        };
                    }
                }
            }
        };

        RunOutcome::Finished {
            link: Some(link),
            events: Some(events),
            end,
            final_text,
            all_text,
        }
    }

    async fn format_success(&self, id: Uuid, label: Option<&str>, raw: String) -> Answer {
        let with_label = match label {
            Some(label) => format!("[subagent: {label}]\n{raw}"),
            None => raw,
        };
        let redacted = self.redactor.text(with_label);
        let fallback = redacted.clone();
        let scratch = self.parent_tools.scratch().to_path_buf();
        let formatted = spawn_blocking(move || truncate_and_spill(&scratch, id, &redacted))
            .await
            .unwrap_or_else(|_| truncate_without_spill(&fallback));
        Answer {
            text: formatted,
            image: None,
            details: None,
            failed: false,
        }
    }

    fn failed_answer(&self, label: Option<&str>, class: FailureClass, reason: &str) -> Answer {
        let prefix = match label {
            Some(label) => format!(
                "Subagent \"{label}\" failed (class={}): ",
                class_name(&class)
            ),
            None => format!("Subagent failed (class={}): ", class_name(&class)),
        };
        let mut combined = self.redactor.text(format!("{prefix}{reason}"));
        if combined.len() > MAX_BYTES {
            let cut = combined.floor_char_boundary(MAX_BYTES);
            combined.truncate(cut);
            combined.push_str("... [truncated]");
        }
        Answer {
            text: combined,
            image: None,
            details: None,
            failed: true,
        }
    }
}

enum RunOutcome {
    Finished {
        link: Option<Arc<Link>>,
        events: Option<mpsc::Receiver<Event>>,
        end: TurnEnd,
        final_text: String,
        all_text: String,
    },
    TimedOut {
        link: Option<Arc<Link>>,
        events: Option<mpsc::Receiver<Event>>,
    },
    Cancelled {
        link: Option<Arc<Link>>,
        events: Option<mpsc::Receiver<Event>>,
    },
    HandshakeFailed {
        reason: String,
    },
}

fn class_name(class: &FailureClass) -> &'static str {
    match class {
        FailureClass::Auth => "auth",
        FailureClass::Quota { .. } => "quota",
        FailureClass::RateLimited => "rate_limited",
        FailureClass::Billing => "billing",
        FailureClass::ModelUnavailable => "model_unavailable",
        FailureClass::InputTooLarge => "input_too_large",
        FailureClass::InvalidRequest => "invalid_request",
        FailureClass::Overloaded => "overloaded",
        FailureClass::Provider => "provider",
        FailureClass::RuntimeExited => "runtime_exited",
        FailureClass::LimitReached => "limit_reached",
        FailureClass::OutputSchema => "output_schema",
        FailureClass::Unknown => "unknown",
    }
}

fn push_bounded(target: &mut String, delta: &str, max_bytes: usize) {
    if target.len() >= max_bytes {
        return;
    }
    let room = max_bytes - target.len();
    if delta.len() <= room {
        target.push_str(delta);
    } else {
        let end = delta.floor_char_boundary(room);
        target.push_str(&delta[..end]);
    }
}

/// Truncates already-redacted subagent output to `MAX_BYTES` (50 KiB) / `MAX_LINES` (2000 lines).
/// When truncated, writes the full **redacted** output to `<scratch>/pi-subagent-<id>.log` and
/// appends a note naming that file path.
fn truncate_and_spill(scratch: &Path, id: Uuid, redacted: &str) -> String {
    let cut = head(redacted);
    let Some(by) = cut.by else {
        return redacted.to_owned();
    };
    let spill_note = match write_spill_file(scratch, id, redacted) {
        Ok(path) => format!("Full output: {}", path.display()),
        Err(error) => format!("Could not save the full output: {error}"),
    };
    let most = size(MAX_BYTES);
    if cut.broken {
        let end = redacted.floor_char_boundary(MAX_BYTES);
        let prefix = &redacted[..end];
        return format!(
            "{prefix}\n\n[Showing first {} of {} ({most} limit). {spill_note}]",
            size(prefix.len()),
            size(redacted.len()),
        );
    }
    let total_lines = redacted.lines().count();
    let limit_note = match by {
        Limit::Lines => String::new(),
        Limit::Bytes => format!(" ({most} limit)"),
    };
    format!(
        "{}\n\n[Showing lines 1-{} of {total_lines}{limit_note}. {spill_note}]",
        cut.text, cut.lines,
    )
}

fn truncate_without_spill(redacted: &str) -> String {
    let cut = head(redacted);
    if cut.by.is_none() {
        return redacted.to_owned();
    }
    if cut.broken {
        let end = redacted.floor_char_boundary(MAX_BYTES);
        return format!("{}\n\n[Output truncated]", &redacted[..end]);
    }
    format!("{}\n\n[Output truncated]", cut.text)
}

fn write_spill_file(scratch: &Path, id: Uuid, redacted: &str) -> io::Result<PathBuf> {
    let directory = Directory::follow(scratch)?;
    let name = format!("pi-subagent-{id}.log");
    let mut file = directory.create_new_file(Path::new(&name))?;
    file.write_all(redacted.as_bytes())?;
    Ok(scratch.join(name))
}

fn create_subagent_dir(scratch: &Path, id: &str) -> Result<PathBuf, String> {
    let directory = Directory::follow(scratch)
        .map_err(|error| format!("failed to open scratch directory: {error}"))?;
    let relative = Path::new("subagents").join(id);
    directory
        .create_dir_all(&relative)
        .map_err(|error| format!("failed to create subagent directory: {error}"))?;
    Ok(scratch.join(relative))
}

fn remove_subagent_dir(dir: &Path) {
    if fs::symlink_metadata(dir).is_ok_and(|meta| !meta.file_type().is_symlink() && meta.is_dir()) {
        let _ = fs::remove_dir_all(dir);
    }
}

fn lock_registry(registry: &Mutex<Registry>) -> MutexGuard<'_, Registry> {
    registry.lock().unwrap_or_else(PoisonError::into_inner)
}

async fn is_ready<F: Future<Output = ()>>(future: &mut std::pin::Pin<&mut F>) -> bool {
    tokio::select! {
        biased;
        () = &mut *future => true,
        () = std::future::ready(()) => false,
    }
}

async fn recv_opt(events: &mut Option<mpsc::Receiver<Event>>) -> Option<Event> {
    match events {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn definition_has_strict_schema_and_parallel_guidance() {
        let def = definition();
        assert_eq!(def["name"], SUBAGENT_TOOL);
        let desc = def["description"].as_str().unwrap();
        assert!(desc.contains("parallel"), "{desc}");
        assert!(desc.contains("bash"), "{desc}");
        let schema = &def["inputSchema"];
        assert_eq!(schema["additionalProperties"], false);
        assert_eq!(schema["required"], json!(["task"]));
        assert_eq!(schema["properties"]["maxTurns"]["minimum"], 1);
        assert_eq!(schema["properties"]["maxTurns"]["maximum"], 32);
        assert_eq!(schema["properties"]["timeoutSeconds"]["minimum"], 1);
        assert_eq!(schema["properties"]["timeoutSeconds"]["maximum"], 900);
    }

    #[test]
    fn parse_args_enforces_strict_fail_closed_contract() {
        // Minimal valid call inherits parent_read_only.
        let ok = parse_args(json!({"task": "inspect src"}), false).unwrap();
        assert_eq!(
            ok,
            SubagentArgs {
                task: "inspect src".into(),
                label: None,
                read_only: false,
                allow_mcp: true,
                max_turns: DEFAULT_MAX_TURNS,
                timeout_seconds: DEFAULT_TIMEOUT_SECONDS,
            }
        );

        // Read-only parent inherits read_only=true and keeps parent-filtered MCP tools.
        let ro_parent = parse_args(json!({"task": "inspect"}), true).unwrap();
        assert!(ro_parent.read_only);
        assert!(ro_parent.allow_mcp);

        // Writable parent narrowed with readOnly: true disables all MCP tools (ADR-0013 #4).
        let narrowed = parse_args(
            json!({
                "task": "audit",
                "label": "sec-audit",
                "readOnly": true,
                "maxTurns": 1,
                "timeoutSeconds": 900
            }),
            false,
        )
        .unwrap();
        assert!(narrowed.read_only);
        assert!(!narrowed.allow_mcp);
        assert_eq!(narrowed.label.as_deref(), Some("sec-audit"));
        assert_eq!(narrowed.max_turns, 1);
        assert_eq!(narrowed.timeout_seconds, 900);

        // Read-only parent rejects readOnly: false.
        let err = parse_args(json!({"task": "x", "readOnly": false}), true).unwrap_err();
        assert!(err.contains("readOnly"), "{err}");

        // Boundary lengths: 64 KiB task and 64 B label pass; +1 byte fails.
        let max_task = "a".repeat(MAX_TASK_BYTES);
        let max_label = "b".repeat(MAX_LABEL_BYTES);
        assert!(parse_args(json!({"task": max_task, "label": max_label}), false).is_ok());
        assert!(parse_args(json!({"task": "a".repeat(MAX_TASK_BYTES + 1)}), false).is_err());
        assert!(
            parse_args(
                json!({"task": "ok", "label": "b".repeat(MAX_LABEL_BYTES + 1)}),
                false
            )
            .is_err()
        );

        // Reject non-object, unknown field, explicit nulls, bad types, blanks, control chars, out of range.
        let bad_cases = [
            json!("not-an-object"),
            json!(null),
            json!({}),
            json!({"task": ""}),
            json!({"task": "   \n\t  "}),
            json!({"task": 123}),
            json!({"task": null}),
            json!({"task": "ok", "extra": 1}),
            json!({"task": "ok", "label": null}),
            json!({"task": "ok", "label": ""}),
            json!({"task": "ok", "label": "bad\nlabel"}),
            json!({"task": "ok", "label": "bad\tlabel"}),
            json!({"task": "ok", "label": "bad\x00label"}),
            json!({"task": "ok", "readOnly": null}),
            json!({"task": "ok", "readOnly": "true"}),
            json!({"task": "ok", "maxTurns": null}),
            json!({"task": "ok", "maxTurns": 0}),
            json!({"task": "ok", "maxTurns": 33}),
            json!({"task": "ok", "maxTurns": -1}),
            json!({"task": "ok", "maxTurns": 1.0}),
            json!({"task": "ok", "maxTurns": "16"}),
            json!({"task": "ok", "timeoutSeconds": null}),
            json!({"task": "ok", "timeoutSeconds": 0}),
            json!({"task": "ok", "timeoutSeconds": 901}),
            json!({"task": "ok", "timeoutSeconds": 30.5}),
            json!({"task": "ok", "timeoutSeconds": "30"}),
        ];
        for bad in bad_cases {
            assert!(
                parse_args(bad.clone(), false).is_err(),
                "expected rejection for {bad}"
            );
        }
    }

    #[test]
    fn in_flight_guard_enforces_cap_and_releases_on_drop() {
        let counter = Arc::new(AtomicUsize::new(0));
        let mut guards = Vec::new();
        for _ in 0..MAX_IN_FLIGHT_SUBAGENTS {
            guards.push(InFlightGuard::try_acquire(&counter).expect("within cap"));
        }
        assert!(InFlightGuard::try_acquire(&counter).is_none());
        assert_eq!(counter.load(Ordering::Acquire), MAX_IN_FLIGHT_SUBAGENTS);

        guards.pop();
        assert_eq!(counter.load(Ordering::Acquire), MAX_IN_FLIGHT_SUBAGENTS - 1);
        let extra = InFlightGuard::try_acquire(&counter).expect("slot freed");
        assert!(InFlightGuard::try_acquire(&counter).is_none());
        drop(extra);
        drop(guards);
        assert_eq!(counter.load(Ordering::Acquire), 0);
    }

    #[test]
    fn truncate_and_spill_redacts_before_writing_log_and_respects_limits() {
        let temp = tempfile::tempdir().unwrap();
        let scratch = temp.path();
        let redactor = Redactor::new(Some(&ProviderKey::new("sk-secret-9999".into())), &[]);
        let id = Uuid::new_v4();

        // Short output is returned directly without creating a spill file.
        let short = redactor.text("hello sk-secret-9999".into());
        let out = truncate_and_spill(scratch, id, &short);
        assert_eq!(out, "hello [redacted]");
        assert!(!scratch.join(format!("pi-subagent-{id}.log")).exists());

        // Output exceeding 2000 lines spills full redacted output to scratch.
        let many_lines: String = (1..=2100)
            .map(|n| format!("line {n} sk-secret-9999\n"))
            .collect();
        let redacted = redactor.text(many_lines);
        let out = truncate_and_spill(scratch, id, &redacted);
        let spill_path = scratch.join(format!("pi-subagent-{id}.log"));
        assert!(spill_path.exists());
        assert!(out.contains(&spill_path.display().to_string()), "{out}");
        assert!(out.contains("Showing lines 1-2000 of 2100"), "{out}");
        assert!(!out.contains("sk-secret-9999"));
        let spilled = fs::read_to_string(&spill_path).unwrap();
        assert!(!spilled.contains("sk-secret-9999"));
        assert!(spilled.contains("line 2100 [redacted]"));

        // Single line exceeding 50 KiB still returns a 50 KiB prefix + spill path.
        let id2 = Uuid::new_v4();
        let one_line = "x".repeat(MAX_BYTES + 1024);
        let out2 = truncate_and_spill(scratch, id2, &one_line);
        assert!(out2.len() < MAX_BYTES + 512);
        assert!(out2.starts_with(&"x".repeat(100)));
        assert!(out2.contains(&format!("pi-subagent-{id2}.log")), "{out2}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn finish_entry_retains_active_entry_and_permit_while_subagent_tools_are_busy() {
        use byok_runtime::Launch;

        let temp = tempfile::tempdir().unwrap();
        let root = if cfg!(unix) {
            temp.path().canonicalize().unwrap()
        } else {
            temp.path().to_path_buf()
        };
        let scratch = root.join("scratch");
        let records = root.join("records");
        fs::create_dir_all(&scratch).unwrap();
        let trees = Arc::new(ProcessTrees::open(&records).unwrap());
        let mut launch_env = BTreeMap::new();
        for name in ["PATH", "SystemRoot", "SystemDrive", "COMSPEC"] {
            if let Some(val) = std::env::var_os(name) {
                launch_env.insert(name.into(), val);
            }
        }
        let launch = Launch {
            cwd: root.clone(),
            scratch: scratch.clone(),
            state: root.clone(),
            env: launch_env,
            executable: None,
            model: None,
            effort: None,
            instructions: None,
            provider: None,
            subscription: false,
            resume: None,
            provider_key: None,
            mcp_servers: Vec::new(),
            tool_gate: None,
            file_scope: None,
            read_only: false,
            without_asking: true,
            images: false,
            skills: Vec::new(),
            search: None,
            search_keys: SearchKeys::default(),
            prepared: None,
        };
        let parent_tools = Tools::open(&launch, trees.clone()).unwrap();
        let runner = SubagentRunner::new(SubagentConfig {
            executable: PathBuf::from("/nonexistent"),
            pin: Pin::Release,
            release: None,
            trees: trees.clone(),
            base_config: json!({}),
            protocol: None,
            provider_key: None,
            search_keys: SearchKeys::default(),
            mcp_servers: Vec::new(),
            gate: None,
            parent_read_only: false,
            parent_tools: parent_tools.clone_handle(),
            parent_host: HostTools::default(),
        });

        let sub_tools = parent_tools.for_subagent();
        let id = Uuid::new_v4();
        let sub_dir = create_subagent_dir(&scratch, &id.to_string()).unwrap();

        // Spawn a real trivial process so `ActiveEntry` holds a genuine `OwnedTree`.
        let program = std::env::current_exe().unwrap();
        let (owned_tree, _pipes) = trees
            .spawn(Root {
                program,
                args: vec!["--help".into()],
                env: BTreeMap::new(),
                cwd: root.clone(),
            })
            .unwrap();
        let tree = Tree::new(owned_tree);
        tree.end().await.unwrap();

        let permit = runner.slots.clone().acquire_owned().await.unwrap();
        let in_flight = InFlightGuard::try_acquire(&runner.in_flight).unwrap();
        lock_registry(&runner.registry).active.insert(
            id,
            ActiveEntry {
                tree,
                tools: sub_tools.clone_handle(),
                dir: Some(sub_dir.clone()),
                link: None,
                tree_ended: false,
                _held: (permit, in_flight),
            },
        );

        // Start a long-running tool call inside `sub_tools` so `sub_tools.is_idle() == false`.
        let (stop_tx, stop_rx) = watch::channel(false);
        let busy_tools = sub_tools.clone_handle();
        let busy_task = tokio::spawn(async move {
            let mut rx = stop_rx;
            let cancelled = async move {
                let _ = rx.wait_for(|v| *v).await;
            };
            busy_tools
                .call("bash", json!({"command": "sleep 30"}), cancelled)
                .await
        });
        while sub_tools.is_idle() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // `tree_ok == true`, `tools_ok == false` while `sub_tools` is still running:
        // `finish_entry` MUST delete `sub_dir`, keep `ActiveEntry` in `registry.active`, and
        // NOT release the concurrency permit or in-flight slot.
        let clean = runner.finish_entry(id, true, false, &sub_tools).await;
        assert!(!clean);
        assert!(
            !sub_dir.exists(),
            "subagent dir should be removed once tree ends"
        );
        assert!(runner.has_active_or_spawning());
        assert_eq!(
            runner.slots.available_permits(),
            MAX_CONCURRENT_SUBAGENTS - 1
        );
        assert_eq!(runner.in_flight.load(Ordering::Acquire), 1);

        // `runner.close` with an already-expired deadline MUST report `Err` (never swallow
        // `StillRunning` while `sub_tools` is non-idle).
        let now = Instant::now();
        let now_os = std::time::Instant::now();
        assert!(runner.close(now, now_os).await.is_err());
        assert!(runner.has_active_or_spawning());

        // Once the tool stops, `runner.close` proves everything ended and releases permit/slot.
        stop_tx.send_replace(true);
        let _ = busy_task.await;
        let future = Instant::now() + Duration::from_secs(3);
        let future_os = std::time::Instant::now() + Duration::from_secs(3);
        runner.close(future, future_os).await.unwrap();
        assert!(!runner.has_active_or_spawning());
        assert_eq!(runner.slots.available_permits(), MAX_CONCURRENT_SUBAGENTS);
        assert_eq!(runner.in_flight.load(Ordering::Acquire), 0);
    }
}
