//! What an agent does right now, for a product that looks at it.
//!
//! `task.progress` is not stored in the database. Each message goes to the [`Watch`]es of its run
//! in the process that received it and into a bounded in-memory snapshot keyed by
//! `(TenantId, RunId)` for a single active [`AttemptId`]. The snapshot is non-durable across Host
//! restarts or switches to another process; a process that hears nothing from the device still
//! shows every stored state of the run, at most [`LOOK_MS`] late, and clients resync from
//! [`Seen::Run`] and product `Views`.

use super::answer::{Answer, Chunks, Stop, events, internal, refuse};
use super::limits::{Open, Place, lock};
use super::{App, Environment, Failure, Login};
use async_trait::async_trait;
use byok_kernel::run::Run;
use byok_kernel::{AttemptId, RunId, TenantId};
use byok_store::StoreError;
use byok_store::runs::{News, RunStore};
use byok_wire::v10::Payload;
use byok_wire::v10::event::{
    AgentEvent, HARNESS_TODO_TOOLS, ReceivedEvent, is_readable_todo_result,
};
use byok_wire::v10::lifecycle::Progress;
use bytes::Bytes;
use http::request::Parts;
use http::{Response, StatusCode};
use percent_encoding::percent_decode_str;
use serde_json::json;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::future::poll_fn;
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};

/// What one slow reader may keep in memory, as bytes of the wire.
const WAITING_BYTES: usize = 1024 * 1024;
/// Maximum recent steps kept per active attempt snapshot.
const MAX_ATTEMPT_STEPS: usize = 16;
/// Maximum wire bytes kept per active attempt snapshot, including any retained `todo_progress`.
const MAX_ATTEMPT_BYTES: usize = 64 * 1024;
/// How long a change of the run by another process can stay unseen.
const LOOK_MS: u64 = 5_000;
/// How long a stream goes on after the product ended its login.
const LOGIN_MS: u64 = 30_000;
/// After so long without a message, and at most [`LOOK_MS`] more, a stream sends a comment. A proxy
/// can cut a connection that it thinks is dead.
const BEAT_MS: u64 = 15_000;

/// The runs that somebody looks at in this process, plus bounded progress snapshots.
#[derive(Clone)]
pub struct Live(Arc<Mutex<State>>);

impl Default for Live {
    fn default() -> Self {
        Self::with_snapshot_bytes(Self::DEFAULT_SNAPSHOT_BYTES)
    }
}

struct State {
    watched: HashMap<(TenantId, RunId), Vec<Arc<Mutex<Waiting>>>>,
    snapshots: Snapshots,
}

struct Snapshots {
    limit: usize,
    bytes: usize,
    next_order: u64,
    by_run: HashMap<(TenantId, RunId), AttemptSnapshot>,
    lru: BTreeMap<u64, (TenantId, RunId)>,
}

struct AttemptSnapshot {
    attempt: AttemptId,
    order: u64,
    ring: VecDeque<(usize, Arc<Step>)>,
    ring_bytes: usize,
    /// Steps required to reproduce the latest readable harness todo result (one step, or a
    /// `[ToolUse, ToolResult]` pair when split across consecutive steps in the ring).
    latest_todo: Vec<(usize, Arc<Step>)>,
    dropped: u64,
    last_seq: Option<i64>,
}

/// What one reader has not taken yet.
#[derive(Default)]
struct Waiting {
    messages: VecDeque<(usize, Arc<Step>)>,
    bytes: usize,
    missed: u64,
    /// The device numbers its messages from 1 in every attempt, and repeats one after a lost
    /// answer.
    last: Option<(AttemptId, i64)>,
    /// The run may have another state.
    changed: bool,
    waker: Option<Waker>,
}

/// One `task.progress`.
#[derive(Clone, Debug, PartialEq)]
pub struct Step {
    pub attempt: AttemptId,
    /// This application cannot open a sealed one.
    pub progress: Progress,
}

impl Step {
    fn number(&self) -> i64 {
        match &self.progress {
            Progress::Plain(plain) => plain.seq.get(),
            Progress::Sealed(sealed) => sealed.seq.get(),
        }
    }
}

impl fmt::Debug for Live {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Live").finish_non_exhaustive()
    }
}

impl Live {
    /// Default process-wide byte budget for in-memory progress snapshots.
    pub const DEFAULT_SNAPSHOT_BYTES: usize = 16 * 1024 * 1024;

    /// Builds a [`Live`] hub with the given process-wide snapshot byte cap.
    pub fn with_snapshot_bytes(bytes: usize) -> Self {
        Self(Arc::new(Mutex::new(State {
            watched: HashMap::new(),
            snapshots: Snapshots::new(bytes),
        })))
    }

    pub(super) fn set_snapshot_bytes(&self, bytes: usize) {
        let mut state = lock(&self.0);
        state.snapshots.set_limit(bytes);
    }

    fn tell(state: &State, key: &(TenantId, RunId), mut news: impl FnMut(&mut Waiting)) {
        for waiting in state.watched.get(key).into_iter().flatten() {
            let mut waiting = lock(waiting);
            news(&mut waiting);
            if let Some(waker) = waiting.waker.take() {
                waker.wake();
            }
        }
    }

    pub(super) fn changed(&self, tenant: &TenantId, run: &RunId) {
        let key = (tenant.clone(), run.clone());
        let state = lock(&self.0);
        Self::tell(&state, &key, |waiting| waiting.changed = true);
    }

    /// `size` is the length of the message on the wire.
    pub(super) fn step(&self, tenant: &TenantId, run: &RunId, step: Step, size: usize) {
        let key = (tenant.clone(), run.clone());
        let step = Arc::new(step);
        let mut state = lock(&self.0);
        state.snapshots.record(key.clone(), size, &step);
        Self::tell(&state, &key, |waiting| waiting.push(size, &step));
    }
}

impl Snapshots {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            bytes: 0,
            next_order: 0,
            by_run: HashMap::new(),
            lru: BTreeMap::new(),
        }
    }

    fn set_limit(&mut self, limit: usize) {
        if self.limit == limit {
            return;
        }
        self.limit = limit;
        self.evict_to_limit();
    }

    fn get(&self, key: &(TenantId, RunId)) -> Option<&AttemptSnapshot> {
        self.by_run.get(key)
    }

    fn remove(&mut self, key: &(TenantId, RunId)) {
        if let Some(removed) = self.by_run.remove(key) {
            self.lru.remove(&removed.order);
            self.bytes -= removed.bytes();
        }
    }

    fn evict_to_limit(&mut self) {
        while self.bytes > self.limit {
            let Some((_, oldest)) = self.lru.pop_first() else {
                break;
            };
            if let Some(removed) = self.by_run.remove(&oldest) {
                self.bytes -= removed.bytes();
            }
        }
    }

    fn evict_for_run(&mut self, key: &(TenantId, RunId), run: &Run) {
        if run.conclusion().is_some() {
            self.remove(key);
            return;
        }
        // Only evict attempts recorded in `run.attempts()` so a lagging store read never drops a
        // newer retry's snapshot.
        let stale = self.by_run.get(key).is_some_and(|snapshot| {
            run.attempt().as_ref() != Some(&snapshot.attempt)
                && run.attempts().any(|id| id == snapshot.attempt)
        });
        if stale {
            self.remove(key);
        }
    }

    fn take_order(&mut self) -> u64 {
        let order = self.next_order;
        self.next_order += 1;
        order
    }

    fn record(&mut self, key: (TenantId, RunId), size: usize, step: &Arc<Step>) {
        if self.limit == 0 {
            self.remove(&key);
            return;
        }
        let existing = self.by_run.remove(&key);
        let (mut snapshot, prev_order) = match existing {
            Some(previous) => {
                self.lru.remove(&previous.order);
                self.bytes -= previous.bytes();
                if previous.attempt == step.attempt {
                    let order = previous.order;
                    (previous, Some(order))
                } else {
                    (AttemptSnapshot::new(step.attempt.clone()), None)
                }
            }
            None => (AttemptSnapshot::new(step.attempt.clone()), None),
        };
        let accepted = snapshot.push(size, step, self.limit);
        if snapshot.is_empty() {
            return;
        }
        let order = if accepted {
            self.take_order()
        } else {
            prev_order.unwrap_or_else(|| self.take_order())
        };
        snapshot.order = order;
        self.bytes += snapshot.bytes();
        self.lru.insert(order, key.clone());
        self.by_run.insert(key, snapshot);
        self.evict_to_limit();
    }
}

impl AttemptSnapshot {
    fn new(attempt: AttemptId) -> Self {
        Self {
            attempt,
            order: 0,
            ring: VecDeque::new(),
            ring_bytes: 0,
            latest_todo: Vec::new(),
            dropped: 0,
            last_seq: None,
        }
    }

    fn is_empty(&self) -> bool {
        self.ring.is_empty() && self.latest_todo.is_empty()
    }

    fn todo_extra_bytes(&self) -> usize {
        let first_ring = self.ring.front().map(|(_, step)| step.number());
        self.latest_todo
            .iter()
            .filter(|(_, step)| first_ring.is_none_or(|first| step.number() < first))
            .map(|(size, _)| *size)
            .sum()
    }

    fn bytes(&self) -> usize {
        self.ring_bytes + self.todo_extra_bytes()
    }

    fn push(&mut self, size: usize, step: &Arc<Step>, global_limit: usize) -> bool {
        let number = step.number();
        if self.last_seq.is_some_and(|last| number <= last) {
            return false;
        }
        let budget = MAX_ATTEMPT_BYTES.min(global_limit);
        if let Some(candidate) = latest_todo_in_step(&self.ring, size, step) {
            let candidate_bytes = candidate
                .iter()
                .try_fold(0usize, |acc, (bytes, _)| acc.checked_add(*bytes));
            if candidate_bytes.is_some_and(|total| total <= budget) {
                self.latest_todo = candidate;
            } else {
                // Avoid retaining a superseded todo snapshot when the newer one exceeds budget.
                self.latest_todo.clear();
            }
        }
        self.last_seq = Some(number);
        self.ring.push_back((size, step.clone()));
        self.ring_bytes = self.ring_bytes.saturating_add(size);
        while self.ring.len() > MAX_ATTEMPT_STEPS || self.bytes() > budget {
            let Some((removed, _)) = self.ring.pop_front() else {
                break;
            };
            self.ring_bytes -= removed;
            self.dropped += 1;
        }
        true
    }

    fn seed(&self, waiting: &mut Waiting) {
        let first_ring = self.ring.front().map(|(_, step)| step.number());
        for (size, step) in &self.latest_todo {
            if first_ring.is_none_or(|first| step.number() < first) {
                waiting.messages.push_back((*size, step.clone()));
                waiting.bytes += *size;
            }
        }
        for (size, step) in &self.ring {
            waiting.messages.push_back((*size, step.clone()));
            waiting.bytes += *size;
        }
        waiting.missed = self.dropped;
        waiting.last = self.last_seq.map(|seq| (self.attempt.clone(), seq));
    }
}

type TodoOrigin<'a> = Option<&'a (usize, Arc<Step>)>;
type PendingTodo<'a> = HashMap<&'a str, (TodoOrigin<'a>, &'a AgentEvent)>;

fn latest_todo_in_step(
    ring: &VecDeque<(usize, Arc<Step>)>,
    size: usize,
    step: &Arc<Step>,
) -> Option<Vec<(usize, Arc<Step>)>> {
    // I10: never inspect sealed progress payloads.
    let Progress::Plain(plain) = &step.progress else {
        return None;
    };
    let mut pending_by_id: PendingTodo<'_> = HashMap::new();
    let mut last_unnamed: PendingTodo<'_> = HashMap::new();
    for entry in ring {
        if let Progress::Plain(prior) = &entry.1.progress {
            scan_todo_events(
                Some(entry),
                &prior.events,
                &mut pending_by_id,
                &mut last_unnamed,
            );
        }
    }
    let found = scan_todo_events(None, &plain.events, &mut pending_by_id, &mut last_unnamed)?;
    let mut retained = Vec::with_capacity(2);
    if let Some(use_entry) = found {
        retained.push((use_entry.0, use_entry.1.clone()));
    }
    retained.push((size, step.clone()));
    Some(retained)
}

fn scan_todo_events<'a>(
    origin: TodoOrigin<'a>,
    events: &'a [ReceivedEvent],
    pending_by_id: &mut PendingTodo<'a>,
    last_unnamed: &mut PendingTodo<'a>,
) -> Option<TodoOrigin<'a>> {
    let mut latest = None;
    for received in events {
        let ReceivedEvent::Known(event) = received else {
            continue;
        };
        match event.as_ref() {
            AgentEvent::ToolUse {
                tool, tool_call_id, ..
            } if HARNESS_TODO_TOOLS.contains(&tool.as_str()) => {
                if let Some(id) = tool_call_id.as_ref() {
                    pending_by_id.insert(id.as_str(), (origin, event.as_ref()));
                } else {
                    last_unnamed.insert(tool.as_str(), (origin, event.as_ref()));
                }
            }
            AgentEvent::ToolResult {
                tool, tool_call_id, ..
            } if HARNESS_TODO_TOOLS.contains(&tool.as_str()) => {
                let matched = tool_call_id
                    .as_ref()
                    .and_then(|id| pending_by_id.remove(id.as_str()))
                    .or_else(|| last_unnamed.remove(tool.as_str()));
                let matched_event = matched.map(|(_, use_event)| use_event);
                if is_readable_todo_result(event.as_ref(), matched_event) {
                    let prior_use = if tool == "todo" {
                        None
                    } else {
                        matched.and_then(|(use_origin, _)| use_origin)
                    };
                    latest = Some(prior_use);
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
    latest
}

impl Waiting {
    fn push(&mut self, size: usize, step: &Arc<Step>) {
        let number = step.number();
        if let Some((attempt, last)) = &self.last
            && *attempt == step.attempt
            && number <= *last
        {
            return;
        }
        self.last = Some((step.attempt.clone(), number));
        self.messages.push_back((size, step.clone()));
        self.bytes += size;
        while self.bytes > WAITING_BYTES
            && let Some((size, _)) = self.messages.pop_front()
        {
            self.bytes -= size;
            self.missed += 1;
        }
    }

    fn pop(&mut self) -> Option<Seen> {
        if self.missed > 0 {
            return Some(Seen::Missed(std::mem::take(&mut self.missed)));
        }
        let (size, step) = self.messages.pop_front()?;
        self.bytes -= size;
        Some(Seen::Step(step))
    }
}

/// What a [`Watch`] shows.
#[derive(Clone, Debug, PartialEq)]
pub enum Seen {
    /// The stored state: first of all, and after each change. One that lasted only a moment can be
    /// left out. The end of the run comes after all of its progress, and nothing follows it.
    Run(Box<Run>),
    Step(Arc<Step>),
    /// So many older messages were dropped here, because the reader is slower than the device or
    /// because the snapshot ring evicted them.
    Missed(u64),
}

/// The state of one run and what its agent does, until the run ends. After an interruption, a new
/// one starts with the stored state, replays any cached snapshot for the active attempt, and goes
/// on from there.
pub struct Watch {
    store: Arc<dyn RunStore>,
    environment: Arc<dyn Environment>,
    live: Live,
    key: (TenantId, RunId),
    waiting: Arc<Mutex<Waiting>>,
    /// The last state that was read.
    run: Run,
    shown: Shown,
    /// The first of them to end tells that the last read is out of date.
    stale: Option<[News; 2]>,
}

enum Turn {
    Seen(Seen),
    Quiet,
    End,
}

#[derive(Clone, Copy, PartialEq)]
enum Shown {
    /// The first state is still to come, and goes before every message.
    Nothing,
    /// The messages that came before the last read go before its state.
    Before,
    Last,
}

impl fmt::Debug for Watch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Watch").field(&self.key).finish()
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        let mut state = lock(&self.live.0);
        if let Some(watches) = state.watched.get_mut(&self.key) {
            watches.retain(|waiting| !Arc::ptr_eq(waiting, &self.waiting));
            if watches.is_empty() {
                state.watched.remove(&self.key);
            }
        }
    }
}

impl Watch {
    /// Nothing after the end of the run. The caller may drop a call that waits, and call again.
    pub async fn next(&mut self) -> Result<Option<Seen>, StoreError> {
        loop {
            match self.turn().await? {
                Turn::Seen(seen) => return Ok(Some(seen)),
                Turn::Quiet => {}
                Turn::End => return Ok(None),
            }
        }
    }

    /// One look or one wait of at most [`LOOK_MS`].
    async fn turn(&mut self) -> Result<Turn, StoreError> {
        if self.shown == Shown::Last && self.run.conclusion().is_some() {
            return Ok(Turn::End);
        }
        if self.shown != Shown::Nothing
            && let Some(seen) = lock(&self.waiting).pop()
        {
            return Ok(Turn::Seen(seen));
        }
        if self.shown != Shown::Last {
            self.shown = Shown::Last;
            return Ok(Turn::Seen(Seen::Run(Box::new(self.run.clone()))));
        }
        if self.stale.is_some() {
            self.wait().await;
        } else {
            self.look().await?;
        }
        Ok(Turn::Quiet)
    }

    async fn look(&mut self) -> Result<(), StoreError> {
        let (tenant, run) = &self.key;
        // The order matters: news after the read must end the wait.
        lock(&self.waiting).changed = false;
        let installation = &self.run.submission().installation;
        let news = self.store.listen(tenant, installation).await?;
        let read = self.store.load_run(tenant, run).await?;
        if let Some(run) = read.filter(|run| *run != self.run) {
            self.run = run;
            self.shown = Shown::Before;
            lock(&self.live.0)
                .snapshots
                .evict_for_run(&self.key, &self.run);
        }
        let environment = self.environment.clone();
        let sleep = Box::pin(async move { environment.sleep(LOOK_MS).await });
        self.stale = Some([news, sleep]);
        Ok(())
    }

    /// Ends with a message, or when the state must be read again.
    async fn wait(&mut self) {
        let (waiting, stale) = (&self.waiting, &mut self.stale);
        poll_fn(|context| {
            let mut waiting = lock(waiting);
            waiting.waker = Some(context.waker().clone());
            let arrived = waiting.missed > 0 || !waiting.messages.is_empty();
            let changed = waiting.changed;
            drop(waiting);
            let old = changed
                || stale.as_mut().is_none_or(|[news, sleep]| {
                    news.as_mut().poll(context).is_ready()
                        || sleep.as_mut().poll(context).is_ready()
                });
            if old {
                *stale = None;
            }
            if old || arrived {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

impl App {
    /// Looks at a run of this tenant, if there is one.
    pub async fn watch(&self, tenant: &TenantId, run: &RunId) -> Result<Option<Watch>, StoreError> {
        let Some(run) = self.runs.store.load_run(tenant, run).await? else {
            return Ok(None);
        };
        let key = (tenant.clone(), run.id().clone());
        let waiting = Arc::<Mutex<Waiting>>::default();
        let mut state = lock(&self.live.0);
        state.snapshots.set_limit(self.settings.live_snapshot_bytes);
        state.snapshots.evict_for_run(&key, &run);
        if let Some(attempt) = run.attempt()
            && let Some(snapshot) = state.snapshots.get(&key)
            && snapshot.attempt == attempt
        {
            snapshot.seed(&mut lock(&waiting));
        }
        state
            .watched
            .entry(key.clone())
            .or_default()
            .push(waiting.clone());
        drop(state);
        Ok(Some(Watch {
            store: self.runs.store.clone(),
            environment: self.environment.clone(),
            live: self.live.clone(),
            key,
            waiting,
            run,
            shown: Shown::Nothing,
            stale: None,
        }))
    }

    /// `GET /byok/host/live?run=<id>`: a [`Watch`] as server-sent events. A browser connects again
    /// on its own, so the page closes its `EventSource` when `phase` is `ended`.
    pub(super) async fn live(&self, parts: &Parts) -> Result<Response<Answer>, Stop> {
        let owner = self.owner(parts).await?;
        let missing = || refuse(StatusCode::NOT_FOUND, "not found");
        let query = parts.uri.query().unwrap_or_default();
        let run = query.split('&').find_map(|pair| pair.strip_prefix("run="));
        let run = run.and_then(|run| percent_decode_str(run).decode_utf8().ok());
        let run = run.and_then(|run| RunId::new(run).ok());
        let run = run.ok_or_else(missing)?;
        let watch = self.watch(&owner.tenant, &run).await.map_err(internal)?;
        let place = self.place(Open::Watches, owner.tenant.as_str())?;
        let stream = Stream {
            _place: place,
            watch: watch.ok_or_else(missing)?,
            request: parts.clone(),
            login: self.login.clone(),
            checked: self.environment.now(),
            sent: self.environment.now(),
        };
        Ok(events(stream, self.environment.clone()))
    }
}

struct Stream {
    _place: Place,
    watch: Watch,
    request: Parts,
    login: Arc<dyn Login>,
    /// When the login was still good.
    checked: u64,
    /// When the last bytes went out.
    sent: u64,
}

#[async_trait]
impl Chunks for Stream {
    async fn next(&mut self) -> Result<Option<Bytes>, Failure> {
        let seen = loop {
            let turn = self.watch.turn().await?;
            let now = self.watch.environment.now();
            if now >= self.checked + LOGIN_MS {
                let owner = self.login.owner(&self.request).await?;
                if owner.is_none_or(|owner| owner.tenant != self.watch.key.0) {
                    return Ok(None);
                }
                self.checked = now;
            }
            match turn {
                Turn::Seen(seen) => {
                    self.sent = now;
                    break seen;
                }
                Turn::Quiet if now >= self.sent + BEAT_MS => {
                    self.sent = now;
                    return Ok(Some(Bytes::from_static(b":\n\n")));
                }
                Turn::Quiet => {}
                Turn::End => return Ok(None),
            }
        };
        let (kind, data) = match seen {
            Seen::Run(run) => {
                let mut state = serde_json::to_value(run.phase())?;
                state["attempt"] = json!(run.attempts().last());
                ("run", state.to_string())
            }
            Seen::Step(step) => {
                let progress = Payload::from(step.progress.clone()).encode();
                let attempt = json!(step.attempt);
                let data = format!(r#"{{"attempt":{attempt},"progress":{progress}}}"#);
                ("progress", data)
            }
            Seen::Missed(messages) => ("missed", json!({ "messages": messages }).to_string()),
        };
        Ok(Some(format!("event: {kind}\ndata: {data}\n\n").into()))
    }
}
