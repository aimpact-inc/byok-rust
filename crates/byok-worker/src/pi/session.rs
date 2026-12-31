//! One session: which prompt runs, what pi asks for, and what the device hears of it.

use super::read;
use super::subagent::SubagentRunner;
use super::tools::PiTools;
use crate::redact::Redactor;
use crate::tools::{BashHandoff, Image, attached};
use byok_runtime::{
    ControlError, Event, Evidence, FailureClass, Launch, PreparedHistoryMessage, Protocol,
    ProviderKey, QuotaScope, RateLimits, StillRunning, ToolCall, ToolGate, ToolText, TurnEnd,
    UserInput, Verdict,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use std::{fmt, fs};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::mpsc::{self, OwnedPermit};
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::spawn_blocking;
use tokio::time::sleep;

/// How many events wait for the device. A fast model needs ten minutes to write as many. pi stops
/// when its stdout is not read, so a full channel must not hold up the reader.
const EVENTS: usize = 64 * 1024;
/// How many lines wait for pi.
const LINES: usize = 256;
/// How long a turn may take to end after an interrupt, or after pi has settled it with calls open.
const TURN_WITHIN: Duration = Duration::from_secs(10);
/// How much of the reason for a failed call the model reads. More could make the frame too long, and
/// then pi would wait for a day.
const ERROR_CHARS: usize = 16 * 1024;

/// What the control and the tasks of a session share.
pub(super) struct Link {
    state: Mutex<State>,
    changed: Notify,
    protocol: Option<Protocol>,
    secrets: Vec<ProviderKey>,
    redactor: Redactor,
    gate: Option<Arc<dyn ToolGate>>,
    tools: PiTools,
    /// What pi and the model know about them.
    definitions: Value,
    /// The longest line that pi reads.
    frame_bytes: u64,
    supports_discard_turn: bool,
}

struct State {
    /// `None` after the end of the session.
    out: Option<Out>,
    /// Without it stdin closes, and pi stops the run and exits.
    stdin: Option<mpsc::Sender<Vec<u8>>>,
    turn: Option<Turn>,
    frames: u64,
    asked: BTreeMap<u64, oneshot::Sender<Result<Value, Refused>>>,
    /// The tools that run for pi, by the id of its request, with whether they have to stop. A call
    /// stays here until nothing runs for it any more.
    calls: BTreeMap<String, ToolCallState>,
    closing: bool,
    /// Optional `ADR-0015` digest attached to the first prompt frame only.
    expected_request_body_sha256: Option<String>,
    /// Why the session has ended.
    reason: String,
}

struct ToolCallState {
    stop: watch::Sender<bool>,
    handed_off: bool,
}

struct Out {
    events: mpsc::Sender<Event>,
    /// The place for the end of a turn that nothing else can end any more.
    last: OwnedPermit<Event>,
}

/// Pi reports a request separately from the assistant message. A retry can
/// produce usage without an answer, so never zip two independent streams.
#[derive(Default)]
struct Attribution {
    requests: BTreeSet<String>,
    waiting: bool,
    model: Option<byok_runtime::ResponseModel>,
    ambiguous: bool,
}

impl Attribution {
    fn request(&mut self, frame: &Value) {
        if self.ambiguous {
            return;
        }
        let attempt = frame["attemptId"].as_str();
        self.ambiguous = self.waiting
            || frame["kind"] != "model"
            || self.requests.len() == 256
            || !attempt.is_some_and(|id| {
                !id.is_empty() && id.len() <= 256 && self.requests.insert(id.to_owned())
            });
        self.waiting = true;
    }

    fn answer(&mut self, message: &Value) {
        let reported = message["responseModel"]
            .as_str()
            .and_then(|name| byok_runtime::ResponseModel::try_from(name.to_owned()).ok());
        if !std::mem::take(&mut self.waiting)
            || reported.is_none()
            || self.model.is_some() && self.model != reported
        {
            self.ambiguous = true;
        }
        self.model = reported;
    }

    fn confirmed(self) -> Option<byok_runtime::ResponseModel> {
        self.model.filter(|_| !self.ambiguous && !self.waiting)
    }
}

struct Turn {
    attribution: Attribution,
    /// The id of the frame that holds the prompt.
    frame: u64,
    /// How pi calls the turn, as soon as it has taken the prompt.
    id: Value,
    /// Nothing may run for it any more, whatever pi still asks for.
    interrupted: bool,
    /// pi has said its last word about it.
    settled: bool,
    /// The prompt is in the conversation. So the next text of a user there is a steer.
    prompted: bool,
    /// The steers that pi has not put into the conversation, by the ids of their frames. It takes
    /// them in this order.
    steers: VecDeque<(u64, oneshot::Sender<Result<(), ControlError>>)>,
    /// Redacted Channel 2 `web_search` observations keyed by `toolCallId` when `pi-runtime`
    /// provides one, or queued in `stdin` frame order for fixtures that omit `toolCallId`.
    web_searches_by_call: BTreeMap<String, Value>,
    web_searches: VecDeque<Value>,
}

/// Why pi did not do it.
#[derive(Debug)]
pub(super) enum Refused {
    Closed,
    /// The frame has more bytes than this.
    TooLong(u64),
    Because(String),
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("the session has ended"),
            Self::TooLong(limit) => write!(f, "it is longer than {limit} bytes"),
            Self::Because(reason) => f.write_str(reason),
        }
    }
}

type Answer = oneshot::Receiver<Result<Value, Refused>>;

/// Session-scoped credentials, redactor, protocol, and tool gate needed by [`Link`].
pub(super) struct LinkConfig {
    pub(super) protocol: Option<Protocol>,
    pub(super) secrets: Vec<ProviderKey>,
    pub(super) redactor: Redactor,
    pub(super) gate: Option<Arc<dyn ToolGate>>,
    pub(super) expected_request_body_sha256: Option<String>,
}

impl From<Launch> for LinkConfig {
    fn from(launch: Launch) -> Self {
        let redactor = Redactor::with_search(
            launch.provider_key.as_ref(),
            &launch.search_keys,
            &launch.mcp_servers,
        );
        let secrets = launch
            .provider_key
            .into_iter()
            .chain(
                launch
                    .search_keys
                    .slots()
                    .flat_map(|(_, list)| list.iter().cloned()),
            )
            .collect();
        Self {
            protocol: launch.provider.map(|provider| provider.protocol),
            secrets,
            redactor,
            gate: launch.tool_gate,
            expected_request_body_sha256: launch
                .prepared
                .map(|prepared| prepared.expected_request_body_sha256),
        }
    }
}

/// Applies `timeoutMs` and `parallel` identically for `--mode prepare` and `--mode rpc`.
pub(super) fn finalize_definitions(
    tools: &PiTools,
    mut definitions: Value,
    max_timeout_ms: u64,
) -> Value {
    for tool in definitions.as_array_mut().into_iter().flatten() {
        // A person may have to answer the gate, so pi waits as long as it can.
        tool["timeoutMs"] = max_timeout_ms.into();
        let name = tool["name"].as_str().unwrap_or_default();
        tool["parallel"] = tools.can_run_in_parallel(name).into();
    }
    definitions
}

impl Link {
    /// `ready` is what pi said about itself.
    pub(super) fn start(
        stdin: ChildStdin,
        stdout: BufReader<ChildStdout>,
        ready: &Value,
        config: impl Into<LinkConfig>,
        tools: PiTools,
        definitions: Value,
    ) -> (Arc<Self>, mpsc::Receiver<Event>) {
        // Neither of the two reaches the model.
        let max_timeout_ms = ready["externalTools"]["maxTimeoutMs"].as_u64().unwrap_or(0);
        let definitions = finalize_definitions(&tools, definitions, max_timeout_ms);
        let frame_bytes = ready["limits"]["frameBytes"].as_u64().unwrap_or(0);
        let supports_discard_turn = ready["supportedCommands"]
            .as_array()
            .is_some_and(|commands| commands.iter().any(|command| command == "discard_turn"));
        let (link, lines, events) = Self::new(
            EVENTS,
            frame_bytes,
            supports_discard_turn,
            config.into(),
            tools,
            definitions,
        );
        link.tools.attach_parent(&link);
        tokio::spawn(write(stdin, lines));
        tokio::spawn(link.clone().listen(stdout));
        (link, events)
    }

    fn new(
        places: usize,
        frame_bytes: u64,
        supports_discard_turn: bool,
        config: LinkConfig,
        tools: PiTools,
        definitions: Value,
    ) -> (Arc<Self>, mpsc::Receiver<Vec<u8>>, mpsc::Receiver<Event>) {
        let (events, received) = mpsc::channel(places + 1);
        let Ok(last) = events.clone().try_reserve_owned() else {
            unreachable!("the channel is new")
        };
        let (stdin, lines) = mpsc::channel(LINES);
        let state = State {
            out: Some(Out { events, last }),
            stdin: Some(stdin),
            turn: None,
            frames: 0,
            asked: BTreeMap::new(),
            calls: BTreeMap::new(),
            closing: false,
            expected_request_body_sha256: config.expected_request_body_sha256,
            reason: String::new(),
        };
        let link = Self {
            state: Mutex::new(state),
            changed: Notify::new(),
            protocol: config.protocol,
            secrets: config.secrets,
            redactor: config.redactor,
            gate: config.gate,
            tools,
            definitions,
            frame_bytes,
            supports_discard_turn,
        };
        (Arc::new(link), lines, received)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The order of the frames is the order in which the callers held the state.
    fn send(&self, state: &mut State, mut frame: Value) -> Result<u64, Refused> {
        let stdin = state.stdin.as_ref().ok_or(Refused::Closed)?;
        state.frames += 1;
        let id = state.frames;
        frame["id"] = id.into();
        let line = format!("{frame}\n");
        // pi would end the session.
        if line.len() as u64 > self.frame_bytes {
            return Err(Refused::TooLong(self.frame_bytes));
        }
        // pi would refuse it without saying which frame it means.
        if self.secrets.iter().any(|key| quotes(&line, key)) {
            return Err(Refused::Because("it contains the key".into()));
        }
        if stdin.try_send(line.into_bytes()).is_err() {
            self.end(state, "pi does not read");
            return Err(Refused::Closed);
        }
        Ok(id)
    }

    fn request(&self, state: &mut State, frame: Value) -> Result<Answer, Refused> {
        let id = self.send(state, frame)?;
        let (sender, answer) = oneshot::channel();
        state.asked.insert(id, sender);
        Ok(answer)
    }

    async fn ask(&self, frame: Value) -> Result<Value, Refused> {
        let answer = self.request(&mut self.state(), frame)?;
        answer.await.unwrap_or(Err(Refused::Closed))
    }

    /// Makes pi ready for a prompt. Nothing may run.
    pub(super) async fn prepare(&self) -> Result<(), Refused> {
        self.recover().await?;
        self.register().await
    }

    /// Seeds ordered `user`/`assistant` text history into a brand-new session (`ADR-0015`).
    pub(super) async fn seed_history(
        &self,
        history: &[PreparedHistoryMessage],
    ) -> Result<(), Refused> {
        if history.is_empty() {
            return Ok(());
        }
        self.ask(json!({ "type": "seed_history", "messages": history }))
            .await
            .map(drop)
    }

    async fn register(&self) -> Result<(), Refused> {
        let configured = self.configure(self.definitions.clone()).await?;
        let active = configured["activeTools"].as_array();
        // pi sorts them.
        let names: BTreeSet<_> = active.into_iter().flatten().map(Value::as_str).collect();
        if names != self.tools.names().map(Some).collect() {
            let reason = format!("pi has other tools than it was given: {configured}");
            return Err(Refused::Because(reason));
        }
        Ok(())
    }

    async fn configure(&self, tools: Value) -> Result<Value, Refused> {
        self.ask(json!({"type": "configure_external_tools", "tools": tools}))
            .await
    }

    /// pi takes no prompt while it has an interrupted turn. `discard_turn` atomically retires every
    /// pending operation without dispatching tools or sending another model request.
    async fn recover(&self) -> Result<(), Refused> {
        let state = self.ask(json!({"type": "get_state"})).await?;
        let pending_empty = state["pendingOperations"]
            .as_array()
            .is_none_or(Vec::is_empty);
        if state["turnId"].is_null() && pending_empty {
            return Ok(());
        }
        if !self.supports_discard_turn {
            return Err(Refused::Because(
                "pi does not support discard_turn to recover an interrupted turn".into(),
            ));
        }
        let mut request = json!({"type": "discard_turn"});
        if let Some(turn_id) = state["turnId"].as_str().filter(|id| !id.is_empty()) {
            request["turnId"] = json!(turn_id);
        }
        self.ask(request).await?;
        Ok(())
    }

    /// What the frame of a prompt or a steer says. The images get smaller until all of them fit.
    pub(super) async fn content(&self, input: UserInput) -> Result<Value, Refused> {
        if input.images.is_empty() {
            return Ok(json!({"message": input.text}));
        }
        let mut content = Vec::new();
        // A model service refuses an empty text.
        if !input.text.is_empty() {
            content.push(json!({"type": "text", "text": input.text}));
        }
        let rest = json!(content).to_string().len() + 4096;
        let room = (self.frame_bytes as usize).saturating_sub(rest) / 4 * 3;
        let limit = room / input.images.len();
        let images = spawn_blocking(move || {
            let read = |path: &PathBuf| {
                let bytes = fs::read(path).map_err(|error| error.to_string())?;
                attached(bytes, limit)
            };
            let images: Result<Vec<_>, _> = input.images.iter().map(read).collect();
            images
        });
        let images = images.await.map_err(|error| error.to_string());
        let images = images
            .flatten()
            .map_err(|why| Refused::Because(format!("an image cannot be read: {why}")))?;
        content.extend(images.iter().map(Image::content));
        Ok(json!({"content": content}))
    }

    /// Does not wait for pi. A prompt that pi refuses ends like one that failed, because its reason
    /// has no other way to the device.
    pub(super) fn prompt(&self, content: Result<Value, Refused>) -> Result<(), ControlError> {
        let mut state = self.state();
        if state.out.is_none() || state.closing {
            return Err(ControlError::Closed);
        }
        if state.turn.is_some() {
            return Err(ControlError::Busy);
        }
        let sent = content.and_then(|mut prompt| {
            prompt["type"] = "prompt".into();
            if let Some(digest) = state.expected_request_body_sha256.as_ref() {
                prompt["expectedRequestBodySha256"] = digest.as_str().into();
            }
            let frame = self.send(&mut state, prompt)?;
            state.expected_request_body_sha256 = None;
            Ok(frame)
        });
        match sent {
            Ok(frame) => {
                state.turn = Some(Turn {
                    attribution: Attribution::default(),
                    frame,
                    id: Value::Null,
                    interrupted: false,
                    settled: false,
                    prompted: false,
                    steers: VecDeque::new(),
                    web_searches_by_call: BTreeMap::new(),
                    web_searches: VecDeque::new(),
                });
            }
            Err(Refused::Closed) => return Err(ControlError::Closed),
            Err(refused) => {
                let end = failed(refused.to_string(), FailureClass::Unknown);
                self.event(&mut state, Event::TurnEnded(end));
            }
        }
        Ok(())
    }

    /// Waits until pi has put the text into the conversation. pi takes a steer before it knows whether
    /// the model will answer once more, and drops it when the turn ends.
    ///
    /// pi reads the frames in order, so this cannot reach a later prompt.
    pub(super) async fn steer(&self, mut steer: Value) -> Result<(), ControlError> {
        let taken = {
            let mut state = self.state();
            if state.out.is_none() || state.closing {
                return Err(ControlError::Closed);
            }
            let turn = state.turn.as_ref();
            if turn.is_none_or(|turn| turn.interrupted || turn.settled) {
                return Err(ControlError::NotRunning);
            }
            steer["type"] = "queue_message".into();
            steer["deliverAs"] = "steer".into();
            let frame = self
                .send(&mut state, steer)
                .map_err(|refused| match refused {
                    Refused::Closed => ControlError::Closed,
                    Refused::TooLong(_) => ControlError::TooLong,
                    // As a prompt it fails with this reason.
                    Refused::Because(_) => ControlError::NotRunning,
                })?;
            let (sender, taken) = oneshot::channel();
            if let Some(turn) = &mut state.turn {
                turn.steers.push_back((frame, sender));
            }
            taken
        };
        // The end of the turn drops the sender.
        taken.await.unwrap_or_else(|_| {
            Err(match self.state().out {
                Some(_) => ControlError::NotRunning,
                None => ControlError::Closed,
            })
        })
    }

    pub(super) fn interrupt(self: &Arc<Self>) -> Result<(), ControlError> {
        let mut state = self.state();
        if state.out.is_none() || state.closing {
            return Err(ControlError::Closed);
        }
        let turn = state.turn.as_mut().ok_or(ControlError::NotRunning)?;
        let frame = turn.frame;
        let again = std::mem::replace(&mut turn.interrupted, true);
        if turn.settled {
            return Ok(());
        }
        if !again {
            self.limit(frame, false);
        }
        stop(&state.calls);
        let sent = self.send(&mut state, json!({"type": "abort"}));
        sent.map(drop).map_err(|_| ControlError::Closed)
    }

    /// Ends the session when the turn does not get on. Nobody else can end the turn of a pi that hangs.
    fn limit(self: &Arc<Self>, frame: u64, settled: bool) {
        let link = self.clone();
        tokio::spawn(async move {
            sleep(TURN_WITHIN).await;
            let mut state = link.state();
            let turn = state.turn.as_ref();
            if turn.is_some_and(|turn| turn.frame == frame && turn.settled == settled) {
                link.end(&mut state, "pi did not end the turn in time");
            }
        });
    }

    /// Asks pi to exit, and every call (including active/queued subagents) to stop.
    pub(super) fn close(&self) {
        let mut state = self.state();
        state.closing = true;
        state.stdin = None;
        stop(&state.calls);
        drop(state);
        self.tools.built_in.stop_calls();
        if let Some(runner) = self.tools.subagent_runner() {
            runner.begin_close();
        }
    }

    /// Forwards one live `Event::Usage` or `Event::RateLimits` emitted by a subagent onto the
    /// parent's event stream.
    pub(super) fn forward_usage(&self, usage: Event) {
        debug_assert!(matches!(usage, Event::Usage { .. } | Event::RateLimits(_)));
        let mut state = self.state();
        if let Some(turn) = state.turn.as_mut() {
            turn.attribution.ambiguous = true;
        }
        self.event(&mut state, usage);
    }

    pub(super) fn subagent_runner(&self) -> Option<&Arc<SubagentRunner>> {
        self.tools.subagent_runner()
    }

    pub(super) fn has_tool_leftovers(&self) -> bool {
        self.tools.built_in.has_leftovers()
    }

    /// Call it after [`Self::close`]. `Ok` proves that nothing runs that a tool had started here.
    pub(super) async fn end_tools(&self, within: Duration) -> Result<(), StillRunning> {
        self.tools.built_in.close(within).await?;
        self.idle().await;
        Ok(())
    }

    pub(super) async fn idle(&self) {
        self.wait(|state| state.calls.is_empty().then_some(()))
            .await;
    }

    pub(super) async fn ended(&self) {
        self.wait(|state| state.out.is_none().then_some(())).await;
    }

    pub(super) fn finish(&self, reason: &str) {
        self.end(&mut self.state(), reason);
    }

    /// Why pi did not do it, or why the session has ended meanwhile.
    pub(super) fn reason(&self, refused: &Refused) -> String {
        match refused {
            Refused::Closed => self.state().reason.clone(),
            Refused::TooLong(_) | Refused::Because(_) => refused.to_string(),
        }
    }

    fn end(&self, state: &mut State, reason: &str) {
        self.end_as(state, reason, FailureClass::Unknown);
    }

    fn end_as(&self, state: &mut State, reason: &str, class: FailureClass) {
        let Some(out) = state.out.take() else { return };
        state.reason = reason.into();
        if state.turn.take().is_some() {
            // Whoever closes a session interrupts its turn.
            out.last.send(Event::TurnEnded(if state.closing {
                TurnEnd::Interrupted
            } else {
                failed(reason.into(), class)
            }));
        }
        self.let_go(state);
    }

    fn let_go(&self, state: &mut State) {
        state.stdin = None;
        state.asked.clear();
        stop(&state.calls);
        self.changed.notify_waiters();
    }

    async fn wait<T>(&self, mut ready: impl FnMut(&mut State) -> Option<T>) -> T {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Some(value) = ready(&mut self.state()) {
                return value;
            }
            changed.await;
        }
    }

    fn event(&self, state: &mut State, event: Event) {
        let Some(out) = &state.out else { return };
        match out.events.try_send(event) {
            Ok(()) => {}
            Err(TrySendError::Full(end @ Event::TurnEnded(_))) => {
                if let Some(out) = state.out.take() {
                    out.last.send(end);
                }
                self.let_go(state);
            }
            Err(TrySendError::Full(_)) => self.end(state, "nobody takes the events"),
            Err(TrySendError::Closed(_)) => self.end(state, "nobody listens"),
        }
    }

    fn turn_ended(&self, state: &mut State, end: TurnEnd) {
        // Leave the normal completion slot free. The reserved permit closes the session.
        if matches!(end, TurnEnd::Completed)
            && state
                .out
                .as_ref()
                .is_some_and(|out| out.events.capacity() > 1)
            && let Some(turn) = state.turn.as_mut()
            && !turn.interrupted
            && let Some(model) = std::mem::take(&mut turn.attribution).confirmed()
        {
            self.event(state, Event::ResponseModel(model));
        }
        state.turn = None;
        self.event(state, Event::TurnEnded(end));
    }

    async fn listen(self: Arc<Self>, mut stdout: BufReader<ChildStdout>) {
        let reason = loop {
            match read(&mut stdout).await {
                Ok(Some(frame)) => self.frame(&frame),
                Ok(None) => break "pi exited".into(),
                Err(error) => break error.to_string(),
            }
        };
        self.end_as(&mut self.state(), &reason, FailureClass::RuntimeExited);
    }

    fn frame(self: &Arc<Self>, frame: &Value) {
        let mut state = self.state();
        let state = &mut *state;
        let text = |name: &str| frame[name].as_str().unwrap_or_default().to_owned();
        let kind = frame["type"].as_str().unwrap_or_default();
        if kind == "response" {
            return self.response(state, frame);
        }
        let Some(turn) = &mut state.turn else { return };
        // These two do not name the turn, but no other can run.
        match kind {
            "external_tool_request" => {
                if !turn.interrupted && !state.closing {
                    let (request, name) = (text("requestId"), text("toolName"));
                    let tool_call_id = frame["toolCallId"]
                        .as_str()
                        .filter(|id| !id.is_empty())
                        .map(ToOwned::to_owned);
                    self.call(state, request, name, tool_call_id, &frame["arguments"]);
                }
                return;
            }
            "external_tool_request_closed" => {
                if let Some(call) = state.calls.get(&text("requestId"))
                    && !call.handed_off
                {
                    call.stop.send_replace(true);
                }
                return;
            }
            _ if turn.id.is_null() || frame["turnId"] != turn.id => return,
            _ => {}
        }
        match kind {
            "message_update" if frame["eventType"] == "text_delta" => {
                let delta = text("delta");
                self.event(state, Event::Text { delta });
            }
            "message_end" if frame["message"]["role"] == "assistant" => {
                turn.attribution.answer(&frame["message"]);
            }
            "request_usage" => {
                turn.attribution.request(frame);
                self.event(state, usage(self.protocol, &frame["usage"]));
                if let Some(limits) = frame
                    .get("rateLimits")
                    .and_then(|value| serde_json::from_value::<RateLimits>(value.clone()).ok())
                    .filter(|limits| !limits.is_empty())
                {
                    self.event(state, Event::RateLimits(Box::new(limits)));
                }
            }
            // pi names no steer here, but it has put it into the conversation.
            "message_end" if frame["message"]["role"] == "user" => {
                if !std::mem::replace(&mut turn.prompted, true) {
                    return;
                }
                if let Some((_, taken)) = turn.steers.pop_front() {
                    // The caller may have gone away.
                    let _ = taken.send(Ok(()));
                }
            }
            "tool_execution_start" => {
                let (call, name) = (text("toolCallId"), text("toolName"));
                let input = Some(ToolText::Whole(frame["args"].to_string()));
                self.event(state, Event::ToolStarted { call, name, input });
            }
            "tool_execution_end" => {
                let (call, name, failed) = (
                    text("toolCallId"),
                    text("toolName"),
                    frame["isError"] == true,
                );
                let host_search = (name == "web_search" && self.tools.has_host_search())
                    .then(|| {
                        turn.web_searches_by_call
                            .remove(&call)
                            .or_else(|| turn.web_searches.pop_front())
                    })
                    .flatten();
                let ended = Event::ToolEnded {
                    call,
                    failed,
                    output: output(&name, &frame["result"], failed, host_search),
                };
                self.event(state, ended);
            }
            "agent_settled" => {
                let end = match frame["outcome"].as_str() {
                    Some("completed") => TurnEnd::Completed,
                    Some("aborted") => TurnEnd::Interrupted,
                    // An interrupt that meets a running tool is a failure for pi.
                    _ if turn.interrupted => TurnEnd::Interrupted,
                    _ => {
                        let reason = frame["error"].as_str().unwrap_or("no reason");
                        let message = if frame["failure"]["kind"].as_str()
                            == Some("request_digest_mismatch")
                            && !reason.contains("request_digest_mismatch")
                        {
                            format!("request_digest_mismatch: {reason}")
                        } else {
                            reason.into()
                        };
                        failed(message, class(&frame["failure"]))
                    }
                };
                stop(&state.calls);
                let resolved = frame["pendingOperations"] == json!([]);
                if resolved && state.calls.is_empty() {
                    return self.turn_ended(state, end);
                }
                turn.settled = true;
                turn.steers.clear();
                self.limit(turn.frame, true);
                let link = self.clone();
                tokio::spawn(async move {
                    // The next prompt must not meet a command of this one.
                    link.idle().await;
                    let ready = if resolved {
                        Ok(())
                    } else {
                        link.prepare().await
                    };
                    match ready {
                        Ok(()) => link.turn_ended(&mut link.state(), end),
                        // Nothing happens when that is why.
                        Err(refused) => link.finish(&refused.to_string()),
                    }
                });
            }
            _ => {}
        }
    }

    fn response(&self, state: &mut State, frame: &Value) {
        let Some(id) = frame["id"].as_u64() else {
            // Whoever waits for the answer would wait for ever.
            if frame["success"] != true {
                let reason = frame["error"].as_str().unwrap_or("no reason");
                let reason = format!("pi refused a request without saying which: {reason}");
                self.end(state, &reason);
            }
            return;
        };
        let answer = if frame["success"] == true {
            Ok(frame["data"].clone())
        } else {
            Err(frame["error"].as_str().unwrap_or("no reason").to_owned())
        };
        if let Some(asked) = state.asked.remove(&id) {
            // The caller may have gone away.
            let _ = asked.send(answer.map_err(Refused::Because));
        } else if let Some(turn) = state.turn.as_mut().filter(|turn| turn.frame == id) {
            match answer {
                Ok(mut data) => turn.id = data["turnId"].take(),
                Err(reason) => self.turn_ended(state, failed(reason, FailureClass::Unknown)),
            }
        } else if let Some(turn) = &mut state.turn {
            match answer {
                Ok(data)
                    if data["accepted"] == true
                        && !turn.interrupted
                        && !turn.settled
                        && turn.steers.iter().any(|(frame, _)| *frame == id) =>
                {
                    self.tools.built_in.hand_off_bash();
                }
                Err(_) => turn.steers.retain(|(frame, _)| *frame != id),
                Ok(_) => {}
            }
        }
    }

    fn call(
        self: &Arc<Self>,
        state: &mut State,
        request: String,
        name: String,
        tool_call_id: Option<String>,
        arguments: &Value,
    ) {
        // Even a child that never publishes usage may contribute to the answer.
        if name == super::subagent::SUBAGENT_TOOL
            && let Some(turn) = &mut state.turn
        {
            turn.attribution.ambiguous = true;
        }
        let (stop, stopped) = watch::channel(false);
        state.calls.insert(
            request.clone(),
            ToolCallState {
                stop,
                handed_off: false,
            },
        );
        // Count a steer accepted after the request but before approval. It must not bypass the
        // gate, and cannot be applied while Pi waits for the result of the approved command.
        let epoch = self.tools.built_in.bash_handoff_epoch(&name);
        let (link, arguments) = (self.clone(), arguments.clone());
        tokio::spawn(async move {
            link.run(&request, name, tool_call_id, arguments, stopped, epoch)
                .await;
            link.state().calls.remove(&request);
            link.changed.notify_waiters();
        });
    }

    /// The only way to a tool, whoever it belongs to.
    async fn run(
        &self,
        request: &str,
        name: String,
        tool_call_id: Option<String>,
        arguments: Value,
        stopped: watch::Receiver<bool>,
        request_epoch: Option<u64>,
    ) {
        let cancelled = || {
            let mut stopped = stopped.clone();
            async move {
                let _ = stopped.wait_for(|stopped| *stopped).await;
            }
        };
        let (handed, handoff) = if let Some(request_epoch) = request_epoch {
            let (response, received) = oneshot::channel();
            (
                Some(BashHandoff {
                    request_epoch,
                    response,
                }),
                Some(received),
            )
        } else {
            (None, None)
        };
        let is_host_search = name == "web_search" && self.tools.has_host_search();
        let invoke = async {
            let arguments = match self.tools.checked_arguments(&name, arguments) {
                Ok(arguments) => arguments,
                Err(error) => {
                    let obs = is_host_search.then(|| {
                        super::tools::host_search_failure_observation(0, "invalid_arguments")
                    });
                    return (Err(error), obs);
                }
            };
            if let Some(gate) = &self.gate {
                let call = ToolCall {
                    name: name.clone(),
                    arguments: arguments.to_string(),
                };
                let verdict = tokio::select! {
                    biased;
                    () = cancelled() => {
                        let obs = is_host_search.then(|| {
                            super::tools::host_search_failure_observation(0, "cancelled")
                        });
                        return (Err("the call was cancelled".into()), obs);
                    }
                    verdict = gate.authorize(&call) => verdict,
                };
                if let Verdict::Deny { reason } = verdict {
                    let obs = is_host_search.then(|| {
                        super::tools::host_search_failure_observation(0, "tool_gate_denied")
                    });
                    return (Err(reason), obs);
                }
            }
            if is_host_search {
                let (res, obs) = self.tools.call_host_search(arguments, cancelled()).await;
                (res, Some(obs))
            } else {
                (
                    self.tools.call(&name, arguments, cancelled(), handed).await,
                    None,
                )
            }
        };
        let mut invoke = std::pin::pin!(invoke);
        let (result, observation) = if let Some(handoff) = handoff {
            tokio::select! {
                biased;
                early = handoff => match early {
                    Ok(early) => {
                        // Keep the original call (including its cancellation and timeout) open.
                        // Tool completion can arrive while the early response is in flight.
                        let announce = self.announce_handoff(request, early);
                        let _ = tokio::join!(announce, &mut invoke);
                        return;
                    }
                    Err(_) => invoke.await,
                },
                result = &mut invoke => result,
            }
        } else {
            invoke.await
        };
        let fifo_obs = if let Some(obs) = observation {
            let redacted = redact_host_search(&self.redactor, obs);
            if let Some(call_id) = tool_call_id {
                if let Some(turn) = &mut self.state().turn {
                    turn.web_searches_by_call.insert(call_id, redacted);
                }
                None
            } else {
                Some(redacted)
            }
        } else {
            None
        };
        // pi waits for no answer to a call that had to stop.
        tokio::select! {
            biased;
            () = cancelled() => {}
            () = self.answer(request, result, fifo_obs) => {}
        }
    }

    async fn announce_handoff(&self, request: &str, early: crate::tools::Answer) {
        {
            let mut state = self.state();
            let Some(call) = state.calls.get_mut(request) else {
                return;
            };
            if *call.stop.borrow() {
                return;
            }
            // Pi closes the RPC request even after successfully accepting the tool result.
            // The corresponding process now remains a worker-owned command for this turn.
            call.handed_off = true;
        }
        let response = self
            .ask(json!({
                "type": "external_tool_response",
                "requestId": request,
                "result": super::tools::result(early),
            }))
            .await;
        if !matches!(response, Ok(data) if data["accepted"] == true)
            && let Some(call) = self.state().calls.get(request)
        {
            call.stop.send_replace(true);
        }
    }

    async fn answer(
        &self,
        request: &str,
        result: Result<Value, String>,
        mut fifo_obs: Option<Value>,
    ) {
        let mut answer = async |field: &str, value: Value| {
            let sent = {
                let mut state = self.state();
                let sent = self.request(
                    &mut state,
                    json!({"type": "external_tool_response", "requestId": request, field: value}),
                );
                // Enqueue FIFO observations under the same mutex as `stdin` framing so concurrent
                // responses stay ordered and cancelled calls never leave stale entries.
                if sent.is_ok()
                    && let Some(obs) = fifo_obs.take()
                    && let Some(turn) = &mut state.turn
                {
                    turn.web_searches.push_back(obs);
                }
                sent
            };
            match sent {
                Ok(reply) => reply.await.unwrap_or(Err(Refused::Closed)),
                Err(refused) => Err(refused),
            }
        };
        let error = match result {
            Ok(result) => match answer("result", result).await {
                Ok(_) | Err(Refused::Closed) => return,
                // The request stays open, for example after content that is neither text nor image.
                Err(refused) => {
                    format!("the tool has run, but its result cannot be shown: {refused}")
                }
            },
            Err(error) => error,
        };
        // pi would not take it with the key, and the model must not see an MCP capability URL.
        let error = self.redactor.text(error);
        let error: String = error.chars().take(ERROR_CHARS).collect();
        let _ = answer("error", error.into()).await;
    }
}

/// Maximum JSON-escaped bytes of `content` kept inside the wire `task.progress` projection of a
/// `todo` tool result so 200 tasks plus display text never spill the 64 KiB progress event budget.
const TODO_PROGRESS_CONTENT_BYTES: usize = 4 * 1024;

fn redact_host_search(redactor: &Redactor, mut obs: Value) -> Value {
    for key in ["error", "degradedReason"] {
        if let Some(text) = obs.get(key).and_then(Value::as_str) {
            obs[key] = Value::String(redactor.text(text.to_owned()));
        }
    }
    if let Some(citations) = obs.get_mut("citations").and_then(Value::as_array_mut) {
        for citation in citations {
            for field in ["url", "title", "snippet", "publishedAt"] {
                if let Some(text) = citation.get(field).and_then(Value::as_str) {
                    citation[field] = Value::String(redactor.text(text.to_owned()));
                }
            }
        }
    }
    obs
}

fn output(
    tool_name: &str,
    result: &Value,
    failed: bool,
    host_search: Option<Value>,
) -> Option<ToolText> {
    if let Some(host_search) = host_search {
        let content = bounded_todo_content(&result["content"]);
        return Some(ToolText::Whole(
            json!({
                "result": {
                    "content": content,
                    "details": {
                        "hostSearch": host_search,
                    },
                }
            })
            .to_string(),
        ));
    }
    // pi-runtime wraps an external tool's raw response in `result.details.externalToolResult`.
    // Project successful `todo` calls onto wire v9's `output.result.details.tasks` contract so
    // Host `todo_progress` folds Pi's step counts without exposing `details` to the model.
    if tool_name == "todo"
        && !failed
        && let Some(raw) = result
            .get("details")
            .and_then(|details| details.get("externalToolResult"))
        && raw.get("isError") != Some(&Value::Bool(true))
        && let Some(details) = raw.get("details")
        && details.get("tasks").is_some_and(Value::is_array)
    {
        let content = bounded_todo_content(&result["content"]);
        return Some(ToolText::Whole(
            json!({
                "result": {
                    "content": content,
                    "details": details,
                }
            })
            .to_string(),
        ));
    }
    let parts = result["content"].as_array()?.iter().map(|part| {
        let kind = part["mimeType"].as_str().or(part["type"].as_str());
        let text = part["text"].as_str().map(ToOwned::to_owned);
        text.unwrap_or_else(|| format!("[{}]", kind.unwrap_or("unknown")))
    });
    Some(ToolText::Whole(parts.collect::<Vec<_>>().join("\n")))
}

fn bounded_todo_content(content: &Value) -> Value {
    if content.to_string().len() <= TODO_PROGRESS_CONTENT_BYTES {
        return content.clone();
    }
    let joined = content
        .as_array()
        .map(|parts| {
            parts
                .iter()
                .filter_map(|part| part["text"].as_str())
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    let escaped_len = |ch: char| match ch {
        '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
        '\0'..='\u{1f}' => 6,
        _ => ch.len_utf8(),
    };
    let budget = TODO_PROGRESS_CONTENT_BYTES.saturating_sub(32);
    let mut used = 0usize;
    let mut end = 0usize;
    for (idx, ch) in joined.char_indices() {
        let need = escaped_len(ch);
        if used + need > budget {
            break;
        }
        used += need;
        end = idx + ch.len_utf8();
    }
    let mut text = String::with_capacity(end + 3);
    text.push_str(&joined[..end]);
    text.push_str("...");
    json!([{"type": "text", "text": text}])
}

/// pi says that a run failed in a field of its own, never in what the model wrote.
fn failed(message: String, class: FailureClass) -> TurnEnd {
    TurnEnd::Failed {
        message,
        evidence: Evidence::Structured,
        class,
    }
}

/// `failure` is what pi says about the cause. The status counts for a cause that pi has no kind for,
/// and means the same as it does to `oar`.
fn class(failure: &Value) -> FailureClass {
    match failure["kind"].as_str().unwrap_or_default() {
        "auth" => FailureClass::Auth,
        "quota" => FailureClass::Quota {
            resets_at: failure["limit"]["resetAt"].as_str().map(Into::into),
            scope: match failure["limit"]["scope"].as_str() {
                Some("account") => Some(QuotaScope::Account),
                _ => None,
            },
        },
        "rate_limit" => FailureClass::RateLimited,
        "model_not_found" => FailureClass::ModelUnavailable,
        "context_overflow" => FailureClass::InputTooLarge,
        "request_digest_mismatch" => FailureClass::InvalidRequest,
        _ => match failure["httpStatus"].as_u64() {
            Some(400) => FailureClass::InvalidRequest,
            Some(402) => FailureClass::Billing,
            Some(503 | 529) => FailureClass::Overloaded,
            Some(500..=599) => FailureClass::Provider,
            // Also a connection that broke, which can be the fault of either side.
            _ => FailureClass::Unknown,
        },
    }
}

fn stop(calls: &BTreeMap<String, ToolCallState>) {
    for call in calls.values() {
        call.stop.send_replace(true);
    }
}

/// Whether a line of JSON has the key in one of its strings.
fn quotes(line: &str, key: &ProviderKey) -> bool {
    let key = json!(key.expose()).to_string();
    let key = key.trim_matches('"');
    !key.is_empty() && line.contains(key)
}

/// The numbers of the vendor, which do not mean the same in every protocol: Anthropic counts the
/// cached input apart, and Google the thoughts.
fn usage(protocol: Option<Protocol>, usage: &Value) -> Event {
    let count = |name: &str| usage[name].as_u64();
    let (read, write) = (count("cacheRead"), count("cacheWrite"));
    let (cached, thought) = match protocol {
        Some(Protocol::AnthropicMessages) => (read.unwrap_or(0) + write.unwrap_or(0), 0),
        Some(Protocol::GoogleGenerativeAi) => (0, count("reasoning").unwrap_or(0)),
        Some(Protocol::OpenAiChat | Protocol::OpenAiResponses) | None => (0, 0),
    };
    Event::Usage {
        input_tokens: count("input").map(|input| input + cached),
        output_tokens: count("output").map(|output| output + thought),
        cache_read_tokens: read,
        cache_write_tokens: write,
    }
}

/// Closes stdin after the last line.
async fn write(mut stdin: ChildStdin, mut lines: mpsc::Receiver<Vec<u8>>) {
    while let Some(line) = lines.recv().await {
        // Whoever reads stdout learns that pi is gone.
        if stdin.write_all(&line).await.is_err() || stdin.flush().await.is_err() {
            break;
        }
    }
}

/// What the real pi does only by chance. The tests with the real program show the rest.
#[cfg(test)]
mod tests {
    use super::super::tools::HostTools;
    use super::*;
    use crate::tools::Tools;
    use byok_platform::process_tree::ProcessTrees;
    use tokio::task::JoinHandle;
    use tokio::time::timeout;

    const KEY: &str = "sk-1";

    struct Pi {
        link: Arc<Link>,
        lines: mpsc::Receiver<Vec<u8>>,
        events: mpsc::Receiver<Event>,
    }

    fn says(text: &str) -> Result<Value, Refused> {
        Ok(json!({"message": text}))
    }

    impl Pi {
        /// Has taken the prompt `a` as turn `t`.
        fn new(places: usize) -> Self {
            let launch = Launch {
                cwd: "/".into(),
                scratch: "/".into(),
                state: "/".into(),
                env: BTreeMap::new(),
                executable: None,
                model: None,
                effort: None,
                instructions: None,
                provider: None,
                subscription: false,
                resume: None,
                provider_key: Some(ProviderKey::new(KEY.into())),
                mcp_servers: vec![byok_runtime::McpServer {
                    name: "host".into(),
                    url: "http://127.0.0.1:9/capability-secret-token-123456".into(),
                }],
                tool_gate: None,
                file_scope: None,
                read_only: false,
                without_asking: false,
                images: true,
                skills: Vec::new(),
                search: None,
                search_keys: byok_runtime::SearchKeys::default(),
                prepared: None,
            };
            let records = tempfile::tempdir().unwrap();
            let trees = Arc::new(ProcessTrees::open(records.path()).unwrap());
            let tools = PiTools::parent(
                false,
                true,
                Tools::open(&launch, trees).unwrap(),
                HostTools::default(),
                None,
            );
            let (link, lines, events) =
                Link::new(places, 200, true, launch.into(), tools, json!([]));
            link.prompt(says("a")).unwrap();
            link.frame(&json!({"type": "response", "id": 1, "success": true,
                "data": {"turnId": "t"}}));
            Self {
                link,
                lines,
                events,
            }
        }

        async fn hears(&mut self) -> Value {
            let line = timeout(Duration::from_secs(60), self.lines.recv()).await;
            serde_json::from_slice(&line.expect("pi hears nothing").unwrap()).unwrap()
        }

        fn told(&mut self) -> Vec<Event> {
            std::iter::from_fn(|| self.events.try_recv().ok()).collect()
        }

        fn writes(&self, text: &str) {
            let frame = json!({"type": "message_update", "eventType": "text_delta",
                "delta": text, "turnId": "t"});
            self.link.frame(&frame);
        }
    }

    fn settled(turn: &str, outcome: &str) -> Value {
        json!({"type": "agent_settled", "turnId": turn, "outcome": outcome,
            "error": "no", "pendingOperations": []})
    }

    fn failed(message: &str) -> TurnEnd {
        TurnEnd::Failed {
            message: message.into(),
            evidence: Evidence::Structured,
            class: FailureClass::Unknown,
        }
    }

    #[test]
    fn the_cause_of_a_failure_has_one_class() {
        let cases = [
            (
                json!({"kind": "quota", "httpStatus": 429}),
                FailureClass::Quota {
                    resets_at: None,
                    scope: None,
                },
            ),
            (
                json!({"kind": "quota", "httpStatus": 429, "limit": {"scope": "account",
                    "window": "weekly", "resetAt": "2027-01-04T00:00:00Z"}}),
                FailureClass::Quota {
                    resets_at: Some("2027-01-04T00:00:00Z".into()),
                    scope: Some(QuotaScope::Account),
                },
            ),
            (
                json!({"kind": "rate_limit", "httpStatus": 429}),
                FailureClass::RateLimited,
            ),
            (
                json!({"kind": "model_not_found", "httpStatus": 404}),
                FailureClass::ModelUnavailable,
            ),
            (
                json!({"kind": "context_overflow", "httpStatus": 400}),
                FailureClass::InputTooLarge,
            ),
            (
                json!({"kind": "other", "httpStatus": 400}),
                FailureClass::InvalidRequest,
            ),
            (
                json!({"kind": "other", "httpStatus": 402}),
                FailureClass::Billing,
            ),
            (
                json!({"kind": "other", "httpStatus": 529}),
                FailureClass::Overloaded,
            ),
            (json!({"kind": "connection"}), FailureClass::Unknown),
            (json!({"kind": "a new one"}), FailureClass::Unknown),
        ];
        for (failure, expected) in cases {
            assert_eq!(class(&failure), expected, "{failure}");
        }
    }

    #[test]
    fn only_the_turn_of_the_prompt_ends_it() {
        let mut pi = Pi::new(4);
        pi.link.frame(&settled("another", "completed"));
        assert_eq!(pi.told(), []);
        pi.link.frame(&settled("t", "failed"));
        assert_eq!(pi.told(), [Event::TurnEnded(failed("no"))]);
        pi.link.frame(&settled("t", "completed"));
        assert_eq!(pi.told(), []);
    }

    #[test]
    fn only_a_complete_single_model_turn_gets_a_response_identity() {
        for (responses, outcome, expected) in [
            (vec![Some("a"), Some("a")], "completed", Some("a")),
            (vec![Some("a"), Some("b")], "completed", None),
            (vec![None, Some("a")], "completed", None),
            (vec![Some("a"), Some("")], "completed", None),
            (vec![Some("a")], "aborted", None),
        ] {
            let mut pi = Pi::new(12);
            for (i, model) in responses.into_iter().enumerate() {
                pi.link.frame(&json!({"type":"request_usage","turnId":"t","attemptId":i.to_string(),"kind":"model","usage":{}}));
                pi.link.frame(&json!({"type":"message_end","turnId":"t","message":{"role":"assistant","model":"requested","responseModel":model}}));
            }
            pi.link.frame(&settled("t", outcome));
            let events = pi.told();
            let ids: Vec<_> = events
                .iter()
                .filter_map(|event| {
                    if let Event::ResponseModel(id) = event {
                        Some(id.as_str())
                    } else {
                        None
                    }
                })
                .collect();
            assert_eq!(ids, expected.into_iter().collect::<Vec<_>>());
        }
    }

    #[test]
    fn ambiguous_requests_and_child_usage_never_identify_the_parent() {
        for child in [false, true] {
            let mut pi = Pi::new(12);
            if child {
                pi.link.forward_usage(usage(None, &json!({})));
            } else {
                pi.link.frame(&json!({"type":"request_usage","turnId":"t","attemptId":"retry","kind":"model","usage":{}}));
            }
            pi.link.frame(&json!({"type":"request_usage","turnId":"t","attemptId":"ok","kind":"model","usage":{}}));
            pi.link.frame(&json!({"type":"message_end","turnId":"t","message":{"role":"assistant","responseModel":"a"}}));
            pi.link.frame(&settled("t", "completed"));
            assert!(
                pi.told()
                    .iter()
                    .all(|event| !matches!(event, Event::ResponseModel(_)))
            );
        }
    }

    #[test]
    fn a_prompt_that_pi_does_not_take_still_ends() {
        let mut pi = Pi::new(4);
        pi.link.frame(&settled("t", "completed"));
        pi.told();
        pi.link.prompt(says("b")).unwrap();
        let refused = json!({"type": "response", "id": 2, "success": false, "error": "no"});
        pi.link.frame(&refused);
        assert_eq!(pi.told(), [Event::TurnEnded(failed("no"))]);
        for (text, reason) in [
            ("a".repeat(200), "it is longer than 200 bytes"),
            (format!("use {KEY}"), "it contains the key"),
        ] {
            pi.link.prompt(says(&text)).unwrap();
            assert_eq!(pi.told(), [Event::TurnEnded(failed(reason))]);
            assert_eq!(pi.link.interrupt(), Err(ControlError::NotRunning));
        }
    }

    #[tokio::test]
    async fn images_get_smaller_until_all_fit_into_a_frame() {
        let mut pi = Pi::new(4);
        pi.link.frame(&settled("t", "completed"));
        pi.told();
        let link = Arc::get_mut(&mut pi.link).unwrap();
        link.frame_bytes = 60_000;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("a.png");
        let mut seed = 1_u32;
        let noise = image::RgbImage::from_fn(200, 200, |_, _| {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            image::Rgb([(seed >> 24) as u8, (seed >> 16) as u8, (seed >> 8) as u8])
        });
        noise.save(&path).unwrap();
        assert!(fs::metadata(&path).unwrap().len() > 60_000);
        let input = UserInput {
            text: "look".into(),
            images: vec![path.clone(), path.clone()],
        };
        let content = pi.link.content(input.clone()).await.unwrap();
        let types = content["content"].as_array().unwrap().iter();
        let types: Vec<_> = types.map(|part| part["type"].clone()).collect();
        assert_eq!(types, ["text", "image", "image"]);
        pi.link.prompt(Ok(content)).unwrap();
        assert_eq!(pi.told(), []);
        pi.link.frame(&settled("t", "completed"));

        fs::write(&path, "no image").unwrap();
        assert!(matches!(
            pi.link.content(input).await,
            Err(Refused::Because(_))
        ));
    }

    #[tokio::test]
    async fn a_steer_is_answered_when_pi_has_put_it_into_the_conversation() {
        let mut pi = Pi::new(4);
        let long = pi.link.steer(says(&"a".repeat(200)).unwrap()).await;
        assert_eq!(long, Err(ControlError::TooLong));
        pi.hears().await;
        let mut steers = Vec::new();
        let mut frames = Vec::new();
        for text in ["b", "c", "d"] {
            let link = pi.link.clone();
            steers.push(tokio::spawn(async move {
                link.steer(says(text).unwrap()).await
            }));
            frames.push(pi.hears().await["id"].clone());
        }
        let user = json!({"type": "message_end", "turnId": "t", "message": {"role": "user"}});
        // The prompt itself, and then the first steer.
        pi.link.frame(&user);
        let taken = json!({"type": "response", "id": frames[0], "success": true, "data": {}});
        pi.link.frame(&taken);
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(!steers.iter().any(JoinHandle::is_finished));
        pi.link.frame(&user);
        let late = json!({"type": "response", "id": frames[1], "success": false, "error": "no"});
        pi.link.frame(&late);
        let mut answers = Vec::new();
        for (at, steer) in steers.into_iter().enumerate() {
            if at == 2 {
                pi.link.frame(&settled("t", "completed"));
            }
            answers.push(timeout(Duration::from_secs(60), steer).await.unwrap());
        }
        let answers: Vec<_> = answers.into_iter().map(Result::unwrap).collect();
        let lost = Err(ControlError::NotRunning);
        assert_eq!(answers, [Ok(()), lost.clone(), lost]);
    }

    /// The time flies here whenever everybody waits.
    #[tokio::test(start_paused = true)]
    async fn a_pi_that_hangs_cannot_hold_the_turn() {
        for settles in [false, true] {
            let mut pi = Pi::new(4);
            if settles {
                let mut settled = settled("t", "aborted");
                settled["pendingOperations"] = json!([{}]);
                pi.link.frame(&settled);
            } else {
                pi.link.interrupt().unwrap();
            }
            sleep(TURN_WITHIN / 2).await;
            assert_eq!(pi.told(), []);
            let end = timeout(TURN_WITHIN, pi.events.recv()).await.unwrap();
            let hung = failed("pi did not end the turn in time");
            assert_eq!(end, Some(Event::TurnEnded(hung)));
            assert_eq!(pi.link.prompt(says("b")), Err(ControlError::Closed));
        }
        // An interrupt has no power over the next turn.
        let mut pi = Pi::new(4);
        pi.link.interrupt().unwrap();
        pi.link.frame(&settled("t", "aborted"));
        pi.link.prompt(says("b")).unwrap();
        sleep(TURN_WITHIN * 2).await;
        assert_eq!(pi.told(), [Event::TurnEnded(TurnEnd::Interrupted)]);
    }

    #[test]
    fn a_refusal_that_names_no_request_ends_the_session() {
        let mut pi = Pi::new(4);
        pi.link
            .frame(&json!({"type": "response", "success": false, "error": "no"}));
        let reason = "pi refused a request without saying which: no";
        assert_eq!(pi.told(), [Event::TurnEnded(failed(reason))]);
        assert_eq!(pi.link.prompt(says("b")), Err(ControlError::Closed));
    }

    #[tokio::test]
    async fn a_result_that_pi_does_not_take_becomes_an_error() {
        let mut pi = Pi::new(4);
        pi.hears().await;
        for long in [false, true] {
            let link = pi.link.clone();
            let result = json!("a".repeat(if long { 200 } else { 1 }));
            let answer = tokio::spawn(async move { link.answer("r", Ok(result), None).await });
            if !long {
                let id = &pi.hears().await["id"];
                let refused = json!({"type": "response", "id": id, "success": false,
                    "error": "no"});
                pi.link.frame(&refused);
            }
            let error = pi.hears().await;
            assert!(error["error"].as_str().unwrap().contains("has run"));
            let taken = json!({"type": "response", "id": error["id"], "success": true});
            pi.link.frame(&taken);
            answer.await.unwrap();
        }
        let link = pi.link.clone();
        let leak = Err(format!(
            "failed with {KEY} at /capability-secret-token-123456"
        ));
        let answer = tokio::spawn(async move { link.answer("r", leak, None).await });
        let error = pi.hears().await;
        let text = error["error"].as_str().unwrap();
        assert!(!text.contains(KEY), "{text}");
        assert!(!text.contains("capability-secret-token-123456"), "{text}");
        let taken = json!({"type": "response", "id": error["id"], "success": true});
        pi.link.frame(&taken);
        answer.await.unwrap();
    }

    #[test]
    fn usage_counts_the_same_things_for_every_vendor() {
        let numbers = json!({"input": 10, "output": 5, "cacheRead": 90, "cacheWrite": null,
            "reasoning": 2});
        for (protocol, input, output) in [
            (Protocol::AnthropicMessages, 100, 5),
            (Protocol::OpenAiResponses, 10, 5),
            (Protocol::GoogleGenerativeAi, 10, 7),
        ] {
            let expected = Event::Usage {
                input_tokens: Some(input),
                output_tokens: Some(output),
                cache_read_tokens: Some(90),
                cache_write_tokens: None,
            };
            assert_eq!(usage(Some(protocol), &numbers), expected);
        }
    }

    #[test]
    fn optional_identity_never_displaces_the_completion_or_closes_a_reusable_session() {
        for places in [1, 2] {
            let mut pi = Pi::new(places);
            pi.link.frame(&json!({"type":"request_usage","turnId":"t","attemptId":"ok","kind":"model","usage":{}}));
            pi.link.frame(&json!({"type":"message_end","turnId":"t","message":{"role":"assistant","responseModel":"a"}}));
            pi.link.frame(&settled("t", "completed"));
            assert_eq!(
                pi.told().last(),
                Some(&Event::TurnEnded(TurnEnd::Completed))
            );
            assert_eq!(pi.events.is_closed(), places == 1);
        }
    }

    #[test]
    fn events_that_nobody_takes_end_the_session() {
        for ends in [false, true] {
            let mut pi = Pi::new(2);
            pi.writes("1");
            pi.writes("2");
            let end = if ends {
                pi.link.frame(&settled("t", "completed"));
                TurnEnd::Completed
            } else {
                pi.writes("3");
                failed("nobody takes the events")
            };
            assert_eq!(pi.told().last(), Some(&Event::TurnEnded(end)));
            assert!(pi.events.is_closed());
            assert_eq!(pi.link.prompt(says("b")), Err(ControlError::Closed));
        }
    }

    #[test]
    fn todo_tool_execution_end_projects_details_for_wire_progress_and_skips_errors_and_other_tools()
    {
        use byok_wire::v9::common::ToolCallId;
        use byok_wire::v9::event::{AgentEvent, TodoProgress, ToolValue, todo_progress};
        use byok_wire::v9::json::Json;

        let pi = Pi::new(16);
        let todo_result = json!({
            "content": [{"type": "text", "text": "Updated #3 (in_progress → completed)"}],
            "details": {
                "externalToolResult": {
                    "content": [{"type": "text", "text": "Updated #3 (in_progress → completed)"}],
                    "isError": false,
                    "details": {
                        "action": "update",
                        "nextId": 6,
                        "tasks": [
                            {"id": 1, "subject": "a", "status": "completed"},
                            {"id": 2, "subject": "b", "status": "completed"},
                            {"id": 3, "subject": "c", "status": "completed"},
                            {"id": 4, "subject": "d", "status": "in_progress"},
                            {"id": 5, "subject": "e", "status": "pending"}
                        ]
                    }
                }
            }
        });
        let Some(ToolText::Whole(projected)) = output("todo", &todo_result, false, None) else {
            panic!("expected projected json output");
        };
        let events = [
            AgentEvent::ToolUse {
                agent_path: None,
                tool: "todo".into(),
                mcp: None,
                input: Some(
                    ToolValue::new(Json::parse(r#"{"action":"update"}"#).unwrap()).unwrap(),
                ),
                tool_call_id: Some(ToolCallId::new("call-1").unwrap()),
                spill: None,
            },
            AgentEvent::ToolResult {
                agent_path: None,
                tool: "todo".into(),
                mcp: None,
                output: Some(ToolValue::new(Json::parse(&projected).unwrap()).unwrap()),
                tool_call_id: Some(ToolCallId::new("call-1").unwrap()),
                is_error: Some(false),
                spill: None,
            },
        ];
        assert_eq!(
            todo_progress(&events),
            Some(TodoProgress { done: 3, total: 5 })
        );

        // Failed todo call stays plain text (never projects details).
        assert_eq!(
            output("todo", &todo_result, true, None),
            Some(ToolText::Whole(
                "Updated #3 (in_progress → completed)".into()
            ))
        );
        // Non-todo tools (e.g. MCP servers) never have custom `details` projected onto output.
        assert_eq!(
            output("mcp__host__ask", &todo_result, false, None),
            Some(ToolText::Whole(
                "Updated #3 (in_progress → completed)".into()
            ))
        );
        // Raw externalToolResult marked isError=true or missing tasks[] stays plain text.
        let mut raw_error = todo_result.clone();
        raw_error["details"]["externalToolResult"]["isError"] = json!(true);
        assert_eq!(
            output("todo", &raw_error, false, None),
            Some(ToolText::Whole(
                "Updated #3 (in_progress → completed)".into()
            ))
        );
        let mut missing_tasks = todo_result.clone();
        missing_tasks["details"]["externalToolResult"]["details"] = json!({"action": "list"});
        assert_eq!(
            output("todo", &missing_tasks, false, None),
            Some(ToolText::Whole(
                "Updated #3 (in_progress → completed)".into()
            ))
        );
        // Oversized content is bounded in the wire projection while preserving `details.tasks`.
        let mut big_content = todo_result;
        big_content["content"] = json!([{"type": "text", "text": "\"".repeat(20_000)}]);
        let Some(ToolText::Whole(bounded)) = output("todo", &big_content, false, None) else {
            panic!("expected projected json output");
        };
        assert!(
            bounded.len() < TODO_PROGRESS_CONTENT_BYTES + 1024,
            "projected output too large: {}",
            bounded.len()
        );
        let parsed: Value = serde_json::from_str(&bounded).unwrap();
        assert_eq!(
            parsed["result"]["details"]["tasks"]
                .as_array()
                .unwrap()
                .len(),
            5
        );
        drop(pi);
    }
}
