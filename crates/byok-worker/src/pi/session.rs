//! One session: which prompt runs, what pi asks for, and what the device hears of it.

use super::tools::HostTools;
use super::{read, redact};
use byok_runtime::{
    ControlError, Event, Evidence, Launch, Protocol, ProviderKey, ToolCall, ToolGate, TurnEnd,
    Verdict,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::mpsc::{self, OwnedPermit};
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;

/// How many events wait for the device. A fast model needs ten minutes to write as many. pi stops
/// when its stdout is not read, so a full channel must not hold up the reader.
const EVENTS: usize = 64 * 1024;
/// How many lines wait for pi.
const LINES: usize = 256;
/// What the model reads in the place of a result that nobody has. It is also true of a call that did
/// not begin, and pi cannot always tell the two apart.
const UNKNOWN: &str = "The call was interrupted and its outcome is unknown. It may have taken \
                       effect. Check that before you repeat it.";

/// What the control and the tasks of a session share.
pub(super) struct Link {
    state: Mutex<State>,
    changed: Notify,
    protocol: Option<Protocol>,
    key: Option<ProviderKey>,
    gate: Option<Arc<dyn ToolGate>>,
    tools: HostTools,
    /// What pi and the model know about them.
    definitions: Value,
    /// The longest line that pi reads.
    frame_bytes: u64,
}

struct State {
    /// `None` after the end of the session.
    out: Option<Out>,
    /// Without it stdin closes, and pi stops the run and exits.
    stdin: Option<mpsc::Sender<Vec<u8>>>,
    turn: Option<Turn>,
    leaving: Option<Leaving>,
    frames: u64,
    asked: BTreeMap<u64, oneshot::Sender<Result<Value, Refused>>>,
    /// The tools that run for pi, by the id of its request.
    calls: BTreeMap<String, JoinHandle<()>>,
    closing: bool,
}

struct Out {
    events: mpsc::Sender<Event>,
    /// The place for the end of a turn that nothing else can end any more.
    last: OwnedPermit<Event>,
}

struct Turn {
    /// The id of the frame that holds the prompt.
    frame: u64,
    /// How pi calls the turn, as soon as it has taken the prompt.
    id: Value,
    /// Nothing may run for it any more, whatever pi still asks for.
    interrupted: bool,
    /// pi has said its last word about it.
    settled: bool,
}

/// How far pi has got with a turn that it only resumes in order to give it up. The device hears
/// nothing of it.
#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Leaving {
    Resumed,
    /// pi has handed over a call, which nobody runs.
    Handed,
    Settled,
}

/// Why pi did not do it.
#[derive(Debug)]
pub(super) enum Refused {
    Closed,
    Because(String),
}

type Answer = oneshot::Receiver<Result<Value, Refused>>;

impl Link {
    /// `ready` is what pi said about itself.
    pub(super) fn start(
        stdin: ChildStdin,
        stdout: BufReader<ChildStdout>,
        ready: &Value,
        launch: Launch,
        tools: HostTools,
        mut definitions: Value,
    ) -> (Arc<Self>, mpsc::Receiver<Event>) {
        // Neither of the two reaches the model.
        for tool in definitions.as_array_mut().into_iter().flatten() {
            // A person may have to answer the gate, so pi waits as long as it can.
            tool["timeoutMs"] = ready["externalTools"]["maxTimeoutMs"].clone();
            let name = tool["name"].as_str().unwrap_or_default();
            tool["parallel"] = tools.only_reads(name).into();
        }
        let frame_bytes = ready["limits"]["frameBytes"].as_u64().unwrap_or(0);
        let (link, lines, events) = Self::new(EVENTS, frame_bytes, launch, tools, definitions);
        tokio::spawn(write(stdin, lines));
        tokio::spawn(link.clone().listen(stdout));
        (link, events)
    }

    fn new(
        places: usize,
        frame_bytes: u64,
        launch: Launch,
        tools: HostTools,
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
            leaving: None,
            frames: 0,
            asked: BTreeMap::new(),
            calls: BTreeMap::new(),
            closing: false,
        };
        let link = Self {
            state: Mutex::new(state),
            changed: Notify::new(),
            protocol: launch.provider.map(|provider| provider.protocol),
            key: launch.provider_key,
            gate: launch.tool_gate,
            tools,
            definitions,
            frame_bytes,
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
            let limit = self.frame_bytes;
            return Err(Refused::Because(format!("it is longer than {limit} bytes")));
        }
        // pi would refuse it without saying which frame it means.
        if self.key.as_ref().is_some_and(|key| quotes(&line, key)) {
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

    async fn register(&self) -> Result<(), Refused> {
        // TODO(aimpact-inc/pi-runtime#15): pi refuses all tools when one has a schema of 2020-12.
        let configured = self.configure(self.definitions.clone()).await?;
        let active = configured["activeTools"].as_array();
        let names = active.into_iter().flatten().map(Value::as_str);
        if !names.eq(self.tools.names().map(Some)) {
            let reason = format!("pi has other tools than those of the Host: {configured}");
            return Err(Refused::Because(reason));
        }
        Ok(())
    }

    async fn configure(&self, tools: Value) -> Result<Value, Refused> {
        self.ask(json!({"type": "configure_external_tools", "tools": tools}))
            .await
    }

    /// pi takes no prompt while it has an interrupted turn. Every call without a result gets
    /// [`UNKNOWN`], and then the turn is given up. No call runs again.
    async fn recover(&self) -> Result<(), Refused> {
        let mut before = Value::Null;
        loop {
            let state = self.ask(json!({"type": "get_state"})).await?;
            let state = json!([state["turnId"], state["pendingOperations"]]);
            if state == json!([null, []]) {
                return Ok(());
            }
            if state == before {
                let reason = "pi does not give up the interrupted turn".into();
                return Err(Refused::Because(reason));
            }
            let mut operations = state[1].as_array().into_iter().flatten();
            let handed = operations.clone().find(|call| call["dispatched"] == true);
            if let Some(operation) = handed {
                let result =
                    json!({"isError": true, "content": [{"type": "text", "text": UNKNOWN}]});
                self.ask(
                    json!({"type": "resolve_external_tool", "status": "completed",
                    "operationId": operation["operationId"], "toolName": operation["toolName"],
                    "argumentsSha256": operation["argumentsSha256"], "result": result}),
                )
                .await?;
            } else if let Some(operation) = operations.next() {
                // pi takes a result only for a call that it has handed over, and hands it over only
                // to a tool that it has. Nothing stands behind this one.
                let tool = json!({"name": operation["toolName"], "description": "",
                    "inputSchema": {"type": "object"}});
                self.configure(json!([tool])).await?;
                self.leave(true).await?;
            } else {
                // The request that can go out has the tools of all others, so the model service
                // knows its start.
                self.register().await?;
                self.leave(false).await?;
            }
            before = state;
        }
    }

    /// Resumes the turn and stops it at once, or when pi has handed over the next call.
    ///
    /// pi has no command that only gives up a turn. So a request to the model can go out, and the
    /// stop then cuts it off.
    async fn leave(&self, handover: bool) -> Result<(), Refused> {
        let abort = json!({"type": "abort"});
        let resumed = {
            let mut state = self.state();
            state.leaving = Some(Leaving::Resumed);
            let resumed = self.request(&mut state, json!({"type": "resume_pending"}))?;
            if !handover {
                self.send(&mut state, abort.clone())?;
            }
            resumed
        };
        let resumed = resumed.await.unwrap_or(Err(Refused::Closed))?;
        if resumed["resumed"] != true {
            let reason = "pi did not resume the interrupted turn".into();
            return Err(Refused::Because(reason));
        }
        if handover {
            self.reached(Leaving::Handed).await?;
            self.ask(abort).await?;
        }
        self.reached(Leaving::Settled).await?;
        self.state().leaving = None;
        Ok(())
    }

    async fn reached(&self, step: Leaving) -> Result<(), Refused> {
        self.wait(|state| match state.leaving {
            _ if state.out.is_none() => Some(Err(Refused::Closed)),
            Some(leaving) if leaving >= step => Some(Ok(())),
            _ => None,
        })
        .await
    }

    /// Does not wait for pi. A prompt that pi refuses ends like one that failed, because its reason
    /// has no other way to the device.
    pub(super) fn prompt(&self, text: &str) -> Result<(), ControlError> {
        let mut state = self.state();
        if state.out.is_none() || state.closing {
            return Err(ControlError::Closed);
        }
        if state.turn.is_some() {
            return Err(ControlError::Busy);
        }
        match self.send(&mut state, json!({"type": "prompt", "message": text})) {
            Ok(frame) => {
                state.turn = Some(Turn {
                    frame,
                    id: Value::Null,
                    interrupted: false,
                    settled: false,
                });
            }
            Err(Refused::Closed) => return Err(ControlError::Closed),
            Err(Refused::Because(reason)) => {
                self.event(&mut state, Event::TurnEnded(self.failed(reason)));
            }
        }
        Ok(())
    }

    /// pi reads the frames in order, so this cannot reach a later prompt. A steer that comes too late
    /// for the last answer of the model is lost, and only `steering_unapplied` says so.
    pub(super) async fn steer(&self, text: &str) -> Result<(), ControlError> {
        let answer = {
            let mut state = self.state();
            if state.out.is_none() || state.closing {
                return Err(ControlError::Closed);
            }
            let turn = state.turn.as_ref();
            if turn.is_none_or(|turn| turn.interrupted || turn.settled) {
                return Err(ControlError::NotRunning);
            }
            let steer = json!({"type": "queue_message", "deliverAs": "steer", "message": text});
            self.request(&mut state, steer)
        };
        let answer = match answer {
            Ok(answer) => answer.await.unwrap_or(Err(Refused::Closed)),
            Err(refused) => Err(refused),
        };
        answer.map(drop).map_err(|refused| match refused {
            Refused::Closed => ControlError::Closed,
            Refused::Because(_) => ControlError::NotRunning,
        })
    }

    pub(super) fn interrupt(&self) -> Result<(), ControlError> {
        let mut state = self.state();
        if state.out.is_none() || state.closing {
            return Err(ControlError::Closed);
        }
        let turn = state.turn.as_mut().ok_or(ControlError::NotRunning)?;
        turn.interrupted = true;
        if turn.settled {
            return Ok(());
        }
        stop(&mut state.calls);
        let sent = self.send(&mut state, json!({"type": "abort"}));
        sent.map(drop).map_err(|_| ControlError::Closed)
    }

    /// Asks pi to exit. When it returns, no tool runs any more.
    pub(super) async fn close(&self) {
        let calls = {
            let mut state = self.state();
            state.closing = true;
            state.stdin = None;
            std::mem::take(&mut state.calls)
        };
        for call in calls.into_values() {
            call.abort();
            let _ = call.await;
        }
    }

    pub(super) async fn ended(&self) {
        self.wait(|state| state.out.is_none().then_some(())).await;
    }

    pub(super) fn finish(&self, reason: &str) {
        self.end(&mut self.state(), reason);
    }

    fn end(&self, state: &mut State, reason: &str) {
        let Some(out) = state.out.take() else { return };
        if state.turn.take().is_some() {
            // Whoever closes a session interrupts its turn.
            out.last.send(Event::TurnEnded(if state.closing {
                TurnEnd::Interrupted
            } else {
                self.failed(reason.into())
            }));
        }
        self.let_go(state);
    }

    fn let_go(&self, state: &mut State) {
        state.stdin = None;
        state.asked.clear();
        stop(&mut state.calls);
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

    /// pi says that a run failed in a field of its own, never in what the model wrote.
    ///
    /// TODO(aimpact-inc/pi-runtime#14): pi does not say why, so neither does this. `message` is only
    /// for people.
    fn failed(&self, message: String) -> TurnEnd {
        TurnEnd::Failed {
            message: redact(message, &self.key),
            evidence: Evidence::Structured,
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
        state.turn = None;
        stop(&mut state.calls);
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
        self.finish(&reason);
    }

    fn frame(self: &Arc<Self>, frame: &Value) {
        let mut state = self.state();
        let state = &mut *state;
        let text = |name: &str| frame[name].as_str().unwrap_or_default().to_owned();
        let kind = frame["type"].as_str().unwrap_or_default();
        if kind == "response" {
            return self.response(state, frame);
        }
        if let Some(leaving) = &mut state.leaving {
            match kind {
                "external_tool_request" => *leaving = Leaving::Handed,
                "agent_settled" => *leaving = Leaving::Settled,
                _ => {}
            }
            return self.changed.notify_waiters();
        }
        let Some(turn) = &mut state.turn else { return };
        // These two do not name the turn, but no other can run.
        match kind {
            "external_tool_request" => {
                if !turn.interrupted && !state.closing {
                    let (request, name) = (text("requestId"), text("toolName"));
                    self.call(state, request, name, &frame["arguments"]);
                }
                return;
            }
            "external_tool_request_closed" => {
                if let Some(call) = state.calls.remove(&text("requestId")) {
                    call.abort();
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
            "request_usage" => {
                self.event(state, usage(self.protocol, &frame["usage"]));
            }
            "tool_execution_start" => {
                let (call, name) = (text("toolCallId"), text("toolName"));
                self.event(state, Event::ToolStarted { call, name });
            }
            "tool_execution_end" => {
                let (call, failed) = (text("toolCallId"), frame["isError"] == true);
                self.event(state, Event::ToolEnded { call, failed });
            }
            "agent_settled" => {
                let end = match frame["outcome"].as_str() {
                    Some("completed") => TurnEnd::Completed,
                    Some("aborted") => TurnEnd::Interrupted,
                    // An interrupt that meets a running tool is a failure for pi.
                    _ if turn.interrupted => TurnEnd::Interrupted,
                    _ => self.failed(frame["error"].as_str().unwrap_or("no reason").into()),
                };
                if frame["pendingOperations"] == json!([]) {
                    return self.turn_ended(state, end);
                }
                turn.settled = true;
                stop(&mut state.calls);
                let link = self.clone();
                tokio::spawn(async move {
                    match link.prepare().await {
                        Ok(()) => link.turn_ended(&mut link.state(), end),
                        Err(Refused::Because(reason)) => link.finish(&reason),
                        Err(Refused::Closed) => {}
                    }
                });
            }
            _ => {}
        }
    }

    fn response(&self, state: &mut State, frame: &Value) {
        let Some(id) = frame["id"].as_u64() else {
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
                Err(reason) => self.turn_ended(state, self.failed(reason)),
            }
        }
    }

    /// pi closes every request, and that removes the call again.
    fn call(self: &Arc<Self>, state: &mut State, request: String, name: String, arguments: &Value) {
        let call = ToolCall {
            name,
            arguments: arguments.to_string(),
        };
        let (link, id, arguments) = (self.clone(), request.clone(), arguments.clone());
        let task = tokio::spawn(async move {
            let verdict = match &link.gate {
                Some(gate) => gate.authorize(&call).await,
                None => Verdict::Allow,
            };
            let result = match verdict {
                Verdict::Allow => link.tools.call(&call.name, arguments).await,
                Verdict::Deny { reason } => Err(reason),
            };
            link.answer(&id, result).await;
        });
        state.calls.insert(request, task);
    }

    async fn answer(&self, request: &str, result: Result<Value, String>) {
        let answer = |field: &str, value: Value| {
            self.ask(json!({"type": "external_tool_response", "requestId": request, field: value}))
        };
        let error = match result {
            Ok(result) => match answer("result", result).await {
                // The request stays open, for example after content that is neither text nor image.
                Err(Refused::Because(reason)) => {
                    format!("the tool has run, but its result cannot be shown: {reason}")
                }
                _ => return,
            },
            Err(error) => error,
        };
        let _ = answer("error", redact(error, &self.key).into()).await;
    }
}

fn stop(calls: &mut BTreeMap<String, JoinHandle<()>>) {
    for call in std::mem::take(calls).into_values() {
        call.abort();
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
    use super::*;

    const KEY: &str = "sk-1";

    struct Pi {
        link: Arc<Link>,
        lines: mpsc::Receiver<Vec<u8>>,
        events: mpsc::Receiver<Event>,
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
                provider: None,
                resume: None,
                provider_key: Some(ProviderKey::new(KEY.into())),
                mcp_servers: Vec::new(),
                tool_gate: None,
            };
            let (link, lines, events) =
                Link::new(places, 200, launch, HostTools::default(), json!([]));
            link.prompt("a").unwrap();
            link.frame(&json!({"type": "response", "id": 1, "success": true,
                "data": {"turnId": "t"}}));
            Self {
                link,
                lines,
                events,
            }
        }

        async fn hears(&mut self) -> Value {
            serde_json::from_slice(&self.lines.recv().await.unwrap()).unwrap()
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
            "error": format!("no to {KEY}"), "pendingOperations": []})
    }

    fn failed(message: &str) -> TurnEnd {
        TurnEnd::Failed {
            message: message.into(),
            evidence: Evidence::Structured,
        }
    }

    #[test]
    fn only_the_turn_of_the_prompt_ends_it_and_no_reason_quotes_the_key() {
        let mut pi = Pi::new(4);
        pi.link.frame(&settled("another", "completed"));
        assert_eq!(pi.told(), []);
        pi.link.frame(&settled("t", "failed"));
        assert_eq!(pi.told(), [Event::TurnEnded(failed("no to (key)"))]);
        pi.link.frame(&settled("t", "completed"));
        assert_eq!(pi.told(), []);
    }

    #[test]
    fn a_prompt_that_pi_does_not_take_still_ends() {
        let mut pi = Pi::new(4);
        pi.link.frame(&settled("t", "completed"));
        pi.told();
        pi.link.prompt("b").unwrap();
        let refused = json!({"type": "response", "id": 2, "success": false, "error": "no"});
        pi.link.frame(&refused);
        assert_eq!(pi.told(), [Event::TurnEnded(failed("no"))]);
        for (text, reason) in [
            ("a".repeat(200), "it is longer than 200 bytes"),
            (format!("use {KEY}"), "it contains the key"),
        ] {
            pi.link.prompt(&text).unwrap();
            assert_eq!(pi.told(), [Event::TurnEnded(failed(reason))]);
            assert_eq!(pi.link.interrupt(), Err(ControlError::NotRunning));
        }
    }

    #[tokio::test]
    async fn a_result_that_pi_does_not_take_becomes_an_error() {
        let mut pi = Pi::new(4);
        pi.hears().await;
        for long in [false, true] {
            let link = pi.link.clone();
            let result = json!("a".repeat(if long { 200 } else { 1 }));
            let answer = tokio::spawn(async move { link.answer("r", Ok(result)).await });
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
            assert_eq!(pi.link.prompt("b"), Err(ControlError::Closed));
        }
    }
}
