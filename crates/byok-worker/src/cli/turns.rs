//! Which input a turn answers, and what the device hears of it.

use byok_runtime::{ControlError, Event, Evidence, FailureClass, ToolText, TurnEnd};
use oar::{
    EventBody, RawEvent, Record, ResponseBody, TokenTotals, ToolOutputPart, ToolResult, TurnOutcome,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use tokio::sync::Notify;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::mpsc::{self, OwnedPermit};
use tokio::time::{Instant, timeout_at};

/// The turn that belongs to the last prompt.
///
/// An agent can answer an accepted steer in a turn of its own, and it can run turns that nobody
/// asked for. So a prompt ends when no input is left, and only a turn that took one of the inputs
/// counts.
#[derive(Debug)]
pub(super) struct Turns {
    state: Mutex<State>,
    changed: Notify,
    /// The agent says which inputs a turn took. Another agent puts every input into the turn that
    /// runs, and runs no turn on its own.
    names_inputs: bool,
    /// Wire v9 counts the input of this agent without its cache. `oar` puts the cache into the input of
    /// every agent.
    counts_cache_apart: bool,
}

/// Counts the prompts, and the turns that the agent has used for them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Running {
    pub(super) prompt: u64,
    turn: u64,
}

#[derive(Debug)]
struct State {
    /// `None` after the end of the session.
    out: Option<Out>,
    /// Accepted by the agent, or on their way to it, and in no turn that has ended. `true` when the
    /// agent has begun to work on the input.
    inputs: BTreeMap<String, bool>,
    now: Running,
    /// How the last turn ended while inputs were left.
    end: Option<TurnEnd>,
    used: TokenTotals,
    /// The names of the calls whose input is not known yet.
    calls: BTreeMap<String, String>,
    /// The tool that the agent did not get, which can be the end of its turn.
    refused: Option<String>,
    /// The user has stopped the turn.
    stopped: bool,
    closing: bool,
}

impl State {
    fn is_active(&self) -> bool {
        self.inputs.values().any(|started| *started)
    }

    /// The agent can still answer a steer after an interrupt, and the prompt stays interrupted.
    fn note(&mut self, end: TurnEnd) {
        if self.end != Some(TurnEnd::Interrupted) {
            self.end = Some(end);
        }
    }
}

#[derive(Debug)]
struct Out {
    events: mpsc::Sender<Event>,
    /// The place for the end of a turn that nothing else can end any more.
    last: OwnedPermit<Event>,
}

impl Turns {
    /// `oar` reads on whether or not anybody takes the events, and it must, because the answer to
    /// an interrupt comes behind them. A full channel therefore ends the session.
    pub(super) fn new(
        names_inputs: bool,
        counts_cache_apart: bool,
        places: usize,
    ) -> (Self, mpsc::Receiver<Event>) {
        let (events, received) = mpsc::channel(places + 1);
        let Ok(last) = events.clone().try_reserve_owned() else {
            unreachable!("the channel is new")
        };
        let state = State {
            out: Some(Out { events, last }),
            inputs: BTreeMap::new(),
            now: Running::default(),
            end: None,
            used: TokenTotals::default(),
            calls: BTreeMap::new(),
            refused: None,
            stopped: false,
            closing: false,
        };
        let turns = Self {
            state: Mutex::new(state),
            changed: Notify::new(),
            names_inputs,
            counts_cache_apart,
        };
        (turns, received)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Called before the agent gets the prompt, because its end can overtake the answer.
    pub(super) fn begin(&self, input: &str) -> Result<(), ControlError> {
        let mut state = self.state();
        if state.out.is_none() || state.closing {
            return Err(ControlError::Closed);
        }
        if !state.inputs.is_empty() {
            return Err(ControlError::Busy);
        }
        state.inputs.insert(input.into(), false);
        state.now.prompt += 1;
        state.refused = None;
        state.stopped = false;
        Ok(())
    }

    /// Nobody has allowed the agent to use the tool.
    pub(super) fn refuse(&self, tool: &str) {
        self.state().refused = Some(tool.into());
    }

    pub(super) fn stop(&self) {
        self.state().stopped = true;
    }

    /// The agent works on the input, unless that has already ended.
    pub(super) fn start(&self, input: &str) {
        if let Some(started) = self.state().inputs.get_mut(input) {
            *started = true;
            self.changed.notify_waiters();
        }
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

    /// Waits until the agent works on `prompt`, or on any prompt. `steer` then belongs to it. `None`
    /// when the agent has not begun in time.
    pub(super) async fn active(
        &self,
        prompt: Option<u64>,
        until: Instant,
        steer: Option<&str>,
    ) -> Result<Option<Running>, ControlError> {
        let begun = self.wait(|state| {
            if state.out.is_none() || state.closing {
                return Some(Err(ControlError::Closed));
            }
            let is_other = prompt.is_some_and(|prompt| prompt != state.now.prompt);
            if state.inputs.is_empty() || is_other {
                return Some(Err(ControlError::NotRunning));
            }
            state.is_active().then(|| {
                let steer = steer.map(|input| (input.to_owned(), false));
                state.inputs.extend(steer);
                Ok(state.now)
            })
        });
        let begun = timeout_at(until, begun).await;
        begun.map_or(Ok(None), |running| running.map(Some))
    }

    pub(super) async fn ended(&self, turn: Running) {
        let ended = |state: &mut State| state.out.is_none() || state.now != turn;
        self.wait(|state| ended(state).then_some(())).await;
    }

    /// The agent will not work on the input. `false` when the input has already ended.
    pub(super) fn drop_input(&self, input: &str, end: Option<TurnEnd>) -> bool {
        self.take_out(&mut self.state(), input, end)
    }

    fn take_out(&self, state: &mut State, input: &str, end: Option<TurnEnd>) -> bool {
        let taken = state.inputs.remove(input).is_some();
        if taken {
            if let Some(end) = end {
                state.note(end);
            }
            self.settle(state);
        }
        taken
    }

    pub(super) fn close(&self) {
        self.state().closing = true;
        self.changed.notify_waiters();
    }

    /// Ends the session.
    pub(super) fn finish(&self, reason: &str) {
        self.break_off(&mut self.state(), reason, FailureClass::Unknown);
    }

    fn break_off(&self, state: &mut State, reason: &str, class: FailureClass) {
        let Some(out) = state.out.take() else { return };
        if !std::mem::take(&mut state.inputs).is_empty() {
            let is_interrupted = state.end == Some(TurnEnd::Interrupted);
            out.last
                .send(Event::TurnEnded(if state.closing || is_interrupted {
                    TurnEnd::Interrupted
                } else {
                    failed(reason.into(), class)
                }));
        }
        self.changed.notify_waiters();
    }

    /// Ends a session that this process cannot follow any more.
    fn lose(&self, state: &mut State, reason: &str) {
        self.break_off(state, reason, FailureClass::Unknown);
    }

    fn send(&self, state: &mut State, event: Event) {
        let sent = match &state.out {
            Some(out) => out.events.try_send(event),
            None => return,
        };
        match sent {
            Ok(()) => {}
            Err(TrySendError::Full(end @ Event::TurnEnded(_))) => {
                if let Some(out) = state.out.take() {
                    out.last.send(end);
                }
            }
            Err(TrySendError::Full(_)) => self.lose(state, "nobody takes the events"),
            Err(TrySendError::Closed(_)) => self.lose(state, "nobody listens"),
        }
    }

    /// Claude Code names a call before the model has written its input.
    fn start_call(&self, state: &mut State, call: &str, input: Option<String>) {
        if let Some(name) = state.calls.remove(call) {
            let (call, input) = (call.into(), input.map(ToolText::Whole));
            self.send(state, Event::ToolStarted { call, name, input });
        }
    }

    /// Ends the turn when no input is left.
    fn settle(&self, state: &mut State) {
        if !state.inputs.is_empty() {
            return;
        }
        // These never ran.
        state.calls.clear();
        state.now.turn += 1;
        if let Some(end) = state.end.take() {
            self.send(state, Event::TurnEnded(end));
        }
        self.changed.notify_waiters();
    }

    /// Called for every record of the session with the id `root`, in order.
    pub(super) fn record(&self, root: &str, record: &RawEvent) {
        // A child of the agent has a turn and tools of its own.
        if !record.is_root(root) {
            return;
        }
        let mut state = self.state();
        match &record.record {
            // The reason can quote the stderr of the agent, and so its secrets.
            Record::Response {
                body: ResponseBody::Exited { code, .. },
                ..
            } => {
                let code = code.map_or("without a code".into(), |code| format!("with code {code}"));
                let reason = format!("the agent exited {code}");
                self.break_off(&mut state, &reason, FailureClass::RuntimeExited);
            }
            Record::Frame { body } => {
                if body.ty == "command_lifecycle" {
                    self.lifecycle(&mut state, &body.native);
                } else if body.ty == "turn/plan/updated" && state.is_active() {
                    self.plan_updated(&mut state, record.envelope.seq, &body.native);
                }
                // `oar` leaves the result of such a call open.
                let declined = body.native["item"]["status"] == "declined";
                for event in &body.events {
                    self.event(&mut state, event, declined);
                }
            }
            _ => {}
        }
    }

    /// Projects Codex `turn/plan/updated` notifications into `update_plan` tool_use/tool_result
    /// pairs with normalized snake_case step statuses so Host `todo_progress` folds them directly.
    fn plan_updated(&self, state: &mut State, seq: i64, native: &Value) {
        let Some(input) = project_turn_plan(native) else {
            return;
        };
        let call = format!("codex:update_plan:{seq}");
        self.send(
            state,
            Event::ToolStarted {
                call: call.clone(),
                name: "update_plan".into(),
                input: Some(ToolText::Whole(input)),
            },
        );
        self.send(
            state,
            Event::ToolEnded {
                call,
                failed: false,
                output: Some(ToolText::Whole(r#"{"status":"completed"}"#.into())),
            },
        );
    }

    /// Claude Code tells what becomes of each input. `oar` passes that on for a prompt, but not for
    /// a steer.
    fn lifecycle(&self, state: &mut State, native: &Value) {
        let input = native["command_uuid"].as_str().unwrap_or_default();
        let Some(started) = state.inputs.get_mut(input) else {
            return;
        };
        match native["state"].as_str() {
            Some("started") => {
                *started = true;
                self.changed.notify_waiters();
            }
            Some("cancelled") => {
                let has_failed = matches!(state.end, Some(TurnEnd::Failed { .. }));
                let end = (!has_failed).then_some(TurnEnd::Interrupted);
                self.take_out(state, input, end);
            }
            // Not the end, because the result of the turn can come later.
            Some("queued" | "completed") => {}
            _ => self.lose(state, "the agent reported an unknown state of an input"),
        }
    }

    fn event(&self, state: &mut State, event: &EventBody, declined: bool) {
        match event {
            EventBody::TurnActive { .. } if !self.names_inputs => {
                for started in state.inputs.values_mut() {
                    *started = true;
                }
                self.changed.notify_waiters();
            }
            EventBody::TurnEnded {
                outcome, input_ids, ..
            } => {
                if self.names_inputs {
                    let named = || input_ids.iter().flatten();
                    let mut ours = named()
                        .filter_map(|input| state.inputs.get(input))
                        .peekable();
                    if ours.peek().is_none() {
                        // Nobody asked for this turn, or the agent does not name inputs any more.
                        if state.is_active() {
                            self.lose(state, "a turn ended without the name of its input");
                        }
                        return;
                    }
                    let completed = matches!(outcome, TurnOutcome::Completed { .. });
                    if completed && !ours.all(|started| *started) {
                        self.lose(state, "a turn completed for an input that never started");
                        return;
                    }
                    for input in named() {
                        state.inputs.remove(input);
                    }
                    state.inputs.retain(|_, started| !*started);
                } else if state.inputs.is_empty() {
                    return;
                } else {
                    state.inputs.clear();
                }
                state.now.turn += 1;
                self.changed.notify_waiters();
                let refused = state.refused.take().filter(|_| !state.stopped);
                state.note(match outcome {
                    TurnOutcome::Completed { .. } => TurnEnd::Completed,
                    TurnOutcome::Aborted => refused.map_or(TurnEnd::Interrupted, |tool| {
                        let reason = format!("nobody has allowed the agent to use `{tool}`");
                        failed(reason, FailureClass::Unknown)
                    }),
                    TurnOutcome::Failed {
                        reason,
                        failure,
                        resets_at,
                        ..
                    } => failed(reason.clone(), class(*failure, resets_at.clone())),
                });
                self.settle(state);
            }
            _ if !state.is_active() => {}
            EventBody::TextDelta { text, .. } if !text.is_empty() => {
                let delta = text.clone();
                self.send(state, Event::Text { delta });
            }
            EventBody::ToolCallStarted {
                call_id,
                tool,
                server,
                tool_name,
                input,
            } => {
                let name = match (server, tool_name) {
                    (Some(server), Some(tool)) => format!("mcp__{server}__{tool}"),
                    _ => tool.clone(),
                };
                state.calls.insert(call_id.clone(), name);
                if input.is_some() {
                    self.start_call(state, call_id, input.clone());
                }
            }
            EventBody::ToolCallInput { call_id, input } => {
                self.start_call(state, call_id, Some(input.clone()));
            }
            EventBody::ToolCallEnded {
                call_id,
                content,
                result,
                ..
            } => {
                self.start_call(state, call_id, None);
                let call = call_id.clone();
                let failed = declined || *result == Some(ToolResult::Failed);
                let output = content.as_deref().map(output);
                let ended = Event::ToolEnded {
                    call,
                    failed,
                    output,
                };
                self.send(state, ended);
            }
            EventBody::Usage { usage } => {
                // `oar` counts from the start of the session.
                if let Some(total) = usage.total.or(usage.tokens) {
                    let new = total - state.used;
                    state.used = total;
                    let cache = new.cache_read.unwrap_or(0) + new.cache_write.unwrap_or(0);
                    let apart = if self.counts_cache_apart { cache } else { 0 };
                    let count = |tokens: Option<i64>| tokens?.try_into().ok();
                    let event = Event::Usage {
                        input_tokens: count(Some(new.input - apart)),
                        output_tokens: count(Some(new.output)),
                        cache_read_tokens: count(new.cache_read),
                        cache_write_tokens: count(new.cache_write),
                    };
                    self.send(state, event);
                }
            }
            _ => {}
        }
    }
}

fn project_turn_plan(native: &Value) -> Option<String> {
    let entries = native.get("plan")?.as_array()?;
    let mut plan = Vec::with_capacity(entries.len());
    for entry in entries {
        let row = entry.as_object()?;
        let step = row.get("step")?.as_str()?;
        let status = match row.get("status")?.as_str()? {
            "pending" => "pending",
            "inProgress" | "in_progress" => "in_progress",
            "completed" => "completed",
            _ => return None,
        };
        plan.push(json!({ "step": step, "status": status }));
    }
    let body = match native.get("explanation").and_then(Value::as_str) {
        Some(explanation) => json!({ "explanation": explanation, "plan": plan }),
        None => json!({ "plan": plan }),
    };
    Some(body.to_string())
}

fn output(parts: &[ToolOutputPart]) -> ToolText {
    let parts = parts.iter().map(|part| match part {
        ToolOutputPart::Text { text } => text.clone(),
        ToolOutputPart::Image { media_type, .. } => format!("[{media_type}]"),
        ToolOutputPart::Other { value } => value.to_string(),
    });
    ToolText::Whole(parts.collect::<Vec<_>>().join("\n"))
}

/// `oar` takes a failure from the protocol of the agent, never from what the model wrote.
pub(super) fn failed(message: String, class: FailureClass) -> TurnEnd {
    TurnEnd::Failed {
        message,
        evidence: Evidence::Structured,
        class,
    }
}

fn class(failure: oar::FailureClass, resets_at: Option<String>) -> FailureClass {
    use oar::FailureClass as Oar;
    match failure {
        Oar::Auth => FailureClass::Auth,
        // `oar` does not say what shares the quota.
        Oar::Quota => FailureClass::Quota {
            resets_at,
            scope: None,
        },
        Oar::RateLimited => FailureClass::RateLimited,
        Oar::Billing => FailureClass::Billing,
        Oar::ModelUnavailable => FailureClass::ModelUnavailable,
        Oar::InputTooLarge => FailureClass::InputTooLarge,
        Oar::InvalidRequest => FailureClass::InvalidRequest,
        Oar::Overloaded => FailureClass::Overloaded,
        Oar::Provider => FailureClass::Provider,
        Oar::RuntimeExited => FailureClass::RuntimeExited,
        Oar::LimitReached => FailureClass::LimitReached,
        Oar::OutputSchema => FailureClass::OutputSchema,
        // A Host has no word for a refusal of the model.
        Oar::ModelRefused | Oar::Unknown => FailureClass::Unknown,
    }
}

/// What the real agents do only by chance. The tests with the real programs show the rest.
#[cfg(test)]
mod tests {
    use super::*;
    use oar::{EventBody as E, FrameBody, RecordEnvelope, UsageReport};
    use serde_json::json;

    const ROOT: &str = "root";

    fn frame(turns: &Turns, native: Value, events: Vec<E>) {
        let body = FrameBody::new("frame", native, events);
        let (record, envelope) = (Record::Frame { body }, envelope(&[]));
        turns.record(ROOT, &RawEvent { record, envelope });
    }

    fn envelope(agent_path: &[&str]) -> RecordEnvelope {
        RecordEnvelope {
            session_id: ROOT.into(),
            agent_path: agent_path.iter().map(ToString::to_string).collect(),
            ..RecordEnvelope::default()
        }
    }

    fn becomes(turns: &Turns, input: &str, state: &str) {
        let native = json!({"command_uuid": input, "state": state});
        let body = FrameBody::new("command_lifecycle", native, Vec::new());
        let (record, envelope) = (Record::Frame { body }, envelope(&[]));
        turns.record(ROOT, &RawEvent { record, envelope });
    }

    async fn steer(turns: &Turns, input: &str) {
        let running = turns.active(None, Instant::now(), Some(input)).await;
        assert!(running.unwrap().is_some());
    }

    /// The end that a session gets when it is broken off in the prompt "a".
    fn assert_broken_off(turns: &Turns, events: &mut mpsc::Receiver<Event>, reason: &str) {
        let end = Event::TurnEnded(failed(reason.into(), FailureClass::Unknown));
        assert_eq!(sent(events), [end]);
        assert!(events.is_closed());
        assert_eq!(turns.begin("b"), Err(ControlError::Closed));
    }

    const ACTIVE: E = E::TurnActive { input_id: None };

    fn ended(inputs: &[&str]) -> E {
        ended_as(TurnOutcome::completed(), inputs)
    }

    fn ended_as(outcome: TurnOutcome, inputs: &[&str]) -> E {
        E::TurnEnded {
            outcome,
            input_id: None,
            input_ids: Some(inputs.iter().map(ToString::to_string).collect()),
            fork_anchor: None,
        }
    }

    fn sent(events: &mut mpsc::Receiver<Event>) -> Vec<Event> {
        std::iter::from_fn(|| events.try_recv().ok()).collect()
    }

    fn told(text: &str) -> Event {
        let delta = text.into();
        Event::Text { delta }
    }

    #[test]
    fn only_the_turn_of_an_input_counts() {
        let (turns, mut events) = Turns::new(true, false, 8);
        turns.begin("a").unwrap();
        let of_nobody = vec![ACTIVE, E::text("a task is done"), ended(&[])];
        frame(&turns, Value::Null, of_nobody);
        assert_eq!(sent(&mut events), []);

        becomes(&turns, "a", "started");
        frame(&turns, Value::Null, vec![E::text("yes"), ended(&["a"])]);
        let end = Event::TurnEnded(TurnEnd::Completed);
        assert_eq!(sent(&mut events), [told("yes"), end]);
    }

    /// `oar` tells the sums of the session, with the cache in the input.
    #[test]
    fn only_some_agents_count_the_cache_in_their_input() {
        for (counts_cache_apart, input) in [(false, 107), (true, 7)] {
            let (turns, mut events) = Turns::new(true, counts_cache_apart, 8);
            turns.begin("a").unwrap();
            becomes(&turns, "a", "started");
            for turn in 1..=2 {
                let total = TokenTotals {
                    input: 107 * turn,
                    output: 3 * turn,
                    reasoning: None,
                    cache_read: Some(90 * turn),
                    cache_write: Some(10 * turn),
                };
                let usage = UsageReport {
                    total: Some(total),
                    ..UsageReport::default()
                };
                frame(&turns, Value::Null, vec![E::Usage { usage }]);
                let used = Event::Usage {
                    input_tokens: Some(input),
                    output_tokens: Some(3),
                    cache_read_tokens: Some(90),
                    cache_write_tokens: Some(10),
                };
                assert_eq!(sent(&mut events), [used]);
            }
        }
    }

    #[test]
    fn a_child_of_the_agent_ends_no_turn() {
        let (turns, mut events) = Turns::new(false, false, 8);
        turns.begin("a").unwrap();
        frame(&turns, Value::Null, vec![ACTIVE]);
        let body = FrameBody::new("frame", Value::Null, vec![E::text("child"), ended(&["a"])]);
        let (record, envelope) = (Record::Frame { body }, envelope(&["call"]));
        turns.record(ROOT, &RawEvent { record, envelope });
        assert_eq!(sent(&mut events), []);
    }

    #[test]
    fn an_input_that_never_got_a_turn_still_ends() {
        let interrupted = Event::TurnEnded(TurnEnd::Interrupted);
        let (turns, mut events) = Turns::new(true, false, 8);
        turns.begin("a").unwrap();
        becomes(&turns, "a", "cancelled");
        assert_eq!(sent(&mut events), [interrupted]);
        assert!(!turns.drop_input("a", None), "the prompt was accepted");
        turns.begin("b").unwrap();
    }

    /// A refusal can also be that of an agent below this one, whose turn goes on.
    #[test]
    fn a_refusal_explains_an_abort_unless_the_user_has_stopped_the_turn() {
        for stops in [false, true] {
            let (turns, mut events) = Turns::new(false, false, 4);
            turns.begin("a").unwrap();
            turns.start("a");
            turns.refuse("shell");
            if stops {
                turns.stop();
            }
            frame(
                &turns,
                json!({}),
                vec![ended_as(TurnOutcome::Aborted, &["a"])],
            );
            let end = match stops {
                true => TurnEnd::Interrupted,
                false => failed(
                    "nobody has allowed the agent to use `shell`".into(),
                    FailureClass::Unknown,
                ),
            };
            assert_eq!(sent(&mut events), [Event::TurnEnded(end)]);
        }
    }

    #[tokio::test]
    async fn a_refused_steer_gives_back_the_end_of_the_turn() {
        let (turns, mut events) = Turns::new(true, false, 8);
        turns.begin("a").unwrap();
        becomes(&turns, "a", "started");
        steer(&turns, "b").await;
        frame(&turns, Value::Null, vec![ended(&["a"])]);
        assert_eq!(turns.begin("c"), Err(ControlError::Busy));
        assert_eq!(sent(&mut events), []);
        turns.drop_input("b", None);
        let end = Event::TurnEnded(TurnEnd::Completed);
        assert_eq!(sent(&mut events), [end]);
    }

    #[tokio::test]
    async fn an_interrupted_prompt_stays_interrupted_when_a_steer_is_answered() {
        let (turns, mut events) = Turns::new(true, false, 8);
        turns.begin("a").unwrap();
        becomes(&turns, "a", "started");
        steer(&turns, "b").await;
        let aborted = ended_as(TurnOutcome::Aborted, &["a"]);
        frame(&turns, Value::Null, vec![aborted]);
        becomes(&turns, "b", "started");
        frame(&turns, Value::Null, vec![ended(&["b"])]);
        let end = Event::TurnEnded(TurnEnd::Interrupted);
        assert_eq!(sent(&mut events), [end]);
    }

    #[tokio::test]
    async fn an_interrupted_prompt_stays_interrupted_when_the_session_breaks_off() {
        let (turns, mut events) = Turns::new(true, false, 8);
        turns.begin("a").unwrap();
        becomes(&turns, "a", "started");
        steer(&turns, "b").await;
        let aborted = ended_as(TurnOutcome::Aborted, &["a"]);
        frame(&turns, Value::Null, vec![aborted]);
        // The agent never begins with the steer.
        turns.finish("the agent could not be interrupted");
        let end = Event::TurnEnded(TurnEnd::Interrupted);
        assert_eq!(sent(&mut events), [end]);
    }

    #[tokio::test]
    async fn a_prompt_with_a_cancelled_steer_is_interrupted() {
        let (turns, mut events) = Turns::new(true, false, 8);
        turns.begin("a").unwrap();
        becomes(&turns, "a", "started");
        steer(&turns, "b").await;
        frame(&turns, Value::Null, vec![ended(&["a"])]);
        becomes(&turns, "b", "cancelled");
        let end = Event::TurnEnded(TurnEnd::Interrupted);
        assert_eq!(sent(&mut events), [end]);
    }

    #[test]
    fn a_turn_without_the_name_of_its_input_ends_the_session() {
        let (turns, mut events) = Turns::new(true, false, 8);
        turns.begin("a").unwrap();
        becomes(&turns, "a", "started");
        let nameless = E::TurnEnded {
            outcome: TurnOutcome::completed(),
            input_id: None,
            input_ids: None,
            fork_anchor: None,
        };
        frame(&turns, Value::Null, vec![nameless]);
        let reason = "a turn ended without the name of its input";
        assert_broken_off(&turns, &mut events, reason);
    }

    #[test]
    fn an_answer_to_an_input_that_never_started_ends_the_session() {
        let (turns, mut events) = Turns::new(true, false, 8);
        turns.begin("a").unwrap();
        frame(&turns, Value::Null, vec![E::text("lost"), ended(&["a"])]);
        let reason = "a turn completed for an input that never started";
        assert_broken_off(&turns, &mut events, reason);
    }

    #[test]
    fn an_unknown_state_of_an_input_ends_the_session() {
        let (turns, mut events) = Turns::new(true, false, 8);
        turns.begin("a").unwrap();
        becomes(&turns, "of nobody", "paused");
        becomes(&turns, "a", "paused");
        let reason = "the agent reported an unknown state of an input";
        assert_broken_off(&turns, &mut events, reason);
    }

    #[tokio::test]
    async fn the_wait_for_a_turn_has_a_limit() {
        let (turns, _events) = Turns::new(true, false, 8);
        turns.begin("a").unwrap();
        becomes(&turns, "a", "completed");
        let running = turns.active(None, Instant::now(), None).await;
        assert_eq!(running, Ok(None));
    }

    #[test]
    fn a_declined_call_has_failed() {
        let (turns, mut events) = Turns::new(false, false, 8);
        turns.begin("a").unwrap();
        let native = json!({"item": {"status": "declined"}});
        frame(&turns, native, vec![ACTIVE, E::tool_end("1", None, None)]);
        let ended = Event::ToolEnded {
            call: "1".into(),
            failed: true,
            output: None,
        };
        assert_eq!(sent(&mut events), [ended]);
    }

    #[test]
    fn a_call_starts_with_its_input() {
        let (turns, mut events) = Turns::new(false, false, 8);
        turns.begin("a").unwrap();
        let named = |call: &str| E::tool_start(call, "Bash", None);
        frame(&turns, Value::Null, vec![ACTIVE, named("1"), named("2")]);
        assert_eq!(sent(&mut events), []);
        let (call_id, input) = ("1".into(), "{}".into());
        let known = E::ToolCallInput { call_id, input };
        let output = vec![ToolOutputPart::Text { text: "hi".into() }];
        let ended = E::tool_end("2", Some(output), Some(ToolResult::Ok));
        frame(&turns, Value::Null, vec![known, ended]);
        let whole = |text: &str| Some(ToolText::Whole(text.into()));
        let started = |call: &str, input| Event::ToolStarted {
            call: call.into(),
            name: "Bash".into(),
            input,
        };
        let ended = Event::ToolEnded {
            call: "2".into(),
            failed: false,
            output: whole("hi"),
        };
        let expected = [started("1", whole("{}")), started("2", None), ended];
        assert_eq!(sent(&mut events), expected);
    }

    #[test]
    fn codex_turn_plan_updated_projects_to_update_plan_and_claude_todo_write_passes_through() {
        let (turns, mut events) = Turns::new(false, false, 16);
        turns.begin("a").unwrap();
        frame(&turns, Value::Null, vec![ACTIVE]);
        assert_eq!(sent(&mut events), []);

        // Root Codex turn/plan/updated with camelCase inProgress normalizes to snake_case in_progress.
        let plan_native = json!({
            "explanation": "Making progress",
            "plan": [
                { "step": "Read files", "status": "completed" },
                { "step": "Patch code", "status": "completed" },
                { "step": "Add tests", "status": "completed" },
                { "step": "Run CI", "status": "inProgress" },
                { "step": "Merge PR", "status": "pending" }
            ]
        });
        let body = FrameBody::new("turn/plan/updated", plan_native, Vec::new());
        let mut env = envelope(&[]);
        env.seq = 42;
        turns.record(
            ROOT,
            &RawEvent {
                record: Record::Frame { body },
                envelope: env,
            },
        );
        // Subagent plan update must be ignored.
        let child_body = FrameBody::new(
            "turn/plan/updated",
            json!({ "plan": [{ "step": "Child", "status": "pending" }] }),
            Vec::new(),
        );
        let mut child_env = envelope(&["sub-1"]);
        child_env.seq = 43;
        turns.record(
            ROOT,
            &RawEvent {
                record: Record::Frame { body: child_body },
                envelope: child_env,
            },
        );
        // Malformed plan status must fail closed (ignored).
        let bad_body = FrameBody::new(
            "turn/plan/updated",
            json!({ "plan": [{ "step": "Bad", "status": "bogus" }] }),
            Vec::new(),
        );
        let mut bad_env = envelope(&[]);
        bad_env.seq = 44;
        turns.record(
            ROOT,
            &RawEvent {
                record: Record::Frame { body: bad_body },
                envelope: bad_env,
            },
        );

        let emitted = sent(&mut events);
        assert_eq!(emitted.len(), 2);
        let Event::ToolStarted { call, name, input } = &emitted[0] else {
            panic!("expected ToolStarted, got {:?}", emitted[0]);
        };
        assert_eq!(call, "codex:update_plan:42");
        assert_eq!(name, "update_plan");
        let Some(ToolText::Whole(input_text)) = input else {
            panic!("expected Whole input, got {input:?}");
        };
        let parsed: Value = serde_json::from_str(input_text).unwrap();
        assert_eq!(parsed["explanation"], "Making progress");
        assert_eq!(parsed["plan"][3]["status"], "in_progress");
        assert_eq!(
            emitted[1],
            Event::ToolEnded {
                call: "codex:update_plan:42".into(),
                failed: false,
                output: Some(ToolText::Whole(r#"{"status":"completed"}"#.into())),
            }
        );

        // Claude Code streaming TodoWrite: ToolCallStarted(None) -> ToolCallInput -> ToolCallEnded.
        let todo_input = json!({
            "todos": [
                { "content": "one", "status": "completed" },
                { "content": "two", "status": "completed" },
                { "content": "three", "status": "completed" },
                { "content": "four", "status": "in_progress" },
                { "content": "five", "status": "pending" }
            ]
        })
        .to_string();
        frame(
            &turns,
            Value::Null,
            vec![E::tool_start("toolu_todo", "TodoWrite", None)],
        );
        frame(
            &turns,
            Value::Null,
            vec![
                E::ToolCallInput {
                    call_id: "toolu_todo".into(),
                    input: todo_input.clone(),
                },
                E::tool_end(
                    "toolu_todo",
                    Some(vec![ToolOutputPart::Text { text: "ok".into() }]),
                    Some(ToolResult::Ok),
                ),
            ],
        );
        let claude_emitted = sent(&mut events);
        assert_eq!(
            claude_emitted,
            [
                Event::ToolStarted {
                    call: "toolu_todo".into(),
                    name: "TodoWrite".into(),
                    input: Some(ToolText::Whole(todo_input)),
                },
                Event::ToolEnded {
                    call: "toolu_todo".into(),
                    failed: false,
                    output: Some(ToolText::Whole("ok".into())),
                },
            ]
        );
    }

    #[test]
    fn events_that_nobody_takes_end_the_session() {
        let broken = failed("nobody takes the events".into(), FailureClass::Unknown);
        for (last, end) in [(E::text("3"), broken), (ended(&[]), TurnEnd::Completed)] {
            let (turns, mut events) = Turns::new(false, false, 2);
            turns.begin("a").unwrap();
            let all = vec![ACTIVE, E::text("1"), E::text("2"), last];
            frame(&turns, Value::Null, all);
            let end = Event::TurnEnded(end);
            assert_eq!(sent(&mut events), [told("1"), told("2"), end]);
            assert!(events.is_closed());
            assert_eq!(turns.begin("b"), Err(ControlError::Closed));
        }
    }
}
