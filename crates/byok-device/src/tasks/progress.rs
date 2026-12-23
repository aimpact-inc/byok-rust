//! The live view of the work, as `task.progress`.
//!
//! It never fails a task. What has no room is cut or left out.

use super::protect;
use crate::connection::{Speaker, frame};
use crate::mailbox::Post;
use crate::sealed::{Membership, SealedTask};
use byok_kernel::AttemptId;
use byok_runtime::{Event, ToolText, TurnEnd};
use byok_wire::v9::common::ToolCallId;
use byok_wire::v9::event::{
    AgentEvent, ReceivedEvent, Spill, SpilledBytes, SpilledContentType, SpilledField, ToolValue,
    UnstoredReason,
};
use byok_wire::v9::json::{Json, Object};
use byok_wire::v9::lifecycle::{PlainProgress, Progress};
use byok_wire::v9::offer::OfferTerms;
use byok_wire::v9::{Count, Payload, SafeInteger};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::time::{Instant, sleep};
use uuid::Uuid;

/// The limits of the TypeScript SDK (`progress-batcher.ts:76`, `constants.ts:14`). An offer and the
/// Host can only lower them.
const MOST_EVENTS: usize = 10;
const MOST_BATCH_BYTES: usize = 256 * 1024;
/// The content of a sealed batch and its frame stay inline, because progress goes to no blob.
const MOST_SEALED_BYTES: usize = MOST_BATCH_BYTES - AROUND;
const MOST_EVENT_BYTES: usize = 64 * 1024;
const PAUSE: Duration = Duration::from_millis(250);

/// What a tool event needs beside its value and its names: the fields, and a [`Spill`].
const AROUND: usize = 1024;

/// How long a Host that does not know the type is spared. It can be renewed in the meantime.
const DEAF: Duration = Duration::from_secs(10 * 60);

struct Stream {
    /// The Host knows that the work has started, so progress can follow.
    started: bool,
    seq: i64,
    pause: Duration,
    event_bytes: usize,
    /// The names of the tools that run, by their calls.
    tools: HashMap<String, String>,
    /// With the bytes of each.
    events: Vec<(AgentEvent, usize)>,
    /// A timer will send what is here.
    armed: bool,
    /// `None` in a plain task.
    sealed: Option<Arc<SealedTask>>,
}

/// The streams of the executions between their claims and their reports.
#[derive(Clone)]
pub(super) struct Streams(Arc<Shared>);

struct Shared {
    post: Post,
    speaker: Speaker,
    members: Membership,
    streams: Mutex<HashMap<AttemptId, Stream>>,
    deaf_until: Mutex<Option<Instant>>,
}

impl Streams {
    pub fn new(post: Post, speaker: Speaker, members: Membership) -> Self {
        Self(Arc::new(Shared {
            post,
            speaker,
            members,
            streams: Mutex::default(),
            deaf_until: Mutex::default(),
        }))
    }

    pub fn open(&self, attempt: &AttemptId, terms: &OfferTerms, sealed: Option<SealedTask>) {
        let activity = terms.egress_policy.as_ref().map(|policy| &policy.activity);
        let asked = activity.map(|activity| {
            let pause = activity.max_coalesce_ms.get().unsigned_abs();
            let bytes = usize::try_from(activity.max_event_bytes.get());
            (Duration::from_millis(pause), bytes.unwrap_or(usize::MAX))
        });
        let (pause, bytes) = asked.unwrap_or((PAUSE, MOST_EVENT_BYTES));
        let stream = Stream {
            started: false,
            seq: 0,
            pause: pause.min(PAUSE),
            event_bytes: bytes.min(MOST_EVENT_BYTES),
            tools: HashMap::new(),
            events: Vec::new(),
            armed: false,
            sealed: sealed.map(Arc::new),
        };
        self.lock().insert(attempt.clone(), stream);
    }

    pub fn start(&self, attempt: &AttemptId) {
        if let Some(stream) = self.lock().get_mut(attempt) {
            stream.started = true;
            self.send(attempt, stream);
        }
    }

    /// The sealed task behind an attempt that is claimed and has no report yet.
    pub fn sealed_task(&self, attempt: &AttemptId) -> Option<Arc<SealedTask>> {
        self.lock().get(attempt)?.sealed.clone()
    }

    pub fn flush(&self, attempt: &AttemptId) {
        if let Some(stream) = self.lock().get_mut(attempt) {
            self.send(attempt, stream);
        }
    }

    /// Everything that comes later is left out.
    pub fn close(&self, attempt: &AttemptId) {
        if let Some(mut stream) = self.lock().remove(attempt) {
            self.send(attempt, &mut stream);
        }
    }

    /// The Host does not know the type.
    pub fn refused(&self) {
        let until = Instant::now() + DEAF;
        *self.deaf_until() = Some(until);
    }

    pub fn push(&self, attempt: &AttemptId, event: Event) {
        let mut streams = self.lock();
        let Some(stream) = streams.get_mut(attempt) else {
            return;
        };
        let (_, batch_bytes) = self.limits();
        let room = stream.event_bytes.min(batch_bytes);
        let events = stream.translate(event, room);
        if self
            .deaf_until()
            .is_some_and(|until| Instant::now() < until)
        {
            return;
        }
        for event in events {
            stream.keep(event, room);
        }
        if stream.events.is_empty() {
            return;
        }
        let bytes: usize = stream.events.iter().map(|(_, bytes)| bytes).sum();
        if stream.events.len() >= MOST_EVENTS || bytes >= batch_bytes {
            if stream.started {
                self.send(attempt, stream);
            } else if bytes > MOST_BATCH_BYTES {
                // The start waits for the disk, and the view of it can wait no longer.
                stream.events.clear();
            }
        } else if stream.started && !stream.armed {
            stream.armed = true;
            let (streams, attempt, pause) = (self.clone(), attempt.clone(), stream.pause);
            tokio::spawn(async move {
                sleep(pause).await;
                if let Some(stream) = streams.lock().get_mut(&attempt) {
                    stream.armed = false;
                    streams.send(&attempt, stream);
                }
            });
        }
    }

    /// The most events of a batch, and their most bytes.
    fn limits(&self) -> (usize, usize) {
        let ingress = self.0.speaker.ingress.borrow();
        let Some(ingress) = &*ingress else {
            return (MOST_EVENTS, MOST_BATCH_BYTES);
        };
        let least = |ours: usize, theirs: i64| {
            usize::try_from(theirs).map_or(ours, |theirs| ours.min(theirs))
        };
        (
            least(MOST_EVENTS, ingress.activity_max_events.get()),
            least(MOST_BATCH_BYTES, ingress.activity_max_bytes.get()),
        )
    }

    fn send(&self, attempt: &AttemptId, stream: &mut Stream) {
        if !stream.started {
            return;
        }
        let (most_events, mut most_bytes) = self.limits();
        if stream.sealed.is_some() {
            most_bytes = most_bytes.min(MOST_SEALED_BYTES);
        }
        let mut waiting = std::mem::take(&mut stream.events).into_iter().peekable();
        while waiting.peek().is_some() {
            // The brackets of the list.
            let mut bytes = 2;
            let mut events = Vec::new();
            while let Some((event, size)) = waiting.next_if(|(_, size)| {
                events.is_empty() || (events.len() < most_events && bytes + size <= most_bytes)
            }) {
                bytes += size;
                events.push(ReceivedEvent::Known(Box::new(event)));
            }
            stream.seq += 1;
            let Ok(seq) = SafeInteger::new(stream.seq) else {
                unreachable!("nobody counts so far")
            };
            let progress = Progress::Plain(PlainProgress { seq, events });
            let keys = self.0.members.keyring();
            let Ok(progress) = protect(keys.as_deref(), stream.sealed.as_deref(), progress.into())
            else {
                continue;
            };
            let id = Uuid::new_v4().to_string();
            let task = Some(attempt.as_str().to_owned());
            // An envelope that was just made can be read.
            let _ = self.0.post.send(frame(id, task, &progress));
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<AttemptId, Stream>> {
        let streams = self.0.streams.lock();
        streams.unwrap_or_else(PoisonError::into_inner)
    }

    fn deaf_until(&self) -> MutexGuard<'_, Option<Instant>> {
        let until = self.0.deaf_until.lock();
        until.unwrap_or_else(PoisonError::into_inner)
    }
}

impl Stream {
    /// `room` is for the bytes of one event.
    fn translate(&mut self, event: Event, room: usize) -> Vec<AgentEvent> {
        match event {
            Event::Text { delta } => {
                let room = room.saturating_sub(AROUND).max(room / 2);
                let mut rest = &*delta;
                let mut events = Vec::new();
                while !rest.is_empty() {
                    let part = start_of(rest, room);
                    if part.is_empty() {
                        break;
                    }
                    rest = &rest[part.len()..];
                    events.push(text(part.to_owned()));
                }
                events
            }
            Event::ToolStarted { call, name, input } => {
                self.tools.insert(call.clone(), name.clone());
                let room = room.saturating_sub(AROUND + width(&name) + width(&call));
                let (input, spill) = shown(SpilledField::Input, input, room);
                vec![AgentEvent::ToolUse {
                    agent_path: None,
                    tool: name,
                    mcp: None,
                    input,
                    tool_call_id: ToolCallId::new(call).ok(),
                    spill,
                }]
            }
            Event::ToolEnded {
                call,
                failed,
                output,
            } => {
                let name = self.tools.remove(&call).unwrap_or_default();
                let room = room.saturating_sub(AROUND + width(&name) + width(&call));
                let (output, spill) = shown(SpilledField::Output, output, room);
                vec![AgentEvent::ToolResult {
                    agent_path: None,
                    tool: name,
                    mcp: None,
                    output,
                    tool_call_id: ToolCallId::new(call).ok(),
                    is_error: Some(failed),
                    spill,
                }]
            }
            Event::Usage {
                input_tokens,
                output_tokens,
                cache_read_tokens,
                cache_write_tokens,
            } => vec![AgentEvent::Usage {
                agent_path: None,
                input_tokens: tokens(input_tokens),
                cached_input_tokens: tokens(cache_read_tokens),
                cache_write_input_tokens: tokens(cache_write_tokens),
                output_tokens: tokens(output_tokens),
                reasoning_tokens: None,
                total_tokens: None,
                context_tokens: None,
                context_window: None,
                context_source: None,
                model: None,
            }],
            Event::TurnEnded(TurnEnd::Completed) => vec![AgentEvent::TurnEnd {}],
            // The report says it.
            Event::TurnEnded(TurnEnd::Failed { .. } | TurnEnd::Interrupted) => Vec::new(),
        }
    }

    /// Text goes to the text before it, so the many small pieces of a model make few events.
    fn keep(&mut self, event: AgentEvent, room: usize) {
        if let AgentEvent::Progress { text: more, .. } = &event
            && let Some((AgentEvent::Progress { text, .. }, bytes)) = self.events.last_mut()
            && *bytes + width(more) <= room
        {
            *bytes += width(more);
            text.push_str(more);
            return;
        }
        let bytes = size(&event);
        // Only a name of a tool can be so long here.
        if bytes <= room {
            self.events.push((event, bytes));
        }
    }
}

fn text(text: String) -> AgentEvent {
    AgentEvent::Progress {
        text,
        agent_path: None,
    }
}

fn tokens(tokens: Option<u64>) -> Option<Count> {
    count(tokens?)
}

fn count(number: impl TryInto<i64>) -> Option<Count> {
    Count::new(number.try_into().ok()?).ok()
}

/// The bytes of an event in a list, with a few more that do no harm.
fn size(event: &AgentEvent) -> usize {
    let Ok(seq) = SafeInteger::new(0) else {
        unreachable!("zero is safe")
    };
    let events = vec![ReceivedEvent::Known(Box::new(event.clone()))];
    let progress = Progress::Plain(PlainProgress { seq, events });
    Payload::from(progress).encode().len()
}

/// The value of a tool as the Host may have it. A longer one, or JSON that nests deeper than a
/// reader follows, gives way to its start and its end.
fn shown(
    field: SpilledField,
    text: Option<ToolText>,
    room: usize,
) -> (Option<ToolValue>, Option<Spill>) {
    let Some(text) = text else {
        return (None, None);
    };
    let (head, tail, total, why) = match &text {
        ToolText::Whole(text) => match value(text) {
            Ok(value) if value.json().to_text().len() <= room => return (Some(value), None),
            Ok(_) => (&**text, "", text.len(), "it is too long for an event"),
            Err(TooDeep) => (&**text, "", text.len(), "it nests too deep for an event"),
        },
        ToolText::Cut { head, tail, total } => {
            (&**head, &**tail, *total, "it is too long for an event")
        }
    };
    let start = start_of(head, room / 2);
    let rest = if tail.is_empty() {
        &head[start.len()..]
    } else {
        tail
    };
    let end = end_of(rest, room - room / 2);
    let kept = start.len() + end.len();
    let preview = [("head", start), ("tail", end)];
    let preview = preview.map(|(name, part)| (name.to_owned(), Json::String(part.to_owned())));
    let preview = Json::Object(Object::from_iter(preview));
    let preview = Json::Object(Object::from_iter([("preview".to_owned(), preview)]));
    let spill = || {
        Some(Spill {
            field,
            total_bytes: count(total)?,
            omitted_bytes: count(total.saturating_sub(kept))?,
            content_type: SpilledContentType::Json,
            bytes: SpilledBytes::NotStored(UnstoredReason::new(why).ok()?),
        })
    };
    (ToolValue::new(preview).ok(), spill())
}

struct TooDeep;

/// An object or a list is JSON. Everything else is the text that the agent has.
fn value(text: &str) -> Result<ToolValue, TooDeep> {
    let json = match Json::parse(text) {
        Ok(json @ (Json::Object(_) | Json::Array(_))) => json,
        Err(_) if nests_deep(text) => return Err(TooDeep),
        Ok(Json::Null | Json::Bool(_) | Json::Number(_) | Json::String(_)) | Err(_) => {
            Json::String(text.to_owned())
        }
    };
    ToolValue::new(json).map_err(|_| TooDeep)
}

/// Whether a text that is no JSON for us has its brackets like JSON that only nests too deep.
fn nests_deep(text: &str) -> bool {
    if !text.trim_start().starts_with(['{', '[']) {
        return false;
    }
    let (mut depth, mut deepest, mut quoted, mut escaped) = (0_usize, 0, false, false);
    for byte in text.bytes() {
        match byte {
            _ if escaped => escaped = false,
            b'\\' if quoted => escaped = true,
            b'"' => quoted = !quoted,
            b'{' | b'[' if !quoted => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            b'}' | b']' if !quoted => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    depth == 0 && deepest > 127
}

/// The bytes of a character inside a JSON string.
fn escaped(character: char) -> usize {
    match character {
        '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
        '\0'..='\u{1f}' => 6,
        _ => character.len_utf8(),
    }
}

fn width(text: &str) -> usize {
    text.chars().map(escaped).sum()
}

/// As much as fits into `room` bytes of a JSON string.
fn start_of(text: &str, mut room: usize) -> &str {
    let end = text.char_indices().find(|(_, character)| {
        let fits = escaped(*character) <= room;
        room = room.saturating_sub(escaped(*character));
        !fits
    });
    &text[..end.map_or(text.len(), |(index, _)| index)]
}

fn end_of(text: &str, mut room: usize) -> &str {
    let before = text.char_indices().rev().find(|(_, character)| {
        let fits = escaped(*character) <= room;
        room = room.saturating_sub(escaped(*character));
        !fits
    });
    &text[before.map_or(0, |(index, character)| index + character.len_utf8())..]
}
