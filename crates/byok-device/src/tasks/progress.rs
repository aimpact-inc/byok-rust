//! The live view of the work, as `task.progress`.
//!
//! It never fails a task. What has no room is cut or left out.

use super::offer::Stored;
use super::protect;
use crate::blobs::{BlobError, Upload};
use crate::connection::{Speaker, frame};
use crate::mailbox::Post;
use crate::sealed::{Membership, SealedTask};
use byok_brain::{Event, ToolText, TurnEnd};
use byok_kernel::AttemptId;
use byok_wire::v10::common::{BlobRef, ToolCallId};
use byok_wire::v10::event::{
    AgentEvent, HARNESS_TODO_TOOLS, ReceivedEvent, Spill, SpilledBytes, SpilledContentType,
    SpilledField, ToolValue, UnstoredReason, is_readable_todo_result,
};
use byok_wire::v10::json::{Json, Object};
use byok_wire::v10::lifecycle::{PlainProgress, Progress};
use byok_wire::v10::{Count, Payload, SafeInteger};
use serde_json::value::RawValue;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::task::AbortHandle;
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

/// How much of one stream can wait for its uploads. A content has at most
/// [`MAX_TOOL_TEXT`](byok_brain::MAX_TOOL_TEXT), and a few bytes for escapes.
const MOST_UPLOADS: usize = 8;
const MOST_WAITING_BYTES: usize = 1024 * 1024;
const MOST_REASON_BYTES: usize = 512;

/// What a tool event needs beside its value and its names: the fields, and a [`Spill`].
const AROUND: usize = 1024;

/// How long a Host that does not know the type is spared. It can be renewed in the meantime.
const DEAF: Duration = Duration::from_secs(10 * 60);

/// Ends with the last interest in it.
struct Uploading(AbortHandle);

impl Drop for Uploading {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Waiting {
    id: u64,
    event: AgentEvent,
    bytes: usize,
    /// The event and all after it wait until this has ended, so that their order stays.
    upload: Option<Uploading>,
}

struct Stream {
    /// The Host knows that the work has started, so progress can follow.
    started: bool,
    seq: i64,
    pause: Duration,
    event_bytes: usize,
    /// The names of the tools that run, by their calls.
    tools: HashMap<String, String>,
    events: Vec<Waiting>,
    /// Counts the events.
    last: u64,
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
    uploads: Option<Arc<dyn Upload>>,
    members: Membership,
    streams: Mutex<HashMap<AttemptId, Stream>>,
    deaf_until: Mutex<Option<Instant>>,
}

impl Streams {
    pub fn new(post: Post, speaker: Speaker, uploads: Option<Arc<dyn Upload>>) -> Self {
        Self(Arc::new(Shared {
            post,
            speaker,
            uploads,
            members: Membership::default(),
            streams: Mutex::default(),
            deaf_until: Mutex::default(),
        }))
    }

    /// For streams that nobody else has yet.
    pub fn with_keys(self, members: Membership) -> Self {
        let Some(shared) = Arc::into_inner(self.0) else {
            unreachable!("only a new outbox gets keys")
        };
        Self(Arc::new(Shared { members, ..shared }))
    }

    pub fn open(&self, attempt: &AttemptId, stored: &Stored) {
        let activity = stored
            .offer
            .terms()
            .egress_policy
            .as_ref()
            .map(|policy| &policy.activity);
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
            last: 0,
            armed: false,
            sealed: stored.sealed_task().map(Arc::new),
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

    /// Everything that comes later is left out. A report waits for no upload.
    pub fn close(&self, attempt: &AttemptId) {
        if let Some(mut stream) = self.lock().remove(attempt) {
            stream.give_up();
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
        for (event, content) in events {
            stream.keep(event, room);
            if let Some(content) = content {
                self.upload(attempt, stream, content);
            }
        }
        if stream.events.is_empty() {
            return;
        }
        let bytes: usize = stream.events.iter().map(|event| event.bytes).sum();
        if bytes > MOST_WAITING_BYTES {
            stream.give_up();
        }
        if stream.events.len() >= MOST_EVENTS || bytes >= batch_bytes {
            if stream.started {
                self.send(attempt, stream);
            } else if bytes > MOST_BATCH_BYTES {
                // The start waits for the disk, and the view of it can wait no longer. Keep the
                // latest harness todo call so its step counts still reach the Host.
                stream.clear_keeping_latest_todo();
            }
        } else if stream.started && !stream.armed {
            stream.armed = true;
            // A sleeping timer must not keep the transport and its device-root lock alive.
            let shared = Arc::downgrade(&self.0);
            let (attempt, pause) = (attempt.clone(), stream.pause);
            tokio::spawn(async move {
                sleep(pause).await;
                let Some(streams) = shared.upgrade().map(Streams) else {
                    return;
                };
                if let Some(stream) = streams.lock().get_mut(&attempt) {
                    stream.armed = false;
                    streams.send(&attempt, stream);
                }
            });
        }
    }

    /// Puts the whole value of the last event to the Host.
    fn upload(&self, attempt: &AttemptId, stream: &mut Stream, content: String) {
        let running = stream.events.iter().filter(|event| event.upload.is_some());
        // A sealed task leaves nothing at the Host that the Host can read.
        let has_room = stream.sealed.is_none() && running.count() < MOST_UPLOADS;
        let uploads = self.0.uploads.clone().filter(|_| has_room);
        let last = stream.events.last_mut();
        let Some((uploads, last)) = uploads.zip(last.filter(|last| last.id == stream.last)) else {
            return;
        };
        let (streams, attempt, id) = (self.clone(), attempt.clone(), last.id);
        let upload = tokio::spawn(async move {
            let content = content.into_bytes();
            let stored = uploads.upload(content, SpilledContentType::Json.as_str());
            let stored = stored.await;
            if let Some(stream) = streams.lock().get_mut(&attempt) {
                stream.uploaded(id, stored);
                streams.send(&attempt, stream);
            }
        });
        last.upload = Some(Uploading(upload.abort_handle()));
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
        let ready = stream
            .events
            .iter()
            .position(|event| event.upload.is_some());
        let ready = ready.unwrap_or(stream.events.len());
        let mut waiting = stream.events.drain(..ready).peekable();
        while waiting.peek().is_some() {
            // The brackets of the list.
            let mut bytes = 2;
            let mut events = Vec::new();
            while let Some(event) = waiting.next_if(|event| {
                events.is_empty()
                    || (events.len() < most_events && bytes + event.bytes <= most_bytes)
            }) {
                bytes += event.bytes;
                events.push(ReceivedEvent::Known(Box::new(event.event)));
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
    /// Drops buffered pre-start events on overflow while keeping the latest readable harness todo
    /// call (`todo`, `TodoWrite`, `update_plan`) and any latest still-pending todo call so Host
    /// progress counts are not lost without retaining completed or failed calls as pending.
    fn clear_keeping_latest_todo(&mut self) {
        let mut latest_pair: Option<(Option<usize>, usize)> = None;
        let mut latest_unnamed_use: HashMap<&str, usize> = HashMap::new();
        let mut pending_uses: HashMap<&str, usize> = HashMap::new();
        for (index, item) in self.events.iter().enumerate() {
            match &item.event {
                AgentEvent::ToolUse {
                    tool, tool_call_id, ..
                } if HARNESS_TODO_TOOLS.contains(&tool.as_str()) => {
                    if let Some(id) = tool_call_id {
                        pending_uses.insert(id.as_str(), index);
                    } else {
                        latest_unnamed_use.insert(tool.as_str(), index);
                    }
                }
                AgentEvent::ToolResult {
                    tool, tool_call_id, ..
                } if HARNESS_TODO_TOOLS.contains(&tool.as_str()) => {
                    let matched = tool_call_id
                        .as_ref()
                        .and_then(|id| pending_uses.remove(id.as_str()))
                        .or_else(|| latest_unnamed_use.remove(tool.as_str()));
                    let matched_event = matched.map(|i| &self.events[i].event);
                    if is_readable_todo_result(&item.event, matched_event) {
                        latest_pair = Some((matched, index));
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
        let latest_pending_use = pending_uses
            .values()
            .copied()
            .chain(latest_unnamed_use.values().copied())
            .filter(|&i| {
                matches!(
                    &self.events[i].event,
                    AgentEvent::ToolUse { spill: None, .. }
                )
            })
            .max();
        let mut keep = [None, None, None];
        if let Some((use_idx, res_idx)) = latest_pair {
            keep[0] = use_idx;
            keep[1] = Some(res_idx);
        }
        if let Some(pending_idx) = latest_pending_use
            && keep.iter().all(|kept| *kept != Some(pending_idx))
        {
            keep[2] = Some(pending_idx);
        }
        let mut index = 0usize;
        self.events.retain(|_| {
            let retain = keep.contains(&Some(index));
            index += 1;
            retain
        });
    }

    /// Every upload that still runs ends, and its event says so.
    fn give_up(&mut self) {
        let late = BlobError::Unavailable("it took too long".to_owned());
        let running = |event: &&mut Waiting| event.upload.is_some();
        for event in self.events.iter_mut().filter(running) {
            event.uploaded(Err(late.clone()), usize::MAX);
        }
    }

    fn uploaded(&mut self, id: u64, stored: Result<BlobRef, BlobError>) {
        let room = self.event_bytes;
        // An event that did not wait for it is gone.
        if let Some(event) = self.events.iter_mut().find(|event| event.id == id) {
            event.uploaded(stored, room);
        }
    }

    /// `room` is for the bytes of one event. A value that is shown only in part comes with all of it.
    fn translate(&mut self, event: Event, room: usize) -> Vec<(AgentEvent, Option<String>)> {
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
                    events.push((text(part.to_owned()), None));
                }
                events
            }
            Event::ToolStarted { call, name, input } => {
                self.tools.insert(call.clone(), name.clone());
                let room = room.saturating_sub(AROUND + width(&name) + width(&call));
                let (input, spill, content) = shown(SpilledField::Input, input, room);
                let event = AgentEvent::ToolUse {
                    agent_path: None,
                    tool: name,
                    mcp: None,
                    input,
                    tool_call_id: ToolCallId::new(call).ok(),
                    spill,
                };
                vec![(event, content)]
            }
            Event::ToolEnded {
                call,
                failed,
                output,
            } => {
                let name = self.tools.remove(&call).unwrap_or_default();
                let room = room.saturating_sub(AROUND + width(&name) + width(&call));
                let (output, spill, content) = shown(SpilledField::Output, output, room);
                let event = AgentEvent::ToolResult {
                    agent_path: None,
                    tool: name,
                    mcp: None,
                    output,
                    tool_call_id: ToolCallId::new(call).ok(),
                    is_error: Some(failed),
                    spill,
                };
                vec![(event, content)]
            }
            Event::Usage {
                input_tokens,
                output_tokens,
                cache_read_tokens,
                cache_write_tokens,
            } => {
                let event = AgentEvent::Usage {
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
                };
                vec![(event, None)]
            }
            Event::ResponseModel(_) | Event::RateLimits(_) => Vec::new(),
            Event::TurnEnded(TurnEnd::Completed) => vec![(AgentEvent::TurnEnd {}, None)],
            // The report says it.
            Event::TurnEnded(TurnEnd::Failed { .. } | TurnEnd::Interrupted) => Vec::new(),
        }
    }

    /// Text goes to the text before it, so the many small pieces of a model make few events.
    fn keep(&mut self, event: AgentEvent, room: usize) {
        self.last += 1;
        if let AgentEvent::Progress { text: more, .. } = &event
            && let Some(Waiting { event, bytes, .. }) = self.events.last_mut()
            && let AgentEvent::Progress { text, .. } = event
            && *bytes + width(more) <= room
        {
            *bytes += width(more);
            text.push_str(more);
            return;
        }
        let bytes = size(&event);
        // Only a name of a tool can be so long here.
        if bytes <= room {
            self.events.push(Waiting {
                id: self.last,
                event,
                bytes,
                upload: None,
            });
        }
    }
}

impl Waiting {
    /// Says where the value is, or why it is nowhere. An answer with no room in the event leaves it
    /// as it was.
    fn uploaded(&mut self, stored: Result<BlobRef, BlobError>, room: usize) {
        self.upload = None;
        let bytes = match stored {
            Ok(blob) => Some(SpilledBytes::Stored(blob)),
            Err(error) => {
                let mut why = format!("it could not be stored: {error}");
                why.truncate(why.floor_char_boundary(MOST_REASON_BYTES));
                UnstoredReason::new(why).ok().map(SpilledBytes::NotStored)
            }
        };
        let mut event = self.event.clone();
        let (AgentEvent::ToolUse { spill, .. } | AgentEvent::ToolResult { spill, .. }) = &mut event
        else {
            unreachable!("only the value of a tool is uploaded")
        };
        if let Some((spill, bytes)) = spill.as_mut().zip(bytes) {
            spill.bytes = bytes;
        }
        let bytes = size(&event);
        if bytes <= room {
            (self.event, self.bytes) = (event, bytes);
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
/// reader follows, gives way to its start and its end. Then the last part is all of it as JSON,
/// unless the brain has cut it already.
fn shown(
    field: SpilledField,
    text: Option<ToolText>,
    room: usize,
) -> (Option<ToolValue>, Option<Spill>, Option<String>) {
    let Some(text) = text else {
        return (None, None, None);
    };
    let too_long = "it is too long for an event";
    let (head, tail, content, why) = match &text {
        ToolText::Whole(text) => match value(text) {
            Ok(value) => {
                let content = value.json().to_text();
                if content.len() <= room {
                    return (Some(value), None, None);
                }
                (&**text, "", Some(content), too_long)
            }
            Err(TooDeep) => {
                let is_json = serde_json::from_str::<&RawValue>(text).is_ok();
                let content = if is_json {
                    text.clone()
                } else {
                    Json::String(text.clone()).to_text()
                };
                (&**text, "", Some(content), "it nests too deep for an event")
            }
        },
        ToolText::Cut { head, tail, .. } => (&**head, &**tail, None, too_long),
    };
    // The size of the JSON that the Host gets. The preview is cut from the text that it holds, so for
    // a text the omitted bytes also count its quotes and escapes.
    let total = match (&text, &content) {
        (ToolText::Cut { total, .. }, _) => *total,
        (ToolText::Whole(text), content) => content.as_ref().unwrap_or(text).len(),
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
    (ToolValue::new(preview).ok(), spill(), content)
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

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn waiting(id: u64, event: AgentEvent) -> Waiting {
        Waiting {
            id,
            event,
            bytes: 32,
            upload: None,
        }
    }

    fn todo_use(call_id: &str) -> AgentEvent {
        AgentEvent::ToolUse {
            agent_path: None,
            tool: "TodoWrite".into(),
            mcp: None,
            input: Some(
                ToolValue::new(Json::parse(r#"{"todos":[{"status":"completed"}]}"#).unwrap())
                    .unwrap(),
            ),
            tool_call_id: Some(ToolCallId::new(call_id).unwrap()),
            spill: None,
        }
    }

    fn todo_result(call_id: &str, is_error: bool) -> AgentEvent {
        AgentEvent::ToolResult {
            agent_path: None,
            tool: "TodoWrite".into(),
            mcp: None,
            output: Some(ToolValue::new(Json::String("ok".into())).unwrap()),
            tool_call_id: Some(ToolCallId::new(call_id).unwrap()),
            is_error: Some(is_error),
            spill: None,
        }
    }

    fn empty_stream() -> Stream {
        Stream {
            started: false,
            seq: 0,
            pause: PAUSE,
            event_bytes: MOST_EVENT_BYTES,
            tools: HashMap::new(),
            events: Vec::new(),
            last: 0,
            armed: false,
            sealed: None,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_pending_flush_does_not_keep_the_device_open_after_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let mailbox = byok_store::SqliteMailbox::open(&dir.path().join("mailbox")).unwrap();
        let (post, _connection) = crate::mailbox::Connection::open(Arc::new(mailbox))
            .await
            .unwrap();
        let (ingress, receiver) = tokio::sync::watch::channel(None);
        let speaker = Speaker {
            device_id: "device".into(),
            client_version: None,
            ingress: receiver,
        };
        let streams = Streams::new(post, speaker, None);
        let attempt = AttemptId::new("task").unwrap();
        streams.lock().insert(attempt.clone(), empty_stream());
        streams.start(&attempt);
        streams.push(&attempt, Event::Text { delta: "hi".into() });
        streams.close(&attempt);
        drop(streams);
        assert!(ingress.is_closed());
    }

    #[test]
    fn overflow_drops_failed_todo_use_and_keeps_active_pending_use() {
        let mut stream = empty_stream();
        stream.events = vec![
            waiting(1, todo_use("ok-1")),
            waiting(2, todo_result("ok-1", false)),
            waiting(3, todo_use("pending-2")),
            waiting(4, todo_use("failed-3")),
            waiting(5, todo_result("failed-3", true)),
        ];
        stream.clear_keeping_latest_todo();
        let kept: Vec<u64> = stream.events.iter().map(|item| item.id).collect();
        assert_eq!(kept, [1, 2, 3]);

        // When no call is pending, a subsequent failed call is not kept either.
        let mut stream = empty_stream();
        stream.events = vec![
            waiting(1, todo_use("ok-1")),
            waiting(2, todo_result("ok-1", false)),
            waiting(3, todo_use("failed-2")),
            waiting(4, todo_result("failed-2", true)),
        ];
        stream.clear_keeping_latest_todo();
        let kept: Vec<u64> = stream.events.iter().map(|item| item.id).collect();
        assert_eq!(kept, [1, 2]);
    }

    #[test]
    fn overflow_keeps_latest_pi_todo_result_and_drops_failed_todo() {
        use byok_wire::v10::event::{TodoProgress, todo_progress};

        let pi_output = serde_json::json!({
            "result": {
                "content": [{"type": "text", "text": "Updated #3 (in_progress → completed)"}],
                "details": {
                    "action": "update",
                    "nextId": 6,
                    "tasks": [
                        {"id": 1, "subject": "one", "status": "completed"},
                        {"id": 2, "subject": "two", "status": "completed"},
                        {"id": 3, "subject": "three", "status": "completed"},
                        {"id": 4, "subject": "four", "status": "in_progress"},
                        {"id": 5, "subject": "five", "status": "pending"}
                    ]
                }
            }
        })
        .to_string();

        let mut stream = empty_stream();
        let room = stream.event_bytes;
        let feed = |stream: &mut Stream, event: Event| {
            for (translated, _) in stream.translate(event, room) {
                stream.keep(translated, room);
            }
        };
        feed(
            &mut stream,
            Event::ToolStarted {
                call: "pi-todo-1".into(),
                name: "todo".into(),
                input: Some(ToolText::Whole(
                    r#"{"action":"update","id":3,"status":"completed"}"#.into(),
                )),
            },
        );
        feed(
            &mut stream,
            Event::ToolEnded {
                call: "pi-todo-1".into(),
                failed: false,
                output: Some(ToolText::Whole(pi_output)),
            },
        );
        // Subsequent failed todo call and >256 KiB of text before start.
        feed(
            &mut stream,
            Event::ToolStarted {
                call: "pi-todo-2".into(),
                name: "todo".into(),
                input: Some(ToolText::Whole(
                    r#"{"action":"update","id":1,"status":"pending"}"#.into(),
                )),
            },
        );
        feed(
            &mut stream,
            Event::ToolEnded {
                call: "pi-todo-2".into(),
                failed: true,
                output: Some(ToolText::Whole("illegal transition".into())),
            },
        );
        for _ in 0..8 {
            feed(
                &mut stream,
                Event::Text {
                    delta: "x".repeat(40_000),
                },
            );
        }
        let buffered_bytes: usize = stream.events.iter().map(|item| item.bytes).sum();
        assert!(buffered_bytes > MOST_BATCH_BYTES);

        stream.clear_keeping_latest_todo();
        let kept: Vec<&AgentEvent> = stream.events.iter().map(|item| &item.event).collect();
        assert_eq!(kept.len(), 2);
        assert_eq!(
            todo_progress(kept),
            Some(TodoProgress { done: 3, total: 5 })
        );
    }

    #[test]
    fn overflow_does_not_evict_valid_todo_for_malformed_or_spilled_unnamed_call() {
        use byok_wire::v10::event::{TodoProgress, todo_progress};

        let valid_output = serde_json::json!({
            "result": {
                "details": {
                    "tasks": [
                        {"id": 1, "subject": "a", "status": "completed"},
                        {"id": 2, "subject": "b", "status": "pending"}
                    ]
                }
            }
        })
        .to_string();

        let mut stream = empty_stream();
        stream.events = vec![
            waiting(
                1,
                AgentEvent::ToolUse {
                    agent_path: None,
                    tool: "todo".into(),
                    mcp: None,
                    input: None,
                    tool_call_id: Some(ToolCallId::new("ok").unwrap()),
                    spill: None,
                },
            ),
            waiting(
                2,
                AgentEvent::ToolResult {
                    agent_path: None,
                    tool: "todo".into(),
                    mcp: None,
                    output: Some(ToolValue::new(Json::parse(&valid_output).unwrap()).unwrap()),
                    tool_call_id: Some(ToolCallId::new("ok").unwrap()),
                    is_error: Some(false),
                    spill: None,
                },
            ),
            // Malformed non-error todo result must NOT evict the valid 1/2 snapshot.
            waiting(
                3,
                AgentEvent::ToolResult {
                    agent_path: None,
                    tool: "todo".into(),
                    mcp: None,
                    output: Some(ToolValue::new(Json::String("not-details".into())).unwrap()),
                    tool_call_id: Some(ToolCallId::new("bad").unwrap()),
                    is_error: Some(false),
                    spill: None,
                },
            ),
            // Spilled unnamed TodoWrite supersedes an earlier unnamed TodoWrite and must not
            // match or stay pending.
            waiting(
                4,
                AgentEvent::ToolUse {
                    agent_path: None,
                    tool: "TodoWrite".into(),
                    mcp: None,
                    input: Some(
                        ToolValue::new(Json::parse(r#"{"todos":[{"status":"pending"}]}"#).unwrap())
                            .unwrap(),
                    ),
                    tool_call_id: None,
                    spill: None,
                },
            ),
            waiting(
                5,
                AgentEvent::ToolUse {
                    agent_path: None,
                    tool: "TodoWrite".into(),
                    mcp: None,
                    input: None,
                    tool_call_id: None,
                    spill: Some(Spill {
                        field: SpilledField::Input,
                        total_bytes: Count::new(100).unwrap(),
                        omitted_bytes: Count::new(50).unwrap(),
                        content_type: SpilledContentType::Json,
                        bytes: SpilledBytes::NotStored(UnstoredReason::new("too long").unwrap()),
                    }),
                },
            ),
            waiting(
                6,
                AgentEvent::ToolResult {
                    agent_path: None,
                    tool: "TodoWrite".into(),
                    mcp: None,
                    output: Some(ToolValue::new(Json::String("ok".into())).unwrap()),
                    tool_call_id: None,
                    is_error: Some(false),
                    spill: None,
                },
            ),
        ];

        stream.clear_keeping_latest_todo();
        let kept_ids: Vec<u64> = stream.events.iter().map(|item| item.id).collect();
        assert_eq!(kept_ids, [1, 2]);
        let kept: Vec<&AgentEvent> = stream.events.iter().map(|item| &item.event).collect();
        assert_eq!(
            todo_progress(kept),
            Some(TodoProgress { done: 1, total: 2 })
        );
    }
}
