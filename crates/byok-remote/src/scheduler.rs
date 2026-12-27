//! The order of outgoing frames, the chunks of large messages, and the heartbeat of a session.
//!
//! A large message must not hold up a small one on a slow link. So it leaves in chunks of at most 8 KiB,
//! and every waiting small frame goes before the next chunk.
//!
//! The control frames (`__bokiChunk`, `__bokiPing`, `__bokiPong`, `__bokiRoutes`) carry the name of the
//! product that they come from. Phones that are installed read them, so another name needs a new
//! version of the protocol (docs/adr/0026).

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

/// Maximum serialized byte size of one chunk or unchunked high-priority frame (`8 KiB`).
pub const SCHEDULER_CHUNK_BYTES: usize = 8 * 1024;
/// Proactive encrypted-channel heartbeat interval (`20s`).
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
/// Time to wait for a matching `__bokiPong` before declaring the link stalled (`10s`).
pub const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum reassembled plaintext payload size (`2 MiB`, matching `direct_channel::MAX_PLAINTEXT_BYTES`).
pub const MAX_REASSEMBLED_BYTES: usize = 2 * 1024 * 1024;
/// Maximum number of concurrent in-flight chunked messages held by [`ChunkReassembler`].
pub const MAX_CONCURRENT_CHUNKS: usize = 8;

const MAX_CHUNKS_PER_MESSAGE: usize = 2048;
const MAX_MSG_ID_BYTES: usize = 128;
const CHUNK_PROTOCOL_VERSION: u8 = 1;

/// Errors produced by chunk encoding or bounded reassembly.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SchedulerError {
    #[error("payload exceeds maximum size of {MAX_REASSEMBLED_BYTES} bytes")]
    PayloadTooLarge,
    #[error("chunked payload is not valid UTF-8")]
    InvalidUtf8,
    #[error("malformed chunk envelope: {0}")]
    MalformedChunk(&'static str),
    #[error("too many concurrent chunked messages (limit {MAX_CONCURRENT_CHUNKS})")]
    TooManyConcurrentChunks,
    #[error("chunk JSON serialization failed")]
    SerializeFailed,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ChunkEnvelope {
    #[serde(rename = "__bokiChunk")]
    version: u8,
    #[serde(rename = "msgId")]
    msg_id: String,
    index: usize,
    total: usize,
    part: String,
}

/// Result of feeding one decrypted JSON payload into [`ChunkReassembler`].
#[derive(Clone, Debug, PartialEq)]
pub enum Reassembled {
    /// Either a plain unchunked frame or a newly completed chunked JSON message.
    Complete(Value),
    /// A valid chunk was buffered; waiting for the remaining chunks of the message.
    Pending,
}

/// Splits a UTF-8 JSON payload larger than `max_chunk_bytes` into serialized
/// `{"__bokiChunk":1,"msgId":"...","index":i,"total":n,"part":"..."}` envelopes, each UTF-8-safe
/// and at most `max_chunk_bytes` bytes long.
pub fn split_utf8_chunks(
    msg_id: &str,
    plaintext_json: &[u8],
    max_chunk_bytes: usize,
) -> Result<Vec<Vec<u8>>, SchedulerError> {
    if plaintext_json.len() > MAX_REASSEMBLED_BYTES {
        return Err(SchedulerError::PayloadTooLarge);
    }
    let text = std::str::from_utf8(plaintext_json).map_err(|_| SchedulerError::InvalidUtf8)?;
    if msg_id.is_empty() || msg_id.len() > MAX_MSG_ID_BYTES {
        return Err(SchedulerError::MalformedChunk("invalid msgId"));
    }

    // Reserve headroom for JSON metadata (`__bokiChunk`, `msgId`, `index`, `total`, `part`, quotes).
    let metadata_reserve = 96usize.saturating_add(msg_id.len() * 2);
    let raw_budget = max_chunk_bytes.saturating_sub(metadata_reserve).max(64);
    let parts = split_str_utf8_safe(text, raw_budget, max_chunk_bytes, msg_id)?;
    let total = parts.len();
    if total > MAX_CHUNKS_PER_MESSAGE {
        return Err(SchedulerError::PayloadTooLarge);
    }

    let mut frames = Vec::with_capacity(total);
    for (index, part) in parts.into_iter().enumerate() {
        let env = ChunkEnvelope {
            version: CHUNK_PROTOCOL_VERSION,
            msg_id: msg_id.to_owned(),
            index,
            total,
            part,
        };
        let encoded = serde_json::to_vec(&env).map_err(|_| SchedulerError::SerializeFailed)?;
        frames.push(encoded);
    }
    Ok(frames)
}

fn split_str_utf8_safe(
    text: &str,
    raw_budget: usize,
    max_chunk_bytes: usize,
    msg_id: &str,
) -> Result<Vec<String>, SchedulerError> {
    let mut parts = Vec::new();
    let mut start = 0usize;
    let total_len = text.len();
    while start < total_len {
        let mut end = start.saturating_add(raw_budget).min(total_len);
        while end < total_len && !text.is_char_boundary(end) {
            end -= 1;
        }
        if end == start {
            // Advance at least one full UTF-8 scalar value.
            let ch = text[start..]
                .chars()
                .next()
                .ok_or(SchedulerError::InvalidUtf8)?;
            end = start + ch.len_utf8();
        }
        // Shrink along char boundaries if JSON escaping pushed this envelope past `max_chunk_bytes`.
        loop {
            let candidate = ChunkEnvelope {
                version: CHUNK_PROTOCOL_VERSION,
                msg_id: msg_id.to_owned(),
                index: MAX_CHUNKS_PER_MESSAGE,
                total: MAX_CHUNKS_PER_MESSAGE,
                part: text[start..end].to_owned(),
            };
            let encoded_len = serde_json::to_vec(&candidate)
                .map_err(|_| SchedulerError::SerializeFailed)?
                .len();
            if encoded_len <= max_chunk_bytes {
                break;
            }
            let prev = text[start..end]
                .char_indices()
                .next_back()
                .map(|(idx, _)| start + idx)
                .unwrap_or(start);
            if prev == start {
                break;
            }
            // Cut by roughly the excess ratio so heavily-escaped strings converge in a few steps.
            let span = end - start;
            let shrunk = (span * max_chunk_bytes) / encoded_len.max(1);
            let mut next_end = start.saturating_add(shrunk.max(1)).min(prev);
            while next_end > start && !text.is_char_boundary(next_end) {
                next_end -= 1;
            }
            end = if next_end > start { next_end } else { prev };
        }
        parts.push(text[start..end].to_owned());
        start = end;
    }
    if parts.is_empty() {
        parts.push(String::new());
    }
    Ok(parts)
}

/// The queue of one session. The caller sends one frame at a time, so a small frame waits for at most
/// one chunk.
#[derive(Debug, Default)]
pub struct DualPriorityScheduler {
    small: VecDeque<Vec<u8>>,
    chunks: VecDeque<Vec<u8>>,
}

impl DualPriorityScheduler {
    /// Queues a control frame.
    pub fn enqueue_control(&mut self, value: &Value) -> Result<(), SchedulerError> {
        let bytes = serde_json::to_vec(value).map_err(|_| SchedulerError::SerializeFailed)?;
        self.small.push_back(bytes);
        Ok(())
    }

    /// Queues a message, in chunks if it is larger than one.
    pub fn enqueue_auto(&mut self, json: Vec<u8>) -> Result<(), SchedulerError> {
        if json.len() <= SCHEDULER_CHUNK_BYTES {
            self.small.push_back(json);
        } else {
            let msg_id = Uuid::new_v4().simple().to_string();
            self.chunks
                .extend(split_utf8_chunks(&msg_id, &json, SCHEDULER_CHUNK_BYTES)?);
        }
        Ok(())
    }

    pub fn pop_next(&mut self) -> Option<Vec<u8>> {
        self.small.pop_front().or_else(|| self.chunks.pop_front())
    }
}

#[derive(Debug)]
struct PartialMessage {
    total: usize,
    received: usize,
    bytes: usize,
    parts: Vec<Option<String>>,
}

/// Bounded reassembler for `{"__bokiChunk":1,...}` messages, fully backwards-compatible with plain
/// unchunked JSON frames.
#[derive(Debug)]
pub struct ChunkReassembler {
    max_bytes: usize,
    max_concurrent: usize,
    total_buffered_bytes: usize,
    in_progress: HashMap<String, PartialMessage>,
}

impl Default for ChunkReassembler {
    fn default() -> Self {
        Self::new(MAX_REASSEMBLED_BYTES, MAX_CONCURRENT_CHUNKS)
    }
}

impl ChunkReassembler {
    pub fn new(max_bytes: usize, max_concurrent: usize) -> Self {
        Self {
            max_bytes,
            max_concurrent,
            total_buffered_bytes: 0,
            in_progress: HashMap::new(),
        }
    }

    /// Parses one decrypted JSON frame and either returns it immediately (if unchunked or if this
    /// chunk completes a message) or buffers the chunk until the remaining parts arrive.
    pub fn feed_bytes(&mut self, plaintext: &[u8]) -> Result<Reassembled, SchedulerError> {
        if plaintext.len() > self.max_bytes {
            return Err(SchedulerError::PayloadTooLarge);
        }
        let value: Value = serde_json::from_slice(plaintext)
            .map_err(|_| SchedulerError::MalformedChunk("invalid JSON"))?;
        self.feed_value(value)
    }

    pub fn feed_value(&mut self, value: Value) -> Result<Reassembled, SchedulerError> {
        if value.get("__bokiChunk").is_none() {
            return Ok(Reassembled::Complete(value));
        }
        let env: ChunkEnvelope = serde_json::from_value(value)
            .map_err(|_| SchedulerError::MalformedChunk("invalid chunk fields"))?;
        if env.version != CHUNK_PROTOCOL_VERSION {
            return Err(SchedulerError::MalformedChunk("unsupported chunk version"));
        }
        if env.msg_id.is_empty() || env.msg_id.len() > MAX_MSG_ID_BYTES {
            return Err(SchedulerError::MalformedChunk("invalid msgId"));
        }
        if env.total == 0 || env.total > MAX_CHUNKS_PER_MESSAGE || env.index >= env.total {
            return Err(SchedulerError::MalformedChunk("invalid chunk bounds"));
        }

        let part_len = env.part.len();
        let new_global = self
            .total_buffered_bytes
            .checked_add(part_len)
            .ok_or(SchedulerError::PayloadTooLarge)?;
        if new_global > self.max_bytes {
            return Err(SchedulerError::PayloadTooLarge);
        }

        if !self.in_progress.contains_key(&env.msg_id) {
            if self.in_progress.len() >= self.max_concurrent {
                return Err(SchedulerError::TooManyConcurrentChunks);
            }
            self.in_progress.insert(
                env.msg_id.clone(),
                PartialMessage {
                    total: env.total,
                    received: 0,
                    bytes: 0,
                    parts: vec![None; env.total],
                },
            );
        }

        let Some(entry) = self.in_progress.get_mut(&env.msg_id) else {
            return Err(SchedulerError::MalformedChunk("chunk state missing"));
        };
        if entry.total != env.total {
            return Err(SchedulerError::MalformedChunk("mismatched chunk total"));
        }
        let Some(slot) = entry.parts.get_mut(env.index) else {
            return Err(SchedulerError::MalformedChunk("chunk index out of range"));
        };
        if slot.is_some() {
            return Err(SchedulerError::MalformedChunk("duplicate chunk index"));
        }
        let next_msg_bytes = entry
            .bytes
            .checked_add(part_len)
            .ok_or(SchedulerError::PayloadTooLarge)?;
        if next_msg_bytes > self.max_bytes {
            return Err(SchedulerError::PayloadTooLarge);
        }

        *slot = Some(env.part);
        entry.received += 1;
        entry.bytes = next_msg_bytes;
        self.total_buffered_bytes = new_global;

        if entry.received < entry.total {
            return Ok(Reassembled::Pending);
        }

        let Some(done) = self.in_progress.remove(&env.msg_id) else {
            return Err(SchedulerError::MalformedChunk("chunk state missing"));
        };
        self.total_buffered_bytes = self.total_buffered_bytes.saturating_sub(done.bytes);

        let mut assembled = String::with_capacity(done.bytes);
        for part in done.parts {
            let text = part.ok_or(SchedulerError::MalformedChunk("missing chunk part"))?;
            assembled.push_str(&text);
        }
        let parsed: Value = serde_json::from_str(&assembled)
            .map_err(|_| SchedulerError::MalformedChunk("reassembled payload is not valid JSON"))?;
        Ok(Reassembled::Complete(parsed))
    }
}

/// Proactive `20s` heartbeat / `10s` pong-timeout tracker for an encrypted session.
#[derive(Debug)]
pub struct HeartbeatTracker {
    interval: Duration,
    timeout: Duration,
    next_ping_at: Instant,
    awaiting_pong: Option<(u64, Instant)>,
}

impl Default for HeartbeatTracker {
    fn default() -> Self {
        Self::new(HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT)
    }
}

impl HeartbeatTracker {
    pub fn new(interval: Duration, timeout: Duration) -> Self {
        Self {
            interval,
            timeout,
            next_ping_at: Instant::now() + interval,
            awaiting_pong: None,
        }
    }

    pub fn next_deadline(&self) -> Instant {
        match self.awaiting_pong {
            Some((_, sent_at)) => sent_at + self.timeout,
            None => self.next_ping_at,
        }
    }

    /// Returns `Some({"__bokiPing": now_ms})` when it is time to send the next probe.
    pub fn poll_ping(&mut self, now: Instant, now_ms: u64) -> Option<Value> {
        if self.awaiting_pong.is_none() && now >= self.next_ping_at {
            self.awaiting_pong = Some((now_ms, now));
            self.next_ping_at = now + self.interval;
            return Some(make_ping_frame(now_ms));
        }
        None
    }

    /// Records a received `__bokiPong` frame.
    pub fn on_pong(&mut self, ts: u64, now: Instant) {
        if self.awaiting_pong.is_some_and(|(sent_ts, _)| sent_ts == ts) {
            self.awaiting_pong = None;
            self.next_ping_at = now + self.interval;
        }
    }

    /// Returns `true` when an unacknowledged `__bokiPing` has exceeded `timeout`.
    pub fn is_timed_out(&self, now: Instant) -> bool {
        self.awaiting_pong
            .is_some_and(|(_, sent_at)| now.duration_since(sent_at) >= self.timeout)
    }
}

/// Builds a high-priority `{"__bokiPing": ts}` heartbeat frame.
pub fn make_ping_frame(ts: u64) -> Value {
    json!({ "__bokiPing": ts })
}

/// Builds a high-priority `{"__bokiPong": ts}` heartbeat reply frame.
pub fn make_pong_frame(ts: u64) -> Value {
    json!({ "__bokiPong": ts })
}

/// Extracts `ts` if `value` is a `{"__bokiPing": ts}` control frame.
pub fn parse_ping_frame(value: &Value) -> Option<u64> {
    let obj = value.as_object()?;
    if obj.len() == 1 {
        obj.get("__bokiPing")?.as_u64()
    } else {
        None
    }
}

/// Extracts `ts` if `value` is a `{"__bokiPong": ts}` control frame.
pub fn parse_pong_frame(value: &Value) -> Option<u64> {
    let obj = value.as_object()?;
    if obj.len() == 1 {
        obj.get("__bokiPong")?.as_u64()
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_small_frame_waits_for_at_most_one_chunk() {
        let large = json!({
            "kind": "rpc_result",
            "id": 99,
            "result": { "text": "こんにちは🌍".repeat(6200) },
        });
        let bytes = serde_json::to_vec(&large).expect("JSON");
        assert!(bytes.len() > 64 * 1024);
        let mut scheduler = DualPriorityScheduler::default();
        scheduler.enqueue_auto(bytes).expect("fits");

        let mut reassembler = ChunkReassembler::default();
        let first = scheduler.pop_next().expect("a chunk");
        assert_eq!(reassembler.feed_bytes(&first), Ok(Reassembled::Pending));
        let ping = make_ping_frame(1_798_190_000_000);
        scheduler.enqueue_control(&ping).expect("fits");
        let second = scheduler.pop_next().expect("the ping");
        assert_eq!(
            reassembler.feed_bytes(&second),
            Ok(Reassembled::Complete(ping))
        );
        // At 32 KiB/s, with the chunk that was on its way, the ping arrives within 450 ms.
        assert!((first.len() + second.len()) * 1000 / (32 * 1024) < 450);

        let mut last = None;
        while let Some(chunk) = scheduler.pop_next() {
            assert!(chunk.len() <= SCHEDULER_CHUNK_BYTES);
            last = Some(reassembler.feed_bytes(&chunk).expect("a chunk"));
        }
        assert_eq!(last, Some(Reassembled::Complete(large)));
    }

    #[test]
    fn chunk_reassembler_enforces_limits_and_allows_unchunked_frames() {
        let mut r = ChunkReassembler::new(1024, 8);
        let plain = json!({ "kind": "event", "seq": 1 });
        assert_eq!(
            r.feed_bytes(&serde_json::to_vec(&plain).expect("valid"))
                .expect("valid"),
            Reassembled::Complete(plain)
        );

        // Out-of-order reassembly.
        let c1 =
            json!({ "__bokiChunk": 1, "msgId": "ooo", "index": 1, "total": 2, "part": "\"ok\"}" });
        let c0 =
            json!({ "__bokiChunk": 1, "msgId": "ooo", "index": 0, "total": 2, "part": "{\"a\":" });
        assert_eq!(r.feed_value(c1).expect("valid"), Reassembled::Pending);
        assert_eq!(
            r.feed_value(c0).expect("valid"),
            Reassembled::Complete(json!({ "a": "ok" }))
        );
        assert_eq!(r.total_buffered_bytes, 0);
        assert!(r.in_progress.is_empty());

        // Max 8 concurrent incomplete messages.
        for i in 0..8 {
            let chunk = json!({ "__bokiChunk": 1, "msgId": format!("m{i}"), "index": 0, "total": 2, "part": "x" });
            assert_eq!(r.feed_value(chunk).expect("valid"), Reassembled::Pending);
        }
        let ninth = json!({ "__bokiChunk": 1, "msgId": "m8", "index": 0, "total": 2, "part": "x" });
        assert_eq!(
            r.feed_value(ninth),
            Err(SchedulerError::TooManyConcurrentChunks)
        );

        // Duplicate chunk index fails closed.
        let dup = json!({ "__bokiChunk": 1, "msgId": "m0", "index": 0, "total": 2, "part": "y" });
        assert!(matches!(
            r.feed_value(dup),
            Err(SchedulerError::MalformedChunk(_))
        ));

        // Global byte cap enforced.
        let huge = json!({ "__bokiChunk": 1, "msgId": "m0", "index": 1, "total": 2, "part": "z".repeat(1025) });
        assert_eq!(r.feed_value(huge), Err(SchedulerError::PayloadTooLarge));
    }
}
