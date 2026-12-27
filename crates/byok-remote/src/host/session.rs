//! One encrypted session of a paired phone, over any [`SessionSink`].

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use byok_wire::direct_channel::{ConfirmAnswer, FenceResult, HelloAnswer, HostSession, PhoneId};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{broadcast, mpsc, watch};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;

use super::bridge::{Access, AdmittedCall, ForPhone};
use super::direct::make_routes_frame;
use super::fence::{SessionRegistration, SessionRevokeHook, is_valid_phone_id};
use super::rate_limit::RateLimitResult;
use super::service::{SharedState, WsCountGuard};
use crate::rng;
use crate::routes::DirectRoute;
use crate::scheduler::{
    ChunkReassembler, DualPriorityScheduler, HeartbeatTracker, Reassembled, make_pong_frame,
    parse_ping_frame, parse_pong_frame,
};
use crate::transport::{FrameSink, SinkSlot};

const REQUEST_ID_MAX_LEN: usize = 128;

pub(crate) enum SessionInbound {
    Text(String),
    Binary(Vec<u8>),
    Ping(Vec<u8>),
    Pong,
    Unexpected,
}

/// Takes the handshake and the end of a session too.
#[async_trait]
pub(crate) trait SessionSink: FrameSink {
    async fn send_text(&mut self, text: String) -> bool;
    async fn close_with(&mut self, code: u16, reason: &'static str);
}

#[async_trait]
impl<S> SessionSink for SplitSink<WebSocketStream<S>, Message>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    async fn send_text(&mut self, text: String) -> bool {
        self.send(Message::Text(text.into())).await.is_ok()
    }

    async fn close_with(&mut self, code: u16, reason: &'static str) {
        let frame = CloseFrame {
            code: code.into(),
            reason: reason.into(),
        };
        let _ = self.send(Message::Close(Some(frame))).await;
        let _ = self.close().await;
    }
}

#[async_trait]
pub(crate) trait SessionSource: Send + 'static {
    /// `None` when the peer is gone.
    async fn next_msg(&mut self) -> Option<SessionInbound>;
}

#[async_trait]
impl<S> SessionSource for SplitStream<WebSocketStream<S>>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    async fn next_msg(&mut self) -> Option<SessionInbound> {
        match self.next().await?.ok()? {
            Message::Text(text) => Some(SessionInbound::Text(text.to_string())),
            Message::Binary(bytes) => Some(SessionInbound::Binary(bytes.to_vec())),
            Message::Ping(bytes) => Some(SessionInbound::Ping(bytes.to_vec())),
            Message::Pong(_) => Some(SessionInbound::Pong),
            Message::Frame(_) => Some(SessionInbound::Unexpected),
            Message::Close(_) => None,
        }
    }
}

/// How a session ends.
enum End {
    /// The peer hears a signed notice, and only that means revocation to it.
    Revoked(u64),
    Close(u16, &'static str),
    /// Nobody is left to tell.
    Gone,
}

const REJECTED: End = End::Close(1008, "handshake_rejected");
const NOTIFIED: End = End::Close(4403, "revoked");
const RATE_LIMITED: End = End::Close(4429, "rate_limit_exceeded");
const INVALID_RPC: End = End::Close(1008, "invalid_rpc");
const DISABLED: End = End::Close(1001, "remote_disabled");
/// The callers on the phone then hear that the connection closed, and do not wait forever.
const TOO_LARGE: End = End::Close(1009, "message_too_large");
const CALL_FAILED: End = End::Close(1011, "call_failed");

/// What a frame costs before it is opened, as a part of a message, and the rest for the message that it
/// completes. So the limit of messages also lets the 256 chunks of the largest one through.
const FRAME_COST: f64 = 0.125;
/// For the frame that is on its way when a session ends. A peer that reads nothing must not keep the
/// session, its place in the count, or a revocation that waits for it.
const STOP_SENDING_TIMEOUT: Duration = Duration::from_millis(250);
/// For the notice and the close frame.
const FAREWELL_TIMEOUT: Duration = Duration::from_secs(1);

struct CloseSignalHook(watch::Sender<Option<u64>>);

impl SessionRevokeHook for CloseSignalHook {
    fn on_revoked(&self, revoked_at_ms: u64) {
        let _ = self.0.send(Some(revoked_at_ms));
    }
}

/// A phone that has proven its key and holds a place behind the revocation fence.
struct Active {
    phone_id: PhoneId,
    activation: String,
    /// A revocation waits until this is dropped.
    registration: SessionRegistration,
    closed: watch::Receiver<Option<u64>>,
}

pub(crate) async fn run_host_session<S: SessionSink, R: SessionSource>(
    mut sink: S,
    mut source: R,
    shared: Arc<SharedState>,
    mut count: WsCountGuard,
    mut shutdown: watch::Receiver<bool>,
    heartbeat: HeartbeatTracker,
) {
    let Ok((mut session, challenge)) = HostSession::new(
        Arc::clone(&shared.host_keys),
        (shared.config.now)(),
        &mut rng(),
    ) else {
        return;
    };
    let shaken = tokio::select! {
        biased;
        () = stopped(&mut shutdown) => Err(DISABLED),
        shaken = handshake(&mut session, challenge, &mut sink, &mut source, &shared) => shaken,
    };
    let mut slot = SinkSlot::Idle(sink);
    let (end, registration) = match shaken {
        Err(end) => (end, None),
        Ok(mut active) => {
            count.release_pending();
            shared
                .phone_store
                .touch_seen(&active.phone_id.to_string(), (shared.config.now)());
            // The activation comes before every encrypted frame.
            let activation = std::mem::take(&mut active.activation);
            slot.start(|mut sink| async move {
                let sent = sink.send_text(activation).await;
                (sink, sent)
            });
            let over = Over::new(&shutdown);
            let end = serve(
                &mut session,
                &mut slot,
                &mut source,
                &shared,
                &mut active,
                &mut shutdown,
                &over,
                heartbeat,
            )
            .await;
            over.ended.store(true, Ordering::Release);
            (end, Some(active.registration))
        }
    };

    let sink = match end {
        End::Gone => None,
        End::Close(..) | End::Revoked(_) => tokio::time::timeout(STOP_SENDING_TIMEOUT, slot.take())
            .await
            .ok()
            .flatten(),
    };
    // From here on nothing but the notice goes out.
    drop(registration);
    let Some(sink) = sink else {
        session.close();
        return;
    };
    let _ = tokio::time::timeout(
        FAREWELL_TIMEOUT,
        say_farewell(end, session, sink, &mut source),
    )
    .await;
}

async fn say_farewell<S: SessionSink, R: SessionSource>(
    end: End,
    mut session: HostSession,
    mut sink: S,
    source: &mut R,
) {
    match end {
        End::Gone => session.close(),
        End::Close(code, reason) => {
            session.close();
            sink.close_with(code, reason).await;
        }
        End::Revoked(revoked_at_ms) => {
            let notice = session.revoke(revoked_at_ms);
            session.close();
            if let Ok(notice) = notice {
                let _ = sink.send_text(notice).await;
            }
            sink.close_with(4403, "revoked").await;
            // A socket that closes with unread bytes sends RST, and the peer then loses the notice.
            let _ = tokio::time::timeout(Duration::from_millis(250), async {
                for _ in 0..64 {
                    if source.next_msg().await.is_none() {
                        break;
                    }
                }
            })
            .await;
        }
    }
}

/// Whether the session that admitted a call has ended, or the way in that it came over has closed.
#[derive(Clone)]
struct Over {
    ended: Arc<AtomicBool>,
    shutdown: watch::Receiver<bool>,
}

impl Over {
    fn new(shutdown: &watch::Receiver<bool>) -> Self {
        Self {
            ended: Arc::default(),
            shutdown: shutdown.clone(),
        }
    }

    fn is_over(&self) -> bool {
        self.ended.load(Ordering::Acquire)
            || *self.shutdown.borrow()
            || self.shutdown.has_changed().is_err()
    }
}

async fn next_text<R: SessionSource>(source: &mut R, timeout: Duration) -> Result<String, End> {
    match tokio::time::timeout(timeout, source.next_msg()).await {
        Ok(Some(SessionInbound::Text(text))) => Ok(text),
        Ok(_) | Err(_) => Err(REJECTED),
    }
}

async fn handshake<S: SessionSink, R: SessionSource>(
    session: &mut HostSession,
    challenge: String,
    sink: &mut S,
    source: &mut R,
    shared: &Arc<SharedState>,
) -> Result<Active, End> {
    let timeout = shared.config.handshake_timeout;
    if !sink.send_text(challenge).await {
        return Err(End::Gone);
    }
    let hello = next_text(source, timeout).await?;
    // The claimed phone pays before a key operation or a look into the store.
    let claimed = claimed_phone_id(&hello).ok_or(REJECTED)?;
    if let RateLimitResult::Limited { .. } = shared.limiters.consume_handshake_phone(&claimed) {
        return Err(RATE_LIMITED);
    }
    let phone_id = session
        .receive_hello(&hello, (shared.config.now)())
        .map_err(|_| REJECTED)?;
    let phone = phone_id.to_string();
    let key = shared
        .phone_store
        .get(&phone)
        .and_then(|record| record.signing_key());
    let status = shared.revocations.phone_status(&phone_id, key);
    match session
        .answer_hello(status, shared.config.max_frames_per_key, &mut rng())
        .map_err(|_| REJECTED)?
    {
        HelloAnswer::ServerHello(hello) => {
            if !sink.send_text(hello).await {
                return Err(End::Gone);
            }
        }
        HelloAnswer::RevocationNotice(notice) => {
            let _ = sink.send_text(notice).await;
            return Err(NOTIFIED);
        }
    }

    let confirm = next_text(source, timeout).await?;
    session.receive_confirm(&confirm).map_err(|_| REJECTED)?;

    let (closed_tx, closed) = watch::channel(None);
    let registration = if shared.phone_store.get(&phone).is_some() {
        shared
            .coordinator
            .register_session(&phone, Arc::new(CloseSignalHook(closed_tx)))
            .ok()
    } else {
        None
    };
    // The fence stands before the ledger holds the revocation, so both are asked.
    let signalled = registration
        .as_ref()
        .and_then(|registration| *registration.abort_receiver().borrow());
    let revoked_at_ms = shared
        .revocations
        .get(&phone)
        .map(|entry| entry.revoked_at_ms)
        .or(signalled);
    let fence = match (revoked_at_ms, &registration) {
        (Some(revoked_at_ms), _) => FenceResult::Revoked { revoked_at_ms },
        (None, Some(_)) => FenceResult::Registered,
        (None, None) => FenceResult::Refused,
    };
    match (session.activate(fence), registration) {
        (Ok(ConfirmAnswer::ServerActivate(activation)), Some(registration)) => Ok(Active {
            phone_id,
            activation,
            registration,
            closed,
        }),
        (Ok(ConfirmAnswer::RevocationNotice(notice)), _) => {
            let _ = sink.send_text(notice).await;
            Err(NOTIFIED)
        }
        (Ok(ConfirmAnswer::ServerActivate(_)), None) | (Err(_), _) => Err(REJECTED),
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve<S: SessionSink, R: SessionSource>(
    session: &mut HostSession,
    slot: &mut SinkSlot<S>,
    source: &mut R,
    shared: &Arc<SharedState>,
    active: &mut Active,
    shutdown: &mut watch::Receiver<bool>,
    over: &Over,
    mut heartbeat: HeartbeatTracker,
) -> End {
    let Active {
        phone_id,
        registration,
        closed,
        ..
    } = active;
    let phone = phone_id.to_string();
    let mut aborted = registration.abort_receiver();
    let mut events = shared.events_tx.subscribe();
    let mut routes = shared.routes_tx.subscribe();
    let (answers_tx, mut answers) = mpsc::channel::<Answer>(64);
    let mut scheduler = DualPriorityScheduler::default();
    let mut reassembler = ChunkReassembler::default();
    let mut pong = None;

    // Looked at again before each thing that reaches the phone or the product, because the signals
    // below arrive only when this loop comes round.
    let revoked = || {
        (registration.is_revoked() || shared.is_revoked(&phone)).then(|| {
            let signalled = *registration.abort_receiver().borrow();
            End::Revoked(signalled.unwrap_or_else(|| (shared.config.now)()))
        })
    };

    let first: Vec<DirectRoute> = routes.borrow_and_update().clone();
    if !first.is_empty() {
        let _ = scheduler.enqueue_control(&make_routes_frame(&first));
    }

    loop {
        if slot.is_idle() {
            if let Some(payload) = pong.take() {
                slot.start_pong(payload);
            } else if let Some(frame) = scheduler.pop_next() {
                let Ok(sealed) = session.seal_frame(&frame) else {
                    return End::Gone;
                };
                if let Some(end) = revoked() {
                    return end;
                }
                slot.start_binary(sealed);
            }
        }

        tokio::select! {
            biased;
            () = stopped(shutdown) => return DISABLED,
            Ok(()) = aborted.changed() => {
                if let Some(revoked_at_ms) = *aborted.borrow_and_update() {
                    return End::Revoked(revoked_at_ms);
                }
            }
            Ok(()) = closed.changed() => {
                if let Some(revoked_at_ms) = *closed.borrow_and_update() {
                    return End::Revoked(revoked_at_ms);
                }
            }
            () = tokio::time::sleep_until(heartbeat.next_deadline().into()) => {
                let now = Instant::now();
                if heartbeat.is_timed_out(now) {
                    return End::Close(1001, "heartbeat_timeout");
                }
                if let Some(ping) = heartbeat.poll_ping(now, (shared.config.now)()) {
                    let _ = scheduler.enqueue_control(&ping);
                }
            }
            sent = slot.sent() => {
                if !sent {
                    return End::Gone;
                }
            }
            Ok(()) = routes.changed() => {
                let now: Vec<DirectRoute> = routes.borrow_and_update().clone();
                let _ = scheduler.enqueue_control(&make_routes_frame(&now));
            }
            Some(answer) = answers.recv() => {
                if let Some(end) = revoked() {
                    return end;
                }
                let Answer::Ready(answer) = answer else {
                    return CALL_FAILED;
                };
                if !enqueue(&mut scheduler, &answer) {
                    return TOO_LARGE;
                }
            }
            event = events.recv() => {
                let event = match event {
                    Ok(event) => event,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return End::Gone,
                };
                let Some(ForPhone(event)) = shared.bridge.event(&event) else {
                    continue;
                };
                if let Some(end) = revoked() {
                    return end;
                }
                if !enqueue(&mut scheduler, &json!({ "kind": "event", "event": event })) {
                    return TOO_LARGE;
                }
            }
            message = source.next_msg() => {
                let frame = match message {
                    Some(SessionInbound::Binary(frame)) => frame,
                    Some(SessionInbound::Ping(payload)) => {
                        pong = Some(payload);
                        continue;
                    }
                    Some(SessionInbound::Pong) => continue,
                    Some(SessionInbound::Text(_) | SessionInbound::Unexpected) => {
                        return End::Close(1002, "expected_binary");
                    }
                    None => return End::Gone,
                };
                if let Some(end) = revoked() {
                    return end;
                }
                if let RateLimitResult::Limited { .. } =
                    shared.limiters.consume_authenticated_frame(&phone, FRAME_COST)
                {
                    return RATE_LIMITED;
                }
                let Ok(plaintext) = session.open_frame(&frame) else {
                    return End::Close(1008, "invalid_frame");
                };
                let message = match reassembler.feed_bytes(&plaintext) {
                    Ok(Reassembled::Pending) => continue,
                    Ok(Reassembled::Complete(message)) => message,
                    Err(_) => return INVALID_RPC,
                };
                if let RateLimitResult::Limited { .. } =
                    shared.limiters.consume_authenticated_frame(&phone, 1.0 - FRAME_COST)
                {
                    return RATE_LIMITED;
                }
                if let Some(ts) = parse_ping_frame(&message) {
                    let _ = scheduler.enqueue_control(&make_pong_frame(ts));
                    continue;
                }
                if let Some(ts) = parse_pong_frame(&message) {
                    heartbeat.on_pong(ts, Instant::now());
                    continue;
                }
                let Some((id, method, params)) = parse_rpc_request(&message) else {
                    return INVALID_RPC;
                };
                match shared.bridge.admit(phone_id, &method, params) {
                    Err(refusal) => {
                        if !enqueue(&mut scheduler, &answer(&id, &method, refusal)) {
                            return TOO_LARGE;
                        }
                    }
                    Ok(call) => {
                        let shared = Arc::clone(shared);
                        let phone = phone.clone();
                        let answers = answers_tx.clone();
                        let over = over.clone();
                        // A task of its own, so that a product that panics is noticed.
                        let call = tokio::spawn(async move {
                            run_call(&shared, &phone, &over, call).await
                        });
                        tokio::spawn(async move {
                            let _ = match call.await {
                                Ok(Some(result)) => {
                                    answers.send(Answer::Ready(answer(&id, &method, result))).await
                                }
                                Ok(None) => Ok(()),
                                Err(_) => answers.send(Answer::Failed).await,
                            };
                        });
                    }
                }
            }
        }
    }
}

fn answer(id: &Value, method: &str, ForPhone(result): ForPhone) -> Value {
    json!({ "kind": "rpc_result", "id": id, "method": method, "result": result })
}

/// The end of a call that the product ran.
enum Answer {
    Ready(Value),
    Failed,
}

/// `false` when the message is larger than a phone takes.
fn enqueue(scheduler: &mut DualPriorityScheduler, message: &Value) -> bool {
    serde_json::to_vec(message).is_ok_and(|bytes| scheduler.enqueue_auto(bytes).is_ok())
}

/// `None` when the phone was revoked, or its session ended, before the call ran or before its result
/// could be shown. A write that has started always ends.
async fn run_call(
    shared: &SharedState,
    phone: &str,
    over: &Over,
    call: AdmittedCall,
) -> Option<ForPhone> {
    if shared.is_revoked(phone) || over.is_over() {
        return None;
    }
    let result = match call.access {
        Access::Read => call.run.await,
        Access::Write => shared
            .coordinator
            .run_write(phone, || async {
                // The write may have waited for another one, and the session ended meanwhile.
                if over.is_over() {
                    return None;
                }
                Some(call.run.await)
            })
            .await
            .ok()??,
    };
    (!shared.is_revoked(phone)).then_some(result)
}

/// Returns when the service turns this way in off, also when the service itself is gone.
pub(crate) async fn stopped(shutdown: &mut watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|stop| *stop).await;
}

fn parse_rpc_request(value: &Value) -> Option<(Value, String, Value)> {
    let obj = value.as_object()?;
    if obj.get("kind")?.as_str()? != "rpc" {
        return None;
    }
    let method = obj.get("method")?.as_str()?;
    if method.is_empty() || method.len() > REQUEST_ID_MAX_LEN {
        return None;
    }
    let id = match obj.get("id")? {
        Value::String(s) if !s.is_empty() && s.len() <= REQUEST_ID_MAX_LEN => {
            Value::String(s.clone())
        }
        Value::Number(n) if n.is_i64() || n.is_u64() => Value::Number(n.clone()),
        Value::Null
        | Value::Bool(_)
        | Value::Number(_)
        | Value::String(_)
        | Value::Array(_)
        | Value::Object(_) => {
            return None;
        }
    };
    let params = obj.get("params").cloned().unwrap_or(Value::Null);
    Some((id, method.to_owned(), params))
}

fn claimed_phone_id(text: &str) -> Option<String> {
    let value: Value = serde_json::from_str(text).ok()?;
    let obj = value.as_object()?;
    if obj.get("type")?.as_str()? != "client_hello" {
        return None;
    }
    let raw = obj.get("phoneId")?.as_str()?;
    is_valid_phone_id(raw).then(|| raw.to_owned())
}
