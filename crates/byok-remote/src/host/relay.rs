//! The connection from the host out to a relay room.
//!
//! The relay forwards pairing bodies and sealed frames, and holds no key that opens them.
//!
//! Close code `4000` says that another computer with the same identity took the room. The host then
//! waits for `MobileRemoteService::resume_relay`: if both reconnected, they would take the room from
//! each other forever.

use std::collections::HashMap;
use std::future::Future;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use byok_relay_wire::{
    AuthError, CLOSE_CODE_SUPERSEDED, CLOSE_CODE_UNAUTHORIZED_HOST, CLOSE_REASON_UNAUTHORIZED_HOST,
    FrameKind, HostHello, HostReady, HostToRelayMessage, PushWakeTarget, RELAY_PROTOCOL_VERSION,
    RelayToHostMessage, decode_base64url, encode_base64url, host_ws_url, room_url, sign_host_hello,
    validate_instance_id,
};
use byok_wire::direct_channel::HostKeys;
use byok_wire::hpke::P256PrivateKey;
use futures_util::stream::SplitSink;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
    connect_async_with_config,
};
use url::Url;
use uuid::Uuid;

use super::rate_limit::RateLimitResult;
use super::service::{ListenerError, PairAnswer, SharedState, WsCountGuard};
use super::session::{SessionInbound, SessionSink, SessionSource, run_host_session, stopped};
use crate::client::webpki_tls_config;
use crate::scheduler::{HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT, HeartbeatTracker};
use crate::transport::FrameSink;

/// For the connection, the hello and the answer to it together.
const RELAY_OPEN_TIMEOUT: Duration = Duration::from_secs(20);
/// For one message to the relay. A connection that takes longer is dead.
const RELAY_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const RELAY_RECONNECT_MIN: Duration = Duration::from_millis(200);
const RELAY_RECONNECT_MAX: Duration = Duration::from_secs(5);
const RELAY_OUTBOUND_QUEUE: usize = 256;
/// What may wait for one phone's session: more than the chunks of its largest message.
const RELAY_PHONE_INBOUND_BYTES: usize = 4 * 1024 * 1024;
/// Counted for each frame on top of its data, so that empty ones are not free.
const RELAY_FRAME_OVERHEAD_BYTES: usize = 64;
/// Far above what a phone may send, see `Room::inbound`. A message above this one ends the connection of
/// all phones, so a relay must not be able to forward one: 4 MiB of a phone grow to 24 MiB in JSON.
const RELAY_MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

/// Observable lifecycle state of the outbound Host Relay connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelayConnectionState {
    Disabled,
    Connecting,
    Connected { room_url: String },
    Superseded,
    Offline { reason: String },
}

/// Configuration for connecting `MobileRemoteService` to a relay.
#[derive(Clone)]
pub struct RelayConfig {
    /// Base URL (`https://relay.example`, or `http://127.0.0.1:<port>` when `allow_loopback_relay`).
    pub relay_base_url: String,
    /// Host P-256 signing private key matching `HostKeys::identity().signing_key()`.
    pub host_sign_key: P256PrivateKey,
    /// Optional explicit instance ID (`1..=64` printable non-whitespace ASCII chars).
    pub instance_id: Option<String>,
    /// Permits `http://127.0.0.1:<port>` / `ws://127.0.0.1:<port>` relays for tests only.
    pub allow_loopback_relay: bool,
    /// Optional keyless wake registration target sent after `host_ready`.
    pub wake_target: Option<PushWakeTarget>,
    /// Encrypted-channel heartbeat interval (defaults to `20s`).
    pub heartbeat_interval: Duration,
    /// Encrypted-channel heartbeat timeout (defaults to `10s`).
    pub heartbeat_timeout: Duration,
}

impl std::fmt::Debug for RelayConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RelayConfig")
            .field("relay_base_url", &self.relay_base_url)
            .field("instance_id", &self.instance_id)
            .field("allow_loopback_relay", &self.allow_loopback_relay)
            .field("has_wake_target", &self.wake_target.is_some())
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field("heartbeat_timeout", &self.heartbeat_timeout)
            .finish_non_exhaustive()
    }
}

impl RelayConfig {
    pub fn new(relay_base_url: impl Into<String>, host_sign_key: P256PrivateKey) -> Self {
        Self {
            relay_base_url: relay_base_url.into(),
            host_sign_key,
            instance_id: None,
            allow_loopback_relay: false,
            wake_target: None,
            heartbeat_interval: HEARTBEAT_INTERVAL,
            heartbeat_timeout: HEARTBEAT_TIMEOUT,
        }
    }
}

/// Errors produced when validating Relay URLs or signing `HostHello` messages.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RelayError {
    /// Without the URL, which can hold a password.
    #[error("invalid relay base URL")]
    InvalidUrl,
    #[error("host signing key does not match HostKeys identity")]
    SigningKeyMismatch,
    #[error("invalid instanceId (must be 1..=64 printable non-whitespace ASCII chars)")]
    InvalidInstanceId,
    #[error("host authentication error: {0}")]
    Auth(#[from] AuthError),
}

/// Builds and signs a byte-exact [`HostHello`] using `HostKeys` and its matching signing scalar.
pub fn build_host_hello(
    host_keys: &HostKeys,
    host_sign_key: &P256PrivateKey,
    instance_id: &str,
    timestamp_ms: u64,
) -> Result<HostHello, RelayError> {
    let identity = host_keys.identity();
    if host_sign_key.public_key() != *identity.signing_key() {
        return Err(RelayError::SigningKeyMismatch);
    }
    if validate_instance_id(instance_id).is_err() {
        return Err(RelayError::InvalidInstanceId);
    }
    let raw_scalar = host_sign_key.to_bytes();
    let kem_sec1 = identity.kem_key().to_bytes();
    let hello = sign_host_hello(&raw_scalar, &kem_sec1, instance_id, timestamp_ms)?;
    Ok(hello)
}

/// Resolves a Relay base URL into `(host_ws_url, room_http_url)`.
///
/// Production relays require `https://` / `wss://`. Cleartext `http://127.0.0.1:<port>` /
/// `ws://127.0.0.1:<port>` is accepted only when `allow_loopback_relay` is `true`.
pub fn relay_room_urls(
    base_url: &str,
    host_key_id: &str,
    allow_loopback_relay: bool,
) -> Result<(String, String), RelayError> {
    let trimmed = base_url.trim();
    let parsed = Url::parse(trimmed).map_err(|_| RelayError::InvalidUrl)?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(RelayError::InvalidUrl);
    }
    let host = parsed.host_str().ok_or(RelayError::InvalidUrl)?;
    let is_loopback = host
        .parse::<Ipv4Addr>()
        .is_ok_and(|ip| ip == Ipv4Addr::LOCALHOST);
    let http_scheme = match parsed.scheme() {
        "https" | "wss" => "https",
        "http" | "ws" if allow_loopback_relay && is_loopback && parsed.port().is_some() => "http",
        _ => return Err(RelayError::InvalidUrl),
    };
    let authority = match parsed.port() {
        Some(p) => format!("{host}:{p}"),
        None => host.to_owned(),
    };
    let base_path = parsed.path().trim_end_matches('/');
    let normalized_base = format!("{http_scheme}://{authority}{base_path}");
    let room_http = room_url(&normalized_base, host_key_id).map_err(|_| RelayError::InvalidUrl)?;
    let host_ws = host_ws_url(&normalized_base, host_key_id).map_err(|_| RelayError::InvalidUrl)?;
    Ok((host_ws, room_http))
}

#[derive(Clone, Debug)]
pub(crate) enum RelayCmd {
    Resume,
    Stop,
}

pub(crate) struct RelayHandle {
    pub(crate) cmd_tx: mpsc::UnboundedSender<RelayCmd>,
    pub(crate) task: tokio::task::JoinHandle<()>,
}

pub(crate) fn spawn_relay_supervisor(
    shared: Arc<SharedState>,
    config: RelayConfig,
    state_tx: watch::Sender<RelayConnectionState>,
) -> Result<RelayHandle, ListenerError> {
    let host_key_id = shared.host_keys.identity().id().to_string();
    let (host_ws_url, room_http_url) = relay_room_urls(
        &config.relay_base_url,
        &host_key_id,
        config.allow_loopback_relay,
    )
    .map_err(|e| ListenerError::InvalidPairing(e.to_string()))?;

    if config.host_sign_key.public_key() != *shared.host_keys.identity().signing_key() {
        return Err(ListenerError::InvalidPairing(
            RelayError::SigningKeyMismatch.to_string(),
        ));
    }
    let instance_id = config
        .instance_id
        .clone()
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    if validate_instance_id(&instance_id).is_err() {
        return Err(ListenerError::InvalidPairing(
            RelayError::InvalidInstanceId.to_string(),
        ));
    }

    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<RelayCmd>();
    state_tx.send_replace(RelayConnectionState::Connecting);
    let task = tokio::spawn(async move {
        let mut backoff = RELAY_RECONNECT_MIN;
        loop {
            state_tx.send_replace(RelayConnectionState::Connecting);
            let outcome = run_single_relay_connection(
                &shared,
                &config,
                &host_ws_url,
                &room_http_url,
                &host_key_id,
                &instance_id,
                &state_tx,
                &mut cmd_rx,
            )
            .await;

            match outcome {
                ConnOutcome::Stopped => {
                    state_tx.send_replace(RelayConnectionState::Disabled);
                    break;
                }
                ConnOutcome::Superseded => {
                    state_tx.send_replace(RelayConnectionState::Superseded);
                    backoff = RELAY_RECONNECT_MIN;
                    // Standby with zero auto-reconnect until explicit `resume_relay()`.
                    if !wait_for_resume(&mut cmd_rx).await {
                        state_tx.send_replace(RelayConnectionState::Disabled);
                        break;
                    }
                }
                ConnOutcome::Unauthorized => {
                    state_tx.send_replace(RelayConnectionState::Offline {
                        reason: CLOSE_REASON_UNAUTHORIZED_HOST.to_owned(),
                    });
                    if !wait_for_resume(&mut cmd_rx).await {
                        state_tx.send_replace(RelayConnectionState::Disabled);
                        break;
                    }
                }
                ConnOutcome::Disconnected {
                    reason,
                    was_connected,
                } => {
                    if was_connected {
                        backoff = RELAY_RECONNECT_MIN;
                    }
                    state_tx.send_replace(RelayConnectionState::Offline { reason });
                    let sleep_for = backoff;
                    backoff = (backoff * 2).min(RELAY_RECONNECT_MAX);
                    tokio::select! {
                        cmd = cmd_rx.recv() => match cmd {
                            Some(RelayCmd::Resume) => {
                                backoff = RELAY_RECONNECT_MIN;
                            }
                            Some(RelayCmd::Stop) | None => {
                                state_tx.send_replace(RelayConnectionState::Disabled);
                                break;
                            }
                        },
                        _ = tokio::time::sleep(sleep_for) => {}
                    }
                }
            }
        }
    });

    Ok(RelayHandle { cmd_tx, task })
}

async fn wait_for_resume(cmd_rx: &mut mpsc::UnboundedReceiver<RelayCmd>) -> bool {
    matches!(cmd_rx.recv().await, Some(RelayCmd::Resume))
}

enum ConnOutcome {
    Stopped,
    Superseded,
    Unauthorized,
    Disconnected { reason: String, was_connected: bool },
}

impl ConnOutcome {
    fn never(reason: impl ToString) -> Self {
        Self::Disconnected {
            reason: reason.to_string(),
            was_connected: false,
        }
    }

    fn lost(reason: impl ToString) -> Self {
        Self::Disconnected {
            reason: reason.to_string(),
            was_connected: true,
        }
    }
}

/// The phones in the room. The number tells apart two connections that the relay gave one id.
#[derive(Default)]
struct Phones {
    next: AtomicU64,
    open: Mutex<HashMap<String, Phone>>,
}

type Queued = (SessionInbound, OwnedSemaphorePermit);

#[derive(Clone)]
struct Phone {
    number: u64,
    inbound: mpsc::UnboundedSender<Queued>,
    /// The bytes that may still wait in `inbound`.
    room: Arc<Semaphore>,
}

impl Phones {
    /// `None` when the id is in use.
    fn open(&self, conn_id: &str) -> Option<(u64, mpsc::UnboundedReceiver<Queued>)> {
        let mut open = self.open.lock();
        if open.contains_key(conn_id) {
            return None;
        }
        let number = self.next.fetch_add(1, Ordering::Relaxed);
        let (inbound, receiver) = mpsc::unbounded_channel();
        let phone = Phone {
            number,
            inbound,
            room: Arc::new(Semaphore::new(RELAY_PHONE_INBOUND_BYTES)),
        };
        open.insert(conn_id.to_owned(), phone);
        Some((number, receiver))
    }

    /// Whether this very connection was still open.
    fn close(&self, conn_id: &str, number: u64) -> bool {
        let mut open = self.open.lock();
        let ours = open
            .get(conn_id)
            .is_some_and(|phone| phone.number == number);
        if ours {
            open.remove(conn_id);
        }
        ours
    }
}

/// A message to the relay, and who waits until it is written.
struct Outbound {
    message: HostToRelayMessage,
    written: Option<oneshot::Sender<()>>,
}

/// Ends when the entry of the phone leaves the map and the last sender with it.
struct RelayPhoneStream(mpsc::UnboundedReceiver<Queued>);

#[async_trait]
impl SessionSource for RelayPhoneStream {
    async fn next_msg(&mut self) -> Option<SessionInbound> {
        self.0.recv().await.map(|(message, _)| message)
    }
}

struct RelayPhoneSink {
    conn_id: String,
    number: u64,
    outbound_tx: mpsc::Sender<Outbound>,
    phones: Arc<Phones>,
}

impl RelayPhoneSink {
    /// Returns when the message is written, not when it waits in the queue. Otherwise frames of a
    /// phone would leave after its revocation, and one phone could fill the queue of all.
    async fn send(&self, message: HostToRelayMessage) -> bool {
        let (written, done) = oneshot::channel();
        let outbound = Outbound {
            message,
            written: Some(written),
        };
        self.outbound_tx.send(outbound).await.is_ok() && done.await.is_ok()
    }

    async fn send_frame(&self, kind: FrameKind, data: String) -> bool {
        let conn_id = self.conn_id.clone();
        self.send(HostToRelayMessage::Frame {
            conn_id,
            kind,
            data,
        })
        .await
    }
}

impl Drop for RelayPhoneSink {
    fn drop(&mut self) {
        if self.phones.close(&self.conn_id, self.number) {
            let _ = self.outbound_tx.try_send(Outbound {
                message: phone_close(&self.conn_id, 1001, "session_ended"),
                written: None,
            });
        }
    }
}

#[async_trait]
impl FrameSink for RelayPhoneSink {
    async fn send_binary(&mut self, bytes: Vec<u8>) -> bool {
        self.send_frame(FrameKind::Binary, encode_base64url(&bytes))
            .await
    }

    /// The relay answers the pings of the phone's socket itself.
    async fn send_pong(&mut self, _bytes: Vec<u8>) -> bool {
        true
    }
}

#[async_trait]
impl SessionSink for RelayPhoneSink {
    async fn send_text(&mut self, text: String) -> bool {
        self.send_frame(FrameKind::Text, text).await
    }

    async fn close_with(&mut self, code: u16, reason: &'static str) {
        if self.phones.close(&self.conn_id, self.number) {
            self.send(phone_close(&self.conn_id, code, reason)).await;
        }
    }
}

type RelaySocket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type RelayWriter = SplitSink<RelaySocket, WsMessage>;

/// `None` when the user turned the relay off. A `Resume` changes nothing while the connection opens.
async fn or_stopped<T>(
    cmd_rx: &mut mpsc::UnboundedReceiver<RelayCmd>,
    work: impl Future<Output = T>,
) -> Option<T> {
    tokio::pin!(work);
    loop {
        tokio::select! {
            biased;
            cmd = cmd_rx.recv() => match cmd {
                Some(RelayCmd::Stop) | None => return None,
                Some(RelayCmd::Resume) => {}
            },
            done = &mut work => return Some(done),
        }
    }
}

/// Connects and proves to the relay that this host owns the room.
async fn open_room(
    shared: &SharedState,
    config: &RelayConfig,
    host_ws_url: &str,
    host_key_id: &str,
    instance_id: &str,
) -> Result<RelaySocket, ConnOutcome> {
    let limits = WebSocketConfig::default()
        .max_message_size(Some(RELAY_MAX_MESSAGE_BYTES))
        .max_frame_size(Some(RELAY_MAX_MESSAGE_BYTES));
    let (mut socket, _) = if host_ws_url.starts_with("wss://") {
        let tls = webpki_tls_config().map_err(ConnOutcome::never)?;
        connect_async_tls_with_config(
            host_ws_url,
            Some(limits),
            false,
            Some(Connector::Rustls(tls)),
        )
        .await
    } else {
        connect_async_with_config(host_ws_url, Some(limits), false).await
    }
    .map_err(ConnOutcome::never)?;

    let hello = build_host_hello(
        &shared.host_keys,
        &config.host_sign_key,
        instance_id,
        (shared.config.now)(),
    )
    .map_err(ConnOutcome::never)?;
    let hello = serde_json::to_string(&hello)
        .map_err(|_| ConnOutcome::never("host_hello_serialize_failed"))?;
    socket
        .send(WsMessage::Text(hello.into()))
        .await
        .map_err(ConnOutcome::never)?;

    match socket.next().await {
        Some(Ok(WsMessage::Text(text))) => match serde_json::from_str::<HostReady>(text.as_str()) {
            Ok(ready)
                if ready.version == RELAY_PROTOCOL_VERSION && ready.host_key_id == host_key_id =>
            {
                Ok(socket)
            }
            Ok(_) | Err(_) => Err(ConnOutcome::never("invalid_host_ready")),
        },
        Some(Ok(WsMessage::Close(frame))) => Err(classify_close_frame(frame.as_ref(), false)),
        Some(Ok(_)) => Err(ConnOutcome::never("unexpected_pre_ready_frame")),
        Some(Err(error)) => Err(ConnOutcome::never(error)),
        None => Err(ConnOutcome::never("closed_before_ready")),
    }
}

async fn write(writer: &mut RelayWriter, message: WsMessage) -> Result<(), ConnOutcome> {
    match tokio::time::timeout(RELAY_WRITE_TIMEOUT, writer.send(message)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(ConnOutcome::lost(error)),
        Err(_) => Err(ConnOutcome::lost("relay_write_timeout")),
    }
}

async fn write_json(
    writer: &mut RelayWriter,
    message: &HostToRelayMessage,
) -> Result<(), ConnOutcome> {
    match serde_json::to_string(message) {
        Ok(text) => write(writer, WsMessage::Text(text.into())).await,
        Err(error) => Err(ConnOutcome::lost(error)),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_single_relay_connection(
    shared: &Arc<SharedState>,
    config: &RelayConfig,
    host_ws_url: &str,
    room_http_url: &str,
    host_key_id: &str,
    instance_id: &str,
    state_tx: &watch::Sender<RelayConnectionState>,
    cmd_rx: &mut mpsc::UnboundedReceiver<RelayCmd>,
) -> ConnOutcome {
    let opening = open_room(shared, config, host_ws_url, host_key_id, instance_id);
    let opening = tokio::time::timeout(RELAY_OPEN_TIMEOUT, opening);
    let socket = match or_stopped(cmd_rx, opening).await {
        None => return ConnOutcome::Stopped,
        Some(Err(_)) => return ConnOutcome::never("relay_open_timeout"),
        Some(Ok(Err(outcome))) => return outcome,
        Some(Ok(Ok(socket))) => socket,
    };
    let (mut writer, mut reader) = socket.split();

    if let Some(target) = &config.wake_target {
        let register = HostToRelayMessage::WakeRegister {
            target: Some(target.clone()),
        };
        if let Err(outcome) = write_json(&mut writer, &register).await {
            return outcome;
        }
    }

    state_tx.send_replace(RelayConnectionState::Connected {
        room_url: room_http_url.to_owned(),
    });

    let (outbound_tx, mut outbound_rx) = mpsc::channel::<Outbound>(RELAY_OUTBOUND_QUEUE);
    let room = Room {
        shared: Arc::clone(shared),
        heartbeat: (config.heartbeat_interval, config.heartbeat_timeout),
        outbound_tx,
        phones: Arc::default(),
        // Dropping it also ends the sessions, when this task is aborted.
        shutdown: watch::channel(false).0,
    };
    let mut ping_interval = tokio::time::interval(HEARTBEAT_INTERVAL);
    ping_interval.tick().await;

    let outcome = loop {
        // This loop alone empties the outbound queue, so it never waits for a place in it: its own
        // answers go straight to the socket.
        let written = tokio::select! {
            cmd = cmd_rx.recv() => match cmd {
                Some(RelayCmd::Stop) | None => break ConnOutcome::Stopped,
                Some(RelayCmd::Resume) => Ok(()),
            },
            Some(outbound) = outbound_rx.recv() => {
                // The session gave up on this frame: it ended, or its phone is revoked.
                if outbound.written.as_ref().is_some_and(oneshot::Sender::is_closed) {
                    continue;
                }
                let written = write_json(&mut writer, &outbound.message).await;
                if let (Ok(()), Some(waiting)) = (&written, outbound.written) {
                    let _ = waiting.send(());
                }
                written
            }
            _ = ping_interval.tick() => {
                let ping = HostToRelayMessage::Ping { ts: (shared.config.now)() };
                write_json(&mut writer, &ping).await
            }
            incoming = reader.next() => match incoming {
                Some(Ok(WsMessage::Text(text))) => {
                    let answer = serde_json::from_str::<RelayToHostMessage>(text.as_str())
                        .ok()
                        .and_then(|message| room.receive(message));
                    match answer {
                        Some(answer) => write_json(&mut writer, &answer).await,
                        None => Ok(()),
                    }
                }
                Some(Ok(WsMessage::Ping(payload))) => {
                    write(&mut writer, WsMessage::Pong(payload)).await
                }
                Some(Ok(WsMessage::Pong(_) | WsMessage::Binary(_) | WsMessage::Frame(_))) => Ok(()),
                Some(Ok(WsMessage::Close(frame))) => {
                    break classify_close_frame(frame.as_ref(), true);
                }
                Some(Err(error)) => break ConnOutcome::lost(error),
                None => break ConnOutcome::lost("relay_eof"),
            },
        };
        if let Err(outcome) = written {
            break outcome;
        }
    };

    room.shutdown.send_replace(true);
    if matches!(outcome, ConnOutcome::Stopped) {
        let _ = tokio::time::timeout(Duration::from_secs(1), writer.close()).await;
    }
    outcome
}

fn classify_close_frame(
    frame: Option<&tokio_tungstenite::tungstenite::protocol::CloseFrame>,
    was_connected: bool,
) -> ConnOutcome {
    let Some(frame) = frame else {
        return ConnOutcome::Disconnected {
            reason: "relay_closed".to_owned(),
            was_connected,
        };
    };
    let code: u16 = frame.code.into();
    match code {
        CLOSE_CODE_SUPERSEDED => ConnOutcome::Superseded,
        CLOSE_CODE_UNAUTHORIZED_HOST => ConnOutcome::Unauthorized,
        _ => ConnOutcome::Disconnected {
            reason: if frame.reason.is_empty() {
                format!("close_{code}")
            } else {
                frame.reason.to_string()
            },
            was_connected,
        },
    }
}

/// One connection to the relay, as long as it lasts.
struct Room {
    shared: Arc<SharedState>,
    heartbeat: (Duration, Duration),
    outbound_tx: mpsc::Sender<Outbound>,
    phones: Arc<Phones>,
    shutdown: watch::Sender<bool>,
}

impl Room {
    /// Never waits. The answer is for the caller to write.
    fn receive(&self, message: RelayToHostMessage) -> Option<HostToRelayMessage> {
        match message {
            RelayToHostMessage::Ping { ts } => Some(HostToRelayMessage::Pong { ts }),
            RelayToHostMessage::Pong { .. }
            | RelayToHostMessage::WakeAck { .. }
            | RelayToHostMessage::HostReady { .. } => None,
            RelayToHostMessage::PairRequest { req_id, body } => self.pair(req_id, body),
            RelayToHostMessage::PhoneOpen { conn_id } => self.open_phone(conn_id),
            RelayToHostMessage::Frame {
                conn_id,
                kind,
                data,
            } => {
                let phone = self.phones.open.lock().get(&conn_id).cloned();
                let phone = phone?;
                let bytes = data.len() + RELAY_FRAME_OVERHEAD_BYTES;
                let (code, reason) = match self.inbound(kind, data) {
                    Ok(message) => {
                        let place = u32::try_from(bytes)
                            .ok()
                            .and_then(|n| Arc::clone(&phone.room).try_acquire_many_owned(n).ok());
                        match place.map(|place| phone.inbound.send((message, place))) {
                            Some(Ok(())) => return None,
                            Some(Err(_)) => (1001, "session_ended"),
                            None => (4429, "rate_limit_exceeded"),
                        }
                    }
                    Err(refused) => refused,
                };
                self.phones.close(&conn_id, phone.number);
                Some(phone_close(&conn_id, code, reason))
            }
            RelayToHostMessage::PhoneClose { conn_id, .. } => {
                self.phones.open.lock().remove(&conn_id);
                None
            }
        }
    }

    /// The same limit as on the other ways in. It also stands before the handshake.
    fn inbound(
        &self,
        kind: FrameKind,
        data: String,
    ) -> Result<SessionInbound, (u16, &'static str)> {
        const TOO_LARGE: (u16, &str) = (1009, "message_too_large");
        let limit = self.shared.config.max_ws_message_bytes;
        match kind {
            FrameKind::Text if data.len() > limit => Err(TOO_LARGE),
            FrameKind::Text => Ok(SessionInbound::Text(data)),
            FrameKind::Binary if data.len() > limit.saturating_mul(2) => Err(TOO_LARGE),
            FrameKind::Binary => match decode_base64url(&data) {
                Ok(bytes) if bytes.len() > limit => Err(TOO_LARGE),
                Ok(bytes) => Ok(SessionInbound::Binary(bytes)),
                Err(_) => Err((1002, "invalid_base64")),
            },
        }
    }

    fn pair(&self, req_id: String, body: String) -> Option<HostToRelayMessage> {
        let refused = if body.len() > self.shared.config.max_pair_body_bytes {
            Err(PairAnswer::refused(413, "payload_too_large"))
        } else {
            self.shared.admit_pairing()
        };
        if let Err(answer) = refused {
            return Some(pair_response(req_id, answer));
        }
        // It may wait for a write of the same phone, and it writes a file.
        let shared = Arc::clone(&self.shared);
        let outbound_tx = self.outbound_tx.clone();
        let mut shutdown = self.shutdown.subscribe();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                () = stopped(&mut shutdown) => {}
                answer = shared.redeem_pairing(&body) => {
                    let outbound = Outbound {
                        message: pair_response(req_id, answer),
                        written: None,
                    };
                    let _ = outbound_tx.send(outbound).await;
                }
            }
        });
        None
    }

    fn open_phone(&self, conn_id: String) -> Option<HostToRelayMessage> {
        if conn_id.is_empty() || conn_id.len() > 128 {
            return None;
        }
        let admitted = match self.shared.limiters.consume_handshake_upgrade() {
            RateLimitResult::Allowed => WsCountGuard::try_acquire(&self.shared),
            RateLimitResult::Limited { .. } => None,
        };
        let Some(count) = admitted else {
            return Some(phone_close(&conn_id, 4429, "rate_limit_exceeded"));
        };
        let (number, inbound) = self.phones.open(&conn_id)?;
        let sink = RelayPhoneSink {
            conn_id,
            number,
            outbound_tx: self.outbound_tx.clone(),
            phones: Arc::clone(&self.phones),
        };
        tokio::spawn(run_host_session(
            sink,
            RelayPhoneStream(inbound),
            Arc::clone(&self.shared),
            count,
            self.shutdown.subscribe(),
            HeartbeatTracker::new(self.heartbeat.0, self.heartbeat.1),
        ));
        None
    }
}

fn pair_response(req_id: String, answer: PairAnswer) -> HostToRelayMessage {
    HostToRelayMessage::PairResponse {
        req_id,
        status: answer.status,
        retry_after_secs: answer.retry_after_secs,
        body: answer.body,
    }
}

fn phone_close(conn_id: &str, code: u16, reason: &str) -> HostToRelayMessage {
    HostToRelayMessage::PhoneClose {
        conn_id: conn_id.to_owned(),
        code,
        reason: reason.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HostKeyMaterial;
    use byok_relay_wire::verify_host_hello;

    async fn waits(work: impl Future<Output = bool>) -> bool {
        tokio::time::timeout(Duration::ZERO, work).await.is_err()
    }

    /// Otherwise the frames in the queue would leave after a revocation has returned.
    #[tokio::test]
    async fn a_frame_is_sent_when_it_is_written_and_dropped_with_its_session() {
        let (outbound_tx, mut queue) = mpsc::channel(8);
        let phones = Arc::<Phones>::default();
        let (number, _inbound) = phones.open("c1").expect("a new phone");
        let mut sink = RelayPhoneSink {
            conn_id: "c1".to_owned(),
            number,
            outbound_tx,
            phones,
        };
        {
            let sending = sink.send_binary(vec![1]);
            tokio::pin!(sending);
            assert!(waits(sending.as_mut()).await);
            let written = queue.recv().await.expect("a frame").written;
            assert!(waits(sending.as_mut()).await);
            written
                .expect("a waiting session")
                .send(())
                .expect("it waits");
            assert!(sending.await);
        }
        {
            let sending = sink.send_binary(vec![2]);
            tokio::pin!(sending);
            assert!(waits(sending.as_mut()).await);
        }
        let abandoned = queue.recv().await.expect("a frame").written;
        assert!(abandoned.expect("a sender").is_closed());
        drop(sink);
        assert!(matches!(
            queue.recv().await.expect("a goodbye").message,
            HostToRelayMessage::PhoneClose { .. }
        ));
    }

    /// `byok-relay-wire` computes the id of a host itself. Here it must accept the id that `byok-wire`
    /// puts into the QR code.
    #[test]
    fn a_relay_accepts_the_host_id_of_the_direct_channel() {
        let (_, sign_key, host_keys) = HostKeyMaterial::generate().expect("keys");
        let host_key_id = host_keys.identity().id().to_string();
        assert_eq!(host_key_id.len(), 43);
        assert!(!host_key_id.contains('='));

        let now = 1_798_190_000_000u64;
        let hello = build_host_hello(&host_keys, &sign_key, "desk-instance-1", now).expect("valid");
        assert!(verify_host_hello(&hello, &host_key_id, now + 300_000).is_ok());
        assert_eq!(
            verify_host_hello(&hello, &host_key_id, now + 300_001),
            Err(AuthError::ClockSkewExceeded)
        );
        assert_eq!(
            verify_host_hello(&hello, "wrong-host-id", now),
            Err(AuthError::InvalidHostKeyId)
        );

        let other_sign = P256PrivateKey::generate(&mut crate::rng());
        assert_eq!(
            build_host_hello(&host_keys, &other_sign, "inst-1", now),
            Err(RelayError::SigningKeyMismatch)
        );

        // Relay base URL checks.
        assert!(relay_room_urls("http://relay.example", &host_key_id, true).is_err());
        assert!(relay_room_urls("http://127.0.0.1:8787", &host_key_id, false).is_err());
        let (ws, http) =
            relay_room_urls("http://127.0.0.1:8787/", &host_key_id, true).expect("valid");
        assert_eq!(
            ws,
            format!("ws://127.0.0.1:8787/relay/v1/room/{host_key_id}/host")
        );
        assert_eq!(
            http,
            format!("http://127.0.0.1:8787/relay/v1/room/{host_key_id}")
        );
        let (wss, https) =
            relay_room_urls("https://relay.example", &host_key_id, false).expect("valid");
        assert_eq!(
            wss,
            format!("wss://relay.example/relay/v1/room/{host_key_id}/host")
        );
        assert_eq!(
            https,
            format!("https://relay.example/relay/v1/room/{host_key_id}")
        );
    }
}
