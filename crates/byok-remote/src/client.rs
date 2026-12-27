//! The phone's side: pairing, the stored pairing, and one encrypted session with a host.
//!
//! Only a signed notice of the host means that the pairing is revoked. A `401` or `403` can come from
//! any proxy on the way, and a phone that believed it would delete a good pairing.

use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use byok_relay_wire::room_path;
use byok_wire::direct_channel::{
    PairedHost, PendingPairing, PhoneKeys, PhoneSession, QrPayload, ServerAnswer,
};
use byok_wire::hpke::P256PrivateKey;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use rustls::ClientConfig;
use rustls_pki_types::ServerName;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async, connect_async_tls_with_config,
};
use url::Url;
use zeroize::Zeroizing;

use crate::framing::{
    DEFAULT_MAX_HEAD_BYTES, DEFAULT_MAX_PAIR_BODY_BYTES, MOBILE_REMOTE_PAIR_PATH,
    MOBILE_REMOTE_WS_PATH, read_bounded_body, read_bounded_line,
};
use crate::rng;
use crate::routes::parse_routes_frame;
use crate::scheduler::{
    ChunkReassembler, DualPriorityScheduler, Reassembled, make_pong_frame, parse_ping_frame,
    parse_pong_frame,
};

pub(crate) type WsSink = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, WsMessage>;
pub(crate) type WsStream = SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>;

/// Target endpoint for a paired Host.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RemoteEndpoint {
    /// User-owned HTTPS/WSS tunnel (`wss://...` only; publicly trusted webpki TLS roots).
    Wss(Url),
    /// Explicit loopback `127.0.0.1` endpoint behind a local tunnel terminator or integration test.
    LoopbackWs { port: u16 },
    /// Explicit loopback Relay room (`http://127.0.0.1:<port>/relay/v1/room/<host_key_id>`) for tests.
    LoopbackRelay { port: u16, room_path: String },
}

impl RemoteEndpoint {
    /// Parses a `wss://` URL (or converts `https://` to `wss://`), rejecting cleartext schemes.
    pub fn from_wss_url(raw: &str) -> Result<Self, ClientError> {
        let mut parsed = Url::parse(raw).map_err(|_| ClientError::InvalidEndpoint)?;
        match parsed.scheme() {
            "wss" => {}
            "https" => {
                parsed
                    .set_scheme("wss")
                    .map_err(|()| ClientError::InvalidEndpoint)?;
            }
            _ => return Err(ClientError::InvalidEndpoint),
        }
        if parsed.host_str().is_none()
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return Err(ClientError::InvalidEndpoint);
        }
        Ok(Self::Wss(parsed))
    }

    pub fn ws_url(&self) -> String {
        match self {
            Self::Wss(url) => {
                let base = url.as_str().trim_end_matches('/');
                format!("{base}{MOBILE_REMOTE_WS_PATH}")
            }
            Self::LoopbackWs { port } => format!("ws://127.0.0.1:{port}{MOBILE_REMOTE_WS_PATH}"),
            Self::LoopbackRelay { port, room_path } => {
                format!("ws://127.0.0.1:{port}{room_path}{MOBILE_REMOTE_WS_PATH}")
            }
        }
    }

    fn pair_target(&self) -> PairTarget {
        match self {
            Self::Wss(url) => {
                let host = url.host_str().unwrap_or_default().to_owned();
                let port = url.port().unwrap_or(443);
                let base_path = url.path().trim_end_matches('/');
                PairTarget::Https {
                    host,
                    port,
                    path: format!("{base_path}{MOBILE_REMOTE_PAIR_PATH}"),
                }
            }
            Self::LoopbackWs { port } => PairTarget::LoopbackHttp {
                port: *port,
                path: MOBILE_REMOTE_PAIR_PATH.to_owned(),
            },
            Self::LoopbackRelay { port, room_path } => PairTarget::LoopbackHttp {
                port: *port,
                path: format!("{room_path}{MOBILE_REMOTE_PAIR_PATH}"),
            },
        }
    }
}

enum PairTarget {
    Https {
        host: String,
        port: u16,
        path: String,
    },
    LoopbackHttp {
        port: u16,
        path: String,
    },
}

/// Errors produced by pairing or encrypted WebSocket RPC calls.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// Without the input, which can hold a password or a QR code.
    #[error("Invalid remote endpoint (must be wss:// or https:// without credentials/query)")]
    InvalidEndpoint,
    #[error("Endpoint origin {actual} does not match pinned Host origin {expected}")]
    OriginMismatch { expected: String, actual: String },
    #[error("Stored mobile pairing data is corrupted: {0}")]
    StorageCorrupted(String),
    #[error("Direct-channel protocol error: {0}")]
    Protocol(#[from] byok_wire::direct_channel::Error),
    #[error("Pairing rejected with HTTP status {status}")]
    PairingHttpStatus { status: u16 },
    #[error("Phone pairing was revoked by the Host at {revoked_at_ms}")]
    Revoked { revoked_at_ms: u64 },
    #[error("WebSocket transport error: {0}")]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("Invalid JSON frame from Host: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Host connection closed")]
    Closed,
    #[error("Unexpected message from Host during handshake or RPC")]
    UnexpectedMessage,
}

/// Inbound message surfaced on a live [`PhoneClient`].
#[derive(Clone, Debug, PartialEq)]
pub enum PhoneInbound {
    /// Sanitized Host event pushed over the encrypted channel.
    Event(Value),
    /// Host-authenticated revocation notice (caller may delete stored pairing).
    Revoked { revoked_at_ms: u64 },
    /// Transport closed cleanly or dropped without an authenticated revocation notice.
    Closed,
}

/// For a pairing, and for a connection with its handshake.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

async fn within_timeout<T>(
    work: impl Future<Output = Result<T, ClientError>>,
) -> Result<T, ClientError> {
    tokio::time::timeout(CONNECT_TIMEOUT, work)
        .await
        .unwrap_or_else(|_| Err(io::Error::from(io::ErrorKind::TimedOut).into()))
}

/// Performs full QR pairing over HTTP(S) `POST /remote/v1/pair`.
///
/// Returns [`PairedHost`] ONLY after `PendingPairing::finish` verifies the Host-authenticated,
/// transcript-bound post-commit confirmation.
pub async fn pair_with_host(
    endpoint: &RemoteEndpoint,
    qr: &QrPayload,
    phone_keys: &PhoneKeys,
    phone_label: &str,
    now_ms: u64,
) -> Result<PairedHost, ClientError> {
    let (request_json, mut pending) =
        PendingPairing::start(qr, phone_keys, phone_label, now_ms, &mut rng())?;
    let (status, body) = within_timeout(post_json(&endpoint.pair_target(), &request_json)).await?;
    if status != 200 {
        return Err(ClientError::PairingHttpStatus { status });
    }
    let confirmation = String::from_utf8(body).map_err(|_| ClientError::UnexpectedMessage)?;
    let paired = pending.finish(&confirmation)?;
    Ok(paired)
}

/// One encrypted session that the caller drives: a call, or the next event.
///
/// It answers the heartbeat only while a call or [`Self::next_inbound`] runs. An app that stays
/// connected uses [`crate::connect_managed`].
pub struct PhoneClient {
    pub(crate) sink: WsSink,
    pub(crate) stream: WsStream,
    pub(crate) session: PhoneSession,
    pub(crate) reassembler: ChunkReassembler,
    next_id: u64,
    pending_events: VecDeque<Value>,
}

impl std::fmt::Debug for PhoneClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PhoneClient")
            .field("active", &self.session.is_active())
            .field("next_id", &self.next_id)
            .field("buffered_events", &self.pending_events.len())
            .finish()
    }
}

enum Received {
    Message(Value),
    Revoked(u64),
    Closed,
}

impl PhoneClient {
    /// Connects and completes the handshake.
    pub async fn connect(
        endpoint: &RemoteEndpoint,
        paired_host: &PairedHost,
        phone_keys: Arc<PhoneKeys>,
        include_signing_key: bool,
    ) -> Result<Self, ClientError> {
        within_timeout(Self::connect_ws_url(
            &endpoint.ws_url(),
            matches!(endpoint, RemoteEndpoint::Wss(_)),
            paired_host,
            phone_keys,
            include_signing_key,
        ))
        .await
    }

    pub(crate) async fn connect_ws_url(
        ws_url: &str,
        use_tls: bool,
        paired_host: &PairedHost,
        phone_keys: Arc<PhoneKeys>,
        include_signing_key: bool,
    ) -> Result<Self, ClientError> {
        let mut session = PhoneSession::new(paired_host, phone_keys)?;
        let (ws, _) = if use_tls {
            let connector = Connector::Rustls(webpki_tls_config()?);
            connect_async_tls_with_config(ws_url, None, false, Some(connector)).await?
        } else {
            connect_async(ws_url).await?
        };
        let (mut sink, mut stream) = ws.split();

        let challenge = next_text(&mut stream).await?;
        let hello = session.receive_challenge(&challenge, include_signing_key, &mut rng())?;
        sink.send(WsMessage::Text(hello.into())).await?;

        let answer = next_text(&mut stream).await?;
        let confirm = match session.receive_answer(&answer)? {
            ServerAnswer::Confirm(confirm) => confirm,
            ServerAnswer::Revoked { revoked_at_ms } => {
                return Err(ClientError::Revoked { revoked_at_ms });
            }
        };
        sink.send(WsMessage::Text(confirm.into())).await?;

        // The host can also revoke at this last step.
        let activation = next_text(&mut stream).await?;
        if session.receive_activation(&activation).is_err() {
            let revoked_at_ms = session.receive_revocation(&activation)?;
            return Err(ClientError::Revoked { revoked_at_ms });
        }

        Ok(Self {
            sink,
            stream,
            session,
            reassembler: ChunkReassembler::default(),
            next_id: 1,
            pending_events: VecDeque::new(),
        })
    }

    pub fn is_active(&self) -> bool {
        self.session.is_active()
    }

    /// Sends one call and waits for its result. Events that arrive meanwhile wait for
    /// [`Self::next_inbound`].
    pub async fn call(&mut self, method: &str, params: Value) -> Result<Value, ClientError> {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        self.send(&rpc_request(id, method, params)).await?;
        loop {
            let message = match self.receive().await? {
                Received::Message(message) => message,
                Received::Revoked(revoked_at_ms) => {
                    return Err(ClientError::Revoked { revoked_at_ms });
                }
                Received::Closed => return Err(ClientError::Closed),
            };
            match message.get("kind").and_then(Value::as_str) {
                Some("rpc_result") if message.get("id").and_then(Value::as_u64) == Some(id) => {
                    return Ok(member(&message, "result"));
                }
                // The caller of an earlier call gave up.
                Some("rpc_result") if self.is_stale(&message) => {}
                Some("event") => self.pending_events.push_back(member(&message, "event")),
                _ => return Err(ClientError::UnexpectedMessage),
            }
        }
    }

    /// The next event, or the end of the session.
    pub async fn next_inbound(&mut self) -> Result<PhoneInbound, ClientError> {
        if let Some(event) = self.pending_events.pop_front() {
            return Ok(PhoneInbound::Event(event));
        }
        loop {
            let message = match self.receive().await? {
                Received::Message(message) => message,
                Received::Revoked(revoked_at_ms) => {
                    return Ok(PhoneInbound::Revoked { revoked_at_ms });
                }
                Received::Closed => return Ok(PhoneInbound::Closed),
            };
            match message.get("kind").and_then(Value::as_str) {
                Some("event") => return Ok(PhoneInbound::Event(member(&message, "event"))),
                Some("rpc_result") if self.is_stale(&message) => {}
                _ => return Err(ClientError::UnexpectedMessage),
            }
        }
    }

    /// Whether this is the late answer to a call that nobody waits for.
    fn is_stale(&self, message: &Value) -> bool {
        message
            .get("id")
            .and_then(Value::as_u64)
            .is_some_and(|id| id < self.next_id)
    }

    /// Wipes session keys and closes the WebSocket transport.
    pub async fn close(mut self) {
        self.session.close();
        let _ = self.sink.close().await;
    }

    async fn send(&mut self, message: &Value) -> Result<(), ClientError> {
        let mut frames = DualPriorityScheduler::default();
        frames
            .enqueue_auto(serde_json::to_vec(message)?)
            .map_err(|_| ClientError::UnexpectedMessage)?;
        while let Some(frame) = frames.pop_next() {
            let sealed = self.session.seal_frame(&frame)?;
            self.sink.send(WsMessage::Binary(sealed.into())).await?;
        }
        Ok(())
    }

    /// The next message that is not a control frame.
    async fn receive(&mut self) -> Result<Received, ClientError> {
        loop {
            match self.stream.next().await {
                Some(Ok(WsMessage::Binary(frame))) => {
                    let plaintext = self.session.open_frame(&frame)?;
                    let message = match self
                        .reassembler
                        .feed_bytes(&plaintext)
                        .map_err(|_| ClientError::UnexpectedMessage)?
                    {
                        Reassembled::Pending => continue,
                        Reassembled::Complete(message) => message,
                    };
                    if let Some(ts) = parse_ping_frame(&message) {
                        self.send(&make_pong_frame(ts)).await?;
                    } else if parse_pong_frame(&message).is_none()
                        && parse_routes_frame(&message).is_none()
                    {
                        return Ok(Received::Message(message));
                    }
                }
                Some(Ok(WsMessage::Text(text))) => {
                    let revoked_at_ms = self.session.receive_revocation(text.as_str())?;
                    self.session.close();
                    return Ok(Received::Revoked(revoked_at_ms));
                }
                Some(Ok(WsMessage::Ping(payload))) => {
                    let _ = self.sink.send(WsMessage::Pong(payload)).await;
                }
                Some(Ok(WsMessage::Pong(_))) => {}
                Some(Ok(WsMessage::Close(_))) | None => {
                    self.session.close();
                    return Ok(Received::Closed);
                }
                Some(Ok(WsMessage::Frame(_))) => return Err(ClientError::UnexpectedMessage),
                Some(Err(error)) => {
                    self.session.close();
                    return Err(error.into());
                }
            }
        }
    }
}

async fn next_text(stream: &mut WsStream) -> Result<String, ClientError> {
    match stream.next().await {
        Some(Ok(WsMessage::Text(text))) => Ok(text.to_string()),
        Some(Ok(_)) => Err(ClientError::UnexpectedMessage),
        Some(Err(error)) => Err(error.into()),
        None => Err(ClientError::Closed),
    }
}

pub(crate) fn rpc_request(id: u64, method: &str, params: Value) -> Value {
    json!({ "kind": "rpc", "id": id, "method": method, "params": params })
}

pub(crate) fn member(message: &Value, name: &str) -> Value {
    message.get(name).cloned().unwrap_or(Value::Null)
}

/// Generates a fresh P-256 phone signing key and its derived [`PhoneKeys`].
pub fn generate_phone_keypair() -> (P256PrivateKey, Arc<PhoneKeys>) {
    let signing = P256PrivateKey::generate(&mut rng());
    let keys = Arc::new(PhoneKeys::new(signing.clone()));
    (signing, keys)
}

/// Canonicalizes an `https://` or `wss://` endpoint URL for exact paired-origin equality checks.
fn canonical_https_url(raw: &str) -> Result<String, ClientError> {
    let parsed = Url::parse(raw).map_err(|_| ClientError::InvalidEndpoint)?;
    if !matches!(parsed.scheme(), "https" | "wss")
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(ClientError::InvalidEndpoint);
    }
    let host = parsed.host_str().unwrap_or_default();
    let authority = match parsed.port() {
        Some(port) if port != 443 => format!("{host}:{port}"),
        _ => host.to_owned(),
    };
    let path = parsed.path().trim_end_matches('/');
    Ok(format!("https://{authority}{path}"))
}

fn parse_loopback_override(raw: &str, expected_host_key_id: &str) -> Option<RemoteEndpoint> {
    let parsed = Url::parse(raw).ok()?;
    if !matches!(parsed.scheme(), "http" | "ws")
        || parsed.host_str()? != "127.0.0.1"
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return None;
    }
    let port = parsed.port().filter(|p| *p > 0)?;
    let path = parsed.path().trim_end_matches('/');
    if path.is_empty() {
        return Some(RemoteEndpoint::LoopbackWs { port });
    }
    let expected_room = room_path(expected_host_key_id);
    if path == expected_room {
        return Some(RemoteEndpoint::LoopbackRelay {
            port,
            room_path: expected_room,
        });
    }
    None
}

fn resolve_endpoint_against_pinned(
    tunnel_input: Option<&str>,
    pinned_host_url: &str,
    pinned_host_key_id: &str,
    allow_loopback_override: bool,
) -> Result<RemoteEndpoint, ClientError> {
    let trimmed = tunnel_input.map(str::trim).filter(|s| !s.is_empty());
    let Some(raw) = trimmed else {
        return RemoteEndpoint::from_wss_url(pinned_host_url);
    };
    if let Some(loopback) = parse_loopback_override(raw, pinned_host_key_id) {
        if allow_loopback_override {
            return Ok(loopback);
        }
        return Err(ClientError::InvalidEndpoint);
    }
    let actual = canonical_https_url(raw)?;
    let expected = canonical_https_url(pinned_host_url)?;
    if actual != expected {
        return Err(ClientError::OriginMismatch { expected, actual });
    }
    RemoteEndpoint::from_wss_url(&actual)
}

/// Validates a user-entered tunnel URL against the pinned [`QrPayload`] origin before pairing.
///
/// Empty input uses `qr.host_url()`. A literal `http://127.0.0.1:<port>` / `ws://127.0.0.1:<port>`
/// or matching `http://127.0.0.1:<port>/relay/v1/room/<host_key_id>` override is accepted only when
/// `allow_loopback_override` is `true` (debug / test builds).
pub fn resolve_pairing_endpoint(
    tunnel_input: &str,
    qr: &QrPayload,
    allow_loopback_override: bool,
) -> Result<RemoteEndpoint, ClientError> {
    let host_key_id = qr.host().id().to_string();
    resolve_endpoint_against_pinned(
        Some(tunnel_input),
        qr.host_url(),
        &host_key_id,
        allow_loopback_override,
    )
}

/// Validates an optional transport override against an already paired [`PairedHost`] origin.
pub fn resolve_paired_endpoint(
    tunnel_override: Option<&str>,
    paired: &PairedHost,
    allow_loopback_override: bool,
) -> Result<RemoteEndpoint, ClientError> {
    let host_key_id = paired.host().id().to_string();
    resolve_endpoint_against_pinned(
        tunnel_override,
        paired.host_url(),
        &host_key_id,
        allow_loopback_override,
    )
}

/// Persisted mobile pairing record containing the phone's P-256 signing scalar, pinned host
/// metadata, and optional debug loopback endpoint override.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StoredPhonePairing {
    phone_signing_key_b64: String,
    paired_host: PairedHost,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    loopback_override: Option<String>,
}

impl std::fmt::Debug for StoredPhonePairing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoredPhonePairing")
            .field("host_url", &self.paired_host.host_url())
            .field("phone_id", &self.paired_host.phone_id())
            .field("loopback_override", &self.loopback_override.is_some())
            .finish_non_exhaustive()
    }
}

impl StoredPhonePairing {
    /// Builds a serializable pairing record from the phone signing key and verified [`PairedHost`].
    pub fn new(
        signing_key: &P256PrivateKey,
        paired_host: PairedHost,
        loopback_override: Option<String>,
    ) -> Self {
        let raw_key = signing_key.to_bytes();
        let phone_signing_key_b64 = STANDARD.encode(raw_key.as_slice());
        Self {
            phone_signing_key_b64,
            paired_host,
            loopback_override,
        }
    }

    /// Serializes the pairing record into a zeroizing JSON string for local app storage.
    pub fn to_json_zeroizing(&self) -> Result<Zeroizing<String>, ClientError> {
        let json = serde_json::to_string(self)?;
        Ok(Zeroizing::new(json))
    }

    /// Parses and validates a stored pairing record, ensuring the signing key matches `paired_host`.
    pub fn from_json(
        raw: &str,
    ) -> Result<(Arc<PhoneKeys>, PairedHost, Option<String>), ClientError> {
        let parsed: Self =
            serde_json::from_str(raw).map_err(|e| ClientError::StorageCorrupted(e.to_string()))?;
        let decoded = Zeroizing::new(
            STANDARD
                .decode(parsed.phone_signing_key_b64.as_bytes())
                .map_err(|e| ClientError::StorageCorrupted(e.to_string()))?,
        );
        let key_bytes: [u8; 32] = decoded
            .as_slice()
            .try_into()
            .map_err(|_| ClientError::StorageCorrupted("invalid signing key length".to_owned()))?;
        let key_bytes = Zeroizing::new(key_bytes);
        let signing = P256PrivateKey::from_bytes(&key_bytes)
            .map_err(|e| ClientError::StorageCorrupted(e.to_string()))?;
        let keys = Arc::new(PhoneKeys::new(signing));
        if keys.id() != parsed.paired_host.phone_id() {
            return Err(ClientError::StorageCorrupted(
                "signing key does not match paired host phone_id".to_owned(),
            ));
        }
        Ok((keys, parsed.paired_host, parsed.loopback_override))
    }
}

pub(crate) fn webpki_tls_config() -> Result<Arc<ClientConfig>, ClientError> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    // Reuse `ring` (same TLS provider as `byok-rust`'s `reqwest`) so mixed CryptoProviders never panic.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|_| ClientError::InvalidEndpoint)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

async fn post_json(target: &PairTarget, body: &str) -> Result<(u16, Vec<u8>), ClientError> {
    match target {
        PairTarget::LoopbackHttp { port, path } => {
            let tcp = TcpStream::connect((Ipv4Addr::LOCALHOST, *port)).await?;
            send_post(tcp, &format!("127.0.0.1:{port}"), path, body).await
        }
        PairTarget::Https { host, port, path } => {
            let connector = TlsConnector::from(webpki_tls_config()?);
            let tcp = TcpStream::connect((host.as_str(), *port)).await?;
            let server_name =
                ServerName::try_from(host.clone()).map_err(|_| ClientError::InvalidEndpoint)?;
            let tls = connector.connect(server_name, tcp).await?;
            let host_header = if *port == 443 {
                host.clone()
            } else {
                format!("{host}:{port}")
            };
            send_post(tls, &host_header, path, body).await
        }
    }
}

async fn send_post<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    host: &str,
    path: &str,
    body: &str,
) -> Result<(u16, Vec<u8>), ClientError> {
    let request = format!(
        "POST {path} HTTP/1.1\r\n\
         Host: {host}\r\n\
         User-Agent: BokiRemote/0.1\r\n\
         Accept: application/json\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n\
         {body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await?;
    stream.flush().await?;
    read_http_response(stream).await
}

async fn read_http_response<R: AsyncReadExt + Unpin>(
    stream: R,
) -> Result<(u16, Vec<u8>), ClientError> {
    let mut reader = BufReader::new(stream);
    let mut total = 0usize;
    let status_line = read_header_line(&mut reader, &mut total).await?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .ok_or(ClientError::UnexpectedMessage)?
        .parse()
        .map_err(|_| ClientError::UnexpectedMessage)?;

    let mut headers = Vec::new();
    loop {
        let line = read_header_line(&mut reader, &mut total).await?;
        if line == "\r\n" || line == "\n" {
            break;
        }
        let trimmed = line
            .strip_suffix("\r\n")
            .or_else(|| line.strip_suffix('\n'))
            .ok_or(ClientError::UnexpectedMessage)?;
        let (name, value) = trimmed
            .split_once(':')
            .ok_or(ClientError::UnexpectedMessage)?;
        headers.push((
            name.trim().to_ascii_lowercase(),
            value.trim_matches(|c| c == ' ' || c == '\t').to_owned(),
        ));
    }

    let has_framing = headers
        .iter()
        .any(|(name, _)| name == "content-length" || name == "transfer-encoding");
    let body = if has_framing {
        read_bounded_body(&mut reader, &headers, DEFAULT_MAX_PAIR_BODY_BYTES)
            .await
            .map_err(|_| ClientError::UnexpectedMessage)?
    } else {
        let mut buf = Vec::new();
        reader
            .take(DEFAULT_MAX_PAIR_BODY_BYTES as u64 + 1)
            .read_to_end(&mut buf)
            .await?;
        if buf.len() > DEFAULT_MAX_PAIR_BODY_BYTES {
            return Err(ClientError::UnexpectedMessage);
        }
        buf
    };
    Ok((status, body))
}

async fn read_header_line<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
    total: &mut usize,
) -> Result<String, ClientError> {
    let mut line = String::new();
    match read_bounded_line(reader, &mut line, DEFAULT_MAX_HEAD_BYTES, total).await {
        Ok(read) if read > 0 => Ok(line),
        Ok(_) | Err(_) => Err(ClientError::UnexpectedMessage),
    }
}
