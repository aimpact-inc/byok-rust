//! The connection of an app that stays open: calls from several places, the heartbeat, and the move to
//! a direct route and back.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use byok_wire::direct_channel::{PairedHost, PhoneKeys, PhoneSession};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::{Error as WsError, Message as WsMessage};

use crate::client::{
    ClientError, PhoneClient, PhoneInbound, RemoteEndpoint, WsSink, WsStream, member, rpc_request,
};
use crate::framing::MOBILE_REMOTE_WS_PATH;
use crate::routes::{DirectRoute, RouteKind, is_direct_ip, parse_routes_frame};
use crate::scheduler::{
    ChunkReassembler, DualPriorityScheduler, HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT,
    HeartbeatTracker, Reassembled, make_pong_frame, parse_ping_frame, parse_pong_frame,
};
use crate::transport::SinkSlot;

/// Active encrypted transport currently carrying phone RPC traffic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActiveTransportRoute {
    TunnelOrRelay,
    LanDirect(SocketAddr),
    TailnetDirect(SocketAddr),
}

/// Optional tuning knobs for [`connect_managed_with_options`].
#[derive(Clone, Debug)]
pub struct PhoneConnectionOptions {
    pub heartbeat_interval: Duration,
    pub heartbeat_timeout: Duration,
    pub direct_probe_timeout: Duration,
    pub enable_direct_upgrade: bool,
    pub allow_loopback_direct: bool,
}

impl Default for PhoneConnectionOptions {
    fn default() -> Self {
        Self {
            heartbeat_interval: HEARTBEAT_INTERVAL,
            heartbeat_timeout: HEARTBEAT_TIMEOUT,
            direct_probe_timeout: Duration::from_secs(2),
            enable_direct_upgrade: true,
            allow_loopback_direct: false,
        }
    }
}

enum ActorCommand {
    Call {
        method: String,
        params: Value,
        reply: oneshot::Sender<Result<Value, ClientError>>,
    },
    Close,
}

/// Deadlock-free concurrent handle to a live [`PhoneSession`] actor loop with `8 KiB`
/// dual-priority framing, `20s` heartbeat, and opt-in `LAN / Tailnet Direct` hot-swap + fallback.
#[derive(Clone, Debug)]
pub struct PhoneConnection {
    tx: mpsc::UnboundedSender<ActorCommand>,
    route_rx: watch::Receiver<ActiveTransportRoute>,
}

impl PhoneConnection {
    /// Sends one encrypted RPC request and awaits its matching `rpc_result` frame.
    ///
    /// The product decides how long a call may take, so this has no timeout. Dropping it is safe, but the
    /// host may still do the call.
    pub async fn call(&self, method: &str, params: Value) -> Result<Value, ClientError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(ActorCommand::Call {
                method: method.to_owned(),
                params,
                reply: reply_tx,
            })
            .map_err(|_| ClientError::Closed)?;
        reply_rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Current active transport carrying outbound RPCs.
    pub fn active_route(&self) -> ActiveTransportRoute {
        *self.route_rx.borrow()
    }

    /// Subscribes to live transport route swaps (`TunnelOrRelay` <-> `TailnetDirect`/`LanDirect`).
    ///
    /// Around a swap an event can arrive twice or not at all, because each way has its own order. An app
    /// reads the state again after one.
    pub fn subscribe_route(&self) -> watch::Receiver<ActiveTransportRoute> {
        self.route_rx.clone()
    }

    /// Signals the actor to wipe session keys and close all transports.
    pub fn close(&self) {
        let _ = self.tx.send(ActorCommand::Close);
    }
}

struct ManagedTransport {
    slot: SinkSlot<WsSink>,
    stream: WsStream,
    session: PhoneSession,
    scheduler: DualPriorityScheduler,
    reassembler: ChunkReassembler,
    heartbeat: HeartbeatTracker,
    pong: Option<Vec<u8>>,
}

enum TransportEvent {
    Sent(bool),
    Incoming(Option<Result<WsMessage, WsError>>),
}

enum Received {
    Nothing,
    Message(Value),
    Routes(Vec<DirectRoute>),
    Revoked(u64),
    /// The transport cannot go on.
    Broken,
}

impl ManagedTransport {
    /// `client` has made no call yet, so it holds no event back.
    fn new(client: PhoneClient, options: &PhoneConnectionOptions) -> Self {
        Self {
            slot: SinkSlot::Idle(client.sink),
            stream: client.stream,
            session: client.session,
            scheduler: DualPriorityScheduler::default(),
            reassembler: client.reassembler,
            heartbeat: HeartbeatTracker::new(options.heartbeat_interval, options.heartbeat_timeout),
            pong: None,
        }
    }

    /// `false` when the session can seal nothing more.
    fn flush(&mut self) -> bool {
        if !self.slot.is_idle() {
            return true;
        }
        if let Some(payload) = self.pong.take() {
            self.slot.start_pong(payload);
        } else if let Some(frame) = self.scheduler.pop_next() {
            let Ok(sealed) = self.session.seal_frame(&frame) else {
                return false;
            };
            self.slot.start_binary(sealed);
        }
        true
    }

    async fn next_event(&mut self) -> TransportEvent {
        tokio::select! {
            sent = self.slot.sent() => TransportEvent::Sent(sent),
            message = self.stream.next() => TransportEvent::Incoming(message),
        }
    }

    /// Sends the next heartbeat when it is due. `false` when the last one got no answer.
    fn beat(&mut self, now: Instant) -> bool {
        if self.heartbeat.is_timed_out(now) {
            return false;
        }
        if let Some(ping) = self.heartbeat.poll_ping(now, crate::now_unix_ms()) {
            let _ = self.scheduler.enqueue_control(&ping);
        }
        true
    }

    fn receive(&mut self, message: Option<Result<WsMessage, WsError>>) -> Received {
        let frame = match message {
            Some(Ok(WsMessage::Binary(frame))) => frame,
            Some(Ok(WsMessage::Text(text))) => {
                return match self.session.receive_revocation(text.as_str()) {
                    Ok(revoked_at_ms) => Received::Revoked(revoked_at_ms),
                    Err(_) => Received::Broken,
                };
            }
            Some(Ok(WsMessage::Ping(payload))) => {
                self.pong = Some(payload.to_vec());
                return Received::Nothing;
            }
            Some(Ok(WsMessage::Pong(_))) => return Received::Nothing,
            Some(Ok(WsMessage::Close(_) | WsMessage::Frame(_)) | Err(_)) | None => {
                return Received::Broken;
            }
        };
        let Ok(plaintext) = self.session.open_frame(&frame) else {
            return Received::Broken;
        };
        let message = match self.reassembler.feed_bytes(&plaintext) {
            Ok(Reassembled::Pending) => return Received::Nothing,
            Ok(Reassembled::Complete(message)) => message,
            Err(_) => return Received::Broken,
        };
        if let Some(ts) = parse_ping_frame(&message) {
            let _ = self.scheduler.enqueue_control(&make_pong_frame(ts));
            Received::Nothing
        } else if let Some(ts) = parse_pong_frame(&message) {
            self.heartbeat.on_pong(ts, Instant::now());
            Received::Nothing
        } else if let Some(routes) = parse_routes_frame(&message) {
            Received::Routes(routes)
        } else {
            Received::Message(message)
        }
    }

    /// Looks for the signed notice of a host that closed while this side was sending.
    async fn late_revocation(&mut self) -> Option<u64> {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(100);
        loop {
            match tokio::time::timeout_at(deadline, self.stream.next())
                .await
                .ok()??
            {
                Ok(WsMessage::Text(text)) => {
                    return self.session.receive_revocation(text.as_str()).ok();
                }
                Ok(WsMessage::Binary(_) | WsMessage::Ping(_) | WsMessage::Pong(_)) => {}
                Ok(WsMessage::Close(_) | WsMessage::Frame(_)) | Err(_) => return None,
            }
        }
    }

    /// Says goodbye if the peer still takes it.
    async fn close(mut self) {
        self.session.close();
        let _ = tokio::time::timeout(CLOSE_TIMEOUT, async {
            if let Some(mut sink) = self.slot.take().await {
                let _ = sink.close().await;
            }
        })
        .await;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TransportId {
    Primary,
    Direct,
}

/// How the connection ends.
#[derive(Clone, Copy)]
enum End {
    Closed,
    Revoked(u64),
}

/// For the goodbye of one way when the connection ends.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

type Direct = (ActiveTransportRoute, ManagedTransport);
type Reply = oneshot::Sender<Result<Value, ClientError>>;

struct Actor {
    /// The way that the phone was paired over. It stays open while a direct route carries the calls.
    primary: Option<ManagedTransport>,
    direct: Option<Direct>,
    /// A direct route that waits until no call is on its way.
    ready: Option<(Direct, Instant)>,
    probe: Option<JoinHandle<Option<(ActiveTransportRoute, PhoneClient)>>>,
    routes: Vec<DirectRoute>,
    probed: bool,
    inflight: HashMap<u64, (TransportId, Reply)>,
    next_id: u64,
    inbound: mpsc::UnboundedSender<PhoneInbound>,
    route: watch::Sender<ActiveTransportRoute>,
    paired_host: PairedHost,
    phone_keys: Arc<PhoneKeys>,
    include_signing_key: bool,
    options: PhoneConnectionOptions,
}

impl Actor {
    async fn run(mut self, mut commands: mpsc::UnboundedReceiver<ActorCommand>) {
        let end = self.serve(&mut commands).await;
        if let Some(probe) = self.probe.take() {
            probe.abort();
        }
        // The app hears of the end before the sockets close: a dead link takes its time.
        for (_, (_, reply)) in self.inflight.drain() {
            let _ = reply.send(Err(match end {
                End::Closed => ClientError::Closed,
                End::Revoked(revoked_at_ms) => ClientError::Revoked { revoked_at_ms },
            }));
        }
        self.route.send_replace(ActiveTransportRoute::TunnelOrRelay);
        let _ = self.inbound.send(match end {
            End::Closed => PhoneInbound::Closed,
            End::Revoked(revoked_at_ms) => PhoneInbound::Revoked { revoked_at_ms },
        });
        let ready = self.ready.take().map(|(direct, _)| direct);
        let direct = [ready, self.direct.take()].into_iter().flatten();
        for transport in direct
            .map(|(_, transport)| transport)
            .chain(self.primary.take())
        {
            transport.close().await;
        }
    }

    async fn serve(&mut self, commands: &mut mpsc::UnboundedReceiver<ActorCommand>) -> End {
        loop {
            // Before the switch below: a connection whose last way broke is over, and the app
            // connects again.
            if self.primary.is_none() && self.direct.is_none() {
                return End::Closed;
            }
            // Calls move to another route only between two calls, so no call runs twice.
            self.inflight.retain(|_, (_, reply)| !reply.is_closed());
            if self.inflight.is_empty() && self.direct.is_none() {
                match self.ready.take() {
                    // Nobody answered its heartbeats, so the host may have closed it.
                    Some((_, since)) if since.elapsed() >= self.options.heartbeat_timeout => {
                        self.probed = false;
                    }
                    Some((direct, _)) => self.switch_to(direct),
                    None => self.start_probe(),
                }
            }
            if self.primary.as_mut().is_some_and(|t| !t.flush()) {
                self.lose(TransportId::Primary);
                continue;
            }
            if self.direct.as_mut().is_some_and(|(_, t)| !t.flush()) {
                self.lose(TransportId::Direct);
                continue;
            }

            let transports = self
                .primary
                .iter()
                .chain(self.direct.iter().map(|(_, t)| t));
            let Some(deadline) = transports.map(|t| t.heartbeat.next_deadline()).min() else {
                return End::Closed;
            };
            tokio::select! {
                command = commands.recv() => match command {
                    Some(ActorCommand::Call { method, params, reply }) => {
                        self.call(&method, params, reply);
                    }
                    Some(ActorCommand::Close) | None => return End::Closed,
                },
                () = tokio::time::sleep_until(deadline.into()) => {
                    let now = Instant::now();
                    if self.direct.as_mut().is_some_and(|(_, t)| !t.beat(now)) {
                        self.lose(TransportId::Direct);
                    }
                    if self.primary.as_mut().is_some_and(|t| !t.beat(now)) {
                        self.lose(TransportId::Primary);
                    }
                }
                probed = async {
                    match self.probe.as_mut() {
                        Some(probe) => probe.await,
                        None => std::future::pending().await,
                    }
                } => {
                    self.probe = None;
                    if let Ok(Some((route, client))) = probed {
                        let direct = (route, ManagedTransport::new(client, &self.options));
                        self.ready = Some((direct, Instant::now()));
                    }
                }
                event = async {
                    match self.primary.as_mut() {
                        Some(transport) => transport.next_event().await,
                        None => std::future::pending().await,
                    }
                } => if let Some(end) = self.handle(TransportId::Primary, event).await {
                    return end;
                },
                event = async {
                    match self.direct.as_mut() {
                        Some((_, transport)) => transport.next_event().await,
                        None => std::future::pending().await,
                    }
                } => if let Some(end) = self.handle(TransportId::Direct, event).await {
                    return end;
                },
            }
        }
    }

    fn switch_to(&mut self, direct: Direct) {
        self.route.send_replace(direct.0);
        self.direct = Some(direct);
    }

    fn start_probe(&mut self) {
        if !self.options.enable_direct_upgrade
            || self.probed
            || self.routes.is_empty()
            || self.probe.is_some()
        {
            return;
        }
        self.probed = true;
        self.probe = Some(tokio::spawn(probe_direct_candidates(
            self.routes.clone(),
            self.paired_host.clone(),
            Arc::clone(&self.phone_keys),
            self.include_signing_key,
            self.options.direct_probe_timeout,
            self.options.allow_loopback_direct,
        )));
    }

    fn call(&mut self, method: &str, params: Value, reply: Reply) {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        let (owner, transport) = match (&mut self.direct, &mut self.primary) {
            (Some((_, direct)), _) => (TransportId::Direct, direct),
            (None, Some(primary)) => (TransportId::Primary, primary),
            (None, None) => {
                let _ = reply.send(Err(ClientError::Closed));
                return;
            }
        };
        let queued = serde_json::to_vec(&rpc_request(id, method, params))
            .map_err(ClientError::Json)
            .and_then(|bytes| {
                transport
                    .scheduler
                    .enqueue_auto(bytes)
                    .map_err(|_| ClientError::UnexpectedMessage)
            });
        match queued {
            Ok(_) => {
                self.inflight.insert(id, (owner, reply));
            }
            Err(error) => {
                let _ = reply.send(Err(error));
            }
        }
    }

    async fn handle(&mut self, id: TransportId, event: TransportEvent) -> Option<End> {
        // The host sends every event on both ways while a direct route is in use.
        let deliver_events = id == TransportId::Direct || self.direct.is_none();
        let transport = match id {
            TransportId::Primary => self.primary.as_mut()?,
            TransportId::Direct => &mut self.direct.as_mut()?.1,
        };
        let received = match event {
            TransportEvent::Sent(true) => Received::Nothing,
            TransportEvent::Sent(false) => transport
                .late_revocation()
                .await
                .map_or(Received::Broken, Received::Revoked),
            TransportEvent::Incoming(message) => transport.receive(message),
        };
        match received {
            Received::Nothing => {}
            Received::Revoked(revoked_at_ms) => return Some(End::Revoked(revoked_at_ms)),
            Received::Broken => self.lose(id),
            Received::Routes(routes) => {
                if self.routes != routes {
                    self.routes = routes;
                    self.probed = false;
                }
            }
            Received::Message(message) => match message.get("kind").and_then(Value::as_str) {
                Some("rpc_result") => {
                    let call = message.get("id").and_then(Value::as_u64);
                    if let Some(call) = call
                        && self
                            .inflight
                            .get(&call)
                            .is_some_and(|(owner, _)| *owner == id)
                        && let Some((_, reply)) = self.inflight.remove(&call)
                    {
                        let _ = reply.send(Ok(member(&message, "result")));
                    }
                }
                Some("event") => {
                    if deliver_events {
                        let event = PhoneInbound::Event(member(&message, "event"));
                        let _ = self.inbound.send(event);
                    }
                }
                _ => self.lose(id),
            },
        }
        None
    }

    /// Ends one way and the calls on it. The other way goes on at once: nothing waits for a socket that
    /// is broken.
    fn lose(&mut self, id: TransportId) {
        let transport = match id {
            TransportId::Primary => self.primary.take(),
            TransportId::Direct => {
                self.route.send_replace(ActiveTransportRoute::TunnelOrRelay);
                self.direct.take().map(|(_, transport)| transport)
            }
        };
        for (_, (_, reply)) in self.inflight.extract_if(|_, (owner, _)| *owner == id) {
            let _ = reply.send(Err(ClientError::Closed));
        }
        if let Some(mut transport) = transport {
            transport.session.close();
        }
    }
}

async fn probe_direct_candidates(
    routes: Vec<DirectRoute>,
    paired_host: PairedHost,
    phone_keys: Arc<PhoneKeys>,
    include_signing_key: bool,
    probe_timeout: Duration,
    allow_loopback_direct: bool,
) -> Option<(ActiveTransportRoute, PhoneClient)> {
    for route in routes {
        let Ok(sock) = route.addr.parse::<SocketAddr>() else {
            continue;
        };
        let ip = sock.ip().to_canonical();
        if sock.port() == 0 || !(is_direct_ip(ip) || (ip.is_loopback() && allow_loopback_direct)) {
            continue;
        }
        let ws_url = format!("ws://{sock}{MOBILE_REMOTE_WS_PATH}");
        let res = tokio::time::timeout(
            probe_timeout,
            PhoneClient::connect_ws_url(
                &ws_url,
                false,
                &paired_host,
                Arc::clone(&phone_keys),
                include_signing_key,
            ),
        )
        .await;
        if let Ok(Ok(client)) = res {
            let active = match route.kind {
                RouteKind::Tailnet => ActiveTransportRoute::TailnetDirect(sock),
                RouteKind::Lan | RouteKind::Ipv6 => ActiveTransportRoute::LanDirect(sock),
            };
            return Some((active, client));
        }
    }
    None
}

/// Connects and keeps the connection. The receiver gives the events, then how it ended.
pub async fn connect_managed(
    endpoint: &RemoteEndpoint,
    paired_host: &PairedHost,
    phone_keys: Arc<PhoneKeys>,
    include_signing_key: bool,
) -> Result<(PhoneConnection, mpsc::UnboundedReceiver<PhoneInbound>), ClientError> {
    connect_managed_with_options(
        endpoint,
        paired_host,
        phone_keys,
        include_signing_key,
        PhoneConnectionOptions::default(),
    )
    .await
}

/// [`connect_managed`] with another heartbeat or another policy for direct routes.
pub async fn connect_managed_with_options(
    endpoint: &RemoteEndpoint,
    paired_host: &PairedHost,
    phone_keys: Arc<PhoneKeys>,
    include_signing_key: bool,
    options: PhoneConnectionOptions,
) -> Result<(PhoneConnection, mpsc::UnboundedReceiver<PhoneInbound>), ClientError> {
    let client = PhoneClient::connect(
        endpoint,
        paired_host,
        Arc::clone(&phone_keys),
        include_signing_key,
    )
    .await?;
    let (commands_tx, commands) = mpsc::unbounded_channel();
    let (inbound, inbound_rx) = mpsc::unbounded_channel();
    let (route, route_rx) = watch::channel(ActiveTransportRoute::TunnelOrRelay);
    let actor = Actor {
        primary: Some(ManagedTransport::new(client, &options)),
        direct: None,
        ready: None,
        probe: None,
        routes: Vec::new(),
        probed: false,
        inflight: HashMap::new(),
        next_id: 1,
        inbound,
        route,
        paired_host: paired_host.clone(),
        phone_keys,
        include_signing_key,
        options,
    };
    tokio::spawn(actor.run(commands));
    Ok((
        PhoneConnection {
            tx: commands_tx,
            route_rx,
        },
        inbound_rx,
    ))
}
