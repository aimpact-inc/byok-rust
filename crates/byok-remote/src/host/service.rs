//! The host side of remote access: off until the product turns it on, and one owner for the pairing
//! QR code, the paired phones, their revocation and the three ways in (loopback, relay, direct).

use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use byok_wire::direct_channel::{
    DEFAULT_MAX_FRAMES_PER_KEY, HostKeys, PairingSecret, QrPayload, redeem,
};
use parking_lot::Mutex;
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, watch};
use uuid::Uuid;

use super::bridge::PhoneBridge;
use super::direct::{LanDirectConfig, LanDirectHandle, start_lan_direct_listener};
use super::encode_public_key;
use super::fence::{FenceError, PhoneCommitCoordinator, RevocationRecord, RevocationStore};
use super::listener::{Surface, accept_loop};
use super::phones::{PairedPhoneRecord, PairedPhoneStore};
use super::private_file::PrivateFile;
use super::rate_limit::{MobileAdmissionLimiterOptions, MobileAdmissionLimiters, RateLimitResult};
use super::relay::{
    RelayCmd, RelayConfig, RelayConnectionState, RelayHandle, spawn_relay_supervisor,
};
use crate::framing::{DEFAULT_MAX_HEAD_BYTES, DEFAULT_MAX_PAIR_BODY_BYTES};
use crate::rng;
use crate::routes::DirectRoute;

const DEFAULT_PAIRING_TTL_MS: u64 = 10 * 60 * 1000;
const DEFAULT_MAX_WS_MESSAGE_BYTES: usize = 64 * 1024;
const DEFAULT_MAX_PENDING_WS: usize = 32;
const DEFAULT_MAX_TOTAL_WS: usize = 64;
const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_HEAD_TIMEOUT: Duration = Duration::from_secs(10);
const RELAY_STOP_TIMEOUT: Duration = Duration::from_secs(2);

/// Errors returned by listener startup, pairing, or revocation orchestration.
#[derive(Debug, thiserror::Error)]
pub enum ListenerError {
    #[error("Mobile remote control is disabled")]
    Disabled,
    #[error("Mobile remote service is closed")]
    Closed,
    #[error("The stored remote port is not a port")]
    InvalidPort,
    #[error("Invalid pairing configuration: {0}")]
    InvalidPairing(String),
    #[error("Paired phone not found: {0}")]
    PhoneNotFound(String),
    #[error(transparent)]
    Fence(#[from] FenceError),
    #[error("I/O error on remote listener: {0}")]
    Io(#[from] io::Error),
}

/// The port of the last start, so that a tunnel which points at it keeps working.
#[derive(Debug)]
struct RemotePort(PrivateFile);

impl RemotePort {
    fn new(root: &Path) -> Self {
        Self(PrivateFile::new(root, "host", "remote-port"))
    }

    fn read(&self) -> Result<Option<u16>, ListenerError> {
        let Some(raw) = self.0.read()? else {
            return Ok(None);
        };
        match raw.trim().parse() {
            Ok(port) if port != 0 => Ok(Some(port)),
            Ok(_) | Err(_) => Err(ListenerError::InvalidPort),
        }
    }

    fn write(&self, port: u16) -> Result<(), ListenerError> {
        Ok(self.0.write(format!("{port}\n").as_bytes())?)
    }
}

/// Publishes host events. What a phone sees of one is [`PhoneBridge::event`].
#[derive(Clone, Debug)]
pub struct RemoteEventSender {
    tx: broadcast::Sender<Value>,
}

impl RemoteEventSender {
    pub fn send(&self, event: Value) {
        let _ = self.tx.send(event);
    }
}

/// Configuration for [`MobileRemoteService`].
#[derive(Clone)]
pub struct ListenerConfig {
    /// The port on `127.0.0.1`. `None` takes the port of the last start, or a free one.
    pub port: Option<u16>,
    pub pairing_ttl_ms: u64,
    pub max_pair_body_bytes: usize,
    pub max_head_bytes: usize,
    /// One WebSocket message of a phone, on every way in. Larger messages of the app come in chunks.
    pub max_ws_message_bytes: usize,
    pub max_pending_ws: usize,
    pub max_total_ws: usize,
    pub max_frames_per_key: u32,
    pub handshake_timeout: Duration,
    pub head_timeout: Duration,
    pub limiters: MobileAdmissionLimiterOptions,
    pub host_metadata: Map<String, Value>,
    pub now: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl std::fmt::Debug for ListenerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ListenerConfig")
            .field("port", &self.port)
            .field("pairing_ttl_ms", &self.pairing_ttl_ms)
            .field("max_pair_body_bytes", &self.max_pair_body_bytes)
            .field("max_frames_per_key", &self.max_frames_per_key)
            .finish()
    }
}

impl Default for ListenerConfig {
    fn default() -> Self {
        Self {
            port: None,
            pairing_ttl_ms: DEFAULT_PAIRING_TTL_MS,
            max_pair_body_bytes: DEFAULT_MAX_PAIR_BODY_BYTES,
            max_head_bytes: DEFAULT_MAX_HEAD_BYTES,
            max_ws_message_bytes: DEFAULT_MAX_WS_MESSAGE_BYTES,
            max_pending_ws: DEFAULT_MAX_PENDING_WS,
            max_total_ws: DEFAULT_MAX_TOTAL_WS,
            max_frames_per_key: DEFAULT_MAX_FRAMES_PER_KEY,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            head_timeout: DEFAULT_HEAD_TIMEOUT,
            limiters: MobileAdmissionLimiterOptions::default(),
            host_metadata: Map::new(),
            now: Arc::new(crate::now_unix_ms),
        }
    }
}

/// Public snapshot of an active QR pairing window.
#[derive(Clone, PartialEq, Eq)]
pub struct ActivePairingView {
    pub pairing_id: String,
    pub host_url: String,
    /// Holds the secret of the pairing. It belongs on the screen and in no log.
    pub qr_uri: String,
    pub created_at_ms: u64,
    pub expires_at_ms: u64,
}

impl std::fmt::Debug for ActivePairingView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActivePairingView")
            .field("pairing_id", &self.pairing_id)
            .field("host_url", &self.host_url)
            .field("expires_at_ms", &self.expires_at_ms)
            .finish_non_exhaustive()
    }
}

/// Public status snapshot of [`MobileRemoteService`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MobileRemoteView {
    pub enabled: bool,
    pub listening: bool,
    pub port: Option<u16>,
    pub local_url: Option<String>,
    pub host_key_id: String,
    pub active_pairing: Option<ActivePairingView>,
    pub phones: Vec<PairedPhoneRecord>,
}

struct ActivePairing {
    pairing_id: String,
    qr: QrPayload,
    qr_uri: zeroize::Zeroizing<String>,
    created_at_ms: u64,
    expires_at_ms: u64,
}

struct RunningListener {
    port: u16,
    shutdown_tx: watch::Sender<bool>,
    accept_task: tokio::task::JoinHandle<()>,
}

pub(crate) struct SharedState {
    pub(crate) host_keys: Arc<HostKeys>,
    pub(crate) revocations: RevocationStore,
    pub(crate) coordinator: PhoneCommitCoordinator,
    pub(crate) phone_store: Arc<dyn PairedPhoneStore>,
    pub(crate) bridge: Arc<dyn PhoneBridge>,
    pub(crate) limiters: Arc<MobileAdmissionLimiters>,
    pub(crate) events_tx: broadcast::Sender<Value>,
    pub(crate) routes_tx: watch::Sender<Vec<DirectRoute>>,
    changes_tx: watch::Sender<u64>,
    pub(crate) config: ListenerConfig,
    active_pairing: Mutex<Option<ActivePairing>>,
    ws_counts: Mutex<WsCounts>,
}

#[derive(Default)]
struct WsCounts {
    total: usize,
    pending: usize,
}

/// Default-off, opt-in mobile remote control listener and orchestrator.
pub struct MobileRemoteService {
    port: RemotePort,
    shared: Arc<SharedState>,
    /// Held while a way in opens or closes, so that `disable` also closes what opens at that moment.
    lifecycle: tokio::sync::Mutex<()>,
    running: Mutex<Option<RunningListener>>,
    relay: Mutex<Option<RelayHandle>>,
    relay_state_tx: watch::Sender<RelayConnectionState>,
    lan_direct: Mutex<Option<LanDirectHandle>>,
}

impl std::fmt::Debug for MobileRemoteService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MobileRemoteService")
            .field("host_key_id", &self.shared.host_keys.identity().id())
            .field("enabled", &self.running.lock().is_some())
            .finish()
    }
}

impl MobileRemoteService {
    /// Creates a service that listens nowhere yet.
    ///
    /// `revocations` is the ledger of the same `host_storage_root`, and the one instance that
    /// `phone_store` knows too: a second one would not see what this service revokes.
    pub fn new(
        host_storage_root: impl Into<PathBuf>,
        host_keys: Arc<HostKeys>,
        revocations: RevocationStore,
        phone_store: Arc<dyn PairedPhoneStore>,
        bridge: Arc<dyn PhoneBridge>,
        config: ListenerConfig,
    ) -> Self {
        let root = host_storage_root.into();
        let coordinator = PhoneCommitCoordinator::new();
        let revoked_ids = revocations.revoked_phone_ids();
        coordinator.mark_revoked(&revoked_ids);
        for id in &revoked_ids {
            phone_store.delete(id);
        }

        let mut limiter_opts = config.limiters.clone();
        if limiter_opts.now.is_none() {
            limiter_opts.now = Some(Arc::clone(&config.now));
        }
        let limiters = Arc::new(MobileAdmissionLimiters::new(limiter_opts));
        let (events_tx, _) = broadcast::channel(256);
        let (routes_tx, _) = watch::channel(Vec::new());
        let (changes_tx, _) = watch::channel(0u64);
        let (relay_state_tx, _) = watch::channel(RelayConnectionState::Disabled);

        Self {
            port: RemotePort::new(&root),
            shared: Arc::new(SharedState {
                host_keys,
                revocations,
                coordinator,
                phone_store,
                bridge,
                limiters,
                events_tx,
                routes_tx,
                changes_tx,
                config,
                active_pairing: Mutex::new(None),
                ws_counts: Mutex::new(WsCounts::default()),
            }),
            lifecycle: tokio::sync::Mutex::new(()),
            running: Mutex::new(None),
            relay: Mutex::new(None),
            relay_state_tx,
            lan_direct: Mutex::new(None),
        }
    }

    pub fn coordinator(&self) -> &PhoneCommitCoordinator {
        &self.shared.coordinator
    }

    pub fn revocations(&self) -> &RevocationStore {
        &self.shared.revocations
    }

    pub fn event_sender(&self) -> RemoteEventSender {
        RemoteEventSender {
            tx: self.shared.events_tx.clone(),
        }
    }

    /// Subscribes to monotonic change notifications emitted on enable/disable, pairing QR
    /// mint/cancel/redemption, and phone revocation.
    pub fn subscribe_changes(&self) -> watch::Receiver<u64> {
        self.shared.changes_tx.subscribe()
    }

    pub fn host_keys(&self) -> &Arc<HostKeys> {
        &self.shared.host_keys
    }

    /// Opens the loopback listener. It never binds another address: a stranger on the local network
    /// must not reach the pairing route.
    pub async fn enable(&self) -> Result<SocketAddr, ListenerError> {
        let _lifecycle = self.lifecycle.lock().await;
        if let Some(existing) = self.running.lock().as_ref() {
            return Ok(SocketAddr::from((Ipv4Addr::LOCALHOST, existing.port)));
        }

        let chosen_port = match self.shared.config.port {
            Some(p) => p,
            None => self.port.read()?.unwrap_or(0),
        };
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, chosen_port)).await?;
        let local_addr = listener.local_addr()?;
        self.port.write(local_addr.port())?;

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let accept_task = tokio::spawn(accept_loop(
            listener,
            Surface::Loopback,
            Arc::clone(&self.shared),
            shutdown_rx,
        ));
        *self.running.lock() = Some(RunningListener {
            port: local_addr.port(),
            shutdown_tx,
            accept_task,
        });
        self.shared.changed();
        Ok(local_addr)
    }

    /// Closes every way in, the QR code and all sessions. A write that already runs ends; one that
    /// still waits for its turn never starts.
    pub async fn disable(&self) {
        let _lifecycle = self.lifecycle.lock().await;
        self.close_lan_direct().await;
        self.close_relay().await;
        self.close_loopback().await;
        self.end_pairing_without_a_way_in();
        self.shared.changed();
    }

    /// Closes only the loopback listener. The relay and the direct route go on.
    pub async fn disable_loopback(&self) {
        let _lifecycle = self.lifecycle.lock().await;
        self.close_loopback().await;
        self.end_pairing_without_a_way_in();
        self.shared.changed();
    }

    async fn close_loopback(&self) {
        let running = self.running.lock().take();
        if let Some(running) = running {
            let _ = running.shutdown_tx.send(true);
            running.accept_task.abort();
            let _ = running.accept_task.await;
        }
    }

    fn can_pair(&self) -> bool {
        self.running.lock().is_some() || self.relay.lock().is_some()
    }

    /// A QR code must not come back to life with the next way in.
    fn end_pairing_without_a_way_in(&self) {
        if !self.can_pair() {
            *self.shared.active_pairing.lock() = None;
        }
    }

    /// Connects this Host outbound to a relay room and returns a state observer.
    pub async fn enable_relay(
        &self,
        config: RelayConfig,
    ) -> Result<watch::Receiver<RelayConnectionState>, ListenerError> {
        let _lifecycle = self.lifecycle.lock().await;
        self.close_relay().await;
        let state = self.relay_state_tx.clone();
        let started = spawn_relay_supervisor(Arc::clone(&self.shared), config, state)
            .map(|handle| *self.relay.lock() = Some(handle));
        self.end_pairing_without_a_way_in();
        self.shared.changed();
        started?;
        Ok(self.relay_state_tx.subscribe())
    }

    /// Disconnects from the relay.
    pub async fn disable_relay(&self) {
        let _lifecycle = self.lifecycle.lock().await;
        self.close_relay().await;
        self.end_pairing_without_a_way_in();
        self.shared.changed();
    }

    async fn close_relay(&self) {
        let existing = self.relay.lock().take();
        if let Some(mut handle) = existing {
            let _ = handle.cmd_tx.send(RelayCmd::Stop);
            if tokio::time::timeout(RELAY_STOP_TIMEOUT, &mut handle.task)
                .await
                .is_err()
            {
                handle.task.abort();
                let _ = handle.task.await;
            }
        }
        self.relay_state_tx
            .send_replace(RelayConnectionState::Disabled);
    }

    /// Explicitly leaves `Superseded` standby (or `Offline`) and reconnects to the Relay room.
    pub fn resume_relay(&self) -> Result<(), ListenerError> {
        let guard = self.relay.lock();
        let Some(handle) = guard.as_ref() else {
            return Err(ListenerError::Disabled);
        };
        handle
            .cmd_tx
            .send(RelayCmd::Resume)
            .map_err(|_| ListenerError::Closed)
    }

    /// Current snapshot of the Host Relay connection state.
    pub fn relay_state(&self) -> RelayConnectionState {
        self.relay_state_tx.borrow().clone()
    }

    /// Follows the relay state for as long as the service lives, also over `disable_relay` and the
    /// next `enable_relay`.
    pub fn subscribe_relay_state(&self) -> watch::Receiver<RelayConnectionState> {
        self.relay_state_tx.subscribe()
    }

    /// Opens the direct way in, which serves only the WebSocket. Closes the one that was open.
    ///
    /// Returns `Ok(None)` when `config.enabled` is `false`.
    pub async fn enable_lan_direct(
        &self,
        config: LanDirectConfig,
    ) -> Result<Option<SocketAddr>, ListenerError> {
        let _lifecycle = self.lifecycle.lock().await;
        self.close_lan_direct().await;
        if !config.enabled {
            return Ok(None);
        }
        let (handle, routes) = start_lan_direct_listener(Arc::clone(&self.shared), &config).await?;
        let local_addr = handle.local_addr;
        *self.lan_direct.lock() = Some(handle);
        self.shared.routes_tx.send_replace(routes);
        self.shared.changed();
        Ok(Some(local_addr))
    }

    /// Stops the `LAN / Tailnet Direct` listener and broadcasts an empty route update.
    pub async fn disable_lan_direct(&self) {
        let _lifecycle = self.lifecycle.lock().await;
        self.close_lan_direct().await;
    }

    async fn close_lan_direct(&self) {
        let existing = self.lan_direct.lock().take();
        if let Some(handle) = existing {
            let _ = handle.shutdown_tx.send(true);
            for task in handle.tasks {
                task.abort();
                let _ = task.await;
            }
        }
        if !self.shared.routes_tx.borrow().is_empty() {
            self.shared.routes_tx.send_replace(Vec::new());
        }
    }

    /// Currently advertised direct-connect route candidates.
    pub fn lan_direct_routes(&self) -> Vec<DirectRoute> {
        self.shared.routes_tx.borrow().clone()
    }

    /// Replaces the advertised direct-connect route candidates pushed to active encrypted sessions.
    pub fn push_direct_routes(&self, mut routes: Vec<DirectRoute>) {
        routes.sort_by_key(|r| r.kind.priority_rank());
        self.shared.routes_tx.send_replace(routes);
    }

    pub fn view(&self) -> MobileRemoteView {
        let port = self.running.lock().as_ref().map(|running| running.port);
        let active_pairing = self.current_active_pairing_view();
        MobileRemoteView {
            enabled: port.is_some(),
            listening: port.is_some(),
            port,
            local_url: port.map(|p| format!("http://127.0.0.1:{p}")),
            host_key_id: self.shared.host_keys.identity().id().to_string(),
            active_pairing,
            phones: self.shared.phone_store.list(),
        }
    }

    /// Opens a fresh single-use pairing QR window while remote control (loopback or relay) is enabled.
    pub fn start_pairing(&self, host_url: &str) -> Result<ActivePairingView, ListenerError> {
        let secret = PairingSecret::generate(&mut rng());
        let qr = QrPayload::new(host_url, self.shared.host_keys.identity().clone(), secret)
            .map_err(|e| ListenerError::InvalidPairing(e.to_string()))?;
        let qr_uri = qr.to_uri();
        let created_at_ms = (self.shared.config.now)();
        let expires_at_ms = created_at_ms.saturating_add(self.shared.config.pairing_ttl_ms);
        let pairing_id = Uuid::new_v4().to_string();
        let view = ActivePairingView {
            pairing_id: pairing_id.clone(),
            host_url: qr.host_url().to_owned(),
            qr_uri: qr_uri.as_str().to_owned(),
            created_at_ms,
            expires_at_ms,
        };
        {
            // Looked at under the lock: the last way in may close at this moment, and it clears the
            // code after.
            let mut active = self.shared.active_pairing.lock();
            if !self.can_pair() {
                return Err(ListenerError::Disabled);
            }
            *active = Some(ActivePairing {
                pairing_id,
                qr,
                qr_uri,
                created_at_ms,
                expires_at_ms,
            });
        }
        self.shared.changed();
        Ok(view)
    }

    pub fn cancel_pairing(&self) {
        *self.shared.active_pairing.lock() = None;
        self.shared.changed();
    }

    pub fn has_active_pairing(&self) -> bool {
        self.current_active_pairing_view().is_some()
    }

    /// Revokes a paired phone atomically via [`PhoneCommitCoordinator::begin_revocation`].
    pub async fn revoke_phone(&self, phone_id: &str) -> Result<RevocationRecord, ListenerError> {
        let existing = self.shared.phone_store.get(phone_id);
        let already = self.shared.revocations.get(phone_id);
        if existing.is_none() && already.is_none() {
            return Err(ListenerError::PhoneNotFound(phone_id.to_owned()));
        }
        let signing_key = existing.as_ref().and_then(PairedPhoneRecord::signing_key);
        let revoked_at_ms = (self.shared.config.now)();
        let store = Arc::clone(&self.shared.phone_store);
        let phone_id_owned = phone_id.to_owned();
        let record = self
            .shared
            .coordinator
            .begin_revocation(
                &self.shared.revocations,
                phone_id,
                revoked_at_ms,
                signing_key,
                move || store.delete(&phone_id_owned),
            )
            .await?;
        self.shared.changed();
        Ok(record)
    }

    fn current_active_pairing_view(&self) -> Option<ActivePairingView> {
        let mut guard = self.shared.active_pairing.lock();
        let active = live_pairing(&mut guard, (self.shared.config.now)())?;
        Some(ActivePairingView {
            pairing_id: active.pairing_id.clone(),
            host_url: active.qr.host_url().to_owned(),
            qr_uri: active.qr_uri.as_str().to_owned(),
            created_at_ms: active.created_at_ms,
            expires_at_ms: active.expires_at_ms,
        })
    }
}

pub(crate) struct WsCountGuard {
    shared: Arc<SharedState>,
    pending_released: bool,
}

impl WsCountGuard {
    pub(crate) fn try_acquire(shared: &Arc<SharedState>) -> Option<Self> {
        let mut counts = shared.ws_counts.lock();
        if counts.total >= shared.config.max_total_ws
            || counts.pending >= shared.config.max_pending_ws
        {
            return None;
        }
        counts.total += 1;
        counts.pending += 1;
        Some(Self {
            shared: Arc::clone(shared),
            pending_released: false,
        })
    }

    pub(crate) fn release_pending(&mut self) {
        if !self.pending_released {
            self.pending_released = true;
            let mut counts = self.shared.ws_counts.lock();
            counts.pending = counts.pending.saturating_sub(1);
        }
    }
}

impl Drop for WsCountGuard {
    fn drop(&mut self) {
        let mut counts = self.shared.ws_counts.lock();
        if !self.pending_released {
            counts.pending = counts.pending.saturating_sub(1);
        }
        counts.total = counts.total.saturating_sub(1);
    }
}

/// The HTTP answer to a pairing request.
pub(crate) struct PairAnswer {
    pub(crate) status: u16,
    pub(crate) retry_after_secs: Option<u64>,
    pub(crate) body: String,
}

impl PairAnswer {
    pub(crate) fn refused(status: u16, error: &str) -> Self {
        Self {
            status,
            retry_after_secs: None,
            body: json!({ "error": error }).to_string(),
        }
    }
}

impl SharedState {
    pub(crate) fn changed(&self) {
        self.changes_tx
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    /// Whether the phone may not go on, whichever of the two records says so first.
    pub(crate) fn is_revoked(&self, phone_id: &str) -> bool {
        self.revocations.is_revoked(phone_id) || self.coordinator.is_fenced(phone_id)
    }

    /// Decides whether a pairing request may cost a body, a key operation or a look into the store.
    /// Neither refusal uses up the QR code: a stranger who floods the route must not end the pairing
    /// of the user.
    pub(crate) fn admit_pairing(&self) -> Result<(), PairAnswer> {
        if live_pairing(&mut self.active_pairing.lock(), (self.config.now)()).is_none() {
            return Err(PairAnswer::refused(404, "pairing_inactive"));
        }
        match self.limiters.consume_pairing_attempt() {
            RateLimitResult::Allowed => Ok(()),
            RateLimitResult::Limited {
                retry_after_ms,
                retry_after_seconds,
            } => Err(PairAnswer {
                status: 429,
                retry_after_secs: Some(retry_after_seconds),
                body: json!({ "error": "rate_limit_exceeded", "retryAfterMs": retry_after_ms })
                    .to_string(),
            }),
        }
    }

    /// Redeems the QR code once and stores the phone, after [`Self::admit_pairing`].
    pub(crate) async fn redeem_pairing(&self, request: &str) -> PairAnswer {
        self.try_redeem_pairing(request)
            .await
            .unwrap_or_else(|refused| refused)
    }

    async fn try_redeem_pairing(&self, request: &str) -> Result<PairAnswer, PairAnswer> {
        let inactive = || PairAnswer::refused(404, "pairing_inactive");
        let now = (self.config.now)();
        let (qr, expires_at_ms, pairing_id) = {
            let mut guard = self.active_pairing.lock();
            let active = live_pairing(&mut guard, now).ok_or_else(inactive)?;
            (
                active.qr.clone(),
                active.expires_at_ms,
                active.pairing_id.clone(),
            )
        };

        let redemption = match redeem(
            request,
            &self.host_keys,
            &qr,
            expires_at_ms,
            self.config.host_metadata.clone(),
            now,
        ) {
            Ok(redemption) => redemption,
            Err(byok_wire::direct_channel::Error::PairingExpired) => {
                let mut guard = self.active_pairing.lock();
                if guard.as_ref().is_some_and(|a| a.pairing_id == pairing_id) {
                    *guard = None;
                }
                return Err(PairAnswer::refused(410, "pairing_expired"));
            }
            // A bad attempt leaves the QR code alone.
            Err(_) => return Err(PairAnswer::refused(403, "pairing_invalid")),
        };

        let phone_id = redemption.phone_id().to_string();
        let revoked = || PairAnswer::refused(409, "phone_revoked");
        if self.revocations.is_revoked(&phone_id) {
            return Err(revoked());
        }

        // Pairing a phone again while it is revoked is a write of that phone: it is stored before the
        // revocation, which then deletes it, or not at all.
        let commit = || {
            // One lock over the check, the insert and the end of the QR code: of two phones that scan
            // the same code, one pairs.
            let mut guard = self.active_pairing.lock();
            let paired_at_ms = (self.config.now)();
            let active = live_pairing(&mut guard, paired_at_ms).ok_or_else(inactive)?;
            if active.pairing_id != pairing_id {
                return Err(inactive());
            }
            self.phone_store
                .insert(PairedPhoneRecord {
                    phone_id: phone_id.clone(),
                    label: redemption.phone_label().to_owned(),
                    signing_key_hex: encode_public_key(redemption.phone_key()),
                    paired_at_ms,
                    last_seen_at_ms: None,
                })
                .map_err(|_| PairAnswer::refused(500, "store_failed"))?;
            *guard = None;
            Ok(paired_at_ms)
        };
        let paired_at_ms = self
            .coordinator
            .run_write_sync(&phone_id, commit)
            .await
            .map_err(|_| revoked())??;
        self.changed();

        match redemption.confirm(paired_at_ms) {
            Ok(body) => Ok(PairAnswer {
                status: 200,
                retry_after_secs: None,
                body,
            }),
            Err(_) => Err(PairAnswer::refused(500, "pairing_confirm_failed")),
        }
    }
}

/// The QR code that a phone can still redeem. Forgets one that is over.
fn live_pairing(active: &mut Option<ActivePairing>, now: u64) -> Option<&ActivePairing> {
    if active.as_ref().is_some_and(|a| now > a.expires_at_ms) {
        *active = None;
    }
    active.as_ref()
}
