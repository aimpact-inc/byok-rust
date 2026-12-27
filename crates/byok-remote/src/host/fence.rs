//! The revocation ledger, and the fence between the writes of a phone and its revocation.
//!
//! A write enters the critical section of its phone and looks at the fence again before it runs. A
//! revocation sets the fence first, waits for a write that is already inside, writes the ledger, and
//! only then returns. So no write of a revoked phone commits after the revocation has returned.
//!
//! The ledger lies outside the `<root>/host/` that a backup restores, and is stronger than every
//! other record of a phone.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use byok_wire::direct_channel::{PhoneId, PhoneStatus};
use byok_wire::hpke::P256PublicKey;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use super::private_file::PrivateFile;
use super::{MAX_SAFE_JS_INTEGER, REMOTE_DIR, decode_public_key, encode_public_key};

const REVOCATIONS_FILE: &str = "revocations.json";
const SCHEMA_VERSION: u32 = 1;

/// Returns `<root>/remote/revocations.json`, strictly outside `<root>/host/` and backup snapshots.
pub fn revocations_path(root: &Path) -> PathBuf {
    root.join(REMOTE_DIR).join(REVOCATIONS_FILE)
}

/// Errors produced by revocation ledger loading/persistence or fenced phone commits.
#[derive(Debug, thiserror::Error)]
pub enum FenceError {
    #[error("Phone pairing was revoked")]
    Revoked,
    #[error("Remote revocation ledger {path} is damaged: {detail}")]
    LedgerDamaged { path: PathBuf, detail: String },
    #[error("Invalid phoneId for revocation ledger: {0}")]
    InvalidPhoneId(String),
    #[error("Invalid revokedAtMs for revocation ledger: {0}")]
    InvalidTimestamp(u64),
    #[error("I/O error updating revocation ledger {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

/// Returned when a phone write or read is blocked because its pairing was revoked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Phone pairing was revoked")]
pub struct PhoneRevokedError;

impl From<PhoneRevokedError> for FenceError {
    fn from(_: PhoneRevokedError) -> Self {
        Self::Revoked
    }
}

/// One persisted revocation entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RevocationRecord {
    pub phone_id: String,
    pub revoked_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phone_sign_public_key_hex: Option<String>,
}

impl RevocationRecord {
    /// Decodes the stored uncompressed P-256 signing public key, if present.
    pub fn signing_key(&self) -> Option<P256PublicKey> {
        decode_public_key(self.phone_sign_public_key_hex.as_deref()?)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RevocationLedgerJson {
    schema_version: u32,
    generation: u64,
    revocations: Vec<RevocationRecord>,
}

#[derive(Debug)]
struct LedgerState {
    generation: u64,
    entries: BTreeMap<String, RevocationRecord>,
}

/// The revoked phones in `<root>/remote/revocations.json`, a private file. An entry never goes away.
#[derive(Clone, Debug)]
pub struct RevocationStore {
    file: PrivateFile,
    state: Arc<Mutex<LedgerState>>,
}

impl RevocationStore {
    /// Opens `<root>/remote/revocations.json`. Fails if a part of the path is a link, or if the file is
    /// not regular, not readable or not exactly a ledger.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, FenceError> {
        let file = PrivateFile::new(&root.into(), REMOTE_DIR, REVOCATIONS_FILE);
        let raw = file.read().map_err(|error| FenceError::LedgerDamaged {
            path: file.path().to_owned(),
            detail: error.to_string(),
        })?;
        let (generation, entries) = match raw {
            Some(raw) => parse_ledger(file.path(), &raw)?,
            None => (0, BTreeMap::new()),
        };
        Ok(Self {
            file,
            state: Arc::new(Mutex::new(LedgerState {
                generation,
                entries,
            })),
        })
    }

    pub fn path(&self) -> &Path {
        self.file.path()
    }

    pub fn generation(&self) -> u64 {
        self.state.lock().generation
    }

    pub fn is_revoked(&self, phone_id: &str) -> bool {
        self.state.lock().entries.contains_key(phone_id)
    }

    pub fn get(&self, phone_id: &str) -> Option<RevocationRecord> {
        self.state.lock().entries.get(phone_id).cloned()
    }

    pub fn revoked_phone_ids(&self) -> Vec<String> {
        self.state.lock().entries.keys().cloned().collect()
    }

    /// Returns all persisted revocation records sorted by `(revoked_at_ms, phone_id)`.
    pub fn list(&self) -> Vec<RevocationRecord> {
        let mut records: Vec<RevocationRecord> =
            self.state.lock().entries.values().cloned().collect();
        records.sort_by(|a, b| {
            a.revoked_at_ms
                .cmp(&b.revoked_at_ms)
                .then_with(|| a.phone_id.cmp(&b.phone_id))
        });
        records
    }

    /// Resolves authoritative [`PhoneStatus`] for `HostSession::answer_hello`.
    ///
    /// A ledger entry ALWAYS overrides `active_key` so restoring an older backup snapshot outside
    /// `remote/` can never resurrect a revoked phone.
    pub fn phone_status(
        &self,
        phone_id: &PhoneId,
        active_key: Option<P256PublicKey>,
    ) -> PhoneStatus {
        let id_str = phone_id.to_string();
        if let Some(entry) = self.get(&id_str) {
            return PhoneStatus::Revoked {
                signing_key: entry.signing_key(),
                revoked_at_ms: entry.revoked_at_ms,
            };
        }
        match active_key {
            Some(signing_key) => PhoneStatus::Active { signing_key },
            None => PhoneStatus::Unknown,
        }
    }

    /// Writes the revocation before it changes the state in memory. Revoking a phone again changes
    /// nothing, except that it adds the public key when the entry has none.
    pub fn record_revocation(
        &self,
        phone_id: &str,
        revoked_at_ms: u64,
        phone_sign_public_key: Option<&P256PublicKey>,
    ) -> Result<RevocationRecord, FenceError> {
        if !is_valid_phone_id(phone_id) {
            return Err(FenceError::InvalidPhoneId(phone_id.to_owned()));
        }
        if revoked_at_ms > MAX_SAFE_JS_INTEGER {
            return Err(FenceError::InvalidTimestamp(revoked_at_ms));
        }
        let pub_hex = phone_sign_public_key.map(encode_public_key);

        let mut state = self.state.lock();
        let record = if let Some(existing) = state.entries.get(phone_id) {
            if existing.phone_sign_public_key_hex.is_some() || pub_hex.is_none() {
                return Ok(existing.clone());
            }
            RevocationRecord {
                phone_id: existing.phone_id.clone(),
                revoked_at_ms: existing.revoked_at_ms,
                phone_sign_public_key_hex: pub_hex,
            }
        } else {
            RevocationRecord {
                phone_id: phone_id.to_owned(),
                revoked_at_ms,
                phone_sign_public_key_hex: pub_hex,
            }
        };

        let next_gen = state.generation.saturating_add(1);
        let mut next_entries = state.entries.clone();
        next_entries.insert(record.phone_id.clone(), record.clone());
        let json = RevocationLedgerJson {
            schema_version: SCHEMA_VERSION,
            generation: next_gen,
            revocations: next_entries.values().cloned().collect(),
        };
        let mut payload = serde_json::to_vec(&json).map_err(|err| FenceError::LedgerDamaged {
            path: self.path().to_owned(),
            detail: err.to_string(),
        })?;
        payload.push(b'\n');

        self.file.write(&payload).map_err(|source| FenceError::Io {
            path: self.path().to_owned(),
            source,
        })?;
        state.generation = next_gen;
        state.entries = next_entries;
        Ok(record)
    }
}

/// Callback invoked by [`PhoneCommitCoordinator::begin_revocation`] to wipe session keys and
/// close an active transport immediately after revocation wins/drains.
pub trait SessionRevokeHook: Send + Sync {
    fn on_revoked(&self, revoked_at_ms: u64);
}

type PendingRevokeHook = (watch::Sender<Option<u64>>, Arc<dyn SessionRevokeHook>);

struct SessionEntry {
    id: u64,
    abort_tx: watch::Sender<Option<u64>>,
    hook: Arc<dyn SessionRevokeHook>,
}

impl std::fmt::Debug for SessionEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionEntry")
            .field("id", &self.id)
            .finish()
    }
}

#[derive(Debug)]
struct PhoneGate {
    revoked: AtomicBool,
    revoked_at_ms: Mutex<Option<u64>>,
    /// Exclusive lock serializing every mutating phone write critical section against revocation.
    critical: tokio::sync::Mutex<()>,
    sessions: Mutex<Vec<SessionEntry>>,
}

impl PhoneGate {
    fn new(revoked: bool) -> Self {
        Self {
            revoked: AtomicBool::new(revoked),
            revoked_at_ms: Mutex::new(None),
            critical: tokio::sync::Mutex::new(()),
            sessions: Mutex::new(Vec::new()),
        }
    }
}

/// RAII handle returned by [`PhoneCommitCoordinator::register_session`].
/// Dropping it unregisters the session hook cleanly.
pub struct SessionRegistration {
    gate: Arc<PhoneGate>,
    entry_id: u64,
    abort_rx: watch::Receiver<Option<u64>>,
}

impl std::fmt::Debug for SessionRegistration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionRegistration")
            .field("entry_id", &self.entry_id)
            .field("revoked", &self.is_revoked())
            .finish()
    }
}

impl SessionRegistration {
    /// Receiver that transitions from `None` to `Some(revoked_at_ms)` immediately when revoked.
    pub fn abort_receiver(&self) -> watch::Receiver<Option<u64>> {
        self.abort_rx.clone()
    }

    pub fn is_revoked(&self) -> bool {
        self.gate.revoked.load(Ordering::Acquire) || self.abort_rx.borrow().is_some()
    }
}

impl Drop for SessionRegistration {
    fn drop(&mut self) {
        let mut sessions = self.gate.sessions.lock();
        sessions.retain(|s| s.id != self.entry_id);
    }
}

/// Linearizes mutating phone writes against desktop revocation.
#[derive(Clone, Default)]
pub struct PhoneCommitCoordinator {
    gates: Arc<Mutex<HashMap<String, Arc<PhoneGate>>>>,
    next_session_id: Arc<std::sync::atomic::AtomicU64>,
}

impl std::fmt::Debug for PhoneCommitCoordinator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.gates.lock().len();
        f.debug_struct("PhoneCommitCoordinator")
            .field("tracked_phones", &count)
            .finish()
    }
}

impl PhoneCommitCoordinator {
    pub fn new() -> Self {
        Self::default()
    }

    fn gate_for(&self, phone_id: &str) -> Arc<PhoneGate> {
        let mut gates = self.gates.lock();
        Arc::clone(
            gates
                .entry(phone_id.to_owned())
                .or_insert_with(|| Arc::new(PhoneGate::new(false))),
        )
    }

    /// Pre-loads persisted revocations on startup so fenced phones can never start calls or
    /// register sessions.
    pub fn mark_revoked<I, S>(&self, phone_ids: I)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for id in phone_ids {
            let gate = self.gate_for(id.as_ref());
            gate.revoked.store(true, Ordering::Release);
        }
    }

    /// Returns `true` if `phone_id` has been fenced in memory.
    pub fn is_fenced(&self, phone_id: &str) -> bool {
        self.gates
            .lock()
            .get(phone_id)
            .is_some_and(|gate| gate.revoked.load(Ordering::Acquire))
    }

    /// Fails closed if `phone_id` is fenced.
    pub fn check_authorized(&self, phone_id: &str) -> Result<(), PhoneRevokedError> {
        if self.is_fenced(phone_id) {
            Err(PhoneRevokedError)
        } else {
            Ok(())
        }
    }

    /// Registers an active phone session atomically against the memory revocation fence.
    ///
    /// Returns `Err(PhoneRevokedError)` if the phone is already fenced (also invoking `hook`
    /// immediately so keys are wiped and the transport closes).
    pub fn register_session(
        &self,
        phone_id: &str,
        hook: Arc<dyn SessionRevokeHook>,
    ) -> Result<SessionRegistration, PhoneRevokedError> {
        let gate = self.gate_for(phone_id);
        let mut sessions = gate.sessions.lock();
        if gate.revoked.load(Ordering::Acquire) {
            let ts = (*gate.revoked_at_ms.lock()).unwrap_or(0);
            drop(sessions);
            hook.on_revoked(ts);
            return Err(PhoneRevokedError);
        }
        let id = self.next_session_id.fetch_add(1, Ordering::Relaxed);
        let (abort_tx, abort_rx) = watch::channel(None);
        sessions.push(SessionEntry { id, abort_tx, hook });
        drop(sessions);
        Ok(SessionRegistration {
            gate,
            entry_id: id,
            abort_rx,
        })
    }

    /// Runs a mutating phone commit closure inside the per-`PhoneId` linearization critical
    /// section. Re-checks the revocation fence INSIDE the critical section before executing `f`.
    ///
    /// Guarantee: against a concurrent [`Self::begin_revocation`], either `f` finishes completely
    /// before `begin_revocation` returns, OR `f` is never executed and `Err(PhoneRevokedError)` is
    /// returned.
    pub async fn run_write<T, F, Fut>(&self, phone_id: &str, f: F) -> Result<T, PhoneRevokedError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = T>,
    {
        let gate = self.gate_for(phone_id);
        if gate.revoked.load(Ordering::Acquire) {
            return Err(PhoneRevokedError);
        }
        let _guard = gate.critical.lock().await;
        // Authoritative atomic re-check inside the critical section.
        if gate.revoked.load(Ordering::Acquire) {
            return Err(PhoneRevokedError);
        }
        Ok(f().await)
    }

    /// Synchronous variant of [`Self::run_write`] for local store/ledger commits.
    pub async fn run_write_sync<T, F>(&self, phone_id: &str, f: F) -> Result<T, PhoneRevokedError>
    where
        F: FnOnce() -> T,
    {
        self.run_write(phone_id, || async move { f() }).await
    }

    /// Linearizes desktop revocation of `phone_id`:
    /// 1. Sets the memory fence immediately (prevents any new write from entering).
    /// 2. Signals all active sessions' abort receivers immediately.
    /// 3. Acquires the per-`PhoneId` critical section to drain any in-flight write commit.
    /// 4. Durably persists `<root>/remote/revocations.json` (`0600`, temp + `sync_all` + rename).
    /// 5. Invokes `on_after_persist` (e.g. deleting the row from the app's `HostStore`).
    /// 6. Calls every registered [`SessionRevokeHook`] to wipe session keys and disconnect.
    pub async fn begin_revocation<F>(
        &self,
        store: &RevocationStore,
        phone_id: &str,
        revoked_at_ms: u64,
        phone_sign_public_key: Option<P256PublicKey>,
        on_after_persist: F,
    ) -> Result<RevocationRecord, FenceError>
    where
        F: FnOnce(),
    {
        let gate = self.gate_for(phone_id);

        // Step 1: set memory fence and wake active session abort channels immediately.
        gate.revoked.store(true, Ordering::Release);
        {
            let mut ts = gate.revoked_at_ms.lock();
            if ts.is_none() {
                *ts = Some(revoked_at_ms);
            }
        }
        let hooks: Vec<PendingRevokeHook> = {
            let mut sessions = gate.sessions.lock();
            let drained: Vec<SessionEntry> = sessions.drain(..).collect();
            drained
                .into_iter()
                .map(|entry| {
                    let _ = entry.abort_tx.send(Some(revoked_at_ms));
                    (entry.abort_tx, entry.hook)
                })
                .collect()
        };

        // Step 2: drain any already-entered critical section before persisting and returning.
        let _guard = gate.critical.lock().await;

        // Step 3: durable 0600 write outside snapshot backup directories.
        let store_clone = store.clone();
        let phone_id_owned = phone_id.to_owned();
        let record = tokio::task::spawn_blocking(move || {
            store_clone.record_revocation(
                &phone_id_owned,
                revoked_at_ms,
                phone_sign_public_key.as_ref(),
            )
        })
        .await
        .map_err(|err| FenceError::Io {
            path: store.path().to_path_buf(),
            source: io::Error::other(err.to_string()),
        })??;

        // Step 4: delete row from app store after durable ledger commit.
        on_after_persist();

        // Step 5: wipe live session keys and disconnect sockets.
        for (_tx, hook) in hooks {
            hook.on_revoked(record.revoked_at_ms);
        }

        Ok(record)
    }
}

pub(crate) fn is_valid_phone_id(raw: &str) -> bool {
    raw.len() == 43
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn parse_ledger(
    file: &Path,
    raw: &str,
) -> Result<(u64, BTreeMap<String, RevocationRecord>), FenceError> {
    let parsed: RevocationLedgerJson =
        serde_json::from_str(raw).map_err(|err| FenceError::LedgerDamaged {
            path: file.to_path_buf(),
            detail: err.to_string(),
        })?;
    if parsed.schema_version != SCHEMA_VERSION {
        return Err(FenceError::LedgerDamaged {
            path: file.to_path_buf(),
            detail: format!("unsupported schemaVersion {}", parsed.schema_version),
        });
    }
    if parsed.generation > MAX_SAFE_JS_INTEGER {
        return Err(FenceError::LedgerDamaged {
            path: file.to_path_buf(),
            detail: "generation exceeds safe integer range".to_owned(),
        });
    }

    let mut entries = BTreeMap::new();
    for item in parsed.revocations {
        if !is_valid_phone_id(&item.phone_id) {
            return Err(FenceError::LedgerDamaged {
                path: file.to_path_buf(),
                detail: "invalid phoneId in revocation entry".to_owned(),
            });
        }
        if item.revoked_at_ms > MAX_SAFE_JS_INTEGER {
            return Err(FenceError::LedgerDamaged {
                path: file.to_path_buf(),
                detail: format!("invalid revokedAtMs for {}", item.phone_id),
            });
        }
        if let Some(hex) = &item.phone_sign_public_key_hex
            && decode_public_key(hex).is_none()
        {
            return Err(FenceError::LedgerDamaged {
                path: file.to_path_buf(),
                detail: format!("invalid phoneSignPublicKeyHex for {}", item.phone_id),
            });
        }
        if entries.insert(item.phone_id.clone(), item).is_some() {
            return Err(FenceError::LedgerDamaged {
                path: file.to_path_buf(),
                detail: "duplicate revocation entry".to_owned(),
            });
        }
    }

    Ok((parsed.generation, entries))
}
