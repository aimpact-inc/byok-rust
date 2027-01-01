//! Who this installation is to a Host: its signing key, its pairing and its access token.
//!
//! One entry of the key store holds everything that lasts, so one write moves the installation from
//! one state to the next. A small file in the device root names the entry. The lock of
//! [`DeviceRoot`] keeps a second process away from the root, but not from a copy of it: both name
//! the same entry, and a machine that uses both has one identity open twice.
//!
//! The entries next to it, with the member keys, belong to [`crate::sealed`] and go with it.
//!
//! What a pairing writes, and what a process that dies leaves behind:
//!
//! 1. The new key and the exact request, beside the enrollment that is still valid. Dead before the
//!    write: nothing happened. Dead after it: [`Identity::resume`] sends the same request. The Host
//!    registers it once, or answers it again if it did so before.
//! 2. The new enrollment, in place of both. Dead before the write: as above. Dead after it: paired.
//!
//! A new pairing never reuses a key. The access token is never written: the key gets another one.
//! The code of the last finished pairing stays in memory, so that a caller who repeats it gets the
//! installation and not a refusal. A restart forgets it.
//!
//! The entry names the origin of the Host. An unfinished pairing goes to no other one, and an
//! installation renews only at its own Host: a wrong one could answer any token, or pass the nonce
//! of the right one through and keep the token.

mod entry;
mod host;

use crate::home::DeviceRoot;
use crate::http::{Client, HttpError};
use byok_platform::directory::Directory;
use byok_platform::key_store::{KeyStore, KeyStoreError};
use byok_platform::machine::machine_id;
use byok_wire::proof::{CanonicalError, ClaimError, Claims, Envelope, Valid};
use byok_wire::v10::Nullable;
pub use byok_wire::v10::http::DeviceName;
use byok_wire::v10::http::{DeviceId, PairRequest, PairResponse, SecretText, TenantId};
use entry::{Attempt, Enrollment, Entry, Seed};
use host::{Host, Paired, Renewed};
use std::fmt;
use std::fs::File;
use std::io::{self, Read, Seek, Write};
use std::panic::resume_unwind;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime};
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::Instant;
use zeroize::Zeroizing;

/// Names the entry of this root. A root that somebody deletes takes its journal with it, so the next
/// one must not find the old identity: the Host would deliver again what had already started.
const SLOT_FILE: &str = "identity-slot";
const SLOT_CHARS: usize = 32;

/// Longer than the server holds a poll, so that a token does not expire during a request.
const RENEWAL_MARGIN: Duration = Duration::from_secs(60);
/// The first pause after a 401 without a reason. It doubles up to the longest one.
const REFUSAL_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_REFUSAL_PAUSE: Duration = Duration::from_secs(64);

/// Where the entry lives. A product uses the [`KeyStore`] of the system.
pub trait Secrets: Send + Sync {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError>;
    /// Replaces the secret in one step.
    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError>;
    /// An absent secret is already deleted.
    fn delete(&self, name: &str) -> Result<(), KeyStoreError>;
    /// `None` when it is the store of the system, and else the file that it is.
    fn file(&self) -> Option<&Path> {
        None
    }
}

impl Secrets for KeyStore {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        self.read(name)
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        self.write(name, secret)
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        self.delete(name)
    }

    fn file(&self) -> Option<&Path> {
        self.file()
    }
}

/// No variant holds a secret or a text of the server.
#[derive(Debug, thiserror::Error)]
pub enum IdentityError {
    #[error(transparent)]
    Http(#[from] HttpError),
    #[error("the file `{SLOT_FILE}` of the device root: {0}")]
    Slot(#[source] io::Error),
    /// The pairing has not changed, because the homes of the agents could have gone to the wrong
    /// tenant.
    #[error("the homes in the device root could not be kept for their tenant: {0}")]
    Homes(#[source] io::Error),
    #[error(transparent)]
    KeyStore(#[from] KeyStoreError),
    /// Only [`Identity::pair`] and [`Identity::unpair`] help. Both replace the entry.
    #[error("the entry of the key store is not one that this version wrote")]
    Entry,
    #[error("the system gives no random numbers")]
    Random,
    #[error("the installation is not paired")]
    Unpaired,
    /// The Host may have registered the new pairing already. [`Identity::resume`] finds out.
    #[error("a pairing has begun and is not finished")]
    PairingUnfinished,
    /// Only that Host can finish it. Open the identity with its URL, or, if that address was wrong,
    /// give the pairing up with [`Identity::abandon_pairing_elsewhere`].
    #[error("a pairing with {0} has begun and is not finished")]
    PairingElsewhere(String),
    #[error("the pairing code is unknown, expired or used")]
    CodeRejected,
    /// Try again.
    #[error("another pairing of this machine finished at the same time")]
    PairingBusy,
    /// Only a new pairing helps.
    #[error("the Host revoked this installation")]
    Revoked,
    /// The URL may be wrong, so nothing was sent and nothing is revoked.
    #[error("this installation belongs to {0}")]
    InstalledElsewhere(String),
    /// Not a revocation: a gateway may have said it. The next try is possible after the pause.
    #[error("the server answered 401 and gave no reason")]
    Refused { retry_after: Duration },
    #[error("the server answered {path} with status {status}")]
    Status {
        path: &'static str,
        status: u16,
        /// The pause that the server asks for.
        retry_after: Option<Duration>,
    },
    #[error("the answer of the server to {0} breaks the protocol")]
    Answer(&'static str),
    /// The call may or may not have taken effect: a pairing may be unfinished.
    #[error("the tokio runtime shut down before the call had a result")]
    ShutDown,
    #[error(transparent)]
    Claim(#[from] ClaimError),
    #[error(transparent)]
    Canonical(#[from] CanonicalError),
}

pub type Result<T, E = IdentityError> = std::result::Result<T, E>;

#[derive(Clone, Debug)]
pub struct Settings {
    /// Only its origin counts. It needs TLS unless the host is this machine.
    pub server_url: String,
    pub product_id: String,
    /// What the user of the Host sees.
    pub device_name: DeviceName,
}

/// What the Host answered to the pairing. No other source has these ids.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Installation {
    pub tenant_id: TenantId,
    pub device_id: DeviceId,
}

/// What a finished pairing recorded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredPairing {
    /// Of the Host.
    pub origin: String,
    pub product_id: String,
    pub installation: Installation,
}

/// What a device root knows without its Host.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    pub paired: Option<StoredPairing>,
    /// The origin of the Host that an unfinished pairing goes to.
    pub unfinished: Option<String>,
}

/// Reads what the pairings of this root left. It takes no lock and makes no file, so it also works
/// beside a running device.
pub fn stored(root: &Path, secrets: &dyn Secrets) -> Result<Stored> {
    let entry = match existing_slot(root).map_err(IdentityError::Slot)? {
        Some(slot) => read_entry(secrets, &slot)?.ok_or(IdentityError::Entry)?,
        None => Entry::default(),
    };
    Ok(Stored::of(entry))
}

impl Stored {
    fn of(entry: Entry) -> Self {
        Self {
            paired: entry.enrollment.map(|enrollment| enrollment.pairing()),
            unfinished: entry.attempt.map(|attempt| attempt.origin),
        }
    }
}

/// The entry with the member keys of this root, and the one with the secret of a pairing whose
/// member nobody approved yet. [`crate::sealed`] writes both.
fn member_entries(slot: &str) -> [String; 2] {
    let keys = format!("{slot}-member");
    let pairing = pairing_entry(&keys);
    [keys, pairing]
}

pub(crate) fn pairing_entry(keys: &str) -> String {
    format!("{keys}-pairing")
}

fn delete_member(secrets: &dyn Secrets, slot: &str) -> Result<()> {
    for entry in member_entries(slot) {
        secrets.delete(&entry)?;
    }
    Ok(())
}

/// Ends the member first: while the entry of the identity is there, somebody can call this again.
fn delete(secrets: &dyn Secrets, slot: &str) -> Result<()> {
    delete_member(secrets, slot)?;
    Ok(secrets.delete(slot)?)
}

/// [`Identity::unpair`] for somebody who does not know the Host, also when nobody can decode the
/// entry. It gives what the entry said, which is nothing when nobody can decode it, and `None` when
/// `secrets` had no entry: the pairing may be in another key store.
pub fn forget(root: &DeviceRoot, secrets: &dyn Secrets) -> Result<Option<Stored>> {
    let Some(slot) = existing_slot(root.path()).map_err(IdentityError::Slot)? else {
        return Ok(None);
    };
    let Some(bytes) = secrets.read(&slot)?.map(Zeroizing::new) else {
        return Ok(None);
    };
    let entry = Entry::decode(&bytes).unwrap_or_default();
    if let Some(tenant) = entry.tenant() {
        root.keep_homes(Some(&tenant))
            .map_err(IdentityError::Homes)?;
    }
    delete(secrets, &slot)?;
    root.set_tenant(None);
    Ok(Some(Stored::of(entry)))
}

/// `None` for an entry that this version did not write.
fn read_entry(secrets: &dyn Secrets, slot: &str) -> Result<Option<Entry>> {
    Ok(match secrets.read(slot)?.map(Zeroizing::new) {
        Some(bytes) => Entry::decode(&bytes),
        None => Some(Entry::default()),
    })
}

/// The identity of the installation in one device root.
///
/// `pair`, `resume`, `access_token`, `abandon_pairing_elsewhere` and `unpair` run in a task of their
/// own, one at a time. To drop their future does not stop them: what the Host has said is still written. Until then the device
/// root stays locked.
pub struct Identity(Arc<Inner>);

struct Inner {
    root: DeviceRoot,
    secrets: Box<dyn Secrets>,
    slot: String,
    settings: Settings,
    host: Host,
    /// Held during a whole conversation with the Host. Only its holder writes the entry.
    conversation: tokio::sync::Mutex<()>,
    state: Mutex<State>,
}

struct State {
    /// `None` when the entry cannot be read.
    entry: Option<Entry>,
    token: Option<Held>,
    revoked: bool,
    refused: Option<Pause>,
    /// The code that made the enrollment, if this process saw that pairing finish. Never written.
    paired_with: Option<SecretText>,
}

/// After a 401 without a reason.
#[derive(Clone, Copy)]
struct Pause {
    length: Duration,
    until: Instant,
}

struct Held {
    token: SecretText,
    renew_at: SystemTime,
}

impl fmt::Debug for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Identity")
            .field("settings", &self.0.settings)
            .finish_non_exhaustive()
    }
}

impl Identity {
    /// Keeps the lock of the root. It blocks while the key store answers.
    pub fn open(root: &DeviceRoot, settings: Settings, secrets: Box<dyn Secrets>) -> Result<Self> {
        let client = Client::new(&settings.server_url)?;
        Self::open_inner(root, settings, client, secrets)
    }

    /// Keeps the lock of the root with a caller-supplied [`Client`], such as
    /// [`Client::in_process`].
    ///
    /// The enrollment binds to `client.origin()`, isolating in-process pairings from network Hosts
    /// while sharing the same [`DeviceRoot`] single-writer lock.
    pub fn open_with_client(
        root: &DeviceRoot,
        product_id: impl Into<String>,
        client: Client,
        secrets: Box<dyn Secrets>,
    ) -> Result<Self> {
        let device_name = DeviceName::new("byok").expect("static device name is valid");
        let settings = Settings {
            server_url: client.origin(),
            product_id: product_id.into(),
            device_name,
        };
        Self::open_inner(root, settings, client, secrets)
    }

    fn open_inner(
        root: &DeviceRoot,
        settings: Settings,
        client: Client,
        secrets: Box<dyn Secrets>,
    ) -> Result<Self> {
        let host = Host::new(client);
        let slot = slot(root.path()).map_err(IdentityError::Slot)?;
        let entry = read_entry(&*secrets, &slot)?;
        root.set_tenant(entry.as_ref().and_then(Entry::tenant));
        Ok(Self(Arc::new(Inner {
            root: root.share(),
            secrets,
            slot,
            settings,
            host,
            conversation: tokio::sync::Mutex::default(),
            state: Mutex::new(State {
                entry,
                token: None,
                revoked: false,
                refused: None,
                paired_with: None,
            }),
        })))
    }

    pub fn installation(&self) -> Option<Installation> {
        self.pairing().map(|pairing| pairing.installation)
    }

    pub fn pairing(&self) -> Option<StoredPairing> {
        let state = self.0.state();
        let enrollment = state.entry.as_ref()?.enrollment.as_ref()?;
        Some(enrollment.pairing())
    }

    /// The name of the entry for the member keys of this root, see
    /// [`Custody`](crate::sealed::Custody).
    pub(crate) fn member_entry(&self) -> String {
        let [keys, _] = member_entries(&self.0.slot);
        keys
    }

    /// To the only Host that this identity speaks to.
    pub(crate) fn client(&self) -> &Client {
        self.0.host.client()
    }

    pub(crate) fn product_id(&self) -> &str {
        &self.0.settings.product_id
    }

    /// Whether [`Self::resume`] has something to do. Ask before using the installation.
    pub fn has_unfinished_pairing(&self) -> bool {
        let state = self.0.state();
        state
            .entry
            .as_ref()
            .is_some_and(|entry| entry.attempt.is_some())
    }

    /// The Host said so to this process. After a restart the next renewal says it again.
    pub fn is_revoked(&self) -> bool {
        self.0.state().revoked
    }

    /// Exchanges a code that the user got from the Host. It replaces any earlier installation of this
    /// root, and the Host drops the one that it knows of this machine.
    ///
    /// The code of the last pairing that this process saw finish answers with that installation and
    /// asks the Host nothing.
    ///
    /// An unfinished pairing with another code is finished first, because the Host may have
    /// registered it. After an error other than [`IdentityError::CodeRejected`] a pairing may be
    /// unfinished: call this again with the same code, or [`Self::resume`].
    pub async fn pair(&self, code: &str) -> Result<Installation> {
        let code = SecretText::new(code);
        self.converse(|inner| async move { inner.pair(code).await })
            .await
    }

    /// Finishes the pairing that an earlier process began. `None` when there is none.
    pub async fn resume(&self) -> Result<Option<Installation>> {
        self.converse(|inner| async move {
            let attempt = inner.state().entry()?.attempt.clone();
            match attempt {
                Some(attempt) => inner.finish(attempt).await.map(Some),
                None => Ok(None),
            }
        })
        .await
    }

    /// A token that is valid for the next request. It is renewed here, before it expires.
    pub async fn access_token(&self) -> Result<SecretText> {
        if let Some(token) = self.0.state().usable_token()? {
            return Ok(token);
        }
        self.converse(|inner| async move {
            // Another caller may have renewed it while this one waited.
            if let Some(token) = inner.state().usable_token()? {
                return Ok(token);
            }
            inner.renew().await
        })
        .await
    }

    /// Tells that the server answered 401 to `token`. The next [`Self::access_token`] renews it,
    /// unless another caller already did.
    pub fn reject_token(&self, token: &SecretText) {
        let mut state = self.0.state();
        if state
            .token
            .as_ref()
            .is_some_and(|held| held.token == *token)
        {
            state.token = None;
        }
    }

    /// Signs what the installation says of itself, with its key, which never leaves this value. No
    /// revocation, `unpair` or new pairing comes between the ids that `claims` gets and the
    /// signature. `claims` can refuse to speak for the pairing that it gets.
    pub fn sign<C: Claims, E: From<IdentityError>>(
        &self,
        claims: impl FnOnce(&StoredPairing) -> Result<Valid<C>, E>,
    ) -> Result<Envelope<C>, E> {
        let state = self.0.state();
        let enrollment = state.enrollment()?;
        let claims = claims(&enrollment.pairing())?;
        let signed = Envelope::sign(claims, &enrollment.key.signing_key());
        Ok(signed.map_err(IdentityError::from)?)
    }

    /// Gives up an unfinished pairing that goes to another Host than the one of this identity, as
    /// after a mistyped address. The enrollment stays. Call it only when the user says that the
    /// other address was wrong: if a Host there did register the pairing, its key is gone.
    ///
    /// A pairing with this Host stays, and the error is [`IdentityError::PairingUnfinished`]:
    /// [`Self::resume`] can still decide it.
    pub async fn abandon_pairing_elsewhere(&self) -> Result<()> {
        self.converse(|inner| async move {
            let attempt = inner.state().entry()?.attempt.clone();
            match attempt {
                Some(attempt) if attempt.origin == inner.host.origin() => {
                    Err(IdentityError::PairingUnfinished)
                }
                Some(_) => inner.drop_attempt().await,
                None => Ok(()),
            }
        })
        .await
    }

    /// Forgets the key, the pairing, an unfinished one and the member keys. The Host is not told: only
    /// it can revoke.
    pub async fn unpair(&self) -> Result<()> {
        self.converse(|inner| async move { inner.save(Entry::default(), State::forget).await })
            .await
    }

    async fn converse<T, F>(&self, conversation: impl FnOnce(Arc<Inner>) -> F) -> Result<T>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        let inner = self.0.clone();
        let conversation = conversation(inner.clone());
        finished(tokio::spawn(async move {
            let _turn = inner.conversation.lock().await;
            conversation.await
        }))
        .await
    }
}

/// Nothing here aborts these tasks, so one without a result panicked, or its runtime shut down.
async fn finished<T>(task: JoinHandle<Result<T>>) -> Result<T> {
    match task.await {
        Ok(result) => result,
        Err(error) => match error.try_into_panic() {
            Ok(panic) => resume_unwind(panic),
            Err(_) => Err(IdentityError::ShutDown),
        },
    }
}

/// What the holder of `conversation` does.
impl Inner {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("identity state poisoned")
    }

    async fn pair(self: Arc<Self>, code: SecretText) -> Result<Installation> {
        // An entry that cannot be read has nothing to finish.
        let staged = self.state().entry.clone().and_then(|entry| entry.attempt);
        if let Some(mut staged) = staged {
            let is_same = staged.request.pairing_code == code;
            if is_same {
                // The user may have corrected it. The request has only digests of it, and stays.
                staged.product_id.clone_from(&self.settings.product_id);
            }
            match self.finish(staged).await {
                Ok(_) | Err(IdentityError::CodeRejected) if !is_same => {}
                decided => return decided,
            }
        }
        // After the unfinished one: if that one finished, its code is the last one now.
        if let Some(installation) = self.state().paired(&code) {
            return Ok(installation);
        }
        let attempt = self.stage(code).await?;
        self.finish(attempt).await
    }

    /// Written before the request leaves: if the answer is lost, only this key can claim the device.
    async fn stage(self: &Arc<Self>, code: SecretText) -> Result<Attempt> {
        let inner = self.clone();
        // The key store and the id of the machine may take their time.
        finished(spawn_blocking(move || {
            let key = Seed::generate().ok_or(IdentityError::Random)?;
            let product = &inner.settings.product_id;
            let origin = inner.host.origin();
            let entry = inner.state().entry.clone();
            let enrollment = entry.and_then(|entry| entry.enrollment);
            // Another Host knows no device under this digest, and need not learn it.
            let current = enrollment.as_ref().filter(|known| known.origin == origin);
            let request = PairRequest {
                pairing_code: code,
                device_name: inner.settings.device_name.clone(),
                device_public_key: key.signing_key().public_key(),
                machine_id: machine_id().map(|id| entry::machine_digest(product, &id)),
                expected_device_digest: Nullable(
                    current.map(|known| entry::device_digest(product, &known.installation)),
                ),
            };
            let attempt = Attempt {
                origin,
                product_id: product.clone(),
                key,
                request,
            };
            let entry = Entry {
                enrollment,
                attempt: Some(attempt.clone()),
            };
            inner.write(entry, |_| {})?;
            Ok(attempt)
        }))
        .await
    }

    async fn finish(self: &Arc<Self>, attempt: Attempt) -> Result<Installation> {
        if attempt.origin != self.host.origin() {
            return Err(IdentityError::PairingElsewhere(attempt.origin));
        }
        let mut request = attempt.request.clone();
        // A Host that knows another device of this machine names it, and the user has just approved
        // that this one takes its place. A second conflict means that somebody else is pairing now.
        for _ in 0..2 {
            match self.host.pair(&request).await? {
                Paired::Registered(answer) => return self.enroll(attempt, answer).await,
                Paired::Superseded(current) => request.expected_device_digest = current,
                Paired::CodeRejected => {
                    self.drop_attempt().await?;
                    return Err(IdentityError::CodeRejected);
                }
            }
        }
        Err(IdentityError::PairingBusy)
    }

    async fn enroll(
        self: &Arc<Self>,
        attempt: Attempt,
        answer: PairResponse,
    ) -> Result<Installation> {
        let installation = Installation {
            tenant_id: answer.tenant_id,
            device_id: answer.device_id,
        };
        let token = Held::new(answer.access_token, answer.expires_in.get())
            .ok_or(IdentityError::Answer(host::PAIR))?;
        let code = attempt.request.pairing_code;
        let entry = Entry {
            enrollment: Some(Enrollment {
                origin: attempt.origin,
                product_id: attempt.product_id,
                installation: installation.clone(),
                key: attempt.key,
            }),
            attempt: None,
        };
        let then = |state: &mut State| {
            state.forget();
            state.token = Some(token);
            state.paired_with = Some(code);
        };
        let inner = self.clone();
        finished(spawn_blocking(move || {
            // The Host chooses the ids, and may give the old ones again. The old keys would then go on
            // with the chain that they trusted, and not with the client of this pairing. Dead after
            // this, the device is no member, and still has the attempt.
            delete_member(&*inner.secrets, &inner.slot)?;
            inner.write(entry, then)
        }))
        .await?;
        Ok(installation)
    }

    async fn renew(self: &Arc<Self>) -> Result<SecretText> {
        let entry = self.state().entry()?.clone();
        let enrollment = entry.enrollment.ok_or(IdentityError::Unpaired)?;
        let here = self.host.origin();
        let unfinished = entry.attempt.is_some_and(|attempt| attempt.origin == here);
        if enrollment.origin != here {
            return Err(if unfinished {
                IdentityError::PairingUnfinished
            } else {
                IdentityError::InstalledElsewhere(enrollment.origin)
            });
        }
        let device = &enrollment.installation.device_id;
        match self.host.renew(device, &enrollment.key).await? {
            Renewed::Token(answer) => {
                let held = Held::new(answer.access_token, answer.expires_in.get())
                    .ok_or(IdentityError::Answer(host::TOKEN))?;
                let token = held.token.clone();
                let mut state = self.state();
                state.refused = None;
                state.token = Some(held);
                Ok(token)
            }
            Renewed::NotRegistered => {
                // The Host drops the old installation when it registers the new one.
                if unfinished {
                    return Err(IdentityError::PairingUnfinished);
                }
                let mut state = self.state();
                state.forget();
                state.revoked = true;
                Err(IdentityError::Revoked)
            }
            Renewed::Refused => {
                let mut state = self.state();
                let length = state
                    .refused
                    .map_or(REFUSAL_PAUSE, |pause| pause.length * 2);
                let length = length.min(LONGEST_REFUSAL_PAUSE);
                state.refused = Some(Pause {
                    length,
                    until: Instant::now() + length,
                });
                Err(IdentityError::Refused {
                    retry_after: length,
                })
            }
        }
    }

    /// Keeps the enrollment.
    async fn drop_attempt(self: &Arc<Self>) -> Result<()> {
        let entry = Entry {
            enrollment: self.state().entry()?.enrollment.clone(),
            attempt: None,
        };
        self.save(entry, |_| {}).await
    }

    async fn save(
        self: &Arc<Self>,
        entry: Entry,
        then: impl FnOnce(&mut State) + Send + 'static,
    ) -> Result<()> {
        let inner = self.clone();
        finished(spawn_blocking(move || inner.write(entry, then))).await
    }

    /// Writes first. What this process believes changes only after that, in the same call, so that
    /// nothing can come between the two.
    fn write(&self, entry: Entry, then: impl FnOnce(&mut State)) -> Result<()> {
        let last = self.state().entry.as_ref().and_then(Entry::tenant);
        let tenant = entry.tenant();
        if last != tenant {
            let kept = self.root.keep_homes(last.as_ref());
            kept.map_err(IdentityError::Homes)?;
        }
        if entry.enrollment.is_none() && entry.attempt.is_none() {
            delete(&*self.secrets, &self.slot)?;
        } else {
            self.secrets.write(&self.slot, &entry.encode())?;
        }
        self.root.set_tenant(tenant);
        let mut state = self.state();
        state.entry = Some(entry);
        then(&mut state);
        Ok(())
    }
}

impl State {
    /// Everything that a Host said about an enrollment.
    fn forget(&mut self) {
        self.token = None;
        self.revoked = false;
        self.refused = None;
        self.paired_with = None;
    }

    /// The installation that `code` made.
    fn paired(&self, code: &SecretText) -> Option<Installation> {
        if self.paired_with.as_ref() != Some(code) {
            return None;
        }
        let enrollment = self.enrollment().ok()?;
        Some(enrollment.installation.clone())
    }

    fn entry(&self) -> Result<&Entry> {
        self.entry.as_ref().ok_or(IdentityError::Entry)
    }

    fn enrollment(&self) -> Result<&Enrollment> {
        let enrollment = self.entry()?.enrollment.as_ref();
        if self.revoked {
            return Err(IdentityError::Revoked);
        }
        enrollment.ok_or(IdentityError::Unpaired)
    }

    fn usable_token(&self) -> Result<Option<SecretText>> {
        self.enrollment()?;
        if let Some(held) = &self.token
            && SystemTime::now() < held.renew_at
        {
            return Ok(Some(held.token.clone()));
        }
        let now = Instant::now();
        match self.refused {
            Some(pause) if now < pause.until => Err(IdentityError::Refused {
                retry_after: pause.until - now,
            }),
            _ => Ok(None),
        }
    }
}

impl Held {
    /// The lifetime counts from the receipt on the clock of this device, so that a clock that is
    /// wrong does not matter. The wall clock also runs while the machine sleeps.
    fn new(token: SecretText, seconds: i64) -> Option<Self> {
        let lifetime = Duration::from_secs(seconds.unsigned_abs());
        // A token that lives shorter than the margin is still used for half of its life.
        let margin = RENEWAL_MARGIN.min(lifetime / 2);
        let renew_at = SystemTime::now().checked_add(lifetime - margin)?;
        Some(Self { token, renew_at })
    }
}

/// Reads the name of the entry, or makes one. No entry exists before its name is durable, so a file
/// that is cut short names none.
fn slot(root: &Path) -> io::Result<String> {
    let mut file = Directory::open(root)?.open_or_create_file(Path::new(SLOT_FILE))?;
    if let Some(slot) = named_slot(&mut file)? {
        return Ok(slot);
    }
    let mut random = [0; SLOT_CHARS / 2];
    getrandom::fill(&mut random).map_err(io::Error::other)?;
    let name = base16ct::lower::encode_string(&random);
    file.set_len(0)?;
    file.rewind()?;
    file.write_all(name.as_bytes())?;
    file.sync_all()?;
    Ok(format!("byok-device-{name}"))
}

/// Without a root, or without a whole name in it, no pairing has begun.
fn existing_slot(root: &Path) -> io::Result<Option<String>> {
    let file = Directory::open(root).and_then(|root| root.open_file(Path::new(SLOT_FILE)));
    match file {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        file => named_slot(&mut file?),
    }
}

fn named_slot(file: &mut File) -> io::Result<Option<String>> {
    let mut text = Vec::new();
    file.read_to_end(&mut text)?;
    let name = String::from_utf8(text).ok().filter(|name| {
        name.len() == SLOT_CHARS && name.bytes().all(|byte| byte.is_ascii_hexdigit())
    });
    Ok(name.map(|name| format!("byok-device-{name}")))
}
