//! What makes this device a member, and the way back to it after a restart.

use super::http::HttpMembers;
use super::keyring::{MemberHost as _, NoData};
use super::random;
use crate::identity::{Identity, IdentityError, Installation, Secrets, pairing_entry};
use crate::mailbox::pause;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as BASE64URL;
use byok_platform::key_store::KeyStoreError;
use byok_store::{MemberStore, StoreError};
use byok_wire::hpke::P256PublicKey;
use byok_wire::member::http::{ClientRelay, PAIRING_MS, Registration};
use byok_wire::member::{
    AnchorError, ChainError, MemberBundle, MemberChain, MemberKeys, PairingVerification,
};
use byok_wire::v10::Positive;
use byok_wire::v10::common::{ContentHash, NonEmpty};
use byok_wire::v10::sealed::SealedChainHead;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::panic::resume_unwind;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;
use tokio::task::spawn_blocking;
use tokio::time::sleep;
use zeroize::Zeroizing;

/// Why this device is no member, or not any more. No variant holds a key or a text of the Host.
#[derive(Debug, thiserror::Error)]
pub enum MemberError {
    #[error(transparent)]
    KeyStore(#[from] KeyStoreError),
    #[error(transparent)]
    Store(#[from] StoreError),
    /// Only a new pairing helps. A new key in its place would silently be another member.
    #[error("the member keys in the key store are not ones that this version wrote")]
    Keys,
    #[error("the stored membership is not one that this version wrote")]
    Record,
    #[error("no client approved this installation as a member")]
    NotApproved,
    #[error("the answer of the client does not verify under the pairing secret")]
    Relay,
    #[error(transparent)]
    Anchor(#[from] AnchorError),
    #[error(transparent)]
    Chain(#[from] ChainError),
    /// The Host left something out that this device has already seen, such as a removal.
    #[error("the member chain does not contain the head that this device verified before")]
    Rewound,
    #[error("this device is no longer a current member")]
    Removed,
    #[error("the member chain names a KEM key that this device does not have")]
    KemKey,
    #[error(transparent)]
    Host(#[from] NoData),
    #[error("no client approved this device in time")]
    Expired,
    /// After it was one.
    #[error("this device lost its membership: {0}")]
    Lost(String),
}

impl MemberError {
    /// Nothing is known against this device. Another try can go better.
    pub fn is_passing(&self) -> bool {
        matches!(self, Self::Store(_) | Self::Host(NoData::Unreachable(_)))
    }
}

/// The longest pause while a user waits for the approval.
const APPROVAL_PAUSE: Duration = Duration::from_secs(15);

fn unix_ms() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.unwrap_or_default().as_millis() as u64
}

type Result<T, E = MemberError> = std::result::Result<T, E>;

/// Keeps the member of one installation: see the [module](super) for what is where.
#[derive(Clone)]
pub struct Custody {
    secrets: Arc<dyn Secrets>,
    entry: String,
    store: Arc<dyn MemberStore>,
    pub(super) tenant: NonEmpty,
    pub(super) device: NonEmpty,
}

impl fmt::Debug for Custody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Custody")
            .field("entry", &self.entry)
            .finish_non_exhaustive()
    }
}

/// A verified member. The chain is the one that the Host cannot forge.
#[derive(Debug)]
pub struct Member {
    pub(super) keys: Arc<MemberKeys>,
    pub(super) chain: MemberChain,
    pub(super) approval: Approval,
}

/// The public state. It is stored as one record, so its parts always belong together.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Approval {
    /// The bundle as the client approved it. [`MemberChain::from_anchor`] looks for exactly this one,
    /// and [`MemberKeys::bundle`] is another one after a rotation of the KEM key.
    own: MemberBundle,
    approver: P256PublicKey,
    /// The `add` of this device.
    anchor: SealedChainHead,
    /// The newest head that this device verified. It only moves forward.
    pub(super) head: SealedChainHead,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    /// The JSON text of the bundle.
    own: String,
    approver: String,
    anchor: Point,
    head: Point,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Point {
    seq: i64,
    hash: String,
}

impl Point {
    fn of(head: &SealedChainHead) -> Self {
        Self {
            seq: head.seq.get(),
            hash: head.hash.as_str().to_owned(),
        }
    }

    fn read(self) -> Option<SealedChainHead> {
        Some(SealedChainHead {
            seq: Positive::new(self.seq).ok()?,
            hash: ContentHash::new(self.hash).ok()?,
        })
    }
}

impl Approval {
    fn encode(&self) -> String {
        let record = Record {
            own: self.own.to_json(),
            approver: BASE64URL.encode(self.approver.to_bytes()),
            anchor: Point::of(&self.anchor),
            head: Point::of(&self.head),
        };
        serde_json::to_string(&record).expect("strings and integers have a JSON form")
    }

    fn decode(text: &str) -> Option<Self> {
        let record: Record = serde_json::from_str(text).ok()?;
        let approver = BASE64URL.decode(record.approver).ok()?;
        Some(Self {
            own: MemberBundle::from_json(&record.own).ok()?,
            approver: P256PublicKey::from_bytes(&approver).ok()?,
            anchor: record.anchor.read()?,
            head: record.head.read()?,
        })
    }
}

fn texts(entries: &[String]) -> Vec<&str> {
    entries.iter().map(String::as_str).collect()
}

fn contains(chain: &MemberChain, head: &SealedChainHead) -> bool {
    chain.hash_at(head.seq) == Some(&head.hash)
}

impl Custody {
    /// The member of the installation that `identity` has now. `secrets` is the key store of the
    /// identity, which deletes the member with the pairing.
    pub fn of(
        identity: &Identity,
        secrets: Arc<dyn Secrets>,
        store: Arc<dyn MemberStore>,
    ) -> Result<Self, IdentityError> {
        let installation = identity.installation().ok_or(IdentityError::Unpaired)?;
        Ok(Self::new(
            &installation,
            secrets,
            identity.member_entry(),
            store,
        ))
    }

    /// `entry` names the keys in `secrets`. It belongs to one device root, like the entry of
    /// [`Identity`], and is another one than that.
    pub fn new(
        installation: &Installation,
        secrets: Arc<dyn Secrets>,
        entry: String,
        store: Arc<dyn MemberStore>,
    ) -> Self {
        let id = |text: &str| NonEmpty::new(text).expect("the ids of an installation have text");
        Self {
            secrets,
            entry,
            store,
            tenant: id(installation.tenant_id.as_str()),
            device: id(installation.device_id.as_str()),
        }
    }

    /// The keys of this installation as a member, made and stored on the first call. The Host keeps
    /// the first bundle of a device, so a repetition gives the same one. The keys of an earlier
    /// installation are replaced.
    pub async fn enroll(&self) -> Result<MemberKeys> {
        if let Some(keys) = self.keys().await? {
            return Ok(keys);
        }
        let device = Some(self.device.clone());
        let keys = MemberKeys::generate(self.tenant.clone(), device, &mut random());
        let record = keys.to_record();
        self.blocking(move |secrets, entry| secrets.write(entry, record.as_bytes()))
            .await?;
        Ok(keys)
    }

    /// Keeps the secret that the user carried from the client, after the pairing that came with it.
    /// [`Membership::run`](super::Membership::run) does the rest, also after a restart.
    pub async fn begin(&self, pairing: &PairingVerification) -> Result<()> {
        self.enroll().await?;
        let input = pairing.to_input(&self.device);
        let since = unix_ms().to_string();
        let mut text = Zeroizing::new(String::with_capacity(since.len() + 1 + input.len()));
        text.push_str(&since);
        text.push(' ');
        text.push_str(&input);
        self.blocking(move |secrets, entry| secrets.write(&pairing_entry(entry), text.as_bytes()))
            .await
    }

    /// The secret of the pairing of this installation, while the client can still answer.
    async fn pending(&self) -> Result<PairingVerification> {
        let stored = self
            .blocking(|secrets, entry| {
                let stored = secrets.read(&pairing_entry(entry))?;
                Ok(stored.map(Zeroizing::new))
            })
            .await?;
        let text = stored
            .as_ref()
            .and_then(|stored| std::str::from_utf8(stored).ok());
        let (since, input) = text
            .and_then(|text| text.split_once(' '))
            .ok_or(MemberError::NotApproved)?;
        let (device, pairing) =
            PairingVerification::from_input(input).map_err(|_| MemberError::NotApproved)?;
        if device != self.device {
            return Err(MemberError::NotApproved);
        }
        // A clock that is behind the start says nothing about the age.
        let age = since
            .parse()
            .ok()
            .and_then(|since| unix_ms().checked_sub(since));
        let valid = age.is_some_and(|age| age < PAIRING_MS);
        valid.then_some(pairing).ok_or(MemberError::Expired)
    }

    async fn drop_pending(&self) -> Result<()> {
        self.blocking(|secrets, entry| secrets.delete(&pairing_entry(entry)))
            .await
    }

    /// The member of this installation: the one that a client approved before, or the one of a pairing
    /// that waits for its client. It tries again as long as nothing is known against this device, and
    /// says in `trouble` why it has to.
    pub(super) async fn join(
        &self,
        host: &HttpMembers,
        trouble: &watch::Sender<String>,
    ) -> Result<Member> {
        let (mut tries, mut registered) = (0, false);
        loop {
            let tried = match self.approval().await {
                Ok(_) => self.rejoin(host).await.map(Some),
                Err(MemberError::NotApproved) => self.pair(host, &mut registered).await,
                Err(error) => Err(error),
            };
            match tried {
                Ok(Some(member)) => return Ok(member),
                Ok(None) => {}
                Err(error) if error.is_passing() => {
                    let error = error.to_string();
                    trouble.send_if_modified(|last| {
                        let is_new = *last != error;
                        *last = error;
                        is_new
                    });
                }
                Err(error) => return Err(error),
            }
            // A user waits for the first approval.
            let longest = if registered {
                APPROVAL_PAUSE
            } else {
                Duration::MAX
            };
            sleep(pause(tries).min(longest)).await;
            tries += 1;
        }
    }

    async fn rejoin(&self, host: &HttpMembers) -> Result<Member> {
        self.drop_pending().await?;
        self.resume(&host.chain(0).await?).await
    }

    /// `None` until the client has answered. The secret goes when it is of no use any more.
    async fn pair(&self, host: &HttpMembers, registered: &mut bool) -> Result<Option<Member>> {
        let paired = self.try_to_pair(host, registered).await;
        let ends = match &paired {
            Ok(member) => member.is_some(),
            Err(MemberError::NotApproved) => false,
            Err(error) => !error.is_passing(),
        };
        if ends {
            // The next start does this again when it fails now.
            let _ = self.drop_pending().await;
        }
        paired
    }

    async fn try_to_pair(
        &self,
        host: &HttpMembers,
        registered: &mut bool,
    ) -> Result<Option<Member>> {
        let pairing = self.pending().await?;
        let keys = self.enroll().await?;
        if !*registered {
            let member = keys.bundle();
            let mac = pairing.device_mac(&self.tenant, &member);
            let mac = mac.map_err(|_| MemberError::Keys)?;
            host.register(&Registration { member, mac }).await?;
            *registered = true;
        }
        let relay = host.relay().await?.filter(|relay| {
            // The Host may have changed it. The one of the client can still come.
            pairing.verify_client_mac(&relay.client, &relay.head, &relay.mac)
        });
        let Some(relay) = relay else {
            return Ok(None);
        };
        let entries = host.chain(0).await?;
        // The Host may have taken its time.
        self.pending().await?;
        self.approve(keys, &pairing, &relay, &entries)
            .await
            .map(Some)
    }

    /// Trusts a chain because the client that the user paired with added this device to it, and keeps
    /// what [`Self::resume`] needs. `entries` is the whole chain.
    pub async fn approve(
        &self,
        keys: MemberKeys,
        pairing: &PairingVerification,
        relay: &ClientRelay,
        entries: &[String],
    ) -> Result<Member> {
        if !pairing.verify_client_mac(&relay.client, &relay.head, &relay.mac) {
            return Err(MemberError::Relay);
        }
        let own = keys.bundle();
        let approver = relay.client.signing_key().clone();
        let tenant = self.tenant.clone();
        let head = Some(&relay.head);
        let anchored = MemberChain::from_anchor(tenant, &texts(entries), &own, &approver, head)?;
        let approval = Approval {
            own,
            approver,
            anchor: relay.head.clone(),
            head: relay.head.clone(),
        };
        let approval = self.accept(&keys, approval, &anchored.chain).await?;
        Ok(Member {
            keys: Arc::new(keys),
            chain: anchored.chain,
            approval,
        })
    }

    /// Walks the whole chain again. It has to contain what this device verified before, so a Host
    /// cannot take a removal back.
    pub async fn resume(&self, entries: &[String]) -> Result<Member> {
        let (keys, approval) = self.approval().await?;
        let anchored = MemberChain::from_anchor(
            self.tenant.clone(),
            &texts(entries),
            &approval.own,
            &approval.approver,
            None,
        )?;
        let chain = anchored.chain;
        if !contains(&chain, &approval.anchor) || !contains(&chain, &approval.head) {
            return Err(MemberError::Rewound);
        }
        let approval = self.accept(&keys, approval, &chain).await?;
        Ok(Member {
            keys: Arc::new(keys),
            chain,
            approval,
        })
    }

    /// What an earlier approval left.
    async fn approval(&self) -> Result<(MemberKeys, Approval)> {
        let keys = self.keys().await?.ok_or(MemberError::NotApproved)?;
        let record = self.store.load().await?.ok_or(MemberError::NotApproved)?;
        let approval = Approval::decode(&record).ok_or(MemberError::Record)?;
        // The record of an earlier installation stays until a client approves this one.
        if approval.own.id() != keys.id() {
            return Err(MemberError::NotApproved);
        }
        Ok((keys, approval))
    }

    /// Drops the keys. Without them the stored record names nobody, so this is one write.
    pub async fn forget(&self) -> Result<()> {
        self.blocking(|secrets, entry| secrets.delete(entry)).await
    }

    /// Every verified chain goes through here before anything is opened with it. The new head is stored
    /// first, also when it removes this device: the Host cannot hide that later.
    pub(super) async fn accept(
        &self,
        keys: &MemberKeys,
        approval: Approval,
        chain: &MemberChain,
    ) -> Result<Approval> {
        let head = chain.head().ok_or(MemberError::Removed)?.clone();
        let approval = Approval { head, ..approval };
        self.store.save(approval.encode()).await?;
        let current = chain.member(keys.id()).ok_or(MemberError::Removed)?;
        // The current key, or the next one of a rotation whose entry is already on the chain.
        let mut kems = [Some(keys.kem()), keys.next_kem()].into_iter().flatten();
        if !kems.any(|kem| kem.public_key() == *current.kem_key()) {
            return Err(MemberError::KemKey);
        }
        Ok(approval)
    }

    /// The stored keys, when they are those of this installation.
    async fn keys(&self) -> Result<Option<MemberKeys>> {
        let stored = self
            .blocking(|secrets, entry| Ok(secrets.read(entry)?.map(Zeroizing::new)))
            .await?;
        let Some(stored) = stored else {
            return Ok(None);
        };
        let record = std::str::from_utf8(&stored).map_err(|_| MemberError::Keys)?;
        let keys = MemberKeys::from_record(record).map_err(|_| MemberError::Keys)?;
        let is_own = *keys.tenant_id() == self.tenant
            && keys.bundle().device_id() == Some(self.device.as_str());
        Ok(is_own.then_some(keys))
    }

    /// The key store may take its time.
    async fn blocking<T: Send + 'static>(
        &self,
        call: impl FnOnce(&dyn Secrets, &str) -> Result<T, KeyStoreError> + Send + 'static,
    ) -> Result<T> {
        let (secrets, entry) = (self.secrets.clone(), self.entry.clone());
        match spawn_blocking(move || call(&*secrets, &entry)).await {
            Ok(result) => Ok(result?),
            Err(error) => resume_unwind(error.into_panic()),
        }
    }
}
