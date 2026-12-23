//! What makes this device a member, and the way back to it after a restart.

use super::random;
use crate::identity::{Installation, Secrets};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as BASE64URL;
use byok_platform::key_store::KeyStoreError;
use byok_store::{MemberStore, StoreError};
use byok_wire::hpke::P256PublicKey;
use byok_wire::member::{
    AnchorError, ChainError, MemberBundle, MemberChain, MemberKeys, PairingVerification,
};
use byok_wire::v9::Positive;
use byok_wire::v9::common::{ContentHash, NonEmpty};
use byok_wire::v9::sealed::SealedChainHead;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::panic::resume_unwind;
use std::sync::Arc;
use tokio::task::spawn_blocking;
use zeroize::Zeroizing;

/// Why this device is no member, or not any more. No variant holds a key or a text of the Host.
#[derive(Debug, thiserror::Error)]
pub enum MemberError {
    #[error(transparent)]
    KeyStore(#[from] KeyStoreError),
    #[error(transparent)]
    Store(#[from] StoreError),
    /// Only [`Custody::forget`] and a new pairing help. A new key in its place would silently be
    /// another member.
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
}

type Result<T, E = MemberError> = std::result::Result<T, E>;

/// What the client sends back through the Host after it added the device.
#[derive(Clone, Copy, Debug)]
pub struct Relay<'a> {
    pub client: &'a MemberBundle,
    /// The chain head at the `add` of this device.
    pub head: &'a SealedChainHead,
    pub mac: &'a str,
}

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
    /// `entry` names the keys in `secrets`. It belongs to one device root, like the entry of
    /// [`Identity`](crate::identity::Identity), and is another one than that.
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

    /// Trusts a chain because the client that the user paired with added this device to it, and keeps
    /// what [`Self::resume`] needs. `entries` is the whole chain.
    pub async fn approve(
        &self,
        keys: MemberKeys,
        pairing: &PairingVerification,
        relay: Relay<'_>,
        entries: &[String],
    ) -> Result<Member> {
        if !pairing.verify_client_mac(relay.client, relay.head, relay.mac) {
            return Err(MemberError::Relay);
        }
        let own = keys.bundle();
        let approver = relay.client.signing_key().clone();
        let tenant = self.tenant.clone();
        let head = Some(relay.head);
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
        let keys = self.keys().await?.ok_or(MemberError::NotApproved)?;
        let record = self.store.load().await?.ok_or(MemberError::NotApproved)?;
        let approval = Approval::decode(&record).ok_or(MemberError::Record)?;
        // The record of an earlier installation stays until a client approves this one.
        if approval.own.id() != keys.id() {
            return Err(MemberError::NotApproved);
        }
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
