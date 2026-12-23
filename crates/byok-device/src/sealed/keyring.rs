//! The scope keys of a verified member, and the checks before a content is used.

use super::custody::{Custody, Member, MemberError};
use async_trait::async_trait;
use byok_kernel::device::OpenFault;
use byok_wire::member::{MemberChain, MemberId};
use byok_wire::sealed::{
    Binding, OpenError, Opened, Opener, PackageError, ScopeEpoch, ScopeKey, ScopeKeyPackage,
    SealedContent, Sealer,
};
use byok_wire::v9::Positive;
use byok_wire::v9::common::NonEmpty;
use byok_wire::v9::json::Object;
use byok_wire::v9::sealed::{SealedCategory, SealedFields, TaskSealing};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Mutex, MutexGuard};
use tokio::sync::Notify;

use crate::executions::Unsealable;

/// `SEALED_PAYLOAD_MAX_CONTENT_LENGTH` of the TypeScript SDK.
const MAX_CONTENT_BYTES: usize = 2 * 1024 * 1024;

/// What the Host holds for the members. Nothing that it answers is trusted.
///
/// A call ends by itself: everything else that opens a content waits for it.
#[async_trait]
pub trait MemberHost: Send + Sync {
    /// The JSON texts of all chain entries after `seq`, in order. The first entry follows 0.
    async fn chain(&self, seq: i64) -> Result<Vec<String>, NoData>;

    /// The JSON text of the key package of this device for one epoch of a scope.
    async fn key_package(
        &self,
        scope_id: &NonEmpty,
        epoch: Positive,
    ) -> Result<Option<String>, NoData>;
}

/// Why the Host gave no member data.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum NoData {
    /// It did not answer, or not with what was asked for. Another try can go better.
    #[error("the Host gave no member data: {0}")]
    Unreachable(String),
    /// The same request gets the same answer.
    #[error("the Host refused the member data: {0}")]
    Refused(String),
}

/// Why a content is not used. It is for the log of this device.
#[derive(Debug, thiserror::Error)]
pub enum Why {
    #[error(transparent)]
    Host(#[from] NoData),
    #[error(transparent)]
    Member(#[from] MemberError),
    #[error("this device lost its membership: {0}")]
    Lost(String),
    #[error("this version seals neither Agent messages nor memory projections")]
    Unsupported,
    #[error("the routine template has expired")]
    Expired,
    #[error("the task does not seal its input")]
    NotSealed,
    #[error("the steer was applied before")]
    Replayed,
    #[error("the scope is not on the member chain, or it was shredded")]
    ScopeUnknown,
    #[error("the policy of the scope does not name this device")]
    NotInScope,
    #[error("the scope is shared with another device")]
    SharedScope,
    #[error("the task seals less than the policy of the scope asks for")]
    BelowPolicy,
    #[error("the Host has no key package for this epoch")]
    NoPackage,
    #[error("the sender of the key package is no current member of the scope")]
    PackageSender,
    #[error(transparent)]
    Package(#[from] PackageError),
    #[error("the content does not open: {0}")]
    Open(#[from] OpenError),
    #[error("the chain head of the content is not on the verified chain")]
    ForeignHead,
    #[error("the sender of the content is no current member")]
    SenderGone,
    #[error("the sender of the content was not in the scope at its chain head")]
    SenderNotInScope,
    #[error("no key of this scope is known to the current members alone")]
    NoFreshKey,
}

impl Why {
    /// The content itself has no fault that is known. It can open at another try.
    pub fn is_passing(&self) -> bool {
        matches!(self, Self::Host(NoData::Unreachable(_)))
            || matches!(self, Self::Member(error) if error.is_passing())
    }
}

/// A content that must not be used.
#[derive(Debug, thiserror::Error)]
#[error("{why}")]
pub struct Refusal {
    /// What the Host may know.
    pub fault: OpenFault,
    pub why: Why,
}

impl From<Why> for Refusal {
    fn from(why: Why) -> Self {
        let fault = match &why {
            Why::Expired | Why::BelowPolicy | Why::Open(OpenError::PolicyMismatch) => {
                OpenFault::PolicyMismatch
            }
            Why::Open(OpenError::ContentMacMismatch) => OpenFault::ContentMismatch,
            Why::Open(OpenError::OpenFailed)
            | Why::ForeignHead
            | Why::SenderGone
            | Why::SenderNotInScope
            | Why::Replayed => OpenFault::OpenFailed,
            Why::Open(OpenError::KeyUnavailable)
            | Why::Host(_)
            | Why::Member(_)
            | Why::Lost(_)
            | Why::Unsupported
            | Why::NotSealed
            | Why::ScopeUnknown
            | Why::NotInScope
            | Why::SharedScope
            | Why::NoPackage
            | Why::PackageSender
            | Why::Package(_)
            | Why::NoFreshKey => OpenFault::KeyUnavailable,
        };
        Self { fault, why }
    }
}

/// The keys that a verified member opened.
///
/// One content opens at a time, so nothing moves the chain between a check and what relies on it.
/// Sealing waits for no Host.
pub struct Keyring {
    pub(super) custody: Custody,
    host: Box<dyn MemberHost>,
    /// Held while the Host is asked. Only its holder changes `state`.
    turn: tokio::sync::Mutex<()>,
    state: Mutex<State>,
    lost: Notify,
}

struct State {
    /// The error says why this run lost the member. There are no keys then.
    member: Result<Member, String>,
    epochs: BTreeMap<(String, Positive), Epoch>,
}

struct Epoch {
    key: ScopeKey,
    /// The member that wrapped the key.
    sender: MemberId,
    /// The newest chain head of a content that this key opened. An honest member changes the key when
    /// somebody leaves, so whoever left before that head does not have this one.
    fresh: Option<Positive>,
}

impl fmt::Debug for Keyring {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Keyring")
            .field("custody", &self.custody)
            .finish_non_exhaustive()
    }
}

impl Keyring {
    pub fn new(custody: Custody, host: Box<dyn MemberHost>, member: Member) -> Self {
        Self {
            custody,
            host,
            turn: tokio::sync::Mutex::default(),
            state: Mutex::new(State {
                member: Ok(member),
                epochs: BTreeMap::new(),
            }),
            lost: Notify::new(),
        }
    }

    /// Returns when this device is no member any more, and why.
    pub(super) async fn lost(&self) -> MemberError {
        loop {
            let news = self.lost.notified();
            if let Err(why) = &self.state().member {
                return MemberError::Lost(why.clone());
            }
            news.await;
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("keyring state poisoned")
    }

    /// Whether this device may take a task with this policy, and seal its output. A task without a
    /// sealed input has nothing else to check.
    pub(super) async fn admit(&self, sealing: &TaskSealing) -> Result<(), Refusal> {
        let _turn = self.turn.lock().await;
        self.catch_up().await?;
        Ok(self.state().floor(sealing)?)
    }

    /// Opens a content, and gives what `read` makes of it after every check of its header.
    pub(super) async fn open<T>(
        &self,
        sealing: &TaskSealing,
        binding: &Binding,
        fields: &SealedFields,
        read: impl FnOnce(&Opened<'_>) -> Result<T, OpenError>,
    ) -> Result<T, Refusal> {
        let _turn = self.turn.lock().await;
        self.catch_up().await?;
        self.state().floor(sealing)?;
        let epoch = fields.scope.epoch;
        if fields.scope.id != sealing.scope_id || epoch < sealing.epoch {
            return Err(Why::Open(OpenError::PolicyMismatch).into());
        }
        self.fetch(&sealing.scope_id, epoch).await?;
        let content = {
            let state = self.state();
            let opener = Opener {
                scope_key: &state.epoch(&sealing.scope_id, epoch)?.key,
                scope_id: &sealing.scope_id,
                min_epoch: sealing.epoch,
                binding,
            };
            // A ciphertext in a blob does not open: this version downloads none.
            let opened = opener.open(fields, None, MAX_CONTENT_BYTES);
            read(&opened.map_err(Why::Open)?)
        };
        if self.state().head()? < fields.chain_head.seq {
            // Without the newer entries nobody can say who the sender is.
            self.catch_up().await.map_err(|why| Refusal {
                fault: OpenFault::OpenFailed,
                why,
            })?;
        }
        let mut state = self.state();
        state.check_sender(fields)?;
        state.floor(sealing)?;
        let content = content.map_err(Why::Open)?;
        if let Some(epoch) = state.epochs.get_mut(&at(&sealing.scope_id, epoch)) {
            epoch.fresh = epoch.fresh.max(Some(fields.chain_head.seq));
        }
        Ok(content)
    }

    /// Whether [`Self::seal`] has a key now.
    pub(super) fn can_seal(&self, sealing: &TaskSealing) -> Result<(), Refusal> {
        self.state().sealing_epoch(sealing)?;
        Ok(())
    }

    /// Seals a task output for the members that are current now.
    pub(super) fn seal(
        &self,
        sealing: &TaskSealing,
        binding: &Binding,
        content: &Object,
    ) -> Result<SealedFields, Unsealable> {
        let state = self.state();
        let (epoch, key) = state.sealing_epoch(sealing).map_err(|_| Unsealable::Key)?;
        let member = state.member().map_err(|_| Unsealable::Key)?;
        let sealer = Sealer {
            scope_key: key,
            scope_id: &sealing.scope_id,
            epoch,
            chain_head: &member.approval.head,
            sender: member.keys.id(),
            category: SealedCategory::TaskOutput,
            binding,
        };
        match sealer.seal(content, MAX_CONTENT_BYTES, &mut super::random()) {
            Ok(SealedContent::Inline(fields)) => Ok(fields),
            // This version uploads no blob.
            Ok(SealedContent::Blob(_)) | Err(_) => Err(Unsealable::Report),
        }
    }

    /// Takes the new entries of the chain. A chain that breaks a rule or that leaves this device out
    /// ends the member for this run. The caller holds `turn`.
    async fn catch_up(&self) -> Result<(), Why> {
        let head = self.state().head()?;
        let entries = self.host.chain(head.get()).await?;
        if entries.is_empty() {
            return Ok(());
        }
        let entries: Vec<_> = entries.iter().map(String::as_str).collect();
        let (keys, approval, chain) = {
            let state = self.state();
            let member = state.member()?;
            let chain = member.chain.apply(&entries);
            (member.keys.clone(), member.approval.clone(), chain)
        };
        let accepted = match chain {
            Ok(chain) => {
                let accepted = self.custody.accept(&keys, approval, &chain).await;
                accepted.map(|approval| (chain, approval))
            }
            Err(error) => Err(error.into()),
        };
        let mut state = self.state();
        match accepted {
            Ok((chain, approval)) => {
                state.member = Ok(Member {
                    keys,
                    chain,
                    approval,
                });
                state.drop_unusable();
                Ok(())
            }
            // The head is not stored, so the entries come again.
            Err(error @ MemberError::Store(_)) => Err(error.into()),
            Err(error) => {
                state.member = Err(error.to_string());
                state.epochs.clear();
                // Before anybody waits, it is kept for the one who comes.
                self.lost.notify_one();
                Err(error.into())
            }
        }
    }

    /// Gets the key of an epoch, unless it is there. The caller holds `turn` and has caught up.
    async fn fetch(&self, scope_id: &NonEmpty, epoch: Positive) -> Result<(), Why> {
        if self.state().epochs.contains_key(&at(scope_id, epoch)) {
            return Ok(());
        }
        let package = self.host.key_package(scope_id, epoch).await?;
        let package = ScopeKeyPackage::from_json(&package.ok_or(Why::NoPackage)?)?;
        let mut state = self.state();
        let member = state.member()?;
        let sender = package.sender();
        // The signing key comes from the verified chain, never from the Host.
        let wrapped_by = member
            .chain
            .member(sender)
            .filter(|_| is_reader(&member.chain, scope_id, sender))
            .ok_or(Why::PackageSender)?;
        let keys = &member.keys;
        let kem = keys
            .next_kem()
            .filter(|next| next.epoch() == package.recipient_kem_epoch())
            .unwrap_or(keys.kem());
        let scope = ScopeEpoch {
            tenant_id: self.custody.tenant.clone(),
            scope_id: scope_id.clone(),
            epoch,
        };
        let key = package.open(&scope, keys.id(), kem, wrapped_by.signing_key())?;
        let opened = Epoch {
            key,
            sender: sender.clone(),
            fresh: None,
        };
        state.epochs.insert(at(scope_id, epoch), opened);
        Ok(())
    }
}

fn at(scope_id: &NonEmpty, epoch: Positive) -> (String, Positive) {
    (scope_id.as_str().to_owned(), epoch)
}

/// Whether a current member is in the current policy of a scope.
fn is_reader(chain: &MemberChain, scope_id: &NonEmpty, member: &MemberId) -> bool {
    chain
        .recipients(scope_id.as_str())
        .any(|reader| reader.id() == member)
}

impl State {
    fn member(&self) -> Result<&Member, Why> {
        self.member.as_ref().map_err(|why| Why::Lost(why.clone()))
    }

    fn head(&self) -> Result<Positive, Why> {
        Ok(self.member()?.approval.head.seq)
    }

    fn epoch(&self, scope_id: &NonEmpty, epoch: Positive) -> Result<&Epoch, Why> {
        let epoch = self.epochs.get(&at(scope_id, epoch));
        epoch.ok_or(Why::Open(OpenError::KeyUnavailable))
    }

    /// The scope is one that this device may use, and the task seals at least what its policy asks
    /// for. A Host could otherwise leave a category out and get it in plain.
    fn floor(&self, sealing: &TaskSealing) -> Result<(), Why> {
        let member = self.member()?;
        usable(member, sealing.scope_id.as_str())?;
        let policy = member.chain.scope(sealing.scope_id.as_str());
        let asked = policy.map_or(&[][..], |policy| &policy.categories);
        if asked
            .iter()
            .all(|asked| sealing.categories.contains(*asked))
        {
            Ok(())
        } else {
            Err(Why::BelowPolicy)
        }
    }

    /// The header only claims a sender and what it saw of the chain.
    fn check_sender(&self, fields: &SealedFields) -> Result<(), Why> {
        let chain = &self.member().map_err(|_| Why::ForeignHead)?.chain;
        let head = &fields.chain_head;
        let sender = MemberId::new(fields.sender.as_str()).map_err(|_| Why::SenderGone)?;
        if chain.hash_at(head.seq) != Some(&head.hash) {
            return Err(Why::ForeignHead);
        }
        if chain.member(&sender).is_none() {
            return Err(Why::SenderGone);
        }
        let policy = chain.scope_at(fields.scope.id.as_str(), head.seq);
        if policy.is_some_and(|policy| policy.members.contains(&sender)) {
            Ok(())
        } else {
            Err(Why::SenderNotInScope)
        }
    }

    /// The newest key that nobody has who left the scope.
    fn sealing_epoch(&self, sealing: &TaskSealing) -> Result<(Positive, &ScopeKey), Why> {
        let member = self.member()?;
        let scope_id = sealing.scope_id.as_str();
        usable(member, scope_id)?;
        let is_fresh = |epoch: &Epoch| {
            epoch
                .fresh
                .is_some_and(|seq| !member.chain.lost_reader_since(scope_id, seq))
        };
        self.epochs
            .iter()
            .rev()
            .filter(|((scope, epoch), _)| scope == scope_id && *epoch >= sealing.epoch)
            .find(|(_, epoch)| is_fresh(epoch))
            .map(|((_, number), epoch)| (*number, &epoch.key))
            .ok_or(Why::NoFreshKey)
    }

    /// Wipes the keys of scopes that this device may not use any more, and those of senders that
    /// left. What such a key was fresh for goes with it.
    fn drop_unusable(&mut self) {
        let Ok(member) = &self.member else {
            return;
        };
        self.epochs.retain(|(scope_id, _), epoch| {
            let mut readers = member.chain.recipients(scope_id);
            usable(member, scope_id).is_ok() && readers.any(|reader| *reader.id() == epoch.sender)
        });
    }
}

/// The current policy names this device, and no other one: the other readers are clients.
fn usable(member: &Member, scope_id: &str) -> Result<(), Why> {
    let policy = member.chain.scope(scope_id).ok_or(Why::ScopeUnknown)?;
    let own = member.keys.id();
    if !policy.members.contains(own) {
        return Err(Why::NotInScope);
    }
    let mut others = member.chain.recipients(scope_id);
    if others.any(|other| other.id() != own && other.device_id().is_some()) {
        return Err(Why::SharedScope);
    }
    Ok(())
}
