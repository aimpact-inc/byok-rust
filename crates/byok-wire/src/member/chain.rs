//! The signed chain that says who the members are and who may read which scope. The Host stores
//! it, so every rule here holds against the Host.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use super::bundle::{sign_kem, verify_kem};
use super::{KemKey, MemberBundle, MemberError, MemberId, MemberKeys};
use crate::base64url::Base64;
use crate::canonical::canonical_json;
use crate::crypto::{sha256, sign, signature_matches};
use crate::hpke::P256PublicKey;
use crate::object;
use crate::scalar::digest_text;
use crate::sealed::is_category_list;
use crate::typed::{Text as _, Version, next, nullable_text, positive, public_jwk, text};
use crate::v10::Positive;
use crate::v10::common::{ContentHash, NonEmpty};
use crate::v10::sealed::{SealedCategory, SealedChainHead};

/// The longest entry that a Host takes.
pub const MAX_CHAIN_ENTRY_BYTES: usize = 65_536;
/// The longest chain that a TypeScript device reads: 64 pages of 256 entries.
pub const MAX_CHAIN_ENTRIES: usize = 16_384;

const DOMAIN: &[u8] = b"byok-member-chain-v1\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ChainFailure {
    #[error("the entry or the chain is over its size limit")]
    TooLong,
    #[error("the entry is malformed")]
    Entry,
    #[error("the entry does not follow the head of the chain")]
    Link,
    #[error("the signer may not make this change")]
    Signer,
    #[error("the signature is not the signer's")]
    Signature,
    #[error("the change breaks a rule of the chain")]
    Subject,
}

/// One bad entry refuses all entries of the call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("chain entry {index}: {failure}")]
pub struct ChainError {
    /// The position in the entries of the call.
    pub index: usize,
    pub failure: ChainFailure,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AnchorError {
    #[error(transparent)]
    Chain(#[from] ChainError),
    #[error("the approver did not add this member to the chain")]
    Missing,
    #[error("the chain does not hold the head that the approver authenticated")]
    HeadMismatch,
}

/// The latest policy of a scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopePolicy {
    pub categories: Vec<SealedCategory>,
    /// Sorted. A member may have been removed since, so use [`MemberChain::recipients`] to wrap.
    pub members: Vec<MemberId>,
    /// The chain position of the entry.
    pub seq: Positive,
}

/// A verified chain. A value only moves forward: [`MemberChain::apply`] returns a new one and
/// leaves the old as it was.
///
/// One tenant is one user, so every current member may add and remove members.
#[derive(Clone, Debug)]
pub struct MemberChain {
    tenant_id: NonEmpty,
    /// The head after each entry, so the one of `seq` 1 is first.
    heads: Vec<SealedChainHead>,
    members: BTreeMap<MemberId, MemberBundle>,
    /// The position of each removal. A removed id is final: a device that pairs again is a new
    /// member.
    removed: BTreeMap<MemberId, Positive>,
    /// Every policy that a scope had, oldest first. A shred keeps them.
    scopes: BTreeMap<String, Vec<ScopePolicy>>,
    shredded: BTreeSet<String>,
}

/// A chain that this member may trust, because it found its approver's `add` of itself on it.
#[derive(Clone, Debug)]
pub struct Anchored {
    pub chain: MemberChain,
    /// The position of that entry.
    pub anchor_seq: Positive,
}

/// The change of a new entry.
#[derive(Clone, Copy, Debug)]
pub enum Change<'a> {
    Add(&'a MemberBundle),
    Remove(&'a MemberId),
    /// The signer's own next KEM key.
    Rotate(&'a KemKey),
    ScopePolicy {
        scope_id: &'a NonEmpty,
        /// In canonical order without repetition.
        categories: &'a [SealedCategory],
        /// Sorted without repetition.
        members: &'a [MemberId],
    },
    /// Ends a scope for good.
    Shred {
        scope_id: &'a NonEmpty,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Entry {
    #[serde(rename = "v")]
    _v: Version<1>,
    #[serde(with = "text")]
    tenant_id: NonEmpty,
    #[serde(with = "positive")]
    seq: Positive,
    #[serde(deserialize_with = "nullable_text::deserialize")]
    prev: Option<ContentHash>,
    op: String,
    subject: Map<String, Value>,
    #[serde(with = "text")]
    signer: MemberId,
    sig: Base64<64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Add {
    member: Map<String, Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Remove {
    #[serde(with = "text")]
    member_id: MemberId,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Rotate {
    #[serde(with = "text")]
    member_id: MemberId,
    #[serde(with = "public_jwk")]
    kem_public_jwk: P256PublicKey,
    #[serde(with = "positive")]
    kem_epoch: Positive,
    kem_sig: Base64<64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Policy {
    #[serde(with = "text")]
    scope_id: NonEmpty,
    categories: Vec<String>,
    members: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Shred {
    #[serde(with = "text")]
    scope_id: NonEmpty,
}

/// One entry as a Host reads it. Its signature and its place in a chain are not verified, so it
/// proves nothing: [`MemberChain::apply`] does that at every member.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainEntry {
    pub tenant_id: NonEmpty,
    pub seq: Positive,
    pub effect: Effect,
    /// The canonical JSON text, so two texts of one entry are equal.
    pub text: String,
}

/// What a Host does because of an entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Effect {
    None,
    /// The scope ended, and nobody needs its key packages any more.
    Shred(NonEmpty),
    /// Packages for an older KEM key of the member are of no use.
    Rotate(MemberId, Positive),
}

impl ChainEntry {
    pub fn from_json(text: &str) -> Result<Self, ChainFailure> {
        let raw: Value = serde_json::from_str(text).map_err(|_| ChainFailure::Entry)?;
        let text = canonical_json(&raw).map_err(|_| ChainFailure::Entry)?;
        if text.len() > MAX_CHAIN_ENTRY_BYTES {
            return Err(ChainFailure::TooLong);
        }
        let entry: Entry = object::object(raw).map_err(|_| ChainFailure::Entry)?;
        entry.check()?;
        let effect = match entry.op.as_str() {
            "shred" => Effect::Shred(subject::<Shred>(entry.subject)?.scope_id),
            "rotate" => {
                let rotate: Rotate = subject(entry.subject)?;
                Effect::Rotate(rotate.member_id, rotate.kem_epoch)
            }
            _ => Effect::None,
        };
        Ok(Self {
            tenant_id: entry.tenant_id,
            seq: entry.seq,
            effect,
            text,
        })
    }
}

impl Entry {
    /// What the types of the fields do not say.
    fn check(&self) -> Result<(), ChainFailure> {
        let valid = (self.seq.get() == 1) == self.prev.is_none() && OPS.contains(&self.op.as_str());
        valid.then_some(()).ok_or(ChainFailure::Entry)
    }
}

const OPS: [&str; 5] = ["add", "remove", "rotate", "scope-policy", "shred"];

fn subject<'de, T: Deserialize<'de>>(subject: Map<String, Value>) -> Result<T, ChainFailure> {
    object::object(Value::Object(subject)).map_err(|_| ChainFailure::Subject)
}

fn strictly_increasing<T: PartialOrd>(items: &[T]) -> bool {
    items.windows(2).all(|pair| pair[0] < pair[1])
}

/// What the signature covers and the hash names: the entry without `sig`.
fn signing_input(mut entry: Map<String, Value>) -> Result<String, ChainFailure> {
    entry.remove("sig");
    canonical_json(&Value::Object(entry)).map_err(|_| ChainFailure::Entry)
}

fn entry_hash(input: &str) -> ContentHash {
    let hash = digest_text("sha256:", &sha256(&[DOMAIN, input.as_bytes()]));
    ContentHash::new(hash).expect("the text of a digest")
}

fn verify_entry(
    raw: Map<String, Value>,
    signer: &P256PublicKey,
) -> Result<(Entry, ContentHash), ChainFailure> {
    let input = signing_input(raw.clone())?;
    let entry: Entry = object::object(Value::Object(raw)).map_err(|_| ChainFailure::Entry)?;
    entry.check()?;
    if entry.signer != MemberId::of(signer) {
        return Err(ChainFailure::Entry);
    }
    if !signature_matches(signer, &[DOMAIN, input.as_bytes()], &entry.sig) {
        return Err(ChainFailure::Signature);
    }
    Ok((entry, entry_hash(&input)))
}

impl MemberChain {
    /// The chain of a tenant before its first entry. That entry is a member that adds itself,
    /// which proves nothing but the key: trust comes from [`MemberChain::from_anchor`].
    pub fn empty(tenant_id: NonEmpty) -> Self {
        Self {
            tenant_id,
            heads: Vec::new(),
            members: BTreeMap::new(),
            removed: BTreeMap::new(),
            scopes: BTreeMap::new(),
            shredded: BTreeSet::new(),
        }
    }

    /// Verifies the entries that follow the head. Each one is the JSON text of an entry.
    pub fn apply(&self, entries: &[&str]) -> Result<Self, ChainError> {
        self.walk(entries, |_, _, _| {})
    }

    /// Verifies the whole chain of a member that joined later. `approver` is the signing key the
    /// member pinned out of band, and `authenticated_head` the head its approver authenticated,
    /// when the pairing had one. `own` is the bundle exactly as it was approved, so a device keeps
    /// its first bundle: after a KEM rotation [`MemberKeys::bundle`] is another one, and the result
    /// is [`AnchorError::Missing`].
    pub fn from_anchor(
        tenant_id: NonEmpty,
        entries: &[&str],
        own: &MemberBundle,
        approver: &P256PublicKey,
        authenticated_head: Option<&SealedChainHead>,
    ) -> Result<Anchored, AnchorError> {
        let mut anchor = None;
        let chain = Self::empty(tenant_id).walk(entries, |signer, added, head| {
            if signer == approver && added == Some(own) {
                anchor = Some(head.clone());
            }
        })?;
        let anchor = anchor.ok_or(AnchorError::Missing)?;
        if authenticated_head.is_some_and(|head| *head != anchor) {
            return Err(AnchorError::HeadMismatch);
        }
        Ok(Anchored {
            chain,
            anchor_seq: anchor.seq,
        })
    }

    /// Signs the next entry and returns its text with the chain that has it.
    pub fn append(
        &self,
        change: Change<'_>,
        signer: &MemberKeys,
    ) -> Result<(String, Self), ChainError> {
        let refused = |failure| ChainError { index: 0, failure };
        let seq = match self.head() {
            Some(head) => next(head.seq).ok_or(refused(ChainFailure::TooLong))?,
            None => Positive::new(1).expect("1 is positive"),
        };
        let (op, subject) = change.subject(signer);
        let mut entry = Map::new();
        for (name, value) in [
            ("v", json!(1)),
            ("tenantId", json!(self.tenant_id.as_str())),
            ("seq", json!(seq.get())),
            ("prev", json!(self.head().map(|head| head.hash.as_str()))),
            ("op", json!(op)),
            ("subject", subject),
            ("signer", json!(signer.id().as_str())),
        ] {
            entry.insert(name.to_owned(), value);
        }
        let input = signing_input(entry.clone()).map_err(refused)?;
        let signature = sign(signer.signing_key(), &[DOMAIN, input.as_bytes()]);
        entry.insert("sig".to_owned(), json!(signature));
        let text = Value::Object(entry).to_string();
        let chain = self.apply(&[&text])?;
        Ok((text, chain))
    }

    pub fn head(&self) -> Option<&SealedChainHead> {
        self.heads.last()
    }

    /// The hash of the entry at `seq`, or `None` after the head.
    pub fn hash_at(&self, seq: Positive) -> Option<&ContentHash> {
        let index = usize::try_from(seq.get() - 1).ok()?;
        self.heads.get(index).map(|head| &head.hash)
    }

    /// A current member with its current KEM key.
    pub fn member(&self, id: &MemberId) -> Option<&MemberBundle> {
        self.members.get(id)
    }

    /// The current members in the order of their ids.
    pub fn members(&self) -> impl Iterator<Item = &MemberBundle> {
        self.members.values()
    }

    /// The policy of a scope. A scope that was shredded has none.
    pub fn scope(&self, scope_id: &str) -> Option<&ScopePolicy> {
        if self.shredded.contains(scope_id) {
            return None;
        }
        self.scopes.get(scope_id)?.last()
    }

    /// The policy that a scope had at the entry `seq`, or `None` before its first one and after
    /// the head. A scope that was shredded keeps the policies that it had, as in TypeScript: what
    /// was written under one is still judged by it. [`MemberChain::scope`] says what holds now.
    pub fn scope_at(&self, scope_id: &str, seq: Positive) -> Option<&ScopePolicy> {
        self.hash_at(seq)?;
        let versions = self.scopes.get(scope_id)?;
        versions.iter().rev().find(|policy| policy.seq <= seq)
    }

    /// Whether an entry after `seq` took a scope away from a member: a removal of one that any policy
    /// of the scope named, or a policy without a member of the one before. That member may hold every
    /// key that was made up to `seq`, so nothing new is sealed with such a key.
    pub fn lost_reader_since(&self, scope_id: &str, seq: Positive) -> bool {
        let Some(versions) = self.scopes.get(scope_id) else {
            return false;
        };
        let removed = |id| self.removed.get(id).is_some_and(|at| *at > seq);
        versions
            .iter()
            .any(|policy| policy.members.iter().any(removed))
            || versions.windows(2).any(|pair| {
                let (old, new) = (&pair[0], &pair[1]);
                new.seq > seq && old.members.iter().any(|id| !new.members.contains(id))
            })
    }

    /// The members that get the key of a scope: those of its policy that are still current.
    pub fn recipients(&self, scope_id: &str) -> impl Iterator<Item = &MemberBundle> {
        self.scope(scope_id)
            .into_iter()
            .flat_map(|scope| &scope.members)
            .filter_map(|id| self.members.get(id))
    }

    /// `visit` gets the signer's key, the member that an entry added and the new head.
    fn walk(
        &self,
        entries: &[&str],
        mut visit: impl FnMut(&P256PublicKey, Option<&MemberBundle>, &SealedChainHead),
    ) -> Result<Self, ChainError> {
        let room = MAX_CHAIN_ENTRIES.saturating_sub(self.heads.len());
        if entries.len() > room {
            return Err(ChainError {
                index: room,
                failure: ChainFailure::TooLong,
            });
        }
        let mut chain = self.clone();
        for (index, text) in entries.iter().enumerate() {
            let (signer, added) = chain
                .step(text)
                .map_err(|failure| ChainError { index, failure })?;
            if let Some(head) = chain.head() {
                visit(&signer, added.as_ref(), head);
            }
        }
        Ok(chain)
    }

    fn step(&mut self, text: &str) -> Result<(P256PublicKey, Option<MemberBundle>), ChainFailure> {
        if text.len() > MAX_CHAIN_ENTRY_BYTES {
            return Err(ChainFailure::TooLong);
        }
        let raw: Map<String, Value> =
            serde_json::from_str(text).map_err(|_| ChainFailure::Entry)?;
        let signer = raw
            .get("signer")
            .and_then(Value::as_str)
            .and_then(|signer| MemberId::read(signer.to_owned()))
            .ok_or(ChainFailure::Entry)?;
        let signer_key = match self.members.get(&signer) {
            Some(member) => member.signing_key().clone(),
            None => self
                .genesis_key(&raw, &signer)
                .ok_or(ChainFailure::Signer)?,
        };
        let (entry, hash) = verify_entry(raw, &signer_key)?;
        let follows = match self.head() {
            Some(head) => {
                next(head.seq) == Some(entry.seq) && entry.prev.as_ref() == Some(&head.hash)
            }
            None => entry.prev.is_none(),
        };
        if entry.tenant_id != self.tenant_id || !follows {
            return Err(ChainFailure::Link);
        }
        let seq = entry.seq;
        let added = self.change(entry)?;
        self.heads.push(SealedChainHead { seq, hash });
        Ok((signer_key, added))
    }

    /// Only the first entry may be signed by a member that it adds itself.
    fn genesis_key(&self, raw: &Map<String, Value>, signer: &MemberId) -> Option<P256PublicKey> {
        if self.head().is_some() || raw.get("op").and_then(Value::as_str) != Some("add") {
            return None;
        }
        let Add { member } = subject(raw.get("subject")?.as_object()?.clone()).ok()?;
        let member = MemberBundle::from_value(Value::Object(member)).ok()?;
        (member.id() == signer).then(|| member.signing_key().clone())
    }

    fn change(&mut self, entry: Entry) -> Result<Option<MemberBundle>, ChainFailure> {
        let ensure = |valid: bool| valid.then_some(()).ok_or(ChainFailure::Subject);
        match entry.op.as_str() {
            "add" => {
                let Add { member } = subject(entry.subject)?;
                let member = MemberBundle::from_value(Value::Object(member))
                    .map_err(|_: MemberError| ChainFailure::Subject)?;
                ensure(
                    !self.members.contains_key(member.id())
                        && !self.removed.contains_key(member.id()),
                )?;
                self.members.insert(member.id().clone(), member.clone());
                return Ok(Some(member));
            }
            "remove" => {
                let Remove { member_id } = subject(entry.subject)?;
                // Without a member nobody could ever sign again.
                ensure(self.members.len() > 1 && self.members.remove(&member_id).is_some())?;
                self.removed.insert(member_id, entry.seq);
            }
            "rotate" => {
                let rotate: Rotate = subject(entry.subject)?;
                ensure(rotate.member_id == entry.signer)?;
                let member = self
                    .members
                    .get_mut(&rotate.member_id)
                    .ok_or(ChainFailure::Subject)?;
                // The current key again would keep the old private key good for new packages.
                ensure(
                    next(member.kem_epoch()) == Some(rotate.kem_epoch)
                        && rotate.kem_public_jwk != *member.kem_key()
                        && verify_kem(
                            member.signing_key(),
                            &rotate.kem_public_jwk,
                            rotate.kem_epoch,
                            &rotate.kem_sig,
                        ),
                )?;
                member.rotate(rotate.kem_public_jwk, rotate.kem_epoch, rotate.kem_sig);
            }
            "scope-policy" => {
                let policy: Policy = subject(entry.subject)?;
                let scope_id = policy.scope_id.as_str();
                let categories: Vec<_> = policy
                    .categories
                    .iter()
                    .map_while(|category| SealedCategory::new(category).ok())
                    .collect();
                let members: Vec<_> = policy
                    .members
                    .iter()
                    .map_while(|member| MemberId::read(member.clone()))
                    .collect();
                ensure(
                    categories.len() == policy.categories.len()
                        && members.len() == policy.members.len()
                        && !self.shredded.contains(scope_id)
                        && is_category_list(&categories)
                        && !members.is_empty()
                        && strictly_increasing(&members)
                        && members.iter().all(|id| self.members.contains_key(id)),
                )?;
                // The current policy says who may change a scope, and the own list of a new one
                // who may create it.
                let writers = self
                    .scope(scope_id)
                    .map_or(&members, |scope| &scope.members);
                if !writers.contains(&entry.signer) {
                    return Err(ChainFailure::Signer);
                }
                let scope = ScopePolicy {
                    categories,
                    members,
                    seq: entry.seq,
                };
                self.scopes
                    .entry(scope_id.to_owned())
                    .or_default()
                    .push(scope);
            }
            "shred" => {
                let Shred { scope_id } = subject(entry.subject)?;
                let scope = self.scope(scope_id.as_str()).ok_or(ChainFailure::Subject)?;
                if !scope.members.contains(&entry.signer) {
                    return Err(ChainFailure::Signer);
                }
                self.shredded.insert(scope_id.as_str().to_owned());
            }
            _ => return Err(ChainFailure::Entry),
        }
        Ok(None)
    }
}

impl Change<'_> {
    fn subject(self, signer: &MemberKeys) -> (&'static str, Value) {
        match self {
            Self::Add(member) => ("add", json!({ "member": member.to_value() })),
            Self::Remove(member) => ("remove", json!({ "memberId": member.as_str() })),
            Self::Rotate(kem) => {
                let kem_key = kem.public_key();
                let rotate = Rotate {
                    member_id: signer.id().clone(),
                    kem_sig: sign_kem(signer.signing_key(), &kem_key, kem.epoch()),
                    kem_public_jwk: kem_key,
                    kem_epoch: kem.epoch(),
                };
                let subject = serde_json::to_value(rotate).expect("every field has a JSON form");
                ("rotate", subject)
            }
            Self::ScopePolicy {
                scope_id,
                categories,
                members,
            } => {
                let categories: Vec<_> = categories.iter().map(|item| item.as_str()).collect();
                let members: Vec<_> = members.iter().map(MemberId::as_str).collect();
                let subject = json!({
                    "scopeId": scope_id.as_str(),
                    "categories": categories,
                    "members": members,
                });
                ("scope-policy", subject)
            }
            Self::Shred { scope_id } => ("shred", json!({ "scopeId": scope_id.as_str() })),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// These entries have subjects that no chain takes, so they test one entry alone.
    #[test]
    fn single_entries_are_those_of_the_vectors() {
        let vectors = include_str!("../../tests/golden/sealed-payload-v1.json");
        let vectors: Value = serde_json::from_str(vectors).unwrap();
        let verify = |case: &Value| {
            let mut signer = vectors["members"]
                .as_array()
                .unwrap()
                .iter()
                .find(|member| member["name"] == case["signer"])
                .unwrap()["signing"]
                .clone();
            signer.as_object_mut().unwrap().remove("d");
            signer["kty"] = json!("EC");
            signer["crv"] = json!("P-256");
            let key = public_jwk::deserialize(signer).unwrap();
            verify_entry(case["entry"].as_object().unwrap().clone(), &key)
                .map(|(_, hash)| hash.as_str().to_owned())
        };
        for case in vectors["chain"].as_array().unwrap() {
            assert_eq!(verify(case).unwrap(), case["hash"]);
        }
        for case in vectors["chainFailures"].as_array().unwrap() {
            let expected = match case["expect"].as_str().unwrap() {
                "member_chain_signature_invalid" => ChainFailure::Signature,
                "member_chain_entry_invalid" => ChainFailure::Entry,
                other => panic!("{other}"),
            };
            assert_eq!(verify(case).unwrap_err(), expected, "{}", case["name"]);
        }
    }
}
