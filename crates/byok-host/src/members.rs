//! What the members of a tenant exchange through the Host: their signed chain, the wrapped keys of
//! their scopes, and the two MACs of a pairing.
//!
//! Nobody trusts the Host with any of it. It checks shapes, keeps the chain without a gap, and gives
//! back the same bytes. Every member verifies the rest.
//!
//! Everything is a row of one area, and one commit writes what belongs together:
//!
//! | Key | Body |
//! | --- | --- |
//! | `chain` | How long the chain is |
//! | `entry/<seq>` | The text of an entry |
//! | `scope/<digest>` | Whether the scope was shredded, and its newest epoch |
//! | `epoch/<digest>/<epoch>` | The id of its key, and one package for each member |
//! | `member/<id>` | The device that registered the member, and the oldest KEM key that still counts |
//! | `device/<id>` | Its member, the MACs of its pairing, and its last writes |
//!
//! A row is never removed. A shred and a revocation take the packages out of their rows.

use byok_kernel::TenantId;
use byok_store::StoreError;
use byok_store::runs::{Place, RowChange, RowCheck, RunStore, write_rows};
use byok_wire::member::http::{
    ClientRelay, MAX_READ_PACKAGES, PAIRING_MS, Registration, is_scope_id,
};
use byok_wire::member::{ChainEntry, Effect};
use byok_wire::sealed::ScopeKeyPackage;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeSet;
use std::collections::btree_map::{self, BTreeMap};
use std::sync::Arc;

use crate::http::secret::content_hash;

const AREA: &str = "members";
/// The index of the epochs of one scope.
const SCOPE: &str = "scope";
/// The index of the epochs that have a package for one member.
const MEMBER: &str = "member";
/// The index of the epochs of one scope that have a package for one member.
const OWN: &str = "own";

const PAGE: usize = 64;
/// Other writers can win a race. The caller may repeat the call after this many.
const MAX_CONFLICTS: usize = 32;

/// Why a write or a read was refused. The text is the code of wire v10.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum Refusal {
    #[error("coordination_input_invalid")]
    Invalid,
    /// Another entry has this place, or the one before it is missing.
    #[error("e2ee_member_chain_conflict")]
    Chain,
    /// The epoch has another key.
    #[error("e2ee_scope_key_conflict")]
    ScopeKey,
    #[error("e2ee_scope_shredded")]
    Shredded,
    #[error("e2ee_scope_key_package_stale")]
    StalePackage,
    /// The device used the id of this request for another one.
    #[error("proof_request_conflict")]
    Request,
    /// The device has another member, or the member another device.
    #[error("e2ee_member_key_conflict")]
    MemberKey,
    #[error("e2ee_member_not_registered")]
    NotRegistered,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum MembersError {
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("a row about the members is not one that this version wrote: {0}")]
    Unreadable(#[from] serde_json::Error),
}

type Result<T, E = MembersError> = std::result::Result<T, E>;

/// A change of the member data.
#[derive(Clone, Debug)]
pub(crate) enum Write {
    /// In order, without a gap.
    Append(Vec<ChainEntry>),
    Put(Vec<ScopeKeyPackage>),
    Register(Box<Registration>),
    Relay {
        device: String,
        relay: Box<ClientRelay>,
    },
    /// The device was revoked.
    Forget {
        device: String,
    },
}

/// The device that signed a write, and what it signed. A device that lost the answer sends the same
/// request again and gets the same answer.
#[derive(Clone, Debug)]
pub(crate) struct Signed {
    pub device: String,
    pub request: String,
    /// Says what the request was.
    pub binding: String,
    /// Afterwards nobody accepts the signature any more.
    pub until: u64,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Chain {
    last: i64,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Scope {
    shredded: bool,
    newest: i64,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Epoch {
    key: Option<String>,
    /// By recipient.
    packages: BTreeMap<String, String>,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Member {
    device: Option<String>,
    /// The newest KEM epoch that the chain names.
    kem_epoch: i64,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Device {
    member: Option<Registered>,
    device_mac: Option<Expiring>,
    client_mac: Option<Expiring>,
    /// By the id of the request, until its signature expires.
    requests: BTreeMap<String, Answered>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Registered {
    id: String,
    bundle: String,
}

#[derive(Serialize, Deserialize)]
struct Expiring {
    text: String,
    until: u64,
}

impl Expiring {
    fn at(now: u64, text: String) -> Self {
        let until = now + PAIRING_MS;
        Self { text, until }
    }

    fn valid(self, now: u64) -> Option<String> {
        (now < self.until).then_some(self.text)
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Answered {
    binding: String,
    answer: String,
    until: u64,
}

/// A scope id can be longer than what a database indexes.
fn digest(scope: &str) -> String {
    content_hash(scope)
}

fn entry_key(seq: i64) -> String {
    format!("entry/{seq}")
}

fn epoch_key(scope: &str, epoch: i64) -> String {
    format!("epoch/{}/{epoch}", digest(scope))
}

fn own_group(member: &str, scope: &str) -> String {
    format!("{member}/{}", digest(scope))
}

/// The rows of one decision. The commit fails when one of them changed after it was read.
struct Draft<'a> {
    store: &'a dyn RunStore,
    tenant: &'a TenantId,
    rows: BTreeMap<String, Row>,
}

struct Row {
    revision: Option<u64>,
    body: String,
    /// `None` for a row that is only read.
    places: Option<Vec<Place>>,
}

impl<'a> Draft<'a> {
    fn new(store: &'a dyn RunStore, tenant: &'a TenantId) -> Self {
        Self {
            store,
            tenant,
            rows: BTreeMap::new(),
        }
    }

    /// The body of a row that is missing is `{}`, and the commit makes it: a commit cannot check
    /// that a row is still missing in any other way.
    async fn text(&mut self, key: &str) -> Result<&mut Row> {
        match self.rows.entry(key.to_owned()) {
            btree_map::Entry::Occupied(row) => Ok(row.into_mut()),
            btree_map::Entry::Vacant(place) => {
                let row = self.store.load_row(self.tenant, AREA, key).await?;
                let (revision, body) = match row {
                    Some(row) => (Some(row.revision), row.value),
                    None => (None, "{}".to_owned()),
                };
                Ok(place.insert(Row {
                    revision,
                    body,
                    places: None,
                }))
            }
        }
    }

    async fn read<T: DeserializeOwned>(&mut self, key: &str) -> Result<T> {
        Ok(serde_json::from_str(&self.text(key).await?.body)?)
    }

    async fn write<T: Serialize>(&mut self, key: &str, value: &T) -> Result<()> {
        self.write_text(key, serde_json::to_string(value)?, Vec::new())
            .await
    }

    async fn write_text(&mut self, key: &str, body: String, places: Vec<Place>) -> Result<()> {
        let row = self.text(key).await?;
        if row.body != body {
            row.body = body;
            row.places = Some(places);
        }
        Ok(())
    }

    async fn write_epoch(&mut self, scope: &str, number: i64, epoch: &Epoch) -> Result<()> {
        let at = number.unsigned_abs();
        let place = |index: &str, group: String| Place {
            index: index.to_owned(),
            group,
            at,
        };
        let mut places = Vec::new();
        if epoch.key.is_some() {
            places.push(place(SCOPE, digest(scope)));
        }
        for member in epoch.packages.keys() {
            places.push(place(MEMBER, member.clone()));
            places.push(place(OWN, own_group(member, scope)));
        }
        let body = serde_json::to_string(epoch)?;
        self.write_text(&epoch_key(scope, number), body, places)
            .await
    }

    async fn commit(self) -> Result<(), StoreError> {
        let (mut checks, mut rows) = (Vec::new(), Vec::new());
        for (key, row) in self.rows {
            let area = AREA.to_owned();
            match (row.places, row.revision) {
                (None, Some(revision)) => checks.push(RowCheck {
                    area,
                    key,
                    revision,
                }),
                (places, expected) => rows.push(RowChange {
                    area,
                    key,
                    expected,
                    body: row.body,
                    places: places.unwrap_or_default(),
                    wake: None,
                }),
            }
        }
        write_rows(self.store, self.tenant, checks, rows).await
    }

    /// The answer is JSON.
    async fn apply(&mut self, write: &Write, now: u64) -> Result<String> {
        match write {
            Write::Append(entries) => self.append(entries).await,
            Write::Put(packages) => self.put(packages).await,
            Write::Register(registration) => self.register(registration, now).await,
            Write::Relay { device, relay } => {
                let key = format!("device/{device}");
                let mut row: Device = self.read(&key).await?;
                if row.member.is_none() {
                    return Err(Refusal::NotRegistered.into());
                }
                row.client_mac = Some(Expiring::at(now, relay.to_json()));
                self.write(&key, &row).await?;
                Ok("{}".to_owned())
            }
            Write::Forget { device } => {
                self.forget(device).await?;
                Ok("{}".to_owned())
            }
        }
    }

    async fn append(&mut self, entries: &[ChainEntry]) -> Result<String> {
        let mut chain: Chain = self.read("chain").await?;
        let (mut appended, mut replayed) = (0, 0);
        for entry in entries {
            let (seq, key) = (entry.seq.get(), entry_key(entry.seq.get()));
            if entry.tenant_id.as_str() != self.tenant.as_str() {
                return Err(Refusal::Invalid.into());
            }
            if seq <= chain.last {
                if self.text(&key).await?.body != entry.text {
                    return Err(Refusal::Chain.into());
                }
                replayed += 1;
                continue;
            }
            if seq != chain.last + 1 {
                return Err(Refusal::Chain.into());
            }
            self.write_text(&key, entry.text.clone(), Vec::new())
                .await?;
            chain.last = seq;
            appended += 1;
            match &entry.effect {
                Effect::None => {}
                Effect::Shred(scope) => self.shred(scope.as_str()).await?,
                Effect::Rotate(member, epoch) => {
                    let key = format!("member/{}", member.as_str());
                    let mut member: Member = self.read(&key).await?;
                    member.kem_epoch = member.kem_epoch.max(epoch.get());
                    self.write(&key, &member).await?;
                }
            }
        }
        self.write("chain", &chain).await?;
        Ok(json!({ "appended": appended, "replayed": replayed }).to_string())
    }

    /// Whoever puts a package reads the row of the scope too, so none comes in after this.
    async fn shred(&mut self, scope: &str) -> Result<()> {
        let shredded = Scope {
            shredded: true,
            newest: 0,
        };
        self.write(&format!("scope/{}", digest(scope)), &shredded)
            .await?;
        for (epoch, _) in self.places(SCOPE, &digest(scope)).await? {
            let epoch = epoch.cast_signed();
            self.write_epoch(scope, epoch, &Epoch::default()).await?;
        }
        Ok(())
    }

    async fn places(&self, index: &str, group: &str) -> Result<Vec<(u64, String)>> {
        let mut all: Vec<(u64, String)> = Vec::new();
        loop {
            let (after, limit) = (all.last().cloned(), PAGE as u32);
            let page = self
                .store
                .places(self.tenant, AREA, index, group, after.as_ref(), limit)
                .await?;
            let full = page.len() == PAGE;
            all.extend(page);
            if !full {
                return Ok(all);
            }
        }
    }

    async fn put(&mut self, packages: &[ScopeKeyPackage]) -> Result<String> {
        for package in packages {
            let scope = package.scope();
            if scope.tenant_id.as_str() != self.tenant.as_str()
                || !is_scope_id(scope.scope_id.as_str())
            {
                return Err(Refusal::Invalid.into());
            }
        }
        for package in packages {
            let key = format!("scope/{}", digest(package.scope().scope_id.as_str()));
            let mut scope: Scope = self.read(&key).await?;
            if scope.shredded {
                return Err(Refusal::Shredded.into());
            }
            scope.newest = scope.newest.max(package.scope().epoch.get());
            self.write(&key, &scope).await?;
        }
        let mut devices = Vec::new();
        for package in packages {
            let key = format!("member/{}", package.recipient().as_str());
            let member: Member = self.read(&key).await?;
            if package.recipient_kem_epoch().get() < member.kem_epoch {
                return Err(Refusal::StalePackage.into());
            }
            devices.extend(member.device);
        }
        for package in packages {
            let (scope, number) = (package.scope().scope_id, package.scope().epoch.get());
            let mut epoch: Epoch = self.read(&epoch_key(scope.as_str(), number)).await?;
            let key = package.key_id().as_str();
            if epoch.key.get_or_insert_with(|| key.to_owned()) != key {
                return Err(Refusal::ScopeKey.into());
            }
            let recipient = package.recipient().as_str().to_owned();
            epoch.packages.insert(recipient, package.to_json());
            self.write_epoch(scope.as_str(), number, &epoch).await?;
        }
        devices.sort();
        devices.dedup();
        // This Host sends no notice about a package. A device asks for one when it needs it.
        Ok(json!({ "stored": packages.len(), "skippedDeviceIds": devices }).to_string())
    }

    async fn register(&mut self, registration: &Registration, now: u64) -> Result<String> {
        let bundle = registration.member.to_json();
        let id = registration.member.id().as_str();
        let name = registration.member.device_id().ok_or(Refusal::Invalid)?;
        let device_key = format!("device/{name}");
        let mut device: Device = self.read(&device_key).await?;
        let member_key = format!("member/{id}");
        let mut member: Member = self.read(&member_key).await?;
        let other_member = device
            .member
            .as_ref()
            .is_some_and(|own| own.bundle != bundle);
        let other_device = member.device.as_ref().is_some_and(|device| device != name);
        if other_member || other_device {
            return Err(Refusal::MemberKey.into());
        }
        member.device = Some(name.to_owned());
        device.member = Some(Registered {
            id: id.to_owned(),
            bundle,
        });
        device.device_mac = Some(Expiring::at(now, registration.mac.clone()));
        self.write(&member_key, &member).await?;
        self.write(&device_key, &device).await?;
        Ok(json!({ "memberId": id }).to_string())
    }

    async fn forget(&mut self, name: &str) -> Result<()> {
        let device_key = format!("device/{name}");
        let device: Device = self.read(&device_key).await?;
        self.write(&device_key, &Device::default()).await?;
        let Some(Registered { id, .. }) = device.member else {
            return Ok(());
        };
        let member_key = format!("member/{id}");
        let mut member: Member = self.read(&member_key).await?;
        member.device = None;
        self.write(&member_key, &member).await?;
        for (_, key) in self.places(MEMBER, &id).await? {
            let mut epoch: Epoch = self.read(&key).await?;
            if let Some(package) = epoch.packages.remove(&id) {
                let package = ScopeKeyPackage::from_json(&package);
                let scope = package.map_err(|_| Refusal::Invalid)?.scope();
                self.write_epoch(scope.scope_id.as_str(), scope.epoch.get(), &epoch)
                    .await?;
            }
        }
        Ok(())
    }
}

/// The member data of every tenant.
pub(crate) struct Members(pub Arc<dyn RunStore>);

impl Members {
    /// Writes everything or, after a refusal, nothing.
    pub async fn write(
        &self,
        tenant: &TenantId,
        write: &Write,
        signed: Option<&Signed>,
        now: u64,
    ) -> Result<String> {
        for _ in 0..MAX_CONFLICTS {
            let mut draft = Draft::new(&*self.0, tenant);
            let answer = match signed {
                None => draft.apply(write, now).await?,
                Some(signed) => {
                    let key = format!("device/{}", signed.device);
                    let device: Device = draft.read(&key).await?;
                    if let Some(known) = device.requests.get(&signed.request) {
                        let same = known.binding == signed.binding;
                        return same
                            .then(|| known.answer.clone())
                            .ok_or(Refusal::Request.into());
                    }
                    let answer = draft.apply(write, now).await?;
                    let mut device: Device = draft.read(&key).await?;
                    device.requests.retain(|_, known| now < known.until);
                    let answered = Answered {
                        binding: signed.binding.clone(),
                        answer: answer.clone(),
                        until: signed.until,
                    };
                    device.requests.insert(signed.request.clone(), answered);
                    draft.write(&key, &device).await?;
                    answer
                }
            };
            match draft.commit().await {
                Ok(()) => return Ok(answer),
                Err(StoreError::Conflict) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    async fn read<T: DeserializeOwned + Default>(&self, tenant: &TenantId, key: &str) -> Result<T> {
        match self.0.load_row(tenant, AREA, key).await? {
            Some(row) => Ok(serde_json::from_str(&row.value)?),
            None => Ok(T::default()),
        }
    }

    /// The entries after `after`, at most `limit`.
    pub async fn chain(&self, tenant: &TenantId, after: i64, limit: i64) -> Result<Vec<String>> {
        let Chain { last } = self.read(tenant, "chain").await?;
        let mut entries = Vec::new();
        for seq in after.saturating_add(1)..=last.min(after.saturating_add(limit)) {
            let row = self.0.load_row(tenant, AREA, &entry_key(seq)).await?;
            entries.extend(row.map(|row| row.value));
        }
        Ok(entries)
    }

    /// The bundle of a device, and the MAC over it during the pairing.
    pub async fn registration(
        &self,
        tenant: &TenantId,
        device: &str,
        now: u64,
    ) -> Result<Option<(String, Option<String>)>> {
        let device: Device = self.read(tenant, &format!("device/{device}")).await?;
        let mac = device.device_mac.and_then(|mac| mac.valid(now));
        Ok(device.member.map(|member| (member.bundle, mac)))
    }

    /// The [`ClientRelay`] for a device, during the pairing.
    pub async fn relay(&self, tenant: &TenantId, device: &str, now: u64) -> Result<Option<String>> {
        let device: Device = self.read(tenant, &format!("device/{device}")).await?;
        Ok(device.client_mac.and_then(|mac| mac.valid(now)))
    }

    /// The member that the device registered.
    pub async fn member_of(&self, tenant: &TenantId, device: &str) -> Result<String> {
        let device: Device = self.read(tenant, &format!("device/{device}")).await?;
        let member = device.member.ok_or(Refusal::NotRegistered)?;
        Ok(member.id)
    }

    /// The packages of one epoch, by recipient.
    pub async fn packages(
        &self,
        tenant: &TenantId,
        scope: &str,
        epoch: i64,
        recipient: Option<&str>,
    ) -> Result<Vec<String>> {
        let epoch: Epoch = self.read(tenant, &epoch_key(scope, epoch)).await?;
        let packages = epoch.packages.into_iter();
        let mine = packages.filter(|(member, _)| recipient.is_none_or(|own| own == member));
        Ok(mine.map(|(_, package)| package).collect())
    }

    /// One page of the packages of a member after an epoch, and the newest epoch of the scope.
    pub async fn packages_after(
        &self,
        tenant: &TenantId,
        scope: &str,
        after: i64,
        member: &str,
    ) -> Result<(Vec<String>, Option<i64>)> {
        let own = own_group(member, scope);
        // After every key of that epoch: a key starts with a letter.
        let after = (after.unsigned_abs(), "~".to_owned());
        let limit = MAX_READ_PACKAGES as u32;
        let page = self
            .0
            .places(tenant, AREA, OWN, &own, Some(&after), limit)
            .await?;
        let mut packages = Vec::new();
        for (_, key) in page {
            let mut epoch: Epoch = self.read(tenant, &key).await?;
            packages.extend(epoch.packages.remove(member));
        }
        // Read last, so that it is not older than a package.
        let key = format!("scope/{}", digest(scope));
        let Scope { newest, .. } = self.read(tenant, &key).await?;
        Ok((packages, (newest > 0).then_some(newest)))
    }
}

/// Whether the packages of one call agree: one key for each epoch, one package for each member.
pub(crate) fn fit_together(packages: &[ScopeKeyPackage]) -> bool {
    let mut keys = BTreeMap::new();
    let mut places = BTreeSet::new();
    packages.iter().all(|package| {
        let scope = package.scope();
        let epoch = (scope.scope_id.as_str().to_owned(), scope.epoch);
        let key = keys
            .entry(epoch.clone())
            .or_insert_with(|| package.key_id());
        *key == package.key_id() && places.insert((epoch, package.recipient()))
    })
}
