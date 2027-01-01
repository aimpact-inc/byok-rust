//! The model services that the user set up on this device, each with its key.
//!
//! One entry of the key store holds a whole profile, key included, so one write moves it from one
//! state to the next. The key store cannot list, so a small file in the device root names the
//! entries. It holds nothing else about a profile, and a ref without an entry is not configured.
//!
//! What a process that dies in between leaves behind:
//!
//! - [`Providers::put`] writes the file and then the entry. Dead between the two: the profile is
//!   what it was, and one revision is never used.
//! - [`Providers::remove`] deletes the entry and then its name. Dead between the two: the profile
//!   is gone, and the next call removes the name.
//!
//! The other order would leave a key that nobody finds again.
//!
//! One root can be used with several key stores in turn, such as the one of the desktop and a file.
//! They do not know of each other, so the file says which of them may have the entry, and its name
//! stays until each of them was asked to delete it.

use crate::home::DeviceRoot;
use crate::identity::Secrets;
use byok_platform::directory::{Directory, FileVersion, ReplaceError};
use byok_platform::key_store::{KeyStoreError, MAX_SECRET_BYTES};
use byok_wire::proof::canonical_json;
use byok_wire::v10::UniqueList;
use byok_wire::v10::common::{ContentHash, ProviderProfileRevision};
use byok_wire::v10::offer::ModelId;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, btree_map};
use std::fmt;
use std::io::{self, Read as _};
use std::net::IpAddr;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use url::{Host, Url};
use zeroize::Zeroizing;

pub use byok_brain::{
    CacheRetention, DiscoveredModel, Protocol, Provider, ProviderAccess, ProviderKey,
    ProviderPreset, ProviderRoute,
};
pub use byok_wire::v10::common::{
    ProviderModelCapability, ProviderProfileBinding, ProviderProfileRef,
};

const INDEX_FILE: &str = "provider-profiles";

pub type Capabilities = UniqueList<ProviderModelCapability, 0, 8>;

/// Why a profile does not serve an offer. The code may leave the device.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("this device has no such provider profile")]
    UnknownProfile,
    #[error("the provider profile has another revision")]
    OtherRevision,
    #[error("the provider profile has another content")]
    OtherHash,
    #[error("the provider profile lacks a capability that the task requires")]
    MissingCapability,
    #[error("the provider profile is for another model")]
    OtherModel,
    #[error("the user has not given the key of the provider profile")]
    MissingKey,
}

impl Refusal {
    pub fn code(self) -> &'static str {
        match self {
            Self::UnknownProfile => "provider_profile_unknown",
            Self::OtherRevision => "provider_profile_revision_mismatch",
            Self::OtherHash => "provider_profile_hash_mismatch",
            Self::MissingCapability => "provider_profile_capability_missing",
            Self::OtherModel => "provider_profile_model_mismatch",
            Self::MissingKey => "provider_profile_key_missing",
        }
    }
}

/// No variant holds a key or an address.
#[derive(Debug, thiserror::Error)]
pub enum ProviderError {
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error("the address of the service {0}")]
    BaseUrl(&'static str),
    #[error("the custom headers of the service: {0}")]
    Headers(&'static str),
    #[error("the CA certificate path of the service {0}")]
    CaCert(&'static str),
    #[error("the temperature of the service {0}")]
    Temperature(&'static str),
    #[error("a token limit is over 2^53 - 1")]
    Tokens,
    #[error("the key is empty or contains a line break or NUL")]
    Key,
    /// The user has to give the key again.
    #[error("the profile is new or has another address or protocol, so it has no key to keep")]
    NothingToKeep,
    /// Wire v10 allows a longer key than the key store of Windows does.
    #[error("the profile and its key take more than {MAX_SECRET_BYTES} bytes")]
    TooLong,
    /// Only a [`Providers::put`] that does not keep the key, or [`Providers::remove`], helps.
    #[error("the entry of the profile `{0}` is not one that this version wrote")]
    Entry(String),
    #[error("the file `{INDEX_FILE}` of the device root: {0}")]
    Index(#[source] io::Error),
    #[error("the system gives no random numbers")]
    Random,
    #[error(transparent)]
    KeyStore(#[from] KeyStoreError),
}

pub type Result<T, E = ProviderError> = std::result::Result<T, E>;

/// What [`Providers::put`] does with the key.
#[derive(Clone, Debug)]
pub enum KeyChange {
    Set(ProviderKey),
    /// The key, or the lack of one, stays. Only for the same address and protocol: a key must not
    /// follow a profile to a service that it was not given for.
    Keep,
    /// The user has yet to give it. Until then the profile is refused.
    Missing,
    /// The service asks for none.
    NotNeeded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyState {
    Stored,
    Missing,
    NotNeeded,
}

/// A profile without its key.
#[derive(Clone, Debug, PartialEq)]
pub struct Profile {
    /// What a Host names to use the profile. It requires every capability that the profile has. A
    /// Host may require fewer.
    pub binding: ProviderProfileBinding,
    pub provider: Provider,
    pub key: KeyState,
}

/// A key store, as a person knows it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Place {
    System,
    /// Its path in quotes.
    File(String),
}

/// What a launch gets from a profile.
#[derive(Debug)]
pub struct Resolved {
    pub provider: Provider,
    pub key: Option<ProviderKey>,
    /// Whatever the binding requires.
    pub sees_images: bool,
}

/// Every call blocks while the key store answers.
pub struct Providers {
    directory: Mutex<Directory>,
    secrets: Box<dyn Secrets>,
    /// Only its holder writes the file and the entries.
    _lock: DeviceRoot,
}

impl fmt::Debug for Providers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Providers").finish_non_exhaustive()
    }
}

impl Providers {
    /// Keeps the lock of the root.
    pub fn open(root: &DeviceRoot, secrets: Box<dyn Secrets>) -> Result<Self> {
        let path = root.path();
        let directory = Directory::open(path).map_err(ProviderError::Index)?;
        Ok(Self {
            directory: Mutex::new(directory),
            secrets,
            _lock: root.share(),
        })
    }

    /// Creates or replaces a profile. It gets a new revision unless only the key is another one, so
    /// a new key leaves the bindings valid that Hosts already have.
    pub fn put(
        &self,
        profile_ref: &ProviderProfileRef,
        mut provider: Provider,
        capabilities: &Capabilities,
        key: KeyChange,
    ) -> Result<Profile> {
        check_address(&provider.base_url, provider.allow_lan_http)?;
        provider.check_ca_cert().map_err(ProviderError::CaCert)?;
        provider
            .check_temperature()
            .map_err(ProviderError::Temperature)?;
        // Minus zero equals zero, so it gets no new revision, but the hash would cover another text.
        provider.temperature = provider.temperature.map(|value| value + 0.0);
        let directory = self.directory();
        let (mut index, seen) = Index::read(&directory)?;
        let previous = match self.read(&index, profile_ref.as_str()) {
            Err(ProviderError::Entry(_)) if !matches!(key, KeyChange::Keep) => None,
            previous => previous?,
        };
        let (needs_key, key) = match key {
            KeyChange::Set(key) => (true, Some(checked(&key)?)),
            KeyChange::Keep => match &previous {
                Some(Entry { record, key })
                    if record.provider.base_url == provider.base_url
                        && record.provider.protocol == provider.protocol
                        && record.provider.vendor == provider.vendor
                        && record.provider.plan == provider.plan =>
                {
                    (record.needs_key, key.clone())
                }
                _ => return Err(ProviderError::NothingToKeep),
            },
            KeyChange::Missing => (true, None),
            KeyChange::NotNeeded => (false, None),
        };
        let header_key = key
            .as_ref()
            .map(|secret| ProviderKey::new(secret.to_string()));
        provider
            .check_headers(header_key.as_ref())
            .map_err(ProviderError::Headers)?;
        let mut record = Record {
            profile_ref: profile_ref.as_str().to_owned(),
            revision: previous.as_ref().map_or(0, |old| old.record.revision),
            provider,
            capabilities: capabilities
                .iter()
                .map(|item| item.as_str().to_owned())
                .collect(),
            needs_key,
        };
        let is_changed = previous.is_none_or(|old| old.record != record);
        if is_changed {
            index.last_revision += 1;
            record.revision = index.last_revision;
        }
        let entry = Entry { record, key };
        let profile = entry.profile().ok_or(ProviderError::Tokens)?;
        let bytes = entry.encode();
        if bytes.len() > MAX_SECRET_BYTES {
            return Err(ProviderError::TooLong);
        }
        let slot = index.slot_or_new(profile_ref.as_str())?;
        let name = slot.name();
        let is_new_here = slot.stores.insert(self.place());
        if is_changed || is_new_here {
            index.write(&directory, seen)?;
        }
        self.secrets.write(&name, &bytes)?;
        Ok(profile)
    }

    /// The other key stores that may have a profile of this name. It is not the one of this value,
    /// and whoever opens such a store gets another key.
    pub fn elsewhere(&self, profile_ref: &ProviderProfileRef) -> Result<BTreeSet<Place>> {
        let (mut index, _) = Index::read(&self.directory())?;
        let slot = index.entries.remove(profile_ref.as_str());
        let mut stores = slot.map(|slot| slot.stores).unwrap_or_default();
        stores.remove(&self.place());
        Ok(stores)
    }

    /// `false` when the key store of this value has no such profile. Its name stays for as long as
    /// [`Providers::elsewhere`] names a store. After an error the profile may be gone or not, and the
    /// next call with the same key store finishes this.
    pub fn remove(&self, profile_ref: &ProviderProfileRef) -> Result<bool> {
        let directory = self.directory();
        let (mut index, seen) = Index::read(&directory)?;
        let Some(slot) = index.entries.get_mut(profile_ref.as_str()) else {
            return Ok(false);
        };
        let name = slot.name();
        let is_here = self.secrets.read(&name)?.map(Zeroizing::new).is_some();
        if !slot.stores.remove(&self.place()) && !is_here {
            return Ok(false);
        }
        self.secrets.delete(&name)?;
        if slot.stores.is_empty() {
            index.entries.remove(profile_ref.as_str());
        }
        index.write(&directory, seen)?;
        Ok(true)
    }

    /// In the order of their refs. An error in the list is about one profile, and the others work.
    pub fn list(&self) -> Result<Vec<Result<Profile>>> {
        let directory = self.directory();
        let (index, _) = Index::read(&directory)?;
        let mut profiles = Vec::new();
        for profile_ref in index.entries.keys() {
            let entry = self.read(&index, profile_ref).transpose();
            profiles.extend(entry.map(|entry| entry?.checked_profile()));
        }
        Ok(profiles)
    }

    /// What a launch needs for an offer with this binding. An offer without a model means the one
    /// of the profile.
    pub fn resolve(
        &self,
        binding: &ProviderProfileBinding,
        model_id: Option<&ModelId>,
    ) -> Result<Resolved> {
        let entry = {
            let directory = self.directory();
            let (index, _) = Index::read(&directory)?;
            self.read(&index, binding.profile_ref.as_str())?
        };
        let entry = entry.ok_or(Refusal::UnknownProfile)?;
        let own = entry.checked_profile()?;
        if own.binding.profile_revision != binding.profile_revision {
            return Err(Refusal::OtherRevision.into());
        }
        if own.binding.profile_hash != binding.profile_hash {
            return Err(Refusal::OtherHash.into());
        }
        let mut required = binding.required_capabilities.iter();
        if required.any(|item| !own.binding.required_capabilities.contains(item)) {
            return Err(Refusal::MissingCapability.into());
        }
        if model_id.is_some_and(|model| model.as_str() != own.provider.model) {
            return Err(Refusal::OtherModel.into());
        }
        if own.key == KeyState::Missing {
            return Err(Refusal::MissingKey.into());
        }
        let key = entry.key.map(|key| ProviderKey::new(key.to_string()));
        let capabilities = own.binding.required_capabilities;
        Ok(Resolved {
            provider: own.provider,
            key,
            sees_images: capabilities.contains(&ProviderModelCapability::ImageInput),
        })
    }

    fn place(&self) -> Place {
        let file = self.secrets.file();
        // Two paths never look the same in this form, also when they are not Unicode.
        file.map_or(Place::System, |file| Place::File(format!("{file:?}")))
    }

    fn directory(&self) -> MutexGuard<'_, Directory> {
        self.directory.lock().expect("provider profiles poisoned")
    }

    fn read(&self, index: &Index, profile_ref: &str) -> Result<Option<Entry>> {
        let Some(slot) = index.entries.get(profile_ref) else {
            return Ok(None);
        };
        let Some(bytes) = self.secrets.read(&slot.name())?.map(Zeroizing::new) else {
            return Ok(None);
        };
        // The error of the parser could quote the entry.
        let entry = serde_json::from_slice(&bytes).ok();
        let entry = entry.filter(|entry: &Entry| entry.record.profile_ref == profile_ref);
        entry
            .map(Some)
            .ok_or_else(|| ProviderError::Entry(profile_ref.to_owned()))
    }
}

/// Everything about a profile that is not secret. The hash of a binding covers the canonical JSON of
/// all of it.
#[derive(PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Record {
    profile_ref: String,
    revision: u64,
    provider: Provider,
    capabilities: Vec<String>,
    needs_key: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    record: Record,
    key: Option<Zeroizing<String>>,
}

impl Entry {
    fn encode(&self) -> Zeroizing<Vec<u8>> {
        Zeroizing::new(serde_json::to_vec(self).expect("an entry always has a JSON form"))
    }

    fn checked_profile(&self) -> Result<Profile> {
        self.profile()
            .ok_or_else(|| ProviderError::Entry(self.record.profile_ref.clone()))
    }

    /// `None` for a record that no binding can name.
    fn profile(&self) -> Option<Profile> {
        let record = &self.record;
        let mut content = serde_json::to_value(record).ok()?;
        // Canonical JSON takes no fraction, because signatures cover it. So the hash covers the
        // shortest text that reads back as the same number.
        if let Some(temperature) = record.provider.temperature {
            content["provider"]["temperature"] = temperature.to_string().into();
        }
        let canonical = canonical_json(&content).ok()?;
        let capabilities = record
            .capabilities
            .iter()
            .map(|item| ProviderModelCapability::new(item).ok())
            .collect::<Option<_>>()?;
        Some(Profile {
            binding: ProviderProfileBinding {
                profile_ref: ProviderProfileRef::new(&record.profile_ref).ok()?,
                profile_revision: ProviderProfileRevision::new(record.revision.to_string()).ok()?,
                profile_hash: ContentHash::new(crate::blobs::digest(canonical.as_bytes())).ok()?,
                required_capabilities: Capabilities::new(capabilities).ok()?,
            },
            provider: record.provider.clone(),
            key: match (record.needs_key, &self.key) {
                (true, Some(_)) => KeyState::Stored,
                (true, None) => KeyState::Missing,
                (false, None) => KeyState::NotNeeded,
                (false, Some(_)) => return None,
            },
        })
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Index {
    /// The highest one that a profile of this root ever got. It outlives the profile: one that
    /// comes back under the same ref must not repeat a revision that a Host has seen.
    last_revision: u64,
    /// By ref.
    entries: BTreeMap<String, Slot>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Slot {
    /// A part of the name of the entry, because the roots of one machine share a key store.
    random: String,
    /// Those that may have the entry.
    stores: BTreeSet<Place>,
}

impl Slot {
    fn name(&self) -> String {
        format!("byok-provider-{}", self.random)
    }
}

impl Index {
    fn read(directory: &Directory) -> Result<(Self, Option<FileVersion>)> {
        let read = || -> io::Result<_> {
            let mut file = match directory.open_file(Path::new(INDEX_FILE)) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    return Ok((Self::default(), None));
                }
                file => file?,
            };
            let seen = FileVersion::of(&file)?;
            let mut text = Vec::new();
            file.read_to_end(&mut text)?;
            Ok((serde_json::from_slice(&text)?, Some(seen)))
        };
        read().map_err(ProviderError::Index)
    }

    fn write(&self, directory: &Directory, seen: Option<FileVersion>) -> Result<()> {
        let text = serde_json::to_vec(self).expect("an index always has a JSON form");
        directory
            .replace_file(Path::new(INDEX_FILE), &text, seen)
            .map_err(|error| match error {
                ReplaceError::Io(error) => ProviderError::Index(error),
                ReplaceError::Changed => ProviderError::Index(io::Error::other(error)),
            })
    }

    fn slot_or_new(&mut self, profile_ref: &str) -> Result<&mut Slot> {
        Ok(match self.entries.entry(profile_ref.to_owned()) {
            btree_map::Entry::Occupied(slot) => slot.into_mut(),
            btree_map::Entry::Vacant(free) => {
                let mut random = [0; 16];
                getrandom::fill(&mut random).map_err(|_| ProviderError::Random)?;
                free.insert(Slot {
                    random: format!("{:032x}", u128::from_be_bytes(random)),
                    stores: BTreeSet::new(),
                })
            }
        })
    }
}

/// No HTTP header can hold another key, so every request of the task would fail.
fn checked(key: &ProviderKey) -> Result<Zeroizing<String>> {
    let key = key.expose();
    if key.is_empty() || key.contains(['\0', '\r', '\n']) {
        return Err(ProviderError::Key);
    }
    Ok(Zeroizing::new(key.to_owned()))
}

/// Validates a provider endpoint URL against the device's SSRF / plaintext-transport rules.
pub fn check_address(base_url: &str, allow_lan_http: bool) -> Result<()> {
    let refused = |why| Err(ProviderError::BaseUrl(why));
    let Ok(url) = Url::parse(base_url) else {
        return refused("is not a URL");
    };
    // The address is shown and logged, and these parts can hold a key.
    let has_user = !url.username().is_empty() || url.password().is_some();
    if has_user || url.query().is_some() || url.fragment().is_some() {
        return refused("must not contain a user name, a password, a query or a fragment");
    }
    let address = match url.host() {
        Some(Host::Ipv4(address)) => Some(IpAddr::V4(address)),
        // An IPv4 address in the form of IPv6 reaches the same machine.
        Some(Host::Ipv6(address)) => Some(address.to_canonical()),
        Some(Host::Domain(_)) | None => None,
    };
    if address.is_some_and(|ip| ip.is_unspecified()) {
        return refused("must not be an unspecified IP address");
    }
    let is_lan = url.host_str().is_some_and(Provider::is_lan_host);
    // A profile can come from elsewhere, and must not point into the network of the user unless
    // explicitly opted in.
    if !allow_lan_http && address.is_some_and(is_private) {
        return refused("must not be an IP address of a private network");
    }
    let is_local =
        url.host_str() == Some("localhost") || address.is_some_and(|address| address.is_loopback());
    // The key must not cross a public network in the clear.
    let http_allowed = url.scheme() == "http" && (is_local || (allow_lan_http && is_lan));
    if url.scheme() != "https" && !http_allowed {
        return refused("must use https, or http on this machine (or LAN with allow_lan_http)");
    }
    Ok(())
}

fn is_private(address: IpAddr) -> bool {
    address.is_unspecified()
        || match address {
            IpAddr::V4(address) => address.is_private() || address.is_link_local(),
            IpAddr::V6(address) => address.is_unique_local() || address.is_unicast_link_local(),
        }
}
