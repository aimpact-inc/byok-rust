//! The paired phones of a host: public keys and labels, never a private key.
//!
//! [`FilePhoneStore`] keeps them in `<root>/remote/phones.json`. The revocation ledger is stronger than
//! this file: a restored older copy never brings a revoked phone back.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use byok_wire::direct_channel::PhoneId;
use byok_wire::hpke::P256PublicKey;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use super::fence::{RevocationStore, is_valid_phone_id};
use super::private_file::PrivateFile;
use super::{MAX_SAFE_JS_INTEGER, REMOTE_DIR, decode_public_key};

const PHONES_FILE: &str = "phones.json";
const SCHEMA_VERSION: u32 = 1;

/// One paired phone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PairedPhoneRecord {
    pub phone_id: String,
    pub label: String,
    pub signing_key_hex: String,
    pub paired_at_ms: u64,
    pub last_seen_at_ms: Option<u64>,
}

impl PairedPhoneRecord {
    pub fn signing_key(&self) -> Option<P256PublicKey> {
        decode_public_key(&self.signing_key_hex)
    }
}

/// Where a host keeps its paired phones.
pub trait PairedPhoneStore: Send + Sync + 'static {
    fn get(&self, phone_id: &str) -> Option<PairedPhoneRecord>;
    fn list(&self) -> Vec<PairedPhoneRecord>;
    fn insert(&self, record: PairedPhoneRecord) -> Result<(), String>;
    fn delete(&self, phone_id: &str);
    fn touch_seen(&self, phone_id: &str, seen_at_ms: u64);
}

/// Simple thread-safe in-memory [`PairedPhoneStore`] suitable for tests and harnesses.
#[derive(Clone, Debug, Default)]
pub struct InMemoryPhoneStore {
    inner: Arc<Mutex<HashMap<String, PairedPhoneRecord>>>,
}

impl InMemoryPhoneStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl PairedPhoneStore for InMemoryPhoneStore {
    fn get(&self, phone_id: &str) -> Option<PairedPhoneRecord> {
        self.inner.lock().get(phone_id).cloned()
    }

    fn list(&self) -> Vec<PairedPhoneRecord> {
        self.inner.lock().values().cloned().collect()
    }

    fn insert(&self, record: PairedPhoneRecord) -> Result<(), String> {
        self.inner.lock().insert(record.phone_id.clone(), record);
        Ok(())
    }

    fn delete(&self, phone_id: &str) {
        self.inner.lock().remove(phone_id);
    }

    fn touch_seen(&self, phone_id: &str, seen_at_ms: u64) {
        if let Some(entry) = self.inner.lock().get_mut(phone_id) {
            entry.last_seen_at_ms = Some(seen_at_ms);
        }
    }
}

/// Returns `<root>/remote/phones.json`, outside the `<root>/host/` that a backup restores.
pub fn phones_path(root: &Path) -> PathBuf {
    root.join(REMOTE_DIR).join(PHONES_FILE)
}

/// Errors returned when loading or updating [`FilePhoneStore`].
#[derive(Debug, thiserror::Error)]
pub enum PhoneStoreError {
    #[error("Remote phone registry {path} is damaged: {detail}")]
    Damaged { path: PathBuf, detail: String },
    #[error("Invalid phoneId for phone registry: {0}")]
    InvalidPhoneId(String),
    #[error("Invalid signing key for phone {0}")]
    InvalidSigningKey(String),
    #[error("Invalid timestamp for phone {phone_id}: {timestamp}")]
    InvalidTimestamp { phone_id: String, timestamp: u64 },
    #[error("Phone pairing {0} is revoked")]
    Revoked(String),
    #[error("I/O error updating phone registry {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PhoneRegistryJson {
    schema_version: u32,
    phones: Vec<PairedPhoneRecord>,
}

/// The paired phones in `<root>/remote/phones.json`, a private file.
#[derive(Clone, Debug)]
pub struct FilePhoneStore {
    file: PrivateFile,
    revocations: RevocationStore,
    entries: Arc<Mutex<BTreeMap<String, PairedPhoneRecord>>>,
}

impl FilePhoneStore {
    /// Fails on a link, a file that is not regular, and contents that are not exactly the registry.
    /// Removes every phone that `revocations` holds before anyone can see it.
    pub fn open(
        root: impl Into<PathBuf>,
        revocations: &RevocationStore,
    ) -> Result<Self, PhoneStoreError> {
        let file = PrivateFile::new(&root.into(), REMOTE_DIR, PHONES_FILE);
        let raw = file.read().map_err(|error| PhoneStoreError::Damaged {
            path: file.path().to_owned(),
            detail: error.to_string(),
        })?;
        let mut entries = match raw {
            Some(raw) => parse_registry(file.path(), &raw)?,
            None => BTreeMap::new(),
        };
        let before = entries.len();
        entries.retain(|phone_id, _| !revocations.is_revoked(phone_id));
        let purged = entries.len() != before;
        let store = Self {
            file,
            revocations: revocations.clone(),
            entries: Arc::new(Mutex::new(entries)),
        };
        if purged {
            store.write(&store.entries.lock())?;
        }
        Ok(store)
    }

    pub fn path(&self) -> &Path {
        self.file.path()
    }

    fn write(&self, entries: &BTreeMap<String, PairedPhoneRecord>) -> Result<(), PhoneStoreError> {
        let payload = encode_registry(self.file.path(), entries)?;
        self.file
            .write(&payload)
            .map_err(|source| PhoneStoreError::Io {
                path: self.file.path().to_owned(),
                source,
            })
    }
}

impl PairedPhoneStore for FilePhoneStore {
    fn get(&self, phone_id: &str) -> Option<PairedPhoneRecord> {
        self.entries.lock().get(phone_id).cloned()
    }

    fn list(&self) -> Vec<PairedPhoneRecord> {
        self.entries.lock().values().cloned().collect()
    }

    fn insert(&self, record: PairedPhoneRecord) -> Result<(), String> {
        validate_record(&record).map_err(|err| err.to_string())?;
        // The locks are always taken in this order: the entries, then the ledger.
        let mut entries = self.entries.lock();
        if self.revocations.is_revoked(&record.phone_id) {
            return Err(PhoneStoreError::Revoked(record.phone_id).to_string());
        }
        let mut next = entries.clone();
        next.insert(record.phone_id.clone(), record);
        self.write(&next).map_err(|err| err.to_string())?;
        *entries = next;
        Ok(())
    }

    fn delete(&self, phone_id: &str) {
        let mut entries = self.entries.lock();
        if !entries.contains_key(phone_id) {
            return;
        }
        let mut next = entries.clone();
        next.remove(phone_id);
        if self.write(&next).is_ok() {
            *entries = next;
        }
    }

    fn touch_seen(&self, phone_id: &str, seen_at_ms: u64) {
        if seen_at_ms > MAX_SAFE_JS_INTEGER {
            return;
        }
        let mut entries = self.entries.lock();
        let Some(entry) = entries.get_mut(phone_id) else {
            return;
        };
        if entry.last_seen_at_ms.is_some_and(|prev| seen_at_ms <= prev) {
            return;
        }
        entry.last_seen_at_ms = Some(seen_at_ms);
        let _ = self.write(&entries);
    }
}

fn validate_record(record: &PairedPhoneRecord) -> Result<(), PhoneStoreError> {
    if !is_valid_phone_id(&record.phone_id) {
        return Err(PhoneStoreError::InvalidPhoneId(record.phone_id.clone()));
    }
    if record.paired_at_ms > MAX_SAFE_JS_INTEGER {
        return Err(PhoneStoreError::InvalidTimestamp {
            phone_id: record.phone_id.clone(),
            timestamp: record.paired_at_ms,
        });
    }
    if let Some(seen) = record.last_seen_at_ms
        && seen > MAX_SAFE_JS_INTEGER
    {
        return Err(PhoneStoreError::InvalidTimestamp {
            phone_id: record.phone_id.clone(),
            timestamp: seen,
        });
    }
    let Some(pub_key) = record.signing_key() else {
        return Err(PhoneStoreError::InvalidSigningKey(record.phone_id.clone()));
    };
    if PhoneId::of(&pub_key).to_string() != record.phone_id {
        return Err(PhoneStoreError::InvalidSigningKey(record.phone_id.clone()));
    }
    Ok(())
}

fn parse_registry(
    file: &Path,
    raw: &str,
) -> Result<BTreeMap<String, PairedPhoneRecord>, PhoneStoreError> {
    let parsed: PhoneRegistryJson =
        serde_json::from_str(raw).map_err(|err| PhoneStoreError::Damaged {
            path: file.to_path_buf(),
            detail: err.to_string(),
        })?;
    if parsed.schema_version != SCHEMA_VERSION {
        return Err(PhoneStoreError::Damaged {
            path: file.to_path_buf(),
            detail: format!("unsupported schemaVersion {}", parsed.schema_version),
        });
    }

    let mut entries = BTreeMap::new();
    for record in parsed.phones {
        validate_record(&record).map_err(|err| PhoneStoreError::Damaged {
            path: file.to_path_buf(),
            detail: err.to_string(),
        })?;
        if entries.insert(record.phone_id.clone(), record).is_some() {
            return Err(PhoneStoreError::Damaged {
                path: file.to_path_buf(),
                detail: "duplicate phoneId entry".to_owned(),
            });
        }
    }
    Ok(entries)
}

fn encode_registry(
    file: &Path,
    entries: &BTreeMap<String, PairedPhoneRecord>,
) -> Result<Vec<u8>, PhoneStoreError> {
    let json = PhoneRegistryJson {
        schema_version: SCHEMA_VERSION,
        phones: entries.values().cloned().collect(),
    };
    let mut encoded = serde_json::to_vec(&json).map_err(|err| PhoneStoreError::Damaged {
        path: file.to_path_buf(),
        detail: err.to_string(),
    })?;
    encoded.push(b'\n');
    Ok(encoded)
}
