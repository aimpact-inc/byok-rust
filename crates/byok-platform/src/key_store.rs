//! A small secret by name, in the key store of the operating system.
//!
//! macOS: a keychain. Windows: the Credential Manager of the user. Linux: the Secret Service of the
//! desktop, or a private file for a machine without one. Whoever opens the store chooses, and nothing
//! falls back to the file: a store that cannot be used is an error.
//!
//! Only Linux has the file. The other systems have a key store on every machine, with or without a
//! desktop: a Mac opens a keychain file, and Windows keeps one store for each user.
//!
//! No call opens a dialog. A device runs where nobody may see one, and the call would wait for ever.

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
use linux as sys;
#[cfg(target_os = "macos")]
#[path = "key_store/macos.rs"]
mod sys;
#[cfg(windows)]
#[path = "key_store/windows.rs"]
mod sys;

use std::path::{Path, PathBuf};

/// What the Credential Manager takes, and the limit on every system.
pub const MAX_SECRET_BYTES: usize = 2560;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum KeyStoreError {
    #[error("the system has no key store that this process can use: {0}")]
    Unavailable(&'static str),
    /// Locked, or the user would have to admit this program.
    #[error("the key store would have to ask the user")]
    NeedsUser,
    /// A write may have happened all the same.
    #[error("the key store did not answer in time")]
    TimedOut,
    /// It could give a wrong secret, or give the right one to somebody else.
    #[error("the key store is refused: {0}")]
    Refused(&'static str),
    #[error("a secret has 1 to {MAX_SECRET_BYTES} bytes")]
    Length,
    #[error("the name of a secret is empty or contains NUL")]
    Name,
    #[error("the key store failed with system error {0}")]
    System(i32),
}

/// The caller sees to it that one process at a time writes a name.
#[derive(Debug)]
pub struct KeyStore {
    store: sys::Store,
    file: Option<PathBuf>,
}

impl KeyStore {
    /// The store of the current user. On macOS that is the default keychain, and the first call sets
    /// an environment variable of the process (`__CF_USER_TEXT_ENCODING`). So call it before other
    /// threads read the environment.
    ///
    /// On Linux it is the Secret Service on the session bus. It needs `/usr/bin/secret-tool`, which
    /// Debian and Ubuntu pack as `libsecret-tools`, and an unlocked default keyring.
    pub fn open() -> Result<Self, KeyStoreError> {
        let (store, file) = (sys::Store::open()?, None);
        Ok(Self { store, file })
    }

    /// An existing keychain file, for a Mac on which nobody logs in. Somebody else unlocks it.
    #[cfg(target_os = "macos")]
    pub fn open_keychain(path: &Path) -> Result<Self, KeyStoreError> {
        let (store, file) = (sys::Store::open_file(path)?, Some(path.to_owned()));
        Ok(Self { store, file })
    }

    /// The file with this absolute path, for a machine without a Secret Service. The person who runs
    /// the machine has to choose it: whoever can read the disk or a backup of it gets the secrets.
    ///
    /// It has mode 0600, and its directory exists and has mode 0700. Both belong to this user, and
    /// no part of the path is a link. Several processes may use the file at once. One that is killed
    /// during a write can leave `.<name of the file>.tmp` with all secrets and the same mode beside
    /// it. The next write or delete removes that.
    #[cfg(target_os = "linux")]
    pub fn open_file(path: &Path) -> Result<Self, KeyStoreError> {
        let (store, file) = (sys::Store::open_file(path)?, Some(path.to_owned()));
        Ok(Self { store, file })
    }

    /// `None` for the store of the current user.
    pub fn file(&self) -> Option<&Path> {
        self.file.as_deref()
    }

    pub fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        self.store.read(checked(name)?)
    }

    /// Replaces the secret in one step: a killed process leaves the old one or the new one.
    pub fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        // A keychain ignores an update to an empty secret, and reports success.
        if !(1..=MAX_SECRET_BYTES).contains(&secret.len()) {
            return Err(KeyStoreError::Length);
        }
        self.store.write(checked(name)?, secret)
    }

    /// An absent secret is already deleted.
    pub fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        self.store.delete(checked(name)?)
    }
}

/// A name with NUL would be cut there on Windows, and name another secret.
fn checked(name: &str) -> Result<&str, KeyStoreError> {
    if name.is_empty() || name.contains('\0') {
        return Err(KeyStoreError::Name);
    }
    Ok(name)
}
