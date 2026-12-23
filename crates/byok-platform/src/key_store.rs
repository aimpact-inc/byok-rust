//! A small secret by name, in the key store of the operating system.
//!
//! macOS: a keychain. Windows: the Credential Manager of the user. No other system has one yet, and
//! none falls back to a file: a store that cannot be used is an error.
//!
//! No call opens a dialog. A device runs where nobody may see one, and the call would wait for ever.

#[cfg(target_os = "macos")]
#[path = "key_store/macos.rs"]
mod sys;
#[cfg(windows)]
#[path = "key_store/windows.rs"]
mod sys;
#[cfg(not(any(target_os = "macos", windows)))]
#[path = "key_store/none.rs"]
mod sys;

/// What the Credential Manager takes, and the limit on every system.
pub const MAX_SECRET_BYTES: usize = 2560;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum KeyStoreError {
    #[error("the system has no key store that this process can use: {0}")]
    Unavailable(&'static str),
    /// Locked, or the user would have to admit this program.
    #[error("the key store would have to ask the user")]
    NeedsUser,
    #[error("a secret has 1 to {MAX_SECRET_BYTES} bytes")]
    Length,
    #[error("the name of a secret is empty or contains NUL")]
    Name,
    #[error("the key store failed with system error {0}")]
    System(i32),
}

/// The caller sees to it that one process at a time writes a name.
#[derive(Debug)]
pub struct KeyStore(sys::Store);

impl KeyStore {
    /// The store of the current user. On macOS that is the default keychain, and the first call sets
    /// an environment variable of the process (`__CF_USER_TEXT_ENCODING`). So call it before other
    /// threads read the environment.
    pub fn open() -> Result<Self, KeyStoreError> {
        sys::Store::open().map(Self)
    }

    /// An existing keychain file, for a Mac on which nobody logs in. Somebody else unlocks it.
    #[cfg(target_os = "macos")]
    pub fn open_keychain(path: &std::path::Path) -> Result<Self, KeyStoreError> {
        sys::Store::open_file(path).map(Self)
    }

    pub fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        self.0.read(checked(name)?)
    }

    /// Replaces the secret in one step: a killed process leaves the old one or the new one.
    pub fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        // A keychain ignores an update to an empty secret, and reports success.
        if !(1..=MAX_SECRET_BYTES).contains(&secret.len()) {
            return Err(KeyStoreError::Length);
        }
        self.0.write(checked(name)?, secret)
    }

    /// An absent secret is already deleted.
    pub fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        self.0.delete(checked(name)?)
    }
}

/// A name with NUL would be cut there on Windows, and name another secret.
fn checked(name: &str) -> Result<&str, KeyStoreError> {
    if name.is_empty() || name.contains('\0') {
        return Err(KeyStoreError::Name);
    }
    Ok(name)
}
