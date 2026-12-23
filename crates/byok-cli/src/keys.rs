//! The key store that the operator chose.

use byok_device::identity::Secrets;
use byok_platform::key_store::{KeyStore, KeyStoreError};
use std::path::Path;

/// The file, or without one the key store of the system. Neither stands in for the other.
pub fn open(file: Option<&Path>) -> Result<Box<dyn Secrets>, KeyStoreError> {
    let store = match file {
        #[cfg(target_os = "linux")]
        Some(file) => KeyStore::open_file(file)?,
        #[cfg(not(target_os = "linux"))]
        Some(_) => {
            let why = "only Linux keeps keys in a file, and this system has its own key store";
            return Err(KeyStoreError::Unavailable(why));
        }
        None => KeyStore::open()?,
    };
    Ok(Box::new(store))
}
