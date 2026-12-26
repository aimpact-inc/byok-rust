#![allow(unsafe_code)]

use super::KeyStoreError;
use std::io;
use std::ptr;
use windows_sys::Win32::Foundation::{ERROR_NO_SUCH_LOGON_SESSION, ERROR_NOT_FOUND};
use windows_sys::Win32::Security::Credentials::{
    CRED_PERSIST_LOCAL_MACHINE, CRED_TYPE_GENERIC, CREDENTIALW, CredDeleteW, CredFree, CredReadW,
    CredWriteW,
};

#[derive(Debug)]
pub(super) struct Store;

pub(super) fn delete_scoped_generic_passwords(_service: &str) -> Result<usize, KeyStoreError> {
    Ok(0)
}

fn wide(name: &str) -> Vec<u16> {
    name.encode_utf16().chain([0]).collect()
}

/// `None` when the secret is absent.
fn last_error() -> Option<KeyStoreError> {
    let code = io::Error::last_os_error().raw_os_error().unwrap_or(0);
    match code.cast_unsigned() {
        ERROR_NOT_FOUND => None,
        // For example a service, or a session over the network.
        ERROR_NO_SUCH_LOGON_SESSION => Some(KeyStoreError::Unavailable(
            "the logon session has no Credential Manager",
        )),
        _ => Some(KeyStoreError::System(code)),
    }
}

impl Store {
    pub fn open() -> Result<Self, KeyStoreError> {
        Ok(Self)
    }

    pub fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        let name = wide(name);
        let mut found: *mut CREDENTIALW = ptr::null_mut();
        // SAFETY: the name ends with NUL, and both pointers live through the call.
        if unsafe { CredReadW(name.as_ptr(), CRED_TYPE_GENERIC, 0, &mut found) } == 0 {
            return last_error().map_or(Ok(None), Err);
        }
        // SAFETY: the call succeeded, so `found` is one credential that we own until `CredFree`. Its
        // blob has the given size, and may be null only when it is empty.
        unsafe {
            let (blob, size) = (
                (*found).CredentialBlob,
                (*found).CredentialBlobSize as usize,
            );
            let mut secret = Vec::with_capacity(size);
            if size > 0 {
                let blob = std::slice::from_raw_parts_mut(blob, size);
                secret.extend_from_slice(blob);
                blob.fill(0);
            }
            CredFree(found.cast());
            Ok(Some(secret))
        }
    }

    pub fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        let mut name = wide(name);
        let mut user = wide("byok");
        let credential = CREDENTIALW {
            Type: CRED_TYPE_GENERIC,
            TargetName: name.as_mut_ptr(),
            CredentialBlobSize: u32::try_from(secret.len()).map_err(|_| KeyStoreError::Length)?,
            CredentialBlob: secret.as_ptr().cast_mut(),
            // An identity belongs to one machine, so it does not roam with the user.
            Persist: CRED_PERSIST_LOCAL_MACHINE,
            UserName: user.as_mut_ptr(),
            ..Default::default()
        };
        // SAFETY: every pointer lives through the call, which only reads what they point to.
        if unsafe { CredWriteW(&credential, 0) } == 0 {
            return Err(last_error().unwrap_or(KeyStoreError::System(ERROR_NOT_FOUND as i32)));
        }
        Ok(())
    }

    pub fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        let name = wide(name);
        // SAFETY: the name ends with NUL and lives through the call.
        if unsafe { CredDeleteW(name.as_ptr(), CRED_TYPE_GENERIC, 0) } == 0 {
            return last_error().map_or(Ok(()), Err);
        }
        Ok(())
    }
}
