//! `byok` with its secrets in the directory that `BYOK_TEST_KEYS` names.

#![allow(clippy::unwrap_used)]

use byok_cli::{OpenKeys, SealedTasks};
use byok_device::identity::Secrets;
use byok_platform::key_store::KeyStoreError;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

struct Files(PathBuf);

impl Secrets for Files {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        match fs::read(self.0.join(name)) {
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            bytes => Ok(Some(bytes.unwrap())),
        }
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        fs::write(self.0.join(name), secret).unwrap();
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        let _ = fs::remove_file(self.0.join(name));
        Ok(())
    }

    fn file(&self) -> Option<&Path> {
        Some(&self.0)
    }
}

pub fn main() -> ExitCode {
    let open_keys: OpenKeys = |_| {
        let place = std::env::var_os("BYOK_TEST_KEYS").unwrap();
        Ok(Box::new(Files(place.into())))
    };
    byok_cli::run(open_keys, SealedTasks::Open)
}
