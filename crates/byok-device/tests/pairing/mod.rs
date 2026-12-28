//! A pairing with a Host in this process that has every tenant.

use byok_device::home::DeviceRoot;
use byok_device::http::Client;
use byok_device::identity::{Identity, Secrets};
use byok_platform::key_store::KeyStoreError;
use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use serde_json::{Value, json};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// Stands in for the key store of the system. It lasts as long as its directory.
pub struct Keys(pub PathBuf);

impl Secrets for Keys {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        match fs::read(self.0.join(name)) {
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            bytes => Ok(Some(bytes.unwrap())),
        }
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        fs::create_dir_all(&self.0).unwrap();
        fs::write(self.0.join("next"), secret).unwrap();
        fs::rename(self.0.join("next"), self.0.join(name)).unwrap();
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        let _ = fs::remove_file(self.0.join(name));
        Ok(())
    }
}

/// The identity of `root`, whose key store is the directory `keys`. A pairing code of its Host is the
/// name of a tenant, and gives another device id each time.
pub fn identity(root: &DeviceRoot, keys: &Path) -> Identity {
    static DEVICES: AtomicU64 = AtomicU64::new(0);
    let client = Client::in_process(|request| async move {
        let body = request.into_body().collect().await.unwrap().to_bytes();
        let body: Value = serde_json::from_slice(&body).unwrap();
        let answer = json!({
            "tenantId": body["pairingCode"],
            "deviceId": format!("device-{}", DEVICES.fetch_add(1, Relaxed)),
            "accessToken": "token",
            "expiresIn": 3600,
        });
        http::Response::new(Full::new(Bytes::from(answer.to_string())))
    });
    let keys = Box::new(Keys(keys.to_owned()));
    Identity::open_with_client(root, "product", client, keys).unwrap()
}
