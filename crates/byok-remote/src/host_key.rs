//! The secret that is the identity of a host.

use std::sync::Arc;

use byok_wire::direct_channel::HostKeys;
use byok_wire::hpke::P256PrivateKey;
use zeroize::Zeroizing;

use crate::rng;

const HOST_KEY_MATERIAL_LEN: usize = 64;

/// Errors returned when generating or parsing [`HostKeyMaterial`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum HostKeyError {
    #[error("Invalid host key material length: expected {expected} bytes, got {actual}")]
    InvalidLength { expected: usize, actual: usize },
    #[error("Invalid host signing private key: {0}")]
    InvalidSigningKey(String),
    #[error("Invalid host KEM private key: {0}")]
    InvalidKemKey(String),
    #[error("Invalid host key pair: {0}")]
    InvalidHostKeys(String),
}

/// Zeroizing 64-byte host identity secret (`sign_32 || kem_32`).
///
/// Intended strictly for OS keychain / `Secrets` custody — never written to JSON files by
/// this crate, and its `Debug` implementation redacts all key bytes.
#[derive(Clone)]
pub struct HostKeyMaterial {
    raw: Zeroizing<[u8; HOST_KEY_MATERIAL_LEN]>,
}

impl std::fmt::Debug for HostKeyMaterial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HostKeyMaterial")
            .field("raw", &"[REDACTED]")
            .finish()
    }
}

impl HostKeyMaterial {
    /// Generates a fresh P-256 signing + KEM host keypair using the OS CSPRNG.
    pub fn generate() -> Result<(Self, P256PrivateKey, Arc<HostKeys>), HostKeyError> {
        let mut rng = rng();
        let sign = P256PrivateKey::generate(&mut rng);
        let kem = P256PrivateKey::generate(&mut rng);
        let sign_bytes = sign.to_bytes();
        let kem_bytes = kem.to_bytes();
        let mut raw = Zeroizing::new([0u8; HOST_KEY_MATERIAL_LEN]);
        raw[..32].copy_from_slice(&*sign_bytes);
        raw[32..].copy_from_slice(&*kem_bytes);
        Self::from_bytes(&raw[..])
    }

    /// Parses and validates an exact 64-byte `sign_32 || kem_32` host key buffer.
    ///
    /// Rejects wrong lengths, invalid P-256 scalars (including zero), and equal signing/KEM keys.
    pub fn from_bytes(raw: &[u8]) -> Result<(Self, P256PrivateKey, Arc<HostKeys>), HostKeyError> {
        if raw.len() != HOST_KEY_MATERIAL_LEN {
            return Err(HostKeyError::InvalidLength {
                expected: HOST_KEY_MATERIAL_LEN,
                actual: raw.len(),
            });
        }
        let mut buf = Zeroizing::new([0u8; HOST_KEY_MATERIAL_LEN]);
        buf.copy_from_slice(raw);
        let mut sign_bytes = Zeroizing::new([0u8; 32]);
        sign_bytes.copy_from_slice(&buf[..32]);
        let mut kem_bytes = Zeroizing::new([0u8; 32]);
        kem_bytes.copy_from_slice(&buf[32..]);

        let sign_key = P256PrivateKey::from_bytes(&sign_bytes)
            .map_err(|err| HostKeyError::InvalidSigningKey(err.to_string()))?;
        let sign_for_host = P256PrivateKey::from_bytes(&sign_bytes)
            .map_err(|err| HostKeyError::InvalidSigningKey(err.to_string()))?;
        let kem_key = P256PrivateKey::from_bytes(&kem_bytes)
            .map_err(|err| HostKeyError::InvalidKemKey(err.to_string()))?;
        let host_keys = Arc::new(
            HostKeys::new(sign_for_host, kem_key)
                .map_err(|err| HostKeyError::InvalidHostKeys(err.to_string()))?,
        );
        Ok((Self { raw: buf }, sign_key, host_keys))
    }

    /// Exposes the raw `sign_32 || kem_32` bytes for storage in a `Secrets` / keychain backend.
    pub fn as_bytes(&self) -> &[u8; HOST_KEY_MATERIAL_LEN] {
        &self.raw
    }
}
