//! The installations of a coordinator, and what proves that a request comes from one.

use crate::StoreError;
use async_trait::async_trait;
use byok_kernel::{InstallationId, TenantId};
use std::fmt;

/// The SHA-256 of a pairing code or an access token. The store never sees the secret itself.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretHash(pub [u8; 32]);

impl fmt::Debug for SecretHash {
    /// A pairing code is short enough to find from its hash.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretHash(..)")
    }
}

/// One installation that is not revoked. It is the authority for its tenant and its product.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Device {
    pub tenant: TenantId,
    pub product: String,
    pub installation: InstallationId,
    pub name: String,
    pub public_key: String,
    /// A machine has one current device in each product of a tenant.
    pub machine: Option<String>,
}

#[derive(Clone, Debug)]
pub struct PairingCode {
    /// The part of the code that finds this row. A wrong guess of the rest counts as a try.
    pub id: String,
    /// Of the whole code.
    pub secret: SecretHash,
    pub tenant: TenantId,
    pub product: String,
    /// How many pairings may fail before the code is refused.
    pub tries: u32,
    pub expires_at: u64,
}

#[derive(Clone, Debug)]
pub struct AccessToken {
    pub hash: SecretHash,
    pub expires_at: u64,
}

/// A request to turn a pairing code into a device.
#[derive(Clone, Debug)]
pub struct Enrollment {
    pub code: String,
    pub secret: SecretHash,
    /// The id of the device, if this makes a new one.
    pub installation: InstallationId,
    pub name: String,
    pub public_key: String,
    pub machine: Option<String>,
    /// The digest of the device that the client takes for the current one of the machine. It is
    /// not read without a machine.
    pub expected: Option<String>,
    pub digest: fn(&Device) -> String,
    pub token: AccessToken,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Enrolled {
    Registered {
        device: Device,
        /// The former device of the machine, now revoked.
        superseded: Option<Revocation>,
    },
    /// The machine has another current device than the client expected. The code stays usable.
    Outdated { current: Option<String> },
    /// The code is unknown, wrong, expired, used, or out of tries.
    CodeRefused,
}

/// A device that lost its access while its open runs may still have to be closed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Revocation {
    pub tenant: TenantId,
    pub installation: InstallationId,
    pub cause: String,
}

/// Times are milliseconds since the Unix epoch. What has an `expires_at` is valid before it, and
/// the store removes it some time later.
#[async_trait]
pub trait DeviceStore: Send + Sync {
    /// Returns `false` and writes nothing when another code has this id.
    async fn issue_code(&self, code: PairingCode, now: u64) -> Result<bool, StoreError>;

    /// Uses up the code, registers the device, revokes the former device of the machine and stores
    /// the token, in one commit. A client that lost the answer may repeat its request: the same
    /// device gets another token.
    async fn enroll(&self, enrollment: Enrollment, now: u64) -> Result<Enrolled, StoreError>;

    /// For a request that names only the installation, before its tenant is known.
    async fn device(&self, id: &InstallationId) -> Result<Option<Device>, StoreError>;

    async fn add_nonce(
        &self,
        id: &InstallationId,
        nonce: &str,
        expires_at: u64,
        now: u64,
    ) -> Result<(), StoreError>;

    /// Removes the nonce and stores the token in one commit. Returns `false` and stores nothing
    /// when this device has no such nonce any more.
    async fn redeem_nonce(
        &self,
        id: &InstallationId,
        nonce: &str,
        token: AccessToken,
        now: u64,
    ) -> Result<bool, StoreError>;

    /// Returns `true` for the first use of this word by the device, and `false` for any other one before
    /// `expires_at`, or when the device is revoked. A word shares its row with the nonces, so it must
    /// not look like one.
    async fn use_once(
        &self,
        id: &InstallationId,
        word: &str,
        expires_at: u64,
        now: u64,
    ) -> Result<bool, StoreError>;

    async fn token_holder(
        &self,
        token: &SecretHash,
        now: u64,
    ) -> Result<Option<Device>, StoreError>;

    /// Ends every access of the device at once, and records in the same commit that its open runs
    /// must be closed. Returns `false` when the tenant has no such device.
    async fn revoke(&self, revocation: &Revocation) -> Result<bool, StoreError>;

    /// Every revocation that [`Self::forget`] has not finished.
    async fn revocations(&self) -> Result<Vec<Revocation>, StoreError>;

    /// Removes a revoked device, after its runs were closed.
    async fn forget(&self, revocation: &Revocation) -> Result<(), StoreError>;
}
