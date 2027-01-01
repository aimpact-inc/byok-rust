//! `byok-device-assertion-v1` and `byok-task-assertion-v1`: short-lived, audience-scoped
//! statements. The two never stand in for each other.

use serde::{Deserialize, Serialize};

use super::claim::{ClaimError, Claims, require};
use super::device_proof::{ensure, is_tenant_id};
use super::envelope::{DeviceKeyRow, Envelope, VerifyError};
use crate::object::object;
use crate::scalar::{is_base64url, is_trimmed, unix_ms, unsigned};
use crate::v10::common::{AgentId, AgentProfileRevision, ToolsetId};

/// The hard ceiling on `issuedAt` to `expiresAt`, whoever minted the envelope.
pub const DEVICE_ASSERTION_MAX_TTL_MS: u64 = 300_000;

/// Both kinds. A verifier serves no audience with spaces around it, either.
pub fn is_audience(text: &str) -> bool {
    is_exact(text) && text.len() <= AUDIENCE_MAX_BYTES
}

const AUDIENCE_MAX_BYTES: usize = 256;
const JTI_CHARS: usize = 22;
const SIGNATURE_CHARS: usize = 86;

/// The members are in the order of the TypeScript schema.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeviceAssertionClaims {
    #[serde(deserialize_with = "unsigned")]
    pub version: u64,
    pub issuer: String,
    pub product_id: String,
    pub device_id: String,
    pub audience: String,
    pub jti: String,
    pub issued_at: String,
    pub expires_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentRef {
    pub agent_id: String,
    pub profile_revision: String,
}

/// A device assertion plus the three bindings that scope it to one task.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TaskAssertionClaims {
    #[serde(deserialize_with = "unsigned")]
    pub version: u64,
    pub issuer: String,
    pub product_id: String,
    pub device_id: String,
    pub audience: String,
    pub jti: String,
    pub issued_at: String,
    pub expires_at: String,
    pub task_id: String,
    #[serde(deserialize_with = "object")]
    pub agent_ref: AgentRef,
    pub toolset_id: String,
}

/// The claims both kinds carry.
struct Common<'a> {
    version: u64,
    issuer: &'a str,
    product_id: &'a str,
    device_id: &'a str,
    audience: &'a str,
    jti: &'a str,
    issued_at: &'a str,
    expires_at: &'a str,
}

macro_rules! common {
    ($claims:expr) => {
        Common {
            version: $claims.version,
            issuer: &$claims.issuer,
            product_id: &$claims.product_id,
            device_id: &$claims.device_id,
            audience: &$claims.audience,
            jti: &$claims.jti,
            issued_at: &$claims.issued_at,
            expires_at: &$claims.expires_at,
        }
    };
}

impl Common<'_> {
    fn check(&self) -> Result<(), ClaimError> {
        require(self.version == 1, "version")?;
        require(!self.issuer.is_empty(), "issuer")?;
        require(!self.product_id.is_empty(), "productId")?;
        require(!self.device_id.is_empty(), "deviceId")?;
        let audience = self.audience;
        require(
            !audience.is_empty() && audience.len() <= AUDIENCE_MAX_BYTES,
            "audience",
        )?;
        require(self.jti.len() == JTI_CHARS && is_base64url(self.jti), "jti")?;
        require(unix_ms(self.issued_at).is_some(), "issuedAt")?;
        require(unix_ms(self.expires_at).is_some(), "expiresAt")
    }
}

impl Claims for DeviceAssertionClaims {
    const SCHEMA: &'static str = "byok-device-assertion-v1";
    const DOMAIN_PREFIX: &'static str = "byok-device-assertion-v1\n";
    const SIGNATURE_CHARS: Option<usize> = Some(SIGNATURE_CHARS);

    fn check(&self) -> Result<(), ClaimError> {
        common!(self).check()
    }
}

impl Claims for TaskAssertionClaims {
    const SCHEMA: &'static str = "byok-task-assertion-v1";
    const DOMAIN_PREFIX: &'static str = "byok-task-assertion-v1\n";
    const SIGNATURE_CHARS: Option<usize> = Some(SIGNATURE_CHARS);

    fn check(&self) -> Result<(), ClaimError> {
        common!(self).check()?;
        require(!self.task_id.is_empty(), "taskId")?;
        require(
            AgentId::new(&*self.agent_ref.agent_id).is_ok(),
            "agentRef.agentId",
        )?;
        require(
            AgentProfileRevision::new(&*self.agent_ref.profile_revision).is_ok(),
            "agentRef.profileRevision",
        )?;
        require(ToolsetId::new(&*self.toolset_id).is_ok(), "toolsetId")
    }
}

/// What the verifying deployment serves, compared exactly.
#[derive(Clone, Copy, Debug)]
pub struct ExpectedBinding<'a> {
    pub issuer: &'a str,
    pub product_id: &'a str,
    pub audience: &'a str,
}

fn is_exact(text: &str) -> bool {
    !text.is_empty() && is_trimmed(text)
}

fn verify_common(
    claims: &Common<'_>,
    expected: &ExpectedBinding<'_>,
    row: &DeviceKeyRow<'_>,
    now_unix_ms: i64,
    max_lifetime_ms: u64,
) -> Result<(), VerifyError> {
    ensure(
        is_exact(expected.issuer)
            && is_exact(expected.product_id)
            && is_audience(expected.audience),
        VerifyError::Expected,
    )?;
    ensure(
        (1..=DEVICE_ASSERTION_MAX_TTL_MS).contains(&max_lifetime_ms),
        VerifyError::Limits,
    )?;
    ensure(is_tenant_id(row.tenant_id), VerifyError::Tenant)?;
    ensure(row.device_id == claims.device_id, VerifyError::Device)?;
    ensure(!row.revoked, VerifyError::Revoked)?;

    // No clock skew, and `[issuedAt, expiresAt)` is half open: the short window is the margin.
    let issued = unix_ms(claims.issued_at).ok_or(VerifyError::ExpiryOrder)?;
    let expires = unix_ms(claims.expires_at).ok_or(VerifyError::ExpiryOrder)?;
    ensure(expires > issued, VerifyError::ExpiryOrder)?;
    ensure(
        (expires - issued) as u64 <= max_lifetime_ms,
        VerifyError::Lifetime,
    )?;
    ensure(now_unix_ms >= issued, VerifyError::NotYetValid)?;
    ensure(now_unix_ms < expires, VerifyError::Expired)?;

    ensure(claims.issuer == expected.issuer, VerifyError::Issuer)?;
    ensure(
        claims.product_id == expected.product_id && row.product_id == expected.product_id,
        VerifyError::Product,
    )?;
    ensure(claims.audience == expected.audience, VerifyError::Audience)
}

macro_rules! verify {
    ($claims:ty) => {
        impl Envelope<$claims> {
            /// Success does not consume `jti`: the caller burns it, keyed by schema as well.
            pub fn verify(
                &self,
                expected: &ExpectedBinding<'_>,
                row: &DeviceKeyRow<'_>,
                now_unix_ms: i64,
                max_lifetime_ms: u64,
            ) -> Result<(), VerifyError> {
                verify_common(
                    &common!(self.claims()),
                    expected,
                    row,
                    now_unix_ms,
                    max_lifetime_ms,
                )?;
                self.check_signature(row.public_key)
            }
        }
    };
}

verify!(DeviceAssertionClaims);
verify!(TaskAssertionClaims);
