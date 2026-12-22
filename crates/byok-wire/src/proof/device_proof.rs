//! `byok-device-proof-v1`: a signature bound to one request.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as BASE64URL;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::claim::{ClaimError, Claims, is_base64url, present, require, unix_ms, unsigned};
use super::envelope::{DecodeError, DeviceKeyRow, Envelope, VerifyError};
use super::{MAX_SAFE_INTEGER, claim};

/// The HTTP header that carries the base64url envelope.
pub const DEVICE_PROOF_HEADER: &str = "x-byok-device-proof";
pub const MAX_DEVICE_PROOF_HEADER_BYTES: usize = 16 * 1024;

const MAX_CLOCK_SKEW_MS: u64 = 5 * 60_000;
const MAX_LIFETIME_MS: u64 = 15 * 60_000;
const TENANT_ID_MAX_UTF16: usize = 200;

#[derive(Debug, thiserror::Error)]
pub enum HeaderError {
    #[error("the envelope has no JSON form: {0}")]
    Json(#[from] serde_json::Error),
    #[error("the header would be over the limit")]
    TooLong,
}

/// The signed claims of one request. The members are in the order of the TypeScript schema.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeviceProofClaims {
    #[serde(deserialize_with = "unsigned")]
    pub version: u64,
    pub tenant_id: String,
    pub product_id: String,
    pub device_id: String,
    pub key_id: String,
    #[serde(deserialize_with = "unsigned")]
    pub key_epoch: u64,
    pub request_id: String,
    pub operation: String,
    pub resource: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub method: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub path: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub operation_id: Option<String>,
    pub body_sha256: String,
    #[serde(deserialize_with = "unsigned")]
    pub body_size: u64,
    pub issued_at: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub expires_at: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub nonce: Option<String>,
}

impl Claims for DeviceProofClaims {
    const SCHEMA: &'static str = "byok-device-proof-v1";
    const DOMAIN_PREFIX: &'static str = "byok-device-proof-v1\n";
    const SIGNATURE_CHARS: Option<usize> = None;

    fn check(&self) -> Result<(), ClaimError> {
        require(self.version == 1, "version")?;
        for (claim, value) in [
            ("tenantId", &self.tenant_id),
            ("productId", &self.product_id),
            ("deviceId", &self.device_id),
            ("keyId", &self.key_id),
            ("requestId", &self.request_id),
            ("operation", &self.operation),
            ("resource", &self.resource),
        ] {
            require(!value.is_empty(), claim)?;
        }
        require(self.key_epoch <= MAX_SAFE_INTEGER, "keyEpoch")?;
        require(
            self.method.as_ref().is_none_or(|method| {
                !method.is_empty() && method.bytes().all(|byte| byte.is_ascii_uppercase())
            }),
            "method",
        )?;
        require(
            self.path.as_ref().is_none_or(|path| path.starts_with('/')),
            "path",
        )?;
        require(
            self.operation_id.as_ref().is_none_or(|id| !id.is_empty()),
            "operationId",
        )?;
        require(is_content_hash(&self.body_sha256), "bodySha256")?;
        require(self.body_size <= MAX_SAFE_INTEGER, "bodySize")?;
        require(unix_ms(&self.issued_at).is_some(), "issuedAt")?;
        require(
            self.expires_at
                .as_ref()
                .is_none_or(|at| unix_ms(at).is_some()),
            "expiresAt",
        )?;
        require(
            self.nonce.as_ref().is_none_or(|nonce| !nonce.is_empty()),
            "nonce",
        )?;
        // Exactly one binding, or one request would have two signed byte strings, or none.
        require(
            self.method.is_some() == self.path.is_some(),
            "method and path",
        )?;
        require(
            self.method.is_some() != self.operation_id.is_some(),
            "request binding",
        )
    }
}

fn is_content_hash(text: &str) -> bool {
    text.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}

/// The request a proof must be bound to, as the server received it.
#[derive(Clone, Copy, Debug)]
pub struct ProofRequest<'a> {
    pub method: &'a str,
    /// Origin-relative, with the query string when there is one.
    pub path: &'a str,
    pub operation: &'a str,
    pub resource: &'a str,
    pub body: &'a [u8],
}

#[derive(Clone, Copy, Debug)]
pub struct ProofLimits {
    /// At most five minutes.
    pub clock_skew_ms: u64,
    /// Bounds `issuedAt` to `expiresAt`. At most fifteen minutes.
    pub max_lifetime_ms: u64,
}

impl Default for ProofLimits {
    fn default() -> Self {
        Self {
            clock_skew_ms: 60_000,
            max_lifetime_ms: 5 * 60_000,
        }
    }
}

impl Envelope<DeviceProofClaims> {
    /// Refuses a header that `decode_header` would refuse for its length.
    pub fn encode_header(&self) -> Result<String, HeaderError> {
        let header = BASE64URL.encode(self.encode()?);
        if header.len() > MAX_DEVICE_PROOF_HEADER_BYTES {
            return Err(HeaderError::TooLong);
        }
        Ok(header)
    }

    pub fn decode_header(value: &str) -> Result<Self, DecodeError> {
        if value.len() > MAX_DEVICE_PROOF_HEADER_BYTES || !is_base64url(value) {
            return Err(DecodeError::Header);
        }
        let bytes = BASE64URL.decode(value).map_err(|_| DecodeError::Header)?;
        Self::decode(std::str::from_utf8(&bytes).map_err(|_| DecodeError::Header)?)
    }

    /// Success does not consume `requestId`: the caller's ledger makes a proof single-use.
    pub fn verify(
        &self,
        request: &ProofRequest<'_>,
        row: &DeviceKeyRow<'_>,
        now_unix_ms: i64,
        limits: ProofLimits,
    ) -> Result<(), VerifyError> {
        if limits.clock_skew_ms > MAX_CLOCK_SKEW_MS || limits.max_lifetime_ms > MAX_LIFETIME_MS {
            return Err(VerifyError::Limits);
        }
        let claims = self.claims();
        ensure(
            claims.operation == request.operation,
            VerifyError::Operation,
        )?;
        ensure(claims.resource == request.resource, VerifyError::Resource)?;
        ensure(claims.operation_id.is_none(), VerifyError::OperationId)?;
        ensure(
            claims.method.as_deref() == Some(request.method),
            VerifyError::Method,
        )?;
        ensure(
            claims.path.as_deref() == Some(request.path),
            VerifyError::Path,
        )?;
        ensure(
            u64::try_from(request.body.len()) == Ok(claims.body_size),
            VerifyError::BodySize,
        )?;
        ensure(
            claims.body_sha256 == content_hash(request.body),
            VerifyError::BodyHash,
        )?;
        ensure(
            is_tenant_id(&claims.tenant_id) && row.tenant_id == claims.tenant_id,
            VerifyError::Tenant,
        )?;
        ensure(row.device_id == claims.device_id, VerifyError::Device)?;
        ensure(!row.revoked, VerifyError::Revoked)?;
        ensure(row.product_id == claims.product_id, VerifyError::Product)?;
        ensure(row.proof_key_id == claims.key_id, VerifyError::KeyId)?;
        ensure(
            row.proof_key_epoch == claims.key_epoch,
            VerifyError::KeyEpoch,
        )?;

        let skew = limits.clock_skew_ms as i64;
        let issued = unix_ms(&claims.issued_at).ok_or(VerifyError::ExpiryOrder)?;
        ensure(
            issued >= now_unix_ms.saturating_sub(skew),
            VerifyError::Expired,
        )?;
        ensure(
            issued <= now_unix_ms.saturating_add(skew),
            VerifyError::NotYetValid,
        )?;
        if let Some(expires_at) = &claims.expires_at {
            let expires = unix_ms(expires_at).ok_or(VerifyError::ExpiryOrder)?;
            // Unlike an assertion, a proof may expire the instant it is issued.
            ensure(expires >= issued, VerifyError::ExpiryOrder)?;
            ensure(
                (expires - issued) as u64 <= limits.max_lifetime_ms,
                VerifyError::Lifetime,
            )?;
            ensure(now_unix_ms <= expires + skew, VerifyError::Expired)?;
        }
        self.check_signature(row.public_key)
    }
}

fn content_hash(body: &[u8]) -> String {
    let hex: String = Sha256::digest(body)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("sha256:{hex}")
}

pub(super) fn is_tenant_id(text: &str) -> bool {
    !text.is_empty()
        && claim::is_trimmed(text)
        && text.encode_utf16().count() <= TENANT_ID_MAX_UTF16
        && !text.chars().any(char::is_control)
}

pub(super) fn ensure(valid: bool, error: VerifyError) -> Result<(), VerifyError> {
    if valid { Ok(()) } else { Err(error) }
}
