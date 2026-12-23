//! The signed envelope of all three claim sets, the device key and the verification errors.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as BASE64URL;
use ed25519_dalek::{Signature, Signer as _, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::claim::{ClaimError, Claims, Valid};
use crate::canonical::CanonicalError;
use crate::object;
use crate::scalar::is_base64url;

/// The only algorithm of envelope version 1.
const ALGORITHM: &str = "ed25519";

/// An unpadded base64url Ed25519 public key, the JWK `x` form of the device registry.
const PUBLIC_KEY_CHARS: usize = 43;

#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("the envelope is not JSON of this shape: {0}")]
    Json(#[from] serde_json::Error),
    #[error("the schema id is not the one expected")]
    Schema,
    #[error("the signature algorithm is not admitted")]
    Algorithm,
    #[error(transparent)]
    Claim(#[from] ClaimError),
    #[error("the signature is not unpadded base64url of the expected length")]
    SignatureEncoding,
    #[error("the header is empty, too long or not unpadded base64url of UTF-8")]
    Header,
}

/// Why a verification refused. A server answers all of them alike.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum VerifyError {
    #[error("the clock skew or lifetime limit is outside what is allowed")]
    Limits,
    #[error("the expected deployment binding is malformed")]
    Expected,
    #[error("the operation differs from the request")]
    Operation,
    #[error("the resource differs from the request")]
    Resource,
    #[error("the proof binds an operation id, and the request is bound by method and path")]
    OperationId,
    #[error("the method differs from the request")]
    Method,
    #[error("the path differs from the request")]
    Path,
    #[error("the body size differs from the request")]
    BodySize,
    #[error("the body hash differs from the request")]
    BodyHash,
    #[error("the tenant id of the claim or the row is malformed or not the row's")]
    Tenant,
    #[error("the row is not of the claimed device")]
    Device,
    #[error("the product differs from the row or the deployment")]
    Product,
    #[error("the issuer differs from the deployment")]
    Issuer,
    #[error("the audience differs from the one served")]
    Audience,
    #[error("the device is revoked")]
    Revoked,
    #[error("the key id is not the row's")]
    KeyId,
    #[error("the key epoch is not the row's")]
    KeyEpoch,
    #[error("issued in the future")]
    NotYetValid,
    #[error("expired")]
    Expired,
    #[error("the expiry is not after the issue time")]
    ExpiryOrder,
    #[error("the lifetime is over the limit")]
    Lifetime,
    #[error("the registered public key is malformed")]
    MalformedKey,
    #[error("the signature does not match")]
    Signature,
    #[error("the claims have no canonical form")]
    Canonical,
}

/// The verifier's own current row of the device, looked up by the claimed ids. The claims are
/// lookup keys; this row is the authority.
#[derive(Clone, Copy, Debug)]
pub struct DeviceKeyRow<'a> {
    pub tenant_id: &'a str,
    pub product_id: &'a str,
    pub device_id: &'a str,
    /// JWK `x` of the registered Ed25519 key.
    pub public_key: &'a str,
    pub proof_key_id: &'a str,
    pub proof_key_epoch: u64,
    pub revoked: bool,
}

/// The private half of a device identity key.
pub struct DeviceSigningKey(SigningKey);

impl DeviceSigningKey {
    /// From the 32-byte RFC 8032 secret. The caller generates and stores it.
    pub fn from_seed(seed: &[u8; 32]) -> Self {
        Self(SigningKey::from_bytes(seed))
    }

    pub fn public_key(&self) -> String {
        BASE64URL.encode(self.0.verifying_key().as_bytes())
    }
}

impl fmt::Debug for DeviceSigningKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DeviceSigningKey(..)")
    }
}

/// A claim set with its signature. Decoding checks the shape only; `verify` checks the authority.
#[derive(Clone, PartialEq, Eq)]
pub struct Envelope<C> {
    claims: Valid<C>,
    signature: String,
}

/// Without the signature: whoever has it can use the envelope until it expires.
impl<C: fmt::Debug> fmt::Debug for Envelope<C> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Envelope")
            .field("claims", &self.claims)
            .finish_non_exhaustive()
    }
}

#[derive(Serialize)]
struct Outgoing<'a, C> {
    schema: &'static str,
    algorithm: &'static str,
    protected: &'a C,
    signature: &'a str,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Incoming<'a> {
    schema: String,
    algorithm: String,
    #[serde(borrow)]
    protected: &'a RawValue,
    signature: String,
}

impl<C: Claims> Envelope<C> {
    pub fn sign(claims: Valid<C>, key: &DeviceSigningKey) -> Result<Self, CanonicalError> {
        let signature = key.0.sign(&claims.signing_input()?);
        Ok(Self {
            signature: BASE64URL.encode(signature.to_bytes()),
            claims,
        })
    }

    pub fn decode(text: &str) -> Result<Self, DecodeError> {
        let incoming: Incoming = object::from_str(text)?;
        // Before the claims, so another kind of envelope is named as such.
        if incoming.schema != C::SCHEMA {
            return Err(DecodeError::Schema);
        }
        if incoming.algorithm != ALGORITHM {
            return Err(DecodeError::Algorithm);
        }
        let claims = Valid::from_json(incoming.protected.get())?;
        if !is_base64url(&incoming.signature)
            || C::SIGNATURE_CHARS.is_some_and(|chars| incoming.signature.len() != chars)
        {
            return Err(DecodeError::SignatureEncoding);
        }
        Ok(Self {
            claims,
            signature: incoming.signature,
        })
    }

    /// The JSON text, with the members in the order the TypeScript SDK writes them.
    pub fn encode(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(&Outgoing {
            schema: C::SCHEMA,
            algorithm: ALGORITHM,
            protected: &*self.claims,
            signature: &self.signature,
        })
    }

    /// Unverified until `verify` succeeds. Its ids are what the caller looks the row up by.
    pub fn claims(&self) -> &Valid<C> {
        &self.claims
    }

    pub fn signature(&self) -> &str {
        &self.signature
    }

    pub(super) fn check_signature(&self, public_key: &str) -> Result<(), VerifyError> {
        let key = verifying_key(public_key)?;
        let signature = BASE64URL
            .decode(&self.signature)
            .ok()
            .and_then(|bytes| Signature::from_slice(&bytes).ok())
            .ok_or(VerifyError::Signature)?;
        let input = self
            .claims
            .signing_input()
            .map_err(|_| VerifyError::Canonical)?;
        // Strict: WebCrypto runtimes differ on small-order points, this refuses them.
        key.verify_strict(&input, &signature)
            .map_err(|_| VerifyError::Signature)
    }
}

fn verifying_key(public_key: &str) -> Result<VerifyingKey, VerifyError> {
    (public_key.len() == PUBLIC_KEY_CHARS)
        .then(|| BASE64URL.decode(public_key).ok())
        .flatten()
        .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
        .and_then(|bytes| VerifyingKey::from_bytes(&bytes).ok())
        .filter(|key| !key.is_weak())
        .ok_or(VerifyError::MalformedKey)
}
