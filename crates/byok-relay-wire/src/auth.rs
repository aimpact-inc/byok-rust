//! P-256 ECDSA authentication for `HostHello` self-authenticating relay rooms.

use p256::PublicKey;
use p256::ecdsa::signature::{Signer as _, Verifier as _};
use p256::ecdsa::{Signature, SigningKey, VerifyingKey};
use thiserror::Error;

use crate::wire::{
    HOST_HELLO_MAX_CLOCK_SKEW_MS, HostHello, P256_PUBLIC_KEY_SEC1_LEN, P256_SIGNATURE_LEN,
    RELAY_AUTH_DOMAIN, RELAY_PROTOCOL_VERSION, compute_host_key_id, decode_base64url,
    encode_base64url, validate_host_key_id, validate_instance_id,
};

/// Errors returned while signing or verifying a [`HostHello`] message.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum AuthError {
    #[error("unsupported HostHello version: expected {RELAY_PROTOCOL_VERSION}")]
    UnsupportedVersion,
    #[error("invalid host signing private key")]
    InvalidPrivateKey,
    #[error("invalid uncompressed P-256 public key")]
    InvalidPublicKey,
    #[error("host signing key and KEM key must differ")]
    IdenticalHostKeys,
    #[error("invalid hostKeyId")]
    InvalidHostKeyId,
    #[error("hostKeyId does not match URL room ID or derived key hash")]
    HostKeyIdMismatch,
    #[error("invalid instanceId")]
    InvalidInstanceId,
    #[error("timestampMs exceeds allowed clock skew")]
    ClockSkewExceeded,
    #[error("invalid 64-byte IEEE P1363 ECDSA signature")]
    InvalidSignatureEncoding,
    #[error("ECDSA signature verification failed")]
    SignatureVerificationFailed,
}

/// Proof of an authenticated Host identity extracted from a verified [`HostHello`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedHost {
    pub host_key_id: String,
    pub instance_id: String,
    pub host_sign_public_key: [u8; P256_PUBLIC_KEY_SEC1_LEN],
    pub host_kem_public_key: [u8; P256_PUBLIC_KEY_SEC1_LEN],
    pub timestamp_ms: u64,
}

/// Builds the exact domain-separated bytes signed by a Host in `HostHello`.
///
/// Format: `b"boki-relay-host-auth-v1\n"` concatenated with UTF-8
/// `"{hostKeyId}\n{instanceId}\n{timestampMs}"`.
pub fn host_hello_signing_bytes(
    host_key_id: &str,
    instance_id: &str,
    timestamp_ms: u64,
) -> Vec<u8> {
    let suffix = format!("{host_key_id}\n{instance_id}\n{timestamp_ms}");
    let mut out = Vec::with_capacity(RELAY_AUTH_DOMAIN.len() + suffix.len());
    out.extend_from_slice(RELAY_AUTH_DOMAIN);
    out.extend_from_slice(suffix.as_bytes());
    out
}

/// Signs a [`HostHello`] using the host's 32-byte P-256 signing scalar and 65-byte uncompressed
/// SEC1 KEM public key.
pub fn sign_host_hello(
    host_sign_private_key: &[u8; 32],
    host_kem_public_key_sec1: &[u8; P256_PUBLIC_KEY_SEC1_LEN],
    instance_id: &str,
    timestamp_ms: u64,
) -> Result<HostHello, AuthError> {
    validate_instance_id(instance_id).map_err(|_| AuthError::InvalidInstanceId)?;
    let signing_key =
        SigningKey::from_slice(host_sign_private_key).map_err(|_| AuthError::InvalidPrivateKey)?;
    let sign_pk = signing_key.verifying_key().to_sec1_point(false);
    let sign_65: [u8; P256_PUBLIC_KEY_SEC1_LEN] = sign_pk
        .as_bytes()
        .try_into()
        .map_err(|_| AuthError::InvalidPublicKey)?;
    let kem_65 = parse_uncompressed_p256_point(host_kem_public_key_sec1)?;
    if sign_65 == kem_65 {
        return Err(AuthError::IdenticalHostKeys);
    }

    let host_key_id = compute_host_key_id(&sign_65, &kem_65);
    let message = host_hello_signing_bytes(&host_key_id, instance_id, timestamp_ms);
    let signature: Signature = signing_key.sign(&message);
    let sig_bytes: [u8; P256_SIGNATURE_LEN] = signature.to_bytes().into();

    Ok(HostHello {
        version: RELAY_PROTOCOL_VERSION,
        host_key_id,
        host_sign_public_key: encode_base64url(&sign_65),
        host_kem_public_key: encode_base64url(&kem_65),
        instance_id: instance_id.to_owned(),
        timestamp_ms,
        signature: encode_base64url(&sig_bytes),
    })
}

/// Strictly verifies a [`HostHello`] against the URL room `<host_key_id>` and current relay clock.
pub fn verify_host_hello(
    hello: &HostHello,
    url_host_key_id: &str,
    now_ms: u64,
) -> Result<VerifiedHost, AuthError> {
    if hello.version != RELAY_PROTOCOL_VERSION {
        return Err(AuthError::UnsupportedVersion);
    }
    validate_host_key_id(url_host_key_id).map_err(|_| AuthError::InvalidHostKeyId)?;
    validate_host_key_id(&hello.host_key_id).map_err(|_| AuthError::InvalidHostKeyId)?;
    if hello.host_key_id != url_host_key_id {
        return Err(AuthError::HostKeyIdMismatch);
    }
    validate_instance_id(&hello.instance_id).map_err(|_| AuthError::InvalidInstanceId)?;

    let skew_ms = (i128::from(now_ms) - i128::from(hello.timestamp_ms)).unsigned_abs();
    if skew_ms > u128::from(HOST_HELLO_MAX_CLOCK_SKEW_MS) {
        return Err(AuthError::ClockSkewExceeded);
    }

    let sign_raw =
        decode_base64url(&hello.host_sign_public_key).map_err(|_| AuthError::InvalidPublicKey)?;
    let kem_raw =
        decode_base64url(&hello.host_kem_public_key).map_err(|_| AuthError::InvalidPublicKey)?;
    let sign_65 = parse_uncompressed_p256_point(&sign_raw)?;
    let kem_65 = parse_uncompressed_p256_point(&kem_raw)?;
    if sign_65 == kem_65 {
        return Err(AuthError::IdenticalHostKeys);
    }

    let expected_id = compute_host_key_id(&sign_65, &kem_65);
    if expected_id != url_host_key_id {
        return Err(AuthError::HostKeyIdMismatch);
    }

    let sig_raw =
        decode_base64url(&hello.signature).map_err(|_| AuthError::InvalidSignatureEncoding)?;
    if sig_raw.len() != P256_SIGNATURE_LEN {
        return Err(AuthError::InvalidSignatureEncoding);
    }
    let signature =
        Signature::from_slice(&sig_raw).map_err(|_| AuthError::InvalidSignatureEncoding)?;
    let verifying_key =
        VerifyingKey::from_sec1_bytes(&sign_65).map_err(|_| AuthError::InvalidPublicKey)?;
    let message =
        host_hello_signing_bytes(&hello.host_key_id, &hello.instance_id, hello.timestamp_ms);
    verifying_key
        .verify(&message, &signature)
        .map_err(|_| AuthError::SignatureVerificationFailed)?;

    Ok(VerifiedHost {
        host_key_id: expected_id,
        instance_id: hello.instance_id.clone(),
        host_sign_public_key: sign_65,
        host_kem_public_key: kem_65,
        timestamp_ms: hello.timestamp_ms,
    })
}

fn parse_uncompressed_p256_point(
    bytes: &[u8],
) -> Result<[u8; P256_PUBLIC_KEY_SEC1_LEN], AuthError> {
    if bytes.len() != P256_PUBLIC_KEY_SEC1_LEN || bytes[0] != 0x04 {
        return Err(AuthError::InvalidPublicKey);
    }
    PublicKey::from_sec1_bytes(bytes).map_err(|_| AuthError::InvalidPublicKey)?;
    bytes.try_into().map_err(|_| AuthError::InvalidPublicKey)
}
