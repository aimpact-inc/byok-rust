//! The primitives under every signature, MAC, key derivation and AES-256-GCM of the crate.

use std::fmt;

use aes_gcm::Aes256Gcm;
use aes_gcm::aead::{Aead as _, KeyInit as _, Payload};
use hkdf::Hkdf;
use hmac::{Hmac, Mac as _};
use p256::ecdsa::signature::{Signer as _, Verifier as _};
use p256::ecdsa::{Signature, SigningKey, VerifyingKey};
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use crate::base64url::Base64;
use crate::hpke::{P256PrivateKey, P256PublicKey};

pub(crate) const TAG_BYTES: usize = 16;

/// Key material. It is wiped on drop and prints nothing.
#[derive(Clone)]
pub(crate) struct Secret<const N: usize>(Zeroizing<[u8; N]>);

impl<const N: usize> Secret<N> {
    pub fn new(bytes: [u8; N]) -> Self {
        Self(Zeroizing::new(bytes))
    }

    pub fn as_bytes(&self) -> &[u8; N] {
        &self.0
    }
}

impl<const N: usize> From<Zeroizing<[u8; N]>> for Secret<N> {
    fn from(bytes: Zeroizing<[u8; N]>) -> Self {
        Self(bytes)
    }
}

impl<const N: usize> fmt::Debug for Secret<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}

pub(crate) fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update(part);
    }
    hash.finalize().into()
}

/// `lp(x)` of the specification: a 32-bit big-endian length before the bytes.
pub(crate) fn length_prefix(bytes: &[u8]) -> [u8; 4] {
    u32::try_from(bytes.len())
        .expect("transcript fields are short")
        .to_be_bytes()
}

pub(crate) struct Kdf(Hkdf<Sha256>);

impl Kdf {
    pub fn new(salt: &[u8; 32], ikm: &[u8]) -> Self {
        Self(Hkdf::new(Some(salt), ikm))
    }

    pub fn derive<const N: usize>(&self, info: &[u8]) -> Secret<N> {
        let mut out = Zeroizing::new([0; N]);
        self.0
            .expand(info, out.as_mut_slice())
            .expect("every key is far shorter than the HKDF limit");
        Secret(out)
    }
}

fn hmac<const N: usize>(key: &Secret<N>, parts: &[&[u8]]) -> Hmac<Sha256> {
    let mut mac = <Hmac<Sha256> as hmac::KeyInit>::new_from_slice(key.as_bytes())
        .expect("HMAC takes a key of any length");
    for part in parts {
        mac.update(part);
    }
    mac
}

pub(crate) fn mac<const N: usize>(key: &Secret<N>, parts: &[&[u8]]) -> Base64<32> {
    Base64(hmac(key, parts).finalize().into_bytes().into())
}

/// Compares in constant time.
pub(crate) fn mac_matches<const N: usize>(
    key: &Secret<N>,
    parts: &[&[u8]],
    tag: &Base64<32>,
) -> bool {
    hmac(key, parts).verify_slice(&tag.0).is_ok()
}

pub(crate) fn sign(key: &P256PrivateKey, parts: &[&[u8]]) -> Base64<64> {
    let signature: Signature = SigningKey::from(key.as_p256()).sign(&parts.concat());
    Base64(signature.to_bytes().into())
}

pub(crate) fn signature_matches(
    key: &P256PublicKey,
    parts: &[&[u8]],
    signature: &Base64<64>,
) -> bool {
    Signature::from_slice(&signature.0).is_ok_and(|signature| {
        VerifyingKey::from(key.as_p256())
            .verify(&parts.concat(), &signature)
            .is_ok()
    })
}

pub(crate) struct Cipher(Aes256Gcm);

impl Cipher {
    pub fn new(key: &Secret<32>) -> Self {
        Self(Aes256Gcm::new(key.as_bytes().into()))
    }

    /// `None` for a plaintext over the limit of AES-GCM.
    pub fn seal(&self, nonce: &[u8; 12], aad: &[u8], plaintext: &[u8]) -> Option<Vec<u8>> {
        let payload = Payload {
            msg: plaintext,
            aad,
        };
        self.0.encrypt(nonce.into(), payload).ok()
    }

    /// Checks the tag before it decrypts, so a failure leaves no plaintext behind.
    pub fn open(
        &self,
        nonce: &[u8; 12],
        aad: &[u8],
        ciphertext: &[u8],
    ) -> Option<Zeroizing<Vec<u8>>> {
        let payload = Payload {
            msg: ciphertext,
            aad,
        };
        self.0
            .decrypt(nonce.into(), payload)
            .ok()
            .map(Zeroizing::new)
    }
}

impl fmt::Debug for Cipher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Cipher(..)")
    }
}
