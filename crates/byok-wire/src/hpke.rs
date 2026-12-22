//! HPKE (RFC 9180) base mode with the one suite of the TypeScript SDK:
//! DHKEM(P-256, HKDF-SHA256), HKDF-SHA256, AES-128-GCM.
//!
//! Only one-shot `seal` and `open` exist. A reusable context would let two messages share a key,
//! so the API has none, and no way to choose a nonce or an ephemeral key.

use std::fmt;

use ::hpke::aead::AesGcm128;
use ::hpke::kdf::HkdfSha256;
use ::hpke::kem::DhP256HkdfSha256;
use ::hpke::{Deserializable, Kem, OpModeR, OpModeS, Serializable};
use p256::ecdh::SharedSecret;
use p256::elliptic_curve::Generate;
use p256::elliptic_curve::rand_core::CryptoRng;
use p256::elliptic_curve::sec1::ToSec1Point;
use zeroize::Zeroizing;

/// An uncompressed SEC1 point: `0x04 || x || y`.
pub const PUBLIC_KEY_BYTES: usize = 65;
const TAG_BYTES: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum HpkeError {
    #[error("not an uncompressed P-256 public key")]
    PublicKey,
    #[error("not a P-256 private key")]
    PrivateKey,
    #[error("the plaintext cannot be sealed")]
    Seal,
    #[error("the ciphertext is shorter than its tag")]
    Truncated,
    /// The cause is not told: key, info, associated data and ciphertext fail alike.
    #[error("the ciphertext does not open")]
    Open,
}

/// A point that is on P-256 and is not the identity.
#[derive(Clone, PartialEq, Eq)]
pub struct P256PublicKey(p256::PublicKey);

impl P256PublicKey {
    /// Accepts the uncompressed form only, so one key has one encoding in every transcript.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, HpkeError> {
        if bytes.len() != PUBLIC_KEY_BYTES || bytes[0] != 0x04 {
            return Err(HpkeError::PublicKey);
        }
        p256::PublicKey::from_sec1_bytes(bytes)
            .map(Self)
            .map_err(|_| HpkeError::PublicKey)
    }

    pub fn to_bytes(&self) -> [u8; PUBLIC_KEY_BYTES] {
        let mut bytes = [0; PUBLIC_KEY_BYTES];
        bytes.copy_from_slice(self.0.to_sec1_point(false).as_bytes());
        bytes
    }

    pub(crate) fn as_p256(&self) -> &p256::PublicKey {
        &self.0
    }
}

impl fmt::Debug for P256PublicKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("P256PublicKey(")?;
        for byte in self.to_bytes() {
            write!(f, "{byte:02x}")?;
        }
        f.write_str(")")
    }
}

/// A P-256 scalar. It is wiped on drop, prints nothing and has no `Serialize`.
#[derive(Clone)]
pub struct P256PrivateKey(p256::SecretKey);

impl P256PrivateKey {
    pub fn generate(rng: &mut impl CryptoRng) -> Self {
        Self(p256::SecretKey::generate_from_rng(rng))
    }

    /// The big-endian scalar, which is `d` of a JWK.
    pub fn from_bytes(bytes: &[u8; 32]) -> Result<Self, HpkeError> {
        p256::SecretKey::from_slice(bytes)
            .map(Self)
            .map_err(|_| HpkeError::PrivateKey)
    }

    /// For the key store that keeps this key.
    pub fn to_bytes(&self) -> Zeroizing<[u8; 32]> {
        let bytes = Zeroizing::new(self.0.to_bytes());
        let mut out = Zeroizing::new([0; 32]);
        out.copy_from_slice(&bytes);
        out
    }

    pub fn public_key(&self) -> P256PublicKey {
        P256PublicKey(self.0.public_key())
    }

    pub(crate) fn diffie_hellman(&self, peer: &P256PublicKey) -> SharedSecret {
        self.0.diffie_hellman(&peer.0)
    }

    pub(crate) fn as_p256(&self) -> &p256::SecretKey {
        &self.0
    }
}

impl fmt::Debug for P256PrivateKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("P256PrivateKey(..)")
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sealed {
    /// The encapsulated key.
    pub enc: [u8; PUBLIC_KEY_BYTES],
    /// The ciphertext with its 16-byte tag at the end.
    pub ciphertext: Vec<u8>,
}

/// `SealBase` with a fresh ephemeral key from `rng`.
pub fn seal(
    recipient: &P256PublicKey,
    info: &[u8],
    aad: &[u8],
    plaintext: &[u8],
    rng: &mut impl CryptoRng,
) -> Result<Sealed, HpkeError> {
    let recipient = <DhP256HkdfSha256 as Kem>::PublicKey::from_bytes(&recipient.to_bytes())
        .map_err(|_| HpkeError::PublicKey)?;
    let (encapsulated, ciphertext) = ::hpke::single_shot_seal_with_rng::<
        AesGcm128,
        HkdfSha256,
        DhP256HkdfSha256,
    >(&OpModeS::Base, &recipient, info, plaintext, aad, rng)
    .map_err(|_| HpkeError::Seal)?;
    let mut enc = [0; PUBLIC_KEY_BYTES];
    enc.copy_from_slice(&encapsulated.to_bytes());
    Ok(Sealed { enc, ciphertext })
}

/// `OpenBase`. No plaintext leaves this function unless the tag is valid.
pub fn open(
    recipient: &P256PrivateKey,
    enc: &[u8],
    info: &[u8],
    aad: &[u8],
    ciphertext: &[u8],
) -> Result<Zeroizing<Vec<u8>>, HpkeError> {
    let enc = P256PublicKey::from_bytes(enc)?;
    if ciphertext.len() < TAG_BYTES {
        return Err(HpkeError::Truncated);
    }
    let encapsulated = <DhP256HkdfSha256 as Kem>::EncappedKey::from_bytes(&enc.to_bytes())
        .map_err(|_| HpkeError::PublicKey)?;
    let recipient =
        <DhP256HkdfSha256 as Kem>::PrivateKey::from_bytes(recipient.to_bytes().as_slice())
            .map_err(|_| HpkeError::PrivateKey)?;
    ::hpke::single_shot_open::<AesGcm128, HkdfSha256, DhP256HkdfSha256>(
        &OpModeR::Base,
        &recipient,
        &encapsulated,
        info,
        ciphertext,
        aad,
    )
    .map(Zeroizing::new)
    .map_err(|_| HpkeError::Open)
}
