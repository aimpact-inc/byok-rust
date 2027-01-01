//! The private keys of this member and the text its credential store keeps.

use std::fmt;

use p256::elliptic_curve::rand_core::CryptoRng;
use serde::de::Visitor;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use zeroize::Zeroizing;

use super::{MemberBundle, MemberError, MemberId};
use crate::base64url::{Base64, decode_secret, encode};
use crate::hpke::{P256PrivateKey, P256PublicKey};
use crate::object;
use crate::typed::{Version, next, optional_text, positive, public_jwk, text};
use crate::v10::Positive;
use crate::v10::common::NonEmpty;

/// Room for a record with three keys and ordinary ids, so its text is written without a copy.
const RECORD_CAPACITY: usize = 4096;

/// The keys of one member. They are wiped on drop and print nothing. The only way out is
/// [`MemberKeys::to_record`], for the credential store of this member.
#[derive(Debug)]
pub struct MemberKeys {
    id: MemberId,
    tenant_id: NonEmpty,
    device_id: Option<NonEmpty>,
    signing: P256PrivateKey,
    kem: KemKey,
    next_kem: Option<KemKey>,
}

/// A key that opens scope keys, with its epoch. The first epoch is 1.
#[derive(Debug)]
pub struct KemKey {
    epoch: Positive,
    key: P256PrivateKey,
}

impl KemKey {
    pub fn epoch(&self) -> Positive {
        self.epoch
    }

    pub fn public_key(&self) -> P256PublicKey {
        self.key.public_key()
    }

    pub(crate) fn key(&self) -> &P256PrivateKey {
        &self.key
    }
}

impl MemberKeys {
    /// A new member. A device names its device id, a client names none.
    pub fn generate(
        tenant_id: NonEmpty,
        device_id: Option<NonEmpty>,
        rng: &mut impl CryptoRng,
    ) -> Self {
        let signing = P256PrivateKey::generate(rng);
        Self {
            id: MemberId::of(&signing.public_key()),
            tenant_id,
            device_id,
            signing,
            kem: KemKey {
                epoch: Positive::new(1).expect("1 is positive"),
                key: P256PrivateKey::generate(rng),
            },
            next_kem: None,
        }
    }

    /// Reads the one canonical text of a record, so what is stored is exactly what was written.
    pub fn from_record(text: &str) -> Result<Self, MemberError> {
        let record: Record = object::from_str(text).map_err(|_| MemberError::Record)?;
        let next_kem = record.next_kem.map(|next| KemKey {
            epoch: next.epoch,
            key: next.jwk.0,
        });
        let keys = Self {
            id: MemberId::of(&record.signing_jwk.0.public_key()),
            tenant_id: record.tenant_id,
            device_id: record.device_id,
            signing: record.signing_jwk.0,
            kem: KemKey {
                epoch: record.kem_epoch,
                key: record.kem_jwk.0,
            },
            next_kem,
        };
        let signing = keys.signing.public_key();
        let valid = keys.kem.key.public_key() != signing
            && keys.next_kem.as_ref().is_none_or(|pending| {
                next(keys.kem.epoch) == Some(pending.epoch) && pending.key.public_key() != signing
            })
            && *keys.to_record() == text;
        valid.then_some(keys).ok_or(MemberError::Record)
    }

    /// The text holds the private keys. Only the credential store of this member may keep it.
    pub fn to_record(&self) -> Zeroizing<String> {
        let record = Record {
            device_id: self.device_id.clone(),
            kem_epoch: self.kem.epoch,
            kem_jwk: PrivateJwk(self.kem.key.clone()),
            next_kem: self.next_kem.as_ref().map(|next| NextKem {
                epoch: next.epoch,
                jwk: PrivateJwk(next.key.clone()),
            }),
            signing_jwk: PrivateJwk(self.signing.clone()),
            tenant_id: self.tenant_id.clone(),
            v: Version,
        };
        let mut out = Zeroizing::new(Vec::with_capacity(RECORD_CAPACITY));
        serde_json::to_writer(&mut *out, &record).expect("every field has a JSON form");
        let bytes = std::mem::take(&mut *out);
        Zeroizing::new(String::from_utf8(bytes).expect("JSON text is UTF-8"))
    }

    pub fn id(&self) -> &MemberId {
        &self.id
    }

    pub fn tenant_id(&self) -> &NonEmpty {
        &self.tenant_id
    }

    pub(crate) fn signing_key(&self) -> &P256PrivateKey {
        &self.signing
    }

    /// The bundle with the current KEM key.
    pub fn bundle(&self) -> MemberBundle {
        MemberBundle::create(
            &self.signing,
            &self.kem.key.public_key(),
            self.kem.epoch,
            self.device_id.clone(),
        )
    }

    pub fn kem(&self) -> &KemKey {
        &self.kem
    }

    /// The key of a rotation that began and did not finish.
    pub fn next_kem(&self) -> Option<&KemKey> {
        self.next_kem.as_ref()
    }

    /// Adds the next KEM key beside the current one. The member stores the record, puts the
    /// `rotate` entry on the chain and wraps its scope keys to the new key before it finishes. A
    /// rotation that began keeps its key, so a restart resumes it.
    pub fn begin_kem_rotation(&mut self, rng: &mut impl CryptoRng) -> Result<(), MemberError> {
        if self.next_kem.is_none() {
            self.next_kem = Some(KemKey {
                epoch: next(self.kem.epoch).ok_or(MemberError::Rotation)?,
                key: P256PrivateKey::generate(rng),
            });
        }
        Ok(())
    }

    /// Drops the old key. A repeat for the epoch that is current changes nothing.
    pub fn finish_kem_rotation(&mut self, epoch: Positive) -> Result<(), MemberError> {
        match self.next_kem.take() {
            Some(pending) if pending.epoch == epoch => self.kem = pending,
            None if self.kem.epoch == epoch => {}
            pending => {
                self.next_kem = pending;
                return Err(MemberError::Rotation);
            }
        }
        Ok(())
    }
}

/// The members are in canonical order, so the plain text of this struct is canonical JSON.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Record {
    #[serde(
        default,
        with = "optional_text",
        skip_serializing_if = "Option::is_none"
    )]
    device_id: Option<NonEmpty>,
    #[serde(with = "positive")]
    kem_epoch: Positive,
    kem_jwk: PrivateJwk,
    #[serde(
        default,
        deserialize_with = "next_kem",
        skip_serializing_if = "Option::is_none"
    )]
    next_kem: Option<NextKem>,
    signing_jwk: PrivateJwk,
    #[serde(with = "text")]
    tenant_id: NonEmpty,
    v: Version<1>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NextKem {
    #[serde(with = "positive")]
    epoch: Positive,
    jwk: PrivateJwk,
}

fn next_kem<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<NextKem>, D::Error> {
    object::object(deserializer).map(Some)
}

struct PrivateJwk(P256PrivateKey);

/// In canonical order, like [`Record`].
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Jwk {
    crv: String,
    d: Scalar,
    kty: String,
    x: Base64<32>,
    y: Base64<32>,
}

impl Serialize for PrivateJwk {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let (x, y) = public_jwk::coordinates(&self.0.public_key());
        Jwk {
            crv: "P-256".to_owned(),
            d: Scalar(self.0.to_bytes()),
            kty: "EC".to_owned(),
            x,
            y,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for PrivateJwk {
    /// The text of the whole record is compared after reading, which covers `kty`, `crv` and the
    /// public point: they are written from the scalar.
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let jwk: Jwk = object::object(deserializer)?;
        P256PrivateKey::from_bytes(&jwk.d.0)
            .map(Self)
            .map_err(de::Error::custom)
    }
}

/// The scalar as base64url. It is read in place, because a `String` would leave a copy behind.
struct Scalar(Zeroizing<[u8; 32]>);

impl Serialize for Scalar {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&Zeroizing::new(encode(self.0.as_slice())))
    }
}

impl<'de> Deserialize<'de> for Scalar {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Text;

        impl Visitor<'_> for Text {
            type Value = Scalar;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a private scalar")
            }

            fn visit_str<E: de::Error>(self, text: &str) -> Result<Scalar, E> {
                decode_secret(text)
                    .map(Scalar)
                    .ok_or_else(|| E::custom("not a private scalar"))
            }
        }

        deserializer.deserialize_str(Text)
    }
}
