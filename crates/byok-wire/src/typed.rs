//! `serde` for the scalar types of `v10`, which read `Json` only, and for a public JWK.

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::v10::Positive;
use crate::v10::common::{ContentHash, NonEmpty, UtcMilliseconds};
use crate::v10::sealed::SealedKeyId;

pub(crate) trait Text: Sized {
    fn read(text: String) -> Option<Self>;
    fn as_text(&self) -> &str;
}

macro_rules! text {
    ($($name:ident)+) => {$(
        impl Text for $name {
            fn read(text: String) -> Option<Self> {
                Self::new(text).ok()
            }

            fn as_text(&self) -> &str {
                self.as_str()
            }
        }
    )+};
}

text!(ContentHash NonEmpty SealedKeyId UtcMilliseconds);

pub(crate) mod text {
    use super::{Deserialize, Deserializer, Serializer, Text};
    use serde::de::Error as _;

    pub fn serialize<T: Text, S: Serializer>(value: &T, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(value.as_text())
    }

    pub fn deserialize<'de, T: Text, D: Deserializer<'de>>(deserializer: D) -> Result<T, D::Error> {
        T::read(String::deserialize(deserializer)?)
            .ok_or_else(|| D::Error::custom("the text breaks a rule of its field"))
    }
}

/// `null` or a text. The member must be there: only `null` says that there is none.
pub(crate) mod nullable_text {
    use super::{Deserialize, Deserializer, Text};
    use serde::de::Error as _;

    pub fn deserialize<'de, T: Text, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<T>, D::Error> {
        Option::<String>::deserialize(deserializer)?
            .map(|text| {
                T::read(text).ok_or_else(|| D::Error::custom("the text breaks a rule of its field"))
            })
            .transpose()
    }
}

/// A member that may be absent but not `null` and not empty.
pub(crate) mod optional_text {
    use super::{Deserializer, Serializer, Text, text};

    pub fn serialize<T: Text, S: Serializer>(
        value: &Option<T>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(value) => text::serialize(value, serializer),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, T: Text, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<T>, D::Error> {
        text::deserialize(deserializer).map(Some)
    }
}

pub(crate) mod positive {
    use super::{Deserializer, Positive, Serializer};
    use crate::scalar::unsigned;
    use serde::de::Error as _;

    pub fn serialize<S: Serializer>(value: &Positive, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_i64(value.get())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Positive, D::Error> {
        i64::try_from(unsigned(deserializer)?)
            .ok()
            .and_then(|value| Positive::new(value).ok())
            .ok_or_else(|| D::Error::custom("expected a positive safe integer"))
    }
}

/// The next integer, or `None` after the last safe one.
pub(crate) fn next(value: Positive) -> Option<Positive> {
    Positive::new(value.get() + 1).ok()
}

/// The literal version `N`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Version<const N: u64>;

impl<const N: u64> Serialize for Version<N> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(N)
    }
}

impl<'de, const N: u64> Deserialize<'de> for Version<N> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if crate::scalar::unsigned(deserializer)? == N {
            Ok(Self)
        } else {
            Err(D::Error::custom("unsupported version"))
        }
    }
}

/// A P-256 public key as `{ kty, crv, x, y }` and nothing else, so a private JWK never passes for
/// a public one. The point must be on the curve.
pub(crate) mod public_jwk {
    use super::{Deserialize, Deserializer, Serialize, Serializer};
    use crate::base64url::Base64;
    use crate::hpke::P256PublicKey;
    use crate::object;
    use serde::de::Error as _;

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Jwk {
        crv: String,
        kty: String,
        x: Base64<32>,
        y: Base64<32>,
    }

    pub fn coordinates(key: &P256PublicKey) -> (Base64<32>, Base64<32>) {
        let bytes = key.to_bytes();
        let (mut x, mut y) = ([0; 32], [0; 32]);
        x.copy_from_slice(&bytes[1..33]);
        y.copy_from_slice(&bytes[33..]);
        (Base64(x), Base64(y))
    }

    pub fn serialize<S: Serializer>(key: &P256PublicKey, serializer: S) -> Result<S::Ok, S::Error> {
        let (x, y) = coordinates(key);
        Jwk {
            crv: "P-256".to_owned(),
            kty: "EC".to_owned(),
            x,
            y,
        }
        .serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<P256PublicKey, D::Error> {
        let jwk: Jwk = object::object(deserializer)?;
        if jwk.kty != "EC" || jwk.crv != "P-256" {
            return Err(D::Error::custom("not a P-256 key"));
        }
        P256PublicKey::from_bytes(&[&[0x04], jwk.x.0.as_slice(), &jwk.y.0].concat())
            .map_err(D::Error::custom)
    }
}
