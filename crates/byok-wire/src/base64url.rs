//! Bytes and keys as base64url without padding, the form in every message.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use zeroize::Zeroizing;

use crate::hpke::P256PublicKey;

pub(crate) fn encode(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

/// The number of bytes of a canonical text, whose unused tail bits are zero.
pub(crate) fn decoded_length(text: &str) -> Option<usize> {
    URL_SAFE_NO_PAD.decode(text).ok().map(|bytes| bytes.len())
}

/// Decodes a private key without a copy that stays behind.
pub(crate) fn decode_secret<const N: usize>(text: &str) -> Option<Zeroizing<[u8; N]>> {
    let mut bytes = Zeroizing::new([0; N]);
    let length = URL_SAFE_NO_PAD
        .decode_slice(text, bytes.as_mut_slice())
        .ok()?;
    (length == N).then_some(bytes)
}

/// Bytes as base64url without padding. The decoder takes the canonical form only.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Base64<const N: usize>(pub [u8; N]);

impl<const N: usize> Base64<N> {
    pub fn decode(text: &str) -> Option<Self> {
        let mut bytes = [0; N];
        let length = URL_SAFE_NO_PAD.decode_slice(text, &mut bytes).ok()?;
        (length == N).then_some(Self(bytes))
    }
}

impl<const N: usize> fmt::Display for Base64<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&URL_SAFE_NO_PAD.encode(self.0))
    }
}

impl<const N: usize> fmt::Debug for Base64<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl<const N: usize> Serialize for Base64<N> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de, const N: usize> Deserialize<'de> for Base64<N> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::decode(&String::deserialize(deserializer)?)
            .ok_or_else(|| de::Error::custom("not canonical base64url of the right length"))
    }
}

/// The same form for bytes of any length.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Bytes(pub Vec<u8>);

impl Bytes {
    pub fn decode(text: &str) -> Option<Self> {
        URL_SAFE_NO_PAD.decode(text).ok().map(Self)
    }
}

impl Serialize for Bytes {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&URL_SAFE_NO_PAD.encode(&self.0))
    }
}

impl<'de> Deserialize<'de> for Bytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::decode(&String::deserialize(deserializer)?)
            .ok_or_else(|| de::Error::custom("not canonical base64url"))
    }
}

pub(crate) mod point {
    use super::{Base64, Deserialize, Deserializer, P256PublicKey, Serialize, Serializer, de};

    pub fn serialize<S: Serializer>(key: &P256PublicKey, serializer: S) -> Result<S::Ok, S::Error> {
        Base64(key.to_bytes()).serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<P256PublicKey, D::Error> {
        let bytes = Base64::<65>::deserialize(deserializer)?;
        P256PublicKey::from_bytes(&bytes.0).map_err(de::Error::custom)
    }
}

/// An optional key that may be absent but not `null`.
pub(crate) mod optional_point {
    use super::{Deserializer, P256PublicKey, Serializer, point};

    pub fn serialize<S: Serializer>(
        key: &Option<P256PublicKey>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match key {
            Some(key) => point::serialize(key, serializer),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<P256PublicKey>, D::Error> {
        point::deserialize(deserializer).map(Some)
    }
}
