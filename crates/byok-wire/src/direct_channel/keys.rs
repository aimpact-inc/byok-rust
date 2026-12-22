//! The long-lived keys of both sides and the identities derived from them.

use serde::{Deserialize, Deserializer, Serialize, de};

use super::Error;
use super::crypto::sha256;
use super::wire::{Base64, point};
use crate::hpke::{P256PrivateKey, P256PublicKey};
use crate::object;

macro_rules! identifier {
    ($(#[$doc:meta])* $name:ident, $bytes:literal) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub(super) $crate::direct_channel::wire::Base64<$bytes>);

        impl $name {
            pub fn as_bytes(&self) -> &[u8; $bytes] {
                &self.0.0
            }
        }

        /// Base64url without padding, the form in every message.
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(f)
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}({})", stringify!($name), self.0)
            }
        }
    };
}
pub(super) use identifier;

identifier!(
    /// The hash of both public keys of a host.
    HostKeyId,
    32
);
identifier!(
    /// The hash of the signing key of a phone.
    PhoneId,
    32
);

impl PhoneId {
    pub fn of(signing_key: &P256PublicKey) -> Self {
        Self(Base64(sha256(&[&signing_key.to_bytes()])))
    }
}

/// The public side of a host, as a phone pins it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(into = "PublishedIdentity")]
pub struct HostIdentity {
    id: HostKeyId,
    signing: P256PublicKey,
    kem: P256PublicKey,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PublishedIdentity {
    host_key_id: HostKeyId,
    #[serde(with = "point")]
    host_sign_public_key: P256PublicKey,
    #[serde(with = "point")]
    host_kem_public_key: P256PublicKey,
}

impl<'de> Deserialize<'de> for HostIdentity {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let published: PublishedIdentity = object::object(deserializer)?;
        published.try_into().map_err(de::Error::custom)
    }
}

impl From<HostIdentity> for PublishedIdentity {
    fn from(host: HostIdentity) -> Self {
        Self {
            host_key_id: host.id,
            host_sign_public_key: host.signing,
            host_kem_public_key: host.kem,
        }
    }
}

impl TryFrom<PublishedIdentity> for HostIdentity {
    type Error = Error;

    fn try_from(published: PublishedIdentity) -> Result<Self, Error> {
        let host = Self::new(
            published.host_sign_public_key,
            published.host_kem_public_key,
        )?;
        if host.id != published.host_key_id {
            return Err(Error::PairingInvalid);
        }
        Ok(host)
    }
}

impl HostIdentity {
    /// One key must not serve two purposes, so equal keys are refused.
    pub(super) fn new(signing: P256PublicKey, kem: P256PublicKey) -> Result<Self, Error> {
        if signing == kem {
            return Err(Error::InvalidInput);
        }
        let id = HostKeyId(Base64(sha256(&[
            b"byok-direct-host-key-id-v1\n",
            &signing.to_bytes(),
            &kem.to_bytes(),
        ])));
        Ok(Self { id, signing, kem })
    }

    pub fn id(&self) -> HostKeyId {
        self.id
    }

    pub fn signing_key(&self) -> &P256PublicKey {
        &self.signing
    }

    pub fn kem_key(&self) -> &P256PublicKey {
        &self.kem
    }

    pub(super) fn uses(&self, key: &P256PublicKey) -> bool {
        self.signing == *key || self.kem == *key
    }
}

#[derive(Debug)]
pub struct HostKeys {
    pub(super) signing: P256PrivateKey,
    pub(super) kem: P256PrivateKey,
    identity: HostIdentity,
}

impl HostKeys {
    pub fn new(signing: P256PrivateKey, kem: P256PrivateKey) -> Result<Self, Error> {
        let identity = HostIdentity::new(signing.public_key(), kem.public_key())?;
        Ok(Self {
            signing,
            kem,
            identity,
        })
    }

    pub fn identity(&self) -> &HostIdentity {
        &self.identity
    }
}

#[derive(Debug)]
pub struct PhoneKeys {
    pub(super) signing: P256PrivateKey,
    pub(super) public: P256PublicKey,
    id: PhoneId,
}

impl PhoneKeys {
    pub fn new(signing: P256PrivateKey) -> Self {
        let public = signing.public_key();
        let id = PhoneId::of(&public);
        Self {
            signing,
            public,
            id,
        }
    }

    pub fn id(&self) -> PhoneId {
        self.id
    }
}

/// Section 3 of the specification. The context is always computed from the pinned keys, so a
/// session cannot start under a trust decision that names other keys.
pub(super) fn trust_context(host: &HostIdentity, phone: &P256PublicKey) -> [u8; 32] {
    sha256(&[
        b"byok-direct-trust-qr-pinned-v1\n",
        host.id.as_bytes(),
        &host.signing.to_bytes(),
        &host.kem.to_bytes(),
        PhoneId::of(phone).as_bytes(),
        &phone.to_bytes(),
    ])
}
