//! The members of a tenant that can read sealed content: their keys, the signed chain that says
//! who they are, and how two of them come to trust each other.
//!
//! The authority is `packages/core/src/sealed-payload/member-*.ts` and `pairing-verification.ts`
//! of the TypeScript SDK. A member is a device or a client. Its identity is its signing key; its
//! KEM key opens scope keys and rotates. The Host stores the chain and cannot write to it.
//!
//! The crate reads no clock, randomness or store. What a peer sends goes in as JSON text and is
//! refused as a whole.

mod bundle;
mod chain;
mod fingerprint;
pub mod http;
mod keys;
mod pairing;

use std::fmt;

pub use bundle::MemberBundle;
pub use chain::{
    AnchorError, Anchored, ChainEntry, ChainError, ChainFailure, Change, Effect, MAX_CHAIN_ENTRIES,
    MAX_CHAIN_ENTRY_BYTES, MemberChain, ScopePolicy,
};
pub use fingerprint::approval_code;
pub use keys::{KemKey, MemberKeys};
pub use pairing::PairingVerification;

use crate::base64url::Base64;
use crate::crypto::sha256;
use crate::hpke::P256PublicKey;
use crate::typed::Text;

const ID_DOMAIN: &[u8] = b"byok-member-id-v1\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MemberError {
    #[error("not a member id")]
    Id,
    #[error("the member bundle is not valid")]
    Bundle,
    /// Says nothing more, because the record holds private keys.
    #[error("the key record is not valid")]
    Record,
    #[error("the KEM epoch is not the one of the pending rotation")]
    Rotation,
    #[error("an approval code needs two different members")]
    SameMember,
    #[error("the pairing input is not `<pairing code>.<verification secret>`")]
    PairingInput,
    #[error("the bundle does not fit this side of the pairing")]
    PairingSide,
}

/// The identity of a member: the hash of its signing key. A KEM rotation keeps it.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MemberId(String);

impl MemberId {
    /// 43 characters of base64url. An id that no key hashes to names nobody.
    pub fn new(text: impl Into<String>) -> Result<Self, MemberError> {
        let text = text.into();
        let valid = text.len() == 43 && crate::scalar::is_base64url(&text);
        valid.then_some(Self(text)).ok_or(MemberError::Id)
    }

    pub fn of(signing_key: &P256PublicKey) -> Self {
        Self(Base64(sha256(&[ID_DOMAIN, &signing_key.to_bytes()])).to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for MemberId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MemberId({})", self.0)
    }
}

impl Text for MemberId {
    fn read(text: String) -> Option<Self> {
        Self::new(text).ok()
    }

    fn as_text(&self) -> &str {
        self.as_str()
    }
}
