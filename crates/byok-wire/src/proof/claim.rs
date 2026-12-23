//! Validated claim sets and the rules they share.

use std::fmt::Debug;
use std::ops::Deref;

use serde::Serialize;
use serde::de::DeserializeOwned;

use super::envelope::DecodeError;
use super::{assertion, device_proof};
use crate::canonical::{CanonicalError, canonical_json};
use crate::object;

/// The claim that broke a rule, by its wire name.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("claim `{0}` is invalid")]
pub struct ClaimError(pub &'static str);

mod sealed {
    pub trait Sealed {}
}

// Sealed: another implementation could name any domain prefix and sign under the device key.
impl sealed::Sealed for device_proof::DeviceProofClaims {}
impl sealed::Sealed for assertion::DeviceAssertionClaims {}
impl sealed::Sealed for assertion::TaskAssertionClaims {}

/// One of the three claim sets a device signs.
pub trait Claims: sealed::Sealed + Serialize + DeserializeOwned + Debug + Eq {
    const SCHEMA: &'static str;
    const DOMAIN_PREFIX: &'static str;
    /// The exact length the schema demands of the signature, when it demands one.
    const SIGNATURE_CHARS: Option<usize>;

    fn check(&self) -> Result<(), ClaimError>;
}

/// A claim set that passed every rule. It is read-only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Valid<T>(T);

impl<T: Claims> Valid<T> {
    pub fn new(claims: T) -> Result<Self, ClaimError> {
        claims.check()?;
        Ok(Self(claims))
    }

    pub fn from_json(text: &str) -> Result<Self, DecodeError> {
        Ok(Self::new(object::from_str(text)?)?)
    }

    pub fn canonical_json(&self) -> Result<String, CanonicalError> {
        canonical_json(&serde_json::to_value(&self.0)?)
    }

    /// The exact bytes under the signature.
    pub fn signing_input(&self) -> Result<Vec<u8>, CanonicalError> {
        Ok([T::DOMAIN_PREFIX, &self.canonical_json()?]
            .concat()
            .into_bytes())
    }
}

impl<T> Deref for Valid<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

pub(super) fn require(valid: bool, claim: &'static str) -> Result<(), ClaimError> {
    if valid {
        Ok(())
    } else {
        Err(ClaimError(claim))
    }
}
