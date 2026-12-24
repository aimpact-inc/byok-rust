//! What a device signs: the request-bound device proof, the device assertion and the task
//! assertion, with the canonical JSON under each signature.
//!
//! The crate reads no clock, randomness or store. A verification takes the current time and the
//! verifier's own device row as arguments. Single use of a `jti` or `requestId` is the caller's.

mod assertion;
mod claim;
mod device_proof;
mod envelope;

pub use crate::canonical::{CanonicalError, canonical_json};
pub use assertion::{
    AgentRef, DEVICE_ASSERTION_MAX_TTL_MS, DeviceAssertionClaims, ExpectedBinding,
    TaskAssertionClaims, is_audience,
};
pub use claim::{ClaimError, Claims, Valid};
pub use device_proof::{
    DEVICE_PROOF_HEADER, DEVICE_PROOF_KEY, DeviceProofClaims, HeaderError,
    MAX_DEVICE_PROOF_HEADER_BYTES, ProofLimits, ProofRequest,
};
pub use envelope::{DecodeError, DeviceKeyRow, DeviceSigningKey, Envelope, VerifyError};
