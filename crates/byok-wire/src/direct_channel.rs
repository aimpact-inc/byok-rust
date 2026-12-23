//! The direct channel between a phone and a host, without a coordinator: pairing by QR code, the
//! session handshake and the padded, encrypted frames.
//!
//! The authority is `packages/core/src/direct-channel/SPEC.md` of the TypeScript SDK, protocol
//! version 1. The crate reads no clock, randomness or store: the caller passes the time and a
//! `CryptoRng`, and does the atomic writes between two calls. Messages go in and out as JSON text.
//!
//! There is no plaintext form of a frame. What does not open is an error (I10).

mod framing;
mod keys;
mod pairing;
mod session;
mod wire;

pub use framing::{DEFAULT_MAX_FRAMES_PER_KEY, MAX_PLAINTEXT_BYTES, MAX_WIRE_FRAME_BYTES};
pub use keys::{HostIdentity, HostKeyId, HostKeys, PhoneId, PhoneKeys};
pub use pairing::{
    MAX_CLOCK_SKEW_MS, PairedHost, PairingSecret, PendingPairing, QrPayload, Redemption, redeem,
};
pub use session::{
    ConfirmAnswer, FenceResult, HelloAnswer, HostSession, MAX_CHALLENGE_AGE_MS, PhoneSession,
    PhoneStatus, ServerAnswer, SessionId,
};

use crate::padding::FrameError;

const VERSION: u8 = 1;
const SUITE: &str = "byok-direct-v1.p256.hkdf-sha256.aes-256-gcm";
const TRUST_MODE: &str = "qr-pinned";

/// A peer learns no more than the variant. An unknown phone and a revoked phone without a valid
/// signature give the same `HandshakeRejected`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("an argument is outside the protocol limits")]
    InvalidInput,
    #[error("the trust mode is not `qr-pinned`")]
    UnsupportedTrustMode,
    #[error("the pairing data is invalid")]
    PairingInvalid,
    #[error("the pairing code has expired")]
    PairingExpired,
    #[error("the handshake was rejected")]
    HandshakeRejected,
    #[error("the session is not in the state for this step")]
    NotActive,
    #[error("the frame was already received")]
    Replayed,
    #[error("the frame is ahead of its turn")]
    OutOfOrder,
    #[error("the frames of this key are used up, a new handshake is needed")]
    FrameLimitReached,
    #[error("the content is larger than the protocol allows")]
    TooLarge,
    #[error("the frame does not open")]
    DecryptFailed,
}

impl From<FrameError> for Error {
    fn from(error: FrameError) -> Self {
        match error {
            FrameError::TooLarge => Self::TooLarge,
            FrameError::Malformed => Self::DecryptFailed,
        }
    }
}
