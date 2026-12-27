//! The host's side: who may come in, over which way, and until when.

mod bridge;
mod direct;
mod fence;
mod listener;
mod phones;
mod private_file;
mod rate_limit;
mod relay;
mod request;
mod service;
mod session;

pub use bridge::{Access, AdmittedCall, ForPhone, PhoneBridge};
pub use direct::LanDirectConfig;
pub use fence::{
    FenceError, PhoneCommitCoordinator, PhoneRevokedError, RevocationRecord, RevocationStore,
    SessionRegistration, SessionRevokeHook, revocations_path,
};
pub use phones::{
    FilePhoneStore, InMemoryPhoneStore, PairedPhoneRecord, PairedPhoneStore, PhoneStoreError,
    phones_path,
};
pub use rate_limit::{MobileAdmissionLimiterOptions, TokenBucketConfig};
pub use relay::{RelayConfig, RelayConnectionState, RelayError};
pub use service::{
    ActivePairingView, ListenerConfig, ListenerError, MobileRemoteService, MobileRemoteView,
    RemoteEventSender,
};

use byok_wire::hpke::P256PublicKey;

/// The directory of the files that a backup of `<root>/host/` must not restore.
const REMOTE_DIR: &str = "remote";
/// The TypeScript SDK reads the same files, and its numbers are exact up to here.
const MAX_SAFE_JS_INTEGER: u64 = 9_007_199_254_740_991;

fn encode_public_key(key: &P256PublicKey) -> String {
    base16ct::lower::encode_string(&key.to_bytes())
}

fn decode_public_key(hex: &str) -> Option<P256PublicKey> {
    let mut bytes = [0; 65];
    let decoded = base16ct::lower::decode(hex, &mut bytes).ok()?;
    (decoded.len() == 65)
        .then(|| P256PublicKey::from_bytes(&bytes).ok())
        .flatten()
}
