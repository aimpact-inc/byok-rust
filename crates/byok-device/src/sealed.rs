//! Tasks whose content the Host relays and cannot read. Nothing else in the crate opens or seals.
//!
//! A sealed content carries the signature of the member that wrote it. The [`Keyring`] finds this
//! member on the chain that this device verified and checks the signature with its key. Until then
//! nothing in the content or its header has an effect. Every check has a [`Why`], and the Host learns
//! only its [`OpenFault`](byok_kernel::device::OpenFault).
//!
//! In the other direction [`Keyring::protect`] is the one way out for a message of a sealed task. It
//! seals the content and signs it as this device, or gives an error, and there is no way through it
//! for a text.
//!
//! # What is where
//!
//! | What | Where |
//! | --- | --- |
//! | The signing key and the KEM keys of the member | One entry of the key store |
//! | The secret of a pairing that waits for its client, and when it began | Another entry. It is worth nothing after ten minutes. |
//! | The first bundle, the key of the approver, the `add` of this device and the newest verified head | One record of the [`MemberStore`](byok_store::MemberStore) |
//! | The chain and the scope keys | Memory. The Host has the chain and the wrapped keys |
//! | How new the content is that each scope key opened | Memory. Opening the stored offer again tells it |
//!
//! # A crash between two writes
//!
//! - A new enrollment deletes both entries before it is written. A device that dies between the two is
//!   no member, and finishes the pairing at the next start.
//! - The secret of the pairing is written after the enrollment of the identity. A device that dies
//!   between the two is paired and no member, and only a new pairing helps.
//! - It is deleted after the record is written. A device that dies between the two is a member, and
//!   the next start deletes it. Until then every start goes on with the same pairing.
//! - The keys are written before the Host gets the bundle. A device that dies then has keys and no
//!   record: it is no member, and [`Custody::enroll`] gives the same bundle again.
//! - The record is written when the approval is verified. Until then a record names the member of an
//!   earlier installation, whose keys are gone, so nobody uses it.
//! - A new head is written before anything is opened with it. A device that dies before the write has
//!   the older head and verifies the later entries again. Dead after it, it takes no shorter chain.
//! - A key store that lost the entry leaves a record without keys. Only a new pairing helps.

mod custody;
mod http;
mod keyring;
mod membership;
mod task;

pub use byok_wire::member::PairingVerification;
pub use custody::{Custody, Member, MemberError};
pub use keyring::{Keyring, MemberHost, NoData, Refusal, Why};
pub use membership::Membership;
pub(crate) use membership::State;
pub use task::SealedTask;

use getrandom::SysRng;
use getrandom::rand_core::{CryptoRng, UnwrapErr};

/// The random numbers of the system. It panics when the system has none: a key or a nonce that is
/// not random must not exist.
fn random() -> impl CryptoRng {
    UnwrapErr(SysRng)
}
