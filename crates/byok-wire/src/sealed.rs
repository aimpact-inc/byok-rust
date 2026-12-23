//! Sealed content: the parts of a task that the Host relays and cannot read, and the keys under
//! them.
//!
//! The authority is `packages/core/src/sealed-payload/` of the TypeScript SDK, version 1. The
//! members that hold the keys are in [`crate::member`], and the outer fields of a sealed member
//! in [`crate::v9::sealed`]. The crate reads no clock, randomness or store.
//!
//! There is no plain form: what does not open is an error without content (I10).

mod binding;
mod blob;
mod content;
mod scope_key;

pub(crate) use binding::is_category_list;
pub use binding::{Binding, IdentityValue, SealedDirection, Target};
pub use blob::{BlobSeal, SealedBlob};
pub use content::{OpenError, Opened, Opener, PendingUpload, SealError, SealedContent, Sealer};
pub use scope_key::{KemRecipient, PackageError, ScopeEpoch, ScopeKey, ScopeKeyPackage};
