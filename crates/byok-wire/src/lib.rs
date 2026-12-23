//! The codec for messages between a coordinator and an installation.
//!
//! `proof` holds what a device signs. The module name `v9` carries the major version. One build
//! speaks exactly one major: when v10 arrives, the v9 module is deleted in the same change.

mod base64url;
mod canonical;
mod crypto;
pub mod direct_channel;
pub mod hpke;
mod object;
mod padding;
pub mod proof;
mod scalar;
pub mod v9;
