//! The codec for messages between a coordinator and an installation.
//!
//! `proof` holds what a device signs, `member` who may read sealed content, `sealed` that content
//! and `provider_secret` a sealed API key. The module name `v9` carries the major version. One build
//! speaks exactly one major: when v10 arrives, the v9 module is deleted in the same change.

mod base64url;
mod canonical;
mod crypto;
pub mod direct_channel;
pub mod hpke;
pub mod member;
mod object;
mod padding;
pub mod proof;
pub mod provider_secret;
mod scalar;
pub mod sealed;
mod typed;
pub mod v9;
