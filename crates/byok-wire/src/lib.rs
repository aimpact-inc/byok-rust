//! The codec for messages between a coordinator and an installation.
//!
//! `proof` holds what a device signs, `member` who may read sealed content, `sealed` that content
//! and `provider_secret` a sealed API key. The module name `v10` carries the major version. One build
//! speaks exactly one major: older peers must upgrade together.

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
pub mod v10;
