//! The codec for messages between a coordinator and an installation.
//!
//! The module name carries the major version. One build speaks exactly one major: when v10
//! arrives, the v9 module is deleted in the same change.

pub mod direct_channel;
pub mod hpke;
mod object;
pub mod v9;
