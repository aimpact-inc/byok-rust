//! Each platform as a program on this computer that speaks its protocol, and a real Host behind.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

mod discord;
mod fake;
#[path = "../../../byok-store/tests/contract/register.rs"]
mod register;
#[path = "../../../byok-bot-collaboration/tests/support/stage.rs"]
mod stage;
#[path = "../../../byok-bot-collaboration/tests/support/mod.rs"]
mod support;
mod telegram;
mod world;
