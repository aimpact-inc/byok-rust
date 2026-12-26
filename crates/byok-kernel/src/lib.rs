//! Execution rules of byok.
//!
//! This crate is the only place that decides whether a state may change. It takes the current
//! state and a command, and returns the next state with the messages that must be stored in the
//! same commit. It performs no I/O and reads no clock, environment or random source, so the same
//! code runs in a daemon, in a server and in a Cloudflare Worker.

pub mod approval;
pub mod attempt;
pub mod device;
mod ids;
pub mod preparation;
pub mod retention;
pub mod run;

pub use ids::{
    AgentId, ApprovalId, AttemptId, Digest, Executor, IdError, InstallationId, Lane, MessageId,
    RunId, TenantId,
};
