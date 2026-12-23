//! Bot collaboration of byok: Bots, their threads and turns.
//!
//! [`rules`] is the only place that decides whether one of these states may change. Whether an
//! execution may change is the business of `byok-kernel`; here a run that ended is an input.
//! [`store`] loads the rows that a decision reads and commits it, together with its run.
//! [`content`] writes what an agent reads and reads what it answers.
//! [`turns`] puts them together and runs the turns of a Host.

pub mod content;
mod ids;
pub mod rules;
pub mod store;
pub mod turns;

pub use ids::{BotId, CardId, ClaimId, IdError, PersonId, QuestionId, ThreadId, TurnId};
