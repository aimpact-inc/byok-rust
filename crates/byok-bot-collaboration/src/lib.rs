//! Bot collaboration of byok: Bots, their threads and turns.
//!
//! [`rules`] is the only place that decides whether one of these states may change. Whether an
//! execution may change is the business of `byok-kernel`; here a run that ended is an input.

mod ids;
pub mod rules;

pub use ids::{BotId, CardId, ClaimId, IdError, PersonId, QuestionId, ThreadId, TurnId};
