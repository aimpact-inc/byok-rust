use byok_kernel::{AgentId, IdError, Lane};
use serde::{Deserialize, Serialize};
use std::fmt;

macro_rules! id {
    ($($(#[$doc:meta])* $name:ident $(as $kernel:ident)?;)+) => {$(
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
                let value = value.into();
                if value.is_empty() {
                    return Err(IdError::Empty(stringify!($name)));
                }
                $(let value = $kernel::new(value)?.into();)?
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl TryFrom<String> for $name {
            type Error = IdError;
            fn try_from(value: String) -> Result<Self, IdError> {
                Self::new(value)
            }
        }

        impl From<$name> for String {
            fn from(value: $name) -> Self {
                value.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    )+};
}

id! {
    /// One Bot. It is the Agent that owns the home, under the name that a product uses.
    BotId as AgentId;
    /// One line of conversation and work of a Bot.
    /// Its runs share a [`Lane`] with this name.
    ThreadId as Lane;
    /// One piece of work in a thread, answered by one reply.
    TurnId;
    /// One thing that a Bot wants to do and that the owner has to allow.
    CardId;
    /// One take-over of an action. The Host makes it, and can tell from it which of its processes
    /// carries the action out.
    ClaimId;
    /// One question of a Bot to the owner.
    QuestionId;
    /// A person as the Host verified them.
    PersonId;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_that_names_an_agent_or_a_lane_is_not_longer_than_it() {
        assert!(BotId::new("a".repeat(160)).is_ok() && BotId::new("a".repeat(161)).is_err());
        assert!(ThreadId::new("a".repeat(128)).is_ok() && ThreadId::new("a".repeat(129)).is_err());
    }
}
