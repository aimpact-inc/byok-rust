use serde::{Deserialize, Serialize};
use std::fmt;

/// An identifier was empty.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0} must not be empty")]
pub struct IdError(&'static str);

macro_rules! id {
    ($($(#[$doc:meta])* $name:ident;)+) => {$(
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
                let value = value.into();
                if value.is_empty() {
                    return Err(IdError(stringify!($name)));
                }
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
    BotId;
    /// One line of conversation and work of a Bot.
    ThreadId;
    /// One piece of work in a thread, answered by one reply.
    TurnId;
    /// One thing that a Bot wants to do and that the owner has to allow.
    CardId;
    /// One question of a Bot to the owner.
    QuestionId;
    /// A person as the Host verified them.
    PersonId;
    /// The run that the Host carries out for a turn. The Host retries it without asking here.
    // TODO(#58): use `byok_kernel::RunId` as soon as it is on main.
    RunId;
}
