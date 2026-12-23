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
    /// The isolation boundary. It comes from the authenticated principal, never from a payload.
    TenantId;
    /// One enrollment of a product on one machine. Wire v9 calls it `deviceId`.
    InstallationId;
    /// The Agent that owns the home and the sessions.
    AgentId;
    /// One request of a user. The product chooses it, so a repeated request names the same run.
    RunId;
    /// One dispatch of work to one installation. Wire v9 calls it `taskId`.
    AttemptId;
    /// The runtime that claimed an attempt, for example `codex`.
    Executor;
    /// Digest of content that is stored elsewhere.
    Digest;
    /// One question of a runtime to the Host, unique within its attempt.
    ApprovalId;
}

impl AttemptId {
    /// The attempt of a run with this number. No two runs of a tenant share one.
    pub(crate) fn of_run(run: &RunId, number: u32) -> Self {
        Self(format!("{run}.{number}"))
    }
}
