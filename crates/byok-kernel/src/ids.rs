use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum IdError {
    #[error("{0} must not be empty")]
    Empty(&'static str),
    /// Not every store has text with one.
    #[error("{0} must not contain a NUL byte")]
    Nul(&'static str),
    #[error("{0} must not be longer than {1}")]
    TooLong(&'static str, &'static str),
}

fn bytes(text: &str) -> usize {
    text.len()
}

/// The code units that JavaScript counts.
fn utf16(text: &str) -> usize {
    text.encode_utf16().count()
}

macro_rules! id {
    ($($(#[$doc:meta])* $name:ident $(<= $max:literal $unit:ident)?;)+) => {$(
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
                if value.contains('\0') {
                    return Err(IdError::Nul(stringify!($name)));
                }
                $(if $unit(&value) > $max {
                    let limit = concat!(stringify!($max), " ", stringify!($unit));
                    return Err(IdError::TooLong(stringify!($name), limit));
                })?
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

// An id that wire v9 limits has the same limit here, so that no code that got one refuses it later.
// A store uses several ids in one index entry, whose size can be limited too.
id! {
    /// The isolation boundary. It comes from the authenticated principal, never from a payload.
    TenantId <= 200 utf16;
    /// One enrollment of a product on one machine. Wire v9 calls it `deviceId`.
    InstallationId <= 64 utf16;
    /// The Agent that owns the home and the sessions.
    AgentId <= 160 bytes;
    /// One request of a user. The product chooses it, so a repeated request names the same run.
    /// The attempt `<run>.<number>` then has less than 512 bytes.
    RunId <= 480 bytes;
    /// Runs that only read the home of their Agent and must follow each other, for example those of
    /// one conversation. The caller chooses it.
    Lane <= 128 bytes;
    /// One dispatch of work to one installation. Wire v9 calls it `taskId`, and
    /// does not limit it.
    AttemptId;
    /// The runtime that claimed an attempt, for example `codex`.
    Executor <= 128 bytes;
    /// Digest of content that is stored elsewhere: at most `sha256:` and 64 digits.
    Digest <= 71 bytes;
    /// One question of a runtime to the Host, unique within its attempt. Wire v9 does not limit
    /// it.
    ApprovalId;
    /// What an agent said to the Host. No two messages share one.
    MessageId;
}

impl AttemptId {
    /// The attempt of a run with this number. No two runs of a tenant share one.
    pub(crate) fn of_run(run: &RunId, number: u32) -> Self {
        Self(format!("{run}.{number}"))
    }
}
