//! How long the Host keeps what only a repetition still needs.

/// At least [`Keep::DEFAULT`], because whoever got no answer may ask again for days.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Keep(u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("this is shorter than seven days")]
pub struct TooShort;

impl Keep {
    pub const DEFAULT: Self = Self(7 * 24 * 60 * 60 * 1000);

    pub fn from_ms(ms: u64) -> Result<Self, TooShort> {
        if ms < Self::DEFAULT.0 {
            return Err(TooShort);
        }
        Ok(Self(ms))
    }

    /// The end of the period that begins at `at`.
    pub fn after(self, at: u64) -> u64 {
        at.saturating_add(self.0)
    }

    /// The last moment whose period is over at `now`, or 0.
    pub fn before(self, now: u64) -> u64 {
        now.saturating_sub(self.0)
    }
}
