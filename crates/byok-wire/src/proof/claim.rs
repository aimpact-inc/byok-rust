//! Validated claim sets and the rules they share.

use std::fmt::Debug;
use std::ops::Deref;

use serde::de::{DeserializeOwned, Error as _};
use serde::{Deserialize, Deserializer, Serialize};

use super::canonical::{CanonicalError, canonical_json};
use super::envelope::DecodeError;
use super::{MAX_SAFE_INTEGER, assertion, device_proof};
use crate::object;

/// The claim that broke a rule, by its wire name.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("claim `{0}` is invalid")]
pub struct ClaimError(pub &'static str);

mod sealed {
    pub trait Sealed {}
}

// Sealed: another implementation could name any domain prefix and sign under the device key.
impl sealed::Sealed for device_proof::DeviceProofClaims {}
impl sealed::Sealed for assertion::DeviceAssertionClaims {}
impl sealed::Sealed for assertion::TaskAssertionClaims {}

/// One of the three claim sets a device signs.
pub trait Claims: sealed::Sealed + Serialize + DeserializeOwned + Debug + Eq {
    const SCHEMA: &'static str;
    const DOMAIN_PREFIX: &'static str;
    /// The exact length the schema demands of the signature, when it demands one.
    const SIGNATURE_CHARS: Option<usize>;

    fn check(&self) -> Result<(), ClaimError>;
}

/// A claim set that passed every rule. It is read-only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Valid<T>(T);

impl<T: Claims> Valid<T> {
    pub fn new(claims: T) -> Result<Self, ClaimError> {
        claims.check()?;
        Ok(Self(claims))
    }

    pub fn from_json(text: &str) -> Result<Self, DecodeError> {
        Ok(Self::new(object::from_str(text)?)?)
    }

    pub fn canonical_json(&self) -> Result<String, CanonicalError> {
        canonical_json(&serde_json::to_value(&self.0)?)
    }

    /// The exact bytes under the signature.
    pub fn signing_input(&self) -> Result<Vec<u8>, CanonicalError> {
        Ok([T::DOMAIN_PREFIX, &self.canonical_json()?]
            .concat()
            .into_bytes())
    }
}

impl<T> Deref for Valid<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

pub(super) fn require(valid: bool, claim: &'static str) -> Result<(), ClaimError> {
    if valid {
        Ok(())
    } else {
        Err(ClaimError(claim))
    }
}

/// Distinguishes an absent claim from `null`, which the TypeScript schema rejects.
pub(super) fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// A non-negative safe integer in any JSON spelling: `JSON.parse` reads `1.0` and `-0` as integers.
pub(super) fn unsigned<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    let number = serde_json::Number::deserialize(deserializer)?;
    number
        .as_u64()
        .or_else(|| {
            number
                .as_f64()
                .filter(|float| float.fract() == 0.0 && *float >= 0.0)
                .map(|float| float as u64)
        })
        .filter(|integer| *integer <= MAX_SAFE_INTEGER)
        .ok_or_else(|| D::Error::custom("expected a non-negative safe integer"))
}

pub(super) fn is_base64url(text: &str) -> bool {
    !text.is_empty()
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// Unix milliseconds of a `z.iso.datetime()` text: UTC with `Z`, seconds required, a date that
/// exists. Digits past the milliseconds are dropped, as `Date.parse` drops them.
pub(super) fn unix_ms(text: &str) -> Option<i64> {
    fn number(text: &str, digits: usize, max: i64) -> Option<i64> {
        (text.len() == digits && text.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| text.parse().ok())
            .flatten()
            .filter(|value| *value <= max)
    }
    let (date, time) = text.strip_suffix('Z')?.split_once('T')?;
    let (time, fraction) = match time.split_once('.') {
        Some((time, fraction)) => (time, Some(fraction)),
        None => (time, None),
    };
    let [year, month, day] = date.split('-').collect::<Vec<_>>().try_into().ok()?;
    let [hour, minute, second] = time.split(':').collect::<Vec<_>>().try_into().ok()?;
    let (year, month, day) = (
        number(year, 4, 9999)?,
        number(month, 2, 12)?,
        number(day, 2, 31)?,
    );
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        2 => 28 + i64::from(leap),
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    if month == 0 || day == 0 || day > days {
        return None;
    }
    let millis = match fraction {
        None => 0,
        Some(digits) if !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()) => {
            format!("{digits:0<3}").get(..3)?.parse().ok()?
        }
        Some(_) => return None,
    };

    // Days since 1970-01-01 of a proleptic Gregorian date, counting years from March.
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let seconds = (era * 146_097 + day_of_era - 719_468) * 86_400
        + number(hour, 2, 23)? * 3600
        + number(minute, 2, 59)? * 60
        + number(second, 2, 59)?;
    Some(seconds * 1000 + millis)
}

/// Whether `String.prototype.trim` would keep the text: JavaScript trims U+FEFF and not U+0085.
pub(super) fn is_trimmed(text: &str) -> bool {
    let space = |c: char| c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}');
    !text.starts_with(space) && !text.ends_with(space)
}
