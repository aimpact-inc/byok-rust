//! Rules for one value that more than one protocol uses.

use serde::de::Error as _;
use serde::{Deserialize, Deserializer};

use crate::crypto::sha256;

/// JavaScript cannot hold a larger integer exactly.
pub(crate) const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// Distinguishes an absent member from `null`, which the TypeScript schema rejects.
pub(crate) fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// A non-negative safe integer in any JSON spelling: `JSON.parse` reads `1.0` and `-0` as integers.
pub(crate) fn unsigned<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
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

pub(crate) fn is_base64url(text: &str) -> bool {
    !text.is_empty()
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// Unix milliseconds of a `z.iso.datetime()` text: UTC with `Z`, seconds required, a date that
/// exists. Digits past the milliseconds are dropped, as `Date.parse` drops them.
pub(crate) fn unix_ms(text: &str) -> Option<i64> {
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

/// `\s` of JavaScript, which has U+FEFF and lacks U+0085.
pub(crate) fn is_js_space(character: char) -> bool {
    character == '\u{feff}' || (character.is_whitespace() && character != '\u{85}')
}

/// Whether `String.prototype.trim` would keep the text.
pub(crate) fn is_trimmed(text: &str) -> bool {
    !text.starts_with(is_js_space) && !text.ends_with(is_js_space)
}

/// `prefix` and the digest in lowercase hexadecimal.
pub(crate) fn digest_text(prefix: &str, digest: &[u8; 32]) -> String {
    digest
        .iter()
        .fold(prefix.to_owned(), |text, byte| format!("{text}{byte:02x}"))
}

pub(crate) fn content_hash(content: &[u8]) -> String {
    digest_text("sha256:", &sha256(&[content]))
}

pub(crate) fn is_content_hash(text: &str) -> bool {
    text.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}
