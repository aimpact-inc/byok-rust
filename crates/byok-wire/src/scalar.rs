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

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Zone {
    Utc,
    UtcOrOffset,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fraction {
    Any,
    Milliseconds,
}

/// `YYYY-MM-DDTHH:MM:SS[.fraction]` followed by `Z` or `±HH:MM`, with a date that exists.
pub(crate) fn is_date_time(text: &str, zone: Zone, fraction: Fraction) -> bool {
    fn number(text: &str, digits: usize) -> Option<u32> {
        (text.len() == digits && text.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| text.parse().ok())
            .flatten()
    }
    fn hour_minute(text: &str) -> bool {
        text.split_once(':').is_some_and(|(hour, minute)| {
            number(hour, 2).is_some_and(|hour| hour < 24)
                && number(minute, 2).is_some_and(|minute| minute < 60)
        })
    }
    fn date(text: &str) -> bool {
        let mut parts = text.split('-');
        let (Some(year), Some(month), Some(day), None) = (
            parts.next().and_then(|part| number(part, 4)),
            parts.next().and_then(|part| number(part, 2)),
            parts.next().and_then(|part| number(part, 2)),
            parts.next(),
        ) else {
            return false;
        };
        let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        let days = match month {
            2 => 28 + u32::from(leap),
            4 | 6 | 9 | 11 => 30,
            1..=12 => 31,
            _ => return false,
        };
        (1..=days).contains(&day)
    }
    let seconds = |text: &str| {
        let (whole, digits) = match (text.split_once('.'), fraction) {
            (Some(parts), _) => parts,
            (None, Fraction::Any) => (text, "0"),
            (None, Fraction::Milliseconds) => return false,
        };
        number(whole, 2).is_some_and(|second| second < 60)
            && !digits.is_empty()
            && digits.bytes().all(|byte| byte.is_ascii_digit())
            && (fraction == Fraction::Any || digits.len() == 3)
    };

    let Some((day, rest)) = text.split_once('T') else {
        return false;
    };
    let time = if let Some(time) = rest.strip_suffix('Z') {
        time
    } else {
        match rest.rfind(['+', '-']) {
            Some(split) if zone == Zone::UtcOrOffset && hour_minute(&rest[split + 1..]) => {
                &rest[..split]
            }
            _ => return false,
        }
    };
    let Some((minutes, rest)) = time.get(..5).zip(time.get(5..)) else {
        return false;
    };
    date(day) && hour_minute(minutes) && rest.strip_prefix(':').is_some_and(seconds)
}

/// Unix milliseconds of a `z.iso.datetime()` text: UTC with `Z`, seconds required, a date that
/// exists. Digits past the milliseconds are dropped, as `Date.parse` drops them.
pub(crate) fn unix_ms(text: &str) -> Option<i64> {
    if !is_date_time(text, Zone::Utc, Fraction::Any) {
        return None;
    }
    // The check fixed the widths: `YYYY-MM-DDTHH:MM:SS`, a fraction or none, `Z`.
    let number = |from: usize, to: usize| text.get(from..to)?.parse::<i64>().ok();
    let (year, month, day) = (number(0, 4)?, number(5, 7)?, number(8, 10)?);
    let millis = match text.get(20..text.len() - 1) {
        Some(digits) => format!("{digits:0<3}").get(..3)?.parse().ok()?,
        None => 0,
    };

    // Days since 1970-01-01 of a proleptic Gregorian date, counting years from March.
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let seconds = (era * 146_097 + day_of_era - 719_468) * 86_400
        + number(11, 13)? * 3600
        + number(14, 16)? * 60
        + number(17, 19)?;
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
    let mut digits = [0; 64];
    let text = base16ct::lower::encode_str(digest, &mut digits).expect("64 digits hold 32 bytes");
    [prefix, text].concat()
}

pub(crate) fn content_hash(content: &[u8]) -> String {
    digest_text("sha256:", &sha256(&[content]))
}

/// `prefix` and 64 lowercase hexadecimal digits, as [`digest_text`] writes them.
pub(crate) fn is_digest(text: &str, prefix: &str) -> bool {
    text.strip_prefix(prefix).is_some_and(|digest| {
        digest.len() == 64
            && digest
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}

/// Runs of lowercase letters and digits joined by single separators.
pub(crate) fn is_slug(text: &str, separators: &[char]) -> bool {
    text.split(separators).all(|run| {
        !run.is_empty()
            && run
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    })
}

/// C0 or DEL. The rule of a pairing also refuses C1.
pub(crate) fn has_control(text: &str) -> bool {
    text.bytes().any(|byte| byte.is_ascii_control())
}
