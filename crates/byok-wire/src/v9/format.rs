//! Text formats of the v9 schemas. Lengths count Unicode code points, as zod 4.6.7 does.

use super::schema::Rule;

pub(super) fn length(text: &str, minimum: usize, maximum: usize) -> Result<(), Rule> {
    if (minimum..=maximum).contains(&text.chars().count()) {
        Ok(())
    } else {
        Err(Rule::Length(minimum, maximum))
    }
}

pub(super) fn bytes(text: &str, maximum: usize) -> Result<(), Rule> {
    if text.len() <= maximum {
        Ok(())
    } else {
        Err(Rule::Bytes(maximum))
    }
}

pub(super) fn matches(valid: bool, format: &'static str) -> Result<(), Rule> {
    if valid {
        Ok(())
    } else {
        Err(Rule::Format(format))
    }
}

/// `sha256:` and 64 lowercase hexadecimal digits, or another prefix with the same digest form.
pub(super) fn is_digest(text: &str, prefix: &str) -> bool {
    text.strip_prefix(prefix).is_some_and(|digest| {
        digest.len() == 64
            && digest
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}

/// Runs of lowercase letters and digits joined by single separators.
pub(super) fn is_slug(text: &str, separators: &[char]) -> bool {
    text.split(separators).all(|run| {
        !run.is_empty()
            && run
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    })
}

/// Printable ASCII without the space.
pub(super) fn is_ascii_token(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
}

pub(super) fn has_control(text: &str) -> bool {
    text.bytes().any(|byte| byte < 0x20 || byte == 0x7f)
}

/// The `\s` of JavaScript. It has U+FEFF and lacks U+0085, unlike `char::is_whitespace`.
pub(super) fn is_js_space(character: char) -> bool {
    character == '\u{feff}' || (character.is_whitespace() && character != '\u{85}')
}

/// Byte length of unpadded base64url whose unused tail bits are zero.
pub(super) fn base64url_length(text: &str) -> Option<usize> {
    let mut last = 0;
    for byte in text.bytes() {
        last = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => return None,
        };
    }
    let whole = text.len() / 4 * 3;
    match text.len() % 4 {
        0 => Some(whole),
        2 if last & 0b1111 == 0 => Some(whole + 1),
        3 if last & 0b11 == 0 => Some(whole + 2),
        _ => None,
    }
}

/// RFC 9562 versions 1 to 8 with the standard variant, or the nil and max values.
pub(super) fn is_uuid(text: &str) -> bool {
    let bytes = text.as_bytes();
    let shaped = bytes.len() == 36
        && bytes.iter().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => *byte == b'-',
            _ => byte.is_ascii_hexdigit(),
        });
    shaped
        && ((matches!(bytes[14], b'1'..=b'8')
            && matches!(bytes[19], b'8' | b'9' | b'a' | b'b' | b'A' | b'B'))
            || text == "00000000-0000-0000-0000-000000000000"
            || text == "ffffffff-ffff-ffff-ffff-ffffffffffff")
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Zone {
    Utc,
    UtcOrOffset,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Fraction {
    Any,
    Milliseconds,
}

/// `YYYY-MM-DDTHH:MM:SS[.fraction]` followed by `Z` or `±HH:MM`, with a date that exists.
pub(super) fn is_date_time(text: &str, zone: Zone, fraction: Fraction) -> bool {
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
