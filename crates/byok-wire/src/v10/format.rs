//! Text formats of the v10 schemas. Lengths count Unicode code points, as zod 4.6.7 does.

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

/// Printable ASCII without the space.
pub(super) fn is_ascii_token(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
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

/// The text of a time in UTC with milliseconds, as `Date.prototype.toISOString` writes it.
pub fn date_time(unix_ms: u64) -> String {
    let (days, ms) = (unix_ms / 86_400_000, unix_ms % 86_400_000);
    // The Gregorian calendar in eras of 400 years, with years that start in March.
    let day = days + 719_468;
    let (era, day) = (day / 146_097, day % 146_097);
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let day = day - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = year + era * 400 + u64::from(month <= 2);
    let (hour, minute) = (ms / 3_600_000, ms / 60_000 % 60);
    let (second, ms) = (ms / 1000 % 60, ms % 1000);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{ms:03}Z")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_has_the_text_of_javascript() {
        // `new Date(ms).toISOString()`
        for (ms, text) in [
            (0, "1970-01-01T00:00:00.000Z"),
            (951_782_400_001, "2000-02-29T00:00:00.001Z"),
            (1_798_761_599_999, "2026-12-31T23:59:59.999Z"),
            (4_107_542_400_000, "2100-03-01T00:00:00.000Z"),
        ] {
            assert_eq!(date_time(ms), text);
        }
    }
}
