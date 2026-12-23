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
