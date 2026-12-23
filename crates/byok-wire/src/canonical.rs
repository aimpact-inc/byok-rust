//! Canonical JSON for signatures: the RFC 8785 subset of the TypeScript SDK. Only safe integers
//! are numbers here; sealed plaintext needs full RFC 8785 numbers and is not covered.

use serde_json::{Number, Value};

use crate::scalar::MAX_SAFE_INTEGER;

#[derive(Debug, thiserror::Error)]
pub enum CanonicalError {
    #[error("only safe integers are canonicalizable")]
    Number,
    #[error("the value has no JSON form: {0}")]
    Json(#[from] serde_json::Error),
}

pub fn canonical_json(value: &Value) -> Result<String, CanonicalError> {
    let mut out = String::new();
    write(value, &mut out)?;
    Ok(out)
}

fn write(value: &Value, out: &mut String) -> Result<(), CanonicalError> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
        Value::Number(number) => out.push_str(&safe_integer(number)?.to_string()),
        // serde_json escapes a string the way `JSON.stringify` does.
        Value::String(text) => out.push_str(&serde_json::to_string(text)?),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write(item, out)?;
            }
            out.push(']');
        }
        Value::Object(members) => {
            // RFC 8785 orders members by UTF-16 code units, which is not the UTF-8 byte order.
            let mut members: Vec<_> = members.iter().collect();
            members.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            out.push('{');
            for (index, (key, item)) in members.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(key)?);
                out.push(':');
                write(item, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

/// A JavaScript number has one type, so `1.0` is the integer 1 and `-0.0` is 0.
fn safe_integer(number: &Number) -> Result<i64, CanonicalError> {
    let integer = number.as_i64().or_else(|| {
        number
            .as_f64()
            .filter(|float| float.fract() == 0.0 && float.abs() <= MAX_SAFE_INTEGER as f64)
            .map(|float| float as i64)
    });
    integer
        .filter(|integer| integer.unsigned_abs() <= MAX_SAFE_INTEGER)
        .ok_or(CanonicalError::Number)
}
