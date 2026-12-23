//! Canonical JSON (RFC 8785) of the TypeScript SDK. What a signature or associated data covers
//! holds safe integers only. A sealed plaintext may hold every finite number.

use serde_json::Value;
use zeroize::Zeroizing;

use crate::scalar::MAX_SAFE_INTEGER;
use crate::v9::json::{Json, Number, Object};

#[derive(Debug, thiserror::Error)]
pub enum CanonicalError {
    #[error("only safe integers are canonicalizable")]
    Number,
    #[error("the value has no JSON form: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Clone, Copy)]
enum Numbers {
    SafeIntegers,
    Finite,
}

pub fn canonical_json(value: &Value) -> Result<String, CanonicalError> {
    let mut out = String::new();
    write(&javascript(value)?, Numbers::SafeIntegers, &mut out)?;
    Ok(out)
}

/// For a value of this crate, which holds text and safe integers only.
pub(crate) fn canonical_bytes(value: &Value) -> Vec<u8> {
    canonical_json(value)
        .expect("text and safe integers")
        .into_bytes()
}

/// The text of a sealed content.
pub(crate) fn canonical_content(content: &Object) -> Result<Zeroizing<String>, CanonicalError> {
    let mut out = Zeroizing::new(String::new());
    write_object(content, Numbers::Finite, &mut out)?;
    Ok(out)
}

/// The value as `JSON.parse` holds it: every number is a double. An integer that a double rounds
/// is over the safe integers before and after, so it is refused all the same.
fn javascript(value: &Value) -> Result<Json, CanonicalError> {
    Ok(match value {
        Value::Null => Json::Null,
        Value::Bool(value) => Json::Bool(*value),
        Value::Number(number) => Json::Number(
            number
                .as_f64()
                .and_then(Number::new)
                .ok_or(CanonicalError::Number)?,
        ),
        Value::String(text) => Json::String(text.clone()),
        Value::Array(items) => Json::Array(items.iter().map(javascript).collect::<Result<_, _>>()?),
        Value::Object(members) => Json::Object(
            members
                .iter()
                .map(|(key, item)| Ok((key.clone(), javascript(item)?)))
                .collect::<Result<_, CanonicalError>>()?,
        ),
    })
}

fn write(value: &Json, numbers: Numbers, out: &mut String) -> Result<(), CanonicalError> {
    match value {
        Json::Number(number) => {
            let integer = number.get();
            let safe = integer.fract() == 0.0 && integer.abs() <= MAX_SAFE_INTEGER as f64;
            if matches!(numbers, Numbers::SafeIntegers) && !safe {
                return Err(CanonicalError::Number);
            }
            out.push_str(&tie_to_even(integer, value.to_text()));
        }
        Json::Null | Json::Bool(_) | Json::String(_) => out.push_str(&value.to_text()),
        Json::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write(item, numbers, out)?;
            }
            out.push(']');
        }
        Json::Object(members) => write_object(members, numbers, out)?,
    }
    Ok(())
}

fn write_object(
    members: &Object,
    numbers: Numbers,
    out: &mut String,
) -> Result<(), CanonicalError> {
    // RFC 8785 orders members by UTF-16 code units, which is not the UTF-8 byte order.
    let mut members: Vec<_> = members.iter().collect();
    members.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
    out.push('{');
    for (index, (key, item)) in members.into_iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(&Json::String(key.to_owned()).to_text());
        out.push(':');
        write(item, numbers, out)?;
    }
    out.push('}');
    Ok(())
}

/// Two texts can be the shortest ones for a double and lie equally far from it. ECMAScript takes
/// the one with the even last digit. `text` has the upper one, as Rust writes it.
fn tie_to_even(value: f64, text: String) -> String {
    let mantissa = text.find('e').unwrap_or(text.len());
    let Some(last) = text[..mantissa].rfind(|digit| matches!(digit, '1'..='9')) else {
        return text;
    };
    let digit = text.as_bytes()[last];
    if digit.is_multiple_of(2) {
        return text;
    }
    let mut lower = text.clone();
    lower.replace_range(last..=last, char::from(digit - 1).encode_utf8(&mut [0; 4]));
    // Under a power of two the doubles are closer, so the lower text can name another double.
    if lower.parse() != Ok(value) {
        return text;
    }
    let digits = |scientific: String| {
        let end = scientific.find('e').unwrap_or(scientific.len());
        scientific[..end].replace(['-', '.'], "")
    };
    let count = digits(format!("{value:e}")).len();
    // No double needs more digits than this for its exact value.
    let exact = digits(format!("{value:.766e}"));
    if exact[count..].trim_end_matches('0') == "5" {
        lower
    } else {
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VECTORS: &str = include_str!("../tests/golden/sealed-payload-v1.json");

    #[test]
    fn a_sealed_number_has_the_text_of_ecmascript() {
        let vectors: Value = serde_json::from_str(VECTORS).unwrap();
        for case in vectors["numbers"].as_array().unwrap() {
            let bits = u64::from_str_radix(case["ieee"].as_str().unwrap(), 16).unwrap();
            let text = Number::new(f64::from_bits(bits)).map(|number| {
                let content = Object::from_iter([("a".to_owned(), Json::Number(number))]);
                canonical_content(&content).unwrap().to_string()
            });
            let expected = case["json"]
                .as_str()
                .map(|json| format!("{{\"a\":{json}}}"));
            assert_eq!(text, expected, "{case}");
        }
        // Not in the vectors: the lower text of this tie is another double.
        let value = f64::from_bits(0x3e70_0000_0000_0000);
        let number = Json::Number(Number::new(value).unwrap());
        assert_eq!(tie_to_even(value, number.to_text()), "5.960464477539063e-8");
        for literal in vectors["nonCanonicalNumbers"].as_array().unwrap() {
            let text = format!("{{\"a\":{}}}", literal.as_str().unwrap());
            let Ok(Json::Object(content)) = Json::parse(&text) else {
                panic!("{text}");
            };
            assert_ne!(*canonical_content(&content).unwrap(), text);
        }
    }
}
