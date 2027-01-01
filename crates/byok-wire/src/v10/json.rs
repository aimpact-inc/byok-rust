//! JSON as a JavaScript peer holds it after `JSON.parse`, and the text `JSON.stringify` makes of it.
//!
//! Sizes, hashes and re-encoded bytes depend on this form: every number is a double, a repeated key
//! keeps its first position and its last value, and array-index keys come first in ascending order.

use indexmap::IndexMap;
use serde::de::{self, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use std::fmt::{self, Write as _};
use zeroize::Zeroize;

/// Nesting of containers. A result schema may use 128 levels (`RESULT_JSON_MAX_DEPTH`), and it sits
/// two levels deep in an offer. Other free-form JSON has no limit in TypeScript but the stack.
pub(super) const MAX_DEPTH: usize = 130;

#[derive(Clone, Debug, PartialEq)]
pub enum Json {
    Null,
    Bool(bool),
    Number(Number),
    String(String),
    Array(Vec<Json>),
    Object(Object),
}

/// A finite double.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Number(f64);

impl Number {
    pub fn new(value: f64) -> Option<Self> {
        value.is_finite().then_some(Self(value))
    }

    /// `value` must be a safe integer, which a double holds exactly.
    pub(super) fn integer(value: i64) -> Self {
        Self(value as f64)
    }

    pub fn get(self) -> f64 {
        self.0
    }
}

/// An object in JavaScript key order. Equality ignores the order.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Object(IndexMap<String, Json>);

impl Object {
    pub fn get(&self, key: &str) -> Option<&Json> {
        self.0.get(key)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &Json)> {
        self.0.iter().map(|(key, value)| (key.as_str(), value))
    }

    pub(crate) fn wipe(self) {
        for (mut key, value) in self.0 {
            key.zeroize();
            value.wipe();
        }
    }

    /// Whether [`Json::parse`] refuses the text of this object for its nesting.
    pub(crate) fn nests_too_deep(&self) -> bool {
        self.0
            .values()
            .any(|value| value.deeper_than(MAX_DEPTH - 1))
    }

    /// Takes a field out and leaves the order of the others as it was.
    pub(super) fn take(&mut self, key: &str) -> Option<Json> {
        self.0.shift_remove(key)
    }

    /// Appends a field of a typed object. Those names are never array indexes.
    pub(super) fn put(&mut self, key: &str, value: Json) {
        self.0.insert(key.to_owned(), value);
    }
}

impl FromIterator<(String, Json)> for Object {
    fn from_iter<I: IntoIterator<Item = (String, Json)>>(entries: I) -> Self {
        Self::ordered(entries.into_iter().collect())
    }
}

impl Object {
    fn ordered(mut map: IndexMap<String, Json>) -> Self {
        if map.keys().any(|key| array_index(key).is_some()) {
            // The sort is stable, so the other keys keep their order after the indexes.
            map.sort_by_key(|key, _| array_index(key).unwrap_or(u32::MAX));
        }
        Self(map)
    }
}

/// `"0"` to `"4294967294"` without leading zeros.
pub(super) fn array_index(key: &str) -> Option<u32> {
    let canonical = key == "0" || key.starts_with(|first: char| ('1'..='9').contains(&first));
    (canonical && key.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| key.parse().ok())
        .flatten()
        .filter(|index| *index != u32::MAX)
}

impl Json {
    /// A lone surrogate, which a Rust string cannot hold, is an error and not a replacement.
    pub fn parse(text: &str) -> Result<Self, serde_json::Error> {
        let mut deserializer = serde_json::Deserializer::from_str(text);
        // `Node` counts the depth itself.
        deserializer.disable_recursion_limit();
        let value = Node { depth: 0 }.deserialize(&mut deserializer)?;
        deserializer.end()?;
        Ok(value)
    }

    /// Whether containers nest more than `levels` deep.
    pub(super) fn deeper_than(&self, levels: usize) -> bool {
        let deeper = |child: &Self| child.deeper_than(levels - 1);
        match self {
            Self::Array(items) => levels == 0 || items.iter().any(deeper),
            Self::Object(object) => levels == 0 || object.0.values().any(deeper),
            Self::Null | Self::Bool(_) | Self::Number(_) | Self::String(_) => false,
        }
    }

    /// The bytes of `JSON.stringify`.
    pub fn to_text(&self) -> String {
        let mut out = String::new();
        self.write(&mut out);
        out
    }

    /// Drops the tree and overwrites its texts, for one that held a key or a secret. A `Drop`
    /// would forbid callers to move a value out of a variant.
    pub(crate) fn wipe(self) {
        match self {
            Self::String(mut text) => text.zeroize(),
            Self::Array(items) => items.into_iter().for_each(Self::wipe),
            Self::Object(object) => object.wipe(),
            Self::Null | Self::Bool(_) | Self::Number(_) => {}
        }
    }

    pub(crate) fn write(&self, out: &mut String) {
        match self {
            Self::Null => out.push_str("null"),
            Self::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
            Self::Number(value) => write_number(value.0, out),
            Self::String(value) => write_string(value, out),
            Self::Array(items) => {
                out.push('[');
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    item.write(out);
                }
                out.push(']');
            }
            Self::Object(object) => {
                out.push('{');
                for (index, (key, value)) in object.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    write_string(key, out);
                    out.push(':');
                    value.write(out);
                }
                out.push('}');
            }
        }
    }
}

pub(crate) fn write_string(text: &str, out: &mut String) {
    out.reserve(text.len() + 2);
    out.push('"');
    // All escaped bytes are ASCII and therefore UTF-8 boundaries.
    let mut start = 0;
    for (at, byte) in text.bytes().enumerate() {
        if byte > 0x1f && byte != b'"' && byte != b'\\' {
            continue;
        }
        out.push_str(&text[start..at]);
        match byte {
            b'"' => out.push_str("\\\""),
            b'\\' => out.push_str("\\\\"),
            8 => out.push_str("\\b"),
            12 => out.push_str("\\f"),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            _ => {
                let _ = write!(out, "\\u{byte:04x}");
            }
        }
        start = at + 1;
    }
    out.push_str(&text[start..]);
    out.push('"');
}

/// ECMAScript `Number::toString`. Rust and ECMAScript choose the same shortest digits, except in a
/// tie, and differ in where they use an exponent.
fn write_number(value: f64, out: &mut String) {
    let start = out.len();
    // Safe integers have an exact, non-exponential spelling, including -0 as 0.
    if value.abs() <= crate::scalar::MAX_SAFE_INTEGER as f64 && value.fract() == 0.0 {
        let _ = write!(out, "{}", value as i64);
        return;
    }
    let scientific = format!("{:e}", value.abs());
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let digits = mantissa.replace('.', "");
    let exponent: i32 = exponent.parse().unwrap_or(0);
    if value < 0.0 {
        out.push('-');
    }
    let count = i32::try_from(digits.len()).unwrap_or(i32::MAX);
    let point = exponent + 1;
    let zeros = |count: i32| "0".repeat(usize::try_from(count).unwrap_or(0));
    if (count..=21).contains(&point) {
        out.push_str(&digits);
        out.push_str(&zeros(point - count));
    } else if (1..=21).contains(&point) {
        let (whole, fraction) = digits.split_at(usize::try_from(point).unwrap_or(0));
        out.push_str(&format!("{whole}.{fraction}"));
    } else if (-5..=0).contains(&point) {
        out.push_str(&format!("0.{}{digits}", zeros(-point)));
    } else {
        let sign = if exponent < 0 { '-' } else { '+' };
        out.push_str(&format!("{mantissa}e{sign}{}", exponent.abs()));
    }
    tie_to_even(value, out, start);
}

/// Two texts can be the shortest ones for a double and lie equally far from it. ECMAScript takes
/// the one with the even last digit. `text` has the upper one, as Rust writes it.
fn tie_to_even(value: f64, out: &mut String, start: usize) {
    let text = &out[start..];
    let mantissa = text.find('e').unwrap_or(text.len());
    let Some(last) = text[..mantissa].rfind(|digit| matches!(digit, '1'..='9')) else {
        return;
    };
    let digit = text.as_bytes()[last];
    if digit.is_multiple_of(2) {
        return;
    }
    let mut lower = text.to_owned();
    lower.replace_range(last..=last, char::from(digit - 1).encode_utf8(&mut [0; 4]));
    // Under a power of two the doubles are closer, so the lower text can name another double.
    if lower.parse() != Ok(value) {
        return;
    }
    let digits = |scientific: String| {
        let end = scientific.find('e').unwrap_or(scientific.len());
        scientific[..end].replace(['-', '.'], "")
    };
    let count = digits(format!("{value:e}")).len();
    // No double needs more digits than this for its exact value.
    let exact = digits(format!("{value:.766e}"));
    if exact[count..].trim_end_matches('0') == "5" {
        out.replace_range(start.., &lower);
    }
}

struct Node {
    depth: usize,
}

impl Node {
    fn child<E: de::Error>(&self) -> Result<usize, E> {
        if self.depth == MAX_DEPTH {
            return Err(E::custom(format_args!(
                "nested deeper than {MAX_DEPTH} levels"
            )));
        }
        Ok(self.depth + 1)
    }
}

impl<'de> DeserializeSeed<'de> for Node {
    type Value = Json;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Json, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Node {
    type Value = Json;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_unit<E>(self) -> Result<Json, E> {
        Ok(Json::Null)
    }

    fn visit_bool<E>(self, value: bool) -> Result<Json, E> {
        Ok(Json::Bool(value))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Json, E> {
        Ok(Json::Number(Number(value as f64)))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Json, E> {
        Ok(Json::Number(Number(value as f64)))
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<Json, E> {
        Number::new(value)
            .map(Json::Number)
            .ok_or_else(|| E::custom("a number is not finite"))
    }

    fn visit_str<E>(self, value: &str) -> Result<Json, E> {
        Ok(Json::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Json, E> {
        Ok(Json::String(value))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut access: A) -> Result<Json, A::Error> {
        let depth = self.child()?;
        let mut items = Vec::new();
        while let Some(item) = access.next_element_seed(Node { depth })? {
            items.push(item);
        }
        Ok(Json::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Json, A::Error> {
        let depth = self.child()?;
        let mut entries = IndexMap::new();
        while let Some(key) = access.next_key::<String>()? {
            entries.insert(key, access.next_value_seed(Node { depth })?);
        }
        Ok(Json::Object(Object::ordered(entries)))
    }
}
