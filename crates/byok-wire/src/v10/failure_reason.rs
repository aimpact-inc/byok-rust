//! The display text of a failure: credentials removed, then cut to a size.
//!
//! Decoding applies this as the TypeScript schema does, so both sides hold the same text. The
//! result is a fixed point: a second pass changes nothing.

use super::json::Json;
use super::schema::{Result, Wire};
use regex::{Captures, Regex};
use std::sync::LazyLock;

const MAX_BYTES: usize = 2048;
const REDACTED: &str = "[redacted]";

/// The reason of a `task.fail` or a `task.decline`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailureReason(String);

impl FailureReason {
    /// Any text has a bounded form, so this cannot fail.
    pub fn new(text: &str) -> Self {
        Self(truncate(redact(text)))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Wire for FailureReason {
    fn read(json: Json) -> Result<Self> {
        String::read(json).map(|text| Self::new(&text))
    }

    fn write(&self) -> Json {
        Json::String(self.0.clone())
    }
}

/// `\s` of JavaScript for use inside a class.
const SPACE: &str = r"\t\n\x0B\x0C\r \u{a0}\u{1680}\u{2000}-\u{200a}\u{2028}\u{2029}\u{202f}\u{205f}\u{3000}\u{feff}";
const GAP: &str = r"[ \t]{0,16}";

/// `(?-u:…)` keeps case folding and word boundaries to ASCII, as in JavaScript without the `u` flag.
static RULES: LazyLock<Vec<(Regex, &str)>> = LazyLock::new(|| {
    let value = format!(
        r#"(?:"(?:\\[^\n]|[^"\\\n])*\\?"?|'(?:\\[^\n]|[^'\\\n])*\\?'?|[^{SPACE}"'\[\u{{2026}},;&|][^{SPACE}"',;&|]*)"#
    );
    let assigned = format!(r#"(["']?{GAP}[:=]{GAP})"#);
    [
        (
            format!(
                r"((?i-u:\b(?:proxy-)?authorization)){assigned}(?:(?i-u:bearer|basic|token|digest)[ \t]{{1,16}})?{value}"
            ),
            "${1}${2}[redacted]",
        ),
        (
            r"((?i-u:\bbearer))[ \t]{1,16}(?i-u:[A-Za-z0-9._~+/=-]{8,})".into(),
            "${1} [redacted]",
        ),
        (
            format!(
                r"((?i-u:key|token|secret|passw(?:or)?d[A-Za-z0-9_.-]{{0,64}})){assigned}{value}"
            ),
            "${1}${2}[redacted]",
        ),
        (format!(r"://([^{SPACE}/?#@]+)@"), ""),
        (r"(?-u:\bxox[a-z]-[A-Za-z0-9-]{10,})".into(), REDACTED),
        (r"(?-u:\bglpat-[A-Za-z0-9_-]{20,})".into(), REDACTED),
        (r"(?-u:\bnpm_[A-Za-z0-9]{36}\b)".into(), REDACTED),
        (r"(?-u:\bhf_[A-Za-z0-9]{30,}\b)".into(), REDACTED),
        (r"(?-u:\bsk-[A-Za-z0-9_-]{16,})".into(), REDACTED),
        (r"(?-u:\bxai-[A-Za-z0-9_-]{16,})".into(), REDACTED),
        (r"(?-u:\bAIza[0-9A-Za-z_-]{30,})".into(), REDACTED),
        (r"(?-u:\bgh[pousr]_[A-Za-z0-9]{20,})".into(), REDACTED),
        (r"(?-u:\bgithub_pat_[A-Za-z0-9_]{20,})".into(), REDACTED),
        (r"(?-u:\bAKIA[0-9A-Z]{16})".into(), REDACTED),
        (
            r"(?-u:\beyJ[A-Za-z0-9_-]{10,}(?:\.[A-Za-z0-9_-]*){0,2})".into(),
            REDACTED,
        ),
    ]
    .into_iter()
    .map(|(pattern, replacement): (String, _)| {
        let regex = Regex::new(&pattern).expect("a pattern of this list is valid");
        (regex, replacement)
    })
    .collect()
});

fn redact(text: &str) -> String {
    let mut text = redact_armor(text);
    for (regex, replacement) in RULES.iter() {
        let replaced = if replacement.is_empty() {
            regex.replace_all(&text, redact_user_info)
        } else {
            regex.replace_all(&text, *replacement)
        };
        text = replaced.into_owned();
    }
    text
}

/// URL user information, up to 256 UTF-16 code units. A longer run is not a credential.
fn redact_user_info(captures: &Captures<'_>) -> String {
    if captures[1].encode_utf16().count() <= 256 {
        format!("://{REDACTED}@")
    } else {
        captures[0].to_owned()
    }
}

static ARMOR: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new("-----BEGIN ([A-Z0-9 ]{1,64})-----").expect("the armor pattern is valid")
});

/// Removes PEM and PGP blocks. An incomplete block takes the rest of the text with it.
fn redact_armor(text: &str) -> String {
    let mut out = String::new();
    let mut cursor = 0;
    while let Some(captures) = ARMOR.captures_at(text, cursor) {
        let begin = captures.get_match();
        out.push_str(&text[cursor..begin.start()]);
        out.push_str(REDACTED);
        cursor = armor_end(text, begin.end(), &captures[1]);
    }
    out + &text[cursor..]
}

fn armor_end(text: &str, begin: usize, label: &str) -> usize {
    let rest = &text[begin..];
    let Some(mut rest) = rest.strip_prefix('\r').unwrap_or(rest).strip_prefix('\n') else {
        return text.len();
    };
    let end = format!("-----END {label}-----");
    let (mut headers, mut body) = (false, false);
    while !rest.is_empty() {
        let start = text.len() - rest.len();
        let (line, next) = rest.split_once('\n').unwrap_or((rest, ""));
        let line = line.strip_suffix('\r').unwrap_or(line);
        if !body {
            if line.is_empty() {
                (body, rest) = (true, next);
                continue;
            }
            if is_armor_header(line) {
                (headers, rest) = (true, next);
                continue;
            }
            // Headers end at a blank line. Without one the block is ambiguous.
            if headers {
                break;
            }
            body = true;
        }
        if line.starts_with(&end) {
            return start + end.len();
        }
        rest = next;
    }
    text.len()
}

fn is_armor_header(line: &str) -> bool {
    line.split_once(':').is_some_and(|(name, _)| {
        name.starts_with(|first: char| first.is_ascii_alphabetic())
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    })
}

fn truncate(text: String) -> String {
    let marker = |dropped: usize| format!("\u{2026}[truncated {dropped} bytes]");
    if text.len() <= MAX_BYTES {
        return text;
    }
    // The widest marker that this text can need. The final one is not wider.
    let room = MAX_BYTES - marker(text.len()).len();
    let kept = text.floor_char_boundary(room);
    // TypeScript passes the kept text through `TextDecoder`, which drops one leading U+FEFF.
    // It does not count as dropped, and a text that is not cut keeps it.
    let head = &text[..kept];
    let head = head.strip_prefix('\u{feff}').unwrap_or(head);
    format!("{head}{}", marker(text.len() - kept))
}
