//! Accounts in other systems, which tools and actions work with.
//!
//! The product signs in and keeps the credentials. The Host stores only the id of a connection, and
//! asks for the credential before every use, so that a connection that was taken back is worth
//! nothing for the next one.

use super::{Outcome, ToolError};
use crate::http::Failure;
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD_NO_PAD, URL_SAFE_NO_PAD};
use byok_kernel::TenantId;
use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;
use zeroize::Zeroizing;

const REDACTED: &str = "[redacted]";

/// The custody of the credentials of one other system.
#[async_trait]
pub trait Connector: Send + Sync {
    /// The credential of a connection as it is now. `None` when the tenant has no such connection,
    /// or not any more. One id is one account for ever: whoever signs in to another account gets
    /// another id.
    async fn credential(
        &self,
        tenant: &TenantId,
        connection: &str,
    ) -> Result<Option<Credential>, Unavailable>;
}

/// The credentials cannot be read now. It has no cause, because the text of one could hold a
/// secret that nobody here knows. The connector logs it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the credentials cannot be read now")]
pub struct Unavailable;

/// The secrets of one connection, by name.
pub struct Credential(Vec<(String, Zeroizing<String>)>);

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names = self.0.iter().map(|(name, _)| name);
        f.debug_list().entries(names).finish()
    }
}

impl Credential {
    /// Each secret as it is used, such as an access token. Only a secret that is named here is kept
    /// out of texts: as it is, escaped for JSON, Rust or a URL, and inside of base64.
    pub fn new(secrets: impl IntoIterator<Item = (String, String)>) -> Self {
        let secrets = secrets.into_iter();
        let mut secrets: Vec<_> = secrets
            .map(|(name, secret)| (name, Zeroizing::new(secret)))
            .collect();
        // A secret can be the start of another one.
        secrets.sort_by_key(|(_, secret)| std::cmp::Reverse(secret.len()));
        Self(secrets)
    }

    pub fn expose(&self, name: &str) -> Option<&str> {
        let found = self.0.iter().find(|(known, _)| known == name);
        found.map(|(_, secret)| secret.as_str())
    }

    /// The text without the secrets.
    pub fn hide(&self, text: String) -> String {
        let secrets = self.0.iter().filter(|(_, secret)| !secret.is_empty());
        secrets.fold(text, |text, (_, secret)| {
            let pieces = base64_pieces(secret);
            let pieces = pieces.iter().map(|piece| piece.as_str());
            let forms: Vec<_> = std::iter::once(secret.as_str()).chain(pieces).collect();
            hide_escaped(&text.replace(secret.as_str(), REDACTED), &forms)
        })
    }

    pub(super) fn hide_outcome(&self, outcome: Outcome) -> Outcome {
        match outcome {
            Outcome::Done { receipt } => Outcome::Done {
                receipt: self.hide(receipt),
            },
            Outcome::NotDone { why } => Outcome::NotDone {
                why: self.hide(why),
            },
            Outcome::Unknown { why } => Outcome::Unknown {
                why: self.hide(why),
            },
        }
    }

    pub(super) fn hide_answer(
        &self,
        answer: Result<String, ToolError>,
    ) -> Result<String, ToolError> {
        match answer {
            Ok(text) => Ok(self.hide(text)),
            Err(ToolError::Refused(why)) => Err(ToolError::Refused(self.hide(why))),
            Err(ToolError::Failed(failure)) => Err(ToolError::Failed(self.hide_failure(&*failure))),
        }
    }

    /// An HTTP client quotes the request in its errors, so only the text of all causes is kept.
    fn hide_failure(&self, failure: &(dyn Error + 'static)) -> Failure {
        let causes = std::iter::successors(Some(failure), |failure| (*failure).source());
        let causes: Vec<_> = causes.map(ToString::to_string).collect();
        self.hide(causes.join(": ")).into()
    }
}

/// Shorter pieces of base64 stand in ordinary text too.
const PIECE_MIN: usize = 8;

/// Every client escapes other characters, and some texts are escaped twice. So this compares
/// character by character, each as it is or in any escape, instead of listing the spellings.
fn hide_escaped(text: &str, secrets: &[&str]) -> String {
    let escaped = Escaped::new(text.as_bytes());
    let mut hidden = String::with_capacity(text.len());
    let mut at = 0;
    while let Some(first) = text[at..].chars().next() {
        let end = secrets.iter().find_map(|secret| escaped.end_of(secret, at));
        if let Some(end) = end {
            hidden += REDACTED;
            at = end;
        } else {
            hidden.push(first);
            at += first.len_utf8();
        }
    }
    hidden
}

/// A text from outside can be long and hold anything, so no part of it is read again for every
/// place at which the secret could start.
struct Escaped<'a> {
    text: &'a [u8],
    /// For every place the end of the backslashes that start there.
    after: Vec<usize>,
}

impl<'a> Escaped<'a> {
    fn new(text: &'a [u8]) -> Self {
        let mut after: Vec<_> = (0..=text.len()).collect();
        for at in (0..text.len()).rev() {
            if let Some(length) = backslash(&text[at..]) {
                after[at] = after[at + length];
            }
        }
        Self { text, after }
    }

    /// The end of the secret that starts at this place. Backslashes do not count on either side,
    /// because one level of escapes doubles them.
    fn end_of(&self, secret: &str, start: usize) -> Option<usize> {
        let mut secret = secret.chars().filter(|wanted| *wanted != '\\');
        // `%2525` can be one `%` that was escaped twice, or an escaped `%25`.
        let mut ends: BTreeSet<_> = self.ends_of(secret.next()?, start).collect();
        for wanted in secret {
            if ends.is_empty() {
                return None;
            }
            let next = ends.iter().flat_map(|at| self.ends_of(wanted, *at));
            ends = next.collect();
        }
        ends.pop_last()
    }

    /// Where one character of a secret can end, after its backslashes.
    fn ends_of(&self, wanted: char, at: usize) -> impl Iterator<Item = usize> {
        let at = self.after[at];
        let text = &self.text[at..];
        let mut raw = [0; 4];
        let raw = wanted.encode_utf8(&mut raw).as_bytes();
        let short = match wanted {
            ' ' => Some(b'+'),
            '\n' => Some(b'n'),
            '\r' => Some(b'r'),
            '\t' => Some(b't'),
            '\u{8}' => Some(b'b'),
            '\u{c}' => Some(b'f'),
            '\0' => Some(b'0'),
            _ => None,
        };
        let first = text.first().copied();
        let is_short = first.is_some() && first == short;
        // Most places end here, and a long text has many.
        let can_start = first == Some(raw[0]) || is_short || matches!(first, Some(b'%' | b'u'));
        let one = if can_start {
            [
                text.starts_with(raw).then_some(at + raw.len()),
                is_short.then_some(at + 1),
                percent(text, raw).map(|length| at + length),
                self.end_of_code(wanted, at),
            ]
        } else {
            [None; 4]
        };
        let levels = if wanted == '%' { levels(text) } else { 0 };
        let percents = (1..=levels).map(move |level| at + 1 + 2 * level);
        one.into_iter().flatten().chain(percents)
    }

    /// `\u001b` of JSON, which writes some characters as two codes, or `\u{1b}` of Rust.
    fn end_of_code(&self, wanted: char, at: usize) -> Option<usize> {
        if let Some(code) = self.text[at..].strip_prefix(b"u{") {
            let length = code.iter().take(7).position(|byte| *byte == b'}')?;
            return (hex(&code[..length])? == u32::from(wanted)).then_some(at + length + 3);
        }
        let mut units = [0; 2];
        let mut end = at;
        for unit in wanted.encode_utf16(&mut units) {
            let start = self.after[end];
            let code = self.text[start..].strip_prefix(b"u")?.get(..4)?;
            if hex(code)? != u32::from(*unit) {
                return None;
            }
            end = start + 5;
        }
        Some(end)
    }
}

/// A backslash as it is or in a URL. Some clients write it into JSON as `\u005c`.
fn backslash(text: &[u8]) -> Option<usize> {
    let length = if text.starts_with(b"\\") {
        1
    } else {
        percent(text, b"\\")?
    };
    let code = text[length..].get(..5);
    let is_code = code.is_some_and(|code| code.eq_ignore_ascii_case(b"u005c"));
    Some(if is_code { length + 5 } else { length })
}

/// The length of these bytes in a URL. Each further level of escapes puts one more `25` between
/// the `%` and the digits.
fn percent(text: &[u8], raw: &[u8]) -> Option<usize> {
    let mut length = 0;
    for byte in raw {
        let text = &text[length..];
        let start = 1 + 2 * levels(text);
        let digits = text.get(start..start + 2)?;
        if text[0] != b'%' || hex(digits)? != u32::from(*byte) {
            return None;
        }
        length += start + 2;
    }
    Some(length)
}

/// How often a `%` at the start of the text can have been escaped.
fn levels(text: &[u8]) -> usize {
    let codes = text.strip_prefix(b"%").unwrap_or_default();
    let codes = codes.as_chunks::<2>().0.iter();
    codes.take_while(|code| *code == b"25").count()
}

fn hex(digits: &[u8]) -> Option<u32> {
    let digits = std::str::from_utf8(digits).ok()?;
    u32::from_str_radix(digits, 16).ok()
}

/// What base64 makes of the secret wherever it stands in a longer text, such as the header
/// `Authorization: Basic`. The characters at both ends also hold bits of its neighbours, so they
/// are left out.
fn base64_pieces(secret: &str) -> Vec<Zeroizing<String>> {
    let mut pieces = Vec::new();
    for before in 0..3 {
        let mut bytes = Zeroizing::new(vec![0; before]);
        bytes.extend_from_slice(secret.as_bytes());
        let inside = (8 * before).div_ceil(6)..8 * bytes.len() / 6;
        if inside.len() < PIECE_MIN {
            continue;
        }
        for engine in [STANDARD_NO_PAD, URL_SAFE_NO_PAD] {
            let all = Zeroizing::new(engine.encode(&*bytes));
            let piece = Zeroizing::new(all[inside.clone()].to_owned());
            if !pieces.contains(&piece) {
                pieces.push(piece);
            }
        }
    }
    pieces
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "p\"a\\s\n+/ %é\u{1b}😀<k>";

    fn hide(text: &str) -> String {
        Credential::new([("key".into(), SECRET.into())]).hide(text.into())
    }

    #[test]
    fn a_secret_is_hidden_in_every_spelling() {
        let json = serde_json::to_string(SECRET).unwrap();
        let debug = format!("{SECRET:?}");
        let bytes = SECRET.bytes();
        let url: String = bytes.map(|byte| format!("%{byte:02X}")).collect();
        let form = "p%22a%5Cs%0A%2B%2F+%25%C3%A9%1B%F0%9F%98%80%3Ck%3E";
        for text in [
            SECRET.to_owned(),
            json.clone(),
            debug.clone(),
            // An error that quotes a body, and is printed itself.
            serde_json::to_string(&json).unwrap(),
            format!("{json:?}"),
            format!("{debug:?}"),
            // A client of another language escapes more of it.
            json.replace('<', "\\u003c").replace('é', "\\u00E9"),
            json.replace('😀', "\\ud83d\\uDE00"),
            json.replace("\\\\", "\\u005C"),
            serde_json::to_string(&json.replace('😀', "\\ud83d\\ude00")).unwrap(),
            url.clone(),
            url.to_lowercase(),
            // The query of a form, and the path of a URL.
            form.into(),
            "p%22a%5Cs%0A+/%20%25%C3%A9%1B%F0%9F%98%80%3Ck%3E".into(),
            // A URL that is a parameter of another URL, and of one more.
            form.replace('%', "%25"),
            form.replace('%', "%2525"),
        ] {
            let hidden = hide(&format!("é <{text}> \\n"));
            let hidden = hidden.replace(['"', '\\'], "");
            assert_eq!(hidden, format!("é <{REDACTED}> n"), "{text}");
        }
        for user in ["", "u", "me", "you", "user"] {
            let text = STANDARD_NO_PAD.encode(format!("{user}:{SECRET}@"));
            let hidden = hide(&format!("Basic {text}"));
            assert!(hidden.contains(REDACTED), "{hidden}");
            // At most a few bits of the first and the last byte are left.
            assert!(hidden.len() <= 6 + REDACTED.len() + 12, "{hidden}");
        }
        let credential = Credential::new([("key".into(), ">>>???>>>???".into())]);
        let text = STANDARD_NO_PAD.encode(">>>???>>>???");
        assert!(text.contains('+') && text.contains('/'));
        let url = text.replace('+', "%2B").replace('/', "%2f");
        let json = text.replace('/', "\\/").replace('+', "\\u002b");
        for text in [url.replace('%', "%25"), url, json] {
            assert_eq!(credential.hide(text.clone()), REDACTED, "{text}");
        }
        let other = r#"{"text":"pass\n","url":"/a%20b?c=%"}"#;
        assert_eq!(hide(other), other);
    }

    #[test]
    fn a_percent_sign_is_read_in_every_way() {
        let credential = Credential::new([("key".into(), "%25\"5C".into())]);
        for text in [r#"%25\"5C"#, "%2525%225C", "%252525%25225C"] {
            assert_eq!(credential.hide(text.into()), REDACTED, "{text}");
        }
        // The end of what stands before the secret can look like a part of it.
        let credential = Credential::new([("key".into(), "5C\"x".into())]);
        assert_eq!(credential.hide("%255C%22x".into()), "%25[redacted]");
    }

    /// An answer from outside must not hold the thread up. Quadratic work takes minutes here.
    #[test]
    fn long_escapes_take_linear_time() {
        let credential = Credential::new([("key".into(), "C%25u\"5C%".into())]);
        let start = std::time::Instant::now();
        for part in [
            "\\", "%5C", "\\u005c", "%255C", "%25", "25", "u{", "\\u{", "C%5C", "%",
        ] {
            let text = format!("C%{}", part.repeat(400_000 / part.len()));
            assert_eq!(credential.hide(text.clone()), text);
        }
        assert!(start.elapsed().as_secs() < 30, "{:?}", start.elapsed());
    }
}
