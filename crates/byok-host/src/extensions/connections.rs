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

    fn hide(&self, text: String) -> String {
        let secrets = self.0.iter().filter(|(_, secret)| !secret.is_empty());
        secrets.fold(text, |text, (_, secret)| {
            let mut text = hide_escaped(&text.replace(secret.as_str(), REDACTED), secret);
            for piece in base64_pieces(secret) {
                text = text.replace(piece.as_str(), REDACTED);
            }
            text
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
fn hide_escaped(text: &str, secret: &str) -> String {
    let mut hidden = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(first) = rest.chars().next() {
        if let Some(length) = spelled(rest.as_bytes(), secret) {
            hidden += REDACTED;
            rest = &rest[length..];
        } else {
            hidden.push(first);
            rest = &rest[first.len_utf8()..];
        }
    }
    hidden
}

/// The length of the secret at the start of the text. Backslashes do not count on either side,
/// because one level of escapes doubles them.
fn spelled(text: &[u8], secret: &str) -> Option<usize> {
    let mut at = 0;
    for wanted in secret.chars().filter(|wanted| *wanted != '\\') {
        while let Some(length) = backslash(&text[at..]) {
            at += length;
        }
        at += character(&text[at..], wanted)?;
    }
    (at > 0).then_some(at)
}

fn backslash(text: &[u8]) -> Option<usize> {
    if text.starts_with(b"\\") {
        return Some(1);
    }
    percent(text, b"\\")
}

/// The length of one character of a secret, after its backslashes.
fn character(text: &[u8], wanted: char) -> Option<usize> {
    let mut raw = [0; 4];
    let raw = wanted.encode_utf8(&mut raw).as_bytes();
    if let Some(length) = percent(text, raw) {
        return Some(length);
    }
    if text.starts_with(raw) {
        return Some(raw.len());
    }
    let short = match wanted {
        ' ' => b'+',
        '\n' => b'n',
        '\r' => b'r',
        '\t' => b't',
        '\u{8}' => b'b',
        '\u{c}' => b'f',
        '\0' => b'0',
        _ => b'u',
    };
    if short != b'u' && text.first() == Some(&short) {
        return Some(1);
    }
    // `\u001b` of JSON or `\u{1b}` of Rust.
    let code = text.strip_prefix(b"u")?;
    let (digits, length) = match code.strip_prefix(b"{") {
        Some(code) => {
            let end = code.iter().position(|byte| *byte == b'}')?;
            (&code[..end], end + 3)
        }
        None => (code.get(..4)?, 5),
    };
    (hex(digits)? == u32::from(wanted)).then_some(length)
}

/// The length of these bytes in a URL.
fn percent(text: &[u8], raw: &[u8]) -> Option<usize> {
    let mut codes = text.as_chunks::<3>().0.iter();
    let is_same = raw.iter().all(|byte| {
        let code = codes.next();
        let digits = code.and_then(|code| code.strip_prefix(b"%"));
        digits.and_then(hex) == Some(u32::from(*byte))
    });
    is_same.then_some(3 * raw.len())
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
            pieces.push(Zeroizing::new(all[inside.clone()].to_owned()));
        }
    }
    pieces
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "p\"a\\s\n+/ %é\u{1b}<k>";

    fn hide(text: &str) -> String {
        Credential::new([("key".into(), SECRET.into())]).hide(text.into())
    }

    #[test]
    fn a_secret_is_hidden_in_every_spelling() {
        let json = serde_json::to_string(SECRET).unwrap();
        let debug = format!("{SECRET:?}");
        let bytes = SECRET.bytes();
        let url: String = bytes.map(|byte| format!("%{byte:02X}")).collect();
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
            url.clone(),
            url.to_lowercase(),
            // The query of a form, and the path of a URL.
            "p%22a%5Cs%0A%2B%2F+%25%C3%A9%1B%3Ck%3E".into(),
            "p%22a%5Cs%0A+/%20%25%C3%A9%1B%3Ck%3E".into(),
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
        let other = r#"{"text":"pass\n","url":"/a%20b?c=%"}"#;
        assert_eq!(hide(other), other);
    }
}
