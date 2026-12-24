//! Text for a model, cut as Pi cuts it.

pub(crate) const MAX_LINES: usize = 2000;
pub(crate) const MAX_BYTES: usize = 50 * 1024;

/// Turns bytes into text piece by piece. Every byte that is not UTF-8 becomes U+FFFD.
#[derive(Default)]
pub(super) struct Decoder(Vec<u8>);

impl Decoder {
    /// Keeps a character that is not complete for the next piece.
    pub(super) fn push(&mut self, bytes: &[u8]) -> String {
        self.0.extend_from_slice(bytes);
        let mut text = String::with_capacity(self.0.len());
        let mut rest = self.0.as_slice();
        while !rest.is_empty() {
            let Err(error) = std::str::from_utf8(rest).map(|valid| text.push_str(valid)) else {
                rest = &[];
                break;
            };
            let (valid, broken) = rest.split_at(error.valid_up_to());
            text.push_str(&String::from_utf8_lossy(valid));
            rest = broken;
            let Some(length) = error.error_len() else {
                break;
            };
            text.push(char::REPLACEMENT_CHARACTER);
            rest = &rest[length..];
        }
        self.0 = rest.to_vec();
        text
    }

    pub(super) fn finish(&mut self) -> &'static str {
        if std::mem::take(&mut self.0).is_empty() {
            ""
        } else {
            "\u{fffd}"
        }
    }
}

/// What JavaScript takes for white space.
pub(super) fn is_space(c: char) -> bool {
    c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}')
}

pub(crate) fn size(bytes: usize) -> String {
    let kilobytes = bytes as f64 / 1024.0;
    if bytes < 1024 {
        format!("{bytes}B")
    } else if bytes < 1024 * 1024 {
        format!("{kilobytes:.1}KB")
    } else {
        format!("{:.1}MB", kilobytes / 1024.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Limit {
    Lines,
    Bytes,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Cut<'a> {
    pub(crate) text: &'a str,
    pub(crate) lines: usize,
    /// What was reached, or `None` if the text is whole.
    pub(crate) by: Option<Limit>,
    /// The only line is longer than the limit. It is empty at the start of a text, and its end is
    /// kept at the end of one.
    pub(crate) broken: bool,
}

fn whole(text: &str) -> Option<Cut<'_>> {
    let lines = text.lines().count();
    (lines <= MAX_LINES && text.len() <= MAX_BYTES).then_some(Cut {
        text,
        lines,
        by: None,
        broken: false,
    })
}

/// The start of a text, in whole lines.
pub(crate) fn head(text: &str) -> Cut<'_> {
    if let Some(whole) = whole(text) {
        return whole;
    }
    let (mut lines, mut end) = (0, 0);
    let mut next = 0;
    let mut by = Limit::Lines;
    for line in text.split_terminator('\n').take(MAX_LINES) {
        if next + line.len() > MAX_BYTES {
            by = Limit::Bytes;
            break;
        }
        lines += 1;
        end = next + line.len();
        next = end + 1;
    }
    Cut {
        text: &text[..end],
        lines,
        by: Some(by),
        broken: lines == 0,
    }
}

/// The end of a text, in whole lines. If the last line that is not blank does not fit, it is the
/// end of that line.
pub(super) fn tail(text: &str) -> Cut<'_> {
    if let Some(whole) = whole(text) {
        return whole;
    }
    let text = text.strip_suffix('\n').unwrap_or(text);
    let (mut lines, mut start) = (0, text.len());
    let mut only_blank = true;
    let mut broken = false;
    let mut by = Limit::Lines;
    while lines < MAX_LINES && (lines == 0 || start > 0) {
        let end = if lines == 0 { start } else { start - 1 };
        let at = text[..end].rfind('\n').map_or(0, |newline| newline + 1);
        if text.len() - at > MAX_BYTES {
            by = Limit::Bytes;
            let blank = text[at..end].chars().all(is_space);
            if lines == 0 || (only_blank && !blank && text.len() - end < MAX_BYTES) {
                start = text.ceil_char_boundary(text.len() - MAX_BYTES);
                lines += 1;
                broken = true;
            }
            break;
        }
        only_blank &= text[at..end].chars().all(is_space);
        lines += 1;
        start = at;
    }
    Cut {
        text: &text[start..],
        lines,
        by: Some(by),
        broken,
    }
}

#[test]
fn a_character_can_arrive_in_pieces() {
    let bytes = b"a\xc3\xa9\xe4\xb8\xad\xff\xf0\x9f\x98\x80\xe4\xb8";
    for size in 1..=bytes.len() {
        let mut decoder = Decoder::default();
        let mut text: String = bytes
            .chunks(size)
            .map(|piece| decoder.push(piece))
            .collect();
        text.push_str(decoder.finish());
        assert_eq!(text, String::from_utf8_lossy(bytes));
    }
}
