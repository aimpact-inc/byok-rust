//! Bytes of files and programs as text for a model.

use std::path::{MAIN_SEPARATOR_STR, Path};

/// A file with a NUL byte is binary, as Git and grep decide it. That includes UTF-16.
pub(super) fn is_binary(bytes: &[u8]) -> bool {
    bytes.contains(&0)
}

/// Every byte that is not UTF-8, and every NUL, becomes U+FFFD.
pub(super) fn lossy(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).replace('\0', "\u{fffd}")
}

/// Without a character that is cut off at the end.
pub(super) fn whole_end(bytes: &[u8]) -> &[u8] {
    for cut in 1..=bytes.len().min(3) {
        let at = bytes.len() - cut;
        let length = match bytes[at] {
            0x80..=0xbf => continue,
            0xc2..=0xdf => 2,
            0xe0..=0xef => 3,
            0xf0..=0xf4 => 4,
            _ => 1,
        };
        return if length > cut { &bytes[..at] } else { bytes };
    }
    bytes
}

/// Without a character whose start is cut off.
pub(super) fn whole_start(bytes: &[u8]) -> &[u8] {
    let cut = bytes
        .iter()
        .take(3)
        .take_while(|byte| matches!(byte, 0x80..=0xbf))
        .count();
    &bytes[cut..]
}

/// A path as the tools take it, on one line. A name that is not Unicode cannot be given back.
pub(super) fn shown(path: &Path) -> String {
    let path = path.to_string_lossy();
    let path = path.replace(MAIN_SEPARATOR_STR, "/");
    path.replace(char::is_control, "\u{fffd}")
}

/// Lines of results until there are enough.
pub(super) struct Lines {
    pub(super) text: String,
    count: usize,
    limit: usize,
    pub(super) full: bool,
}

impl Lines {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            text: String::new(),
            count: 0,
            limit,
            full: false,
        }
    }

    /// Returns whether it was taken.
    pub(super) fn push(&mut self, line: &str) -> bool {
        if self.count == self.limit || self.text.len() + line.len() >= super::MAX_OUTPUT {
            self.full = true;
            return false;
        }
        self.text.push_str(line);
        self.text.push('\n');
        self.count += 1;
        true
    }

    pub(super) fn is_empty(&self) -> bool {
        self.count == 0
    }
}

/// Adds what the model has to know about `text`, apart from it.
pub(super) fn with_notes(mut text: String, notes: &[String]) -> String {
    for note in notes {
        if !text.is_empty() {
            let line_ends = if text.ends_with('\n') { "\n" } else { "\n\n" };
            text.push_str(line_ends);
        }
        text.push('[');
        text.push_str(note);
        text.push(']');
    }
    text
}

#[test]
fn a_cut_keeps_whole_characters() {
    let text = "aé中😀".as_bytes();
    for at in 0..=text.len() {
        let (start, end) = (whole_end(&text[..at]), whole_start(&text[at..]));
        assert!(std::str::from_utf8(start).is_ok() && std::str::from_utf8(end).is_ok());
        assert!(text.len() - start.len() - end.len() <= 4);
    }
    // What is no character stays, so that it can be told.
    assert_eq!(whole_end(b"a\xff"), b"a\xff");
}
