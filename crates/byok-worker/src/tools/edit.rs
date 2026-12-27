//! Replaces exact text. What a model often gets wrong is forgiven: trailing white space, and
//! quotes, dashes and spaces that look alike.

use super::files::{Failure, code};
use super::text::{is_space, size};
use super::{Answer, Call, MAX_FILE, Session, Stop, lock};
use byok_platform::directory::FileVersion;
use serde::Deserialize;
use std::borrow::Cow;
use std::io::{self, ErrorKind, Read};
use std::ops::Range;
use unicode_normalization::UnicodeNormalization;

#[derive(Deserialize)]
pub(super) struct Edit {
    path: String,
    edits: Vec<Replace>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Replace {
    old_text: String,
    new_text: String,
}

impl Call for Edit {
    fn run(self: Box<Self>, session: &Session, stop: &Stop) -> Result<Answer, String> {
        let Self { path: given, edits } = &*self;
        if edits.is_empty() {
            return Err(
                "Edit tool input is invalid. edits must contain at least one replacement.".into(),
            );
        }
        let path = session.files.resolve(given)?;
        let failed = |error: Failure| match &error {
            Failure::Io(io) if io.kind() != ErrorKind::IsADirectory => {
                let why = match code(io) {
                    Some((code, _)) => format!("Error code: {code}"),
                    None => io.to_string(),
                };
                format!("Could not edit file: {given}. {why}.")
            }
            Failure::Io(_) | Failure::Denied(..) | Failure::Changed => {
                error.text("edit", given, "read", None)
            }
        };
        let broken = |error: io::Error| failed(error.into());
        let _one_at_a_time = lock(&session.changes);
        stop.check()?;
        let target = session.files.target(&path).map_err(failed)?;
        let file = target.open().map_err(failed)?;
        let seen = FileVersion::of(&file).map_err(broken)?;
        let mut bytes = Vec::new();
        let mut start = file.take(MAX_FILE as u64 + 1);
        start.read_to_end(&mut bytes).map_err(broken)?;
        if bytes.len() > MAX_FILE {
            let most = size(MAX_FILE);
            return Err(format!(
                "Could not edit file: {given}. It is larger than {most}."
            ));
        }
        let old = String::from_utf8(bytes).map_err(|_| {
            format!(
                "Could not edit file: {given}. It is not UTF-8 text, and an edit would damage it."
            )
        })?;
        let new = edited(&old, edits, given)?;
        stop.check()?;
        let replaced = target.replace(new.as_bytes(), Some(seen));
        replaced.map_err(failed)?;
        let count = edits.len();
        Ok(format!("Successfully replaced {count} block(s) in {given}.").into())
    }
}

/// With `\n` at the end of every line.
fn unix_lines(text: &str) -> Cow<'_, str> {
    if text.contains('\r') {
        text.replace("\r\n", "\n").replace('\r', "\n").into()
    } else {
        text.into()
    }
}

/// The text without the differences that are forgiven.
fn simplified(text: &str) -> String {
    let text: String = text.nfkc().collect();
    let lines: Vec<&str> = text
        .split('\n')
        .map(|line| line.trim_end_matches(is_space))
        .collect();
    let simple = |c| match c {
        '\u{2018}'..='\u{201b}' => '\'',
        '\u{201c}'..='\u{201f}' => '"',
        '\u{2010}'..='\u{2015}' | '\u{2212}' => '-',
        '\u{a0}' | '\u{2002}'..='\u{200a}' | '\u{202f}' | '\u{205f}' | '\u{3000}' => ' ',
        other => other,
    };
    lines.join("\n").chars().map(simple).collect()
}

/// How often `part` is in `text`, as JavaScript splits it.
fn occurrences(text: &str, part: &str) -> usize {
    if part.is_empty() {
        text.encode_utf16().count().saturating_sub(1)
    } else {
        text.matches(part).count()
    }
}

struct Found {
    /// The number of the edit, for messages.
    edit: usize,
    at: Range<usize>,
    new: String,
}

/// All edits are matched with the text as it was before any of them. If one of them only matches the
/// simplified text, all are matched with that, and the lines that they touch are written simplified.
/// Every other line keeps its bytes, with its line ending.
fn edited(text: &str, edits: &[Replace], path: &str) -> Result<String, String> {
    let (mark, text) = match text.strip_prefix('\u{feff}') {
        Some(rest) => ("\u{feff}", rest),
        None => ("", text),
    };
    let one = edits.len() == 1;
    let edits: Vec<_> = edits
        .iter()
        .map(|edit| (unix_lines(&edit.old_text), unix_lines(&edit.new_text)))
        .collect();
    if let Some(index) = edits.iter().position(|(old, _)| old.is_empty()) {
        let edit = if one {
            "oldText".into()
        } else {
            format!("edits[{index}].oldText")
        };
        return Err(format!("{edit} must not be empty in {path}."));
    }
    let content = unix_lines(text);
    let simple = simplified(&content);
    let forgiven = edits
        .iter()
        .any(|(old, _)| !content.contains(&**old) && simple.contains(&simplified(old)));
    let base = if forgiven { &simple } else { &*content };

    let mut found = Vec::new();
    for (index, (old, new)) in edits.iter().enumerate() {
        let simple_old = simplified(old);
        let exact = base.find(&**old).map(|at| at..at + old.len());
        let same = || base.find(&simple_old).map(|at| at..at + simple_old.len());
        let Some(at) = exact.or_else(same) else {
            let (what, text) = if one {
                ("the exact text".into(), "old text")
            } else {
                (format!("edits[{index}]"), "oldText")
            };
            return Err(format!(
                "Could not find {what} in {path}. The {text} must match exactly including all \
                 whitespace and newlines."
            ));
        };
        let count = occurrences(&simple, &simple_old);
        if count > 1 {
            let (what, text) = if one {
                ("the text".into(), "The text")
            } else {
                (format!("edits[{index}]"), "Each oldText")
            };
            return Err(format!(
                "Found {count} occurrences of {what} in {path}. {text} must be unique. Please \
                 provide more context to make it unique."
            ));
        }
        found.push(Found {
            edit: index,
            at,
            new: new.to_string(),
        });
    }
    found.sort_by_key(|found| found.at.start);
    if let Some([a, b]) = found.array_windows().find(|[a, b]| a.at.end > b.at.start) {
        return Err(format!(
            "edits[{}] and edits[{}] overlap in {path}. Merge them into one edit or target \
             disjoint regions.",
            a.edit, b.edit
        ));
    }
    if forgiven {
        found = whole_lines(&content, base, &found)
            .ok_or_else(|| format!("Could not map the edits to the lines of {path}."))?;
    }
    let new = spliced(text, &found);
    if unix_lines(&new) == content {
        return Err(if one {
            format!(
                "No changes made to {path}. The replacement produced identical content. This might \
                 indicate an issue with special characters or the text not existing as expected."
            )
        } else {
            format!("No changes made to {path}. The replacements produced identical content.")
        });
    }
    Ok(format!("{mark}{new}"))
}

fn line_ranges(text: &str) -> Vec<Range<usize>> {
    let mut at = 0;
    text.split_inclusive('\n')
        .map(|line| {
            let start = at;
            at += line.len();
            start..at
        })
        .collect()
}

/// Turns what was found in the simplified text into replacements of whole lines of the content.
fn whole_lines(content: &str, simple: &str, found: &[Found]) -> Option<Vec<Found>> {
    let (lines, simple_lines) = (line_ranges(content), line_ranges(simple));
    if lines.len() != simple_lines.len() {
        return None;
    }
    let mut groups: Vec<(Range<usize>, Vec<&Found>)> = Vec::new();
    for one in found {
        let first = simple_lines
            .iter()
            .position(|line| line.contains(&one.at.start))?;
        let last = simple_lines
            .iter()
            .position(|line| line.end >= one.at.end)?;
        let last = last.max(first);
        match groups.last_mut() {
            Some((touched, group)) if first < touched.end => {
                touched.end = touched.end.max(last + 1);
                group.push(one);
            }
            _ => groups.push((first..last + 1, vec![one])),
        }
    }
    let widened = groups.into_iter().map(|(touched, group)| {
        let last = touched.end - 1;
        let (mut new, mut at) = (String::new(), simple_lines[touched.start].start);
        for one in &group {
            new.push_str(&simple[at..one.at.start]);
            new.push_str(&one.new);
            at = one.at.end;
        }
        new.push_str(&simple[at..simple_lines[last].end]);
        Found {
            edit: group[0].edit,
            at: lines[touched.start].start..lines[last].end,
            new,
        }
    });
    Some(widened.collect())
}

/// Puts the replacements, which were found with `\n` line endings, into the text as it is. Each gets
/// the line ending of the line where it starts.
fn spliced(text: &str, found: &[Found]) -> String {
    // The place of the n-th `\r\n`, counted from 0, is n lower where it is a `\n`.
    let mut pairs = text
        .match_indices("\r\n")
        .map(|(at, _)| at)
        .enumerate()
        .peekable();
    let mut before = 0;
    let mut original = |place: usize| {
        while pairs.next_if(|(index, at)| at - index < place).is_some() {
            before += 1;
        }
        place + before
    };
    let mut result = String::with_capacity(text.len());
    let mut add = |part: &str| {
        // A lone `\r` must not become one line ending with the `\n` that comes after it now.
        if result.ends_with('\r') && part.starts_with('\n') {
            result.push('\n');
        }
        result.push_str(part);
    };
    let mut at = 0;
    for one in found {
        let start = original(one.at.start);
        add(&text[at..start]);
        add(&one.new.replace('\n', line_ending(text, start)));
        at = original(one.at.end);
    }
    add(&text[at..]);
    result
}

/// A lone `\r` only counts in a file that has no `\n`.
fn line_ending(text: &str, at: usize) -> &'static str {
    let after = text[at..].find('\n').map(|found| at + found);
    match after.or_else(|| text[..at].rfind('\n')) {
        Some(end) if text[..end].ends_with('\r') => "\r\n",
        Some(_) => "\n",
        None if text.contains('\r') => "\r",
        None => "\n",
    }
}

#[cfg(test)]
mod hashline;
