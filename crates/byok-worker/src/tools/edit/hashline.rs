//! Offline comparison of range edits against the existing exact and simplified matcher.

use super::{Replace, edited};
use crate::tools::files::{By, Files, Target};
use byok_platform::directory::FileVersion;
use byok_runtime::FileRoot;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::io::Read;
use std::ops::RangeInclusive;
use std::time::Instant;

struct RangeEdit {
    lines: RangeInclusive<usize>,
    digest: [u8; 32],
    replacement: String,
}

fn range(text: &str, lines: &RangeInclusive<usize>) -> Option<std::ops::Range<usize>> {
    if lines.is_empty() || *lines.start() == 0 {
        return None;
    }
    let mut offsets = std::iter::once(0).chain(text.match_indices('\n').map(|(at, _)| at + 1));
    let start = offsets.nth(lines.start() - 1)?;
    if start == text.len() {
        return None;
    }
    let (mut n, mut end) = (*lines.start(), offsets.next());
    while n < *lines.end() {
        if end? == text.len() {
            return None;
        }
        n += 1;
        end = offsets.next();
    }
    Some(start..end.unwrap_or(text.len()))
}

impl RangeEdit {
    fn from_read(text: &str, lines: RangeInclusive<usize>, replacement: &str) -> Self {
        let digest = Sha256::digest(text[range(text, &lines).unwrap()].as_bytes()).into();
        Self {
            lines,
            digest,
            replacement: replacement.to_owned(),
        }
    }

    fn replacement(&self, text: &str) -> Option<String> {
        let span = range(text, &self.lines)?;
        let seen: [u8; 32] = Sha256::digest(text[span.clone()].as_bytes()).into();
        if seen != self.digest {
            return None;
        }
        let mut edited = text.to_owned();
        edited.replace_range(span, &self.replacement);
        Some(edited)
    }

    // The file version covers the interval between this re-read and replace. The digest covers
    // the range originally shown to the model, including line endings and all whitespace.
    fn apply(&self, target: &Target) -> Option<()> {
        let mut file = target.open().ok()?;
        let seen = FileVersion::of(&file).ok()?;
        let mut text = String::new();
        file.read_to_string(&mut text).ok()?;
        let replacement = self.replacement(&text)?;
        target.replace(replacement.as_bytes(), Some(seen)).ok()
    }
}

fn endpoint_only_matches(read: &str, live: &str) -> bool {
    let endpoints = |text: &str| {
        let mut lines = text.lines();
        let normalize = |line: &str| {
            line.chars()
                .filter(|ch| !ch.is_whitespace())
                .collect::<String>()
        };
        (
            lines.next().map(normalize),
            lines.next_back().map(normalize),
        )
    };
    endpoints(read) == endpoints(live)
}

#[test]
fn a_whole_range_edit_detects_changes_before_the_edit_and_at_commit() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let file = root.join("sample");
    let scope = [FileRoot {
        path: root.clone(),
        writable: true,
    }];
    let files = Files::new(root, &Default::default(), Some((By::Task, &scope))).unwrap();
    let target = files.target(&file).unwrap();
    let original = "first\nsecond\nlast\n";
    let candidate = RangeEdit::from_read(original, 1..=3, "replacement\n");

    for concurrent in ["first\nchanged interior\nlast\n", "first \nsecond\nlast\n"] {
        std::fs::write(&file, concurrent).unwrap();
        assert!(endpoint_only_matches(original, concurrent));
        assert!(candidate.apply(&target).is_none());
        assert_eq!(std::fs::read_to_string(&file).unwrap(), concurrent);
    }
    std::fs::write(&file, original).unwrap();
    let seen = FileVersion::of(&target.open().unwrap()).unwrap();
    let replacement = candidate.replacement(original).unwrap();
    std::fs::write(&file, "different file length\n").unwrap();
    assert!(target.replace(replacement.as_bytes(), Some(seen)).is_err());
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        "different file length\n"
    );
    std::fs::write(&file, original).unwrap();
    assert!(candidate.apply(&target).is_some());
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "replacement\n");
}

#[test]
fn compare_whole_range_edit_cost_and_failures() {
    for lines in [3, 30, 300] {
        let old: String = (1..=lines)
            .map(|n| format!("let value_{n:03} = {n:03};\n"))
            .collect();
        let whitespace = old.replacen(";\n", ";  \n", 1);
        let interior = old.replacen("value_002", "other_002", 1);
        let ambiguous = old.repeat(2);
        let replace = "let value = 0;\n";
        let candidate = RangeEdit::from_read(&old, 1..=lines, replace);
        let exact =
            json!({"path":"sample","edits":[{"oldText":old,"newText":replace}]}).to_string();
        let hashed = json!({"path":"sample","firstLine":1,"lastLine":lines,"rangeDigest":base16ct::lower::encode_string(&candidate.digest),"newText":replace}).to_string();
        let began = Instant::now();
        let mut baseline = Vec::new();
        for (input, expected) in [
            (&old, true),
            (&whitespace, true),
            (&interior, false),
            (&ambiguous, false),
        ] {
            let result = edited(
                input,
                &[Replace {
                    old_text: old.clone(),
                    new_text: replace.into(),
                }],
                "sample",
            )
            .is_ok();
            assert_eq!(result, expected);
            baseline.push(result);
        }
        let baseline_ns = began.elapsed().as_nanos();
        let began = Instant::now();
        let mut selected = Vec::new();
        for (input, expected) in [
            (&old, true),
            (&whitespace, false),
            (&interior, false),
            (&ambiguous, true),
        ] {
            let result = candidate.replacement(input).is_some();
            assert_eq!(result, expected);
            selected.push(result);
        }
        eprintln!(
            "lines={lines} baseline_bytes={} range_bytes={} estimate_tokens={}/{} baseline={baseline:?} range={selected:?} baseline_ns={baseline_ns} range_ns={}",
            exact.len(),
            hashed.len(),
            exact.len().div_ceil(4),
            hashed.len().div_ceil(4),
            began.elapsed().as_nanos()
        );
    }
}
