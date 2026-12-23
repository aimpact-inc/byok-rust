use super::text::{is_binary, shown};
use super::{Call, MAX_FILE, Stop, Workspace, file_path, lock};
use byok_platform::directory::{FileVersion, Kind};
use serde::Deserialize;
use serde_json::{Value, json};
use std::io::Read;

const MAX_EDITS: usize = 100;
/// How many places of an ambiguous text are told.
const TOLD: usize = 5;

pub(super) fn about() -> (String, Value, &'static [&'static str]) {
    (
        format!(
            "Change parts of a text file in the workspace. Each old_text must be in the file \
             exactly once, with the same spaces and line breaks, and the parts must not overlap. \
             All edits are compared with the file as it is now, not with the result of the edit \
             before. If one of them does not fit, nothing is changed. The file must be UTF-8 and \
             at most {} MB.",
            MAX_FILE >> 20
        ),
        json!({
            "path": { "type": "string", "description": "Relative to the workspace." },
            "edits": {
                "type": "array",
                "minItems": 1,
                "maxItems": MAX_EDITS,
                "items": {
                    "type": "object",
                    "properties": {
                        "old_text": { "type": "string", "minLength": 1 },
                        "new_text": { "type": "string" },
                    },
                    "required": ["old_text", "new_text"],
                    "additionalProperties": false,
                },
            },
        }),
        &["path", "edits"],
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Edit {
    path: String,
    edits: Vec<Replacement>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Replacement {
    old_text: String,
    new_text: String,
}

impl Call for Edit {
    fn run(self: Box<Self>, workspace: &Workspace, stop: &Stop) -> Result<String, String> {
        let path = file_path(&self.path)?;
        let _one_at_a_time = lock(&workspace.changes);
        let explain = |error| workspace.explain(&path, Kind::File, &error);
        let file = workspace.root.open_file(&path).map_err(explain)?;
        let seen = FileVersion::of(&file).map_err(explain)?;
        let mut bytes = Vec::new();
        file.take(MAX_FILE as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(explain)?;
        let name = shown(&path);
        if bytes.len() > MAX_FILE {
            return Err(format!("`{name}` is larger than {} MB.", MAX_FILE >> 20));
        }
        if is_binary(&bytes) {
            return Err(format!("`{name}` is a binary file."));
        }
        let text = String::from_utf8(bytes)
            .map_err(|_| format!("`{name}` is not UTF-8. Use run_command to change it."))?;
        let (new, lines) =
            apply(&text, &self.edits).map_err(|why| format!("{why} Nothing was changed."))?;
        if new.len() > MAX_FILE {
            return Err(format!(
                "The result would be larger than {} MB. Nothing was changed.",
                MAX_FILE >> 20
            ));
        }
        workspace.replace(&path, new.as_bytes(), Some(seen), stop)?;
        Ok(format!("Changed `{name}` at {}.", told(&lines)))
    }
}

/// Returns the new text and the old line of each edit.
fn apply(text: &str, edits: &[Replacement]) -> Result<(String, Vec<usize>), String> {
    if !(1..=MAX_EDITS).contains(&edits.len()) {
        return Err(format!("`edits` holds 1 to {MAX_EDITS} edits."));
    }
    // A model does not see which kind of line break a file has. Where every one is the same, it is
    // known which one is meant.
    let returns = text.matches("\r\n").count();
    let windows = returns > 0 && returns == text.matches('\n').count();
    let breaks = |text: &str| {
        if windows {
            text.replace("\r\n", "\n").replace('\n', "\r\n")
        } else {
            text.to_owned()
        }
    };
    let mut parts = Vec::new();
    for (number, edit) in (1..).zip(edits) {
        let old = breaks(&edit.old_text);
        let places = places(text, &old);
        let [at] = places[..] else {
            let lines: Vec<usize> = places.iter().map(|at| line(text, *at)).collect();
            return Err(if old.is_empty() {
                format!("Edit {number}: `old_text` is empty.")
            } else if lines.is_empty() {
                format!(
                    "Edit {number}: `old_text` is not in the file. Read the file again and copy \
                     the text exactly."
                )
            } else {
                format!(
                    "Edit {number}: `old_text` is in the file more than once, at {}. Add text \
                     around the one that is meant.",
                    told(&lines)
                )
            });
        };
        parts.push((at, at + old.len(), breaks(&edit.new_text), number));
    }
    parts.sort_unstable_by_key(|(start, ..)| *start);
    if let Some(pair) = parts.windows(2).find(|pair| pair[0].1 > pair[1].0) {
        return Err(format!(
            "Edits {} and {} overlap. Make one edit of them.",
            pair[0].3, pair[1].3
        ));
    }
    let (mut new, mut done, mut lines) = (String::new(), 0, Vec::new());
    for (start, end, replacement, _) in parts {
        new.push_str(&text[done..start]);
        new.push_str(&replacement);
        done = end;
        lines.push(line(text, start));
    }
    new.push_str(&text[done..]);
    if new == text {
        return Err("The edits do not change the file.".into());
    }
    Ok((new, lines))
}

/// Where `part` starts in `text`, also where one place overlaps the next. Stops when there are more
/// than can be told.
fn places(text: &str, part: &str) -> Vec<usize> {
    let mut places = Vec::new();
    let Some(first) = part.chars().next() else {
        return places;
    };
    let mut from = 0;
    while places.len() <= TOLD
        && let Some(at) = text[from..].find(part)
    {
        places.push(from + at);
        from += at + first.len_utf8();
    }
    places
}

fn line(text: &str, at: usize) -> usize {
    text[..at].matches('\n').count() + 1
}

fn told(lines: &[usize]) -> String {
    let mut told: Vec<String> = lines.iter().take(TOLD).map(ToString::to_string).collect();
    if lines.len() > TOLD {
        told.push("…".into());
    }
    format!("line {}", told.join(", "))
}

#[test]
fn an_edit_fits_exactly_once_or_changes_nothing() {
    let edit = |text: &str, edits: &[(&str, &str)]| {
        let edits: Vec<Replacement> = edits
            .iter()
            .map(|(old, new)| Replacement {
                old_text: (*old).into(),
                new_text: (*new).into(),
            })
            .collect();
        apply(text, &edits)
    };
    let changed = |text: &str, lines: &[usize]| Ok((text.to_owned(), lines.to_vec()));
    // Both are compared with the old text, in any order.
    assert_eq!(
        edit("one\ntwo\n", &[("two", "one"), ("one", "two")]),
        changed("two\none\n", &[1, 2])
    );
    // The line breaks of the file stay as they are.
    assert_eq!(
        edit("a\r\nb\r\nc", &[("a\nb", "x\ny\r\nz")]),
        changed("x\r\ny\r\nz\r\nc", &[1])
    );
    for (text, edits, why) in [
        ("a", &[("b", "c")][..], "not in the file"),
        ("a\na", &[("a", "c")], "more than once, at line 1, 2"),
        ("aaa", &[("aa", "c")], "more than once"),
        ("a\r\nb\nc", &[("a\nb", "c")], "not in the file"),
        ("abc", &[("ab", "x"), ("bc", "y")], "Edits 1 and 2 overlap"),
        ("abc", &[("a", "x"), ("z", "y")], "Edit 2"),
        ("a", &[("", "c")], "empty"),
        ("a", &[("a", "a")], "do not change"),
        ("a", &[], "1 to 100"),
    ] {
        let error = edit(text, edits).unwrap_err();
        assert!(error.contains(why), "{error}");
    }
}
