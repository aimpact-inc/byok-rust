//! `list_files` and `search_files`.

use super::text::{Lines, is_binary, lossy, shown, whole_end, whole_start, with_notes};
use super::{Call, MAX_FILE, MAX_OUTPUT, Stop, Workspace, relative};
use byok_platform::directory::{Directory, Kind};
use regex::Regex;
use regex::bytes::RegexBuilder;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::ffi::OsString;
use std::io::{self, Read};
use std::path::Path;

const MAX_RESULTS: usize = 2000;
const DEFAULT_LIST: usize = 500;
const DEFAULT_SEARCH: usize = 200;
/// How many names one call looks at.
const MAX_NAMES: usize = 100_000;
/// How much of a line with a match is told.
const MAX_LINE: usize = 500;

const GLOB: &str = "Supports `*`, `**`, `?` and `{a,b}`. With a `/` it is compared with the whole \
                    path relative to `path`, otherwise with the name.";

pub(super) fn list_about() -> (String, Value, &'static [&'static str]) {
    (
        format!(
            "List a directory of the workspace, or find files below it by name. Without `pattern` \
             it returns what the directory holds. With `pattern` it looks at every file below the \
             directory, except in `.git`, and also in what Git ignores, such as `node_modules`. \
             Every path is relative to the workspace. A directory ends in `/`. Links are shown and \
             not followed. Looks at {MAX_NAMES} names at most."
        ),
        json!({
            "path": {
                "type": "string",
                "description": "A directory, relative to the workspace. The default is the workspace.",
            },
            "pattern": { "type": "string", "description": GLOB },
            "limit": {
                "type": "integer",
                "minimum": 1,
                "maximum": MAX_RESULTS,
                "description": format!("The default is {DEFAULT_LIST}."),
            },
        }),
        &[],
    )
}

pub(super) fn search_about() -> (String, Value, &'static [&'static str]) {
    (
        format!(
            "Search the text files of the workspace for lines that match a regular expression. \
             Returns `path:line:text`, with paths relative to the workspace. Looks at every file \
             below `path`, except in `.git`, and also in what Git ignores, such as `node_modules`, \
             so narrow it with `path` or `files`. Skips binary files, files over {} MB and links. \
             Looks at {MAX_NAMES} names at most.",
            MAX_FILE >> 20
        ),
        json!({
            "pattern": {
                "type": "string",
                "description": "In the syntax of the Rust crate `regex`, which has no look-around \
                                and no backreferences. It is compared with one line at a time.",
            },
            "path": {
                "type": "string",
                "description": "A file or a directory, relative to the workspace. The default is \
                                the workspace.",
            },
            "files": {
                "type": "string",
                "description": format!("Below a directory, only files that match this pattern. {GLOB}"),
            },
            "literal": { "type": "boolean", "description": "`pattern` is plain text." },
            "ignore_case": { "type": "boolean" },
            "limit": {
                "type": "integer",
                "minimum": 1,
                "maximum": MAX_RESULTS,
                "description": format!("The default is {DEFAULT_SEARCH}."),
            },
        }),
        &["pattern"],
    )
}

fn limit(given: Option<usize>, default: usize) -> Result<usize, String> {
    let limit = given.unwrap_or(default);
    if (1..=MAX_RESULTS).contains(&limit) {
        Ok(limit)
    } else {
        Err(format!("`limit` is 1 to {MAX_RESULTS}."))
    }
}

struct Glob {
    regex: Regex,
    whole_path: bool,
}

impl Glob {
    fn new(pattern: &str) -> Result<Self, String> {
        let mut regex = String::from("(?s)^(?:");
        let (mut rest, mut open) = (pattern, false);
        while let Some(next) = rest.chars().next() {
            let (length, part): (usize, String) = match next {
                '*' if rest.starts_with("**/") => (3, "(?:[^/]+/)*".into()),
                '*' if rest.starts_with("**") => (2, ".*".into()),
                '*' => (1, "[^/]*".into()),
                '?' => (1, "[^/]".into()),
                '{' if !open => (1, "(?:".into()),
                ',' if open => (1, "|".into()),
                '}' if open => (1, ")".into()),
                '[' | ']' | '{' | '}' | '\\' => {
                    return Err(format!("`{next}` is not possible in this pattern. {GLOB}"));
                }
                _ => (next.len_utf8(), regex::escape(&rest[..next.len_utf8()])),
            };
            match next {
                '{' => open = true,
                '}' => open = false,
                _ => {}
            }
            regex.push_str(&part);
            rest = &rest[length..];
        }
        regex.push_str(")$");
        if open {
            return Err(format!("A `}}` is missing in the pattern. {GLOB}"));
        }
        Ok(Self {
            regex: Regex::new(&regex).map_err(|_| "The pattern is too large.")?,
            whole_path: pattern.contains('/'),
        })
    }

    fn matches(&self, from: &Path, path: &Path) -> bool {
        let compared = if self.whole_path {
            path.strip_prefix(from).unwrap_or(path)
        } else {
            path.file_name().map(Path::new).unwrap_or(path)
        };
        self.regex.is_match(&shown(compared))
    }
}

/// Visits what is below a directory, the names near it first. No handle is kept while something
/// else is visited, and every directory is opened from the root again, so one that was replaced by
/// a link is left out.
struct Walk<'a> {
    root: &'a Directory,
    stop: &'a Stop,
    deep: bool,
    names: usize,
    unread: usize,
}

impl Walk<'_> {
    /// `visit` returns whether it wants more. Returns an error only for the first directory.
    fn below(
        &mut self,
        start: &Path,
        mut visit: impl FnMut(&Path, Kind) -> bool,
    ) -> io::Result<()> {
        let mut waiting = VecDeque::from([start.to_owned()]);
        while let Some(directory) = waiting.pop_front() {
            let mut names = Vec::new();
            match self.read(&directory, &mut names) {
                Ok(()) => {}
                Err(error) if directory == start => return Err(error),
                Err(_) => self.unread += 1,
            }
            names.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            for (name, kind) in names {
                if self.stop.why().is_some() {
                    return Ok(());
                }
                if self.deep && name.eq_ignore_ascii_case(".git") {
                    continue;
                }
                let path = directory.join(name);
                if !visit(&path, kind) {
                    return Ok(());
                }
                if self.deep && kind == Kind::Directory {
                    waiting.push_back(path);
                }
            }
        }
        Ok(())
    }

    fn read(&mut self, path: &Path, names: &mut Vec<(OsString, Kind)>) -> io::Result<()> {
        for entry in self.root.open_dir(path)?.entries()? {
            if self.names == MAX_NAMES || self.stop.why().is_some() {
                break;
            }
            let entry = entry?;
            self.names += 1;
            names.push((entry.name, entry.kind));
        }
        Ok(())
    }

    fn notes(&self, results: &Lines, notes: &mut Vec<String>) {
        if results.full {
            notes.push("There is more. Narrow the path or the pattern to see it.".into());
        } else if let Some(why) = self.stop.why() {
            notes.push(format!("{why}, so this is not complete. Narrow the path."));
        } else if self.names == MAX_NAMES {
            notes.push(format!(
                "Only the first {MAX_NAMES} names were looked at. Narrow the path."
            ));
        }
        if self.unread > 0 {
            notes.push(format!(
                "Directories left out: {} not readable.",
                self.unread
            ));
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct List {
    path: Option<String>,
    pattern: Option<String>,
    limit: Option<usize>,
}

impl Call for List {
    fn run(self: Box<Self>, workspace: &Workspace, stop: &Stop) -> Result<String, String> {
        let path = relative(self.path.as_deref().unwrap_or_default())?;
        let glob = self.pattern.as_deref().map(Glob::new).transpose()?;
        let mut lines = Lines::new(limit(self.limit, DEFAULT_LIST)?);
        let mut walk = Walk {
            root: &workspace.root,
            stop,
            deep: glob.is_some(),
            names: 0,
            unread: 0,
        };
        walk.below(&path, |found, kind| {
            if let Some(glob) = &glob
                && (kind == Kind::Directory || !glob.matches(&path, found))
            {
                return true;
            }
            let mark = match kind {
                Kind::File => "",
                Kind::Directory => "/",
                Kind::Link => " (link)",
                Kind::Other => " (neither a file nor a directory)",
            };
            lines.push(&format!("{}{mark}", shown(found)))
        })
        .map_err(|error| workspace.explain(&path, Kind::Directory, &error))?;
        let mut notes = Vec::new();
        if lines.is_empty() {
            let none = if glob.is_some() {
                "No file matches."
            } else {
                "The directory is empty."
            };
            notes.push(none.into());
        }
        walk.notes(&lines, &mut notes);
        Ok(with_notes(lines.text, &notes))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Search {
    pattern: String,
    path: Option<String>,
    files: Option<String>,
    #[serde(default)]
    literal: bool,
    #[serde(default)]
    ignore_case: bool,
    limit: Option<usize>,
}

#[derive(Default)]
struct Skipped {
    binary: usize,
    large: usize,
    unread: usize,
}

impl Call for Search {
    fn run(self: Box<Self>, workspace: &Workspace, stop: &Stop) -> Result<String, String> {
        let path = relative(self.path.as_deref().unwrap_or_default())?;
        let glob = self.files.as_deref().map(Glob::new).transpose()?;
        let mut lines = Lines::new(limit(self.limit, DEFAULT_SEARCH)?);
        let pattern = if self.literal {
            regex::escape(&self.pattern)
        } else {
            self.pattern
        };
        let regex = RegexBuilder::new(&pattern)
            .case_insensitive(self.ignore_case)
            .build()
            .map_err(|error| format!("The pattern is not valid: {error}"))?;

        let mut skipped = Skipped::default();
        let mut search = |found: &Path| {
            let mut bytes = Vec::new();
            let read = workspace
                .root
                .open_file(found)
                .and_then(|file| file.take(MAX_FILE as u64 + 1).read_to_end(&mut bytes));
            if read.is_err() {
                skipped.unread += 1;
            } else if bytes.len() > MAX_FILE {
                skipped.large += 1;
            } else if is_binary(&bytes) {
                skipped.binary += 1;
            } else {
                for (number, line) in (1..).zip(bytes.split(|&byte| byte == b'\n')) {
                    let line = line.strip_suffix(b"\r").unwrap_or(line);
                    if let Some(at) = regex.find(line)
                        && !lines.push(&format!(
                            "{}:{number}:{}",
                            shown(found),
                            around(line, at.start())
                        ))
                    {
                        return false;
                    }
                }
            }
            true
        };
        let mut walk = Walk {
            root: &workspace.root,
            stop,
            deep: true,
            names: 0,
            unread: 0,
        };
        // Only a path that is no directory can be a file.
        if !path.as_os_str().is_empty() && workspace.root.kind(&path).ok() == Some(Kind::File) {
            search(&path);
        } else {
            walk.below(&path, |found, kind| {
                kind != Kind::File
                    || glob
                        .as_ref()
                        .is_some_and(|glob| !glob.matches(&path, found))
                    || search(found)
            })
            .map_err(|error| workspace.explain(&path, Kind::Directory, &error))?;
        }

        let mut notes = Vec::new();
        if lines.is_empty() {
            notes.push("No line matches.".into());
        }
        walk.notes(&lines, &mut notes);
        let skipped: Vec<String> = [
            (skipped.binary, "binary"),
            (skipped.large, "too large"),
            (skipped.unread, "not readable"),
        ]
        .into_iter()
        .filter(|(count, _)| *count > 0)
        .map(|(count, why)| format!("{count} {why}"))
        .collect();
        if !skipped.is_empty() {
            notes.push(format!("Files left out: {}.", skipped.join(", ")));
        }
        Ok(with_notes(lines.text, &notes))
    }
}

/// The part of a long line that has the start of the match in it.
fn around(line: &[u8], at: usize) -> String {
    if line.len() <= MAX_LINE {
        return lossy(line);
    }
    let start = at.saturating_sub(MAX_LINE / 4).min(line.len() - MAX_LINE);
    let part = whole_end(whole_start(&line[start..start + MAX_LINE]));
    format!("…{}…", lossy(part))
}

const _: () = assert!(MAX_LINE + super::MAX_PATH < MAX_OUTPUT);

#[test]
fn a_glob_matches_a_name_or_a_whole_path() {
    let matches = |pattern: &str, path: &str| {
        let glob = Glob::new(pattern).unwrap();
        glob.matches(Path::new("top"), &Path::new("top").join(path))
    };
    for (pattern, path, expected) in [
        ("*.rs", "src/a.rs", true),
        ("*.rs", "src/a.rs.bak", false),
        ("*.{ts,tsx}", "a.tsx", true),
        ("a?c", "abc", true),
        ("a.c", "abc", false),
        ("src/*.rs", "src/a.rs", true),
        ("src/*.rs", "src/sub/a.rs", false),
        ("src/**/*.rs", "src/a.rs", true),
        ("src/**/*.rs", "src/x/y/a.rs", true),
        ("**/a.rs", "a.rs", true),
        ("src/**", "src/x/y", true),
        ("a,b", "a,b", true),
    ] {
        assert_eq!(matches(pattern, path), expected, "{pattern} {path}");
    }
    for bad in ["[ab]", "{a", "a}", "{a,{b,c}}", r"src\a"] {
        assert!(Glob::new(bad).is_err(), "{bad}");
    }
}
