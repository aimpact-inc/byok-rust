//! Full text behind a truncated tool result. The attempt's scratch directory owns its lifetime.

use super::lock;
use super::text::{MAX_BYTES, MAX_LINES};
use crate::redact::Redactor;
use byok_platform::directory::{self, Directory, DirectoryId, FileVersion};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Read};
use std::ops::ControlFlow;
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;

const FOLDER: &str = "overflow";
pub(super) const MAX_FILE: usize = 8 * 1024 * 1024;
const MAX_STORED: usize = 16 * 1024 * 1024;
const MAX_FILES: usize = 32;

pub(super) struct RedactedText(String);

impl RedactedText {
    pub(super) fn as_str(&self) -> &str {
        &self.0
    }
}

pub(super) struct Overflow {
    scratch: [PathBuf; 2],
    root: Directory,
    redact: Redactor,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    directory: Option<DirectoryId>,
    files: VecDeque<Saved>,
    bytes: usize,
}

struct Saved {
    name: String,
    length: usize,
    version: FileVersion,
}

impl Overflow {
    pub(super) fn new(scratch: PathBuf, redact: Redactor) -> io::Result<Self> {
        let canonical = scratch.canonicalize()?;
        let root = Directory::open(&canonical)?;
        Ok(Self {
            scratch: [scratch, canonical],
            root,
            redact,
            state: Mutex::default(),
        })
    }

    /// An absolute spelling through the reserved subtree. Also recognize case variants so a
    /// writable worktree cannot override its read-only status on a case-insensitive filesystem.
    pub(super) fn relative<'a>(&self, path: &'a Path) -> Option<&'a Path> {
        self.scratch.iter().find_map(|scratch| {
            let mut below = path.strip_prefix(scratch).ok()?.components();
            let Component::Normal(name) = below.next()? else {
                return None;
            };
            name.eq_ignore_ascii_case(FOLDER).then_some(below.as_path())
        })
    }

    pub(super) fn is_directory(&self, id: DirectoryId) -> bool {
        lock(&self.state).directory == Some(id)
    }

    pub(super) fn has_files(&self) -> bool {
        !lock(&self.state).files.is_empty()
    }

    pub(super) fn text(&self, text: String) -> RedactedText {
        RedactedText(self.redact.text(text))
    }

    /// Both the preview and spill use one redacted text. Redact before hashing and before cutting
    /// the preview, since a cutoff can leave the beginning of a key in otherwise public text.
    pub(super) fn note(&self, redacted: &RedactedText, can_read: bool) -> String {
        match self.save(redacted) {
            Ok(path) if can_read => self.redact.text(format!(
                "[Available text saved in this attempt to {}. Use read with offset and limit. Long lines are split into readable segments.]",
                path.display()
            )),
            Ok(_) => "[Available text saved on the device. This session has no read tool.]".into(),
            Err(_) => "[Available text could not be saved in scratch.]".into(),
        }
    }

    fn save(&self, redacted: &RedactedText) -> io::Result<PathBuf> {
        let text = redacted.as_str();
        if text.len() > MAX_FILE {
            return Err(io::Error::other("overflow file exceeds the byte limit"));
        }
        let digest = Sha256::digest(text);
        let name = format!("{}.txt", base16ct::lower::encode_string(&digest));
        let path = Path::new(&name);
        let mut state = lock(&self.state);
        let directory = self.directory(&mut state)?;
        if let Some(prior) = state.files.iter().find(|prior| prior.name == name) {
            opened(&directory, prior)?;
            return Ok(self.scratch[0].join(FOLDER).join(path));
        }
        while state.files.len() >= MAX_FILES || state.bytes + text.len() > MAX_STORED {
            let oldest = state.files.front().ok_or_else(missing)?;
            directory
                .remove_seen_file(Path::new(&oldest.name), oldest.version)
                .map_err(io::Error::other)?;
            state.bytes -= oldest.length;
            state.files.pop_front();
        }
        directory
            .replace_file(path, text.as_bytes(), None)
            .map_err(io::Error::other)?;
        let file = directory.open_file(path)?;
        let version = FileVersion::of(&file)?;
        state.files.push_back(Saved {
            name: name.clone(),
            length: text.len(),
            version,
        });
        state.bytes += text.len();
        Ok(self.scratch[0].join(FOLDER).join(path))
    }

    pub(super) fn open(&self, path: &Path) -> io::Result<File> {
        let mut parts = path.components();
        let (Some(Component::Normal(name)), None) = (parts.next(), parts.next()) else {
            return Err(missing());
        };
        let state = lock(&self.state);
        let directory = self.root.open_dir(Path::new(FOLDER))?;
        if state.directory != Some(directory.id()?) {
            return Err(missing());
        }
        let saved = state
            .files
            .iter()
            .find(|saved| name == saved.name.as_str())
            .ok_or_else(missing)?;
        opened(&directory, saved)
    }

    fn directory(&self, state: &mut State) -> io::Result<Directory> {
        let path = Path::new(FOLDER);
        if state.directory.is_none() {
            self.root.create_dir_all(path)?;
        }
        let directory = self.root.open_dir(path)?;
        let id = directory.id()?;
        match state.directory {
            Some(stored) if stored != id => return Err(missing()),
            None => {
                // Each attempt gets fresh scratch. An embedded caller that reuses it must
                // not inherit a previous attempt's files or grow beyond its budget.
                if directory.each_name(|_| ControlFlow::Break(()))?.is_break() {
                    return Err(io::Error::other("overflow already contains files"));
                }
                state.directory = Some(id);
            }
            Some(_) => {}
        }
        Ok(directory)
    }

    pub(super) fn needs_mcp_spill(result: &Value) -> bool {
        let Some(content) = result.get("content").and_then(Value::as_array) else {
            return false;
        };
        let (count, bytes, lines) = content
            .iter()
            .filter_map(mcp_text)
            .fold((0usize, 0, 0), |(n, bytes, lines), text| {
                (n + 1, bytes + text.len(), lines + text.split('\n').count())
            });
        bytes + count.saturating_sub(1) > MAX_BYTES || lines > MAX_LINES
    }

    /// Bound the model-visible text. Structured output, images and error status stay upstream-owned.
    pub(super) fn mcp(&self, mut result: Value, can_read: bool) -> Value {
        // Pi separately renders structuredContent that is no longer represented by a text
        // block. If it fills the preview budget, avoid adding a second large text projection.
        let structured_bytes = result
            .get("structuredContent")
            .map_or(0, |value| value.to_string().len());
        let Some(content) = result.get_mut("content").and_then(Value::as_array_mut) else {
            return result;
        };
        let body = self.text(
            content
                .iter()
                .filter_map(mcp_text)
                .collect::<Vec<_>>()
                .join("\n"),
        );
        let tail = format!("[Output truncated.] {}", self.note(&body, can_read));
        let mut bytes_left = MAX_BYTES.saturating_sub(structured_bytes);
        let mut lines_left = MAX_LINES;
        let mut separator = 0;
        let mut clipped = false;
        content.retain_mut(|block| {
            let Some(text) = mcp_text(block) else {
                return true;
            };
            if clipped {
                return false;
            }
            let text = self.text(text.to_owned()).0;
            let byte_room = bytes_left.saturating_sub(separator);
            let end = text.floor_char_boundary(text.len().min(byte_room));
            let preview = if lines_left == 0 {
                ""
            } else {
                let end = text[..end]
                    .match_indices('\n')
                    .nth(lines_left - 1)
                    .map_or(end, |(newline, _)| newline);
                &text[..end]
            };
            let shown = if lines_left > 0 && bytes_left >= separator && preview.len() == text.len()
            {
                bytes_left -= text.len() + separator;
                lines_left -= text.split('\n').count();
                separator = 1;
                text
            } else {
                clipped = true;
                if preview.is_empty() {
                    tail.clone()
                } else {
                    format!("{preview}\n\n{tail}")
                }
            };
            block["text"] = Value::String(shown);
            true
        });
        result
    }
}

fn mcp_text(block: &Value) -> Option<&str> {
    (block["type"] == "text")
        .then(|| block["text"].as_str())
        .flatten()
}

fn missing() -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, "overflow file is unavailable")
}

fn opened(directory: &Directory, saved: &Saved) -> io::Result<File> {
    let file = directory.open_file(Path::new(&saved.name))?;
    if FileVersion::of(&file)? != saved.version || directory::links(&file)? != 1 {
        return Err(missing());
    }
    Ok(file)
}

/// Normal read offsets count lines. Split only oversized overflow lines into UTF-8-safe segments.
/// Each page returns an exact contiguous substring of the file, including its line endings.
pub(super) fn page(
    file: File,
    first: usize,
    limit: Option<usize>,
    stop: &super::Stop,
) -> Result<String, String> {
    let mut text = String::new();
    file.take(MAX_FILE as u64 + 1)
        .read_to_string(&mut text)
        .map_err(|error| error.to_string())?;
    if text.len() > MAX_FILE {
        return Err("overflow file exceeds the byte limit".into());
    }

    let mut consumed = 0;
    let mut start = 0;
    let mut end = 0;
    let mut count = 0;
    let limit = limit.unwrap_or(MAX_LINES).min(MAX_LINES);
    for line in text.split_inclusive('\n') {
        let mut line = line;
        while !line.is_empty() {
            stop.check()?;
            let cut = line.floor_char_boundary(line.len().min(MAX_BYTES));
            if count == first {
                start = consumed;
                end = consumed;
            }
            if count >= first {
                if count - first >= limit || consumed + cut - start > MAX_BYTES {
                    return Ok(format!(
                        "{}\n\n[More overflow text. Use offset={} to continue.]",
                        &text[start..end],
                        count + 1
                    ));
                }
                end = consumed + cut;
            }
            count += 1;
            consumed += cut;
            line = &line[cut..];
        }
    }
    if first >= count {
        return Err(format!(
            "Offset {} is beyond end of overflow text ({count} segments total)",
            first.saturating_add(1)
        ));
    }
    Ok(text[start..end].into())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_new_spill_keeps_the_count_and_bytes_bounded() {
        let scratch = tempfile::tempdir().unwrap();
        let overflow = Overflow::new(scratch.path().into(), Redactor::new(None, &[])).unwrap();
        let first = overflow.save(&overflow.text("first".into())).unwrap();
        assert_eq!(
            first,
            overflow.save(&overflow.text("first".into())).unwrap()
        );
        for n in 0..MAX_FILES {
            overflow.save(&overflow.text(n.to_string())).unwrap();
        }
        assert!(!first.exists());
        assert_eq!(
            std::fs::read_dir(scratch.path().join(FOLDER))
                .unwrap()
                .count(),
            MAX_FILES
        );

        let mut old = None;
        for ch in ['a', 'b', 'c'] {
            let path = overflow
                .save(&overflow.text(ch.to_string().repeat(MAX_FILE)))
                .unwrap();
            if ch == 'a' {
                old = Some(path);
            }
        }
        assert!(!old.unwrap().exists());
        let saved = std::fs::read_dir(scratch.path().join(FOLDER)).unwrap();
        let bytes: u64 = saved
            .map(|file| file.unwrap().metadata().unwrap().len())
            .sum();
        assert_eq!(bytes, MAX_STORED as u64);
        drop(overflow);
        let reopened = Overflow::new(scratch.path().into(), Redactor::new(None, &[])).unwrap();
        assert!(reopened.save(&reopened.text("new attempt".into())).is_err());
    }
}
