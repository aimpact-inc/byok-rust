//! Whether the memory of an agent changed while a reader ran.
//!
//! Nothing keeps a reader from writing on every runtime, so the Host is told of it afterwards.

use byok_platform::directory::Directory;
use byok_wire::v9::terminal::{ChangedPath, ChangedPaths, MemoryChange};
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, ErrorKind, Read as _};
use std::path::Path;

/// The limits of the TypeScript SDK (`messages-task-terminal.ts:244`). Directories count too.
const MOST_ENTRIES: usize = 256;
const MOST_BYTES: u64 = 16 * 1024 * 1024;

const FILE: &str = "MEMORY.md";
const NOTES: &str = "notes";

/// The digests of `MEMORY.md` and of everything in `notes`, by their paths. No link is followed.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Memory {
    files: BTreeMap<String, [u8; 32]>,
    entries: usize,
    bytes: u64,
}

impl Memory {
    /// `home` is at `path`. `None` when it is too large, or when a part of it is neither a file, a
    /// directory nor a link, or cannot be read.
    pub fn of(home: &Directory, path: &Path) -> Option<Self> {
        let mut memory = Self::default();
        memory.add(home, path, FILE.to_owned()).ok()?;
        memory.add(home, path, NOTES.to_owned()).ok()?;
        Some(memory)
    }

    fn add(&mut self, home: &Directory, path: &Path, name: String) -> io::Result<()> {
        let at = path.join(&name);
        let kind = match fs::symlink_metadata(&at) {
            Ok(metadata) => metadata.file_type(),
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        self.entries += usize::from(name != NOTES);
        if self.entries > MOST_ENTRIES {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let mut digest = Sha256::new();
        if kind.is_dir() {
            for entry in fs::read_dir(at)? {
                let entry = entry?.file_name();
                let entry = entry.to_str().ok_or(ErrorKind::InvalidFilename)?;
                self.add(home, path, format!("{name}/{entry}"))?;
            }
            return Ok(());
        } else if kind.is_symlink() {
            digest.update("link:");
            digest.update(fs::read_link(at)?.as_os_str().as_encoded_bytes());
        } else {
            // This follows no link, also when one has just taken the place of the file.
            let file = home.open_file(Path::new(&name))?;
            let room = MOST_BYTES - self.bytes;
            let mut content = Vec::new();
            file.take(room + 1).read_to_end(&mut content)?;
            let bytes = content.len() as u64;
            if bytes > room {
                return Err(ErrorKind::FileTooLarge.into());
            }
            self.bytes += bytes;
            digest.update(content);
        }
        self.files.insert(name, digest.finalize().into());
        Ok(())
    }
}

/// `had_writer` says whether a writer of the home ran at any time in between.
pub(crate) fn change(
    before: Option<&Memory>,
    after: Option<&Memory>,
    had_writer: bool,
) -> MemoryChange {
    let (Some(before), Some(after)) = (before, after) else {
        return MemoryChange::Unmeasured {};
    };
    let names: BTreeSet<_> = before.files.keys().chain(after.files.keys()).collect();
    let changed = names.into_iter();
    let changed = changed.filter(|name| before.files.get(*name) != after.files.get(*name));
    let changed: Result<Vec<_>, _> = changed.map(|name| ChangedPath::new(&**name)).collect();
    match changed {
        Ok(changed) if changed.is_empty() => MemoryChange::Unchanged {},
        Ok(changed) => match ChangedPaths::new(changed) {
            Ok(paths) if had_writer => MemoryChange::Unattributed { paths },
            Ok(paths) => MemoryChange::ReaderAttributed { paths },
            Err(_) => MemoryChange::Unmeasured {},
        },
        // The wire has no form for the name, such as a very long one.
        Err(_) => MemoryChange::Unmeasured {},
    }
}
