//! One private file, for a machine without a Secret Service.
//!
//! Its first line tells what it is. Every other one is the name and the secret of an entry, in
//! hexadecimal digits. A change replaces the whole file, so a reader needs no lock.

use super::{LIMIT, POLL, Result, hex, remaining, system, unhex};
use crate::directory::{Directory, FileVersion, Kind, ReplaceError};
use crate::key_store::KeyStoreError;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs::{File, Metadata, TryLockError};
use std::io::{self, Read};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Instant;

const HEADER: &str = "byok-keys 1";

type Entries = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Debug)]
pub struct KeyFile {
    directory: PathBuf,
    name: OsString,
}

impl KeyFile {
    /// The directory has to exist. The first write creates the file.
    pub fn open(path: &Path) -> Result<Self> {
        let (true, Some(directory), Some(name)) =
            (path.is_absolute(), path.parent(), path.file_name())
        else {
            return Err(KeyStoreError::Refused(
                "the path of the key file is not absolute",
            ));
        };
        let file = Self {
            directory: directory.to_owned(),
            name: name.to_owned(),
        };
        file.entries()?;
        Ok(file)
    }

    pub fn read(&self, name: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.entries()?.remove(name.as_bytes()))
    }

    pub fn write(&self, name: &str, secret: &[u8]) -> Result<()> {
        self.change(|entries| {
            entries.insert(name.into(), secret.to_owned());
        })
    }

    pub fn delete(&self, name: &str) -> Result<()> {
        // Nothing to delete must not create the file.
        if self.read(name)?.is_none() {
            return Ok(());
        }
        self.change(|entries| {
            entries.remove(name.as_bytes());
        })
    }

    fn entries(&self) -> Result<Entries> {
        match self.existing(&self.directory()?)? {
            Some(file) => parse(&file),
            None => Ok(Entries::new()),
        }
    }

    fn change(&self, change: impl FnOnce(&mut Entries)) -> Result<()> {
        let directory = self.directory()?;
        let file = self.lock(&directory)?;
        let mut entries = parse(&file)?;
        change(&mut entries);
        let seen = FileVersion::of(&file).map_err(system)?;
        directory
            .replace_file(
                Path::new(&self.name),
                render(&entries).as_bytes(),
                Some(seen),
            )
            .map_err(|error| match error {
                ReplaceError::Changed => {
                    KeyStoreError::Refused("another program changes the key file")
                }
                ReplaceError::Io(error) => system(error),
            })?;
        // Without this the old file could come back after a power loss.
        directory.as_file().sync_all().map_err(system)
    }

    /// The file that has the name now, held against other processes that change it. A lock belongs
    /// to a file and not to its name, so whoever waited for it may hold one that was replaced.
    fn lock(&self, directory: &Directory) -> Result<File> {
        let deadline = Instant::now() + LIMIT;
        loop {
            if self.existing(directory)?.is_none() {
                // Empty and private. A process that dies here leaves a file without entries.
                directory
                    .open_or_create_file(Path::new(&self.name))
                    .map_err(system)?;
            }
            if let Some(file) = self.existing(directory)? {
                match file.try_lock() {
                    Ok(()) => {
                        let version = |file| FileVersion::of(file).map_err(system);
                        let now = self.existing(directory)?;
                        if now.as_ref().map(version).transpose()? == Some(version(&file)?) {
                            return Ok(file);
                        }
                    }
                    Err(TryLockError::WouldBlock) => {}
                    Err(TryLockError::Error(error)) => return Err(system(error)),
                }
            }
            remaining(deadline)?;
            thread::sleep(POLL);
        }
    }

    fn directory(&self) -> Result<Directory> {
        let directory =
            Directory::open(&self.directory).map_err(|error| match error.raw_os_error() {
                Some(libc::ENOENT) => {
                    KeyStoreError::Unavailable("the directory of the key file does not exist")
                }
                Some(libc::ELOOP | libc::ENOTDIR) | None => {
                    KeyStoreError::Refused("the path of the key file leads through a link or `..`")
                }
                Some(code) => KeyStoreError::System(code),
            })?;
        private(
            &directory.as_file().metadata().map_err(system)?,
            "the directory of the key file belongs to another user",
            "other users have access to the directory of the key file, which needs mode 0700",
        )?;
        Ok(directory)
    }

    fn existing(&self, directory: &Directory) -> Result<Option<File>> {
        let name = Path::new(&self.name);
        let missing = |error: &io::Error| error.kind() == io::ErrorKind::NotFound;
        match directory.kind(name) {
            Ok(Kind::File) => {}
            Ok(Kind::Link) => return Err(KeyStoreError::Refused("the key file is a link")),
            Ok(Kind::Directory | Kind::Other) => {
                return Err(KeyStoreError::Refused("the key file is not a regular file"));
            }
            Err(error) if missing(&error) => return Ok(None),
            Err(error) => return Err(system(error)),
        }
        let file = directory.open_file(name).map_err(system)?;
        private(
            &file.metadata().map_err(system)?,
            "the key file belongs to another user",
            "other users have access to the key file, which needs mode 0600",
        )?;
        Ok(Some(file))
    }
}

#[allow(unsafe_code)]
fn private(metadata: &Metadata, foreign: &'static str, shared: &'static str) -> Result<()> {
    // SAFETY: the call takes nothing and cannot fail.
    if metadata.uid() != unsafe { libc::geteuid() } {
        return Err(KeyStoreError::Refused(foreign));
    }
    // An access control list for anybody else shows in the bits of the group.
    if metadata.mode() & 0o077 != 0 {
        return Err(KeyStoreError::Refused(shared));
    }
    Ok(())
}

fn parse(mut file: &File) -> Result<Entries> {
    let mut text = Vec::new();
    file.read_to_end(&mut text).map_err(system)?;
    if text.is_empty() {
        return Ok(Entries::new());
    }
    let entries = || {
        let text = std::str::from_utf8(&text).ok()?;
        let mut lines = text.strip_suffix('\n')?.lines();
        if lines.next() != Some(HEADER) {
            return None;
        }
        lines
            .map(|line| {
                let (name, secret) = line.split_once(' ')?;
                Some((unhex(name)?, unhex(secret)?))
            })
            .collect()
    };
    entries().ok_or(KeyStoreError::Refused(
        "the file is not a key file of this version",
    ))
}

fn render(entries: &Entries) -> String {
    let mut text = format!("{HEADER}\n");
    for (name, secret) in entries {
        let _ = writeln!(text, "{} {}", hex(name), hex(secret));
    }
    text
}
