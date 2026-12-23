//! One private file, for a machine without a Secret Service.
//!
//! Its first line tells what it is. Every other one is the name and the secret of an entry, in
//! hexadecimal digits. A change replaces the whole file, so a reader needs no lock.
//!
//! The new file is `.<name>.tmp` until it takes the name. Only the holder of the lock may touch that
//! one, so what a killed process left there can be told from one that is in use.

use super::{LIMIT, POLL, Result, hex, remaining, system, unhex};
use crate::directory::{Directory, FileVersion, Kind, ReplaceError};
use crate::key_store::KeyStoreError;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{File, Metadata, TryLockError};
use std::io::{self, Read};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Instant;
use zeroize::Zeroizing;

const HEADER: &str = "byok-keys 1";

type Entries = BTreeMap<Vec<u8>, Zeroizing<Vec<u8>>>;

#[derive(Debug)]
pub struct KeyFile {
    directory: PathBuf,
    name: OsString,
    temporary: OsString,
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
        let mut temporary = OsString::from(".");
        temporary.push(name);
        temporary.push(".tmp");
        let file = Self {
            directory: directory.to_owned(),
            name: name.to_owned(),
            temporary,
        };
        file.entries()?;
        Ok(file)
    }

    pub fn read(&self, name: &str) -> Result<Option<Zeroizing<Vec<u8>>>> {
        Ok(self.entries()?.remove(name.as_bytes()))
    }

    pub fn write(&self, name: &str, secret: &[u8]) -> Result<()> {
        self.change(&self.directory()?, |entries| {
            entries.insert(name.into(), Zeroizing::new(secret.to_owned()));
            true
        })
    }

    pub fn delete(&self, name: &str) -> Result<()> {
        let directory = self.directory()?;
        // Nothing to delete must not create the file.
        if self.file(&directory, Directory::open_file)?.is_none()
            && missing(directory.kind(Path::new(&self.temporary)))?.is_none()
        {
            return Ok(());
        }
        self.change(&directory, |entries| {
            entries.remove(name.as_bytes()).is_some()
        })
    }

    fn entries(&self) -> Result<Entries> {
        match self.file(&self.directory()?, Directory::open_file)? {
            Some(file) => parse(&file),
            None => Ok(Entries::new()),
        }
    }

    /// `change` tells whether it did change something.
    fn change(
        &self,
        directory: &Directory,
        change: impl FnOnce(&mut Entries) -> bool,
    ) -> Result<()> {
        let file = self.lock(directory)?;
        missing(directory.remove_file(Path::new(&self.temporary)))?;
        let mut entries = parse(&file)?;
        if change(&mut entries) {
            let seen = FileVersion::of(&file).map_err(system)?;
            directory
                .replace_file_through(
                    Some(&self.temporary),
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
        }
        // Without this the old names could come back after a power loss.
        directory.as_file().sync_all().map_err(system)
    }

    /// The file that has the name now, held against other processes that change it. A lock belongs
    /// to a file and not to its name, so whoever waited for it may hold one that was replaced.
    ///
    /// It is open for writing, because NFS gives no exclusive lock otherwise. A missing file is
    /// created, empty and private: a process that dies then leaves a file without entries.
    fn lock(&self, directory: &Directory) -> Result<File> {
        let deadline = Instant::now() + LIMIT;
        loop {
            if let Some(file) = self.file(directory, Directory::open_or_create_file)? {
                match file.try_lock() {
                    Ok(()) => {
                        let version = |file| FileVersion::of(file).map_err(system);
                        let now = self.file(directory, Directory::open_file)?;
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

    /// The key file, if `open` finds or creates it.
    fn file(
        &self,
        directory: &Directory,
        open: fn(&Directory, &Path) -> io::Result<File>,
    ) -> Result<Option<File>> {
        let name = Path::new(&self.name);
        match missing(directory.kind(name))? {
            Some(Kind::File) | None => {}
            Some(Kind::Link) => return Err(KeyStoreError::Refused("the key file is a link")),
            Some(Kind::Directory | Kind::Other) => {
                return Err(KeyStoreError::Refused("the key file is not a regular file"));
            }
        }
        let Some(file) = missing(open(directory, name))? else {
            return Ok(None);
        };
        private(
            &file.metadata().map_err(system)?,
            "the key file belongs to another user",
            "other users have access to the key file, which needs mode 0600",
        )?;
        Ok(Some(file))
    }
}

/// `None` when the name does not exist.
fn missing<T>(result: io::Result<T>) -> Result<Option<T>> {
    match result {
        Ok(found) => Ok(Some(found)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(system(error)),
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
    // Nobody changes a key file in place, so it has this length.
    let length = file.metadata().map_err(system)?.len() as usize;
    let mut text = Zeroizing::new(vec![0; length]);
    file.read_exact(&mut text).map_err(system)?;
    if text.is_empty() {
        return Ok(Entries::new());
    }
    let entries = || {
        let mut lines = text.strip_suffix(b"\n")?.split(|&byte| byte == b'\n');
        if lines.next() != Some(HEADER.as_bytes()) {
            return None;
        }
        lines
            .map(|line| {
                let space = line.iter().position(|&byte| byte == b' ')?;
                let name = std::mem::take(&mut *unhex(&line[..space])?);
                Some((name, unhex(&line[space + 1..])?))
            })
            .collect()
    };
    entries().ok_or(KeyStoreError::Refused(
        "the file is not a key file of this version",
    ))
}

fn render(entries: &Entries) -> Zeroizing<String> {
    let digits = |(name, secret): (&Vec<u8>, &Zeroizing<Vec<u8>>)| 2 * (name.len() + secret.len());
    let length = HEADER.len() + 1 + entries.iter().map(|entry| digits(entry) + 2).sum::<usize>();
    // It must not grow, because that would leave a copy behind.
    let mut text = Zeroizing::new(String::with_capacity(length));
    text.push_str(HEADER);
    text.push('\n');
    for (name, secret) in entries {
        text.push_str(&hex(name));
        text.push(' ');
        text.push_str(&hex(secret));
        text.push('\n');
    }
    text
}
