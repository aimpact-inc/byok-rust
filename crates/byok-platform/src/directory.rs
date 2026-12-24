//! Directory handles for the device and the tools of the worker.
//!
//! Start at the filesystem root and open one name at a time. A renamed directory stays
//! attached to its handle. No lookup below it consults the old pathname. This does not
//! isolate a program that can make its own filesystem calls.
//!
//! A hard link is an ordinary file here: no name of a file tells where its other names are.
//! [`Directory::replace_file`] gives a name a new file, so the other names keep the old bytes.
//!
//! On Unix each ancestor is opened read-only. Search permission alone (for example,
//! another user's access to a mode 0711 `/home`) is insufficient.

#[cfg(unix)]
#[path = "directory/unix.rs"]
mod sys;
#[cfg(windows)]
#[path = "directory/windows.rs"]
mod sys;

use std::ffi::{OsStr, OsString};
use std::fs::{File, TryLockError};
use std::io::{self, Write};
use std::ops::ControlFlow;
use std::path::{Component, Components, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

#[derive(Debug)]
pub struct Directory(File);

/// Two spellings may name the same directory on a case-insensitive volume.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DirectoryId(u64, u128);

/// The operating system releases the lock when this guard closes or its process dies.
#[derive(Debug)]
#[must_use]
pub struct DirectoryLock(File);

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        // Closing just our handle may leave the lock held until a concurrent spawn
        // reaches exec. On process death the OS still closes the handle for us.
        let _ = self.0.unlock();
    }
}

/// What a name stands for. A link is told as such and never followed. On Windows that is every
/// reparse point.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    File,
    Directory,
    Link,
    Other,
}

/// Tells whether a file is still the one that was read, with the same contents. Two changes of the
/// same length within one tick of the clock of the file system look the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileVersion {
    file: DirectoryId,
    length: u64,
    modified: SystemTime,
}

impl FileVersion {
    /// Take it before the contents are read.
    pub fn of(file: &File) -> io::Result<Self> {
        let metadata = file.metadata()?;
        Ok(Self {
            file: sys::id(file)?,
            length: metadata.len(),
            modified: metadata.modified()?,
        })
    }
}

/// How many names an open file has. Another one can stand outside of the directory in which the file
/// was found.
pub fn links(file: &File) -> io::Result<u64> {
    sys::links(file)
}

/// The file has kept its old contents.
#[derive(Debug, thiserror::Error)]
pub enum ReplaceError {
    #[error("somebody else has changed the file")]
    Changed,
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// `Shared` leaves the permissions of what is created to the umask of the user. Everything else is
/// created for the user alone. Windows takes them from the directory above in both cases.
#[derive(Clone, Copy)]
enum Open {
    Directory,
    CreateDirectory,
    CreateSharedDirectory,
    Read,
    ReadWrite,
    CreateReadWrite,
    New,
    NewShared,
    #[cfg(windows)]
    List,
    #[cfg(windows)]
    Lock,
    #[cfg(windows)]
    Rename,
    #[cfg(windows)]
    Remove,
}

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "the path has a link, or a name that not every program takes",
    )
}

fn name(component: Component<'_>) -> io::Result<&OsStr> {
    if let Component::Normal(name) = component
        && sys::is_plain(name)
    {
        Ok(name)
    } else {
        Err(invalid())
    }
}

impl Directory {
    /// Opens an existing absolute directory without following links, including in its parents.
    /// On Windows the root must start at a drive letter (ordinary or verbatim), not a UNC path.
    pub fn open(root: &Path) -> io::Result<Self> {
        Self::absolute(root, Open::Directory)
    }

    /// Like [`Self::open`], creating missing directories.
    pub fn create(root: &Path) -> io::Result<Self> {
        Self::absolute(root, Open::CreateDirectory)
    }

    /// The path of an existing absolute directory in the spelling that every program takes: on Windows
    /// with a drive letter, without `\\?\` and without short names such as `RUNNER~1`. Follows no
    /// link either.
    pub fn full_path(root: &Path) -> io::Result<PathBuf> {
        sys::full_path(root)
    }

    /// Opens a directory as every program does: through links, and also on a network share. For a
    /// caller that may use every path. Nothing below the handle is followed any more.
    pub fn follow(path: &Path) -> io::Result<Self> {
        sys::follow(path).map(Self)
    }

    fn absolute(root: &Path, mode: Open) -> io::Result<Self> {
        if !root.is_absolute() {
            return Err(invalid());
        }
        let mut parts = root.components();
        Self(sys::anchor(&mut parts)?).walk(parts, mode)
    }

    /// Opens an existing relative directory.
    pub fn open_dir(&self, path: &Path) -> io::Result<Self> {
        self.walk(path.components(), Open::Directory)
    }

    /// Opens a relative directory, creating missing directories.
    pub fn create_dir_all(&self, path: &Path) -> io::Result<Self> {
        self.walk(path.components(), Open::CreateDirectory)
    }

    /// Like [`Self::create_dir_all`], for directories that the user shares as usual.
    pub fn create_shared_dir_all(&self, path: &Path) -> io::Result<Self> {
        self.walk(path.components(), Open::CreateSharedDirectory)
    }

    fn walk(&self, parts: Components<'_>, mode: Open) -> io::Result<Self> {
        // Reject a parent or prefix before creating anything.
        for part in parts.clone() {
            name(part)?;
        }
        let mut current = self.0.try_clone()?;
        for part in parts {
            current = sys::open(&current, name(part)?, mode)?;
        }
        Ok(Self(current))
    }

    /// Opens an existing regular file for reading. All file paths are relative.
    pub fn open_file(&self, path: &Path) -> io::Result<File> {
        self.file(path, Open::Read)
    }

    /// Opens a regular file for reading and writing. Creates it if missing, never truncates.
    pub fn open_or_create_file(&self, path: &Path) -> io::Result<File> {
        self.file(path, Open::CreateReadWrite)
    }

    /// Creates a file for reading and writing, and fails if the name is taken, also by a link.
    pub fn create_new_file(&self, path: &Path) -> io::Result<File> {
        self.file(path, Open::New)
    }

    fn file(&self, path: &Path, mode: Open) -> io::Result<File> {
        let (parent, leaf) = self.parent(path)?;
        parent.regular(leaf, mode)
    }

    fn parent<'a>(&self, path: &'a Path) -> io::Result<(Self, &'a OsStr)> {
        let mut parts = path.components();
        let leaf = name(parts.next_back().ok_or_else(invalid)?)?;
        Ok((self.walk(parts, Open::Directory)?, leaf))
    }

    fn regular(&self, leaf: &OsStr, mode: Open) -> io::Result<File> {
        let file = sys::open(&self.0, leaf, mode)?;
        if !file.metadata()?.is_file() {
            return Err(invalid());
        }
        Ok(file)
    }

    /// Gives `each` what is in it, in no order, until that is all or `each` breaks. The names are those
    /// of the open directory, whatever its path leads to by now. A read of the system that hangs, as
    /// on a server that is gone, cannot be stopped from here.
    pub fn each_name<B>(
        &self,
        each: impl FnMut(OsString) -> ControlFlow<B>,
    ) -> io::Result<ControlFlow<B>> {
        sys::each_name(&self.0, each)
    }

    pub fn kind(&self, path: &Path) -> io::Result<Kind> {
        let (parent, leaf) = self.parent(path)?;
        sys::kind(&parent.0, leaf)
    }

    /// Gives `path` a new file with these bytes. Everybody sees either the old contents or the
    /// new, also after a crash. It fails unless the file is still `seen`, or still missing if that
    /// is `None`. The last look and the change are two steps, so a write between them is lost.
    ///
    /// The new file keeps the mode of the old one on Unix. It does not keep its owner, its access
    /// control list, its extended attributes or its streams. A process that dies in here can leave
    /// a file named `.byok-*.tmp`.
    pub fn replace_file(
        &self,
        path: &Path,
        bytes: &[u8],
        seen: Option<FileVersion>,
    ) -> Result<(), ReplaceError> {
        self.replace_file_through(None, path, bytes, seen)
    }

    /// The same through a new private file with this name, so that the caller can find what a
    /// process that dies in here leaves.
    pub(crate) fn replace_file_through(
        &self,
        temporary: Option<&OsStr>,
        path: &Path,
        bytes: &[u8],
        seen: Option<FileVersion>,
    ) -> Result<(), ReplaceError> {
        let (parent, leaf) = self.parent(path)?;
        // Open it for writing, because the rename would not mind that a file is read-only.
        let old = parent.current(leaf)?;
        // The path may use another case or a short name, which must not become the name.
        let leaf = match &old {
            Some(old) => &sys::stored_name(old, leaf)?,
            None => leaf,
        };
        if old.as_ref().map(FileVersion::of).transpose()? != seen {
            return Err(ReplaceError::Changed);
        }
        let (mut file, temporary) = match temporary {
            Some(name) => (sys::open(&parent.0, name, Open::New)?, name.to_owned()),
            None => parent.temporary(old.is_none())?,
        };
        let replaced = (|| {
            if let Some(old) = &old {
                sys::copy_mode(old, &file)?;
            }
            file.write_all(bytes)?;
            file.sync_all()?;
            drop(file);
            let now = parent.current(leaf)?;
            if now.as_ref().map(FileVersion::of).transpose()? != seen {
                return Err(ReplaceError::Changed);
            }
            Ok(sys::rename(&parent.0, &temporary, &parent.0, leaf)?)
        })();
        if replaced.is_err() {
            let _ = sys::remove(&parent.0, &temporary);
        }
        replaced
    }

    /// Removes a name that is no directory. A link goes itself, and not what it leads to.
    pub fn remove_file(&self, path: &Path) -> io::Result<()> {
        let (parent, leaf) = self.parent(path)?;
        sys::remove(&parent.0, leaf)
    }

    /// Removes a regular file that is still the one that was `seen`. As in [`Self::replace_file`], a
    /// write between the look and the removal is lost.
    pub fn remove_seen_file(&self, path: &Path, seen: FileVersion) -> Result<(), ReplaceError> {
        let (parent, leaf) = self.parent(path)?;
        let now = parent.current(leaf)?;
        if now.as_ref().map(FileVersion::of).transpose()? != Some(seen) {
            return Err(ReplaceError::Changed);
        }
        Ok(sys::remove(&parent.0, leaf)?)
    }

    /// Moves whatever has the name, also a directory with all that it holds, into another directory
    /// of the same volume. A link moves itself, and not what it leads to.
    pub fn move_to(&self, path: &Path, to: &Self, new: &Path) -> io::Result<()> {
        let (from, old) = self.parent(path)?;
        let (to, new) = to.parent(new)?;
        sys::rename(&from.0, old, &to.0, new)
    }

    fn current(&self, leaf: &OsStr) -> io::Result<Option<File>> {
        match self.regular(leaf, Open::ReadWrite) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            file => file.map(Some),
        }
    }

    fn temporary(&self, shared: bool) -> io::Result<(File, OsString)> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let mode = if shared { Open::NewShared } else { Open::New };
        loop {
            let next = NEXT.fetch_add(1, Ordering::Relaxed);
            let name = OsString::from(format!(".byok-{}-{next}.tmp", std::process::id()));
            match sys::open(&self.0, &name, mode) {
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                file => return Ok((file?, name)),
            }
        }
    }

    pub fn id(&self) -> io::Result<DirectoryId> {
        sys::id(&self.0)
    }

    /// Waits until the names in it are on the disk, such as the one of a replaced file. Windows has no
    /// such call for a directory. NTFS writes names in order, so after a crash the old ones can come
    /// back there, but never a part of a change.
    pub fn sync(&self) -> io::Result<()> {
        sys::sync(&self.0)
    }

    /// The open directory, to ask for its owner and mode.
    pub fn as_file(&self) -> &File {
        &self.0
    }

    /// Takes an exclusive device lock. Windows requires a regular file for LockFileEx.
    pub fn try_lock(&self) -> Result<DirectoryLock, TryLockError> {
        #[cfg(unix)]
        let file =
            sys::open(&self.0, OsStr::new("."), Open::Directory).map_err(TryLockError::Error)?;
        #[cfg(windows)]
        let file = self
            .file(Path::new(".byok-device.lock"), Open::Lock)
            .map_err(TryLockError::Error)?;
        file.try_lock()?;
        Ok(DirectoryLock(file))
    }
}
