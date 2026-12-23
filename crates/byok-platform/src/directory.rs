//! Directory handles for the device and its file tools.
//!
//! Start at the filesystem root and open one name at a time. A renamed directory stays
//! attached to its handle. No lookup below it consults the old pathname. This does not
//! isolate a program that can make its own filesystem calls.
//!
//! On Unix each ancestor is opened read-only. Search permission alone (for example,
//! another user's access to a mode 0711 `/home`) is insufficient.

#[cfg(unix)]
#[path = "directory/unix.rs"]
mod sys;
#[cfg(windows)]
#[path = "directory/windows.rs"]
mod sys;

use std::ffi::OsStr;
use std::fs::{File, TryLockError};
use std::io;
use std::path::{Component, Components, Path};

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

#[derive(Clone, Copy)]
enum Open {
    Directory,
    CreateDirectory,
    Read,
    ReadWrite,
    #[cfg(windows)]
    Lock,
}

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "expected a plain path component",
    )
}

fn name(component: Component<'_>) -> io::Result<&OsStr> {
    if let Component::Normal(name) = component
        && !name.as_encoded_bytes().contains(&0)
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
        self.file(path, Open::ReadWrite)
    }

    fn file(&self, path: &Path, mode: Open) -> io::Result<File> {
        let mut parts = path.components();
        let leaf = name(parts.next_back().ok_or_else(invalid)?)?;
        let parent = self.walk(parts, Open::Directory)?;
        let file = sys::open(&parent.0, leaf, mode)?;
        if !file.metadata()?.is_file() {
            return Err(invalid());
        }
        Ok(file)
    }

    pub fn id(&self) -> io::Result<DirectoryId> {
        sys::id(&self.0)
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
