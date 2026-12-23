#![allow(unsafe_code)]

use super::{DirectoryId, Entry, Kind, Open, invalid};
use std::ffi::{CStr, CString, OsStr, OsString};
use std::fs::{File, Permissions};
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Component, Components};
use std::ptr::NonNull;

pub(super) fn anchor(parts: &mut Components<'_>) -> io::Result<File> {
    if parts.next() != Some(Component::RootDir) {
        return Err(invalid());
    }
    File::open("/")
}

pub(super) fn is_plain(name: &OsStr) -> bool {
    !name.as_bytes().contains(&0)
}

pub(super) fn open(parent: &File, name: &OsStr, mode: Open) -> io::Result<File> {
    let name = CString::new(name.as_bytes())?;
    let dir = parent.as_raw_fd();
    let flags = libc::O_NOFOLLOW
        | libc::O_CLOEXEC
        | libc::O_NONBLOCK
        | libc::O_NOCTTY
        | match mode {
            Open::Directory | Open::CreateDirectory | Open::CreateSharedDirectory => {
                libc::O_RDONLY | libc::O_DIRECTORY
            }
            Open::Read => libc::O_RDONLY,
            Open::ReadWrite => libc::O_RDWR,
            Open::CreateReadWrite => libc::O_RDWR | libc::O_CREAT,
            Open::New | Open::NewShared => libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
        };
    let permissions: libc::c_int = if matches!(mode, Open::NewShared) {
        0o666
    } else {
        0o600
    };
    let create_directory: Option<libc::mode_t> = match mode {
        Open::CreateDirectory => Some(0o700),
        Open::CreateSharedDirectory => Some(0o777),
        Open::Directory
        | Open::Read
        | Open::ReadWrite
        | Open::CreateReadWrite
        | Open::New
        | Open::NewShared => None,
    };
    let open_one = || {
        // SAFETY: parent and the single NUL-terminated name live through the call.
        // The variadic mode is passed as a promoted integer, also on macOS.
        let fd = unsafe { libc::openat(dir, name.as_ptr(), flags, permissions) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: openat returned a fresh descriptor and we take ownership exactly once.
        Ok(unsafe { File::from_raw_fd(fd) })
    };
    match (open_one(), create_directory) {
        (Err(error), Some(permissions)) if error.kind() == io::ErrorKind::NotFound => {
            // SAFETY: same directory descriptor and name as the open above.
            let result = unsafe { libc::mkdirat(dir, name.as_ptr(), permissions) };
            if let Err(error) = succeeded(result)
                && error.kind() != io::ErrorKind::AlreadyExists
            {
                return Err(error);
            }
            // Even the directory we just created may already have been replaced.
            open_one()
        }
        (result, _) => result,
    }
}

fn succeeded(result: libc::c_int) -> io::Result<()> {
    if result < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

pub(super) fn kind(parent: &File, name: &OsStr) -> io::Result<Kind> {
    kind_at(parent.as_raw_fd(), &CString::new(name.as_bytes())?)
}

fn kind_at(parent: RawFd, name: &CStr) -> io::Result<Kind> {
    let mut stat = MaybeUninit::<libc::stat>::uninit();
    // SAFETY: the name ends in a NUL and `stat` is writable storage of the type that is filled.
    succeeded(unsafe {
        libc::fstatat(
            parent,
            name.as_ptr(),
            stat.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    })?;
    // SAFETY: the call succeeded, so it has filled the whole value.
    let mode = unsafe { stat.assume_init() }.st_mode;
    Ok(match mode & libc::S_IFMT {
        libc::S_IFREG => Kind::File,
        libc::S_IFDIR => Kind::Directory,
        libc::S_IFLNK => Kind::Link,
        _ => Kind::Other,
    })
}

pub(super) fn remove(parent: &File, name: &OsStr) -> io::Result<()> {
    let name = CString::new(name.as_bytes())?;
    // SAFETY: the descriptor stays open and the name ends in a NUL. Without a flag the call
    // removes no directory.
    succeeded(unsafe { libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), 0) })
}

pub(super) fn rename(from: &File, old: &OsStr, to: &File, new: &OsStr) -> io::Result<()> {
    let (old, new) = (CString::new(old.as_bytes())?, CString::new(new.as_bytes())?);
    // SAFETY: both descriptors stay open and both names end in a NUL.
    succeeded(unsafe {
        libc::renameat(from.as_raw_fd(), old.as_ptr(), to.as_raw_fd(), new.as_ptr())
    })
}

/// Without the bits that let a program run as somebody else, as the system does on a write.
pub(super) fn copy_mode(from: &File, to: &File) -> io::Result<()> {
    let mode = from.metadata()?.mode() & 0o777;
    to.set_permissions(Permissions::from_mode(mode))
}

/// A rename onto a file keeps the spelling of the name that is there.
pub(super) fn stored_name(_file: &File, given: &OsStr) -> io::Result<OsString> {
    Ok(given.to_owned())
}

#[derive(Debug)]
pub(super) struct Entries(NonNull<libc::DIR>);

impl Entries {
    pub(super) fn new(directory: &File) -> io::Result<Self> {
        // A clone would share its position with every other reader of the directory.
        let own = open(directory, OsStr::new("."), Open::Directory)?.into_raw_fd();
        // SAFETY: the descriptor is open and nobody else uses it. On success the stream owns it.
        let stream = unsafe { libc::fdopendir(own) };
        NonNull::new(stream).map(Self).ok_or_else(|| {
            let error = io::Error::last_os_error();
            // SAFETY: the call failed, so the descriptor still belongs to this function.
            drop(unsafe { File::from_raw_fd(own) });
            error
        })
    }

    pub(super) fn next(&mut self) -> Option<io::Result<Entry>> {
        loop {
            // Only `errno` tells an error from the end.
            // SAFETY: the pointer leads to the `errno` of this thread.
            unsafe { *errno() = 0 };
            // SAFETY: the stream is open, and `&mut self` keeps every other reader away.
            let entry = unsafe { libc::readdir(self.0.as_ptr()) };
            if entry.is_null() {
                let error = io::Error::last_os_error();
                return (error.raw_os_error() != Some(0)).then_some(Err(error));
            }
            // SAFETY: the entry stays valid until the next read. Its name ends in a NUL, and may
            // be shorter than the declared array, so no reference to the whole entry is made.
            let (name, kind) = unsafe {
                let name = (&raw const (*entry).d_name).cast::<libc::c_char>();
                (CStr::from_ptr(name), (&raw const (*entry).d_type).read())
            };
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            let kind = match kind {
                libc::DT_REG => Kind::File,
                libc::DT_DIR => Kind::Directory,
                libc::DT_LNK => Kind::Link,
                // Not every file system tells.
                libc::DT_UNKNOWN => {
                    // SAFETY: the stream is open, and it keeps its descriptor.
                    let directory = unsafe { libc::dirfd(self.0.as_ptr()) };
                    match kind_at(directory, name) {
                        Ok(kind) => kind,
                        Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                        Err(error) => return Some(Err(error)),
                    }
                }
                _ => Kind::Other,
            };
            let name = OsStr::from_bytes(name.to_bytes()).to_owned();
            return Some(Ok(Entry { name, kind }));
        }
    }
}

impl Drop for Entries {
    fn drop(&mut self) {
        // SAFETY: the stream is open and nobody uses it any more. This also closes its descriptor.
        unsafe { libc::closedir(self.0.as_ptr()) };
    }
}

#[cfg(target_os = "linux")]
use libc::__errno_location as errno;
#[cfg(target_os = "macos")]
use libc::__error as errno;

pub(super) fn id(file: &File) -> io::Result<DirectoryId> {
    let info = file.metadata()?;
    Ok(DirectoryId(info.dev(), info.ino().into()))
}

#[test]
fn releasing_a_lock_does_not_wait_for_inherited_descriptors() -> io::Result<()> {
    let temp = tempfile::tempdir()?;
    let root = super::Directory::open(&temp.path().canonicalize()?)?;
    let lock = root.try_lock()?;
    // Like the copy a concurrently spawned child holds between fork and exec.
    let _inherited = lock.0.try_clone()?;
    drop(lock);
    let _next = root.try_lock()?;
    Ok(())
}
