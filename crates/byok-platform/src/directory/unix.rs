#![allow(unsafe_code)]

use super::{DirectoryId, Open, invalid};
use std::ffi::{CString, OsStr};
use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Components};

pub(super) fn anchor(parts: &mut Components<'_>) -> io::Result<File> {
    if parts.next() != Some(Component::RootDir) {
        return Err(invalid());
    }
    File::open("/")
}

pub(super) fn open(parent: &File, name: &OsStr, mode: Open) -> io::Result<File> {
    let name = CString::new(name.as_bytes())?;
    let dir = parent.as_raw_fd();
    let flags = libc::O_NOFOLLOW
        | libc::O_CLOEXEC
        | libc::O_NONBLOCK
        | libc::O_NOCTTY
        | match mode {
            Open::Directory | Open::CreateDirectory => libc::O_RDONLY | libc::O_DIRECTORY,
            Open::Read => libc::O_RDONLY,
            Open::ReadWrite => libc::O_RDWR | libc::O_CREAT,
        };
    let open_one = || {
        // SAFETY: parent and the single NUL-terminated name live through the call.
        // The variadic mode is passed as a promoted integer, also on macOS.
        let fd = unsafe { libc::openat(dir, name.as_ptr(), flags, 0o600 as libc::c_int) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: openat returned a fresh descriptor and we take ownership exactly once.
        Ok(unsafe { File::from_raw_fd(fd) })
    };
    match open_one() {
        Err(error)
            if matches!(mode, Open::CreateDirectory) && error.kind() == io::ErrorKind::NotFound =>
        {
            // SAFETY: same directory descriptor and name as the open above.
            if unsafe { libc::mkdirat(dir, name.as_ptr(), 0o700) } < 0 {
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::AlreadyExists {
                    return Err(error);
                }
            }
            // Even the directory we just created may already have been replaced.
            open_one()
        }
        result => result,
    }
}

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
