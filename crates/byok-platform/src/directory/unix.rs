#![allow(unsafe_code)]

use super::{DirectoryId, Kind, Open, invalid};
use std::ffi::{CStr, CString, OsStr, OsString};
use std::fs::{File, OpenOptions, Permissions};
use std::io;
use std::mem::MaybeUninit;
use std::ops::ControlFlow;
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Component, Components, Path, PathBuf};

pub(super) fn anchor(parts: &mut Components<'_>) -> io::Result<File> {
    if parts.next() != Some(Component::RootDir) {
        return Err(invalid());
    }
    File::open("/")
}

pub(super) fn follow(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY)
        .open(path)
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

struct Stream(*mut libc::DIR);

impl Drop for Stream {
    fn drop(&mut self) {
        // SAFETY: the stream is open, and nobody uses it any more.
        unsafe { libc::closedir(self.0) };
    }
}

fn clear_errno() {
    // SAFETY: the address belongs to this thread and is always valid.
    unsafe {
        #[cfg(target_os = "macos")]
        libc::__error().write(0);
        #[cfg(not(target_os = "macos"))]
        libc::__errno_location().write(0);
    }
}

pub(super) fn each_name<B>(
    directory: &File,
    mut each: impl FnMut(OsString) -> ControlFlow<B>,
) -> io::Result<ControlFlow<B>> {
    // A handle of its own, because the place in the list belongs to the handle.
    let own = open(directory, OsStr::new("."), Open::Directory)?;
    // SAFETY: the descriptor is that of an open directory.
    let stream = unsafe { libc::fdopendir(own.as_raw_fd()) };
    if stream.is_null() {
        return Err(io::Error::last_os_error());
    }
    // It belongs to the stream now.
    let _ = own.into_raw_fd();
    let stream = Stream(stream);
    loop {
        // The end and an error look the same but for this.
        clear_errno();
        // SAFETY: the stream is open, and only this thread knows it.
        let entry = unsafe { libc::readdir(stream.0) };
        if entry.is_null() {
            let error = io::Error::last_os_error();
            return match error.raw_os_error() {
                Some(0) => Ok(ControlFlow::Continue(())),
                _ => Err(error),
            };
        }
        // SAFETY: the entry is valid until the next call, and its name ends in a NUL. The entry can be
        // shorter than its type, so there is no reference to the whole of it.
        let name = unsafe { CStr::from_ptr((&raw const (*entry).d_name).cast()) };
        if ![c".", c".."].contains(&name)
            && let ControlFlow::Break(why) = each(OsString::from_vec(name.to_bytes().to_vec()))
        {
            return Ok(ControlFlow::Break(why));
        }
    }
}

pub(super) fn kind(parent: &File, name: &OsStr) -> io::Result<Kind> {
    let name = CString::new(name.as_bytes())?;
    let mut stat = MaybeUninit::<libc::stat>::uninit();
    // SAFETY: the name ends in a NUL and `stat` is writable storage of the type that is filled.
    succeeded(unsafe {
        libc::fstatat(
            parent.as_raw_fd(),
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

/// There is only one.
pub(super) fn full_path(root: &Path) -> io::Result<PathBuf> {
    Ok(root.to_owned())
}

/// A rename onto a file keeps the spelling of the name that is there.
pub(super) fn stored_name(_file: &File, given: &OsStr) -> io::Result<OsString> {
    Ok(given.to_owned())
}

pub(super) fn id(file: &File) -> io::Result<DirectoryId> {
    let info = file.metadata()?;
    Ok(DirectoryId(info.dev(), info.ino().into()))
}

pub(super) fn links(file: &File) -> io::Result<u64> {
    Ok(file.metadata()?.nlink())
}

pub(super) fn sync(directory: &File) -> io::Result<()> {
    directory.sync_all()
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
