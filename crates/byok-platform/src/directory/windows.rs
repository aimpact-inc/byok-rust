#![allow(unsafe_code)]

use super::{DirectoryId, Kind, Open, invalid, name};
use std::ffi::{OsStr, OsString};
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::{offset_of, size_of, size_of_val};
use std::ops::ControlFlow;
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::path::{Component, Components, Path, PathBuf, Prefix};
use std::ptr;
use windows_sys::Wdk::Foundation::OBJECT_ATTRIBUTES;
use windows_sys::Wdk::Storage::FileSystem::{
    FILE_CREATE, FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE, FILE_OPEN, FILE_OPEN_IF,
    FILE_OPEN_REPARSE_POINT, FILE_RENAME_INFORMATION, FILE_RENAME_POSIX_SEMANTICS,
    FILE_RENAME_REPLACE_IF_EXISTS, FILE_SYNCHRONOUS_IO_NONALERT, FileRenameInformationEx,
    NtCreateFile, NtSetInformationFile,
};
use windows_sys::Win32::Foundation::{
    ERROR_FILE_NOT_FOUND, ERROR_NO_MORE_FILES, NTSTATUS, OBJ_CASE_INSENSITIVE, OBJ_DONT_REPARSE,
    RtlNtStatusToDosError, UNICODE_STRING,
};
use windows_sys::Win32::Storage::FileSystem::{
    DELETE, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_REPARSE_POINT,
    FILE_DISPOSITION_FLAG_DELETE, FILE_DISPOSITION_FLAG_POSIX_SEMANTICS, FILE_DISPOSITION_INFO_EX,
    FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_FULL_DIR_INFO,
    FILE_GENERIC_READ, FILE_GENERIC_WRITE, FILE_ID_INFO, FILE_LIST_DIRECTORY, FILE_NAME_NORMALIZED,
    FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_STANDARD_INFO,
    FILE_TRAVERSE, FileDispositionInfoEx, FileFullDirectoryInfo, FileIdInfo, FileStandardInfo,
    GetFileInformationByHandleEx, GetFinalPathNameByHandleW, SYNCHRONIZE,
    SetFileInformationByHandle, VOLUME_NAME_NONE,
};
use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;

const TRAVERSE: u32 = FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;

fn checked(file: File) -> io::Result<File> {
    // Some reparse points are not symlinks. Inspect attributes on the opened handle itself.
    if file.metadata()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(invalid());
    }
    Ok(file)
}

fn drive(parts: &mut Components<'_>) -> io::Result<String> {
    let Some(Component::Prefix(prefix)) = parts.next() else {
        return Err(invalid());
    };
    let (Prefix::Disk(disk) | Prefix::VerbatimDisk(disk), Some(Component::RootDir)) =
        (prefix.kind(), parts.next())
    else {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "expected a local drive root",
        ));
    };
    Ok(format!(r"{}:\", char::from(disk)))
}

pub(super) fn anchor(parts: &mut Components<'_>) -> io::Result<File> {
    let drive = drive(parts)?;
    checked(
        OpenOptions::new()
            .access_mode(TRAVERSE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(drive)?,
    )
}

/// Asks each directory for its own name. The path of the last one would also name what is behind a
/// drive letter, such as a server.
pub(super) fn full_path(root: &Path) -> io::Result<PathBuf> {
    let mut path = PathBuf::from(drive(&mut root.components())?);
    let mut parts = root.components();
    let mut current = anchor(&mut parts)?;
    for part in parts {
        let part = name(part)?;
        current = open(&current, part, Open::Directory)?;
        path.push(stored_name(&current, part)?);
    }
    Ok(path)
}

pub(super) fn follow(path: &Path) -> io::Result<File> {
    let directory = OpenOptions::new()
        .access_mode(TRAVERSE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)?;
    if !directory.metadata()?.is_dir() {
        return Err(io::ErrorKind::NotADirectory.into());
    }
    Ok(directory)
}

/// Win32 programs take such a name for a device, in every directory and with every extension. A file
/// that has one is out of their reach.
fn is_device(name: &OsStr) -> bool {
    let name = name.to_string_lossy();
    let stem = name.split('.').next().unwrap_or_default();
    let stem = stem.trim_end_matches(' ').to_uppercase();
    let port = stem.strip_prefix("COM").or(stem.strip_prefix("LPT"));
    ["CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"].contains(&stem.as_str())
        || port.is_some_and(|port| {
            let mut port = port.chars();
            matches!(port.next(), Some('1'..='9' | '¹' | '²' | '³')) && port.next().is_none()
        })
}

/// The kernel accepts streams, treats a backslash as a separator even for verbatim paths, and keeps
/// a trailing dot or space that Win32 cuts off.
pub(super) fn is_plain(name: &OsStr) -> bool {
    let wide = || name.encode_wide();
    !wide().any(|c| matches!(c, 0..32 | 47 | 58 | 92))
        && !matches!(wide().last(), Some(32 | 46))
        && !is_device(name)
}

fn succeeded(status: NTSTATUS) -> io::Result<()> {
    if status < 0 {
        // SAFETY: the call accepts every NTSTATUS.
        let error = unsafe { RtlNtStatusToDosError(status) };
        return Err(io::Error::from_raw_os_error(error as i32));
    }
    Ok(())
}

pub(super) fn open(parent: &File, name: &OsStr, mode: Open) -> io::Result<File> {
    let read_write = FILE_GENERIC_READ | FILE_GENERIC_WRITE;
    let (access, disposition, kind) = match mode {
        Open::Directory => (TRAVERSE, FILE_OPEN, FILE_DIRECTORY_FILE),
        Open::CreateDirectory | Open::CreateSharedDirectory => {
            (TRAVERSE, FILE_OPEN_IF, FILE_DIRECTORY_FILE)
        }
        Open::List => (
            FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            FILE_OPEN,
            FILE_DIRECTORY_FILE,
        ),
        Open::Read => (FILE_GENERIC_READ, FILE_OPEN, FILE_NON_DIRECTORY_FILE),
        Open::ReadWrite => (read_write, FILE_OPEN, FILE_NON_DIRECTORY_FILE),
        Open::CreateReadWrite | Open::Lock => (read_write, FILE_OPEN_IF, FILE_NON_DIRECTORY_FILE),
        Open::New | Open::NewShared => (read_write, FILE_CREATE, FILE_NON_DIRECTORY_FILE),
        Open::Rename => (DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE, FILE_OPEN, 0),
        Open::Remove => (
            DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            FILE_OPEN,
            FILE_NON_DIRECTORY_FILE,
        ),
    };
    let mut share = FILE_SHARE_READ | FILE_SHARE_WRITE;
    if !matches!(mode, Open::Lock) {
        share |= FILE_SHARE_DELETE;
    }
    let attributes = OBJ_CASE_INSENSITIVE | OBJ_DONT_REPARSE;
    checked(create(
        parent,
        name,
        attributes,
        (access, share),
        disposition,
        kind,
    )?)
}

/// Opens a link itself. Whether that is allowed is left to the caller.
fn create(
    parent: &File,
    name: &OsStr,
    attributes: u32,
    (access, share): (u32, u32),
    disposition: u32,
    kind: u32,
) -> io::Result<File> {
    let mut wide: Vec<u16> = name.encode_wide().collect();
    let bytes = u16::try_from(size_of_val(wide.as_slice())).map_err(|_| invalid())?;
    let name = UNICODE_STRING {
        Buffer: wide.as_mut_ptr(),
        Length: bytes,
        MaximumLength: bytes,
    };
    let attributes = OBJECT_ATTRIBUTES {
        Length: size_of::<OBJECT_ATTRIBUTES>() as u32,
        RootDirectory: parent.as_raw_handle(),
        ObjectName: &name,
        Attributes: attributes,
        ..Default::default()
    };
    let mut handle = ptr::null_mut();
    let mut result = IO_STATUS_BLOCK::default();
    // SAFETY: the directory, counted UTF-16 buffer and attributes stay alive through the
    // synchronous call. Both output pointers refer to writable storage of the declared types.
    succeeded(unsafe {
        NtCreateFile(
            &mut handle,
            access,
            &attributes,
            &mut result,
            ptr::null(),
            FILE_ATTRIBUTE_NORMAL,
            share,
            disposition,
            kind | FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
            ptr::null(),
            0,
        )
    })?;
    // SAFETY: on success NtCreateFile transfers a fresh handle to the caller.
    Ok(unsafe { File::from_raw_handle(handle) })
}

pub(super) fn each_name<B>(
    directory: &File,
    mut each: impl FnMut(OsString) -> ControlFlow<B>,
) -> io::Result<ControlFlow<B>> {
    // Without a name the kernel opens the directory itself again. The other handles may not list it.
    let own = open(directory, OsStr::new(""), Open::List)?;
    let mut is_first = true;
    // Words, because an entry should begin at one.
    let mut buffer = vec![0_u64; 8 * 1024];
    loop {
        // SAFETY: the handle stays open, and the pointer and the length describe the buffer.
        let ok = unsafe {
            GetFileInformationByHandleEx(
                own.as_raw_handle(),
                FileFullDirectoryInfo,
                buffer.as_mut_ptr().cast(),
                size_of_val(buffer.as_slice()) as u32,
            )
        };
        if ok == 0 {
            let error = io::Error::last_os_error();
            let code = error.raw_os_error().unwrap_or_default() as u32;
            // The first read of a directory without even `.`, such as the root of an empty volume,
            // finds no file. Later it would be a real error.
            let is_empty = is_first && code == ERROR_FILE_NOT_FOUND;
            return if is_empty || code == ERROR_NO_MORE_FILES {
                Ok(ControlFlow::Continue(()))
            } else {
                Err(error)
            };
        }
        is_first = false;
        let mut at = 0;
        loop {
            // SAFETY: the call has filled the buffer with entries, each with its whole name, and `at`
            // is where one of them begins. Some file systems do not align them, whatever the
            // documentation says (rust-lang/rust#104530), so nothing here relies on it.
            let (name, next) = unsafe {
                let entry = buffer.as_ptr().byte_add(at).cast::<FILE_FULL_DIR_INFO>();
                let bytes = (&raw const (*entry).FileNameLength).read_unaligned();
                let name = (&raw const (*entry).FileName).cast::<u16>();
                let units = 0..bytes as usize / size_of::<u16>();
                let name: Vec<u16> = units.map(|unit| name.add(unit).read_unaligned()).collect();
                let next = (&raw const (*entry).NextEntryOffset).read_unaligned();
                (OsString::from_wide(&name), next)
            };
            if name != "."
                && name != ".."
                && let ControlFlow::Break(why) = each(name)
            {
                return Ok(ControlFlow::Break(why));
            }
            if next == 0 {
                break;
            }
            at += next as usize;
        }
    }
}

pub(super) fn kind(parent: &File, name: &OsStr) -> io::Result<Kind> {
    let file = create(
        parent,
        name,
        OBJ_CASE_INSENSITIVE,
        (
            FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        ),
        FILE_OPEN,
        0,
    )?;
    Ok(kind_of(file.metadata()?.file_attributes()))
}

fn kind_of(attributes: u32) -> Kind {
    if attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        Kind::Link
    } else if attributes & FILE_ATTRIBUTE_DIRECTORY != 0 {
        Kind::Directory
    } else {
        Kind::File
    }
}

pub(super) fn remove(parent: &File, name: &OsStr) -> io::Result<()> {
    let file = open(parent, name, Open::Remove)?;
    let information = FILE_DISPOSITION_INFO_EX {
        Flags: FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
    };
    // SAFETY: the handle has the right to delete, and the pointer and the length describe
    // `information`, the type that this class takes.
    let ok = unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileDispositionInfoEx,
            (&raw const information).cast(),
            size_of::<FILE_DISPOSITION_INFO_EX>() as u32,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// With POSIX semantics a file that somebody has open can be replaced too. NTFS and ReFS know them,
/// FAT and exFAT refuse the call.
pub(super) fn rename(from: &File, old: &OsStr, to: &File, new: &OsStr) -> io::Result<()> {
    let file = open(from, old, Open::Rename)?;
    let name: Vec<u16> = new.encode_wide().collect();
    let bytes = size_of_val(name.as_slice());
    let length = (offset_of!(FILE_RENAME_INFORMATION, FileName) + bytes)
        .max(size_of::<FILE_RENAME_INFORMATION>());
    // Words, because the structure needs their alignment.
    let mut buffer = vec![0_u64; length.div_ceil(size_of::<u64>())];
    let information = buffer.as_mut_ptr().cast::<FILE_RENAME_INFORMATION>();
    // SAFETY: the buffer is aligned, zeroed, and long enough for the structure with the whole name.
    // Nothing else points into it.
    unsafe {
        (*information).Anonymous.Flags =
            FILE_RENAME_REPLACE_IF_EXISTS | FILE_RENAME_POSIX_SEMANTICS;
        (*information).RootDirectory = to.as_raw_handle();
        (*information).FileNameLength = bytes as u32;
        let target = (&raw mut (*information).FileName).cast::<u16>();
        ptr::copy_nonoverlapping(name.as_ptr(), target, name.len());
    }
    let mut result = IO_STATUS_BLOCK::default();
    // SAFETY: both handles stay open through the synchronous call, and the pointer and the length
    // describe the buffer, which holds the type that this class takes.
    succeeded(unsafe {
        NtSetInformationFile(
            file.as_raw_handle(),
            &mut result,
            information.cast_const().cast(),
            length as u32,
            FileRenameInformationEx,
        )
    })
}

/// A rename would give the file the spelling of the path: another case, or a short name.
pub(super) fn stored_name(file: &File, _given: &OsStr) -> io::Result<OsString> {
    let mut path = vec![0_u16; 32 * 1024];
    // SAFETY: the handle stays open, and the pointer and the length describe the buffer.
    let length = unsafe {
        GetFinalPathNameByHandleW(
            file.as_raw_handle(),
            path.as_mut_ptr(),
            path.len() as u32,
            FILE_NAME_NORMALIZED | VOLUME_NAME_NONE,
        )
    };
    if length == 0 {
        return Err(io::Error::last_os_error());
    }
    let path = path.get(..length as usize).ok_or_else(invalid)?;
    let name = path.rsplit(|&c| c == 92).next().unwrap_or_default();
    Ok(OsString::from_wide(name))
}

/// A new file takes its access control list from the directory. A read-only file never gets here,
/// because it cannot be opened for writing.
pub(super) fn copy_mode(_from: &File, _to: &File) -> io::Result<()> {
    Ok(())
}

pub(super) fn links(file: &File) -> io::Result<u64> {
    let mut info = FILE_STANDARD_INFO::default();
    // SAFETY: file stays open and the buffer has the type and size required by FileStandardInfo.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FileStandardInfo,
            (&raw mut info).cast(),
            size_of::<FILE_STANDARD_INFO>() as u32,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(info.NumberOfLinks.into())
}

pub(super) fn sync(_directory: &File) -> io::Result<()> {
    Ok(())
}

pub(super) fn id(file: &File) -> io::Result<DirectoryId> {
    let mut info = FILE_ID_INFO::default();
    // SAFETY: file stays open and the buffer has the type and size required by FileIdInfo.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FileIdInfo,
            (&raw mut info).cast(),
            size_of::<FILE_ID_INFO>() as u32,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(DirectoryId(
        info.VolumeSerialNumber,
        u128::from_ne_bytes(info.FileId.Identifier),
    ))
}
