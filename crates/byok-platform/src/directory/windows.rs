#![allow(unsafe_code)]

use super::{DirectoryId, Open, invalid};
use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::size_of;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::path::{Component, Components, Prefix};
use std::ptr;
use windows_sys::Wdk::Foundation::OBJECT_ATTRIBUTES;
use windows_sys::Wdk::Storage::FileSystem::{
    FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE, FILE_OPEN, FILE_OPEN_IF, FILE_OPEN_REPARSE_POINT,
    FILE_SYNCHRONOUS_IO_NONALERT, NtCreateFile,
};
use windows_sys::Win32::Foundation::{
    OBJ_CASE_INSENSITIVE, OBJ_DONT_REPARSE, RtlNtStatusToDosError, UNICODE_STRING,
};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_FLAG_OPEN_REPARSE_POINT, FILE_GENERIC_READ, FILE_GENERIC_WRITE, FILE_ID_INFO,
    FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_TRAVERSE,
    FileIdInfo, GetFileInformationByHandleEx, SYNCHRONIZE,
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

pub(super) fn anchor(parts: &mut Components<'_>) -> io::Result<File> {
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
    let drive = format!(r"{}:\", char::from(disk));
    checked(
        OpenOptions::new()
            .access_mode(TRAVERSE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(drive)?,
    )
}

pub(super) fn open(parent: &File, name: &OsStr, mode: Open) -> io::Result<File> {
    // NtCreateFile accepts streams and treats backslash as a separator even for verbatim paths.
    let mut wide: Vec<u16> = name.encode_wide().collect();
    if wide.iter().any(|&c| matches!(c, 0 | 47 | 58 | 92)) || matches!(wide.last(), Some(32 | 46)) {
        return Err(invalid());
    }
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
        Attributes: OBJ_CASE_INSENSITIVE | OBJ_DONT_REPARSE,
        ..Default::default()
    };
    let (access, disposition, kind) = match mode {
        Open::Directory => (TRAVERSE, FILE_OPEN, FILE_DIRECTORY_FILE),
        Open::CreateDirectory => (TRAVERSE, FILE_OPEN_IF, FILE_DIRECTORY_FILE),
        Open::Read => (FILE_GENERIC_READ, FILE_OPEN, FILE_NON_DIRECTORY_FILE),
        Open::ReadWrite | Open::Lock => (
            FILE_GENERIC_READ | FILE_GENERIC_WRITE,
            FILE_OPEN_IF,
            FILE_NON_DIRECTORY_FILE,
        ),
    };
    let mut share = FILE_SHARE_READ | FILE_SHARE_WRITE;
    if !matches!(mode, Open::Lock) {
        share |= FILE_SHARE_DELETE;
    }
    let mut handle = ptr::null_mut();
    let mut result = IO_STATUS_BLOCK::default();
    // SAFETY: the directory, counted UTF-16 buffer and attributes stay alive through the
    // synchronous call. Both output pointers refer to writable storage of the declared types.
    let status = unsafe {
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
    };
    if status < 0 {
        // SAFETY: this accepts the NTSTATUS returned by NtCreateFile.
        return Err(io::Error::from_raw_os_error(
            unsafe { RtlNtStatusToDosError(status) } as i32,
        ));
    }
    // SAFETY: on success NtCreateFile transfers a fresh handle to the caller.
    checked(unsafe { File::from_raw_handle(handle) })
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
