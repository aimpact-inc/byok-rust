#![allow(unsafe_code)]

use super::members::{Entry, Identity, Lineage, Mark, State};
use crate::process_tree::LOOK_EVERY;
use std::ffi::CStr;
use std::mem::{offset_of, size_of};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::{io, ptr};

/// Orphans go to launchd, and nothing can change that.
pub(super) const ADOPTS: bool = false;

pub(super) fn adopt_orphans() -> io::Result<()> {
    Ok(())
}

/// The parts of `struct kinfo_proc` from `<sys/sysctl.h>` that are used here. `libc` lacks it.
#[repr(C)]
#[derive(Clone, Copy)]
struct KinfoProc {
    start: libc::timeval,
    _before_flags: [u8; 16],
    flags: i32,
    stat: u8,
    _before_pid: [u8; 3],
    pid: i32,
    _before_parent: [u8; 516],
    parent: i32,
    _rest: [u8; 84],
}

const _: () = assert!(
    size_of::<KinfoProc>() == 648
        && offset_of!(KinfoProc, flags) == 32
        && offset_of!(KinfoProc, stat) == 36
        && offset_of!(KinfoProc, pid) == 40
        && offset_of!(KinfoProc, parent) == 560
);

/// `SSTOP` and `SZOMB` from `<sys/proc.h>`.
const STOPPED: u8 = 4;
const ZOMBIE: u8 = 5;
/// `P_WEXIT` from the same header.
const EXITING: i32 = 0x2000;

/// `struct proc_uniqidentifierinfo` and its flavor from XNU's `<sys/proc_info_private.h>`. No public
/// header has them, so every answer is checked for its size.
#[repr(C)]
#[derive(Clone, Copy, Default)]
struct UniqueIds {
    _uuid: [u8; 16],
    own: u64,
    creator: u64,
    version: u32,
    creator_version: u32,
    _reserved: [u64; 2],
}

const PROC_PIDUNIQIDENTIFIERINFO: libc::c_int = 17;

pub(super) fn boot() -> io::Result<String> {
    let mut value = [0_u8; 64];
    let mut size = value.len();
    // SAFETY: `value` is writable for `size` bytes and the name ends with NUL.
    let result = unsafe {
        libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr(),
            value.as_mut_ptr().cast(),
            &raw mut size,
            ptr::null_mut(),
            0,
        )
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    CStr::from_bytes_until_nul(&value)
        .ok()
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "the boot has no identity"))
}

/// Every process of the machine.
pub(super) fn processes() -> io::Result<Vec<Entry>> {
    let mut room = 1024;
    loop {
        match query(
            &mut [libc::CTL_KERN, libc::KERN_PROC, libc::KERN_PROC_ALL],
            room,
        ) {
            Err(error) if error.raw_os_error() == Some(libc::ENOMEM) => room *= 2,
            result => return result?.iter().map(entry).collect(),
        }
    }
}

pub(super) fn read(pid: i32) -> io::Result<Option<Entry>> {
    query_one(pid)?.as_ref().map(entry).transpose()
}

fn query_one(pid: i32) -> io::Result<Option<KinfoProc>> {
    let mut name = [libc::CTL_KERN, libc::KERN_PROC, libc::KERN_PROC_PID, pid];
    Ok(query(&mut name, 1)?.pop())
}

fn query(name: &mut [libc::c_int], room: usize) -> io::Result<Vec<KinfoProc>> {
    let mut found = Vec::<KinfoProc>::with_capacity(room);
    let mut size = room * size_of::<KinfoProc>();
    // SAFETY: `name` and its length describe one array, and `found` is writable for `size` bytes.
    let result = unsafe {
        libc::sysctl(
            name.as_mut_ptr(),
            name.len() as libc::c_uint,
            found.as_mut_ptr().cast(),
            &raw mut size,
            ptr::null_mut(),
            0,
        )
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the kernel wrote `size` bytes of whole records, and every bit pattern is a valid one.
    unsafe { found.set_len(size / size_of::<KinfoProc>()) };
    Ok(found)
}

fn entry(process: &KinfoProc) -> io::Result<Entry> {
    Ok(Entry {
        id: Identity {
            pid: process.pid,
            start: process.start.tv_sec as u64 * 1_000_000 + process.start.tv_usec as u64,
        },
        parent: process.parent,
        session: session(process.pid),
        state: match process.stat {
            ZOMBIE => State::Ended,
            STOPPED => State::Stopped,
            _ => State::Running,
        },
        exiting: process.flags & EXITING != 0,
        lineage: lineage(process)?,
    })
}

/// `None` when the process was collected since the table was read. For one that is still there, no
/// answer is an error: without its creator it could be a member that nobody recognizes.
fn lineage(process: &KinfoProc) -> io::Result<Option<Lineage>> {
    /// The argument of the flavor that makes the kernel answer for a dead process too.
    const DEAD_TOO: u64 = 1;

    let pid = process.pid;
    let mut ids = UniqueIds::default();
    let size = size_of::<UniqueIds>() as libc::c_int;
    // SAFETY: `ids` is writable for `size` bytes.
    let written = unsafe {
        libc::proc_pidinfo(
            pid,
            PROC_PIDUNIQIDENTIFIERINFO,
            DEAD_TOO,
            (&raw mut ids).cast(),
            size,
        )
    };
    if written == size {
        return Ok(Some(Lineage {
            own: Mark {
                unique: ids.own,
                version: ids.version,
            },
            creator: Mark {
                unique: ids.creator,
                version: ids.creator_version,
            },
        }));
    }
    let error = io::Error::last_os_error();
    let is_there = query_one(pid)?.is_some_and(|now| {
        (now.start.tv_sec, now.start.tv_usec) == (process.start.tv_sec, process.start.tv_usec)
    });
    if !is_there {
        return Ok(None);
    }
    Err(io::Error::other(format!(
        "macOS does not tell the unique id of process {pid}: {written} bytes, {error}"
    )))
}

/// `None` when the process has ended.
fn session(pid: i32) -> Option<i32> {
    // SAFETY: `getsid` takes no pointer.
    let session = unsafe { libc::getsid(pid) };
    (session > 0).then_some(session)
}

/// Wakes up when a watched process forks.
#[derive(Debug)]
pub(super) struct Watch(OwnedFd);

impl Watch {
    pub(super) fn new() -> io::Result<Self> {
        // SAFETY: `kqueue` takes no argument.
        let queue = unsafe { libc::kqueue() };
        if queue < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the descriptor is new and nobody else owns it. macOS never inherits a kqueue.
        Ok(Self(unsafe { OwnedFd::from_raw_fd(queue) }))
    }

    /// Returns whether to look again at once: the process may have forked before.
    pub(super) fn add(&self, pid: i32) -> bool {
        let change = event(pid);
        // SAFETY: `change` is one valid event, and no event is received. An error means that the
        // process has ended, which the next look finds out.
        unsafe {
            libc::kevent(
                self.0.as_raw_fd(),
                &raw const change,
                1,
                ptr::null_mut(),
                0,
                ptr::null(),
            );
        }
        true
    }

    pub(super) fn wait(&self) {
        let mut forked = event(0);
        let limit = libc::timespec {
            tv_sec: LOOK_EVERY.as_secs() as libc::time_t,
            tv_nsec: 0,
        };
        // SAFETY: `forked` has room for the one event that is asked for.
        unsafe {
            libc::kevent(
                self.0.as_raw_fd(),
                ptr::null(),
                0,
                &raw mut forked,
                1,
                &raw const limit,
            );
        }
    }
}

fn event(pid: i32) -> libc::kevent {
    libc::kevent {
        ident: pid as libc::uintptr_t,
        filter: libc::EVFILT_PROC,
        flags: libc::EV_ADD | libc::EV_CLEAR,
        fflags: libc::NOTE_FORK,
        data: 0,
        udata: ptr::null_mut(),
    }
}
