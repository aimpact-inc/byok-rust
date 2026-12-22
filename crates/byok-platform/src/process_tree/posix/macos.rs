#![allow(unsafe_code)]

use super::{Entry, Identity};
use crate::process_tree::LOOK_EVERY;
use std::collections::HashSet;
use std::ffi::CStr;
use std::mem::{offset_of, size_of};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::time::Duration;
use std::{io, ptr};

/// Orphans go to launchd, and nothing can change that.
pub(super) const ADOPTS: bool = false;

pub(super) fn adopt_orphans() -> io::Result<()> {
    Ok(())
}

/// Limits what a tree that forks all the time can cost its owner.
const PAUSE: Duration = Duration::from_millis(1);

/// The parts of `struct kinfo_proc` from `<sys/sysctl.h>` that are used here. `libc` lacks it.
#[repr(C)]
#[derive(Clone, Copy)]
struct KinfoProc {
    start: libc::timeval,
    _before_stat: [u8; 20],
    stat: u8,
    _before_pid: [u8; 3],
    pid: i32,
    _before_parent: [u8; 516],
    parent: i32,
    _rest: [u8; 84],
}

const _: () = assert!(
    size_of::<KinfoProc>() == 648
        && offset_of!(KinfoProc, stat) == 36
        && offset_of!(KinfoProc, pid) == 40
        && offset_of!(KinfoProc, parent) == 560
);

/// `SZOMB` from `<sys/proc.h>`.
const ZOMBIE: u8 = 5;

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
pub(super) fn table() -> io::Result<Vec<Entry>> {
    let mut room = 1024;
    loop {
        match processes(
            &mut [libc::CTL_KERN, libc::KERN_PROC, libc::KERN_PROC_ALL],
            room,
        ) {
            Err(error) if error.raw_os_error() == Some(libc::ENOMEM) => room *= 2,
            result => return result,
        }
    }
}

pub(super) fn read(pid: i32) -> io::Result<Option<Entry>> {
    let mut name = [libc::CTL_KERN, libc::KERN_PROC, libc::KERN_PROC_PID, pid];
    Ok(processes(&mut name, 1)?.pop())
}

fn processes(name: &mut [libc::c_int], room: usize) -> io::Result<Vec<Entry>> {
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
    Ok(found
        .iter()
        .map(|process| Entry {
            id: Identity {
                pid: process.pid,
                start: process.start.tv_sec as u64 * 1_000_000 + process.start.tv_usec as u64,
            },
            parent: process.parent,
            session: session(process.pid),
            running: process.stat != ZOMBIE,
        })
        .collect())
}

/// `None` when the process has ended.
fn session(pid: i32) -> Option<i32> {
    // SAFETY: `getsid` takes no pointer.
    let session = unsafe { libc::getsid(pid) };
    (session > 0).then_some(session)
}

/// Wakes up when a process of the tree forks.
#[derive(Debug)]
pub(super) struct Watch {
    queue: OwnedFd,
    watched: HashSet<Identity>,
}

impl Watch {
    pub(super) fn new() -> io::Result<Self> {
        // SAFETY: `kqueue` takes no argument.
        let queue = unsafe { libc::kqueue() };
        if queue < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the descriptor is new and nobody else owns it. macOS never inherits a kqueue.
        let queue = unsafe { OwnedFd::from_raw_fd(queue) };
        Ok(Self {
            queue,
            watched: HashSet::new(),
        })
    }

    /// Returns at once when it starts to watch a process, because that one may have forked before.
    pub(super) fn wait(&mut self, running: impl Iterator<Item = Identity>) {
        let running: HashSet<_> = running.collect();
        let mut added = false;
        for process in running.difference(&self.watched) {
            let change = event(process.pid);
            // SAFETY: `change` is one valid event, and no event is received. An error means that
            // the process has ended, which the next look at the tree finds out.
            unsafe {
                libc::kevent(
                    self.queue.as_raw_fd(),
                    &raw const change,
                    1,
                    ptr::null_mut(),
                    0,
                    ptr::null(),
                );
            }
            added = true;
        }
        self.watched = running;
        if !added {
            let mut forked = event(0);
            let limit = libc::timespec {
                tv_sec: LOOK_EVERY.as_secs() as libc::time_t,
                tv_nsec: 0,
            };
            // SAFETY: `forked` has room for the one event that is asked for.
            unsafe {
                libc::kevent(
                    self.queue.as_raw_fd(),
                    ptr::null(),
                    0,
                    &raw mut forked,
                    1,
                    &raw const limit,
                );
            }
        }
        std::thread::sleep(PAUSE);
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
