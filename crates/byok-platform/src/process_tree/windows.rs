#![allow(unsafe_code)]

use super::{NotProven, POLL, SpawnError};
use std::io;
use std::mem::size_of;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::os::windows::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command};
use std::ptr;
use std::time::Instant;
use windows_sys::Win32::Foundation::{ERROR_NO_MORE_FILES, HANDLE, INVALID_HANDLE_VALUE};
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
    CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First, Thread32Next,
};
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JobObjectBasicAccountingInformation, JobObjectExtendedLimitInformation,
    QueryInformationJobObject, SetInformationJobObject, TerminateJobObject,
};
use windows_sys::Win32::System::Threading::{
    CREATE_NO_WINDOW, CREATE_SUSPENDED, OpenThread, ResumeThread, THREAD_SUSPEND_RESUME,
};

#[derive(Debug)]
pub(super) struct Trees;

impl Trees {
    pub(super) fn open(_records: &Path) -> io::Result<Self> {
        Ok(Self)
    }

    pub(super) fn spawn(&self, mut command: Command) -> Result<(Child, Tree), SpawnError> {
        let job = Job::new().map_err(SpawnError::Own)?;
        let mut child = command
            .creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW)
            .spawn()
            .map_err(SpawnError::Start)?;
        if let Err(error) = job.assign(&child).and_then(|()| resume(child.id())) {
            let _ = child.kill();
            let _ = child.wait();
            return Err(SpawnError::Own(error));
        }
        Ok((child, Tree(job)))
    }

    /// The last handle to a Job closes when its owner dies, and then the kernel terminates every
    /// process in it. No name is left through which the next start could ask.
    pub(super) fn end_orphans(&self, _deadline: Instant) -> Result<(), NotProven> {
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct Tree(Job);

impl Tree {
    pub(super) fn is_gone(&self, root: &mut Child) -> bool {
        matches!(self.0.running(), Ok(0)) && matches!(root.try_wait(), Ok(Some(_)))
    }

    pub(super) fn end(&mut self, root: &mut Child, deadline: Instant) -> Result<(), NotProven> {
        let unknown = |error: io::Error| NotProven(error.to_string());
        loop {
            let running = self.0.running().map_err(unknown)?;
            if running == 0 && root.try_wait().map_err(unknown)?.is_some() {
                return Ok(());
            }
            self.0.terminate().map_err(unknown)?;
            if Instant::now() >= deadline {
                return Err(NotProven(format!("{running} processes still run")));
            }
            std::thread::sleep(POLL);
        }
    }
}

/// The handle is not inheritable, so the owner holds the only one.
#[derive(Debug)]
struct Job(OwnedHandle);

impl Job {
    fn new() -> io::Result<Self> {
        // SAFETY: both arguments may be null.
        let job = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
        if job.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the handle is valid and nobody else owns it.
        let job = Self(unsafe { OwnedHandle::from_raw_handle(job) });
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: the pointer and the length describe `limits`, the type that this class takes.
        let result = unsafe {
            SetInformationJobObject(
                job.handle(),
                JobObjectExtendedLimitInformation,
                (&raw const limits).cast(),
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        };
        succeeded(result)?;
        Ok(job)
    }

    fn handle(&self) -> HANDLE {
        self.0.as_raw_handle()
    }

    fn assign(&self, child: &Child) -> io::Result<()> {
        // SAFETY: both handles stay open during the call.
        succeeded(unsafe { AssignProcessToJobObject(self.handle(), child.as_raw_handle()) })
    }

    fn terminate(&self) -> io::Result<()> {
        // SAFETY: the handle stays open during the call.
        succeeded(unsafe { TerminateJobObject(self.handle(), 1) })
    }

    /// How many processes are in the Job, with those in Jobs that a member made.
    fn running(&self) -> io::Result<u32> {
        let mut information = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: the pointer and the length describe `information`, the type that this class
        // fills. The returned length may be null.
        let result = unsafe {
            QueryInformationJobObject(
                self.handle(),
                JobObjectBasicAccountingInformation,
                (&raw mut information).cast(),
                size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                ptr::null_mut(),
            )
        };
        succeeded(result)?;
        Ok(information.ActiveProcesses)
    }
}

/// Starts the threads of a suspended process. `Command` does not give out the thread handle.
fn resume(pid: u32) -> io::Result<()> {
    // SAFETY: the call takes no pointer.
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    if snapshot == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the handle is valid and nobody else owns it.
    let snapshot = unsafe { OwnedHandle::from_raw_handle(snapshot) };
    let mut thread = THREADENTRY32 {
        dwSize: size_of::<THREADENTRY32>() as u32,
        ..Default::default()
    };
    let mut resumed = false;
    // SAFETY: `thread` is writable and `dwSize` holds its size.
    let mut found = unsafe { Thread32First(snapshot.as_raw_handle(), &raw mut thread) };
    while found != 0 {
        if thread.th32OwnerProcessID == pid {
            resume_thread(thread.th32ThreadID)?;
            resumed = true;
        }
        // SAFETY: as above.
        found = unsafe { Thread32Next(snapshot.as_raw_handle(), &raw mut thread) };
    }
    let end = io::Error::last_os_error();
    if end.raw_os_error() != Some(ERROR_NO_MORE_FILES as i32) {
        return Err(end);
    }
    if !resumed {
        return Err(io::Error::other("the new process has no thread"));
    }
    Ok(())
}

fn resume_thread(id: u32) -> io::Result<()> {
    // SAFETY: the call takes no pointer.
    let thread = unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, id) };
    if thread.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the handle is valid and nobody else owns it.
    let thread = unsafe { OwnedHandle::from_raw_handle(thread) };
    // SAFETY: the handle has the right to resume.
    if unsafe { ResumeThread(thread.as_raw_handle()) } == u32::MAX {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn succeeded(result: i32) -> io::Result<()> {
    if result == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
