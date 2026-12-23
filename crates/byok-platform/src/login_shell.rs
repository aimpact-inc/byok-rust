//! What the login shell of the user sets up: the `PATH` with the programs that the user installed, and
//! the variables of the files that the shell reads. A service manager gives a program neither.
#![allow(unsafe_code)]

use std::collections::BTreeMap;
use std::ffi::{CStr, OsStr, OsString};
use std::io::{self, Read as _};
use std::os::unix::ffi::{OsStrExt as _, OsStringExt as _};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// These take `-i -l -c`, and the line below means the same in each.
const KNOWN: [&str; 6] = ["bash", "dash", "fish", "ksh", "sh", "zsh"];
/// What the files of the shell print comes before the first or after the last one.
const FRAME: &str = "--byok-environment--";
const MAX_BYTES: u64 = 1 << 20;

/// No variant holds a value of the environment.
#[derive(Debug, thiserror::Error)]
pub enum LoginShellError {
    #[error("the system does not know the login shell of this user")]
    Unknown,
    #[error("the login shell {} is none of bash, dash, fish, ksh, sh and zsh", .0.display())]
    Unsupported(PathBuf),
    #[error("the login shell did not end in time, so a file that it reads may wait for something")]
    TimedOut,
    #[error("the login shell printed no environment")]
    Garbled,
    #[error("the login shell: {0}")]
    Io(#[from] io::Error),
}

/// Runs the login shell once, with the environment of this process. The user may have written any
/// command into its files, so whatever it started there ends with it.
pub fn environment(within: Duration) -> Result<BTreeMap<OsString, OsString>, LoginShellError> {
    let shell = shell().ok_or(LoginShellError::Unknown)?;
    let name = shell.file_name().and_then(OsStr::to_str);
    if !name.is_some_and(|name| KNOWN.contains(&name)) {
        return Err(LoginShellError::Unsupported(shell));
    }
    capture(&shell, within)
}

/// From the account and not from `$SHELL`, which any program can set.
fn shell() -> Option<PathBuf> {
    let mut buffer = vec![0; 16 * 1024];
    // SAFETY: all zeros is a valid value of this plain C structure.
    let mut account: libc::passwd = unsafe { std::mem::zeroed() };
    let mut found = std::ptr::null_mut();
    // SAFETY: every pointer lives through the call, which writes at most `buffer.len()` bytes.
    let error = unsafe {
        libc::getpwuid_r(
            libc::getuid(),
            &mut account,
            buffer.as_mut_ptr(),
            buffer.len(),
            &mut found,
        )
    };
    if error != 0 || found.is_null() || account.pw_shell.is_null() {
        return None;
    }
    // SAFETY: the call gave a text with a NUL inside `buffer`, which is still there.
    let shell = unsafe { CStr::from_ptr(account.pw_shell) };
    let shell = PathBuf::from(OsStr::from_bytes(shell.to_bytes()));
    shell.is_absolute().then_some(shell)
}

fn capture(
    shell: &Path,
    within: Duration,
) -> Result<BTreeMap<OsString, OsString>, LoginShellError> {
    let deadline = Instant::now() + within;
    // By its path, because the files of the shell may have changed the `PATH`.
    let line = format!("printf %s {FRAME}; /usr/bin/env -0; printf %s {FRAME}");
    let mut command = Command::new(shell);
    command.args(["-i", "-l", "-c", &line]).env("SHELL", shell);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    // An interactive shell would stop itself to get at the terminal of somebody else.
    // SAFETY: the closure only makes a system call that is allowed between fork and exec.
    unsafe {
        command.pre_exec(|| match libc::setsid() {
            -1 => Err(io::Error::last_os_error()),
            _ => Ok(()),
        });
    }
    let mut child = command.spawn()?;
    let session = libc::pid_t::try_from(child.id()).map_err(io::Error::other)?;
    let output = child.stdout.take();
    let (sender, receiver) = mpsc::channel();
    // It ends when the last process with the pipe does.
    std::thread::spawn(move || {
        let (mut bytes, mut chunk) = (Vec::new(), [0; 8192]);
        let Some(mut output) = output.map(|output| output.take(MAX_BYTES)) else {
            return;
        };
        while let Ok(length @ 1..) = output.read(&mut chunk) {
            bytes.extend_from_slice(&chunk[..length]);
            if let Some(found) = parse(&bytes) {
                let _ = sender.send(found);
                return;
            }
        }
    });
    let left = deadline.saturating_duration_since(Instant::now());
    let found = receiver.recv_timeout(left);
    // SAFETY: the process is a child that nobody has waited for, so its number is still its own.
    unsafe { libc::kill(-session, libc::SIGKILL) };
    child.wait()?;
    found.map_err(|error| match error {
        mpsc::RecvTimeoutError::Timeout => LoginShellError::TimedOut,
        mpsc::RecvTimeoutError::Disconnected => LoginShellError::Garbled,
    })
}

/// `None` until both frames are there.
fn parse(bytes: &[u8]) -> Option<BTreeMap<OsString, OsString>> {
    let frame = FRAME.as_bytes();
    let find = |from: usize| {
        let mut windows = bytes.get(from..)?.windows(frame.len());
        Some(from + windows.position(|window| window == frame)?)
    };
    let start = find(0)? + frame.len();
    let entries = bytes[start..find(start)?].split(|byte| *byte == 0);
    let entries = entries.filter_map(|entry| {
        let at = entry.iter().position(|byte| *byte == b'=')?;
        let text = |bytes: &[u8]| OsString::from_vec(bytes.to_vec());
        Some((text(&entry[..at]), text(&entry[at + 1..])))
    });
    Some(entries.collect())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt as _;

    /// A shell that reads files like those of a user.
    fn shell(directory: &Path, files: &str) -> PathBuf {
        let path = directory.join("shell");
        let script =
            format!("#!/bin/sh\n{files}\nwhile [ \"$1\" != -c ]; do shift; done\neval \"$2\"\n");
        fs::write(&path, script).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        path
    }

    #[test]
    fn the_environment_is_the_one_after_the_files_of_the_user() {
        let directory = tempfile::tempdir().unwrap();
        let files =
            "echo Welcome; export PATH=/own/bin:$PATH ODD='a\nb=c'; sleep 600 & echo $! > pid";
        let shell = shell(
            directory.path(),
            &files.replace("pid", &format!("{:?}", directory.path().join("pid"))),
        );
        let found = capture(&shell, Duration::from_secs(60)).unwrap();
        let value = |name: &str| found.get(OsStr::new(name)).and_then(|value| value.to_str());
        assert!(value("PATH").unwrap().starts_with("/own/bin:"));
        assert_eq!(value("ODD"), Some("a\nb=c"));
        // Nothing of it stays, although it held the pipe.
        let left = fs::read_to_string(directory.path().join("pid")).unwrap();
        let state = Command::new("ps")
            .args(["-o", "state=", "-p", left.trim()])
            .output();
        let state = String::from_utf8(state.unwrap().stdout).unwrap();
        assert!(state.is_empty() || state.starts_with('Z'), "{state}");
    }

    #[test]
    fn a_shell_that_waits_or_says_nothing_is_an_error() {
        let directory = tempfile::tempdir().unwrap();
        let waits = shell(directory.path(), "sleep 600");
        let found = capture(&waits, Duration::from_millis(500));
        assert!(matches!(found, Err(LoginShellError::TimedOut)), "{found:?}");
        let ends = shell(directory.path(), "exit 0");
        let found = capture(&ends, Duration::from_secs(60));
        assert!(matches!(found, Err(LoginShellError::Garbled)), "{found:?}");
    }

    /// The one of whoever runs the test, or of the build machine.
    #[test]
    fn the_real_login_shell_answers() {
        let found = environment(Duration::from_secs(60)).unwrap();
        assert!(found.contains_key(OsStr::new("PATH")));
    }
}
