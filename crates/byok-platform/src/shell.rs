//! Bash, for the command lines of an agent.
//!
//! It is no sandbox: what it runs has every right of the user, on every file and on the network.

use crate::process_tree::Root;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io;
use std::path::PathBuf;
use std::process::ExitStatus;

type Env = BTreeMap<OsString, OsString>;

fn variable<'a>(env: &'a Env, name: &str) -> Option<&'a OsString> {
    let mut found = env.iter().filter(|(key, _)| key.eq_ignore_ascii_case(name));
    found.next().map(|(_, value)| value)
}

fn on_path(env: &Env, program: &str) -> impl Iterator<Item = PathBuf> {
    let directories = variable(env, "PATH").map(std::env::split_paths);
    let programs = directories
        .into_iter()
        .flatten()
        .map(move |d| d.join(program));
    programs.filter(|program| program.is_absolute() && program.is_file())
}

/// The root of a tree that runs `line` in bash, or in sh where there is no bash.
#[cfg(unix)]
pub fn bash(line: &str, env: Env, cwd: PathBuf) -> io::Result<Root> {
    let program = Some(PathBuf::from("/bin/bash"))
        .filter(|bash| bash.exists())
        .or_else(|| on_path(&env, "bash").next())
        .unwrap_or_else(|| "/bin/sh".into());
    Ok(Root {
        program,
        args: vec!["-c".into(), line.into()],
        env,
        cwd,
    })
}

/// The root of a tree that runs `line` in the bash of Git for Windows, or in another one on the
/// PATH. The launchers of WSL are left out: what they start runs in a virtual machine, where no
/// process tree of this system reaches it.
///
/// All bash processes of a user share one `/tmp`: the `TMP` of the first of them that still runs.
/// When that directory is removed, every bash begins its output with a warning.
#[cfg(windows)]
pub fn bash(line: &str, mut env: Env, cwd: PathBuf) -> io::Result<Root> {
    const LINE: &str = "PI_BASH_COMMAND";
    let installed = ["ProgramFiles", "ProgramFiles(x86)"]
        .into_iter()
        .filter_map(|name| variable(&env, name))
        .map(|directory| PathBuf::from(directory).join(r"Git\bin\bash.exe"));
    // `git.exe` is in `cmd`, `bin` or `mingw64\bin` of the installation.
    let beside_git = on_path(&env, "git.exe").flat_map(|git| {
        let roots = git.ancestors().skip(2).take(2);
        roots
            .map(|root| root.join(r"bin\bash.exe"))
            .collect::<Vec<_>>()
    });
    let other = on_path(&env, "bash.exe").filter(|bash| {
        !bash.components().any(|part| {
            ["System32", "Sysnative", "WindowsApps"]
                .iter()
                .any(|name| part.as_os_str().eq_ignore_ascii_case(name))
        })
    });
    let program = installed
        .chain(beside_git)
        .chain(other)
        .find(|bash| bash.is_file())
        .ok_or_else(|| {
            io::Error::other(
                "No bash shell found. Install Git for Windows \
                 (https://git-scm.com/download/win), or add your bash to PATH (Cygwin, MSYS2).",
            )
        })?;
    env.insert(LINE.into(), line.into());
    Ok(Root {
        program,
        // These builds of bash cut a long argument without a word, so the line comes in a
        // variable, which its children do not get.
        args: vec![
            "-c".into(),
            format!(
                ": \"${{{LINE}?the command was not passed in {LINE}}}\"; \
                 eval -- \"unset {LINE}; ${LINE}\""
            )
            .into(),
        ],
        env,
        cwd,
    })
}

/// As a shell tells it: 128 and the number of the signal that ended the process.
#[cfg(unix)]
pub fn exit_code(status: ExitStatus) -> i32 {
    use std::os::unix::process::ExitStatusExt;
    let signal = || 128 + status.signal().unwrap_or_default();
    status.code().unwrap_or_else(signal)
}

#[cfg(windows)]
pub fn exit_code(status: ExitStatus) -> i32 {
    status.code().unwrap_or(1)
}

/// What a path that bash printed is for other programs.
#[cfg(unix)]
pub fn native_path(path: &str) -> Cow<'_, str> {
    path.into()
}

/// What a path that bash printed is for other programs: `/c/x`, `/mnt/c/x` and `/cygdrive/c/x` are
/// `C:\x`.
#[cfg(windows)]
pub fn native_path(path: &str) -> Cow<'_, str> {
    let converted = || {
        if path.contains('\\') {
            return None;
        }
        let rest = path.strip_prefix('/')?;
        let rest = rest
            .strip_prefix("mnt/")
            .or_else(|| rest.strip_prefix("cygdrive/"))
            .unwrap_or(rest);
        let (drive, below) = rest.split_once('/').unwrap_or((rest, ""));
        let drive = drive
            .parse::<char>()
            .ok()
            .filter(char::is_ascii_alphabetic)?;
        let below = below.replace('/', "\\");
        Some(format!("{}:\\{below}", drive.to_ascii_uppercase()))
    };
    converted().map_or(path.into(), Cow::Owned)
}

#[cfg(windows)]
#[test]
fn a_path_of_bash_is_translated() {
    for (path, native) in [
        ("/c/a/b", r"C:\a\b"),
        ("/mnt/d", r"D:\"),
        ("/cygdrive/e/x", r"E:\x"),
        ("/tmp/x", "/tmp/x"),
        ("a/b", "a/b"),
    ] {
        assert_eq!(native_path(path), native);
    }
}
