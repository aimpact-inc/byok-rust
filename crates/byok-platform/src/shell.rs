//! The shell that reads a command line.
//!
//! It is no sandbox: what it runs has every right of the user, on every file and on the network.

use crate::process_tree::Root;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io;
use std::path::PathBuf;

/// The root of a tree that runs `line` in bash, or in sh where there is no bash. Its exit status is
/// the one of the last command.
#[cfg(unix)]
pub fn root(line: &str, env: BTreeMap<OsString, OsString>, cwd: PathBuf) -> io::Result<Root> {
    let bash = PathBuf::from("/bin/bash");
    let program = if bash.exists() {
        bash
    } else {
        "/bin/sh".into()
    };
    Ok(Root {
        program,
        args: vec!["-c".into(), line.into()],
        env,
        cwd,
    })
}

/// The root of a tree that runs `line` in Windows PowerShell. Its exit status is the one of the last
/// command.
#[cfg(windows)]
pub fn root(line: &str, env: BTreeMap<OsString, OsString>, cwd: PathBuf) -> io::Result<Root> {
    let system = env
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("SystemRoot"))
        .map(|(_, value)| PathBuf::from(value))
        .ok_or_else(|| io::Error::other("the environment has no SystemRoot"))?;
    // Otherwise the output is in the code page of the console, and a program that fails gives 1.
    let line = format!(
        "[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding $false\n\
         $ProgressPreference = 'SilentlyContinue'\n\
         {line}\n\
         if ($?) {{ exit 0 }} elseif ($LASTEXITCODE) {{ exit $LASTEXITCODE }} else {{ exit 1 }}"
    );
    Ok(Root {
        program: system.join(r"System32\WindowsPowerShell\v1.0\powershell.exe"),
        args: [
            "-NoLogo",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            &line,
        ]
        .map(OsString::from)
        .into(),
        env,
        cwd,
    })
}
