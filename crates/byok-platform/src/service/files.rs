//! The file that defines a service, and the programs that read it.

use super::{Result, ServiceError};
use std::fs;
use std::io;
use std::path::Path;
use std::process::{Command, Output, Stdio};

/// Without this line somebody else wrote the file.
pub(super) const MARK: &str = "Written by byok. `byok service install` replaces it.";

/// `None` when there is none.
pub(super) fn read(file: &Path) -> Result<Option<String>> {
    match fs::read_to_string(file) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Ok(text) if text.contains(MARK) => Ok(Some(text)),
        // What byok writes is UTF-8.
        Err(error) if error.kind() != io::ErrorKind::InvalidData => Err(error.into()),
        Ok(_) | Err(_) => Err(ServiceError::Foreign(file.to_owned())),
    }
}

/// The service manager reads the old text or the new one.
pub(super) fn write(file: &Path, text: &str) -> Result<()> {
    if let Some(directory) = file.parent() {
        fs::create_dir_all(directory)?;
    }
    let next = file.with_extension("byok-next");
    fs::write(&next, text)?;
    fs::rename(&next, file)?;
    Ok(())
}

pub(super) fn text<'t>(path: &'t Path, what: &'static str) -> Result<&'t str> {
    plain(path.to_str().ok_or(ServiceError::Text(what))?, what)
}

/// A line break could begin another setting.
pub(super) fn plain<'t>(text: &'t str, what: &'static str) -> Result<&'t str> {
    if text.contains(char::is_control) {
        return Err(ServiceError::Text(what));
    }
    Ok(text)
}

#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
pub(super) fn runtime_directory() -> std::path::PathBuf {
    let own = std::env::var_os("XDG_RUNTIME_DIR").filter(|own| !own.is_empty());
    // SAFETY: the call has no conditions and cannot fail.
    let user = || format!("/run/user/{}", unsafe { libc::getuid() }).into();
    own.unwrap_or_else(user).into()
}

pub(super) fn ask(program: &str, arguments: &[&str]) -> Result<Output> {
    let mut command = Command::new(program);
    // Its words are read, so they have to be the English ones.
    command.args(arguments).env("LC_ALL", "C");
    // `systemctl --user` finds its manager by this, and a shell of `su` or `cron` does not have it.
    #[cfg(target_os = "linux")]
    command.env("XDG_RUNTIME_DIR", runtime_directory());
    Ok(command.stdin(Stdio::null()).output()?)
}

pub(super) fn run(program: &str, arguments: &[&str]) -> Result<()> {
    let output = ask(program, arguments)?;
    if output.status.success() {
        return Ok(());
    }
    Err(refused(program, arguments, &output))
}

pub(super) fn refused(program: &str, arguments: &[&str], output: &Output) -> ServiceError {
    let said = if output.stderr.is_empty() {
        &output.stdout
    } else {
        &output.stderr
    };
    ServiceError::Manager {
        command: format!("{program} {}", arguments.join(" ")),
        said: format!(
            "{} ({})",
            String::from_utf8_lossy(said).trim(),
            output.status
        ),
    }
}
