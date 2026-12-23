//! A program that the service manager of the user keeps running: launchd on macOS, systemd on Linux.
//! It starts with the login of the user, and again ten seconds after it ended with another exit code
//! than 0. A program that does not want to be started again ends with 0.
//!
//! The service manager gives it little of what the shell of the user sets up, see
//! [`login_shell`](crate::login_shell).
//!
//! Each call asks the service manager itself. Nothing remembers a state beside it.

#[cfg(target_os = "macos")]
mod launchd;
#[cfg(target_os = "macos")]
use launchd as sys;
#[cfg(target_os = "linux")]
mod systemd;
#[cfg(target_os = "linux")]
use systemd as sys;
#[cfg(any(target_os = "macos", target_os = "linux"))]
mod files;

use std::io;
use std::path::PathBuf;

/// How long the program may take to end after SIGTERM. Then it is killed with everything that it
/// started.
pub const STOP_WITHIN_SECONDS: u32 = 60;

/// What the service manager starts.
#[derive(Clone, Debug)]
pub struct Definition {
    /// For a person, in one line.
    pub description: String,
    /// Absolute. When it leads through a link, an update can move the link and leave the service as
    /// it is.
    pub program: PathBuf,
    /// Every user of the machine can read them.
    pub arguments: Vec<String>,
    /// An existing directory, in which the program runs. What it writes to its standard error goes to
    /// the journal of the user on Linux and nowhere on macOS, so it needs a log of its own.
    pub directory: PathBuf,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    NotInstalled,
    /// Until the next login, or for good when the program ended with 0.
    Stopped,
    /// It ended, and the service manager starts it again soon.
    Waiting,
    Running(u32),
}

#[derive(Debug, thiserror::Error)]
pub enum ServiceError {
    #[error(
        "the name of a service has 1 to 100 letters, digits, `.`, `-` or `_`, and begins with a letter or a digit"
    )]
    Name,
    #[error("the service is not installed")]
    NotInstalled,
    /// Somebody else wrote the file of a service with this name.
    #[error("{} is not from byok", .0.display())]
    Foreign(PathBuf),
    #[error("{0} cannot be written into the file of a service")]
    Text(&'static str),
    #[error("the service did not end in time")]
    TimedOut,
    #[error("`{command}` failed: {said}")]
    Manager { command: String, said: String },
    #[error("byok has no service on this system")]
    Unsupported,
    #[error(transparent)]
    Io(#[from] io::Error),
}

type Result<T, E = ServiceError> = std::result::Result<T, E>;

/// The service with one name, installed or not. It belongs to the current user.
#[derive(Clone, Debug)]
pub struct Service {
    name: String,
}

impl Service {
    /// The label of launchd, and the name of the unit of systemd.
    pub fn named(name: &str) -> Result<Self> {
        let is_inner = |c: char| c.is_ascii_alphanumeric() || "._-".contains(c);
        let starts_well = name.starts_with(|c: char| c.is_ascii_alphanumeric());
        if !starts_well || name.len() > 100 || !name.chars().all(is_inner) {
            return Err(ServiceError::Name);
        }
        let name = name.to_owned();
        Ok(Self { name })
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
impl Service {
    /// Where the definition is.
    pub fn file(&self) -> Result<PathBuf> {
        let home = std::env::home_dir().filter(|home| home.is_absolute());
        let home = home.ok_or_else(|| io::Error::other("there is no home directory"))?;
        Ok(sys::directory(&home).join(sys::file_name(&self.name)))
    }

    /// Installs the service, or replaces it, and starts it.
    pub fn install(&self, definition: &Definition) -> Result<()> {
        let text = sys::render(&self.name, definition)?;
        let file = self.file()?;
        files::check(&file)?;
        files::write(&file, &text)?;
        sys::load(&self.name, &file)
    }

    /// Stops the service and forgets it. A service that is not installed is no error.
    pub fn uninstall(&self) -> Result<()> {
        let file = self.file()?;
        if files::check(&file)? {
            sys::unload(&self.name)?;
            std::fs::remove_file(&file)?;
            sys::forget()?;
        }
        Ok(())
    }

    /// A service that runs goes on.
    pub fn start(&self) -> Result<()> {
        sys::start(&self.name, &self.installed()?)
    }

    /// Returns when the program has ended. The next login starts it again.
    pub fn stop(&self) -> Result<()> {
        self.installed()?;
        sys::stop(&self.name)
    }

    pub fn restart(&self) -> Result<()> {
        let file = self.installed()?;
        sys::stop(&self.name)?;
        sys::start(&self.name, &file)
    }

    pub fn state(&self) -> Result<State> {
        if !files::check(&self.file()?)? {
            return Ok(State::NotInstalled);
        }
        sys::state(&self.name)
    }

    /// `true` when the service would outlive the last login of the user if somebody ran
    /// `loginctl enable-linger`. A user agent of launchd never does.
    pub fn needs_linger(&self) -> Result<bool> {
        sys::needs_linger()
    }

    fn installed(&self) -> Result<PathBuf> {
        let file = self.file()?;
        match files::check(&file)? {
            true => Ok(file),
            false => Err(ServiceError::NotInstalled),
        }
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
#[allow(clippy::unused_self)]
impl Service {
    pub fn file(&self) -> Result<PathBuf> {
        Err(ServiceError::Unsupported)
    }

    pub fn install(&self, _: &Definition) -> Result<()> {
        Err(ServiceError::Unsupported)
    }

    pub fn uninstall(&self) -> Result<()> {
        Err(ServiceError::Unsupported)
    }

    pub fn start(&self) -> Result<()> {
        Err(ServiceError::Unsupported)
    }

    pub fn stop(&self) -> Result<()> {
        Err(ServiceError::Unsupported)
    }

    pub fn restart(&self) -> Result<()> {
        Err(ServiceError::Unsupported)
    }

    pub fn state(&self) -> Result<State> {
        Err(ServiceError::Unsupported)
    }

    pub fn needs_linger(&self) -> Result<bool> {
        Err(ServiceError::Unsupported)
    }
}
