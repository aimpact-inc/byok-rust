//! `byok service`, and what `byok run --as-service` does before and around its work.

use crate::config::Config;
use crate::failure::{Exit, Failure};
use crate::{pairing, say};
use byok_device::identity::{Secrets, stored};
use byok_platform::service::{Definition, Service, ServiceError, State};
#[cfg(unix)]
use std::ffi::OsStr;
use std::ffi::OsString;
use std::fmt::{Display, Write as _};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Both are in the device root.
const LOG: &str = "service.log";
/// How often the service was started without coming to rest.
const STARTS: &str = "service-starts";
/// The log and the one before it have at most this size and what one minute adds.
const LOG_BYTES: u64 = 1 << 20;
/// A device that ran this long, or stopped in order, has come to rest.
const RESTED_AFTER: Duration = Duration::from_secs(10 * 60);
/// Tells the process that the preparation is done. No agent gets it, see `environment::of_agents`.
const PREPARED: &str = "BYOK_SERVICE";

#[derive(Debug, clap::Args)]
pub(crate) struct Options {
    /// The name of the service for launchd or systemd. A second device on this machine needs another
    #[arg(long, global = true, default_value = "byok", value_parser = Service::named)]
    name: Service,
    #[command(subcommand)]
    action: Action,
}

#[derive(Debug, clap::Subcommand)]
enum Action {
    /// Installs `byok run` with the --config, --root and --key-file of this command as a service of
    /// your user, or replaces it, and starts it. It starts with your login, and again after a crash
    Install,
    /// Starts the installed service, also after it gave up
    Start,
    /// Stops it and waits for its agents to end. Your next login starts it again
    Stop,
    Restart,
    /// Shows if it runs, and where its log is
    Status,
    /// Stops it and removes it. The pairing and the log stay
    Uninstall,
}

impl From<ServiceError> for Failure {
    fn from(error: ServiceError) -> Self {
        let exit = match error {
            ServiceError::Name | ServiceError::Text(_) => Exit::Usage,
            ServiceError::TimedOut => Exit::Undecided,
            ServiceError::NotInstalled => {
                return Self::new(Exit::Failed, error)
                    .hint("Install it with `byok service install`");
            }
            ServiceError::Foreign(_) => {
                return Self::new(Exit::Failed, error).hint("Choose another name with --name");
            }
            ServiceError::Manager { .. } | ServiceError::Unsupported | ServiceError::Io(_) => {
                Exit::Failed
            }
        };
        Self::new(exit, error)
    }
}

/// Where the options of the command and its config file lead to.
pub(crate) struct Place<'p> {
    /// The options as the person gave them, to repeat them in a command.
    pub given: String,
    pub config: Option<&'p Path>,
    pub root: &'p Path,
    pub key_file: Option<&'p Path>,
}

impl Place<'_> {
    pub fn command(&self, command: &str) -> String {
        format!("byok{} {command}", self.given)
    }
}

pub(crate) fn act(
    options: Options,
    place: &Place<'_>,
    config: &Config,
    open_keys: impl Fn() -> Result<Box<dyn Secrets>, Failure>,
) -> Result<String, Failure> {
    let service = options.name;
    match options.action {
        Action::Install => {
            // What the service would only tell its log.
            let known = stored(place.root, &*open_keys()?)?;
            let Some(pairing) = known.paired else {
                return Err(pairing::not_paired(known.unfinished));
            };
            config.check(&pairing.origin, &pairing.product_id)?;
            crate::run::worker()?;
            let definition = definition(place)?;
            forget_starts(place.root)?;
            service.install(&definition)?;
            let mut text = "Installed and started.\n".to_owned();
            if service.needs_linger()? {
                text.push_str(
                    "It ends when you log out. On a server, let it stay with `loginctl \
                     enable-linger`.\n",
                );
            }
            text.push_str(&log_line(place.root));
            Ok(text)
        }
        Action::Start => {
            forget_starts(place.root)?;
            service.start()?;
            Ok(format!("Started.\n{}", log_line(place.root)))
        }
        Action::Stop => {
            service.stop()?;
            Ok("Stopped.\n".into())
        }
        Action::Restart => {
            forget_starts(place.root)?;
            service.restart()?;
            Ok(format!("Started again.\n{}", log_line(place.root)))
        }
        Action::Status => status(&service, place.root),
        Action::Uninstall => {
            service.uninstall()?;
            forget_starts(place.root)?;
            Ok("Uninstalled.\n".into())
        }
    }
}

fn definition(place: &Place<'_>) -> Result<Definition, Failure> {
    let text = |path: &Path| {
        let text = path.to_str().map(str::to_owned);
        text.ok_or(ServiceError::Text("a path that is not UTF-8"))
    };
    let absolute = |path: &Path| std::path::absolute(path).map_err(failed);
    let mut arguments = vec!["--root".into(), text(place.root)?];
    for (option, path) in [("--config", place.config), ("--key-file", place.key_file)] {
        if let Some(path) = path {
            arguments.extend([option.into(), text(&absolute(path)?)?]);
        }
    }
    arguments.extend(["run".into(), "--as-service".into()]);
    Ok(Definition {
        description: "byok, runs agents for a Host".into(),
        program: std::env::current_exe().map_err(failed)?,
        arguments,
        directory: place.root.to_owned(),
    })
}

fn status(service: &Service, root: &Path) -> Result<String, Failure> {
    let mut text = match service.state()? {
        State::NotInstalled => return Ok("Not installed.\n".into()),
        State::Stopped => "Stopped.\n".to_owned(),
        State::Waiting => "It ended, and starts again soon.\n".to_owned(),
        State::Running(process) => format!("Running as process {process}.\n"),
    };
    let starts = starts(root)?;
    if starts > 1 {
        let _ = writeln!(text, "It ended early {} times in a row.", starts - 1);
    }
    text.push_str(&log_line(root));
    Ok(text)
}

fn log_line(root: &Path) -> String {
    format!("Log: {}\n", root.join(LOG).display())
}

fn failed(error: io::Error) -> Failure {
    Failure::new(Exit::Failed, error)
}

pub(crate) fn starts(root: &Path) -> Result<u32, Failure> {
    match fs::read_to_string(root.join(STARTS)) {
        // A crash of the machine can leave half a file.
        Ok(text) => Ok(text.trim().parse().unwrap_or_default()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(failed(error)),
    }
}

fn forget_starts(root: &Path) -> Result<(), Failure> {
    match fs::remove_file(root.join(STARTS)) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(failed(error)),
        Ok(()) | Err(_) => Ok(()),
    }
}

/// The service manager itself waits ten seconds before each start.
#[cfg(unix)]
fn wait_before(start: u32) -> Duration {
    const LONGEST: Duration = Duration::from_secs(15 * 60);

    let doublings = start.saturating_sub(2).min(10);
    let wait = Duration::from_secs(10) * (1 << doublings);
    if start < 2 {
        Duration::ZERO
    } else {
        wait.min(LONGEST)
    }
}

pub(crate) fn is_prepared() -> bool {
    std::env::var_os(PREPARED).is_some()
}

/// What a service takes from the login shell: the `PATH` and the variables that the config file
/// names. The rest may hold secrets that no agent needs.
#[cfg(unix)]
pub(crate) fn of_the_shell(config: &Config) -> Result<Vec<(OsString, OsString)>, String> {
    const WITHIN: Duration = Duration::from_secs(20);

    let shell = byok_platform::login_shell::environment(WITHIN);
    let mut shell = shell.map_err(|error| error.to_string())?;
    let named = config.environment.iter().map(String::as_str);
    let entries = named.chain(["PATH"]);
    let entries = entries.filter_map(|name| shell.remove_entry(OsStr::new(name)));
    Ok(entries.collect())
}

#[cfg(not(unix))]
pub(crate) fn of_the_shell(_: &Config) -> Result<Vec<(OsString, OsString)>, String> {
    Err("this system has no login shell".into())
}

/// Turns this process into one with a log and with what the shell of the user sets up. It returns
/// only when it fails. Until then a signal ends it as any other process, because no agent runs yet.
#[cfg(unix)]
pub(crate) fn prepare(root: &Path, config: &Config) -> Result<(), Failure> {
    use std::os::unix::process::CommandExt as _;

    let path = log(root);
    limit(&path).map_err(failed)?;
    let mut log = open_log(&path)?;
    let start = starts(root)?;
    fs::write(root.join(STARTS), start.saturating_add(1).to_string()).map_err(failed)?;
    let wait = wait_before(start);
    if !wait.is_zero() {
        let seconds = wait.as_secs();
        let why = format!("ended early {start} times, so it waits {seconds} seconds");
        line(&mut log, why);
        std::thread::sleep(wait);
    }
    let mut command = std::process::Command::new(std::env::current_exe().map_err(failed)?);
    command.args(std::env::args_os().skip(1)).env(PREPARED, "1");
    match of_the_shell(config) {
        Ok(shell) => {
            command.envs(shell);
        }
        // A program that the config file names still works.
        Err(error) => line(&mut log, format!("the agents miss your PATH: {error}")),
    }
    Err(failed(command.stderr(log).exec()))
}

#[cfg(not(unix))]
pub(crate) fn prepare(_: &Path, _: &Config) -> Result<(), Failure> {
    Err(ServiceError::Unsupported.into())
}

/// A line of the log. It never holds a secret.
pub(crate) fn line(log: &mut impl Write, text: impl Display) {
    // The work goes on also when the disk is full.
    let _ = writeln!(log, "{:.0} {text}.", jiff::Timestamp::now());
}

fn open_log(path: &Path) -> Result<File, Failure> {
    let mut options = File::options();
    options.append(true).create(true).open(path).map_err(failed)
}

/// Exit codes that another start would only repeat end as a success, so that the service manager
/// lets the device rest.
pub(crate) fn finish(root: &Path, result: Result<String, Failure>) -> Result<String, Failure> {
    match result {
        Err(Failure {
            exit: Exit::Usage | Exit::NotPaired | Exit::Refused,
            text,
        }) => {
            tell(root, text)?;
            tell(root, "the service stays stopped until `byok service start`")?;
        }
        Err(failure) if is_prepared() => return Err(failure),
        Err(failure) => {
            tell(root, &failure.text)?;
            return Err(failure);
        }
        Ok(_) => {}
    }
    forget_starts(root)?;
    Ok(String::new())
}

fn tell(root: &Path, text: impl Display) -> Result<(), Failure> {
    if is_prepared() {
        say(text);
    } else {
        // Nobody reads the standard error of a service.
        line(&mut open_log(&log(root))?, text);
    }
    Ok(())
}

/// Never ends.
pub(crate) async fn keep(root: PathBuf) {
    const MINUTE: Duration = Duration::from_secs(60);
    let mut ran = Duration::ZERO;
    loop {
        tokio::time::sleep(MINUTE).await;
        ran += MINUTE;
        if ran == RESTED_AFTER
            && let Err(failure) = forget_starts(&root)
        {
            say(failure.text);
        }
        if let Err(error) = limit(&log(&root)) {
            say(format!("the log cannot be cut: {error}"));
        }
    }
}

pub(crate) fn log(root: &Path) -> PathBuf {
    root.join(LOG)
}

/// The process has the file open for appending, so it goes on in the empty one.
fn limit(log: &Path) -> io::Result<()> {
    match fs::metadata(log) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
        Ok(metadata) if metadata.len() <= LOG_BYTES => return Ok(()),
        Ok(_) => {}
    }
    fs::copy(log, log.with_extension("log.1"))?;
    File::options().write(true).open(log)?.set_len(0)
}

#[cfg(unix)]
#[test]
fn a_device_that_always_ends_early_waits_longer_and_longer() {
    let waits: Vec<_> = (0..12).map(|start| wait_before(start).as_secs()).collect();
    assert_eq!(waits, [0, 0, 10, 20, 40, 80, 160, 320, 640, 900, 900, 900]);
}
