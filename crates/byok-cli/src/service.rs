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
const WAITS: &str = " waits";
/// The log and the one before it have at most this size and what one minute adds.
const LOG_BYTES: u64 = 1 << 20;
/// A device that ran this long, or stopped in order, has come to rest.
const RESTED_AFTER: Duration = Duration::from_secs(10 * 60);
const AS_SERVICE: &str = "--as-service";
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
    /// Starts the installed service, also after it gave up. Like the commands below, it takes the
    /// device root from the service and not from --root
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
    pub given: &'p crate::Place,
    pub root: &'p Path,
    pub key_file: Option<&'p Path>,
}

impl Place<'_> {
    pub fn command(&self, command: &str) -> String {
        let mut text = String::from("byok");
        for (option, path) in [
            ("--config", &self.given.config),
            ("--root", &self.given.root),
            ("--key-file", &self.given.key_file),
        ] {
            if let Some(path) = path {
                let quoted = path.display().to_string().replace('\'', "'\\''");
                let _ = write!(text, " {option} '{quoted}'");
            }
        }
        let _ = write!(text, " {command}");
        text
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
            // The service runs, also when nobody can say this.
            if matches!(service.needs_linger(), Ok(true)) {
                text.push_str(
                    "It ends when you log out. On a server, let it stay with `loginctl \
                     enable-linger`.\n",
                );
            }
            text.push_str(&log_line(place.root));
            Ok(text)
        }
        Action::Start => {
            let root = root_of(&service)?;
            let is_waiting = starts(&root)?.is_waiting;
            forget_starts(&root)?;
            if is_waiting {
                // It runs already and only sleeps.
                service.restart()?;
            } else {
                service.start()?;
            }
            Ok(format!("Started.\n{}", log_line(&root)))
        }
        Action::Stop => {
            service.stop()?;
            Ok("Stopped.\n".into())
        }
        Action::Restart => {
            let root = root_of(&service)?;
            forget_starts(&root)?;
            service.restart()?;
            Ok(format!("Started again.\n{}", log_line(&root)))
        }
        Action::Status => status(&service),
        Action::Uninstall => {
            let installed = service.installed()?;
            service.uninstall()?;
            if let Some(installed) = installed {
                forget_starts(&installed.directory)?;
            }
            Ok("Uninstalled.\n".into())
        }
    }
}

/// The device root of the installed service, which need not be the one of this command.
fn root_of(service: &Service) -> Result<PathBuf, Failure> {
    let installed = service.installed()?.ok_or(ServiceError::NotInstalled)?;
    Ok(installed.directory)
}

/// The path by which somebody called this program. An update may move a link in it, and the system
/// names what is behind the link.
fn own_program() -> io::Result<PathBuf> {
    let own = std::env::current_exe()?;
    let called = std::env::args_os().next().map(PathBuf::from);
    let called = called.and_then(|called| {
        if called.components().count() > 1 {
            return std::path::absolute(called).ok();
        }
        let path = std::env::var_os("PATH")?;
        let mut programs = std::env::split_paths(&path).map(|directory| directory.join(&called));
        programs.find(|program| program.is_absolute() && program.is_file())
    });
    let is_own = |called: &PathBuf| match (called.canonicalize(), own.canonicalize()) {
        (Ok(called), Ok(own)) => called == own,
        (Err(_), _) | (_, Err(_)) => false,
    };
    Ok(called.filter(is_own).unwrap_or(own))
}

fn definition(place: &Place<'_>) -> Result<Definition, Failure> {
    let text = |path: &Path| {
        let text = path.to_str().map(str::to_owned);
        text.ok_or(ServiceError::Text("a path that is not UTF-8"))
    };
    let absolute = |path: &Path| std::path::absolute(path).map_err(failed);
    let mut arguments = vec!["--root".into(), text(place.root)?];
    for (option, path) in [
        ("--config", place.given.config.as_deref()),
        ("--key-file", place.key_file),
    ] {
        if let Some(path) = path {
            arguments.extend([option.into(), text(&absolute(path)?)?]);
        }
    }
    arguments.extend(["run".into(), AS_SERVICE.into()]);
    Ok(Definition {
        description: "byok, runs agents for a Host".into(),
        program: own_program().map_err(failed)?,
        arguments,
        directory: place.root.to_owned(),
    })
}

fn status(service: &Service) -> Result<String, Failure> {
    let state = service.state()?;
    if state == State::NotInstalled {
        return Ok("Not installed.\n".into());
    }
    let root = root_of(service)?;
    let starts = starts(&root)?;
    let mut text = match state {
        State::NotInstalled | State::Stopped => "Stopped.\n".to_owned(),
        State::Waiting => "It ended, and starts again soon.\n".to_owned(),
        State::Running(_) if starts.is_waiting => {
            "It waits before its next try. `byok service start` does not wait.\n".to_owned()
        }
        State::Running(process) => format!("Running as process {process}.\n"),
    };
    if starts.count > 1 {
        let _ = writeln!(text, "It ended early {} times in a row.", starts.count - 1);
    }
    text.push_str(&log_line(&root));
    Ok(text)
}

fn log_line(root: &Path) -> String {
    format!("Log: {}\n", root.join(LOG).display())
}

fn failed(error: io::Error) -> Failure {
    Failure::new(Exit::Failed, error)
}

/// The starts since the service last came to rest.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Starts {
    pub count: u32,
    /// The last one sleeps before it begins.
    pub is_waiting: bool,
}

pub(crate) fn starts(root: &Path) -> Result<Starts, Failure> {
    match fs::read_to_string(root.join(STARTS)) {
        // A crash of the machine can leave half a file.
        Ok(text) => Ok(Starts {
            count: text.trim_end_matches(WAITS).parse().unwrap_or_default(),
            is_waiting: text.ends_with(WAITS),
        }),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Starts::default()),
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
    let start = starts(root)?.count;
    let note = |waits: &str| {
        let count = start.saturating_add(1);
        fs::write(root.join(STARTS), format!("{count}{waits}")).map_err(failed)
    };
    let wait = wait_before(start);
    if !wait.is_zero() {
        let seconds = wait.as_secs();
        let why = format!("ended early {start} times, so it waits {seconds} seconds");
        line(&mut log, why);
        note(WAITS)?;
        std::thread::sleep(wait);
    }
    note("")?;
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

/// Even a version that cannot parse the installed service arguments must find its log.
pub(crate) fn service_root() -> Option<PathBuf> {
    if !std::env::args_os().any(|argument| argument == AS_SERVICE) {
        return None;
    }
    let mut arguments = std::env::args_os();
    arguments.find(|argument| argument == "--root")?;
    arguments.next().map(PathBuf::from)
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
