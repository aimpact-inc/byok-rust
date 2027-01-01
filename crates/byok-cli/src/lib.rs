//! The headless device: it puts the parts of `byok-device` together and has no rules of its own.
//!
//! No output holds a key, a pairing code or a token. A code never comes from the arguments, because
//! every user of the machine can read those.

mod brain;
mod config;
mod doctor;
mod failure;
pub mod keys;
mod pairing;
mod provider;
mod run;
mod search;
mod secret;
mod service;

use byok_device::identity::Secrets;
use byok_platform::key_store::KeyStoreError;
use clap::error::ErrorKind;
use clap::{Args, Parser, Subcommand};
use config::Config;
use failure::{EXIT_CODES, Exit, Failure};
use std::fmt::Display;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

/// In the home directory of the user. The TypeScript SDK uses `.byok`, and the two share nothing.
const DEFAULT_ROOT: &str = ".byok-device";

/// Runs agents on this machine for a Host.
#[derive(Debug, Parser)]
#[command(name = "byok", version, after_help = EXIT_CODES, defer(terminal_help))]
struct Command {
    #[command(flatten)]
    place: Place,
    #[command(subcommand)]
    action: Action,
}

#[derive(Debug, Args)]
struct Place {
    /// A TOML file with `root`, `key-file`, `host`, `product` and `[[agents]]` (`id` and, if you
    /// want another one than you installed, `program`), and with `environment`: the names of variables
    /// of your shell that a service passes on to the agents. An option of the command wins over it. Never
    /// put a key or a pairing code into it
    #[arg(long, global = true, value_name = "FILE")]
    config: Option<PathBuf>,
    /// The directory of the device, without a symbolic link in its path. The default is
    /// .byok-device in your home directory. Every pairing needs its own
    #[arg(long, global = true, value_name = "DIRECTORY")]
    root: Option<PathBuf>,
    /// Keeps the keys in this file instead of the key store of the desktop. The path is absolute,
    /// and only you may read the directory. Whoever reads the disk or a backup of it gets the keys
    #[arg(long, global = true, value_name = "FILE", hide = !cfg!(target_os = "linux"))]
    key_file: Option<PathBuf>,
}

#[derive(Debug, Subcommand)]
enum Action {
    /// Check, install or update a local Brain CLI through OAR
    #[command(subcommand)]
    Brain(brain::Action),
    /// Pairs this device with a Host. Asks for the pairing code, or reads it from the standard input
    Pair(pairing::Pair),
    /// Shows the pairing that this device has. Does not ask the Host
    Status,
    /// Takes tasks from the Host and runs them, until it gets SIGINT, SIGTERM or SIGHUP. The agents
    /// get the environment of this command
    Run(run::Run),
    /// The model services for an agent that has no configuration of its own, such as the built-in Pi.
    /// Stop `byok run` before you change one
    #[command(subcommand)]
    Provider(provider::Action),
    /// The web search of this device: its policy and keys, for the agents that `byok run` starts
    #[command(subcommand)]
    Search(search::Action),
    /// `byok run` in the background, by launchd on macOS or systemd on Linux
    Service(service::Options),
    /// Looks for what keeps this device from its work, and says how to repair it. Changes nothing
    Doctor(doctor::Options),
    /// Forgets the pairing and its key. Does not tell the Host
    Unpair,
}

/// Keep the complete reference for redirected output and individual commands.
fn terminal_help(command: clap::Command) -> clap::Command {
    use clap::builder::styling::{AnsiColor, Style, Styles};
    use std::io::IsTerminal as _;

    if !std::io::stdout().is_terminal() {
        return command;
    }
    let mut args = std::env::args_os().skip(1);
    if args.len() != 1 || !args.any(|arg| arg == "--help" || arg == "-h" || arg == "help") {
        return command;
    }

    let styles = Styles::styled()
        .usage(AnsiColor::Cyan.on_default().bold())
        .header(AnsiColor::Cyan.on_default().bold())
        .literal(AnsiColor::Green.on_default())
        .placeholder(Style::new().dimmed());
    let mut command = command
        .styles(styles)
        .about("BYOK    /    Local agent device")
        .before_help("Pair once with a Host, then run tasks on this machine.")
        .help_template("{about}\n{before-help}{usage-heading} {usage}\n\n{all-args}{after-help}")
        .mut_arg("config", |a| {
            a.help("Load TOML settings. Keep keys and pairing codes out.")
        })
        .mut_arg("root", |a| {
            a.help("Use a separate directory per pairing. No symlinks.")
        })
        .mut_arg("key_file", |a| {
            a.help("Use a private key file. Disk backups may expose it.")
        });
    for (name, summary) in [
        ("pair", "Connect to a Host with a pairing code"),
        ("status", "Check the local pairing offline"),
        (
            "run",
            "Run tasks in the foreground with this shell’s environment",
        ),
        (
            "provider",
            "Configure model providers while the device is stopped",
        ),
        ("search", "Manage web search settings and keys"),
        ("service", "Manage the background service"),
        ("doctor", "Diagnose problems without changing the device"),
        ("unpair", "Remove the local pairing and its key"),
    ] {
        command = command.mut_subcommand(name, |c| c.about(summary));
    }
    command
}

/// How to get at the secrets, with the file that the operator named.
pub type OpenKeys = fn(Option<&Path>) -> Result<Box<dyn Secrets>, KeyStoreError>;

/// Whether `byok pair --e2ee` works. No release opens it yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SealedTasks {
    Closed,
    Open,
}

/// The whole program. Call it before the process has a second thread, see
/// [`KeyStore::open`](byok_platform::key_store::KeyStore::open).
pub fn run(open_keys: OpenKeys, sealed_tasks: SealedTasks) -> ExitCode {
    let service = service::service_root();
    let mut result = match Command::try_parse() {
        Ok(command) => act(command, open_keys, sealed_tasks),
        Err(_) if service.is_some() => {
            let why = "this version of byok does not know the arguments of the service";
            Err(Failure::new(Exit::Usage, why).hint("Run `byok service install` again"))
        }
        Err(error) => return usage(&error),
    };
    if let Some(root) = service {
        result = service::finish(&root, result);
    }
    match result {
        Ok(text) => {
            // Nobody may be reading any more, and the exit code says enough.
            let _ = std::io::stdout().write_all(text.as_bytes());
            ExitCode::SUCCESS
        }
        Err(Failure { exit, text }) => {
            say(text);
            exit.into()
        }
    }
}

fn act(
    command: Command,
    open_keys: OpenKeys,
    sealed_tasks: SealedTasks,
) -> Result<String, Failure> {
    let given = &command.place;
    let config = match &given.config {
        Some(path) => Config::read(path)?,
        None => Config::default(),
    };
    let key_file = given.key_file.as_deref().or(config.key_file.as_deref());
    let root = match given.root.as_ref().or(config.root.as_ref()) {
        Some(root) => std::path::absolute(root)
            .map_err(|error| Failure::new(Exit::Usage, format!("--root: {error}")))?,
        None => default_root()?,
    };
    let open_keys = || {
        open_keys(key_file).map_err(|error| {
            let needs_file = cfg!(target_os = "linux")
                && key_file.is_none()
                && matches!(error, KeyStoreError::Unavailable(_));
            let failure = Failure::from(error);
            if needs_file {
                let hint =
                    "On a machine without a desktop, name a file for the keys with --key-file";
                failure.hint(hint)
            } else {
                failure
            }
        })
    };
    let place = service::Place {
        given,
        root: &root,
        key_file,
    };
    match command.action {
        Action::Pair(options) if options.e2ee && sealed_tasks == SealedTasks::Closed => {
            let failure = Failure::new(Exit::Usage, "--e2ee is not open yet");
            Err(failure.hint("Pair this device without it"))
        }
        Action::Pair(options) => pairing::pair(options, &config, &root, open_keys),
        Action::Brain(action) => brain::act(action, &config),
        Action::Status => pairing::status(&root, &*open_keys()?),
        Action::Run(options) if options.as_service && given.root.is_none() => {
            Err(Failure::new(Exit::Usage, "--as-service needs --root"))
        }
        Action::Run(options) => run::run(&options, &config, &root, open_keys),
        Action::Service(options) => service::act(options, &place, &config, open_keys),
        Action::Doctor(options) => doctor::act(&options, &place, &config, open_keys),
        Action::Provider(action) => provider::act(action, &config, &root, open_keys),
        Action::Search(action) => search::act(action, &root, open_keys),
        Action::Unpair => pairing::unpair(&root, &*open_keys()?),
    }
}

/// A line for the person or the log of the service manager. It never holds a secret.
fn say(text: impl Display) {
    if service::is_prepared() {
        service::line(&mut std::io::stderr(), text);
    } else {
        // Nobody may be reading any more.
        let _ = writeln!(std::io::stderr(), "byok: {text}.");
    }
}

fn runtime() -> Result<tokio::runtime::Runtime, Failure> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| Failure::new(Exit::Failed, error))
}

fn has_root(root: &Path) -> Result<bool, Failure> {
    root.try_exists()
        .map_err(|error| Failure::new(Exit::Failed, format!("the device root: {error}")))
}

fn default_root() -> Result<PathBuf, Failure> {
    // The system may name the home directory through a link.
    let home = std::env::home_dir().and_then(|home| home.canonicalize().ok());
    let home = home.ok_or_else(|| {
        let why = "there is no home directory, so name a directory with --root";
        Failure::new(Exit::Usage, why)
    })?;
    Ok(home.join(DEFAULT_ROOT))
}

/// `clap` quotes an argument that it does not expect, and that may be a secret. So only the
/// kinds that quote nothing are shown as they are.
#[allow(clippy::wildcard_enum_match_arm)]
fn usage(error: &clap::Error) -> ExitCode {
    match error.kind() {
        ErrorKind::DisplayHelp | ErrorKind::DisplayVersion => {
            let _ = error.print();
            return ExitCode::SUCCESS;
        }
        ErrorKind::MissingRequiredArgument
        | ErrorKind::MissingSubcommand
        | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand => {
            let _ = error.print();
        }
        kind => {
            let _ = writeln!(
                std::io::stderr(),
                "byok: {}. See `byok --help`. A pairing code or a key is no argument: every \
                 user of this machine could read it. `byok` asks for it.",
                kind.as_str().unwrap_or("wrong arguments"),
            );
        }
    }
    Exit::Usage.into()
}
