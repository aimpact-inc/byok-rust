//! `byok doctor`: what keeps this device from its work, and the command that repairs it.
//!
//! It changes nothing on the device. It asks the Host for a token, as `byok run` does.

use crate::config::Config;
use crate::failure::{Exit, Failure};
use crate::run::{HOST_APPROVES, candidates, consent, worker};
use crate::service::{self, Place};
use crate::{pairing, runtime};
use byok_device::environment;
use byok_device::home::{DeviceRoot, HomeError};
use byok_device::identity::{Identity, IdentityError, Secrets, StoredPairing, stored};
use byok_device::providers::Providers;
use byok_device::runtimes::{Runtimes, Scan};
use byok_device::search::{KeyStateView, Search};
use byok_platform::key_store::KeyStoreError;
use byok_platform::service::{Service, ServiceError, State};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt::{Display, Write as _};
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

const HOST_WITHIN: Duration = Duration::from_secs(30);

#[derive(Debug, clap::Args)]
pub(crate) struct Options {
    /// The name of the service, when you gave it one
    #[arg(long, default_value = "byok", value_parser = Service::named)]
    service: Service,
}

struct Report<'p> {
    place: &'p Place<'p>,
    text: String,
    problems: usize,
}

impl Report<'_> {
    fn good(&mut self, line: impl Display) {
        let _ = writeln!(self.text, "ok       {line}.");
    }

    fn bad(&mut self, what: impl Display, repair: impl Display) {
        self.problems += 1;
        let _ = writeln!(self.text, "PROBLEM  {what}.\n         {repair}");
    }

    /// The `command` of byok repairs it.
    fn run(&mut self, what: impl Display, command: &str) {
        let command = self.place.command(command);
        self.bad(what, format!("Run: {command}"));
    }
}

/// For a device without a profile.
struct NoSecrets;

impl Secrets for NoSecrets {
    fn read(&self, _: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(None)
    }

    fn write(&self, _: &str, _: &[u8]) -> Result<(), KeyStoreError> {
        Err(KeyStoreError::NeedsUser)
    }

    fn delete(&self, _: &str) -> Result<(), KeyStoreError> {
        Err(KeyStoreError::NeedsUser)
    }
}

/// What needs a pairing.
struct Paired {
    pairing: StoredPairing,
    /// `None` while another process has the lock of the root.
    device: Option<(Identity, Providers, Search)>,
}

pub(crate) fn act(
    options: &Options,
    place: &Place<'_>,
    config: &Config,
    open_keys: impl Fn() -> Result<Box<dyn Secrets>, Failure>,
) -> Result<String, Failure> {
    let mut report = Report {
        place,
        text: String::new(),
        problems: 0,
    };
    // The key stores are open before the first thread.
    let paired = look_at_the_pairing(&mut report, config, open_keys);
    let is_service = look_at_the_service(&mut report, &options.service)?;
    let mut env = environment::of_agents(std::env::vars_os());
    if is_service {
        match service::of_the_shell(config) {
            Ok(shell) => env.extend(shell),
            Err(why) => report.bad(
                format!("The service cannot learn your PATH: {why}"),
                "Look into the files that your login shell reads, or name the program of each agent \
                 in the config file",
            ),
        }
    }
    let program = worker();
    let runtime = runtime()?;
    runtime.block_on(async {
        let mut providers = None;
        let mut search = None;
        if let Some(Paired { pairing, device }) = paired {
            match device {
                None => report.good("byok runs with this device root now"),
                Some((identity, own, web_search)) => {
                    look_at_the_host(&mut report, &pairing, &identity).await;
                    providers = Some(own);
                    search = Some(web_search);
                }
            }
        }
        if let Some(web_search) = &search {
            match web_search.status() {
                Ok(None) => {}
                Ok(Some(configured)) => {
                    let missing: Vec<_> = configured
                        .slots
                        .iter()
                        .filter(|slot| slot.state == KeyStateView::Missing)
                        .map(|slot| slot.slot.as_str())
                        .collect();
                    if missing.is_empty() {
                        report.good("Web search is configured");
                    } else {
                        report.run(
                            format!("Web search is missing key(s): {}", missing.join(", ")),
                            "search tool --provider <PROVIDER>",
                        );
                    }
                }
                Err(error) => report.run(
                    format!("Web search cannot be read: {error}"),
                    "search clear",
                ),
            }
        }
        match program {
            Ok(program) => {
                look_at_the_agents(&mut report, config, program, env, providers, search).await
            }
            Err(failure) => {
                report.bad(failure.text, "Install byok again");
                Ok(())
            }
        }
    })?;
    if report.problems == 0 {
        return Ok(report.text);
    }
    // The text is the answer of the command also when it found something.
    let _ = std::io::stdout().write_all(report.text.as_bytes());
    let count = report.problems;
    let why = format!("{count} of these need you");
    Err(Failure::new(Exit::Failed, why))
}

fn look_at_the_pairing(
    report: &mut Report<'_>,
    config: &Config,
    open_keys: impl Fn() -> Result<Box<dyn Secrets>, Failure>,
) -> Option<Paired> {
    const PAIR: &str = "pair <HOST URL> --product <ID>";

    let root = report.place.root;
    let known = open_keys().and_then(|secrets| Ok(stored(root, &*secrets)?));
    let known = match known {
        Ok(known) => known,
        Err(failure) => {
            report.bad(
                failure.text,
                "Nothing works without the keys of this device",
            );
            return None;
        }
    };
    let Some(pairing) = known.paired else {
        report.run(pairing::not_paired(known.unfinished).text, PAIR);
        return None;
    };
    if let Some(origin) = known.unfinished {
        report.run(
            format!("A pairing with {origin} has begun and is not finished"),
            &format!("pair {origin} --product <ID>"),
        );
    }
    if let Err(failure) = config.check(&pairing.origin, &pairing.product_id) {
        report.run(failure.text, PAIR);
    }
    let device = (|| {
        let locked = DeviceRoot::open(root)?;
        let settings = pairing::settings_of(&pairing)?;
        let identity = Identity::open(&locked, settings, open_keys()?)?;
        let providers = Providers::open(&locked, open_keys()?)?;
        let search = Search::open(&locked, open_keys()?)?;
        Ok((identity, providers, search))
    })();
    let device = match device {
        Ok(device) => Some(device),
        Err(Failure {
            exit: Exit::Undecided,
            ..
        }) if matches!(DeviceRoot::open(root), Err(HomeError::Busy)) => None,
        Err(failure) => {
            report.bad(failure.text, "Look at the device root");
            return None;
        }
    };
    Some(Paired { pairing, device })
}

/// `true` when it is installed.
fn look_at_the_service(report: &mut Report<'_>, service: &Service) -> Result<bool, Failure> {
    let state = match service.state() {
        Ok(state) => state,
        Err(ServiceError::Unsupported) => return Ok(false),
        Err(error) => {
            report.bad(
                Failure::from(error).text,
                "Nothing is known about the service",
            );
            return Ok(false);
        }
    };
    let Some(installed) = service.installed()? else {
        report.good("byok is not installed as a service");
        return Ok(false);
    };
    let root = &installed.directory;
    if root != report.place.root {
        report.good(format!(
            "The service is for the device root {}, and this looks at {}",
            root.display(),
            report.place.root.display(),
        ));
    }
    if !installed.program.is_file() {
        let why = format!(
            "The service starts {}, which is gone",
            installed.program.display()
        );
        report.run(why, &format!("service --name {} install", service.name()));
    }
    let look = format!("Look at its last lines: {}", service::log(root).display());
    match state {
        State::NotInstalled | State::Stopped => {
            let start = format!("service --name {} start", service.name());
            report.run("The service does not run", &start);
        }
        State::Waiting => report.bad("The service ended and starts again soon", look),
        State::Running(_) => match service::starts(root)?.count {
            0 | 1 => report.good("The service runs"),
            starts => {
                let ends = starts - 1;
                report.bad(
                    format!("The service ended early {ends} times in a row"),
                    look,
                );
            }
        },
    }
    if service.needs_linger().unwrap_or_default() {
        report.good("The service ends with your login, unless you run `loginctl enable-linger`");
    }
    Ok(true)
}

async fn look_at_the_host(report: &mut Report<'_>, pairing: &StoredPairing, identity: &Identity) {
    let origin = &pairing.origin;
    match timeout(HOST_WITHIN, identity.access_token()).await {
        Ok(Ok(_)) => report.good(format!("The Host {origin} knows this device")),
        Ok(Err(IdentityError::Revoked)) => report.run(
            format!("The Host {origin} revoked this device"),
            &format!("pair {origin} --product {}", pairing.product_id),
        ),
        Ok(Err(error)) => report.bad(
            format!("The Host {origin} gives no token: {error}"),
            "Look at the network of this machine and at the Host",
        ),
        Err(_) => report.bad(
            format!("The Host {origin} does not answer"),
            "Look at the network of this machine and at the Host",
        ),
    }
}

/// `providers` is `None` when nobody can read the profiles now.
async fn look_at_the_agents(
    report: &mut Report<'_>,
    config: &Config,
    program: PathBuf,
    env: BTreeMap<OsString, OsString>,
    providers: Option<Providers>,
    search: Option<Search>,
) -> Result<(), Failure> {
    let failed = |error: std::io::Error| Failure::new(Exit::Failed, error);
    // The device root is not touched, because agents of the last run may still work there.
    let directory = tempfile::tempdir().map_err(failed)?;
    // The system may name it through a link.
    let place = directory.path().canonicalize().map_err(failed)?;
    let homes = DeviceRoot::open(&place.join("root"))?.recover().await;
    let known = homes.workers(program).runtimes(env.clone()).await;
    let known = known.map_err(|error| Failure::new(Exit::Failed, error))?;
    let named = config.agents.as_deref().unwrap_or_default();
    let mut candidates = match candidates(known, named, config.run_without_asking) {
        Ok(candidates) => candidates,
        Err(failure) => {
            report.bad(failure.text, "Correct the config file");
            return Ok(());
        }
    };
    let providers = match providers {
        Some(providers) => providers,
        None => {
            candidates.retain(|one| !one.runtime.descriptor().provider);
            Providers::open(&DeviceRoot::open(&place.join("none"))?, Box::new(NoSecrets))?
        }
    };
    let mut runtimes = Runtimes::new(candidates, Arc::new(providers))
        .with_consent(consent(config.run_without_asking));
    if let Some(search) = search {
        runtimes = runtimes.with_search(Arc::new(search));
    }
    let scan = runtimes.scan(&homes, env, HOST_APPROVES).await;
    let Scan {
        usable,
        unavailable,
    } = scan.map_err(failed)?;
    for agent in &usable {
        report.good(format!("{} can take tasks", agent.id.as_str()));
    }
    if config.run_without_asking {
        report.good("The agents work without asking you, as the config file says");
    }
    for agent in unavailable {
        let (id, cause) = (agent.id.as_str(), agent.cause.as_str());
        let what = format!("{id} is not available: {cause}");
        if named.is_empty() && !usable.is_empty() {
            report.good(what);
        } else if cause == "runtime_not_configured" {
            report.run(what, "provider set <NAME>");
        } else {
            report.bad(
                what,
                format!("Install {id}, or name its program in the config file"),
            );
        }
    }
    Ok(())
}
