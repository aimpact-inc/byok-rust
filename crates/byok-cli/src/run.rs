//! `byok run`: the device at work, until somebody stops it or the Host ends it.

use crate::config::{Agent, Config};
use crate::failure::{Exit, Failure};
use crate::{pairing, runtime, say, service};
use byok_device::admission::TaskAdmission;
use byok_device::connection::{HttpTransport, Introduction};
use byok_device::environment;
use byok_device::executions::Executions;
use byok_device::home::{DeviceRoot, Homes};
use byok_device::identity::{Identity, IdentityError, Secrets, StoredPairing, stored};
use byok_device::mailbox::{Connection, Halt};
use byok_device::providers::Providers;
use byok_device::restart::RestartNeeded;
use byok_device::runtimes::{Candidate, Consent, Runtimes};
use byok_device::sealed::{MemberError, Membership};
use byok_device::search::Search;
use byok_device::tasks::{TaskOutbox, Tasks};
use byok_device::worker::WorkerRuntime;
use byok_device::workspaces::AgentWorkspaces;
#[cfg(unix)]
use byok_platform::machine::ignores_hangup;
use byok_store::{Mailbox, SqliteJournal, SqliteMailbox, SqliteProfileStore, StoreError};
use std::collections::BTreeSet;
use std::env::consts::EXE_SUFFIX;
use std::fmt::Display;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
#[cfg(unix)]
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

/// The program that runs an agent. It is installed beside this one, see ADR-0004.
const WORKER: &str = "byok-worker";
/// The agents of a machine that somebody set up for a Host run by their own rules.
pub(crate) const HOST_APPROVES: bool = false;
/// Longer than a worker may take to end its agent and the device to prove it.
const STOP_WITHIN: Duration = Duration::from_secs(30);
/// How long the last reports may take to the Host. What is left goes out after the next start.
const DELIVER_WITHIN: Duration = Duration::from_secs(5);

#[derive(Debug, clap::Args)]
pub(crate) struct Run {
    /// An agent that may take tasks, with its program when it is not the one that you installed.
    /// Repeat it for more. A task that leaves the choice to this device gets the first one that can
    /// do it. The default is the list of the config file, and without one every agent that byok
    /// knows
    #[arg(long = "agent", value_name = "ID[=PROGRAM]")]
    agents: Vec<Agent>,
    /// For a service manager, as `byok service install` sets it up: writes to service.log in the
    /// device root, takes the PATH of your login shell, waits longer after each early end, and ends
    /// with 0 when another start would not help. It needs --root
    #[arg(long)]
    pub as_service: bool,
}

pub(crate) fn run(
    options: &Run,
    config: &Config,
    path: &Path,
    open_keys: impl Fn() -> Result<Box<dyn Secrets>, Failure>,
) -> Result<String, Failure> {
    if options.as_service && !service::is_prepared() {
        service::prepare(path, config)?;
    }
    let secrets = open_keys()?;
    let known = stored(path, &*secrets)?;
    let Some(pairing) = known.paired else {
        return Err(pairing::not_paired(known.unfinished));
    };
    config.check(&pairing.origin, &pairing.product_id)?;
    let agents = match &options.agents[..] {
        [] => config.agents.as_deref().unwrap_or_default(),
        named => named,
    };
    let allowed = Allowed {
        agents,
        without_asking: config.run_without_asking,
    };
    let settings = pairing::settings_of(&pairing)?;
    let root = DeviceRoot::open(path)?;
    let parts = Parts {
        identity: Arc::new(Identity::open(&root, settings, secrets)?),
        providers: Arc::new(Providers::open(&root, open_keys()?)?),
        search: Arc::new(Search::open(&root, open_keys()?)?),
        member_keys: open_keys()?,
        root,
        path: path.to_owned(),
        worker: worker()?,
        pairing,
    };
    let runtime = runtime()?;
    if options.as_service {
        runtime.spawn(service::keep(path.to_owned()));
    }
    let result = runtime.block_on(work(allowed, parts));
    // A call that blocks may be left when the device could not stop in time.
    runtime.shutdown_timeout(Duration::from_secs(1));
    result.map(|()| "Stopped.\n".to_owned())
}

/// What the user lets the agents do.
#[derive(Clone, Copy)]
struct Allowed<'a> {
    agents: &'a [Agent],
    without_asking: bool,
}

/// What exists before the first thread.
struct Parts {
    identity: Arc<Identity>,
    providers: Arc<Providers>,
    search: Arc<Search>,
    member_keys: Box<dyn Secrets>,
    root: DeviceRoot,
    path: PathBuf,
    worker: PathBuf,
    /// The one before an unfinished pairing ends.
    pairing: StoredPairing,
}

/// A device that exchanges messages with its Host.
struct Running {
    exchange: JoinHandle<Halt>,
    executions: Executions,
    mailbox: SqliteMailbox,
    restart: watch::Receiver<Vec<RestartNeeded>>,
}

/// Why a device that runs has to stop.
enum Cause {
    Asked,
    Host(Halt),
    /// The exchange with the Host panicked.
    Broken,
    Lost(Vec<RestartNeeded>),
}

fn failed(error: impl Display) -> Failure {
    Failure::new(Exit::Failed, error)
}

pub(crate) fn worker() -> Result<PathBuf, Failure> {
    // Somebody may have put a link to this program into a directory of the `PATH`.
    let own = std::env::current_exe().and_then(|own| own.canonicalize());
    let program = own
        .map_err(failed)?
        .with_file_name(format!("{WORKER}{EXE_SUFFIX}"));
    if !program.is_file() {
        let why = format!("{} does not exist", program.display());
        return Err(failed(why).hint("Both programs of byok belong into one directory"));
    }
    Ok(program)
}

async fn work(allowed: Allowed<'_>, parts: Parts) -> Result<(), Failure> {
    let Parts {
        identity,
        providers,
        search,
        member_keys,
        root,
        path,
        worker,
        pairing,
    } = parts;
    let mut stop = Signals::listen().map_err(failed)?;
    let unfinished = || {
        let why = "stopped before every agent had ended";
        Failure::new(Exit::Undecided, why).hint("The next start ends the rest")
    };
    tell(root.orphans(), |orphans| {
        let orphans = orphans.as_ref()?;
        Some(format!("waiting for the agents of the last run: {orphans}"))
    });
    let homes = tokio::select! {
        homes = root.recover() => homes,
        () = stop.next() => return Err(unfinished()),
    };
    tokio::select! {
        resumed = identity.resume() => match resumed {
            // Without the unfinished pairing the one before it counts.
            Ok(_) | Err(IdentityError::CodeRejected | IdentityError::PairingElsewhere(_)) => {}
            Err(error) => return Err(error.into()),
        },
        () = stop.next() => return Ok(()),
    }
    pairing::drop_replaced(&path, Some(&pairing), &identity);
    // It starts workers, so it is not dropped when somebody asks to stop.
    let custody = Custody {
        identity,
        providers,
        search,
        member_keys,
    };
    let mut beginning = pin!(begin(allowed, homes, &path, worker, custody));
    let mut is_asked = false;
    let mut running = loop {
        tokio::select! {
            running = &mut beginning => break running?,
            () = stop.next() => {
                if is_asked {
                    return Err(unfinished());
                }
                is_asked = true;
            }
        }
    };
    let cause = if is_asked {
        Cause::Asked
    } else {
        tokio::select! {
            // The agents have to end in order also after a panic of the exchange.
            halt = &mut running.exchange => halt.map_or(Cause::Broken, Cause::Host),
            () = stop.next() => Cause::Asked,
            lost = running.restart.wait_for(|causes| !causes.is_empty()) => {
                Cause::Lost(lost.map_err(failed)?.clone())
            }
        }
    };
    say("stopping");
    let delivers = matches!(cause, Cause::Asked | Cause::Lost(_));
    let ended = tokio::select! {
        ended = end(&running, delivers) => ended,
        () = stop.next() => Err(unfinished()),
    };
    if let Cause::Lost(causes) = cause {
        // It says more than the agent that has not ended.
        let why = format!("lost track of an agent: {causes:?}");
        return Err(Failure::new(Exit::Restart, why).hint("Start `byok run` again"));
    }
    ended?;
    Err(match cause {
        Cause::Asked | Cause::Lost(_) => return Ok(()),
        Cause::Broken => failed("the exchange with the Host broke down"),
        Cause::Host(Halt::Revoked) => {
            Failure::new(Exit::Refused, "the Host revoked this installation")
        }
        Cause::Host(Halt::HelloRefused(why)) => {
            let why = format!("the Host does not accept this device: {why}");
            Failure::new(Exit::Refused, why)
        }
        Cause::Host(Halt::Identity(why)) => failed(why),
        Cause::Host(Halt::CursorTooOld) => {
            let why = "the Host has deleted messages that this device never got";
            failed(why).hint("Pair it again")
        }
    })
}

struct Custody {
    identity: Arc<Identity>,
    providers: Arc<Providers>,
    search: Arc<Search>,
    member_keys: Box<dyn Secrets>,
}

async fn begin(
    allowed: Allowed<'_>,
    homes: Homes,
    path: &Path,
    worker: PathBuf,
    custody: Custody,
) -> Result<Running, Failure> {
    let Custody {
        identity,
        providers,
        search,
        member_keys,
    } = custody;
    let custody = pairing::members(path, &identity, member_keys)?;
    let restart = homes.restart_needed();
    let env = environment::of_agents(std::env::vars_os());
    let workers = homes.workers(worker);
    let known = workers.runtimes(env.clone()).await.map_err(failed)?;
    let candidates = candidates(known, allowed.agents, allowed.without_asking)?;
    let names: Vec<_> = candidates.iter().map(|one| id(one).to_owned()).collect();
    let runtimes = Runtimes::new(candidates, providers)
        .with_search(search)
        .with_consent(consent(allowed.without_asking))
        .with_device_accounts(&homes)
        .map_err(failed)?;
    let scan = runtimes
        .scan(&homes, env.clone(), HOST_APPROVES)
        .await
        .map_err(failed)?;
    for agent in &scan.unavailable {
        let (id, cause) = (agent.id.as_str(), agent.cause.as_str());
        say(format!("{id} is not available: {cause}"));
        if cause == "not_installed" {
            // Whoever starts byok for a person may have set up less than the shell of that person.
            say(format!(
                "byok looked for {id} in its own PATH, so extend that, or name the program with \
                 --agent {id}=PROGRAM or in the config file"
            ));
        }
    }
    let version = env!("CARGO_PKG_VERSION");
    let introduction = Introduction::of_tasks(version, scan).map_err(failed)?;
    let transport = Arc::new(HttpTransport::new(identity, introduction)?);
    let mailbox = SqliteMailbox::open(&path.join(transport.mailbox_file())).map_err(failed)?;
    let journal = SqliteJournal::open(&path.join(transport.journal_file())).map_err(|error| {
        let is_of_another_build = matches!(error, StoreError::Format { .. });
        let failure = failed(format!("the journal of the tasks: {error}"));
        if is_of_another_build {
            failure.hint("Pair this device again with `byok pair`, which begins a new journal")
        } else {
            failure
        }
    })?;
    let store = Arc::new(mailbox.clone());
    let (post, connection) = Connection::open(store).await.map_err(failed)?;
    tell(connection.trouble(), |trouble| Some(trouble.clone()));
    let store = SqliteProfileStore::open(&path.join(transport.profiles_file())).map_err(failed)?;
    let profiles = Arc::new(transport.profiles(Arc::new(store)));
    let blobs = Arc::new(transport.blobs());
    let membership = Membership::joining();
    let outbox = TaskOutbox::new(post, transport.speaker(), Some(blobs.clone()), profiles);
    let outbox = Arc::new(outbox.with_keys(membership.clone()));
    tell(outbox.trouble(), |trouble| Some(trouble.clone()));

    say(format!("running with {}", names.join(", ")));
    if allowed.without_asking {
        say("the agents work without asking you, as the config file says");
    }
    let admission = TaskAdmission::new(runtimes, env, HOST_APPROVES, blobs, outbox.clone());
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
    let executions = Executions::open(homes, Arc::new(journal), workspaces, outbox.clone());
    let executions = executions.await.map_err(failed)?;
    tell(executions.trouble(), |trouble| Some(trouble.clone()));

    let tasks = Arc::new(Tasks::new(executions.clone(), outbox));
    tell(membership.trouble(), |trouble| {
        Some(format!("sealed tasks wait: {trouble}"))
    });
    let over = transport.clone();
    tokio::spawn(async move {
        let why = membership.run(custody, over).await;
        // A device that nobody made a member has nothing to say.
        if !matches!(why, MemberError::NotApproved) {
            say(format!(
                "this device opens no sealed task: {why}. If the next `byok run` says so again, pair \
                 it with --e2ee"
            ));
        }
    });
    let exchange = tokio::spawn(async move { connection.run(&*transport, tasks).await });
    Ok(Running {
        exchange,
        executions,
        mailbox,
        restart,
    })
}

/// The Host may still answer meanwhile, because the exchange goes on.
async fn end(running: &Running, delivers: bool) -> Result<(), Failure> {
    if timeout(STOP_WITHIN, running.executions.stop())
        .await
        .is_err()
    {
        let failure = Failure::new(Exit::Undecided, "an agent may still run");
        return Err(failure.hint("The next start ends it"));
    }
    if delivers {
        let delivered = async {
            loop {
                // First, because the last report may be on its way to the store.
                sleep(Duration::from_millis(50)).await;
                let waiting = running.mailbox.waiting(&BTreeSet::new(), 1, 1).await;
                if waiting.is_ok_and(|waiting| waiting.is_empty()) {
                    return;
                }
            }
        };
        let _ = timeout(DELIVER_WITHIN, delivered).await;
    }
    Ok(())
}

fn id(candidate: &Candidate) -> &str {
    candidate.runtime.descriptor().id.as_str()
}

pub(crate) fn consent(without_asking: bool) -> watch::Receiver<Consent> {
    let consent = if without_asking {
        Consent::Everybody
    } else {
        Consent::Nobody
    };
    watch::channel(consent).1
}

/// The `known` runtimes, or those that `named` says, in its order. One that cannot ask is left out
/// when the user has not let the agents work without asking.
pub(crate) fn candidates(
    known: Vec<WorkerRuntime>,
    named: &[Agent],
    without_asking: bool,
) -> Result<Vec<Candidate>, Failure> {
    let known = known.into_iter().map(|runtime| Candidate {
        runtime: Arc::new(runtime),
        executable: None,
    });
    let may_run = |candidate: &Candidate| {
        without_asking || !candidate.runtime.descriptor().only_without_asking
    };
    let (known, held): (Vec<_>, Vec<_>) = known.partition(may_run);
    if named.is_empty() {
        return Ok(known);
    }
    let of_name = |named: &Agent| {
        let Some(candidate) = known.iter().find(|candidate| id(candidate) == named.id) else {
            if held.iter().any(|candidate| id(candidate) == named.id) {
                let why = format!("the agent `{}` cannot ask before it acts", named.id);
                return Err(Failure::new(Exit::Usage, why)
                    .hint("Set `run-without-asking` in the config file, or leave the agent out"));
            }
            let names: Vec<_> = known.iter().map(id).collect();
            let (name, names) = (&named.id, names.join(", "));
            let why = format!("byok knows no agent `{name}`, only {names}");
            return Err(Failure::new(Exit::Usage, why));
        };
        Ok(Candidate {
            executable: named.program.clone(),
            ..candidate.clone()
        })
    };
    let chosen = named
        .iter()
        .map(of_name)
        .collect::<Result<Vec<_>, Failure>>()?;
    let mut seen = BTreeSet::new();
    if let Some(twice) = chosen.iter().find(|candidate| !seen.insert(id(candidate))) {
        let why = format!("the agent `{}` is named twice", id(twice));
        return Err(Failure::new(Exit::Usage, why));
    }
    Ok(chosen)
}

/// Shows every change that is worth a line.
fn tell<T: Send + Sync + 'static>(
    mut news: watch::Receiver<T>,
    line: impl Fn(&T) -> Option<String> + Send + 'static,
) {
    tokio::spawn(async move {
        while news.changed().await.is_ok() {
            let line = line(&news.borrow_and_update());
            if let Some(line) = line {
                say(line);
            }
        }
    });
}

/// How a terminal, also one that closes, and a service manager ask a program to stop.
#[cfg(unix)]
struct Signals {
    interrupt: Signal,
    terminate: Signal,
    /// `None` when it was started to outlive its terminal, as by `nohup`.
    hangup: Option<Signal>,
}

#[cfg(unix)]
impl Signals {
    fn listen() -> io::Result<Self> {
        let hangup = (!ignores_hangup()).then(|| signal(SignalKind::hangup()));
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
            hangup: hangup.transpose()?,
        })
    }

    async fn next(&mut self) {
        let hangup = async {
            match &mut self.hangup {
                Some(hangup) => hangup.recv().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = self.interrupt.recv() => {}
            _ = self.terminate.recv() => {}
            _ = hangup => {}
        }
    }
}

#[cfg(windows)]
struct Signals(tokio::signal::windows::CtrlC);

#[cfg(windows)]
impl Signals {
    fn listen() -> io::Result<Self> {
        tokio::signal::windows::ctrl_c().map(Self)
    }

    async fn next(&mut self) {
        self.0.recv().await;
    }
}
