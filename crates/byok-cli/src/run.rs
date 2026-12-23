//! `byok run`: the device at work, until somebody stops it or the Host ends it.

use crate::failure::{Exit, Failure};
use crate::{pairing, runtime, say};
use async_trait::async_trait;
use byok_device::connection::{HttpTransport, Introduction};
use byok_device::environment;
use byok_device::executions::{Declined, Executions, Work};
use byok_device::home::DeviceRoot;
use byok_device::identity::{
    DeviceName, Identity, IdentityError, Secrets, Settings, StoredPairing, stored,
};
use byok_device::mailbox::{Connection, Halt};
use byok_device::providers::Providers;
use byok_device::runtimes::{Candidate, Runtimes};
use byok_device::tasks::{Assignment, TaskOutbox, Tasks};
use byok_device::worker::WorkerRuntime;
use byok_device::workspaces::{Admission, AgentWorkspaces, Place};
use byok_kernel::device::Offer;
use byok_store::{Mailbox, SqliteJournal, SqliteMailbox};
use std::collections::{BTreeMap, BTreeSet};
use std::env::consts::EXE_SUFFIX;
use std::ffi::OsString;
use std::fmt::Display;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

/// The program that runs an agent. It is installed beside this one, see ADR-0004.
const WORKER: &str = "byok-worker";
/// Longer than a worker may take to end its agent and the device to prove it.
const STOP_WITHIN: Duration = Duration::from_secs(30);
/// How long the last reports may take to the Host. What is left goes out after the next start.
const DELIVER_WITHIN: Duration = Duration::from_secs(5);

#[derive(Debug, clap::Args)]
pub(crate) struct Run {
    /// An agent that may take tasks, with its program when it is not the one that you installed.
    /// Repeat it for more. A task that leaves the choice to this device gets the first one that can
    /// do it. The default is every agent that byok knows
    #[arg(long = "agent", value_name = "ID[=PROGRAM]")]
    agents: Vec<String>,
}

pub(crate) fn run(
    options: &Run,
    path: &Path,
    open_keys: impl Fn() -> Result<Box<dyn Secrets>, Failure>,
) -> Result<String, Failure> {
    let secrets = open_keys()?;
    let known = stored(path, &*secrets)?;
    let Some(pairing) = known.paired else {
        return Err(pairing::not_paired(known.unfinished));
    };
    let StoredPairing {
        origin, product_id, ..
    } = pairing;
    let device_name = DeviceName::new("byok")
        .map_err(|error| Failure::new(Exit::Failed, format!("the name of the device: {error}")))?;
    let settings = Settings {
        server_url: origin,
        product_id,
        // Only a new pairing sends it.
        device_name,
    };
    let root = DeviceRoot::open(path)?;
    let parts = Parts {
        identity: Arc::new(Identity::open(&root, settings, secrets)?),
        providers: Arc::new(Providers::open(&root, open_keys()?).map_err(failed)?),
        root,
        path: path.to_owned(),
        worker: worker()?,
    };
    let runtime = runtime()?;
    let result = runtime.block_on(work(options, parts));
    // A call that blocks may be left when the device could not stop in time.
    runtime.shutdown_timeout(Duration::from_secs(1));
    result.map(|()| "Stopped.\n".to_owned())
}

/// What exists before the first thread.
struct Parts {
    identity: Arc<Identity>,
    providers: Arc<Providers>,
    root: DeviceRoot,
    path: PathBuf,
    worker: PathBuf,
}

/// A device that exchanges messages with its Host.
struct Running {
    exchange: JoinHandle<Halt>,
    executions: Executions,
    mailbox: SqliteMailbox,
}

fn failed(error: impl Display) -> Failure {
    Failure::new(Exit::Failed, error)
}

fn worker() -> Result<PathBuf, Failure> {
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

async fn work(options: &Run, parts: Parts) -> Result<(), Failure> {
    let mut stop = Signals::listen().map_err(failed)?;
    let mut running = tokio::select! {
        running = begin(options, parts) => running?,
        () = stop.next() => return Ok(()),
    };
    let halt = tokio::select! {
        halt = &mut running.exchange => Some(halt.map_err(failed)?),
        () = stop.next() => None,
    };
    say("stopping");
    tokio::select! {
        ended = end(&running, halt.is_none()) => ended?,
        () = stop.next() => {
            let why = "stopped before every agent had ended";
            return Err(Failure::new(Exit::Undecided, why).hint("The next start ends the rest"));
        }
    }
    match halt {
        None => Ok(()),
        Some(Halt::Revoked) => Err(Failure::new(
            Exit::Refused,
            "the Host revoked this installation",
        )),
        Some(Halt::HelloRefused(why)) => {
            let why = format!("the Host does not accept this device: {why}");
            Err(Failure::new(Exit::Refused, why))
        }
        Some(Halt::Identity(why)) => Err(failed(why)),
        Some(Halt::CursorTooOld) => {
            let why = "the Host has deleted messages that this device never got";
            Err(failed(why).hint("Pair it again"))
        }
    }
}

async fn begin(options: &Run, parts: Parts) -> Result<Running, Failure> {
    let Parts {
        identity,
        providers,
        root,
        path,
        worker,
    } = parts;
    tell(root.orphans(), |orphans| {
        let orphans = orphans.as_ref()?;
        Some(format!("waiting for the agents of the last run: {orphans}"))
    });
    let homes = root.recover().await;
    tell(homes.restart_needed(), |causes| {
        let last = causes.last()?;
        Some(format!("only a restart of byok clears this up: {last:?}"))
    });

    match identity.resume().await {
        // Without the unfinished pairing the one before it counts.
        Ok(_) | Err(IdentityError::CodeRejected | IdentityError::PairingElsewhere(_)) => {}
        Err(error) => return Err(error.into()),
    }
    let introduction = Introduction::of_tasks(env!("CARGO_PKG_VERSION"));
    let transport = HttpTransport::new(identity, introduction)?;
    let file = transport.mailbox_file();
    let mailbox = SqliteMailbox::open(&path.join(&file)).map_err(failed)?;
    // A new pairing gets a new one of these too: its Host has never heard of the old tasks.
    let journal = SqliteJournal::open(&path.join(format!("journal-{file}"))).map_err(failed)?;
    let store = Arc::new(mailbox.clone());
    let (post, connection) = Connection::open(store).await.map_err(failed)?;
    tell(connection.trouble(), |trouble| Some(trouble.clone()));
    let outbox = Arc::new(TaskOutbox::new(post, transport.speaker()));
    tell(outbox.trouble(), |trouble| Some(trouble.clone()));

    let env = environment::of_agents(std::env::vars_os());
    let workers = homes.workers(worker);
    let known = workers.runtimes(env.clone()).await.map_err(failed)?;
    let candidates = candidates(known, &options.agents)?;
    let names: Vec<_> = candidates.iter().map(id).collect();
    say(format!("running with {}", names.join(", ")));
    let admission = Admit {
        runtimes: Runtimes::new(candidates, providers),
        env,
    };
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
    let executions = Executions::open(homes, Arc::new(journal), workspaces, outbox.clone());
    let executions = executions.await.map_err(failed)?;
    tell(executions.trouble(), |trouble| Some(trouble.clone()));

    let tasks = Arc::new(Tasks::new(executions.clone(), outbox));
    let exchange = tokio::spawn(async move { connection.run(&transport, tasks).await });
    Ok(Running {
        exchange,
        executions,
        mailbox,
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

/// The `known` runtimes, or those that `named` says, in its order.
fn candidates(known: Vec<WorkerRuntime>, named: &[String]) -> Result<Vec<Candidate>, Failure> {
    let known = known.into_iter().map(|runtime| Candidate {
        runtime: Arc::new(runtime),
        executable: None,
    });
    let known: Vec<_> = known.collect();
    if named.is_empty() {
        return Ok(known);
    }
    let of_name = |named: &String| {
        let (name, program) = match named.split_once('=') {
            Some((name, program)) => (name, Some(program)),
            None => (named.as_str(), None),
        };
        let Some(candidate) = known.iter().find(|candidate| id(candidate) == name) else {
            let names: Vec<_> = known.iter().map(id).collect();
            let why = format!("byok knows no agent `{name}`, only {}", names.join(", "));
            return Err(Failure::new(Exit::Usage, why));
        };
        let program = program.map(std::path::absolute).transpose();
        Ok(Candidate {
            executable: program
                .map_err(|error| Failure::new(Exit::Usage, format!("--agent {name}: {error}")))?,
            ..candidate.clone()
        })
    };
    named.iter().map(of_name).collect()
}

/// Gives a task to the first agent that can do it.
struct Admit {
    runtimes: Runtimes,
    env: BTreeMap<OsString, OsString>,
}

#[async_trait]
impl Admission for Admit {
    async fn admit(&self, _: &Offer, content: &str, place: &Place) -> Result<Work, Declined> {
        let assignment = Assignment::read(content)?;
        let mut launch = place.launch(self.env.clone());
        launch.resume = assignment.resume;
        let chosen = self
            .runtimes
            .choose(&assignment.target, launch, false)
            .await;
        let chosen = chosen.map_err(Declined::Unable)?;
        Ok(Work {
            runtime: chosen.runtime,
            launch: chosen.launch,
            prompt: assignment.instruction,
            host_approves: false,
            time_limit: assignment.time_limit,
        })
    }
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

/// How a terminal and a service manager ask a program to stop.
#[cfg(unix)]
struct Signals([tokio::signal::unix::Signal; 2]);

#[cfg(unix)]
impl Signals {
    fn listen() -> io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        let interrupt = signal(SignalKind::interrupt())?;
        Ok(Self([interrupt, signal(SignalKind::terminate())?]))
    }

    async fn next(&mut self) {
        let [interrupt, terminate] = &mut self.0;
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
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
