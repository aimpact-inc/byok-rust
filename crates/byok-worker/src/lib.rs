//! The process that runs one session of a coding agent. See [`byok_runtime::pipe`] for how the
//! device talks to it.
//!
//! The process gets the environment of the agent as its own, so everything in it already sees
//! nothing else.

// Only frames may go to stdout.
#![deny(clippy::print_stdout)]

mod acp;
mod cli;
mod gate;
mod pi;
mod redact;
mod search;
mod skills;
pub mod tools;

use byok_platform::process_tree::ProcessTrees;
use byok_runtime::pipe::{self, Call, Hello, PipeError, ToDevice, ToWorker};
use byok_runtime::{
    Control, ControlError, Descriptor, Event, Found, Launch, OpenError, Runtime, Session,
    Unavailable, UnavailableCause,
};
use gate::{DeviceGate, PipeGate};
use redact::Redactor;
use std::io::{self, Read};
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncWriteExt, DuplexStream};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::time::timeout;

const FRAMES: usize = 16;
/// How long a driver may take to close a session after the device is gone.
const CLOSE_WITHIN: Duration = Duration::from_secs(10);
/// Longer than the drop of a process tree takes.
const EXIT_WITHIN: Duration = Duration::from_secs(5);

/// An agent that this program can run.
#[derive(Debug)]
pub struct Driver {
    pub descriptor: Descriptor,
    /// What the runtime starts itself belongs into the trees. A tree that it still holds when the
    /// process exits is dropped, and so ended. A runtime whose library starts the agent uses no
    /// tree, and leaves the end of its processes to the device.
    pub runtime: fn(Arc<ProcessTrees>) -> Box<dyn Runtime>,
}

/// The drivers of this program.
pub fn drivers() -> Vec<Driver> {
    let mut drivers = cli::drivers();
    drivers.push(pi::driver());
    drivers.extend(cli::more_drivers());
    drivers.extend(acp::drivers());
    drivers
}

/// The pi driver without release digest verification, only for test harnesses that speak the host
/// profile with a fake binary.
#[cfg(feature = "testing")]
pub fn unpinned_pi_driver() -> Driver {
    pi::unpinned_driver()
}

/// Runs one session over stdin and stdout. What still runs when it returns is in the tree that the
/// device holds of this process.
pub fn run(drivers: Vec<Driver>) -> ExitCode {
    // The second thread still sees the device go when a driver blocks the first.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build();
    let result = match runtime {
        Ok(runtime) => {
            let result = runtime.block_on(serve(drivers));
            runtime.shutdown_timeout(EXIT_WITHIN);
            result
        }
        Err(error) => Err(error.into()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

type Frames = mpsc::Receiver<Result<ToWorker, PipeError>>;

/// The stdin of tokio would hold up the shutdown of the runtime for as long as the device lives.
fn stdin() -> io::Result<DuplexStream> {
    let (mut write, read) = tokio::io::duplex(64 * 1024);
    let runtime = tokio::runtime::Handle::current();
    std::thread::Builder::new().spawn(move || {
        let mut stdin = io::stdin().lock();
        let mut bytes = vec![0; 64 * 1024];
        while let Ok(length @ 1..) = stdin.read(&mut bytes) {
            if runtime.block_on(write.write_all(&bytes[..length])).is_err() {
                break;
            }
        }
    })?;
    Ok(read)
}

async fn serve(drivers: Vec<Driver>) -> Result<(), PipeError> {
    let mut stdin = stdin()?;
    let mut stdout = tokio::io::stdout();
    pipe::write(&mut stdout, &Hello::new(pipe::BUILD)).await?;
    match pipe::read::<Hello>(&mut stdin).await? {
        Some(hello) => hello.check()?,
        None => return Ok(()),
    }

    let (read, mut frames) = mpsc::channel(FRAMES);
    tokio::spawn(async move {
        while let Some(frame) = pipe::read(&mut stdin).await.transpose() {
            let broken = frame.is_err();
            if read.send(frame).await.is_err() || broken {
                break;
            }
        }
    });
    let (out, written) = mpsc::channel(FRAMES);
    let (stop, stopped) = oneshot::channel();
    let writer = tokio::spawn(write_frames(stdout, written, stopped));

    let gate = Arc::new(PipeGate::new(out.clone()));
    let mut control = None;
    let result = session(drivers, &mut frames, &out, &gate, &mut control).await;
    if let Err(error) = &result {
        let _ = out.send(ToDevice::Failed(error.to_string())).await;
    }
    drop(stop);
    gate.deny_all();
    if let Some(control) = control {
        // What the driver cannot end, the device ends with the tree of this process.
        let _ = timeout(CLOSE_WITHIN, control.close()).await;
    }
    let _ = writer.await;
    result
}

/// Writes until it is stopped, and then what is left.
async fn write_frames(
    mut stdout: tokio::io::Stdout,
    mut frames: mpsc::Receiver<ToDevice>,
    mut stopped: oneshot::Receiver<()>,
) {
    loop {
        let frame = tokio::select! {
            frame = frames.recv() => frame,
            _ = &mut stopped, if !frames.is_closed() => {
                frames.close();
                continue;
            }
        };
        let Some(frame) = frame else { return };
        let written = match pipe::write(&mut stdout, &frame).await {
            Err(error @ PipeError::TooLong(_)) => {
                let _ = pipe::write(&mut stdout, &ToDevice::Failed(error.to_string())).await;
                return;
            }
            written => written,
        };
        // The device is gone, and its other pipe says the same.
        if written.is_err() {
            return;
        }
    }
}

enum Answer {
    Found(Found),
    Session(Session),
}

/// Returns when the device is gone or the session is over. `opened` still has to be closed then.
async fn session(
    drivers: Vec<Driver>,
    frames: &mut Frames,
    out: &mpsc::Sender<ToDevice>,
    gate: &Arc<PipeGate>,
    opened: &mut Option<Arc<dyn Control>>,
) -> Result<(), PipeError> {
    let runtimes = drivers.iter().map(|driver| driver.descriptor.clone());
    send(out, ToDevice::Runtimes(runtimes.collect())).await;
    let (launch, is_probe) = match frames.recv().await.transpose()? {
        // The device only wanted to know what this program can run.
        None => return Ok(()),
        Some(ToWorker::Launch(launch)) => (*launch, false),
        Some(ToWorker::Probe(launch)) => (*launch, true),
        Some(ToWorker::DetectAgents) => {
            send(out, ToDevice::DetectedAgents(acp::detect_installed())).await;
            return Ok(());
        }
        Some(ToWorker::ListProviders {
            records,
            executable,
        }) => {
            let redactor = Redactor::new(None, &[]);
            let listing = pi::list_providers(records.into(), executable.into());
            let answer = tokio::select! {
                answer = listing => answer,
                frame = frames.recv() => return match frame.transpose()? {
                    None => Ok(()),
                    Some(_) => Err(PipeError::Unexpected("no session is open")),
                },
            };
            match answer {
                Ok(presets) => send(out, ToDevice::Providers(presets)).await,
                Err(error) => send(out, ToDevice::Refused(refusal(error, &redactor))).await,
            }
            return Ok(());
        }
        Some(ToWorker::ListModels {
            records,
            scratch,
            executable,
            provider,
            provider_key,
        }) => {
            let key = if provider_key {
                match frames.recv().await.transpose()? {
                    None => return Ok(()),
                    Some(ToWorker::Key(key)) => Some(key),
                    Some(_) => return Err(PipeError::Unexpected("the key follows the request")),
                }
            } else {
                None
            };
            let redactor = Redactor::new(key.as_ref(), &[]);
            let listing = pi::list_models(
                records.into(),
                scratch.into(),
                executable.into(),
                *provider,
                key,
            );
            let answer = tokio::select! {
                answer = listing => answer,
                frame = frames.recv() => return match frame.transpose()? {
                    None => Ok(()),
                    Some(_) => Err(PipeError::Unexpected("no session is open")),
                },
            };
            match answer {
                Ok(models) => send(out, ToDevice::Models(models)).await,
                Err(error) => send(out, ToDevice::Refused(refusal(error, &redactor))).await,
            }
            return Ok(());
        }
        Some(ToWorker::AccountStatus {
            runtime,
            records,
            cwd,
            executable,
        }) => {
            let redactor = Redactor::new(None, &[]);
            let launch = probe_launch(cwd, executable);
            let query = async {
                let driver = find_driver(&drivers, &runtime, &records)?;
                driver.account_status(launch).await
            };
            let answer = tokio::select! {
                answer = query => answer,
                frame = frames.recv() => return match frame.transpose()? {
                    None => Ok(()),
                    Some(_) => Err(PipeError::Unexpected("no session is open")),
                },
            };
            match answer {
                Ok(status) => send(out, ToDevice::AccountStatus(status)).await,
                Err(error) => send(out, ToDevice::Refused(refusal(error, &redactor))).await,
            }
            return Ok(());
        }
        Some(ToWorker::AccountUsage {
            runtime,
            records,
            cwd,
            executable,
        }) => {
            let redactor = Redactor::new(None, &[]);
            let launch = probe_launch(cwd, executable);
            let query = async {
                let driver = find_driver(&drivers, &runtime, &records)?;
                driver.account_usage(launch).await
            };
            let answer = tokio::select! {
                answer = query => answer,
                frame = frames.recv() => return match frame.transpose()? {
                    None => Ok(()),
                    Some(_) => Err(PipeError::Unexpected("no session is open")),
                },
            };
            match answer {
                Ok(usage) => send(out, ToDevice::AccountUsage(usage)).await,
                Err(error) => send(out, ToDevice::Refused(refusal(error, &redactor))).await,
            }
            return Ok(());
        }
        Some(ToWorker::Prepare(mut input)) => {
            input.env = std::env::vars_os().collect();
            let redactor = Redactor::new(None, &input.mcp_servers);
            let query = async {
                let driver = drivers
                    .iter()
                    .find(|driver| driver.descriptor.prepare_input)
                    .ok_or_else(|| OpenError::Unsupported("prepare_input".into()))?;
                let trees = ProcessTrees::open(&input.records)
                    .map_err(|error| OpenError::Failed(error.to_string()))?;
                let runtime = (driver.runtime)(Arc::new(trees));
                runtime.prepare(*input).await
            };
            let answer = tokio::select! {
                answer = query => answer,
                frame = frames.recv() => return match frame.transpose()? {
                    None => Ok(()),
                    Some(_) => Err(PipeError::Unexpected("no session is open")),
                },
            };
            match answer {
                Ok(prepared) => send(out, ToDevice::Prepared(prepared)).await,
                Err(error) => send(out, ToDevice::Refused(refusal(error, &redactor))).await,
            }
            return Ok(());
        }
        Some(_) => return Err(PipeError::Unexpected("the launch comes first")),
    };
    let provider_key = if launch.provider_key {
        match frames.recv().await.transpose()? {
            None => return Ok(()),
            Some(ToWorker::Key(key)) => Some(key),
            Some(_) => return Err(PipeError::Unexpected("the key follows the launch")),
        }
    } else {
        None
    };
    let search_keys = if launch.search_keys {
        match frames.recv().await.transpose()? {
            None => return Ok(()),
            Some(ToWorker::SearchKeys(keys)) => keys,
            Some(_) => return Err(PipeError::Unexpected("the search keys follow the launch")),
        }
    } else {
        byok_runtime::SearchKeys::default()
    };

    let mut redactor =
        Redactor::with_search(provider_key.as_ref(), &search_keys, &launch.mcp_servers);
    let sees_images = launch.images;
    let opening = async {
        let runtime = find(&drivers, &launch)?;
        let gate = launch.tool_gate.then(|| {
            let (questions, redactor) = (
                gate.clone(),
                Redactor::with_search(provider_key.as_ref(), &search_keys, &launch.mcp_servers),
            );
            Arc::new(DeviceGate {
                questions,
                redactor,
            }) as _
        });
        let launch = Launch {
            cwd: launch.cwd.into(),
            scratch: launch.scratch.into(),
            state: launch.state.into(),
            env: std::env::vars_os().collect(),
            executable: launch.executable.map(Into::into),
            model: launch.model,
            effort: launch.effort,
            instructions: launch.instructions,
            provider: launch.provider,
            subscription: launch.subscription,
            resume: launch.resume,
            provider_key,
            mcp_servers: launch.mcp_servers,
            tool_gate: gate,
            file_scope: launch.file_scope,
            read_only: launch.read_only,
            without_asking: launch.without_asking,
            images: launch.images,
            skills: launch.skills,
            search: launch.search,
            search_keys,
            prepared: launch.prepared,
        };
        if is_probe {
            let found = byok_runtime::probe(&*runtime, launch).await;
            return found.map(Answer::Found);
        }
        let session = byok_runtime::open(&*runtime, launch).await;
        session.map(Answer::Session)
    };
    let answer = tokio::select! {
        answer = opening => answer,
        frame = frames.recv() => return match frame.transpose()? {
            None => Ok(()),
            Some(_) => Err(PipeError::Unexpected("the session is not open yet")),
        },
    };
    let Session { control, events } = match answer {
        Ok(Answer::Session(session)) => session,
        Ok(Answer::Found(found)) => {
            send(out, ToDevice::Found(found)).await;
            return Ok(());
        }
        Err(error) => {
            send(out, ToDevice::Refused(refusal(error, &redactor))).await;
            return Ok(());
        }
    };
    *opened = Some(control.clone());
    send(out, ToDevice::Opened(control.session_ref())).await;

    let room = Arc::new(Semaphore::new(0));
    let (closed, is_closed) = oneshot::channel();
    let mut closed = Some(closed);
    let sending = send_events(events, is_closed, &mut redactor, room.clone(), out);
    tokio::pin!(sending);
    loop {
        let frame = tokio::select! {
            () = &mut sending => return Ok(()),
            frame = frames.recv() => frame.transpose()?,
        };
        match frame {
            None => return Ok(()),
            Some(ToWorker::Room) => room.add_permits(1),
            Some(ToWorker::Verdict { id, verdict }) => gate.answer(id, verdict)?,
            // Every call has a task of its own, so that one that takes long holds up no other.
            Some(ToWorker::Call { id, call }) => {
                let (control, out) = (control.clone(), out.clone());
                tokio::spawn(async move {
                    let result = match call {
                        Call::Prompt(input) | Call::Steer(input)
                            if !input.images.is_empty() && !sees_images =>
                        {
                            Err(ControlError::Unsupported)
                        }
                        Call::Prompt(input) => control.prompt(input).await,
                        Call::Steer(input) => control.steer(input).await,
                        Call::Interrupt => control.interrupt().await,
                    };
                    send(&out, ToDevice::Reply { id, result }).await;
                });
            }
            Some(ToWorker::Close) => {
                let (control, closed) = (control.clone(), closed.take());
                // After it the events end, and with them this loop.
                tokio::spawn(async move {
                    // The device takes its proof from the process tree.
                    let _ = control.close().await;
                    drop(closed);
                });
            }
            Some(
                ToWorker::Launch(_)
                | ToWorker::Probe(_)
                | ToWorker::DetectAgents
                | ToWorker::ListProviders { .. }
                | ToWorker::ListModels { .. }
                | ToWorker::AccountStatus { .. }
                | ToWorker::AccountUsage { .. }
                | ToWorker::Prepare(_)
                | ToWorker::Key(_)
                | ToWorker::SearchKeys(_),
            ) => {
                return Err(PipeError::Unexpected("the session is already open"));
            }
        }
    }
}

fn find(drivers: &[Driver], launch: &pipe::Launch) -> Result<Box<dyn Runtime>, OpenError> {
    find_driver(drivers, &launch.runtime, &launch.records)
}

fn find_driver(
    drivers: &[Driver],
    runtime: &byok_kernel::Executor,
    records: &std::ffi::OsStr,
) -> Result<Box<dyn Runtime>, OpenError> {
    let driver = drivers
        .iter()
        .find(|driver| driver.descriptor.id == *runtime)
        .ok_or_else(|| {
            OpenError::Unavailable(Unavailable {
                cause: UnavailableCause::NotInstalled,
                reason: "this worker does not have it".into(),
            })
        })?;
    let trees = ProcessTrees::open(Path::new(records))
        .map_err(|error| OpenError::Failed(error.to_string()))?;
    Ok((driver.runtime)(Arc::new(trees)))
}

fn probe_launch(cwd: std::ffi::OsString, executable: Option<std::ffi::OsString>) -> Launch {
    let cwd = std::path::PathBuf::from(cwd);
    Launch {
        scratch: cwd.clone(),
        state: cwd.clone(),
        cwd,
        env: std::env::vars_os().collect(),
        executable: executable.map(Into::into),
        model: None,
        effort: None,
        instructions: None,
        provider: None,
        subscription: false,
        resume: None,
        provider_key: None,
        mcp_servers: Vec::new(),
        tool_gate: None,
        file_scope: None,
        read_only: false,
        without_asking: false,
        images: false,
        skills: Vec::new(),
        search: None,
        search_keys: byok_runtime::SearchKeys::default(),
        prepared: None,
    }
}

fn refusal(error: OpenError, redactor: &Redactor) -> OpenError {
    match error {
        OpenError::Unavailable(Unavailable { cause, reason }) => {
            let reason = redactor.text(reason);
            OpenError::Unavailable(Unavailable { cause, reason })
        }
        OpenError::NotResumable(reason) => OpenError::NotResumable(redactor.text(reason)),
        OpenError::Failed(reason) => OpenError::Failed(redactor.text(reason)),
        // The device ends whatever still runs.
        OpenError::StillRunning(_) => OpenError::Failed(redactor.text(error.to_string())),
        // The name of an option, or the words of the agent about it.
        OpenError::Unsupported(what) => OpenError::Unsupported(redactor.text(what)),
        OpenError::Missing(_) => error,
    }
}

/// A failure means that the device is gone, which the end of stdin tells too.
async fn send(out: &mpsc::Sender<ToDevice>, frame: ToDevice) {
    let _ = out.send(frame).await;
}

/// The driver sends nothing more after its `close`, although something of it may hold the channel.
async fn send_events(
    mut events: mpsc::Receiver<Event>,
    mut closed: oneshot::Receiver<()>,
    redactor: &mut Redactor,
    room: Arc<Semaphore>,
    out: &mpsc::Sender<ToDevice>,
) {
    loop {
        let event = tokio::select! {
            event = events.recv() => event,
            _ = &mut closed, if !events.is_closed() => {
                events.close();
                continue;
            }
        };
        let last = event.is_none();
        let heard = match event {
            Some(event) => redactor.event(event),
            None => redactor.rest().into_iter().collect(),
        };
        for event in heard {
            let Ok(place) = room.acquire().await else {
                unreachable!("nobody closes the semaphore")
            };
            place.forget();
            send(out, ToDevice::Event(event)).await;
        }
        if last {
            return;
        }
    }
}
