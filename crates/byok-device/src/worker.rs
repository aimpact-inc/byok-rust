//! Sessions that run in a worker process of their own.
//!
//! A [`WorkerBrain`] is an ordinary [`Brain`]. See [`byok_brain::pipe`] for what goes over the
//! pipes. Four tasks serve a session: one writes frames, one reads them, one makes room for events
//! and one drains stderr.

use crate::restart::{Restart, RestartNeeded};
use async_trait::async_trait;
use byok_brain::pipe::{self, CLOSE_WITHIN, Call, Hello, PipeError, QUESTIONS, ToDevice, ToWorker};
pub use byok_brain::pipe::{BrainAction, BrainStatus};
use byok_brain::{
    AccountStatus, AccountUsage, Brain, Control, ControlError, Descriptor, DetectedAgent,
    DiscoveredModel, Event, Evidence, FailureClass, Found, Launch, OpenError, PrepareInput,
    PreparedOutput, Provider, ProviderKey, ProviderPreset, Session, SessionRef, StillRunning,
    ToolGate, TurnEnd, UserInput, Verdict,
};
use byok_platform::process_tree::{OwnedTree, Pipes, ProcessTrees, Root};
use std::collections::{BTreeMap, VecDeque};
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use std::{fmt, io};
use tokio::io::BufReader;
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::mpsc::{self, OwnedPermit};
use tokio::sync::{Semaphore, oneshot, watch};
use tokio::task::{AbortHandle, JoinSet, spawn_blocking};
use tokio::time::timeout;
use zeroize::Zeroizing;

/// How many events wait for whoever reads them. After that the worker, and then the agent, waits.
const EVENTS: usize = 32;
const FRAMES: usize = 16;
/// The first start of a new program has taken more than a minute on a busy Mac, perhaps because the
/// system checks the file.
const HELLO_WITHIN: Duration = Duration::from_secs(180);
/// The worker starts its agent in this time, which can be a new program too.
const OPEN_WITHIN: Duration = Duration::from_secs(180);
const END_WITHIN: Duration = Duration::from_secs(10);

/// Starts the worker program.
#[derive(Clone, Debug)]
pub struct Workers {
    program: PathBuf,
    records: PathBuf,
    trees: Arc<ProcessTrees>,
    restart: Restart,
}

impl Workers {
    pub(crate) fn new(
        program: PathBuf,
        records: PathBuf,
        trees: Arc<ProcessTrees>,
        restart: Restart,
    ) -> Self {
        Self {
            program,
            records,
            trees,
            restart,
        }
    }

    /// Workers without a device, for the test of a driver. A device takes
    /// [`Homes::workers`](crate::home::Homes::workers): nothing ends what these leave behind when
    /// this process is killed.
    ///
    /// `program` is absolute. `records` is the directory of [`ProcessTrees::open`], which every
    /// worker gets too. Nothing else may be in it.
    pub fn open(program: PathBuf, records: &Path) -> io::Result<Self> {
        let records = std::path::absolute(records)?;
        let trees = Arc::new(ProcessTrees::open(&records)?);
        Ok(Self::new(program, records, trees, Restart::default()))
    }

    /// Asks a worker what it can run. `env` is its complete environment, as [`Launch::env`] is for
    /// a session, because a driver may have to look for its agent.
    pub async fn brains(
        &self,
        env: BTreeMap<OsString, OsString>,
    ) -> Result<Vec<WorkerBrain>, OpenError> {
        // It opens no session, so any directory that exists will do.
        let cwd = self.program.parent().unwrap_or(&self.program).to_owned();
        let mut worker = self.start(env, cwd).await?;
        let described = worker.greet().await.map_err(failed);
        worker.tree.end().await?;
        let brain = |descriptor| WorkerBrain {
            workers: self.clone(),
            descriptor,
        };
        Ok(described?.into_iter().map(brain).collect())
    }

    /// Asks the worker to list coding-agent CLIs installed in `env` without probing or starting
    /// them, keeping `oar` confined to `byok-worker` (`ADR-0004`).
    pub async fn detect_agents(
        &self,
        env: BTreeMap<OsString, OsString>,
    ) -> Result<Vec<DetectedAgent>, OpenError> {
        let cwd = self.program.parent().unwrap_or(&self.program).to_owned();
        let mut worker = self.start(env, cwd).await?;
        let answer = worker
            .ask_once(std::iter::once(ToWorker::DetectAgents))
            .await;
        worker.tree.end().await?;
        let ToDevice::DetectedAgents(agents) = answer? else {
            return Err(unexpected());
        };
        Ok(agents)
    }

    /// Local user action only. Use the user's agent environment and default executable.
    /// Check may run the CLI and contact its vendor. Only Install and Update allow writes.
    pub async fn maintain_brain(
        &self,
        id: &str,
        action: BrainAction,
        env: BTreeMap<OsString, OsString>,
    ) -> Result<BrainStatus, OpenError> {
        let brain = byok_kernel::Executor::new(id).map_err(failed)?;
        let cwd = self.program.parent().unwrap_or(&self.program).to_owned();
        let mut worker = self.start(env, cwd).await?;
        let request = ToWorker::MaintainBrain { brain, action };
        // Allow the vendor's ten-minute installer budget plus probes and cleanup.
        let answer = async {
            worker.greet().await.map_err(failed)?;
            worker
                .exchange(std::iter::once(request), Duration::from_secs(720))
                .await
        }
        .await;
        worker.tree.end().await?;
        let ToDevice::BrainStatus(status) = answer? else {
            return Err(unexpected());
        };
        Ok(status)
    }

    /// Asks the worker to query the pinned pi-runtime executable's built-in provider catalog.
    pub async fn list_providers(
        &self,
        executable: PathBuf,
        env: BTreeMap<OsString, OsString>,
    ) -> Result<Vec<ProviderPreset>, OpenError> {
        let cwd = self.program.parent().unwrap_or(&self.program).to_owned();
        let mut worker = self.start(env, cwd).await?;
        let frame = ToWorker::ListProviders {
            records: self.records.clone().into(),
            executable: executable.into(),
        };
        let answer = worker.ask_once(std::iter::once(frame)).await;
        worker.tree.end().await?;
        let ToDevice::Providers(presets) = answer? else {
            return Err(unexpected());
        };
        Ok(presets)
    }

    /// Asks the worker to run model discovery through the pinned pi-runtime executable. The key
    /// travels only over the private worker pipe and never touches disk or environment variables.
    pub async fn list_models(
        &self,
        executable: PathBuf,
        scratch: PathBuf,
        provider: Provider,
        key: Option<ProviderKey>,
        mut env: BTreeMap<OsString, OsString>,
    ) -> Result<Vec<DiscoveredModel>, OpenError> {
        let temporary = ["TMPDIR", "TEMP", "TMP"];
        env.retain(|name, _| !temporary.iter().any(|t| name.eq_ignore_ascii_case(t)));
        env.extend(temporary.map(|name| (name.into(), scratch.clone().into())));
        let mut worker = self.start(env, scratch.clone()).await?;
        let frame = ToWorker::ListModels {
            records: self.records.clone().into(),
            scratch: scratch.into(),
            executable: executable.into(),
            provider: Box::new(provider),
            provider_key: key.is_some(),
        };
        let frames = std::iter::once(frame).chain(key.map(ToWorker::Key));
        let answer = worker.ask_once(frames).await;
        worker.tree.end().await?;
        let ToDevice::Models(models) = answer? else {
            return Err(unexpected());
        };
        Ok(models)
    }

    async fn start(
        &self,
        mut env: BTreeMap<OsString, OsString>,
        cwd: PathBuf,
    ) -> Result<Worker, OpenError> {
        env.retain(|name, _| !configures_a_driver(name));
        let trees = self.trees.clone();
        let root = Root {
            program: self.program.clone(),
            args: Vec::new(),
            env,
            cwd,
        };
        let (tree, pipes) = spawn_blocking(move || trees.spawn(root))
            .await
            .map_err(failed)?
            .map_err(failed)?;
        let tree = Tree {
            owned: Arc::new(Mutex::new(Some(tree))),
            restart: self.restart.clone(),
        };
        match streams(pipes) {
            Ok((stdin, stdout)) => Ok(Worker {
                tree,
                stdin,
                stdout,
            }),
            Err(error) => {
                tree.end().await?;
                Err(failed(error))
            }
        }
    }
}

/// The agent library of a worker reads its own settings there, such as another executable or no
/// approvals. The worker is too late to remove them: changing its own environment is unsafe.
fn configures_a_driver(name: &OsStr) -> bool {
    let prefix = name.as_encoded_bytes().get(..4);
    prefix.is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"OAR_"))
}

fn failed(error: impl fmt::Display) -> OpenError {
    OpenError::Failed(error.to_string())
}

fn unexpected() -> OpenError {
    failed(PipeError::Unexpected("no session is open"))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The process tree of a worker. Its calls block, so they run on threads that may.
#[derive(Debug)]
struct Tree {
    owned: Arc<Mutex<Option<OwnedTree>>>,
    restart: Restart,
}

impl Tree {
    async fn end(&self) -> Result<(), StillRunning> {
        let tree = self.owned.clone();
        spawn_blocking(move || Self::finish(&tree))
            .await
            .map_err(|error| StillRunning(error.to_string()))?
    }

    fn finish(tree: &Mutex<Option<OwnedTree>>) -> Result<(), StillRunning> {
        let mut owned = lock(tree);
        if let Some(running) = owned.as_mut() {
            running
                .end(END_WITHIN)
                .map_err(|error| StillRunning(error.to_string()))?;
            *owned = None;
        }
        Ok(())
    }
}

/// Nobody waits for the end of a tree that was not proven ended before, so a failure goes to whoever
/// watches the device.
impl Drop for Tree {
    fn drop(&mut self) {
        // Cancellation can leave a blocking end in flight. Never wait for it here.
        if self.owned.try_lock().is_ok_and(|owned| owned.is_none()) {
            return;
        }
        let tree = self.owned.clone();
        let restart = self.restart.clone();
        let ending = move || {
            if let Err(error) = Self::finish(&tree) {
                restart.need(RestartNeeded::WorkerLost(error));
            }
        };
        if let Err(error) = std::thread::Builder::new().spawn(ending) {
            self.restart
                .need(RestartNeeded::WorkerLost(StillRunning(error.to_string())));
        }
    }
}

/// A worker that has no session yet.
struct Worker {
    tree: Tree,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

fn streams(pipes: Pipes) -> io::Result<(ChildStdin, BufReader<ChildStdout>)> {
    let stdin = ChildStdin::from_std(pipes.stdin)?;
    let stdout = ChildStdout::from_std(pipes.stdout)?;
    let mut stderr = ChildStderr::from_std(pipes.stderr)?;
    // An agent library may print what it likes, so nothing of it is kept or logged.
    tokio::spawn(async move { tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await });
    Ok((stdin, BufReader::new(stdout)))
}

impl Worker {
    async fn greet(&mut self) -> Result<Vec<Descriptor>, PipeError> {
        let greeting = async {
            let hello: Hello = pipe::read(&mut self.stdout)
                .await?
                .ok_or(PipeError::Ended)?;
            hello.check()?;
            pipe::write(&mut self.stdin, &Hello::new(pipe::BUILD)).await?;
            let ToDevice::Brains(brains) = self.next().await? else {
                return Err(PipeError::Unexpected("the worker did not say what it runs"));
            };
            Ok(brains)
        };
        match timeout(HELLO_WITHIN, greeting).await {
            Ok(result) => result,
            Err(_) => Err(PipeError::Broken(io::ErrorKind::TimedOut.into())),
        }
    }

    async fn next(&mut self) -> Result<ToDevice, PipeError> {
        pipe::read(&mut self.stdout).await?.ok_or(PipeError::Ended)
    }

    async fn open(
        &mut self,
        launch: pipe::Launch,
        key: Option<byok_brain::ProviderKey>,
        search_keys: byok_brain::SearchKeys,
        descriptor: &Descriptor,
    ) -> Result<SessionRef, OpenError> {
        let launch = ToWorker::Launch(Box::new(launch));
        let search_frame = (!search_keys.is_empty()).then_some(ToWorker::SearchKeys(search_keys));
        let frames = std::iter::once(launch)
            .chain(key.map(ToWorker::Key))
            .chain(search_frame);
        let ToDevice::Opened(session) = self.ask(frames, descriptor).await? else {
            return Err(unexpected());
        };
        Ok(session)
    }

    async fn probe(
        &mut self,
        launch: pipe::Launch,
        descriptor: &Descriptor,
    ) -> Result<Found, OpenError> {
        let probe = ToWorker::Probe(Box::new(launch));
        let answer = self.ask(std::iter::once(probe), descriptor).await?;
        let ToDevice::Found(found) = answer else {
            return Err(unexpected());
        };
        Ok(found)
    }

    /// The answer to the first frames.
    async fn ask(
        &mut self,
        frames: impl Iterator<Item = ToWorker>,
        descriptor: &Descriptor,
    ) -> Result<ToDevice, OpenError> {
        // `byok_brain` has checked the launch against this descriptor.
        if !self.greet().await.map_err(failed)?.contains(descriptor) {
            return Err(failed("the worker does not run what it described before"));
        }
        self.exchange(frames, OPEN_WITHIN).await
    }

    async fn ask_once(
        &mut self,
        frames: impl Iterator<Item = ToWorker>,
    ) -> Result<ToDevice, OpenError> {
        self.greet().await.map_err(failed)?;
        self.exchange(frames, OPEN_WITHIN).await
    }

    async fn exchange(
        &mut self,
        frames: impl Iterator<Item = ToWorker>,
        within: Duration,
    ) -> Result<ToDevice, OpenError> {
        let answer = async {
            for frame in frames {
                pipe::write(&mut self.stdin, &frame).await?;
            }
            self.next().await
        };
        match timeout(within, answer).await {
            Ok(Ok(ToDevice::Refused(error))) => Err(error),
            Ok(Ok(ToDevice::Failed(reason))) => Err(OpenError::Failed(reason)),
            Ok(answer) => answer.map_err(failed),
            Err(_) => Err(failed("the worker did not answer in time")),
        }
    }
}

/// One brain of the worker program. Every session gets a process of its own.
#[derive(Clone, Debug)]
pub struct WorkerBrain {
    workers: Workers,
    descriptor: Descriptor,
}

#[async_trait]
impl Brain for WorkerBrain {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, launch: Launch) -> Result<Found, OpenError> {
        let Parts {
            env,
            mut launch,
            provider_key,
            search_keys,
            ..
        } = self.parts(launch);
        // Nobody needs the keys to look for an agent.
        drop(provider_key);
        drop(search_keys);
        launch.provider_key = false;
        launch.search_keys = false;
        let mut worker = self.workers.start(env, launch.cwd.clone().into()).await?;
        let found = worker.probe(launch, &self.descriptor).await;
        worker.tree.end().await?;
        found
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let (_never, ended) = watch::channel(false);
        self.start_unless(launch, ended).await
    }

    async fn start_unless(
        &self,
        launch: Launch,
        mut ended: watch::Receiver<bool>,
    ) -> Result<Session, OpenError> {
        let Parts {
            env,
            launch,
            provider_key,
            search_keys,
            tool_gate,
        } = self.parts(launch);
        let mut worker = self.workers.start(env, launch.cwd.clone().into()).await?;
        let opened = tokio::select! {
            opened = worker.open(launch, provider_key, search_keys, &self.descriptor) => opened,
            _ = ended.wait_for(|ended| *ended) => Err(failed("the start was given up")),
        };
        match opened {
            Ok(session) => Ok(WorkerControl::start(worker, session, tool_gate)),
            Err(error) => {
                worker.tree.end().await?;
                Err(error)
            }
        }
    }

    async fn account_status(&self, launch: Launch) -> Result<AccountStatus, OpenError> {
        let question = |launch: pipe::Launch| ToWorker::AccountStatus {
            brain: launch.brain,
            records: launch.records,
            cwd: launch.cwd,
            executable: launch.executable,
        };
        let ToDevice::AccountStatus(status) = self.ask_driver(launch, question).await? else {
            return Err(unexpected());
        };
        Ok(status)
    }

    async fn account_usage(&self, launch: Launch) -> Result<AccountUsage, OpenError> {
        let question = |launch: pipe::Launch| ToWorker::AccountUsage {
            brain: launch.brain,
            records: launch.records,
            cwd: launch.cwd,
            executable: launch.executable,
        };
        let ToDevice::AccountUsage(usage) = self.ask_driver(launch, question).await? else {
            return Err(unexpected());
        };
        Ok(usage)
    }

    async fn models(&self, launch: Launch) -> Result<Vec<DiscoveredModel>, OpenError> {
        let question = |launch: pipe::Launch| ToWorker::AgentModels {
            brain: launch.brain,
            records: launch.records,
            cwd: launch.cwd,
            executable: launch.executable,
        };
        let ToDevice::Models(models) = self.ask_driver(launch, question).await? else {
            return Err(unexpected());
        };
        Ok(models)
    }

    async fn prepare(&self, input: PrepareInput) -> Result<PreparedOutput, OpenError> {
        // Only a launch passes the checks of `open`.
        input
            .provider
            .check_temperature()
            .map_err(|why| OpenError::Unsupported(format!("temperature: {why}")))?;
        let mut env = input.env.clone();
        let temporary = ["TMPDIR", "TEMP", "TMP"];
        env.retain(|name, _| !temporary.iter().any(|t| name.eq_ignore_ascii_case(t)));
        env.extend(temporary.map(|name| (name.into(), input.scratch.clone().into())));
        let cwd = input.cwd.clone();
        let frame = ToWorker::Prepare(Box::new(input));
        let mut worker = self.workers.start(env, cwd).await?;
        let answer = worker.ask(std::iter::once(frame), &self.descriptor).await;
        worker.tree.end().await?;
        let ToDevice::Prepared(prepared) = answer? else {
            return Err(unexpected());
        };
        Ok(prepared)
    }
}

/// A launch in the ways that it takes to a worker.
struct Parts {
    env: BTreeMap<OsString, OsString>,
    launch: pipe::Launch,
    provider_key: Option<byok_brain::ProviderKey>,
    search_keys: byok_brain::SearchKeys,
    tool_gate: Option<Arc<dyn ToolGate>>,
}

impl WorkerBrain {
    /// Asks a worker of its own something that needs no session, and no secret of the launch.
    async fn ask_driver(
        &self,
        launch: Launch,
        question: impl FnOnce(pipe::Launch) -> ToWorker,
    ) -> Result<ToDevice, OpenError> {
        let Parts { env, launch, .. } = self.parts(launch);
        let cwd = launch.cwd.clone().into();
        let mut worker = self.workers.start(env, cwd).await?;
        let frames = std::iter::once(question(launch));
        let answer = worker.ask(frames, &self.descriptor).await;
        worker.tree.end().await?;
        answer
    }

    fn parts(&self, launch: Launch) -> Parts {
        let Launch {
            cwd,
            scratch,
            state,
            mut env,
            executable,
            model,
            effort,
            instructions,
            provider,
            subscription,
            resume,
            provider_key,
            mcp_servers,
            tool_gate,
            file_scope,
            read_only,
            without_asking,
            images,
            skills,
            search,
            search_keys,
            prepared,
        } = launch;
        // What the agent and its driver leave there goes away with the session.
        let temporary = ["TMPDIR", "TEMP", "TMP"];
        env.retain(|name, _| !temporary.iter().any(|t| name.eq_ignore_ascii_case(t)));
        env.extend(temporary.map(|name| (name.into(), scratch.clone().into())));
        let has_search_keys = !search_keys.is_empty();
        let to_worker = pipe::Launch {
            brain: self.descriptor.id.clone(),
            records: self.workers.records.clone().into(),
            cwd: cwd.into(),
            scratch: scratch.into(),
            state: state.into(),
            executable: executable.map(Into::into),
            model,
            effort,
            instructions,
            provider,
            subscription,
            resume,
            mcp_servers,
            tool_gate: tool_gate.is_some(),
            file_scope,
            read_only,
            without_asking,
            images,
            skills,
            search,
            provider_key: provider_key.is_some(),
            search_keys: has_search_keys,
            prepared,
        };
        Parts {
            env,
            launch: to_worker,
            provider_key,
            search_keys,
            tool_gate,
        }
    }
}

struct WorkerControl {
    session: SessionRef,
    link: Arc<Link>,
    tree: Tree,
}

impl fmt::Debug for WorkerControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerControl")
            .field("session", &self.session)
            .field("ended", &lock(&self.link.state).ended)
            .finish_non_exhaustive()
    }
}

impl WorkerControl {
    fn start(worker: Worker, session: SessionRef, gate: Option<Arc<dyn ToolGate>>) -> Session {
        let Worker {
            tree,
            mut stdin,
            stdout,
        } = worker;
        let (out, mut frames) = mpsc::channel::<Zeroizing<Vec<u8>>>(FRAMES);
        // One place more than the worker knows of, for the end of a turn that the worker cannot send.
        let (sender, events) = mpsc::channel(EVENTS + 1);
        let Ok(last) = sender.clone().try_reserve_owned() else {
            unreachable!("the channel is new")
        };
        let writer = tokio::spawn(async move {
            use tokio::io::AsyncWriteExt;
            while let Some(frame) = frames.recv().await {
                // Whoever reads the other pipe learns that the worker is gone.
                if stdin.write_all(&frame).await.is_err() || stdin.flush().await.is_err() {
                    break;
                }
            }
        });
        let link = Arc::new(Link {
            out,
            state: Mutex::new(State {
                last: Some(last),
                room: VecDeque::new(),
                calls: BTreeMap::new(),
                next_call: 0,
                turn_open: false,
                closing: false,
                ended: None,
                writer: writer.abort_handle(),
            }),
        });
        tokio::spawn(link.clone().make_room(sender));
        tokio::spawn(link.clone().listen(stdout, gate));
        Session {
            control: Arc::new(Self {
                session,
                link,
                tree,
            }),
            events,
        }
    }
}

/// What the control and the tasks of a session share.
struct Link {
    out: mpsc::Sender<Zeroizing<Vec<u8>>>,
    state: Mutex<State>,
}

struct State {
    /// `None` after the end of the session.
    last: Option<OwnedPermit<Event>>,
    /// A place in the channel for every event that the worker may send.
    room: VecDeque<OwnedPermit<Event>>,
    calls: BTreeMap<u64, Waiting>,
    next_call: u64,
    /// A prompt was sent and not refused, and the end of its turn has not arrived. There is only one
    /// such turn, so `last` is enough to end it.
    turn_open: bool,
    closing: bool,
    ended: Option<String>,
    writer: AbortHandle,
}

struct Waiting {
    prompt: bool,
    answer: oneshot::Sender<Result<(), ControlError>>,
}

impl Link {
    async fn call(&self, call: Call) -> Result<(), ControlError> {
        let (answer, result) = oneshot::channel();
        // Nothing waits between here and the send, so a dropped call was sent or never counted.
        let place = self.out.reserve().await.map_err(|_| ControlError::Closed)?;
        let id = {
            let mut state = lock(&self.state);
            if state.last.is_none() || state.closing {
                return Err(ControlError::Closed);
            }
            let prompt = matches!(call, Call::Prompt(_));
            // The agent may be idle again while the end still waits for room in the worker.
            if prompt && std::mem::replace(&mut state.turn_open, true) {
                return Err(ControlError::Busy);
            }
            state.next_call += 1;
            let id = state.next_call;
            state.calls.insert(id, Waiting { prompt, answer });
            id
        };
        match pipe::encode(&ToWorker::Call { id, call }) {
            Ok(frame) => place.send(frame),
            Err(error) => self.finish(&error.to_string()),
        }
        result.await.unwrap_or(Err(ControlError::Closed))
    }

    /// Does nothing after the end of the session.
    async fn send(&self, frame: ToWorker) {
        match pipe::encode(&frame) {
            Ok(frame) => drop(self.out.send(frame).await),
            Err(error) => self.finish(&error.to_string()),
        }
    }

    /// Reserves a place for an event before it allows the worker to send one.
    async fn make_room(self: Arc<Self>, events: mpsc::Sender<Event>) {
        loop {
            let place = tokio::select! {
                place = events.clone().reserve_owned() => place,
                () = self.out.closed() => return,
            };
            let Ok(place) = place else { return };
            {
                let mut state = lock(&self.state);
                if state.last.is_none() {
                    return;
                }
                state.room.push_back(place);
            }
            self.send(ToWorker::Room).await;
        }
    }

    async fn listen(
        self: Arc<Self>,
        mut stdout: BufReader<ChildStdout>,
        gate: Option<Arc<dyn ToolGate>>,
    ) {
        // Dropped with this task, and the questions with it.
        let mut questions = JoinSet::new();
        let places = Arc::new(Semaphore::new(QUESTIONS));
        // Replaced at the end of a turn, which every open question of the turn sees.
        let mut turn = watch::Sender::new(());
        let reason = loop {
            let frame = match pipe::read(&mut stdout).await {
                Ok(Some(frame)) => frame,
                Ok(None) => break "the worker process ended".into(),
                Err(error) => break error.to_string(),
            };
            let taken = match frame {
                ToDevice::Event(event) => {
                    if matches!(event, Event::TurnEnded(_)) {
                        turn = watch::Sender::new(());
                    }
                    self.event(event)
                }
                ToDevice::Reply { id, result } => self.reply(id, result),
                ToDevice::Ask { id, call } => match gate.clone() {
                    Some(gate) => {
                        while questions.try_join_next().is_some() {}
                        let Ok(place) = places.clone().try_acquire_owned() else {
                            break PipeError::Unexpected("too many questions").to_string();
                        };
                        let link = self.clone();
                        let mut turn = turn.subscribe();
                        questions.spawn(async move {
                            // The driver may wait for a verdict even after the turn.
                            let verdict = tokio::select! {
                                verdict = gate.authorize(&call) => verdict,
                                _ = turn.changed() => Verdict::Deny {
                                    reason: "the turn has ended".into(),
                                },
                            };
                            // The worker may ask again as soon as it has the verdict.
                            drop(place);
                            link.send(ToWorker::Verdict { id, verdict }).await;
                        });
                        Ok(())
                    }
                    None => Err(PipeError::Unexpected("there is no tool gate")),
                },
                ToDevice::Failed(reason) => break reason,
                ToDevice::Brains(_)
                | ToDevice::Found(_)
                | ToDevice::Providers(_)
                | ToDevice::Models(_)
                | ToDevice::AccountStatus(_)
                | ToDevice::AccountUsage(_)
                | ToDevice::Prepared(_)
                | ToDevice::DetectedAgents(_)
                | ToDevice::BrainStatus(_)
                | ToDevice::Opened(_)
                | ToDevice::Refused(_) => Err(PipeError::Unexpected("the session is already open")),
            };
            if let Err(error) = taken {
                break error.to_string();
            }
        };
        self.finish(&reason);
    }

    fn event(&self, event: Event) -> Result<(), PipeError> {
        let mut state = lock(&self.state);
        if state.last.is_none() {
            return Ok(());
        }
        let place = state
            .room
            .pop_front()
            .ok_or(PipeError::Unexpected("there is no room for an event"))?;
        if matches!(event, Event::TurnEnded(_)) && !std::mem::take(&mut state.turn_open) {
            return Err(PipeError::Unexpected("no turn is open"));
        }
        place.send(event);
        Ok(())
    }

    fn reply(&self, id: u64, result: Result<(), ControlError>) -> Result<(), PipeError> {
        let mut state = lock(&self.state);
        if state.last.is_none() {
            return Ok(());
        }
        let call = state
            .calls
            .remove(&id)
            .ok_or(PipeError::Unexpected("nobody asked for this reply"))?;
        if call.prompt && result.is_err() && !std::mem::take(&mut state.turn_open) {
            return Err(PipeError::Unexpected("a refused prompt had a turn"));
        }
        // The caller may have gone away.
        let _ = call.answer.send(result);
        Ok(())
    }

    /// Ends the session on this side. The worker sees its stdin close.
    fn finish(&self, reason: &str) {
        let mut state = lock(&self.state);
        let Some(last) = state.last.take() else {
            return;
        };
        state.ended = Some(reason.into());
        state.writer.abort();
        state.room.clear();
        // Whoever closes a session interrupts its turn.
        if state.turn_open {
            last.send(Event::TurnEnded(if state.closing {
                TurnEnd::Interrupted
            } else {
                TurnEnd::Failed {
                    message: reason.into(),
                    evidence: Evidence::Structured,
                    class: FailureClass::BrainExited,
                }
            }));
        }
        // A prompt without a reply has its end already, or it may have started and got the one above.
        for call in std::mem::take(&mut state.calls).into_values() {
            let _ = call.answer.send(if call.prompt {
                Ok(())
            } else {
                Err(ControlError::Closed)
            });
        }
    }
}

#[async_trait]
impl Control for WorkerControl {
    fn session_ref(&self) -> SessionRef {
        self.session.clone()
    }

    async fn prompt(&self, input: UserInput) -> Result<(), ControlError> {
        self.link.call(Call::Prompt(input)).await
    }

    async fn steer(&self, input: UserInput) -> Result<(), ControlError> {
        self.link.call(Call::Steer(input)).await
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        self.link.call(Call::Interrupt).await
    }

    async fn close(&self) -> Result<(), StillRunning> {
        lock(&self.link.state).closing = true;
        // A worker that ends by itself can still send its last events. The proof comes from the tree.
        let _ = timeout(CLOSE_WITHIN, async {
            self.link.send(ToWorker::Close).await;
            self.link.out.closed().await;
        })
        .await;
        self.tree.end().await
    }
}
