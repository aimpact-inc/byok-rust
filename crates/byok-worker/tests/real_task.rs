//! One task through every part: a Host with its store behind a real socket, a paired device with its
//! identity, its journal and its mailbox, the worker program and an agent.
//!
//! A device that is killed is a process of its own. The Host lives on in the test.
//!
//! With the real programs, whose absolute paths are `BYOK_TEST_CODEX`, `BYOK_TEST_CLAUDE` and
//! `BYOK_TEST_PI`:
//!
//! ```text
//! cargo test --package byok-worker --test real_task -- --ignored --test-threads=1
//! ```

#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

#[path = "stage/real.rs"]
mod real;
mod stage;
#[path = "../../byok-host/tests/support/mod.rs"]
mod support;

use async_trait::async_trait;
use byok_device::admission::TaskAdmission;
use byok_device::connection::{HttpTransport, Introduction};
use byok_device::executions::{
    self, Declined, Executions, Outbox, Outgoing, Turn, Unsealable, Work,
};
use byok_device::home::DeviceRoot;
use byok_device::identity::{Identity, Secrets, Settings};
use byok_device::mailbox::Connection;
use byok_device::providers::{Capabilities, KeyChange, Providers};
use byok_device::runtimes::{Candidate, Runtimes};
use byok_device::sealed::{Custody, MemberError, Membership};
use byok_device::tasks::{CAPABILITIES, SEALED_CAPABILITY, TaskOutbox, Tasks};
use byok_device::workspaces::{Admission, AgentWorkspaces, Place};
use byok_host::runs::Work as Submission;
use byok_kernel::attempt::{self, Report, Settlement};
use byok_kernel::device::{Execution, Offer, Phase};
use byok_kernel::run::{self, Conclusion, Home, Retry};
use byok_kernel::{ApprovalId, AttemptId, InstallationId};
use byok_platform::key_store::KeyStoreError;
use byok_runtime::{Launch, ProviderKey, Runtime as _, ToolCall};
use byok_store::{Entry, Journal, Mailbox, SqliteJournal, SqliteMailbox, SqliteMemberStore};
use byok_wire::member::PairingVerification;
use byok_wire::proof::AgentRef;
use byok_wire::v9::common::ProviderProfileRef;
use byok_wire::v9::conn::Inventory;
use byok_wire::v9::http::DeviceName;
use byok_wire::v9::terminal::Complete;
use byok_wire::v9::{Envelope, List, MessageType, Payload};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use stage::{LONG, PROMPTS, STAGE, Stage, note, notes};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;
use support::client::{Client, has_stored, secret};
use support::server::Coordinator;
use support::{PRODUCT, offer_payload, run_id, tenant};
use tokio::time::{Instant, sleep, timeout};

const OWNER: &str = "a";
/// The address of the Host.
const HOST: &str = "REAL_TASK_HOST";
/// The device stops for its killer when it has stored the end of a task.
const STOPS: &str = "REAL_TASK_STOPS";

fn only_attempt(run: &str) -> AttemptId {
    support::attempt(&format!("{run}.1"))
}

/// The one agent of the test, as the device finds it.
#[derive(Clone, Serialize, Deserialize)]
struct Agent {
    runtime: String,
    worker: PathBuf,
    executable: Option<PathBuf>,
    env: BTreeMap<String, String>,
}

impl Agent {
    fn new(runtime: &str, worker: PathBuf, launch: Launch) -> Self {
        let text = |text: std::ffi::OsString| text.into_string().unwrap();
        let env = launch.env.into_iter();
        Self {
            runtime: runtime.into(),
            worker,
            executable: launch.executable,
            env: env.map(|(name, value)| (text(name), text(value))).collect(),
        }
    }
}

// --- The device ---------------------------------------------------------------------------------

/// Stands in for the key store of the system. A device finds what the one before it wrote.
struct Files(PathBuf);

impl Secrets for Files {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        match fs::read(self.0.join(name)) {
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            bytes => Ok(Some(bytes.unwrap())),
        }
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        fs::write(self.0.join(name), secret).unwrap();
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        match fs::remove_file(self.0.join(name)) {
            Err(error) if error.kind() != ErrorKind::NotFound => panic!("{error}"),
            _ => Ok(()),
        }
    }
}

fn secrets(stage: &Stage) -> Box<Files> {
    let directory = stage.path("secrets");
    fs::create_dir_all(&directory).unwrap();
    Box::new(Files(directory))
}

fn root(stage: &Stage) -> DeviceRoot {
    DeviceRoot::open(&stage.path("root")).unwrap()
}

fn identity(stage: &Stage, root: &DeviceRoot, host: &str) -> Identity {
    let settings = Settings {
        server_url: host.into(),
        product_id: PRODUCT.into(),
        device_name: DeviceName::new("device").unwrap(),
    };
    Identity::open(root, settings, secrets(stage)).unwrap()
}

/// Watches the admission of the device.
struct Admit {
    stage: PathBuf,
    admission: TaskAdmission,
    /// Checks that nobody uses the home.
    is_free: fn(&Stage),
}

#[async_trait]
impl Admission for Admit {
    async fn admit(&self, offer: &Offer, content: &str, place: &Place) -> Result<Work, Declined> {
        let stage = Stage(self.stage.clone());
        (self.is_free)(&stage);
        note(&stage, "admitted", offer.attempt.as_str());
        self.admission.admit(offer, content, place).await
    }
}

/// Stops for ever when a report is stored, so nothing of it leaves for the Host.
struct Stopping {
    stage: PathBuf,
    outbox: Arc<TaskOutbox>,
}

impl Outbox for Stopping {
    fn encode(
        &self,
        execution: &Execution,
        offer: &str,
        turn: Option<&Turn>,
        refusal: Option<&executions::Refusal>,
    ) -> Result<String, Unsealable> {
        self.outbox.encode(execution, offer, turn, refusal)
    }

    fn encode_closed(&self, execution: &Execution, offer: &str) -> String {
        self.outbox.encode_closed(execution, offer)
    }

    fn ask(
        &self,
        attempt: &AttemptId,
        offer: &str,
        approval: ApprovalId,
        call: ToolCall,
    ) -> Result<(), Unsealable> {
        self.outbox.ask(attempt, offer, approval, call)
    }

    fn send(&self, attempt: &AttemptId, outgoing: Outgoing) {
        if let Outgoing::Execution {
            report: Some(_), ..
        } = &outgoing
        {
            fs::write(self.stage.join("stopped"), "").unwrap();
            loop {
                std::thread::park();
            }
        }
        self.outbox.send(attempt, outgoing);
    }
}

/// Runs a device. With a Host it ends when every run has ended there, and nothing is left to do here.
async fn play(
    stage: &Stage,
    agent: Agent,
    host: &str,
    ends_with: Option<&Host>,
    is_free: fn(&Stage),
    stops: bool,
) {
    let root = root(stage);
    let introduction = Introduction {
        capabilities: List::new(CAPABILITIES.map(str::to_owned).to_vec()).unwrap(),
        client_version: None,
        harnesses: Inventory::new(vec![]).unwrap(),
        runtime_unavailable: None,
        configured_toolsets: None,
    };
    let identity = Arc::new(identity(stage, &root, host));
    let custody = custody(stage, &identity);
    let transport = Arc::new(HttpTransport::new(identity, introduction).unwrap());
    let mailbox = SqliteMailbox::open(&stage.path(&transport.mailbox_file())).unwrap();
    let journal = journal(stage);
    let (post, connection) = Connection::open(Arc::new(mailbox.clone())).await.unwrap();
    let members = Membership::joining();
    let outbox = TaskOutbox::new(post, transport.speaker()).with_keys(members.clone());
    let outbox = Arc::new(outbox);
    let providers = Arc::new(Providers::open(&root, secrets(stage)).unwrap());

    let homes = root.recover().await;
    let env = agent.env.iter();
    let env: BTreeMap<_, _> = env
        .map(|(name, value)| (name.into(), value.into()))
        .collect();
    let runtimes = homes.workers(agent.worker).runtimes(env.clone()).await;
    let candidates = runtimes.unwrap().into_iter().map(|runtime| Candidate {
        executable: (runtime.descriptor().id.as_str() == agent.runtime)
            .then(|| agent.executable.clone())
            .flatten(),
        runtime: Arc::new(runtime),
    });
    let runtimes = Runtimes::new(candidates.collect(), providers);
    let admission = Arc::new(Admit {
        stage: stage.0.clone(),
        admission: TaskAdmission::new(runtimes, env, false, outbox.clone()),
        is_free,
    });
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, admission));
    let sender: Arc<dyn Outbox> = if stops {
        Arc::new(Stopping {
            stage: stage.0.clone(),
            outbox: outbox.clone(),
        })
    } else {
        outbox.clone()
    };
    let executions = Executions::open(homes, Arc::new(journal.clone()), workspaces, sender).await;
    let device = Arc::new(Tasks::new(executions.unwrap(), outbox));
    let finished = async {
        loop {
            sleep(Duration::from_millis(50)).await;
            let Some(host) = ends_with else { continue };
            let executions = journal.executions().await.unwrap();
            let ended = |execution: &Execution| matches!(execution.phase(), Phase::Ended { .. });
            let waiting = mailbox.waiting(&BTreeSet::new(), 9, 9999).await.unwrap();
            if !host.has_open_run().await && executions.iter().all(ended) && waiting.is_empty() {
                return;
            }
        }
    };
    // A device that nobody approved works without it.
    let belonging = async {
        let why = members.run(custody, transport.clone()).await;
        assert!(matches!(why, MemberError::NotApproved), "{why}");
        std::future::pending::<()>().await;
    };
    let playing = async {
        tokio::select! {
            halt = connection.run(&*transport, device) => panic!("{halt:?}"),
            () = belonging => {}
            () = finished => {}
        }
    };
    if timeout(LONG, playing).await.is_err() {
        panic!("the device hangs: {:?}", journal.executions().await);
    }
}

fn custody(stage: &Stage, identity: &Identity) -> Custody {
    let store = SqliteMemberStore::open(&stage.path("members")).unwrap();
    Custody::of(
        identity,
        Arc::from(secrets(stage) as Box<dyn Secrets>),
        Arc::new(store),
    )
    .unwrap()
}

fn journal(stage: &Stage) -> SqliteJournal {
    SqliteJournal::open(&stage.path("journal")).unwrap()
}

/// Not a test. This is where the started device enters the executable.
#[tokio::test(flavor = "multi_thread")]
async fn device() {
    let Some(directory) = std::env::var_os(STAGE) else {
        return;
    };
    // A failed check in any task has to end the process.
    std::panic::set_hook(Box::new(|panic| {
        eprintln!("the device: {panic}");
        std::process::exit(101);
    }));
    let stage = Stage(directory.into());
    let agent = fs::read_to_string(stage.path("agent.json")).unwrap();
    let agent = serde_json::from_str(&agent).unwrap();
    let host = std::env::var(HOST).unwrap();
    let stops = std::env::var_os(STOPS).is_some();
    play(&stage, agent, &host, None, |_| {}, stops).await;
}

/// A device in a process of its own.
struct Started(Child);

impl Started {
    fn kill(mut self) {
        let has_ended = self.0.try_wait().unwrap().is_some();
        assert!(!has_ended, "the device has ended");
    }
}

impl Drop for Started {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

// --- The Host -----------------------------------------------------------------------------------

/// A Host, and the installation and the agent that get its tasks.
struct Host {
    coordinator: Coordinator,
    installation: InstallationId,
    agent: Agent,
    /// What every offer names.
    selection: Value,
    /// Seals every offer.
    client: Option<Client>,
}

impl Host {
    /// The device gets a profile of the model service at `provider`, when there is one.
    async fn start(
        stage: &Stage,
        agent: Agent,
        provider: Option<String>,
        pairing: Option<&PairingVerification>,
    ) -> Self {
        let coordinator = Coordinator::start().await;
        let root = root(stage);
        let identity = identity(stage, &root, &coordinator.server);
        let code = coordinator.host.code(OWNER).await;
        identity.pair(&code).await.unwrap();
        if let Some(pairing) = pairing {
            let custody = custody(stage, &identity);
            custody.begin(pairing).await.unwrap();
        }
        let installation = identity.installation().unwrap().device_id;
        let selection = provider.map_or_else(
            || json!({"mode": "device-default"}),
            |address| {
                let providers = Providers::open(&root, secrets(stage)).unwrap();
                let key = KeyChange::Set(ProviderKey::new(real::OWN_KEY.into()));
                let name = ProviderProfileRef::new("loopback").unwrap();
                let none = Capabilities::new(Vec::new()).unwrap();
                let provider = stage::model::provider(address);
                let profile = providers.put(&name, provider, &none, key).unwrap();
                let binding = profile.binding;
                json!({"mode": "byok-profile", "providerProfile": {
                    "profileRef": binding.profile_ref.as_str(),
                    "profileRevision": binding.profile_revision.as_str(),
                    "profileHash": binding.profile_hash.as_str(),
                    "requiredCapabilities": [],
                }})
            },
        );
        Self {
            installation: InstallationId::new(installation.as_str()).unwrap(),
            coordinator,
            agent,
            selection,
            client: None,
        }
    }

    /// From now on everything is sealed. The device is killed as soon as it knows.
    async fn seal(&mut self, stage: &Stage, pairing: &PairingVerification) {
        let device = self.start_device(stage, false);
        let mut client = Client::new(OWNER);
        let (host, id) = (&self.coordinator.host, self.installation.as_str());
        client.approve(host, id, pairing).await;
        let deadline = Instant::now() + LONG;
        let knows = || {
            let log = self.coordinator.log.lock().unwrap();
            log.iter()
                .any(|line| line.starts_with("hello ") && line.contains(SEALED_CAPABILITY))
        };
        while !knows() {
            assert!(Instant::now() < deadline, "the device is no member");
            sleep(Duration::from_millis(5)).await;
        }
        device.kill();
        self.client = Some(client);
    }

    async fn submit(&self, run: &str, prompt: &str) {
        let mut offer = offer_payload("agent-1");
        offer["instruction"] = prompt.into();
        offer["target"]["harnessId"] = self.agent.runtime.as_str().into();
        offer["target"]["selection"] = self.selection.clone();
        let offer = Payload::decode(MessageType::TaskOffer, &offer.to_string());
        let Payload::TaskOffer(offer) = offer.unwrap() else {
            unreachable!()
        };
        let offer = match &self.client {
            Some(client) => client.seal(
                only_attempt(run).as_str(),
                self.installation.as_str(),
                *offer,
            ),
            None => *offer,
        };
        let work = Submission {
            run: run_id(run),
            installation: self.installation.clone(),
            offer,
            home: Home::Writer,
            wait: 60 * 60_000,
            retry: Retry::default(),
        };
        let app = &self.coordinator.host.app;
        let now = app.environment.now();
        app.runs.submit(&tenant(OWNER), work, now).await.unwrap();
    }

    /// Runs the device in this process until its work is done.
    async fn play(&self, stage: &Stage, is_free: fn(&Stage)) {
        let (agent, server) = (self.agent.clone(), &self.coordinator.server);
        play(stage, agent, server, Some(self), is_free, false).await;
    }

    /// Starts the device in a process that can be killed.
    fn start_device(&self, stage: &Stage, stops: bool) -> Started {
        let agent = serde_json::to_string(&self.agent).unwrap();
        fs::write(stage.path("agent.json"), agent).unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["device", "--exact", "--nocapture"])
            .env(STAGE, &stage.0)
            .env(HOST, &self.coordinator.server)
            .stdin(Stdio::null())
            .stdout(Stdio::null());
        if stops {
            command.env(STOPS, "");
        }
        Started(command.spawn().unwrap())
    }

    async fn phase(&self, run: &str) -> run::Phase {
        self.coordinator.host.phase(OWNER, run).await
    }

    async fn attempt(&self, run: &str) -> attempt::Phase {
        let store = self.coordinator.host.app.runs.store();
        let attempt = store.load(&tenant(OWNER), &only_attempt(run)).await;
        attempt.unwrap().unwrap().value.phase().clone()
    }

    async fn has_open_run(&self) -> bool {
        let store = self.coordinator.host.app.runs.store();
        let open = store.open_run(&tenant(OWNER), &self.installation).await;
        open.unwrap().is_some()
    }

    /// The payloads of the results that it has kept.
    fn results(&self) -> Vec<String> {
        let kept = self.coordinator.host.contents.kept.lock().unwrap();
        kept.iter().map(|(_, payload)| payload.clone()).collect()
    }

    /// How many messages of this type came in.
    fn arrived(&self, kind: &str) -> usize {
        let line = format!("{kind} arrived");
        let log = self.coordinator.log.lock().unwrap();
        log.iter().filter(|entry| **entry == line).count()
    }

    /// The Host has what the agent said.
    async fn assert_completed(&self, run: &str, answer: &str) {
        let phase = self.phase(run).await;
        let run::Phase::Ended {
            conclusion: Conclusion::Completed { result },
        } = &phase
        else {
            let log = self.coordinator.log.lock().unwrap();
            panic!("{phase:?} {log:#?}")
        };
        let kept = self.coordinator.host.contents.kept.lock().unwrap().clone();
        let (_, payload) = kept.iter().find(|(digest, _)| digest == result).unwrap();
        let complete = Payload::decode(MessageType::TaskComplete, payload).unwrap();
        let Payload::TaskComplete(complete) = complete else {
            unreachable!()
        };
        match (*complete, &self.client) {
            (Complete::Plain(complete), None) => {
                assert_eq!(complete.summary, answer);
                assert!(!complete.session_ref.is_empty());
            }
            (Complete::Sealed(complete), Some(client)) => {
                let agent = complete.evidence.agent_ref.as_ref().unwrap();
                let agent = AgentRef {
                    agent_id: agent.agent_id.as_str().into(),
                    profile_revision: agent.profile_revision.as_str().into(),
                };
                let (task, device) = (only_attempt(run), self.installation.as_str());
                let opened = client.open(task.as_str(), device, agent, &complete.sealed);
                assert_eq!(opened["summary"], answer);
                assert!(!has_stored(&self.coordinator.host, answer));
            }
            (complete, _) => panic!("{complete:?}"),
        }
    }
}

// --- The checks ---------------------------------------------------------------------------------

const RUN: &str = "run-1";
const NEXT: &str = "run-2";

async fn completes(stage: &Stage, host: Host, prompt: &str, answer: &str) {
    host.submit(RUN, prompt).await;
    host.play(stage, |_| {}).await;
    host.assert_completed(RUN, answer).await;
}

/// The device is killed while its agent works. `is_free` runs before the next task gets the home.
async fn interrupts(
    stage: &Stage,
    host: Host,
    [endless, short]: [&str; 2],
    answer: &str,
    works: impl Fn() -> bool,
    is_free: fn(&Stage),
) {
    host.submit(RUN, endless).await;
    let device = host.start_device(stage, false);
    let deadline = Instant::now() + LONG;
    while !(works() && matches!(host.attempt(RUN).await, attempt::Phase::Running { .. })) {
        assert!(Instant::now() < deadline, "the agent does not work");
        sleep(Duration::from_millis(5)).await;
    }
    device.kill();

    host.submit(NEXT, short).await;
    host.play(stage, is_free).await;
    let settled = host.attempt(RUN).await;
    assert!(
        matches!(
            &settled,
            attempt::Phase::Settled {
                settlement: Settlement::Installation {
                    report: Report::Interrupted,
                    ..
                }
            }
        ),
        "{settled:?}"
    );
    let phase = host.phase(RUN).await;
    let failed = matches!(
        phase,
        run::Phase::Ended {
            conclusion: Conclusion::Failed { .. }
        }
    );
    assert!(failed, "{phase:?}");
    host.assert_completed(NEXT, answer).await;
    // Nothing ran twice.
    let attempts = [RUN, NEXT].map(|run| only_attempt(run).to_string());
    assert_eq!(notes(stage, "admitted"), attempts);
}

/// The device is killed when the end is in the journal, and nothing has left for the Host.
async fn delivers_a_stored_end(stage: &Stage, host: Host, prompt: &str, answer: &str) {
    host.submit(RUN, prompt).await;
    let device = host.start_device(stage, true);
    let stopped = stage.path("stopped");
    let deadline = Instant::now() + LONG;
    while !stopped.exists() {
        assert!(Instant::now() < deadline, "no end is stored");
        sleep(Duration::from_millis(5)).await;
    }
    device.kill();
    let stored = journal(stage).load(&only_attempt(RUN)).await;
    let Some(Entry {
        report: Some(report),
        ..
    }) = stored.unwrap()
    else {
        panic!("the journal has no report")
    };
    assert_eq!(host.arrived("task.complete"), 0);
    assert!(host.has_open_run().await);

    host.play(stage, |_| {}).await;
    assert_eq!(host.arrived("task.complete"), 1);
    let report = Envelope::decode(&report).unwrap();
    assert_eq!(host.results(), [report.payload()]);
    host.assert_completed(RUN, answer).await;
    assert_eq!(notes(stage, "admitted"), [only_attempt(RUN).to_string()]);
}

/// The agent is a process that never ends by itself.
mod scripted {
    use super::*;

    async fn scene() -> (tempfile::TempDir, Stage, Host) {
        let directory = tempfile::tempdir().unwrap();
        let stage = Stage(stage::real(directory.path()));
        let worker = env!("CARGO_BIN_EXE_byok-worker-scripted").into();
        let agent = Agent::new("scripted", worker, stage.launch());
        let host = Host::start(&stage, agent, None, None).await;
        (directory, stage, host)
    }

    async fn sealed_scene() -> (tempfile::TempDir, Stage, Host) {
        let directory = tempfile::tempdir().unwrap();
        let stage = Stage(stage::real(directory.path()));
        let worker = env!("CARGO_BIN_EXE_byok-worker-scripted").into();
        let agent = Agent::new("scripted", worker, stage.launch());
        let pairing = secret();
        let mut host = Host::start(&stage, agent, None, Some(&pairing)).await;
        host.seal(&stage, &pairing).await;
        (directory, stage, host)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_task_comes_back_to_the_host() {
        let (_directory, stage, host) = scene().await;
        completes(&stage, host, "hello", "hello").await;
        stage.assert_gone();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_device_that_is_killed_at_work_reports_it_and_frees_the_home() {
        let (_directory, stage, host) = scene().await;
        let prompts = [PROMPTS.endless, PROMPTS.short];
        let works = || stage.is_up("agent");
        let gone = Stage::assert_gone;
        interrupts(&stage, host, prompts, PROMPTS.short, works, gone).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stored_end_reaches_the_host_once_after_a_kill() {
        let (_directory, stage, host) = scene().await;
        delivers_a_stored_end(&stage, host, "hello", "hello").await;
    }

    /// Long enough to be in no other text.
    const SECRET: &str = "what only the members read";

    /// The client approved a device that was killed then. Every start has to verify the chain again,
    /// and the offer is there before it did.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_sealed_task_survives_a_kill_at_work_and_the_host_reads_nothing() {
        let (_directory, stage, host) = sealed_scene().await;
        let prompts = [PROMPTS.endless, SECRET];
        let works = || stage.is_up("agent");
        interrupts(&stage, host, prompts, SECRET, works, Stage::assert_gone).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_sealed_end_reaches_the_host_once_after_a_kill() {
        let (_directory, stage, host) = sealed_scene().await;
        delivers_a_stored_end(&stage, host, SECRET, SECRET).await;
    }
}

/// The same with a real program and the loopback model.
#[cfg(unix)]
macro_rules! real_agent {
    ($name:ident, $agent:ident, $why:literal) => {
        mod $name {
            use super::*;
            use crate::real::{Rig, processes, $agent};

            async fn scene() -> (Rig, Host) {
                let rig = Rig::new(&$agent);
                let agent = Agent::new($agent.id, rig.program(), rig.launch());
                let provider = $agent.needs_profile.then(|| rig.model.url(""));
                let host = Host::start(&rig.stage, agent, provider, None).await;
                (rig, host)
            }

            #[tokio::test(flavor = "multi_thread")]
            #[ignore = $why]
            async fn a_task_comes_back_to_the_host() {
                let (rig, host) = scene().await;
                completes(&rig.stage, host, "[[say hi]]", "hi").await;
                let keys = rig.model.asked().into_iter().map(|(key, _)| key);
                assert_eq!(keys.collect::<Vec<_>>(), [real::OWN_KEY]);
            }

            #[tokio::test(flavor = "multi_thread")]
            #[ignore = $why]
            async fn a_device_that_is_killed_at_work_reports_it_and_frees_the_home() {
                let (rig, host) = scene().await;
                let works = || {
                    if rig.model.asked().is_empty() {
                        return false;
                    }
                    for pid in [rig.worker(), rig.agent_process()] {
                        note(&rig.stage, "pids", &pid);
                    }
                    true
                };
                let gone = |stage: &Stage| {
                    for pid in notes(stage, "pids") {
                        assert_eq!(processes::args_and_env(&pid), "", "{pid} still runs");
                    }
                };
                let prompts = ["[[endless]]", "[[say hi]]"];
                interrupts(&rig.stage, host, prompts, "hi", works, gone).await;
                assert!(!notes(&rig.stage, "pids").is_empty());
                assert_eq!(rig.model.asked().len(), 2);
            }

            #[tokio::test(flavor = "multi_thread")]
            #[ignore = $why]
            async fn a_stored_end_reaches_the_host_once_after_a_kill() {
                let (rig, host) = scene().await;
                delivers_a_stored_end(&rig.stage, host, "[[say hi]]", "hi").await;
                assert_eq!(rig.model.asked().len(), 1);
            }
        }
    };
}

#[cfg(unix)]
real_agent!(
    codex,
    CODEX,
    "needs the path of a real Codex in BYOK_TEST_CODEX"
);
#[cfg(unix)]
real_agent!(
    claude,
    CLAUDE,
    "needs the path of a real Claude Code in BYOK_TEST_CLAUDE"
);
#[cfg(unix)]
real_agent!(
    pi,
    PI,
    "needs the path of a real pi-runtime in BYOK_TEST_PI"
);
