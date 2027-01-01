//! Tasks through every part, as they are installed: a Host with its store behind a real socket, the
//! program `byok` with its mailbox and its journal, the worker program beside it, and an agent. The
//! keys of the device are in files, see `with_files`.
//!
//! This file has no test harness, because it is also `byok` itself: a copy with that name. A word
//! chooses the checks that have it in their names.
//!
//! With each real agent whose absolute path is in `BYOK_TEST_CODEX`, `BYOK_TEST_CLAUDE` or
//! `BYOK_TEST_PI`:
//!
//! ```text
//! cargo test --package byok-worker --test real_task -- --ignored
//! ```

#![allow(clippy::unwrap_used)]

#[cfg(unix)]
#[path = "real_task/bots.rs"]
mod bots;
#[path = "stage/real.rs"]
mod real;
mod stage;
#[path = "../../byok-host/tests/support/mod.rs"]
mod support;
#[path = "../../byok-cli/tests/stage/with_files.rs"]
mod with_files;

use byok_device::tasks::SEALED_CAPABILITY;
use byok_host::runs::Work;
use byok_kernel::InstallationId;
use byok_kernel::run::{Home, Retry};
use byok_store::{Entry, Journal as _, SqliteJournal};
use byok_wire::proof::AgentRef;
use byok_wire::v10::common::NonEmpty;
use byok_wire::v10::offer::Offer;
use byok_wire::v10::terminal::{Complete, PlainComplete};
use byok_wire::v10::{Envelope, MessageType, Payload};
use real::{OWN_KEY, Rig};
use serde_json::{Value, json};
use stage::{HOLD, LONG, PROMPTS, Stage, notes};
use std::collections::BTreeMap;
use std::env::consts::EXE_SUFFIX;
use std::ffi::OsString;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Child, Command, ExitCode, Stdio};
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;
use support::client::{Client, has_stored, secret};
use support::server::Coordinator;
use support::{PRODUCT, attempt, offer_payload, run_id, tenant};
use tempfile::TempDir;
use tokio::time::{Instant, sleep};

const OWNER: &str = "a";
/// What only the client and the device read. It is in no other text.
const WORDS: &str = "what only the members read";
/// What `byok run` says when nothing is left of the last start.
const RUNS: &str = "byok: running with";

type Check = Pin<Box<dyn Future<Output = ()>>>;
type Checks = Vec<(String, Box<dyn FnOnce() -> Check>)>;

fn main() -> ExitCode {
    let own = std::env::current_exe().unwrap();
    if own.file_stem().unwrap() == "byok" {
        return with_files::main();
    }
    let arguments: Vec<_> = std::env::args().skip(1).collect();
    let is_real = arguments.iter().any(|argument| argument == "--ignored");
    let mut checks = if is_real { real_agents() } else { scripted() };
    let words = arguments.iter().filter(|word| !word.starts_with("--"));
    let words: Vec<_> = words.collect();
    checks.retain(|(name, _)| words.is_empty() || words.iter().any(|word| name.contains(*word)));
    // `cargo test <word>` runs this file for the words of others too.
    assert!(
        !is_real || !checks.is_empty(),
        "no agent is named, or no check has the word"
    );
    for (name, check) in checks {
        println!("{name}");
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(check());
    }
    println!("ok");
    ExitCode::SUCCESS
}

fn with_an_agent(name: &str, agent: impl Fn() -> Agent + Copy + 'static) -> Checks {
    vec![
        (
            format!("{name}::a_task_comes_back"),
            Box::new(move || Box::pin(a_task_comes_back(agent()))),
        ),
        (
            format!("{name}::a_kill_at_work_is_reported"),
            Box::new(move || Box::pin(a_kill_at_work_is_reported(agent()))),
        ),
        (
            format!("{name}::a_stored_end_arrives_once_after_a_kill"),
            Box::new(move || Box::pin(a_stored_end_arrives_once_after_a_kill(agent()))),
        ),
    ]
}

fn scripted() -> Checks {
    let mut checks = with_an_agent("scripted", Agent::scripted);
    checks.push((
        "a_sealed_task_tells_the_host_nothing".into(),
        Box::new(|| Box::pin(a_sealed_task_tells_the_host_nothing())),
    ));
    // Nothing on Windows asks one process to stop, and there no agent outlives its worker.
    if cfg!(unix) {
        checks.push((
            "a_device_stops_and_goes_on".into(),
            Box::new(|| Box::pin(a_device_stops_and_goes_on())),
        ));
        checks.push((
            "a_stop_before_the_last_agents_ended_says_so".into(),
            Box::new(|| Box::pin(a_stop_before_the_last_agents_ended_says_so())),
        ));
        checks.push((
            "a_device_that_lost_an_agent_stops".into(),
            Box::new(|| Box::pin(a_device_that_lost_an_agent_stops())),
        ));
        #[cfg(unix)]
        checks.push((
            "a_bot_works_and_stops".into(),
            Box::new(|| Box::pin(bots::a_bot_works_and_stops(Agent::pi()))),
        ));
    }
    checks
}

#[cfg(unix)]
fn real_agents() -> Checks {
    let agents = [&real::CODEX, &real::CLAUDE, &real::PI].into_iter();
    let agents = agents.filter(|agent| std::env::var_os(agent.variable).is_some());
    let checks = agents.map(|agent| {
        let mut checks = with_an_agent(agent.id, || Agent::Real(Rig::new(agent)));
        checks.push((
            format!("{}::a_result_document_comes_back", agent.id),
            Box::new(|| Box::pin(a_result_document_comes_back(Rig::new(agent)))),
        ));
        checks.push((
            format!("{}::the_instructions_of_the_host_stay", agent.id),
            Box::new(|| Box::pin(the_instructions_of_the_host_stay(Rig::new(agent)))),
        ));
        checks.push((
            format!("{}::a_session_begins_with_what_another_one_saved", agent.id),
            Box::new(|| {
                Box::pin(a_session_begins_with_what_another_one_saved(Rig::new(
                    agent,
                )))
            }),
        ));
        checks.push((
            format!("{}::the_user_can_let_it_work_without_asking", agent.id),
            Box::new(|| Box::pin(the_user_can_let_it_work_without_asking(Rig::new(agent)))),
        ));
        checks.push((
            format!("{}::a_bot_works_and_stops", agent.id),
            Box::new(|| Box::pin(bots::a_bot_works_and_stops(Agent::Real(Rig::new(agent))))),
        ));
        checks
    });
    let mut checks: Checks = checks.flatten().collect();
    if std::env::var_os("BYOK_TEST_PI").is_some() {
        checks.push((
            "pi::confirmed_once_after_restart".into(),
            Box::new(|| Box::pin(bots::confirmed_once_after_restart())),
        ));
    }
    checks
}

#[cfg(windows)]
fn real_agents() -> Checks {
    unimplemented!("these look for processes with programs of Unix")
}

// --- The device ---------------------------------------------------------------------------------

/// A directory with both programs, and the state of the device.
struct Device {
    place: PathBuf,
    root: PathBuf,
    /// `byok` finds the root without `--root`.
    is_default: bool,
}

/// A command of `byok`. It is killed when a check fails.
struct Started(Child);

impl Drop for Started {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Device {
    fn new(place: &Path, worker: &str, is_default: bool) -> Self {
        let place = place.to_owned();
        fs::create_dir_all(place.join("keys")).unwrap();
        let own = std::env::current_exe().unwrap();
        for (from, name) in [(own.as_path(), "byok"), (Path::new(worker), "byok-worker")] {
            let to = place.join(format!("{name}{EXE_SUFFIX}"));
            // Another volume takes no link.
            if fs::hard_link(from, &to).is_err() {
                fs::copy(from, &to).unwrap();
            }
        }
        Self {
            root: place.join(if is_default { ".byok-device" } else { "root" }),
            place,
            is_default,
        }
    }

    fn command(&self, env: &BTreeMap<OsString, OsString>, arguments: &[&str]) -> Command {
        let mut command = Command::new(self.place.join(format!("byok{EXE_SUFFIX}")));
        let log = File::options()
            .create(true)
            .append(true)
            .open(self.place.join("log"));
        let log = log.unwrap();
        command.env_clear();
        // Windows opens no socket without the first, and keeps the name of the machine in the second.
        for name in ["SystemRoot", "COMPUTERNAME"] {
            command.envs(std::env::var_os(name).map(|value| (name, value)));
        }
        command
            .env("HOME", &self.place)
            .env("USERPROFILE", &self.place)
            .envs(env)
            .env("BYOK_TEST_KEYS", self.place.join("keys"))
            .args(arguments)
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        if !self.is_default || arguments.contains(&"--as-service") {
            command.arg("--root").arg(&self.root);
        }
        command
    }

    fn start(&self, env: &BTreeMap<OsString, OsString>, arguments: &[&str]) -> Started {
        Started(self.command(env, arguments).spawn().unwrap())
    }

    fn log(&self) -> String {
        fs::read_to_string(self.place.join("log")).unwrap()
    }

    async fn pair(&self, coordinator: &Coordinator) -> InstallationId {
        let code = coordinator.host.code(OWNER).await;
        let pair = ["pair", &coordinator.server, "--product", PRODUCT];
        self.tell(&pair, &code).await;
        InstallationId::new(self.said("Paired as device ")).unwrap()
    }

    /// Runs a command that asks for a secret.
    async fn tell(&self, arguments: &[&str], secret: &str) {
        let input = self.place.join("input");
        fs::write(&input, secret).unwrap();
        let mut command = self.command(&BTreeMap::new(), arguments);
        command.stdin(File::open(input).unwrap());
        let process = Started(command.spawn().unwrap());
        assert_eq!(self.exit(process).await, 0, "{}", self.log());
        assert!(!self.log().contains(secret), "{}", self.log());
    }

    /// The word after `label`.
    fn said(&self, label: &str) -> String {
        let log = self.log();
        let rest = log.split(label).nth(1).unwrap();
        rest.split_whitespace().next().unwrap().to_owned()
    }

    async fn until(&self, what: &str, mut condition: impl AsyncFnMut() -> bool) {
        let deadline = Instant::now() + LONG;
        while !condition().await {
            assert!(
                Instant::now() < deadline,
                "timed out before {what}: {}",
                self.log()
            );
            sleep(Duration::from_millis(10)).await;
        }
    }

    async fn exit(&self, mut process: Started) -> i32 {
        let mut status = None;
        self.until("the end of the program", async || {
            status = process.0.try_wait().unwrap();
            status.is_some()
        })
        .await;
        status.unwrap().code().unwrap_or(-1)
    }

    fn ask_to_stop(&self, process: &Started) {
        let id = process.0.id().to_string();
        let asked = Command::new("kill").args(["-TERM", &id]).status();
        assert!(asked.unwrap().success());
    }

    async fn stop(&self, process: Started) {
        if cfg!(windows) {
            return self.kill(process);
        }
        self.ask_to_stop(&process);
        assert_eq!(self.exit(process).await, 0, "{}", self.log());
    }

    fn kill(&self, mut process: Started) {
        let has_ended = process.0.try_wait().unwrap().is_some();
        assert!(!has_ended, "the device has ended: {}", self.log());
    }

    fn files(&self, start: &str) -> Vec<PathBuf> {
        let entries = fs::read_dir(&self.root).unwrap();
        let paths = entries.map(|entry| entry.unwrap().path());
        let is_it = |path: &PathBuf| {
            let name = path.file_name().unwrap().to_str().unwrap();
            name.starts_with(start)
        };
        paths.filter(is_it).collect()
    }

    fn database(&self, start: &str) -> PathBuf {
        let mut files = self.files(start).into_iter();
        let is_database = |path: &PathBuf| path.extension() == Some("sqlite".as_ref());
        files.find(is_database).unwrap()
    }
}

// --- The agent ----------------------------------------------------------------------------------

enum Agent {
    /// A process that never ends by itself.
    Scripted { stage: Stage, _directory: TempDir },
    /// The driver of pi with a program that plays pi.
    #[cfg_attr(windows, allow(dead_code))]
    Pi { stage: Stage, _directory: TempDir },
    /// With a model on the loopback interface.
    #[cfg_attr(windows, allow(dead_code))]
    Real(Rig),
}

impl Agent {
    fn scripted() -> Self {
        let (stage, _directory) = Self::place();
        Self::Scripted { stage, _directory }
    }

    #[cfg_attr(windows, allow(dead_code))]
    fn pi() -> Self {
        let (stage, _directory) = Self::place();
        Self::Pi { stage, _directory }
    }

    fn place() -> (Stage, TempDir) {
        let directory = tempfile::tempdir().unwrap();
        let stage = Stage(stage::real(directory.path()));
        fs::create_dir(stage.path("tmp")).unwrap();
        (stage, directory)
    }

    fn stage(&self) -> &Stage {
        match self {
            Self::Scripted { stage, .. } | Self::Pi { stage, .. } => stage,
            Self::Real(rig) => &rig.stage,
        }
    }

    /// What it answers at once, and what it never ends.
    fn prompts(&self) -> [&'static str; 2] {
        match self {
            Self::Scripted { .. } => [PROMPTS.short, PROMPTS.endless],
            Self::Pi { .. } | Self::Real(_) => ["[[say hi]]", "[[endless]]"],
        }
    }

    fn answer(&self) -> &'static str {
        match self {
            Self::Scripted { .. } => PROMPTS.short,
            Self::Pi { .. } | Self::Real(_) => "hi",
        }
    }

    /// How many tasks reached it.
    fn tasks(&self) -> usize {
        match self {
            Self::Scripted { stage, .. } => notes(stage, "started").len(),
            Self::Pi { stage, .. } => notes(stage, stage::INSTRUCTIONS).len(),
            Self::Real(rig) => {
                let asked = rig.model.asked();
                assert!(asked.iter().all(|(key, _)| key == OWN_KEY));
                asked.len()
            }
        }
    }

    fn is_at_work(&self) -> bool {
        match self {
            Self::Scripted { stage, .. } => stage.is_up("agent"),
            Self::Pi { .. } => self.tasks() > 0,
            Self::Real(rig) => {
                let is_at_work = !rig.model.asked().is_empty();
                #[cfg(unix)]
                if is_at_work {
                    for pid in [rig.worker(), rig.agent_process()] {
                        stage::note(&rig.stage, "pids", &pid);
                    }
                }
                is_at_work
            }
        }
    }

    /// Nothing is left of the one that was at work.
    fn assert_gone(&self) {
        match self {
            Self::Scripted { stage, .. } => stage.assert_gone(),
            Self::Pi { .. } => unreachable!("nobody asks"),
            Self::Real(rig) => {
                let pids = notes(&rig.stage, "pids");
                assert!(!pids.is_empty());
                #[cfg(unix)]
                for pid in pids {
                    let left = real::processes::args_and_env(&pid);
                    assert_eq!(left, "", "{pid} still runs");
                }
            }
        }
    }
}

/// A device with one agent, and a Host that gives it tasks.
struct Scene {
    device: Device,
    env: BTreeMap<OsString, OsString>,
    target: Value,
    coordinator: Coordinator,
    installation: InstallationId,
    agent: Agent,
}

impl Scene {
    async fn new(agent: Agent) -> Self {
        Self::with(agent, Coordinator::start().await).await
    }

    async fn with(agent: Agent, coordinator: Coordinator) -> Self {
        let (program, id, env, executable) = match &agent {
            Agent::Scripted { stage, .. } => {
                let program = env!("CARGO_BIN_EXE_byok-worker-scripted");
                (program, "scripted", stage.env(), None)
            }
            Agent::Pi { stage, .. } => {
                let program = env!("CARGO_BIN_EXE_byok-worker-scripted");
                let mut env = stage.env();
                env.insert(stage::FAKE_PI.into(), "1".into());
                (program, "pi", env, Some(program.into()))
            }
            Agent::Real(rig) => {
                let (launch, id) = (rig.launch(), rig.agent.id);
                (real::PROGRAM, id, launch.env, launch.executable)
            }
        };
        // The others have a home of their own, so `byok run` would look for the root there.
        let is_default = matches!(agent, Agent::Scripted { .. });
        let device = Device::new(&agent.stage().0, program, is_default);
        let mut config = format!("environment = [\"NAMED\"]\n[[agents]]\nid = {id:?}\n");
        if let Some(program) = executable {
            config.push_str(&format!("program = {program:?}\n"));
        }
        fs::write(device.place.join("config.toml"), config).unwrap();
        let service = match &agent {
            Agent::Real(rig) => rig.agent.needs_profile.then(|| rig.model.url("")),
            // Nobody asks it.
            Agent::Pi { .. } => Some("http://127.0.0.1:1".into()),
            Agent::Scripted { .. } => None,
        };
        let selection = match service {
            Some(url) => {
                let service = ["provider", "set", "loopback", "--url", &url];
                let speaks = ["--protocol", "anthropic-messages", "--model", "test-model"];
                let limits = ["--context-tokens", "100000", "--output-tokens", "1000"];
                let set = [&service[..], &speaks, &limits].concat();
                device.tell(&set, OWN_KEY).await;
                json!({"mode": "byok-profile", "providerProfile": {
                    "profileRef": "loopback",
                    "profileRevision": device.said("Revision: "),
                    "profileHash": device.said("Hash: "),
                    "requiredCapabilities": [],
                }})
            }
            None => json!({"mode": "device-default"}),
        };
        Self {
            installation: device.pair(&coordinator).await,
            target: json!({"lane": "harness", "harnessId": id, "selection": selection}),
            device,
            env,
            coordinator,
            agent,
        }
    }

    fn start(&self) -> Started {
        self.start_with(&[])
    }

    fn start_as_service(&self) -> Started {
        self.start_with(&["--as-service"])
    }

    fn start_with(&self, more: &[&str]) -> Started {
        self.start_command("run", more)
    }

    fn start_command(&self, command: &str, more: &[&str]) -> Started {
        let config = self.device.place.join("config.toml");
        let command = [command, "--config", config.to_str().unwrap()];
        self.device.start(&self.env, &[&command, more].concat())
    }

    /// The exit code of `byok doctor` says if the device needs a person.
    async fn assert_doctor_says(&self, needs: bool, words: &[&str]) {
        let before = self.device.log().len();
        let doctor = self.start_command("doctor", &[]);
        let exit = self.device.exit(doctor).await;
        let said = self.device.log().split_off(before);
        assert_eq!(exit, i32::from(needs), "{said}");
        for words in words {
            assert!(said.contains(words), "{words}: {said}");
        }
    }

    async fn submit(&self, run: &str, prompt: &str) {
        self.submit_with(run, prompt, json!({})).await;
    }

    async fn submit_with(&self, run: &str, prompt: &str, changes: Value) {
        self.give(run, self.offer(prompt, changes), Retry::default())
            .await;
    }

    fn offer(&self, prompt: &str, changes: Value) -> Offer {
        let mut offer = offer_payload("agent-1");
        if let Agent::Scripted { .. } = self.agent {
            // It takes no tools, so it runs without memory and gets its prompts as they are.
            offer["agentMemory"] = json!("read-write-if-admitted");
        }
        for (name, value) in changes.as_object().unwrap() {
            offer[name] = value.clone();
        }
        offer["target"] = self.target.clone();
        offer["instruction"] = prompt.into();
        let offer = Payload::decode(MessageType::TaskOffer, &offer.to_string());
        let Payload::TaskOffer(offer) = offer.unwrap() else {
            unreachable!()
        };
        *offer
    }

    async fn give(&self, run: &str, offer: Offer, retry: Retry) {
        let work = Work {
            run: run_id(run),
            installation: self.installation.clone(),
            offer,
            home: Home::Writer,
            wait: 60 * 60_000,
            retry,
        };
        let app = &self.coordinator.host.app;
        let now = app.environment.now();
        app.runs.submit(&tenant(OWNER), work, now).await.unwrap();
    }

    async fn outcome(&self, run: &str) -> String {
        let (attempt, mut outcome) = (format!("{run}.1"), None);
        let host = &self.coordinator.host;
        let has_ended = async || {
            outcome = host.outcome(OWNER, &attempt).await;
            outcome.is_some()
        };
        self.device.until(run, has_ended).await;
        outcome.unwrap()
    }

    async fn assert_completed(&self, run: &str) {
        let outcome = self.outcome(run).await;
        let log = self.device.log();
        assert!(outcome.starts_with("Completed"), "{outcome}: {log}");
    }

    /// The payloads of the results that the Host has kept, in their order.
    fn results(&self) -> Vec<String> {
        let kept = self.coordinator.host.contents.kept.lock().unwrap();
        kept.iter().map(|(_, payload)| payload.clone()).collect()
    }

    fn answers(&self) -> Vec<String> {
        let completes = self.completes().into_iter();
        completes.map(|complete| complete.summary).collect()
    }

    fn completes(&self) -> Vec<PlainComplete> {
        let answer = |payload: String| {
            let complete = Payload::decode(MessageType::TaskComplete, &payload).unwrap();
            let Payload::TaskComplete(complete) = complete else {
                unreachable!()
            };
            let Complete::Plain(complete) = *complete else {
                panic!("nothing is sealed")
            };
            assert!(!complete.session_ref.is_empty());
            complete
        };
        self.results().into_iter().map(answer).collect()
    }

    /// The key of the model service is only where the key store is, and not even there when the agent
    /// has a login of its own.
    #[cfg(unix)]
    fn assert_device_wrote_no_key(&self) {
        let device = &self.device;
        let holds = |place: &Path| Stage(place.to_owned()).files_with(OWN_KEY);
        assert_eq!(holds(&device.root), Vec::<String>::new());
        assert!(!device.log().contains(OWN_KEY), "{}", device.log());
        let is_given = self.target["selection"]["mode"] == "byok-profile";
        let stored = holds(&device.place.join("keys"));
        assert_eq!(stored.len(), usize::from(is_given), "{stored:?}");
    }

    /// How many messages of this type came in.
    fn arrived(&self, kind: &str) -> usize {
        let line = format!("{kind} arrived");
        let log = self.coordinator.log.lock().unwrap();
        log.iter().filter(|entry| **entry == line).count()
    }
}

/// The instructions of an agent, as they come from the Host.
#[cfg(unix)]
mod projection {
    use super::*;
    use async_trait::async_trait;
    use byok_device::profiles::{Profiles, ProjectionError, Receipts};
    use byok_store::SqliteProfileStore;
    use byok_wire::v10::http::{HomeProjectionCompletion, HomeProjectionOutcome};
    use std::sync::Arc;

    pub const PERSONA: &str = "You keep the lighthouse at the end of the pier.";
    /// Of the canonical content.
    const HASH: &str = "sha256:9d293c2504301b50db783550827f363893c45c02d16d2cbe29accad979492edc";

    /// The Host has every answer.
    struct Heard;

    #[async_trait]
    impl Receipts for Heard {
        async fn complete(
            &self,
            completion: &HomeProjectionCompletion,
        ) -> Result<(), ProjectionError> {
            assert_eq!(completion.outcome, HomeProjectionOutcome::Applied);
            Ok(())
        }
    }

    /// Takes it as a device does, while none runs.
    pub async fn take(file: &Path) {
        let push = json!({
            "requestId": "00000000-0000-4000-8000-000000000001",
            "agentRef": {"agentId": "agent-1", "profileRevision": "1"},
            "projectionHash": HASH,
            "projection": {"persona": PERSONA, "schemaVersion": "bot-profile.v1"},
        });
        let push = Payload::decode(MessageType::AgentHomeProjection, &push.to_string());
        let Payload::AgentHomeProjection(push) = push.unwrap() else {
            unreachable!()
        };
        let store = SqliteProfileStore::open(file).unwrap();
        let profiles = Profiles::new(Arc::new(store), Arc::new(Heard));
        profiles.take(*push).await.unwrap();
    }
}

// --- The checks ---------------------------------------------------------------------------------

async fn a_task_comes_back(agent: Agent) {
    let scene = Scene::new(agent).await;
    let [short, _] = scene.agent.prompts();
    scene.submit("run-1", short).await;
    let running = scene.start();
    scene.assert_completed("run-1").await;
    scene.device.stop(running).await;
    assert_eq!(scene.answers(), [scene.agent.answer()]);
    assert_eq!(scene.agent.tasks(), 1);
    let hello = scene.coordinator.hello.lock().unwrap().clone().unwrap();
    let id = scene.target["harnessId"].to_string();
    assert!(hello.contains(&format!("\"id\":{id}")), "{hello}");
    if let Agent::Scripted { stage, .. } = &scene.agent {
        // The spelling that every program takes, whatever the system calls the home directory.
        let env = fs::read_to_string(stage.path("agent.env")).unwrap();
        let temporary = format!("\"TEMP\"={:?}", scene.device.root.join("tmp"));
        assert!(env.contains(temporary.trim_end_matches('"')), "{env}");
    }
}

#[cfg(unix)]
async fn a_result_document_comes_back(rig: Rig) {
    let scene = Scene::new(Agent::Real(rig)).await;
    let projection = json!({
        "mode": "result-document", "contract": "c", "schema": { "type": "object" },
    });
    // The second one goes on with the session, after the device has started again.
    let mut session = json!({ "mode": "fresh" });
    for run in ["run-1", "run-2"] {
        let changes = json!({ "terminalProjection": projection, "session": session });
        scene.submit_with(run, "[[ask]]", changes).await;
        let running = scene.start();
        scene.assert_completed(run).await;
        scene.device.stop(running).await;
        let complete = scene.completes().pop().unwrap();
        assert_eq!(complete.document.unwrap().json().to_text(), "{}");
        session = json!({ "mode": "resume", "sessionRef": complete.session_ref });
    }
    let Agent::Real(rig) = &scene.agent else {
        unreachable!()
    };
    let log = format!("{:?}", rig.model.asked());
    assert!(log.contains("the outcome is accepted"), "{log}");
}

/// In the first turn, after a resume, and in the resume after a kill of the device.
#[cfg(unix)]
async fn the_instructions_of_the_host_stay(rig: Rig) {
    let scene = Scene::new(Agent::Real(rig)).await;
    let device = &scene.device;
    let asked = || {
        let Agent::Real(rig) = &scene.agent else {
            unreachable!()
        };
        rig.model.asked()
    };
    // The first start makes the file for them.
    let running = scene.start();
    let is_ready = async || device.log().contains(RUNS);
    device.until("the device runs", is_ready).await;
    device.stop(running).await;
    projection::take(&device.database("profiles-")).await;

    scene.submit("run-1", "[[say one]]").await;
    let running = scene.start();
    scene.assert_completed("run-1").await;
    device.stop(running).await;
    let session = scene.completes().pop().unwrap().session_ref;
    let resumed = || json!({ "session": { "mode": "resume", "sessionRef": session } });

    scene.submit_with("run-2", "[[endless]]", resumed()).await;
    let running = scene.start();
    let is_at_work = async || asked().len() == 2;
    device.until("the agent is at work", is_at_work).await;
    device.kill(running);

    let running = scene.start();
    let killed = scene.outcome("run-2").await;
    assert!(killed.contains("\"interrupted\""), "{killed}");
    scene.submit_with("run-3", "[[say three]]", resumed()).await;
    scene.assert_completed("run-3").await;
    device.stop(running).await;
    let asked = asked();
    assert_eq!(asked.len(), 3);
    for (_, body) in asked {
        let body = body.to_string();
        // The later ones are the same session.
        assert!(body.contains("say one"), "{body}");
        assert!(body.contains(projection::PERSONA), "{body}");
    }
}

/// And can take it back, also for a session that began with it.
#[cfg(unix)]
async fn the_user_can_let_it_work_without_asking(rig: Rig) {
    let scene = Scene::new(Agent::Real(rig)).await;
    let Agent::Real(rig) = &scene.agent else {
        unreachable!()
    };
    (rig.agent.forbid_one_command)(rig);
    let file = scene.device.place.join("config.toml");
    let config = fs::read_to_string(&file).unwrap();
    let task = async |run: &str, session: Value| {
        let made = rig.stage.path(run);
        let prompt = format!("[[run touch {}]]", made.display());
        scene
            .submit_with(run, &prompt, json!({ "session": session }))
            .await;
        let running = scene.start();
        let outcome = scene.outcome(run).await;
        scene.device.stop(running).await;
        (made.exists(), outcome)
    };
    let fresh = || json!({ "mode": "fresh" });
    fs::write(&file, format!("run-without-asking = true\n{config}")).unwrap();
    let (is_made, outcome) = task("run-1", fresh()).await;
    assert!(is_made && outcome.starts_with("Completed"), "{outcome}");
    let session = scene.completes().pop().unwrap().session_ref;

    fs::write(&file, config).unwrap();
    let resume = json!({ "mode": "resume", "sessionRef": session });
    let (is_made, outcome) = task("run-2", resume).await;
    assert!(
        !is_made && outcome.contains("did not begin on this device"),
        "{outcome}"
    );
    let (is_made, outcome) = task("run-3", fresh()).await;
    assert!(!is_made && outcome.starts_with("Completed"), "{outcome}");
}

#[cfg(unix)]
async fn a_session_begins_with_what_another_one_saved(rig: Rig) {
    const FACT: &str = "the pier is closed";
    let scene = Scene::new(Agent::Real(rig)).await;
    let running = scene.start();
    let ask = async |run: &str, prompt: &str, changes: Value| {
        scene.submit_with(run, prompt, changes).await;
        scene.assert_completed(run).await;
        let Agent::Real(rig) = &scene.agent else {
            unreachable!()
        };
        rig.model.asked().pop().unwrap().1
    };
    let save = json!({ "path": "MEMORY.md", "content": FACT });
    ask("run-1", &format!("[[save {save}]]"), json!({})).await;
    let first = ask("run-2", "[[say one]]", json!({})).await;
    let session = scene.completes().pop().unwrap().session_ref;
    let resume = json!({ "session": { "mode": "resume", "sessionRef": session } });
    let second = ask("run-3", "[[say two]]", resume).await;
    for body in [&first, &second] {
        assert_eq!(body.to_string().matches(FACT).count(), 1, "{body}");
        for fixed in ["system", "instructions", "tools"] {
            assert!(!body[fixed].to_string().contains(FACT), "{body}");
        }
    }
    for fixed in ["instructions", "tools"] {
        assert_eq!(first[fixed], second[fixed]);
    }
    let reads = json!({ "agentMemory": "read" });
    let body = ask("run-4", "[[say three]]", reads).await.to_string();
    assert!(body.contains(FACT) && !body.contains("memory_save"));
    scene.device.stop(running).await;
}

async fn a_kill_at_work_is_reported(agent: Agent) {
    let scene = Scene::new(agent).await;
    let [short, endless] = scene.agent.prompts();
    scene.submit("run-1", endless).await;
    let running = scene.start();
    let device = &scene.device;
    let is_at_work = async || scene.arrived("task.started") > 0 && scene.agent.is_at_work();
    device.until("the agent is at work", is_at_work).await;
    device.kill(running);

    let running = scene.start();
    let is_ready = async || device.log().matches(RUNS).count() == 2;
    device.until("the device goes on", is_ready).await;
    scene.agent.assert_gone();
    scene.submit("run-2", short).await;
    let killed = scene.outcome("run-1").await;
    assert!(killed.contains("\"interrupted\""), "{killed}");
    scene.assert_completed("run-2").await;
    device.stop(running).await;
    assert_eq!(scene.answers(), [scene.agent.answer()]);
    assert_eq!(scene.agent.tasks(), 2, "nothing ran twice");
}

/// The client approves the device while it runs. After a kill the device verifies the chain again,
/// and the offer is there before it did.
async fn a_sealed_task_tells_the_host_nothing() {
    let mut scene = Scene::new(Agent::scripted()).await;
    let (secret, mut client) = (secret(), Client::new(OWNER));
    let code = scene.coordinator.host.code(OWNER).await;
    let typed = secret.to_input(&NonEmpty::new(code).unwrap());
    let server = scene.coordinator.server.clone();
    let before = scene.device.log().len();
    let pair = ["pair", &server, "--product", PRODUCT, "--e2ee"];
    scene.device.tell(&pair, &typed).await;
    let said = scene.device.log().split_off(before);
    let id = said.split("Paired as device ").nth(1).unwrap();
    let id = id.split_whitespace().next().unwrap().to_owned();
    scene.installation = InstallationId::new(id.as_str()).unwrap();
    let (device, host) = (&scene.device, &scene.coordinator.host);

    let running = scene.start();
    client.approve(host, &id, &secret).await;
    let hello = || scene.coordinator.hello.lock().unwrap().clone();
    let is_member = async || hello().is_some_and(|hello| hello.contains(SEALED_CAPABILITY));
    device.until("the device is a member", is_member).await;
    let [_, endless] = scene.agent.prompts();
    let give = async |run: &str, prompt: &str| {
        let offer = scene.offer(prompt, json!({}));
        let sealed = client.seal(&format!("{run}.1"), &id, offer);
        let no_retry = Retry {
            delays: Vec::new(),
            failures: false,
        };
        scene.give(run, sealed, no_retry).await;
    };
    give("run-1", endless).await;
    let is_at_work = async || scene.arrived("task.started") > 0 && scene.agent.is_at_work();
    device.until("the agent is at work", is_at_work).await;
    device.kill(running);

    give("run-2", WORDS).await;
    let running = scene.start();
    let killed = scene.outcome("run-1").await;
    assert!(killed.contains("\"interrupted\""), "{killed}");
    scene.assert_completed("run-2").await;
    device.stop(running).await;
    scene.agent.assert_gone();
    let complete = scene.results().pop().unwrap();
    let complete = Payload::decode(MessageType::TaskComplete, &complete).unwrap();
    let Payload::TaskComplete(complete) = complete else {
        unreachable!()
    };
    let Complete::Sealed(complete) = *complete else {
        panic!("in plain")
    };
    let agent = complete.evidence.agent_ref.as_ref().unwrap();
    let agent = AgentRef {
        agent_id: agent.agent_id.as_str().into(),
        profile_revision: agent.profile_revision.as_str().into(),
    };
    let opened = client.open("run-2.1", &id, agent, &complete.sealed);
    assert_eq!(opened["summary"], WORDS);
    assert!(!has_stored(host, WORDS));
    assert!(!device.log().contains(WORDS));
}

/// The network loses the reports until the device is killed.
async fn a_stored_end_arrives_once_after_a_kill(agent: Agent) {
    let scene = Scene::new(agent).await;
    let [short, _] = scene.agent.prompts();
    scene.coordinator.lost.store(true, SeqCst);
    scene.submit("run-1", short).await;
    let running = scene.start();
    let is_lost = async || scene.coordinator.logged("task.complete lost");
    scene.device.until("the end is lost", is_lost).await;
    scene.device.kill(running);
    let journal = SqliteJournal::open(&scene.device.database("journal-")).unwrap();
    let stored = journal.load(&attempt("run-1.1")).await.unwrap();
    drop(journal);
    let Some(Entry {
        report: Some(report),
        ..
    }) = stored
    else {
        panic!("the journal has no report")
    };
    assert_eq!(scene.arrived("task.complete"), 0);

    scene.coordinator.lost.store(false, SeqCst);
    let running = scene.start();
    scene.assert_completed("run-1").await;
    scene.device.stop(running).await;
    assert_eq!(scene.arrived("task.complete"), 1);
    let report = Envelope::decode(&report).unwrap();
    assert_eq!(scene.results(), [report.payload()]);
    assert_eq!(scene.agent.tasks(), 1);
}

async fn a_device_stops_and_goes_on() {
    let scene = Scene::new(Agent::scripted()).await;
    let (device, stage) = (&scene.device, scene.agent.stage());
    let twice = ["run", "--agent", "scripted", "--agent", "scripted"];
    let twice = device.start(&scene.env, &twice);
    assert_eq!(device.exit(twice).await, 2, "{}", device.log());
    let healthy = ["knows this device", "scripted can take tasks"];
    scene.assert_doctor_says(false, &healthy).await;
    let running = scene.start();
    scene.submit("short", PROMPTS.short).await;
    scene.assert_completed("short").await;
    let other = scene.start();
    assert_eq!(device.exit(other).await, 5, "one root, one device");
    let busy = ["byok runs", "scripted can take tasks"];
    scene.assert_doctor_says(false, &busy).await;
    // Neither the settings of byok nor its keys go to an agent.
    let env = fs::read_to_string(stage.path("agent.env")).unwrap();
    assert!(!env.contains("BYOK_"), "{env}");

    // A task that is at work is over with the device, and the Host knows it at once.
    scene.submit("endless", PROMPTS.endless).await;
    let is_at_work = async || scene.agent.tasks() == 2;
    device.until("the agent is at work", is_at_work).await;
    device.stop(running).await;
    stage.assert_gone();
    let outcome = scene.coordinator.host.outcome(OWNER, "endless.1").await;
    let outcome = outcome.unwrap_or_else(|| panic!("{}", device.log()));
    assert!(outcome.starts_with("Failed"), "{outcome}");
    assert!(outcome.contains("retryable: false"), "{outcome}");

    // Offered while no device runs.
    scene.submit("later", PROMPTS.short).await;
    let service = device.root.join("service.log");
    let running = if cfg!(unix) {
        for file in [".zshenv", ".bash_profile", ".profile"] {
            fs::write(device.place.join(file), "export NAMED=1 UNNAMED=1\n").unwrap();
        }
        scene.start_as_service()
    } else {
        scene.start()
    };
    scene.assert_completed("later").await;
    if cfg!(unix) {
        let env = fs::read_to_string(stage.path("agent.env")).unwrap();
        assert!(env.contains(r#""NAMED"="1""#), "{env}");
        assert!(!env.contains("UNNAMED"), "{env}");
    }
    let app = &scene.coordinator.host.app;
    let revoked = app.revoke(&tenant(OWNER), &scene.installation).await;
    assert!(revoked.unwrap());
    // A service manager would start it again after any other code.
    let code = if cfg!(unix) { 0 } else { 4 };
    assert_eq!(device.exit(running).await, code, "{}", device.log());
    if cfg!(unix) {
        let log = fs::read_to_string(service).unwrap();
        assert!(log.contains("revoked"), "{log}");
    }

    let revoked = ["revoked this device", "Run: byok --config", " pair http"];
    scene.assert_doctor_says(true, &revoked).await;

    // Both can hold what the user asked and what the agent said.
    assert!(!device.files("mailbox-").is_empty());
    assert!(!device.files("journal-").is_empty());
    let unpair = device.start(&BTreeMap::new(), &["unpair"]);
    assert_eq!(device.exit(unpair).await, 0, "{}", device.log());
    assert_eq!(device.files("mailbox-"), Vec::<PathBuf>::new());
    assert_eq!(device.files("journal-"), Vec::<PathBuf>::new());
    assert_eq!(device.files("profiles-"), Vec::<PathBuf>::new());
    assert_eq!(device.exit(scene.start()).await, 3);
    let unpaired = ["not paired", "pair <HOST URL>", "scripted can take tasks"];
    scene.assert_doctor_says(true, &unpaired).await;
}

/// After this nothing proves whom the worker started.
fn damage_the_record(scene: &Scene) {
    let agent = format!(".{}.", scene.agent.stage().pid("agent"));
    let records = fs::read_dir(scene.device.root.join("processes")).unwrap();
    let mut records = records.map(|entry| entry.unwrap().path());
    let record = records.find(|path| path.to_str().unwrap().contains(&agent));
    fs::write(record.unwrap(), "seen").unwrap();
}

async fn a_stop_before_the_last_agents_ended_says_so() {
    let scene = Scene::new(Agent::scripted()).await;
    let (device, stage) = (&scene.device, scene.agent.stage());
    scene.submit("endless", PROMPTS.endless).await;
    let running = scene.start();
    let is_up = async || scene.agent.tasks() == 1;
    device.until("the agent is up", is_up).await;
    stage::freeze(&stage.pid("worker"));
    device.kill(running);
    damage_the_record(&scene);

    let running = scene.start();
    let waits = "waiting for the agents of the last run";
    let is_waiting = async || device.log().contains(waits);
    device.until("the device waits", is_waiting).await;
    device.ask_to_stop(&running);
    assert_eq!(device.exit(running).await, 5, "{}", device.log());
    stage.until_gone();
}

/// The Host cancels a session that never opens, and nobody can say any more whom its worker started.
async fn a_device_that_lost_an_agent_stops() {
    let mut scene = Scene::new(Agent::scripted()).await;
    scene.env.insert(HOLD.into(), "1".into());
    let (device, stage) = (&scene.device, scene.agent.stage());
    let running = scene.start();
    scene.submit("lost", PROMPTS.short).await;
    let is_up = async || scene.agent.tasks() == 1;
    device.until("the agent is up", is_up).await;
    stage::freeze(&stage.pid("worker"));
    damage_the_record(&scene);
    let app = &scene.coordinator.host.app;
    let (owner, run) = (tenant(OWNER), run_id("lost"));
    let now = app.environment.now();
    let cancelled = app.runs.cancel(&owner, &run, "enough".into(), now);
    cancelled.await.unwrap();
    assert_eq!(device.exit(running).await, 6, "{}", device.log());
    stage.until_gone();
}
