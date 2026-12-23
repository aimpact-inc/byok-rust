//! The whole device as it is installed: the program `byok` beside a worker program, against a Host
//! over a real socket of this machine. Its keys are in files, see `with_files`.
//!
//! This file has no test harness, because it is also `byok` itself: a copy with that name.
//!
//! With each real agent whose absolute path is in `BYOK_TEST_CODEX` or `BYOK_TEST_PI`:
//!
//! ```text
//! cargo test --package byok-worker --test byok -- --ignored
//! ```

#![allow(clippy::unwrap_used)]

#[path = "stage/real.rs"]
mod real;
mod stage;
#[path = "../../byok-host/tests/support/mod.rs"]
mod support;
#[path = "../../byok-cli/tests/stage/with_files.rs"]
mod with_files;

use byok_host::runs::Work;
use byok_kernel::InstallationId;
use byok_kernel::run::{Home, Retry};
use byok_wire::v9::terminal::Complete;
use byok_wire::v9::{MessageType, Payload};
use real::{CODEX, Rig};
use serde_json::{Value, json};
use stage::model::Model;
use stage::{LONG, Stage};
use std::collections::BTreeMap;
use std::env::consts::EXE_SUFFIX;
use std::ffi::OsString;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, Stdio};
use std::time::Duration;
use support::server::Coordinator;
use support::{PRODUCT, offer_payload, run_id, tenant};
use tokio::time::{Instant, sleep};

const PI: &str = "BYOK_TEST_PI";

fn main() -> ExitCode {
    let own = std::env::current_exe().unwrap();
    if own.file_stem().unwrap() == "byok" {
        return with_files::main();
    }
    if cfg!(windows) {
        println!("nothing on Windows: it has no signal that a test could send to one process");
        return ExitCode::SUCCESS;
    }
    let is_real = std::env::args().any(|argument| argument == "--ignored");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    if is_real {
        let programs = [CODEX.variable, PI].map(std::env::var_os);
        assert!(programs.iter().any(Option::is_some), "no agent is named");
        let [codex, pi] = programs;
        if codex.is_some() {
            runtime.block_on(a_task_of_codex_comes_back_to_the_host());
            println!("ok codex");
        }
        if let Some(program) = pi {
            runtime.block_on(a_task_of_pi_comes_back_to_the_host(Path::new(&program)));
            println!("ok pi");
        }
    } else {
        runtime.block_on(a_device_works_stops_and_goes_on());
        runtime.block_on(a_stop_before_the_last_agents_ended_says_so());
        println!("ok");
    }
    ExitCode::SUCCESS
}

/// A directory with both programs, and the state of the device.
struct Device {
    place: PathBuf,
}

impl Device {
    fn new(place: &Path, worker: &str) -> Self {
        let place = place.to_owned();
        fs::create_dir_all(place.join("bin")).unwrap();
        fs::create_dir_all(place.join("keys")).unwrap();
        let own = std::env::current_exe().unwrap();
        for (from, name) in [(own.as_path(), "byok"), (Path::new(worker), "byok-worker")] {
            let to = place.join("bin").join(format!("{name}{EXE_SUFFIX}"));
            // Another volume takes no link.
            if fs::hard_link(from, &to).is_err() {
                fs::copy(from, &to).unwrap();
            }
        }
        Self { place }
    }

    fn command(&self, env: &BTreeMap<OsString, OsString>, arguments: &[&str]) -> Command {
        let mut command = Command::new(self.place.join("bin").join(format!("byok{EXE_SUFFIX}")));
        let log = File::options()
            .create(true)
            .append(true)
            .open(self.place.join("log"));
        let log = log.unwrap();
        command
            .env_clear()
            .env("HOME", &self.place)
            .envs(env)
            .env("BYOK_TEST_KEYS", self.place.join("keys"))
            .arg("--root")
            .arg(self.place.join("root"))
            .args(arguments)
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        command
    }

    fn log(&self) -> String {
        fs::read_to_string(self.place.join("log")).unwrap()
    }

    async fn pair(&self, coordinator: &Coordinator) -> String {
        let code = coordinator.host.code("a").await;
        let pair = ["pair", &coordinator.server, "--product", PRODUCT];
        self.tell(&pair, &code).await;
        self.said("Paired as device ")
    }

    /// Runs a command that asks for a secret.
    async fn tell(&self, arguments: &[&str], secret: &str) {
        let input = self.place.join("input");
        fs::write(&input, secret).unwrap();
        let mut command = self.command(&BTreeMap::new(), arguments);
        let input = File::open(input).unwrap();
        let mut process = command.stdin(input).spawn().unwrap();
        assert_eq!(self.exit(&mut process).await, 0, "{}", self.log());
        assert!(!self.log().contains(secret), "{}", self.log());
    }

    /// The word after `label`.
    fn said(&self, label: &str) -> String {
        let log = self.log();
        let rest = log.split(label).nth(1).unwrap();
        rest.split_whitespace().next().unwrap().to_owned()
    }

    async fn exit(&self, process: &mut Child) -> i32 {
        let deadline = Instant::now() + LONG;
        loop {
            if let Some(status) = process.try_wait().unwrap() {
                return status.code().unwrap_or(-1);
            }
            if Instant::now() > deadline {
                process.kill().unwrap();
                panic!("the device hangs: {}", self.log());
            }
            sleep(Duration::from_millis(10)).await;
        }
    }

    async fn stop(&self, process: &mut Child) -> i32 {
        let id = process.id().to_string();
        let asked = Command::new("kill").args(["-TERM", &id]).status();
        assert!(asked.unwrap().success());
        self.exit(process).await
    }

    async fn outcome(&self, coordinator: &Coordinator, run: &str) -> String {
        let deadline = Instant::now() + LONG;
        loop {
            let outcome = coordinator.host.outcome("a", &format!("{run}.1")).await;
            if let Some(outcome) = outcome {
                return outcome;
            }
            assert!(Instant::now() < deadline, "{run}: {}", self.log());
            sleep(Duration::from_millis(20)).await;
        }
    }
}

async fn submit(coordinator: &Coordinator, device: &str, run: &str, target: &Value, prompt: &str) {
    let mut offer = offer_payload("agent");
    offer["target"] = target.clone();
    offer["instruction"] = prompt.into();
    let offer = Payload::decode(MessageType::TaskOffer, &offer.to_string());
    let Payload::TaskOffer(offer) = offer.unwrap() else {
        unreachable!()
    };
    let work = Work {
        run: run_id(run),
        installation: InstallationId::new(device).unwrap(),
        offer: *offer,
        home: Home::Writer,
        wait: LONG.as_millis().try_into().unwrap(),
        retry: Retry::default(),
    };
    let app = &coordinator.host.app;
    let now = app.environment.now();
    let submitted = app.runs.submit(&tenant("a"), work, now).await;
    submitted.unwrap();
}

fn target(agent: &str, selection: &Value) -> Value {
    json!({"lane": "harness", "harnessId": agent, "selection": selection})
}

/// What the Host keeps of the completed tasks, in their order.
fn answers(coordinator: &Coordinator) -> Vec<String> {
    let kept = coordinator.host.contents.kept.lock().unwrap();
    let answer = |(_, payload): &(_, String)| {
        let complete = Payload::decode(MessageType::TaskComplete, payload).unwrap();
        let Payload::TaskComplete(complete) = complete else {
            unreachable!()
        };
        let Complete::Plain(complete) = *complete else {
            panic!("nothing is sealed")
        };
        complete.summary
    };
    kept.iter().map(answer).collect()
}

async fn a_device_works_stops_and_goes_on() {
    let coordinator = Coordinator::start().await;
    let place = tempfile::tempdir().unwrap();
    let place = stage::real(place.path());
    let device = Device::new(&place, env!("CARGO_BIN_EXE_byok-worker-scripted"));
    // The programs of each start leave their traces in a place of their own.
    let stages = ["first", "second", "third"].map(|name| {
        let stage = Stage(place.join(name));
        fs::create_dir_all(stage.path("tmp")).unwrap();
        stage
    });
    let [first, second, third] = &stages;

    let mut unpaired = device.command(&first.env(), &["run"]).spawn().unwrap();
    assert_eq!(device.exit(&mut unpaired).await, 3);
    let id = device.pair(&coordinator).await;
    let scripted = target("scripted", &json!({"mode": "device-default"}));

    let mut running = device.command(&first.env(), &["run"]).spawn().unwrap();
    submit(&coordinator, &id, "short", &scripted, "hello").await;
    let outcome = device.outcome(&coordinator, "short").await;
    assert!(outcome.starts_with("Completed"), "{outcome}");
    assert_eq!(answers(&coordinator), ["hello"]);
    let mut other = device.command(&first.env(), &["run"]).spawn().unwrap();
    assert_eq!(device.exit(&mut other).await, 5, "one root, one device");
    assert_eq!(device.stop(&mut running).await, 0, "{}", device.log());
    first.assert_gone();
    // Neither the settings of byok nor its keys go to an agent.
    let env = fs::read_to_string(first.path("agent.env")).unwrap();
    assert!(!env.contains("BYOK_"), "{env}");

    // A task that is at work is over with the device, and the Host knows it at once.
    let mut running = device.command(&second.env(), &["run"]).spawn().unwrap();
    submit(&coordinator, &id, "endless", &scripted, "endless").await;
    second.until("the agent is up", || second.is_up("agent"));
    assert_eq!(device.stop(&mut running).await, 0, "{}", device.log());
    second.assert_gone();
    let outcome = coordinator.host.outcome("a", "endless.1").await;
    let outcome = outcome.unwrap_or_else(|| panic!("{}", device.log()));
    assert!(outcome.starts_with("Failed"), "{outcome}");
    assert!(outcome.contains("retryable: false"), "{outcome}");

    // Offered while no device runs.
    submit(&coordinator, &id, "later", &scripted, "again").await;
    let mut running = device.command(&third.env(), &["run"]).spawn().unwrap();
    let outcome = device.outcome(&coordinator, "later").await;
    assert!(outcome.starts_with("Completed"), "{outcome}");
    assert_eq!(answers(&coordinator), ["hello", "again"]);

    let installation = InstallationId::new(&*id).unwrap();
    let revoked = coordinator
        .host
        .app
        .revoke(&tenant("a"), &installation)
        .await;
    assert!(revoked.unwrap());
    assert_eq!(device.exit(&mut running).await, 4, "{}", device.log());
    third.assert_gone();
}

/// The record of one agent is damaged, so nothing proves whom the worker of the last run started.
async fn a_stop_before_the_last_agents_ended_says_so() {
    let coordinator = Coordinator::start().await;
    let place = tempfile::tempdir().unwrap();
    let stage = Stage(stage::real(place.path()));
    fs::create_dir_all(stage.path("tmp")).unwrap();
    let device = Device::new(&stage.0, env!("CARGO_BIN_EXE_byok-worker-scripted"));
    let id = device.pair(&coordinator).await;
    let scripted = target("scripted", &json!({"mode": "device-default"}));
    let mut running = device.command(&stage.env(), &["run"]).spawn().unwrap();
    submit(&coordinator, &id, "endless", &scripted, "endless").await;
    stage.until("the agent is up", || stage.is_up("agent"));
    stage::freeze(&stage.pid("worker"));
    running.kill().unwrap();
    running.wait().unwrap();
    let agent = format!(".{}.", stage.pid("agent"));
    let records = fs::read_dir(stage.path("root").join("processes")).unwrap();
    let mut records = records.map(|entry| entry.unwrap().path());
    let record = records.find(|path| path.to_str().unwrap().contains(&agent));
    fs::write(record.unwrap(), "seen").unwrap();

    let mut running = device.command(&stage.env(), &["run"]).spawn().unwrap();
    stage.until("the device waits", || {
        device
            .log()
            .contains("waiting for the agents of the last run")
    });
    assert_eq!(device.stop(&mut running).await, 5, "{}", device.log());
    stage.until_gone();
}

async fn a_task_of_codex_comes_back_to_the_host() {
    let rig = Rig::new(&CODEX);
    let device = Device::new(&rig.stage.path("device"), real::PROGRAM);
    let launch = rig.launch();
    let target = target(CODEX.id, &json!({"mode": "device-default"}));
    let program = launch.executable.unwrap();
    says_hi(&device, &launch.env, CODEX.id, &program, &target).await;
    assert_eq!(rig.model.asked().len(), 1);
}

async fn a_task_of_pi_comes_back_to_the_host(program: &Path) {
    const KEY: &str = "sk-test-1111";
    let place = tempfile::tempdir().unwrap();
    let stage = Stage(stage::real(place.path()));
    fs::create_dir_all(stage.path("tmp")).unwrap();
    let model = Model::start();
    let device = Device::new(&stage.path("device"), real::PROGRAM);
    let url = model.url("");
    let service = ["provider", "set", "mine", "--url", &url];
    let speaks = ["--protocol", "anthropic-messages", "--model", "test-model"];
    let limits = ["--context-tokens", "100000", "--output-tokens", "1000"];
    device
        .tell(&[&service[..], &speaks, &limits].concat(), KEY)
        .await;
    let profile = json!({
        "profileRef": "mine",
        "profileRevision": device.said("Revision: "),
        "profileHash": device.said("Hash: "),
        "requiredCapabilities": [],
    });
    let selection = json!({"mode": "byok-profile", "providerProfile": profile});
    let (env, target) = (stage.env(), target("pi", &selection));
    says_hi(&device, &env, "pi", program, &target).await;
    assert_eq!(model.asked().len(), 1);
}

async fn says_hi(
    device: &Device,
    env: &BTreeMap<OsString, OsString>,
    agent: &str,
    program: &Path,
    target: &Value,
) {
    let coordinator = Coordinator::start().await;
    let id = device.pair(&coordinator).await;
    let agent = format!("{agent}={}", program.display());
    let run = ["run", "--agent", &agent];
    let mut running = device.command(env, &run).spawn().unwrap();
    submit(&coordinator, &id, "real", target, "[[say hi]]").await;
    let outcome = device.outcome(&coordinator, "real").await;
    let log = device.log();
    assert!(outcome.starts_with("Completed"), "{outcome}: {log}");
    assert_eq!(answers(&coordinator), ["hi"]);
    assert_eq!(device.stop(&mut running).await, 0, "{}", device.log());
}
