//! The real programs of Codex and Claude Code, each with a home of its own, a key that is worth
//! nothing, and a model on the loopback interface.
//!
//! `BYOK_TEST_CODEX` and `BYOK_TEST_CLAUDE` are the absolute paths of the programs:
//!
//! ```text
//! cargo test --package byok-worker --test cli -- --ignored --test-threads=1
//! ```
//!
//! One at a time, because on Linux one device cannot always tell whose tree an orphan is from.

#![allow(clippy::unwrap_used)]

mod gateway_stage;
mod stage;

use byok_device::gateway::{Gateway, Limits};
use byok_device::worker::{WorkerRuntime, Workers};
use byok_runtime::testing::{Prompts, check_runtime};
use byok_runtime::{
    ControlError, Event, Evidence, FailureClass, Launch, McpServer, OpenError, Runtime, Session,
    ToolText, TurnEnd, open,
};
use gateway_stage::{ANSWER, Ask, OneGrant, REFUSAL};
use serde_json::{Value, json};
use stage::Stage;
use stage::model::{CAPABILITY, Model, SLOW, TOOL_ANSWER};
use std::ffi::OsString;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::mpsc::Receiver;
use tokio::time::timeout;

const PROGRAM: &str = env!("CARGO_BIN_EXE_byok-worker");
const HELPER: &str = env!("CARGO_BIN_EXE_byok-worker-scripted");
#[cfg(unix)]
const START: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/stage/start.sh");
/// The key that the agent finds in its own configuration.
const OWN_KEY: &str = "sk-own-0000000000000000";
/// Includes the start of a program that the system has not seen before. Claude Code writes such a
/// script into each new home, and a busy macOS held its first run for more than two minutes.
const LONG: Duration = Duration::from_secs(300);

/// What a test must know about an agent.
struct Agent {
    id: &'static str,
    variable: &'static str,
    /// An argument that tells its process from the others.
    #[cfg_attr(windows, allow(dead_code))]
    argument: &'static str,
    /// Writes the configuration of the user, and adds to the environment what is part of it.
    configure: fn(&Rig, &mut Launch),
}

const CODEX: Agent = Agent {
    id: "codex",
    variable: "BYOK_TEST_CODEX",
    argument: "app-server",
    configure: |rig, launch| {
        let home = rig.stage.path("home/.codex");
        fs::create_dir_all(&home).unwrap();
        let config = format!(
            r#"
model = "test-model"
model_provider = "loopback"
approval_policy = "never"
sandbox_mode = "danger-full-access"
check_for_update_on_startup = false
[analytics]
enabled = false
[model_providers.loopback]
name = "loopback"
base_url = "{}"
wire_api = "responses"
requires_openai_auth = true
request_max_retries = 0
stream_max_retries = 0
"#,
            rig.model.url("v1")
        );
        fs::write(home.join("config.toml"), config).unwrap();
        let login = json!({"auth_mode": "apikey", "OPENAI_API_KEY": OWN_KEY});
        fs::write(home.join("auth.json"), login.to_string()).unwrap();
        launch.env.insert("CODEX_HOME".into(), home.into());
    },
};

const CLAUDE: Agent = Agent {
    id: "claude",
    variable: "BYOK_TEST_CLAUDE",
    argument: "--replay-user-messages",
    configure: |rig, launch| {
        // With a directory of its own it also uses its own entry in the keychain of the system.
        let home = rig.stage.path("home/.claude");
        fs::create_dir_all(&home).unwrap();
        let allow = ["Bash", "PowerShell", "mcp__host__ask"];
        let settings = json!({"permissions": {"allow": allow}});
        fs::write(home.join("settings.json"), settings.to_string()).unwrap();
        launch.env.insert("CLAUDE_CONFIG_DIR".into(), home.into());
        for (name, value) in [
            ("ANTHROPIC_BASE_URL", rig.model.url("")),
            ("ANTHROPIC_API_KEY", OWN_KEY.into()),
            ("ANTHROPIC_MODEL", "test-model".into()),
            ("CLAUDE_CODE_MAX_RETRIES", "0".into()),
            ("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1".into()),
            ("DISABLE_AUTOUPDATER", "1".into()),
            ("BASH_DEFAULT_TIMEOUT_MS", LONG.as_millis().to_string()),
        ] {
            launch.env.insert(name.into(), value.into());
        }
    },
};

/// The surroundings of one test. Nothing in it comes from the user of this machine but `PATH`.
struct Rig {
    agent: &'static Agent,
    stage: Stage,
    model: Model,
    _directory: TempDir,
}

impl Rig {
    fn new(agent: &'static Agent) -> Self {
        let directory = tempfile::tempdir().unwrap();
        // macOS has a link in the path of its temporary directory. Windows would add a prefix that
        // its own programs do not take.
        let stage = Stage(if cfg!(unix) {
            directory.path().canonicalize().unwrap()
        } else {
            directory.path().to_owned()
        });
        let rig = Self {
            agent,
            stage,
            model: Model::start(),
            _directory: directory,
        };
        fs::create_dir_all(rig.stage.path("home")).unwrap();
        rig
    }

    fn launch(&self) -> Launch {
        let mut launch = self.stage.launch();
        let home = self.stage.path("home");
        for name in ["HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA"] {
            launch.env.insert(name.into(), home.clone().into());
        }
        // Where the programs of the system are.
        for name in [
            "PATH",
            "PATHEXT",
            "ComSpec",
            "SystemRoot",
            "SystemDrive",
            "ProgramFiles",
        ] {
            launch
                .env
                .extend(std::env::var_os(name).map(|value| (name.into(), value)));
        }
        // Nobody listens there, so nothing leaves this machine.
        for name in ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"] {
            let nobody = OsString::from("http://127.0.0.1:1");
            launch.env.insert(name.into(), nobody.clone());
            launch.env.insert(name.to_lowercase().into(), nobody);
        }
        for name in ["NO_PROXY", "no_proxy"] {
            launch.env.insert(name.into(), "127.0.0.1,localhost".into());
        }
        let variable = self.agent.variable;
        let program = std::env::var_os(variable).unwrap_or_else(|| panic!("{variable} is not set"));
        launch.executable = Some(program.into());
        (self.agent.configure)(self, &mut launch);
        launch
    }

    /// On Unix the worker has an argument list that only this test knows, and its stderr is kept.
    fn program(&self) -> PathBuf {
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let script = self.stage.path("start");
            if !script.exists() {
                symlink(PROGRAM, self.stage.path("byok-worker")).unwrap();
                symlink(START, &script).unwrap();
            }
            script
        }
        #[cfg(windows)]
        PROGRAM.into()
    }

    async fn runtime(&self, launch: &Launch) -> WorkerRuntime {
        let workers = Workers::open(self.program(), &self.stage.path("records")).unwrap();
        let runtimes = workers.runtimes(launch.env.clone()).await.unwrap();
        let mut runtimes = runtimes.into_iter();
        let of_agent = |runtime: &WorkerRuntime| runtime.descriptor().id.as_str() == self.agent.id;
        runtimes.find(of_agent).unwrap()
    }

    async fn open(&self, launch: Launch) -> Result<Session, OpenError> {
        let runtime = self.runtime(&launch).await;
        timeout(LONG, open(&runtime, launch)).await.unwrap()
    }

    async fn session(&self) -> Session {
        self.open(self.launch()).await.unwrap()
    }
}

#[cfg(unix)]
mod processes {
    use std::process::Command;

    fn lines(command: &mut Command) -> Vec<String> {
        let output = command.output().unwrap();
        let text = String::from_utf8_lossy(&output.stdout).into_owned();
        text.lines().map(|line| line.trim().to_owned()).collect()
    }

    impl super::Rig {
        pub fn worker(&self) -> String {
            let path = self.stage.path("byok-worker");
            let found = lines(Command::new("pgrep").arg("-f").arg(path));
            assert_eq!(found.len(), 1, "{found:?}");
            found[0].clone()
        }

        pub fn agent_process(&self) -> String {
            let children = lines(Command::new("pgrep").args(["-P", &self.worker()]));
            let is_agent = |pid: &String| args_and_env(pid).contains(self.agent.argument);
            children.into_iter().find(is_agent).unwrap()
        }
    }

    pub fn args_and_env(pid: &str) -> String {
        lines(Command::new("ps").args(["eww", "-o", "command=", "-p", pid])).concat()
    }

    pub fn kill(pid: &str) {
        let status = Command::new("kill").args(["-9", pid]).status().unwrap();
        assert!(status.success());
    }
}

async fn next(events: &mut Receiver<Event>) -> Option<Event> {
    timeout(LONG, events.recv())
        .await
        .expect("the events went silent")
}

/// Everything up to the end of the turn.
async fn turn(events: &mut Receiver<Event>) -> (Vec<Event>, TurnEnd) {
    let mut seen = Vec::new();
    loop {
        match next(events).await {
            Some(Event::TurnEnded(end)) => return (seen, end),
            Some(event) => seen.push(event),
            None => panic!("the events ended inside a turn: {seen:?}"),
        }
    }
}

fn text(events: &[Event]) -> String {
    let mut text = String::new();
    for event in events {
        if let Event::Text { delta } = event {
            text.push_str(delta);
        }
    }
    text
}

async fn ask(session: &mut Session, prompt: &str) -> (Vec<Event>, TurnEnd) {
    session.control.prompt(prompt.into()).await.unwrap();
    turn(&mut session.events).await
}

/// The same tests for both agents.
macro_rules! tests {
    ($codex:ident $claude:ident $($name:ident)*) => {
        mod $codex {
            $(#[tokio::test(flavor = "multi_thread")]
            #[ignore = "needs the path of a real Codex in BYOK_TEST_CODEX"]
            async fn $name() {
                super::$name(super::Rig::new(&super::CODEX)).await;
            })*
        }
        mod $claude {
            $(#[tokio::test(flavor = "multi_thread")]
            #[ignore = "needs the path of a real Claude Code in BYOK_TEST_CLAUDE"]
            async fn $name() {
                super::$name(super::Rig::new(&super::CLAUDE)).await;
            })*
        }
    };
}

tests! {
    codex claude
    passes_the_checks_of_a_driver
    calls_a_tool_of_the_host
    calls_a_tool_of_the_gateway_while_it_has_the_grant
    remembers_after_a_resume
    keeps_the_start_of_the_request
    stops_at_once_after_a_prompt
    fails_only_when_the_provider_does
    asks_the_model_for_the_effort
    ends_one_prompt_once_however_it_is_steered
    leaves_no_detached_process
}

#[cfg(unix)]
tests! {
    codex_on_unix claude_on_unix
    dies_in_a_turn
    leaves_no_detached_process_when_the_worker_is_killed
}

async fn passes_the_checks_of_a_driver(rig: Rig) {
    let launch = rig.launch();
    let runtime = rig.runtime(&launch).await;
    let prompts = Prompts {
        short: "[[say hi]]",
        endless: "[[endless]]",
    };
    check_runtime(&runtime, launch, prompts).await;
}

async fn calls_a_tool_of_the_host(rig: Rig) {
    let mut launch = rig.launch();
    launch.mcp_servers = vec![McpServer {
        name: "host".into(),
        url: rig.model.url(&format!("mcp/{CAPABILITY}")),
    }];
    let mut session = rig.open(launch).await.unwrap();
    let (events, end) = ask(&mut session, "[[ask]]").await;
    assert_eq!(end, TurnEnd::Completed, "{events:?}");
    let started = events.iter().find_map(|event| {
        if let Event::ToolStarted { call, name, input } = event {
            Some((call, name.as_str(), input.clone()))
        } else {
            None
        }
    });
    let (call, name, input) = started.unwrap();
    let whole = |text: &str| Some(ToolText::Whole(text.into()));
    assert_eq!((name, input), ("mcp__host__ask", whole("{}")));
    let ended = Event::ToolEnded {
        call: call.clone(),
        failed: false,
        output: whole(TOOL_ANSWER),
    };
    assert!(events.contains(&ended), "{events:?}");
    assert!(text(&events).contains(TOOL_ANSWER), "{events:?}");
    session.control.close().await.unwrap();
}

/// The resumed session has another address, and the same words about its tools (I12).
async fn calls_a_tool_of_the_gateway_while_it_has_the_grant(rig: Rig) {
    let gateway = Gateway::open(Limits::default()).await.unwrap();
    let grants = Arc::new(OneGrant::new());
    let first = gateway.serve("host", Arc::new(Ask), grants.clone(), None);
    let first = first.unwrap();
    let mut launch = rig.launch();
    launch.mcp_servers = vec![first.address().clone()];
    let mut session = rig.open(launch.clone()).await.unwrap();
    for (told, failed) in [(ANSWER, false), (REFUSAL, true)] {
        let (events, end) = ask(&mut session, "[[ask]]").await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        assert!(text(&events).contains(told), "{events:?}");
        let ended = events.iter().find_map(|event| match event {
            Event::ToolEnded { failed, .. } => Some(*failed),
            Event::Text { .. }
            | Event::ToolStarted { .. }
            | Event::Usage { .. }
            | Event::TurnEnded(_) => None,
        });
        assert_eq!(ended, Some(failed), "{events:?}");
        grants.revoke();
    }
    session.control.close().await.unwrap();

    let grants = Arc::new(OneGrant::new());
    let second = gateway.serve("host", Arc::new(Ask), grants, Some(first.digest()));
    let second = second.unwrap();
    let addresses = [first.address().clone(), second.address().clone()];
    first.close().await;
    launch.mcp_servers = vec![addresses[1].clone()];
    launch.resume = Some(session.control.session_ref());
    let mut session = rig.open(launch).await.unwrap();
    let (events, end) = ask(&mut session, "[[ask]]").await;
    assert_eq!(end, TurnEnd::Completed, "{events:?}");
    assert!(text(&events).contains(ANSWER), "{events:?}");
    session.control.close().await.unwrap();

    let asked = rig.model.asked();
    for pair in asked.windows(2) {
        let changes = request_changes(&pair[0].1, &pair[1].1);
        assert!(changes.is_empty(), "{}", changes.join("\n"));
    }
    for address in &addresses {
        let secret = address.url.rsplit('/').next().unwrap();
        assert_eq!(rig.stage.files_with(secret), [""; 0]);
        let received = rig.model.received();
        assert!(!received.iter().any(|request| request.contains(secret)));
    }
}

async fn remembers_after_a_resume(rig: Rig) {
    let mut first = rig.session().await;
    let (_, end) = ask(&mut first, "[[say one]]").await;
    assert_eq!(end, TurnEnd::Completed);
    first.control.close().await.unwrap();

    let mut launch = rig.launch();
    launch.resume = Some(first.control.session_ref());
    let mut second = rig.open(launch).await.unwrap();
    assert_eq!(second.control.session_ref(), first.control.session_ref());
    let (events, end) = ask(&mut second, "[[recall]]").await;
    assert_eq!(end, TurnEnd::Completed);
    assert_eq!(text(&events), "say one, recall");
    second.control.close().await.unwrap();
}

/// What a provider has cached, it charges less for, but only while the start of a request stays the
/// same (I12). The resumed session gets another temporary directory and another address of the MCP
/// server, as from a device, and that server is slow.
async fn keeps_the_start_of_the_request(rig: Rig) {
    let launch = |session: &str| {
        let mut launch = rig.launch();
        launch.scratch = rig.stage.path(session);
        fs::create_dir(&launch.scratch).unwrap();
        launch.mcp_servers = vec![McpServer {
            name: "host".into(),
            url: rig.model.url(&format!("mcp/slow/{session}/{CAPABILITY}")),
        }];
        launch
    };
    let mut first = rig.open(launch("first")).await.unwrap();
    for prompt in ["[[say one]]", "[[ask]]", "[[say two]]"] {
        let (_, end) = ask(&mut first, prompt).await;
        assert_eq!(end, TurnEnd::Completed);
        // Now an agent that did not wait for the MCP server has its tools too.
        tokio::time::sleep(SLOW * 2).await;
    }
    first.control.close().await.unwrap();
    let mut again = launch("second");
    again.resume = Some(first.control.session_ref());
    let mut second = rig.open(again).await.unwrap();
    let (_, end) = ask(&mut second, "[[say three]]").await;
    assert_eq!(end, TurnEnd::Completed);
    second.control.close().await.unwrap();

    let asked: Vec<_> = rig
        .model
        .asked()
        .into_iter()
        .map(|(_, body)| body)
        .collect();
    let mut changes = Vec::new();
    for (at, pair) in asked.windows(2).enumerate() {
        for change in request_changes(&pair[0], &pair[1]) {
            changes.push(format!("{at} -> {}: {change}", at + 1));
        }
    }
    assert!(
        changes.is_empty(),
        "{} requests\n{}",
        asked.len(),
        changes.join("\n")
    );
}

/// What the later request does not have in common with the start of the earlier one.
fn request_changes(earlier: &Value, later: &Value) -> Vec<String> {
    let mut changes = Vec::new();
    let names =
        |body: &Value| -> Vec<String> { body.as_object().unwrap().keys().cloned().collect() };
    let mut all = names(earlier);
    all.extend(names(later));
    all.sort();
    all.dedup();
    // Codex puts the ids of the turn there, and the model does not see them.
    all.retain(|name| name != "client_metadata");
    for name in all {
        let (old, new) = (&earlier[&name], &later[&name]);
        if ["messages", "input"].contains(&name.as_str()) {
            let (old, new) = (old.as_array().unwrap(), new.as_array().unwrap());
            for (at, old) in old.iter().enumerate() {
                let new = new.get(at).unwrap_or(&Value::Null);
                compare(&format!("{name}/{at}"), old, new, &mut changes);
            }
        } else {
            compare(&name, old, new, &mut changes);
        }
    }
    changes
}

fn compare(path: &str, old: &Value, new: &Value, changes: &mut Vec<String>) {
    // Another way to write one part of text.
    if let (Some(old), Some(new)) = (old.as_array(), new.as_str()) {
        let new = json!([{"type": "text", "text": new}]);
        return compare(path, &json!(old), &new, changes);
    }
    if let (Some(old), Some(new)) = (old.as_object(), new.as_object()) {
        let mut names: Vec<_> = old.keys().chain(new.keys()).collect();
        names.sort();
        names.dedup();
        // Only marks the place, which moves with every request.
        for name in names.into_iter().filter(|name| *name != "cache_control") {
            let of =
                |map: &serde_json::Map<String, Value>| map.get(name).cloned().unwrap_or_default();
            compare(&format!("{path}/{name}"), &of(old), &of(new), changes);
        }
    } else if let (Some(old), Some(new)) = (old.as_array(), new.as_array()) {
        for at in 0..old.len().max(new.len()) {
            let of = |list: &Vec<Value>| list.get(at).cloned().unwrap_or_default();
            compare(&format!("{path}/{at}"), &of(old), &of(new), changes);
        }
    } else if old != new {
        let brief = |value: &Value| value.to_string().chars().take(300).collect::<String>();
        changes.push(format!(
            "{path}\n  old {}\n  new {}",
            brief(old),
            brief(new)
        ));
    }
}

async fn stops_at_once_after_a_prompt(rig: Rig) {
    let mut session = rig.session().await;
    for _ in 0..2 {
        session.control.prompt("[[endless]]".into()).await.unwrap();
        session.control.interrupt().await.unwrap();
        let (_, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Interrupted);
    }
    let (events, end) = ask(&mut session, "[[say hi]]").await;
    assert_eq!((text(&events).as_str(), end), ("hi", TurnEnd::Completed));
    session.control.close().await.unwrap();
}

async fn asks_the_model_for_the_effort(rig: Rig) {
    let mut launch = rig.launch();
    launch.effort = Some("low".into());
    let mut session = rig.open(launch).await.unwrap();
    let (_, end) = ask(&mut session, "[[say hi]]").await;
    assert_eq!(end, TurnEnd::Completed);
    session.control.close().await.unwrap();
    let asked = rig.model.asked();
    let efforts = asked.iter().map(|(_, body)| {
        let (codex, claude) = (&body["reasoning"], &body["output_config"]);
        codex["effort"].as_str().or(claude["effort"].as_str())
    });
    let efforts: Vec<_> = efforts.collect();
    assert!(efforts.contains(&Some("low")), "{efforts:?}");
}

async fn fails_only_when_the_provider_does(rig: Rig) {
    let mut session = rig.session().await;
    for (status, expected) in [(401, FailureClass::Auth), (500, FailureClass::Provider)] {
        let (_, end) = ask(&mut session, &format!("[[status {status}]]")).await;
        let TurnEnd::Failed {
            evidence, class, ..
        } = end
        else {
            panic!("{status}: {end:?}");
        };
        assert_eq!(
            (evidence, class),
            (Evidence::Structured, expected),
            "{status}"
        );
    }
    let words = "API Error: 401 unauthorized";
    let (events, end) = ask(&mut session, &format!("[[say {words}]]")).await;
    assert_eq!((text(&events).as_str(), end), (words, TurnEnd::Completed));
    session.control.close().await.unwrap();
}

/// Claude Code answers a steer that comes late in a turn of its own.
async fn ends_one_prompt_once_however_it_is_steered(rig: Rig) {
    let mut session = rig.session().await;
    let control = session.control.clone();
    let steer = || control.steer("[[say steered]]".into());
    assert_eq!(steer().await, Err(ControlError::NotRunning));

    control.prompt("[[run sleep 2]]".into()).await.unwrap();
    while !matches!(
        next(&mut session.events).await,
        Some(Event::ToolStarted { .. })
    ) {}
    steer().await.unwrap();
    let (events, end) = turn(&mut session.events).await;
    assert_eq!(
        (text(&events).as_str(), end),
        ("steered", TurnEnd::Completed)
    );

    control.prompt("[[hold]]".into()).await.unwrap();
    while text(&[next(&mut session.events).await.unwrap()]).is_empty() {}
    steer().await.unwrap();
    rig.model.release();
    let (events, end) = turn(&mut session.events).await;
    assert_eq!(
        (text(&events).as_str(), end),
        ("steered", TurnEnd::Completed)
    );

    // The agent has taken the steer into the turn that is interrupted.
    control.prompt("[[run sleep 2]]".into()).await.unwrap();
    while !matches!(
        next(&mut session.events).await,
        Some(Event::ToolStarted { .. })
    ) {}
    control.steer("[[endless]]".into()).await.unwrap();
    while text(&[next(&mut session.events).await.unwrap()]).is_empty() {}
    control.interrupt().await.unwrap();
    let (_, end) = turn(&mut session.events).await;
    assert_eq!(end, TurnEnd::Interrupted);

    control.prompt("[[endless]]".into()).await.unwrap();
    while text(&[next(&mut session.events).await.unwrap()]).is_empty() {}
    steer().await.unwrap();
    control.interrupt().await.unwrap();
    let (_, end) = turn(&mut session.events).await;
    assert_eq!(end, TurnEnd::Interrupted);

    let (events, end) = ask(&mut session, "[[say hi]]").await;
    assert_eq!((text(&events).as_str(), end), ("hi", TurnEnd::Completed));
    control.close().await.unwrap();
    assert_eq!(next(&mut session.events).await, None);
}

/// Starts a process that has no tie to the agent any more. Its creator waits until the process
/// tree must have seen it, see `byok_platform::process_tree`.
fn detach(rig: &Rig) -> String {
    let stage = rig.stage.0.display();
    if cfg!(windows) {
        format!(
            "[[run powershell -NoProfile -Command \"Start-Process -WindowStyle Hidden '{HELPER}' \
             -ArgumentList 'detached','{stage}'\"]]"
        )
    } else {
        format!(
            "[[run perl -MPOSIX -e 'if (fork) {{ sleep 3 }} else {{ setsid(); exec @ARGV }}' \
             '{HELPER}' detached '{stage}' </dev/null >/dev/null 2>&1]]"
        )
    }
}

async fn session_with_a_detached_process(rig: &Rig) -> Session {
    let mut session = rig.session().await;
    let (events, end) = ask(&mut session, &detach(rig)).await;
    assert_eq!(end, TurnEnd::Completed, "{events:?}");
    rig.stage
        .until("the process is up", || rig.stage.is_up("detached"));
    assert!(!rig.stage.is_dead("detached"));
    session
}

fn assert_gone(rig: &Rig) {
    // Only Windows releases the locks of a dead process later.
    if cfg!(windows) {
        rig.stage
            .until("it is gone", || rig.stage.is_dead("detached"));
    }
    assert!(rig.stage.is_dead("detached"), "it still runs");
}

async fn leaves_no_detached_process(rig: Rig) {
    let session = session_with_a_detached_process(&rig).await;
    session.control.close().await.unwrap();
    assert_gone(&rig);
}

#[cfg(unix)]
async fn leaves_no_detached_process_when_the_worker_is_killed(rig: Rig) {
    let mut session = session_with_a_detached_process(&rig).await;
    let agent = rig.agent_process();
    processes::kill(&rig.worker());
    assert_eq!(next(&mut session.events).await, None);
    session.control.close().await.unwrap();
    assert_gone(&rig);
    assert_eq!(processes::args_and_env(&agent), "", "the agent still runs");
}

#[cfg(unix)]
async fn dies_in_a_turn(rig: Rig) {
    let mut session = rig.session().await;
    session.control.prompt("[[endless]]".into()).await.unwrap();
    while text(&[next(&mut session.events).await.unwrap()]).is_empty() {}
    processes::kill(&rig.agent_process());
    let (_, end) = turn(&mut session.events).await;
    let TurnEnd::Failed {
        message,
        evidence,
        class,
    } = end
    else {
        panic!("{end:?}");
    };
    assert_eq!(
        (evidence, class),
        (Evidence::Structured, FailureClass::RuntimeExited)
    );
    assert!(message.contains("the agent exited"), "{message}");
    assert_eq!(next(&mut session.events).await, None);
    let again = session.control.prompt("[[say hi]]".into()).await;
    assert_eq!(again, Err(ControlError::Closed));
    session.control.close().await.unwrap();
}

/// Only Codex takes a key from byok.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real Codex in BYOK_TEST_CODEX"]
async fn the_key_reaches_the_provider_and_nothing_else() {
    const MARKER: &str = "sk-marker-7f3a-0000000000";
    let rig = Rig::new(&CODEX);
    let mut launch = rig.launch();
    launch.provider_key = Some(byok_runtime::ProviderKey::new(MARKER.into()));
    let mut session = rig.open(launch).await.unwrap();
    let env = rig.stage.path("tool.env");
    let order = format!("[[run env > '{}']]", env.display());
    let (events, end) = ask(&mut session, &order).await;
    assert_eq!(end, TurnEnd::Completed);
    assert!(rig.model.asked().iter().all(|(key, _)| key == MARKER));
    assert!(fs::read_to_string(env).unwrap().contains("CODEX_HOME"));

    for pid in [rig.worker(), rig.agent_process()] {
        let seen = processes::args_and_env(&pid);
        assert!(!seen.is_empty() && !seen.contains(MARKER), "{seen}");
    }
    assert!(!format!("{events:?}").contains(MARKER));
    assert_eq!(rig.stage.files_with(MARKER), Vec::<String>::new());
    // The worst moment to end, because nothing tidies up.
    processes::kill(&rig.agent_process());
    session.control.close().await.unwrap();
    assert_eq!(rig.stage.files_with(MARKER), Vec::<String>::new());
    // The search finds what is there.
    assert_eq!(rig.stage.files_with(OWN_KEY), ["home/.codex/auth.json"]);

    // Codex passes on what the provider says, and keeps it in its own files.
    let mut launch = rig.launch();
    launch.provider_key = Some(byok_runtime::ProviderKey::new(MARKER.into()));
    let mut session = rig.open(launch).await.unwrap();
    let (_, end) = ask(&mut session, "[[quote]]").await;
    let TurnEnd::Failed { message, .. } = end else {
        panic!("{end:?}");
    };
    assert!(message.contains("provided: [redacted]."), "{message}");
    session.control.close().await.unwrap();
    let found = rig.stage.files_with(MARKER);
    let of_codex = |file: &String| file.starts_with("home/.codex/");
    assert!(found.iter().all(of_codex), "{found:?}");
}

/// Claude Code does not tell whether it reached the server.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real Codex in BYOK_TEST_CODEX"]
async fn a_server_of_the_host_that_is_not_there_refuses_the_session() {
    let rig = Rig::new(&CODEX);
    let mut launch = rig.launch();
    launch.mcp_servers = vec![McpServer {
        name: "host".into(),
        url: rig.model.url("nothing"),
    }];
    let refused = rig.open(launch).await.unwrap_err();
    assert!(
        matches!(&refused, OpenError::Failed(reason) if reason.contains("MCP server host")),
        "{refused}"
    );
}
