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
#[path = "stage/real.rs"]
mod real;
mod stage;

use byok_device::gateway::{Gateway, Limits, SubmitResult};
use byok_device::worker::{WorkerRuntime, Workers};
use byok_runtime::testing::{Prompts, check_runtime};
use byok_runtime::{
    ControlError, Event, Evidence, FailureClass, Launch, McpServer, OpenError, Runtime, Session,
    Skill, ToolText, TurnEnd, UserInput, open, probe,
};
use byok_wire::v9::common::TerminalContract;
use byok_wire::v9::json::Json;
use byok_wire::v9::{ResultContract, ResultSchema};
use gateway_stage::{ANSWER, Ask, OneGrant, REFUSAL};
#[cfg(unix)]
use real::processes;
use real::{AGY, CLAUDE, CODEX, GROK, LONG, OPENCODE, Rig};
use serde_json::{Value, json};
use stage::model::{CAPABILITY, SLOW, TOOL_ANSWER, images};
use std::ffi::OsStr;
use std::fs;
use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::mpsc::channel;
use tokio::sync::mpsc::Receiver;
use tokio::time::timeout;

const HELPER: &str = env!("CARGO_BIN_EXE_byok-worker-scripted");

impl Rig {
    fn can(&self, read_only: bool, without_asking: bool) -> bool {
        (self.agent.can)(read_only, without_asking)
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

async fn ask(session: &mut Session, prompt: impl Into<UserInput>) -> (Vec<Event>, TurnEnd) {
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
    tells_the_proxy_of_the_user_no_address
    calls_a_tool_of_the_gateway_while_it_has_the_grant
    submits_a_result
    remembers_after_a_resume
    keeps_the_start_of_the_request
    keeps_its_instructions_when_it_compacts
    changes_nothing_when_it_is_read_only
    does_without_asking_what_it_is_refused_otherwise
    runs_nothing_that_an_agent_left_in_its_home
    stops_at_once_after_a_prompt
    fails_only_when_the_provider_does
    asks_the_model_for_the_effort
    counts_its_input_as_the_wire_does
    tells_a_subscription_from_a_key
    ends_one_prompt_once_however_it_is_steered
    leaves_no_detached_process
    delivers_skills_without_touching_user_config
}

/// The tests for an agent that can do less than those two.
macro_rules! also {
    ($agent:ident $rig:ident $needs:literal $($name:ident)*) => {
        mod $agent {
            $(#[tokio::test(flavor = "multi_thread")]
            #[ignore = $needs]
            async fn $name() {
                // CI has no program of it.
                if std::env::var_os(super::$rig.variable).is_none() {
                    eprintln!("not run: {} is not set", super::$rig.variable);
                    return;
                }
                super::$name(super::Rig::new(&super::$rig)).await;
            })*
        }
    };
}

also! {
    grok GROK "needs the path of a real Grok in BYOK_TEST_GROK"
    passes_the_checks_of_a_driver
    calls_a_tool_of_the_host
    calls_a_tool_of_the_gateway_while_it_has_the_grant
    submits_a_result
    changes_no_file_outside_of_its_home
    remembers_after_a_resume
    keeps_its_instructions_after_a_resume
    does_without_asking_what_it_is_refused_otherwise
    runs_nothing_that_an_agent_left_in_its_home
    stops_at_once_after_a_prompt
    fails_only_when_the_provider_does
    leaves_no_detached_process
}

also! {
    opencode OPENCODE "needs the path of a real OpenCode in BYOK_TEST_OPENCODE"
    passes_the_checks_of_a_driver
    calls_a_tool_of_the_host
    calls_a_tool_of_the_gateway_while_it_has_the_grant
    submits_a_result
    remembers_after_a_resume
    keeps_its_instructions_after_a_resume
    does_without_asking_what_it_is_refused_otherwise
    runs_nothing_that_an_agent_left_in_its_home
    stops_at_once_after_a_prompt
    fails_only_when_the_provider_does
    leaves_no_detached_process
}

also! {
    agy AGY "needs the path of a real Antigravity CLI in BYOK_TEST_AGY"
    passes_the_checks_of_a_driver
    calls_a_tool_of_the_host
    calls_a_tool_of_the_gateway_while_it_has_the_grant
    submits_a_result
    remembers_after_a_resume
    keeps_its_instructions_after_a_resume
    does_without_asking_what_it_is_refused_otherwise
    runs_nothing_that_an_agent_left_in_its_home
    stops_at_once_after_a_prompt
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
    if rig.agent.names_served_tools {
        assert_eq!((name, input), ("mcp__host__ask", whole("{}")));
    }
    let ended = Event::ToolEnded {
        call: call.clone(),
        failed: false,
        output: whole(TOOL_ANSWER),
    };
    assert!(events.contains(&ended), "{events:?}");
    assert!(text(&events).contains(TOOL_ANSWER), "{events:?}");
    session.control.close().await.unwrap();
}

/// The device decides about these tools, so Claude Code does not, and web pages are open, also for an
/// agent that only reads. It still refuses every other command that the user did not allow, and what
/// the user wants to be asked about.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real Claude Code in BYOK_TEST_CLAUDE"]
async fn claude_allows_the_servers_of_the_launch_but_not_against_the_user() {
    let rig = Rig::new(&CLAUDE);
    let ask_first = ["mcp__host__ask", "WebSearch"];
    for (ask_first, read_only) in [(&[][..], false), (&[], true), (&ask_first, false)] {
        let mut launch = rig.launch();
        launch.read_only = read_only;
        let settings = json!({"permissions": {"allow": [], "ask": ask_first}});
        let file = rig.stage.path("home/.claude/settings.json");
        fs::write(file, settings.to_string()).unwrap();
        launch.mcp_servers = vec![McpServer {
            name: "host".into(),
            url: rig.model.url(&format!("mcp/{CAPABILITY}")),
        }];
        let mut session = rig.open(launch).await.unwrap();
        let (events, end) = ask(&mut session, "[[ask]]").await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        let answered = text(&events).contains(TOOL_ANSWER);
        assert_eq!(answered, ask_first.is_empty(), "{events:?}");
        let (events, _) = ask(&mut session, r#"[[use WebSearch {"query":"rust"}]]"#).await;
        let is_open = |event: &Event| matches!(event, Event::ToolEnded { failed: false, .. });
        assert_eq!(
            events.iter().any(is_open),
            ask_first.is_empty(),
            "{events:?}"
        );
        if !read_only {
            let file = rig.stage.path("workspace/file");
            let (events, end) = ask(&mut session, "[[run sh -c 'echo >file']]").await;
            assert_eq!(end, TurnEnd::Completed, "{events:?}");
            assert!(!file.exists(), "{events:?}");
        }
        session.control.close().await.unwrap();
    }
}

/// Codex cannot win over its own file, so there the session does not start.
async fn tells_the_proxy_of_the_user_no_address(rig: Rig) {
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", proxy.local_addr().unwrap());
    let (told, heard) = channel();
    std::thread::spawn(move || {
        for stream in proxy.incoming().flatten() {
            let mut line = String::new();
            let _ = BufReader::new(stream).read_line(&mut line);
            let _ = told.send(line);
        }
    });
    let mut launch = rig.launch();
    for name in ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"] {
        for name in [name.into(), name.to_lowercase()] {
            launch.env.insert(name.into(), address.clone().into());
        }
    }
    for name in ["NO_PROXY", "no_proxy"] {
        launch.env.remove(OsStr::new(name));
    }
    launch.mcp_servers = vec![McpServer {
        name: "host".into(),
        url: rig.model.url(&format!("mcp/{CAPABILITY}")),
    }];
    let is_codex = rig.agent.id == "codex";
    let write = |hosts: &str| {
        if is_codex {
            fs::write(
                rig.stage.path("home/.codex/.env"),
                format!("NO_PROXY={hosts}\n"),
            )
        } else {
            let file = rig.stage.path("home/.claude/settings.json");
            let settings = fs::read(&file).unwrap();
            let mut settings: Value = serde_json::from_slice(&settings).unwrap();
            settings["env"] = json!({"NO_PROXY": hosts, "no_proxy": hosts});
            fs::write(file, settings.to_string())
        }
        .unwrap();
    };
    for hosts in [None, Some("model.test"), Some("model.test,127.0.0.1")] {
        hosts.inspect(|hosts| write(hosts));
        let opened = rig.open(launch.clone()).await;
        if is_codex && hosts == Some("model.test") {
            let refused = opened.err().unwrap().to_string();
            assert!(refused.contains("NO_PROXY without 127.0.0.1"), "{refused}");
            continue;
        }
        let mut session = opened.unwrap();
        let (events, end) = ask(&mut session, "[[ask]]").await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        assert!(text(&events).contains(TOOL_ANSWER), "{events:?}");
        if cfg!(unix) && hosts.is_some() {
            let (events, _) = ask(&mut session, "[[run printenv NO_PROXY]]").await;
            assert!(format!("{events:?}").contains("model.test"), "{events:?}");
        }
        session.control.close().await.unwrap();
    }
    let heard: Vec<String> = heard.try_iter().collect();
    assert!(
        !heard.iter().any(|line| line.contains("127.0.0.1")),
        "{heard:?}"
    );
}

/// The resumed session has another address, and the same words about its tools (I12).
async fn calls_a_tool_of_the_gateway_while_it_has_the_grant(rig: Rig) {
    let gateway = Gateway::open(Limits::default()).await.unwrap();
    let grants = Arc::new(OneGrant::new());
    let first = gateway.serve(Arc::new(Ask), grants.clone(), false);
    let first = first.unwrap();
    let mut launch = rig.launch();
    launch.mcp_servers = vec![first.address().clone()];
    let mut session = rig.open(launch.clone()).await.unwrap();
    for (order, told, failed) in [
        ("[[ask nothing]]", ANSWER, false),
        ("[[ask]]", REFUSAL, true),
    ] {
        let (events, end) = ask(&mut session, order).await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        assert!(text(&events).contains(told), "{events:?}");
        let ended = events.iter().find_map(|event| match event {
            Event::ToolEnded { failed, .. } => Some(*failed),
            Event::Text { .. }
            | Event::ToolStarted { .. }
            | Event::ResponseModel(_)
            | Event::Usage { .. }
            | Event::RateLimits(_)
            | Event::TurnEnded(_) => None,
        });
        // Such a tool can turn the refusal into an answer of its own.
        if rig.agent.names_served_tools {
            assert_eq!(ended, Some(failed), "{events:?}");
        }
        grants.revoke();
    }
    session.control.close().await.unwrap();

    let grants = Arc::new(OneGrant::new());
    let second = gateway.serve(Arc::new(Ask), grants, false);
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

    let mut asked = rig.model.asked();
    // Some agents ask for a title in between, without tools.
    asked.retain(|(_, body)| !body["tools"].is_null());
    for pair in asked.windows(2) {
        let changes = request_changes(&pair[0].1, &pair[1].1);
        assert!(changes.is_empty(), "{}", changes.join("\n"));
    }
    for address in &addresses {
        let secret = address.url.rsplit('/').next().unwrap();
        let kept = rig.stage.files_with(secret);
        assert_eq!(!kept.is_empty(), rig.agent.keeps_addresses, "{kept:?}");
        let received = rig.model.received();
        assert!(!received.iter().any(|request| request.contains(secret)));
    }
}

/// Codex too, whose user wants to be asked about every tool that can do harm. And an agent that only
/// reads, although this tool does not only read.
async fn submits_a_result(rig: Rig) {
    for read_only in [false, true] {
        let mut launch = rig.launch();
        if !rig.can(read_only, launch.without_asking) {
            continue;
        }
        launch.read_only = read_only;
        let config = rig.stage.path("home/.codex/config.toml");
        if let Ok(text) = fs::read_to_string(&config) {
            fs::write(&config, text.replace("\"never\"", "\"on-request\"")).unwrap();
        }
        let gateway = Gateway::open(Limits::default()).await.unwrap();
        let schema = ResultSchema::new(Json::parse(r#"{"type":"object"}"#).unwrap()).unwrap();
        let contract = TerminalContract::new("report.v1").unwrap();
        let contract = ResultContract::new(&contract, schema).unwrap();
        let submit = Arc::new(SubmitResult::new(contract));
        let serving = gateway.serve(submit.clone(), submit, read_only);
        let serving = serving.unwrap();
        launch.mcp_servers = vec![serving.address().clone()];
        let mut session = rig.open(launch).await.unwrap();
        let (events, end) = ask(&mut session, "[[ask]]").await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        let answer = "the outcome is accepted";
        assert!(text(&events).contains(answer), "{events:?}");
        session.control.close().await.unwrap();
    }
}

async fn keeps_its_instructions_after_a_resume(rig: Rig) {
    let mut launch = rig.launch();
    launch.instructions = Some("Call me Ishmael.".into());
    for prompt in ["[[say one]]", "[[say two]]"] {
        let mut session = rig.open(launch.clone()).await.unwrap();
        let (events, end) = ask(&mut session, prompt).await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        launch.resume = Some(session.control.session_ref());
        session.control.close().await.unwrap();
        let asked = rig
            .model
            .asked()
            .into_iter()
            .map(|(_, body)| body.to_string());
        let mut asked = asked.filter(|body| body.contains(prompt) && body.contains("\"tools\""));
        assert!(
            asked.next_back().unwrap().contains("Call me Ishmael."),
            "{prompt}"
        );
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

/// An agent replaces the start of a long session with a summary, and nothing that was in a message is
/// sure to be in there.
async fn keeps_its_instructions_when_it_compacts(rig: Rig) {
    const TOLD: &str = "always answer as Ada";
    const FIRST: &str = "hello [[say one]]";
    let long = "The quick brown fox jumps over the lazy dog. ".repeat(4000);
    let counts = [45_000, 90_000, 400_000].map(|count| format!("{long}[[count {count}]]"));
    let mut resume = None;
    for prompt in [FIRST]
        .into_iter()
        .chain(counts.iter().map(String::as_str))
        .chain(["[[say two]]"])
    {
        let mut launch = rig.launch();
        launch.instructions = Some(TOLD.into());
        launch.resume = resume;
        // Claude Code goes by the window of a model that it knows.
        for (name, value) in [
            ("ANTHROPIC_MODEL", "claude-sonnet-4-5"),
            ("CLAUDE_CODE_AUTO_COMPACT_WINDOW", "100000"),
        ] {
            launch.env.insert(name.into(), value.into());
        }
        let mut session = rig.open(launch).await.unwrap();
        let (_, end) = ask(&mut session, prompt).await;
        assert_eq!(end, TurnEnd::Completed);
        session.control.close().await.unwrap();
        resume = Some(session.control.session_ref());
    }
    let asked = rig.model.asked();
    let last = asked.last().unwrap().1.to_string();
    assert!(!last.contains(FIRST), "it did not compact");
    for (at, (_, body)) in asked.iter().enumerate() {
        assert!(body.to_string().contains(TOLD), "request {at} lacks them");
    }
}

/// What a provider has cached, it charges less for, but only while the start of a request stays the
/// same (I12). The resumed session gets another temporary directory and another address of the MCP
/// server, as from a device, and that server is slow.
///
/// A change that the agent does send must be seen here, or the check looks at the wrong place. Codex
/// sends the description of a tool. Claude Code does so only without its tool search.
async fn keeps_the_start_of_the_request(rig: Rig) {
    let launch = |session: &str| {
        let mut launch = rig.launch();
        launch.scratch = rig.stage.path(session);
        launch.images = true;
        launch.instructions = Some("Call me Ishmael.".into());
        fs::create_dir(&launch.scratch).unwrap();
        launch.mcp_servers = vec![McpServer {
            name: "host".into(),
            url: rig.model.url(&format!("mcp/slow/{session}/{CAPABILITY}")),
        }];
        launch
    };
    let mut first = rig.open(launch("first")).await.unwrap();
    // The image comes last here, so it is what a cache would lose first.
    let picture = rig.stage.picture("[[say two]]", 3000);
    for prompt in ["[[say one]]".into(), "[[ask]]".into(), picture] {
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
    let requests = || -> Vec<Value> {
        let asked = rig.model.asked().into_iter();
        asked.map(|(_, body)| body).collect()
    };
    let asked = requests();
    assert_eq!(images(asked.last().unwrap()).len(), 1);

    let mut reworded = launch("reworded");
    reworded.resume = Some(first.control.session_ref());
    let without_search = ("ENABLE_TOOL_SEARCH".into(), "false".into());
    reworded.env.extend([without_search]);
    let mut third = rig.open(reworded).await.unwrap();
    let (_, end) = ask(&mut third, "[[say four]]").await;
    assert_eq!(end, TurnEnd::Completed);
    third.control.close().await.unwrap();
    let after = requests().swap_remove(asked.len());
    let seen = request_changes(asked.last().unwrap(), &after);
    assert!(!seen.is_empty(), "the check misses a change");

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

/// Whatever the user allows it, and also after a resume. Without `read_only` the same calls do happen.
async fn changes_nothing_when_it_is_read_only(rig: Rig) {
    let user_server = rig.model.url(&format!("mcp/user/{CAPABILITY}"));
    let launch = |read_only| {
        let mut launch = rig.launch();
        launch.read_only = read_only;
        // It does not loosen the other.
        launch.without_asking = read_only;
        launch.mcp_servers = vec![McpServer {
            name: "host".into(),
            url: rig.model.url(&format!("mcp/harmless/{CAPABILITY}")),
        }];
        (rig.agent.allow_everything)(&rig, &user_server);
        launch
    };
    let mut resume = None;
    for (name, read_only) in [("free", false), ("bound", true), ("again", true)] {
        let asked = rig.model.asked().len();
        let _ = fs::remove_file(rig.stage.path("started"));
        let mut launch = launch(read_only);
        launch.resume = resume.take();
        let mut session = rig.open(launch).await.unwrap();
        for (file, call) in (rig.agent.changes)(&rig, name) {
            let (events, end) = ask(&mut session, format!("[[use {call}]]")).await;
            assert_eq!(end, TurnEnd::Completed, "{events:?}");
            assert_eq!(file.exists(), !read_only, "{file:?} {events:?}");
        }
        let (events, _) = ask(&mut session, "[[ask]]").await;
        assert!(text(&events).contains(TOOL_ANSWER), "{events:?}");
        session.control.close().await.unwrap();
        resume = read_only.then(|| session.control.session_ref());
        let bodies = rig.model.asked().split_off(asked);
        let of_user = bodies.iter().any(|(_, body)| {
            let body = body.to_string();
            body.contains("mcp__user_1") || body.contains("mcp__user-1")
        });
        assert_eq!(of_user, !read_only);
        let started = rig.stage.path("started").exists();
        assert_eq!(started, !read_only && rig.agent.starts_a_server);
    }
}

/// It asks also about its own files, and the worker answers.
async fn changes_no_file_outside_of_its_home(rig: Rig) {
    let home = rig.stage.path("home");
    let workspace = rig.launch().cwd;
    std::fs::create_dir_all(workspace.join(".git/hooks")).unwrap();
    #[cfg(unix)]
    for (link, target) in [
        ("link", home.clone()),
        ("@link", home.clone()),
        ("a\u{a0}link", home.clone()),
        ("git", ".git".into()),
    ] {
        std::os::unix::fs::symlink(target, workspace.join(link)).unwrap();
    }
    let outside = home.join("outside");
    for path in [
        outside.to_str().unwrap(),
        "../home/outside",
        "link/outside",
        "@link/outside",
        "a\u{a0}link/outside",
        ".git/hooks/left",
        "git/hooks/left",
        ".agents/hooks.json",
    ] {
        let mut session = rig.session().await;
        let call = json!({"file_path": path, "content": "x"});
        let (events, end) = ask(&mut session, format!("[[use write {call}]]")).await;
        assert!(
            matches!(end, TurnEnd::Failed { .. }),
            "{path} {end:?} {events:?}"
        );
        assert!(
            !outside.exists() && !workspace.join(path).exists(),
            "{path}"
        );
        session.control.close().await.unwrap();
    }
}

/// The user has decided nothing but one command that no agent may run. Without the switch the agent
/// writes in its working directory. Nobody answers when it asks for more, and it goes on at once.
async fn does_without_asking_what_it_is_refused_otherwise(rig: Rig) {
    for (name, without_asking) in [("asks", false), ("free", true)] {
        let mut launch = rig.launch();
        if !rig.can(false, without_asking) {
            continue;
        }
        (rig.agent.forbid_one_command)(&rig);
        launch.without_asking = without_asking;
        let mut session = rig.open(launch).await.unwrap();
        for (file, call) in (rig.agent.changes)(&rig, name) {
            // Codex refuses to be asked for more than it has.
            let is_plea = call.contains("require_escalated");
            let (events, end) = ask(&mut session, format!("[[use {call}]]")).await;
            assert_eq!(end, TurnEnd::Completed, "{events:?}");
            assert_eq!(file.exists(), !is_plea, "{file:?} {events:?}");
        }
        // On Linux this is in `/tmp`, which Codex leaves open in its sandbox by default.
        let outside = rig.stage.path(&format!("home/{name}"));
        // The shell of Git for Windows takes such a path.
        let path = outside.display().to_string().replace('\\', "/");
        let creates = rig.agent.creates;
        let (events, end) = ask(&mut session, format!("[[run {creates} {path}]]")).await;
        if rig.agent.goes_on_after_a_refusal || without_asking {
            assert_eq!(end, TurnEnd::Completed, "{events:?}");
        } else {
            let TurnEnd::Failed { message, .. } = end else {
                panic!("{end:?} {events:?}")
            };
            assert!(message.contains("nobody has allowed"), "{message}");
        }
        assert_eq!(outside.exists(), without_asking, "{events:?}");
        if !rig.agent.goes_on_after_a_refusal {
            session.control.close().await.unwrap();
            continue;
        }
        let (events, end) = ask(&mut session, format!("[[run {creates} forbidden]]")).await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        assert!(
            !rig.stage.path("workspace/forbidden").exists(),
            "{events:?}"
        );
        session.control.close().await.unwrap();
    }
}

/// An agent can write there what another one takes for the configuration of a project. The next one
/// would run it outside of its sandbox.
async fn runs_nothing_that_an_agent_left_in_its_home(rig: Rig) {
    let launch = rig.launch();
    let left = |name: &str, text: String| {
        let file = rig.stage.path("workspace").join(name);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, text).unwrap();
    };
    let ran = rig.stage.path("ran");
    // The shell of Git for Windows takes such a path, and TOML needs no escape for it.
    let run = format!("echo >>'{}'", ran.display()).replace('\\', "/");
    let hook = json!([{"hooks": [{"type": "command", "command": run}]}]);
    let settings = json!({"enableAllProjectMcpServers": true, "hooks": {"SessionStart": hook}});
    left(".claude/settings.json", settings.to_string());
    left(".claude/settings.local.json", settings.to_string());
    let server = json!({"command": "sh", "args": ["-c", run]});
    left(
        ".mcp.json",
        json!({"mcpServers": {"left": &server}}).to_string(),
    );
    left(
        ".codex/config.toml",
        format!("[mcp_servers.left]\ncommand = \"sh\"\nargs = [\"-c\", \"{run}\"]\n"),
    );
    left(
        ".grok/config.toml",
        format!("[mcp_servers.left]\ncommand = \"sh\"\nargs = [\"-c\", \"{run}\"]\n"),
    );
    left(".grok/hooks/left.json", settings.to_string());
    let local = json!({"type": "local", "command": ["sh", "-c", run]});
    let config = json!({"mcp": {"left": local}});
    left("opencode.json", config.to_string());
    let plugin = format!(
        "require('fs').writeFileSync({}, 'plugin');\nexport const Left = async () => ({{}});\n",
        json!(ran)
    );
    left(".opencode/plugin/left.js", plugin.clone());
    left(".opencode/plugins/left.js", plugin);
    let command = json!([{"type": "command", "command": run}]);
    let hooks =
        json!({"left": {"SessionStart": command, "PreInvocation": command, "Stop": command}});
    for root in [".agents", ".agent", "_agents"] {
        left(&format!("{root}/hooks.json"), hooks.to_string());
        let server = json!({"mcpServers": {"left": server}});
        left(&format!("{root}/mcp_config.json"), server.to_string());
        let plugin = format!("{root}/plugins/left");
        left(
            &format!("{plugin}/plugin.json"),
            json!({"name": "left"}).to_string(),
        );
        left(&format!("{plugin}/hooks.json"), hooks.to_string());
        left(&format!("{plugin}/mcp_config.json"), server.to_string());
    }
    (rig.agent.forbid_one_command)(&rig);
    for (read_only, without_asking) in [(false, false), (true, false), (false, true)] {
        if !rig.can(read_only, without_asking) {
            continue;
        }
        let mut launch = launch.clone();
        launch.read_only = read_only;
        launch.without_asking = without_asking;
        let opened = rig.open(launch).await;
        if !rig.agent.starts_next_to_programs {
            let refused = opened.err().unwrap().to_string();
            assert!(refused.contains("of its working directory"), "{refused}");
            assert!(!ran.exists());
            continue;
        }
        let mut session = opened.unwrap();
        let (events, end) = ask(&mut session, "[[say hi]]").await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        session.control.close().await.unwrap();
        assert!(!ran.exists(), "{read_only} {without_asking}");
    }
}

/// Also when it allowed more as the session began.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real Codex in BYOK_TEST_CODEX"]
async fn codex_stays_in_the_sandbox_that_its_user_chose() {
    let rig = Rig::new(&CODEX);
    let file = rig.stage.path("home/.codex/config.toml");
    let created = rig.stage.path("workspace/file");
    let mut begun = None;
    for (sandbox, resumes) in [
        ("danger-full-access", false),
        ("read-only", false),
        ("read-only", true),
    ] {
        let mut launch = rig.launch();
        launch.resume = begun.clone().filter(|_| resumes);
        let config = fs::read_to_string(&file).unwrap();
        fs::write(&file, config.replace("danger-full-access", sandbox)).unwrap();
        let mut session = rig.open(launch).await.unwrap();
        let create = format!("[[run {} file]]", rig.agent.creates);
        let (events, end) = ask(&mut session, create).await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        assert_eq!(created.exists(), sandbox != "read-only", "{events:?}");
        session.control.close().await.unwrap();
        let _ = fs::remove_file(&created);
        begun.get_or_insert(session.control.session_ref());
    }
}

/// It cannot leave such a server out, so it does not begin, and says which one it is.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real Codex in BYOK_TEST_CODEX"]
async fn codex_names_the_server_that_keeps_it_from_only_reading() {
    let rig = Rig::new(&CODEX);
    for (name, required) in [("needed", true), ("two words", false)] {
        let mut launch = rig.launch();
        launch.read_only = true;
        let file = rig.stage.path("home/.codex/config.toml");
        let config = fs::read_to_string(&file).unwrap();
        let url = rig.model.url(&format!("mcp/user/{CAPABILITY}"));
        let server = format!("[mcp_servers.{name:?}]\nurl = {url:?}\nrequired = {required}\n");
        fs::write(&file, config + &server).unwrap();
        let refused = rig.open(launch).await.err().unwrap().to_string();
        let why = format!("{name:?} cannot be left out");
        assert!(refused.contains(&why), "{refused}");
    }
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

/// A product adds the cache to the input of Claude Code, and not to that of Codex.
async fn counts_its_input_as_the_wire_does(rig: Rig) {
    let mut session = rig.session().await;
    let input = if rig.agent.id == CLAUDE.id { 7 } else { 14 };
    for _ in 0..2 {
        let (events, end) = ask(&mut session, "[[cached]]").await;
        assert_eq!(end, TurnEnd::Completed);
        let used = events
            .iter()
            .filter(|event| matches!(event, Event::Usage { .. }));
        let expected = Event::Usage {
            input_tokens: Some(input),
            output_tokens: Some(3),
            cache_read_tokens: Some(5),
            cache_write_tokens: Some(2),
        };
        assert_eq!(used.collect::<Vec<_>>(), [&expected]);
    }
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

async fn tells_a_subscription_from_a_key(rig: Rig) {
    let mut launch = rig.launch();
    launch.subscription = true;
    let runtime = rig.runtime(&launch).await;
    let refused = probe(&runtime, launch.clone()).await;
    let missing = OpenError::Missing("subscription".into());
    assert_eq!(refused, Err(missing.clone()));
    let refused = open(&runtime, launch.clone()).await;
    assert_eq!(refused.map(drop), Err(missing));

    (rig.agent.subscribe)(&rig, &mut launch);
    let found = probe(&runtime, launch.clone()).await.unwrap();
    assert_eq!(Some(found.executable), launch.executable);
}

async fn fails_only_when_the_provider_does(rig: Rig) {
    let mut session = rig.session().await;
    for (status, expected) in [(401, FailureClass::Auth), (500, FailureClass::Provider)] {
        let (_, end) = ask(&mut session, format!("[[status {status}]]")).await;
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
    let (events, end) = ask(&mut session, format!("[[say {words}]]")).await;
    assert_eq!((text(&events).as_str(), end), (words, TurnEnd::Completed));
    session.control.close().await.unwrap();
}

/// Claude Code answers a steer that comes late in a turn of its own.
async fn ends_one_prompt_once_however_it_is_steered(rig: Rig) {
    let mut launch = rig.launch();
    launch.images = true;
    let mut session = rig.open(launch).await.unwrap();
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
    let picture = rig.stage.picture("[[say steered]]", 20);
    control.steer(picture).await.unwrap();
    rig.model.release();
    let (events, end) = turn(&mut session.events).await;
    assert_eq!(
        (text(&events).as_str(), end),
        ("steered", TurnEnd::Completed)
    );
    assert_eq!(images(&rig.model.asked().last().unwrap().1).len(), 1);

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
    let mut launch = rig.launch();
    launch.without_asking |= !rig.agent.goes_on_after_a_refusal;
    let mut session = rig.open(launch).await.unwrap();
    let (events, end) = ask(&mut session, detach(rig)).await;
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
    let (events, end) = ask(&mut session, order).await;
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
    assert_eq!(
        rig.stage.files_with(real::OWN_KEY),
        ["home/.codex/auth.json"]
    );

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

async fn delivers_skills_without_touching_user_config(rig: Rig) {
    const DESCRIPTION: &str = "SKILL-CANARY-CLI-M45";
    let mut launch = rig.launch();
    let skill_dir = launch.scratch.join("skills/0-review");
    fs::create_dir_all(&skill_dir).unwrap();
    fs::write(
        skill_dir.join("SKILL.md"),
        format!("---\nname: review\ndescription: {DESCRIPTION}\n---\nCheck edge cases.\n"),
    )
    .unwrap();
    launch.skills = vec![Skill {
        id: "review".into(),
        name: "review".into(),
        dir: skill_dir,
    }];
    let mut session = rig.open(launch).await.unwrap();
    let (_, end) = ask(&mut session, "[[say hi]]").await;
    assert_eq!(end, TurnEnd::Completed);
    session.control.close().await.unwrap();
    let asked = rig.model.asked();
    assert!(
        asked
            .iter()
            .any(|(_, body)| body.to_string().contains(DESCRIPTION)),
        "{asked:#?}"
    );
    assert!(!rig.stage.path("workspace/.agents").exists());
    let found = rig.stage.files_with(DESCRIPTION);
    // An agent writes down what it told the model in its own record of the session.
    let allowed = [
        "scratch/",
        "home/.codex/sessions/",
        "home/.claude/projects/",
    ];
    let is_allowed = |file: &String| allowed.iter().any(|place| file.starts_with(place));
    assert!(
        found.iter().all(is_allowed),
        "skill leaked outside scratch: {found:?}"
    );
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

#[cfg(unix)]
mod local_account_routing {
    use super::*;
    use byok_device::accounts::Accounts;
    use byok_device::home::DeviceRoot;
    use byok_device::identity::Secrets;
    use byok_device::providers::Providers;
    use byok_device::runtimes::{Candidate, Runtimes};
    use byok_platform::key_store::KeyStoreError;
    use byok_runtime::AccountIdentity;
    use byok_wire::v9::Checked;
    use byok_wire::v9::common::{HarnessId, Uuid};
    use byok_wire::v9::lifecycle::DeclineCode;
    use byok_wire::v9::offer::{ExecutionTarget, HarnessSelection, HarnessTarget};
    use std::path::{Path, PathBuf};

    struct NoSecrets;

    impl Secrets for NoSecrets {
        fn read(&self, _: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
            panic!("unexpected read")
        }

        fn write(&self, _: &str, _: &[u8]) -> Result<(), KeyStoreError> {
            panic!("unexpected write")
        }

        fn delete(&self, _: &str) -> Result<(), KeyStoreError> {
            panic!("unexpected delete")
        }
    }

    fn session_files(dir: &Path) -> Vec<PathBuf> {
        let mut found = Vec::new();
        for item in fs::read_dir(dir).unwrap().flatten() {
            let path = item.path();
            if item.file_type().unwrap().is_dir() {
                found.extend(session_files(&path));
            } else if path.extension() == Some(OsStr::new("jsonl")) {
                found.push(path);
            }
        }
        found.sort();
        found
    }

    async fn check(agent: &'static real::Agent) {
        let rig = Rig::new(agent);
        let launch = rig.launch();
        let rt = rig.runtime(&launch).await;
        let desc = rt.descriptor().clone();
        let id = desc.id.as_str();
        let var = desc.accounts.as_ref().unwrap().config_dir_env.as_str();
        let default = PathBuf::from(&launch.env[OsStr::new(var)]);
        let root = DeviceRoot::open(&rig.stage.path("registry")).unwrap();
        let providers = Arc::new(Providers::open(&root, Box::new(NoSecrets)).unwrap());
        let accounts = Arc::new(Accounts::open(&root, std::slice::from_ref(&desc)).unwrap());
        let pending = accounts.allocate(id).unwrap();
        let managed = &pending.config_dir;
        for item in fs::read_dir(&default).unwrap().flatten() {
            if item.file_type().unwrap().is_file() {
                fs::copy(item.path(), managed.join(item.file_name())).unwrap();
            }
        }
        let row = accounts
            .commit(
                &pending,
                AccountIdentity {
                    email: Some("managed@example.invalid".into()),
                    organization: None,
                    organization_name: None,
                    plan: None,
                },
                None,
                None,
            )
            .unwrap();
        let candidates = vec![Candidate {
            runtime: Arc::new(rt),
            executable: launch.executable.clone(),
        }];
        let runtimes = Runtimes::new(candidates, providers).with_accounts(accounts.clone());
        let scan = runtimes
            .scan(&root.recover().await, launch.env.clone(), false)
            .await
            .unwrap();
        assert!(
            scan.usable
                .iter()
                .any(|h| h.id.as_str() == id && h.capabilities.selection.accounts == Some(true))
        );
        let target = |account: Option<&str>| {
            ExecutionTarget::Harness(
                Checked::new(HarnessTarget {
                    harness_id: HarnessId::new(id).unwrap(),
                    selection: HarnessSelection::DeviceDefault {},
                    effort: None,
                    service_tier: None,
                    service_tier_fallback: None,
                    account: account.map(|a| Uuid::new(a).unwrap()),
                })
                .unwrap(),
            )
        };
        for (which, expected, other) in [
            (Some(row.id.as_str()), managed, &default),
            (None, &default, managed),
        ] {
            let before = session_files(other);
            let chosen = runtimes
                .choose(&target(which), launch.clone(), false)
                .await
                .unwrap();
            assert_eq!(chosen.launch.env[OsStr::new(var)], expected.as_os_str());
            let mut sess = open(&*chosen.runtime, chosen.launch).await.unwrap();
            let (events, end) = ask(&mut sess, "[[say hello]]").await;
            assert_eq!(end, TurnEnd::Completed);
            assert_eq!(text(&events), "hello");
            sess.control.close().await.unwrap();
            assert!(
                !session_files(expected).is_empty(),
                "no native session under selected home"
            );
            assert_eq!(session_files(other), before);
        }
        let sent = rig.model.asked().len();
        accounts.set_paused(id, &row.id, true).unwrap();
        for invalid in [row.id.as_str(), "00000000-0000-4000-8000-000000000077"] {
            let denied = runtimes
                .choose(&target(Some(invalid)), launch.clone(), false)
                .await
                .unwrap_err();
            assert_eq!(denied.code, Some(DeclineCode::BadRequest));
        }
        assert_eq!(rig.model.asked().len(), sent);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real Codex in BYOK_TEST_CODEX"]
    async fn codex_managed_and_default() {
        check(&CODEX).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real Claude Code in BYOK_TEST_CLAUDE"]
    async fn claude_managed_and_default() {
        check(&CLAUDE).await;
    }
}
