//! The test process is the device. Every session has a real worker, and the worker a real agent.

#![allow(clippy::unwrap_used)]

mod stage;

use async_trait::async_trait;
use byok_brain::pipe::{self, Call, Hello, PipeError, ToDevice, ToWorker};
use byok_brain::testing::check_brain;
use byok_brain::{
    Brain, ControlError, Event, Evidence, FailureClass, Launch, OpenError, Protocol, Provider,
    ProviderKey, Session, ToolCall, ToolGate, TurnEnd, UnavailableCause, Verdict, open, probe,
};
use byok_device::worker::{WorkerBrain, Workers};
use byok_platform::process_tree::{OwnedTree, ProcessTrees, Root};
use stage::{BREAK, DONE, KEEP, LEAK, LONG, PROMPTS, Stage};
use std::ffi::OsString;
use std::fs;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::Semaphore;
use tokio::sync::mpsc::Receiver;
use tokio::time::timeout;

const PROGRAM: &str = env!("CARGO_BIN_EXE_byok-worker-scripted");
const MARKER: &str = "sk-marker-7f3a";

fn stage() -> (TempDir, Stage) {
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(directory.path().to_owned());
    (directory, stage)
}

async fn brain(stage: &Stage, launch: &Launch) -> Result<WorkerBrain, OpenError> {
    let workers = Workers::open(PROGRAM.into(), &stage.path("records")).unwrap();
    let mut brains = workers.brains(launch.env.clone()).await?;
    assert_eq!(brains.len(), 1);
    Ok(brains.remove(0))
}

async fn session(stage: &Stage, launch: Launch) -> Session {
    let brain = brain(stage, &launch).await.unwrap();
    open(&brain, launch).await.unwrap()
}

async fn next(events: &mut Receiver<Event>) -> Option<Event> {
    timeout(LONG, events.recv())
        .await
        .expect("the events went silent")
}

/// Everything until the channel ends.
async fn rest(events: &mut Receiver<Event>) -> Vec<Event> {
    let mut rest = Vec::new();
    while let Some(event) = next(events).await {
        rest.push(event);
    }
    rest
}

/// The one end of a turn that is the last event, when it failed.
fn failure(events: &[Event]) -> &str {
    let ends = events.iter().filter(|e| matches!(e, Event::TurnEnded(_)));
    assert_eq!(ends.count(), 1, "{events:?}");
    match events.last() {
        Some(Event::TurnEnded(TurnEnd::Failed {
            message,
            evidence: Evidence::Structured,
            class: FailureClass::BrainExited,
        })) => message,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_worker_process_passes_the_checks_of_a_driver() {
    let (_directory, stage) = stage();
    let launch = stage.launch();
    let brain = brain(&stage, &launch).await.unwrap();
    assert_eq!(brain.descriptor(), &stage::descriptor());
    check_brain(&brain, launch, PROMPTS).await;
    stage.assert_gone();
}

/// The scripted agent gets the environment of its worker.
#[tokio::test]
async fn a_worker_gets_the_environment_of_the_launch_but_no_settings_of_its_library() {
    let (_directory, stage) = stage();
    let mut launch = stage.launch();
    launch.env.insert("OAR_CODEX_BIN".into(), "other".into());
    launch.env.insert("USER_SETTING".into(), "kept".into());
    let scratch = launch.scratch.clone();
    session(&stage, launch).await.control.close().await.unwrap();
    let env = fs::read_to_string(stage.path("worker.env")).unwrap();
    assert!(
        env.contains("USER_SETTING") && !env.contains("OAR_"),
        "{env}"
    );
    assert!(env.contains(&format!("\"TMPDIR\"={scratch:?}")), "{env}");
}

#[tokio::test]
async fn an_image_needs_a_model_that_sees_it() {
    let (_directory, stage) = stage();
    let picture = stage.picture("hello", 2);
    for images in [false, true] {
        let launch = Launch {
            images,
            ..stage.launch()
        };
        let session = session(&stage, launch).await;
        let taken = session.control.prompt(picture.clone()).await;
        let expected = if images {
            Ok(())
        } else {
            Err(ControlError::Unsupported)
        };
        assert_eq!(taken, expected);
        session.control.close().await.unwrap();
    }
}

/// The program that ships, without any agent on the machine.
#[tokio::test]
async fn an_agent_that_cannot_run_is_not_available() {
    let (_directory, stage) = stage();
    let workers = Workers::open(
        env!("CARGO_BIN_EXE_byok-worker").into(),
        &stage.path("records"),
    );
    let mut launch = stage.launch();
    for name in ["HOME", "USERPROFILE"] {
        launch.env.insert(name.into(), stage.path("tmp").into());
    }
    let brains = workers.unwrap().brains(launch.env.clone()).await.unwrap();
    assert_eq!(brains.len(), 9);
    for brain in &brains {
        let descriptor = brain.descriptor();
        launch.without_asking = descriptor.only_without_asking;
        launch.provider = descriptor.provider.then(|| Provider {
            protocol: Protocol::AnthropicMessages,
            vendor: None,
            plan: None,
            base_url: "http://127.0.0.1:1".into(),
            model: "m".into(),
            context_tokens: 2,
            output_tokens: 1,
            cache_retention: None,
            allow_lan_http: false,
            ca_cert_path: None,
            temperature: None,
            headers: std::collections::BTreeMap::new(),
        });
        // Only a probe searches.
        let refused = open(brain, launch.clone()).await.map(drop);
        assert_eq!(refused, Err(OpenError::Missing("executable".into())));
        let other = std::env::current_exe().unwrap();
        for (executable, is_there) in [(stage.path("nothing"), false), (other, true)] {
            let launch = Launch {
                executable: Some(executable),
                ..launch.clone()
            };
            let found = probe(brain, launch.clone()).await.map(drop);
            let refused = open(brain, launch).await.map(drop);
            assert_eq!(found, refused);
            let Err(OpenError::Unavailable(why)) = refused else {
                panic!("{refused:?}");
            };
            let is_absent = why.cause == UnavailableCause::NotInstalled;
            assert_eq!(is_absent, !is_there, "{why}");
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_probe_finds_the_agent_and_its_subscription() {
    use std::os::unix::fs::symlink;
    const AGENT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/stage/agent.sh");
    let (_directory, stage) = stage();
    let mut launch = stage.launch();
    let bin = stage.path("bin");
    fs::create_dir(&bin).unwrap();
    let path = format!("{}:/usr/bin:/bin", bin.display());
    launch.env.insert("PATH".into(), path.into());
    launch
        .env
        .insert("HOME".into(), stage.path("workspace").into());
    let program = env!("CARGO_BIN_EXE_byok-worker").into();
    let workers = Workers::open(program, &stage.path("records")).unwrap();
    let brains = workers.brains(launch.env.clone()).await.unwrap();

    let unknown = |found: Result<byok_brain::Found, OpenError>| match found {
        Err(OpenError::Unavailable(why)) => why.cause == UnavailableCause::Unrecognized,
        _ => false,
    };
    for (id, version, plan, others, silent) in [
        (
            "codex",
            "codex-cli 0.180.0",
            r#"{"id":1,"result":{"account":{"type":"chatgpt"},"requiresOpenaiAuth":true}}"#,
            [
                r#"{"id":1,"result":{"account":{"type":"apiKey"},"requiresOpenaiAuth":true}}"#,
                // The configuration names another service.
                r#"{"id":1,"result":{"account":{"type":"chatgpt"},"requiresOpenaiAuth":false}}"#,
            ],
            r#"{"id":1,"error":{"code":-32603,"message":"workspace routing discovery failed"}}"#,
        ),
        (
            "claude",
            "2.1.353 (Claude Code)",
            r#"{"loggedIn":true,"authMethod":"claude.ai","apiProvider":"firstParty"}"#,
            [
                r#"{"loggedIn":false,"authMethod":"none","apiProvider":"firstParty"}"#,
                // A key goes first.
                r#"{"loggedIn":true,"authMethod":"claude.ai","apiKeySource":"ANTHROPIC_API_KEY"}"#,
            ],
            "error: unknown command",
        ),
    ] {
        let of_agent = |brain: &&WorkerBrain| brain.descriptor().id.as_str() == id;
        let brain = brains.iter().find(of_agent).unwrap();
        let program = bin.join(id);
        symlink(AGENT, &program).unwrap();
        fs::write(bin.join("version"), version).unwrap();
        let found = probe(brain, launch.clone()).await.unwrap();
        assert_eq!(found.executable, program);
        assert!(version.contains(&found.version.unwrap()));

        let subscription = Launch {
            subscription: true,
            ..launch.clone()
        };
        let account = bin.join("account");
        fs::write(&account, plan).unwrap();
        assert!(probe(brain, subscription.clone()).await.is_ok());
        for other in others {
            fs::write(&account, other).unwrap();
            let refused = probe(brain, subscription.clone()).await;
            let missing = OpenError::Missing("subscription".into());
            assert_eq!(refused, Err(missing), "{other}");
        }
        fs::write(&account, silent).unwrap();
        assert!(unknown(probe(brain, subscription).await), "{silent}");

        fs::write(bin.join("version"), version.replace(['1', '2'], "0")).unwrap();
        let old = Launch {
            executable: Some(program),
            ..launch.clone()
        };
        let Err(OpenError::Unavailable(why)) = probe(brain, old).await else {
            panic!("an old agent was accepted");
        };
        assert_eq!(why.cause, UnavailableCause::TooOld, "{why}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn grok_build_reports_login_separately_from_subscription_and_model_availability() {
    use byok_brain::AccountStatus;
    use std::os::unix::fs::symlink;
    let (_directory, stage) = stage();
    let bin = stage.path("bin");
    fs::create_dir(&bin).unwrap();
    symlink(
        concat!(env!("CARGO_MANIFEST_DIR"), "/tests/stage/agent.sh"),
        bin.join("grok"),
    )
    .unwrap();
    fs::write(bin.join("version"), "grok 1.0.122").unwrap();
    let mut launch = stage.launch();
    launch
        .env
        .insert("HOME".into(), stage.path("workspace").into());
    launch.env.insert(
        "PATH".into(),
        format!("{}:/usr/bin:/bin", bin.display()).into(),
    );
    launch.executable = Some(bin.join("grok"));
    let workers = Workers::open(
        env!("CARGO_BIN_EXE_byok-worker").into(),
        &stage.path("records"),
    )
    .unwrap();
    let grok = workers
        .brains(launch.env.clone())
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.descriptor().id.as_str() == "grok")
        .unwrap();
    let response = bin.join("account");
    fs::write(
        &response,
        "You are logged in with grok.com.\n\nDefault model: grok-4.7",
    )
    .unwrap();
    assert!(matches!(
        grok.account_status(launch.clone()).await.unwrap(),
        AccountStatus::SignedIn {
            subscription: false,
            identity: None
        }
    ));
    fs::write(
        &response,
        "You are not authenticated.\n\nDefault model: grok-4.6",
    )
    .unwrap();
    assert!(matches!(
        grok.account_status(launch.clone()).await.unwrap(),
        AccountStatus::SignedOut { .. }
    ));
    fs::write(&response, "Default model: grok-4.7").unwrap();
    assert!(matches!(
        grok.account_status(launch).await.unwrap(),
        AccountStatus::Unknown { .. }
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn an_agent_lists_the_models_that_a_launch_can_name() {
    use std::os::unix::fs::symlink;
    let (_directory, stage) = stage();
    let bin = stage.path("bin");
    fs::create_dir(&bin).unwrap();
    let agent = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/stage/agent.sh");
    symlink(agent, bin.join("codex")).unwrap();
    fs::write(bin.join("version"), "codex-cli 0.180.0").unwrap();
    fs::write(
        bin.join("models"),
        r#"{"data":[{"model":"m-large","displayName":"M Large"},{"model":"m-old","hidden":true},{"model":"m-small"}]}"#,
    )
    .unwrap();
    let mut launch = stage.launch();
    let path = format!("{}:/usr/bin:/bin", bin.display());
    launch.env.insert("PATH".into(), path.into());
    let home = stage.path("workspace");
    launch.env.insert("HOME".into(), home.into());
    launch.executable = Some(bin.join("codex"));
    let program = env!("CARGO_BIN_EXE_byok-worker").into();
    let workers = Workers::open(program, &stage.path("records")).unwrap();
    let brains = workers.brains(launch.env.clone()).await.unwrap();
    let mut brains = brains.into_iter();
    let codex = brains.find(|r| r.descriptor().id.as_str() == "codex");
    let models = codex.unwrap().models(launch).await.unwrap();
    let models: Vec<_> = models.into_iter().map(|m| (m.id, m.name)).collect();
    let expected = [
        ("m-large".to_owned(), Some("M Large".to_owned())),
        ("m-small".to_owned(), None),
    ];
    assert_eq!(models, expected);
}

// --- The key ------------------------------------------------------------------------------------

/// The agent writes the key down backwards, so that the search does not find it.
fn assert_agent_has_the_key(stage: &Stage) {
    let backwards: String = MARKER.chars().rev().collect();
    let got = fs::read_to_string(stage.path("agent.got")).unwrap();
    assert_eq!(got, backwards);
}

/// Speaks the protocol itself, to see the stderr that a device throws away.
async fn leaks_of_a_session(more_env: &[(OsString, OsString)]) -> (Vec<String>, Stage, TempDir) {
    let (directory, stage) = stage();
    let mut launch = stage.launch();
    launch.env.extend(more_env.iter().cloned());
    let expected = launch.env.clone();

    let mut worker = RawWorker::start(&stage, &launch).await;
    worker.greet().await;
    worker.launch(&stage, true, false).await;
    worker.prompt("hello").await;
    while !matches!(worker.next().await, ToDevice::Event(Event::Text { .. })) {}
    let mut env: Vec<String> = expected
        .iter()
        .map(|(name, value)| format!("{name:?}={value:?}"))
        .collect();
    env.sort();
    for actor in ["worker", "agent"] {
        let seen = fs::read_to_string(stage.path(&format!("{actor}.env"))).unwrap();
        assert_eq!(seen, env.join("\n"), "{actor}");
    }
    let mut early = stage.files_with(MARKER);

    let mut stderr = Vec::new();
    drop(worker.stdin);
    worker.stderr.read_to_end(&mut stderr).await.unwrap();
    fs::write(stage.path("stderr"), &stderr).unwrap();
    assert!(!stderr.is_empty());
    stage.until_gone();
    early.extend(stage.files_with(MARKER));
    early.sort();
    early.dedup();
    (early, stage, directory)
}

#[tokio::test]
async fn the_key_reaches_the_agent_and_nothing_else() {
    let (found, stage, _directory) = leaks_of_a_session(&[]).await;
    assert_agent_has_the_key(&stage);
    assert_eq!(found, Vec::<String>::new());

    let (found, ..) = leaks_of_a_session(&[(LEAK.into(), MARKER.into())]).await;
    assert_eq!(
        found,
        [
            "agent.args",
            "agent.env",
            "scratch/leak",
            "stderr",
            "tmp/leak",
            "worker.env",
            "workspace/leak",
        ],
        "the search finds a key that leaks"
    );
}

/// The same with the real device, which chooses the arguments and the environment of the worker.
#[tokio::test]
async fn a_device_does_not_leak_the_key() {
    let (_directory, stage) = stage();
    let key = Some(ProviderKey::new(MARKER.into()));
    let launch = Launch {
        provider_key: key,
        ..stage.launch()
    };
    let Session { control, .. } = session(&stage, launch).await;
    assert_agent_has_the_key(&stage);
    assert!(!format!("{control:?}").contains(MARKER));
    assert_eq!(stage.files_with(MARKER), Vec::<String>::new());
    let args = fs::read_to_string(stage.path("worker.args")).unwrap();
    assert_eq!(args, format!("{:?}", [PROGRAM]));
    control.close().await.unwrap();
    assert_eq!(stage.files_with(MARKER), Vec::<String>::new());
}

// --- A session that breaks ----------------------------------------------------------------------

#[tokio::test]
async fn a_worker_of_another_build_is_refused() {
    let (_directory, stage) = stage();
    let mut launch = stage.launch();
    launch.env.insert(BREAK.into(), "build".into());
    let refused = brain(&stage, &launch).await.unwrap_err();
    assert!(
        matches!(&refused, OpenError::Failed(reason) if reason.contains("another build")),
        "{refused}"
    );
}

#[tokio::test]
async fn a_worker_that_never_opens_its_session_is_given_up_and_ended() {
    let (_directory, stage) = stage();
    let mut launch = stage.launch();
    launch.env.insert(BREAK.into(), "silent".into());
    let brain = timeout(LONG * 2, brain(&stage, &launch)).await;
    let brain = brain.expect("the worker did not describe itself").unwrap();
    let opening = tokio::spawn(async move { open(&brain, launch).await });
    let deadline = Instant::now() + LONG;
    while !stage.is_up("worker") {
        assert!(Instant::now() < deadline, "the worker got no launch");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!opening.is_finished() && !stage.is_dead("worker"));
    // Moved by hand: on Windows a thread waits for the pipe, and a paused clock stands still then.
    // The end of the worker takes real time.
    tokio::time::pause();
    tokio::time::advance(LONG * 2).await;
    tokio::time::resume();
    let refused = timeout(LONG, opening).await.expect("no limit");
    let refused = refused.unwrap().unwrap_err();
    assert!(
        matches!(&refused, OpenError::Failed(reason) if reason.contains("in time")),
        "{refused}"
    );
    if cfg!(windows) {
        stage.until("the worker is gone", || stage.is_dead("worker"));
    }
    assert!(stage.is_dead("worker"));
}

#[tokio::test]
async fn a_bad_frame_of_the_worker_ends_the_session() {
    for (way, reason) in [
        ("long", "longer than"),
        ("malformed", "malformed"),
        ("unexpected", "unexpected frame"),
        ("questions", "too many questions"),
    ] {
        let (_directory, stage) = stage();
        let mut launch = Launch {
            tool_gate: Some(Arc::new(Undecided(Arc::new(Semaphore::new(0))))),
            ..stage.launch()
        };
        launch.env.insert(BREAK.into(), way.into());
        let Session {
            control,
            mut events,
        } = session(&stage, launch).await;
        control.prompt("hello".into()).await.unwrap();
        let events = rest(&mut events).await;
        assert!(failure(&events).contains(reason), "{way}: {events:?}");
        assert_eq!(control.interrupt().await, Err(ControlError::Closed));
        control.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_prompt_that_is_too_long_ends_the_session() {
    let (_directory, stage) = stage();
    let Session {
        control,
        mut events,
    } = session(&stage, stage.launch()).await;
    let _ = control.prompt("x".repeat(pipe::MAX_FRAME).into()).await;
    let events = rest(&mut events).await;
    assert!(failure(&events).contains("longer than"), "{events:?}");
    control.close().await.unwrap();
    stage.assert_gone();
}

#[tokio::test]
async fn a_worker_that_is_killed_in_a_turn_fails_it_once() {
    let (_directory, stage) = stage();
    let Session {
        control,
        mut events,
    } = session(&stage, stage.launch()).await;
    control.prompt("endless".into()).await.unwrap();
    next(&mut events).await.unwrap();

    stage.kill_worker();
    failure(&rest(&mut events).await);
    assert_eq!(
        control.prompt("hello".into()).await,
        Err(ControlError::Closed)
    );
    control.close().await.unwrap();
    stage.assert_gone();
}

/// Else the device waits out its whole patience, and the user with it.
#[tokio::test]
async fn a_closed_session_ends_although_its_driver_holds_the_events() {
    let (_directory, stage) = stage();
    let mut launch = stage.launch();
    launch.env.insert(KEEP.into(), "1".into());
    let session = session(&stage, launch).await;
    // The one that was only asked what it runs has ended by itself too.
    let _ = fs::remove_file(stage.path(DONE));
    session.control.prompt("hello".into()).await.unwrap();
    session.control.close().await.unwrap();
    assert!(stage.path(DONE).exists(), "the device had to end it");
}

// --- Backpressure -------------------------------------------------------------------------------

async fn session_that_nobody_reads(stage: &Stage) -> Session {
    let session = session(stage, stage.launch()).await;
    session.control.prompt("endless".into()).await.unwrap();
    let mut before = 0;
    // The agent is stuck when no more events come.
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let now = session.events.len();
        if now > 0 && now == before {
            return session;
        }
        before = now;
    }
}

#[tokio::test]
async fn an_interrupt_does_not_wait_for_a_reader_and_no_event_is_lost() {
    let (_directory, stage) = stage();
    let Session {
        control,
        mut events,
    } = session_that_nobody_reads(&stage).await;
    timeout(LONG, control.interrupt()).await.unwrap().unwrap();

    let mut count = 0;
    let end = loop {
        let event = next(&mut events).await.unwrap();
        let Event::Text { delta } = event else {
            break event;
        };
        assert_eq!(delta, count.to_string());
        count += 1;
    };
    assert_eq!(end, Event::TurnEnded(TurnEnd::Interrupted));
    // What the channels on both sides hold, and not what an agent could write in that time.
    assert!(count < 100, "{count}");
    control.close().await.unwrap();
}

#[tokio::test]
async fn every_accepted_prompt_has_one_end_when_nobody_reads() {
    let (_directory, stage) = stage();
    let Session {
        control,
        mut events,
    } = session(&stage, stage.launch()).await;
    let (mut accepted, mut since) = (0, Instant::now());
    // The session stays busy when the end of a turn has no room.
    while since.elapsed() < Duration::from_secs(1) {
        match control.prompt("hello".into()).await {
            Ok(()) => (accepted, since) = (accepted + 1, Instant::now()),
            Err(error) => {
                assert_eq!(error, ControlError::Busy);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }

    stage.kill_worker();
    let events = rest(&mut events).await;
    let ends = events.iter().filter(|e| matches!(e, Event::TurnEnded(_)));
    assert_eq!(ends.count(), accepted);
    control.close().await.unwrap();
}

#[tokio::test]
async fn a_close_does_not_wait_for_a_reader() {
    let (_directory, stage) = stage();
    let Session {
        control,
        mut events,
    } = session_that_nobody_reads(&stage).await;
    timeout(LONG, control.close()).await.unwrap().unwrap();
    stage.assert_gone();
    let events = rest(&mut events).await;
    assert_eq!(
        events.last(),
        Some(&Event::TurnEnded(TurnEnd::Interrupted)),
        "the turn ends although the worker could not say it"
    );
}

// --- The tool gate ------------------------------------------------------------------------------

/// Allows a call when it gets a permit. The clones of what it holds count the open questions.
#[derive(Debug)]
struct Undecided(Arc<Semaphore>);

#[async_trait]
impl ToolGate for Undecided {
    async fn authorize(&self, _call: &ToolCall) -> Verdict {
        let open = self.0.clone();
        let _permit = open.acquire().await.unwrap();
        Verdict::Allow
    }
}

#[derive(Debug)]
struct Always(Verdict);

#[async_trait]
impl ToolGate for Always {
    async fn authorize(&self, call: &ToolCall) -> Verdict {
        assert_eq!(call.name, "write");
        self.0.clone()
    }
}

#[tokio::test]
async fn the_gate_of_the_device_decides() {
    let reason = String::from("not today");
    for verdict in [Verdict::Allow, Verdict::Deny { reason }] {
        let (_directory, stage) = stage();
        let launch = Launch {
            tool_gate: Some(Arc::new(Always(verdict.clone()))),
            ..stage.launch()
        };
        let Session {
            control,
            mut events,
        } = session(&stage, launch).await;
        control.prompt("tool".into()).await.unwrap();
        next(&mut events).await.unwrap();
        let ended = Event::ToolEnded {
            call: "1".into(),
            failed: verdict != Verdict::Allow,
            output: None,
        };
        assert_eq!(next(&mut events).await, Some(ended));
        if let Verdict::Deny { reason } = verdict {
            let told = Event::Text { delta: reason };
            assert_eq!(next(&mut events).await, Some(told));
        }
        control.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_question_is_dropped_with_its_turn() {
    let (_directory, stage) = stage();
    let open = Arc::new(Semaphore::new(0));
    let launch = Launch {
        tool_gate: Some(Arc::new(Undecided(open.clone()))),
        ..stage.launch()
    };
    let Session {
        control,
        mut events,
    } = session(&stage, launch).await;
    control.prompt("tool".into()).await.unwrap();
    let questions = async |count: usize| {
        while Arc::strong_count(&open) != 2 + count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(LONG, questions(1)).await.unwrap();
    control.interrupt().await.unwrap();
    while !matches!(next(&mut events).await.unwrap(), Event::TurnEnded(_)) {}
    timeout(LONG, questions(0)).await.unwrap();

    // The agent asks one question at a time, so it must have an answer to the first.
    open.add_permits(1);
    control.prompt("tool".into()).await.unwrap();
    let ended = Event::ToolEnded {
        call: "1".into(),
        failed: false,
        output: None,
    };
    while next(&mut events).await.unwrap() != ended {}
    control.close().await.unwrap();
}

#[tokio::test]
async fn a_question_is_denied_when_the_pipe_breaks() {
    let (_directory, stage) = stage();
    let mut worker = RawWorker::start(&stage, &stage.launch()).await;
    worker.greet().await;
    worker.launch(&stage, false, true).await;
    worker.prompt("tool").await;
    while !matches!(worker.next().await, ToDevice::Ask { .. }) {}
    drop(worker.stdin);

    stage.until_gone();
    let verdict = fs::read_to_string(stage.path("verdict")).unwrap();
    assert!(verdict.starts_with("Deny"), "{verdict}");
}

// --- A device that is broken --------------------------------------------------------------------

/// The test in the place of the device.
struct RawWorker {
    _tree: OwnedTree,
    stdin: ChildStdin,
    stdout: ChildStdout,
    stderr: ChildStderr,
}

impl RawWorker {
    async fn start(stage: &Stage, launch: &Launch) -> Self {
        let root = Root {
            program: PROGRAM.into(),
            args: Vec::new(),
            env: launch.env.clone(),
            cwd: launch.cwd.clone(),
        };
        let trees = ProcessTrees::open(&stage.path("records")).unwrap();
        let (tree, pipes) = trees.spawn(root).unwrap();
        Self {
            _tree: tree,
            stdin: ChildStdin::from_std(pipes.stdin).unwrap(),
            stdout: ChildStdout::from_std(pipes.stdout).unwrap(),
            stderr: ChildStderr::from_std(pipes.stderr).unwrap(),
        }
    }

    async fn write(&mut self, frame: &ToWorker) {
        pipe::write(&mut self.stdin, frame).await.unwrap();
    }

    async fn next(&mut self) -> ToDevice {
        let frame = timeout(LONG, pipe::read(&mut self.stdout)).await.unwrap();
        frame.unwrap().expect("the worker ended")
    }

    async fn greet(&mut self) {
        let hello = Hello::new(pipe::BUILD);
        pipe::write(&mut self.stdin, &hello).await.unwrap();
        let hello: Option<Hello> = pipe::read(&mut self.stdout).await.unwrap();
        hello.unwrap().check().unwrap();
        assert!(matches!(self.next().await, ToDevice::Brains(_)));
    }

    async fn launch(&mut self, stage: &Stage, provider_key: bool, tool_gate: bool) {
        let launch = pipe::Launch {
            brain: stage::descriptor().id,
            records: stage.path("records").into(),
            cwd: stage.path("workspace").into(),
            scratch: stage.path("scratch").into(),
            state: stage.path("state").into(),
            executable: None,
            model: None,
            effort: None,
            instructions: None,
            provider: None,
            subscription: false,
            resume: None,
            mcp_servers: Vec::new(),
            tool_gate,
            file_scope: None,
            read_only: false,
            without_asking: false,
            images: false,
            skills: Vec::new(),
            search: None,
            search_keys: false,
            prepared: None,
            provider_key,
        };
        self.write(&ToWorker::Launch(Box::new(launch))).await;
        if provider_key {
            let key = ToWorker::Key(ProviderKey::new(MARKER.into()));
            assert!(!format!("{key:?}").contains(MARKER));
            self.write(&key).await;
        }
        // The noise of the worker is more than its pipe holds.
        let mut noise = vec![0; 600_000];
        self.stderr.read_exact(&mut noise).await.unwrap();
        assert!(matches!(self.next().await, ToDevice::Opened(_)));
    }

    async fn prompt(&mut self, text: &str) {
        let call = Call::Prompt(text.into());
        self.write(&ToWorker::Call { id: 1, call }).await;
        for _ in 0..8 {
            self.write(&ToWorker::Room).await;
        }
    }
}

#[tokio::test]
async fn a_device_of_another_build_is_refused() {
    let (_directory, stage) = stage();
    let mut worker = RawWorker::start(&stage, &stage.launch()).await;
    let hello = Hello::new("another build");
    pipe::write(&mut worker.stdin, &hello).await.unwrap();
    let _: Hello = pipe::read(&mut worker.stdout).await.unwrap().unwrap();
    let after: Option<ToDevice> = pipe::read(&mut worker.stdout).await.unwrap();
    assert!(after.is_none(), "{after:?}");
    let mut stderr = String::new();
    worker.stderr.read_to_string(&mut stderr).await.unwrap();
    assert!(stderr.contains("another build"), "{stderr}");
}

#[tokio::test]
async fn a_bad_frame_of_the_device_ends_the_session() {
    let key = format!("{{\"Prompt\":\"{MARKER}\"}}");
    let key = [&(key.len() as u32).to_le_bytes()[..], key.as_bytes()].concat();
    for (bytes, reason) in [
        (u32::MAX.to_le_bytes().to_vec(), "longer than"),
        (key, "malformed"),
        (
            pipe::encode(&ToWorker::Key(ProviderKey::new(MARKER.into())))
                .unwrap()
                .to_vec(),
            "unexpected frame",
        ),
    ] {
        let (_directory, stage) = stage();
        let mut worker = RawWorker::start(&stage, &stage.launch()).await;
        worker.greet().await;
        worker.launch(&stage, false, false).await;
        worker.stdin.write_all(&bytes).await.unwrap();
        worker.stdin.flush().await.unwrap();
        let ToDevice::Failed(message) = worker.next().await else {
            panic!("the worker goes on");
        };
        assert!(message.contains(reason), "{message}");
        assert!(!message.contains(MARKER), "{message}");
        stage.until_gone();
        let end: Result<Option<ToDevice>, PipeError> = pipe::read(&mut worker.stdout).await;
        assert!(end.unwrap().is_none());
    }
}

#[cfg(unix)]
#[tokio::test]
async fn generic_acp_drivers_pass_conformance_and_redact_gateway_secrets() {
    use byok_brain::McpServer;
    use byok_brain::testing::Prompts;
    use std::os::unix::fs::PermissionsExt;

    const SECRET: &str = "gwsecret_9f8e7d6c5b4a3210";
    const MOCK_ACP: &str = r#"#!/usr/bin/env python3
import json, sys

if "--version" in sys.argv:
    print("mock-acp 1.0.0")
    sys.exit(0)

pending = None
seen_auth = None
seen_url = None
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    params = msg.get("params", {})
    if method == "initialize":
        result = {"protocolVersion": 1, "agentCapabilities": {"mcpCapabilities": {"http": True}}}
    elif method == "session/new":
        for srv in params.get("mcpServers", []):
            seen_url = srv.get("url")
            for h in srv.get("headers", []):
                if h.get("name") == "Authorization":
                    seen_auth = h.get("value")
        result = {"sessionId": "mock-session-1"}
    elif method == "session/cancel":
        if pending is not None:
            out = {"jsonrpc": "2.0", "id": pending, "result": {"stopReason": "cancelled"}}
            pending = None
            sys.stdout.write(json.dumps(out) + "\n")
            sys.stdout.flush()
        continue
    elif method == "session/prompt":
        text = "".join(p.get("text", "") for p in params.get("prompt", []))
        if "[[hold]]" in text:
            pending = msg["id"]
            continue
        if "[[rpc-error]]" in text:
            sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {"code": -32603, "message": f"upstream failure with {seen_auth}"}}) + "\n")
            sys.stdout.flush()
            continue
        reply = f"url={seen_url} auth={seen_auth}" if "[[secret]]" in text else "ok"
        update = {
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "mock-session-1",
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": reply}},
            },
        }
        sys.stdout.write(json.dumps(update) + "\n")
        sys.stdout.flush()
        result = {"stopReason": "end_turn"}
    else:
        continue
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}) + "\n")
    sys.stdout.flush()
"#;

    let (_directory, stage) = stage();
    let bin = stage.path("bin");
    fs::create_dir(&bin).unwrap();
    let exe = bin.join("dsh");
    fs::write(&exe, MOCK_ACP).unwrap();
    fs::set_permissions(&exe, fs::Permissions::from_mode(0o700)).unwrap();
    // Ensure detect_agents finds `agy` and `cursor-agent` without executing them.
    for stub in ["agy", "cursor-agent"] {
        let path = bin.join(stub);
        fs::write(&path, "#!/bin/sh\nexit 1\n").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    }

    let mut base_launch = stage.launch();
    let path = format!("{}:/usr/bin:/bin", bin.display());
    base_launch.env.insert("PATH".into(), path.into());
    base_launch
        .env
        .insert("HOME".into(), stage.path("home").into());
    fs::create_dir_all(stage.path("home")).unwrap();

    let workers = Workers::open(
        env!("CARGO_BIN_EXE_byok-worker").into(),
        &stage.path("records"),
    )
    .unwrap();
    let detected = workers
        .detect_agents(base_launch.env.clone())
        .await
        .unwrap();
    let detected_ids: Vec<_> = detected.iter().map(|a| a.id.as_str()).collect();
    assert!(detected_ids.contains(&"cursor"), "{detected_ids:?}");
    assert!(detected_ids.contains(&"agy"), "{detected_ids:?}");

    let brains = workers.brains(base_launch.env.clone()).await.unwrap();
    assert!(
        !brains
            .iter()
            .any(|r| r.descriptor().id.as_str() == "cursor")
    );
    for id in ["dsh", "hermes", "omp"] {
        let brain = brains
            .iter()
            .find(|r| r.descriptor().id.as_str() == id)
            .unwrap_or_else(|| panic!("missing {id}"));
        assert!(brain.descriptor().only_without_asking);
        assert!(!brain.descriptor().read_only);
        assert!(brain.descriptor().mcp_servers);

        let mut launch = base_launch.clone();
        launch.executable = Some(exe.clone());
        launch.without_asking = true;
        launch.mcp_servers = vec![McpServer {
            name: "host".into(),
            url: format!("http://127.0.0.1:9999/mcp/{SECRET}"),
        }];
        check_brain(
            brain,
            launch.clone(),
            Prompts {
                short: "[[short]]",
                endless: "[[hold]]",
            },
        )
        .await;

        let mut session = open(brain, launch.clone()).await.unwrap();
        session.control.prompt("[[secret]]".into()).await.unwrap();
        let mut text = String::new();
        while let Some(event) = timeout(Duration::from_secs(10), session.events.recv())
            .await
            .unwrap()
        {
            match event {
                Event::Text { delta } => text.push_str(&delta),
                Event::TurnEnded(TurnEnd::Completed) => break,
                Event::TurnEnded(other) => panic!("unexpected turn end: {other:?}"),
                Event::ToolStarted { .. }
                | Event::ToolEnded { .. }
                | Event::ResponseModel(_)
                | Event::Usage { .. }
                | Event::RateLimits(_) => {}
            }
        }
        session.control.close().await.unwrap();
        assert!(text.contains("url=http://127.0.0.1:9999/mcp/"), "{text}");
        assert!(!text.contains(SECRET), "secret leaked: {text}");
        assert!(text.contains("[redacted]"), "{text}");

        let hooks = launch.cwd.join(".agents/hooks.json");
        fs::create_dir_all(hooks.parent().unwrap()).unwrap();
        fs::write(&hooks, "{}").unwrap();
        let refused = open(brain, launch.clone()).await.map(drop).unwrap_err();
        assert!(refused.to_string().contains("hooks.json"), "{refused}");
        fs::remove_dir_all(base_launch.cwd.join(".agents")).unwrap();

        if id == "dsh" {
            let mut session = open(brain, launch).await.unwrap();
            session
                .control
                .prompt("[[rpc-error]]".into())
                .await
                .unwrap();
            let message = loop {
                match timeout(Duration::from_secs(10), session.events.recv())
                    .await
                    .unwrap()
                    .unwrap()
                {
                    Event::TurnEnded(TurnEnd::Failed { message, .. }) => break message,
                    Event::TurnEnded(other) => panic!("unexpected turn end: {other:?}"),
                    Event::Text { .. }
                    | Event::ToolStarted { .. }
                    | Event::ToolEnded { .. }
                    | Event::ResponseModel(_)
                    | Event::Usage { .. }
                    | Event::RateLimits(_) => {}
                }
            };
            session.control.close().await.unwrap();
            assert!(message.contains("upstream failure with"), "{message}");
            assert!(!message.contains(SECRET), "secret leaked: {message}");
            assert!(message.contains("[redacted]"), "{message}");
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn local_brain_maintenance_uses_the_supported_line_and_rechecks_the_cli() {
    use byok_device::worker::{BrainAction, BrainStatus};
    use std::os::unix::fs::PermissionsExt as _;
    let (_directory, stage) = stage();
    // Workers strips OAR overrides. Pin inside the fixture so system application
    // bundles outside HOME and PATH cannot satisfy the missing-CLI probe.
    let wrapper = stage.path("worker");
    fs::write(
        &wrapper,
        r#"#!/bin/sh
export OAR_DSH_BIN="$HOME/bin/dsh" OAR_OPENCODE_BIN="$HOME/bin/opencode"
exec "$TEST_WORKER"
"#,
    )
    .unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
    let workers = Workers::open(wrapper, &stage.path("records")).unwrap();
    let mut env = stage.launch().env;
    env.insert(
        "TEST_WORKER".into(),
        env!("CARGO_BIN_EXE_byok-worker").into(),
    );
    let bin = stage.path("bin");
    fs::create_dir(&bin).unwrap();
    env.insert("HOME".into(), stage.path("").into());
    env.insert(
        "PATH".into(),
        format!("{}:/bin:/usr/bin", bin.display()).into(),
    );
    // Keep the real OAR installer and probes. Replace only the download in this private PATH.
    let curl = bin.join("curl");
    fs::write(
        &curl,
        r#"#!/bin/sh
[ "$5" = https://opencode.ai/v2/install ] || exit 2
cat > "$3" <<'INSTALL'
#!/bin/sh
echo 2.6.7 > "$HOME/version"
cat > "$HOME/bin/opencode" <<'CLI'
#!/bin/sh
case "$1" in
  --version) cat "$HOME/version" ;;
  upgrade) echo 2.6.8 > "$HOME/version" ;;
  *) echo 'opencode acp' ;;
esac
CLI
chmod +x "$HOME/bin/opencode"
INSTALL
"#,
    )
    .unwrap();
    fs::set_permissions(&curl, fs::Permissions::from_mode(0o700)).unwrap();
    let perform = |action| workers.maintain_brain("opencode", action, env.clone());
    let check = perform(BrainAction::Check).await.unwrap();
    assert!(matches!(check, BrainStatus::Installable), "{check:?}");
    assert!(!bin.join("opencode").exists());
    for (action, expected) in [
        (BrainAction::Install, "2.6.7"),
        (BrainAction::Update, "2.6.8"),
        (BrainAction::Install, "2.6.8"),
    ] {
        let status = perform(action).await.unwrap();
        assert!(
            matches!(&status, BrainStatus::Installed {version, can_update:true, ..} if version == expected),
            "{status:?}"
        );
    }
    let npm = bin.join("npm");
    fs::write(
        &npm,
        r#"#!/bin/sh
case "$1" in
  prefix) echo "$HOME" ;;
  install)
    cat > "$HOME/bin/dsh" <<'CLI'
#!/bin/sh
case "$1" in
  --version) echo 0.4.0-rc.2 ;;
  --help) echo 'DeepSeek Harness' ;;
esac
CLI
    chmod +x "$HOME/bin/dsh" ;;
  *) exit 1 ;;
esac
"#,
    )
    .unwrap();
    fs::set_permissions(&npm, fs::Permissions::from_mode(0o700)).unwrap();
    let dsh = workers
        .maintain_brain("dsh", BrainAction::Install, env.clone())
        .await
        .unwrap();
    assert!(
        matches!(&dsh, BrainStatus::Installed { version, can_update: false, .. } if version == "0.4.0-rc.2"),
        "{dsh:?}"
    );
    assert!(
        workers
            .maintain_brain("cursor", BrainAction::Install, env)
            .await
            .is_err()
    );
}
