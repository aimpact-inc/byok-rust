//! A device with real homes and real workers, and a coordinator that answers at once. Every attempt
//! has a stage of its own.

// Every executable that includes this uses another part.
#![allow(dead_code)]

use crate::stage::{BREAK, LONG, Stage};
use async_trait::async_trait;
use byok_device::executions::{
    Declined, Executions, NoTurn, Outbox, Outgoing, Refusal, Turn, Unsealable, Work,
};
use byok_device::home::{DeviceRoot, Homes};
use byok_device::restart::RestartNeeded;
use byok_device::worker::Workers;
use byok_device::workspaces::{Admission, AgentWorkspaces, Place};
use byok_kernel::device::{Execution, Message, Offer, Report};
use byok_kernel::{AgentId, ApprovalId, AttemptId, MessageId};
use byok_runtime::SessionRef;
use byok_store::SqliteJournal;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::time::timeout;

/// The admission waits for a permit of [`Desk::gate`].
pub const WAIT: &str = "wait";
/// The same, and then it declines.
pub const DECLINE: &str = "decline";

/// The worker takes the launch and then never opens the session.
pub const SILENT: &str = "silent";

pub fn attempt(id: &str) -> AttemptId {
    AttemptId::new(id).unwrap()
}

pub fn offer(attempt: &str, agent: &str) -> Offer {
    Offer {
        attempt: self::attempt(attempt),
        agent: AgentId::new(agent).unwrap(),
        seals_input: false,
        seals_output: false,
    }
}

pub fn root(stage: &Stage) -> DeviceRoot {
    DeviceRoot::open(&stage.path("root")).unwrap()
}

/// What is left of temporary directories.
pub fn scratches(stage: &Stage) -> Vec<PathBuf> {
    let entries = fs::read_dir(stage.path("root").join("tmp"));
    let entries = entries.into_iter().flatten();
    entries.map(|entry| entry.unwrap().path()).collect()
}

struct Admit {
    stage: PathBuf,
    workers: Workers,
    gate: Arc<Semaphore>,
    admitting: mpsc::UnboundedSender<AttemptId>,
}

#[async_trait]
impl Admission for Admit {
    async fn admit(&self, offer: &Offer, prompt: &str, place: &Place) -> Result<Work, Declined> {
        let id = offer.attempt.as_str();
        assert_eq!(place.home.file_name().unwrap(), offer.agent.as_str());
        assert_eq!(fs::read_dir(&place.scratch).unwrap().count(), 0);
        // The home remembers who worked in it, and nobody of them may live.
        let past = place.home.join("attempts");
        for earlier in fs::read_to_string(&past).unwrap_or_default().lines() {
            let earlier = Stage(self.stage.join(earlier));
            if earlier.is_up("agent") {
                earlier.assert_gone();
            }
        }
        let _ = self.admitting.send(offer.attempt.clone());
        if [WAIT, DECLINE].contains(&prompt) {
            self.gate.acquire().await.unwrap().forget();
        }
        if prompt == DECLINE {
            return Err(Declined::Unable(Refusal {
                code: None,
                cause: None,
                reason: "scripted".into(),
                retryable: false,
            }));
        }
        let past = OpenOptions::new().create(true).append(true).open(past);
        writeln!(past.unwrap(), "{id}").unwrap();
        let stage = Stage(self.stage.join(id));
        fs::create_dir_all(&stage.0).unwrap();
        let mut launch = place.launch(stage.env());
        if prompt == SILENT {
            launch.env.insert(BREAK.into(), SILENT.into());
        }
        let mut runtimes = self.workers.runtimes(launch.env.clone()).await.unwrap();
        Ok(Work {
            images: None,
            runtime: Arc::new(runtimes.remove(0)),
            launch,
            prompt: prompt.into(),
            host_approves: false,
            own_rules: false,
            time_limit: None,
            result: None,
            tools: None,
            message: None,
            memory: None,
            prepared_pin: None,
        })
    }
}

struct Post(mpsc::UnboundedSender<(AttemptId, Outgoing)>);

impl Outbox for Post {
    fn encode(
        &self,
        _execution: &Execution,
        _offer: &str,
        turn: Option<&Turn>,
        _no_turn: Option<&NoTurn>,
        _cancel_reason: Option<&str>,
    ) -> Result<String, Unsealable> {
        Ok(turn.map(|turn| turn.text.clone()).unwrap_or_default())
    }

    fn encode_closed(&self, _execution: &Execution, _offer: &str) -> String {
        unreachable!("no execution here is sealed")
    }

    fn ask(
        &self,
        _attempt: &AttemptId,
        _offer: &str,
        _approval: ApprovalId,
        _call: byok_runtime::ToolCall,
    ) -> Result<(), Unsealable> {
        unreachable!("no agent here asks")
    }

    fn encode_message(
        &self,
        _attempt: &AttemptId,
        _offer: &str,
        _session: &SessionRef,
        _message: &MessageId,
        _body: &str,
    ) -> Option<String> {
        unreachable!("no offer here asks for a message")
    }

    fn send(&self, attempt: &AttemptId, outgoing: Outgoing) {
        let _ = self.0.send((attempt.clone(), outgoing));
    }
}

pub struct Desk {
    pub executions: Executions,
    pub workspaces: Arc<AgentWorkspaces>,
    pub restart: watch::Receiver<Vec<RestartNeeded>>,
    pub gate: Arc<Semaphore>,
    /// Every offer whose home is held.
    pub admitting: mpsc::UnboundedReceiver<AttemptId>,
    outgoing: mpsc::UnboundedReceiver<(AttemptId, Outgoing)>,
}

impl Desk {
    pub async fn open(stage: &Stage, homes: Homes) -> Self {
        let (sender, outgoing) = mpsc::unbounded_channel();
        let (admitted, admitting) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let restart = homes.restart_needed();
        let admission = Arc::new(Admit {
            stage: stage.0.clone(),
            workers: homes.workers(env!("CARGO_BIN_EXE_byok-worker-scripted").into()),
            gate: gate.clone(),
            admitting: admitted,
        });
        let workspaces = Arc::new(AgentWorkspaces::new(&homes, admission));
        let journal = SqliteJournal::open(&stage.path("journal")).unwrap();
        let opened = Executions::open(
            homes,
            Arc::new(journal),
            workspaces.clone(),
            Arc::new(Post(sender)),
        );
        Self {
            executions: opened.await.unwrap(),
            workspaces,
            restart,
            gate,
            admitting,
            outgoing,
        }
    }

    pub async fn offer(&self, attempt: &str, agent: &str, prompt: &str) {
        let offered = self.executions.offer(offer(attempt, agent), prompt.into());
        offered.await.unwrap();
    }

    /// Answers the next message.
    pub async fn next(&mut self) -> (AttemptId, Message) {
        let (attempt, message) = loop {
            let next = timeout(LONG, self.outgoing.recv()).await;
            match next.expect("the device went silent").unwrap() {
                (_, Outgoing::Event(_)) => {}
                (attempt, Outgoing::Execution { message, .. }) => break (attempt, message),
                other => panic!("{other:?}"),
            }
        };
        match &message {
            Message::Claim { .. } => self.executions.claim_accepted(&attempt),
            Message::Start | Message::Say(_) => {}
            Message::Settle { .. } => self.executions.report_answered(&attempt),
        }
        (attempt, message)
    }

    pub async fn until_started(&mut self, id: &str) {
        loop {
            let (attempt, message) = self.next().await;
            assert!(!matches!(message, Message::Settle { .. }), "{message:?}");
            if message == Message::Start && attempt.as_str() == id {
                return;
            }
        }
    }

    pub async fn report(&mut self, id: &str) -> Report {
        loop {
            let (attempt, message) = self.next().await;
            if let Message::Settle { report, .. } = message
                && attempt.as_str() == id
            {
                return report;
            }
        }
    }
}

pub fn of(stage: &Stage, attempt: &str) -> Stage {
    Stage(stage.path(attempt))
}

/// The records of process trees. Windows has none.
pub fn records(stage: &Stage) -> Vec<PathBuf> {
    let records = fs::read_dir(stage.path("root").join("processes")).unwrap();
    let records = records.map(|entry| entry.unwrap().path());
    let complete = |path: &PathBuf| path.extension() == Some("tree".as_ref());
    records.filter(complete).collect()
}

pub fn name(path: &Path) -> &str {
    path.file_name().unwrap().to_str().unwrap()
}
