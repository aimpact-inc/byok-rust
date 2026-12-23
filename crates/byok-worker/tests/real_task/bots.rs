//! A Bot of a real Host on a real device: its instructions, its session, a thread that only reads, and
//! a stop of everything.

use super::*;
use async_trait::async_trait;
use byok_bot_collaboration::content::Model;
use byok_bot_collaboration::rules::{
    Account, Coalesce, Ending, Limits, Message, Standing, Thread, Title,
};
use byok_bot_collaboration::store::{Call, Intent, Request};
use byok_bot_collaboration::turns::{
    Choice, DeviceLimit, Parts, Place, Placed, Product, Profile, Said, Turns,
};
use byok_bot_collaboration::{BotId, PersonId, ThreadId, TurnId};
use byok_host::extensions::Registry;
use byok_host::http::{Environment as _, Settings};
use byok_kernel::TenantId;
use byok_kernel::retention::Keep;
use byok_store::{FileBlobs, SqliteStore, StoreError};
use std::sync::{Arc, OnceLock};
use support::server::Machine;
use support::{BLOBS, Host};

const SUBMIT: &str = "mcp__byokagentresult__submit_result";

/// The device and its agent take every turn.
#[derive(Default)]
struct Seat(OnceLock<(InstallationId, Value)>);

#[async_trait]
impl Product for Seat {
    async fn place(&self, _: &TenantId, _: &Thread) -> Result<Placed, StoreError> {
        let (device, target) = self.0.get().unwrap();
        let mut offer = offer_payload("bot");
        offer["target"] = target.clone();
        let offer = Payload::decode(MessageType::TaskOffer, &offer.to_string());
        let Payload::TaskOffer(offer) = offer.unwrap() else {
            unreachable!()
        };
        Ok(Placed::At(Box::new(Place {
            device: device.clone(),
            device_limit: DeviceLimit::new(2).unwrap(),
            provider: "model".into(),
            runtime: target["harnessId"].as_str().unwrap().into(),
            account: Account::Default,
            can_resume: true,
            target: offer.terms().target.clone(),
            toolsets: None,
            tools_version: "1".into(),
            actions: Vec::new(),
            egress: offer.terms().egress_policy.clone().unwrap(),
            limits: Limits::DEFAULT,
            wait: 60 * 60_000,
            basis: Vec::new(),
        })))
    }

    async fn choice(&self, _: &TenantId, _: &BotId) -> Result<Choice, StoreError> {
        Ok(Choice {
            models: vec![Model {
                id: "model".into(),
                note: None,
            }],
            ..Choice::default()
        })
    }
}

fn bot() -> BotId {
    BotId::new("bot").unwrap()
}

fn owner() -> PersonId {
    PersonId::new("owner").unwrap()
}

fn main_thread() -> ThreadId {
    ThreadId::new("main").unwrap()
}

fn profile(instructions: &str) -> Profile {
    Profile {
        bot: bot(),
        owner: owner(),
        name: "Ada".into(),
        instructions: instructions.into(),
    }
}

struct Bots {
    scene: Scene,
    turns: Turns,
}

impl Bots {
    async fn new(agent: Agent) -> Self {
        let clock = Host::new().clock;
        let settings = Settings {
            hold_ms: 1_000,
            ..Settings::default()
        };
        let mut host = Host::with(Arc::new(Machine), clock, settings);
        let place = host.dir.path();
        let store = SqliteStore::open(&place.join("bots.sqlite")).unwrap();
        let store = Arc::new(store);
        let seat = Arc::<Seat>::default();
        let turns = Turns::new(Parts {
            store: store.clone(),
            actions: store,
            blobs: Arc::new(FileBlobs::open(&place.join("bots"), BLOBS).unwrap()),
            registry: Arc::new(Registry::default()),
            environment: Arc::new(Machine),
            product: seat.clone(),
            keep: Keep::DEFAULT,
        });
        host.app.runs = turns.runs().clone();
        let scene = Scene::with(agent, Coordinator::serving(host).await).await;
        let at = (scene.installation.clone(), scene.target.clone());
        seat.0.set(at).unwrap();
        Self { scene, turns }
    }

    async fn say(&self, text: &str) -> TurnId {
        let now = Machine.now();
        let coalesce = Coalesce::new(
            Coalesce::WINDOW_MS,
            Coalesce::MAX_MESSAGES,
            Coalesce::MAX_BYTES,
            1 << 20,
        );
        let coalesce = coalesce.unwrap();
        let id = TurnId::new(format!("message-{now}")).unwrap();
        let said = Said {
            thread: main_thread(),
            new: id.clone(),
            message: Message {
                id: id.to_string(),
                text: format!("Do {text}."),
                quoted: Vec::new(),
                images: Vec::new(),
                received_at: 0,
            },
            request: Request {
                key: id.to_string(),
                digest: id.to_string(),
            },
            coalesce,
        };
        let (tenant, owner) = (tenant(OWNER), owner());
        self.turns.say(&tenant, &owner, said, now).await.unwrap();
        id
    }

    /// The order to give the result document.
    fn submit(&self, document: &Value) -> String {
        // An order cannot hold another one.
        let document = document.to_string();
        let document = document.replace("[[", "\\u005b\\u005b");
        let document = document.replace("]]\"", "\\u005d\\u005d\"");
        match self.scene.agent {
            Agent::Real(_) => format!("[[ask {document}]]"),
            Agent::Pi { .. } | Agent::Scripted { .. } => format!("[[use {SUBMIT} {document}]]"),
        }
    }

    async fn until(&self, what: &str, mut condition: impl AsyncFnMut() -> bool) {
        let is_so = async || {
            let round = self.turns.advance(Machine.now()).await.unwrap();
            assert!(round.failed.is_empty(), "{:?}", round.failed);
            condition().await
        };
        self.scene.device.until(what, is_so).await;
    }

    async fn end(&self, turn: &TurnId) -> Ending {
        let mut end = None;
        self.until("the end of a turn", async || {
            let bots = self.turns.bots();
            end = bots.turn_end(&tenant(OWNER), turn).await.unwrap();
            end.is_some()
        })
        .await;
        end.unwrap().ending
    }

    async fn works(&self, text: &str) {
        let turn = self.say(text).await;
        let ending = self.end(&turn).await;
        let log = self.scene.device.log();
        assert!(
            matches!(ending, Ending::Succeeded { .. }),
            "{ending:?} {log}"
        );
    }

    /// Everything that the agent was told so far, one entry for each time.
    fn told(&self) -> Vec<String> {
        match &self.scene.agent {
            Agent::Real(rig) => {
                let asked = rig.model.asked().into_iter();
                asked.map(|(_, body)| body.to_string()).collect()
            }
            Agent::Pi { stage, .. } | Agent::Scripted { stage, .. } => {
                notes(stage, stage::INSTRUCTIONS)
            }
        }
    }

    /// The programs that work for the Bot now. A device has one worker for each task.
    fn processes(&self) -> Vec<String> {
        let find = |arguments: &[&str]| {
            let output = Command::new("pgrep").args(arguments).output().unwrap();
            let text = String::from_utf8(output.stdout).unwrap();
            text.lines().map(ToOwned::to_owned).collect::<Vec<_>>()
        };
        let worker = self.scene.device.place.join("byok-worker");
        let workers = find(&["-f", worker.to_str().unwrap()]);
        let agents = workers.iter().flat_map(|worker| find(&["-P", worker]));
        let agents = agents.collect::<Vec<_>>();
        [workers, agents].concat()
    }
}

pub async fn a_bot_works_and_stops(agent: Agent) {
    const OLD: &str = "You keep the lighthouse.";
    const NEW: &str = "You keep the harbor.";
    let bots = Bots::new(agent).await;
    let (turns, tenant) = (&bots.turns, tenant(OWNER));
    let title = Title::new("Main").unwrap();
    let (old, new, owner) = (profile(OLD), profile(NEW), owner());
    let created = turns.create(&tenant, &old, main_thread(), title, Machine.now());
    created.await.unwrap();
    let running = bots.scene.start();

    // The second turn goes on with the session.
    let nothing = bots.submit(&json!({}));
    for _ in 0..2 {
        bots.works(&nothing).await;
    }
    let before = bots.told();
    assert!(before.len() > 1);
    for told in &before {
        assert!(told.contains(OLD), "{told}");
    }

    turns.describe(&tenant, &owner, &new).await.unwrap();
    let endless = bots.submit(&json!({"open_thread": [{
        "localId": "a", "title": "Work", "request": "[[endless]]", "provider": "model",
        "reason": "x",
    }]}));
    bots.works(&endless).await;
    let turn = bots.say("[[endless]]").await;
    let mut processes = Vec::new();
    bots.until("two agents at work", async || {
        processes = bots.processes();
        let is_started = bots.scene.arrived("task.started") >= 5;
        is_started && processes.len() >= 4
    })
    .await;
    let told = bots.told().split_off(before.len());
    assert!(told.len() > 2);
    for told in told {
        assert!(told.contains(NEW) && !told.contains(OLD), "{told}");
    }

    let stop = Intent::SetStanding {
        bot: bot(),
        standing: Standing::Suspended,
    };
    let stop = Call::of_host(stop);
    let stopped = turns.command(&tenant, &owner, &stop, Machine.now());
    stopped.await.unwrap();
    let round = turns.advance(Machine.now()).await.unwrap();
    assert!(round.failed.is_empty(), "{:?}", round.failed);
    // The Host does nothing more for it.
    let device = &bots.scene.device;
    let are_gone = async || bots.processes().is_empty();
    device.until("no agent is left", are_gone).await;
    for process in processes {
        let left = real::processes::args_and_env(&process);
        assert_eq!(left, "", "{process} still runs");
    }
    assert_eq!(bots.end(&turn).await, Ending::Cancelled);
    device.stop(running).await;
    let log = bots.scene.coordinator.log.lock().unwrap().clone();
    let is_declined = |line: &String| line.starts_with("task.decline");
    assert!(!log.iter().any(is_declined), "{log:#?}");
}
