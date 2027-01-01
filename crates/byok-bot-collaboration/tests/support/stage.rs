//! One Bot on one Host, whose device is played with the messages of the wire. The time is the one
//! that the test sets.
#![allow(dead_code)] // Each test binary uses its own part.

use crate::register;
use crate::support::{self, NoBlobs, offer};
use async_trait::async_trait;
use byok_bot_collaboration::content::Model;
use byok_bot_collaboration::dream::{DreamPlacement, Dreaming};
use byok_bot_collaboration::messaging::{Found, Messaging, Outgoing, Platform, Sent, send_action};
use byok_bot_collaboration::routine::Routines;
use byok_bot_collaboration::rules::{
    Account, Coalesce, Ending, Limits, Message, Reply, Thread, Title, Turn,
};
use byok_bot_collaboration::store::{Bots, Ended, LeadAnswer, Request};
use byok_bot_collaboration::turns::{
    Choice, DeviceLimit, Parts, Place, Placed, Product, Profile, Said, Turns,
};
use byok_bot_collaboration::{BotId, PersonId, ThreadId, TurnId};
use byok_host::extensions::Registry;
use byok_host::http::{Environment, Failure as Internal};
use byok_host::runs::Home;
use byok_kernel::attempt::{self, Command, Report};
use byok_kernel::retention::Keep;
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId, TenantId};
use byok_store::{AttemptStore, Mail, SqliteStore, StoreError, testing};
use byok_wire::v10::http::HomeProjectionOutcome;
use byok_wire::v10::offer::{Instruction, Offer, OfferTerms};
use byok_wire::v10::{MessageType, Payload};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use tempfile::TempDir;

pub fn tenant() -> TenantId {
    TenantId::new("tenant").unwrap()
}

pub fn bot() -> BotId {
    BotId::new("bot").unwrap()
}

pub fn owner() -> PersonId {
    PersonId::new("owner").unwrap()
}

pub fn main_thread() -> ThreadId {
    ThreadId::new("main").unwrap()
}

pub fn device() -> InstallationId {
    InstallationId::new("device").unwrap()
}

type LeadPolicy = Arc<dyn Fn(&Turn) -> LeadAnswer + Send + Sync>;
type DreamPolicy = Arc<dyn Fn(&mut DreamPlacement, Option<&TurnId>) + Send + Sync>;
struct Fixed(LeadPolicy, DreamPolicy);

#[async_trait]
impl Product for Fixed {
    async fn dream_placement(
        &self,
        tenant: &TenantId,
        thread: &Thread,
        after: Option<&TurnId>,
    ) -> Result<DreamPlacement, StoreError> {
        let mut place = DreamPlacement::from(self.place(tenant, thread).await?);
        (self.1)(&mut place, after);
        Ok(place)
    }

    async fn lead_answer(
        &self,
        ended: Ended<'_>,
        _made: &[byok_bot_collaboration::rules::Row],
    ) -> Result<LeadAnswer, StoreError> {
        Ok((self.0)(ended.turn))
    }

    async fn place(&self, _: &TenantId, _: &Thread) -> Result<Placed, StoreError> {
        let offer = offer("", "model", "policy");
        Ok(Placed::At(Box::new(Place {
            device: device(),
            device_limit: DeviceLimit::new(16).unwrap(),
            provider: "fast".into(),
            brain: "codex".into(),
            account: Account::Default,
            can_resume: true,
            target: offer.terms().target.clone(),
            toolsets: None,
            skills: None,
            tools_version: "1".into(),
            actions: Vec::new(),
            egress: offer.terms().egress_policy.clone().unwrap(),
            limits: Limits::DEFAULT,
            wait: u64::from(u32::MAX),
            basis: Vec::new(),
        })))
    }

    async fn choice(&self, _: &TenantId, _: &BotId) -> Result<Choice, StoreError> {
        Ok(Choice {
            models: vec![Model {
                id: "fast".into(),
                note: None,
            }],
            ..Choice::default()
        })
    }
}

struct Silent;

#[async_trait]
impl Platform for Silent {
    async fn send(&self, _: Outgoing<'_>) -> Sent {
        unreachable!()
    }

    async fn find(&self, _: &TenantId, _: &str, _: &str) -> Found {
        unreachable!()
    }
}

#[derive(Clone, Default)]
pub struct Clock(Arc<AtomicU64>);

#[async_trait]
impl Environment for Clock {
    fn now(&self) -> u64 {
        self.0.load(SeqCst)
    }

    fn fill_random(&self, bytes: &mut [u8]) {
        bytes.fill(7);
    }

    async fn sleep(&self, ms: u64) {
        let until = self.now().saturating_add(ms);
        while self.now() < until {
            tokio::task::yield_now().await;
        }
    }

    fn failed(&self, _: &Internal) {}
}

pub struct Stage {
    pub lead_policy: LeadPolicy,
    pub dream_policy: DreamPolicy,
    dir: PathBuf,
    /// Until the end of the test, in the process that made it.
    _made: Option<TempDir>,
    pub clock: Clock,
    platform: Arc<dyn Platform>,
    /// The last delivery that the device read.
    seen: u64,
}

/// A run that the device was offered.
pub struct Work {
    attempt: AttemptId,
    /// What the agent reads.
    pub text: String,
    /// The rest of the offer.
    pub terms: OfferTerms,
}

impl Stage {
    /// Without a platform.
    pub async fn new(now: u64) -> Self {
        Self::with(Arc::new(Silent), now).await
    }

    pub async fn with(platform: Arc<dyn Platform>, now: u64) -> Self {
        let made = TempDir::new().unwrap();
        let mut stage = Self::at(made.path(), platform, now);
        stage._made = Some(made);
        register::register(&*stage.store(), &tenant(), &device()).await;
        let profile = Profile {
            bot: bot(),
            owner: owner(),
            name: "Ada".into(),
            instructions: "Be short.".into(),
        };
        let (host, title) = (stage.host(), Title::new("Main").unwrap());
        let tenant = tenant();
        let made = host.create(&tenant, &profile, main_thread(), title, now);
        made.await.unwrap();
        stage
    }

    /// What another process made here.
    pub fn at(dir: &Path, platform: Arc<dyn Platform>, now: u64) -> Self {
        Self {
            dream_policy: Arc::new(|_, _| {}),
            lead_policy: Arc::new(|_| LeadAnswer::Publish(Vec::new())),
            dir: dir.into(),
            _made: None,
            clock: Clock(Arc::new(AtomicU64::new(now))),
            platform,
            seen: 0,
        }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn now(&self) -> u64 {
        self.clock.now()
    }

    pub fn pass(&self, ms: u64) {
        self.clock.0.fetch_add(ms, SeqCst);
    }

    pub fn set(&self, now: u64) {
        self.clock.0.store(now, SeqCst);
    }

    pub fn store(&self) -> Arc<SqliteStore> {
        let store = SqliteStore::open(&self.dir.join("byok.sqlite")).unwrap();
        testing::relax(&store);
        Arc::new(store)
    }

    /// All bytes that the store holds.
    pub fn stored(&self) -> Vec<u8> {
        let mut all = Vec::new();
        for file in std::fs::read_dir(&self.dir).unwrap() {
            all.extend(std::fs::read(file.unwrap().path()).unwrap());
        }
        all
    }

    /// A new process of the Host.
    pub fn host(&self) -> Turns {
        let store = self.store();
        let mut registry = Registry::default();
        let send = send_action(store.clone(), self.platform.clone());
        registry.add_action(send).unwrap();
        Turns::new(Parts {
            store: store.clone(),
            actions: store,
            blobs: Arc::new(NoBlobs),
            registry: Arc::new(registry),
            environment: Arc::new(self.clock.clone()),
            product: Arc::new(Fixed(self.lead_policy.clone(), self.dream_policy.clone())),
            keep: Keep::DEFAULT,
        })
    }

    pub fn messaging(&self) -> Messaging {
        Messaging::new(self.store(), self.host().actions().clone())
    }

    pub fn routines(&self) -> Routines {
        Routines::new(Bots::new(self.host().runs().clone()))
    }

    pub fn dreaming(&self) -> Dreaming {
        Dreaming::new(Bots::new(self.host().runs().clone()))
    }

    /// The owner writes in the main thread.
    pub async fn say(&self, id: &str, text: &str) -> TurnId {
        let said = Said {
            thread: main_thread(),
            new: TurnId::new(id).unwrap(),
            message: Message {
                id: id.into(),
                text: text.into(),
                quoted: Vec::new(),
                images: Vec::new(),
                received_at: self.now(),
            },
            request: Request {
                key: id.into(),
                digest: id.into(),
            },
            coalesce: Coalesce::new(10_000, 8, 1024, 32_768).unwrap(),
        };
        let (host, tenant) = (self.host(), tenant());
        let reply = host.say(&tenant, &owner(), said, self.now()).await;
        let Reply::Turn(turn) = reply.unwrap() else {
            panic!()
        };
        turn
    }

    /// Lets the Host do everything that waits, except for the platform and the routines.
    pub async fn advance(&self) {
        let done = self.host().advance(self.now()).await.unwrap();
        assert!(done.failed.is_empty(), "{:?}", done.failed);
    }

    /// What the device was offered since it asked last.
    pub async fn work(&mut self) -> Vec<Work> {
        self.advance().await;
        if self.take_introduction().await {
            self.advance().await;
        }
        let store = self.store();
        let mail = store.deliveries(&tenant(), &device(), self.seen, 99).await;
        let mut work = Vec::new();
        for mail in mail.unwrap() {
            self.seen = mail.seq;
            if let Mail::Attempt(attempt::Message::Offer { attempt, .. }) = mail.mail {
                let offer = self.host().runs().offer(&tenant(), &attempt).await;
                let Some(Offer::Plain(offer)) = offer.unwrap() else {
                    panic!()
                };
                let Some(Instruction::Text(text)) = &offer.instruction else {
                    panic!()
                };
                let (text, terms) = (text.clone(), offer.terms.clone());
                work.push(Work {
                    attempt,
                    text,
                    terms,
                });
            }
        }
        work
    }

    async fn introduction(&self) -> Option<Home> {
        let agent = AgentId::new(bot().as_str()).unwrap();
        let home = Home::load(&*self.store(), &tenant(), &device(), &agent).await;
        home.unwrap().map(|(home, _)| home)
    }

    /// The device stores who the Bot is, when it is asked to.
    async fn take_introduction(&self) -> bool {
        let (tenant, device) = (tenant(), device());
        let home = self.introduction().await;
        let Some(home) = home.filter(|home| home.waits_since().is_some()) else {
            return false;
        };
        let said = support::answer(&home, &tenant, HomeProjectionOutcome::Applied);
        let host = self.host();
        let taken = host.runs().take_home(&tenant, &device, &said, self.now());
        taken.await.unwrap().unwrap();
        true
    }

    async fn report(&self, of: &Work, command: Command, said: Option<Payload>) {
        let (host, tenant) = (self.host(), tenant());
        let runs = host.runs();
        let applied = runs.report(&tenant, &of.attempt, command, said.as_ref(), self.now());
        applied.await.unwrap();
    }

    pub async fn claim(&self, of: &Work) {
        let command = Command::Claim {
            by: device(),
            executor: Executor::new("codex").unwrap(),
        };
        self.report(of, command, None).await;
    }

    pub async fn fail(&self, of: &Work) {
        let said = json!({
            "executor": {"id": "codex"}, "reason": "limit", "retryable": false,
            "failure": {"class": "unknown"},
        });
        let command = Command::Settle {
            by: device(),
            executor: Some(Executor::new("codex").unwrap()),
            report: Report::Failed {
                reason: "limit".into(),
                retryable: false,
            },
        };
        let payload = Payload::decode(MessageType::TaskFail, &said.to_string()).unwrap();
        self.report(of, command, Some(payload)).await;
    }

    /// Ends a run that was claimed.
    pub async fn complete(&self, of: &Work, text: &str) {
        self.complete_with(of, text, json!({})).await;
    }

    /// `document` is what it asks and gives out.
    pub async fn complete_with(&self, of: &Work, text: &str, document: Value) {
        let home = self.introduction().await.unwrap();
        let said = json!({
            "executor": {"id": "codex"},
            "summary": "everything",
            "finalMessage": text,
            "sessionRef": "session",
            "document": document,
            "agentHomeProjection": support::had(&home, &tenant()),
        });
        let said = Payload::decode(MessageType::TaskComplete, &said.to_string()).unwrap();
        let result = Digest::new("sha256:a").unwrap();
        let command = Command::Settle {
            by: device(),
            executor: Some(Executor::new("codex").unwrap()),
            report: Report::Completed { result },
        };
        self.report(of, command, Some(said)).await;
    }

    pub async fn turn(&self, id: &TurnId) -> Turn {
        let turn = self.host().bots().turn(&tenant(), id).await;
        turn.unwrap().unwrap()
    }

    pub async fn ending(&self, turn: &TurnId) -> Option<Ending> {
        let end = self.host().bots().turn_end(&tenant(), turn).await.unwrap();
        end.map(|end| end.ending)
    }
}
