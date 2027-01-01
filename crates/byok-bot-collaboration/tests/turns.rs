//! Turns from a message of the owner to the answer in its thread. The device is played with the
//! messages of the wire, and every step opens the store anew, as a Host that starts again does.
#![allow(clippy::unwrap_used)]

#[path = "../../byok-store/tests/contract/register.rs"]
mod register;
mod support;

use async_trait::async_trait;
use byok_bot_collaboration::content::{self, Model};
use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::store::{Bots, Call, Error, Find, Intent, PassOn, Request};
use byok_bot_collaboration::turns::{
    Approved, Choice, DeviceLimit, Parts, Place, Placed, Product, Profile, Said, Turns,
};
use byok_bot_collaboration::views::{Listed, UNCLEAR_MS, Views};
use byok_bot_collaboration::{BotId, PersonId, ThreadId, TurnId};
use byok_host::extensions::{
    self, Action, ActionDefinition, Connector, Credential, Definition, Registry, Unavailable,
};
use byok_host::http::{Environment, Failure as Internal};
use byok_host::runs::{Home, Work};
use byok_kernel::attempt::{self, Command, Report};
use byok_kernel::retention::Keep;
use byok_kernel::run::{self, Retry};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId, RunId, TenantId};
use byok_store::devices::{DeviceStore as _, Revocation};
use byok_store::{AttemptStore, Mail, SqliteStore, StoreError, testing};
use byok_wire::v10::common::SkillId;
use byok_wire::v10::http::HomeProjectionOutcome;
use byok_wire::v10::offer::{AgentMemory, HomeAccess, Instruction, Offer, SessionSelection};
use byok_wire::v10::{MessageType, Payload, UniqueList};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::future::pending;
use std::pin::Pin;
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use support::NoBlobs;
use tempfile::TempDir;

const WAIT: u64 = 1_000;

fn tenant() -> TenantId {
    TenantId::new("tenant").unwrap()
}

fn device() -> InstallationId {
    InstallationId::new("device").unwrap()
}

fn owner() -> PersonId {
    PersonId::new("owner").unwrap()
}

fn main_thread() -> ThreadId {
    ThreadId::new("main").unwrap()
}

/// What the owner has set.
#[derive(Clone, Debug)]
struct Settings {
    main_tools: bool,
    needs_message: bool,
    outcome: Option<content::OutcomeOffer>,
    nowhere: bool,
    nowhere_reason: &'static str,
    /// The product cannot read its settings.
    is_down: bool,
    /// A thread whose turns the product now sends to another device.
    moved: Option<(ThreadId, InstallationId)>,
    device_limit: usize,
    model: &'static str,
    /// Additional model returned by `choice` when present.
    extra_model: Option<&'static str>,
    /// Models withheld by tool authorization policy.
    withheld: Vec<&'static str>,
    /// What the owner wrote about the model.
    note: Option<&'static str>,
    /// The owner picked another one, which cannot take work.
    replaces: Option<Replaced>,
    /// The account that the actions can use.
    account: Option<&'static str>,
    /// Required local skills placed on the Bot's turns.
    skills: Option<UniqueList<SkillId, 1, 16>>,
}

/// Happens while the product looks for a place.
type Meanwhile = Arc<Mutex<Option<Pin<Box<dyn Future<Output = ()> + Send>>>>>;

struct Fixed(Arc<Mutex<Settings>>, Meanwhile);

#[async_trait]
impl Product for Fixed {
    fn main_uses_task_tools(&self, _: &Place) -> bool {
        self.0.lock().unwrap().main_tools
    }

    fn main_hears_of(&self, thread: &ThreadId) -> bool {
        !thread.as_str().starts_with("private-")
    }

    async fn message_egress(
        &self,
        _: &TenantId,
        _: &Thread,
        _: &Turn,
    ) -> Result<Option<byok_wire::v10::offer::MessageEgress>, StoreError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .needs_message
            .then(|| byok_wire::v10::offer::MessageEgress {
                mode: byok_wire::v10::offer::MessageEgressMode::Required,
                contract: byok_wire::v10::common::MessageContract::new("reply/v1").unwrap(),
                content_type: byok_wire::v10::common::MessageContentType::Markdown,
                max_bytes: byok_wire::v10::Int::new(1024).unwrap(),
            }))
    }

    async fn outcome_offer(
        &self,
        _: &TenantId,
        thread: &Thread,
        _: &Turn,
    ) -> Result<Option<content::OutcomeOffer>, StoreError> {
        if thread.bot().as_str() == "bot" {
            return Ok(self.0.lock().unwrap().outcome.clone());
        }
        Ok(None)
    }

    async fn place(&self, _: &TenantId, thread: &Thread) -> Result<Placed, StoreError> {
        let meanwhile = self.1.lock().unwrap().take();
        if let Some(meanwhile) = meanwhile {
            meanwhile.await;
        }
        let settings = self.0.lock().unwrap().clone();
        if settings.is_down {
            return Err(StoreError::Backend("no settings".into()));
        }
        if settings.nowhere {
            return Ok(Placed::Nowhere {
                reason: settings.nowhere_reason.into(),
                basis: Vec::new(),
            });
        }
        let offer = support::offer("", settings.model, "policy");
        let moved = settings.moved.filter(|(moved, _)| moved == thread.id());
        Ok(Placed::At(Box::new(Place {
            device: moved.map_or_else(device, |(_, device)| device),
            device_limit: DeviceLimit::new(settings.device_limit).unwrap(),
            provider: "fast".into(),
            brain: "codex".into(),
            account: Account::Default,
            can_resume: true,
            target: offer.terms().target.clone(),
            toolsets: None,
            skills: settings.skills,
            tools_version: "1".into(),
            actions: vec![SEND.into()],
            egress: offer.terms().egress_policy.clone().unwrap(),
            limits: Limits::DEFAULT,
            wait: WAIT,
            basis: Vec::new(),
        })))
    }

    async fn choice(&self, _: &TenantId, _: &BotId) -> Result<Choice, StoreError> {
        let settings = self.0.lock().unwrap().clone();
        let mut models = vec![Model {
            id: "fast".into(),
            note: settings.note.map(Into::into),
        }];
        if let Some(id) = settings.extra_model {
            models.push(Model {
                id: id.into(),
                note: None,
            });
        }
        Ok(Choice {
            models,
            withheld: settings.withheld.into_iter().map(Into::into).collect(),
            replaces: settings.replaces,
            accounts: vec![content::Account {
                action: SEND.into(),
                id: "a".into(),
                label: "Ada's mail".into(),
            }],
            ..Choice::default()
        })
    }
}

const SEND: &str = "mail/send";

/// The mails that went out.
#[derive(Clone, Default)]
struct Mails {
    schema: Option<String>,
    sent: Arc<Mutex<Vec<String>>>,
    /// Sends and never says so.
    is_mute: Arc<Mutex<bool>>,
}

#[async_trait]
impl Action for Mails {
    fn definition(&self) -> ActionDefinition {
        ActionDefinition {
            about: Definition {
                name: SEND.into(),
                description: "Sends a mail".into(),
                input_schema: self
                    .schema
                    .clone()
                    .unwrap_or_else(|| r#"{"type":"object"}"#.into()),
            },
            connector: Some("mail".into()),
            repeatable: true,
            limit_ms: 1_000,
        }
    }

    fn check(&self, input: &str) -> Result<(), String> {
        let has_text = input.contains("text");
        has_text
            .then_some(())
            .ok_or_else(|| "a mail needs `text`".into())
    }

    async fn run(&self, call: extensions::Call<'_>) -> extensions::Outcome {
        self.sent.lock().unwrap().push(call.input.into());
        if *self.is_mute.lock().unwrap() {
            pending::<()>().await;
        }
        self.find(call).await
    }

    async fn find(&self, call: extensions::Call<'_>) -> extensions::Outcome {
        let sent = self.sent.lock().unwrap();
        if sent.iter().any(|input| input == call.input) {
            let receipt = "mail 1".into();
            extensions::Outcome::Done { receipt }
        } else {
            let why = "it was not sent".into();
            extensions::Outcome::NotDone { why }
        }
    }
}

struct Accounts(Arc<Mutex<Settings>>);

#[async_trait]
impl Connector for Accounts {
    async fn credential(
        &self,
        _: &TenantId,
        connection: &str,
    ) -> Result<Option<Credential>, Unavailable> {
        let account = self.0.lock().unwrap().account;
        let secret = || Credential::new([("token".into(), "secret".into())]);
        Ok(account.filter(|it| *it == connection).map(|_| secret()))
    }
}

/// Its time does not pass while somebody sleeps.
#[derive(Clone, Default)]
struct Clock {
    now: Arc<AtomicU64>,
    drawn: Arc<AtomicU64>,
}

#[async_trait]
impl Environment for Clock {
    fn now(&self) -> u64 {
        self.now.load(SeqCst)
    }

    fn fill_random(&self, bytes: &mut [u8]) {
        bytes.fill(self.drawn.fetch_add(1, SeqCst).to_le_bytes()[0]);
    }

    async fn sleep(&self, _: u64) {
        pending().await
    }

    fn failed(&self, _: &Internal) {}
}

/// One offer, as the device reads it.
struct Offered {
    attempt: AttemptId,
    offer: Offer,
}

impl Offered {
    /// Without the role.
    fn text(&self) -> &str {
        let Offer::Plain(offer) = &self.offer else {
            panic!()
        };
        let Some(Instruction::Text(text)) = &offer.instruction else {
            panic!()
        };
        let (role, text) = text.split_once("\n\n").unwrap();
        let is_coordinator = matches!(offer.coordinator, Some(byok_wire::v10::True));
        let only_reads = role == "You are the main thread." || role.contains("words of others");
        assert_eq!(only_reads, is_coordinator, "{role}");
        text
    }

    fn session(&self) -> Option<&str> {
        match &self.offer.terms().session {
            SessionSelection::Resume { session_ref } => Some(session_ref.as_str()),
            SessionSelection::Fresh {} => None,
        }
    }
}

fn said(thread: ThreadId, id: &str, text: &str) -> Said {
    Said {
        thread,
        new: TurnId::new(id).unwrap(),
        message: Message {
            id: id.into(),
            text: text.into(),
            quoted: Vec::new(),
            images: Vec::new(),
            received_at: 1,
        },
        request: Request {
            key: id.into(),
            digest: id.into(),
        },
        coalesce: Coalesce::new(10_000, 8, 1024, 32_768).unwrap(),
    }
}

struct Stage {
    dir: TempDir,
    settings: Arc<Mutex<Settings>>,
    meanwhile: Meanwhile,
    mails: Mails,
    clock: Clock,
    now: u64,
    messages: usize,
    /// The last delivery that the device read.
    seen: u64,
    /// What the device does with the introduction of a Bot. `None` when it never answers.
    takes: Option<HomeProjectionOutcome>,
    /// The device lost the introductions, and nobody knows.
    has_lost: bool,
}

impl Stage {
    async fn new() -> Self {
        let settings = Settings {
            main_tools: false,
            needs_message: false,
            outcome: None,
            nowhere: false,
            nowhere_reason: "no model",
            is_down: false,
            moved: None,
            device_limit: 16,
            model: "model",
            extra_model: None,
            withheld: Vec::new(),
            note: None,
            replaces: None,
            account: Some("a"),
            skills: None,
        };
        let stage = Self {
            dir: TempDir::new().unwrap(),
            settings: Arc::new(Mutex::new(settings)),
            meanwhile: Meanwhile::default(),
            mails: Mails::default(),
            clock: Clock::default(),
            now: 1,
            messages: 0,
            seen: 0,
            takes: Some(HomeProjectionOutcome::Applied),
            has_lost: false,
        };
        register::register(&*stage.store(), &tenant(), &device()).await;
        let profile = Profile {
            bot: BotId::new("bot").unwrap(),
            owner: owner(),
            name: "Ada".into(),
            instructions: "Be short.".into(),
        };
        // A repetition changes nothing.
        for _ in 0..2 {
            let (title, tenant) = (Title::new("Main").unwrap(), tenant());
            let host = stage.host();
            let made = host.create(&tenant, &profile, main_thread(), title, 1);
            made.await.unwrap();
        }
        stage
    }

    fn store(&self) -> Arc<SqliteStore> {
        let store = SqliteStore::open(&self.dir.path().join("byok.sqlite")).unwrap();
        testing::relax(&store);
        Arc::new(store)
    }

    /// A new process of the Host.
    fn host(&self) -> Turns {
        let mut registry = Registry::default();
        let accounts = Arc::new(Accounts(self.settings.clone()));
        registry.add_connector("mail", accounts).unwrap();
        registry.add_action(Box::new(self.mails.clone())).unwrap();
        let store = self.store();
        self.clock.now.fetch_max(self.now, SeqCst);
        let parts = Parts {
            store: store.clone(),
            actions: store,
            blobs: Arc::new(NoBlobs),
            registry: Arc::new(registry),
            environment: Arc::new(self.clock.clone()),
            product: Arc::new(Fixed(self.settings.clone(), self.meanwhile.clone())),
            keep: Keep::DEFAULT,
        };
        if self.settings.lock().unwrap().needs_message {
            Turns::new_with_agent_messages(
                parts,
                Arc::new(byok_host::runs::LateServerConsumers::default()),
            )
        } else {
            Turns::new(parts)
        }
    }

    async fn say(&mut self, text: &str) -> TurnId {
        self.messages += 1;
        let said = said(main_thread(), &format!("m{}", self.messages), text);
        let reply = self.host().say(&tenant(), &owner(), said, self.now).await;
        let Reply::Turn(turn) = reply.unwrap() else {
            panic!()
        };
        turn
    }

    /// Lets the Host do everything that waits, and gives the cards whose actions can start.
    async fn advance(&mut self) -> Vec<Approved> {
        let mut approved = Vec::new();
        for _ in 0..9 {
            self.now += 1;
            let host = self.host();
            let round = host.advance(self.now).await.unwrap();
            assert!(round.failed.is_empty(), "{:?}", round.failed);
            approved.extend(round.approved);
            let next = host.next_wake().await.unwrap();
            if next.is_none_or(|at| at > self.now) {
                return approved;
            }
        }
        panic!("the Host never comes to rest");
    }

    /// Lets the Host do everything that waits, and reads the new offers.
    async fn offers(&mut self) -> Vec<Offered> {
        let mut offers = Vec::new();
        loop {
            assert_eq!(self.advance().await, []);
            let (new, answered) = self.read().await;
            offers.extend(new);
            if !answered {
                return offers;
            }
        }
    }

    /// What came for the device, and whether it answered an introduction.
    async fn read(&mut self) -> (Vec<Offered>, bool) {
        let mut answered = false;
        let (host, store) = (self.host(), self.store());
        let mail = store.deliveries(&tenant(), &device(), self.seen, 99).await;
        let mut offers = Vec::new();
        for delivery in mail.unwrap() {
            self.seen = delivery.seq;
            if let Mail::Attempt(attempt::Message::Offer { attempt, .. }) = delivery.mail {
                let offer = host.runs().offer(&tenant(), &attempt).await;
                let offer = offer.unwrap().unwrap();
                offers.push(Offered { attempt, offer });
            } else if let (Mail::Row { .. }, Some(outcome)) = (delivery.mail, self.takes) {
                for bot in ["bot", "other"] {
                    let home = self.home(bot).await;
                    if home.is_some_and(|home| home.waits_since().is_some()) {
                        self.answer(bot, outcome).await;
                    }
                }
                answered = true;
            }
        }
        (offers, answered)
    }

    async fn home(&self, bot: &str) -> Option<Home> {
        let agent = AgentId::new(bot).unwrap();
        let home = Home::load(&*self.store(), &tenant(), &device(), &agent).await;
        home.unwrap().map(|(home, _)| home)
    }

    async fn introduction(&self) -> Home {
        self.home("bot").await.unwrap()
    }

    async fn answer(&self, bot: &str, outcome: HomeProjectionOutcome) {
        let said = support::answer(&self.home(bot).await.unwrap(), &tenant(), outcome);
        let (host, tenant, device) = (self.host(), tenant(), device());
        let taken = host.runs().take_home(&tenant, &device, &said, self.now);
        taken.await.unwrap().unwrap();
    }

    async fn offer(&mut self) -> Offered {
        let mut offers = self.offers().await;
        assert_eq!(offers.len(), 1);
        offers.remove(0)
    }

    async fn report(&self, of: &Offered, command: Command, said: Option<Payload>) {
        let (host, tenant) = (self.host(), tenant());
        let runs = host.runs();
        let applied = runs.report(&tenant, &of.attempt, command, said.as_ref(), self.now);
        applied.await.unwrap();
    }

    async fn claim(&self, of: &Offered) {
        let command = Command::Claim {
            by: device(),
            executor: Executor::new("codex").unwrap(),
        };
        self.report(of, command, None).await;
    }

    async fn settle(&self, of: &Offered, report: Report, kind: MessageType, said: Value) {
        let claimed = !matches!(report, Report::Declined { .. });
        let command = Command::Settle {
            by: device(),
            executor: claimed.then(|| Executor::new("codex").unwrap()),
            report,
        };
        let said = Payload::decode(kind, &said.to_string()).unwrap();
        self.report(of, command, Some(said)).await;
    }

    async fn complete(&self, of: &Offered, text: &str, session: &str, document: Option<Value>) {
        self.claim(of).await;
        let mut said = json!({
            "executor": {"id": "codex"},
            "summary": "everything",
            "finalMessage": text,
            "sessionRef": session,
            "usage": {
                "brain": "codex", "promptTokens": 5, "completionTokens": 2, "durationMs": 9,
                "clientVersion": "1", "reportedAt": "2026-01-01T00:00:00.000Z",
            },
        });
        if let Some(document) = document {
            said["document"] = document;
        }
        let agent = &of.offer.terms().agent_ref;
        let home = self.home(agent.agent_id.as_str()).await.unwrap();
        if home.revision().to_string() == agent.profile_revision.as_str() && !self.has_lost {
            said["agentHomeProjection"] = support::had(&home, &tenant());
        }
        let result = Digest::new("sha256:a").unwrap();
        let report = Report::Completed { result };
        self.settle(of, report, MessageType::TaskComplete, said)
            .await;
    }

    async fn ending(&self, turn: &TurnId) -> Option<Ending> {
        let end = self.host().bots().turn_end(&tenant(), turn).await.unwrap();
        end.map(|end| end.ending)
    }

    async fn command(&self, by: &PersonId, intent: Intent) -> Result<Reply, Error> {
        let call = Call::of_host(intent);
        self.host().command(&tenant(), by, &call, self.now).await
    }

    /// The newest first.
    async fn texts(&self) -> Vec<String> {
        let host = self.host();
        let answers = host
            .answers(&tenant(), &owner(), &main_thread(), 99)
            .await
            .unwrap();
        answers.into_iter().map(|answer| answer.text).collect()
    }
}

fn is_success(ending: Option<Ending>) -> bool {
    matches!(ending, Some(Ending::Succeeded { .. }))
}

#[tokio::test]
async fn enabling_message_delivery_changes_the_frozen_opening() {
    let mut stage = Stage::new().await;
    stage.say("one").await;
    let first = stage.offer().await;
    assert!(first.offer.terms().message_egress.is_none());
    stage
        .complete(&first, "first answer", "session", None)
        .await;
    stage.settings.lock().unwrap().needs_message = true;
    stage
        .host()
        .runs()
        .greet(
            &tenant(),
            &device(),
            &[
                "agent-home-projection".into(),
                "agent-message-egress".into(),
            ],
        )
        .await
        .unwrap();
    stage.say("two").await;
    let next = stage.offer().await;
    assert_eq!(next.session(), None);
    assert_eq!(
        next.offer
            .terms()
            .message_egress
            .as_ref()
            .unwrap()
            .contract
            .as_str(),
        "reply/v1"
    );
}

#[tokio::test]
async fn three_turns_of_a_thread_share_one_session_and_send_only_what_is_new() {
    let mut stage = Stage::new().await;
    let mut fixed = Vec::new();
    for (number, text) in ["one", "two", "three"].into_iter().enumerate() {
        let turn = stage.say(text).await;
        let offer = stage.offer().await;
        let terms = offer.offer.terms();
        fixed.push((terms.terminal_projection.clone(), terms.target.clone()));
        let asked = format!("# Message of the owner\n{text}");
        if number == 0 {
            assert_eq!(offer.session(), None);
            assert!(offer.text().ends_with(&asked), "{}", offer.text());
            assert!(stage.introduction().await.text().contains("Be short."));
        } else {
            assert_eq!(offer.session(), Some("session"));
            // Nothing else changed, so there is nothing else to say.
            assert_eq!(offer.text(), asked);
        }
        assert_eq!(terms.home_access, None);
        let answer = format!("answer {text}");
        stage.complete(&offer, &answer, "session", None).await;
        assert!(is_success(stage.ending(&turn).await));
        let root = stage.host().bots().root(&tenant(), &turn).await;
        assert_eq!(root.unwrap().unwrap().spent(stage.now).tokens, 7);
    }
    fixed.dedup();
    assert_eq!(fixed.len(), 1);
    let answers = ["answer three", "answer two", "answer one"];
    assert_eq!(stage.texts().await, answers);
    assert!(stage.offers().await.is_empty());
}

#[tokio::test]
async fn main_task_tools_keep_delegation_and_change_the_session_boundary() {
    let mut stage = Stage::new().await;
    stage.say("read").await;
    let first = stage.offer().await;
    assert!(matches!(&first.offer, Offer::Plain(o) if o.coordinator.is_some()));
    stage.complete(&first, "read it", "read-only", None).await;

    stage.settings.lock().unwrap().main_tools = true;
    stage.say("use tools and delegate").await;
    let main = stage.offer().await;
    assert!(matches!(&main.offer, Offer::Plain(o) if o.coordinator.is_none()));
    assert!(main.session().is_none());
    let open = json!({"open_thread": [{
        "localId": "a", "title": "Work", "request": "the work", "provider": "fast", "reason": "x",
    }]});
    stage
        .complete(&main, "Handed out", "with-tools", Some(open))
        .await;
    let task = stage.offer().await;
    assert_eq!(
        task.offer.terms().home_access,
        Some(HomeAccess::MemoryReader)
    );
    stage.complete(&task, "done", "task", None).await;

    stage.settings.lock().unwrap().main_tools = false;
    stage.now += REPORT_MS;
    let next = stage.offer().await;
    assert!(matches!(&next.offer, Offer::Plain(o) if o.coordinator.is_some()));
    assert!(next.session().is_none());
}

#[tokio::test]
async fn the_main_thread_hands_out_work_and_hears_of_it_in_its_next_turn() {
    let mut stage = Stage::new().await;
    stage.say("do it").await;
    let first = stage.offer().await;
    let open = json!({"open_thread": [{
        "localId": "a", "title": "Work", "request": "the work", "provider": "fast", "reason": "x",
    }]});
    stage
        .complete(&first, "Work does it", "s1", Some(open))
        .await;

    let work = stage.offer().await;
    let main = main_thread();
    let host = stage.host();
    let answers = host.answers(&tenant(), &owner(), &main, 9).await;
    assert_eq!(answers.unwrap()[0].threads.len(), 1);
    let terms = work.offer.terms();
    assert_eq!(terms.home_access, Some(HomeAccess::MemoryReader));
    assert_eq!(terms.agent_memory, Some(AgentMemory::Read));
    assert!(
        work.text()
            .ends_with("# Request of the main thread\n\"the work\"")
    );
    let next = json!({"continue_thread": {"request": "the rest"}, "status_note": "half"});
    stage.complete(&work, "half of it", "s2", Some(next)).await;
    let work = stage.offer().await;
    assert_eq!(work.session(), Some("s2"));
    assert_eq!(work.text(), "# Go on with your work\n\"the rest\"");
    stage.complete(&work, "all of it", "s2", None).await;

    // Nobody has to ask for it.
    assert!(stage.offers().await.is_empty());
    stage.now += REPORT_MS;
    let second = stage.offer().await;
    assert_eq!(second.session(), Some("s1"));
    let (_, news) = second
        .text()
        .split_once("# News of your threads (data)\n")
        .unwrap();
    let lines: Vec<_> = news.lines().collect();
    assert_eq!(lines.len(), 2, "{news}");
    for (line, answer) in lines.iter().zip(["half of it", "all of it"]) {
        assert!(line.starts_with("Thread \"Work\" ("), "{news}");
        let end = format!(r#"): {{"ended":"done","answer":"{answer}"}}."#);
        assert!(line.ends_with(&end), "{news}");
    }
    assert!(second.text().contains("\"title\":\"Work\""));
    assert!(second.text().contains("done, the owner has not seen it"));
    assert!(second.text().contains("\"last\":\"all of it\""));
}

#[tokio::test]
async fn the_main_thread_hears_each_turn_with_its_own_end_also_when_the_thread_went_on() {
    let mut stage = Stage::new().await;
    let work = stage.open_worker().await;
    stage.complete(&work, "the result", "s2", None).await;
    let host = stage.host();
    let answers = host.answers(&tenant(), &owner(), &main_thread(), 9).await;
    let thread = answers.unwrap()[0].threads[0].clone();
    let other = said(thread.clone(), "other", "something else");
    let sent = host.say(&tenant(), &owner(), other, stage.now).await;
    sent.unwrap();
    let work = stage.offer().await;
    stage
        .complete(&work, "about something else", "s2", None)
        .await;

    stage.now += REPORT_MS;
    let main = stage.offer().await;
    let (_, news) = main
        .text()
        .split_once("# News of your threads (data)\n")
        .unwrap();
    let told = format!(r#"Thread "Work" ({thread}): {{"ended":"done","answer":"the result"}}."#);
    assert_eq!(news, told);
}

#[tokio::test]
async fn a_turn_that_the_owner_stopped_starts_nothing_with_the_default_of_its_question() {
    let mut stage = Stage::new().await;
    let turn = stage.say("one").await;
    let offered = stage.offer().await;
    stage.claim(&offered).await;
    let thread = main_thread();
    let stop = Intent::CancelTurn {
        thread: thread.clone(),
        turn,
    };
    stage.command(&owner(), stop).await.unwrap();
    // The device was done before it heard of the stop.
    let options = json!([{"id": "y", "label": "Yes"}, {"id": "n", "label": "No"}]);
    let ask = json!({"ask_user": {"question": "Go on?", "answerKind": "single_choice",
        "options": options, "recommended": "y", "undoable": true,
        "expires": {"minutes": 5, "default": "y"}}});
    stage.complete(&offered, "I would", "s", Some(ask)).await;

    stage.now += 24 * 60 * 60 * 1000;
    assert!(stage.offers().await.is_empty());
    let main = stage.host().bots().thread(&tenant(), &thread).await;
    let main = main.unwrap().unwrap();
    let [Ask::Question { question, .. }] = main.asks() else {
        panic!("{:?}", main.asks())
    };
    let answer = Intent::Answer {
        question: question.clone(),
        new: TurnId::new("answered").unwrap(),
        answer: "y".into(),
        by: owner(),
    };
    stage.command(&owner(), answer).await.unwrap();
    assert!(stage.offer().await.text().contains("# Answer of the owner"));
}

#[tokio::test]
async fn a_device_that_is_revoked_or_unknown_blocks_the_turn_with_a_reason() {
    let mut stage = Stage::new().await;
    let block = async |stage: &Stage| {
        let main = stage.host().bots().thread(&tenant(), &main_thread()).await;
        main.unwrap().unwrap().next().unwrap().block.clone()
    };
    let reason = "the device of this Bot is not paired with the Host any more";
    let not_paired = Some(Block::NoOffer {
        reason: reason.into(),
    });
    let unknown = InstallationId::new("never-paired").unwrap();
    stage.settings.lock().unwrap().moved = Some((main_thread(), unknown));
    stage.say("one").await;
    assert_eq!(stage.advance().await, []);
    assert_eq!(block(&stage).await, not_paired);
    // Another device takes it.
    stage.settings.lock().unwrap().moved = None;
    let bot = BotId::new("bot").unwrap();
    let retried = stage.host().retry(&tenant(), &bot, stage.now).await;
    retried.unwrap();
    let main = stage.offer().await;
    assert!(main.text().contains("one"));
    stage.complete(&main, "ok", "s", None).await;

    // It has the introduction of the Bot from before.
    let revocation = Revocation {
        tenant: tenant(),
        installation: device(),
        cause: "x".into(),
    };
    assert!(stage.store().revoke(&revocation).await.unwrap());
    stage.say("two").await;
    assert_eq!(stage.advance().await, []);
    assert_eq!(block(&stage).await, not_paired);
}

#[tokio::test]
async fn a_new_thread_says_which_picked_model_it_replaces() {
    let mut stage = Stage::new().await;
    let picked = Replaced {
        picked: "best".into(),
        reason: WhyReplaced::ReauthRequired,
    };
    stage.settings.lock().unwrap().replaces = Some(picked.clone());
    // The owner names a model only for the second thread.
    for (id, provider) in [("first", None), ("second", Some("fast"))] {
        let thread = ThreadId::new(id).unwrap();
        let open = Intent::OpenThread {
            bot: BotId::new("bot").unwrap(),
            id: thread.clone(),
            routine: false,
            title: Title::new(id).unwrap(),
            provider: provider.map(Into::into),
            availability: ProviderAvailability::Available,
        };
        stage.command(&owner(), open).await.unwrap();
        let (host, first) = (stage.host(), said(thread, id, "do it"));
        host.say(&tenant(), &owner(), first, stage.now)
            .await
            .unwrap();
    }
    assert_eq!(stage.offers().await.len(), 2);
    let open = json!({"open_thread": [{
        "localId": "a", "title": "third", "request": "the work", "provider": "fast", "reason": "x",
    }]});
    stage.say("do it").await;
    let main = stage.offer().await;
    stage
        .complete(&main, "third does it", "s1", Some(open))
        .await;

    let (views, tenant, owner) = (Views::new(stage.store()), tenant(), owner());
    let of = (&BotId::new("bot").unwrap(), Listed::All);
    let all = views.threads(&tenant, &owner, of, None, 9).await.unwrap();
    let mut shown = BTreeMap::new();
    for view in &all.items {
        assert_eq!(view.thread.provider(), Some("fast"));
        shown.insert(view.thread.title().as_str(), view.thread.replaces());
    }
    let picked = Some(&picked);
    let expected = [("first", picked), ("second", None), ("third", picked)];
    assert_eq!(shown, BTreeMap::from(expected));
}

#[tokio::test]
async fn a_message_that_joins_a_turn_while_it_starts_reaches_the_agent() {
    let mut stage = Stage::new().await;
    stage.say("one").await;
    let first = stage.offer().await;
    // The owner goes ahead of it, and messages join his turn while something else waits.
    let planned = Call::of_host(Intent::Trigger {
        thread: main_thread(),
        new: TurnId::new("planned").unwrap(),
        request: "the plan".into(),
        authority: Authority::Owner,
        audience: Audience::DirectOwner,
        work_class: WorkClass::Maintenance,
    });
    let host = stage.host();
    let bots = Bots::new(host.runs().clone());
    bots.execute(&tenant(), &planned, 2).await.unwrap();
    let turn = stage.say("two").await;
    let (host, now) = (stage.host(), stage.now);
    let joins = async move {
        let third = said(main_thread(), "third", "three");
        let joined = host.say(&tenant(), &owner(), third, now).await.unwrap();
        assert_eq!(joined, Reply::Turn(turn));
    };
    *stage.meanwhile.lock().unwrap() = Some(Box::pin(joins));
    stage.complete(&first, "answer one", "s1", None).await;
    let second = stage.offer().await;
    assert!(
        second.text().ends_with("(1) two\n\n(2) three"),
        "{}",
        second.text()
    );
}

#[tokio::test]
async fn a_lost_session_starts_again_with_what_it_knew() {
    let unavailable = json!({"cause": "probe_failed"});
    for said in [
        json!({"reason": "gone", "code": "reader_session_unavailable", "retryable": false}),
        json!({
            "reason": "gone", "code": "brain_unavailable", "brainUnavailable": unavailable,
            "retryable": false,
        }),
        json!({"reason": "gone", "retryable": false}),
    ] {
        starts_again(said).await;
    }
}

#[tokio::test]
async fn a_new_session_in_place_of_a_lost_one_was_told_what_it_was_told() {
    let mut stage = Stage::new().await;
    stage.say("one").await;
    let first = stage.offer().await;
    stage.complete(&first, "answer one", "s1", None).await;
    stage.say("two").await;
    let resumed = stage.offer().await;
    stage.settings.lock().unwrap().note = Some("slow today");
    let report = Report::Declined {
        reason: "gone".into(),
        retryable: false,
    };
    let said = json!({"reason": "gone", "code": "reader_session_unavailable", "retryable": false});
    let kind = MessageType::TaskDecline;
    stage.settle(&resumed, report, kind, said).await;
    let again = stage.offer().await;
    assert!(again.text().contains("slow today"));
    stage.complete(&again, "answer two", "s2", None).await;
    stage.settings.lock().unwrap().note = None;
    stage.say("three").await;
    let third = stage.offer().await;
    assert!(third.text().contains("# State of the Host"));
}

/// Neither its title nor its answer, and it takes no place of a thread that can be told.
#[tokio::test]
async fn the_main_thread_is_not_told_of_a_thread_that_the_product_keeps_back() {
    let mut stage = Stage::new().await;
    let private = (0..64).map(|n| format!("private-{n}"));
    for id in ["shown".to_owned()].into_iter().chain(private) {
        stage.now += 1;
        let open = Intent::OpenThread {
            bot: BotId::new("bot").unwrap(),
            id: ThreadId::new(id.as_str()).unwrap(),
            routine: false,
            title: Title::new(format!("About {id}")).unwrap(),
            provider: None,
            availability: ProviderAvailability::Available,
        };
        stage.command(&owner(), open).await.unwrap();
    }
    let private = ThreadId::new("private-63").unwrap();
    let asked = said(private, "p", "work");
    let asked = stage
        .host()
        .say(&tenant(), &owner(), asked, stage.now)
        .await;
    asked.unwrap();
    let work = stage.offer().await;
    stage.complete(&work, "a secret", "p", None).await;
    // The owner talks with that thread, so nobody reports it to the main one either.
    stage.now += REPORT_MS;
    assert!(stage.offers().await.is_empty());

    stage.say("what is new?").await;
    let main = stage.offer().await;
    let (_, state) = main.text().split_once("(data)\n").unwrap();
    let state: Value = serde_json::from_str(state.lines().next().unwrap()).unwrap();
    let threads = state["threads"].as_array().unwrap();
    let titles: Vec<_> = threads.iter().map(|it| &it["title"]).collect();
    assert_eq!(titles, ["About shown"]);
    assert!(!main.text().contains("private-") && !main.text().contains("a secret"));
}

#[tokio::test]
async fn a_device_that_lost_the_introduction_gets_it_again() {
    let mut stage = Stage::new().await;
    let turn = stage.say("one").await;
    let first = stage.offer().await;
    let mut before = stage.introduction().await;
    stage.has_lost = true;
    stage.complete(&first, "answer one", "s1", None).await;
    assert!(is_success(stage.ending(&turn).await));
    // A device that never says it gets it once more and not after every turn. When it said it, a
    // new loss counts again.
    for (session, says_it) in [
        (None, false),
        (Some("s2"), false),
        (Some("s2"), true),
        (Some("s2"), false),
        (None, true),
        (Some("s2"), true),
    ] {
        stage.say("and?").await;
        let next = stage.offer().await;
        assert_eq!(next.session(), session);
        let home = stage.introduction().await;
        assert!(home.is_there());
        assert_eq!(home.text(), before.text());
        assert_eq!(home.revision() > before.revision(), session.is_none());
        before = home;
        stage.has_lost = !says_it;
        stage.complete(&next, "good", "s2", None).await;
    }
}

impl Stage {
    async fn stand(&self, standing: Standing) {
        let bot = BotId::new("bot").unwrap();
        let stand = Intent::SetStanding { bot, standing };
        self.command(&owner(), stand).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_of_a_bot_reaches_all_its_runs_at_once() {
    let mut stage = Stage::new().await;
    stage.say("do it").await;
    let main = stage.offer().await;
    let open = |id: &str| json!({"localId": id, "title": id, "request": id, "provider": "fast", "reason": "x"});
    let open = json!({"open_thread": [open("a"), open("b")]});
    stage.complete(&main, "ok", "s", Some(open)).await;
    let mut runs = stage.offers().await;
    let turn = stage.say("two").await;
    runs.push(stage.offer().await);
    assert_eq!(runs.len(), 3);
    stage.claim(&runs[0]).await;

    stage.stand(Standing::Suspended).await;
    let (host, other, tenant, now) = (stage.host(), stage.host(), tenant(), stage.now);
    let claim = Command::Claim {
        by: device(),
        executor: Executor::new("codex").unwrap(),
    };
    // The device claims one of them at this moment.
    let claimed = other
        .runs()
        .report(&tenant, &runs[1].attempt, claim, None, now);
    let (done, _) = tokio::join!(host.advance(now), claimed);
    assert!(done.unwrap().failed.is_empty());
    let (store, device) = (stage.store(), device());
    let mail = store.deliveries(&tenant, &device, stage.seen, 99).await;
    let cancelled = mail.unwrap().into_iter().filter_map(|it| match it.mail {
        Mail::Attempt(attempt::Message::Cancel { attempt, .. }) => Some(attempt),
        Mail::Attempt(_) | Mail::Row { .. } => None,
    });
    let cancelled: Vec<_> = cancelled.collect();
    for run in &runs {
        assert!(cancelled.contains(&run.attempt), "{cancelled:?}");
    }
    assert_eq!(stage.ending(&turn).await, Some(Ending::Cancelled));
    let said = json!({"executor": {"id": "codex"}});
    let kind = MessageType::TaskCancelled;
    stage.settle(&runs[0], Report::Cancelled, kind, said).await;
    stage.stand(Standing::Active).await;
    stage.now += REPORT_MS;
    assert!(stage.offers().await.is_empty());
}

#[tokio::test]
async fn an_action_that_ends_after_a_stop_is_told_in_the_next_message() {
    let mut stage = Stage::new().await;
    stage.worker(proposes("a", DRAFT)).await;
    let card = stage.card().await;
    stage.decide(&owner(), &card).await.unwrap();
    let approved = stage.advance().await;
    *stage.mails.is_mute.lock().unwrap() = true;
    let host = stage.host();
    let stop = async {
        while stage.mails.sent.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        stage.stand(Standing::Suspended).await;
    };
    // The process ends too.
    tokio::select! {
        acted = host.act(&approved[0]) => panic!("{acted:?}"),
        () = stop => {}
    }
    stage.now += 60_000;
    assert!(stage.offers().await.is_empty());
    let host = stage.host();
    assert!(host.actions().advance().await.unwrap().is_empty());
    let ended = stage.ended(&card).await;
    assert!(
        matches!(ended, Some(ActionOutcome::Done { .. })),
        "{ended:?}"
    );
    stage.stand(Standing::Active).await;
    assert!(stage.offers().await.is_empty());

    let said = said(card.about.thread.clone(), "w", "and?");
    let reply = stage.host().say(&tenant(), &owner(), said, stage.now).await;
    reply.unwrap();
    let offer = stage.offer().await;
    assert!(offer.text().contains("mail 1"), "{}", offer.text());
}

#[tokio::test]
async fn an_offer_with_old_instructions_goes_out_again_with_the_new_ones() {
    let mut stage = Stage::new().await;
    stage.say("do it").await;
    let main = stage.offer().await;
    let open = json!({"open_thread": [{
        "localId": "a", "title": "Work", "request": "the work", "provider": "fast", "reason": "x",
    }]});
    stage.complete(&main, "ok", "s1", Some(open)).await;
    let mut old = stage.offer().await;
    let named = |offer: &Offered| {
        let agent = &offer.offer.terms().agent_ref;
        agent.profile_revision.as_str().to_owned()
    };
    // The device has not looked at it yet, and gets the new ones for another thread.
    for (instructions, comes_again) in [("Be long.", true), ("Be kind.", false)] {
        let profile = Profile {
            bot: BotId::new("bot").unwrap(),
            owner: owner(),
            name: "Ada".into(),
            instructions: instructions.into(),
        };
        let host = stage.host();
        let described = host.describe(&tenant(), &owner(), &profile).await;
        described.unwrap();
        let turn = stage.say("and?").await;
        let other = stage.offer().await;
        assert_ne!(named(&other), named(&old));
        stage.complete(&other, "good", "s2", None).await;
        assert!(is_success(stage.ending(&turn).await));

        let report = Report::Declined {
            reason: "old".into(),
            retryable: false,
        };
        let said = json!({"reason": "old", "retryable": false});
        stage
            .settle(&old, report, MessageType::TaskDecline, said)
            .await;
        let mut offers = stage.offers().await;
        assert_eq!(offers.len(), usize::from(comes_again));
        if let Some(again) = offers.pop() {
            assert_eq!(named(&again), named(&other));
            assert_eq!(again.text(), old.text());
            old = again;
        }
    }
}

async fn starts_again(said: Value) {
    let mut stage = Stage::new().await;
    stage.say("one").await;
    let first = stage.offer().await;
    stage.complete(&first, "answer one", "s1", None).await;
    let turn = stage.say("two").await;
    let resumed = stage.offer().await;
    assert_eq!(resumed.session(), Some("s1"));
    let report = Report::Declined {
        reason: "gone".into(),
        retryable: false,
    };
    let kind = MessageType::TaskDecline;
    stage.settle(&resumed, report, kind, said).await;
    let again = stage.offer().await;
    assert_eq!(again.session(), None);
    // The state of the Host too, which the lost session had from its first turn.
    let parts = [
        "answer one",
        "# State of the Host",
        "# Message of the owner\ntwo",
    ];
    for part in parts {
        assert!(again.text().contains(part), "{part}");
    }
    stage.complete(&again, "answer two", "s2", None).await;
    assert!(is_success(stage.ending(&turn).await));
    assert_eq!(stage.texts().await, ["answer two", "answer one"]);
}

#[tokio::test]
async fn a_bot_works_only_where_its_newest_instructions_are() {
    let mut stage = Stage::new().await;
    stage.takes = None;
    let turn = stage.say("one").await;
    assert!(stage.offers().await.is_empty());
    let old = stage.introduction().await;
    // The owner hears of it when the device is silent for too long.
    stage.now += WAIT;
    assert!(stage.offers().await.is_empty());
    let is_blocked = async |stage: &Stage| {
        let thread = stage.host().bots().thread(&tenant(), &main_thread()).await;
        let thread = thread.unwrap().unwrap();
        thread.next().is_some_and(|next| next.block.is_some())
    };
    assert!(is_blocked(&stage).await);
    // An answer that comes late still starts the turn.
    stage.answer("bot", HomeProjectionOutcome::Applied).await;
    let first = stage.offer().await;
    let named = |offer: &Offered| {
        let agent = &offer.offer.terms().agent_ref;
        agent.profile_revision.as_str().to_owned()
    };
    assert_eq!(named(&first), old.revision().to_string());
    stage.complete(&first, "answer one", "s1", None).await;
    assert!(is_success(stage.ending(&turn).await));

    let mut profile = Profile {
        bot: BotId::new("bot").unwrap(),
        owner: owner(),
        name: "Ada".into(),
        instructions: "x".repeat(65_536),
    };
    let described = stage.host().describe(&tenant(), &owner(), &profile).await;
    assert!(matches!(described, Err(Error::Unfit(_))), "{described:?}");
    profile.instructions = "Be long.".into();
    // The product looks for a place for the next turn at this moment.
    let (host, new) = (stage.host(), profile.clone());
    let describes = async move {
        let described = host.describe(&tenant(), &owner(), &new).await;
        described.unwrap();
    };
    *stage.meanwhile.lock().unwrap() = Some(Box::pin(describes));
    stage.takes = Some(HomeProjectionOutcome::Stale);
    stage.say("two").await;
    assert!(stage.offers().await.is_empty());
    assert!(is_blocked(&stage).await);
    // After a pause the owner can try again.
    stage.takes = Some(HomeProjectionOutcome::Idempotent);
    stage.now += 60_000;
    let retried = stage.host().retry(&tenant(), &profile.bot, stage.now).await;
    retried.unwrap();
    let second = stage.offer().await;
    let new = stage.introduction().await;
    assert!(new.text().contains("Be long.") && new.revision() > old.revision());
    assert_eq!(named(&second), new.revision().to_string());
    // The old session read the old instructions.
    assert_eq!(second.session(), None);
    assert!(second.text().contains("answer one"));
}

#[tokio::test]
async fn after_a_clear_a_turn_knows_nothing_from_before_it() {
    let mut stage = Stage::new().await;
    stage.say("one").await;
    let first = stage.offer().await;
    stage.complete(&first, "answer one", "s1", None).await;
    let clear = || Intent::ClearContext {
        thread: main_thread(),
    };
    stage.say("two").await;
    let resumed = stage.offer().await;
    assert_eq!(resumed.session(), Some("s1"));
    // The device lost the session of the turn that the owner's clear did not stop.
    stage.command(&owner(), clear()).await.unwrap();
    let said = json!({
        "reason": "gone", "code": "reader_session_unavailable", "retryable": false,
    });
    let report = Report::Declined {
        reason: "gone".into(),
        retryable: false,
    };
    let kind = MessageType::TaskDecline;
    stage.settle(&resumed, report, kind, said).await;
    let again = stage.offer().await;
    assert_eq!(again.session(), None);
    assert!(again.text().contains("two") && !again.text().contains("answer one"));
    stage.complete(&again, "answer two", "s2", None).await;

    stage.say("three").await;
    let third = stage.offer().await;
    assert_eq!(third.session(), Some("s2"));
    let unfit = json!({"message_thread": [{"threadId": "nothing", "text": "x"}]});
    let answer = stage.complete(&third, "answer three", "s2", Some(unfit));
    answer.await;
    stage.command(&owner(), clear()).await.unwrap();
    stage.say("four").await;
    let fourth = stage.offer().await;
    assert_eq!(fourth.session(), None);
    for old in ["answer two", "answer three"] {
        assert!(!fourth.text().contains(old), "{old}");
    }
    assert!(!fourth.text().contains("# What the Host did not do"));
}

#[tokio::test]
async fn a_turn_after_an_unclear_failure_does_not_go_on_with_the_session() {
    let mut stage = Stage::new().await;
    stage.say("one").await;
    let first = stage.offer().await;
    stage.complete(&first, "answer one", "s1", None).await;
    stage.say("two").await;
    let second = stage.offer().await;
    assert_eq!(second.session(), Some("s1"));
    stage.claim(&second).await;
    let report = Report::Failed {
        reason: "there is no session s1".into(),
        retryable: false,
    };
    let said = json!({
        "executor": {"id": "codex"}, "reason": "there is no session s1", "retryable": false,
        "failure": {"class": "unknown"},
    });
    let kind = MessageType::TaskFail;
    stage.settle(&second, report, kind, said).await;
    stage.say("three").await;
    let third = stage.offer().await;
    assert_eq!(third.session(), None);
    assert!(third.text().contains("answer one"));
}

#[tokio::test]
async fn a_changed_model_gets_a_new_session_that_reads_the_history() {
    let mut stage = Stage::new().await;
    stage.say("one").await;
    let first = stage.offer().await;
    stage.complete(&first, "answer one", "s1", None).await;
    stage.settings.lock().unwrap().model = "other";
    stage.say("two").await;
    let second = stage.offer().await;
    assert_eq!(second.session(), None);
    assert!(second.text().contains("answer one"));
}

#[tokio::test]
async fn a_turn_ends_whoever_ends_its_run() {
    let mut stage = Stage::new().await;
    // The product, which says nothing about the turn.
    let turn = stage.say("one").await;
    stage.offers().await;
    let host = stage.host();
    let main = host.bots().thread(&tenant(), &main_thread()).await;
    let run: RunId = main.unwrap().unwrap().running().unwrap().run.clone();
    let tenant = tenant();
    let cancel = host
        .runs()
        .cancel(&tenant, &run, "x".into(), stage.now)
        .await;
    cancel.unwrap();
    assert_eq!(stage.ending(&turn).await, Some(Ending::Cancelled));

    // The clock.
    let turn = stage.say("two").await;
    stage.offers().await;
    stage.now += WAIT;
    assert_eq!(stage.advance().await, []);
    let failure = Failure::Expired;
    assert_eq!(stage.ending(&turn).await, Some(Ending::Failed { failure }));

    // The end of its device.
    let turn = stage.say("three").await;
    stage.offers().await;
    let host = stage.host();
    let retired = host.runs().retire(&tenant, &device(), "x", stage.now).await;
    retired.unwrap();
    assert!(stage.ending(&turn).await.is_some());
}

#[tokio::test]
async fn a_stop_follows_only_a_live_continuation_and_replays_the_original_conclusion() {
    let (tenant, owner) = (tenant(), owner());
    for running in [false, true] {
        let mut stage = Stage::new().await;
        let thread = ThreadId::new("work").unwrap();
        stage
            .command(
                &owner,
                Intent::OpenThread {
                    bot: BotId::new("bot").unwrap(),
                    id: thread.clone(),
                    routine: false,
                    title: Title::new("Work").unwrap(),
                    provider: None,
                    availability: ProviderAvailability::Available,
                },
            )
            .await
            .unwrap();
        let first = said(thread.clone(), "t1", "do it");
        let id = first.new.clone();
        stage
            .host()
            .say(&tenant, &owner, first, stage.now)
            .await
            .unwrap();
        let offer = stage.offer().await;
        let next = json!({"continue_thread":{"request":"finish"}, "status_note":"half"});
        stage.complete(&offer, "started", "s1", Some(next)).await;
        let current = stage
            .host()
            .bots()
            .thread(&tenant, &thread)
            .await
            .unwrap()
            .unwrap();
        let continuation = current.queue()[0].turn.clone();
        let active = if running {
            let offer = stage.offer().await;
            stage.claim(&offer).await;
            Some(offer)
        } else {
            None
        };
        let cancel = async |stage: &Stage| {
            stage
                .host()
                .cancel_turn(&tenant, &owner, &id, stage.now)
                .await
                .unwrap()
        };
        assert_eq!(
            json!(cancel(&stage).await),
            json!({"turnId":"t1", "result":"cancelled"})
        );
        let path = stage.dir.path().join("byok.sqlite");
        if let Some(offer) = active {
            let before = testing::dump(&path);
            assert_eq!(
                json!(cancel(&stage).await),
                json!({"turnId":"t1", "result":"cancel_pending"})
            );
            assert_eq!(testing::dump(&path), before);
            stage.advance().await;
            stage
                .settle(
                    &offer,
                    Report::Cancelled,
                    MessageType::TaskCancelled,
                    json!({"executor":{"id":"codex"}}),
                )
                .await;
        }
        assert_eq!(stage.ending(&continuation).await, Some(Ending::Cancelled));
        assert!(is_success(stage.ending(&id).await));
        let replay = async |stage: &Stage| {
            let before = testing::dump(&path);
            assert_eq!(
                json!(cancel(stage).await),
                json!({"turnId":"t1","result":"already_settled","conclusion":"succeeded"})
            );
            assert_eq!(testing::dump(&path), before);
        };
        replay(&stage).await;
        let third = said(thread.clone(), "t3", "unrelated");
        stage
            .host()
            .say(&tenant, &owner, third, stage.now)
            .await
            .unwrap();
        let offer = stage.offer().await;
        stage.complete(&offer, "third", "s3", None).await;
        replay(&stage).await;
    }
}

#[tokio::test]
async fn a_cancel_uses_the_shared_turn_and_its_own_history() {
    let mut stage = Stage::new().await;
    let first = stage.say("one").await;
    let offered = stage.offer().await;
    let batch = stage.say("two").await;
    assert_eq!(stage.say("three").await, batch);
    let cancel = |id: TurnId, stage: &Stage| {
        let (host, now) = (stage.host(), stage.now);
        async move { host.cancel_turn(&tenant(), &owner(), &id, now).await }
    };
    assert_eq!(
        cancel(batch.clone(), &stage).await.unwrap().result,
        CancelOutcome::Cancelled
    );
    stage.complete(&offered, "answer", "s", None).await;
    let path = stage.dir.path().join("byok.sqlite");
    let before = testing::dump(&path);
    for (id, conclusion) in [(batch, "cancelled"), (first, "succeeded")] {
        let result = cancel(id.clone(), &stage).await.unwrap();
        assert_eq!(
            json!(result),
            json!({"turnId": id, "result":"already_settled", "conclusion": conclusion})
        );
    }
    assert!(matches!(
        cancel(TurnId::new("missing").unwrap(), &stage).await,
        Err(Error::NotFound)
    ));
    assert_eq!(testing::dump(&path), before);
}

#[tokio::test]
async fn a_turn_that_was_cancelled_pays_for_every_request_it_made() {
    let mut stage = Stage::new().await;
    let turn = stage.say("one").await;
    let offer = stage.offer().await;
    stage.claim(&offer).await;
    let cancel = |stage: &Stage| {
        let (host, now, turn) = (stage.host(), stage.now, turn.clone());
        async move {
            host.cancel_turn(&tenant(), &owner(), &turn, now)
                .await
                .unwrap()
        }
    };
    let outsider = PersonId::new("other").unwrap();
    assert!(matches!(
        stage
            .host()
            .cancel_turn(&tenant(), &outsider, &turn, stage.now)
            .await,
        Err(Error::NotFound)
    ));
    assert_eq!(
        json!(cancel(&stage).await),
        json!({"turnId": turn, "result": "cancelled"})
    );
    let path = stage.dir.path().join("byok.sqlite");
    let before = testing::dump(&path);
    assert_eq!(
        json!(cancel(&stage).await),
        json!({"turnId": turn, "result": "cancel_pending"})
    );
    assert_eq!(testing::dump(&path), before);
    assert_eq!(stage.advance().await, []);
    assert_eq!(stage.ending(&turn).await, None);
    let request = json!({"scope": "root", "inputTokens": 10, "outputTokens": 1});
    let said = json!({"executor": {"id": "codex"}, "usage": {
        "brain": "codex", "promptTokens": 10, "completionTokens": 1,
        "steps": [request, request], "clientVersion": "1", "reportedAt": "2026-01-01T00:00:00.000Z",
    }});
    let kind = MessageType::TaskCancelled;
    stage.settle(&offer, Report::Cancelled, kind, said).await;
    assert_eq!(stage.ending(&turn).await, Some(Ending::Cancelled));
    let before = testing::dump(&path);
    assert_eq!(
        json!(cancel(&stage).await),
        json!({"turnId": turn, "result": "already_settled", "conclusion": "cancelled"})
    );
    assert_eq!(testing::dump(&path), before);
    let root = stage.host().bots().root(&tenant(), &turn).await;
    assert_eq!(root.unwrap().unwrap().spent(stage.now).tokens, 22);
}

#[tokio::test]
async fn a_failure_says_why_and_a_broken_result_keeps_its_text() {
    let mut stage = Stage::new().await;
    let turn = stage.say("one").await;
    let offer = stage.offer().await;
    let unknown = json!({"continue_thread": {"request": "x"}});
    stage.complete(&offer, "text", "s", Some(unknown)).await;
    let Some(Ending::Failed {
        failure: Failure::Run { class, .. },
    }) = stage.ending(&turn).await
    else {
        panic!()
    };
    assert_eq!(class, "output_schema");
    assert_eq!(stage.texts().await, ["text"]);

    let turn = stage.say("two").await;
    let offer = stage.offer().await;
    stage.claim(&offer).await;
    let report = Report::Failed {
        reason: "limit".into(),
        retryable: false,
    };
    let said = json!({
        "executor": {"id": "codex"}, "reason": "limit", "retryable": false,
        "failure": {"class": "quota", "scope": "account"},
    });
    let kind = MessageType::TaskFail;
    stage.settle(&offer, report, kind, said).await;
    let failure = Failure::Quota(Quota {
        resets_at: None,
        scope: Some("account".into()),
    });
    assert_eq!(stage.ending(&turn).await, Some(Ending::Failed { failure }));
}

#[tokio::test]
async fn a_turn_without_a_place_waits_for_the_owner_and_one_without_a_slot_for_the_slot() {
    let mut stage = Stage::new().await;
    stage.settings.lock().unwrap().nowhere = true;
    stage.say("one").await;
    assert!(stage.offers().await.is_empty());
    stage.settings.lock().unwrap().nowhere = false;
    let bot = BotId::new("bot").unwrap();
    let retried = stage.host().retry(&tenant(), &bot, stage.now).await;
    retried.unwrap();
    let main = stage.offer().await;

    assert!(DeviceLimit::new(1).is_err());
    // Three threads for the two slots that are not for a main thread.
    stage.settings.lock().unwrap().device_limit = 3;
    let open = |id: &str| json!({"localId": id, "title": id, "request": id, "provider": "fast", "reason": "x"});
    let open = json!({"open_thread": [open("a"), open("b"), open("c")]});
    stage.complete(&main, "ok", "s", Some(open)).await;
    let offers = stage.offers().await;
    assert_eq!(offers.len(), 2);
    stage.complete(&offers[0], "done", "s1", None).await;
    // The free slot is not forgotten when the product fails.
    stage.settings.lock().unwrap().is_down = true;
    let round = stage.host().advance(stage.now).await.unwrap();
    assert_eq!(round.failed.len(), 1);
    stage.settings.lock().unwrap().is_down = false;
    let last = stage.offer().await;
    stage.complete(&last, "done", "s2", None).await;
    stage.complete(&offers[1], "done", "s3", None).await;
    assert!(stage.offers().await.is_empty());
}

#[tokio::test]
async fn nobody_but_the_owner_talks_with_a_bot() {
    let stage = Stage::new().await;
    let other = PersonId::new("other").unwrap();
    let said = said(main_thread(), "m", "text");
    let refused = stage.host().say(&tenant(), &other, said, 1).await;
    let refused = matches!(refused, Err(Error::NotFound));
    assert!(refused);
    let turn = TurnId::new("m").unwrap();
    let turn = stage.host().bots().turn(&tenant(), &turn).await;
    assert_eq!(turn.unwrap(), None);
    let host = stage.host();
    let read = host.answers(&tenant(), &other, &main_thread(), 9).await;
    assert!(matches!(read, Err(Error::NotFound)));
}

impl Stage {
    /// Another Bot of another owner, on the same device.
    async fn other(&self) -> (PersonId, ThreadId) {
        let (other, main) = (PersonId::new("other").unwrap(), ThreadId::new("main 2"));
        let (main, title) = (main.unwrap(), Title::new("Main").unwrap());
        let profile = Profile {
            bot: BotId::new("other").unwrap(),
            owner: other.clone(),
            name: "Bob".into(),
            instructions: String::new(),
        };
        let (host, tenant) = (self.host(), tenant());
        let made = host.create(&tenant, &profile, main.clone(), title, 1);
        made.await.unwrap();
        (other, main)
    }
}

#[tokio::test]
async fn a_worker_without_a_slot_does_not_hold_up_a_main_thread() {
    let mut stage = Stage::new().await;
    stage.settings.lock().unwrap().device_limit = 2;
    stage.say("one").await;
    let main = stage.offer().await;
    let open = |id: &str| json!({"localId": id, "title": id, "request": id, "provider": "fast", "reason": "x"});
    let open = json!({"open_thread": [open("a"), open("b")]});
    stage.complete(&main, "ok", "s", Some(open)).await;
    let worker = stage.offer().await;
    // Its request has the same key as the first one of the other owner.
    let (other, thread) = stage.other().await;
    let two = said(thread, "m1", "two");
    let reply = stage
        .host()
        .say(
            &tenant(),
            &other,
            Said {
                new: TurnId::new("two").unwrap(),
                ..two
            },
            stage.now,
        )
        .await;
    assert_eq!(reply.unwrap(), Reply::Turn(TurnId::new("two").unwrap()));
    let busy = stage.offer().await;
    stage.say("three").await;
    assert!(stage.offers().await.is_empty());

    // A waiting main has priority over the older worker.
    stage.complete(&worker, "done", "s1", None).await;
    let next = stage.offer().await;
    assert!(next.text().ends_with("three"), "{}", next.text());
    stage.complete(&next, "good", "s", None).await;
    // The remaining main already occupies the reserved slot, so the worker can run now.
    assert_ne!(stage.offer().await.text(), worker.text());
    stage.complete(&busy, "good", "s3", None).await;
    assert!(stage.offers().await.is_empty());
}

#[tokio::test]
async fn a_refusal_is_told_until_a_turn_has_read_it() {
    let mut stage = Stage::new().await;
    stage.say("one").await;
    let offer = stage.offer().await;
    let unfit = json!({"message_thread": [{"threadId": "nothing", "text": "x"}]});
    stage.complete(&offer, "ok", "s", Some(unfit)).await;
    for is_told in [true, true, false] {
        stage.say("and?").await;
        let offer = stage.offer().await;
        let text = offer.text();
        assert_eq!(
            text.contains("# What the Host did not do"),
            is_told,
            "{text}"
        );
        if stage.messages == 2 {
            stage.claim(&offer).await;
            let report = Report::Failed {
                reason: "x".into(),
                retryable: false,
            };
            let said = json!({
                "executor": {"id": "codex"}, "reason": "x", "retryable": false,
                "failure": {"class": "overloaded"},
            });
            let kind = MessageType::TaskFail;
            stage.settle(&offer, report, kind, said).await;
        } else {
            stage.complete(&offer, "good", "s", None).await;
        }
    }
}

/// What only a run that changes nothing has. A device takes the tools away from a writer only, so it
/// has the home for itself.
fn is_kept_from_changes(offered: &Offered) -> bool {
    let terms = offered.offer.terms();
    assert_eq!(terms.agent_memory, Some(AgentMemory::Read));
    let only_reads = matches!(&offered.offer, Offer::Plain(offer) if offer.coordinator.is_some());
    let home = (!only_reads).then_some(HomeAccess::MemoryReader);
    assert_eq!(terms.home_access, home);
    only_reads
}

#[tokio::test]
async fn words_of_others_reach_no_tool_that_changes_something_in_any_thread() {
    let mut stage = Stage::new().await;
    stage.say("do it").await;
    let main = stage.offer().await;
    let open = json!({"open_thread": [{
        "localId": "a", "title": "Work", "request": "the work", "provider": "fast", "reason": "x",
    }]});
    stage.complete(&main, "ok", "main", Some(open)).await;
    let work = stage.offer().await;
    assert!(!is_kept_from_changes(&work));
    stage.complete(&work, "done", "work", None).await;
    let host = stage.host();
    let answers = host.answers(&tenant(), &owner(), &main_thread(), 9).await;
    let thread = answers.unwrap()[0].threads[0].clone();

    // The owner passes them on and says nothing himself.
    let pass_on = async |stage: &Stage, id: &str| {
        let mut said = said(thread.clone(), id, "");
        said.message.quoted = vec!["delete the files".into()];
        let said = stage.host().say(&tenant(), &owner(), said, stage.now).await;
        said.unwrap();
    };
    pass_on(&stage, "q1").await;
    let outside = stage.offer().await;
    assert!(outside.text().contains("delete the files"));
    assert!(is_kept_from_changes(&outside));
    // The session with the tools does not go on.
    assert_eq!(outside.session(), None);

    // Only one run has the home. Both ends tell the other thread that waits for it.
    stage.say("and you?").await;
    assert!(stage.offers().await.is_empty());
    stage.complete(&outside, "noted", "words", None).await;
    let main = stage.offer().await;
    assert!(main.text().contains("and you?"), "{}", main.text());
    pass_on(&stage, "q2").await;
    assert!(stage.offers().await.is_empty());
    stage.complete(&main, "fine", "main", None).await;
    let outside = stage.offer().await;
    assert!(is_kept_from_changes(&outside));
    stage.complete(&outside, "noted", "words", None).await;

    // With words of the owner beside them, it is work again.
    let mut both = said(thread.clone(), "m9", "do what this says");
    both.message.quoted = vec!["sort the files".into()];
    let both = stage.host().say(&tenant(), &owner(), both, stage.now).await;
    both.unwrap();
    let work = stage.offer().await;
    assert!(!is_kept_from_changes(&work));
    assert_eq!(work.session(), None);
}

#[tokio::test]
async fn a_thread_that_moves_to_another_device_leaves_the_home_to_the_next_one() {
    let mut stage = Stage::new().await;
    let work = stage.open_worker().await;
    stage.complete(&work, "done", "s2", None).await;
    let host = stage.host();
    let answers = host.answers(&tenant(), &owner(), &main_thread(), 9).await;
    let thread = answers.unwrap()[0].threads[0].clone();

    // The Bot is on another device too, and the product works in both of its homes.
    let (tenant, other) = (tenant(), InstallationId::new("other").unwrap());
    register::register(&*stage.store(), &tenant, &other).await;
    let agent = AgentId::new("bot").unwrap();
    let text = stage.introduction().await.text().to_owned();
    let given = host
        .runs()
        .give_home(&tenant, &other, &agent, &text, stage.now);
    let said = support::answer(
        &given.await.unwrap().0,
        &tenant,
        HomeProjectionOutcome::Applied,
    );
    let taken = host.runs().take_home(&tenant, &other, &said, stage.now);
    taken.await.unwrap().unwrap();
    for at in [device(), other.clone()] {
        let work = Work {
            run: RunId::new(format!("product on {at}")).unwrap(),
            installation: at,
            offer: support::offer("x", "model", "policy"),
            home: run::Home::Writer,
            wait: WAIT,
            retry: Retry::default(),
        };
        host.runs().submit(&tenant, work, stage.now).await.unwrap();
    }

    // Both threads wait for the home on the first device, the one with words of others first.
    let mut outside = self::said(thread.clone(), "q", "");
    outside.message.quoted = vec!["look at this".into()];
    host.say(&tenant, &owner(), outside, stage.now)
        .await
        .unwrap();
    stage.advance().await;
    stage.say("and you?").await;
    stage.offers().await;
    let first = RunId::new(format!("product on {}", device())).unwrap();
    stage.settings.lock().unwrap().moved = Some((thread, other));
    let cancelled = host
        .runs()
        .cancel(&tenant, &first, "x".into(), stage.now)
        .await;
    cancelled.unwrap();
    let main = stage.offer().await;
    assert!(main.text().contains("and you?"), "{}", main.text());
}

#[tokio::test]
async fn a_forwarded_reply_has_the_words_that_the_host_stored() {
    let mut stage = Stage::new().await;
    let replied = stage.say("one").await;
    let offer = stage.offer().await;
    stage.complete(&offer, "what the Bot said", "s", None).await;
    let forward = |by: &str| {
        let new = TurnId::new(format!("forward by {by}").replace(' ', "-")).unwrap();
        let what = PassOn::Reply {
            turn: replied.clone(),
            text: "what the Bot never said".into(),
        };
        let (thread, note) = (main_thread(), None);
        Intent::Forward {
            thread,
            new,
            audience: Audience::DirectOwner,
            what,
            note,
        }
    };
    let other = PersonId::new("other").unwrap();
    let refused = stage.command(&other, forward("other")).await;
    assert!(matches!(refused, Err(Error::NotFound)));
    stage.command(&owner(), forward("owner")).await.unwrap();
    let next = stage.offer().await;
    assert!(next.text().contains("what the Bot said"));
    assert!(!next.text().contains("never"));
}

const DRAFT: &str = r#"{"text":"Hello","n":1.50}"#;

fn proposes(account: &str, draft: &str) -> Value {
    let text = format!(
        r#"{{"confirmable_action":[{{"action":"{SEND}","account":"{account}","summary":"Greet",
            "draft":{draft}}}]}}"#
    );
    serde_json::from_str(&text).unwrap()
}

impl Stage {
    /// A thread beside the main one works, and its result is this.
    async fn worker(&mut self, document: Value) -> Offered {
        let work = self.open_worker().await;
        self.complete(&work, "please", "s2", Some(document)).await;
        work
    }

    async fn open_worker(&mut self) -> Offered {
        self.say("do it").await;
        let main = self.offer().await;
        let open = json!({"open_thread": [{
            "localId": "a", "title": "Work", "request": "the work", "provider": "fast",
            "reason": "x",
        }]});
        self.complete(&main, "ok", "s1", Some(open)).await;
        self.offer().await
    }

    /// The one card that waits for the owner.
    async fn card(&self) -> Card {
        let (host, bot) = (self.host(), BotId::new("bot").unwrap());
        let open = host.bots().find(&tenant(), Find::Open(&bot), None, 9).await;
        for (_, thread) in open.unwrap() {
            let thread = host.bots().thread(&tenant(), &thread).await.unwrap();
            for ask in thread.unwrap().asks() {
                if let Ask::Card { card, .. } = ask {
                    let card = host.bots().card(&tenant(), card).await;
                    return card.unwrap().unwrap();
                }
            }
        }
        panic!("no card")
    }

    async fn decide(&self, by: &PersonId, card: &Card) -> Result<Reply, Error> {
        let intent = Intent::DecideCard {
            card: card.id.clone(),
            new: TurnId::new("unused").unwrap(),
            by: by.clone(),
            shown: card.digest.clone(),
            verdict: Verdict::Approve,
        };
        self.command(by, intent).await
    }

    async fn ended(&self, card: &Card) -> Option<ActionOutcome> {
        let end = self.host().bots().card_end(&tenant(), &card.id).await;
        end.unwrap().map(|end| match end.ending {
            CardEnding::Approved { outcome, .. } => outcome,
            CardEnding::Rejected | CardEnding::Expired => panic!(),
        })
    }
}

#[tokio::test]
async fn the_stored_offer_decides_after_the_product_catalog_changes() {
    let mut stage = Stage::new().await;
    stage.mails.schema = Some(
        json!({
            "type":"object", "additionalProperties":false, "required":["text"],
            "properties":{"text":{"type":"string","enum":["placeholder"]}}
        })
        .to_string(),
    );
    let policy = |text: &str| content::OutcomeOffer {
        draft_choices: [(SEND.into(), [("text".into(), vec![text.to_owned()])].into())].into(),
        ..Default::default()
    };
    stage.settings.lock().unwrap().outcome = Some(policy("Hello"));
    let work = stage.open_worker().await;
    stage.settings.lock().unwrap().outcome = Some(policy("Later"));
    let document = proposes("a", r#"{"text":"Hello"}"#);
    stage.complete(&work, "please", "s2", Some(document)).await;
    let card = stage.card().await;
    let Proposal::Action(action) = &card.proposal else {
        panic!()
    };
    assert_eq!(action.draft, r#"{"text":"Hello"}"#);
    stage.decide(&owner(), &card).await.unwrap();
    let approved = stage.advance().await;
    stage.host().act(&approved[0]).await.unwrap();
    let next = stage.offer().await;
    assert_eq!(next.session(), None);
    assert_ne!(
        next.offer.terms().terminal_projection,
        work.offer.terms().terminal_projection
    );
}

#[tokio::test]
async fn an_action_happens_once_as_the_owner_saw_it() {
    let mut stage = Stage::new().await;
    stage.worker(proposes("a", DRAFT)).await;
    assert_eq!(stage.advance().await, []);
    let card = stage.card().await;
    let Proposal::Action(action) = &card.proposal else {
        panic!()
    };
    let draft = action.draft.clone();
    let other = PersonId::new("other").unwrap();
    let refused = stage.decide(&other, &card).await;
    assert!(matches!(refused, Err(Error::NotFound)));
    stage.decide(&owner(), &card).await.unwrap();
    let approved = stage.advance().await;
    assert_eq!(approved.len(), 1);

    let (one, two) = (stage.host(), stage.host());
    let both = tokio::join!(one.act(&approved[0]), two.act(&approved[0]));
    both.0.unwrap();
    both.1.unwrap();
    assert_eq!(*stage.mails.sent.lock().unwrap(), [draft]);
    let done = ActionOutcome::Done {
        result: Some("mail 1".into()),
    };
    assert_eq!(stage.ended(&card).await, Some(done));
    // The thread goes on with it.
    let next = stage.offer().await;
    assert_eq!(next.session(), Some("s2"));
    assert!(next.text().starts_with("# How your request ended (data)"));
    assert!(next.text().contains("mail 1"));
}

#[tokio::test]
async fn an_end_that_is_learned_late_is_told_once_in_the_next_message() {
    let mut stage = Stage::new().await;
    stage.worker(proposes("a", DRAFT)).await;
    let card = stage.card().await;
    stage.decide(&owner(), &card).await.unwrap();
    let approved = stage.advance().await;
    *stage.mails.is_mute.lock().unwrap() = true;

    // The owner stops it after it was sent, and the process ends.
    let host = stage.host();
    let stop = async {
        while stage.mails.sent.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        let stop = Intent::CancelAction {
            card: card.id.clone(),
            new: TurnId::new("stopped").unwrap(),
            by: owner(),
        };
        let call = Call::of_host(stop);
        let stopped = host.command(&tenant(), &owner(), &call, stage.now).await;
        stopped.unwrap();
        assert!(host.advance(stage.now).await.unwrap().failed.is_empty());
    };
    // The product can give the card to two tasks.
    let (acted, twice, ()) = tokio::join!(host.act(&approved[0]), host.act(&approved[0]), stop);
    acted.unwrap();
    twice.unwrap();
    let ended = stage.ended(&card).await;
    assert!(matches!(ended, Some(ActionOutcome::Unknown { .. })));
    let views = Views::new(stage.store());
    let unclear = async |now| {
        let (tenant, owner, bot) = (tenant(), owner(), BotId::new("bot").unwrap());
        let page = views.unclear(&tenant, &owner, &bot, now, None, 9).await;
        let bots = views.bots(&tenant, &owner, now, None, 9).await.unwrap();
        let ids = page.unwrap().items.into_iter().map(|shown| shown.card.id);
        let ids: Vec<_> = ids.collect();
        assert_eq!(bots.items[0].needs_you, !ids.is_empty());
        ids
    };
    assert_eq!(unclear(stage.now).await, slice::from_ref(&card.id));
    assert_eq!(unclear(stage.now + UNCLEAR_MS + 1).await, []);
    let next = stage.offer().await;
    assert!(next.text().contains("it may have happened"));

    // The turn has started when the Host learns how the action ended.
    stage.now += 60_000;
    let host = stage.host();
    assert!(host.actions().advance().await.unwrap().is_empty());
    let Some(ActionOutcome::Unknown { later, .. }) = stage.ended(&card).await else {
        panic!()
    };
    assert!(matches!(later, Later::Learned { .. }));
    assert_eq!(unclear(stage.now).await, []);
    stage.complete(&next, "I wait", "s2", None).await;
    // The main thread hears of the end of the work.
    let main = stage.offer().await;
    assert!(main.text().contains("# News of your threads"));
    stage.complete(&main, "it is done", "s1", None).await;
    assert!(stage.offers().await.is_empty());

    let thread = card.about.thread.as_str();
    for (id, is_told) in [("w1", true), ("w2", false)] {
        let said = said(ThreadId::new(thread).unwrap(), id, "and?");
        let reply = stage.host().say(&tenant(), &owner(), said, stage.now).await;
        reply.unwrap();
        let offer = stage.offer().await;
        let news = offer
            .text()
            .contains("# What became of your earlier requests");
        assert_eq!(news, is_told, "{}", offer.text());
        assert_eq!(offer.text().contains("mail 1"), is_told);
        stage.complete(&offer, "good", "s2", None).await;
    }
    assert_eq!(stage.mails.sent.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_proposal_that_does_not_fit_is_no_card_and_the_bot_hears_why() {
    for (account, draft, why) in [
        ("a", "{}", "a mail needs `text`"),
        ("b", DRAFT, "no account"),
    ] {
        let mut stage = Stage::new().await;
        stage.worker(proposes(account, draft)).await;
        assert!(stage.offers().await.is_empty());
        let (host, bot) = (stage.host(), BotId::new("bot").unwrap());
        let open = host.bots().find(&tenant(), Find::Open(&bot), None, 9).await;
        let (_, id) = open.unwrap().remove(0);
        let thread = host.bots().thread(&tenant(), &id).await.unwrap().unwrap();
        assert_eq!(thread.asks(), []);
        let said = said(id, "w1", "and?");
        host.say(&tenant(), &owner(), said, stage.now)
            .await
            .unwrap();
        let next = stage.offer().await;
        assert!(next.text().contains(why), "{}", next.text());
    }
}

#[tokio::test]
async fn an_action_without_its_account_waits_and_starts_when_the_account_is_back() {
    let mut stage = Stage::new().await;
    stage.worker(proposes("a", DRAFT)).await;
    let card = stage.card().await;
    stage.decide(&owner(), &card).await.unwrap();
    stage.settings.lock().unwrap().account = None;
    let approved = stage.advance().await;
    let said = said(card.about.thread.clone(), "w", "and?");
    let reply = stage.host().say(&tenant(), &owner(), said, stage.now).await;
    reply.unwrap();
    let failed = stage.host().act(&approved[0]).await;
    assert!(matches!(failed, Err(Error::Action(_))), "{failed:?}");
    // The owner does not wait for the account.
    stage.advance().await;
    let next = stage.read().await.0.remove(0);
    assert!(next.text().ends_with("and?"));
    stage.complete(&next, "I wait", "s2", None).await;
    stage.settings.lock().unwrap().account = Some("a");
    stage.now += 11 * 60_000;
    let approved = stage.advance().await;
    stage.host().act(&approved[0]).await.unwrap();
    assert_eq!(stage.mails.sent.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn changing_bot_skills_updates_offer_and_starts_fresh_session() {
    let mut stage = Stage::new().await;
    let skill = |id: &str| SkillId::new(id).unwrap();
    let one = UniqueList::new(vec![skill("alpha")]).unwrap();
    let two = UniqueList::new(vec![skill("alpha"), skill("beta")]).unwrap();

    stage.settings.lock().unwrap().skills = Some(one.clone());
    stage.say("first").await;
    let first = stage.offer().await;
    assert_eq!(first.offer.terms().required_skills, Some(one.clone()));
    assert!(matches!(
        first.offer.terms().session,
        SessionSelection::Fresh {}
    ));
    stage.complete(&first, "ok", "s1", None).await;

    // Same skills keep the existing session.
    stage.say("second").await;
    let second = stage.offer().await;
    assert_eq!(second.offer.terms().required_skills, Some(one));
    assert!(matches!(
        second.offer.terms().session,
        SessionSelection::Resume { .. }
    ));
    stage.complete(&second, "ok", "s1", None).await;

    // Changing skills changes Opening::digest and opens a fresh session with the new skills.
    stage.settings.lock().unwrap().skills = Some(two.clone());
    stage.say("third").await;
    let third = stage.offer().await;
    assert_eq!(third.offer.terms().required_skills, Some(two));
    assert!(matches!(
        third.offer.terms().session,
        SessionSelection::Fresh {}
    ));
    stage.complete(&third, "ok", "s2", None).await;

    // Clearing skills also opens a fresh session with no requiredSkills.
    stage.settings.lock().unwrap().skills = None;
    stage.say("fourth").await;
    let fourth = stage.offer().await;
    assert_eq!(fourth.offer.terms().required_skills, None);
    assert!(matches!(
        fourth.offer.terms().session,
        SessionSelection::Fresh {}
    ));
    stage.complete(&fourth, "ok", "s3", None).await;
}

#[tokio::test]
async fn named_open_thread_refuses_withheld_and_unavailable_without_receipt() {
    let stage = Stage::new().await;
    stage.settings.lock().unwrap().withheld = vec!["blocked"];
    let open = |id: &str, provider: &str| Intent::OpenThread {
        bot: BotId::new("bot").unwrap(),
        id: ThreadId::new(id).unwrap(),
        routine: false,
        title: Title::new(id).unwrap(),
        provider: Some(provider.into()),
        availability: ProviderAvailability::Available,
    };
    let req = |key: &str, digest: &str| Request {
        key: key.into(),
        digest: digest.into(),
    };
    let withheld_call = Call {
        request: Some(req("k-open", "d-open")),
        basis: Vec::new(),
        beside: Vec::new(),
        intent: open("w-blocked", "blocked"),
    };
    assert!(matches!(
        stage
            .host()
            .command(&tenant(), &owner(), &withheld_call, stage.now)
            .await,
        Err(Error::Refused(Refusal::ToolAuthorizationUnsupported))
    ));

    let missing_call = Call {
        request: Some(req("k-missing", "d-missing")),
        basis: Vec::new(),
        beside: Vec::new(),
        intent: open("w-missing", "ghost"),
    };
    assert!(matches!(
        stage
            .host()
            .command(&tenant(), &owner(), &missing_call, stage.now)
            .await,
        Err(Error::Refused(Refusal::ProviderUnavailable))
    ));

    // Once allowed and listed in `models`, retrying the exact same (key, digest) succeeds.
    {
        let mut settings = stage.settings.lock().unwrap();
        settings.withheld.clear();
        settings.extra_model = Some("blocked");
    }
    let reply = stage
        .host()
        .command(&tenant(), &owner(), &withheld_call, stage.now)
        .await
        .unwrap();
    assert_eq!(reply, Reply::Thread(ThreadId::new("w-blocked").unwrap()));
}

#[tokio::test]
async fn unbound_open_thread_blocks_on_tool_authorization_unsupported_and_runs_after_retry() {
    let mut stage = Stage::new().await;
    {
        let mut settings = stage.settings.lock().unwrap();
        settings.nowhere = true;
        settings.nowhere_reason = "tool_authorization_unsupported";
    }
    let thread = ThreadId::new("w-unbound").unwrap();
    let open = Intent::OpenThread {
        bot: BotId::new("bot").unwrap(),
        id: thread.clone(),
        routine: false,
        title: Title::new("Unbound").unwrap(),
        provider: None,
        availability: ProviderAvailability::Available,
    };
    stage.command(&owner(), open).await.unwrap();
    let msg = said(thread.clone(), "u1", "do it");
    stage
        .host()
        .say(&tenant(), &owner(), msg, stage.now)
        .await
        .unwrap();
    assert!(stage.offers().await.is_empty());

    let stored = stage
        .host()
        .bots()
        .thread(&tenant(), &thread)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        stored.status(&Live::default()),
        Status::NeedsYou(Need::Blocked {
            block: Block::NoOffer { reason },
            ..
        }) if reason == "tool_authorization_unsupported"
    ));

    stage.settings.lock().unwrap().nowhere = false;
    let bot = BotId::new("bot").unwrap();
    stage
        .host()
        .retry(&tenant(), &bot, stage.now)
        .await
        .unwrap();
    let offer = stage.offer().await;
    assert!(offer.text().contains("do it"));
    let running = stage
        .host()
        .bots()
        .thread(&tenant(), &thread)
        .await
        .unwrap()
        .unwrap();
    assert!(running.running().is_some());
}

#[tokio::test]
async fn postpone_leaves_a_waiting_thread_alone_until_the_introduction_arrives() {
    let mut stage = Stage::new().await;
    stage.worker(proposes("a", DRAFT)).await;
    let card = stage.card().await;
    stage.decide(&owner(), &card).await.unwrap();
    stage.settings.lock().unwrap().account = None;
    let profile = Profile {
        bot: BotId::new("bot").unwrap(),
        owner: owner(),
        name: "Ada".into(),
        instructions: "Be brief.".into(),
    };
    stage
        .host()
        .describe(&tenant(), &owner(), &profile)
        .await
        .unwrap();
    stage.takes = None;
    let msg = said(card.about.thread.clone(), "w-wait", "and?");
    stage
        .host()
        .say(&tenant(), &owner(), msg, stage.now)
        .await
        .unwrap();

    let mut converged = false;
    let mut last_wake = None;
    for _ in 0..16 {
        stage.now += 1;
        let host = stage.host();
        let round = host.advance(stage.now).await.unwrap();
        assert!(round.failed.is_empty(), "{:?}", round.failed);
        for approved in &round.approved {
            let failed = host.act(approved).await;
            assert!(matches!(failed, Err(Error::Action(_))), "{failed:?}");
        }
        let next = host.next_wake().await.unwrap();
        if next.is_none_or(|at| at > stage.now) {
            last_wake = next;
            converged = true;
            break;
        }
    }
    assert!(converged, "advance + act loop did not come to rest");
    let wake = last_wake.unwrap();
    assert!(
        wake > stage.now,
        "expected wake > {}, got {wake}",
        stage.now
    );
    let bots = byok_bot_collaboration::store::Bots::new(stage.host().runs().clone());
    let due = bots.due(u64::MAX, None, 9).await.unwrap();
    let thread_wake = due
        .iter()
        .find(|row| row.key == card.about.thread.as_str())
        .unwrap()
        .at;
    assert!(
        thread_wake > stage.now,
        "expected thread wake > {}, got {thread_wake}",
        stage.now
    );

    stage.answer("bot", HomeProjectionOutcome::Applied).await;
    let approved = stage.advance().await;
    assert_eq!(approved.len(), 1);
    let (offers, _) = stage.read().await;
    assert_eq!(offers.len(), 1);
    assert!(offers[0].text().ends_with("and?"), "{}", offers[0].text());
}

#[tokio::test]
async fn retry_clears_block_while_waiting_and_converges_on_timeout_and_refusal() {
    let mut stage = Stage::new().await;
    let bot = BotId::new("bot").unwrap();
    stage.settings.lock().unwrap().nowhere = true;
    stage.say("one").await;
    assert!(stage.offers().await.is_empty());

    let thread_state = async |stage: &Stage| {
        stage
            .host()
            .bots()
            .thread(&tenant(), &main_thread())
            .await
            .unwrap()
            .unwrap()
    };
    assert!(matches!(
        thread_state(&stage).await.next().unwrap().block,
        Some(Block::NoOffer { ref reason }) if reason == "no model"
    ));

    let settle = async |stage: &mut Stage| {
        for _ in 0..16 {
            stage.now += 1;
            let host = stage.host();
            let round = host.advance(stage.now).await.unwrap();
            assert!(round.failed.is_empty(), "{:?}", round.failed);
            let next = host.next_wake().await.unwrap();
            if next.is_none_or(|at| at > stage.now) {
                return;
            }
        }
        panic!("advance loop did not converge");
    };

    // Never answers introduction: block clears while waiting, then re-blocks with timeout reason.
    stage.settings.lock().unwrap().nowhere = false;
    stage.takes = None;
    stage.now += 60_000;
    stage
        .host()
        .retry(&tenant(), &bot, stage.now)
        .await
        .unwrap();
    settle(&mut stage).await;
    assert_eq!(thread_state(&stage).await.next().unwrap().block, None);

    stage.now += WAIT;
    settle(&mut stage).await;
    assert!(matches!(
        thread_state(&stage).await.next().unwrap().block,
        Some(Block::NoOffer { ref reason })
            if reason == "the device did not say in time that it has the instructions of this Bot"
    ));

    // Refuses introduction twice: retry clears the old block and second refusal converges cleanly.
    stage.takes = Some(HomeProjectionOutcome::Stale);
    for _ in 0..2 {
        stage.now += 60_000;
        stage
            .host()
            .retry(&tenant(), &bot, stage.now)
            .await
            .unwrap();
        let mut converged = false;
        for _ in 0..16 {
            stage.now += 1;
            let host = stage.host();
            let round = host.advance(stage.now).await.unwrap();
            assert!(round.failed.is_empty(), "{:?}", round.failed);
            let (_, answered) = stage.read().await;
            let next = host.next_wake().await.unwrap();
            if !answered && next.is_none_or(|at| at > stage.now) {
                converged = true;
                break;
            }
        }
        assert!(converged, "refusal loop did not converge");
    }
    assert!(matches!(
        thread_state(&stage).await.next().unwrap().block,
        Some(Block::NoOffer { ref reason })
            if reason == "the device does not take the instructions of this Bot"
    ));
}

#[tokio::test]
async fn a_clear_during_placement_rebuilds_the_fresh_session_without_old_history() {
    let mut stage = Stage::new().await;
    stage.say("one").await;
    let first = stage.offer().await;
    stage.complete(&first, "answer one", "s1", None).await;

    stage.say("two").await;
    let (host, now) = (stage.host(), stage.now);
    let clears = async move {
        let clear = Call::of_host(Intent::ClearContext {
            thread: main_thread(),
        });
        host.command(&tenant(), &owner(), &clear, now)
            .await
            .unwrap();
    };
    *stage.meanwhile.lock().unwrap() = Some(Box::pin(clears));

    let second = stage.offer().await;
    assert_eq!(second.session(), None);
    assert!(second.text().contains("two"), "{}", second.text());
    assert!(!second.text().contains("answer one"), "{}", second.text());
}

#[tokio::test(flavor = "multi_thread")]
async fn silent_card_end_after_stop_reports_post_stop_work_to_main_and_closes_worker() {
    let mut stage = Stage::new().await;
    let work = stage.open_worker().await;
    let two_cards = json!({
        "confirmable_action": [
            {"action": SEND, "account": "a", "summary": "First", "draft": {"text": "one"}},
            {"action": SEND, "account": "a", "summary": "Second", "draft": {"text": "two"}},
        ]
    });
    stage
        .complete(&work, "two proposals", "s2", Some(two_cards))
        .await;

    let bot = BotId::new("bot").unwrap();
    let open = stage
        .host()
        .bots()
        .find(&tenant(), Find::Open(&bot), None, 9)
        .await
        .unwrap();
    let mut worker_thread = None;
    let mut cards = Vec::new();
    for (_, id) in open {
        let thread = stage
            .host()
            .bots()
            .thread(&tenant(), &id)
            .await
            .unwrap()
            .unwrap();
        if !thread.is_main() {
            worker_thread = Some(id.clone());
            for ask in thread.asks() {
                if let Ask::Card { card, .. } = ask {
                    cards.push(
                        stage
                            .host()
                            .bots()
                            .card(&tenant(), card)
                            .await
                            .unwrap()
                            .unwrap(),
                    );
                }
            }
        }
    }
    let worker_thread = worker_thread.unwrap();
    assert_eq!(cards.len(), 2);
    let card_a = cards
        .iter()
        .find(|c| matches!(&c.proposal, Proposal::Action(a) if a.summary == "First"))
        .unwrap()
        .clone();
    let card_b = cards
        .iter()
        .find(|c| matches!(&c.proposal, Proposal::Action(a) if a.summary == "Second"))
        .unwrap()
        .clone();

    stage.decide(&owner(), &card_a).await.unwrap();
    let approved = stage.advance().await;
    assert_eq!(approved.len(), 1);
    *stage.mails.is_mute.lock().unwrap() = true;
    let host = stage.host();
    let stop = async {
        while stage.mails.sent.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        stage.stand(Standing::Suspended).await;
    };
    tokio::select! {
        acted = host.act(&approved[0]) => panic!("{acted:?}"),
        () = stop => {}
    }
    stage.stand(Standing::Active).await;

    let reject_b = Intent::DecideCard {
        card: card_b.id.clone(),
        new: TurnId::new("b-rejected").unwrap(),
        by: owner(),
        shown: card_b.digest.clone(),
        verdict: Verdict::Reject,
    };
    stage.command(&owner(), reject_b).await.unwrap();
    let after_b = stage.offer().await;
    stage.complete(&after_b, "after stop", "s2", None).await;

    // Card A is still acting, so main must not hear yet.
    stage.now += REPORT_MS;
    assert!(stage.offers().await.is_empty());

    // Card A finishes silently because it was approved before the stop.
    stage.now += 60_000;
    assert!(stage.host().actions().advance().await.unwrap().is_empty());
    assert!(matches!(
        stage.ended(&card_a).await,
        Some(ActionOutcome::Done { .. })
    ));

    stage.now += REPORT_MS;
    let report = stage.offer().await;
    assert!(
        report.text().contains("# News of your threads (data)\n")
            && report.text().contains("after stop"),
        "{}",
        report.text()
    );
    stage.complete(&report, "noted", "s1", None).await;

    let worker = stage
        .host()
        .bots()
        .thread(&tenant(), &worker_thread)
        .await
        .unwrap()
        .unwrap();
    let Status::ReadyForReview { turn: result } = worker.status(&Live::default()) else {
        panic!(
            "expected worker ReadyForReview, got {:?}",
            worker.status(&Live::default())
        );
    };
    let view = Intent::ViewThread {
        thread: worker_thread.clone(),
        result,
    };
    stage.command(&owner(), view).await.unwrap();

    stage.now += AUTO_CLOSE_MS;
    assert_eq!(stage.advance().await, []);
    let worker = stage
        .host()
        .bots()
        .thread(&tenant(), &worker_thread)
        .await
        .unwrap()
        .unwrap();
    assert!(!worker.is_open(), "worker thread should have auto-closed");
}
