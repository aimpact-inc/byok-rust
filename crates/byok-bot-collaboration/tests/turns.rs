//! Turns from a message of the owner to the answer in its thread. The device is played with the
//! messages of the wire, and every step opens the store anew, as a Host that starts again does.
#![allow(clippy::unwrap_used)]

#[path = "../../byok-store/tests/contract/register.rs"]
mod register;
mod support;

use async_trait::async_trait;
use byok_bot_collaboration::content::Model;
use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::store::{Error, Request};
use byok_bot_collaboration::turns::{Choice, Place, Placed, Product, Profile, Said, Turns};
use byok_bot_collaboration::{BotId, PersonId, ThreadId, TurnId};
use byok_kernel::attempt::{self, Command, Report};
use byok_kernel::{AttemptId, Digest, Executor, InstallationId, RunId, TenantId};
use byok_store::{AttemptStore, SqliteStore, StoreError, testing};
use byok_wire::v9::offer::{HomeAccess, Instruction, Offer, SessionSelection};
use byok_wire::v9::{MessageType, Payload};
use serde_json::{Value, json};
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
    nowhere: bool,
    device_limit: usize,
    model: &'static str,
}

struct Fixed(Arc<Mutex<Settings>>);

#[async_trait]
impl Product for Fixed {
    async fn place(&self, _: &TenantId, _: &Thread) -> Result<Placed, StoreError> {
        let settings = self.0.lock().unwrap().clone();
        if settings.nowhere {
            return Ok(Placed::Nowhere {
                reason: "no model".into(),
                basis: Vec::new(),
            });
        }
        let offer = support::offer("", settings.model, "policy");
        Ok(Placed::At(Box::new(Place {
            device: device(),
            device_limit: settings.device_limit,
            provider: "fast".into(),
            runtime: "codex".into(),
            account: Account::Default,
            can_resume: true,
            target: offer.terms().target.clone(),
            toolsets: None,
            tools_version: "1".into(),
            egress: offer.terms().egress_policy.clone().unwrap(),
            limits: Limits::DEFAULT,
            wait: WAIT,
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

/// One offer, as the device reads it.
struct Offered {
    attempt: AttemptId,
    offer: Offer,
}

impl Offered {
    fn text(&self) -> &str {
        let Offer::Plain(offer) = &self.offer else {
            panic!()
        };
        let Some(Instruction::Text(text)) = &offer.instruction else {
            panic!()
        };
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
    now: u64,
    messages: usize,
    /// The last delivery that the device read.
    seen: u64,
}

impl Stage {
    async fn new() -> Self {
        let settings = Settings {
            nowhere: false,
            device_limit: 16,
            model: "model",
        };
        let stage = Self {
            dir: TempDir::new().unwrap(),
            settings: Arc::new(Mutex::new(settings)),
            now: 1,
            messages: 0,
            seen: 0,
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
        let product = Arc::new(Fixed(self.settings.clone()));
        Turns::new(self.store(), Arc::new(NoBlobs), product)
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

    /// Lets the Host do everything that waits.
    async fn advance(&mut self) {
        for _ in 0..9 {
            self.now += 1;
            let host = self.host();
            let failed = host.advance(self.now).await.unwrap();
            assert!(failed.is_empty(), "{failed:?}");
            let next = host.next_wake().await.unwrap();
            if next.is_none_or(|at| at > self.now) {
                return;
            }
        }
        panic!("the Host never comes to rest");
    }

    /// Lets the Host do everything that waits, and reads the new offers.
    async fn offers(&mut self) -> Vec<Offered> {
        self.advance().await;
        let (host, store) = (self.host(), self.store());
        let mail = store.deliveries(&tenant(), &device(), self.seen, 99).await;
        let mut offers = Vec::new();
        for mail in mail.unwrap() {
            self.seen = mail.seq;
            if let attempt::Message::Offer { attempt, .. } = mail.message {
                let offer = host.runs().offer(&tenant(), &attempt).await;
                let offer = offer.unwrap().unwrap();
                offers.push(Offered { attempt, offer });
            }
        }
        offers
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
                "runtime": "codex", "promptTokens": 5, "completionTokens": 2, "durationMs": 9,
                "clientVersion": "1", "reportedAt": "2026-01-01T00:00:00.000Z",
            },
        });
        if let Some(document) = document {
            said["document"] = document;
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

    /// The newest first.
    async fn texts(&self) -> Vec<String> {
        let host = self.host();
        let answers = host.answers(&tenant(), &main_thread(), 99).await.unwrap();
        answers.into_iter().map(|answer| answer.text).collect()
    }
}

fn is_success(ending: Option<Ending>) -> bool {
    matches!(ending, Some(Ending::Succeeded { .. }))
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
            assert!(offer.text().contains("Be short."));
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
    let access = work.offer.terms().home_access;
    assert_eq!(access, Some(HomeAccess::MemoryReader));
    assert!(
        work.text()
            .ends_with("# Request of the main thread\nthe work")
    );
    let next = json!({"continue_thread": {"request": "the rest"}, "status_note": "half"});
    stage.complete(&work, "half of it", "s2", Some(next)).await;
    let work = stage.offer().await;
    assert_eq!(work.session(), Some("s2"));
    assert_eq!(work.text(), "# Go on with your work\nthe rest");
    stage.complete(&work, "all of it", "s2", None).await;

    stage.say("and?").await;
    let second = stage.offer().await;
    assert_eq!(second.session(), Some("s1"));
    assert!(second.text().contains("\"title\":\"Work\""));
    assert!(second.text().contains("done, the owner has not seen it"));
    assert!(!second.text().contains("Be short."));
}

#[tokio::test]
async fn a_lost_session_starts_again_with_what_it_knew() {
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
    let said = json!({"reason": "gone", "code": "reader_session_unavailable", "retryable": false});
    let kind = MessageType::TaskDecline;
    stage.settle(&resumed, report, kind, said).await;
    let again = stage.offer().await;
    assert_eq!(again.session(), None);
    // The state of the Host too, which the lost session had from its first turn.
    let parts = [
        "Be short.",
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
    stage.advance().await;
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

    // Three threads for the two slots that are not for a main thread.
    stage.settings.lock().unwrap().device_limit = 3;
    let open = |id: &str| json!({"localId": id, "title": id, "request": id, "provider": "fast", "reason": "x"});
    let open = json!({"open_thread": [open("a"), open("b"), open("c")]});
    stage.complete(&main, "ok", "s", Some(open)).await;
    let offers = stage.offers().await;
    assert_eq!(offers.len(), 2);
    stage.complete(&offers[0], "done", "s1", None).await;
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
    let refused = matches!(refused, Err(Error::Refused(Refusal::NotTheOwner)));
    assert!(refused);
    let turn = TurnId::new("m").unwrap();
    let turn = stage.host().bots().turn(&tenant(), &turn).await;
    assert_eq!(turn.unwrap(), None);
}
