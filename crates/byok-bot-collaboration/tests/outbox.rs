//! Exhaustive tests for ADR-0021 P1 (3D output matrix), P2 (Unified Outbox, cancellation
//! convergence, Blocked triggers, `Follower::approval`, 3-state Delivery), and P3 (`WorkingState`
//! lifecycle & `I12`).
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

#[path = "../../byok-store/tests/contract/register.rs"]
mod register;
#[path = "support/stage.rs"]
mod stage;
mod support;

use async_trait::async_trait;
use byok_bot_collaboration::content::{
    self, CONTRACT, Earlier, Envelope, Opening, Role, read_answer,
};
use byok_bot_collaboration::messaging::{
    Delivery, Found, Incoming, Outgoing, Platform, Reply as ReplyWay, Sender, Sent, Shown, Token,
};
use byok_bot_collaboration::outbox::Outbox;
use byok_bot_collaboration::rules::messaging::{
    Attention, Audience, BlockKind, Content, DeliveryPolicy, Failed, OutputKind, Route, Waits,
    attention, decide_output,
};
use byok_bot_collaboration::rules::outbox::{
    OpenItem, OutboxEvent, OutboxHead, OutboxState, Subject, next_state, open_item, transition,
};
use byok_bot_collaboration::rules::working_state::{
    MAX_WORKING_STATE_BYTES, WorkingState, WorkingStateInput, WorkingStateRow,
};
use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::store::{Bots, Call, Intent};
use byok_bot_collaboration::views::Views;
use byok_bot_collaboration::{CardId, ThreadId, TurnId};
use byok_host::runs::ApprovalVerdict;
use byok_kernel::attempt;
use byok_kernel::{InstallationId, TenantId};
use byok_store::runs::RunStore;
use byok_wire::v10::common::AgentProfileRevision;
use byok_wire::v10::json::Json;
use byok_wire::v10::offer::{Instruction, Offer};
use byok_wire::v10::terminal::ResultDocument;
use byok_wire::v10::{MessageType, Payload};
use serde_json::json;
use stage::{Stage, Work, bot, main_thread, owner, tenant};
use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};
use tokio::task::yield_now;

const NOW: u64 = 1_767_225_600_000;
const HOUR: u64 = 60 * 60 * 1000;

const HEAD_AREA: &str = "bot.outbox_head";
const DELIVERY_AREA: &str = "bot.delivery";
const WORKING_STATE_AREA: &str = "bot.working_state";

fn turn_id(id: &str) -> TurnId {
    TurnId::new(id).unwrap()
}

fn thread_id(id: &str) -> ThreadId {
    ThreadId::new(id).unwrap()
}

fn device() -> InstallationId {
    InstallationId::new("device").unwrap()
}

fn opening(role: Role) -> Opening {
    Opening {
        bot: bot(),
        role,
        memory: role.memory(Authority::Owner),
        target: support::offer("", "model", "policy").terms().target.clone(),
        toolsets: None,
        skills: None,
        tools_version: "1".into(),
        actions: Vec::new(),
    }
}

fn envelope() -> Envelope {
    Envelope {
        profile_revision: AgentProfileRevision::new("1").unwrap(),
        egress: support::offer("", "model", "policy")
            .terms()
            .egress_policy
            .clone()
            .unwrap(),
    }
}

fn instruction(offer: &Offer) -> &str {
    let Offer::Plain(plain) = offer else {
        panic!("expected plain offer")
    };
    let Some(Instruction::Text(text)) = &plain.instruction else {
        panic!("expected text instruction")
    };
    text
}

fn incoming(message: &str, reply_ms: Option<u64>) -> Incoming {
    Incoming {
        platform: "fake".into(),
        message: message.into(),
        thread: main_thread(),
        group: None,
        sender: Sender::Person(owner()),
        text: format!("text of {message}"),
        quoted: Vec::new(),
        reply: reply_ms.map(|ms| ReplyWay {
            token: Token(format!("secret-{message}")),
            expires_at: NOW + ms,
        }),
    }
}

#[derive(Default)]
struct FakeState {
    sent: Vec<String>,
    retracted: Vec<String>,
    responses: VecDeque<Sent>,
    hold: bool,
    supports_retract: bool,
}

#[derive(Clone, Default)]
struct FakePlatform(Arc<Mutex<FakeState>>);

impl FakePlatform {
    fn new(supports_retract: bool, responses: impl IntoIterator<Item = Sent>) -> Self {
        let state = FakeState {
            supports_retract,
            responses: responses.into_iter().collect(),
            ..FakeState::default()
        };
        Self(Arc::new(Mutex::new(state)))
    }

    fn hold_next(&self) {
        self.0.lock().unwrap().hold = true;
    }

    fn release(&self) {
        self.0.lock().unwrap().hold = false;
    }

    fn sent(&self) -> Vec<String> {
        self.0.lock().unwrap().sent.clone()
    }

    fn retracted(&self) -> Vec<String> {
        self.0.lock().unwrap().retracted.clone()
    }
}

#[async_trait]
impl Platform for FakePlatform {
    async fn send(&self, message: Outgoing<'_>) -> Sent {
        let response = {
            let mut state = self.0.lock().unwrap();
            state.sent.push(message.delivery.to_owned());
            state.responses.pop_front().unwrap_or(Sent::Taken {
                message: "m".into(),
            })
        };
        while self.0.lock().unwrap().hold {
            yield_now().await;
        }
        response
    }

    async fn find(&self, _: &TenantId, _: &str, _: &str) -> Found {
        Found::Unknown
    }

    fn supports_retract(&self, _platform: &str) -> bool {
        self.0.lock().unwrap().supports_retract
    }

    async fn retract(&self, _: &TenantId, _: &str, message_id: &str) -> bool {
        self.0.lock().unwrap().retracted.push(message_id.to_owned());
        true
    }
}

fn coalesce() -> Coalesce {
    Coalesce::new(10_000, 8, 1024, 32_768).unwrap()
}

fn message(id: &str, text: &str) -> Message {
    Message {
        id: id.into(),
        text: text.into(),
        quoted: Vec::new(),
        images: Vec::new(),
        received_at: NOW,
    }
}

async fn run_messaging(stage: &Stage) {
    for _ in 0..9 {
        let failed = stage.host().actions().advance().await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        let messaging = stage.messaging();
        let failed = messaging.advance().await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        for due in messaging.due().await.unwrap() {
            messaging.send(&due).await.unwrap();
        }
        let next = messaging.next_wake().await.unwrap();
        if next.is_none_or(|at| at > stage.now()) {
            return;
        }
    }
    panic!("the platform never came to rest");
}

async fn next_work(stage: &mut Stage) -> Work {
    let mut work = stage.work().await;
    assert_eq!(work.len(), 1);
    let one = work.remove(0);
    stage.claim(&one).await;
    one
}

#[test]
fn output_decision_matrix_covers_every_combination() {
    let audiences = [
        Audience::DirectOwner,
        Audience::Coordinated { is_lead: true },
        Audience::Coordinated { is_lead: false },
    ];
    let kinds = [
        OutputKind::Answer,
        OutputKind::Dream,
        OutputKind::NeedsAttention,
    ];
    for audience in audiences {
        for kind in kinds {
            for has_reply in [false, true] {
                for has_push in [false, true] {
                    for push_direct in [false, true] {
                        let decision =
                            decide_output(audience, kind, has_reply, has_push, push_direct);
                        let (expected_attn, expected_policy) = match (audience, kind) {
                            (_, OutputKind::Dream)
                            | (Audience::Coordinated { is_lead: false }, OutputKind::Answer) => {
                                (Attention::L0, DeliveryPolicy::RecordOnly)
                            }
                            (_, OutputKind::NeedsAttention) => (
                                Attention::L2,
                                if has_reply {
                                    DeliveryPolicy::InSessionReply
                                } else if has_push {
                                    DeliveryPolicy::ProactivePush
                                } else {
                                    DeliveryPolicy::RecordOnly
                                },
                            ),
                            (Audience::Coordinated { is_lead: true }, OutputKind::Answer) => (
                                Attention::L1,
                                if has_reply {
                                    DeliveryPolicy::InSessionReply
                                } else if has_push {
                                    DeliveryPolicy::ProactivePush
                                } else {
                                    DeliveryPolicy::RecordOnly
                                },
                            ),
                            (Audience::DirectOwner, OutputKind::Answer) => (
                                Attention::L1,
                                if has_reply {
                                    DeliveryPolicy::InSessionReply
                                } else if has_push && push_direct {
                                    DeliveryPolicy::ProactivePush
                                } else {
                                    DeliveryPolicy::RecordOnly
                                },
                            ),
                        };
                        assert_eq!(
                            (decision.attention, decision.policy),
                            (expected_attn, expected_policy),
                            "mismatch for ({audience:?}, {kind:?}, reply={has_reply}, push={has_push}, push_direct={push_direct})"
                        );
                        assert_eq!(decision.attention, attention(audience, kind));
                    }
                }
            }
        }
    }
}

#[test]
fn outbox_state_machine_and_l0_guard_are_exhaustive() {
    let spec = |attn| OpenItem {
        subject: Subject::Answer {
            turn: turn_id("t1"),
        },
        owner: owner(),
        bot: bot(),
        thread: main_thread(),
        audience: Audience::DirectOwner,
        attention: attn,
    };
    assert!(open_item(spec(Attention::L0), 1, NOW).is_none());
    let l1 = open_item(spec(Attention::L1), 1, NOW).unwrap();
    assert_eq!((l1.created_seq, l1.change_seq), (1, 1));
    assert!(l1.state.is_open());

    let states = [
        OutboxState::Open,
        OutboxState::Seen,
        OutboxState::Deferred { until: NOW + 10 },
        OutboxState::Resolved,
        OutboxState::Superseded,
    ];
    let events = [
        OutboxEvent::Open,
        OutboxEvent::MarkSeen,
        OutboxEvent::Defer { until: NOW + 20 },
        OutboxEvent::Wake,
        OutboxEvent::Resolve,
        OutboxEvent::Supersede,
    ];
    for state in states {
        for event in events {
            let now = NOW + 10;
            let got = next_state(state, event, now);
            let want = match (state, event) {
                (OutboxState::Open, OutboxEvent::MarkSeen) => Some(OutboxState::Seen),
                (
                    OutboxState::Open | OutboxState::Seen | OutboxState::Deferred { .. },
                    OutboxEvent::Defer { until },
                ) => Some(OutboxState::Deferred { until }),
                (OutboxState::Deferred { until }, OutboxEvent::Wake) if until <= now => {
                    Some(OutboxState::Open)
                }
                (
                    OutboxState::Open | OutboxState::Seen | OutboxState::Deferred { .. },
                    OutboxEvent::Resolve,
                ) => Some(OutboxState::Resolved),
                (
                    OutboxState::Open | OutboxState::Seen | OutboxState::Deferred { .. },
                    OutboxEvent::Supersede,
                ) => Some(OutboxState::Superseded),
                (OutboxState::Resolved | OutboxState::Superseded, OutboxEvent::Open) => {
                    Some(OutboxState::Open)
                }
                _ => None,
            };
            assert_eq!(got, want, "state={state:?} event={event:?}");
        }
    }
    assert_eq!(
        next_state(
            OutboxState::Deferred { until: NOW + 10 },
            OutboxEvent::Wake,
            NOW + 9
        ),
        None
    );
    let seen = transition(&l1, OutboxEvent::MarkSeen, 2, NOW + 1).unwrap();
    assert_eq!((seen.created_seq, seen.change_seq), (1, 2));
}

#[test]
fn delivery_three_state_cancellation_rules() {
    let base = Delivery::new_for_turn(
        "d1".into(),
        turn_id("t1"),
        bot(),
        Content::Card {
            card: CardId::new("c1").unwrap(),
            summary: "Send email".into(),
        },
        (Route::Reply("k1".into()), "fake".into()),
        NOW,
    );
    let waiting_cancelled = base.cancel(NOW + 5).unwrap();
    assert_eq!(waiting_cancelled.shown(NOW + 5), Shown::Superseded);
    assert!(waiting_cancelled.waits_until().is_none());
    assert!(!waiting_cancelled.is_due(NOW + HOUR));
    assert!(!waiting_cancelled.is_open());
    assert!(waiting_cancelled.is_settled());
    assert!(!waiting_cancelled.can_be_replaced(NOW + HOUR));
    assert!(waiting_cancelled.cancel(NOW + 6).is_none());
    assert!(waiting_cancelled.echoed("late-echo").is_none());

    let sending = base.sending(NOW + 15_000);
    let sending_cancelled = sending.cancel(NOW + 10).unwrap();
    assert_eq!(sending_cancelled.shown(NOW + 10), Shown::OnItsWay);
    assert!(sending_cancelled.cancel(NOW + 11).is_none());
    let converged = sending_cancelled
        .ended(
            1,
            Err(Failed::Platform {
                code: "503".into(),
                words: "retry".into(),
                again: Some(1_000),
            }),
            NOW + 20,
        )
        .unwrap();
    assert_eq!(converged.shown(NOW + 20), Shown::Superseded);
    assert!(converged.waits_until().is_none());

    let accepted = sending_cancelled
        .ended(1, Ok(Some("msg-42".into())), NOW + 20)
        .unwrap();
    assert_eq!(accepted.shown(NOW + 20), Shown::Arrived);
    assert_eq!(accepted.message(), Some("msg-42"));
    assert!(accepted.cancel(NOW + 30).is_none());

    assert_eq!(
        serde_json::to_string(&Waits::Question).unwrap(),
        r#""question""#
    );
    assert_eq!(serde_json::to_string(&Waits::Card).unwrap(), r#""card""#);
    assert_eq!(
        serde_json::to_string(&Waits::ToolApproval).unwrap(),
        r#""tool_approval""#
    );
    assert_eq!(
        serde_json::to_string(&Waits::Blocked(BlockKind::BudgetExhausted)).unwrap(),
        r#"{"blocked":"budget_exhausted"}"#
    );
    assert_eq!(
        serde_json::to_string(&Waits::Failed).unwrap(),
        r#""failed""#
    );
}

#[test]
fn working_state_utf8_byte_cap_validation_and_i12_digest() {
    assert_eq!(CONTRACT, "bot-turn-outcome.v4");
    // Multi-byte UTF-8: 1,400 Chinese chars = 4,200 bytes > 4 KiB even though chars < 4,096.
    let chinese = "测".repeat(1_400);
    assert!(chinese.chars().count() < MAX_WORKING_STATE_BYTES);
    assert!(chinese.len() > MAX_WORKING_STATE_BYTES);
    let oversized = WorkingStateInput {
        goal: "完成 ADR-0021".into(),
        completed: vec![chinese],
        pending: Vec::new(),
        constraints: Vec::new(),
        artifacts: Vec::new(),
    };
    let err = oversized.into_state(turn_id("t1"), NOW).unwrap_err();
    assert_eq!(err.why, WhyNot::WorkingStateTooLarge);

    for goal in ["   ", "line1\nline2", "bad\0goal"] {
        let input = WorkingStateInput {
            goal: goal.into(),
            completed: Vec::new(),
            pending: Vec::new(),
            constraints: Vec::new(),
            artifacts: Vec::new(),
        };
        assert_eq!(
            input.into_state(turn_id("t1"), NOW).unwrap_err().why,
            WhyNot::WorkingStateInvalid
        );
    }

    let ws = WorkingStateInput {
        goal: "Ship unified outbox".into(),
        completed: vec!["P1 matrix".into()],
        pending: vec!["P3 tests".into()],
        constraints: vec!["Keep Format::version = 8".into()],
        artifacts: vec!["docs/adr/0021.md".into()],
    }
    .into_state(turn_id("t2"), NOW)
    .unwrap();
    let earlier = [Earlier {
        request: "old request".into(),
        reply: "old reply".into(),
    }];
    let open = opening(Role::Worker);
    let env = envelope();
    let digest_before = open.digest(&env).unwrap();
    let intro_before = content::introduction("Ada", "Be short.");
    let fresh = open
        .offer(
            &Plan::Fresh { reset: None },
            &earlier,
            Some(&ws),
            "now",
            &env,
        )
        .unwrap();
    let fresh_text = instruction(&fresh);
    let ws_pos = fresh_text
        .find("# Working state of this thread (data)")
        .unwrap();
    let hist_pos = fresh_text
        .find("# Earlier turns of this thread (data)")
        .unwrap();
    assert!(ws_pos < hist_pos);
    assert!(fresh_text.find("Constraints:").unwrap() < fresh_text.find("Pending:").unwrap());
    let resume = open
        .offer(
            &Plan::Resume {
                session: "s1".into(),
            },
            &earlier,
            Some(&ws),
            "now",
            &env,
        )
        .unwrap();
    assert!(!instruction(&resume).contains("Working state"));
    assert!(!instruction(&resume).contains("Earlier turns"));
    assert_eq!(open.digest(&env).unwrap(), digest_before);
    assert_eq!(content::introduction("Ada", "Be short."), intro_before);

    let doc = json!({
        "working_state": {
            "goal": "Ship P3",
            "constraints": ["No AI attribution"]
        }
    });
    let doc = ResultDocument::new(Json::parse(&doc.to_string()).unwrap()).unwrap();
    let turn = Turn {
        id: turn_id("t1"),
        thread: thread_id("w1"),
        root: turn_id("t1"),
        ordinal: 1,
        authority: Authority::Owner,
        audience: Audience::DirectOwner,
        work_class: WorkClass::Maintenance,
        source: Source::Event {
            request: "go".into(),
        },
    };
    let asked = read_answer(&turn, &fresh, Some(&doc)).unwrap();
    assert_eq!(
        asked.working_state.unwrap().constraints,
        vec!["No AI attribution"]
    );
}

#[tokio::test]
async fn l0_coordinated_and_dream_never_touch_outbox_head_or_queue_delivery() {
    let fake = FakePlatform::new(false, []);
    let mut stage = Stage::with(Arc::new(fake.clone()), NOW).await;
    let store = stage.store();
    let outbox = Outbox::new(store.clone());
    assert_eq!(outbox.initial_cursor(&tenant(), &owner()).await.unwrap(), 0);

    let host = stage.host();
    let bots = Bots::new(host.runs().clone());
    let call = Call::of_host(Intent::Send {
        thread: main_thread(),
        new: turn_id("coord-nonlead"),
        sender: owner().to_string(),
        audience: Audience::Coordinated { is_lead: false },
        message: message("m-nonlead", "help check"),
        coalesce: None,
    });
    bots.execute(&tenant(), &call, NOW).await.unwrap();
    let work = next_work(&mut stage).await;
    stage.complete(&work, "internal specialist note").await;
    run_messaging(&stage).await;
    assert!(
        store
            .load_row(&tenant(), HEAD_AREA, owner().as_str())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        outbox
            .open(&tenant(), &owner(), 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        stage
            .messaging()
            .deliveries(&tenant(), &bot(), 10)
            .await
            .unwrap()
            .is_empty()
    );

    let dream = Call::of_host(Intent::Dream {
        thread: main_thread(),
        new: turn_id("dream-1"),
        request: "consolidate".into(),
    });
    bots.execute(&tenant(), &dream, NOW).await.unwrap();
    let work = next_work(&mut stage).await;
    stage.complete(&work, "dream summary").await;
    run_messaging(&stage).await;
    assert!(
        store
            .load_row(&tenant(), HEAD_AREA, owner().as_str())
            .await
            .unwrap()
            .is_none()
    );
    assert!(fake.sent().is_empty());

    stage
        .messaging()
        .receive(&host, &tenant(), incoming("in1", Some(HOUR)), coalesce())
        .await
        .unwrap();
    let work = next_work(&mut stage).await;
    stage.complete(&work, "direct answer").await;
    run_messaging(&stage).await;
    assert_eq!(fake.sent().len(), 1);
    let page = outbox.sync(&tenant(), &owner(), 0, 10).await.unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].attention, Attention::L1);
    assert_eq!(page.items[0].state, OutboxState::Open);
    assert_eq!(page.items[0].change_seq, 1);
    assert_eq!(page.next_cursor, 1);

    assert!(
        outbox
            .mark_seen(&tenant(), &owner(), &page.items[0].subject, NOW + 10)
            .await
            .unwrap()
    );
    let delta = outbox.sync(&tenant(), &owner(), 1, 10).await.unwrap();
    assert_eq!(delta.items.len(), 1);
    assert_eq!(delta.items[0].state, OutboxState::Seen);
    assert_eq!(delta.items[0].change_seq, 2);
    assert_eq!(delta.next_cursor, 2);
    assert!(
        outbox
            .open(&tenant(), &owner(), 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(outbox.initial_cursor(&tenant(), &owner()).await.unwrap(), 2);
    assert!(
        outbox
            .sync(&tenant(), &owner(), 2, 10)
            .await
            .unwrap()
            .items
            .is_empty()
    );
}

#[tokio::test]
async fn card_approval_immediately_resolves_outbox_and_supersedes_unsent_delivery() {
    approve_card_with_delivery(false).await;
}

#[tokio::test]
async fn card_approval_retracts_an_accepted_delivery_once() {
    approve_card_with_delivery(true).await;
}

async fn approve_card_with_delivery(send_before_approval: bool) {
    let fake = FakePlatform::new(true, []);
    let mut stage = Stage::with(Arc::new(fake.clone()), NOW).await;
    let store = stage.store();
    let host = stage.host();
    let outbox = Outbox::new(store.clone());

    let worker = thread_id("worker");
    let bots = Bots::new(host.runs().clone());
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::OpenThread {
            bot: bot(),
            id: worker.clone(),
            routine: false,
            title: Title::new("Mail").unwrap(),
            provider: None,
            availability: ProviderAvailability::Available,
        }),
        NOW,
    )
    .await
    .unwrap();
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::Send {
            thread: worker.clone(),
            new: turn_id("t-worker"),
            sender: owner().to_string(),
            audience: Audience::DirectOwner,
            message: message("m1", "send it"),
            coalesce: None,
        }),
        NOW,
    )
    .await
    .unwrap();
    let _ = next_work(&mut stage).await;

    let card_id = CardId::new("card-approve").unwrap();
    let subject = Subject::Card {
        card: card_id.clone(),
    };
    let card = Card {
        id: card_id.clone(),
        about: About {
            thread: worker.clone(),
            turn: turn_id("t-worker"),
            root: turn_id("t-worker"),
            of_main: false,
            authority: Authority::Owner,
            audience: Audience::DirectOwner,
            work_class: WorkClass::Required,
            owner: owner(),
        },
        digest: "d-ok".into(),
        proposal: Proposal::Action(Action {
            kind: Kind {
                action: "mail/send".into(),
                contract: "v1".into(),
                repeatable: true,
            },
            target: Target::NoAccount,
            summary: "Send email".into(),
            draft: "{}".into(),
        }),
    };
    let bot_row = bots.bot(&tenant(), &bot()).await.unwrap().unwrap();
    let root_row = bots
        .root(&tenant(), &turn_id("t-worker"))
        .await
        .unwrap()
        .unwrap();
    let (thread_row, thread_rev) = store
        .load_row(&tenant(), "bot.thread", worker.as_str())
        .await
        .unwrap()
        .map(|v| {
            (
                serde_json::from_str::<Thread>(&v.value).unwrap(),
                v.revision,
            )
        })
        .unwrap();
    let bot_slots = Slots::new(SlotsOf::Bot(bot()));
    let dev_slots = Slots::new(SlotsOf::Device(
        thread_row.running().unwrap().device.clone(),
    ));
    let turn_row = bots
        .turn(&tenant(), &turn_id("t-worker"))
        .await
        .unwrap()
        .unwrap();
    let new_ask = NewAsk::Action {
        id: card_id.clone(),
        digest: "d-ok".into(),
        action: match &card.proposal {
            Proposal::Action(a) => a.clone(),
            Proposal::Rule { .. } => unreachable!(),
        },
    };
    let Decision::Commit { rows: made, .. } = decide(
        Command::End {
            bot: &bot_row,
            thread: &thread_row,
            root: &root_row,
            workers: &bot_slots,
            device: &dev_slots,
            run: thread_row.running().unwrap().run.clone(),
            turn: &turn_row,
            owner: &owner(),
            rules: &[],
            reach: &Reach {
                threads: &[],
                reacted: &[],
                routines: &[],
                open_routines: None,
                active: 0,
                providers: &[],
                replaces: None,
                limits: &Limits::DEFAULT,
            },
            report: Report::Ended {
                outcome: Outcome::Succeeded {
                    note: None,
                    asks: vec![new_ask],
                    deeds: Vec::new(),
                    working_state: None,
                },
                session: None,
                used: None,
                memory_changed: Vec::new(),
            },
        },
        NOW,
    )
    .unwrap() else {
        panic!()
    };
    let updated_thread = made
        .iter()
        .find_map(|r| match r {
            Row::Thread(t) => Some(t.clone()),
            _ => None,
        })
        .unwrap();
    assert!(updated_thread.asks()[0].is_pending());
    let messaging = stage.messaging();
    messaging
        .allow(&tenant(), &owner(), &bot(), "fake".into(), "direct".into())
        .await
        .unwrap();
    let push = messaging.allowed(&tenant(), &bot()).await.unwrap().unwrap();
    let delivery = Delivery::new_for_turn(
        "d-card".into(),
        turn_id("t-worker"),
        bot(),
        Content::Card {
            card: card_id.clone(),
            summary: "Send email".into(),
        },
        (Route::Push(push.id), push.platform),
        NOW,
    )
    .with_subject(subject.clone());
    let head = OutboxHead {
        owner: owner(),
        next_seq: 2,
    };
    let item = open_item(
        OpenItem {
            subject: subject.clone(),
            owner: owner(),
            bot: bot(),
            thread: worker.clone(),
            audience: Audience::DirectOwner,
            attention: Attention::L2,
        },
        1,
        NOW,
    )
    .unwrap();
    byok_store::runs::write_rows(
        &*store,
        &tenant(),
        Vec::new(),
        vec![
            byok_store::runs::RowChange {
                area: "bot.thread".into(),
                key: worker.to_string(),
                expected: Some(thread_rev),
                body: serde_json::to_string(&updated_thread).unwrap(),
                places: Vec::new(),
                wake: None,
            },
            byok_store::runs::RowChange {
                area: "bot.card".into(),
                key: card_id.to_string(),
                expected: None,
                body: serde_json::to_string(&card).unwrap(),
                places: Vec::new(),
                wake: None,
            },
            byok_store::runs::RowChange {
                area: HEAD_AREA.into(),
                key: owner().to_string(),
                expected: None,
                body: serde_json::to_string(&head).unwrap(),
                places: Vec::new(),
                wake: None,
            },
            byok_store::runs::RowChange {
                area: "bot.outbox_item".into(),
                key: subject.key(),
                expected: None,
                body: serde_json::to_string(&item).unwrap(),
                places: vec![
                    byok_store::runs::Place {
                        index: "owner_seq".into(),
                        group: owner().to_string(),
                        at: 1,
                    },
                    byok_store::runs::Place {
                        index: "owner_open".into(),
                        group: owner().to_string(),
                        at: NOW,
                    },
                ],
                wake: None,
            },
            byok_store::runs::RowChange {
                area: DELIVERY_AREA.into(),
                key: "d-card".into(),
                expected: None,
                body: serde_json::to_string(&delivery).unwrap(),
                places: vec![byok_store::runs::Place {
                    index: "subject".into(),
                    group: subject.key(),
                    at: NOW,
                }],
                wake: Some(NOW),
            },
        ],
    )
    .await
    .unwrap();

    if send_before_approval {
        run_messaging(&stage).await;
        assert_eq!(fake.sent(), ["d-card"]);
        assert!(fake.retracted().is_empty());
    }

    bots.execute(
        &tenant(),
        &Call::of_host(Intent::DecideCard {
            card: card_id.clone(),
            new: turn_id("after-approve"),
            by: owner(),
            shown: "d-ok".into(),
            verdict: Verdict::Approve,
        }),
        NOW + 50,
    )
    .await
    .unwrap();

    assert!(bots.card_end(&tenant(), &card_id).await.unwrap().is_none());
    let delta = outbox.sync(&tenant(), &owner(), 1, 10).await.unwrap();
    assert_eq!(delta.items.len(), 1);
    assert_eq!(delta.items[0].state, OutboxState::Resolved);
    assert_eq!(delta.items[0].change_seq, 2);
    // The archive must preserve a pending platform retraction as well as a cancelled send.
    let due_at = byok_kernel::retention::Keep::DEFAULT.after(NOW + 50);
    assert!(outbox.advance(due_at).await.unwrap().is_empty());
    assert_eq!(
        outbox.sync(&tenant(), &owner(), 1, 10).await.unwrap(),
        delta
    );
    let stored_delivery = store
        .load_row(&tenant(), DELIVERY_AREA, "d-card")
        .await
        .unwrap()
        .unwrap();
    let stored_delivery: Delivery = serde_json::from_str(&stored_delivery.value).unwrap();
    if send_before_approval {
        assert_eq!(stored_delivery.shown(NOW + 50), Shown::Arrived);
        assert!(fake.retracted().is_empty());
        stage.pass(50);
        let [due] = messaging.due().await.unwrap().try_into().unwrap();
        let other_messaging = stage.messaging();
        let (one, another) = tokio::join!(messaging.send(&due), other_messaging.send(&due));
        one.unwrap();
        another.unwrap();
        assert_eq!(fake.sent(), ["d-card"]);
        assert_eq!(fake.retracted(), ["m"]);
        assert!(messaging.due().await.unwrap().is_empty());
    } else {
        assert_eq!(stored_delivery.shown(NOW + 50), Shown::Superseded);
        assert!(messaging.due().await.unwrap().is_empty());
        assert!(fake.sent().is_empty());
    }
}

#[tokio::test]
async fn blocked_idempotency_set_limits_cancel_and_review_later_wake() {
    let fake = FakePlatform::new(false, []);
    let mut stage = Stage::with(Arc::new(fake.clone()), NOW).await;
    let store = stage.store();
    let host = stage.host();
    let bots = Bots::new(host.runs().clone());
    let outbox = Outbox::new(store.clone());

    stage
        .messaging()
        .allow(&tenant(), &owner(), &bot(), "fake".into(), "direct".into())
        .await
        .unwrap();

    let worker = thread_id("w-block");
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::OpenThread {
            bot: bot(),
            id: worker.clone(),
            routine: false,
            title: Title::new("Work").unwrap(),
            provider: None,
            availability: ProviderAvailability::Available,
        }),
        NOW,
    )
    .await
    .unwrap();
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::Send {
            thread: worker.clone(),
            new: turn_id("tb1"),
            sender: owner().to_string(),
            audience: Audience::DirectOwner,
            message: message("mb1", "run"),
            coalesce: None,
        }),
        NOW,
    )
    .await
    .unwrap();
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::SetLimits {
            root: turn_id("tb1"),
            limits: Limits {
                ms: None,
                tokens: Some(0),
            },
        }),
        NOW,
    )
    .await
    .unwrap();
    // Deliver the bot introduction first so `host.advance` reaches `Command::Start`.
    let _ = stage.work().await;
    let round = host.advance(NOW).await.unwrap();
    assert!(round.failed.is_empty(), "{:?}", round.failed);
    let open = outbox.open(&tenant(), &owner(), 10).await.unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].attention, Attention::L2);
    assert_eq!(
        open[0].subject,
        Subject::Blocked {
            thread: worker.clone(),
            root: turn_id("tb1"),
            kind: BlockKind::BudgetExhausted,
        }
    );
    assert_eq!(open[0].change_seq, 1);

    bots.execute(
        &tenant(),
        &Call::of_host(Intent::Block {
            thread: worker.clone(),
            turn: turn_id("tb1"),
            reason: "no offer".into(),
        }),
        NOW + 1,
    )
    .await
    .unwrap();
    let seq_after_no_offer = outbox.initial_cursor(&tenant(), &owner()).await.unwrap();
    assert_eq!(seq_after_no_offer, 3);
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::Block {
            thread: worker.clone(),
            turn: turn_id("tb1"),
            reason: "no offer".into(),
        }),
        NOW + 2,
    )
    .await
    .unwrap();
    assert_eq!(
        outbox.initial_cursor(&tenant(), &owner()).await.unwrap(),
        seq_after_no_offer
    );

    bots.execute(
        &tenant(),
        &Call::of_host(Intent::CancelTurn {
            thread: worker.clone(),
            turn: turn_id("tb1"),
        }),
        NOW + 3,
    )
    .await
    .unwrap();
    let sync = outbox.sync(&tenant(), &owner(), 0, 20).await.unwrap();
    let no_offer = sync
        .items
        .iter()
        .find(|it| {
            it.subject
                == Subject::Blocked {
                    thread: worker.clone(),
                    root: turn_id("tb1"),
                    kind: BlockKind::NoOffer,
                }
        })
        .unwrap();
    assert_eq!(no_offer.state, OutboxState::Superseded);
    let deliveries = stage
        .messaging()
        .deliveries(&tenant(), &bot(), 10)
        .await
        .unwrap();
    assert!(deliveries.iter().all(|d| d.is_superseded()));

    bots.execute(
        &tenant(),
        &Call::of_host(Intent::Send {
            thread: worker.clone(),
            new: turn_id("tb2"),
            sender: owner().to_string(),
            audience: Audience::DirectOwner,
            message: message("mb2", "run again"),
            coalesce: None,
        }),
        NOW + 10,
    )
    .await
    .unwrap();
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::SetLimits {
            root: turn_id("tb2"),
            limits: Limits {
                ms: None,
                tokens: Some(0),
            },
        }),
        NOW + 10,
    )
    .await
    .unwrap();
    let round = host.advance(NOW + 10).await.unwrap();
    assert!(round.failed.is_empty(), "{:?}", round.failed);
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::SetLimits {
            root: turn_id("tb2"),
            limits: Limits {
                ms: NonZeroU64::new(HOUR),
                tokens: Some(1_000),
            },
        }),
        NOW + 11,
    )
    .await
    .unwrap();
    let sync = outbox.sync(&tenant(), &owner(), 0, 50).await.unwrap();
    let tb2_block = sync
        .items
        .iter()
        .find(|it| {
            it.subject
                == Subject::Blocked {
                    thread: worker.clone(),
                    root: turn_id("tb2"),
                    kind: BlockKind::BudgetExhausted,
                }
        })
        .unwrap();
    assert_eq!(tb2_block.state, OutboxState::Resolved);
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::CancelTurn {
            thread: worker.clone(),
            turn: turn_id("tb2"),
        }),
        NOW + 12,
    )
    .await
    .unwrap();
    let _ = stage.work().await; // Drain tb2's queued offer before testing w-review.

    // ReviewThread: Later -> Deferred { until }, wake when due -> Open, Park -> Resolved.
    let worker2 = thread_id("w-review");
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::OpenThread {
            bot: bot(),
            id: worker2.clone(),
            routine: false,
            title: Title::new("Review").unwrap(),
            provider: None,
            availability: ProviderAvailability::Available,
        }),
        NOW + 20,
    )
    .await
    .unwrap();
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::Send {
            thread: worker2.clone(),
            new: turn_id("tr1"),
            sender: owner().to_string(),
            audience: Audience::DirectOwner,
            message: message("mr1", "finish"),
            coalesce: None,
        }),
        NOW + 20,
    )
    .await
    .unwrap();
    stage.set(NOW + 20);
    let work = next_work(&mut stage).await;
    stage.complete(&work, "done").await;
    let review_subject = Subject::Review {
        thread: worker2.clone(),
        result: turn_id("tr1"),
    };
    let before_review = outbox.sync(&tenant(), &owner(), 0, 50).await.unwrap();
    assert!(
        before_review
            .items
            .iter()
            .any(|it| it.subject == review_subject && it.state == OutboxState::Open)
    );
    let due_at = NOW + 20 + REVIEW_AFTER_MS;
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::ReviewThread {
            thread: worker2.clone(),
            live: Live::default(),
            result: turn_id("tr1"),
            choice: Choice::Later,
        }),
        due_at,
    )
    .await
    .unwrap();
    let deferred_page = outbox.sync(&tenant(), &owner(), 0, 50).await.unwrap();
    let deferred = deferred_page
        .items
        .iter()
        .find(|it| it.subject == review_subject)
        .unwrap();
    assert_eq!(
        deferred.state,
        OutboxState::Deferred {
            until: due_at + LATER_MS
        }
    );
    let deferred_seq = deferred.change_seq;
    outbox.advance(due_at + LATER_MS - 1).await.unwrap();
    assert!(
        !outbox
            .open(&tenant(), &owner(), 50)
            .await
            .unwrap()
            .iter()
            .any(|it| it.subject == review_subject)
    );
    outbox.advance(due_at + LATER_MS).await.unwrap();
    let woken = outbox
        .sync(&tenant(), &owner(), deferred_seq, 50)
        .await
        .unwrap();
    assert_eq!(woken.items.len(), 1);
    assert_eq!(woken.items[0].subject, review_subject);
    assert_eq!(woken.items[0].state, OutboxState::Open);
    assert!(woken.items[0].change_seq > deferred_seq);

    bots.execute(
        &tenant(),
        &Call::of_host(Intent::ReviewThread {
            thread: worker2.clone(),
            live: Live::default(),
            result: turn_id("tr1"),
            choice: Choice::Park,
        }),
        due_at + LATER_MS + 1,
    )
    .await
    .unwrap();
    let parked = outbox
        .sync(&tenant(), &owner(), woken.next_cursor, 50)
        .await
        .unwrap();
    assert_eq!(parked.items[0].state, OutboxState::Resolved);
}

#[tokio::test]
async fn tool_approval_decide_and_close_drive_ear_follower_atomically() {
    let fake = FakePlatform::new(false, []);
    let mut stage = Stage::with(Arc::new(fake), NOW).await;
    let store = stage.store();
    let host = stage.host();
    let outbox = Outbox::new(store.clone());

    stage
        .messaging()
        .allow(&tenant(), &owner(), &bot(), "fake".into(), "direct".into())
        .await
        .unwrap();

    stage.say("t-app", "run tool").await;
    let work = next_work(&mut stage).await;
    let attempt_id = Views::new(store.clone())
        .attempt(&tenant(), &owner(), &main_thread())
        .await
        .unwrap()
        .unwrap();
    host.runs()
        .report(
            &tenant(),
            &attempt_id,
            attempt::Command::Start { by: device() },
            None,
            NOW + 1,
        )
        .await
        .unwrap();

    // Seed ap-1 as Waiting in host `approvals`, Outbox, and Delivery so real `Runs::decide_approval`
    // exercises `Ear::approval(ApprovalEvent::Decided)` atomically via `tell_with`.
    let subject1 = Subject::ToolApproval {
        attempt: attempt_id.clone(),
        approval_id: "ap-1".into(),
    };
    let head = OutboxHead {
        owner: owner(),
        next_seq: 2,
    };
    let item1 = open_item(
        OpenItem {
            subject: subject1.clone(),
            owner: owner(),
            bot: bot(),
            thread: main_thread(),
            audience: Audience::DirectOwner,
            attention: Attention::L2,
        },
        1,
        NOW + 1,
    )
    .unwrap();
    let delivery1 = Delivery::new_for_turn(
        "d-ap-1".into(),
        turn_id("t-app"),
        bot(),
        Content::NeedsYou {
            thread: main_thread(),
            title: "Main".into(),
            why: Waits::ToolApproval,
        },
        (Route::Push("p1".into()), "fake".into()),
        NOW + 1,
    )
    .with_subject(subject1.clone());
    let approval_waiting = |id: &str| {
        json!({
            "head": { "state": "waiting", "approval_id": id },
            "asked_at": NOW + 1,
        })
        .to_string()
    };
    byok_store::runs::write_rows(
        &*store,
        &tenant(),
        Vec::new(),
        vec![
            byok_store::runs::RowChange {
                area: "approvals".into(),
                key: attempt_id.to_string(),
                expected: None,
                body: approval_waiting("ap-1"),
                places: Vec::new(),
                wake: None,
            },
            byok_store::runs::RowChange {
                area: HEAD_AREA.into(),
                key: owner().to_string(),
                expected: None,
                body: serde_json::to_string(&head).unwrap(),
                places: Vec::new(),
                wake: None,
            },
            byok_store::runs::RowChange {
                area: "bot.outbox_item".into(),
                key: subject1.key(),
                expected: None,
                body: serde_json::to_string(&item1).unwrap(),
                places: vec![
                    byok_store::runs::Place {
                        index: "owner_seq".into(),
                        group: owner().to_string(),
                        at: 1,
                    },
                    byok_store::runs::Place {
                        index: "owner_open".into(),
                        group: owner().to_string(),
                        at: NOW + 1,
                    },
                    byok_store::runs::Place {
                        index: "attempt_active".into(),
                        group: attempt_id.to_string(),
                        at: NOW + 1,
                    },
                ],
                wake: None,
            },
            byok_store::runs::RowChange {
                area: DELIVERY_AREA.into(),
                key: "d-ap-1".into(),
                expected: None,
                body: serde_json::to_string(&delivery1).unwrap(),
                places: vec![byok_store::runs::Place {
                    index: "subject".into(),
                    group: subject1.key(),
                    at: NOW + 1,
                }],
                wake: Some(NOW + 1),
            },
        ],
    )
    .await
    .unwrap();

    host.runs()
        .decide_approval(
            &tenant(),
            &attempt_id,
            "ap-1",
            ApprovalVerdict::Approve,
            NOW + 2,
        )
        .await
        .unwrap();
    let page = outbox.sync(&tenant(), &owner(), 1, 10).await.unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].subject, subject1);
    assert_eq!(page.items[0].state, OutboxState::Resolved);
    let deliveries = stage
        .messaging()
        .deliveries(&tenant(), &bot(), 10)
        .await
        .unwrap();
    assert_eq!(deliveries.len(), 1);
    assert!(deliveries[0].is_superseded());

    // Now seed ap-2 as Waiting, then settle the attempt so `Ear::follow` (Answer L1) and
    // `Ear::approval(Closed)` (supersede ap-2) share one transaction and coalesce `bot.outbox_head`.
    let head_row = store
        .load_row(&tenant(), HEAD_AREA, owner().as_str())
        .await
        .unwrap()
        .unwrap();
    let mut head_next: OutboxHead = serde_json::from_str(&head_row.value).unwrap();
    let ap2_seq = head_next.allocate();
    let ap_row = store
        .load_row(&tenant(), "approvals", attempt_id.as_str())
        .await
        .unwrap()
        .unwrap();
    let subject2 = Subject::ToolApproval {
        attempt: attempt_id.clone(),
        approval_id: "ap-2".into(),
    };
    let item2 = open_item(
        OpenItem {
            subject: subject2.clone(),
            owner: owner(),
            bot: bot(),
            thread: main_thread(),
            audience: Audience::DirectOwner,
            attention: Attention::L2,
        },
        ap2_seq,
        NOW + 3,
    )
    .unwrap();
    byok_store::runs::write_rows(
        &*store,
        &tenant(),
        Vec::new(),
        vec![
            byok_store::runs::RowChange {
                area: "approvals".into(),
                key: attempt_id.to_string(),
                expected: Some(ap_row.revision),
                body: approval_waiting("ap-2"),
                places: Vec::new(),
                wake: None,
            },
            byok_store::runs::RowChange {
                area: HEAD_AREA.into(),
                key: owner().to_string(),
                expected: Some(head_row.revision),
                body: serde_json::to_string(&head_next).unwrap(),
                places: Vec::new(),
                wake: None,
            },
            byok_store::runs::RowChange {
                area: "bot.outbox_item".into(),
                key: subject2.key(),
                expected: None,
                body: serde_json::to_string(&item2).unwrap(),
                places: vec![
                    byok_store::runs::Place {
                        index: "owner_seq".into(),
                        group: owner().to_string(),
                        at: ap2_seq,
                    },
                    byok_store::runs::Place {
                        index: "owner_open".into(),
                        group: owner().to_string(),
                        at: NOW + 3,
                    },
                    byok_store::runs::Place {
                        index: "attempt_active".into(),
                        group: attempt_id.to_string(),
                        at: NOW + 3,
                    },
                ],
                wake: None,
            },
        ],
    )
    .await
    .unwrap();

    stage.complete(&work, "finished while ap-2 waited").await;
    let page = outbox.sync(&tenant(), &owner(), 0, 20).await.unwrap();
    assert_eq!(
        page.items
            .iter()
            .find(|i| i.subject == subject2)
            .unwrap()
            .state,
        OutboxState::Superseded
    );
    assert!(page.items.iter().any(|i| {
        i.subject
            == Subject::Answer {
                turn: turn_id("t-app"),
            }
            && i.state == OutboxState::Open
    }));
}

#[tokio::test]
async fn in_flight_superseded_delivery_converges_and_retracts_only_when_supported() {
    let fake = FakePlatform::new(
        true,
        [Sent::Refused {
            code: "503".into(),
            words: "temp".into(),
            again: Some(1_000),
        }],
    );
    fake.hold_next();
    let mut stage = Stage::with(Arc::new(fake.clone()), NOW).await;
    let store = stage.store();
    let host = stage.host();
    stage
        .messaging()
        .receive(&host, &tenant(), incoming("in1", Some(HOUR)), coalesce())
        .await
        .unwrap();
    let work = next_work(&mut stage).await;
    stage.complete(&work, "answer").await;
    let due = stage.messaging().due().await.unwrap();
    assert_eq!(due.len(), 1);
    let messaging = stage.messaging();
    let sending_task = tokio::spawn(async move {
        messaging.send(&due[0]).await.unwrap();
    });
    while fake.sent().is_empty() {
        yield_now().await;
    }
    let delivery_id = fake.sent()[0].clone();
    let row = store
        .load_row(&tenant(), DELIVERY_AREA, &delivery_id)
        .await
        .unwrap()
        .unwrap();
    let delivery: Delivery = serde_json::from_str(&row.value).unwrap();
    let cancelled = delivery.cancel(NOW + 5).unwrap();
    byok_store::runs::write_rows(
        &*store,
        &tenant(),
        Vec::new(),
        vec![byok_store::runs::RowChange {
            area: DELIVERY_AREA.into(),
            key: delivery_id.clone(),
            expected: Some(row.revision),
            body: serde_json::to_string(&cancelled).unwrap(),
            places: Vec::new(),
            wake: None,
        }],
    )
    .await
    .unwrap();
    fake.release();
    sending_task.await.unwrap();
    let after = store
        .load_row(&tenant(), DELIVERY_AREA, &delivery_id)
        .await
        .unwrap()
        .unwrap();
    let after: Delivery = serde_json::from_str(&after.value).unwrap();
    assert_eq!(after.shown(NOW + 10), Shown::Superseded);
    assert!(stage.messaging().due().await.unwrap().is_empty());
    assert!(fake.retracted().is_empty());

    let fake_ok = FakePlatform::new(
        true,
        [Sent::Taken {
            message: "p99".into(),
        }],
    );
    fake_ok.hold_next();
    let mut stage = Stage::with(Arc::new(fake_ok.clone()), NOW).await;
    let store = stage.store();
    let host = stage.host();
    stage
        .messaging()
        .receive(&host, &tenant(), incoming("in2", Some(HOUR)), coalesce())
        .await
        .unwrap();
    let work = next_work(&mut stage).await;
    stage.complete(&work, "answer").await;
    let due = stage.messaging().due().await.unwrap();
    let messaging = stage.messaging();
    let sending_task = tokio::spawn(async move {
        messaging.send(&due[0]).await.unwrap();
    });
    while fake_ok.sent().is_empty() {
        yield_now().await;
    }
    let delivery_id = fake_ok.sent()[0].clone();
    let row = store
        .load_row(&tenant(), DELIVERY_AREA, &delivery_id)
        .await
        .unwrap()
        .unwrap();
    let delivery: Delivery = serde_json::from_str(&row.value).unwrap();
    let cancelled = delivery.cancel(NOW + 5).unwrap();
    byok_store::runs::write_rows(
        &*store,
        &tenant(),
        Vec::new(),
        vec![byok_store::runs::RowChange {
            area: DELIVERY_AREA.into(),
            key: delivery_id.clone(),
            expected: Some(row.revision),
            body: serde_json::to_string(&cancelled).unwrap(),
            places: Vec::new(),
            wake: None,
        }],
    )
    .await
    .unwrap();
    fake_ok.release();
    sending_task.await.unwrap();
    stage.pass(5);
    run_messaging(&stage).await;
    let after = store
        .load_row(&tenant(), DELIVERY_AREA, &delivery_id)
        .await
        .unwrap()
        .unwrap();
    let after: Delivery = serde_json::from_str(&after.value).unwrap();
    assert_eq!(after.shown(NOW + 10), Shown::Arrived);
    assert_eq!(fake_ok.retracted(), vec!["p99"]);

    let fake_no = FakePlatform::new(
        false,
        [Sent::Taken {
            message: "p100".into(),
        }],
    );
    fake_no.hold_next();
    let mut stage = Stage::with(Arc::new(fake_no.clone()), NOW).await;
    let store = stage.store();
    let host = stage.host();
    stage
        .messaging()
        .receive(&host, &tenant(), incoming("in3", Some(HOUR)), coalesce())
        .await
        .unwrap();
    let work = next_work(&mut stage).await;
    stage.complete(&work, "answer").await;
    let due = stage.messaging().due().await.unwrap();
    let messaging = stage.messaging();
    let sending_task = tokio::spawn(async move {
        messaging.send(&due[0]).await.unwrap();
    });
    while fake_no.sent().is_empty() {
        yield_now().await;
    }
    let delivery_id = fake_no.sent()[0].clone();
    let row = store
        .load_row(&tenant(), DELIVERY_AREA, &delivery_id)
        .await
        .unwrap()
        .unwrap();
    let delivery: Delivery = serde_json::from_str(&row.value).unwrap();
    let cancelled = delivery.cancel(NOW + 5).unwrap();
    byok_store::runs::write_rows(
        &*store,
        &tenant(),
        Vec::new(),
        vec![byok_store::runs::RowChange {
            area: DELIVERY_AREA.into(),
            key: delivery_id.clone(),
            expected: Some(row.revision),
            body: serde_json::to_string(&cancelled).unwrap(),
            places: Vec::new(),
            wake: None,
        }],
    )
    .await
    .unwrap();
    fake_no.release();
    sending_task.await.unwrap();
    stage.pass(5);
    run_messaging(&stage).await;
    assert!(fake_no.retracted().is_empty());
}

#[tokio::test]
async fn working_state_persists_survives_reset_and_clears_on_clear_context() {
    let mut stage = Stage::new(NOW).await;
    let store = stage.store();
    let host = stage.host();
    let bots = Bots::new(host.runs().clone());

    stage.say("t1", "start task").await;
    let work = next_work(&mut stage).await;
    let doc = json!({
        "working_state": {
            "goal": "Ship ADR-0021",
            "completed": ["P1"],
            "pending": ["P3"],
            "constraints": ["Keep v8"],
            "artifacts": ["api.tsv"]
        }
    });
    stage.complete_with(&work, "saved", doc).await;
    let stored = store
        .load_row(&tenant(), WORKING_STATE_AREA, main_thread().as_str())
        .await
        .unwrap()
        .unwrap();
    let row: WorkingStateRow = serde_json::from_str(&stored.value).unwrap();
    let saved_ws: WorkingState = row.state.unwrap();
    assert_eq!(saved_ws.goal, "Ship ADR-0021");

    // Oversized Chinese update (each entry fits schema maxLength=1024, total UTF-8 > 4 KiB)
    // -> refused in TurnEnd::refused while preserving previous valid state.
    let half = "字".repeat(700);
    stage.say("t2", "try bad update").await;
    let work2 = next_work(&mut stage).await;
    let doc_big = json!({
        "working_state": {
            "goal": "Should fail",
            "completed": [half, "字".repeat(700)]
        }
    });
    stage.complete_with(&work2, "refused update", doc_big).await;
    let stored2 = store
        .load_row(&tenant(), WORKING_STATE_AREA, main_thread().as_str())
        .await
        .unwrap()
        .unwrap();
    let row2: WorkingStateRow = serde_json::from_str(&stored2.value).unwrap();
    assert_eq!(row2.state.unwrap().goal, "Ship ADR-0021");
    let main = bots
        .thread(&tenant(), &main_thread())
        .await
        .unwrap()
        .unwrap();
    let last_end = bots
        .turn_end(&tenant(), &main.last().unwrap().turn)
        .await
        .unwrap()
        .unwrap();
    assert!(
        last_end
            .refused
            .iter()
            .any(|r| r.why == WhyNot::WorkingStateTooLarge)
    );

    // ClearContext atomically clears WorkingStateRow to state: None.
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::ClearContext {
            thread: main_thread(),
        }),
        NOW + 100,
    )
    .await
    .unwrap();
    let cleared = store
        .load_row(&tenant(), WORKING_STATE_AREA, main_thread().as_str())
        .await
        .unwrap()
        .unwrap();
    let cleared_row: WorkingStateRow = serde_json::from_str(&cleared.value).unwrap();
    assert!(cleared_row.state.is_none());

    stage.say("t3", "fresh start").await;
    let fresh_work = next_work(&mut stage).await;
    assert!(!fresh_work.text.contains("Ship ADR-0021"));
    assert!(!fresh_work.text.contains("Keep v8"));

    // Verify WorkingState also survives Deed::Retarget and session_lost (not cleared).
    stage
        .complete_with(
            &fresh_work,
            "after reset",
            json!({
                "working_state": { "goal": "Survive reset" },
                "open_thread": [{
                    "localId": "rt",
                    "title": "Retargeted",
                    "request": "save state",
                    "provider": "fast",
                    "reason": "initial"
                }]
            }),
        )
        .await;
    let worker_work = next_work(&mut stage).await;
    stage
        .complete_with(
            &worker_work,
            "worker saved",
            json!({ "working_state": { "goal": "Survive retarget" } }),
        )
        .await;
    let worker_id = bots
        .find(
            &tenant(),
            byok_bot_collaboration::store::Find::All(&bot()),
            None,
            10,
        )
        .await
        .unwrap()
        .into_iter()
        .map(|(_, id)| id)
        .next()
        .unwrap();
    // Main thread issues Deed::Retarget on the worker thread (with "slow" offered in Reach).
    stage.say("t-retarget", "switch worker model").await;
    let main_retarget = next_work(&mut stage).await;
    let bot_row = bots.bot(&tenant(), &bot()).await.unwrap().unwrap();
    let main_row = bots
        .thread(&tenant(), &main_thread())
        .await
        .unwrap()
        .unwrap();
    let worker_row = bots.thread(&tenant(), &worker_id).await.unwrap().unwrap();
    let rt_turn = bots
        .turn(&tenant(), &turn_id("t-retarget"))
        .await
        .unwrap()
        .unwrap();
    let rt_root = bots
        .root(&tenant(), &turn_id("t-retarget"))
        .await
        .unwrap()
        .unwrap();
    let rt_run = main_row.running().unwrap().run.clone();
    let dev_slots = Slots::new(SlotsOf::Device(main_row.running().unwrap().device.clone()));
    let bot_slots = Slots::new(SlotsOf::Bot(bot()));
    let providers = ["fast".to_owned(), "slow".to_owned()];
    let Decision::Commit { rows: rt_rows, .. } = decide(
        Command::End {
            bot: &bot_row,
            thread: &main_row,
            root: &rt_root,
            workers: &bot_slots,
            device: &dev_slots,
            run: rt_run,
            turn: &rt_turn,
            owner: &owner(),
            rules: &[],
            reach: &Reach {
                threads: std::slice::from_ref(&worker_row),
                reacted: &[],
                routines: &[],
                open_routines: None,
                active: 1,
                providers: &providers,
                replaces: None,
                limits: &Limits::DEFAULT,
            },
            report: Report::Ended {
                outcome: Outcome::Succeeded {
                    note: None,
                    asks: Vec::new(),
                    deeds: vec![Deed::Retarget {
                        thread: worker_id.clone(),
                        provider: "slow".into(),
                        reason: "deeper reasoning".into(),
                    }],
                    working_state: None,
                },
                session: None,
                used: None,
                memory_changed: Vec::new(),
            },
        },
        NOW + 120,
    )
    .unwrap() else {
        panic!()
    };
    assert!(
        !rt_rows
            .iter()
            .any(|row| matches!(row, Row::WorkingState(_)))
    );
    let retargeted_worker = rt_rows
        .iter()
        .find_map(|row| {
            if let Row::Thread(t) = row
                && t.id() == &worker_id
            {
                Some(t.clone())
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(retargeted_worker.provider(), Some("slow"));
    // Persist the retargeted worker row and trigger a fresh turn on main (clearing main's session
    // would lose it, whereas session_lost preserves WorkingState).
    let (worker_stored, worker_rev) = store
        .load_row(&tenant(), "bot.thread", worker_id.as_str())
        .await
        .unwrap()
        .map(|v| (v.value, v.revision))
        .unwrap();
    let _ = worker_stored;
    byok_store::runs::write_rows(
        &*store,
        &tenant(),
        Vec::new(),
        vec![byok_store::runs::RowChange {
            area: "bot.thread".into(),
            key: worker_id.to_string(),
            expected: Some(worker_rev),
            body: serde_json::to_string(&retargeted_worker).unwrap(),
            places: Vec::new(),
            wake: None,
        }],
    )
    .await
    .unwrap();
    // WorkingState for the retargeted worker remains intact in the store.
    let ws_after_retarget: WorkingStateRow = serde_json::from_str(
        &store
            .load_row(&tenant(), WORKING_STATE_AREA, worker_id.as_str())
            .await
            .unwrap()
            .unwrap()
            .value,
    )
    .unwrap();
    assert_eq!(ws_after_retarget.state.unwrap().goal, "Survive retarget");
    // Complete main's pending turn so the main thread is free for the session_lost check.
    stage.complete(&main_retarget, "retargeted").await;

    // Trigger session_lost via ReaderSessionUnavailable decline (before claim) -> fresh retry still
    // receives WorkingState.
    stage.say("t4", "after lost").await;
    let lost_work = stage.work().await;
    assert_eq!(lost_work.len(), 1);
    let decline_attempt = Views::new(store.clone())
        .attempt(&tenant(), &owner(), &main_thread())
        .await
        .unwrap()
        .unwrap();
    let decline_payload = Payload::decode(
        MessageType::TaskDecline,
        &json!({
            "reason": "session lost",
            "code": "reader_session_unavailable",
            "retryable": false
        })
        .to_string(),
    )
    .unwrap();
    host.runs()
        .report(
            &tenant(),
            &decline_attempt,
            attempt::Command::Settle {
                by: device(),
                executor: None,
                report: attempt::Report::Declined {
                    reason: "session_lost".into(),
                    retryable: false,
                },
            },
            Some(&decline_payload),
            NOW + 200,
        )
        .await
        .unwrap();
    let retry_work = next_work(&mut stage).await;
    assert!(retry_work.text.contains("Survive reset"));
}

#[tokio::test]
async fn a_turn_finishing_after_clear_cannot_restore_its_working_state() {
    let mut stage = Stage::new(NOW).await;
    let bots = Bots::new(stage.host().runs().clone());
    stage.say("t1", "start task").await;
    let work = next_work(&mut stage).await;
    bots.execute(
        &tenant(),
        &Call::of_host(Intent::ClearContext {
            thread: main_thread(),
        }),
        NOW + 1,
    )
    .await
    .unwrap();
    stage
        .complete_with(
            &work,
            "finished after clear",
            json!({"working_state": {"goal": "oldgoal_beforeclear"}}),
        )
        .await;

    stage.say("t2", "fresh start").await;
    let fresh = next_work(&mut stage).await;
    assert!(!fresh.text.contains("oldgoal_beforeclear"));
}

#[tokio::test]
async fn a_reassigned_lead_keeps_its_answer_but_loses_publication_on_commit_retry() {
    use byok_bot_collaboration::store::LeadAnswer;
    use byok_bot_collaboration::views::Which;
    use byok_store::runs::RowChange;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let fake = FakePlatform::new(true, []);
    let mut stage = Stage::with(Arc::new(fake.clone()), NOW).await;
    stage
        .messaging()
        .allow(&tenant(), &owner(), &bot(), "fake".into(), "direct".into())
        .await
        .unwrap();
    let store = stage.store();
    let marker = RowChange {
        area: "product.assignment".into(),
        key: "topic".into(),
        body: "1".into(),
        ..Default::default()
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let first = marker.clone();
    stage.lead_policy = Arc::new(move |_| match count.fetch_add(1, Ordering::SeqCst) {
        0 => LeadAnswer::Publish(vec![first.clone()]),
        1 => LeadAnswer::Publish(vec![RowChange {
            body: "2".into(),
            ..first.clone()
        }]),
        _ => LeadAnswer::EvidenceOnly,
    });

    for id in ["first", "late"] {
        let host = stage.host();
        let call = Call::of_host(Intent::Send {
            thread: main_thread(),
            new: turn_id(id),
            sender: owner().to_string(),
            audience: Audience::Coordinated { is_lead: true },
            message: message(id, "check"),
            coalesce: None,
        });
        host.command(&tenant(), &owner(), &call, NOW).await.unwrap();
        let work = next_work(&mut stage).await;
        stage.complete(&work, id).await;
        run_messaging(&stage).await;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        store
            .load_row(&tenant(), &marker.area, &marker.key)
            .await
            .unwrap()
            .unwrap()
            .value,
        "1"
    );
    let page = Outbox::new(store.clone())
        .sync(&tenant(), &owner(), 0, 10)
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(
        page.items[0].subject,
        Subject::Answer {
            turn: turn_id("first")
        }
    );
    assert_eq!(fake.sent().len(), 1);
    let turns = Views::new(store)
        .turns(&tenant(), &owner(), &main_thread(), Which::Newest, 1)
        .await
        .unwrap();
    assert_eq!(turns.items[0].answer.as_ref().unwrap().text, "late");
}
