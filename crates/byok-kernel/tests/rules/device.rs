//! Exports the rules of one execution on the device as `rules/device.json`.

use crate::{FORMAT, Head, add, document, json, lines, state_lines};
use byok_kernel::device::{
    Decision, Effect, Execution, Input, MAX_WAITING_APPROVALS, Message, NotSteered, Offer,
    OpenFault, Phase, Report, Runner, Verdict, decide,
};
use byok_kernel::{AgentId, ApprovalId, AttemptId, Executor, MessageId};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

const EXECUTOR: &str = "executor-a";
/// The agent says the first one. The second one is only for a decision about something else.
const MESSAGES: [&str; 2] = ["message-1", "message-2"];
/// The walk follows the lists of the first two. The last one is in no list, not even in a full one.
const APPROVALS: [&str; 3] = ["approval-1", "approval-2", "approval-18"];
const FAULTS: [OpenFault; 4] = [
    OpenFault::KeyUnavailable,
    OpenFault::OpenFailed,
    OpenFault::ContentMismatch,
    OpenFault::PolicyMismatch,
];

const LEFT_OUT: [&str; 7] = [
    "States: `walked` counts all that the walk found. Here are those with an answer of a new kind; rules/README.md says what a kind is.",
    "Values: only equality matters for ids. Reasons and the name of the executor are only passed on.",
    "Approvals: ids are asked for in one order, and 3 to 15 waiting requests are like 2 or 16.",
    "Sequences: a row is one command on one state.",
    "What the device does with an effect, when it repeats one, and what it stores beside the state.",
    "NotSteered::TooLong and NotSteered::Invalid: only the device knows them, and no rule gives them.",
    "Pairing and revocation of a device. No rule of `byok_kernel::device` is about them.",
];

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Limits {
    max_waiting_approvals: usize,
}

/// `Input` as data. serde checks that every variant and every field is here.
#[derive(Serialize)]
#[serde(remote = "Input", rename_all = "snake_case")]
enum InputRow {
    Offer(Offer),
    Cancel,
    Steer {
        sealed: bool,
    },
    HostDecided {
        approval: ApprovalId,
        #[serde(with = "VerdictRow")]
        verdict: Verdict,
    },
    MessageDecided {
        message: Option<MessageId>,
        accepted: bool,
    },
    ClaimAccepted,
    ClaimRefused {
        reason: String,
    },
    ReportAnswered,
    ReportTooEarly,
    Admitted(Runner),
    Fail {
        reason: String,
        retryable: bool,
    },
    Unopenable(#[serde(with = "OpenFaultRow")] OpenFault),
    Unsealable,
    WorkerStarted,
    Say(MessageId),
    Completed,
    WorkerStopped,
    StopFailed,
    ApprovalRequested(ApprovalId),
    DeviceDecided {
        approval: ApprovalId,
        #[serde(with = "VerdictRow")]
        verdict: Verdict,
    },
    Recover,
}

#[derive(Serialize)]
#[serde(remote = "OpenFault", rename_all = "snake_case")]
enum OpenFaultRow {
    KeyUnavailable,
    OpenFailed,
    ContentMismatch,
    PolicyMismatch,
}

#[derive(Serialize)]
#[serde(remote = "Verdict", rename_all = "snake_case")]
enum VerdictRow {
    Allow,
    Deny { reason: String },
}

#[derive(Serialize)]
#[serde(remote = "Effect", rename_all = "snake_case")]
enum EffectRow {
    Persist,
    Acknowledge,
    Admit,
    Send(#[serde(with = "MessageRow")] Message),
    StartWorker,
    RevokeTools,
    StopWorker,
    ReleaseWorkspace,
    AskHost {
        approval: ApprovalId,
        sealed: bool,
    },
    TellHost {
        approval: ApprovalId,
        allowed: bool,
    },
    Answer {
        approval: ApprovalId,
        #[serde(with = "VerdictRow")]
        verdict: Verdict,
    },
    Steer,
    RefuseSteer(#[serde(with = "NotSteeredRow")] NotSteered),
    MessageDecided {
        accepted: bool,
    },
}

#[derive(Serialize)]
#[serde(remote = "NotSteered", rename_all = "snake_case")]
enum NotSteeredRow {
    Unsupported,
    NotActive,
    TooLong,
    Invalid,
}

#[derive(Serialize)]
#[serde(remote = "Message", rename_all = "snake_case")]
enum MessageRow {
    Claim {
        executor: Executor,
    },
    Start,
    Say(MessageId),
    Settle {
        executor: Option<Executor>,
        report: Report,
        sealed: bool,
    },
}

#[derive(PartialEq, Serialize)]
struct Shown(#[serde(with = "EffectRow")] Effect);

#[derive(PartialEq, Serialize, Deserialize)]
struct Said {
    message: MessageId,
    accepted: Option<bool>,
}

#[derive(PartialEq, Serialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
enum Decided {
    Commit {
        phase: Phase,
        said: Option<Said>,
        effects: Vec<Shown>,
    },
    Keep {
        effects: Vec<Shown>,
    },
    Refuse {
        refusal: String,
        effects: Vec<Shown>,
    },
}

/// `null` is an execution that the device does not know.
type State = Option<Execution>;

#[derive(Serialize)]
struct StateRow<'a> {
    state: &'a State,
}

#[derive(Serialize)]
struct InputJson<'a>(#[serde(with = "InputRow")] &'a Input);

fn offer(seals_input: bool, seals_output: bool) -> Input {
    Input::Offer(Offer {
        attempt: AttemptId::new("attempt-1").unwrap(),
        agent: AgentId::new("agent-1").unwrap(),
        seals_input,
        seals_output,
    })
}

fn inputs() -> Vec<Input> {
    let runner = |steer| Runner {
        executor: Executor::new(EXECUTOR).unwrap(),
        steer,
    };
    let reason = || String::from("reason-a");
    let mut all = Vec::new();
    for (seals_input, seals_output) in [(false, false), (true, false), (false, true), (true, true)]
    {
        all.push(offer(seals_input, seals_output));
    }
    all.extend([true, false].map(|steer| Input::Admitted(runner(steer))));
    all.extend(FAULTS.map(Input::Unopenable));
    all.extend([
        Input::ClaimAccepted,
        Input::ClaimRefused { reason: reason() },
        Input::WorkerStarted,
        Input::Completed,
    ]);
    all.extend([true, false].map(|retryable| Input::Fail {
        reason: reason(),
        retryable,
    }));
    all.extend([
        Input::Unsealable,
        Input::Cancel,
        Input::WorkerStopped,
        Input::StopFailed,
        Input::ReportAnswered,
        Input::ReportTooEarly,
        Input::Recover,
        Input::Steer { sealed: false },
        Input::Steer { sealed: true },
    ]);
    let messages = MESSAGES.map(|id| MessageId::new(id).unwrap());
    all.extend(messages.clone().map(Input::Say));
    let [first, second] = messages.map(Some);
    for (message, accepted) in [
        (first.clone(), true),
        (first, false),
        (None, true),
        (None, false),
        (second, true),
    ] {
        all.push(Input::MessageDecided { message, accepted });
    }
    for approval in APPROVALS.map(|id| ApprovalId::new(id).unwrap()) {
        all.push(Input::ApprovalRequested(approval.clone()));
        for verdict in [Verdict::Allow, Verdict::Deny { reason: reason() }] {
            all.push(Input::HostDecided {
                approval: approval.clone(),
                verdict: verdict.clone(),
            });
            all.push(Input::DeviceDecided {
                approval: approval.clone(),
                verdict,
            });
        }
    }
    all
}

/// What the agent said has no accessor, so this reads the stored form.
fn said(execution: &Execution) -> Option<Said> {
    let mut stored = serde_json::to_value(execution).unwrap();
    serde_json::from_value(stored["said"].take()).unwrap()
}

fn decided(before: &State, decision: Decision) -> Decided {
    let shown = |effects: Vec<Effect>| effects.into_iter().map(Shown).collect();
    match decision {
        Decision::Commit { next, effects } => {
            // A row names the offer only once, so no transition may change it.
            assert!(
                before
                    .as_ref()
                    .is_none_or(|before| before.offer() == next.offer())
            );
            Decided::Commit {
                phase: next.phase().clone(),
                said: said(&next),
                effects: shown(effects),
            }
        }
        Decision::Keep { effects } => Decided::Keep {
            effects: shown(effects),
        },
        Decision::Refuse { cause, effects } => Decided::Refuse {
            refusal: format!("{cause:?}"),
            effects: shown(effects),
        },
    }
}

/// Where an answer is given. The same answer at two places is of two kinds.
fn place(state: &State) -> String {
    let Some(execution) = state else {
        return "unknown".into();
    };
    match execution.phase() {
        Phase::Received => {
            let offer = execution.offer();
            format!("received {} {}", offer.seals_input, offer.seals_output)
        }
        Phase::Claiming { .. } => "claiming".into(),
        Phase::Starting { .. } => "starting".into(),
        Phase::Running { .. } => "running".into(),
        Phase::Ending(ending) => format!("ending {:?}", ending.open()),
        Phase::Ended { .. } => "ended".into(),
    }
}

/// The answer without what the rules only pass on.
fn kind(before: &State, decided: &Decided) -> String {
    let was_said = before.as_ref().and_then(said);
    let mut kind = match decided {
        Decided::Commit {
            phase,
            said,
            effects,
        } => {
            let phase = match (before.as_ref().map(Execution::phase), phase) {
                (Some(Phase::Running { .. }), Phase::Running { approvals, .. }) => json(approvals),
                _ => json(phase),
            };
            let said = json(&(was_said != *said).then_some(said));
            format!("{phase} {said} {}", json(effects))
        }
        // An open message and one that the Host refused stop a completion in the same way.
        Decided::Refuse { refusal, .. } if refusal == "MessageOpen" => json(&was_said),
        Decided::Keep { .. } | Decided::Refuse { .. } => json(decided),
    };
    let reasons = ["reason-a"].into_iter().chain(FAULTS.map(OpenFault::code));
    for reason in reasons {
        let passed_on = format!(r#""reason":"{reason}","retryable":false"#);
        kind = kind.replace(&passed_on, r#""reason":"reason-a","retryable":true"#);
    }
    kind
}

/// An execution with the first `count` approval requests.
fn waiting(count: usize) -> State {
    let runner = Runner {
        executor: Executor::new(EXECUTOR).unwrap(),
        steer: true,
    };
    let mut inputs = vec![
        offer(false, false),
        Input::Admitted(runner),
        Input::ClaimAccepted,
        Input::WorkerStarted,
    ];
    inputs.extend((1..=count).map(|number| {
        Input::ApprovalRequested(ApprovalId::new(format!("approval-{number}")).unwrap())
    }));
    inputs.into_iter().fold(None, |state: State, input| {
        let Decision::Commit { next, .. } = decide(state.as_ref(), input) else {
            panic!("an input did not fit");
        };
        Some(next)
    })
}

/// Whether the walk goes on from here. The other states differ from one of these only in ids.
fn goes_on(state: &Execution) -> bool {
    let in_order = match state.phase() {
        Phase::Running { approvals, .. } => {
            APPROVALS[..2].iter().take(approvals.len()).eq(approvals
                .iter()
                .map(ApprovalId::as_str)
                .collect::<Vec<_>>()
                .iter())
        }
        Phase::Received
        | Phase::Claiming { .. }
        | Phase::Starting { .. }
        | Phase::Ending(_)
        | Phase::Ended { .. } => true,
    };
    in_order && said(state).is_none_or(|said| said.message.as_str() == MESSAGES[0])
}

pub fn export() -> String {
    let inputs = inputs();
    let mut walk: Vec<State> = Vec::new();
    let mut seen = HashSet::new();
    let mut kinds = HashSet::new();
    let mut rows = Vec::new();
    let mut at = 0;
    // The limit is far away from the lists that the walk follows.
    let full = [MAX_WAITING_APPROVALS, MAX_WAITING_APPROVALS + 1].map(waiting);
    for start in [Vec::from([None]), Vec::from(full)] {
        walk.extend(start);
        while at < walk.len() {
            let state = walk[at].clone();
            at += 1;
            let mut is_new = false;
            let mut on = Vec::new();
            for (index, input) in inputs.iter().enumerate() {
                let decision = decide(state.as_ref(), input.clone());
                if let Decision::Commit { next, .. } = &decision
                    && goes_on(next)
                    && seen.insert(next.clone())
                {
                    walk.push(Some(next.clone()));
                }
                let decided = decided(&state, decision);
                is_new |= kinds.insert((place(&state), index, kind(&state, &decided)));
                add(&mut on, decided, index);
            }
            if is_new {
                rows.push(state_lines(&StateRow { state: &state }, &on));
            }
        }
    }

    let head = Head {
        format: FORMAT,
        source: "byok-kernel device::decide, exported by crates/byok-kernel/tests/rules/device.rs",
        left_out: &LEFT_OUT,
        limits: Limits {
            max_waiting_approvals: MAX_WAITING_APPROVALS,
        },
    };
    document(
        &head,
        &[
            ("walked", walk.len().to_string()),
            (
                "commands",
                lines(inputs.iter().map(|input| json(&InputJson(input)))),
            ),
            ("states", lines(rows.into_iter())),
        ],
    )
}
