//! Exports the state rules as `rules/*.json` and fails when a committed file is stale.
//!
//! Every row comes from a call to the kernel; these files choose only the inputs. To regenerate:
//! `BYOK_BLESS=1 cargo test -p byok-kernel --test rules`. The attempt is here, the other two have
//! a module each.
#![allow(clippy::unwrap_used)]

use byok_kernel::attempt::{Attempt, Command, Decision, Message, Outcome, Phase, Report};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId};
use serde::Serialize;

// Without a path these names mean `tests/device.rs` and `tests/run.rs`.
#[path = "rules/device.rs"]
mod device;
#[path = "rules/run.rs"]
mod run;

/// Changes when a reader of the file has to change, not when a rule changes.
const FORMAT: u32 = 1;

const ATTEMPT: &str = "attempt-1";
const AGENT: &str = "agent-1";
// Rules compare values only for equality, so "the same one" and "another one" cover every value.
// The first installation is the one that the attempt was offered to.
const INSTALLATIONS: [&str; 2] = ["installation-1", "installation-2"];
const EXECUTORS: [&str; 2] = ["executor-a", "executor-b"];
const CANCEL_REASONS: [&str; 2] = ["cancel-a", "cancel-b"];
const RETIRE_CAUSES: [&str; 2] = ["retire-a", "retire-b"];

const LEFT_OUT: [&str; 6] = [
    "Values: only equality matters, so two or three of each class stand for all strings and digests.",
    "States that no command sequence reaches from the offer, for example a damaged stored state.",
    "Sequences: a row is one command on one state. A history is a path through the rows.",
    "Concurrency and atomicity: the store compares revisions and commits state with messages.",
    "Checks outside the attempt: tenant, authentication, Agent echo, sealing, offer binding.",
    "The device rules (`byok_kernel::device`) and everything a Run decides, such as retries.",
];

/// What every file begins with. `limits` are the numbers that the kernel fixes.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Head<L> {
    format: u32,
    source: &'static str,
    left_out: &'static [&'static str],
    #[serde(flatten)]
    limits: L,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Limits {
    max_commits: usize,
}

#[derive(Serialize)]
struct Identity<'a> {
    id: &'a AttemptId,
    installation: &'a InstallationId,
    agent: &'a AgentId,
}

/// `Command` as data. The match in `From` breaks when the kernel gains a command or a field.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum CommandRow<'a> {
    Claim {
        by: &'a InstallationId,
        executor: &'a Executor,
    },
    Start {
        by: &'a InstallationId,
    },
    Settle {
        by: &'a InstallationId,
        executor: Option<&'a Executor>,
        report: &'a Report,
    },
    Cancel {
        reason: &'a str,
    },
    Retire {
        cause: &'a str,
    },
}

impl<'a> From<&'a Command> for CommandRow<'a> {
    fn from(command: &'a Command) -> Self {
        match command {
            Command::Claim { by, executor } => Self::Claim { by, executor },
            Command::Start { by } => Self::Start { by },
            Command::Settle {
                by,
                executor,
                report,
            } => Self::Settle {
                by,
                executor: executor.as_ref(),
                report,
            },
            Command::Cancel { reason } => Self::Cancel { reason },
            Command::Retire { cause } => Self::Retire { cause },
        }
    }
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum OutcomeRow<'a> {
    Completed { result: &'a Digest },
    Failed { reason: &'a str, retryable: bool },
    Cancelled { reason: Option<&'a str> },
}

impl<'a> From<Outcome<'a>> for OutcomeRow<'a> {
    fn from(outcome: Outcome<'a>) -> Self {
        match outcome {
            Outcome::Completed { result } => Self::Completed { result },
            Outcome::Failed { reason, retryable } => Self::Failed { reason, retryable },
            Outcome::Cancelled { reason } => Self::Cancelled { reason },
        }
    }
}

#[derive(PartialEq, Serialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
enum Decided {
    Commit { next: usize, messages: Vec<Message> },
    Replay,
    Refuse { refusal: String },
}

/// The commands, by index, that one state answers in the same way.
#[derive(Serialize)]
struct Group<D> {
    #[serde(flatten)]
    decided: D,
    commands: Vec<usize>,
}

fn add<D: PartialEq>(groups: &mut Vec<Group<D>>, decided: D, command: usize) {
    match groups.iter_mut().find(|group| group.decided == decided) {
        Some(group) => group.commands.push(command),
        None => groups.push(Group {
            decided,
            commands: vec![command],
        }),
    }
}

#[derive(Serialize)]
struct StateRow<'a> {
    phase: &'a Phase,
    outcome: Option<OutcomeRow<'a>>,
    on: &'a [Group<Decided>],
}

fn commands() -> Vec<Command> {
    let installations = INSTALLATIONS.map(|id| InstallationId::new(id).unwrap());
    let executors = EXECUTORS.map(|id| Executor::new(id).unwrap());
    let echoes = [None, Some(&executors[0]), Some(&executors[1])];
    // Two reports of one kind that differ in one field show that replay compares the whole report.
    let mut reports = ["digest-a", "digest-b"]
        .map(|digest| Report::Completed {
            result: Digest::new(digest).unwrap(),
        })
        .to_vec();
    for (reason, retryable) in [("reason-a", true), ("reason-a", false), ("reason-b", true)] {
        let reason = String::from(reason);
        reports.push(Report::Failed {
            reason: reason.clone(),
            retryable,
        });
        reports.push(Report::Declined { reason, retryable });
    }
    reports.extend([Report::Cancelled, Report::Interrupted]);

    let mut all = Vec::new();
    for by in &installations {
        for executor in &executors {
            all.push(Command::Claim {
                by: by.clone(),
                executor: executor.clone(),
            });
        }
        all.push(Command::Start { by: by.clone() });
        for echoed in echoes {
            for report in &reports {
                all.push(Command::Settle {
                    by: by.clone(),
                    executor: echoed.cloned(),
                    report: report.clone(),
                });
            }
        }
    }
    all.extend(CANCEL_REASONS.map(|reason| Command::Cancel {
        reason: reason.into(),
    }));
    all.extend(RETIRE_CAUSES.map(|cause| Command::Retire {
        cause: cause.into(),
    }));
    all
}

fn json(value: &impl Serialize) -> String {
    serde_json::to_string(value).unwrap()
}

/// One element per line, so that a changed rule shows as a few changed lines.
fn lines(rows: impl Iterator<Item = String>) -> String {
    format!("[\n{}\n]", rows.collect::<Vec<_>>().join(",\n"))
}

/// A state on its own line, and below it one line for each group.
fn state_lines<D: Serialize>(state: &impl Serialize, on: &[Group<D>]) -> String {
    let state = json(state);
    let on = lines(on.iter().map(json));
    format!("{},\"on\":{on}}}", state.strip_suffix('}').unwrap())
}

fn document<L: Serialize>(head: &Head<L>, parts: &[(&str, String)]) -> String {
    let mut text = String::from(json(head).strip_suffix('}').unwrap());
    for (name, part) in parts {
        text.push_str(&format!(",\n\"{name}\":{part}"));
    }
    text + "}\n"
}

fn export() -> String {
    let id = AttemptId::new(ATTEMPT).unwrap();
    let installation = InstallationId::new(INSTALLATIONS[0]).unwrap();
    let agent = AgentId::new(AGENT).unwrap();
    let (first, offer) = Attempt::offer(id.clone(), installation.clone(), agent.clone());
    let commands = commands();

    // Breadth first from the offer: a state's number is its position in this list.
    let mut states = vec![first];
    let mut table: Vec<Vec<Group<Decided>>> = Vec::new();
    while table.len() < states.len() {
        let state = states[table.len()].clone();
        // The file names these once, so no transition may change them.
        assert_eq!(
            (state.id(), state.installation(), state.agent()),
            (&id, &installation, &agent)
        );
        let mut groups = Vec::new();
        for (index, command) in commands.iter().enumerate() {
            let decided = match state.decide(command.clone()) {
                Ok(Decision::Commit { next, messages }) => {
                    let next = states.iter().position(|s| *s == next).unwrap_or_else(|| {
                        states.push(next);
                        states.len() - 1
                    });
                    Decided::Commit { next, messages }
                }
                Ok(Decision::Replay) => Decided::Replay,
                Err(refusal) => Decided::Refuse {
                    refusal: format!("{refusal:?}"),
                },
            };
            add(&mut groups, decided, index);
        }
        table.push(groups);
    }

    let head = Head {
        format: FORMAT,
        source: "byok-kernel Attempt::decide, exported by crates/byok-kernel/tests/rules.rs",
        left_out: &LEFT_OUT,
        limits: Limits {
            max_commits: Attempt::MAX_COMMITS,
        },
    };
    let attempt = json(&Identity {
        id: &id,
        installation: &installation,
        agent: &agent,
    });
    let offer = json(&Decided::Commit {
        next: 0,
        messages: offer,
    });
    let commands = lines(commands.iter().map(|c| json(&CommandRow::from(c))));
    let states = lines(states.iter().zip(&table).map(|(state, on)| {
        json(&StateRow {
            phase: state.phase(),
            outcome: state.outcome().map(OutcomeRow::from),
            on,
        })
    }));
    document(
        &head,
        &[
            ("attempt", attempt),
            ("offer", offer),
            ("commands", commands),
            ("states", states),
        ],
    )
}

fn is_current(name: &str, current: &str) {
    let path = format!("{}/rules/{name}", env!("CARGO_MANIFEST_DIR"));
    if std::env::var_os("BYOK_BLESS").is_some() {
        std::fs::write(path, current).unwrap();
        return;
    }
    let committed = std::fs::read_to_string(path).unwrap();
    let differs = committed
        .split('\n')
        .zip(current.split('\n'))
        .position(|(old, new)| old != new);
    assert!(
        committed == current,
        "rules/{name} is out of date (first different line: {:?}). Regenerate it with \
         `BYOK_BLESS=1 cargo test -p byok-kernel --test rules`",
        differs.map(|line| line + 1)
    );
}

#[test]
fn the_committed_attempt_rules_are_current() {
    is_current("attempt.json", &export());
}

#[test]
fn the_committed_run_rules_are_current() {
    is_current("run.json", &run::export());
}

#[test]
fn the_committed_device_rules_are_current() {
    is_current("device.json", &device::export());
}
