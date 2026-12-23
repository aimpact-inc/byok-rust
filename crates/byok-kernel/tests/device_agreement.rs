//! Runs the device rules against the attempt rules of the coordinator, in every interleaving of
//! messages, cancellation, revocation, daemon crashes and failed writes. A crash can cut the effects
//! of a decision off after any one of them, and the worker survives it. Once in each history, a
//! message overtakes the ones before it.
#![allow(clippy::unwrap_used)]

use byok_kernel::attempt::{self, Attempt, Closing, Outcome, Report, Settlement};
use byok_kernel::device::{
    Decision, Effect, Execution, Input, Message, Offer, Phase, Runner, decide,
};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId, MessageId};
use std::collections::{HashMap, HashSet, VecDeque};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Worker {
    Never,
    /// It was started, and nobody proved that it is gone.
    Possible,
    Gone,
}

/// Where a message of the coordinator is. An unacknowledged message arrives again after a crash.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Mail {
    None,
    Waiting,
    Acknowledged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Answer {
    Claim {
        accepted: bool,
    },
    Report,
    /// The report was refused, because a message that it needs has not arrived.
    ReportTooEarly,
    Message {
        accepted: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct World {
    attempt: Attempt,
    retired: bool,
    offer: Mail,
    cancel: Mail,
    /// The journal has what the agent said.
    said: bool,
    /// The product has it.
    took_message: bool,

    // On the disk and in the process table: a crash of the daemon keeps these.
    journal: Option<Execution>,
    worker: Worker,
    starts: u8,
    locked: bool,

    // In the memory of the daemon.
    running: bool,
    /// The input whose decision could not be persisted.
    again: Option<Input>,
    outbox: VecDeque<Message>,
    answers: VecDeque<Answer>,
    admitting: bool,
    starting: bool,
    stopping: bool,

    overtaken: bool,
}

fn installation() -> InstallationId {
    InstallationId::new("installation-1").unwrap()
}

fn runner() -> Runner {
    Runner {
        executor: Executor::new("codex").unwrap(),
        steer: false,
    }
}

fn said() -> MessageId {
    MessageId::new("message-1").unwrap()
}

fn result() -> Digest {
    Digest::new("sha256:a").unwrap()
}

impl World {
    fn new() -> Self {
        let id = AttemptId::new("attempt-1").unwrap();
        let (attempt, _) = Attempt::offer(id, installation(), AgentId::new("agent-1").unwrap());
        Self {
            attempt,
            retired: false,
            offer: Mail::Waiting,
            cancel: Mail::None,
            said: false,
            took_message: false,
            journal: None,
            worker: Worker::Never,
            starts: 0,
            locked: false,
            running: true,
            again: None,
            outbox: VecDeque::new(),
            answers: VecDeque::new(),
            admitting: false,
            starting: false,
            stopping: false,
            overtaken: false,
        }
    }

    fn crash(mut self) -> Self {
        self.running = false;
        self.again = None;
        self.outbox.clear();
        self.answers.clear();
        self.admitting = false;
        self.starting = false;
        self.stopping = false;
        self
    }

    /// Decides one input. Returns the world after all effects, the world after a crash behind each
    /// of them, and the world in which the state could not be written. One write fails at a time.
    fn feed(self, input: Input) -> Vec<Self> {
        let source = input.clone();
        let decision = decide(self.journal.as_ref(), input);
        let (next, effects) = match decision {
            Decision::Commit { next, effects } => (Some(next), effects),
            Decision::Keep { effects } | Decision::Refuse { effects, .. } => (None, effects),
        };
        let mut worlds = vec![self.clone().crash()];
        if next.is_some() && self.again.is_none() {
            let mut world = self.clone();
            world.again = Some(source.clone());
            worlds.push(world);
        }
        let mut world = self;
        for effect in effects {
            world.run(effect, &source, next.as_ref());
            worlds.push(world.clone().crash());
        }
        worlds.push(world);
        worlds
    }

    fn run(&mut self, effect: Effect, input: &Input, next: Option<&Execution>) {
        match effect {
            Effect::Persist => {
                let fixed = self.journal.as_ref().and_then(Execution::report).cloned();
                self.journal = next.cloned();
                self.said |= matches!(input, Input::Say(_));
                if fixed.is_some() {
                    assert_eq!(self.journal.as_ref().unwrap().report(), fixed.as_ref());
                }
            }
            Effect::Acknowledge => {
                let stored = self.journal.as_ref();
                if matches!(input, Input::MessageDecided { .. }) {
                    // The answer came with the request, so nothing waits for this.
                } else if *input == Input::Cancel {
                    // Before the offer there is nothing to store: the coordinator refuses the claim.
                    assert!(stored.is_none_or(|execution| execution.report().is_some()));
                    self.cancel = Mail::Acknowledged;
                } else {
                    assert!(stored.is_some() && matches!(input, Input::Offer(_)));
                    self.offer = Mail::Acknowledged;
                }
            }
            Effect::Admit => self.admitting = true,
            Effect::Send(message) => self.outbox.push_back(message),
            Effect::StartWorker => {
                let stored = self.journal.as_ref().unwrap();
                assert!(matches!(stored.phase(), Phase::Starting { .. }));
                self.starts += 1;
                assert_eq!(self.starts, 1, "the execution started twice");
                self.worker = Worker::Possible;
                self.starting = true;
            }
            Effect::StopWorker => {
                assert!(!self.stopping, "two stops run side by side");
                self.stopping = true;
            }
            Effect::ReleaseWorkspace => {
                assert_ne!(self.worker, Worker::Possible, "the worker may still run");
                self.locked = false;
            }
            Effect::RevokeTools | Effect::MessageDecided { .. } => {}
            Effect::AskHost { .. }
            | Effect::TellHost { .. }
            | Effect::Answer { .. }
            | Effect::Steer
            | Effect::RefuseSteer(_) => panic!("{effect:?} was not asked for"),
        }
    }

    /// Hands one message to the coordinator and checks that the two rule sets agree.
    fn deliver(&self, position: usize) -> (Self, Option<Answer>) {
        let mut world = self.clone();
        let message = world.outbox[position].clone();
        let Some(mut command) = message.clone().command(installation()) else {
            // The Host takes it until the attempt ends, and says the same again to a repetition.
            let is_open = !matches!(world.attempt.phase(), attempt::Phase::Settled { .. });
            world.took_message |= is_open;
            let accepted = world.took_message;
            return (world, Some(Answer::Message { accepted }));
        };
        // A decline has no executor on the wire.
        if let attempt::Command::Settle {
            executor,
            report: Report::Declined { .. },
            ..
        } = &mut command
        {
            *executor = None;
        }
        let decided = world.attempt.decide(command);
        if let Ok(attempt::Decision::Commit { next, .. }) = &decided {
            world.attempt = next.clone();
        }
        let answer = match message {
            Message::Say(_) => unreachable!("it is no command"),
            Message::Claim { .. } => {
                assert!(matches!(
                    decided,
                    Ok(_) | Err(attempt::Refusal::Cancelled | attempt::Refusal::AlreadySettled)
                ));
                Some(Answer::Claim {
                    accepted: decided.is_ok(),
                })
            }
            Message::Start => {
                assert!(
                    matches!(
                        decided,
                        Ok(_) | Err(attempt::Refusal::Cancelled | attempt::Refusal::AlreadySettled)
                    ) || (position > 0 && decided == Err(attempt::Refusal::NotClaimed))
                );
                None
            }
            Message::Settle { .. }
                if (self.overtaken || position > 0)
                    && matches!(decided, Err(attempt::Refusal::NotClaimed)) =>
            {
                Some(Answer::ReportTooEarly)
            }
            Message::Settle { report, .. } => {
                // Only a revocation can settle the attempt before the device does.
                if decided.is_err() {
                    assert_eq!(decided, Err(attempt::Refusal::AlreadySettled), "{report:?}");
                    assert!(world.retired);
                }
                Some(Answer::Report)
            }
        };
        (world, answer)
    }

    /// The steps that happen by themselves, sooner or later.
    fn progress(&self) -> Vec<Self> {
        if !self.running {
            let mut world = self.clone();
            world.running = true;
            return match world.journal {
                // Nothing else may come before the recovery is persisted, so a failed write
                // leaves the world as it was.
                Some(_) => {
                    let mut worlds = world.feed(Input::Recover);
                    worlds.retain(|world| world.again.is_none());
                    worlds
                }
                None => vec![world],
            };
        }
        let mut worlds = Vec::new();
        if let Some(input) = &self.again {
            // `feed` sees the old `again`, so the second try does not fail as well.
            let decided = |input: Input| {
                let worlds = self.clone().feed(input);
                worlds.into_iter().map(|mut world| {
                    world.again = None;
                    world
                })
            };
            worlds.extend(decided(input.clone()));
            if self.journal.as_ref().is_some_and(|e| e.report().is_none()) {
                worlds.extend(decided(Input::Fail {
                    reason: "disk".into(),
                    retryable: true,
                }));
            }
        }
        if self.offer == Mail::Waiting {
            worlds.extend(self.clone().feed(Input::Offer(Offer {
                attempt: self.attempt.id().clone(),
                agent: self.attempt.agent().clone(),
                seals_input: false,
                seals_output: false,
            })));
        }
        if self.cancel == Mail::Waiting {
            worlds.extend(self.clone().feed(Input::Cancel));
        }
        if !self.outbox.is_empty() {
            let (mut world, answer) = self.deliver(0);
            // The answer is lost, so the transport sends the message again.
            worlds.push(world.clone());
            world.outbox.pop_front();
            world.answers.extend(answer);
            worlds.push(world);
        }
        if let Some(answer) = self.answers.front() {
            let mut world = self.clone();
            world.answers.pop_front();
            worlds.extend(world.feed(match answer {
                Answer::Claim { accepted: true } => Input::ClaimAccepted,
                Answer::Claim { accepted: false } => Input::ClaimRefused {
                    reason: "refused".into(),
                },
                Answer::Report => Input::ReportAnswered,
                Answer::ReportTooEarly => Input::ReportTooEarly,
                Answer::Message { accepted } => Input::MessageDecided {
                    message: said(),
                    accepted: *accepted,
                },
            }));
        }
        let fail = || Input::Fail {
            reason: "broken".into(),
            retryable: true,
        };
        if self.admitting {
            let mut world = self.clone();
            world.admitting = false;
            worlds.extend(world.clone().feed(fail()));
            world.locked = true;
            worlds.extend(world.feed(Input::Admitted(runner())));
        }
        if self.starting {
            let mut world = self.clone();
            world.starting = false;
            worlds.extend(world.clone().feed(Input::WorkerStarted));
            worlds.extend(world.feed(fail()));
        }
        let phase = self.journal.as_ref().map(Execution::phase);
        if matches!(phase, Some(Phase::Running { .. })) {
            worlds.extend(self.clone().feed(fail()));
            worlds.extend(self.clone().feed(Input::Completed { result: result() }));
            worlds.extend(self.clone().feed(Input::Say(said())));
        }
        if self.stopping {
            let mut world = self.clone();
            world.stopping = false;
            worlds.extend(world.clone().feed(Input::StopFailed));
            // The proof covers a start that was still in progress.
            world.starting = false;
            world.worker = Worker::Gone;
            worlds.extend(world.feed(Input::WorkerStopped));
        }
        worlds
    }

    /// The steps that may never happen.
    fn interference(&self) -> Vec<Self> {
        let mut worlds = Vec::new();
        for (command, cancels) in [
            (
                attempt::Command::Cancel {
                    reason: "user".into(),
                },
                true,
            ),
            (
                attempt::Command::Retire {
                    cause: "revoked".into(),
                },
                false,
            ),
        ] {
            if let Ok(attempt::Decision::Commit { next, .. }) = self.attempt.decide(command) {
                let mut world = self.clone();
                world.attempt = next;
                if cancels {
                    world.cancel = Mail::Waiting;
                } else {
                    world.retired = true;
                }
                worlds.push(world);
            }
        }
        if !self.overtaken {
            for position in 1..self.outbox.len() {
                let (mut world, answer) = self.deliver(position);
                world.outbox.remove(position);
                world.answers.extend(answer);
                world.overtaken = true;
                worlds.push(world);
            }
        }
        if self.running {
            worlds.push(self.clone().crash());
            // A shutdown or a limit can end the execution at any time.
            if self.journal.as_ref().is_some_and(|e| e.report().is_none()) {
                worlds.extend(self.clone().feed(Input::Fail {
                    reason: "shutdown".into(),
                    retryable: true,
                }));
            }
        }
        worlds
    }

    fn check_end(&self) {
        let execution = self.journal.as_ref().unwrap();
        assert!(
            matches!(execution.phase(), Phase::Ended { .. }),
            "{self:#?}"
        );
        assert!(!self.locked);
        let attempt::Phase::Settled { settlement } = self.attempt.phase() else {
            panic!("the attempt stays open: {self:#?}");
        };
        let report = execution.report().unwrap();
        // Only a cancellation, a revocation or a report that overtook it keeps it from the product.
        if self.said && *report != Report::Cancelled && !self.retired && !self.overtaken {
            assert!(self.took_message, "{self:#?}");
        }
        if self.said && matches!(report, Report::Completed { .. }) {
            assert!(self.took_message, "{self:#?}");
        }
        match settlement {
            Settlement::Installation {
                report: settled, ..
            } => assert_eq!(settled, report),
            Settlement::Host { closed_by, .. } => {
                assert!(
                    matches!(closed_by, Closing::Report(late) if late == report) || self.retired
                );
            }
            Settlement::Retired { .. } => assert!(self.retired),
        }
        if let Some(Outcome::Completed { result }) = self.attempt.outcome() {
            assert_eq!(
                report,
                &Report::Completed {
                    result: result.clone()
                }
            );
        }
    }
}

#[test]
fn the_device_and_the_coordinator_always_settle_on_the_same_report() {
    let mut index = HashMap::from([(World::new(), 0_usize)]);
    let mut worlds = vec![World::new()];
    let mut before: Vec<Vec<usize>> = vec![Vec::new()];
    let mut ends = Vec::new();
    let mut outcomes = HashSet::new();
    let mut current = 0;
    while current < worlds.len() {
        let world = worlds[current].clone();
        let progress = world.progress();
        if progress.is_empty() {
            world.check_end();
            outcomes.insert(std::mem::discriminant(
                world.journal.as_ref().unwrap().report().unwrap(),
            ));
            ends.push(current);
        }
        for (next, by_itself) in progress
            .into_iter()
            .map(|next| (next, true))
            .chain(world.interference().into_iter().map(|next| (next, false)))
        {
            let number = *index.entry(next.clone()).or_insert_with(|| {
                worlds.push(next);
                before.push(Vec::new());
                worlds.len() - 1
            });
            if by_itself {
                before[number].push(current);
            }
        }
        current += 1;
    }
    println!("{} combined states", worlds.len());
    assert_eq!(outcomes.len(), 5, "a kind of report is never sent");

    // No world is stuck: without further interference, each one can still reach an end.
    let mut finishes = vec![false; worlds.len()];
    let mut queue = VecDeque::from(ends);
    while let Some(number) = queue.pop_front() {
        if !std::mem::replace(&mut finishes[number], true) {
            queue.extend(&before[number]);
        }
    }
    if let Some(stuck) = finishes.iter().position(|finishes| !finishes) {
        panic!("stuck: {:#?}", worlds[stuck]);
    }
}
