//! One request of a user, the attempts that serve it, and the queue in front of an Agent.
//!
//! An Agent on one installation has one home. One attempt at a time may write to it, while others
//! read it. All runs that write therefore form one [`Queue`] in the order of their submission, and
//! the runs that read form one for each [`Lane`]. One run holds a queue until it ends and nothing
//! of it can still execute; a run that waits for a retry keeps it. In the same decision that
//! releases the queue, the next run starts. How many lanes run at once is not limited here.
//!
//! [`State::decide`] and [`State::report`] are the only transition functions. A [`Change`] must
//! reach the store in one commit. Times are milliseconds since the Unix epoch and come from the
//! caller. [`Run::wake`] names the next one at which a run needs [`Command::Wake`].

use crate::attempt::{self, Attempt, Message, Outcome, Report, Settlement};
use crate::retention::Keep;
use crate::{AgentId, AttemptId, Digest, InstallationId, Lane, RunId};
use serde::{Deserialize, Serialize};

/// What the product asks for. A repetition is recognized because it is equal, so it holds no point
/// in time.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Submission {
    pub id: RunId,
    pub installation: InstallationId,
    pub agent: AgentId,
    pub home: Home,
    /// Milliseconds after the submission until [`Command::Wake`] ends the run if nobody claimed an
    /// attempt. A claim that arrives later, but before that command, is still accepted. A claimed
    /// attempt has no limit here.
    pub wait: u64,
    pub retry: Retry,
}

/// What a run does with the home of its Agent.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "access", rename_all = "snake_case")]
pub enum Home {
    Writer,
    /// Two runs that use the same session must name the same lane.
    Reader {
        lane: Lane,
    },
}

/// Runs with an equal key share one [`Queue`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct QueueKey {
    pub installation: InstallationId,
    pub agent: AgentId,
    pub home: Home,
}

impl Submission {
    pub fn queue_key(&self) -> QueueKey {
        QueueKey {
            installation: self.installation.clone(),
            agent: self.agent.clone(),
            home: self.home.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Retry {
    /// Milliseconds before each further attempt. Their number limits the attempts.
    pub delays: Vec<u64>,
    /// Also repeat an attempt that failed after its claim. It may have changed something before it
    /// failed, so the product decides this. An attempt that was declined did nothing.
    pub failures: bool,
}

impl Default for Retry {
    fn default() -> Self {
        Self {
            delays: vec![5 * 60_000, 15 * 60_000],
            failures: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Run {
    submission: Submission,
    submitted: u64,
    /// The place in the queue. Runs start in this order.
    position: u64,
    /// How many attempts were offered.
    attempts: u32,
    phase: Phase,
    /// When it came to [`Phase::Ended`].
    ended: Option<u64>,
    /// The digest of the content that is no longer stored.
    forgotten: Option<Digest>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum Phase {
    /// Another run holds the queue.
    Queued,
    // From here to `Stopping` the run holds the queue.
    /// The next attempt starts at this time.
    Waiting {
        until: u64,
    },
    /// The latest attempt has not been claimed.
    Offered,
    /// The latest attempt was claimed.
    Working,
    /// The Host cancelled a claimed attempt, and it may still execute.
    Stopping,
    Ended {
        conclusion: Conclusion,
    },
}

/// The outcome that the product sees. It never changes.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Conclusion {
    Completed {
        result: Digest,
    },
    /// The last attempt was claimed, and may have changed something before it failed.
    Failed {
        reason: String,
    },
    /// The installation refused the last attempt before its claim, so that attempt did nothing.
    Declined {
        reason: String,
    },
    Cancelled {
        reason: Option<String>,
    },
    /// No attempt was claimed in time.
    Expired,
}

/// The queue of one [`QueueKey`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Queue {
    pub holder: Option<RunId>,
    /// The highest position that a run received.
    pub last: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Command {
    Cancel {
        reason: String,
    },
    /// The installation was revoked.
    Retire {
        cause: String,
    },
    /// Do what the time asks for. Before [`Run::wake`] this is a replay.
    Wake,
}

/// What a decision can read. All of it must come from one moment of the store.
#[derive(Clone, Copy, Debug)]
pub struct State<'a> {
    pub queue: &'a Queue,
    pub run: &'a Run,
    /// [`State::report`] is about this attempt. For [`State::decide`] it is [`Run::attempt`].
    pub attempt: Option<&'a Attempt>,
    /// The first run of the queue in [`Phase::Queued`].
    pub next: Option<&'a Run>,
}

/// What one commit writes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Change {
    /// Present when a run changes, even if the queue stays equal: the revision of the queue guards
    /// all its runs.
    pub queue: Option<Queue>,
    pub runs: Vec<Run>,
    /// The next state of [`State::attempt`].
    pub attempt: Option<Attempt>,
    /// A new attempt.
    pub started: Option<Attempt>,
    /// Messages to the installation of the queue, in order.
    pub messages: Vec<Message>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    Commit(Box<Change>),
    /// There is nothing to do, or it was already done. Nothing is written.
    Replay,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error(transparent)]
    Attempt(#[from] attempt::Refusal),
    #[error("the run already ended")]
    Ended,
    #[error("the state lacks the attempt that the run waits for")]
    AttemptMissing,
    #[error("the run would wait longer than a store can record")]
    WaitTooLong,
}

impl Run {
    /// Creates a run, and its first attempt when nobody holds the queue.
    pub fn submit(submission: Submission, queue: &Queue, now: u64) -> Result<Change, Refusal> {
        // Databases keep signed numbers. A retry never starts after the deadline, so this limits
        // every time of the run.
        let deadline = now.checked_add(submission.wait);
        if deadline.is_none_or(|deadline| i64::try_from(deadline).is_err()) {
            return Err(Refusal::WaitTooLong);
        }
        let run = Self {
            submission,
            submitted: now,
            position: queue.last + 1,
            attempts: 0,
            phase: Phase::Queued,
            ended: None,
            forgotten: None,
        };
        let mut change = Change::default();
        let mut queue = Queue {
            last: run.position,
            ..queue.clone()
        };
        if queue.holder.is_none() {
            queue.holder = Some(run.id().clone());
            run.start(now, now, &mut change);
        } else {
            change.runs.push(run);
        }
        change.queue = Some(queue);
        Ok(change)
    }

    pub fn id(&self) -> &RunId {
        &self.submission.id
    }

    pub fn submission(&self) -> &Submission {
        &self.submission
    }

    /// When the store accepted the submission.
    pub fn submitted(&self) -> u64 {
        self.submitted
    }

    pub fn phase(&self) -> &Phase {
        &self.phase
    }

    pub fn conclusion(&self) -> Option<&Conclusion> {
        match &self.phase {
            Phase::Ended { conclusion } => Some(conclusion),
            Phase::Queued
            | Phase::Waiting { .. }
            | Phase::Offered
            | Phase::Working
            | Phase::Stopping => None,
        }
    }

    pub fn ended(&self) -> Option<u64> {
        self.ended
    }

    /// Set when [`Self::forget`] removed the content of the run.
    pub fn forgotten(&self) -> Option<&Digest> {
        self.forgotten.as_ref()
    }

    /// The run without its content, or `None` while that must stay. The run itself and its attempts
    /// stay for ever: they tell a late report and a repeated submission from new ones.
    pub fn forget(&self, content: Digest, keep: Keep, now: u64) -> Option<Self> {
        let is_over = self.ended.is_some_and(|ended| keep.after(ended) <= now);
        (is_over && self.forgotten.is_none()).then(|| Self {
            forgotten: Some(content),
            ..self.clone()
        })
    }

    /// Every attempt that was offered, the latest one last.
    pub fn attempts(&self) -> impl Iterator<Item = AttemptId> + '_ {
        (1..=self.attempts).map(|number| AttemptId::of_run(self.id(), number))
    }

    /// The attempt that the run waits for.
    pub fn attempt(&self) -> Option<AttemptId> {
        match self.phase {
            Phase::Offered | Phase::Working | Phase::Stopping => {
                Some(AttemptId::of_run(self.id(), self.attempts))
            }
            Phase::Queued | Phase::Waiting { .. } | Phase::Ended { .. } => None,
        }
    }

    /// The place in the queue, while another run holds it.
    pub fn queued_at(&self) -> Option<u64> {
        matches!(self.phase, Phase::Queued).then_some(self.position)
    }

    /// When the run needs [`Command::Wake`]. Without a time, it waits for the installation or it
    /// ended.
    pub fn wake(&self) -> Option<u64> {
        match self.phase {
            Phase::Queued | Phase::Offered => Some(self.deadline()),
            Phase::Waiting { until } => Some(until.min(self.deadline())),
            Phase::Working | Phase::Stopping | Phase::Ended { .. } => None,
        }
    }

    fn deadline(&self) -> u64 {
        self.submitted.saturating_add(self.submission.wait)
    }

    /// Offers the next attempt, or waits for its time. A run that got the queue after its deadline
    /// also waits: its wake is due and ends it.
    fn start(mut self, at: u64, now: u64, change: &mut Change) {
        if now < at || now >= self.deadline() {
            self.phase = Phase::Waiting { until: at };
        } else {
            self.attempts += 1;
            self.phase = Phase::Offered;
            let (attempt, messages) = Attempt::offer_of_run(
                self.id().clone(),
                AttemptId::of_run(self.id(), self.attempts),
                self.submission.installation.clone(),
                self.submission.agent.clone(),
            );
            change.started = Some(attempt);
            change.messages.extend(messages);
        }
        change.runs.push(self);
    }

    /// When the next attempt may start after this settlement of the latest one.
    fn retry_at(&self, attempt: &Attempt, now: u64) -> Option<u64> {
        let attempt::Phase::Settled {
            settlement: Settlement::Installation { report, .. },
        } = attempt.phase()
        else {
            return None;
        };
        let repeats = match report {
            Report::Declined { retryable, .. } => *retryable,
            Report::Failed { retryable, .. } => *retryable && self.submission.retry.failures,
            Report::Completed { .. } | Report::Cancelled | Report::Interrupted => false,
        };
        // The first delay follows the first attempt.
        let used = usize::try_from(self.attempts).ok()?.checked_sub(1)?;
        let at = now.saturating_add(*self.submission.retry.delays.get(used)?);
        (repeats && at < self.deadline()).then_some(at)
    }
}

impl State<'_> {
    pub fn decide(&self, command: Command, now: u64) -> Result<Decision, Refusal> {
        let phase = &self.run.phase;
        match command {
            Command::Cancel { reason } => match phase {
                Phase::Queued | Phase::Waiting { .. } => Ok(self.end(cancelled(reason), now)),
                Phase::Offered | Phase::Working => {
                    self.forward(attempt::Command::Cancel { reason }, None, now)
                }
                Phase::Stopping
                | Phase::Ended {
                    conclusion: Conclusion::Cancelled { .. },
                } => Ok(Decision::Replay),
                Phase::Ended { .. } => Err(Refusal::Ended),
            },
            Command::Retire { cause } => match phase {
                Phase::Queued | Phase::Waiting { .. } => Ok(self.end(cancelled(cause), now)),
                Phase::Offered | Phase::Working | Phase::Stopping => {
                    self.forward(attempt::Command::Retire { cause }, None, now)
                }
                Phase::Ended { .. } => Ok(Decision::Replay),
            },
            Command::Wake => {
                if self.run.wake().is_none_or(|due| now < due) {
                    return Ok(Decision::Replay);
                }
                if now < self.run.deadline() {
                    // Only a waiting run is due before its deadline.
                    let mut change = self.change();
                    self.run.clone().start(now, now, &mut change);
                    return Ok(Decision::Commit(change.into()));
                }
                if self.run.attempt().is_none() {
                    return Ok(self.end(Conclusion::Expired, now));
                }
                let withdraw = attempt::Command::Cancel {
                    reason: "expired".into(),
                };
                self.forward(withdraw, Some(Conclusion::Expired), now)
            }
        }
    }

    /// Applies a command to [`State::attempt`], and everything that follows from it for the run
    /// and for the queue.
    pub fn report(&self, command: attempt::Command, now: u64) -> Result<Decision, Refusal> {
        self.forward(command, None, now)
    }

    /// `conclusion` replaces the one that the attempt gives, when this command ends the run.
    fn forward(
        &self,
        command: attempt::Command,
        conclusion: Option<Conclusion>,
        now: u64,
    ) -> Result<Decision, Refusal> {
        let attempt = self.attempt.ok_or(Refusal::AttemptMissing)?;
        let attempt::Decision::Commit { next, messages } = attempt.decide(command)? else {
            return Ok(Decision::Replay);
        };
        let mut change = Change {
            messages,
            ..Change::default()
        };
        // A run that ended by a cancellation leaves an attempt that still settles.
        if self.run.attempt().as_ref() == Some(next.id()) {
            self.follow(&next, conclusion, now, &mut change);
        }
        change.attempt = Some(next);
        Ok(Decision::Commit(change.into()))
    }

    fn follow(
        &self,
        attempt: &Attempt,
        conclusion: Option<Conclusion>,
        now: u64,
        change: &mut Change,
    ) {
        let phase = match (attempt.outcome(), attempt.phase()) {
            (None, _) => Phase::Working,
            (Some(_), attempt::Phase::Cancelling { executor, .. }) if executor.is_some() => {
                Phase::Stopping
            }
            // Nothing executes: the attempt settled, or it can no longer be claimed.
            (Some(outcome), _) => {
                if let Some(at) = self.run.retry_at(attempt, now) {
                    change.queue = Some(self.queue.clone());
                    self.run.clone().start(at, now, change);
                } else {
                    let conclusion = conclusion.unwrap_or_else(|| conclude(attempt, outcome));
                    self.finish(conclusion, now, change);
                }
                return;
            }
        };
        if phase != self.run.phase {
            change.queue = Some(self.queue.clone());
            change.runs.push(Run {
                phase,
                ..self.run.clone()
            });
        }
    }

    fn change(&self) -> Change {
        Change {
            queue: Some(self.queue.clone()),
            ..Change::default()
        }
    }

    fn end(&self, conclusion: Conclusion, now: u64) -> Decision {
        let mut change = Change::default();
        self.finish(conclusion, now, &mut change);
        Decision::Commit(change.into())
    }

    /// Ends the run. If it held the queue, the next run takes over.
    fn finish(&self, conclusion: Conclusion, now: u64, change: &mut Change) {
        let mut queue = self.queue.clone();
        let phase = Phase::Ended { conclusion };
        change.runs.push(Run {
            phase,
            ended: Some(now),
            ..self.run.clone()
        });
        if self.run.phase != Phase::Queued {
            queue.holder = self.next.map(|next| next.id().clone());
            if let Some(next) = self.next {
                next.clone().start(now, now, change);
            }
        }
        change.queue = Some(queue);
    }
}

fn cancelled(reason: String) -> Conclusion {
    Conclusion::Cancelled {
        reason: Some(reason),
    }
}

fn conclude(attempt: &Attempt, outcome: Outcome<'_>) -> Conclusion {
    match outcome {
        Outcome::Completed { result } => Conclusion::Completed {
            result: result.clone(),
        },
        Outcome::Failed { reason, .. } => {
            let reason = reason.into();
            if let attempt::Phase::Settled {
                settlement: Settlement::Installation { report, .. },
            } = attempt.phase()
                && matches!(report, Report::Declined { .. })
            {
                Conclusion::Declined { reason }
            } else {
                Conclusion::Failed { reason }
            }
        }
        Outcome::Cancelled { reason } => Conclusion::Cancelled {
            reason: reason.map(Into::into),
        },
    }
}
