//! Cards: an action outside that a Bot wants, and the owner's word about it.
//!
//! A [`Card`] never changes, so an approval cannot come to mean something else. The thread row
//! says at which [`Step`] it is, and [`CardEnd`] is written once.

use super::ask::{About, follow};
use super::{
    Bot, Decision, Effect, Kind, Refusal, Reply, Row, Rule, Scope, Source, Thread, commit,
};
use crate::{CardId, ClaimId, PersonId, TurnId};
use serde::{Deserialize, Serialize};

/// How long the owner can decide about a card.
pub const CARD_MS: u64 = 24 * 60 * 60 * 1000;
/// How long an approval waits for the start of its action. An action that could not start for
/// this long is not what the owner has in mind any more.
pub const APPROVAL_MS: u64 = CARD_MS;
/// The longest text of an error that is kept.
pub const ERROR_MAX_CHARS: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Card {
    pub id: CardId,
    pub about: About,
    /// Digest of the proposal. The owner's decision names it.
    pub digest: String,
    pub proposal: Proposal,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "proposal", rename_all = "snake_case")]
pub enum Proposal {
    Action(Action),
    /// Allow this kind of action of this Bot for good.
    Rule {
        kind: Kind,
        /// Words of the Bot.
        reason: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Action {
    pub kind: Kind,
    /// Words of the Bot. They can say something else than the draft, so the owner has to see the
    /// draft too.
    pub summary: String,
    /// The parameters as JSON, byte for byte as they are shown and carried out.
    pub draft: String,
}

/// Where an open card stands. The steps have this order and none comes twice.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "step", rename_all = "snake_case")]
pub enum Step {
    /// The owner has to decide.
    Pending { expires_at: u64 },
    /// Approved. The action has not started.
    Approved { approval: Approval },
    /// The holder of the claim carries the action out. Nobody else ever does.
    Acting {
        approval: Approval,
        claim: ClaimId,
        until: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Approval {
    pub by: Approver,
    pub at: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Approver {
    Owner,
    /// The owner's rule of this scope for the action of the card.
    Rule(Scope),
}

/// How a card ended. It is written once.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CardEnd {
    pub card: CardId,
    pub at: u64,
    pub ending: CardEnding,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "ending", rename_all = "snake_case")]
pub enum CardEnding {
    Rejected,
    /// Nobody decided in time, or the thread closed first.
    Expired,
    Approved {
        approval: Approval,
        outcome: ActionOutcome,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ActionOutcome {
    /// `result` is JSON.
    Done { result: Option<String> },
    /// The action says that it failed.
    Failed { error: String },
    /// Nothing happened outside.
    NotRun { why: NotRun },
    /// It started and nobody knows how it ended. It may have happened, so it is never repeated.
    Unknown { why: Lost },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotRun {
    Cancelled,
    /// The Host does not offer the action any more.
    NotOffered,
    /// The action means something else than when the owner approved it.
    ContractChanged,
    /// It could not start within [`APPROVAL_MS`].
    TooLate,
    BotStopped,
    /// The rule that approved it does not cover it any more, and the owner saw no card.
    RuleRevoked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Lost {
    Cancelled,
    Deadline,
    /// The process that held the claim is gone.
    HostRestarted,
    /// Whoever carries it out did not take it over in time.
    StartTimeout,
}

/// An action that the Host offers now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Offer {
    kind: Kind,
    run_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("an action runs for 1 second to 15 minutes")]
pub struct OfferError;

impl Offer {
    pub const RUN_MIN_MS: u64 = 1_000;
    pub const RUN_MAX_MS: u64 = 15 * 60 * 1000;

    pub fn new(kind: Kind, run_ms: u64) -> Result<Self, OfferError> {
        if (Self::RUN_MIN_MS..=Self::RUN_MAX_MS).contains(&run_ms) {
            Ok(Self { kind, run_ms })
        } else {
            Err(OfferError)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Approve,
    /// Also allows this kind of action of this Bot for good.
    ApproveAlways,
    Reject,
}

/// How the Host saw an action end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActionReport {
    Done { result: Option<String> },
    Failed { error: String },
    HostRestarted,
    StartTimeout,
}

#[derive(Clone, Debug)]
pub enum OnCard<'a> {
    Decide {
        bot: &'a Bot,
        by: PersonId,
        /// The digest of what the person saw.
        shown: String,
        verdict: Verdict,
        /// The rule of this Bot for the action, when the verdict can write one.
        rule: Option<&'a Rule>,
        /// The end of the card, when the thread does not list it any more.
        end: Option<&'a CardEnd>,
    },
    /// Claims the action. Only [`Reply::Act`] allows the caller to carry it out.
    Start {
        bot: &'a Bot,
        claim: ClaimId,
        /// The action as the Host offers it now.
        offer: Option<&'a Offer>,
        /// The row of the rule that approved the card, when a rule did.
        rule: Option<&'a Rule>,
    },
    End {
        /// Of the [`Step::Acting`] that ends. A process that starts again ends only the claims of
        /// the process that it replaces.
        claim: ClaimId,
        report: ActionReport,
    },
    Cancel {
        by: PersonId,
    },
    /// Ends the step whose time is over: see [`Step::ends_at`].
    Expire,
}

impl Step {
    pub(super) fn new(rule: Option<&Rule>, now: u64) -> Self {
        match rule {
            Some(rule) => Self::Approved {
                approval: Approval {
                    by: Approver::Rule(rule.scope().clone()),
                    at: now,
                },
            },
            None => Self::Pending {
                expires_at: now.saturating_add(CARD_MS),
            },
        }
    }

    /// When the step is over, if nothing happens before.
    pub fn ends_at(&self) -> u64 {
        match self {
            Self::Pending { expires_at } => *expires_at,
            Self::Approved { approval } => approval.at.saturating_add(APPROVAL_MS),
            Self::Acting { until, .. } => *until,
        }
    }

    /// How the card ends when nothing more can happen in this step.
    pub(super) fn cut(self, not_run: NotRun, lost: Lost) -> CardEnding {
        match self {
            Self::Pending { .. } => CardEnding::Expired,
            Self::Approved { approval } => CardEnding::Approved {
                approval,
                outcome: ActionOutcome::NotRun { why: not_run },
            },
            Self::Acting { approval, .. } => CardEnding::Approved {
                approval,
                outcome: ActionOutcome::Unknown { why: lost },
            },
        }
    }
}

pub(super) fn decide(
    thread: &Thread,
    card: &Card,
    new: TurnId,
    step: OnCard<'_>,
    now: u64,
) -> Result<Decision, Refusal> {
    card.about.is_in(thread)?;
    let at = thread.card(&card.id).cloned();
    let end_with = |ending, rows| end(thread, card, new.clone(), ending, now, rows);
    let late = at.as_ref().is_some_and(|at| at.ends_at() <= now);
    match step {
        OnCard::Decide {
            bot,
            by,
            shown,
            verdict,
            rule,
            end,
        } => {
            thread.belongs_to(bot.id())?;
            card.about.asks(&by)?;
            if shown != card.digest {
                return Err(Refusal::CardDiffers);
            }
            match at {
                Some(Step::Pending { .. }) => {}
                Some(Step::Approved { .. } | Step::Acting { .. }) => {
                    return repeated(verdict, true);
                }
                None => {
                    let end = end.filter(|end| end.card == card.id);
                    return match end.ok_or(Refusal::WrongRow)?.ending {
                        CardEnding::Expired => Err(Refusal::TooLate),
                        CardEnding::Rejected => repeated(verdict, false),
                        CardEnding::Approved { .. } => repeated(verdict, true),
                    };
                }
            }
            if late {
                return Err(Refusal::TooLate);
            }
            bot.takes_work()?;
            let approval = Approval {
                by: Approver::Owner,
                at: now,
            };
            let allow = |kind| Rule::allow(rule, &by, Scope::Bot(bot.id().clone()), kind, now);
            let written = match (verdict, &card.proposal) {
                (Verdict::Reject, _) => return end_with(CardEnding::Rejected, Vec::new()),
                (Verdict::ApproveAlways, Proposal::Rule { .. }) => return Err(Refusal::AlwaysAsk),
                (Verdict::Approve, Proposal::Rule { kind, .. }) => {
                    let outcome = ActionOutcome::Done { result: None };
                    let ending = CardEnding::Approved { approval, outcome };
                    return end_with(ending, allow(kind)?.into_iter().collect());
                }
                (Verdict::Approve, Proposal::Action(_)) => None,
                (Verdict::ApproveAlways, Proposal::Action(action)) => allow(&action.kind)?,
            };
            let mut next = thread.clone();
            next.set_card(&card.id, Step::Approved { approval });
            let mut rows = vec![Row::Thread(next)];
            rows.extend(written);
            Ok(commit(rows, Reply::Done))
        }
        OnCard::Start {
            bot,
            claim,
            offer,
            rule,
        } => {
            thread.belongs_to(bot.id())?;
            let (Some(Step::Approved { approval }), Proposal::Action(action)) =
                (at, &card.proposal)
            else {
                return Err(Refusal::CardNotReady);
            };
            let revoked = match &approval.by {
                Approver::Owner => false,
                Approver::Rule(scope) => {
                    let owner = &card.about.owner;
                    let rule = rule.filter(|rule| rule.scope() == scope && rule.owner() == owner);
                    !rule
                        .ok_or(Refusal::WrongRow)?
                        .covers(owner, bot.id(), &action.kind)
                }
            };
            let ready = match offer {
                _ if bot.takes_work().is_err() => Err(NotRun::BotStopped),
                _ if late => Err(NotRun::TooLate),
                _ if revoked => Err(NotRun::RuleRevoked),
                None => Err(NotRun::NotOffered),
                Some(offer) if offer.kind.action != action.kind.action => {
                    return Err(Refusal::WrongRow);
                }
                Some(offer) if offer.kind.contract != action.kind.contract => {
                    Err(NotRun::ContractChanged)
                }
                // The Host now wants the owner to be asked every time, and here nobody was.
                Some(offer)
                    if !offer.kind.repeatable && matches!(approval.by, Approver::Rule(_)) =>
                {
                    Err(NotRun::RuleRevoked)
                }
                Some(offer) => Ok(now.saturating_add(offer.run_ms)),
            };
            match ready {
                Ok(until) => {
                    let mut next = thread.clone();
                    next.set_card(
                        &card.id,
                        Step::Acting {
                            approval,
                            claim,
                            until,
                        },
                    );
                    let card = card.id.clone();
                    Ok(commit(vec![Row::Thread(next)], Reply::Act { card, until }))
                }
                Err(why) => {
                    let outcome = ActionOutcome::NotRun { why };
                    end_with(CardEnding::Approved { approval, outcome }, Vec::new())
                }
            }
        }
        OnCard::End { claim, report } => {
            let Some(Step::Acting {
                approval,
                claim: held,
                ..
            }) = at
            else {
                return Err(Refusal::CardNotReady);
            };
            if held != claim {
                return Err(Refusal::ClaimedByAnother);
            }
            let lost = |why| ActionOutcome::Unknown { why };
            let outcome = match report {
                _ if late => lost(Lost::Deadline),
                ActionReport::HostRestarted => lost(Lost::HostRestarted),
                ActionReport::StartTimeout => lost(Lost::StartTimeout),
                ActionReport::Done { result } => ActionOutcome::Done { result },
                ActionReport::Failed { error } => ActionOutcome::Failed {
                    error: error.chars().take(ERROR_MAX_CHARS).collect(),
                },
            };
            let ending = CardEnding::Approved { approval, outcome };
            end_with(ending, Vec::new())
        }
        OnCard::Cancel { by } => {
            card.about.asks(&by)?;
            match at {
                None | Some(Step::Pending { .. }) => Err(Refusal::CardNotReady),
                Some(step) if late => end_with(step.cut(NotRun::TooLate, Lost::Deadline), vec![]),
                Some(step) => end_with(step.cut(NotRun::Cancelled, Lost::Cancelled), vec![]),
            }
        }
        OnCard::Expire => match at {
            Some(step) if late => end_with(step.cut(NotRun::TooLate, Lost::Deadline), vec![]),
            Some(_) | None => Err(Refusal::NotDue),
        },
    }
}

/// The answer to a decision about a card that was decided before.
fn repeated(verdict: Verdict, approved: bool) -> Result<Decision, Refusal> {
    match (verdict, approved) {
        (Verdict::Approve, true) | (Verdict::Reject, false) => Ok(Decision::Unchanged(Reply::Done)),
        // The rule that this verdict also asks for may not exist, so it cannot say that it does.
        (Verdict::ApproveAlways, _) | (Verdict::Approve, false) | (Verdict::Reject, true) => {
            Err(Refusal::AlreadyDecided)
        }
    }
}

fn end(
    thread: &Thread,
    card: &Card,
    new: TurnId,
    ending: CardEnding,
    now: u64,
    mut rows: Vec<Row>,
) -> Result<Decision, Refusal> {
    let mut next = thread.clone();
    next.settle_card(&card.id);
    let effects = stop(&card.id, &ending).into_iter().collect();
    // Nobody decided, so there is nothing that the Bot has to work on.
    let silent = ending == CardEnding::Expired;
    let id = card.id.clone();
    rows.push(Row::CardEnd(CardEnd {
        card: id.clone(),
        at: now,
        ending,
    }));
    if silent {
        rows.push(Row::Thread(next));
    } else {
        let source = Source::Action { card: id };
        follow(next, &card.about, new, source, now, &mut rows)?;
    }
    Ok(Decision::Commit {
        rows,
        effects,
        reply: Reply::Done,
    })
}

/// Whoever still carries out an action whose end is unknown should stop.
pub(super) fn stop(card: &CardId, ending: &CardEnding) -> Option<Effect> {
    match ending {
        CardEnding::Approved {
            outcome: ActionOutcome::Unknown { .. },
            ..
        } => Some(Effect::StopAction { card: card.clone() }),
        CardEnding::Approved { .. } | CardEnding::Rejected | CardEnding::Expired => None,
    }
}
