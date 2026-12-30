//! Nightly memory consolidation ("dreaming") rules for one Bot.
//!
//! Dreaming is off by default ([`Dream::off`]). While disabled it never wakes and never starts a
//! turn. Once enabled with a [`Nightly`] schedule, it starts at most one turn per local calendar
//! night in that schedule's time zone. Disabling clears the next wake time immediately while
//! keeping the last processed night, so re-enabling or changing the schedule on the same night
//! never starts a second turn for that night.

use super::memory::{
    DedupDecision, MOST_RESIDENT_BYTES, MemoryEntryRef, MemoryOriginAnchor, MemoryPartition,
    MemoryScope, PromotionConfirmation, PromotionDecision, ReviewCandidate, ReviewCandidateKind,
    VerifiedOrigin, can_auto_merge, can_promote, exact_dedup_key, normalized_comparison_key,
    sha256_bytes,
};
use super::{Bot, Refusal, Standing, Turn};
use crate::{BotId, PersonId, TurnId};
use byok_host::schedule::{Fields, Schedule, Unfit};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// Default local hour for nightly memory consolidation (03:00).
pub const DEFAULT_HOUR: i8 = 3;
/// Default local minute for nightly memory consolidation (03:00).
pub const DEFAULT_MINUTE: i8 = 0;

/// A start that comes later than this after its planned time says so.
const LATE_MS: u64 = 60_000;
/// A missed night older than this is skipped rather than replayed, so a late catch-up never runs
/// right before the next night's occurrence.
const MISSED_MS: u64 = 12 * 60 * 60 * 1000;

/// One local calendar date (`YYYY-MM-DD`) in a Bot's dreaming time zone.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Night(String);

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a night must be a calendar date in YYYY-MM-DD form")]
pub struct NightError;

impl Night {
    pub fn new(value: impl Into<String>) -> Result<Self, NightError> {
        let value = value.into();
        let bytes = value.as_bytes();
        if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
            return Err(NightError);
        }
        let year = parse_digits(&bytes[0..4])?;
        let month = u8::try_from(parse_digits(&bytes[5..7])?).map_err(|_| NightError)?;
        let day = u8::try_from(parse_digits(&bytes[8..10])?).map_err(|_| NightError)?;
        let max_day = days_in_month(year, month).ok_or(NightError)?;
        if day == 0 || day > max_day {
            return Err(NightError);
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Night {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for Night {
    type Error = NightError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<Night> for String {
    fn from(night: Night) -> Self {
        night.0
    }
}

fn parse_digits(bytes: &[u8]) -> Result<u16, NightError> {
    let mut value: u16 = 0;
    for byte in bytes {
        if !byte.is_ascii_digit() {
            return Err(NightError);
        }
        value = value * 10 + u16::from(byte - b'0');
    }
    Ok(value)
}

fn is_leap_year(year: u16) -> bool {
    (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400)
}

fn days_in_month(year: u16, month: u8) -> Option<u8> {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => Some(31),
        4 | 6 | 9 | 11 => Some(30),
        2 => Some(if is_leap_year(year) { 29 } else { 28 }),
        _ => None,
    }
}

/// When a Bot dreams: one local time every night, in one IANA time zone.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "NightlyFields", into = "NightlyFields")]
pub struct Nightly(Schedule);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NightlyFields {
    hour: i8,
    minute: i8,
    tz: String,
}

impl TryFrom<NightlyFields> for Nightly {
    type Error = Unfit;

    fn try_from(fields: NightlyFields) -> Result<Self, Self::Error> {
        Self::new(fields.hour, fields.minute, fields.tz)
    }
}

impl From<Nightly> for NightlyFields {
    fn from(nightly: Nightly) -> Self {
        let fields = nightly.0.fields();
        Self {
            hour: fields.hour,
            minute: fields.minute,
            tz: fields.tz.clone(),
        }
    }
}

impl Nightly {
    /// A nightly schedule at `hour:minute` in the IANA time zone `tz`.
    pub fn new(hour: i8, minute: i8, tz: impl Into<String>) -> Result<Self, Unfit> {
        let fields = Fields {
            minute,
            hour,
            days_of_week: None,
            day_of_month: None,
            month: None,
            tz: tz.into(),
        };
        Schedule::try_from(fields).map(Self)
    }

    /// The default nightly schedule ([`DEFAULT_HOUR`]:[`DEFAULT_MINUTE`]) in `tz`.
    pub fn in_zone(tz: impl Into<String>) -> Result<Self, Unfit> {
        Self::new(DEFAULT_HOUR, DEFAULT_MINUTE, tz)
    }

    pub fn hour(&self) -> i8 {
        self.0.fields().hour
    }

    pub fn minute(&self) -> i8 {
        self.0.fields().minute
    }

    pub fn tz(&self) -> &str {
        &self.0.fields().tz
    }

    pub fn schedule(&self) -> &Schedule {
        &self.0
    }

    /// The first occurrence strictly after `after`, in milliseconds since 1970.
    pub fn next(&self, after: u64) -> Option<u64> {
        self.0.next(after)
    }

    /// `at` formatted in the local time zone of this schedule.
    pub fn local(&self, at: u64) -> String {
        self.0.local(at)
    }

    /// The local calendar date of `at` in this schedule's time zone.
    pub fn night(&self, at: u64) -> Option<Night> {
        let local = self.0.local(at);
        let date = local.split_whitespace().next()?;
        Night::new(date).ok()
    }
}

/// Whether nightly memory consolidation is enabled for a Bot.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum State {
    /// Default. Never wakes and never starts a dreaming turn.
    Disabled {
        /// Kept from when dreaming was enabled, if ever.
        schedule: Option<Nightly>,
    },
    Enabled {
        schedule: Nightly,
        /// When dreaming starts next. `None` only at the end of the calendar.
        next: Option<u64>,
    },
}

/// The result of a closed occurrence. A scheduled or running dream has no outcome yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DreamOutcome {
    Skipped,
    Succeeded,
    Failed,
    Declined,
    Cancelled,
    Expired,
    Superseded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DreamReason {
    BotArchived,
    BotSuspended,
    QueueFull,
    Superseded,
    Refused,
    /// No device could take it, for example because the one of the Bot is not paired any more.
    NoPlace,
}

/// What the most recently closed night actually ran. `at` is the occurrence window's
/// end, in Unix milliseconds. Template and history facts are present only after dispatch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DreamRecord {
    pub occurrence_key: String,
    pub at: u64,
    pub outcome: DreamOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<DreamReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
    /// Only the product that selected the template knows if it fell back.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback: Option<bool>,
    /// Whole completed turns left for the next dream because they did not fit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deferred_turns: Option<usize>,
    /// What the Bot replied, if the night succeeded: what it would change in its memory. It quotes
    /// that memory. Nothing applies it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub report: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Occurrence {
    pub bot: BotId,
    pub turn: TurnId,
    pub planned: u64,
    pub key: String,
    pub at: u64,
    pub skipped: Option<DreamReason>,
    pub offered: Option<Offered>,
    /// Rows from before nights had a report do not have it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Offered {
    pub template: String,
    pub fallback: Option<bool>,
    pub deferred: usize,
    pub after: Option<TurnId>,
    pub through: Option<TurnId>,
}

impl Occurrence {
    pub fn skipped(mut self, refusal: Refusal) -> Self {
        self.skipped = Some(if refusal == Refusal::BotArchived {
            DreamReason::BotArchived
        } else if refusal == Refusal::BotSuspended {
            DreamReason::BotSuspended
        } else if refusal == Refusal::QueueFull {
            DreamReason::QueueFull
        } else {
            DreamReason::Refused
        });
        self
    }

    pub fn closed(&self, end: Option<&super::TurnEnd>) -> Option<DreamRecord> {
        use super::{Ending, Failure};
        let (outcome, reason) = match self.skipped {
            Some(reason) => (DreamOutcome::Skipped, Some(reason)),
            None => match &end?.ending {
                Ending::Succeeded { .. } => (DreamOutcome::Succeeded, None),
                Ending::Superseded => (DreamOutcome::Superseded, Some(DreamReason::Superseded)),
                Ending::Cancelled => (DreamOutcome::Cancelled, None),
                Ending::Failed { failure } => match failure {
                    Failure::Declined => (DreamOutcome::Declined, None),
                    Failure::Expired => (DreamOutcome::Expired, None),
                    Failure::Quota(_) | Failure::NoResult | Failure::Run { .. } => {
                        (DreamOutcome::Failed, None)
                    }
                },
            },
        };
        let offered = self.offered.as_ref();
        Some(DreamRecord {
            occurrence_key: self.key.clone(),
            at: self.at,
            outcome,
            reason,
            template: offered.map(|offer| offer.template.clone()),
            fallback: offered.and_then(|offer| offer.fallback),
            deferred_turns: offered.map(|offer| offer.deferred).filter(|n| *n > 0),
            report: self.report.clone(),
        })
    }

    /// Nothing but a successful consolidation may move the history cursor.
    pub fn cursor(&self, end: Option<&super::TurnEnd>) -> Option<TurnId> {
        let offered = self.offered.as_ref()?;
        if matches!(
            end.map(|end| &end.ending),
            Some(super::Ending::Succeeded { .. })
        ) {
            offered.through.clone()
        } else {
            offered.after.clone()
        }
    }
}

/// The latest night that dreaming processed.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Passed {
    pub night: Night,
    pub planned: u64,
    pub became: Became,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "became", rename_all = "snake_case")]
pub enum Became {
    Turn {
        turn: TurnId,
        is_late: bool,
    },
    /// It started nothing, for example because the Bot is suspended.
    Nothing {
        why: String,
    },
}

/// What a dreaming schedule has to do at a given time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Come {
    /// Start memory consolidation for this night.
    Start(Start),
    /// What it missed is too old or already passed for that night; advance without starting a turn.
    Skip,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Start {
    pub night: Night,
    pub planned: u64,
    pub is_late: bool,
}

/// Nightly memory consolidation state of one Bot.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Dream {
    bot: BotId,
    state: State,
    last: Option<Passed>,
}

impl Dream {
    /// Default state for every Bot: dreaming is disabled until the owner turns it on.
    pub fn off(bot: BotId) -> Self {
        Self {
            bot,
            state: State::Disabled { schedule: None },
            last: None,
        }
    }

    pub fn bot(&self) -> &BotId {
        &self.bot
    }

    pub fn is_enabled(&self) -> bool {
        match self.state {
            State::Disabled { .. } => false,
            State::Enabled { .. } => true,
        }
    }

    pub fn schedule(&self) -> Option<&Nightly> {
        match &self.state {
            State::Disabled { schedule } => schedule.as_ref(),
            State::Enabled { schedule, .. } => Some(schedule),
        }
    }

    /// When dreaming starts next. Always `None` while disabled.
    pub fn next(&self) -> Option<u64> {
        match &self.state {
            State::Disabled { .. } => None,
            State::Enabled { next, .. } => *next,
        }
    }

    pub fn last(&self) -> Option<&Passed> {
        self.last.as_ref()
    }

    /// Durable per-night deduplication key for [`super::Request`].
    pub fn request_key(&self, schedule: &Nightly, night: &Night) -> String {
        format!("dream/{:?}/{}/{night}", self.bot.as_str(), schedule.tz())
    }

    /// Enables dreaming with `schedule` (or updates its schedule while enabled). Repeating with
    /// the same schedule leaves the state unchanged.
    pub fn enable(&self, bot: &Bot, schedule: Nightly, now: u64) -> Result<Self, Refusal> {
        if bot.id() != &self.bot {
            return Err(Refusal::WrongRow);
        }
        match bot.standing() {
            Standing::Active | Standing::Suspended => {}
            Standing::Archived => return Err(Refusal::BotArchived),
        }
        if let State::Enabled {
            schedule: current, ..
        } = &self.state
            && *current == schedule
        {
            return Ok(self.clone());
        }
        let next = after_last(&schedule, self.last.as_ref(), now);
        Ok(Self {
            bot: self.bot.clone(),
            state: State::Enabled { schedule, next },
            last: self.last.clone(),
        })
    }

    /// Disables dreaming immediately. Clears `next` and keeps `last` so re-enabling on the same
    /// night cannot trigger a second turn for that night.
    pub fn disable(&self) -> Self {
        match &self.state {
            State::Disabled { .. } => self.clone(),
            State::Enabled { schedule, .. } => Self {
                bot: self.bot.clone(),
                state: State::Disabled {
                    schedule: Some(schedule.clone()),
                },
                last: self.last.clone(),
            },
        }
    }

    /// What to do at `now`, if anything. Always `None` while disabled or before `next`.
    pub fn come(&self, now: u64) -> Option<Come> {
        let State::Enabled { schedule, next } = &self.state else {
            return None;
        };
        let scheduled = (*next).filter(|at| *at <= now)?;
        let Some(planned) = missed(schedule, scheduled, now) else {
            return Some(Come::Skip);
        };
        let Some(night) = schedule.night(planned) else {
            return Some(Come::Skip);
        };
        if self.already_passed(schedule, planned, &night) {
            return Some(Come::Skip);
        }
        let is_late = now - planned > LATE_MS;
        Some(Come::Start(Start {
            night,
            planned,
            is_late,
        }))
    }

    /// Advances the dreaming state after `now` has reached its scheduled time.
    pub fn passed(&self, became: Option<(Start, Became)>, now: u64) -> Self {
        let mut next = self.clone();
        if let Some((Start { night, planned, .. }, became)) = became {
            next.last = Some(Passed {
                night,
                planned,
                became,
            });
        }
        if let State::Enabled {
            schedule,
            next: wake,
        } = &mut next.state
        {
            *wake = after_last(schedule, next.last.as_ref(), now);
        }
        next
    }

    /// Advances the dreaming state when starting the turn was refused. An archived Bot disables
    /// dreaming permanently.
    pub fn refused(&self, start: Start, why: Refusal, now: u64) -> Self {
        let became = Became::Nothing {
            why: why.to_string(),
        };
        let next = self.passed(Some((start, became)), now);
        if why == Refusal::BotArchived {
            return next.disable();
        }
        next
    }

    fn already_passed(&self, schedule: &Nightly, planned: u64, night: &Night) -> bool {
        let Some(last) = &self.last else {
            return false;
        };
        planned <= last.planned || is_same_night(schedule, last, night)
    }
}

fn is_same_night(schedule: &Nightly, last: &Passed, night: &Night) -> bool {
    match schedule.night(last.planned) {
        Some(last_in_zone) => *night == last_in_zone,
        None => *night == last.night,
    }
}

/// The first occurrence strictly after `now` and `last.planned` whose local night in `schedule`'s
/// time zone differs from `last`. Bounded to at most two steps because a daily schedule advances
/// one calendar date per occurrence.
fn after_last(schedule: &Nightly, last: Option<&Passed>, now: u64) -> Option<u64> {
    let last_planned = last.map_or(0, |last| last.planned);
    let mut cursor = now.max(last_planned);
    loop {
        let at = schedule.next(cursor)?;
        let Some(last) = last else {
            return Some(at);
        };
        let night = schedule.night(at)?;
        if !is_same_night(schedule, last, &night) {
            return Some(at);
        }
        cursor = at;
    }
}

/// The latest occurrence in `[max(scheduled, now - MISSED_MS), now]`.
fn missed(schedule: &Nightly, scheduled: u64, now: u64) -> Option<u64> {
    let oldest = now.saturating_sub(MISSED_MS);
    let mut time = if scheduled >= oldest {
        Some(scheduled)
    } else {
        schedule.next(oldest.saturating_sub(1))
    };
    let mut latest = None;
    while let Some(at) = time.filter(|at| *at <= now) {
        if at >= scheduled {
            latest = Some(at);
        }
        time = schedule.next(at);
    }
    latest
}

/// Kind of dry-run memory consolidation action.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsolidationAction {
    MergeExact,
    CompactResident,
    FlagReview,
}

/// One planned operation inside a [`ConsolidationPlan`] guarded by `expected_revision`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsolidationOp {
    pub path: String,
    pub expected_revision: String,
    pub action: ConsolidationAction,
    pub before_sha256: [u8; 32],
    pub after_sha256: [u8; 32],
    pub diff_summary: String,
    pub anchors: Vec<MemoryOriginAnchor>,
}

/// Dry-run preview produced before applying memory consolidation edits.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsolidationPlan {
    pub night: Night,
    pub scope: MemoryScope,
    pub ops: Vec<ConsolidationOp>,
    pub blocked_candidates: Vec<ReviewCandidate>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlanConflict {
    pub path: String,
    pub expected_revision: String,
    pub actual_revision: Option<String>,
    pub reason: String,
}

/// Pre-consolidation full file content captured outside `notes/` for CAS rollback.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsolidationSnapshotFile {
    pub path: String,
    pub content: String,
    pub sha256: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsolidationSnapshot {
    pub night: Night,
    pub manifest_sha256: [u8; 32],
    pub files: Vec<ConsolidationSnapshotFile>,
}

/// Observed state of one consolidated file when planning a CAS rollback.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RollbackEntry {
    pub path: String,
    pub current_revision: [u8; 32],
    pub applied_after_sha256: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RollbackConflict {
    pub path: String,
    pub expected_sha256: [u8; 32],
    pub actual_sha256: Option<[u8; 32]>,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RollbackOutcome {
    pub restore: Vec<ConsolidationSnapshotFile>,
    pub conflicts: Vec<RollbackConflict>,
}

impl ConsolidationPlan {
    /// Rejects any operation whose target revision changed or disappeared since preview generation.
    pub fn validate(
        &self,
        current_revisions: &BTreeMap<String, String>,
    ) -> Result<(), Vec<PlanConflict>> {
        let mut conflicts = Vec::new();
        for op in &self.ops {
            match current_revisions.get(&op.path) {
                None => conflicts.push(PlanConflict {
                    path: op.path.clone(),
                    expected_revision: op.expected_revision.clone(),
                    actual_revision: None,
                    reason: "file missing before consolidation apply".into(),
                }),
                Some(actual) if actual != &op.expected_revision => conflicts.push(PlanConflict {
                    path: op.path.clone(),
                    expected_revision: op.expected_revision.clone(),
                    actual_revision: Some(actual.clone()),
                    reason: "file revision changed since preview".into(),
                }),
                Some(_) => {}
            }
        }
        if conflicts.is_empty() {
            Ok(())
        } else {
            Err(conflicts)
        }
    }
}

impl ConsolidationSnapshot {
    /// Captures exact UTF-8 contents and computes a deterministic SHA-256 manifest digest.
    pub fn capture(night: Night, files: Vec<(String, String)>) -> Self {
        let mut captured: Vec<ConsolidationSnapshotFile> = files
            .into_iter()
            .map(|(path, content)| {
                let sha256 = sha256_bytes(content.as_bytes());
                ConsolidationSnapshotFile {
                    path,
                    content,
                    sha256,
                }
            })
            .collect();
        captured.sort_by(|left, right| left.path.cmp(&right.path));
        let manifest_pairs: Vec<(&str, &[u8; 32])> = captured
            .iter()
            .map(|file| (file.path.as_str(), &file.sha256))
            .collect();
        let encoded = serde_json::to_vec(&manifest_pairs).expect("manifest pairs are JSON");
        Self {
            night,
            manifest_sha256: sha256_bytes(&encoded),
            files: captured,
        }
    }
}

/// Computes CAS rollback restorations: files edited after consolidation become conflicts instead
/// of being silently overwritten.
pub fn plan_rollback(
    snapshot: &ConsolidationSnapshot,
    current: &[RollbackEntry],
) -> RollbackOutcome {
    let by_path: BTreeMap<&str, &RollbackEntry> = current
        .iter()
        .map(|entry| (entry.path.as_str(), entry))
        .collect();
    let mut restore = Vec::new();
    let mut conflicts = Vec::new();
    for file in &snapshot.files {
        match by_path.get(file.path.as_str()) {
            None => conflicts.push(RollbackConflict {
                path: file.path.clone(),
                expected_sha256: file.sha256,
                actual_sha256: None,
                reason: "file missing or untracked during rollback".into(),
            }),
            Some(entry) if entry.current_revision != entry.applied_after_sha256 => {
                conflicts.push(RollbackConflict {
                    path: file.path.clone(),
                    expected_sha256: entry.applied_after_sha256,
                    actual_sha256: Some(entry.current_revision),
                    reason: "file was modified after consolidation".into(),
                });
            }
            Some(_) => restore.push(file.clone()),
        }
    }
    RollbackOutcome { restore, conflicts }
}

/// One ordered file write produced by [`compile_consolidation_plan`].
///
/// Non-empty `content` writes or updates `path`; an empty string deletes a duplicate file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlannedMemoryWrite {
    pub path: String,
    pub expected_revision: String,
    pub content: String,
}

/// One distilled or reworded memory entry candidate gated by [`can_promote`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DistilledMemoryCandidate {
    pub partition: MemoryPartition,
    pub path: String,
    pub expected_revision: String,
    pub content: String,
    pub anchor: Option<MemoryOriginAnchor>,
    pub turn: Turn,
    pub confirmation: Option<PromotionConfirmation>,
}

/// Proposed move of verbatim lines from `MEMORY.md` into a detail note under `notes/`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VerbatimResidentCompaction {
    pub expected_resident_revision: String,
    pub before_resident: String,
    pub after_resident: String,
    pub target_path: String,
    pub expected_target_revision: String,
    pub before_target: String,
    pub after_target: String,
}

/// Dry-run preview paired with the ordered writes that passed all safety gates.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompiledConsolidation {
    pub plan: ConsolidationPlan,
    pub writes: Vec<PlannedMemoryWrite>,
    pub pending_confirmations: Vec<DistilledMemoryCandidate>,
}

/// Builds a dry-run [`ConsolidationPlan`] scoped strictly to `partition`.
///
/// Only UTF-8 byte-identical entries within the same `(tenant, bot_id, scope)` and without
/// anchor/validity conflicts become `MergeExact` ops. Entries differing in bytes (case, whitespace,
/// fullwidth/halfwidth) that share a normalized comparison key emit read-only `NearDuplicate`
/// review candidates instead of auto-merging. Verified owner anchors are preserved.
pub fn build_consolidation_plan(
    night: Night,
    partition: &MemoryPartition,
    entries: &[MemoryEntryRef],
    resident: Option<(&str, &str)>,
) -> ConsolidationPlan {
    build_consolidation_parts(night, partition, entries, resident).0
}

fn build_consolidation_parts(
    night: Night,
    partition: &MemoryPartition,
    entries: &[MemoryEntryRef],
    resident: Option<(&str, &str)>,
) -> (
    ConsolidationPlan,
    BTreeSet<String>,
    Vec<PlannedMemoryWrite>,
    Vec<PlannedMemoryWrite>,
) {
    let mut ops = Vec::new();
    let mut blocked_candidates = Vec::new();
    let mut claimed_paths = BTreeSet::new();
    let mut retain_writes = Vec::new();
    let mut delete_writes = Vec::new();
    let mut groups: BTreeMap<String, Vec<&MemoryEntryRef>> = BTreeMap::new();
    let mut near_groups: BTreeMap<String, Vec<&MemoryEntryRef>> = BTreeMap::new();

    for entry in entries {
        if entry.partition != *partition {
            blocked_candidates.push(ReviewCandidate {
                kind: ReviewCandidateKind::PossibleConflict,
                entry_revisions: vec![entry.revision.clone()],
                reason: "entry belongs to a different (tenant, bot_id, scope) partition".into(),
            });
            continue;
        }
        if entry.text.trim().is_empty() {
            continue;
        }
        let key = exact_dedup_key(&entry.text);
        groups.entry(key).or_default().push(entry);
        let norm_key = normalized_comparison_key(&entry.text);
        if !norm_key.is_empty() {
            near_groups.entry(norm_key).or_default().push(entry);
        }
    }

    for group in groups.into_values() {
        if group.len() < 2 {
            continue;
        }
        // Prefer a representative backed by a verified owner utterance so anchors stay intact.
        let rep_idx = group
            .iter()
            .position(|entry| {
                entry
                    .anchor
                    .as_ref()
                    .is_some_and(|anchor| anchor.origin == VerifiedOrigin::RealOwnerMessage)
            })
            .unwrap_or(0);
        let rep = group[rep_idx];
        let mut conflicted = false;
        let mut mergeable = Vec::new();
        for (idx, candidate) in group.iter().enumerate() {
            if idx == rep_idx {
                continue;
            }
            match can_auto_merge(rep, candidate) {
                DedupDecision::AutoMergeExact => mergeable.push(*candidate),
                DedupDecision::FlagConflict
                | DedupDecision::KeepSeparateDifferentPartition
                | DedupDecision::KeepSeparateDifferentText => {
                    conflicted = true;
                }
            }
        }
        if conflicted {
            blocked_candidates.push(ReviewCandidate {
                kind: ReviewCandidateKind::PossibleConflict,
                entry_revisions: group.iter().map(|entry| entry.revision.clone()).collect(),
                reason: "exact text matches but anchors or validity intervals conflict".into(),
            });
            continue;
        }
        let mut group_paths = BTreeSet::new();
        let mut collides = rep.path.trim().is_empty()
            || !group_paths.insert(rep.path.as_str())
            || claimed_paths.contains(rep.path.as_str());
        for dup in &mergeable {
            if dup.path.trim().is_empty()
                || !group_paths.insert(dup.path.as_str())
                || claimed_paths.contains(dup.path.as_str())
            {
                collides = true;
            }
        }
        if collides {
            blocked_candidates.push(ReviewCandidate {
                kind: ReviewCandidateKind::PossibleConflict,
                entry_revisions: group.iter().map(|entry| entry.revision.clone()).collect(),
                reason: "exact-merge group contains duplicate or empty target paths".into(),
            });
            continue;
        }
        let anchors: Vec<MemoryOriginAnchor> = group
            .iter()
            .filter_map(|entry| entry.anchor.clone())
            .collect();
        let after_sha256 = sha256_bytes(rep.text.as_bytes());
        claimed_paths.insert(rep.path.clone());
        retain_writes.push(PlannedMemoryWrite {
            path: rep.path.clone(),
            expected_revision: rep.revision.clone(),
            content: rep.text.clone(),
        });
        for dup in mergeable {
            ops.push(ConsolidationOp {
                path: dup.path.clone(),
                expected_revision: dup.revision.clone(),
                action: ConsolidationAction::MergeExact,
                before_sha256: sha256_bytes(dup.text.as_bytes()),
                after_sha256,
                diff_summary: format!("merge exact duplicate in {} into {}", dup.path, rep.path),
                anchors: anchors.clone(),
            });
            claimed_paths.insert(dup.path.clone());
            delete_writes.push(PlannedMemoryWrite {
                path: dup.path.clone(),
                expected_revision: dup.revision.clone(),
                content: String::new(),
            });
        }
    }

    for group in near_groups.into_values() {
        let first_text = group[0].text.as_str();
        if group.iter().any(|entry| entry.text != first_text) {
            blocked_candidates.push(ReviewCandidate {
                kind: ReviewCandidateKind::NearDuplicate,
                entry_revisions: group.iter().map(|entry| entry.revision.clone()).collect(),
                reason: "entries match after normalization but are not UTF-8 byte-identical".into(),
            });
        }
    }

    if let Some((revision, content)) = resident
        && content.len() > MOST_RESIDENT_BYTES
    {
        let before_sha256 = sha256_bytes(content.as_bytes());
        ops.push(ConsolidationOp {
            path: "MEMORY.md".into(),
            expected_revision: revision.to_owned(),
            action: ConsolidationAction::CompactResident,
            before_sha256,
            after_sha256: before_sha256,
            diff_summary: format!(
                "MEMORY.md is {} UTF-8 bytes (exceeds {MOST_RESIDENT_BYTES}); compact details into notes/",
                content.len()
            ),
            anchors: Vec::new(),
        });
    }

    (
        ConsolidationPlan {
            night,
            scope: partition.scope.clone(),
            ops,
            blocked_candidates,
        },
        claimed_paths,
        retain_writes,
        delete_writes,
    )
}

/// Compiles a dry-run [`ConsolidationPlan`] together with ordered, gate-checked file writes.
///
/// Write ordering always emits retained/updated content before duplicate deletions:
/// 1. `MergeExact` representative retains (only within `partition`, byte-exact, non-conflicting);
/// 2. [`DistilledMemoryCandidate`] entries approved by [`can_promote`] (`Confirmed`);
/// 3. [`VerbatimResidentCompaction`] writes (`target_path` first, then `MEMORY.md`) when every
///    non-blank output line already exists verbatim in the pre-compaction files and
///    `after_resident` stays within [`MOST_RESIDENT_BYTES`];
/// 4. `MergeExact` duplicate removals (`content: ""`).
///
/// Unconfirmed, cross-partition, unverified, rewritten, oversized, or path-colliding items never
/// enter `writes`.
pub fn compile_consolidation_plan(
    night: Night,
    partition: &MemoryPartition,
    owner: &PersonId,
    entries: &[MemoryEntryRef],
    distilled: &[DistilledMemoryCandidate],
    compaction: Option<&VerbatimResidentCompaction>,
) -> CompiledConsolidation {
    let resident = compaction.map(|c| {
        (
            c.expected_resident_revision.as_str(),
            c.before_resident.as_str(),
        )
    });
    let (mut plan, mut claimed_paths, mut retain_writes, delete_writes) =
        build_consolidation_parts(night, partition, entries, resident);
    let mut pending_confirmations = Vec::new();

    for candidate in distilled {
        if candidate.partition != *partition {
            plan.blocked_candidates.push(ReviewCandidate {
                kind: ReviewCandidateKind::PossibleConflict,
                entry_revisions: vec![candidate.expected_revision.clone()],
                reason:
                    "distilled candidate belongs to a different (tenant, bot_id, scope) partition"
                        .into(),
            });
            continue;
        }
        if !is_safe_memory_path(&candidate.path)
            || !is_write_path_in_scope(partition, &candidate.path)
        {
            plan.blocked_candidates.push(ReviewCandidate {
                kind: ReviewCandidateKind::PossibleConflict,
                entry_revisions: vec![candidate.expected_revision.clone()],
                reason: format!(
                    "distilled candidate path {} is invalid for scope {}",
                    candidate.path,
                    partition.scope.label()
                ),
            });
            continue;
        }
        match can_promote(
            &candidate.partition,
            &candidate.content,
            candidate.anchor.as_ref(),
            &candidate.turn,
            owner,
            candidate.confirmation.as_ref(),
        ) {
            PromotionDecision::Confirmed => {
                if claimed_paths.contains(&candidate.path) {
                    plan.blocked_candidates.push(ReviewCandidate {
                        kind: ReviewCandidateKind::PossibleConflict,
                        entry_revisions: vec![candidate.expected_revision.clone()],
                        reason: format!(
                            "confirmed candidate conflicts with an earlier write to {}",
                            candidate.path
                        ),
                    });
                    continue;
                }
                claimed_paths.insert(candidate.path.clone());
                retain_writes.push(PlannedMemoryWrite {
                    path: candidate.path.clone(),
                    expected_revision: candidate.expected_revision.clone(),
                    content: candidate.content.clone(),
                });
            }
            PromotionDecision::NeedsConfirmation => {
                plan.blocked_candidates.push(ReviewCandidate {
                    kind: ReviewCandidateKind::PossibleConflict,
                    entry_revisions: vec![candidate.expected_revision.clone()],
                    reason: format!(
                        "verified candidate for {} awaits explicit owner confirmation",
                        candidate.path
                    ),
                });
                pending_confirmations.push(candidate.clone());
            }
            PromotionDecision::UnverifiedCandidate(reason) => {
                plan.blocked_candidates.push(ReviewCandidate {
                    kind: ReviewCandidateKind::PossibleConflict,
                    entry_revisions: vec![candidate.expected_revision.clone()],
                    reason,
                });
            }
        }
    }

    if let Some(compaction) = compaction {
        match validate_compaction(partition, compaction, &claimed_paths) {
            Ok(()) => {
                claimed_paths.insert(compaction.target_path.clone());
                claimed_paths.insert("MEMORY.md".into());
                retain_writes.push(PlannedMemoryWrite {
                    path: compaction.target_path.clone(),
                    expected_revision: compaction.expected_target_revision.clone(),
                    content: compaction.after_target.clone(),
                });
                retain_writes.push(PlannedMemoryWrite {
                    path: "MEMORY.md".into(),
                    expected_revision: compaction.expected_resident_revision.clone(),
                    content: compaction.after_resident.clone(),
                });
            }
            Err(reason) => {
                plan.blocked_candidates.push(ReviewCandidate {
                    kind: ReviewCandidateKind::PossibleConflict,
                    entry_revisions: vec![
                        compaction.expected_resident_revision.clone(),
                        compaction.expected_target_revision.clone(),
                    ],
                    reason,
                });
            }
        }
    }

    let mut writes = retain_writes;
    writes.extend(delete_writes);
    CompiledConsolidation {
        plan,
        writes,
        pending_confirmations,
    }
}

fn validate_compaction(
    partition: &MemoryPartition,
    compaction: &VerbatimResidentCompaction,
    claimed_paths: &BTreeSet<String>,
) -> Result<(), String> {
    if matches!(partition.scope, MemoryScope::ThreadLocal { .. }) {
        return Err("thread-local partition cannot compact durable memory".into());
    }
    if compaction.target_path == "MEMORY.md"
        || !compaction.target_path.starts_with("notes/")
        || !is_safe_memory_path(&compaction.target_path)
        || !is_note_target_in_scope(partition, &compaction.target_path)
    {
        return Err(format!(
            "compaction target path {} is invalid for scope {}",
            compaction.target_path,
            partition.scope.label()
        ));
    }
    if claimed_paths.contains(&compaction.target_path) || claimed_paths.contains("MEMORY.md") {
        return Err("compaction conflicts with an earlier write in the same plan".into());
    }
    if compaction.after_resident.len() > MOST_RESIDENT_BYTES {
        return Err(format!(
            "compacted MEMORY.md is {} UTF-8 bytes (exceeds {MOST_RESIDENT_BYTES})",
            compaction.after_resident.len()
        ));
    }
    if compaction.after_resident.trim().is_empty() || compaction.after_target.trim().is_empty() {
        return Err("compaction output must not be empty".into());
    }
    let allowed: BTreeSet<&str> = compaction
        .before_resident
        .split('\n')
        .chain(compaction.before_target.split('\n'))
        .filter(|line| !line.trim().is_empty())
        .collect();
    for (label, text) in [
        ("MEMORY.md", compaction.after_resident.as_str()),
        (
            compaction.target_path.as_str(),
            compaction.after_target.as_str(),
        ),
    ] {
        if let Some(line) = text
            .split('\n')
            .filter(|line| !line.trim().is_empty())
            .find(|line| !allowed.contains(line))
        {
            return Err(format!(
                "compaction introduces non-verbatim line in {label}: {line:?}"
            ));
        }
    }
    Ok(())
}

fn is_safe_memory_path(path: &str) -> bool {
    let is_plain = |name: &str| {
        let is_bad = |ch: char| ch.is_control() || matches!(ch, '\\' | ':');
        !name.is_empty() && !name.starts_with('.') && !name.contains(is_bad)
    };
    let mut parts = path.split('/');
    let first = parts.next();
    path == "MEMORY.md"
        || (path.len() <= 1024 && first == Some("notes") && path != "notes" && parts.all(is_plain))
}

fn is_write_path_in_scope(partition: &MemoryPartition, path: &str) -> bool {
    match &partition.scope {
        MemoryScope::Global => {
            !path.starts_with("notes/projects/") && !path.starts_with("notes/threads/")
        }
        MemoryScope::Project { repo_key } => {
            path.starts_with(&format!("notes/projects/{repo_key}/"))
        }
        MemoryScope::ThreadLocal { .. } => false,
    }
}

fn is_note_target_in_scope(partition: &MemoryPartition, path: &str) -> bool {
    path != "MEMORY.md" && is_write_path_in_scope(partition, path)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::ThreadId;
    use crate::rules::{Command, Decision, Row, Title, decide};
    use std::collections::BTreeSet;

    const HOUR: u64 = 60 * 60 * 1000;
    const DAY: u64 = 24 * HOUR;
    /// 2026-01-01 00:00:00 UTC.
    const JAN_1: u64 = 1_767_225_600_000;
    const FIRST: u64 = JAN_1 + 3 * HOUR;

    fn bot_with(id: &str, standing: Standing) -> Bot {
        let create = Command::CreateBot {
            bot: BotId::new(id).unwrap(),
            main: ThreadId::new("main").unwrap(),
            title: Title::new("Main").unwrap(),
        };
        let Decision::Commit { rows, .. } = decide(create, JAN_1).unwrap() else {
            panic!()
        };
        let bot = rows
            .into_iter()
            .find_map(|row| {
                if let Row::Bot(bot) = row {
                    Some(bot)
                } else {
                    None
                }
            })
            .unwrap();
        if standing == Standing::Active {
            return bot;
        }
        let set = Command::SetStanding {
            bot: &bot,
            standing,
        };
        let Decision::Commit { rows, .. } = decide(set, JAN_1).unwrap() else {
            panic!()
        };
        rows.into_iter()
            .find_map(|row| {
                if let Row::Bot(bot) = row {
                    Some(bot)
                } else {
                    None
                }
            })
            .unwrap()
    }

    fn turn(id: &str) -> TurnId {
        TurnId::new(id).unwrap()
    }

    #[test]
    fn every_turn_end_sets_the_actual_outcome_and_only_success_moves_the_cursor() {
        use crate::rules::{Ending, Failure, Quota, TurnEnd};
        // A stored row from before nights had a report.
        let night: Occurrence = serde_json::from_value(serde_json::json!({
            "bot": "bot", "turn": "dream", "planned": FIRST, "key": "night", "at": FIRST,
            "skipped": null,
            "offered": {
                "template": "default", "fallback": true, "deferred": 2,
                "after": "previous", "through": "covered"
            }
        }))
        .unwrap();
        assert_eq!(night.closed(None), None);
        let failed = |failure| Ending::Failed { failure };
        for (ending, expected) in [
            (Ending::Succeeded { note: None }, DreamOutcome::Succeeded),
            (Ending::Cancelled, DreamOutcome::Cancelled),
            (Ending::Superseded, DreamOutcome::Superseded),
            (failed(Failure::Declined), DreamOutcome::Declined),
            (failed(Failure::Expired), DreamOutcome::Expired),
            (
                failed(Failure::Quota(Quota::default())),
                DreamOutcome::Failed,
            ),
            (failed(Failure::NoResult), DreamOutcome::Failed),
            (
                failed(Failure::Run {
                    class: "unknown".into(),
                    reason: None,
                }),
                DreamOutcome::Failed,
            ),
        ] {
            let end = TurnEnd {
                turn: night.turn.clone(),
                at: FIRST + 1,
                ending,
                claimed: false,
                refused: vec![],
                memory_changed: vec![],
            };
            let record = night.closed(Some(&end)).unwrap();
            assert_eq!((record.outcome, record.report), (expected, None));
            let mark = if expected == DreamOutcome::Succeeded {
                "covered"
            } else {
                "previous"
            };
            assert_eq!(night.cursor(Some(&end)), Some(turn(mark)));
        }
    }

    fn utc(hour: i8, minute: i8) -> Nightly {
        Nightly::new(hour, minute, "UTC").unwrap()
    }

    fn check_invariants(dream: &Dream, probes: &[u64]) {
        // Serde round-trip preserves exact state.
        let encoded = serde_json::to_string(dream).unwrap();
        let decoded: Dream = serde_json::from_str(&encoded).unwrap();
        assert_eq!(&decoded, dream);

        if dream.is_enabled() {
            assert!(dream.schedule().is_some());
        } else {
            assert_eq!(dream.next(), None);
            for &now in probes {
                assert_eq!(dream.come(now), None, "disabled dream woke at {now}");
            }
        }

        if let Some(last) = dream.last()
            && let Some(next) = dream.next()
        {
            assert!(next > last.planned, "next must be strictly after last");
            let schedule = dream.schedule().unwrap();
            let next_night = schedule.night(next).unwrap();
            assert!(!is_same_night(schedule, last, &next_night));
        }

        for &now in probes {
            match dream.come(now) {
                None => {
                    if let Some(next) = dream.next() {
                        assert!(now < next);
                    }
                }
                Some(Come::Skip) => {
                    assert!(dream.is_enabled());
                    assert!(dream.next().unwrap() <= now);
                }
                Some(Come::Start(start)) => {
                    assert!(dream.is_enabled());
                    assert!(start.planned <= now);
                    assert!(now - start.planned <= MISSED_MS);
                    assert_eq!(start.is_late, now - start.planned > LATE_MS);
                    if let Some(last) = dream.last() {
                        assert!(start.planned > last.planned);
                        assert!(!is_same_night(
                            dream.schedule().unwrap(),
                            last,
                            &start.night
                        ));
                    }
                }
            }
        }
    }

    #[test]
    fn night_validation_covers_calendar_boundaries() {
        for valid in [
            "1970-01-01",
            "2000-02-29",
            "2024-02-29",
            "2026-01-01",
            "2026-12-31",
            "2026-04-30",
        ] {
            assert_eq!(Night::new(valid).unwrap().as_str(), valid);
        }
        for invalid in [
            "",
            "2026-1-01",
            "2026-01-1",
            "2026/01/01",
            "2026-00-01",
            "2026-13-01",
            "2026-01-00",
            "2026-01-32",
            "2026-04-31",
            "2025-02-29",
            "1900-02-29",
            "abcd-01-01",
            "2026-01-01 ",
            "an unknown",
        ] {
            assert_eq!(Night::new(invalid), Err(NightError), "{invalid:?}");
        }
    }

    #[test]
    fn nightly_validation_delegates_to_schedule() {
        let default = Nightly::in_zone("UTC").unwrap();
        assert_eq!(
            (default.hour(), default.minute(), default.tz()),
            (3, 0, "UTC")
        );
        assert_eq!(default.night(FIRST).unwrap().as_str(), "2026-01-01");
        assert_eq!(default.night(u64::MAX), None);

        assert!(Nightly::new(-1, 0, "UTC").is_err());
        assert!(Nightly::new(24, 0, "UTC").is_err());
        assert!(Nightly::new(3, -1, "UTC").is_err());
        assert!(Nightly::new(3, 60, "UTC").is_err());
        assert!(Nightly::in_zone("Mars/Olympus").is_err());
        assert!(Nightly::in_zone("Factory").is_err());
    }

    #[test]
    fn exhaustive_enable_disable_come_matrix() {
        let active = bot_with("bot", Standing::Active);
        let suspended = bot_with("bot", Standing::Suspended);
        let archived = bot_with("bot", Standing::Archived);
        let wrong_bot = bot_with("other", Standing::Active);

        let schedules = [
            utc(3, 0),
            utc(4, 30),
            Nightly::new(22, 0, "America/Los_Angeles").unwrap(),
            Nightly::new(2, 0, "Asia/Shanghai").unwrap(),
        ];
        let probes = [
            JAN_1,
            FIRST - 1,
            FIRST,
            FIRST + LATE_MS,
            FIRST + LATE_MS + 1,
            FIRST + 2 * HOUR,
            FIRST + DAY - 1,
            FIRST + DAY,
            FIRST + 5 * DAY + 4 * HOUR,
        ];

        // Default off: never wakes, never triggers, disable is idempotent.
        let off = Dream::off(active.id().clone());
        assert!(!off.is_enabled());
        assert_eq!(off.schedule(), None);
        assert_eq!(off.next(), None);
        assert_eq!(off.last(), None);
        assert_eq!(off.disable(), off);
        check_invariants(&off, &probes);

        // Wrong bot or archived bot always refused across all states.
        let enabled_base = off.enable(&active, utc(3, 0), JAN_1).unwrap();
        let disabled_after_enable = enabled_base.disable();
        let after_turn = {
            let Some(Come::Start(start)) = enabled_base.come(FIRST) else {
                panic!()
            };
            enabled_base.passed(
                Some((
                    start,
                    Became::Turn {
                        turn: turn("t1"),
                        is_late: false,
                    },
                )),
                FIRST,
            )
        };
        let after_nothing = {
            let Some(Come::Start(start)) = enabled_base.come(FIRST) else {
                panic!()
            };
            enabled_base.refused(start, Refusal::BotSuspended, FIRST)
        };
        let disabled_after_turn = after_turn.disable();

        let states = [
            off,
            enabled_base,
            disabled_after_enable,
            after_turn,
            after_nothing,
            disabled_after_turn,
        ];

        for state in &states {
            check_invariants(state, &probes);
            for schedule in &schedules {
                assert_eq!(
                    state.enable(&wrong_bot, schedule.clone(), JAN_1),
                    Err(Refusal::WrongRow)
                );
                assert_eq!(
                    state.enable(&archived, schedule.clone(), JAN_1),
                    Err(Refusal::BotArchived)
                );
                for bot in [&active, &suspended] {
                    for &now in &probes {
                        let enabled = state.enable(bot, schedule.clone(), now).unwrap();
                        assert!(enabled.is_enabled());
                        check_invariants(&enabled, &probes);
                        // Re-enabling with the exact same schedule is idempotent.
                        assert_eq!(enabled.enable(bot, schedule.clone(), now).unwrap(), enabled);
                        // Disabling stops immediately and preserves `last`.
                        let disabled = enabled.disable();
                        assert!(!disabled.is_enabled());
                        assert_eq!(disabled.next(), None);
                        assert_eq!(disabled.last(), enabled.last());
                        assert_eq!(disabled.disable(), disabled);
                        check_invariants(&disabled, &probes);
                    }
                }
            }
        }
    }

    #[test]
    fn exhaustive_multi_night_walk_triggers_at_most_once_per_night() {
        let bot = bot_with("bot", Standing::Active);
        let sched_3 = utc(3, 0);
        let sched_4 = utc(4, 0);
        let mut dream = Dream::off(bot.id().clone())
            .enable(&bot, sched_3.clone(), JAN_1)
            .unwrap();
        let mut started_nights = BTreeSet::new();

        // Walk 5 nights with repeated ticks, restarts, clock skew, disable/re-enable, and schedule
        // edits on the same night.
        for day in 0..5u64 {
            let scheduled = FIRST + day * DAY;
            // Before due: never triggers.
            assert_eq!(dream.come(scheduled - 1), None);

            // At due time: triggers once.
            let Some(Come::Start(start)) = dream.come(scheduled) else {
                panic!("expected start on day {day}")
            };
            assert!(!start.is_late);
            assert!(
                started_nights.insert(start.night.clone()),
                "duplicate start for night {}",
                start.night
            );
            assert_eq!(
                dream.request_key(&sched_3, &start.night),
                format!("dream/\"bot\"/UTC/{}", start.night)
            );
            let turn_id = turn(&format!("d{day}"));
            dream = dream.passed(
                Some((
                    start,
                    Became::Turn {
                        turn: turn_id,
                        is_late: false,
                    },
                )),
                scheduled,
            );

            // Same millisecond, 1 minute later, 5 hours later, and clock skew backwards: never
            // triggers again for this night.
            for probe in [
                scheduled - 1_000,
                scheduled,
                scheduled + 60_000,
                scheduled + 5 * HOUR,
                scheduled + DAY - 1,
            ] {
                assert_eq!(dream.come(probe), None);
            }

            // Disable + re-enable with a later time on the SAME night: must NOT trigger again on
            // the same night!
            let later_same_night = scheduled + 30 * 60 * 1000;
            let toggled = dream
                .disable()
                .enable(&bot, sched_4.clone(), later_same_night)
                .unwrap();
            assert_eq!(toggled.come(scheduled + HOUR), None);
            assert_eq!(
                toggled.next(),
                Some(scheduled + DAY + HOUR),
                "re-enable with later time must skip already-dreamed night"
            );
        }
        assert_eq!(started_nights.len(), 5);
    }

    #[test]
    fn timezone_change_on_same_night_does_not_double_trigger() {
        let bot = bot_with("bot", Standing::Active);
        let dream = Dream::off(bot.id().clone())
            .enable(&bot, utc(3, 0), JAN_1)
            .unwrap();
        let Some(Come::Start(start)) = dream.come(FIRST) else {
            panic!()
        };
        let after = dream.passed(
            Some((
                start,
                Became::Turn {
                    turn: turn("t1"),
                    is_late: false,
                },
            )),
            FIRST,
        );
        // 2026-01-01 03:05 UTC is 2025-12-31 19:05 America/Los_Angeles.
        // Changing to 20:00 America/Los_Angeles (55 min later) is still 2025-12-31 in LA, the same
        // local night as `last.planned` (19:00 LA), so it must skip to 2026-01-01 20:00 LA.
        let la = Nightly::new(20, 0, "America/Los_Angeles").unwrap();
        let changed = after.enable(&bot, la.clone(), FIRST + 5 * 60_000).unwrap();
        assert_eq!(
            la.night(changed.next().unwrap()).unwrap().as_str(),
            "2026-01-01"
        );
        assert_eq!(changed.come(FIRST + HOUR), None);
    }

    #[test]
    fn missed_nights_catch_up_only_the_latest_and_refusals_advance() {
        let bot = bot_with("bot", Standing::Active);
        let dream = Dream::off(bot.id().clone())
            .enable(&bot, utc(3, 0), JAN_1)
            .unwrap();

        // Offline for 10 days: triggers once for day 10 only, marked late.
        let back = FIRST + 10 * DAY + 2 * HOUR;
        let Some(Come::Start(start)) = dream.come(back) else {
            panic!()
        };
        assert_eq!(start.night.as_str(), "2026-01-11");
        assert_eq!(start.planned, FIRST + 10 * DAY);
        assert!(start.is_late);

        // A late catch-up 23h59m after a missed night is outside the 12h catch-up window and
        // skips so dreaming cannot fire twice 60s apart on the same night.
        let near_next = FIRST + DAY - 60_000;
        assert_eq!(dream.come(near_next), Some(Come::Skip));
        let after_skip = dream.passed(None, near_next);
        assert_eq!(after_skip.next(), Some(FIRST + DAY));

        // Bot IDs containing `/` cannot collide with timezone segments in `request_key`.
        let slash_bot = bot_with("bot/Etc", Standing::Active);
        let plain_bot = bot_with("bot", Standing::Active);
        let d_plain = Dream::off(plain_bot.id().clone());
        let d_slash = Dream::off(slash_bot.id().clone());
        let night = Night::new("2026-01-01").unwrap();
        assert_ne!(
            d_plain.request_key(&Nightly::new(3, 0, "Etc/GMT").unwrap(), &night),
            d_slash.request_key(&Nightly::new(3, 0, "GMT").unwrap(), &night),
        );

        // Suspended refusal records Nothing and advances to next night while staying enabled.
        let suspended = dream.refused(start.clone(), Refusal::BotSuspended, back);
        assert!(suspended.is_enabled());
        assert_eq!(suspended.next(), Some(FIRST + 11 * DAY));
        assert!(matches!(
            suspended.last().unwrap().became,
            Became::Nothing { .. }
        ));

        // Archived refusal records Nothing and permanently disables dreaming.
        let archived = dream.refused(start, Refusal::BotArchived, back);
        assert!(!archived.is_enabled());
        assert_eq!(archived.next(), None);
        assert!(matches!(
            archived.last().unwrap().became,
            Became::Nothing { .. }
        ));
    }

    #[test]
    fn dst_spring_forward_and_fall_back_trigger_once_per_night() {
        let bot = bot_with("bot", Standing::Active);

        // Spring forward in America/New_York: 2026-03-08 02:30 is skipped -> 03:30 EDT.
        let ny_230 = Nightly::new(2, 30, "America/New_York").unwrap();
        // 2026-03-08 05:00:00 UTC (00:00 EST).
        let mar_8_midnight_est = 1_772_946_000_000;
        let dream = Dream::off(bot.id().clone())
            .enable(&bot, ny_230, mar_8_midnight_est)
            .unwrap();
        let planned = dream.next().unwrap();
        let Some(Come::Start(start)) = dream.come(planned) else {
            panic!()
        };
        assert_eq!(start.night.as_str(), "2026-03-08");
        let after = dream.passed(
            Some((
                start,
                Became::Turn {
                    turn: turn("spring"),
                    is_late: false,
                },
            )),
            planned,
        );
        assert_eq!(
            after
                .schedule()
                .unwrap()
                .night(after.next().unwrap())
                .unwrap()
                .as_str(),
            "2026-03-09"
        );

        // Fall back in America/New_York: 2026-11-01 01:30 occurs twice; must trigger only once.
        let ny_130 = Nightly::new(1, 30, "America/New_York").unwrap();
        // 2026-11-01 04:00:00 UTC (00:00 EDT).
        let nov_1_midnight_edt = 1_793_505_600_000;
        let dream = Dream::off(bot.id().clone())
            .enable(&bot, ny_130, nov_1_midnight_edt)
            .unwrap();
        let first_130 = dream.next().unwrap();
        let Some(Come::Start(start)) = dream.come(first_130) else {
            panic!()
        };
        assert_eq!(start.night.as_str(), "2026-11-01");
        let after = dream.passed(
            Some((
                start,
                Became::Turn {
                    turn: turn("fall"),
                    is_late: false,
                },
            )),
            first_130,
        );
        // Second 01:30 (1 hour later, EST) must NOT trigger.
        assert_eq!(after.come(first_130 + HOUR), None);
        assert_eq!(
            after
                .schedule()
                .unwrap()
                .night(after.next().unwrap())
                .unwrap()
                .as_str(),
            "2026-11-02"
        );

        // 25-hour Fall Back day: missed > 12h before next 03:00 skips instead of double-dreaming.
        let ny_300 = Nightly::new(3, 0, "America/New_York").unwrap();
        // 2026-10-31 04:00:00 UTC (00:00 EDT).
        let oct_31_midnight_edt = 1_793_419_200_000;
        let dream = Dream::off(bot.id().clone())
            .enable(&bot, ny_300, oct_31_midnight_edt)
            .unwrap();
        let oct_31_3am = dream.next().unwrap();
        // 24.5 hours later is 2026-11-01 02:30 EST (30m before 2026-11-01 03:00 EST).
        let probe = oct_31_3am + 24 * HOUR + 30 * 60 * 1000;
        assert_eq!(dream.come(probe), Some(Come::Skip));
        let skipped = dream.passed(None, probe);
        assert_eq!(skipped.next(), Some(oct_31_3am + 25 * HOUR));
    }
}
