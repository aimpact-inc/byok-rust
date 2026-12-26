//! Read-only owner review. Provenance proves where a quote came from, not what it means.

use crate::rules::{
    MemoryEntryRef, MemoryPartition, MemoryScope, ReviewCandidate, Turn, VerifiedOrigin, origin_of,
};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

/// One observation of a revision. The host supplies the original turn and its partition
/// independently of the entry. Never supply a reconstructed turn or model-declared support.
#[derive(Clone, Copy, Debug)]
pub struct Evidence<'a> {
    pub entry: &'a MemoryEntryRef,
    pub source_partition: &'a MemoryPartition,
    pub turn: &'a Turn,
    /// Trusted classification of the complete statement in context. False for negations,
    /// retractions, quotations, BBS content and unknown intent. These stay review-only.
    pub affirmative: bool,
}

/// Inclusive minima. Even with all minima zero, a proposal needs verified support.
#[derive(Clone, Copy, Debug)]
pub struct Thresholds {
    pub messages: usize,
    pub turns: usize,
    pub threads: usize,
    pub utc_days: usize,
}

/// Distinct counts, ordered lexicographically with message count first.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Dispersion {
    pub messages: usize,
    pub turns: usize,
    pub threads: usize,
    pub utc_days: usize,
}

/// Always pending. Carries no authority to write or change scope.
#[derive(Debug, PartialEq, Eq)]
pub enum PromotionProposal<'a> {
    AwaitingOwnerConfirmation {
        project: &'a MemoryPartition,
        revision: &'a str,
        target: MemoryScope,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub struct RankedCandidate<'a> {
    pub candidate: &'a ReviewCandidate,
    /// Strongest individual revision. Conflicting alternatives never add their votes together.
    pub dispersion: Dispersion,
    pub proposals: Vec<PromotionProposal<'a>>,
}

/// Rank a single partition's review queue, retaining input order for ties and unsupported
/// candidates. Each revision identifies one immutable statement in this partition.
///
/// Supply `evidence` as a trusted append-only log in observation order. The first verified
/// affirmative observation of each digest per revision fixes its turn, thread and UTC day.
/// Appending copies, even older backfills, cannot change that support. Results are deterministic
/// for a given log. Resorting its history by message timestamp can change which copy wins.
pub fn rank_candidates<'a>(
    partition: &'a MemoryPartition,
    candidates: &'a [ReviewCandidate],
    evidence: &[Evidence<'_>],
    minima: Thresholds,
) -> Vec<RankedCandidate<'a>> {
    let mut observations = BTreeMap::new();
    for item in evidence {
        let entry = item.entry;
        let Some(anchor) = entry.anchor.as_ref() else {
            continue;
        };
        if !item.affirmative
            || item.source_partition != partition
            || entry.partition != *partition
            || matches!(&partition.scope, MemoryScope::ThreadLocal { thread_id } if thread_id != &item.turn.thread)
            || origin_of(
                Some(anchor),
                &partition.tenant,
                &partition.bot_id,
                item.turn,
            ) != VerifiedOrigin::RealOwnerMessage
        {
            continue;
        }
        observations
            .entry(entry.revision.as_str())
            .or_insert_with(BTreeMap::new)
            .entry(anchor.message_sha256)
            .or_insert((anchor.recorded_at, &anchor.turn_id, &anchor.thread_id));
    }
    let scores: BTreeMap<_, _> = observations
        .into_iter()
        .map(|(revision, messages)| {
            let mut turns = BTreeSet::new();
            let mut threads = BTreeSet::new();
            let mut days = BTreeSet::new();
            for (at, turn, thread) in messages.values() {
                turns.insert(turn);
                threads.insert(thread);
                days.insert(at / 86_400_000);
            }
            (
                revision,
                Dispersion {
                    messages: messages.len(),
                    turns: turns.len(),
                    threads: threads.len(),
                    utc_days: days.len(),
                },
            )
        })
        .collect();

    let mut ranked = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let mut dispersion = Dispersion::default();
        let mut proposals = Vec::new();
        for revision in candidate.entry_revisions.iter().collect::<BTreeSet<_>>() {
            let Some(&score) = scores.get(revision.as_str()) else {
                continue;
            };
            dispersion = dispersion.max(score);
            if matches!(partition.scope, MemoryScope::Project { .. })
                && score.messages >= minima.messages
                && score.turns >= minima.turns
                && score.threads >= minima.threads
                && score.utc_days >= minima.utc_days
            {
                proposals.push(PromotionProposal::AwaitingOwnerConfirmation {
                    project: partition,
                    revision,
                    target: MemoryScope::Global,
                });
            }
        }
        ranked.push(RankedCandidate {
            candidate,
            dispersion,
            proposals,
        });
    }
    ranked.sort_by_key(|row| Reverse(row.dispersion));
    ranked
}
