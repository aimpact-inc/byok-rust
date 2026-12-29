//! Durable memory provenance anchors, strict partition isolation, and exact-only deduplication.
//!
//! `byok-bot-collaboration` owns the pure verification and partitioning rules; `byok-device`
//! remains the single editable authority for `MEMORY.md` and `notes/*`.
//!
//! Never trust `turn.authority == Authority::Owner` alone when promoting durable preferences:
//! `routine.rs` triggers `Source::Event` turns carrying `routine.authority` (which can be
//! `Authority::Owner`). Only a verified [`MemoryOriginAnchor`] backed by `Source::Owner` and a
//! verbatim substring of `message.text` (never `message.quoted`) qualifies as
//! [`VerifiedOrigin::RealOwnerMessage`].
//!
//! An anchor proves where a quote stands and not what the owner meant: "allow automatic release"
//! stands in "do not allow automatic release" too. So [`can_promote`] also wants the owner's
//! [`PromotionConfirmation`] of the very text that is to be remembered.

use super::{Source, Turn};
use crate::{BotId, PersonId, ThreadId, TurnId};
use byok_kernel::TenantId;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

/// Resident `MEMORY.md` cap matching `byok-device/src/memory.rs` (8 KiB UTF-8 bytes).
pub const MOST_RESIDENT_BYTES: usize = 8 * 1024;

/// Provenance anchor binding a candidate memory fact to an exact message utterance.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryOriginAnchor {
    pub tenant: TenantId,
    pub bot_id: BotId,
    pub thread_id: ThreadId,
    pub turn_id: TurnId,
    pub message_id: String,
    pub sender: String,
    /// Verified source classification; promotion accepts only `RealOwnerMessage`.
    pub origin: VerifiedOrigin,
    /// Verbatim quote inside `messages[i].text` at `[quote_start..quote_end]`.
    pub verbatim_quote: String,
    pub quote_start: usize,
    pub quote_end: usize,
    /// SHA-256 of the raw `messages[i].text` UTF-8 bytes for offline audit verification.
    pub message_sha256: [u8; 32],
    /// Absolute UTC millisecond timestamp (`message.received_at`) anchoring relative dates.
    pub recorded_at: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifiedOrigin {
    /// From `Source::Owner { sender, messages }` with quote inside `message.text`.
    RealOwnerMessage,
    /// From `Event`/`Routine`/`Dream`/`Bot`/`Forward`/`Reports`/`Answer`/`Action` or `message.quoted`.
    NonOwnerOrQuoted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AnchorError {
    #[error("anchor identity does not match tenant, bot, thread, or turn")]
    IdentityMismatch,
    #[error("turn source is not Source::Owner with matching sender")]
    NotOwnerSource,
    #[error("referenced message id does not exist on the turn")]
    MessageNotFound,
    #[error("quote byte range is empty, out of bounds, or not on UTF-8 char boundaries")]
    InvalidQuoteRange,
    #[error("quote text does not match the verbatim slice of message.text")]
    QuoteMismatch,
    #[error("message.text SHA-256 does not match anchor digest")]
    MessageDigestMismatch,
    #[error("recorded_at does not match message.received_at")]
    TimestampMismatch,
    #[error("anchor origin is not RealOwnerMessage")]
    NotRealOwnerOrigin,
}

/// The owner's yes to one memory entry, given after seeing it with the whole message that it was
/// taken from. It covers only this text, this partition and this message: the same words in another
/// message are another question.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromotionConfirmation {
    /// Whom the Host has authenticated.
    pub by: PersonId,
    pub partition: MemoryPartition,
    /// SHA-256 of the UTF-8 bytes of the entry as it was shown.
    pub text_sha256: [u8; 32],
    /// Where the quote stands in the message that was shown with it.
    pub anchor: MemoryOriginAnchor,
}

/// Whether an entry may be written into durable memory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", content = "reason", rename_all = "snake_case")]
pub enum PromotionDecision {
    Confirmed,
    /// The origin is verified. The owner has not said yes to this text yet.
    NeedsConfirmation,
    UnverifiedCandidate(String),
}

/// Hard partition key `(tenant, bot_id, scope)` for memory deduplication, consolidation, and search.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MemoryScope {
    /// Cross-project preferences strictly within one `(tenant, bot_id)`.
    Global,
    /// Repository-scoped memory (`project:<repo_key>`).
    Project { repo_key: String },
    /// Ephemeral thread-local context; never promoted to `Global` without owner confirmation.
    ThreadLocal { thread_id: ThreadId },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("project repo_key must be non-empty and free of path separators, '..' or whitespace")]
pub struct ScopeError;

impl MemoryScope {
    /// Constructs a validated `Project` scope after verifying `repo_key` is a safe single token.
    pub fn project(repo_key: impl Into<String>) -> Result<Self, ScopeError> {
        let repo_key = repo_key.into();
        if repo_key.is_empty()
            || repo_key == "."
            || repo_key == ".."
            || repo_key.contains(['/', '\\', '\0'])
            || repo_key.chars().any(char::is_whitespace)
            || repo_key.contains("..")
        {
            return Err(ScopeError);
        }
        Ok(Self::Project { repo_key })
    }

    pub fn label(&self) -> String {
        match self {
            Self::Global => "global".into(),
            Self::Project { repo_key } => format!("project:{repo_key}"),
            Self::ThreadLocal { thread_id } => format!("thread:{thread_id}"),
        }
    }

    /// Relative `notes/` prefix compatible with `byok-device/src/memory.rs` (`None` for thread-local).
    pub fn notes_prefix(&self) -> Option<String> {
        match self {
            Self::Global => Some("notes/global/".into()),
            Self::Project { repo_key } => Some(format!("notes/projects/{repo_key}/")),
            Self::ThreadLocal { .. } => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryPartition {
    pub tenant: TenantId,
    pub bot_id: BotId,
    pub scope: MemoryScope,
}

impl MemoryPartition {
    /// Default read visibility: `(tenant, bot_id, Global)` union the active `Project { repo_key }`.
    /// Never leaks other projects or `ThreadLocal` entries.
    pub fn visible_in(
        &self,
        tenant: &TenantId,
        bot_id: &BotId,
        active_project: Option<&str>,
    ) -> bool {
        if self.tenant != *tenant || self.bot_id != *bot_id {
            return false;
        }
        match &self.scope {
            MemoryScope::Global => true,
            MemoryScope::Project { repo_key } => active_project == Some(repo_key.as_str()),
            MemoryScope::ThreadLocal { .. } => false,
        }
    }
}

/// Metadata for one candidate memory entry during exact-only deduplication or consolidation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryEntryRef {
    pub partition: MemoryPartition,
    pub path: String,
    pub revision: String,
    pub text: String,
    pub anchor: Option<MemoryOriginAnchor>,
    pub valid_from: Option<u64>,
    pub valid_until: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewCandidateKind {
    NearDuplicate,
    PossibleConflict,
    PotentiallyStale,
}

/// Read-only item surfaced for owner review instead of automatic deletion or merging.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewCandidate {
    pub kind: ReviewCandidateKind,
    pub entry_revisions: Vec<String>,
    pub reason: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DedupDecision {
    AutoMergeExact,
    KeepSeparateDifferentPartition,
    KeepSeparateDifferentText,
    FlagConflict,
}

/// Builds a verified [`MemoryOriginAnchor`] from a verbatim slice of `Source::Owner`'s `message.text`.
///
/// Rejects `Source::Event` (even with `Authority::Owner`), `Source::Dream`, `Source::Bot`,
/// `Source::Forward`, `Source::Reports`, `Source::Answer`, `Source::Action`, and quotes not found
/// inside `message.text`.
pub fn build_owner_anchor(
    tenant: TenantId,
    bot_id: BotId,
    turn: &Turn,
    message_id: &str,
    quote_start: usize,
    quote_end: usize,
) -> Result<MemoryOriginAnchor, AnchorError> {
    let Source::Owner { sender, messages } = &turn.source else {
        return Err(AnchorError::NotOwnerSource);
    };
    let msg = messages
        .iter()
        .find(|m| m.id == message_id)
        .ok_or(AnchorError::MessageNotFound)?;
    let verbatim_quote = slice_quote(&msg.text, quote_start, quote_end)?;
    Ok(MemoryOriginAnchor {
        tenant,
        bot_id,
        thread_id: turn.thread.clone(),
        turn_id: turn.id.clone(),
        message_id: msg.id.clone(),
        sender: sender.clone(),
        origin: VerifiedOrigin::RealOwnerMessage,
        verbatim_quote: verbatim_quote.to_owned(),
        quote_start,
        quote_end,
        message_sha256: sha256_bytes(msg.text.as_bytes()),
        recorded_at: msg.received_at,
    })
}

/// Verifies every provenance invariant on `anchor` against `turn`.
///
/// `turn.authority` is intentionally ignored so routine/event turns carrying `Authority::Owner`
/// can never impersonate a direct owner utterance.
pub fn verify_owner_anchor(
    anchor: &MemoryOriginAnchor,
    expected_tenant: &TenantId,
    expected_bot: &BotId,
    turn: &Turn,
) -> Result<(), AnchorError> {
    if anchor.tenant != *expected_tenant
        || anchor.bot_id != *expected_bot
        || anchor.thread_id != turn.thread
        || anchor.turn_id != turn.id
    {
        return Err(AnchorError::IdentityMismatch);
    }
    let Source::Owner { sender, messages } = &turn.source else {
        return Err(AnchorError::NotOwnerSource);
    };
    if anchor.sender != *sender {
        return Err(AnchorError::NotOwnerSource);
    }
    let msg = messages
        .iter()
        .find(|m| m.id == anchor.message_id)
        .ok_or(AnchorError::MessageNotFound)?;
    let actual_quote = slice_quote(&msg.text, anchor.quote_start, anchor.quote_end)?;
    if actual_quote != anchor.verbatim_quote {
        return Err(AnchorError::QuoteMismatch);
    }
    if sha256_bytes(msg.text.as_bytes()) != anchor.message_sha256 {
        return Err(AnchorError::MessageDigestMismatch);
    }
    if anchor.recorded_at != msg.received_at {
        return Err(AnchorError::TimestampMismatch);
    }
    if anchor.origin != VerifiedOrigin::RealOwnerMessage {
        return Err(AnchorError::NotRealOwnerOrigin);
    }
    Ok(())
}

/// Classifies the verified origin of a candidate derived from `turn` and optional `anchor`.
pub fn origin_of(
    anchor: Option<&MemoryOriginAnchor>,
    expected_tenant: &TenantId,
    expected_bot: &BotId,
    turn: &Turn,
) -> VerifiedOrigin {
    match anchor {
        Some(anchor)
            if verify_owner_anchor(anchor, expected_tenant, expected_bot, turn).is_ok() =>
        {
            VerifiedOrigin::RealOwnerMessage
        }
        Some(_) | None => VerifiedOrigin::NonOwnerOrQuoted,
    }
}

/// Checks whether `text`, distilled from a message in `turn`, may be written into the durable memory
/// of `partition`. Nothing is promoted without the owner's confirmation, not even a verbatim quote.
pub fn can_promote(
    partition: &MemoryPartition,
    text: &str,
    anchor: Option<&MemoryOriginAnchor>,
    turn: &Turn,
    owner: &PersonId,
    confirmation: Option<&PromotionConfirmation>,
) -> PromotionDecision {
    let unverified = |reason: &str| PromotionDecision::UnverifiedCandidate(reason.into());
    match partition.scope {
        MemoryScope::Global | MemoryScope::Project { .. } => {}
        MemoryScope::ThreadLocal { .. } => return unverified("thread-local memory is not durable"),
    }
    if text.trim().is_empty() {
        return unverified("the entry is empty");
    }
    let Some(anchor) = anchor else {
        return unverified("missing MemoryOriginAnchor");
    };
    if let Err(error) = verify_owner_anchor(anchor, &partition.tenant, &partition.bot_id, turn) {
        return unverified(&error.to_string());
    }
    let is_confirmed = confirmation.is_some_and(|given| {
        given.by == *owner
            && given.partition == *partition
            && given.text_sha256 == sha256_bytes(text.as_bytes())
            && given.anchor == *anchor
    });
    if is_confirmed {
        PromotionDecision::Confirmed
    } else {
        PromotionDecision::NeedsConfirmation
    }
}

/// UTF-8 byte-exact key for automatic deduplication (`ADR-0025 §3.5`).
///
/// Preserves case, ASCII/Unicode whitespace, fullwidth/halfwidth forms, punctuation, and
/// negations. Only byte-identical entries may auto-merge.
pub fn exact_dedup_key(text: &str) -> String {
    text.to_owned()
}

/// Normalized comparison key strictly for surfacing read-only `NearDuplicate` review candidates.
///
/// Performs Unicode NFKC, collapses consecutive ASCII whitespace to a single ASCII space, trims
/// leading/trailing ASCII whitespace, and applies ASCII lowercase folding. Never used for
/// automatic merging or deletion.
pub(super) fn normalized_comparison_key(text: &str) -> String {
    use unicode_normalization::UnicodeNormalization as _;
    let mut out = String::with_capacity(text.len());
    let mut pending_space = false;
    for ch in text.nfkc() {
        if ch.is_ascii_whitespace() {
            if !out.is_empty() {
                pending_space = true;
            }
        } else {
            if pending_space {
                out.push(' ');
                pending_space = false;
            }
            out.push(ch.to_ascii_lowercase());
        }
    }
    out
}

/// Decides whether two entries may be auto-merged. Only identical `(tenant, bot_id, scope)`,
/// identical [`exact_dedup_key`], and non-conflicting anchors/validity allow `AutoMergeExact`.
pub fn can_auto_merge(a: &MemoryEntryRef, b: &MemoryEntryRef) -> DedupDecision {
    if a.partition != b.partition {
        return DedupDecision::KeepSeparateDifferentPartition;
    }
    if exact_dedup_key(&a.text) != exact_dedup_key(&b.text) {
        return DedupDecision::KeepSeparateDifferentText;
    }
    if anchors_or_validity_conflict(a, b) {
        return DedupDecision::FlagConflict;
    }
    DedupDecision::AutoMergeExact
}

fn anchors_or_validity_conflict(a: &MemoryEntryRef, b: &MemoryEntryRef) -> bool {
    let origin_conflict = match (&a.anchor, &b.anchor) {
        (Some(left), Some(right)) => left.origin != right.origin,
        (None, Some(_)) | (Some(_), None) | (None, None) => false,
    };
    let disjoint_validity = a
        .valid_until
        .is_some_and(|until| b.valid_from.is_some_and(|from| until <= from))
        || b.valid_until
            .is_some_and(|until| a.valid_from.is_some_and(|from| until <= from));
    origin_conflict || disjoint_validity
}

fn slice_quote(text: &str, start: usize, end: usize) -> Result<&str, AnchorError> {
    if start >= end
        || end > text.len()
        || !text.is_char_boundary(start)
        || !text.is_char_boundary(end)
    {
        return Err(AnchorError::InvalidQuoteRange);
    }
    let slice = &text[start..end];
    if slice.trim().is_empty() {
        return Err(AnchorError::InvalidQuoteRange);
    }
    Ok(slice)
}

pub(super) fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}
