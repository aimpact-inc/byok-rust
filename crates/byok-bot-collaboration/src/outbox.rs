//! Unified Outbox storage, commit-order sequence locking, synchronization, and cancellation.
//!
//! All `L1`/`L2` mutations in a transaction flow through one [`OutboxBatch`] so:
//! - `bot.outbox_head` is written at most once per owner per commit with `expected: Some(revision)`
//!   (ADR-0010 §5 commit-order lock; never a raw DB `SEQUENCE`).
//! - `L0` events never touch `bot.outbox_head` or write `bot.outbox_item`.
//! - Every item state transition allocates a fresh `change_seq` and atomically replaces its
//!   `owner_seq` index entry so `seq > cursor` never misses `Open -> Seen | Deferred | Resolved |
//!   Superseded`.

mod retention;

use self::retention::Head;
use crate::messaging::{self, Content, Waits};
use crate::rules::messaging::{Attention, Audience, BlockKind, OutputKind, attention};
use crate::rules::outbox::{
    OpenItem, OutboxEvent, OutboxItem, OutboxPage, Subject, next_state, open_item, transition,
};
use crate::rules::{
    ActionOutcome, Ask, CardEnding, Choice, Ending, Limits, Live, NotRun, QuestionEnding, Root,
    Row, Status, Thread, Turn, TurnEnd,
};
use crate::store::Intent;
use crate::store::rows::{Find, Record, Work, change, load};
use crate::table;
use crate::views::PAGE_MAX;
use crate::{PersonId, ThreadId, TurnId};
use byok_host::runs::{Added, ApprovalEvent};
use byok_kernel::retention::Keep;
use byok_kernel::{AttemptId, TenantId};
use byok_store::StoreError;
use byok_store::runs::{RowChange, RunStore, WakingRow};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

const MAX_CONFLICTS: usize = 32;
const PAGE: u32 = 64;

/// Index of all Outbox entries of an owner ordered by strictly monotonic `change_seq`.
pub const OWNER_SEQ: &str = "owner_seq";
/// Index of currently `Open` Outbox entries of an owner ordered by `created_at`.
pub const OWNER_OPEN: &str = "owner_open";
/// Index of non-terminal Outbox entries belonging to one thread (for thread close superseding).
pub const THREAD_ACTIVE: &str = "thread_active";
/// Index of non-terminal `ToolApproval` entries belonging to one attempt (for `ApprovalEvent::Closed`).
pub const ATTEMPT_ACTIVE: &str = "attempt_active";

/// Client-facing Unified Outbox synchronization and acknowledgment handle.
#[derive(Clone)]
pub struct Outbox {
    store: Arc<dyn RunStore>,
}

impl fmt::Debug for Outbox {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Outbox").finish_non_exhaustive()
    }
}

impl Outbox {
    pub fn new(store: Arc<dyn RunStore>) -> Self {
        Self { store }
    }

    /// Returns the highest committed `change_seq` for `owner` (`0` when empty).
    /// Clients call this once on first launch to establish their sync cursor without popping
    /// historical terminal entries as notifications.
    pub async fn initial_cursor(
        &self,
        tenant: &TenantId,
        owner: &PersonId,
    ) -> Result<u64, StoreError> {
        let (head, _) = load::<Head>(&*self.store, tenant, owner.as_str()).await?;
        Ok(head.map_or(0, |head| head.counter.highest_seq()))
    }

    /// Reads items whose `change_seq > cursor` in ascending `change_seq` order.
    pub async fn sync(
        &self,
        tenant: &TenantId,
        owner: &PersonId,
        cursor: u64,
        limit: u32,
    ) -> Result<OutboxPage, StoreError> {
        if cursor == u64::MAX {
            return Ok(OutboxPage {
                items: Vec::new(),
                next_cursor: cursor,
            });
        }
        self.stable_page(tenant, owner, || {
            self.sync_page(tenant, owner, cursor, limit)
        })
        .await
    }

    async fn sync_page(
        &self,
        tenant: &TenantId,
        owner: &PersonId,
        cursor: u64,
        limit: u32,
    ) -> Result<OutboxPage, StoreError> {
        let limit = limit.clamp(1, PAGE_MAX);
        // Every Outbox item key is non-empty, so `(cursor + 1, "")` strictly excludes `<= cursor`
        // and includes every item with `change_seq >= cursor + 1`.
        let after = (cursor > 0).then(|| (cursor.saturating_add(1), String::new()));
        let entries = self
            .store
            .places(
                tenant,
                OutboxItem::AREA,
                OWNER_SEQ,
                owner.as_str(),
                after.as_ref(),
                limit,
            )
            .await?;
        self.read_page(tenant, cursor, entries).await
    }

    async fn read_page(
        &self,
        tenant: &TenantId,
        cursor: u64,
        entries: Vec<(u64, String)>,
    ) -> Result<OutboxPage, StoreError> {
        let mut items = Vec::with_capacity(entries.len());
        let mut next_cursor = cursor;
        for (seq, key) in entries {
            if let (Some(item), _) = load::<OutboxItem>(&*self.store, tenant, &key).await? {
                next_cursor = seq;
                items.push(item);
            }
        }
        Ok(OutboxPage { items, next_cursor })
    }

    // Every owner index change increments the head in the same transaction. Matching revisions
    // make the scan and body reads a single snapshot, including on Postgres.
    async fn stable_page(
        &self,
        tenant: &TenantId,
        owner: &PersonId,
        read: impl AsyncFn() -> Result<OutboxPage, StoreError>,
    ) -> Result<OutboxPage, StoreError> {
        let revision = async || {
            let (_, revision) = load::<Head>(&*self.store, tenant, owner.as_str()).await?;
            Ok::<_, StoreError>(revision)
        };
        let mut before = revision().await?;
        for _ in 0..MAX_CONFLICTS {
            let page = read().await?;
            let after = revision().await?;
            if before == after {
                return Ok(page);
            }
            before = after;
        }
        Err(StoreError::Conflict)
    }

    /// Reads currently `Open` entries for `owner` without scanning terminal history.
    pub async fn open(
        &self,
        tenant: &TenantId,
        owner: &PersonId,
        limit: u32,
    ) -> Result<Vec<OutboxItem>, StoreError> {
        let limit = limit.clamp(1, PAGE_MAX);
        let entries = self
            .store
            .places(
                tenant,
                OutboxItem::AREA,
                OWNER_OPEN,
                owner.as_str(),
                None,
                limit,
            )
            .await?;
        let mut items = Vec::with_capacity(entries.len());
        for (_, key) in entries {
            if let (Some(item), _) = load::<OutboxItem>(&*self.store, tenant, &key).await? {
                items.push(item);
            }
        }
        Ok(items)
    }

    /// Marks an `Open` item owned by `owner` as `Seen` (`Open -> Seen`).
    /// Returns `true` when the item changed state.
    pub async fn mark_seen(
        &self,
        tenant: &TenantId,
        owner: &PersonId,
        subject: &Subject,
        now: u64,
    ) -> Result<bool, StoreError> {
        self.apply_owned(tenant, owner, subject, OutboxEvent::MarkSeen, false, now)
            .await
    }

    /// Marks the owner's item as `Resolved` and cancels its deliveries.
    /// Returns `true` when the item changed state.
    pub async fn resolve(
        &self,
        tenant: &TenantId,
        owner: &PersonId,
        subject: &Subject,
        now: u64,
    ) -> Result<bool, StoreError> {
        self.apply_owned(tenant, owner, subject, OutboxEvent::Resolve, true, now)
            .await
    }

    async fn apply_owned(
        &self,
        tenant: &TenantId,
        owner: &PersonId,
        subject: &Subject,
        event: OutboxEvent,
        cancel_deliveries: bool,
        now: u64,
    ) -> Result<bool, StoreError> {
        for _ in 0..MAX_CONFLICTS {
            let key = subject.key();
            let (Some(item), _) = load::<OutboxItem>(&*self.store, tenant, &key).await? else {
                return Ok(false);
            };
            if item.owner != *owner {
                return Ok(false);
            }
            let mut batch = OutboxBatch::new(&*self.store, tenant, now);
            let changed = batch.apply(subject, event).await?;
            if !changed {
                return Ok(false);
            }
            if cancel_deliveries {
                batch.cancel_deliveries(subject).await?;
            }
            let rows = batch.finish()?;
            if table::write(&*self.store, tenant, Vec::new(), rows).await? {
                return Ok(true);
            }
        }
        Err(StoreError::Conflict)
    }

    /// Wakes every `Deferred { until }` Outbox entry whose timer is due, moving it back to `Open`
    /// with a new `change_seq`. Also compacts a bounded batch of terminal history.
    pub async fn advance(&self, now: u64) -> Result<Vec<(WakingRow, StoreError)>, StoreError> {
        advance_store(&*self.store, Keep::DEFAULT, now).await
    }
}

pub(crate) async fn advance_store(
    store: &dyn RunStore,
    keep: Keep,
    now: u64,
) -> Result<Vec<(WakingRow, StoreError)>, StoreError> {
    let mut failed = Vec::new();
    for row in table::due(store, OutboxItem::AREA, now).await? {
        if let Err(error) = wake_one(store, &row.tenant, &row.key, now).await {
            failed.push((row, error));
        }
    }
    retention::advance(store, keep, now, &mut failed).await?;
    Ok(failed)
}

pub(crate) async fn next_archive(store: &dyn RunStore) -> Result<Option<u64>, StoreError> {
    Ok(store
        .waking_rows(Head::AREA, u64::MAX, None, 1)
        .await?
        .first()
        .map(|row| row.at))
}

async fn wake_one(
    store: &dyn RunStore,
    tenant: &TenantId,
    key: &str,
    now: u64,
) -> Result<(), StoreError> {
    let (Some(item), _) = load::<OutboxItem>(store, tenant, key).await? else {
        return Ok(());
    };
    let mut batch = OutboxBatch::new(store, tenant, now);
    if !batch.apply(&item.subject, OutboxEvent::Wake).await? {
        return Ok(());
    }
    let rows = batch.finish()?;
    let _ = table::write(store, tenant, Vec::new(), rows).await?;
    Ok(())
}

/// Accumulates Outbox item writes, a single head row increment per owner, and delivery mutations
/// for one atomic store commit.
pub(crate) struct OutboxBatch<'a> {
    store: &'a dyn RunStore,
    tenant: &'a TenantId,
    now: u64,
    heads: BTreeMap<PersonId, (Head, Option<u64>)>,
    items: BTreeMap<String, (OutboxItem, Option<u64>, bool)>,
    written_deliveries: BTreeSet<String>,
    extra_rows: Vec<RowChange>,
}

impl<'a> OutboxBatch<'a> {
    pub fn new(store: &'a dyn RunStore, tenant: &'a TenantId, now: u64) -> Self {
        Self {
            store,
            tenant,
            now,
            heads: BTreeMap::new(),
            items: BTreeMap::new(),
            written_deliveries: BTreeSet::new(),
            extra_rows: Vec::new(),
        }
    }

    async fn allocate_seq(&mut self, owner: &PersonId) -> Result<u64, StoreError> {
        if !self.heads.contains_key(owner) {
            let (head, revision) = load::<Head>(self.store, self.tenant, owner.as_str()).await?;
            let head = head.unwrap_or_else(|| Head::new(owner.clone()));
            self.heads.insert(owner.clone(), (head, revision));
        }
        let (head, _) = self.heads.get_mut(owner).expect("inserted above");
        Ok(head.allocate(self.now))
    }

    async fn load_item(
        &mut self,
        key: &str,
    ) -> Result<Option<(OutboxItem, Option<u64>)>, StoreError> {
        if let Some((item, revision, _)) = self.items.get(key) {
            return Ok(Some((item.clone(), *revision)));
        }
        let (item, revision) = load::<OutboxItem>(self.store, self.tenant, key).await?;
        if let Some(item) = item {
            self.items
                .insert(key.to_owned(), (item.clone(), revision, false));
            return Ok(Some((item, revision)));
        }
        Ok(None)
    }

    /// Opens an `L1`/`L2` item (or re-opens a terminal one). `L0` returns `Ok(false)` without
    /// touching `bot.outbox_head`. Already non-terminal items return `Ok(false)` idempotently.
    pub async fn open(&mut self, spec: OpenItem) -> Result<bool, StoreError> {
        if spec.attention == Attention::L0 {
            return Ok(false);
        }
        let key = spec.subject.key();
        match self.load_item(&key).await? {
            None => {
                let seq = self.allocate_seq(&spec.owner).await?;
                let Some(item) = open_item(spec, seq, self.now) else {
                    return Ok(false);
                };
                self.items.insert(key, (item, None, true));
                Ok(true)
            }
            Some((existing, revision)) => {
                if next_state(existing.state, OutboxEvent::Open, self.now).is_none() {
                    return Ok(false);
                }
                let seq = self.allocate_seq(&existing.owner).await?;
                let Some(mut next) = transition(&existing, OutboxEvent::Open, seq, self.now) else {
                    return Ok(false);
                };
                next.bot = spec.bot;
                next.thread = spec.thread;
                next.audience = spec.audience;
                next.attention = spec.attention;
                self.items.insert(key, (next, revision, true));
                Ok(true)
            }
        }
    }

    /// Applies an event to an existing item. Missing items and no-op transitions do not touch
    /// `bot.outbox_head`.
    pub async fn apply(
        &mut self,
        subject: &Subject,
        event: OutboxEvent,
    ) -> Result<bool, StoreError> {
        let key = subject.key();
        let Some((existing, revision)) = self.load_item(&key).await? else {
            return Ok(false);
        };
        if next_state(existing.state, event, self.now).is_none() {
            return Ok(false);
        }
        let seq = self.allocate_seq(&existing.owner).await?;
        let Some(next) = transition(&existing, event, seq, self.now) else {
            return Ok(false);
        };
        self.items.insert(key, (next, revision, true));
        Ok(true)
    }

    /// Supersedes every non-terminal item indexed under `THREAD_ACTIVE` for `thread`.
    pub async fn supersede_thread(&mut self, thread: &ThreadId) -> Result<(), StoreError> {
        self.supersede_active(THREAD_ACTIVE, thread.as_str()).await
    }

    async fn keys<T: Record>(&self, index: &str, group: &str) -> Result<Vec<String>, StoreError> {
        let mut last = None;
        let mut keys = Vec::new();
        loop {
            let page = self
                .store
                .places(self.tenant, T::AREA, index, group, last.as_ref(), PAGE)
                .await?;
            let done = page.len() < PAGE as usize;
            last = page.last().cloned();
            keys.extend(page.into_iter().map(|(_, key)| key));
            if done {
                return Ok(keys);
            }
        }
    }

    async fn supersede_active(&mut self, index: &str, group: &str) -> Result<(), StoreError> {
        let keys = self.keys::<OutboxItem>(index, group).await?;
        for key in keys {
            if let Some((item, _)) = self.load_item(&key).await? {
                let subject = item.subject;
                if self.apply(&subject, OutboxEvent::Supersede).await? {
                    self.cancel_deliveries(&subject).await?;
                }
            }
        }
        Ok(())
    }

    /// Cancels all unsent/in-flight `Delivery` rows associated with `subject`.
    pub async fn cancel_deliveries(&mut self, subject: &Subject) -> Result<(), StoreError> {
        let keys = self
            .keys::<messaging::Delivery>(messaging::SUBJECT_INDEX, &subject.key())
            .await?;
        for key in keys {
            if self.written_deliveries.contains(&key) {
                continue;
            }
            let found = load::<messaging::Delivery>(self.store, self.tenant, &key).await?;
            if let (Some(delivery), Some(revision)) = found
                && let Some(next) = delivery.cancel(self.now)
            {
                self.written_deliveries.insert(key);
                self.extra_rows.push(change(&next, Some(revision))?);
            }
        }
        Ok(())
    }

    pub fn push_delivery(&mut self, row: RowChange) {
        if self.written_deliveries.insert(row.key.clone()) {
            self.extra_rows.push(row);
        }
    }

    /// Emits dirty heads (at most one per owner), dirty items, and queued/cancelled deliveries.
    /// Deterministic order (`heads` sorted by `PersonId`, then `items` sorted by `Subject::key`).
    pub fn finish(self) -> Result<Vec<RowChange>, StoreError> {
        let mut rows = Vec::new();
        for (head, revision) in self.heads.into_values() {
            rows.push(change(&head, revision)?);
        }
        for (item, revision, dirty) in self.items.into_values() {
            if dirty {
                rows.push(change(&item, revision)?);
            }
        }
        rows.extend(self.extra_rows);
        Ok(rows)
    }
}

/// Inputs describing what committed before and after a non-turn-end command or `Command::End`.
pub(crate) struct SyncInput<'a> {
    pub store: &'a dyn RunStore,
    pub tenant: &'a TenantId,
    pub intent: Option<&'a Intent>,
    pub before_thread: Option<&'a Thread>,
    pub made: &'a [Row],
    pub now: u64,
}

/// Synchronizes Outbox rows and delivery cancellations for any non-turn-end command commit.
pub(crate) async fn sync_decision(input: SyncInput<'_>) -> Result<Vec<RowChange>, StoreError> {
    let mut batch = OutboxBatch::new(input.store, input.tenant, input.now);
    apply_intent_events(&mut batch, &input).await?;
    sync_threads_and_blocks(&mut batch, &input).await?;
    sync_set_limits(&mut batch, &input).await?;
    batch.finish()
}

/// Inputs for synchronizing Outbox rows at the end of a turn in one `OutboxBatch`.
pub(crate) struct TurnEndSync<'a> {
    pub store: &'a dyn RunStore,
    pub tenant: &'a TenantId,
    pub before_thread: &'a Thread,
    pub turn: &'a Turn,
    pub owner: &'a PersonId,
    pub text: Option<&'a str>,
    pub made: &'a [Row],
    pub now: u64,
}

/// Synchronizes Outbox rows, `Ask::is_pending()` transitions, `Blocked` diffs, and newly emitted
/// turn-end outputs in ONE `OutboxBatch` so `bot.outbox_head` is written at most once.
pub(crate) async fn sync_turn_end(input: TurnEndSync<'_>) -> Result<Vec<RowChange>, StoreError> {
    let TurnEndSync {
        store,
        tenant,
        before_thread,
        turn,
        owner,
        text,
        made,
        now,
    } = input;
    let mut batch = OutboxBatch::new(store, tenant, now);
    let sync = SyncInput {
        store,
        tenant,
        intent: None,
        before_thread: Some(before_thread),
        made,
        now,
    };
    sync_threads_and_blocks(&mut batch, &sync).await?;

    if !turn.is_dream() {
        let after_thread = made.iter().find_map(|row| {
            if let Row::Thread(thread) = row
                && thread.id() == before_thread.id()
            {
                Some(thread)
            } else {
                None
            }
        });
        let after_thread = after_thread.unwrap_or(before_thread);
        let turn_end = made.iter().find_map(|row| {
            if let Row::TurnEnd(end) = row
                && end.turn == turn.id
            {
                Some(end)
            } else {
                None
            }
        });
        if let Some(TurnEnd { ending, .. }) = turn_end {
            match ending {
                Ending::Succeeded { .. } => {
                    let attn = attention(turn.audience, OutputKind::Answer);
                    if attn != Attention::L0 {
                        if after_thread.is_main() && text.is_some_and(|t| !t.trim().is_empty()) {
                            batch
                                .open(OpenItem {
                                    subject: Subject::Answer {
                                        turn: turn.id.clone(),
                                    },
                                    owner: owner.clone(),
                                    bot: after_thread.bot().clone(),
                                    thread: after_thread.id().clone(),
                                    audience: turn.audience,
                                    attention: attn,
                                })
                                .await?;
                        } else if !after_thread.is_main()
                            && matches!(
                                after_thread.status(&Live::default()),
                                Status::ReadyForReview { ref turn } if *turn == turn_end_id(turn_end)
                            )
                        {
                            batch
                                .open(OpenItem {
                                    subject: Subject::Review {
                                        thread: after_thread.id().clone(),
                                        result: turn.id.clone(),
                                    },
                                    owner: owner.clone(),
                                    bot: after_thread.bot().clone(),
                                    thread: after_thread.id().clone(),
                                    audience: turn.audience,
                                    attention: attn,
                                })
                                .await?;
                        }
                    }
                }
                Ending::Failed { .. } => {
                    batch
                        .open(OpenItem {
                            subject: Subject::Failed {
                                turn: turn.id.clone(),
                            },
                            owner: owner.clone(),
                            bot: after_thread.bot().clone(),
                            thread: after_thread.id().clone(),
                            audience: turn.audience,
                            attention: Attention::L2,
                        })
                        .await?;
                }
                Ending::Cancelled | Ending::Superseded => {}
            }
        }
        for row in made {
            match row {
                Row::Question(question) => {
                    batch
                        .open(OpenItem {
                            subject: Subject::Question {
                                question: question.id.clone(),
                            },
                            owner: owner.clone(),
                            bot: after_thread.bot().clone(),
                            thread: after_thread.id().clone(),
                            audience: question.about.audience,
                            attention: Attention::L2,
                        })
                        .await?;
                }
                Row::Card(card) => {
                    // Only pending cards need owner attention; rule-approved cards skip straight
                    // to `Step::Approved`.
                    let is_pending = after_thread.asks().iter().any(|ask| {
                        matches!(ask, Ask::Card { card: id, .. } if *id == card.id && ask.is_pending())
                    });
                    if is_pending {
                        batch
                            .open(OpenItem {
                                subject: Subject::Card {
                                    card: card.id.clone(),
                                },
                                owner: owner.clone(),
                                bot: after_thread.bot().clone(),
                                thread: after_thread.id().clone(),
                                audience: card.about.audience,
                                attention: Attention::L2,
                            })
                            .await?;
                    }
                }
                Row::Bot(_)
                | Row::Thread(_)
                | Row::Turn(_)
                | Row::TurnEnd(_)
                | Row::Reactions(_)
                | Row::Routine(_)
                | Row::OpenRoutines(_)
                | Row::Root(_)
                | Row::Slots(_)
                | Row::QuestionEnd(_)
                | Row::CardEnd(_)
                | Row::Rule(_)
                | Row::Receipt(_)
                | Row::WorkingState(_) => {}
            }
        }
    }
    batch.finish()
}

fn turn_end_id(turn_end: Option<&TurnEnd>) -> TurnId {
    turn_end.expect("checked Some").turn.clone()
}

async fn apply_intent_events(
    batch: &mut OutboxBatch<'_>,
    input: &SyncInput<'_>,
) -> Result<(), StoreError> {
    let Some(intent) = input.intent else {
        return Ok(());
    };
    match intent {
        Intent::ReviewThread {
            thread,
            result,
            choice,
            ..
        } => {
            let subject = Subject::Review {
                thread: thread.clone(),
                result: result.clone(),
            };
            let event = match choice {
                Choice::Close | Choice::Park | Choice::Resume => OutboxEvent::Resolve,
                Choice::Later => OutboxEvent::Defer {
                    until: input.now.saturating_add(crate::rules::LATER_MS),
                },
            };
            batch.apply(&subject, event).await?;
            if *choice == Choice::Close {
                batch.supersede_thread(thread).await?;
            }
        }
        Intent::ViewThread { thread, result, .. } => {
            let subject = Subject::Review {
                thread: thread.clone(),
                result: result.clone(),
            };
            batch.apply(&subject, OutboxEvent::MarkSeen).await?;
        }
        Intent::CloseThread { thread, .. } | Intent::CloseIdleThread { thread, .. } => {
            batch.supersede_thread(thread).await?;
        }
        Intent::CreateBot { .. }
        | Intent::SetStanding { .. }
        | Intent::SetMode { .. }
        | Intent::OpenThread { .. }
        | Intent::Send { .. }
        | Intent::Trigger { .. }
        | Intent::Dream { .. }
        | Intent::Forward { .. }
        | Intent::Report { .. }
        | Intent::Withdraw { .. }
        | Intent::Block { .. }
        | Intent::CancelTurn { .. }
        | Intent::ReopenThread { .. }
        | Intent::ClearContext { .. }
        | Intent::RenameThread { .. }
        | Intent::SetLimits { .. }
        | Intent::DecideCard { .. }
        | Intent::EndAction { .. }
        | Intent::LoseAction { .. }
        | Intent::CancelAction { .. }
        | Intent::ExpireCard { .. }
        | Intent::Answer { .. }
        | Intent::ExpireQuestion { .. }
        | Intent::Allow { .. }
        | Intent::Revoke { .. } => {}
    }
    Ok(())
}

async fn sync_threads_and_blocks(
    batch: &mut OutboxBatch<'_>,
    input: &SyncInput<'_>,
) -> Result<(), StoreError> {
    let cancel_blocks = matches!(
        input.intent,
        Some(
            Intent::Withdraw { .. }
                | Intent::CancelTurn { .. }
                | Intent::CloseThread { .. }
                | Intent::CloseIdleThread { .. }
        )
    );
    for row in input.made {
        let Row::Thread(after) = row else {
            continue;
        };
        let owned_before;
        let before = if let Some(b) = input.before_thread.filter(|b| b.id() == after.id()) {
            b
        } else if let (Some(b), _) =
            load::<Thread>(input.store, input.tenant, after.id().as_str()).await?
        {
            owned_before = b;
            &owned_before
        } else {
            continue;
        };
        sync_asks_diff(batch, before, after, input.made).await?;
        sync_blocks_diff(batch, before, after, cancel_blocks).await?;
    }
    Ok(())
}

async fn sync_asks_diff(
    batch: &mut OutboxBatch<'_>,
    before: &Thread,
    after: &Thread,
    made: &[Row],
) -> Result<(), StoreError> {
    for old_ask in before.asks() {
        if !old_ask.is_pending() {
            continue;
        }
        match old_ask {
            Ask::Card { card, .. } => {
                let matching = after
                    .asks()
                    .iter()
                    .find(|ask| matches!(ask, Ask::Card { card: id, .. } if id == card));
                let event = match matching {
                    Some(ask) if ask.is_pending() => continue,
                    // Action card entered Step::Approved (or Step::Acting): cancel pending
                    // approval reminder immediately without waiting for CardEnd.
                    Some(_) => OutboxEvent::Resolve,
                    None => card_end_event(made, card),
                };
                let subject = Subject::Card { card: card.clone() };
                batch.apply(&subject, event).await?;
                batch.cancel_deliveries(&subject).await?;
            }
            Ask::Question { question, .. } => {
                let still_open = after
                    .asks()
                    .iter()
                    .any(|ask| matches!(ask, Ask::Question { question: id, .. } if id == question));
                if still_open {
                    continue;
                }
                let event = question_end_event(made, question);
                let subject = Subject::Question {
                    question: question.clone(),
                };
                batch.apply(&subject, event).await?;
                batch.cancel_deliveries(&subject).await?;
            }
        }
    }
    Ok(())
}

fn card_end_event(made: &[Row], card: &crate::CardId) -> OutboxEvent {
    let end = made.iter().find_map(|row| {
        if let Row::CardEnd(end) = row
            && end.card == *card
        {
            Some(end)
        } else {
            None
        }
    });
    match end.map(|end| &end.ending) {
        Some(CardEnding::Expired)
        | Some(CardEnding::Approved {
            outcome: ActionOutcome::NotRun {
                why: NotRun::Cancelled,
            },
            ..
        }) => OutboxEvent::Supersede,
        Some(CardEnding::Rejected | CardEnding::Approved { .. }) | None => OutboxEvent::Resolve,
    }
}

fn question_end_event(made: &[Row], question: &crate::QuestionId) -> OutboxEvent {
    let end = made.iter().find_map(|row| {
        if let Row::QuestionEnd(end) = row
            && end.question == *question
        {
            Some(end)
        } else {
            None
        }
    });
    match end.map(|end| &end.ending) {
        Some(QuestionEnding::Closed) => OutboxEvent::Supersede,
        Some(QuestionEnding::Answered { .. }) | None => OutboxEvent::Resolve,
    }
}

async fn sync_blocks_diff(
    batch: &mut OutboxBatch<'_>,
    before: &Thread,
    after: &Thread,
    cancel_blocks: bool,
) -> Result<(), StoreError> {
    let blocks_of = |thread: &Thread| -> BTreeMap<(TurnId, BlockKind), TurnId> {
        let mut map = BTreeMap::new();
        for queued in thread.queue() {
            if let Some(block) = &queued.block {
                map.insert(
                    (queued.root.clone(), BlockKind::of(block)),
                    queued.turn.clone(),
                );
            }
        }
        map
    };
    let old_blocks = blocks_of(before);
    let new_blocks = blocks_of(after);

    for ((root_id, kind), turn_id) in &new_blocks {
        if old_blocks.contains_key(&(root_id.clone(), *kind)) {
            continue;
        }
        let Some(owner) = table::owner(batch.store, batch.tenant, after.bot()).await? else {
            continue;
        };
        let (root_row, _) = load::<Root>(batch.store, batch.tenant, root_id.as_str()).await?;
        let audience = root_row
            .as_ref()
            .map_or(Audience::DirectOwner, Root::audience);
        let subject = Subject::Blocked {
            thread: after.id().clone(),
            root: root_id.clone(),
            kind: *kind,
        };
        let opened = batch
            .open(OpenItem {
                subject: subject.clone(),
                owner,
                bot: after.bot().clone(),
                thread: after.id().clone(),
                audience,
                attention: Attention::L2,
            })
            .await?;
        if opened {
            let content = Content::NeedsYou {
                thread: after.id().clone(),
                title: after.title().as_str().into(),
                why: Waits::Blocked(*kind),
            };
            if let Some(delivery) = messaging::queue_subject_delivery(
                batch.store,
                batch.tenant,
                after.bot(),
                turn_id,
                root_id,
                audience,
                &subject,
                content,
                batch.now,
            )
            .await?
            {
                batch.push_delivery(delivery);
            }
        }
    }

    for (root_id, kind) in old_blocks.into_keys() {
        if new_blocks.contains_key(&(root_id.clone(), kind)) {
            continue;
        }
        let subject = Subject::Blocked {
            thread: after.id().clone(),
            root: root_id,
            kind,
        };
        let event = if cancel_blocks {
            OutboxEvent::Supersede
        } else {
            OutboxEvent::Resolve
        };
        batch.apply(&subject, event).await?;
        batch.cancel_deliveries(&subject).await?;
    }
    Ok(())
}

async fn sync_set_limits(
    batch: &mut OutboxBatch<'_>,
    input: &SyncInput<'_>,
) -> Result<(), StoreError> {
    if !matches!(input.intent, Some(Intent::SetLimits { .. })) {
        return Ok(());
    }
    let Some(after_root) = input.made.iter().find_map(|row| {
        if let Row::Root(root) = row {
            Some(root)
        } else {
            None
        }
    }) else {
        return Ok(());
    };
    if after_root.exhausted(&Limits::DEFAULT, input.now) {
        return Ok(());
    }
    let blocked_by = Find::BlockedBy(after_root.id());
    let (index, group) = blocked_by.index();
    let thread_ids = batch.keys::<Thread>(index, group).await?;
    for key in thread_ids {
        let Ok(thread_id) = ThreadId::new(key) else {
            continue;
        };
        let subject = Subject::Blocked {
            thread: thread_id,
            root: after_root.id().clone(),
            kind: BlockKind::BudgetExhausted,
        };
        if batch.apply(&subject, OutboxEvent::Resolve).await? {
            batch.cancel_deliveries(&subject).await?;
        }
    }
    Ok(())
}

/// Handles `byok_host::runs::Follower::approval` in the same transaction as the approval row.
/// Returns `Ok(Added::default())` for attempts that do not belong to Bot collaboration.
pub(crate) async fn apply_tool_approval_event(
    store: &dyn RunStore,
    tenant: &TenantId,
    attempt: &AttemptId,
    event: ApprovalEvent<'_>,
    now: u64,
) -> Result<Added, StoreError> {
    let Some(attempt_row) = store.load(tenant, attempt).await? else {
        return Ok(Added::default());
    };
    let Some(run_id) = attempt_row.value.run() else {
        return Ok(Added::default());
    };
    let (Some(work), _) = load::<Work>(store, tenant, run_id.as_str()).await? else {
        return Ok(Added::default());
    };
    let (Some(turn), _) = load::<Turn>(store, tenant, work.turn.as_str()).await? else {
        return Ok(Added::default());
    };
    let (Some(thread), _) = load::<Thread>(store, tenant, work.thread.as_str()).await? else {
        return Ok(Added::default());
    };
    let mut batch = OutboxBatch::new(store, tenant, now);
    match event {
        ApprovalEvent::Waiting { approval_id, .. } => {
            let subject = Subject::ToolApproval {
                attempt: attempt.clone(),
                approval_id: approval_id.as_str().to_owned(),
            };
            let opened = batch
                .open(OpenItem {
                    subject: subject.clone(),
                    owner: work.owner,
                    bot: thread.bot().clone(),
                    thread: work.thread.clone(),
                    audience: turn.audience,
                    attention: Attention::L2,
                })
                .await?;
            if opened {
                let content = Content::NeedsYou {
                    thread: work.thread.clone(),
                    title: thread.title().as_str().into(),
                    why: Waits::ToolApproval,
                };
                if let Some(delivery) = messaging::queue_subject_delivery(
                    store,
                    tenant,
                    thread.bot(),
                    &turn.id,
                    &turn.root,
                    turn.audience,
                    &subject,
                    content,
                    now,
                )
                .await?
                {
                    batch.push_delivery(delivery);
                }
            }
        }
        ApprovalEvent::Decided { approval_id } | ApprovalEvent::ResolvedLocal { approval_id } => {
            let subject = Subject::ToolApproval {
                attempt: attempt.clone(),
                approval_id: approval_id.as_str().to_owned(),
            };
            batch.apply(&subject, OutboxEvent::Resolve).await?;
            batch.cancel_deliveries(&subject).await?;
        }
        ApprovalEvent::Closed => {
            batch
                .supersede_active(ATTEMPT_ACTIVE, attempt.as_str())
                .await?;
        }
    }
    Ok(Added {
        checks: Vec::new(),
        rows: batch.finish()?,
        work: Vec::new(),
    })
}

#[cfg(test)]
#[path = "../../byok-store/tests/contract/register.rs"]
mod register;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rules::messaging::Delivery;
    use crate::rules::outbox::OutboxState;
    use crate::rules::{Audience, Authority, Command, Decision, Source, Title, decide};
    use crate::store::rows::change;
    use crate::turns::Profile;
    use byok_kernel::run::{Home, Retry, Submission};
    use byok_kernel::{AgentId, ApprovalId, AttemptId, InstallationId, Lane, RunId};
    use byok_store::SqliteStore;
    use byok_store::runs::{submit, write_rows};
    use tempfile::TempDir;

    #[tokio::test]
    async fn tool_approval_waiting_idempotency_and_resolved_local() {
        let dir = TempDir::new().unwrap();
        let store = Arc::new(SqliteStore::open(&dir.path().join("test.sqlite")).unwrap());
        let tenant = TenantId::new("t").unwrap();
        let owner = crate::PersonId::new("owner").unwrap();
        let bot = crate::BotId::new("bot").unwrap();
        let thread_id = ThreadId::new("main").unwrap();
        let turn_id = TurnId::new("turn-1").unwrap();
        let run_id = RunId::new("run-1").unwrap();
        let attempt_id = AttemptId::new("run-1.1").unwrap();
        let device = InstallationId::new("dev-1").unwrap();
        register::register(&*store, &tenant, &device).await;

        let Decision::Commit { rows: created, .. } = decide(
            Command::CreateBot {
                bot: bot.clone(),
                main: thread_id.clone(),
                title: Title::new("Main").unwrap(),
            },
            1,
        )
        .unwrap() else {
            panic!()
        };
        let thread = created
            .into_iter()
            .find_map(|row| {
                if let Row::Thread(t) = row {
                    Some(t)
                } else {
                    None
                }
            })
            .unwrap();
        let profile = Profile {
            bot: bot.clone(),
            owner: owner.clone(),
            name: "Ada".into(),
            instructions: String::new(),
        };
        let turn = Turn {
            id: turn_id.clone(),
            thread: thread_id.clone(),
            root: turn_id.clone(),
            ordinal: 1,
            authority: Authority::Owner,
            audience: Audience::DirectOwner,
            work_class: crate::rules::WorkClass::Maintenance,
            source: Source::Event {
                request: "go".into(),
            },
        };
        let work = Work {
            run: run_id.clone(),
            thread: thread_id.clone(),
            turn: turn_id.clone(),
            owner: owner.clone(),
        };
        let push = crate::messaging::Allowed {
            id: "push-1".into(),
            platform: "fake".into(),
            target: "direct".into(),
            by: owner.clone(),
            at: 1,
        };
        write_rows(
            &*store,
            &tenant,
            Vec::new(),
            vec![
                change(&profile, None).unwrap(),
                change(&thread, None).unwrap(),
                change(&turn, None).unwrap(),
                change(&work, None).unwrap(),
                RowChange {
                    area: "bot.push".into(),
                    key: bot.to_string(),
                    expected: None,
                    body: serde_json::json!({ "bot": bot, "allowed": push }).to_string(),
                    places: Vec::new(),
                    wake: None,
                },
            ],
        )
        .await
        .unwrap();
        let submission = Submission {
            id: run_id,
            installation: device,
            agent: AgentId::new("bot").unwrap(),
            home: Home::Reader {
                lane: Lane::new("main").unwrap(),
            },
            wait: 60_000,
            retry: Retry {
                delays: Vec::new(),
                failures: false,
            },
        };
        submit(&*store, &tenant, submission, "{}".into(), 1)
            .await
            .unwrap();

        let ap1 = ApprovalId::new("ap-1").unwrap();
        let added = apply_tool_approval_event(
            &*store,
            &tenant,
            &attempt_id,
            ApprovalEvent::Waiting {
                approval_id: &ap1,
                asked_at: 10,
            },
            10,
        )
        .await
        .unwrap();
        assert_eq!(added.rows.len(), 3); // head + item + delivery
        write_rows(&*store, &tenant, added.checks, added.rows)
            .await
            .unwrap();

        // Duplicate Waiting is completely idempotent (no seq bump, no extra delivery).
        let replay = apply_tool_approval_event(
            &*store,
            &tenant,
            &attempt_id,
            ApprovalEvent::Waiting {
                approval_id: &ap1,
                asked_at: 11,
            },
            11,
        )
        .await
        .unwrap();
        assert!(replay.rows.is_empty());

        // ResolvedLocal resolves the item and supersedes its unsent delivery atomically.
        let resolved = apply_tool_approval_event(
            &*store,
            &tenant,
            &attempt_id,
            ApprovalEvent::ResolvedLocal { approval_id: &ap1 },
            12,
        )
        .await
        .unwrap();
        write_rows(&*store, &tenant, resolved.checks, resolved.rows)
            .await
            .unwrap();
        let outbox = Outbox::new(store.clone());
        let page = outbox.sync(&tenant, &owner, 1, 10).await.unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].state, crate::rules::OutboxState::Resolved);
        let deliveries = store
            .places(&tenant, Delivery::AREA, "bot", bot.as_str(), None, 10)
            .await
            .unwrap();
        assert_eq!(deliveries.len(), 1);
        let (delivery, _) = load::<Delivery>(&*store, &tenant, &deliveries[0].1)
            .await
            .unwrap();
        assert!(delivery.unwrap().is_superseded());

        // Waiting ap-2 then Closed supersedes ap-2 via ATTEMPT_ACTIVE.
        let ap2 = ApprovalId::new("ap-2").unwrap();
        let waiting2 = apply_tool_approval_event(
            &*store,
            &tenant,
            &attempt_id,
            ApprovalEvent::Waiting {
                approval_id: &ap2,
                asked_at: 13,
            },
            13,
        )
        .await
        .unwrap();
        write_rows(&*store, &tenant, waiting2.checks, waiting2.rows)
            .await
            .unwrap();
        let closed =
            apply_tool_approval_event(&*store, &tenant, &attempt_id, ApprovalEvent::Closed, 14)
                .await
                .unwrap();
        write_rows(&*store, &tenant, closed.checks, closed.rows)
            .await
            .unwrap();
        let page2 = outbox.sync(&tenant, &owner, 3, 10).await.unwrap();
        assert_eq!(page2.items.len(), 1);
        assert_eq!(page2.items[0].state, crate::rules::OutboxState::Superseded);
        assert!(outbox.open(&tenant, &owner, 10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn closing_a_thread_supersedes_the_items_of_every_page() {
        let dir = TempDir::new().unwrap();
        let store = SqliteStore::open(&dir.path().join("test.sqlite")).unwrap();
        let tenant = TenantId::new("t").unwrap();
        let (main, other) = (
            ThreadId::new("main").unwrap(),
            ThreadId::new("other").unwrap(),
        );
        let answer = |id: String| Subject::Answer {
            turn: TurnId::new(id).unwrap(),
        };
        // They all have the same time, so only the key tells the pages apart.
        let closed: Vec<_> = (0..=2 * PAGE)
            .map(|n| answer(format!("main-{n}")))
            .collect();
        let kept = answer("other".into());
        let mut batch = OutboxBatch::new(&store, &tenant, 1);
        let items = closed.iter().map(|subject| (subject, &main));
        for (subject, thread) in items.chain([(&kept, &other)]) {
            let opened = batch.open(OpenItem {
                subject: subject.clone(),
                owner: PersonId::new("owner").unwrap(),
                bot: crate::BotId::new("bot").unwrap(),
                thread: thread.clone(),
                audience: Audience::DirectOwner,
                attention: Attention::L1,
            });
            assert!(opened.await.unwrap());
        }
        let rows = batch.finish().unwrap();
        write_rows(&store, &tenant, Vec::new(), rows).await.unwrap();

        let mut batch = OutboxBatch::new(&store, &tenant, 2);
        batch.supersede_thread(&main).await.unwrap();
        let rows = batch.finish().unwrap();
        write_rows(&store, &tenant, Vec::new(), rows).await.unwrap();

        let state = async |subject: &Subject| {
            let (item, _) = load::<OutboxItem>(&store, &tenant, &subject.key())
                .await
                .unwrap();
            item.unwrap().state
        };
        for subject in &closed {
            assert_eq!(state(subject).await, OutboxState::Superseded);
        }
        assert_eq!(state(&kept).await, OutboxState::Open);
    }

    #[tokio::test]
    async fn sync_keeps_the_next_item_when_the_first_moves_during_a_page_read() {
        let dir = TempDir::new().unwrap();
        let store = Arc::new(SqliteStore::open(&dir.path().join("test.sqlite")).unwrap());
        let tenant = TenantId::new("t").unwrap();
        let owner = PersonId::new("owner").unwrap();
        let a = Subject::Answer {
            turn: TurnId::new("a").unwrap(),
        };
        let b = Subject::Answer {
            turn: TurnId::new("b").unwrap(),
        };
        let mut batch = OutboxBatch::new(&*store, &tenant, 1);
        for subject in [&a, &b] {
            assert!(
                batch
                    .open(OpenItem {
                        subject: subject.clone(),
                        owner: owner.clone(),
                        bot: crate::BotId::new("bot").unwrap(),
                        thread: ThreadId::new("main").unwrap(),
                        audience: Audience::DirectOwner,
                        attention: Attention::L1,
                    })
                    .await
                    .unwrap()
            );
        }
        write_rows(&*store, &tenant, Vec::new(), batch.finish().unwrap())
            .await
            .unwrap();

        let outbox = Outbox::new(store.clone());
        let first = std::cell::Cell::new(true);
        let page = outbox
            .stable_page(&tenant, &owner, async || {
                if !first.replace(false) {
                    return outbox.sync_page(&tenant, &owner, 0, 1).await;
                }
                let index = store
                    .places(
                        &tenant,
                        OutboxItem::AREA,
                        OWNER_SEQ,
                        owner.as_str(),
                        None,
                        1,
                    )
                    .await?;
                assert_eq!(index[0], (1, a.key()));
                // Another client marks A seen between the scan and the body read.
                assert!(outbox.mark_seen(&tenant, &owner, &a, 2).await?);
                let page = outbox.read_page(&tenant, 0, index).await?;
                assert_eq!(page.items[0].change_seq, 3);
                Ok(page)
            })
            .await
            .unwrap();
        assert_eq!(page.items[0].subject, b);
        assert_eq!(page.next_cursor, 2);
        let delta = outbox
            .sync(&tenant, &owner, page.next_cursor, 1)
            .await
            .unwrap();
        assert_eq!(delta.items[0].subject, a);
        assert_eq!(delta.next_cursor, 3);
    }
}
