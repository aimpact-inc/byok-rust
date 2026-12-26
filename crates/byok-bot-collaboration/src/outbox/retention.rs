//! The owner sequence is both the catch-up index and the archive index. A sync cursor
//! is not an acknowledgment by every device. Compact the row in place so a stale
//! cursor can still observe the terminal state and a reopen keeps its identity.

use super::{OWNER_SEQ, PAGE};
use crate::PersonId;
use crate::rules::{OutboxHead, OutboxItem};
use crate::store::rows::{Record, change};
use crate::table;
use byok_kernel::retention::Keep;
use byok_store::StoreError;
use byok_store::runs::{RowChange, RunStore, WakingRow};
use serde::{Deserialize, Serialize};

const OWNERS_PER_ROUND: u32 = 4;

/// Progress belongs to the same revision as sequence allocation. A head without a
/// maintenance cursor starts at the beginning on the owner's next mutation.
#[derive(Serialize, Deserialize)]
pub(super) struct Head {
    #[serde(flatten)]
    pub counter: OutboxHead,
    #[serde(default)]
    through: u64,
    next_scan: Option<u64>,
}

impl Head {
    pub fn new(owner: PersonId) -> Self {
        Self {
            counter: OutboxHead::new(owner),
            through: 0,
            next_scan: None,
        }
    }

    pub fn allocate(&mut self, now: u64) -> u64 {
        let at = Keep::DEFAULT.after(now);
        self.next_scan = Some(self.next_scan.map_or(at, |due| due.min(at)));
        self.counter.allocate()
    }
}

impl Record for Head {
    const AREA: &'static str = "bot.outbox_head";

    fn key(&self) -> String {
        self.counter.owner.to_string()
    }

    fn wake(&self) -> Option<u64> {
        self.next_scan
    }
}

pub(super) async fn advance(
    store: &dyn RunStore,
    keep: Keep,
    now: u64,
    failed: &mut Vec<(WakingRow, StoreError)>,
) -> Result<(), StoreError> {
    let due = store
        .waking_rows(Head::AREA, now, None, OWNERS_PER_ROUND)
        .await?;
    for row in due {
        if let Err(error) = compact_page(store, &row, keep, now).await {
            failed.push((row, error));
        }
    }
    Ok(())
}

async fn compact_page(
    store: &dyn RunStore,
    due: &WakingRow,
    keep: Keep,
    now: u64,
) -> Result<(), StoreError> {
    let tenant = &due.tenant;
    let Some((mut head, revision)) = table::load::<Head>(store, tenant, &due.key).await? else {
        return Ok(());
    };
    if head.next_scan != Some(due.at) {
        return Ok(());
    }
    let after = (head.through.saturating_add(1), String::new());
    let entries = store
        .places(
            tenant,
            OutboxItem::AREA,
            OWNER_SEQ,
            &due.key,
            Some(&after),
            PAGE,
        )
        .await?;
    let full = entries.len() == PAGE as usize;
    let mut rows = Vec::new();
    head.next_scan = None;
    for (seq, key) in entries {
        let Some((item, rev)) = table::load::<OutboxItem>(store, tenant, &key).await? else {
            return Err(StoreError::Conflict);
        };
        if item.change_seq != seq || item.owner != head.counter.owner {
            // The subject moved during the scan. No progress has been committed.
            return Ok(());
        }
        if let Some(at) = item.archive_at(keep) {
            if at > now {
                head.next_scan = Some(at);
                break;
            }
            rows.push(archive(&item, rev)?);
        }
        // A nonterminal item will acquire a new sequence when it ends.
        head.through = seq;
    }
    if full && head.next_scan.is_none() && head.through < head.counter.highest_seq() {
        head.next_scan = Some(now);
    }
    rows.push(change(&head, Some(revision))?);
    // Every logical change, including reopen, updates the same head. On a lost
    // race the persisted wake and cursor remain authoritative for the next pass.
    table::write(store, tenant, Vec::new(), rows).await?;
    Ok(())
}

fn archive(item: &OutboxItem, revision: u64) -> Result<RowChange, StoreError> {
    // Serde's positional struct representation omits field names. Keep the order
    // of OutboxItem fixed: the same derived Deserialize reads live and archived rows.
    let body = serde_json::to_string(&(
        &item.subject,
        &item.owner,
        &item.bot,
        &item.thread,
        item.audience,
        item.attention,
        item.state,
        item.created_seq,
        item.change_seq,
        item.created_at,
        item.updated_at,
    ))
    .map_err(table::backend)?;
    Ok(RowChange {
        area: OutboxItem::AREA.into(),
        key: item.key(),
        expected: Some(revision),
        body,
        places: item.places(),
        wake: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outbox::{Outbox, OutboxBatch, advance_store, next_archive};
    use crate::rules::outbox::{OpenItem, OutboxEvent, OutboxState, Subject};
    use crate::rules::{Attention, Audience};
    use crate::{ThreadId, TurnId};
    use byok_kernel::TenantId;
    use byok_store::SqliteStore;
    use byok_store::runs::write_rows;
    use std::sync::Arc;
    use tempfile::TempDir;
    fn reminder(owner: &PersonId, n: u32) -> OpenItem {
        OpenItem {
            subject: Subject::Answer {
                turn: TurnId::new(format!("answer-{n}")).unwrap(),
            },
            owner: owner.clone(),
            bot: crate::BotId::new("bot").unwrap(),
            thread: ThreadId::new("thread").unwrap(),
            audience: Audience::DirectOwner,
            attention: Attention::L1,
        }
    }

    async fn seed_terminal(store: &dyn RunStore, tenant: &TenantId, owner: &PersonId, count: u32) {
        let mut batch = OutboxBatch::new(store, tenant, 100);
        for n in 0..count {
            let spec = reminder(owner, n);
            let subject = spec.subject.clone();
            assert!(batch.open(spec).await.unwrap());
            let event = if n % 2 == 0 {
                OutboxEvent::Resolve
            } else {
                OutboxEvent::Supersede
            };
            assert!(batch.apply(&subject, event).await.unwrap());
        }
        write_rows(store, tenant, Vec::new(), batch.finish().unwrap())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn archive_resumes_after_exit_without_gaps_or_new_notifications() {
        const CHILD: &str = "BYOK_TEST_OUTBOX_ARCHIVE";
        let tenant = TenantId::new("archive").unwrap();
        let owner = PersonId::new("owner").unwrap();
        let due = Keep::DEFAULT.after(100);
        let first = reminder(&owner, 0).subject;
        let last = reminder(&owner, PAGE).subject;
        if let Some(path) = std::env::var_os(CHILD) {
            let store = Arc::new(SqliteStore::open(std::path::Path::new(&path)).unwrap());
            seed_terminal(&*store, &tenant, &owner, PAGE + 1).await;
            let outbox = Outbox::new(store.clone());
            let original = table::load::<OutboxItem>(&*store, &tenant, &first.key())
                .await
                .unwrap()
                .unwrap();
            let size = store
                .load_row(&tenant, OutboxItem::AREA, &first.key())
                .await
                .unwrap()
                .unwrap()
                .value
                .len();
            assert!(outbox.advance(due - 1).await.unwrap().is_empty());
            assert_eq!(next_archive(&*store).await.unwrap(), Some(due));
            assert!(outbox.advance(due).await.unwrap().is_empty());
            let saved = store
                .load_row(&tenant, OutboxItem::AREA, &first.key())
                .await
                .unwrap()
                .unwrap();
            assert!(saved.value.len() < size);
            assert_eq!(saved.revision, original.1 + 1);
            assert_eq!(
                serde_json::from_str::<OutboxItem>(&saved.value).unwrap(),
                original.0
            );
            assert_eq!(
                table::load::<OutboxItem>(&*store, &tenant, &last.key())
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                1
            );
            // No destructor can persist progress for the returning reader.
            std::process::exit(0);
        }
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("archive.sqlite");
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "outbox::retention::tests::archive_resumes_after_exit_without_gaps_or_new_notifications",
            ])
            .env(CHILD, &path)
            .status()
            .unwrap();
        assert!(status.success());
        let store = Arc::new(SqliteStore::open(&path).unwrap());
        let outbox = Outbox::new(store.clone());
        assert_eq!(next_archive(&*store).await.unwrap(), Some(due));
        let top = u64::from(PAGE + 1) * 2;
        assert_eq!(outbox.initial_cursor(&tenant, &owner).await.unwrap(), top);
        let mut cursor = 1;
        for n in 0..=PAGE {
            let page = outbox.sync(&tenant, &owner, cursor, 1).await.unwrap();
            assert_eq!(page.items.len(), 1);
            assert_eq!(page.items[0].subject, reminder(&owner, n).subject);
            assert_eq!(
                page.items[0].state,
                if n % 2 == 0 {
                    OutboxState::Resolved
                } else {
                    OutboxState::Superseded
                }
            );
            assert_eq!(page.next_cursor, u64::from(n + 1) * 2);
            cursor = page.next_cursor;
        }
        assert!(outbox.advance(due).await.unwrap().is_empty());
        assert_eq!(next_archive(&*store).await.unwrap(), None);
        for subject in [&first, &last] {
            assert_eq!(
                table::load::<OutboxItem>(&*store, &tenant, &subject.key())
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                2
            );
        }
        assert!(
            outbox
                .sync(&tenant, &owner, top, 10)
                .await
                .unwrap()
                .items
                .is_empty()
        );
        assert!(outbox.open(&tenant, &owner, 10).await.unwrap().is_empty());
        assert!(
            !outbox
                .resolve(&tenant, &owner, &first, due + 1)
                .await
                .unwrap()
        );
        let mut batch = OutboxBatch::new(&*store, &tenant, due + 2);
        assert!(batch.open(reminder(&owner, 0)).await.unwrap());
        write_rows(&*store, &tenant, Vec::new(), batch.finish().unwrap())
            .await
            .unwrap();
        let page = outbox.sync(&tenant, &owner, top, 10).await.unwrap();
        assert_eq!(page.next_cursor, top + 1);
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].created_seq, 1);
        assert_eq!(page.items[0].created_at, 100);
        assert_eq!(page.items[0].state, OutboxState::Open);
    }

    #[tokio::test]
    async fn archive_honors_keep_and_fences_a_stale_reopen() {
        let dir = TempDir::new().unwrap();
        let store = SqliteStore::open(&dir.path().join("archive.sqlite")).unwrap();
        let tenant = TenantId::new("archive").unwrap();
        let owner = PersonId::new("owner").unwrap();
        seed_terminal(&store, &tenant, &owner, 1).await;
        let due = Keep::DEFAULT.after(100);
        let keep = Keep::from_ms(Keep::DEFAULT.after(500)).unwrap();
        assert!(advance_store(&store, keep, due).await.unwrap().is_empty());
        assert_eq!(next_archive(&store).await.unwrap(), Some(due + 500));
        let mut stale = OutboxBatch::new(&store, &tenant, due + 500);
        stale.open(reminder(&owner, 0)).await.unwrap();
        assert!(
            advance_store(&store, keep, due + 500)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            !table::write(&store, &tenant, vec![], stale.finish().unwrap())
                .await
                .unwrap()
        );
        let (item, version) =
            table::load::<OutboxItem>(&store, &tenant, &reminder(&owner, 0).subject.key())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(item.state, OutboxState::Resolved);
        assert_eq!(version, 2);
    }

    #[tokio::test]
    async fn live_subjects_pass_the_cursor_and_are_eligible_only_after_their_own_end() {
        let dir = TempDir::new().unwrap();
        let store = Arc::new(SqliteStore::open(&dir.path().join("active.sqlite")).unwrap());
        let tenant = TenantId::new("activity").unwrap();
        let owner = PersonId::new("owner").unwrap();
        let outbox = Outbox::new(store.clone());
        let due = Keep::DEFAULT.after(50);
        let mut batch = OutboxBatch::new(&*store, &tenant, 50);
        for n in 0..3 {
            batch.open(reminder(&owner, n)).await.unwrap();
        }
        let seen = reminder(&owner, 1).subject;
        let later = reminder(&owner, 2).subject;
        batch.apply(&seen, OutboxEvent::MarkSeen).await.unwrap();
        batch
            .apply(&later, OutboxEvent::Defer { until: due + 2 })
            .await
            .unwrap();
        write_rows(&*store, &tenant, vec![], batch.finish().unwrap())
            .await
            .unwrap();
        let before = outbox.sync(&tenant, &owner, 0, 3).await.unwrap();
        assert!(outbox.advance(due).await.unwrap().is_empty());
        assert_eq!(before, outbox.sync(&tenant, &owner, 0, 3).await.unwrap());
        assert_eq!(next_archive(&*store).await.unwrap(), None);
        for item in &before.items {
            let (_, version) = table::load::<OutboxItem>(&*store, &tenant, &item.key())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(version, 1);
        }
        assert!(
            outbox
                .resolve(&tenant, &owner, &seen, due + 1)
                .await
                .unwrap()
        );
        assert!(outbox.advance(due + 2).await.unwrap().is_empty());
        let after = outbox
            .sync(&tenant, &owner, before.next_cursor, 3)
            .await
            .unwrap();
        assert_eq!(after.items.len(), 2);
        assert_eq!(after.items[0].state, OutboxState::Resolved);
        assert_eq!(after.items[1].state, OutboxState::Open);
        let end = Keep::DEFAULT.after(due + 1);
        assert_eq!(next_archive(&*store).await.unwrap(), Some(end));
        assert!(outbox.advance(end).await.unwrap().is_empty());
        assert_eq!(
            table::load::<OutboxItem>(&*store, &tenant, &seen.key())
                .await
                .unwrap()
                .unwrap()
                .1,
            3
        );
        assert_eq!(outbox.open(&tenant, &owner, 3).await.unwrap().len(), 2);
    }
}
