//! Carries out what [`Receipt::forget`] decides.

use super::Bots;
use super::rows::{Record as _, change, decode};
use crate::rules::{Receipt, TurnEnd};
use byok_kernel::retention::Keep;
use byok_store::StoreError;
use byok_store::runs::{WakingRow, write_rows};

/// One page of a clean-up.
#[derive(Debug, Default)]
pub struct Cleaned {
    /// Where the next page begins. `None` when nothing else is due.
    pub next: Option<WakingRow>,
    /// Rows that stay as they are, for example because nobody can read them. They come again.
    pub failed: Vec<(WakingRow, StoreError)>,
}

impl Bots {
    /// Forgets the answers of all tenants that nobody needs any more, `limit` at a time. Each row has
    /// a short commit of its own, so that others never wait for a page. After a crash, start again
    /// from the beginning. Once a day is enough.
    pub async fn clean(
        &self,
        keep: Keep,
        now: u64,
        after: Option<&WakingRow>,
        limit: u32,
    ) -> Result<Cleaned, StoreError> {
        let area = Receipt::AREA;
        let due = self.store().waking_rows(area, now, after, limit).await?;
        let is_full = due.len() == limit as usize;
        let next = due.last().filter(|_| is_full).cloned();
        let mut failed = Vec::new();
        for row in due {
            if let Err(error) = self.clean_one(&row, keep, now).await {
                failed.push((row, error));
            }
        }
        Ok(Cleaned { next, failed })
    }

    async fn clean_one(&self, row: &WakingRow, keep: Keep, now: u64) -> Result<(), StoreError> {
        let WakingRow { tenant, key, .. } = row;
        let found = self.store().load_row(tenant, Receipt::AREA, key).await?;
        let Some(found) = found else { return Ok(()) };
        let receipt: Receipt = decode(&found.value)?;
        let end = match receipt.turn() {
            Some(turn) => self.get::<TurnEnd>(tenant, turn.as_str()).await?,
            None => None,
        };
        let Some(next) = receipt.forget(end.as_ref(), keep, now) else {
            return Ok(());
        };
        let next = change(&next, Some(found.revision))?;
        match write_rows(self.store(), tenant, Vec::new(), vec![next]).await {
            // Only another clean-up changes a receipt.
            Ok(()) | Err(StoreError::Conflict) => Ok(()),
            Err(error) => Err(error),
        }
    }
}
