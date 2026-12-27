//! What [`messaging`](crate::messaging), [`dream`](crate::dream) and [`routine`](crate::routine) do
//! with the rows of their own.

use crate::store::rows::{Record, decode};
use crate::turns::Profile;
use crate::{BotId, PersonId};
use byok_kernel::TenantId;
use byok_store::StoreError;
use byok_store::runs::{RowChange, RowCheck, RunStore, WakingRow, write_rows};

const PAGE: u32 = 64;

pub fn backend(error: impl std::error::Error + Send + Sync + 'static) -> StoreError {
    StoreError::Backend(error.into())
}

/// A row and its revision.
pub async fn load<T: Record>(
    store: &dyn RunStore,
    tenant: &TenantId,
    key: &str,
) -> Result<Option<(T, u64)>, StoreError> {
    let row = store.load_row(tenant, T::AREA, key).await?;
    row.map(|row| Ok((decode(&row.value)?, row.revision)))
        .transpose()
}

pub fn check<T: Record>(row: &T, revision: u64) -> RowCheck {
    RowCheck {
        area: T::AREA.into(),
        key: row.key(),
        revision,
    }
}

/// `false` after a lost race.
pub async fn write(
    store: &dyn RunStore,
    tenant: &TenantId,
    checks: Vec<RowCheck>,
    rows: Vec<RowChange>,
) -> Result<bool, StoreError> {
    match write_rows(store, tenant, checks, rows).await {
        Ok(()) => Ok(true),
        Err(StoreError::Conflict) => Ok(false),
        Err(error) => Err(error),
    }
}

/// The first rows of a group, in the order of its index.
pub async fn newest<T: Record>(
    store: &dyn RunStore,
    tenant: &TenantId,
    index: &str,
    group: &str,
    limit: u32,
) -> Result<Vec<T>, StoreError> {
    let found = store.places(tenant, T::AREA, index, group, None, limit);
    let mut rows = Vec::new();
    for (_, key) in found.await? {
        rows.extend(load(store, tenant, &key).await?.map(|(row, _)| row));
    }
    Ok(rows)
}

/// All rows whose time has come, in all tenants.
pub async fn due(store: &dyn RunStore, area: &str, now: u64) -> Result<Vec<WakingRow>, StoreError> {
    let mut all: Vec<WakingRow> = Vec::new();
    loop {
        let page = store.waking_rows(area, now, all.last(), PAGE).await?;
        if page.is_empty() {
            return Ok(all);
        }
        all.extend(page);
    }
}

/// The owner of a Bot never changes, so nobody has to check it again at a commit.
pub async fn owner(
    store: &dyn RunStore,
    tenant: &TenantId,
    bot: &BotId,
) -> Result<Option<PersonId>, StoreError> {
    let profile = load::<Profile>(store, tenant, bot.as_str()).await?;
    Ok(profile.map(|(profile, _)| profile.owner))
}
