use super::{SqliteStore, backend};
use crate::actions::{ActionChange, ActionStore, DueAction};
use crate::runs::RowChange;
use crate::{StoreError, Versioned};
use async_trait::async_trait;
use byok_kernel::TenantId;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

fn write(
    connection: &mut Connection,
    tenant: &str,
    change: &ActionChange,
) -> Result<(), StoreError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let ActionChange {
        key,
        expected,
        body,
        wake,
        rows,
    } = change;
    one(match expected {
        None => transaction.execute(
            "INSERT INTO actions (tenant, key, revision, wake, body)
             VALUES (?1, ?2, 1, ?3, ?4) ON CONFLICT DO NOTHING",
            params![tenant, key, wake, body],
        )?,
        Some(expected) => transaction.execute(
            "UPDATE actions SET revision = revision + 1, wake = ?3, body = ?4
             WHERE tenant = ?1 AND key = ?2 AND revision = ?5",
            params![tenant, key, wake, body, expected],
        )?,
    })?;
    for row in rows {
        put_row(&transaction, tenant, row)?;
    }
    transaction.commit()?;
    Ok(())
}

fn put_row(transaction: &Transaction<'_>, tenant: &str, row: &RowChange) -> Result<(), StoreError> {
    one(match row.expected {
        None => transaction.execute(
            "INSERT INTO extension_rows (tenant, area, key, revision, body)
             VALUES (?1, ?2, ?3, 1, ?4) ON CONFLICT DO NOTHING",
            params![tenant, row.area, row.key, row.body],
        )?,
        Some(expected) => transaction.execute(
            "UPDATE extension_rows SET revision = revision + 1, body = ?4
             WHERE tenant = ?1 AND area = ?2 AND key = ?3 AND revision = ?5",
            params![tenant, row.area, row.key, row.body, expected],
        )?,
    })
}

fn one(changed: usize) -> Result<(), StoreError> {
    if changed == 1 {
        Ok(())
    } else {
        Err(StoreError::Conflict)
    }
}

fn read_due(
    connection: &Connection,
    now: u64,
    after: Option<&DueAction>,
    limit: u32,
) -> Result<Vec<DueAction>, StoreError> {
    let (at, tenant, key) = match after {
        Some(due) => (
            i64::try_from(due.at).map_err(backend)?,
            due.tenant.as_str(),
            due.key.as_str(),
        ),
        None => (-1, "", ""),
    };
    let mut statement = connection.prepare_cached(
        "SELECT wake, tenant, key FROM actions
         WHERE wake <= ?1 AND (wake, tenant, key) > (?2, ?3, ?4)
         ORDER BY wake, tenant, key LIMIT ?5",
    )?;
    let rows = statement.query_map(params![now, at, tenant, key, limit], |row| {
        Ok((row.get(0)?, row.get::<_, String>(1)?, row.get(2)?))
    })?;
    rows.map(|row| {
        let (at, tenant, key) = row?;
        let tenant = TenantId::new(tenant).map_err(backend)?;
        Ok(DueAction { at, tenant, key })
    })
    .collect()
}

#[async_trait]
impl ActionStore for SqliteStore {
    async fn load_action(
        &self,
        tenant: &TenantId,
        key: &str,
    ) -> Result<Option<Versioned<String>>, StoreError> {
        let (tenant, key) = (tenant.clone(), key.to_owned());
        let read = self.database.run(move |connection| {
            let mut statement = connection.prepare_cached(
                "SELECT revision, body FROM actions WHERE tenant = ?1 AND key = ?2",
            )?;
            let row = statement.query_row([tenant.as_str(), &key], |row| {
                let (revision, value) = (row.get(0)?, row.get(1)?);
                Ok(Versioned { revision, value })
            });
            Ok(row.optional()?)
        });
        read.await
    }

    async fn commit_action(
        &self,
        tenant: &TenantId,
        change: ActionChange,
    ) -> Result<(), StoreError> {
        let tenant = tenant.clone();
        self.database
            .run(move |connection| write(connection, tenant.as_str(), &change))
            .await
    }

    async fn due_actions(
        &self,
        now: u64,
        after: Option<&DueAction>,
        limit: u32,
    ) -> Result<Vec<DueAction>, StoreError> {
        let after = after.cloned();
        self.database
            .run(move |connection| read_due(connection, now, after.as_ref(), limit))
            .await
    }

    async fn next_action(&self) -> Result<Option<u64>, StoreError> {
        let read = self.database.run(|connection| {
            let sql = "SELECT wake FROM actions WHERE wake IS NOT NULL ORDER BY wake LIMIT 1";
            let mut statement = connection.prepare_cached(sql)?;
            Ok(statement.query_row([], |row| row.get(0)).optional()?)
        });
        read.await
    }
}
