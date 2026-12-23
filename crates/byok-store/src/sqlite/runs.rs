#[cfg(test)]
mod tests;

use super::devices::is_registered;
use super::{SqliteStore, deliver, post, put_attempt, read_attempt};
use crate::adapter::{backend, lane};
use crate::runs::{Commit, Due, News, RowChange, RowCheck, RunChange, RunStore, Scope, WakingRow};
use crate::{StoreError, Versioned};
use async_trait::async_trait;
use byok_kernel::run::{Queue, QueueKey, Run};
use byok_kernel::{AttemptId, InstallationId, RunId, TenantId};
use rusqlite::{Connection, OptionalExtension, Params, Transaction, TransactionBehavior, params};

fn read_run(
    connection: &Connection,
    sql: &str,
    params: impl Params,
) -> Result<Option<Run>, StoreError> {
    let body: Option<String> = connection
        .prepare_cached(sql)?
        .query_row(params, |row| row.get(0))
        .optional()?;
    Ok(body.map(|body| serde_json::from_str(&body)).transpose()?)
}

/// The columns of a queue after the tenant.
fn columns(key: &QueueKey) -> [&str; 3] {
    let lane = lane(&key.home);
    [key.installation.as_str(), key.agent.as_str(), lane]
}

fn read_queue(
    connection: &Connection,
    tenant: &TenantId,
    key: &QueueKey,
) -> Result<Option<Versioned<Queue>>, StoreError> {
    let [installation, agent, lane] = columns(key);
    let row: Option<(u64, u64, Option<String>)> = connection
        .prepare_cached(
            "SELECT revision, last, holder FROM queues
             WHERE tenant = ?1 AND installation = ?2 AND agent = ?3 AND lane = ?4",
        )?
        .query_row(params![tenant.as_str(), installation, agent, lane], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()?;
    row.map(|(revision, last, holder)| {
        let holder = holder.map(RunId::new).transpose().map_err(backend)?;
        Ok(Versioned {
            revision,
            value: Queue { holder, last },
        })
    })
    .transpose()
}

fn read_scope(
    connection: &Connection,
    tenant: &TenantId,
    run: &RunId,
    attempt: Option<&AttemptId>,
) -> Result<Option<Scope>, StoreError> {
    let Some(run) = load_run(connection, tenant, run)? else {
        return Ok(None);
    };
    let key = run.submission().queue_key();
    let Some(queue) = read_queue(connection, tenant, &key)? else {
        // A run is created together with its queue.
        return Err(backend(rusqlite::Error::QueryReturnedNoRows));
    };
    let [installation, agent, lane] = columns(&key);
    let next = read_run(
        connection,
        "SELECT body FROM runs
         WHERE tenant = ?1 AND installation = ?2 AND agent = ?3 AND lane = ?4
           AND queued_at IS NOT NULL
         ORDER BY queued_at LIMIT 1",
        params![tenant.as_str(), installation, agent, lane],
    )?;
    let attempt = match attempt.cloned().or_else(|| run.attempt()) {
        Some(id) => read_attempt(connection, tenant, &id)?,
        None => None,
    };
    Ok(Some(Scope {
        run,
        queue,
        attempt,
        next,
    }))
}

fn load_run(
    connection: &Connection,
    tenant: &TenantId,
    id: &RunId,
) -> Result<Option<Run>, StoreError> {
    read_run(
        connection,
        "SELECT body FROM runs WHERE tenant = ?1 AND id = ?2",
        params![tenant.as_str(), id.as_str()],
    )
}

fn write(connection: &mut Connection, tenant: &str, commit: &Commit) -> Result<(), StoreError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if let Some((installation, _)) = commit.mail() {
        registered(&transaction, tenant, installation.as_str())?;
    }
    for change in commit.runs() {
        write_runs(&transaction, tenant, change)?;
    }
    for row in commit.checks() {
        check_row(&transaction, tenant, row)?;
    }
    for row in commit.rows() {
        put_row(&transaction, tenant, row)?;
    }
    if let Some((installation, mail)) = commit.mail() {
        post(&transaction, tenant, installation, mail)?;
    }
    transaction.commit()?;
    Ok(())
}

fn write_runs(
    transaction: &Transaction<'_>,
    tenant: &str,
    write: &RunChange,
) -> Result<(), StoreError> {
    let (installation, change) = (write.installation(), write.change());
    if let Some(queue) = &change.queue {
        put_queue(transaction, tenant, write, queue)?;
    }
    for run in &change.runs {
        put_run(transaction, tenant, run, write.request())?;
    }
    if let Some(attempt) = &change.attempt {
        put_attempt(transaction, tenant, attempt, write.expected_attempt())?;
    }
    if let Some(attempt) = &change.started {
        put_attempt(transaction, tenant, attempt, None)?;
    }
    deliver(transaction, tenant, installation, &change.messages)
}

/// The transaction is the only writer, so the revision stays until its end.
pub(super) fn check_row(
    transaction: &Transaction<'_>,
    tenant: &str,
    row: &RowCheck,
) -> Result<(), StoreError> {
    let sql = "SELECT 1 FROM extension_rows
               WHERE tenant = ?1 AND area = ?2 AND key = ?3 AND revision = ?4";
    let mut statement = transaction.prepare_cached(sql)?;
    if statement.exists(params![tenant, row.area, row.key, row.revision])? {
        Ok(())
    } else {
        Err(StoreError::Conflict)
    }
}

pub(super) fn put_row(
    transaction: &Transaction<'_>,
    tenant: &str,
    row: &RowChange,
) -> Result<(), StoreError> {
    let RowChange {
        area,
        key,
        expected,
        body,
        places,
        wake,
    } = row;
    match expected {
        None => one(transaction.execute(
            "INSERT INTO extension_rows (tenant, area, key, revision, wake, body)
             VALUES (?1, ?2, ?3, 1, ?4, ?5) ON CONFLICT DO NOTHING",
            params![tenant, area, key, wake, body],
        )?)?,
        Some(expected) => {
            one(transaction.execute(
                "UPDATE extension_rows SET revision = revision + 1, wake = ?4, body = ?5
                 WHERE tenant = ?1 AND area = ?2 AND key = ?3 AND revision = ?6",
                params![tenant, area, key, wake, body, expected],
            )?)?;
            transaction.execute(
                "DELETE FROM extension_places WHERE tenant = ?1 AND area = ?2 AND key = ?3",
                params![tenant, area, key],
            )?;
        }
    }
    for place in places {
        transaction.execute(
            "INSERT INTO extension_places (tenant, area, name, grp, at, key)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![tenant, area, place.index, place.group, place.at, key],
        )?;
    }
    Ok(())
}

fn put_queue(
    transaction: &Transaction<'_>,
    tenant: &str,
    write: &RunChange,
    queue: &Queue,
) -> Result<(), StoreError> {
    let [installation, agent, lane] = columns(write.queue_key());
    let holder = queue.holder.as_ref().map(RunId::as_str);
    let changed = match write.expected_queue() {
        None => transaction.execute(
            "INSERT INTO queues (tenant, installation, agent, lane, revision, last, holder)
             VALUES (?1, ?2, ?3, ?4, 1, ?5, ?6) ON CONFLICT DO NOTHING",
            params![tenant, installation, agent, lane, queue.last, holder],
        )?,
        Some(expected) => transaction.execute(
            "UPDATE queues SET revision = revision + 1, last = ?5, holder = ?6
             WHERE tenant = ?1 AND installation = ?2 AND agent = ?3 AND lane = ?4
               AND revision = ?7",
            params![
                tenant,
                installation,
                agent,
                lane,
                queue.last,
                holder,
                expected
            ],
        )?,
    };
    one(changed)
}

/// A new run comes with its request, and only for an installation that can receive it.
fn put_run(
    transaction: &Transaction<'_>,
    tenant: &str,
    run: &Run,
    request: Option<&str>,
) -> Result<(), StoreError> {
    let id = run.id().as_str();
    let (queued_at, wake) = (run.queued_at(), run.wake());
    let body = serde_json::to_string(run)?;
    let Some(request) = request else {
        return one(transaction.execute(
            "UPDATE runs SET queued_at = ?3, wake = ?4, ended = ?5, body = ?6
             WHERE tenant = ?1 AND id = ?2",
            params![tenant, id, queued_at, wake, run.ended(), body],
        )?);
    };
    let key = run.submission().queue_key();
    let [installation, agent, lane] = columns(&key);
    one(transaction.execute(
        "INSERT INTO runs (tenant, id, installation, agent, lane, queued_at, wake, body)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) ON CONFLICT DO NOTHING",
        params![tenant, id, installation, agent, lane, queued_at, wake, body],
    )?)?;
    transaction.execute(
        "INSERT INTO requests (tenant, run, body) VALUES (?1, ?2, ?3)",
        params![tenant, id, request],
    )?;
    registered(transaction, tenant, installation)
}

fn registered(
    transaction: &Transaction<'_>,
    tenant: &str,
    installation: &str,
) -> Result<(), StoreError> {
    if is_registered(transaction, tenant, installation)? {
        Ok(())
    } else {
        Err(StoreError::NotRegistered)
    }
}

pub(super) fn one(changed: usize) -> Result<(), StoreError> {
    if changed == 1 {
        Ok(())
    } else {
        Err(StoreError::Conflict)
    }
}

fn forget(
    connection: &mut Connection,
    tenant: &str,
    run: &Run,
    rows: &[RowChange],
) -> Result<(), StoreError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let id = run.id().as_str();
    one(transaction.execute(
        "UPDATE runs SET ended = NULL, body = ?3
         WHERE tenant = ?1 AND id = ?2 AND ended IS NOT NULL",
        params![tenant, id, serde_json::to_string(run)?],
    )?)?;
    transaction.execute(
        "DELETE FROM requests WHERE tenant = ?1 AND run = ?2",
        params![tenant, id],
    )?;
    for attempt in run.attempts() {
        // Left to itself, SQLite takes the primary key and reads every message of the tenant.
        transaction.execute(
            "DELETE FROM mailbox INDEXED BY messages_of_attempts
             WHERE tenant = ?1 AND attempt = ?2",
            params![tenant, attempt.as_str()],
        )?;
    }
    for row in rows {
        put_row(&transaction, tenant, row)?;
    }
    transaction.commit()?;
    Ok(())
}

/// Runs in the order of a time that has an index.
fn read_due(
    connection: &Connection,
    time: &str,
    until: u64,
    after: Option<&Due>,
    limit: u32,
) -> Result<Vec<Due>, StoreError> {
    let (at, tenant, run) = match after {
        Some(due) => (
            i64::try_from(due.at).map_err(backend)?,
            due.tenant.as_str(),
            due.run.as_str(),
        ),
        None => (-1, "", ""),
    };
    let mut statement = connection.prepare_cached(&format!(
        "SELECT {time}, tenant, id FROM runs
         WHERE {time} <= ?1 AND ({time}, tenant, id) > (?2, ?3, ?4)
         ORDER BY {time}, tenant, id LIMIT ?5",
    ))?;
    let rows = statement.query_map(params![until, at, tenant, run, limit], |row| {
        Ok((
            row.get(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
        ))
    })?;
    rows.map(|row| {
        let (at, tenant, run) = row?;
        Ok(Due {
            at,
            tenant: TenantId::new(tenant).map_err(backend)?,
            run: RunId::new(run).map_err(backend)?,
        })
    })
    .collect()
}

#[async_trait]
impl RunStore for SqliteStore {
    async fn load_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>, StoreError> {
        let (tenant, id) = (tenant.clone(), id.clone());
        self.database
            .run(move |connection| load_run(connection, &tenant, &id))
            .await
    }

    async fn request(&self, tenant: &TenantId, id: &RunId) -> Result<Option<String>, StoreError> {
        let (tenant, id) = (tenant.clone(), id.clone());
        self.database
            .run(move |connection| {
                let sql = "SELECT body FROM requests WHERE tenant = ?1 AND run = ?2";
                let mut statement = connection.prepare_cached(sql)?;
                let body = statement.query_row([tenant.as_str(), id.as_str()], |row| row.get(0));
                Ok(body.optional()?)
            })
            .await
    }

    async fn queue(
        &self,
        tenant: &TenantId,
        key: &QueueKey,
    ) -> Result<Option<Versioned<Queue>>, StoreError> {
        let (tenant, key) = (tenant.clone(), key.clone());
        self.database
            .run(move |connection| read_queue(connection, &tenant, &key))
            .await
    }

    async fn scope(
        &self,
        tenant: &TenantId,
        run: &RunId,
        attempt: Option<&AttemptId>,
    ) -> Result<Option<Scope>, StoreError> {
        let (tenant, run, attempt) = (tenant.clone(), run.clone(), attempt.cloned());
        self.database
            .run(move |connection| {
                // Another connection may write between two reads. The transaction keeps one snapshot.
                let transaction = connection.transaction()?;
                read_scope(&transaction, &tenant, &run, attempt.as_ref())
            })
            .await
    }

    async fn commit_runs(&self, tenant: &TenantId, commit: Commit) -> Result<(), StoreError> {
        let (tenant, news) = (tenant.clone(), self.news.clone());
        self.database
            .run(move |connection| {
                write(connection, tenant.as_str(), &commit)?;
                news.tell_tenant(&tenant);
                for change in commit.runs() {
                    if !change.change().messages.is_empty() {
                        news.tell(&tenant, change.installation());
                    }
                }
                if let Some((installation, _)) = commit.mail() {
                    news.tell(&tenant, installation);
                }
                Ok(())
            })
            .await
    }

    async fn load_row(
        &self,
        tenant: &TenantId,
        area: &str,
        key: &str,
    ) -> Result<Option<Versioned<String>>, StoreError> {
        let (tenant, area, key) = (tenant.clone(), area.to_owned(), key.to_owned());
        self.database
            .run(move |connection| {
                let mut statement = connection.prepare_cached(
                    "SELECT revision, body FROM extension_rows
                 WHERE tenant = ?1 AND area = ?2 AND key = ?3",
                )?;
                let row = statement.query_row(params![tenant.as_str(), area, key], |row| {
                    Ok(Versioned {
                        revision: row.get(0)?,
                        value: row.get(1)?,
                    })
                });
                Ok(row.optional()?)
            })
            .await
    }

    async fn places(
        &self,
        tenant: &TenantId,
        area: &str,
        index: &str,
        group: &str,
        after: Option<&(u64, String)>,
        limit: u32,
    ) -> Result<Vec<(u64, String)>, StoreError> {
        let [tenant, area, index, group] =
            [tenant.as_str(), area, index, group].map(ToOwned::to_owned);
        let (at, key) = match after {
            Some((at, key)) => (i64::try_from(*at).map_err(backend)?, key.clone()),
            None => (-1, String::new()),
        };
        self.database
            .run(move |connection| {
                let mut statement = connection.prepare_cached(
                    "SELECT at, key FROM extension_places
                     WHERE tenant = ?1 AND area = ?2 AND name = ?3 AND grp = ?4
                       AND (at, key) > (?5, ?6)
                     ORDER BY at, key LIMIT ?7",
                )?;
                let values = params![tenant, area, index, group, at, key, limit];
                let rows = statement.query_map(values, |row| Ok((row.get(0)?, row.get(1)?)))?;
                Ok(rows.collect::<Result<_, _>>()?)
            })
            .await
    }

    async fn waking_rows(
        &self,
        area: &str,
        until: u64,
        after: Option<&WakingRow>,
        limit: u32,
    ) -> Result<Vec<WakingRow>, StoreError> {
        let area = area.to_owned();
        let until = i64::try_from(until).unwrap_or(i64::MAX);
        let (at, tenant, key) = match after {
            Some(row) => (
                i64::try_from(row.at).map_err(backend)?,
                row.tenant.to_string(),
                row.key.clone(),
            ),
            None => (-1, String::new(), String::new()),
        };
        self.database
            .run(move |connection| {
                let mut statement = connection.prepare_cached(
                    "SELECT wake, tenant, key FROM extension_rows
                     WHERE area = ?1 AND wake <= ?2 AND (wake, tenant, key) > (?3, ?4, ?5)
                     ORDER BY wake, tenant, key LIMIT ?6",
                )?;
                let values = params![area, until, at, tenant, key, limit];
                let rows = statement.query_map(values, |row| {
                    Ok((row.get(0)?, row.get::<_, String>(1)?, row.get(2)?))
                })?;
                rows.map(|row| {
                    let (at, tenant, key) = row?;
                    let tenant = TenantId::new(tenant).map_err(backend)?;
                    Ok(WakingRow { at, tenant, key })
                })
                .collect()
            })
            .await
    }

    async fn due(&self, now: u64, after: Option<&Due>, limit: u32) -> Result<Vec<Due>, StoreError> {
        let after = after.cloned();
        self.database
            .run(move |connection| read_due(connection, "wake", now, after.as_ref(), limit))
            .await
    }

    async fn ended(
        &self,
        until: u64,
        after: Option<&Due>,
        limit: u32,
    ) -> Result<Vec<Due>, StoreError> {
        let after = after.cloned();
        self.database
            .run(move |connection| read_due(connection, "ended", until, after.as_ref(), limit))
            .await
    }

    async fn forget_run(
        &self,
        tenant: &TenantId,
        run: &Run,
        rows: &[RowChange],
    ) -> Result<(), StoreError> {
        let (tenant, run, rows) = (tenant.clone(), run.clone(), rows.to_vec());
        self.database
            .run(move |connection| forget(connection, tenant.as_str(), &run, &rows))
            .await
    }

    async fn next_wake(&self) -> Result<Option<u64>, StoreError> {
        self.database
            .run(move |connection| {
                let sql = "SELECT wake FROM runs WHERE wake IS NOT NULL ORDER BY wake LIMIT 1";
                let mut statement = connection.prepare_cached(sql)?;
                Ok(statement.query_row([], |row| row.get(0)).optional()?)
            })
            .await
    }

    async fn listen(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<News, StoreError> {
        Ok(self.news.listen(tenant, installation))
    }

    async fn listen_tenant(&self, tenant: &TenantId) -> Result<News, StoreError> {
        Ok(self.news.listen_tenant(tenant))
    }

    async fn open_run(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<Option<RunId>, StoreError> {
        let (tenant, installation) = (tenant.clone(), installation.clone());
        self.database
            .run(move |connection| {
                let first = |sql| {
                    let mut statement = connection.prepare_cached(sql)?;
                    let key = [tenant.as_str(), installation.as_str()];
                    statement
                        .query_row(key, |row| row.get::<_, String>(0))
                        .optional()
                };
                let queued = first(
                    "SELECT id FROM runs
                 WHERE tenant = ?1 AND installation = ?2 AND queued_at IS NOT NULL LIMIT 1",
                )?;
                let id = match queued {
                    Some(id) => Some(id),
                    None => first(
                        "SELECT holder FROM queues INDEXED BY held_queues
                     WHERE tenant = ?1 AND installation = ?2 AND holder IS NOT NULL LIMIT 1",
                    )?,
                };
                id.map(RunId::new).transpose().map_err(backend)
            })
            .await
    }
}
