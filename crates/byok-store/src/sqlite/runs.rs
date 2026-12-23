#[cfg(test)]
mod tests;

use super::devices::is_registered;
use super::{SqliteStore, backend, deliver, put_attempt, read_attempt, tell};
use crate::runs::{Commit, Due, News, RowChange, RunChange, RunStore, Scope};
use crate::{StoreError, Versioned};
use async_trait::async_trait;
use byok_kernel::run::{Queue, Run};
use byok_kernel::{AgentId, AttemptId, InstallationId, RunId, TenantId};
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

fn read_queue(
    connection: &Connection,
    tenant: &TenantId,
    installation: &InstallationId,
    agent: &AgentId,
) -> Result<Option<Versioned<Queue>>, StoreError> {
    let row: Option<(u64, u64, Option<String>)> = connection
        .prepare_cached(
            "SELECT revision, last, holder FROM queues
             WHERE tenant = ?1 AND installation = ?2 AND agent = ?3",
        )?
        .query_row(
            params![tenant.as_str(), installation.as_str(), agent.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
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
    let (installation, agent) = (&run.submission().installation, &run.submission().agent);
    let Some(queue) = read_queue(connection, tenant, installation, agent)? else {
        // A run is created together with its queue.
        return Err(backend(rusqlite::Error::QueryReturnedNoRows));
    };
    let next = read_run(
        connection,
        "SELECT body FROM runs
         WHERE tenant = ?1 AND installation = ?2 AND agent = ?3 AND queued_at IS NOT NULL
         ORDER BY queued_at LIMIT 1",
        params![tenant.as_str(), installation.as_str(), agent.as_str()],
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
    for change in commit.runs() {
        write_runs(&transaction, tenant, change)?;
    }
    for row in commit.rows() {
        put_row(&transaction, tenant, row)?;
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
        let key = (tenant, installation.as_str(), write.agent().as_str());
        put_queue(transaction, key, queue, write.expected_queue())?;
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

fn put_queue(
    transaction: &Transaction<'_>,
    (tenant, installation, agent): (&str, &str, &str),
    queue: &Queue,
    expected: Option<u64>,
) -> Result<(), StoreError> {
    let holder = queue.holder.as_ref().map(RunId::as_str);
    let changed = match expected {
        None => transaction.execute(
            "INSERT INTO queues (tenant, installation, agent, revision, last, holder)
             VALUES (?1, ?2, ?3, 1, ?4, ?5) ON CONFLICT DO NOTHING",
            params![tenant, installation, agent, queue.last, holder],
        )?,
        Some(expected) => transaction.execute(
            "UPDATE queues SET revision = revision + 1, last = ?4, holder = ?5
             WHERE tenant = ?1 AND installation = ?2 AND agent = ?3 AND revision = ?6",
            params![tenant, installation, agent, queue.last, holder, expected],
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
            "UPDATE runs SET queued_at = ?3, wake = ?4, body = ?5 WHERE tenant = ?1 AND id = ?2",
            params![tenant, id, queued_at, wake, body],
        )?);
    };
    let submission = run.submission();
    let (installation, agent) = (submission.installation.as_str(), submission.agent.as_str());
    one(transaction.execute(
        "INSERT INTO runs (tenant, id, installation, agent, queued_at, wake, body)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) ON CONFLICT DO NOTHING",
        params![tenant, id, installation, agent, queued_at, wake, body],
    )?)?;
    transaction.execute(
        "INSERT INTO requests (tenant, run, body) VALUES (?1, ?2, ?3)",
        params![tenant, id, request],
    )?;
    if is_registered(transaction, tenant, installation)? {
        Ok(())
    } else {
        Err(StoreError::NotRegistered)
    }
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
    let mut statement = connection.prepare_cached(
        "SELECT wake, tenant, id FROM runs
         WHERE wake <= ?1 AND (wake, tenant, id) > (?2, ?3, ?4)
         ORDER BY wake, tenant, id LIMIT ?5",
    )?;
    let rows = statement.query_map(params![now, at, tenant, run, limit], |row| {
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
        installation: &InstallationId,
        agent: &AgentId,
    ) -> Result<Option<Versioned<Queue>>, StoreError> {
        let (tenant, installation, agent) = (tenant.clone(), installation.clone(), agent.clone());
        self.database
            .run(move |connection| read_queue(connection, &tenant, &installation, &agent))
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
                for change in commit.runs() {
                    if !change.change().messages.is_empty() {
                        tell(&news, &tenant, change.installation());
                    }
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

    async fn due(&self, now: u64, after: Option<&Due>, limit: u32) -> Result<Vec<Due>, StoreError> {
        let after = after.cloned();
        self.database
            .run(move |connection| read_due(connection, now, after.as_ref(), limit))
            .await
    }

    async fn next_wake(&self, after: u64) -> Result<Option<u64>, StoreError> {
        self.database
            .run(move |connection| {
                let sql = "SELECT wake FROM runs WHERE wake > ?1 ORDER BY wake LIMIT 1";
                let mut statement = connection.prepare_cached(sql)?;
                Ok(statement.query_row([after], |row| row.get(0)).optional()?)
            })
            .await
    }

    async fn listen(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<News, StoreError> {
        let mut news = self.news.subscribe();
        let key = (tenant.clone(), installation.clone());
        Ok(Box::pin(async move {
            // An error means that some were missed, and this key may be one of them.
            while news.recv().await.is_ok_and(|told| told != key) {}
        }))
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
                        "SELECT holder FROM queues
                     WHERE tenant = ?1 AND installation = ?2 AND holder IS NOT NULL LIMIT 1",
                    )?,
                };
                id.map(RunId::new).transpose().map_err(backend)
            })
            .await
    }
}
