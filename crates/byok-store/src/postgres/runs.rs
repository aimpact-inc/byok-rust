use super::devices::{lock_registered, to_tenant};
use super::{
    ATTEMPT, PostgresStore, Values, begin, deliver, execute, first, one, post, put_attempt, signed,
    to_attempt, to_body, unsigned,
};
use crate::adapter::{backend, lane};
use crate::runs::{
    Commit, Due, News, Place, RowChange, RowCheck, RunChange, RunStore, Scope, WakingRow,
};
use crate::{StoreError, Versioned};
use async_trait::async_trait;
use byok_kernel::run::{Queue, QueueKey, Run};
use byok_kernel::{AttemptId, InstallationId, RunId, TenantId};
use deadpool_postgres::Transaction;
use tokio_postgres::{IsolationLevel, Row};

const RUN: &str = "SELECT body FROM byok.runs WHERE tenant = $1 AND id = $2";
const QUEUE: &str = "SELECT revision, last, holder FROM byok.queues
     WHERE tenant = $1 AND installation = $2 AND agent = $3 AND lane = $4";
const NEXT: &str = "SELECT body FROM byok.runs
     WHERE tenant = $1 AND installation = $2 AND agent = $3 AND lane = $4
       AND queued_at IS NOT NULL
     ORDER BY queued_at LIMIT 1";

fn to_run(row: &Row) -> Result<Run, StoreError> {
    Ok(serde_json::from_str(row.try_get("body")?)?)
}

fn to_queue(row: &Row) -> Result<Versioned<Queue>, StoreError> {
    let holder: Option<String> = row.try_get("holder")?;
    Ok(Versioned {
        revision: unsigned(row, "revision")?,
        value: Queue {
            holder: holder.map(RunId::new).transpose().map_err(backend)?,
            last: unsigned(row, "last")?,
        },
    })
}

/// The columns of a queue after the tenant.
fn columns(key: &QueueKey) -> [&str; 3] {
    [
        key.installation.as_str(),
        key.agent.as_str(),
        lane(&key.home),
    ]
}

/// Commits that change the same queues take their locks in the same order. Several changes of one
/// queue keep theirs.
async fn write_queues(
    transaction: &Transaction<'_>,
    tenant: &str,
    writes: &[RunChange],
) -> Result<(), StoreError> {
    let mut changes: Vec<_> = writes
        .iter()
        .filter_map(|write| Some((write, write.change().queue.as_ref()?)))
        .collect();
    changes.sort_by(|(a, _), (b, _)| columns(a.queue_key()).cmp(&columns(b.queue_key())));
    for (write, queue) in changes {
        put_queue(transaction, tenant, write, queue).await?;
    }
    Ok(())
}

async fn write_runs(
    transaction: &Transaction<'_>,
    tenant: &str,
    write: &RunChange,
) -> Result<(), StoreError> {
    let change = write.change();
    for run in &change.runs {
        put_run(transaction, tenant, run, write.request()).await?;
    }
    if let Some(attempt) = &change.attempt {
        put_attempt(transaction, tenant, attempt, write.expected_attempt()).await?;
    }
    if let Some(attempt) = &change.started {
        put_attempt(transaction, tenant, attempt, None).await?;
    }
    Ok(())
}

async fn put_queue(
    transaction: &Transaction<'_>,
    tenant: &str,
    write: &RunChange,
    queue: &Queue,
) -> Result<(), StoreError> {
    let key = write.queue_key();
    let [installation, agent, lane] = columns(key);
    let last = signed(queue.last)?;
    let holder = queue.holder.as_ref().map(RunId::as_str);
    match write.expected_queue() {
        None => {
            let sql = "INSERT INTO byok.queues
                           (tenant, installation, agent, lane, revision, last, holder)
                       VALUES ($1, $2, $3, $4, 1, $5, $6) ON CONFLICT DO NOTHING";
            let values: Values<'_> = &[&tenant, &installation, &agent, &lane, &last, &holder];
            one(transaction, sql, values).await
        }
        Some(expected) => {
            let sql = "UPDATE byok.queues SET revision = revision + 1, last = $5, holder = $6
                       WHERE tenant = $1 AND installation = $2 AND agent = $3 AND lane = $4
                         AND revision = $7";
            let expected = signed(expected)?;
            let values: Values<'_> = &[
                &tenant,
                &installation,
                &agent,
                &lane,
                &last,
                &holder,
                &expected,
            ];
            one(transaction, sql, values).await
        }
    }
}

/// A new run comes with its request, and only for an installation that can receive it.
async fn put_run(
    transaction: &Transaction<'_>,
    tenant: &str,
    run: &Run,
    request: Option<&str>,
) -> Result<(), StoreError> {
    let id = run.id().as_str();
    let queued_at = run.queued_at().map(signed).transpose()?;
    let wake = run.wake().map(signed).transpose()?;
    let body = serde_json::to_string(run)?;
    let Some(request) = request else {
        let sql = "UPDATE byok.runs SET queued_at = $3, wake = $4, ended = $5, body = $6
                   WHERE tenant = $1 AND id = $2";
        let ended = run.ended().map(signed).transpose()?;
        let values: Values<'_> = &[&tenant, &id, &queued_at, &wake, &ended, &body];
        return one(transaction, sql, values).await;
    };
    let key = run.submission().queue_key();
    let [installation, agent, lane] = columns(&key);
    let sql = "INSERT INTO byok.runs
                   (tenant, id, installation, agent, lane, queued_at, wake, body)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING";
    let values: Values<'_> = &[
        &tenant,
        &id,
        &installation,
        &agent,
        &lane,
        &queued_at,
        &wake,
        &body,
    ];
    one(transaction, sql, values).await?;
    let sql = "INSERT INTO byok.requests (tenant, run, body) VALUES ($1, $2, $3)";
    one(transaction, sql, &[&tenant, &id, &request]).await?;
    registered(transaction, tenant, installation).await
}

/// It stays registered until the commit.
async fn registered(
    transaction: &Transaction<'_>,
    tenant: &str,
    installation: &str,
) -> Result<(), StoreError> {
    if lock_registered(transaction, tenant, installation).await? {
        Ok(())
    } else {
        Err(StoreError::NotRegistered)
    }
}

/// Two transactions that check what the other writes take their locks in the same order.
pub(super) async fn put_rows(
    transaction: &Transaction<'_>,
    tenant: &str,
    checks: &[RowCheck],
    rows: &[RowChange],
) -> Result<(), StoreError> {
    let checks = checks.iter().map(|row| ((&row.area, &row.key), Err(row)));
    let rows = rows.iter().map(|row| ((&row.area, &row.key), Ok(row)));
    let mut all: Vec<_> = checks.chain(rows).collect();
    all.sort_by_key(|(key, _)| *key);
    for (_, row) in all {
        match row {
            Ok(row) => put_row(transaction, tenant, row).await?,
            Err(row) => check_row(transaction, tenant, row).await?,
        }
    }
    Ok(())
}

/// The lock keeps the revision until the commit.
async fn check_row(
    transaction: &Transaction<'_>,
    tenant: &str,
    row: &RowCheck,
) -> Result<(), StoreError> {
    let sql = "SELECT 1 FROM byok.extension_rows
               WHERE tenant = $1 AND area = $2 AND key = $3 AND revision = $4 FOR SHARE";
    let values: Values<'_> = &[&tenant, &row.area, &row.key, &signed(row.revision)?];
    match first(transaction, sql, values).await? {
        Some(_) => Ok(()),
        None => Err(StoreError::Conflict),
    }
}

async fn put_row(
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
    let wake = wake.map(signed).transpose()?;
    match expected {
        None => {
            let sql = "INSERT INTO byok.extension_rows (tenant, area, key, revision, wake, body)
                       VALUES ($1, $2, $3, 1, $4, $5) ON CONFLICT DO NOTHING";
            one(transaction, sql, &[&tenant, area, key, &wake, body]).await?;
        }
        Some(expected) => {
            let sql = "UPDATE byok.extension_rows
                       SET revision = revision + 1, wake = $4, body = $5
                       WHERE tenant = $1 AND area = $2 AND key = $3 AND revision = $6";
            let expected = signed(*expected)?;
            let values: Values<'_> = &[&tenant, area, key, &wake, body, &expected];
            one(transaction, sql, values).await?;
            let sql = "DELETE FROM byok.extension_places
                       WHERE tenant = $1 AND area = $2 AND key = $3";
            execute(transaction, sql, &[&tenant, area, key]).await?;
        }
    }
    for Place { index, group, at } in places {
        let sql = "INSERT INTO byok.extension_places (tenant, area, name, grp, at, key)
                   VALUES ($1, $2, $3, $4, $5, $6)";
        let values: Values<'_> = &[&tenant, area, index, group, &signed(*at)?, key];
        one(transaction, sql, values).await?;
    }
    Ok(())
}

impl PostgresStore {
    /// Runs in the order of the time that the statement names `at`.
    async fn in_time(
        &self,
        sql: &str,
        until: u64,
        after: Option<&Due>,
        limit: u32,
    ) -> Result<Vec<Due>, StoreError> {
        let (at, tenant, run) = match after {
            Some(due) => (signed(due.at)?, due.tenant.as_str(), due.run.as_str()),
            None => (-1, "", ""),
        };
        let (until, limit) = (signed(until)?, i64::from(limit));
        let rows = self
            .rows(sql, &[&until, &at, &tenant, &run, &limit])
            .await?;
        rows.iter()
            .map(|row| {
                Ok(Due {
                    at: unsigned(row, "at")?,
                    tenant: to_tenant(row)?,
                    run: RunId::new(row.try_get::<_, String>("id")?).map_err(backend)?,
                })
            })
            .collect()
    }
}

#[async_trait]
impl RunStore for PostgresStore {
    async fn load_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>, StoreError> {
        let row = self.row(RUN, &[&tenant.as_str(), &id.as_str()]).await?;
        row.as_ref().map(to_run).transpose()
    }

    async fn request(&self, tenant: &TenantId, id: &RunId) -> Result<Option<String>, StoreError> {
        let sql = "SELECT body FROM byok.requests WHERE tenant = $1 AND run = $2";
        let row = self.row(sql, &[&tenant.as_str(), &id.as_str()]).await?;
        Ok(row.map(|row| row.try_get("body")).transpose()?)
    }

    async fn queue(
        &self,
        tenant: &TenantId,
        key: &QueueKey,
    ) -> Result<Option<Versioned<Queue>>, StoreError> {
        let [installation, agent, lane] = columns(key);
        let values: Values<'_> = &[&tenant.as_str(), &installation, &agent, &lane];
        let row = self.row(QUEUE, values).await?;
        row.as_ref().map(to_queue).transpose()
    }

    async fn scope(
        &self,
        tenant: &TenantId,
        run: &RunId,
        attempt: Option<&AttemptId>,
    ) -> Result<Option<Scope>, StoreError> {
        let tenant = tenant.as_str();
        let mut client = self.client().await?;
        // Another connection may write between two reads. This level keeps one snapshot.
        let transaction = client
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let Some(run) = first(&transaction, RUN, &[&tenant, &run.as_str()]).await? else {
            return Ok(None);
        };
        let run = to_run(&run)?;
        let key = run.submission().queue_key();
        let [installation, agent, lane] = columns(&key);
        let values: Values<'_> = &[&tenant, &installation, &agent, &lane];
        // A run is created together with its queue.
        let Some(queue) = first(&transaction, QUEUE, values).await? else {
            return Err(StoreError::Backend("a run has no queue".into()));
        };
        let next = first(&transaction, NEXT, values).await?;
        let attempt = match attempt.cloned().or_else(|| run.attempt()) {
            Some(id) => first(&transaction, ATTEMPT, &[&tenant, &id.as_str()]).await?,
            None => None,
        };
        Ok(Some(Scope {
            run,
            queue: to_queue(&queue)?,
            attempt: attempt.as_ref().map(to_attempt).transpose()?,
            next: next.as_ref().map(to_run).transpose()?,
        }))
    }

    async fn commit_runs(&self, tenant: &TenantId, commit: Commit) -> Result<(), StoreError> {
        let mut client = self.client().await?;
        let transaction = begin(&mut client).await?;
        if let Some((installation, _)) = commit.mail() {
            registered(&transaction, tenant.as_str(), installation.as_str()).await?;
        }
        write_queues(&transaction, tenant.as_str(), commit.runs()).await?;
        for change in commit.runs() {
            write_runs(&transaction, tenant.as_str(), change).await?;
        }
        put_rows(
            &transaction,
            tenant.as_str(),
            commit.checks(),
            commit.rows(),
        )
        .await?;
        for change in commit.runs() {
            let messages = &change.change().messages;
            deliver(
                &transaction,
                tenant.as_str(),
                change.installation(),
                messages,
            )
            .await?;
        }
        if let Some((installation, mail)) = commit.mail() {
            post(&transaction, tenant.as_str(), installation, mail).await?;
        }
        self.commit_change(tenant, transaction).await?;
        if let Some((installation, _)) = commit.mail() {
            self.news.tell(tenant, installation);
        }
        for change in commit.runs() {
            if !change.change().messages.is_empty() {
                self.news.tell(tenant, change.installation());
            }
        }
        Ok(())
    }

    async fn load_row(
        &self,
        tenant: &TenantId,
        area: &str,
        key: &str,
    ) -> Result<Option<Versioned<String>>, StoreError> {
        let sql = "SELECT revision, body FROM byok.extension_rows
                   WHERE tenant = $1 AND area = $2 AND key = $3";
        let row = self.row(sql, &[&tenant.as_str(), &area, &key]).await?;
        row.as_ref().map(to_body).transpose()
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
        let (at, key) = match after {
            Some((at, key)) => (signed(*at)?, key.as_str()),
            None => (-1, ""),
        };
        let sql = "SELECT at, key FROM byok.extension_places
                   WHERE tenant = $1 AND area = $2 AND name = $3 AND grp = $4
                     AND (at, key) > ($5, $6)
                   ORDER BY at, key LIMIT $7";
        let limit = i64::from(limit);
        let values: Values<'_> = &[&tenant.as_str(), &area, &index, &group, &at, &key, &limit];
        let rows = self.rows(sql, values).await?;
        rows.iter()
            .map(|row| Ok((unsigned(row, "at")?, row.try_get("key")?)))
            .collect()
    }

    async fn waking_rows(
        &self,
        area: &str,
        until: u64,
        after: Option<&WakingRow>,
        limit: u32,
    ) -> Result<Vec<WakingRow>, StoreError> {
        let until = i64::try_from(until).unwrap_or(i64::MAX);
        let (at, tenant, key) = match after {
            Some(row) => (signed(row.at)?, row.tenant.as_str(), row.key.as_str()),
            None => (-1, "", ""),
        };
        let sql = "SELECT wake, tenant, key FROM byok.extension_rows
                   WHERE area = $1 AND wake <= $2 AND (wake, tenant, key) > ($3, $4, $5)
                   ORDER BY wake, tenant, key LIMIT $6";
        let limit = i64::from(limit);
        let values: Values<'_> = &[&area, &until, &at, &tenant, &key, &limit];
        let rows = self.rows(sql, values).await?;
        rows.iter()
            .map(|row| {
                Ok(WakingRow {
                    at: unsigned(row, "wake")?,
                    tenant: to_tenant(row)?,
                    key: row.try_get("key")?,
                })
            })
            .collect()
    }

    async fn due(&self, now: u64, after: Option<&Due>, limit: u32) -> Result<Vec<Due>, StoreError> {
        let sql = "SELECT wake AS at, tenant, id FROM byok.runs
                   WHERE wake <= $1 AND (wake, tenant, id) > ($2, $3, $4)
                   ORDER BY wake, tenant, id LIMIT $5";
        self.in_time(sql, now, after, limit).await
    }

    async fn ended(
        &self,
        until: u64,
        after: Option<&Due>,
        limit: u32,
    ) -> Result<Vec<Due>, StoreError> {
        let sql = "SELECT ended AS at, tenant, id FROM byok.runs
                   WHERE ended <= $1 AND (ended, tenant, id) > ($2, $3, $4)
                   ORDER BY ended, tenant, id LIMIT $5";
        self.in_time(sql, until, after, limit).await
    }

    async fn forget_run(
        &self,
        tenant: &TenantId,
        run: &Run,
        rows: &[RowChange],
    ) -> Result<(), StoreError> {
        let (tenant, id) = (tenant.as_str(), run.id().as_str());
        let body = serde_json::to_string(run)?;
        let mut client = self.client().await?;
        let transaction = begin(&mut client).await?;
        let sql = "UPDATE byok.runs SET ended = NULL, body = $3
                   WHERE tenant = $1 AND id = $2 AND ended IS NOT NULL";
        one(&transaction, sql, &[&tenant, &id, &body]).await?;
        let sql = "DELETE FROM byok.requests WHERE tenant = $1 AND run = $2";
        execute(&transaction, sql, &[&tenant, &id]).await?;
        for attempt in run.attempts() {
            let sql = "DELETE FROM byok.mailbox WHERE tenant = $1 AND attempt = $2";
            execute(&transaction, sql, &[&tenant, &attempt.as_str()]).await?;
        }
        put_rows(&transaction, tenant, &[], rows).await?;
        super::commit(transaction).await
    }

    async fn next_wake(&self) -> Result<Option<u64>, StoreError> {
        let sql = "SELECT wake FROM byok.runs WHERE wake IS NOT NULL ORDER BY wake LIMIT 1";
        let row = self.row(sql, &[]).await?;
        row.map(|row| unsigned(&row, "wake")).transpose()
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
        // Two statements would miss a run that leaves its place in the queue between them. The
        // orders are the ones of the indexes that hold only what is open.
        let sql = "(SELECT 1 AS place, id FROM byok.runs
                    WHERE tenant = $1 AND installation = $2 AND queued_at IS NOT NULL
                    ORDER BY agent, lane, queued_at LIMIT 1)
                   UNION ALL
                   (SELECT 2, holder FROM byok.queues
                    WHERE tenant = $1 AND installation = $2 AND holder IS NOT NULL LIMIT 1)
                   ORDER BY place LIMIT 1";
        let values: Values<'_> = &[&tenant.as_str(), &installation.as_str()];
        let Some(row) = self.row(sql, values).await? else {
            return Ok(None);
        };
        let id: String = row.try_get("id")?;
        Ok(Some(RunId::new(id).map_err(backend)?))
    }
}
