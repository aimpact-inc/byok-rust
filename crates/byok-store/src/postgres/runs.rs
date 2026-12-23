use super::devices::lock_registered;
use super::{
    ATTEMPT, PostgresStore, Values, begin, deliver, first, one, put_attempt, signed, to_attempt,
    unsigned,
};
use crate::adapter::{backend, lane};
use crate::runs::{Commit, Due, News, RowChange, RunChange, RunStore, Scope};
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

async fn write_runs(
    transaction: &Transaction<'_>,
    tenant: &str,
    write: &RunChange,
) -> Result<(), StoreError> {
    let change = write.change();
    if let Some(queue) = &change.queue {
        put_queue(transaction, tenant, write, queue).await?;
    }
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
    let (installation, agent) = (key.installation.as_str(), key.agent.as_str());
    let (lane, last) = (lane(&key.home), signed(queue.last)?);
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
        let sql = "UPDATE byok.runs SET queued_at = $3, wake = $4, body = $5
                   WHERE tenant = $1 AND id = $2";
        return one(transaction, sql, &[&tenant, &id, &queued_at, &wake, &body]).await;
    };
    let key = run.submission().queue_key();
    let (installation, agent) = (key.installation.as_str(), key.agent.as_str());
    let lane = lane(&key.home);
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
    if lock_registered(transaction, tenant, installation).await? {
        Ok(())
    } else {
        Err(StoreError::NotRegistered)
    }
}

async fn put_row(
    transaction: &Transaction<'_>,
    tenant: &str,
    row: &RowChange,
) -> Result<(), StoreError> {
    let RowChange {
        area, key, body, ..
    } = row;
    match row.expected {
        None => {
            let sql = "INSERT INTO byok.extension_rows (tenant, area, key, revision, body)
                       VALUES ($1, $2, $3, 1, $4) ON CONFLICT DO NOTHING";
            one(transaction, sql, &[&tenant, area, key, body]).await
        }
        Some(expected) => {
            let sql = "UPDATE byok.extension_rows SET revision = revision + 1, body = $4
                       WHERE tenant = $1 AND area = $2 AND key = $3 AND revision = $5";
            let expected = signed(expected)?;
            one(transaction, sql, &[&tenant, area, key, body, &expected]).await
        }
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
        let (installation, agent) = (key.installation.as_str(), key.agent.as_str());
        let values: Values<'_> = &[&tenant.as_str(), &installation, &agent, &lane(&key.home)];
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
        let (installation, agent) = (key.installation.as_str(), key.agent.as_str());
        let values: Values<'_> = &[&tenant, &installation, &agent, &lane(&key.home)];
        // A run is created together with its queue.
        let statement = transaction.prepare_cached(QUEUE).await?;
        let queue = to_queue(&transaction.query_one(&statement, values).await?)?;
        let next = first(&transaction, NEXT, values).await?;
        let attempt = match attempt.cloned().or_else(|| run.attempt()) {
            Some(id) => first(&transaction, ATTEMPT, &[&tenant, &id.as_str()]).await?,
            None => None,
        };
        Ok(Some(Scope {
            run,
            queue,
            attempt: attempt.as_ref().map(to_attempt).transpose()?,
            next: next.as_ref().map(to_run).transpose()?,
        }))
    }

    async fn commit_runs(&self, tenant: &TenantId, commit: Commit) -> Result<(), StoreError> {
        let mut client = self.client().await?;
        let transaction = begin(&mut client).await?;
        for change in commit.runs() {
            write_runs(&transaction, tenant.as_str(), change).await?;
        }
        for row in commit.rows() {
            put_row(&transaction, tenant.as_str(), row).await?;
        }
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
        transaction.commit().await?;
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
        row.map(|row| {
            Ok(Versioned {
                revision: unsigned(&row, "revision")?,
                value: row.try_get("body")?,
            })
        })
        .transpose()
    }

    async fn due(&self, now: u64, after: Option<&Due>, limit: u32) -> Result<Vec<Due>, StoreError> {
        let (at, tenant, run) = match after {
            Some(due) => (signed(due.at)?, due.tenant.as_str(), due.run.as_str()),
            None => (-1, "", ""),
        };
        let sql = "SELECT wake, tenant, id FROM byok.runs
                   WHERE wake <= $1 AND (wake, tenant, id) > ($2, $3, $4)
                   ORDER BY wake, tenant, id LIMIT $5";
        let (now, limit) = (signed(now)?, i64::from(limit));
        let rows = self.rows(sql, &[&now, &at, &tenant, &run, &limit]).await?;
        rows.iter()
            .map(|row| {
                Ok(Due {
                    at: unsigned(row, "wake")?,
                    tenant: TenantId::new(row.try_get::<_, String>("tenant")?).map_err(backend)?,
                    run: RunId::new(row.try_get::<_, String>("id")?).map_err(backend)?,
                })
            })
            .collect()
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
