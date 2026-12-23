mod actions;
mod devices;
mod news;
mod runs;
mod schema;

use crate::adapter::{Listeners, backend};
use crate::{AttemptStore, Change, Delivery, Mail, StoreError, Versioned};
use async_trait::async_trait;
use byok_kernel::attempt::{Attempt, Message};
use byok_kernel::{AttemptId, InstallationId, TenantId};
use bytes::BytesMut;
use deadpool_postgres::{
    ClientWrapper, GenericClient, Hook, HookError, Manager, Object, Pool, PoolError, Transaction,
};
use std::error::Error;
use std::fmt;
use tokio_postgres::config::SslMode;
use tokio_postgres::error::{DbError, Severity, SqlState};
use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};
use tokio_postgres::types::{Format, IsNull, ToSql, Type, to_sql_checked};
use tokio_postgres::{Config, IsolationLevel, Row, Socket};

type Values<'a> = &'a [&'a (dyn ToSql + Sync)];

/// A parameter. `tokio-postgres` prints all of them at the log level "debug", and they hold what
/// users wrote and the hashes of secrets.
struct Hidden<'a>(&'a (dyn ToSql + Sync));

impl fmt::Debug for Hidden<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("_")
    }
}

impl ToSql for Hidden<'_> {
    fn to_sql(
        &self,
        kind: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        self.0.to_sql_checked(kind, out)
    }

    /// The value itself checks its type.
    fn accepts(_: &Type) -> bool {
        true
    }

    fn encode_format(&self, kind: &Type) -> Format {
        self.0.encode_format(kind)
    }

    to_sql_checked!();
}

/// What every connection sets. Each query has an index, but a connection keeps the plan that it made
/// while a table was small, and reads the table as a whole when it has grown. A server may be set up to forget the last commits in a
/// crash, which would lose messages that were acknowledged; stronger settings stay.
const SESSION: &str = "
SET enable_seqscan = off;
SELECT set_config('synchronous_commit', 'on', false)
WHERE current_setting('synchronous_commit') = 'off';
";

/// The store of a coordinator that several processes share. Its tables are in the schema `byok`.
///
/// Every transaction is READ COMMITTED and takes its locks in this order: queues with their runs
/// and attempts, devices, actions, rows of other aggregates by their keys, streams. A stream stays locked until the
/// commit, so messages become visible in the order of their numbers. When two transactions still
/// wait for each other, Postgres ends one of them, which is a [`StoreError::Conflict`].
#[derive(Clone)]
pub struct PostgresStore {
    pool: Pool,
    news: Listeners,
    following: news::Following,
}

impl fmt::Debug for PostgresStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let status = self.pool.status();
        f.debug_struct("PostgresStore")
            .field("status", &status)
            .finish_non_exhaustive()
    }
}

impl From<tokio_postgres::Error> for StoreError {
    fn from(error: tokio_postgres::Error) -> Self {
        if error.code() == Some(&SqlState::T_R_DEADLOCK_DETECTED) {
            Self::Conflict
        } else {
            backend(error)
        }
    }
}

impl From<PoolError> for StoreError {
    fn from(error: PoolError) -> Self {
        backend(error)
    }
}

/// Postgres has no unsigned numbers.
fn signed(number: u64) -> Result<i64, StoreError> {
    i64::try_from(number).map_err(backend)
}

fn unsigned(row: &Row, column: &str) -> Result<u64, StoreError> {
    u64::try_from(row.try_get::<_, i64>(column)?).map_err(backend)
}

async fn one(
    transaction: &Transaction<'_>,
    sql: &str,
    values: Values<'_>,
) -> Result<(), StoreError> {
    if execute(transaction, sql, values).await? == 1 {
        Ok(())
    } else {
        Err(StoreError::Conflict)
    }
}

async fn execute(
    transaction: &Transaction<'_>,
    sql: &str,
    values: Values<'_>,
) -> Result<u64, StoreError> {
    let statement = transaction.prepare_cached(sql).await?;
    let hidden: Vec<_> = values.iter().map(|value| Hidden(*value)).collect();
    let values: Vec<_> = hidden.iter().map(|value| value as _).collect();
    Ok(transaction.execute(&statement, &values).await?)
}

async fn query(
    client: &impl GenericClient,
    sql: &str,
    values: Values<'_>,
) -> Result<Vec<Row>, StoreError> {
    let statement = client.prepare_cached(sql).await?;
    let hidden: Vec<_> = values.iter().map(|value| Hidden(*value)).collect();
    let values: Vec<_> = hidden.iter().map(|value| value as _).collect();
    Ok(client.query(&statement, &values).await?)
}

async fn first(
    transaction: &Transaction<'_>,
    sql: &str,
    values: Values<'_>,
) -> Result<Option<Row>, StoreError> {
    Ok(query(transaction, sql, values).await?.into_iter().next())
}

/// Only an answer of the server tells that nothing was written.
async fn commit(transaction: Transaction<'_>) -> Result<(), StoreError> {
    transaction.commit().await.map_err(|error| {
        let answer = error.as_db_error().and_then(DbError::parsed_severity);
        if answer == Some(Severity::Error) {
            error.into()
        } else {
            StoreError::Uncertain(Box::new(error))
        }
    })
}

async fn begin(client: &mut ClientWrapper) -> Result<Transaction<'_>, StoreError> {
    let transaction = client
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted);
    Ok(transaction.start().await?)
}

impl PostgresStore {
    /// Connects to the database of `url`, and creates the schema `byok` when it is missing. A
    /// schema with another format or another owner is refused and stays unchanged.
    ///
    /// The URL must say `sslmode=require` or `sslmode=disable`. With `require`, `tls` has to check
    /// the certificate of the server, as `tokio-postgres-rustls` does. `disable` is for a server on
    /// the same machine. The mode `prefer` is refused, also when it is only the default: a server
    /// that says that it has no TLS would get the password and the data in the clear.
    ///
    /// The store keeps at most `connections` open, and one more that tells the commits to other
    /// processes and hears of theirs. They cannot go through a proxy that gives each transaction another session.
    pub async fn connect<T>(url: &str, tls: T, connections: usize) -> Result<Self, StoreError>
    where
        T: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
        T::Stream: Send + Sync,
        T::TlsConnect: Send + Sync,
        <T::TlsConnect as TlsConnect<Socket>>::Future: Send,
    {
        // The error of the parser can hold parts of the URL, and so the password.
        let config: Config = url
            .parse()
            .map_err(|_| StoreError::Backend("the URL of the database is not valid".into()))?;
        if !matches!(config.get_ssl_mode(), SslMode::Require | SslMode::Disable) {
            let why = "the URL of the database must say sslmode=require or sslmode=disable";
            return Err(StoreError::Backend(why.into()));
        }
        let setup = Hook::async_fn(|client: &mut ClientWrapper, _| {
            Box::pin(async move {
                let done = client.batch_execute(SESSION).await;
                done.map_err(HookError::Backend)
            })
        });
        let pool = Pool::builder(Manager::new(config.clone(), tls.clone()))
            .max_size(connections)
            .post_create(setup)
            .build()
            .map_err(backend)?;
        let mut client = pool.get().await?;
        schema::prepare(&mut client).await?;
        drop(client);
        let news = Listeners::new();
        Ok(Self {
            pool,
            following: news::follow(config, tls, news.clone()).await?,
            news,
        })
    }

    async fn client(&self) -> Result<Object, StoreError> {
        Ok(self.pool.get().await?)
    }

    /// Commits a change that [`RunStore::listen_tenant`](crate::runs::RunStore::listen_tenant) tells.
    async fn commit_change(
        &self,
        tenant: &TenantId,
        transaction: Transaction<'_>,
    ) -> Result<(), StoreError> {
        let done = commit(transaction).await;
        if matches!(done, Ok(()) | Err(StoreError::Uncertain(_))) {
            self.news.tell_tenant(tenant);
            self.following.tell_others(tenant);
        }
        done
    }

    async fn rows(&self, sql: &str, values: Values<'_>) -> Result<Vec<Row>, StoreError> {
        query(&self.client().await?, sql, values).await
    }

    async fn row(&self, sql: &str, values: Values<'_>) -> Result<Option<Row>, StoreError> {
        Ok(self.rows(sql, values).await?.into_iter().next())
    }
}

fn to_body(row: &Row) -> Result<Versioned<String>, StoreError> {
    Ok(Versioned {
        revision: unsigned(row, "revision")?,
        value: row.try_get("body")?,
    })
}

const ATTEMPT: &str = "SELECT revision, body FROM byok.attempts WHERE tenant = $1 AND id = $2";

fn to_attempt(row: &Row) -> Result<Versioned<Attempt>, StoreError> {
    Ok(Versioned {
        revision: unsigned(row, "revision")?,
        value: serde_json::from_str(row.try_get("body")?)?,
    })
}

async fn put_attempt(
    transaction: &Transaction<'_>,
    tenant: &str,
    attempt: &Attempt,
    expected: Option<u64>,
) -> Result<(), StoreError> {
    let (id, body) = (attempt.id().as_str(), serde_json::to_string(attempt)?);
    match expected {
        None => {
            let sql = "INSERT INTO byok.attempts (tenant, id, revision, body)
                       VALUES ($1, $2, 1, $3) ON CONFLICT DO NOTHING";
            one(transaction, sql, &[&tenant, &id, &body]).await
        }
        Some(expected) => {
            let sql = "UPDATE byok.attempts SET revision = revision + 1, body = $3
                       WHERE tenant = $1 AND id = $2 AND revision = $4";
            let expected = signed(expected)?;
            one(transaction, sql, &[&tenant, &id, &body, &expected]).await
        }
    }
}

/// It locks the stream until the commit. A transaction calls it after everything else.
async fn deliver(
    transaction: &Transaction<'_>,
    tenant: &str,
    installation: &InstallationId,
    messages: &[Message],
) -> Result<(), StoreError> {
    for message in messages {
        let mail = Mail::Attempt(message.clone());
        post(transaction, tenant, installation, &mail).await?;
    }
    Ok(())
}

/// See [`deliver`].
async fn post(
    transaction: &Transaction<'_>,
    tenant: &str,
    installation: &InstallationId,
    mail: &Mail,
) -> Result<(), StoreError> {
    let sql = "WITH stream AS (
                   INSERT INTO byok.streams AS stream (tenant, installation, last_seq)
                   VALUES ($1, $2, 1)
                   ON CONFLICT (tenant, installation)
                   DO UPDATE SET last_seq = stream.last_seq + 1
                   RETURNING last_seq
               )
               INSERT INTO byok.mailbox (tenant, installation, seq, attempt, body)
               SELECT $1, $2, last_seq, $3, $4 FROM stream
               RETURNING pg_notify('byok', json_build_array(tenant, installation)::text)";
    let attempt = mail.attempt().map(AttemptId::as_str);
    let (installation, body) = (installation.as_str(), serde_json::to_string(mail)?);
    let values: Values<'_> = &[&tenant, &installation, &attempt, &body];
    one(transaction, sql, values).await
}

#[async_trait]
impl AttemptStore for PostgresStore {
    async fn load(
        &self,
        tenant: &TenantId,
        id: &AttemptId,
    ) -> Result<Option<Versioned<Attempt>>, StoreError> {
        let row = self.row(ATTEMPT, &[&tenant.as_str(), &id.as_str()]).await?;
        row.as_ref().map(to_attempt).transpose()
    }

    async fn commit(&self, tenant: &TenantId, change: Change) -> Result<(), StoreError> {
        let (attempt, messages) = (change.attempt(), change.messages());
        let mut client = self.client().await?;
        let transaction = begin(&mut client).await?;
        put_attempt(&transaction, tenant.as_str(), attempt, change.expected()).await?;
        let installation = attempt.installation();
        deliver(&transaction, tenant.as_str(), installation, messages).await?;
        commit(transaction).await?;
        if !messages.is_empty() {
            self.news.tell(tenant, installation);
        }
        Ok(())
    }

    async fn deliveries(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        after: u64,
        limit: u32,
    ) -> Result<Vec<Delivery>, StoreError> {
        let sql = "SELECT seq, body FROM byok.mailbox
                   WHERE tenant = $1 AND installation = $2 AND seq > $3 ORDER BY seq LIMIT $4";
        let (after, limit) = (signed(after)?, i64::from(limit));
        let rows = self
            .rows(
                sql,
                &[&tenant.as_str(), &installation.as_str(), &after, &limit],
            )
            .await?;
        rows.iter()
            .map(|row| {
                Ok(Delivery {
                    seq: unsigned(row, "seq")?,
                    mail: serde_json::from_str(row.try_get("body")?)?,
                })
            })
            .collect()
    }

    async fn last_seq(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<u64, StoreError> {
        let sql = "SELECT last_seq FROM byok.streams WHERE tenant = $1 AND installation = $2";
        let names: Values<'_> = &[&tenant.as_str(), &installation.as_str()];
        let row = self.row(sql, names).await?;
        row.map_or(Ok(0), |row| unsigned(&row, "last_seq"))
    }
}
