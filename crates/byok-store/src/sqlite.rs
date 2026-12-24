mod actions;
mod devices;
mod runs;

use crate::adapter::{Listeners, backend};
use crate::{AttemptStore, Change, Delivery, Mail, StoreError, Versioned};
use async_trait::async_trait;
use byok_kernel::attempt::{Attempt, Message};
use byok_kernel::{AttemptId, InstallationId, TenantId};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::fs::OpenOptions;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

/// What a file of this crate holds. Every kind of file has an owner id of its own.
pub(crate) struct Format {
    /// SQLite stores it in the file header, as `application_id`.
    pub owner: i64,
    pub version: i64,
    pub schema: &'static str,
}

/// The file of the coordinator. This schema lists all its tables, also those that other modules read
/// and write. A change of it raises the version.
const STORE: Format = Format {
    // "byok" in ASCII.
    owner: 0x6279_6f6b,
    version: 8,
    schema: "
CREATE TABLE attempts (
    tenant   TEXT    NOT NULL,
    id       TEXT    NOT NULL,
    revision INTEGER NOT NULL,
    body     TEXT    NOT NULL,
    PRIMARY KEY (tenant, id)
) STRICT, WITHOUT ROWID;
CREATE TABLE mailbox (
    tenant       TEXT    NOT NULL,
    installation TEXT    NOT NULL,
    seq          INTEGER NOT NULL,
    attempt      TEXT,
    body         TEXT    NOT NULL,
    PRIMARY KEY (tenant, installation, seq)
) STRICT, WITHOUT ROWID;
CREATE INDEX messages_of_attempts ON mailbox (tenant, attempt);
CREATE TABLE runs (
    tenant       TEXT    NOT NULL,
    id           TEXT    NOT NULL,
    installation TEXT    NOT NULL,
    agent        TEXT    NOT NULL,
    lane         TEXT    NOT NULL,
    queued_at    INTEGER,
    wake         INTEGER,
    ended        INTEGER,
    body         TEXT    NOT NULL,
    PRIMARY KEY (tenant, id)
) STRICT, WITHOUT ROWID;
CREATE UNIQUE INDEX queued_runs ON runs (tenant, installation, agent, lane, queued_at)
    WHERE queued_at IS NOT NULL;
CREATE INDEX waking_runs ON runs (wake, tenant, id) WHERE wake IS NOT NULL;
CREATE INDEX ended_runs ON runs (ended, tenant, id) WHERE ended IS NOT NULL;
CREATE TABLE requests (
    tenant TEXT NOT NULL,
    run    TEXT NOT NULL,
    body   TEXT NOT NULL,
    PRIMARY KEY (tenant, run)
) STRICT, WITHOUT ROWID;
CREATE TABLE queues (
    tenant       TEXT    NOT NULL,
    installation TEXT    NOT NULL,
    agent        TEXT    NOT NULL,
    lane         TEXT    NOT NULL,
    revision     INTEGER NOT NULL,
    last         INTEGER NOT NULL,
    holder       TEXT,
    PRIMARY KEY (tenant, installation, agent, lane)
) STRICT, WITHOUT ROWID;
CREATE INDEX held_queues ON queues (tenant, installation) WHERE holder IS NOT NULL;
CREATE TABLE extension_rows (
    tenant   TEXT    NOT NULL,
    area     TEXT    NOT NULL,
    key      TEXT    NOT NULL,
    revision INTEGER NOT NULL,
    wake     INTEGER,
    body     TEXT    NOT NULL,
    PRIMARY KEY (tenant, area, key)
) STRICT, WITHOUT ROWID;
CREATE INDEX waking_rows ON extension_rows (area, wake, tenant, key) WHERE wake IS NOT NULL;
CREATE TABLE extension_places (
    tenant TEXT    NOT NULL,
    area   TEXT    NOT NULL,
    name   TEXT    NOT NULL,
    grp    TEXT    NOT NULL,
    at     INTEGER NOT NULL,
    key    TEXT    NOT NULL,
    PRIMARY KEY (tenant, area, name, grp, at, key)
) STRICT, WITHOUT ROWID;
CREATE INDEX places_of_rows ON extension_places (tenant, area, key);
CREATE TABLE streams (
    tenant       TEXT    NOT NULL,
    installation TEXT    NOT NULL,
    last_seq     INTEGER NOT NULL,
    PRIMARY KEY (tenant, installation)
) STRICT, WITHOUT ROWID;
CREATE TABLE devices (
    installation TEXT NOT NULL PRIMARY KEY,
    tenant       TEXT NOT NULL,
    product      TEXT NOT NULL,
    name         TEXT NOT NULL,
    public_key   TEXT NOT NULL,
    machine      TEXT,
    revoked      TEXT
) STRICT, WITHOUT ROWID;
CREATE UNIQUE INDEX current_devices ON devices (tenant, product, machine)
    WHERE machine IS NOT NULL AND revoked IS NULL;
CREATE INDEX revoked_devices ON devices (installation) WHERE revoked IS NOT NULL;
CREATE TABLE pairing_codes (
    id         TEXT    NOT NULL PRIMARY KEY,
    secret     BLOB    NOT NULL,
    tenant     TEXT    NOT NULL,
    product    TEXT    NOT NULL,
    tries      INTEGER NOT NULL,
    used_by    TEXT,
    expires_at INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
CREATE INDEX expiring_codes ON pairing_codes (expires_at);
CREATE TABLE tokens (
    hash         BLOB    NOT NULL PRIMARY KEY,
    installation TEXT    NOT NULL,
    expires_at   INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
CREATE INDEX device_tokens ON tokens (installation);
CREATE INDEX expiring_tokens ON tokens (expires_at);
CREATE TABLE nonces (
    installation TEXT    NOT NULL,
    nonce        TEXT    NOT NULL,
    expires_at   INTEGER NOT NULL,
    PRIMARY KEY (installation, nonce)
) STRICT, WITHOUT ROWID;
CREATE INDEX expiring_nonces ON nonces (expires_at);
CREATE TABLE actions (
    tenant   TEXT    NOT NULL,
    key      TEXT    NOT NULL,
    revision INTEGER NOT NULL,
    wake     INTEGER,
    body     TEXT    NOT NULL,
    PRIMARY KEY (tenant, key)
) STRICT, WITHOUT ROWID;
CREATE INDEX waking_actions ON actions (wake, tenant, key) WHERE wake IS NOT NULL;
",
};

/// One file, one writer connection.
#[derive(Clone, Debug)]
pub(crate) struct Database {
    pub connection: Arc<Mutex<Connection>>,
}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        backend(error)
    }
}

/// Creates a missing file that only its user can read, before SQLite creates one that follows the
/// umask. It does not open one that exists: closing it again would release the locks that another
/// connection of this process has on it.
fn create(path: &Path) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    match options.open(path) {
        Err(error) if error.kind() != io::ErrorKind::AlreadyExists => Err(error),
        _ => Ok(()),
    }
}

/// Takes the rights of everybody else away from a file of this crate, and from the two that SQLite
/// keeps next to it. It gives new ones the rights of the first.
fn close_to_others(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // SQLite follows links before it names the other two.
        let path = path.canonicalize()?.into_os_string();
        for suffix in ["", "-wal", "-shm"] {
            let mut file = path.clone();
            file.push(suffix);
            match std::fs::metadata(&file) {
                Ok(found) if found.permissions().mode() & 0o077 != 0 => {
                    std::fs::set_permissions(&file, PermissionsExt::from_mode(0o600))?;
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

impl Database {
    /// Opens or creates a file. One with another format or another owner is refused before anything
    /// is written to it.
    ///
    /// On Unix only the user of the file can read it. An older one with wider rights loses them
    /// rather than being refused: the content is the user's own, and a refusal would stop the device
    /// without protecting more. On Windows the file has the rights of its directory, which the
    /// caller chooses.
    pub fn open(path: &Path, format: &Format) -> Result<Self, StoreError> {
        let &Format {
            owner,
            version,
            schema,
        } = format;
        create(path).map_err(backend)?;
        let mut connection = Connection::open(path)?;
        connection.busy_timeout(Duration::from_secs(5))?;
        // On macOS a plain fsync leaves data in the drive cache. These two settings belong to the
        // connection and change nothing in the file, so they also cover the creation below.
        connection.pragma_update(None, "synchronous", "FULL")?;
        connection.pragma_update(None, "fullfsync", true)?;

        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let pragma =
            |name: &str| transaction.pragma_query_value(None, name, |row| row.get::<_, i64>(0));
        let tables: i64 =
            transaction.query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))?;
        match (tables, pragma("application_id")?, pragma("user_version")?) {
            (0, 0, 0) => {
                transaction.execute_batch(schema)?;
                transaction.pragma_update(None, "application_id", owner)?;
                transaction.pragma_update(None, "user_version", version)?;
            }
            (_, by, found) if by == owner && found == version => {}
            (_, by, found) if by == owner => {
                return Err(StoreError::Format {
                    found,
                    expected: version,
                });
            }
            _ => return Err(StoreError::Foreign),
        }
        transaction.commit()?;
        // Only now it is known to be a file of this crate.
        close_to_others(path).map_err(backend)?;

        connection.pragma_update(None, "journal_mode", "WAL")?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
        })
    }

    pub async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Connection) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            // A panic cannot leave a half-written state: the open transaction rolls back on drop.
            let mut connection = connection.lock().unwrap_or_else(PoisonError::into_inner);
            work(&mut connection)
        })
        .await
        .map_err(backend)?
    }
}

/// The embedded store of a coordinator. Its clones hear each other, see
/// [`RunStore::listen`](crate::runs::RunStore::listen).
#[derive(Clone, Debug)]
pub struct SqliteStore {
    pub(crate) database: Database,
    news: Listeners,
}

impl SqliteStore {
    /// Opens or creates a store. A file with another format or another owner is refused before
    /// anything is written to it.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        Ok(Self {
            database: Database::open(path, &STORE)?,
            news: Listeners::new(),
        })
    }
}

fn read_attempt(
    connection: &Connection,
    tenant: &TenantId,
    id: &AttemptId,
) -> Result<Option<Versioned<Attempt>>, StoreError> {
    let row: Option<(u64, String)> = connection
        .prepare_cached("SELECT revision, body FROM attempts WHERE tenant = ?1 AND id = ?2")?
        .query_row(params![tenant.as_str(), id.as_str()], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?;
    row.map(|(revision, body)| {
        Ok(Versioned {
            revision,
            value: serde_json::from_str(&body)?,
        })
    })
    .transpose()
}

fn write(connection: &mut Connection, tenant: &str, change: &Change) -> Result<(), StoreError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let attempt = change.attempt();
    put_attempt(&transaction, tenant, attempt, change.expected())?;
    let installation = attempt.installation();
    deliver(&transaction, tenant, installation, change.messages())?;
    transaction.commit()?;
    Ok(())
}

fn put_attempt(
    transaction: &Transaction<'_>,
    tenant: &str,
    attempt: &Attempt,
    expected: Option<u64>,
) -> Result<(), StoreError> {
    let body = serde_json::to_string(attempt)?;
    let changed = match expected {
        None => transaction.execute(
            "INSERT INTO attempts (tenant, id, revision, body) VALUES (?1, ?2, 1, ?3)
             ON CONFLICT DO NOTHING",
            params![tenant, attempt.id().as_str(), body],
        )?,
        Some(expected) => transaction.execute(
            "UPDATE attempts SET revision = revision + 1, body = ?3
             WHERE tenant = ?1 AND id = ?2 AND revision = ?4",
            params![tenant, attempt.id().as_str(), body, expected],
        )?,
    };
    if changed != 1 {
        return Err(StoreError::Conflict);
    }
    Ok(())
}

fn deliver(
    transaction: &Transaction<'_>,
    tenant: &str,
    installation: &InstallationId,
    messages: &[Message],
) -> Result<(), StoreError> {
    messages.iter().try_for_each(|message| {
        let mail = Mail::Attempt(message.clone());
        post(transaction, tenant, installation, &mail)
    })
}

fn post(
    transaction: &Transaction<'_>,
    tenant: &str,
    installation: &InstallationId,
    mail: &Mail,
) -> Result<(), StoreError> {
    let installation = installation.as_str();
    let seq: u64 = transaction.query_row(
        "INSERT INTO streams (tenant, installation, last_seq) VALUES (?1, ?2, 1)
         ON CONFLICT (tenant, installation) DO UPDATE SET last_seq = last_seq + 1
         RETURNING last_seq",
        params![tenant, installation],
        |row| row.get(0),
    )?;
    let attempt = mail.attempt().map(AttemptId::as_str);
    transaction.execute(
        "INSERT INTO mailbox (tenant, installation, seq, attempt, body)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            tenant,
            installation,
            seq,
            attempt,
            serde_json::to_string(mail)?
        ],
    )?;
    Ok(())
}

#[async_trait]
impl AttemptStore for SqliteStore {
    async fn load(
        &self,
        tenant: &TenantId,
        id: &AttemptId,
    ) -> Result<Option<Versioned<Attempt>>, StoreError> {
        let (tenant, id) = (tenant.clone(), id.clone());
        self.database
            .run(move |connection| read_attempt(connection, &tenant, &id))
            .await
    }

    async fn commit(&self, tenant: &TenantId, change: Change) -> Result<(), StoreError> {
        let (tenant, news) = (tenant.clone(), self.news.clone());
        self.database
            .run(move |connection| {
                write(connection, tenant.as_str(), &change)?;
                if !change.messages().is_empty() {
                    news.tell(&tenant, change.attempt().installation());
                }
                Ok(())
            })
            .await
    }

    async fn deliveries(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        after: u64,
        limit: u32,
    ) -> Result<Vec<Delivery>, StoreError> {
        let (tenant, installation) = (tenant.clone(), installation.clone());
        self.database
            .run(move |connection| {
                let mut statement = connection.prepare_cached(
                    "SELECT seq, body FROM mailbox
                 WHERE tenant = ?1 AND installation = ?2 AND seq > ?3 ORDER BY seq LIMIT ?4",
                )?;
                let rows = statement.query_map(
                    params![tenant.as_str(), installation.as_str(), after, limit],
                    |row| Ok((row.get::<_, u64>(0)?, row.get::<_, String>(1)?)),
                )?;
                rows.map(|row| {
                    let (seq, body) = row?;
                    Ok(Delivery {
                        seq,
                        mail: serde_json::from_str(&body)?,
                    })
                })
                .collect()
            })
            .await
    }

    async fn last_seq(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<u64, StoreError> {
        let (tenant, installation) = (tenant.clone(), installation.clone());
        self.database
            .run(move |connection| {
                let sql = "SELECT last_seq FROM streams WHERE tenant = ?1 AND installation = ?2";
                let mut statement = connection.prepare_cached(sql)?;
                let names = [tenant.as_str(), installation.as_str()];
                let last = statement.query_row(names, |row| row.get(0)).optional()?;
                Ok(last.unwrap_or(0))
            })
            .await
    }
}
