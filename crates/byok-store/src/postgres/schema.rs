use super::{begin, commit};
use crate::StoreError;
use deadpool_postgres::ClientWrapper;

/// The format of [`SCHEMA`]. A change of it raises the version.
const VERSION: i64 = 2;

/// All tables of the coordinator, the same as in the SQLite file. Ids compare by their bytes, like
/// in Rust, whatever the language of the database is.
const SCHEMA: &str = r#"
CREATE TABLE byok.format (version BIGINT NOT NULL);
CREATE TABLE byok.attempts (
    tenant   TEXT COLLATE "C" NOT NULL,
    id       TEXT COLLATE "C" NOT NULL,
    revision BIGINT NOT NULL,
    body     TEXT NOT NULL,
    PRIMARY KEY (tenant, id)
);
CREATE TABLE byok.mailbox (
    tenant       TEXT COLLATE "C" NOT NULL,
    installation TEXT COLLATE "C" NOT NULL,
    seq          BIGINT NOT NULL,
    attempt      TEXT COLLATE "C" NOT NULL,
    body         TEXT NOT NULL,
    PRIMARY KEY (tenant, installation, seq)
);
CREATE INDEX messages_of_attempts ON byok.mailbox (tenant, attempt);
CREATE TABLE byok.runs (
    tenant       TEXT COLLATE "C" NOT NULL,
    id           TEXT COLLATE "C" NOT NULL,
    installation TEXT COLLATE "C" NOT NULL,
    agent        TEXT COLLATE "C" NOT NULL,
    lane         TEXT COLLATE "C" NOT NULL,
    queued_at    BIGINT,
    wake         BIGINT,
    ended        BIGINT,
    body         TEXT NOT NULL,
    PRIMARY KEY (tenant, id)
);
CREATE UNIQUE INDEX queued_runs ON byok.runs (tenant, installation, agent, lane, queued_at)
    WHERE queued_at IS NOT NULL;
CREATE INDEX waking_runs ON byok.runs (wake, tenant, id) WHERE wake IS NOT NULL;
CREATE INDEX ended_runs ON byok.runs (ended, tenant, id) WHERE ended IS NOT NULL;
CREATE TABLE byok.requests (
    tenant TEXT COLLATE "C" NOT NULL,
    run    TEXT COLLATE "C" NOT NULL,
    body   TEXT NOT NULL,
    PRIMARY KEY (tenant, run)
);
CREATE TABLE byok.queues (
    tenant       TEXT COLLATE "C" NOT NULL,
    installation TEXT COLLATE "C" NOT NULL,
    agent        TEXT COLLATE "C" NOT NULL,
    lane         TEXT COLLATE "C" NOT NULL,
    revision     BIGINT NOT NULL,
    last         BIGINT NOT NULL,
    holder       TEXT COLLATE "C",
    PRIMARY KEY (tenant, installation, agent, lane)
);
CREATE INDEX held_queues ON byok.queues (tenant, installation) WHERE holder IS NOT NULL;
CREATE TABLE byok.extension_rows (
    tenant   TEXT COLLATE "C" NOT NULL,
    area     TEXT COLLATE "C" NOT NULL,
    key      TEXT COLLATE "C" NOT NULL,
    revision BIGINT NOT NULL,
    wake     BIGINT,
    body     TEXT NOT NULL,
    PRIMARY KEY (tenant, area, key)
);
CREATE INDEX waking_rows ON byok.extension_rows (area, wake, tenant, key) WHERE wake IS NOT NULL;
CREATE TABLE byok.extension_places (
    tenant TEXT COLLATE "C" NOT NULL,
    area   TEXT COLLATE "C" NOT NULL,
    name   TEXT COLLATE "C" NOT NULL,
    grp    TEXT COLLATE "C" NOT NULL,
    at     BIGINT NOT NULL,
    key    TEXT COLLATE "C" NOT NULL,
    PRIMARY KEY (tenant, area, name, grp, at, key)
);
CREATE INDEX places_of_rows ON byok.extension_places (tenant, area, key);
CREATE TABLE byok.actions (
    tenant   TEXT COLLATE "C" NOT NULL,
    key      TEXT COLLATE "C" NOT NULL,
    revision BIGINT NOT NULL,
    wake     BIGINT,
    body     TEXT NOT NULL,
    PRIMARY KEY (tenant, key)
);
CREATE INDEX waking_actions ON byok.actions (wake, tenant, key) WHERE wake IS NOT NULL;
CREATE TABLE byok.streams (
    tenant       TEXT COLLATE "C" NOT NULL,
    installation TEXT COLLATE "C" NOT NULL,
    last_seq     BIGINT NOT NULL,
    PRIMARY KEY (tenant, installation)
);
CREATE TABLE byok.devices (
    installation TEXT COLLATE "C" NOT NULL PRIMARY KEY,
    tenant       TEXT COLLATE "C" NOT NULL,
    product      TEXT COLLATE "C" NOT NULL,
    name         TEXT NOT NULL,
    public_key   TEXT NOT NULL,
    machine      TEXT COLLATE "C",
    revoked      TEXT
);
CREATE UNIQUE INDEX current_devices ON byok.devices (tenant, product, machine)
    WHERE machine IS NOT NULL AND revoked IS NULL;
CREATE INDEX revoked_devices ON byok.devices (installation) WHERE revoked IS NOT NULL;
CREATE TABLE byok.pairing_codes (
    id         TEXT COLLATE "C" NOT NULL PRIMARY KEY,
    secret     BYTEA NOT NULL,
    tenant     TEXT COLLATE "C" NOT NULL,
    product    TEXT COLLATE "C" NOT NULL,
    tries      BIGINT NOT NULL,
    used_by    TEXT COLLATE "C",
    expires_at BIGINT NOT NULL
);
CREATE INDEX expiring_codes ON byok.pairing_codes (expires_at);
CREATE TABLE byok.tokens (
    hash         BYTEA NOT NULL PRIMARY KEY,
    installation TEXT COLLATE "C" NOT NULL,
    expires_at   BIGINT NOT NULL
);
CREATE INDEX device_tokens ON byok.tokens (installation);
CREATE INDEX expiring_tokens ON byok.tokens (expires_at);
CREATE TABLE byok.nonces (
    installation TEXT COLLATE "C" NOT NULL,
    nonce        TEXT COLLATE "C" NOT NULL,
    expires_at   BIGINT NOT NULL,
    PRIMARY KEY (installation, nonce)
);
CREATE INDEX expiring_nonces ON byok.nonces (expires_at);
"#;

/// Creates the tables, or checks that they have the format of this build. The user of the database
/// may lack the right to create schemas, so an empty one that somebody made for it is as good.
pub(super) async fn prepare(client: &mut ClientWrapper) -> Result<(), StoreError> {
    let transaction = begin(client).await?;
    // Two processes that start together would both find nothing. The number spells "byok".
    transaction
        .execute("SELECT pg_advisory_xact_lock(1652125547)", &[])
        .await?;
    let found = transaction
        .query_one(
            "SELECT to_regnamespace('byok') IS NOT NULL AS exists,
                    to_regclass('byok.format') IS NOT NULL AS ours,
                    EXISTS (SELECT 1 FROM pg_class
                            WHERE relnamespace = to_regnamespace('byok')) AS filled",
            &[],
        )
        .await?;
    if found.try_get("ours")? {
        let sql = "SELECT version FROM byok.format";
        let found = transaction.query_one(sql, &[]).await?.try_get(0)?;
        if found != VERSION {
            return Err(StoreError::Format {
                found,
                expected: VERSION,
            });
        }
        return Ok(());
    }
    if found.try_get("filled")? {
        return Err(StoreError::Foreign);
    }
    if !found.try_get::<_, bool>("exists")? {
        transaction.batch_execute("CREATE SCHEMA byok").await?;
    }
    transaction.batch_execute(SCHEMA).await?;
    transaction
        .execute("INSERT INTO byok.format (version) VALUES ($1)", &[&VERSION])
        .await?;
    commit(transaction).await
}
