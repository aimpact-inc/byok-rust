use crate::devices::{
    AccessToken, Device, DeviceStore, Enrolled, Enrollment, PairingCode, Revocation, SecretHash,
};
use crate::sqlite::{Database, Format};
use crate::{StoreError, sqlite::backend};
use async_trait::async_trait;
use byok_kernel::{InstallationId, TenantId};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params};
use std::path::Path;

const DEVICES: Format = Format {
    // "byoe" in ASCII.
    owner: 0x6279_6f65,
    version: 1,
    schema: "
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
CREATE TABLE used_proofs (
    installation TEXT    NOT NULL,
    request      TEXT    NOT NULL,
    expires_at   INTEGER NOT NULL,
    PRIMARY KEY (installation, request)
) STRICT, WITHOUT ROWID;
CREATE INDEX expiring_proofs ON used_proofs (expires_at);
",
};

/// The devices of a coordinator in a file of their own.
#[derive(Clone, Debug)]
pub struct SqliteDevices {
    database: Database,
}

impl SqliteDevices {
    /// Opens or creates a store. A file with another format or another owner is refused before
    /// anything is written to it.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        Ok(Self {
            database: Database::open(path, &DEVICES)?,
        })
    }
}

fn write(connection: &mut Connection) -> rusqlite::Result<Transaction<'_>> {
    connection.transaction_with_behavior(TransactionBehavior::Immediate)
}

fn tenant(text: String) -> Result<TenantId, StoreError> {
    TenantId::new(text).map_err(backend)
}

fn installation(text: String) -> Result<InstallationId, StoreError> {
    InstallationId::new(text).map_err(backend)
}

fn to_device(row: &Row<'_>) -> Result<Device, StoreError> {
    Ok(Device {
        tenant: tenant(row.get("tenant")?)?,
        product: row.get("product")?,
        installation: installation(row.get("installation")?)?,
        name: row.get("name")?,
        public_key: row.get("public_key")?,
        machine: row.get("machine")?,
    })
}

/// The one device that a query finds. The query excludes revoked ones.
fn one_device(
    connection: &Connection,
    sql: &str,
    values: impl rusqlite::Params,
) -> Result<Option<Device>, StoreError> {
    let mut statement = connection.prepare_cached(sql)?;
    let mut rows = statement.query(values)?;
    rows.next()?.map(to_device).transpose()
}

fn device_by_id(connection: &Connection, id: &str) -> Result<Option<Device>, StoreError> {
    let sql = "SELECT * FROM devices WHERE installation = ?1 AND revoked IS NULL";
    one_device(connection, sql, params![id])
}

fn put_token(
    transaction: &Transaction<'_>,
    id: &str,
    token: &AccessToken,
    now: u64,
) -> Result<(), StoreError> {
    transaction.execute("DELETE FROM tokens WHERE expires_at <= ?1", params![now])?;
    transaction.execute(
        "INSERT INTO tokens (hash, installation, expires_at) VALUES (?1, ?2, ?3)",
        params![token.hash.0, id, token.expires_at],
    )?;
    Ok(())
}

fn revoke(transaction: &Transaction<'_>, revocation: &Revocation) -> Result<bool, StoreError> {
    let id = revocation.installation.as_str();
    let found = transaction.execute(
        "UPDATE devices SET revoked = ?3 WHERE tenant = ?1 AND installation = ?2",
        params![revocation.tenant.as_str(), id, revocation.cause],
    )?;
    if found == 1 {
        for sql in [
            "DELETE FROM tokens WHERE installation = ?1",
            "DELETE FROM nonces WHERE installation = ?1",
            "DELETE FROM used_proofs WHERE installation = ?1",
        ] {
            transaction.execute(sql, params![id])?;
        }
    }
    Ok(found == 1)
}

fn enroll(
    connection: &mut Connection,
    enrollment: &Enrollment,
    now: u64,
) -> Result<Enrolled, StoreError> {
    struct Code {
        secret: SecretHash,
        tenant: String,
        product: String,
        used_by: Option<String>,
    }
    let transaction = write(connection)?;
    let code = transaction
        .query_row(
            "SELECT secret, tenant, product, used_by FROM pairing_codes
             WHERE id = ?1 AND expires_at > ?2 AND tries > 0",
            params![enrollment.code, now],
            |row| {
                Ok(Code {
                    secret: SecretHash(row.get("secret")?),
                    tenant: row.get("tenant")?,
                    product: row.get("product")?,
                    used_by: row.get("used_by")?,
                })
            },
        )
        .optional()?;
    let Some(code) = code else {
        return Ok(Enrolled::CodeRefused);
    };
    let count_try = || {
        transaction.execute(
            "UPDATE pairing_codes SET tries = tries - 1 WHERE id = ?1",
            [&enrollment.code],
        )
    };
    if code.secret != enrollment.secret {
        count_try()?;
        transaction.commit()?;
        return Ok(Enrolled::CodeRefused);
    }

    if let Some(used_by) = &code.used_by {
        let same = |device: &Device| {
            device.name == enrollment.name
                && device.public_key == enrollment.public_key
                && device.machine == enrollment.machine
        };
        let Some(device) = device_by_id(&transaction, used_by)?.filter(same) else {
            return Ok(Enrolled::CodeRefused);
        };
        put_token(&transaction, used_by, &enrollment.token, now)?;
        transaction.commit()?;
        return Ok(Enrolled::Registered {
            device,
            superseded: None,
        });
    }

    let device = Device {
        tenant: tenant(code.tenant)?,
        product: code.product,
        installation: enrollment.installation.clone(),
        name: enrollment.name.clone(),
        public_key: enrollment.public_key.clone(),
        machine: enrollment.machine.clone(),
    };
    let mut superseded = None;
    if let Some(machine) = &device.machine {
        let current = one_device(
            &transaction,
            "SELECT * FROM devices
             WHERE tenant = ?1 AND product = ?2 AND machine = ?3 AND revoked IS NULL",
            params![device.tenant.as_str(), device.product, machine],
        )?;
        let digest = current.as_ref().map(enrollment.digest);
        if digest != enrollment.expected {
            count_try()?;
            transaction.commit()?;
            return Ok(Enrolled::Outdated { current: digest });
        }
        superseded = current.map(|former| Revocation {
            tenant: former.tenant,
            installation: former.installation,
            cause: "device_superseded".into(),
        });
    }
    if let Some(former) = &superseded {
        revoke(&transaction, former)?;
    }
    let id = device.installation.as_str();
    transaction.execute(
        "INSERT INTO devices (installation, tenant, product, name, public_key, machine)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            id,
            device.tenant.as_str(),
            device.product,
            device.name,
            device.public_key,
            device.machine,
        ],
    )?;
    transaction.execute(
        "UPDATE pairing_codes SET used_by = ?2 WHERE id = ?1",
        params![enrollment.code, id],
    )?;
    put_token(&transaction, id, &enrollment.token, now)?;
    transaction.commit()?;
    Ok(Enrolled::Registered { device, superseded })
}

#[async_trait]
impl DeviceStore for SqliteDevices {
    async fn issue_code(&self, code: PairingCode, now: u64) -> Result<bool, StoreError> {
        let write = self.database.run(move |connection| {
            let transaction = write(connection)?;
            transaction.execute(
                "DELETE FROM pairing_codes WHERE expires_at <= ?1",
                params![now],
            )?;
            let added = transaction.execute(
                "INSERT INTO pairing_codes (id, secret, tenant, product, tries, expires_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT DO NOTHING",
                params![
                    code.id,
                    code.secret.0,
                    code.tenant.as_str(),
                    code.product,
                    code.tries,
                    code.expires_at,
                ],
            )?;
            transaction.commit()?;
            Ok(added == 1)
        });
        write.await
    }

    async fn enroll(&self, enrollment: Enrollment, now: u64) -> Result<Enrolled, StoreError> {
        self.database
            .run(move |connection| enroll(connection, &enrollment, now))
            .await
    }

    async fn device(&self, id: &InstallationId) -> Result<Option<Device>, StoreError> {
        let id = id.clone();
        self.database
            .run(move |connection| device_by_id(connection, id.as_str()))
            .await
    }

    async fn add_nonce(
        &self,
        id: &InstallationId,
        nonce: &str,
        expires_at: u64,
        now: u64,
    ) -> Result<(), StoreError> {
        let (id, nonce) = (id.clone(), nonce.to_owned());
        let write = self.database.run(move |connection| {
            let transaction = write(connection)?;
            transaction.execute("DELETE FROM nonces WHERE expires_at <= ?1", params![now])?;
            transaction.execute(
                "INSERT INTO nonces (installation, nonce, expires_at) VALUES (?1, ?2, ?3)",
                params![id.as_str(), nonce, expires_at],
            )?;
            transaction.commit()?;
            Ok(())
        });
        write.await
    }

    async fn redeem_nonce(
        &self,
        id: &InstallationId,
        nonce: &str,
        token: AccessToken,
        now: u64,
    ) -> Result<bool, StoreError> {
        let (id, nonce) = (id.clone(), nonce.to_owned());
        let write = self.database.run(move |connection| {
            let transaction = write(connection)?;
            // A challenge can race with a revocation, so the nonce alone proves nothing.
            if device_by_id(&transaction, id.as_str())?.is_none() {
                return Ok(false);
            }
            let removed = transaction.execute(
                "DELETE FROM nonces WHERE installation = ?1 AND nonce = ?2 AND expires_at > ?3",
                params![id.as_str(), nonce, now],
            )?;
            if removed == 1 {
                put_token(&transaction, id.as_str(), &token, now)?;
            }
            transaction.commit()?;
            Ok(removed == 1)
        });
        write.await
    }

    async fn token_holder(
        &self,
        token: &SecretHash,
        now: u64,
    ) -> Result<Option<Device>, StoreError> {
        let hash = token.0;
        let read = self.database.run(move |connection| {
            one_device(
                connection,
                "SELECT devices.* FROM tokens JOIN devices USING (installation)
                 WHERE hash = ?1 AND expires_at > ?2 AND revoked IS NULL",
                params![hash, now],
            )
        });
        read.await
    }

    async fn use_proof(
        &self,
        id: &InstallationId,
        request: &str,
        expires_at: u64,
        now: u64,
    ) -> Result<bool, StoreError> {
        let (id, request) = (id.clone(), request.to_owned());
        let write = self.database.run(move |connection| {
            let transaction = write(connection)?;
            transaction.execute(
                "DELETE FROM used_proofs WHERE expires_at <= ?1",
                params![now],
            )?;
            let added = transaction.execute(
                "INSERT INTO used_proofs (installation, request, expires_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT DO NOTHING",
                params![id.as_str(), request, expires_at],
            )?;
            transaction.commit()?;
            Ok(added == 1)
        });
        write.await
    }

    async fn revoke(&self, revocation: &Revocation) -> Result<bool, StoreError> {
        let revocation = revocation.clone();
        let write = self.database.run(move |connection| {
            let transaction = write(connection)?;
            let found = revoke(&transaction, &revocation)?;
            transaction.commit()?;
            Ok(found)
        });
        write.await
    }

    async fn revocations(&self) -> Result<Vec<Revocation>, StoreError> {
        let read = self.database.run(|connection| {
            let mut statement = connection.prepare(
                "SELECT tenant, installation, revoked FROM devices WHERE revoked IS NOT NULL",
            )?;
            let mut rows = statement.query([])?;
            let mut found = Vec::new();
            while let Some(row) = rows.next()? {
                found.push(Revocation {
                    tenant: tenant(row.get("tenant")?)?,
                    installation: installation(row.get("installation")?)?,
                    cause: row.get("revoked")?,
                });
            }
            Ok(found)
        });
        read.await
    }

    async fn forget(&self, revocation: &Revocation) -> Result<(), StoreError> {
        let Revocation {
            tenant,
            installation,
            ..
        } = revocation.clone();
        let write = self.database.run(move |connection| {
            connection.execute(
                "DELETE FROM devices WHERE tenant = ?1 AND installation = ?2 AND revoked IS NOT NULL",
                params![tenant.as_str(), installation.as_str()],
            )?;
            Ok(())
        });
        write.await
    }
}
