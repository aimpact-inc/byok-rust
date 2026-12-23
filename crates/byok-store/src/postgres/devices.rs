use super::{PostgresStore, Values, begin, commit, execute, first, one, signed};
use crate::StoreError;
use crate::adapter::backend;
use crate::devices::{
    AccessToken, Device, DeviceStore, Enrolled, Enrollment, PairingCode, Revocation, SecretHash,
};
use async_trait::async_trait;
use byok_kernel::{InstallationId, TenantId};
use deadpool_postgres::Transaction;
use tokio_postgres::Row;

/// Each lost race means that another request succeeded, and few requests are about one machine.
const MAX_CONFLICTS: usize = 8;

pub(super) fn to_tenant(row: &Row) -> Result<TenantId, StoreError> {
    TenantId::new(row.try_get::<_, String>("tenant")?).map_err(backend)
}

fn installation(row: &Row) -> Result<InstallationId, StoreError> {
    InstallationId::new(row.try_get::<_, String>("installation")?).map_err(backend)
}

fn to_device(row: &Row) -> Result<Device, StoreError> {
    Ok(Device {
        tenant: to_tenant(row)?,
        product: row.try_get("product")?,
        installation: installation(row)?,
        name: row.try_get("name")?,
        public_key: row.try_get("public_key")?,
        machine: row.try_get("machine")?,
    })
}

/// Finds a device that is not revoked, and lets no revocation of it commit before this transaction.
/// So the revocation sees everything that this transaction wrote for the device.
async fn lock_device(
    transaction: &Transaction<'_>,
    id: &str,
) -> Result<Option<Device>, StoreError> {
    let sql = "SELECT * FROM byok.devices
               WHERE installation = $1 AND revoked IS NULL FOR SHARE";
    let row = first(transaction, sql, &[&id]).await?;
    row.as_ref().map(to_device).transpose()
}

pub(super) async fn lock_registered(
    transaction: &Transaction<'_>,
    tenant: &str,
    id: &str,
) -> Result<bool, StoreError> {
    let device = lock_device(transaction, id).await?;
    Ok(device.is_some_and(|device| device.tenant.as_str() == tenant))
}

/// It skips what another transaction is just removing or using.
async fn remove_expired(
    transaction: &Transaction<'_>,
    table: &str,
    id: &str,
    now: i64,
) -> Result<(), StoreError> {
    let sql = format!(
        "DELETE FROM byok.{table} WHERE ({id}) IN (
             SELECT {id} FROM byok.{table} WHERE expires_at <= $1 FOR UPDATE SKIP LOCKED
         )"
    );
    execute(transaction, &sql, &[&now]).await?;
    Ok(())
}

async fn put_token(
    transaction: &Transaction<'_>,
    id: &str,
    token: &AccessToken,
    now: i64,
) -> Result<(), StoreError> {
    remove_expired(transaction, "tokens", "hash", now).await?;
    let sql = "INSERT INTO byok.tokens (hash, installation, expires_at) VALUES ($1, $2, $3)";
    let expires_at = signed(token.expires_at)?;
    one(transaction, sql, &[&&token.hash.0[..], &id, &expires_at]).await
}

async fn revoke(
    transaction: &Transaction<'_>,
    revocation: &Revocation,
) -> Result<bool, StoreError> {
    let id = revocation.installation.as_str();
    let sql = "UPDATE byok.devices SET revoked = $3 WHERE tenant = $1 AND installation = $2
               RETURNING pg_notify('byok', json_build_array(tenant, installation)::text)";
    let values: Values<'_> = &[&revocation.tenant.as_str(), &id, &revocation.cause];
    let found = execute(transaction, sql, values).await? == 1;
    if found {
        for sql in [
            "DELETE FROM byok.tokens WHERE installation = $1",
            "DELETE FROM byok.nonces WHERE installation = $1",
        ] {
            execute(transaction, sql, &[&id]).await?;
        }
    }
    Ok(found)
}

async fn enroll(
    transaction: &Transaction<'_>,
    enrollment: &Enrollment,
    now: i64,
) -> Result<Enrolled, StoreError> {
    // The lock makes requests with the same code follow each other.
    let sql = "SELECT secret, tenant, product, used_by FROM byok.pairing_codes
               WHERE id = $1 AND expires_at > $2 AND tries > 0 FOR UPDATE";
    let Some(code) = first(transaction, sql, &[&enrollment.code, &now]).await? else {
        return Ok(Enrolled::CodeRefused);
    };
    let count_try = "UPDATE byok.pairing_codes SET tries = tries - 1 WHERE id = $1";
    if code.try_get::<_, &[u8]>("secret")? != enrollment.secret.0 {
        one(transaction, count_try, &[&enrollment.code]).await?;
        return Ok(Enrolled::CodeRefused);
    }

    if let Some(used_by) = code.try_get::<_, Option<&str>>("used_by")? {
        let same = |device: &Device| {
            device.name == enrollment.name
                && device.public_key == enrollment.public_key
                && device.machine == enrollment.machine
        };
        let Some(device) = lock_device(transaction, used_by).await?.filter(same) else {
            return Ok(Enrolled::CodeRefused);
        };
        put_token(transaction, used_by, &enrollment.token, now).await?;
        return Ok(Enrolled::Registered {
            device,
            superseded: None,
        });
    }

    let device = Device {
        tenant: to_tenant(&code)?,
        product: code.try_get("product")?,
        installation: enrollment.installation.clone(),
        name: enrollment.name.clone(),
        public_key: enrollment.public_key.clone(),
        machine: enrollment.machine.clone(),
    };
    let owner = device.tenant.as_str();
    let mut superseded = None;
    if let Some(machine) = &device.machine {
        // Two codes for one machine can both find the same device here, or none. The index
        // `current_devices` then lets one of them in, and the other starts again.
        let sql = "SELECT * FROM byok.devices
                   WHERE tenant = $1 AND product = $2 AND machine = $3 AND revoked IS NULL
                   FOR UPDATE";
        let values: Values<'_> = &[&owner, &device.product, machine];
        let current = match first(transaction, sql, values).await? {
            // The statement may have waited until its device was replaced, and does not see the new
            // one. The next statement does.
            None => first(transaction, sql, values).await?,
            found => found,
        };
        let current = current.as_ref().map(to_device).transpose()?;
        let digest = current.as_ref().map(enrollment.digest);
        if digest != enrollment.expected {
            one(transaction, count_try, &[&enrollment.code]).await?;
            return Ok(Enrolled::Outdated { current: digest });
        }
        superseded = current.map(|former| Revocation {
            tenant: former.tenant,
            installation: former.installation,
            cause: "device_superseded".into(),
        });
    }
    if let Some(former) = &superseded {
        revoke(transaction, former).await?;
    }
    let id = device.installation.as_str();
    let sql = "INSERT INTO byok.devices
                   (installation, tenant, product, name, public_key, machine)
               VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING";
    let values: Values<'_> = &[
        &id,
        &owner,
        &device.product,
        &device.name,
        &device.public_key,
        &device.machine,
    ];
    one(transaction, sql, values).await?;
    let sql = "UPDATE byok.pairing_codes SET used_by = $2 WHERE id = $1";
    one(transaction, sql, &[&enrollment.code, &id]).await?;
    put_token(transaction, id, &enrollment.token, now).await?;
    Ok(Enrolled::Registered { device, superseded })
}

impl PostgresStore {
    async fn try_enroll(&self, enrollment: &Enrollment, now: i64) -> Result<Enrolled, StoreError> {
        let mut client = self.client().await?;
        let transaction = begin(&mut client).await?;
        let enrolled = enroll(&transaction, enrollment, now).await?;
        commit(transaction).await?;
        Ok(enrolled)
    }
}

#[async_trait]
impl DeviceStore for PostgresStore {
    async fn issue_code(&self, code: PairingCode, now: u64) -> Result<bool, StoreError> {
        let mut client = self.client().await?;
        let transaction = begin(&mut client).await?;
        remove_expired(&transaction, "pairing_codes", "id", signed(now)?).await?;
        let sql = "INSERT INTO byok.pairing_codes
                       (id, secret, tenant, product, tries, expires_at)
                   VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING";
        let (tries, expires_at) = (i64::from(code.tries), signed(code.expires_at)?);
        let values: Values<'_> = &[
            &code.id,
            &&code.secret.0[..],
            &code.tenant.as_str(),
            &code.product,
            &tries,
            &expires_at,
        ];
        let added = execute(&transaction, sql, values).await?;
        commit(transaction).await?;
        Ok(added == 1)
    }

    async fn enroll(&self, enrollment: Enrollment, now: u64) -> Result<Enrolled, StoreError> {
        let now = signed(now)?;
        for _ in 0..MAX_CONFLICTS {
            let enrolled = match self.try_enroll(&enrollment, now).await {
                Err(StoreError::Conflict) => continue,
                other => other?,
            };
            if let Enrolled::Registered {
                superseded: Some(former),
                ..
            } = &enrolled
            {
                self.news.tell(&former.tenant, &former.installation);
            }
            return Ok(enrolled);
        }
        Err(StoreError::Conflict)
    }

    async fn device(&self, id: &InstallationId) -> Result<Option<Device>, StoreError> {
        let sql = "SELECT * FROM byok.devices WHERE installation = $1 AND revoked IS NULL";
        let row = self.row(sql, &[&id.as_str()]).await?;
        row.as_ref().map(to_device).transpose()
    }

    async fn add_nonce(
        &self,
        id: &InstallationId,
        nonce: &str,
        expires_at: u64,
        now: u64,
    ) -> Result<(), StoreError> {
        let mut client = self.client().await?;
        let transaction = begin(&mut client).await?;
        remove_expired(&transaction, "nonces", "installation, nonce", signed(now)?).await?;
        let sql = "INSERT INTO byok.nonces (installation, nonce, expires_at) VALUES ($1, $2, $3)";
        let expires_at = signed(expires_at)?;
        one(&transaction, sql, &[&id.as_str(), &nonce, &expires_at]).await?;
        commit(transaction).await
    }

    async fn redeem_nonce(
        &self,
        id: &InstallationId,
        nonce: &str,
        token: AccessToken,
        now: u64,
    ) -> Result<bool, StoreError> {
        // Nobody could store such a nonce, and Postgres refuses the question.
        if nonce.contains('\0') {
            return Ok(false);
        }
        let (id, now) = (id.as_str(), signed(now)?);
        let mut client = self.client().await?;
        let transaction = begin(&mut client).await?;
        // A challenge can race with a revocation, so the nonce alone proves nothing.
        if lock_device(&transaction, id).await?.is_none() {
            return Ok(false);
        }
        let sql = "DELETE FROM byok.nonces
                   WHERE installation = $1 AND nonce = $2 AND expires_at > $3";
        let removed = execute(&transaction, sql, &[&id, &nonce, &now]).await? == 1;
        if removed {
            put_token(&transaction, id, &token, now).await?;
        }
        commit(transaction).await?;
        Ok(removed)
    }

    async fn use_once(
        &self,
        id: &InstallationId,
        word: &str,
        expires_at: u64,
        now: u64,
    ) -> Result<bool, StoreError> {
        let mut client = self.client().await?;
        let transaction = begin(&mut client).await?;
        if lock_device(&transaction, id.as_str()).await?.is_none() {
            return Ok(false);
        }
        remove_expired(&transaction, "nonces", "installation, nonce", signed(now)?).await?;
        let sql = "INSERT INTO byok.nonces (installation, nonce, expires_at) VALUES ($1, $2, $3)
                   ON CONFLICT DO NOTHING";
        let expires_at = signed(expires_at)?;
        let added = execute(&transaction, sql, &[&id.as_str(), &word, &expires_at]).await? == 1;
        commit(transaction).await?;
        Ok(added)
    }

    async fn token_holder(
        &self,
        token: &SecretHash,
        now: u64,
    ) -> Result<Option<Device>, StoreError> {
        let sql = "SELECT devices.* FROM byok.tokens JOIN byok.devices USING (installation)
                   WHERE hash = $1 AND expires_at > $2 AND revoked IS NULL";
        let row = self.row(sql, &[&&token.0[..], &signed(now)?]).await?;
        row.as_ref().map(to_device).transpose()
    }

    async fn revoke(&self, revocation: &Revocation) -> Result<bool, StoreError> {
        let mut client = self.client().await?;
        let transaction = begin(&mut client).await?;
        let found = revoke(&transaction, revocation).await?;
        commit(transaction).await?;
        self.news.tell(&revocation.tenant, &revocation.installation);
        Ok(found)
    }

    async fn revocations(&self) -> Result<Vec<Revocation>, StoreError> {
        let sql = "SELECT tenant, installation, revoked FROM byok.devices
                   WHERE revoked IS NOT NULL ORDER BY installation";
        let rows = self.rows(sql, &[]).await?;
        rows.iter()
            .map(|row| {
                Ok(Revocation {
                    tenant: to_tenant(row)?,
                    installation: installation(row)?,
                    cause: row.try_get("revoked")?,
                })
            })
            .collect()
    }

    async fn forget(&self, revocation: &Revocation) -> Result<(), StoreError> {
        let sql = "DELETE FROM byok.devices
                   WHERE tenant = $1 AND installation = $2 AND revoked IS NOT NULL";
        let (tenant, id) = (revocation.tenant.as_str(), revocation.installation.as_str());
        let mut client = self.client().await?;
        let transaction = begin(&mut client).await?;
        execute(&transaction, sql, &[&tenant, &id]).await?;
        commit(transaction).await
    }
}
