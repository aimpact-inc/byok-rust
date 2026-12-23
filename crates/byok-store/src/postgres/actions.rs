use super::devices::to_tenant;
use super::runs::put_rows;
use super::{PostgresStore, Values, begin, one, signed, to_body, unsigned};
use crate::actions::{ActionChange, ActionStore, DueAction};
use crate::adapter::check_action;
use crate::{StoreError, Versioned};
use async_trait::async_trait;
use byok_kernel::TenantId;

#[async_trait]
impl ActionStore for PostgresStore {
    async fn load_action(
        &self,
        tenant: &TenantId,
        key: &str,
    ) -> Result<Option<Versioned<String>>, StoreError> {
        let sql = "SELECT revision, body FROM byok.actions WHERE tenant = $1 AND key = $2";
        let row = self.row(sql, &[&tenant.as_str(), &key]).await?;
        row.as_ref().map(to_body).transpose()
    }

    async fn commit_action(
        &self,
        tenant: &TenantId,
        change: ActionChange,
    ) -> Result<(), StoreError> {
        check_action(&change)?;
        let ActionChange {
            key,
            expected,
            body,
            wake,
            rows,
            checks,
        } = &change;
        let (owner, wake) = (tenant, wake.map(signed).transpose()?);
        let tenant = owner.as_str();
        let mut client = self.client().await?;
        let transaction = begin(&mut client).await?;
        match expected {
            None => {
                let sql = "INSERT INTO byok.actions (tenant, key, revision, wake, body)
                           VALUES ($1, $2, 1, $3, $4) ON CONFLICT DO NOTHING";
                one(&transaction, sql, &[&tenant, key, &wake, body]).await?;
            }
            Some(expected) => {
                let sql = "UPDATE byok.actions SET revision = revision + 1, wake = $3, body = $4
                           WHERE tenant = $1 AND key = $2 AND revision = $5";
                let values: Values<'_> = &[&tenant, key, &wake, body, &signed(*expected)?];
                one(&transaction, sql, values).await?;
            }
        }
        put_rows(&transaction, tenant, checks, rows).await?;
        self.commit_change(owner, transaction).await
    }

    async fn due_actions(
        &self,
        now: u64,
        after: Option<&DueAction>,
        limit: u32,
    ) -> Result<Vec<DueAction>, StoreError> {
        let (at, tenant, key) = match after {
            Some(due) => (signed(due.at)?, due.tenant.as_str(), due.key.as_str()),
            None => (-1, "", ""),
        };
        let sql = "SELECT wake, tenant, key FROM byok.actions
                   WHERE wake <= $1 AND (wake, tenant, key) > ($2, $3, $4)
                   ORDER BY wake, tenant, key LIMIT $5";
        let (now, limit) = (signed(now)?, i64::from(limit));
        let rows = self.rows(sql, &[&now, &at, &tenant, &key, &limit]).await?;
        rows.iter()
            .map(|row| {
                Ok(DueAction {
                    at: unsigned(row, "wake")?,
                    tenant: to_tenant(row)?,
                    key: row.try_get("key")?,
                })
            })
            .collect()
    }

    async fn next_action(&self) -> Result<Option<u64>, StoreError> {
        let sql = "SELECT wake FROM byok.actions WHERE wake IS NOT NULL ORDER BY wake LIMIT 1";
        let row = self.row(sql, &[]).await?;
        row.map(|row| unsigned(&row, "wake")).transpose()
    }
}
