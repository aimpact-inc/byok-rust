//! Runs as the coordinator uses them.
//!
//! Every method commits what it did before it returns, and may be repeated after a lost answer.
//! The caller owns the clock. It calls [`Runs::advance`] at [`Runs::next_wake`], at once when that
//! time has passed. It asks for the time when it opens the store and after every other method,
//! because each of them can bring an earlier one. A run that failed in [`Runs::advance`] stays due,
//! so after a failure the caller waits for a pause of its own first. Times are milliseconds since
//! the Unix epoch.

use byok_kernel::attempt;
use byok_kernel::run::{Command, Run, Submission};
use byok_kernel::{AttemptId, InstallationId, RunId, TenantId};
use byok_store::runs::{Due, RunError, RunStore, execute, report, submit};
use byok_store::{Applied, StoreError};
use std::fmt;
use std::sync::Arc;

const PAGE: u32 = 64;

#[derive(Clone)]
pub struct Runs {
    store: Arc<dyn RunStore>,
}

impl fmt::Debug for Runs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runs").finish_non_exhaustive()
    }
}

impl Runs {
    pub fn new(store: Arc<dyn RunStore>) -> Self {
        Self { store }
    }

    /// Accepts a request of a user. `request` is its content, which no rule here reads. For a device
    /// of the HTTP application, use [`App::submit`](crate::http::App::submit). The store refuses a
    /// new run for an installation that is not registered in this tenant.
    pub async fn submit(
        &self,
        tenant: &TenantId,
        submission: Submission,
        request: String,
        now: u64,
    ) -> Result<Applied, RunError> {
        submit(&*self.store, tenant, submission, request, now).await
    }

    pub async fn get(&self, tenant: &TenantId, run: &RunId) -> Result<Option<Run>, StoreError> {
        self.store.load_run(tenant, run).await
    }

    /// The content of the request that an attempt serves.
    pub async fn request(
        &self,
        tenant: &TenantId,
        attempt: &AttemptId,
    ) -> Result<Option<String>, StoreError> {
        let attempt = self.store.load(tenant, attempt).await?;
        match attempt.as_ref().and_then(|attempt| attempt.value.run()) {
            Some(run) => self.store.request(tenant, run).await,
            None => Ok(None),
        }
    }

    pub async fn cancel(
        &self,
        tenant: &TenantId,
        run: &RunId,
        reason: String,
        now: u64,
    ) -> Result<Applied, RunError> {
        execute(&*self.store, tenant, run, Command::Cancel { reason }, now).await
    }

    /// Applies what an installation says about an attempt.
    pub async fn report(
        &self,
        tenant: &TenantId,
        attempt: &AttemptId,
        command: attempt::Command,
        now: u64,
    ) -> Result<Applied, RunError> {
        report(&*self.store, tenant, attempt, command, now).await
    }

    /// Ends every open run of a revoked installation, which gets no new ones. After an error, a
    /// repetition continues.
    pub async fn retire(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        cause: &str,
        now: u64,
    ) -> Result<(), RunError> {
        let mut last = None;
        while let Some(run) = self.store.open_run(tenant, installation).await? {
            if last.as_ref() == Some(&run) {
                let damaged = format!("the store still lists run {run} as open after its end");
                return Err(StoreError::Backend(damaged.into()).into());
            }
            let cause = cause.into();
            execute(&*self.store, tenant, &run, Command::Retire { cause }, now).await?;
            last = Some(run);
        }
        Ok(())
    }

    /// Does what the time asks for, in all tenants. A run that fails stops no other one.
    pub async fn advance(&self, now: u64) -> Result<Vec<(Due, RunError)>, StoreError> {
        let mut failed = Vec::new();
        let mut last = None;
        loop {
            let page = self.store.due(now, last.as_ref(), PAGE).await?;
            for due in &page {
                let done = execute(&*self.store, &due.tenant, &due.run, Command::Wake, now).await;
                if let Err(error) = done {
                    failed.push((due.clone(), error));
                }
            }
            last = page.into_iter().last();
            if last.is_none() {
                return Ok(failed);
            }
        }
    }

    /// The first time at which [`Runs::advance`] has something to do. It can lie in the past.
    pub async fn next_wake(&self) -> Result<Option<u64>, StoreError> {
        self.store.next_wake().await
    }
}
