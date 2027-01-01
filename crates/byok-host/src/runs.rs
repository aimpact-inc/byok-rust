//! Runs as the coordinator uses them.
//!
//! Every method commits what it did before it returns, and may be repeated after a lost answer.
//! The caller owns the clock. It calls [`Runs::advance`] at [`Runs::next_wake`], at once when that
//! time has passed. It asks for the time when it opens the store and after every other method,
//! because each of them can bring an earlier one. A run that failed in [`Runs::advance`] stays due,
//! so after a failure the caller waits for a pause of its own first. Times are milliseconds since
//! the Unix epoch.
//!
//! Every change goes through here, whoever causes it. So the [`Follower`] sees each of them, and
//! each new run passes the check of its blobs.

pub(crate) mod approvals;
mod artifacts;
mod consumers;
pub(crate) mod homes;
pub(crate) mod messages;
pub use consumers::{LateServerConsumers, ServerConsumers};
pub use messages::{
    AgentMessageConsumer, AgentMessageDecision, AgentMessageInput, TaskAgentMessage,
};
pub(crate) mod preparations;
mod readers;
mod work;

pub use approvals::{ApprovalError, ApprovalVerdict, PendingApproval};
pub use artifacts::Made;
pub(crate) use artifacts::NotKept;
pub use homes::{Home, HomeError, NotTaken, fits};
pub use preparations::{PreparationHostError, PreparationNotTaken};
pub use readers::UnknownBlob;
pub use work::Work;

use async_trait::async_trait;
use byok_kernel::attempt;
use byok_kernel::retention::Keep;
use byok_kernel::run::{Change, Command, Run};
use byok_kernel::{ApprovalId, AttemptId, InstallationId, RunId, TenantId};
use byok_store::blob_rows;
use byok_store::blobs::{BlobError, BlobId, BlobStore};
use byok_store::devices::{
    AccessToken, Device, DeviceStore, Enrolled, Enrollment, PairingCode, Revocation, SecretHash,
};
use byok_store::runs::{
    self, Cleaned, Commit, Due, JoinError, Joined, News, RowChange, RowCheck, RunError, RunStore,
    Scope, WakingRow,
};
use byok_store::{Applied, AttemptStore, Delivery, StoreError, Versioned};
use byok_wire::v10::Payload;
use byok_wire::v10::offer::Offer;
use readers::Readers;
use std::convert::Infallible;
use std::fmt;
use std::sync::Arc;
use work::{Ready, ReadyError};

const SEALED_RETRY: &str = "a task-bound sealed offer cannot be retried";

fn backend(error: impl std::error::Error + Send + Sync + 'static) -> StoreError {
    StoreError::Backend(error.into())
}

async fn read_json<T: serde::de::DeserializeOwned>(
    store: &dyn RunStore,
    tenant: &TenantId,
    area: &str,
    key: &str,
) -> Result<Option<Versioned<T>>, StoreError> {
    let Some(row) = store.load_row(tenant, area, key).await? else {
        return Ok(None);
    };
    Ok(Some(Versioned {
        revision: row.revision,
        value: serde_json::from_str(&row.value).map_err(backend)?,
    }))
}

const PAGE: u32 = 64;
/// How long a blob of the product stays that nothing names yet.
const PUT_MS: u64 = 24 * 60 * 60 * 1000;

/// What goes into the commit of a step beside its run.
#[derive(Clone, Debug, Default)]
pub struct Added {
    /// Rows that must be unchanged. None of them is in `rows`.
    pub checks: Vec<RowCheck>,
    pub rows: Vec<RowChange>,
    /// New runs. No [`Follower`] is asked about them.
    pub work: Vec<Work>,
}

/// What another aggregate adds to one step of its own.
#[async_trait]
pub trait Join: Send + Sync {
    /// Why the other aggregate can refuse the step.
    type Refusal: Send;

    /// Sees what the step is about to write. A lost race calls it again, so it reads its rows
    /// inside of this call. It is not called for a replay. After a refusal nothing is written.
    async fn join(&self, change: &Change) -> Result<Added, JoinError<Self::Refusal>>;
}

/// A head tool approval transition that is about to be written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApprovalEvent<'a> {
    Waiting {
        approval_id: &'a ApprovalId,
        asked_at: u64,
    },
    Decided {
        approval_id: &'a ApprovalId,
    },
    ResolvedLocal {
        approval_id: &'a ApprovalId,
    },
    Closed,
}

/// What else changes with a run, whoever changes it.
#[async_trait]
pub trait Follower: Send + Sync {
    /// Like [`Join::join`], but it cannot refuse. An error writes nothing, and whoever took the
    /// step repeats it. So a follower that fails at the same step every time keeps this report,
    /// wake or revocation from ever being written: it returns an error only for what can pass.
    async fn follow(&self, step: Followed<'_>) -> Result<Added, StoreError>;

    /// Rows for the commit that stores what a device did with the text of [`Runs::give_home`].
    async fn home(
        &self,
        _store: &dyn RunStore,
        _tenant: &TenantId,
        _home: &Home,
        _now: u64,
    ) -> Result<Vec<RowChange>, StoreError> {
        Ok(Vec::new())
    }

    /// Rows for the commit that stores what a device answered for [`Runs::prepare_input`].
    async fn preparation(
        &self,
        _store: &dyn RunStore,
        _tenant: &TenantId,
        _installation: &InstallationId,
        _readback: &byok_wire::v10::http::InputPreparationReadback,
        _now: u64,
    ) -> Result<Vec<RowChange>, StoreError> {
        Ok(Vec::new())
    }

    /// Checks and rows for the commit that records a head tool approval transition. A lost race
    /// calls this again, so it reads its rows inside of this call. It is not called for a replay.
    /// `work` must be empty. During a run close (`ApprovalEvent::Closed`), rows already added by
    /// [`Join`] and [`Follower::follow`] are visible via `load_row`, and chained writes to the
    /// same `(area, key)` are coalesced into one write.
    async fn approval(
        &self,
        _store: &dyn RunStore,
        _tenant: &TenantId,
        _attempt: &AttemptId,
        _event: ApprovalEvent<'_>,
        _now: u64,
    ) -> Result<Added, StoreError> {
        Ok(Added::default())
    }
}

/// A step that is about to be written.
#[derive(Clone, Copy)]
pub struct Followed<'a> {
    pub store: &'a dyn RunStore,
    pub tenant: &'a TenantId,
    pub step: &'a runs::Step,
    /// The message of the device that caused the step.
    pub said: Option<&'a Payload>,
    pub change: &'a Change,
    /// What the [`Join`] of this step adds.
    pub added: &'a Added,
    pub now: u64,
}

impl fmt::Debug for Followed<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Followed")
            .field("tenant", self.tenant)
            .field("change", self.change)
            .finish_non_exhaustive()
    }
}

/// Nothing else changes.
#[derive(Clone, Copy, Debug)]
pub struct Alone;

#[async_trait]
impl Join for Alone {
    type Refusal = Infallible;

    async fn join(&self, _: &Change) -> Result<Added, JoinError<Infallible>> {
        Ok(Added::default())
    }
}

#[async_trait]
impl Follower for Alone {
    async fn follow(&self, _: Followed<'_>) -> Result<Added, StoreError> {
        Ok(Added::default())
    }
}

/// Why a step was refused, beside the reasons of the run itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refused<R = Infallible> {
    Blob(UnknownBlob),
    /// A task-bound sealed offer has non-empty retry delays.
    SealedRetry,
    Join(R),
}

/// A step that the product takes.
#[derive(Clone, Debug)]
pub enum Step {
    Submit(Box<Work>),
    Execute(RunId, Command),
}

#[derive(Clone)]
pub struct Runs {
    pub(crate) store: Arc<dyn RunStore>,
    pub(crate) blobs: Arc<dyn BlobStore>,
    follower: Arc<dyn Follower>,
    consumer: Option<Arc<dyn AgentMessageConsumer>>,
}

impl fmt::Debug for Runs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runs").finish_non_exhaustive()
    }
}

/// Everything that goes into one commit.
struct Together<'a, J> {
    runs: &'a Runs,
    tenant: &'a TenantId,
    step: &'a runs::Step,
    /// Of the run that the step itself creates.
    offer: Option<&'a Offer>,
    said: Option<&'a Payload>,
    now: u64,
    join: &'a J,
}

#[async_trait]
impl<J: Join> runs::Join for Together<'_, J> {
    type Refusal = Refused<J::Refusal>;

    async fn join(&self, change: &Change) -> Result<Joined, JoinError<Self::Refusal>> {
        // Whoever took the step did not ask for the work of the follower.
        let blob = |asked| {
            move |error| match error {
                JoinError::Refused(unknown) if asked => JoinError::Refused(Refused::Blob(unknown)),
                JoinError::Refused(unknown) => StoreError::Backend(unknown.into()).into(),
                JoinError::Store(error) => JoinError::Store(error),
            }
        };
        let mut readers = Readers::default();
        if let (runs::Step::Submit(submission, _), Some(offer)) = (self.step, self.offer) {
            let admitted = readers.admit(self.runs, self.tenant, submission, offer);
            admitted.await.map_err(blob(true))?;
        }
        if let (Some(attempt), Some(said)) = (&change.attempt, self.said) {
            readers.keep(self.runs, self.tenant, attempt, said).await?;
        }
        let added = self.join.join(change).await.map_err(|error| match error {
            JoinError::Refused(refusal) => JoinError::Refused(Refused::Join(refusal)),
            JoinError::Store(error) => JoinError::Store(error),
        })?;
        let followed = Followed {
            store: &*self.runs.store,
            tenant: self.tenant,
            step: self.step,
            said: self.said,
            change,
            added: &added,
            now: self.now,
        };
        let followed = self.runs.follower.follow(followed).await?;
        let mut joined = Joined::default();
        for (added, asked) in [(added, true), (followed, false)] {
            joined.checks.extend(added.checks);
            joined.rows.extend(added.rows);
            for work in added.work {
                let ready = work.ready().map_err(|error| match error {
                    ReadyError::SealedRetry if asked => JoinError::Refused(Refused::SealedRetry),
                    ReadyError::SealedRetry => StoreError::Backend(SEALED_RETRY.into()).into(),
                    ReadyError::Store(error) => JoinError::Store(error),
                })?;
                let submission = &ready.submission;
                let admitted = readers.admit(self.runs, self.tenant, submission, &ready.offer);
                admitted.await.map_err(blob(asked))?;
                joined.submissions.push((ready.submission, ready.request));
            }
        }
        // Let Follower::approval(Closed) observe rows already staged by Join and Follower::follow.
        if let Some((approval_key, closed_row, closed_added)) =
            approvals::closing(self.runs, self.tenant, change, &joined.rows, self.now).await?
        {
            approvals::merge_added(
                &approval_key,
                &mut joined.checks,
                &mut joined.rows,
                closed_added,
            )?;
            joined.rows.push(closed_row);
        }
        if let Some(attempt) = &change.attempt
            && let Some(row) = self.runs.close_messages(self.tenant, attempt).await?
        {
            joined.rows.push(row);
        }
        readers.finish(&mut joined);
        Ok(joined)
    }
}

/// Exposes uncommitted `RowChange`s from `Join` and `Follower::follow` to `Follower::approval`
/// during a run close so both hooks can advance the same row within one `commit_runs` transaction.
pub(crate) struct RowOverlay<'a> {
    pub(crate) store: &'a dyn RunStore,
    pub(crate) tenant: &'a TenantId,
    pub(crate) rows: &'a [RowChange],
}

#[async_trait]
impl AttemptStore for RowOverlay<'_> {
    async fn load(
        &self,
        tenant: &TenantId,
        id: &AttemptId,
    ) -> Result<Option<Versioned<attempt::Attempt>>, StoreError> {
        self.store.load(tenant, id).await
    }

    async fn commit(
        &self,
        tenant: &TenantId,
        change: byok_store::Change,
    ) -> Result<(), StoreError> {
        self.store.commit(tenant, change).await
    }

    async fn deliveries(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        after: u64,
        limit: u32,
    ) -> Result<Vec<Delivery>, StoreError> {
        self.store
            .deliveries(tenant, installation, after, limit)
            .await
    }

    async fn last_seq(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<u64, StoreError> {
        self.store.last_seq(tenant, installation).await
    }
}

#[async_trait]
impl DeviceStore for RowOverlay<'_> {
    async fn issue_code(&self, code: PairingCode, now: u64) -> Result<bool, StoreError> {
        self.store.issue_code(code, now).await
    }

    async fn enroll(&self, enrollment: Enrollment, now: u64) -> Result<Enrolled, StoreError> {
        self.store.enroll(enrollment, now).await
    }

    async fn device(&self, id: &InstallationId) -> Result<Option<Device>, StoreError> {
        self.store.device(id).await
    }

    async fn add_nonce(
        &self,
        id: &InstallationId,
        nonce: &str,
        expires_at: u64,
        now: u64,
    ) -> Result<(), StoreError> {
        self.store.add_nonce(id, nonce, expires_at, now).await
    }

    async fn redeem_nonce(
        &self,
        id: &InstallationId,
        nonce: &str,
        token: AccessToken,
        now: u64,
    ) -> Result<bool, StoreError> {
        self.store.redeem_nonce(id, nonce, token, now).await
    }

    async fn use_once(
        &self,
        id: &InstallationId,
        word: &str,
        expires_at: u64,
        now: u64,
    ) -> Result<bool, StoreError> {
        self.store.use_once(id, word, expires_at, now).await
    }

    async fn token_holder(
        &self,
        token: &SecretHash,
        now: u64,
    ) -> Result<Option<Device>, StoreError> {
        self.store.token_holder(token, now).await
    }

    async fn revoke(&self, revocation: &Revocation) -> Result<bool, StoreError> {
        self.store.revoke(revocation).await
    }

    async fn revocations(&self) -> Result<Vec<Revocation>, StoreError> {
        self.store.revocations().await
    }

    async fn forget(&self, revocation: &Revocation) -> Result<(), StoreError> {
        self.store.forget(revocation).await
    }
}

#[async_trait]
impl RunStore for RowOverlay<'_> {
    async fn load_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>, StoreError> {
        self.store.load_run(tenant, id).await
    }

    async fn request(&self, tenant: &TenantId, id: &RunId) -> Result<Option<String>, StoreError> {
        self.store.request(tenant, id).await
    }

    async fn queue(
        &self,
        tenant: &TenantId,
        key: &byok_kernel::run::QueueKey,
    ) -> Result<Option<Versioned<byok_kernel::run::Queue>>, StoreError> {
        self.store.queue(tenant, key).await
    }

    async fn scope(
        &self,
        tenant: &TenantId,
        run: &RunId,
        attempt: Option<&AttemptId>,
    ) -> Result<Option<Scope>, StoreError> {
        self.store.scope(tenant, run, attempt).await
    }

    async fn commit_runs(&self, tenant: &TenantId, commit: Commit) -> Result<(), StoreError> {
        self.store.commit_runs(tenant, commit).await
    }

    async fn load_row(
        &self,
        tenant: &TenantId,
        area: &str,
        key: &str,
    ) -> Result<Option<Versioned<String>>, StoreError> {
        if tenant == self.tenant
            && let Some(row) = self
                .rows
                .iter()
                .rev()
                .find(|row| row.area == area && row.key == key)
        {
            let revision = approvals::next_revision(row)
                .ok_or_else(|| StoreError::Backend("uncommitted row revision overflow".into()))?;
            return Ok(Some(Versioned {
                revision,
                value: row.body.clone(),
            }));
        }
        self.store.load_row(tenant, area, key).await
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
        self.store
            .places(tenant, area, index, group, after, limit)
            .await
    }

    async fn waking_rows(
        &self,
        area: &str,
        until: u64,
        after: Option<&WakingRow>,
        limit: u32,
    ) -> Result<Vec<WakingRow>, StoreError> {
        self.store.waking_rows(area, until, after, limit).await
    }

    async fn due(&self, now: u64, after: Option<&Due>, limit: u32) -> Result<Vec<Due>, StoreError> {
        self.store.due(now, after, limit).await
    }

    async fn ended(
        &self,
        until: u64,
        after: Option<&Due>,
        limit: u32,
    ) -> Result<Vec<Due>, StoreError> {
        self.store.ended(until, after, limit).await
    }

    async fn forget_run(
        &self,
        tenant: &TenantId,
        run: &Run,
        rows: &[RowChange],
    ) -> Result<(), StoreError> {
        self.store.forget_run(tenant, run, rows).await
    }

    async fn next_wake(&self) -> Result<Option<u64>, StoreError> {
        self.store.next_wake().await
    }

    async fn listen(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<News, StoreError> {
        self.store.listen(tenant, installation).await
    }

    async fn listen_tenant(&self, tenant: &TenantId) -> Result<News, StoreError> {
        self.store.listen_tenant(tenant).await
    }

    async fn open_run(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<Option<RunId>, StoreError> {
        self.store.open_run(tenant, installation).await
    }
}

/// The error of a step that offers nothing and joins nothing.
fn unrefused(error: RunError<Refused>) -> RunError {
    match error {
        RunError::NotFound => RunError::NotFound,
        RunError::IdReused => RunError::IdReused,
        RunError::Refused(refusal) => RunError::Refused(refusal),
        RunError::JoinRefused(Refused::Blob(unknown)) => StoreError::Backend(unknown.into()).into(),
        RunError::JoinRefused(Refused::SealedRetry) => {
            StoreError::Backend(SEALED_RETRY.into()).into()
        }
        RunError::JoinRefused(Refused::Join(never)) => match never {},
        RunError::Store(error) => RunError::Store(error),
    }
}

impl Runs {
    pub fn new(
        store: Arc<dyn RunStore>,
        blobs: Arc<dyn BlobStore>,
        follower: Arc<dyn Follower>,
    ) -> Self {
        Self {
            store,
            blobs,
            follower,
            consumer: None,
        }
    }

    /// Nothing else changes with a run.
    pub fn alone(store: Arc<dyn RunStore>, blobs: Arc<dyn BlobStore>) -> Self {
        Self::new(store, blobs, Arc::new(Alone))
    }

    /// The product reads its own rows here. It changes runs only with the methods of this type.
    pub fn store(&self) -> &dyn RunStore {
        &*self.store
    }

    /// The product reads contents here. It stores them with [`Runs::put`].
    pub fn blobs(&self) -> &dyn BlobStore {
        &*self.blobs
    }

    /// Stores what an offer or a message to a Bot names, before the product submits it. Something
    /// has to name it within a day. After an error, a repetition continues.
    pub async fn put(
        &self,
        tenant: &TenantId,
        bytes: &[u8],
        now: u64,
    ) -> Result<BlobId, BlobError> {
        blob_rows::put(&*self.store, &*self.blobs, tenant, bytes, now + PUT_MS).await
    }

    /// Accepts work. Every attempt of the run offers the same content. The commit of the run lets
    /// the device read the blobs that the offer names. The store refuses a new run for an
    /// installation that is not registered in this tenant.
    pub async fn submit(
        &self,
        tenant: &TenantId,
        work: Work,
        now: u64,
    ) -> Result<Applied, RunError<Refused>> {
        let step = Step::Submit(Box::new(work));
        self.apply(tenant, step, now, &Alone).await
    }

    /// Takes one step together with what `join` adds.
    pub async fn apply<J: Join>(
        &self,
        tenant: &TenantId,
        step: Step,
        now: u64,
        join: &J,
    ) -> Result<Applied, RunError<Refused<J::Refusal>>> {
        match step {
            Step::Submit(work) => {
                let Ready {
                    submission,
                    request,
                    offer,
                } = work.ready().map_err(|error| match error {
                    ReadyError::SealedRetry => RunError::JoinRefused(Refused::SealedRetry),
                    ReadyError::Store(error) => RunError::Store(error),
                })?;
                let step = runs::Step::Submit(submission, request);
                self.take(tenant, &step, Some(&offer), None, now, join)
                    .await
            }
            Step::Execute(run, command) => {
                let step = runs::Step::Execute(run, command);
                self.take(tenant, &step, None, None, now, join).await
            }
        }
    }

    async fn take<J: Join>(
        &self,
        tenant: &TenantId,
        step: &runs::Step,
        offer: Option<&Offer>,
        said: Option<&Payload>,
        now: u64,
        join: &J,
    ) -> Result<Applied, RunError<Refused<J::Refusal>>> {
        let together = Together {
            runs: self,
            tenant,
            step,
            offer,
            said,
            now,
            join,
        };
        runs::apply(&*self.store, tenant, step.clone(), now, &together).await
    }

    async fn execute(
        &self,
        tenant: &TenantId,
        run: &RunId,
        command: Command,
        now: u64,
    ) -> Result<Applied, RunError> {
        let step = Step::Execute(run.clone(), command);
        let applied = self.apply(tenant, step, now, &Alone).await;
        applied.map_err(unrefused)
    }

    pub async fn get(&self, tenant: &TenantId, run: &RunId) -> Result<Option<Run>, StoreError> {
        self.store.load_run(tenant, run).await
    }

    pub async fn cancel(
        &self,
        tenant: &TenantId,
        run: &RunId,
        reason: String,
        now: u64,
    ) -> Result<Applied, RunError> {
        let command = Command::Cancel { reason };
        self.execute(tenant, run, command, now).await
    }

    /// Applies what an installation says about an attempt. `said` is its message, if it sent one.
    pub async fn report(
        &self,
        tenant: &TenantId,
        attempt: &AttemptId,
        command: attempt::Command,
        said: Option<&Payload>,
        now: u64,
    ) -> Result<Applied, RunError> {
        if matches!(
            &command,
            attempt::Command::Settle {
                report: attempt::Report::Completed { .. },
                ..
            }
        ) && let Some(offer) = self.offer(tenant, attempt).await?
            && !self
                .accepts_completion(tenant, attempt, &offer, said)
                .await?
        {
            return Err(StoreError::Conflict.into());
        }
        let step = runs::Step::Report(attempt.clone(), command);
        let applied = self.take(tenant, &step, None, said, now, &Alone).await;
        applied.map_err(unrefused)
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
            self.execute(tenant, &run, Command::Retire { cause }, now)
                .await?;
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
                let done = self
                    .execute(&due.tenant, &due.run, Command::Wake, now)
                    .await;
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

    /// Forgets the content of the runs that ended before the period `keep`, in all tenants, `limit`
    /// at a time. Each run has a short commit of its own, so others never wait for a page. After a
    /// crash, start again from the beginning. Once a day is enough.
    ///
    /// No [`Follower`] is asked: it wrote what it needs of a run in the step that ended it.
    pub async fn clean(
        &self,
        keep: Keep,
        now: u64,
        after: Option<&Due>,
        limit: u32,
    ) -> Result<Cleaned<Due>, StoreError> {
        let ended = self.store.ended(keep.before(now), after, limit).await?;
        let is_full = ended.len() == limit as usize;
        let next = ended.last().filter(|_| is_full).cloned();
        let mut failed = Vec::new();
        for due in ended {
            let done = runs::forget(&*self.store, &due.tenant, &due.run, keep, now).await;
            if let Err(error) = done {
                failed.push((due, error));
            }
        }
        Ok(Cleaned { next, failed })
    }

    /// Removes the contents that nothing names any more, see [`blob_rows::clean`]. After
    /// [`Runs::clean`] it also finds those of the runs that were just forgotten.
    pub async fn clean_blobs(
        &self,
        now: u64,
        after: Option<&WakingRow>,
        limit: u32,
    ) -> Result<Cleaned<WakingRow>, StoreError> {
        blob_rows::clean(&*self.store, &*self.blobs, now, after, limit).await
    }

    /// The first time at which [`Runs::advance`] has something to do. It can lie in the past.
    pub async fn next_wake(&self) -> Result<Option<u64>, StoreError> {
        self.store.next_wake().await
    }
}
