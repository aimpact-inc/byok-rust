//! Runs, their attempts and the queue in front of an Agent.
//!
//! [`apply`] is the only way to change a run or an attempt of one; [`submit`], [`execute`] and
//! [`report`] name its three steps. Each step commits once: the attempt that changed, its run, the
//! queue, the attempt that starts next and the messages of both. All runs of a queue share its
//! revision. A [`Join`] puts the rows of another aggregate into the same commit, and [`write_rows`]
//! writes them when no run changes.

use crate::blobs::BlobId;
use crate::devices::DeviceStore;
use crate::{Applied, AttemptStore, Mail, StoreError, Versioned, blob_rows, without_nul};
use async_trait::async_trait;
use byok_kernel::attempt::{self, Attempt};
use byok_kernel::retention::Keep;
use byok_kernel::run::{self, Change, Command, Decision, Queue, QueueKey, Run, State, Submission};
use byok_kernel::{AttemptId, Digest, InstallationId, RunId, TenantId};
use std::convert::Infallible;
use std::pin::Pin;

/// Other writers can win every race for a queue, because submissions never end. A caller may
/// repeat the call after this many.
const MAX_CONFLICTS: usize = 32;

/// A run with everything that a decision about it reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scope {
    pub run: Run,
    pub queue: Versioned<Queue>,
    pub attempt: Option<Versioned<Attempt>>,
    /// The first queued run of the queue.
    pub next: Option<Run>,
}

/// One decision, ready to be written. Only this module builds it.
#[derive(Clone, Debug)]
pub struct RunChange {
    key: QueueKey,
    change: Change,
    queue: Option<u64>,
    attempt: Option<u64>,
    request: Option<String>,
}

impl RunChange {
    /// The installation of the queue. It receives the messages.
    pub fn installation(&self) -> &InstallationId {
        &self.key.installation
    }

    pub fn queue_key(&self) -> &QueueKey {
        &self.key
    }

    pub fn change(&self) -> &Change {
        &self.change
    }

    /// The revision of the queue that the decision was based on. `None` creates the queue.
    pub fn expected_queue(&self) -> Option<u64> {
        self.queue
    }

    /// The revision of the attempt that the decision was based on.
    pub fn expected_attempt(&self) -> Option<u64> {
        self.attempt
    }

    /// The content of a new run. Without it, every run of the change exists already.
    pub fn request(&self) -> Option<&str> {
        self.request.as_deref()
    }
}

/// A row of another aggregate, such as a turn of a Bot. No store reads the body. Rows are never
/// removed, because a row that came back would repeat its revisions.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RowChange {
    /// The name of the extension that owns the row.
    pub area: String,
    pub key: String,
    /// The revision that the body was computed from. `None` creates the row.
    pub expected: Option<u64>,
    pub body: String,
    /// Where [`RunStore::places`] finds the row from now on. No two are equal.
    pub places: Vec<Place>,
    /// When [`RunStore::waking_rows`] finds the row from now on.
    pub wake: Option<u64>,
}

/// One entry of an index that the owner of an area keeps over its rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    pub index: String,
    /// The entries of one group are in the order of `at`, then of the key of their row.
    pub group: String,
    pub at: u64,
}

/// See [`StoreError::Nul`].
pub(crate) fn check_texts(checks: &[RowCheck], rows: &[RowChange]) -> Result<(), StoreError> {
    let checks = checks.iter().flat_map(|row| [&row.area, &row.key]);
    let places = rows.iter().flat_map(|row| &row.places);
    let places = places.flat_map(|place| [&place.index, &place.group]);
    let rows = rows.iter().flat_map(|row| [&row.area, &row.key, &row.body]);
    without_nul(checks.chain(places).chain(rows).map(String::as_str))
}

/// A row that a decision read and does not write, although it depends on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowCheck {
    pub area: String,
    pub key: String,
    /// The revision that the decision read.
    pub revision: u64,
}

/// What one transaction writes: the changes of runs in this order, then the rows.
#[derive(Clone, Debug)]
pub struct Commit {
    runs: Vec<RunChange>,
    checks: Vec<RowCheck>,
    rows: Vec<RowChange>,
    mail: Option<(InstallationId, Mail)>,
}

impl Commit {
    fn new(
        runs: Vec<RunChange>,
        checks: Vec<RowCheck>,
        rows: Vec<RowChange>,
        mail: Option<(InstallationId, Mail)>,
    ) -> Result<Self, StoreError> {
        without_nul(runs.iter().filter_map(RunChange::request))?;
        check_texts(&checks, &rows)?;
        Ok(Self {
            runs,
            checks,
            rows,
            mail,
        })
    }

    pub fn runs(&self) -> &[RunChange] {
        &self.runs
    }

    /// Rows that must be unchanged. None of them is also written.
    pub fn checks(&self) -> &[RowCheck] {
        &self.checks
    }

    pub fn rows(&self) -> &[RowChange] {
        &self.rows
    }

    /// A message beside those of the runs.
    pub fn mail(&self) -> Option<&(InstallationId, Mail)> {
        self.mail.as_ref()
    }
}

/// What another aggregate adds to the commit of a step.
#[derive(Clone, Debug, Default)]
pub struct Joined {
    /// Rows that must be unchanged. None of them is in `rows`.
    pub checks: Vec<RowCheck>,
    pub rows: Vec<RowChange>,
    /// New runs with their content. One for an installation that is not registered fails the whole
    /// step.
    pub submissions: Vec<(Submission, String)>,
}

#[async_trait]
pub trait Join: Send + Sync {
    /// Why the other aggregate can refuse a step.
    type Refusal: Send;

    /// Sees what the step is about to write. A lost race calls it again, so it reads its rows
    /// inside of this call. It is not called for a replay. After a refusal nothing is written.
    async fn join(&self, change: &Change) -> Result<Joined, JoinError<Self::Refusal>>;
}

#[derive(Debug, thiserror::Error)]
pub enum JoinError<R> {
    #[error("the other aggregate refused the step")]
    Refused(R),
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// The runs change alone.
#[derive(Clone, Copy, Debug)]
pub struct Alone;

#[async_trait]
impl Join for Alone {
    type Refusal = Infallible;

    async fn join(&self, _change: &Change) -> Result<Joined, JoinError<Infallible>> {
        Ok(Joined::default())
    }
}

/// A run whose [`Run::wake`] has come, or that ended at this time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Due {
    pub at: u64,
    pub tenant: TenantId,
    pub run: RunId,
}

/// A row whose [`RowChange::wake`] has come.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WakingRow {
    pub at: u64,
    pub tenant: TenantId,
    pub key: String,
}

/// One page of a clean-up.
#[derive(Debug)]
pub struct Cleaned<T> {
    /// Where the next page begins. `None` when nothing else is due.
    pub next: Option<T>,
    /// What stays as it is, for example because nobody can read it. It comes again.
    pub failed: Vec<(T, StoreError)>,
}

/// Ends when there may be news. See [`RunStore::listen`] and [`RunStore::listen_tenant`].
pub type News = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The number of rows that a call reads or writes depends neither on the runs that ended nor on
/// the length of a queue.
#[async_trait]
pub trait RunStore: AttemptStore + DeviceStore {
    async fn load_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>, StoreError>;

    /// The content of the run, as it was submitted. `None` also after [`forget`].
    async fn request(&self, tenant: &TenantId, id: &RunId) -> Result<Option<String>, StoreError>;

    async fn queue(
        &self,
        tenant: &TenantId,
        key: &QueueKey,
    ) -> Result<Option<Versioned<Queue>>, StoreError>;

    /// Reads one moment of the store. Without an attempt, the scope has [`Run::attempt`].
    async fn scope(
        &self,
        tenant: &TenantId,
        run: &RunId,
        attempt: Option<&AttemptId>,
    ) -> Result<Option<Scope>, StoreError>;

    /// Writes everything in one durable transaction. After any error but
    /// [`StoreError::Uncertain`] nothing is written. Returns
    /// [`StoreError::Conflict`] when a stored revision differs from the expected one, or when a
    /// run, an attempt or a row that it creates exists. A row of [`Commit::checks`] keeps its
    /// revision until the transaction ends. A later change of a queue expects the revision that an
    /// earlier one of the same commit makes. A new run or a message of [`tell`] for an installation
    /// that [`DeviceStore::device`] does not find in this tenant is
    /// [`StoreError::NotRegistered`].
    async fn commit_runs(&self, tenant: &TenantId, commit: Commit) -> Result<(), StoreError>;

    /// The row of another aggregate.
    async fn load_row(
        &self,
        tenant: &TenantId,
        area: &str,
        key: &str,
    ) -> Result<Option<Versioned<String>>, StoreError>;

    /// The keys of the rows in one group of an index with their [`Place::at`], in order, without
    /// those up to `after`.
    async fn places(
        &self,
        tenant: &TenantId,
        area: &str,
        index: &str,
        group: &str,
        after: Option<&(u64, String)>,
        limit: u32,
    ) -> Result<Vec<(u64, String)>, StoreError>;

    /// Rows of all tenants whose time is not after `until`, in order, without those up to `after`.
    async fn waking_rows(
        &self,
        area: &str,
        until: u64,
        after: Option<&WakingRow>,
        limit: u32,
    ) -> Result<Vec<WakingRow>, StoreError>;

    /// Runs of all tenants whose time is not after `now`, in order, without those up to `after`.
    async fn due(&self, now: u64, after: Option<&Due>, limit: u32) -> Result<Vec<Due>, StoreError>;

    /// Runs of all tenants that still have their content and ended not after `until`, in the order of
    /// their end, without those up to `after`.
    async fn ended(
        &self,
        until: u64,
        after: Option<&Due>,
        limit: u32,
    ) -> Result<Vec<Due>, StoreError>;

    /// Stores a run that [`Run::forget`] made with these rows, and removes its content and the
    /// messages about its attempts, all in one durable transaction. [`StoreError::Conflict`] when
    /// the stored run has not ended or has no content any more, and for the rows as in
    /// [`Self::commit_runs`].
    async fn forget_run(
        &self,
        tenant: &TenantId,
        run: &Run,
        rows: &[RowChange],
    ) -> Result<(), StoreError>;

    /// The smallest [`Run::wake`] over all tenants. It can lie in the past.
    async fn next_wake(&self) -> Result<Option<u64>, StoreError>;

    /// Listens from the moment that this returns. The result ends after the next commit that sends
    /// a message to the installation or revokes it. Read after this call and before the wait, and
    /// no news can fall between the two. It may end without news, and it may miss what another
    /// process wrote.
    async fn listen(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<News, StoreError>;

    /// Like [`Self::listen`], but the result ends after the next commit of this tenant that changes a
    /// run, a row or an action. It does not tell what changed, and several commits may be one piece
    /// of news. The commit of another process is told soon after it, or not at all when that process
    /// dies in between, so also read again after some time without news. Do not write each time that
    /// it ends: a writer hears its own commits.
    async fn listen_tenant(&self, tenant: &TenantId) -> Result<News, StoreError>;

    /// A run of this installation that has not ended. One that holds a queue comes after all that
    /// wait, so that ending them in this order starts nothing.
    async fn open_run(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<Option<RunId>, StoreError>;
}

/// `R` is [`Join::Refusal`]. A step without a [`Join`] has none.
#[derive(Debug, thiserror::Error)]
pub enum RunError<R = Infallible> {
    #[error("the run or the attempt does not exist")]
    NotFound,
    #[error("the run id is already used for a different request")]
    IdReused,
    #[error(transparent)]
    Refused(#[from] run::Refusal),
    #[error("the other aggregate refused the step")]
    JoinRefused(R),
    #[error(transparent)]
    Store(#[from] StoreError),
}

#[derive(Clone, Debug)]
pub enum Step {
    /// Creates a run with its content, and offers its first attempt when no other run holds the
    /// queue. Repeating it is a replay, whatever became of the run.
    Submit(Submission, String),
    /// A command of the Host or of the clock.
    Execute(RunId, Command),
    /// A command to an attempt of a run. What an installation says goes through here.
    Report(AttemptId, attempt::Command),
}

pub async fn submit(
    store: &dyn RunStore,
    tenant: &TenantId,
    submission: Submission,
    request: String,
    now: u64,
) -> Result<Applied, RunError> {
    apply(
        store,
        tenant,
        Step::Submit(submission, request),
        now,
        &Alone,
    )
    .await
}

pub async fn execute(
    store: &dyn RunStore,
    tenant: &TenantId,
    run: &RunId,
    command: Command,
    now: u64,
) -> Result<Applied, RunError> {
    let step = Step::Execute(run.clone(), command);
    apply(store, tenant, step, now, &Alone).await
}

pub async fn report(
    store: &dyn RunStore,
    tenant: &TenantId,
    attempt: &AttemptId,
    command: attempt::Command,
    now: u64,
) -> Result<Applied, RunError> {
    let step = Step::Report(attempt.clone(), command);
    apply(store, tenant, step, now, &Alone).await
}

/// Writes rows of another aggregate without a run. After a [`StoreError::Conflict`] nothing is
/// written, and the caller reads and decides again.
pub async fn write_rows(
    store: &dyn RunStore,
    tenant: &TenantId,
    checks: Vec<RowCheck>,
    rows: Vec<RowChange>,
) -> Result<(), StoreError> {
    let commit = Commit::new(Vec::new(), checks, rows, None)?;
    store.commit_runs(tenant, commit).await
}

/// Writes a row and tells an installation about it. See [`Mail::Row`]. The errors are those of
/// [`RunStore::commit_runs`].
pub async fn tell(
    store: &dyn RunStore,
    tenant: &TenantId,
    installation: &InstallationId,
    row: RowChange,
    version: String,
) -> Result<(), StoreError> {
    tell_with(
        store,
        tenant,
        installation,
        row,
        version,
        Vec::new(),
        Vec::new(),
    )
    .await
}

/// Writes a row together with additional checked and changed rows, and tells an installation about
/// the primary row. See [`Mail::Row`]. The errors are those of [`RunStore::commit_runs`].
pub async fn tell_with(
    store: &dyn RunStore,
    tenant: &TenantId,
    installation: &InstallationId,
    row: RowChange,
    version: String,
    checks: Vec<RowCheck>,
    extra_rows: Vec<RowChange>,
) -> Result<(), StoreError> {
    let mail = Mail::Row {
        area: row.area.clone(),
        key: row.key.clone(),
        version,
    };
    let mut rows = Vec::with_capacity(1 + extra_rows.len());
    rows.push(row);
    rows.extend(extra_rows);
    let commit = Commit::new(Vec::new(), checks, rows, Some((installation.clone(), mail)))?;
    store.commit_runs(tenant, commit).await
}

/// Removes what [`Run::forget`] lets go, and ends what its offer names. Without a change when it is
/// too early or was done before.
pub async fn forget(
    store: &dyn RunStore,
    tenant: &TenantId,
    run: &RunId,
    keep: Keep,
    now: u64,
) -> Result<(), StoreError> {
    forget_with_attempt_rows(store, tenant, run, keep, now, &[]).await
}

/// Like [`forget`], including extension rows keyed by attempt id. Clear the content
/// without reusing its revision. The caller supplies the areas that belong to the run.
pub async fn forget_with_attempt_rows(
    store: &dyn RunStore,
    tenant: &TenantId,
    run: &RunId,
    keep: Keep,
    now: u64,
    areas: &[&str],
) -> Result<(), StoreError> {
    for _ in 0..MAX_CONFLICTS {
        let Some(stored) = store.load_run(tenant, run).await? else {
            return Ok(());
        };
        let Some(content) = store.request(tenant, run).await? else {
            return Ok(());
        };
        let Some(next) = stored.forget(digest(&content)?, keep, now) else {
            return Ok(());
        };
        let mut rows = blob_rows::release(store, tenant, run, now).await?;
        for area in areas {
            for attempt in stored.attempts() {
                if let Some(row) = store.load_row(tenant, area, attempt.as_str()).await?
                    && !row.value.is_empty()
                {
                    rows.push(RowChange {
                        area: (*area).into(),
                        key: attempt.to_string(),
                        expected: Some(row.revision),
                        ..RowChange::default()
                    });
                }
            }
        }
        match store.forget_run(tenant, &next, &rows).await {
            Err(StoreError::Conflict) => {}
            written => return written,
        }
    }
    Err(StoreError::Conflict)
}

fn digest(content: &str) -> Result<Digest, StoreError> {
    let digest = BlobId::of(content.as_bytes()).to_string();
    Digest::new(digest).map_err(|error| StoreError::Backend(error.into()))
}

/// Whether the run was submitted with this content.
async fn has_content(
    store: &dyn RunStore,
    tenant: &TenantId,
    run: &Run,
    content: &str,
) -> Result<bool, StoreError> {
    if run.forgotten().is_none()
        && let Some(stored) = store.request(tenant, run.id()).await?
    {
        return Ok(stored == content);
    }
    // It may have been forgotten since it was read.
    let run = store.load_run(tenant, run.id()).await?;
    let forgotten = run.as_ref().and_then(Run::forgotten);
    Ok(forgotten == Some(&digest(content)?))
}

/// Takes one step, together with what `join` adds. A lost race reads and decides again.
pub async fn apply<J: Join + ?Sized>(
    store: &dyn RunStore,
    tenant: &TenantId,
    step: Step,
    now: u64,
    join: &J,
) -> Result<Applied, RunError<J::Refusal>> {
    let mut lost = RunError::from(StoreError::Conflict);
    'again: for _ in 0..MAX_CONFLICTS {
        let Some(change) = decide(store, tenant, &step, now).await? else {
            return Ok(Applied::Replayed);
        };
        let joined = join.join(change.change()).await;
        let joined = joined.map_err(|error| match error {
            JoinError::Refused(refusal) => RunError::JoinRefused(refusal),
            JoinError::Store(error) => error.into(),
        })?;
        let mut runs = vec![change];
        for (submission, request) in joined.submissions {
            if store.load_run(tenant, &submission.id).await?.is_some() {
                // Another writer may have made it after `join` read its rows.
                lost = RunError::IdReused;
                continue 'again;
            }
            let change = create(store, tenant, &submission, &request, now, &runs).await?;
            runs.push(change);
        }
        let commit = Commit::new(runs, joined.checks, joined.rows, None)?;
        match store.commit_runs(tenant, commit).await {
            Ok(()) => return Ok(Applied::Committed),
            Err(StoreError::Conflict) => lost = StoreError::Conflict.into(),
            Err(error) => return Err(error.into()),
        }
    }
    Err(lost)
}

/// The change of a step, or nothing when it was already taken.
async fn decide<R>(
    store: &dyn RunStore,
    tenant: &TenantId,
    step: &Step,
    now: u64,
) -> Result<Option<RunChange>, RunError<R>> {
    let (run, attempt) = match step {
        Step::Submit(submission, request) => {
            let Some(existing) = store.load_run(tenant, &submission.id).await? else {
                let change = create(store, tenant, submission, request, now, &[]).await?;
                return Ok(Some(change));
            };
            let same = existing.submission() == submission
                && has_content(store, tenant, &existing, request).await?;
            return if same {
                Ok(None)
            } else {
                Err(RunError::IdReused)
            };
        }
        Step::Execute(run, _) => (run.clone(), None),
        Step::Report(attempt, _) => {
            let found = store.load(tenant, attempt).await?;
            let run = found.and_then(|found| found.value.run().cloned());
            (run.ok_or(RunError::NotFound)?, Some(attempt))
        }
    };
    let scope = store.scope(tenant, &run, attempt).await?;
    let scope = scope.ok_or(RunError::NotFound)?;
    let state = State {
        queue: &scope.queue.value,
        run: &scope.run,
        attempt: scope.attempt.as_ref().map(|attempt| &attempt.value),
        next: scope.next.as_ref(),
    };
    let decision = match step {
        Step::Submit(..) => unreachable!("handled above"),
        Step::Execute(_, command) => state.decide(command.clone(), now)?,
        Step::Report(_, command) => state.report(command.clone(), now)?,
    };
    let Decision::Commit(change) = decision else {
        return Ok(None);
    };
    Ok(Some(RunChange {
        key: scope.run.submission().queue_key(),
        change: *change,
        queue: Some(scope.queue.revision),
        attempt: scope.attempt.map(|attempt| attempt.revision),
        request: None,
    }))
}

/// A new run, after the changes that come `earlier` in the same commit.
async fn create<R>(
    store: &dyn RunStore,
    tenant: &TenantId,
    submission: &Submission,
    request: &str,
    now: u64,
    earlier: &[RunChange],
) -> Result<RunChange, RunError<R>> {
    let key = submission.queue_key();
    let changed = earlier.iter().rev().find_map(|earlier| {
        let queue = earlier.change.queue.clone();
        let queue = queue.filter(|_| earlier.key == key)?;
        Some((Some(earlier.queue.map_or(1, |before| before + 1)), queue))
    });
    let (revision, queue) = match changed {
        Some(changed) => changed,
        None => match store.queue(tenant, &key).await? {
            Some(queue) => (Some(queue.revision), queue.value),
            None => (None, Queue::default()),
        },
    };
    Ok(RunChange {
        key,
        change: Run::submit(submission.clone(), &queue, now)?,
        queue: revision,
        attempt: None,
        request: Some(request.into()),
    })
}
