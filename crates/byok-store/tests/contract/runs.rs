//! Checks of runs and their queues. See the parent module for the rules of `open`.

use super::register::register;
use super::{claim, installation, tenant};
use async_trait::async_trait;
use byok_kernel::attempt::{self, Message, Refusal, Report};
use byok_kernel::retention::Keep;
use byok_kernel::run::{self, Change, Command, Conclusion, Home, Phase, Retry, Submission};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, Lane, RunId};
use byok_store::actions::{ActionChange, ActionStore};
use byok_store::blob_rows::{Namer, arrived, expect, names};
use byok_store::blobs::BlobId;
use byok_store::devices::Revocation;
use byok_store::runs::{
    self, Due, Join, JoinError, Joined, Place, RowChange, RowCheck, RunError, RunStore, Step,
    WakingRow, apply, execute, forget, report, submit, write_rows,
};
use byok_store::{Applied, ExecuteError, Mail, StoreError, Versioned};
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::task::JoinSet;

fn run_id(id: &str) -> RunId {
    RunId::new(id).unwrap()
}

fn attempt(id: &str) -> AttemptId {
    AttemptId::new(id).unwrap()
}

pub fn submission(id: &str) -> Submission {
    Submission {
        id: run_id(id),
        installation: installation(),
        agent: AgentId::new("agent-1").unwrap(),
        home: Home::Writer,
        wait: 1000,
        retry: Retry {
            delays: vec![10],
            failures: false,
        },
    }
}

fn complete() -> attempt::Command {
    attempt::Command::Settle {
        by: installation(),
        executor: Some(Executor::new("codex").unwrap()),
        report: Report::Completed {
            result: Digest::new("sha256:a").unwrap(),
        },
    }
}

async fn offers(store: &dyn RunStore, tenant_id: &str) -> Vec<String> {
    let mail = store
        .deliveries(&tenant(tenant_id), &installation(), 0, 100)
        .await;
    let mail = mail.unwrap().into_iter();
    mail.filter_map(|delivery| match delivery.mail {
        Mail::Attempt(Message::Offer { attempt, .. }) => Some(attempt.to_string()),
        Mail::Attempt(Message::Cancel { .. }) | Mail::Row { .. } => None,
    })
    .collect()
}

/// Repetitions of one request race each other, and repeat it after its end.
pub async fn one_run_per_request<S: RunStore + 'static>(open: impl AsyncFn() -> S) {
    let stores = [Arc::new(open().await), Arc::new(open().await)];
    let tenant = tenant("a");
    register(&*stores[0], &tenant, &installation()).await;
    let mut calls = JoinSet::new();
    for index in 0..16 {
        let (store, tenant) = (stores[index % 2].clone(), tenant.clone());
        calls.spawn(async move {
            let now = u64::try_from(index).unwrap();
            submit(&*store, &tenant, submission("r"), "content".into(), now).await
        });
    }
    let mut created = 0;
    while let Some(result) = calls.join_next().await {
        created += usize::from(result.unwrap().unwrap() == Applied::Committed);
    }
    assert_eq!(created, 1);

    let store = &*stores[0];
    let cancel = Command::Cancel {
        reason: "user".into(),
    };
    execute(store, &tenant, &run_id("r"), cancel, 20)
        .await
        .unwrap();
    let again = submit(store, &tenant, submission("r"), "content".into(), 30).await;
    assert_eq!(again.unwrap(), Applied::Replayed);
    let mut other = submission("r");
    other.agent = AgentId::new("agent-2").unwrap();
    for (submission, content) in [(submission("r"), "other"), (other, "content")] {
        let reused = submit(store, &tenant, submission, content.into(), 30).await;
        assert!(matches!(reused, Err(RunError::IdReused)), "{reused:?}");
    }
    assert_eq!(offers(store, "a").await, ["r.1"]);
    let content = store.request(&tenant, &run_id("r")).await.unwrap();
    assert_eq!(content.as_deref(), Some("content"));
}

/// The end of an attempt arrives many times while the queue behind it changes.
pub async fn one_successor<S: RunStore + 'static>(open: impl AsyncFn() -> S) {
    for round in 0..25 {
        let name = format!("tenant-{round}");
        let stores = [Arc::new(open().await), Arc::new(open().await)];
        register(&*stores[0], &tenant(&name), &installation()).await;
        for id in ["r", "s", "t"] {
            submit(&*stores[0], &tenant(&name), submission(id), "".into(), 0)
                .await
                .unwrap();
        }
        for command in [
            claim("codex"),
            attempt::Command::Start { by: installation() },
        ] {
            report(&*stores[0], &tenant(&name), &attempt("r.1"), command, 1)
                .await
                .unwrap();
        }
        let mut calls = JoinSet::new();
        for index in 0..12 {
            let (store, tenant) = (stores[index % 2].clone(), tenant(&name));
            calls.spawn(async move {
                let cancel = Command::Cancel {
                    reason: "user".into(),
                };
                match index % 3 {
                    0 => report(&*store, &tenant, &attempt("r.1"), complete(), 2).await,
                    1 => execute(&*store, &tenant, &run_id("s"), cancel, 2).await,
                    _ => submit(&*store, &tenant, submission("u"), "".into(), 2).await,
                }
            });
        }
        while let Some(result) = calls.join_next().await {
            result.unwrap().unwrap();
        }
        // The cancellation came before or after the start of `s`. In both cases `t` follows.
        let mut offers = offers(&*stores[0], &name).await;
        offers.retain(|id| id != "s.1");
        assert_eq!(offers, ["r.1", "t.1"], "round {round}");
        for (id, offered) in [("t", true), ("u", false)] {
            let run = stores[1].load_run(&tenant(&name), &run_id(id)).await;
            let phase = run.unwrap().unwrap().phase().clone();
            assert_eq!(phase == Phase::Offered, offered, "{id} is {phase:?}");
        }
    }
}

/// Runs that read a home wait only for their own lane.
pub async fn lanes<S: RunStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    let tenant = tenant("a");
    register(&store, &tenant, &installation()).await;
    for (id, lane) in [
        ("w", None),
        ("x", None),
        ("r", Some("1")),
        ("s", Some("1")),
        ("t", Some("2")),
    ] {
        let mut submission = submission(id);
        if let Some(lane) = lane {
            let lane = Lane::new(lane).unwrap();
            submission.home = Home::Reader { lane };
        }
        submit(&store, &tenant, submission, "".into(), 0)
            .await
            .unwrap();
    }
    assert_eq!(offers(&store, "a").await, ["w.1", "r.1", "t.1"]);
    // The end of a run starts the next one of its own lane, and nothing when none waits there.
    for (id, offered) in [
        ("t", &["w.1", "r.1", "t.1"][..]),
        ("r", &["w.1", "r.1", "t.1", "s.1"]),
        ("w", &["w.1", "r.1", "t.1", "s.1", "x.1"]),
    ] {
        for command in [claim("codex"), complete()] {
            report(&store, &tenant, &attempt(&format!("{id}.1")), command, 1)
                .await
                .unwrap();
        }
        assert_eq!(offers(&store, "a").await, offered, "after {id}");
    }
    // Another lane is another request.
    let reused = submit(&store, &tenant, submission("t"), "".into(), 0).await;
    assert!(matches!(reused, Err(RunError::IdReused)), "{reused:?}");
}

pub async fn isolation<S: RunStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    register(&store, &tenant("a"), &installation()).await;
    submit(&store, &tenant("a"), submission("r"), "".into(), 0)
        .await
        .unwrap();

    let foreign = tenant("b");
    let retire = Command::Retire { cause: "x".into() };
    let touched = [
        execute(&store, &foreign, &run_id("r"), retire, 1).await,
        report(&store, &foreign, &attempt("r.1"), claim("codex"), 1).await,
    ];
    for result in touched {
        assert!(matches!(result, Err(RunError::NotFound)), "{result:?}");
    }
    assert_eq!(store.load_run(&foreign, &run_id("r")).await.unwrap(), None);
    assert_eq!(store.request(&foreign, &run_id("r")).await.unwrap(), None);
    let open_run = store.open_run(&foreign, &installation()).await.unwrap();
    assert_eq!(open_run, None);
    // The next run is one of the same tenant, also when another tenant has one at an earlier place.
    let owner = tenant("a");
    let cancel = || Command::Cancel { reason: "x".into() };
    for id in ["gone", "t"] {
        submit(&store, &owner, submission(id), "".into(), 0)
            .await
            .unwrap();
    }
    execute(&store, &owner, &run_id("gone"), cancel(), 1)
        .await
        .unwrap();
    // The same names in another tenant are other runs in another queue.
    register(&store, &foreign, &installation()).await;
    for id in ["r", "s"] {
        let accepted = submit(&store, &foreign, submission(id), "other".into(), 1).await;
        assert_eq!(accepted.unwrap(), Applied::Committed);
    }
    assert_eq!(offers(&store, "b").await, ["r.1"]);
    execute(&store, &owner, &run_id("r"), cancel(), 1)
        .await
        .unwrap();
    assert_eq!(offers(&store, "a").await, ["r.1", "t.1"]);
    assert_eq!(offers(&store, "b").await, ["r.1"]);
}

/// The commands of a lone attempt would leave the run behind.
pub async fn no_way_around_the_run<S: RunStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    register(&store, &tenant("a"), &installation()).await;
    submit(&store, &tenant("a"), submission("r"), "".into(), 0)
        .await
        .unwrap();
    let around = byok_store::execute(&store, &tenant("a"), &attempt("r.1"), claim("codex")).await;
    assert!(matches!(around, Err(ExecuteError::OfRun)), "{around:?}");
    let early = report(&store, &tenant("a"), &attempt("r.1"), complete(), 0).await;
    let cause = run::Refusal::Attempt(Refusal::NotClaimed);
    assert!(matches!(early, Err(RunError::Refused(refusal)) if refusal == cause));
}

/// Arrange for the second delivery to fail mid-commit, as in `interrupted_delivery`. Here it is the
/// offer of the next run.
pub async fn interrupted_successor<S: RunStore>(
    open: impl AsyncFn() -> S,
    resume: impl AsyncFnOnce(StoreError),
) {
    let (store, reader) = (open().await, open().await);
    let tenant = tenant("a");
    register(&store, &tenant, &installation()).await;
    for id in ["r", "s"] {
        submit(&store, &tenant, submission(id), "".into(), 0)
            .await
            .unwrap();
    }
    for command in [
        claim("codex"),
        attempt::Command::Start { by: installation() },
    ] {
        report(&store, &tenant, &attempt("r.1"), command, 1)
            .await
            .unwrap();
    }
    let before = reader.scope(&tenant, &run_id("r"), None).await.unwrap();
    let error = report(&store, &tenant, &attempt("r.1"), complete(), 2).await;
    let Err(RunError::Store(error)) = error else {
        panic!("expected an interrupted commit, got {error:?}");
    };
    let after = reader.scope(&tenant, &run_id("r"), None).await.unwrap();
    assert_eq!(before, after);
    assert_eq!(reader.load(&tenant, &attempt("s.1")).await.unwrap(), None);
    resume(error).await;

    let applied = report(&store, &tenant, &attempt("r.1"), complete(), 2).await;
    assert_eq!(applied.unwrap(), Applied::Committed);
    let ended = reader.load_run(&tenant, &run_id("r")).await.unwrap();
    let result = Digest::new("sha256:a").unwrap();
    let conclusion = Conclusion::Completed { result };
    assert_eq!(ended.unwrap().conclusion(), Some(&conclusion));
    assert_eq!(offers(&reader, "a").await, ["r.1", "s.1"]);
}

/// Revokes the installation after the decision and before its commit.
struct Revoking<'a>(&'a dyn RunStore, Revocation);

#[async_trait]
impl Join for Revoking<'_> {
    type Refusal = Infallible;

    async fn join(&self, _change: &Change) -> Result<Joined, JoinError<Infallible>> {
        assert!(self.0.revoke(&self.1).await?);
        Ok(Joined::default())
    }
}

pub async fn registered_until_the_commit<S: RunStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    let refused = |result: Result<Applied, RunError>| {
        let refused = matches!(result, Err(RunError::Store(StoreError::NotRegistered)));
        assert!(refused, "{result:?}");
    };
    let owner = tenant("a");
    refused(submit(&store, &owner, submission("r"), "".into(), 0).await);
    register(&store, &owner, &installation()).await;
    refused(submit(&store, &tenant("b"), submission("r"), "".into(), 0).await);
    let accepted = submit(&store, &owner, submission("r"), "".into(), 0).await;
    assert_eq!(accepted.unwrap(), Applied::Committed);

    let revocation = Revocation {
        tenant: owner.clone(),
        installation: installation(),
        cause: "revoked".into(),
    };
    let step = Step::Submit(submission("s"), "".into());
    refused(apply(&store, &owner, step, 0, &Revoking(&store, revocation)).await);
    assert_eq!(store.load_run(&owner, &run_id("s")).await.unwrap(), None);
    // A repetition writes nothing, so it still gets the answer of the first time.
    let again = submit(&store, &owner, submission("r"), "".into(), 0).await;
    assert_eq!(again.unwrap(), Applied::Replayed);
}

pub async fn due_in_order<S: RunStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    for (name, id, submitted) in [("b", "r", 5), ("a", "s", 7), ("a", "r", 5), ("a", "t", 5)] {
        let mut submission = submission(id);
        submission.agent = AgentId::new(id).unwrap();
        register(&store, &tenant(name), &installation()).await;
        submit(&store, &tenant(name), submission, "".into(), submitted)
            .await
            .unwrap();
    }
    let mut found = Vec::new();
    let mut last: Option<Due> = None;
    loop {
        let page = store.due(1006, last.as_ref(), 2).await.unwrap();
        let Some(due) = page.last() else { break };
        last = Some(due.clone());
        found.extend(page.iter().map(|due| format!("{}{}", due.tenant, due.run)));
    }
    assert_eq!(found, ["ar", "at", "br"]);
    // A time that has passed still counts, until the run was woken.
    assert_eq!(store.next_wake().await.unwrap(), Some(1005));
    for (name, id) in [("a", "r"), ("a", "t"), ("b", "r")] {
        execute(&store, &tenant(name), &run_id(id), Command::Wake, 1006)
            .await
            .unwrap();
    }
    assert_eq!(store.next_wake().await.unwrap(), Some(1007));
}

/// What a clean-up leaves of a run still tells a repetition and a late report from new ones.
pub async fn forgotten_runs<S: RunStore>(open: impl AsyncFn() -> S) {
    let stores = [open().await, open().await];
    let store = &stores[0];
    let (a, b) = (tenant("a"), tenant("b"));
    let keep = Keep::DEFAULT;
    for tenant in [&a, &b] {
        register(store, tenant, &installation()).await;
        for id in ["r", "s"] {
            submit(store, tenant, submission(id), "content".into(), 0)
                .await
                .unwrap();
        }
        for command in [claim("codex"), complete()] {
            report(store, tenant, &attempt("r.1"), command, 5)
                .await
                .unwrap();
        }
    }
    // The offer of the run names a blob, and so does something that the run made.
    let (blob, r) = (BlobId::of(b"content"), run_id("r"));
    for tenant in [&a, &b] {
        let upload = expect(store, tenant, blob, 0).await.unwrap();
        let mut rows = vec![arrived(store, tenant, &upload, 7).await.unwrap().unwrap()];
        rows.extend([Namer::Offer(&r), Namer::Artifact(&r)].map(|namer| names(blob, namer)));
        write_rows(store, tenant, Vec::new(), rows).await.unwrap();
    }
    let namers = async |tenant| {
        let hex = blob.hex();
        let names = store.places(tenant, "blob-uses", "blob", &hex, None, 9);
        names.await.unwrap().len()
    };
    let content = async |tenant, id| store.request(tenant, &run_id(id)).await.unwrap();
    let (early, late) = (keep.after(5) - 1, keep.after(5));
    assert_eq!(store.ended(4, None, 9).await.unwrap(), []);
    let ended = store.ended(5, None, 1).await.unwrap();
    assert_eq!((&ended[0].tenant, &ended[0].run), (&a, &run_id("r")));
    let next = store.ended(5, ended.last(), 9).await.unwrap();
    assert_eq!((next.len(), &next[0].tenant), (1, &b));
    forget(store, &a, &run_id("r"), keep, early).await.unwrap();
    forget(store, &a, &run_id("s"), keep, late).await.unwrap();
    assert!(content(&a, "r").await.is_some() && content(&a, "s").await.is_some());

    // Two clean-ups at once.
    let both = stores
        .each_ref()
        .map(|store| forget(store, &a, &r, keep, late));
    let [first, second] = both;
    let (first, second) = tokio::join!(first, second);
    first.and(second).unwrap();
    assert_eq!(content(&a, "r").await, None);
    assert_eq!(offers(store, "a").await, ["s.1"]);
    assert_eq!(store.last_seq(&a, &installation()).await.unwrap(), 2);
    assert_eq!(store.ended(late, None, 9).await.unwrap(), next);
    let written = store.load_run(&a, &r).await.unwrap().unwrap();
    let again = store.forget_run(&a, &written, &[]).await;
    assert!(matches!(again, Err(StoreError::Conflict)), "{again:?}");

    let again =
        async |content: &str| submit(store, &a, submission("r"), content.into(), late).await;
    assert_eq!(again("content").await.unwrap(), Applied::Replayed);
    let other = again("other").await;
    assert!(matches!(other, Err(RunError::IdReused)), "{other:?}");
    let known = report(store, &a, &attempt("r.1"), complete(), late).await;
    assert_eq!(known.unwrap(), Applied::Replayed);
    let new = report(store, &a, &attempt("r.1"), claim("codex"), late).await;
    let refused = run::Refusal::Attempt(Refusal::AlreadySettled);
    assert!(matches!(new, Err(RunError::Refused(why)) if why == refused));

    // The same names in another tenant.
    assert!(content(&b, "r").await.is_some());
    assert_eq!((namers(&a).await, namers(&b).await), (1, 2));
    assert_eq!(offers(store, "b").await, ["r.1", "s.1"]);
}

/// Counts the runs that ended in a row of its own. It can also ask for one more run in the same
/// queue and one in another.
struct Counter<'a> {
    store: &'a dyn RunStore,
    submits: bool,
    /// Another counter wins this many races: it commits between the read and the commit of this one.
    /// Its run has a queue of its own, so nothing but the row can tell of it. In the last race it
    /// also submits.
    races: AtomicUsize,
}

#[derive(Debug, PartialEq, Eq)]
struct Full;

const FULL: usize = 5;

impl Counter<'_> {
    async fn count(&self) -> Option<Versioned<String>> {
        let row = self.store.load_row(&tenant("a"), "counter", "ended").await;
        row.unwrap()
    }

    async fn lose(&self, race: usize) {
        let winner = Counter {
            store: self.store,
            submits: race == 1,
            races: AtomicUsize::new(0),
        };
        let mut other = submission(&format!("other-{race}"));
        other.agent = AgentId::new("agent-3").unwrap();
        let (id, tenant) = (other.id.clone(), tenant("a"));
        submit(self.store, &tenant, other, "".into(), 2)
            .await
            .unwrap();
        let cancel = Command::Cancel { reason: "x".into() };
        let step = Step::Execute(id, cancel);
        let won = apply(self.store, &tenant, step, 2, &winner).await;
        assert_eq!(won.unwrap(), Applied::Committed);
    }
}

#[async_trait]
impl Join for Counter<'_> {
    type Refusal = Full;

    async fn join(&self, change: &Change) -> Result<Joined, JoinError<Full>> {
        assert!(change.runs.iter().any(|run| run.conclusion().is_some()));
        let row = self.count().await;
        let count = row.as_ref().map_or(0, |row| row.value.parse().unwrap());
        if count == FULL {
            return Err(JoinError::Refused(Full));
        }
        let races = self.races.load(Ordering::Relaxed);
        if races > 0 {
            self.races.store(races - 1, Ordering::Relaxed);
            // The winner calls this function, so its future needs a place of its own.
            Box::pin(self.lose(races)).await;
        }
        let mut elsewhere = submission(&format!("elsewhere-{count}"));
        elsewhere.agent = AgentId::new("agent-2").unwrap();
        let next = submission(&format!("next-{count}"));
        let submissions = [(next, "".into()), (elsewhere, "".into())];
        Ok(Joined {
            rows: vec![RowChange {
                area: "counter".into(),
                key: "ended".into(),
                expected: row.map(|row| row.revision),
                body: (count + 1).to_string(),
                ..RowChange::default()
            }],
            checks: Vec::new(),
            submissions: submissions.into_iter().filter(|_| self.submits).collect(),
        })
    }
}

/// The end of a run, a row of another aggregate and two new runs are one commit.
pub async fn joined_rows<S: RunStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    let tenant = tenant("a");
    register(&store, &tenant, &installation()).await;
    submit(&store, &tenant, submission("r"), "".into(), 0)
        .await
        .unwrap();
    report(&store, &tenant, &attempt("r.1"), claim("codex"), 1)
        .await
        .unwrap();
    let counter = Counter {
        store: &store,
        submits: true,
        races: AtomicUsize::new(3),
    };
    let step = Step::Report(attempt("r.1"), complete());
    for expected in [Applied::Committed, Applied::Replayed] {
        let applied = apply(&store, &tenant, step.clone(), 3, &counter).await;
        assert_eq!(applied.unwrap(), expected);
    }
    // The first race was about a new row, the second about its revision, and the third also about
    // the names of the new runs. The row counts all four ends.
    let row = counter.count().await.unwrap();
    assert_eq!((row.revision, row.value.as_str()), (4, "4"));
    let mut offers = offers(&store, "a").await;
    offers.retain(|id| !id.starts_with("other"));
    assert_eq!(offers, ["r.1", "elsewhere-2.1", "next-2.1"]);
    // Nothing of a lost try is left.
    for (id, phase) in [
        ("next-0", None),
        ("next-1", None),
        ("next-2", Some(Phase::Offered)),
        ("next-3", Some(Phase::Queued)),
        ("elsewhere-3", Some(Phase::Queued)),
    ] {
        let run = store.load_run(&tenant, &run_id(id)).await.unwrap();
        assert_eq!(run.map(|run| run.phase().clone()), phase, "{id}");
    }
    let foreign = store
        .load_row(&super::tenant("b"), "counter", "ended")
        .await;
    assert_eq!(foreign.unwrap(), None);

    // The fifth end fills the counter, and the sixth is refused with its run.
    for (id, end) in [("next-2", true), ("next-3", false)] {
        let before = store.load_run(&tenant, &run_id(id)).await.unwrap();
        let cancel = Command::Cancel { reason: "x".into() };
        let step = Step::Execute(run_id(id), cancel);
        let result = apply(&store, &tenant, step, 4, &counter).await;
        if end {
            assert_eq!(result.unwrap(), Applied::Committed);
        } else {
            assert!(matches!(result, Err(RunError::JoinRefused(Full))));
            let after = store.load_run(&tenant, &run_id(id)).await.unwrap();
            assert_eq!(after, before);
        }
    }
}

fn note(key: &str, expected: Option<u64>) -> RowChange {
    RowChange {
        area: "notes".into(),
        key: key.into(),
        expected,
        ..RowChange::default()
    }
}

fn read(key: &str, revision: u64) -> Vec<RowCheck> {
    let (area, key) = ("notes".into(), key.into());
    vec![RowCheck {
        area,
        key,
        revision,
    }]
}

/// Adds a row that depends on another one, which a writer changes in the first `races` tries.
struct Dependent<'a> {
    store: &'a dyn RunStore,
    races: AtomicUsize,
}

#[async_trait]
impl Join for Dependent<'_> {
    type Refusal = Infallible;

    async fn join(&self, _change: &Change) -> Result<Joined, JoinError<Infallible>> {
        let tenant = tenant("a");
        let seen = self.store.load_row(&tenant, "notes", "source").await?;
        let revision = seen.unwrap().revision;
        if self.races.load(Ordering::Relaxed) > 0 {
            self.races.fetch_sub(1, Ordering::Relaxed);
            let source = note("source", Some(revision));
            write_rows(self.store, &tenant, Vec::new(), vec![source]).await?;
        }
        let mut row = note("derived", None);
        row.body = revision.to_string();
        Ok(Joined {
            checks: read("source", revision),
            rows: vec![row],
            submissions: Vec::new(),
        })
    }
}

/// A commit fails when a row that it only read has changed, with a run and without one.
pub async fn checked_rows<S: RunStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    let tenant = tenant("a");
    register(&store, &tenant, &installation()).await;
    let write = async |checks, row| write_rows(&store, &tenant, checks, vec![row]).await;
    write(Vec::new(), note("source", None)).await.unwrap();
    for checks in [read("source", 2), read("missing", 1)] {
        let lost = write(checks, note("other", None)).await;
        assert!(matches!(lost, Err(StoreError::Conflict)), "{lost:?}");
    }
    let other = store.load_row(&tenant, "notes", "other").await;
    assert_eq!(other.unwrap(), None);
    write(read("source", 1), note("other", None)).await.unwrap();

    let join = Dependent {
        store: &store,
        races: AtomicUsize::new(2),
    };
    let step = Step::Submit(submission("r"), "".into());
    let applied = apply(&store, &tenant, step, 0, &join).await;
    assert_eq!(applied.unwrap(), Applied::Committed);
    let derived = store.load_row(&tenant, "notes", "derived").await.unwrap();
    let source = store.load_row(&tenant, "notes", "source").await.unwrap();
    // A check leaves the revision as it is.
    assert_eq!(source.unwrap().revision, 3);
    assert_eq!(derived.unwrap().value, "3");
}

/// The last write of a row alone says where the row is found, whichever commit it came with.
pub async fn indexed_rows<S: RunStore + ActionStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    let place = |index: &str, group: &str, at| Place {
        index: index.into(),
        group: group.into(),
        at,
    };
    let write = async |owner: &str, key: &str, expected, places, wake| {
        let row = RowChange {
            places,
            wake,
            ..note(key, expected)
        };
        write_rows(&store, &tenant(owner), Vec::new(), vec![row])
            .await
            .unwrap();
    };
    write("a", "z", None, vec![place("size", "g", 5)], Some(7)).await;
    write("a", "y", None, vec![place("size", "g", 7)], Some(5)).await;
    write("a", "x", None, vec![place("size", "g", 7)], None).await;
    let several = vec![place("size", "h", 1), place("color", "g", 2)];
    write("a", "w", None, several, Some(9)).await;
    write("b", "z", None, vec![place("size", "g", 6)], Some(5)).await;

    let found = async |index: &str, group: &str| {
        let mut found = Vec::new();
        loop {
            let owner = tenant("a");
            let page = store.places(&owner, "notes", index, group, found.last(), 2);
            let page = page.await.unwrap();
            if page.is_empty() {
                return found;
            }
            found.extend(page);
        }
    };
    let at = |at: u64, key: &str| (at, key.to_owned());
    assert_eq!(
        found("size", "g").await,
        [at(5, "z"), at(7, "x"), at(7, "y")]
    );
    assert_eq!(found("size", "h").await, [at(1, "w")]);
    assert_eq!(found("color", "g").await, [at(2, "w")]);

    let waking = async |until| {
        let mut found: Vec<WakingRow> = Vec::new();
        loop {
            let page = store.waking_rows("notes", until, found.last(), 2);
            let page = page.await.unwrap();
            if page.is_empty() {
                let name = |row: WakingRow| format!("{}{}{}", row.at, row.tenant, row.key);
                return found.into_iter().map(name).collect::<Vec<_>>();
            }
            found.extend(page);
        }
    };
    assert_eq!(waking(7).await, ["5ay", "5bz", "7az"]);

    write("a", "z", Some(1), vec![place("size", "h", 0)], None).await;
    write("a", "w", Some(1), Vec::new(), Some(6)).await;
    assert_eq!(found("size", "g").await, [at(7, "x"), at(7, "y")]);
    assert_eq!(found("size", "h").await, [at(0, "z")]);
    assert_eq!(found("color", "g").await, []);
    assert_eq!(waking(u64::MAX).await, ["5ay", "5bz", "6aw"]);

    let moved = RowChange {
        places: vec![place("size", "h", 3)],
        wake: Some(8),
        ..note("y", Some(1))
    };
    let added = RowChange {
        places: vec![place("size", "g", 1)],
        wake: Some(4),
        ..note("v", None)
    };
    let action = ActionChange {
        key: "k".into(),
        expected: None,
        body: String::new(),
        wake: None,
        rows: vec![moved, added],
        checks: vec![],
    };
    store.commit_action(&tenant("a"), action).await.unwrap();
    assert_eq!(found("size", "g").await, [at(1, "v"), at(7, "x")]);
    assert_eq!(found("size", "h").await, [at(0, "z"), at(3, "y")]);
    assert_eq!(waking(u64::MAX).await, ["4av", "5bz", "6aw", "8ay"]);
}

/// Reads scopes while another connection starts and ends the runs in them.
pub async fn one_moment<S: RunStore + 'static>(open: impl AsyncFn() -> S) {
    const RUNS: usize = 60;
    let (writer, reader) = (open().await, open().await);
    register(&writer, &tenant("a"), &installation()).await;
    let current = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let (watched, stop) = (current.clone(), done.clone());
    let reads = tokio::spawn(async move {
        let mut reads = 0;
        while !stop.load(Ordering::Relaxed) {
            let id = run_id(&format!("r{}", watched.load(Ordering::Relaxed)));
            let scope = reader.scope(&tenant("a"), &id, None).await.unwrap();
            let Some(scope) = scope else { continue };
            let phase = scope.run.phase();
            let holds = !matches!(phase, Phase::Queued | Phase::Ended { .. });
            let holder = scope.queue.value.holder.as_ref();
            assert_eq!(holder == Some(&id), holds, "{scope:?}");
            let attempt = scope.attempt.as_ref().map(|found| found.value.phase());
            let offered = matches!(attempt, Some(attempt::Phase::Offered));
            assert_eq!(offered, phase == &Phase::Offered, "{scope:?}");
            reads += 1;
        }
        reads
    });
    for number in 0..RUNS {
        current.store(number, Ordering::Relaxed);
        let id = format!("r{number}");
        let first = attempt(&format!("{id}.1"));
        submit(&writer, &tenant("a"), submission(&id), "".into(), 0)
            .await
            .unwrap();
        for command in [claim("codex"), complete()] {
            report(&writer, &tenant("a"), &first, command, 1)
                .await
                .unwrap();
        }
    }
    done.store(true, Ordering::Relaxed);
    assert!(reads.await.unwrap() > RUNS);
}

/// An installation hears of a row in the commit that writes the row, or of nothing.
pub async fn a_row_with_its_message<S: RunStore + 'static>(open: impl AsyncFn() -> S) {
    let store = open().await;
    let tenant = tenant("a");
    let row = |expected| RowChange {
        area: "area".into(),
        key: "key".into(),
        expected,
        body: "body".into(),
        ..RowChange::default()
    };
    let tell = |expected, version: &str| {
        let (store, tenant, row) = (&store, &tenant, row(expected));
        let version = version.to_owned();
        async move { runs::tell(store, tenant, &installation(), row, version).await }
    };
    assert!(matches!(
        tell(None, "1").await,
        Err(StoreError::NotRegistered)
    ));
    let found = store.load_row(&tenant, "area", "key").await.unwrap();
    assert_eq!(found, None);

    register(&store, &tenant, &installation()).await;
    let news = store.listen(&tenant, &installation()).await.unwrap();
    tell(None, "1").await.unwrap();
    news.await;
    assert!(matches!(tell(None, "2").await, Err(StoreError::Conflict)));
    tell(Some(1), "3").await.unwrap();
    let mail = store.deliveries(&tenant, &installation(), 0, 10).await;
    let mail: Vec<_> = mail
        .unwrap()
        .into_iter()
        .map(|it| (it.seq, it.mail))
        .collect();
    let told = |version: &str| Mail::Row {
        area: "area".into(),
        key: "key".into(),
        version: version.into(),
    };
    assert_eq!(mail, [(1, told("1")), (2, told("3"))]);
}

/// `tell_with` commits the primary row, checks, extra rows, and `Mail::Row` together, or nothing.
pub async fn a_row_with_checks_and_extra_rows<S: RunStore + 'static>(open: impl AsyncFn() -> S) {
    let store = open().await;
    let tenant = tenant("a");
    let primary = |expected| RowChange {
        area: "area".into(),
        key: "primary".into(),
        expected,
        body: "primary-body".into(),
        ..RowChange::default()
    };
    let extra = |key: &str, expected, body: &str| RowChange {
        area: "other".into(),
        key: key.into(),
        expected,
        body: body.into(),
        ..RowChange::default()
    };
    let guard_check = |revision| {
        vec![RowCheck {
            area: "other".into(),
            key: "guard".into(),
            revision,
        }]
    };

    // Unregistered installation rolls back primary row, extra rows, and mail.
    assert!(matches!(
        runs::tell_with(
            &store,
            &tenant,
            &installation(),
            primary(None),
            "v1".into(),
            Vec::new(),
            vec![extra("side", None, "side-body")],
        )
        .await,
        Err(StoreError::NotRegistered)
    ));
    assert_eq!(
        store.load_row(&tenant, "area", "primary").await.unwrap(),
        None
    );
    assert_eq!(
        store.load_row(&tenant, "other", "side").await.unwrap(),
        None
    );

    register(&store, &tenant, &installation()).await;
    write_rows(
        &store,
        &tenant,
        Vec::new(),
        vec![extra("guard", None, "g1")],
    )
    .await
    .unwrap();

    // Stale RowCheck rolls back primary row, extra rows, and mail.
    assert!(matches!(
        runs::tell_with(
            &store,
            &tenant,
            &installation(),
            primary(None),
            "v1".into(),
            guard_check(2),
            vec![extra("side", None, "side-body")],
        )
        .await,
        Err(StoreError::Conflict)
    ));
    assert_eq!(
        store.load_row(&tenant, "area", "primary").await.unwrap(),
        None
    );
    assert_eq!(
        store.load_row(&tenant, "other", "side").await.unwrap(),
        None
    );
    assert_eq!(store.last_seq(&tenant, &installation()).await.unwrap(), 0);

    // Extra row colliding with the primary row rolls back everything.
    assert!(matches!(
        runs::tell_with(
            &store,
            &tenant,
            &installation(),
            primary(None),
            "v1".into(),
            guard_check(1),
            vec![primary(None)],
        )
        .await,
        Err(StoreError::Conflict)
    ));
    assert_eq!(
        store.load_row(&tenant, "area", "primary").await.unwrap(),
        None
    );
    assert_eq!(store.last_seq(&tenant, &installation()).await.unwrap(), 0);

    // Valid check + extra row commits atomically with one Mail::Row for the primary row.
    runs::tell_with(
        &store,
        &tenant,
        &installation(),
        primary(None),
        "v1".into(),
        guard_check(1),
        vec![extra("side", None, "side-body")],
    )
    .await
    .unwrap();
    assert_eq!(
        store
            .load_row(&tenant, "area", "primary")
            .await
            .unwrap()
            .unwrap()
            .value,
        "primary-body"
    );
    assert_eq!(
        store
            .load_row(&tenant, "other", "side")
            .await
            .unwrap()
            .unwrap()
            .value,
        "side-body"
    );
    assert_eq!(
        store
            .load_row(&tenant, "other", "guard")
            .await
            .unwrap()
            .unwrap()
            .revision,
        1
    );
    let mail = store
        .deliveries(&tenant, &installation(), 0, 10)
        .await
        .unwrap();
    assert_eq!(
        mail.into_iter()
            .map(|it| (it.seq, it.mail))
            .collect::<Vec<_>>(),
        [(
            1,
            Mail::Row {
                area: "area".into(),
                key: "primary".into(),
                version: "v1".into(),
            },
        )]
    );
}

/// Many processes work for one installation at once, each on a queue of its own. A reader that goes
/// on after the last message it saw must not miss one.
pub async fn one_stream<S: RunStore + 'static>(open: impl AsyncFn() -> S) {
    const WRITERS: usize = 8;
    const RUNS: usize = 10;
    let reader = open().await;
    register(&reader, &tenant("a"), &installation()).await;
    let mut writers = JoinSet::new();
    for writer in 0..WRITERS {
        let store = open().await;
        writers.spawn(async move {
            for number in 0..RUNS {
                let mut submission = submission(&format!("r{writer}-{number}"));
                submission.agent = AgentId::new(format!("agent-{writer}")).unwrap();
                let first = attempt(&format!("{}.1", submission.id));
                submit(&store, &tenant("a"), submission, "".into(), 0)
                    .await
                    .unwrap();
                for command in [claim("codex"), complete()] {
                    report(&store, &tenant("a"), &first, command, 1)
                        .await
                        .unwrap();
                }
            }
        });
    }
    let (mut seen, mut last) = (0, 0);
    while seen < WRITERS * RUNS {
        let writing = !writers.is_empty();
        while writers.try_join_next().is_some_and(|end| end.is_ok()) {}
        let page = reader
            .deliveries(&tenant("a"), &installation(), last, 100)
            .await
            .unwrap();
        assert!(writing || !page.is_empty(), "{seen} messages, then none");
        for delivery in page {
            assert_eq!(delivery.seq, last + 1);
            (last, seen) = (delivery.seq, seen + 1);
        }
    }
    writers.join_all().await;
}
