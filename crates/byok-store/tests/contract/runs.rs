//! Checks of runs and their queues. See the parent module for the rules of `open`.

use super::register::register;
use super::{claim, installation, tenant};
use async_trait::async_trait;
use byok_kernel::attempt::{self, Message, Refusal, Report};
use byok_kernel::run::{self, Change, Command, Conclusion, Phase, Retry, Submission};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, RunId};
use byok_store::devices::Revocation;
use byok_store::runs::{
    Due, Join, Joined, RowChange, RunError, RunStore, Step, apply, execute, report, submit,
};
use byok_store::{Applied, ExecuteError, StoreError, Versioned};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::task::JoinSet;

fn run_id(id: &str) -> RunId {
    RunId::new(id).unwrap()
}

fn attempt(id: &str) -> AttemptId {
    AttemptId::new(id).unwrap()
}

fn submission(id: &str) -> Submission {
    Submission {
        id: run_id(id),
        installation: installation(),
        agent: AgentId::new("agent-1").unwrap(),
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
    mail.filter_map(|delivery| match delivery.message {
        Message::Offer { attempt, .. } => Some(attempt.to_string()),
        Message::Cancel { .. } => None,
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
    // The same names in another tenant are another run in another queue.
    register(&store, &foreign, &installation()).await;
    let accepted = submit(&store, &foreign, submission("r"), "other".into(), 0).await;
    assert_eq!(accepted.unwrap(), Applied::Committed);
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
    async fn join(&self, _change: &Change) -> Result<Joined, StoreError> {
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

/// Counts the runs that ended in a row of its own, and asks for one more run in the same queue and
/// one in another.
struct Counter<'a> {
    store: &'a dyn RunStore,
    /// Another writer changes the row between the first read and the commit.
    raced: AtomicBool,
}

impl Counter<'_> {
    async fn count(&self) -> Option<Versioned<String>> {
        let row = self.store.load_row(&tenant("a"), "counter", "ended").await;
        row.unwrap()
    }
}

#[async_trait]
impl Join for Counter<'_> {
    async fn join(&self, change: &Change) -> Result<Joined, StoreError> {
        assert!(change.runs.iter().any(|run| run.conclusion().is_some()));
        let row = self.count().await;
        let count = row.as_ref().map_or(0, |row| row.value.parse().unwrap());
        if !self.raced.swap(true, Ordering::Relaxed) {
            let other = Counter {
                store: self.store,
                raced: AtomicBool::new(true),
            };
            let submitted = submission("other");
            let store = self.store;
            submit(store, &tenant("a"), submitted, "".into(), 2)
                .await
                .unwrap();
            let cancel = Command::Cancel { reason: "x".into() };
            let step = Step::Execute(run_id("other"), cancel);
            apply(store, &tenant("a"), step, 2, &other).await.unwrap();
        }
        let mut elsewhere = submission(&format!("elsewhere-{count}"));
        elsewhere.agent = AgentId::new("agent-2").unwrap();
        Ok(Joined {
            rows: vec![RowChange {
                area: "counter".into(),
                key: "ended".into(),
                expected: row.map(|row| row.revision),
                body: (count + 1).to_string(),
            }],
            submissions: vec![
                (submission(&format!("next-{count}")), "".into()),
                (elsewhere, "".into()),
            ],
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
    for command in [
        claim("codex"),
        attempt::Command::Start { by: installation() },
    ] {
        report(&store, &tenant, &attempt("r.1"), command, 1)
            .await
            .unwrap();
    }
    let counter = Counter {
        store: &store,
        raced: AtomicBool::new(false),
    };
    let step = Step::Report(attempt("r.1"), complete());
    for expected in [Applied::Committed, Applied::Replayed] {
        let applied = apply(&store, &tenant, step.clone(), 3, &counter).await;
        assert_eq!(applied.unwrap(), expected);
    }
    // The race was lost once. The row counts both ends, and nothing of the lost try is left.
    let row = counter.count().await.unwrap();
    assert_eq!((row.revision, row.value.as_str()), (2, "2"));
    assert_eq!(
        offers(&store, "a").await,
        ["r.1", "elsewhere-0.1", "next-0.1"]
    );
    for (id, offered) in [("next-0", true), ("next-1", false), ("elsewhere-1", false)] {
        let run = store.load_run(&tenant, &run_id(id)).await.unwrap();
        assert_eq!(run.unwrap().phase() == &Phase::Offered, offered, "{id}");
    }
    let foreign = store
        .load_row(&super::tenant("b"), "counter", "ended")
        .await;
    assert_eq!(foreign.unwrap(), None);
}
