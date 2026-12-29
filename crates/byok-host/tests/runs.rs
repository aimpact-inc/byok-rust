//! Runs over a real store: what the clock and a revoked installation do to them.
#![allow(clippy::unwrap_used)]

#[path = "../../byok-store/tests/contract/register.rs"]
mod register;
mod support;

use async_trait::async_trait;
use byok_host::runs::{Added, Followed, Follower, Join, Refused, Runs, Step as HostStep, Work};
use byok_kernel::attempt::{self, Message, Refusal, Report};
use byok_kernel::run::{self, Change, Conclusion, Home, Phase, Retry};
use byok_kernel::{AttemptId, Executor, InstallationId, RunId, TenantId};
use byok_store::blobs::BlobId;
use byok_store::runs::{JoinError, RowChange, RunError, RunStore as _, Step};
use byok_store::{AttemptStore, FileBlobs, Mail, SqliteStore, StoreError};
use serde_json::json;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

struct Host {
    dir: TempDir,
    store: SqliteStore,
    blobs: Arc<FileBlobs>,
    runs: Runs,
}

fn tenant(id: &str) -> TenantId {
    TenantId::new(id).unwrap()
}

fn run_id(id: &str) -> RunId {
    RunId::new(id).unwrap()
}

fn installation() -> InstallationId {
    InstallationId::new("installation-1").unwrap()
}

fn work(run: &str, agent: &str, wait: u64) -> Work {
    let retry = Retry {
        delays: vec![10],
        failures: false,
    };
    let mut offer = support::offer_payload(agent);
    offer["instruction"] = json!(format!("do {run}"));
    let work = support::work(run, installation().as_str(), &offer, Home::Writer, retry);
    Work { wait, ..work }
}

impl Host {
    fn open() -> Self {
        let dir = TempDir::new().unwrap();
        let store = SqliteStore::open(&dir.path().join("byok.sqlite")).unwrap();
        let blobs = FileBlobs::open(&dir.path().join("blobs"), support::BLOBS).unwrap();
        let blobs = Arc::new(blobs);
        let runs = Runs::alone(Arc::new(store.clone()), blobs.clone());
        Self {
            dir,
            store,
            blobs,
            runs,
        }
    }

    async fn submit(&self, tenant_id: &str, run: &str, agent: &str, now: u64) {
        self.submit_for(100, tenant_id, run, agent, now).await;
    }

    async fn submit_for(&self, wait: u64, tenant_id: &str, run: &str, agent: &str, now: u64) {
        let work = work(run, agent, wait);
        register::register(&self.store, &tenant(tenant_id), &installation()).await;
        self.runs
            .submit(&tenant(tenant_id), work, now)
            .await
            .unwrap();
    }

    async fn report(
        &self,
        tenant_id: &str,
        attempt: &str,
        command: attempt::Command,
        now: u64,
    ) -> Result<byok_store::Applied, RunError> {
        let attempt = AttemptId::new(attempt).unwrap();
        self.runs
            .report(&tenant(tenant_id), &attempt, command, None, now)
            .await
    }

    async fn phase(&self, tenant_id: &str, run: &str) -> Phase {
        let run = self.runs.get(&tenant(tenant_id), &run_id(run)).await;
        run.unwrap().unwrap().phase().clone()
    }

    async fn mail(&self, tenant_id: &str) -> Vec<String> {
        let mail = self
            .store
            .deliveries(&tenant(tenant_id), &installation(), 0, 100)
            .await;
        let mail = mail.unwrap().into_iter();
        mail.map(|delivery| match delivery.mail {
            Mail::Attempt(Message::Offer { attempt, .. }) => format!("offer {attempt}"),
            Mail::Attempt(Message::Cancel { attempt, reason }) => {
                format!("cancel {attempt} {reason}")
            }
            Mail::Row { .. } => unreachable!(),
        })
        .collect()
    }
}

fn claim() -> attempt::Command {
    attempt::Command::Claim {
        by: installation(),
        executor: Executor::new("codex").unwrap(),
    }
}

fn busy() -> attempt::Command {
    attempt::Command::Settle {
        by: installation(),
        executor: None,
        report: Report::Declined {
            reason: "agent_home_writer_busy".into(),
            retryable: true,
        },
    }
}

fn ended(conclusion: Conclusion) -> Phase {
    Phase::Ended { conclusion }
}

#[tokio::test]
async fn the_clock_starts_retries_and_ends_what_nobody_claimed() {
    let host = Host::open();
    host.submit("a", "r", "agent-1", 0).await;
    host.submit("a", "s", "agent-1", 1).await;
    host.submit("b", "r", "agent-1", 2).await;
    host.report("b", "r.1", claim(), 3).await.unwrap();
    host.report("a", "r.1", busy(), 5).await.unwrap();
    assert_eq!(host.runs.next_wake().await.unwrap(), Some(15));

    assert_eq!(host.runs.advance(14).await.unwrap().len(), 0);
    assert_eq!(host.phase("a", "r").await, Phase::Waiting { until: 15 });
    host.runs.advance(15).await.unwrap();
    assert_eq!(host.phase("a", "r").await, Phase::Offered);
    // `s` waited all the time behind `r`, whose deadline comes first.
    assert_eq!(host.runs.next_wake().await.unwrap(), Some(100));
    host.runs.advance(100).await.unwrap();
    assert_eq!(host.phase("a", "r").await, ended(Conclusion::Expired));
    assert_eq!(host.phase("a", "s").await, Phase::Offered);
    let late = host.report("a", "r.2", claim(), 100).await;
    let cancelled = run::Refusal::Attempt(Refusal::Cancelled);
    assert!(matches!(late, Err(RunError::Refused(refusal)) if refusal == cancelled));

    host.runs.advance(1000).await.unwrap();
    assert_eq!(host.phase("a", "s").await, ended(Conclusion::Expired));
    // Work that was claimed in time goes on.
    assert_eq!(host.phase("b", "r").await, Phase::Working);
    assert_eq!(host.runs.next_wake().await.unwrap(), None);
    assert_eq!(
        host.mail("a").await,
        [
            "offer r.1",
            "offer r.2",
            "cancel r.2 expired",
            "offer s.1",
            "cancel s.1 expired"
        ]
    );
    let served = AttemptId::new("r.2").unwrap();
    let offer = host.runs.offer(&tenant("a"), &served).await.unwrap();
    assert_eq!(offer, Some(work("r", "agent-1", 100).offer));
}

#[tokio::test]
async fn one_broken_run_stops_no_other_run() {
    let host = Host::open();
    // More than one page of runs is due.
    for number in 0..70 {
        let name = format!("r{number:02}");
        host.submit("a", &name, &name, 0).await;
    }
    let control = rusqlite::Connection::open(host.dir.path().join("byok.sqlite")).unwrap();
    let damage = "UPDATE runs SET body = '{}' WHERE id IN ('r00', 'r63')";
    assert_eq!(control.execute(damage, []).unwrap(), 2);

    let failed = host.runs.advance(100).await.unwrap();
    let failed: Vec<_> = failed.iter().map(|(due, _)| due.run.as_str()).collect();
    assert_eq!(failed, ["r00", "r63"]);
    assert_eq!(host.phase("a", "r69").await, ended(Conclusion::Expired));
    // They stay due.
    assert_eq!(host.runs.next_wake().await.unwrap(), Some(100));
}

#[tokio::test]
async fn work_that_is_already_due_is_not_forgotten() {
    let host = Host::open();
    host.submit("a", "r", "agent-1", 0).await;
    host.report("a", "r.1", busy(), 5).await.unwrap();
    // Another request arrives in the moment of the retry, before the clock ran.
    host.submit("a", "s", "agent-2", 15).await;
    assert_eq!(host.runs.next_wake().await.unwrap(), Some(15));
    host.runs.advance(15).await.unwrap();
    assert_eq!(host.phase("a", "r").await, Phase::Offered);

    // `t` gets the queue only after its deadline.
    host.submit("a", "t", "agent-1", 16).await;
    host.report("a", "r.2", claim(), 17).await.unwrap();
    host.report("a", "s.1", claim(), 17).await.unwrap();
    let interrupted = attempt::Command::Settle {
        by: installation(),
        executor: Some(Executor::new("codex").unwrap()),
        report: Report::Interrupted,
    };
    host.report("a", "r.2", interrupted, 200).await.unwrap();
    // `u` may not wait at all.
    host.submit_for(0, "a", "u", "agent-3", 200).await;
    for run in ["t", "u"] {
        assert_eq!(host.phase("a", run).await, Phase::Waiting { until: 200 });
    }
    let wake = host.runs.next_wake().await.unwrap();
    assert!(wake.is_some_and(|wake| wake <= 200), "{wake:?}");
    host.runs.advance(200).await.unwrap();
    for run in ["t", "u"] {
        assert_eq!(host.phase("a", run).await, ended(Conclusion::Expired));
    }
    assert_eq!(host.runs.next_wake().await.unwrap(), None);
}

#[tokio::test]
async fn a_revoked_installation_leaves_no_open_run() {
    let host = Host::open();
    for (run, agent) in [("r", "1"), ("s", "1"), ("t", "1"), ("u", "2"), ("v", "3")] {
        host.submit("a", run, agent, 0).await;
    }
    host.submit("b", "r", "1", 0).await;
    host.report("a", "r.1", claim(), 1).await.unwrap();
    host.report("a", "v.1", claim(), 1).await.unwrap();
    let reason = "user".to_owned();
    host.runs
        .cancel(&tenant("a"), &run_id("v"), reason, 2)
        .await
        .unwrap();
    assert_eq!(host.phase("a", "v").await, Phase::Stopping);

    for _ in 0..2 {
        host.runs
            .retire(&tenant("a"), &installation(), "revoked", 3)
            .await
            .unwrap();
    }
    for (run, reason) in [
        ("r", "revoked"),
        ("s", "revoked"),
        ("t", "revoked"),
        ("u", "revoked"),
        ("v", "user"),
    ] {
        let reason = Some(reason.to_owned());
        assert_eq!(
            host.phase("a", run).await,
            ended(Conclusion::Cancelled { reason }),
            "{run}"
        );
    }
    // Nothing was offered to the installation after its revocation.
    let offers = ["offer r.1", "offer u.1", "offer v.1", "cancel v.1 user"];
    assert_eq!(host.mail("a").await, offers);
    assert_eq!(host.phase("b", "r").await, Phase::Offered);

    // A damaged store lists a run that ended. That is an error and not an endless loop.
    let control = rusqlite::Connection::open(host.dir.path().join("byok.sqlite")).unwrap();
    let damage = "UPDATE runs SET queued_at = 9 WHERE tenant = 'a' AND id = 'r'";
    assert_eq!(control.execute(damage, []).unwrap(), 1);
    let (tenant, installation) = (tenant("a"), installation());
    let endless = host.runs.retire(&tenant, &installation, "revoked", 4).await;
    assert!(matches!(endless, Err(RunError::Store(_))), "{endless:?}");
}

/// Counts every step in a row of its own, and once asks for more work.
struct Counter {
    steps: Mutex<Vec<&'static str>>,
    more: Mutex<Option<Work>>,
}

#[async_trait]
impl Follower for Counter {
    async fn follow(&self, step: Followed<'_>) -> Result<Added, StoreError> {
        let kind = match step.step {
            Step::Submit(..) => "submit",
            Step::Execute(_, run::Command::Cancel { .. }) => "cancel",
            Step::Execute(_, run::Command::Wake) => "wake",
            Step::Execute(_, run::Command::Retire { .. }) => "retire",
            Step::Report(..) => "report",
        };
        self.steps.lock().unwrap().push(kind);
        let row = step.store.load_row(step.tenant, "counter", "steps").await?;
        let count = row.as_ref().map_or(0, |row| row.revision);
        let count = RowChange {
            area: "counter".into(),
            key: "steps".into(),
            expected: row.map(|row| row.revision),
            body: (count + 1).to_string(),
            ..RowChange::default()
        };
        Ok(Added {
            rows: vec![count],
            work: self.more.lock().unwrap().take().into_iter().collect(),
            ..Added::default()
        })
    }
}

#[tokio::test]
async fn whoever_changes_a_run_the_follower_writes_in_the_same_commit() {
    let host = Host::open();
    let counter = Arc::new(Counter {
        steps: Mutex::default(),
        more: Mutex::default(),
    });
    let store = Arc::new(host.store.clone());
    let runs = Runs::new(store, host.blobs.clone(), counter.clone());
    let owner = tenant("a");
    register::register(&host.store, &owner, &installation()).await;
    for run in ["r", "s", "t"] {
        runs.submit(&owner, work(run, run, 100), 0).await.unwrap();
    }
    let first = AttemptId::new("r.1").unwrap();
    for _ in 0..2 {
        // A replay is no step.
        runs.report(&owner, &first, claim(), None, 1).await.unwrap();
    }
    let cancelled = runs.cancel(&owner, &run_id("s"), "user".into(), 2).await;
    cancelled.unwrap();
    assert!(runs.advance(100).await.unwrap().is_empty());
    let retired = runs.retire(&owner, &installation(), "revoked", 101).await;
    retired.unwrap();
    let count = host.store.load_row(&owner, "counter", "steps").await;
    let steps = std::mem::take(&mut *counter.steps.lock().unwrap());
    assert_eq!(count.unwrap().unwrap().value, steps.len().to_string());
    let expected = [
        "submit", "submit", "submit", "report", "cancel", "wake", "retire",
    ];
    assert_eq!(steps, expected);
}

#[tokio::test]
async fn work_that_a_follower_adds_passes_the_check_of_its_blobs() {
    let host = Host::open();
    let counter = Arc::new(Counter {
        steps: Mutex::default(),
        more: Mutex::default(),
    });
    let store = Arc::new(host.store.clone());
    let runs = Runs::new(store, host.blobs.clone(), counter.clone());
    let owner = tenant("a");
    register::register(&host.store, &owner, &installation()).await;
    let id = BlobId::of(b"long");
    let mut offer = support::offer_payload("next");
    offer["instruction"] = json!({ "blobRef": {
        "blobId": id.to_string(),
        "contentHash": id.to_string(),
        "size": 4,
        "contentType": "text/plain",
    } });
    let device = installation();
    let next = support::work(
        "next",
        device.as_str(),
        &offer,
        Home::Writer,
        Retry::default(),
    );
    *counter.more.lock().unwrap() = Some(next.clone());
    // The user of this run did not ask for the other one, so this is no refusal.
    let failed = runs.submit(&owner, work("r", "r", 100), 0).await;
    assert!(matches!(failed, Err(RunError::Store(_))), "{failed:?}");
    assert!(runs.get(&owner, &run_id("r")).await.unwrap().is_none());

    runs.put(&owner, b"long", 0).await.unwrap();
    *counter.more.lock().unwrap() = Some(next);
    runs.submit(&owner, work("r", "r", 100), 0).await.unwrap();
    assert!(runs.get(&owner, &run_id("next")).await.unwrap().is_some());
    let key = format!("{device}/{}", id.hex());
    let row = host.store.load_row(&owner, "blob-readers", &key).await;
    assert_eq!(row.unwrap().unwrap().value, "text/plain");
}

fn sealed_input_envelope() -> serde_json::Value {
    json!({
        "v": 2,
        "suite": "byok-sealed-v1.hkdf-sha256.aes-256-gcm",
        "category": "task-input",
        "scope": { "id": "scope-1", "epoch": 3, "keyId": "kkkkkkkkkkkkkkkkkkkkkk" },
        "chainHead": {
            "seq": 1,
            "hash": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        },
        "sender": "sssssssssssssssssssssssssssssssssssssssssss",
        "salt": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        "nonce": "AAAAAAAAAAAAAAAA",
        "paddedLength": 256,
        "contentMac": "hmac-sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        "sig": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        "ciphertext": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    })
}

fn sealed_input_offer(agent: &str, routine: bool) -> serde_json::Value {
    let mut offer = support::offer_payload(agent);
    offer.as_object_mut().unwrap().remove("instruction");
    offer["sealing"] = json!({
        "scopeId": "scope-1",
        "epoch": 3,
        "categories": ["task-input", "task-output"],
    });
    offer["sealed"] = sealed_input_envelope();
    if routine {
        offer["routineRef"] = json!({
            "routineId": "r",
            "definitionVersion": 0,
            "notAfter": "2026-02-28T23:59:59.999Z",
        });
    }
    offer
}

fn sealed_output_offer(agent: &str) -> serde_json::Value {
    let mut offer = support::offer_payload(agent);
    offer["sealing"] = json!({
        "scopeId": "scope-1",
        "epoch": 3,
        "categories": ["task-output"],
    });
    offer
}

struct AddWork(Mutex<Option<Work>>);

#[async_trait]
impl Join for AddWork {
    type Refusal = Infallible;

    async fn join(&self, _: &Change) -> Result<Added, JoinError<Infallible>> {
        Ok(Added {
            work: self.0.lock().unwrap().take().into_iter().collect(),
            ..Added::default()
        })
    }
}

#[tokio::test]
async fn task_bound_sealed_offer_rejects_retries_and_writes_nothing() {
    let host = Host::open();
    let owner = tenant("a");
    let device = installation();
    register::register(&host.store, &owner, &device).await;
    let no_retry = Retry {
        delays: Vec::new(),
        failures: false,
    };
    let custom_retry = Retry {
        delays: vec![10],
        failures: false,
    };

    let bound = sealed_input_offer("agent-1", false);
    for (run, retry) in [
        ("default-retry", Retry::default()),
        ("custom-retry", custom_retry.clone()),
    ] {
        let candidate = support::work(run, device.as_str(), &bound, Home::Writer, retry);
        let refused = host.runs.submit(&owner, candidate, 0).await;
        assert!(
            matches!(refused, Err(RunError::JoinRefused(Refused::SealedRetry))),
            "{refused:?}"
        );
        assert!(host.runs.get(&owner, &run_id(run)).await.unwrap().is_none());
    }
    assert!(host.mail("a").await.is_empty());

    // `Added::work` from `Join::join` refuses the same combination without committing either run.
    let joined_work = support::work(
        "joined-sealed",
        device.as_str(),
        &bound,
        Home::Writer,
        Retry::default(),
    );
    let join = AddWork(Mutex::new(Some(joined_work)));
    let step = HostStep::Submit(Box::new(work("parent-join", "agent-1", 100)));
    let refused = host.runs.apply(&owner, step, 0, &join).await;
    assert!(
        matches!(refused, Err(RunError::JoinRefused(Refused::SealedRetry))),
        "{refused:?}"
    );
    assert!(
        host.runs
            .get(&owner, &run_id("parent-join"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        host.runs
            .get(&owner, &run_id("joined-sealed"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(host.mail("a").await.is_empty());

    // `Added::work` from `Follower::follow` becomes a backend store error and commits nothing.
    let counter = Arc::new(Counter {
        steps: Mutex::default(),
        more: Mutex::new(Some(support::work(
            "followed-sealed",
            device.as_str(),
            &bound,
            Home::Writer,
            Retry::default(),
        ))),
    });
    let followed_runs = Runs::new(Arc::new(host.store.clone()), host.blobs.clone(), counter);
    let failed = followed_runs
        .submit(&owner, work("parent-follow", "agent-1", 100), 0)
        .await;
    assert!(matches!(failed, Err(RunError::Store(_))), "{failed:?}");
    assert!(
        host.runs
            .get(&owner, &run_id("parent-follow"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        host.runs
            .get(&owner, &run_id("followed-sealed"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(host.mail("a").await.is_empty());

    // Without retries, the same task-bound sealed offer is accepted.
    let ok_bound = support::work(
        "bound-once",
        device.as_str(),
        &bound,
        Home::Writer,
        no_retry,
    );
    host.runs.submit(&owner, ok_bound, 0).await.unwrap();
    assert!(
        host.runs
            .get(&owner, &run_id("bound-once"))
            .await
            .unwrap()
            .is_some()
    );

    // Routine templates and output-only sealed offers may still carry retries.
    let routine = sealed_input_offer("agent-2", true);
    let ok_routine = support::work(
        "routine-retry",
        device.as_str(),
        &routine,
        Home::Writer,
        Retry::default(),
    );
    host.runs.submit(&owner, ok_routine, 0).await.unwrap();
    assert!(
        host.runs
            .get(&owner, &run_id("routine-retry"))
            .await
            .unwrap()
            .is_some()
    );

    let output_only = sealed_output_offer("agent-3");
    let ok_output = support::work(
        "output-retry",
        device.as_str(),
        &output_only,
        Home::Writer,
        custom_retry,
    );
    host.runs.submit(&owner, ok_output, 0).await.unwrap();
    assert!(
        host.runs
            .get(&owner, &run_id("output-retry"))
            .await
            .unwrap()
            .is_some()
    );
}
