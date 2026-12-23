//! Runs over a real store: what the clock and a revoked installation do to them.
#![allow(clippy::unwrap_used)]

#[path = "../../byok-store/tests/contract/register.rs"]
mod register;

use byok_host::runs::Runs;
use byok_kernel::attempt::{self, Message, Refusal, Report};
use byok_kernel::run::{self, Conclusion, Home, Phase, Retry, Submission};
use byok_kernel::{AgentId, AttemptId, Executor, InstallationId, RunId, TenantId};
use byok_store::runs::RunError;
use byok_store::{AttemptStore, SqliteStore};
use std::sync::Arc;
use tempfile::TempDir;

struct Host {
    dir: TempDir,
    store: SqliteStore,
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

impl Host {
    fn open() -> Self {
        let dir = TempDir::new().unwrap();
        let store = SqliteStore::open(&dir.path().join("byok.sqlite")).unwrap();
        let runs = Runs::new(Arc::new(store.clone()));
        Self { dir, store, runs }
    }

    async fn submit(&self, tenant_id: &str, run: &str, agent: &str, now: u64) {
        self.submit_for(100, tenant_id, run, agent, now).await;
    }

    async fn submit_for(&self, wait: u64, tenant_id: &str, run: &str, agent: &str, now: u64) {
        let submission = Submission {
            id: run_id(run),
            installation: installation(),
            agent: AgentId::new(agent).unwrap(),
            home: Home::Writer,
            wait,
            retry: Retry {
                delays: vec![10],
                failures: false,
            },
        };
        register::register(&self.store, &tenant(tenant_id), &installation()).await;
        self.runs
            .submit(&tenant(tenant_id), submission, format!("do {run}"), now)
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
            .report(&tenant(tenant_id), &attempt, command, now)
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
        mail.map(|delivery| match delivery.message {
            Message::Offer { attempt, .. } => format!("offer {attempt}"),
            Message::Cancel { attempt, reason } => format!("cancel {attempt} {reason}"),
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
    let request = host.runs.request(&tenant("a"), &served).await.unwrap();
    assert_eq!(request.as_deref(), Some("do r"));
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
