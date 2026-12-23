//! Checks shared by all backends. Each check gets an empty database. Every call to
//! `open` must return an independent connection to that same database.

pub mod actions;
pub mod devices;
pub mod register;
pub mod runs;

use async_trait::async_trait;
use byok_kernel::attempt::{Attempt, Command, Message, Outcome, Phase, Refusal, Report};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId, TenantId};
use byok_store::{
    Applied, AttemptStore, Change, Delivery, ExecuteError, Mail, StoreError, Versioned, execute,
    offer,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Barrier;
use tokio::task::JoinSet;

pub fn tenant(id: &str) -> TenantId {
    TenantId::new(id).unwrap()
}

fn attempt_id() -> AttemptId {
    AttemptId::new("attempt-1").unwrap()
}

pub fn installation() -> InstallationId {
    InstallationId::new("installation-1").unwrap()
}

async fn offer_to(
    agent: &str,
    store: &dyn AttemptStore,
    tenant: &TenantId,
) -> Result<Applied, ExecuteError> {
    let agent = AgentId::new(agent).unwrap();
    offer(store, tenant, attempt_id(), installation(), agent).await
}

fn claim(executor: &str) -> Command {
    Command::Claim {
        by: installation(),
        executor: Executor::new(executor).unwrap(),
    }
}

pub async fn offer_and_replay<S: AttemptStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    let tenant = tenant("a");
    for expected in [Applied::Committed, Applied::Replayed] {
        let applied = offer_to("agent-1", &store, &tenant).await.unwrap();
        assert_eq!(applied, expected);
    }
    assert!(matches!(
        offer_to("agent-2", &store, &tenant).await,
        Err(ExecuteError::IdReused)
    ));
    let mail = store
        .deliveries(&tenant, &installation(), 0, 10)
        .await
        .unwrap();
    assert_eq!(mail.len(), 1);
    assert_eq!(mail[0].seq, 1);
    assert!(matches!(mail[0].mail, Mail::Attempt(Message::Offer { .. })));
}

// Hold the initial reads until every contender has the same revision. Conflict
// retries must be able to reload without waiting for the winner a second time.
struct Contender<'a> {
    store: &'a dyn AttemptStore,
    ready: &'a Barrier,
    first: AtomicBool,
}

#[async_trait]
impl AttemptStore for Contender<'_> {
    async fn load(
        &self,
        tenant: &TenantId,
        id: &AttemptId,
    ) -> Result<Option<Versioned<Attempt>>, StoreError> {
        let value = self.store.load(tenant, id).await;
        if self.first.swap(false, Ordering::Relaxed) {
            tokio::time::timeout(Duration::from_secs(30), self.ready.wait())
                .await
                .expect("not all contenders reached the first read");
        }
        value
    }

    async fn commit(&self, tenant: &TenantId, change: Change) -> Result<(), StoreError> {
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

pub async fn concurrent_claims<S: AttemptStore + 'static>(open: impl AsyncFn() -> S) {
    const CLAIMS: usize = 16;
    for round in 0..50 {
        let tenant = tenant(&format!("tenant-{round}"));
        let stores = [Arc::new(open().await), Arc::new(open().await)];
        offer_to("agent-1", stores[0].as_ref(), &tenant)
            .await
            .unwrap();

        let ready = Arc::new(Barrier::new(CLAIMS));
        let mut claims = JoinSet::new();
        for index in 0..CLAIMS {
            let store = stores[index % stores.len()].clone();
            let tenant = tenant.clone();
            let ready = ready.clone();
            claims.spawn(async move {
                let contender = Contender {
                    store: store.as_ref(),
                    ready: &ready,
                    first: AtomicBool::new(true),
                };
                let command = claim(&format!("runtime-{index}"));
                execute(&contender, &tenant, &attempt_id(), command).await
            });
        }
        let mut won = 0;
        while let Some(result) = claims.join_next().await {
            match result.unwrap() {
                Ok(Applied::Committed) => won += 1,
                Err(ExecuteError::Refused(Refusal::ExecutorMismatch)) => {}
                other => panic!("round {round}: unexpected claim result: {other:?}"),
            }
        }
        assert_eq!(won, 1, "round {round}");
    }
}

pub async fn cancellation_survives_reopen<S: AttemptStore>(open: impl AsyncFn() -> S) {
    let tenant = tenant("a");
    {
        let store = open().await;
        offer_to("agent-1", &store, &tenant).await.unwrap();
        for command in [
            claim("codex"),
            Command::Start { by: installation() },
            Command::Cancel {
                reason: "user".into(),
            },
        ] {
            execute(&store, &tenant, &attempt_id(), command)
                .await
                .unwrap();
        }
    }
    let store = open().await;
    let late = Command::Settle {
        by: installation(),
        executor: Some(Executor::new("codex").unwrap()),
        report: Report::Completed {
            result: Digest::new("sha256:a").unwrap(),
        },
    };
    execute(&store, &tenant, &attempt_id(), late).await.unwrap();

    let stored = store.load(&tenant, &attempt_id()).await.unwrap().unwrap();
    assert!(matches!(stored.value.phase(), Phase::Settled { .. }));
    assert_eq!(
        stored.value.outcome(),
        Some(Outcome::Cancelled {
            reason: Some("user")
        })
    );
    let mail = store
        .deliveries(&tenant, &installation(), 1, 10)
        .await
        .unwrap();
    assert_eq!(mail.len(), 1, "only the cancel message follows the offer");
    assert_eq!(mail[0].seq, 2);
}

pub async fn tenant_isolation<S: AttemptStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    offer_to("agent-1", &store, &tenant("a")).await.unwrap();

    let foreign = tenant("b");
    assert!(matches!(
        execute(&store, &foreign, &attempt_id(), claim("codex")).await,
        Err(ExecuteError::NotFound)
    ));
    let mail = store.deliveries(&foreign, &installation(), 0, 10).await;
    assert_eq!(mail.unwrap(), []);
}

/// Arrange for the second delivery to fail mid-commit. `resume` checks that it was the
/// injected failure and removes it so a retry can prove that no sequence number was used.
pub async fn interrupted_delivery<S: AttemptStore>(
    open: impl AsyncFn() -> S,
    resume: impl AsyncFnOnce(StoreError),
) {
    let tenant = tenant("a");
    let id = attempt_id();
    let cancel = Command::Cancel {
        reason: "user".into(),
    };
    let store = open().await;
    offer_to("agent-1", &store, &tenant).await.unwrap();
    let before = store.load(&tenant, &id).await.unwrap().unwrap();
    let mail = store
        .deliveries(&tenant, &installation(), 0, 10)
        .await
        .unwrap();
    let error = execute(&store, &tenant, &id, cancel.clone())
        .await
        .unwrap_err();
    let ExecuteError::Store(error) = error else {
        panic!("expected an interrupted commit, got {error:?}");
    };
    // Verify through another connection while the original is still live. Closing
    // the writer could otherwise roll back a transaction that the adapter left open.
    let reader = open().await;
    assert_eq!(reader.load(&tenant, &id).await.unwrap(), Some(before));
    assert_eq!(
        reader
            .deliveries(&tenant, &installation(), 0, 10)
            .await
            .unwrap(),
        mail
    );
    resume(error).await;
    assert_eq!(
        execute(&store, &tenant, &id, cancel).await.unwrap(),
        Applied::Committed
    );
    let next = reader
        .deliveries(&tenant, &installation(), 1, 10)
        .await
        .unwrap();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].seq, 2);
    assert!(matches!(
        next[0].mail,
        Mail::Attempt(Message::Cancel { .. })
    ));
}
