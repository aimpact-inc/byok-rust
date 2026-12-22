//! Every check below runs against a real file. A second backend must pass the same checks.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

use byok_kernel::attempt::{Command, Message, Outcome, Phase, Refusal, Report};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId, TenantId};
use byok_store::{Applied, AttemptStore, ExecuteError, SqliteStore, StoreError, execute, offer};
use tempfile::TempDir;

fn tenant(id: &str) -> TenantId {
    TenantId::new(id).unwrap()
}

fn attempt_id() -> AttemptId {
    AttemptId::new("attempt-1").unwrap()
}

fn installation() -> InstallationId {
    InstallationId::new("installation-1").unwrap()
}

async fn offer_to(
    agent: &str,
    store: &SqliteStore,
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

fn open(dir: &TempDir) -> SqliteStore {
    SqliteStore::open(&dir.path().join("byok.sqlite")).unwrap()
}

#[tokio::test]
async fn an_offer_and_its_message_commit_together_and_a_replay_writes_nothing() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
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
    assert!(matches!(mail[0].message, Message::Offer { .. }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_claims_have_one_winner() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    let tenant = tenant("a");
    offer_to("agent-1", &store, &tenant).await.unwrap();

    let claims: Vec<_> = (0..16)
        .map(|index| {
            let (store, tenant) = (store.clone(), tenant.clone());
            tokio::spawn(async move {
                let command = claim(&format!("runtime-{index}"));
                execute(&store, &tenant, &attempt_id(), command).await
            })
        })
        .collect();
    let mut won = 0;
    for claim in claims {
        match claim.await.unwrap() {
            Ok(Applied::Committed) => won += 1,
            Err(ExecuteError::Refused(Refusal::ExecutorMismatch)) => {}
            other => panic!("unexpected claim result: {other:?}"),
        }
    }
    assert_eq!(won, 1);
}

#[tokio::test]
async fn a_cancellation_survives_a_reopen_and_a_late_completion() {
    let dir = TempDir::new().unwrap();
    let tenant = tenant("a");
    {
        let store = open(&dir);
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
    let store = open(&dir);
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

#[tokio::test]
async fn a_tenant_cannot_reach_the_attempt_of_another() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    offer_to("agent-1", &store, &tenant("a")).await.unwrap();

    let foreign = tenant("b");
    assert!(matches!(
        execute(&store, &foreign, &attempt_id(), claim("codex")).await,
        Err(ExecuteError::NotFound)
    ));
    let mail = store.deliveries(&foreign, &installation(), 0, 10).await;
    assert_eq!(mail.unwrap(), []);
}

#[test]
fn an_unknown_file_is_refused_and_stays_unchanged() {
    let dir = TempDir::new().unwrap();
    let foreign = "CREATE TABLE other (id INTEGER);";
    let future = "PRAGMA application_id = 1652125547; PRAGMA user_version = 99;
                  CREATE TABLE attempts (id INTEGER);";
    for (name, setup) in [("foreign", foreign), ("future", future)] {
        let path = dir.path().join(name);
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(setup)
            .unwrap();
        let before = std::fs::read(&path).unwrap();
        match SqliteStore::open(&path).unwrap_err() {
            StoreError::Foreign => assert_eq!(name, "foreign"),
            StoreError::Format { found: 99, .. } => assert_eq!(name, "future"),
            other => panic!("{name}: {other}"),
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}
