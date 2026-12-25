//! What is written and read back is checked with real devices in `byok-worker/tests/journal.rs`.
#![allow(clippy::unwrap_used)]

use byok_kernel::device::{Decision, Input, Offer, decide};
use byok_kernel::preparation::{
    PreparationPhase, PreparationRecord, PreparedArtifact, StoredPreparationOutcome,
};
use byok_kernel::{AgentId, AttemptId, Digest};
use byok_store::{Entry, Journal, PreparationEntry, SqliteJournal, SqliteStore, StoreError};

fn digest(tag: char) -> Digest {
    Digest::new(format!("sha256:{}", tag.to_string().repeat(64))).unwrap()
}

fn sample_execution(id: &str) -> Entry {
    let offer = Offer {
        attempt: AttemptId::new(id).unwrap(),
        agent: AgentId::new("agent").unwrap(),
        seals_input: false,
        seals_output: false,
    };
    let Decision::Commit { next, .. } = decide(None, Input::Offer(offer)) else {
        panic!("a new offer is stored")
    };
    Entry {
        execution: next,
        offer: "hello".into(),
        report: None,
        message: None,
    }
}

fn sample_preparation(request_id: &str, reference: &str) -> PreparationEntry {
    let artifact = PreparedArtifact {
        reference: reference.into(),
        agent: AgentId::new("agent").unwrap(),
        profile_id: "profile-1".into(),
        profile_revision: "rev-1".into(),
        policy_revision: "pol-1".into(),
        binding_request_digest: digest('a'),
        artifact_digest: digest('b'),
        agent_memory: "none".into(),
        runtime_name: "pi-runtime".into(),
        runtime_version: "0.1.2".into(),
        runtime_commit: "0123456789abcdef0123456789abcdef01234567".into(),
        model_endpoint: "https://api.example/v1".into(),
        model_id: "model-x".into(),
        tool_names: vec!["tool_a".into()],
        tool_manifest_digest: digest('c'),
        session_id: "sess-1".into(),
        body_sha256: "d".repeat(64),
        body_bytes: 128,
        hide_built_in_tools: true,
    };
    PreparationEntry {
        record: PreparationRecord {
            request_id: request_id.into(),
            incoming_digest: digest('1'),
            deadline_at: 200,
            expires_at: 100,
            phase: PreparationPhase::Answered {
                outcome: StoredPreparationOutcome::Ready(Box::new(artifact)),
                host_settled: false,
            },
        },
        completion: r#"{"outcome":"prepared"}"#.into(),
        context: Some("ctx".into()),
    }
}

#[tokio::test]
async fn only_the_named_executions_are_removed() {
    let dir = tempfile::tempdir().unwrap();
    let journal = SqliteJournal::open(&dir.path().join("journal")).unwrap();
    let ids = ["1", "2"].map(|id| AttemptId::new(id).unwrap());
    for attempt in ids.clone() {
        journal
            .commit(&sample_execution(attempt.as_str()))
            .await
            .unwrap();
    }
    for _ in 0..2 {
        journal.remove(&ids[..1]).await.unwrap();
        assert_eq!(journal.load(&ids[0]).await.unwrap(), None);
        assert!(journal.load(&ids[1]).await.unwrap().is_some());
    }
}

#[tokio::test]
async fn preparation_lookup_and_atomic_commit_with_execution() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal");
    let journal = SqliteJournal::open(&path).unwrap();
    let prep = sample_preparation("req-1", "prep-ref-1");
    let exec = sample_execution("attempt-1");

    // Trigger rolls back preparation writes so both execution and preparation must roll back.
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER stop_prep BEFORE INSERT ON preparations
             BEGIN SELECT RAISE(FAIL, 'prep write failed'); END;",
        )
        .unwrap();
    assert!(journal.commit_with_preparation(&exec, &prep).await.is_err());
    assert_eq!(
        journal.load(&exec.execution.offer().attempt).await.unwrap(),
        None
    );
    assert_eq!(journal.load_preparation("req-1").await.unwrap(), None);

    // After removing the failure trigger, both commit atomically and survive reopen.
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TRIGGER stop_prep")
        .unwrap();
    journal.commit_with_preparation(&exec, &prep).await.unwrap();
    drop(journal);

    let reopened = SqliteJournal::open(&path).unwrap();
    assert_eq!(
        reopened
            .load(&exec.execution.offer().attempt)
            .await
            .unwrap(),
        Some(exec)
    );
    assert_eq!(
        reopened.load_preparation("req-1").await.unwrap(),
        Some(prep.clone())
    );
    assert_eq!(
        reopened
            .load_preparation_by_reference("prep-ref-1")
            .await
            .unwrap(),
        Some(prep)
    );
    assert_eq!(
        reopened
            .load_preparation_by_reference("missing")
            .await
            .unwrap(),
        None
    );
    assert_eq!(reopened.preparations().await.unwrap().len(), 1);
    reopened
        .remove_preparations(&["req-1".into()])
        .await
        .unwrap();
    assert_eq!(reopened.load_preparation("req-1").await.unwrap(), None);
}

#[test]
fn a_journal_of_another_format_and_the_store_of_a_host_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal");
    drop(SqliteJournal::open(&path).unwrap());
    rusqlite::Connection::open(&path)
        .unwrap()
        .pragma_update(None, "user_version", 3)
        .unwrap();
    let refused = SqliteJournal::open(&path).unwrap_err();
    assert!(matches!(refused, StoreError::Format { found: 3, .. }));

    let path = dir.path().join("store");
    drop(SqliteStore::open(&path).unwrap());
    let refused = SqliteJournal::open(&path).unwrap_err();
    assert!(matches!(refused, StoreError::Foreign));
}
