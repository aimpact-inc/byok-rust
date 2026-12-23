//! What is written and read back is checked with real devices in `byok-worker/tests/journal.rs`.
#![allow(clippy::unwrap_used)]

use byok_kernel::device::{Decision, Input, Offer, decide};
use byok_kernel::{AgentId, AttemptId};
use byok_store::{Entry, Journal, SqliteJournal, SqliteStore, StoreError};

#[tokio::test]
async fn only_the_named_executions_are_removed() {
    let dir = tempfile::tempdir().unwrap();
    let journal = SqliteJournal::open(&dir.path().join("journal")).unwrap();
    let ids = ["1", "2"].map(|id| AttemptId::new(id).unwrap());
    for attempt in ids.clone() {
        let offer = Offer {
            attempt,
            agent: AgentId::new("agent").unwrap(),
            seals_input: false,
            seals_output: false,
        };
        let Decision::Commit { next, .. } = decide(None, Input::Offer(offer)) else {
            panic!("a new offer is stored")
        };
        let entry = Entry {
            execution: next,
            offer: "hello".into(),
            report: None,
            message: None,
        };
        journal.commit(&entry).await.unwrap();
    }
    for _ in 0..2 {
        journal.remove(&ids[..1]).await.unwrap();
        assert_eq!(journal.load(&ids[0]).await.unwrap(), None);
        assert!(journal.load(&ids[1]).await.unwrap().is_some());
    }
}

#[test]
fn a_journal_of_another_format_and_the_store_of_a_host_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal");
    drop(SqliteJournal::open(&path).unwrap());
    rusqlite::Connection::open(&path)
        .unwrap()
        .pragma_update(None, "user_version", 1)
        .unwrap();
    let refused = SqliteJournal::open(&path).unwrap_err();
    assert!(matches!(refused, StoreError::Format { found: 1, .. }));

    let path = dir.path().join("store");
    drop(SqliteStore::open(&path).unwrap());
    let refused = SqliteJournal::open(&path).unwrap_err();
    assert!(matches!(refused, StoreError::Foreign));
}
