//! What is written and read back is checked with real devices in `byok-worker/tests/journal.rs`.
#![allow(clippy::unwrap_used)]

use byok_store::{SqliteJournal, SqliteStore, StoreError};

#[test]
fn a_journal_of_another_format_and_the_store_of_a_host_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal");
    drop(SqliteJournal::open(&path).unwrap());
    rusqlite::Connection::open(&path)
        .unwrap()
        .pragma_update(None, "user_version", 2)
        .unwrap();
    let refused = SqliteJournal::open(&path).unwrap_err();
    assert!(matches!(refused, StoreError::Format { found: 2, .. }));

    let path = dir.path().join("store");
    drop(SqliteStore::open(&path).unwrap());
    let refused = SqliteJournal::open(&path).unwrap_err();
    assert!(matches!(refused, StoreError::Foreign));
}
