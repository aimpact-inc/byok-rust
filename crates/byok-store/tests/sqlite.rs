//! Each open connects to a real file in a fresh directory.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

mod contract;

use byok_kernel::{AttemptId, TenantId};
use byok_store::{SqliteStore, StoreError};
use tempfile::TempDir;

fn open(dir: &TempDir) -> SqliteStore {
    SqliteStore::open(&dir.path().join("byok.sqlite")).unwrap()
}

#[tokio::test]
async fn an_offer_and_its_message_commit_together_and_a_replay_writes_nothing() {
    let dir = TempDir::new().unwrap();
    contract::offer_and_replay(async || open(&dir)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_claims_have_one_winner() {
    let dir = TempDir::new().unwrap();
    contract::concurrent_claims(async || open(&dir)).await;
}

#[tokio::test]
async fn a_cancellation_survives_a_reopen_and_a_late_completion() {
    let dir = TempDir::new().unwrap();
    contract::cancellation_survives_reopen(async || open(&dir)).await;
}

#[tokio::test]
async fn a_tenant_cannot_reach_the_attempt_of_another() {
    let dir = TempDir::new().unwrap();
    contract::tenant_isolation(async || open(&dir)).await;
}

/// Lets the second delivery of the database fail. FAIL leaves earlier changes intact, so only the
/// transaction of the store can undo them.
fn stop_second_delivery(dir: &TempDir) -> rusqlite::Connection {
    drop(open(dir));
    let control = rusqlite::Connection::open(dir.path().join("byok.sqlite")).unwrap();
    control
        .execute_batch(
            "CREATE TRIGGER stop_delivery AFTER INSERT ON mailbox WHEN NEW.seq = 2
         BEGIN SELECT RAISE(FAIL, 'interrupted delivery'); END;",
        )
        .unwrap();
    control
}

fn resume_deliveries(control: &rusqlite::Connection, error: &StoreError) {
    assert_eq!(error.to_string(), "interrupted delivery");
    control.execute_batch("DROP TRIGGER stop_delivery").unwrap();
}

#[tokio::test]
async fn an_interrupted_delivery_rolls_back_the_whole_decision() {
    let dir = TempDir::new().unwrap();
    let control = stop_second_delivery(&dir);
    let resume = async |error| resume_deliveries(&control, &error);
    contract::interrupted_delivery(async || open(&dir), resume).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_request_is_one_run() {
    let dir = TempDir::new().unwrap();
    contract::runs::one_run_per_request(async || open(&dir)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_end_of_an_attempt_starts_one_successor() {
    let dir = TempDir::new().unwrap();
    contract::runs::one_successor(async || open(&dir)).await;
}

#[tokio::test]
async fn readers_of_a_home_wait_only_for_their_own_lane() {
    let dir = TempDir::new().unwrap();
    contract::runs::lanes(async || open(&dir)).await;
}

#[tokio::test]
async fn a_tenant_cannot_reach_the_run_of_another() {
    let dir = TempDir::new().unwrap();
    contract::runs::isolation(async || open(&dir)).await;
}

#[tokio::test]
async fn an_attempt_changes_only_together_with_its_run() {
    let dir = TempDir::new().unwrap();
    contract::runs::no_way_around_the_run(async || open(&dir)).await;
}

#[tokio::test]
async fn an_attempt_does_not_end_without_its_successor() {
    let dir = TempDir::new().unwrap();
    let control = stop_second_delivery(&dir);
    let resume = async |error| resume_deliveries(&control, &error);
    contract::runs::interrupted_successor(async || open(&dir), resume).await;
}

#[tokio::test]
async fn rows_of_another_aggregate_join_the_commit_of_a_run() {
    let dir = TempDir::new().unwrap();
    contract::runs::joined_rows(async || open(&dir)).await;
}

#[tokio::test]
async fn a_row_that_was_only_read_must_be_unchanged() {
    let dir = TempDir::new().unwrap();
    contract::runs::checked_rows(async || open(&dir)).await;
}

#[tokio::test]
async fn rows_are_found_where_their_last_write_put_them() {
    let dir = TempDir::new().unwrap();
    contract::runs::indexed_rows(async || open(&dir)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_decision_reads_one_moment() {
    let dir = TempDir::new().unwrap();
    contract::runs::one_moment(async || open(&dir)).await;
}

#[tokio::test]
async fn a_forgotten_run_still_knows_a_repetition_and_a_late_report() {
    let dir = TempDir::new().unwrap();
    contract::runs::forgotten_runs(async || open(&dir)).await;
}

#[tokio::test]
async fn a_run_needs_an_installation_until_its_commit() {
    let dir = TempDir::new().unwrap();
    contract::runs::registered_until_the_commit(async || open(&dir)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_code_and_a_nonce_are_used_once_among_concurrent_writers() {
    let dir = TempDir::new().unwrap();
    contract::devices::single_use(async || open(&dir)).await;
}

#[tokio::test]
async fn a_revocation_ends_all_access_and_waits_until_it_is_finished() {
    let dir = TempDir::new().unwrap();
    contract::devices::revocation_survives_reopen(async || open(&dir)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_misses_no_message_of_concurrent_writers() {
    let dir = TempDir::new().unwrap();
    // Several connections to one file can wait for its lock until they give up.
    let store = open(&dir);
    contract::runs::one_stream(async || store.clone()).await;
}

#[tokio::test]
async fn who_listens_to_a_tenant_hears_of_each_change() {
    let dir = TempDir::new().unwrap();
    // Another store of the same file is not told.
    let store = open(&dir);
    contract::actions::told_changes(async || store.clone()).await;
}

#[tokio::test]
async fn a_row_is_told_in_its_commit() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    contract::runs::a_row_with_its_message(async || store.clone()).await;
}

#[tokio::test]
async fn a_row_is_told_with_checks_and_extra_rows_in_its_commit() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    contract::runs::a_row_with_checks_and_extra_rows(async || store.clone()).await;
}

#[tokio::test]
async fn due_runs_come_in_order_and_page_by_page() {
    let dir = TempDir::new().unwrap();
    contract::runs::due_in_order(async || open(&dir)).await;
}

#[tokio::test]
async fn an_action_and_the_rows_of_its_asker_commit_together() {
    let dir = TempDir::new().unwrap();
    contract::actions::one_commit_with_rows(async || open(&dir)).await;
}

#[tokio::test]
async fn a_text_with_a_nul_byte_is_refused() {
    let dir = TempDir::new().unwrap();
    contract::actions::no_nul(async || open(&dir)).await;
}

#[tokio::test]
async fn due_actions_come_in_order_and_page_by_page() {
    let dir = TempDir::new().unwrap();
    contract::actions::due_in_order(async || open(&dir)).await;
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
        let rights = std::fs::metadata(&path).unwrap().permissions();
        match SqliteStore::open(&path).unwrap_err() {
            StoreError::Foreign => assert_eq!(name, "foreign"),
            StoreError::Format { found: 99, .. } => assert_eq!(name, "future"),
            other => panic!("{name}: {other}"),
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(std::fs::metadata(&path).unwrap().permissions(), rights);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn only_the_user_can_read_the_files() {
    use byok_store::AttemptStore;
    use std::fs::{Permissions, metadata, set_permissions};
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new().unwrap();
    let files = ["", "-wal", "-shm"].map(|end| dir.path().join(format!("byok.sqlite{end}")));
    let modes = || {
        files
            .each_ref()
            .map(|file| metadata(file).unwrap().permissions().mode() & 0o777)
    };
    // Once it has read, it keeps the other two files alive.
    let first = open(&dir);
    let (tenant, id) = (TenantId::new("t").unwrap(), AttemptId::new("a").unwrap());
    assert!(first.load(&tenant, &id).await.unwrap().is_none());
    assert_eq!(modes(), [0o600; 3]);
    for file in &files {
        set_permissions(file, Permissions::from_mode(0o644)).unwrap();
    }
    drop(open(&dir));
    assert_eq!(modes(), [0o600; 3]);
}
