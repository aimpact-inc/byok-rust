//! Each open connects to a real file in a fresh directory.
#![allow(clippy::unwrap_used)]

#[path = "contract/devices.rs"]
mod contract;

use byok_store::SqliteDevices;
use tempfile::TempDir;

fn open(dir: &TempDir) -> SqliteDevices {
    SqliteDevices::open(&dir.path().join("devices.sqlite")).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_code_a_nonce_and_a_proof_are_used_once_among_concurrent_writers() {
    let dir = TempDir::new().unwrap();
    contract::single_use(async || open(&dir)).await;
}

#[tokio::test]
async fn a_revocation_ends_all_access_and_waits_until_it_is_finished() {
    let dir = TempDir::new().unwrap();
    contract::revocation_survives_reopen(async || open(&dir)).await;
}
