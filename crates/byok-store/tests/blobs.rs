//! Blobs in a real directory, also of a process that is killed while it writes them.
#![allow(clippy::unwrap_used)]

#[path = "contract/blobs.rs"]
mod contract;

use byok_kernel::TenantId;
use byok_store::FileBlobs;
use byok_store::blobs::{BlobId, BlobStore, CHUNK, Limits, Upload, put, read};
use std::fs;
use std::io::{BufRead as _, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

fn open(dir: &TempDir) -> impl AsyncFn(Limits) -> Arc<dyn BlobStore> {
    async |limits| {
        let store: Arc<dyn BlobStore> = Arc::new(FileBlobs::open(dir.path(), limits).unwrap());
        store
    }
}

/// The file of a blob, found without the code that names it.
fn file(dir: &Path, id: BlobId) -> PathBuf {
    let tenants = fs::read_dir(dir.join("tenants")).unwrap();
    tenants
        .map(|tenant| tenant.unwrap().path().join(id.hex()))
        .find(|path| path.exists())
        .unwrap()
}

#[tokio::test]
async fn a_blob_comes_back_whole_and_in_chunks_after_a_reopen() {
    let dir = TempDir::new().unwrap();
    contract::round_trip(open(&dir)).await;
}

#[tokio::test]
async fn exchanged_content_is_refused_before_any_byte_of_it_is_seen() {
    let dir = TempDir::new().unwrap();
    let exchange = async |_: &TenantId, id: BlobId, bytes: &[u8]| {
        fs::write(file(dir.path(), id), bytes).unwrap();
    };
    contract::exchanged_content(open(&dir), exchange).await;
}

#[tokio::test]
async fn a_repaired_blob_counts_once() {
    let dir = TempDir::new().unwrap();
    let exchange = async |_: &TenantId, id: BlobId, bytes: &[u8]| {
        fs::write(file(dir.path(), id), bytes).unwrap();
    };
    contract::a_repair_counts_once(open(&dir), exchange).await;
}

#[tokio::test]
async fn a_reader_goes_on_after_a_load_that_failed_or_was_dropped() {
    let dir = TempDir::new().unwrap();
    contract::interrupted_reader(open(&dir)).await;
}

#[tokio::test]
async fn an_upload_with_other_bytes_leaves_nothing() {
    let dir = TempDir::new().unwrap();
    contract::wrong_uploads(open(&dir)).await;
    assert_eq!(fs::read_dir(dir.path().join("staged")).unwrap().count(), 0);
}

#[tokio::test]
async fn one_blob_and_all_blobs_of_a_tenant_have_a_limit() {
    let dir = TempDir::new().unwrap();
    contract::limits(open(&dir)).await;
}

#[tokio::test]
async fn a_removal_takes_the_copy_that_it_looked_at() {
    let dir = TempDir::new().unwrap();
    contract::removal(open(&dir)).await;
}

#[tokio::test]
async fn a_tenant_does_not_see_the_blobs_of_another() {
    let dir = TempDir::new().unwrap();
    contract::tenant_isolation(open(&dir)).await;
}

const ROOMY: Limits = Limits {
    blob: 1 << 30,
    tenant: 1 << 40,
    uploads: 100,
};

#[test]
fn a_directory_has_one_process_at_a_time() {
    let dir = TempDir::new().unwrap();
    let first = FileBlobs::open(dir.path(), ROOMY).unwrap();
    assert!(FileBlobs::open(dir.path(), ROOMY).is_err());
    drop(first);
    FileBlobs::open(dir.path(), ROOMY).unwrap();
}

#[cfg(unix)]
#[test]
fn only_the_user_can_enter_the_directory() {
    use std::os::unix::fs::PermissionsExt;
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("blobs");
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, PermissionsExt::from_mode(0o755)).unwrap();
    let _store = FileBlobs::open(&root, ROOMY).unwrap();
    let mode = fs::metadata(&root).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o700);
}

const VICTIM: &str = "BLOBS_VICTIM";
const ROUNDS: usize = 40;

/// Every blob of every round has other bytes.
fn content(round: usize, number: usize) -> Vec<u8> {
    let mut bytes = vec![number as u8; 2 * CHUNK + number];
    bytes[..8].copy_from_slice(&(round as u64).to_be_bytes());
    bytes
}

/// Not a test of its own: the process that the next test kills. It tells of every blob after its
/// upload returned. In every second round it stops for ever inside of the upload after the third.
#[tokio::test]
async fn victim() {
    let Ok(place) = std::env::var(VICTIM) else {
        return;
    };
    let (round, dir) = place.split_once(' ').unwrap();
    let round = round.parse().unwrap();
    let store = FileBlobs::open(Path::new(dir), ROOMY).unwrap();
    let tenant = TenantId::new("a").unwrap();
    for number in 0..10_000 {
        let bytes = content(round, number);
        if round % 2 == 0 && number == 3 {
            let (id, size) = (BlobId::of(&bytes), bytes.len() as u64);
            let mut upload = Upload::begin(&store, &tenant, id, size).await.unwrap();
            upload.write(&bytes[..CHUNK + 1]).await.unwrap();
            println!("\nstored 2");
            std::future::pending::<()>().await;
        }
        put(&store, &tenant, &bytes).await.unwrap();
        println!("\nstored {number}");
    }
}

#[tokio::test]
async fn a_kill_leaves_every_stored_blob_and_no_part_of_another() {
    let dir = TempDir::new().unwrap();
    let tenant = TenantId::new("a").unwrap();
    for round in 0..ROUNDS {
        let mut victim = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "victim", "--nocapture"])
            .env(VICTIM, format!("{round} {}", dir.path().display()))
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = BufReader::new(victim.stdout.take().unwrap()).lines();
        let mut told = lines
            .map(Result::unwrap)
            .filter_map(|line| line.strip_prefix("stored ")?.parse::<usize>().ok());
        assert_eq!(told.by_ref().take(3).last(), Some(2));
        let inside = round % 2 == 0;
        if inside {
            assert_eq!(told.next(), Some(2));
        } else {
            // These kills fall on different steps, also of the commit.
            std::thread::sleep(Duration::from_micros(499 * round as u64));
        }
        victim.kill().unwrap();
        victim.wait().unwrap();
        let last = told.last().unwrap_or(2);

        let staged = fs::read_dir(dir.path().join("staged")).unwrap().count();
        assert!(staged == 1 || !inside && staged == 0, "{round}: {staged}");
        let store = FileBlobs::open(dir.path(), ROOMY).unwrap();
        assert_eq!(fs::read_dir(dir.path().join("staged")).unwrap().count(), 0);
        for number in 0..=last {
            let bytes = content(round, number);
            let stored = read(&store, &tenant, BlobId::of(&bytes), usize::MAX).await;
            assert!(stored.unwrap().unwrap() == bytes, "{round} {number}");
        }
        // The next one is there as a whole or not at all, and can be sent again.
        let next = content(round, last + 1);
        let stored = read(&store, &tenant, BlobId::of(&next), usize::MAX).await;
        let stored = stored.unwrap();
        assert!(stored.is_none() || !inside && stored.as_ref() == Some(&next));
        put(&store, &tenant, &next).await.unwrap();
    }
}
