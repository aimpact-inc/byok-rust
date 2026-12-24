//! Which blobs a clean-up removes, also when somebody names or stores the same blob meanwhile, and
//! when the process is killed.
#![allow(clippy::unwrap_used)]

#[path = "../../byok-store/tests/contract/register.rs"]
mod register;
mod support;

use async_trait::async_trait;
use byok_host::runs::{Added, Join, Refused, Runs, Step, Work};
use byok_kernel::TenantId;
use byok_kernel::retention::Keep;
use byok_kernel::run::{Change, Home, Retry};
use byok_store::blobs::{BlobError, BlobId, BlobStore, Checked, Stage, Unchecked, Version, read};
use byok_store::runs::{JoinError, RowChange, RunError, RunStore as _, write_rows};
use byok_store::{FileBlobs, SqliteStore, blob_rows, testing};
use http::{Method, Request, StatusCode};
use serde_json::json;
use std::convert::Infallible;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use support::{START, offer_payload, run_id};
use tempfile::TempDir;
use tokio::task::JoinSet;

const DAY: u64 = 24 * 60 * 60 * 1000;
const WEEK: u64 = 7 * DAY;
const DEVICE: &str = "installation-1";
const FILE: &str = "byok.sqlite";

fn owner() -> TenantId {
    support::tenant("a")
}

fn work(run: &str, content: &[u8]) -> Work {
    let id = BlobId::of(content).to_string();
    let mut offer = offer_payload(run);
    offer["instruction"] = json!({ "blobRef": {
        "blobId": id,
        "contentHash": id,
        "size": content.len(),
        "contentType": "text/plain",
    } });
    support::work(run, DEVICE, &offer, Home::Writer, Retry::default())
}

type Later = Pin<Box<dyn Future<Output = ()> + Send>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum At {
    /// The clean-up saw that nothing names the blob, and did not mark it yet.
    Marking,
    Removing,
    Removed,
    /// An upload has its row, and its bytes are not there yet.
    Staging,
    /// The bytes are there, and nobody can name them yet.
    Stored,
}

/// Lets something else happen at one of these moments.
struct Interrupted {
    files: FileBlobs,
    then: Then,
}

type Then = Arc<Mutex<Option<(At, Later)>>>;

async fn at(place: &Then, now: At) {
    let mut then = place.lock().unwrap().take();
    if then.as_ref().is_some_and(|(at, _)| *at != now) {
        *place.lock().unwrap() = then.take();
    }
    if let Some((_, work)) = then {
        work.await;
    }
}

struct Staged(Box<dyn Stage>, Then);

#[async_trait]
impl Stage for Staged {
    async fn append(&mut self, bytes: Vec<u8>) -> Result<(), BlobError> {
        self.0.append(bytes).await
    }

    async fn commit(self: Box<Self>, checked: Checked) -> Result<(), BlobError> {
        self.0.commit(checked).await?;
        at(&self.1, At::Stored).await;
        Ok(())
    }
}

#[async_trait]
impl BlobStore for Interrupted {
    async fn stage(
        &self,
        tenant: &TenantId,
        id: BlobId,
        size: u64,
    ) -> Result<Box<dyn Stage>, BlobError> {
        at(&self.then, At::Staging).await;
        let staged = self.files.stage(tenant, id, size).await?;
        Ok(Box::new(Staged(staged, self.then.clone())))
    }

    async fn version(&self, tenant: &TenantId, id: BlobId) -> Result<Option<Version>, BlobError> {
        let version = self.files.version(tenant, id).await;
        at(&self.then, At::Marking).await;
        version
    }

    async fn remove(
        &self,
        tenant: &TenantId,
        id: BlobId,
        version: Version,
    ) -> Result<(), BlobError> {
        at(&self.then, At::Removing).await;
        self.files.remove(tenant, id, version).await?;
        at(&self.then, At::Removed).await;
        Ok(())
    }

    async fn size(&self, tenant: &TenantId, id: BlobId) -> Result<Option<u64>, BlobError> {
        self.files.size(tenant, id).await
    }

    async fn load(
        &self,
        tenant: &TenantId,
        id: BlobId,
        offset: u64,
        length: usize,
    ) -> Result<Option<Unchecked>, BlobError> {
        self.files.load(tenant, id, offset, length).await
    }
}

#[derive(Clone)]
struct Host {
    store: SqliteStore,
    blobs: Arc<Interrupted>,
    runs: Runs,
}

impl Host {
    fn open(dir: &Path) -> Self {
        let store = SqliteStore::open(&dir.join(FILE)).unwrap();
        let files = FileBlobs::open(&dir.join("blobs"), support::BLOBS).unwrap();
        let then = Then::default();
        let blobs = Arc::new(Interrupted { files, then });
        let runs = Runs::alone(Arc::new(store.clone()), blobs.clone());
        Self { store, blobs, runs }
    }

    async fn put(&self, content: &[u8], now: u64) {
        let put = self.runs.put(&owner(), content, now).await;
        assert_eq!(put.unwrap(), BlobId::of(content));
    }

    async fn submit(&self, run: &str, content: &[u8], now: u64) -> bool {
        let submitted = self.runs.submit(&owner(), work(run, content), now).await;
        match submitted {
            Ok(_) => true,
            Err(RunError::JoinRefused(Refused::Blob(_))) => false,
            Err(error) => panic!("{error:?}"),
        }
    }

    async fn cancel(&self, run: &str, now: u64) {
        let (owner, run) = (owner(), run_id(run));
        let cancelled = self.runs.cancel(&owner, &run, "".into(), now).await;
        cancelled.unwrap();
    }

    /// Both clean-ups, in pages of one.
    async fn clean(&self, now: u64) {
        let mut after = None;
        loop {
            let page = self.runs.clean(Keep::DEFAULT, now, after.as_ref(), 1);
            let page = page.await.unwrap();
            assert!(page.failed.is_empty(), "{:?}", page.failed);
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        let mut after = None;
        loop {
            let page = self.runs.clean_blobs(now, after.as_ref(), 1).await.unwrap();
            assert!(page.failed.is_empty(), "{:?}", page.failed);
            after = page.next;
            if after.is_none() {
                return;
            }
        }
    }

    async fn is_whole(&self, content: &[u8]) -> bool {
        let id = BlobId::of(content);
        let bytes = read(&*self.blobs, &owner(), id, usize::MAX).await.unwrap();
        let found = blob_rows::find(&self.store, &owner(), id).await.unwrap();
        assert!(bytes.as_deref().is_none_or(|bytes| bytes == content));
        bytes.is_some() && found.is_some_and(|found| found.size == content.len() as u64)
    }

    async fn is_gone(&self, content: &[u8]) -> bool {
        let id = BlobId::of(content);
        let found = blob_rows::find(&self.store, &owner(), id).await.unwrap();
        found.is_none() && self.blobs.size(&owner(), id).await.unwrap().is_none()
    }
}

/// None of these tests is about a loss of power, so the disk may be slow.
async fn host(dir: &TempDir) -> Host {
    let host = Host::open(dir.path());
    testing::relax(&host.store);
    let device = byok_kernel::InstallationId::new(DEVICE).unwrap();
    register::register(&host.store, &owner(), &device).await;
    host
}

#[tokio::test]
async fn a_blob_stays_until_its_time_is_over_and_no_run_needs_it() {
    let dir = TempDir::new().unwrap();
    let host = host(&dir).await;
    for content in [b"idle", b"once", b"both"] {
        host.put(content, 0).await;
    }
    for (run, content) in [("first", b"once"), ("second", b"both"), ("third", b"both")] {
        assert!(host.submit(run, content, 0).await);
    }
    host.cancel("first", 0).await;
    host.cancel("second", 0).await;
    host.clean(DAY - 1).await;
    assert!(host.is_whole(b"idle").await);
    host.clean(DAY).await;
    assert!(host.is_gone(b"idle").await && host.is_whole(b"once").await);
    assert!(!host.submit("late", b"idle", DAY).await);

    host.clean(WEEK).await;
    assert!(host.is_gone(b"once").await && host.is_whole(b"both").await);
    host.cancel("third", WEEK).await;
    host.clean(2 * WEEK - 1).await;
    assert!(host.is_whole(b"both").await);
    host.clean(2 * WEEK).await;
    assert!(host.is_gone(b"both").await);
    // Nothing is left to look at.
    assert_eq!(
        host.store
            .waking_rows("blobs", u64::MAX >> 1, None, 9)
            .await
            .unwrap(),
        []
    );

    host.put(b"idle", 2 * WEEK).await;
    assert!(host.submit("again", b"idle", 2 * WEEK).await);
    host.clean(3 * WEEK).await;
    assert!(host.is_whole(b"idle").await);
}

#[derive(Clone, Copy, Debug)]
enum Other {
    Names,
    Puts,
    PutsAndNames,
}

#[tokio::test]
async fn whoever_names_or_stores_a_blob_during_its_removal_has_it_or_hears_of_it() {
    for at in [At::Marking, At::Removing, At::Removed] {
        for other in [Other::Names, Other::Puts, Other::PutsAndNames] {
            let dir = TempDir::new().unwrap();
            let host = host(&dir).await;
            host.put(b"content", 0).await;
            let accepted = Arc::new(Mutex::new(None));
            let (elsewhere, answer) = (host.clone(), accepted.clone());
            let work = Box::pin(async move {
                if !matches!(other, Other::Names) {
                    elsewhere.put(b"content", DAY).await;
                }
                if !matches!(other, Other::Puts) {
                    let named = elsewhere.submit("run", b"content", DAY).await;
                    *answer.lock().unwrap() = Some(named);
                }
            });
            *host.blobs.then.lock().unwrap() = Some((at, work));
            host.clean(DAY).await;
            assert!(host.blobs.then.lock().unwrap().is_none());

            let accepted = *accepted.lock().unwrap();
            let expected = match other {
                Other::Names => Some(at == At::Marking),
                Other::Puts => None,
                Other::PutsAndNames => Some(true),
            };
            assert_eq!(accepted, expected, "{at:?} {other:?}");
            if accepted == Some(false) {
                assert!(host.is_gone(b"content").await, "{at:?} {other:?}");
                continue;
            }
            assert!(host.is_whole(b"content").await, "{at:?} {other:?}");
            host.clean(2 * DAY).await;
            let whole = host.is_whole(b"content").await;
            assert_eq!(whole, accepted.is_some(), "{at:?} {other:?}");
        }
    }
}

/// A clean-up between the look at the blob of a run and the commit of the run.
struct Cleaning<'a>(&'a Host);

#[async_trait]
impl Join for Cleaning<'_> {
    type Refusal = Infallible;

    async fn join(&self, _: &Change) -> Result<Added, JoinError<Infallible>> {
        self.0.clean(DAY).await;
        Ok(Added::default())
    }
}

#[tokio::test]
async fn a_run_that_saw_its_blob_before_the_removal_is_refused() {
    let dir = TempDir::new().unwrap();
    let host = host(&dir).await;
    host.put(b"content", 0).await;
    let step = Step::Submit(Box::new(work("run", b"content")));
    let submitted = host.runs.apply(&owner(), step, DAY, &Cleaning(&host)).await;
    assert!(matches!(
        submitted,
        Err(RunError::JoinRefused(Refused::Blob(_)))
    ));
    assert!(host.is_gone(b"content").await);
}

#[tokio::test]
async fn a_mark_that_a_dead_process_left_on_a_named_blob_stops_nobody() {
    let dir = TempDir::new().unwrap();
    let host = host(&dir).await;
    host.put(b"content", 0).await;
    assert!(host.submit("run", b"content", 0).await);
    let key = BlobId::of(b"content").hex();
    let row = host.store.load_row(&owner(), "blobs", &key).await;
    let mark = RowChange {
        area: "blobs".into(),
        key,
        expected: Some(row.unwrap().unwrap().revision),
        body: format!("leaving 7 {DAY} 1"),
        wake: Some(DAY),
        ..RowChange::default()
    };
    write_rows(&host.store, &owner(), Vec::new(), vec![mark])
        .await
        .unwrap();
    assert!(host.submit("other", b"content", DAY).await);
    host.clean(DAY).await;
    assert!(host.is_whole(b"content").await);
}

#[tokio::test]
async fn a_clean_up_during_an_upload_leaves_the_upload_whole() {
    let dir = TempDir::new().unwrap();
    let host = host(&dir).await;
    for (day, content) in [(1, b"old"), (2, b"new")] {
        host.put(b"old", 0).await;
        let elsewhere = host.clone();
        let clean = Box::pin(async move { elsewhere.clean(day * DAY).await });
        *host.blobs.then.lock().unwrap() = Some((At::Staging, clean));
        host.put(content, day * DAY).await;
        assert!(host.blobs.then.lock().unwrap().is_none());
        assert!(host.is_whole(content).await);
    }
}

fn copy(from: &Path, to: &Path) {
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            std::fs::create_dir(&to).unwrap();
            copy(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), to).unwrap();
        }
    }
}

/// The clock jumps past the time of an upload between its bytes and its row, and a clean-up comes.
#[tokio::test]
async fn bytes_that_went_before_anybody_could_name_them_are_stored_again() {
    let dir = TempDir::new().unwrap();
    let host = host(&dir).await;
    let clean_later = || {
        let elsewhere = host.clone();
        let clean = Box::pin(async move { elsewhere.clean(2 * START).await });
        *host.blobs.then.lock().unwrap() = Some((At::Stored, clean));
    };
    clean_later();
    host.put(b"content", 0).await;
    assert!(host.is_whole(b"content").await);
    assert!(host.submit("run", b"content", 0).await);

    // The Host has no copy of what a device sends, so the device sends it again.
    let mut http = support::Host::new();
    http.app.runs = host.runs.clone();
    let device = http.pair("a", 1).await;
    let id = BlobId::of(b"upload").to_string();
    let body = json!({ "size": 6, "contentType": "text/plain", "contentHash": id });
    let create = device.request(Method::POST, "/byok/blobs");
    let (_, body) = http.send(create.body(body.to_string()).unwrap()).await;
    let to = body["uploadUrl"].as_str().unwrap();
    clean_later();
    for (expected, is_whole) in [
        (StatusCode::SERVICE_UNAVAILABLE, false),
        (StatusCode::NO_CONTENT, true),
    ] {
        let put = Request::put(to).body("upload".to_owned()).unwrap();
        assert_eq!(http.app.handle(put).await.status(), expected);
        assert_eq!(host.is_whole(b"upload").await, is_whole);
    }
}

/// What a process does on one day. Repeating it changes nothing.
async fn day(host: &Host) {
    host.put(b"again", WEEK).await;
    assert!(host.submit("again", b"again", WEEK).await);
    host.put(b"new", WEEK).await;
    assert!(host.submit("new", b"new", WEEK).await);
    host.clean(WEEK).await;
}

/// The runs of the past, and the blobs that they name.
const PAST: [(&str, &[u8]); 3] = [("ended", b"ended"), ("half", b"both"), ("open", b"both")];
const KILLED: &str = "a_kill_at_any_commit_loses_no_blob_that_a_run_names";

/// Kills a process at this point of its day and looks at what it left. `false` when the day has no
/// such point.
async fn killed_at(point: usize, past: &Path) -> bool {
    let dir = TempDir::new().unwrap();
    copy(past, dir.path());
    let killed = testing::kill_at_write(KILLED, dir.path(), point);
    let host = Host::open(dir.path());
    testing::relax(&host.store);
    for content in [&b"idle"[..], b"ended", b"both", b"again", b"new"] {
        let id = BlobId::of(content);
        let found = blob_rows::find(&host.store, &owner(), id).await.unwrap();
        // Else a run could name it now and would have nothing.
        assert!(
            found.is_none() || host.is_whole(content).await,
            "commit {point}: {id}"
        );
    }
    let named = [("again", &b"again"[..]), ("new", b"new")];
    let mut exist = Vec::new();
    for (run, content) in PAST.into_iter().chain(named) {
        let request = host.store.request(&owner(), &run_id(run)).await.unwrap();
        exist.push(request.is_some());
        let whole = host.is_whole(content).await;
        assert!(request.is_none() || whole, "commit {point}: {run}");
    }
    // Whatever the dead process left without a name goes in the end.
    host.clean(3 * WEEK).await;
    for ((run, content), exists) in named.into_iter().zip(&exist[PAST.len()..]) {
        let left = (host.is_whole(content).await, host.is_gone(content).await);
        assert_eq!(left, (*exists, !exists), "commit {point}: {run}");
    }
    day(&host).await;
    for (content, stays) in [
        (&b"idle"[..], false),
        (b"ended", false),
        (b"again", true),
        (b"new", true),
        (b"both", true),
    ] {
        let left = (host.is_whole(content).await, host.is_gone(content).await);
        assert_eq!(left, (stays, !stays), "commit {point}: {content:?}");
    }
    killed
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_kill_at_any_commit_loses_no_blob_that_a_run_names() {
    if let Some(point) = testing::point() {
        let host = Host::open(Path::new("."));
        testing::relax(&host.store);
        testing::stop_at_commit(&host.store, point);
        return day(&host).await;
    }
    let prepared = TempDir::new().unwrap();
    let past = host(&prepared).await;
    for content in [&b"idle"[..], b"again", b"ended", b"both"] {
        past.put(content, 0).await;
    }
    for (run, content) in PAST {
        assert!(past.submit(run, content, 0).await);
    }
    past.cancel("ended", 0).await;
    past.cancel("half", 0).await;
    drop(past);

    // Each process mostly waits for the disk.
    const SIDES: usize = 8;
    let mut sides = JoinSet::new();
    for side in 0..SIDES {
        let past = prepared.path().to_owned();
        sides.spawn(async move {
            let mut stopped = 0;
            while killed_at(side + SIDES * stopped, &past).await {
                stopped += 1;
            }
            stopped
        });
    }
    let stopped: usize = sides.join_all().await.into_iter().sum();
    // Two commits for each upload, one for each run, one for each that is forgotten, two for each
    // blob that goes, and one for the blob that still has a name. Each has two points.
    assert_eq!(stopped, 2 * (4 + 2 + 2 + 4 + 1));
}
