//! Blobs as a device, another device and an attacker see them.
#![allow(clippy::unwrap_used)]

mod support;

use byok_host::http::{AddressKey, Answer, App};
use byok_kernel::InstallationId;
use byok_kernel::retention::Keep;
use byok_store::Applied;
use byok_store::blobs::{BlobError, BlobId, Upload, read};
use byok_store::runs::RunError;
use byok_wire::v10::lifecycle::Artifact;
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body::{Body, Frame};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::poll_fn;
use std::path::PathBuf;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::task::{Context, Poll};
use std::time::Duration;
use support::server::Coordinator;
use support::{BLOBS, Device, Host, TestClock, message, offer_payload, submit_offer, tenant};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const MINUTE: u64 = 60_000;
const WEEK: u64 = 7 * 24 * 60 * MINUTE;
/// More than two chunks of the store.
const LONG: usize = 600_000;

/// A body in pieces that do not tell their sum.
struct Pieces(VecDeque<Bytes>);

/// A client that stays connected and sends nothing after its first piece.
struct Silent(Option<Bytes>);

impl Body for Silent {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        match self.0.take() {
            Some(piece) => Poll::Ready(Some(Ok(Frame::data(piece)))),
            None => Poll::Pending,
        }
    }
}

/// Sends a byte whenever somebody asks, and lets that take most of the time that it may.
struct Dripping(Arc<TestClock>);

impl Body for Dripping {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.0.now.fetch_add(29_000, SeqCst);
        Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(&[1])))))
    }
}

impl Body for Pieces {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        Poll::Ready(self.0.pop_front().map(|piece| Ok(Frame::data(piece))))
    }
}

/// The bytes until the end of the body or until its error.
async fn bytes(answer: Response<Answer>) -> (Vec<u8>, bool) {
    let mut body = pin!(answer.into_body());
    let mut all = Vec::new();
    while let Some(frame) = poll_fn(|context| body.as_mut().poll_frame(context)).await {
        match frame {
            Ok(frame) => all.extend_from_slice(&frame.into_data().unwrap()),
            Err(_) => return (all, false),
        }
    }
    (all, true)
}

fn declaration(bytes: &[u8]) -> Value {
    json!({
        "size": bytes.len(),
        "contentType": "text/plain",
        "contentHash": BlobId::of(bytes).to_string(),
    })
}

fn reference(bytes: &[u8]) -> Value {
    let mut reference = declaration(bytes);
    reference["blobId"] = reference["contentHash"].clone();
    reference
}

async fn call(host: &Host, device: &Device, method: Method, path: &str) -> (StatusCode, Value) {
    let request = device.request(method, path).body(String::new()).unwrap();
    let (status, body) = host.send_raw(request).await;
    (status, serde_json::from_str(&body).unwrap_or_default())
}

async fn declare(host: &Host, device: &Device, body: &Value) -> (StatusCode, Value) {
    let request = device.request(Method::POST, "/byok/blobs");
    host.send(request.body(body.to_string()).unwrap()).await
}

async fn put(host: &Host, owner: &str, bytes: &[u8]) -> Result<BlobId, BlobError> {
    let now = host.clock.now.load(SeqCst);
    host.app.runs.put(&tenant(owner), bytes, now).await
}

/// Nobody sends a token to an address.
async fn upload(host: &Host, address: &str, bytes: &[u8]) -> StatusCode {
    let pieces = bytes.chunks(65_000).map(Bytes::copy_from_slice).collect();
    let request = Request::put(address).body(Pieces(pieces)).unwrap();
    host.app.handle(request).await.status()
}

async fn fetch(host: &Host, address: &str) -> Response<Answer> {
    let request = Request::get(address).body(String::new()).unwrap();
    host.app.handle(request).await
}

/// The address for reading, or the status of the refusal. The TypeScript client escapes the id.
async fn address(host: &Host, device: &Device, id: BlobId) -> Result<String, StatusCode> {
    let path = format!("/byok/blobs/{}/url", id.to_string().replace(':', "%3A"));
    let (status, body) = call(host, device, Method::GET, &path).await;
    match body["downloadUrl"].as_str() {
        Some(address) => Ok(address.to_owned()),
        None => Err(status),
    }
}

/// Offers a blob of the product as the instruction of a new run.
async fn instruct(host: &Host, owner: &str, run: &str, device: &Device, bytes: &[u8]) -> BlobId {
    let id = put(host, owner, bytes).await.unwrap();
    let mut payload = offer_payload("agent");
    payload["instruction"] = json!({ "blobRef": reference(bytes) });
    let submitted = submit_offer(&host.app, owner, run, &device.id, &payload);
    submitted.await.unwrap();
    id
}

fn file(host: &Host, id: BlobId) -> PathBuf {
    let tenants = std::fs::read_dir(host.dir.path().join("blobs/tenants")).unwrap();
    tenants
        .map(|tenant| tenant.unwrap().path().join(id.hex()))
        .find(|path| path.exists())
        .unwrap()
}

#[tokio::test]
async fn a_device_uploads_what_it_declared_and_nothing_else() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let content = vec![1; LONG];
    let id = BlobId::of(&content);
    let finalize = format!("/byok/blobs/{id}/finalize");

    let (status, body) = declare(&host, &device, &declaration(&content)).await;
    assert_eq!(
        (status, &body["blobId"]),
        (StatusCode::OK, &json!(id.to_string()))
    );
    let to = body["uploadUrl"].as_str().unwrap();
    for wrong in [vec![2; LONG], vec![1; LONG - 1], vec![1; LONG + 1]] {
        let status = upload(&host, to, &wrong).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        let (status, _) = call(&host, &device, Method::POST, &finalize).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
    // A client that lost the answer repeats each step.
    for _ in 0..2 {
        assert_eq!(upload(&host, to, &content).await, StatusCode::NO_CONTENT);
        let (status, _) = call(&host, &device, Method::POST, &finalize).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }
    let stored = host.app.runs.blobs().size(&tenant("a"), id).await.unwrap();
    assert_eq!(stored, Some(LONG as u64));
    assert_eq!(
        host.app.runs.blobs().size(&tenant("b"), id).await.unwrap(),
        None
    );

    // The limits answer before the client sends a byte.
    let mut large = declaration(&content);
    large["size"] = json!(BLOBS.blob + 1);
    let (status, _) = declare(&host, &device, &large).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let part = BLOBS.blob as usize;
    for filler in 2..4 {
        put(&host, "a", &vec![filler; part]).await.unwrap();
    }
    let (status, body) = declare(&host, &device, &declaration(&vec![4; part])).await;
    assert_eq!(
        (status, &body["error"]),
        (
            StatusCode::INSUFFICIENT_STORAGE,
            &json!("storage_quota_exceeded")
        )
    );
    assert!(host.clock.failures.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_device_reads_the_blobs_of_its_own_tasks_only() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let neighbour = host.pair("a", 2).await;
    let stranger = host.pair("b", 3).await;
    let content = vec![1; LONG];
    let id = instruct(&host, "a", "task", &device, &content).await;
    // A second task with the same blob, which the device may read already.
    instruct(&host, "a", "again", &device, &content).await;

    let (store, owner, hex) = (host.app.runs.store(), tenant("a"), id.hex());
    let used = store.places(&owner, "blob-uses", "blob", &hex, None, 10);
    let used = used.await.unwrap();
    let runs = ["again", "task"].map(|run| (0, format!("{hex}/{run}/offer")));
    assert_eq!(used, runs);

    let answer = fetch(&host, &address(&host, &device, id).await.unwrap()).await;
    assert_eq!(answer.status(), StatusCode::OK);
    assert_eq!(answer.body().size_hint().exact(), Some(LONG as u64));
    for (name, value) in [
        ("content-length", "600000"),
        ("content-type", "text/plain"),
        ("content-disposition", "attachment"),
        ("x-content-type-options", "nosniff"),
    ] {
        assert_eq!(answer.headers()[name], value);
    }
    assert!(bytes(answer).await == (content, true));

    // The same answer as for a blob that does not exist, also when the tenant of the stranger has
    // the same bytes.
    put(&host, "b", &vec![1; LONG]).await.unwrap();
    for (other, id) in [
        (&neighbour, id),
        (&stranger, id),
        (&device, BlobId::of(b"unknown")),
    ] {
        let refused = address(&host, other, id).await;
        assert_eq!(refused, Err(StatusCode::NOT_FOUND));
    }
    // Images count as well.
    let image = put(&host, "a", b"image").await.unwrap();
    assert!(address(&host, &neighbour, image).await.is_err());
    let mut payload = offer_payload("agent");
    let mut blob = reference(b"image");
    blob["contentType"] = json!("image/png");
    payload["images"] = json!([{ "blob": blob, "mediaType": "image/png" }]);
    submit_offer(&host.app, "a", "image", &neighbour.id, &payload)
        .await
        .unwrap();
    assert!(address(&host, &neighbour, image).await.is_ok());
}

#[tokio::test]
async fn an_offer_with_a_blob_that_the_tenant_lacks_is_refused() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    put(&host, "a", b"content").await.unwrap();
    put(&host, "b", b"foreign").await.unwrap();
    let mut renamed = reference(b"content");
    renamed["blobId"] = json!("blob_1");
    let mut resized = reference(b"content");
    resized["size"] = json!(8);
    for (wrong, blob) in [renamed, resized, reference(b"foreign")].iter().enumerate() {
        let mut payload = offer_payload("agent");
        payload["instruction"] = json!({ "blobRef": blob });
        let run = format!("wrong-{wrong}");
        let refused = submit_offer(&host.app, "a", &run, &device.id, &payload);
        assert!(
            matches!(refused.await, Err(RunError::JoinRefused(_))),
            "{blob}"
        );
        let found = host
            .app
            .runs
            .get(&tenant("a"), &support::run_id(&run))
            .await;
        assert!(found.unwrap().is_none());
    }

    // A repeated request is no new one, whatever became of its blob.
    let id = instruct(&host, "a", "task", &device, b"content").await;
    std::fs::remove_file(file(&host, id)).unwrap();
    let mut payload = offer_payload("agent");
    payload["instruction"] = json!({ "blobRef": reference(b"content") });
    let repeated = submit_offer(&host.app, "a", "task", &device.id, &payload).await;
    assert_eq!(repeated.unwrap(), Applied::Replayed);
}

#[tokio::test]
async fn an_address_allows_one_thing_for_a_while() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let id = instruct(&host, "a", "task", &device, b"first").await;
    let other = instruct(&host, "a", "other", &device, b"other").await;
    let read = address(&host, &device, id).await.unwrap();
    let (_, body) = declare(&host, &device, &declaration(b"new")).await;
    let write = body["uploadUrl"].as_str().unwrap().to_owned();
    let refused = async |request: Request<String>| {
        let status = host.app.handle(request).await.status();
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    };
    let get = |address: &str| Request::get(address).body(String::new()).unwrap();
    let store = |address: &str| Request::put(address).body("new".to_owned()).unwrap();

    refused(store(&read)).await;
    refused(get(&write)).await;
    refused(get(&read.replace(&id.hex(), &other.hex()))).await;
    refused(get(&read.replace("until=", "until=9"))).await;
    refused(get(read.split_once("&sig=").unwrap().0)).await;
    refused(get(&format!("{read}A"))).await;
    refused(store(&write.replace("size=3", "size=4"))).await;
    let mut elsewhere = host.app.clone();
    elsewhere.address_key = AddressKey::new([8; 32]);
    let answer = elsewhere.handle(get(&read)).await;
    assert_eq!(answer.status(), StatusCode::UNAUTHORIZED);

    host.advance(15 * MINUTE - 1);
    assert_eq!(fetch(&host, &read).await.status(), StatusCode::OK);
    host.advance(1);
    refused(get(&read)).await;
    refused(store(&write)).await;
}

#[tokio::test]
async fn a_revoked_device_loses_its_addresses() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let id = instruct(&host, "a", "task", &device, b"content").await;
    let read = address(&host, &device, id).await.unwrap();
    let installation = InstallationId::new(&*device.id).unwrap();
    assert!(host.app.revoke(&tenant("a"), &installation).await.unwrap());
    assert_eq!(fetch(&host, &read).await.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn exchanged_content_does_not_reach_a_device() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let content = vec![1; LONG];
    let id = instruct(&host, "a", "task", &device, &content).await;
    let read = address(&host, &device, id).await.unwrap();

    // Exchanged while the answer is on its way: it breaks off and has only right bytes.
    let answer = fetch(&host, &read).await;
    std::fs::write(file(&host, id), vec![2; LONG]).unwrap();
    assert!(bytes(answer).await == (Vec::new(), false));

    // Exchanged before the request.
    let answer = fetch(&host, &read).await;
    assert_eq!(answer.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(support::text(answer).1, r#"{"error":"blob_corrupt"}"#);
    let failures = host.clock.failures.lock().unwrap().clone();
    assert_eq!(failures.len(), 2);
    assert!(failures.iter().all(|failure| failure.contains("Corrupt")));
}

#[tokio::test]
async fn a_silent_upload_gives_its_place_back() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let content = vec![1; LONG];
    let (_, body) = declare(&host, &device, &declaration(&content)).await;
    let to = body["uploadUrl"].as_str().unwrap();
    let id = BlobId::of(&content);
    let owner = tenant("a");
    let begin = || Upload::begin(host.app.runs.blobs(), &owner, id, LONG as u64);
    // One place is left.
    let other = begin().await.unwrap();
    let silent = Request::put(to).body(Silent(Some(Bytes::from_static(&[1]))));
    let answer = host.app.handle(silent.unwrap()).await;
    assert_eq!(answer.status(), StatusCode::REQUEST_TIMEOUT);
    let another = begin().await.unwrap();
    let status = upload(&host, to, &content).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    drop((other, another));
    assert_eq!(upload(&host, to, &content).await, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn one_device_does_not_take_every_place_for_uploads() {
    let mut host = Host::new();
    host.app.settings.uploads_per_device = 1;
    let device = host.pair("a", 1).await;
    let mut addresses = Vec::new();
    for content in [b"one", b"two"] {
        let (_, body) = declare(&host, &device, &declaration(content)).await;
        addresses.push(body["uploadUrl"].as_str().unwrap().to_owned());
    }
    let [one, two] = &*addresses else {
        unreachable!()
    };
    let second = Request::put(two).body(Pieces(VecDeque::new())).unwrap();
    let app = host.app.clone();
    let meanwhile = Box::pin(async move {
        let answer = app.handle(second).await;
        assert_eq!(answer.status(), StatusCode::TOO_MANY_REQUESTS);
    });
    *host.clock.meanwhile.lock().unwrap() = Some((usize::MAX, meanwhile));
    let silent = Request::put(one).body(Silent(None)).unwrap();
    let answer = host.app.handle(silent).await;
    assert_eq!(answer.status(), StatusCode::REQUEST_TIMEOUT);
    assert!(host.clock.meanwhile.lock().unwrap().is_none());
    assert_eq!(upload(&host, two, b"two").await, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn an_upload_ends_in_time_and_only_for_a_device_that_is_still_there() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let content = vec![1; LONG];
    let (_, body) = declare(&host, &device, &declaration(&content)).await;
    let to = body["uploadUrl"].as_str().unwrap();
    let dripping = Request::put(to).body(Dripping(host.clock.clone())).unwrap();
    let answer = host.app.handle(dripping).await;
    assert_eq!(answer.status(), StatusCode::REQUEST_TIMEOUT);

    let (_, body) = declare(&host, &device, &declaration(&content)).await;
    let to = body["uploadUrl"].as_str().unwrap();
    let app = host.app.clone();
    let installation = InstallationId::new(&*device.id).unwrap();
    let revoked = Box::pin(async move {
        assert!(app.revoke(&tenant("a"), &installation).await.unwrap());
    });
    // While the bytes arrive.
    *host.clock.meanwhile.lock().unwrap() = Some((5, revoked));
    assert_eq!(upload(&host, to, &content).await, StatusCode::UNAUTHORIZED);
    assert!(host.clock.meanwhile.lock().unwrap().is_none());
    let blobs = host.app.runs.blobs();
    let stored = blobs.size(&tenant("a"), BlobId::of(&content)).await;
    assert_eq!(stored.unwrap(), None);
}

/// Lets time pass, and gives the device a new token after it.
async fn wait(host: &Host, device: &mut Device, ms: u64) {
    host.advance(ms);
    let body = json!({ "deviceId": device.id });
    let (_, challenge) = host.post("/byok/challenge", body).await;
    let nonce = challenge["nonce"].as_str().unwrap();
    let (status, renewed) = host.post("/byok/token", device.signed(nonce)).await;
    assert_eq!(status, StatusCode::OK);
    device.token = renewed["accessToken"].as_str().unwrap().to_owned();
}

/// Every page of both clean-ups. Nothing fails.
async fn clean(app: &App, now: u64) {
    let runs = app.runs.clean(Keep::DEFAULT, now, None, 100).await;
    let blobs = app.runs.clean_blobs(now, None, 100).await.unwrap();
    assert!(runs.unwrap().failed.is_empty() && blobs.failed.is_empty());
}

#[tokio::test]
async fn an_upload_stays_for_a_week_and_what_a_run_made_for_ever() {
    let host = Host::new();
    let mut device = host.pair("a", 1).await;
    let content = vec![1; LONG];
    let finalize = format!("/byok/blobs/{}/finalize", BlobId::of(&content));
    // The time of the first upload is over in every round. The clean-up comes in between the bytes
    // of the next one, at every look of the server at its clock.
    for looks in 0..30 {
        let (_, body) = declare(&host, &device, &declaration(&content)).await;
        let to = body["uploadUrl"].as_str().unwrap();
        let app = host.app.clone();
        let now = host.clock.now.load(SeqCst);
        let cleaning = Box::pin(async move { clean(&app, now).await });
        *host.clock.meanwhile.lock().unwrap() = Some((looks, cleaning));
        assert_eq!(upload(&host, to, &content).await, StatusCode::NO_CONTENT);
        let overtaken = host.clock.meanwhile.lock().unwrap().take().is_none();
        let (status, _) = call(&host, &device, Method::POST, &finalize).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{looks}");
        if !overtaken {
            assert!(looks > 9, "{looks}");
            break;
        }
        wait(&host, &mut device, WEEK).await;
    }
    wait(&host, &mut device, WEEK - 1).await;
    let now = || host.clock.now.load(SeqCst);
    clean(&host.app, now()).await;
    host.offer("a", "task", &device.id).await;
    let claim = message(1, "task.claim", "task.1", json!({ "deviceId": device.id }));
    assert_eq!(host.outcome_of(&device, claim).await, "accepted -");
    let artifact = made(2, "task.1", &content);
    assert_eq!(host.outcome_of(&device, artifact).await, "accepted -");
    let (_, body) = declare(&host, &device, &declaration(b"result")).await;
    let to = body["uploadUrl"].as_str().unwrap();
    assert_eq!(upload(&host, to, b"result").await, StatusCode::NO_CONTENT);
    // The device never sent the last one. The work counts, as in TypeScript, and the log says so.
    let refs = [&content[..], b"result", b"nobody has it"].map(reference);
    let done = json!({ "summary": "done", "sessionRef": "session-1", "artifactRefs": refs });
    let done = message(3, "task.complete", "task.1", done);
    assert_eq!(host.outcome_of(&device, done).await, "accepted -");
    {
        let failures = host.clock.failures.lock().unwrap();
        let lost = BlobId::of(b"nobody has it").to_string();
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(failures[0].contains("task.1") && failures[0].contains(&lost));
    }
    host.advance(2 * WEEK);
    clean(&host.app, now()).await;
    let (owner, task) = (tenant("a"), support::run_id("task"));
    assert_eq!(
        host.app.runs.store().request(&owner, &task).await.unwrap(),
        None
    );
    for kept in [&content[..], b"result"] {
        let stored = read(host.app.runs.blobs(), &owner, BlobId::of(kept), LONG).await;
        assert!(stored.unwrap().unwrap() == kept);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn bytes_arrive_over_a_socket_as_they_come() {
    let coordinator = Coordinator::start().await;
    let host = &coordinator.host;
    let device = host.pair("a", 1).await;
    // Not UTF-8, and more than one chunk of the store.
    let content: Vec<u8> = (0..LONG).map(|index| (index * 7 % 251) as u8).collect();
    let (_, body) = declare(host, &device, &declaration(&content)).await;
    let to = body["uploadUrl"].as_str().unwrap();
    let address = coordinator.server.strip_prefix("http://").unwrap();
    let mut stream = TcpStream::connect(address).await.unwrap();
    let head = format!(
        "PUT {to} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\
         Transfer-Encoding: chunked\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let (first, rest) = content.split_at(300_000);
    let staged = || {
        let staged = std::fs::read_dir(host.dir.path().join("blobs/staged")).unwrap();
        staged
            .map(|file| file.unwrap().metadata().unwrap().len())
            .sum::<u64>()
    };
    for part in [first, rest] {
        let size = format!("{:x}\r\n", part.len());
        for bytes in [size.as_bytes(), part, b"\r\n"] {
            stream.write_all(bytes).await.unwrap();
        }
        // The first part is on the disk before the second one is sent.
        while part.len() == first.len() && staged() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    stream.write_all(b"0\r\n\r\n").await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 204"), "{answer}");
    let stored = read(
        host.app.runs.blobs(),
        &tenant("a"),
        BlobId::of(&content),
        LONG,
    )
    .await;
    assert!(stored.unwrap().unwrap() == content);
}

fn made(number: u8, task: &str, bytes: &[u8]) -> Value {
    let mut made = message(number, "task.artifact", task, json!({}));
    let blob = reference(bytes);
    made["payload"] = json!({ "name": "a.txt", "contentType": "text/plain", "blobRef": blob });
    made
}

#[tokio::test]
async fn an_artifact_is_kept_once_for_the_attempt_that_made_it() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let other = host.pair("a", 2).await;
    for (run, device) in [("task", &device), ("foreign", &other)] {
        host.offer("a", run, &device.id).await;
        let claim = json!({ "deviceId": device.id });
        let claim = message(1, "task.claim", &format!("{run}.1"), claim);
        assert_eq!(host.outcome_of(device, claim).await, "accepted -");
    }
    for (device, bytes) in [(&device, b"mine"), (&other, b"else")] {
        let (_, body) = declare(&host, device, &declaration(bytes)).await;
        let to = body["uploadUrl"].as_str().unwrap();
        assert_eq!(upload(&host, to, bytes).await, StatusCode::NO_CONTENT);
    }
    let mut small = message(3, "task.artifact", "task.1", json!({}));
    small["payload"] = json!({ "name": "b", "contentType": "text/plain", "inline": "Yg==" });
    let mut changed = small.clone();
    changed["payload"]["name"] = json!("c");
    let mut large = made(9, "task.1", b"mine");
    large["payload"]["name"] = json!("n".repeat(512 * 1024));
    for (sent, expected) in [
        (made(2, "task.1", b"mine"), "accepted -"),
        (made(2, "task.1", b"mine"), "duplicate -"),
        (small.clone(), "accepted -"),
        (changed, "rejected state_conflict"),
        (large, "rejected limit_exceeded"),
        (
            made(4, "task.1", b"nobody has it"),
            "rejected not_permitted",
        ),
        // It knows the digest, and did not make the content.
        (made(5, "task.1", b"else"), "rejected not_permitted"),
        (made(6, "foreign.1", b"mine"), "rejected not_permitted"),
    ] {
        assert_eq!(
            host.outcome_of(&device, sent.clone()).await,
            expected,
            "{sent}"
        );
    }
    let done = json!({ "summary": "done", "sessionRef": "session-1" });
    let done = message(7, "task.complete", "task.1", done);
    assert_eq!(host.outcome_of(&device, done).await, "accepted -");
    // After the end nothing new comes, and a repeated message still gets its answer.
    let mut late = small.clone();
    late["id"] = made(8, "", b"")["id"].clone();
    let late = host.outcome_of(&device, late).await;
    assert_eq!(late, "rejected state_conflict");
    assert_eq!(host.outcome_of(&device, small).await, "duplicate -");

    let runs = &host.app.runs;
    let (owner, task) = (tenant("a"), support::run_id("task"));
    let all = runs.artifacts(&owner, &task, 0, 10).await.unwrap();
    let names = all.iter().map(|made| match &made.artifact {
        Artifact::Plain(plain) => (made.number, made.attempt.as_str(), &*plain.name),
        Artifact::Sealed(_) => unreachable!(),
    });
    let expected = [(1, "task.1", "a.txt"), (2, "task.1", "b")];
    assert_eq!(names.collect::<Vec<_>>(), expected);
    assert_eq!(
        runs.artifacts(&owner, &task, 1, 10).await.unwrap(),
        all[1..]
    );
    // The clean-up finds the blob from the run, and the run from the blob.
    let mine = BlobId::of(b"mine").hex();
    let used = format!("{mine}/task/artifact");
    for (index, group) in [("run", "task/artifact"), ("blob", &*mine)] {
        let store = runs.store();
        let found = store
            .places(&owner, "blob-uses", index, group, None, 10)
            .await;
        assert_eq!(found.unwrap(), [(0, used.clone())]);
    }
    let elsewhere = runs.artifacts(&tenant("b"), &task, 0, 10).await;
    assert_eq!(elsewhere.unwrap(), []);
}
