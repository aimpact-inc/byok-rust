//! What a task gets to run with, and the instruction that lies at the Host.

use crate::connection::{paired, transport};
use crate::device::{Device, Nothing};
use crate::host::Host;
use byok_device::admission::TaskAdmission;
use byok_device::blobs::{BlobError, Blobs, Upload as _};
use byok_device::executions::{Declined, Work};
use byok_device::home::DeviceRoot;
use byok_device::providers::Providers;
use byok_device::runtimes::{Candidate, Runtimes};
use byok_device::workspaces::{Admission as _, Place};
use byok_kernel::device::Offer;
use byok_kernel::{AgentId, AttemptId, Executor};
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{Descriptor, Runtime as _};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

const TEXT: &str = "Say hello, at length.";

struct Desk {
    host: Host,
    admission: TaskAdmission,
    blobs: Blobs,
    place: Place,
    _directory: TempDir,
    _device: Device,
}

impl Desk {
    async fn new() -> Self {
        let (host, device) = (Host::start(), Device::new());
        let blobs = transport(&paired(&host, &device).await).blobs();
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap().join("root");
        let root = DeviceRoot::open(&root).unwrap();
        let providers = Providers::open(&root, Box::new(Nothing)).unwrap();
        let agent = |id: &str, can: bool| Candidate {
            runtime: Arc::new(ScriptedRuntime::new(Descriptor {
                id: Executor::new(id).unwrap(),
                resume: can,
                tool_gate: can,
                read_only: can,
                images: can,
                ..ScriptedRuntime::plain().descriptor().clone()
            })),
            executable: None,
        };
        let candidates = vec![agent("plain", false), agent("able", true)];
        let runtimes = Runtimes::new(candidates, Arc::new(providers));
        let env = BTreeMap::from([("NAME".into(), "value".into())]);
        Self {
            host,
            admission: TaskAdmission::new(runtimes, env, true, blobs.clone()),
            blobs,
            place: Place {
                home: "/home".into(),
                reads: None,
                scratch: directory.path().into(),
                state: "/state".into(),
            },
            _directory: directory,
            _device: device,
        }
    }

    async fn admit(&self, target: &Value, instruction: &Value) -> Result<Work, Declined> {
        let offer = Offer {
            attempt: AttemptId::new("task-1").unwrap(),
            agent: AgentId::new("agent-1").unwrap(),
            seals_input: false,
            seals_output: false,
        };
        let content = json!({
            "v": 9,
            "id": "00000000-0000-4000-8000-000000000001",
            "ts": "2026-01-01T00:00:00Z",
            "type": "task.offer",
            "task_id": "task-1",
            "seq": 1,
            "payload": {
                "instruction": instruction,
                "agentRef": { "agentId": "agent-1", "profileRevision": "1" },
                "session": { "mode": "resume", "sessionRef": "earlier" },
                "target": target,
                "limits": { "maxDurationMs": 5000 },
                "coordinator": true,
                "images": [{ "blob": blob(TEXT.len())["blobRef"], "mediaType": "image/webp" }],
            },
        });
        let content = content.to_string();
        let admitted = self.admission.admit(&offer, &content, &self.place);
        admitted.await
    }

    /// The code of a refusal, and whether the offer can come again.
    async fn refused(&self, target: &Value, instruction: &Value) -> (Option<String>, bool) {
        let Err(Declined::Unable(refusal)) = self.admit(target, instruction).await else {
            panic!("it is admitted")
        };
        let code = refusal.code.map(|code| code.as_str().to_owned());
        (code, refusal.retryable)
    }
}

fn auto() -> Value {
    json!({ "lane": "auto" })
}

fn blob(size: usize) -> Value {
    let digest: String = Sha256::digest(TEXT)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    json!({ "blobRef": {
        "blobId": "a/b",
        "contentHash": format!("sha256:{digest}"),
        "size": size,
        "contentType": "text/plain",
    } })
}

#[tokio::test]
async fn an_admitted_task_has_everything_that_its_offer_says() {
    let desk = Desk::new().await;
    let work = desk.admit(&auto(), &json!("go")).await.unwrap();
    assert_eq!(work.runtime.descriptor().id.as_str(), "able");
    assert_eq!((&*work.prompt, work.host_approves), ("go", true));
    assert_eq!(work.time_limit, Some(Duration::from_secs(5)));
    assert!(work.launch.read_only);
    assert_eq!(work.launch.resume.unwrap().0, "earlier");
    assert_eq!(work.launch.cwd, desk.place.home);
    assert_eq!(work.launch.env.len(), 1);
    assert!(work.launch.images);
    // Nothing was fetched yet.
    let address = json!({ "downloadUrl": "/content" }).to_string();
    desk.host.state().forced = vec![(200, address), (200, TEXT.to_owned())];
    let images = work.images.unwrap();
    let files = images.files(images.of_prompt.as_ref()).await.unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].parent(), Some(&*desk.place.scratch));
    assert_eq!(files[0].extension().unwrap(), "webp");
    assert_eq!(fs::read_to_string(&files[0]).unwrap(), TEXT);

    let named = json!({
        "lane": "harness", "harnessId": "other", "selection": { "mode": "device-default" },
    });
    let (code, _) = desk.refused(&named, &json!("go")).await;
    assert_eq!(code.as_deref(), Some("runtime_unavailable"));
}

#[tokio::test]
async fn an_instruction_can_lie_at_the_host() {
    let desk = Desk::new().await;
    let address = |url: &str| (200, json!({ "downloadUrl": url }).to_string());
    let here = || address("/content?sig=secret");
    let answer = |answers: Vec<(u16, String)>| desk.host.state().forced = answers;

    answer(vec![here(), (200, TEXT.to_owned())]);
    let work = desk.admit(&auto(), &blob(TEXT.len())).await.unwrap();
    assert_eq!(work.prompt, TEXT);
    let last = desk.host.state().last.clone();
    // The address is its own credential.
    let expected = (
        "GET /content?sig=secret HTTP/1.1\r\n".to_owned(),
        String::new(),
    );
    assert_eq!(last, expected);

    let elsewhere = Host::start();
    let missing = || (404, json!({ "error": "blob not found" }).to_string());
    for (answers, size, code) in [
        (vec![missing()], TEXT.len(), Some("not_found")),
        (vec![here(), missing()], TEXT.len(), Some("not_found")),
        (vec![(503, String::new())], TEXT.len(), None),
        (vec![here(), (503, String::new())], TEXT.len(), None),
        // The address is of no use.
        (vec![address(&elsewhere.url)], TEXT.len(), None),
        // Other bytes, more of them, and fewer.
        (
            vec![here(), (200, TEXT.to_uppercase())],
            TEXT.len(),
            Some("invalid_request"),
        ),
        (
            vec![here(), (200, format!("{TEXT}{TEXT}"))],
            TEXT.len(),
            Some("invalid_request"),
        ),
        (
            vec![here(), (200, TEXT.to_owned())],
            TEXT.len() + 1,
            Some("invalid_request"),
        ),
        (vec![], 1 << 30, Some("limit_exceeded")),
    ] {
        let what = format!("{answers:?} {size}");
        answer(answers);
        let refused = desk.refused(&auto(), &blob(size)).await;
        assert_eq!(refused.0.as_deref(), code, "{what}");
        assert_eq!(refused.1, code.is_none(), "{what}");
        assert!(desk.host.state().forced.is_empty(), "{what}");
    }
    assert_eq!(elsewhere.state().requests, 0);
}

#[tokio::test]
async fn a_content_goes_to_the_host_in_three_steps() {
    let desk = Desk::new().await;
    let upload = || desk.blobs.upload(b"[1]".to_vec(), "application/json");
    let created = json!({ "blobId": "a/b", "uploadUrl": "/put?sig=secret" }).to_string();
    let answers = [(200, created), (204, String::new()), (204, String::new())];

    let before = desk.host.state().requests;
    desk.host.state().forced = answers.to_vec();
    let blob = upload().await.unwrap();
    assert_eq!((&*blob.blob_id, blob.size.get()), ("a/b", 3));
    assert_eq!(&*blob.content_type, "application/json");
    let last = desk.host.state().last.0.clone();
    assert_eq!(last, "POST /byok/blobs/a%2Fb/finalize HTTP/1.1\r\n");
    assert_eq!(desk.host.state().requests, before + 3);

    // The second step has the bytes, and its address is its own credential.
    let refused = (413, String::new());
    desk.host.state().forced = vec![answers[0].clone(), refused.clone()];
    let error = upload().await.unwrap_err();
    assert_eq!(error.to_string(), "the Host answered 413");
    assert_eq!(desk.host.state().body, json!([1]));
    let last = desk.host.state().last.clone();
    let expected = ("PUT /put?sig=secret HTTP/1.1\r\n".to_owned(), String::new());
    assert_eq!(last, expected);

    for answers in [vec![refused.clone()], [&answers[..2], &[refused]].concat()] {
        desk.host.state().forced = answers;
        assert!(matches!(upload().await, Err(BlobError::Unavailable(_))));
        assert!(desk.host.state().forced.is_empty());
    }
}
