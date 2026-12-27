//! What a task gets to run with, and the instruction that lies at the Host.

use crate::connection::{outbox, paired, transport};
use crate::device::{Device, Nothing};
use crate::host::{Host, TENANT};
use byok_device::admission::TaskAdmission;
use byok_device::blobs::{BlobError, Blobs, Upload as _};
use byok_device::executions::{Declined, Work};
use byok_device::home::DeviceRoot;
use byok_device::profiles::{Profiles, ProjectionError};
use byok_device::providers::Providers;
use byok_device::runtimes::{Candidate, Runtimes};
use byok_device::skills::{SKILL_SELECTION_CAPABILITY, Skills};
use byok_device::workspaces::{Admission as _, Place};
use byok_kernel::device::Offer;
use byok_kernel::{AgentId, AttemptId, Executor};
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{Descriptor, Runtime as _, open};
use byok_store::SqliteProfileStore;
use byok_wire::v9::{MessageType, Payload};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::watch;

const TEXT: &str = "Say hello, at length.";

struct Desk {
    host: Host,
    admission: TaskAdmission,
    blobs: Blobs,
    place: Place,
    profiles: Arc<Profiles>,
    _directory: TempDir,
    _device: Device,
}

impl Desk {
    async fn new() -> Self {
        let (host, device) = (Host::start(), Device::new());
        let transport = transport(&paired(&host, &device).await);
        let directory = tempfile::tempdir().unwrap();
        let store = SqliteProfileStore::open(&directory.path().join("profiles")).unwrap();
        let profiles = Arc::new(transport.profiles(Arc::new(store)));
        let root = directory.path().canonicalize().unwrap().join("root");
        let root = DeviceRoot::open(&root).unwrap();
        let providers = Providers::open(&root, Box::new(Nothing)).unwrap();
        let agent = |id: &str, can: bool, opening: bool| Candidate {
            runtime: Arc::new(ScriptedRuntime::new(Descriptor {
                id: Executor::new(id).unwrap(),
                resume: can,
                tool_gate: can,
                read_only: can,
                images: can,
                instructions: can,
                opening,
                skills: can,
                ..ScriptedRuntime::plain().descriptor().clone()
            })),
            executable: None,
        };
        let candidates = vec![
            agent("plain", false, false),
            agent("able", true, false),
            agent("keeper", true, true),
        ];
        let runtimes = Runtimes::new(candidates, Arc::new(providers));
        let blobs = transport.blobs();
        let outbox = outbox(&transport, directory.path(), profiles.clone()).await;
        let env = BTreeMap::from([("NAME".into(), "value".into())]);
        Self {
            host,
            admission: TaskAdmission::new(runtimes, env, true, Arc::new(blobs.clone()), outbox),
            blobs,
            profiles,
            place: Place {
                home: "/home".into(),
                reads: None,
                scratch: byok_platform::directory::Directory::full_path(
                    &directory.path().canonicalize().unwrap(),
                )
                .unwrap(),
                state: "/state".into(),
            },
            _directory: directory,
            _device: device,
        }
    }

    async fn admit(&self, target: &Value, instruction: &Value) -> Result<Work, Declined> {
        let changes = json!({ "target": target, "instruction": instruction });
        self.admit_with(&changes).await
    }

    /// An offer of a new session for revision 1 of the agent, with these other fields.
    async fn admit_with(&self, changes: &Value) -> Result<Work, Declined> {
        let offer = Offer {
            attempt: AttemptId::new("task-1").unwrap(),
            agent: AgentId::new("agent-1").unwrap(),
            seals_input: false,
            seals_output: false,
        };
        let mut content = json!({
            "v": 9,
            "id": "00000000-0000-4000-8000-000000000001",
            "ts": "2026-01-01T00:00:00Z",
            "type": "task.offer",
            "task_id": "task-1",
            "seq": 1,
            "payload": {
                "instruction": "go",
                "agentRef": { "agentId": "agent-1", "profileRevision": "1" },
                "session": { "mode": "fresh" },
                "target": auto(),
                "limits": { "maxDurationMs": 5000 },
                "coordinator": true,
                "agentMemory": "none",
                "images": [{ "blob": blob(TEXT.len())["blobRef"], "mediaType": "image/webp" }],
                // A new session needs it.
                "egressPolicy": {
                    "policyRevision": "default-v1",
                    "activity": {
                        "delivery": "latest-value", "maxCoalesceMs": 250, "maxEventBytes": 262_144,
                    },
                    "reliable": {
                        "maxPendingEventsPerAgent": 256,
                        "maxPendingBytesPerAgent": 4_194_304,
                        "maxPendingBytesPerTenant": 16_777_216,
                    },
                    "transfers": {
                        "workspace": "disabled", "transcript": "disabled", "artifact": "disabled",
                    },
                },
            },
        });
        for (name, value) in changes.as_object().unwrap() {
            content["payload"][name] = value.clone();
            if value.is_null() {
                content["payload"].as_object_mut().unwrap().remove(name);
            }
        }
        let content = content.to_string();
        let admitted = self.admission.admit(&offer, &content, &self.place);
        admitted.await
    }

    /// The code of a refusal, and whether the offer can come again.
    async fn refused(&self, target: &Value, instruction: &Value) -> (Option<String>, bool) {
        refusal(self.admit(target, instruction).await)
    }

    /// What the Host hears about a projection. `answer` is its status and what differs in the body.
    async fn project(
        &self,
        push: &Value,
        (status, answer): (u16, Value),
    ) -> (Value, Result<(), ProjectionError>) {
        let mut body = json!({
            "tenantId": TENANT,
            "deviceId": "device-1",
            "requestId": push["requestId"],
            "agentRef": push["agentRef"],
            "projectionHash": push["projectionHash"],
            "completedAt": "2026-01-01T00:00:00Z",
        });
        for (name, value) in answer.as_object().unwrap() {
            body[name] = value.clone();
        }
        if status != 200 {
            body = answer;
        }
        self.host.state().forced = vec![(status, body.to_string())];
        let push = Payload::decode(MessageType::AgentHomeProjection, &push.to_string());
        let Payload::AgentHomeProjection(push) = push.unwrap() else {
            unreachable!()
        };
        let taken = self.profiles.take(*push).await;
        let asked = std::mem::take(&mut self.host.state().forced).is_empty();
        let said = self.host.state().body["outcome"].clone();
        (if asked { said } else { Value::Null }, taken)
    }
}

fn refusal(admitted: Result<Work, Declined>) -> (Option<String>, bool) {
    let Err(Declined::Unable(refusal)) = admitted else {
        panic!("it is admitted")
    };
    let code = refusal.code.map(|code| code.as_str().to_owned());
    (code, refusal.retryable)
}

/// The Host begins another session after this one.
fn lost_session() -> (Option<String>, bool) {
    (Some("reader_session_unavailable".into()), false)
}

fn resume(session: &str) -> Value {
    json!({ "mode": "resume", "sessionRef": session })
}

fn auto() -> Value {
    json!({ "lane": "auto" })
}

fn digest(text: &str) -> String {
    let digest = Sha256::digest(text);
    let digest: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("sha256:{digest}")
}

fn blob(size: usize) -> Value {
    json!({ "blobRef": {
        "blobId": "a/b",
        "contentHash": digest(TEXT),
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
    // The Host never said any.
    assert_eq!(work.launch.instructions, None);

    let session = open(&*work.runtime, work.launch).await.unwrap();
    session.control.close().await.unwrap();
    let again = json!({ "session": resume("scripted") });
    let work = desk.admit_with(&again).await.unwrap();
    assert_eq!(work.launch.resume.unwrap().0, "scripted");
    let unknown = json!({ "session": resume("earlier") });
    let declined = desk.admit_with(&unknown).await;
    assert_eq!(refusal(declined), lost_session());

    let named = json!({
        "lane": "harness", "harnessId": "other", "selection": { "mode": "device-default" },
    });
    let (code, _) = desk.refused(&named, &json!("go")).await;
    assert_eq!(code.as_deref(), Some("runtime_unavailable"));
}

/// The user turns it on and off while the device runs.
#[tokio::test]
async fn only_the_consent_of_the_user_lets_an_agent_work_without_asking() {
    let mut desk = Desk::new().await;
    let writer = |session: Value| json!({ "coordinator": null, "session": session });
    let fresh = || json!({ "mode": "fresh" });
    let work = desk.admit_with(&writer(fresh())).await.unwrap();
    assert!(!work.launch.without_asking);

    let (consent, consented) = watch::channel(false);
    desk.admission = desk.admission.with_consent(consented);
    for is_on in [true, false] {
        consent.send_replace(is_on);
        let coordinator = desk.admit(&auto(), &json!("go")).await.unwrap();
        assert!(coordinator.launch.read_only && !coordinator.launch.without_asking);

        let work = desk.admit_with(&writer(fresh())).await.unwrap();
        assert_eq!(work.launch.without_asking, is_on);
        let session = open(&*work.runtime, work.launch).await.unwrap();
        session.control.close().await.unwrap();
        // It goes on only under the choice that it began with.
        let again = writer(resume("scripted"));
        assert!(desk.admit_with(&again).await.is_ok());
        consent.send_replace(!is_on);
        assert_eq!(refusal(desk.admit_with(&again).await), lost_session());
    }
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

fn push(id: u8, revision: &str, persona: &str) -> Value {
    let content = json!({ "persona": persona, "schemaVersion": "bot-profile.v1" });
    // Its canonical form has the keys in this order.
    let canonical = format!(r#"{{"persona":"{persona}","schemaVersion":"bot-profile.v1"}}"#);
    json!({
        "requestId": format!("00000000-0000-4000-8000-0000000000{id:02}"),
        "agentRef": { "agentId": "agent-1", "profileRevision": revision },
        "projectionHash": digest(&canonical),
        "projection": content,
    })
}

#[tokio::test]
async fn the_host_projects_what_an_agent_begins_with() {
    let desk = Desk::new().await;
    let stored = |status: &str| (200, json!({ "status": status }));
    let first = push(1, "2", "Be brief.");
    let mut rendered = push(6, "2", "Be very brief.");
    rendered["hostRevision"] = json!(1);
    let offer = |revision: &str, session: Value| {
        json!({
            "agentRef": { "agentId": "agent-1", "profileRevision": revision },
            "session": session,
        })
    };
    let fresh = || json!({ "mode": "fresh" });

    for (push, outcome) in [
        (&first, "applied"),
        // The answer was lost.
        (&first, "applied"),
        (&push(2, "2", "Be brief."), "idempotent"),
        (&push(3, "2", "Be loud."), "conflict"),
        (&push(4, "1", "Be loud."), "stale"),
    ] {
        let (said, taken) = desk.project(push, stored(outcome)).await;
        assert!(taken.is_ok(), "{push} {taken:?}");
        assert_eq!(said, outcome, "{push}");
    }
    let path = "/byok/agent-home-projections/00000000-0000-4000-8000-000000000004/completion";
    assert_eq!(desk.host.state().last.0, format!("PUT {path} HTTP/1.1\r\n"));

    let work = desk.admit_with(&offer("2", fresh())).await.unwrap();
    assert_eq!(work.launch.instructions.as_deref(), Some("Be brief."));
    let session = open(&*work.runtime, work.launch).await.unwrap();
    session.control.close().await.unwrap();
    let work = desk.admit_with(&offer("2", resume("scripted"))).await;
    let work = work.unwrap();
    assert_eq!(work.launch.instructions.as_deref(), Some("Be brief."));
    // The projection of a later revision can be on its way.
    for (revision, retryable) in [("1", false), ("3", true)] {
        let declined = desk.admit_with(&offer(revision, fresh())).await;
        assert_eq!(refusal(declined), (None, retryable), "{revision}");
    }

    let (said, taken) = desk.project(&rendered, stored("applied")).await;
    assert!(taken.is_ok(), "{taken:?}");
    assert_eq!(said, "applied");
    let declined = desk.admit_with(&offer("2", resume("scripted"))).await;
    assert_eq!(refusal(declined), lost_session());
    let work = desk.admit_with(&offer("2", fresh())).await.unwrap();
    assert_eq!(work.launch.instructions.as_deref(), Some("Be very brief."));
}

#[tokio::test]
async fn a_projection_comes_again_until_the_host_has_its_answer() {
    let desk = Desk::new().await;
    let good = push(1, "2", "Be brief.");
    let error = |status, code: &str| (status, json!({ "error": code }));
    for answer in [
        error(503, ""),
        error(404, "not found"),
        error(409, "agent_capability_missing"),
        (200, json!({ "status": "pending" })),
        (200, json!({ "status": "applied", "deviceId": "other" })),
    ] {
        let what = format!("{answer:?}");
        let (said, taken) = desk.project(&good, answer).await;
        assert_eq!(said, "applied", "{what}");
        assert!(
            matches!(taken, Err(ProjectionError::Unavailable(_))),
            "{what}"
        );
    }
    for answer in [
        error(404, "agent_home_projection_request_not_found"),
        error(409, "agent_home_projection_completion_conflict"),
        error(422, "agent_home_projection_receipt_mismatch"),
    ] {
        let what = format!("{answer:?}");
        let (_, taken) = desk.project(&good, answer).await;
        assert!(matches!(taken, Err(ProjectionError::Refused(_))), "{what}");
    }

    let mut other = push(2, "3", "Be loud.");
    other["projectionHash"] = good["projectionHash"].clone();
    let mut unknown = push(3, "3", "Be loud.");
    unknown["projection"] = json!({ "persona": "Be loud." });
    unknown["projectionHash"] = json!(digest(r#"{"persona":"Be loud."}"#));
    for bad in [other, unknown] {
        let (said, taken) = desk.project(&bad, (200, json!({}))).await;
        assert_eq!(said, Value::Null);
        assert!(
            matches!(taken, Err(ProjectionError::Content(_))),
            "{taken:?}"
        );
    }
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

#[tokio::test]
async fn local_skills_are_projected_and_missing_or_tampered_skills_decline_before_claim() {
    use byok_device::connection::Introduction;
    use byok_device::runtimes::Scan;
    use byok_wire::v9::common::SkillId;

    let mut desk = Desk::new().await;
    // Without a skill library configured, requiredSkills is declined before claim.
    assert_eq!(
        refusal(
            desk.admit_with(&json!({ "requiredSkills": ["review"] }))
                .await
        ),
        (Some("offer_capability_missing".into()), false)
    );

    let lib_dir = desk
        ._directory
        .path()
        .canonicalize()
        .unwrap()
        .join("skills-lib");
    let review_dir = lib_dir.join("review");
    fs::create_dir_all(&review_dir).unwrap();
    fs::write(
        review_dir.join("SKILL.md"),
        "---\nname: Code Review\ndescription: Review diffs\nallowed-tools: Bash\n---\nCheck edge cases.\n",
    )
    .unwrap();
    fs::write(review_dir.join("notes.txt"), "extra").unwrap();

    let skills = Skills::from_root(&lib_dir).unwrap();
    assert!(skills.contains(&SkillId::new("review").unwrap()));
    desk.admission = desk.admission.with_skills(skills);

    let intro = Introduction::of_tasks("0.0.0", Scan::default())
        .unwrap()
        .with_skills()
        .unwrap();
    assert!(
        intro
            .capabilities
            .iter()
            .any(|cap| cap == SKILL_SELECTION_CAPABILITY)
    );

    // Unknown skill declines with fixed code before claim.
    assert_eq!(
        refusal(
            desk.admit_with(&json!({ "requiredSkills": ["absent"] }))
                .await
        ),
        (Some("offer_capability_missing".into()), false)
    );

    // Known skill on capable runtime projects sanitized SKILL.md into scratch.
    let work = desk
        .admit_with(&json!({ "requiredSkills": ["review"] }))
        .await
        .unwrap();
    assert_eq!(work.launch.skills.len(), 1);
    let projected = &work.launch.skills[0];
    assert_eq!(projected.id, "review");
    assert_eq!(projected.name, "Code Review");
    let scratch = byok_platform::directory::Directory::full_path(&desk.place.scratch).unwrap();
    assert!(projected.dir.starts_with(scratch));
    let staged_md = fs::read_to_string(projected.dir.join("SKILL.md")).unwrap();
    assert!(!staged_md.contains("allowed-tools"), "{staged_md}");
    assert!(staged_md.contains("Check edge cases."), "{staged_md}");
    assert_eq!(
        fs::read_to_string(projected.dir.join("notes.txt")).unwrap(),
        "extra"
    );

    // Modifying a pinned file after pinning declines with context_hash_mismatch before claim.
    fs::write(review_dir.join("notes.txt"), "tampered").unwrap();
    assert_eq!(
        refusal(
            desk.admit_with(&json!({ "requiredSkills": ["review"] }))
                .await
        ),
        (Some("context_hash_mismatch".into()), false)
    );
}

/// An agent that may drop its first message has everything in its instructions.
#[tokio::test]
async fn only_an_agent_that_keeps_its_first_message_gets_a_part_of_the_projection_there() {
    let desk = Desk::new().await;
    let split = |id: u8, revision: &str, shared: usize| {
        let persona = "Größe zählt.  You are Ada. ";
        let canonical = format!(
            r#"{{"persona":"{persona}","schemaVersion":"bot-profile.v1","sharedBytes":{shared}}}"#
        );
        let mut push = push(id, revision, persona);
        push["projection"]["sharedBytes"] = shared.into();
        push["projectionHash"] = digest(&canonical).into();
        push
    };
    let stored = || (200, json!({ "status": "applied" }));
    let (_, taken) = desk.project(&split(1, "1", 15), stored()).await;
    assert!(taken.is_ok(), "{taken:?}");
    for (harness, instructions, opening) in [
        ("able", "Größe zählt.  You are Ada. ", None),
        ("keeper", "Größe zählt.", Some("You are Ada.")),
    ] {
        let target = json!({
            "lane": "harness", "harnessId": harness, "selection": { "mode": "device-default" },
        });
        let launch = desk.admit_with(&json!({ "target": target })).await;
        let launch = launch.unwrap().launch;
        assert_eq!(launch.instructions.as_deref(), Some(instructions));
        assert_eq!(launch.opening.as_deref(), opening);
    }
    // In the middle of a letter, and behind the end.
    for (id, shared) in [(2, 3), (3, 99)] {
        let (_, taken) = desk.project(&split(id, "2", shared), stored()).await;
        assert!(
            matches!(taken, Err(ProjectionError::Content(_))),
            "{taken:?}"
        );
    }
}
