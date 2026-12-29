//! The tools of a product, from the offer to the product's service on the Host.

use crate::connection::{outbox, paired, transport};
use crate::device::{Device, Nothing};
use crate::host::{Host, PRODUCT, SERVICE, TENANT};
use async_trait::async_trait;
use byok_device::admission::TaskAdmission;
use byok_device::assertions::{Assertions, LIFETIME};
use byok_device::connection::Introduction;
use byok_device::executions::{
    Declined, Executions, NoTurn, Outbox, Outgoing, Refusal, Turn, Unsealable,
};
use byok_device::gateway::{Definition, Listed, Tools as _};
use byok_device::home::{DeviceRoot, Homes};
use byok_device::identity::Identity;
use byok_device::providers::Providers;
use byok_device::runtimes::{Candidate, Runtimes, Scan};
use byok_device::search::{
    BYOK_WEB_SEARCH_TOOL, ProviderKey, Search, SearchCapability, SearchFallback, SearchRoute,
    SearchToolBackend, SearchToolProvider, SearchToolTarget, SlotChange, WebSearch,
};
use byok_device::toolsets::{BadToolset, TaskTools, Toolset, Toolsets};
use byok_device::workspaces::{Admission as _, AgentWorkspaces, Place};
use byok_kernel::device::{self, Execution, Message, Offer, Report};
use byok_kernel::{AgentId, ApprovalId, AttemptId, Executor, MessageId};
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{
    Control, ControlError, Descriptor, Event, Found, Launch, OpenError, Runtime, Session,
    SessionRef, StillRunning, ToolCall, ToolGate, TurnEnd, UserInput, Verdict,
};
use byok_store::{SqliteJournal, SqliteProfileStore};
use byok_wire::proof::{DeviceKeyRow, Envelope, ExpectedBinding, TaskAssertionClaims};
use byok_wire::v9::common::ToolsetId;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};

const AUDIENCE: &str = "example-tools";
const TOOLSET: &str = "example.orders.v1";
const LONG: Duration = Duration::from_secs(20);

fn toolset(id: &str, server: &str) -> Toolset {
    let definition = |name: &str, only_reads| Definition {
        name: name.into(),
        description: "About an order.".into(),
        input_schema: RawValue::from_string(r#"{"type":"object"}"#.into()).unwrap(),
        only_reads,
        is_harmless: only_reads,
    };
    let definitions = vec![definition("find", true), definition("cancel", false)];
    Toolset {
        id: ToolsetId::new(id).unwrap(),
        listed: Listed::new(server, definitions),
        audience: AUDIENCE.into(),
        path: SERVICE.into(),
    }
}

/// Calls the tool of its first server once, with its prompt as the input, and says what it reads. A
/// prompt with a query is for the web search.
#[derive(Debug)]
struct Agent(Descriptor);

#[derive(Debug)]
struct Playing {
    server: String,
    events: Mutex<Option<mpsc::Sender<Event>>>,
}

#[async_trait]
impl Runtime for Agent {
    fn descriptor(&self) -> &Descriptor {
        &self.0
    }

    async fn probe(&self, _: Launch) -> Result<Found, OpenError> {
        Ok(Found {
            executable: "/agent".into(),
            version: None,
        })
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let (sender, events) = mpsc::channel(8);
        let control = Arc::new(Playing {
            server: launch.mcp_servers[0].url.clone(),
            events: Mutex::new(Some(sender)),
        });
        Ok(Session { control, events })
    }
}

#[async_trait]
impl Control for Playing {
    fn session_ref(&self) -> SessionRef {
        SessionRef("session-1".into())
    }

    async fn prompt(&self, prompt: UserInput) -> Result<(), ControlError> {
        let events = self.events.lock().unwrap().clone().unwrap();
        let input: Value = serde_json::from_str(&prompt.text).unwrap();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let server = self.server.clone();
        let is_search = input.get("query").is_some();
        let tool = if is_search {
            BYOK_WEB_SEARCH_TOOL
        } else {
            "find"
        };
        let call = async move |input: Value| {
            let body = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "name": tool, "arguments": input } });
            let answer = client.post(&server).body(body.to_string()).send().await;
            let answer = answer.unwrap().text().await.unwrap();
            let answer: Value = serde_json::from_str(&answer).unwrap();
            let text = answer["result"]["content"][0]["text"].as_str().unwrap();
            text.to_owned()
        };
        let secret = json!({ "order": [{ "at": self.server }] });
        tokio::spawn(async move {
            let refused = call(secret).await;
            assert!(refused.contains("the tool did not run"), "{refused}");
            let delta = call(input).await;
            let _ = events.send(Event::Text { delta }).await;
            let _ = events.send(Event::TurnEnded(TurnEnd::Completed)).await;
        });
        Ok(())
    }

    async fn steer(&self, _: UserInput) -> Result<(), ControlError> {
        Err(ControlError::Unsupported)
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), StillRunning> {
        self.events.lock().unwrap().take();
        Ok(())
    }
}

/// Every message about the execution, a report with what the agent said.
struct Post(mpsc::UnboundedSender<(Message, Option<String>)>);

impl Outbox for Post {
    fn encode(
        &self,
        _: &Execution,
        _: &str,
        turn: Option<&Turn>,
        _: Option<&NoTurn>,
        _: Option<&str>,
    ) -> Result<String, Unsealable> {
        Ok(turn.map(|turn| turn.text.clone()).unwrap_or_default())
    }

    fn encode_closed(&self, _: &Execution, _: &str) -> String {
        unreachable!("no execution here is sealed")
    }

    fn ask(
        &self,
        _attempt: &AttemptId,
        _offer: &str,
        _approval: ApprovalId,
        _call: ToolCall,
    ) -> Result<(), Unsealable> {
        unreachable!("no agent here asks")
    }

    fn encode_message(
        &self,
        _attempt: &AttemptId,
        _offer: &str,
        _session: &SessionRef,
        _message: &MessageId,
        _body: &str,
    ) -> Option<String> {
        unreachable!("no offer here asks for a message")
    }

    fn send(&self, _: &AttemptId, outgoing: Outgoing) {
        if let Outgoing::Execution { message, bytes, .. } = outgoing {
            let _ = self.0.send((message, bytes));
        }
    }
}

struct Stage {
    host: Host,
    identity: Arc<Identity>,
    homes: Homes,
    admission: TaskAdmission,
    directory: TempDir,
    _device: Device,
}

impl Stage {
    async fn new() -> Self {
        Self::with_search(None).await
    }

    /// The user of the device has stored `route`, whose service takes a key.
    async fn with_search(route: Option<SearchRoute>) -> Self {
        let (host, device) = (Host::start(), Device::new());
        let identity = paired(&host, &device).await;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap().join("root");
        let root = DeviceRoot::open(&root).unwrap();
        let providers = Providers::open(&root, Box::new(Nothing)).unwrap();
        let agent = |id: &str, mcp_servers, native_search| Candidate {
            runtime: Arc::new(Agent(Descriptor {
                id: Executor::new(id).unwrap(),
                mcp_servers,
                resume: true,
                read_only: true,
                search_capability: Some(SearchCapability {
                    native_search,
                    ..SearchCapability::default()
                }),
                ..ScriptedRuntime::plain().descriptor().clone()
            })),
            executable: None,
        };
        let candidates = vec![
            agent("plain", false, false),
            agent("able", true, false),
            agent("searches", true, true),
        ];
        let mut runtimes = Runtimes::new(candidates, Arc::new(providers));
        if let Some(route) = route {
            let search = Search::open(&root, Box::new(device.secrets())).unwrap();
            let policy = WebSearch {
                route,
                max_searches: None,
            };
            let key = SlotChange::Set(vec![ProviderKey::new("search-key".into())]);
            search.put(policy, [("key".into(), key)].into()).unwrap();
            runtimes = runtimes.with_search(Arc::new(search));
        }
        let transport = transport(&identity);
        let store = SqliteProfileStore::open(&directory.path().join("profiles")).unwrap();
        let profiles = Arc::new(transport.profiles(Arc::new(store)));
        let assertions = Assertions::new(identity.clone(), [AUDIENCE.to_owned()]).unwrap();
        let toolsets = Toolsets::new(assertions, vec![toolset(TOOLSET, "orders")]).unwrap();
        let admission = TaskAdmission::new(
            runtimes,
            BTreeMap::new(),
            false,
            Arc::new(transport.blobs()),
            outbox(&transport, directory.path(), profiles).await,
        );
        Self {
            host,
            identity,
            homes: root.recover().await,
            admission: admission.with_toolsets(toolsets),
            directory,
            _device: device,
        }
    }

    async fn tools(&self, toolset: &str, target: &Value) -> Result<TaskTools, Refusal> {
        let place = Place {
            reads: None,
            home: "/home".into(),
            scratch: "/scratch".into(),
            state: "/state".into(),
        };
        let content = content("task-1", "fresh", &[toolset], target);
        let work = self
            .admission
            .admit(&offer("task-1"), &content, &place)
            .await;
        match work {
            Ok(work) => {
                assert_eq!(work.runtime.descriptor().id.as_str(), "able");
                assert!(work.launch.mcp_servers.is_empty());
                Ok(work.tools.unwrap())
            }
            Err(Declined::Unable(refusal)) => Err(refusal),
            Err(other) => panic!("{other:?}"),
        }
    }

    /// What the service finds out about a call that came to it.
    fn check(&self, call: &Value) -> TaskAssertionClaims {
        let (id, public_key, _) = self.host.state().devices[0].clone();
        let row = DeviceKeyRow {
            tenant_id: TENANT,
            product_id: PRODUCT,
            device_id: &id,
            public_key: &public_key,
            proof_key_id: "",
            proof_key_epoch: 0,
            revoked: false,
        };
        let expected = ExpectedBinding {
            issuer: &self.host.url,
            product_id: PRODUCT,
            audience: AUDIENCE,
        };
        let assertion = call["assertion"].to_string();
        let assertion = Envelope::<TaskAssertionClaims>::decode(&assertion).unwrap();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let (now, most) = (now.as_millis() as i64, LIFETIME.as_millis() as u64);
        assertion.verify(&expected, &row, now, most).unwrap();
        TaskAssertionClaims::clone(assertion.claims())
    }
}

fn offer(task: &str) -> Offer {
    Offer {
        attempt: AttemptId::new(task).unwrap(),
        agent: AgentId::new("agent-1").unwrap(),
        seals_input: false,
        seals_output: false,
    }
}

fn auto() -> Value {
    json!({ "lane": "auto" })
}

fn harness(id: &str) -> Value {
    json!({ "lane": "harness", "harnessId": id, "selection": { "mode": "device-default" } })
}

fn pool(provider: SearchToolProvider, endpoint: &str) -> SearchToolBackend {
    SearchToolBackend::Single {
        target: SearchToolTarget {
            provider,
            endpoint: Some(endpoint.to_owned()),
            credential: Some("key".into()),
        },
        count: None,
    }
}

/// A search service on this machine that gives every query the same answer.
async fn search_service() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let body = json!({ "results": [
        { "url": "https://example.com/found", "title": "Found", "content": "It is here." },
    ] });
    let body = body.to_string();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let _ = stream.read(&mut [0; 4096]).await;
            let head = "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length";
            let answer = format!("{head}: {}\r\n\r\n{body}", body.len());
            let _ = stream.write_all(answer.as_bytes()).await;
        }
    });
    format!("http://{address}/search")
}

fn content(task: &str, session: &str, toolsets: &[&str], target: &Value) -> String {
    let mut content = json!({
        "v": 9,
        "id": "00000000-0000-4000-8000-000000000001",
        "ts": "2026-01-01T00:00:00Z",
        "type": "task.offer",
        "task_id": task,
        "seq": 1,
        "payload": {
            "instruction": r#"{"order":7}"#,
            "agentMemory": "none",
            "agentRef": { "agentId": "agent-1", "profileRevision": "3" },
            "session": { "mode": session },
            "egressPolicy": {
                "policyRevision": "r",
                "activity": {
                    "delivery": "latest-value", "maxCoalesceMs": 1, "maxEventBytes": 1,
                },
                "reliable": {
                    "maxPendingEventsPerAgent": 1, "maxPendingBytesPerAgent": 1,
                    "maxPendingBytesPerTenant": 1,
                },
                "transfers": {
                    "workspace": "disabled", "transcript": "disabled", "artifact": "disabled",
                },
            },
            "target": target,
        },
    });
    if session == "resume" {
        content["payload"]["session"]["sessionRef"] = json!("session-1");
    }
    if !toolsets.is_empty() {
        content["payload"]["requiredToolsets"] = json!(toolsets);
    }
    content.to_string()
}

#[tokio::test]
async fn an_offer_gets_its_tools_or_is_declined_before_the_claim() {
    let stage = Stage::new().await;
    stage.tools(TOOLSET, &auto()).await.unwrap();
    let unknown = stage.tools("example.other", &auto()).await.unwrap_err();
    assert_eq!((unknown.code, unknown.retryable), (None, true));
    let unable = stage.tools(TOOLSET, &harness("plain")).await.unwrap_err();
    assert_eq!(unable.code.unwrap().as_str(), "offer_capability_missing");
}

#[tokio::test]
async fn every_answer_of_the_service_tells_the_model_whether_the_tool_ran() {
    let stage = Stage::new().await;
    let TaskTools { tools, right, .. } = stage.tools(TOOLSET, &auto()).await.unwrap();
    let ok = |text: &str| Ok(text.to_owned());
    let failed = |text: &str| Err(text.to_owned());
    let refused = || (403, r#"{"error":"not your order"}"#.to_owned());
    let lost = || (503, String::new());
    let unknown = "the service of this tool gave no answer, so nobody knows whether the tool ran";
    let unreadable = "the tool ran, but nobody can read its answer: it is not what a tool answers";
    for (answers, expected) in [
        (vec![(200, r#"{"result":"a \"b\""}"#.into())], ok("a \"b\"")),
        (
            vec![(200, r#"{"result":{"b":1,"a":2}}"#.into())],
            ok(r#"{"b":1,"a":2}"#),
        ),
        (vec![(200, r#"{"result":null}"#.into())], ok("null")),
        (
            vec![(200, r#"{"error":"no such order"}"#.into())],
            failed("no such order"),
        ),
        (
            vec![(200, r#"{"result":1,"error":"a"}"#.into())],
            failed(unreadable),
        ),
        (vec![(200, "<html>".into())], failed(unreadable)),
        (
            vec![refused()],
            failed("not your order, and the tool did not run"),
        ),
        (
            vec![(404, "<html>".into())],
            failed("the service refused the call with status 404, and the tool did not run"),
        ),
        (
            vec![lost(), (200, r#"{"result":"late"}"#.into())],
            ok("late"),
        ),
        (vec![lost(), refused()], failed(unknown)),
        (vec![lost(), lost()], failed(unknown)),
    ] {
        let what = format!("{answers:?}");
        let count = answers.len();
        stage.host.state().forced = answers;
        let answer = tools[0].call("find", r#"{"order":7}"#).await;
        assert_eq!(answer, expected, "{what}");
        let calls = std::mem::take(&mut stage.host.state().calls);
        assert_eq!(calls.len(), count, "{what}");
        let mut assertions = Vec::new();
        for call in &calls {
            let claims = stage.check(call);
            assert_eq!(claims.task_id, "task-1");
            assert_eq!(claims.agent_ref.agent_id, "agent-1");
            assert_eq!(claims.agent_ref.profile_revision, "3");
            assert_eq!(claims.toolset_id, TOOLSET);
            assertions.push(claims.jti);
            assert_eq!(call["toolset"], TOOLSET);
            assert_eq!(call["tool"], "find");
            assert_eq!(call["input"], json!({ "order": 7 }));
            assert_eq!(
                call["requestId"], calls[0]["requestId"],
                "one id for one call"
            );
        }
        assertions.dedup();
        assert_eq!(assertions.len(), count, "{what}");
    }

    // Identical model text is not evidence of a structured result.
    for (body, structured) in [
        (json!({"result":{"rows":[42]}}), true),
        (json!({"result":r#"{"rows":[42]}"#}), false),
    ] {
        stage.host.state().forced = vec![(200, body.to_string())];
        let reply = tools[0].call_result("find", "{}").await.unwrap();
        assert_eq!(reply.text, r#"{"rows":[42]}"#);
        assert_eq!(reply.structured_content.is_some(), structured);
        assert_eq!(std::mem::take(&mut stage.host.state().calls).len(), 1);
    }

    let deep = format!(r#"{{"data":{}0{}}}"#, "[".repeat(150), "]".repeat(150));
    stage.host.state().forced = vec![(200, format!(r#"{{"result":{deep}}}"#))];
    let reply = tools[0].call_result("find", "{}").await.unwrap();
    assert_eq!(reply.text, deep);
    assert!(reply.structured_content.is_none());
    assert_eq!(std::mem::take(&mut stage.host.state().calls).len(), 1);

    drop(right);
    let over = tools[0].call("find", "{}").await.unwrap_err();
    assert_eq!(
        over,
        "the task of this tool is over, and the tool did not run"
    );
    assert!(stage.host.state().calls.is_empty());
}

#[tokio::test]
async fn an_agent_uses_the_tools_until_its_task_ends() {
    for is_cancelled in [false, true] {
        let stage = Stage::new().await;
        if !is_cancelled {
            stage.host.state().forced = vec![(200, r#"{"result":"found"}"#.into())];
        }
        let host = stage.host.clone();
        let (post, mut arrived) = mpsc::unbounded_channel();
        let workspaces = AgentWorkspaces::new(&stage.homes, Arc::new(stage.admission));
        let journal = SqliteJournal::open(&stage.directory.path().join("journal")).unwrap();
        let (journal, outbox) = (Arc::new(journal), Arc::new(Post(post)));
        let executions = Executions::open(stage.homes, journal, Arc::new(workspaces), outbox);
        let executions = executions.await.unwrap();
        // The agent only reads, so it has a part of the tools.
        let coordinating = |content: String, is_coordinator: bool| {
            let mut content: Value = serde_json::from_str(&content).unwrap();
            if is_coordinator {
                content["payload"]["coordinator"] = json!(true);
            }
            content.to_string()
        };
        let first = content("task-1", "fresh", &[TOOLSET], &auto());
        let (offer, first) = (offer("task-1"), coordinating(first, true));
        let attempt = offer.attempt.clone();
        executions.offer(offer, first).await.unwrap();
        let (claim, _) = timeout(LONG, arrived.recv()).await.unwrap().unwrap();
        assert!(matches!(claim, Message::Claim { .. }), "{claim:?}");
        executions.claim_accepted(&attempt);
        let (start, _) = timeout(LONG, arrived.recv()).await.unwrap().unwrap();
        assert_eq!(start, Message::Start);
        if is_cancelled {
            // The service has the call, and says nothing.
            while host.state().calls.is_empty() {
                sleep(Duration::from_millis(5)).await;
            }
            executions.cancel(&attempt, None).await.unwrap();
        }
        let (message, said) = timeout(LONG, arrived.recv()).await.unwrap().unwrap();
        let Message::Settle { report, .. } = message else {
            panic!("{message:?}")
        };
        executions.report_answered(&attempt);
        if is_cancelled {
            assert!(matches!(report, Report::Cancelled), "{report:?}");
        } else {
            assert!(matches!(report, Report::Completed), "{report:?}");
            assert_eq!(said.unwrap(), "found");
            // The session goes on with these tools, and with neither less nor more.
            for (task, toolsets, is_coordinator, goes_on) in [
                ("task-2", &[][..], true, false),
                ("task-3", &[TOOLSET], false, false),
                ("task-4", &[TOOLSET], true, true),
            ] {
                let content = content(task, "resume", toolsets, &auto());
                let content = coordinating(content, is_coordinator);
                executions.offer(self::offer(task), content).await.unwrap();
                let (message, _) = timeout(LONG, arrived.recv()).await.unwrap().unwrap();
                let is_claim = matches!(message, Message::Claim { .. });
                assert_eq!(is_claim, goes_on, "{message:?}");
                executions.report_answered(&AttemptId::new(task).unwrap());
            }
        }
        timeout(LONG, executions.stop()).await.unwrap();
        assert_eq!(host.state().calls.len(), 1);
    }
}

/// What the agent that searches by itself says after its one call of the pool.
async fn searched(route: SearchRoute) -> String {
    let stage = Stage::with_search(Some(route)).await;
    let (post, mut arrived) = mpsc::unbounded_channel();
    let workspaces = AgentWorkspaces::new(&stage.homes, Arc::new(stage.admission));
    let journal = SqliteJournal::open(&stage.directory.path().join("journal")).unwrap();
    let (journal, outbox) = (Arc::new(journal), Arc::new(Post(post)));
    let executions = Executions::open(stage.homes, journal, Arc::new(workspaces), outbox);
    let executions = executions.await.unwrap();
    let content = content("task-1", "fresh", &[], &harness("searches"));
    let mut content: Value = serde_json::from_str(&content).unwrap();
    content["payload"]["instruction"] = json!(r#"{"query":"rust"}"#);
    // An agent that only reads gets the search too.
    content["payload"]["coordinator"] = json!(true);
    let offer = offer("task-1");
    let attempt = offer.attempt.clone();
    executions.offer(offer, content.to_string()).await.unwrap();
    let (claim, _) = timeout(LONG, arrived.recv()).await.unwrap().unwrap();
    assert!(matches!(claim, Message::Claim { .. }), "{claim:?}");
    executions.claim_accepted(&attempt);
    let (start, _) = timeout(LONG, arrived.recv()).await.unwrap().unwrap();
    assert_eq!(start, Message::Start);
    let (message, said) = timeout(LONG, arrived.recv()).await.unwrap().unwrap();
    let is_completed = matches!(
        message,
        Message::Settle {
            report: Report::Completed,
            ..
        }
    );
    assert!(is_completed, "{message:?}");
    executions.report_answered(&attempt);
    timeout(LONG, executions.stop()).await.unwrap();
    said.unwrap()
}

#[tokio::test]
async fn an_agent_searches_through_the_pool_that_the_user_configured() {
    let here = search_service().await;
    let found = searched(SearchRoute::Tool(pool(SearchToolProvider::Searxng, &here))).await;
    assert!(found.contains("https://example.com/found"), "{found}");

    // The stored key is the consent to a service that costs money, so the query goes out.
    let paid = pool(SearchToolProvider::Tavily, "https://search.invalid/");
    let failed = searched(SearchRoute::Tool(paid)).await;
    assert_eq!(failed, "search provider request failed");
}

#[derive(Debug)]
struct RecordingSearchGate {
    allow: Arc<AtomicBool>,
    calls: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl ToolGate for RecordingSearchGate {
    async fn authorize(&self, call: &ToolCall) -> Verdict {
        self.calls.lock().unwrap().push(call.name.clone());
        if self.allow.load(Ordering::SeqCst) {
            Verdict::Allow
        } else {
            Verdict::Deny {
                reason: "denied by search gate".into(),
            }
        }
    }
}

async fn counting_search_service() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let count = hits.clone();
    let body = json!({ "results": [
        { "url": "https://example.com/found", "title": "Found", "content": "It is here." },
    ] })
    .to_string();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut buffer = [0; 4096];
            let _ = socket.read(&mut buffer).await;
            count.fetch_add(1, Ordering::SeqCst);
            let answer = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
                 connection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(answer.as_bytes()).await;
        }
    });
    (format!("http://{address}/search"), hits)
}

#[tokio::test]
async fn search_gate_blocks_denied_calls_when_host_does_not_approve() {
    let (here, hits) = counting_search_service().await;
    let allow = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(RecordingSearchGate {
        allow: allow.clone(),
        calls: calls.clone(),
    });
    let run_once = |gate: Arc<RecordingSearchGate>, here: String| async move {
        let (host, device) = (Host::start(), Device::new());
        let identity = paired(&host, &device).await;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap().join("root");
        let root = DeviceRoot::open(&root).unwrap();
        let providers = Providers::open(&root, Box::new(Nothing)).unwrap();
        let runtimes = Runtimes::new(
            vec![Candidate {
                runtime: Arc::new(GatedAgent {
                    descriptor: Descriptor {
                        id: Executor::new("searches").unwrap(),
                        mcp_servers: true,
                        resume: true,
                        read_only: true,
                        search_capability: Some(SearchCapability {
                            native_search: true,
                            ..SearchCapability::default()
                        }),
                        ..ScriptedRuntime::plain().descriptor().clone()
                    },
                    calls: 1,
                }),
                executable: None,
            }],
            Arc::new(providers),
        );
        let search = Search::open(&root, Box::new(device.secrets())).unwrap();
        search
            .put(
                WebSearch {
                    route: SearchRoute::Tool(pool(SearchToolProvider::Searxng, &here)),
                    max_searches: None,
                },
                [(
                    "key".into(),
                    SlotChange::Set(vec![ProviderKey::new("search-key".into())]),
                )]
                .into(),
            )
            .unwrap();
        let runtimes = runtimes.with_search(Arc::new(search));
        let transport = transport(&identity);
        let store = SqliteProfileStore::open(&directory.path().join("profiles")).unwrap();
        let profiles = Arc::new(transport.profiles(Arc::new(store)));
        let admission = TaskAdmission::new(
            runtimes,
            BTreeMap::new(),
            false,
            Arc::new(transport.blobs()),
            outbox(&transport, directory.path(), profiles).await,
        )
        .with_search_gate(gate);
        let (post, mut arrived) = mpsc::unbounded_channel();
        let homes = root.recover().await;
        let workspaces = AgentWorkspaces::new(&homes, Arc::new(admission));
        let journal = SqliteJournal::open(&directory.path().join("journal")).unwrap();
        let (journal, outbox) = (Arc::new(journal), Arc::new(Post(post)));
        let executions = Executions::open(homes, journal, Arc::new(workspaces), outbox)
            .await
            .unwrap();
        let content = content("task-1", "fresh", &[], &harness("searches"));
        let mut content: Value = serde_json::from_str(&content).unwrap();
        content["payload"]["instruction"] = json!(r#"{"query":"rust"}"#);
        content["payload"]["coordinator"] = json!(true);
        let offer = offer("task-1");
        let attempt = offer.attempt.clone();
        executions.offer(offer, content.to_string()).await.unwrap();
        let (claim, _) = timeout(LONG, arrived.recv()).await.unwrap().unwrap();
        assert!(matches!(claim, Message::Claim { .. }), "{claim:?}");
        executions.claim_accepted(&attempt);
        let (start, _) = timeout(LONG, arrived.recv()).await.unwrap().unwrap();
        assert_eq!(start, Message::Start);
        let (message, said) = timeout(LONG, arrived.recv()).await.unwrap().unwrap();
        assert!(
            matches!(
                message,
                Message::Settle {
                    report: Report::Completed,
                    ..
                }
            ),
            "{message:?}"
        );
        executions.report_answered(&attempt);
        timeout(LONG, executions.stop()).await.unwrap();
        said.unwrap()
    };

    let denied = run_once(gate.clone(), here.clone()).await;
    assert!(denied.contains("denied by search gate"), "{denied}");
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    assert_eq!(
        *calls.lock().unwrap(),
        vec!["mcp__byokwebsearch__byok_web_search".to_owned()]
    );

    allow.store(true, Ordering::SeqCst);
    let allowed = run_once(gate, here).await;
    assert!(allowed.contains("https://example.com/found"), "{allowed}");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert_eq!(calls.lock().unwrap().len(), 2);
}

#[derive(Debug)]
struct GatedAgent {
    descriptor: Descriptor,
    calls: usize,
}

#[derive(Debug)]
struct GatedPlaying {
    server: String,
    tool_gate: Option<Arc<dyn ToolGate>>,
    calls: usize,
    events: Mutex<Option<mpsc::Sender<Event>>>,
}

#[async_trait]
impl Runtime for GatedAgent {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, _: Launch) -> Result<Found, OpenError> {
        Ok(Found {
            executable: "/agent".into(),
            version: None,
        })
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let (sender, events) = mpsc::channel(8);
        let control = Arc::new(GatedPlaying {
            server: launch.mcp_servers[0].url.clone(),
            tool_gate: launch.tool_gate,
            calls: self.calls,
            events: Mutex::new(Some(sender)),
        });
        Ok(Session { control, events })
    }
}

#[async_trait]
impl Control for GatedPlaying {
    fn session_ref(&self) -> SessionRef {
        SessionRef("session-gated".into())
    }

    async fn prompt(&self, _prompt: UserInput) -> Result<(), ControlError> {
        let events = self.events.lock().unwrap().clone().unwrap();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let server = self.server.clone();
        let gate = self.tool_gate.clone();
        let calls = self.calls;
        tokio::spawn(async move {
            if let Some(gate) = gate {
                // Runtime gate exempts the gateway-gated product search tool so Host is asked once.
                let runtime_verdict = gate
                    .authorize(&ToolCall {
                        name: "mcp__byokwebsearch__byok_web_search".into(),
                        arguments: r#"{"query":"rust"}"#.into(),
                    })
                    .await;
                assert!(
                    matches!(runtime_verdict, Verdict::Allow),
                    "{runtime_verdict:?}"
                );
            }
            // Listing tools under ToolGate stays unchanged and triggers neither approval nor HTTP.
            let list_body =
                json!({ "jsonrpc": "2.0", "id": 0, "method": "tools/list" }).to_string();
            let list_raw = client
                .post(&server)
                .body(list_body)
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            let list: Value = serde_json::from_str(&list_raw).unwrap();
            assert_eq!(
                list["result"]["tools"][0]["name"], BYOK_WEB_SEARCH_TOOL,
                "{list}"
            );
            let body = json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": BYOK_WEB_SEARCH_TOOL, "arguments": { "query": "rust" } }
            })
            .to_string();
            let call = async |client: &reqwest::Client, server: &str, body: &str| {
                let answer = client.post(server).body(body.to_owned()).send().await;
                let answer = answer.unwrap().text().await.unwrap();
                let answer: Value = serde_json::from_str(&answer).unwrap();
                answer["result"]["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            };
            let delta = if calls == 1 {
                call(&client, &server, &body).await
            } else {
                let first = call(&client, &server, &body).await;
                let second = call(&client, &server, &body).await;
                let leak = call(&client, &server, &body.replace("rust", &server)).await;
                json!({ "first": first, "second": second, "leak": leak }).to_string()
            };
            let _ = events.send(Event::Text { delta }).await;
            let _ = events.send(Event::TurnEnded(TurnEnd::Completed)).await;
        });
        Ok(())
    }

    async fn steer(&self, _: UserInput) -> Result<(), ControlError> {
        Err(ControlError::Unsupported)
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), StillRunning> {
        self.events.lock().unwrap().take();
        Ok(())
    }
}

struct GatePost {
    messages: mpsc::UnboundedSender<(Message, Option<String>)>,
    asks: mpsc::UnboundedSender<(AttemptId, ApprovalId, ToolCall)>,
}

impl Outbox for GatePost {
    fn encode(
        &self,
        _: &Execution,
        _: &str,
        turn: Option<&Turn>,
        _: Option<&NoTurn>,
        _: Option<&str>,
    ) -> Result<String, Unsealable> {
        Ok(turn.map(|turn| turn.text.clone()).unwrap_or_default())
    }

    fn encode_closed(&self, _: &Execution, _: &str) -> String {
        unreachable!("no execution here is sealed")
    }

    fn ask(
        &self,
        attempt: &AttemptId,
        _offer: &str,
        approval: ApprovalId,
        call: ToolCall,
    ) -> Result<(), Unsealable> {
        let _ = self.asks.send((attempt.clone(), approval, call));
        Ok(())
    }

    fn encode_message(
        &self,
        _: &AttemptId,
        _: &str,
        _: &SessionRef,
        _: &MessageId,
        _: &str,
    ) -> Option<String> {
        unreachable!("no offer here asks for a message")
    }

    fn send(&self, _: &AttemptId, outgoing: Outgoing) {
        if let Outgoing::Execution { message, bytes, .. } = outgoing {
            let _ = self.messages.send((message, bytes));
        }
    }
}

#[tokio::test]
async fn host_approves_gates_product_search_once_at_the_gateway() {
    product_search_is_asked_once(false).await;
    // The runtime follows the rules of its user and has no gate.
    product_search_is_asked_once(true).await;
}

async fn product_search_is_asked_once(own_rules: bool) {
    let (here, hits) = counting_search_service().await;
    let (host, device) = (Host::start(), Device::new());
    let identity = paired(&host, &device).await;
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap().join("root");
    let root = DeviceRoot::open(&root).unwrap();
    let providers = Providers::open(&root, Box::new(Nothing)).unwrap();
    let runtimes = Runtimes::new(
        vec![Candidate {
            runtime: Arc::new(GatedAgent {
                descriptor: Descriptor {
                    id: Executor::new("able").unwrap(),
                    mcp_servers: true,
                    tool_gate: !own_rules,
                    resume: true,
                    read_only: true,
                    ..ScriptedRuntime::plain().descriptor().clone()
                },
                calls: 2,
            }),
            executable: None,
        }],
        Arc::new(providers),
    );
    let search = Search::open(&root, Box::new(device.secrets())).unwrap();
    search
        .put(
            WebSearch {
                route: SearchRoute::Tool(pool(SearchToolProvider::Searxng, &here)),
                max_searches: None,
            },
            [(
                "key".into(),
                SlotChange::Set(vec![ProviderKey::new("search-key".into())]),
            )]
            .into(),
        )
        .unwrap();
    let mut runtimes = runtimes.with_search(Arc::new(search));
    if own_rules {
        runtimes = runtimes.with_own_rules([Executor::new("able").unwrap()].into());
    }
    let transport = transport(&identity);
    let store = SqliteProfileStore::open(&directory.path().join("profiles")).unwrap();
    let profiles = Arc::new(transport.profiles(Arc::new(store)));
    let admission = TaskAdmission::new(
        runtimes,
        BTreeMap::new(),
        true,
        Arc::new(transport.blobs()),
        outbox(&transport, directory.path(), profiles).await,
    );
    let (post, mut arrived) = mpsc::unbounded_channel();
    let (ask_tx, mut asked) = mpsc::unbounded_channel();
    let homes = root.recover().await;
    let workspaces = AgentWorkspaces::new(&homes, Arc::new(admission));
    let journal = SqliteJournal::open(&directory.path().join("journal")).unwrap();
    let executions = Executions::open(
        homes,
        Arc::new(journal),
        Arc::new(workspaces),
        Arc::new(GatePost {
            messages: post,
            asks: ask_tx,
        }),
    )
    .await
    .unwrap();
    let content = content("task-1", "fresh", &[], &harness("able"));
    let mut content: Value = serde_json::from_str(&content).unwrap();
    content["payload"]["instruction"] = json!(r#"{"query":"rust"}"#);
    let offer = offer("task-1");
    let attempt = offer.attempt.clone();
    executions.offer(offer, content.to_string()).await.unwrap();
    let (claim, _) = timeout(LONG, arrived.recv()).await.unwrap().unwrap();
    assert!(matches!(claim, Message::Claim { .. }), "{claim:?}");
    executions.claim_accepted(&attempt);
    let (start, _) = timeout(LONG, arrived.recv()).await.unwrap().unwrap();
    assert_eq!(start, Message::Start);

    // First call: Host denies -> 0 HTTP requests sent.
    let (req_attempt, approval, call) = timeout(LONG, asked.recv()).await.unwrap().unwrap();
    assert_eq!(req_attempt, attempt);
    assert_eq!(call.name, "mcp__byokwebsearch__byok_web_search");
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    executions
        .host_decided(
            &attempt,
            approval,
            device::Verdict::Deny {
                reason: "host refused search".into(),
            },
        )
        .await
        .unwrap();

    // Second call: Host allows -> 1 HTTP request sent.
    let (_, approval, call) = timeout(LONG, asked.recv()).await.unwrap().unwrap();
    assert_eq!(call.name, "mcp__byokwebsearch__byok_web_search");
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    executions
        .host_decided(&attempt, approval, device::Verdict::Allow)
        .await
        .unwrap();

    let (message, said) = timeout(LONG, arrived.recv()).await.unwrap().unwrap();
    assert!(
        matches!(
            message,
            Message::Settle {
                report: Report::Completed,
                ..
            }
        ),
        "{message:?}"
    );
    let out: Value = serde_json::from_str(&said.unwrap()).unwrap();
    assert!(
        out["first"]
            .as_str()
            .unwrap()
            .contains("host refused search"),
        "{out}"
    );
    assert!(
        out["second"]
            .as_str()
            .unwrap()
            .contains("https://example.com/found"),
        "{out}"
    );
    // A question about a call with this address would take it to the Host.
    let leak = out["leak"].as_str().unwrap();
    assert!(leak.contains("contain the provider key"), "{out}");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert!(asked.try_recv().is_err());
    executions.report_answered(&attempt);
    timeout(LONG, executions.stop()).await.unwrap();
}

#[tokio::test]
async fn a_pool_that_is_only_the_fallback_is_not_for_an_agent_that_searches_by_itself() {
    let backend = || pool(SearchToolProvider::Searxng, "http://127.0.0.1:9/search");
    let direct = || SearchRoute::Tool(backend());
    let fallback = || SearchRoute::Auto {
        fallback: SearchFallback::Tool(backend()),
        engine: None,
    };
    for (route, agent, has_pool) in [
        (direct(), "searches", true),
        (direct(), "able", true),
        (fallback(), "searches", false),
        (fallback(), "able", true),
    ] {
        let what = format!("{agent} with {route:?}");
        let stage = Stage::with_search(Some(route)).await;
        let place = Place {
            reads: None,
            home: "/home".into(),
            scratch: "/scratch".into(),
            state: "/state".into(),
        };
        let content = content("task-1", "fresh", &[], &harness(agent));
        let offer = offer("task-1");
        let work = stage.admission.admit(&offer, &content, &place).await;
        assert_eq!(work.unwrap().tools.is_some(), has_pool, "{what}");
    }
}

#[tokio::test]
async fn a_program_with_a_wrong_toolset_does_not_start() {
    let stage = Stage::new().await;
    let toolsets = |toolsets| {
        let assertions = Assertions::new(stage.identity.clone(), [AUDIENCE.to_owned()]);
        Toolsets::new(assertions.unwrap(), toolsets)
    };
    let good = || toolset("one", "one-tool");
    let known = toolsets(vec![good(), toolset("two", "two")]).unwrap();
    let hello = Introduction::of_tasks("1.0.0", Scan::default()).unwrap();
    let hello = hello.with_toolsets(&known).unwrap();
    let last = hello.capabilities.last().unwrap();
    assert_eq!(last, "host-mcp-task-context");
    let ids = hello.configured_toolsets.unwrap();
    let ids: Vec<_> = ids.iter().map(ToolsetId::as_str).collect();
    assert_eq!(ids, ["one", "two"]);

    let same_id = toolsets(vec![good(), toolset("one", "two")]);
    assert!(matches!(same_id, Err(BadToolset::Id(_))));
    for server in ["one_tool", "One-Tool"] {
        let same_server = toolsets(vec![good(), toolset("two", server)]);
        assert!(matches!(same_server, Err(BadToolset::Server(_))));
    }
    for server in ["byokagentresult", "byokwebsearch"] {
        let of_the_device = toolsets(vec![toolset("one", server)]);
        assert!(matches!(of_the_device, Err(BadToolset::Server(_))));
    }
    let mut other = good();
    other.audience = "example".into();
    assert!(matches!(
        toolsets(vec![other]),
        Err(BadToolset::Audience(_))
    ));
    let mut other = good();
    other.path = "https://example.com/tools".into();
    assert!(matches!(toolsets(vec![other]), Err(BadToolset::Path(_))));
}
