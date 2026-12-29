//! Exercise both surfaces through the real loopback Gateway, remote permission chain and Discreet.
//! A separate Serving acts as a synthetic, side-effect-free upstream.

use super::{Discreet, Gated, Secrets};
use crate::gateway::{
    ApprovalDecision, Definition, Gateway, Grant, GrantHolder, Index, Limits, Listed,
    McpObservations, Permission, RemoteApprover, RemoteAuth, RemoteMcpStore, RemoteSecretChange,
    RemoteSpec, RemoteToolRequest, Serving, ToolAnswer, Tools,
};
use crate::home::DeviceRoot;
use crate::memory::{term_counts, tokenize_query};
use crate::toolsets::{RemoteToolset, TaskTools, Toolsets};
use async_trait::async_trait;
use byok_kernel::AttemptId;
use byok_platform::key_store::KeyStoreError;
use byok_runtime::{ToolCall, ToolGate, Verdict};
use byok_wire::v9::common::{AgentId, AgentProfileRevision, AgentRef, ToolsetId};
use reqwest::Client;
use serde_json::{Value, json};
use std::cmp::Reverse;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

const SECRET: &str = "fixture-private";

struct NoKeys;

impl crate::identity::Secrets for NoKeys {
    fn read(&self, _: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        unreachable!()
    }
    fn write(&self, _: &str, _: &[u8]) -> Result<(), KeyStoreError> {
        unreachable!()
    }
    fn delete(&self, _: &str) -> Result<(), KeyStoreError> {
        unreachable!()
    }
}

#[derive(Default, Debug)]
struct Checks {
    gated: Mutex<Vec<ToolCall>>,
    prompted: Mutex<Vec<RemoteToolRequest>>,
    executed: Mutex<Vec<String>>,
}

#[async_trait]
impl ToolGate for Checks {
    async fn authorize(&self, call: &ToolCall) -> Verdict {
        self.gated.lock().unwrap().push(call.clone());
        if call.name.ends_with("__cancel_order") {
            Verdict::Deny {
                reason: "gate".into(),
            }
        } else {
            Verdict::Allow
        }
    }
}

#[async_trait]
impl RemoteApprover for Checks {
    async fn decide(&self, request: &RemoteToolRequest) -> ApprovalDecision {
        self.prompted.lock().unwrap().push(request.clone());
        if request.tool == "place_order" {
            ApprovalDecision::Deny("approver".into())
        } else {
            ApprovalDecision::AllowOnce
        }
    }
}

struct Upstream {
    listed: Listed,
    grant: Grant,
    checks: Arc<Checks>,
}

#[async_trait]
impl Permission for Upstream {
    async fn ask(&self, _: &ToolCall) -> Result<Grant, String> {
        Ok(self.grant.clone())
    }
}

#[async_trait]
impl Tools for Upstream {
    fn listed(&self) -> Listed {
        self.listed.clone()
    }

    async fn call(&self, tool: &str, _: &str) -> Result<String, String> {
        self.checks.executed.lock().unwrap().push(tool.to_owned());
        Ok(tool.to_owned())
    }

    async fn call_result(&self, tool: &str, arguments: &str) -> Result<ToolAnswer, String> {
        Ok(ToolAnswer {
            text: self.call(tool, arguments).await?,
            structured_content: Some(serde_json::from_str(arguments).unwrap()),
        })
    }
}

fn catalog(server: &str, size: usize) -> Listed {
    let examples = [
        ("read_quote", "Read latest stock price 查询最新股价"),
        ("quote_history", "Read historical stock prices 查询历史股价"),
        ("lookup_invoice", "Find customer invoice 查询客户发票"),
        ("issue_invoice", "Create customer invoice 开具客户发票"),
        ("place_order", "Submit order 提交订单"),
        ("cancel_order", "Cancel order 撤销订单"),
        ("list_accounts", "List client accounts 列出客户账户"),
        ("find_reports", "Find annual reports 查找年度报告"),
    ];
    let definitions = (0..size)
        .map(|i| {
            let (name, description) = match examples.get(i) {
                Some(&(name, description)) => (name.to_owned(), description.to_owned()),
                None => (
                    format!("read_stock_series_{i}"),
                    format!("Read monthly stock price series {i} 查询月度股价序列 {i}"),
                ),
            };
            Definition {
                name,
                description,
                input_schema: serde_json::from_str(
                    r#"{"type":"object","properties":{"id":{"type":"string"}},"required":["id"]}"#,
                )
                .unwrap(),
                only_reads: true,
                is_harmless: false,
            }
        })
        .collect();
    Listed::new(server, definitions)
}

struct Rig {
    gateway: Gateway,
    tasks: TaskTools,
    checks: Arc<Checks>,
    client: Client,
    _upstreams: Vec<Serving>,
    _holder: GrantHolder,
    _dir: tempfile::TempDir,
}

impl Rig {
    async fn new(sizes: &[usize]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("device");
        let root = DeviceRoot::open(&path).unwrap();
        let store = RemoteMcpStore::open(&root, Box::new(NoKeys)).unwrap();
        let gateway = Gateway::open(Limits::default()).await.unwrap();
        let checks = Arc::new(Checks::default());
        let (holder, grant) = Grant::new();
        let mut upstreams = Vec::new();
        let mut sets = Vec::new();
        let mut ids = Vec::new();
        for (i, &size) in sizes.iter().enumerate() {
            let name = format!("market{i}");
            let tools = Arc::new(Upstream {
                listed: catalog(&name, size),
                grant: grant.clone(),
                checks: checks.clone(),
            });
            let serving = gateway.serve(tools.clone(), tools, false).unwrap();
            let id = ToolsetId::new(name.clone()).unwrap();
            store
                .put_server(
                    id.as_str(),
                    RemoteSpec {
                        name,
                        url: serving.address().url.clone(),
                        auth: RemoteAuth::None,
                        headers: Default::default(),
                    },
                    RemoteSecretChange::Keep,
                )
                .unwrap();
            sets.push(RemoteToolset {
                id: id.clone(),
                gate: Some(checks.clone()),
                approver: Some(checks.clone()),
            });
            ids.push(id);
            upstreams.push(serving);
        }
        let agent = AgentRef {
            agent_id: AgentId::new("agent").unwrap(),
            profile_revision: AgentProfileRevision::new("1").unwrap(),
        };
        let tasks = Toolsets::remote(store, sets)
            .unwrap()
            .of_task(&ids, &AttemptId::new("attempt").unwrap(), &agent, &path)
            .await
            .unwrap();
        Self {
            gateway,
            tasks,
            checks,
            client: Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            _upstreams: upstreams,
            _holder: holder,
            _dir: dir,
        }
    }

    fn serve(&self, server: usize, read_only: bool, fold: bool, index: &Index) -> Serving {
        let remote = self.tasks.remote[server].clone();
        let tools = Discreet {
            tools: remote.clone(),
            secrets: Arc::new(Secrets(vec![Zeroizing::new(SECRET.to_owned())].into())),
        };
        self.gateway
            .serve_tracked(
                Arc::new(tools),
                remote.clone(),
                read_only,
                Some(index.bind(remote.id.clone())),
                fold,
            )
            .unwrap()
    }

    async fn post(&self, serving: &Serving, method: &str, params: &str) -> String {
        let request =
            format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":{params}}}"#);
        self.client
            .post(&serving.address().url)
            .body(request)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap()
    }

    async fn call(&self, serving: &Serving, name: &str, arguments: &str) -> Value {
        let params = format!(r#"{{"name":"{name}","arguments":{arguments}}}"#);
        serde_json::from_str(&self.post(serving, "tools/call", &params).await).unwrap()
    }

    async fn search(&self, serving: &Serving, query: &str) -> Vec<Value> {
        let args = json!({"query":query}).to_string();
        let response = self.call(serving, "tool_search", &args).await;
        assert_eq!(response["result"]["isError"], false, "{response}");
        serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
    }
}

#[tokio::test]
async fn folded_search_stays_local_stable_and_scoped_to_admission() {
    let rig = Rig::new(&[8]).await;
    let index = Index::default();
    let full = rig.serve(0, false, true, &index);
    let read = rig.serve(0, true, true, &index);
    let digest = full.digest().clone();
    let before = rig.post(&full, "tools/list", "{}").await;
    let list: Value = serde_json::from_str(&before).unwrap();
    let tools = list["result"]["tools"].as_array().unwrap();
    assert_eq!(
        tools.iter().map(|t| &t["name"]).collect::<Vec<_>>(),
        ["tool_call", "tool_search"]
    );
    let projected = Listed::from_mcp_tools("market0", tools.clone()).unwrap();
    assert_eq!(projected.digest, digest);
    for (query, first) in [
        ("STOCK price", "read_quote"),
        ("历史股价", "quote_history"),
        ("票", "issue_invoice"),
    ] {
        let hits = rig.search(&full, query).await;
        assert_eq!(hits[0]["name"], first);
        assert!(hits[0]["inputSchema"].is_object());
        assert_eq!(hits, rig.search(&full, query).await);
        assert!(rig.search(&read, query).await.is_empty());
    }
    let inner = r#"{"name":"read_quote","arguments":{}}"#;
    for (session, name, args) in [
        (&read, "tool_call", inner),
        (&full, "read_quote", "{}"),
        (&full, "tool_call", r#"["read_quote",{}]"#),
        (&full, "tool_call", r#"{"name":"missing","arguments":{}}"#),
        (
            &full,
            "tool_call",
            r#"{"name":"read_quote","arguments":[]}"#,
        ),
    ] {
        assert_eq!(rig.call(session, name, args).await["error"]["code"], -32602);
    }
    assert_eq!(before, rig.post(&full, "tools/list", "{}").await);
    assert_eq!(&digest, full.digest());
    assert!(rig.checks.gated.lock().unwrap().is_empty());
    assert!(rig.checks.executed.lock().unwrap().is_empty());
    assert!(matches!(index.snapshot(), McpObservations::Active(calls) if calls.is_empty()));
    rig.tasks.close().await;
}

#[tokio::test]
async fn folded_calls_check_and_observe_only_the_inner_tool() {
    let rig = Rig::new(&[8]).await;
    let index = Index::default();
    let serving = rig.serve(0, false, true, &index);
    let call = |name: &str, args: &str| format!(r#"{{"name":"{name}","arguments":{args}}}"#);
    let hidden = r#"{"id":"fixture-private","id":"ok"}"#;
    for (name, args) in [
        ("cancel_order", "{}"),
        ("place_order", "{}"),
        ("read_quote", hidden),
    ] {
        let reply = rig.call(&serving, "tool_call", &call(name, args)).await;
        assert_eq!(reply["result"]["isError"], true, "{reply}");
    }
    assert!(rig.checks.executed.lock().unwrap().is_empty());
    let args = r#"{ "id": "ok" }"#;
    let reply = rig
        .call(&serving, "tool_call", &call("read_quote", args))
        .await;
    assert_eq!(reply["result"]["structuredContent"], json!({"id":"ok"}));
    let checks = &rig.checks;
    let gated = checks.gated.lock().unwrap().clone();
    assert_eq!(
        gated.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        [
            "mcp__market0__cancel_order",
            "mcp__market0__place_order",
            "mcp__market0__read_quote",
            "mcp__market0__read_quote"
        ]
    );
    let prompted = checks.prompted.lock().unwrap().clone();
    assert_eq!(prompted.len(), 3);
    for (request, gate) in prompted.iter().zip(&gated[1..]) {
        assert_eq!(request.full_name, gate.name);
        assert_eq!(request.arguments, gate.arguments);
    }
    assert_eq!(prompted[1].arguments, hidden);
    assert_eq!(prompted[2].arguments, args);
    assert_eq!(*checks.executed.lock().unwrap(), ["read_quote"]);
    let McpObservations::Active(calls) = index.snapshot() else {
        panic!()
    };
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].tool, "read_quote");
    assert_eq!(calls[0].arguments, args);
    assert_eq!(
        calls[0].answer.structured_content.as_ref().unwrap()["id"],
        "ok"
    );
    rig.tasks.close().await;
}

// The target is a fixture label, not a model prediction. Some requests deliberately
// omit a discriminator (for example, which invoice action or which stock price).
const QUERIES: [(&str, &str); 9] = [
    ("latest stock price", "read_quote"),
    ("历史股价", "quote_history"),
    ("customer invoice", "lookup_invoice"),
    ("开具发票", "issue_invoice"),
    ("client accounts", "list_accounts"),
    ("年度报告", "find_reports"),
    ("股价", "read_quote"),
    ("historical prices", "quote_history"),
    ("read historical stock", "quote_history"),
];

// Client-side proxy independent of the Gateway ranker. Prefer the description covering
// the most distinct query terms, breaking ties by tool name, on either visible set.
fn select<'a>(tools: &'a [Value], query: &str) -> &'a str {
    let tokens = tokenize_query(query);
    tools
        .iter()
        .map(|tool| {
            let name = tool["name"].as_str().unwrap();
            let (terms, _) = term_counts("", tool["description"].as_str().unwrap());
            let covered = tokens.iter().filter(|t| terms.contains_key(*t)).count();
            (Reverse(covered), name)
        })
        .min()
        .unwrap()
        .1
}

#[tokio::test]
async fn a_secret_never_reaches_the_host_that_is_asked_about_a_served_tool() {
    let checks = Arc::new(Checks::default());
    let (_holder, grant) = Grant::new();
    let secrets = Arc::new(Secrets::default());
    let _ = secrets.0.set(vec![Zeroizing::new(SECRET.to_owned())]);
    let gated = Gated {
        gate: checks.clone(),
        then: Arc::new(Upstream {
            listed: catalog("orders", 1),
            grant,
            checks: checks.clone(),
        }),
        secrets,
    };
    let call = |arguments: &str| ToolCall {
        name: "mcp__orders__read_quote".into(),
        arguments: arguments.into(),
    };
    assert!(
        gated
            .ask(&call(r#"{"id":"fixture-private"}"#))
            .await
            .is_err()
    );
    assert!(checks.gated.lock().unwrap().is_empty());
    assert!(gated.ask(&call(r#"{"id":"ok"}"#)).await.is_ok());
    assert_eq!(checks.gated.lock().unwrap().len(), 1);
}

#[tokio::test]
#[ignore = "offline discovery measurement; run with --ignored --nocapture"]
async fn measure_gateway_discovery() {
    for sizes in [&[8][..], &[64], &[96, 96]] {
        let rig = Rig::new(sizes).await;
        let total: usize = sizes.iter().sum();
        for fold in [false, true] {
            let index = Index::default();
            let mut bytes = 0;
            let mut wrong = 0;
            let mut trials = 0;
            let mut extra_turns = 0;
            let mut search_time = Duration::ZERO;
            let mut search_bytes = 0;
            let servings: Vec<_> = (0..sizes.len())
                .map(|i| rig.serve(i, false, fold, &index))
                .collect();
            for (serving, &size) in servings.iter().zip(sizes) {
                let digest = serving.digest().clone();
                let list = rig.post(serving, "tools/list", "{}").await;
                let reply: Value = serde_json::from_str(&list).unwrap();
                let visible = &reply["result"]["tools"];
                assert_eq!(
                    visible.as_array().unwrap().len(),
                    if fold { 2 } else { size }
                );
                bytes += visible.to_string().len();
                let mut queries = QUERIES.to_vec();
                let tail = format!("monthly series {}", size - 1);
                let last = format!("read_stock_series_{}", size - 1);
                if size > 8 {
                    queries.push((&tail, &last));
                }
                for (query, expected) in queries {
                    let hits;
                    let candidates = if fold {
                        let started = Instant::now();
                        hits = rig.search(serving, query).await;
                        search_time += started.elapsed();
                        search_bytes += serde_json::to_vec(&hits).unwrap().len();
                        extra_turns += 1;
                        &hits
                    } else {
                        visible.as_array().unwrap()
                    };
                    let selected = select(candidates, query);
                    let input = json!({"id": "sample"});
                    let (name, args) = if fold {
                        ("tool_call", json!({"name":selected, "arguments":input}))
                    } else {
                        (selected, input)
                    };
                    let result = rig.call(serving, name, &args.to_string()).await;
                    assert_eq!(result["result"]["isError"], false, "{result}");
                    let executed = &result["result"]["content"][0]["text"];
                    assert_eq!(executed, selected);
                    wrong += usize::from(executed != expected);
                    trials += 1;
                }
                assert_eq!(rig.post(serving, "tools/list", "{}").await, list);
                assert_eq!(serving.digest(), &digest);
            }
            assert!(
                matches!(index.snapshot(), McpObservations::Active(calls) if calls.len() == trials)
            );
            let mean_us = search_time.as_micros() / trials as u128;
            let tokens = bytes.div_ceil(4);
            let rate = wrong as f64 * 100.0 / trials as f64;
            println!(
                "tools={total} folded={fold} schema_bytes={bytes} approx_tokens={tokens} list_stable=true digest_stable=true wrong={wrong}/{trials} ({rate:.1}%) extra_turns={extra_turns}/{trials} mean_search_us={mean_us} mean_hit_bytes={}",
                search_bytes / trials
            );
        }
        rig.tasks.close().await;
    }
}
