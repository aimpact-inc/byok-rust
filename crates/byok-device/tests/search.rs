//! Integration tests for Channel 3 HTTP Search API pool gateway mounting (`ADR-0024`).

#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_device::gateway::{Gateway, Grant, GrantHolder, Limits, Permission, Tools};
use byok_device::home::DeviceRoot;
use byok_device::identity::Secrets;
use byok_device::providers::Providers;
use byok_device::runtimes::{Candidate, Runtimes};
use byok_device::search::{
    BYOK_WEB_SEARCH_SERVER, BYOK_WEB_SEARCH_TOOL, ProviderKey, Search, SearchChannelKind,
    SearchRoute, SearchToolBackend, SearchToolProvider, SearchToolTarget, SlotChange, ToolCall,
    WebSearch,
};
use byok_kernel::Executor;
use byok_platform::key_store::KeyStoreError;
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{Descriptor, Found, Launch, OpenError, Runtime, Session};
use byok_wire::v9::Checked;
use byok_wire::v9::common::HarnessId;
use byok_wire::v9::offer::{ExecutionTarget, HarnessSelection, HarnessTarget};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

const SEARCH_KEY_MARKER: &str = "tvly-secret-marker-channel3";

#[derive(Clone, Default)]
struct MemorySecrets(Arc<Mutex<BTreeMap<String, Vec<u8>>>>);

impl Secrets for MemorySecrets {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(self.0.lock().unwrap().get(name).cloned())
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        self.0
            .lock()
            .unwrap()
            .insert(name.to_owned(), secret.to_vec());
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        self.0.lock().unwrap().remove(name);
        Ok(())
    }
}

struct StubRuntime {
    descriptor: Descriptor,
}

#[async_trait]
impl Runtime for StubRuntime {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, _launch: Launch) -> Result<Found, OpenError> {
        Ok(Found {
            executable: PathBuf::from("/stub"),
            version: None,
        })
    }

    async fn start(&self, _launch: Launch) -> Result<Session, OpenError> {
        unreachable!()
    }
}

struct TogglePermission {
    allow: Arc<AtomicBool>,
    grant: (GrantHolder, Grant),
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl Permission for TogglePermission {
    async fn ask(&self, _call: &ToolCall) -> Result<Grant, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.allow.load(Ordering::SeqCst) {
            Ok(self.grant.1.clone())
        } else {
            Err("denied by tool gate".into())
        }
    }
}

/// What a provider was sent: the pairs of its query, or its JSON body, and the headers.
type Sent = Arc<Mutex<Vec<(Value, hyper::HeaderMap)>>>;

async fn mock_provider(body: String) -> (String, Arc<AtomicUsize>) {
    let (endpoint, hits, _) = recording_provider(body).await;
    (endpoint, hits)
}

async fn recording_provider(body: String) -> (String, Arc<AtomicUsize>, Sent) {
    provider_response(StatusCode::OK, body).await
}

async fn provider_response(status: StatusCode, body: String) -> (String, Arc<AtomicUsize>, Sent) {
    reply_sequence(status, status, body).await
}

async fn reply_sequence(
    first: StatusCode,
    later: StatusCode,
    body: String,
) -> (String, Arc<AtomicUsize>, Sent) {
    let sent = Sent::default();
    let sent_task = sent.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_task = hits.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let hits = hits_task.clone();
            let sent = sent_task.clone();
            let body = body.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                    let hits = hits.clone();
                    let sent = sent.clone();
                    let body = body.clone();
                    async move {
                        let status = if hits.fetch_add(1, Ordering::SeqCst) == 0 {
                            first
                        } else {
                            later
                        };
                        let headers = req.headers().clone();
                        let address = format!("http://mock{}", req.uri());
                        let pairs: BTreeMap<String, String> = url::Url::parse(&address)
                            .unwrap()
                            .query_pairs()
                            .into_owned()
                            .collect();
                        let bytes = req.into_body().collect().await.unwrap().to_bytes();
                        let asked = serde_json::from_slice(&bytes).unwrap_or(json!(pairs));
                        sent.lock().unwrap().push((asked, headers));
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(status)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(body)))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    (format!("http://{addr}/search"), hits, sent)
}

fn plain_launch() -> Launch {
    Launch {
        cwd: PathBuf::from("/tmp"),
        scratch: PathBuf::from("/tmp"),
        state: PathBuf::from("/tmp"),
        env: BTreeMap::new(),
        executable: None,
        model: None,
        effort: None,
        instructions: None,
        provider: None,
        subscription: false,
        resume: None,
        provider_key: None,
        mcp_servers: Vec::new(),
        tool_gate: None,
        file_scope: None,
        read_only: false,
        without_asking: false,
        images: false,
        skills: Vec::new(),
        search: None,
        search_keys: byok_runtime::SearchKeys::default(),
        prepared: None,
    }
}

#[tokio::test]
async fn channel3_mounts_read_only_pool_tool_enforces_gate_budget_and_redacts_keys() {
    let body = json!({
        "answer": format!("result leaking {SEARCH_KEY_MARKER}"),
        "results": [
            {
                "url": "https://doc.rust-lang.org/book/",
                "title": "The Rust Book",
                "content": format!("snippet {SEARCH_KEY_MARKER}")
            }
        ]
    })
    .to_string();
    let (endpoint, hits) = mock_provider(body).await;

    let dir = tempfile::tempdir().unwrap();
    let root_path = dir.path().canonicalize().unwrap().join("root");
    let root = DeviceRoot::open(&root_path).unwrap();
    let secrets = MemorySecrets::default();
    let providers = Arc::new(Providers::open(&root, Box::new(secrets.clone())).unwrap());
    let search = Arc::new(Search::open(&root, Box::new(secrets)).unwrap());
    let policy = WebSearch {
        route: SearchRoute::Tool(SearchToolBackend::Single {
            target: SearchToolTarget {
                provider: SearchToolProvider::Searxng,
                endpoint: Some(endpoint),
                credential: Some("searx".into()),
            },
            count: Some(3),
        }),
        max_searches: Some(1),
    };
    let mut changes = BTreeMap::new();
    changes.insert(
        "searx".into(),
        SlotChange::Set(vec![ProviderKey::new(SEARCH_KEY_MARKER.into())]),
    );
    search.put(policy, changes).unwrap();

    let mcp_desc = Descriptor {
        id: Executor::new("mcp-only").unwrap(),
        mcp_servers: true,
        tool_gate: true,
        search: false,
        ..ScriptedRuntime::plain().descriptor().clone()
    };
    let bare_desc = Descriptor {
        id: Executor::new("bare").unwrap(),
        mcp_servers: false,
        search: false,
        ..ScriptedRuntime::plain().descriptor().clone()
    };
    let runtimes = Runtimes::new(
        vec![
            Candidate {
                runtime: Arc::new(StubRuntime {
                    descriptor: mcp_desc.clone(),
                }),
                executable: None,
            },
            Candidate {
                runtime: Arc::new(StubRuntime {
                    descriptor: bare_desc,
                }),
                executable: None,
            },
        ],
        providers,
    )
    .with_search(search.clone());

    // Bare runtime without native search or MCP fails closed on SearchRoute::Tool (I11).
    let bare_target = ExecutionTarget::Harness(
        Checked::new(HarnessTarget {
            harness_id: HarnessId::new("bare").unwrap(),
            selection: HarnessSelection::DeviceDefault {},
            effort: None,
            service_tier: None,
            service_tier_fallback: None,
            account: None,
        })
        .unwrap(),
    );
    let refused = runtimes.choose(&bare_target, plain_launch(), false).await;
    assert_eq!(
        refused.unwrap_err().code.map(|c| c.as_str().to_owned()),
        Some("offer_capability_missing".into())
    );

    // Non-pi MCP runtime gets the Channel 3 tool even when `host_approves == true`, without
    // receiving any search API keys in `launch.search_keys`.
    let mcp_target = ExecutionTarget::Harness(
        Checked::new(HarnessTarget {
            harness_id: HarnessId::new("mcp-only").unwrap(),
            selection: HarnessSelection::DeviceDefault {},
            effort: None,
            service_tier: None,
            service_tier_fallback: None,
            account: None,
        })
        .unwrap(),
    );
    let chosen = runtimes
        .choose(&mcp_target, plain_launch(), true)
        .await
        .unwrap();
    assert!(chosen.launch.search.is_none());
    assert!(chosen.launch.search_keys.is_empty());

    let allow = Arc::new(AtomicBool::new(false));
    let gate_calls = Arc::new(AtomicUsize::new(0));
    let perm = Arc::new(TogglePermission {
        allow: allow.clone(),
        grant: Grant::new(),
        calls: gate_calls.clone(),
    });
    let tools = runtimes
        .search_tool(&mcp_desc, false, Some(perm.clone()))
        .await
        .unwrap()
        .unwrap();

    // Tool name avoids pi-runtime's reserved `web_read` / `web_search` names and is read-only.
    let listed = tools.listed();
    assert_eq!(listed.server, BYOK_WEB_SEARCH_SERVER);
    assert!(listed.tools.contains(BYOK_WEB_SEARCH_TOOL));
    assert!(!listed.tools.contains("\"web_search\""));
    assert!(!listed.tools.contains("\"web_read\""));
    assert!(tools.is_for_read_only(BYOK_WEB_SEARCH_TOOL));

    let gateway = Gateway::open(Limits::default()).await.unwrap();
    let serving = gateway.serve(tools.clone(), perm, true).unwrap();
    assert!(serving.address().url.starts_with("http://127.0.0.1:"));

    // ToolGate denial blocks the search before HTTP.
    let denied = tools
        .ask(&ToolCall {
            name: BYOK_WEB_SEARCH_TOOL.into(),
            arguments: r#"{"query":"rust"}"#.into(),
        })
        .await;
    assert!(denied.is_err());
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    // Invalid query arguments rejected before HTTP.
    assert!(
        tools
            .call(BYOK_WEB_SEARCH_TOOL, r#"{"query":"rust","count":99}"#)
            .await
            .is_err()
    );
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    // Allowed call executes against loopback self-hosted endpoint, redacts key, and records provenance.
    allow.store(true, Ordering::SeqCst);
    assert!(
        tools
            .ask(&ToolCall {
                name: BYOK_WEB_SEARCH_TOOL.into(),
                arguments: r#"{"query":"rust"}"#.into(),
            })
            .await
            .is_ok()
    );
    let raw_output = tools
        .call(BYOK_WEB_SEARCH_TOOL, r#"{"query":"rust","count":2}"#)
        .await
        .unwrap();
    assert!(!raw_output.contains(SEARCH_KEY_MARKER));
    let output: Value = serde_json::from_str(&raw_output).unwrap();
    assert_eq!(output["provenance"]["channel"], "http_pool");
    assert_eq!(output["provenance"]["extraFeePossible"], false);
    assert_eq!(
        output["provenance"]["citations"][0]["url"],
        "https://doc.rust-lang.org/book/"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    // `max_searches: Some(1)` stops a second call before hitting the provider.
    assert!(
        tools
            .call(BYOK_WEB_SEARCH_TOOL, r#"{"query":"again"}"#)
            .await
            .is_err()
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert_eq!(gate_calls.load(Ordering::SeqCst), 2);
    let _ = SearchChannelKind::HttpPool;
    serving.close().await;
}

#[tokio::test]
async fn an_agent_finds_the_pool_and_a_denied_call_sends_nothing() {
    let provider = SearchToolProvider::Searxng;
    let answer = answer_of(provider, "https://example.com/").to_string();
    let (endpoint, hits) = mock_provider(answer).await;
    let dir = tempfile::tempdir().unwrap();
    let root = DeviceRoot::open(&dir.path().canonicalize().unwrap().join("root")).unwrap();
    let search = Search::open(&root, Box::new(MemorySecrets::default())).unwrap();
    let policy = WebSearch {
        route: SearchRoute::Tool(SearchToolBackend::Single {
            target: target_at(provider, endpoint),
            count: None,
        }),
        max_searches: None,
    };
    let key = SlotChange::Set(vec![ProviderKey::new(SEARCH_KEY_MARKER.into())]);
    search
        .put(policy, BTreeMap::from([("slot".into(), key)]))
        .unwrap();
    let allow = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(TogglePermission {
        allow: allow.clone(),
        grant: Grant::new(),
        calls: Arc::default(),
    });
    let tools = search.tool_server(true, Some(gate)).unwrap().unwrap();
    let gateway = Gateway::open(Limits::default()).await.unwrap();
    // As the device serves it to a session: the tools are their own permission.
    let serving = gateway.serve(tools.clone(), tools, true).unwrap();

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let ask = async |method: &str, params: Value| {
        let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
        let request = client.post(&serving.address().url).body(body.to_string());
        request.send().await.unwrap().text().await.unwrap()
    };
    let call = json!({ "name": BYOK_WEB_SEARCH_TOOL, "arguments": { "query": "rust" } });
    let listed = ask("tools/list", json!({})).await;
    let tools: Value = serde_json::from_str(&listed).unwrap();
    assert_eq!(tools["result"]["tools"][0]["name"], BYOK_WEB_SEARCH_TOOL);

    let denied = ask("tools/call", call.clone()).await;
    assert!(denied.contains("denied by tool gate"), "{denied}");
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    allow.store(true, Ordering::SeqCst);
    let found = ask("tools/call", call).await;
    assert!(found.contains("https://example.com/"), "{found}");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert_eq!(ask("tools/list", json!({})).await, listed);
    serving.close().await;
}

#[tokio::test]
async fn channel3_blocks_metered_provider_when_extra_fee_disallowed() {
    let dir = tempfile::tempdir().unwrap();
    let root_path = dir.path().canonicalize().unwrap().join("root");
    let root = DeviceRoot::open(&root_path).unwrap();
    let secrets = MemorySecrets::default();
    let search = Search::open(&root, Box::new(secrets)).unwrap();
    let policy = WebSearch {
        route: SearchRoute::Tool(SearchToolBackend::Single {
            target: SearchToolTarget {
                provider: SearchToolProvider::Tavily,
                endpoint: Some("https://api.tavily.com/search".into()),
                credential: None,
            },
            count: Some(3),
        }),
        max_searches: None,
    };
    let mut changes = BTreeMap::new();
    changes.insert(
        "tavily".into(),
        SlotChange::Set(vec![ProviderKey::new(SEARCH_KEY_MARKER.into())]),
    );
    search.put(policy, changes).unwrap();

    let tools = search.tool_server(false, None).unwrap().unwrap();
    let err = tools
        .call(BYOK_WEB_SEARCH_TOOL, r#"{"query":"metered check"}"#)
        .await
        .unwrap_err();
    assert!(err.contains("extra fee"));
    assert!(!err.contains(SEARCH_KEY_MARKER));
}

const PROVIDERS: [SearchToolProvider; 8] = [
    SearchToolProvider::Tavily,
    SearchToolProvider::Exa,
    SearchToolProvider::Firecrawl,
    SearchToolProvider::Parallel,
    SearchToolProvider::Perplexity,
    SearchToolProvider::Tinyfish,
    SearchToolProvider::Brave,
    SearchToolProvider::Searxng,
];

/// An answer in the shape that the documentation of the provider gives.
fn answer_of(provider: SearchToolProvider, url: &str) -> Value {
    let item = |snippet: &str, date: &str, text: Value| json!({ "url": url, "title": "T", snippet: text, date: "2026-12-01" });
    let text = json!("text");
    match provider {
        SearchToolProvider::Tavily => {
            json!({ "results": [item("content", "published_date", text)] })
        }
        SearchToolProvider::Exa => {
            json!({ "results": [item("highlights", "publishedDate", json!(["text"]))] })
        }
        SearchToolProvider::Firecrawl => {
            json!({ "success": true, "data": { "web": [item("description", "date", text)] } })
        }
        SearchToolProvider::Parallel => {
            json!({ "results": [item("excerpts", "publish_date", json!(["text"]))] })
        }
        SearchToolProvider::Perplexity | SearchToolProvider::Tinyfish => {
            json!({ "results": [item("snippet", "date", text)] })
        }
        SearchToolProvider::Brave => {
            json!({ "web": { "results": [item("description", "page_age", text)] } })
        }
        SearchToolProvider::Searxng => {
            json!({ "results": [item("content", "publishedDate", text)] })
        }
    }
}

fn target_at(provider: SearchToolProvider, endpoint: String) -> SearchToolTarget {
    SearchToolTarget {
        provider,
        endpoint: Some(endpoint),
        credential: Some("slot".into()),
    }
}

async fn ask(providers: Vec<SearchToolTarget>, arguments: Value) -> Result<Value, String> {
    ask_with_keys(providers, arguments, &[SEARCH_KEY_MARKER]).await
}

async fn ask_with_keys(
    providers: Vec<SearchToolTarget>,
    arguments: Value,
    keys: &[&str],
) -> Result<Value, String> {
    let dir = tempfile::tempdir().unwrap();
    let root = DeviceRoot::open(&dir.path().canonicalize().unwrap().join("root")).unwrap();
    let search = Search::open(&root, Box::new(MemorySecrets::default())).unwrap();
    let policy = WebSearch {
        route: SearchRoute::Tool(SearchToolBackend::Pool {
            strategy: None,
            providers,
            count: Some(3),
        }),
        max_searches: None,
    };
    let key = SlotChange::Set(
        keys.iter()
            .map(|key| ProviderKey::new((*key).into()))
            .collect(),
    );
    search
        .put(policy, BTreeMap::from([("slot".into(), key)]))
        .unwrap();
    let tools = search.tool_server(true, None).unwrap().unwrap();
    let answer = tools
        .call(BYOK_WEB_SEARCH_TOOL, &arguments.to_string())
        .await?;
    Ok(serde_json::from_str(&answer).unwrap())
}

#[tokio::test]
async fn every_provider_is_asked_and_read_in_its_own_words() {
    for provider in PROVIDERS {
        let answer = answer_of(provider, "https://docs.example.com/a").to_string();
        let (endpoint, _, sent) = recording_provider(answer).await;
        let asked = json!({
            "query": "rust",
            "count": 2,
            "allowedDomains": ["example.com"],
            "blockedDomains": ["bad.example.com"],
            "recencyDays": 30,
        });
        let found = ask(vec![target_at(provider, endpoint)], asked)
            .await
            .unwrap();
        assert_eq!(
            found["results"],
            json!([{
                "url": "https://docs.example.com/a",
                "title": "T",
                "snippet": "text",
                "publishedAt": "2026-12-01",
            }]),
            "{provider:?}"
        );

        let (mut body, headers) = sent.lock().unwrap().pop().unwrap();
        // The dates depend on today. Only their form is checked.
        let mut date = |pointer: &str| {
            let value = body.pointer_mut(pointer).unwrap().take();
            let text = value.as_str().unwrap().to_owned();
            text.replace(|c: char| c.is_ascii_digit(), "9")
        };
        let (key, name, expected) = match provider {
            SearchToolProvider::Tavily => {
                assert_eq!(date("/start_date"), "9999-99-99");
                let body = json!({
                    "query": "rust", "max_results": 2, "include_published_date": true,
                    "include_domains": ["example.com"], "exclude_domains": ["bad.example.com"],
                    "start_date": null,
                });
                ("authorization", "Bearer ", body)
            }
            SearchToolProvider::Exa => {
                assert_eq!(date("/startPublishedDate"), "9999-99-99T99:99:99.999Z");
                let body = json!({
                    "query": "rust", "numResults": 2, "contents": { "highlights": true },
                    "includeDomains": ["example.com"], "excludeDomains": ["bad.example.com"],
                    "startPublishedDate": null,
                });
                ("authorization", "Bearer ", body)
            }
            SearchToolProvider::Firecrawl => {
                assert_eq!(date("/tbs"), "cdr:9,cd_min:99/99/9999,cd_max:99/99/9999");
                let body = json!({
                    "query": "rust", "limit": 2, "includeDomains": ["example.com"], "tbs": null,
                });
                ("authorization", "Bearer ", body)
            }
            SearchToolProvider::Parallel => {
                assert_eq!(
                    date("/advanced_settings/source_policy/after_date"),
                    "9999-99-99"
                );
                let body = json!({
                    "search_queries": ["rust"],
                    "advanced_settings": {
                        "max_results": 2,
                        "source_policy": { "include_domains": ["example.com"], "after_date": null },
                    },
                });
                ("x-api-key", "", body)
            }
            SearchToolProvider::Perplexity => {
                assert_eq!(date("/search_after_date_filter"), "99/99/9999");
                let body = json!({
                    "query": "rust", "max_results": 2, "search_domain_filter": ["example.com"],
                    "search_after_date_filter": null,
                });
                ("authorization", "Bearer ", body)
            }
            SearchToolProvider::Tinyfish => {
                assert_eq!(date("/after_date"), "9999-99-99");
                let body = json!({
                    "query": "rust", "include_domains": "example.com",
                    "exclude_domains": "bad.example.com", "after_date": null,
                });
                ("x-api-key", "", body)
            }
            SearchToolProvider::Brave => {
                assert_eq!(date("/freshness"), "9999-99-99to9999-99-99");
                let body = json!({
                    "q": "rust site:example.com -site:bad.example.com", "count": "2",
                    "freshness": null,
                });
                ("x-subscription-token", "", body)
            }
            SearchToolProvider::Searxng => {
                let body = json!({
                    "q": "rust site:example.com -site:bad.example.com", "format": "json",
                    "time_range": "month",
                });
                ("authorization", "Bearer ", body)
            }
        };
        assert_eq!(body, expected, "{provider:?}");
        assert_eq!(
            headers[key],
            format!("{name}{SEARCH_KEY_MARKER}"),
            "{provider:?}"
        );
    }
}

#[tokio::test]
async fn blocked_domains_reach_the_providers_that_take_one_list() {
    for (provider, pointer, expected) in [
        (
            SearchToolProvider::Firecrawl,
            "/excludeDomains",
            json!(["bad.com"]),
        ),
        (
            SearchToolProvider::Parallel,
            "/advanced_settings/source_policy/exclude_domains",
            json!(["bad.com"]),
        ),
        (
            SearchToolProvider::Perplexity,
            "/search_domain_filter",
            json!(["-bad.com"]),
        ),
    ] {
        let answer = answer_of(provider, "https://example.com/").to_string();
        let (endpoint, _, sent) = recording_provider(answer).await;
        let asked = json!({ "query": "rust", "blockedDomains": ["bad.com"] });
        ask(vec![target_at(provider, endpoint)], asked)
            .await
            .unwrap();
        let (body, _) = sent.lock().unwrap().pop().unwrap();
        assert_eq!(body.pointer(pointer), Some(&expected), "{provider:?}");
    }
}

async fn dropping_provider() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let count = hits.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            count.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });
    (format!("http://{address}/search"), hits)
}

#[tokio::test]
async fn only_pre_send_filter_gaps_and_capacity_codes_advance_to_the_next_provider() {
    let good = SearchToolProvider::Exa;
    let asked = json!({ "query": "rust", "allowedDomains": ["example.com"] });
    for provider in PROVIDERS {
        let elsewhere = answer_of(provider, "https://notexample.com/").to_string();
        for body in [
            elsewhere,
            json!({ "results": {}, "data": [], "web": [] }).to_string(),
        ] {
            let (bad, hits) = mock_provider(body).await;
            let next = answer_of(good, "https://example.com/").to_string();
            let (next, next_hits) = mock_provider(next).await;
            let pool = vec![target_at(provider, bad), target_at(good, next)];
            let err = ask(pool, asked.clone()).await;
            assert!(err.is_err(), "{provider:?}: {err:?}");
            assert_eq!(hits.load(Ordering::SeqCst), 1, "{provider:?}");
            assert_eq!(next_hits.load(Ordering::SeqCst), 0, "{provider:?}");
        }
        for status in [
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
            StatusCode::BAD_REQUEST,
            StatusCode::UNPROCESSABLE_ENTITY,
            StatusCode::INTERNAL_SERVER_ERROR,
        ] {
            let (bad, hits, _) = provider_response(status, String::new()).await;
            let next = answer_of(good, "https://example.com/").to_string();
            let (next, next_hits) = mock_provider(next).await;
            let pool = vec![target_at(provider, bad), target_at(good, next)];
            let err = ask(pool, asked.clone()).await;
            assert!(err.is_err(), "{provider:?} {status}: {err:?}");
            assert_eq!(hits.load(Ordering::SeqCst), 1, "{provider:?} {status}");
            assert_eq!(next_hits.load(Ordering::SeqCst), 0, "{provider:?} {status}");
        }
        let (bad, hits) = dropping_provider().await;
        let next = answer_of(good, "https://example.com/").to_string();
        let (next, next_hits) = mock_provider(next).await;
        let pool = vec![target_at(provider, bad), target_at(good, next)];
        let err = ask(pool, asked.clone()).await;
        assert!(err.is_err(), "{provider:?} drop: {err:?}");
        assert!(hits.load(Ordering::SeqCst) >= 1, "{provider:?} drop");
        assert_eq!(next_hits.load(Ordering::SeqCst), 0, "{provider:?} drop");
    }

    let (searxng, searxng_hits) =
        mock_provider(answer_of(SearchToolProvider::Searxng, "https://example.com/").to_string())
            .await;
    let (exa, exa_hits) = mock_provider(answer_of(good, "https://example.com/").to_string()).await;
    let found = ask(
        vec![
            target_at(SearchToolProvider::Searxng, searxng),
            target_at(good, exa),
        ],
        json!({ "query": "rust", "recencyDays": 7 }),
    )
    .await
    .unwrap();
    assert_eq!(found["results"][0]["url"], "https://example.com/");
    assert_eq!(searxng_hits.load(Ordering::SeqCst), 0);
    assert_eq!(exa_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_provider_reporting_exhaustion_or_throttling_yields_to_the_next_configured_channel() {
    for status in [StatusCode::PAYMENT_REQUIRED, StatusCode::TOO_MANY_REQUESTS] {
        let (first, first_hits, _) = provider_response(status, String::new()).await;
        let next = SearchToolProvider::Exa;
        let (second, second_hits, requests) =
            recording_provider(answer_of(next, "https://example.com/").to_string()).await;
        let result = ask(
            vec![
                target_at(SearchToolProvider::Tavily, first),
                target_at(next, second),
            ],
            json!({"query":"rust","allowedDomains":["example.com"]}),
        )
        .await
        .unwrap();
        assert_eq!(result["results"][0]["url"], "https://example.com/");
        assert_eq!(first_hits.load(Ordering::SeqCst), 1);
        assert_eq!(second_hits.load(Ordering::SeqCst), 1);
        assert_eq!(
            requests.lock().unwrap()[0].0["includeDomains"],
            json!(["example.com"])
        );
    }
}

#[tokio::test]
async fn a_filter_that_a_provider_cannot_take_is_refused_before_a_request() {
    let provider = SearchToolProvider::Searxng;
    let answer = answer_of(provider, "https://example.com/").to_string();
    let (endpoint, hits) = mock_provider(answer).await;
    for asked in [
        json!({ "query": "rust", "recencyDays": 7 }),
        json!({ "query": "rust", "allowedDomains": ["a.com OR site:b.com"] }),
        json!({ "query": "rust", "blockedDomains": ["-a.com"] }),
    ] {
        let refused = ask(vec![target_at(provider, endpoint.clone())], asked).await;
        assert!(refused.is_err());
    }
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn only_an_explicit_capacity_rejection_advances_the_slot_key() {
    let provider = SearchToolProvider::Tavily;
    let second = "another-local-fixture";
    let mut body = answer_of(provider, "https://example.com/");
    body["answer"] = json!(format!("{SEARCH_KEY_MARKER} {second}"));
    for status in [
        StatusCode::PAYMENT_REQUIRED,
        StatusCode::TOO_MANY_REQUESTS,
        StatusCode::BAD_REQUEST,
    ] {
        let (endpoint, _, sent) = reply_sequence(status, StatusCode::OK, body.to_string()).await;
        let result = ask_with_keys(
            vec![target_at(provider, endpoint)],
            json!({"query":"rust","allowedDomains":["example.com"]}),
            &[SEARCH_KEY_MARKER, second],
        )
        .await;
        let requests = sent.lock().unwrap();
        if status == StatusCode::BAD_REQUEST {
            assert!(result.is_err());
            assert_eq!(requests.len(), 1);
            continue;
        }
        let found = result.unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].0, requests[1].0);
        assert_eq!(
            requests[0].1["authorization"],
            format!("Bearer {SEARCH_KEY_MARKER}")
        );
        assert_eq!(requests[1].1["authorization"], format!("Bearer {second}"));
        assert_eq!(found["results"][0]["url"], "https://example.com/");
        assert!(!found.to_string().contains(SEARCH_KEY_MARKER));
        assert!(!found.to_string().contains(second));
    }
}
