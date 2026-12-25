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

async fn mock_provider(body: String) -> (String, Arc<AtomicUsize>) {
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
            let body = body.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                    let hits = hits.clone();
                    let body = body.clone();
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        let _ = req.into_body().collect().await;
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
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
    (format!("http://{addr}/search"), hits)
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
