use byok_runtime::testing::{Prompts, ScriptedRuntime, check_runtime};
use byok_runtime::{
    Descriptor, FileRoot, Launch, McpServer, OpenError, Protocol, Provider, ProviderKey, Runtime,
    SearchFallback, SearchKeys, SearchRoute, SearchToolBackend, SearchToolProvider,
    SearchToolTarget, SessionRef, Skill, ToolCall, ToolGate, Verdict, WebSearch, open, probe,
};
use std::sync::Arc;

fn launch() -> Launch {
    Launch {
        cwd: "/workspace".into(),
        scratch: "/scratch".into(),
        state: "/state".into(),
        env: [("PATH".into(), "/usr/bin".into())].into(),
        executable: None,
        model: None,
        effort: None,
        temperature: None,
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
        search_keys: SearchKeys::default(),
        prepared: None,
    }
}

#[tokio::test]
async fn the_scripted_runtime_passes_the_checks_of_a_driver() {
    let prompts = Prompts {
        short: "hello",
        endless: "endless",
    };
    check_runtime(&ScriptedRuntime::plain(), launch(), prompts).await;
}

#[derive(Debug)]
struct DenyAll;

#[async_trait::async_trait]
impl ToolGate for DenyAll {
    async fn authorize(&self, _call: &ToolCall) -> Verdict {
        Verdict::Deny {
            reason: "test".into(),
        }
    }
}

#[tokio::test]
async fn an_option_that_the_runtime_would_ignore_is_refused() {
    let server = McpServer {
        name: "tools".into(),
        url: "http://127.0.0.1:1/secret-path".into(),
    };
    let mut search_keys = SearchKeys::default();
    search_keys.insert(
        "tavily".into(),
        vec![ProviderKey::new("tvly-secret".into())],
    );
    let cases: [(&str, Launch); 14] = [
        (
            "resume",
            Launch {
                resume: Some(SessionRef("s".into())),
                ..launch()
            },
        ),
        (
            "mcp_servers",
            Launch {
                mcp_servers: vec![server],
                ..launch()
            },
        ),
        (
            "tool_gate",
            Launch {
                tool_gate: Some(Arc::new(DenyAll)),
                ..launch()
            },
        ),
        (
            "provider_key",
            Launch {
                provider_key: Some(ProviderKey::new("sk-secret".into())),
                ..launch()
            },
        ),
        (
            "effort",
            Launch {
                effort: Some("high".into()),
                ..launch()
            },
        ),
        (
            "temperature",
            Launch {
                temperature: Some(0.0),
                ..launch()
            },
        ),
        (
            "instructions",
            Launch {
                instructions: Some("be brief".into()),
                ..launch()
            },
        ),
        ("file_scope", with_file_scope(None)),
        (
            "read_only",
            Launch {
                read_only: true,
                ..launch()
            },
        ),
        ("provider", with_provider(None)),
        (
            "subscription",
            Launch {
                subscription: true,
                ..launch()
            },
        ),
        (
            "images",
            Launch {
                images: true,
                ..launch()
            },
        ),
        (
            "skills",
            Launch {
                skills: vec![Skill {
                    id: "review".into(),
                    name: "Review".into(),
                    dir: "/scratch/skills/0-review".into(),
                }],
                ..launch()
            },
        ),
        (
            "search",
            Launch {
                search: Some(WebSearch {
                    route: SearchRoute::Auto {
                        fallback: SearchFallback::Tool(SearchToolBackend::Single {
                            target: SearchToolTarget {
                                provider: SearchToolProvider::Tavily,
                                endpoint: None,
                                credential: None,
                            },
                            count: None,
                        }),
                        engine: None,
                    },
                    max_searches: None,
                }),
                search_keys,
                ..launch()
            },
        ),
    ];
    for (option, launch) in cases {
        let printed = format!("{launch:?}");
        assert!(!printed.contains("secret"), "{printed}");
        let unsupported = OpenError::Unsupported(option.into());
        // Before a claim the answer is the same.
        let refused = probe(&ScriptedRuntime::plain(), launch.clone()).await;
        assert_eq!(refused.map(drop), Err(unsupported.clone()));
        let refused = open(&ScriptedRuntime::plain(), launch).await;
        assert_eq!(refused.map(drop), Err(unsupported));
    }
}

#[tokio::test]
async fn a_temperature_has_to_be_finite() {
    let runtime = ScriptedRuntime::new(Descriptor {
        temperature: true,
        ..ScriptedRuntime::plain().descriptor().clone()
    });
    let with = |value| Launch {
        temperature: Some(value),
        ..launch()
    };
    assert!(open(&runtime, with(0.2)).await.is_ok());
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let why = "a temperature that is not finite";
        let refused = OpenError::Unsupported(why.into());
        assert_eq!(open(&runtime, with(value)).await.unwrap_err(), refused);
        assert_eq!(probe(&runtime, with(value)).await.unwrap_err(), refused);
    }
}

fn with_file_scope(tool_gate: Option<Arc<dyn ToolGate>>) -> Launch {
    Launch {
        tool_gate,
        file_scope: Some(vec![FileRoot {
            path: "/workspace".into(),
            writable: true,
        }]),
        ..launch()
    }
}

/// It does not hold for commands, so the Host has to decide about them.
#[tokio::test]
async fn a_file_scope_needs_a_tool_gate() {
    let runtime = ScriptedRuntime::new(Descriptor {
        tool_gate: true,
        file_scope: true,
        usage_per_request: false,
        read_only: false,
        ..ScriptedRuntime::plain().descriptor().clone()
    });
    let gated = with_file_scope(Some(Arc::new(DenyAll)));
    assert!(open(&runtime, gated).await.is_ok());
    let refused = open(&runtime, with_file_scope(None)).await;
    assert_eq!(
        refused.map(drop),
        Err(OpenError::Missing("tool_gate".into()))
    );
}

fn with_provider(model: Option<String>) -> Launch {
    Launch {
        model,
        provider: Some(Provider {
            protocol: Protocol::AnthropicMessages,
            vendor: None,
            plan: None,
            base_url: "https://api.anthropic.com".into(),
            model: "m".into(),
            context_tokens: 2,
            output_tokens: 1,
            cache_retention: None,
            allow_lan_http: false,
            ca_cert_path: None,
            headers: std::collections::BTreeMap::new(),
        }),
        ..launch()
    }
}

#[tokio::test]
async fn a_launch_names_the_one_model_that_the_runtime_needs() {
    let descriptor = Descriptor {
        provider: true,
        ..ScriptedRuntime::plain().descriptor().clone()
    };
    let runtime = ScriptedRuntime::new(descriptor);
    assert!(open(&runtime, with_provider(None)).await.is_ok());
    let refused = open(&runtime, with_provider(Some("n".into()))).await;
    assert_eq!(
        refused.map(drop),
        Err(OpenError::Unsupported("model".into()))
    );
    let refused = open(&runtime, launch()).await;
    assert_eq!(
        refused.map(drop),
        Err(OpenError::Missing("provider".into()))
    );
}

#[tokio::test]
async fn search_is_refused_when_a_tool_gate_is_active_or_policy_is_missing() {
    let runtime = ScriptedRuntime::new(Descriptor {
        search: true,
        tool_gate: true,
        ..ScriptedRuntime::plain().descriptor().clone()
    });
    let search = WebSearch {
        route: SearchRoute::Tool(SearchToolBackend::Single {
            target: SearchToolTarget {
                provider: SearchToolProvider::Tavily,
                endpoint: None,
                credential: None,
            },
            count: Some(4),
        }),
        max_searches: None,
    };
    let gated = Launch {
        search: Some(search.clone()),
        tool_gate: Some(Arc::new(DenyAll)),
        ..launch()
    };
    assert_eq!(
        open(&runtime, gated).await.map(drop),
        Err(OpenError::Unsupported("search".into()))
    );
    let mut keys = SearchKeys::default();
    keys.insert("tavily".into(), vec![ProviderKey::new("tvly-only".into())]);
    let missing_policy = Launch {
        search_keys: keys,
        ..launch()
    };
    assert_eq!(
        open(&runtime, missing_policy).await.map(drop),
        Err(OpenError::Missing("search".into()))
    );
    let roundtrip: WebSearch =
        serde_json::from_str(&serde_json::to_string(&search).unwrap()).unwrap();
    assert_eq!(roundtrip, search);
}

#[test]
fn frame_limit_counts_escaped_bytes_even_after_the_buffer_is_full() {
    use byok_runtime::pipe::{MAX_FRAME, PipeError, encode};
    let exact = "x".repeat(MAX_FRAME - 2);
    let frame = encode(&exact).expect("the length prefix does not count");
    assert_eq!(frame.len(), MAX_FRAME + 4);
    let too_long = exact + "\n\t";
    assert!(matches!(encode(&too_long), Err(PipeError::TooLong(n)) if n == MAX_FRAME + 4));
}

#[test]
fn account_config_apply_env_and_identity_matching() {
    use byok_runtime::{AccountConfig, AccountIdentity};
    use std::ffi::OsStr;
    use std::path::Path;

    let cfg = AccountConfig {
        config_dir_env: "RUNTIME_CONFIG_DIR".into(),
        keychain_service_prefix: None,
        login_args: Vec::new(),
        login_origins: Vec::new(),
        usage_probe: true,
    };
    let mut env = std::collections::BTreeMap::new();
    env.insert("runtime_config_dir".into(), "/old".into());
    assert!(cfg.apply_env(&mut env, Path::new("relative/dir")).is_err());
    let dir = std::env::current_dir()
        .unwrap()
        .join("isolated")
        .join("dir");
    cfg.apply_env(&mut env, &dir).unwrap();
    assert!(!env.contains_key(OsStr::new("runtime_config_dir")));
    assert_eq!(
        env.get(OsStr::new("RUNTIME_CONFIG_DIR")).unwrap(),
        dir.as_os_str()
    );

    let a = AccountIdentity {
        email: Some("User@Example.com".into()),
        organization: Some("org-1".into()),
        organization_name: None,
        plan: None,
    };
    let b = AccountIdentity {
        email: Some("user@example.com".into()),
        organization: Some("org-1".into()),
        organization_name: Some("Org".into()),
        plan: Some("pro".into()),
    };
    let c = AccountIdentity {
        email: Some("user@example.com".into()),
        organization: Some("org-2".into()),
        organization_name: None,
        plan: None,
    };
    assert!(a.same_account(&b));
    assert!(!a.same_account(&c));
}

#[test]
fn search_policy_host_fallback_and_query_validation() {
    use byok_runtime::{
        BYOK_WEB_SEARCH_TOOL, SearchChannelKind, SearchCostClass, SearchPolicy, SearchQuery,
    };

    assert_ne!(BYOK_WEB_SEARCH_TOOL, "web_search");
    assert_ne!(BYOK_WEB_SEARCH_TOOL, "web_read");
    assert!(SearchCostClass::MeteredApi.may_incur_extra_fee());
    assert!(SearchCostClass::Unknown.may_incur_extra_fee());
    assert!(!SearchCostClass::IncludedInSubscription.may_incur_extra_fee());
    assert!(!SearchCostClass::SelfHosted.may_incur_extra_fee());

    let host_search = WebSearch {
        route: SearchRoute::Auto {
            fallback: SearchFallback::Host,
            engine: None,
        },
        max_searches: Some(1),
    };
    assert!(host_search.credential_slots().is_empty());
    let encoded = serde_json::to_string(&host_search).unwrap();
    assert!(encoded.contains(r#""type":"host""#));
    let decoded: WebSearch = serde_json::from_str(&encoded).unwrap();
    assert_eq!(decoded, host_search);

    let policy = SearchPolicy::from(host_search);
    assert!(!policy.allow_extra_fee);
    assert!(!policy.allow_delegated_native);
    assert_eq!(
        SearchChannelKind::DelegatedNative,
        SearchChannelKind::DelegatedNative
    );

    let valid = SearchQuery {
        query: "rust async".into(),
        count: Some(5),
        allowed_domains: vec!["doc.rust-lang.org".into()],
        blocked_domains: Vec::new(),
        recency_days: Some(30),
    };
    assert!(valid.validate().is_ok());
    assert!(
        SearchQuery {
            query: "   ".into(),
            ..valid.clone()
        }
        .validate()
        .is_err()
    );
    assert!(
        SearchQuery {
            count: Some(0),
            ..valid.clone()
        }
        .validate()
        .is_err()
    );
    assert!(
        SearchQuery {
            count: Some(21),
            ..valid.clone()
        }
        .validate()
        .is_err()
    );
    assert!(
        SearchQuery {
            recency_days: Some(3651),
            ..valid.clone()
        }
        .validate()
        .is_err()
    );
    assert!(
        SearchQuery {
            allowed_domains: vec!["a.example".into(); 21],
            ..valid
        }
        .validate()
        .is_err()
    );
}

#[tokio::test]
async fn prepare_input_and_rate_limits_contracts_round_trip_and_fail_closed() {
    use byok_runtime::pipe::{ToDevice, ToWorker, encode};
    use byok_runtime::{
        Event, PrepareInput, PreparedHistoryMessage, PreparedLaunch, PreparedOutput, PreparedRole,
        Protocol, RateLimitWindow, RateLimits,
    };
    use std::collections::BTreeMap;

    let runtime = ScriptedRuntime::plain();
    let mut prepared_launch = launch();
    prepared_launch.prepared = Some(PreparedLaunch {
        reasoning: None,
        session_id: "sess-1".into(),
        history: vec![PreparedHistoryMessage {
            role: PreparedRole::User,
            text: "hi".into(),
        }],
        expected_request_body_sha256: "a".repeat(64),
        hide_built_in_tools: true,
    });
    assert_eq!(
        open(&runtime, prepared_launch).await.unwrap_err(),
        OpenError::Unsupported("prepare_input".into())
    );

    let input = PrepareInput {
        reasoning: Some(byok_runtime::PreparedReasoning {
            mapped_effort: Some("vendor-high".into()),
            ..Default::default()
        }),
        effort: Some("high".into()),
        temperature: Some(0.2),
        cwd: "/work".into(),
        scratch: "/scratch".into(),
        records: "/records".into(),
        env: BTreeMap::from([("PREPARE_TEST".into(), "local-value".into())]),
        executable: Some("/bin/pi-runtime".into()),
        instructions: Some("sys".into()),
        provider: Provider {
            protocol: Protocol::OpenAiChat,
            vendor: None,
            plan: None,
            base_url: "https://api.example/v1".into(),
            model: "model-x".into(),
            context_tokens: 128_000,
            output_tokens: 4_096,
            cache_retention: None,
            allow_lan_http: false,
            ca_cert_path: None,
            headers: BTreeMap::new(),
        },
        mcp_servers: Vec::new(),
        images: false,
        session_id: "sess-1".into(),
        history: vec![PreparedHistoryMessage {
            role: PreparedRole::Assistant,
            text: "prev".into(),
        }],
        prompt: "next".into(),
        hide_built_in_tools: true,
    };
    assert_eq!(
        runtime.prepare(input.clone()).await.unwrap_err(),
        OpenError::Unsupported("prepare_input".into())
    );
    let encoded_req = encode(&ToWorker::Prepare(Box::new(input))).unwrap();
    let decoded_req: ToWorker = serde_json::from_slice(&encoded_req[4..]).unwrap();
    let ToWorker::Prepare(decoded) = decoded_req else {
        panic!("expected a preparation frame");
    };
    assert_eq!(decoded.effort.as_deref(), Some("high"));
    assert_eq!(decoded.temperature, Some(0.2));
    assert_eq!(
        decoded.reasoning.unwrap().mapped_effort.as_deref(),
        Some("vendor-high")
    );
    assert!(decoded.env.is_empty());
    assert!(!String::from_utf8_lossy(&encoded_req[4..]).contains("local-value"));

    let output = PreparedOutput {
        runtime_name: "pi-runtime".into(),
        runtime_version: "0.1.2".into(),
        runtime_commit: "0123456789abcdef0123456789abcdef01234567".into(),
        body_sha256: "b".repeat(64),
        body_bytes: 256,
        tool_definitions_json: "[]".into(),
        tool_names: Vec::new(),
    };
    let encoded_res = encode(&ToDevice::Prepared(output.clone())).unwrap();
    let decoded_res: ToDevice = serde_json::from_slice(&encoded_res[4..]).unwrap();
    assert!(matches!(decoded_res, ToDevice::Prepared(got) if got == output));

    let empty = RateLimits::default();
    assert!(empty.is_empty());
    let populated = RateLimits {
        requests: Some(RateLimitWindow {
            limit: Some(100),
            remaining: Some(0),
            reset_at: Some("2027-01-01T00:00:00Z".into()),
            reset_after_seconds: Some(12.5),
        }),
        ..RateLimits::default()
    };
    assert!(!populated.is_empty());
    let encoded_ev = encode(&ToDevice::Event(Event::RateLimits(Box::new(
        populated.clone(),
    ))))
    .unwrap();
    let decoded_ev: ToDevice = serde_json::from_slice(&encoded_ev[4..]).unwrap();
    assert!(matches!(decoded_ev, ToDevice::Event(Event::RateLimits(got)) if *got == populated));
}
