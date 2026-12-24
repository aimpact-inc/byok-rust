use byok_runtime::testing::{Prompts, ScriptedRuntime, check_runtime};
use byok_runtime::{
    Descriptor, FileRoot, Launch, McpServer, OpenError, Protocol, Provider, ProviderKey, Runtime,
    SessionRef, Skill, ToolCall, ToolGate, Verdict, open, probe,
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
    let cases: [(&str, Launch); 12] = [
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
