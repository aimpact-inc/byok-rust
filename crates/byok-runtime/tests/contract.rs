use byok_runtime::testing::{Prompts, ScriptedRuntime, check_runtime};
use byok_runtime::{
    Launch, McpServer, OpenError, ProviderKey, SessionRef, ToolCall, ToolGate, Verdict, open,
};
use std::sync::Arc;

fn launch() -> Launch {
    Launch {
        cwd: "/workspace".into(),
        scratch: "/scratch".into(),
        env: [("PATH".into(), "/usr/bin".into())].into(),
        executable: None,
        model: None,
        resume: None,
        provider_key: None,
        mcp_servers: Vec::new(),
        tool_gate: None,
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
    let cases: [(&str, Launch); 4] = [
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
    ];
    for (option, launch) in cases {
        let printed = format!("{launch:?}");
        assert!(!printed.contains("secret"), "{printed}");
        let refused = open(&ScriptedRuntime::plain(), launch).await.map(drop);
        assert_eq!(refused, Err(OpenError::Unsupported(option)));
    }
}
