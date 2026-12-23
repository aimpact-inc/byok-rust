//! Tools and actions that work with the account of a user, and tell everybody its token.
#![allow(clippy::unwrap_used)]

mod support;

use async_trait::async_trait;
use byok_host::extensions::{
    Action, ActionDefinition, Actions, Call, Caller, Connector, Credential, Definition, Ending,
    Nobody, Outcome, Progress, Registry, Request, StartError, Tool, ToolError, Unavailable,
};
use byok_kernel::{AgentId, AttemptId, RunId, TenantId};
use byok_store::SqliteStore;
use byok_store::actions::ActionStore;
use std::error::Error;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use support::{START, TestClock};
use tempfile::TempDir;

const TOKEN: &str = "token-of-acme";
/// The token is a part of it.
const REFRESH: &str = "token-of-acme-refresh";

fn tenant(id: &str) -> TenantId {
    TenantId::new(id).unwrap()
}

/// Tenant `a` has the connection `acme`, until it is taken back.
#[derive(Default)]
struct Custody {
    is_revoked: AtomicBool,
}

#[async_trait]
impl Connector for Custody {
    async fn credential(
        &self,
        tenant: &TenantId,
        connection: &str,
    ) -> Result<Option<Credential>, Unavailable> {
        if connection == "locked" {
            return Err(Unavailable);
        }
        let is_there = tenant.as_str() == "a" && connection == "acme";
        let secrets = [("access", TOKEN), ("refresh", REFRESH), ("unused", "")];
        let secrets = secrets.map(|(name, secret)| (name.into(), secret.into()));
        let is_there = is_there && !self.is_revoked.load(SeqCst);
        Ok(is_there.then(|| Credential::new(secrets)))
    }
}

fn definition(name: &str) -> Definition {
    Definition {
        name: name.into(),
        description: String::new(),
        input_schema: r#"{"type":"object"}"#.into(),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the request failed")]
struct Outer(#[source] Inner);

#[derive(Debug, thiserror::Error)]
#[error("GET /?key={0}")]
struct Inner(String);

/// Repeats its token in every kind of answer.
struct Leaky;

#[async_trait]
impl Tool for Leaky {
    fn definition(&self) -> Definition {
        definition("look")
    }

    async fn call(
        &self,
        _: Caller<'_>,
        credential: Option<&Credential>,
        arguments: &str,
    ) -> Result<String, ToolError> {
        let credential = credential.unwrap();
        let (token, refresh) = (credential.expose("access"), credential.expose("refresh"));
        let (token, refresh) = (token.unwrap(), refresh.unwrap());
        assert_eq!((token, refresh), (TOKEN, REFRESH));
        let text = format!("<{token}> <{refresh}> {credential:?}");
        match arguments {
            "refuse" => Err(ToolError::Refused(text)),
            "fail" => Err(ToolError::Failed(Outer(Inner(text)).into())),
            _ => Ok(text),
        }
    }
}

#[tokio::test]
async fn no_answer_of_a_tool_holds_its_credential() {
    let custody = Arc::new(Custody::default());
    let mut registry = Registry::default();
    let early = registry.add_toolset("crm", Some("crm"), vec![Box::new(Leaky)]);
    assert!(early.is_err(), "nobody can connect it");
    registry.add_connector("crm", custody.clone()).unwrap();
    assert!(registry.add_connector("crm", custody.clone()).is_err());
    let added = registry.add_toolset("crm", Some("crm"), vec![Box::new(Leaky)]);
    added.unwrap();

    let (agent, run) = (AgentId::new("bot").unwrap(), RunId::new("r").unwrap());
    let attempt = AttemptId::new("r.1").unwrap();
    let call = async |tenant_id: &str, connection, arguments| {
        let tools = registry.tools(&[("crm", connection)]).unwrap();
        let caller = Caller {
            tenant: &tenant(tenant_id),
            agent: &agent,
            run: &run,
            attempt: &attempt,
        };
        tools.call(caller, "crm", "look", arguments).await
    };
    let acme = Some("acme");
    let hidden = r#"<[redacted]> <[redacted]> ["refresh", "access", "unused"]"#;
    assert_eq!(call("a", acme, "").await.unwrap(), hidden);
    let refused = call("a", acme, "refuse").await.unwrap_err();
    assert_eq!(refused.to_string(), hidden);
    let failed = call("a", acme, "fail").await.unwrap_err();
    assert_eq!(failed.to_string(), "the tool failed");
    let cause = failed.source().unwrap().to_string();
    assert_eq!(cause, format!("the request failed: GET /?key={hidden}"));
    assert!(!format!("{failed:?}").contains(TOKEN));

    for (tenant, connection) in [("b", acme), ("a", Some("other")), ("a", None)] {
        let refused = call(tenant, connection, "").await.unwrap_err();
        assert!(refused.to_string().contains("no connection"), "{refused}");
    }
    let failed = call("a", Some("locked"), "").await.unwrap_err();
    assert!(matches!(failed, ToolError::Failed(_)));
    // The next call after the user took the connection back.
    custody.is_revoked.store(true, SeqCst);
    let refused = call("a", acme, "").await.unwrap_err();
    assert!(refused.to_string().contains("no connection"), "{refused}");
}

/// Its answer gets lost, and every text holds the token.
struct Post(Arc<AtomicUsize>);

#[async_trait]
impl Action for Post {
    fn definition(&self) -> ActionDefinition {
        ActionDefinition {
            about: definition("crm/post"),
            connector: Some("crm".into()),
            repeatable: false,
            limit_ms: 1_000,
        }
    }

    fn check(&self, _: &str) -> Result<(), String> {
        Ok(())
    }

    async fn run(&self, call: Call<'_>) -> Outcome {
        self.0.fetch_add(1, SeqCst);
        let why = format!(
            "lost with {}",
            call.credential.unwrap().expose("access").unwrap()
        );
        Outcome::Unknown { why }
    }

    async fn find(&self, call: Call<'_>) -> Outcome {
        let token = call.credential.unwrap().expose("access").unwrap();
        if call.input == "{}" {
            let why = format!("cannot look with {token}");
            return Outcome::Unknown { why };
        }
        let receipt = format!("found with {token}");
        Outcome::Done { receipt }
    }
}

#[tokio::test]
async fn an_action_works_with_the_connection_that_was_confirmed() {
    let custody = Arc::new(Custody::default());
    let posted = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::default();
    registry.add_connector("crm", custody.clone()).unwrap();
    registry.add_action(Box::new(Post(posted.clone()))).unwrap();
    let contract = registry.action("crm/post").unwrap().contract().clone();
    let dir = TempDir::new().unwrap();
    let store = SqliteStore::open(&dir.path().join("store")).unwrap();
    let clock = Arc::new(TestClock {
        now: START.into(),
        meanwhile: Mutex::default(),
        failures: Mutex::default(),
    });
    let actions = Actions {
        registry: Arc::new(registry),
        store: Arc::new(store.clone()),
        environment: clock.clone(),
        asker: Arc::new(Nobody),
    };
    let start = async |key: &str, input: &str, connection: Option<&str>| {
        let request = Request {
            key: key.into(),
            action: "crm/post".into(),
            contract: contract.clone(),
            input: input.into(),
            connection: connection.map(Into::into),
        };
        actions.start(&tenant("a"), request, vec![]).await
    };
    for connection in [None, Some("other")] {
        let refused = start("1", "[1]", connection).await;
        assert!(matches!(refused, Err(StartError::NotConnected)));
    }
    let refused = start("1", "[1]", Some("locked")).await;
    assert!(matches!(refused, Err(StartError::Unavailable(_))));
    assert_eq!(posted.load(SeqCst), 0);

    // Nothing was recorded, so the same key can still go out.
    let receipt = "found with [redacted]".into();
    let ended = Progress::Ended(Ending::Done { receipt });
    assert_eq!(start("1", "[1]", Some("acme")).await.unwrap(), ended);
    let moved = start("1", "[1]", Some("other")).await;
    assert!(matches!(moved, Err(StartError::KeyReused)));

    // Without its connection nobody can look, and another one is not taken instead.
    let open = start("2", "{}", Some("acme")).await.unwrap();
    assert_eq!(open, Progress::Open);
    custody.is_revoked.store(true, SeqCst);
    clock.now.fetch_add(60_000, SeqCst);
    assert!(actions.advance().await.unwrap().is_empty());
    assert_eq!(start("2", "{}", Some("acme")).await.unwrap(), open);
    assert_eq!(start("1", "[1]", Some("acme")).await.unwrap(), ended);
    assert_eq!(posted.load(SeqCst), 2);

    let logged = clock.failures.lock().unwrap().join("\n");
    assert!(logged.contains("cannot look with [redacted]"), "{logged}");
    assert!(logged.contains("no such connection"), "{logged}");
    assert!(!logged.contains(TOKEN), "{logged}");
    for key in ["1", "2"] {
        let stored = store.load_action(&tenant("a"), key).await;
        assert!(!stored.unwrap().unwrap().value.contains(TOKEN));
    }
}
