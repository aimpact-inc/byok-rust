//! A product registers what it adds, and a session uses it.
#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_host::extensions::{
    Caller, Credential, Definition, ListedToolset, Registry, Tool, ToolError,
};
use byok_kernel::{AgentId, AttemptId, RunId, TenantId};
use serde::Deserialize;

const BY_SYMBOL: &str = r#"{"type":"object", "properties":{"symbol":{"type":"string"}}}"#;

/// What a tenant holds of a stock.
struct Holding {
    name: &'static str,
    schema: &'static str,
}

fn holding(name: &'static str) -> Box<dyn Tool> {
    let schema = BY_SYMBOL;
    Box::new(Holding { name, schema })
}

#[async_trait]
impl Tool for Holding {
    fn definition(&self) -> Definition {
        Definition {
            name: self.name.into(),
            description: "Reads a holding.".into(),
            input_schema: self.schema.into(),
        }
    }

    async fn call(
        &self,
        caller: Caller<'_>,
        _: Option<&Credential>,
        arguments: &str,
    ) -> Result<String, ToolError> {
        #[derive(Deserialize)]
        struct Arguments {
            symbol: String,
        }
        let read = serde_json::from_str::<Arguments>(arguments);
        let Arguments { symbol } = read.map_err(|error| ToolError::Refused(error.to_string()))?;
        if symbol == "DOWN" {
            return Err(ToolError::Failed("db://user:pass@host".into()));
        }
        let Caller {
            tenant,
            agent,
            run,
            attempt,
        } = caller;
        Ok(format!("{tenant} {agent} {run} {attempt}: 3 {symbol}"))
    }
}

fn registry() -> Registry {
    let mut registry = Registry::default();
    let market = vec![holding("quote"), holding("history")];
    registry.add_toolset("market-data", None, market).unwrap();
    let crm = vec![holding("customer")];
    registry.add_toolset("crm", None, crm).unwrap();
    registry
}

#[tokio::test]
async fn a_session_calls_its_own_tools_for_itself() {
    let caller = Caller {
        tenant: &TenantId::new("a").unwrap(),
        agent: &AgentId::new("bot-1").unwrap(),
        run: &RunId::new("r").unwrap(),
        attempt: &AttemptId::new("r.2").unwrap(),
    };
    let tools = registry().tools(&[("market-data", None)]).unwrap();
    let call = async |toolset, tool, arguments| {
        let answer = tools.call(caller, toolset, tool, arguments).await;
        answer.map_err(|error| error.to_string())
    };
    let good = r#"{"symbol":"ACME","tenant":"b"}"#;
    let answer = call("market-data", "quote", good).await;
    assert_eq!(answer.unwrap(), "a bot-1 r r.2: 3 ACME");
    let refused = call("market-data", "quote", "{}").await.unwrap_err();
    assert!(refused.contains("symbol"), "{refused}");
    let failed = call("market-data", "quote", r#"{"symbol":"DOWN"}"#).await;
    assert_eq!(failed.unwrap_err(), "the tool failed");
    // It is registered, but not for this session.
    let refused = call("crm", "customer", good).await.unwrap_err();
    assert!(refused.contains("no tool"), "{refused}");
    assert!(
        registry()
            .tools(&[("market-data", None), ("gone", None)])
            .is_err()
    );
}

#[test]
fn definitions_have_the_same_bytes_in_every_order() {
    let tools = registry()
        .tools(&[("market-data", None), ("crm", None)])
        .unwrap();
    let mut other = Registry::default();
    other
        .add_toolset("crm", None, vec![holding("customer")])
        .unwrap();
    let market = vec![holding("history"), holding("quote")];
    other.add_toolset("market-data", None, market).unwrap();
    let same = other
        .tools(&[("crm", None), ("market-data", None), ("crm", None)])
        .unwrap();
    let listed: Vec<_> = tools.definitions().collect();
    assert_eq!(listed, same.definitions().collect::<Vec<_>>());
    assert_eq!(tools.digest(), same.digest());
    // The schema has the bytes of its author, with their space.
    let customer = format!(
        r#"[{{"name":"customer","description":"Reads a holding.","inputSchema":{BY_SYMBOL},"annotations":{{"readOnlyHint":true}}}}]"#
    );
    let ListedToolset { name, tools, .. } = listed[0];
    assert_eq!((name, tools), ("crm", customer.as_str()));
    // A session with one toolset less has another digest, and the toolset itself the same.
    let crm = other.tools(&[("crm", None)]).unwrap();
    assert_ne!(same.digest(), crm.digest());
    assert_eq!(crm.definitions().next(), Some(listed[0]));
    assert_ne!(listed[0].digest, listed[1].digest);
}

#[test]
fn what_a_vendor_would_refuse_is_not_registered() {
    let long = "a".repeat(64);
    for name in ["", "Crm", "a__b", "-a", "a.b", &long] {
        let added = Registry::default().add_toolset(name, None, vec![holding("x")]);
        assert!(added.is_err(), "{name}");
    }
    let of = |schema| -> Vec<Box<dyn Tool>> { vec![Box::new(Holding { name: "a", schema })] };
    let bad = [
        vec![],
        vec![holding("a b")],
        vec![holding("a"), holding("a")],
        of(r#"{"type":"string"}"#),
        of(r#"["object"]"#),
    ];
    for tools in bad {
        assert!(Registry::default().add_toolset("crm", None, tools).is_err());
    }
    for name in ["crm", "market_data"] {
        let again = registry().add_toolset(name, None, vec![holding("x")]);
        assert!(again.unwrap_err().to_string().contains(name));
    }
}
