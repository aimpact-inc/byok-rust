//! A product registers what it adds, and a session uses it.
#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_host::extensions::{Definition, Registry, Tool, ToolError};
use byok_kernel::TenantId;
use serde::Deserialize;

const BY_SYMBOL: &str = r#"{"type":"object", "properties":{"symbol":{"type":"string"}}}"#;

fn tenant(id: &str) -> TenantId {
    TenantId::new(id).unwrap()
}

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

    async fn call(&self, tenant: &TenantId, arguments: &str) -> Result<String, ToolError> {
        #[derive(Deserialize)]
        struct Arguments {
            symbol: String,
        }
        let read = serde_json::from_str::<Arguments>(arguments);
        let Arguments { symbol } = read.map_err(|error| ToolError::Refused(error.to_string()))?;
        if symbol == "DOWN" {
            return Err(ToolError::Failed("db://user:pass@host".into()));
        }
        Ok(format!("{tenant} holds 3 {symbol}"))
    }
}

fn registry() -> Registry {
    let mut registry = Registry::default();
    let market = vec![holding("quote"), holding("history")];
    registry.add_toolset("market-data", market).unwrap();
    let crm = vec![holding("customer")];
    registry.add_toolset("crm", crm).unwrap();
    registry
}

#[tokio::test]
async fn a_session_calls_its_own_tools_for_its_own_tenant() {
    let tools = registry().tools(&["market-data"]).unwrap();
    let call = async |toolset, tool, arguments| {
        let answer = tools.call(&tenant("a"), toolset, tool, arguments).await;
        answer.map_err(|error| error.to_string())
    };
    let good = r#"{"symbol":"ACME","tenant":"b"}"#;
    let answer = call("market-data", "quote", good).await;
    assert_eq!(answer.unwrap(), "a holds 3 ACME");
    let refused = call("market-data", "quote", "{}").await.unwrap_err();
    assert!(refused.contains("symbol"), "{refused}");
    let failed = call("market-data", "quote", r#"{"symbol":"DOWN"}"#).await;
    assert_eq!(failed.unwrap_err(), "the tool failed");
    // It is registered, but not for this session.
    let refused = call("crm", "customer", good).await.unwrap_err();
    assert!(refused.contains("no tool"), "{refused}");
    assert!(registry().tools(&["market-data", "gone"]).is_err());
}

#[test]
fn definitions_have_the_same_bytes_in_every_order() {
    let tools = registry().tools(&["market-data", "crm"]).unwrap();
    let mut other = Registry::default();
    other.add_toolset("crm", vec![holding("customer")]).unwrap();
    let market = vec![holding("history"), holding("quote")];
    other.add_toolset("market-data", market).unwrap();
    let same = other.tools(&["crm", "market-data", "crm"]).unwrap();
    let listed: Vec<_> = tools.definitions().collect();
    assert_eq!(listed, same.definitions().collect::<Vec<_>>());
    assert_eq!(tools.digest(), same.digest());
    // The schema has the bytes of its author, with their space.
    let customer = format!(
        r#"[{{"name":"customer","description":"Reads a holding.","inputSchema":{BY_SYMBOL},"annotations":{{"readOnlyHint":true}}}}]"#
    );
    assert_eq!(listed[0], ("crm", customer.as_str()));
    assert_ne!(tools.digest(), other.tools(&["crm"]).unwrap().digest());
}

#[test]
fn what_a_vendor_would_refuse_is_not_registered() {
    let long = "a".repeat(64);
    for name in ["", "Crm", "a__b", "-a", "a.b", &long] {
        let added = Registry::default().add_toolset(name, vec![holding("x")]);
        assert!(added.is_err(), "{name}");
    }
    let schema = r#"{"type":"string"}"#;
    let bad: [Vec<Box<dyn Tool>>; 4] = [
        vec![],
        vec![holding("a b")],
        vec![holding("a"), holding("a")],
        vec![Box::new(Holding { name: "a", schema })],
    ];
    for tools in bad {
        assert!(Registry::default().add_toolset("crm", tools).is_err());
    }
    let again = registry().add_toolset("crm", vec![holding("x")]);
    assert!(again.unwrap_err().to_string().contains("crm"));
}
