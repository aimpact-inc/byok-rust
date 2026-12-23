//! A product whose Host and device are one process: the gateway serves the toolsets of the registry.
#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_device::gateway::{Gateway, Grant, Limits, Listed, Permission, Tools};
use byok_host::extensions::{self, Caller, Credential, Definition, Registry, Tool, ToolError};
use byok_kernel::{AgentId, AttemptId, RunId, TenantId};
use byok_runtime::{OpenError, ToolCall};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct Quote {
    name: &'static str,
    description: &'static str,
}

#[async_trait]
impl Tool for Quote {
    fn definition(&self) -> Definition {
        Definition {
            name: self.name.into(),
            description: self.description.into(),
            // Neither the order of the keys nor the spaces may change on the way.
            input_schema: r#"{"type":"object", "properties":{"z":{}, "a":{}}}"#.into(),
        }
    }

    async fn call(
        &self,
        caller: Caller<'_>,
        _: Option<&Credential>,
        arguments: &str,
    ) -> Result<String, ToolError> {
        if arguments == "{}" {
            return Err(ToolError::Failed("db://user:pass@host".into()));
        }
        let Caller {
            tenant,
            agent,
            run,
            attempt,
        } = caller;
        Ok(format!("{tenant} {agent} {run} {attempt}: {arguments}"))
    }
}

/// One toolset of a session, for its agent.
struct Served {
    tools: Arc<extensions::Tools>,
    toolset: &'static str,
}

#[async_trait]
impl Tools for Served {
    fn listed(&self) -> Listed {
        let mut listed = self.tools.definitions();
        let listed = listed.find(|listed| listed.name == self.toolset).unwrap();
        Listed {
            server: listed.name.into(),
            tools: listed.tools.into(),
            digest: listed.digest.clone(),
        }
    }

    async fn call(&self, tool: &str, arguments: &str) -> Result<String, String> {
        let caller = Caller {
            tenant: &TenantId::new("a").unwrap(),
            agent: &AgentId::new("bot-1").unwrap(),
            run: &RunId::new("r").unwrap(),
            attempt: &AttemptId::new("r.2").unwrap(),
        };
        let answer = self.tools.call(caller, self.toolset, tool, arguments).await;
        answer.map_err(|error| error.to_string())
    }
}

fn served(description: &'static str) -> Arc<Served> {
    let quote = |name| -> Box<dyn Tool> { Box::new(Quote { name, description }) };
    let mut registry = Registry::default();
    let market = vec![quote("quote"), quote("history")];
    registry.add_toolset("market-data", None, market).unwrap();
    let tools = registry.tools(&[("market-data", None)]).unwrap();
    Arc::new(Served {
        tools: Arc::new(tools),
        toolset: "market-data",
    })
}

struct Always(Grant);

#[async_trait]
impl Permission for Always {
    async fn ask(&self, _: &ToolCall) -> Result<Grant, String> {
        Ok(self.0.clone())
    }
}

async fn ask(url: &str, method: &str, params: Value) -> String {
    let (address, path) = url
        .strip_prefix("http://")
        .unwrap()
        .split_once('/')
        .unwrap();
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).to_string();
    let length = body.len();
    let request = format!(
        "POST /{path} HTTP/1.1\r\nhost: {address}\r\ncontent-type: application/json\r\n\
         content-length: {length}\r\n\r\n{body}"
    );
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    // The gateway ends every connection after its answer.
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    body.into()
}

#[tokio::test]
async fn an_agent_gets_the_toolsets_of_the_registry_as_they_are() {
    let gateway = Gateway::open(Limits::default()).await.unwrap();
    let (_holder, grant) = Grant::new();
    let always = Arc::new(Always(grant));
    let tools = served("Reads a price.");
    let serving = gateway
        .serve(tools.clone(), always.clone(), true, None)
        .unwrap();
    let url = &serving.address().url;

    let listed = tools.listed();
    assert_eq!(serving.address().name, "market-data");
    assert_eq!(*serving.digest(), listed.digest);
    let list = ask(url, "tools/list", json!({})).await;
    let expected = format!(r#""result":{{"tools":{}}}"#, listed.tools);
    assert!(list.contains(&expected), "{list}");

    let call = async |arguments: Value| {
        let params = json!({"name": "quote", "arguments": arguments});
        let answer = ask(url, "tools/call", params).await;
        let answer: Value = serde_json::from_str(&answer).unwrap();
        let result = &answer["result"];
        let text = result["content"][0]["text"].as_str().unwrap();
        (text.to_owned(), result["isError"].as_bool().unwrap())
    };
    let answer = r#"a bot-1 r r.2: {"symbol":"X"}"#.to_owned();
    assert_eq!(call(json!({"symbol": "X"})).await, (answer, false));
    assert_eq!(call(json!({})).await, ("the tool failed".into(), true));

    // The product starts again, first as it was, then with other words for the model.
    let first = Some(serving.digest());
    let same = gateway.serve(served("Reads a price."), always.clone(), true, first);
    assert_eq!(same.unwrap().digest(), serving.digest());
    let changed = gateway.serve(served("Reads a share price."), always, true, first);
    assert!(matches!(changed, Err(OpenError::NotResumable(_))));
}
