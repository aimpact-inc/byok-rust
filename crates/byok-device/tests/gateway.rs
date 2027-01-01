//! The gateway as an agent sees it: over HTTP, with nothing but the address.

#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_brain::{OpenError, ToolCall};
use byok_device::gateway::{
    Definition, Gateway, Grant, GrantHolder, Limits, Listed, Permission, Serving, SubmitResult,
    Tools,
};
use byok_wire::v10::common::TerminalContract;
use byok_wire::v10::json::Json;
use byok_wire::v10::{ResultContract, ResultSchema};
use reqwest::{Client, Method, RequestBuilder, StatusCode};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;
use tokio::time::timeout;

const SOON: Duration = Duration::from_secs(30);
const ECHO: &str = "mcp__host__echo";
const WAIT: &str = "mcp__host__wait";

/// `echo` answers with its arguments, `fail` fails, `long` answers with as many bytes as it is told,
/// and `wait` never ends.
struct Shelf {
    names: Vec<&'static str>,
    schema: &'static str,
    told: UnboundedSender<&'static str>,
}

struct Stopped(UnboundedSender<&'static str>);

impl Drop for Stopped {
    fn drop(&mut self) {
        let _ = self.0.send("stopped");
    }
}

#[async_trait]
impl Tools for Shelf {
    fn listed(&self) -> Listed {
        let definition = |name: &&str| Definition {
            name: (*name).into(),
            description: format!("Does {name}"),
            input_schema: RawValue::from_string(self.schema.into()).unwrap(),
            only_reads: *name == "echo",
            is_harmless: false,
        };
        Listed::new("host", self.names.iter().map(definition).collect())
    }

    async fn call(&self, tool: &str, arguments: &str) -> Result<String, String> {
        match tool {
            "echo" => Ok(arguments.into()),
            "fail" => Err("it is closed".into()),
            "long" => {
                let arguments: Value = serde_json::from_str(arguments).unwrap();
                Ok("a".repeat(arguments["bytes"].as_u64().unwrap() as usize))
            }
            "wait" => {
                let _stopped = Stopped(self.told.clone());
                self.told.send("started").unwrap();
                std::future::pending().await
            }
            _ => unreachable!("the gateway knows the names"),
        }
    }
}

/// Allows what it holds, and asks nobody.
#[derive(Default)]
struct Grants {
    held: Mutex<HashMap<String, (GrantHolder, Grant)>>,
    asked: Mutex<Vec<ToolCall>>,
}

impl Grants {
    fn allow(&self, tool: &str) {
        self.held.lock().unwrap().insert(tool.into(), Grant::new());
    }

    fn revoke(&self, tool: &str) {
        self.held.lock().unwrap().remove(tool).unwrap();
    }
}

#[async_trait]
impl Permission for Grants {
    async fn ask(&self, call: &ToolCall) -> Result<Grant, String> {
        self.asked.lock().unwrap().push(call.clone());
        if call.arguments.contains("undecided") {
            return std::future::pending().await;
        }
        let held = self.held.lock().unwrap();
        let grant = held.get(&call.name).map(|(_, grant)| grant.clone());
        grant.ok_or_else(|| "the user said no".into())
    }
}

struct Rig {
    gateway: Gateway,
    grants: Arc<Grants>,
    told: UnboundedReceiver<&'static str>,
    tell: UnboundedSender<&'static str>,
}

const SCHEMA: &str = r#"{"type":"object","properties":{"z":{"type":"string"},"a":{}}}"#;

impl Rig {
    async fn new(limits: Limits) -> Self {
        let (tell, told) = unbounded_channel();
        let grants = Arc::<Grants>::default();
        for tool in ["echo", "fail", "long", "wait"] {
            grants.allow(&format!("mcp__host__{tool}"));
        }
        Self {
            gateway: Gateway::open(limits).await.unwrap(),
            grants,
            told,
            tell,
        }
    }

    fn shelf(&self, names: &[&'static str], schema: &'static str) -> Arc<Shelf> {
        Arc::new(Shelf {
            names: names.to_vec(),
            schema,
            told: self.tell.clone(),
        })
    }

    fn serve(&self) -> Serving {
        let shelf = self.shelf(&["wait", "echo", "long", "fail"], SCHEMA);
        let serving = self.gateway.serve(shelf, self.grants.clone(), false);
        serving.unwrap()
    }

    async fn hears(&mut self) -> &'static str {
        timeout(SOON, self.told.recv()).await.unwrap().unwrap()
    }
}

/// An agent that has greeted the server.
#[derive(Clone)]
struct Agent {
    url: String,
    session: String,
}

fn request(method: Method, url: &str) -> RequestBuilder {
    let client = Client::builder().no_proxy().build().unwrap();
    client.request(method, url).timeout(SOON)
}

impl Agent {
    async fn connect(serving: &Serving) -> Self {
        let url = serving.address().url.clone();
        let hello = json!({"jsonrpc": "2.0", "id": 0, "method": "initialize",
            "params": {"protocolVersion": "2025-06-18"}});
        let response = request(Method::POST, &url).body(hello.to_string());
        let response = response.send().await.unwrap();
        let session = response.headers()["mcp-session-id"].to_str().unwrap();
        let session = session.to_owned();
        let hello: Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
        assert_eq!(hello["result"]["protocolVersion"], "2025-06-18");
        Self { url, session }
    }

    fn post(&self, body: &Value) -> RequestBuilder {
        let request = request(Method::POST, &self.url);
        let request = request.header("mcp-session-id", &self.session);
        request.body(body.to_string())
    }

    async fn ask(&self, id: u64, method: &str, params: Value) -> (StatusCode, String) {
        let body = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let response = self.post(&body).send().await.unwrap();
        (response.status(), response.text().await.unwrap())
    }

    /// What the model reads, and whether it is a failure.
    async fn call(&self, id: u64, tool: &str, arguments: Value) -> (String, bool) {
        let params = json!({"name": tool, "arguments": arguments});
        let (status, body) = self.ask(id, "tools/call", params).await;
        assert_eq!(status, StatusCode::OK);
        let body: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["id"], id);
        let result = &body["result"];
        let text = result["content"][0]["text"].as_str();
        let text = text.unwrap_or_else(|| panic!("{body}"));
        (text.to_owned(), result["isError"].as_bool().unwrap())
    }

    fn start(&self, id: u64, tool: &'static str, arguments: Value) -> JoinHandle<(String, bool)> {
        let agent = self.clone();
        tokio::spawn(async move { agent.call(id, tool, arguments).await })
    }
}

async fn end(call: JoinHandle<(String, bool)>) -> (String, bool) {
    timeout(SOON, call).await.unwrap().unwrap()
}

#[tokio::test]
async fn every_call_asks_again_and_a_revoked_grant_ends_the_one_that_runs() {
    let mut rig = Rig::new(Limits::default()).await;
    let serving = rig.serve();
    let agent = Agent::connect(&serving).await;
    let echo = agent.call(1, "echo", json!({"z": "one"})).await;
    assert_eq!(echo, (r#"{"z":"one"}"#.into(), false));
    let fail = agent.call(2, "fail", json!({})).await;
    assert_eq!(fail, ("it is closed".into(), true));

    let running = agent.start(3, "wait", json!({}));
    assert_eq!(rig.hears().await, "started");
    rig.grants.revoke(ECHO);
    let refused = agent.call(4, "echo", json!({"z": "two"})).await;
    assert_eq!(refused, ("not permitted: the user said no".into(), true));
    assert!(!running.is_finished(), "it had a grant of its own");
    rig.grants.revoke(WAIT);
    let (text, failed) = end(running).await;
    assert!(
        text.starts_with("the permission was taken back") && text.contains("outcome is unknown"),
        "{text}"
    );
    assert!(failed);
    assert_eq!(rig.hears().await, "stopped");

    rig.grants.allow(ECHO);
    let echo = agent.call(5, "echo", json!({"z": "three"})).await;
    assert_eq!(echo, (r#"{"z":"three"}"#.into(), false));
    let asked = rig.grants.asked.lock().unwrap();
    let words: Vec<_> = asked.iter().map(|call| &*call.arguments).collect();
    let expected = [
        r#"{"z":"one"}"#,
        "{}",
        "{}",
        r#"{"z":"two"}"#,
        r#"{"z":"three"}"#,
    ];
    assert_eq!(words, expected);
    assert_eq!(asked[0].name, ECHO);
}

#[tokio::test]
async fn an_address_ends_with_its_session() {
    let mut rig = Rig::new(Limits::default()).await;
    let (first, second) = (rig.serve(), rig.serve());
    let old = Agent::connect(&first).await;
    let other = Agent::connect(&second).await;
    let running = old.start(1, "wait", json!({}));
    assert_eq!(rig.hears().await, "started");
    let waiting = old.start(2, "echo", json!({"z": "undecided"}));
    while rig.grants.asked.lock().unwrap().len() < 2 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    timeout(SOON, first.close()).await.unwrap();
    // `close` has waited for it.
    assert_eq!(rig.told.try_recv(), Ok("stopped"));
    let (text, _) = end(running).await;
    assert!(
        text.starts_with("the session has ended") && text.contains("unknown"),
        "{text}"
    );
    let (text, _) = end(waiting).await;
    assert_eq!(text, "the session has ended, and the tool did not run");

    let (status, body) = old.ask(3, "tools/list", json!({})).await;
    assert_eq!((status, &*body), (StatusCode::NOT_FOUND, ""));
    let echo = other.call(1, "echo", json!({})).await;
    assert_eq!(echo, ("{}".into(), false));
}

#[tokio::test]
async fn a_call_ends_when_nobody_waits_for_it() {
    let mut rig = Rig::new(Limits::default()).await;
    let serving = rig.serve();
    let agent = Agent::connect(&serving).await;
    let same_ids = Agent::connect(&serving).await;
    let cancel = json!({"jsonrpc": "2.0", "method": "notifications/cancelled",
        "params": {"requestId": 7}});

    let call = |id: u64| {
        json!({"jsonrpc": "2.0", "id": id, "method": "tools/call",
            "params": {"name": "wait", "arguments": {}}})
    };
    let running = tokio::spawn(agent.post(&call(7)).send());
    assert_eq!(rig.hears().await, "started");
    let again = agent.post(&call(7)).send().await.unwrap();
    let again = again.text().await.unwrap();
    assert!(again.contains("a call with this id is running"), "{again}");
    let another = same_ids.post(&cancel).send().await.unwrap();
    assert_eq!(another.status(), StatusCode::ACCEPTED);
    assert!(rig.told.try_recv().is_err(), "a stranger cancelled it");
    agent.post(&cancel).send().await.unwrap();
    assert_eq!(rig.hears().await, "stopped");
    let response = timeout(SOON, running).await.unwrap().unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(response.text().await.unwrap(), "");

    let echo = json!({"name": "echo"});
    let (_, answer) = agent.ask(6, "tools/call", echo).await;
    assert!(answer.contains(r#""text":"{}""#), "{answer}");

    let running = agent.start(8, "wait", json!({}));
    assert_eq!(rig.hears().await, "started");
    running.abort();
    assert_eq!(rig.hears().await, "stopped");

    // The call came over a slower connection.
    let early = cancel.to_string().replace('7', "9");
    let early: Value = serde_json::from_str(&early).unwrap();
    agent.post(&early).send().await.unwrap();
    let response = agent.post(&call(9)).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert!(rig.told.try_recv().is_err(), "it ran");
}

#[tokio::test]
async fn the_model_always_reads_the_same_about_the_tools() {
    let rig = Rig::new(Limits::default()).await;
    let serve = |names: &[&'static str], schema| {
        let shelf = rig.shelf(names, schema);
        rig.gateway.serve(shelf, rig.grants.clone(), false)
    };
    let first = serve(&["wait", "echo"], SCHEMA).unwrap();
    let again = serve(&["echo", "wait"], SCHEMA).unwrap();
    assert_eq!(first.digest(), again.digest());
    let mut lists = Vec::new();
    for serving in [&first, &again, &first] {
        let agent = Agent::connect(serving).await;
        lists.push(agent.ask(1, "tools/list", json!({})).await.1);
    }
    let tool = |name: &str, only_reads: bool| {
        format!(
            r#"{{"name":"{name}","description":"Does {name}","inputSchema":{SCHEMA},"annotations":{{"readOnlyHint":{only_reads}}}}}"#
        )
    };
    let tools = [tool("echo", true), tool("wait", false)].join(",");
    let expected = format!(r#"{{"jsonrpc":"2.0","id":1,"result":{{"tools":[{tools}]}}}}"#);
    assert_eq!(lists, [&*expected; 3]);

    for (names, schema) in [
        (&["echo"][..], SCHEMA),
        (&["echo", "wait"], r#"{"type":"object"}"#),
    ] {
        let changed = serve(names, schema).unwrap();
        assert_ne!(first.digest(), changed.digest());
    }
    for names in [&["echo", "echo"][..], &["a tool"], &[""], &["x"; 65]] {
        let name = names.join("");
        let names = if names.len() == 65 {
            vec![&*name.leak()]
        } else {
            names.to_vec()
        };
        let refused = serve(&names, SCHEMA).unwrap_err();
        assert!(matches!(refused, OpenError::Failed(_)), "{refused}");
    }
}

#[tokio::test]
async fn an_agent_that_only_reads_has_no_tool_that_changes_something() {
    let rig = Rig::new(Limits::default()).await;
    let shelf = rig.shelf(&["wait", "echo", "fail"], SCHEMA);
    let serve = |read_only| {
        let serving = rig
            .gateway
            .serve(shelf.clone(), rig.grants.clone(), read_only);
        serving.unwrap()
    };
    let first = serve(true);
    let agent = Agent::connect(&first).await;
    let (_, list) = agent.ask(1, "tools/list", json!({})).await;
    assert_eq!(list.matches("\"name\"").count(), 1, "{list}");
    let echo = agent.call(2, "echo", json!({"z": "one"})).await;
    assert_eq!(echo, (r#"{"z":"one"}"#.into(), false));
    let (_, refused) = agent.ask(3, "tools/call", json!({"name": "fail"})).await;
    assert!(refused.contains("there is no such tool"), "{refused}");
    assert_eq!(serve(true).digest(), first.digest());
    assert_ne!(serve(false).digest(), first.digest());
}

#[tokio::test]
async fn a_session_has_limits() {
    let limits = Limits {
        request_bytes: 300,
        answer_bytes: 300,
        calls: 2,
        time: Duration::from_millis(500),
    };
    let mut rig = Rig::new(limits).await;
    let serving = rig.serve();
    let agent = Agent::connect(&serving).await;
    let (status, _) = agent.ask(1, "ping", json!("a".repeat(300))).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let (text, failed) = agent.call(2, "long", json!({"bytes": 300})).await;
    assert!(failed && text.contains("more than 300 bytes"), "{text}");
    let (text, failed) = agent.call(3, "long", json!({"bytes": 200})).await;
    assert!(!failed && text.len() == 200, "{text}");

    let running = agent.start(4, "wait", json!({}));
    let waiting = agent.start(5, "echo", json!({"z": "undecided"}));
    assert_eq!(rig.hears().await, "started");
    while rig.grants.asked.lock().unwrap().len() < 4 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let (text, failed) = agent.call(6, "echo", json!({})).await;
    assert!(failed && text.starts_with("2 calls run already"), "{text}");
    let (text, _) = end(running).await;
    assert!(
        text.starts_with("the time for a call is over") && text.contains("unknown"),
        "{text}"
    );
    let (text, _) = end(waiting).await;
    assert_eq!(
        text,
        "the time for a call is over, and the tool did not run"
    );
    let echo = agent.call(7, "echo", json!({})).await;
    assert_eq!(echo, ("{}".into(), false));
}

#[tokio::test]
async fn refuses_whoever_is_not_the_agent_and_shows_no_address() {
    let rig = Rig::new(Limits::default()).await;
    let serving = rig.serve();
    let url = &serving.address().url;
    let (root, secret) = url.rsplit_once('/').unwrap();
    assert_eq!(secret.len(), 43);
    assert!(root.starts_with("http://127.0.0.1:"), "{root}");
    for shown in [format!("{serving:?}"), format!("{:?}", rig.gateway)] {
        assert!(!shown.contains(secret), "{shown}");
    }

    let ping = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
    let post = |url: &str| request(Method::POST, url).body(ping);
    let batch = format!("[{ping}]");
    for (request, status) in [
        (post(url), 200),
        (post(&format!("{url}?a=b")), 200),
        (post(root), 404),
        (post(&format!("{root}/")), 404),
        (post(&format!("{root}/")).bearer_auth(secret), 200),
        (post(&format!("{root}/")).bearer_auth("A".repeat(43)), 404),
        (post(root).bearer_auth(secret), 404),
        (post(&format!("{url}/")), 404),
        (post(&format!("{root}/{}", "A".repeat(43))), 404),
        (post(url).header("origin", "http://127.0.0.1"), 403),
        (request(Method::GET, url), 405),
        (request(Method::DELETE, url), 405),
        (post(url).header("mcp-protocol-version", "2025-11-25"), 200),
        (post(url).header("mcp-protocol-version", "2026-07-28"), 400),
        (post(url).body(batch), 400),
        (post(url).body("{"), 400),
    ] {
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), status);
        let shown = format!(
            "{:?} {}",
            response.headers().clone(),
            response.text().await.unwrap()
        );
        assert!(!shown.contains(secret), "{shown}");
    }
    let agent = Agent::connect(&serving).await;
    for (method, params, code) in [
        ("resources/list", json!({}), "-32601"),
        ("tools/call", json!({}), "-32602"),
        ("tools/call", json!({"name": "other"}), "-32602"),
        (
            "tools/call",
            json!({"name": "echo", "arguments": [1]}),
            "-32602",
        ),
    ] {
        let (_, body) = agent.ask(1, method, params).await;
        assert!(body.contains(code), "{body}");
    }
    assert!(rig.grants.asked.lock().unwrap().is_empty());
}

const SUBMITTED: &str = r#"{"type":"object","properties":{"z":{"type":"string"},"a":{"type":"integer"}},"required":["z"]}"#;

fn submitted(schema: &str) -> SubmitResult {
    let contract = TerminalContract::new("report.v1").unwrap();
    let schema = ResultSchema::new(Json::parse(schema).unwrap()).unwrap();
    SubmitResult::new(ResultContract::new(&contract, schema).unwrap())
}

#[tokio::test]
async fn an_agent_submits_one_result_that_follows_the_schema() {
    let gateway = Gateway::open(Limits::default()).await.unwrap();
    let submit = Arc::new(submitted(SUBMITTED));
    let serving = gateway.serve(submit.clone(), submit.clone(), true);
    let serving = serving.unwrap();
    let agent = Agent::connect(&serving).await;
    let (_, list) = agent.ask(1, "tools/list", json!({})).await;
    assert!(
        list.contains("submit_result") && list.contains(SUBMITTED),
        "{list}"
    );
    let hints = r#"{"readOnlyHint":false,"destructiveHint":false,"openWorldHint":false}"#;
    assert!(list.contains(hints), "{list}");

    assert_eq!(
        submit.result(),
        None,
        "the schema asks for more than nothing"
    );
    let lost = agent.ask(2, "tools/call", json!({"name": "submit_result"}));
    let (_, lost) = lost.await;
    assert!(lost.contains("-32602"), "{lost}");
    let (text, failed) = agent.call(2, "submit_result", json!({"a": 1.5})).await;
    assert!(failed, "{text}");
    for problem in ["\"/a\": it must be of type integer", "it must have \"z\""] {
        assert!(text.contains(problem), "{text}");
    }
    let first = json!({"z": "one", "a": 1});
    for (id, result, accepted) in [
        (3, first.clone(), true),
        (4, first, true),
        (5, json!({"z": "two"}), false),
        (6, json!({}), false),
    ] {
        let (text, failed) = agent.call(id, "submit_result", result).await;
        assert_eq!(failed, !accepted, "{text}");
    }
    serving.close().await;
    let result = submit.result().unwrap();
    assert_eq!(*result.json(), Json::parse(r#"{"a":1,"z":"one"}"#).unwrap());

    let optional = submitted(r#"{"type":"object","additionalProperties":false}"#);
    assert_eq!(optional.result().unwrap().json().to_text(), "{}");
    let open = submitted(r#"{"type":"object"}"#);
    for same in [r#"{"b":2,"a":1}"#, r#"{"a":1,"b":2}"#] {
        assert!(open.call("submit_result", same).await.is_ok());
    }
    let first = open.result().unwrap();
    assert_eq!(first.json().to_text(), r#"{"b":2,"a":1}"#);
    let refused = optional.call("submit_result", r#"{"a":1}"#).await;
    assert!(refused.is_err());
    assert_eq!(optional.result(), None, "the agent had something to say");

    // Also when the server refuses the call before it reaches the tool.
    let limits = Limits {
        request_bytes: 300,
        ..Limits::default()
    };
    let gateway = Gateway::open(limits).await.unwrap();
    let long = json!({"name": "submit_result", "arguments": {"a": "a".repeat(300)}});
    for (call, refusal) in [
        (None, None),
        (Some(json!({"name": "submit_result"})), Some(StatusCode::OK)),
        (Some(long), Some(StatusCode::PAYLOAD_TOO_LARGE)),
    ] {
        let submit = Arc::new(submitted(r#"{"type":"object"}"#));
        let serving = gateway.serve(submit.clone(), submit.clone(), true);
        let serving = serving.unwrap();
        let agent = Agent::connect(&serving).await;
        agent.ask(1, "tools/list", json!({})).await;
        let is_nothing = call.is_none();
        if let Some(call) = call {
            let (status, _) = agent.ask(2, "tools/call", call).await;
            assert_eq!(Some(status), refusal);
        }
        serving.close().await;
        assert_eq!(submit.result().is_some(), is_nothing, "{refusal:?}");
    }
}

/// What the agent reads must lead it to a turn that does not fail, so it depends on the contract and
/// on what the agent has sent before.
#[tokio::test]
async fn an_empty_array_is_no_attempt_to_submit_a_result() {
    let gateway = Gateway::open(Limits::default()).await.unwrap();
    let nothing = r#"{"type":"object"}"#;
    // Its lists may not be empty, as in the contract of a Bot.
    let lists = r#"{"type":"object","properties":{"a":{"type":"array","minItems":1},"b":{"type":"array","minItems":1}}}"#;
    let hollow = r#"{"a":[],"b":[ ]}"#;
    let mut descriptions = HashMap::new();
    for (schema, calls, last_says_stop, outcome) in [
        (nothing, vec!["[]"], true, Some("{}")),
        (nothing, vec!["[ \n]", "[]"], true, Some("{}")),
        (nothing, vec!["[]", "{}"], false, Some("{}")),
        (nothing, vec!["[1]"], false, None),
        (nothing, vec!["\"[]\""], false, None),
        (nothing, vec!["[[]]", "{}"], false, Some("{}")),
        (nothing, vec!["null", "[]"], false, None),
        (nothing, vec!["[]", "null"], false, None),
        (nothing, vec![r#"{"a":1}"#, "[]"], false, Some(r#"{"a":1}"#)),
        (SUBMITTED, vec!["[]"], false, None),
        (
            SUBMITTED,
            vec!["[]", r#"{"z":"one"}"#],
            false,
            Some(r#"{"z":"one"}"#),
        ),
        (SUBMITTED, vec![r#"{"a":1}"#, "[]"], false, None),
        // An object of empty arrays is the same, unless the contract admits it.
        (nothing, vec![r#"{"a":[]}"#], false, Some(r#"{"a":[]}"#)),
        (lists, vec![hollow], true, Some("{}")),
        (lists, vec!["[]", hollow, hollow], true, Some("{}")),
        (lists, vec![r#"{"a":1}"#, hollow], false, None),
        (lists, vec![hollow, r#"{"a":1}"#], false, None),
        (lists, vec!["[1]", hollow], false, None),
        (
            lists,
            vec![r#"{"a":[1]}"#, hollow],
            false,
            Some(r#"{"a":[1]}"#),
        ),
        (lists, vec![r#"{"a":[],"b":1}"#], false, None),
        (lists, vec![r#"{"a":{"b":[]}}"#], false, None),
        (lists, vec![r#"{"a":null}"#], false, None),
        (lists, vec![r#"{"a":""}"#], false, None),
        (lists, vec![r#"{"a":{}}"#], false, None),
        // The second value must not hide that the first one is lost.
        (lists, vec![r#"{"a":[1],"a":[]}"#], false, None),
        (SUBMITTED, vec![hollow], false, None),
        (
            SUBMITTED,
            vec![hollow, r#"{"z":"one"}"#],
            false,
            Some(r#"{"z":"one"}"#),
        ),
        (SUBMITTED, vec![r#"{"a":1}"#, hollow], false, None),
    ] {
        let shown = format!("{schema} {calls:?}");
        let submit = Arc::new(submitted(schema));
        let serving = gateway.serve(submit.clone(), submit.clone(), true);
        let serving = serving.unwrap();
        let agent = Agent::connect(&serving).await;
        let (_, list) = agent.ask(1, "tools/list", json!({})).await;
        let list: Value = serde_json::from_str(&list).unwrap();
        let description = list["result"]["tools"][0]["description"].to_string();
        descriptions.insert(schema, description);
        let mut said = String::new();
        for (id, call) in (2..).zip(&calls) {
            // As text, because a parsed value has no whitespace.
            let body = format!(
                r#"{{"jsonrpc":"2.0","id":{id},"method":"tools/call","params":{{"name":"submit_result","arguments":{call}}}}}"#
            );
            let response = agent.post(&json!({})).body(body).send().await.unwrap();
            said = response.text().await.unwrap();
            let is_refused = !call.starts_with('{');
            assert_eq!(said.contains("-32602"), is_refused, "{shown}: {said}");
        }
        assert_eq!(
            said.contains("do not call"),
            last_says_stop,
            "{shown}: {said}"
        );
        // An agent whose object had content only reads what is wrong with it. To tell it about `{}`
        // would lead it to drop that content.
        let last = *calls.last().unwrap();
        let had_content = last.starts_with('{') && last != hollow;
        let fails_without_another = schema != SUBMITTED && outcome.is_none() && !had_content;
        assert_eq!(
            said.contains("once more: with {}"),
            fails_without_another,
            "{shown}: {said}"
        );
        if last == hollow {
            assert!(said.contains("\\\"/a\\\""), "it names the problem: {said}");
        }
        serving.close().await;
        let result = submit.result().map(|result| result.json().to_text());
        assert_eq!(result.as_deref(), outcome, "{shown}");
    }
    assert!(descriptions[nothing].contains("do not call"));
    assert!(!descriptions[SUBMITTED].contains("do not call"));
}
