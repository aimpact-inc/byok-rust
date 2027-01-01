//! Local stdio MCP server tests: tool execution, ToolGate denial, strict environment isolation,
//! prompt-cache digest stability (I12), session/task process-tree teardown, and hard-kill orphan
//! recovery across Unix and Windows.
//!
//! Harness-free so `current_exe()` doubles as a clean JSON-RPC stdio MCP server actor with zero
//! libtest output on stdout, and so the killed-device check runs before the test runner itself
//! opens `ProcessTrees` (which sets process-global `PR_SET_CHILD_SUBREAPER` on Linux).

#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_device::admission::TaskAdmission;
use byok_device::blobs::{BlobError, Download};
use byok_device::connection::{Introduction, Speaker};
use byok_device::executions::{Executions, NoTurn, Outbox, Outgoing, Turn, Unsealable};
use byok_device::gateway::{GatePermission, Gateway, Limits, McpObservations, Serving, StdioSpec};
use byok_device::home::DeviceRoot;
use byok_device::identity::Secrets;
use byok_device::mailbox::Connection;
use byok_device::profiles::{Profiles, ProjectionError, Receipts};
use byok_device::providers::Providers;
use byok_device::runtimes::{Candidate, Runtimes, Scan};
use byok_device::tasks::TaskOutbox;
use byok_device::toolsets::{BadToolset, StdioToolset, Toolsets};
use byok_device::workspaces::AgentWorkspaces;
use byok_kernel::device::{Execution, Message, Offer, Verdict as KernelVerdict};
use byok_kernel::{AgentId, ApprovalId, AttemptId, Executor, MessageId};
use byok_platform::key_store::KeyStoreError;
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{
    Control, ControlError, Descriptor, Event, Found, Launch, OpenError, Runtime, Session,
    SessionRef, StillRunning, ToolCall, ToolGate, TurnEnd, UserInput, Verdict,
};
use byok_store::{Journal, SqliteJournal, SqliteMailbox, SqliteProfileStore};
use byok_wire::v9::common::{BlobRef, ClientVersion, ToolsetId};
use byok_wire::v9::http::HomeProjectionCompletion;
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, BufRead as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::sync::{mpsc, watch};
use tokio::time::{sleep, timeout};

const ROLE_ENV: &str = "BYOK_STDIO_MCP_ROLE";
const STAGE_ENV: &str = "BYOK_STDIO_MCP_STAGE";
const ROOT_ENV: &str = "BYOK_STDIO_MCP_ROOT";
const EXTRA_TOOL_ENV: &str = "BYOK_STDIO_MCP_EXTRA_TOOL";
const BAD_PROTO_ENV: &str = "BYOK_STDIO_MCP_BAD_PROTO";
const DECLARED_ENV: &str = "BYOK_DECLARED_TOKEN";
const CF_ENCODING_ENV: &str = "__CF_USER_TEXT_ENCODING";
const SENTINEL_MODE_ENV: &str = "BYOK_STDIO_MCP_CF_SENTINEL";
const PARENT_SENTINEL: &str = "parent-sentinel-must-not-leak";
const SOON: Duration = Duration::from_secs(30);

fn main() -> ExitCode {
    if let Some(role) = std::env::var_os(ROLE_ENV) {
        return run_actor(&role.to_string_lossy());
    }
    if let Some(sentinel) = std::env::var_os(SENTINEL_MODE_ENV) {
        verify_cf_encoding_not_inherited(&sentinel.to_string_lossy());
        return ExitCode::SUCCESS;
    }
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--ignored") {
        return ExitCode::SUCCESS;
    }
    let checks: Vec<(&str, fn())> = vec![
        // Must run FIRST before this process opens ProcessTrees (Linux PR_SET_CHILD_SUBREAPER).
        (
            "stdio_mcp_server_and_descendants_end_after_device_is_killed",
            test_killed_device_cleans_stdio_mcp_tree,
        ),
        (
            "gateway_stdio_server_runs_tools_enforces_gate_isolates_env_and_ends_tree",
            test_gateway_stdio_direct,
        ),
        (
            "execution_with_stdio_toolset_enforces_gate_isolates_env_checks_i12_and_ends_tree",
            || {
                let (_temp, root, stage) = storage();
                test_execution_with_stdio_toolset(root, stage, Scenario::Normal);
            },
        ),
        #[cfg(unix)]
        (
            "unproven_stdio_tree_holds_its_attempt_until_recovery",
            || {
                let (_temp, root, stage) = storage();
                let status = Command::new(std::env::current_exe().unwrap())
                    .env(ROLE_ENV, "unproven_device")
                    .env(ROOT_ENV, &root)
                    .env(STAGE_ENV, &stage)
                    .status()
                    .unwrap();
                assert!(status.success());
                test_execution_with_stdio_toolset(root, stage, Scenario::Recover);
            },
        ),
    ];
    if args.iter().any(|arg| arg == "--list") {
        for (name, _) in &checks {
            println!("{name}: test");
        }
        return ExitCode::SUCCESS;
    }
    let filters: Vec<&str> = args
        .iter()
        .filter(|arg| !arg.starts_with('-'))
        .map(String::as_str)
        .collect();
    for (name, check) in checks {
        if !filters.is_empty() && !filters.iter().any(|word| name.contains(word)) {
            continue;
        }
        println!("test {name} ...");
        check();
        println!("test {name} ... ok");
    }
    ExitCode::SUCCESS
}

// --- Actors (stdio MCP server, stubborn grandchild, killed device) ------------------------------

fn run_actor(role: &str) -> ExitCode {
    let stage = PathBuf::from(std::env::var_os(STAGE_ENV).unwrap());
    match role {
        "grandchild" => {
            appear(&stage, "grandchild");
            loop {
                std::thread::sleep(Duration::from_secs(60));
            }
        }
        "server" => run_stdio_mcp_server(&stage),
        "unproven_device" => {
            let root = PathBuf::from(std::env::var_os(ROOT_ENV).unwrap());
            test_execution_with_stdio_toolset(root, stage, Scenario::Fault);
            ExitCode::SUCCESS
        }
        "killed_device" => {
            let root = PathBuf::from(std::env::var_os(ROOT_ENV).unwrap());
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(run_killed_device(&root, &stage));
            ExitCode::SUCCESS
        }
        other => panic!("unknown actor role `{other}`"),
    }
}

fn appear(stage: &Path, name: &str) {
    let lock = File::create(stage.join(format!("{name}.lock"))).unwrap();
    lock.lock().unwrap();
    std::mem::forget(lock);
    let next = stage.join(format!("{name}.next"));
    fs::write(&next, std::process::id().to_string()).unwrap();
    fs::rename(&next, stage.join(format!("{name}.up"))).unwrap();
}

fn is_up(stage: &Path, name: &str) -> bool {
    stage.join(format!("{name}.up")).exists()
}

fn pid_of(stage: &Path, name: &str) -> u32 {
    fs::read_to_string(stage.join(format!("{name}.up")))
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

fn is_dead(stage: &Path, name: &str) -> bool {
    is_up(stage, name)
        && File::open(stage.join(format!("{name}.lock")))
            .unwrap()
            .try_lock()
            .is_ok()
}

fn until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + SOON;
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn until_recorded(root: &Path, stage: &Path, names: &[&str]) {
    if cfg!(windows) {
        return;
    }
    let processes = root.join("processes");
    for name in names {
        let needle = format!("seen {} ", pid_of(stage, name));
        until(&format!("{name} to be recorded in processes"), || {
            fs::read_dir(&processes).is_ok_and(|entries| {
                entries.flatten().any(|entry| {
                    let path = entry.path();
                    path.extension() == Some("tree".as_ref())
                        && fs::read_to_string(&path)
                            .is_ok_and(|text| text.lines().any(|line| line.starts_with(&needle)))
                })
            })
        });
    }
}

fn run_stdio_mcp_server(stage: &Path) -> ExitCode {
    appear(stage, "server");
    let bad_proto = std::env::var_os(BAD_PROTO_ENV).is_some();
    let extra_tool = std::env::var_os(EXTRA_TOOL_ENV).is_some();
    let stdin = io::stdin();
    let mut stdout = io::stdout().lock();

    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        if line.trim().is_empty() {
            continue;
        }
        let Ok(msg): Result<Value, _> = serde_json::from_str(&line) else {
            continue;
        };
        let method = msg
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let id = msg.get("id");
        if id.is_none() {
            if method == "notifications/cancelled" {
                let _ = fs::write(stage.join("slow.cancelled"), "cancelled");
            }
            continue;
        }
        let id = id.unwrap();
        let reply = match method {
            "initialize" => {
                let version = if bad_proto {
                    "1999-01-01"
                } else {
                    "2025-06-18"
                };
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": version,
                        "capabilities": { "tools": {} },
                        "serverInfo": { "name": "test-stdio-mcp", "version": "1.0.0" }
                    }
                })
            }
            "tools/list" => {
                let cursor = msg
                    .get("params")
                    .and_then(|p| p.get("cursor"))
                    .and_then(Value::as_str);
                match cursor {
                    None => {
                        // Deliberately unsorted across two pages to prove deterministic I12 sorting.
                        let tools = json!([
                            {
                                "name": "z_env",
                                "description": "Returns child process environment variables",
                                "inputSchema": { "type": "object", "properties": {} },
                                "annotations": { "readOnlyHint": true }
                            },
                            {
                                "name": "spawn_child",
                                "description": "Spawns a stubborn grandchild process",
                                "inputSchema": { "type": "object", "properties": {} },
                                "annotations": { "readOnlyHint": false }
                            },
                            {
                                "name": "a_echo",
                                "description": "Echoes input and marks execution on disk",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": { "msg": { "type": "string" } }
                                },
                                "annotations": { "readOnlyHint": true }
                            }
                        ]);
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "tools": tools, "nextCursor": "page-2" }
                        })
                    }
                    Some("page-2") => {
                        let mut tools = vec![
                            json!({
                                "name": "slow",
                                "description": "Waits until cancelled",
                                "inputSchema": { "type": "object", "properties": {} },
                                "annotations": { "readOnlyHint": false }
                            }),
                            json!({
                                "name": "fail",
                                "description": "Returns an MCP tool error",
                                "inputSchema": { "type": "object", "properties": {} },
                                "annotations": { "readOnlyHint": false }
                            }),
                        ];
                        if extra_tool {
                            tools.push(json!({
                                "name": "bonus",
                                "description": "Extra tool for digest mismatch test",
                                "inputSchema": { "type": "object", "properties": {} },
                                "annotations": { "readOnlyHint": true }
                            }));
                        }
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "tools": tools }
                        })
                    }
                    Some(_) => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32602, "message": "unknown cursor" }
                    }),
                }
            }
            "tools/call" => {
                let params = msg.get("params").cloned().unwrap_or(Value::Null);
                let tool = params
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let args = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                match tool {
                    "a_echo" => {
                        let marker = stage.join("called.txt");
                        let prior = fs::read_to_string(&marker).unwrap_or_default();
                        fs::write(&marker, format!("{prior}call\n")).unwrap();
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": args.to_string() }],
                                "structuredContent": {"rows": [42]},
                                "isError": false
                            }
                        })
                    }
                    "z_env" => {
                        let env: BTreeMap<String, String> = std::env::vars().collect();
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{
                                    "type": "text",
                                    "text": serde_json::to_string(&env).unwrap()
                                }],
                                "isError": false
                            }
                        })
                    }
                    "spawn_child" => {
                        let exe = std::env::current_exe().unwrap();
                        let child = Command::new(exe)
                            .env_clear()
                            .env(ROLE_ENV, "grandchild")
                            .env(STAGE_ENV, stage)
                            .stdin(Stdio::null())
                            .stdout(Stdio::null())
                            .stderr(Stdio::null())
                            .spawn()
                            .unwrap();
                        std::mem::forget(child);
                        until("grandchild to start", || is_up(stage, "grandchild"));
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": "spawned" }],
                                "isError": false
                            }
                        })
                    }
                    "slow" => {
                        let _ = fs::write(stage.join("slow.started"), "started");
                        // Intentionally never answers so notifications/cancelled can be observed.
                        continue;
                    }
                    "fail" => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": "boom" }],
                            "isError": true
                        }
                    }),
                    _ => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32602, "message": "unknown tool" }
                    }),
                }
            }
            _ => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": "method not found" }
            }),
        };
        if writeln!(stdout, "{reply}").is_err() || stdout.flush().is_err() {
            break;
        }
    }
    ExitCode::SUCCESS
}

async fn run_killed_device(root: &Path, stage: &Path) {
    let homes = DeviceRoot::open(root).unwrap().recover().await;
    let gateway = Gateway::open_in(&homes, Limits::default()).await.unwrap();
    let gate = Arc::new(AllowAllGate);
    let (_holder, permission) = GatePermission::new(gate);
    let spec = stdio_spec("local", stage, false, false);
    let serving = gateway
        .serve_stdio(spec, Arc::new(permission), false)
        .await
        .unwrap();
    let agent = AgentClient::connect(&serving).await;
    let (text, failed) = agent.call(1, "spawn_child", json!({})).await;
    assert_eq!((text.as_str(), failed), ("spawned", false));
    fs::write(stage.join("device.ready"), "ready").unwrap();
    // Stay alive with the stdio MCP server and stubborn grandchild running until SIGKILLed.
    std::future::pending::<()>().await;
}

// --- Helpers ------------------------------------------------------------------------------------

fn storage() -> (TempDir, PathBuf, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let base = base.to_str().unwrap();
    let base = Path::new(base.strip_prefix(r"\\?\").unwrap_or(base));
    let root = base.join("root");
    let stage = base.join("stage");
    fs::create_dir_all(&stage).unwrap();
    (temp, root, stage)
}

fn declared_env(stage: &Path, extra_tool: bool, bad_proto: bool) -> BTreeMap<OsString, OsString> {
    let mut env = BTreeMap::from([
        (OsString::from(ROLE_ENV), OsString::from("server")),
        (OsString::from(STAGE_ENV), stage.as_os_str().to_owned()),
        (OsString::from(DECLARED_ENV), OsString::from("visible-only")),
    ]);
    if extra_tool {
        env.insert(OsString::from(EXTRA_TOOL_ENV), OsString::from("1"));
    }
    if bad_proto {
        env.insert(OsString::from(BAD_PROTO_ENV), OsString::from("1"));
    }
    env
}

fn stdio_spec(name: &str, stage: &Path, extra_tool: bool, bad_proto: bool) -> StdioSpec {
    StdioSpec {
        name: name.to_owned(),
        program: std::env::current_exe().unwrap(),
        args: Vec::new(),
        env: declared_env(stage, extra_tool, bad_proto),
        cwd: stage.to_path_buf(),
    }
}

fn cf_encoding_sentinel() -> String {
    #[cfg(target_os = "macos")]
    {
        let output = Command::new("/usr/bin/id").arg("-u").output().unwrap();
        assert!(
            output.status.success(),
            "/usr/bin/id -u failed: {}",
            output.status
        );
        let uid: u32 = String::from_utf8(output.stdout)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // __CFInitialize overwrites non-matching UIDs even when already set; a matching UID
        // preserves the sentinel verbatim so the test fails if env_clear() stops scrubbing it.
        format!("0x{uid:X}:0x7F:0x7F")
    }
    #[cfg(not(target_os = "macos"))]
    {
        PARENT_SENTINEL.to_owned()
    }
}

// On macOS, when this test binary links CoreFoundation (e.g. via unified workspace features such
// as tokio-postgres -> whoami -> objc2-system-configuration, or Security.framework), dyld's
// `__CFInitialize` runs before `fn main()` and synthesizes `__CF_USER_TEXT_ENCODING=0x<uid>:...`
// even after `ProcessTrees::start` calls `.env_clear()`. Remove it only on macOS and only after
// verifying it looks freshly synthesized rather than inherited from the parent.
fn scrub_macos_cf_encoding(child_env: &mut BTreeMap<String, String>) {
    #[cfg(target_os = "macos")]
    if let Some(value) = child_env.remove(CF_ENCODING_ENV) {
        assert_ne!(
            value, PARENT_SENTINEL,
            "{CF_ENCODING_ENV} leaked from parent environment"
        );
        assert!(
            value.starts_with("0x") && value.contains(':'),
            "unexpected {CF_ENCODING_ENV} value: {value:?}"
        );
    }
    #[cfg(not(target_os = "macos"))]
    let _ = child_env;
}

fn assert_isolated_child_env(mut child_env: BTreeMap<String, String>) {
    scrub_macos_cf_encoding(&mut child_env);
    let expected_keys: Vec<&str> = vec![DECLARED_ENV, ROLE_ENV, STAGE_ENV];
    let actual_keys: Vec<&str> = child_env.keys().map(String::as_str).collect();
    assert_eq!(
        actual_keys, expected_keys,
        "unexpected env leaked: {child_env:?}"
    );
    assert_eq!(child_env[DECLARED_ENV], "visible-only");
}

fn verify_cf_encoding_not_inherited(sentinel: &str) {
    assert_eq!(
        std::env::var(CF_ENCODING_ENV).unwrap(),
        sentinel,
        "sentinel parent did not preserve {CF_ENCODING_ENV}"
    );
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let (_temp, root, stage) = storage();
        let homes = DeviceRoot::open(&root).unwrap().recover().await;
        let gateway = Gateway::open_in(&homes, Limits::default()).await.unwrap();
        let (_holder, permission) = GatePermission::new(Arc::new(AllowAllGate));
        let serving = gateway
            .serve_stdio(
                stdio_spec("sentinel", &stage, false, false),
                Arc::new(permission),
                false,
            )
            .await
            .unwrap();
        let agent = AgentClient::connect(&serving).await;
        let (env_text, failed) = agent.call(1, "z_env", json!({})).await;
        assert!(!failed, "{env_text}");
        let child_env: BTreeMap<String, String> = serde_json::from_str(&env_text).unwrap();
        assert_ne!(
            child_env.get(CF_ENCODING_ENV).map(String::as_str),
            Some(sentinel),
            "{CF_ENCODING_ENV} leaked across execve: {child_env:?}"
        );
        assert_isolated_child_env(child_env);
        serving.close().await;
    });
}

#[derive(Debug)]
struct AllowAllGate;

#[async_trait]
impl ToolGate for AllowAllGate {
    async fn authorize(&self, _: &ToolCall) -> Verdict {
        Verdict::Allow
    }
}

#[derive(Debug, Default)]
struct ControlledGate {
    denied: Mutex<HashSet<String>>,
    seen: Mutex<Vec<ToolCall>>,
}

impl ControlledGate {
    fn deny(&self, name: &str) {
        self.denied.lock().unwrap().insert(name.to_owned());
    }

    fn allow(&self, name: &str) {
        self.denied.lock().unwrap().remove(name);
    }
}

#[async_trait]
impl ToolGate for ControlledGate {
    async fn authorize(&self, call: &ToolCall) -> Verdict {
        self.seen.lock().unwrap().push(call.clone());
        if self.denied.lock().unwrap().contains(&call.name) {
            Verdict::Deny {
                reason: "blocked by gate".into(),
            }
        } else {
            Verdict::Allow
        }
    }
}

#[derive(Clone)]
struct AgentClient {
    url: String,
    session: String,
}

impl AgentClient {
    async fn connect(serving: &Serving) -> Self {
        let url = serving.address().url.clone();
        let client = Client::builder().no_proxy().build().unwrap();
        let hello = json!({
            "jsonrpc": "2.0",
            "id": 0,
            "method": "initialize",
            "params": { "protocolVersion": "2025-06-18" }
        });
        let response = client
            .request(Method::POST, &url)
            .timeout(SOON)
            .body(hello.to_string())
            .send()
            .await
            .unwrap();
        let session = response.headers()["mcp-session-id"]
            .to_str()
            .unwrap()
            .to_owned();
        Self { url, session }
    }

    async fn ask(&self, id: u64, method: &str, params: Value) -> (StatusCode, String) {
        let client = Client::builder().no_proxy().build().unwrap();
        let body = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        });
        let response = client
            .post(&self.url)
            .timeout(SOON)
            .header("mcp-session-id", &self.session)
            .body(body.to_string())
            .send()
            .await
            .unwrap();
        (response.status(), response.text().await.unwrap())
    }

    async fn call(&self, id: u64, tool: &str, arguments: Value) -> (String, bool) {
        let (status, body) = self
            .ask(
                id,
                "tools/call",
                json!({ "name": tool, "arguments": arguments }),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        let parsed: Value = serde_json::from_str(&body).unwrap();
        let result = &parsed["result"];
        let text = result["content"][0]["text"].as_str().unwrap().to_owned();
        (text, result["isError"].as_bool().unwrap())
    }

    async fn cancel(&self, id: u64) {
        let client = Client::builder().no_proxy().build().unwrap();
        let body = json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": id }
        });
        let response = client
            .post(&self.url)
            .timeout(SOON)
            .header("mcp-session-id", &self.session)
            .body(body.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
    }
}

// --- Test 1: Hard-killed device reaps stdio MCP server and stubborn descendants -----------------

fn test_killed_device_cleans_stdio_mcp_tree() {
    let (_temp, root, stage) = storage();
    let mut device = Command::new(std::env::current_exe().unwrap())
        .env(ROLE_ENV, "killed_device")
        .env(ROOT_ENV, &root)
        .env(STAGE_ENV, &stage)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();

    until("killed_device ready", || {
        assert!(device.try_wait().unwrap().is_none(), "device exited early");
        stage.join("device.ready").exists()
    });
    assert!(!is_dead(&stage, "server"), "server should still be alive");
    assert!(
        !is_dead(&stage, "grandchild"),
        "grandchild should still be alive"
    );
    until_recorded(&root, &stage, &["server", "grandchild"]);

    // Hard-kill the device process (SIGKILL on Unix, TerminateProcess on Windows).
    device.kill().unwrap();
    let _ = device.wait().unwrap();

    // Recovering the device root on restart must terminate every orphan stdio MCP process tree.
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _homes = rt.block_on(async {
        timeout(SOON, DeviceRoot::open(&root).unwrap().recover())
            .await
            .unwrap()
    });
    if cfg!(windows) {
        until("windows job processes to exit", || {
            is_dead(&stage, "server") && is_dead(&stage, "grandchild")
        });
    }
    assert!(is_dead(&stage, "server"), "stdio MCP server survived kill");
    assert!(
        is_dead(&stage, "grandchild"),
        "grandchild of stdio MCP server survived kill"
    );
    let remaining: Vec<_> = fs::read_dir(root.join("processes"))
        .unwrap()
        .flatten()
        .collect();
    assert!(
        remaining.is_empty(),
        "lingering process records: {remaining:?}"
    );
}

// --- Test 2: Direct gateway serve_stdio (tools, ToolGate, env isolation, read-only, close) ------

fn test_gateway_stdio_direct() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let (_temp, root, stage) = storage();
        let homes = DeviceRoot::open(&root).unwrap().recover().await;
        let gateway = Gateway::open_in(&homes, Limits::default()).await.unwrap();

        let gate = Arc::new(ControlledGate::default());
        gate.deny("mcp__local__a_echo");
        let (_holder, permission) = GatePermission::new(gate.clone());

        let serving = gateway
            .serve_stdio(
                stdio_spec("local", &stage, false, false),
                Arc::new(permission),
                false,
            )
            .await
            .unwrap();
        let digest_first = serving.digest().clone();
        let agent = AgentClient::connect(&serving).await;

        // 1. Paginated tools/list is deterministically sorted by tool name (I12).
        let (status, list_body) = agent.ask(1, "tools/list", json!({})).await;
        assert_eq!(status, StatusCode::OK);
        let parsed: Value = serde_json::from_str(&list_body).unwrap();
        let names: Vec<&str> = parsed["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["a_echo", "fail", "slow", "spawn_child", "z_env"]);

        // 2. Strict env isolation: ONLY declared env vars reach the stdio MCP server.
        assert!(
            std::env::var_os("PATH").is_some(),
            "parent test process should have ambient PATH"
        );
        let (env_text, failed) = agent.call(2, "z_env", json!({})).await;
        assert!(!failed, "{env_text}");
        let child_env: BTreeMap<String, String> = serde_json::from_str(&env_text).unwrap();
        assert_eq!(child_env[ROLE_ENV], "server");
        assert_eq!(child_env[STAGE_ENV], stage.to_str().unwrap());
        assert_isolated_child_env(child_env);
        let sentinel = cf_encoding_sentinel();
        let status = Command::new(std::env::current_exe().unwrap())
            .env(CF_ENCODING_ENV, &sentinel)
            .env(SENTINEL_MODE_ENV, &sentinel)
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .status()
            .unwrap();
        assert!(
            status.success(),
            "cf encoding sentinel child failed: {status}"
        );

        // 3. ToolGate refusal blocks execution before reaching the stdio MCP server.
        let (denied_text, failed) = agent.call(3, "a_echo", json!({ "msg": "nope" })).await;
        assert!(failed);
        assert_eq!(denied_text, "not permitted: blocked by gate");
        assert!(
            !stage.join("called.txt").exists(),
            "denied tool must not execute on stdio MCP server"
        );

        // 4. Once allowed, ToolGate lets execution proceed.
        gate.allow("mcp__local__a_echo");
        let (echo_text, failed) = agent.call(4, "a_echo", json!({ "msg": "hi" })).await;
        assert!(!failed);
        assert_eq!(echo_text, r#"{"msg":"hi"}"#);
        assert!(stage.join("called.txt").exists());

        // 5. MCP isError propagates cleanly without killing the session.
        let (err_text, failed) = agent.call(5, "fail", json!({})).await;
        assert!(failed);
        assert_eq!(err_text, "boom");

        // 6. Cancellation forwards notifications/cancelled to the stdio MCP server.
        let slow_agent = agent.clone();
        let slow = tokio::spawn(async move {
            slow_agent
                .ask(6, "tools/call", json!({ "name": "slow", "arguments": {} }))
                .await
        });
        until("slow started", || stage.join("slow.started").exists());
        agent.cancel(6).await;
        let (cancel_status, _) = timeout(SOON, slow).await.unwrap().unwrap();
        assert_eq!(cancel_status, StatusCode::ACCEPTED);
        until("notifications/cancelled received", || {
            stage.join("slow.cancelled").exists()
        });

        // 7. Spawning a stubborn grandchild and closing the session proves the entire tree ended.
        let (spawned, failed) = agent.call(7, "spawn_child", json!({})).await;
        assert_eq!((spawned.as_str(), failed), ("spawned", false));
        assert!(!is_dead(&stage, "server"));
        assert!(!is_dead(&stage, "grandchild"));

        timeout(SOON, serving.close()).await.unwrap();
        assert!(is_dead(&stage, "server"), "server still alive after close");
        assert!(
            is_dead(&stage, "grandchild"),
            "grandchild still alive after close"
        );

        // 8. Second launch produces byte-identical digest (I12), and read_only filters write tools.
        let stage2 = stage.join("second");
        fs::create_dir_all(&stage2).unwrap();
        let (_h2, p2) = GatePermission::new(Arc::new(AllowAllGate));
        let serving2 = gateway
            .serve_stdio(
                stdio_spec("local", &stage2, false, false),
                Arc::new(p2),
                false,
            )
            .await
            .unwrap();
        assert_eq!(serving2.digest(), &digest_first);
        serving2.close().await;

        let stage_ro = stage.join("readonly");
        fs::create_dir_all(&stage_ro).unwrap();
        let (_h3, p3) = GatePermission::new(Arc::new(AllowAllGate));
        let serving_ro = gateway
            .serve_stdio(
                stdio_spec("local", &stage_ro, false, false),
                Arc::new(p3),
                true,
            )
            .await
            .unwrap();
        let ro_agent = AgentClient::connect(&serving_ro).await;
        let (_, ro_list) = ro_agent.ask(1, "tools/list", json!({})).await;
        let ro_parsed: Value = serde_json::from_str(&ro_list).unwrap();
        let ro_names: Vec<&str> = ro_parsed["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(ro_names, ["a_echo", "z_env"]);
        let (_, refused) = ro_agent
            .ask(
                2,
                "tools/call",
                json!({ "name": "spawn_child", "arguments": {} }),
            )
            .await;
        assert!(refused.contains("there is no such tool"), "{refused}");
        serving_ro.close().await;

        // 9. Handshake failure terminates the child cleanly and leaves zero orphan records.
        let stage_bad = stage.join("bad");
        fs::create_dir_all(&stage_bad).unwrap();
        let (_h4, p4) = GatePermission::new(Arc::new(AllowAllGate));
        let err = gateway
            .serve_stdio(
                stdio_spec("local", &stage_bad, false, true),
                Arc::new(p4),
                false,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("unsupported protocolVersion"),
            "{err}"
        );
        assert!(
            is_dead(&stage_bad, "server"),
            "failed handshake leaked stdio MCP process"
        );
        let remaining: Vec<_> = fs::read_dir(root.join("processes"))
            .unwrap()
            .flatten()
            .collect();
        assert!(
            remaining.is_empty(),
            "lingering process records: {remaining:?}"
        );
    });
}

// --- Test 3: Full Executions + TaskAdmission + Toolsets::stdio end-to-end -----------------------

struct NoSecrets;

impl Secrets for NoSecrets {
    fn read(&self, _: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(None)
    }
    fn write(&self, _: &str, _: &[u8]) -> Result<(), KeyStoreError> {
        Ok(())
    }
    fn delete(&self, _: &str) -> Result<(), KeyStoreError> {
        Ok(())
    }
}

#[derive(Debug)]
struct NoBlobs;

#[async_trait]
impl Download for NoBlobs {
    async fn fetch(&self, _: &BlobRef, _: usize) -> Result<Vec<u8>, BlobError> {
        Err(BlobError::Missing)
    }
}

struct NoReceipts;

#[async_trait]
impl Receipts for NoReceipts {
    async fn complete(&self, _: &HomeProjectionCompletion) -> Result<(), ProjectionError> {
        Ok(())
    }
}

struct RecordingOutbox {
    events: mpsc::UnboundedSender<(AttemptId, Message, Option<String>)>,
    approvals: mpsc::UnboundedSender<(AttemptId, ApprovalId, ToolCall)>,
}

impl Outbox for RecordingOutbox {
    fn encode(
        &self,
        _: &Execution,
        _: &str,
        turn: Option<&Turn>,
        no_turn: Option<&NoTurn>,
        _: Option<&str>,
    ) -> Result<String, Unsealable> {
        if let Some(turn) = turn {
            Ok(turn.text.clone())
        } else if let Some(NoTurn::Declined(refusal)) = no_turn {
            let code = refusal.code.as_ref().map(|c| c.as_str()).unwrap_or("none");
            Ok(format!("declined:{code}:{}", refusal.reason))
        } else {
            Ok("no_turn".into())
        }
    }

    fn encode_closed(&self, _: &Execution, _: &str) -> String {
        "closed".into()
    }

    fn ask(
        &self,
        attempt: &AttemptId,
        _: &str,
        approval: ApprovalId,
        call: ToolCall,
    ) -> Result<(), Unsealable> {
        let _ = self.approvals.send((attempt.clone(), approval, call));
        Ok(())
    }

    fn encode_message(
        &self,
        _: &AttemptId,
        _: &str,
        _: &SessionRef,
        _: &MessageId,
        _: &str,
    ) -> Option<String> {
        None
    }

    fn send(&self, attempt: &AttemptId, outgoing: Outgoing) {
        if let Outgoing::Execution { message, bytes, .. } = outgoing {
            let _ = self.events.send((attempt.clone(), message, bytes));
        }
    }
}

/// Test runtime that calls the first MCP server URL over HTTP, optionally checking `launch.tool_gate`
/// first (just like built-in Pi does when `host_approves` is enabled).
#[derive(Debug)]
struct McpCallingRuntime {
    descriptor: Descriptor,
    session_ref: String,
}

#[derive(Debug)]
struct McpCallingControl {
    session_ref: String,
    server_url: String,
    server_name: String,
    tool_gate: Option<Arc<dyn ToolGate>>,
    events: Mutex<Option<mpsc::Sender<Event>>>,
}

#[async_trait]
impl Runtime for McpCallingRuntime {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, _: Launch) -> Result<Found, OpenError> {
        Ok(Found {
            executable: "/test-runtime".into(),
            version: None,
        })
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let server = launch.mcp_servers[0].clone();
        let (tx, events) = mpsc::channel(8);
        let control = Arc::new(McpCallingControl {
            session_ref: self.session_ref.clone(),
            server_url: server.url,
            server_name: server.name,
            tool_gate: launch.tool_gate,
            events: Mutex::new(Some(tx)),
        });
        Ok(Session { control, events })
    }
}

#[async_trait]
impl Control for McpCallingControl {
    fn session_ref(&self) -> SessionRef {
        SessionRef(self.session_ref.clone())
    }

    async fn prompt(&self, prompt: UserInput) -> Result<(), ControlError> {
        let tx = self.events.lock().unwrap().clone().unwrap();
        let url = self.server_url.clone();
        let server_name = self.server_name.clone();
        let tool_gate = self.tool_gate.clone();
        let calls: Vec<Value> = serde_json::from_str(&prompt.text).unwrap();
        tokio::spawn(async move {
            let client = Client::builder().no_proxy().build().unwrap();
            let init = json!({
                "jsonrpc": "2.0",
                "id": 0,
                "method": "initialize",
                "params": { "protocolVersion": "2025-06-18" }
            });
            let init_resp = client
                .post(&url)
                .timeout(SOON)
                .body(init.to_string())
                .send()
                .await
                .unwrap();
            let session = init_resp.headers()["mcp-session-id"]
                .to_str()
                .unwrap()
                .to_owned();

            let mut outputs = Vec::new();
            for (idx, call) in calls.into_iter().enumerate() {
                let tool = call["tool"].as_str().unwrap().to_owned();
                let args = call["arguments"].clone();
                if let Some(gate) = &tool_gate {
                    let verdict = gate
                        .authorize(&ToolCall {
                            name: format!("mcp__{server_name}__{tool}"),
                            arguments: args.to_string(),
                        })
                        .await;
                    if let Verdict::Deny { reason } = verdict {
                        outputs.push(
                            json!({ "text": format!("gate_denied:{reason}"), "isError": true }),
                        );
                        continue;
                    }
                }
                let req = json!({
                    "jsonrpc": "2.0",
                    "id": (idx as u64) + 1,
                    "method": "tools/call",
                    "params": { "name": tool, "arguments": args }
                });
                let resp = client
                    .post(&url)
                    .timeout(SOON)
                    .header("mcp-session-id", &session)
                    .body(req.to_string())
                    .send()
                    .await
                    .unwrap();
                let parsed: Value = serde_json::from_str(&resp.text().await.unwrap()).unwrap();
                let result = &parsed["result"];
                outputs.push(json!({
                    "text": result["content"][0]["text"].as_str().unwrap(),
                    "structured": result.get("structuredContent"),
                    "isError": result["isError"].as_bool().unwrap()
                }));
            }
            let _ = tx
                .send(Event::Text {
                    delta: serde_json::to_string(&outputs).unwrap(),
                })
                .await;
            let _ = tx.send(Event::TurnEnded(TurnEnd::Completed)).await;
        });
        Ok(())
    }

    async fn steer(&self, _: UserInput) -> Result<(), ControlError> {
        Err(ControlError::Unsupported)
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), StillRunning> {
        self.events.lock().unwrap().take();
        Ok(())
    }
}

fn offer_json(task_id: &str, mode: &str, instruction: &str) -> (Offer, String) {
    let session = if mode == "resume" {
        json!({ "mode": "resume", "sessionRef": "sess-stdio-1" })
    } else {
        json!({ "mode": "fresh" })
    };
    let envelope = json!({
        "v": 9,
        "id": "00000000-0000-4000-8000-000000000001",
        "ts": "2026-01-01T00:00:00Z",
        "type": "task.offer",
        "task_id": task_id,
        "seq": 1,
        "payload": {
            "instruction": instruction,
            "agentMemory": "none",
            "agentRef": { "agentId": "agent-1", "profileRevision": "1" },
            "session": session,
            "egressPolicy": {
                "policyRevision": "r",
                "activity": {
                    "delivery": "latest-value", "maxCoalesceMs": 1, "maxEventBytes": 1,
                },
                "reliable": {
                    "maxPendingEventsPerAgent": 1, "maxPendingBytesPerAgent": 1,
                    "maxPendingBytesPerTenant": 1,
                },
                "transfers": {
                    "workspace": "disabled", "transcript": "disabled", "artifact": "disabled",
                },
            },
            "requiredToolsets": ["local.mcp"],
            "target": { "lane": "auto" },
        },
    });
    let offer = Offer {
        attempt: AttemptId::new(task_id).unwrap(),
        agent: AgentId::new("agent-1").unwrap(),
        seals_input: false,
        seals_output: false,
    };
    (offer, envelope.to_string())
}

enum Scenario {
    Normal,
    Fault,
    #[cfg(unix)]
    Recover,
}

fn test_execution_with_stdio_toolset(root: PathBuf, stage: PathBuf, scenario: Scenario) {
    let fault = matches!(scenario, Scenario::Fault);
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let opened = DeviceRoot::open(&root).unwrap();
        let providers = Arc::new(Providers::open(&opened, Box::new(NoSecrets)).unwrap());
        let homes = opened.recover().await;

        // Validate BadToolset errors up front.
        let bad_rel = StdioToolset {
            id: ToolsetId::new("local.bad").unwrap(),
            server: "localbad".into(),
            program: PathBuf::from("relative/bin"),
            args: Vec::new(),
            env: BTreeMap::new(),
            cwd: None,
            gate: None,
        };
        assert!(matches!(
            Toolsets::stdio(&homes, vec![bad_rel]),
            Err(BadToolset::Absolute(_))
        ));
        let bad_reserved = StdioToolset {
            id: ToolsetId::new("local.reserved").unwrap(),
            server: "byokagentresult".into(),
            program: std::env::current_exe().unwrap(),
            args: Vec::new(),
            env: BTreeMap::new(),
            cwd: None,
            gate: None,
        };
        assert!(matches!(
            Toolsets::stdio(&homes, vec![bad_reserved]),
            Err(BadToolset::Server(_))
        ));

        let local_gate = Arc::new(ControlledGate::default());
        local_gate.deny("mcp__localmcp__a_echo");
        let toolsets = Toolsets::stdio(
            &homes,
            vec![StdioToolset {
                id: ToolsetId::new("local.mcp").unwrap(),
                server: "localmcp".into(),
                program: std::env::current_exe().unwrap(),
                args: Vec::new(),
                env: declared_env(&stage, false, false),
                cwd: None,
                gate: Some(local_gate.clone()),
            }],
        )
        .unwrap();

        let runtime = |id, tool_gate| Candidate {
            runtime: Arc::new(McpCallingRuntime {
                descriptor: Descriptor {
                    id,
                    mcp_servers: true,
                    resume: true,
                    tool_gate,
                    ..ScriptedRuntime::plain().descriptor().clone()
                },
                session_ref: "sess-stdio-1".into(),
            }),
            executable: None,
        };
        let make_runtimes = |providers: Arc<Providers>| {
            Runtimes::new(vec![runtime(Executor::new("pi").unwrap(), true)], providers)
        };

        // Introduction advertises configuredToolsets without claiming host-mcp-task-context.
        let intro = Introduction::of_tasks("1.0.0", Scan::default())
            .unwrap()
            .with_toolsets(&toolsets)
            .unwrap();
        assert!(intro.configured_toolsets.is_some());
        assert!(
            !intro
                .capabilities
                .iter()
                .any(|cap| cap == "host-mcp-task-context")
        );

        let mailbox_store = SqliteMailbox::open(&root.join("mailbox")).unwrap();
        let (post, _connection) = Connection::open(Arc::new(mailbox_store)).await.unwrap();
        let speaker = Speaker {
            device_id: "device-1".into(),
            client_version: Some(ClientVersion::new("1.0.0").unwrap()),
            ingress: watch::channel(None).1,
        };
        let profile_store = SqliteProfileStore::open(&root.join("profiles")).unwrap();
        let profiles = Arc::new(Profiles::new(Arc::new(profile_store), Arc::new(NoReceipts)));
        let task_outbox = Arc::new(TaskOutbox::new(post, speaker, None, profiles));
        // Deliberately inject an ambient agent secret into TaskAdmission.env to prove it does NOT
        // leak to the stdio MCP server.
        let agent_env = BTreeMap::from([(
            OsString::from("AGENT_ONLY_SECRET"),
            OsString::from("must-not-leak"),
        )]);
        let journal = Arc::new(SqliteJournal::open(&root.join("journal")).unwrap());

        // Task 1: calls z_env (verifying env isolation), a_echo (denied by ToolGate!), and spawn_child.
        {
            let admission = TaskAdmission::new(
                make_runtimes(providers),
                agent_env.clone(),
                false,
                Arc::new(NoBlobs),
                task_outbox.clone(),
            )
            .with_toolsets(toolsets);
            let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
            let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
            let (ap_tx, _ap_rx) = mpsc::unbounded_channel();
            let outbox = Arc::new(RecordingOutbox {
                events: ev_tx,
                approvals: ap_tx,
            });
            let restart = homes.restart_needed();
            let executions = Executions::open(homes, journal.clone(), workspaces, outbox)
                .await
                .unwrap();

            let prompt = json!([
                { "tool": "z_env", "arguments": {} },
                { "tool": "a_echo", "arguments": { "msg": "blocked" } },
                { "tool": "spawn_child", "arguments": {} }
            ])
            .to_string();
            let (offer1, content1) = offer_json("task-1", "fresh", &prompt);
            #[cfg(unix)]
            if matches!(scenario, Scenario::Recover) {
                // Recovery queues WorkerStopped asynchronously, without a resident worker.
                let entry = timeout(SOON, async {
                    loop {
                        let entry = journal.load(&offer1.attempt).await.unwrap().unwrap();
                        if entry.execution.has_ended() {
                            break entry;
                        }
                        sleep(Duration::from_millis(10)).await;
                    }
                }).await.unwrap();
                timeout(SOON, executions.stop()).await.unwrap();
                let report = fs::read_to_string(stage.join("report")).unwrap();
                assert_eq!(entry.report, Some(report));
                assert!(is_dead(&stage, "server") && is_dead(&stage, "grandchild"));
                return;
            }
            executions.offer(offer1.clone(), content1).await.unwrap();

            // Wait for Claim, accept it, then wait for Settle.
            let (id, msg, _) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
            assert_eq!(id, offer1.attempt);
            assert!(matches!(msg, Message::Claim { .. }), "{msg:?}");
            let records = root.join("processes");
            let saved = root.join("saved-processes");
            if fault {
                // Keep the registry unreadable through both OwnedTree::end and its Drop retry.
                fs::rename(&records, &saved).unwrap();
                fs::write(&records, []).unwrap();
            }
            executions.claim_accepted(&offer1.attempt);

            let report_text = loop {
                let (_, msg, bytes) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
                if let Message::Settle { .. } = msg {
                    break bytes.unwrap();
                }
            };
            let results: Vec<Value> = serde_json::from_str(&report_text).unwrap();
            // Verify strict env isolation (neither AGENT_ONLY_SECRET nor ambient PATH reached stdio server).
            let child_env: BTreeMap<String, String> =
                serde_json::from_str(results[0]["text"].as_str().unwrap()).unwrap();
            assert_isolated_child_env(child_env);
            // Verify ToolGate denied a_echo and it never ran on disk.
            assert_eq!(results[1]["isError"], true);
            assert_eq!(results[1]["text"], "not permitted: blocked by gate");
            assert!(!stage.join("called.txt").exists());
            // Verify spawn_child ran.
            assert_eq!(results[2]["text"], "spawned");
            assert_eq!(results[2]["isError"], false);

            // Complete the execution and stop; stdio MCP server & stubborn grandchild must both be dead!
            executions.report_answered(&offer1.attempt);
            timeout(SOON, executions.stop()).await.unwrap();
            if fault {
                assert!(restart.borrow().iter().any(|cause| matches!(cause,
                    byok_device::restart::RestartNeeded::ExecutionStuck {attempt, ..} if attempt == &offer1.attempt)));
                timeout(SOON, async {
                    loop {
                        let entry = journal.load(&offer1.attempt).await.unwrap().unwrap();
                        let byok_kernel::device::Phase::Ending(end) = entry.execution.phase() else {
                            panic!("workspace released without proof");
                        };
                        if end.open() == byok_kernel::device::Open::Worker {
                            break;
                        }
                        sleep(Duration::from_millis(10)).await;
                    }
                }).await.unwrap();
                fs::write(stage.join("report"), report_text).unwrap();
                fs::remove_file(&records).unwrap();
                fs::rename(&saved, &records).unwrap();
                return;
            }
        }
        assert!(is_dead(&stage, "server"), "task-1 stdio server survived");
        assert!(
            is_dead(&stage, "grandchild"),
            "task-1 stdio grandchild survived"
        );

        // Task 2: Reopen device root on the same journal and resume the session when the stdio MCP
        // server exposes a different tool list -> must decline BEFORE claim with
        // reader_session_unavailable (I12) and kill the child.
        let stage_drift = stage.join("drift");
        fs::create_dir_all(&stage_drift).unwrap();
        {
            let opened2 = DeviceRoot::open(&root).unwrap();
            let providers2 = Arc::new(Providers::open(&opened2, Box::new(NoSecrets)).unwrap());
            let homes2 = opened2.recover().await;
            let toolsets_drift = Toolsets::stdio(
                &homes2,
                vec![StdioToolset {
                    id: ToolsetId::new("local.mcp").unwrap(),
                    server: "localmcp".into(),
                    program: std::env::current_exe().unwrap(),
                    args: Vec::new(),
                    env: declared_env(&stage_drift, true, false),
                    cwd: None,
                    gate: None,
                }],
            )
            .unwrap();
            let admission_drift = TaskAdmission::new(
                make_runtimes(providers2),
                agent_env.clone(),
                false,
                Arc::new(NoBlobs),
                task_outbox.clone(),
            )
            .with_toolsets(toolsets_drift);
            let workspaces_drift =
                Arc::new(AgentWorkspaces::new(&homes2, Arc::new(admission_drift)));
            let (ev_tx2, mut ev_rx2) = mpsc::unbounded_channel();
            let (ap_tx2, _ap_rx2) = mpsc::unbounded_channel();
            let executions_drift = Executions::open(
                homes2,
                journal.clone(),
                workspaces_drift,
                Arc::new(RecordingOutbox {
                    events: ev_tx2,
                    approvals: ap_tx2,
                }),
            )
            .await
            .unwrap();
            let (offer2, content2) = offer_json("task-2", "resume", "[]");
            executions_drift
                .offer(offer2.clone(), content2)
                .await
                .unwrap();
            let (_, msg, bytes) = timeout(SOON, ev_rx2.recv()).await.unwrap().unwrap();
            assert!(matches!(msg, Message::Settle { .. }), "{msg:?}");
            let declined = bytes.unwrap();
            assert!(
                declined.starts_with("declined:reader_session_unavailable:"),
                "{declined}"
            );
            assert!(
                is_dead(&stage_drift, "server"),
                "declined resume leaked stdio MCP server process"
            );
            executions_drift.report_answered(&offer2.attempt);
            timeout(SOON, executions_drift.stop()).await.unwrap();
        }

        // Task 3: host_approves = true (Host-driven ToolGate via Executions) denies one call and
        // allows one call; denied call never executes on stdio MCP server.
        // A runtime without a gate that decides by its own rules gets the same answers for this server.
        for own_rules in [false, true] {
            let stage_host = stage.join(format!("host_gate_{own_rules}"));
            fs::create_dir_all(&stage_host).unwrap();
            let opened3 = DeviceRoot::open(&root).unwrap();
            let providers3 = Arc::new(Providers::open(&opened3, Box::new(NoSecrets)).unwrap());
            let homes3 = opened3.recover().await;
            let toolsets_host = Toolsets::stdio(
                &homes3,
                vec![StdioToolset {
                    id: ToolsetId::new("local.mcp").unwrap(),
                    server: "localmcp".into(),
                    program: std::env::current_exe().unwrap(),
                    args: Vec::new(),
                    env: declared_env(&stage_host, false, false),
                    cwd: None,
                    gate: None,
                }],
            )
            .unwrap();
            let runtimes_host = if own_rules {
                let id = Executor::new("cli").unwrap();
                let runtime = runtime(id.clone(), false);
                Runtimes::new(vec![runtime], providers3).with_own_rules([id].into())
            } else {
                make_runtimes(providers3)
            };
            let admission_host = TaskAdmission::new(
                runtimes_host,
                agent_env.clone(),
                true,
                Arc::new(NoBlobs),
                task_outbox.clone(),
            )
            .with_toolsets(toolsets_host);
            let workspaces_host = Arc::new(AgentWorkspaces::new(&homes3, Arc::new(admission_host)));
            let (ev_tx3, mut ev_rx3) = mpsc::unbounded_channel();
            let (ap_tx3, mut ap_rx3) = mpsc::unbounded_channel();
            let executions_host = Executions::open(
                homes3,
                journal.clone(),
                workspaces_host,
                Arc::new(RecordingOutbox {
                    events: ev_tx3,
                    approvals: ap_tx3,
                }),
            )
            .await
            .unwrap();
            let prompt3 = json!([
                { "tool": "a_echo", "arguments": { "msg": "denied-by-host" } },
                { "tool": "a_echo", "arguments": { "msg": "allowed-by-host" } },
                { "tool": "a_echo", "arguments": { "msg": "waiting" } }
            ])
            .to_string();
            let (offer3, mut content3) =
                offer_json(&format!("task-3-{own_rules}"), "fresh", &prompt3);
            if own_rules {
                let named = json!({
                    "lane": "harness", "harnessId": "cli", "selection": { "mode": "device-default" },
                });
                content3 = content3.replace(r#"{"lane":"auto"}"#, &named.to_string());
            }
            executions_host
                .offer(offer3.clone(), content3)
                .await
                .unwrap();
            let (_, claim, _) = timeout(SOON, ev_rx3.recv()).await.unwrap().unwrap();
            assert!(matches!(claim, Message::Claim { .. }), "{claim:?}");
            executions_host.claim_accepted(&offer3.attempt);

            // First call -> Host denies.
            let (ap_attempt, ap_id, call1) = timeout(SOON, ap_rx3.recv()).await.unwrap().unwrap();
            assert_eq!(ap_attempt, offer3.attempt);
            assert_eq!(call1.name, "mcp__localmcp__a_echo");
            executions_host
                .host_decided(
                    &offer3.attempt,
                    ap_id,
                    KernelVerdict::Deny {
                        reason: "host said no".into(),
                    },
                )
                .await
                .unwrap();

            // Second call -> Host allows.
            let (_, ap_id2, call2) = timeout(SOON, ap_rx3.recv()).await.unwrap().unwrap();
            assert_eq!(call2.name, "mcp__localmcp__a_echo");
            assert!(
                !stage_host.join("called.txt").exists(),
                "denied first call executed on stdio MCP server"
            );
            executions_host
                .host_decided(&offer3.attempt, ap_id2, KernelVerdict::Allow)
                .await
                .unwrap();

            // Keep the attempt open at a third approval to read the two completed calls.
            let (_, last, _) = timeout(SOON, ap_rx3.recv()).await.unwrap().unwrap();
            let Some(McpObservations::Active(calls)) =
                executions_host.mcp_observations(&offer3.attempt)
            else {
                panic!("missing attempt observations");
            };
            assert_eq!(calls.len(), 1);
            let call = &calls[0];
            assert_eq!(call.toolset_id.as_str(), "local.mcp");
            assert_eq!((&*call.server, &*call.tool), ("localmcp", "a_echo"));
            assert_eq!(call.arguments, r#"{"msg":"allowed-by-host"}"#);
            assert_eq!(
                call.answer.structured_content.as_ref().unwrap()["rows"],
                json!([42])
            );
            assert!(
                executions_host
                    .mcp_observations(&AttemptId::new("other").unwrap())
                    .is_none()
            );
            executions_host
                .host_decided(
                    &offer3.attempt,
                    last,
                    KernelVerdict::Deny {
                        reason: "done".into(),
                    },
                )
                .await
                .unwrap();
            let report3 = loop {
                let (_, msg, bytes) = timeout(SOON, ev_rx3.recv()).await.unwrap().unwrap();
                if let Message::Settle { .. } = msg {
                    break bytes.unwrap();
                }
            };
            let results3: Vec<Value> = serde_json::from_str(&report3).unwrap();
            let denied = if own_rules {
                "not permitted: host said no"
            } else {
                "gate_denied:host said no"
            };
            assert_eq!(results3[0]["text"], denied);
            assert_eq!(results3[1]["text"], r#"{"msg":"allowed-by-host"}"#);
            assert_eq!(results3[1]["isError"], false);
            assert_eq!(results3[1]["structured"], json!({"rows":[42]}));
            assert!(executions_host.mcp_observations(&offer3.attempt).is_none());
            assert_eq!(
                fs::read_to_string(stage_host.join("called.txt"))
                    .unwrap()
                    .lines()
                    .count(),
                1,
                "only the allowed call should have executed"
            );

            executions_host.report_answered(&offer3.attempt);
            timeout(SOON, executions_host.stop()).await.unwrap();
            assert!(
                is_dead(&stage_host, "server"),
                "task-3 stdio server survived"
            );
        }
        sleep(Duration::from_millis(20)).await;
    });
}
