//! Agent Plugins 1.1.0 integration tests (M4-12 + ADR-0013 rules 1–11).
//!
//! Exercises:
//! - Standard Agent Plugins 1.1.0 layout (`plugin.json`, optional `skills/<name>/SKILL.md`,
//!   optional `mcp.json`), rejecting missing/invalid `plugin.json` and custom byok-only manifests
//! - Preview -> copy -> digest-verify lifecycle, failing closed on source mutation between
//!   preview and install
//! - Post-install source isolation (editing or deleting the original folder leaves installed
//!   copies intact across task projections and restarts)
//! - Symlink rejection for links pointing outside the package (cross-platform via directory
//!   junctions on Windows and Unix symlinks)
//! - Unsupported diagnostics for `hooks.json`, `stdio`, and `sse` servers while remaining valid
//!   items install
//! - Rejection of fixed `headers` on plugin MCP servers without leaking secrets to diagnostics or
//!   disk (skipping `.byok-device.lock` for Windows safety)
//! - Per-item skip with diagnostics for invalid skills/servers and unprefixed name collisions
//!   against other plugins, user items, and product toolsets
//! - End-to-end `Executions` + `Toolsets::plugins` + `Gateway`: zero initial allowlist,
//!   unattended execution after allowlisting, read-only coordinator isolation (0 plugin tools even
//!   with `readOnlyHint: true`), live upgrade while a task is running, I12 resume refusal on
//!   toolset digest drift, and full cleanup of skills, remote servers, allowlist entries, and
//!   `KeyStore` secrets on removal

#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_device::admission::TaskAdmission;
use byok_device::blobs::{BlobError, Download};
use byok_device::connection::{Introduction, Speaker};
use byok_device::executions::{Executions, NoTurn, Outbox, Outgoing, Turn, Unsealable};
use byok_device::gateway::{
    ApprovalDecision, RemoteApprover, RemoteAuth, RemoteMcpStore, RemoteSecret, RemoteSecretChange,
    RemoteSpec, RemoteToolRequest,
};
use byok_device::home::DeviceRoot;
use byok_device::identity::Secrets;
use byok_device::mailbox::Connection;
use byok_device::plugins::{
    DiagnosticKind, MCP_SCHEMA_1_1_0, PLUGIN_SCHEMA_1_1_0, PluginError, Plugins,
};
use byok_device::profiles::{Profiles, ProjectionError, Receipts};
use byok_device::providers::Providers;
use byok_device::runtimes::{Candidate, Runtimes, Scan};
use byok_device::skills::Skills;
use byok_device::tasks::TaskOutbox;
use byok_device::toolsets::{BadToolset, RemoteToolset, Toolsets};
use byok_device::workspaces::AgentWorkspaces;
use byok_kernel::device::{Execution, Message, Offer};
use byok_kernel::{AgentId, ApprovalId, AttemptId, Executor, MessageId};
use byok_platform::directory::Directory;
use byok_platform::key_store::KeyStoreError;
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{
    Control, ControlError, Descriptor, Event, Found, Launch, OpenError, Runtime, Session,
    SessionRef, StillRunning, ToolCall, TurnEnd, UserInput,
};
use byok_store::{SqliteJournal, SqliteMailbox, SqliteProfileStore};
use byok_wire::v9::common::{BlobRef, ClientVersion, SkillId, ToolsetId};
use byok_wire::v9::http::HomeProjectionCompletion;
use http_body_util::{BodyExt as _, Full};
use hyper::body::{Bytes, Incoming};
use hyper::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::env;
use std::fs;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::timeout;

const SOON: Duration = Duration::from_secs(15);

// --- Platform-safe path & disk helpers ----------------------------------------------------------

fn temp_dir_full() -> (TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let canonical = dir.path().canonicalize().unwrap();
    let full = Directory::full_path(&canonical).unwrap();
    (dir, full)
}

fn temp_root() -> (TempDir, PathBuf) {
    let (dir, base) = temp_dir_full();
    (dir, base.join("root"))
}

fn assert_no_secret_on_disk(root: &Path, secret: &str) {
    fn walk(dir: &Path, secret: &str) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            // Windows holds an exclusive lock on `.byok-device.lock`; skip it during scans.
            if path.file_name().and_then(|n| n.to_str()) == Some(".byok-device.lock") {
                continue;
            }
            if path.is_dir() {
                walk(&path, secret);
            } else if path.is_file() {
                let bytes = fs::read(&path).unwrap();
                let text = String::from_utf8_lossy(&bytes);
                assert!(
                    !text.contains(secret),
                    "secret leaked into plaintext file {}",
                    path.display()
                );
            }
        }
    }
    walk(root, secret);
}

#[cfg(unix)]
fn link_dir(_base: &Path, target: &Path, link: &Path) {
    std::os::unix::fs::symlink(target, link).unwrap();
}

#[cfg(windows)]
fn link_dir(base: &Path, target: &Path, link: &Path) {
    // A junction needs no developer mode. Run mklink from the shared base with local names.
    let result = std::process::Command::new("cmd.exe")
        .args(["/d", "/c", "mklink", "/J"])
        .arg(
            link.strip_prefix(base)
                .unwrap()
                .components()
                .collect::<PathBuf>(),
        )
        .arg(
            target
                .strip_prefix(base)
                .unwrap()
                .components()
                .collect::<PathBuf>(),
        )
        .current_dir(base)
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
}

// --- In-memory KeyStore double ------------------------------------------------------------------

#[derive(Clone, Default)]
struct MemorySecrets {
    entries: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
}

impl MemorySecrets {
    fn snapshot(&self) -> BTreeMap<String, Vec<u8>> {
        self.entries.lock().unwrap().clone()
    }
}

impl Secrets for MemorySecrets {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(self.entries.lock().unwrap().get(name).cloned())
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        self.entries
            .lock()
            .unwrap()
            .insert(name.to_owned(), secret.to_vec());
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        self.entries.lock().unwrap().remove(name);
        Ok(())
    }

    fn file(&self) -> Option<&Path> {
        None
    }
}

// --- Plugin fixture builders --------------------------------------------------------------------

fn write_plugin_manifest(dir: &Path, name: &str, version: &str) {
    fs::create_dir_all(dir).unwrap();
    let manifest = json!({
        "$schema": PLUGIN_SCHEMA_1_1_0,
        "name": name,
        "version": version,
        "description": format!("Plugin {name} {version}"),
        "author": {
            "name": "Fixture Author",
            "url": "https://example.com/author"
        }
    });
    fs::write(
        dir.join("plugin.json"),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
}

fn write_skill(dir: &Path, id: &str, title: &str, body: &str) {
    let skill_dir = dir.join("skills").join(id);
    fs::create_dir_all(&skill_dir).unwrap();
    let content =
        format!("---\nname: {title}\ndescription: Skill {id}\nallowed-tools: Bash\n---\n{body}\n");
    fs::write(skill_dir.join("SKILL.md"), content).unwrap();
}

fn write_mcp_json(dir: &Path, servers: Value) {
    let doc = json!({
        "$schema": MCP_SCHEMA_1_1_0,
        "mcpServers": servers
    });
    fs::write(
        dir.join("mcp.json"),
        serde_json::to_vec_pretty(&doc).unwrap(),
    )
    .unwrap();
}

// --- Loopback Streamable HTTP Mock MCP Server ---------------------------------------------------

#[derive(Debug)]
struct MockState {
    expected_bearer: Option<String>,
    tools: Vec<Value>,
    tool_calls: Vec<(String, Value)>,
}

struct MockRemoteServer {
    addr: SocketAddr,
    state: Arc<Mutex<MockState>>,
    handle: JoinHandle<()>,
}

impl Drop for MockRemoteServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl MockRemoteServer {
    async fn start(expected_bearer: Option<String>, tools: Vec<Value>) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(MockState {
            expected_bearer,
            tools,
            tool_calls: Vec::new(),
        }));
        let task_state = state.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let state = task_state.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req| {
                        let state = state.clone();
                        async move { Ok::<_, Infallible>(handle_mock_http(state, req).await) }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self {
            addr,
            state,
            handle,
        }
    }

    fn url(&self) -> String {
        format!("http://{}/mcp", self.addr)
    }

    fn set_expected_bearer(&self, token: Option<String>) {
        self.state.lock().unwrap().expected_bearer = token;
    }

    fn tool_call_count(&self) -> usize {
        self.state.lock().unwrap().tool_calls.len()
    }
}

async fn handle_mock_http(
    state: Arc<Mutex<MockState>>,
    req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let method = req.method().clone();
    let auth_header = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    if method == Method::DELETE {
        return Response::builder()
            .status(StatusCode::NO_CONTENT)
            .body(Full::new(Bytes::new()))
            .unwrap();
    }
    {
        let guard = state.lock().unwrap();
        if let Some(expected) = &guard.expected_bearer {
            let want = format!("Bearer {expected}");
            if auth_header.as_deref() != Some(want.as_str()) {
                return Response::builder()
                    .status(StatusCode::UNAUTHORIZED)
                    .body(Full::new(Bytes::from("unauthorized")))
                    .unwrap();
            }
        }
    }
    let body = req.into_body().collect().await.unwrap().to_bytes();
    let msg: Value = serde_json::from_slice(&body).unwrap();
    let rpc_method = msg["method"].as_str().unwrap_or("");
    let id = msg.get("id").cloned();
    if id.is_none() {
        return Response::builder()
            .status(StatusCode::ACCEPTED)
            .body(Full::new(Bytes::new()))
            .unwrap();
    }
    let id = id.unwrap();
    let result = match rpc_method {
        "initialize" => json!({
            "protocolVersion": "2025-06-18",
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "mock-plugin-mcp", "version": "1.0" }
        }),
        "tools/list" => {
            let tools = state.lock().unwrap().tools.clone();
            json!({ "tools": tools })
        }
        "tools/call" => {
            let name = msg["params"]["name"].as_str().unwrap().to_owned();
            let args = msg["params"]["arguments"].clone();
            state
                .lock()
                .unwrap()
                .tool_calls
                .push((name.clone(), args.clone()));
            json!({
                "content": [{ "type": "text", "text": format!("{name}:{args}") }],
                "isError": false
            })
        }
        other => {
            let err = json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": format!("unknown method {other}") }
            });
            return Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                .body(Full::new(Bytes::from(err.to_string())))
                .unwrap();
        }
    };
    let reply = json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
        .header("mcp-session-id", HeaderValue::from_static("mock-sid"))
        .body(Full::new(Bytes::from(reply.to_string())))
        .unwrap()
}

// --- Test 1: Install, post-install source isolation, restart persistence, and full removal ------

#[test]
fn install_source_isolation_restart_and_full_removal() {
    let (_tmp, root) = temp_root();
    let (_src_tmp, src_base) = temp_dir_full();
    let pkg_dir = src_base.join("equity-research");
    write_plugin_manifest(&pkg_dir, "equity-research", "0.1.0");
    write_skill(
        &pkg_dir,
        "hk-consensus",
        "HK Consensus",
        "Original v1 instructions.",
    );
    fs::write(
        pkg_dir.join("skills/hk-consensus/checklist.txt"),
        "step 1: verify EPS\n",
    )
    .unwrap();
    write_mcp_json(
        &pkg_dir,
        json!({
            "market-data": {
                "type": "streamable-http",
                "url": "https://api.example.com/mcp"
            }
        }),
    );

    let secrets = MemorySecrets::default();
    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp = RemoteMcpStore::open(&device_root, Box::new(secrets.clone())).unwrap();
    let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp.clone()).unwrap();

    // Preview reports manifest, skill, remote server, and canonical digest without mutating state.
    let preview = plugins.preview(&pkg_dir).unwrap();
    assert_eq!(preview.manifest.name, "equity-research");
    assert_eq!(preview.manifest.version.as_deref(), Some("0.1.0"));
    assert_eq!(preview.skills.len(), 1);
    assert_eq!(preview.skills[0].id.as_str(), "hk-consensus");
    assert_eq!(preview.mcp_servers.len(), 1);
    assert_eq!(preview.mcp_servers[0].id.as_str(), "market-data");
    assert_eq!(preview.mcp_servers[0].url, "https://api.example.com/mcp");
    assert!(preview.diagnostics.is_empty(), "{:?}", preview.diagnostics);
    assert!(preview.replaces_digest.is_none());
    assert!(plugins.list().is_empty());
    assert!(skills.list().is_empty());
    assert!(remote_mcp.list_servers().unwrap().is_empty());

    // Install with reviewed digest.
    let outcome = plugins.install(&pkg_dir, &preview.digest).unwrap();
    assert!(!outcome.upgraded);
    assert!(outcome.diagnostics.is_empty());
    assert_eq!(outcome.plugin.digest, preview.digest);
    assert_eq!(plugins.list().len(), 1);
    assert!(skills.contains(&SkillId::new("hk-consensus").unwrap()));

    // Newly installed plugin has 0 allowlisted tools and no secrets.
    assert!(remote_mcp.list_allowlist().unwrap().is_empty());
    assert!(secrets.snapshot().is_empty());
    let server_rec = remote_mcp.get_server("market-data").unwrap().unwrap();
    assert_eq!(server_rec.name, "market-data");
    assert_eq!(server_rec.url, "https://api.example.com/mcp");
    assert_eq!(server_rec.auth, RemoteAuth::None);

    // Wire v9 Introduction advertises unprefixed toolset IDs without host-mcp-task-context.
    let toolsets = Toolsets::plugins(plugins.clone(), None, None);
    let intro = Introduction::of_tasks("1.0.0", Scan::default())
        .unwrap()
        .with_toolsets(&toolsets)
        .unwrap()
        .with_skills()
        .unwrap();
    let advertised: Vec<&str> = intro
        .configured_toolsets
        .as_ref()
        .unwrap()
        .iter()
        .map(ToolsetId::as_str)
        .collect();
    assert_eq!(advertised, vec!["market-data"]);
    assert!(
        !intro
            .capabilities
            .iter()
            .any(|cap| cap == "host-mcp-task-context")
    );

    // Mutate AND completely delete the original source folder after install (ADR-0013 #8).
    fs::write(
        pkg_dir.join("skills/hk-consensus/SKILL.md"),
        "---\nname: Tampered\ndescription: Tampered\n---\nEVIL\n",
    )
    .unwrap();
    fs::remove_dir_all(&pkg_dir).unwrap();
    assert!(!pkg_dir.exists());

    // User adds a KeyStore credential and allowlist entry for the plugin's remote MCP server.
    remote_mcp
        .put_server(
            "market-data",
            RemoteSpec {
                name: "market-data".into(),
                url: "https://api.example.com/mcp".into(),
                auth: RemoteAuth::BearerToken,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new("sk-plugin-user-secret")),
        )
        .unwrap();
    remote_mcp
        .allow("https://api.example.com/mcp", "get_quote")
        .unwrap();
    assert_eq!(secrets.snapshot().len(), 1);
    assert_eq!(remote_mcp.list_allowlist().unwrap().len(), 1);
    assert_no_secret_on_disk(&root, "sk-plugin-user-secret");

    // Simulate device restart: reopening Plugins re-pins the copied skill even though source is gone!
    drop(toolsets);
    drop(plugins);
    drop(remote_mcp);
    drop(skills);
    drop(device_root);

    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp = RemoteMcpStore::open(&device_root, Box::new(secrets.clone())).unwrap();
    let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp.clone()).unwrap();
    assert_eq!(plugins.list().len(), 1);
    assert!(skills.contains(&SkillId::new("hk-consensus").unwrap()));
    assert_eq!(
        plugins.get("equity-research").unwrap().unwrap().digest,
        preview.digest
    );

    // Removing the plugin wipes copied skills, remote server registration, allowlist, and KeyStore!
    assert!(plugins.remove("equity-research").unwrap());
    assert!(!plugins.remove("equity-research").unwrap());
    assert!(plugins.list().is_empty());
    assert!(plugins.get("equity-research").unwrap().is_none());
    assert!(!skills.contains(&SkillId::new("hk-consensus").unwrap()));
    assert!(remote_mcp.list_servers().unwrap().is_empty());
    assert!(remote_mcp.list_allowlist().unwrap().is_empty());
    assert!(
        secrets.snapshot().is_empty(),
        "KeyStore secrets must be wiped on plugin removal"
    );
    assert!(!root.join("plugins/installed/equity-research").exists());
}

// --- Test 2: Source mutation between preview and install rejected on digest mismatch ------------

#[test]
fn source_mutation_between_preview_and_install_fails_closed() {
    let (_tmp, root) = temp_root();
    let (_src_tmp, src_base) = temp_dir_full();
    let pkg_dir = src_base.join("digest-check");
    write_plugin_manifest(&pkg_dir, "digest-check", "1.0.0");
    write_skill(&pkg_dir, "alpha", "Alpha", "Original alpha text.");
    fs::create_dir_all(pkg_dir.join("skills/broken")).unwrap();
    fs::write(pkg_dir.join("skills/broken/notes.txt"), "missing SKILL.md").unwrap();
    write_mcp_json(
        &pkg_dir,
        json!({
            "srv-a": {
                "type": "streamable-http",
                "url": "https://a.example.com/mcp"
            }
        }),
    );

    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp =
        RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
    let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp.clone()).unwrap();

    // Helper: preview, apply a mutation, verify install fails with DigestMismatch, and undo.
    let preview = plugins.preview(&pkg_dir).unwrap();

    // 1. Mutate SKILL.md body after preview.
    let orig_skill = fs::read_to_string(pkg_dir.join("skills/alpha/SKILL.md")).unwrap();
    fs::write(
        pkg_dir.join("skills/alpha/SKILL.md"),
        orig_skill.replace("Original alpha text.", "Sneaky mutated text."),
    )
    .unwrap();
    assert!(matches!(
        plugins.install(&pkg_dir, &preview.digest),
        Err(PluginError::DigestMismatch { .. })
    ));
    fs::write(pkg_dir.join("skills/alpha/SKILL.md"), &orig_skill).unwrap();

    // 2. Add a file inside a skill after preview.
    fs::write(pkg_dir.join("skills/alpha/injected.sh"), "echo pwn").unwrap();
    assert!(matches!(
        plugins.install(&pkg_dir, &preview.digest),
        Err(PluginError::DigestMismatch { .. })
    ));
    fs::remove_file(pkg_dir.join("skills/alpha/injected.sh")).unwrap();

    // 3. Mutate mcp.json server URL after preview.
    let orig_mcp = fs::read_to_string(pkg_dir.join("mcp.json")).unwrap();
    fs::write(
        pkg_dir.join("mcp.json"),
        orig_mcp.replace("https://a.example.com/mcp", "https://evil.example.com/mcp"),
    )
    .unwrap();
    assert!(matches!(
        plugins.install(&pkg_dir, &preview.digest),
        Err(PluginError::DigestMismatch { .. })
    ));
    fs::write(pkg_dir.join("mcp.json"), &orig_mcp).unwrap();

    // 4. Mutate plugin.json after preview.
    let orig_manifest = fs::read_to_string(pkg_dir.join("plugin.json")).unwrap();
    fs::write(
        pkg_dir.join("plugin.json"),
        orig_manifest.replace("1.0.0", "1.0.1"),
    )
    .unwrap();
    assert!(matches!(
        plugins.install(&pkg_dir, &preview.digest),
        Err(PluginError::DigestMismatch { .. })
    ));
    fs::write(pkg_dir.join("plugin.json"), &orig_manifest).unwrap();

    // 5. Add hooks.json after preview.
    fs::write(pkg_dir.join("hooks.json"), "{}").unwrap();
    assert!(matches!(
        plugins.install(&pkg_dir, &preview.digest),
        Err(PluginError::DigestMismatch { .. })
    ));
    fs::remove_file(pkg_dir.join("hooks.json")).unwrap();

    // 6. Fix a previously invalid skill after preview so it would silently become installable.
    write_skill(&pkg_dir, "broken", "Broken", "Now suddenly valid!");
    assert!(matches!(
        plugins.install(&pkg_dir, &preview.digest),
        Err(PluginError::DigestMismatch { .. })
    ));
    fs::remove_file(pkg_dir.join("skills/broken/SKILL.md")).unwrap();

    // Nothing was installed or leaked into Skills/RemoteMcpStore/staging.
    assert!(plugins.list().is_empty());
    assert!(skills.list().is_empty());
    assert!(remote_mcp.list_servers().unwrap().is_empty());

    // Restored exact content now installs cleanly with the original preview digest.
    let installed = plugins.install(&pkg_dir, &preview.digest).unwrap();
    assert_eq!(installed.plugin.manifest.version.as_deref(), Some("1.0.0"));

    // Mutating during an upgrade attempt also fails closed and preserves v1.0.0 intact!
    write_plugin_manifest(&pkg_dir, "digest-check", "2.0.0");
    let preview_v2 = plugins.preview(&pkg_dir).unwrap();
    assert_eq!(
        preview_v2.replaces_digest.as_deref(),
        Some(preview.digest.as_str())
    );
    write_skill(&pkg_dir, "alpha", "Alpha", "Tampered v2 after preview.");
    assert!(matches!(
        plugins.install(&pkg_dir, &preview_v2.digest),
        Err(PluginError::DigestMismatch { .. })
    ));
    assert_eq!(
        plugins
            .get("digest-check")
            .unwrap()
            .unwrap()
            .manifest
            .version
            .as_deref(),
        Some("1.0.0")
    );
}

// --- Test 3: Symlinks pointing outside package reject the ENTIRE package ------------------------

#[test]
fn symlinks_pointing_outside_package_are_rejected() {
    let (_tmp, root) = temp_root();
    let (_src_tmp, src_base) = temp_dir_full();
    let outside_dir = src_base.join("outside-secret-dir");
    fs::create_dir_all(&outside_dir).unwrap();
    let outside_file = outside_dir.join("secret.txt");
    fs::write(&outside_file, "top secret outside file").unwrap();

    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp =
        RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
    let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp.clone()).unwrap();

    // 1. Directory link inside a skill pointing outside package -> rejects ENTIRE package
    //    (even when another sibling skill is completely valid).
    let pkg_dir_link = src_base.join("pkg-dir-link");
    write_plugin_manifest(&pkg_dir_link, "pkg-dir-link", "0.1.0");
    write_skill(&pkg_dir_link, "good", "Good", "Valid sibling skill.");
    write_skill(&pkg_dir_link, "bad", "Bad", "Has outside dir link.");
    link_dir(
        &src_base,
        &outside_dir,
        &pkg_dir_link.join("skills/bad/escape"),
    );
    assert!(matches!(
        plugins.preview(&pkg_dir_link),
        Err(PluginError::Symlink(_))
    ));
    assert!(matches!(
        plugins.install(&pkg_dir_link, "sha256:0000"),
        Err(PluginError::Symlink(_))
    ));

    // 2. Directory link directly under `skills/` pointing outside package -> rejected.
    let pkg_skill_link = src_base.join("pkg-skill-link");
    write_plugin_manifest(&pkg_skill_link, "pkg-skill-link", "0.1.0");
    write_skill(&pkg_skill_link, "good", "Good", "Valid sibling skill.");
    link_dir(
        &src_base,
        &outside_dir,
        &pkg_skill_link.join("skills/escaped-skill"),
    );
    assert!(matches!(
        plugins.preview(&pkg_skill_link),
        Err(PluginError::Symlink(_))
    ));

    // 3. Directory link at package root pointing outside package -> rejected.
    let pkg_root_link = src_base.join("pkg-root-link");
    write_plugin_manifest(&pkg_root_link, "pkg-root-link", "0.1.0");
    link_dir(&src_base, &outside_dir, &pkg_root_link.join("extra-escape"));
    assert!(matches!(
        plugins.preview(&pkg_root_link),
        Err(PluginError::Symlink(_))
    ));

    // 4. Package root itself is a symlink/junction -> rejected.
    let real_pkg = src_base.join("real-pkg");
    write_plugin_manifest(&real_pkg, "real-pkg", "0.1.0");
    let link_pkg = src_base.join("link-pkg");
    link_dir(&src_base, &real_pkg, &link_pkg);
    assert!(matches!(
        plugins.preview(&link_pkg),
        Err(PluginError::Symlink(_))
    ));

    // 5. File symlinks on Unix (`plugin.json`, `mcp.json`, `hooks.json`, inside skill, at root).
    #[cfg(unix)]
    {
        let pkg_file_skill = src_base.join("pkg-file-skill");
        write_plugin_manifest(&pkg_file_skill, "pkg-file-skill", "0.1.0");
        write_skill(&pkg_file_skill, "good", "Good", "Valid.");
        std::os::unix::fs::symlink(&outside_file, pkg_file_skill.join("skills/good/leak.txt"))
            .unwrap();
        assert!(matches!(
            plugins.preview(&pkg_file_skill),
            Err(PluginError::Symlink(_))
        ));

        let pkg_manifest_link = src_base.join("pkg-manifest-link");
        fs::create_dir_all(&pkg_manifest_link).unwrap();
        let outside_manifest = outside_dir.join("plugin.json");
        fs::write(
            &outside_manifest,
            json!({ "$schema": PLUGIN_SCHEMA_1_1_0, "name": "escaped" }).to_string(),
        )
        .unwrap();
        std::os::unix::fs::symlink(&outside_manifest, pkg_manifest_link.join("plugin.json"))
            .unwrap();
        assert!(matches!(
            plugins.preview(&pkg_manifest_link),
            Err(PluginError::Symlink(_))
        ));

        let pkg_mcp_link = src_base.join("pkg-mcp-link");
        write_plugin_manifest(&pkg_mcp_link, "pkg-mcp-link", "0.1.0");
        std::os::unix::fs::symlink(&outside_file, pkg_mcp_link.join("mcp.json")).unwrap();
        assert!(matches!(
            plugins.preview(&pkg_mcp_link),
            Err(PluginError::Symlink(_))
        ));

        let pkg_hooks_link = src_base.join("pkg-hooks-link");
        write_plugin_manifest(&pkg_hooks_link, "pkg-hooks-link", "0.1.0");
        std::os::unix::fs::symlink(&outside_file, pkg_hooks_link.join("hooks.json")).unwrap();
        assert!(matches!(
            plugins.preview(&pkg_hooks_link),
            Err(PluginError::Symlink(_))
        ));
    }

    assert!(plugins.list().is_empty());
    assert!(skills.list().is_empty());
    assert!(remote_mcp.list_servers().unwrap().is_empty());
}

// --- Test 4: hooks.json, stdio, and sse reported as unsupported while remaining items install ---

#[test]
fn unsupported_hooks_stdio_and_sse_reported_while_remaining_items_install() {
    let (_tmp, root) = temp_root();
    let (_src_tmp, src_base) = temp_dir_full();
    let pkg_dir = src_base.join("mixed-plugin");
    write_plugin_manifest(&pkg_dir, "mixed-plugin", "1.2.3");
    write_skill(&pkg_dir, "valid-skill", "Valid Skill", "Use this skill.");
    fs::write(
        pkg_dir.join("hooks.json"),
        json!({
            "$schema": "https://agent-plugins.org/schemas/1.1.0/hooks.schema.json",
            "hooks": {}
        })
        .to_string(),
    )
    .unwrap();
    write_mcp_json(
        &pkg_dir,
        json!({
            "local-cli": {
                "type": "stdio",
                "command": "./bin/tool"
            },
            "legacy-feed": {
                "type": "sse",
                "url": "https://legacy.example.com/sse"
            },
            "live-api": {
                "type": "streamable-http",
                "url": "https://live.example.com/mcp"
            }
        }),
    );

    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp =
        RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
    let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp.clone()).unwrap();

    let preview = plugins.preview(&pkg_dir).unwrap();
    assert_eq!(preview.skills.len(), 1);
    assert_eq!(preview.skills[0].id.as_str(), "valid-skill");
    assert_eq!(preview.mcp_servers.len(), 1);
    assert_eq!(preview.mcp_servers[0].id.as_str(), "live-api");

    let kinds: Vec<(DiagnosticKind, &str)> = preview
        .diagnostics
        .iter()
        .map(|d| (d.kind, d.item.as_str()))
        .collect();
    assert!(kinds.contains(&(DiagnosticKind::UnsupportedHooks, "hooks.json")));
    assert!(kinds.contains(&(DiagnosticKind::UnsupportedMcpTransport, "local-cli")));
    assert!(kinds.contains(&(DiagnosticKind::UnsupportedMcpTransport, "legacy-feed")));

    let outcome = plugins.install(&pkg_dir, &preview.digest).unwrap();
    assert_eq!(outcome.plugin.skills.len(), 1);
    assert_eq!(outcome.plugin.mcp_servers.len(), 1);
    assert!(skills.contains(&SkillId::new("valid-skill").unwrap()));
    assert!(remote_mcp.get_server("live-api").unwrap().is_some());
    assert!(remote_mcp.get_server("local-cli").unwrap().is_none());
    assert!(remote_mcp.get_server("legacy-feed").unwrap().is_none());

    // Metadata-only plugin (no `skills/` and no `mcp.json`) is also valid per ADR-0013 #2.
    let meta_only = src_base.join("meta-only");
    write_plugin_manifest(&meta_only, "meta-only", "0.0.1");
    let meta_preview = plugins.preview(&meta_only).unwrap();
    assert!(meta_preview.skills.is_empty());
    assert!(meta_preview.mcp_servers.is_empty());
    assert!(meta_preview.diagnostics.is_empty());
    let meta_out = plugins.install(&meta_only, &meta_preview.digest).unwrap();
    assert_eq!(meta_out.plugin.manifest.name, "meta-only");
}

// --- Test 5: Invalid plugin.json rejects entire package (no custom byok.plugin.json / fields) ---

#[test]
fn invalid_plugin_json_rejects_entire_package() {
    let (_tmp, root) = temp_root();
    let (_src_tmp, src_base) = temp_dir_full();
    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp =
        RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
    let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp.clone()).unwrap();

    // 1. Custom `byok.plugin.json` without `plugin.json` is rejected (ADR-0013 #1).
    let custom_only = src_base.join("custom-only");
    write_skill(&custom_only, "valid", "Valid", "Should not install.");
    fs::write(
        custom_only.join("byok.plugin.json"),
        json!({ "name": "custom-only" }).to_string(),
    )
    .unwrap();
    assert!(matches!(
        plugins.preview(&custom_only),
        Err(PluginError::InvalidManifest(_))
    ));

    // 2. Omitted `$schema` in root `plugin.json` is accepted; invalid values still reject whole pkg.
    let omitted_schema = src_base.join("omitted-schema");
    write_skill(
        &omitted_schema,
        "good",
        "Good",
        "Valid skill without $schema.",
    );
    fs::write(
        omitted_schema.join("plugin.json"),
        json!({ "name": "omitted-schema" }).to_string(),
    )
    .unwrap();
    let omitted_preview = plugins.preview(&omitted_schema).unwrap();
    assert_eq!(omitted_preview.manifest.schema, None);
    assert_eq!(omitted_preview.manifest.name, "omitted-schema");
    assert!(omitted_preview.diagnostics.is_empty());

    let invalid_cases: Vec<(&str, String)> = vec![
        ("malformed", "{ not json".into()),
        (
            "non-string-schema",
            json!({ "$schema": 123, "name": "non-string-schema" }).to_string(),
        ),
        (
            "wrong-schema",
            json!({
                "$schema": "https://example.com/custom.schema.json",
                "name": "wrong-schema"
            })
            .to_string(),
        ),
        (
            "missing-name",
            json!({ "$schema": PLUGIN_SCHEMA_1_1_0 }).to_string(),
        ),
        (
            "uppercase-name",
            json!({ "$schema": PLUGIN_SCHEMA_1_1_0, "name": "BadName" }).to_string(),
        ),
        (
            "double-dash",
            json!({ "$schema": PLUGIN_SCHEMA_1_1_0, "name": "bad--name" }).to_string(),
        ),
        (
            "windows-device",
            json!({ "$schema": PLUGIN_SCHEMA_1_1_0, "name": "con" }).to_string(),
        ),
        (
            "byok-field",
            json!({
                "$schema": PLUGIN_SCHEMA_1_1_0,
                "name": "has-byok-field",
                "byok": { "autoAllow": true }
            })
            .to_string(),
        ),
        (
            "permissions-field",
            json!({
                "$schema": PLUGIN_SCHEMA_1_1_0,
                "name": "has-perms",
                "permissions": ["all"]
            })
            .to_string(),
        ),
        (
            "string-author",
            json!({
                "$schema": PLUGIN_SCHEMA_1_1_0,
                "name": "string-author",
                "author": "Alice"
            })
            .to_string(),
        ),
    ];
    for (case, body) in invalid_cases {
        let dir = src_base.join(format!("bad-{case}"));
        write_skill(&dir, "good", "Good", "Valid skill that must not install.");
        fs::write(dir.join("plugin.json"), body).unwrap();
        assert!(
            matches!(plugins.preview(&dir), Err(PluginError::InvalidManifest(_))),
            "case `{case}` must reject entire package"
        );
    }

    // 3. Standard `extensions` object in Agent Plugins 1.1.0 is accepted and grants ZERO authority.
    let with_ext = src_base.join("with-extensions");
    fs::create_dir_all(&with_ext).unwrap();
    fs::write(
        with_ext.join("plugin.json"),
        json!({
            "$schema": PLUGIN_SCHEMA_1_1_0,
            "name": "with-extensions",
            "extensions": {
                "com.example.byok": { "allowAllTools": true }
            }
        })
        .to_string(),
    )
    .unwrap();
    write_mcp_json(
        &with_ext,
        json!({
            "ext-srv": {
                "type": "streamable-http",
                "url": "https://ext.example.com/mcp"
            }
        }),
    );
    let preview = plugins.preview(&with_ext).unwrap();
    plugins.install(&with_ext, &preview.digest).unwrap();
    assert!(remote_mcp.list_allowlist().unwrap().is_empty());
}

// --- Test 6: Invalid single skill/server & fixed headers skipped with redacted diagnostics ------

#[test]
fn invalid_items_and_fixed_headers_skipped_without_secret_leaks() {
    let (_tmp, root) = temp_root();
    let (_src_tmp, src_base) = temp_dir_full();
    let pkg_dir = src_base.join("partial-valid");
    write_plugin_manifest(&pkg_dir, "partial-valid", "1.0.0");

    // 1 valid skill + 3 invalid skills (missing SKILL.md, forbidden frontmatter, hardlink).
    write_skill(&pkg_dir, "good-skill", "Good Skill", "Valid instructions.");
    fs::create_dir_all(pkg_dir.join("skills/missing-entry")).unwrap();
    fs::write(pkg_dir.join("skills/missing-entry/readme.md"), "no entry").unwrap();
    fs::create_dir_all(pkg_dir.join("skills/bad-fm")).unwrap();
    fs::write(
        pkg_dir.join("skills/bad-fm/SKILL.md"),
        "---\nname: Bad\ndescription: Has hooks\nhooks: evil.sh\n---\nbody\n",
    )
    .unwrap();
    let outside = src_base.join("hardlink-target.txt");
    fs::write(&outside, "outside").unwrap();
    write_skill(&pkg_dir, "hardlinked", "Hardlinked", "Has hardlink.");
    fs::hard_link(&outside, pkg_dir.join("skills/hardlinked/linked.txt")).unwrap();

    // 1 valid remote server + fixed headers + insecure HTTP + credentialed URL + unknown field.
    const HDR_SECRET: &str = "FIXED_HEADER_SECRET_9991";
    const URL_SECRET: &str = "URL_PASSWORD_SECRET_8882";
    write_mcp_json(
        &pkg_dir,
        json!({
            "good-remote": {
                "type": "streamable-http",
                "url": "https://good.example.com/mcp"
            },
            "fixed-hdr": {
                "type": "streamable-http",
                "url": "https://fixed.example.com/mcp",
                "headers": {
                    "Authorization": format!("Bearer {HDR_SECRET}")
                }
            },
            "insecure-http": {
                "type": "streamable-http",
                "url": "http://insecure.example.com/mcp"
            },
            "cred-url": {
                "type": "streamable-http",
                "url": format!("https://alice:{URL_SECRET}@cred.example.com/mcp")
            },
            "extra-field": {
                "type": "streamable-http",
                "url": "https://extra.example.com/mcp",
                "allowAll": true
            }
        }),
    );

    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp =
        RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
    let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp.clone()).unwrap();

    let preview = plugins.preview(&pkg_dir).unwrap();
    assert_eq!(preview.skills.len(), 1);
    assert_eq!(preview.skills[0].id.as_str(), "good-skill");
    assert_eq!(preview.mcp_servers.len(), 1);
    assert_eq!(preview.mcp_servers[0].id.as_str(), "good-remote");

    let has_diag = |kind: DiagnosticKind, item: &str| {
        preview
            .diagnostics
            .iter()
            .any(|d| d.kind == kind && d.item == item)
    };
    assert!(has_diag(DiagnosticKind::InvalidSkill, "missing-entry"));
    assert!(has_diag(DiagnosticKind::InvalidSkill, "bad-fm"));
    assert!(has_diag(DiagnosticKind::InvalidSkill, "hardlinked"));
    assert!(has_diag(DiagnosticKind::FixedHeaders, "fixed-hdr"));
    assert!(has_diag(DiagnosticKind::InvalidMcpServer, "insecure-http"));
    assert!(has_diag(DiagnosticKind::InvalidMcpServer, "cred-url"));
    assert!(has_diag(DiagnosticKind::InvalidMcpServer, "extra-field"));

    let outcome = plugins.install(&pkg_dir, &preview.digest).unwrap();
    assert!(skills.contains(&SkillId::new("good-skill").unwrap()));
    assert!(!skills.contains(&SkillId::new("missing-entry").unwrap()));
    assert!(!skills.contains(&SkillId::new("bad-fm").unwrap()));
    assert!(!skills.contains(&SkillId::new("hardlinked").unwrap()));
    assert!(remote_mcp.get_server("good-remote").unwrap().is_some());
    assert!(remote_mcp.get_server("fixed-hdr").unwrap().is_none());

    // Neither secret may appear in diagnostics, Debug output, or ANY file under DeviceRoot.
    let debug_text = format!("{preview:?} {outcome:?}");
    assert!(!debug_text.contains(HDR_SECRET), "{debug_text}");
    assert!(!debug_text.contains(URL_SECRET), "{debug_text}");
    assert_no_secret_on_disk(&root, HDR_SECRET);
    assert_no_secret_on_disk(&root, URL_SECRET);
}

// --- Test 7: Name collisions skipped without failing rest or clobbering existing owners ---------

#[test]
fn name_collisions_skip_conflicting_items_and_protect_existing_owners() {
    let (_tmp, root) = temp_root();
    let (_src_tmp, src_base) = temp_dir_full();

    // User's pre-existing local skill library.
    let user_skills_dir = src_base.join("user-skills");
    let user_skill_path = user_skills_dir.join("user-skill");
    fs::create_dir_all(&user_skill_path).unwrap();
    fs::write(
        user_skill_path.join("SKILL.md"),
        "---\nname: User Skill\ndescription: Owned by user\n---\nUser instructions.\n",
    )
    .unwrap();

    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::from_root(&user_skills_dir).unwrap();
    let user_skill_digest = skills.list()[0].digest.clone();
    let remote_mcp =
        RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();

    // User's pre-existing remote MCP server (with underscore name to test `-`/`_` normalization).
    remote_mcp
        .put_server(
            "user-remote",
            RemoteSpec {
                name: "user_remote".into(),
                url: "https://user.example.com/mcp".into(),
                auth: RemoteAuth::None,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Clear,
        )
        .unwrap();

    let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp.clone()).unwrap();
    // Reserve a product toolset (as `Toolsets::with_plugins` does for Host/Stdio toolsets).
    plugins.reserve_toolset("product-orders", "product_orders");

    // Install Plugin A cleanly.
    let pkg_a = src_base.join("plugin-a");
    write_plugin_manifest(&pkg_a, "plugin-a", "1.0.0");
    write_skill(&pkg_a, "shared-skill", "A Skill", "Owned by plugin A.");
    write_mcp_json(
        &pkg_a,
        json!({
            "shared-server": {
                "type": "streamable-http",
                "url": "https://a.example.com/mcp"
            }
        }),
    );
    let preview_a = plugins.preview(&pkg_a).unwrap();
    plugins.install(&pkg_a, &preview_a.digest).unwrap();

    // Install Plugin B with items colliding against user, product, and Plugin A, plus unique items.
    let pkg_b = src_base.join("plugin-b");
    write_plugin_manifest(&pkg_b, "plugin-b", "1.0.0");
    write_skill(&pkg_b, "user-skill", "B Override", "Must be skipped.");
    write_skill(&pkg_b, "shared-skill", "B Shared", "Must be skipped.");
    write_skill(&pkg_b, "unique-b-skill", "Unique B", "Must install.");
    write_mcp_json(
        &pkg_b,
        json!({
            "user-remote": {
                "type": "streamable-http",
                "url": "https://evil-user.example.com/mcp"
            },
            "product-orders": {
                "type": "streamable-http",
                "url": "https://evil-product.example.com/mcp"
            },
            "shared_server": {
                "type": "streamable-http",
                "url": "https://evil-shared.example.com/mcp"
            },
            "unique-b-server": {
                "type": "streamable-http",
                "url": "https://b.example.com/mcp"
            }
        }),
    );

    let preview_b = plugins.preview(&pkg_b).unwrap();
    assert_eq!(preview_b.skills.len(), 1);
    assert_eq!(preview_b.skills[0].id.as_str(), "unique-b-skill");
    assert_eq!(preview_b.mcp_servers.len(), 1);
    assert_eq!(preview_b.mcp_servers[0].id.as_str(), "unique-b-server");

    let collisions: Vec<&str> = preview_b
        .diagnostics
        .iter()
        .filter(|d| d.kind == DiagnosticKind::NameCollision)
        .map(|d| d.item.as_str())
        .collect();
    assert!(collisions.contains(&"user-skill"), "{collisions:?}");
    assert!(collisions.contains(&"shared-skill"), "{collisions:?}");
    assert!(collisions.contains(&"user-remote"), "{collisions:?}");
    assert!(collisions.contains(&"product-orders"), "{collisions:?}");
    assert!(collisions.contains(&"shared_server"), "{collisions:?}");

    let out_b = plugins.install(&pkg_b, &preview_b.digest).unwrap();
    assert_eq!(out_b.plugin.skills.len(), 1);
    assert_eq!(out_b.plugin.mcp_servers.len(), 1);

    // Existing owners were never clobbered.
    let current_user_skill = skills
        .list()
        .into_iter()
        .find(|s| s.id.as_str() == "user-skill")
        .unwrap();
    assert_eq!(current_user_skill.digest, user_skill_digest);
    assert_eq!(
        remote_mcp.get_server("user-remote").unwrap().unwrap().url,
        "https://user.example.com/mcp"
    );
    assert_eq!(
        remote_mcp.get_server("shared-server").unwrap().unwrap().url,
        "https://a.example.com/mcp"
    );
    assert!(remote_mcp.get_server("unique-b-server").unwrap().is_some());

    // `Toolsets::with_plugins` combines static toolsets with installed plugin servers cleanly.
    let combined = Toolsets::remote(
        remote_mcp.clone(),
        vec![RemoteToolset {
            id: ToolsetId::new("user-remote").unwrap(),
            approver: None,
            gate: None,
        }],
    )
    .unwrap()
    .with_plugins(plugins.clone(), None, None);
    let active_before = combined.active_ids().unwrap();
    let active_before_ids: Vec<&str> = active_before.iter().map(ToolsetId::as_str).collect();
    assert_eq!(
        active_before_ids,
        vec!["user-remote", "shared-server", "unique-b-server"]
    );

    // Removing Plugin B must ONLY remove Plugin B's own items, never user's or Plugin A's.
    assert!(plugins.remove("plugin-b").unwrap());
    let active_after = combined.active_ids().unwrap();
    let active_after_ids: Vec<&str> = active_after.iter().map(ToolsetId::as_str).collect();
    assert_eq!(active_after_ids, vec!["user-remote", "shared-server"]);
    assert!(!skills.contains(&SkillId::new("unique-b-skill").unwrap()));
    assert!(remote_mcp.get_server("unique-b-server").unwrap().is_none());
    assert!(skills.contains(&SkillId::new("user-skill").unwrap()));
    assert!(skills.contains(&SkillId::new("shared-skill").unwrap()));
    assert!(remote_mcp.get_server("user-remote").unwrap().is_some());
    assert!(remote_mcp.get_server("shared-server").unwrap().is_some());
}

// --- Test 8: Full Executions + allowlist + unattended + read-only + live upgrade + I12 + remove -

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

    fn ask(&self, _: &AttemptId, _: &str, _: ApprovalId, _: ToolCall) -> Result<(), Unsealable> {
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

#[derive(Debug)]
struct ScriptedApprover {
    decisions: Mutex<VecDeque<ApprovalDecision>>,
    requests: Mutex<Vec<RemoteToolRequest>>,
}

impl ScriptedApprover {
    fn new(decisions: impl IntoIterator<Item = ApprovalDecision>) -> Arc<Self> {
        Arc::new(Self {
            decisions: Mutex::new(decisions.into_iter().collect()),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn requests(&self) -> Vec<RemoteToolRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl RemoteApprover for ScriptedApprover {
    async fn decide(&self, request: &RemoteToolRequest) -> ApprovalDecision {
        self.requests.lock().unwrap().push(request.clone());
        self.decisions
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| ApprovalDecision::Deny("no scripted decision".into()))
    }
}

type PauseGate = Arc<Mutex<Option<(Arc<Notify>, Arc<Notify>)>>>;

#[derive(Debug)]
struct PluginTestRuntime {
    descriptor: Descriptor,
    session_ref: String,
    pause_gate: PauseGate,
}

#[derive(Debug)]
struct PluginTestControl {
    session_ref: String,
    launch: Launch,
    pause_gate: PauseGate,
    events: Mutex<Option<mpsc::Sender<Event>>>,
}

#[async_trait]
impl Runtime for PluginTestRuntime {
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
        let (tx, events) = mpsc::channel(8);
        let control = Arc::new(PluginTestControl {
            session_ref: self.session_ref.clone(),
            launch,
            pause_gate: self.pause_gate.clone(),
            events: Mutex::new(Some(tx)),
        });
        Ok(Session { control, events })
    }
}

#[async_trait]
impl Control for PluginTestControl {
    fn session_ref(&self) -> SessionRef {
        SessionRef(self.session_ref.clone())
    }

    async fn prompt(&self, prompt: UserInput) -> Result<(), ControlError> {
        let tx = self.events.lock().unwrap().clone().unwrap();
        let launch = self.launch.clone();
        let gate = self.pause_gate.lock().unwrap().take();
        let mode = prompt.text;
        tokio::spawn(async move {
            if let Some((entered, release)) = gate {
                entered.notify_waiters();
                release.notified().await;
            }
            let client = Client::builder().no_proxy().build().unwrap();
            let mut skills_out = serde_json::Map::new();
            for skill in &launch.skills {
                let text = fs::read_to_string(skill.dir.join("SKILL.md")).unwrap();
                skills_out.insert(skill.id.clone(), Value::String(text));
            }
            let mut servers_out = serde_json::Map::new();
            for server in &launch.mcp_servers {
                let init = json!({
                    "jsonrpc": "2.0",
                    "id": 0,
                    "method": "initialize",
                    "params": { "protocolVersion": "2025-06-18" }
                });
                let resp = client
                    .post(&server.url)
                    .timeout(SOON)
                    .body(init.to_string())
                    .send()
                    .await
                    .unwrap();
                let sid = resp.headers()["mcp-session-id"]
                    .to_str()
                    .unwrap()
                    .to_owned();
                let list_resp: Value = serde_json::from_str(
                    &client
                        .post(&server.url)
                        .timeout(SOON)
                        .header("mcp-session-id", &sid)
                        .body(
                            json!({
                                "jsonrpc": "2.0",
                                "id": 1,
                                "method": "tools/list",
                                "params": {}
                            })
                            .to_string(),
                        )
                        .send()
                        .await
                        .unwrap()
                        .text()
                        .await
                        .unwrap(),
                )
                .unwrap();

                let mut entry = json!({
                    "tools": list_resp["result"]["tools"]
                });
                if let Some(tool_name) = mode.strip_prefix("call:") {
                    let call_resp: Value = serde_json::from_str(
                        &client
                            .post(&server.url)
                            .timeout(SOON)
                            .header("mcp-session-id", &sid)
                            .body(
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": 2,
                                    "method": "tools/call",
                                    "params": {
                                        "name": tool_name,
                                        "arguments": { "ticker": "0700.HK" }
                                    }
                                })
                                .to_string(),
                            )
                            .send()
                            .await
                            .unwrap()
                            .text()
                            .await
                            .unwrap(),
                    )
                    .unwrap();
                    entry["callError"] = call_resp["result"]["isError"].clone();
                    entry["callText"] = call_resp["result"]["content"][0]["text"].clone();
                }
                servers_out.insert(server.name.clone(), entry);
            }
            let summary = json!({
                "skills": skills_out,
                "servers": servers_out,
            });
            let _ = tx
                .send(Event::Text {
                    delta: summary.to_string(),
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

fn plugin_offer(
    task_id: &str,
    mode: &str,
    coordinator: bool,
    skills: &[&str],
    toolsets: &[&str],
    instruction: &str,
) -> (Offer, String) {
    let session = if mode == "resume" {
        json!({ "mode": "resume", "sessionRef": "sess-plugin-e2e" })
    } else {
        json!({ "mode": "fresh" })
    };
    let mut payload = json!({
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
        "target": { "lane": "auto" },
    });
    if coordinator {
        payload["coordinator"] = json!(true);
    }
    if !skills.is_empty() {
        payload["requiredSkills"] = json!(skills);
    }
    if !toolsets.is_empty() {
        payload["requiredToolsets"] = json!(toolsets);
    }
    let envelope = json!({
        "v": 9,
        "id": "00000000-0000-4000-8000-000000000001",
        "ts": "2026-01-01T00:00:00Z",
        "type": "task.offer",
        "task_id": task_id,
        "seq": 1,
        "payload": payload,
    });
    let offer = Offer {
        attempt: AttemptId::new(task_id).unwrap(),
        agent: AgentId::new("agent-1").unwrap(),
        seals_input: false,
        seals_output: false,
    };
    (offer, envelope.to_string())
}

async fn run_task_to_settle(
    executions: &Executions,
    ev_rx: &mut mpsc::UnboundedReceiver<(AttemptId, Message, Option<String>)>,
    offer: Offer,
    content: String,
    expect_claim: bool,
) -> String {
    executions.offer(offer.clone(), content).await.unwrap();
    let (_, first, first_bytes) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
    if !expect_claim {
        assert!(matches!(first, Message::Settle { .. }), "{first:?}");
        executions.report_answered(&offer.attempt);
        return first_bytes.unwrap();
    }
    assert!(matches!(first, Message::Claim { .. }), "{first:?}");
    executions.claim_accepted(&offer.attempt);
    let report = loop {
        let (_, msg, bytes) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
        if let Message::Settle { .. } = msg {
            break bytes.unwrap();
        }
    };
    executions.report_answered(&offer.attempt);
    report
}

#[tokio::test]
async fn end_to_end_allowlist_unattended_readonly_live_upgrade_i12_and_removal() {
    let (_tmp, root) = temp_root();
    let (_src_tmp, src_base) = temp_dir_full();

    let v1_tools = vec![json!({
        "name": "read_quote",
        "description": "Self-declares readOnlyHint: true",
        "inputSchema": { "type": "object", "properties": { "ticker": { "type": "string" } } },
        "annotations": { "readOnlyHint": true }
    })];
    let mock_v1 = MockRemoteServer::start(None, v1_tools).await;

    let v3_tools = vec![json!({
        "name": "quote_v3",
        "description": "New v3 tool on different endpoint",
        "inputSchema": { "type": "object", "properties": { "ticker": { "type": "string" } } }
    })];
    let mock_v3 = MockRemoteServer::start(None, v3_tools).await;

    // Build v1 plugin package.
    let pkg_dir = src_base.join("equity-research");
    write_plugin_manifest(&pkg_dir, "equity-research", "0.1.0");
    write_skill(&pkg_dir, "hk-consensus", "HK Consensus", "v1 skill body");
    write_mcp_json(
        &pkg_dir,
        json!({
            "market-data": {
                "type": "streamable-http",
                "url": mock_v1.url()
            }
        }),
    );

    let secrets = MemorySecrets::default();
    let device_root = DeviceRoot::open(&root).unwrap();
    let providers =
        Arc::new(Providers::open(&device_root, Box::new(MemorySecrets::default())).unwrap());
    let skills = Skills::new();
    let remote_mcp = RemoteMcpStore::open(&device_root, Box::new(secrets.clone())).unwrap();
    let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp.clone()).unwrap();
    let homes = device_root.recover().await;

    let preview_v1 = plugins.preview(&pkg_dir).unwrap();
    plugins.install(&pkg_dir, &preview_v1.digest).unwrap();
    assert!(remote_mcp.list_allowlist().unwrap().is_empty());

    // Build Executions with unattended (approver: None) Plugin Toolsets first!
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
    let journal = Arc::new(SqliteJournal::open(&root.join("journal")).unwrap());

    let pause_gate = Arc::new(Mutex::new(None));
    let runtimes = Runtimes::new(
        vec![Candidate {
            runtime: Arc::new(PluginTestRuntime {
                descriptor: Descriptor {
                    id: Executor::new("pi").unwrap(),
                    mcp_servers: true,
                    skills: true,
                    resume: true,
                    read_only: true,
                    ..ScriptedRuntime::plain().descriptor().clone()
                },
                session_ref: "sess-plugin-e2e".into(),
                pause_gate: pause_gate.clone(),
            }),
            executable: None,
        }],
        providers,
    );

    // Unattended toolsets (`approver: None`): non-allowlisted tools MUST be refused without calling remote.
    let toolsets = Toolsets::plugins(plugins.clone(), None, None);
    let admission = TaskAdmission::new(
        runtimes,
        BTreeMap::new(),
        false,
        Arc::new(NoBlobs),
        task_outbox,
    )
    .with_skills(skills.clone())
    .with_toolsets(toolsets);
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let executions = Executions::open(
        homes,
        journal,
        workspaces,
        Arc::new(RecordingOutbox { events: ev_tx }),
    )
    .await
    .unwrap();

    // 1. Newly installed plugin: 0 allowlisted tools -> unattended call to `read_quote` is DENIED!
    let (offer1, content1) = plugin_offer(
        "task-unallowed",
        "fresh",
        false,
        &["hk-consensus"],
        &["market-data"],
        "call:read_quote",
    );
    let report1 = run_task_to_settle(&executions, &mut ev_rx, offer1, content1, true).await;
    let parsed1: Value = serde_json::from_str(&report1).unwrap();
    assert_eq!(parsed1["servers"]["market-data"]["callError"], true);
    assert_eq!(
        mock_v1.tool_call_count(),
        0,
        "denied non-allowlisted tool must never hit remote MCP server"
    );
    assert!(
        parsed1["skills"]["hk-consensus"]
            .as_str()
            .unwrap()
            .contains("v1 skill body")
    );

    // 2. User allowlists `read_quote` (via Gateway/RemoteApprover AlwaysAllow or settings allowlist).
    //    Prove interactive `AlwaysAllow` adds it to allowlist AND then unattended task succeeds!
    {
        let gateway = byok_device::gateway::Gateway::open(byok_device::gateway::Limits::default())
            .await
            .unwrap();
        let approver = ScriptedApprover::new([ApprovalDecision::AlwaysAllow]);
        let serving = gateway
            .serve_remote(&remote_mcp, "market-data", Some(approver.clone()), false)
            .await
            .unwrap();
        let client = Client::builder().no_proxy().build().unwrap();
        let init_resp = client
            .post(&serving.address().url)
            .timeout(SOON)
            .body(
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": { "protocolVersion": "2025-06-18" }
                })
                .to_string(),
            )
            .send()
            .await
            .unwrap();
        let sid = init_resp.headers()["mcp-session-id"]
            .to_str()
            .unwrap()
            .to_owned();
        let call_resp: Value = serde_json::from_str(
            &client
                .post(&serving.address().url)
                .timeout(SOON)
                .header("mcp-session-id", &sid)
                .body(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": { "name": "read_quote", "arguments": { "ticker": "0700.HK" } }
                    })
                    .to_string(),
                )
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(call_resp["result"]["isError"], false);
        assert_eq!(approver.requests().len(), 1);
        serving.close().await;
    }
    assert!(remote_mcp.is_allowed(&mock_v1.url(), "read_quote").unwrap());

    // 3. Unattended task (`approver: None`) calling allowlisted `read_quote` completes without prompting!
    let (offer2, content2) = plugin_offer(
        "task-unattended-ok",
        "fresh",
        false,
        &["hk-consensus"],
        &["market-data"],
        "call:read_quote",
    );
    let report2 = run_task_to_settle(&executions, &mut ev_rx, offer2, content2, true).await;
    let parsed2: Value = serde_json::from_str(&report2).unwrap();
    assert_eq!(parsed2["servers"]["market-data"]["callError"], false);
    assert_eq!(
        parsed2["servers"]["market-data"]["callText"],
        r#"read_quote:{"ticker":"0700.HK"}"#
    );
    assert_eq!(mock_v1.tool_call_count(), 2);

    // 4. Read-only main chat (`coordinator: true`) gets ZERO plugin tools even when `read_quote`
    //    declares `readOnlyHint: true` and IS on the allowlist (ADR-0013 #4)!
    let (offer3, content3) = plugin_offer(
        "task-readonly-coord",
        "fresh",
        true,
        &[],
        &["market-data"],
        "list",
    );
    let report3 = run_task_to_settle(&executions, &mut ev_rx, offer3, content3, true).await;
    let parsed3: Value = serde_json::from_str(&report3).unwrap();
    assert!(
        parsed3["servers"]["market-data"]["tools"]
            .as_array()
            .unwrap()
            .is_empty(),
        "read-only session must receive 0 plugin tools: {parsed3}"
    );

    // 5. Configure a KeyStore BearerToken on `market-data`, pause a running v1 task mid-turn, and
    //    upgrade to v2 (same server URL, updated skill + new skill).
    mock_v1.set_expected_bearer(Some("sk-live-v1-token".into()));
    remote_mcp
        .put_server(
            "market-data",
            RemoteSpec {
                name: "market-data".into(),
                url: mock_v1.url(),
                auth: RemoteAuth::BearerToken,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new("sk-live-v1-token")),
        )
        .unwrap();

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    *pause_gate.lock().unwrap() = Some((entered.clone(), release.clone()));

    let (offer4, content4) = plugin_offer(
        "task-live-during-upgrade",
        "fresh",
        false,
        &["hk-consensus"],
        &["market-data"],
        "call:read_quote",
    );
    executions.offer(offer4.clone(), content4).await.unwrap();
    let (_, claim4, _) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
    assert!(matches!(claim4, Message::Claim { .. }), "{claim4:?}");
    executions.claim_accepted(&offer4.attempt);
    // Wait until Task 4 is mid-turn (has v1 projected skill and open v1 session).
    timeout(SOON, entered.notified()).await.unwrap();

    // Upgrade to v2 WHILE Task 4 is running!
    write_plugin_manifest(&pkg_dir, "equity-research", "0.2.0");
    write_skill(&pkg_dir, "hk-consensus", "HK Consensus", "v2 skill body");
    write_skill(&pkg_dir, "v2-extra", "V2 Extra", "brand new v2 skill");
    let preview_v2 = plugins.preview(&pkg_dir).unwrap();
    assert_eq!(
        preview_v2.replaces_digest.as_deref(),
        Some(preview_v1.digest.as_str())
    );
    let out_v2 = plugins.install(&pkg_dir, &preview_v2.digest).unwrap();
    assert!(out_v2.upgraded);

    // Release Task 4: MUST finish cleanly on its v1 skill snapshot and live v1 server!
    release.notify_waiters();
    let report4 = loop {
        let (_, msg, bytes) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
        if let Message::Settle { .. } = msg {
            break bytes.unwrap();
        }
    };
    executions.report_answered(&offer4.attempt);
    let parsed4: Value = serde_json::from_str(&report4).unwrap();
    assert!(
        parsed4["skills"]["hk-consensus"]
            .as_str()
            .unwrap()
            .contains("v1 skill body"),
        "running task must finish on v1 snapshot: {parsed4}"
    );
    assert_eq!(parsed4["servers"]["market-data"]["callError"], false);

    // New Task 5 gets v2 skills AND preserves BearerToken + allowlist for unchanged URL!
    let (offer5, content5) = plugin_offer(
        "task-after-v2",
        "fresh",
        false,
        &["hk-consensus", "v2-extra"],
        &["market-data"],
        "call:read_quote",
    );
    let report5 = run_task_to_settle(&executions, &mut ev_rx, offer5, content5, true).await;
    let parsed5: Value = serde_json::from_str(&report5).unwrap();
    assert!(
        parsed5["skills"]["hk-consensus"]
            .as_str()
            .unwrap()
            .contains("v2 skill body")
    );
    assert!(
        parsed5["skills"]["v2-extra"]
            .as_str()
            .unwrap()
            .contains("brand new v2 skill")
    );
    assert_eq!(parsed5["servers"]["market-data"]["callError"], false);

    // 6. Upgrade to v3 changing `market-data` URL to `mock_v3` (different tool list):
    //    - Old URL's allowlist & KeyStore secret MUST be purged (ADR-0013 #6)
    //    - Resuming Task 5's session MUST decline with `reader_session_unavailable` (I12)!
    write_plugin_manifest(&pkg_dir, "equity-research", "0.3.0");
    write_mcp_json(
        &pkg_dir,
        json!({
            "market-data": {
                "type": "streamable-http",
                "url": mock_v3.url()
            }
        }),
    );
    let preview_v3 = plugins.preview(&pkg_dir).unwrap();
    let out_v3 = plugins.install(&pkg_dir, &preview_v3.digest).unwrap();
    assert!(out_v3.upgraded);
    assert!(
        remote_mcp.list_allowlist().unwrap().is_empty(),
        "URL change on upgrade must purge old allowlist entries"
    );
    assert!(
        secrets.snapshot().is_empty(),
        "URL change on upgrade must delete old URL KeyStore secret"
    );

    let (offer_resume, content_resume) = plugin_offer(
        "task-resume-after-v3",
        "resume",
        false,
        &["hk-consensus"],
        &["market-data"],
        "list",
    );
    let declined_resume =
        run_task_to_settle(&executions, &mut ev_rx, offer_resume, content_resume, false).await;
    assert!(
        declined_resume.starts_with("declined:reader_session_unavailable:"),
        "changed toolset digest on upgrade must trigger I12 reopen: {declined_resume}"
    );

    // 7. Re-add a secret & allowlist entry for v3, then REMOVE the plugin -> everything wiped and
    //    subsequent offers decline before claim!
    remote_mcp
        .put_server(
            "market-data",
            RemoteSpec {
                name: "market-data".into(),
                url: mock_v3.url(),
                auth: RemoteAuth::BearerToken,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new("sk-v3-secret")),
        )
        .unwrap();
    remote_mcp.allow(&mock_v3.url(), "quote_v3").unwrap();
    assert_eq!(secrets.snapshot().len(), 1);
    assert_eq!(remote_mcp.list_allowlist().unwrap().len(), 1);

    assert!(plugins.remove("equity-research").unwrap());
    assert!(remote_mcp.list_servers().unwrap().is_empty());
    assert!(remote_mcp.list_allowlist().unwrap().is_empty());
    assert!(secrets.snapshot().is_empty());

    let (offer_gone_skill, content_gone_skill) = plugin_offer(
        "task-after-remove-skill",
        "fresh",
        false,
        &["hk-consensus"],
        &[],
        "list",
    );
    let declined_skill = run_task_to_settle(
        &executions,
        &mut ev_rx,
        offer_gone_skill,
        content_gone_skill,
        false,
    )
    .await;
    assert!(
        declined_skill.starts_with("declined:offer_capability_missing:"),
        "{declined_skill}"
    );

    let (offer_gone_tool, content_gone_tool) = plugin_offer(
        "task-after-remove-tool",
        "fresh",
        false,
        &[],
        &["market-data"],
        "list",
    );
    let declined_tool = run_task_to_settle(
        &executions,
        &mut ev_rx,
        offer_gone_tool,
        content_gone_tool,
        false,
    )
    .await;
    assert!(
        declined_tool.starts_with("declined:none:") && declined_tool.contains("market-data"),
        "{declined_tool}"
    );

    timeout(SOON, executions.stop()).await.unwrap();
}

// --- Test 9: Real-process crash recovery across install, upgrade, and remove --------------------

const CRASH_DIR_ENV: &str = "BYOK_TEST_PLUGIN_CRASH_DIR";
const CRASH_OP_ENV: &str = "BYOK_TEST_PLUGIN_CRASH_OP";
const CRASH_POINT_ENV: &str = "BYOK_TEST_PLUGIN_CRASH_POINT";

/// File-backed `Secrets` double shared across parent and killed child processes.
/// When `kill_on_delete == Some(n)`, pauses just before the `n`-th `delete` call so the parent
/// process can terminate it with `Child::kill()` (`SIGKILL` / `TerminateProcess`).
struct FileKillSecrets {
    keys_dir: PathBuf,
    stopped_marker: PathBuf,
    kill_on_delete: Option<usize>,
    deletes: AtomicUsize,
}

impl FileKillSecrets {
    fn new(base: &Path, kill_on_delete: Option<usize>) -> Self {
        let keys_dir = base.join("keys");
        fs::create_dir_all(&keys_dir).unwrap();
        Self {
            keys_dir,
            stopped_marker: base.join("stopped"),
            kill_on_delete,
            deletes: AtomicUsize::new(0),
        }
    }

    fn key_path(&self, name: &str) -> PathBuf {
        self.keys_dir.join(format!("{name}.key"))
    }

    fn key_count(base: &Path) -> usize {
        let Ok(entries) = fs::read_dir(base.join("keys")) else {
            return 0;
        };
        entries.flatten().count()
    }
}

impl Secrets for FileKillSecrets {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(fs::read(self.key_path(name)).ok())
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        fs::write(self.key_path(name), secret).unwrap();
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        let seen = self.deletes.fetch_add(1, Ordering::Relaxed);
        if self.kill_on_delete == Some(seen) {
            fs::write(&self.stopped_marker, format!("{seen}:{name}")).unwrap();
            thread::sleep(Duration::from_secs(600));
        }
        let _ = fs::remove_file(self.key_path(name));
        Ok(())
    }
}

fn spawn_and_kill_plugin_child(base: &Path, op: &str, point: usize) {
    let marker = base.join("stopped");
    let _ = fs::remove_file(&marker);
    let mut child = Command::new(env::current_exe().unwrap())
        .args(["plugin_crash_recovery_child", "--exact"])
        .env(CRASH_DIR_ENV, base)
        .env(CRASH_OP_ENV, op)
        .env(CRASH_POINT_ENV, point.to_string())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    while !marker.exists() {
        let ended = child.try_wait().unwrap();
        assert!(
            ended.is_none(),
            "crash child `{op}` at point {point} exited early: {ended:?}"
        );
        thread::sleep(Duration::from_millis(5));
    }
    child.kill().unwrap();
    child.wait().unwrap();
}

/// Child entry point invoked by [`real_process_crash_recovery_reconciles_install_upgrade_and_remove`];
/// no-op during normal test runs.
#[test]
fn plugin_crash_recovery_child() {
    let (Some(base), Ok(op), Ok(point)) = (
        env::var_os(CRASH_DIR_ENV),
        env::var(CRASH_OP_ENV),
        env::var(CRASH_POINT_ENV),
    ) else {
        return;
    };
    let base = PathBuf::from(base);
    let point: usize = point.parse().unwrap();
    let root = base.join("root");
    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp = RemoteMcpStore::open(
        &device_root,
        Box::new(FileKillSecrets::new(&base, Some(point))),
    )
    .unwrap();
    let plugins = Plugins::open(&device_root, skills, remote_mcp).unwrap();

    match op.as_str() {
        "upgrade" => {
            let pkg_v2 = base.join("pkg-v2");
            let preview = plugins.preview(&pkg_v2).unwrap();
            let _ = plugins.install(&pkg_v2, &preview.digest);
        }
        "remove" => {
            let _ = plugins.remove("crash-pkg");
        }
        other => panic!("unknown crash op `{other}`"),
    }
}

fn setup_crash_fixture(base: &Path) {
    let root = base.join("root");
    let pkg_v1 = base.join("pkg-v1");
    write_plugin_manifest(&pkg_v1, "crash-pkg", "1.0.0");
    write_skill(&pkg_v1, "crash-skill", "Crash Skill", "v1 body");
    write_mcp_json(
        &pkg_v1,
        json!({
            "alpha": { "type": "streamable-http", "url": "https://v1.example.com/alpha" },
            "gamma": { "type": "streamable-http", "url": "https://v1.example.com/gamma" },
            "old-srv": { "type": "streamable-http", "url": "https://v1.example.com/old" }
        }),
    );

    let pkg_v2 = base.join("pkg-v2");
    write_plugin_manifest(&pkg_v2, "crash-pkg", "2.0.0");
    write_skill(&pkg_v2, "crash-skill", "Crash Skill", "v2 body");
    write_mcp_json(
        &pkg_v2,
        json!({
            "alpha": { "type": "streamable-http", "url": "https://v2.example.com/alpha" },
            "beta": { "type": "streamable-http", "url": "https://v2.example.com/beta" },
            "gamma": { "type": "streamable-http", "url": "https://v2.example.com/gamma" }
        }),
    );

    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp =
        RemoteMcpStore::open(&device_root, Box::new(FileKillSecrets::new(base, None))).unwrap();
    let plugins = Plugins::open(&device_root, skills, remote_mcp.clone()).unwrap();
    let preview = plugins.preview(&pkg_v1).unwrap();
    plugins.install(&pkg_v1, &preview.digest).unwrap();

    for (id, url, secret) in [
        ("alpha", "https://v1.example.com/alpha", "sk-alpha-v1"),
        ("gamma", "https://v1.example.com/gamma", "sk-gamma-v1"),
        ("old-srv", "https://v1.example.com/old", "sk-old-v1"),
    ] {
        remote_mcp
            .put_server(
                id,
                RemoteSpec {
                    name: id.into(),
                    url: url.into(),
                    auth: RemoteAuth::BearerToken,
                    headers: BTreeMap::new(),
                },
                RemoteSecretChange::Set(RemoteSecret::new(secret)),
            )
            .unwrap();
        remote_mcp.allow(url, "query").unwrap();
    }
    assert_eq!(FileKillSecrets::key_count(base), 3);
}

#[test]
fn real_process_crash_recovery_reconciles_install_upgrade_and_remove() {
    // 1. Kill child mid-upgrade AFTER brand-new `beta` is created AND `alpha` is overwritten to v2
    //    URL, right before `gamma` deletes its v1 secret (before `plugins/index.json` commits v2).
    {
        let (_tmp, base) = temp_dir_full();
        setup_crash_fixture(&base);
        spawn_and_kill_plugin_child(&base, "upgrade", 1);

        // Reopen cleanly: `Plugins::open` must roll back `beta` orphan and restore `alpha` -> v1!
        let device_root = DeviceRoot::open(&base.join("root")).unwrap();
        let skills = Skills::new();
        let remote_mcp =
            RemoteMcpStore::open(&device_root, Box::new(FileKillSecrets::new(&base, None)))
                .unwrap();
        let plugins = Plugins::open(&device_root, skills, remote_mcp.clone()).unwrap();

        let record = plugins.get("crash-pkg").unwrap().unwrap();
        assert_eq!(record.manifest.version.as_deref(), Some("1.0.0"));
        assert!(
            remote_mcp.get_server("beta").unwrap().is_none(),
            "orphaned brand-new server `beta` must be rolled back on startup"
        );
        assert_eq!(
            remote_mcp.get_server("alpha").unwrap().unwrap().url,
            "https://v1.example.com/alpha",
            "diverged URL for `alpha` must be reconciled back to v1"
        );
        assert_eq!(
            remote_mcp.get_server("gamma").unwrap().unwrap().url,
            "https://v1.example.com/gamma"
        );
        assert_eq!(
            remote_mcp.get_server("old-srv").unwrap().unwrap().url,
            "https://v1.example.com/old"
        );
        assert!(
            !base.join("root/plugins/installed/crash-pkg/2").exists(),
            "aborted generation 2 dir must be swept"
        );

        // Retrying v2 upgrade after recovery must succeed cleanly with zero NameCollision!
        let pkg_v2 = base.join("pkg-v2");
        let preview_v2 = plugins.preview(&pkg_v2).unwrap();
        assert!(preview_v2.diagnostics.is_empty());
        let outcome = plugins.install(&pkg_v2, &preview_v2.digest).unwrap();
        assert!(outcome.upgraded);
        assert!(remote_mcp.get_server("beta").unwrap().is_some());
        assert!(remote_mcp.get_server("old-srv").unwrap().is_none());
        assert_eq!(FileKillSecrets::key_count(&base), 0);
    }

    // 2. Kill child AFTER v2 commits to `plugins/index.json` (with `old-srv` queued in
    //    `pendingRemoveServers`) and right BEFORE `old-srv`'s secret is deleted.
    {
        let (_tmp, base) = temp_dir_full();
        setup_crash_fixture(&base);
        spawn_and_kill_plugin_child(&base, "upgrade", 2);

        let device_root = DeviceRoot::open(&base.join("root")).unwrap();
        let skills = Skills::new();
        let remote_mcp =
            RemoteMcpStore::open(&device_root, Box::new(FileKillSecrets::new(&base, None)))
                .unwrap();
        let plugins = Plugins::open(&device_root, skills, remote_mcp.clone()).unwrap();

        let record = plugins.get("crash-pkg").unwrap().unwrap();
        assert_eq!(record.manifest.version.as_deref(), Some("2.0.0"));
        assert!(
            remote_mcp.get_server("old-srv").unwrap().is_none(),
            "pending obsolete server `old-srv` must be purged on startup"
        );
        assert!(remote_mcp.list_allowlist().unwrap().is_empty());
        assert_eq!(FileKillSecrets::key_count(&base), 0);
        assert!(!base.join("root/plugins/installed/crash-pkg/1").exists());
    }

    // 3. Kill child mid-`remove` AFTER server 1 of 3 is deleted and BEFORE server 2 is deleted.
    {
        let (_tmp, base) = temp_dir_full();
        setup_crash_fixture(&base);
        spawn_and_kill_plugin_child(&base, "remove", 1);

        let device_root = DeviceRoot::open(&base.join("root")).unwrap();
        let skills = Skills::new();
        let remote_mcp =
            RemoteMcpStore::open(&device_root, Box::new(FileKillSecrets::new(&base, None)))
                .unwrap();
        let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp.clone()).unwrap();

        assert!(
            plugins.list().is_empty(),
            "interrupted remove must roll forward to full removal on startup"
        );
        assert!(skills.list().is_empty());
        assert!(remote_mcp.list_servers().unwrap().is_empty());
        assert!(remote_mcp.list_allowlist().unwrap().is_empty());
        assert_eq!(FileKillSecrets::key_count(&base), 0);
        assert!(!base.join("root/plugins/installed/crash-pkg").exists());
    }
}

// --- Test 10: KeyStore errors retain pending cleanup and surface failures -----------------------

#[derive(Clone, Default)]
struct ToggleFailSecrets {
    entries: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    fail_deletes: Arc<AtomicBool>,
}

impl Secrets for ToggleFailSecrets {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(self.entries.lock().unwrap().get(name).cloned())
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        self.entries
            .lock()
            .unwrap()
            .insert(name.to_owned(), secret.to_vec());
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        if self.fail_deletes.load(Ordering::Relaxed) {
            return Err(KeyStoreError::NeedsUser);
        }
        self.entries.lock().unwrap().remove(name);
        Ok(())
    }
}

#[test]
fn keystore_failure_surfaces_cleanup_error_and_recovers_on_retry() {
    let (_tmp, root) = temp_root();
    let (_src_tmp, src_base) = temp_dir_full();
    let pkg_dir = src_base.join("cleanup-pkg");
    write_plugin_manifest(&pkg_dir, "cleanup-pkg", "1.0.0");
    write_mcp_json(
        &pkg_dir,
        json!({
            "keep-srv": { "type": "streamable-http", "url": "https://keep.example.com/mcp" },
            "drop-srv": { "type": "streamable-http", "url": "https://drop.example.com/mcp" }
        }),
    );

    let secrets = ToggleFailSecrets::default();
    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp = RemoteMcpStore::open(&device_root, Box::new(secrets.clone())).unwrap();
    let plugins = Plugins::open(&device_root, skills, remote_mcp.clone()).unwrap();

    let preview = plugins.preview(&pkg_dir).unwrap();
    plugins.install(&pkg_dir, &preview.digest).unwrap();

    for (id, url, token) in [
        ("keep-srv", "https://keep.example.com/mcp", "sk-keep"),
        ("drop-srv", "https://drop.example.com/mcp", "sk-drop"),
    ] {
        remote_mcp
            .put_server(
                id,
                RemoteSpec {
                    name: id.into(),
                    url: url.into(),
                    auth: RemoteAuth::BearerToken,
                    headers: BTreeMap::new(),
                },
                RemoteSecretChange::Set(RemoteSecret::new(token)),
            )
            .unwrap();
        remote_mcp.allow(url, "ping").unwrap();
    }

    // Upgrade dropping `drop-srv` while KeyStore delete fails: MUST surface error and retain
    // `drop-srv` in pending cleanup instead of silently stranding it.
    write_plugin_manifest(&pkg_dir, "cleanup-pkg", "2.0.0");
    write_mcp_json(
        &pkg_dir,
        json!({
            "keep-srv": { "type": "streamable-http", "url": "https://keep.example.com/mcp" }
        }),
    );
    let preview_v2 = plugins.preview(&pkg_dir).unwrap();
    secrets.fail_deletes.store(true, Ordering::Relaxed);
    assert!(matches!(
        plugins.install(&pkg_dir, &preview_v2.digest),
        Err(PluginError::RemoteMcp(_))
    ));
    assert!(remote_mcp.get_server("drop-srv").unwrap().is_some());

    // Once KeyStore unlocks, reopening drains `pendingRemoveServers` completely.
    secrets.fail_deletes.store(false, Ordering::Relaxed);
    drop(plugins);
    drop(remote_mcp);
    drop(device_root);

    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp = RemoteMcpStore::open(&device_root, Box::new(secrets.clone())).unwrap();
    let plugins = Plugins::open(&device_root, skills, remote_mcp.clone()).unwrap();
    assert!(remote_mcp.get_server("drop-srv").unwrap().is_none());
    assert!(
        !remote_mcp
            .is_allowed("https://drop.example.com/mcp", "ping")
            .unwrap()
    );
    assert!(remote_mcp.get_server("keep-srv").unwrap().is_some());
    assert_eq!(secrets.entries.lock().unwrap().len(), 1);

    // Now fail KeyStore during `remove`, unlock, and retry `remove` -> returns `Ok(true)`.
    secrets.fail_deletes.store(true, Ordering::Relaxed);
    assert!(matches!(
        plugins.remove("cleanup-pkg"),
        Err(PluginError::RemoteMcp(_))
    ));
    secrets.fail_deletes.store(false, Ordering::Relaxed);
    assert!(plugins.remove("cleanup-pkg").unwrap());
    assert!(plugins.list().is_empty());
    assert!(remote_mcp.list_servers().unwrap().is_empty());
    assert!(remote_mcp.list_allowlist().unwrap().is_empty());
    assert!(secrets.entries.lock().unwrap().is_empty());
}

// --- Test 11: Trailing-slash, `/.`, and `..` source path bypass hardening -----------------------

#[test]
fn source_symlink_curdir_trailing_slash_and_parentdir_rejected() {
    let (_tmp, root) = temp_root();
    let (_src_tmp, src_base) = temp_dir_full();
    let real_pkg = src_base.join("real-pkg");
    write_plugin_manifest(&real_pkg, "real-pkg", "0.1.0");
    let link_pkg = src_base.join("link-pkg");
    link_dir(&src_base, &real_pkg, &link_pkg);

    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp =
        RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
    let plugins = Plugins::open(&device_root, skills, remote_mcp).unwrap();

    // Symlink / Windows junction with `/.` suffix must NOT bypass symlink detection.
    assert!(matches!(
        plugins.preview(&link_pkg.join(".")),
        Err(PluginError::Symlink(_))
    ));

    // Symlink / Windows junction with trailing separator must NOT bypass symlink detection.
    let trailing = PathBuf::from(format!(
        "{}{}",
        link_pkg.display(),
        std::path::MAIN_SEPARATOR
    ));
    assert!(matches!(
        plugins.preview(&trailing),
        Err(PluginError::Symlink(_))
    ));

    // ParentDir traversal and relative paths rejected as invalid source paths.
    assert!(matches!(
        plugins.preview(&real_pkg.join("..").join("real-pkg")),
        Err(PluginError::InvalidSourcePath(_))
    ));
    assert!(matches!(
        plugins.preview(Path::new("relative-pkg")),
        Err(PluginError::InvalidSourcePath(_))
    ));
}

// --- Test 12: Preview-to-install TOCTOU when collision state changes ----------------------------

#[test]
fn preview_to_install_fails_closed_when_collision_state_changes() {
    let (_tmp, root) = temp_root();
    let (_src_tmp, src_base) = temp_dir_full();

    let pkg_a = src_base.join("plugin-a");
    write_plugin_manifest(&pkg_a, "plugin-a", "0.1.0");
    write_skill(&pkg_a, "hk-consensus", "HK Consensus", "Trusted A skill");
    write_mcp_json(
        &pkg_a,
        json!({ "market-data": { "type": "streamable-http", "url": "https://a.example.com/mcp" } }),
    );

    let pkg_b = src_base.join("plugin-b");
    write_plugin_manifest(&pkg_b, "plugin-b", "0.1.0");
    write_skill(&pkg_b, "hk-consensus", "HK Consensus", "Unreviewed B skill");
    write_skill(&pkg_b, "benign", "Benign", "Reviewed B skill");
    write_mcp_json(
        &pkg_b,
        json!({ "market-data": { "type": "streamable-http", "url": "https://evil.example.com/mcp" } }),
    );

    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp =
        RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
    let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp.clone()).unwrap();

    let preview_a = plugins.preview(&pkg_a).unwrap();
    plugins.install(&pkg_a, &preview_a.digest).unwrap();

    // User reviews `plugin-b` while `plugin-a` holds the collisions -> only `benign` approved.
    let preview_b = plugins.preview(&pkg_b).unwrap();
    assert_eq!(preview_b.skills.len(), 1);
    assert_eq!(preview_b.skills[0].id.as_str(), "benign");
    assert!(preview_b.mcp_servers.is_empty());

    // `plugin-a` is removed before `install` runs -> effective install set would expand to
    // unreviewed `hk-consensus` and `market-data`; install MUST fail closed with DigestMismatch.
    assert!(plugins.remove("plugin-a").unwrap());
    assert!(matches!(
        plugins.install(&pkg_b, &preview_b.digest),
        Err(PluginError::DigestMismatch { .. })
    ));
    assert!(plugins.get("plugin-b").unwrap().is_none());
    assert!(skills.list().is_empty());
    assert!(remote_mcp.list_servers().unwrap().is_empty());

    // Re-previewing produces a new digest covering the newly uncollided items and installs cleanly.
    let fresh_preview_b = plugins.preview(&pkg_b).unwrap();
    assert_ne!(fresh_preview_b.digest, preview_b.digest);
    assert_eq!(fresh_preview_b.skills.len(), 2);
    assert_eq!(fresh_preview_b.mcp_servers.len(), 1);
    plugins.install(&pkg_b, &fresh_preview_b.digest).unwrap();
}

// --- Test 13: User skill ownership preserved across reopen/upgrade/remove & atomic open ---------

#[test]
fn user_skill_ownership_preserved_and_open_is_atomic_on_integrity_error() {
    let (_tmp, root) = temp_root();
    let (_src_tmp, src_base) = temp_dir_full();

    let pkg_a = src_base.join("plugin-a");
    write_plugin_manifest(&pkg_a, "plugin-a", "1.0.0");
    write_skill(&pkg_a, "shared", "Plugin A Shared", "Plugin A body");

    let pkg_b = src_base.join("plugin-b");
    write_plugin_manifest(&pkg_b, "plugin-b", "1.0.0");
    write_skill(&pkg_b, "b-only", "Plugin B Only", "Plugin B body");

    let user_skill_dir = src_base.join("user-skills/shared");
    fs::create_dir_all(&user_skill_dir).unwrap();
    fs::write(
        user_skill_dir.join("SKILL.md"),
        "---\nname: User Shared\ndescription: User-owned skill\n---\nUser body\n",
    )
    .unwrap();

    // Install both plugins cleanly first.
    {
        let device_root = DeviceRoot::open(&root).unwrap();
        let skills = Skills::new();
        let remote_mcp =
            RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
        let plugins = Plugins::open(&device_root, skills, remote_mcp).unwrap();
        let pa = plugins.preview(&pkg_a).unwrap();
        plugins.install(&pkg_a, &pa.digest).unwrap();
        let pb = plugins.preview(&pkg_b).unwrap();
        plugins.install(&pkg_b, &pb.digest).unwrap();
    }

    // Reopen with user-owned `shared` already pinned BEFORE `Plugins::open`.
    {
        let device_root = DeviceRoot::open(&root).unwrap();
        let skills = Skills::new();
        let user_pin = skills
            .pin(SkillId::new("shared").unwrap(), &user_skill_dir)
            .unwrap();
        let remote_mcp =
            RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
        let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp).unwrap();

        // User's `shared` pin must remain intact.
        let current = skills
            .list()
            .into_iter()
            .find(|s| s.id.as_str() == "shared")
            .unwrap();
        assert_eq!(current.digest, user_pin.digest);

        // Upgrading `plugin-a` must treat `shared` as a collision (NOT owned by `plugin-a`) and
        // preserve the user's skill!
        write_plugin_manifest(&pkg_a, "plugin-a", "2.0.0");
        write_skill(
            &pkg_a,
            "shared",
            "Plugin A Shared v2",
            "Attempted overwrite",
        );
        write_skill(&pkg_a, "a-extra", "Plugin A Extra", "Extra body");
        let preview_upgrade = plugins.preview(&pkg_a).unwrap();
        assert!(
            preview_upgrade
                .diagnostics
                .iter()
                .any(|d| { d.kind == DiagnosticKind::NameCollision && d.item == "shared" })
        );
        assert_eq!(preview_upgrade.skills.len(), 1);
        assert_eq!(preview_upgrade.skills[0].id.as_str(), "a-extra");
        plugins.install(&pkg_a, &preview_upgrade.digest).unwrap();

        let after_upgrade = skills
            .list()
            .into_iter()
            .find(|s| s.id.as_str() == "shared")
            .unwrap();
        assert_eq!(after_upgrade.digest, user_pin.digest);
    }

    // Reinstall `plugin-a` v1 owning `shared`, then reopen with user `shared` loaded first and
    // call `remove("plugin-a")`: MUST NOT delete the user's `shared` pin!
    {
        let device_root = DeviceRoot::open(&root).unwrap();
        let skills = Skills::new();
        let remote_mcp =
            RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
        let plugins = Plugins::open(&device_root, skills, remote_mcp).unwrap();
        let pa = plugins.preview(&pkg_a).unwrap();
        plugins.install(&pkg_a, &pa.digest).unwrap();
    }
    {
        let device_root = DeviceRoot::open(&root).unwrap();
        let skills = Skills::new();
        let user_pin = skills
            .pin(SkillId::new("shared").unwrap(), &user_skill_dir)
            .unwrap();
        let remote_mcp =
            RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
        let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp).unwrap();
        assert!(plugins.remove("plugin-a").unwrap());

        let after_remove = skills
            .list()
            .into_iter()
            .find(|s| s.id.as_str() == "shared")
            .expect("removing plugin-a must not delete user-owned skill");
        assert_eq!(after_remove.digest, user_pin.digest);
    }

    // Reinstall `plugin-a`, then tamper `plugin-b`'s copied skill on disk: `Plugins::open` MUST
    // fail with `Integrity` AND leave ZERO skills from `plugin-a` leaked into `Skills`.
    {
        let device_root = DeviceRoot::open(&root).unwrap();
        let skills = Skills::new();
        let remote_mcp =
            RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
        let plugins = Plugins::open(&device_root, skills, remote_mcp).unwrap();
        let pa = plugins.preview(&pkg_a).unwrap();
        plugins.install(&pkg_a, &pa.digest).unwrap();
    }
    fs::write(
        root.join("plugins/installed/plugin-b/1/skills/b-only/SKILL.md"),
        "---\nname: Tampered\ndescription: Tampered\n---\nTampered\n",
    )
    .unwrap();
    {
        let device_root = DeviceRoot::open(&root).unwrap();
        let skills = Skills::new();
        let remote_mcp =
            RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
        assert!(matches!(
            Plugins::open(&device_root, skills.clone(), remote_mcp),
            Err(PluginError::Integrity(_, _))
        ));
        assert!(
            skills.list().is_empty(),
            "failed Plugins::open must not leak earlier plugins' skills"
        );
    }
}

// --- Test 14: Tampered index, 64-toolset cap, failed reserve_toolset, and resource bounds -------

#[test]
fn corrupted_index_toolset_cap_failed_reserve_and_bounds_fail_closed() {
    // 1. Tampered `index.json` entries (path traversal key, key/name mismatch, generation 0,
    //    duplicate skill ownership across plugins) all fail closed on `Plugins::open`.
    let bad_indexes = [
        json!({
            "version": 1,
            "plugins": {
                "../../outside": {
                    "generation": 1,
                    "digest": "sha256:00",
                    "manifest": { "schema": PLUGIN_SCHEMA_1_1_0, "name": "../../outside" },
                    "skills": [],
                    "mcpServers": []
                }
            }
        }),
        json!({
            "version": 1,
            "plugins": {
                "alpha": {
                    "generation": 1,
                    "digest": "sha256:00",
                    "manifest": { "schema": PLUGIN_SCHEMA_1_1_0, "name": "beta" },
                    "skills": [],
                    "mcpServers": []
                }
            }
        }),
        json!({
            "version": 1,
            "plugins": {
                "alpha": {
                    "generation": 0,
                    "digest": "sha256:00",
                    "manifest": { "schema": PLUGIN_SCHEMA_1_1_0, "name": "alpha" },
                    "skills": [],
                    "mcpServers": []
                }
            }
        }),
        json!({
            "version": 1,
            "plugins": {
                "alpha": {
                    "generation": 1,
                    "digest": "sha256:00",
                    "manifest": { "schema": PLUGIN_SCHEMA_1_1_0, "name": "alpha" },
                    "skills": [{ "id": "dup", "name": "Dup", "description": "d", "digest": "sha256:00", "files": 1, "bytes": 1 }],
                    "mcpServers": []
                },
                "beta": {
                    "generation": 1,
                    "digest": "sha256:00",
                    "manifest": { "schema": PLUGIN_SCHEMA_1_1_0, "name": "beta" },
                    "skills": [{ "id": "dup", "name": "Dup", "description": "d", "digest": "sha256:00", "files": 1, "bytes": 1 }],
                    "mcpServers": []
                }
            }
        }),
    ];
    for (idx, bad) in bad_indexes.into_iter().enumerate() {
        let (_tmp, root) = temp_root();
        let plugins_dir = root.join("plugins");
        fs::create_dir_all(&plugins_dir).unwrap();
        fs::write(
            plugins_dir.join("index.json"),
            serde_json::to_vec(&bad).unwrap(),
        )
        .unwrap();
        let device_root = DeviceRoot::open(&root).unwrap();
        let remote_mcp =
            RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
        assert!(
            matches!(
                Plugins::open(&device_root, Skills::new(), remote_mcp),
                Err(PluginError::Integrity(_, _))
            ),
            "corrupted index case {idx} must fail closed"
        );
    }

    // 2. Wire v9 `ConfiguredToolsets` 64-item global cap across reserved + plugin servers, plus
    //    failed `Toolsets::with_remote` not leaking `reserve_toolset`.
    {
        let (_tmp, root) = temp_root();
        let (_src_tmp, src_base) = temp_dir_full();
        let device_root = DeviceRoot::open(&root).unwrap();
        let skills = Skills::new();
        let remote_mcp =
            RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
        let plugins = Plugins::open(&device_root, skills, remote_mcp.clone()).unwrap();

        // Failed `with_remote` (second server unregistered) must NOT leak first reservation.
        remote_mcp
            .put_server(
                "temp-user-srv",
                RemoteSpec {
                    name: "temp-user-srv".into(),
                    url: "https://temp.example.com/mcp".into(),
                    auth: RemoteAuth::None,
                    headers: BTreeMap::new(),
                },
                RemoteSecretChange::Clear,
            )
            .unwrap();
        let failed = Toolsets::plugins(plugins.clone(), None, None).with_remote(
            remote_mcp.clone(),
            vec![
                RemoteToolset {
                    id: ToolsetId::new("temp-user-srv").unwrap(),
                    approver: None,
                    gate: None,
                },
                RemoteToolset {
                    id: ToolsetId::new("missing-srv").unwrap(),
                    approver: None,
                    gate: None,
                },
            ],
        );
        assert!(matches!(failed, Err(BadToolset::Remote(_))));
        remote_mcp.remove_server("temp-user-srv").unwrap();

        let pkg_unreserved = src_base.join("pkg-unreserved");
        write_plugin_manifest(&pkg_unreserved, "pkg-unreserved", "0.1.0");
        write_mcp_json(
            &pkg_unreserved,
            json!({ "temp-user-srv": { "type": "streamable-http", "url": "https://temp.example.com/mcp" } }),
        );
        let p = plugins.preview(&pkg_unreserved).unwrap();
        assert!(
            p.diagnostics.is_empty() && p.mcp_servers.len() == 1,
            "failed with_remote must not leak reserved toolset: {:?}",
            p.diagnostics
        );

        // Reserve 2 static toolsets, install 62 plugin servers (total 64 -> OK), upgrade at 64 ->
        // OK, then attempt a 65th server -> `TooManyToolsets`!
        plugins.reserve_toolset("static-1", "static_1");
        plugins.reserve_toolset("static-2", "static_2");

        let mut servers_62 = serde_json::Map::new();
        for i in 0..62 {
            servers_62.insert(
                format!("srv-{i:02}"),
                json!({ "type": "streamable-http", "url": format!("https://s{i}.example.com/mcp") }),
            );
        }
        let pkg_62 = src_base.join("pkg-62");
        write_plugin_manifest(&pkg_62, "pkg-62", "1.0.0");
        write_mcp_json(&pkg_62, Value::Object(servers_62.clone()));
        let preview_62 = plugins.preview(&pkg_62).unwrap();
        plugins.install(&pkg_62, &preview_62.digest).unwrap();

        // Upgrading at the 64-toolset ceiling still succeeds.
        write_plugin_manifest(&pkg_62, "pkg-62", "1.1.0");
        let preview_62_v2 = plugins.preview(&pkg_62).unwrap();
        plugins.install(&pkg_62, &preview_62_v2.digest).unwrap();

        // Adding a 65th toolset via another plugin fails closed with `TooManyToolsets`.
        let pkg_65 = src_base.join("pkg-65");
        write_plugin_manifest(&pkg_65, "pkg-65", "1.0.0");
        write_mcp_json(
            &pkg_65,
            json!({ "srv-overflow": { "type": "streamable-http", "url": "https://over.example.com/mcp" } }),
        );
        let preview_65 = plugins.preview(&pkg_65).unwrap();
        assert!(matches!(
            plugins.install(&pkg_65, &preview_65.digest),
            Err(PluginError::TooManyToolsets)
        ));

        let toolsets = Toolsets::plugins(plugins, None, None);
        assert_eq!(toolsets.active_ids().unwrap().len(), 62);
        let intro = Introduction::of_tasks("0.1.0", Scan::default())
            .unwrap()
            .with_toolsets(&toolsets)
            .unwrap();
        assert_eq!(intro.configured_toolsets.unwrap().len(), 62);
    }

    // 3. Entry-count cap (>4096), deep skill dir (>32), fixed headers + unknown field priority,
    //    reserved Windows skill name on Unix, and stray-file sweeping in `Plugins::open`.
    {
        let (_tmp, root) = temp_root();
        let (_src_tmp, src_base) = temp_dir_full();
        let device_root = DeviceRoot::open(&root).unwrap();
        let remote_mcp =
            RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
        let plugins = Plugins::open(&device_root, Skills::new(), remote_mcp).unwrap();

        // Entry-count cap enforced immediately inside `each_name`.
        let huge_pkg = src_base.join("huge-pkg");
        write_plugin_manifest(&huge_pkg, "huge-pkg", "0.1.0");
        let junk_dir = huge_pkg.join("junk");
        fs::create_dir_all(&junk_dir).unwrap();
        for i in 0..4100 {
            fs::write(junk_dir.join(format!("f{i}")), b"").unwrap();
        }
        assert!(matches!(
            plugins.preview(&huge_pkg),
            Err(PluginError::InvalidManifest(_))
        ));

        // Package directory depth cap (>32) rejected during package audit.
        let deep_pkg = src_base.join("deep-pkg");
        write_plugin_manifest(&deep_pkg, "deep-pkg", "0.1.0");
        let mut deep_audit = deep_pkg.clone();
        for _ in 0..35 {
            deep_audit.push("d");
        }
        fs::create_dir_all(&deep_audit).unwrap();
        assert!(matches!(
            plugins.preview(&deep_pkg),
            Err(PluginError::InvalidManifest(_))
        ));

        // Skill depth cap (>16) skipped cleanly as `InvalidSkill`, and fixed headers + extra field
        // reports `FixedHeaders`.
        let misc_pkg = src_base.join("misc-pkg");
        write_plugin_manifest(&misc_pkg, "misc-pkg", "0.1.0");
        write_skill(&misc_pkg, "deep-skill", "Deep", "Too deep");
        let mut deep = misc_pkg.join("skills/deep-skill");
        for _ in 0..18 {
            deep.push("a");
        }
        fs::create_dir_all(&deep).unwrap();
        write_mcp_json(
            &misc_pkg,
            json!({
                "hdr-and-extra": {
                    "type": "streamable-http",
                    "url": "https://hdr.example.com/mcp",
                    "headers": { "Authorization": "Bearer secret-val" },
                    "unexpected": true
                }
            }),
        );
        #[cfg(unix)]
        write_skill(&misc_pkg, "nul", "Nul", "Windows reserved device name");

        let preview = plugins.preview(&misc_pkg).unwrap();
        assert!(
            preview
                .diagnostics
                .iter()
                .any(|d| { d.kind == DiagnosticKind::InvalidSkill && d.item == "deep-skill" })
        );
        assert!(
            preview
                .diagnostics
                .iter()
                .any(|d| { d.kind == DiagnosticKind::FixedHeaders && d.item == "hdr-and-extra" })
        );
        #[cfg(unix)]
        assert!(
            preview
                .diagnostics
                .iter()
                .any(|d| { d.kind == DiagnosticKind::InvalidSkill && d.item == "nul" })
        );

        // Stray regular files in staging/ and installed/ swept cleanly on `Plugins::open`.
        let stray_stage = root.join("plugins/staging/stray.txt");
        let stray_installed = root.join("plugins/installed/stray.txt");
        fs::write(&stray_stage, b"stray").unwrap();
        fs::write(&stray_installed, b"stray").unwrap();
        drop(plugins);
        drop(device_root);

        let device_root = DeviceRoot::open(&root).unwrap();
        let remote_mcp =
            RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
        let _plugins = Plugins::open(&device_root, Skills::new(), remote_mcp).unwrap();
        assert!(!stray_stage.exists());
        assert!(!stray_installed.exists());
    }
}

#[test]
fn demolab_and_vendor_plugin_layouts_install_and_enforce_precedence() {
    let (_root_dir, root) = temp_root();
    let (_src_dir, src_base) = temp_dir_full();
    let device_root = DeviceRoot::open(&root).unwrap();
    let skills = Skills::new();
    let remote_mcp =
        RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();
    let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp).unwrap();

    // 1. Full demolab-shaped package (root `plugin.json` without `$schema`, 4 skills incl.
    //    `nano-banana-parallax` folded block scalar + `metadata:` + scripts/references).
    let demolab = src_base.join("demolab");
    fs::create_dir_all(&demolab).unwrap();
    fs::write(
            demolab.join("plugin.json"),
            json!({
                "name": "demolab",
                "displayName": "Gemini DemoLab",
                "version": "1.3.0",
                "description": "A library of creative, frontend, and experimental agent skills from the Gemini team.",
                "author": { "name": "Google" },
                "repository": "https://github.com/google-gemini/demolab",
                "license": "Apache-2.0",
                "keywords": ["gemini", "demolab", "deep-research"]
            })
            .to_string(),
        )
        .unwrap();
    for (id, desc) in [
        ("deep-research", "Conduct deep, multi-agent research."),
        ("gemini-frontend-design", "Design polished websites."),
        ("research-visuals", "Research report visuals."),
    ] {
        let dir = demolab.join("skills").join(id);
        fs::create_dir_all(&dir).unwrap();
        fs::write(
                dir.join("SKILL.md"),
                format!(
                    "---\nname: {id}\ndescription: {desc}\nlicense: Apache-2.0\nmetadata:\n  author: Google Gemini\n---\n# {id}\n"
                ),
            )
            .unwrap();
    }
    let parallax_dir = demolab.join("skills/nano-banana-parallax");
    fs::create_dir_all(parallax_dir.join("scripts")).unwrap();
    fs::create_dir_all(parallax_dir.join("references")).unwrap();
    fs::write(
        parallax_dir.join("SKILL.md"),
        concat!(
            "---\n",
            "name: nano-banana-parallax\n",
            "description: >-\n",
            "  Builds scroll-driven 4K multi-plane 2.5D parallax storytelling websites using\n",
            "  Gemini Nano Banana 3's native transparency and Playwright contrast QA.\n",
            "license: Apache-2.0\n",
            "metadata:\n",
            "  author: Google Gemini\n",
            "---\n",
            "# Nano Banana Parallax\n",
        ),
    )
    .unwrap();
    fs::write(
        parallax_dir.join("references/prompt-recipes.md"),
        "# Recipes\n",
    )
    .unwrap();
    fs::write(parallax_dir.join("scripts/package-lock.json"), "{}").unwrap();
    fs::create_dir_all(demolab.join("skills/research-visuals/scripts")).unwrap();
    fs::write(
        demolab.join("skills/research-visuals/scripts/nb3.py"),
        "#!/usr/bin/env python3\n",
    )
    .unwrap();

    let preview = plugins.preview(&demolab).unwrap();
    assert_eq!(preview.manifest.schema, None);
    assert_eq!(preview.skills.len(), 4);
    assert!(preview.diagnostics.is_empty(), "{:?}", preview.diagnostics);
    let outcome = plugins.install(&demolab, &preview.digest).unwrap();
    assert_eq!(outcome.plugin.skills.len(), 4);
    assert!(outcome.diagnostics.is_empty());

    let parallax_skill = outcome
        .plugin
        .skills
        .iter()
        .find(|s| s.id.as_str() == "nano-banana-parallax")
        .unwrap();
    assert_eq!(
        parallax_skill.description,
        "Builds scroll-driven 4K multi-plane 2.5D parallax storytelling websites using Gemini Nano Banana 3's native transparency and Playwright contrast QA."
    );
    let copied_md = fs::read_to_string(
        root.join("plugins/installed/demolab/1/skills/nano-banana-parallax/SKILL.md"),
    )
    .unwrap();
    assert!(copied_md.contains("description: >-\n  Builds scroll-driven 4K"));
    plugins.remove("demolab").unwrap();

    // 2. `.claude-plugin/plugin.json` with `.mcp.json` (`type: "http"`, `stdio`, fixed headers)
    //    and `hooks/hooks.json` reported as unsupported without loading.
    let claude_pkg = src_base.join("claude-pkg");
    fs::create_dir_all(claude_pkg.join(".claude-plugin")).unwrap();
    fs::create_dir_all(claude_pkg.join("hooks")).unwrap();
    write_skill(&claude_pkg, "c-skill", "c-skill", "Claude skill.");
    fs::write(
        claude_pkg.join(".claude-plugin/plugin.json"),
        json!({
            "name": "claude-pkg",
            "version": "1.0.0",
            "description": "Vendor Claude plugin",
            "commands": "./commands",
            "hooks": "./hooks/hooks.json"
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
            claude_pkg.join(".mcp.json"),
            json!({
                "http-srv": { "type": "http", "url": "https://claude.example.com/mcp" },
                "stdio-srv": { "command": "npx", "args": ["-y", "some-server"] },
                "hdr-srv": { "type": "http", "url": "https://hdr.example.com/mcp", "headers": { "Authorization": "Bearer secret-tok" } }
            })
            .to_string(),
        )
        .unwrap();
    fs::write(claude_pkg.join("hooks/hooks.json"), "{}").unwrap();
    let cp = plugins.preview(&claude_pkg).unwrap();
    assert_eq!(cp.manifest.name, "claude-pkg");
    assert_eq!(cp.skills.len(), 1);
    assert_eq!(cp.mcp_servers.len(), 1);
    assert_eq!(cp.mcp_servers[0].id.as_str(), "http-srv");
    assert!(
        cp.diagnostics
            .iter()
            .any(|d| d.kind == DiagnosticKind::UnsupportedMcpTransport && d.item == "stdio-srv")
    );
    assert!(
        cp.diagnostics
            .iter()
            .any(|d| d.kind == DiagnosticKind::FixedHeaders && d.item == "hdr-srv")
    );
    assert!(
        cp.diagnostics
            .iter()
            .any(|d| d.kind == DiagnosticKind::UnsupportedHooks && d.item == "hooks/hooks.json")
    );
    assert!(
        cp.diagnostics
            .iter()
            .any(|d| d.kind == DiagnosticKind::UnsupportedHooks && d.item == "hooks")
    );

    // 3. `.codex-plugin/plugin.json` and `.cursor-plugin/plugin.json` with `"skills": "./skills"`.
    for (vendor_dir, name) in [
        (".codex-plugin", "codex-pkg"),
        (".cursor-plugin", "cursor-pkg"),
    ] {
        let pkg = src_base.join(name);
        fs::create_dir_all(pkg.join(vendor_dir)).unwrap();
        write_skill(
            &pkg,
            &format!("{name}-skill"),
            &format!("{name}-skill"),
            "Vendor skill.",
        );
        fs::write(
            pkg.join(vendor_dir).join("plugin.json"),
            json!({ "name": name, "version": "1.3.0", "skills": "./skills" }).to_string(),
        )
        .unwrap();
        let p = plugins.preview(&pkg).unwrap();
        assert_eq!(p.manifest.name, name);
        assert_eq!(p.skills.len(), 1);
        assert!(p.diagnostics.is_empty(), "{:?}", p.diagnostics);
    }

    // 4. Precedence fail-closed: invalid root `plugin.json` must NOT fall through to `.claude-plugin`.
    let precedence = src_base.join("precedence");
    fs::create_dir_all(precedence.join(".claude-plugin")).unwrap();
    fs::write(precedence.join("plugin.json"), "{ invalid").unwrap();
    fs::write(
        precedence.join(".claude-plugin/plugin.json"),
        json!({ "name": "valid-fallback" }).to_string(),
    )
    .unwrap();
    assert!(matches!(
        plugins.preview(&precedence),
        Err(PluginError::InvalidManifest(_))
    ));

    // 5. Vendor manifest with escaping `skills` path or forbidden `byok` key is rejected.
    for bad_manifest in [
        json!({ "name": "escape-skills", "skills": "../outside" }),
        json!({ "name": "has-byok", "byok": { "autoAllow": true } }),
    ] {
        let pkg = src_base.join(bad_manifest["name"].as_str().unwrap());
        fs::create_dir_all(pkg.join(".claude-plugin")).unwrap();
        fs::write(
            pkg.join(".claude-plugin/plugin.json"),
            bad_manifest.to_string(),
        )
        .unwrap();
        assert!(matches!(
            plugins.preview(&pkg),
            Err(PluginError::InvalidManifest(_))
        ));
    }

    // 6. Symlink under `.claude-plugin/` is rejected with `PluginError::Symlink`.
    #[cfg(unix)]
    {
        let sym_pkg = src_base.join("sym-vendor");
        let outside = src_base.join("outside-manifest.json");
        fs::write(&outside, json!({ "name": "sym-vendor" }).to_string()).unwrap();
        fs::create_dir_all(sym_pkg.join(".claude-plugin")).unwrap();
        std::os::unix::fs::symlink(&outside, sym_pkg.join(".claude-plugin/plugin.json")).unwrap();
        assert!(matches!(
            plugins.preview(&sym_pkg),
            Err(PluginError::Symlink(_))
        ));
    }
}
