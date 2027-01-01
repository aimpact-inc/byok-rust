//! Drives pi-runtime, a program of its own, over the JSON lines of its host profile.
//!
//! pi only runs the loop around the model. It has no tools: it asks this process to run one of
//! [`crate::tools`] or of the Host, so no call gets past the [`ToolGate`](byok_runtime::ToolGate). It
//! reads nothing but the file that this module writes for it, and keeps the session in
//! [`Launch::state`].
//!
//! The model service charges less for the start of a request that it has seen before. So a session
//! always has the model, the tools and the instructions that it began with, see [`pinned`].

mod release;
mod service;
mod session;
mod subagent;
mod tools;

use crate::Driver;
use crate::tools::Tools;
use async_trait::async_trait;
use byok_kernel::Executor;
use byok_platform::process_tree::{OwnedTree, Pipes, ProcessTrees, Root, SpawnError};
use byok_runtime::{
    Control, ControlError, Descriptor, DiscoveredModel, Event, Found, Launch, OpenError,
    PrepareInput, PreparedOutput, Provider, ProviderAccess, ProviderKey, ProviderPreset,
    ProviderRoute, Runtime, SearchCapability, SearchCostClass, SearchFallback, SearchKeys,
    SearchRoute, Session, SessionRef, StillRunning, Unavailable, UnavailableCause, UserInput, pipe,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use session::Link;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use std::{fmt, fs, io};
use subagent::{SubagentConfig, SubagentRunner};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::{Instant, timeout};
use tools::{HostTools, PiTools};
use uuid::Uuid;

/// How long pi may take to end by itself.
const EXIT_WITHIN: Duration = Duration::from_secs(2);
/// Shorter natural-exit grace for the parent when subagents are active so concurrent forced
/// reaping of parent + subagents + bash trees keeps ample headroom inside `CLOSE_WITHIN`.
const EXIT_WITH_SUBAGENTS_WITHIN: Duration = Duration::from_secs(1);
const END_WITHIN: Duration = Duration::from_millis(1500);
/// How long a session may take to end, with pi and every tool. The rest of the time that the device
/// waits is for the end of this process.
const CLOSE_WITHIN: Duration = Duration::from_secs(4);
/// How long a one-shot `--list-providers` or `--list-models` call may take.
const DISCOVERY_WITHIN: Duration = Duration::from_secs(30);
/// Upper bound for one JSON catalog line returned by pi-runtime (matches pi's 4 MiB RPC limit).
const MAX_CATALOG_BYTES: usize = 4 * 1024 * 1024;
/// Upper bound enforced by pi-runtime on the startup search credential JSON payload.
const MAX_SEARCH_CREDENTIAL_BYTES: usize = 65_536;
/// Matches `pi-runtime`'s `MAX_EXTERNAL_TOOL_TIMEOUT_MS` (`external.rs`).
const PI_MAX_EXTERNAL_TOOL_TIMEOUT_MS: u64 = 24 * 60 * 60 * 1000;
const _: () = {
    assert!(EXIT_WITHIN.as_millis() + END_WITHIN.as_millis() < CLOSE_WITHIN.as_millis());
    assert!(CLOSE_WITHIN.as_millis() < pipe::CLOSE_WITHIN.as_millis());
};
/// How much of the end of stderr tells why pi did not start.
const REASON_BYTES: usize = 1024;

pub(crate) fn driver() -> Driver {
    Driver {
        descriptor: descriptor(),
        runtime: |trees| {
            Box::new(Pi {
                descriptor: descriptor(),
                trees,
                pin: Pin::Release,
            })
        },
    }
}

#[cfg(feature = "testing")]
pub(crate) fn unpinned_driver() -> Driver {
    Driver {
        descriptor: descriptor(),
        runtime: |trees| {
            Box::new(Pi {
                descriptor: descriptor(),
                trees,
                pin: Pin::Unpinned,
            })
        },
    }
}

#[derive(Clone, Copy, Debug)]
enum Pin {
    Release,
    #[cfg(feature = "testing")]
    Unpinned,
}

fn descriptor() -> Descriptor {
    let Ok(id) = Executor::new("pi") else {
        unreachable!("the id is not empty")
    };
    Descriptor {
        id,
        steer: true,
        resume: true,
        mcp_servers: true,
        tool_gate: true,
        provider_key: true,
        effort: true,
        instructions: true,
        file_scope: true,
        usage_per_request: true,
        read_only: true,
        provider: true,
        subscription: false,
        images: true,
        skills: true,
        search: true,
        search_capability: Some(SearchCapability {
            native_search: false,
            tool_channel: true,
            domain_filter: true,
            time_filter: true,
            verifiable_citations: true,
            cost_class: SearchCostClass::Unknown,
        }),
        accounts: None,
        prepare_input: true,
        only_without_asking: false,
    }
}

#[derive(Debug)]
struct Pi {
    descriptor: Descriptor,
    trees: Arc<ProcessTrees>,
    pin: Pin,
}

/// The directory of the session. pi makes a new session of an id that it does not know, so the
/// directory proves that there is one to resume.
fn directory(launch: &Launch) -> Result<(SessionRef, PathBuf), OpenError> {
    if let Some(prepared) = &launch.prepared {
        if launch.resume.is_some() {
            return Err(failed("prepared launch cannot resume an existing session"));
        }
        let directory = check_prepared_session(&launch.state, &prepared.session_id)?;
        fs::create_dir(&directory).map_err(failed)?;
        return Ok((SessionRef(prepared.session_id.clone()), directory));
    }
    let Some(session) = launch.resume.clone() else {
        let id = Uuid::new_v4().to_string();
        let directory = launch.state.join(&id);
        fs::create_dir(&directory).map_err(failed)?;
        return Ok((SessionRef(id), directory));
    };
    // Only an id of the form above may become a part of a path.
    let known = Uuid::parse_str(&session.0).is_ok_and(|id| id.to_string() == session.0);
    let directory = launch.state.join(&session.0);
    if !known || !directory.is_dir() {
        let reason = format!("there is no session {}", session.0);
        return Err(OpenError::NotResumable(reason));
    }
    Ok((session, directory))
}

fn check_canonical_uuid(id: &str) -> Result<(), OpenError> {
    if Uuid::parse_str(id).is_ok_and(|parsed| parsed.to_string() == id) {
        Ok(())
    } else {
        Err(failed("prepared session id must be a canonical UUID"))
    }
}

fn check_prepared_session(state: &Path, session_id: &str) -> Result<PathBuf, OpenError> {
    check_canonical_uuid(session_id)?;
    let directory = state.join(session_id);
    if directory.exists() {
        return Err(failed(format!(
            "prepared session {session_id} already exists"
        )));
    }
    Ok(directory)
}

/// What a session keeps for as long as it lives. The tools are in the very words of its first launch:
/// a server may write the same definitions in another order the next time, and the model service
/// would not know them again.
fn pinned(
    launch: &Launch,
    directory: &Path,
    provider: &Provider,
    search: &Value,
    tools: Value,
    skills: &[Value],
) -> Result<Value, OpenError> {
    let file = directory.join("began.json");
    let now = json!({
        "service": service::identity(provider, launch.images),
        "effort": launch.effort,
        "search": search,
        "tools": tools,
        "instructions": launch.instructions,
        "skills": skills,
    });
    if launch.resume.is_none() {
        fs::write(file, now.to_string()).map_err(failed)?;
        return Ok(tools);
    }
    let first = fs::read(file).map_err(failed)?;
    let mut first: Value = serde_json::from_slice(&first).map_err(failed)?;
    let service = now["service"].as_object().into_iter().flatten();
    for (name, value) in service {
        if first["service"][name] != *value {
            let reason = format!("it began with another `{name}` of the provider");
            return Err(OpenError::NotResumable(reason));
        }
    }
    if first["effort"] != now["effort"] {
        return Err(OpenError::NotResumable(
            "it began with another reasoning effort".into(),
        ));
    }
    let first_search = first.get("search").unwrap_or(&Value::Null);
    if first_search != &now["search"] {
        return Err(OpenError::NotResumable(
            "it began with another search configuration".into(),
        ));
    }
    if first["instructions"] != now["instructions"] {
        let reason = "it began with other instructions";
        return Err(OpenError::NotResumable(reason.into()));
    }
    let first_skills = first.get("skills").cloned().unwrap_or_else(|| json!([]));
    if first_skills != now["skills"] {
        return Err(OpenError::NotResumable("it began with other skills".into()));
    }
    if first["tools"] != tools {
        let names = |tools: &Value| -> Vec<String> {
            let tools = tools.as_array().into_iter().flatten();
            tools.map(|tool| tool["name"].to_string()).collect()
        };
        return Err(OpenError::NotResumable(format!(
            "it began with other tools or other definitions of them: {:?} then, {:?} now",
            names(&first["tools"]),
            names(&tools)
        )));
    }
    Ok(first["tools"].take())
}

/// The device brings pi along, so nobody searches for it.
fn verify_program(
    executable: Option<&Path>,
    pin: Pin,
) -> Result<(PathBuf, Option<&'static release::Pinned>), OpenError> {
    let program = executable.ok_or_else(|| OpenError::Missing("executable".into()))?;
    if !program.is_absolute() || !program.is_file() {
        let reason = format!("{} is no absolute path of a file", program.display());
        return Err(unavailable(UnavailableCause::NotInstalled, &reason));
    }
    match pin {
        Pin::Release => {
            let pinned = release::current()?;
            release::check_executable(program, pinned)?;
            Ok((program.to_path_buf(), Some(pinned)))
        }
        #[cfg(feature = "testing")]
        Pin::Unpinned => Ok((program.to_path_buf(), None)),
    }
}

fn program(
    launch: &Launch,
    pin: Pin,
) -> Result<(PathBuf, Option<&'static release::Pinned>), OpenError> {
    verify_program(launch.executable.as_deref(), pin)
}

struct RemoveFileGuard(PathBuf);

impl Drop for RemoveFileGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[cfg(feature = "testing")]
struct RemoveDirGuard(PathBuf);

#[cfg(feature = "testing")]
impl Drop for RemoveDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Queries the SHA-256-pinned pi-runtime executable for its built-in provider catalog.
pub(crate) async fn list_providers(
    records: PathBuf,
    executable: PathBuf,
) -> Result<Vec<ProviderPreset>, OpenError> {
    let cwd = executable.parent().unwrap_or(&records).to_path_buf();
    let args = vec![OsString::from("--list-providers")];
    let frame = run_catalog(records, executable, cwd, args, None, "providers").await?;
    parse_providers(frame).map_err(failed)
}

/// Runs live model discovery through the SHA-256-pinned pi-runtime executable.
pub(crate) async fn list_models(
    records: PathBuf,
    scratch: PathBuf,
    executable: PathBuf,
    provider: Provider,
    key: Option<ProviderKey>,
) -> Result<Vec<DiscoveredModel>, OpenError> {
    if !scratch.is_absolute() {
        return Err(failed("the scratch directory must be absolute"));
    }
    let config = service::discovery_config(&provider, key.as_ref())?;
    let file = scratch.join(format!("pi-models-{}.json", Uuid::new_v4()));
    let write_path = file.clone();
    spawn_blocking(move || fs::write(&write_path, config.to_string()))
        .await
        .map_err(failed)?
        .map_err(failed)?;
    let _cleanup = RemoveFileGuard(file.clone());
    let mut args = vec![
        OsString::from("--list-models"),
        OsString::from("--host-config"),
        file.into(),
    ];
    if key.is_some() {
        args.push(OsString::from("--rpc-startup-credential"));
    }
    let frame = run_catalog(records, executable, scratch, args, key, "models").await?;
    parse_models(frame).map_err(failed)
}

async fn run_catalog(
    records: PathBuf,
    executable: PathBuf,
    cwd: PathBuf,
    args: Vec<OsString>,
    key: Option<ProviderKey>,
    expected_kind: &'static str,
) -> Result<Value, OpenError> {
    let env: BTreeMap<OsString, OsString> = std::env::vars_os().collect();
    let spawned = spawn_blocking(move || {
        let (program, _) = verify_program(Some(&executable), Pin::Release)?;
        let trees = ProcessTrees::open(&records).map_err(failed)?;
        let root = Root {
            program,
            args,
            env,
            cwd,
        };
        let (tree, pipes) = trees.spawn(root).map_err(|error| match error {
            SpawnError::Start(error) => {
                unavailable(UnavailableCause::NotExecutable, &error.to_string())
            }
            SpawnError::Own(_) => failed(error),
        })?;
        Ok::<_, OpenError>((tree, pipes))
    });
    let (tree, pipes) = spawned.await.map_err(failed)??;
    let tree = Tree(Arc::new(Mutex::new(tree)));
    let Pipes {
        stdin,
        stdout,
        stderr,
    } = pipes;
    let last_words = drain_stderr(stderr);
    let exchange = async {
        let broken = |error: io::Error| error.to_string();
        let mut stdin = ChildStdin::from_std(stdin).map_err(broken)?;
        let mut stdout = BufReader::new(ChildStdout::from_std(stdout).map_err(broken)?);
        if let Some(key) = &key {
            send_startup_credential(&mut stdin, &mut stdout, key).await?;
        }
        drop(stdin);
        let frame = until_bounded(&mut stdout, expected_kind, MAX_CATALOG_BYTES).await?;
        let _ = timeout(EXIT_WITHIN, drain_eof(&mut stdout)).await;
        Ok::<Value, String>(frame)
    };
    let result = match timeout(DISCOVERY_WITHIN, exchange).await {
        Ok(result) => result,
        Err(_) => Err("pi catalog request timed out".into()),
    };
    tree.end().await?;
    match result {
        Ok(frame) => Ok(frame),
        Err(reason) => {
            let last_words = last_words.await.unwrap_or_default();
            if last_words.is_empty() {
                Err(failed(reason))
            } else {
                Err(failed(format!("{reason}: {last_words}")))
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawProviders {
    #[serde(rename = "type")]
    kind: String,
    version: u64,
    providers: Vec<RawPreset>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawPreset {
    provider: String,
    name: String,
    access: ProviderAccess,
    #[serde(default)]
    plan: Option<String>,
    routes: Vec<RawRoute>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawRoute {
    api: String,
    base_url: String,
    #[serde(default)]
    native_search: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawModels {
    #[serde(rename = "type")]
    kind: String,
    version: u64,
    models: Vec<RawModel>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawModel {
    id: String,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    context_window: Option<u64>,
    #[serde(default)]
    max_tokens: Option<u64>,
    #[serde(default)]
    supports_tools: Option<bool>,
    #[serde(default)]
    input_modalities: Option<Vec<String>>,
    #[serde(default)]
    supports_reasoning: Option<bool>,
    #[serde(default)]
    native_apis: Vec<String>,
    #[serde(default)]
    recommended: Option<String>,
}

fn parse_providers(frame: Value) -> Result<Vec<ProviderPreset>, String> {
    let raw: RawProviders = serde_json::from_value(frame).map_err(|error| error.to_string())?;
    if raw.kind != "providers" || raw.version != 1 {
        return Err(format!(
            "unexpected provider catalog header: {} v{}",
            raw.kind, raw.version
        ));
    }
    raw.providers
        .into_iter()
        .map(|preset| {
            let routes = preset
                .routes
                .into_iter()
                .map(|route| {
                    let protocol = service::parse_api(&route.api).ok_or_else(|| {
                        format!("unknown protocol `{}` in provider catalog", route.api)
                    })?;
                    Ok(ProviderRoute {
                        protocol,
                        base_url: route.base_url,
                        native_search: route.native_search,
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            Ok(ProviderPreset {
                provider: preset.provider,
                name: preset.name,
                access: preset.access,
                plan: preset.plan,
                routes,
            })
        })
        .collect()
}

fn parse_models(frame: Value) -> Result<Vec<DiscoveredModel>, String> {
    let raw: RawModels = serde_json::from_value(frame).map_err(|error| error.to_string())?;
    if raw.kind != "models" || raw.version != 1 {
        return Err(format!(
            "unexpected model catalog header: {} v{}",
            raw.kind, raw.version
        ));
    }
    raw.models
        .into_iter()
        .map(|model| {
            let native_apis = model
                .native_apis
                .into_iter()
                .map(|name| {
                    service::parse_api(&name)
                        .ok_or_else(|| format!("unknown protocol `{name}` in model catalog"))
                })
                .collect::<Result<Vec<_>, String>>()?;
            let recommended = model
                .recommended
                .map(|name| {
                    service::parse_api(&name)
                        .ok_or_else(|| format!("unknown protocol `{name}` in model catalog"))
                })
                .transpose()?;
            Ok(DiscoveredModel {
                id: model.id,
                name: model.name,
                context_window: model.context_window,
                max_tokens: model.max_tokens,
                supports_tools: model.supports_tools,
                input_modalities: model.input_modalities,
                supports_reasoning: model.supports_reasoning,
                effort_levels: Vec::new(),
                default_effort: None,
                is_default: false,
                native_apis,
                recommended,
            })
        })
        .collect()
}

fn unavailable(cause: UnavailableCause, reason: &str) -> OpenError {
    let reason = format!("pi: {reason}");
    OpenError::Unavailable(Unavailable { cause, reason })
}

/// `config` is what pi reads when it starts. The key is not in it. Blocks, because it writes that.
fn root(
    launch: &Launch,
    program: PathBuf,
    id: &str,
    directory: &Path,
    mut config: Value,
    skills: &[Value],
    env: BTreeMap<OsString, OsString>,
) -> Result<Root, OpenError> {
    let path = directory.to_str();
    let path = path.ok_or_else(|| failed("the path of the session is not Unicode"))?;
    config["sessionDir"] = path.into();
    config["sessionId"] = id.into();
    if let Some(instructions) = &launch.instructions {
        config["systemPrompt"] = instructions.as_str().into();
    }
    if !skills.is_empty() {
        config["skills"] = Value::Array(skills.to_vec());
    }
    let file = launch.scratch.join("pi.json");
    fs::write(&file, config.to_string()).map_err(failed)?;
    let mut args = vec![
        "--mode".into(),
        "rpc".into(),
        "--host-config".into(),
        file.into(),
    ];
    if launch.provider_key.is_some() {
        args.push("--rpc-startup-credential".into());
    }
    if !launch.search_keys.is_empty() {
        args.push("--rpc-startup-search-credential".into());
    }
    Ok(Root {
        program,
        args,
        env,
        cwd: launch.cwd.clone(),
    })
}

// Pi accepts arbitrary provider labels and may silently clamp unknown ones. This lane
// exposes the seven standard levels. The pinned runtime owns vendor request formats.
fn model_config(
    provider: &Provider,
    key: Option<&ProviderKey>,
    effort: Option<&str>,
    reasoning: Option<&byok_runtime::PreparedReasoning>,
) -> Result<Value, OpenError> {
    let mut config = service::config(provider, key)?;
    if reasoning.is_some() && effort.is_none() {
        return Err(OpenError::Unsupported(
            "prepared reasoning needs an effort".into(),
        ));
    }
    if let Some(level) = effort {
        if !matches!(
            level,
            "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max"
        ) {
            return Err(OpenError::Unsupported("effort".into()));
        }
        config["thinking"] = level.into();
        if let Some(options) = reasoning {
            if let Some(token) = &options.mapped_effort {
                config["thinkingLevelMap"] = json!({(level): token});
            }
            if let Some(format) = &options.thinking_format {
                config["thinkingFormat"] = json!(format);
            }
            if let Some(supports) = options.supports_reasoning_effort {
                config["supportsReasoningEffort"] = supports.into();
            }
        }
    }
    Ok(config)
}

/// The model service of `launch`, and the start of what pi reads about it.
/// Returns `(provider, base_config_without_search, parent_config)`.
fn configured(launch: &Launch) -> Result<(Provider, Value, Value), OpenError> {
    let provider = launch.provider.clone();
    let provider = provider.ok_or_else(|| OpenError::Missing("provider".into()))?;
    let mut base = model_config(
        &provider,
        launch.provider_key.as_ref(),
        launch.effort.as_deref(),
        launch.prepared.as_ref().and_then(|p| p.reasoning.as_ref()),
    )?;
    if launch.images {
        base["inputModalities"] = json!(["text", "image"]);
    }
    let mut parent = base.clone();
    if let Some(search) = &launch.search {
        parent["search"] = service::search_config(
            &provider,
            launch.provider_key.as_ref(),
            search,
            &launch.search_keys,
        )?;
    }
    Ok((provider, base, parent))
}

#[async_trait]
impl Runtime for Pi {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, launch: Launch) -> Result<Found, OpenError> {
        configured(&launch)?;
        let pin = self.pin;
        let found = spawn_blocking(move || {
            let (executable, release) = program(&launch, pin)?;
            crate::skills::validate(&launch)?;
            // Before anybody claims the task.
            if let Some(prepared) = &launch.prepared {
                if launch.resume.is_some() {
                    return Err(failed("prepared launch cannot resume an existing session"));
                }
                check_prepared_session(&launch.state, &prepared.session_id)?;
            } else if launch.resume.is_some() {
                directory(&launch)?;
            }
            Ok::<_, OpenError>(Found {
                executable,
                version: release.map(|release| release.version.clone()),
            })
        });
        found.await.map_err(failed)?
    }

    async fn prepare(&self, input: PrepareInput) -> Result<PreparedOutput, OpenError> {
        if !input.cwd.is_absolute() {
            return Err(failed("the working directory must be absolute"));
        }
        if !input.scratch.is_absolute() {
            return Err(failed("the scratch directory must be absolute"));
        }
        check_canonical_uuid(&input.session_id)?;
        let mut config = model_config(
            &input.provider,
            None,
            input.effort.as_deref(),
            input.reasoning.as_ref(),
        )?;
        if input.images {
            config["inputModalities"] = json!(["text", "image"]);
        }
        if let Some(instructions) = &input.instructions {
            config["systemPrompt"] = instructions.as_str().into();
        }
        let session_dir = input
            .scratch
            .join(format!("pi-prepare-session-{}", input.session_id));
        let session_dir_text = session_dir
            .to_str()
            .ok_or_else(|| failed("the path of the session is not Unicode"))?;
        config["sessionDir"] = session_dir_text.into();
        config["sessionId"] = input.session_id.as_str().into();

        let pin = self.pin;
        let executable_opt = input.executable.clone();
        let (executable, release) =
            spawn_blocking(move || verify_program(executable_opt.as_deref(), pin))
                .await
                .map_err(failed)??;
        let (runtime_version, runtime_commit) = match release {
            Some(pinned) => (pinned.version.clone(), pinned.commit.clone()),
            #[cfg(feature = "testing")]
            None => {
                probe_ready_build(&executable, &input.scratch, &input.env, self.trees.clone())
                    .await?
            }
            #[cfg(not(feature = "testing"))]
            None => unreachable!("release pin is always present without testing feature"),
        };

        let host = HostTools::connect(&input.mcp_servers)
            .await
            .map_err(OpenError::Failed)?;
        let (cwd, scratch, env, trees, hide_built_in) = (
            input.cwd.clone(),
            input.scratch.clone(),
            input.env.clone(),
            self.trees.clone(),
            input.hide_built_in_tools,
        );
        let (defs, tool_names) = spawn_blocking(move || {
            let built_in = Tools::for_prepare(&cwd, &scratch, &env, trees)
                .map_err(|error| failed(format!("the file tools: {error}")))?;
            let tools = PiTools::parent(false, !hide_built_in, built_in, host, None);
            let defs = session::finalize_definitions(
                &tools,
                tools.definitions(),
                PI_MAX_EXTERNAL_TOOL_TIMEOUT_MS,
            );
            let names: Vec<String> = defs
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
                .collect();
            Ok::<_, OpenError>((defs, names))
        })
        .await
        .map_err(failed)??;
        let tool_definitions_json = defs.to_string();

        let config_file = input
            .scratch
            .join(format!("pi-prepare-{}.json", Uuid::new_v4()));
        let write_path = config_file.clone();
        let config_text = config.to_string();
        spawn_blocking(move || fs::write(&write_path, config_text))
            .await
            .map_err(failed)?
            .map_err(failed)?;
        let _cleanup = RemoveFileGuard(config_file.clone());

        let mut payload = json!({
            "tools": defs,
            "message": input.prompt,
        });
        if !input.history.is_empty() {
            payload["history"] = json!(input.history);
        }
        let payload_line = format!("{payload}\n");
        let root = Root {
            program: executable,
            args: vec![
                OsString::from("--mode"),
                OsString::from("prepare"),
                OsString::from("--host-config"),
                config_file.into(),
            ],
            env: input.env,
            cwd: input.cwd,
        };
        let trees = self.trees.clone();
        let (tree, pipes) = spawn_blocking(move || {
            trees.spawn(root).map_err(|error| match error {
                SpawnError::Start(error) => {
                    unavailable(UnavailableCause::NotExecutable, &error.to_string())
                }
                SpawnError::Own(_) => failed(error),
            })
        })
        .await
        .map_err(failed)??;
        let tree = Tree::new(tree);
        let Pipes {
            stdin,
            stdout,
            stderr,
        } = pipes;
        let last_words = drain_stderr(stderr);
        let exchange = async {
            let broken = |error: io::Error| error.to_string();
            let mut stdin = ChildStdin::from_std(stdin).map_err(broken)?;
            let mut stdout = BufReader::new(ChildStdout::from_std(stdout).map_err(broken)?);
            // A pi that refuses its configuration exits without reading this. Its stdout then ends,
            // and its stderr tells why.
            if stdin.write_all(payload_line.as_bytes()).await.is_ok() {
                let _ = stdin.flush().await;
            }
            drop(stdin);
            let frame = until_bounded(&mut stdout, "prepared_request", MAX_CATALOG_BYTES).await?;
            let _ = timeout(EXIT_WITHIN, drain_eof(&mut stdout)).await;
            Ok::<Value, String>(frame)
        };
        let answered = timeout(DISCOVERY_WITHIN, exchange).await;
        let timed_out = answered.is_err();
        let result = answered.unwrap_or_else(|_| Err("pi prepare request timed out".into()));
        tree.end().await?;
        let frame = match result {
            Ok(frame) => frame,
            Err(reason) => {
                let last_words = last_words.await.unwrap_or_default();
                return Err(if last_words.is_empty() {
                    failed(reason)
                } else if input.provider.temperature.is_some() && !timed_out {
                    // pi ended by itself and said why, so the same input is refused again.
                    OpenError::Unsupported(format!("{reason}: {last_words}"))
                } else {
                    failed(format!("{reason}: {last_words}"))
                });
            }
        };
        let expected_contract =
            release.map_or(release::CONTRACT_VERSION, |pin| pin.contract_version);
        if frame["protocol"] != "rpi"
            || frame["version"] != 1
            || frame["contractVersion"] != expected_contract
        {
            return Err(failed(format!(
                "unexpected prepared_request header: {frame}"
            )));
        }
        let body_sha256 = frame["bodySha256"]
            .as_str()
            .filter(|s| {
                s.len() == 64
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            .ok_or_else(|| failed("invalid bodySha256 in prepared_request"))?
            .to_owned();
        let body_bytes = frame["bodyBytes"]
            .as_u64()
            .ok_or_else(|| failed("invalid bodyBytes in prepared_request"))?;
        Ok(PreparedOutput {
            runtime_name: "pi-runtime".into(),
            runtime_version,
            runtime_commit,
            body_sha256,
            body_bytes,
            tool_definitions_json,
            tool_names,
        })
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let (provider, base_config, config) = configured(&launch)?;
        if let Some(search) = &launch.search {
            service::check_search_keys(search, &launch.search_keys)?;
        }
        let (pin, check) = (self.pin, launch.clone());
        let (executable, release) = spawn_blocking(move || program(&check, pin))
            .await
            .map_err(failed)??;
        let host = HostTools::connect(&launch.mcp_servers).await;
        let host = host.map_err(OpenError::Failed)?;
        let (trees, start) = (self.trees.clone(), launch.clone());
        let spawned = spawn_blocking(move || {
            let built_in = Tools::open(&start, trees.clone());
            let built_in = built_in.map_err(|error| failed(format!("the file tools: {error}")))?;
            #[cfg(feature = "testing")]
            let built_in = {
                let mut built_in = built_in;
                if matches!(pin, Pin::Unpinned)
                    && start
                        .env
                        .get(std::ffi::OsStr::new("BYOK_TEST_BASH_HANDOFF"))
                        .is_some_and(|v| v == "1")
                {
                    built_in.enable_bash_handoff();
                }
                built_in
            };
            let scrubbed_env = built_in.env().clone();
            let subagent_runner = SubagentRunner::new(SubagentConfig {
                executable: executable.clone(),
                pin,
                release,
                trees: trees.clone(),
                base_config,
                protocol: Some(provider.protocol),
                provider_key: start.provider_key.clone(),
                search_keys: start.search_keys.clone(),
                mcp_servers: start.mcp_servers.clone(),
                gate: start.tool_gate.clone(),
                parent_read_only: start.read_only,
                parent_tools: built_in.clone_handle(),
                parent_host: host.clone(),
            });
            let include_built_in = start
                .prepared
                .as_ref()
                .is_none_or(|prepared| !prepared.hide_built_in_tools);
            let mut tools = PiTools::parent(
                start.read_only,
                include_built_in,
                built_in,
                host,
                include_built_in.then_some(subagent_runner),
            );
            if matches!(
                start.search.as_ref().map(|search| &search.route),
                Some(SearchRoute::Auto {
                    fallback: SearchFallback::Host,
                    ..
                })
            ) && let Some(codex_home) = start
                .env
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case("CODEX_HOME"))
                .map(|(_, value)| PathBuf::from(value))
                .filter(|path| path.is_absolute())
            {
                let search = crate::search::DelegatedSearchConfig::new(
                    codex_home,
                    start.cwd.clone(),
                    true,
                    false,
                );
                #[cfg(feature = "testing")]
                let search = {
                    let mut search = search;
                    if matches!(pin, Pin::Unpinned) {
                        // A test that names neither reaches nobody and starts no real Codex.
                        let named = |name| start.env.get(std::ffi::OsStr::new(name));
                        let url = named("BYOK_TEST_SEARCH_URL").and_then(|url| url.to_str());
                        search.fast_path_url = url.unwrap_or("http://127.0.0.1:9/").to_owned();
                        let codex = named("BYOK_TEST_SEARCH_CODEX").map(PathBuf::from);
                        search.codex_executable =
                            Some(codex.unwrap_or_else(|| start.scratch.join("no-codex")));
                    }
                    search
                };
                tools = tools.with_host_search(search);
            }
            let (session, directory) = directory(&start)?;
            let skills = crate::skills::for_pi(&start)?;
            let search = config.get("search").cloned().unwrap_or(Value::Null);
            let definitions = pinned(
                &start,
                &directory,
                &provider,
                &search,
                tools.definitions(),
                &skills,
            )?;
            let root = root(
                &start,
                executable,
                &session.0,
                &directory,
                config,
                &skills,
                scrubbed_env,
            )?;
            let (tree, pipes) = trees.spawn(root).map_err(|error| match error {
                SpawnError::Start(error) => {
                    unavailable(UnavailableCause::NotExecutable, &error.to_string())
                }
                SpawnError::Own(_) => failed(error),
            })?;
            Ok::<_, OpenError>((session, tools, definitions, tree, pipes))
        });
        let (session, tools, definitions, tree, pipes) = spawned.await.map_err(failed)??;
        let tree = Tree::new(tree);
        let (connected, last_words) =
            connect(pipes, &session, release, launch, tools, definitions).await;
        match connected {
            Ok((link, events)) => {
                let control = Arc::new(PiControl {
                    session,
                    link,
                    tree,
                });
                Ok(Session { control, events })
            }
            Err(reason) => {
                tree.end().await?;
                let last_words = last_words.await.unwrap_or_default();
                Err(failed(format!("{reason}: {last_words}")))
            }
        }
    }
}

fn failed(error: impl fmt::Display) -> OpenError {
    OpenError::Failed(error.to_string())
}

/// Its calls block, so they run on threads that may.
#[derive(Clone, Debug)]
struct Tree(Arc<Mutex<OwnedTree>>);

impl Tree {
    fn new(tree: OwnedTree) -> Self {
        Self(Arc::new(Mutex::new(tree)))
    }

    async fn end(&self) -> Result<(), StillRunning> {
        self.end_by(std::time::Instant::now() + END_WITHIN).await
    }

    async fn end_by(&self, deadline: std::time::Instant) -> Result<(), StillRunning> {
        let tree = self.0.clone();
        let end = move || {
            let mut tree = tree.lock().unwrap_or_else(PoisonError::into_inner);
            // Compute the remaining budget AFTER acquiring the mutex so contention with an
            // in-flight teardown call never overshoots the shared close deadline.
            let within = deadline.saturating_duration_since(std::time::Instant::now());
            tree.end(within)
        };
        match spawn_blocking(end).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(StillRunning(error.to_string())),
            Err(error) => Err(StillRunning(error.to_string())),
        }
    }
}

type Connected = Result<(Arc<Link>, mpsc::Receiver<Event>), String>;

fn drain_stderr(stderr: std::process::ChildStderr) -> JoinHandle<String> {
    tokio::spawn(async move {
        let Ok(mut stderr) = ChildStderr::from_std(stderr) else {
            return String::new();
        };
        let (mut end, mut bytes) = (Vec::new(), [0; 4096]);
        while let Ok(length @ 1..) = stderr.read(&mut bytes).await {
            end.extend_from_slice(&bytes[..length]);
            end.drain(..end.len().saturating_sub(REASON_BYTES));
        }
        String::from_utf8_lossy(&end).trim().into()
    })
}

async fn send_startup_credential(
    stdin: &mut ChildStdin,
    stdout: &mut BufReader<ChildStdout>,
    key: &ProviderKey,
) -> Result<(), String> {
    let broken = |error: io::Error| error.to_string();
    until_bounded(stdout, "startup_credential_request", MAX_CATALOG_BYTES).await?;
    let key = key.expose().as_bytes();
    let length = u32::try_from(key.len()).map_err(|_| "the key is too long")?;
    let length = length.to_be_bytes();
    stdin.write_all(&length).await.map_err(broken)?;
    stdin.write_all(key).await.map_err(broken)?;
    stdin.flush().await.map_err(broken)?;
    Ok(())
}

async fn send_startup_search_credential(
    stdin: &mut ChildStdin,
    stdout: &mut BufReader<ChildStdout>,
    keys: &SearchKeys,
) -> Result<(), String> {
    #[derive(Serialize)]
    #[serde(untagged)]
    enum SlotValue<'a> {
        One(&'a str),
        Many(Vec<&'a str>),
    }

    let broken = |error: io::Error| error.to_string();
    until_bounded(
        stdout,
        "startup_search_credential_request",
        MAX_CATALOG_BYTES,
    )
    .await?;
    let map: BTreeMap<&str, SlotValue<'_>> = keys
        .slots()
        .map(|(slot, list)| {
            let value = if list.len() == 1 {
                SlotValue::One(list[0].expose())
            } else {
                SlotValue::Many(list.iter().map(ProviderKey::expose).collect())
            };
            (slot, value)
        })
        .collect();
    let payload = zeroize::Zeroizing::new(
        serde_json::to_vec(&map).map_err(|_| "failed to encode search credentials")?,
    );
    if payload.is_empty() || payload.len() > MAX_SEARCH_CREDENTIAL_BYTES {
        return Err("search credentials payload exceeds startup frame limit".into());
    }
    let length = (payload.len() as u32).to_be_bytes();
    stdin.write_all(&length).await.map_err(broken)?;
    stdin.write_all(&payload).await.map_err(broken)?;
    stdin.flush().await.map_err(broken)?;
    Ok(())
}

/// Also gives the end of what pi writes to stderr, when pi has closed it.
async fn connect(
    pipes: Pipes,
    session: &SessionRef,
    release: Option<&release::Pinned>,
    launch: Launch,
    tools: PiTools,
    definitions: Value,
) -> (Connected, JoinHandle<String>) {
    let Pipes {
        stdin,
        stdout,
        stderr,
    } = pipes;
    let last_words = drain_stderr(stderr);
    let connected = async {
        let broken = |error: io::Error| error.to_string();
        let mut stdin = ChildStdin::from_std(stdin).map_err(broken)?;
        let mut stdout = BufReader::new(ChildStdout::from_std(stdout).map_err(broken)?);
        if let Some(key) = &launch.provider_key {
            send_startup_credential(&mut stdin, &mut stdout, key).await?;
        }
        if !launch.search_keys.is_empty() {
            send_startup_search_credential(&mut stdin, &mut stdout, &launch.search_keys).await?;
        }
        let ready = until(&mut stdout, "ready").await?;
        release::verify_ready(&ready, session, release)?;
        let prepared_history = launch
            .prepared
            .as_ref()
            .map(|prepared| prepared.history.clone())
            .filter(|history| !history.is_empty());
        let (link, events) = Link::start(stdin, stdout, &ready, launch, tools, definitions);
        match link.prepare().await {
            Ok(()) => {
                if let Some(history) = prepared_history
                    && let Err(refused) = link.seed_history(&history).await
                {
                    return Err(link.reason(&refused));
                }
                Ok((link, events))
            }
            Err(refused) => Err(link.reason(&refused)),
        }
    };
    (connected.await, last_words)
}

#[cfg(feature = "testing")]
async fn probe_ready_build(
    executable: &Path,
    scratch: &Path,
    env: &BTreeMap<OsString, OsString>,
    trees: Arc<ProcessTrees>,
) -> Result<(String, String), OpenError> {
    let dir = scratch.join(format!("pi-build-probe-{}", Uuid::new_v4()));
    let state_dir = dir.join("state");
    let config_file = dir.join("pi.json");
    let make_dir = state_dir.clone();
    let write_cfg = config_file.clone();
    let session_id = Uuid::new_v4().to_string();
    let session_dir_text = state_dir
        .to_str()
        .ok_or_else(|| failed("the path of the probe session is not Unicode"))?
        .to_owned();
    let config = json!({
        "provider": "custom",
        "api": "openai-completions",
        "baseUrl": "http://127.0.0.1:1/v1",
        "local": true,
        "useSystemProxy": false,
        "model": "probe",
        "contextWindow": 1024,
        "maxTokens": 64,
        "sessionDir": session_dir_text,
        "sessionId": session_id,
    });
    spawn_blocking(move || {
        fs::create_dir_all(&make_dir)?;
        fs::write(&write_cfg, config.to_string())
    })
    .await
    .map_err(failed)?
    .map_err(failed)?;
    let _cleanup = RemoveDirGuard(dir.clone());
    let root = Root {
        program: executable.to_path_buf(),
        args: vec![
            OsString::from("--mode"),
            OsString::from("rpc"),
            OsString::from("--host-config"),
            config_file.into(),
        ],
        env: env.clone(),
        cwd: dir,
    };
    let (tree, pipes) = spawn_blocking(move || {
        trees.spawn(root).map_err(|error| match error {
            SpawnError::Start(error) => {
                unavailable(UnavailableCause::NotExecutable, &error.to_string())
            }
            SpawnError::Own(_) => failed(error),
        })
    })
    .await
    .map_err(failed)??;
    let tree = Tree::new(tree);
    let Pipes {
        stdin,
        stdout,
        stderr,
    } = pipes;
    let _stderr = drain_stderr(stderr);
    let exchange = async {
        let broken = |error: io::Error| error.to_string();
        let stdin = ChildStdin::from_std(stdin).map_err(broken)?;
        let mut stdout = BufReader::new(ChildStdout::from_std(stdout).map_err(broken)?);
        let ready = until_bounded(&mut stdout, "ready", MAX_CATALOG_BYTES).await?;
        drop(stdin);
        let _ = timeout(EXIT_WITHIN, drain_eof(&mut stdout)).await;
        Ok::<Value, String>(ready)
    };
    let ready = timeout(DISCOVERY_WITHIN, exchange).await;
    tree.end().await?;
    let ready = ready
        .map_err(|_| failed("pi build probe timed out"))?
        .map_err(failed)?;
    let version = ready["build"]["version"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("0.0.0")
        .to_owned();
    let commit = ready["build"]["commit"]
        .as_str()
        .filter(|s| {
            s.len() == 40
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
        .map_or_else(|| "0".repeat(40), str::to_owned);
    Ok((version, commit))
}

async fn until(stdout: &mut BufReader<ChildStdout>, kind: &str) -> Result<Value, String> {
    loop {
        match read(stdout).await {
            Ok(Some(frame)) if frame["type"] == kind => return Ok(frame),
            Ok(Some(_)) => {}
            Ok(None) => return Err("pi exited".into()),
            Err(error) => return Err(error.to_string()),
        }
    }
}

async fn until_bounded(
    stdout: &mut BufReader<ChildStdout>,
    kind: &str,
    limit: usize,
) -> Result<Value, String> {
    loop {
        match read_bounded_line(stdout, limit).await {
            Ok(Some(frame)) if frame["type"] == kind => return Ok(frame),
            Ok(Some(_)) => {}
            Ok(None) => return Err("pi exited".into()),
            Err(error) => return Err(error.to_string()),
        }
    }
}

async fn drain_eof(stdout: &mut BufReader<ChildStdout>) {
    let mut scratch = [0_u8; 256];
    while let Ok(1..) = stdout.read(&mut scratch).await {}
}

/// `None` at the end of the pipe.
async fn read(stdout: &mut BufReader<ChildStdout>) -> io::Result<Option<Value>> {
    let mut line = Vec::new();
    if stdout.read_until(b'\n', &mut line).await? == 0 {
        return Ok(None);
    }
    Ok(Some(serde_json::from_slice(&line)?))
}

async fn read_bounded_line(
    stdout: &mut BufReader<ChildStdout>,
    limit: usize,
) -> io::Result<Option<Value>> {
    let mut line = Vec::new();
    loop {
        let chunk = stdout.fill_buf().await?;
        if chunk.is_empty() {
            if line.is_empty() {
                return Ok(None);
            }
            break;
        }
        let (take, done) = match chunk.iter().position(|&b| b == b'\n') {
            Some(pos) => (pos + 1, true),
            None => (chunk.len(), false),
        };
        if line.len().saturating_add(take) > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("pi catalog output exceeds {limit} bytes"),
            ));
        }
        line.extend_from_slice(&chunk[..take]);
        stdout.consume(take);
        if done {
            break;
        }
    }
    Ok(Some(serde_json::from_slice(&line)?))
}

struct PiControl {
    session: SessionRef,
    link: Arc<Link>,
    tree: Tree,
}

impl fmt::Debug for PiControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PiControl")
            .field("session", &self.session)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Control for PiControl {
    fn session_ref(&self) -> SessionRef {
        self.session.clone()
    }

    async fn prompt(&self, input: UserInput) -> Result<(), ControlError> {
        self.link.prompt(self.link.content(input).await)
    }

    async fn steer(&self, input: UserInput) -> Result<(), ControlError> {
        let content = self.link.content(input).await;
        let content = content.map_err(|_| ControlError::Unsupported)?;
        self.link.steer(content).await
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        self.link.interrupt()
    }

    async fn close(&self) -> Result<(), StillRunning> {
        let deadline = Instant::now() + CLOSE_WITHIN;
        let os_deadline = std::time::Instant::now() + CLOSE_WITHIN;
        self.link.close();
        let runner = self.link.subagent_runner().cloned();
        let has_subagents = runner
            .as_ref()
            .is_some_and(|runner| runner.has_active_or_spawning());
        let grace = if has_subagents {
            EXIT_WITH_SUBAGENTS_WITHIN
        } else {
            EXIT_WITHIN
        };

        let all = async {
            // Stage 1: give the parent pi a brief grace period to exit cleanly on stdin EOF while
            // active subagents also receive EOF and begin their own teardown in parallel.
            let _ = timeout(grace, self.link.ended()).await;

            // Stage 2: reap the parent pi tree, every active/unreaped subagent tree + subagent
            // bash trees, and the parent's bash trees CONCURRENTLY inside the shared `CLOSE_WITHIN`
            // budget so Linux contested orphans resolve with all trees `ending == true`.
            let rest = deadline.saturating_duration_since(Instant::now());
            let pi = async {
                self.tree.end_by(os_deadline).await?;
                // What pi wrote last is still in the pipe. Whoever holds that open still runs.
                self.link.ended().await;
                Ok::<(), StillRunning>(())
            };
            let subagents = async {
                match &runner {
                    Some(runner) => runner.close(deadline, os_deadline).await,
                    None => Ok(()),
                }
            };
            let tools = self.link.end_tools(rest);
            let (pi_res, sub_res, tools_res) = tokio::join!(pi, subagents, tools);

            // Stage 3: once `self.link.idle()` has settled, retry ALL unproven sides concurrently
            // if any tree/tool failed (for example a Linux contested orphan while another tree was
            // finishing spawn or adopting leftovers) or if leftovers/subagents remain. Never
            // discard non-retriable Stage 2 errors.
            let non_retriable_sub = match &sub_res {
                Err(err) if !err.retriable => Some(err.error.clone()),
                _ => None,
            };
            let need_sweep = pi_res.is_err()
                || sub_res.is_err()
                || tools_res.is_err()
                || self.link.has_tool_leftovers()
                || runner
                    .as_ref()
                    .is_some_and(|runner| runner.has_active_or_spawning());
            if !need_sweep {
                return Ok(());
            }

            let final_pi = async {
                if pi_res.is_ok() {
                    return Ok(());
                }
                self.tree.end_by(os_deadline).await?;
                self.link.ended().await;
                Ok(())
            };
            let final_sub = async {
                match &runner {
                    Some(runner) => runner.close(deadline, os_deadline).await,
                    None => Ok(()),
                }
            };
            let rest = deadline.saturating_duration_since(Instant::now());
            let final_tools = self.link.end_tools(rest);
            let (final_pi, final_sub, final_tools) = tokio::join!(final_pi, final_sub, final_tools);
            if let Some(err) = non_retriable_sub {
                return Err(err);
            }
            final_pi
                .and(final_sub.map_err(|err| err.error))
                .and(final_tools)
        };
        let ended = timeout(CLOSE_WITHIN, all).await;
        ended.unwrap_or_else(|_| Err(StillRunning("the session did not end in time".into())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use byok_runtime::Protocol;

    #[test]
    fn parses_catalog_frames_and_rejects_unknown_protocols() {
        let providers = parse_providers(json!({
            "type": "providers",
            "version": 1,
            "providers": [
                {
                    "provider": "zai",
                    "name": "Z.ai Coding Plan",
                    "access": "api",
                    "plan": "coding",
                    "routes": [
                        {
                            "api": "openai-completions",
                            "baseUrl": "https://api.z.ai/api/coding/paas/v4",
                            "nativeSearch": "zai"
                        },
                        {
                            "api": "anthropic-messages",
                            "baseUrl": "https://api.z.ai/api/anthropic"
                        }
                    ]
                }
            ]
        }))
        .unwrap();
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].access, ProviderAccess::Api);
        assert_eq!(providers[0].plan.as_deref(), Some("coding"));
        assert_eq!(providers[0].routes[0].protocol, Protocol::OpenAiChat);
        assert_eq!(providers[0].routes[0].native_search.as_deref(), Some("zai"));
        assert_eq!(providers[0].routes[1].protocol, Protocol::AnthropicMessages);

        let models = parse_models(json!({
            "type": "models",
            "version": 1,
            "provider": "magpie",
            "plan": null,
            "models": [
                {
                    "id": "claude-sonnet-4-6",
                    "name": "Claude Sonnet 4.6",
                    "contextWindow": 200000,
                    "maxTokens": 64000,
                    "supportsTools": true,
                    "inputModalities": ["text", "image"],
                    "supportsReasoning": true,
                    "nativeApis": ["anthropic-messages", "openai-completions"],
                    "recommended": "anthropic-messages"
                }
            ]
        }))
        .unwrap();
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].id, "claude-sonnet-4-6");
        assert_eq!(
            models[0].native_apis,
            vec![Protocol::AnthropicMessages, Protocol::OpenAiChat]
        );
        assert_eq!(models[0].recommended, Some(Protocol::AnthropicMessages));

        assert!(
            parse_providers(json!({
                "type": "providers",
                "version": 2,
                "providers": []
            }))
            .is_err()
        );
        assert!(
            parse_models(json!({
                "type": "models",
                "version": 1,
                "models": [{"id": "m", "recommended": "not-an-api"}]
            }))
            .is_err()
        );
    }
}
