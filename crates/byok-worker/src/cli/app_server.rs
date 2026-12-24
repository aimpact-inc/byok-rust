//! One question to the app server of Codex, before a session.

use byok_runtime::Launch;
use oar::McpServer;
use serde_json::{Value, json};
use std::io;
use std::path::Path;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

/// For every MCP server that the user has turned on, one with its name that cannot start. Those of
/// `ours` take the place of the one with their name anyway.
///
/// Fails when that is not possible: Codex does not begin without a server that is `required`, and
/// `oar` takes only some names.
///
/// `oar` turns every server on that it names, and Codex then forgets what an argument says about the
/// others. TODO(botiverse/oar-rs): turn them off when `oar` can say `enabled = false`.
pub(super) async fn dead_servers(
    question: Command,
    program: &Path,
    launch: &Launch,
) -> io::Result<Vec<McpServer>> {
    let ours = &launch.mcp_servers;
    let config = config(question, &launch.cwd).await?;
    let servers = config.get("mcp_servers").and_then(Value::as_object);
    let on = servers
        .into_iter()
        .flatten()
        .filter(|(_, server)| server["enabled"] != false)
        .filter(|(name, _)| !ours.iter().any(|ours| ours.name == **name));
    let dead = on.map(|(name, server)| {
        let is_plain = |byte: u8| byte.is_ascii_alphanumeric() || b"_-:@/.".contains(&byte);
        if server["required"] == true || !name.bytes().all(is_plain) {
            return Err(io::Error::other(format!(
                "an agent that only reads gets no MCP server of its user, and {name:?} cannot be left \
                 out, because it is required or because of its name"
            )));
        }
        // The rest of its settings stays, so it must be of the same kind.
        Ok(if server["url"].is_null() {
            let program = program.to_string_lossy();
            McpServer::stdio(name, program, vec!["--version".to_owned()])
        } else {
            McpServer::http(name, "http://127.0.0.1:1/")
        })
    });
    dead.collect()
}

/// What the user lets Codex do without a question.
#[derive(Debug, Default)]
pub(super) struct Rules {
    /// What the user has not decided.
    pub(super) args: Vec<&'static str>,
    /// All of it. A session that Codex resumes keeps what it began with, also when the user allows
    /// less by now.
    pub(super) present: Option<Value>,
}

impl Rules {
    pub(super) async fn ask(question: Command, cwd: &Path) -> io::Result<Self> {
        let config = config(question, cwd).await?;
        let set = |name: &str| config.get(name).filter(|value| !value.is_null());
        let mut args = Vec::new();
        let policy = set("approval_policy").cloned().unwrap_or_else(|| {
            // In a directory that is not trusted Codex would ask before every command.
            args.extend(["-c", "approval_policy=\"on-request\""]);
            "on-request".into()
        });
        let reviewer = set("approvals_reviewer").cloned();
        let mut present = json!({
            "approvalPolicy": policy,
            "approvalsReviewer": reviewer.unwrap_or_else(|| "user".into()),
        });
        if let Some(permissions) = set("default_permissions") {
            present["permissions"] = permissions.clone();
        } else if let Some(mode) = set("sandbox_mode") {
            present["sandboxPolicy"] = sandbox(mode, &config["sandbox_workspace_write"])?;
        } else {
            args.extend(["-c", "sandbox_mode=\"workspace-write\""]);
            args.extend(["-c", "sandbox_workspace_write.exclude_slash_tmp=true"]);
            let mut settings = config["sandbox_workspace_write"].clone();
            settings["exclude_slash_tmp"] = true.into();
            present["sandboxPolicy"] = sandbox(&"workspace-write".into(), &settings)?;
        }
        if cfg!(windows) && !has_windows_sandbox(&config) {
            // Without one Codex would ask before every command. This one needs no administrator, but
            // it does not keep a command from the network.
            args.extend(["-c", "windows.sandbox=\"unelevated\""]);
        }
        Ok(Self {
            args,
            present: Some(present),
        })
    }
}

/// Whether the user has chosen one. Codex still reads the features that were there before the setting.
fn has_windows_sandbox(config: &Value) -> bool {
    let mut old = [
        "elevated_windows_sandbox",
        "experimental_windows_sandbox",
        "enable_experimental_windows_sandbox",
    ]
    .iter();
    !config["windows"]["sandbox"].is_null() || old.any(|name| config["features"][*name] == true)
}

/// The sandbox of the configuration, in the words of the protocol.
fn sandbox(mode: &Value, settings: &Value) -> io::Result<Value> {
    let is_set = |name: &str| settings[name] == true;
    let roots = settings["writable_roots"].as_array().cloned();
    match mode.as_str() {
        Some("read-only") => Ok(json!({"type": "readOnly"})),
        Some("workspace-write") => Ok(json!({
            "type": "workspaceWrite",
            "writableRoots": roots.unwrap_or_default(),
            "networkAccess": is_set("network_access"),
            "excludeTmpdirEnvVar": is_set("exclude_tmpdir_env_var"),
            "excludeSlashTmp": is_set("exclude_slash_tmp"),
        })),
        Some("danger-full-access") => Ok(json!({"type": "dangerFullAccess"})),
        _ => Err(io::Error::other(format!("the sandbox {mode} is unknown"))),
    }
}

/// The configuration that a session in `cwd` gets.
async fn config(question: Command, cwd: &Path) -> io::Result<Value> {
    let params = json!({"cwd": cwd, "includeLayers": false});
    let mut answer = ask(question, "config/read", params).await?;
    let config = answer["config"].take();
    let is_whole = config.is_object();
    is_whole
        .then_some(config)
        .ok_or_else(|| silent("config/read"))
}

pub(super) async fn ask(mut command: Command, method: &str, params: Value) -> io::Result<Value> {
    // Both would begin to work before a session.
    let quiet = ["features.plugins=false", "features.memories=false"];
    command.args(quiet.iter().flat_map(|setting| ["-c", setting]));
    command
        .arg("app-server")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    let mut child = command.spawn()?;
    let (Some(mut stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        unreachable!("both are pipes")
    };
    let mut lines = BufReader::new(stdout).lines();
    let client = json!({"clientInfo": {"name": "byok", "version": env!("CARGO_PKG_VERSION")}});
    let requests = [
        json!({"id": 0, "method": "initialize", "params": client}),
        json!({"id": 1, "method": method, "params": params}),
    ];
    let mut result = Value::Null;
    for request in requests {
        stdin.write_all(format!("{request}\n").as_bytes()).await?;
        result = loop {
            let line = lines.next_line().await?;
            let mut answer: Value = serde_json::from_str(&line.ok_or_else(|| silent(method))?)?;
            if answer["id"] == request["id"] {
                break answer["result"].take();
            }
        };
        if !result.is_object() {
            return Err(silent(method));
        }
        if request["id"] == 0 {
            stdin.write_all(b"{\"method\":\"initialized\"}\n").await?;
        }
    }
    Ok(result)
}

fn silent(method: &str) -> io::Error {
    io::Error::other(format!("it did not answer {method}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_windows_sandbox_can_be_chosen_in_the_old_way() {
        for (config, expected) in [
            (json!({"windows": null, "features": {}}), false),
            (json!({"windows": {"sandbox": "elevated"}}), true),
            (
                json!({"features": {"elevated_windows_sandbox": true}}),
                true,
            ),
            (
                json!({"features": {"elevated_windows_sandbox": false}}),
                false,
            ),
        ] {
            assert_eq!(has_windows_sandbox(&config), expected, "{config}");
        }
    }
}
