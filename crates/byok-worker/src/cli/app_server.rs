//! One question to the app server of Codex, before a session.

use oar::McpServer;
use serde_json::{Map, Value, json};
use std::io;
use std::path::Path;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

/// The agent reads the configuration that belongs to `cwd`, as its session does.
pub(super) fn command(program: &Path, cwd: &Path) -> Command {
    let mut command = Command::new(program);
    command
        .current_dir(cwd)
        .stderr(Stdio::null())
        .kill_on_drop(true);
    command
}

/// For every MCP server that the user has turned on, one with its name that cannot start. Those of
/// `ours` take the place of the one with their name anyway.
///
/// Fails when that is not possible: Codex does not begin without a server that is `required`, and
/// `oar` takes only some names.
///
/// `oar` turns every server on that it names, and Codex then forgets what an argument says about the
/// others. TODO(botiverse/oar-rs): turn them off when `oar` can say `enabled = false`.
pub(super) async fn dead_servers(
    program: &Path,
    cwd: &Path,
    ours: &[byok_runtime::McpServer],
) -> io::Result<Vec<McpServer>> {
    let config = config(program, cwd).await?;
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

/// Whether the user has said what a command may write, in the old way or as a set of permissions.
pub(super) async fn names_a_sandbox(program: &Path, cwd: &Path) -> io::Result<bool> {
    let config = config(program, cwd).await?;
    let mut settings = ["sandbox_mode", "default_permissions"].iter();
    Ok(settings.any(|name| config.get(*name).is_some_and(|value| !value.is_null())))
}

/// The configuration that a session in `cwd` gets.
async fn config(program: &Path, cwd: &Path) -> io::Result<Map<String, Value>> {
    let params = json!({"cwd": cwd, "includeLayers": false});
    let mut answer = ask(command(program, cwd), "config/read", params).await?;
    match answer["config"].take() {
        Value::Object(config) => Ok(config),
        _ => Err(silent("config/read")),
    }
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
