//! Whether an agent uses a subscription of its user. `oar` can tell who is signed in, but not that a
//! key or another service of the configuration goes first.

use serde_json::{Value, json};
use std::io;
use std::path::Path;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

/// Where the agent tells what it uses.
#[derive(Clone, Copy, Debug)]
pub(super) enum Account {
    /// `account/read` of the app server of Codex.
    AppServer,
    /// `auth status` of Claude Code.
    AuthStatus,
}

impl Account {
    /// The agent reads the configuration that belongs to `cwd`, as its session does. An error when it
    /// does not say. Codex asks its service, so that happens without a network too.
    pub(super) async fn is_subscription(self, program: &Path, cwd: &Path) -> io::Result<bool> {
        let mut command = Command::new(program);
        command
            .current_dir(cwd)
            .stderr(Stdio::null())
            .kill_on_drop(true);
        match self {
            Self::AppServer => app_server(command).await,
            Self::AuthStatus => auth_status(command).await,
        }
    }
}

async fn auth_status(mut command: Command) -> io::Result<bool> {
    command.args(["auth", "status", "--json"]);
    let output = command.stdin(Stdio::null()).output().await?;
    let status: Value = serde_json::from_slice(&output.stdout)?;
    let Some(is_signed_in) = status["loggedIn"].as_bool() else {
        return Err(silent());
    };
    let absent_or = |name: &str, value: &str| status[name].is_null() || status[name] == value;
    Ok(is_signed_in
        && status["authMethod"] == "claude.ai"
        && absent_or("apiProvider", "firstParty")
        && absent_or("apiKeySource", ""))
}

async fn app_server(mut command: Command) -> io::Result<bool> {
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
        json!({"id": 1, "method": "account/read", "params": {}}),
    ];
    let mut account = Value::Null;
    for request in requests {
        stdin.write_all(format!("{request}\n").as_bytes()).await?;
        account = loop {
            let line = lines.next_line().await?.ok_or_else(silent)?;
            let mut answer: Value = serde_json::from_str(&line)?;
            if answer["id"] == request["id"] {
                break answer["result"].take();
            }
        };
        if !account.is_object() {
            return Err(silent());
        }
        if request["id"] == 0 {
            stdin.write_all(b"{\"method\":\"initialized\"}\n").await?;
        }
    }
    Ok(account["account"]["type"] == "chatgpt" && account["requiresOpenaiAuth"] != false)
}

fn silent() -> io::Error {
    io::Error::other("it did not tell its account")
}
