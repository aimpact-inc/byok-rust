//! Whether an agent uses a subscription of its user. `oar` can tell who is signed in, but not that a
//! key or another service of the configuration goes first.

use super::app_server;
use serde_json::{Value, json};
use std::io;
use std::path::Path;
use std::process::Stdio;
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
        let command = app_server::command(program, cwd);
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

async fn app_server(command: Command) -> io::Result<bool> {
    let account = app_server::ask(command, "account/read", json!({})).await?;
    Ok(account["account"]["type"] == "chatgpt" && account["requiresOpenaiAuth"] != false)
}

fn silent() -> io::Error {
    io::Error::other("it did not tell its account")
}
