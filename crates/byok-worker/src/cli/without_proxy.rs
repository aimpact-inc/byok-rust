//! Keeps the proxy of the user away from the MCP servers, whose addresses it would learn.

use byok_runtime::{Launch, OpenError};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::path::PathBuf;

const NAMES: [&str; 2] = ["NO_PROXY", "no_proxy"];
const LOOPBACK: &str = "127.0.0.1,localhost";

type Env = BTreeMap<String, Option<String>>;

/// An agent puts variables from files of the user over its environment.
#[derive(Debug)]
pub(super) struct WithoutProxy {
    /// Those variables. The last one of a name counts.
    pub(super) files: fn(&Launch) -> Vec<(String, String)>,
    /// The argument for settings that win over the files. An agent without one does not start when a
    /// file sends the addresses to the proxy.
    pub(super) settings: Option<&'static str>,
}

impl WithoutProxy {
    /// The environment and the arguments with which the agent reaches this machine directly.
    pub(super) fn of(&self, launch: &Launch) -> Result<(Env, Vec<String>), OpenError> {
        let files = (self.files)(launch);
        if self.settings.is_none() {
            let is_name = |name: &str| NAMES.contains(&name);
            let lists = files.iter().filter(|(name, _)| is_name(name));
            if let Some((name, _)) = lists.rev().find(|(_, hosts)| !has_loopback(hosts)) {
                return Err(OpenError::Failed(format!(
                    "the .env file of the agent sets {name} without 127.0.0.1, so a proxy would \
                     learn the addresses of the MCP servers"
                )));
            }
        }
        let own = NAMES.map(|name| {
            let of_file = files.iter().rev().find(|(set, _)| set == name);
            let of_env = || launch.env.get(OsStr::new(name))?.to_str();
            of_file.map(|(_, hosts)| &**hosts).or_else(of_env)
        });
        let hosts = with_loopback(own.into_iter().flatten());
        let args = self.settings.map(|settings| {
            let env = json!({"env": {NAMES[0]: hosts, NAMES[1]: hosts}});
            format!("{settings}={env}")
        });
        let env = NAMES.map(|name| (name.to_owned(), Some(hosts.clone())));
        Ok((env.into(), args.into_iter().collect()))
    }
}

/// Of `CODEX_HOME/.env`, read as Codex reads it.
pub(super) fn env_file(launch: &Launch) -> Vec<(String, String)> {
    let file = directory(launch, "CODEX_HOME", ".codex").join(".env");
    let variables = dotenvy::from_path_iter(file).into_iter().flatten();
    variables.flatten().collect()
}

/// Of `env` in the settings of the user and of the project. Claude Code reads them in this order.
pub(super) fn claude_settings(launch: &Launch) -> Vec<(String, String)> {
    let project = launch.cwd.join(".claude");
    let files = [
        directory(launch, "CLAUDE_CONFIG_DIR", ".claude").join("settings.json"),
        project.join("settings.json"),
        project.join("settings.local.json"),
    ];
    let settings = files.iter().filter_map(|file| {
        let settings: Value = serde_json::from_slice(&std::fs::read(file).ok()?).ok()?;
        settings["env"].as_object().cloned()
    });
    let variables = settings.flatten();
    variables
        .filter_map(|(name, value)| Some((name, value.as_str()?.to_owned())))
        .collect()
}

fn directory(launch: &Launch, variable: &str, in_home: &str) -> PathBuf {
    let set = |name: &str| launch.env.get(OsStr::new(name)).filter(|it| !it.is_empty());
    let home = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
    let of_home = || PathBuf::from(set(home).cloned().unwrap_or_default()).join(in_home);
    set(variable).map_or_else(of_home, PathBuf::from)
}

fn has_loopback(hosts: &str) -> bool {
    let mut each = hosts.split(',').map(str::trim);
    hosts.trim() == "*" || each.any(|host| ["127.0.0.1", "127.0.0.0/8"].contains(&host))
}

/// What the user has there, and this machine.
fn with_loopback<'a>(own: impl Iterator<Item = &'a str>) -> String {
    let mut hosts: Vec<&str> = Vec::new();
    for host in own.chain([LOOPBACK]).flat_map(|hosts| hosts.split(',')) {
        let host = host.trim();
        // For some programs it means every host only when it is alone.
        if host == "*" {
            return host.into();
        }
        if !host.is_empty() && !hosts.contains(&host) {
            hosts.push(host);
        }
    }
    hosts.join(",")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_hosts_of_the_user_stay_without_a_proxy() {
        for (own, expected) in [
            (&[][..], LOOPBACK),
            (&[""], LOOPBACK),
            (
                &["10.0.0.1", ".corp, localhost"],
                "10.0.0.1,.corp,localhost,127.0.0.1",
            ),
            (&["*"], "*"),
        ] {
            assert_eq!(with_loopback(own.iter().copied()), expected);
        }
    }
}
