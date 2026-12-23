//! A unit of the systemd instance of the user.
#![allow(unsafe_code)]

use super::files::{MARK, ask, plain, refused, run, text};
use super::{Definition, Result, STOP_WITHIN_SECONDS, State};
use std::path::{Path, PathBuf};

const SYSTEMCTL: &str = "systemctl";

pub(super) fn directory(home: &Path) -> PathBuf {
    let config = std::env::var_os("XDG_CONFIG_HOME").map(PathBuf::from);
    let config = config.filter(|config| config.is_absolute());
    let config = config.unwrap_or_else(|| home.join(".config"));
    config.join("systemd/user")
}

pub(super) fn file_name(name: &str) -> String {
    format!("{name}.service")
}

/// `KillMode=mixed`, because the program ends its agents itself: only what is left of them after it
/// gets a signal of systemd.
pub(super) fn render(_: &str, definition: &Definition) -> Result<String> {
    let description = percent(plain(&definition.description, "the description")?);
    let directory = percent(text(&definition.directory, "the directory")?);
    let mut line = quote(text(&definition.program, "the program")?);
    for argument in &definition.arguments {
        line.push(' ');
        line.push_str(&quote(plain(argument, "an argument")?));
    }
    Ok(format!(
        "# {MARK}
[Unit]
Description={description}

[Service]
ExecStart={line}
WorkingDirectory={directory}
Restart=on-failure
RestartSec=10
KillMode=mixed
TimeoutStopSec={STOP_WITHIN_SECONDS}

[Install]
WantedBy=default.target
"
    ))
}

fn percent(text: &str) -> String {
    text.replace('%', "%%")
}

/// One word of `ExecStart`, in which systemd would replace `%h` and `$HOME`.
fn quote(word: &str) -> String {
    let word = percent(word).replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{}\"", word.replace('$', "$$"))
}

fn control(verb: &str, name: &str) -> Result<()> {
    run(SYSTEMCTL, &["--user", verb, &file_name(name)])
}

pub(super) fn load(name: &str, _: &Path) -> Result<()> {
    forget()?;
    control("enable", name)?;
    control("restart", name)
}

pub(super) fn unload(name: &str) -> Result<()> {
    run(SYSTEMCTL, &["--user", "disable", "--now", &file_name(name)])
}

pub(super) fn start(name: &str, _: &Path) -> Result<()> {
    control("start", name)
}

pub(super) fn stop(name: &str) -> Result<()> {
    control("stop", name)
}

/// Reads the files again.
pub(super) fn forget() -> Result<()> {
    run(SYSTEMCTL, &["--user", "daemon-reload"])
}

pub(super) fn state(name: &str) -> Result<State> {
    let unit = file_name(name);
    let what = "--property=ActiveState,SubState,MainPID";
    let arguments = ["--user", "show", what, &unit];
    let output = ask(SYSTEMCTL, &arguments)?;
    if !output.status.success() {
        return Err(refused(SYSTEMCTL, &arguments, &output));
    }
    let said = String::from_utf8_lossy(&output.stdout);
    let value = |name: &str| {
        let mut lines = said.lines().filter_map(|line| line.split_once('='));
        lines.find(|(key, _)| *key == name).map(|(_, value)| value)
    };
    if value("SubState") == Some("auto-restart") {
        return Ok(State::Waiting);
    }
    let process = value("MainPID").and_then(|process| process.parse().ok());
    Ok(match process {
        Some(process) if process != 0 => State::Running(process),
        Some(_) | None => State::Stopped,
    })
}

pub(super) fn outlives_the_login() -> Result<bool> {
    // SAFETY: the call has no conditions and cannot fail.
    let user = unsafe { libc::getuid() }.to_string();
    let arguments = ["show-user", &user, "--property=Linger", "--value"];
    let output = ask("loginctl", &arguments)?;
    if !output.status.success() {
        return Err(refused("loginctl", &arguments, &output));
    }
    Ok(output.stdout.trim_ascii() == b"yes")
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn a_word_reaches_the_program_as_it_is() {
        let definition = Definition {
            description: "100 % byok".into(),
            program: "/opt/a b/byok".into(),
            arguments: vec!["/$HOME %h \"c\" \\ 有".into()],
            directory: "/tmp/50%".into(),
        };
        let unit = render("byok", &definition).unwrap();
        for line in [
            "Description=100 %% byok",
            r#"ExecStart="/opt/a b/byok" "/$$HOME %%h \"c\" \\ 有""#,
            "WorkingDirectory=/tmp/50%%",
        ] {
            assert!(unit.lines().any(|own| own == line), "{line}: {unit}");
        }
        let broken = Definition {
            description: "a\nExecStart=/bin/sh".into(),
            ..definition
        };
        assert!(render("byok", &broken).is_err());
    }
}
