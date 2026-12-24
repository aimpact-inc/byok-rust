//! A unit of the systemd instance of the user.
#![allow(unsafe_code)]

use super::files::{MARK, ask, plain, refused, run, text};
use super::{Definition, Installed, Result, STOP_WITHIN_SECONDS, ServiceError, State};
use std::fs;
use std::io;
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
    let description = setting(plain(&definition.description, "the description")?)?;
    let directory = setting(text(&definition.directory, "the directory")?)?;
    let mut line = quote(text(&definition.program, "the program")?);
    for argument in &definition.arguments {
        line.push(' ');
        // systemd replaces variables in the arguments, and not in the program.
        line.push_str(&quote(plain(argument, "an argument")?).replace('$', "$$"));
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

/// A setting without quotes. systemd drops a space at its end, and a `\` there takes the next line
/// into the setting.
fn setting(text: &str) -> Result<String> {
    if text.ends_with(|end: char| end == '\\' || end.is_whitespace()) {
        return Err(ServiceError::Text(
            "a name with a space or a `\\` at its end",
        ));
    }
    Ok(percent(text))
}

/// One word of `ExecStart`.
fn quote(word: &str) -> String {
    let word = percent(word).replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{word}\"")
}

pub(super) fn parse_definition(text: &str) -> Option<Installed> {
    let value = |name: &str| text.lines().find_map(|line| line.strip_prefix(name));
    let mut program = String::new();
    let mut quoted = value("ExecStart=\"")?.chars();
    loop {
        match quoted.next()? {
            '"' => break,
            '\\' => program.push(quoted.next()?),
            other => program.push(other),
        }
    }
    let plain = |text: &str| PathBuf::from(text.replace("%%", "%"));
    Some(Installed {
        program: plain(&program),
        directory: plain(value("WorkingDirectory=")?),
    })
}

/// `false` when systemd has no instance for the user, as without a login. Then no service of it runs.
fn has_manager() -> bool {
    super::files::runtime_directory().join("systemd").exists()
}

fn control(verb: &str, name: &str) -> Result<()> {
    run(SYSTEMCTL, &["--user", verb, &file_name(name)])
}

pub(super) fn reach() -> Result<()> {
    run(SYSTEMCTL, &["--user", "show", "--property=Version"])
}

pub(super) fn loaded_from(name: &str) -> Result<Option<PathBuf>> {
    let from = show(name, "FragmentPath")?;
    Ok(from.filter(|from| !from.is_empty()).map(PathBuf::from))
}

pub(super) fn load(name: &str, _: &Path) -> Result<()> {
    forget()?;
    control("enable", name)?;
    control("restart", name)
}

pub(super) fn unload(name: &str, file: &Path) -> Result<()> {
    if !has_manager() {
        // What `disable` does.
        let link = file
            .with_file_name("default.target.wants")
            .join(file_name(name));
        return match fs::remove_file(link) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error.into()),
            Ok(()) | Err(_) => Ok(()),
        };
    }
    run(SYSTEMCTL, &["--user", "disable", "--now", &file_name(name)])
}

pub(super) fn start(name: &str, _: &Path) -> Result<()> {
    control("start", name)
}

pub(super) fn stop(name: &str, _: &Path) -> Result<()> {
    if !has_manager() {
        return Ok(());
    }
    control("stop", name)
}

/// Reads the files again.
pub(super) fn forget() -> Result<()> {
    if !has_manager() {
        return Ok(());
    }
    run(SYSTEMCTL, &["--user", "daemon-reload"])
}

/// A property of the unit, or `None` without a manager.
fn show(name: &str, property: &str) -> Result<Option<String>> {
    if !has_manager() {
        return Ok(None);
    }
    let (unit, property) = (file_name(name), format!("--property={property}"));
    let arguments = ["--user", "show", "--value", &property, &unit];
    let output = ask(SYSTEMCTL, &arguments)?;
    if !output.status.success() {
        return Err(refused(SYSTEMCTL, &arguments, &output));
    }
    Ok(Some(
        String::from_utf8_lossy(&output.stdout).trim().to_owned(),
    ))
}

pub(super) fn state(name: &str) -> Result<State> {
    if show(name, "SubState")?.as_deref() == Some("auto-restart") {
        return Ok(State::Waiting);
    }
    let process = show(name, "MainPID")?.and_then(|process| process.parse().ok());
    Ok(match process {
        Some(process) if process != 0 => State::Running(process),
        Some(_) | None => State::Stopped,
    })
}

pub(super) fn needs_linger() -> Result<bool> {
    // SAFETY: the call has no conditions and cannot fail.
    let user = unsafe { libc::getuid() }.to_string();
    let arguments = ["show-user", &user, "--property=Linger", "--value"];
    let output = ask("loginctl", &arguments)?;
    if !output.status.success() {
        return Err(refused("loginctl", &arguments, &output));
    }
    Ok(output.stdout.trim_ascii() != b"yes")
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn a_word_reaches_the_program_as_it_is() {
        let definition = Definition {
            description: "100 % byok".into(),
            program: r#"/opt/a $b "c"/byok"#.into(),
            arguments: vec!["/$HOME %h \"c\" \\ 有".into()],
            directory: "/tmp/50%".into(),
        };
        let unit = render("byok", &definition).unwrap();
        for line in [
            "Description=100 %% byok",
            r#"ExecStart="/opt/a $b \"c\"/byok" "/$$HOME %%h \"c\" \\ 有""#,
            "WorkingDirectory=/tmp/50%%",
        ] {
            assert!(unit.lines().any(|own| own == line), "{line}: {unit}");
        }
        let installed = Installed {
            program: definition.program.clone(),
            directory: definition.directory.clone(),
        };
        assert_eq!(parse_definition(&unit), Some(installed));

        let of = |description: &str, directory: &str| Definition {
            description: description.into(),
            directory: directory.into(),
            ..definition.clone()
        };
        for broken in [
            of("a\nExecStart=/bin/sh", "/tmp"),
            of("a", "/tmp\\"),
            of("a", "/tmp "),
        ] {
            assert!(render("byok", &broken).is_err(), "{broken:?}");
        }
    }
}
