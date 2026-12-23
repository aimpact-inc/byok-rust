//! A user agent of launchd, in the domain of the graphical login.
#![allow(unsafe_code)]

use super::files::{MARK, ask, plain, refused, run, text};
use super::{Definition, Installed, Result, STOP_WITHIN_SECONDS, ServiceError, State};
use std::path::{Path, PathBuf};
use std::thread::sleep;
use std::time::{Duration, Instant};

const LAUNCHCTL: &str = "/bin/launchctl";
/// `launchctl print` ends with it when the domain has no such service.
const ABSENT: i32 = 113;
/// The user has no graphical login, so launchd runs nothing for it.
const NO_DOMAIN: i32 = 112;

pub(super) fn directory(home: &Path) -> PathBuf {
    home.join("Library/LaunchAgents")
}

pub(super) fn file_name(name: &str) -> String {
    format!("{name}.plist")
}

/// `ExitTimeOut` is 20 seconds without the key, and `byok run` may need more to end its agents.
pub(super) fn render(name: &str, definition: &Definition) -> Result<String> {
    let string = |text: &str| format!("<string>{}</string>", escape(text));
    let directory = text(&definition.directory, "the directory")?;
    let mut arguments = vec![string(text(&definition.program, "the program")?)];
    for argument in &definition.arguments {
        arguments.push(string(plain(argument, "an argument")?));
    }
    let arguments = arguments.join("\n        ");
    let label = string(name);
    let directory = string(directory);
    Ok(format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<!-- {MARK} -->
<plist version="1.0">
<dict>
    <key>Label</key>
    {label}
    <key>ProgramArguments</key>
    <array>
        {arguments}
    </array>
    <key>WorkingDirectory</key>
    {directory}
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <dict>
        <key>SuccessfulExit</key>
        <false/>
    </dict>
    <key>ThrottleInterval</key>
    <integer>10</integer>
    <key>ExitTimeOut</key>
    <integer>{STOP_WITHIN_SECONDS}</integer>
    <key>ProcessType</key>
    <string>Interactive</string>
</dict>
</plist>
"#
    ))
}

fn escape(text: &str) -> String {
    let text = text.replace('&', "&amp;");
    text.replace('<', "&lt;").replace('>', "&gt;")
}

fn unescape(text: &str) -> String {
    let text = text.replace("&lt;", "<").replace("&gt;", ">");
    text.replace("&amp;", "&")
}

pub(super) fn parse_definition(text: &str) -> Option<Installed> {
    let after = |key: &str| {
        let (_, rest) = text.split_once(&format!("<key>{key}</key>"))?;
        let (_, rest) = rest.split_once("<string>")?;
        let (value, _) = rest.split_once("</string>")?;
        Some(PathBuf::from(unescape(value)))
    };
    Some(Installed {
        program: after("ProgramArguments")?,
        directory: after("WorkingDirectory")?,
    })
}

fn domain() -> String {
    // SAFETY: the call has no conditions and cannot fail.
    format!("gui/{}", unsafe { libc::getuid() })
}

fn target(name: &str) -> String {
    format!("{}/{name}", domain())
}

/// What launchd says about the service, or `None` when it does not have it.
fn print(name: &str) -> Result<Option<String>> {
    let target = target(name);
    let arguments = ["print", &target];
    let output = ask(LAUNCHCTL, &arguments)?;
    match output.status.code() {
        Some(0) => Ok(Some(String::from_utf8_lossy(&output.stdout).into_owned())),
        Some(ABSENT | NO_DOMAIN) => Ok(None),
        Some(_) | None => Err(refused(LAUNCHCTL, &arguments, &output)),
    }
}

pub(super) fn reach() -> Result<()> {
    run(LAUNCHCTL, &["print", &domain()])
}

pub(super) fn loaded_from(name: &str) -> Result<Option<PathBuf>> {
    let unknown = "a service without a file";
    Ok(print(name)?.map(|said| value(&said, "path").unwrap_or(unknown).into()))
}

pub(super) fn load(name: &str, file: &Path) -> Result<()> {
    unload(name, file)?;
    start(name, file)
}

/// `bootout` can return before the program has ended, and a `bootstrap` fails until then.
pub(super) fn unload(name: &str, _: &Path) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(STOP_WITHIN_SECONDS.into()) * 2;
    let target = target(name);
    let arguments = ["bootout", &target];
    if print(name)?.is_none() {
        return Ok(());
    }
    let asked = ask(LAUNCHCTL, &arguments)?;
    while print(name)?.is_some() {
        if Instant::now() > deadline {
            return Err(if asked.status.success() {
                ServiceError::TimedOut
            } else {
                refused(LAUNCHCTL, &arguments, &asked)
            });
        }
        sleep(Duration::from_millis(100));
    }
    Ok(())
}

pub(super) fn start(name: &str, file: &Path) -> Result<()> {
    if print(name)?.is_some() {
        // It does nothing when the program runs.
        return run(LAUNCHCTL, &["kickstart", &target(name)]);
    }
    // Somebody may have disabled it, and then launchd does not take it.
    run(LAUNCHCTL, &["enable", &target(name)])?;
    run(
        LAUNCHCTL,
        &["bootstrap", &domain(), text(file, "the home directory")?],
    )
}

/// Nothing else keeps launchd from starting the program again.
pub(super) fn stop(name: &str, file: &Path) -> Result<()> {
    unload(name, file)
}

pub(super) fn forget() -> Result<()> {
    Ok(())
}

pub(super) fn state(name: &str) -> Result<State> {
    Ok(print(name)?.map_or(State::Stopped, |said| parse(&said)))
}

/// The settings of the service itself have one tab before them, those of its parts more.
fn value<'s>(said: &'s str, name: &str) -> Option<&'s str> {
    let lines = said.lines().filter_map(|line| line.strip_prefix('\t'));
    let mut settings = lines.filter_map(|line| line.split_once(" = "));
    let (_, value) = settings.find(|(key, _)| *key == name)?;
    Some(value)
}

fn parse(said: &str) -> State {
    if let Some(process) = value(said, "pid").and_then(|pid| pid.parse().ok()) {
        return State::Running(process);
    }
    match value(said, "state") {
        Some("spawn scheduled") => State::Waiting,
        Some(_) | None => State::Stopped,
    }
}

pub(super) fn needs_linger() -> Result<bool> {
    Ok(false)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use std::process::Command;

    /// No test may give launchd a service, because it would run on the Mac of a person.
    #[test]
    fn the_system_reads_the_file_as_it_was_meant() {
        let directory = tempfile::tempdir().unwrap();
        let arguments = ["--root", "/a & <b> \"c\" 'd'/$HOME %h", "空格 有"];
        let definition = Definition {
            description: "A test".into(),
            program: "/opt/a b/byok".into(),
            arguments: arguments.map(str::to_owned).to_vec(),
            directory: "/tmp/a&b".into(),
        };
        let file = directory.path().join(file_name("dev.byok.test"));
        let text = render("dev.byok.test", &definition).unwrap();
        super::super::files::write(&file, &text).unwrap();
        let installed = Installed {
            program: definition.program.clone(),
            directory: definition.directory.clone(),
        };
        assert_eq!(parse_definition(&text), Some(installed));
        let read = |key: &str| {
            let mut plutil = Command::new("/usr/bin/plutil");
            let output = plutil.args(["-extract", key, "raw", "-o", "-"]).arg(&file);
            let output = output.output().unwrap();
            assert!(output.status.success(), "{key}: {output:?}");
            let text = String::from_utf8(output.stdout).unwrap();
            text.trim_end_matches('\n').to_owned()
        };
        let lint = Command::new("/usr/bin/plutil")
            .arg("-lint")
            .arg(&file)
            .output();
        let lint = lint.unwrap();
        assert!(lint.status.success(), "{lint:?}");
        assert_eq!(read("Label"), "dev.byok.test");
        assert_eq!(read("ProgramArguments.0"), "/opt/a b/byok");
        for (index, argument) in arguments.iter().enumerate() {
            assert_eq!(read(&format!("ProgramArguments.{}", index + 1)), *argument);
        }
        assert_eq!(read("WorkingDirectory"), "/tmp/a&b");
        assert_eq!(read("KeepAlive.SuccessfulExit"), "false");
        assert_eq!(read("ExitTimeOut"), STOP_WITHIN_SECONDS.to_string());

        let broken = Definition {
            arguments: vec!["a\nb".into()],
            ..definition
        };
        let refused = render("dev.byok.test", &broken);
        assert!(matches!(refused, Err(ServiceError::Text(_))));
    }

    /// Recorded from `launchctl print` of macOS 26, shortened.
    #[test]
    fn a_state_is_the_one_of_the_service_and_not_of_a_part() {
        let running =
            "gui/501/x = {\n\tstate = running\n\n\tpid = 612\n\tspawn type = interactive (4)\n}";
        assert_eq!(parse(running), State::Running(612));
        let part = "gui/501/x = {\n\tendpoints = {\n\t\t\"a\" = {\n\t\t\tpid = 9\n\t\t}\n\t}\n\tstate = not running\n}";
        assert_eq!(parse(part), State::Stopped);
        let waiting = "gui/501/x = {\n\tstate = spawn scheduled\n}";
        assert_eq!(parse(waiting), State::Waiting);
    }
}
