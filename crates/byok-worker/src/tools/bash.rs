use super::text::{Cut, Decoder, Limit, MAX_BYTES, MAX_LINES, size, tail};
use super::{Answer, Call, Session, Stop, Why, lock};
use byok_platform::directory::Directory;
use byok_platform::output::{Output as Pipes, Stream};
use byok_platform::process_tree::OwnedTree;
use byok_platform::shell;
use serde::Deserialize;
use std::fs::File;
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::thread::sleep;
use std::time::{Duration, Instant};

const POLL: Duration = Duration::from_millis(10);
const END_WITHIN: Duration = Duration::from_secs(10);
/// How long the output may stay open after the last process has ended.
const DRAIN_WITHIN: Duration = Duration::from_secs(2);
/// What runs on after the shell, as the reader of a pipe, may write until it pauses this long.
const PAUSE: Duration = Duration::from_millis(100);
/// How many commands may leave processes behind. Each of them costs a record and a part of every look
/// at the process table.
const MOST_LEFT: usize = 32;
/// How much of the end of the output is held.
const HELD: usize = 2 * MAX_BYTES;
/// A command that never stops writing must not fill the disk.
const MAX_SAVED: u64 = 1 << 30;

/// The model can pass the first sentence on to the user. The description of `read` does not tell the
/// second one, because a session keeps the descriptions that it began with.
const NOT_ALLOWED: &str = "The user of this device does not let agents run commands without asking. \
    To see what is in a folder, read the folder.";

#[derive(Deserialize)]
pub(super) struct Bash {
    command: String,
    /// In seconds.
    #[serde(default)]
    timeout: Option<f64>,
}

/// The end of what a command writes. All of it goes to a file as soon as it is too much for an
/// answer.
struct Output {
    scratch: PathBuf,
    decoders: [Decoder; 2],
    /// The bytes, until there is a file for them.
    early: Vec<u8>,
    saved: Option<Result<Saved, String>>,
    text: String,
    /// `text` begins in the middle of a line.
    cut: bool,
    bytes: u64,
    length: usize,
    ends: usize,
    /// The length of the last line, and 0 after its end.
    last_line: usize,
    written: Instant,
    // Only for the test trial. Clear the buffer rather than publish a partial transcript.
    capture: Option<Result<String, ()>>,
}

struct Saved {
    file: File,
    path: PathBuf,
}

impl Saved {
    fn new(scratch: &Path) -> io::Result<Self> {
        let directory = Directory::follow(scratch)?;
        let mut number = 0;
        loop {
            let name = format!("pi-bash-{number}.log");
            match directory.create_new_file(name.as_ref()) {
                Err(error) if error.kind() == ErrorKind::AlreadyExists => number += 1,
                file => {
                    let path = scratch.join(name);
                    return Ok(Self { file: file?, path });
                }
            }
        }
    }
}

impl Output {
    fn new(scratch: PathBuf) -> Self {
        Self {
            scratch,
            decoders: Default::default(),
            early: Vec::new(),
            saved: None,
            text: String::new(),
            cut: false,
            bytes: 0,
            length: 0,
            ends: 0,
            last_line: 0,
            written: Instant::now(),
            capture: None,
        }
    }

    fn lines(&self) -> usize {
        self.ends + usize::from(self.last_line > 0)
    }

    fn read(&mut self, stream: Stream, bytes: &[u8]) {
        let text = self.decoders[stream as usize].push(bytes);
        self.push(bytes, &text);
    }

    /// Nothing comes any more, so half a character stays one.
    fn finish(&mut self) {
        for stream in 0..self.decoders.len() {
            let text = self.decoders[stream].finish();
            self.push(b"", text);
        }
    }

    fn push(&mut self, bytes: &[u8], text: &str) {
        self.written = Instant::now();
        self.bytes += bytes.len() as u64;
        self.length += text.len();
        self.ends += text.matches('\n').count();
        self.last_line = match text.rfind('\n') {
            Some(end) => text.len() - end - 1,
            None => self.last_line + text.len(),
        };
        self.text.push_str(text);
        if self.text.len() > 2 * HELD {
            let start = self.text.ceil_char_boundary(self.text.len() - HELD);
            self.cut = !self.text[..start].ends_with('\n');
            self.text.drain(..start);
        }
        match &mut self.capture {
            Some(Ok(full)) if full.len() + text.len() <= super::overflow::MAX_FILE => {
                full.push_str(text);
            }
            Some(capture) => *capture = Err(()),
            None => self.save(bytes),
        }
    }

    fn save(&mut self, bytes: &[u8]) {
        if self.saved.is_none() {
            self.early.extend_from_slice(bytes);
            let too_much = self.bytes.max(self.length as u64) > MAX_BYTES as u64;
            if too_much || self.lines() > MAX_LINES {
                let early = std::mem::take(&mut self.early);
                let saved = Saved::new(&self.scratch).and_then(|mut saved| {
                    saved.file.write_all(&early)?;
                    Ok(saved)
                });
                self.saved = Some(saved.map_err(|error| error.to_string()));
            }
        } else if let Some(Ok(saved)) = &mut self.saved {
            let written = if self.bytes > MAX_SAVED {
                Err(io::Error::other("it is larger than 1 GB"))
            } else {
                saved.file.write_all(bytes)
            };
            if let Err(error) = written {
                // A part would pass for the whole.
                let _ = std::fs::remove_file(&saved.path);
                self.saved = Some(Err(error.to_string()));
            }
        }
    }

    fn text(&self, if_empty: &str) -> String {
        // Without the line whose start is gone, unless it is all there is.
        let rest = self.text.split_once('\n').filter(|_| self.cut);
        let whole = rest.map(|(_, rest)| rest);
        let held = whole.filter(|rest| !rest.trim().is_empty());
        let Cut {
            text,
            lines,
            by,
            broken,
        } = tail(held.unwrap_or(&self.text));
        let text = if text.is_empty() { if_empty } else { text };
        let total = self.lines();
        if total <= MAX_LINES && self.length <= MAX_BYTES {
            return text.into();
        }
        let file = match &self.saved {
            Some(Ok(saved)) => format!("Full output: {}", saved.path.display()),
            Some(Err(error)) => format!("Could not save the full output: {error}"),
            None => unreachable!("what is cut has been saved"),
        };
        let first = total - lines + 1;
        let shown = if broken {
            let whole = size(self.last_line);
            format!(
                "last {} of line {first} (line is {whole})",
                size(text.len())
            )
        } else if by.map_or(self.length > MAX_BYTES, |by| by == Limit::Bytes) {
            let most = size(MAX_BYTES);
            format!("lines {first}-{total} of {total} ({most} limit)")
        } else {
            format!("lines {first}-{total} of {total}")
        };
        format!("{text}\n\n[Showing {shown}. {file}]")
    }
}

/// What a command has left: processes that run on in the background, or that could not be ended.
pub(super) struct Leftover {
    tree: OwnedTree,
    pipes: Pipes,
}

impl Leftover {
    /// Whether nothing of it runs any more. This kills nothing.
    pub(super) fn is_gone(&mut self) -> bool {
        self.tree.is_gone() && self.drain(Duration::ZERO, |_, _| {}).is_ok()
    }

    pub(super) fn end(
        &mut self,
        within: Duration,
        got: impl FnMut(Stream, &[u8]),
    ) -> Result<(), String> {
        self.tree.end(within).map_err(|error| error.to_string())?;
        self.drain(DRAIN_WITHIN, got)
    }

    /// A process that holds the output still runs, even if the tree does not know it.
    fn drain(
        &mut self,
        within: Duration,
        mut got: impl FnMut(Stream, &[u8]),
    ) -> Result<(), String> {
        let deadline = Instant::now() + within;
        while !self.pipes.has_ended() {
            let read = self.pipes.read(POLL.min(within), &mut got);
            read.map_err(|error| error.to_string())?;
            if Instant::now() >= deadline && !self.pipes.has_ended() {
                return Err("something still holds the output of a command".into());
            }
        }
        Ok(())
    }
}

impl Session {
    /// What a command leaves behind goes on, as a server does that is started in one call and asked
    /// in the next one. It ends with the session.
    fn keep(&self, mut left: Leftover) -> Result<(), String> {
        if left.is_gone() {
            return Ok(());
        }
        {
            let mut leftovers = lock(&self.leftovers);
            if leftovers.len() < MOST_LEFT {
                leftovers.push(left);
                return Ok(());
            }
        }
        // An ordinary command may take a moment to be gone.
        let deadline = Instant::now() + PAUSE;
        while Instant::now() < deadline {
            if left.is_gone() {
                return Ok(());
            }
            sleep(POLL);
        }
        self.end(left, |_, _| {})?;
        Err(format!(
            "The background processes of this command were ended, because those of {MOST_LEFT} \
             earlier commands still run. End some of them first."
        ))
    }

    fn end(&self, mut left: Leftover, got: impl FnMut(Stream, &[u8])) -> Result<(), String> {
        left.end(END_WITHIN, got).map_err(|error| {
            lock(&self.leftovers).push(left);
            format!("Processes of this command may still run: {error}.")
        })
    }
}

impl Call for Bash {
    fn check(&self) -> Result<(), String> {
        const MOST: f64 = 2_147_483.647;
        match self.timeout {
            Some(timeout) if !timeout.is_finite() || timeout <= 0.0 => {
                Err("Invalid timeout: must be a finite number of seconds".into())
            }
            Some(timeout) if timeout > MOST => {
                Err(format!("Invalid timeout: maximum is {MOST} seconds"))
            }
            _ => Ok(()),
        }
    }

    fn limit(&self) -> Option<Duration> {
        self.timeout.map(Duration::from_secs_f64)
    }

    fn stopped(&self, why: Why) -> String {
        match why {
            Why::Cancelled => "Command aborted".into(),
            Why::OutOfTime => format!(
                "Command timed out after {} seconds",
                self.timeout.unwrap_or_default()
            ),
        }
    }

    fn run(self: Box<Self>, session: &Session, stop: &Stop) -> Result<Answer, String> {
        if !session.runs_commands {
            return Err(NOT_ALLOWED.into());
        }
        let cwd = &session.cwd;
        if !cwd.exists() {
            return Err(format!(
                "Working directory does not exist: {}\nCannot execute bash commands.",
                cwd.display()
            ));
        }
        lock(&session.leftovers).retain_mut(|left| !left.is_gone());
        let root = shell::bash(&self.command, (*session.env).clone(), cwd.clone())
            .map_err(|error| error.to_string())?;
        let (tree, pipes) = session
            .trees
            .spawn_without_input(root)
            .map_err(|error| error.to_string())?;
        let mut output = Output::new(session.scratch.clone());
        let mut running = Leftover { tree, pipes };
        let epoch = session.bash_handoff.as_ref();
        let requested_at = lock(&stop.handed)
            .as_ref()
            .map(|handoff| handoff.request_epoch);
        if requested_at.is_some() {
            output.capture = Some(Ok(String::new()));
        }

        let start = Instant::now();
        let mut exit = None;
        let mut quiet = false;
        let stopped = loop {
            if exit.is_none() {
                match running.tree.try_wait() {
                    Ok(status) => {
                        exit = status.map(|status| (shell::exit_code(status), Instant::now()));
                    }
                    Err(error) => break Some(format!("The exit code is not known: {error}")),
                }
            }
            if let Some((_, at)) = exit
                && (running.pipes.has_ended()
                    || requested_at.is_none() && quiet && at.max(output.written).elapsed() >= PAUSE)
            {
                break None;
            }
            if let Some(why) = stop.why() {
                break Some(self.stopped(why) + &self.after_exit(why, exit, start));
            }
            if let (Some(epoch), Some(requested_at)) = (epoch, requested_at)
                && epoch.load(Ordering::Relaxed) != requested_at
                && let Some(handed) = lock(&stop.handed).take()
            {
                let status = concat!(
                    "Bash continues in the background during this turn. ",
                    "The worker saves a bounded text transcript if it can drain the output."
                );
                let _ = handed.response.send(status.to_owned().into());
            }
            match running
                .pipes
                .read(POLL, |stream, bytes| output.read(stream, bytes))
            {
                Ok(any) => quiet = !any,
                Err(error) => break Some(format!("The output cannot be read: {error}")),
            }
        };
        let left = if stopped.is_some() {
            session.end(running, |stream, bytes| output.read(stream, bytes))
        } else {
            // As in Pi: whoever writes later finds a broken pipe.
            running.pipes.close();
            session.keep(running)
        };
        output.finish();
        let mut failed = stopped.is_some();
        let mut text = match output.capture.take() {
            Some(Ok(_)) if left.is_err() => {
                "Bash output could not be fully drained and was not saved.".into()
            }
            Some(Ok(text)) => {
                let overflow = session
                    .files
                    .overflow
                    .as_ref()
                    .ok_or("scratch overflow unavailable")?;
                let redacted = overflow.text(text);
                overflow.note(&redacted, true)
            }
            Some(Err(())) => {
                "Bash transcript exceeded the overflow limit and was not saved.".into()
            }
            None => output.text(if failed { "" } else { "(no output)" }),
        };
        let mut add = |status: &str| {
            if !text.is_empty() {
                text.push_str("\n\n");
            }
            text.push_str(status);
        };
        match (stopped, exit) {
            (Some(status), _) => add(&status),
            (None, Some((code, _))) if code != 0 => {
                failed = true;
                add(&format!("Command exited with code {code}"));
            }
            (None, _) => {}
        }
        if let Err(problem) = left {
            failed = true;
            add(&problem);
        }
        Ok(Answer {
            failed,
            ..text.into()
        })
    }
}

impl Bash {
    /// Both matter to the model: how the command ended, and that something it had started went on.
    fn after_exit(&self, why: Why, exit: Option<(i32, Instant)>, start: Instant) -> String {
        match (why, exit) {
            (Why::OutOfTime, Some((code, at))) => format!(
                ". The shell exited with code {code} after {} seconds, but background processes it \
                 started kept writing output until the timeout.",
                ((at - start).as_secs_f64() * 10.0).round() / 10.0
            ),
            (Why::OutOfTime, None) | (Why::Cancelled, _) => String::new(),
        }
    }
}

#[test]
fn only_the_end_of_an_endless_output_is_held() {
    let directory = tempfile::tempdir().unwrap();
    let mut output = Output::new(directory.path().into());
    let piece = "é".repeat(1000) + "\n";
    for _ in 0..1000 {
        output.push(piece.as_bytes(), &piece);
        assert!(output.text.len() <= 2 * HELD && output.early.len() <= MAX_BYTES);
    }
    let Some(Ok(saved)) = &output.saved else {
        panic!("the output is not saved");
    };
    assert_eq!(
        std::fs::read(&saved.path).unwrap(),
        piece.repeat(1000).as_bytes()
    );
    assert!(
        output
            .text("")
            .contains("[Showing lines 976-1000 of 1000 (50.0KB limit).")
    );
}

#[test]
fn an_output_that_would_fill_the_disk_is_not_kept() {
    let directory = tempfile::tempdir().unwrap();
    let mut output = Output::new(directory.path().into());
    output.push(&[b'a'; MAX_BYTES + 1], &"a".repeat(MAX_BYTES + 1));
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    output.bytes = MAX_SAVED;
    output.push(b"a", "a");
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    assert!(output.text("").contains("Could not save the full output"));
}
