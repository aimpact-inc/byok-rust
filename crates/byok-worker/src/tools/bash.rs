use super::text::{Cut, Decoder, Limit, MAX_BYTES, MAX_LINES, size, tail};
use super::{Answer, Call, Session, Stop, Why, lock};
use byok_platform::directory::Directory;
use byok_platform::process_tree::OwnedTree;
use byok_platform::shell;
use serde::Deserialize;
use std::fs::File;
use std::io::{self, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread::{JoinHandle, sleep};
use std::time::{Duration, Instant};

const POLL: Duration = Duration::from_millis(10);
const END_WITHIN: Duration = Duration::from_secs(10);
/// How long the output may stay open after the last process has ended.
const DRAIN_WITHIN: Duration = Duration::from_secs(2);
/// What runs on after the shell, as the reader of a pipe, may write until it pauses this long.
const PAUSE: Duration = Duration::from_millis(100);
/// How much of the end of the output is held.
const HELD: usize = 2 * MAX_BYTES;
/// A command that never stops writing must not fill the disk.
const MAX_SAVED: u64 = 1 << 30;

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
            early: Vec::new(),
            saved: None,
            text: String::new(),
            cut: false,
            bytes: 0,
            length: 0,
            ends: 0,
            last_line: 0,
            written: Instant::now(),
        }
    }

    fn lines(&self) -> usize {
        self.ends + usize::from(self.last_line > 0)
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
        self.save(bytes);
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
        } else if by == Some(Limit::Bytes) {
            let most = size(MAX_BYTES);
            format!("lines {first}-{total} of {total} ({most} limit)")
        } else {
            format!("lines {first}-{total} of {total}")
        };
        format!("{text}\n\n[Showing {shown}. {file}]")
    }
}

/// A command that is not proven ended.
pub(super) struct Leftover {
    tree: OwnedTree,
    readers: Vec<JoinHandle<()>>,
}

impl Leftover {
    fn drained(&self) -> bool {
        self.readers.iter().all(JoinHandle::is_finished)
    }

    /// A process that holds the output still runs, even if the tree does not know it.
    pub(super) fn end(&mut self) -> Result<(), String> {
        self.tree
            .end(END_WITHIN)
            .map_err(|error| error.to_string())?;
        let deadline = Instant::now() + DRAIN_WITHIN;
        while !self.drained() {
            if Instant::now() >= deadline {
                return Err("something still holds the output of a command".into());
            }
            sleep(Duration::from_millis(1));
        }
        Ok(())
    }

    fn read(
        &mut self,
        mut stream: impl Read + Send + 'static,
        output: &Arc<Mutex<Output>>,
    ) -> io::Result<()> {
        let output = output.clone();
        let read = move || {
            let mut decoder = Decoder::default();
            let mut piece = vec![0; 64 * 1024];
            loop {
                match stream.read(&mut piece) {
                    Ok(length @ 1..) => {
                        let bytes = &piece[..length];
                        lock(&output).push(bytes, &decoder.push(bytes));
                    }
                    Err(error) if error.kind() == ErrorKind::Interrupted => {}
                    Ok(0) | Err(_) => break,
                }
            }
            lock(&output).push(b"", decoder.finish());
        };
        let thread = std::thread::Builder::new().name("byok-output".into());
        self.readers.push(thread.spawn(read)?);
        Ok(())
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
        let cwd = &session.cwd;
        if !cwd.exists() {
            return Err(format!(
                "Working directory does not exist: {}\nCannot execute bash commands.",
                cwd.display()
            ));
        }
        let failed = |error: io::Error| error.to_string();
        let root = shell::bash(&self.command, session.env.clone(), cwd.clone()).map_err(failed)?;
        let (tree, pipes) = session
            .trees
            .spawn(root)
            .map_err(|error| error.to_string())?;
        drop(pipes.stdin);
        let output = Arc::new(Mutex::new(Output::new(session.scratch.clone())));
        let mut running = Leftover {
            tree,
            readers: Vec::new(),
        };
        running
            .read(pipes.stdout, &output)
            .and_then(|()| running.read(pipes.stderr, &output))
            .map_err(failed)?;

        let start = Instant::now();
        let mut exit = None;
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
                && (running.drained() || at.max(lock(&output).written).elapsed() >= PAUSE)
            {
                break None;
            }
            if let Some(why) = stop.wait(POLL) {
                break Some(self.stopped(why) + &self.after_exit(why, exit, start));
            }
        };
        let ended = running.end();
        let mut failed = stopped.is_some();
        let mut text = lock(&output).text(if failed { "" } else { "(no output)" });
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
        if let Err(error) = ended {
            failed = true;
            add(&format!(
                "Processes of this command may still run: {error}."
            ));
            lock(&session.leftovers).push(running);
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
