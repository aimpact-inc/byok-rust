use super::text::{lossy, whole_end, whole_start, with_notes};
use super::{Call, MAX_OUTPUT, Stop, Why, Workspace, lock};
use byok_platform::directory::Directory;
use byok_platform::process_tree::OwnedTree;
use byok_platform::shell;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::io::{self, BufRead, BufReader, Read};
use std::sync::{Arc, Mutex};
use std::thread::{JoinHandle, sleep};
use std::time::{Duration, Instant};

const DEFAULT_LIMIT: Duration = Duration::from_secs(120);
pub(super) const MAX_LIMIT: Duration = Duration::from_secs(600);
const POLL: Duration = Duration::from_millis(10);
const END_WITHIN: Duration = Duration::from_secs(10);
/// How long the output may stay open after the last process has ended.
const DRAIN_WITHIN: Duration = Duration::from_secs(2);
/// The start of the output that is kept. The rest of [`MAX_OUTPUT`] is for its end.
const HEAD: usize = 10 * 1024;
const TAIL: usize = MAX_OUTPUT - HEAD;
/// The longest piece of a line that is kept together when stdout and stderr are written at once.
const PIECE: usize = 8 * 1024;

pub(super) fn about() -> (String, Value, &'static [&'static str]) {
    (
        format!(
            "Run a command line: in bash on macOS and Linux, and in Windows PowerShell on Windows. \
             This is not a sandbox: the command starts in the workspace, \
             but it can read and change every file of the user and use the network, so be as \
             careful as the user would be. It has no input. It returns stdout and stderr together, \
             with the exit status. Of more than {} KB only the start and the end are kept. When \
             the command ends, everything that it left running in the background is ended too.",
            MAX_OUTPUT / 1024
        ),
        json!({
            "command": { "type": "string", "minLength": 1 },
            "timeout_seconds": {
                "type": "integer",
                "minimum": 1,
                "maximum": MAX_LIMIT.as_secs(),
                "description": format!("The default is {}.", DEFAULT_LIMIT.as_secs()),
            },
        }),
        &["command"],
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Run {
    command: String,
    #[serde(default)]
    timeout_seconds: Option<Seconds>,
}

/// Checked here, because the limit is needed before the command runs.
#[derive(Clone, Copy, Deserialize)]
#[serde(try_from = "u64")]
struct Seconds(Duration);

impl TryFrom<u64> for Seconds {
    type Error = String;

    fn try_from(seconds: u64) -> Result<Self, String> {
        let limit = Duration::from_secs(seconds);
        if limit.is_zero() || limit > MAX_LIMIT {
            return Err(format!("`timeout_seconds` is 1 to {}", MAX_LIMIT.as_secs()));
        }
        Ok(Self(limit))
    }
}

/// The start and the end of what a command writes. Everything between is dropped as it comes.
#[derive(Default)]
struct Output {
    head: Vec<u8>,
    tail: VecDeque<u8>,
    dropped: u64,
}

impl Output {
    fn push(&mut self, bytes: &[u8]) {
        let (head, rest) = bytes.split_at(bytes.len().min(HEAD - self.head.len()));
        self.head.extend_from_slice(head);
        self.tail.extend(rest);
        let over = self.tail.len().saturating_sub(TAIL);
        self.tail.drain(..over);
        self.dropped += over as u64;
    }

    fn text(&self) -> String {
        let tail: Vec<u8> = self.tail.iter().copied().collect();
        if self.dropped == 0 {
            return lossy(&[self.head.as_slice(), &tail].concat());
        }
        format!(
            "{}\n\n[{} bytes are left out here. Write the output to a file to see all of it.]\n\n{}",
            lossy(whole_end(&self.head)),
            self.dropped,
            lossy(whole_start(&tail))
        )
    }
}

/// A command that is not proven ended.
pub(super) struct Leftover {
    tree: OwnedTree,
    readers: Vec<JoinHandle<()>>,
}

impl Leftover {
    /// A process that holds the output still runs, even if the tree does not know it.
    pub(super) fn end(&mut self) -> Result<(), String> {
        self.tree
            .end(END_WITHIN)
            .map_err(|error| error.to_string())?;
        let deadline = Instant::now() + DRAIN_WITHIN;
        while !self.readers.iter().all(JoinHandle::is_finished) {
            if Instant::now() >= deadline {
                return Err("something still holds the output of a command".into());
            }
            sleep(Duration::from_millis(1));
        }
        Ok(())
    }

    fn read(
        &mut self,
        stream: impl Read + Send + 'static,
        output: Arc<Mutex<Output>>,
    ) -> io::Result<()> {
        let read = move || {
            let mut stream = BufReader::with_capacity(PIECE, stream);
            let mut piece = Vec::new();
            // Whole lines, so that the two streams do not mix within one.
            while let Ok(1..) = (&mut stream)
                .take(PIECE as u64)
                .read_until(b'\n', &mut piece)
            {
                lock(&output).push(&piece);
                piece.clear();
            }
        };
        self.readers.push(
            std::thread::Builder::new()
                .name("byok-output".into())
                .spawn(read)?,
        );
        Ok(())
    }
}

impl Call for Run {
    fn limit(&self) -> Duration {
        self.timeout_seconds.map_or(DEFAULT_LIMIT, |limit| limit.0)
    }

    fn run(self: Box<Self>, workspace: &Workspace, stop: &Stop) -> Result<String, String> {
        let failed = |error: io::Error| format!("The command did not start: {error}.");
        // A program takes a path and no handle.
        let here = Directory::open(&workspace.path).and_then(|directory| directory.id());
        if here.map_err(failed)? != workspace.root.id().map_err(failed)? {
            return Err(
                "The workspace is no longer in its place. The command did not start.".into(),
            );
        }
        let root = shell::root(&self.command, workspace.env.clone(), workspace.path.clone())
            .map_err(failed)?;
        stop.check()?;
        let (tree, pipes) = workspace
            .trees
            .spawn(root)
            .map_err(|error| format!("The command did not start: {error}."))?;
        drop(pipes.stdin);
        let output = Arc::new(Mutex::new(Output::default()));
        let mut running = Leftover {
            tree,
            readers: Vec::new(),
        };
        running
            .read(pipes.stdout, output.clone())
            .and_then(|()| running.read(pipes.stderr, output.clone()))
            .map_err(failed)?;

        let status = loop {
            match running.tree.try_wait() {
                Ok(None) => {}
                ended => break ended.map(|status| status.ok_or(())),
            }
            if stop.wait(POLL).is_some() {
                break Ok(Err(()));
            }
        };
        let ended = running.end();
        let text = lock(&output).text();
        let mut notes = Vec::new();
        if text.is_empty() {
            notes.push("There is no output.".into());
        }
        let mut whole = true;
        match (status, stop.why()) {
            (Ok(Ok(status)), _) => notes.push(status.to_string()),
            (_, Some(Why::OutOfTime(limit))) => {
                whole = false;
                notes.push(format!(
                    "Stopped after {} seconds, with everything that the command had started. \
                     `timeout_seconds` can be up to {}.",
                    limit.as_secs(),
                    MAX_LIMIT.as_secs()
                ));
            }
            (_, Some(Why::Cancelled)) => {
                whole = false;
                notes.push("Cancelled, with everything that the command had started.".into());
            }
            (Err(error), None) => {
                whole = false;
                notes.push(format!("The exit status is not known: {error}"));
            }
            (Ok(Err(())), None) => unreachable!("only a stop ends the wait early"),
        }
        if let Err(error) = ended {
            whole = false;
            notes.push(format!("Processes of this command may still run: {error}."));
            lock(&workspace.leftovers).push(running);
        }
        let text = with_notes(text, &notes);
        if whole { Ok(text) } else { Err(text) }
    }
}

#[test]
fn the_middle_of_a_long_output_is_dropped_as_it_comes() {
    let mut output = Output::default();
    output.push(b"start\n");
    for _ in 0..1000 {
        output.push(&"é".repeat(1000).into_bytes());
        assert!(output.head.len() + output.tail.len() <= MAX_OUTPUT);
    }
    output.push(b"\nend");
    let text = output.text();
    assert!(text.starts_with("start\n") && text.ends_with("\nend"));
    let dropped = 6 + 2_000_000 + 4 - MAX_OUTPUT;
    assert!(text.contains(&format!("[{dropped} bytes")));
    assert!(!text.contains('\u{fffd}'));
}
