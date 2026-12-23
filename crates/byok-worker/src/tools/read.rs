use super::files::Failure;
use super::text::{Decoder, Limit, MAX_BYTES, MAX_LINES, head, size};
use super::{Answer, Call, MAX_FILE, Session, Stop, image};
use serde::Deserialize;
use std::fs::File;
use std::io::{self, ErrorKind, Read as _};

#[derive(Deserialize)]
pub(super) struct Read {
    path: String,
    #[serde(default)]
    offset: Option<f64>,
    #[serde(default)]
    limit: Option<f64>,
}

/// As much of a file as decides its type.
const SNIFF: u64 = 4100;

impl Call for Read {
    fn run(self: Box<Self>, session: &Session, stop: &Stop) -> Result<Answer, String> {
        let path = session.files.resolve(&self.path)?;
        let failed = |error: Failure| {
            let is_directory = error.is(ErrorKind::IsADirectory);
            let (operation, path) = if is_directory {
                ("read", None)
            } else {
                ("access", Some(&*path))
            };
            error.text("read", &self.path, operation, path)
        };
        let broken = |error: io::Error| Failure::from(error).text("read", &self.path, "read", None);
        let mut file = session.files.open(&path).map_err(failed)?;
        // What is added while it is read does not count, or a file that grows would not end. Some
        // files, as those in /proc, do not tell their length.
        let length = file.metadata().map_err(broken)?.len();
        let length = if length == 0 { u64::MAX } else { length };
        let mut start = Vec::new();
        file.by_ref()
            .take(SNIFF.min(length))
            .read_to_end(&mut start)
            .map_err(broken)?;
        let rest = file.take(length - start.len() as u64);
        if let Some(kind) = image::kind(&start) {
            let mut bytes = start;
            rest.take(MAX_FILE as u64 + 1)
                .read_to_end(&mut bytes)
                .map_err(broken)?;
            return image::answer(&bytes, kind, stop);
        }
        let first = whole(self.offset.unwrap_or_default() - 1.0);
        let limit = self.limit.filter(|limit| *limit >= 0.0).map(whole);
        let lines = Lines::read(&start, rest, first, limit, stop, &broken)?;
        self.answer(&lines, first, limit).map(Answer::from)
    }
}

/// A negative number is 0, and a fraction is cut off.
fn whole(number: f64) -> usize {
    number as usize
}

impl Read {
    fn answer(&self, lines: &Lines, first: usize, limit: Option<usize>) -> Result<String, String> {
        let total = lines.total;
        if first >= total {
            let offset = self.offset.unwrap_or_default();
            return Err(format!(
                "Offset {offset} is beyond end of file ({total} lines total)"
            ));
        }
        let cut = head(&lines.text);
        let (shown, last) = (first + 1, first + cut.lines);
        let most = size(MAX_BYTES);
        if cut.broken {
            return Ok(format!(
                "[Line {shown} is {}, exceeds {most} limit. Use bash: sed -n '{shown}p' {} | \
                 head -c {MAX_BYTES}]",
                size(lines.first_bytes),
                self.path
            ));
        }
        let note = match cut.by {
            Some(by) => {
                let by = match by {
                    Limit::Lines => String::new(),
                    Limit::Bytes => format!(" ({most} limit)"),
                };
                format!(
                    "Showing lines {shown}-{last} of {total}{by}. Use offset={} to continue.",
                    last + 1
                )
            }
            None => match limit.map(|limit| first.saturating_add(limit)) {
                Some(end) if end < total => format!(
                    "{} more lines in file. Use offset={} to continue.",
                    total - end,
                    end + 1
                ),
                _ => return Ok(cut.text.into()),
            },
        };
        Ok(format!("{}\n\n[{note}]", cut.text))
    }
}

/// The wanted lines of a file. No more of them is held than can be shown.
#[derive(Default)]
struct Lines {
    /// One line more than what can be shown, so that [`head`] sees that there is more.
    text: String,
    /// How many of the wanted lines `text` has.
    held: usize,
    first_bytes: usize,
    /// How many lines the file has, with the empty one after the last end of a line.
    total: usize,
}

impl Lines {
    fn read(
        start: &[u8],
        mut rest: io::Take<File>,
        first: usize,
        limit: Option<usize>,
        stop: &Stop,
        broken: &dyn Fn(io::Error) -> String,
    ) -> Result<Self, String> {
        let end = limit.map_or(usize::MAX, |limit| first.saturating_add(limit));
        let mut lines = Self::default();
        let mut decoder = Decoder::default();
        lines.add(&decoder.push(start), first, end);
        let mut piece = vec![0; 64 * 1024];
        loop {
            stop.check()?;
            match rest.read(&mut piece) {
                Ok(0) => break,
                Ok(length) => lines.add(&decoder.push(&piece[..length]), first, end),
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return Err(broken(error)),
            }
        }
        lines.add(decoder.finish(), first, end);
        lines.total += 1;
        Ok(lines)
    }

    /// `total` is the number of the line that `text` goes on with.
    fn add(&mut self, text: &str, first: usize, end: usize) {
        for part in text.split_inclusive('\n') {
            let line = part.strip_suffix('\n').unwrap_or(part);
            if (first..end).contains(&self.total) {
                if self.total == first {
                    self.first_bytes += line.len();
                }
                if self.held <= MAX_LINES && self.text.len() <= MAX_BYTES {
                    // The end of the last wanted line does not belong to it.
                    let last = self.total + 1 == end;
                    self.text.push_str(if last { line } else { part });
                }
            }
            if line.len() < part.len() {
                self.held += usize::from((first..end).contains(&self.total));
                self.total += 1;
            }
        }
    }
}
