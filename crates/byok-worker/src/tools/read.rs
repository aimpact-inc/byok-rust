use super::files::{Failure, Opened};
use super::text::{Decoder, Limit, MAX_BYTES, MAX_LINES, head, size};
use super::{Answer, Call, MAX_FILE, Session, Stop, image};
use byok_platform::directory::{Directory, Kind};
use serde::Deserialize;
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, ErrorKind, Read as _};
use std::ops::ControlFlow;
use std::path::Path;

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
/// Every page needs all names, to put them in order.
const MOST_ENTRIES: usize = 100_000;

impl Call for Read {
    fn run(self: Box<Self>, session: &Session, stop: &Stop) -> Result<Answer, String> {
        let path = session.files.resolve(&self.path)?;
        let failed = |error: Failure| error.text("read", &self.path, "access", Some(&path));
        let broken = |error: io::Error| Failure::from(error).text("read", &self.path, "read", None);
        let first = whole(self.offset.unwrap_or_default() - 1.0);
        let limit = self.limit.filter(|limit| *limit >= 0.0).map(whole);
        let answer = |lines: &Lines| {
            let answer = self.answer(lines, first, limit, session.runs_commands);
            answer.map(Answer::from)
        };
        let mut file = match session.files.open(&path).map_err(failed)? {
            Opened::File(file) => file,
            Opened::Overflow(file) => {
                return super::overflow::page(file, first, limit, stop).map(Answer::from);
            }
            Opened::Folder(folder) => {
                let names = names(&folder, MOST_ENTRIES, stop, |error| failed(error.into()))?;
                return answer(&Lines::of_folder(&folder, &names, first, limit, stop)?);
            }
        };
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
        answer(&Lines::read(&start, rest, first, limit, stop, &broken)?)
    }
}

/// A negative number is 0, and a fraction is cut off.
fn whole(number: f64) -> usize {
    number as usize
}

impl Read {
    fn answer(
        &self,
        lines: &Lines,
        first: usize,
        limit: Option<usize>,
        runs_commands: bool,
    ) -> Result<String, String> {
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
            let way = if runs_commands {
                let path = &self.path;
                format!(". Use bash: sed -n '{shown}p' {path} | head -c {MAX_BYTES}")
            } else {
                String::new()
            };
            let long = size(lines.first_bytes);
            return Ok(format!(
                "[Line {shown} is {long}, exceeds {most} limit{way}]"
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

/// The wanted lines of a file, or entries of a folder. No more of them is held than can be shown.
#[derive(Default)]
struct Lines {
    /// One line more than what can be shown, so that [`head`] sees that there is more.
    text: String,
    /// How many of the wanted lines `text` has, for [`Self::add`].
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

    /// Each entry is one line, and a folder ends with `/`. A link is told by its name alone, because
    /// nobody looks where it leads.
    fn of_folder(
        folder: &Directory,
        names: &[OsString],
        first: usize,
        limit: Option<usize>,
        stop: &Stop,
    ) -> Result<Self, String> {
        // An empty folder is told like an empty file, which has one line.
        let total = names.len().max(1);
        let wanted = names.iter().skip(first);
        let wanted = wanted.take(limit.unwrap_or(usize::MAX).min(MAX_LINES + 1));
        let mut text = String::new();
        for name in wanted {
            stop.check()?;
            if text.len() > MAX_BYTES {
                break;
            }
            if !text.is_empty() {
                text.push('\n');
            }
            // A name with the end of a line in it would look like two.
            text.push_str(&name.to_string_lossy().replace(char::is_control, "\u{fffd}"));
            if matches!(folder.kind(Path::new(name)), Ok(Kind::Directory)) {
                text.push('/');
            }
        }
        Ok(Self {
            text,
            total,
            ..Self::default()
        })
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

/// All of them in their order, because a system gives them in any. `failed` is for an error of the
/// system.
fn names(
    folder: &Directory,
    most: usize,
    stop: &Stop,
    failed: impl Fn(io::Error) -> String,
) -> Result<Vec<OsString>, String> {
    let mut names = Vec::new();
    let listed = folder.each_name(|name| {
        if let Err(why) = stop.check() {
            return ControlFlow::Break(why);
        }
        if names.len() == most {
            let why =
                format!("The folder has more than {most} entries, which are too many to list.");
            return ControlFlow::Break(why);
        }
        names.push(name);
        ControlFlow::Continue(())
    });
    if let ControlFlow::Break(why) = listed.map_err(failed)? {
        return Err(why);
    }
    names.sort_unstable();
    Ok(names)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::tools::Why;

    #[test]
    fn a_listing_ends_at_the_maximum_and_at_a_stop() {
        let directory = tempfile::tempdir().unwrap();
        for name in ["c", "a", "b"] {
            std::fs::write(directory.path().join(name), "").unwrap();
        }
        let folder = Directory::follow(directory.path()).unwrap();
        let stop = Stop::default();
        let names = |most| names(&folder, most, &stop, |error| error.to_string());
        assert_eq!(names(3).unwrap(), ["a", "b", "c"]);
        let text = names(2).unwrap_err();
        assert!(text.contains("more than 2 entries"), "{text}");
        // It comes first, so nobody has read the folder to its end.
        stop.now(Why::Cancelled);
        assert_eq!(names(2).unwrap_err(), "Operation aborted");
    }
}
