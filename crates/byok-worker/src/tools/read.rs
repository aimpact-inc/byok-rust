use super::text::{is_binary, lossy, shown, whole_end, with_notes};
use super::{Call, MAX_OUTPUT, Stop, Workspace, file_path};
use byok_platform::directory::Kind;
use serde::Deserialize;
use serde_json::{Value, json};
use std::io::{self, BufRead, BufReader};

const MAX_LINES: usize = 2000;

pub(super) fn about() -> (String, Value, &'static [&'static str]) {
    (
        format!(
            "Read a text file in the workspace. Returns at most {MAX_LINES} lines or {} KB, \
             whichever comes first, and says where to go on. A binary file is refused. Links are \
             not followed.",
            MAX_OUTPUT / 1024
        ),
        json!({
            "path": { "type": "string", "description": "Relative to the workspace." },
            "offset": {
                "type": "integer",
                "minimum": 1,
                "description": "The first line to return, counted from 1.",
            },
            "limit": { "type": "integer", "minimum": 1, "maximum": MAX_LINES },
        }),
        &["path"],
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Read {
    path: String,
    offset: Option<usize>,
    limit: Option<usize>,
}

/// What was taken of a file, and where that stopped.
struct Taken {
    bytes: Vec<u8>,
    /// The number of the line after the last whole one.
    next: usize,
    /// The first line alone is longer than the output may be.
    cut: bool,
    more: bool,
}

/// `None` if the part that was looked at shows that the file is binary.
fn take(
    mut file: impl BufRead,
    first: usize,
    limit: usize,
    stop: &Stop,
) -> io::Result<Option<Taken>> {
    let mut taken = Taken {
        bytes: Vec::new(),
        next: 1,
        cut: false,
        more: false,
    };
    // Where the line starts that is not complete yet.
    let mut line = 0;
    while stop.why().is_none() {
        let part = file.fill_buf()?;
        let ends = part.iter().position(|&byte| byte == b'\n');
        let part = &part[..ends.map_or(part.len(), |at| at + 1)];
        if part.is_empty() {
            break;
        }
        if is_binary(part) {
            return Ok(None);
        }
        if taken.next >= first {
            if taken.next == first + limit {
                taken.more = true;
                break;
            }
            let room = MAX_OUTPUT - taken.bytes.len();
            if part.len() > room {
                taken.more = true;
                if taken.next == first {
                    taken.cut = true;
                    taken.bytes.extend_from_slice(&part[..room]);
                    taken.bytes.truncate(whole_end(&taken.bytes).len());
                } else {
                    taken.bytes.truncate(line);
                }
                break;
            }
            taken.bytes.extend_from_slice(part);
        }
        let length = part.len();
        file.consume(length);
        if ends.is_some() {
            taken.next += 1;
            line = taken.bytes.len();
        }
    }
    // The last line may have no end.
    if !taken.more && taken.bytes.len() > line {
        taken.next += 1;
    }
    Ok(Some(taken))
}

impl Call for Read {
    fn run(self: Box<Self>, workspace: &Workspace, stop: &Stop) -> Result<String, String> {
        let path = file_path(&self.path)?;
        let (first, limit) = (self.offset.unwrap_or(1), self.limit.unwrap_or(MAX_LINES));
        if first == 0 || !(1..=MAX_LINES).contains(&limit) {
            return Err(format!(
                "`offset` counts from 1, and `limit` is 1 to {MAX_LINES}."
            ));
        }
        let explain = |error| workspace.explain(&path, Kind::File, &error);
        let file = workspace.root.open_file(&path).map_err(explain)?;
        let Some(taken) = take(BufReader::new(file), first, limit, stop).map_err(explain)? else {
            return Err(format!(
                "`{}` is a binary file. Use run_command to look into it.",
                shown(&path)
            ));
        };
        stop.check()?;

        let mut notes = Vec::new();
        if taken.bytes.is_empty() {
            if first > 1 {
                return Err(format!("The file ends before line {first}."));
            }
            notes.push("The file is empty.".into());
        }
        if taken.cut {
            notes.push(format!(
                "Line {first} is longer than {} KB, and this is its start. Use run_command to see \
                 the rest. The next line is offset={}.",
                MAX_OUTPUT / 1024,
                first + 1
            ));
        } else if taken.more {
            notes.push(format!(
                "Lines {first} to {}. The file goes on. Continue with offset={}.",
                taken.next - 1,
                taken.next
            ));
        }
        if std::str::from_utf8(&taken.bytes).is_err() {
            notes.push(
                "Some bytes are not UTF-8 and are shown as U+FFFD. edit_file refuses this file."
                    .into(),
            );
        }
        Ok(with_notes(lossy(&taken.bytes), &notes))
    }
}

#[test]
fn a_part_of_a_file_says_where_to_go_on() {
    let take = |text: &str, first, limit| {
        let taken = take(text.as_bytes(), first, limit, &Stop::default());
        let taken = taken.unwrap().unwrap();
        let text = String::from_utf8(taken.bytes).unwrap();
        (text, taken.next, taken.more, taken.cut)
    };
    let part = |text: &str, next, more| (text.to_owned(), next, more, false);
    assert_eq!(take("a\nb\nc", 1, 9), part("a\nb\nc", 4, false));
    assert_eq!(take("a\nb\nc", 2, 1), part("b\n", 3, true));
    assert_eq!(take("a\nb\n", 2, 1), part("b\n", 3, false));
    assert_eq!(take("a\nb\n", 3, 1), part("", 3, false));

    let long = "é".repeat(MAX_OUTPUT);
    let (text, next, more, cut) = take(&format!("{long}\nb"), 1, 9);
    assert!(text.len() == MAX_OUTPUT && more && cut);
    assert_eq!(next, 1);
    assert_eq!(take(&format!("a\n{long}\nb"), 1, 9), part("a\n", 2, true));
}
