use super::members::{Identity, Mark, Seen};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::{fs, io};

const END: &str = "end";

/// What survives the death of an owner. It holds no path, argument or environment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Record {
    pub owner: Identity,
    pub root: Identity,
    pub seen: Result<Vec<Seen>, Unseen>,
}

/// Why a file does not tell who belonged to the tree. Its name still tells the rest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Unseen {
    Damaged,
    /// It may be readable later.
    Unread(String),
}

impl Record {
    pub(super) fn names(&self, id: Identity, session: Option<i32>) -> bool {
        self.root == id
            || Some(self.root.pid) == session
            || self
                .seen
                .iter()
                .flatten()
                .any(|seen| seen.id == id || Some(seen.session) == session)
    }
}

fn render(seen: &[Seen]) -> String {
    let mut text = String::new();
    for Seen { id, session, mark } in seen {
        let _ = writeln!(
            text,
            "seen {} {} {session} {} {}",
            id.pid, id.start, mark.unique, mark.version
        );
    }
    text + END + "\n"
}

fn parse(text: &str) -> Option<Vec<Seen>> {
    text.strip_suffix('\n')?
        .strip_suffix(END)?
        .lines()
        .map(|line| {
            let mut fields = line.strip_prefix("seen ")?.split(' ');
            let seen = Seen {
                id: Identity {
                    pid: fields.next()?.parse().ok()?,
                    start: fields.next()?.parse().ok()?,
                },
                session: fields.next()?.parse().ok()?,
                mark: Mark {
                    unique: fields.next()?.parse().ok()?,
                    version: fields.next()?.parse().ok()?,
                },
            };
            fields.next().is_none().then_some(seen)
        })
        .collect()
}

/// One file for each tree. Its name holds the boot, because start times can only be compared within
/// one, then the owner and the root. A file is replaced as a whole. It is not synced, because a
/// crash of the machine ends the processes too.
#[derive(Clone, Debug)]
pub(super) struct Records {
    directory: PathBuf,
    boot: String,
}

impl Records {
    pub(super) fn new(directory: &Path, boot: String) -> Self {
        Self {
            directory: directory.to_owned(),
            boot,
        }
    }

    pub(super) fn write(&self, owner: Identity, root: Identity, seen: &[Seen]) -> io::Result<()> {
        let path = self.path(owner, root);
        let next = path.with_extension("next");
        fs::write(&next, render(seen))?;
        fs::rename(next, path)
    }

    pub(super) fn remove(&self, owner: Identity, root: Identity) {
        let path = self.path(owner, root);
        // An owner that is killed while it writes leaves the first one. If a file stays, the next
        // start finds out again that the tree has ended.
        let _ = fs::remove_file(path.with_extension("next"));
        let _ = fs::remove_file(path);
    }

    /// Every process of an earlier boot is gone.
    pub(super) fn remove_other_boots(&self) -> io::Result<()> {
        for entry in fs::read_dir(&self.directory)? {
            let path = entry?.path();
            if name_of(&path).is_some_and(|name| name.boot != self.boot && is_boot(name.boot)) {
                let _ = fs::remove_file(path);
            }
        }
        Ok(())
    }

    /// The records of this boot.
    pub(super) fn all(&self) -> io::Result<Vec<Record>> {
        let mut records = Vec::new();
        for entry in fs::read_dir(&self.directory)? {
            let path = entry?.path();
            // A name with this ending is never damaged, because only a complete file gets it.
            let (owner, root) = match name_of(&path) {
                Some(name) if name.boot == self.boot && name.complete => (name.owner, name.root),
                _ => continue,
            };
            let seen = match fs::read(&path) {
                Ok(text) => std::str::from_utf8(&text)
                    .ok()
                    .and_then(parse)
                    .ok_or(Unseen::Damaged),
                // Its owner has just proven the tree ended.
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => Err(Unseen::Unread(error.to_string())),
            };
            records.push(Record { owner, root, seen });
        }
        Ok(records)
    }

    fn path(&self, owner: Identity, root: Identity) -> PathBuf {
        self.directory.join(format!(
            "{}.{}.{}.{}.{}.tree",
            self.boot, owner.pid, owner.start, root.pid, root.start
        ))
    }
}

struct Name<'p> {
    boot: &'p str,
    owner: Identity,
    root: Identity,
    complete: bool,
}

/// `None` for a file that is no record.
fn name_of(path: &Path) -> Option<Name<'_>> {
    let mut fields = path.file_name()?.to_str()?.split('.');
    let boot = fields.next()?;
    let mut identity = || {
        Some(Identity {
            pid: fields.next()?.parse().ok()?,
            start: fields.next()?.parse().ok()?,
        })
    };
    let (owner, root) = (identity()?, identity()?);
    let complete = match fields.next()? {
        "tree" => true,
        "next" => false,
        _ => return None,
    };
    fields.next().is_none().then_some(Name {
        boot,
        owner,
        root,
        complete,
    })
}

/// Both systems name a boot with a UUID.
fn is_boot(text: &str) -> bool {
    text.len() == 36
        && text
            .bytes()
            .all(|byte| byte == b'-' || byte.is_ascii_hexdigit())
}
