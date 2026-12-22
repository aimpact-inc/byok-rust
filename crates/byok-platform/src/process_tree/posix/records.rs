use super::{Identity, Seen};
use std::ffi::OsStr;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::{fs, io};

/// What survives the death of an owner. It holds no path, argument or environment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Record {
    /// Start times can only be compared within one boot.
    pub boot: String,
    pub owner: Identity,
    pub root: Identity,
    /// The processes that ran at the last look.
    pub seen: Vec<Seen>,
}

impl Record {
    fn render(&self) -> String {
        let Self {
            boot,
            owner,
            root,
            seen,
        } = self;
        let mut text = format!(
            "boot {boot}\nowner {} {}\nroot {} {}\n",
            owner.pid, owner.start, root.pid, root.start
        );
        for Seen { id, session } in seen {
            let _ = writeln!(text, "seen {} {} {session}", id.pid, id.start);
        }
        text
    }

    fn parse(text: &str) -> Option<Self> {
        let mut lines = text.lines();
        let boot = lines.next()?.strip_prefix("boot ")?.to_owned();
        let owner = identity(lines.next()?.strip_prefix("owner ")?)?;
        let root = identity(lines.next()?.strip_prefix("root ")?)?;
        let seen = lines
            .map(|line| {
                let (id, session) = line.strip_prefix("seen ")?.rsplit_once(' ')?;
                Some(Seen {
                    id: identity(id)?,
                    session: session.parse().ok()?,
                })
            })
            .collect::<Option<_>>()?;
        Some(Self {
            boot,
            owner,
            root,
            seen,
        })
    }
}

fn identity(text: &str) -> Option<Identity> {
    let (pid, start) = text.split_once(' ')?;
    Some(Identity {
        pid: pid.parse().ok()?,
        start: start.parse().ok()?,
    })
}

/// One file for each tree. A file is replaced as a whole. It is not synced, because a crash of the
/// machine ends the processes too.
#[derive(Clone, Debug)]
pub(super) struct Records(PathBuf);

impl Records {
    pub(super) fn new(directory: &Path) -> Self {
        Self(directory.to_owned())
    }

    pub(super) fn write(&self, record: &Record) -> io::Result<()> {
        let path = self.path(record.root);
        let next = path.with_extension("next");
        fs::write(&next, record.render())?;
        fs::rename(next, path)
    }

    pub(super) fn remove(&self, root: Identity) -> io::Result<()> {
        let path = self.path(root);
        // An owner that is killed while it writes leaves this one.
        let _ = fs::remove_file(path.with_extension("next"));
        fs::remove_file(path)
    }

    /// Fails when a record cannot be read, because it may name processes that still run.
    pub(super) fn all(&self) -> io::Result<Vec<Record>> {
        let mut records = Vec::new();
        for entry in fs::read_dir(&self.0)? {
            let path = entry?.path();
            if path.extension() != Some(OsStr::new("tree")) {
                continue;
            }
            match fs::read_to_string(&path) {
                Ok(text) => records.push(Record::parse(&text).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("{} is not a process record", path.display()),
                    )
                })?),
                // Its owner has just proven the tree ended.
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Ok(records)
    }

    fn path(&self, root: Identity) -> PathBuf {
        self.0.join(format!("{}-{}.tree", root.pid, root.start))
    }
}
