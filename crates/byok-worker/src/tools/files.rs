//! Where a path leads, and which files a call may use.
//!
//! Without a [`Limit`] the tools have the rights of the user, on every path. With one, a file is opened
//! from the handle of one of its directories, one name at a time and through no link. So nothing
//! outside is reached, also when a name is swapped during the call.

use super::overflow::Overflow;
use byok_platform::directory::{Directory, FileVersion, Kind, ReplaceError};
use byok_platform::shell;
use byok_runtime::FileRoot;
use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use unicode_normalization::UnicodeNormalization;

pub(super) struct Files {
    cwd: PathBuf,
    home: Option<PathBuf>,
    limit: Option<Limit>,
    pub(super) overflow: Option<Arc<Overflow>>,
}

/// The only directories that a call may use.
struct Limit {
    by: By,
    roots: Vec<Root>,
}

/// Who keeps a call inside its directories.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum By {
    /// The task names a scope. It holds for every file tool.
    Task,
    /// The user wants to be asked about more, and nobody asks. It holds for changes.
    User,
}

struct Root {
    directory: Directory,
    /// As it was given, and without links.
    paths: [PathBuf; 2],
    writable: bool,
}

/// Why a file could not be used.
#[derive(Debug)]
pub(super) enum Failure {
    Io(io::Error),
    Denied(By, Denial),
    /// Somebody else has changed the file since it was read.
    Changed,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Denial {
    Outside,
    ReadOnly,
    Link,
    /// See [`runs_later`].
    RunsLater,
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl Failure {
    pub(super) fn is(&self, kind: io::ErrorKind) -> bool {
        matches!(self, Self::Io(error) if error.kind() == kind)
    }

    /// `operation` and `path` are what Node.js would name.
    pub(super) fn text(
        &self,
        tool: &str,
        given: &str,
        operation: &str,
        path: Option<&Path>,
    ) -> String {
        match self {
            Self::Io(error) => {
                let Some((code, words)) = code(error) else {
                    return error.to_string();
                };
                let path = path.map(|path| format!(" '{}'", path.display()));
                format!("{code}: {words}, {operation}{}", path.unwrap_or_default())
            }
            Self::Denied(By::Task, denial) => {
                let (reason, words) = match denial {
                    Denial::Outside => {
                        ("outside_scope", "path is outside the authorized file scope")
                    }
                    Denial::ReadOnly => ("read_only", "the matched root is read-only"),
                    Denial::Link => ("symlink", "a symlink is not allowed in a scoped path"),
                    Denial::RunsLater => ("protected", "agents do not write in this folder"),
                };
                format!("file_scope_denied: {words} ({reason}) for {tool} {given:?}")
            }
            Self::Denied(By::User, denial) => {
                // The path can lead inside, with a short name or in another letter case. To find that
                // out would mean to look at a path that the agent chose.
                let more = match denial {
                    Denial::Outside | Denial::ReadOnly => {
                        ". Use a path relative to that folder".to_owned()
                    }
                    Denial::Link => format!(", and a link in {given} can lead there"),
                    Denial::RunsLater => {
                        return format!(
                            "The user of this device does not let agents write in .git or .agents \
                             without asking, so {given} was not changed."
                        );
                    }
                };
                format!(
                    "The user of this device does not let agents write outside the working folder \
                     without asking{more}."
                )
            }
            Self::Changed => format!(
                "Somebody else changed {given} during this call. It keeps what they wrote. Read it \
                 again."
            ),
        }
    }
}

/// The name of an error in Node.js, which is what the model knows from Pi.
pub(super) fn code(error: &io::Error) -> Option<(&'static str, &'static str)> {
    use io::ErrorKind as Is;
    [
        (Is::NotFound, "ENOENT", "no such file or directory"),
        (Is::PermissionDenied, "EACCES", "permission denied"),
        (Is::NotADirectory, "ENOTDIR", "not a directory"),
        (
            Is::IsADirectory,
            "EISDIR",
            "illegal operation on a directory",
        ),
        (Is::AlreadyExists, "EEXIST", "file already exists"),
        (Is::ReadOnlyFilesystem, "EROFS", "read-only file system"),
        (Is::StorageFull, "ENOSPC", "no space left on device"),
    ]
    .into_iter()
    .find(|(kind, ..)| *kind == error.kind())
    .map(|(_, code, words)| (code, words))
}

fn not_regular() -> io::Error {
    io::Error::other("It is not a regular file.")
}

/// What can be read at a path.
pub(super) enum Opened {
    File(File),
    Overflow(File),
    Folder(Directory),
}

/// A file that can be replaced.
#[derive(Debug)]
pub(super) struct Target {
    /// Who does not want a link in the path.
    by: By,
    directory: Directory,
    path: PathBuf,
}

impl Files {
    pub(super) fn new(
        cwd: PathBuf,
        env: &BTreeMap<OsString, OsString>,
        limit: Option<(By, &[FileRoot])>,
    ) -> io::Result<Self> {
        let home = ["USERPROFILE", "HOME"].iter().find_map(|name| {
            let home = env.get(std::ffi::OsStr::new(name))?;
            (!home.is_empty()).then(|| home.into())
        });
        let open = |root: &FileRoot| {
            let real = root.path.canonicalize()?;
            Ok(Root {
                directory: Directory::open(&real)?,
                paths: [std::path::absolute(&root.path)?, real],
                writable: root.writable,
            })
        };
        let limit = limit.map(|(by, roots)| {
            let roots = roots.iter().map(open).collect::<io::Result<_>>()?;
            Ok::<_, io::Error>(Limit { by, roots })
        });
        Ok(Self {
            cwd,
            home,
            limit: limit.transpose()?,
            overflow: None,
        })
    }

    /// The path that a model gave. It can also be one that bash printed, a `file://` address, or
    /// begin with `~` or with the `@` of a mention.
    pub(super) fn resolve(&self, given: &str) -> Result<PathBuf, String> {
        let spaces = |c| match c {
            '\u{a0}' | '\u{2000}'..='\u{200a}' | '\u{202f}' | '\u{205f}' | '\u{3000}' => ' ',
            other => other,
        };
        let text: String = given.chars().map(spaces).collect();
        let text = shell::native_path(text.strip_prefix('@').unwrap_or(&text));
        let below_home = text
            .strip_prefix('~')
            .filter(|rest| rest.is_empty() || rest.starts_with(std::path::is_separator));
        let path = if let Some(rest) = below_home {
            let home = self.home.as_ref();
            let home = home.ok_or("The environment names no home directory.")?;
            home.join(rest.trim_start_matches(std::path::is_separator))
        } else if text.starts_with("file://") {
            let address = url::Url::parse(&text).ok();
            let path = address.and_then(|address| address.to_file_path().ok());
            path.ok_or_else(|| format!("{given} is no address of a local file."))?
        } else {
            PathBuf::from(&*text)
        };
        let mut resolved = PathBuf::new();
        for part in self.cwd.join(path).components() {
            match part {
                Component::ParentDir => _ = resolved.pop(),
                Component::CurDir => {}
                part @ (Component::Prefix(_) | Component::RootDir | Component::Normal(_)) => {
                    resolved.push(part);
                }
            }
        }
        Ok(resolved)
    }

    /// Opens a file or a folder for reading. macOS has characters in its file names that a model types
    /// differently, so these spellings are tried too.
    pub(super) fn open(&self, path: &Path) -> Result<Opened, Failure> {
        let first = match self.open_exactly(path) {
            Err(error) if error.is(io::ErrorKind::NotFound) => error,
            result => return result,
        };
        let Some(text) = path.to_str() else {
            return Err(first);
        };
        let decomposed: String = text.nfd().collect();
        let curly = |text: &str| text.replace('\'', "\u{2019}");
        let both = curly(&decomposed);
        [narrow_space(text), decomposed, curly(text), both]
            .iter()
            .filter(|other| *other != text)
            .find_map(|other| self.open_exactly(Path::new(other)).ok())
            .ok_or(first)
    }

    fn open_exactly(&self, path: &Path) -> Result<Opened, Failure> {
        if let Some(overflow) = &self.overflow
            && let Some(relative) = overflow.relative(path)
        {
            return overflow
                .open(relative)
                .map(Opened::Overflow)
                .map_err(Into::into);
        }
        if let Some(limit) = &self.limit
            && limit.by == By::Task
        {
            let target = limit.target(path, false, self.overflow.as_deref())?;
            return match target.open() {
                Err(error) if error.is(io::ErrorKind::IsADirectory) => {
                    let folder = target.directory.open_dir(&target.path);
                    folder
                        .map(Opened::Folder)
                        .map_err(|error| target.explain(error))
                }
                file => file.map(Opened::File),
            };
        }
        // An alias cannot turn a worker-owned result into a general file read.
        if let Some(overflow) = &self.overflow
            && overflow.has_files()
            && path
                .canonicalize()
                .is_ok_and(|path| overflow.relative(&path).is_some())
        {
            return Err(Failure::Denied(By::Task, Denial::Link));
        }
        // Looked at first, because to open a pipe can take forever.
        let metadata = fs::metadata(path)?;
        if metadata.is_dir() {
            return Ok(Opened::Folder(Directory::follow(path)?));
        }
        if !metadata.is_file() {
            return Err(not_regular().into());
        }
        Ok(Opened::File(File::open(path)?))
    }

    fn refuse_overflow_write(&self, path: &Path) -> Result<(), Failure> {
        if self
            .overflow
            .as_ref()
            .is_some_and(|overflow| overflow.relative(path).is_some())
        {
            return Err(Failure::Denied(By::Task, Denial::ReadOnly));
        }
        Ok(())
    }

    /// Creates the directories above a file.
    pub(super) fn create_parents(&self, path: &Path) -> Result<(), Failure> {
        self.refuse_overflow_write(path)?;
        if let Some(limit) = &self.limit {
            let target = limit.target(path, true, self.overflow.as_deref())?;
            let parent = target.path.parent().unwrap_or(Path::new(""));
            let created = target.directory.create_shared_dir_all(parent);
            created.map_err(|error| target.explain(error))?;
        } else if let Some(parent) = path.parent() {
            if self
                .overflow
                .as_ref()
                .is_some_and(|overflow| overflow.has_files())
                && let Some(existing) = parent.ancestors().find_map(|dir| dir.canonicalize().ok())
            {
                self.refuse_overflow_write(&existing)?;
            }
            fs::create_dir_all(parent)?;
        }
        Ok(())
    }

    /// The file that a change of `path` is for. Without a limit that is what a link leads to.
    pub(super) fn target(&self, path: &Path) -> Result<Target, Failure> {
        self.refuse_overflow_write(path)?;
        if let Some(limit) = &self.limit {
            return limit.target(path, true, self.overflow.as_deref());
        }
        let is_directory = || io::Error::from(io::ErrorKind::IsADirectory);
        let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
            return Err(is_directory().into());
        };
        let real = match path.canonicalize() {
            // A link that leads nowhere stays an error.
            Err(error) if error.kind() == io::ErrorKind::NotFound && !path.is_symlink() => {
                parent.canonicalize()?.join(name)
            }
            real => real?,
        };
        self.refuse_overflow_write(&real)?;
        if real.is_dir() {
            return Err(is_directory().into());
        }
        let (Some(parent), Some(name)) = (real.parent(), real.file_name()) else {
            return Err(is_directory().into());
        };
        Ok(Target {
            by: By::Task,
            directory: Directory::follow(parent)?,
            path: name.into(),
        })
    }
}

/// The files that an agent with tools of its own may change when nobody is asked. They are those of
/// the built-in agent.
pub(crate) struct Workspace(Files);

impl Workspace {
    pub(crate) fn new(cwd: &Path) -> io::Result<Self> {
        let cwd = std::path::absolute(cwd)?;
        let root = FileRoot {
            path: cwd.clone(),
            writable: true,
        };
        let limit = Some((By::User, &[root][..]));
        Files::new(cwd, &BTreeMap::new(), limit).map(Self)
    }

    /// The agent opens the path itself. It can take it as it stands, where `..` leads out of what a link
    /// leads to, or read it as the built-in tools do. Both have to be allowed.
    pub(crate) fn may_change(&self, given: &str) -> bool {
        // An agent can read these in a way of its own, so nobody knows where they lead.
        let is_address = |start: &str| start.eq_ignore_ascii_case("file:");
        if given.trim() != given
            || given.starts_with(['@', '~'])
            || given.get(..5).is_some_and(is_address)
            || given.contains(|c: char| c.is_whitespace() && c != ' ')
        {
            return false;
        }
        let Ok(resolved) = self.0.resolve(given) else {
            return false;
        };
        let paths = [self.0.cwd.join(given), resolved];
        paths.iter().all(|path| {
            let existing = path
                .ancestors()
                .find(|path| path.symlink_metadata().is_ok());
            let real = existing.and_then(|path| path.canonicalize().ok());
            // The names in the path do not tell where a link leads.
            real.is_some_and(|real| self.0.target(&real).is_ok()) && self.0.target(path).is_ok()
        })
    }
}

impl Limit {
    /// The deepest root above the path decides.
    fn target(
        &self,
        path: &Path,
        write: bool,
        overflow: Option<&Overflow>,
    ) -> Result<Target, Failure> {
        let by = self.by;
        let found = self.roots.iter().flat_map(|root| {
            let below = root
                .paths
                .iter()
                .filter_map(|at| path.strip_prefix(at).ok());
            below.map(move |below| (root, below))
        });
        let (root, below) = found
            .min_by_key(|(_, below)| below.components().count())
            .ok_or(Failure::Denied(by, Denial::Outside))?;
        if write && by == By::User && below.iter().any(runs_later) {
            return Err(Failure::Denied(by, Denial::RunsLater));
        }
        let mut target = Target {
            by,
            directory: root.directory.open_dir(Path::new(""))?,
            path: below.into(),
        };
        let mut writable = root.writable;
        // A root inside this one can be spelled in another case, or with a short name.
        let mut directory = target.directory.open_dir(Path::new(""))?;
        let refuse = |id| {
            if overflow.is_some_and(|overflow| overflow.is_directory(id)) {
                let reason = if write {
                    Denial::ReadOnly
                } else {
                    Denial::Link
                };
                return Err(Failure::Denied(by, reason));
            }
            Ok(())
        };
        if overflow.is_some() {
            refuse(directory.id()?)?;
        }
        let mut parts = below.components();
        while let Some(part) = parts.next()
            && let Ok(next) = directory.open_dir(part.as_ref())
        {
            directory = next;
            let id = directory.id()?;
            refuse(id)?;
            for root in &self.roots {
                if root.directory.id()? == id {
                    writable = root.writable;
                    target.directory = directory.open_dir(Path::new(""))?;
                    target.path = parts.as_path().into();
                }
            }
        }
        if write && !writable {
            return Err(Failure::Denied(by, Denial::ReadOnly));
        }
        Ok(target)
    }
}

impl Target {
    pub(super) fn open(&self) -> Result<File, Failure> {
        let file = self.directory.open_file(&self.path);
        file.map_err(|error| self.explain(error))
    }

    /// Everybody sees either the old file or the new one, also after a crash.
    pub(super) fn replace(&self, bytes: &[u8], seen: Option<FileVersion>) -> Result<(), Failure> {
        let replaced = self.directory.replace_file(&self.path, bytes, seen);
        replaced.map_err(|error| match error {
            ReplaceError::Changed => Failure::Changed,
            ReplaceError::Io(error) => self.explain(error),
        })
    }

    /// A handle only tells that it did not take a name. The name tells why.
    fn explain(&self, error: io::Error) -> Failure {
        let mut seen = PathBuf::new();
        for part in self.path.components() {
            seen.push(part);
            match self.directory.kind(&seen) {
                Ok(Kind::Link) => return Failure::Denied(self.by, Denial::Link),
                Ok(Kind::Directory) => {}
                Ok(Kind::Other) => return not_regular().into(),
                Ok(Kind::File) | Err(_) => return error.into(),
            }
        }
        io::Error::from(io::ErrorKind::IsADirectory).into()
    }
}

/// What is in these folders takes effect later, when the user runs `git` there or Codex looks for
/// skills. Nobody is asked then. The volume decides which spellings lead to the same folder, not the
/// system: a FAT volume on Linux has short names and drops a dot at the end, as Windows does.
fn runs_later(name: &OsStr) -> bool {
    let ignored_by_hfs = |c: &char| matches!(c, '\u{200c}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{206a}'..='\u{206f}' | '\u{feff}');
    let name = name.to_string_lossy();
    // macOS writes a character that exFAT does not allow as one of these, and some are read as a dot
    // or as nothing.
    if name.contains(|c| matches!(c, '\u{f000}'..='\u{f0ff}')) {
        return true;
    }
    // Upper case, because APFS takes the long s for an s, and only the upper case of both is the same.
    let name: String = name.chars().filter(|c| !ignored_by_hfs(c)).collect();
    let name = name.to_uppercase();
    let name = name.trim_end_matches(['.', ' ']);
    let short = |stem| {
        let number = name.strip_prefix(stem);
        number.is_some_and(|number| number.parse::<u32>().is_ok())
    };
    name == ".GIT" || name == ".AGENTS" || short("GIT~") || short("AGENTS~")
}

/// macOS writes the time in the name of a screenshot with a narrow space before AM or PM.
fn narrow_space(path: &str) -> String {
    let mut path = path.to_owned();
    for at in (0..path.len()).rev() {
        let half = path.as_bytes().get(at..at + 4);
        if half.is_some_and(|half| {
            [b" am.", b" pm."]
                .iter()
                .any(|name| half.eq_ignore_ascii_case(*name))
        }) {
            path.replace_range(at..=at, "\u{202f}");
        }
    }
    path
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn an_agent_with_its_own_tools_reaches_nothing_protected_through_a_link() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("work");
        for name in [".git/hooks", ".agents/skills", "src/deep"] {
            fs::create_dir_all(root.join(name)).unwrap();
        }
        fs::write(root.join(".git/config"), "").unwrap();
        fs::write(root.join("src/lib.rs"), "").unwrap();
        fs::write(dir.path().join("outside"), "").unwrap();
        for (to, link) in [
            (".git", "git"),
            (".git/hooks", "hooks"),
            (".git/config", "config"),
            (".agents", "agents"),
            (".git", "a\u{a0}b"),
            ("src/deep", "deep"),
            ("nowhere", "dangling"),
            ("..", "up"),
        ] {
            symlink(to, root.join(link)).unwrap();
        }
        // The working directory itself may be named through a link.
        let alias = dir.path().join("alias");
        symlink(&root, &alias).unwrap();

        for cwd in [&root, &alias] {
            let workspace = Workspace::new(cwd).unwrap();
            let may = |given: &str| {
                let absolute = cwd.join(given);
                let answer = workspace.may_change(given);
                assert_eq!(
                    workspace.may_change(absolute.to_str().unwrap()),
                    answer,
                    "{given}"
                );
                answer
            };
            for allowed in [
                "new",
                "new/deep/file",
                "src/lib.rs",
                "src/../new",
                "deep/file",
                "deep/../lib.rs",
            ] {
                assert!(may(allowed), "{allowed}");
            }
            for refused in [
                ".git/config",
                ".agents/skills/new",
                "git/config",
                "git/new/file",
                "hooks/pre-commit",
                "hooks/../config",
                "hooks/../new",
                "config",
                "agents/skills/new",
                "a\u{a0}b/config",
                "dangling",
                "up/outside",
                "../outside",
                "../new",
            ] {
                assert!(!may(refused), "{refused}");
            }
            let address = format!("file://{}/new", cwd.to_str().unwrap());
            let spaced = format!(" {}", dir.path().join("outside").to_str().unwrap());
            for refused in [
                "~/file",
                "@new",
                "none/../a\u{a0}b/config",
                &address,
                &address.replace("file", "FILE"),
                &spaced,
            ] {
                assert!(!workspace.may_change(refused), "{refused}");
            }
        }
    }
}
