//! Where a path leads, and which files a call may use.
//!
//! Without a scope the tools have the rights of the user, on every path. With one, a file is opened
//! from the handle of a directory of the scope, one name at a time and through no link. So nothing
//! outside is reached, also when a name is swapped during the call.

use byok_platform::directory::{Directory, FileVersion, Kind, ReplaceError};
use byok_platform::shell;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, File};
use std::io;
use std::path::{Component, Path, PathBuf};
use unicode_normalization::UnicodeNormalization;

/// A directory that a task may use, with everything below it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeRoot {
    pub path: PathBuf,
    /// Without it the files can only be read.
    pub writable: bool,
}

pub(super) struct Files {
    cwd: PathBuf,
    home: Option<PathBuf>,
    scope: Option<Vec<Root>>,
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
    /// The reason, for programs and in words.
    Denied(&'static str, &'static str),
    /// Somebody else has changed the file since it was read.
    Changed,
}

const OUTSIDE: Failure =
    Failure::Denied("outside_scope", "path is outside the authorized file scope");
const READ_ONLY: Failure = Failure::Denied("read_only", "the matched root is read-only");
const LINK: Failure = Failure::Denied("symlink", "a symlink is not allowed in a scoped path");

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
            Self::Denied(reason, words) => {
                format!("file_scope_denied: {words} ({reason}) for {tool} {given:?}")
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

/// A file that can be replaced.
#[derive(Debug)]
pub(super) struct Target {
    directory: Directory,
    path: PathBuf,
}

impl Files {
    pub(super) fn new(
        cwd: PathBuf,
        env: &BTreeMap<OsString, OsString>,
        scope: Option<&[ScopeRoot]>,
    ) -> io::Result<Self> {
        let home = ["USERPROFILE", "HOME"].iter().find_map(|name| {
            let home = env.get(std::ffi::OsStr::new(name))?;
            (!home.is_empty()).then(|| home.into())
        });
        let open = |root: &ScopeRoot| {
            let real = root.path.canonicalize()?;
            Ok(Root {
                directory: Directory::open(&real)?,
                paths: [std::path::absolute(&root.path)?, real],
                writable: root.writable,
            })
        };
        let scope = scope.map(|roots| roots.iter().map(open).collect::<io::Result<_>>());
        Ok(Self {
            cwd,
            home,
            scope: scope.transpose()?,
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

    /// Opens a file for reading. macOS has characters in its file names that a model types
    /// differently, so these spellings are tried too.
    pub(super) fn open(&self, path: &Path) -> Result<File, Failure> {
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

    fn open_exactly(&self, path: &Path) -> Result<File, Failure> {
        if self.scope.is_some() {
            return self.in_scope(path, false)?.open();
        }
        // Looked at first, because to open a pipe can take forever.
        let metadata = fs::metadata(path)?;
        if metadata.is_dir() {
            return Err(io::Error::from(io::ErrorKind::IsADirectory).into());
        }
        if !metadata.is_file() {
            return Err(not_regular().into());
        }
        Ok(File::open(path)?)
    }

    /// Creates the directories above a file.
    pub(super) fn create_parents(&self, path: &Path) -> Result<(), Failure> {
        if self.scope.is_some() {
            let target = self.in_scope(path, true)?;
            let parent = target.path.parent().unwrap_or(Path::new(""));
            let created = target.directory.create_shared_dir_all(parent);
            created.map_err(|error| target.explain(error))?;
        } else if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        Ok(())
    }

    /// The file that a change of `path` is for. Without a scope that is what a link leads to.
    pub(super) fn target(&self, path: &Path) -> Result<Target, Failure> {
        if self.scope.is_some() {
            return self.in_scope(path, true);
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
        if real.is_dir() {
            return Err(is_directory().into());
        }
        let (Some(parent), Some(name)) = (real.parent(), real.file_name()) else {
            return Err(is_directory().into());
        };
        Ok(Target {
            directory: Directory::follow(parent)?,
            path: name.into(),
        })
    }

    /// The deepest root above the path decides.
    fn in_scope(&self, path: &Path, write: bool) -> Result<Target, Failure> {
        let roots = self.scope.iter().flatten();
        let found = roots.flat_map(|root| {
            let below = root
                .paths
                .iter()
                .filter_map(|at| path.strip_prefix(at).ok());
            below.map(move |below| (root, below))
        });
        let (root, below) = found
            .min_by_key(|(_, below)| below.components().count())
            .ok_or(OUTSIDE)?;
        let mut target = Target {
            directory: root.directory.open_dir(Path::new(""))?,
            path: below.into(),
        };
        let mut writable = root.writable;
        // A root inside this one can be spelled in another case, or with a short name.
        let mut directory = target.directory.open_dir(Path::new(""))?;
        let mut parts = below.components();
        while let Some(part) = parts.next()
            && let Ok(next) = directory.open_dir(part.as_ref())
        {
            directory = next;
            let id = directory.id()?;
            for root in self.scope.iter().flatten() {
                if root.directory.id()? == id {
                    writable = root.writable;
                    target.directory = directory.open_dir(Path::new(""))?;
                    target.path = parts.as_path().into();
                }
            }
        }
        if write && !writable {
            return Err(READ_ONLY);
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
                Ok(Kind::Link) => return LINK,
                Ok(Kind::Directory) => {}
                Ok(Kind::Other) => return not_regular().into(),
                Ok(Kind::File) | Err(_) => return error.into(),
            }
        }
        io::Error::from(io::ErrorKind::IsADirectory).into()
    }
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
