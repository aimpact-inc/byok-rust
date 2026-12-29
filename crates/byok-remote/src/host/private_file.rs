//! One small private file below the storage root of the host, written as a whole.

use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use byok_platform::directory::Directory;
use uuid::Uuid;

/// The directory and the file are private to the user, and neither may be a link.
#[derive(Clone, Debug)]
pub(crate) struct PrivateFile {
    root: PathBuf,
    directory: &'static str,
    name: &'static str,
    path: PathBuf,
}

impl PrivateFile {
    pub(crate) fn new(root: &Path, directory: &'static str, name: &'static str) -> Self {
        Self {
            root: root.to_owned(),
            directory,
            name,
            path: root.join(directory).join(name),
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// `None` only when the file or a directory on the way does not exist. Everything else that
    /// keeps the file from being read is an error, so that a caller never takes a damaged ledger
    /// for an empty one.
    pub(crate) fn read(&self) -> io::Result<Option<String>> {
        let opened = Directory::follow(&self.root)
            .and_then(|root| root.open_dir(Path::new(self.directory)))
            .and_then(|directory| directory.open_file(Path::new(self.name)));
        let mut file = match opened {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let mut text = String::new();
        file.read_to_string(&mut text)?;
        Ok(Some(text))
    }

    /// Everybody sees the old contents or the new ones, also after a crash.
    pub(crate) fn write(&self, bytes: &[u8]) -> io::Result<()> {
        std::fs::create_dir_all(&self.root)?;
        let directory = Directory::follow(&self.root)?.create_dir_all(Path::new(self.directory))?;
        let temporary = format!(
            ".{}.{}.{}.tmp",
            self.name,
            std::process::id(),
            Uuid::new_v4()
        );
        let temporary = Path::new(&temporary);
        let mut file = directory.create_new_file(temporary)?;
        let written = (|| {
            file.write_all(bytes)?;
            file.sync_all()?;
            drop(file);
            directory.move_to(temporary, &directory, Path::new(self.name))?;
            directory.sync()
        })();
        if written.is_err() {
            let _ = directory.remove_file(temporary);
        }
        written
    }
}
