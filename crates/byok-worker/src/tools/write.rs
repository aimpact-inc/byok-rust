use super::files::Failure;
use super::{Answer, Call, Session, Stop, lock};
use byok_platform::directory::FileVersion;
use serde::Deserialize;
use std::io::ErrorKind;

#[derive(Deserialize)]
pub(super) struct Write {
    path: String,
    content: String,
}

impl Call for Write {
    fn run(self: Box<Self>, session: &Session, stop: &Stop) -> Result<Answer, String> {
        let given = &self.path;
        let path = session.files.resolve(given)?;
        let failed =
            |operation, path| move |error: Failure| error.text("write", given, operation, path);
        let _one_at_a_time = lock(&session.changes);
        stop.check()?;
        let created = session.files.create_parents(&path);
        created.map_err(failed("mkdir", path.parent()))?;
        let failed = failed("open", Some(&path));
        let target = session.files.target(&path).map_err(&failed)?;
        let seen = match target.open() {
            Ok(file) => Some(FileVersion::of(&file).map_err(|error| failed(error.into()))?),
            Err(error) if error.is(ErrorKind::NotFound) => None,
            Err(error) => return Err(failed(error)),
        };
        stop.check()?;
        let replaced = target.replace(self.content.as_bytes(), seen);
        replaced.map_err(failed)?;
        Ok(format!("Successfully wrote to {given}").into())
    }
}
