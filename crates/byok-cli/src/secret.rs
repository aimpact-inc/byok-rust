//! A secret that a person or a script gives. It is never an argument, because every user of the
//! machine can read those.

use crate::failure::{Exit, Failure};
use std::io::{self, BufRead as _, IsTerminal as _, Read as _};
use zeroize::Zeroizing;

/// More than any code or key has, so that a wrong pipe does not fill the memory.
const MOST_BYTES: u64 = 8 * 1024;

/// From a terminal without showing it, or else the first line of the standard input. `what` names
/// it to the person.
pub(crate) fn read(what: &str) -> Result<Zeroizing<String>, Failure> {
    let failed = |error: io::Error| {
        let why = format!("the {what} cannot be read: {error}");
        Failure::new(Exit::Failed, why)
    };
    let stdin = io::stdin();
    let line = if stdin.is_terminal() {
        Zeroizing::new(rpassword::prompt_password(format!("The {what}: ")).map_err(failed)?)
    } else {
        let mut line = Zeroizing::new(String::new());
        let mut input = stdin.lock().take(MOST_BYTES);
        input.read_line(&mut line).map_err(failed)?;
        if input.limit() == 0 {
            // The rest is missing.
            return Err(Failure::new(Exit::Usage, format!("the {what} is too long")));
        }
        line
    };
    let secret = Zeroizing::new(line.trim().to_owned());
    if secret.is_empty() {
        let why = format!("no {what} came from the standard input");
        return Err(Failure::new(Exit::Usage, why));
    }
    Ok(secret)
}
