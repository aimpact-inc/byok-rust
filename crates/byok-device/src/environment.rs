//! The environment that an agent gets.

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};

/// The one of the user, `own`, without what is only for this process: `CLAUDECODE`, which tells a
/// Claude Code that it runs inside another one, and the settings of byok. The worker gets the
/// directory for temporary files of its session on top of it.
pub fn of_agents(
    own: impl IntoIterator<Item = (OsString, OsString)>,
) -> BTreeMap<OsString, OsString> {
    let of_the_user = |name: &OsStr| {
        let name = name.to_string_lossy().to_ascii_uppercase();
        name != "CLAUDECODE" && !name.starts_with("BYOK_")
    };
    let own = own.into_iter();
    own.filter(|(name, _)| of_the_user(name)).collect()
}
