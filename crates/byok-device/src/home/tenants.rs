//! Whose homes lie in the device root. Those of every other tenant are set apart, and never removed.
//!
//! The homes of one tenant lie in the root itself, because runtimes find a session by the directory
//! that it had. [`MARK`] names that tenant. The others lie in [`APART`], each in a directory with the
//! name of its tenant.
//!
//! What [`settle`] does for another tenant, and what holds when the process dies in between:
//!
//! 1. It sets each directory of the root apart. The mark still names their tenant, so each one lies in
//!    the root or below the name of its tenant.
//! 2. It writes the name of the present tenant into the mark. Nothing is in the root now.
//! 3. It brings back what was set apart for the present tenant. The mark names it already.
//!
//! So what lies in the root always belongs to the tenant of the mark. The next start, for whichever
//! tenant, begins with step 1 or 3 and does the rest.

use super::HOMES;
use crate::http::IN_PROCESS_ORIGIN;
use crate::identity::StoredPairing;
use crate::search::is_loopback;
use base16ct::lower::encode_string as hex;
use byok_platform::directory::{Directory, FileVersion};
use sha2::{Digest as _, Sha256};
use std::io::{self, Read as _};
use std::path::Path;
use url::Url;

const MARK: &str = "homes-tenant";
const APART: &str = "other-tenants";
/// Nobody knows whose homes these were, so no tenant gets them.
const UNKNOWN: &str = "unknown";
const NAME_CHARS: usize = 32;

/// A tenant of one Host, as a name for a directory. Two Hosts can give the same id to their tenants.
///
/// All Hosts on this computer count as one. A product can move its own Host to another port, or into
/// its process, and that is no other tenant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Tenant(String);

impl Tenant {
    pub fn of(pairing: &StoredPairing) -> Self {
        let is_here = Url::parse(&pairing.origin).is_ok_and(|url| is_loopback(&url));
        let origin = if is_here {
            IN_PROCESS_ORIGIN
        } else {
            &pairing.origin
        };
        let tenant = pairing.installation.tenant_id.as_str();
        let name = serde_json::json!([origin, tenant]).to_string();
        Self(hex(&Sha256::digest(name)[..NAME_CHARS / 2]))
    }
}

/// `None` when no version that knows of tenants has used the homes yet.
fn marked(root: &Directory) -> io::Result<Option<(Tenant, FileVersion)>> {
    let file = match root.open_file(Path::new(MARK)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        file => file?,
    };
    let version = FileVersion::of(&file)?;
    let mut name = Vec::new();
    file.take(NAME_CHARS as u64 + 1).read_to_end(&mut name)?;
    let is_hex = |byte: u8| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte);
    let is_name = |name: &String| name.len() == NAME_CHARS && name.bytes().all(is_hex);
    let name = String::from_utf8(name).ok();
    let Some(name) = name.filter(|name| name == UNKNOWN || is_name(name)) else {
        let why = "names no tenant, so nobody knows whose homes these are";
        let why = format!("the file `{MARK}` {why}");
        return Err(io::Error::new(io::ErrorKind::InvalidData, why));
    };
    Ok(Some((Tenant(name), version)))
}

fn mark(root: &Directory, tenant: &Tenant, old: Option<FileVersion>) -> io::Result<()> {
    root.replace_file(Path::new(MARK), tenant.0.as_bytes(), old)
        .map_err(io::Error::other)?;
    root.sync()
}

fn is_there(directory: &Directory, name: &str) -> io::Result<bool> {
    match directory.kind(Path::new(name)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        kind => kind.map(|_| true),
    }
}

/// Moves the homes of `tenant` that are in `from`, and waits for the disk. One of the two directories
/// is the root.
fn move_all(from: &Directory, to: &Directory, tenant: &Tenant) -> io::Result<()> {
    for name in HOMES {
        if !is_there(from, name)? {
            continue;
        }
        // Only an older version can have made the second one. A move could replace it.
        if is_there(to, name)? {
            let why = format!(
                "`{name}` and `{APART}/{}/{name}` hold homes of the same tenant. Join them by hand",
                tenant.0
            );
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, why));
        }
        from.move_to(Path::new(name), to, Path::new(name))?;
    }
    to.sync()?;
    from.sync()
}

/// Whether the homes in `root` have a mark, also one that nobody can read. [`settle`] refuses that one.
pub(super) fn is_marked(root: &Directory) -> io::Result<bool> {
    is_there(root, MARK)
}

/// Call it before a pairing goes. Homes without a mark get the one of `last`, the tenant until now.
/// Without it the next tenant would take them for its own.
pub(super) fn keep(root: &Directory, last: Option<&Tenant>) -> io::Result<()> {
    if is_marked(root)? {
        return Ok(());
    }
    for name in HOMES {
        if is_there(root, name)? {
            let unknown = Tenant(UNKNOWN.to_owned());
            return mark(root, last.unwrap_or(&unknown), None);
        }
    }
    Ok(())
}

/// Puts the homes of `tenant` into `root`. Homes without a mark are its own, see [`keep`]. Nobody may
/// use a home meanwhile.
pub(super) fn settle(root: &Directory, tenant: &Tenant) -> io::Result<()> {
    match marked(root)? {
        None => mark(root, tenant, None)?,
        Some((last, _)) if last == *tenant => {}
        Some((last, version)) => {
            let all = root.create_dir_all(Path::new(APART))?;
            let apart = all.create_dir_all(Path::new(&last.0))?;
            all.sync()?;
            move_all(root, &apart, &last)?;
            mark(root, tenant, Some(version))?;
        }
    }
    match root.open_dir(&Path::new(APART).join(&tenant.0)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        apart => move_all(&apart?, root, tenant),
    }
}
