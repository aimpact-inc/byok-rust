//! `byok pair`, `byok status` and `byok unpair`.

use crate::config::Config;
use crate::failure::{Exit, Failure};
use crate::{has_root, runtime, say, secret};
use byok_device::connection::{files, has_files, remove_files};
use byok_device::home::DeviceRoot;
use byok_device::identity::{
    DeviceName, Identity, IdentityError, Installation, Secrets, Settings, Stored, StoredPairing,
    forget, stored,
};
use byok_device::sealed::{Custody, PairingVerification};
use byok_platform::machine::host_name;
use byok_store::{Mailbox as _, SqliteMailbox, SqliteMemberStore};
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use zeroize::Zeroizing;

#[derive(Debug, clap::Args)]
pub(crate) struct Pair {
    /// The address of the Host, such as https://host.example. The default is `host` of the config
    /// file
    #[arg(value_name = "HOST URL")]
    host: Option<String>,
    /// The id of the product, as its Host knows it. The default is `product` of the config file
    #[arg(long, value_name = "ID")]
    product: Option<String>,
    /// What the Host calls this device. The default is the name of this machine
    #[arg(long)]
    name: Option<String>,
    /// Gives up a pairing that was begun with another Host, when that address was wrong
    #[arg(long)]
    abandon_other: bool,
    /// Not open yet. Also lets a client of yours seal tasks for this device, so that the Host cannot
    /// read them. The code is then the longer one that this client shows, and its last part never
    /// goes to the Host
    #[arg(long)]
    pub(crate) e2ee: bool,
}

pub(crate) fn pair(
    options: Pair,
    config: &Config,
    root: &Path,
    open_keys: impl Fn() -> Result<Box<dyn Secrets>, Failure>,
) -> Result<String, Failure> {
    let secrets = open_keys()?;
    let device_name = match options.name {
        Some(explicit) => DeviceName::new(explicit).map_err(|error| {
            Failure::new(Exit::Usage, format!("the name of the device: {error}"))
        })?,
        None => host_name()
            .as_deref()
            .and_then(default_device_name)
            .ok_or_else(|| {
                let why = "this machine has no name, so give the device one with --name";
                Failure::new(Exit::Usage, why)
            })?,
    };
    let missing = |what| Failure::new(Exit::Usage, format!("{what} is missing"));
    let host = options.host.or_else(|| config.host.clone());
    let product = options.product.or_else(|| config.product.clone());
    let settings = Settings {
        server_url: host.ok_or_else(|| missing("the address of the Host"))?,
        product_id: product.ok_or_else(|| missing("--product"))?,
        device_name,
    };
    // Before the question, so that nobody types a code for nothing.
    let locked = DeviceRoot::open(root)?;
    // The new pairing also replaces an entry that cannot be read.
    let before = match stored(root, &*secrets) {
        Err(IdentityError::Entry) => None,
        known => known?.paired,
    };
    let identity = Identity::open(&locked, settings, secrets)?;
    let typed = secret::read("pairing code")?;
    // The flag decides, and not the text: a code of a Host may have a dot too.
    let (code, verification) = if options.e2ee {
        let (code, verification) = PairingVerification::from_input(&typed).map_err(|_| {
            let why = "this is not the code that a client shows for --e2ee";
            Failure::new(Exit::Usage, why)
        })?;
        (Zeroizing::new(code.as_str().to_owned()), Some(verification))
    } else {
        (typed, None)
    };
    let runtime = runtime()?;
    let paired = runtime.block_on(async {
        if options.abandon_other {
            match identity.abandon_pairing_elsewhere().await {
                // The pairing below finishes the one with this Host, and replaces what cannot be read.
                Ok(()) | Err(IdentityError::PairingUnfinished | IdentityError::Entry) => {}
                Err(error) => return Err(error),
            }
        }
        identity.pair(&code).await
    });
    let Installation {
        tenant_id,
        device_id,
    } = paired.map_err(|error| {
        let failure = Failure::from(error);
        if failure.exit == Exit::Undecided && identity.has_unfinished_pairing() {
            failure.hint("The Host may know this device already. Repeat this with the same code")
        } else {
            failure
        }
    })?;
    drop_replaced(root, before.as_ref(), &identity);
    let (device, tenant) = (device_id.as_str(), tenant_id.as_str());
    let mut text = format!("Paired as device {device} of tenant {tenant}.\n");
    if let Some(verification) = verification {
        let begun = members(root, &identity, open_keys()?)
            .and_then(|custody| Ok(runtime.block_on(custody.begin(&verification))?));
        begun.map_err(|failure| {
            failure.hint(
                "The device is paired, but opens no sealed task. Pair it again with a new code",
            )
        })?;
        text.push_str(
            "Start `byok run` within ten minutes, and approve this device in the client.\n",
        );
    }
    Ok(text)
}

/// What this device is among the members that seal tasks for each other.
pub(crate) fn members(
    root: &Path,
    identity: &Identity,
    secrets: Box<dyn Secrets>,
) -> Result<Custody, Failure> {
    let pairing = identity.pairing().ok_or(IdentityError::Unpaired)?;
    let [.., file] = files(&pairing);
    let store = SqliteMemberStore::open(&root.join(file))
        .map_err(|error| Failure::new(Exit::Failed, format!("the member record: {error}")))?;
    Ok(Custody::of(identity, secrets.into(), Arc::new(store))?)
}

/// For what a device does after its pairing.
pub(crate) fn settings_of(pairing: &StoredPairing) -> Result<Settings, Failure> {
    let device_name = DeviceName::new("byok")
        .map_err(|error| Failure::new(Exit::Failed, format!("the name of the device: {error}")))?;
    Ok(Settings {
        server_url: pairing.origin.clone(),
        product_id: pairing.product_id.clone(),
        // Only a new pairing sends it.
        device_name,
    })
}

/// The files of the pairing that `identity` had `before`, when it has another one now.
pub(crate) fn drop_replaced(root: &Path, before: Option<&StoredPairing>, identity: &Identity) {
    let now = identity.installation();
    if let Some(before) = before
        && now.is_some_and(|now| now != before.installation)
        && let Err(error) = remove_files(root, before)
    {
        say(format!(
            "the files of the old pairing stay in the device root: {error}"
        ));
    }
}

/// `unfinished` is the Host of a pairing that has begun.
pub(crate) fn not_paired(unfinished: Option<String>) -> Failure {
    let failure = Failure::new(Exit::NotPaired, "this device is not paired");
    match unfinished {
        Some(origin) => failure.hint(finish(&origin)),
        None => failure.maybe_in_another_store(),
    }
}

fn finish(origin: &str) -> String {
    format!("A pairing with {origin} has begun and is not finished. Repeat it with the same code")
}

/// What this machine knows. It does not ask the Host.
pub(crate) fn status(root: &Path, secrets: &dyn Secrets) -> Result<String, Failure> {
    let Stored { paired, unfinished } = stored(root, secrets)?;
    let Some(paired) = paired else {
        return Err(not_paired(unfinished));
    };
    let Installation {
        tenant_id,
        device_id,
    } = &paired.installation;
    let mut text = format!(
        "Host:    {}\nProduct: {}\nTenant:  {}\nDevice:  {}\n",
        paired.origin,
        paired.product_id,
        tenant_id.as_str(),
        device_id.as_str(),
    );
    if let Some(origin) = unfinished {
        let _ = writeln!(text, "{}.", finish(&origin));
    }
    Ok(text)
}

const OTHER_FILES: &str = "The files mailbox-*, journal-*, profiles-* and members-* that are still in \
    the device root belong to another pairing. Delete them only if no other key store has it";

pub(crate) fn unpair(root: &Path, secrets: &dyn Secrets) -> Result<String, Failure> {
    // Without a root there is nothing to forget, and none is made.
    if !has_root(root)? {
        return Err(not_paired(None));
    }
    let locked = DeviceRoot::open(root)?;
    let has_files = || has_files(root).map_err(|error| Failure::new(Exit::Failed, error));
    let Some(forgotten) = forget(&locked, secrets)? else {
        let failure = not_paired(None);
        return Err(if has_files()? {
            // Also those of an `unpair` that was killed after it had deleted the key.
            failure.hint(OTHER_FILES)
        } else {
            failure
        });
    };
    let mut unsent = 0;
    if let Some(ended) = &forgotten.paired {
        let names = files(ended);
        unsent = reports_in(&root.join(&names[0]))?;
        remove_files(root, ended).map_err(|error| {
            let why = format!(
                "the pairing is gone, but its messages are still in the device root: {error}"
            );
            // Others with such a name can belong to the pairing of another key store.
            Failure::new(Exit::Failed, why).hint(format!(
                "Delete every file there whose name begins with one of these: {}",
                names.join(", ")
            ))
        })?;
    }
    let text =
        "This device has no pairing now. The Host is not told, so revoke the device there.\n";
    let mut text = text.to_owned();
    if unsent > 0 {
        let _ = writeln!(text, "The Host never got {unsent} reports of this device.");
    }
    if has_files()? {
        let _ = writeln!(text, "{OTHER_FILES}.");
    }
    Ok(text)
}

/// The messages in a mailbox that must not be lost.
fn reports_in(mailbox: &Path) -> Result<usize, Failure> {
    // To open it would make it.
    if !mailbox.exists() {
        return Ok(0);
    }
    let waiting = runtime()?.block_on(async {
        let mailbox = SqliteMailbox::open(mailbox)?;
        let all = (usize::from(u16::MAX), 1 << 30);
        mailbox.waiting(&BTreeSet::new(), all.0, all.1).await
    });
    // A mailbox that nobody can read keeps nobody from forgetting it.
    let waiting = waiting.unwrap_or_default();
    Ok(waiting.iter().filter(|one| !one.letter.droppable).count())
}

/// Derives a valid default [`DeviceName`] from the OS hostname.
///
/// POSIX `gethostname` may return up to 255 bytes while wire v10 `DeviceName` caps at 64 UTF-16
/// code units with no control characters. Explicit `--name` values are validated fail-closed via
/// `DeviceName::new` instead of calling this helper.
fn default_device_name(raw: &str) -> Option<DeviceName> {
    const MAX_UTF16_UNITS: usize = 64;
    let mut name = String::new();
    let mut units = 0usize;
    for ch in raw.chars().filter(|ch| !ch.is_control()) {
        let len = ch.len_utf16();
        if units + len > MAX_UTF16_UNITS {
            break;
        }
        name.push(ch);
        units += len;
    }
    DeviceName::new(name).ok()
}

#[cfg(test)]
mod tests {
    use super::default_device_name;

    #[test]
    fn default_device_name_preserves_short_hostname() {
        let name = default_device_name("macbook-pro.local").expect("valid device name");
        assert_eq!(name.as_str(), "macbook-pro.local");
    }

    #[test]
    fn default_device_name_truncates_long_ascii_hostname_to_64_utf16_units() {
        let long = "Mac-1766598000000-github-actions-macos-26-runner-long-hostname.local";
        assert!(long.encode_utf16().count() > 64);
        let name = default_device_name(long).expect("truncated hostname is valid");
        assert_eq!(name.as_str().encode_utf16().count(), 64);
        assert_eq!(name.as_str(), &long[..64]);
    }

    #[test]
    fn default_device_name_respects_surrogate_pair_boundary_at_63_64_utf16_units() {
        let boundary_63 = format!("{}🦀z", "a".repeat(63));
        let capped_63 = default_device_name(&boundary_63).expect("valid at 63");
        assert_eq!(capped_63.as_str(), "a".repeat(63));
        assert_eq!(capped_63.as_str().encode_utf16().count(), 63);

        let boundary_64 = format!("{}🦀z", "a".repeat(62));
        let capped_64 = default_device_name(&boundary_64).expect("valid at 64");
        assert_eq!(capped_64.as_str(), format!("{}🦀", "a".repeat(62)));
        assert_eq!(capped_64.as_str().encode_utf16().count(), 64);
    }

    #[test]
    fn default_device_name_strips_control_chars_and_rejects_empty() {
        assert!(default_device_name("").is_none());
        assert!(default_device_name("\0\n\r\t\x1b").is_none());
        let cleaned = default_device_name("host\n\tname\x07").expect("cleaned hostname");
        assert_eq!(cleaned.as_str(), "hostname");
    }
}
