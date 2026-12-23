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
use byok_platform::machine::host_name;
use byok_store::{Mailbox as _, SqliteMailbox};
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::Path;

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
}

pub(crate) fn pair(
    options: Pair,
    config: &Config,
    root: &Path,
    secrets: Box<dyn Secrets>,
) -> Result<String, Failure> {
    let Some(name) = options.name.or_else(host_name) else {
        let why = "this machine has no name, so give the device one with --name";
        return Err(Failure::new(Exit::Usage, why));
    };
    let device_name = DeviceName::new(name)
        .map_err(|error| Failure::new(Exit::Usage, format!("the name of the device: {error}")))?;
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
    let code = secret::read("pairing code")?;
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
    Ok(format!("Paired as device {device} of tenant {tenant}.\n"))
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

const OTHER_FILES: &str = "The files mailbox-*, journal-* and profiles-* that are still in the device \
    root belong to another pairing. Delete them only if no other key store has it";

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
        let [mailbox, ..] = files(ended);
        unsent = reports_in(&root.join(mailbox))?;
        remove_files(root, ended).map_err(|error| {
            let why = format!(
                "the pairing is gone, but its messages are still in the device root: {error}"
            );
            Failure::new(Exit::Failed, why)
                .hint("Delete the files mailbox-*, journal-* and profiles-* there")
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
