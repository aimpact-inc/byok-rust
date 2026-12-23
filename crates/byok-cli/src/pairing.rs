//! `byok pair`, `byok status` and `byok unpair`.

use crate::config::Config;
use crate::failure::{Exit, Failure};
use crate::{has_root, runtime, secret};
use byok_device::connection::remove_all_files;
use byok_device::home::DeviceRoot;
use byok_device::identity::{
    DeviceName, Identity, IdentityError, Installation, Secrets, Settings, Stored, forget, stored,
};
use byok_platform::machine::host_name;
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
    let identity = Identity::open(&DeviceRoot::open(root)?, settings, secrets)?;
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
    let (device, tenant) = (device_id.as_str(), tenant_id.as_str());
    Ok(format!("Paired as device {device} of tenant {tenant}.\n"))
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

pub(crate) fn unpair(root: &Path, secrets: &dyn Secrets) -> Result<String, Failure> {
    // Without a root there is nothing to forget, and none is made.
    if !has_root(root)? {
        return Err(not_paired(None));
    }
    let root = DeviceRoot::open(root)?;
    if !forget(&root, secrets)? {
        return Err(not_paired(None));
    }
    remove_all_files(&root).map_err(|error| {
        let why =
            format!("the pairing is gone, but its messages are still in the device root: {error}");
        Failure::new(Exit::Failed, why).hint("Delete the files mailbox-* and journal-* there")
    })?;
    let text =
        "This device has no pairing now. The Host is not told, so revoke the device there.\n";
    Ok(text.to_owned())
}
