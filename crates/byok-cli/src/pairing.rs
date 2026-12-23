//! `byok pair`, `byok status` and `byok unpair`.

use crate::failure::{Exit, Failure};
use byok_device::home::DeviceRoot;
use byok_device::identity::{
    DeviceName, Identity, IdentityError, Installation, Secrets, Settings, Stored, forget, stored,
};
use byok_platform::machine::host_name;
use std::fmt::Write as _;
use std::io::{self, BufRead as _, IsTerminal as _, Read as _};
use std::path::Path;
use zeroize::Zeroizing;

/// Far more than any code has, so that a wrong pipe does not fill the memory.
const MOST_CODE_BYTES: u64 = 1024;

#[derive(Debug, clap::Args)]
pub(crate) struct Pair {
    /// The address of the Host, such as https://host.example
    #[arg(value_name = "HOST URL")]
    host: String,
    /// The id of the product, as its Host knows it
    #[arg(long, value_name = "ID")]
    product: String,
    /// What the Host calls this device. The default is the name of this machine
    #[arg(long)]
    name: Option<String>,
    /// Gives up a pairing that was begun with another Host, when that address was wrong
    #[arg(long)]
    abandon_other: bool,
}

pub(crate) fn pair(
    options: Pair,
    root: &Path,
    secrets: Box<dyn Secrets>,
) -> Result<String, Failure> {
    let Some(name) = options.name.or_else(host_name) else {
        let why = "this machine has no name, so give the device one with --name";
        return Err(Failure::new(Exit::Usage, why));
    };
    let device_name = DeviceName::new(name)
        .map_err(|error| Failure::new(Exit::Usage, format!("the name of the device: {error}")))?;
    let settings = Settings {
        server_url: options.host,
        product_id: options.product,
        device_name,
    };
    // Before the question, so that nobody types a code for nothing.
    let identity = Identity::open(&DeviceRoot::open(root)?, settings, secrets)?;
    let code = code()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| Failure::new(Exit::Failed, error))?;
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

/// From a terminal without showing it, or else the first line of the standard input.
fn code() -> Result<Zeroizing<String>, Failure> {
    let failed = |error: io::Error| {
        let why = format!("the pairing code cannot be read: {error}");
        Failure::new(Exit::Failed, why)
    };
    let stdin = io::stdin();
    let line = if stdin.is_terminal() {
        rpassword::prompt_password("Pairing code: ").map_err(failed)?
    } else {
        let mut line = String::new();
        let mut input = stdin.lock().take(MOST_CODE_BYTES);
        input.read_line(&mut line).map_err(failed)?;
        line
    };
    let line = Zeroizing::new(line);
    let code = Zeroizing::new(line.trim().to_owned());
    if code.is_empty() {
        let why = "no pairing code came from the standard input";
        return Err(Failure::new(Exit::Usage, why));
    }
    Ok(code)
}

/// `unfinished` is the Host of a pairing that has begun.
fn not_paired(unfinished: Option<String>) -> Failure {
    let failure = Failure::new(Exit::NotPaired, "this device is not paired");
    match unfinished {
        Some(origin) => failure.hint(finish(&origin)),
        // The two stores do not know of each other.
        None if cfg!(target_os = "linux") => failure.hint(
            "If you paired it with --key-file, name the same file here, and if you paired it \
             without, leave --key-file out",
        ),
        None => failure,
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
    let has_root = root
        .try_exists()
        .map_err(|error| Failure::new(Exit::Failed, format!("the device root: {error}")))?;
    if !has_root || !forget(&DeviceRoot::open(root)?, secrets)? {
        return Err(not_paired(None));
    }
    let text =
        "This device has no pairing now. The Host is not told, so revoke the device there.\n";
    Ok(text.to_owned())
}
