//! `conn.hello`, and the executor inventory that a presence report shares with it.

use super::common::{
    ClientVersion, ConfiguredToolsets, HarnessId, RuntimeCapabilities, RuntimeUnavailableCause,
};
use super::format::length;
use super::json::Json;
use super::schema::{
    Check, Checked, Int, List, PayloadError, Result, Rule, SafeInteger, UniqueList, Wire, closed,
    record, text,
};
use super::sealed::error;
use std::ops::Deref;

text! {
    HarnessVersion = |text| length(text, 1, 128);
    MinimumVersion = |text| length(text, 1, 256);
}

closed! {
    SelectionMode {
        DeviceDefault = "device-default",
        AdapterModel = "adapter-model",
        Subscription = "subscription",
        Byok = "byok",
        ByokProfile = "byok-profile",
    }
}

closed! {
    /// The selection modes that can have a default model.
    DefaultModelMode {
        Byok = "byok",
        AdapterModel = "adapter-model",
        ByokProfile = "byok-profile",
    }
}

record! {
    /// How an executor takes a model selection.
    group SelectionCapabilities {
        selection_modes: UniqueList<SelectionMode, 0, 5> = "selectionModes",
        default_model_modes: Option<UniqueList<DefaultModelMode, 0, 3>> = "defaultModelModes",
        effort: bool = "effort",
        service_tier: Option<bool> = "serviceTier",
        service_tier_fallback: Option<bool> = "serviceTierFallback",
        /// Runs the sign-ins that the device manages and `target.account` names.
        accounts: Option<bool> = "accounts",
        byok_provider_id: Option<HarnessId> = "byokProviderId",
    }
}

record! {
    strip HarnessCapabilities {
        runtime: RuntimeCapabilities = ..,
        selection: SelectionCapabilities = ..,
    }
}

impl Check for HarnessCapabilities {
    fn check(&self) -> Result<(), PayloadError> {
        let selection = &self.selection;
        let modes = &selection.selection_modes;
        if modes.contains(&SelectionMode::Byok) != selection.byok_provider_id.is_some() {
            return Err(Rule::Relation("needs one provider id exactly with `byok`").into());
        }
        let supported =
            |default: &DefaultModelMode| modes.iter().any(|mode| mode.as_str() == default.as_str());
        if selection
            .default_model_modes
            .as_ref()
            .is_some_and(|defaults| !defaults.iter().all(supported))
        {
            return Err(error("defaultModelModes", "must be selection modes"));
        }
        Ok(())
    }
}

closed! { VersionState { Allow = "allow", Block = "block", } }

record! {
    /// The verdict of the version policy of the device. Without it the policy is unknown.
    strip VersionPolicy {
        state: VersionState = "state",
        minimum_version: MinimumVersion = "minimumVersion",
    }
}

record! {
    /// One usable executor of a device scan.
    strip HarnessInfo {
        id: HarnessId = "id",
        version: Option<HarnessVersion> = "version",
        auth_present: Option<bool> = "authPresent",
        reader_resource_folders: Option<bool> = "readerResourceFolders",
        capabilities: Checked<HarnessCapabilities> = "capabilities",
        version_policy: Option<VersionPolicy> = "versionPolicy",
    }
}

record! {
    /// One executor that a device scan could not use.
    strip UnavailableHarness {
        id: HarnessId = "id",
        cause: RuntimeUnavailableCause = "cause",
        retryable: bool = "retryable",
    }
}

/// An entry of the inventory, which names its executor.
pub trait Executor {
    fn harness_id(&self) -> &HarnessId;
}

impl Executor for HarnessInfo {
    fn harness_id(&self) -> &HarnessId {
        &self.id
    }
}

impl Executor for UnavailableHarness {
    fn harness_id(&self) -> &HarnessId {
        &self.id
    }
}

/// At most 64 executors, each identity once.
#[derive(Clone, Debug, PartialEq)]
pub struct Inventory<T>(List<T, 0, 64>);

impl<T: Executor> Inventory<T> {
    pub fn new(entries: Vec<T>) -> Result<Self, PayloadError> {
        let entries: List<T, 0, 64> = List::new(entries)?;
        let repeated = (1..entries.len()).find(|index| {
            let id = entries[*index].harness_id();
            entries[..*index]
                .iter()
                .any(|entry| entry.harness_id() == id)
        });
        match repeated {
            Some(index) => Err(PayloadError::from(Rule::Duplicate).at(index)),
            None => Ok(Self(entries)),
        }
    }
}

impl<T> Deref for Inventory<T> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        &self.0
    }
}

impl<T: Wire + Executor> Wire for Inventory<T> {
    fn read(json: Json) -> Result<Self> {
        Self::new(Vec::read(json)?)
    }

    fn write(&self) -> Json {
        self.0.write()
    }
}

/// A wire major that a device can speak.
pub type ProtocolVersion = Int<0, 2_147_483_647>;

pub type ProtocolVersions = List<ProtocolVersion, 0, 16>;

record! {
    /// installation -> server: what the device can do. It is a snapshot of the connection.
    strip Hello {
        protocol_versions: ProtocolVersions = "protocolVersions",
        /// The capability flags of the device. A receiver ignores a flag that it does not know.
        capabilities: List<String, 0, 64> = "capabilities",
        device_id: String = "deviceId",
        product_id: String = "productId",
        client_version: Option<ClientVersion> = "clientVersion",
        harnesses: Inventory<HarnessInfo> = "harnesses",
        /// Absent means unknown, not "everything is available".
        runtime_unavailable: Option<Inventory<UnavailableHarness>> = "runtimeUnavailable",
        configured_toolsets: Option<ConfiguredToolsets> = "configuredToolsets",
        /// The last `seq` that the device saw from the server.
        cursor: Option<SafeInteger> = "cursor",
    }
}
