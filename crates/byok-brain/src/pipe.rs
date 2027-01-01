//! What a device and a worker process say to each other over the worker's stdin and stdout.
//!
//! A frame is its length in four little-endian bytes and then JSON. The order is:
//!
//! ```text
//! worker  Hello  Brains                          Opened | Refused  Event | Ask | Reply ...
//! device         Hello     Launch [Key]                              Room | Call | Verdict ... Close
//! ```
//!
//! Both programs come from one release, so a frame has no compatibility rules. A frame that is too
//! long, malformed or out of order ends the session. The worker sends [`ToDevice::Failed`] before it
//! exits. The device closes the pipes.
//!
//! The end of its stdin tells the worker that the device is gone. It then ends its session and
//! everything it started.

use crate::{
    AccountStatus, AccountUsage, ControlError, Descriptor, DetectedAgent, DiscoveredModel, Event,
    FileRoot, Found, McpServer, OpenError, PrepareInput, PreparedLaunch, PreparedOutput, Provider,
    ProviderKey, ProviderPreset, SearchKeys, SessionRef, Skill, ToolCall, UserInput, Verdict,
    WebSearch,
};
use byok_kernel::Executor;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::ffi::OsString;
use std::io;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use zeroize::Zeroizing;

/// The release and private event protocol must match, even between unreleased builds.
pub const BUILD: &str = concat!(env!("CARGO_PKG_VERSION"), "/brain-2");

/// The longest frame without its length.
pub const MAX_FRAME: usize = 8 * 1024 * 1024;
// JSON writes one byte as six at most.
const _: () = assert!(6 * crate::MAX_TOOL_TEXT < MAX_FRAME);

/// How many [`ToDevice::Ask`] may wait for their [`ToWorker::Verdict`] at one time. The device ends a
/// session that asks more.
pub const QUESTIONS: usize = 32;

/// How long the device waits after [`ToWorker::Close`] for the worker to exit, before it ends the
/// process tree of the worker.
pub const CLOSE_WITHIN: Duration = Duration::from_secs(5);

/// The first frame in both directions. Everything after it may differ between two builds.
#[derive(Debug, Serialize, Deserialize)]
pub struct Hello {
    build: String,
}

impl Hello {
    pub fn new(build: &str) -> Self {
        Self {
            build: build.into(),
        }
    }

    pub fn check(&self) -> Result<(), PipeError> {
        if self.build == BUILD {
            Ok(())
        } else {
            Err(PipeError::Build(self.build.clone()))
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum BrainAction {
    /// Probe and consult the vendor, without running an installer.
    Check,
    /// Install a missing CLI. Never upgrade an existing one.
    Install,
    /// Run the native updater of an existing CLI.
    Update,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum BrainStatus {
    Installable,
    Installed {
        version: String,
        /// Only populated when the vendor provides a successful update check.
        latest: Option<String>,
        /// None when the vendor cannot check for updates.
        update_available: Option<bool>,
        can_update: bool,
    },
    Unsupported {
        reason: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub enum ToWorker {
    Launch(Box<Launch>),
    /// In place of a launch: tell whether it could start, and exit. The key is not in it.
    Probe(Box<Launch>),
    /// Ask the pinned pi-runtime executable for its built-in provider preset catalog and exit.
    ListProviders {
        records: OsString,
        executable: OsString,
    },
    /// Ask the pinned pi-runtime executable to discover models for `provider` and exit.
    ListModels {
        records: OsString,
        scratch: OsString,
        executable: OsString,
        provider: Box<Provider>,
        /// The next frame is [`ToWorker::Key`].
        provider_key: bool,
    },
    /// Ask the brain driver for non-secret sign-in status using the worker's environment.
    AccountStatus {
        brain: Executor,
        records: OsString,
        cwd: OsString,
        executable: Option<OsString>,
    },
    /// Ask the brain driver for non-secret account usage/quota using the worker's environment.
    AccountUsage {
        brain: Executor,
        records: OsString,
        cwd: OsString,
        executable: Option<OsString>,
    },
    /// Ask the brain driver for the models of its agent, see [`crate::Brain::models`].
    AgentModels {
        brain: Executor,
        records: OsString,
        cwd: OsString,
        executable: Option<OsString>,
    },
    /// Ask the brain driver to compute the exact `ADR-0015` first request digest without keys.
    Prepare(Box<PrepareInput>),
    /// Ask the worker to scan installed coding-agent CLIs in its environment without starting them,
    /// and exit.
    DetectAgents,
    MaintainBrain {
        brain: Executor,
        action: BrainAction,
    },
    Key(#[serde(with = "key")] ProviderKey),
    SearchKeys(#[serde(with = "search_keys")] SearchKeys),
    Call {
        id: u64,
        call: Call,
    },
    /// The answer to [`ToDevice::Ask`].
    Verdict {
        id: u64,
        verdict: Verdict,
    },
    /// The device has a place for one more event. The worker never sends an event without one, so
    /// the device can always read on and find the replies behind the events.
    Room,
    /// End the session, send the events that are left, and exit.
    Close,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum ToDevice {
    /// What this worker can run.
    Brains(Vec<Descriptor>),
    /// The answer to [`ToWorker::Probe`], and the last frame then.
    Found(Found),
    /// The answer to [`ToWorker::ListProviders`], and the last frame then.
    Providers(Vec<ProviderPreset>),
    /// The answer to [`ToWorker::ListModels`] or [`ToWorker::AgentModels`], and the last frame then.
    Models(Vec<DiscoveredModel>),
    /// The answer to [`ToWorker::AccountStatus`], and the last frame then.
    AccountStatus(AccountStatus),
    /// The answer to [`ToWorker::AccountUsage`], and the last frame then.
    AccountUsage(AccountUsage),
    /// The answer to [`ToWorker::Prepare`], and the last frame then.
    Prepared(PreparedOutput),
    /// The answer to [`ToWorker::DetectAgents`], and the last frame then.
    DetectedAgents(Vec<DetectedAgent>),
    BrainStatus(BrainStatus),
    Opened(SessionRef),
    Refused(OpenError),
    Event(Event),
    Reply {
        id: u64,
        result: Result<(), ControlError>,
    },
    Ask {
        id: u64,
        call: ToolCall,
    },
    /// The last frame of a worker that gives up.
    Failed(String),
}

/// A [`crate::Launch`] without what must not be in it: the key has a frame of its own, the gate stays
/// on the device, and the environment is the one that the worker was started with.
#[derive(Debug, Serialize, Deserialize)]
pub struct Launch {
    pub brain: Executor,
    /// The directory that the device passes to `ProcessTrees`.
    pub records: OsString,
    pub cwd: OsString,
    pub scratch: OsString,
    pub state: OsString,
    pub executable: Option<OsString>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub instructions: Option<String>,
    pub provider: Option<Provider>,
    pub subscription: bool,
    pub resume: Option<SessionRef>,
    pub mcp_servers: Vec<McpServer>,
    pub tool_gate: bool,
    pub file_scope: Option<Vec<FileRoot>>,
    pub read_only: bool,
    pub without_asking: bool,
    pub images: bool,
    pub skills: Vec<Skill>,
    pub search: Option<WebSearch>,
    /// The next frame is [`ToWorker::Key`].
    pub provider_key: bool,
    /// Follows [`ToWorker::Key`] when present as [`ToWorker::SearchKeys`].
    pub search_keys: bool,
    /// Optional `ADR-0015` prepared execution contract checked before the first model request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prepared: Option<PreparedLaunch>,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Call {
    Prompt(UserInput),
    Steer(UserInput),
    Interrupt,
}

/// No message quotes a frame, because the frame can hold the key.
#[derive(Debug, thiserror::Error)]
pub enum PipeError {
    #[error("the device and the worker are not the same build: {BUILD} here, {0} there")]
    Build(String),
    #[error("a frame of {0} bytes is longer than {MAX_FRAME}")]
    TooLong(usize),
    #[error("a frame is malformed at byte {0}")]
    Malformed(usize),
    #[error("unexpected frame: {0}")]
    Unexpected(&'static str),
    #[error("the pipe ended before the session was open")]
    Ended,
    #[error("the pipe broke: {0}")]
    Broken(#[from] io::Error),
}

/// A buffer that leaves nothing behind when it grows or ends, because a frame can hold the key.
struct Wiped {
    bytes: Zeroizing<Vec<u8>>,
    length: usize,
}

impl io::Write for Wiped {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // Keep counting after rejection so TooLong reports the complete encoded size.
        self.length = self.length.saturating_add(bytes.len());
        if self.length <= MAX_FRAME {
            let needed = self.length + 4;
            if needed > self.bytes.capacity() {
                // Vec growth alone would free the old frame without wiping it. Leave
                // room for a closing JSON delimiter after a single large string.
                let capacity = (needed + 1)
                    .max(2 * self.bytes.capacity())
                    .min(MAX_FRAME + 4);
                let mut larger = Zeroizing::new(Vec::with_capacity(capacity));
                larger.extend_from_slice(&self.bytes);
                self.bytes = larger;
            }
            self.bytes.extend_from_slice(bytes);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The frame is wiped when it is dropped.
pub fn encode(frame: &impl Serialize) -> Result<Zeroizing<Vec<u8>>, PipeError> {
    let mut wiped = Wiped {
        bytes: Zeroizing::new(Vec::with_capacity(256)),
        length: 0,
    };
    wiped.bytes.extend_from_slice(&[0; 4]);
    serde_json::to_writer(&mut wiped, frame)
        .map_err(|error| PipeError::Malformed(error.column()))?;
    let Wiped { mut bytes, length } = wiped;
    if length > MAX_FRAME {
        return Err(PipeError::TooLong(length));
    }
    bytes[..4].copy_from_slice(&(length as u32).to_le_bytes());
    Ok(bytes)
}

pub async fn write(
    pipe: &mut (impl AsyncWrite + Unpin),
    frame: &impl Serialize,
) -> Result<(), PipeError> {
    pipe.write_all(&encode(frame)?).await?;
    Ok(pipe.flush().await?)
}

/// `None` when the pipe ended between two frames. Do not drop the future before it is ready: the
/// bytes that it has read would be lost.
///
/// The bytes of the frame are wiped. `serde_json` copies a text with an escape to a buffer of its
/// own first, which nobody can wipe.
pub async fn read<T: DeserializeOwned>(
    pipe: &mut (impl AsyncRead + Unpin),
) -> Result<Option<T>, PipeError> {
    let mut length = [0; 4];
    if pipe.read(&mut length[..1]).await? == 0 {
        return Ok(None);
    }
    pipe.read_exact(&mut length[1..]).await?;
    let length = u32::from_le_bytes(length) as usize;
    if length > MAX_FRAME {
        return Err(PipeError::TooLong(length));
    }
    let mut frame = Zeroizing::new(vec![0; length]);
    pipe.read_exact(&mut frame).await?;
    match serde_json::from_slice(&frame) {
        Ok(frame) => Ok(Some(frame)),
        Err(error) => Err(PipeError::Malformed(error.column())),
    }
}

/// A path itself can only be serialized when it is Unicode.
pub(crate) mod path {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::ffi::OsString;
    use std::path::{Path, PathBuf};

    pub fn serialize<S: Serializer>(path: &Path, to: S) -> Result<S::Ok, S::Error> {
        path.as_os_str().serialize(to)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<PathBuf, D::Error> {
        OsString::deserialize(from).map(PathBuf::from)
    }
}

pub(crate) mod opt_path {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::ffi::OsString;
    use std::path::PathBuf;

    pub fn serialize<S: Serializer>(path: &Option<PathBuf>, to: S) -> Result<S::Ok, S::Error> {
        path.as_deref()
            .map(std::path::Path::as_os_str)
            .serialize(to)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Option<PathBuf>, D::Error> {
        Option::<OsString>::deserialize(from).map(|value| value.map(PathBuf::from))
    }
}

pub(crate) mod paths {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::ffi::OsString;
    use std::path::PathBuf;

    pub fn serialize<S: Serializer>(paths: &[PathBuf], to: S) -> Result<S::Ok, S::Error> {
        to.collect_seq(paths.iter().map(|path| path.as_os_str()))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Vec<PathBuf>, D::Error> {
        let paths = Vec::<OsString>::deserialize(from)?;
        Ok(paths.into_iter().map(PathBuf::from).collect())
    }
}

/// [`ProviderKey`] itself cannot be serialized, so that it does not get into a file by accident.
mod key {
    use crate::ProviderKey;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(key: &ProviderKey, to: S) -> Result<S::Ok, S::Error> {
        to.serialize_str(key.expose())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<ProviderKey, D::Error> {
        String::deserialize(from).map(ProviderKey::new)
    }
}

/// [`SearchKeys`] itself cannot be serialized, so that it does not get into a file by accident.
mod search_keys {
    use crate::{ProviderKey, SearchKeys};
    use serde::{Deserialize, Deserializer, Serializer};
    use std::collections::BTreeMap;

    pub fn serialize<S: Serializer>(keys: &SearchKeys, to: S) -> Result<S::Ok, S::Error> {
        let map: BTreeMap<&str, Vec<&str>> = keys
            .slots()
            .map(|(slot, list)| (slot, list.iter().map(ProviderKey::expose).collect()))
            .collect();
        serde::Serialize::serialize(&map, to)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<SearchKeys, D::Error> {
        let map = BTreeMap::<String, Vec<String>>::deserialize(from)?;
        let entries = map
            .into_iter()
            .map(|(slot, list)| (slot, list.into_iter().map(ProviderKey::new).collect()))
            .collect();
        Ok(SearchKeys::new(entries))
    }
}
