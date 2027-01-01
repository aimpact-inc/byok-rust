//! The contract between byok and a coding agent.
//!
//! No type of `oar` and no frame of the pi-runtime RPC crosses this boundary. The drivers live in the
//! `byok-worker` process and translate into these types.

pub mod pipe;
#[cfg(feature = "testing")]
pub mod testing;

use async_trait::async_trait;
use byok_kernel::Executor;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::{mpsc, watch};
use zeroize::Zeroizing;

/// What a runtime can do. The device reads this; it never compares runtime names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Descriptor {
    pub id: Executor,
    pub steer: bool,
    pub resume: bool,
    /// The runtime connects to MCP servers that the Host names.
    pub mcp_servers: bool,
    /// The runtime asks a [`ToolGate`] before every tool call, without exception.
    pub tool_gate: bool,
    /// The runtime takes its provider key from byok and not from its own login.
    pub provider_key: bool,
    /// The runtime takes [`Launch::effort`], and refuses a value that its model does not have.
    pub effort: bool,
    /// The runtime takes [`Launch::instructions`]. An agent with instructions of its own reads those of
    /// the user from `cwd` by itself.
    pub instructions: bool,
    /// The runtime keeps its file tools inside [`Launch::file_scope`].
    pub file_scope: bool,
    /// The runtime can keep its agent from every change, see [`Launch::read_only`]. Such an agent may
    /// be unable to read files too: Codex loses its shell, and has nothing else that reads.
    pub read_only: bool,
    /// The runtime takes its model service from [`Launch::provider`] and not from a configuration of
    /// its own, so every launch has to name one.
    pub provider: bool,
    /// The runtime sends an [`Event::Usage`] for each request to its model, and not one for the turn.
    pub usage_per_request: bool,
    /// The runtime can tell whether it uses a subscription of its user, see [`Launch::subscription`].
    pub subscription: bool,
    /// The runtime takes the images of a [`UserInput`], see [`Launch::images`].
    pub images: bool,
    /// The runtime accepts task-scoped [`Skill`] packs projected into [`Launch::scratch`].
    pub skills: bool,
    /// The runtime executes configurable BYOK web search declared by [`Launch::search`].
    pub search: bool,
    /// Vendor-neutral search capability declaration (`ADR-0024`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search_capability: Option<SearchCapability>,
    /// How the runtime isolates multiple managed sign-ins on one device (`ADR-0066`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accounts: Option<AccountConfig>,
    /// Whether the runtime supports `ADR-0015` pre-send input preparation and digest pinning.
    #[serde(default)]
    pub prepare_input: bool,
    /// Nobody can keep the runtime from doing what it would have to ask about, so it starts only with
    /// [`Launch::without_asking`].
    #[serde(default)]
    pub only_without_asking: bool,
}

/// An installed coding-agent CLI discovered on the machine, whether or not a session driver exists
/// for it (`ADR-0004`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DetectedAgent {
    pub id: Executor,
    pub name: String,
}

/// Runtime-agnostic declaration of multi-account isolation and login metadata (`ADR-0066`).
///
/// The device never copies or stores runtime tokens; each managed account owns an isolated
/// configuration directory passed through [`Self::config_dir_env`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountConfig {
    /// Environment variable pointing the runtime at one isolated account configuration directory.
    pub config_dir_env: String,
    /// Optional macOS keychain service prefix (`<prefix><hex8(sha256(nfc(dir)))>`) removed when an
    /// account is deleted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keychain_service_prefix: Option<String>,
    /// Arguments passed to the runtime executable to sign in an account.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub login_args: Vec<String>,
    /// Exact HTTPS origins permitted for sign-in URLs emitted by the runtime's login command.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub login_origins: Vec<String>,
    /// Whether the runtime exposes a native account usage/quota probe through the worker.
    #[serde(default)]
    pub usage_probe: bool,
}

impl AccountConfig {
    /// Replaces any existing case-insensitive binding of [`Self::config_dir_env`] with the
    /// absolute `config_dir` path.
    pub fn apply_env(
        &self,
        env: &mut BTreeMap<OsString, OsString>,
        config_dir: &Path,
    ) -> Result<(), OpenError> {
        if self.config_dir_env.is_empty() {
            return Err(OpenError::Failed(
                "account configuration variable is empty".into(),
            ));
        }
        if !config_dir.is_absolute() {
            return Err(OpenError::Failed(
                "account configuration directory must be an absolute path".into(),
            ));
        }
        env.retain(|name, _| !name.eq_ignore_ascii_case(&self.config_dir_env));
        env.insert(
            OsString::from(&self.config_dir_env),
            config_dir.as_os_str().to_owned(),
        );
        Ok(())
    }
}

/// Non-secret account identity reported by a runtime's own status probe (`ADR-0066 D1`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountIdentity {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organization: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organization_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
}

impl AccountIdentity {
    /// Two sign-ins name the same account when email (ASCII case-insensitive) and organization match.
    pub fn same_account(&self, other: &Self) -> bool {
        match (&self.email, &other.email) {
            (Some(a), Some(b)) => {
                a.eq_ignore_ascii_case(b)
                    && self.organization.as_deref().unwrap_or("")
                        == other.organization.as_deref().unwrap_or("")
            }
            _ => false,
        }
    }
}

/// Non-secret sign-in status reported by a runtime's native status command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum AccountStatus {
    SignedIn {
        subscription: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        identity: Option<AccountIdentity>,
    },
    SignedOut {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    Unknown {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

/// Scope of one quota window reported by a runtime's native usage probe.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AccountUsageScope {
    Account,
    Model { name: String },
    Models { name: String },
}

/// One rate-limit or quota window reported by a runtime's native usage probe.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountUsageWindow {
    pub label: String,
    /// Consumed fraction between `0.0` and `1.0`.
    pub used_ratio: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<AccountUsageScope>,
}

/// Non-secret credit balance metadata attached to an account usage snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountCredits {
    pub available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unlimited: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub balance: Option<String>,
}

/// Non-secret account quota snapshot private to the device and local Host (`ADR-0066 D6`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum AccountUsage {
    Available {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        plan: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        email: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        display_name: Option<String>,
        rate_limited: bool,
        windows: Vec<AccountUsageWindow>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        credits: Option<AccountCredits>,
    },
    ReauthRequired {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    Unavailable {
        reason: String,
    },
    Unsupported {
        reason: String,
    },
}

/// Everything a runtime may use. A driver reads nothing else from its surroundings.
#[derive(Clone, Debug)]
pub struct Launch {
    pub cwd: PathBuf,
    /// The temporary directory of the agent. Removed after [`Control::close`] succeeds.
    pub scratch: PathBuf,
    /// Where a runtime without a place of its own keeps what a later [`Launch::resume`] needs. The
    /// device provides it, keeps it between sessions and gives it to nobody else. It is neither in
    /// `cwd` nor in `scratch`. Codex and Claude Code ignore it: they keep their sessions in the home
    /// of the user.
    pub state: PathBuf,
    /// The complete environment of the agent, not an overlay. The device decides what the agent
    /// inherits from the user.
    pub env: BTreeMap<OsString, OsString>,
    pub executable: Option<PathBuf>,
    /// A model of the agent's own configuration. A [`Provider`] names its model itself.
    pub model: Option<String>,
    /// How much the model thinks, in the word that the agent has for it, such as `high`. Without it
    /// the agent decides.
    pub effort: Option<String>,
    /// What the model is told before the first prompt. A session keeps it, so a launch that resumes one
    /// names the same text. Whatever changes, such as the date, belongs into a prompt.
    pub instructions: Option<String>,
    pub provider: Option<Provider>,
    /// The agent must be signed in with a subscription of its user. Otherwise it does not start, so
    /// that nothing goes to an account that pays by use.
    pub subscription: bool,
    pub resume: Option<SessionRef>,
    pub provider_key: Option<ProviderKey>,
    pub mcp_servers: Vec<McpServer>,
    /// `None` leaves tool permission to the agent and the configuration of its user.
    pub tool_gate: Option<Arc<dyn ToolGate>>,
    /// The only directories that the file tools may use. With `None` the task names no limit of its own.
    /// It does not hold for commands, so it is refused without a `tool_gate`. `cwd` only belongs to it
    /// if it is named.
    pub file_scope: Option<Vec<FileRoot>>,
    /// The agent only reads and coordinates. It cannot change a file or run a command that does, and it
    /// gets no MCP server of its user, because nobody here knows what those do. It can call every tool
    /// of `mcp_servers`, so whoever names a server here keeps the other tools out of it: a runtime does
    /// not look. A launch that resumes a session names the same value.
    pub read_only: bool,
    /// The user of the device lets the agent do what it would otherwise ask them about. Without it the
    /// configuration of the user decides, and what nobody answers is refused. An agent without such a
    /// configuration then runs no command and changes files only in `cwd`. It does not weaken a
    /// `tool_gate`, and `read_only` wins over it. A launch that resumes a session names the same value,
    /// because an agent can keep the permissions that its session began with.
    pub without_asking: bool,
    /// The model sees images, so a [`UserInput`] may have some. A launch that resumes a session names
    /// the same value, whether or not it brings an image, because it can change how earlier images are
    /// sent.
    pub images: bool,
    /// Verified local skills projected into [`Self::scratch`] for this execution.
    pub skills: Vec<Skill>,
    /// Optional device-configured BYOK web search policy. Refused when a [`ToolGate`] is active.
    pub search: Option<WebSearch>,
    /// Secret keys referenced by [`Self::search`], delivered separately over stdin.
    pub search_keys: SearchKeys,
    /// Optional `ADR-0015` prepared execution contract checked before the first model request.
    pub prepared: Option<PreparedLaunch>,
}

/// Role of one seeded message carried by [`PreparedLaunch`] or [`PrepareInput`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PreparedRole {
    User,
    Assistant,
}

/// One ordered text message preceding the current prompt (`ADR-0015`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedHistoryMessage {
    pub role: PreparedRole,
    pub text: String,
}

/// Model-specific reasoning settings for the selected level of a prepared request.
/// A custom token is a provider value, never a new SDK effort level.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedReasoning {
    pub mapped_effort: Option<String>,
    pub thinking_format: Option<String>,
    pub supports_reasoning_effort: Option<bool>,
}

/// Launch-time binding for an `ADR-0015` prepared execution.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedLaunch {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<PreparedReasoning>,
    pub session_id: String,
    pub history: Vec<PreparedHistoryMessage>,
    pub expected_request_body_sha256: String,
    pub hide_built_in_tools: bool,
}

/// Keyless, networkless request sent to [`Runtime::prepare`] (`ADR-0015`).
///
/// Intentionally carries no `ProviderKey`, no `SearchKeys`, and no `resume`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PrepareInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<PreparedReasoning>,
    /// Same model effort as the launch whose first request is being prepared.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(with = "pipe::path")]
    pub cwd: PathBuf,
    #[serde(with = "pipe::path")]
    pub scratch: PathBuf,
    #[serde(with = "pipe::path")]
    pub records: PathBuf,
    /// Supplied by the device when it starts the worker, just as for a normal launch.
    /// OS strings are not JSON object keys and the environment must stay off the pipe.
    #[serde(skip)]
    pub env: BTreeMap<OsString, OsString>,
    #[serde(default, with = "pipe::opt_path")]
    pub executable: Option<PathBuf>,
    pub instructions: Option<String>,
    pub provider: Provider,
    pub mcp_servers: Vec<McpServer>,
    pub images: bool,
    pub session_id: String,
    pub history: Vec<PreparedHistoryMessage>,
    pub prompt: String,
    pub hide_built_in_tools: bool,
}

/// Exact first-request body digest and tool surface returned by [`Runtime::prepare`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedOutput {
    pub runtime_name: String,
    pub runtime_version: String,
    pub runtime_commit: String,
    pub body_sha256: String,
    pub body_bytes: u64,
    pub tool_definitions_json: String,
    pub tool_names: Vec<String>,
}

/// Non-secret rate-limit window snapshot reported by a model response (`pi-runtime#42`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RateLimitWindow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_after_seconds: Option<f64>,
}

impl RateLimitWindow {
    pub fn is_empty(&self) -> bool {
        self.limit.is_none()
            && self.remaining.is_none()
            && self.reset_at.is_none()
            && self.reset_after_seconds.is_none()
    }
}

/// Non-secret response rate-limit headers carried by [`Event::RateLimits`] (`pi-runtime#42`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RateLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests: Option<RateLimitWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<RateLimitWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<RateLimitWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<RateLimitWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub general: Option<RateLimitWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_seconds: Option<f64>,
}

impl RateLimits {
    pub fn is_empty(&self) -> bool {
        self.requests.as_ref().is_none_or(RateLimitWindow::is_empty)
            && self.tokens.as_ref().is_none_or(RateLimitWindow::is_empty)
            && self
                .input_tokens
                .as_ref()
                .is_none_or(RateLimitWindow::is_empty)
            && self
                .output_tokens
                .as_ref()
                .is_none_or(RateLimitWindow::is_empty)
            && self.general.as_ref().is_none_or(RateLimitWindow::is_empty)
            && self.retry_after_seconds.is_none()
    }
}

/// One verified local skill projected into [`Launch::scratch`] for a single execution.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Skill {
    /// Logical skill identifier requested by the offer.
    pub id: String,
    /// Display name declared in `SKILL.md` frontmatter.
    pub name: String,
    /// Canonical directory inside [`Launch::scratch`] holding sanitized `SKILL.md` and companion
    /// files (without symlinks).
    #[serde(with = "pipe::path")]
    pub dir: PathBuf,
}

/// A directory that a task may use, with everything below it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileRoot {
    #[serde(with = "pipe::path")]
    pub path: PathBuf,
    /// Without it the files can only be read.
    pub writable: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

const MAX_CUSTOM_HEADERS: usize = 32;
const MAX_HEADER_NAME_BYTES: usize = 128;
const MAX_HEADER_VALUE_BYTES: usize = 4096;

const FORBIDDEN_CUSTOM_HEADERS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "x-api-key",
    "api-key",
    "x-goog-api-key",
    "cf-aig-authorization",
    "cookie",
    "set-cookie",
    "host",
    "content-length",
    "content-type",
    "transfer-encoding",
    "connection",
    "te",
    "upgrade",
    "anthropic-version",
    "anthropic-beta",
    "x-magpie-session",
];

/// A model service for a runtime that has no configuration of its own. The key takes another way, so
/// this may be written to a file.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Provider {
    pub protocol: Protocol,
    /// Who runs the service, by the name that the runtime has for it, such as `openrouter`,
    /// `zai`, `magpie`, or `ollama`. Vendors of one protocol differ, above all in how they are
    /// asked to keep the start of a request. The runtime follows the rules of this one, and refuses
    /// a name that it does not know. Without a name it assumes nothing beyond the protocol.
    /// `base_url` says where the service is in any case.
    pub vendor: Option<String>,
    /// Optional direct API subscription plan of [`Self::vendor`], such as `coding`, `step`, or
    /// `token-cn`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    /// What stands before the path of the protocol, such as `https://api.openai.com/v1` or
    /// `https://api.anthropic.com`.
    pub base_url: String,
    pub model: String,
    /// How many tokens a request and its answer may have together.
    pub context_tokens: u64,
    /// How many tokens an answer may have.
    pub output_tokens: u64,
    /// Without it the runtime asks for [`CacheRetention::Short`] where it knows how, and elsewhere for
    /// nothing. A runtime that cannot ask this service for a given value refuses the launch.
    pub cache_retention: Option<CacheRetention>,
    /// The sampling temperature of every request to the model. Without it no request has one, and the
    /// service decides. The runtime knows which values a protocol and a model take, and refuses to
    /// start with one that would not take effect. It is not in the prefix of a request, so a launch
    /// that resumes a session can name another value or none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    /// Explicit opt-in to plain HTTP or private-network LAN endpoints (RFC 1918, link-local, ULA,
    /// Tailscale `100.64.0.0/10` / `*.ts.net`, and mDNS `*.local`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_lan_http: bool,
    /// Optional absolute path to a PEM CA certificate or bundle for self-signed LAN HTTPS.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert_path: Option<String>,
    /// Optional custom HTTP headers (such as OpenRouter `HTTP-Referer`/`X-Title`). Forbidden auth,
    /// hop-by-hop, and reserved protocol headers are rejected.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
}

impl Provider {
    /// Checks custom headers against size, HTTP token/value, duplicate, forbidden-name, and
    /// credential-leak rules.
    pub fn check_headers(&self, key: Option<&ProviderKey>) -> Result<(), &'static str> {
        self.check_secrets(key.map(ProviderKey::expose))
    }

    /// Checks custom headers against all provided secret values (model and search keys).
    pub fn check_secrets<'a>(
        &self,
        secrets: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), &'static str> {
        if self.headers.len() > MAX_CUSTOM_HEADERS {
            return Err("too many custom headers");
        }
        let secrets: Vec<&str> = secrets
            .into_iter()
            .filter(|value| !value.is_empty())
            .collect();
        let mut seen = BTreeSet::new();
        for (name, value) in &self.headers {
            if name.is_empty()
                || name.len() > MAX_HEADER_NAME_BYTES
                || value.len() > MAX_HEADER_VALUE_BYTES
            {
                return Err("invalid custom header size");
            }
            if !name.bytes().all(is_header_name_byte) {
                return Err("invalid custom header name");
            }
            if !value.bytes().all(is_header_value_byte) {
                return Err("invalid custom header value");
            }
            let lower = name.to_ascii_lowercase();
            if !seen.insert(lower.clone()) {
                return Err("duplicate custom header name");
            }
            if FORBIDDEN_CUSTOM_HEADERS.contains(&lower.as_str()) {
                return Err("custom header name is not permitted");
            }
            if secrets
                .iter()
                .any(|secret| name.contains(secret) || value.contains(secret))
            {
                return Err("custom headers must not contain a credential");
            }
        }
        Ok(())
    }

    /// Checks that an optional PEM CA certificate path is an absolute path without control chars.
    pub fn check_ca_cert(&self) -> Result<(), &'static str> {
        let Some(path) = &self.ca_cert_path else {
            return Ok(());
        };
        if path.is_empty() || path.chars().any(char::is_control) || !Path::new(path).is_absolute() {
            return Err("must be an absolute path without control characters");
        }
        Ok(())
    }

    /// Checks that an optional temperature is a finite number. JSON writes any other one as `null`, so
    /// it would be lost without an error.
    pub fn check_temperature(&self) -> Result<(), &'static str> {
        if self.temperature.is_some_and(|value| !value.is_finite()) {
            return Err("must be a finite number");
        }
        Ok(())
    }

    /// Whether `host` (from a parsed URL's host string, with or without IPv6 brackets) belongs to a
    /// private LAN, Tailscale CGNAT/`.ts.net`, or mDNS `.local` address.
    pub fn is_lan_host(host: &str) -> bool {
        if let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>() {
            return match ip {
                IpAddr::V4(v4) => is_lan_ipv4(v4),
                IpAddr::V6(v6) => is_lan_ipv6(v6),
            };
        }
        let lower = host.trim_end_matches('.').to_ascii_lowercase();
        let has_valid_prefix = |suffix: &str| {
            lower.strip_suffix(suffix).is_some_and(|prefix| {
                !prefix.is_empty()
                    && !prefix.starts_with('.')
                    && !prefix.ends_with('.')
                    && !prefix.contains("..")
            })
        };
        has_valid_prefix(".local") || has_valid_prefix(".ts.net")
    }
}

fn is_header_name_byte(byte: u8) -> bool {
    matches!(
        byte,
        b'!' | b'#'..=b'\'' | b'*' | b'+' | b'-' | b'.' | b'^'..=b'`' | b'|' | b'~'
            | b'0'..=b'9' | b'A'..=b'Z' | b'a'..=b'z'
    )
}

fn is_header_value_byte(byte: u8) -> bool {
    byte == b'\t' || (0x20..=0x7e).contains(&byte) || byte >= 0x80
}

fn is_lan_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    ip.is_private() || ip.is_link_local() || (octets[0] == 100 && (64..=127).contains(&octets[1]))
}

fn is_lan_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_lan_ipv4(v4);
    }
    let first = ip.segments()[0];
    (first & 0xfe00) == 0xfc00 || (first & 0xffc0) == 0xfe80
}

/// How long the service is asked to keep the start of a request, so that the next one costs less.
/// Some services keep it unasked, and no value stops them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CacheRetention {
    /// For work that goes on without a pause.
    Short,
    /// For a person who reads and answers in between. It can cost more to write.
    Long,
    /// The service is not asked.
    Off,
}

/// How a model service is spoken to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Protocol {
    OpenAiChat,
    OpenAiResponses,
    AnthropicMessages,
    GoogleGenerativeAi,
}

/// How a built-in provider preset is reached.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ProviderAccess {
    Api,
    Gateway,
    Local,
}

/// One protocol route advertised by a [`ProviderPreset`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderRoute {
    pub protocol: Protocol,
    pub base_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_search: Option<String>,
}

/// A built-in model provider preset advertised by the runtime catalog.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPreset {
    pub provider: String,
    pub name: String,
    pub access: ProviderAccess,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    pub routes: Vec<ProviderRoute>,
}

/// A model that a service or an agent offers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredModel {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_tools: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_modalities: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_reasoning: Option<bool>,
    /// What [`Launch::effort`] can be with this model, in the order and the words of the agent. Empty
    /// when it names none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub effort_levels: Vec<String>,
    /// The level that a launch without one gets, when the agent says so.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_effort: Option<String>,
    /// A launch without a model gets this one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_default: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub native_apis: Vec<Protocol>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommended: Option<Protocol>,
}

/// The native session of a runtime. It never leaves the device.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRef(pub String);

/// What a user says to the agent at one time.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserInput {
    pub text: String,
    /// Absolute paths of PNG, JPEG, GIF or WebP files, each with the extension of its type. They stay
    /// until the session is closed, because an agent can read one after it has taken the input.
    #[serde(with = "pipe::paths")]
    pub images: Vec<PathBuf>,
}

impl From<String> for UserInput {
    fn from(text: String) -> Self {
        Self {
            text,
            images: Vec::new(),
        }
    }
}

impl From<&str> for UserInput {
    fn from(text: &str) -> Self {
        text.to_owned().into()
    }
}

/// A loopback MCP server. The last part of the URL is the capability, so it is redacted in logs. The
/// server also takes it as a bearer token at the URL without that part.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpServer {
    pub name: String,
    pub url: String,
}

impl fmt::Debug for McpServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpServer")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// A provider key on its way into the worker. It must not reach an environment, an argument list,
/// a file or a log.
///
/// Every copy wipes its memory at its end. That does not reach what a library keeps while the key
/// passes through it, such as a parser, a buffered stream or the client of an agent.
#[derive(Clone)]
pub struct ProviderKey(Zeroizing<String>);

impl ProviderKey {
    pub fn new(secret: String) -> Self {
        Self(Zeroizing::new(secret))
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ProviderKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ProviderKey(redacted)")
    }
}

/// Built-in third-party HTTP search tool providers supported by [`WebSearch`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SearchToolProvider {
    Tavily,
    Exa,
    Firecrawl,
    Parallel,
    Perplexity,
    Tinyfish,
    Brave,
    Searxng,
}

impl SearchToolProvider {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Tavily => "tavily",
            Self::Exa => "exa",
            Self::Firecrawl => "firecrawl",
            Self::Parallel => "parallel",
            Self::Perplexity => "perplexity",
            Self::Tinyfish => "tinyfish",
            Self::Brave => "brave",
            Self::Searxng => "searxng",
        }
    }

    pub fn requires_key(self) -> bool {
        !matches!(self, Self::Tinyfish | Self::Searxng)
    }

    pub fn default_endpoint(self) -> Option<&'static str> {
        match self {
            Self::Tavily => Some("https://api.tavily.com/search"),
            Self::Exa => Some("https://api.exa.ai/search"),
            Self::Firecrawl => Some("https://api.firecrawl.dev/v2/search"),
            Self::Parallel => Some("https://api.parallel.ai/v1/search"),
            Self::Perplexity => Some("https://api.perplexity.ai/search"),
            Self::Tinyfish => Some("https://api.search.tinyfish.ai/"),
            Self::Brave => Some("https://api.search.brave.com/res/v1/web/search"),
            Self::Searxng => None,
        }
    }
}

/// Candidate selection order when pooling multiple HTTP search tool targets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SearchPoolStrategy {
    Order,
    Random,
}

/// One HTTP search tool target and its optional endpoint/credential slot override.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SearchToolTarget {
    pub provider: SearchToolProvider,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential: Option<String>,
}

impl SearchToolTarget {
    pub fn credential_slot(&self) -> &str {
        self.credential
            .as_deref()
            .unwrap_or_else(|| self.provider.as_str())
    }
}

/// Single-provider or pooled HTTP search tool configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum SearchToolBackend {
    Single {
        #[serde(flatten)]
        target: SearchToolTarget,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        count: Option<u32>,
    },
    Pool {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        strategy: Option<SearchPoolStrategy>,
        providers: Vec<SearchToolTarget>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        count: Option<u32>,
    },
}

/// Auxiliary API-key model used solely to execute native web search.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SearcherModel {
    pub vendor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<Protocol>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential: Option<String>,
    #[serde(default)]
    pub local: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_calls: Option<u32>,
}

impl SearcherModel {
    pub fn credential_slot(&self) -> &str {
        self.credential.as_deref().unwrap_or("searcher")
    }
}

/// Local Magpie gateway loopback search fallback.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MagpieSearch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_calls: Option<u32>,
}

/// Reserved MCP server name used when exposing the device HTTP search API pool as a read-only
/// tool (`ADR-0024` Channel 3).
pub const BYOK_WEB_SEARCH_SERVER: &str = "byokwebsearch";
/// Tool name exposed by [`BYOK_WEB_SEARCH_SERVER`]. Avoids `web_read` and `web_search` reserved by
/// `pi-runtime`.
pub const BYOK_WEB_SEARCH_TOOL: &str = "byok_web_search";

/// Cost classification of a web search channel (`ADR-0024`, `ADR-0023`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchCostClass {
    IncludedInSubscription,
    MeteredApi,
    SelfHosted,
    #[default]
    Unknown,
}

impl SearchCostClass {
    /// Whether calling this channel can incur charges beyond the user's existing subscription.
    pub fn may_incur_extra_fee(self) -> bool {
        matches!(self, Self::MeteredApi | Self::Unknown)
    }
}

/// Compliant execution channel that answered a web search request (`ADR-0024` §3.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchChannelKind {
    NativeCli,
    DelegatedNative,
    HttpPool,
    ApiSearcher,
    LoopbackGateway,
}

/// Vendor-neutral search capability declared on [`Descriptor`] (`ADR-0024` §3.1).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchCapability {
    pub native_search: bool,
    pub tool_channel: bool,
    pub domain_filter: bool,
    pub time_filter: bool,
    pub verifiable_citations: bool,
    #[serde(default)]
    pub cost_class: SearchCostClass,
}

/// Full search routing and fee-gating policy (`ADR-0024` §3.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchPolicy {
    pub route: SearchRoute,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_searches: Option<u32>,
    /// Whether falling back to potentially metered channels (`HttpPool` / `ApiSearcher`) is allowed.
    #[serde(default)]
    pub allow_extra_fee: bool,
    /// Whether local `oar`-managed ChatGPT native search delegation (Channel 2) is allowed.
    #[serde(default)]
    pub allow_delegated_native: bool,
}

impl From<WebSearch> for SearchPolicy {
    fn from(search: WebSearch) -> Self {
        Self {
            route: search.route,
            max_searches: search.max_searches,
            allow_extra_fee: false,
            allow_delegated_native: false,
        }
    }
}

/// One structured source citation returned by a search channel.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchCitation {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snippet: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
}

/// Source and fee attribution carried by every search result (`ADR-0024` §3.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchProvenance {
    pub channel: SearchChannelKind,
    pub extra_fee_possible: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub degraded_from: Option<SearchChannelKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub degraded_reason: Option<String>,
    #[serde(default)]
    pub citations: Vec<SearchCitation>,
}

/// Validated search query parameters shared across Channel 2 and Channel 3.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SearchQuery {
    pub query: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_domains: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocked_domains: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recency_days: Option<u32>,
}

impl SearchQuery {
    /// Checks query bounds matching `pi-runtime`'s `web_search` schema contract (`pi-runtime#41`).
    pub fn validate(&self) -> Result<(), &'static str> {
        let len = self.query.trim().len();
        if len == 0 || self.query.len() > 10_000 {
            return Err("query must be 1 to 10000 bytes and not blank");
        }
        if self.count.is_some_and(|n| !(1..=20).contains(&n)) {
            return Err("count must be between 1 and 20");
        }
        if self.allowed_domains.len() > 20 || self.blocked_domains.len() > 20 {
            return Err("domain filters must contain at most 20 entries");
        }
        if self
            .allowed_domains
            .iter()
            .chain(&self.blocked_domains)
            .any(|domain| domain.trim().is_empty() || domain.len() > 256)
        {
            return Err("domain filter entries must be non-empty and at most 256 bytes");
        }
        if self
            .recency_days
            .is_some_and(|days| !(1..=3650).contains(&days))
        {
            return Err("recencyDays must be between 1 and 3650");
        }
        Ok(())
    }
}

/// Normalized result returned by a search execution channel.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    pub provenance: SearchProvenance,
}

/// Fallback backend selected when the primary model route lacks native web search.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum SearchFallback {
    Tool(SearchToolBackend),
    Searcher(SearcherModel),
    Magpie(MagpieSearch),
    /// Delegates `web_search` requests back to the host/worker (Channel 2 / gated fallback).
    Host,
}

/// Explicit search routing policy (non-secret; keys travel in [`SearchKeys`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "mode",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum SearchRoute {
    Auto {
        fallback: SearchFallback,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        engine: Option<String>,
    },
    Native {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        engine: Option<String>,
        #[serde(default)]
        read_pages: bool,
    },
    Tool(SearchToolBackend),
    Searcher(SearcherModel),
}

/// Non-secret device web search policy attached to a launch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WebSearch {
    pub route: SearchRoute,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_searches: Option<u32>,
}

impl WebSearch {
    /// Checks whether `slot` matches the runtime credential-slot contract (`^[A-Za-z0-9_-]{1,64}$`).
    pub fn valid_slot(slot: &str) -> bool {
        (1..=64).contains(&slot.len())
            && slot
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    }

    /// Returns deduplicated `(slot, required)` pairs in deterministic order.
    pub fn credential_slots(&self) -> Vec<(String, bool)> {
        let mut slots: BTreeMap<String, bool> = BTreeMap::new();
        let mut add = |slot: &str, required: bool| {
            let entry = slots.entry(slot.to_owned()).or_insert(false);
            *entry |= required;
        };
        let add_tool = |backend: &SearchToolBackend, add: &mut dyn FnMut(&str, bool)| match backend
        {
            SearchToolBackend::Single { target, .. } => {
                add(target.credential_slot(), target.provider.requires_key());
            }
            SearchToolBackend::Pool { providers, .. } => {
                for target in providers {
                    add(target.credential_slot(), target.provider.requires_key());
                }
            }
        };
        match &self.route {
            SearchRoute::Native { .. } => {}
            SearchRoute::Tool(backend)
            | SearchRoute::Auto {
                fallback: SearchFallback::Tool(backend),
                ..
            } => add_tool(backend, &mut add),
            SearchRoute::Searcher(model)
            | SearchRoute::Auto {
                fallback: SearchFallback::Searcher(model),
                ..
            } => add(model.credential_slot(), !model.local),
            SearchRoute::Auto {
                fallback: SearchFallback::Magpie(_) | SearchFallback::Host,
                ..
            } => {}
        }
        slots.into_iter().collect()
    }
}

/// Secret search keys keyed by credential slot. Never serialized into config files or printed in logs.
#[derive(Clone, Default)]
pub struct SearchKeys(BTreeMap<String, Vec<ProviderKey>>);

impl SearchKeys {
    pub fn new(entries: BTreeMap<String, Vec<ProviderKey>>) -> Self {
        Self(entries)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn insert(&mut self, slot: String, keys: Vec<ProviderKey>) -> Option<Vec<ProviderKey>> {
        self.0.insert(slot, keys)
    }

    pub fn get(&self, slot: &str) -> Option<&[ProviderKey]> {
        self.0.get(slot).map(Vec::as_slice)
    }

    pub fn slots(&self) -> impl Iterator<Item = (&str, &[ProviderKey])> {
        self.0
            .iter()
            .map(|(slot, keys)| (slot.as_str(), keys.as_slice()))
    }

    pub fn secrets(&self) -> impl Iterator<Item = &str> {
        self.0
            .values()
            .flatten()
            .map(ProviderKey::expose)
            .filter(|secret| !secret.is_empty())
    }
}

impl fmt::Debug for SearchKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SearchKeys(redacted)")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCall {
    pub name: String,
    pub arguments: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Verdict {
    Allow,
    Deny { reason: String },
}

#[async_trait]
pub trait ToolGate: fmt::Debug + Send + Sync {
    async fn authorize(&self, call: &ToolCall) -> Verdict;
}

/// The longest [`ToolText::Whole`] that a worker sends.
pub const MAX_TOOL_TEXT: usize = 1024 * 1024;

/// What went into a tool or came out of it, in the words of the agent. Only some of it is JSON.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ToolText {
    Whole(String),
    /// The start and the end of a text of `total` bytes.
    Cut {
        head: String,
        tail: String,
        total: usize,
    },
}

impl ToolText {
    /// A driver gives the whole text. The worker calls this after it has taken out the provider key,
    /// because nobody finds a key that is cut in two.
    pub fn bounded(text: String) -> Self {
        if text.len() <= MAX_TOOL_TEXT {
            return Self::Whole(text);
        }
        let half = MAX_TOOL_TEXT / 2;
        Self::Cut {
            head: text[..text.floor_char_boundary(half)].into(),
            tail: text[text.ceil_char_boundary(text.len() - half)..].into(),
            total: text.len(),
        }
    }
}

/// The opaque model ID reported by the service, never the requested model or an alias
/// inferred from configuration. This is an assertion of the endpoint, not hardware proof.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct ResponseModel(String);

impl TryFrom<String> for ResponseModel {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.is_empty()
            || value.len() > 160
            || value
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_control())
        {
            return Err("invalid response model");
        }
        Ok(Self(value))
    }
}

impl ResponseModel {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Event {
    Text {
        delta: String,
    },
    /// Sent when the whole input is known, and at the latest before the end of the call.
    ToolStarted {
        call: String,
        name: String,
        input: Option<ToolText>,
    },
    ToolEnded {
        call: String,
        failed: bool,
        output: Option<ToolText>,
    },
    /// What the requests to the model used since the last event of this kind. `None` is a number that
    /// the agent does not know, which is not the same as zero.
    Usage {
        /// What the model read, as wire v9 counts it for this runtime: Claude Code leaves out the parts
        /// that a cache gave or took, and Codex and pi have them in it. A product adds them up by the
        /// runtime, so every driver brings its numbers into that form.
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
        /// What came from the cache of the service.
        cache_read_tokens: Option<u64>,
        /// What the service put into its cache.
        cache_write_tokens: Option<u64>,
    },
    /// Non-secret rate-limit headers reported alongside a model request (`pi-runtime#42`).
    RateLimits(Box<RateLimits>),
    /// At most once, immediately before a successful end, when one reported model
    /// accounts for the entire turn. Absence means unknown. Never infer it from text,
    /// the requested name, or the final request of a mixed turn.
    ResponseModel(ResponseModel),
    /// Sent exactly once for every accepted prompt.
    TurnEnded(TurnEnd),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TurnEnd {
    Completed,
    Interrupted,
    Failed {
        /// For people. No decision may depend on it.
        message: String,
        evidence: Evidence,
        class: FailureClass,
    },
}

/// Why a turn failed, as far as the agent says it outside of its text. These are the classes that a
/// Host can be told.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FailureClass {
    Auth,
    /// `resets_at` is in the words of the agent, and nobody has checked it.
    Quota {
        resets_at: Option<String>,
        scope: Option<QuotaScope>,
    },
    RateLimited,
    Billing,
    ModelUnavailable,
    InputTooLarge,
    InvalidRequest,
    Overloaded,
    /// The model service failed.
    Provider,
    /// The agent or its worker ended inside the turn.
    RuntimeExited,
    LimitReached,
    OutputSchema,
    /// The agent gave no cause, or one that has no class here.
    Unknown,
}

/// What shares a quota that is used up, as far as the agent says it in a field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum QuotaScope {
    Account,
    Model,
}

/// How a driver knows that a turn failed. Text that a model can write is not proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Evidence {
    Structured,
    Text,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum OpenError {
    #[error("the runtime cannot honor `{0}`")]
    Unsupported(String),
    /// The launch does not name it, or the agent does not have it.
    #[error("the runtime needs `{0}`")]
    Missing(String),
    /// Another try cannot help. The session began with something that this launch does not have, such
    /// as another model or other tools, or there is no such session.
    #[error("the session cannot be resumed: {0}")]
    NotResumable(String),
    #[error("the runtime is not available: {0}")]
    Unavailable(Unavailable),
    #[error("the runtime did not start: {0}")]
    Failed(String),
    /// The start failed, and what it had started may still run.
    #[error(transparent)]
    StillRunning(#[from] StillRunning),
}

/// Why the agent cannot run on this device.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{reason}")]
pub struct Unavailable {
    pub cause: UnavailableCause,
    /// May name a path of the user, so only the cause may leave the device.
    pub reason: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum UnavailableCause {
    NotInstalled,
    /// The system does not start it, or it fails at once.
    NotExecutable,
    TooOld,
    /// It did not answer in time. Another try can help.
    TimedOut,
    /// It gave another answer than the agent does.
    Unrecognized,
}

/// The agent that a launch would start.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Found {
    /// Absolute. It belongs into [`Launch::executable`].
    #[serde(with = "pipe::path")]
    pub executable: PathBuf,
    pub version: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum ControlError {
    #[error("no turn is running")]
    NotRunning,
    #[error("a turn is already running")]
    Busy,
    #[error("the session is closed")]
    Closed,
    /// It cannot steer, or it cannot take this image.
    #[error("the runtime does not support it")]
    Unsupported,
    #[error("the text is too long for the runtime")]
    TooLong,
}

/// At least one process of the session may still run. The workspace must stay locked.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("the runtime is not proven stopped: {0}")]
pub struct StillRunning(pub String);

#[async_trait]
pub trait Runtime: Send + Sync {
    fn descriptor(&self) -> &Descriptor;

    /// Looks for the agent without starting a session or changing anything. Call [`probe`], which
    /// first checks the launch against the descriptor.
    async fn probe(&self, launch: Launch) -> Result<Found, OpenError>;

    /// Starts a session. Call [`open`], which first checks the launch against the descriptor.
    ///
    /// A caller that drops it gets no proof that everything has ended, so the workspace must stay
    /// locked. Limit the time inside, as the client of a worker process does.
    async fn start(&self, launch: Launch) -> Result<Session, OpenError>;

    /// A start that its caller can give up: once `ended` is `true` or its sender is gone, this
    /// returns soon, with the proof of any failed start. A driver may ignore `ended`, because the
    /// device ends its whole worker.
    async fn start_unless(
        &self,
        launch: Launch,
        ended: watch::Receiver<bool>,
    ) -> Result<Session, OpenError> {
        drop(ended);
        self.start(launch).await
    }

    /// Reads the non-secret sign-in state for `launch.env` without starting a session or copying tokens.
    async fn account_status(&self, _launch: Launch) -> Result<AccountStatus, OpenError> {
        Err(OpenError::Unsupported("account_status".into()))
    }

    /// Reads the non-secret quota snapshot for `launch.env` without starting a session or copying tokens.
    async fn account_usage(&self, _launch: Launch) -> Result<AccountUsage, OpenError> {
        Ok(AccountUsage::Unsupported {
            reason: "capability_unavailable".into(),
        })
    }

    /// The models that a [`Launch::model`] can name with the sign-in of `launch.env`, in the order of
    /// the agent and without those that it has turned off. Starts no session.
    async fn models(&self, _launch: Launch) -> Result<Vec<DiscoveredModel>, OpenError> {
        Err(OpenError::Unsupported("models".into()))
    }

    /// Computes the exact first-request body digest and tool definitions without keys, network,
    /// or session persistence (`ADR-0015`).
    async fn prepare(&self, _input: PrepareInput) -> Result<PreparedOutput, OpenError> {
        Err(OpenError::Unsupported("prepare_input".into()))
    }
}

/// No call waits until somebody takes an event, so a caller that does not read can still interrupt
/// and close.
#[async_trait]
pub trait Control: fmt::Debug + Send + Sync {
    fn session_ref(&self) -> SessionRef;
    async fn prompt(&self, input: UserInput) -> Result<(), ControlError>;
    /// `Ok` when the agent has the input for good, which can take until a running tool has ended.
    /// [`ControlError::NotRunning`] also when the turn has ended without it.
    async fn steer(&self, input: UserInput) -> Result<(), ControlError>;
    async fn interrupt(&self) -> Result<(), ControlError>;
    /// `Ok` proves that every process of the session has ended. The call can be repeated.
    async fn close(&self) -> Result<(), StillRunning>;
}

#[derive(Debug)]
pub struct Session {
    pub control: Arc<dyn Control>,
    /// Bounded and ordered. It ends after [`Control::close`], or when the session breaks.
    pub events: mpsc::Receiver<Event>,
}

/// Starts a session, and refuses an option that the runtime would ignore or that it misses.
pub async fn open(runtime: &dyn Runtime, launch: Launch) -> Result<Session, OpenError> {
    let (_never, ended) = watch::channel(false);
    open_unless(runtime, launch, ended).await
}

/// [`open`] with [`Runtime::start_unless`].
pub async fn open_unless(
    runtime: &dyn Runtime,
    launch: Launch,
    ended: watch::Receiver<bool>,
) -> Result<Session, OpenError> {
    check(runtime.descriptor(), &launch)?;
    runtime.start_unless(launch, ended).await
}

/// What [`OpenError::Missing`] names when the user has not let a runtime work without asking, see
/// [`Descriptor::only_without_asking`].
pub const WITHOUT_ASKING: &str = "without_asking";

/// Tells before a session whether `launch` can start, with the refusals of [`open`]. Without
/// [`Launch::executable`] it searches where the user could have installed the agent.
pub async fn probe(runtime: &dyn Runtime, launch: Launch) -> Result<Found, OpenError> {
    check(runtime.descriptor(), &launch)?;
    runtime.probe(launch).await
}

fn check(can: &Descriptor, launch: &Launch) -> Result<(), OpenError> {
    for (requested, supported, option) in [
        (launch.resume.is_some(), can.resume, "resume"),
        (
            !launch.mcp_servers.is_empty(),
            can.mcp_servers,
            "mcp_servers",
        ),
        (launch.tool_gate.is_some(), can.tool_gate, "tool_gate"),
        (
            launch.provider_key.is_some(),
            can.provider_key,
            "provider_key",
        ),
        (launch.effort.is_some(), can.effort, "effort"),
        (
            launch.instructions.is_some(),
            can.instructions,
            "instructions",
        ),
        (launch.file_scope.is_some(), can.file_scope, "file_scope"),
        (launch.read_only, can.read_only, "read_only"),
        (launch.provider.is_some(), can.provider, "provider"),
        (
            launch.model.is_some() && launch.provider.is_some(),
            false,
            "model",
        ),
        (
            launch.subscription,
            can.subscription && launch.provider_key.is_none(),
            "subscription",
        ),
        (launch.images, can.images, "images"),
        (!launch.skills.is_empty(), can.skills, "skills"),
        (
            launch.search.is_some() || !launch.search_keys.is_empty(),
            can.search && launch.tool_gate.is_none(),
            "search",
        ),
        (
            launch.prepared.is_some(),
            can.prepare_input,
            "prepare_input",
        ),
    ] {
        if requested && !supported {
            return Err(OpenError::Unsupported(option.into()));
        }
    }
    if !launch.search_keys.is_empty() && launch.search.is_none() {
        return Err(OpenError::Missing("search".into()));
    }
    if can.provider && launch.provider.is_none() {
        return Err(OpenError::Missing("provider".into()));
    }
    if can.only_without_asking && launch.read_only {
        return Err(OpenError::Unsupported("read_only".into()));
    }
    if can.only_without_asking && !launch.without_asking {
        return Err(OpenError::Missing(WITHOUT_ASKING.into()));
    }
    if launch.file_scope.is_some() && launch.tool_gate.is_none() {
        return Err(OpenError::Missing("tool_gate".into()));
    }
    if let Some(provider) = &launch.provider {
        provider
            .check_temperature()
            .map_err(|why| OpenError::Unsupported(format!("temperature: {why}")))?;
    }
    Ok(())
}
