//! Device-persisted remote MCP server registry, KeyStore secret custody, and URL-bound tool
//! allowlist per ADR-0013.
//!
//! Two non-secret files live under `DeviceRoot`:
//! - `remote-mcp-servers`: server metadata (logical name, canonical URL, auth mode, random KeyStore
//!   slot name). Never stores API keys or bearer tokens.
//! - `remote-mcp-allowlist`: URL-bound tool allowlist keyed by `(canonical_server_url, tool_name)`.
//!   Modified only by device-local operations and user approval callbacks; never exposed to Host
//!   over wire.
//!
//! Secrets live exclusively in [`byok_platform::key_store::KeyStore`] (via [`Secrets`]), bound to
//! the SHA-256 of the server's canonical URL so modifying the index file on disk cannot redirect a
//! stored credential to another server URL.

use super::super::Limits;
use super::super::mcp::validate_server_name;
use super::oauth::{
    OAuthLoginOptions, OAuthOpener, OAuthRuntime, OAuthTokens, build_oauth_http_client,
    execute_browser_login,
};
use super::{RemoteServer, ServerInfoCheck};
use crate::home::DeviceRoot;
use crate::identity::Secrets;
use crate::providers::Place;
use byok_platform::directory::{Directory, FileVersion, ReplaceError};
use byok_platform::key_store::{KeyStoreError, MAX_SECRET_BYTES};
use byok_runtime::OpenError;
use reqwest::header::{HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, btree_map};
use std::fmt;
use std::io::{self, Read as _};
use std::net::IpAddr;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use tokio::task::spawn_blocking;
use url::{Host, Url};
use zeroize::Zeroizing;

const SERVERS_FILE: &str = "remote-mcp-servers";
const ALLOWLIST_FILE: &str = "remote-mcp-allowlist";
const FILE_VERSION: u32 = 1;
const SECRET_ENTRY_VERSION: u32 = 1;
const OAUTH_SECRET_ENTRY_VERSION: u32 = 1;
const MAX_AUTH_HEADER_BYTES: usize = 64;
const MAX_OAUTH_CLIENT_ID_BYTES: usize = 256;
const MAX_OAUTH_SCOPES: usize = 32;
const MAX_OAUTH_SCOPE_BYTES: usize = 128;

/// Headers that must never be overridden by an API-key authentication header.
const FORBIDDEN_AUTH_HEADERS: &[&str] = &[
    "accept",
    "connection",
    "content-length",
    "content-type",
    "host",
    "keep-alive",
    "last-event-id",
    "mcp-protocol-version",
    "mcp-session-id",
    "origin",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// An API key or bearer token for a remote MCP server. Redacted from `Debug` and zeroized on drop.
#[derive(Clone)]
pub struct RemoteSecret(Zeroizing<String>);

impl RemoteSecret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(Zeroizing::new(value.into()))
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for RemoteSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RemoteSecret(..)")
    }
}

/// Authentication method for a remote `streamable-http` MCP server.
///
/// Supports unauthenticated, static API-key / bearer-token, and interactive browser OAuth 2.1
/// (`PKCE S256`) modes. Credentials never live in specs or plaintext files; they are stored
/// exclusively in `KeyStore`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "kebab-case", deny_unknown_fields)]
pub enum RemoteAuth {
    /// No authentication header is sent.
    None,
    /// Sends `Authorization: Bearer <secret>` using the secret stored in `KeyStore`.
    BearerToken,
    /// Sends `<header>: <secret>` (for example `x-api-key`) using the secret stored in `KeyStore`.
    ApiKey {
        /// Validated HTTP header name (never contains the secret value).
        header: String,
    },
    /// Authenticates via interactive browser OAuth 2.1 (`PKCE S256`) using tokens stored
    /// exclusively in `KeyStore` via [`RemoteMcpStore::login_oauth`] and refreshed automatically.
    OAuth {
        /// Optional pre-configured OAuth client ID. When `None`, Dynamic Client Registration
        /// (RFC 7591) is used during [`RemoteMcpStore::login_oauth`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client_id: Option<String>,
        /// Optional explicit OAuth scopes requested during authorization. When empty, uses the
        /// scopes advertised by `WWW-Authenticate` or Protected Resource Metadata.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        scopes: Vec<String>,
    },
}

/// How [`RemoteMcpStore::put_server`] updates the server's secret in `KeyStore`.
#[derive(Clone, Debug)]
pub enum RemoteSecretChange {
    /// Store or replace this API key / bearer token in `KeyStore`.
    Set(RemoteSecret),
    /// Keep the existing secret in `KeyStore`. Only permitted when the canonical server URL has not
    /// changed; a secret never follows a server to a different URL.
    Keep,
    /// Remove any stored secret from `KeyStore`.
    Clear,
}

/// Specification for one remote `streamable-http` MCP server.
#[derive(Clone)]
pub struct RemoteSpec {
    /// MCP server name exposed to the agent (`mcp__<name>__<tool>`).
    pub name: String,
    /// Remote `streamable-http` endpoint URL (`https://...`, or `http://` on loopback only).
    pub url: String,
    /// Authentication mode. Secrets live exclusively in `KeyStore`.
    pub auth: RemoteAuth,
    /// Fixed headers declared by an external spec (for example a plugin `mcp.json`). Any non-empty
    /// map is rejected per ADR-0013 #7 so plaintext specs never carry credentials.
    pub headers: BTreeMap<String, String>,
}

/// Omits `headers` contents and unvalidated URLs because callers may pass specs containing secrets.
impl fmt::Debug for RemoteSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let safe_url = canonicalize_url(&self.url)
            .ok()
            .map(String::from)
            .unwrap_or_else(|| "<redacted-invalid-url>".into());
        f.debug_struct("RemoteSpec")
            .field("name", &self.name)
            .field("url", &safe_url)
            .field("auth", &self.auth)
            .field("has_fixed_headers", &!self.headers.is_empty())
            .finish_non_exhaustive()
    }
}

/// Non-secret summary of a remote MCP server registered in [`RemoteMcpStore`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteServerRecord {
    pub id: String,
    pub name: String,
    /// Canonicalized remote URL (`https://...`, or `http://` on loopback).
    pub url: String,
    pub auth: RemoteAuth,
    pub has_secret: bool,
}

/// One device-persisted ADR-0013 allowlist entry, bound to `(canonical_server_url, tool)`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct AllowlistEntry {
    pub server_url: String,
    pub tool: String,
}

/// Errors from remote MCP configuration, storage, allowlist, or transport.
///
/// No variant holds a secret, fixed header value, or unvalidated URL containing credentials.
#[derive(Debug, thiserror::Error)]
pub enum RemoteError {
    #[error("remote MCP server rejected by the configured server identity check")]
    ServerRejected,
    #[error("invalid remote MCP server id")]
    InvalidId,
    #[error("{0}")]
    InvalidServerName(String),
    #[error("invalid remote MCP tool name")]
    InvalidToolName,
    #[error("the remote MCP server URL {0}")]
    InvalidUrl(&'static str),
    #[error("the remote MCP auth header {0}")]
    InvalidAuthHeader(&'static str),
    #[error("remote MCP server specs with fixed headers are not permitted")]
    FixedHeaders,
    #[error("the remote MCP secret {0}")]
    InvalidSecret(&'static str),
    #[error("a secret cannot be stored for an unauthenticated remote MCP server")]
    UnexpectedSecret,
    #[error("the remote MCP server is new or changed URL, so its previous secret cannot be kept")]
    NothingToKeep,
    #[error("no API key or bearer token is stored in the key store for remote MCP server `{0}`")]
    MissingSecret(String),
    #[error("remote MCP server `{0}` is not registered on this device")]
    UnknownServer(String),
    #[error("the key store entry for remote MCP server `{0}` is invalid or bound to another URL")]
    InvalidKeyStoreEntry(String),
    #[error("the remote MCP secret exceeds the {MAX_SECRET_BYTES}-byte key store limit")]
    TooLong,
    #[error("the device root file `{0}`: {1}")]
    Storage(&'static str, #[source] io::Error),
    #[error("the system gives no random numbers")]
    Random,
    #[error(transparent)]
    KeyStore(#[from] KeyStoreError),
    #[error("remote MCP OAuth failed: {0}")]
    OAuth(String),
    #[error("{0}")]
    Transport(String),
    #[error("{0}")]
    Protocol(String),
}

impl RemoteError {
    pub(crate) fn is_retryable(&self) -> bool {
        matches!(self, Self::Transport(_))
    }
}

impl From<RemoteError> for OpenError {
    fn from(error: RemoteError) -> Self {
        OpenError::Failed(error.to_string())
    }
}

/// Device-local registry of remote `streamable-http` MCP servers, their KeyStore-backed credentials,
/// and the URL-bound ADR-0013 tool allowlist.
#[derive(Clone)]
pub struct RemoteMcpStore(StoreHandle);

#[derive(Clone)]
struct StoreHandle {
    shared: Arc<StoreInner>,
    check: Option<Arc<ServerInfoCheck>>,
}

#[derive(Default)]
struct LiveRegistry {
    handles: HashMap<String, Vec<Weak<RemoteServer>>>,
    generations: HashMap<String, u64>,
}

impl LiveRegistry {
    fn generation(&self, id: &str) -> u64 {
        self.generations.get(id).copied().unwrap_or(0)
    }

    fn invalidate(&mut self, id: &str) -> Vec<Arc<RemoteServer>> {
        let generation = self.generations.entry(id.to_owned()).or_insert(0);
        *generation = generation.wrapping_add(1);
        self.handles
            .remove(id)
            .into_iter()
            .flatten()
            .filter_map(|weak| weak.upgrade())
            .collect()
    }
}

struct StoreInner {
    directory: Mutex<Directory>,
    secrets: Box<dyn Secrets>,
    live: Mutex<LiveRegistry>,
    refresh_locks: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    /// Keeps the device root lock alive alongside `Homes` / `Providers` / `Identity`.
    _lock: DeviceRoot,
}

impl fmt::Debug for RemoteMcpStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteMcpStore").finish_non_exhaustive()
    }
}

impl RemoteMcpStore {
    /// Opens the remote MCP registry and allowlist store inside `root`, storing API keys and bearer
    /// tokens exclusively in `secrets`.
    pub fn open(root: &DeviceRoot, secrets: Box<dyn Secrets>) -> Result<Self, RemoteError> {
        let directory = Directory::open(root.path())
            .map_err(|error| RemoteError::Storage(SERVERS_FILE, error))?;
        Ok(Self(StoreHandle {
            shared: Arc::new(StoreInner {
                directory: Mutex::new(directory),
                secrets,
                live: Mutex::default(),
                refresh_locks: Mutex::default(),
                _lock: root.share(),
            }),
            check: None,
        }))
    }

    /// Checks the actual `initialize` response on every connection made through this handle
    /// and its subsequent clones. The callback sees `serverInfo.name` or `None` for a missing
    /// or non-string name. Returning false rejects the session before tool discovery.
    #[must_use]
    pub fn with_server_info_check(
        mut self,
        check: impl Fn(Option<&str>) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.0.check = Some(Arc::new(check));
        self
    }

    /// Registers or updates a remote `streamable-http` MCP server.
    ///
    /// Rejects non-empty fixed `headers` (ADR-0013 #7), invalid URLs, and invalid auth headers.
    /// Stores credentials exclusively in `KeyStore` bound to the canonical URL's SHA-256.
    /// When an existing server's canonical URL changes, any active connections for that server are
    /// marked disconnected and allowlist entries solely associated with the old URL are pruned.
    pub fn put_server(
        &self,
        id: &str,
        spec: RemoteSpec,
        secret: RemoteSecretChange,
    ) -> Result<RemoteServerRecord, RemoteError> {
        validate_id(id)?;
        let validated = validate_spec(&spec)?;
        let directory = self.directory();
        let (mut index, seen) = ServersIndex::read(&directory)?;
        let previous = index.servers.get(id).cloned();
        let old_url = previous.as_ref().map(|entry| entry.url.clone());
        let same_url = old_url.as_deref() == Some(validated.url.as_str());
        let auth_changed = previous
            .as_ref()
            .is_some_and(|entry| entry.auth != validated.auth);

        let mut old_slot = previous
            .as_ref()
            .and_then(|entry| entry.secret_slot.clone());
        let mut next_slot: Option<SecretSlot> = None;
        let mut pending_write: Option<(String, Zeroizing<Vec<u8>>)> = None;
        let mut delete_old_slot: Option<SecretSlot> = None;
        let mut has_secret = false;

        let previous_was_oauth = previous
            .as_ref()
            .is_some_and(|entry| matches!(entry.auth, RemoteAuth::OAuth { .. }));

        match (&validated.auth, secret) {
            (RemoteAuth::None, RemoteSecretChange::Set(_)) => {
                return Err(RemoteError::UnexpectedSecret);
            }
            (RemoteAuth::None, RemoteSecretChange::Keep | RemoteSecretChange::Clear) => {
                delete_old_slot = old_slot.take();
            }
            (
                RemoteAuth::BearerToken | RemoteAuth::ApiKey { .. },
                RemoteSecretChange::Set(secret),
            ) => {
                validate_secret(&validated.auth, &secret)?;
                let encoded = SecretEntry::encode(&validated.url, &secret)?;
                // Never reuse an OAuth SecretSlot for a static secret so a crash between index and
                // KeyStore writes cannot leave an OAuthSecretEntry under BearerToken/ApiKey.
                let mut slot = if same_url && !previous_was_oauth {
                    match old_slot.take() {
                        Some(slot) => slot,
                        None => SecretSlot::new()?,
                    }
                } else {
                    delete_old_slot = old_slot.take();
                    SecretSlot::new()?
                };
                slot.stores.insert(self.place());
                let key_name = slot.key_name();
                next_slot = Some(slot);
                pending_write = Some((key_name, encoded));
                has_secret = true;
            }
            (RemoteAuth::BearerToken | RemoteAuth::ApiKey { .. }, RemoteSecretChange::Keep) => {
                if !same_url || previous_was_oauth {
                    return Err(RemoteError::NothingToKeep);
                }
                let Some(slot) = old_slot.take() else {
                    return Err(RemoteError::NothingToKeep);
                };
                let existing = self.read_secret_for(id, &validated.url, &slot)?;
                let Some(existing) = existing else {
                    return Err(RemoteError::NothingToKeep);
                };
                validate_secret(&validated.auth, &existing)?;
                next_slot = Some(slot);
                has_secret = true;
            }
            (RemoteAuth::BearerToken | RemoteAuth::ApiKey { .. }, RemoteSecretChange::Clear) => {
                delete_old_slot = old_slot.take();
            }
            (RemoteAuth::OAuth { .. }, RemoteSecretChange::Set(_)) => {
                return Err(RemoteError::UnexpectedSecret);
            }
            (RemoteAuth::OAuth { .. }, RemoteSecretChange::Keep) => {
                if !same_url || auth_changed {
                    return Err(RemoteError::NothingToKeep);
                }
                let Some(slot) = old_slot.take() else {
                    return Err(RemoteError::NothingToKeep);
                };
                let existing =
                    self.read_oauth_tokens_for(id, &validated.url, &validated.auth, &slot)?;
                if existing.is_none() {
                    return Err(RemoteError::NothingToKeep);
                }
                next_slot = Some(slot);
                has_secret = true;
            }
            (RemoteAuth::OAuth { .. }, RemoteSecretChange::Clear) => {
                delete_old_slot = old_slot.take();
            }
        }

        let mut disconnected = false;
        let secret_or_auth_changed =
            auth_changed || delete_old_slot.is_some() || pending_write.is_some();
        if previous.is_some() && (!same_url || secret_or_auth_changed) {
            self.mark_live_disconnected(id, "remote MCP server configuration changed");
            disconnected = true;
        }

        if let Some(mut slot) = delete_old_slot {
            self.0.shared.secrets.delete(&slot.key_name())?;
            slot.stores.remove(&self.place());
            if !slot.stores.is_empty() {
                index.retired_slots.push(slot);
            }
        }
        let _ = self.purge_retired_slots(&mut index)?;

        let stored = StoredServer {
            name: validated.name.clone(),
            url: validated.url.as_str().to_owned(),
            auth: validated.auth.clone(),
            secret_slot: next_slot,
        };
        index.servers.insert(id.to_owned(), stored);
        // Crash-safe order (same as `Providers::put`): persist index before writing secret so a
        // crash in between never orphans an unreachable secret in KeyStore.
        index.write(&directory, seen)?;

        if let Some(old_url) = old_url
            && old_url != validated.url.as_str()
        {
            let still_used = index.servers.values().any(|entry| entry.url == old_url);
            if !still_used {
                let (mut allowlist, allow_seen) = AllowlistFile::read(&directory)?;
                if allowlist.entries.remove(&old_url).is_some() {
                    allowlist.write(&directory, allow_seen)?;
                }
            }
            if !disconnected {
                self.mark_live_disconnected(id, "remote MCP server configuration changed");
            }
        }

        if let Some((key_name, encoded)) = pending_write {
            self.0.shared.secrets.write(&key_name, &encoded)?;
        }

        Ok(RemoteServerRecord {
            id: id.to_owned(),
            name: validated.name,
            url: validated.url.into(),
            auth: validated.auth,
            has_secret,
        })
    }

    /// Returns the non-secret summary of one registered remote MCP server, if present.
    pub fn get_server(&self, id: &str) -> Result<Option<RemoteServerRecord>, RemoteError> {
        validate_id(id)?;
        let directory = self.directory();
        let (index, _) = ServersIndex::read(&directory)?;
        let Some(entry) = index.servers.get(id) else {
            return Ok(None);
        };
        self.record_of(id, entry).map(Some)
    }

    /// Checks whether a remote MCP server is registered without querying `KeyStore`.
    pub(crate) fn has_server(&self, id: &str) -> Result<bool, RemoteError> {
        validate_id(id)?;
        let directory = self.directory();
        let (index, _) = ServersIndex::read(&directory)?;
        Ok(index.servers.contains_key(id))
    }

    /// Lists `(id, name, canonical_url)` for all registered servers without querying `KeyStore`.
    pub(crate) fn server_identities(&self) -> Result<Vec<(String, String, String)>, RemoteError> {
        let directory = self.directory();
        let (index, _) = ServersIndex::read(&directory)?;
        Ok(index
            .servers
            .into_iter()
            .map(|(id, entry)| (id, entry.name, entry.url))
            .collect())
    }

    /// Returns `(name, canonical_url)` for one registered server without querying `KeyStore`.
    pub(crate) fn get_server_identity(
        &self,
        id: &str,
    ) -> Result<Option<(String, String)>, RemoteError> {
        validate_id(id)?;
        let directory = self.directory();
        let (index, _) = ServersIndex::read(&directory)?;
        Ok(index
            .servers
            .get(id)
            .map(|entry| (entry.name.clone(), entry.url.clone())))
    }

    /// Lists all registered remote MCP servers in deterministic ID order without exposing secrets.
    pub fn list_servers(&self) -> Result<Vec<RemoteServerRecord>, RemoteError> {
        let directory = self.directory();
        let (index, _) = ServersIndex::read(&directory)?;
        let mut records = Vec::with_capacity(index.servers.len());
        for (id, entry) in &index.servers {
            records.push(self.record_of(id, entry)?);
        }
        Ok(records)
    }

    /// Removes a registered remote MCP server, disconnecting any active sessions, deleting its
    /// secret from `KeyStore`, and clearing its URL-bound allowlist entries (ADR-0013 #6).
    pub fn remove_server(&self, id: &str) -> Result<bool, RemoteError> {
        validate_id(id)?;
        let directory = self.directory();
        let (mut index, seen) = ServersIndex::read(&directory)?;
        let purged = self.purge_retired_slots(&mut index)?;
        let Some(entry) = index.servers.remove(id) else {
            if purged {
                index.write(&directory, seen)?;
            }
            return Ok(false);
        };
        self.mark_live_disconnected(id, "remote MCP server was removed");

        // Crash-safe order (same as `Providers::remove`): delete secret from KeyStore first so a
        // crash in between never leaves an unreachable secret behind.
        if let Some(mut slot) = entry.secret_slot {
            self.0.shared.secrets.delete(&slot.key_name())?;
            slot.stores.remove(&self.place());
            if !slot.stores.is_empty() {
                index.retired_slots.push(slot);
            }
        }

        let url_still_used = index.servers.values().any(|other| other.url == entry.url);
        if !url_still_used {
            let (mut allowlist, allow_seen) = AllowlistFile::read(&directory)?;
            if allowlist.entries.remove(&entry.url).is_some() {
                allowlist.write(&directory, allow_seen)?;
            }
        }
        index.write(&directory, seen)?;
        Ok(true)
    }

    fn purge_retired_slots(&self, index: &mut ServersIndex) -> Result<bool, RemoteError> {
        let place = self.place();
        let mut changed = false;
        let mut kept = Vec::with_capacity(index.retired_slots.len());
        for mut slot in std::mem::take(&mut index.retired_slots) {
            if slot.stores.contains(&place) {
                self.0.shared.secrets.delete(&slot.key_name())?;
                slot.stores.remove(&place);
                changed = true;
            }
            if !slot.stores.is_empty() {
                kept.push(slot);
            }
        }
        index.retired_slots = kept;
        Ok(changed)
    }

    /// Performs interactive browser OAuth 2.1 (`PKCE S256`) login for a server registered with
    /// [`RemoteAuth::OAuth`], discovering RFC 9728 / RFC 8414 metadata, optionally running RFC 7591
    /// Dynamic Client Registration, listening on `http://127.0.0.1:<ephemeral>/callback`, and
    /// persisting the resulting tokens exclusively in `KeyStore` bound to the canonical URL.
    pub async fn login_oauth(
        &self,
        id: &str,
        options: OAuthLoginOptions,
        opener: &dyn OAuthOpener,
    ) -> Result<RemoteServerRecord, RemoteError> {
        let store = self.clone();
        let owned_id = id.to_owned();
        let (canonical_url, auth) = spawn_blocking(move || store.prepare_oauth_login(&owned_id))
            .await
            .map_err(|error| {
                RemoteError::Transport(format!("OAuth prepare task failed: {error}"))
            })??;

        let tokens = execute_browser_login(id, &canonical_url, &auth, &options, opener).await?;

        let store = self.clone();
        let owned_id = id.to_owned();
        spawn_blocking(move || store.commit_oauth_login(&owned_id, &canonical_url, &auth, &tokens))
            .await
            .map_err(|error| RemoteError::Transport(format!("OAuth commit task failed: {error}")))?
    }

    /// Connects to a registered remote `streamable-http` MCP server using its stored metadata and
    /// KeyStore-held credential, completing `initialize` and `tools/list`.
    pub async fn connect(
        &self,
        id: &str,
        limits: Limits,
    ) -> Result<Arc<RemoteServer>, RemoteError> {
        let store = self.clone();
        let owned_id = id.to_owned();
        let loaded = spawn_blocking(move || store.load_for_connect(&owned_id))
            .await
            .map_err(|error| RemoteError::Transport(format!("load task failed: {error}")))??;
        let (server, generation) = match loaded {
            LoadedConnect::Static {
                spec,
                secret,
                generation,
            } => (
                RemoteServer::connect_static(spec, secret, limits, self.0.check.as_deref()).await?,
                generation,
            ),
            LoadedConnect::OAuth {
                spec,
                canonical_url,
                tokens,
                generation,
            } => {
                let client = build_oauth_http_client(is_loopback_url(&canonical_url))?;
                let oauth = Arc::new(OAuthRuntime::new(
                    self.clone(),
                    id.to_owned(),
                    canonical_url,
                    generation,
                    client,
                    *tokens,
                ));
                (
                    RemoteServer::connect_oauth(spec, oauth, limits, self.0.check.as_deref())
                        .await?,
                    generation,
                )
            }
        };
        let stale = {
            let mut live = lock(&self.0.shared.live);
            if live.generation(id) != generation {
                true
            } else {
                let handles = live.handles.entry(id.to_owned()).or_default();
                handles.retain(|weak| weak.strong_count() > 0);
                handles.push(Arc::downgrade(&server));
                false
            }
        };
        if stale {
            server.close().await;
            return Err(RemoteError::Transport(format!(
                "remote MCP server `{id}` was modified or disconnected during connect"
            )));
        }
        Ok(server)
    }

    /// Disconnects all active [`RemoteServer`] connections opened for `id`, terminating in-flight
    /// calls, rejecting future calls, and sending best-effort HTTP `DELETE` for active MCP sessions.
    pub async fn disconnect(&self, id: &str) {
        let active = lock(&self.0.shared.live).invalidate(id);
        for server in active {
            server.close().await;
        }
    }

    /// Returns whether `(canonical_server_url, tool)` is currently on the device allowlist.
    pub fn is_allowed(&self, server_url: &str, tool: &str) -> Result<bool, RemoteError> {
        let canonical = canonicalize_url(server_url)?;
        validate_tool_name(tool)?;
        let directory = self.directory();
        let (allowlist, _) = AllowlistFile::read(&directory)?;
        Ok(allowlist
            .entries
            .get(canonical.as_str())
            .is_some_and(|tools| tools.contains(tool)))
    }

    /// Persists `(canonical_server_url, tool)` to the device allowlist atomically.
    pub fn allow(&self, server_url: &str, tool: &str) -> Result<(), RemoteError> {
        let canonical = canonicalize_url(server_url)?;
        validate_tool_name(tool)?;
        let directory = self.directory();
        let (mut allowlist, seen) = AllowlistFile::read(&directory)?;
        let inserted = allowlist
            .entries
            .entry(canonical.into())
            .or_default()
            .insert(tool.to_owned());
        if inserted {
            allowlist.write(&directory, seen)?;
        }
        Ok(())
    }

    /// Atomically persists `(server.url(), tool)` only if `server` has not been disconnected while
    /// holding `directory`, preventing `AlwaysAllow` from resurrecting allowlist entries after a
    /// concurrent `remove_server` or URL-changing `put_server`.
    pub(super) fn allow_if_open(
        &self,
        server: &RemoteServer,
        tool: &str,
    ) -> Result<Result<(), String>, RemoteError> {
        let canonical = canonicalize_url(server.url())?;
        validate_tool_name(tool)?;
        let directory = self.directory();
        if let Some(reason) = server.closed_reason() {
            return Ok(Err(reason));
        }
        let (mut allowlist, seen) = AllowlistFile::read(&directory)?;
        let inserted = allowlist
            .entries
            .entry(canonical.into())
            .or_default()
            .insert(tool.to_owned());
        if inserted {
            allowlist.write(&directory, seen)?;
        }
        Ok(Ok(()))
    }

    /// Removes one `(canonical_server_url, tool)` entry from the device allowlist.
    pub fn revoke(&self, server_url: &str, tool: &str) -> Result<bool, RemoteError> {
        let canonical = canonicalize_url(server_url)?;
        validate_tool_name(tool)?;
        let directory = self.directory();
        let (mut allowlist, seen) = AllowlistFile::read(&directory)?;
        let removed = match allowlist.entries.entry(canonical.into()) {
            btree_map::Entry::Occupied(mut entry) => {
                let existed = entry.get_mut().remove(tool);
                if entry.get().is_empty() {
                    entry.remove();
                }
                existed
            }
            btree_map::Entry::Vacant(_) => false,
        };
        if removed {
            allowlist.write(&directory, seen)?;
        }
        Ok(removed)
    }

    /// Removes all allowlist entries associated with `server_url`.
    pub fn revoke_url(&self, server_url: &str) -> Result<bool, RemoteError> {
        let canonical = canonicalize_url(server_url)?;
        let directory = self.directory();
        let (mut allowlist, seen) = AllowlistFile::read(&directory)?;
        let removed = allowlist.entries.remove(canonical.as_str()).is_some();
        if removed {
            allowlist.write(&directory, seen)?;
        }
        Ok(removed)
    }

    /// Lists all device-persisted allowlist entries in deterministic `(server_url, tool)` order.
    pub fn list_allowlist(&self) -> Result<Vec<AllowlistEntry>, RemoteError> {
        let directory = self.directory();
        let (allowlist, _) = AllowlistFile::read(&directory)?;
        let mut entries = Vec::new();
        for (server_url, tools) in allowlist.entries {
            for tool in tools {
                entries.push(AllowlistEntry {
                    server_url: server_url.clone(),
                    tool,
                });
            }
        }
        Ok(entries)
    }

    pub(super) fn oauth_refresh_lock(&self, id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = lock(&self.0.shared.refresh_locks);
        locks.retain(|_, weak| weak.strong_count() > 0);
        if let Some(existing) = locks.get(id).and_then(Weak::upgrade) {
            return existing;
        }
        let created = Arc::new(tokio::sync::Mutex::new(()));
        locks.insert(id.to_owned(), Arc::downgrade(&created));
        created
    }

    fn prepare_oauth_login(&self, id: &str) -> Result<(Url, RemoteAuth), RemoteError> {
        validate_id(id)?;
        let directory = self.directory();
        let (index, _) = ServersIndex::read(&directory)?;
        let entry = index
            .servers
            .get(id)
            .ok_or_else(|| RemoteError::UnknownServer(id.to_owned()))?;
        if !matches!(entry.auth, RemoteAuth::OAuth { .. }) {
            return Err(RemoteError::OAuth(format!(
                "remote MCP server `{id}` is not configured for OAuth authentication"
            )));
        }
        let canonical = canonicalize_url(&entry.url)?;
        let auth = validate_auth(&entry.auth)?;
        Ok((canonical, auth))
    }

    fn commit_oauth_login(
        &self,
        id: &str,
        expected_url: &Url,
        expected_auth: &RemoteAuth,
        tokens: &OAuthTokens,
    ) -> Result<RemoteServerRecord, RemoteError> {
        let encoded = OAuthSecretEntry::encode(expected_url, tokens)?;
        let directory = self.directory();
        let (mut index, seen) = ServersIndex::read(&directory)?;
        let Some(existing) = index.servers.get(id).cloned() else {
            return Err(RemoteError::UnknownServer(id.to_owned()));
        };
        if existing.url != expected_url.as_str() || &existing.auth != expected_auth {
            return Err(RemoteError::OAuth(format!(
                "remote MCP server `{id}` configuration changed during OAuth login"
            )));
        }
        let _ = self.purge_retired_slots(&mut index)?;
        let mut slot = match existing.secret_slot {
            Some(slot) => slot,
            None => SecretSlot::new()?,
        };
        slot.stores.insert(self.place());
        let key_name = slot.key_name();
        let name = existing.name.clone();
        let auth = existing.auth.clone();
        index.servers.insert(
            id.to_owned(),
            StoredServer {
                name: existing.name,
                url: existing.url,
                auth: existing.auth,
                secret_slot: Some(slot),
            },
        );
        // Crash-safe order (same as `put_server`): invalidate live handles and persist index
        // before writing KeyStore entry so an in-flight refresh cannot race and overwrite it.
        self.mark_live_disconnected(id, "remote MCP OAuth credentials updated");
        index.write(&directory, seen)?;
        self.0.shared.secrets.write(&key_name, &encoded)?;

        Ok(RemoteServerRecord {
            id: id.to_owned(),
            name,
            url: expected_url.as_str().to_owned(),
            auth,
            has_secret: true,
        })
    }

    pub(super) fn load_oauth_tokens_checked(
        &self,
        id: &str,
        expected_generation: u64,
        expected_url: &Url,
    ) -> Result<OAuthTokens, RemoteError> {
        validate_id(id)?;
        let directory = self.directory();
        if lock(&self.0.shared.live).generation(id) != expected_generation {
            return Err(RemoteError::OAuth(format!(
                "remote MCP server `{id}` was modified or disconnected"
            )));
        }
        let (index, _) = ServersIndex::read(&directory)?;
        let entry = index
            .servers
            .get(id)
            .ok_or_else(|| RemoteError::UnknownServer(id.to_owned()))?;
        if entry.url != expected_url.as_str() || !matches!(entry.auth, RemoteAuth::OAuth { .. }) {
            return Err(RemoteError::OAuth(format!(
                "remote MCP server `{id}` configuration changed"
            )));
        }
        let slot = entry
            .secret_slot
            .as_ref()
            .ok_or_else(|| RemoteError::MissingSecret(id.to_owned()))?;
        self.read_oauth_tokens_for(id, expected_url, &entry.auth, slot)?
            .ok_or_else(|| RemoteError::MissingSecret(id.to_owned()))
    }

    pub(super) fn persist_refreshed_oauth(
        &self,
        id: &str,
        expected_generation: u64,
        expected_url: &Url,
        tokens: &OAuthTokens,
    ) -> Result<(), RemoteError> {
        let encoded = OAuthSecretEntry::encode(expected_url, tokens)?;
        let directory = self.directory();
        if lock(&self.0.shared.live).generation(id) != expected_generation {
            return Err(RemoteError::OAuth(format!(
                "remote MCP server `{id}` was modified or disconnected during token refresh"
            )));
        }
        let (mut index, seen) = ServersIndex::read(&directory)?;
        let Some(entry) = index.servers.get_mut(id) else {
            return Err(RemoteError::UnknownServer(id.to_owned()));
        };
        if entry.url != expected_url.as_str() || !matches!(entry.auth, RemoteAuth::OAuth { .. }) {
            return Err(RemoteError::OAuth(format!(
                "remote MCP server `{id}` configuration changed during token refresh"
            )));
        }
        let Some(slot) = entry.secret_slot.as_mut() else {
            return Err(RemoteError::MissingSecret(id.to_owned()));
        };
        let key_name = slot.key_name();
        if slot.stores.insert(self.place()) {
            index.write(&directory, seen)?;
        }
        self.0.shared.secrets.write(&key_name, &encoded)?;
        Ok(())
    }

    fn load_for_connect(&self, id: &str) -> Result<LoadedConnect, RemoteError> {
        validate_id(id)?;
        let directory = self.directory();
        let generation = lock(&self.0.shared.live).generation(id);
        let (index, _) = ServersIndex::read(&directory)?;
        let entry = index
            .servers
            .get(id)
            .ok_or_else(|| RemoteError::UnknownServer(id.to_owned()))?;
        let canonical = canonicalize_url(&entry.url)?;
        match &entry.auth {
            RemoteAuth::None => Ok(LoadedConnect::Static {
                spec: RemoteSpec {
                    name: entry.name.clone(),
                    url: canonical.into(),
                    auth: RemoteAuth::None,
                    headers: BTreeMap::new(),
                },
                secret: None,
                generation,
            }),
            RemoteAuth::BearerToken | RemoteAuth::ApiKey { .. } => {
                let slot = entry
                    .secret_slot
                    .as_ref()
                    .ok_or_else(|| RemoteError::MissingSecret(id.to_owned()))?;
                let secret = self
                    .read_secret_for(id, &canonical, slot)?
                    .ok_or_else(|| RemoteError::MissingSecret(id.to_owned()))?;
                Ok(LoadedConnect::Static {
                    spec: RemoteSpec {
                        name: entry.name.clone(),
                        url: canonical.into(),
                        auth: entry.auth.clone(),
                        headers: BTreeMap::new(),
                    },
                    secret: Some(secret),
                    generation,
                })
            }
            RemoteAuth::OAuth { .. } => {
                let slot = entry
                    .secret_slot
                    .as_ref()
                    .ok_or_else(|| RemoteError::MissingSecret(id.to_owned()))?;
                let tokens = self
                    .read_oauth_tokens_for(id, &canonical, &entry.auth, slot)?
                    .ok_or_else(|| RemoteError::MissingSecret(id.to_owned()))?;
                Ok(LoadedConnect::OAuth {
                    spec: RemoteSpec {
                        name: entry.name.clone(),
                        url: canonical.as_str().to_owned(),
                        auth: entry.auth.clone(),
                        headers: BTreeMap::new(),
                    },
                    canonical_url: canonical,
                    tokens: Box::new(tokens),
                    generation,
                })
            }
        }
    }

    fn record_of(&self, id: &str, entry: &StoredServer) -> Result<RemoteServerRecord, RemoteError> {
        let canonical = canonicalize_url(&entry.url)?;
        let has_secret = match (&entry.auth, &entry.secret_slot) {
            (RemoteAuth::None, _) => false,
            (RemoteAuth::BearerToken | RemoteAuth::ApiKey { .. }, Some(slot)) => {
                self.read_secret_for(id, &canonical, slot)?.is_some()
            }
            (RemoteAuth::OAuth { .. }, Some(slot)) => self
                .read_oauth_tokens_for(id, &canonical, &entry.auth, slot)?
                .is_some(),
            (_, None) => false,
        };
        Ok(RemoteServerRecord {
            id: id.to_owned(),
            name: entry.name.clone(),
            url: canonical.into(),
            auth: entry.auth.clone(),
            has_secret,
        })
    }

    fn read_secret_for(
        &self,
        id: &str,
        canonical_url: &Url,
        slot: &SecretSlot,
    ) -> Result<Option<RemoteSecret>, RemoteError> {
        let Some(bytes) = self
            .0
            .shared
            .secrets
            .read(&slot.key_name())?
            .map(Zeroizing::new)
        else {
            return Ok(None);
        };
        // Never quote KeyStore bytes on parse failure so secrets cannot leak into error strings.
        let entry: SecretEntry = serde_json::from_slice(&bytes)
            .map_err(|_| RemoteError::InvalidKeyStoreEntry(id.to_owned()))?;
        if entry.version != SECRET_ENTRY_VERSION || entry.url_sha256 != url_sha256(canonical_url) {
            return Err(RemoteError::InvalidKeyStoreEntry(id.to_owned()));
        }
        Ok(Some(RemoteSecret(entry.secret)))
    }

    fn read_oauth_tokens_for(
        &self,
        id: &str,
        canonical_url: &Url,
        auth: &RemoteAuth,
        slot: &SecretSlot,
    ) -> Result<Option<OAuthTokens>, RemoteError> {
        let Some(bytes) = self
            .0
            .shared
            .secrets
            .read(&slot.key_name())?
            .map(Zeroizing::new)
        else {
            return Ok(None);
        };
        // Never quote KeyStore bytes on parse failure so secrets cannot leak into error strings.
        let entry: OAuthSecretEntry = serde_json::from_slice(&bytes)
            .map_err(|_| RemoteError::InvalidKeyStoreEntry(id.to_owned()))?;
        if entry.version != OAUTH_SECRET_ENTRY_VERSION
            || entry.url_sha256 != url_sha256(canonical_url)
        {
            return Err(RemoteError::InvalidKeyStoreEntry(id.to_owned()));
        }
        if let RemoteAuth::OAuth {
            client_id: Some(expected_client_id),
            ..
        } = auth
            && entry.client_id != *expected_client_id
        {
            return Err(RemoteError::InvalidKeyStoreEntry(id.to_owned()));
        }
        let tokens = OAuthTokens {
            access_token: entry.access_token,
            refresh_token: entry.refresh_token,
            expires_at: entry.expires_at,
            client_id: entry.client_id,
            client_secret: entry.client_secret,
            token_endpoint: entry.token_endpoint,
            resource: entry.resource,
        };
        tokens
            .validate(canonical_url)
            .map_err(|_| RemoteError::InvalidKeyStoreEntry(id.to_owned()))?;
        Ok(Some(tokens))
    }

    fn mark_live_disconnected(&self, id: &str, reason: &str) {
        let active = lock(&self.0.shared.live).invalidate(id);
        for server in active {
            server.mark_disconnected(reason);
        }
    }

    fn place(&self) -> Place {
        let file = self.0.shared.secrets.file();
        file.map_or(Place::System, |file| Place::File(format!("{file:?}")))
    }

    fn directory(&self) -> MutexGuard<'_, Directory> {
        lock(&self.0.shared.directory)
    }
}

pub(crate) struct ValidatedSpec {
    pub(crate) name: String,
    pub(crate) url: Url,
    pub(crate) is_loopback: bool,
    pub(crate) auth: RemoteAuth,
}

pub(crate) fn validate_spec(spec: &RemoteSpec) -> Result<ValidatedSpec, RemoteError> {
    validate_server_name(&spec.name).map_err(RemoteError::InvalidServerName)?;
    if !spec.headers.is_empty() {
        return Err(RemoteError::FixedHeaders);
    }
    let url = canonicalize_url(&spec.url)?;
    let is_loopback = is_loopback_url(&url);
    let auth = validate_auth(&spec.auth)?;
    Ok(ValidatedSpec {
        name: spec.name.clone(),
        url,
        is_loopback,
        auth,
    })
}

pub(super) fn canonicalize_url(raw: &str) -> Result<Url, RemoteError> {
    let Ok(url) = Url::parse(raw) else {
        return Err(RemoteError::InvalidUrl("is not a valid URL"));
    };
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(RemoteError::InvalidUrl(
            "must not contain a user name, password, query, or fragment",
        ));
    }
    let address = match url.host() {
        Some(Host::Ipv4(address)) => Some(IpAddr::V4(address)),
        Some(Host::Ipv6(address)) => Some(address.to_canonical()),
        Some(Host::Domain(_)) | None => None,
    };
    if url.host().is_none() {
        return Err(RemoteError::InvalidUrl("must have a host"));
    }
    if address.is_some_and(|ip| ip.is_unspecified()) {
        return Err(RemoteError::InvalidUrl(
            "must not be an unspecified IP address",
        ));
    }
    let is_local = is_loopback_url(&url);
    if url.scheme() != "https" && !(url.scheme() == "http" && is_local) {
        return Err(RemoteError::InvalidUrl(
            "must use https, or http on loopback",
        ));
    }
    Ok(url)
}

pub(super) fn is_loopback_url(url: &Url) -> bool {
    match url.host() {
        Some(Host::Domain(name)) => name.eq_ignore_ascii_case("localhost"),
        Some(Host::Ipv4(address)) => address.is_loopback(),
        Some(Host::Ipv6(address)) => address.to_canonical().is_loopback(),
        None => false,
    }
}

pub(super) fn validate_auth(auth: &RemoteAuth) -> Result<RemoteAuth, RemoteError> {
    match auth {
        RemoteAuth::None => Ok(RemoteAuth::None),
        RemoteAuth::BearerToken => Ok(RemoteAuth::BearerToken),
        RemoteAuth::ApiKey { header } => {
            if header.is_empty() || header.len() > MAX_AUTH_HEADER_BYTES {
                return Err(RemoteError::InvalidAuthHeader("has an invalid length"));
            }
            let lower = header.to_ascii_lowercase();
            let Ok(_) = HeaderName::from_bytes(lower.as_bytes()) else {
                return Err(RemoteError::InvalidAuthHeader(
                    "is not a valid HTTP header name",
                ));
            };
            if FORBIDDEN_AUTH_HEADERS.contains(&lower.as_str()) {
                return Err(RemoteError::InvalidAuthHeader(
                    "is reserved and not allowed",
                ));
            }
            Ok(RemoteAuth::ApiKey { header: lower })
        }
        RemoteAuth::OAuth { client_id, scopes } => {
            if let Some(cid) = client_id
                && (cid.is_empty()
                    || cid.len() > MAX_OAUTH_CLIENT_ID_BYTES
                    || cid.chars().any(char::is_control))
            {
                return Err(RemoteError::OAuth("OAuth client_id is invalid".into()));
            }
            if scopes.len() > MAX_OAUTH_SCOPES {
                return Err(RemoteError::OAuth(format!(
                    "OAuth scopes exceed maximum of {MAX_OAUTH_SCOPES} entries"
                )));
            }
            for scope in scopes {
                validate_scope_token(scope)?;
            }
            Ok(RemoteAuth::OAuth {
                client_id: client_id.clone(),
                scopes: scopes.clone(),
            })
        }
    }
}

pub(super) fn validate_scope_token(scope: &str) -> Result<(), RemoteError> {
    if scope.is_empty() || scope.len() > MAX_OAUTH_SCOPE_BYTES {
        return Err(RemoteError::OAuth(
            "OAuth scope token has invalid length".into(),
        ));
    }
    // RFC 6749 §3.3 scope-token: %x21 / %x23-5B / %x5D-7E (printable ASCII excluding space, ", \).
    if !scope
        .bytes()
        .all(|b| b == 0x21 || (0x23..=0x5B).contains(&b) || (0x5D..=0x7E).contains(&b))
    {
        return Err(RemoteError::OAuth(
            "OAuth scope token contains invalid characters".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_secret(
    auth: &RemoteAuth,
    secret: &RemoteSecret,
) -> Result<(HeaderName, HeaderValue), RemoteError> {
    let raw = secret.expose();
    if raw.is_empty() || raw.contains(['\0', '\r', '\n']) {
        return Err(RemoteError::InvalidSecret(
            "must be non-empty and contain no NUL or line breaks",
        ));
    }
    if raw.len() > MAX_SECRET_BYTES {
        return Err(RemoteError::TooLong);
    }
    match auth {
        RemoteAuth::None | RemoteAuth::OAuth { .. } => Err(RemoteError::UnexpectedSecret),
        RemoteAuth::BearerToken => {
            let value = Zeroizing::new(format!("Bearer {raw}"));
            let mut header_value = HeaderValue::from_str(&value)
                .map_err(|_| RemoteError::InvalidSecret("contains invalid HTTP header bytes"))?;
            header_value.set_sensitive(true);
            Ok((reqwest::header::AUTHORIZATION, header_value))
        }
        RemoteAuth::ApiKey { header } => {
            let name = HeaderName::from_bytes(header.as_bytes())
                .map_err(|_| RemoteError::InvalidAuthHeader("is not a valid HTTP header name"))?;
            let mut header_value = HeaderValue::from_str(raw)
                .map_err(|_| RemoteError::InvalidSecret("contains invalid HTTP header bytes"))?;
            header_value.set_sensitive(true);
            Ok((name, header_value))
        }
    }
}

fn validate_id(id: &str) -> Result<(), RemoteError> {
    if id.is_empty() || id.len() > 128 || id.chars().any(char::is_control) {
        return Err(RemoteError::InvalidId);
    }
    Ok(())
}

fn validate_tool_name(tool: &str) -> Result<(), RemoteError> {
    let is_plain = |byte: u8| byte.is_ascii_alphanumeric() || b"_-".contains(&byte);
    if tool.is_empty() || tool.len() > 64 || !tool.bytes().all(is_plain) {
        return Err(RemoteError::InvalidToolName);
    }
    Ok(())
}

fn url_sha256(url: &Url) -> String {
    base16ct::lower::encode_string(&Sha256::digest(url.as_str().as_bytes()))
}

enum LoadedConnect {
    Static {
        spec: RemoteSpec,
        secret: Option<RemoteSecret>,
        generation: u64,
    },
    OAuth {
        spec: RemoteSpec,
        canonical_url: Url,
        tokens: Box<OAuthTokens>,
        generation: u64,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct OAuthSecretEntry {
    version: u32,
    url_sha256: String,
    access_token: Zeroizing<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refresh_token: Option<Zeroizing<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expires_at: Option<u64>,
    client_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    client_secret: Option<Zeroizing<String>>,
    token_endpoint: String,
    resource: String,
}

impl OAuthSecretEntry {
    fn encode(url: &Url, tokens: &OAuthTokens) -> Result<Zeroizing<Vec<u8>>, RemoteError> {
        let entry = Self {
            version: OAUTH_SECRET_ENTRY_VERSION,
            url_sha256: url_sha256(url),
            access_token: tokens.access_token.clone(),
            refresh_token: tokens.refresh_token.clone(),
            expires_at: tokens.expires_at,
            client_id: tokens.client_id.clone(),
            client_secret: tokens.client_secret.clone(),
            token_endpoint: tokens.token_endpoint.clone(),
            resource: tokens.resource.clone(),
        };
        let bytes = Zeroizing::new(
            serde_json::to_vec(&entry).map_err(|_| RemoteError::InvalidSecret("cannot encode"))?,
        );
        if bytes.len() > MAX_SECRET_BYTES {
            return Err(RemoteError::TooLong);
        }
        Ok(bytes)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SecretEntry {
    version: u32,
    url_sha256: String,
    secret: Zeroizing<String>,
}

impl SecretEntry {
    fn encode(url: &Url, secret: &RemoteSecret) -> Result<Zeroizing<Vec<u8>>, RemoteError> {
        let entry = Self {
            version: SECRET_ENTRY_VERSION,
            url_sha256: url_sha256(url),
            secret: secret.0.clone(),
        };
        let bytes = Zeroizing::new(
            serde_json::to_vec(&entry).map_err(|_| RemoteError::InvalidSecret("cannot encode"))?,
        );
        if bytes.len() > MAX_SECRET_BYTES {
            return Err(RemoteError::TooLong);
        }
        Ok(bytes)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ServersIndex {
    version: u32,
    servers: BTreeMap<String, StoredServer>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    retired_slots: Vec<SecretSlot>,
}

impl Default for ServersIndex {
    fn default() -> Self {
        Self {
            version: FILE_VERSION,
            servers: BTreeMap::new(),
            retired_slots: Vec::new(),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StoredServer {
    name: String,
    url: String,
    auth: RemoteAuth,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    secret_slot: Option<SecretSlot>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SecretSlot {
    random: String,
    stores: BTreeSet<Place>,
}

impl SecretSlot {
    fn new() -> Result<Self, RemoteError> {
        let mut random = [0u8; 16];
        getrandom::fill(&mut random).map_err(|_| RemoteError::Random)?;
        Ok(Self {
            random: format!("{:032x}", u128::from_be_bytes(random)),
            stores: BTreeSet::new(),
        })
    }

    fn key_name(&self) -> String {
        format!("byok-remote-mcp-{}", self.random)
    }
}

impl ServersIndex {
    fn read(directory: &Directory) -> Result<(Self, Option<FileVersion>), RemoteError> {
        let read = || -> io::Result<_> {
            let mut file = match directory.open_file(Path::new(SERVERS_FILE)) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    return Ok((Self::default(), None));
                }
                file => file?,
            };
            let seen = FileVersion::of(&file)?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            let parsed: Self = serde_json::from_slice(&bytes)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            if parsed.version != FILE_VERSION {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported {SERVERS_FILE} version {}", parsed.version),
                ));
            }
            Ok((parsed, Some(seen)))
        };
        read().map_err(|error| RemoteError::Storage(SERVERS_FILE, error))
    }

    fn write(&self, directory: &Directory, seen: Option<FileVersion>) -> Result<(), RemoteError> {
        let bytes = serde_json::to_vec(self)
            .map_err(|error| RemoteError::Storage(SERVERS_FILE, io::Error::other(error)))?;
        directory
            .replace_file(Path::new(SERVERS_FILE), &bytes, seen)
            .map_err(|error| match error {
                ReplaceError::Io(error) => RemoteError::Storage(SERVERS_FILE, error),
                ReplaceError::Changed => {
                    RemoteError::Storage(SERVERS_FILE, io::Error::other(error))
                }
            })?;
        directory
            .sync()
            .map_err(|error| RemoteError::Storage(SERVERS_FILE, error))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AllowlistFile {
    version: u32,
    entries: BTreeMap<String, BTreeSet<String>>,
}

impl Default for AllowlistFile {
    fn default() -> Self {
        Self {
            version: FILE_VERSION,
            entries: BTreeMap::new(),
        }
    }
}

impl AllowlistFile {
    fn read(directory: &Directory) -> Result<(Self, Option<FileVersion>), RemoteError> {
        let read = || -> io::Result<_> {
            let mut file = match directory.open_file(Path::new(ALLOWLIST_FILE)) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    return Ok((Self::default(), None));
                }
                file => file?,
            };
            let seen = FileVersion::of(&file)?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            let parsed: Self = serde_json::from_slice(&bytes)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            if parsed.version != FILE_VERSION {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported {ALLOWLIST_FILE} version {}", parsed.version),
                ));
            }
            Ok((parsed, Some(seen)))
        };
        read().map_err(|error| RemoteError::Storage(ALLOWLIST_FILE, error))
    }

    fn write(&self, directory: &Directory, seen: Option<FileVersion>) -> Result<(), RemoteError> {
        let bytes = serde_json::to_vec(self)
            .map_err(|error| RemoteError::Storage(ALLOWLIST_FILE, io::Error::other(error)))?;
        directory
            .replace_file(Path::new(ALLOWLIST_FILE), &bytes, seen)
            .map_err(|error| match error {
                ReplaceError::Io(error) => RemoteError::Storage(ALLOWLIST_FILE, error),
                ReplaceError::Changed => {
                    RemoteError::Storage(ALLOWLIST_FILE, io::Error::other(error))
                }
            })?;
        directory
            .sync()
            .map_err(|error| RemoteError::Storage(ALLOWLIST_FILE, error))
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
