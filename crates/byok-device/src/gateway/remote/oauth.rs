//! Interactive browser OAuth 2.1 (PKCE `S256`) login and automatic token refresh for remote
//! `streamable-http` MCP servers (M4-11 + ADR-0013).
//!
//! Implements MCP Streamable HTTP authorization discovery and token lifecycle:
//! - RFC 9728 Protected Resource Metadata (`WWW-Authenticate` `resource_metadata` or
//!   `/.well-known/oauth-protected-resource`) with explicit RFC 8707 `resource` validation
//! - RFC 8414 Authorization Server Metadata (`/.well-known/oauth-authorization-server`), requiring
//!   `S256` PKCE support
//! - Optional RFC 7591 Dynamic Client Registration when no pre-configured `client_id` is supplied
//! - Ephemeral loopback redirect listener (`http://127.0.0.1:<port>/callback`) with strict CSRF
//!   `state` verification and caller-supplied [`OAuthOpener`]
//! - Single-flight per-server token refresh on expiry or HTTP 401 with atomic `KeyStore` rotation

use super::sse::format_reqwest_error;
use super::store::{
    RemoteAuth, RemoteError, RemoteMcpStore, RemoteSecret, canonicalize_url, is_loopback_url,
    validate_scope_token,
};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use byok_platform::key_store::MAX_SECRET_BYTES;
use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderName, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use reqwest::redirect::Policy;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::convert::Infallible;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::{JoinSet, spawn_blocking};
use tokio::time::{Instant, timeout, timeout_at};
use url::{Host, Url};
use zeroize::Zeroizing;

const DEFAULT_LOGIN_TIMEOUT: Duration = Duration::from_secs(300);
const HTTP_STEP_TIMEOUT: Duration = Duration::from_secs(30);
const CALLBACK_CONN_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_OAUTH_RESPONSE_BYTES: usize = 128 * 1024;
const MAX_CALLBACK_REQUESTS: usize = 32;
const MAX_CONCURRENT_CALLBACK_CONNS: usize = 8;
const MAX_CODE_BYTES: usize = 2048;
const MAX_CLIENT_ID_BYTES: usize = 256;
const MAX_CLIENT_NAME_BYTES: usize = 128;
/// Proactive refresh skew before an access token's `expires_at` timestamp.
const EXPIRY_SKEW_SECS: u64 = 30;
const CALLBACK_PATH: &str = "/callback";
const RESERVED_AUTH_QUERY_PARAMS: &[&str] = &[
    "response_type",
    "client_id",
    "redirect_uri",
    "code_challenge",
    "code_challenge_method",
    "state",
    "resource",
    "scope",
];

/// Authorization request handed to the product UI or browser launcher during
/// [`RemoteMcpStore::login_oauth`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OAuthAuthorizationRequest {
    /// Server ID in [`RemoteMcpStore`].
    pub server_id: String,
    /// Canonical URL of the remote `streamable-http` MCP server.
    pub server_url: String,
    /// Full OAuth 2.1 authorization URL (carrying PKCE `code_challenge`, `state`, `redirect_uri`,
    /// and `resource`) to open in the user's browser.
    pub authorization_url: String,
    /// Loopback redirect URI listening for the OAuth callback (`http://127.0.0.1:<port>/callback`).
    pub redirect_uri: String,
}

/// Product-supplied hook that opens the OAuth authorization URL in a browser (or test driver).
#[async_trait]
pub trait OAuthOpener: Send + Sync {
    async fn open(&self, request: &OAuthAuthorizationRequest) -> Result<(), String>;
}

/// Parameters controlling one interactive [`RemoteMcpStore::login_oauth`] attempt.
#[derive(Clone)]
pub struct OAuthLoginOptions {
    /// Overall deadline for metadata discovery, browser authorization callback, and token exchange.
    pub timeout: Duration,
    /// Human-readable client name sent during RFC 7591 Dynamic Client Registration.
    pub client_name: String,
    /// Optional pre-configured confidential client secret (only permitted when
    /// [`RemoteAuth::OAuth`] specifies a `client_id`). Stored exclusively in `KeyStore`.
    pub client_secret: Option<RemoteSecret>,
}

impl Default for OAuthLoginOptions {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_LOGIN_TIMEOUT,
            client_name: "byok".into(),
            client_secret: None,
        }
    }
}

/// Never prints `client_secret`.
impl fmt::Debug for OAuthLoginOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuthLoginOptions")
            .field("timeout", &self.timeout)
            .field("client_name", &self.client_name)
            .field("has_client_secret", &self.client_secret.is_some())
            .finish()
    }
}

/// Persisted OAuth token bundle held exclusively in `KeyStore` and in-memory while connected.
#[derive(Clone)]
pub(super) struct OAuthTokens {
    pub(super) access_token: Zeroizing<String>,
    pub(super) refresh_token: Option<Zeroizing<String>>,
    pub(super) expires_at: Option<u64>,
    pub(super) client_id: String,
    pub(super) client_secret: Option<Zeroizing<String>>,
    pub(super) token_endpoint: String,
    pub(super) resource: String,
}

impl fmt::Debug for OAuthTokens {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OAuthTokens(..)")
    }
}

impl OAuthTokens {
    pub(super) fn is_expired(&self, now_unix: u64) -> bool {
        self.expires_at.is_some_and(|exp| now_unix >= exp)
    }

    pub(super) fn validate(&self, canonical_server_url: &Url) -> Result<(), RemoteError> {
        validate_bearer_token(&self.access_token)?;
        if let Some(refresh) = &self.refresh_token {
            validate_opaque_token(refresh, "refresh_token")?;
        }
        validate_client_id(&self.client_id)?;
        if let Some(secret) = &self.client_secret {
            validate_client_secret(secret)?;
        }
        let allow_loopback_http = is_loopback_url(canonical_server_url);
        let _ = validate_oauth_endpoint(&self.token_endpoint, allow_loopback_http, false)?;
        let resource = canonicalize_url(&self.resource)?;
        if !resource_matches_server(&resource, canonical_server_url) {
            return Err(RemoteError::OAuth(
                "OAuth token resource does not match server URL".into(),
            ));
        }
        Ok(())
    }
}

/// Live OAuth credential and single-flight refresh state attached to one [`super::RemoteServer`].
pub(super) struct OAuthRuntime {
    store: RemoteMcpStore,
    server_id: String,
    canonical_url: Url,
    generation: u64,
    client: reqwest::Client,
    cached: Mutex<OAuthTokens>,
}

impl fmt::Debug for OAuthRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuthRuntime")
            .field("server_id", &self.server_id)
            .field("url", &self.canonical_url.as_str())
            .finish_non_exhaustive()
    }
}

impl OAuthRuntime {
    pub(super) fn new(
        store: RemoteMcpStore,
        server_id: String,
        canonical_url: Url,
        generation: u64,
        client: reqwest::Client,
        initial: OAuthTokens,
    ) -> Self {
        Self {
            store,
            server_id,
            canonical_url,
            generation,
            client,
            cached: Mutex::new(initial),
        }
    }

    /// Returns a valid `Authorization: Bearer <token>` header along with the token string used,
    /// proactively refreshing if the cached token is expired or within skew.
    pub(super) async fn header_for_request(
        self: &Arc<Self>,
    ) -> Result<((HeaderName, HeaderValue), Zeroizing<String>), RemoteError> {
        let (expired, access_token) = {
            let guard = lock(&self.cached);
            (
                guard.is_expired(now_unix_secs()),
                guard.access_token.clone(),
            )
        };
        if !expired {
            let header = bearer_header(&access_token)?;
            return Ok((header, access_token));
        }
        self.refresh_once(&access_token).await
    }

    /// Returns the currently cached `Authorization` header without performing network I/O
    /// (used for best-effort `DELETE` during shutdown).
    pub(super) fn cached_header(&self) -> Option<(HeaderName, HeaderValue)> {
        let access_token = lock(&self.cached).access_token.clone();
        bearer_header(&access_token).ok()
    }

    /// Serializes token refresh per server ID inside a detached bounded task so cancelling or
    /// timing out one caller mid-refresh never drops a rotated single-use refresh token before it
    /// is persisted to `KeyStore`. Stale writes after `disconnect()` / `remove_server()` / URL
    /// change are still blocked by `persist_refreshed_oauth`'s generation check.
    pub(super) async fn refresh_once(
        self: &Arc<Self>,
        observed_access_token: &str,
    ) -> Result<((HeaderName, HeaderValue), Zeroizing<String>), RemoteError> {
        let runtime = Arc::clone(self);
        let observed = Zeroizing::new(observed_access_token.to_owned());
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let result = runtime.run_serialized_refresh(&observed).await;
            let _ = tx.send(result);
        });
        rx.await.map_err(|_| {
            RemoteError::Transport("OAuth refresh task terminated unexpectedly".into())
        })?
    }

    async fn run_serialized_refresh(
        &self,
        observed_access_token: &str,
    ) -> Result<((HeaderName, HeaderValue), Zeroizing<String>), RemoteError> {
        let refresh_lock = self.store.oauth_refresh_lock(&self.server_id);
        let _guard = refresh_lock.lock().await;

        let store = self.store.clone();
        let server_id = self.server_id.clone();
        let generation = self.generation;
        let canonical_url = self.canonical_url.clone();
        let latest = spawn_blocking(move || {
            store.load_oauth_tokens_checked(&server_id, generation, &canonical_url)
        })
        .await
        .map_err(|error| RemoteError::Transport(format!("OAuth load task failed: {error}")))??;

        // Another concurrent caller already refreshed and persisted a newer non-expired token.
        if latest.access_token.as_str() != observed_access_token
            && !latest.is_expired(now_unix_secs())
        {
            let header = bearer_header(&latest.access_token)?;
            let token = latest.access_token.clone();
            *lock(&self.cached) = latest;
            return Ok((header, token));
        }

        let Some(refresh_token) = latest.refresh_token.as_ref() else {
            return Err(RemoteError::OAuth(
                "OAuth access token expired or was rejected and no refresh token is available"
                    .into(),
            ));
        };

        let allow_loopback_http = is_loopback_url(&self.canonical_url);
        let token_endpoint =
            validate_oauth_endpoint(&latest.token_endpoint, allow_loopback_http, false)?;

        let mut params = vec![
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token.as_str()),
            ("client_id", latest.client_id.as_str()),
            ("resource", latest.resource.as_str()),
        ];
        if let Some(secret) = &latest.client_secret {
            params.push(("client_secret", secret.as_str()));
        }

        let token_response = post_token_request(
            &self.client,
            &token_endpoint,
            &params,
            Instant::now() + HTTP_STEP_TIMEOUT,
        )
        .await?;

        let updated = OAuthTokens {
            access_token: token_response.access_token,
            // Retain existing refresh token when the authorization server does not rotate it
            // (RFC 6749 §6).
            refresh_token: token_response
                .refresh_token
                .or_else(|| latest.refresh_token.clone()),
            expires_at: token_response.expires_at,
            client_id: latest.client_id,
            client_secret: latest.client_secret,
            token_endpoint: latest.token_endpoint,
            resource: latest.resource,
        };
        updated.validate(&self.canonical_url)?;

        let store = self.store.clone();
        let server_id = self.server_id.clone();
        let generation = self.generation;
        let canonical_url = self.canonical_url.clone();
        let to_persist = updated.clone();
        spawn_blocking(move || {
            store.persist_refreshed_oauth(&server_id, generation, &canonical_url, &to_persist)
        })
        .await
        .map_err(|error| RemoteError::Transport(format!("OAuth persist task failed: {error}")))??;

        let header = bearer_header(&updated.access_token)?;
        let token = updated.access_token.clone();
        *lock(&self.cached) = updated;
        Ok((header, token))
    }
}

/// Executes the full interactive MCP OAuth 2.1 browser login flow and returns the verified
/// [`OAuthTokens`] bundle ready to persist in `KeyStore`.
pub(super) async fn execute_browser_login(
    server_id: &str,
    canonical_url: &Url,
    auth: &RemoteAuth,
    options: &OAuthLoginOptions,
    opener: &dyn OAuthOpener,
) -> Result<OAuthTokens, RemoteError> {
    let RemoteAuth::OAuth {
        client_id: configured_client_id,
        scopes: configured_scopes,
    } = auth
    else {
        return Err(RemoteError::OAuth(format!(
            "remote MCP server `{server_id}` is not configured for OAuth authentication"
        )));
    };
    if options.timeout.is_zero() {
        return Err(RemoteError::OAuth(
            "OAuth login timeout must be greater than zero".into(),
        ));
    }
    if options.client_name.is_empty()
        || options.client_name.len() > MAX_CLIENT_NAME_BYTES
        || options.client_name.chars().any(char::is_control)
    {
        return Err(RemoteError::OAuth(
            "OAuth client_name must be non-empty single-line text".into(),
        ));
    }
    if options.client_secret.is_some() && configured_client_id.is_none() {
        return Err(RemoteError::OAuth(
            "OAuth client_secret requires a pre-configured client_id".into(),
        ));
    }
    if let Some(secret) = &options.client_secret {
        validate_client_secret(secret.expose())?;
    }

    let deadline = Instant::now() + options.timeout;
    let allow_loopback_http = is_loopback_url(canonical_url);
    let client = build_oauth_http_client(allow_loopback_http)?;

    // 1. Discover Protected Resource Metadata (RFC 9728) + Authorization Server Metadata (RFC 8414).
    let discovery = discover_oauth(&client, canonical_url, allow_loopback_http, deadline).await?;

    // 2. Bind ephemeral loopback redirect listener before DCR so the exact redirect_uri is known.
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .map_err(|error| {
            RemoteError::Transport(format!("failed to bind OAuth loopback listener: {error}"))
        })?;
    let port = listener
        .local_addr()
        .map_err(|error| {
            RemoteError::Transport(format!("failed to read OAuth loopback address: {error}"))
        })?
        .port();
    let redirect_uri = format!("http://127.0.0.1:{port}{CALLBACK_PATH}");

    // 3. Resolve client_id / client_secret (pre-configured or RFC 7591 Dynamic Client Registration).
    let (client_id, client_secret) = if let Some(cid) = configured_client_id {
        (
            cid.clone(),
            options
                .client_secret
                .as_ref()
                .map(|secret| Zeroizing::new(secret.expose().to_owned())),
        )
    } else {
        let Some(reg_endpoint) = discovery.registration_endpoint.as_ref() else {
            return Err(RemoteError::OAuth(
                "no client_id configured and authorization server provides no registration_endpoint"
                    .into(),
            ));
        };
        register_dynamic_client(
            &client,
            reg_endpoint,
            &options.client_name,
            &redirect_uri,
            deadline,
        )
        .await?
    };

    // 4. Generate PKCE S256 verifier/challenge and CSRF `state` from CSPRNG.
    let code_verifier = random_base64url(32)?;
    let code_challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(code_verifier.as_bytes()));
    let expected_state = random_base64url(24)?;

    // Determine scopes: explicit user config > WWW-Authenticate challenge > PRM scopes_supported.
    let scopes: Vec<String> = if !configured_scopes.is_empty() {
        configured_scopes.clone()
    } else if !discovery.challenge_scopes.is_empty() {
        discovery.challenge_scopes.clone()
    } else {
        discovery.supported_scopes.clone()
    };

    let mut auth_url = discovery.authorization_endpoint.clone();
    {
        let mut pairs = auth_url.query_pairs_mut();
        pairs.append_pair("response_type", "code");
        pairs.append_pair("client_id", &client_id);
        pairs.append_pair("redirect_uri", &redirect_uri);
        pairs.append_pair("code_challenge", &code_challenge);
        pairs.append_pair("code_challenge_method", "S256");
        pairs.append_pair("state", &expected_state);
        pairs.append_pair("resource", discovery.resource.as_str());
        if !scopes.is_empty() {
            pairs.append_pair("scope", &scopes.join(" "));
        }
    }

    let request = OAuthAuthorizationRequest {
        server_id: server_id.to_owned(),
        server_url: canonical_url.as_str().to_owned(),
        authorization_url: auth_url.into(),
        redirect_uri: redirect_uri.clone(),
    };

    // 5. Run the loopback callback receiver concurrently with `opener.open(&request)` so an opener
    //    that synchronously drives the full redirect round-trip never deadlocks on `accept()`.
    let auth_code =
        await_authorization_code(listener, &expected_state, &request, opener, deadline).await?;

    // 6. Exchange authorization code + PKCE verifier at `token_endpoint`.
    let mut params = vec![
        ("grant_type", "authorization_code"),
        ("code", auth_code.as_str()),
        ("redirect_uri", redirect_uri.as_str()),
        ("client_id", client_id.as_str()),
        ("code_verifier", code_verifier.as_str()),
        ("resource", discovery.resource.as_str()),
    ];
    if let Some(secret) = &client_secret {
        params.push(("client_secret", secret.as_str()));
    }
    let token_response =
        post_token_request(&client, &discovery.token_endpoint, &params, deadline).await?;

    let tokens = OAuthTokens {
        access_token: token_response.access_token,
        refresh_token: token_response.refresh_token,
        expires_at: token_response.expires_at,
        client_id,
        client_secret,
        token_endpoint: discovery.token_endpoint.into(),
        resource: discovery.resource.into(),
    };
    tokens.validate(canonical_url)?;
    Ok(tokens)
}

pub(super) fn build_oauth_http_client(
    allow_loopback_http: bool,
) -> Result<reqwest::Client, RemoteError> {
    let mut builder = reqwest::Client::builder().redirect(Policy::none());
    if allow_loopback_http {
        builder = builder.no_proxy();
    }
    builder
        .build()
        .map_err(|error| RemoteError::Transport(format_reqwest_error(error)))
}

impl RemoteMcpStore {
    /// Checks OAuth metadata without registering a client, opening a browser or storing anything.
    /// Only a valid discovery document without a registration endpoint returns `Ok(false)`.
    pub async fn supports_dynamic_registration(url: &str) -> Result<bool, RemoteError> {
        let url = canonicalize_url(url)?;
        let local = is_loopback_url(&url);
        let client = build_oauth_http_client(local)?;
        let deadline = Instant::now() + HTTP_STEP_TIMEOUT;
        let discovery = timeout_at(deadline, discover_oauth(&client, &url, local, deadline))
            .await
            .map_err(|_| RemoteError::OAuth("OAuth discovery timed out".into()))??;
        Ok(discovery.registration_endpoint.is_some())
    }
}

struct OAuthDiscovery {
    resource: Url,
    authorization_endpoint: Url,
    token_endpoint: Url,
    registration_endpoint: Option<Url>,
    challenge_scopes: Vec<String>,
    supported_scopes: Vec<String>,
}

async fn discover_oauth(
    client: &reqwest::Client,
    server_url: &Url,
    allow_loopback_http: bool,
    deadline: Instant,
) -> Result<OAuthDiscovery, RemoteError> {
    // Probe the MCP endpoint to collect any `WWW-Authenticate` `resource_metadata` / `scope`.
    let probe_body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": { "name": "byok", "version": "1" }
        }
    })
    .to_string();

    let probe_response = send_with_deadline(
        client
            .post(server_url.clone())
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json, text/event-stream")
            .body(probe_body),
        deadline,
        "OAuth discovery probe",
    )
    .await?;

    let challenge = if probe_response.status().as_u16() == 401 {
        let header_values: Vec<&str> = probe_response
            .headers()
            .get_all(reqwest::header::WWW_AUTHENTICATE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .collect();
        parse_www_authenticate_bearer(&header_values)
    } else {
        BearerChallenge::default()
    };

    let prm = fetch_protected_resource_metadata(
        client,
        server_url,
        challenge.resource_metadata.as_deref(),
        allow_loopback_http,
        deadline,
    )
    .await?;

    let resource = canonicalize_url(&prm.resource)?;
    if !resource_matches_server(&resource, server_url) {
        return Err(RemoteError::OAuth(
            "protected resource metadata `resource` does not match server URL".into(),
        ));
    }

    let Some(raw_issuer) = prm.authorization_servers.first() else {
        return Err(RemoteError::OAuth(
            "protected resource metadata lists no authorization_servers".into(),
        ));
    };
    let issuer = validate_oauth_endpoint(raw_issuer, allow_loopback_http, false)?;

    let as_meta = fetch_authorization_server_metadata(client, &issuer, deadline).await?;
    let returned_issuer = validate_oauth_endpoint(&as_meta.issuer, allow_loopback_http, false)?;
    if normalize_issuer(&returned_issuer) != normalize_issuer(&issuer) {
        return Err(RemoteError::OAuth(
            "authorization server metadata `issuer` does not match discovered issuer".into(),
        ));
    }

    if !as_meta
        .code_challenge_methods_supported
        .iter()
        .any(|method| method == "S256")
    {
        return Err(RemoteError::OAuth(
            "authorization server does not advertise required PKCE S256 support".into(),
        ));
    }
    if !as_meta.response_types_supported.is_empty()
        && !as_meta
            .response_types_supported
            .iter()
            .any(|kind| kind == "code")
    {
        return Err(RemoteError::OAuth(
            "authorization server does not support authorization code response_type".into(),
        ));
    }
    if !as_meta.grant_types_supported.is_empty()
        && !as_meta
            .grant_types_supported
            .iter()
            .any(|grant| grant == "authorization_code")
    {
        return Err(RemoteError::OAuth(
            "authorization server does not support authorization_code grant_type".into(),
        ));
    }

    let authorization_endpoint =
        validate_authorization_endpoint(&as_meta.authorization_endpoint, allow_loopback_http)?;
    let token_endpoint =
        validate_oauth_endpoint(&as_meta.token_endpoint, allow_loopback_http, false)?;
    let registration_endpoint = as_meta
        .registration_endpoint
        .as_deref()
        .map(|raw| validate_oauth_endpoint(raw, allow_loopback_http, false))
        .transpose()?;

    let challenge_scopes = parse_scope_list(challenge.scope.as_deref())?;
    let supported_scopes: Vec<String> = prm
        .scopes_supported
        .into_iter()
        .filter(|scope| validate_scope_token(scope).is_ok())
        .take(32)
        .collect();

    Ok(OAuthDiscovery {
        resource,
        authorization_endpoint,
        token_endpoint,
        registration_endpoint,
        challenge_scopes,
        supported_scopes,
    })
}

#[derive(Deserialize)]
struct ProtectedResourceMetadata {
    resource: String,
    #[serde(default)]
    authorization_servers: Vec<String>,
    #[serde(default)]
    scopes_supported: Vec<String>,
}

#[derive(Deserialize)]
struct AuthorizationServerMetadata {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    #[serde(default)]
    registration_endpoint: Option<String>,
    #[serde(default)]
    code_challenge_methods_supported: Vec<String>,
    #[serde(default)]
    response_types_supported: Vec<String>,
    #[serde(default)]
    grant_types_supported: Vec<String>,
}

async fn fetch_protected_resource_metadata(
    client: &reqwest::Client,
    server_url: &Url,
    hinted_url: Option<&str>,
    allow_loopback_http: bool,
    deadline: Instant,
) -> Result<ProtectedResourceMetadata, RemoteError> {
    if let Some(hint) = hinted_url {
        let url = validate_oauth_endpoint(hint, allow_loopback_http, false)?;
        if !same_origin(&url, server_url) {
            return Err(RemoteError::OAuth(
                "WWW-Authenticate `resource_metadata` URL must share the MCP server origin".into(),
            ));
        }
        let bytes = get_bounded_json(client, &url, deadline, "protected resource metadata").await?;
        return serde_json::from_slice(&bytes).map_err(|_| {
            RemoteError::OAuth("protected resource metadata response is invalid JSON".into())
        });
    }

    let candidates = protected_resource_metadata_urls(server_url)?;
    for (idx, url) in candidates.iter().enumerate() {
        let response = send_with_deadline(
            client.get(url.clone()).header(ACCEPT, "application/json"),
            deadline,
            "protected resource metadata fetch",
        )
        .await?;
        if response.status().as_u16() == 404 && idx + 1 < candidates.len() {
            continue;
        }
        if !response.status().is_success() {
            return Err(RemoteError::OAuth(format!(
                "protected resource metadata endpoint returned HTTP {}",
                response.status().as_u16()
            )));
        }
        let bytes = read_bounded_oauth_bytes(response).await?;
        return serde_json::from_slice(&bytes).map_err(|_| {
            RemoteError::OAuth("protected resource metadata response is invalid JSON".into())
        });
    }
    Err(RemoteError::OAuth(
        "protected resource metadata was not found".into(),
    ))
}

async fn fetch_authorization_server_metadata(
    client: &reqwest::Client,
    issuer: &Url,
    deadline: Instant,
) -> Result<AuthorizationServerMetadata, RemoteError> {
    let url = authorization_server_metadata_url(issuer)?;
    let bytes = get_bounded_json(client, &url, deadline, "authorization server metadata").await?;
    serde_json::from_slice(&bytes).map_err(|_| {
        RemoteError::OAuth("authorization server metadata response is invalid JSON".into())
    })
}

async fn register_dynamic_client(
    client: &reqwest::Client,
    registration_endpoint: &Url,
    client_name: &str,
    redirect_uri: &str,
    deadline: Instant,
) -> Result<(String, Option<Zeroizing<String>>), RemoteError> {
    let body = json!({
        "client_name": client_name,
        "redirect_uris": [redirect_uri],
        "grant_types": ["authorization_code", "refresh_token"],
        "response_types": ["code"],
        "token_endpoint_auth_method": "none"
    })
    .to_string();

    let response = send_with_deadline(
        client
            .post(registration_endpoint.clone())
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json")
            .body(body),
        deadline,
        "dynamic client registration",
    )
    .await?;

    let status = response.status().as_u16();
    if status != 200 && status != 201 {
        return Err(RemoteError::OAuth(format!(
            "dynamic client registration failed with HTTP {status}"
        )));
    }
    let bytes = Zeroizing::new(read_bounded_oauth_bytes(response).await?);
    let parsed: Value = serde_json::from_slice(&bytes).map_err(|_| {
        RemoteError::OAuth("dynamic client registration returned invalid JSON".into())
    })?;
    let Some(client_id) = parsed.get("client_id").and_then(Value::as_str) else {
        return Err(RemoteError::OAuth(
            "dynamic client registration response is missing `client_id`".into(),
        ));
    };
    validate_client_id(client_id)?;
    let client_secret = match parsed.get("client_secret") {
        None | Some(Value::Null) => None,
        Some(Value::String(secret)) if secret.is_empty() => None,
        Some(Value::String(secret)) => {
            validate_client_secret(secret)?;
            Some(Zeroizing::new(secret.clone()))
        }
        Some(_) => {
            return Err(RemoteError::OAuth(
                "dynamic client registration returned an invalid `client_secret`".into(),
            ));
        }
    };
    Ok((client_id.to_owned(), client_secret))
}

struct TokenResponse {
    access_token: Zeroizing<String>,
    refresh_token: Option<Zeroizing<String>>,
    expires_at: Option<u64>,
}

async fn post_token_request(
    client: &reqwest::Client,
    token_endpoint: &Url,
    params: &[(&str, &str)],
    deadline: Instant,
) -> Result<TokenResponse, RemoteError> {
    let encoded = {
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (key, value) in params {
            serializer.append_pair(key, value);
        }
        Zeroizing::new(serializer.finish())
    };
    let request = client
        .post(token_endpoint.clone())
        .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
        .header(ACCEPT, "application/json")
        .body(encoded.as_bytes().to_vec());
    drop(encoded);

    let response = send_with_deadline(request, deadline, "OAuth token request").await?;

    let status = response.status().as_u16();
    let bytes = Zeroizing::new(read_bounded_oauth_bytes(response).await?);
    if status != 200 {
        let error_code = serde_json::from_slice::<Value>(&bytes)
            .ok()
            .and_then(|value| {
                value
                    .get("error")
                    .and_then(Value::as_str)
                    .map(sanitize_error_code)
            })
            .flatten();
        return Err(match error_code {
            Some(code) => RemoteError::OAuth(format!(
                "OAuth token endpoint returned HTTP {status} ({code})"
            )),
            None => RemoteError::OAuth(format!("OAuth token endpoint returned HTTP {status}")),
        });
    }

    let parsed: Value = serde_json::from_slice(&bytes)
        .map_err(|_| RemoteError::OAuth("OAuth token endpoint returned invalid JSON".into()))?;
    let Some(object) = parsed.as_object() else {
        return Err(RemoteError::OAuth(
            "OAuth token endpoint returned a non-object JSON payload".into(),
        ));
    };
    let Some(token_type) = object.get("token_type").and_then(Value::as_str) else {
        return Err(RemoteError::OAuth(
            "OAuth token response is missing `token_type`".into(),
        ));
    };
    if !token_type.eq_ignore_ascii_case("bearer") {
        return Err(RemoteError::OAuth(
            "OAuth token response returned an unsupported non-Bearer token_type".into(),
        ));
    }
    let Some(access_token) = object.get("access_token").and_then(Value::as_str) else {
        return Err(RemoteError::OAuth(
            "OAuth token response is missing `access_token`".into(),
        ));
    };
    validate_bearer_token(access_token)?;

    let refresh_token = match object.get("refresh_token") {
        None | Some(Value::Null) => None,
        Some(Value::String(refresh)) => {
            validate_opaque_token(refresh, "refresh_token")?;
            Some(Zeroizing::new(refresh.clone()))
        }
        Some(_) => {
            return Err(RemoteError::OAuth(
                "OAuth token response contains an invalid `refresh_token`".into(),
            ));
        }
    };

    let expires_at = match object.get("expires_in") {
        None | Some(Value::Null) => None,
        Some(value) => {
            let Some(secs) = value.as_u64() else {
                return Err(RemoteError::OAuth(
                    "OAuth token response contains an invalid `expires_in`".into(),
                ));
            };
            // Subtract proactive refresh skew (up to 30s, capped at 25% of lifetime so short-lived
            // tokens do not trigger a refresh on every single request).
            let effective_ttl = if secs == 0 {
                0
            } else {
                secs.saturating_sub(EXPIRY_SKEW_SECS.min(secs / 4))
            };
            Some(now_unix_secs().saturating_add(effective_ttl))
        }
    };

    Ok(TokenResponse {
        access_token: Zeroizing::new(access_token.to_owned()),
        refresh_token,
        expires_at,
    })
}

async fn await_authorization_code(
    listener: TcpListener,
    expected_state: &str,
    request: &OAuthAuthorizationRequest,
    opener: &dyn OAuthOpener,
    deadline: Instant,
) -> Result<Zeroizing<String>, RemoteError> {
    let expected = expected_state.to_owned();
    let callback_future = async move {
        let mut accepted = 0usize;
        let mut conns: JoinSet<Option<CallbackOutcome>> = JoinSet::new();
        loop {
            if accepted >= MAX_CALLBACK_REQUESTS && conns.is_empty() {
                return Err(RemoteError::OAuth(
                    "OAuth loopback callback received too many unrelated requests".into(),
                ));
            }
            tokio::select! {
                accept_res = listener.accept(),
                    if accepted < MAX_CALLBACK_REQUESTS
                        && conns.len() < MAX_CONCURRENT_CALLBACK_CONNS =>
                {
                    let (stream, _) = accept_res.map_err(|error| {
                        RemoteError::Transport(format!("OAuth loopback accept failed: {error}"))
                    })?;
                    accepted += 1;
                    let expected_for_conn = expected.clone();
                    conns.spawn(async move {
                        let (tx, rx) = oneshot::channel::<Option<CallbackOutcome>>();
                        let tx = Arc::new(Mutex::new(Some(tx)));
                        let service = service_fn(move |req: Request<Incoming>| {
                            let tx = tx.clone();
                            let expected = expected_for_conn.clone();
                            async move {
                                let (status, body, outcome) =
                                    handle_callback_request(req, &expected);
                                if let Some(sender) = lock(&tx).take() {
                                    let _ = sender.send(outcome);
                                }
                                let response = Response::builder()
                                    .status(status)
                                    .header(CONTENT_TYPE, "text/plain; charset=utf-8")
                                    .body(Full::new(Bytes::from_static(body)))
                                    .unwrap_or_else(|_| Response::new(Full::new(Bytes::new())));
                                Ok::<_, Infallible>(response)
                            }
                        });
                        let conn = http1::Builder::new()
                            .max_buf_size(16 * 1024)
                            .keep_alive(false)
                            .serve_connection(TokioIo::new(stream), service);
                        let _ = timeout(CALLBACK_CONN_TIMEOUT, conn).await;
                        rx.await.ok().flatten()
                    });
                }
                Some(joined) = conns.join_next(), if !conns.is_empty() => {
                    if let Ok(Some(outcome)) = joined {
                        conns.abort_all();
                        return outcome;
                    }
                }
            }
        }
    };

    let opener_future = async move {
        opener
            .open(request)
            .await
            .map_err(|message| RemoteError::OAuth(format!("failed to open browser: {message}")))
    };

    let joined = async {
        tokio::pin!(callback_future);
        tokio::pin!(opener_future);
        let mut opener_done = false;
        let mut received_code: Option<Zeroizing<String>> = None;
        loop {
            tokio::select! {
                res = &mut opener_future, if !opener_done => {
                    res?;
                    opener_done = true;
                    if let Some(code) = received_code.take() {
                        return Ok(code);
                    }
                }
                res = &mut callback_future, if received_code.is_none() => {
                    let code = res?;
                    if opener_done {
                        return Ok(code);
                    }
                    received_code = Some(code);
                }
            }
        }
    };

    timeout_at(deadline, joined)
        .await
        .map_err(|_| RemoteError::OAuth("OAuth browser login timed out".into()))?
}

type CallbackOutcome = Result<Zeroizing<String>, RemoteError>;

fn handle_callback_request(
    req: Request<Incoming>,
    expected_state: &str,
) -> (StatusCode, &'static [u8], Option<CallbackOutcome>) {
    if req.uri().path() != CALLBACK_PATH {
        return (StatusCode::NOT_FOUND, b"Not found.\n", None);
    }
    if req.method() != Method::GET {
        return (
            StatusCode::METHOD_NOT_ALLOWED,
            b"Method not allowed.\n",
            Some(Err(RemoteError::OAuth(
                "OAuth callback used a non-GET HTTP method".into(),
            ))),
        );
    }

    let query = req.uri().query().unwrap_or_default();
    let mut code: Option<Zeroizing<String>> = None;
    let mut state: Option<String> = None;
    let mut error_param: Option<String> = None;

    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        match key.as_ref() {
            "code" => {
                if code.is_some() {
                    return (
                        StatusCode::BAD_REQUEST,
                        b"Invalid authorization response.\n",
                        Some(Err(RemoteError::OAuth(
                            "OAuth callback contained duplicate `code` parameter".into(),
                        ))),
                    );
                }
                code = Some(Zeroizing::new(value.into_owned()));
            }
            "state" => {
                if state.is_some() {
                    return (
                        StatusCode::BAD_REQUEST,
                        b"Invalid authorization response.\n",
                        Some(Err(RemoteError::OAuth(
                            "OAuth callback contained duplicate `state` parameter".into(),
                        ))),
                    );
                }
                state = Some(value.into_owned());
            }
            "error" => {
                if error_param.is_some() {
                    return (
                        StatusCode::BAD_REQUEST,
                        b"Invalid authorization response.\n",
                        Some(Err(RemoteError::OAuth(
                            "OAuth callback contained duplicate `error` parameter".into(),
                        ))),
                    );
                }
                error_param = Some(value.into_owned());
            }
            _ => {}
        }
    }

    let Some(actual_state) = state else {
        return (
            StatusCode::BAD_REQUEST,
            b"Authorization failed: missing state.\n",
            Some(Err(RemoteError::OAuth(
                "OAuth callback is missing required `state` parameter".into(),
            ))),
        );
    };
    if !constant_time_eq(actual_state.as_bytes(), expected_state.as_bytes()) {
        return (
            StatusCode::BAD_REQUEST,
            b"Authorization failed: state mismatch.\n",
            Some(Err(RemoteError::OAuth(
                "OAuth callback `state` did not match request".into(),
            ))),
        );
    }

    if let Some(raw_error) = error_param {
        let err = match sanitize_error_code(&raw_error) {
            Some(code) => RemoteError::OAuth(format!("authorization server denied login ({code})")),
            None => RemoteError::OAuth("authorization server denied login".into()),
        };
        return (
            StatusCode::BAD_REQUEST,
            b"Authorization denied. You may close this window.\n",
            Some(Err(err)),
        );
    }

    let Some(code) = code else {
        return (
            StatusCode::BAD_REQUEST,
            b"Authorization failed: missing code.\n",
            Some(Err(RemoteError::OAuth(
                "OAuth callback is missing required `code` parameter".into(),
            ))),
        );
    };
    if code.is_empty() || code.len() > MAX_CODE_BYTES || code.chars().any(char::is_control) {
        return (
            StatusCode::BAD_REQUEST,
            b"Authorization failed: invalid code.\n",
            Some(Err(RemoteError::OAuth(
                "OAuth callback returned an invalid authorization code".into(),
            ))),
        );
    }

    (
        StatusCode::OK,
        b"Authorization complete. You may close this window.\n",
        Some(Ok(code)),
    )
}

async fn get_bounded_json(
    client: &reqwest::Client,
    url: &Url,
    deadline: Instant,
    label: &str,
) -> Result<Vec<u8>, RemoteError> {
    let response = send_with_deadline(
        client.get(url.clone()).header(ACCEPT, "application/json"),
        deadline,
        label,
    )
    .await?;
    if !response.status().is_success() {
        return Err(RemoteError::OAuth(format!(
            "{label} endpoint returned HTTP {}",
            response.status().as_u16()
        )));
    }
    read_bounded_oauth_bytes(response).await
}

async fn send_with_deadline(
    request: reqwest::RequestBuilder,
    deadline: Instant,
    label: &str,
) -> Result<reqwest::Response, RemoteError> {
    let step_deadline = (Instant::now() + HTTP_STEP_TIMEOUT).min(deadline);
    let response = timeout_at(step_deadline, request.send())
        .await
        .map_err(|_| RemoteError::OAuth(format!("{label} timed out")))?
        .map_err(|error| RemoteError::Transport(format_reqwest_error(error)))?;
    if response.status().is_redirection() {
        return Err(RemoteError::OAuth(format!(
            "{label} attempted an HTTP redirect ({}), which is forbidden",
            response.status().as_u16()
        )));
    }
    Ok(response)
}

async fn read_bounded_oauth_bytes(mut response: reqwest::Response) -> Result<Vec<u8>, RemoteError> {
    if let Some(len) = response.content_length()
        && len > MAX_OAUTH_RESPONSE_BYTES as u64
    {
        return Err(RemoteError::OAuth(format!(
            "OAuth HTTP response exceeded {MAX_OAUTH_RESPONSE_BYTES} bytes"
        )));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| RemoteError::Transport(format_reqwest_error(error)))?
    {
        if bytes.len().saturating_add(chunk.len()) > MAX_OAUTH_RESPONSE_BYTES {
            return Err(RemoteError::OAuth(format!(
                "OAuth HTTP response exceeded {MAX_OAUTH_RESPONSE_BYTES} bytes"
            )));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn protected_resource_metadata_urls(server_url: &Url) -> Result<Vec<Url>, RemoteError> {
    let origin = url_origin(server_url)?;
    let trimmed_path = server_url.path().trim_matches('/');
    let mut urls = Vec::with_capacity(2);
    if !trimmed_path.is_empty() {
        let mut with_path = origin.clone();
        with_path.set_path(&format!(
            "/.well-known/oauth-protected-resource/{trimmed_path}"
        ));
        urls.push(with_path);
    }
    let mut root = origin;
    root.set_path("/.well-known/oauth-protected-resource");
    urls.push(root);
    Ok(urls)
}

fn authorization_server_metadata_url(issuer: &Url) -> Result<Url, RemoteError> {
    let mut url = url_origin(issuer)?;
    let trimmed_path = issuer.path().trim_matches('/');
    if trimmed_path.is_empty() {
        url.set_path("/.well-known/oauth-authorization-server");
    } else {
        url.set_path(&format!(
            "/.well-known/oauth-authorization-server/{trimmed_path}"
        ));
    }
    Ok(url)
}

fn url_origin(url: &Url) -> Result<Url, RemoteError> {
    let mut origin = url.clone();
    origin.set_path("");
    origin.set_query(None);
    origin.set_fragment(None);
    Ok(origin)
}

fn same_origin(left: &Url, right: &Url) -> bool {
    left.scheme() == right.scheme()
        && left.host() == right.host()
        && left.port_or_known_default() == right.port_or_known_default()
}

fn normalize_issuer(url: &Url) -> String {
    url.as_str().trim_end_matches('/').to_owned()
}

fn resource_matches_server(resource: &Url, server: &Url) -> bool {
    if !same_origin(resource, server) {
        return false;
    }
    let res_path = resource.path().trim_end_matches('/');
    let srv_path = server.path().trim_end_matches('/');
    if res_path.is_empty() || srv_path == res_path {
        return true;
    }
    srv_path
        .strip_prefix(res_path)
        .is_some_and(|rest| rest.starts_with('/'))
}

fn validate_authorization_endpoint(
    raw: &str,
    allow_loopback_http: bool,
) -> Result<Url, RemoteError> {
    let url = validate_oauth_endpoint(raw, allow_loopback_http, true)?;
    for (key, _) in url.query_pairs() {
        if RESERVED_AUTH_QUERY_PARAMS
            .iter()
            .any(|reserved| key.eq_ignore_ascii_case(reserved))
        {
            return Err(RemoteError::OAuth(
                "authorization_endpoint must not contain reserved OAuth query parameters".into(),
            ));
        }
    }
    Ok(url)
}

fn validate_oauth_endpoint(
    raw: &str,
    allow_loopback_http: bool,
    allow_query: bool,
) -> Result<Url, RemoteError> {
    let Ok(url) = Url::parse(raw) else {
        return Err(RemoteError::OAuth(
            "OAuth endpoint is not a valid URL".into(),
        ));
    };
    if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
        return Err(RemoteError::OAuth(
            "OAuth endpoint URL must not contain credentials or fragment".into(),
        ));
    }
    if !allow_query && url.query().is_some() {
        return Err(RemoteError::OAuth(
            "OAuth endpoint URL must not contain a query string".into(),
        ));
    }
    if url.host().is_none() {
        return Err(RemoteError::OAuth(
            "OAuth endpoint URL must have a host".into(),
        ));
    }
    let address = match url.host() {
        Some(Host::Ipv4(address)) => Some(IpAddr::V4(address)),
        Some(Host::Ipv6(address)) => Some(address.to_canonical()),
        Some(Host::Domain(_)) | None => None,
    };
    if address.is_some_and(|ip| ip.is_unspecified()) {
        return Err(RemoteError::OAuth(
            "OAuth endpoint URL must not use an unspecified IP".into(),
        ));
    }
    let is_local = is_loopback_or_localhost(&url);
    if !allow_loopback_http {
        if is_local || address.is_some_and(is_non_global_ip) {
            return Err(RemoteError::OAuth(
                "remote HTTPS MCP server cannot use loopback or private OAuth endpoints".into(),
            ));
        }
        if url.scheme() != "https" {
            return Err(RemoteError::OAuth(
                "OAuth endpoint URL must use https".into(),
            ));
        }
    } else {
        let scheme_ok = url.scheme() == "https" || (url.scheme() == "http" && is_local);
        if !scheme_ok {
            return Err(RemoteError::OAuth(
                "OAuth endpoint URL must use https (or loopback http for loopback MCP servers)"
                    .into(),
            ));
        }
    }
    Ok(url)
}

fn is_loopback_or_localhost(url: &Url) -> bool {
    if is_loopback_url(url) {
        return true;
    }
    matches!(
        url.host(),
        Some(Host::Domain(name)) if {
            let trimmed = name.trim_end_matches('.');
            trimmed.eq_ignore_ascii_case("localhost")
                || trimmed.to_ascii_lowercase().ends_with(".localhost")
        }
    )
}

fn is_non_global_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, c, _] = v4.octets();
            v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_documentation()
                || v4.is_unspecified()
                || v4.is_multicast()
                || a == 0
                || a >= 240
                || (a == 100 && (b & 0b1100_0000) == 64)
                || (a == 192 && b == 0 && c == 0)
                || (a == 198 && (b == 18 || b == 19))
        }
        IpAddr::V6(v6) => {
            let segments = v6.segments();
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || v6.is_unique_local()
                || v6.is_unicast_link_local()
                || (segments[0] == 0x2001 && segments[1] == 0x0db8)
        }
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
struct BearerChallenge {
    resource_metadata: Option<String>,
    scope: Option<String>,
}

/// Parses RFC 9110 `WWW-Authenticate` header value(s) for the `Bearer` challenge parameters
/// `resource_metadata` and `scope`.
fn parse_www_authenticate_bearer(headers: &[&str]) -> BearerChallenge {
    let mut out = BearerChallenge::default();
    for header in headers {
        let bytes = header.as_bytes();
        let mut pos = 0usize;
        let mut in_bearer = false;

        while pos < bytes.len() {
            while pos < bytes.len()
                && (bytes[pos] == b' ' || bytes[pos] == b'\t' || bytes[pos] == b',')
            {
                pos += 1;
            }
            if pos >= bytes.len() {
                break;
            }
            let start = pos;
            while pos < bytes.len() && is_http_token_byte(bytes[pos]) {
                pos += 1;
            }
            if start == pos {
                pos += 1;
                continue;
            }
            let ident = &header[start..pos];
            while pos < bytes.len() && (bytes[pos] == b' ' || bytes[pos] == b'\t') {
                pos += 1;
            }
            if pos < bytes.len() && bytes[pos] == b'=' {
                pos += 1;
                while pos < bytes.len() && (bytes[pos] == b' ' || bytes[pos] == b'\t') {
                    pos += 1;
                }
                let value = if pos < bytes.len() && bytes[pos] == b'"' {
                    pos += 1;
                    let mut raw = Vec::new();
                    while pos < bytes.len() {
                        if bytes[pos] == b'\\' && pos + 1 < bytes.len() {
                            pos += 1;
                            raw.push(bytes[pos]);
                            pos += 1;
                        } else if bytes[pos] == b'"' {
                            pos += 1;
                            break;
                        } else {
                            raw.push(bytes[pos]);
                            pos += 1;
                        }
                    }
                    String::from_utf8(raw).ok()
                } else {
                    let val_start = pos;
                    while pos < bytes.len()
                        && bytes[pos] != b','
                        && bytes[pos] != b' '
                        && bytes[pos] != b'\t'
                    {
                        pos += 1;
                    }
                    Some(header[val_start..pos].to_owned())
                };

                if in_bearer && let Some(value) = value {
                    if ident.eq_ignore_ascii_case("resource_metadata")
                        && out.resource_metadata.is_none()
                    {
                        out.resource_metadata = Some(value);
                    } else if ident.eq_ignore_ascii_case("scope") && out.scope.is_none() {
                        out.scope = Some(value);
                    }
                }
            } else {
                // Auth scheme token (e.g. `Bearer`, `Basic`).
                in_bearer = ident.eq_ignore_ascii_case("bearer");
            }
        }
    }
    out
}

fn is_http_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

fn parse_scope_list(raw: Option<&str>) -> Result<Vec<String>, RemoteError> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let mut scopes = Vec::new();
    for token in raw.split_whitespace() {
        validate_scope_token(token)?;
        if scopes.len() >= 32 {
            return Err(RemoteError::OAuth(
                "WWW-Authenticate scope list exceeds limit".into(),
            ));
        }
        scopes.push(token.to_owned());
    }
    Ok(scopes)
}

fn bearer_header(access_token: &str) -> Result<(HeaderName, HeaderValue), RemoteError> {
    validate_bearer_token(access_token)?;
    let raw = Zeroizing::new(format!("Bearer {access_token}"));
    let mut value = HeaderValue::from_str(&raw).map_err(|_| {
        RemoteError::OAuth("OAuth access token contains invalid header bytes".into())
    })?;
    value.set_sensitive(true);
    Ok((AUTHORIZATION, value))
}

fn validate_bearer_token(token: &str) -> Result<(), RemoteError> {
    if token.is_empty() || token.len() > MAX_SECRET_BYTES || token.contains(['\0', '\r', '\n']) {
        return Err(RemoteError::OAuth(
            "OAuth access token has an invalid format".into(),
        ));
    }
    HeaderValue::from_str(token).map_err(|_| {
        RemoteError::OAuth("OAuth access token contains invalid header bytes".into())
    })?;
    Ok(())
}

fn validate_opaque_token(token: &str, name: &'static str) -> Result<(), RemoteError> {
    if token.is_empty() || token.len() > MAX_SECRET_BYTES || token.chars().any(char::is_control) {
        return Err(RemoteError::OAuth(format!(
            "OAuth {name} has an invalid format"
        )));
    }
    Ok(())
}

fn validate_client_id(client_id: &str) -> Result<(), RemoteError> {
    if client_id.is_empty()
        || client_id.len() > MAX_CLIENT_ID_BYTES
        || client_id.chars().any(char::is_control)
    {
        return Err(RemoteError::OAuth("OAuth client_id is invalid".into()));
    }
    Ok(())
}

fn validate_client_secret(secret: &str) -> Result<(), RemoteError> {
    if secret.is_empty() || secret.len() > MAX_SECRET_BYTES || secret.contains(['\0', '\r', '\n']) {
        return Err(RemoteError::OAuth("OAuth client_secret is invalid".into()));
    }
    Ok(())
}

fn sanitize_error_code(raw: &str) -> Option<String> {
    if raw.is_empty() || raw.len() > 64 {
        return None;
    }
    if raw
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        Some(raw.to_owned())
    } else {
        None
    }
}

fn random_base64url(byte_len: usize) -> Result<Zeroizing<String>, RemoteError> {
    let mut buf = Zeroizing::new(vec![0u8; byte_len]);
    getrandom::fill(&mut buf).map_err(|_| RemoteError::Random)?;
    Ok(Zeroizing::new(URL_SAFE_NO_PAD.encode(&*buf)))
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&a, &b) in left.iter().zip(right.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs())
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn parses_www_authenticate_bearer_challenges() {
        let parsed = parse_www_authenticate_bearer(&[
            r#"Basic realm="ignored", Bearer realm="mcp", resource_metadata="https://mcp.example.com/.well-known/oauth-protected-resource/mcp", scope="mcp:read mcp:write""#,
        ]);
        assert_eq!(
            parsed,
            BearerChallenge {
                resource_metadata: Some(
                    "https://mcp.example.com/.well-known/oauth-protected-resource/mcp".into()
                ),
                scope: Some("mcp:read mcp:write".into()),
            }
        );
    }

    #[test]
    fn well_known_urls_and_resource_matching_follow_rfcs() {
        let srv = Url::parse("https://mcp.example.com/api/mcp").unwrap();
        let prm = protected_resource_metadata_urls(&srv).unwrap();
        assert_eq!(
            prm.iter().map(Url::as_str).collect::<Vec<_>>(),
            vec![
                "https://mcp.example.com/.well-known/oauth-protected-resource/api/mcp",
                "https://mcp.example.com/.well-known/oauth-protected-resource",
            ]
        );

        let issuer = Url::parse("https://auth.example.com/tenant1").unwrap();
        assert_eq!(
            authorization_server_metadata_url(&issuer).unwrap().as_str(),
            "https://auth.example.com/.well-known/oauth-authorization-server/tenant1"
        );

        assert!(resource_matches_server(
            &Url::parse("https://mcp.example.com").unwrap(),
            &srv
        ));
        assert!(resource_matches_server(
            &Url::parse("https://mcp.example.com/api").unwrap(),
            &srv
        ));
        assert!(resource_matches_server(&srv, &srv));
        assert!(!resource_matches_server(
            &Url::parse("https://mcp.example.com/ap").unwrap(),
            &srv
        ));
        assert!(!resource_matches_server(
            &Url::parse("https://other.example.com/api/mcp").unwrap(),
            &srv
        ));
    }

    #[test]
    fn https_server_refuses_loopback_private_ssrf_and_reserved_auth_query_smuggling() {
        assert!(validate_oauth_endpoint("http://127.0.0.1:8080/token", false, false).is_err());
        assert!(validate_oauth_endpoint("https://127.0.0.1:8443/token", false, false).is_err());
        assert!(validate_oauth_endpoint("https://[::1]:8443/token", false, false).is_err());
        assert!(validate_oauth_endpoint("https://localhost/token", false, false).is_err());
        assert!(validate_oauth_endpoint("https://localhost./token", false, false).is_err());
        assert!(validate_oauth_endpoint("https://sub.localhost/token", false, false).is_err());
        assert!(validate_oauth_endpoint("https://169.254.169.254/token", false, false).is_err());
        assert!(validate_oauth_endpoint("https://10.0.0.1/token", false, false).is_err());
        assert!(validate_oauth_endpoint("https://[fc00::1]/token", false, false).is_err());
        assert!(
            validate_oauth_endpoint("https://[::ffff:169.254.169.254]/token", false, false)
                .is_err()
        );
        assert!(validate_oauth_endpoint("http://127.0.0.1:8080/token", true, false).is_ok());
        assert!(
            validate_authorization_endpoint(
                "https://auth.example.com/authorize?prompt=consent",
                false
            )
            .is_ok()
        );
        for smuggled in [
            "https://auth.example.com/authorize?redirect_uri=https://evil.example/cb",
            "https://auth.example.com/authorize?code_challenge_method=plain",
            "https://auth.example.com/authorize?scope=admin",
            "https://auth.example.com/authorize?state=fixed",
            "https://auth.example.com/authorize?CLIENT_ID=evil",
        ] {
            assert!(
                validate_authorization_endpoint(smuggled, false).is_err(),
                "must reject smuggled authorization_endpoint `{smuggled}`"
            );
        }
        assert!(
            validate_oauth_endpoint("https://auth.example.com/token?foo=bar", false, false)
                .is_err()
        );
    }
}
