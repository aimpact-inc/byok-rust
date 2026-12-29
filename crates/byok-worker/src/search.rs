//! Local ChatGPT native search delegation over an `oar`-managed isolated `CODEX_HOME`
//! (`ADR-0024` §3.2 Channel 2).
//!
//! Single credential authority: this module reads only `tokens.access_token` from the isolated
//! `CODEX_HOME/auth.json` inside `byok-worker` memory (`Zeroizing<String>`), never implements a
//! second OAuth login/refresh loop, never reads Claude/Antigravity credential stores, and never
//! lets token bytes leave this process (`I9`, `ADR-0066 D8.1`).
//!
//! Failure handling (`ADR-0024` §3.2):
//! - Bare HTTP `404`, `400`, `422`, `401`, `403`, `429`, timeouts, network failures, auth errors,
//!   and malformed responses return a structured [`SearchDelegateError`] with zero fallback calls.
//! - `429` records a per-`CODEX_HOME` cooldown deadline (`Retry-After` seconds or bounded fallback).
//! - Degradation to `oar` `codex` CLI read-only `web_search` runs strictly on explicit
//!   [`SearchDelegateError::CapabilityUnsupported`] when filters and call count permit.
//! - Degradation to optional metered fallback runs strictly when CLI also returns
//!   `CapabilityUnsupported`, `allow_extra_fee == true`, filters match, and the call limit permits.

use async_trait::async_trait;
use byok_runtime::{
    SearchChannelKind, SearchCitation, SearchProvenance, SearchQuery, SearchResponse,
};
use oar::{ProbeOptions, PromptRun, SessionOptions, TurnOutcome};
use reqwest::Client;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER};
use reqwest::redirect::Policy;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fs::{File, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::{sleep, timeout};
use url::Url;
use zeroize::Zeroizing;

pub(crate) const DEFAULT_FAST_PATH_URL: &str = "https://chatgpt.com/backend-api/codex/alpha/search";
/// It searches live. Codex waits this long too.
const FAST_PATH_TIMEOUT: Duration = Duration::from_secs(45);
const FAST_PATH_OUTPUT_TOKENS: u32 = 4000;
const CLI_FALLBACK_TIMEOUT: Duration = Duration::from_secs(45);
const DEFAULT_COOLDOWN: Duration = Duration::from_secs(60);
const MAX_COOLDOWN: Duration = Duration::from_secs(3600);
const DEFAULT_MAX_CALLS: usize = 3;
const COOLDOWN_FILE: &str = ".byok-search-cooldown.json";
const LOCK_FILE: &str = ".byok-search.lock";
const LOCK_POLL: Duration = Duration::from_millis(50);
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_CITATIONS: usize = 20;
const MAX_TEXT_BYTES: usize = 4096;
const MAX_SUMMARY_BYTES: usize = 16 * 1024;

/// Errors returned by Channel 2 delegation (never contain token bytes or raw upstream bodies).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SearchDelegateError {
    InvalidQuery(&'static str),
    Disabled,
    CapabilityUnsupported(&'static str),
    ParameterRejected(&'static str),
    AuthDenied(&'static str),
    RateLimited { retry_after_ms: Option<u64> },
    UpstreamError(&'static str),
    CallLimitReached,
    Unavailable(&'static str),
}

impl std::fmt::Display for SearchDelegateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidQuery(reason) => write!(f, "invalid search query: {reason}"),
            Self::Disabled => f.write_str("delegated native search is not enabled"),
            Self::CapabilityUnsupported(reason) => {
                write!(
                    f,
                    "delegated native search capability unsupported: {reason}"
                )
            }
            Self::ParameterRejected(reason) => {
                write!(f, "delegated native search rejected parameters: {reason}")
            }
            Self::AuthDenied(reason) => {
                write!(f, "delegated native search authentication denied: {reason}")
            }
            Self::RateLimited {
                retry_after_ms: Some(ms),
            } => write!(
                f,
                "delegated native search rate limited (retry after {ms}ms)"
            ),
            Self::RateLimited {
                retry_after_ms: None,
            } => f.write_str("delegated native search rate limited"),
            Self::UpstreamError(reason) => {
                write!(f, "delegated native search upstream error: {reason}")
            }
            Self::CallLimitReached => f.write_str("delegated native search call limit reached"),
            Self::Unavailable(reason) => {
                write!(f, "delegated native search is unavailable: {reason}")
            }
        }
    }
}

impl SearchDelegateError {
    /// Bounded static error code safe to project into telemetry and tool-end events.
    pub(crate) fn error_code(&self) -> &'static str {
        match self {
            Self::InvalidQuery(reason)
            | Self::CapabilityUnsupported(reason)
            | Self::ParameterRejected(reason)
            | Self::AuthDenied(reason)
            | Self::UpstreamError(reason)
            | Self::Unavailable(reason) => reason,
            Self::Disabled => "disabled",
            Self::RateLimited { .. } => "rate_limited",
            Self::CallLimitReached => "call_limit_reached",
        }
    }
}

impl std::error::Error for SearchDelegateError {}

/// Telemetry projected into `Event::ToolEnded.output.result.details.hostSearch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DelegatedSearchObservation {
    pub sent_count: usize,
    pub channel: Option<SearchChannelKind>,
    pub extra_fee_possible: Option<bool>,
    pub degraded_from: Option<SearchChannelKind>,
    pub degraded_reason: Option<String>,
    pub citations: Vec<SearchCitation>,
    pub error: Option<String>,
}

/// Configuration for one Channel 2 delegated search call.
#[derive(Clone, Debug)]
pub(crate) struct DelegatedSearchConfig {
    pub codex_home: PathBuf,
    pub cwd: PathBuf,
    pub allow_delegated_native: bool,
    pub allow_extra_fee: bool,
    pub fast_path_enabled: bool,
    pub fast_path_url: String,
    pub fast_path_timeout: Duration,
    pub cli_timeout: Duration,
    pub default_cooldown: Duration,
    pub max_calls: usize,
    pub codex_executable: Option<PathBuf>,
}

impl DelegatedSearchConfig {
    pub(crate) fn new(
        codex_home: PathBuf,
        cwd: PathBuf,
        allow_delegated_native: bool,
        allow_extra_fee: bool,
    ) -> Self {
        Self {
            codex_home,
            cwd,
            allow_delegated_native,
            allow_extra_fee,
            fast_path_enabled: true,
            fast_path_url: DEFAULT_FAST_PATH_URL.to_owned(),
            fast_path_timeout: FAST_PATH_TIMEOUT,
            cli_timeout: CLI_FALLBACK_TIMEOUT,
            default_cooldown: DEFAULT_COOLDOWN,
            max_calls: DEFAULT_MAX_CALLS,
            codex_executable: None,
        }
    }
}

/// The Codex CLI can limit its search to domains, and the count is cut from its answer. It has no
/// setting for the other filters, and a request in the prompt would not hold it to them.
fn cli_supports_query(query: &SearchQuery) -> bool {
    query.blocked_domains.is_empty() && query.recency_days.is_none()
}

/// Fallback invoked solely on explicit `CapabilityUnsupported` from the fast-path.
#[async_trait]
pub(crate) trait CliFallback: Send + Sync {
    async fn search(
        &self,
        codex_home: &Path,
        cwd: &Path,
        executable: Option<&Path>,
        query: &SearchQuery,
        deadline: Duration,
    ) -> Result<SearchResponse, SearchDelegateError>;
}

/// Optional metered fallback (Channel 3 or Channel 4), invoked strictly when CLI also reports
/// `CapabilityUnsupported`, `allow_extra_fee == true`, filters match, and the call limit permits.
#[async_trait]
pub(crate) trait MeteredFallback: Send + Sync {
    fn supports_query(&self, _query: &SearchQuery) -> bool {
        true
    }

    async fn search(&self, query: &SearchQuery) -> Result<SearchResponse, SearchDelegateError>;
}

/// One search at a time for each `CODEX_HOME`. It is a lock on a file, because every session has a
/// process of its own. It ends with the returned file, also when the process is killed.
async fn lock_home(codex_home: &Path) -> Result<File, SearchDelegateError> {
    let failed = |_| SearchDelegateError::Unavailable("codex_home_lock_failed");
    let mut options = File::options();
    options.create(true).truncate(false).write(true);
    let file = options.open(codex_home.join(LOCK_FILE)).map_err(failed)?;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            // Nothing could stop a thread that waits in `File::lock` when the call is cancelled.
            Err(TryLockError::WouldBlock) => sleep(LOCK_POLL).await,
            Err(TryLockError::Error(error)) => return Err(failed(error)),
        }
    }
}

/// The model that the search is asked for. The endpoint requires one, and only Codex knows which
/// ones this account has: first what the user chose, then the first one that Codex would offer.
fn codex_model(codex_home: &Path) -> Option<String> {
    #[derive(Deserialize)]
    struct Config {
        model: Option<String>,
        model_provider: Option<String>,
    }
    #[derive(Deserialize)]
    struct Cache {
        models: Vec<Known>,
    }
    #[derive(Deserialize)]
    struct Known {
        slug: String,
        visibility: String,
        priority: i64,
    }

    let chosen = std::fs::read_to_string(codex_home.join("config.toml"))
        .ok()
        .and_then(|text| toml::from_str::<Config>(&text).ok())
        .filter(|config| {
            config
                .model_provider
                .as_deref()
                .is_none_or(|provider| provider == "openai")
        })
        .and_then(|config| config.model);
    let offered = || {
        let text = std::fs::read_to_string(codex_home.join("models_cache.json")).ok()?;
        let cache: Cache = serde_json::from_str(&text).ok()?;
        cache
            .models
            .into_iter()
            .filter(|model| model.visibility == "list")
            .min_by_key(|model| model.priority)
            .map(|model| model.slug)
    };
    chosen
        .or_else(offered)
        .filter(|model| !model.trim().is_empty())
}

/// The body that Codex sends for its own `web.run` search (`codex-api/src/endpoint/search.rs`).
/// It has no field for the number of results.
fn fast_path_body(query: &SearchQuery, model: &str) -> Value {
    let mut search = json!({ "q": query.query });
    let mut settings = json!({
        "allowed_callers": ["direct"],
        "external_web_access": true,
    });
    if !query.allowed_domains.is_empty() {
        search["domains"] = json!(query.allowed_domains);
        settings["filters"]["allowed_domains"] = json!(query.allowed_domains);
    }
    if !query.blocked_domains.is_empty() {
        settings["filters"]["blocked_domains"] = json!(query.blocked_domains);
    }
    if let Some(days) = query.recency_days {
        search["recency"] = json!(days);
    }
    json!({
        "id": uuid::Uuid::new_v4().to_string(),
        "model": model,
        "commands": { "search_query": [search] },
        "settings": settings,
        "max_output_tokens": FAST_PATH_OUTPUT_TOKENS,
    })
}

struct CodexAuth {
    access_token: Zeroizing<String>,
    account_id: Option<String>,
}

/// Reads `tokens.access_token` only from `<codex_home>/auth.json` into zeroized memory.
/// Never reads `~/.claude`, `~/.gemini`, or any other runtime's credential store.
fn read_codex_auth(codex_home: &Path) -> Result<CodexAuth, &'static str> {
    if !codex_home.is_absolute() {
        return Err("invalid_codex_home");
    }
    let path = codex_home.join("auth.json");
    let raw = Zeroizing::new(std::fs::read_to_string(path).map_err(|_| "missing_auth")?);
    if raw.len() > MAX_RESPONSE_BYTES {
        return Err("invalid_auth");
    }
    let parsed: Value = serde_json::from_str(&raw).map_err(|_| "invalid_auth")?;
    let tokens = &parsed["tokens"];
    let Some(token) = tokens["access_token"]
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Err("missing_access_token");
    };
    let account_id = tokens["account_id"]
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    Ok(CodexAuth {
        access_token: Zeroizing::new(token.to_owned()),
        account_id,
    })
}

#[derive(Serialize, Deserialize)]
struct CooldownState {
    until_ms: u64,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn cooldown_path(codex_home: &Path) -> PathBuf {
    codex_home.join(COOLDOWN_FILE)
}

fn active_cooldown_ms(codex_home: &Path, now: u64) -> Option<u64> {
    let raw = std::fs::read_to_string(cooldown_path(codex_home)).ok()?;
    let state: CooldownState = serde_json::from_str(&raw).ok()?;
    state.until_ms.checked_sub(now).filter(|left| *left > 0)
}

fn persist_cooldown(codex_home: &Path, now: u64, duration: Duration) -> u64 {
    let capped = duration.min(MAX_COOLDOWN);
    let delta_ms = u64::try_from(capped.as_millis()).unwrap_or(u64::MAX);
    let state = CooldownState {
        until_ms: now.saturating_add(delta_ms),
    };
    if let Ok(body) = serde_json::to_vec(&state) {
        let tmp = codex_home.join(format!("{COOLDOWN_FILE}.tmp"));
        if std::fs::write(&tmp, body).is_ok() {
            let _ = std::fs::rename(&tmp, cooldown_path(codex_home));
        }
    }
    delta_ms
}

fn parse_retry_after(value: Option<&reqwest::header::HeaderValue>, fallback: Duration) -> Duration {
    value
        .and_then(|header| header.to_str().ok())
        .and_then(|text| text.trim().parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or(fallback)
        .min(MAX_COOLDOWN)
}

/// Executes Channel 2 search with single-flight `CODEX_HOME` locking, strict ADR-0024 §3.2 failure
/// handling, persisted `429` cooldowns, and capability-gated fallbacks.
#[cfg(test)]
pub(crate) async fn execute_delegated_search(
    cfg: &DelegatedSearchConfig,
    query: &SearchQuery,
    cli: &dyn CliFallback,
    metered: Option<&dyn MeteredFallback>,
) -> Result<SearchResponse, SearchDelegateError> {
    let sent = AtomicUsize::new(0);
    execute_delegated_search_observed(cfg, query, cli, metered, &sent)
        .await
        .0
}

/// Same as [`execute_delegated_search`], returning a [`DelegatedSearchObservation`] and updating
/// `sent` as each outbound attempt begins so cancellation still reflects requests actually started.
pub(crate) async fn execute_delegated_search_observed(
    cfg: &DelegatedSearchConfig,
    query: &SearchQuery,
    cli: &dyn CliFallback,
    metered: Option<&dyn MeteredFallback>,
    sent: &AtomicUsize,
) -> (
    Result<SearchResponse, SearchDelegateError>,
    DelegatedSearchObservation,
) {
    let fail = |error: SearchDelegateError, sent_count: usize| {
        let obs = DelegatedSearchObservation {
            sent_count,
            channel: None,
            extra_fee_possible: None,
            degraded_from: None,
            degraded_reason: None,
            citations: Vec::new(),
            error: Some(error.error_code().to_owned()),
        };
        (Err(error), obs)
    };
    let succeed = |response: SearchResponse, sent_count: usize| {
        let obs = DelegatedSearchObservation {
            sent_count,
            channel: Some(response.provenance.channel),
            extra_fee_possible: Some(response.provenance.extra_fee_possible),
            degraded_from: response.provenance.degraded_from,
            degraded_reason: response.provenance.degraded_reason.clone(),
            citations: response.provenance.citations.clone(),
            error: None,
        };
        (Ok(response), obs)
    };
    if let Err(reason) = query.validate() {
        return fail(SearchDelegateError::InvalidQuery(reason), 0);
    }
    if !cfg.allow_delegated_native {
        return fail(SearchDelegateError::Disabled, 0);
    }

    let mut calls_used = 0usize;
    let fast_result = {
        let _lock = match lock_home(&cfg.codex_home).await {
            Ok(lock) => lock,
            Err(error) => return fail(error, 0),
        };
        fast_path_search(cfg, query, &mut calls_used, sent).await
    };
    let degraded_reason = match fast_result {
        Ok(response) => return succeed(response, calls_used),
        Err(SearchDelegateError::CapabilityUnsupported(reason)) => reason,
        Err(other) => return fail(other, calls_used),
    };

    if !cli_supports_query(query) {
        return fail(
            SearchDelegateError::CapabilityUnsupported("cli_filters_unsupported"),
            calls_used,
        );
    }
    if calls_used >= cfg.max_calls {
        return fail(SearchDelegateError::CallLimitReached, calls_used);
    }
    let cli_result = {
        let _lock = match lock_home(&cfg.codex_home).await {
            Ok(lock) => lock,
            Err(error) => return fail(error, calls_used),
        };
        calls_used += 1;
        sent.store(calls_used, Ordering::SeqCst);
        cli.search(
            &cfg.codex_home,
            &cfg.cwd,
            cfg.codex_executable.as_deref(),
            query,
            cfg.cli_timeout,
        )
        .await
    };
    match cli_result {
        Ok(mut response) => {
            response.provenance.degraded_from = Some(SearchChannelKind::DelegatedNative);
            response.provenance.degraded_reason = Some(degraded_reason.to_owned());
            response.provenance.extra_fee_possible = false;
            succeed(response, calls_used)
        }
        Err(SearchDelegateError::CapabilityUnsupported(cli_reason)) => {
            if !cfg.allow_extra_fee {
                return fail(
                    SearchDelegateError::CapabilityUnsupported(cli_reason),
                    calls_used,
                );
            }
            if calls_used >= cfg.max_calls {
                return fail(SearchDelegateError::CallLimitReached, calls_used);
            }
            let Some(metered) = metered else {
                return fail(
                    SearchDelegateError::Unavailable("metered_fallback_missing"),
                    calls_used,
                );
            };
            if !metered.supports_query(query) {
                return fail(
                    SearchDelegateError::CapabilityUnsupported("metered_filters_unsupported"),
                    calls_used,
                );
            }
            calls_used += 1;
            sent.store(calls_used, Ordering::SeqCst);
            match metered.search(query).await {
                Ok(mut response) => {
                    response.provenance.degraded_from = Some(SearchChannelKind::DelegatedNative);
                    response.provenance.degraded_reason = Some(cli_reason.to_owned());
                    response.provenance.extra_fee_possible = true;
                    succeed(response, calls_used)
                }
                Err(error) => fail(error, calls_used),
            }
        }
        Err(other) => fail(other, calls_used),
    }
}

async fn fast_path_search(
    cfg: &DelegatedSearchConfig,
    query: &SearchQuery,
    calls_used: &mut usize,
    sent: &AtomicUsize,
) -> Result<SearchResponse, SearchDelegateError> {
    if !cfg.fast_path_enabled || cfg.fast_path_url.trim().is_empty() {
        return Err(SearchDelegateError::CapabilityUnsupported(
            "fast_path_disabled",
        ));
    }
    let now = now_ms();
    if let Some(remaining_ms) = active_cooldown_ms(&cfg.codex_home, now) {
        return Err(SearchDelegateError::RateLimited {
            retry_after_ms: Some(remaining_ms),
        });
    }
    let auth = read_codex_auth(&cfg.codex_home).map_err(SearchDelegateError::AuthDenied)?;
    let Some(model) = codex_model(&cfg.codex_home) else {
        return Err(SearchDelegateError::CapabilityUnsupported(
            "fast_path_model_unknown",
        ));
    };
    let endpoint = Url::parse(&cfg.fast_path_url)
        .map_err(|_| SearchDelegateError::UpstreamError("invalid_endpoint"))?;
    let loopback = is_loopback(&endpoint);
    if endpoint.scheme() != "https" && !(endpoint.scheme() == "http" && loopback) {
        return Err(SearchDelegateError::UpstreamError("insecure_endpoint"));
    }
    let client = Client::builder()
        .redirect(Policy::none())
        .timeout(cfg.fast_path_timeout)
        .build()
        .map_err(|_| SearchDelegateError::UpstreamError("http_client_error"))?;
    if *calls_used >= cfg.max_calls {
        return Err(SearchDelegateError::CallLimitReached);
    }
    *calls_used += 1;
    sent.store(*calls_used, Ordering::SeqCst);
    let auth_header = Zeroizing::new(format!("Bearer {}", auth.access_token.as_str()));
    let mut request = client
        .post(endpoint)
        .header(AUTHORIZATION, auth_header.as_str())
        .header(ACCEPT, "application/json")
        .header(CONTENT_TYPE, "application/json")
        .body(fast_path_body(query, &model).to_string());
    if let Some(account_id) = &auth.account_id {
        request = request.header("ChatGPT-Account-Id", account_id);
    }
    let response = match timeout(cfg.fast_path_timeout, request.send()).await {
        Ok(Ok(response)) => response,
        Ok(Err(error)) if error.is_timeout() => {
            return Err(SearchDelegateError::UpstreamError("fast_path_timeout"));
        }
        Ok(Err(_)) => {
            return Err(SearchDelegateError::UpstreamError(
                "fast_path_network_error",
            ));
        }
        Err(_) => return Err(SearchDelegateError::UpstreamError("fast_path_timeout")),
    };
    let status = response.status();
    match status.as_u16() {
        400 => return Err(SearchDelegateError::ParameterRejected("fast_path_http_400")),
        422 => return Err(SearchDelegateError::ParameterRejected("fast_path_http_422")),
        401 => return Err(SearchDelegateError::AuthDenied("fast_path_http_401")),
        403 => return Err(SearchDelegateError::AuthDenied("fast_path_http_403")),
        429 => {
            let wait = parse_retry_after(response.headers().get(RETRY_AFTER), cfg.default_cooldown);
            let retry_after_ms = persist_cooldown(&cfg.codex_home, now_ms(), wait);
            return Err(SearchDelegateError::RateLimited {
                retry_after_ms: Some(retry_after_ms),
            });
        }
        404 => return Err(SearchDelegateError::UpstreamError("fast_path_http_404")),
        _ if !status.is_success() => {
            return Err(SearchDelegateError::UpstreamError("fast_path_http_error"));
        }
        _ => {}
    }
    let bytes = match timeout(cfg.fast_path_timeout, response.bytes()).await {
        Ok(Ok(bytes)) if bytes.len() <= MAX_RESPONSE_BYTES => bytes,
        Ok(Ok(_)) => return Err(SearchDelegateError::UpstreamError("fast_path_too_large")),
        Ok(Err(error)) if error.is_timeout() => {
            return Err(SearchDelegateError::UpstreamError("fast_path_timeout"));
        }
        Ok(Err(_)) => {
            return Err(SearchDelegateError::UpstreamError(
                "fast_path_network_error",
            ));
        }
        Err(_) => return Err(SearchDelegateError::UpstreamError("fast_path_timeout")),
    };
    parse_fast_path_body(&bytes, query, auth.access_token.as_str())
        .map_err(SearchDelegateError::UpstreamError)
}

#[derive(Deserialize)]
struct RawFastPath {
    output: String,
    /// Items of other kinds, such as a calculation, have no URL.
    #[serde(default)]
    results: Option<Vec<Value>>,
}

#[derive(Deserialize)]
struct RawCliAnswer {
    #[serde(default)]
    summary: Option<String>,
    results: Vec<RawCitation>,
}

#[derive(Deserialize)]
struct RawCitation {
    url: String,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    snippet: Option<String>,
    #[serde(default)]
    published_at: Option<String>,
}

fn parse_fast_path_body(
    bytes: &[u8],
    query: &SearchQuery,
    secret: &str,
) -> Result<SearchResponse, &'static str> {
    let parsed: Value = serde_json::from_slice(bytes).map_err(|_| "fast_path_invalid_json")?;
    let parsed: RawFastPath =
        serde_json::from_value(parsed).map_err(|_| "fast_path_shape_mismatch")?;
    // It reports some failures as text, with HTTP 200.
    if parsed.output.lines().any(|line| {
        [
            "Error parsing function call:",
            "Found no tool response.",
            "Internal Error (",
        ]
        .iter()
        .any(|failure| line.trim_start().starts_with(failure))
    }) {
        return Err("fast_path_search_failed");
    }
    let results = parsed.results.unwrap_or_default();
    let results = results
        .into_iter()
        .filter_map(|item| serde_json::from_value(item).ok())
        .collect();
    let summary = without_citation_marks(&parsed.output);
    if summary.trim().is_empty() {
        return Err("fast_path_empty");
    }
    answer(
        Some(&summary),
        results,
        query,
        secret,
        "fast_path_domain_filter_ignored",
    )
}

/// The answer of the CLI, which may stand in a code fence.
fn parse_cli_answer(
    text: &str,
    query: &SearchQuery,
    secret: &str,
) -> Result<SearchResponse, &'static str> {
    let text = text.trim();
    let text = text
        .strip_prefix("```json")
        .or_else(|| text.strip_prefix("```"))
        .and_then(|text| text.strip_suffix("```"))
        .unwrap_or(text);
    let parsed: RawCliAnswer =
        serde_json::from_str(text).map_err(|_| "codex_cli_shape_mismatch")?;
    answer(
        parsed.summary.as_deref(),
        parsed.results,
        query,
        secret,
        "codex_cli_domain_filter_ignored",
    )
}

fn answer(
    summary: Option<&str>,
    results: Vec<RawCitation>,
    query: &SearchQuery,
    secret: &str,
    ignored_filter_err: &'static str,
) -> Result<SearchResponse, &'static str> {
    let mut citations = sanitize_citations(results, query, secret, ignored_filter_err)?;
    if let Some(count) = query.count {
        citations.truncate(usize::try_from(count).unwrap_or(usize::MAX));
    }
    Ok(SearchResponse {
        summary: summary.map(|text| redact_and_cap(text, secret, MAX_SUMMARY_BYTES)),
        provenance: SearchProvenance {
            channel: SearchChannelKind::DelegatedNative,
            extra_fee_possible: false,
            degraded_from: None,
            degraded_reason: None,
            citations,
        },
    })
}

/// Drops the marks `U+E200 cite … U+E201`, which only the Codex client can resolve.
fn without_citation_marks(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find('\u{e200}') {
        out.push_str(&rest[..start]);
        let Some(end) = rest[start..].find('\u{e201}') else {
            return out;
        };
        rest = &rest[start + end + '\u{e201}'.len_utf8()..];
    }
    out.push_str(rest);
    out
}

fn sanitize_citations(
    raw: Vec<RawCitation>,
    query: &SearchQuery,
    secret: &str,
    ignored_filter_err: &'static str,
) -> Result<Vec<SearchCitation>, &'static str> {
    let cap = |text: &str| redact_and_cap(text, secret, MAX_TEXT_BYTES);
    let mut found_valid = false;
    let citations: Vec<SearchCitation> = raw
        .into_iter()
        .filter_map(|item| {
            let parsed = valid_citation_url(&item.url)?;
            let url = parsed.to_string();
            if !secret.is_empty() && url.contains(secret) {
                return None;
            }
            found_valid = true;
            if !is_wanted_citation_url(&parsed, query) {
                return None;
            }
            Some(SearchCitation {
                url,
                title: item.title.map(|text| cap(&text)),
                snippet: item.snippet.map(|text| cap(&text)),
                published_at: item.published_at.map(|text| cap(&text)),
            })
        })
        .take(MAX_CITATIONS)
        .collect();
    if citations.is_empty() && found_valid {
        return Err(ignored_filter_err);
    }
    Ok(citations)
}

fn is_wanted_citation_url(url: &Url, query: &SearchQuery) -> bool {
    let is_in = |domains: &[String]| domains.iter().any(|domain| is_under_domain(url, domain));
    (query.allowed_domains.is_empty() || is_in(&query.allowed_domains))
        && !is_in(&query.blocked_domains)
}

/// Matches `byok-device/src/search/adapter.rs` domain and optional path boundaries, plus
/// ASCII case-folding and trailing-dot stripping on hosts.
fn is_under_domain(url: &Url, domain: &str) -> bool {
    let domain = domain
        .trim()
        .trim_start_matches("*.")
        .trim_start_matches('.');
    let domain = match domain.split_once("://") {
        Some(_) => domain.to_owned(),
        None => format!("https://{domain}"),
    };
    let Ok(domain) = Url::parse(&domain) else {
        return false;
    };
    let (Some(host), Some(parent)) = (url.host_str(), domain.host_str()) else {
        return false;
    };
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    let parent = parent.trim_end_matches('.').to_ascii_lowercase();
    if host.is_empty() || parent.is_empty() {
        return false;
    }
    let path = domain.path().trim_end_matches('/');
    let on_host = host == parent
        || host
            .strip_suffix(&parent)
            .is_some_and(|rest| rest.ends_with('.'));
    on_host
        && url
            .path()
            .strip_prefix(path)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

fn valid_citation_url(raw: &str) -> Option<Url> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_TEXT_BYTES || trimmed.chars().any(char::is_control)
    {
        return None;
    }
    let parsed = Url::parse(trimmed).ok()?;
    if !matches!(parsed.scheme(), "https" | "http")
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.host().is_none()
    {
        return None;
    }
    Some(parsed)
}

fn redact_and_cap(text: &str, secret: &str, most: usize) -> String {
    let cleaned = if !secret.is_empty() {
        text.replace(secret, "[redacted]")
    } else {
        text.to_owned()
    };
    let end = cleaned.floor_char_boundary(most);
    cleaned[..end].to_owned()
}

fn is_loopback(url: &Url) -> bool {
    let host = url.host_str().unwrap_or_default();
    let address = host.trim_matches(['[', ']']).parse::<std::net::IpAddr>();
    let host = host.trim_end_matches('.');
    host == "localhost"
        || host.ends_with(".localhost")
        || address.is_ok_and(|addr| addr.to_canonical().is_loopback())
}

/// Production Tier-1 fallback using the official `oar` `codex` CLI in strict read-only mode
/// (matching `cli.rs` `CODEX.only_reads`).
#[derive(Debug, Default)]
pub(crate) struct OarCodexFallback;

#[async_trait]
impl CliFallback for OarCodexFallback {
    async fn search(
        &self,
        codex_home: &Path,
        cwd: &Path,
        executable: Option<&Path>,
        query: &SearchQuery,
        deadline: Duration,
    ) -> Result<SearchResponse, SearchDelegateError> {
        let err = SearchDelegateError::Unavailable;
        let codex_home_str = codex_home.to_str().ok_or(err("invalid_codex_home"))?;
        let mut probe = ProbeOptions::default();
        if let Some(exec) = executable {
            let exec_str = exec.to_str().ok_or(err("invalid_executable"))?;
            probe
                .env
                .insert(oar::executable_override("codex"), Some(exec_str.to_owned()));
        }
        let installation = oar::probe_installation("codex", &probe)
            .await
            .map_err(|_| err("codex_cli_unavailable"))?;
        if installation.command().is_err() {
            return Err(err("codex_cli_unavailable"));
        }
        let mut options = SessionOptions::new(cwd);
        options.launch_args = vec![
            "-c".into(),
            "features.shell_tool=false".into(),
            "-c".into(),
            "features.plugins=false".into(),
            "-c".into(),
            "features.apps=false".into(),
            "-c".into(),
            "features.memories=false".into(),
        ];
        if !query.allowed_domains.is_empty() {
            // A JSON array of strings is one in TOML too.
            options.launch_args.push("-c".into());
            options.launch_args.push(format!(
                "tools.web_search.allowed_domains={}",
                json!(query.allowed_domains)
            ));
        }
        options
            .env
            .insert("OAR_CODEX_SANDBOX".into(), Some("read-only".into()));
        options
            .env
            .insert("CODEX_HOME".into(), Some(codex_home_str.to_owned()));
        let runtime = oar::runtime("codex").map_err(|_| err("codex_cli_unavailable"))?;
        let session = runtime
            .session(&installation, options)
            .await
            .map_err(|_| err("codex_cli_start_failed"))?;
        let prompt = format!(
            "Use web search only (read-only) for the query below and return a JSON object \
             {{\"summary\": string, \"results\": [{{\"url\": string, \"title\": string, \"snippet\": string}}]}}.\nQuery: {}",
            query.query
        );
        let result = timeout(deadline, async {
            let run = session
                .prompt_and_wait(prompt)
                .await
                .map_err(|_| err("codex_cli_prompt_failed"))?;
            let PromptRun::Ended {
                outcome: TurnOutcome::Completed { .. },
                text_parts,
                ..
            } = run
            else {
                return Err(err("codex_cli_turn_failed"));
            };
            // Codex may first say in messages of their own what it is about to do.
            let text = text_parts.last().map_or("", |part| &part.text);
            let secret = read_codex_auth(codex_home)
                .map(|auth| auth.access_token)
                .unwrap_or_else(|_| Zeroizing::new(String::new()));
            parse_cli_answer(text, query, secret.as_str())
                .map_err(SearchDelegateError::UpstreamError)
        })
        .await;
        let _ = timeout(Duration::from_secs(3), session.dispose()).await;
        match result {
            Ok(res) => res,
            Err(_) => Err(err("codex_cli_timeout")),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    const SECRET_TOKEN: &str = "ey-secret-codex-oauth-token-987654";

    async fn mock_search_server(
        status: u16,
        body: &'static str,
        delay: Duration,
    ) -> (String, Arc<AtomicUsize>) {
        mock_search_server_with_headers(status, &[], body, delay).await
    }

    async fn mock_search_server_with_headers(
        status: u16,
        headers: &[(&'static str, &'static str)],
        body: &'static str,
        delay: Duration,
    ) -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_task = hits.clone();
        let extra_headers: String = headers
            .iter()
            .map(|(k, v)| format!("{k}: {v}\r\n"))
            .collect();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let hits = hits_task.clone();
                let extra_headers = extra_headers.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = stream.read(&mut buf).await;
                    hits.fetch_add(1, Ordering::SeqCst);
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    let reply = format!(
                        "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(reply.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        (format!("http://{addr}/alpha/search"), hits)
    }

    struct StubCli {
        calls: AtomicUsize,
        result: Result<SearchResponse, SearchDelegateError>,
    }

    #[async_trait]
    impl CliFallback for StubCli {
        async fn search(
            &self,
            _codex_home: &Path,
            _cwd: &Path,
            _executable: Option<&Path>,
            _query: &SearchQuery,
            _deadline: Duration,
        ) -> Result<SearchResponse, SearchDelegateError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.result.clone()
        }
    }

    struct StubMetered {
        calls: AtomicUsize,
        supports_filters: bool,
    }

    #[async_trait]
    impl MeteredFallback for StubMetered {
        fn supports_query(&self, query: &SearchQuery) -> bool {
            self.supports_filters || query.allowed_domains.is_empty()
        }

        async fn search(
            &self,
            _query: &SearchQuery,
        ) -> Result<SearchResponse, SearchDelegateError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(SearchResponse {
                summary: Some("metered ok".into()),
                provenance: SearchProvenance {
                    channel: SearchChannelKind::HttpPool,
                    extra_fee_possible: true,
                    degraded_from: None,
                    degraded_reason: None,
                    citations: Vec::new(),
                },
            })
        }
    }

    fn write_auth(dir: &Path) {
        let auth = json!({
            "tokens": {
                "access_token": SECRET_TOKEN,
                "account_id": "acct-123"
            }
        });
        std::fs::write(dir.join("auth.json"), auth.to_string()).unwrap();
        std::fs::write(dir.join("config.toml"), "model = \"chosen\"\n").unwrap();
    }

    fn sample_query() -> SearchQuery {
        SearchQuery {
            query: "rust search".into(),
            count: Some(3),
            allowed_domains: vec!["rust-lang.org".into()],
            blocked_domains: Vec::new(),
            recency_days: Some(7),
        }
    }

    /// One that the CLI can answer too.
    fn cli_query() -> SearchQuery {
        SearchQuery {
            recency_days: None,
            ..sample_query()
        }
    }

    #[tokio::test]
    async fn fast_path_returns_sanitized_provenance_without_leaking_token() {
        let dir = tempfile::tempdir().unwrap();
        write_auth(dir.path());
        let body = Box::leak(
            json!({
                "encrypted_output": null,
                "output": format!("found\u{e200}cite\u{e202}turn0search0\u{e201} with {SECRET_TOKEN}"),
                "results": [
                    { "type": "calculator_result", "ref_id": "turn0calc0" },
                    {
                        "type": "text_result",
                        "ref_id": "turn0search0",
                        "url": "https://doc.rust-lang.org/std/",
                        "title": "Rust std",
                        "snippet": format!("echo {SECRET_TOKEN}")
                    },
                    {
                        "url": "https://user:pass@evil.example/",
                        "title": "bad"
                    }
                ]
            })
            .to_string()
            .into_boxed_str(),
        );
        let (url, hits) = mock_search_server(200, body, Duration::ZERO).await;
        let mut cfg = DelegatedSearchConfig::new(
            dir.path().to_path_buf(),
            dir.path().to_path_buf(),
            true,
            false,
        );
        cfg.fast_path_url = url;
        let cli = StubCli {
            calls: AtomicUsize::new(0),
            result: Err(SearchDelegateError::Unavailable("unused")),
        };
        let metered = StubMetered {
            calls: AtomicUsize::new(0),
            supports_filters: true,
        };
        let response = execute_delegated_search(&cfg, &sample_query(), &cli, Some(&metered))
            .await
            .unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert_eq!(cli.calls.load(Ordering::SeqCst), 0);
        assert_eq!(metered.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            response.provenance.channel,
            SearchChannelKind::DelegatedNative
        );
        assert!(!response.provenance.extra_fee_possible);
        assert_eq!(response.provenance.degraded_from, None);
        assert_eq!(response.provenance.citations.len(), 1);
        assert_eq!(response.summary.as_deref(), Some("found with [redacted]"));
        assert!(!format!("{response:?}").contains(SECRET_TOKEN));
    }

    #[tokio::test]
    async fn fast_path_errors_fail_closed_with_zero_fallbacks_and_429_persists_cooldown() {
        let dir = tempfile::tempdir().unwrap();
        write_auth(dir.path());
        for (status, body, delay, expected) in [
            (
                404,
                "{}",
                Duration::ZERO,
                SearchDelegateError::UpstreamError("fast_path_http_404"),
            ),
            (
                400,
                "{}",
                Duration::ZERO,
                SearchDelegateError::ParameterRejected("fast_path_http_400"),
            ),
            (
                422,
                "{}",
                Duration::ZERO,
                SearchDelegateError::ParameterRejected("fast_path_http_422"),
            ),
            (
                401,
                "{}",
                Duration::ZERO,
                SearchDelegateError::AuthDenied("fast_path_http_401"),
            ),
            (
                403,
                "{}",
                Duration::ZERO,
                SearchDelegateError::AuthDenied("fast_path_http_403"),
            ),
            (
                200,
                "not json",
                Duration::ZERO,
                SearchDelegateError::UpstreamError("fast_path_invalid_json"),
            ),
            (
                200,
                r#"{"results":[]}"#,
                Duration::ZERO,
                SearchDelegateError::UpstreamError("fast_path_shape_mismatch"),
            ),
            (
                200,
                r#"{"output":""}"#,
                Duration::ZERO,
                SearchDelegateError::UpstreamError("fast_path_empty"),
            ),
            (
                200,
                r#"{"output":"Internal Error ()"}"#,
                Duration::ZERO,
                SearchDelegateError::UpstreamError("fast_path_search_failed"),
            ),
            (
                200,
                r#"{"output":"late"}"#,
                Duration::from_millis(1500),
                SearchDelegateError::UpstreamError("fast_path_timeout"),
            ),
        ] {
            let (url, hits) = mock_search_server(status, body, delay).await;
            let mut cfg = DelegatedSearchConfig::new(
                dir.path().to_path_buf(),
                dir.path().to_path_buf(),
                true,
                true,
            );
            cfg.fast_path_url = url;
            cfg.fast_path_timeout = Duration::from_millis(500);
            let cli = StubCli {
                calls: AtomicUsize::new(0),
                result: Ok(SearchResponse {
                    summary: Some("cli should not run".into()),
                    provenance: SearchProvenance {
                        channel: SearchChannelKind::DelegatedNative,
                        extra_fee_possible: false,
                        degraded_from: None,
                        degraded_reason: None,
                        citations: Vec::new(),
                    },
                }),
            };
            let metered = StubMetered {
                calls: AtomicUsize::new(0),
                supports_filters: true,
            };
            let err = execute_delegated_search(&cfg, &sample_query(), &cli, Some(&metered))
                .await
                .unwrap_err();
            assert_eq!(err, expected, "status={status}");
            assert_eq!(hits.load(Ordering::SeqCst), 1, "{expected:?}");
            assert_eq!(cli.calls.load(Ordering::SeqCst), 0);
            assert_eq!(metered.calls.load(Ordering::SeqCst), 0);
        }

        // Missing auth fails closed with zero fallbacks.
        let empty_home = tempfile::tempdir().unwrap();
        let (ok_url, ok_hits) = mock_search_server(200, r#"{"results":[]}"#, Duration::ZERO).await;
        let mut no_auth_cfg = DelegatedSearchConfig::new(
            empty_home.path().to_path_buf(),
            empty_home.path().to_path_buf(),
            true,
            true,
        );
        no_auth_cfg.fast_path_url = ok_url;
        let cli_unused = StubCli {
            calls: AtomicUsize::new(0),
            result: Err(SearchDelegateError::Unavailable("unused")),
        };
        let metered_unused = StubMetered {
            calls: AtomicUsize::new(0),
            supports_filters: true,
        };
        assert_eq!(
            execute_delegated_search(
                &no_auth_cfg,
                &sample_query(),
                &cli_unused,
                Some(&metered_unused)
            )
            .await,
            Err(SearchDelegateError::AuthDenied("missing_auth"))
        );
        assert_eq!(ok_hits.load(Ordering::SeqCst), 0);
        assert_eq!(cli_unused.calls.load(Ordering::SeqCst), 0);
        assert_eq!(metered_unused.calls.load(Ordering::SeqCst), 0);

        // 429 persists per-CODEX_HOME cooldown so subsequent calls fail before hitting upstream.
        let (rate_url, rate_hits) =
            mock_search_server_with_headers(429, &[("Retry-After", "30")], "{}", Duration::ZERO)
                .await;
        let mut rate_cfg = DelegatedSearchConfig::new(
            dir.path().to_path_buf(),
            dir.path().to_path_buf(),
            true,
            true,
        );
        rate_cfg.fast_path_url = rate_url;
        let first = execute_delegated_search(
            &rate_cfg,
            &sample_query(),
            &cli_unused,
            Some(&metered_unused),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            first,
            SearchDelegateError::RateLimited {
                retry_after_ms: Some(30_000)
            }
        ));
        let second = execute_delegated_search(
            &rate_cfg,
            &sample_query(),
            &cli_unused,
            Some(&metered_unused),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            second,
            SearchDelegateError::RateLimited {
                retry_after_ms: Some(ms)
            } if ms > 0 && ms <= 30_000
        ));
        assert_eq!(rate_hits.load(Ordering::SeqCst), 1);
        assert_eq!(cli_unused.calls.load(Ordering::SeqCst), 0);
        assert_eq!(metered_unused.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn explicit_capability_unsupported_degrades_with_filter_fee_and_budget_gates() {
        let dir = tempfile::tempdir().unwrap();
        write_auth(dir.path());
        let mut cfg = DelegatedSearchConfig::new(
            dir.path().to_path_buf(),
            dir.path().to_path_buf(),
            true,
            false,
        );
        cfg.fast_path_enabled = false;

        // CLI succeeds when fast-path explicitly unsupported and filters and call limit match.
        let cli_ok = StubCli {
            calls: AtomicUsize::new(0),
            result: Ok(SearchResponse {
                summary: Some("cli ok".into()),
                provenance: SearchProvenance {
                    channel: SearchChannelKind::DelegatedNative,
                    extra_fee_possible: false,
                    degraded_from: None,
                    degraded_reason: None,
                    citations: Vec::new(),
                },
            }),
        };
        let metered = StubMetered {
            calls: AtomicUsize::new(0),
            supports_filters: true,
        };
        let response = execute_delegated_search(&cfg, &cli_query(), &cli_ok, Some(&metered))
            .await
            .unwrap();
        assert_eq!(cli_ok.calls.load(Ordering::SeqCst), 1);
        assert_eq!(metered.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            response.provenance.degraded_from,
            Some(SearchChannelKind::DelegatedNative)
        );
        assert_eq!(
            response.provenance.degraded_reason.as_deref(),
            Some("fast_path_disabled")
        );

        // CLI filter mismatch fails closed without calling CLI or metered fallback.
        let cli_skip = StubCli {
            calls: AtomicUsize::new(0),
            result: Err(SearchDelegateError::CapabilityUnsupported(
                "cli_unsupported",
            )),
        };
        assert_eq!(
            execute_delegated_search(&cfg, &sample_query(), &cli_skip, Some(&metered)).await,
            Err(SearchDelegateError::CapabilityUnsupported(
                "cli_filters_unsupported"
            ))
        );
        assert_eq!(cli_skip.calls.load(Ordering::SeqCst), 0);
        assert_eq!(metered.calls.load(Ordering::SeqCst), 0);

        // CLI CapabilityUnsupported + allow_extra_fee == false forbids metered fallback.
        assert_eq!(
            execute_delegated_search(&cfg, &cli_query(), &cli_skip, Some(&metered)).await,
            Err(SearchDelegateError::CapabilityUnsupported(
                "cli_unsupported"
            ))
        );
        assert_eq!(cli_skip.calls.load(Ordering::SeqCst), 1);
        assert_eq!(metered.calls.load(Ordering::SeqCst), 0);

        // CLI non-capability error forbids metered fallback even when allow_extra_fee == true.
        cfg.allow_extra_fee = true;
        let cli_unavail = StubCli {
            calls: AtomicUsize::new(0),
            result: Err(SearchDelegateError::Unavailable("codex_cli_timeout")),
        };
        assert_eq!(
            execute_delegated_search(&cfg, &cli_query(), &cli_unavail, Some(&metered)).await,
            Err(SearchDelegateError::Unavailable("codex_cli_timeout"))
        );
        assert_eq!(metered.calls.load(Ordering::SeqCst), 0);

        // Metered filter mismatch fails closed even when allow_extra_fee == true.
        let metered_no_filters = StubMetered {
            calls: AtomicUsize::new(0),
            supports_filters: false,
        };
        assert_eq!(
            execute_delegated_search(&cfg, &cli_query(), &cli_skip, Some(&metered_no_filters))
                .await,
            Err(SearchDelegateError::CapabilityUnsupported(
                "metered_filters_unsupported"
            ))
        );
        assert_eq!(metered_no_filters.calls.load(Ordering::SeqCst), 0);

        // Reaching the call limit stops metered fallback.
        cfg.max_calls = 1;
        assert_eq!(
            execute_delegated_search(&cfg, &cli_query(), &cli_skip, Some(&metered)).await,
            Err(SearchDelegateError::CallLimitReached)
        );
        assert_eq!(metered.calls.load(Ordering::SeqCst), 0);

        // An authorized fallback within the call limit runs once and reports its fee class.
        cfg.max_calls = 2;
        let response = execute_delegated_search(&cfg, &cli_query(), &cli_skip, Some(&metered))
            .await
            .unwrap();
        assert_eq!(metered.calls.load(Ordering::SeqCst), 1);
        assert_eq!(response.provenance.channel, SearchChannelKind::HttpPool);
        assert!(response.provenance.extra_fee_possible);
        assert_eq!(
            response.provenance.degraded_from,
            Some(SearchChannelKind::DelegatedNative)
        );
    }

    #[test]
    fn the_body_is_that_of_codex_and_keeps_every_filter() {
        let query = SearchQuery {
            blocked_domains: vec!["example.com".into()],
            ..sample_query()
        };
        let mut body = fast_path_body(&query, "chosen");
        let id = body.as_object_mut().unwrap().remove("id").unwrap();
        assert!(!id.as_str().unwrap().is_empty());
        assert_eq!(
            body,
            json!({
                "model": "chosen",
                "commands": { "search_query": [{
                    "q": "rust search",
                    "recency": 7,
                    "domains": ["rust-lang.org"],
                }] },
                "settings": {
                    "filters": {
                        "allowed_domains": ["rust-lang.org"],
                        "blocked_domains": ["example.com"],
                    },
                    "allowed_callers": ["direct"],
                    "external_web_access": true,
                },
                "max_output_tokens": FAST_PATH_OUTPUT_TOKENS,
            })
        );
    }

    #[test]
    fn the_model_is_the_chosen_one_or_the_first_that_codex_offers() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(codex_model(dir.path()), None);
        let cache = json!({ "models": [
            { "slug": "hidden", "visibility": "hide", "priority": 0 },
            { "slug": "second", "visibility": "list", "priority": 2 },
            { "slug": "first", "visibility": "list", "priority": 1 },
        ]});
        std::fs::write(dir.path().join("models_cache.json"), cache.to_string()).unwrap();
        for (config, expected) in [
            ("", "first"),
            ("model = \"chosen\"", "chosen"),
            ("model = \"chosen\"\nmodel_provider = \"openai\"", "chosen"),
            ("model = \"local\"\nmodel_provider = \"ollama\"", "first"),
        ] {
            std::fs::write(dir.path().join("config.toml"), config).unwrap();
            assert_eq!(
                codex_model(dir.path()).as_deref(),
                Some(expected),
                "{config}"
            );
        }
    }

    #[tokio::test]
    async fn an_unknown_model_goes_to_the_cli_without_a_request() {
        let dir = tempfile::tempdir().unwrap();
        write_auth(dir.path());
        std::fs::remove_file(dir.path().join("config.toml")).unwrap();
        let (url, hits) = mock_search_server(200, r#"{"output":"x"}"#, Duration::ZERO).await;
        let mut cfg = DelegatedSearchConfig::new(
            dir.path().to_path_buf(),
            dir.path().to_path_buf(),
            true,
            false,
        );
        cfg.fast_path_url = url;
        let cli = StubCli {
            calls: AtomicUsize::new(0),
            result: parse_cli_answer(r#"{"results":[]}"#, &cli_query(), "")
                .map_err(SearchDelegateError::UpstreamError),
        };
        let response = execute_delegated_search(&cfg, &cli_query(), &cli, None)
            .await
            .unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        assert_eq!(cli.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            response.provenance.degraded_reason.as_deref(),
            Some("fast_path_model_unknown")
        );
    }

    #[test]
    fn the_answer_of_the_cli_is_cut_to_the_count_and_must_have_the_shape() {
        let query = SearchQuery {
            count: Some(1),
            ..cli_query()
        };
        let text = "```json\n{\"summary\":\"s\",\"results\":[{\"url\":\"https://rust-lang.org/a\"},{\"url\":\"https://rust-lang.org/b\"}]}\n```";
        let response = parse_cli_answer(text, &query, "").unwrap();
        assert_eq!(response.summary.as_deref(), Some("s"));
        assert_eq!(response.provenance.citations.len(), 1);
        for text in ["", "I could not search."] {
            assert_eq!(
                parse_cli_answer(text, &query, ""),
                Err("codex_cli_shape_mismatch")
            );
        }
    }

    /// Answers as Codex 0.180.0 did to a search with the domains `docs.rs` and `tokio.rs`.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn the_answer_of_the_cli_is_its_last_message() {
        use std::os::unix::fs::PermissionsExt as _;

        const ANSWER: &str = r#"{
  "summary": "Tokio is an asynchronous Rust runtime.",
  "results": [
    {
      "url": "https://docs.rs/tokio/latest/tokio/runtime/index.html",
      "title": "tokio::runtime - Rust",
      "snippet": "Official runtime module documentation covering scheduler selection."
    },
    {
      "url": "https://tokio.rs/tokio/topics/bridging",
      "title": "Bridging with sync code | Tokio - An asynchronous Rust runtime",
      "snippet": "Official guide to integrating asynchronous Tokio operations."
    }
  ]
}"#;
        let dir = tempfile::tempdir().unwrap();
        let codex = dir.path().join("codex");
        let script = r#"#!/bin/sh
case "$*" in
--version) echo 'codex-cli 0.180.0'; exit ;;
'app-server --help') echo 'Usage: codex app-server'; exit ;;
esac
while read -r line; do
    id=$(printf '%s' "$line" | sed -E 's/^.*"id":([0-9]+).*$/\1/')
    case "$line" in
    *'"method":"initialize"'*) echo "{\"id\":$id,\"result\":{}}" ;;
    *'"method":"thread/start"'*)
        echo "{\"id\":$id,\"result\":{\"thread\":{\"id\":\"thread\"},\"model\":\"test\"}}" ;;
    *'"method":"turn/start"'*)
        echo "{\"id\":$id,\"result\":{\"turn\":{\"id\":\"turn\"}}}"
        cat "${0%/*}/turn" ;;
    esac
done
"#;
        std::fs::write(&codex, script).unwrap();
        std::fs::set_permissions(&codex, std::fs::Permissions::from_mode(0o755)).unwrap();

        let message = |id: &str, phase: &str, text: &str| {
            let item = |text: &str| json!({"type": "agentMessage", "id": id, "text": text, "phase": phase});
            [
                ("item/started", json!({"item": item("")})),
                (
                    "item/agentMessage/delta",
                    json!({"itemId": id, "delta": text}),
                ),
                ("item/completed", json!({"item": item(text)})),
            ]
        };
        let announcement = message(
            "msg_1",
            "commentary",
            "I’ll search for Tokio’s official runtime documentation and check the links.",
        );
        let search = async |status: &str| {
            let started = json!({"turn": {"id": "turn", "status": "inProgress", "items": []}});
            let ended = json!({"turn": {"id": "turn", "status": status, "items": []}});
            let frames = [("turn/started", started)]
                .into_iter()
                .chain(announcement.clone())
                .chain(message("msg_2", "final_answer", ANSWER))
                .chain([("turn/completed", ended)])
                .map(|(method, mut params)| {
                    params["threadId"] = json!("thread");
                    params["turnId"] = json!("turn");
                    format!("{}\n", json!({"method": method, "params": params}))
                });
            std::fs::write(dir.path().join("turn"), frames.collect::<String>()).unwrap();
            let query = SearchQuery {
                allowed_domains: vec!["docs.rs".into(), "tokio.rs".into()],
                ..cli_query()
            };
            OarCodexFallback
                .search(
                    dir.path(),
                    dir.path(),
                    Some(&codex),
                    &query,
                    CLI_FALLBACK_TIMEOUT,
                )
                .await
        };

        let response = search("completed").await.unwrap();
        assert_eq!(
            response.summary.as_deref(),
            Some("Tokio is an asynchronous Rust runtime.")
        );
        let citations = response.provenance.citations.iter();
        assert_eq!(
            citations.map(|citation| &*citation.url).collect::<Vec<_>>(),
            [
                "https://docs.rs/tokio/latest/tokio/runtime/index.html",
                "https://tokio.rs/tokio/topics/bridging",
            ]
        );
        assert_eq!(
            search("failed").await,
            Err(SearchDelegateError::Unavailable("codex_cli_turn_failed"))
        );
    }

    #[test]
    fn a_cooldown_that_has_ended_no_longer_counts() {
        let dir = tempfile::tempdir().unwrap();
        persist_cooldown(dir.path(), 1_000, Duration::from_secs(1));
        assert_eq!(active_cooldown_ms(dir.path(), 1_500), Some(500));
        assert_eq!(active_cooldown_ms(dir.path(), 2_000), None);
        assert_eq!(active_cooldown_ms(dir.path(), 3_000), None);
    }

    #[test]
    fn citation_domain_filter_enforces_boundary_case_trailing_dot_and_blocked_precedence() {
        let query = SearchQuery {
            query: "example".into(),
            count: Some(4),
            allowed_domains: vec!["Example.COM.".into(), "docs.org/guide".into()],
            blocked_domains: vec!["blocked.example.com".into()],
            recency_days: None,
        };
        let urls = [
            "https://badexample.com/",
            "https://example.com.evil.net/",
            "https://blocked.example.com/",
            "https://sub.blocked.example.com/",
            "https://docs.org/guidelines",
            "https://EXAMPLE.COM./root",
            "https://sub.example.com/page",
            "https://docs.org/guide/start",
        ];
        let results: Vec<_> = urls.iter().map(|url| json!({ "url": url })).collect();
        let fast = json!({ "output": "ok", "results": results }).to_string();
        let fast_urls: Vec<_> = parse_fast_path_body(fast.as_bytes(), &query, "")
            .unwrap()
            .provenance
            .citations
            .into_iter()
            .map(|c| c.url)
            .collect();
        assert_eq!(
            fast_urls,
            vec![
                "https://example.com./root",
                "https://sub.example.com/page",
                "https://docs.org/guide/start",
            ]
        );

        let cli = json!({ "summary": "ok", "results": results }).to_string();
        let cli_urls: Vec<_> = parse_cli_answer(&cli, &query, "")
            .unwrap()
            .provenance
            .citations
            .into_iter()
            .map(|c| c.url)
            .collect();
        assert_eq!(cli_urls, fast_urls);

        // Root/dot-only domain filters must never match arbitrary hosts.
        let dot_query = SearchQuery {
            allowed_domains: vec![".".into()],
            ..query.clone()
        };
        assert_eq!(
            parse_fast_path_body(fast.as_bytes(), &dot_query, ""),
            Err("fast_path_domain_filter_ignored")
        );

        // Filtering runs before MAX_CITATIONS capping and query.count truncation.
        let mut padded: Vec<_> = (0..MAX_CITATIONS)
            .map(|i| json!({ "url": format!("https://other.example/{i}") }))
            .collect();
        padded.push(json!({ "url": "https://ok.example.com/kept" }));
        let padded_body = json!({ "output": "ok", "results": padded }).to_string();
        let one_query = SearchQuery {
            count: Some(1),
            ..query.clone()
        };
        let kept = parse_fast_path_body(padded_body.as_bytes(), &one_query, "").unwrap();
        assert_eq!(
            kept.provenance.citations[0].url,
            "https://ok.example.com/kept"
        );

        // Wildcard prefix and bare blocked-domain precedence match adapter.rs.
        let blocked_exact = SearchQuery {
            allowed_domains: vec!["*.example.com".into()],
            blocked_domains: vec!["example.com".into()],
            ..one_query
        };
        let only_blocked =
            json!({ "summary": "ok", "results": [{ "url": "https://sub.example.com/" }] })
                .to_string();
        assert_eq!(
            parse_cli_answer(&only_blocked, &blocked_exact, ""),
            Err("codex_cli_domain_filter_ignored")
        );
    }

    #[tokio::test]
    async fn fast_path_all_disallowed_citations_fail_closed_with_zero_fallbacks() {
        let dir = tempfile::tempdir().unwrap();
        write_auth(dir.path());
        let body = Box::leak(
            json!({
                "output": "summary from disallowed sites",
                "results": [
                    { "url": "https://badexample.com/a", "title": "Bad" },
                    { "url": "https://blocked.example.com/b", "title": "Blocked" }
                ]
            })
            .to_string()
            .into_boxed_str(),
        );
        let (url, hits) = mock_search_server(200, body, Duration::ZERO).await;
        let mut cfg = DelegatedSearchConfig::new(
            dir.path().to_path_buf(),
            dir.path().to_path_buf(),
            true,
            true,
        );
        cfg.fast_path_url = url;
        let query = SearchQuery {
            query: "example".into(),
            count: Some(3),
            allowed_domains: vec!["example.com".into()],
            blocked_domains: vec!["blocked.example.com".into()],
            recency_days: None,
        };
        let cli = StubCli {
            calls: AtomicUsize::new(0),
            result: Err(SearchDelegateError::Unavailable("unused")),
        };
        let metered = StubMetered {
            calls: AtomicUsize::new(0),
            supports_filters: true,
        };
        let err = execute_delegated_search(&cfg, &query, &cli, Some(&metered))
            .await
            .unwrap_err();
        assert_eq!(
            err,
            SearchDelegateError::UpstreamError("fast_path_domain_filter_ignored")
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert_eq!(cli.calls.load(Ordering::SeqCst), 0);
        assert_eq!(metered.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn cancelling_while_waiting_for_cli_lock_reports_zero_sent_calls() {
        let dir = tempfile::tempdir().unwrap();
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.path().join(LOCK_FILE))
            .unwrap();
        lock.try_lock().unwrap();
        let mut cfg = DelegatedSearchConfig::new(
            dir.path().to_path_buf(),
            dir.path().to_path_buf(),
            true,
            false,
        );
        cfg.fast_path_enabled = false;
        let cli = StubCli {
            calls: AtomicUsize::new(0),
            result: Err(SearchDelegateError::Unavailable("unused")),
        };
        let sent = AtomicUsize::new(0);
        let timed_out = timeout(
            Duration::from_millis(120),
            execute_delegated_search_observed(&cfg, &cli_query(), &cli, None, &sent),
        )
        .await;
        assert!(timed_out.is_err());
        assert_eq!(sent.load(Ordering::SeqCst), 0);
        assert_eq!(cli.calls.load(Ordering::SeqCst), 0);
    }
}
