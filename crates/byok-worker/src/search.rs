//! Local ChatGPT native search delegation over an `oar`-managed isolated `CODEX_HOME`
//! (`ADR-0024` §3.2 Channel 2).
//!
//! Single credential authority: this module reads only `tokens.access_token` from the isolated
//! `CODEX_HOME/auth.json` inside `byok-worker` memory (`Zeroizing<String>`), never implements a
//! second OAuth login/refresh loop, never reads Claude/Antigravity credential stores, and never
//! lets token bytes leave this process (`I9`, `ADR-0066 D8.1`).
//!
//! Degradation order:
//! 1. Zero-turn `web.run` (`/alpha/search`) fast-path (explicitly degradable).
//! 2. Official `oar` `codex` CLI read-only single-turn `web_search` fallback on `404`/`4xx`/`5xx`,
//!    timeout, network failure, missing token, or response shape mismatch.
//! 3. Optional metered fallback (Channel 3 / Channel 4) **only** when `allow_extra_fee == true`.

use async_trait::async_trait;
use byok_runtime::{
    SearchChannelKind, SearchCitation, SearchProvenance, SearchQuery, SearchResponse,
};
use oar::{EventBody, Input, ProbeOptions, ResponseBody, SessionOptions};
use reqwest::Client;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use reqwest::redirect::Policy;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;
use tokio::time::timeout;
use url::Url;
use zeroize::Zeroizing;

pub(crate) const DEFAULT_FAST_PATH_URL: &str = "https://chatgpt.com/backend-api/codex/alpha/search";
const FAST_PATH_TIMEOUT: Duration = Duration::from_secs(5);
const CLI_FALLBACK_TIMEOUT: Duration = Duration::from_secs(45);
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_CITATIONS: usize = 20;
const MAX_TEXT_BYTES: usize = 4096;

/// Errors returned by Channel 2 delegation (never contain token bytes or raw upstream bodies).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SearchDelegateError {
    InvalidQuery(&'static str),
    Disabled,
    Unavailable(&'static str),
}

impl std::fmt::Display for SearchDelegateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidQuery(reason) => write!(f, "invalid search query: {reason}"),
            Self::Disabled => f.write_str("delegated native search is not enabled"),
            Self::Unavailable(reason) => {
                write!(f, "delegated native search is unavailable: {reason}")
            }
        }
    }
}

impl std::error::Error for SearchDelegateError {}

/// Configuration for one Channel 2 delegated search call.
#[derive(Clone, Debug)]
pub(crate) struct DelegatedSearchConfig {
    pub codex_home: PathBuf,
    pub cwd: PathBuf,
    pub allow_delegated_native: bool,
    pub allow_extra_fee: bool,
    pub fast_path_url: String,
    pub fast_path_timeout: Duration,
    pub cli_timeout: Duration,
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
            fast_path_url: DEFAULT_FAST_PATH_URL.to_owned(),
            fast_path_timeout: FAST_PATH_TIMEOUT,
            cli_timeout: CLI_FALLBACK_TIMEOUT,
            codex_executable: None,
        }
    }
}

/// Fallback invoked when the fast-path fails (production uses `oar` `codex` CLI read-only mode).
#[async_trait]
pub(crate) trait CliFallback: Send + Sync {
    async fn search(
        &self,
        codex_home: &Path,
        cwd: &Path,
        executable: Option<&Path>,
        query: &SearchQuery,
        deadline: Duration,
    ) -> Result<SearchResponse, &'static str>;
}

/// Optional metered fallback (Channel 3 or Channel 4), invoked strictly when `allow_extra_fee`.
#[async_trait]
pub(crate) trait MeteredFallback: Send + Sync {
    async fn search(&self, query: &SearchQuery) -> Result<SearchResponse, &'static str>;
}

/// Per-`CODEX_HOME` single-flight async lock serializing concurrent Channel 2 operations.
fn home_lock(codex_home: &Path) -> Arc<tokio::sync::Mutex<()>> {
    static LOCKS: OnceLock<Mutex<BTreeMap<PathBuf, Arc<tokio::sync::Mutex<()>>>>> = OnceLock::new();
    let key = codex_home
        .canonicalize()
        .unwrap_or_else(|_| codex_home.to_path_buf());
    let map = LOCKS.get_or_init(Mutex::default);
    let mut guard = map.lock().unwrap_or_else(PoisonError::into_inner);
    guard
        .entry(key)
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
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

/// Executes Channel 2 search with single-flight `CODEX_HOME` locking, degradable `web.run`
/// fast-path, automatic `oar` `codex` CLI read-only fallback, and `allow_extra_fee` gating.
pub(crate) async fn execute_delegated_search(
    cfg: &DelegatedSearchConfig,
    query: &SearchQuery,
    cli: &dyn CliFallback,
    metered: Option<&dyn MeteredFallback>,
) -> Result<SearchResponse, SearchDelegateError> {
    query
        .validate()
        .map_err(SearchDelegateError::InvalidQuery)?;
    if !cfg.allow_delegated_native {
        return Err(SearchDelegateError::Disabled);
    }

    let lock = home_lock(&cfg.codex_home);
    let fast_result = {
        let _guard = lock.lock().await;
        fast_path_search(cfg, query).await
    };
    let degraded_reason = match fast_result {
        Ok(response) => return Ok(response),
        Err(reason) => reason,
    };

    let cli_result = {
        let _guard = lock.lock().await;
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
            Ok(response)
        }
        Err(cli_reason) => {
            if !cfg.allow_extra_fee {
                return Err(SearchDelegateError::Unavailable(cli_reason));
            }
            let Some(metered) = metered else {
                return Err(SearchDelegateError::Unavailable("metered_fallback_missing"));
            };
            let mut response = metered
                .search(query)
                .await
                .map_err(SearchDelegateError::Unavailable)?;
            response.provenance.degraded_from = Some(SearchChannelKind::DelegatedNative);
            response.provenance.degraded_reason = Some(cli_reason.to_owned());
            response.provenance.extra_fee_possible = true;
            Ok(response)
        }
    }
}

async fn fast_path_search(
    cfg: &DelegatedSearchConfig,
    query: &SearchQuery,
) -> Result<SearchResponse, &'static str> {
    let auth = read_codex_auth(&cfg.codex_home)?;
    let endpoint = Url::parse(&cfg.fast_path_url).map_err(|_| "invalid_endpoint")?;
    let loopback = is_loopback(&endpoint);
    if endpoint.scheme() != "https" && !(endpoint.scheme() == "http" && loopback) {
        return Err("insecure_endpoint");
    }
    let client = Client::builder()
        .redirect(Policy::none())
        .timeout(cfg.fast_path_timeout)
        .build()
        .map_err(|_| "http_client_error")?;
    let mut body = json!({ "query": query.query });
    if let Some(count) = query.count {
        body["count"] = json!(count);
    }
    if !query.allowed_domains.is_empty() {
        body["allowedDomains"] = json!(query.allowed_domains);
    }
    if !query.blocked_domains.is_empty() {
        body["blockedDomains"] = json!(query.blocked_domains);
    }
    if let Some(days) = query.recency_days {
        body["recencyDays"] = json!(days);
    }
    let auth_header = Zeroizing::new(format!("Bearer {}", auth.access_token.as_str()));
    let mut request = client
        .post(endpoint)
        .header(AUTHORIZATION, auth_header.as_str())
        .header(ACCEPT, "application/json")
        .header(CONTENT_TYPE, "application/json")
        .body(body.to_string());
    if let Some(account_id) = &auth.account_id {
        request = request.header("ChatGPT-Account-Id", account_id);
    }
    let response = match timeout(cfg.fast_path_timeout, request.send()).await {
        Ok(Ok(response)) => response,
        Ok(Err(error)) if error.is_timeout() => return Err("fast_path_timeout"),
        Ok(Err(_)) => return Err("fast_path_network_error"),
        Err(_) => return Err("fast_path_timeout"),
    };
    let status = response.status();
    if status.as_u16() == 404 {
        return Err("fast_path_http_404");
    }
    if status.is_client_error() {
        return Err("fast_path_http_4xx");
    }
    if !status.is_success() {
        return Err("fast_path_http_error");
    }
    let bytes = match timeout(cfg.fast_path_timeout, response.bytes()).await {
        Ok(Ok(bytes)) if bytes.len() <= MAX_RESPONSE_BYTES => bytes,
        Ok(Ok(_)) => return Err("fast_path_too_large"),
        Ok(Err(error)) if error.is_timeout() => return Err("fast_path_timeout"),
        Ok(Err(_)) => return Err("fast_path_network_error"),
        Err(_) => return Err("fast_path_timeout"),
    };
    parse_fast_path_body(&bytes, auth.access_token.as_str())
}

#[derive(Deserialize)]
struct RawFastPath {
    #[serde(default)]
    summary: Option<String>,
    results: Option<Vec<RawCitation>>,
}

#[derive(Deserialize)]
struct RawCitation {
    url: String,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    snippet: Option<String>,
    #[serde(default, alias = "published_at")]
    published_at: Option<String>,
}

fn parse_fast_path_body(bytes: &[u8], secret: &str) -> Result<SearchResponse, &'static str> {
    let parsed: RawFastPath =
        serde_json::from_slice(bytes).map_err(|_| "fast_path_invalid_json")?;
    let Some(raw_results) = parsed.results else {
        return Err("fast_path_shape_mismatch");
    };
    let citations = sanitize_citations(raw_results, secret);
    let summary = parsed.summary.map(|text| redact_and_cap(&text, secret));
    Ok(SearchResponse {
        summary,
        provenance: SearchProvenance {
            channel: SearchChannelKind::DelegatedNative,
            extra_fee_possible: false,
            degraded_from: None,
            degraded_reason: None,
            citations,
        },
    })
}

fn sanitize_citations(raw: Vec<RawCitation>, secret: &str) -> Vec<SearchCitation> {
    raw.into_iter()
        .filter_map(|item| {
            let url = valid_citation_url(&item.url)?;
            if !secret.is_empty() && url.contains(secret) {
                return None;
            }
            Some(SearchCitation {
                url,
                title: item.title.map(|text| redact_and_cap(&text, secret)),
                snippet: item.snippet.map(|text| redact_and_cap(&text, secret)),
                published_at: item.published_at.map(|text| redact_and_cap(&text, secret)),
            })
        })
        .take(MAX_CITATIONS)
        .collect()
}

fn valid_citation_url(raw: &str) -> Option<String> {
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
    Some(parsed.to_string())
}

fn redact_and_cap(text: &str, secret: &str) -> String {
    let cleaned = if !secret.is_empty() {
        text.replace(secret, "[redacted]")
    } else {
        text.to_owned()
    };
    let end = cleaned.floor_char_boundary(MAX_TEXT_BYTES);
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
    ) -> Result<SearchResponse, &'static str> {
        let codex_home_str = codex_home.to_str().ok_or("invalid_codex_home")?;
        let mut probe = ProbeOptions::default();
        if let Some(exec) = executable {
            let exec_str = exec.to_str().ok_or("invalid_executable")?;
            probe
                .env
                .insert(oar::executable_override("codex"), Some(exec_str.to_owned()));
        }
        let installation = oar::probe_installation("codex", &probe)
            .await
            .map_err(|_| "codex_cli_unavailable")?;
        if installation.command().is_err() {
            return Err("codex_cli_unavailable");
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
        options
            .env
            .insert("OAR_CODEX_SANDBOX".into(), Some("read-only".into()));
        options
            .env
            .insert("CODEX_HOME".into(), Some(codex_home_str.to_owned()));
        let runtime = oar::runtime("codex").map_err(|_| "codex_cli_unavailable")?;
        let session = runtime
            .session(&installation, options)
            .await
            .map_err(|_| "codex_cli_start_failed")?;
        let prompt = format!(
            "Use web search only (read-only) for the query below and return a JSON object \
             {{\"summary\": string, \"results\": [{{\"url\": string, \"title\": string, \"snippet\": string}}]}}.\nQuery: {}",
            query.query
        );
        let result = timeout(deadline, async {
            let mut records = session
                .raw_events(Some(&session.start()))
                .map_err(|_| "codex_cli_stream_failed")?;
            session
                .prompt(Input::new(&prompt))
                .await
                .map_err(|_| "codex_cli_prompt_failed")?;
            let mut text = String::new();
            let mut done = false;
            while let Some(record) = records.recv().await {
                for event in record.events() {
                    if let EventBody::TextDelta { text: delta, .. } = event {
                        if text.len() < MAX_RESPONSE_BYTES {
                            text.push_str(delta);
                        }
                    } else if matches!(event, EventBody::TurnEnded { .. }) {
                        done = true;
                    }
                }
                if done || matches!(record.response(), Some(ResponseBody::Exited { .. })) {
                    break;
                }
            }
            let secret = read_codex_auth(codex_home)
                .map(|auth| auth.access_token)
                .unwrap_or_else(|_| Zeroizing::new(String::new()));
            let trimmed = text.trim();
            if let Ok(parsed) = parse_fast_path_body(trimmed.as_bytes(), secret.as_str()) {
                return Ok(parsed);
            }
            Ok(SearchResponse {
                summary: Some(redact_and_cap(trimmed, secret.as_str())),
                provenance: SearchProvenance {
                    channel: SearchChannelKind::DelegatedNative,
                    extra_fee_possible: false,
                    degraded_from: None,
                    degraded_reason: None,
                    citations: Vec::new(),
                },
            })
        })
        .await;
        let _ = timeout(Duration::from_secs(3), session.dispose()).await;
        match result {
            Ok(res) => res,
            Err(_) => Err("codex_cli_timeout"),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    const SECRET_TOKEN: &str = "ey-secret-codex-oauth-token-987654";

    async fn mock_search_server(
        status: u16,
        body: &'static str,
        delay: Duration,
    ) -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_task = hits.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let hits = hits_task.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = stream.read(&mut buf).await;
                    hits.fetch_add(1, Ordering::SeqCst);
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    let reply = format!(
                        "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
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
        result: Result<SearchResponse, &'static str>,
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
        ) -> Result<SearchResponse, &'static str> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.result.clone()
        }
    }

    struct StubMetered {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl MeteredFallback for StubMetered {
        async fn search(&self, _query: &SearchQuery) -> Result<SearchResponse, &'static str> {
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

    #[tokio::test]
    async fn fast_path_returns_sanitized_provenance_without_leaking_token() {
        let dir = tempfile::tempdir().unwrap();
        write_auth(dir.path());
        let body = Box::leak(
            json!({
                "summary": format!("found with {SECRET_TOKEN}"),
                "results": [
                    {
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
            result: Err("unused"),
        };
        let metered = StubMetered {
            calls: AtomicUsize::new(0),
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
        assert!(!format!("{response:?}").contains(SECRET_TOKEN));
    }

    #[tokio::test]
    async fn fast_path_failures_degrade_to_cli_and_gate_extra_fee() {
        let dir = tempfile::tempdir().unwrap();
        write_auth(dir.path());
        for (status, body, delay, expected_reason) in [
            (404, "{}", Duration::ZERO, "fast_path_http_404"),
            (422, "{}", Duration::ZERO, "fast_path_http_4xx"),
            (200, "not json", Duration::ZERO, "fast_path_invalid_json"),
            (
                200,
                r#"{"summary":"no results field"}"#,
                Duration::ZERO,
                "fast_path_shape_mismatch",
            ),
            (
                200,
                r#"{"results":[]}"#,
                Duration::from_millis(250),
                "fast_path_timeout",
            ),
        ] {
            let (url, _) = mock_search_server(status, body, delay).await;
            let mut cfg = DelegatedSearchConfig::new(
                dir.path().to_path_buf(),
                dir.path().to_path_buf(),
                true,
                false,
            );
            cfg.fast_path_url = url;
            cfg.fast_path_timeout = Duration::from_millis(60);
            let cli = StubCli {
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
            };
            let response = execute_delegated_search(&cfg, &sample_query(), &cli, Some(&metered))
                .await
                .unwrap();
            assert_eq!(cli.calls.load(Ordering::SeqCst), 1);
            assert_eq!(metered.calls.load(Ordering::SeqCst), 0);
            assert_eq!(
                response.provenance.degraded_from,
                Some(SearchChannelKind::DelegatedNative)
            );
            assert_eq!(
                response.provenance.degraded_reason.as_deref(),
                Some(expected_reason)
            );
        }

        // When CLI fallback fails and allow_extra_fee == false, metered fallback MUST NOT run.
        let (url, _) = mock_search_server(404, "{}", Duration::ZERO).await;
        let mut cfg = DelegatedSearchConfig::new(
            dir.path().to_path_buf(),
            dir.path().to_path_buf(),
            true,
            false,
        );
        cfg.fast_path_url = url.clone();
        let cli_fail = StubCli {
            calls: AtomicUsize::new(0),
            result: Err("codex_cli_unavailable"),
        };
        let metered = StubMetered {
            calls: AtomicUsize::new(0),
        };
        assert_eq!(
            execute_delegated_search(&cfg, &sample_query(), &cli_fail, Some(&metered)).await,
            Err(SearchDelegateError::Unavailable("codex_cli_unavailable"))
        );
        assert_eq!(metered.calls.load(Ordering::SeqCst), 0);

        // Only when allow_extra_fee == true may metered fallback execute.
        cfg.allow_extra_fee = true;
        let response = execute_delegated_search(&cfg, &sample_query(), &cli_fail, Some(&metered))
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

    #[tokio::test]
    async fn concurrent_delegations_serialize_on_same_codex_home_lock() {
        let dir = tempfile::tempdir().unwrap();
        let lock_a = home_lock(dir.path());
        let lock_b = home_lock(&dir.path().canonicalize().unwrap());
        assert!(Arc::ptr_eq(&lock_a, &lock_b));
        let active = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..4 {
            let lock = home_lock(dir.path());
            let active = active.clone();
            let max_seen = max_seen.clone();
            tasks.push(tokio::spawn(async move {
                let _guard = lock.lock().await;
                let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                max_seen.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(20)).await;
                active.fetch_sub(1, Ordering::SeqCst);
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(max_seen.load(Ordering::SeqCst), 1);
    }
}
