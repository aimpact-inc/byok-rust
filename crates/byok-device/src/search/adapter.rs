//! What each HTTP search service calls the parts of a query and of its answer (`ADR-0024` §3.2
//! Channel 3).
//!
//! A filter that a service cannot take is refused before anything is sent, so that the pool can go
//! on to one that can. Domain filters are checked again on the answer, because two services take
//! them only as words of the query and three do not take both lists at once.

use super::{SearchCitation, SearchKeys, SearchQuery, SearchToolProvider, redact_secrets};
use crate::connection::time;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Client, RequestBuilder};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime};
use url::Url;

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// Why a provider request could not be built before sending anything over HTTP.
#[derive(Debug)]
pub(super) enum RequestError {
    /// Invalid user/query input or clock range; fail closed instead of trying another provider.
    InvalidQuery(String),
    /// Filter unsupported by this provider; the pool may advance to another provider without sending.
    UnsupportedFilter(String),
}

/// One query for one service.
pub(super) fn request(
    client: &Client,
    provider: SearchToolProvider,
    endpoint: &str,
    key: Option<&str>,
    query: &SearchQuery,
    count: u32,
) -> Result<RequestBuilder, RequestError> {
    let (allowed, blocked) = (&query.allowed_domains, &query.blocked_domains);
    if allowed
        .iter()
        .chain(blocked)
        .any(|domain| !is_plain(domain))
    {
        return Err(RequestError::InvalidQuery(
            "a domain filter is not a domain".into(),
        ));
    }
    let since = query
        .recency_days
        .map(since)
        .transpose()
        .map_err(RequestError::InvalidQuery)?;
    let post = |body: &Value| {
        let request = client.post(endpoint);
        request
            .header(CONTENT_TYPE, "application/json")
            .body(body.to_string())
    };
    let request = match provider {
        SearchToolProvider::Tavily => {
            let mut body = json!({
                "query": query.query,
                "max_results": count,
                "include_published_date": true,
            });
            set(&mut body, "include_domains", allowed);
            set(&mut body, "exclude_domains", blocked);
            if let Some(since) = since {
                body["start_date"] = json!(since.iso());
            }
            post(&body)
        }
        SearchToolProvider::Exa => {
            let mut body = json!({
                "query": query.query,
                "numResults": count,
                // Without it the results have no text at all.
                "contents": { "highlights": true },
            });
            set(&mut body, "includeDomains", allowed);
            set(&mut body, "excludeDomains", blocked);
            if let Some(since) = since {
                body["startPublishedDate"] = json!(format!("{}T00:00:00.000Z", since.iso()));
            }
            post(&body)
        }
        SearchToolProvider::Firecrawl => {
            let mut body = json!({ "query": query.query, "limit": count });
            // Its documentation contradicts itself on whether it takes both.
            if allowed.is_empty() {
                set(&mut body, "excludeDomains", blocked);
            }
            set(&mut body, "includeDomains", allowed);
            if let Some(since) = since {
                let today = Date::of(SystemTime::now()).american();
                body["tbs"] = json!(format!("cdr:1,cd_min:{},cd_max:{today}", since.american()));
            }
            post(&body)
        }
        SearchToolProvider::Parallel => {
            let mut settings = json!({ "max_results": count });
            if !allowed.is_empty() {
                // It ignores the other list then.
                settings["source_policy"]["include_domains"] = json!(allowed);
            } else if !blocked.is_empty() {
                settings["source_policy"]["exclude_domains"] = json!(blocked);
            }
            if let Some(since) = since {
                settings["source_policy"]["after_date"] = json!(since.iso());
            }
            post(&json!({
                "search_queries": [query.query],
                "advanced_settings": settings,
            }))
        }
        SearchToolProvider::Perplexity => {
            let mut body = json!({ "query": query.query, "max_results": count });
            // One list holds both kinds, and it does not say that they mix.
            if allowed.is_empty() {
                let blocked: Vec<_> = blocked.iter().map(|domain| format!("-{domain}")).collect();
                set(&mut body, "search_domain_filter", &blocked);
            } else {
                set(&mut body, "search_domain_filter", allowed);
            }
            if let Some(since) = since {
                body["search_after_date_filter"] = json!(since.american());
            }
            post(&body)
        }
        SearchToolProvider::Tinyfish => {
            let mut pairs = vec![("query", query.query.clone())];
            if !allowed.is_empty() {
                pairs.push(("include_domains", allowed.join(",")));
            }
            if !blocked.is_empty() {
                pairs.push(("exclude_domains", blocked.join(",")));
            }
            if let Some(since) = since {
                pairs.push(("after_date", since.iso()));
            }
            client.get(endpoint).query(&pairs)
        }
        SearchToolProvider::Brave => {
            let mut pairs = vec![("q", with_sites(query)), ("count", count.to_string())];
            if let Some(since) = since {
                let today = Date::of(SystemTime::now()).iso();
                pairs.push(("freshness", format!("{}to{today}", since.iso())));
            }
            client.get(endpoint).query(&pairs)
        }
        SearchToolProvider::Searxng => {
            let mut pairs = vec![("q", with_sites(query)), ("format", "json".into())];
            match query.recency_days {
                None => {}
                Some(1) => pairs.push(("time_range", "day".into())),
                Some(30) => pairs.push(("time_range", "month".into())),
                Some(365) => pairs.push(("time_range", "year".into())),
                Some(_) => {
                    return Err(RequestError::UnsupportedFilter(
                        "this search provider takes only 1, 30 or 365 days of recency".into(),
                    ));
                }
            }
            client.get(endpoint).query(&pairs)
        }
    };
    let request = request.header(ACCEPT, "application/json");
    let Some(key) = key else {
        return Ok(request);
    };
    Ok(match provider {
        SearchToolProvider::Parallel => request.header("x-api-key", key),
        SearchToolProvider::Tinyfish => request.header("X-API-Key", key),
        SearchToolProvider::Brave => request.header("X-Subscription-Token", key),
        SearchToolProvider::Tavily
        | SearchToolProvider::Exa
        | SearchToolProvider::Firecrawl
        | SearchToolProvider::Perplexity
        | SearchToolProvider::Searxng => request.header(AUTHORIZATION, format!("Bearer {key}")),
    })
}

/// The results in an answer. An answer of another shape is an error and not an empty one.
pub(super) fn citations(
    provider: SearchToolProvider,
    answer: &Value,
    query: &SearchQuery,
    count: u32,
    keys: &SearchKeys,
) -> Result<Vec<SearchCitation>, String> {
    let (list, snippet, published) = match provider {
        SearchToolProvider::Tavily => ("/results", "content", "published_date"),
        SearchToolProvider::Exa => ("/results", "highlights", "publishedDate"),
        // Its web results have no date.
        SearchToolProvider::Firecrawl => ("/data/web", "description", "date"),
        SearchToolProvider::Parallel => ("/results", "excerpts", "publish_date"),
        SearchToolProvider::Perplexity | SearchToolProvider::Tinyfish => {
            ("/results", "snippet", "date")
        }
        SearchToolProvider::Brave => ("/web/results", "description", "page_age"),
        SearchToolProvider::Searxng => ("/results", "content", "publishedDate"),
    };
    let items = match answer.pointer(list) {
        Some(Value::Array(items)) => items,
        // Brave leaves out a section without results, and says what it was asked.
        None if provider == SearchToolProvider::Brave && answer["query"].is_object() => {
            return Ok(Vec::new());
        }
        _ => return Err("unexpected answer from search provider".into()),
    };
    let text = |value: &Value| {
        let text = match value {
            Value::String(text) => text.clone(),
            Value::Array(parts) => {
                let parts: Vec<_> = parts.iter().filter_map(Value::as_str).collect();
                parts.join("\n")
            }
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::Object(_) => return None,
        };
        (!text.is_empty()).then(|| redact_secrets(&text, keys.secrets()))
    };
    let found: Vec<_> = items
        .iter()
        .filter_map(|item| {
            let raw = item["url"].as_str()?;
            let url = Url::parse(raw).ok()?;
            if !matches!(url.scheme(), "https" | "http")
                || !url.username().is_empty()
                || url.password().is_some()
                || keys.secrets().any(|secret| raw.contains(secret))
            {
                return None;
            }
            Some((url, item))
        })
        .collect();
    if found.is_empty() && !items.is_empty() {
        return Err("unexpected answer from search provider".into());
    }
    let citations: Vec<_> = found
        .iter()
        .filter(|(url, _)| is_wanted(url, query))
        .take(count as usize)
        .map(|(url, item)| SearchCitation {
            url: url.to_string(),
            title: text(&item["title"]),
            snippet: text(&item[snippet]),
            published_at: text(&item[published]),
        })
        .collect();
    if citations.is_empty() && !found.is_empty() {
        return Err("search provider ignored the domain filter".into());
    }
    Ok(citations)
}

fn set(body: &mut Value, name: &str, domains: &[String]) {
    if !domains.is_empty() {
        body[name] = json!(domains);
    }
}

/// The query with its domain filters in the operators of search engines.
fn with_sites(query: &SearchQuery) -> String {
    let mut text = query.query.clone();
    let allowed: Vec<_> = query
        .allowed_domains
        .iter()
        .map(|domain| format!("site:{domain}"))
        .collect();
    match allowed.as_slice() {
        [] => {}
        [one] => text = format!("{text} {one}"),
        more => text = format!("{text} ({})", more.join(" OR ")),
    }
    for domain in &query.blocked_domains {
        text.push_str(" -site:");
        text.push_str(domain);
    }
    text
}

/// Whether it can stand in a list or among operators without changing what they say.
fn is_plain(domain: &str) -> bool {
    !domain.starts_with('-')
        && domain
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '.' | '-' | '_' | '*' | '/' | ':'))
}

fn is_wanted(url: &Url, query: &SearchQuery) -> bool {
    let is_in = |domains: &[String]| domains.iter().any(|domain| is_under(url, domain));
    (query.allowed_domains.is_empty() || is_in(&query.allowed_domains))
        && !is_in(&query.blocked_domains)
}

/// Whether the page is on the domain or one below it, and under its path if it has one.
fn is_under(url: &Url, domain: &str) -> bool {
    let domain = domain.trim_start_matches("*.").trim_start_matches('.');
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
    let path = domain.path().trim_end_matches('/');
    let on_host = host == parent
        || host
            .strip_suffix(parent)
            .is_some_and(|rest| rest.ends_with('.'));
    on_host
        && url
            .path()
            .strip_prefix(path)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// A day in UTC, as `YYYY-MM-DD`.
struct Date(String);

impl Date {
    fn of(at: SystemTime) -> Self {
        let mut text = time(at);
        text.truncate("YYYY-MM-DD".len());
        Self(text)
    }

    fn iso(&self) -> String {
        self.0.clone()
    }

    /// `MM/DD/YYYY`
    fn american(&self) -> String {
        let (year, day) = self.0.split_at(4);
        format!("{}/{year}", day.trim_start_matches('-').replace('-', "/"))
    }
}

fn since(days: u32) -> Result<Date, String> {
    SystemTime::now()
        .checked_sub(DAY * days)
        .map(Date::of)
        .ok_or_else(|| "the recency filter is out of range".into())
}
