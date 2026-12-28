//! What pi knows about model services, and whether it can do what a launch asks for.
//!
//! pi takes the name of any vendor, any retention, and does nothing for what it does not know. So a
//! request that cost more than the caller believed would be the only sign.

use byok_runtime::Protocol::{AnthropicMessages, GoogleGenerativeAi, OpenAiChat, OpenAiResponses};
use byok_runtime::{
    CacheRetention, MagpieSearch, OpenError, Protocol, Provider, ProviderKey, SearchFallback,
    SearchKeys, SearchRoute, SearchToolBackend, SearchToolTarget, SearcherModel, WebSearch,
};
use reqwest::Url;
use serde_json::{Value, json};
use std::net::IpAddr;

const MAX_SEARCH_CREDENTIAL_SLOTS: usize = 32;
const MAX_KEYS_PER_SEARCH_SLOT: usize = 16;
const MAX_POOL_PROVIDERS: usize = 16;
const MAX_TOOL_RESULTS: u32 = 20;
const MIN_SEARCHER_TOKENS: u64 = 64;
const MAX_SEARCHER_TOKENS: u64 = 8192;
const DEFAULT_MAGPIE_ORIGIN: &str = "http://127.0.0.1:3425";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Api,
    Gateway,
    Local,
}

impl Access {
    #[cfg(test)]
    fn as_str(self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::Gateway => "gateway",
            Self::Local => "local",
        }
    }
}

struct Preset {
    access: Access,
    provider: &'static str,
    plan: Option<&'static str>,
    protocols: &'static [Protocol],
}

const fn preset(
    access: Access,
    provider: &'static str,
    plan: Option<&'static str>,
    protocols: &'static [Protocol],
) -> Preset {
    Preset {
        access,
        provider,
        plan,
        protocols,
    }
}

const ALL_APIS: &[Protocol] = &[
    OpenAiChat,
    OpenAiResponses,
    AnthropicMessages,
    GoogleGenerativeAi,
];

/// Every preset that pi-runtime recognizes (direct APIs, API subscription plans, local gateways,
/// and local model servers), kept in sync with `pi-runtime --list-providers`.
const PRESETS: &[Preset] = &[
    preset(Access::Api, "anthropic", None, &[AnthropicMessages]),
    preset(
        Access::Api,
        "azure-openai",
        None,
        &[OpenAiChat, OpenAiResponses],
    ),
    preset(Access::Api, "cerebras", None, &[OpenAiChat]),
    preset(Access::Api, "cohere", None, &[OpenAiChat]),
    preset(
        Access::Api,
        "deepseek",
        None,
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(Access::Api, "fireworks", None, &[OpenAiChat]),
    preset(Access::Api, "google", None, &[GoogleGenerativeAi]),
    preset(Access::Api, "groq", None, &[OpenAiChat, OpenAiResponses]),
    preset(
        Access::Api,
        "minimax",
        None,
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(
        Access::Api,
        "minimax-cn",
        None,
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(Access::Api, "mistral", None, &[OpenAiChat]),
    preset(
        Access::Api,
        "moonshot",
        None,
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(
        Access::Api,
        "moonshot",
        Some("coding"),
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(
        Access::Api,
        "moonshot-cn",
        None,
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(
        Access::Api,
        "moonshot-cn",
        Some("coding"),
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(Access::Api, "nvidia", None, &[OpenAiChat]),
    preset(Access::Api, "openai", None, &[OpenAiChat, OpenAiResponses]),
    preset(
        Access::Api,
        "opencode-go",
        None,
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(Access::Api, "openrouter", None, &[OpenAiChat]),
    preset(Access::Api, "perplexity", None, &[OpenAiResponses]),
    preset(
        Access::Api,
        "perplexity-orchestrator",
        None,
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(Access::Api, "qianfan", None, &[OpenAiChat]),
    preset(
        Access::Api,
        "qwen",
        None,
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(
        Access::Api,
        "qwen-cn",
        None,
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(
        Access::Api,
        "qwen-cn",
        Some("coding"),
        &[OpenAiChat, AnthropicMessages],
    ),
    preset(Access::Api, "siliconflow", None, &[OpenAiChat]),
    preset(Access::Api, "siliconflow-cn", None, &[OpenAiChat]),
    preset(Access::Api, "stepfun", None, &[OpenAiChat]),
    preset(
        Access::Api,
        "stepfun",
        Some("step"),
        &[OpenAiChat, AnthropicMessages],
    ),
    preset(Access::Api, "stepfun-cn", None, &[OpenAiChat]),
    preset(
        Access::Api,
        "stepfun-cn",
        Some("step"),
        &[OpenAiChat, AnthropicMessages],
    ),
    preset(
        Access::Api,
        "together",
        None,
        &[OpenAiChat, OpenAiResponses],
    ),
    preset(
        Access::Api,
        "tokenhub",
        None,
        &[OpenAiChat, OpenAiResponses],
    ),
    preset(
        Access::Api,
        "volcengine",
        None,
        &[OpenAiChat, OpenAiResponses],
    ),
    preset(
        Access::Api,
        "volcengine",
        Some("coding"),
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(Access::Api, "xai", None, &[OpenAiChat, OpenAiResponses]),
    preset(
        Access::Api,
        "xiaomi",
        None,
        &[OpenAiChat, AnthropicMessages],
    ),
    preset(
        Access::Api,
        "xiaomi",
        Some("token-cn"),
        &[OpenAiChat, AnthropicMessages],
    ),
    preset(Access::Api, "zai", None, &[OpenAiChat]),
    preset(
        Access::Api,
        "zai",
        Some("coding"),
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(Access::Api, "zhipu", None, &[OpenAiChat]),
    preset(
        Access::Api,
        "zhipu",
        Some("coding"),
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    preset(Access::Gateway, "cc-switch", None, ALL_APIS),
    preset(Access::Gateway, "magpie", None, ALL_APIS),
    preset(Access::Local, "llama-cpp", None, &[OpenAiChat]),
    preset(Access::Local, "lm-studio", None, &[OpenAiChat]),
    preset(Access::Local, "mlx", None, &[OpenAiChat]),
    preset(
        Access::Local,
        "ollama",
        None,
        &[OpenAiChat, AnthropicMessages],
    ),
    preset(Access::Local, "vllm", None, &[OpenAiChat]),
];

fn lookup(vendor: &str, plan: Option<&str>) -> Option<&'static Preset> {
    PRESETS
        .iter()
        .find(|entry| entry.provider == vendor && entry.plan == plan)
}

/// How pi calls the protocol.
fn api(protocol: Protocol) -> &'static str {
    match protocol {
        OpenAiChat => "openai-completions",
        OpenAiResponses => "openai-responses",
        AnthropicMessages => "anthropic-messages",
        GoogleGenerativeAi => "google-generative-ai",
    }
}

/// How byok names the protocol that pi calls `name`.
pub(super) fn parse_api(name: &str) -> Option<Protocol> {
    match name {
        "openai-completions" => Some(OpenAiChat),
        "openai-responses" => Some(OpenAiResponses),
        "anthropic-messages" => Some(AnthropicMessages),
        "google-generative-ai" => Some(GoogleGenerativeAi),
        _ => None,
    }
}

/// Whether pi asks the service for it, by a mark, a key or a header.
fn asks(provider: &Provider, matched: Option<&Preset>, retention: CacheRetention) -> bool {
    let vendor = provider.vendor.as_deref();
    match (retention, provider.protocol) {
        (CacheRetention::Off, _) => true,
        (_, GoogleGenerativeAi) => false,
        (CacheRetention::Short, OpenAiResponses | AnthropicMessages) => true,
        (CacheRetention::Short, OpenAiChat) => vendor.is_some_and(|vendor| {
            [
                "azure-openai",
                "fireworks",
                "mistral",
                "moonshot",
                "moonshot-cn",
                "openai",
                "opencode-go",
                "openrouter",
                "together",
                "volcengine",
                "xai",
            ]
            .contains(&vendor)
        }),
        (CacheRetention::Long, OpenAiResponses) => false,
        // Direct vendors other than Claude document only the default TTL; gateways, local servers,
        // and custom endpoints are left to the host's knowledge.
        (CacheRetention::Long, AnthropicMessages) => {
            vendor == Some("anthropic") || matched.is_none_or(|entry| entry.access != Access::Api)
        }
        (CacheRetention::Long, OpenAiChat) => {
            vendor == Some("openrouter") && provider.model.starts_with("anthropic/")
        }
    }
}

/// Validates the connection fields shared by session launches and `--list-models` discovery.
fn connection(
    provider: &Provider,
    key: Option<&ProviderKey>,
) -> Result<(Option<&'static Preset>, Value), OpenError> {
    let refused = |option: &str| Err(OpenError::Unsupported(option.into()));
    provider
        .check_ca_cert()
        .map_err(|why| OpenError::Failed(format!("the CA certificate path: {why}")))?;
    provider
        .check_headers(key)
        .map_err(|why| OpenError::Failed(format!("the custom headers: {why}")))?;

    let matched = match (&provider.vendor, provider.plan.as_deref()) {
        (None, Some(_)) => return refused("plan"),
        (None, None) => None,
        (Some(vendor), plan) => {
            let Some(found) = lookup(vendor, plan) else {
                return refused(if plan.is_some() { "plan" } else { "vendor" });
            };
            if !found.protocols.contains(&provider.protocol) {
                return refused(if plan.is_some() { "plan" } else { "vendor" });
            }
            Some(found)
        }
    };
    let url = Url::parse(&provider.base_url);
    let url =
        url.map_err(|error| OpenError::Failed(format!("the address of the model: {error}")))?;
    let loopback = is_loopback(&url);
    let lan = url.host_str().is_some_and(Provider::is_lan_host);
    // pi takes plain HTTP, LAN HTTP opt-in, or an anonymous loopback HTTPS endpoint only when
    // marked local.
    let local = url.scheme() == "http" || provider.allow_lan_http || (key.is_none() && loopback);
    // The proxy that the environment of the agent names for this address, if any. A proxy cannot
    // reach this machine or opted-in LAN endpoints.
    let use_system_proxy =
        url.scheme() == "https" && !loopback && !(provider.allow_lan_http && lan);

    let mut cfg = json!({
        // pi knows no vendor of this name.
        "provider": provider.vendor.as_deref().unwrap_or("custom"),
        "api": api(provider.protocol),
        "baseUrl": provider.base_url,
        "local": local,
        "useSystemProxy": use_system_proxy,
    });
    if let Some(plan) = &provider.plan {
        cfg["plan"] = json!(plan);
    }
    if provider.allow_lan_http {
        cfg["allowLanHttp"] = json!(true);
    }
    if let Some(ca_cert_path) = &provider.ca_cert_path {
        cfg["caCertPath"] = json!(ca_cert_path);
    }
    if !provider.headers.is_empty() {
        cfg["headers"] = json!(provider.headers);
    }
    Ok((matched, cfg))
}

/// What pi has to be told to discover models on this service.
pub(super) fn discovery_config(
    provider: &Provider,
    key: Option<&ProviderKey>,
) -> Result<Value, OpenError> {
    connection(provider, key).map(|(_, cfg)| cfg)
}

/// What pi has to be told about the service.
pub(super) fn config(provider: &Provider, key: Option<&ProviderKey>) -> Result<Value, OpenError> {
    let (matched, mut cfg) = connection(provider, key)?;
    let retention = provider.cache_retention;
    if retention.is_some_and(|retention| !asks(provider, matched, retention)) {
        return Err(OpenError::Unsupported("cache_retention".into()));
    }
    cfg["model"] = json!(provider.model);
    cfg["contextWindow"] = json!(provider.context_tokens);
    cfg["maxTokens"] = json!(provider.output_tokens);
    cfg["cacheRetention"] = json!(match retention.unwrap_or(CacheRetention::Short) {
        CacheRetention::Short => "short",
        CacheRetention::Long => "long",
        CacheRetention::Off => "none",
    });
    if let Some(temperature) = provider.temperature {
        cfg["temperature"] = json!(temperature);
    }
    Ok(cfg)
}

fn is_loopback(url: &Url) -> bool {
    let host = url.host_str().unwrap_or_default();
    let address = host.trim_matches(['[', ']']).parse::<IpAddr>();
    let host = host.trim_end_matches('.');
    host == "localhost"
        || host.ends_with(".localhost")
        || address.is_ok_and(|address| address.to_canonical().is_loopback())
}

fn native_search(vendor: &str, plan: Option<&str>, protocol: Protocol) -> Option<&'static str> {
    match (vendor, plan, protocol) {
        ("openai", None, OpenAiResponses) => Some("openai"),
        ("anthropic", None, AnthropicMessages) => Some("anthropic"),
        ("google", None, GoogleGenerativeAi) => Some("google"),
        ("azure-openai", None, OpenAiResponses) => Some("azure-openai"),
        ("xai", None, OpenAiResponses) => Some("xai"),
        ("deepseek", None, OpenAiChat | AnthropicMessages | OpenAiResponses) => Some("deepseek"),
        ("zai" | "zhipu", None | Some("coding"), OpenAiChat) => Some("zai"),
        ("moonshot" | "moonshot-cn", None, OpenAiResponses) => Some("moonshot"),
        ("minimax" | "minimax-cn", None, AnthropicMessages | OpenAiResponses) => Some("minimax"),
        ("qwen" | "qwen-cn", None, OpenAiChat | OpenAiResponses) => Some("qwen"),
        ("volcengine", None, OpenAiResponses) => Some("volcengine"),
        ("qianfan", None, OpenAiChat) => Some("qianfan"),
        ("tokenhub", None, OpenAiResponses | OpenAiChat) => Some("tokenhub"),
        ("openrouter", None, OpenAiChat) => Some("openrouter"),
        ("perplexity", None, OpenAiResponses) => Some("perplexity"),
        _ => None,
    }
}

fn native_supports_hard_cap(native_vendor: &str, protocol: Protocol, read_pages: bool) -> bool {
    matches!(
        (native_vendor, protocol),
        ("openai", OpenAiResponses) | ("anthropic", AnthropicMessages)
    ) || (native_vendor == "deepseek" && protocol == AnthropicMessages && !read_pages)
}

fn validate_search_url(raw: &str, local: bool, allow_lan_http: bool) -> Result<Url, OpenError> {
    let url = Url::parse(raw)
        .map_err(|error| OpenError::Failed(format!("invalid search endpoint: {error}")))?;
    let is_lan = url.host_str().is_some_and(Provider::is_lan_host);
    let http_allowed =
        url.scheme() == "http" && (is_loopback(&url) || (local && allow_lan_http && is_lan));
    if !url.username().is_empty()
        || url.password().is_some()
        || url.host().is_none()
        || url.query().is_some()
        || url.fragment().is_some()
        || !(url.scheme() == "https" || http_allowed)
    {
        return Err(OpenError::Failed(
            "search endpoints require HTTPS except loopback HTTP (or LAN HTTP with allow_lan_http); credentials, query, and fragments are forbidden".into(),
        ));
    }
    Ok(url)
}

fn project_tool_target(
    target: &SearchToolTarget,
    local: bool,
    allow_lan_http: bool,
) -> Result<Value, OpenError> {
    if let Some(slot) = target.credential.as_deref()
        && !WebSearch::valid_slot(slot)
    {
        return Err(OpenError::Failed(
            "invalid search credential slot name".into(),
        ));
    }
    let resolved = target
        .endpoint
        .as_deref()
        .or_else(|| target.provider.default_endpoint())
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            OpenError::Failed(format!(
                "search provider `{}` requires an explicit endpoint",
                target.provider.as_str()
            ))
        })?;
    validate_search_url(resolved, local, allow_lan_http)?;
    let mut obj = json!({ "provider": target.provider });
    if let Some(endpoint) = &target.endpoint {
        obj["endpoint"] = json!(endpoint);
    }
    if let Some(credential) = &target.credential {
        obj["credential"] = json!(credential);
    }
    Ok(obj)
}

fn project_tool_backend(
    backend: &SearchToolBackend,
    local: bool,
    allow_lan_http: bool,
) -> Result<Value, OpenError> {
    let check_count = |count: Option<u32>| {
        if count.is_some_and(|n| !(1..=MAX_TOOL_RESULTS).contains(&n)) {
            return Err(OpenError::Failed(
                "tool search count must be between 1 and 20".into(),
            ));
        }
        Ok(())
    };
    match backend {
        SearchToolBackend::Single { target, count } => {
            check_count(*count)?;
            let mut obj = project_tool_target(target, local, allow_lan_http)?;
            if let Some(count) = count {
                obj["count"] = json!(count);
            }
            Ok(obj)
        }
        SearchToolBackend::Pool {
            strategy,
            providers,
            count,
        } => {
            check_count(*count)?;
            if providers.is_empty() || providers.len() > MAX_POOL_PROVIDERS {
                return Err(OpenError::Failed(
                    "search providers pool must contain 1 to 16 entries".into(),
                ));
            }
            let entries: Vec<Value> = providers
                .iter()
                .map(|target| project_tool_target(target, local, allow_lan_http))
                .collect::<Result<_, _>>()?;
            let mut obj = json!({ "providers": entries });
            if let Some(strategy) = strategy {
                obj["strategy"] = json!(strategy);
            }
            if let Some(count) = count {
                obj["count"] = json!(count);
            }
            Ok(obj)
        }
    }
}

fn project_searcher(
    searcher: &SearcherModel,
    allow_lan_http: bool,
) -> Result<(Value, bool), OpenError> {
    if searcher.model.trim().is_empty() {
        return Err(OpenError::Failed(
            "searcher requires a non-empty model".into(),
        ));
    }
    if let Some(slot) = searcher.credential.as_deref()
        && !WebSearch::valid_slot(slot)
    {
        return Err(OpenError::Failed(
            "invalid searcher credential slot name".into(),
        ));
    }
    if searcher.max_calls == Some(0) {
        return Err(OpenError::Failed(
            "searcher maxCalls must be positive".into(),
        ));
    }
    if searcher
        .max_tokens
        .is_some_and(|n| !(MIN_SEARCHER_TOKENS..=MAX_SEARCHER_TOKENS).contains(&n))
    {
        return Err(OpenError::Failed(
            "searcher maxTokens must be between 64 and 8192".into(),
        ));
    }
    let preset = lookup(&searcher.vendor, searcher.plan.as_deref())
        .filter(|entry| entry.access == Access::Api)
        .ok_or_else(|| OpenError::Unsupported("search".into()))?;
    let (protocol, native_vendor) = match searcher.protocol {
        Some(proto) => {
            if !preset.protocols.contains(&proto) {
                return Err(OpenError::Unsupported("search".into()));
            }
            let nv = native_search(preset.provider, preset.plan, proto)
                .ok_or_else(|| OpenError::Unsupported("search".into()))?;
            (proto, nv)
        }
        None => preset
            .protocols
            .iter()
            .copied()
            .find_map(|proto| {
                native_search(preset.provider, preset.plan, proto).map(|nv| (proto, nv))
            })
            .ok_or_else(|| OpenError::Unsupported("search".into()))?,
    };
    if native_vendor == "zai" {
        if searcher
            .engine
            .as_deref()
            .is_none_or(|name| name.trim().is_empty())
        {
            return Err(OpenError::Failed(
                "explicit Z.ai search engine required for searcher".into(),
            ));
        }
    } else if searcher.engine.is_some() {
        return Err(OpenError::Failed(
            "this searcher provider does not accept an engine selection".into(),
        ));
    }
    if let Some(raw) = &searcher.base_url {
        validate_search_url(raw, searcher.local, allow_lan_http)?;
    } else if searcher.vendor == "azure-openai" {
        return Err(OpenError::Failed(
            "searcher provider requires an explicit baseUrl".into(),
        ));
    }
    let hard_cap = native_supports_hard_cap(native_vendor, protocol, false);
    let mut obj = json!({
        "provider": searcher.vendor,
        "model": searcher.model,
        "local": searcher.local,
    });
    if let Some(plan) = &searcher.plan {
        obj["plan"] = json!(plan);
    }
    if let Some(proto) = searcher.protocol {
        obj["api"] = json!(api(proto));
    }
    if let Some(base_url) = &searcher.base_url {
        obj["baseUrl"] = json!(base_url);
    }
    if let Some(engine) = &searcher.engine {
        obj["engine"] = json!(engine);
    }
    if let Some(credential) = &searcher.credential {
        obj["credential"] = json!(credential);
    }
    if let Some(max_tokens) = searcher.max_tokens {
        obj["maxTokens"] = json!(max_tokens);
    }
    if let Some(max_calls) = searcher.max_calls {
        obj["maxCalls"] = json!(max_calls);
    }
    Ok((obj, hard_cap))
}

fn project_magpie(magpie: &MagpieSearch) -> Result<Value, OpenError> {
    let raw = magpie.base_url.as_deref().unwrap_or(DEFAULT_MAGPIE_ORIGIN);
    let url = validate_search_url(raw, true, false)?;
    if !is_loopback(&url) || url.path() != "/" {
        return Err(OpenError::Failed(
            "Magpie search requires a loopback origin".into(),
        ));
    }
    if magpie.max_calls == Some(0) {
        return Err(OpenError::Failed("Magpie maxCalls must be positive".into()));
    }
    let mut obj = json!({ "type": "magpie" });
    if let Some(base_url) = &magpie.base_url {
        obj["baseUrl"] = json!(base_url);
    }
    if let Some(max_calls) = magpie.max_calls {
        obj["maxCalls"] = json!(max_calls);
    }
    Ok(obj)
}

/// Validates search credentials against slot, cardinality, and line-safety limits before spawn.
pub(super) fn check_search_keys(search: &WebSearch, keys: &SearchKeys) -> Result<(), OpenError> {
    if keys.len() > MAX_SEARCH_CREDENTIAL_SLOTS {
        return Err(OpenError::Failed(
            "search credentials must contain at most 32 slots".into(),
        ));
    }
    for (slot, list) in keys.slots() {
        if !WebSearch::valid_slot(slot) {
            return Err(OpenError::Failed(
                "invalid search credential slot name".into(),
            ));
        }
        if list.is_empty() || list.len() > MAX_KEYS_PER_SEARCH_SLOT {
            return Err(OpenError::Failed(
                "each search credential slot must contain 1 to 16 keys".into(),
            ));
        }
        if list
            .iter()
            .map(ProviderKey::expose)
            .any(|secret| secret.is_empty() || secret.contains(['\0', '\r', '\n']))
        {
            return Err(OpenError::Failed("invalid search credential value".into()));
        }
    }
    for (slot, required) in search.credential_slots() {
        if required && keys.get(&slot).is_none() {
            return Err(OpenError::Missing(format!("search_key:{slot}")));
        }
    }
    Ok(())
}

/// Projects [`WebSearch`] into pi-runtime's non-secret `host-config.search` object.
pub(super) fn search_config(
    provider: &Provider,
    key: Option<&ProviderKey>,
    search: &WebSearch,
    search_keys: &SearchKeys,
) -> Result<Value, OpenError> {
    provider
        .check_secrets(
            key.map(ProviderKey::expose)
                .into_iter()
                .chain(search_keys.secrets()),
        )
        .map_err(|why| OpenError::Failed(format!("the custom headers: {why}")))?;
    let primary_url = Url::parse(&provider.base_url)
        .map_err(|error| OpenError::Failed(format!("the address of the model: {error}")))?;
    let local = primary_url.scheme() == "http"
        || provider.allow_lan_http
        || (key.is_none() && is_loopback(&primary_url));
    let primary_preset = provider
        .vendor
        .as_deref()
        .and_then(|vendor| lookup(vendor, provider.plan.as_deref()));
    let native_vendor = primary_preset
        .filter(|entry| entry.access != Access::Gateway)
        .and_then(|entry| native_search(entry.provider, entry.plan, provider.protocol));
    let max_searches = search.max_searches;
    let capped = max_searches.is_some_and(|n| n > 0);

    let mut cfg = match &search.route {
        SearchRoute::Auto { fallback, engine } => {
            let native_can_cap = native_vendor
                .is_some_and(|nv| native_supports_hard_cap(nv, provider.protocol, false));
            let force_fallback = native_vendor.is_none()
                || (native_vendor == Some("zai")
                    && engine.as_deref().is_none_or(|name| name.trim().is_empty()))
                || (capped && !native_can_cap);
            let (mut fb_json, fallback_can_cap) = match fallback {
                SearchFallback::Tool(backend) => {
                    let mut obj = project_tool_backend(backend, local, provider.allow_lan_http)?;
                    obj["type"] = json!("tool");
                    (obj, true)
                }
                SearchFallback::Searcher(model) => {
                    let (mut obj, can_cap) = project_searcher(model, provider.allow_lan_http)?;
                    obj["type"] = json!("searcher");
                    (obj, can_cap)
                }
                SearchFallback::Magpie(magpie) => (project_magpie(magpie)?, false),
                SearchFallback::Host => (json!({ "type": "host" }), true),
            };
            if capped && !(native_can_cap && !force_fallback) && !fallback_can_cap {
                return Err(OpenError::Unsupported("search".into()));
            }
            if capped
                && primary_preset.is_some_and(|entry| entry.access == Access::Gateway)
                && !fallback_can_cap
            {
                return Err(OpenError::Unsupported("search".into()));
            }
            if !fb_json.is_object() {
                return Err(OpenError::Failed("invalid search fallback".into()));
            }
            let _ = &mut fb_json;
            let mut obj = json!({
                "mode": "auto",
                "fallback": fb_json,
            });
            if !force_fallback
                && native_vendor == Some("zai")
                && let Some(engine) = engine
            {
                obj["engine"] = json!(engine);
            }
            if force_fallback {
                obj["independentReason"] = json!("notSupported");
            }
            obj
        }
        SearchRoute::Native { engine, read_pages } => {
            let nv = native_vendor.ok_or_else(|| OpenError::Unsupported("search".into()))?;
            if *read_pages && !matches!(nv, "deepseek" | "anthropic" | "google" | "openai") {
                return Err(OpenError::Unsupported("search".into()));
            }
            if nv == "zai" {
                if max_searches != Some(0)
                    && engine.as_deref().is_none_or(|name| name.trim().is_empty())
                {
                    return Err(OpenError::Failed(
                        "explicit Z.ai search engine required".into(),
                    ));
                }
            } else if engine.is_some() {
                return Err(OpenError::Unsupported("search".into()));
            }
            if capped && !native_supports_hard_cap(nv, provider.protocol, *read_pages) {
                return Err(OpenError::Unsupported("search".into()));
            }
            let mut obj = json!({
                "mode": "native",
                "provider": nv,
                "readPages": read_pages,
            });
            if let Some(engine) = engine {
                obj["engine"] = json!(engine);
            }
            obj
        }
        SearchRoute::Tool(backend) => {
            let tool = project_tool_backend(backend, local, provider.allow_lan_http)?;
            json!({
                "mode": "tool",
                "tool": tool,
            })
        }
        SearchRoute::Searcher(model) => {
            let (searcher, can_cap) = project_searcher(model, provider.allow_lan_http)?;
            if capped && !can_cap {
                return Err(OpenError::Unsupported("search".into()));
            }
            json!({
                "mode": "searcher",
                "searcher": searcher,
            })
        }
    };
    if let Some(max_searches) = max_searches {
        cfg["maxSearches"] = json!(max_searches);
    }
    Ok(cfg)
}

/// What a session cannot change, because pi replays the answers of the model to the same service, and
/// writes a note in place of every image for a model that sees none.
pub(super) fn identity(provider: &Provider, images: bool) -> Value {
    json!({
        "vendor": provider.vendor,
        "plan": provider.plan,
        "protocol": api(provider.protocol),
        "base_url": provider.base_url,
        "model": provider.model,
        "allow_lan_http": provider.allow_lan_http,
        "ca_cert_path": provider.ca_cert_path,
        "headers": provider.headers,
        "images": images,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::process::Command;

    fn provider(protocol: Protocol, vendor: Option<&str>, model: &str) -> Provider {
        Provider {
            protocol,
            vendor: vendor.map(Into::into),
            plan: None,
            base_url: "https://model.example/v1".into(),
            model: model.into(),
            context_tokens: 2,
            output_tokens: 1,
            cache_retention: None,
            allow_lan_http: false,
            ca_cert_path: None,
            temperature: None,
            headers: BTreeMap::new(),
        }
    }

    fn key() -> ProviderKey {
        ProviderKey::new("sk-test".into())
    }

    #[test]
    fn refuses_what_pi_would_ignore() {
        use CacheRetention::{Long, Off, Short};
        let key = key();
        for (protocol, vendor, plan, model, honored) in [
            (AnthropicMessages, None, None, "m", &[Short, Long, Off][..]),
            (
                AnthropicMessages,
                Some("anthropic"),
                None,
                "m",
                &[Short, Long],
            ),
            (AnthropicMessages, Some("magpie"), None, "m", &[Short, Long]),
            (AnthropicMessages, Some("ollama"), None, "m", &[Short, Long]),
            (AnthropicMessages, Some("minimax"), None, "m", &[Short]),
            (
                AnthropicMessages,
                Some("zai"),
                Some("coding"),
                "m",
                &[Short],
            ),
            (OpenAiResponses, None, None, "m", &[Short]),
            (OpenAiChat, None, None, "anthropic/m", &[Off]),
            (OpenAiChat, Some("openai"), None, "m", &[Short]),
            (OpenAiChat, Some("deepseek"), None, "m", &[]),
            (OpenAiChat, Some("openrouter"), None, "m", &[Short]),
            (
                OpenAiChat,
                Some("openrouter"),
                None,
                "anthropic/m",
                &[Short, Long],
            ),
            (GoogleGenerativeAi, Some("google"), None, "m", &[]),
        ] {
            let mut provider = provider(protocol, vendor, model);
            provider.plan = plan.map(Into::into);
            assert!(config(&provider, Some(&key)).is_ok(), "{provider:?}");
            for retention in [Short, Long] {
                provider.cache_retention = Some(retention);
                let refused = config(&provider, Some(&key)).err();
                let expected = (!honored.contains(&retention))
                    .then(|| OpenError::Unsupported("cache_retention".into()));
                assert_eq!(refused, expected, "{provider:?}");
            }
            provider.cache_retention = Some(Off);
            assert_eq!(
                config(&provider, Some(&key)).unwrap()["cacheRetention"],
                "none"
            );
        }
        for (protocol, vendor, plan, option) in [
            (OpenAiChat, Some("custom"), None, "vendor"),
            (OpenAiChat, Some("unknown-vendor"), None, "vendor"),
            (AnthropicMessages, Some("openrouter"), None, "vendor"),
            (AnthropicMessages, Some("zai"), None, "vendor"),
            (OpenAiChat, None, Some("coding"), "plan"),
            (OpenAiChat, Some("openai"), Some("coding"), "plan"),
            (GoogleGenerativeAi, Some("zai"), Some("coding"), "plan"),
        ] {
            let mut service = provider(protocol, vendor, "m");
            service.plan = plan.map(Into::into);
            let refused = config(&service, Some(&key)).unwrap_err();
            assert_eq!(
                refused,
                OpenError::Unsupported(option.into()),
                "{service:?}"
            );
        }
    }

    #[test]
    fn emits_plans_lan_ca_and_headers_and_rejects_bad_headers() {
        let key = key();
        let mut service = provider(AnthropicMessages, Some("zai"), "glm-5");
        service.plan = Some("coding".into());
        service.base_url = "https://192.168.1.10:8443".into();
        service.allow_lan_http = true;
        service.ca_cert_path = Some(if cfg!(windows) {
            r"C:\certs\lan.pem".into()
        } else {
            "/etc/ssl/lan.pem".into()
        });
        service.headers.insert("X-Title".into(), "byok".into());
        let cfg = config(&service, Some(&key)).unwrap();
        assert_eq!(cfg["plan"], "coding");
        assert_eq!(cfg["local"], true);
        assert_eq!(cfg["allowLanHttp"], true);
        assert_eq!(cfg["useSystemProxy"], false);
        assert_eq!(cfg["caCertPath"], service.ca_cert_path.as_deref().unwrap());
        assert_eq!(cfg["headers"]["X-Title"], "byok");

        let discovery = discovery_config(&service, Some(&key)).unwrap();
        assert_eq!(discovery["provider"], "zai");
        assert_eq!(discovery["plan"], "coding");
        assert_eq!(discovery["api"], "anthropic-messages");
        assert_eq!(discovery["allowLanHttp"], true);
        assert_eq!(
            discovery["caCertPath"],
            service.ca_cert_path.as_deref().unwrap()
        );
        assert_eq!(discovery["headers"]["X-Title"], "byok");
        assert!(discovery.get("model").is_none());
        assert!(discovery.get("cacheRetention").is_none());
        for protocol in ALL_APIS {
            assert_eq!(parse_api(api(*protocol)), Some(*protocol));
        }
        assert_eq!(parse_api("unknown-api"), None);

        service
            .headers
            .insert("Authorization".into(), "Bearer override".into());
        assert!(matches!(
            config(&service, Some(&key)),
            Err(OpenError::Failed(_))
        ));
    }

    #[test]
    fn a_proxy_gets_nothing_that_is_for_this_machine() {
        let key = key();
        for (address, has_key, proxied, local) in [
            ("https://model.example/v1", true, true, false),
            ("https://model.example/v1", false, true, false),
            ("https://10.0.0.1/v1", true, true, false),
            ("https://localhost:8443/v1", true, false, false),
            ("https://localhost:8443/v1", false, false, true),
            ("https://127.0.0.2/v1", false, false, true),
            ("https://[::1]/v1", false, false, true),
            ("https://[::ffff:127.0.0.1]/v1", true, false, false),
            ("http://127.0.0.1:1/v1", true, false, true),
        ] {
            let mut provider = provider(OpenAiChat, None, "m");
            provider.base_url = address.into();
            let config = config(&provider, has_key.then_some(&key)).unwrap();
            assert_eq!(config["useSystemProxy"], proxied, "{address} key={has_key}");
            assert_eq!(config["local"], local, "{address} key={has_key}");
            assert_eq!(config["baseUrl"], address);
        }
    }

    #[test]
    #[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
    fn the_vendors_are_those_of_pi() {
        let program = std::env::var_os("BYOK_TEST_PI").expect("BYOK_TEST_PI is not set");
        let listed = Command::new(program).arg("--list-providers").output();
        let listed: Value = serde_json::from_slice(&listed.unwrap().stdout).unwrap();
        let listed = listed["providers"].as_array().unwrap().iter();
        let sorted = |mut apis: Vec<String>| {
            apis.sort();
            apis
        };
        let mut theirs: Vec<_> = listed
            .map(|it| {
                let routes = it["routes"].as_array().unwrap().iter();
                let apis = routes.map(|route| route["api"].as_str().unwrap().to_owned());
                (
                    it["access"].as_str().unwrap().to_owned(),
                    it["provider"].as_str().unwrap().to_owned(),
                    it["plan"].as_str().map(ToOwned::to_owned),
                    sorted(apis.collect()),
                )
            })
            .collect();
        theirs.sort();
        let mut ours: Vec<_> = PRESETS
            .iter()
            .map(|entry| {
                let apis = entry.protocols.iter().map(|p| api(*p).to_owned());
                (
                    entry.access.as_str().to_owned(),
                    entry.provider.to_owned(),
                    entry.plan.map(ToOwned::to_owned),
                    sorted(apis.collect()),
                )
            })
            .collect();
        ours.sort();
        assert_eq!(ours, theirs);
    }
}
