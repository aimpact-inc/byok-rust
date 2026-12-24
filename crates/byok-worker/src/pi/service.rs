//! What pi knows about model services, and whether it can do what a launch asks for.
//!
//! pi takes the name of any vendor, any retention, and does nothing for what it does not know. So a
//! request that cost more than the caller believed would be the only sign.

use byok_runtime::Protocol::{AnthropicMessages, GoogleGenerativeAi, OpenAiChat, OpenAiResponses};
use byok_runtime::{CacheRetention, OpenError, Protocol, Provider};
use reqwest::Url;
use serde_json::{Value, json};
use std::net::IpAddr;

/// The vendors that pi has rules for, with the protocols that it speaks to them. Gateways and
/// programs on this machine are not in it: pi has no rules for those, and it rewrites their address.
const VENDORS: &[(&str, &[Protocol])] = &[
    ("anthropic", &[AnthropicMessages]),
    ("azure-openai", &[OpenAiChat, OpenAiResponses]),
    ("cerebras", &[OpenAiChat]),
    ("cohere", &[OpenAiChat]),
    (
        "deepseek",
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    ("fireworks", &[OpenAiChat]),
    ("google", &[GoogleGenerativeAi]),
    ("groq", &[OpenAiChat, OpenAiResponses]),
    ("minimax", &[OpenAiChat, OpenAiResponses, AnthropicMessages]),
    (
        "minimax-cn",
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    ("mistral", &[OpenAiChat]),
    (
        "moonshot",
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    (
        "moonshot-cn",
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    ("nvidia", &[OpenAiChat]),
    ("openai", &[OpenAiChat, OpenAiResponses]),
    (
        "opencode-go",
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    ("openrouter", &[OpenAiChat]),
    ("perplexity", &[OpenAiResponses]),
    (
        "perplexity-orchestrator",
        &[OpenAiChat, OpenAiResponses, AnthropicMessages],
    ),
    ("qianfan", &[OpenAiChat]),
    ("qwen", &[OpenAiChat, OpenAiResponses, AnthropicMessages]),
    ("qwen-cn", &[OpenAiChat, OpenAiResponses, AnthropicMessages]),
    ("siliconflow", &[OpenAiChat]),
    ("siliconflow-cn", &[OpenAiChat]),
    ("stepfun", &[OpenAiChat]),
    ("stepfun-cn", &[OpenAiChat]),
    ("together", &[OpenAiChat, OpenAiResponses]),
    ("tokenhub", &[OpenAiChat, OpenAiResponses]),
    ("volcengine", &[OpenAiChat, OpenAiResponses]),
    ("xai", &[OpenAiChat, OpenAiResponses]),
    ("xiaomi", &[OpenAiChat, AnthropicMessages]),
    ("zai", &[OpenAiChat]),
    ("zhipu", &[OpenAiChat]),
];

/// How pi calls the protocol.
fn api(protocol: Protocol) -> &'static str {
    match protocol {
        OpenAiChat => "openai-completions",
        OpenAiResponses => "openai-responses",
        AnthropicMessages => "anthropic-messages",
        GoogleGenerativeAi => "google-generative-ai",
    }
}

/// Whether pi asks the service for it, by a mark, a key or a header.
fn asks(provider: &Provider, retention: CacheRetention) -> bool {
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
        // An unknown service of this protocol is asked too, because only its user can know it.
        (CacheRetention::Long, AnthropicMessages) => {
            vendor.is_none_or(|vendor| vendor == "anthropic")
        }
        (CacheRetention::Long, OpenAiChat) => {
            vendor == Some("openrouter") && provider.model.starts_with("anthropic/")
        }
    }
}

/// What pi has to be told about the service.
pub(super) fn config(provider: &Provider, has_key: bool) -> Result<Value, OpenError> {
    let refused = |option: &str| Err(OpenError::Unsupported(option.into()));
    if let Some(vendor) = &provider.vendor {
        let known = VENDORS.iter().find(|(name, _)| name == vendor);
        if !known.is_some_and(|(_, protocols)| protocols.contains(&provider.protocol)) {
            return refused("vendor");
        }
    }
    let retention = provider.cache_retention;
    if retention.is_some_and(|retention| !asks(provider, retention)) {
        return refused("cache_retention");
    }
    let url = Url::parse(&provider.base_url);
    let url =
        url.map_err(|error| OpenError::Failed(format!("the address of the model: {error}")))?;
    let loopback = is_loopback(&url);
    Ok(json!({
        // pi knows no vendor of this name.
        "provider": provider.vendor.as_deref().unwrap_or("custom"),
        "api": api(provider.protocol),
        "baseUrl": provider.base_url,
        "model": provider.model,
        "contextWindow": provider.context_tokens,
        "maxTokens": provider.output_tokens,
        "cacheRetention": match retention.unwrap_or(CacheRetention::Short) {
            CacheRetention::Short => "short",
            CacheRetention::Long => "long",
            CacheRetention::Off => "none",
        },
        // pi takes plain HTTP or an anonymous loopback HTTPS endpoint only when marked local.
        "local": url.scheme() == "http" || (!has_key && loopback),
        // The proxy that the environment of the agent names for this address, if any. A proxy cannot
        // reach this machine.
        "useSystemProxy": url.scheme() == "https" && !loopback,
    }))
}

fn is_loopback(url: &Url) -> bool {
    let host = url.host_str().unwrap_or_default();
    let address = host.trim_matches(['[', ']']).parse::<IpAddr>();
    let host = host.trim_end_matches('.');
    host == "localhost"
        || host.ends_with(".localhost")
        || address.is_ok_and(|address| address.to_canonical().is_loopback())
}

/// What a session cannot change, because pi replays the answers of the model to the same service, and
/// writes a note in place of every image for a model that sees none.
pub(super) fn identity(provider: &Provider, images: bool) -> Value {
    json!({
        "vendor": provider.vendor,
        "protocol": api(provider.protocol),
        "base_url": provider.base_url,
        "model": provider.model,
        "images": images,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    fn provider(protocol: Protocol, vendor: Option<&str>, model: &str) -> Provider {
        Provider {
            protocol,
            vendor: vendor.map(Into::into),
            base_url: "https://model.example/v1".into(),
            model: model.into(),
            context_tokens: 2,
            output_tokens: 1,
            cache_retention: None,
        }
    }

    #[test]
    fn refuses_what_pi_would_ignore() {
        use CacheRetention::{Long, Off, Short};
        for (protocol, vendor, model, honored) in [
            (AnthropicMessages, None, "m", &[Short, Long, Off][..]),
            (AnthropicMessages, Some("anthropic"), "m", &[Short, Long]),
            (AnthropicMessages, Some("minimax"), "m", &[Short]),
            (OpenAiResponses, None, "m", &[Short]),
            (OpenAiChat, None, "anthropic/m", &[Off]),
            (OpenAiChat, Some("openai"), "m", &[Short]),
            (OpenAiChat, Some("deepseek"), "m", &[]),
            (OpenAiChat, Some("openrouter"), "m", &[Short]),
            (
                OpenAiChat,
                Some("openrouter"),
                "anthropic/m",
                &[Short, Long],
            ),
            (GoogleGenerativeAi, Some("google"), "m", &[]),
        ] {
            let mut provider = provider(protocol, vendor, model);
            assert!(config(&provider, true).is_ok());
            for retention in [Short, Long] {
                provider.cache_retention = Some(retention);
                let refused = config(&provider, true).err();
                let expected = (!honored.contains(&retention))
                    .then(|| OpenError::Unsupported("cache_retention".into()));
                assert_eq!(refused, expected, "{provider:?}");
            }
            provider.cache_retention = Some(Off);
            assert_eq!(config(&provider, true).unwrap()["cacheRetention"], "none");
        }
        for (protocol, vendor) in [
            (OpenAiChat, "custom"),
            (OpenAiChat, "magpie"),
            (AnthropicMessages, "openrouter"),
        ] {
            let refused = config(&provider(protocol, Some(vendor), "m"), true).unwrap_err();
            assert_eq!(refused, OpenError::Unsupported("vendor".into()), "{vendor}");
        }
    }

    #[test]
    fn a_proxy_gets_nothing_that_is_for_this_machine() {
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
            let config = config(&provider, has_key).unwrap();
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
        let direct = listed.filter(|it| it["access"] == "api" && it["plan"].is_null());
        let sorted = |mut apis: Vec<String>| {
            apis.sort();
            apis
        };
        let mut theirs: Vec<_> = direct
            .map(|it| {
                let routes = it["routes"].as_array().unwrap().iter();
                let apis = routes.map(|route| route["api"].as_str().unwrap().to_owned());
                (it["provider"].as_str().unwrap(), sorted(apis.collect()))
            })
            .collect();
        theirs.sort();
        let ours = VENDORS.iter().map(|(name, protocols)| {
            let apis = protocols.iter().map(|protocol| api(*protocol).to_owned());
            (*name, sorted(apis.collect()))
        });
        assert_eq!(ours.collect::<Vec<_>>(), theirs);
    }
}
