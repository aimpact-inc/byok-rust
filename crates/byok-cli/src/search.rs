//! `byok search`: device-local BYOK web search policy and credential custody.

use crate::failure::{Exit, Failure};
use crate::{has_root, say, secret};
use byok_device::home::DeviceRoot;
use byok_device::identity::Secrets;
use byok_device::search::{
    ConfiguredSearch, KeyStateView, MagpieSearch, Place, Protocol, ProviderKey, Search,
    SearchFallback, SearchPoolStrategy, SearchRoute, SearchToolBackend, SearchToolProvider,
    SearchToolTarget, SearcherModel, SlotChange, WebSearch,
};
use clap::{Args, Subcommand, ValueEnum};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;

#[derive(Debug, Subcommand)]
pub(crate) enum Action {
    /// Configure a single built-in HTTP search tool provider (reads key from stdin/terminal)
    Tool(ToolArgs),
    /// Configure a pool of HTTP search tool providers with cooldown failover
    Pool(PoolArgs),
    /// Configure an auxiliary API-key model used solely for native web search
    Searcher(SearcherArgs),
    /// Require the primary model's own native web search
    Native(NativeArgs),
    /// Use a local Magpie loopback gateway as search fallback
    Magpie(MagpieArgs),
    /// Show the stored web search policy without any secret keys
    Status {
        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },
    /// Remove the stored web search policy and keys from this key store
    Clear,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum ToolProviderArg {
    Tavily,
    Exa,
    Firecrawl,
    Parallel,
    Perplexity,
    Tinyfish,
    Brave,
    Searxng,
}

impl From<ToolProviderArg> for SearchToolProvider {
    fn from(value: ToolProviderArg) -> Self {
        match value {
            ToolProviderArg::Tavily => Self::Tavily,
            ToolProviderArg::Exa => Self::Exa,
            ToolProviderArg::Firecrawl => Self::Firecrawl,
            ToolProviderArg::Parallel => Self::Parallel,
            ToolProviderArg::Perplexity => Self::Perplexity,
            ToolProviderArg::Tinyfish => Self::Tinyfish,
            ToolProviderArg::Brave => Self::Brave,
            ToolProviderArg::Searxng => Self::Searxng,
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum PoolStrategyArg {
    Order,
    Random,
}

impl From<PoolStrategyArg> for SearchPoolStrategy {
    fn from(value: PoolStrategyArg) -> Self {
        match value {
            PoolStrategyArg::Order => Self::Order,
            PoolStrategyArg::Random => Self::Random,
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Speaks {
    OpenaiChat,
    OpenaiResponses,
    AnthropicMessages,
    GoogleGenerativeAi,
}

impl From<Speaks> for Protocol {
    fn from(value: Speaks) -> Self {
        match value {
            Speaks::OpenaiChat => Self::OpenAiChat,
            Speaks::OpenaiResponses => Self::OpenAiResponses,
            Speaks::AnthropicMessages => Self::AnthropicMessages,
            Speaks::GoogleGenerativeAi => Self::GoogleGenerativeAi,
        }
    }
}

#[derive(Debug, Args)]
pub(crate) struct ToolArgs {
    #[arg(long)]
    provider: ToolProviderArg,
    /// Endpoint override (required for searxng)
    #[arg(long, value_name = "URL")]
    endpoint: Option<String>,
    /// Results per search (1..=20)
    #[arg(long, value_name = "NUMBER")]
    count: Option<u32>,
    /// Maximum searches per turn
    #[arg(long, value_name = "NUMBER")]
    max_searches: Option<u32>,
    /// Native search engine when primary model is Z.ai in auto mode
    #[arg(long, value_name = "NAME")]
    engine: Option<String>,
    /// Bypass primary model native search and always use this HTTP tool
    #[arg(long)]
    direct: bool,
    /// Read this many keys (one per line) for round-robin / failover within the slot
    #[arg(long, default_value_t = 1, value_name = "COUNT", conflicts_with_all = ["keep_key", "no_key"])]
    keys: usize,
    /// Keep the stored key(s) when targeting the exact same provider and endpoint
    #[arg(long, conflicts_with = "no_key")]
    keep_key: bool,
    /// Store without a key (tinyfish or searxng only)
    #[arg(long)]
    no_key: bool,
}

#[derive(Debug, Args)]
pub(crate) struct PoolArgs {
    /// Pool entry as PROVIDER or PROVIDER@URL (repeatable, 1..=16 entries)
    #[arg(long = "member", required = true, value_name = "PROVIDER[@URL]")]
    members: Vec<String>,
    #[arg(long)]
    strategy: Option<PoolStrategyArg>,
    #[arg(long, value_name = "NUMBER")]
    count: Option<u32>,
    #[arg(long, value_name = "NUMBER")]
    max_searches: Option<u32>,
    #[arg(long, value_name = "NAME")]
    engine: Option<String>,
    #[arg(long)]
    direct: bool,
    /// Keep stored keys for slots whose target service identity did not change
    #[arg(long)]
    keep_keys: bool,
    /// Optional-key slots to leave keyless (repeatable)
    #[arg(long = "no-key-slot", value_name = "SLOT")]
    no_key_slots: Vec<String>,
}

#[derive(Debug, Args)]
pub(crate) struct SearcherArgs {
    #[arg(long, value_name = "NAME")]
    vendor: String,
    #[arg(long, value_name = "MODEL")]
    model: String,
    #[arg(long, value_name = "PLAN")]
    plan: Option<String>,
    #[arg(long)]
    protocol: Option<Speaks>,
    #[arg(long, value_name = "URL")]
    url: Option<String>,
    /// Z.ai engine for the auxiliary searcher model
    #[arg(long, value_name = "NAME")]
    engine: Option<String>,
    /// Z.ai engine when the primary model runs natively in auto mode
    #[arg(long, value_name = "NAME")]
    native_engine: Option<String>,
    #[arg(long, value_name = "NUMBER")]
    max_tokens: Option<u64>,
    #[arg(long, value_name = "NUMBER")]
    max_calls: Option<u32>,
    #[arg(long, value_name = "NUMBER")]
    max_searches: Option<u32>,
    #[arg(long)]
    direct: bool,
    /// Mark searcher endpoint as local/loopback (allows keyless HTTP)
    #[arg(long)]
    local: bool,
    #[arg(long, conflicts_with = "no_key")]
    keep_key: bool,
    #[arg(long)]
    no_key: bool,
}

#[derive(Debug, Args)]
pub(crate) struct NativeArgs {
    #[arg(long, value_name = "NAME")]
    engine: Option<String>,
    #[arg(long)]
    read_pages: bool,
    #[arg(long, value_name = "NUMBER")]
    max_searches: Option<u32>,
}

#[derive(Debug, Args)]
pub(crate) struct MagpieArgs {
    #[arg(long, value_name = "URL")]
    url: Option<String>,
    #[arg(long, value_name = "NUMBER")]
    max_calls: Option<u32>,
    #[arg(long, value_name = "NAME")]
    engine: Option<String>,
}

pub(crate) fn act(
    action: Action,
    root: &Path,
    open_keys: impl Fn() -> Result<Box<dyn Secrets>, Failure>,
) -> Result<String, Failure> {
    match action {
        Action::Status { json } if !has_root(root)? => {
            if json {
                Ok("null\n".into())
            } else {
                Ok("Web search is not configured.\n".into())
            }
        }
        Action::Status { json } => {
            let search = open(root, open_keys()?)?;
            match search.status()? {
                None if json => Ok("null\n".into()),
                None => Ok("Web search is not configured.\n".into()),
                Some(configured) if json => {
                    let text = serde_json::to_string_pretty(&configured)
                        .map_err(|error| Failure::new(Exit::Failed, error))?;
                    Ok(format!("{text}\n"))
                }
                Some(configured) => Ok(describe(&configured)),
            }
        }
        Action::Clear => {
            if !has_root(root)? {
                return Err(Failure::new(Exit::Failed, "web search is not configured"));
            }
            let search = open(root, open_keys()?)?;
            let removed = search.clear()?;
            let elsewhere = elsewhere(&search)?;
            match (removed, elsewhere) {
                (true, Some(hint)) => say(hint),
                (true, None) => {}
                (false, Some(hint)) => {
                    return Err(Failure::new(
                        Exit::Failed,
                        "this key store has no web search entry",
                    )
                    .hint(hint));
                }
                (false, None) => {
                    return Err(Failure::new(Exit::Failed, "web search is not configured"));
                }
            }
            Ok("Cleared.\n".into())
        }
        Action::Tool(args) => set_tool(args, root, open_keys()?),
        Action::Pool(args) => set_pool(args, root, open_keys()?),
        Action::Searcher(args) => set_searcher(args, root, open_keys()?),
        Action::Native(args) => {
            let policy = WebSearch {
                route: SearchRoute::Native {
                    engine: args.engine,
                    read_pages: args.read_pages,
                },
                max_searches: args.max_searches,
            };
            save(root, open_keys()?, policy, BTreeMap::new())
        }
        Action::Magpie(args) => {
            let policy = WebSearch {
                route: SearchRoute::Auto {
                    fallback: SearchFallback::Magpie(MagpieSearch {
                        base_url: args.url,
                        max_calls: args.max_calls,
                    }),
                    engine: args.engine,
                },
                max_searches: None,
            };
            save(root, open_keys()?, policy, BTreeMap::new())
        }
    }
}

fn set_tool(args: ToolArgs, root: &Path, secrets: Box<dyn Secrets>) -> Result<String, Failure> {
    if !(1..=16).contains(&args.keys) {
        return Err(Failure::new(Exit::Usage, "--keys must be between 1 and 16"));
    }
    let provider: SearchToolProvider = args.provider.into();
    let target = SearchToolTarget {
        provider,
        endpoint: args.endpoint,
        credential: None,
    };
    let slot = target.credential_slot().to_owned();
    let backend = SearchToolBackend::Single {
        target,
        count: args.count,
    };
    let route = if args.direct {
        SearchRoute::Tool(backend)
    } else {
        SearchRoute::Auto {
            fallback: SearchFallback::Tool(backend),
            engine: args.engine,
        }
    };
    let policy = WebSearch {
        route,
        max_searches: args.max_searches,
    };
    let store = open(root, secrets)?;
    let change = if args.no_key {
        SlotChange::NotNeeded
    } else if args.keep_key {
        SlotChange::Keep
    } else {
        let mut list = Vec::with_capacity(args.keys);
        for index in 1..=args.keys {
            let label = if args.keys == 1 {
                format!("{slot} search key")
            } else {
                format!("{slot} search key {index}/{}", args.keys)
            };
            list.push(ProviderKey::new(secret::read(&label)?.to_string()));
        }
        SlotChange::Set(list)
    };
    let mut changes = BTreeMap::new();
    changes.insert(slot, change);
    let configured = store.put(policy, changes)?;
    if let Some(hint) = elsewhere(&store)? {
        say(hint);
    }
    Ok(describe(&configured))
}

fn set_pool(args: PoolArgs, root: &Path, secrets: Box<dyn Secrets>) -> Result<String, Failure> {
    let mut providers = Vec::with_capacity(args.members.len());
    for raw in &args.members {
        let (provider_name, endpoint) = match raw.split_once('@') {
            Some((name, url)) => (name, Some(url.to_owned())),
            None => (raw.as_str(), None),
        };
        let provider = parse_tool_provider(provider_name)?;
        providers.push(SearchToolTarget {
            provider,
            endpoint,
            credential: None,
        });
    }
    let backend = SearchToolBackend::Pool {
        strategy: args.strategy.map(Into::into),
        providers,
        count: args.count,
    };
    let route = if args.direct {
        SearchRoute::Tool(backend)
    } else {
        SearchRoute::Auto {
            fallback: SearchFallback::Tool(backend),
            engine: args.engine,
        }
    };
    let policy = WebSearch {
        route,
        max_searches: args.max_searches,
    };
    let keyless: BTreeSet<String> = args.no_key_slots.into_iter().collect();
    let store = open(root, secrets)?;
    let mut changes = BTreeMap::new();
    for (slot, _) in policy.credential_slots() {
        let change = if keyless.contains(&slot) {
            SlotChange::NotNeeded
        } else if args.keep_keys {
            SlotChange::Keep
        } else {
            let label = format!("{slot} search key");
            SlotChange::Set(vec![ProviderKey::new(secret::read(&label)?.to_string())])
        };
        changes.insert(slot, change);
    }
    let configured = store.put(policy, changes)?;
    if let Some(hint) = elsewhere(&store)? {
        say(hint);
    }
    Ok(describe(&configured))
}

fn set_searcher(
    args: SearcherArgs,
    root: &Path,
    secrets: Box<dyn Secrets>,
) -> Result<String, Failure> {
    let model = SearcherModel {
        vendor: args.vendor,
        plan: args.plan,
        protocol: args.protocol.map(Into::into),
        base_url: args.url,
        model: args.model,
        engine: args.engine,
        credential: None,
        local: args.local,
        max_tokens: args.max_tokens,
        max_calls: args.max_calls,
    };
    let slot = model.credential_slot().to_owned();
    let route = if args.direct {
        SearchRoute::Searcher(model)
    } else {
        SearchRoute::Auto {
            fallback: SearchFallback::Searcher(model),
            engine: args.native_engine,
        }
    };
    let policy = WebSearch {
        route,
        max_searches: args.max_searches,
    };
    let store = open(root, secrets)?;
    let change = if args.no_key {
        SlotChange::NotNeeded
    } else if args.keep_key {
        SlotChange::Keep
    } else {
        SlotChange::Set(vec![ProviderKey::new(
            secret::read("searcher model key")?.to_string(),
        )])
    };
    let mut changes = BTreeMap::new();
    changes.insert(slot, change);
    let configured = store.put(policy, changes)?;
    if let Some(hint) = elsewhere(&store)? {
        say(hint);
    }
    Ok(describe(&configured))
}

fn save(
    root: &Path,
    secrets: Box<dyn Secrets>,
    policy: WebSearch,
    changes: BTreeMap<String, SlotChange>,
) -> Result<String, Failure> {
    let store = open(root, secrets)?;
    let configured = store.put(policy, changes)?;
    if let Some(hint) = elsewhere(&store)? {
        say(hint);
    }
    Ok(describe(&configured))
}

fn open(root: &Path, secrets: Box<dyn Secrets>) -> Result<Search, Failure> {
    Ok(Search::open(&DeviceRoot::open(root)?, secrets)?)
}

fn parse_tool_provider(name: &str) -> Result<SearchToolProvider, Failure> {
    ToolProviderArg::from_str(name, true)
        .map(Into::into)
        .map_err(|_| Failure::new(Exit::Usage, format!("unknown search provider `{name}`")))
}

fn elsewhere(search: &Search) -> Result<Option<String>, Failure> {
    let places = search.elsewhere()?;
    let places: Vec<_> = places
        .iter()
        .map(|place| match place {
            Place::System => "the one of the system (the same command without --key-file)".into(),
            Place::File(file) => format!("the file {file} (the same command with --key-file)"),
        })
        .collect();
    Ok((!places.is_empty()).then(|| {
        format!(
            "Another key store may still hold a web search configuration: {}",
            places.join(", ")
        )
    }))
}

fn describe(configured: &ConfiguredSearch) -> String {
    let mut out = String::new();
    match &configured.search.route {
        SearchRoute::Native { engine, read_pages } => {
            let _ = writeln!(out, "Mode:     native");
            if let Some(engine) = engine {
                let _ = writeln!(out, "Engine:   {engine}");
            }
            if *read_pages {
                let _ = writeln!(out, "Read:     enabled");
            }
        }
        SearchRoute::Tool(backend) => {
            let _ = writeln!(out, "Mode:     tool");
            describe_tool(&mut out, backend);
        }
        SearchRoute::Searcher(model) => {
            let _ = writeln!(out, "Mode:     searcher");
            let _ = writeln!(out, "Model:    {} ({})", model.model, model.vendor);
        }
        SearchRoute::Auto { fallback, engine } => {
            let _ = writeln!(out, "Mode:     auto (native first)");
            if let Some(engine) = engine {
                let _ = writeln!(out, "Engine:   {engine}");
            }
            match fallback {
                SearchFallback::Tool(backend) => describe_tool(&mut out, backend),
                SearchFallback::Searcher(model) => {
                    let _ = writeln!(out, "Fallback: searcher {} ({})", model.model, model.vendor);
                }
                SearchFallback::Magpie(magpie) => {
                    let _ = writeln!(
                        out,
                        "Fallback: magpie ({})",
                        magpie
                            .base_url
                            .as_deref()
                            .unwrap_or("http://127.0.0.1:3425")
                    );
                }
                SearchFallback::Host => {
                    let _ = writeln!(out, "Fallback: host");
                }
            }
        }
    }
    if let Some(limit) = configured.search.max_searches {
        let _ = writeln!(out, "Limit:    {limit} searches/turn");
    }
    for slot in &configured.slots {
        let state = match slot.state {
            KeyStateView::Stored => format!("stored ({})", slot.keys),
            KeyStateView::Missing => "missing".into(),
            KeyStateView::NotNeeded => "not needed".into(),
        };
        let _ = writeln!(out, "Key:      {} = {state}", slot.slot);
    }
    out
}

fn describe_tool(out: &mut String, backend: &SearchToolBackend) {
    match backend {
        SearchToolBackend::Single { target, count } => {
            let _ = writeln!(
                out,
                "Provider: {}{}",
                target.provider.as_str(),
                target
                    .endpoint
                    .as_deref()
                    .map_or_else(String::new, |url| format!(" ({url})"))
            );
            if let Some(count) = count {
                let _ = writeln!(out, "Count:    {count}");
            }
        }
        SearchToolBackend::Pool {
            strategy,
            providers,
            count,
        } => {
            let strategy = match strategy.unwrap_or(SearchPoolStrategy::Order) {
                SearchPoolStrategy::Order => "order",
                SearchPoolStrategy::Random => "random",
            };
            let members: Vec<_> = providers
                .iter()
                .map(|target| target.provider.as_str())
                .collect();
            let _ = writeln!(out, "Pool:     {} ({strategy})", members.join(", "));
            if let Some(count) = count {
                let _ = writeln!(out, "Count:    {count}");
            }
        }
    }
}
