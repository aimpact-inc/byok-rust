//! `byok provider`: the model services of an agent that has no configuration of its own.

use crate::config::Config;
use crate::failure::{Exit, Failure};
use crate::run::worker;
use crate::{has_root, runtime, say, secret};
use byok_device::environment;
use byok_device::home::DeviceRoot;
use byok_device::identity::Secrets;
use byok_device::providers::{
    CacheRetention, Capabilities, DiscoveredModel, KeyChange, KeyState, Place, Profile, Protocol,
    Provider, ProviderAccess, ProviderError, ProviderKey, ProviderModelCapability, ProviderPreset,
    ProviderProfileBinding, ProviderProfileRef, Providers,
};
use byok_device::worker::Workers;
use clap::ValueEnum;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};

#[derive(Debug, clap::Subcommand)]
pub(crate) enum Action {
    /// Creates or replaces a profile. Asks for the key of the service, or reads it from the standard
    /// input. Prints what a Host has to name to use the profile
    Set(Box<Set>),
    /// Shows every profile without its key
    List,
    /// Lists the built-in direct API, subscription plan, gateway, and local model presets of the
    /// pinned pi-runtime executable
    Presets {
        /// Path to the pinned pi-runtime executable (defaults to `[[agents]] id = "pi"` in config)
        #[arg(long, value_name = "PROGRAM")]
        program: Option<PathBuf>,
        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },
    /// Probes connectivity and discovers models for a stored profile through the pinned pi-runtime
    Probe {
        #[arg(value_name = "NAME")]
        name: String,
        /// Path to the pinned pi-runtime executable (defaults to `[[agents]] id = "pi"` in config)
        #[arg(long, value_name = "PROGRAM")]
        program: Option<PathBuf>,
        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },
    /// Deletes a profile and its key
    Remove {
        #[arg(value_name = "NAME")]
        name: String,
    },
}

#[derive(Debug, clap::Args)]
pub(crate) struct Set {
    /// What you and the Host call the profile
    name: String,
    /// How the service is spoken to
    #[arg(long)]
    protocol: Speaks,
    /// The address of the service, such as https://api.openai.com/v1 or https://api.anthropic.com
    #[arg(long)]
    url: String,
    #[arg(long)]
    model: String,
    /// How many tokens a request and its answer may have together
    #[arg(long, value_name = "NUMBER")]
    context_tokens: u64,
    /// How many tokens an answer may have
    #[arg(long, value_name = "NUMBER")]
    output_tokens: u64,
    /// Who runs the service, by the name that the agent has for it, such as openrouter, zai, or
    /// ollama
    #[arg(long, value_name = "NAME")]
    vendor: Option<String>,
    /// Direct API subscription plan for the vendor, such as coding, step, or token-cn
    #[arg(long, value_name = "PLAN")]
    plan: Option<String>,
    /// How long the service is asked to keep the start of a request
    #[arg(long)]
    cache: Option<Cache>,
    /// The model takes images
    #[arg(long)]
    images: bool,
    /// Opt in to plain HTTP or private-network LAN endpoints (RFC 1918, Tailscale, .local)
    #[arg(long)]
    allow_lan_http: bool,
    /// Absolute path to a PEM CA certificate or bundle for self-signed LAN HTTPS
    #[arg(long, value_name = "PATH")]
    ca_cert: Option<String>,
    /// Custom HTTP header as NAME=VALUE (repeatable; auth and reserved headers are forbidden)
    #[arg(long = "header", value_name = "NAME=VALUE")]
    headers: Vec<String>,
    /// Keeps the key that the profile has. Only for the same address, protocol, vendor, and plan
    #[arg(long, conflicts_with = "no_key")]
    keep_key: bool,
    /// The service asks for no key
    #[arg(long)]
    no_key: bool,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub(crate) enum Speaks {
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

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Cache {
    Short,
    Long,
    Off,
}

pub(crate) fn act(
    action: Action,
    config: &Config,
    root: &Path,
    open_keys: impl Fn() -> Result<Box<dyn Secrets>, Failure>,
) -> Result<String, Failure> {
    match action {
        // Without a root there is nothing, and none is made.
        Action::List if !has_root(root)? => Ok(String::new()),
        Action::List => {
            let mut texts = Vec::new();
            let mut wrong = None;
            for profile in open(root, open_keys()?)?.list()? {
                match profile {
                    Ok(profile) => texts.push(describe(&profile)),
                    Err(error) => wrong = Some(error),
                }
            }
            let text = texts.join("\n");
            if let Some(error) = wrong {
                // The other profiles work.
                let _ = std::io::stdout().write_all(text.as_bytes());
                return Err(error.into());
            }
            Ok(text)
        }
        Action::Presets { program, json } => presets(program, json, config),
        Action::Probe {
            name,
            program,
            json,
        } => probe(name, program, json, config, root, open_keys()?),
        Action::Remove { name } => {
            let name = profile_ref(name)?;
            let absent = format!("this key store has no profile `{}`", name.as_str());
            let absent = Failure::new(Exit::Failed, absent);
            if !has_root(root)? {
                return Err(absent);
            }
            let providers = open(root, open_keys()?)?;
            let is_removed = providers.remove(&name)?;
            let elsewhere = elsewhere(&providers, &name)?;
            match (is_removed, elsewhere) {
                (true, Some(elsewhere)) => say(elsewhere),
                (true, None) => {}
                (false, Some(elsewhere)) => return Err(absent.hint(elsewhere)),
                (false, None) => return Err(absent),
            }
            Ok(String::new())
        }
        Action::Set(options) => set(*options, root, open_keys()?),
    }
}

fn set(options: Set, root: &Path, secrets: Box<dyn Secrets>) -> Result<String, Failure> {
    let name = profile_ref(options.name)?;
    let images = options
        .images
        .then_some(ProviderModelCapability::ImageInput);
    let capabilities = Capabilities::new(images.into_iter().collect())
        .map_err(|error| Failure::new(Exit::Usage, error))?;
    let mut headers = BTreeMap::new();
    for raw in options.headers {
        let Some((name, value)) = raw.split_once('=') else {
            return Err(Failure::new(
                Exit::Usage,
                "each --header must be in NAME=VALUE form",
            ));
        };
        let name = name.trim();
        if name.is_empty() {
            return Err(Failure::new(Exit::Usage, "header name must not be empty"));
        }
        if headers.insert(name.to_owned(), value.to_owned()).is_some() {
            return Err(Failure::new(
                Exit::Usage,
                format!("duplicate --header `{name}`"),
            ));
        }
    }
    let provider = Provider {
        protocol: options.protocol.into(),
        vendor: options.vendor,
        plan: options.plan,
        base_url: options.url,
        model: options.model,
        context_tokens: options.context_tokens,
        output_tokens: options.output_tokens,
        cache_retention: options.cache.map(|cache| match cache {
            Cache::Short => CacheRetention::Short,
            Cache::Long => CacheRetention::Long,
            Cache::Off => CacheRetention::Off,
        }),
        temperature: None,
        allow_lan_http: options.allow_lan_http,
        ca_cert_path: options.ca_cert,
        headers,
    };
    // Before the question, so that nobody types a key for nothing.
    let providers = open(root, secrets)?;
    let key = if options.no_key {
        KeyChange::NotNeeded
    } else if options.keep_key {
        KeyChange::Keep
    } else {
        KeyChange::Set(ProviderKey::new(
            secret::read("key of the service")?.to_string(),
        ))
    };
    let profile = providers.put(&name, provider, &capabilities, key)?;
    if let Some(elsewhere) = elsewhere(&providers, &name)? {
        say(elsewhere);
    }
    Ok(describe(&profile))
}

/// No command changes a key store that it did not open.
fn elsewhere(providers: &Providers, name: &ProviderProfileRef) -> Result<Option<String>, Failure> {
    let places = providers.elsewhere(name)?;
    let places = places.iter().map(|place| match place {
        Place::System => "the one of the system (the same command without --key-file)".to_owned(),
        Place::File(file) => format!("the file {file} (the same command with it as --key-file)"),
    });
    let places: Vec<_> = places.collect();
    Ok((!places.is_empty()).then(|| {
        let (name, places) = (name.as_str(), places.join(", "));
        format!(
            "Another key store may still have a profile `{name}` with a key of its own: {places}"
        )
    }))
}

fn open(root: &Path, secrets: Box<dyn Secrets>) -> Result<Providers, Failure> {
    Ok(Providers::open(&DeviceRoot::open(root)?, secrets)?)
}

fn profile_ref(name: String) -> Result<ProviderProfileRef, Failure> {
    ProviderProfileRef::new(name)
        .map_err(|error| Failure::new(Exit::Usage, format!("the name of the profile: {error}")))
}

fn pi_program(explicit: Option<PathBuf>, config: &Config) -> Result<PathBuf, Failure> {
    if let Some(path) = explicit {
        return std::path::absolute(path)
            .map_err(|error| Failure::new(Exit::Usage, format!("--program: {error}")));
    }
    if let Some(path) = config
        .agents
        .iter()
        .flatten()
        .find(|agent| agent.id == "pi")
        .and_then(|agent| agent.program.clone())
    {
        return Ok(path);
    }
    Err(
        Failure::new(Exit::Usage, "no pi-runtime executable was given")
            .hint("Pass --program <PATH> or configure `[[agents]] id = \"pi\" program = \"...\"`"),
    )
}

fn presets(program: Option<PathBuf>, as_json: bool, config: &Config) -> Result<String, Failure> {
    let pi = pi_program(program, config)?;
    let records = tempfile::tempdir().map_err(|error| Failure::new(Exit::Failed, error))?;
    let workers = Workers::open(worker()?, records.path())
        .map_err(|error| Failure::new(Exit::Failed, error))?;
    let env = environment::of_agents(std::env::vars_os());
    let presets = runtime()?
        .block_on(workers.list_providers(pi, env))
        .map_err(|error| Failure::new(Exit::Failed, error))?;
    if as_json {
        let text = serde_json::to_string_pretty(&presets)
            .map_err(|error| Failure::new(Exit::Failed, error))?;
        return Ok(format!("{text}\n"));
    }
    Ok(format_presets(&presets))
}

fn probe(
    name: String,
    program: Option<PathBuf>,
    as_json: bool,
    config: &Config,
    root: &Path,
    secrets: Box<dyn Secrets>,
) -> Result<String, Failure> {
    let name = profile_ref(name)?;
    let pi = pi_program(program, config)?;
    let absent = Failure::new(
        Exit::Failed,
        format!("this key store has no profile `{}`", name.as_str()),
    );
    if !has_root(root)? {
        return Err(absent);
    }
    let providers = open(root, secrets)?;
    let mut found = None;
    for item in providers.list()? {
        match item {
            Ok(profile) if profile.binding.profile_ref == name => {
                found = Some(profile);
                break;
            }
            Ok(_) => {}
            Err(ProviderError::Entry(corrupt)) if corrupt == name.as_str() => {
                return Err(ProviderError::Entry(corrupt).into());
            }
            Err(_) => {}
        }
    }
    let found = match found {
        Some(profile) => profile,
        None => {
            if let Some(hint) = elsewhere(&providers, &name)? {
                return Err(absent.hint(hint));
            }
            return Err(absent);
        }
    };
    let resolved = providers.resolve(&found.binding, None)?;
    let dir = tempfile::tempdir().map_err(|error| Failure::new(Exit::Failed, error))?;
    let records = dir.path().join("records");
    let scratch = dir.path().join("scratch");
    std::fs::create_dir_all(&records).map_err(|error| Failure::new(Exit::Failed, error))?;
    std::fs::create_dir_all(&scratch).map_err(|error| Failure::new(Exit::Failed, error))?;
    let workers =
        Workers::open(worker()?, &records).map_err(|error| Failure::new(Exit::Failed, error))?;
    let env = environment::of_agents(std::env::vars_os());
    let models = runtime()?
        .block_on(workers.list_models(pi, scratch, resolved.provider, resolved.key, env))
        .map_err(|error| Failure::new(Exit::Failed, error))?;
    if as_json {
        let text = serde_json::to_string_pretty(&models)
            .map_err(|error| Failure::new(Exit::Failed, error))?;
        return Ok(format!("{text}\n"));
    }
    Ok(format_models(&models))
}

fn format_presets(presets: &[ProviderPreset]) -> String {
    let mut out = String::new();
    for preset in presets {
        let access = match preset.access {
            ProviderAccess::Api => "api",
            ProviderAccess::Gateway => "gateway",
            ProviderAccess::Local => "local",
        };
        let plan = preset
            .plan
            .as_deref()
            .map_or_else(String::new, |plan| format!(" plan={plan}"));
        let apis: Vec<_> = preset
            .routes
            .iter()
            .map(|route| protocol_name(route.protocol))
            .collect();
        let _ = writeln!(
            out,
            "{}{plan} ({access}) — {} [{}]",
            preset.provider,
            preset.name,
            apis.join(", ")
        );
    }
    out
}

fn format_models(models: &[DiscoveredModel]) -> String {
    let mut out = String::new();
    for model in models {
        let mut details = Vec::new();
        if let Some(ctx) = model.context_window {
            details.push(format!("ctx={ctx}"));
        }
        if let Some(max) = model.max_tokens {
            details.push(format!("max={max}"));
        }
        if let Some(modalities) = &model.input_modalities {
            details.push(format!("in={}", modalities.join("+")));
        }
        if model.supports_reasoning == Some(true) {
            details.push("reasoning".into());
        }
        if let Some(recommended) = model.recommended {
            details.push(format!("recommended={}", protocol_name(recommended)));
        }
        if details.is_empty() {
            let _ = writeln!(out, "{}", model.id);
        } else {
            let _ = writeln!(out, "{} ({})", model.id, details.join(", "));
        }
    }
    out
}

fn protocol_name(protocol: Protocol) -> &'static str {
    match protocol {
        Protocol::OpenAiChat => "openai-chat",
        Protocol::OpenAiResponses => "openai-responses",
        Protocol::AnthropicMessages => "anthropic-messages",
        Protocol::GoogleGenerativeAi => "google-generative-ai",
    }
}

fn describe(profile: &Profile) -> String {
    let Provider {
        base_url,
        model,
        plan,
        temperature,
        ..
    } = &profile.provider;
    let key = match profile.key {
        KeyState::Stored => "stored",
        KeyState::Missing => "missing",
        KeyState::NotNeeded => "not needed",
    };
    let ProviderProfileBinding {
        profile_ref,
        profile_revision,
        profile_hash,
        required_capabilities,
    } = &profile.binding;
    let can: Vec<_> = required_capabilities
        .iter()
        .map(|capability| capability.as_str())
        .collect();
    let plan_line = plan
        .as_deref()
        .map_or_else(String::new, |plan| format!("Plan:     {plan}\n"));
    let temperature_line = temperature.map_or_else(String::new, |temperature| {
        format!("Temperature: {temperature}\n")
    });
    format!(
        "Profile:  {}\nRevision: {}\nHash:     {}\nCan:      {}\n{plan_line}Service:  {base_url}\nModel:    {model}\n{temperature_line}Key:      {key}\n",
        profile_ref.as_str(),
        profile_revision.as_str(),
        profile_hash.as_str(),
        can.join(", "),
    )
}
