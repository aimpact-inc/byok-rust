//! Device-local BYOK web search policy and credential custody.
//!
//! One key store entry holds the whole policy and all slot keys so updates are atomic. A small
//! non-secret file (`web-search`) in the device root tracks the random key-store slot name and
//! which key stores may hold an entry (matching [`crate::providers`]).

use crate::gateway::{Definition, Grant, GrantHolder, Listed, Permission, Tools};
use crate::home::DeviceRoot;
use crate::identity::Secrets;
use async_trait::async_trait;
use byok_platform::directory::{Directory, FileVersion, ReplaceError};
use byok_platform::key_store::{KeyStoreError, MAX_SECRET_BYTES};
use reqwest::Client;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use reqwest::redirect::Policy;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::{self, Read as _};
use std::net::IpAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use url::{Host, Url};
use zeroize::Zeroizing;

pub use crate::providers::{KeyState, Place};
pub use byok_runtime::{
    BYOK_WEB_SEARCH_SERVER, BYOK_WEB_SEARCH_TOOL, MagpieSearch, Protocol, Provider, ProviderKey,
    SearchCapability, SearchChannelKind, SearchCitation, SearchCostClass, SearchFallback,
    SearchKeys, SearchPolicy, SearchPoolStrategy, SearchProvenance, SearchQuery, SearchResponse,
    SearchRoute, SearchToolBackend, SearchToolProvider, SearchToolTarget, SearcherModel, ToolCall,
    WebSearch,
};

const INDEX_FILE: &str = "web-search";
const MAX_SLOTS: usize = 32;
const MAX_KEYS_PER_SLOT: usize = 16;
const MAX_POOL_PROVIDERS: usize = 16;
const MAX_RESULTS: u32 = 20;
const MIN_SEARCHER_TOKENS: u64 = 64;
const MAX_SEARCHER_TOKENS: u64 = 8192;

#[derive(Debug, thiserror::Error)]
pub enum SearchError {
    #[error("the search configuration is invalid: {0}")]
    Invalid(&'static str),
    #[error("the search credential slot `{0}` is invalid")]
    InvalidSlot(String),
    #[error("the search credential slot `{0}` is not declared by this configuration")]
    UnknownSlot(String),
    #[error("no key change was given for search credential slot `{0}`")]
    MissingChange(String),
    #[error("the search credential slot `{0}` requires a key")]
    KeyRequired(String),
    #[error("the search credential slot `{0}` has no stored key")]
    MissingKey(String),
    #[error("the search credential slot `{0}` changed target service, so its key cannot be kept")]
    NothingToKeep(String),
    #[error("a search key is empty, has too many entries, or contains a line break or NUL")]
    Key,
    #[error("the search configuration and its keys take more than {MAX_SECRET_BYTES} bytes")]
    TooLong,
    #[error("the stored web search entry is not one that this version wrote")]
    Entry,
    #[error("the file `{INDEX_FILE}` of the device root: {0}")]
    Index(#[source] io::Error),
    #[error("the system gives no random numbers")]
    Random,
    #[error(transparent)]
    KeyStore(#[from] KeyStoreError),
}

pub type Result<T, E = SearchError> = std::result::Result<T, E>;

/// Key update action for one search credential slot.
#[derive(Clone, Debug)]
pub enum SlotChange {
    Set(Vec<ProviderKey>),
    /// Preserves the stored keys only when the slot targets the exact same service identity.
    Keep,
    /// Valid only for optional-key providers (`tinyfish`, `searxng`) or `local` searchers.
    NotNeeded,
}

/// Non-secret status of one search credential slot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SlotStatus {
    pub slot: String,
    pub keys: usize,
    pub state: KeyStateView,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum KeyStateView {
    Stored,
    Missing,
    NotNeeded,
}

impl From<KeyState> for KeyStateView {
    fn from(state: KeyState) -> Self {
        match state {
            KeyState::Stored => Self::Stored,
            KeyState::Missing => Self::Missing,
            KeyState::NotNeeded => Self::NotNeeded,
        }
    }
}

/// Stored web search policy without any secret key bytes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfiguredSearch {
    pub search: WebSearch,
    pub slots: Vec<SlotStatus>,
}

/// Resolved policy and keys attached to a launch for a search-capable runtime.
#[derive(Clone, Debug)]
pub struct ResolvedSearch {
    pub search: WebSearch,
    pub keys: SearchKeys,
}

/// Device-local custody for configurable BYOK web search.
pub struct Search {
    directory: Mutex<Directory>,
    secrets: Box<dyn Secrets>,
    _lock: DeviceRoot,
}

impl fmt::Debug for Search {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Search").finish_non_exhaustive()
    }
}

impl Search {
    pub fn open(root: &DeviceRoot, secrets: Box<dyn Secrets>) -> Result<Self> {
        let directory = Directory::open(root.path()).map_err(SearchError::Index)?;
        Ok(Self {
            directory: Mutex::new(directory),
            secrets,
            _lock: root.share(),
        })
    }

    pub fn put(
        &self,
        search: WebSearch,
        changes: BTreeMap<String, SlotChange>,
    ) -> Result<ConfiguredSearch> {
        validate_policy(&search)?;
        let declared = search.credential_slots();
        if declared.len() > MAX_SLOTS {
            return Err(SearchError::Invalid(
                "at most 32 credential slots are allowed",
            ));
        }
        let declared_names: BTreeSet<&str> = declared.iter().map(|(s, _)| s.as_str()).collect();
        for name in changes.keys() {
            if !declared_names.contains(name.as_str()) {
                return Err(SearchError::UnknownSlot(name.clone()));
            }
        }
        let directory = self.directory();
        let (mut index, seen) = Index::read(&directory)?;
        let previous = self.read(&index)?;
        let mut slots = BTreeMap::new();
        for (slot, required) in declared {
            let change = changes
                .get(&slot)
                .ok_or_else(|| SearchError::MissingChange(slot.clone()))?;
            let record = match change {
                SlotChange::Set(keys) => SlotRecord {
                    needs_key: true,
                    keys: checked_keys(keys)?,
                },
                SlotChange::NotNeeded => {
                    if required {
                        return Err(SearchError::KeyRequired(slot));
                    }
                    SlotRecord {
                        needs_key: false,
                        keys: Vec::new(),
                    }
                }
                SlotChange::Keep => {
                    let Some(old) = &previous else {
                        return Err(SearchError::NothingToKeep(slot));
                    };
                    if slot_targets(&old.search, &slot) != slot_targets(&search, &slot) {
                        return Err(SearchError::NothingToKeep(slot));
                    }
                    let Some(old_slot) = old.slots.get(&slot) else {
                        return Err(SearchError::NothingToKeep(slot));
                    };
                    if required && old_slot.keys.is_empty() {
                        return Err(SearchError::KeyRequired(slot));
                    }
                    SlotRecord {
                        needs_key: old_slot.needs_key,
                        keys: old_slot.keys.clone(),
                    }
                }
            };
            slots.insert(slot, record);
        }
        let entry = Entry { search, slots };
        let configured = entry.checked_configured()?;
        let bytes = entry.encode();
        if bytes.len() > MAX_SECRET_BYTES {
            return Err(SearchError::TooLong);
        }
        let is_new_random = index.random.is_none();
        let name = index.ensure_slot()?;
        let is_new_here = index.stores.insert(self.place());
        if is_new_random || is_new_here {
            index.write(&directory, seen)?;
        }
        self.secrets.write(&name, &bytes)?;
        Ok(configured)
    }

    pub fn status(&self) -> Result<Option<ConfiguredSearch>> {
        let entry = {
            let directory = self.directory();
            let (index, _) = Index::read(&directory)?;
            self.read(&index)?
        };
        entry.map(|entry| entry.checked_configured()).transpose()
    }

    pub fn resolve(&self) -> Result<Option<ResolvedSearch>> {
        let entry = {
            let directory = self.directory();
            let (index, _) = Index::read(&directory)?;
            self.read(&index)?
        };
        let Some(entry) = entry else {
            return Ok(None);
        };
        let configured = entry.checked_configured()?;
        let mut keys = SearchKeys::default();
        for (slot, required) in configured.search.credential_slots() {
            let record = entry.slots.get(&slot).ok_or(SearchError::Entry)?;
            if record.keys.is_empty() {
                if required || record.needs_key {
                    return Err(SearchError::MissingKey(slot));
                }
                continue;
            }
            let list = record
                .keys
                .iter()
                .map(|secret| ProviderKey::new(secret.to_string()))
                .collect();
            keys.insert(slot, list);
        }
        Ok(Some(ResolvedSearch {
            search: configured.search,
            keys,
        }))
    }

    pub fn elsewhere(&self) -> Result<BTreeSet<Place>> {
        let (mut index, _) = Index::read(&self.directory())?;
        index.stores.remove(&self.place());
        Ok(index.stores)
    }

    pub fn clear(&self) -> Result<bool> {
        let directory = self.directory();
        let (mut index, seen) = Index::read(&directory)?;
        let Some(name) = index.name() else {
            return Ok(false);
        };
        let is_here = self.secrets.read(&name)?.map(Zeroizing::new).is_some();
        if !index.stores.remove(&self.place()) && !is_here {
            return Ok(false);
        }
        self.secrets.delete(&name)?;
        if index.stores.is_empty() {
            index.random = None;
        }
        index.write(&directory, seen)?;
        Ok(true)
    }

    fn place(&self) -> Place {
        self.secrets
            .file()
            .map_or(Place::System, |file| Place::File(format!("{file:?}")))
    }

    fn directory(&self) -> MutexGuard<'_, Directory> {
        self.directory.lock().expect("search config poisoned")
    }

    fn read(&self, index: &Index) -> Result<Option<Entry>> {
        let Some(name) = index.name() else {
            return Ok(None);
        };
        let Some(bytes) = self.secrets.read(&name)?.map(Zeroizing::new) else {
            return Ok(None);
        };
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| SearchError::Entry)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Entry {
    search: WebSearch,
    slots: BTreeMap<String, SlotRecord>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SlotRecord {
    needs_key: bool,
    keys: Vec<Zeroizing<String>>,
}

impl Entry {
    fn encode(&self) -> Zeroizing<Vec<u8>> {
        Zeroizing::new(serde_json::to_vec(self).expect("a search entry always has a JSON form"))
    }

    fn checked_configured(&self) -> Result<ConfiguredSearch> {
        validate_policy(&self.search).map_err(|_| SearchError::Entry)?;
        let declared = self.search.credential_slots();
        if declared.len() != self.slots.len() {
            return Err(SearchError::Entry);
        }
        let mut slots = Vec::with_capacity(declared.len());
        for (slot, required) in declared {
            let record = self.slots.get(&slot).ok_or(SearchError::Entry)?;
            if record.keys.len() > MAX_KEYS_PER_SLOT
                || record
                    .keys
                    .iter()
                    .any(|key| key.is_empty() || key.contains(['\0', '\r', '\n']))
            {
                return Err(SearchError::Entry);
            }
            let state = match (record.needs_key, record.keys.is_empty()) {
                (true, false) => KeyState::Stored,
                (true, true) => KeyState::Missing,
                (false, true) if !required => KeyState::NotNeeded,
                _ => return Err(SearchError::Entry),
            };
            slots.push(SlotStatus {
                slot,
                keys: record.keys.len(),
                state: state.into(),
            });
        }
        Ok(ConfiguredSearch {
            search: self.search.clone(),
            slots,
        })
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Index {
    random: Option<String>,
    stores: BTreeSet<Place>,
}

impl Index {
    fn name(&self) -> Option<String> {
        self.random
            .as_deref()
            .map(|random| format!("byok-search-{random}"))
    }

    fn ensure_slot(&mut self) -> Result<String> {
        if let Some(name) = self.name() {
            return Ok(name);
        }
        let mut random = [0; 16];
        getrandom::fill(&mut random).map_err(|_| SearchError::Random)?;
        let hex = format!("{:032x}", u128::from_be_bytes(random));
        self.random = Some(hex);
        Ok(self.name().expect("just assigned"))
    }

    fn read(directory: &Directory) -> Result<(Self, Option<FileVersion>)> {
        let read = || -> io::Result<_> {
            let mut file = match directory.open_file(Path::new(INDEX_FILE)) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    return Ok((Self::default(), None));
                }
                file => file?,
            };
            let seen = FileVersion::of(&file)?;
            let mut text = Vec::new();
            file.read_to_end(&mut text)?;
            Ok((serde_json::from_slice(&text)?, Some(seen)))
        };
        read().map_err(SearchError::Index)
    }

    fn write(&self, directory: &Directory, seen: Option<FileVersion>) -> Result<()> {
        let text = serde_json::to_vec(self).expect("an index always has a JSON form");
        directory
            .replace_file(Path::new(INDEX_FILE), &text, seen)
            .map_err(|error| match error {
                ReplaceError::Io(error) => SearchError::Index(error),
                ReplaceError::Changed => SearchError::Index(io::Error::other(error)),
            })
    }
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum SlotTarget {
    Tool {
        provider: SearchToolProvider,
        endpoint: String,
    },
    Searcher {
        vendor: String,
        plan: Option<String>,
        protocol: Option<&'static str>,
        base_url: Option<String>,
    },
}

fn slot_targets(search: &WebSearch, slot: &str) -> BTreeSet<SlotTarget> {
    let mut targets = BTreeSet::new();
    let add_tool = |backend: &SearchToolBackend, out: &mut BTreeSet<SlotTarget>| {
        let mut push = |target: &SearchToolTarget| {
            if target.credential_slot() == slot {
                let endpoint = target
                    .endpoint
                    .as_deref()
                    .or_else(|| target.provider.default_endpoint())
                    .unwrap_or_default()
                    .to_owned();
                out.insert(SlotTarget::Tool {
                    provider: target.provider,
                    endpoint,
                });
            }
        };
        match backend {
            SearchToolBackend::Single { target, .. } => push(target),
            SearchToolBackend::Pool { providers, .. } => {
                for target in providers {
                    push(target);
                }
            }
        }
    };
    match &search.route {
        SearchRoute::Native { .. } => {}
        SearchRoute::Tool(backend)
        | SearchRoute::Auto {
            fallback: SearchFallback::Tool(backend),
            ..
        } => add_tool(backend, &mut targets),
        SearchRoute::Searcher(model)
        | SearchRoute::Auto {
            fallback: SearchFallback::Searcher(model),
            ..
        } => {
            if model.credential_slot() == slot {
                targets.insert(SlotTarget::Searcher {
                    vendor: model.vendor.clone(),
                    plan: model.plan.clone(),
                    protocol: model.protocol.map(protocol_name),
                    base_url: model.base_url.clone(),
                });
            }
        }
        SearchRoute::Auto {
            fallback: SearchFallback::Magpie(_) | SearchFallback::Host,
            ..
        } => {}
    }
    targets
}

fn checked_keys(keys: &[ProviderKey]) -> Result<Vec<Zeroizing<String>>> {
    if keys.is_empty() || keys.len() > MAX_KEYS_PER_SLOT {
        return Err(SearchError::Key);
    }
    let mut checked = Vec::with_capacity(keys.len());
    for key in keys {
        let secret = key.expose();
        if secret.is_empty() || secret.contains(['\0', '\r', '\n']) {
            return Err(SearchError::Key);
        }
        checked.push(Zeroizing::new(secret.to_owned()));
    }
    Ok(checked)
}

fn validate_policy(search: &WebSearch) -> Result<()> {
    match &search.route {
        SearchRoute::Native { .. } => Ok(()),
        SearchRoute::Tool(backend)
        | SearchRoute::Auto {
            fallback: SearchFallback::Tool(backend),
            ..
        } => validate_tool_backend(backend),
        SearchRoute::Searcher(model)
        | SearchRoute::Auto {
            fallback: SearchFallback::Searcher(model),
            ..
        } => validate_searcher(model),
        SearchRoute::Auto {
            fallback: SearchFallback::Magpie(magpie),
            ..
        } => validate_magpie(magpie),
        SearchRoute::Auto {
            fallback: SearchFallback::Host,
            ..
        } => Ok(()),
    }
}

/// Exposes the device-hosted HTTP Search API pool as a read-only MCP tool (`byok_web_search`)
/// without sending API keys into any child runtime environment (`ADR-0024` §3.2 Channel 3, `I9`).
pub struct SearchPoolTools {
    resolved: ResolvedSearch,
    allow_extra_fee: bool,
    calls_used: AtomicU32,
    gate: Option<Arc<dyn Permission>>,
    grant: (GrantHolder, Grant),
    client: Client,
}

impl fmt::Debug for SearchPoolTools {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SearchPoolTools")
            .field("allow_extra_fee", &self.allow_extra_fee)
            .field("max_searches", &self.resolved.search.max_searches)
            .field("has_gate", &self.gate.is_some())
            .finish_non_exhaustive()
    }
}

impl SearchPoolTools {
    /// Wraps a resolved HTTP search pool backend for mounting on [`crate::gateway::Gateway`].
    /// Returns an error if `resolved` does not declare a tool backend.
    pub fn new(
        resolved: ResolvedSearch,
        allow_extra_fee: bool,
        gate: Option<Arc<dyn Permission>>,
    ) -> Result<Self> {
        let Some(_) = tool_backend(&resolved.search) else {
            return Err(SearchError::Invalid(
                "gateway search pool tool requires a tool backend",
            ));
        };
        validate_policy(&resolved.search)?;
        let client = Client::builder()
            .redirect(Policy::none())
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|_| SearchError::Invalid("failed to build search HTTP client"))?;
        Ok(Self {
            resolved,
            allow_extra_fee,
            calls_used: AtomicU32::new(0),
            gate,
            grant: Grant::new(),
            client,
        })
    }

    /// Cost class of one configured tool target.
    pub fn target_cost_class(target: &SearchToolTarget) -> SearchCostClass {
        if target.provider == SearchToolProvider::Searxng {
            return SearchCostClass::SelfHosted;
        }
        let endpoint = target
            .endpoint
            .as_deref()
            .or_else(|| target.provider.default_endpoint())
            .unwrap_or_default();
        if Url::parse(endpoint).is_ok_and(|url| is_loopback(&url)) {
            SearchCostClass::SelfHosted
        } else {
            SearchCostClass::MeteredApi
        }
    }

    fn take_budget(&self) -> std::result::Result<(), String> {
        let Some(limit) = self.resolved.search.max_searches else {
            return Ok(());
        };
        let mut current = self.calls_used.load(Ordering::SeqCst);
        loop {
            if current >= limit {
                return Err(format!("search limit reached ({limit})"));
            }
            match self.calls_used.compare_exchange(
                current,
                current + 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return Ok(()),
                Err(next) => current = next,
            }
        }
    }

    async fn run_pool(&self, query: &SearchQuery) -> std::result::Result<SearchResponse, String> {
        let Some(backend) = tool_backend(&self.resolved.search) else {
            return Err("search tool backend is not configured".into());
        };
        let (targets, count_default) = match backend {
            SearchToolBackend::Single { target, count } => (vec![target], *count),
            SearchToolBackend::Pool {
                strategy,
                providers,
                count,
            } => {
                let mut list: Vec<&SearchToolTarget> = providers.iter().collect();
                if matches!(strategy, Some(SearchPoolStrategy::Random)) && list.len() > 1 {
                    let mut raw = [0u8; 8];
                    if getrandom::fill(&mut raw).is_ok() {
                        let start = (u64::from_le_bytes(raw) as usize) % list.len();
                        list.rotate_left(start);
                    }
                }
                (list, *count)
            }
        };
        let count = query.count.or(count_default).unwrap_or(5).clamp(1, 20);
        let mut last_error = "no permitted search provider available".to_owned();
        let mut skipped_paid = false;
        for target in targets {
            let cost = Self::target_cost_class(target);
            if cost.may_incur_extra_fee() && !self.allow_extra_fee {
                skipped_paid = true;
                continue;
            }
            let endpoint = target
                .endpoint
                .as_deref()
                .or_else(|| target.provider.default_endpoint())
                .unwrap_or_default();
            if let Err(err) = check_url(endpoint, true) {
                last_error = err.to_string();
                continue;
            }
            let key = self
                .resolved
                .keys
                .get(target.credential_slot())
                .and_then(|keys| keys.first())
                .map(|secret| Zeroizing::new(secret.expose().to_owned()));
            match execute_tool_target(
                &self.client,
                target.provider,
                endpoint,
                key.as_ref(),
                query,
                count,
                cost,
            )
            .await
            {
                Ok(response) => return Ok(response),
                Err(err) => {
                    last_error = redact_secrets(&err, self.resolved.keys.secrets());
                }
            }
        }
        if skipped_paid && last_error == "no permitted search provider available" {
            return Err("extra fee search is disabled by policy".into());
        }
        Err(last_error)
    }
}

impl Search {
    /// Builds a read-only gateway MCP tool wrapping the currently stored HTTP search pool.
    pub fn tool_server(
        &self,
        allow_extra_fee: bool,
        gate: Option<Arc<dyn Permission>>,
    ) -> Result<Option<Arc<SearchPoolTools>>> {
        let Some(resolved) = self.resolve()? else {
            return Ok(None);
        };
        if tool_backend(&resolved.search).is_none() {
            return Ok(None);
        }
        SearchPoolTools::new(resolved, allow_extra_fee, gate).map(|tools| Some(Arc::new(tools)))
    }
}

#[async_trait]
impl Tools for SearchPoolTools {
    fn listed(&self) -> Listed {
        let schema = json!({
            "type": "object",
            "required": ["query"],
            "additionalProperties": false,
            "properties": {
                "query": { "type": "string", "minLength": 1, "maxLength": 10000 },
                "count": { "type": "integer", "minimum": 1, "maximum": 20 },
                "allowedDomains": {
                    "type": "array",
                    "maxItems": 20,
                    "items": { "type": "string", "minLength": 1, "maxLength": 256 }
                },
                "blockedDomains": {
                    "type": "array",
                    "maxItems": 20,
                    "items": { "type": "string", "minLength": 1, "maxLength": 256 }
                },
                "recencyDays": { "type": "integer", "minimum": 1, "maximum": 3650 }
            }
        });
        let Ok(input_schema) = RawValue::from_string(schema.to_string()) else {
            unreachable!("schema JSON is valid")
        };
        let definition = Definition {
            name: BYOK_WEB_SEARCH_TOOL.into(),
            description: "Search the public web through the device-configured search API pool \
                and return source citations with provenance metadata."
                .into(),
            input_schema,
            only_reads: true,
            is_harmless: true,
        };
        Listed::new(BYOK_WEB_SEARCH_SERVER, vec![definition])
    }

    fn is_for_read_only(&self, tool: &str) -> bool {
        tool == BYOK_WEB_SEARCH_TOOL
    }

    async fn call(&self, tool: &str, arguments: &str) -> std::result::Result<String, String> {
        if tool != BYOK_WEB_SEARCH_TOOL {
            return Err(format!("unknown search tool `{tool}`"));
        }
        let query: SearchQuery = serde_json::from_str(arguments)
            .map_err(|error| format!("invalid search arguments: {error}"))?;
        query.validate().map_err(str::to_owned)?;
        self.take_budget()?;
        let response = self.run_pool(&query).await?;
        let payload = json!({
            "summary": response.summary,
            "results": response.provenance.citations,
            "provenance": response.provenance,
        });
        serde_json::to_string(&payload).map_err(|error| error.to_string())
    }
}

#[async_trait]
impl Permission for SearchPoolTools {
    async fn ask(&self, call: &ToolCall) -> std::result::Result<Grant, String> {
        if let Some(gate) = &self.gate {
            gate.ask(call).await
        } else {
            Ok(self.grant.1.clone())
        }
    }
}

fn tool_backend(search: &WebSearch) -> Option<&SearchToolBackend> {
    match &search.route {
        SearchRoute::Tool(backend)
        | SearchRoute::Auto {
            fallback: SearchFallback::Tool(backend),
            ..
        } => Some(backend),
        SearchRoute::Native { .. }
        | SearchRoute::Searcher(_)
        | SearchRoute::Auto {
            fallback: SearchFallback::Searcher(_) | SearchFallback::Magpie(_) | SearchFallback::Host,
            ..
        } => None,
    }
}

async fn execute_tool_target(
    client: &Client,
    provider: SearchToolProvider,
    endpoint: &str,
    key: Option<&Zeroizing<String>>,
    query: &SearchQuery,
    count: u32,
    cost: SearchCostClass,
) -> std::result::Result<SearchResponse, String> {
    let mut request = if matches!(
        provider,
        SearchToolProvider::Brave | SearchToolProvider::Searxng
    ) {
        let mut req = client.get(endpoint).header(ACCEPT, "application/json");
        let mut pairs = vec![("q", query.query.clone())];
        if provider == SearchToolProvider::Searxng {
            pairs.push(("format", "json".into()));
        } else {
            pairs.push(("count", count.to_string()));
        }
        req = req.query(&pairs);
        if let Some(key) = key {
            if provider == SearchToolProvider::Brave {
                req = req.header("X-Subscription-Token", key.as_str());
            } else {
                req = req.header(AUTHORIZATION, format!("Bearer {}", key.as_str()));
            }
        }
        req
    } else {
        let mut body = json!({
            "query": query.query,
            "max_results": count,
        });
        if !query.allowed_domains.is_empty() {
            body["include_domains"] = json!(query.allowed_domains);
        }
        if !query.blocked_domains.is_empty() {
            body["exclude_domains"] = json!(query.blocked_domains);
        }
        if let Some(days) = query.recency_days {
            body["days"] = json!(days);
        }
        let mut req = client
            .post(endpoint)
            .header(ACCEPT, "application/json")
            .header(CONTENT_TYPE, "application/json")
            .body(body.to_string());
        if let Some(key) = key {
            req = req.header(AUTHORIZATION, format!("Bearer {}", key.as_str()));
        }
        req
    };
    let _ = &mut request;
    let response = request
        .send()
        .await
        .map_err(|_| "search provider request failed".to_owned())?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("search provider returned HTTP {}", status.as_u16()));
    }
    let body = response
        .bytes()
        .await
        .map_err(|_| "failed to read search response".to_owned())?;
    if body.len() > 1024 * 1024 {
        return Err("search response exceeded 1 MiB limit".into());
    }
    let parsed: Value = serde_json::from_slice(&body)
        .map_err(|_| "invalid JSON from search provider".to_owned())?;
    let secret = key.map(|value| value.as_str()).unwrap_or("");
    let raw_items = parsed["results"]
        .as_array()
        .or_else(|| parsed["web"]["results"].as_array())
        .or_else(|| parsed["data"].as_array());
    let citations = raw_items
        .into_iter()
        .flatten()
        .filter_map(|item| {
            let url = item["url"].as_str()?;
            let parsed_url = Url::parse(url).ok()?;
            if !matches!(parsed_url.scheme(), "https" | "http")
                || !parsed_url.username().is_empty()
                || parsed_url.password().is_some()
                || (!secret.is_empty() && url.contains(secret))
            {
                return None;
            }
            let text = |key: &str| {
                item[key]
                    .as_str()
                    .map(|value| redact_secrets(value, std::iter::once(secret)))
            };
            Some(SearchCitation {
                url: parsed_url.to_string(),
                title: text("title"),
                snippet: text("content")
                    .or_else(|| text("snippet"))
                    .or_else(|| text("description")),
                published_at: text("published_date").or_else(|| text("publishedAt")),
            })
        })
        .take(count as usize)
        .collect();
    Ok(SearchResponse {
        summary: parsed["answer"]
            .as_str()
            .map(|value| redact_secrets(value, std::iter::once(secret))),
        provenance: SearchProvenance {
            channel: SearchChannelKind::HttpPool,
            extra_fee_possible: cost.may_incur_extra_fee(),
            degraded_from: None,
            degraded_reason: None,
            citations,
        },
    })
}

fn redact_secrets<'a>(text: &str, secrets: impl IntoIterator<Item = &'a str>) -> String {
    let mut out = text.to_owned();
    for secret in secrets {
        if !secret.is_empty() {
            out = out.replace(secret, "[redacted]");
        }
    }
    let end = out.floor_char_boundary(4096);
    out[..end].to_owned()
}

fn validate_tool_backend(backend: &SearchToolBackend) -> Result<()> {
    let check_count = |count: Option<u32>| {
        if count.is_some_and(|n| !(1..=MAX_RESULTS).contains(&n)) {
            return Err(SearchError::Invalid("count must be between 1 and 20"));
        }
        Ok(())
    };
    let check_target = |target: &SearchToolTarget| {
        if let Some(slot) = target.credential.as_deref()
            && !WebSearch::valid_slot(slot)
        {
            return Err(SearchError::InvalidSlot(slot.to_owned()));
        }
        let endpoint = target
            .endpoint
            .as_deref()
            .or_else(|| target.provider.default_endpoint())
            .filter(|value| !value.trim().is_empty())
            .ok_or(SearchError::Invalid(
                "this search provider requires an explicit endpoint",
            ))?;
        check_url(endpoint, true)
    };
    match backend {
        SearchToolBackend::Single { target, count } => {
            check_count(*count)?;
            check_target(target)
        }
        SearchToolBackend::Pool {
            providers, count, ..
        } => {
            check_count(*count)?;
            if providers.is_empty() || providers.len() > MAX_POOL_PROVIDERS {
                return Err(SearchError::Invalid(
                    "providers pool must contain 1 to 16 entries",
                ));
            }
            for target in providers {
                check_target(target)?;
            }
            Ok(())
        }
    }
}

fn validate_searcher(model: &SearcherModel) -> Result<()> {
    if model.vendor.trim().is_empty() {
        return Err(SearchError::Invalid("searcher vendor must not be empty"));
    }
    if model.model.trim().is_empty() {
        return Err(SearchError::Invalid("searcher model must not be empty"));
    }
    if let Some(slot) = model.credential.as_deref()
        && !WebSearch::valid_slot(slot)
    {
        return Err(SearchError::InvalidSlot(slot.to_owned()));
    }
    if model.max_calls == Some(0) {
        return Err(SearchError::Invalid("searcher maxCalls must be positive"));
    }
    if model
        .max_tokens
        .is_some_and(|n| !(MIN_SEARCHER_TOKENS..=MAX_SEARCHER_TOKENS).contains(&n))
    {
        return Err(SearchError::Invalid(
            "searcher maxTokens must be between 64 and 8192",
        ));
    }
    if let Some(url) = &model.base_url {
        check_url(url, model.local)?;
    }
    Ok(())
}

fn validate_magpie(magpie: &MagpieSearch) -> Result<()> {
    let raw = magpie
        .base_url
        .as_deref()
        .unwrap_or("http://127.0.0.1:3425");
    let url = Url::parse(raw).map_err(|_| SearchError::Invalid("invalid Magpie URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
        || !is_loopback(&url)
    {
        return Err(SearchError::Invalid(
            "Magpie search requires a loopback origin URL",
        ));
    }
    if magpie.max_calls == Some(0) {
        return Err(SearchError::Invalid("Magpie maxCalls must be positive"));
    }
    Ok(())
}

/// Device storage allows HTTPS, loopback HTTP, or LAN HTTP (when permitted); `byok-worker` enforces
/// the active model provider's `allow_lan_http` opt-in at session start.
fn check_url(raw: &str, allow_http_local_or_lan: bool) -> Result<()> {
    let url = Url::parse(raw).map_err(|_| SearchError::Invalid("endpoint is not a URL"))?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(SearchError::Invalid(
            "endpoint must not contain credentials, query, or fragment",
        ));
    }
    let ip = match url.host() {
        Some(Host::Ipv4(addr)) => Some(IpAddr::V4(addr)),
        Some(Host::Ipv6(addr)) => Some(addr.to_canonical()),
        Some(Host::Domain(_)) => None,
        None => return Err(SearchError::Invalid("endpoint has no host")),
    };
    if ip.is_some_and(|addr| addr.is_unspecified()) {
        return Err(SearchError::Invalid(
            "endpoint must not use an unspecified IP address",
        ));
    }
    let is_lan = url.host_str().is_some_and(Provider::is_lan_host);
    let http_ok =
        url.scheme() == "http" && allow_http_local_or_lan && (is_loopback(&url) || is_lan);
    if url.scheme() != "https" && !http_ok {
        return Err(SearchError::Invalid(
            "endpoint must use HTTPS (or loopback/LAN HTTP when permitted)",
        ));
    }
    Ok(())
}

fn protocol_name(protocol: Protocol) -> &'static str {
    match protocol {
        Protocol::OpenAiChat => "openai-completions",
        Protocol::OpenAiResponses => "openai-responses",
        Protocol::AnthropicMessages => "anthropic-messages",
        Protocol::GoogleGenerativeAi => "google-generative-ai",
    }
}

fn is_loopback(url: &Url) -> bool {
    let host = url.host_str().unwrap_or_default();
    let address = host.trim_matches(['[', ']']).parse::<IpAddr>();
    let host = host.trim_end_matches('.');
    host == "localhost"
        || host.ends_with(".localhost")
        || address.is_ok_and(|address| address.to_canonical().is_loopback())
}
