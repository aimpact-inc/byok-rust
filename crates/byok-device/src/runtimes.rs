//! Chooses the runtime of an offer before the claim, and refuses what this device cannot do.
//!
//! What a runtime can do is in its [`Descriptor`](byok_runtime::Descriptor), and [`probe`] compares
//! the launch with it. So this module only fills the launch, and gives a refusal its name on the
//! wire.

use crate::accounts::{AccountError, Accounts};
use crate::gateway::Permission;
use crate::home::Homes;
use crate::providers::{KeyState, ProviderError, Providers};
use crate::search::{ResolvedSearch, Search, SearchError, SearchPoolTools, SearchRoute};
use crate::tasks::capabilities;
use crate::workspaces::Place;
use async_trait::async_trait;
use byok_kernel::Executor;
use byok_runtime::{
    Descriptor, Found, Launch, OpenError, Provider, Runtime, ToolCall, ToolGate, Unavailable,
    UnavailableCause, Verdict, WITHOUT_ASKING, probe,
};
use byok_wire::v9::common::{HarnessId, RuntimeUnavailableCause};
use byok_wire::v9::conn::{
    DefaultModelMode, HarnessCapabilities, HarnessInfo, HarnessVersion, SelectionCapabilities,
    SelectionMode, UnavailableHarness,
};
use byok_wire::v9::lifecycle::DeclineCode;
use byok_wire::v9::offer::{ExecutionTarget, HarnessSelection, HarnessTarget};
use byok_wire::v9::{Checked, PayloadError, UniqueList};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use std::{fs, io};
use tokio::sync::{mpsc, watch};
use tokio::task::spawn_blocking;
use tokio::time::{Instant, timeout_at};

/// How long a start waits for the agents. One that is slower is not in the hello of this start.
const LOOK_WITHIN: Duration = Duration::from_secs(60);

/// The agents that the user of this device lets work without asking, see [`Launch::without_asking`].
/// Only the user may change it, so nothing that comes from the Host may reach it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Consent {
    #[default]
    Nobody,
    Everybody,
    Only(BTreeSet<Executor>),
}

impl Consent {
    pub fn covers(&self, runtime: &Executor) -> bool {
        match self {
            Self::Nobody => false,
            Self::Everybody => true,
            Self::Only(runtimes) => runtimes.contains(runtime),
        }
    }
}

/// A runtime that the product offers on this device.
#[derive(Clone)]
pub struct Candidate {
    pub runtime: Arc<dyn Runtime>,
    /// `None` takes the one that the user has installed.
    pub executable: Option<PathBuf>,
}

impl fmt::Debug for Candidate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Candidate")
            .field("runtime", self.runtime.descriptor())
            .field("executable", &self.executable)
            .finish()
    }
}

/// See [`Runtimes::choose`].
#[derive(Clone)]
pub struct Runtimes {
    candidates: Vec<Candidate>,
    providers: Arc<Providers>,
    search: Option<Arc<Search>>,
    accounts: Option<Arc<Accounts>>,
    consent: watch::Receiver<Consent>,
    own_rules: BTreeSet<Executor>,
}

impl fmt::Debug for Runtimes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(&self.candidates).finish()
    }
}

/// What an offer runs with.
#[derive(Clone)]
pub struct Chosen {
    pub runtime: Arc<dyn Runtime>,
    pub launch: Launch,
    /// See [`Work::own_rules`](crate::executions::Work::own_rules).
    pub own_rules: bool,
}

impl fmt::Debug for Chosen {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Chosen")
            .field("runtime", self.runtime.descriptor())
            .field("launch", &self.launch)
            .field("own_rules", &self.own_rules)
            .finish()
    }
}

/// Why this device does not take an offer. All of it may go to the Host, so it names no path.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{reason}")]
pub struct Refusal {
    pub reason: String,
    pub code: Option<DeclineCode>,
    /// Only with [`DeclineCode::RuntimeUnavailable`].
    pub cause: Option<RuntimeUnavailableCause>,
    /// The same offer can succeed later, or on another device.
    pub retryable: bool,
}

/// The agents of a device, as its hello names them.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Scan {
    pub usable: Vec<HarnessInfo>,
    pub unavailable: Vec<UnavailableHarness>,
}

impl Runtimes {
    /// Looks for every agent, with `env` as its environment. One without a model service of its own
    /// is usable when a profile of this device serves it. An offer is probed again, so this is only
    /// what a Host learns before it makes one.
    pub async fn scan(
        &self,
        homes: &Homes,
        env: BTreeMap<OsString, OsString>,
        host_approves: bool,
    ) -> io::Result<Scan> {
        let scratch = homes.scratch()?;
        let place = Place {
            home: scratch.clone(),
            reads: None,
            scratch: scratch.clone(),
            state: scratch.clone(),
        };
        let launch = place.launch(env);
        let providers = self.providers.clone();
        let services = spawn_blocking(move || {
            let profiles = providers.list().ok()?;
            let is_damaged = profiles.iter().any(Result::is_err);
            let profiles = profiles.into_iter().flatten();
            let ready = profiles.filter(|profile| profile.key != KeyState::Missing);
            let ready: Vec<_> = ready.map(|profile| profile.provider).collect();
            (!is_damaged || !ready.is_empty()).then_some(ready)
        });
        let services = Arc::new(services.await.ok().flatten());
        let search_policy = match self.search.clone() {
            Some(search) if !host_approves => {
                let resolved = spawn_blocking(move || search.resolve()).await;
                match resolved {
                    Ok(Ok(Some(resolved))) => Some(Ok(resolved.search)),
                    Ok(Ok(None)) => None,
                    Ok(Err(_)) | Err(_) => Some(Err(RuntimeUnavailableCause::ProbeFailed)),
                }
            }
            _ => None,
        };
        let looks: Vec<_> = self
            .candidates
            .iter()
            .map(|candidate| {
                let mut launch = launch.clone();
                launch.without_asking = self.consents(&launch, candidate.runtime.descriptor());
                let search_policy = search_policy.clone();
                let (candidate, services) = (candidate.clone(), services.clone());
                tokio::spawn(async move {
                    if candidate.runtime.descriptor().search {
                        match search_policy {
                            Some(Ok(policy)) => launch.search = Some(policy),
                            Some(Err(cause)) => return Err(cause),
                            None => {}
                        }
                    }
                    let services = services.as_ref().as_deref();
                    candidate.look(launch, services).await
                })
            })
            .collect();
        let deadline = Instant::now() + LOOK_WITHIN;
        let has_accounts = self.accounts.is_some();
        let mut scan = Scan::default();
        for (candidate, look) in self.candidates.iter().zip(looks) {
            let descriptor = candidate.runtime.descriptor();
            let Ok(id) = HarnessId::new(descriptor.id.as_str()) else {
                // No offer can name it either.
                continue;
            };
            // The look goes on without a reader, because its end also ends the worker.
            let looked = match timeout_at(deadline, look).await {
                Ok(looked) => looked.unwrap_or(Err(RuntimeUnavailableCause::ProbeFailed)),
                Err(_) => Err(RuntimeUnavailableCause::ProbeTimeout),
            };
            match looked {
                Ok(found) => {
                    let info = info(id, descriptor, found, host_approves, has_accounts)
                        .map_err(io::Error::other)?;
                    scan.usable.push(info);
                }
                Err(cause) => scan.unavailable.push(UnavailableHarness {
                    id,
                    retryable: Refusal::unavailable(cause.clone()).retryable,
                    cause,
                }),
            }
        }
        // What stays goes with the next start.
        let _ = spawn_blocking(move || fs::remove_dir_all(scratch)).await;
        Ok(scan)
    }

    /// An offer that leaves the choice to the device gets the first of the `candidates` that can
    /// run it.
    pub fn new(candidates: Vec<Candidate>, providers: Arc<Providers>) -> Self {
        Self {
            candidates,
            providers,
            search: None,
            accounts: None,
            consent: watch::channel(Consent::Nobody).1,
            own_rules: BTreeSet::new(),
        }
    }

    /// Every offer reads it again, and a task that runs keeps what it began with. Without this the
    /// agents follow the configuration of their user.
    pub fn with_consent(mut self, consent: watch::Receiver<Consent>) -> Self {
        self.consent = consent;
        self
    }

    /// The product of this device lets these agents decide about their own tools, under the rules of
    /// their user, although the Host approves every call of the others. The Host still approves each
    /// call of a tool that the device serves them. It holds only for an offer that names the agent:
    /// one that leaves the choice to the device gets no agent that the Host cannot stop.
    pub fn with_own_rules(mut self, runtimes: BTreeSet<Executor>) -> Self {
        self.own_rules = runtimes;
        self
    }

    /// See [`Launch::without_asking`]. An agent that only reads gets no consent.
    pub(crate) fn consents(&self, launch: &Launch, descriptor: &Descriptor) -> bool {
        !launch.read_only && self.consent.borrow().covers(&descriptor.id)
    }

    /// Attaches device-local BYOK web search configuration for search-capable runtimes.
    pub fn with_search(mut self, search: Arc<Search>) -> Self {
        self.search = Some(search);
        self
    }

    /// Attaches device-managed multi-account isolation storage for account-capable runtimes.
    pub fn with_accounts(mut self, accounts: Arc<Accounts>) -> Self {
        self.accounts = Some(accounts);
        self
    }

    /// Opens the account registry under the running device's locked root for supported runtimes.
    pub fn with_device_accounts(self, homes: &Homes) -> Result<Self, AccountError> {
        let descriptors: Vec<_> = self
            .candidates
            .iter()
            .map(|candidate| candidate.runtime.descriptor())
            .filter(|descriptor| descriptor.accounts.is_some())
            .cloned()
            .collect();
        if descriptors.is_empty() {
            return Ok(self);
        }
        let accounts = Accounts::open(&homes.device_root(), &descriptors)?;
        Ok(self.with_accounts(Arc::new(accounts)))
    }

    /// Returns the attached multi-account store, if any.
    pub fn accounts(&self) -> Option<&Arc<Accounts>> {
        self.accounts.as_ref()
    }

    /// Returns the configured runtime candidates in selection order.
    pub fn candidates(&self) -> &[Candidate] {
        &self.candidates
    }

    /// Returns the first configured candidate that supports `ADR-0015` input preparation.
    pub fn preparer(&self) -> Option<&Candidate> {
        self.candidates
            .iter()
            .find(|candidate| candidate.runtime.descriptor().prepare_input)
    }

    /// Returns the configured candidate with `harness_id` if it supports `ADR-0015` input
    /// preparation.
    pub fn preparer_for(&self, harness_id: &str) -> Option<&Candidate> {
        self.candidates.iter().find(|candidate| {
            let descriptor = candidate.runtime.descriptor();
            descriptor.id.as_str() == harness_id && descriptor.prepare_input
        })
    }

    async fn resolve_search(&self, host_approves: bool) -> Result<Option<ResolvedSearch>, Refusal> {
        if host_approves {
            return Ok(None);
        }
        self.resolve_search_tool().await
    }

    /// Resolves the device search pool policy regardless of `host_approves` so Channel 3 read-only
    /// gateway tools can still mount under `ToolGate` (`ADR-0024` §3.2).
    pub async fn resolve_search_tool(&self) -> Result<Option<ResolvedSearch>, Refusal> {
        let Some(search) = self.search.clone() else {
            return Ok(None);
        };
        let resolved = spawn_blocking(move || search.resolve()).await;
        let Ok(resolved) = resolved else {
            return Err(Refusal::unreadable_search());
        };
        resolved.map_err(|error| match error {
            SearchError::KeyStore(_) => Refusal::unreadable_search(),
            SearchError::Invalid(_)
            | SearchError::InvalidSlot(_)
            | SearchError::UnknownSlot(_)
            | SearchError::MissingChange(_)
            | SearchError::KeyRequired(_)
            | SearchError::MissingKey(_)
            | SearchError::NothingToKeep(_)
            | SearchError::Key
            | SearchError::TooLong
            | SearchError::Entry
            | SearchError::Index(_)
            | SearchError::Random => Refusal::unable(error.to_string()),
        })
    }

    /// Builds a Channel 3 read-only gateway search tool for runtimes that accept MCP servers
    /// (including `host_approves == true` sessions when `permission` wraps `ToolGate`).
    ///
    /// Under [`SearchRoute::Auto`] a runtime that searches by itself gets none: the pool is only the
    /// fallback there, and beside a search that the subscription pays for it could cost money.
    pub async fn search_tool(
        &self,
        descriptor: &Descriptor,
        allow_extra_fee: bool,
        permission: Option<Arc<dyn Permission>>,
    ) -> Result<Option<Arc<SearchPoolTools>>, Refusal> {
        let native_search = descriptor
            .search_capability
            .as_ref()
            .is_some_and(|cap| cap.native_search);
        if descriptor.search || (native_search && !descriptor.mcp_servers) {
            return Ok(None);
        }
        let Some(resolved) = self.resolve_search_tool().await? else {
            return Ok(None);
        };
        let is_direct = matches!(resolved.search.route, SearchRoute::Tool(_));
        if !descriptor.mcp_servers {
            return if is_direct {
                Err(Refusal::unable(
                    "the runtime supports neither native web search nor MCP search tools".into(),
                ))
            } else {
                Ok(None)
            };
        }
        if native_search && !is_direct {
            return Ok(None);
        }
        let build = move || SearchPoolTools::of_pool(resolved, allow_extra_fee, permission);
        let built = spawn_blocking(build).await;
        let Ok(built) = built else {
            return Err(Refusal::unreadable_search());
        };
        built.map_err(|error| Refusal::unable(error.to_string()))
    }

    /// `launch` has everything that does not come from the `target`. It has no tool gate: when
    /// `host_approves`, the gate comes with the claim, and a runtime that takes none is refused here,
    /// except for a named one of [`with_own_rules`](Self::with_own_rules).
    ///
    /// With [`Launch::images`] the offer brings images. In the chosen launch it says whether the model
    /// sees any, also when this offer has none, because the session has to keep it.
    pub async fn choose(
        &self,
        target: &ExecutionTarget,
        launch: Launch,
        host_approves: bool,
    ) -> Result<Chosen, Refusal> {
        let ExecutionTarget::Harness(target) = target else {
            return self.first(&launch, host_approves).await;
        };
        let id = target.harness_id.as_str();
        let mut candidates = self.candidates.iter();
        let candidate = candidates
            .find(|one| one.runtime.descriptor().id.as_str() == id)
            .ok_or_else(|| Refusal::unavailable(RuntimeUnavailableCause::RuntimeNotConfigured))?;
        let (mut launch, sees_images) = self
            .fill(launch, target, candidate.runtime.descriptor())
            .await?;
        if candidate.runtime.descriptor().search
            && let Some(resolved) = self.resolve_search(host_approves).await?
        {
            launch.search = Some(resolved.search);
            launch.search_keys = resolved.keys;
        } else if !candidate.runtime.descriptor().search
            && !candidate.runtime.descriptor().mcp_servers
            && !candidate
                .runtime
                .descriptor()
                .search_capability
                .as_ref()
                .is_some_and(|cap| cap.native_search)
            && let Some(resolved) = self.resolve_search_tool().await?
            && matches!(resolved.search.route, SearchRoute::Tool(_))
        {
            return Err(Refusal::unable(
                "the runtime supports neither native web search nor MCP search tools".into(),
            ));
        }
        let descriptor = candidate.runtime.descriptor();
        launch.without_asking = self.consents(&launch, descriptor);
        let own_rules =
            host_approves && !descriptor.tool_gate && self.own_rules.contains(&descriptor.id);
        let chosen = candidate.probe(launch, host_approves && !own_rules).await;
        let mut chosen = chosen.map_err(|error| Refusal::of(&error))?;
        chosen.own_rules = own_rules;
        chosen.launch.images &= sees_images;
        Ok(chosen)
    }

    async fn first(&self, launch: &Launch, host_approves: bool) -> Result<Chosen, Refusal> {
        let mut is_able = false;
        let mut lost = None;
        let needs_search = self
            .candidates
            .iter()
            .any(|candidate| candidate.runtime.descriptor().search);
        let search = if needs_search {
            Some(self.resolve_search(host_approves).await)
        } else {
            None
        };
        for candidate in &self.candidates {
            let mut candidate_launch = launch.clone();
            candidate_launch.without_asking = self.consents(launch, candidate.runtime.descriptor());
            if candidate.runtime.descriptor().search {
                match &search {
                    Some(Ok(Some(resolved))) => {
                        candidate_launch.search = Some(resolved.search.clone());
                        candidate_launch.search_keys = resolved.keys.clone();
                    }
                    Some(Err(refusal)) => {
                        lost = Some(refusal.clone());
                        continue;
                    }
                    Some(Ok(None)) | None => {}
                }
            }
            match candidate.probe(candidate_launch, host_approves).await {
                Ok(chosen) => return Ok(chosen),
                Err(OpenError::Unsupported(_) | OpenError::Missing(_)) => {}
                Err(error @ OpenError::NotResumable(_)) => lost = Some(Refusal::of(&error)),
                Err(_) => is_able = true,
            }
        }
        if is_able {
            return Err(Refusal::unavailable(RuntimeUnavailableCause::NoneAvailable));
        }
        if let Some(lost) = lost {
            return Err(lost);
        }
        // Another device may have one.
        Err(Refusal {
            retryable: true,
            ..Refusal::unable("no runtime of this device can run the offer".into())
        })
    }

    /// Also tells whether the model sees images, as far as that does not depend on the runtime.
    async fn fill(
        &self,
        mut launch: Launch,
        target: &HarnessTarget,
        descriptor: &Descriptor,
    ) -> Result<(Launch, bool), Refusal> {
        let mut sees_images = true;
        let absent = |what: &str| Refusal::of(&OpenError::Unsupported(what.into()));
        // No runtime has this yet.
        if target.service_tier.is_some() {
            return Err(absent("service_tier"));
        }
        // ADR-0066 D4 & I11: route strictly to the named isolated account directory, never falling
        // back to the system default sign-in.
        if let Some(account_id) = &target.account {
            let Some(account_cfg) = &descriptor.accounts else {
                return Err(Refusal {
                    reason: format!(
                        "account_unavailable: runtime \"{}\" does not support multiple accounts",
                        descriptor.id.as_str()
                    ),
                    code: Some(DeclineCode::OfferCapabilityMissing),
                    cause: None,
                    retryable: false,
                });
            };
            let Some(accounts) = &self.accounts else {
                return Err(Refusal::account_unavailable(format!(
                    "account_unavailable: runtime \"{}\" has no account {} on this device",
                    descriptor.id.as_str(),
                    account_id.as_str()
                )));
            };
            let dir = accounts
                .resolve_for_launch(descriptor.id.as_str(), account_id.as_str())
                .map_err(|error| {
                    Refusal::account_unavailable(format!(
                        "account_unavailable: runtime \"{}\" account {} {}",
                        descriptor.id.as_str(),
                        account_id.as_str(),
                        error.public_reason()
                    ))
                })?;
            account_cfg
                .apply_env(&mut launch.env, &dir)
                .map_err(|error| Refusal::account_unavailable(error.to_string()))?;
        }
        launch.effort = target.effort.as_ref().map(|word| word.as_str().to_owned());
        match &target.selection {
            HarnessSelection::DeviceDefault {} => {}
            HarnessSelection::Subscription { model_id } => {
                launch.model = Some(model_id.as_str().to_owned());
                launch.subscription = true;
            }
            HarnessSelection::ByokProfile {
                provider_profile,
                model_id,
            } => {
                let providers = self.providers.clone();
                let (binding, model) = (provider_profile.clone(), model_id.clone());
                let resolved =
                    spawn_blocking(move || providers.resolve(&binding, model.as_ref())).await;
                let Ok(resolved) = resolved else {
                    return Err(Refusal::unreadable());
                };
                let resolved = resolved.map_err(|error| {
                    let ProviderError::Refused(refusal) = error else {
                        return Refusal::unreadable();
                    };
                    Refusal {
                        reason: refusal.to_string(),
                        code: DeclineCode::new(refusal.code()).ok(),
                        cause: None,
                        retryable: false,
                    }
                })?;
                launch.provider = Some(resolved.provider);
                launch.provider_key = resolved.key;
                sees_images = resolved.sees_images;
                if launch.images && !sees_images {
                    return Err(absent("images"));
                }
            }
            HarnessSelection::AdapterModel {
                model_id: Some(model_id),
            } if names_own_model(descriptor) => {
                launch.model = Some(model_id.as_str().to_owned());
            }
            HarnessSelection::AdapterModel { .. } => return Err(absent("adapter-model")),
            HarnessSelection::Byok { .. } => return Err(absent("byok")),
        }
        Ok((launch, sees_images))
    }
}

impl Candidate {
    /// `services` is `None` when the profiles cannot be read.
    async fn look(
        &self,
        launch: Launch,
        services: Option<&[Provider]>,
    ) -> Result<Found, RuntimeUnavailableCause> {
        let cause = |error: &OpenError| {
            let cause = Refusal::of(error).cause;
            cause.unwrap_or(RuntimeUnavailableCause::RuntimeNotConfigured)
        };
        if !self.runtime.descriptor().provider {
            return self.find(launch).await.map_err(|error| cause(&error));
        }
        let services = services.ok_or(RuntimeUnavailableCause::ProbeFailed)?;
        let (sender, mut answers) = mpsc::unbounded_channel();
        for service in services {
            let launch = Launch {
                provider: Some(service.clone()),
                ..launch.clone()
            };
            let (candidate, sender) = (self.clone(), sender.clone());
            tokio::spawn(async move {
                // The first good answer is enough, and nobody waits for the rest.
                let _ = sender.send(candidate.find(launch).await);
            });
        }
        drop(sender);
        let mut why = RuntimeUnavailableCause::RuntimeNotConfigured;
        while let Some(answer) = answers.recv().await {
            match answer {
                Ok(found) => return Ok(found),
                Err(error) => why = cause(&error),
            }
        }
        Err(why)
    }

    async fn find(&self, mut launch: Launch) -> Result<Found, OpenError> {
        launch.executable.clone_from(&self.executable);
        probe(&*self.runtime, launch).await
    }

    async fn probe(&self, mut launch: Launch, host_approves: bool) -> Result<Chosen, OpenError> {
        let gate = || Arc::new(NotYet) as Arc<dyn ToolGate>;
        let probed = Launch {
            tool_gate: host_approves.then(gate),
            ..launch.clone()
        };
        let found = self.find(probed).await?;
        launch.executable = Some(found.executable);
        launch.images = self.runtime.descriptor().images;
        Ok(Chosen {
            runtime: self.runtime.clone(),
            launch,
            own_rules: false,
        })
    }
}

/// The agent takes a model of its own configuration, but cannot tell who pays for it. One that can
/// gets its model only together with the check, as `subscription`.
fn names_own_model(can: &Descriptor) -> bool {
    !can.provider && !can.subscription
}

fn info(
    id: HarnessId,
    can: &Descriptor,
    found: Found,
    host_approves: bool,
    has_accounts: bool,
) -> Result<HarnessInfo, PayloadError> {
    let (modes, defaults) = if can.provider {
        // An offer without a model gets the one of the profile.
        let defaults = UniqueList::new(vec![DefaultModelMode::ByokProfile])?;
        (vec![SelectionMode::ByokProfile], Some(defaults))
    } else {
        let own = [SelectionMode::DeviceDefault].into_iter();
        let model = if names_own_model(can) {
            SelectionMode::AdapterModel
        } else {
            SelectionMode::Subscription
        };
        (own.chain([model]).collect(), None)
    };
    let capabilities = HarnessCapabilities {
        runtime: capabilities(can, host_approves),
        selection: SelectionCapabilities {
            selection_modes: UniqueList::new(modes)?,
            default_model_modes: defaults,
            effort: can.effort,
            service_tier: None,
            service_tier_fallback: None,
            accounts: (can.accounts.is_some() && has_accounts).then_some(true),
            byok_provider_id: None,
        },
    };
    Ok(HarnessInfo {
        id,
        version: found
            .version
            .and_then(|version| HarnessVersion::new(version).ok()),
        auth_present: None,
        reader_resource_folders: None,
        capabilities: Checked::new(capabilities)?,
        version_policy: None,
    })
}

/// Stands for the gate of the claim. A probe calls no tool.
#[derive(Debug)]
struct NotYet;

#[async_trait]
impl ToolGate for NotYet {
    async fn authorize(&self, _call: &ToolCall) -> Verdict {
        Verdict::Deny {
            reason: "the offer is not claimed".into(),
        }
    }
}

impl Refusal {
    fn of(error: &OpenError) -> Self {
        let unable = Self::unable(error.to_string());
        match error {
            OpenError::Missing(what) if what == "subscription" => Self {
                reason: "the agent does not use a subscription of its user".into(),
                code: Some(DeclineCode::InvalidRequest),
                ..unable
            },
            OpenError::Missing(what) if what == WITHOUT_ASKING => Self {
                reason: "the user of the device has not let this agent work without asking".into(),
                code: Some(DeclineCode::ToolAuthorizationUnsupported),
                ..unable
            },
            OpenError::Unsupported(what) if what == "tool_gate" => Self {
                code: Some(DeclineCode::ToolAuthorizationUnsupported),
                ..unable
            },
            OpenError::Unsupported(what) if what == "file_scope" => Self {
                code: Some(DeclineCode::FileScopeUnsupported),
                ..unable
            },
            OpenError::Unsupported(what) if what == "read_only" => Self {
                code: Some(DeclineCode::CoordinatorUnsupported),
                ..unable
            },
            OpenError::Unsupported(what) if what == "images" => Self {
                reason: "the selected agent or its model takes no images".into(),
                code: Some(DeclineCode::BadRequest),
                ..unable
            },
            OpenError::Unsupported(_) | OpenError::Missing(_) => unable,
            OpenError::Unavailable(Unavailable { cause, .. }) => Self::unavailable(match cause {
                UnavailableCause::NotInstalled => RuntimeUnavailableCause::NotInstalled,
                UnavailableCause::NotExecutable => RuntimeUnavailableCause::NotExecutable,
                UnavailableCause::TooOld => RuntimeUnavailableCause::VersionBlocked,
                UnavailableCause::TimedOut => RuntimeUnavailableCause::ProbeTimeout,
                UnavailableCause::Unrecognized => RuntimeUnavailableCause::ProbeFailed,
            }),
            // These may quote what the system or the agent said.
            OpenError::NotResumable(_) => Self::lost_session("the session cannot be resumed"),
            OpenError::Failed(_) | OpenError::StillRunning(_) => {
                Self::unavailable(RuntimeUnavailableCause::ProbeFailed)
            }
        }
    }

    /// The Host can begin a new session at once.
    pub(crate) fn lost_session(reason: &str) -> Self {
        Self {
            reason: reason.into(),
            code: Some(DeclineCode::ReaderSessionUnavailable),
            cause: None,
            retryable: false,
        }
    }

    fn unable(reason: String) -> Self {
        Self {
            reason,
            code: Some(DeclineCode::OfferCapabilityMissing),
            cause: None,
            retryable: false,
        }
    }

    fn account_unavailable(reason: String) -> Self {
        Self {
            reason,
            code: Some(DeclineCode::BadRequest),
            cause: None,
            retryable: false,
        }
    }

    fn unavailable(cause: RuntimeUnavailableCause) -> Self {
        // Both stay as they are until somebody changes this device.
        let is_lasting = matches!(
            cause,
            RuntimeUnavailableCause::VersionBlocked | RuntimeUnavailableCause::RuntimeNotConfigured
        );
        Self {
            reason: format!("the runtime is not available: {}", cause.as_str()),
            code: Some(DeclineCode::RuntimeUnavailable),
            cause: Some(cause),
            retryable: !is_lasting,
        }
    }

    /// Such as a key store that waits for its user.
    fn unreadable() -> Self {
        Self {
            reason: "the provider profiles of this device cannot be read".into(),
            code: None,
            cause: None,
            retryable: true,
        }
    }

    fn unreadable_search() -> Self {
        Self {
            reason: "the web search configuration of this device cannot be read".into(),
            code: None,
            cause: None,
            retryable: true,
        }
    }
}
