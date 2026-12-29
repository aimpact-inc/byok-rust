//! Which runtime an offer gets, and why it gets none.

#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_device::home::DeviceRoot;
use byok_device::identity::Secrets;
use byok_device::providers::{Capabilities, KeyChange, Providers};
use byok_device::runtimes::{Candidate, Chosen, Consent, Refusal, Runtimes};
use byok_kernel::Executor;
use byok_platform::key_store::KeyStoreError;
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{
    Descriptor, FileRoot, Found, Launch, OpenError, Protocol, Provider, ProviderKey, Runtime,
    Session, Unavailable, UnavailableCause,
};
use byok_wire::v9::Checked;
use byok_wire::v9::common::{
    HarnessId, ProviderModelCapability, ProviderProfileBinding, ProviderProfileRef,
    ProviderProfileRevision, ReasoningEffort, ServiceTier, Uuid,
};
use byok_wire::v9::offer::{ExecutionTarget, HarnessSelection, HarnessTarget, ModelId};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use tokio::sync::watch;

const MARKER: &str = "sk-marker-91ad";
/// The probe of an agent with this model has no end.
const HANGS: &str = "hangs";

#[derive(Clone, Default)]
struct Memory(Arc<Mutex<BTreeMap<String, Vec<u8>>>>);

impl Secrets for Memory {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(self.0.lock().unwrap().get(name).cloned())
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        let mut entries = self.0.lock().unwrap();
        entries.insert(name.to_owned(), secret.to_vec());
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        self.0.lock().unwrap().remove(name);
        Ok(())
    }
}

/// An agent that only a probe asks for.
struct Agent {
    descriptor: Descriptor,
    lacks: Option<OpenError>,
}

#[async_trait]
impl Runtime for Agent {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, launch: Launch) -> Result<Found, OpenError> {
        let model = launch.provider.as_ref().map(|provider| &*provider.model);
        if model == Some(HANGS) {
            std::future::pending::<()>().await;
        }
        match &self.lacks {
            // An agent without a subscription still runs for everybody else.
            Some(OpenError::Missing(_)) if !launch.subscription => {}
            Some(error) => return Err(error.clone()),
            None => {}
        }
        let id = self.descriptor.id.as_str();
        let installed = || PathBuf::from(format!("/installed/{id}"));
        Ok(Found {
            executable: launch.executable.unwrap_or_else(installed),
            version: None,
        })
    }

    async fn start(&self, _launch: Launch) -> Result<Session, OpenError> {
        unreachable!("the offer is not claimed")
    }
}

/// Like Codex and Claude Code: it brings its own login, and asks nobody before a tool.
fn cli(id: &str, lacks: Option<OpenError>) -> Candidate {
    let descriptor = Descriptor {
        id: Executor::new(id).unwrap(),
        effort: true,
        subscription: true,
        ..ScriptedRuntime::plain().descriptor().clone()
    };
    let runtime = Arc::new(Agent { descriptor, lacks });
    Candidate {
        runtime,
        executable: None,
    }
}

/// Like Grok Build: it brings its own login, but cannot tell whether that is a subscription.
fn cannot_tell(id: &str) -> Candidate {
    let descriptor = Descriptor {
        id: Executor::new(id).unwrap(),
        ..ScriptedRuntime::plain().descriptor().clone()
    };
    let lacks = None;
    Candidate {
        runtime: Arc::new(Agent { descriptor, lacks }),
        executable: None,
    }
}

/// Like pi: it has nothing of its own.
fn built_in() -> Candidate {
    let descriptor = Descriptor {
        id: Executor::new("built-in").unwrap(),
        tool_gate: true,
        file_scope: true,
        usage_per_request: false,
        read_only: false,
        provider: true,
        provider_key: true,
        images: true,
        skills: true,
        ..ScriptedRuntime::plain().descriptor().clone()
    };
    let lacks = None;
    Candidate {
        runtime: Arc::new(Agent { descriptor, lacks }),
        executable: Some("/product/built-in".into()),
    }
}

struct Device {
    providers: Arc<Providers>,
    memory: Memory,
    profile: ProviderProfileBinding,
    keyless: ProviderProfileBinding,
    _directory: TempDir,
}

impl Device {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap().join("root");
        let root = DeviceRoot::open(&root).unwrap();
        let memory = Memory::default();
        let providers = Providers::open(&root, Box::new(memory.clone())).unwrap();
        let put = |name: &str, key| {
            let name = ProviderProfileRef::new(name).unwrap();
            let capabilities = Capabilities::new(Vec::new()).unwrap();
            let profile = providers.put(&name, provider(), &capabilities, key);
            profile.unwrap().binding
        };
        Self {
            profile: put("main", KeyChange::Set(ProviderKey::new(MARKER.into()))),
            keyless: put("keyless", KeyChange::Missing),
            providers: Arc::new(providers),
            memory,
            _directory: directory,
        }
    }

    fn runtimes(&self, candidates: Vec<Candidate>) -> Runtimes {
        Runtimes::new(candidates, self.providers.clone())
    }
}

fn provider() -> Provider {
    Provider {
        protocol: Protocol::OpenAiChat,
        vendor: None,
        plan: None,
        base_url: "https://model.example/v1".into(),
        model: "vendor/model".into(),
        context_tokens: 200_000,
        output_tokens: 8_000,
        cache_retention: None,
        allow_lan_http: false,
        ca_cert_path: None,
        temperature: Some(0.2),
        headers: BTreeMap::new(),
    }
}

fn launch() -> Launch {
    Launch {
        cwd: "/home".into(),
        scratch: "/scratch".into(),
        state: "/state".into(),
        env: BTreeMap::new(),
        executable: None,
        model: None,
        effort: None,
        instructions: None,
        provider: None,
        subscription: false,
        resume: None,
        provider_key: None,
        mcp_servers: Vec::new(),
        tool_gate: None,
        file_scope: None,
        read_only: false,
        without_asking: false,
        images: false,
        skills: Vec::new(),
        search: None,
        search_keys: byok_runtime::SearchKeys::default(),
        prepared: None,
    }
}

fn of(id: &str, selection: HarnessSelection) -> HarnessTarget {
    HarnessTarget {
        harness_id: HarnessId::new(id).unwrap(),
        selection,
        effort: None,
        service_tier: None,
        service_tier_fallback: None,
        account: None,
    }
}

fn device_default(id: &str) -> ExecutionTarget {
    let target = of(id, HarnessSelection::DeviceDefault {});
    ExecutionTarget::Harness(Checked::new(target).unwrap())
}

fn model(name: &str) -> ModelId {
    ModelId::new(name).unwrap()
}

async fn choose(runtimes: &Runtimes, target: HarnessTarget) -> Result<Chosen, Refusal> {
    let target = ExecutionTarget::Harness(Checked::new(target).unwrap());
    runtimes.choose(&target, launch(), false).await
}

/// The code, the cause and whether another try can help.
fn why(refused: Result<Chosen, Refusal>) -> (String, Option<String>, bool) {
    let refusal = refused.unwrap_err();
    let code = refusal
        .code
        .map_or(String::new(), |code| code.as_str().into());
    let cause = refusal.cause.map(|cause| cause.as_str().into());
    (code, cause, refusal.retryable)
}

fn lasting(code: &str) -> (String, Option<String>, bool) {
    (code.into(), None, false)
}

#[tokio::test]
async fn a_selection_says_where_the_model_and_the_login_come_from() {
    use HarnessSelection::{AdapterModel, Byok, ByokProfile, DeviceDefault, Subscription};
    let device = Device::new();
    let no_plan = Some(OpenError::Missing("subscription".into()));
    let candidates = vec![
        cli("cli", None),
        cli("no-plan", no_plan),
        built_in(),
        cannot_tell("silent"),
    ];
    let runtimes = device.runtimes(candidates);

    let chosen = choose(&runtimes, of("no-plan", DeviceDefault {})).await;
    let launch = chosen.unwrap().launch;
    assert_eq!(
        launch.executable.unwrap(),
        PathBuf::from("/installed/no-plan")
    );
    assert_eq!((launch.model, launch.subscription), (None, false));

    let plan = |id| {
        of(
            id,
            Subscription {
                model_id: model("m"),
            },
        )
    };
    let launch = choose(&runtimes, plan("cli")).await.unwrap().launch;
    assert_eq!(
        (launch.model, launch.subscription),
        (Some("m".into()), true)
    );

    let profile = |id, provider_profile: &ProviderProfileBinding, model_id| {
        let provider_profile = provider_profile.clone();
        of(
            id,
            ByokProfile {
                provider_profile,
                model_id,
            },
        )
    };
    let chosen = choose(&runtimes, profile("built-in", &device.profile, None)).await;
    let chosen = chosen.unwrap();
    assert!(!format!("{chosen:?}").contains(MARKER));
    let launch = chosen.launch;
    assert_eq!(
        launch.executable.unwrap(),
        PathBuf::from("/product/built-in")
    );
    assert_eq!(launch.provider, Some(provider()));
    assert_eq!(launch.provider_key.unwrap().expose(), MARKER);

    let mut changed = device.profile.clone();
    changed.profile_revision = ProviderProfileRevision::new("9").unwrap();
    let byok = Byok {
        provider_id: HarnessId::new("vendor").unwrap(),
        model_id: Some(model("m")),
    };
    let adapter = AdapterModel {
        model_id: Some(model("m")),
    };
    let launch = choose(&runtimes, of("silent", adapter.clone())).await;
    let launch = launch.unwrap().launch;
    assert_eq!(
        (launch.model, launch.subscription),
        (Some("m".into()), false)
    );
    for (target, code) in [
        (plan("silent"), "offer_capability_missing"),
        (of("built-in", adapter.clone()), "offer_capability_missing"),
        // It has no login of its own.
        (of("built-in", DeviceDefault {}), "offer_capability_missing"),
        (plan("built-in"), "offer_capability_missing"),
        (plan("no-plan"), "invalid_request"),
        // It takes no service from byok.
        (
            profile("cli", &device.profile, None),
            "offer_capability_missing",
        ),
        (
            profile("built-in", &changed, None),
            "provider_profile_revision_mismatch",
        ),
        (
            profile("built-in", &device.keyless, None),
            "provider_profile_key_missing",
        ),
        (
            profile("built-in", &device.profile, Some(model("other"))),
            "provider_profile_model_mismatch",
        ),
        // Its model comes only with the check of the subscription.
        (of("cli", adapter), "offer_capability_missing"),
        // No runtime has this.
        (of("cli", byok), "offer_capability_missing"),
    ] {
        let what = format!("{target:?}");
        assert_eq!(
            why(choose(&runtimes, target).await),
            lasting(code),
            "{what}"
        );
    }
}

/// A session keeps it, so it does not depend on the offer.
#[tokio::test]
async fn a_launch_says_whether_the_model_sees_images() {
    let device = Device::new();
    let name = ProviderProfileRef::new("seeing").unwrap();
    let images = Capabilities::new(vec![ProviderModelCapability::ImageInput]).unwrap();
    let seeing = device
        .providers
        .put(&name, provider(), &images, KeyChange::NotNeeded);
    let seeing = seeing.unwrap().binding;
    let runtimes = device.runtimes(vec![cli("cli", None), built_in()]);
    let profile = |provider_profile: &ProviderProfileBinding| HarnessSelection::ByokProfile {
        provider_profile: provider_profile.clone(),
        model_id: None,
    };
    for (id, selection, sees) in [
        ("cli", HarnessSelection::DeviceDefault {}, false),
        ("built-in", profile(&device.profile), false),
        ("built-in", profile(&seeing), true),
    ] {
        let target = Checked::new(of(id, selection)).unwrap();
        let target = ExecutionTarget::Harness(target);
        let plain = runtimes.choose(&target, launch(), false).await;
        assert_eq!(plain.unwrap().launch.images, sees);
        let images = Launch {
            images: true,
            ..launch()
        };
        let with_images = runtimes.choose(&target, images, false).await;
        if sees {
            assert!(with_images.unwrap().launch.images);
        } else {
            assert_eq!(why(with_images), lasting("bad_request"));
        }
    }
}

#[tokio::test]
async fn an_option_that_the_runtime_would_ignore_is_refused() {
    let device = Device::new();
    let runtimes = device.runtimes(vec![cli("cli", None)]);
    let plain = || of("cli", HarnessSelection::DeviceDefault {});
    let effort = ReasoningEffort::new("high").unwrap();
    let target = HarnessTarget {
        effort: Some(effort),
        ..plain()
    };
    let chosen = choose(&runtimes, target).await.unwrap();
    assert_eq!(chosen.launch.effort.as_deref(), Some("high"));

    for target in [
        HarnessTarget {
            service_tier: Some(ServiceTier::new("fast").unwrap()),
            ..plain()
        },
        HarnessTarget {
            account: Some(Uuid::new("00000000-0000-4000-8000-000000000000").unwrap()),
            ..plain()
        },
    ] {
        let refused = why(choose(&runtimes, target).await);
        assert_eq!(refused, lasting("offer_capability_missing"));
    }

    let target = ExecutionTarget::Harness(Checked::new(plain()).unwrap());
    let refused = runtimes.choose(&target, launch(), true).await;
    assert_eq!(why(refused), lasting("tool_authorization_unsupported"));
    let scoped = Launch {
        file_scope: Some(vec![FileRoot {
            path: "/home".into(),
            writable: false,
        }]),
        ..launch()
    };
    let refused = runtimes.choose(&target, scoped, false).await;
    assert_eq!(why(refused), lasting("file_scope_unsupported"));
    let read_only = Launch {
        read_only: true,
        ..launch()
    };
    let refused = runtimes.choose(&target, read_only, false).await;
    assert_eq!(why(refused), lasting("coordinator_unsupported"));
}

/// The product lets `cli` decide about its own tools, and the offer has to name it.
#[tokio::test]
async fn an_agent_with_rules_of_its_own_is_only_chosen_by_name() {
    let device = Device::new();
    let own = [Executor::new("cli").unwrap()];
    let runtimes = device
        .runtimes(vec![cli("cli", None), cli("other", None)])
        .with_own_rules(own.into());
    let choose = async |target, host_approves| {
        let chosen = runtimes.choose(&target, launch(), host_approves).await;
        chosen.map(|chosen| (chosen.own_rules, chosen.launch.tool_gate.is_some()))
    };
    let refused = || lasting("tool_authorization_unsupported");
    assert_eq!(choose(device_default("cli"), true).await, Ok((true, false)));
    assert_eq!(
        choose(device_default("cli"), false).await,
        Ok((false, false))
    );
    let other = choose(device_default("other"), true).await.unwrap_err();
    assert_eq!(why(Err(other)), refused());
    let auto = choose(ExecutionTarget::Auto, true).await.unwrap_err();
    assert_eq!(auto.code.unwrap().as_str(), "offer_capability_missing");
}

/// Without the consent of the user for this very agent it takes no task and is not offered.
#[tokio::test]
async fn an_agent_that_cannot_ask_runs_only_with_consent() {
    let device = Device::new();
    let descriptor = Descriptor {
        only_without_asking: true,
        read_only: true,
        ..cli("cli", None).runtime.descriptor().clone()
    };
    let agent = Candidate {
        runtime: Arc::new(Agent {
            descriptor,
            lacks: None,
        }),
        executable: None,
    };
    let (consent, consented) = watch::channel(Consent::Nobody);
    let runtimes = device.runtimes(vec![agent]).with_consent(consented);
    let only = |id: &str| Consent::Only([Executor::new(id).unwrap()].into());
    let target = device_default("cli");
    for (given, may_run) in [
        (Consent::Nobody, false),
        (only("other"), false),
        (only("cli"), true),
        (Consent::Everybody, true),
    ] {
        consent.send_replace(given);
        let chosen = runtimes.choose(&target, launch(), false).await;
        if may_run {
            assert!(chosen.unwrap().launch.without_asking);
        } else {
            assert_eq!(why(chosen), lasting("tool_authorization_unsupported"));
        }
        let read_only = Launch {
            read_only: true,
            ..launch()
        };
        let refused = runtimes.choose(&target, read_only, false).await;
        assert_eq!(why(refused), lasting("coordinator_unsupported"));
    }
}

fn unavailable(cause: UnavailableCause) -> Option<OpenError> {
    let reason = "/home/somebody/agent".into();
    Some(OpenError::Unavailable(Unavailable { cause, reason }))
}

#[tokio::test]
async fn a_refusal_names_the_cause_but_no_path() {
    let device = Device::new();
    for (lacks, cause, retryable) in [
        (
            unavailable(UnavailableCause::NotInstalled),
            "not_installed",
            true,
        ),
        (
            unavailable(UnavailableCause::NotExecutable),
            "not_executable",
            true,
        ),
        (
            unavailable(UnavailableCause::TooOld),
            "version_blocked",
            false,
        ),
        (
            unavailable(UnavailableCause::TimedOut),
            "probe_timeout",
            true,
        ),
        (
            unavailable(UnavailableCause::Unrecognized),
            "probe_failed",
            true,
        ),
        (
            Some(OpenError::Failed("/home/somebody".into())),
            "probe_failed",
            true,
        ),
    ] {
        let runtimes = device.runtimes(vec![cli("cli", lacks)]);
        let refused = choose(&runtimes, of("cli", HarnessSelection::DeviceDefault {})).await;
        assert!(!format!("{refused:?}").contains("somebody"));
        let expected = ("runtime_unavailable".into(), Some(cause.into()), retryable);
        assert_eq!(why(refused), expected);
    }
    let runtimes = device.runtimes(vec![cli("cli", None)]);
    let refused = choose(&runtimes, of("other", HarnessSelection::DeviceDefault {})).await;
    let cause = Some("runtime_not_configured".into());
    assert_eq!(why(refused), ("runtime_unavailable".into(), cause, false));
}

#[tokio::test]
async fn the_device_chooses_the_first_runtime_that_can() {
    let device = Device::new();
    let absent = || cli("absent", unavailable(UnavailableCause::NotInstalled));
    let auto = |candidates, host_approves| {
        let runtimes = device.runtimes(candidates);
        async move {
            let target = ExecutionTarget::Auto;
            runtimes.choose(&target, launch(), host_approves).await
        }
    };
    let candidates = vec![built_in(), absent(), cli("one", None), cli("two", None)];
    let chosen = auto(candidates, false).await.unwrap();
    assert_eq!(chosen.runtime.descriptor().id.as_str(), "one");

    // A session belongs to one of them, and the Host can begin another.
    let gone = || {
        cli(
            "gone",
            Some(OpenError::NotResumable("/home/somebody".into())),
        )
    };
    let chosen = auto(vec![gone(), cli("one", None)], false).await.unwrap();
    assert_eq!(chosen.runtime.descriptor().id.as_str(), "one");
    let refused = auto(vec![built_in(), gone()], false).await;
    assert!(!format!("{refused:?}").contains("somebody"));
    let lost = ("reader_session_unavailable".into(), None, false);
    assert_eq!(why(refused), lost);
    // The session can be of the one that is absent for now.
    let refused = why(auto(vec![gone(), absent()], false).await);
    assert_eq!(refused.0, "runtime_unavailable");

    let none = Some("none_available".into());
    let refused = why(auto(vec![built_in(), absent()], false).await);
    assert_eq!(refused, ("runtime_unavailable".into(), none, true));
    // All are there, but none asks before it calls a tool.
    let refused = why(auto(vec![cli("one", None)], true).await);
    assert_eq!(refused, ("offer_capability_missing".into(), None, true));
}

#[tokio::test]
async fn a_scan_names_what_an_offer_can_ask_for() {
    let device = Device::new();
    let homes = tempfile::tempdir().unwrap();
    let root = homes.path().canonicalize().unwrap().join("root");
    let homes = DeviceRoot::open(&root).unwrap().recover().await;
    let scan = async |candidates| {
        let runtimes = device.runtimes(candidates);
        let scan = runtimes.scan(&homes, BTreeMap::new(), false).await;
        scan.unwrap()
    };
    let old = cli("old", unavailable(UnavailableCause::TooOld));
    let found = scan(vec![cli("cli", None), old, built_in()]).await;
    let usable = found.usable.iter().map(|agent| {
        let modes = &agent.capabilities.selection.selection_modes;
        let modes = modes.iter().map(|mode| mode.as_str());
        (agent.id.as_str(), modes.collect::<Vec<_>>())
    });
    let expected = [
        ("cli", vec!["device-default", "subscription"]),
        ("built-in", vec!["byok-profile"]),
    ];
    assert_eq!(usable.collect::<Vec<_>>(), expected);
    let [blocked] = &found.unavailable[..] else {
        panic!("{found:?}")
    };
    let blocked = (
        blocked.id.as_str(),
        blocked.cause.as_str(),
        blocked.retryable,
    );
    assert_eq!(blocked, ("old", "version_blocked", false));

    // The profile that is left has no key.
    let main = ProviderProfileRef::new("main").unwrap();
    device.providers.remove(&main).unwrap();
    let cause = async || {
        let found = scan(vec![built_in()]).await;
        assert!(found.usable.is_empty());
        found.unavailable[0].cause.as_str().to_owned()
    };
    assert_eq!(cause().await, "runtime_not_configured");

    // A profile that nobody can read, or whose agent hangs, takes nothing from the others.
    device
        .memory
        .0
        .lock()
        .unwrap()
        .values_mut()
        .for_each(Vec::clear);
    assert_eq!(cause().await, "probe_failed");
    let put = |name: &str, model: &str| {
        let provider = Provider {
            model: model.into(),
            ..provider()
        };
        let key = KeyChange::Set(ProviderKey::new(MARKER.into()));
        let name = ProviderProfileRef::new(name).unwrap();
        let capabilities = Capabilities::new(Vec::new()).unwrap();
        let profile = device.providers.put(&name, provider, &capabilities, key);
        profile.unwrap();
    };
    put("hung", HANGS);
    tokio::time::pause();
    assert_eq!(cause().await, "probe_timeout");
    put("main", "vendor/model");
    assert_eq!(scan(vec![built_in()]).await.usable.len(), 1);
}

#[tokio::test]
async fn search_attaches_only_to_capable_candidates_without_host_gate() {
    use HarnessSelection::{ByokProfile, DeviceDefault};
    use byok_device::search::{
        Search, SearchRoute, SearchToolBackend, SearchToolProvider, SearchToolTarget, SlotChange,
        WebSearch,
    };

    let device = Device::new();
    let root_path = device
        ._directory
        .path()
        .canonicalize()
        .unwrap()
        .join("search-root");
    let root = DeviceRoot::open(&root_path).unwrap();
    let search = Arc::new(Search::open(&root, Box::new(device.memory.clone())).unwrap());
    let policy = WebSearch {
        route: SearchRoute::Tool(SearchToolBackend::Single {
            target: SearchToolTarget {
                provider: SearchToolProvider::Tavily,
                endpoint: None,
                credential: None,
            },
            count: Some(4),
        }),
        max_searches: None,
    };
    let mut changes = BTreeMap::new();
    changes.insert(
        "tavily".into(),
        SlotChange::Set(vec![ProviderKey::new(MARKER.into())]),
    );
    search.put(policy.clone(), changes).unwrap();

    let search_agent = Candidate {
        runtime: Arc::new(Agent {
            descriptor: Descriptor {
                id: Executor::new("search-pi").unwrap(),
                tool_gate: true,
                provider: true,
                provider_key: true,
                search: true,
                ..ScriptedRuntime::plain().descriptor().clone()
            },
            lacks: None,
        }),
        executable: Some("/product/search-pi".into()),
    };
    let cli_mcp = Candidate {
        runtime: Arc::new(Agent {
            descriptor: Descriptor {
                id: Executor::new("cli-mcp").unwrap(),
                mcp_servers: true,
                search: false,
                ..ScriptedRuntime::plain().descriptor().clone()
            },
            lacks: None,
        }),
        executable: None,
    };
    let runtimes = device
        .runtimes(vec![search_agent, cli_mcp, cli("cli", None)])
        .with_search(search);
    let target = ExecutionTarget::Harness(
        Checked::new(of(
            "search-pi",
            ByokProfile {
                provider_profile: device.profile.clone(),
                model_id: None,
            },
        ))
        .unwrap(),
    );
    let chosen = runtimes.choose(&target, launch(), false).await.unwrap();
    assert_eq!(chosen.launch.search, Some(policy));
    assert_eq!(
        chosen.launch.search_keys.get("tavily").unwrap()[0].expose(),
        MARKER
    );
    let gated = runtimes.choose(&target, launch(), true).await.unwrap();
    assert!(gated.launch.search.is_none());
    assert!(gated.launch.search_keys.is_empty());

    // Non-pi MCP-capable runtime runs without placing search API keys in `launch.search_keys`
    // (Channel 3 mounts the read-only tool on the device gateway instead).
    let cli_mcp_chosen = runtimes
        .choose(
            &ExecutionTarget::Harness(Checked::new(of("cli-mcp", DeviceDefault {})).unwrap()),
            launch(),
            false,
        )
        .await
        .unwrap();
    assert!(cli_mcp_chosen.launch.search.is_none());
    assert!(cli_mcp_chosen.launch.search_keys.is_empty());

    // Bare runtime with neither native search nor MCP tools fails closed on SearchRoute::Tool (I11).
    let bare_refused = runtimes
        .choose(
            &ExecutionTarget::Harness(Checked::new(of("cli", DeviceDefault {})).unwrap()),
            launch(),
            false,
        )
        .await;
    assert_eq!(why(bare_refused), lasting("offer_capability_missing"));
}

#[tokio::test]
async fn multi_account_routes_isolated_env_fails_closed_and_projects_hello() {
    use HarnessSelection::DeviceDefault;
    use byok_device::accounts::Accounts;
    use byok_runtime::{AccountConfig, AccountIdentity};

    let device = Device::new();
    let root_path = device
        ._directory
        .path()
        .canonicalize()
        .unwrap()
        .join("accounts-root");
    let root = DeviceRoot::open(&root_path).unwrap();
    let multi_desc = Descriptor {
        id: Executor::new("multi").unwrap(),
        effort: true,
        subscription: true,
        accounts: Some(AccountConfig {
            config_dir_env: "MULTI_CONFIG_DIR".into(),
            keychain_service_prefix: Some("Multi-creds-".into()),
            login_args: vec!["login".into()],
            login_origins: vec!["https://auth.example".into()],
            usage_probe: true,
        }),
        ..ScriptedRuntime::plain().descriptor().clone()
    };
    let single = cli("single", None);
    let multi = Candidate {
        runtime: Arc::new(Agent {
            descriptor: multi_desc.clone(),
            lacks: None,
        }),
        executable: None,
    };
    let accounts = Arc::new(Accounts::open(&root, &[multi_desc]).unwrap());
    let pending = accounts.allocate("multi").unwrap();
    let managed = accounts
        .commit(
            &pending,
            AccountIdentity {
                email: Some("acct@example.com".into()),
                organization: Some("org-1".into()),
                organization_name: None,
                plan: Some("max".into()),
            },
            Some("Work"),
            None,
        )
        .unwrap();
    let managed_uuid = Uuid::new(&managed.id).unwrap();

    // Without `.with_accounts(...)`, hello does not advertise accounts and named accounts fail closed.
    let homes = root.recover().await;
    let unwired = device.runtimes(vec![multi.clone(), single.clone()]);
    assert!(unwired.accounts().is_none());
    let unwired_ids: Vec<&str> = unwired
        .candidates()
        .iter()
        .map(|candidate| candidate.runtime.descriptor().id.as_str())
        .collect();
    assert_eq!(unwired_ids, ["multi", "single"]);
    let unwired_scan = unwired.scan(&homes, BTreeMap::new(), false).await.unwrap();
    let unwired_multi = unwired_scan
        .usable
        .iter()
        .find(|info| info.id.as_str() == "multi")
        .unwrap();
    assert_eq!(unwired_multi.capabilities.selection.accounts, None);
    let refused = choose(
        &unwired,
        HarnessTarget {
            account: Some(managed_uuid.clone()),
            ..of("multi", DeviceDefault {})
        },
    )
    .await;
    assert_eq!(why(refused), lasting("bad_request"));

    let explicit = device
        .runtimes(vec![multi.clone(), single.clone()])
        .with_accounts(accounts.clone());
    assert!(Arc::ptr_eq(explicit.accounts().unwrap(), &accounts));

    // Startup reopens managed accounts under the recovered device root. The capability
    // advertises support without exposing the registry's identity metadata.
    let runtimes = device
        .runtimes(vec![multi.clone(), single.clone()])
        .with_device_accounts(&homes)
        .unwrap();
    assert!(runtimes.accounts().is_some());
    let configured_ids: Vec<&str> = runtimes
        .candidates()
        .iter()
        .map(|candidate| candidate.runtime.descriptor().id.as_str())
        .collect();
    assert_eq!(configured_ids, ["multi", "single"]);
    let scan = runtimes.scan(&homes, BTreeMap::new(), false).await.unwrap();
    let multi_info = scan
        .usable
        .iter()
        .find(|info| info.id.as_str() == "multi")
        .unwrap();
    let single_info = scan
        .usable
        .iter()
        .find(|info| info.id.as_str() == "single")
        .unwrap();
    assert_eq!(multi_info.capabilities.selection.accounts, Some(true));
    assert_eq!(single_info.capabilities.selection.accounts, None);
    assert!(!format!("{scan:?}").contains("acct@example.com"));

    // Default (`account: None`) preserves caller env without injecting managed directory.
    let mut default_launch = launch();
    default_launch
        .env
        .insert("MULTI_CONFIG_DIR".into(), "/user/default".into());
    let target = ExecutionTarget::Harness(Checked::new(of("multi", DeviceDefault {})).unwrap());
    let chosen_default = runtimes
        .choose(&target, default_launch, false)
        .await
        .unwrap();
    assert_eq!(
        chosen_default
            .launch
            .env
            .get(std::ffi::OsStr::new("MULTI_CONFIG_DIR"))
            .unwrap(),
        "/user/default"
    );

    // Named managed account replaces any existing case-insensitive binding with its isolated dir.
    let mut named_launch = launch();
    named_launch
        .env
        .insert("multi_config_dir".into(), "/user/default".into());
    let target = ExecutionTarget::Harness(
        Checked::new(HarnessTarget {
            account: Some(managed_uuid.clone()),
            ..of("multi", DeviceDefault {})
        })
        .unwrap(),
    );
    let chosen = runtimes.choose(&target, named_launch, false).await.unwrap();
    assert_eq!(
        chosen
            .launch
            .env
            .get(std::ffi::OsStr::new("MULTI_CONFIG_DIR"))
            .unwrap(),
        pending.config_dir.as_os_str()
    );
    assert!(
        !chosen
            .launch
            .env
            .contains_key(std::ffi::OsStr::new("multi_config_dir"))
    );

    // Share one live registry for interactive control changes and execution.
    drop(runtimes);
    let runtimes = device
        .runtimes(vec![multi, single])
        .with_accounts(accounts.clone());
    // Paused account fails closed with `bad_request` and never falls back to default.
    accounts.set_paused("multi", &managed.id, true).unwrap();
    let paused = runtimes.choose(&target, launch(), false).await;
    assert_eq!(why(paused), lasting("bad_request"));

    // Unknown account fails closed with `bad_request`.
    let unknown_target = HarnessTarget {
        account: Some(Uuid::new("00000000-0000-4000-8000-000000000077").unwrap()),
        ..of("multi", DeviceDefault {})
    };
    assert_eq!(
        why(choose(&runtimes, unknown_target).await),
        lasting("bad_request")
    );

    // Deleted account fails closed with `bad_request`.
    accounts.set_paused("multi", &managed.id, false).unwrap();
    accounts.delete("multi", &managed.id).unwrap();
    let deleted = runtimes.choose(&target, launch(), false).await;
    assert_eq!(why(deleted), lasting("bad_request"));

    // Non-multi-account runtime fails closed with `offer_capability_missing`.
    let single_target = HarnessTarget {
        account: Some(managed_uuid),
        ..of("single", DeviceDefault {})
    };
    assert_eq!(
        why(choose(&runtimes, single_target).await),
        lasting("offer_capability_missing")
    );
}
