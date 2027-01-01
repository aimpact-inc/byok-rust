//! Provider profiles, with processes that die between two writes.

#![allow(clippy::unwrap_used)]

use byok_brain::{Protocol, Provider, ProviderKey};
use byok_device::home::DeviceRoot;
use byok_device::identity::Secrets;
use byok_device::providers::{
    Capabilities, KeyChange, KeyState, Profile, ProviderError, Providers, Refusal, Resolved,
};
use byok_device::search::{
    Search, SearchError, SearchRoute, SearchToolBackend, SearchToolProvider, SearchToolTarget,
    SlotChange, WebSearch,
};
use byok_platform::key_store::{KeyStoreError, MAX_SECRET_BYTES};
use byok_wire::v10::common::{
    ContentHash, ProviderModelCapability, ProviderProfileRef, ProviderProfileRevision,
};
use byok_wire::v10::offer::ModelId;
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

const MARKER: &str = "sk-marker-5f1d";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    /// The file in the device root cannot be replaced.
    File,
    BeforeEntry,
    AfterEntry,
}

/// A key store that outlives the process.
#[derive(Clone, Default)]
struct Memory {
    entries: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    fault: Option<Fault>,
    file: Option<PathBuf>,
}

impl Memory {
    fn change(&self, change: impl FnOnce(&mut BTreeMap<String, Vec<u8>>)) -> KeyStoreResult {
        if self.fault == Some(Fault::BeforeEntry) {
            return Err(KeyStoreError::NeedsUser);
        }
        change(&mut self.entries.lock().unwrap());
        if self.fault == Some(Fault::AfterEntry) {
            return Err(KeyStoreError::NeedsUser);
        }
        Ok(())
    }
}

type KeyStoreResult = Result<(), KeyStoreError>;

impl Secrets for Memory {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(self.entries.lock().unwrap().get(name).cloned())
    }

    fn write(&self, name: &str, secret: &[u8]) -> KeyStoreResult {
        self.change(|entries| {
            entries.insert(name.to_owned(), secret.to_vec());
        })
    }

    fn delete(&self, name: &str) -> KeyStoreResult {
        self.change(|entries| {
            entries.remove(name);
        })
    }

    fn file(&self) -> Option<&std::path::Path> {
        self.file.as_deref()
    }
}

struct Device {
    directory: TempDir,
    memory: Memory,
}

impl Device {
    fn new() -> Self {
        Self {
            directory: tempfile::tempdir().unwrap(),
            memory: Memory::default(),
        }
    }

    /// The system may name its temporary directory through a link.
    fn root(&self) -> PathBuf {
        self.directory.path().canonicalize().unwrap().join("root")
    }

    /// The directories in the root belong to the processes and homes of the device.
    fn files(&self) -> Vec<PathBuf> {
        let entries = fs::read_dir(self.root()).unwrap();
        let paths = entries.map(|entry| entry.unwrap().path());
        paths.filter(|path| path.is_file()).collect()
    }

    fn open(&self) -> Providers {
        self.open_with(None)
    }

    fn open_with(&self, fault: Option<Fault>) -> Providers {
        let root = DeviceRoot::open(&self.root()).unwrap();
        let entries = self.memory.entries.clone();
        Providers::open(
            &root,
            Box::new(Memory {
                entries,
                fault,
                file: None,
            }),
        )
        .unwrap()
    }
}

fn name(text: &str) -> ProviderProfileRef {
    ProviderProfileRef::new(text).unwrap()
}

fn service(base_url: &str) -> Provider {
    Provider {
        protocol: Protocol::OpenAiChat,
        vendor: Some("openrouter".into()),
        plan: None,
        base_url: base_url.into(),
        model: "vendor/model".into(),
        context_tokens: 200_000,
        output_tokens: 8_000,
        cache_retention: None,
        allow_lan_http: false,
        ca_cert_path: None,
        temperature: None,
        headers: BTreeMap::new(),
    }
}

fn no_capabilities() -> Capabilities {
    Capabilities::new(Vec::new()).unwrap()
}

fn set(key: &str) -> KeyChange {
    KeyChange::Set(ProviderKey::new(key.into()))
}

fn put(
    providers: &Providers,
    profile: &str,
    provider: Provider,
    key: KeyChange,
) -> Result<Profile, ProviderError> {
    providers.put(&name(profile), provider, &no_capabilities(), key)
}

/// The key that a launch with this profile would get.
fn key_of(providers: &Providers, profile: &Profile) -> Option<String> {
    let Resolved { provider, key, .. } = providers.resolve(&profile.binding, None).unwrap();
    assert_eq!(provider, profile.provider);
    key.map(|key| key.expose().to_owned())
}

const HERE: &str = "https://model.example/v1";
const THERE: &str = "https://other.example/v1";

#[test]
fn an_offer_gets_exactly_the_profile_that_its_binding_names() {
    let device = Device::new();
    let providers = device.open();
    let profile = put(&providers, "main", service(HERE), set("key")).unwrap();
    let model = ModelId::new("vendor/model").unwrap();
    let resolved = providers.resolve(&profile.binding, Some(&model));
    let Resolved { provider, key, .. } = resolved.unwrap();
    assert_eq!(provider, service(HERE));
    assert_eq!(key.unwrap().expose(), "key");
    let local = service("http://[::ffff:127.0.0.1]:8080/v1");
    let local = put(&providers, "local", local, KeyChange::NotNeeded).unwrap();
    assert_eq!(key_of(&providers, &local), None);
    let public = service("https://[2606:4700::1111]/v1");
    let keyless = put(&providers, "keyless", public, KeyChange::Missing).unwrap();

    let changed = |change: fn(&mut Profile)| {
        let mut profile = profile.clone();
        change(&mut profile);
        profile.binding
    };
    let unknown = changed(|profile| profile.binding.profile_ref = name("other"));
    let revision = changed(|profile| {
        profile.binding.profile_revision = ProviderProfileRevision::new("9").unwrap();
    });
    let hash = changed(|profile| {
        let text = format!("sha256:{}", "0".repeat(64));
        profile.binding.profile_hash = ContentHash::new(text).unwrap();
    });
    let capability = changed(|profile| {
        let images = vec![ProviderModelCapability::ImageInput];
        profile.binding.required_capabilities = Capabilities::new(images).unwrap();
    });
    let other = ModelId::new("vendor/other").unwrap();
    for (binding, model, expected) in [
        (&unknown, None, Refusal::UnknownProfile),
        (&revision, None, Refusal::OtherRevision),
        (&hash, None, Refusal::OtherHash),
        (&capability, None, Refusal::MissingCapability),
        (&profile.binding, Some(&other), Refusal::OtherModel),
        (&keyless.binding, None, Refusal::MissingKey),
    ] {
        match providers.resolve(binding, model) {
            Err(ProviderError::Refused(refusal)) => assert_eq!(refusal, expected),
            other => panic!("{expected:?}: {other:?}"),
        }
    }
}

#[test]
fn a_killed_change_leaves_the_old_state_or_the_new_one() {
    type Change = fn(&Providers) -> Result<(), ProviderError>;
    let state = |providers: &Providers| -> Vec<_> {
        let profiles = listed(providers);
        let summary = |profile: &Profile| {
            let place = profile.provider.base_url.clone();
            (place, key_of(providers, profile))
        };
        profiles.iter().map(summary).collect()
    };
    let old = (HERE.to_owned(), Some("old".to_owned()));
    let new = (THERE.to_owned(), Some("new".to_owned()));
    let create: Change =
        |providers| put(providers, "second", service(THERE), set("new")).map(|_| ());
    let replace: Change =
        |providers| put(providers, "first", service(THERE), set("new")).map(|_| ());
    let remove: Change = |providers| {
        assert!(providers.remove(&name("first"))?);
        Ok(())
    };
    let changes = [
        (
            "create",
            create,
            vec![old.clone(), new.clone()],
            Fault::AfterEntry,
        ),
        ("replace", replace, vec![new], Fault::AfterEntry),
        // The entry goes first, so a dead file step comes after it.
        ("remove", remove, vec![], Fault::File),
    ];
    for (what, change, after, first_done) in changes {
        for fault in [Fault::File, Fault::BeforeEntry, Fault::AfterEntry] {
            let what = format!("{what}, {fault:?}");
            let device = Device::new();
            let first = put(&device.open(), "first", service(HERE), set("old")).unwrap();
            let file = device.root().join("provider-profiles");
            let writable = fs::metadata(&file).unwrap().permissions();
            if fault == Fault::File {
                let mut permissions = writable.clone();
                permissions.set_readonly(true);
                fs::set_permissions(&file, permissions).unwrap();
            }
            change(&device.open_with(Some(fault))).unwrap_err();
            fs::set_permissions(&file, writable).unwrap();

            let providers = device.open();
            let is_done = fault == Fault::AfterEntry || fault == first_done;
            let expected = if is_done {
                after.clone()
            } else {
                vec![old.clone()]
            };
            assert_eq!(state(&providers), expected, "{what}");
            if !is_done {
                assert_eq!(listed(&providers), [first], "{what}");
            }
            change(&providers).unwrap();
            assert_eq!(state(&providers), after, "{what}");
            let entries = device.memory.entries.lock().unwrap().len();
            assert_eq!(entries, after.len(), "{what}: no key is left over");
            let index = fs::read_to_string(&file).unwrap();
            let is_named = index.contains("first");
            assert_eq!(is_named, !after.is_empty(), "{what}: {index}");
        }
    }
}

#[test]
fn a_key_stays_only_with_the_address_that_it_was_given_for() {
    let device = Device::new();
    let providers = device.open();
    let first = put(&providers, "main", service(HERE), set("old")).unwrap();
    let mut other_protocol = service(HERE);
    other_protocol.protocol = Protocol::AnthropicMessages;
    let mut other_plan = service(HERE);
    other_plan.plan = Some("coding".into());
    for (profile, moved) in [
        ("main", service(THERE)),
        ("main", other_protocol),
        ("main", other_plan),
        ("new", service(HERE)),
    ] {
        let refused = put(&providers, profile, moved, KeyChange::Keep);
        assert!(matches!(refused, Err(ProviderError::NothingToKeep)));
    }
    assert_eq!(listed(&providers), [first]);

    let mut larger = service(HERE);
    larger.output_tokens = 16_000;
    let second = put(&providers, "main", larger.clone(), KeyChange::Keep).unwrap();
    assert_eq!(key_of(&providers, &second).unwrap(), "old");
    // A Host goes on with the binding that it has when only the key is another one.
    let third = put(&providers, "main", larger, set("new")).unwrap();
    assert_eq!(third.binding, second.binding);
    assert_eq!(key_of(&providers, &second).unwrap(), "new");

    let moved = put(&providers, "main", service(THERE), KeyChange::Missing).unwrap();
    assert_eq!(moved.key, KeyState::Missing);
    let entries = device.memory.entries.lock().unwrap();
    let [entry] = entries.values().collect::<Vec<_>>().try_into().unwrap();
    assert!(!String::from_utf8_lossy(entry).contains("\"new\""));
}

#[test]
fn a_binding_is_the_same_in_every_version_and_no_revision_comes_twice() {
    let device = Device::new();
    let providers = device.open();
    let first = put(&providers, "main", service(HERE), set("key")).unwrap();
    assert_eq!(first.binding.profile_revision.as_str(), "1");
    // `Provider` belongs to another crate. If its JSON changes, so does this value: every binding
    // that a Host has becomes invalid, and stored entries may no longer be readable.
    assert_eq!(
        first.binding.profile_hash.as_str(),
        "sha256:117b5dfb1fcaaec54c2e5c619436fe6f042b174b85ebd7d4d7122eae4ee521ca"
    );
    providers.remove(&name("main")).unwrap();
    drop(providers);
    let again = put(&device.open(), "main", service(HERE), set("key")).unwrap();
    assert_eq!(again.binding.profile_revision.as_str(), "2");

    // The hash covers a temperature as the text `0.2`, because canonical JSON takes no fraction.
    let device = Device::new();
    let mut warm = service(HERE);
    warm.temperature = Some(0.2);
    let warm = put(&device.open(), "main", warm, set("key")).unwrap();
    assert_eq!(
        warm.binding.profile_hash.as_str(),
        "sha256:63b53a3186f4ecf2754d4f728d3a3b6b0c7d68d4f405be2e4b21ef87ff85e44e"
    );
}

#[test]
fn a_profile_keeps_its_temperature() {
    let device = Device::new();
    let without = put(&device.open(), "main", service(HERE), set("key")).unwrap();
    let stored = |device: &Device| {
        let entries = device.memory.entries.lock().unwrap();
        let [entry] = entries.values().collect::<Vec<_>>().try_into().unwrap();
        String::from_utf8(entry.clone()).unwrap()
    };
    assert!(!stored(&device).contains("temperature"));
    let warm = |value| Provider {
        temperature: Some(value),
        ..service(HERE)
    };
    let first = put(&device.open(), "main", warm(0.2), KeyChange::Keep).unwrap();
    let second = put(&device.open(), "main", warm(0.7), KeyChange::Keep).unwrap();
    for (old, new) in [(&without, &first), (&first, &second)] {
        assert_ne!(old.binding.profile_revision, new.binding.profile_revision);
        assert_ne!(old.binding.profile_hash, new.binding.profile_hash);
    }
    // Another process.
    let providers = device.open();
    let again = put(&providers, "main", warm(0.7), KeyChange::Keep).unwrap();
    assert_eq!(again, second);
    let resolved = providers.resolve(&second.binding, None).unwrap();
    assert_eq!(resolved.provider.temperature, Some(0.7));
    assert_eq!(resolved.key.unwrap().expose(), "key");
    // Equal numbers, so a Host keeps its binding.
    let zero = put(&providers, "main", warm(0.0), KeyChange::Keep).unwrap();
    put(&providers, "main", warm(-0.0), KeyChange::Keep).unwrap();
    providers.resolve(&zero.binding, None).unwrap();
}

#[test]
fn a_profile_that_cannot_be_kept_changes_nothing() {
    let device = Device::new();
    let providers = device.open();
    let mut tokens = service(HERE);
    tokens.context_tokens = 1 << 53;
    let addresses = [
        "http://model.example/v1",
        "https://user:sk-marker-5f1d@model.example/v1",
        "https://model.example/v1?key=sk-marker-5f1d",
        "https://10.0.0.1/v1",
        "https://172.16.0.1/v1",
        "https://192.168.0.1/v1",
        "https://169.254.169.254/v1",
        "https://0.0.0.0/v1",
        "https://[::]/v1",
        "https://[fd00::1]/v1",
        "https://[fe80::1]/v1",
        "https://[::ffff:10.0.0.1]/v1",
    ];
    let refused = [
        (service(HERE), "k".repeat(MAX_SECRET_BYTES)),
        (service(HERE), String::new()),
        (service(HERE), format!("{MARKER}\n")),
        (tokens, MARKER.into()),
    ];
    let addresses = addresses.map(|address| (service(address), MARKER.into()));
    for (provider, key) in refused.into_iter().chain(addresses) {
        let error = put(&providers, "main", provider, set(&key)).unwrap_err();
        assert!(!format!("{error} {error:?}").contains(MARKER));
    }

    let mut lan = service("http://192.168.1.10:11434/v1");
    lan.allow_lan_http = true;
    lan.vendor = Some("ollama".into());
    lan.headers.insert("X-Title".into(), "byok".into());

    let mut public_http = lan.clone();
    public_http.base_url = "http://model.example/v1".into();
    assert!(matches!(
        put(&providers, "bad-pub", public_http, KeyChange::NotNeeded),
        Err(ProviderError::BaseUrl(_))
    ));

    let mut unspec = lan.clone();
    unspec.base_url = "http://0.0.0.0:11434/v1".into();
    assert!(matches!(
        put(&providers, "bad-unspec", unspec, KeyChange::NotNeeded),
        Err(ProviderError::BaseUrl(_))
    ));

    let mut rel_ca = service(HERE);
    rel_ca.ca_cert_path = Some("relative/ca.pem".into());
    assert!(matches!(
        put(&providers, "bad-ca", rel_ca, set(MARKER)),
        Err(ProviderError::CaCert(_))
    ));

    let mut not_finite = service(HERE);
    not_finite.temperature = Some(f64::NAN);
    assert!(matches!(
        put(&providers, "bad-temperature", not_finite, set(MARKER)),
        Err(ProviderError::Temperature(_))
    ));

    let mut bad_hdr = service(HERE);
    bad_hdr
        .headers
        .insert("Authorization".into(), "Bearer x".into());
    assert!(matches!(
        put(&providers, "bad-hdr", bad_hdr, set(MARKER)),
        Err(ProviderError::Headers(_))
    ));

    let mut leak_hdr = service(HERE);
    leak_hdr
        .headers
        .insert("X-Leak".into(), format!("v-{MARKER}"));
    let err = put(&providers, "leak-hdr", leak_hdr, set(MARKER)).unwrap_err();
    assert!(matches!(err, ProviderError::Headers(_)));
    assert!(!format!("{err} {err:?}").contains(MARKER));
    assert!(device.memory.entries.lock().unwrap().is_empty());
    assert_eq!(device.files().len(), files_of_the_lock());

    assert!(put(&providers, "lan-ip", lan.clone(), KeyChange::NotNeeded).is_ok());
    let mut mdns = lan;
    mdns.base_url = "http://studio.local:11434/v1".into();
    assert!(put(&providers, "lan-mdns", mdns, KeyChange::NotNeeded).is_ok());
}

/// Windows locks a file, the other systems lock the directory.
fn listed(providers: &Providers) -> Vec<Profile> {
    let profiles = providers.list().unwrap().into_iter();
    profiles.map(Result::unwrap).collect()
}

fn files_of_the_lock() -> usize {
    usize::from(cfg!(windows))
}

#[test]
fn a_key_is_in_no_file_and_in_no_text() {
    let device = Device::new();
    let providers = device.open();
    let change = set(MARKER);
    let mut texts = vec![format!("{change:?}")];
    let profile = put(&providers, "main", service(HERE), change).unwrap();
    texts.push(format!("{profile:?} {providers:?} {:?}", providers.list()));
    texts.push(format!("{:?}", providers.resolve(&profile.binding, None)));
    // An entry of somebody else, which the parser refuses at the key.
    for entry in device.memory.entries.lock().unwrap().values_mut() {
        *entry = format!("{{\"record\":\"{MARKER}\"}}").into_bytes();
    }
    let error = providers.list().unwrap().remove(0).unwrap_err();
    assert!(matches!(error, ProviderError::Entry(_)));
    texts.push(format!("{error} {error:?}"));
    for file in device.files() {
        // Windows lets nobody read it while the lock is held, and nothing ever writes to it.
        if file.ends_with(".byok-device.lock") {
            continue;
        }
        let bytes = fs::read(file).unwrap();
        texts.push(String::from_utf8(bytes).unwrap());
    }
    assert!(texts.iter().any(|text| text.contains("lastRevision")));
    for text in texts {
        assert!(!text.contains(MARKER), "{text}");
    }
    put(&providers, "main", service(HERE), set(MARKER)).unwrap();
}

#[test]
fn search_custody_keeps_keys_isolated_and_bound_to_their_target() {
    let device = Device::new();
    let root = DeviceRoot::open(&device.root()).unwrap();
    let search = Search::open(&root, Box::new(device.memory.clone())).unwrap();
    let policy = |endpoint: Option<&str>| WebSearch {
        route: SearchRoute::Tool(SearchToolBackend::Single {
            target: SearchToolTarget {
                provider: SearchToolProvider::Tavily,
                endpoint: endpoint.map(Into::into),
                credential: None,
            },
            count: Some(5),
        }),
        max_searches: Some(3),
    };
    let mut changes = BTreeMap::new();
    changes.insert(
        "tavily".into(),
        SlotChange::Set(vec![ProviderKey::new(MARKER.into())]),
    );
    let configured = search.put(policy(None), changes).unwrap();
    assert_eq!(configured.slots.len(), 1);
    assert!(!format!("{configured:?} {search:?}").contains(MARKER));
    let resolved = search.resolve().unwrap().unwrap();
    assert_eq!(resolved.keys.get("tavily").unwrap()[0].expose(), MARKER);
    assert!(!format!("{resolved:?}").contains(MARKER));

    let index_text = fs::read_to_string(device.root().join("web-search")).unwrap();
    assert!(!index_text.contains(MARKER), "{index_text}");

    let mut keep = BTreeMap::new();
    keep.insert("tavily".into(), SlotChange::Keep);
    assert!(matches!(
        search.put(policy(Some("https://other.example/search")), keep.clone()),
        Err(SearchError::NothingToKeep(_))
    ));
    assert!(search.put(policy(None), keep).is_ok());

    let other_store = Memory {
        file: Some("/keys/other".into()),
        ..Memory::default()
    };
    let other_search = Search::open(&root, Box::new(other_store)).unwrap();
    assert!(!other_search.clear().unwrap());
    assert!(search.clear().unwrap());
    assert!(search.status().unwrap().is_none());
    assert!(device.memory.entries.lock().unwrap().is_empty());
}
