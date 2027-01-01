//! Pairing, renewal and revocation, with processes that die in between.

#![allow(clippy::unwrap_used)]

mod admission;
mod assertions;
mod connection;
mod device;
mod host;
mod http;
#[path = "../pairing/mod.rs"]
mod pairing;
mod toolsets;
mod ts;

use byok_device::home::{Access, DeviceRoot, HomeError};
use byok_device::http::{Ask, Client, HttpError, Request};
use byok_device::identity::{
    Identity, IdentityError, Secrets, Settings, Stored, StoredPairing, forget, stored,
};
use byok_device::sealed::{Custody, PairingVerification};
use byok_platform::machine::machine_id;
use byok_store::SqliteMemberStore;
use byok_wire::proof::{DeviceAssertionClaims, Valid};
use byok_wire::v10::http::{DeviceName, SecretText};
use device::{Device, Fault, settings, until_stopped};
use getrandom::SysRng;
use getrandom::rand_core::UnwrapErr;
use host::{Host, Stop, TENANT};
use std::fs;
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::time::{sleep, timeout};

fn device_id(identity: &Identity) -> String {
    let installation = identity.installation().unwrap();
    assert_eq!(installation.tenant_id.as_str(), TENANT);
    installation.device_id.as_str().to_owned()
}

async fn renew(identity: &Identity) -> Result<SecretText, IdentityError> {
    identity.reject_token(&identity.access_token().await?);
    identity.access_token().await
}

#[tokio::test]
async fn the_host_names_the_installation_and_the_token_is_never_stored() {
    let (host, device) = (Host::start(), Device::new());
    let identity = device.open(&host.url);
    assert_eq!(identity.installation(), None);
    let unpaired = identity.access_token().await;
    assert!(matches!(unpaired, Err(IdentityError::Unpaired)));

    let code = host.code();
    identity.pair(&code).await.unwrap();
    assert_eq!(host.device_ids(), [device_id(&identity)]);
    // The answer to the pairing already has a token.
    let token = identity.access_token().await.unwrap();
    assert_eq!(token.expose(), "secret-token-0");
    let [stored] = device.stored().try_into().unwrap();
    assert!(!stored.contains("secret-"), "neither the code nor a token");

    drop(identity);
    let identity = device.open(&host.url);
    assert_eq!(host.device_ids(), [device_id(&identity)]);
    let token = identity.access_token().await.unwrap();
    assert_eq!(token.expose(), "secret-token-1");

    identity.unpair().await.unwrap();
    assert_eq!(identity.installation(), None);
    assert!(device.stored().is_empty());
}

/// Where the process dies while it pairs. The key store numbers are those of `device::Fault`.
#[derive(Clone, Copy, Debug)]
enum Death {
    KeyStore(usize),
    Host(Stop),
}

#[tokio::test]
async fn a_killed_pairing_leaves_one_identity_and_loses_no_approval() {
    let deaths = [
        (Death::KeyStore(0), false),
        (Death::KeyStore(1), true),
        (Death::Host(Stop::BeforeRegistration), true),
        (Death::Host(Stop::BeforeAnswer), true),
        (Death::KeyStore(2), true),
        (Death::KeyStore(3), false),
    ];
    for (death, unfinished) in deaths {
        for already_paired in [false, true] {
            // The user types the code again, or the product resumes.
            for same_code in [false, true] {
                die_and_go_on(death, unfinished, already_paired, same_code).await;
            }
        }
    }
}

async fn die_and_go_on(death: Death, unfinished: bool, already_paired: bool, same_code: bool) {
    let what = format!("{death:?}, already paired: {already_paired}, same code: {same_code}");
    let (host, device) = (Host::start(), Device::new());
    if already_paired {
        let identity = device.open(&host.url);
        identity.pair(&host.code()).await.unwrap();
    }
    let before = host.device_ids();
    let code = host.code();

    let (sender, reached) = channel();
    let mut process = match death {
        Death::KeyStore(stop) => {
            let mut process = device.pair_elsewhere(&host.url, &code, Some(stop));
            until_stopped(&mut process);
            process
        }
        Death::Host(stop) => {
            host.state().stop = Some((stop, sender));
            let process = device.pair_elsewhere(&host.url, &code, None);
            reached.recv_timeout(Duration::from_secs(60)).unwrap();
            process
        }
    };
    process.kill().unwrap();
    process.wait().unwrap();

    let approved = host.device_ids();
    let identity = device.open(&host.url);
    assert_eq!(identity.has_unfinished_pairing(), unfinished, "{what}");
    if unfinished {
        // The old installation may be gone at the Host, but the user did not lose anything.
        let token = identity.access_token().await;
        let expected = if before.is_empty() {
            matches!(token, Err(IdentityError::Unpaired))
        } else if approved == before {
            token.is_ok()
        } else {
            matches!(token, Err(IdentityError::PairingUnfinished))
        };
        assert!(expected, "{what}: {token:?}");
    }
    if unfinished && !same_code {
        identity.resume().await.unwrap().unwrap();
    } else if unfinished || approved == before {
        identity.pair(&code).await.unwrap();
    }
    assert!(identity.resume().await.unwrap().is_none(), "{what}");
    assert_eq!(host.device_ids(), [device_id(&identity)], "{what}");
    if approved != before {
        assert_eq!(host.device_ids(), approved, "{what}");
    }
    let registrations = 1 + usize::from(already_paired);
    assert_eq!(host.state().registrations, registrations, "{what}");
    assert_eq!(device.stored().len(), 1, "{what}");
    renew(&identity).await.unwrap();
}

/// A pairing that the Host has registered and the device has not.
async fn unfinished(host: &Host, device: &Device) -> (Identity, String) {
    let identity = device.open_with(&host.url, Fault::Fail(2));
    let code = host.code();
    let failed = identity.pair(&code).await;
    assert!(matches!(failed, Err(IdentityError::KeyStore(_))));
    assert_eq!(host.state().registrations, 1);
    assert_eq!(identity.installation(), None);
    assert!(identity.has_unfinished_pairing());
    (identity, code)
}

#[tokio::test]
async fn a_failed_write_after_the_registration_loses_no_approval() {
    let (host, device) = (Host::start(), Device::new());
    let (identity, _) = unfinished(&host, &device).await;
    identity.resume().await.unwrap().unwrap();
    assert_eq!(host.device_ids(), [device_id(&identity)]);
    assert_eq!(host.state().registrations, 1);
}

#[tokio::test]
async fn a_new_code_waits_for_the_unfinished_pairing() {
    let (host, device) = (Host::start(), Device::new());
    let (identity, _) = unfinished(&host, &device).await;
    let code = host.code();
    host.state().forced = vec![(500, "down".to_owned())];
    let undecided = identity.pair(&code).await;
    assert!(matches!(undecided, Err(IdentityError::Status { .. })));
    assert_eq!(host.state().codes[&code], None, "the new code went nowhere");

    identity.pair(&code).await.unwrap();
    assert_eq!(host.state().registrations, 2);
    assert_eq!(host.device_ids(), [device_id(&identity)]);

    // The Host rejects the unfinished one, which decides it as well.
    host.state().forced = vec![(500, "down".to_owned())];
    identity.pair("unknown").await.unwrap_err();
    identity.pair(&host.code()).await.unwrap();
    assert_eq!(host.state().registrations, 3);
}

#[tokio::test]
async fn a_mistyped_new_code_keeps_the_device_that_the_host_registered() {
    let (host, device) = (Host::start(), Device::new());
    let (identity, _) = unfinished(&host, &device).await;
    let mistyped = identity.pair("mistyped").await;
    assert!(matches!(mistyped, Err(IdentityError::CodeRejected)));
    assert!(!identity.has_unfinished_pairing());
    assert_eq!(host.device_ids(), [device_id(&identity)]);
    assert_eq!(host.state().registrations, 1);
    renew(&identity).await.unwrap();
}

#[tokio::test]
async fn the_code_of_a_finished_pairing_gives_the_installation_again() {
    let (host, device) = (Host::start(), Device::new());
    let identity = device.open(&host.url);
    let code = host.code();
    // A double click.
    let (first, second) = tokio::join!(identity.pair(&code), identity.pair(&code));
    let installation = first.unwrap();
    assert_eq!(second.unwrap(), installation);
    assert_eq!(identity.pair(&code).await.unwrap(), installation);
    assert_eq!(host.state().requests, 1);

    host.state().devices.clear();
    let revoked = renew(&identity).await;
    assert!(matches!(revoked, Err(IdentityError::Revoked)));
    let again = identity.pair(&code).await;
    assert!(matches!(again, Err(IdentityError::CodeRejected)));
}

#[tokio::test]
async fn a_new_pairing_ends_the_member_also_under_the_same_ids() {
    let (host, device) = (Host::start(), Device::new());
    let identity = device.open(&host.url);
    let first = identity.pair(&host.code()).await.unwrap();
    let store = SqliteMemberStore::open(&device.root().join("members")).unwrap();
    let custody = Custody::of(&identity, Arc::new(device.secrets()), Arc::new(store)).unwrap();
    let typed = PairingVerification::generate(&mut UnwrapErr(SysRng));
    custody.begin(&typed).await.unwrap();
    assert_eq!(device.stored().len(), 3);

    host.state().registrations = 0;
    let second = identity.pair(&host.code()).await.unwrap();
    assert_eq!(second, first);
    assert_eq!(device.stored().len(), 1);
}

#[tokio::test]
async fn callers_at_the_same_time_share_one_renewal() {
    let (host, device) = (Host::start(), Device::new());
    let identity = Arc::new(device.open(&host.url));
    identity.pair(&host.code()).await.unwrap();
    identity.reject_token(&identity.access_token().await.unwrap());
    let requests = host.state().requests;
    let callers: Vec<_> = (0..20)
        .map(|_| {
            let identity = identity.clone();
            tokio::spawn(async move { identity.access_token().await.unwrap() })
        })
        .collect();
    for caller in callers {
        assert_eq!(caller.await.unwrap().expose(), "secret-token-1");
    }
    // One challenge and one token.
    assert_eq!(host.state().requests, requests + 2);
}

#[test]
fn a_runtime_that_shuts_down_gives_a_waiting_caller_an_error() {
    let (host, device) = (Host::start(), Device::new());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let identity = device.open(&host.url);
    let (sender, reached) = channel();
    host.state().stop = Some((Stop::BeforeAnswer, sender));
    let (handle, code) = (runtime.handle().clone(), host.code());
    let caller = std::thread::spawn(move || handle.block_on(identity.pair(&code)));
    reached.recv_timeout(Duration::from_secs(60)).unwrap();
    drop(runtime);
    let result = caller.join().unwrap();
    assert!(matches!(result, Err(IdentityError::ShutDown)), "{result:?}");
}

/// The pairing still runs when the root is opened again, which blocks this thread. So the pairing
/// needs another one to end on.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_pairing_is_finished_and_known() {
    let (host, device) = (Host::start(), Device::new());
    let identity = device.open(&host.url);
    let dropped = timeout(Duration::ZERO, identity.pair(&host.code())).await;
    assert!(dropped.is_err());
    let start = Instant::now();
    while identity.installation().is_none() {
        assert!(start.elapsed() < Duration::from_secs(60));
        sleep(Duration::from_millis(5)).await;
    }
    assert!(!identity.has_unfinished_pairing());
    let token = identity.access_token().await.unwrap();
    assert_eq!(token.expose(), "secret-token-0");
    let paired = device_id(&identity);
    drop(identity);
    // The task of the pairing keeps the root locked until it has run to its end.
    while DeviceRoot::open(&device.root()).is_err() {
        assert!(start.elapsed() < Duration::from_secs(60));
        sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(device_id(&device.open(&host.url)), paired);
}

#[tokio::test]
async fn an_unfinished_pairing_goes_to_no_other_host() {
    let (host, other, device) = (Host::start(), Host::start(), Device::new());
    let (identity, code) = unfinished(&host, &device).await;
    drop(identity);

    let identity = device.open(&other.url);
    let elsewhere = |result| match result {
        Err(IdentityError::PairingElsewhere(origin)) => origin == host.url,
        _ => false,
    };
    assert!(elsewhere(identity.resume().await.map(|_| ())));
    for code in [&code, &other.code()] {
        assert!(elsewhere(identity.pair(code).await.map(|_| ())));
    }
    assert_eq!(other.state().requests, 0);
    drop(identity);

    let identity = device.open(&host.url);
    let kept = identity.abandon_pairing_elsewhere().await;
    assert!(matches!(kept, Err(IdentityError::PairingUnfinished)));
    identity.resume().await.unwrap().unwrap();
    assert_eq!(host.device_ids(), [device_id(&identity)]);
}

#[tokio::test]
async fn a_repeat_with_the_same_code_corrects_the_product() {
    let (host, device) = (Host::start(), Device::new());
    let mut settings = device::settings(&host.url);
    settings.product_id = "mistyped".to_owned();
    let secrets = device.secrets_with(Fault::Fail(2));
    let identity = Identity::open(&device.lock(), settings, Box::new(secrets)).unwrap();
    let code = host.code();
    identity.pair(&code).await.unwrap_err();
    drop(identity);

    let identity = device.open(&host.url);
    identity.pair(&code).await.unwrap();
    assert_eq!(host.state().registrations, 1);
    let known = stored(&device.root(), &device.secrets()).unwrap();
    assert_eq!(known.paired.unwrap().product_id, host::PRODUCT);
}

#[tokio::test]
async fn after_a_mistyped_address_the_code_works_at_the_right_one() {
    let (host, wrong, device) = (Host::start(), Host::start(), Device::new());
    let identity = device.open(&host.url);
    identity.pair(&host.code()).await.unwrap();
    let paired = device_id(&identity);
    drop(identity);

    let code = host.code();
    let identity = device.open(&wrong.url);
    wrong.state().forced = vec![(404, "not a Host".to_owned())];
    identity.pair(&code).await.unwrap_err();
    drop(identity);

    let identity = device.open(&host.url);
    identity.abandon_pairing_elsewhere().await.unwrap();
    assert!(!identity.has_unfinished_pairing());
    assert_eq!(device_id(&identity), paired);
    renew(&identity).await.unwrap();
    identity.pair(&code).await.unwrap();
    assert_eq!(host.device_ids(), [device_id(&identity)]);
}

#[tokio::test]
async fn an_installation_renews_only_at_its_own_host() {
    let (host, other, device) = (Host::start(), Host::start(), Device::new());
    let identity = device.open(&host.url);
    identity.pair(&host.code()).await.unwrap();
    drop(identity);

    let identity = device.open(&other.url);
    let refused = identity.access_token().await.unwrap_err();
    assert!(matches!(refused, IdentityError::InstalledElsewhere(origin) if origin == host.url));
    assert!(!identity.is_revoked());
    assert_eq!(other.state().requests, 0);
    drop(identity);

    let identity = device.open(&host.url);
    host.state().devices.clear();
    let revoked = identity.access_token().await;
    assert!(matches!(revoked, Err(IdentityError::Revoked)));
}

/// What an agent finds in its home, in a start that is paired with `host`.
async fn memory_at(host: &Host, device: &Device) -> Option<String> {
    let root = device.lock();
    let identity = Identity::open(&root, settings(&host.url), Box::new(device.secrets())).unwrap();
    if identity
        .pairing()
        .is_none_or(|pairing| pairing.origin != host.url)
    {
        identity.pair(&host.code()).await.unwrap();
    }
    let homes = root.recover().await;
    homes.acquire("agent", Access::Writer).unwrap().release();
    fs::read_to_string(device.root().join("agents/agent/MEMORY.md")).ok()
}

/// The same with the Host in the process of the device.
async fn memory_in_process(tenant: &str, device: &Device) -> Option<String> {
    let root = device.lock();
    let identity = pairing::identity(&root, &device.keys());
    identity.pair(tenant).await.unwrap();
    let homes = root.recover().await;
    homes.acquire("agent", Access::Writer).unwrap().release();
    fs::read_to_string(device.root().join("agents/agent/MEMORY.md")).ok()
}

/// A device that an older version has paired with `host`. The home of its agent has no mark.
async fn with_a_memory(host: &Host) -> Device {
    let device = Device::new();
    let identity = device.open(&host.url);
    identity.pair(&host.code()).await.unwrap();
    drop(identity);
    let home = device.root().join("agents/agent");
    fs::create_dir_all(&home).unwrap();
    fs::write(home.join("MEMORY.md"), "mine").unwrap();
    device
}

/// A product with a Host of its own can move it to another port, or into its process.
#[tokio::test]
async fn the_homes_stay_when_a_host_moves_on_this_computer() {
    let (here, moved) = (Host::start(), Host::start());
    assert_ne!(here.url, moved.url);
    let mine = Some("mine".to_owned());
    let device = with_a_memory(&here).await;
    assert_eq!(memory_at(&here, &device).await, mine);
    assert_eq!(memory_at(&moved, &device).await, mine);
    assert_eq!(memory_in_process(TENANT, &device).await, mine);
    for in_process in [false, true] {
        let device = with_a_memory(&here).await;
        let found = if in_process {
            memory_in_process(TENANT, &device).await
        } else {
            memory_at(&moved, &device).await
        };
        assert_eq!(found, mine, "the first thing after the upgrade");
    }

    // Another tenant there still gets nothing.
    let other = Host::start();
    other.state().tenant = Some("another");
    for in_process in [false, true] {
        let device = with_a_memory(&here).await;
        let found = if in_process {
            memory_in_process("another", &device).await
        } else {
            memory_at(&other, &device).await
        };
        assert_eq!(found, None);
        assert_eq!(memory_at(&here, &device).await, mine);
    }
}

/// Homes of an older version have no mark, and the new pairing is the first thing that this version
/// does. `Fault` counts the writes of the key store: the new pairing begins with 0 and is there at 3.
#[tokio::test]
async fn a_killed_pairing_does_not_give_homes_without_a_mark_to_the_new_tenant() {
    for stop in 0..=3 {
        let (here, elsewhere) = (Host::start(), Host::start());
        elsewhere.state().tenant = Some("another");
        let device = with_a_memory(&here).await;
        let code = elsewhere.code();
        let mut process = device.pair_elsewhere(&elsewhere.url, &code, Some(stop));
        until_stopped(&mut process);
        process.kill().unwrap();
        process.wait().unwrap();

        let known = stored(&device.root(), &device.secrets()).unwrap();
        let is_new = known.paired.unwrap().origin == elsewhere.url;
        assert_eq!(is_new, stop == 3);
        if !is_new {
            assert_eq!(memory_at(&here, &device).await.unwrap(), "mine", "{stop}");
        }
        // The unfinished pairing has another code.
        assert_eq!(memory_at(&elsewhere, &device).await, None, "{stop}");
        assert_eq!(memory_at(&here, &device).await.unwrap(), "mine", "{stop}");
    }
}

#[tokio::test]
async fn an_unreadable_entry_can_be_replaced_or_removed() {
    let (host, device) = (Host::start(), Device::new());
    let identity = device.open(&host.url);
    identity.pair(&host.code()).await.unwrap();
    drop(identity);

    device.damage_the_entry();
    let identity = device.open(&host.url);
    assert_eq!(identity.installation(), None);
    let failed = identity.access_token().await;
    assert!(matches!(failed, Err(IdentityError::Entry)));
    assert!(matches!(identity.resume().await, Err(IdentityError::Entry)));
    identity.pair(&host.code()).await.unwrap();
    renew(&identity).await.unwrap();
    drop(identity);

    device.damage_the_entry();
    let identity = device.open(&host.url);
    identity.unpair().await.unwrap();
    assert!(device.stored().is_empty());
}

#[tokio::test]
async fn a_root_without_its_slot_file_does_not_find_the_old_identity() {
    // The Host sees that the machine is the same one.
    if machine_id().is_none() {
        return;
    }
    let (host, device) = (Host::start(), Device::new());
    let identity = device.open(&host.url);
    identity.pair(&host.code()).await.unwrap();
    drop(identity);
    // As much as a process that died during the first write may leave.
    fs::write(device.root().join("identity-slot"), "0123").unwrap();
    let identity = device.open(&host.url);
    assert_eq!(identity.installation(), None);
    identity.pair(&host.code()).await.unwrap();
    assert_eq!(host.device_ids(), [device_id(&identity)]);
}

#[tokio::test]
async fn an_answer_that_decides_nothing_keeps_the_pairing() {
    let (host, other, device) = (Host::start(), Host::start(), Device::new());
    let identity = device.open(&host.url);
    let conflict = |current: &str| {
        let text = format!(
            r#"{{"error":"pairing superseded","code":"pairing_superseded","currentDeviceDigest":"{current}"}}"#
        );
        (409, text)
    };
    let code = host.code();
    let answers = [
        vec![(500, "down".to_owned())],
        vec![(401, "a proxy".to_owned())],
        vec![(307, String::new())],
        vec![(200, "{}".to_owned())],
        vec![conflict(&host::digest("a")), conflict(&host::digest("b"))],
    ];
    host.state().headers = format!("location: {}/byok/pair\r\n", other.url);
    for answer in answers {
        host.state().forced = answer;
        identity.pair(&code).await.unwrap_err();
        assert!(host.state().forced.is_empty());
        assert!(identity.has_unfinished_pairing());
    }
    assert_eq!(other.state().requests, 0, "no redirect is followed");
    identity.resume().await.unwrap().unwrap();
    let paired = device_id(&identity);

    let rejected = identity.pair("unknown").await;
    assert!(matches!(rejected, Err(IdentityError::CodeRejected)));
    assert!(!identity.has_unfinished_pairing());
    assert_eq!(device_id(&identity), paired);
    identity.access_token().await.unwrap();
}

#[tokio::test]
async fn a_token_is_renewed_before_it_expires_and_after_a_refusal() {
    let (host, device) = (Host::start(), Device::new());
    let identity = device.open(&host.url);
    host.state().token_seconds = 2;
    identity.pair(&host.code()).await.unwrap();
    let first = identity.access_token().await.unwrap();
    assert_eq!(identity.access_token().await.unwrap(), first);
    host.state().token_seconds = 3600;
    // Half of its life.
    sleep(Duration::from_millis(1100)).await;
    let second = identity.access_token().await.unwrap();
    assert_ne!(second, first);

    // Two callers report the same token. Only the first report counts.
    identity.reject_token(&second);
    let third = identity.access_token().await.unwrap();
    assert_ne!(third, second);
    identity.reject_token(&second);
    assert_eq!(identity.access_token().await.unwrap(), third);
}

fn sign(identity: &Identity) -> Result<(), IdentityError> {
    let claims = |pairing: &StoredPairing| {
        Valid::new(DeviceAssertionClaims {
            version: 1,
            issuer: pairing.origin.clone(),
            product_id: pairing.product_id.clone(),
            device_id: pairing.installation.device_id.as_str().to_owned(),
            audience: "audience".to_owned(),
            jti: "a".repeat(22),
            issued_at: "2026-12-23T00:00:00.000Z".to_owned(),
            expires_at: "2026-12-23T00:01:00.000Z".to_owned(),
        })
        .map_err(IdentityError::from)
    };
    identity.sign(claims).map(|_| ())
}

#[tokio::test]
async fn a_revoked_installation_stops_until_it_is_paired_again() {
    let (host, device) = (Host::start(), Device::new());
    let identity = device.open(&host.url);
    identity.pair(&host.code()).await.unwrap();
    sign(&identity).unwrap();
    host.state().devices.clear();
    let revoked = renew(&identity).await;
    assert!(matches!(revoked, Err(IdentityError::Revoked)));
    assert!(identity.is_revoked());
    let requests = host.state().requests;
    let revoked = identity.access_token().await;
    assert!(matches!(revoked, Err(IdentityError::Revoked)));
    assert!(matches!(sign(&identity), Err(IdentityError::Revoked)));
    assert_eq!(host.state().requests, requests, "it asks no more");

    identity.pair(&host.code()).await.unwrap();
    assert!(!identity.is_revoked());
    renew(&identity).await.unwrap();
}

#[tokio::test]
async fn a_401_without_a_reason_revokes_nothing_and_is_tried_again_later() {
    let (host, device) = (Host::start(), Device::new());
    let identity = device.open(&host.url);
    identity.pair(&host.code()).await.unwrap();
    let pause = |result| match result {
        Err(IdentityError::Refused { retry_after }) => retry_after,
        other => panic!("{other:?}"),
    };
    host.state().forced = vec![(401, "a gateway".to_owned()); 2];
    assert_eq!(pause(renew(&identity).await), Duration::from_secs(1));
    let requests = host.state().requests;
    let rest = pause(identity.access_token().await);
    assert!(rest <= Duration::from_secs(1));
    assert_eq!(host.state().requests, requests, "it waits");

    sleep(rest).await;
    let longer = pause(identity.access_token().await);
    assert_eq!(longer, Duration::from_secs(2));
    assert!(!identity.is_revoked());
    sign(&identity).unwrap();
    sleep(longer).await;
    identity.access_token().await.unwrap();
}

struct Log(Mutex<String>);

impl log::Log for Log {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        *self.0.lock().unwrap() += &format!("{}\n", record.args());
    }

    fn flush(&self) {}
}

#[tokio::test]
async fn no_secret_is_logged_or_shown() {
    static LOG: Log = Log(Mutex::new(String::new()));
    log::set_logger(&LOG).unwrap();
    log::set_max_level(log::LevelFilter::Trace);

    let (host, device) = (Host::start(), Device::new());
    let identity = device.open(&host.url);
    let code = host.code();
    let mut shown = String::new();
    let mut secrets = vec![code.clone(), "secret-".to_owned()];
    for text in [r#"{"accessToken":"secret-token-x""#, "secret-token-x"] {
        for status in [200, 401, 409, 500] {
            host.state().forced = vec![(status, text.to_owned())];
            let error = identity.pair(&code).await.unwrap_err();
            shown += &format!("{error} {error:?}\n");
        }
    }
    let stored = device.stored().concat();
    let stored: serde_json::Value = serde_json::from_str(&stored).unwrap();
    secrets.push(stored["attempt"]["key"].as_str().unwrap().to_owned());
    identity.pair(&code).await.unwrap();
    let token = identity.access_token().await.unwrap();
    shown += &format!("{token:?} {identity:?} {:?}\n", identity.installation());
    identity.reject_token(&token);
    let token = identity.access_token().await.unwrap();
    // The mailbox sends a token with each request.
    host.state().forced = vec![(200, "secret-answer".to_owned()); 2];
    let client = Client::new(&host.url).unwrap();
    for ask in [Ask::Get, Ask::Post(r#"{"a":"secret-body"}"#)] {
        let request = Request {
            path: "/byok/events?cursor=1",
            token: Some(&token),
            ask,
            deadline: Duration::from_secs(5),
            idempotency_key: None,
            max_answer_bytes: 100,
        };
        let answer = client.send(&request).await.unwrap();
        assert_eq!(answer.body, "secret-answer");
        shown += &format!("{request:?} {answer:?}\n");
        let (line, bearer) = host.state().last.clone();
        assert!(line.contains(" /byok/events?cursor=1 "));
        assert_eq!(bearer, format!("Bearer {}", token.expose()));
    }
    shown += &LOG.0.lock().unwrap();

    assert!(shown.contains("starting new connection"), "the log works");
    for secret in secrets {
        assert!(!shown.contains(&secret), "{secret} is in:\n{shown}");
    }
}

#[test]
fn the_code_goes_only_to_a_server_with_tls_or_on_this_machine() {
    let open = |url: &str| {
        let directory = tempfile::tempdir().unwrap();
        let settings = Settings {
            server_url: url.to_owned(),
            product_id: host::PRODUCT.to_owned(),
            device_name: DeviceName::new("device").unwrap(),
        };
        let root = DeviceRoot::open(&directory.path().canonicalize().unwrap()).unwrap();
        Identity::open(&root, settings, Box::new(device::Nothing))
    };
    for url in [
        "https://example.com/any?path",
        "http://localhost:1",
        "http://127.1",
        "http://[::1]:1",
    ] {
        open(url).unwrap();
    }
    for url in [
        "http://example.com",
        "http://localhost.example.com",
        "http://a.localhost",
        "http://0127.0.0.1",
        "ftp://localhost",
        "https://user:secret@example.com",
        "secret",
    ] {
        let error = open(url).unwrap_err();
        assert!(
            matches!(error, IdentityError::Http(HttpError::ServerUrl(_))),
            "{url}"
        );
        assert!(!error.to_string().contains("secret"));
    }
}

#[tokio::test]
async fn a_root_tells_its_pairings_without_a_host_and_beside_a_running_device() {
    let (host, other, device) = (Host::start(), Host::start(), Device::new());
    let root = device.root();
    let nothing = Stored {
        paired: None,
        unfinished: None,
    };
    assert_eq!(stored(&root, &device.secrets()).unwrap(), nothing);
    assert!(!root.exists());

    let identity = device.open(&host.url);
    identity.pair(&host.code()).await.unwrap();
    let paired = StoredPairing {
        origin: host.url.clone(),
        product_id: host::PRODUCT.to_owned(),
        installation: identity.installation().unwrap(),
    };
    let known = Stored {
        paired: Some(paired),
        unfinished: None,
    };
    assert_eq!(stored(&root, &device.secrets()).unwrap(), known);
    assert!(matches!(DeviceRoot::open(&root), Err(HomeError::Busy)));
    drop(identity);

    let identity = device.open_with(&other.url, Fault::Fail(2));
    identity.pair(&other.code()).await.unwrap_err();
    drop(identity);
    let both = Stored {
        unfinished: Some(other.url.clone()),
        ..known
    };
    assert_eq!(stored(&root, &device.secrets()).unwrap(), both);

    device.damage_the_entry();
    let damaged = stored(&root, &device.secrets());
    assert!(matches!(damaged, Err(IdentityError::Entry)));
    let secrets = device.secrets();
    let forgotten = |secrets: &dyn Secrets| forget(&device.lock(), secrets).unwrap();
    assert_eq!(forgotten(&device::Nothing), None);
    assert_eq!(forgotten(&secrets), Some(nothing.clone()));
    assert_eq!(forgotten(&secrets), None);
    assert_eq!(stored(&root, &device.secrets()).unwrap(), nothing);
}
