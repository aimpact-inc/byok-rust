//! Pairing, renewal and revocation, with processes that die in between.

#![allow(clippy::unwrap_used)]

mod device;
mod host;
mod ts;

use byok_device::http::{Client, HttpError, Request};
use byok_device::identity::{Identity, IdentityError, Settings};
use byok_platform::machine::machine_id;
use byok_wire::proof::{DeviceAssertionClaims, Valid};
use byok_wire::v9::http::DeviceName;
use device::{Device, until_stopped};
use host::{Host, Stop, TENANT};
use std::fs;
use std::sync::Mutex;
use std::sync::mpsc::channel;
use std::thread::sleep;
use std::time::Duration;

fn device_id(identity: &Identity) -> String {
    let installation = identity.installation().unwrap();
    assert_eq!(installation.tenant_id.as_str(), TENANT);
    installation.device_id.as_str().to_owned()
}

#[test]
fn the_host_names_the_installation_and_the_token_is_never_stored() {
    let (host, device) = (Host::start(), Device::new());
    let identity = device.open(&host.url);
    assert_eq!(identity.installation(), None);
    assert!(matches!(
        identity.access_token(),
        Err(IdentityError::Unpaired)
    ));

    let code = host.code();
    identity.pair(&code).unwrap();
    assert_eq!(host.device_ids(), [device_id(&identity)]);
    // The answer to the pairing already has a token.
    assert_eq!(identity.access_token().unwrap().as_str(), "secret-token-0");
    let [stored] = device.stored().try_into().unwrap();
    assert!(!stored.contains("secret-"), "neither the code nor a token");

    drop(identity);
    let identity = device.open(&host.url);
    assert_eq!(host.device_ids(), [device_id(&identity)]);
    assert_eq!(identity.access_token().unwrap().as_str(), "secret-token-1");

    identity.unpair().unwrap();
    assert_eq!(identity.installation(), None);
    assert!(device.stored().is_empty());
}

/// Where the process dies while it pairs. The key store numbers are those of `device::Files`.
#[derive(Clone, Copy)]
enum Death {
    KeyStore(usize),
    Host(Stop),
}

#[test]
fn a_killed_pairing_leaves_one_identity_and_loses_no_approval() {
    let deaths = [
        (Death::KeyStore(0), false),
        (Death::KeyStore(1), true),
        (Death::Host(Stop::BeforeRegistration), true),
        (Death::Host(Stop::BeforeAnswer), true),
        (Death::KeyStore(2), true),
        (Death::KeyStore(3), false),
    ];
    for (number, (death, unfinished)) in deaths.into_iter().enumerate() {
        for already_paired in [false, true] {
            let (host, device) = (Host::start(), Device::new());
            if already_paired {
                device.open(&host.url).pair(&host.code()).unwrap();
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

            let what = format!("death {number}, already paired: {already_paired}");
            let approved = host.device_ids();
            let identity = device.open(&host.url);
            assert_eq!(identity.has_unfinished_pairing(), unfinished, "{what}");
            if unfinished {
                // The old installation may be gone at the Host, but the user did not lose anything.
                let token = identity.access_token();
                let expected = if before.is_empty() {
                    matches!(token, Err(IdentityError::Unpaired))
                } else if approved == before {
                    token.is_ok()
                } else {
                    matches!(token, Err(IdentityError::PairingUnfinished))
                };
                assert!(expected, "{what}: {token:?}");
                identity.resume().unwrap().unwrap();
            } else if approved == before {
                identity.pair(&code).unwrap();
            }
            assert!(identity.resume().unwrap().is_none(), "{what}");
            assert_eq!(host.device_ids(), [device_id(&identity)], "{what}");
            if approved != before {
                assert_eq!(host.device_ids(), approved, "{what}");
            }
            let registrations = 1 + usize::from(already_paired);
            assert_eq!(host.state().registrations, registrations, "{what}");
            assert_eq!(device.stored().len(), 1, "{what}");
            identity.reject_token(&identity.access_token().unwrap());
            identity.access_token().unwrap();
        }
    }
}

#[test]
fn a_root_without_its_slot_file_does_not_find_the_old_identity() {
    // The Host sees that the machine is the same one.
    if machine_id().is_none() {
        return;
    }
    let (host, device) = (Host::start(), Device::new());
    device.open(&host.url).pair(&host.code()).unwrap();
    // As much as a process that died during the first write may leave.
    fs::write(device.root().join("identity-slot"), "0123").unwrap();
    let identity = device.open(&host.url);
    assert_eq!(identity.installation(), None);
    identity.pair(&host.code()).unwrap();
    assert_eq!(host.device_ids(), [device_id(&identity)]);
}

#[test]
fn an_answer_that_decides_nothing_keeps_the_pairing() {
    let (host, device) = (Host::start(), Device::new());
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
        vec![(302, String::new())],
        vec![(200, "{}".to_owned())],
        vec![conflict(&host::digest("a")), conflict(&host::digest("b"))],
    ];
    for answer in answers {
        host.state().forced = answer;
        identity.pair(&code).unwrap_err();
        assert!(host.state().forced.is_empty());
        assert!(identity.has_unfinished_pairing());
    }
    identity.resume().unwrap().unwrap();
    let paired = device_id(&identity);

    let rejected = identity.pair("unknown");
    assert!(matches!(rejected, Err(IdentityError::CodeRejected)));
    assert!(!identity.has_unfinished_pairing());
    assert_eq!(device_id(&identity), paired);
    identity.access_token().unwrap();
}

#[test]
fn a_token_is_renewed_before_it_expires_and_after_a_refusal() {
    let (host, device) = (Host::start(), Device::new());
    let identity = device.open(&host.url);
    host.state().token_seconds = 2;
    identity.pair(&host.code()).unwrap();
    let first = identity.access_token().unwrap();
    assert_eq!(identity.access_token().unwrap(), first);
    host.state().token_seconds = 3600;
    // Half of its life.
    sleep(Duration::from_millis(1100));
    let second = identity.access_token().unwrap();
    assert_ne!(second, first);

    // Two callers report the same token. Only the first report counts.
    identity.reject_token(&second);
    let third = identity.access_token().unwrap();
    assert_ne!(third, second);
    identity.reject_token(&second);
    assert_eq!(identity.access_token().unwrap(), third);
}

#[test]
fn a_revoked_installation_stops_until_it_is_paired_again() {
    let (host, device) = (Host::start(), Device::new());
    let identity = device.open(&host.url);
    identity.pair(&host.code()).unwrap();
    let renew = || {
        identity.reject_token(&identity.access_token()?);
        identity.access_token()
    };
    let refusal = || (401, "a proxy".to_owned());

    // One 401 without a reason may pass. Two in a row do not.
    host.state().forced = vec![refusal()];
    renew().unwrap();
    host.state().forced = vec![refusal(), refusal()];
    assert!(matches!(renew(), Err(IdentityError::Revoked)));
    identity.pair(&host.code()).unwrap();

    let sign = || {
        let claims = DeviceAssertionClaims {
            version: 1,
            issuer: "issuer".to_owned(),
            product_id: host::PRODUCT.to_owned(),
            device_id: device_id(&identity),
            audience: "audience".to_owned(),
            jti: "a".repeat(22),
            issued_at: "2026-12-23T00:00:00.000Z".to_owned(),
            expires_at: "2026-12-23T00:01:00.000Z".to_owned(),
        };
        identity.sign(Valid::new(claims).unwrap())
    };
    sign().unwrap();
    host.state().devices.clear();
    assert!(matches!(renew(), Err(IdentityError::Revoked)));
    assert!(identity.is_revoked());
    let requests = host.state().requests;
    assert!(matches!(
        identity.access_token(),
        Err(IdentityError::Revoked)
    ));
    assert!(matches!(sign(), Err(IdentityError::Revoked)));
    assert_eq!(host.state().requests, requests, "it asks no more");

    identity.pair(&host.code()).unwrap();
    assert!(!identity.is_revoked());
    renew().unwrap();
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

#[test]
fn no_secret_is_logged_or_shown() {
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
            let error = identity.pair(&code).unwrap_err();
            shown += &format!("{error} {error:?}\n");
        }
    }
    let stored = device.stored().concat();
    let stored: serde_json::Value = serde_json::from_str(&stored).unwrap();
    secrets.push(stored["attempt"]["key"].as_str().unwrap().to_owned());
    identity.pair(&code).unwrap();
    let token = identity.access_token().unwrap();
    shown += &format!("{token:?} {identity:?} {:?}\n", identity.installation());
    identity.reject_token(&token);
    let token = identity.access_token().unwrap();
    // The mailbox sends a token with each request.
    host.state().forced = vec![(200, "secret-answer".to_owned()); 2];
    let client = Client::new(&host.url).unwrap();
    for body in [None, Some("{}")] {
        let answer = client.send(&Request {
            path: "/byok/events?cursor=1",
            token: Some(&token),
            body,
            deadline: Duration::from_secs(5),
            max_answer_bytes: 100,
        });
        assert_eq!(answer.unwrap().text, "secret-answer");
        let (line, bearer) = host.state().last.clone();
        assert!(line.contains(" /byok/events?cursor=1 "));
        assert_eq!(bearer, format!("Bearer {}", token.as_str()));
    }
    shown += &LOG.0.lock().unwrap();

    assert!(shown.contains("Request { method: POST"), "the log works");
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
        let root = directory.path().canonicalize().unwrap();
        Identity::open(&root, settings, Box::new(device::Nothing))
    };
    for url in [
        "https://example.com/any?path",
        "http://localhost:1",
        "http://a.localhost",
        "http://127.1",
        "http://[::1]:1",
    ] {
        open(url).unwrap();
    }
    for url in [
        "http://example.com",
        "http://localhost.example.com",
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
