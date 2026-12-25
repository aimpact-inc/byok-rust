//! The pinned release of pi-runtime, from its published `manifest.json`.
//!
//! One file is the single source of truth for both this driver and CI: replace `manifest.json`
//! verbatim from a release of `aimpact-inc/pi-runtime` to upgrade.

use super::unavailable;
use byok_runtime::{OpenError, SessionRef, UnavailableCause};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::Read as _;
use std::path::Path;
use std::sync::LazyLock;

pub(super) const CONTRACT_VERSION: u64 = 1;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Manifest {
    version: String,
    commit: String,
    contract_version: u64,
    archives: BTreeMap<String, Archive>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Archive {
    target: String,
    #[cfg_attr(not(test), allow(dead_code))]
    sha256: String,
    executable_sha256: String,
}

/// What this platform expects from the pinned release of pi-runtime.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Pinned {
    pub(super) version: String,
    pub(super) commit: String,
    pub(super) contract_version: u64,
    pub(super) target: String,
    pub(super) executable_sha256: String,
}

fn manifest() -> &'static Manifest {
    static MANIFEST: LazyLock<Manifest> = LazyLock::new(|| {
        serde_json::from_str(include_str!("manifest.json"))
            .expect("the file is part of the program")
    });
    &MANIFEST
}

fn current_target() -> Option<&'static str> {
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    {
        Some("aarch64-apple-darwin")
    }
    #[cfg(all(target_os = "macos", target_arch = "x86_64"))]
    {
        Some("x86_64-apple-darwin")
    }
    #[cfg(all(target_os = "windows", target_arch = "x86_64", target_env = "msvc"))]
    {
        Some("x86_64-pc-windows-msvc")
    }
    #[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
    {
        Some("x86_64-unknown-linux-gnu")
    }
    #[cfg(not(any(
        all(target_os = "macos", target_arch = "aarch64"),
        all(target_os = "macos", target_arch = "x86_64"),
        all(target_os = "windows", target_arch = "x86_64", target_env = "msvc"),
        all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"),
    )))]
    {
        None
    }
}

fn for_target(manifest: &Manifest, target: &str) -> Option<Pinned> {
    let archive = manifest
        .archives
        .values()
        .find(|archive| archive.target == target)?;
    Some(Pinned {
        version: manifest.version.clone(),
        commit: manifest.commit.clone(),
        contract_version: manifest.contract_version,
        target: archive.target.clone(),
        executable_sha256: archive.executable_sha256.clone(),
    })
}

/// The pinned release for this build target, or `Unavailable` on a platform without a published
/// archive.
pub(super) fn current() -> Result<&'static Pinned, OpenError> {
    static CURRENT: LazyLock<Option<Pinned>> = LazyLock::new(|| {
        let target = current_target()?;
        for_target(manifest(), target)
    });
    CURRENT.as_ref().ok_or_else(|| {
        unavailable(
            UnavailableCause::Unrecognized,
            "there is no pinned pi-runtime release for this platform",
        )
    })
}

/// Checks the executable digest before spawning it, and checks execute bits on Unix.
pub(super) fn check_executable(path: &Path, expected: &Pinned) -> Result<(), OpenError> {
    let mut file = File::open(path)
        .map_err(|error| unavailable(UnavailableCause::NotExecutable, &error.to_string()))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let count = file
            .read(&mut buffer)
            .map_err(|error| unavailable(UnavailableCause::NotExecutable, &error.to_string()))?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    let actual = hex(&hasher.finalize());
    if actual != expected.executable_sha256 {
        let reason = format!(
            "the program does not match pi-runtime {} ({}): expected sha256:{}, got sha256:{actual}",
            expected.version, expected.target, expected.executable_sha256
        );
        return Err(unavailable(UnavailableCause::Unrecognized, &reason));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let metadata = file
            .metadata()
            .map_err(|error| unavailable(UnavailableCause::NotExecutable, &error.to_string()))?;
        if metadata.permissions().mode() & 0o111 == 0 {
            return Err(unavailable(
                UnavailableCause::NotExecutable,
                "the program is not executable",
            ));
        }
    }
    Ok(())
}

/// Checks the RPC handshake frame against the expected protocol, session and pinned build.
pub(super) fn verify_ready(
    ready: &Value,
    session: &SessionRef,
    pinned: Option<&Pinned>,
) -> Result<(), String> {
    let contract = pinned.map_or(CONTRACT_VERSION, |pin| pin.contract_version);
    let spoken = ["protocol", "profile", "version", "contractVersion"];
    let spoken = json!(spoken.map(|part| &ready[part]));
    if spoken != json!(["rpi", "host", 1, contract]) || ready["sessionId"] != session.0 {
        return Err(format!("the program speaks another protocol: {spoken}"));
    }
    let Some(pin) = pinned else {
        return Ok(());
    };
    let build = &ready["build"];
    let matches = build["version"].as_str() == Some(pin.version.as_str())
        && build["target"].as_str() == Some(pin.target.as_str())
        && build["commit"].as_str() == Some(pin.commit.as_str())
        && build["dirty"].as_bool() == Some(false);
    if !matches {
        return Err(format!("the program reported another build: {build}"));
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(text, "{byte:02x}");
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn is_hex(text: &str, length: usize) -> bool {
        text.len() == length
            && text
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    }

    #[test]
    fn the_manifest_covers_all_four_targets() {
        let manifest = manifest();
        assert_eq!(manifest.contract_version, CONTRACT_VERSION);
        assert!(is_hex(&manifest.commit, 40), "{}", manifest.commit);
        for target in [
            "aarch64-apple-darwin",
            "x86_64-apple-darwin",
            "x86_64-pc-windows-msvc",
            "x86_64-unknown-linux-gnu",
        ] {
            let pinned = for_target(manifest, target).expect(target);
            assert_eq!(pinned.version, manifest.version);
            assert!(is_hex(&pinned.executable_sha256, 64), "{target}");
        }
        for (name, archive) in &manifest.archives {
            assert!(is_hex(&archive.sha256, 64), "{name}");
            assert!(is_hex(&archive.executable_sha256, 64), "{name}");
        }
        if current_target().is_some() {
            assert!(current().is_ok());
        }
    }

    #[test]
    fn executable_check_requires_matching_digest_and_execute_permission() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("pi-runtime");
        let bytes = b"pinned pi binary";
        fs::write(&file, bytes).unwrap();
        let pinned = Pinned {
            version: "0.1.0".into(),
            commit: "a".repeat(40),
            contract_version: CONTRACT_VERSION,
            target: "test-target".into(),
            executable_sha256: hex(&Sha256::digest(bytes)),
        };

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
            let err = check_executable(&file, &pinned).unwrap_err();
            assert!(
                matches!(
                    err,
                    OpenError::Unavailable(ref why) if why.cause == UnavailableCause::NotExecutable
                ),
                "{err}"
            );
            fs::set_permissions(&file, fs::Permissions::from_mode(0o755)).unwrap();
        }
        assert!(check_executable(&file, &pinned).is_ok());

        fs::write(&file, b"tampered pi binary").unwrap();
        let err = check_executable(&file, &pinned).unwrap_err();
        assert!(
            matches!(
                err,
                OpenError::Unavailable(ref why) if why.cause == UnavailableCause::Unrecognized
            ),
            "{err}"
        );
    }

    #[test]
    fn ready_check_requires_exact_clean_build() {
        let session = SessionRef("s-1".into());
        let pinned = Pinned {
            version: "0.1.0".into(),
            commit: "54b1cadfea697639cbfaaa1f5dd9b2c332e73136".into(),
            contract_version: 1,
            target: "aarch64-apple-darwin".into(),
            executable_sha256: "0".repeat(64),
        };
        let good = json!({
            "type": "ready",
            "protocol": "rpi",
            "profile": "host",
            "version": 1,
            "contractVersion": 1,
            "sessionId": "s-1",
            "build": {
                "version": "0.1.0",
                "target": "aarch64-apple-darwin",
                "commit": "54b1cadfea697639cbfaaa1f5dd9b2c332e73136",
                "dirty": false,
            }
        });
        assert!(verify_ready(&good, &session, Some(&pinned)).is_ok());

        for mut bad in [
            {
                let mut f = good.clone();
                f["build"]["version"] = "0.1.1".into();
                f
            },
            {
                let mut f = good.clone();
                f["build"]["target"] = "x86_64-apple-darwin".into();
                f
            },
            {
                let mut f = good.clone();
                f["build"]["commit"] = "b".repeat(40).into();
                f
            },
            {
                let mut f = good.clone();
                f["build"]["dirty"] = true.into();
                f
            },
            {
                let mut f = good.clone();
                f["build"]["dirty"] = Value::Null;
                f
            },
            {
                let mut f = good.clone();
                f.as_object_mut().unwrap().remove("build");
                f
            },
            {
                let mut f = good.clone();
                f["contractVersion"] = 2.into();
                f
            },
        ] {
            assert!(
                verify_ready(&bad, &session, Some(&pinned)).is_err(),
                "{bad}"
            );
            bad["sessionId"] = "other".into();
            assert!(verify_ready(&bad, &session, None).is_err());
        }
    }
}
