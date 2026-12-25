//! A small secret by name, in the key store of the operating system.
//!
//! macOS: a keychain. Windows: the Credential Manager of the user. Linux: the Secret Service of the
//! desktop, or a private file for a machine without one. Whoever opens the store chooses, and nothing
//! falls back to the file: a store that cannot be used is an error.
//!
//! Only Linux has the file. The other systems have a key store on every machine, with or without a
//! desktop: a Mac opens a keychain file, and Windows keeps one store for each user.
//!
//! No call opens a dialog. A device runs where nobody may see one, and the call would wait for ever.

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
use linux as sys;
#[cfg(target_os = "macos")]
#[path = "key_store/macos.rs"]
mod sys;
#[cfg(windows)]
#[path = "key_store/windows.rs"]
mod sys;

use std::path::{Path, PathBuf};

/// What the Credential Manager takes, and the limit on every system.
pub const MAX_SECRET_BYTES: usize = 2560;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum KeyStoreError {
    #[error("the system has no key store that this process can use: {0}")]
    Unavailable(&'static str),
    /// Locked, or the user would have to admit this program.
    #[error("the key store would have to ask the user")]
    NeedsUser,
    /// A write may have happened all the same.
    #[error("the key store did not answer in time")]
    TimedOut,
    /// It could give a wrong secret, or give the right one to somebody else.
    #[error("the key store is refused: {0}")]
    Refused(&'static str),
    #[error("a secret has 1 to {MAX_SECRET_BYTES} bytes")]
    Length,
    #[error("the name of a secret is empty or contains NUL")]
    Name,
    #[error("the key store failed with system error {0}")]
    System(i32),
}

/// The caller sees to it that one process at a time writes a name.
#[derive(Debug)]
pub struct KeyStore {
    store: sys::Store,
    file: Option<PathBuf>,
}

impl KeyStore {
    /// The store of the current user. On macOS that is the default keychain, and the first call sets
    /// an environment variable of the process (`__CF_USER_TEXT_ENCODING`). So call it before other
    /// threads read the environment.
    ///
    /// On Linux it is the Secret Service on the session bus. It needs `/usr/bin/secret-tool`, which
    /// Debian and Ubuntu pack as `libsecret-tools`, and an unlocked default keyring.
    pub fn open() -> Result<Self, KeyStoreError> {
        let (store, file) = (sys::Store::open()?, None);
        Ok(Self { store, file })
    }

    /// An existing keychain file, for a Mac on which nobody logs in. Somebody else unlocks it.
    #[cfg(target_os = "macos")]
    pub fn open_keychain(path: &Path) -> Result<Self, KeyStoreError> {
        let (store, file) = (sys::Store::open_file(path)?, Some(path.to_owned()));
        Ok(Self { store, file })
    }

    /// The file with this absolute path, for a machine without a Secret Service. The person who runs
    /// the machine has to choose it: whoever can read the disk or a backup of it gets the secrets.
    ///
    /// It has mode 0600, and its directory exists and has mode 0700. Both belong to this user, and
    /// no part of the path is a link. Several processes may use the file at once. One that is killed
    /// during a write can leave `.<name of the file>.tmp` with all secrets and the same mode beside
    /// it. The next write or delete removes that.
    #[cfg(target_os = "linux")]
    pub fn open_file(path: &Path) -> Result<Self, KeyStoreError> {
        let (store, file) = (sys::Store::open_file(path)?, Some(path.to_owned()));
        Ok(Self { store, file })
    }

    /// `None` for the store of the current user.
    pub fn file(&self) -> Option<&Path> {
        self.file.as_deref()
    }

    pub fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        self.store.read(checked(name)?)
    }

    /// Replaces the secret in one step: a killed process leaves the old one or the new one.
    pub fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        // A keychain ignores an update to an empty secret, and reports success.
        if !(1..=MAX_SECRET_BYTES).contains(&secret.len()) {
            return Err(KeyStoreError::Length);
        }
        self.store.write(checked(name)?, secret)
    }

    /// An absent secret is already deleted.
    pub fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        self.store.delete(checked(name)?)
    }
}

/// Maximum number of duplicate generic password items deleted for a single keychain service name.
#[cfg(any(target_os = "macos", test))]
const KEYCHAIN_DELETE_MAX: usize = 8;

/// Deletes generic password items matching `<prefix><suffix_hex>` from the user's OS keychain
/// (macOS only; no-op returning `Ok(0)` on Linux and Windows).
///
/// Both `prefix` and `suffix_hex` are validated strictly before spawning any OS tool so callers
/// cannot pass CLI flags, NULs, control characters, or empty/broad wildcards: `prefix` must be
/// 1..=128 printable ASCII bytes not starting with `-`, and `suffix_hex` must be 8..=64 lowercase
/// ASCII hex digits.
pub fn delete_scoped_generic_passwords(
    prefix: &str,
    suffix_hex: &str,
) -> Result<usize, KeyStoreError> {
    let service = scoped_service_name(prefix, suffix_hex)?;
    sys::delete_scoped_generic_passwords(&service)
}

fn scoped_service_name(prefix: &str, suffix_hex: &str) -> Result<String, KeyStoreError> {
    let valid_prefix = !prefix.is_empty()
        && prefix.len() <= 128
        && !prefix.starts_with('-')
        && prefix.bytes().all(|byte| (0x20..=0x7e).contains(&byte));
    let valid_suffix = (8..=64).contains(&suffix_hex.len())
        && suffix_hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    if !valid_prefix || !valid_suffix {
        return Err(KeyStoreError::Name);
    }
    Ok(format!("{prefix}{suffix_hex}"))
}

/// A name with NUL would be cut there on Windows, and name another secret.
fn checked(name: &str) -> Result<&str, KeyStoreError> {
    if name.is_empty() || name.contains('\0') {
        return Err(KeyStoreError::Name);
    }
    Ok(name)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn scoped_service_name_validates_prefix_and_hex_suffix() {
        assert_eq!(
            scoped_service_name("Claude Code-credentials-", "0123abcd").unwrap(),
            "Claude Code-credentials-0123abcd"
        );
        for (prefix, suffix) in [
            ("", "0123abcd"),
            ("-s", "0123abcd"),
            ("bad\nname-", "0123abcd"),
            ("bad\0name-", "0123abcd"),
            ("Claude Code-credentials-", ""),
            ("Claude Code-credentials-", "0123abc"),
            ("Claude Code-credentials-", "0123ABCD"),
            ("Claude Code-credentials-", "0123abcd;rm"),
            ("Claude Code-credentials-", &"a".repeat(65)),
        ] {
            assert_eq!(
                delete_scoped_generic_passwords(prefix, suffix),
                Err(KeyStoreError::Name),
                "prefix={prefix:?} suffix={suffix:?}"
            );
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_keychain_delete_helper_loops_and_ignores_missing() {
        use std::os::unix::fs::PermissionsExt;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let counter = dir.path().join("count");
        let args_log = dir.path().join("args");
        let script = dir.path().join("fake-security");
        // Deletes twice (exit 0), then reports errSecItemNotFound (exit 44).
        let body = format!(
            "#!/bin/sh\n\
             printf '%s\\n' \"$@\" >> '{}'\n\
             n=0\n\
             if [ -f '{}' ]; then n=$(cat '{}'); fi\n\
             n=$((n + 1))\n\
             printf '%s' \"$n\" > '{}'\n\
             if [ \"$n\" -le 2 ]; then exit 0; fi\n\
             exit 44\n",
            args_log.display(),
            counter.display(),
            counter.display(),
            counter.display(),
        );
        std::fs::write(&script, body).unwrap();
        let mut perms = std::fs::metadata(&script).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&script, perms).unwrap();

        let service = "Claude Code-credentials-0123abcd";
        let deleted = super::sys::delete_service_with(
            &script,
            service,
            Duration::from_secs(5),
            KEYCHAIN_DELETE_MAX,
        )
        .unwrap();
        assert_eq!(deleted, 2);
        let recorded = std::fs::read_to_string(&args_log).unwrap();
        let lines: Vec<&str> = recorded.lines().collect();
        assert_eq!(
            lines,
            vec![
                "delete-generic-password",
                "-s",
                service,
                "delete-generic-password",
                "-s",
                service,
                "delete-generic-password",
                "-s",
                service,
            ]
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_keychain_delete_helper_bounds_repeats_and_reports_errors() {
        use std::os::unix::fs::PermissionsExt;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let always_ok = dir.path().join("always-ok");
        std::fs::write(&always_ok, "#!/bin/sh\nexit 0\n").unwrap();
        let mut perms = std::fs::metadata(&always_ok).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&always_ok, perms).unwrap();

        let deleted = super::sys::delete_service_with(
            &always_ok,
            "Prefix-01234567",
            Duration::from_secs(5),
            KEYCHAIN_DELETE_MAX,
        )
        .unwrap();
        assert_eq!(deleted, KEYCHAIN_DELETE_MAX);

        let failing = dir.path().join("failing");
        std::fs::write(&failing, "#!/bin/sh\necho secret-data >&2\nexit 36\n").unwrap();
        let mut perms = std::fs::metadata(&failing).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&failing, perms).unwrap();

        let err = super::sys::delete_service_with(
            &failing,
            "Prefix-01234567",
            Duration::from_secs(5),
            KEYCHAIN_DELETE_MAX,
        )
        .unwrap_err();
        assert_eq!(err, KeyStoreError::System(36));
        assert!(!err.to_string().contains("secret-data"));

        let slow = dir.path().join("slow");
        std::fs::write(&slow, "#!/bin/sh\nsleep 5\n").unwrap();
        let mut perms = std::fs::metadata(&slow).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&slow, perms).unwrap();

        let err = super::sys::delete_service_with(
            &slow,
            "Prefix-01234567",
            Duration::from_millis(100),
            KEYCHAIN_DELETE_MAX,
        )
        .unwrap_err();
        assert_eq!(err, KeyStoreError::TimedOut);
    }
}
