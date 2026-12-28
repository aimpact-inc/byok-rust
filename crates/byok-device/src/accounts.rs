//! Device-managed accounts per multi-account runtime (`ADR-0066`, `M4-13`).
//!
//! Each managed account is an isolated CLI configuration directory under
//! `<root>/accounts/<runtime>/<accountId>/home` (mode `0700` on Unix), listed in
//! `<root>/accounts/accounts.json` (mode `0600` on Unix). The SDK never reads, copies, or stores
//! OAuth token bytes (`I9`, `ADR-0066 D8.1`); each runtime CLI owns its own credentials and the
//! device delegates status/usage probing to `byok-worker`.

use crate::home::DeviceRoot;
use byok_platform::directory::{Directory, FileVersion, ReplaceError};
use byok_platform::key_store::{self, KeyStoreError};
use byok_runtime::{
    AccountConfig, AccountIdentity, AccountStatus, AccountUsage, Descriptor, Launch, OpenError,
    Runtime,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io::{self, Read as _};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{fmt, fs};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{ChildStdin, Command};
use tokio::sync::{oneshot, watch};
use tokio::time::timeout;
use unicode_normalization::UnicodeNormalization;
use url::Url;
use uuid::Uuid;

const ACCOUNTS_DIR: &str = "accounts";
const INDEX_FILE: &str = "accounts.json";
const HOME_DIR: &str = "home";
const FILE_VERSION: u32 = 1;
const OUTPUT_MAX_BYTES: usize = 64 * 1024;
const CODE_MAX_BYTES: usize = 4096;
/// Maximum display label length in Unicode scalar values (mirrors TS `ACCOUNT_LABEL_MAX`).
pub const ACCOUNT_LABEL_MAX: usize = 64;
/// Reserved identifier naming the runtime's own system default configuration directory.
pub const DEFAULT_ACCOUNT_ID: &str = "default";

type KeychainCleaner =
    Arc<dyn Fn(&str, &str) -> std::result::Result<usize, KeyStoreError> + Send + Sync>;

/// Why an offer naming a specific managed account cannot launch (never leaks filesystem paths).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AccountLookupError {
    #[error("does not support multiple accounts")]
    Unsupported,
    #[error("is not registered on this device")]
    NotFound,
    #[error("is paused on this device")]
    Paused,
    #[error("needs its sign-in verified")]
    VerificationRequired,
    #[error("has no configuration directory on this device")]
    DirectoryMissing,
}

impl AccountLookupError {
    pub fn public_reason(self) -> &'static str {
        match self {
            Self::Unsupported => "does not support multiple accounts",
            Self::NotFound => "is not registered on this device",
            Self::Paused => "is paused on this device",
            Self::VerificationRequired => "needs its sign-in verified",
            Self::DirectoryMissing => "is unavailable on this device",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AccountError {
    #[error("runtime `{0}` does not support multiple accounts")]
    Unsupported(String),
    #[error("account `{1}` was not found for runtime `{0}`")]
    NotFound(String, String),
    #[error("the system default account cannot be deleted or paused")]
    DefaultImmutable,
    #[error("account identity is invalid: {0}")]
    InvalidIdentity(&'static str),
    #[error("the runtime did not report a signed-in account email")]
    MissingIdentity,
    #[error("that account is already registered for runtime `{0}`")]
    Duplicate(String),
    #[error("the account store file is invalid: {0}")]
    StoreInvalid(&'static str),
    #[error("the runtime does not declare login arguments")]
    LoginUnsupported,
    #[error("a sign-in is already running for that account")]
    LoginBusy,
    #[error("the account configuration directory is not valid UTF-8")]
    InvalidPath,
    #[error(transparent)]
    KeyStore(#[from] KeyStoreError),
    #[error(transparent)]
    Runtime(#[from] OpenError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

pub type Result<T, E = AccountError> = std::result::Result<T, E>;

/// One device-managed account persisted in `<root>/accounts/accounts.json`.
///
/// Contains only non-secret identity metadata; `email` stays private to the device and local Host
/// and is never placed in `conn.hello` or cloud frames (`ADR-0066 D6`, `D7`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManagedAccount {
    pub id: String,
    pub runtime: String,
    pub label: String,
    pub identity: AccountIdentity,
    pub paused: bool,
    /// Prevents execution while the CLI could have changed its login without a verified identity.
    #[serde(default)]
    pub verification_required: bool,
    pub created_at: String,
}

/// One entry in a runtime's account list, including the implicit system default sign-in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccountEntry {
    Default,
    Managed(ManagedAccount),
}

/// Allocated isolated directory awaiting successful sign-in verification (`ADR-0066 D8.3`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingAccount {
    pub id: String,
    pub runtime: String,
    pub config_dir: PathBuf,
}

/// Which account a login command targets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LoginTarget {
    Default,
    New,
    Account(String),
}

/// Isolated environment and declarative arguments prepared for a login attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoginPlan {
    pub pending: Option<PendingAccount>,
    pub env: BTreeMap<OsString, OsString>,
    pub args: Vec<String>,
}

/// Non-secret sign-in challenge parsed from a runtime login command's output.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SignInChallenge {
    pub url: Option<String>,
    pub user_code: Option<String>,
    pub needs_code: bool,
}

/// Local sign-in controls held by the product. Dropping the cancellation sender stops the sign-in.
pub struct LoginInteraction {
    pub challenge: watch::Sender<SignInChallenge>,
    pub code: oneshot::Receiver<String>,
    pub cancel: oneshot::Receiver<()>,
}

impl fmt::Debug for LoginInteraction {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LoginInteraction")
            .finish_non_exhaustive()
    }
}

/// Outcome of a completed login attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LoginOutcome {
    DefaultSignedIn(AccountStatus),
    Registered(ManagedAccount),
    Updated(ManagedAccount),
    Failed {
        reason: &'static str,
        challenge: SignInChallenge,
    },
    TimedOut {
        challenge: SignInChallenge,
    },
    Cancelled {
        challenge: SignInChallenge,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredFile {
    version: u32,
    accounts: Vec<ManagedAccount>,
}

struct State {
    directory: Directory,
    accounts: Vec<ManagedAccount>,
    logins: BTreeSet<(String, String)>,
}

struct LoginSlot<'a> {
    accounts: &'a Accounts,
    key: (String, String),
}

impl Drop for LoginSlot<'_> {
    fn drop(&mut self) {
        self.accounts.state().logins.remove(&self.key);
    }
}

/// Thread-safe registry of isolated per-runtime CLI accounts under one locked [`DeviceRoot`].
pub struct Accounts {
    root_path: PathBuf,
    configs: BTreeMap<String, AccountConfig>,
    state: Mutex<State>,
    cleaner: KeychainCleaner,
    _lock: DeviceRoot,
}

impl fmt::Debug for Accounts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self.state().accounts.len();
        f.debug_struct("Accounts")
            .field("runtimes", &self.configs.keys().collect::<Vec<_>>())
            .field("count", &count)
            .finish_non_exhaustive()
    }
}

impl Accounts {
    /// Opens or creates `<root>/accounts` using the multi-account capabilities declared on
    /// `descriptors`. Fails closed if an existing `accounts.json` is malformed or incompatible.
    pub fn open(root: &DeviceRoot, descriptors: &[Descriptor]) -> Result<Self> {
        let cleaner: KeychainCleaner = Arc::new(key_store::delete_scoped_generic_passwords);
        Self::open_with_cleaner(root, descriptors, cleaner)
    }

    fn open_with_cleaner(
        root: &DeviceRoot,
        descriptors: &[Descriptor],
        cleaner: KeychainCleaner,
    ) -> Result<Self> {
        let root_dir = Directory::open(root.path())?;
        let directory = root_dir.create_dir_all(Path::new(ACCOUNTS_DIR))?;
        let accounts = load_accounts(&directory)?;
        let configs = descriptors
            .iter()
            .filter_map(|descriptor| {
                descriptor
                    .accounts
                    .clone()
                    .map(|cfg| (descriptor.id.as_str().to_owned(), cfg))
            })
            .collect();
        Ok(Self {
            root_path: Directory::full_path(&root.path().join(ACCOUNTS_DIR))?,
            configs,
            state: Mutex::new(State {
                directory,
                accounts,
                logins: BTreeSet::new(),
            }),
            cleaner,
            _lock: root.share(),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn config(&self, runtime: &str) -> Result<&AccountConfig> {
        self.configs
            .get(runtime)
            .ok_or_else(|| AccountError::Unsupported(runtime.to_owned()))
    }

    /// Lists all accounts of `runtime` in display order, starting with [`AccountEntry::Default`].
    pub fn list(&self, runtime: &str) -> Vec<AccountEntry> {
        let state = self.state();
        std::iter::once(AccountEntry::Default)
            .chain(
                state
                    .accounts
                    .iter()
                    .filter(|account| account.runtime == runtime)
                    .cloned()
                    .map(AccountEntry::Managed),
            )
            .collect()
    }

    /// Lists managed accounts (all runtimes when `runtime` is `None`), preserving stored order.
    pub fn list_managed(&self, runtime: Option<&str>) -> Vec<ManagedAccount> {
        let state = self.state();
        state
            .accounts
            .iter()
            .filter(|account| runtime.is_none_or(|wanted| account.runtime == wanted))
            .cloned()
            .collect()
    }

    /// Returns one managed account record without touching any credential files.
    pub fn get(&self, runtime: &str, id: &str) -> Option<ManagedAccount> {
        let state = self.state();
        state
            .accounts
            .iter()
            .find(|account| account.runtime == runtime && account.id == id)
            .cloned()
    }

    /// Returns whether `runtime` declares multi-account isolation on this device.
    pub fn supports(&self, runtime: &str) -> bool {
        self.configs.contains_key(runtime)
    }

    /// Returns the canonical configuration directory for a registered managed account (even if
    /// paused, for status/quota reads and re-login). Returns `None` if unsupported or unknown.
    pub fn account_dir(&self, runtime: &str, id: &str) -> Option<PathBuf> {
        if !self.configs.contains_key(runtime) || !valid_runtime(runtime) || !valid_uuid(id) {
            return None;
        }
        let state = self.state();
        state
            .accounts
            .iter()
            .any(|account| account.runtime == runtime && account.id == id)
            .then(|| self.home_path(runtime, id))
    }

    /// Resolves a managed account for task execution, failing closed for unsupported runtimes,
    /// unknown/deleted accounts, paused accounts, or missing directories.
    pub fn resolve_for_launch(
        &self,
        runtime: &str,
        id: &str,
    ) -> std::result::Result<PathBuf, AccountLookupError> {
        if !self.configs.contains_key(runtime) {
            return Err(AccountLookupError::Unsupported);
        }
        if !valid_runtime(runtime) || !valid_uuid(id) {
            return Err(AccountLookupError::NotFound);
        }
        let account = self.get(runtime, id).ok_or(AccountLookupError::NotFound)?;
        if account.paused {
            return Err(AccountLookupError::Paused);
        }
        if account.verification_required {
            return Err(AccountLookupError::VerificationRequired);
        }
        let home = self.home_path(runtime, id);
        if !home.is_dir() {
            return Err(AccountLookupError::DirectoryMissing);
        }
        Directory::full_path(&home).map_err(|_| AccountLookupError::DirectoryMissing)
    }

    /// Allocates a fresh `0700` isolated directory for a sign-in. The account is not registered
    /// until [`Self::commit`] succeeds (`ADR-0066 D8.3`).
    pub fn allocate(&self, runtime: &str) -> Result<PendingAccount> {
        self.config(runtime)?;
        if !valid_runtime(runtime) {
            return Err(AccountError::InvalidIdentity("invalid runtime name"));
        }
        let id = Uuid::new_v4().hyphenated().to_string();
        let rel = Path::new(runtime).join(&id).join(HOME_DIR);
        let state = self.state();
        state.directory.create_dir_all(&rel)?;
        let config_dir = Directory::full_path(&self.root_path.join(rel))?;
        Ok(PendingAccount {
            id,
            runtime: runtime.to_owned(),
            config_dir,
        })
    }

    /// Registers a verified account after sign-in succeeded. Rejects missing email and duplicates
    /// (compared against both managed accounts and `default_identity`).
    pub fn commit(
        &self,
        pending: &PendingAccount,
        identity: AccountIdentity,
        label: Option<&str>,
        default_identity: Option<&AccountIdentity>,
    ) -> Result<ManagedAccount> {
        self.config(&pending.runtime)?;
        if !valid_runtime(&pending.runtime) || !valid_uuid(&pending.id) {
            return Err(AccountError::InvalidIdentity("invalid account identity"));
        }
        if identity
            .email
            .as_deref()
            .is_none_or(|email| email.trim().is_empty())
        {
            return Err(AccountError::MissingIdentity);
        }
        let mut state = self.state();
        let is_duplicate = default_identity.is_some_and(|def| def.same_account(&identity))
            || state
                .accounts
                .iter()
                .filter(|existing| existing.runtime == pending.runtime && existing.id != pending.id)
                .any(|existing| existing.identity.same_account(&identity));
        if is_duplicate {
            return Err(AccountError::Duplicate(pending.runtime.clone()));
        }
        let account = ManagedAccount {
            id: pending.id.clone(),
            runtime: pending.runtime.clone(),
            label: sanitize_label(label.unwrap_or("")),
            identity,
            paused: false,
            verification_required: false,
            created_at: now_rfc3339(),
        };
        let mut next = state.accounts.clone();
        next.retain(|existing| !(existing.runtime == account.runtime && existing.id == account.id));
        next.push(account.clone());
        save_accounts(&state.directory, &next)?;
        state.accounts = next;
        Ok(account)
    }

    /// Updates a managed account's verified identity after re-login.
    pub fn update_identity(
        &self,
        runtime: &str,
        id: &str,
        identity: AccountIdentity,
        default_identity: Option<&AccountIdentity>,
    ) -> Result<ManagedAccount> {
        if id == DEFAULT_ACCOUNT_ID {
            return Err(AccountError::DefaultImmutable);
        }
        if identity
            .email
            .as_deref()
            .is_none_or(|email| email.trim().is_empty())
        {
            return Err(AccountError::MissingIdentity);
        }
        let mut state = self.state();
        if !state
            .accounts
            .iter()
            .any(|account| account.runtime == runtime && account.id == id)
        {
            return Err(AccountError::NotFound(runtime.to_owned(), id.to_owned()));
        }
        let is_duplicate = default_identity.is_some_and(|def| def.same_account(&identity))
            || state
                .accounts
                .iter()
                .filter(|existing| existing.runtime == runtime && existing.id != id)
                .any(|existing| existing.identity.same_account(&identity));
        if is_duplicate {
            return Err(AccountError::Duplicate(runtime.to_owned()));
        }
        let mut next = state.accounts.clone();
        let Some(entry) = next
            .iter_mut()
            .find(|account| account.runtime == runtime && account.id == id)
        else {
            return Err(AccountError::NotFound(runtime.to_owned(), id.to_owned()));
        };
        entry.identity = identity;
        entry.verification_required = false;
        let updated = entry.clone();
        save_accounts(&state.directory, &next)?;
        state.accounts = next;
        Ok(updated)
    }

    /// Updates a managed account's display label (trimmed and capped at [`ACCOUNT_LABEL_MAX`] chars).
    pub fn rename(&self, runtime: &str, id: &str, label: &str) -> Result<ManagedAccount> {
        if id == DEFAULT_ACCOUNT_ID {
            return Err(AccountError::DefaultImmutable);
        }
        self.update_account(runtime, id, |account| {
            account.label = sanitize_label(label);
        })
    }

    /// Pauses or resumes a managed account. Paused accounts fail closed on launch (`I11`).
    pub fn set_paused(&self, runtime: &str, id: &str, paused: bool) -> Result<ManagedAccount> {
        if id == DEFAULT_ACCOUNT_ID {
            return Err(AccountError::DefaultImmutable);
        }
        self.update_account(runtime, id, |account| {
            account.paused = paused;
        })
    }

    /// Deletes a managed account: cleans matching macOS keychain items first (while symlinks can
    /// still resolve), removes the registry record atomically, then removes the isolated directory.
    pub fn delete(&self, runtime: &str, id: &str) -> Result<()> {
        if id == DEFAULT_ACCOUNT_ID {
            return Err(AccountError::DefaultImmutable);
        }
        let cfg = self.config(runtime)?.clone();
        if !valid_runtime(runtime) || !valid_uuid(id) {
            return Err(AccountError::NotFound(runtime.to_owned(), id.to_owned()));
        }
        if self.get(runtime, id).is_none() {
            return Err(AccountError::NotFound(runtime.to_owned(), id.to_owned()));
        }
        let _slot = self.lock_login(runtime, &LoginTarget::Account(id.to_owned()))?;
        let home = self.home_path(runtime, id);
        cleanup_keychain(&self.cleaner, &cfg, &home)?;
        {
            let mut state = self.state();
            let mut next = state.accounts.clone();
            let before = next.len();
            next.retain(|account| !(account.runtime == runtime && account.id == id));
            if next.len() == before {
                return Err(AccountError::NotFound(runtime.to_owned(), id.to_owned()));
            }
            save_accounts(&state.directory, &next)?;
            state.accounts = next;
        }
        remove_account_dir(&self.root_path, runtime, id)
    }

    /// Cleans up the directory and keychain items of an unregistered sign-in.
    pub fn discard(&self, runtime: &str, id: &str) -> Result<()> {
        let cfg = self.config(runtime)?;
        if !valid_runtime(runtime) || !valid_uuid(id) {
            return Err(AccountError::InvalidIdentity("invalid account identity"));
        }
        let state = self.state();
        if state
            .accounts
            .iter()
            .any(|account| account.runtime == runtime && account.id == id)
        {
            return Err(AccountError::InvalidIdentity(
                "account is already registered",
            ));
        }
        let home = self.home_path(runtime, id);
        let keychain_result = cleanup_keychain(&self.cleaner, cfg, &home);
        let dir_result = remove_account_dir(&self.root_path, runtime, id);
        keychain_result?;
        dir_result
    }

    /// Prepares the isolated environment and declarative login arguments for `target`.
    pub fn prepare_login(
        &self,
        runtime: &str,
        target: &LoginTarget,
        mut env: BTreeMap<OsString, OsString>,
    ) -> Result<LoginPlan> {
        let cfg = self.config(runtime)?.clone();
        if cfg.login_args.is_empty() {
            return Err(AccountError::LoginUnsupported);
        }
        let pending = match target {
            LoginTarget::Default => None,
            LoginTarget::New => {
                let pending = self.allocate(runtime)?;
                if let Err(error) = cfg.apply_env(&mut env, &pending.config_dir) {
                    let _ = self.discard(runtime, &pending.id);
                    return Err(error.into());
                }
                Some(pending)
            }
            LoginTarget::Account(id) => {
                if id == DEFAULT_ACCOUNT_ID {
                    return Err(AccountError::DefaultImmutable);
                }
                let dir = self
                    .account_dir(runtime, id)
                    .ok_or_else(|| AccountError::NotFound(runtime.to_owned(), id.to_owned()))?;
                cfg.apply_env(&mut env, &dir)?;
                None
            }
        };
        Ok(LoginPlan {
            pending,
            env,
            args: cfg.login_args,
        })
    }

    /// Probes non-secret sign-in status through `runtime` (which delegates to `byok-worker`).
    pub async fn probe_status(
        &self,
        runtime: &dyn Runtime,
        account: Option<&str>,
        mut launch: Launch,
    ) -> Result<AccountStatus> {
        if let Some(id) = account {
            self.apply_probe_env(runtime.descriptor().id.as_str(), id, &mut launch)?;
        }
        Ok(runtime.account_status(launch).await?)
    }

    /// Probes non-secret account quota/usage through `runtime` (which delegates to `byok-worker`).
    pub async fn probe_usage(
        &self,
        runtime: &dyn Runtime,
        account: Option<&str>,
        mut launch: Launch,
    ) -> Result<AccountUsage> {
        let runtime_id = runtime.descriptor().id.as_str();
        if let Some(cfg) = self.configs.get(runtime_id)
            && !cfg.usage_probe
        {
            return Ok(AccountUsage::Unsupported {
                reason: "capability_unavailable".into(),
            });
        }
        if let Some(id) = account {
            self.apply_probe_env(runtime_id, id, &mut launch)?;
        }
        Ok(runtime.account_usage(launch).await?)
    }

    /// Probes non-secret usage and projects it into a normalized [`crate::pace::AccountCapacitySnapshot`]
    /// using only declarative [`crate::pace::PaceConfig`]. Missing config falls back to `Unknown`.
    pub async fn probe_capacity(
        &self,
        runtime: &dyn Runtime,
        account: Option<&str>,
        launch: Launch,
        pace_config: &crate::pace::PaceConfig,
        observed_at: u64,
    ) -> Result<crate::pace::AccountCapacitySnapshot> {
        let usage = self.probe_usage(runtime, account, launch).await?;
        let key = crate::pace::AccountKey::new(
            runtime.descriptor().id.as_str(),
            account.unwrap_or(DEFAULT_ACCOUNT_ID),
        );
        let cfg = pace_config.account(&key);
        Ok(crate::pace::AccountCapacitySnapshot::from_usage(
            key,
            &usage,
            cfg,
            observed_at,
        ))
    }

    /// Runs the runtime's login command when it can finish without reading a pasted code.
    pub async fn run_login(
        &self,
        runtime: &dyn Runtime,
        executable: &Path,
        target: LoginTarget,
        base_launch: Launch,
        deadline: Duration,
    ) -> Result<LoginOutcome> {
        self.login(runtime, executable, target, base_launch, deadline, None)
            .await
    }

    /// Publishes the validated challenge while the CLI runs and relays one pasted code to it.
    ///
    /// The deadline and cancellation apply while the login process runs. A successful exit
    /// proceeds to identity verification and updates the registry before reporting success.
    pub async fn run_login_interactive(
        &self,
        runtime: &dyn Runtime,
        executable: &Path,
        target: LoginTarget,
        base_launch: Launch,
        deadline: Duration,
        interaction: LoginInteraction,
    ) -> Result<LoginOutcome> {
        self.login(
            runtime,
            executable,
            target,
            base_launch,
            deadline,
            Some(interaction),
        )
        .await
    }

    async fn login(
        &self,
        runtime: &dyn Runtime,
        executable: &Path,
        target: LoginTarget,
        base_launch: Launch,
        deadline: Duration,
        interaction: Option<LoginInteraction>,
    ) -> Result<LoginOutcome> {
        let runtime_id = runtime.descriptor().id.as_str();
        let origins = &self.config(runtime_id)?.login_origins;
        let _slot = self.lock_login(runtime_id, &target)?;
        let LoginPlan {
            pending,
            env,
            args: login_args,
        } = self.prepare_login(runtime_id, &target, base_launch.env.clone())?;
        if let LoginTarget::Account(id) = &target {
            // The CLI can replace its credentials before the identity probe runs.
            self.update_account(runtime_id, id, |account| {
                account.verification_required = true
            })?;
        }
        let mut command = Command::new(executable);
        command
            .env_clear()
            .envs(&env)
            .args(&login_args)
            .stdin(if interaction.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let result = match run_bounded_login(command, deadline, origins, interaction).await {
            Ok((LoginExit::Exited(true), challenge)) => {
                self.verify_login(
                    runtime,
                    target,
                    base_launch,
                    env,
                    pending.as_ref(),
                    challenge,
                )
                .await
            }
            Ok((LoginExit::Exited(false), challenge)) => {
                let reason = if challenge.url.is_none() {
                    "no_link"
                } else {
                    "exited"
                };
                Ok(LoginOutcome::Failed { reason, challenge })
            }
            Ok((LoginExit::TimedOut, challenge)) => Ok(LoginOutcome::TimedOut { challenge }),
            Ok((LoginExit::Cancelled, challenge)) => Ok(LoginOutcome::Cancelled { challenge }),
            Err(error) => Err(error.into()),
        };
        if let Some(pending) = pending
            && !matches!(result, Ok(LoginOutcome::Registered(_)))
        {
            self.discard(runtime_id, &pending.id)?;
        }
        result
    }

    async fn verify_login(
        &self,
        runtime: &dyn Runtime,
        target: LoginTarget,
        base_launch: Launch,
        env: BTreeMap<OsString, OsString>,
        pending: Option<&PendingAccount>,
        challenge: SignInChallenge,
    ) -> Result<LoginOutcome> {
        let runtime_id = runtime.descriptor().id.as_str();
        let default_status = runtime.account_status(base_launch.clone()).await.ok();
        let default_identity = match &default_status {
            Some(AccountStatus::SignedIn { identity, .. }) => identity.as_ref(),
            _ => None,
        };
        match target {
            LoginTarget::Default => {
                let status = match default_status {
                    Some(status) => status,
                    None => runtime.account_status(base_launch).await?,
                };
                Ok(LoginOutcome::DefaultSignedIn(status))
            }
            LoginTarget::New => {
                let Some(pending) = pending else {
                    unreachable!("new login always allocates a pending directory");
                };
                let status = runtime
                    .account_status(Launch { env, ..base_launch })
                    .await?;
                let AccountStatus::SignedIn {
                    identity: Some(identity),
                    ..
                } = status
                else {
                    return Ok(LoginOutcome::Failed {
                        reason: "no_identity",
                        challenge,
                    });
                };
                match self.commit(pending, identity, None, default_identity) {
                    Ok(account) => Ok(LoginOutcome::Registered(account)),
                    Err(AccountError::Duplicate(_)) => Ok(LoginOutcome::Failed {
                        reason: "duplicate",
                        challenge,
                    }),
                    Err(AccountError::MissingIdentity) => Ok(LoginOutcome::Failed {
                        reason: "no_identity",
                        challenge,
                    }),
                    Err(error) => Err(error),
                }
            }
            LoginTarget::Account(id) => {
                let status = runtime
                    .account_status(Launch { env, ..base_launch })
                    .await?;
                let AccountStatus::SignedIn {
                    identity: Some(identity),
                    ..
                } = status
                else {
                    return Ok(LoginOutcome::Failed {
                        reason: "no_identity",
                        challenge,
                    });
                };
                match self.update_identity(runtime_id, &id, identity, default_identity) {
                    Ok(account) => Ok(LoginOutcome::Updated(account)),
                    Err(AccountError::Duplicate(_)) => Ok(LoginOutcome::Failed {
                        reason: "duplicate",
                        challenge,
                    }),
                    Err(AccountError::MissingIdentity) => Ok(LoginOutcome::Failed {
                        reason: "no_identity",
                        challenge,
                    }),
                    Err(error) => Err(error),
                }
            }
        }
    }

    fn lock_login(&self, runtime: &str, target: &LoginTarget) -> Result<LoginSlot<'_>> {
        let id = match target {
            LoginTarget::New => "new",
            LoginTarget::Default => DEFAULT_ACCOUNT_ID,
            LoginTarget::Account(id) => id,
        };
        let key = (runtime.to_owned(), id.to_owned());
        if !self.state().logins.insert(key.clone()) {
            return Err(AccountError::LoginBusy);
        }
        Ok(LoginSlot {
            accounts: self,
            key,
        })
    }

    fn apply_probe_env(&self, runtime: &str, id: &str, launch: &mut Launch) -> Result<()> {
        let cfg = self.config(runtime)?;
        let dir = self
            .account_dir(runtime, id)
            .ok_or_else(|| AccountError::NotFound(runtime.to_owned(), id.to_owned()))?;
        cfg.apply_env(&mut launch.env, &dir)?;
        Ok(())
    }

    fn update_account(
        &self,
        runtime: &str,
        id: &str,
        change: impl FnOnce(&mut ManagedAccount),
    ) -> Result<ManagedAccount> {
        let mut state = self.state();
        let mut next = state.accounts.clone();
        let Some(entry) = next
            .iter_mut()
            .find(|account| account.runtime == runtime && account.id == id)
        else {
            return Err(AccountError::NotFound(runtime.to_owned(), id.to_owned()));
        };
        change(entry);
        let updated = entry.clone();
        save_accounts(&state.directory, &next)?;
        state.accounts = next;
        Ok(updated)
    }

    fn home_path(&self, runtime: &str, id: &str) -> PathBuf {
        self.root_path.join(runtime).join(id).join(HOME_DIR)
    }
}

/// First 8 lowercase hex digits of `SHA-256(NFC(dir))`, matching Claude Code 2.1+ and ADR-0066 D2.
pub fn account_dir_hash_prefix(dir: &str) -> String {
    let normalized: String = dir.nfc().collect();
    let digest = Sha256::digest(normalized.as_bytes());
    let mut out = String::with_capacity(8);
    for byte in &digest[..4] {
        for digit in [byte >> 4, byte & 15] {
            out.push(char::from(b"0123456789abcdef"[usize::from(digit)]));
        }
    }
    out
}

/// Builds a keychain service name `<prefix><hash8>` from a declarative prefix and config dir.
pub fn keychain_service_for_dir(prefix: &str, dir: &str) -> String {
    format!("{prefix}{}", account_dir_hash_prefix(dir))
}

/// Accepts only plain `https://` URLs without userinfo whose origin is explicitly allowlisted.
pub fn sign_in_url(target: &str, origins: &[String]) -> Option<String> {
    let parsed = Url::parse(target).ok()?;
    if parsed.scheme() != "https" || !parsed.username().is_empty() || parsed.password().is_some() {
        return None;
    }
    let origin = parsed.origin().ascii_serialization();
    origins
        .iter()
        .any(|allowed| allowed == &origin)
        .then(|| parsed.to_string())
}

/// Extracts a validated sign-in URL, optional device code, and code-paste hint from bounded CLI output.
pub fn extract_sign_in_challenge(output: &str, origins: &[String]) -> SignInChallenge {
    parse_challenge(&strip_ansi(output), origins, true)
}

fn challenge_separator(ch: char) -> bool {
    ch.is_whitespace() || matches!(ch, '"' | '\'' | '<' | '>' | '`')
}

fn parse_challenge(clean: &str, origins: &[String], complete: bool) -> SignInChallenge {
    let tokens = if complete {
        clean
    } else {
        // A chunk can end midway through a link, right after an allowed origin.
        &clean[..clean.rfind(challenge_separator).unwrap_or(0)]
    };
    let mut challenge = SignInChallenge::default();
    for raw in tokens.split(challenge_separator) {
        let token = raw.trim_end_matches(['.', ',', ';', ':', ')', ']']);
        if challenge.url.is_none()
            && token.starts_with("https://")
            && let Some(valid) = sign_in_url(token, origins)
        {
            challenge.url = Some(valid);
        }
        if challenge.user_code.is_none() && is_user_code(token) {
            challenge.user_code = Some(token.to_owned());
        }
    }
    let lower = clean.to_ascii_lowercase();
    challenge.needs_code = lower.contains("paste code")
        || lower.contains("paste the code")
        || lower.contains("paste the auth code")
        || lower.contains("paste the authorization code")
        || lower.contains("enter code")
        || lower.contains("enter the code")
        || lower.contains("enter the auth code")
        || lower.contains("enter the authorization code");
    challenge
}

fn is_user_code(token: &str) -> bool {
    let Some((left, right)) = token.split_once('-') else {
        return false;
    };
    let part = |s: &str| {
        (4..=5).contains(&s.len())
            && s.bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    };
    part(left) && part(right)
}

fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            match chars.peek().copied() {
                Some('[') => {
                    chars.next();
                    for next in chars.by_ref() {
                        if ('@'..='~').contains(&next) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    chars.next();
                    let mut prev_esc = false;
                    for next in chars.by_ref() {
                        if next == '\x07' || (prev_esc && next == '\\') {
                            break;
                        }
                        prev_esc = next == '\x1b';
                    }
                }
                _ => {}
            }
            continue;
        }
        out.push(ch);
    }
    out
}

fn cleanup_keychain(cleaner: &KeychainCleaner, cfg: &AccountConfig, home: &Path) -> Result<()> {
    let Some(prefix) = &cfg.keychain_service_prefix else {
        return Ok(());
    };
    let mut spellings = BTreeSet::new();
    spellings.insert(home.to_path_buf());
    if let Ok(real) = fs::canonicalize(home) {
        spellings.insert(real);
    }
    for spelling in spellings {
        let text = spelling.to_str().ok_or(AccountError::InvalidPath)?;
        let suffix = account_dir_hash_prefix(text);
        cleaner(prefix, &suffix)?;
    }
    Ok(())
}

fn remove_account_dir(accounts_root: &Path, runtime: &str, id: &str) -> Result<()> {
    let path = accounts_root.join(runtime).join(id);
    match fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Reads both streams without letting a loud CLI block sign-in or fill device memory.
async fn read_login_output<R: tokio::io::AsyncRead + Unpin>(
    stream: Option<R>,
    origins: &[String],
    challenge: &watch::Sender<SignInChallenge>,
) -> io::Result<()> {
    let Some(mut stream) = stream else {
        return Ok(());
    };
    let mut output = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let count = stream.read(&mut chunk).await?;
        if output.len() < OUTPUT_MAX_BYTES {
            let room = OUTPUT_MAX_BYTES - output.len();
            output.extend_from_slice(&chunk[..count.min(room)]);
            let clean = strip_ansi(&String::from_utf8_lossy(&output));
            let parsed = parse_challenge(&clean, origins, count == 0);
            challenge.send_if_modified(|current| {
                let next = SignInChallenge {
                    url: current.url.clone().or(parsed.url),
                    user_code: current.user_code.clone().or(parsed.user_code),
                    needs_code: current.needs_code || parsed.needs_code,
                };
                if *current == next {
                    return false;
                }
                *current = next;
                true
            });
        }
        if count == 0 {
            return Ok(());
        }
    }
}

async fn send_login_code(
    code: &mut Option<oneshot::Receiver<String>>,
    stdin: &mut Option<ChildStdin>,
    challenge: &watch::Sender<SignInChallenge>,
) -> io::Result<()> {
    let Some(incoming) = code.as_mut() else {
        return std::future::pending().await;
    };
    let received = incoming.await;
    *code = None;
    let Some(mut input) = stdin.take() else {
        return Ok(());
    };
    let Ok(code) = received else {
        return Ok(());
    };
    if !challenge.borrow().needs_code {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "login is not asking for a code",
        ));
    }
    let code = code.trim();
    if code.is_empty() || code.len() > CODE_MAX_BYTES || code.chars().any(char::is_control) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid sign-in code",
        ));
    }
    let line = format!("{code}\n");
    match input.write_all(line.as_bytes()).await {
        Ok(()) => {}
        // A browser callback can finish sign-in before a pasted code arrives.
        Err(error) if error.kind() == io::ErrorKind::BrokenPipe => {}
        Err(error) => return Err(error),
    }
    Ok(())
}

enum LoginExit {
    Exited(bool),
    TimedOut,
    Cancelled,
}

async fn run_bounded_login(
    mut command: Command,
    deadline: Duration,
    origins: &[String],
    interaction: Option<LoginInteraction>,
) -> io::Result<(LoginExit, SignInChallenge)> {
    let (challenge, mut code, cancel) = if let Some(LoginInteraction {
        challenge,
        code,
        cancel,
    }) = interaction
    {
        challenge.send_replace(SignInChallenge::default());
        (challenge, Some(code), Some(cancel))
    } else {
        (watch::channel(SignInChallenge::default()).0, None, None)
    };
    let mut child = command.spawn()?;
    let mut stdin = child.stdin.take();
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let work = async {
        let wait = async {
            loop {
                tokio::select! {
                    status = child.wait() => return status,
                    result = send_login_code(&mut code, &mut stdin, &challenge) => result?,
                }
            }
        };
        let (status, (), ()) = tokio::try_join!(
            wait,
            read_login_output(stdout, origins, &challenge),
            read_login_output(stderr, origins, &challenge),
        )?;
        Ok::<_, io::Error>(LoginExit::Exited(status.success()))
    };
    let cancelled = async {
        if let Some(cancel) = cancel {
            let _ = cancel.await;
        } else {
            std::future::pending().await
        }
    };
    let outcome = tokio::select! {
        outcome = timeout(deadline, work) => outcome.unwrap_or(Ok(LoginExit::TimedOut)),
        () = cancelled => Ok(LoginExit::Cancelled),
    };
    if !matches!(outcome, Ok(LoginExit::Exited(_))) {
        child.kill().await?;
    }
    let challenge = challenge.borrow().clone();
    outcome.map(|exit| (exit, challenge))
}

fn load_accounts(directory: &Directory) -> Result<Vec<ManagedAccount>> {
    let mut file = match directory.open_file(Path::new(INDEX_FILE)) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut text = String::new();
    file.read_to_string(&mut text)?;
    let parsed: StoredFile =
        serde_json::from_str(&text).map_err(|_| AccountError::StoreInvalid("invalid JSON"))?;
    if parsed.version != FILE_VERSION {
        return Err(AccountError::StoreInvalid("unsupported version"));
    }
    let mut seen = BTreeSet::new();
    for account in &parsed.accounts {
        if !valid_runtime(&account.runtime) || !valid_uuid(&account.id) {
            return Err(AccountError::StoreInvalid("invalid account entry"));
        }
        if !seen.insert((account.runtime.clone(), account.id.clone())) {
            return Err(AccountError::StoreInvalid("duplicate account entry"));
        }
    }
    Ok(parsed.accounts)
}

fn save_accounts(directory: &Directory, accounts: &[ManagedAccount]) -> Result<()> {
    let stored = StoredFile {
        version: FILE_VERSION,
        accounts: accounts.to_vec(),
    };
    let mut bytes = serde_json::to_vec_pretty(&stored)
        .map_err(|_| AccountError::StoreInvalid("cannot encode accounts"))?;
    bytes.push(b'\n');
    let previous = match directory.open_file(Path::new(INDEX_FILE)) {
        Ok(file) => Some(FileVersion::of(&file)?),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    directory
        .replace_file(Path::new(INDEX_FILE), &bytes, previous)
        .map_err(|error| match error {
            ReplaceError::Changed => io::Error::other("accounts file changed concurrently"),
            ReplaceError::Io(error) => error,
        })?;
    Ok(())
}

fn valid_runtime(runtime: &str) -> bool {
    let mut bytes = runtime.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    first.is_ascii_lowercase()
        && runtime.len() <= 64
        && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn valid_uuid(id: &str) -> bool {
    id.len() == 36 && Uuid::parse_str(id).is_ok_and(|parsed| parsed.hyphenated().to_string() == id)
}

fn sanitize_label(label: &str) -> String {
    label.trim().chars().take(ACCOUNT_LABEL_MAX).collect()
}

fn now_rfc3339() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    byok_wire::v9::date_time(millis)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use byok_kernel::Executor;
    use byok_runtime::{Found, Session};
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn multi_descriptor(id: &str, env_var: &str, keychain_prefix: Option<&str>) -> Descriptor {
        Descriptor {
            id: Executor::new(id).unwrap(),
            subscription: true,
            accounts: Some(AccountConfig {
                config_dir_env: env_var.into(),
                keychain_service_prefix: keychain_prefix.map(Into::into),
                login_args: vec!["login".into()],
                login_origins: vec!["https://auth.example".into()],
                usage_probe: true,
            }),
            ..byok_runtime::testing::ScriptedRuntime::plain()
                .descriptor()
                .clone()
        }
    }

    fn identity(email: &str, org: Option<&str>) -> AccountIdentity {
        AccountIdentity {
            email: Some(email.into()),
            organization: org.map(Into::into),
            organization_name: None,
            plan: Some("max".into()),
        }
    }

    fn base_launch(dir: &Path) -> Launch {
        Launch {
            cwd: dir.to_path_buf(),
            scratch: dir.to_path_buf(),
            state: dir.to_path_buf(),
            env: BTreeMap::new(),
            executable: None,
            model: None,
            effort: None,
            temperature: None,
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

    #[derive(Clone)]
    struct StubRuntime {
        descriptor: Descriptor,
        seen_envs: Arc<Mutex<Vec<Option<String>>>>,
        status_by_dir: Arc<BTreeMap<String, AccountStatus>>,
        usage_calls: Arc<AtomicUsize>,
        managed_status_error: Option<OpenError>,
    }

    #[async_trait]
    impl Runtime for StubRuntime {
        fn descriptor(&self) -> &Descriptor {
            &self.descriptor
        }

        async fn probe(&self, launch: Launch) -> std::result::Result<Found, OpenError> {
            Ok(Found {
                executable: launch.executable.unwrap_or_else(|| "/stub".into()),
                version: None,
            })
        }

        async fn start(&self, _launch: Launch) -> std::result::Result<Session, OpenError> {
            unreachable!()
        }

        async fn account_status(
            &self,
            launch: Launch,
        ) -> std::result::Result<AccountStatus, OpenError> {
            let var = self
                .descriptor
                .accounts
                .as_ref()
                .map(|cfg| cfg.config_dir_env.as_str())
                .unwrap_or("");
            let value = launch
                .env
                .get(std::ffi::OsStr::new(var))
                .and_then(|v| v.to_str())
                .map(str::to_owned);
            self.seen_envs.lock().unwrap().push(value.clone());
            if let (Some(_), Some(error)) = (&value, &self.managed_status_error) {
                return Err(error.clone());
            }
            let key = value.unwrap_or_else(|| DEFAULT_ACCOUNT_ID.into());
            let fallback = self
                .status_by_dir
                .get("*")
                .cloned()
                .unwrap_or(AccountStatus::SignedOut { reason: None });
            Ok(self.status_by_dir.get(&key).cloned().unwrap_or(fallback))
        }

        async fn account_usage(
            &self,
            launch: Launch,
        ) -> std::result::Result<AccountUsage, OpenError> {
            self.usage_calls.fetch_add(1, Ordering::SeqCst);
            let var = self
                .descriptor
                .accounts
                .as_ref()
                .map(|cfg| cfg.config_dir_env.as_str())
                .unwrap_or("");
            let value = launch
                .env
                .get(std::ffi::OsStr::new(var))
                .and_then(|v| v.to_str())
                .map(str::to_owned);
            self.seen_envs.lock().unwrap().push(value);
            Ok(AccountUsage::Available {
                plan: Some("max".into()),
                email: None,
                display_name: None,
                rate_limited: false,
                windows: Vec::new(),
                credits: None,
            })
        }
    }

    #[test]
    fn account_crud_isolation_persistence_and_keychain_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let root_path = dir.path().canonicalize().unwrap().join("root");
        let root = DeviceRoot::open(&root_path).unwrap();
        let alpha = multi_descriptor("alpha", "ALPHA_CONFIG_DIR", Some("Alpha-creds-"));
        let beta = multi_descriptor("beta", "BETA_HOME", None);
        let cleaned = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let cleaner: KeychainCleaner = {
            let cleaned = cleaned.clone();
            Arc::new(move |prefix, suffix| {
                cleaned.lock().unwrap().push((prefix.into(), suffix.into()));
                Ok(1)
            })
        };
        let accounts =
            Accounts::open_with_cleaner(&root, &[alpha.clone(), beta.clone()], cleaner.clone())
                .unwrap();

        assert_eq!(accounts.list("alpha"), vec![AccountEntry::Default]);
        assert!(matches!(
            accounts.delete("alpha", DEFAULT_ACCOUNT_ID),
            Err(AccountError::DefaultImmutable)
        ));

        let p1 = accounts.allocate("alpha").unwrap();
        let p2 = accounts.allocate("alpha").unwrap();
        assert_ne!(p1.config_dir, p2.config_dir);
        assert!(p1.config_dir.is_dir());
        assert!(p2.config_dir.is_dir());

        // Write sentinel credentials into each isolated directory; never cross-visible.
        fs::write(p1.config_dir.join("cred.marker"), "acct-1").unwrap();
        fs::write(p2.config_dir.join("cred.marker"), "acct-2").unwrap();
        assert_eq!(
            fs::read_to_string(p1.config_dir.join("cred.marker")).unwrap(),
            "acct-1"
        );
        assert_eq!(
            fs::read_to_string(p2.config_dir.join("cred.marker")).unwrap(),
            "acct-2"
        );

        let a1 = accounts
            .commit(
                &p1,
                identity("one@example.com", Some("org-1")),
                Some("  Work  "),
                None,
            )
            .unwrap();
        assert_eq!(a1.label, "Work");
        assert!(!a1.paused);

        // Duplicate email+org is rejected (case-insensitive email).
        assert!(matches!(
            accounts.commit(&p2, identity("ONE@example.com", Some("org-1")), None, None),
            Err(AccountError::Duplicate(_))
        ));
        // Same email with a different org is allowed.
        let a2 = accounts
            .commit(&p2, identity("one@example.com", Some("org-2")), None, None)
            .unwrap();

        // Registry does not persist token markers.
        let raw_json = fs::read_to_string(root.path().join("accounts/accounts.json")).unwrap();
        assert!(!raw_json.contains("acct-1"));
        assert!(!raw_json.contains("acct-2"));

        // Rename, pause, resume, and verify persistence across reopen.
        let renamed = accounts
            .rename("alpha", &a1.id, &"x".repeat(ACCOUNT_LABEL_MAX + 10))
            .unwrap();
        assert_eq!(renamed.label.chars().count(), ACCOUNT_LABEL_MAX);
        assert!(accounts.set_paused("alpha", &a1.id, true).unwrap().paused);
        assert_eq!(
            accounts.resolve_for_launch("alpha", &a1.id),
            Err(AccountLookupError::Paused)
        );
        assert!(!accounts.set_paused("alpha", &a1.id, false).unwrap().paused);
        assert_eq!(
            accounts.resolve_for_launch("alpha", &a1.id),
            Ok(p1.config_dir.clone())
        );

        // Wrong runtime cannot resolve another runtime's account ID.
        assert_eq!(
            accounts.resolve_for_launch("beta", &a1.id),
            Err(AccountLookupError::NotFound)
        );

        let reopened = Accounts::open_with_cleaner(&root, &[alpha, beta], cleaner).unwrap();
        assert_eq!(reopened.list("alpha").len(), 3);

        // Windows canonicalization adds a verbatim prefix. Expect exactly one cleanup
        // for each distinct spelling, including the original directory used at launch.
        let canonical = p1.config_dir.canonicalize().unwrap();
        let expected = BTreeSet::from([&p1.config_dir, &canonical])
            .into_iter()
            .map(|path| {
                (
                    "Alpha-creds-".to_owned(),
                    account_dir_hash_prefix(path.to_str().unwrap()),
                )
            })
            .collect::<Vec<_>>();
        reopened.delete("alpha", &a1.id).unwrap();
        assert!(!p1.config_dir.exists());
        assert!(p2.config_dir.exists());
        assert_eq!(*cleaned.lock().unwrap(), expected);
        assert_eq!(
            reopened.resolve_for_launch("alpha", &a1.id),
            Err(AccountLookupError::NotFound)
        );
        // Deleting a runtime without keychain prefix still removes directory without keychain call.
        let pb = reopened.allocate("beta").unwrap();
        reopened
            .commit(&pb, identity("b@example.com", None), None, None)
            .unwrap();
        reopened.delete("beta", &pb.id).unwrap();
        assert!(!pb.config_dir.exists());
        assert_eq!(*cleaned.lock().unwrap(), expected);
        assert!(reopened.get("alpha", &a2.id).is_some());
    }

    #[test]
    fn corrupt_account_store_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let root_path = dir.path().canonicalize().unwrap().join("root");
        let root = DeviceRoot::open(&root_path).unwrap();
        fs::create_dir_all(root.path().join("accounts")).unwrap();
        fs::write(root.path().join("accounts/accounts.json"), "{bad json").unwrap();
        assert!(matches!(
            Accounts::open(&root, &[]),
            Err(AccountError::StoreInvalid(_))
        ));
        fs::write(
            root.path().join("accounts/accounts.json"),
            r#"{"version":99,"accounts":[]}"#,
        )
        .unwrap();
        assert!(matches!(
            Accounts::open(&root, &[]),
            Err(AccountError::StoreInvalid(_))
        ));
    }

    #[test]
    fn sign_in_challenge_validates_https_origin_and_strips_ansi() {
        let origins = vec!["https://auth.example".into()];
        assert_eq!(sign_in_url("http://auth.example/login", &origins), None);
        assert_eq!(
            sign_in_url("https://user:pass@auth.example/login", &origins),
            None
        );
        assert_eq!(sign_in_url("https://evil.example/login", &origins), None);
        let output = "\x1b[32mOpen https://auth.example/device?x=1 and enter code ABCD-1234. Paste the authorization code:\x1b[0m";
        let challenge = extract_sign_in_challenge(output, &origins);
        assert_eq!(
            challenge.url.as_deref(),
            Some("https://auth.example/device?x=1")
        );
        assert_eq!(challenge.user_code.as_deref(), Some("ABCD-1234"));
        assert!(challenge.needs_code);
    }

    #[tokio::test]
    async fn probes_route_isolated_env_per_account_without_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let root_path = dir.path().canonicalize().unwrap().join("root");
        let root = DeviceRoot::open(&root_path).unwrap();
        let desc = multi_descriptor("alpha", "ALPHA_CONFIG_DIR", None);
        let accounts = Accounts::open(&root, std::slice::from_ref(&desc)).unwrap();
        let pending = accounts.allocate("alpha").unwrap();
        let account = accounts
            .commit(&pending, identity("a@example.com", None), None, None)
            .unwrap();
        let seen_envs = Arc::new(Mutex::new(Vec::new()));
        let mut status_by_dir = BTreeMap::new();
        status_by_dir.insert(
            pending.config_dir.to_str().unwrap().to_owned(),
            AccountStatus::SignedIn {
                subscription: true,
                identity: Some(identity("a@example.com", None)),
            },
        );
        let runtime = StubRuntime {
            descriptor: desc,
            seen_envs: seen_envs.clone(),
            status_by_dir: Arc::new(status_by_dir),
            usage_calls: Arc::new(AtomicUsize::new(0)),
            managed_status_error: None,
        };

        let default_status = accounts
            .probe_status(&runtime, None, base_launch(dir.path()))
            .await
            .unwrap();
        assert_eq!(default_status, AccountStatus::SignedOut { reason: None });
        let managed_status = accounts
            .probe_status(&runtime, Some(&account.id), base_launch(dir.path()))
            .await
            .unwrap();
        assert!(matches!(
            managed_status,
            AccountStatus::SignedIn {
                subscription: true,
                ..
            }
        ));
        let usage = accounts
            .probe_usage(&runtime, Some(&account.id), base_launch(dir.path()))
            .await
            .unwrap();
        assert!(matches!(usage, AccountUsage::Available { .. }));
        assert_eq!(
            *seen_envs.lock().unwrap(),
            vec![
                None,
                Some(pending.config_dir.to_str().unwrap().to_owned()),
                Some(pending.config_dir.to_str().unwrap().to_owned()),
            ]
        );
        // Unknown account fails closed before invoking the runtime.
        assert!(matches!(
            accounts
                .probe_status(
                    &runtime,
                    Some("00000000-0000-4000-8000-000000000099"),
                    base_launch(dir.path())
                )
                .await,
            Err(AccountError::NotFound(_, _))
        ));
        assert_eq!(seen_envs.lock().unwrap().len(), 3);
    }

    #[test]
    fn keychain_hash_prefix_matches_nfc_sha256_eight_hex() {
        let composed = "/tmp/\u{00e9}";
        let decomposed = "/tmp/e\u{0301}";
        assert_eq!(
            account_dir_hash_prefix(composed),
            account_dir_hash_prefix(decomposed)
        );
        assert_eq!(
            keychain_service_for_dir("Claude Code-credentials-", composed),
            format!(
                "Claude Code-credentials-{}",
                account_dir_hash_prefix(composed)
            )
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn relogin_keeps_an_existing_account_when_identity_probe_times_out() {
        use byok_runtime::{Unavailable, UnavailableCause};
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let root = DeviceRoot::open(&dir.path().canonicalize().unwrap().join("root")).unwrap();
        let desc = multi_descriptor("alpha", "ALPHA_CONFIG_DIR", Some("Alpha-creds-"));
        let cleaned = Arc::new(AtomicUsize::new(0));
        let cleaner: KeychainCleaner = {
            let cleaned = cleaned.clone();
            Arc::new(move |_, _| {
                cleaned.fetch_add(1, Ordering::SeqCst);
                Ok(1)
            })
        };
        let accounts =
            Accounts::open_with_cleaner(&root, std::slice::from_ref(&desc), cleaner).unwrap();
        let pending = accounts.allocate("alpha").unwrap();
        let account = accounts
            .commit(
                &pending,
                identity("test@example.com", None),
                Some("work"),
                None,
            )
            .unwrap();
        let login = dir.path().join("login");
        fs::write(&login, "#!/bin/sh\nexit 0\n").unwrap();
        fs::set_permissions(&login, fs::Permissions::from_mode(0o700)).unwrap();
        let error = OpenError::Unavailable(Unavailable {
            cause: UnavailableCause::TimedOut,
            reason: "identity probe timed out".into(),
        });
        let runtime = StubRuntime {
            descriptor: desc.clone(),
            seen_envs: Arc::new(Mutex::new(Vec::new())),
            status_by_dir: Arc::new(BTreeMap::new()),
            usage_calls: Arc::new(AtomicUsize::new(0)),
            managed_status_error: Some(error.clone()),
        };

        let result = accounts
            .run_login(
                &runtime,
                &login,
                LoginTarget::Account(account.id.clone()),
                base_launch(dir.path()),
                Duration::from_secs(5),
            )
            .await;
        drop(accounts);

        let accounts = Accounts::open(&root, &[desc]).unwrap();
        let kept = accounts
            .get("alpha", &account.id)
            .expect("delete requires an explicit request");
        assert_eq!(
            kept,
            ManagedAccount {
                verification_required: true,
                ..account.clone()
            }
        );
        assert_eq!(
            accounts.resolve_for_launch("alpha", &account.id),
            Err(AccountLookupError::VerificationRequired)
        );
        assert!(pending.config_dir.is_dir());
        assert_eq!(cleaned.load(Ordering::SeqCst), 0);
        assert!(
            matches!(&result, Err(AccountError::Runtime(actual)) if actual == &error),
            "{result:?}"
        );

        let runtime = successful_managed_probe(runtime.descriptor.clone());
        for paused in [false, true] {
            accounts.set_paused("alpha", &account.id, paused).unwrap();
            let outcome = accounts
                .run_login(
                    &runtime,
                    &login,
                    LoginTarget::Account(account.id.clone()),
                    base_launch(dir.path()),
                    Duration::from_secs(5),
                )
                .await
                .unwrap();
            let LoginOutcome::Updated(verified) = outcome else {
                panic!("sign-in failed")
            };
            assert!(!verified.verification_required);
            assert_eq!(verified.paused, paused);
            assert_eq!(
                accounts.resolve_for_launch("alpha", &account.id).is_ok(),
                !paused
            );
        }
    }

    #[cfg(unix)]
    fn fake_login(dir: &Path, script: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;

        let login = dir.join("login");
        fs::write(&login, script).unwrap();
        fs::set_permissions(&login, fs::Permissions::from_mode(0o700)).unwrap();
        login
    }

    #[cfg(unix)]
    fn successful_managed_probe(descriptor: Descriptor) -> StubRuntime {
        StubRuntime {
            descriptor,
            seen_envs: Arc::new(Mutex::new(Vec::new())),
            status_by_dir: Arc::new(BTreeMap::from([
                (
                    "*".into(),
                    AccountStatus::SignedIn {
                        subscription: true,
                        identity: Some(identity("test@example.com", None)),
                    },
                ),
                (
                    DEFAULT_ACCOUNT_ID.into(),
                    AccountStatus::SignedOut { reason: None },
                ),
            ])),
            usage_calls: Arc::new(AtomicUsize::new(0)),
            managed_status_error: None,
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_sign_in_shows_challenge_and_relays_a_code_before_exit() {
        let dir = tempfile::tempdir().unwrap();
        let root = DeviceRoot::open(&dir.path().canonicalize().unwrap().join("root")).unwrap();
        let desc = multi_descriptor("alpha", "ALPHA_CONFIG_DIR", None);
        let accounts = Accounts::open(&root, std::slice::from_ref(&desc)).unwrap();
        let runtime = successful_managed_probe(desc);
        let login = fake_login(
            dir.path(),
            r#"#!/bin/sh
printf 'See https://invalid.example/fake\n'
printf 'Open https://auth.example/sign-in ABCD-1234\n' >&2
printf 'Paste the authorization code:'
IFS= read -r code && [ "$code" = 'browser-result' ]
"#,
        );
        let (challenge, mut observed) = watch::channel(SignInChallenge::default());
        let (reply, code) = oneshot::channel();
        let (_stop, cancel) = oneshot::channel();
        let waiting = async {
            let prompt = observed
                .wait_for(|challenge| challenge.needs_code && challenge.url.is_some())
                .await
                .unwrap()
                .clone();
            assert_eq!(prompt.url.as_deref(), Some("https://auth.example/sign-in"));
            assert_eq!(prompt.user_code.as_deref(), Some("ABCD-1234"));
            assert!(accounts.list_managed(Some("alpha")).is_empty());
            reply.send("browser-result".into()).unwrap();
        };
        let (outcome, ()) = tokio::join!(
            accounts.run_login_interactive(
                &runtime,
                &login,
                LoginTarget::New,
                base_launch(dir.path()),
                Duration::from_secs(5),
                LoginInteraction {
                    challenge,
                    code,
                    cancel
                },
            ),
            waiting,
        );
        let LoginOutcome::Registered(account) = outcome.unwrap() else {
            panic!("sign-in failed")
        };
        assert!(accounts.resolve_for_launch("alpha", &account.id).is_ok());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancelling_or_timing_out_a_live_sign_in_cleans_up_only_the_new_directory() {
        let dir = tempfile::tempdir().unwrap();
        let root = DeviceRoot::open(&dir.path().canonicalize().unwrap().join("root")).unwrap();
        let desc = multi_descriptor("alpha", "ALPHA_CONFIG_DIR", None);
        let accounts = Accounts::open(&root, std::slice::from_ref(&desc)).unwrap();
        let old = accounts.allocate("alpha").unwrap();
        accounts
            .commit(&old, identity("previous@example.com", None), None, None)
            .unwrap();
        let runtime = successful_managed_probe(desc);
        let login = fake_login(
            dir.path(),
            "#!/bin/sh\nprintf 'Visit https://auth.example/sign-in\\n'\nIFS= read -r code\n",
        );
        for should_cancel in [true, false] {
            let (challenge, mut observed) = watch::channel(SignInChallenge::default());
            let (_reply, code) = oneshot::channel();
            let (stop, cancel) = oneshot::channel();
            let (outcome, _keep_cancel_open) = tokio::join!(
                accounts.run_login_interactive(
                    &runtime,
                    &login,
                    LoginTarget::New,
                    base_launch(dir.path()),
                    if should_cancel {
                        Duration::from_secs(5)
                    } else {
                        Duration::from_millis(250)
                    },
                    LoginInteraction {
                        challenge,
                        code,
                        cancel
                    },
                ),
                async {
                    if should_cancel {
                        observed
                            .wait_for(|challenge| challenge.url.is_some())
                            .await
                            .unwrap();
                        stop.send(()).unwrap();
                        None
                    } else {
                        Some(stop)
                    }
                },
            );
            match (should_cancel, outcome.unwrap()) {
                (true, LoginOutcome::Cancelled { challenge }) => {
                    assert_eq!(
                        challenge.url.as_deref(),
                        Some("https://auth.example/sign-in")
                    );
                }
                (false, LoginOutcome::TimedOut { .. }) => {}
                unexpected => panic!("unexpected sign-in outcome: {unexpected:?}"),
            }
            let account_dirs: Vec<_> = fs::read_dir(root.path().join("accounts/alpha"))
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            assert_eq!(account_dirs, vec![OsString::from(&old.id)]);
            assert!(old.config_dir.is_dir());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_login_cleans_up_duplicate_and_failed_attempts() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let root_path = dir.path().canonicalize().unwrap().join("root");
        let root = DeviceRoot::open(&root_path).unwrap();
        let desc = multi_descriptor("alpha", "ALPHA_CONFIG_DIR", Some("Alpha-creds-"));
        let cleaned = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let cleaner: KeychainCleaner = {
            let cleaned = cleaned.clone();
            Arc::new(move |prefix, suffix| {
                cleaned.lock().unwrap().push((prefix.into(), suffix.into()));
                Ok(1)
            })
        };
        let accounts =
            Accounts::open_with_cleaner(&root, std::slice::from_ref(&desc), cleaner).unwrap();

        let ok_script = dir.path().join("login-ok");
        fs::write(
            &ok_script,
            "#!/bin/sh\necho 'https://auth.example/ok'\nexit 0\n",
        )
        .unwrap();
        let mut perms = fs::metadata(&ok_script).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&ok_script, perms).unwrap();

        let fail_script = dir.path().join("login-fail");
        fs::write(&fail_script, "#!/bin/sh\nexit 1\n").unwrap();
        let mut perms = fs::metadata(&fail_script).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&fail_script, perms).unwrap();

        let mut status_by_dir = BTreeMap::new();
        status_by_dir.insert(
            DEFAULT_ACCOUNT_ID.into(),
            AccountStatus::SignedIn {
                subscription: true,
                identity: Some(identity("dup@example.com", Some("org-1"))),
            },
        );
        status_by_dir.insert(
            "*".into(),
            AccountStatus::SignedIn {
                subscription: true,
                identity: Some(identity("DUP@example.com", Some("org-1"))),
            },
        );
        let runtime = StubRuntime {
            descriptor: desc,
            seen_envs: Arc::new(Mutex::new(Vec::new())),
            status_by_dir: Arc::new(status_by_dir),
            usage_calls: Arc::new(AtomicUsize::new(0)),
            managed_status_error: None,
        };

        let failed = accounts
            .run_login(
                &runtime,
                &fail_script,
                LoginTarget::New,
                base_launch(dir.path()),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert!(
            matches!(
                failed,
                LoginOutcome::Failed {
                    reason: "no_link",
                    ..
                }
            ),
            "{failed:?}"
        );
        assert!(accounts.list_managed(Some("alpha")).is_empty());
        assert_eq!(cleaned.lock().unwrap().len(), 1);

        let dup = accounts
            .run_login(
                &runtime,
                &ok_script,
                LoginTarget::New,
                base_launch(dir.path()),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert!(matches!(
            dup,
            LoginOutcome::Failed {
                reason: "duplicate",
                challenge: SignInChallenge { url: Some(ref u), .. },
            } if u == "https://auth.example/ok"
        ));
        assert!(accounts.list_managed(Some("alpha")).is_empty());
        assert_eq!(cleaned.lock().unwrap().len(), 2);
        let alpha_dir = root.path().join("accounts/alpha");
        let leftovers: Vec<_> = fs::read_dir(&alpha_dir)
            .map(|rd| rd.collect::<std::result::Result<Vec<_>, _>>().unwrap())
            .unwrap_or_default();
        assert!(leftovers.is_empty(), "leftover dirs: {leftovers:?}");
    }
}
