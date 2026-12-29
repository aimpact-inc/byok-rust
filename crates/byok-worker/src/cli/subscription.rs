//! Whether an agent uses a subscription of its user, and its non-secret account status/usage.
//!
//! `oar` can tell who is signed in, but not that a key or another service of the configuration goes
//! first. None of these paths ever read, return, or copy raw OAuth token bytes.

use super::app_server;
use byok_runtime::{
    AccountCredits, AccountIdentity, AccountStatus, AccountUsage, AccountUsageScope,
    AccountUsageWindow, Launch, OpenError,
};
use oar::Installation;
use oar::QueryOptions;
use oar::account::{
    AccountUsageReadOptions, AccountUsageReauthReason, AccountUsageSnapshot,
    AccountUsageUnavailableReason, AccountUsageUnsupportedReason, AccountUsageWindowScope,
};
use serde_json::{Value, json};
use std::io;
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;

/// Where the agent tells what it uses.
#[derive(Clone, Copy, Debug)]
pub(super) enum Account {
    /// `account/read` of the app server of Codex.
    AppServer,
    /// `auth status` of Claude Code.
    AuthStatus,
}

impl Account {
    /// An error when the agent does not say. Codex asks its service, so that happens without a network
    /// too.
    pub(super) async fn is_subscription(self, question: Command) -> io::Result<bool> {
        Ok(match self.status(question).await? {
            AccountStatus::SignedIn { subscription, .. } => subscription,
            AccountStatus::SignedOut { .. } | AccountStatus::Unknown { .. } => false,
        })
    }

    /// Reads the non-secret sign-in state and identity using the isolated environment on `question`.
    pub(super) async fn status(self, question: Command) -> io::Result<AccountStatus> {
        match self {
            Self::AppServer => app_server_status(question).await,
            Self::AuthStatus => auth_status(question).await,
        }
    }

    /// Reads the non-secret quota snapshot through `oar` using `launch.env` verbatim.
    pub(super) async fn usage(
        self,
        runtime_id: &str,
        installation: &Installation,
        launch: &Launch,
        timeout: Duration,
    ) -> Result<AccountUsage, OpenError> {
        let runtime =
            oar::runtime(runtime_id).map_err(|error| OpenError::Failed(error.to_string()))?;
        let options = AccountUsageReadOptions {
            query: query_options(launch, timeout),
            limit_reset_details: false,
        };
        let snapshot = runtime
            .account_usage(installation, &options)
            .await
            .map_err(|error| OpenError::Failed(error.to_string()))?;
        Ok(map_usage(snapshot))
    }
}

/// A login signal alone never enables subscription-only routing.
pub(super) async fn login_status(
    id: &str,
    installation: &Installation,
    launch: &Launch,
    timeout: Duration,
) -> Result<AccountStatus, OpenError> {
    use oar::account::AuthStatus;
    let runtime = oar::runtime(id).map_err(super::failed)?;
    let query = query_options(launch, timeout);
    let status = runtime
        .auth_status(installation, &query)
        .await
        .map_err(super::failed)?;
    Ok(match status {
        AuthStatus::LoggedIn { .. } => AccountStatus::SignedIn {
            subscription: false,
            identity: None,
        },
        AuthStatus::LoggedOut { .. } => AccountStatus::SignedOut { reason: None },
        AuthStatus::Unknown { .. } => AccountStatus::Unknown { reason: None },
    })
}

pub(super) fn query_options(launch: &Launch, timeout: Duration) -> QueryOptions {
    let mut query = QueryOptions::new(&launch.cwd).timeout(timeout);
    for (name, value) in &launch.env {
        if let (Some(name), Some(value)) = (name.to_str(), value.to_str()) {
            query.env.insert(name.to_owned(), Some(value.to_owned()));
        }
    }
    query
}

fn trimmed(value: &Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

fn identity_or_none(
    email: Option<String>,
    organization: Option<String>,
    organization_name: Option<String>,
    plan: Option<String>,
) -> Option<AccountIdentity> {
    if email.is_none() && organization.is_none() && organization_name.is_none() && plan.is_none() {
        return None;
    }
    Some(AccountIdentity {
        email,
        organization,
        organization_name,
        plan,
    })
}

async fn auth_status(mut command: Command) -> io::Result<AccountStatus> {
    command.args(["auth", "status", "--json"]);
    let output = command.stdin(Stdio::null()).output().await?;
    parse_auth_status(&output.stdout)
}

fn parse_auth_status(stdout: &[u8]) -> io::Result<AccountStatus> {
    let status: Value = serde_json::from_slice(stdout)?;
    let Some(is_signed_in) = status["loggedIn"].as_bool() else {
        return Err(silent());
    };
    if !is_signed_in {
        return Ok(AccountStatus::SignedOut {
            reason: Some("not_authenticated".into()),
        });
    }
    let absent_or = |name: &str, value: &str| status[name].is_null() || status[name] == value;
    let subscription = status["authMethod"] == "claude.ai"
        && absent_or("apiProvider", "firstParty")
        && absent_or("apiKeySource", "");
    let identity = identity_or_none(
        trimmed(&status, "email"),
        trimmed(&status, "orgId"),
        trimmed(&status, "orgName"),
        trimmed(&status, "subscriptionType"),
    );
    Ok(AccountStatus::SignedIn {
        subscription,
        identity,
    })
}

async fn app_server_status(command: Command) -> io::Result<AccountStatus> {
    let reply = app_server::ask(command, "account/read", json!({})).await?;
    let account = &reply["account"];
    let Some(kind) = account["type"].as_str() else {
        return Ok(AccountStatus::SignedOut {
            reason: Some("not_authenticated".into()),
        });
    };
    let subscription = kind == "chatgpt" && reply["requiresOpenaiAuth"] != false;
    let identity = identity_or_none(
        trimmed(account, "email"),
        trimmed(account, "accountId").or_else(|| trimmed(account, "id")),
        None,
        trimmed(account, "planType"),
    );
    Ok(AccountStatus::SignedIn {
        subscription,
        identity,
    })
}

fn map_usage(snapshot: AccountUsageSnapshot) -> AccountUsage {
    match snapshot {
        AccountUsageSnapshot::Available(usage) => AccountUsage::Available {
            plan: usage.plan,
            email: usage.email,
            display_name: usage.display_name,
            rate_limited: usage.rate_limited,
            windows: usage
                .windows
                .into_iter()
                .map(|window| AccountUsageWindow {
                    label: window.label,
                    used_ratio: window.used_ratio,
                    resets_at: window.resets_at.and_then(|instant| {
                        serde_json::to_value(instant)
                            .ok()
                            .and_then(|value| value.as_str().map(str::to_owned))
                    }),
                    id: window.id,
                    duration_ms: window.duration_ms,
                    scope: window.scope.map(|scope| match scope {
                        AccountUsageWindowScope::Account => AccountUsageScope::Account,
                        AccountUsageWindowScope::Model { name } => {
                            AccountUsageScope::Model { name }
                        }
                        AccountUsageWindowScope::Models { name } => {
                            AccountUsageScope::Models { name }
                        }
                    }),
                })
                .collect(),
            credits: usage.credits.map(|credits| AccountCredits {
                available: credits.available,
                unlimited: credits.unlimited,
                balance: credits.balance,
            }),
        },
        AccountUsageSnapshot::ReauthRequired { reason, .. } => AccountUsage::ReauthRequired {
            reason: reason.map(|reason| match reason {
                AccountUsageReauthReason::NotAuthenticated => "not_authenticated".into(),
                AccountUsageReauthReason::CredentialsMissing => "credentials_missing".into(),
                AccountUsageReauthReason::ScopeMissing => "scope_missing".into(),
                AccountUsageReauthReason::CredentialsRejected => "credentials_rejected".into(),
            }),
        },
        AccountUsageSnapshot::Unavailable { reason, .. } => AccountUsage::Unavailable {
            reason: match reason {
                AccountUsageUnavailableReason::AccessTokenExpired => "access_token_expired".into(),
            },
        },
        AccountUsageSnapshot::Unsupported { reason, .. } => AccountUsage::Unsupported {
            reason: match reason {
                Some(AccountUsageUnsupportedReason::VersionUnsupported) => "version_unsupported",
                Some(AccountUsageUnsupportedReason::CapabilityUnavailable) => {
                    "capability_unavailable"
                }
                Some(AccountUsageUnsupportedReason::UnsupportedInstallation) => {
                    "unsupported_installation"
                }
                Some(AccountUsageUnsupportedReason::UnsupportedAuthMode) => "unsupported_auth_mode",
                Some(AccountUsageUnsupportedReason::UnsupportedAuthStorage) => {
                    "unsupported_auth_storage"
                }
                Some(AccountUsageUnsupportedReason::AuthConfigurationUnavailable) => {
                    "auth_configuration_unavailable"
                }
                Some(AccountUsageUnsupportedReason::EndpointUnavailable) => "endpoint_unavailable",
                Some(AccountUsageUnsupportedReason::QuotaUnavailable) => "quota_unavailable",
                None => "unsupported",
            }
            .into(),
        },
    }
}

fn silent() -> io::Error {
    io::Error::other("it did not tell its account")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn test_launch(
        dir: &std::path::Path,
        env: BTreeMap<std::ffi::OsString, std::ffi::OsString>,
    ) -> Launch {
        Launch {
            cwd: dir.to_path_buf(),
            scratch: dir.to_path_buf(),
            state: dir.to_path_buf(),
            env,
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

    const STATUS: &str = r#"{"loggedIn":true,"authMethod":"claude.ai","apiProvider":"firstParty","email":"a@example.com","orgId":"org-1","orgName":"Acme","subscriptionType":"max","accessToken":"secret-never-copy"}"#;

    #[cfg(unix)]
    #[tokio::test]
    async fn auth_status_reads_the_cli_output() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("fake-claude");
        std::fs::write(&script, format!("#!/bin/sh\nprintf '%s\\n' '{STATUS}'\n")).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let actual = Account::AuthStatus
            .status(Command::new(&script))
            .await
            .unwrap();
        assert_eq!(actual, parse_auth_status(STATUS.as_bytes()).unwrap());
    }

    #[test]
    fn auth_status_extracts_non_secret_identity_and_ignores_extra_fields() {
        let status = parse_auth_status(STATUS.as_bytes()).unwrap();
        assert_eq!(
            status,
            AccountStatus::SignedIn {
                subscription: true,
                identity: Some(AccountIdentity {
                    email: Some("a@example.com".into()),
                    organization: Some("org-1".into()),
                    organization_name: Some("Acme".into()),
                    plan: Some("max".into()),
                }),
            }
        );
        assert!(!format!("{status:?}").contains("secret-never-copy"));
    }

    #[test]
    fn query_options_preserves_isolated_account_env() {
        let dir = tempfile::tempdir().unwrap();
        let mut env = BTreeMap::new();
        env.insert("CLAUDE_CONFIG_DIR".into(), "/isolated/claude".into());
        env.insert("CODEX_HOME".into(), "/isolated/codex".into());
        let query = query_options(&test_launch(dir.path(), env), Duration::from_secs(5));
        assert_eq!(
            query.env.get("CLAUDE_CONFIG_DIR"),
            Some(&Some("/isolated/claude".into()))
        );
        assert_eq!(
            query.env.get("CODEX_HOME"),
            Some(&Some("/isolated/codex".into()))
        );
    }
}
