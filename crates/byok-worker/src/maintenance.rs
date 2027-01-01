//! Local maintenance only. The Host cannot request an installation.
use crate::Driver;
use byok_brain::{
    OpenError,
    pipe::{BrainAction, BrainStatus},
};
use byok_kernel::Executor;
use oar::{
    InstallOptions, InstallPlan, InstallResult, Installation, InstallationCode, UpdateCheck,
    UpgradeResult,
};

pub(super) struct Target {
    pub runtime: &'static str,
    pub line: Option<&'static str>,
    pub oldest: Option<&'static str>,
}

fn failed(error: impl std::fmt::Display) -> OpenError {
    OpenError::Failed(error.to_string())
}

fn unsupported(reason: impl Into<String>) -> BrainStatus {
    BrainStatus::Unsupported {
        reason: reason.into(),
    }
}

pub(super) async fn run(
    drivers: &[Driver],
    brain: &Executor,
    action: BrainAction,
) -> Result<BrainStatus, OpenError> {
    if !drivers.iter().any(|driver| driver.descriptor.id == *brain) {
        return Err(failed("unknown brain"));
    }
    let id = brain.as_str();
    let Some(target) = crate::cli::maintenance(id).or_else(|| crate::acp::maintenance(id)) else {
        return Ok(unsupported("this brain is managed separately"));
    };
    let Ok(runtime) = oar::runtime(target.runtime) else {
        return Ok(unsupported("no OAR runtime for this CLI"));
    };
    let home = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
    if std::env::var_os(home).is_none_or(|path| !std::path::Path::new(&path).is_absolute()) {
        return Err(failed(format!("expected an absolute {home}")));
    }
    let mut found = oar::probe_installation(target.runtime, &Default::default())
        .await
        .map_err(failed)?;
    let mut can_update = runtime.supports("upgrade");
    if let Installation::Unsupported { code, .. } = &found
        && *code != InstallationCode::VersionUnsupported
    {
        return Ok(unsupported(format!("CLI unavailable: {code:?}")));
    }
    let checking = matches!(action, BrainAction::Check);
    if matches!(found, Installation::NotFound) {
        if matches!(action, BrainAction::Update) {
            return Err(failed("CLI missing, install it first"));
        }
        if !runtime.supports("installPlan") || !runtime.supports("install") {
            return Ok(unsupported("no OAR installer"));
        }
        let options = InstallOptions {
            line: target.line.map(String::from),
            ..Default::default()
        };
        match runtime.install_plan(&options).await.map_err(failed)? {
            InstallPlan::Unsupported(why) => {
                return Ok(unsupported(format!("installer: {:?}", why.reason)));
            }
            InstallPlan::Plan {
                privileges: true, ..
            } => return Ok(unsupported("installer requires privileges")),
            InstallPlan::Plan { .. } if checking => return Ok(BrainStatus::Installable),
            InstallPlan::Plan { .. } => {}
        }
        found = match runtime.install(&options).await.map_err(failed)? {
            InstallResult::Installed { installation, .. }
            | InstallResult::AlreadyInstalled { installation, .. } => installation,
            InstallResult::Unsupported(why) => {
                return Ok(unsupported(format!("installer: {:?}", why.reason)));
            }
            // ACP needs the executable only. OAR also probes its own session bridge
            // after installation, which this worker does not use.
            InstallResult::Failed {
                exit_code: Some(0),
                probe_code: Some(InstallationCode::DependencyMissing),
                ..
            } => oar::probe_installation(target.runtime, &Default::default())
                .await
                .map_err(failed)?,
            InstallResult::Failed {
                reason, exit_code, ..
            } => {
                return Err(failed(format!(
                    "install failed ({reason:?}, exit {exit_code:?})"
                )));
            }
        };
    } else if matches!(action, BrainAction::Update) {
        if !can_update {
            return Ok(unsupported("no native OAR updater"));
        }
        match runtime
            .upgrade(&found, &Default::default())
            .await
            .map_err(failed)?
        {
            UpgradeResult::Upgraded { .. } | UpgradeResult::Current { .. } => {
                oar::clear_installation_cache();
                found = oar::probe_installation(target.runtime, &Default::default())
                    .await
                    .map_err(failed)?;
            }
            UpgradeResult::Unchanged { .. } => {
                return Err(failed("updater did not confirm an update"));
            }
            UpgradeResult::Unsupported { reason, .. } => {
                return Ok(unsupported(format!("updater: {reason:?}")));
            }
            UpgradeResult::Failed {
                reason, exit_code, ..
            } => {
                return Err(failed(format!(
                    "update failed ({reason:?}, exit {exit_code:?})"
                )));
            }
        }
    }
    if let Installation::Unsupported { code, .. } = &found
        && !(checking && can_update && *code == InstallationCode::VersionUnsupported)
    {
        return Ok(unsupported(format!("CLI unavailable: {code:?}")));
    }
    let version = found
        .version()
        .ok_or_else(|| failed("CLI version unavailable"))?
        .to_owned();
    if !checking
        && let Some(min) = target.oldest
        && !oar::version_at_least(Some(&version), min)
    {
        return Err(failed(format!(
            "CLI {version} requires an update to at least {min}"
        )));
    }
    let (latest, update_available) = if checking && runtime.supports("checkUpdate") {
        match runtime
            .check_update(&found, &Default::default())
            .await
            .map_err(failed)?
        {
            UpdateCheck::Ok {
                latest,
                update_available,
                ..
            } => (Some(latest), Some(update_available)),
            UpdateCheck::Unavailable { reason, .. } => {
                use oar::UpdateCheckUnavailableReason as Why;
                if matches!(
                    reason,
                    Why::UnsupportedInstallation
                        | Why::PackageManager
                        | Why::UnmanagedInstallation
                        | Why::UpdatesDisabled
                ) {
                    can_update = false;
                }
                (None, None)
            }
        }
    } else {
        (None, None)
    };
    Ok(BrainStatus::Installed {
        version,
        latest,
        update_available,
        can_update,
    })
}
