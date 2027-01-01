use crate::{
    config::Config,
    failure::{Exit, Failure},
    run::worker,
    runtime,
};
use byok_device::{
    environment,
    worker::{BrainAction, BrainStatus, Workers},
};

#[derive(Debug, clap::Subcommand)]
pub(crate) enum Action {
    /// Show the local CLI version and available maintenance actions
    Check { id: String },
    /// Install a missing CLI using the vendor's default release on the supported line
    Install { id: String },
    /// Run the vendor's native updater
    Update { id: String },
}

pub(crate) fn act(action: Action, config: &Config) -> Result<String, Failure> {
    let (id, operation) = match action {
        Action::Check { id } => (id, BrainAction::Check),
        Action::Install { id } => (id, BrainAction::Install),
        Action::Update { id } => (id, BrainAction::Update),
    };
    if config
        .agents
        .iter()
        .flatten()
        .any(|agent| agent.id == id && agent.program.is_some())
    {
        return Err(Failure::new(
            Exit::Usage,
            "manage the configured program separately",
        ));
    }
    let records = tempfile::tempdir().map_err(|e| Failure::new(Exit::Failed, e))?;
    let workers =
        Workers::open(worker()?, records.path()).map_err(|e| Failure::new(Exit::Failed, e))?;
    let env = environment::of_agents(std::env::vars_os());
    let checking = matches!(operation, BrainAction::Check);
    let status = runtime()?
        .block_on(workers.maintain_brain(&id, operation, env))
        .map_err(|e| Failure::new(Exit::Failed, e))?;
    match status {
        BrainStatus::Installable => Ok(format!("{id} is missing. Run: byok brain install {id}\n")),
        BrainStatus::Unsupported { reason } => Err(Failure::new(Exit::Failed, reason)),
        BrainStatus::Installed {
            version,
            latest,
            update_available,
            can_update,
        } => {
            let mut text = format!("{id} {version}");
            if let Some(latest) = latest {
                text.push_str(&format!(" (latest: {latest})"));
            }
            if checking && can_update && update_available != Some(false) {
                text.push_str(&format!(". Native updater: byok brain update {id}"));
            }
            Ok(format!("{text}\n"))
        }
    }
}
