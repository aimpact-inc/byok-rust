use byok_cli::SealedTasks;
use std::process::ExitCode;

fn main() -> ExitCode {
    byok_cli::run(byok_cli::keys::open, SealedTasks::Closed)
}
