use std::process::ExitCode;

fn main() -> ExitCode {
    // One entry for each agent that this program can run.
    byok_worker::run(Vec::new())
}
