use std::process::ExitCode;

fn main() -> ExitCode {
    byok_worker::run(byok_worker::drivers())
}
