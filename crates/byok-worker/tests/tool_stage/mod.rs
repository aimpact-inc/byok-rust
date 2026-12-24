//! Real processes for the commands of the tools. The test executables start themselves again.

// Every executable that includes this uses another part.
#![allow(clippy::unwrap_used, dead_code)]

use crate::stage::{STAGE, Stage};
use byok_platform::process_tree::ProcessTrees;
use byok_runtime::Launch;
use byok_worker::tools::Tools;
use serde_json::json;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

const ROLE: &str = "TOOL_ROLE";

pub fn launch(stage: &Stage) -> Launch {
    let mut launch = stage.launch();
    // Otherwise no command runs.
    launch.without_asking = true;
    let names = ["PATH", "SystemRoot", "ProgramFiles"];
    // See `byok_platform::shell`: a stage that is gone would be the `/tmp` of the other tests.
    let shared: &[&str] = if cfg!(windows) { &["TEMP", "TMP"] } else { &[] };
    for name in names.iter().chain(shared) {
        if let Some(value) = std::env::var_os(name) {
            launch.env.insert(name.into(), value);
        }
    }
    launch
}

/// A command line that runs this executable as an actor.
pub fn run_actor(role: &str) -> String {
    let program = std::env::current_exe().unwrap();
    let program = program.to_str().unwrap();
    format!("{ROLE}={role} '{program}' actor --exact --nocapture")
}

pub fn start(role: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["actor", "--exact", "--nocapture"])
        .env(ROLE, role)
        .stdin(Stdio::null());
    command
}

/// Called by the test `actor` of each executable. It is no test unless the role is set.
pub fn enter() {
    let Ok(role) = std::env::var(ROLE) else {
        return;
    };
    let stage = Stage(std::env::var_os(STAGE).unwrap().into());
    // An actor that a failed test leaves behind ends itself.
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_secs(300));
        std::process::exit(3);
    });
    match &*role {
        // Calls the tool in a process that the test can kill.
        "caller" => {
            let trees = Arc::new(ProcessTrees::open(&stage.path("records")).unwrap());
            let tools = Tools::open(&launch(&stage), trees).unwrap();
            stage.appear(&role);
            let runtime = tokio::runtime::Runtime::new().unwrap();
            for command in [
                format!("{} >/dev/null 2>&1 &", run_actor("server")),
                run_actor("parent"),
            ] {
                let arguments = json!({ "command": command });
                runtime.block_on(tools.call("bash", arguments, std::future::pending()));
            }
        }
        "server" => {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap().to_string();
            fs::write(stage.path("address"), address).unwrap();
            stage.appear(&role);
            for connection in listener.incoming() {
                write!(connection.unwrap(), "the server says hello").unwrap();
            }
        }
        "client" => {
            stage.until("the server is up", || stage.is_up("server"));
            let address = fs::read_to_string(stage.path("address")).unwrap();
            let mut text = String::new();
            let mut connection = TcpStream::connect(address).unwrap();
            connection.read_to_string(&mut text).unwrap();
            println!("{text}");
        }
        "parent" | "starter" => {
            stage.appear(&role);
            let mut child = start("child");
            #[cfg(unix)]
            std::os::unix::process::CommandExt::process_group(&mut child, 0);
            #[allow(clippy::zombie_processes)]
            child.spawn().unwrap();
            stage.until("the child is up", || stage.is_up("child"));
            if role == "starter" {
                println!("the starter is done");
                std::process::exit(0);
            }
            forever();
        }
        _ => {
            stage.appear(&role);
            forever();
        }
    }
}

fn forever() -> ! {
    loop {
        std::thread::park();
    }
}
