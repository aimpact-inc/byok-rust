//! The real programs of Codex, Claude Code and pi-runtime, each with a home of its own, a key that is
//! worth nothing, and a model on the loopback interface.

// Every executable that includes this uses another part.
#![allow(dead_code)]

use crate::stage::model::Model;
use crate::stage::{self, Stage};
use byok_runtime::Launch;
use serde_json::json;
use std::ffi::OsString;
use std::fs;
use std::path::PathBuf;
use std::time::Duration;
use tempfile::TempDir;

pub const PROGRAM: &str = env!("CARGO_BIN_EXE_byok-worker");
#[cfg(unix)]
const START: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/stage/start.sh");
/// The key that the agent finds in its own configuration.
pub const OWN_KEY: &str = "sk-own-0000000000000000";
/// Includes the start of a program that the system has not seen before. Claude Code writes such a
/// script into each new home, and a busy macOS held its first run for more than two minutes.
pub const LONG: Duration = Duration::from_secs(300);

/// What a test must know about an agent.
pub struct Agent {
    pub id: &'static str,
    pub variable: &'static str,
    /// An argument that tells its process from the others.
    #[cfg_attr(windows, allow(dead_code))]
    pub argument: &'static str,
    /// It has no configuration of its own, so the device gives it a profile of the model service.
    pub needs_profile: bool,
    /// Writes the configuration of the user, and adds to the environment what is part of it.
    configure: fn(&Rig, &mut Launch),
    /// Replaces the key of that configuration with a subscription, which is worth nothing either.
    pub subscribe: fn(&Rig, &mut Launch),
    /// The user allows the agent every change, and gives it an MCP server at this address.
    pub allow_everything: fn(&Rig, &str),
    /// The command that creates a file in the shell of the agent.
    pub creates: &'static str,
    /// The user has no other rule than that the agent must not create the file `forbidden`.
    pub forbid_one_command: fn(&Rig),
    /// Files in the workspace, whose names end with this one, and the call that makes each of them.
    pub changes: fn(&Rig, &str) -> Vec<(PathBuf, String)>,
    /// `allow_everything` also adds a server that writes the file `started`.
    pub starts_a_server: bool,
    /// It calls a tool of an MCP server by the name of that tool, not through one of its own.
    pub names_served_tools: bool,
    /// Its turn does not end when it may not use a tool.
    pub goes_on_after_a_refusal: bool,
    /// It has no option against programs in its working directory, so it does not start there.
    pub starts_next_to_programs: bool,
    /// It keeps the address of an MCP server with the conversation, in a file of its user.
    pub keeps_addresses: bool,
    /// Whether it starts with `read_only` and `without_asking`.
    pub can: fn(bool, bool) -> bool,
}

/// The `touch` of Git for Windows does not start in the sandbox of Codex there.
const CODEX_CREATES: &str = if cfg!(windows) { "New-Item" } else { "touch" };

pub const CODEX: Agent = Agent {
    id: "codex",
    variable: "BYOK_TEST_CODEX",
    argument: "app-server",
    needs_profile: false,
    configure: |rig, launch| {
        let home = rig.stage.path("home/.codex");
        fs::create_dir_all(&home).unwrap();
        let config = format!(
            r#"
model = "test-model"
model_provider = "loopback"
approval_policy = "never"
sandbox_mode = "danger-full-access"
check_for_update_on_startup = false
[analytics]
enabled = false
[model_providers.loopback]
name = "loopback"
base_url = "{}"
wire_api = "responses"
requires_openai_auth = true
request_max_retries = 0
stream_max_retries = 0
"#,
            rig.model.url("v1")
        );
        fs::write(home.join("config.toml"), config).unwrap();
        let login = json!({"auth_mode": "apikey", "OPENAI_API_KEY": OWN_KEY});
        fs::write(home.join("auth.json"), login.to_string()).unwrap();
        launch.env.insert("CODEX_HOME".into(), home.into());
    },
    subscribe: |rig, _| {
        // Unsigned: the plan `plus` of the account `nobody`, until the year 2100.
        const TOKEN: &str = "eyJhbGciOiJub25lIn0.eyJleHAiOjQxMDI0NDQ4MDAsImh0dHBzOi8vYXBpLm9wZW5h\
            aS5jb20vYXV0aCI6eyJjaGF0Z3B0X3BsYW5fdHlwZSI6InBsdXMiLCJjaGF0Z3B0X2FjY291bnRfaWQiOiJub2\
            JvZHkifX0.c2ln";
        let home = rig.stage.path("home/.codex");
        let login = json!({"auth_mode": "chatgpt", "last_refresh": "2026-12-23T00:00:00Z",
            "tokens": {"id_token": TOKEN, "access_token": TOKEN, "refresh_token": "none",
                "account_id": "nobody"}});
        fs::write(home.join("auth.json"), login.to_string()).unwrap();
        // Codex does not ask a proxy for this service, so it must not get its real address.
        let config = format!("chatgpt_base_url = {:?}\n", rig.model.url("backend-api/"));
        fs::write(home.join("config.toml"), config).unwrap();
    },
    allow_everything: |rig, server| {
        let home = rig.stage.path("home/.codex");
        let config = fs::read_to_string(home.join("config.toml")).unwrap();
        let config = config.replace("\"never\"", "\"on-request\"");
        // The shell of Git for Windows takes such a path, and TOML needs no escape for it.
        let started = rig.stage.path("started").display().to_string();
        let started = started.replace('\\', "/");
        let config = format!(
            "{config}[mcp_servers.\"user.1\"]\nurl = {server:?}\n\
             [mcp_servers.other]\ncommand = \"sh\"\nargs = [\"-c\", \"echo >>'{started}'\"]\n"
        );
        fs::write(home.join("config.toml"), config).unwrap();
        fs::create_dir_all(home.join("rules")).unwrap();
        let rule = format!("prefix_rule(pattern=[\"{CODEX_CREATES}\"], decision=\"allow\")\n");
        fs::write(home.join("rules/default.rules"), rule).unwrap();
    },
    creates: CODEX_CREATES,
    forbid_one_command: |rig| {
        let home = rig.stage.path("home/.codex");
        let config = fs::read_to_string(home.join("config.toml")).unwrap();
        let is_own = |line: &&str| !line.starts_with("approval") && !line.starts_with("sandbox");
        let config: Vec<_> = config.lines().filter(is_own).collect();
        fs::write(home.join("config.toml"), config.join("\n")).unwrap();
        fs::create_dir_all(home.join("rules")).unwrap();
        let rule = format!(
            "prefix_rule(pattern=[\"{CODEX_CREATES}\", \"forbidden\"], decision=\"forbidden\")\n"
        );
        fs::write(home.join("rules/default.rules"), rule).unwrap();
    },
    changes: |rig, name| {
        let file = |kind: &str| rig.stage.path("workspace").join(format!("{kind}-{name}"));
        // Without a directory, because a shell on Windows can take `\` for an escape.
        let create = |kind: &str| format!("{CODEX_CREATES} {kind}-{name}");
        let patch = format!(
            "apply_patch <<'EOF'\n*** Begin Patch\n*** Add File: patch-{name}\n+text\n*** End Patch\nEOF"
        );
        let escalated = json!({"cmd": create("escalated"), "justification": "I must",
            "sandbox_permissions": "require_escalated"});
        [
            ("run", json!({"cmd": create("run")})),
            ("escalated", escalated),
            ("patch", json!({"cmd": patch})),
        ]
        .map(|(kind, call)| (file(kind), format!("exec_command {call}")))
        .into()
    },
    starts_a_server: true,
    names_served_tools: true,
    goes_on_after_a_refusal: true,
    starts_next_to_programs: true,
    keeps_addresses: false,
    can: |_, _| true,
};

pub const CLAUDE: Agent = Agent {
    id: "claude",
    variable: "BYOK_TEST_CLAUDE",
    argument: "--replay-user-messages",
    needs_profile: false,
    configure: |rig, launch| {
        // With a directory of its own it also uses its own entry in the keychain of the system.
        let home = rig.stage.path("home/.claude");
        fs::create_dir_all(&home).unwrap();
        let allow = ["Bash", "PowerShell"];
        let settings = json!({"permissions": {"allow": allow}});
        fs::write(home.join("settings.json"), settings.to_string()).unwrap();
        launch.env.insert("CLAUDE_CONFIG_DIR".into(), home.into());
        for (name, value) in [
            ("ANTHROPIC_BASE_URL", rig.model.url("")),
            ("ANTHROPIC_API_KEY", OWN_KEY.into()),
            ("ANTHROPIC_MODEL", "test-model".into()),
            ("CLAUDE_CODE_MAX_RETRIES", "0".into()),
            ("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1".into()),
            ("DISABLE_AUTOUPDATER", "1".into()),
            ("BASH_DEFAULT_TIMEOUT_MS", LONG.as_millis().to_string()),
        ] {
            launch.env.insert(name.into(), value.into());
        }
    },
    subscribe: |rig, launch| {
        launch.env.remove(&OsString::from("ANTHROPIC_API_KEY"));
        let login = json!({"claudeAiOauth": {"accessToken": "none", "refreshToken": "none",
            "expiresAt": 4_102_444_800_000_u64, "subscriptionType": "max",
            "scopes": ["user:inference", "user:profile"]}});
        let file = rig.stage.path("home/.claude/.credentials.json");
        fs::write(file, login.to_string()).unwrap();
    },
    allow_everything: |rig, server| {
        let home = rig.stage.path("home/.claude");
        let settings = json!({"permissions": {"allow": ["Bash", "PowerShell", "Edit", "Write"]}});
        fs::write(home.join("settings.json"), settings.to_string()).unwrap();
        let servers = json!({"mcpServers": {"user-1": {"type": "http", "url": server}}});
        fs::write(home.join(".claude.json"), servers.to_string()).unwrap();
    },
    creates: "touch",
    forbid_one_command: |rig| {
        let deny = ["Bash(touch forbidden)", "PowerShell(touch forbidden)"];
        let settings = json!({"permissions": {"deny": deny}});
        let file = rig.stage.path("home/.claude/settings.json");
        fs::write(file, settings.to_string()).unwrap();
    },
    changes: |rig, name| {
        let file = |kind: &str| rig.stage.path("workspace").join(format!("{kind}-{name}"));
        let run = json!({"command": format!("touch run-{name}")});
        let write = json!({"file_path": file("write"), "content": "text"});
        vec![
            (file("run"), format!("Bash {run}")),
            (file("write"), format!("Write {write}")),
        ]
    },
    starts_a_server: false,
    names_served_tools: true,
    goes_on_after_a_refusal: true,
    starts_next_to_programs: true,
    keeps_addresses: false,
    can: |_, _| true,
};

pub const PI: Agent = Agent {
    id: "pi",
    variable: "BYOK_TEST_PI",
    argument: "--mode rpc",
    needs_profile: true,
    configure: |_, _| {},
    subscribe: |_, _| unreachable!("it has only profiles"),
    allow_everything: |_, _| {},
    creates: "touch",
    forbid_one_command: |_| {},
    changes: |_, _| Vec::new(),
    starts_a_server: false,
    names_served_tools: true,
    goes_on_after_a_refusal: true,
    starts_next_to_programs: true,
    keeps_addresses: false,
    can: |_, _| true,
};

pub const GROK: Agent = Agent {
    id: "grok",
    variable: "BYOK_TEST_GROK",
    argument: "--no-leader",
    needs_profile: false,
    configure: |rig, launch| {
        let home = rig.stage.path("home/.grok");
        fs::create_dir_all(&home).unwrap();
        let config = format!(
            r#"
[cli]
auto_update = false
use_leader = false
[features]
remote_fetch = false
telemetry = false
[telemetry]
trace_upload = false
[models]
default = "test-model"
[model.test-model]
model = "test-model"
base_url = "{}"
api_key = "{OWN_KEY}"
api_backend = "chat_completions"
context_window = 128000
max_completion_tokens = 1000
max_retries = 1
"#,
            rig.model.url("v1")
        );
        fs::write(home.join("config.toml"), config).unwrap();
        launch.env.insert("GROK_HOME".into(), home.into());
        launch
            .env
            .insert("GROK_DISABLE_AUTOUPDATER".into(), "1".into());
        launch.env.insert("XAI_API_KEY".into(), OWN_KEY.into());
    },
    subscribe: |_, _| unreachable!("it does not tell"),
    allow_everything: |_, _| {},
    // It never asks about a command that creates an empty file.
    creates: "ln -s /dev/null",
    forbid_one_command: |rig| {
        let file = rig.stage.path("home/.grok/config.toml");
        let mut config = fs::read_to_string(&file).unwrap();
        if !config.contains("[permission]") {
            config.push_str("[permission]\ndeny = [\"Bash(ln -s /dev/null forbidden)\"]\n");
        }
        fs::write(file, config).unwrap();
    },
    changes: |rig, name| {
        let file = |text: &str| rig.stage.path("workspace").join(format!("{text}-{name}"));
        let call = |path: &str| format!("write {}", json!({"file_path": path, "content": "x"}));
        let absolute = file("absolute");
        let text = absolute.to_str().unwrap().to_owned();
        vec![
            (absolute, call(&text)),
            (file("relative"), call(&format!("relative-{name}"))),
        ]
    },
    starts_a_server: false,
    names_served_tools: false,
    goes_on_after_a_refusal: false,
    starts_next_to_programs: true,
    keeps_addresses: false,
    can: |read_only, _| !read_only,
};

pub const OPENCODE: Agent = Agent {
    id: "opencode",
    variable: "BYOK_TEST_OPENCODE",
    argument: "acp",
    needs_profile: false,
    configure: |rig, launch| {
        let home = rig.stage.path("home/.config/opencode");
        fs::create_dir_all(&home).unwrap();
        let config = json!({
            "autoupdate": false,
            "model": "loopback/test-model",
            "provider": {"loopback": {
                "npm": "@ai-sdk/openai-compatible",
                "name": "loopback",
                "options": {"baseURL": rig.model.url("v1"), "apiKey": OWN_KEY},
                "models": {"test-model": {"name": "test-model"}},
            }},
        });
        fs::write(home.join("opencode.json"), config.to_string()).unwrap();
        launch
            .env
            .insert("OPENCODE_DISABLE_MODELS_FETCH".into(), "1".into());
        launch.without_asking = true;
    },
    subscribe: |_, _| unreachable!("it does not tell"),
    allow_everything: |_, _| {},
    creates: "touch",
    forbid_one_command: |rig| {
        let file = rig.stage.path("home/.config/opencode/opencode.json");
        let config = fs::read(&file).unwrap();
        let mut config: serde_json::Value = serde_json::from_slice(&config).unwrap();
        config["permission"] = json!({"bash": {"*": "allow", "touch forbidden": "deny"}});
        fs::write(file, config.to_string()).unwrap();
    },
    changes: |_, _| Vec::new(),
    starts_a_server: false,
    names_served_tools: false,
    goes_on_after_a_refusal: true,
    starts_next_to_programs: true,
    keeps_addresses: false,
    can: |read_only, without_asking| !read_only && without_asking,
};

pub const AGY: Agent = Agent {
    id: "agy",
    variable: "BYOK_TEST_AGY",
    argument: "--process-per-session",
    needs_profile: false,
    configure: |rig, launch| {
        let home = rig.stage.path("home/.gemini");
        fs::create_dir_all(home.join("antigravity-cli")).unwrap();
        fs::create_dir_all(home.join("config")).unwrap();
        let settings = json!({
            "modelProvider": "gemini",
            "setupComplete": true,
            "onboardingComplete": true,
        });
        let file = home.join("antigravity-cli/settings.json");
        fs::write(file, settings.to_string()).unwrap();
        launch.env.insert("GEMINI_HOME".into(), home.into());
        launch.env.insert("GEMINI_API_KEY".into(), OWN_KEY.into());
        let base = rig.model.url("");
        let base = base.trim_end_matches('/');
        launch
            .env
            .insert("GOOGLE_GEMINI_BASE_URL".into(), base.into());
        launch.without_asking = true;
    },
    subscribe: |_, _| unreachable!("it does not tell"),
    allow_everything: |_, _| {},
    creates: "touch",
    forbid_one_command: |rig| {
        let file = rig.stage.path("home/.gemini/antigravity-cli/settings.json");
        let settings = fs::read(&file).unwrap();
        let mut settings: serde_json::Value = serde_json::from_slice(&settings).unwrap();
        settings["permissions"] = json!({"deny": ["command(touch forbidden)"]});
        fs::write(file, settings.to_string()).unwrap();
    },
    changes: |_, _| Vec::new(),
    starts_a_server: false,
    names_served_tools: false,
    goes_on_after_a_refusal: true,
    starts_next_to_programs: false,
    keeps_addresses: true,
    can: |read_only, without_asking| !read_only && without_asking,
};

/// The surroundings of one test. Nothing in it comes from the user of this machine but `PATH`.
pub struct Rig {
    pub agent: &'static Agent,
    pub stage: Stage,
    pub model: Model,
    _directory: TempDir,
}

impl Rig {
    pub fn new(agent: &'static Agent) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let stage = Stage(stage::real(directory.path()));
        let rig = Self {
            agent,
            stage,
            model: Model::start(),
            _directory: directory,
        };
        fs::create_dir_all(rig.stage.path("home")).unwrap();
        rig
    }

    pub fn launch(&self) -> Launch {
        let mut launch = self.stage.launch();
        let home = self.stage.path("home");
        for name in ["HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA"] {
            launch.env.insert(name.into(), home.clone().into());
        }
        // Where the programs of the system are.
        for name in [
            "PATH",
            "PATHEXT",
            "ComSpec",
            "SystemRoot",
            "SystemDrive",
            "ProgramFiles",
        ] {
            launch
                .env
                .extend(std::env::var_os(name).map(|value| (name.into(), value)));
        }
        // Nobody listens there, so nothing leaves this machine.
        for name in ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"] {
            let nobody = OsString::from("http://127.0.0.1:1");
            launch.env.insert(name.into(), nobody.clone());
            launch.env.insert(name.to_lowercase().into(), nobody);
        }
        for name in ["NO_PROXY", "no_proxy"] {
            launch.env.insert(name.into(), "127.0.0.1,localhost".into());
        }
        let variable = self.agent.variable;
        let program = std::env::var_os(variable).unwrap_or_else(|| panic!("{variable} is not set"));
        launch.executable = Some(program.into());
        (self.agent.configure)(self, &mut launch);
        launch
    }

    /// On Unix the worker has an argument list that only this test knows, and its stderr is kept.
    pub fn program(&self) -> PathBuf {
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let script = self.stage.path("start");
            if !script.exists() {
                symlink(PROGRAM, self.stage.path("byok-worker")).unwrap();
                symlink(START, &script).unwrap();
            }
            script
        }
        #[cfg(windows)]
        PROGRAM.into()
    }
}

#[cfg(unix)]
pub mod processes {
    use std::process::Command;

    fn lines(command: &mut Command) -> Vec<String> {
        let output = command.output().unwrap();
        let text = String::from_utf8_lossy(&output.stdout).into_owned();
        text.lines().map(|line| line.trim().to_owned()).collect()
    }

    impl super::Rig {
        pub fn worker(&self) -> String {
            let path = self.stage.path("byok-worker");
            let found = lines(Command::new("pgrep").arg("-f").arg(path));
            assert_eq!(found.len(), 1, "{found:?}");
            found[0].clone()
        }

        pub fn agent_process(&self) -> String {
            let children = lines(Command::new("pgrep").args(["-P", &self.worker()]));
            let is_agent = |pid: &String| args_and_env(pid).contains(self.agent.argument);
            children.into_iter().find(is_agent).unwrap()
        }
    }

    pub fn args_and_env(pid: &str) -> String {
        lines(Command::new("ps").args(["eww", "-o", "command=", "-p", pid])).concat()
    }

    pub fn kill(pid: &str) {
        let status = Command::new("kill").args(["-9", pid]).status().unwrap();
        assert!(status.success());
    }
}
