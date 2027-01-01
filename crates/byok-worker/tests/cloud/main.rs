//! The device against the hosted Host of the TypeScript SDK, over a real Postgres and an object store
//! with signed addresses. The staged TypeScript device does the same tasks, and the Host has to
//! read the same from both.
//!
//! `byok-device/tests/ts/cloud.sh` installs the packages and starts this program. It has no test
//! harness, because it is also `byok` and `byok-worker`: copies with those names.

#![allow(clippy::unwrap_used)]

mod agent;
#[path = "../../../byok-cli/tests/stage/with_files.rs"]
mod with_files;

use serde_json::{Value, json};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Lines, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, ChildStdout, Command, ExitCode, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};
use tempfile::TempDir;

/// The folder with `cloud.mjs`, `device.mjs` and their packages.
const PLACE: &str = "BYOK_TS_CLOUD";
const LONG: Duration = Duration::from_secs(60);

fn main() -> ExitCode {
    let own = std::env::current_exe().unwrap();
    match own.file_stem().unwrap().to_str() {
        Some("byok") => return with_files::main(),
        Some("byok-worker") => return agent::worker(),
        _ => {}
    }
    let Some(place) = std::env::var_os(PLACE) else {
        println!("skipped: run byok-device/tests/ts/cloud.sh");
        return ExitCode::SUCCESS;
    };
    let place = Place {
        scripts: place.into(),
        programs: tempfile::tempdir().unwrap(),
    };
    for name in ["byok", "byok-worker"] {
        fs::copy(&own, place.programs.path().join(name)).unwrap();
    }
    let wanted = std::env::args().nth(1).unwrap_or_default();
    let scenes = SCENES.iter().filter(|(name, _)| name.contains(&wanted));
    let scenes: Vec<_> = scenes.collect();
    assert!(!scenes.is_empty(), "no scene has this word");
    let mut host = Host::start(&place);
    let mut differ = Vec::new();
    for (name, play) in scenes {
        let [ts, rust] = [Kind::TypeScript, Kind::Own].map(|kind| {
            let device = Device::pair(&place, &mut host, kind);
            play(&mut host, device)
        });
        if ts == rust {
            println!("ok {name}");
        } else {
            println!("DIFFERENT {name}, - TypeScript, + own");
            show_difference(&ts, &rust);
            differ.push(name);
        }
    }
    host.stop();
    assert!(
        differ.is_empty(),
        "the Host reads something else: {differ:?}"
    );
    ExitCode::SUCCESS
}

struct Place {
    scripts: PathBuf,
    /// `byok` and its worker.
    programs: TempDir,
}

/// Says what the Host got from the device.
type Scene = fn(&mut Host, Device) -> Value;

const SCENES: [(&str, Scene); 10] = [
    ("works, renews its access and is revoked", works),
    ("shows a tool", shows_a_tool),
    ("returns a document", returns_a_document),
    ("sends a long output", sends_a_long_output),
    ("takes an instruction from a blob", takes_a_blob),
    ("sees images", sees_images),
    ("is cancelled", is_cancelled),
    ("is steered", is_steered),
    ("loses the connection", loses_the_connection),
    ("is killed at work and with a result", is_killed),
];

fn show_difference(ts: &Value, rust: &Value) {
    let place = tempfile::tempdir().unwrap();
    let files = [("typescript", ts), ("own", rust)].map(|(name, value)| {
        let file = place.path().join(name);
        fs::write(&file, format!("{value:#}\n")).unwrap();
        file
    });
    let _ = Command::new("diff").arg("-U4").args(files).status();
}

// --- The Host -----------------------------------------------------------------------------------

struct Host {
    process: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
    url: String,
}

impl Host {
    fn start(place: &Place) -> Self {
        let mut process = Command::new("node")
            .arg(place.scripts.join("cloud.mjs"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let input = process.stdin.take().unwrap();
        let output = BufReader::new(process.stdout.take().unwrap()).lines();
        let mut host = Self {
            process,
            input,
            output,
            url: String::new(),
        };
        host.url = host.ask(json!(["url"])).as_str().unwrap().to_owned();
        host
    }

    /// It ends its Postgres first.
    fn stop(self) {
        let Self {
            mut process, input, ..
        } = self;
        drop(input);
        assert!(process.wait().unwrap().success());
    }

    fn ask(&mut self, command: Value) -> Value {
        writeln!(self.input, "{command}").unwrap();
        let line = self.output.next().unwrap().unwrap();
        let mut answer: Value = serde_json::from_str(&line).unwrap();
        assert!(answer.get("error").is_none(), "{answer:#}");
        answer["ok"].take()
    }

    /// The messages of this task, in the order of their arrival.
    fn heard(&mut self, task: &str) -> Vec<Value> {
        let mut heard = self.ask(json!(["heard"]));
        let mut heard = std::mem::take(heard.as_array_mut().unwrap());
        heard.retain(|message| message["task"] == task);
        // A device learns from the 401 that its access is over, and repeats the message.
        let repeated = |index: usize, message: &Value| {
            let later = &heard[index + 1..];
            message["outcome"] == 401 && later.iter().any(|one| one["id"] == message["id"])
        };
        let heard = heard.iter().enumerate();
        let heard = heard.filter(|(index, message)| !repeated(*index, message));
        heard.map(|(_, message)| message.clone()).collect()
    }

    /// Waits for a message of this type, also for one that gets lost.
    fn until(&mut self, device: &Device, task: &str, kind: &str) {
        let end = Instant::now() + LONG;
        loop {
            let heard = self.heard(task);
            if heard
                .iter()
                .any(|message| message["type"] == kind || message["lost"] == kind)
            {
                return;
            }
            let log = || fs::read_to_string(device.place.path().join("log")).unwrap();
            assert!(
                Instant::now() < end,
                "no {kind} of {task}: {heard:#?}\n{}",
                log()
            );
            sleep(Duration::from_millis(100));
        }
    }

    fn submit(&mut self, device: &Device, name: &str, instruction: Value) -> String {
        self.submit_to("agent", device, name, instruction)
    }

    fn submit_to(
        &mut self,
        agent: &str,
        device: &Device,
        name: &str,
        instruction: Value,
    ) -> String {
        let task = format!("{}-{name}.1", device.id);
        self.ask(json!(["submit", device.id, task, agent, instruction]));
        task
    }

    /// What a product and the store have of a task, without what is new in every run.
    fn read(&mut self, device: &Device, task: &str) -> Value {
        // The last progress can come after the end.
        sleep(Duration::from_millis(500));
        let heard = self.heard(task);
        let mut events = Vec::new();
        let mut messages = Vec::new();
        for message in heard {
            if message["type"] == "task.progress" {
                for event in message["payload"]["events"].as_array().unwrap() {
                    append_event(&mut events, event);
                }
                assert_eq!(message["outcome"], "accepted", "{message}");
            } else {
                messages.push(message);
            }
        }
        let mut read = self.ask(json!(["task", task]));
        let mut read = json!({
            "messages": messages, "events": events,
            "status": read["status"].take(), "result": read["result"].take(),
        });
        plain(&mut read, device);
        read
    }
}

/// A redactor can hold the last characters while they might start a secret.
/// Compare the text stream without losing message boundaries or any other fields.
fn append_event(events: &mut Vec<Value>, event: &Value) {
    fn plain_text(event: &Value) -> Option<&str> {
        if event["type"] != "progress" || event.as_object()?.len() != 2 {
            return None;
        }
        event["text"].as_str()
    }
    if let Some(next) = plain_text(event)
        && let Some(previous) = events.last_mut()
        && let Some(text) = plain_text(previous)
    {
        previous["text"] = json!(format!("{text}{next}"));
    } else {
        events.push(event.clone());
    }
}

/// Takes away the names and the times of one run, and what the agent can do besides: this device has
/// fewer features, and says so.
fn plain(value: &mut Value, device: &Device) {
    match value {
        Value::Object(members) => {
            if members.contains_key("outcome") {
                members.remove("id");
            }
            for (name, value) in members.iter_mut() {
                let own = [
                    "clientVersion",
                    "offerId",
                    "revision",
                    "admission",
                    "durationMs",
                ];
                if own.contains(&name.as_str()) || name.ends_with("At") {
                    *value = json!("...");
                } else if name == "capabilities" {
                    *value = json!({ "steer": value["steer"] });
                } else {
                    plain(value, device);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                plain(item, device);
            }
        }
        Value::String(text) => *text = text.replace(&device.id, "<device>"),
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

// --- The devices --------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    TypeScript,
    Own,
}

struct Device {
    kind: Kind,
    /// The path of a socket is short, so it is not in the folder for temporary files.
    place: TempDir,
    program: PathBuf,
    url: String,
    id: String,
    process: Child,
}

impl Drop for Device {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Device {
    /// Pairs a new device and lets it run.
    fn pair(place: &Place, host: &mut Host, kind: Kind) -> Self {
        let known = host.ask(json!(["devices"]));
        let code = host.ask(json!(["code"])).as_str().unwrap().to_owned();
        let own = tempfile::tempdir_in("/tmp").unwrap();
        fs::create_dir(own.path().join("keys")).unwrap();
        fs::write(own.path().join("code"), &code).unwrap();
        let mut device = Self {
            kind,
            program: match kind {
                Kind::TypeScript => place.scripts.join("device.mjs"),
                Kind::Own => place.programs.path().join("byok"),
            },
            url: host.url.clone(),
            id: String::new(),
            process: Command::new("true").spawn().unwrap(),
            place: own,
        };
        if kind == Kind::Own {
            let mut pair = device.command(&["pair", &host.url, "--product", "product"]);
            let code = File::open(device.place.path().join("code")).unwrap();
            assert!(
                pair.stdin(code).status().unwrap().success(),
                "{}",
                device.log()
            );
        }
        device.start(Some(&code));
        let end = Instant::now() + LONG;
        while device.id.is_empty() {
            let now = host.ask(json!(["devices"]));
            let new = now.as_array().unwrap().iter();
            let new = new.filter(|id| !known.as_array().unwrap().contains(id));
            for id in new {
                device.id = id.as_str().unwrap().to_owned();
            }
            assert!(Instant::now() < end, "{}", device.log());
            sleep(Duration::from_millis(50));
        }
        while host.ask(json!(["ready", device.id])) != true {
            assert!(Instant::now() < end, "no hello: {}", device.log());
            sleep(Duration::from_millis(50));
        }
        device
    }

    fn log(&self) -> String {
        fs::read_to_string(self.place.path().join("log")).unwrap()
    }

    fn command(&self, arguments: &[&str]) -> Command {
        let place = self.place.path().canonicalize().unwrap();
        let mut log = File::options();
        let log = log.create(true).append(true).open(place.join("log"));
        let log = log.unwrap();
        let mut command = match self.kind {
            Kind::TypeScript => {
                let mut command = Command::new("node");
                command.arg(&self.program);
                command
            }
            Kind::Own => {
                let mut command = Command::new(&self.program);
                command
                    .arg("--root")
                    .arg(place.join("root"))
                    .args(arguments);
                command
            }
        };
        command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", &place)
            .env("TMPDIR", &place)
            .env("BYOK_TEST_KEYS", place.join("keys"))
            .env("BYOK_SERVER", &self.url)
            .env("BYOK_STATE", &place)
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        command
    }

    /// The staged TypeScript device pairs with the code when it starts.
    fn start(&mut self, code: Option<&str>) {
        let mut command = self.command(&["run"]);
        if let Some(code) = code {
            command.env("BYOK_CODE", code);
        }
        let _ = self.process.wait();
        self.process = command.spawn().unwrap();
    }

    fn kill(&mut self) {
        self.process.kill().unwrap();
        self.process.wait().unwrap();
    }

    fn ends(&mut self) {
        let end = Instant::now() + LONG;
        while self.process.try_wait().unwrap().is_none() {
            assert!(Instant::now() < end, "it still runs: {}", self.log());
            sleep(Duration::from_millis(50));
        }
    }
}

// --- What both do -------------------------------------------------------------------------------

fn works(host: &mut Host, mut device: Device) -> Value {
    let first = host.submit(&device, "first", json!("[count] ###"));
    host.until(&device, &first, "task.complete");
    // The first access token expires.
    sleep(Duration::from_secs(6));
    let second = host.submit(&device, "second", json!("[count] #"));
    host.until(&device, &second, "task.complete");
    let read = json!([host.read(&device, &first), host.read(&device, &second)]);
    host.ask(json!(["revoke", device.id]));
    device.ends();
    read
}

fn shows_a_tool(host: &mut Host, device: Device) -> Value {
    let task = host.submit(&device, "tool", json!("[tool]"));
    host.until(&device, &task, "task.complete");
    host.read(&device, &task)
}

fn returns_a_document(host: &mut Host, device: Device) -> Value {
    let schema = json!({
        "type": "object", "properties": { "answer": { "type": "string" } }, "required": ["answer"],
    });
    let asked = json!({ "mode": "result-document", "contract": "interop.v1", "schema": schema });
    let task = format!("{}-document.1", device.id);
    host.ask(json!([
        "submit", device.id, task, "agent", "[submit]", asked
    ]));
    host.until(&device, &task, "task.complete");
    host.read(&device, &task)
}

fn sends_a_long_output(host: &mut Host, device: Device) -> Value {
    // The second time, the store has the content already.
    let read = ["long", "again"].map(|name| {
        let instruction = json!(format!("[long]{}", device.id));
        let task = host.submit(&device, name, instruction);
        host.until(&device, &task, "task.complete");
        let mut read = host.read(&device, &task);
        for event in read["events"].as_array_mut().unwrap() {
            let Some(spill) = event.get_mut("spill") else {
                continue;
            };
            // Each device cuts the text and gives its reasons in its own way.
            spill["omittedBytes"] = json!("...");
            if let Some(why) = spill.get_mut("unstoredReason") {
                *why = json!("...");
            }
            if let Some(blob) = spill.get_mut("blob").map(Value::take) {
                let stored = host.ask(json!(["content", blob["blobId"]]));
                assert_eq!(stored["contentHash"], blob["contentHash"]);
                assert_eq!(stored["size"], blob["size"]);
                spill["blob"] = json!({ "size": blob["size"], "contentType": blob["contentType"] });
            }
            for part in ["head", "tail"] {
                let part = &mut event["output"]["preview"][part];
                assert!(part.as_str().unwrap().len() > 10_000, "{part}");
                *part = json!("...");
            }
        }
        read
    });
    json!(read)
}

fn takes_a_blob(host: &mut Host, device: Device) -> Value {
    let instruction = format!("[count] {} {}", device.id, "#".repeat(300_000));
    let blob = host.ask(json!(["put", instruction]));
    let task = host.submit(&device, "blob", json!({ "blobRef": blob }));
    host.until(&device, &task, "task.complete");
    host.read(&device, &task)
}

fn sees_images(host: &mut Host, device: Device) -> Value {
    let mut image = |name: &str| {
        let content = format!("{name} of {}", device.id);
        let blob = host.ask(json!(["put", content, "image/png"]));
        json!([{ "blob": blob, "mediaType": "image/png" }])
    };
    let (first, second) = (image("first"), image("second"));
    let task = format!("{}-images.1", device.id);
    host.ask(json!([
        "submit", device.id, task, "agent", "[wait]", null, first
    ]));
    host.until(&device, &task, "task.progress");
    host.ask(json!(["steer", task, "And this.", second]));
    host.until(&device, &task, "task.complete");
    let read = host.read(&device, &task);
    let text = read.to_string();
    assert!(
        text.contains("first of ") && text.contains("second of "),
        "{text}"
    );
    read
}

fn is_cancelled(host: &mut Host, device: Device) -> Value {
    let task = host.submit(&device, "cancelled", json!("[wait]"));
    host.until(&device, &task, "task.progress");
    host.ask(json!(["cancel", task]));
    host.until(&device, &task, "task.cancelled");
    host.read(&device, &task)
}

fn is_steered(host: &mut Host, device: Device) -> Value {
    let task = host.submit(&device, "steered", json!("[wait]"));
    host.until(&device, &task, "task.progress");
    host.ask(json!(["steer", task, "Go on."]));
    host.until(&device, &task, "task.complete");
    host.read(&device, &task)
}

fn loses_the_connection(host: &mut Host, device: Device) -> Value {
    let waits = host.submit(&device, "waits", json!("[wait]"));
    host.until(&device, &waits, "task.progress");
    host.ask(json!(["offline"]));
    sleep(Duration::from_secs(3));
    host.ask(json!(["online"]));
    host.ask(json!(["steer", waits, "Go on."]));
    host.until(&device, &waits, "task.complete");
    host.read(&device, &waits)
}

fn is_killed(host: &mut Host, mut device: Device) -> Value {
    let at_work = host.submit(&device, "at-work", json!("[wait]"));
    host.until(&device, &at_work, "task.progress");
    device.kill();
    device.start(None);
    host.until(&device, &at_work, "task.fail");

    host.ask(json!(["lose", "task.complete"]));
    // The staged TypeScript device leaves the home of the first agent locked, as it may start no process here
    // to look for the last owner.
    let done = host.submit_to("other", &device, "done", json!("[count]"));
    host.until(&device, &done, "task.complete");
    device.kill();
    host.ask(json!(["lose"]));
    let lost = host.heard(&done).len();
    device.start(None);
    let end = Instant::now() + LONG;
    while !host.heard(&done)[lost..]
        .iter()
        .any(|message| message["type"] == "task.complete")
    {
        assert!(Instant::now() < end, "{}", device.log());
        sleep(Duration::from_millis(100));
    }
    let mut read = json!([host.read(&device, &at_work), host.read(&device, &done)]);
    // How often it tried before depends on the time. This device then sends the claim and the start
    // again, because they could have been lost with it, and the Host accepts a repetition.
    let messages = read[1]["messages"].as_array_mut().unwrap();
    let mut known = Vec::new();
    messages.retain(|message| {
        let is_new = message.get("lost").is_none() && !known.contains(&message["type"]);
        known.push(message["type"].clone());
        is_new
    });
    read
}
