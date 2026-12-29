#![allow(clippy::unwrap_used)]

mod stage;
mod tool_stage;

use byok_platform::process_tree::ProcessTrees;
use byok_runtime::{FileRoot, McpServer, ProviderKey};
use byok_worker::tools::{Answer, Tools, definitions};
use serde_json::{Value, json};
use stage::Stage;
use std::cell::OnceCell;
use std::fs;
use std::future::{Future, pending};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tool_stage::{launch, run_actor};

struct Scene {
    stage: Stage,
    tools: Arc<Tools>,
    _directory: tempfile::TempDir,
}

fn scene() -> Scene {
    scene_with(None)
}

/// The paths of the scope are on the stage, with whether they can be written.
fn scene_with(scope: Option<&[(&str, bool)]>) -> Scene {
    scene_of(scope, true)
}

fn scene_of(scope: Option<&[(&str, bool)]>, without_asking: bool) -> Scene {
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(directory.path().to_owned());
    let mut launch = launch(&stage);
    launch.without_asking = without_asking;
    launch.env.insert("HOME".into(), stage.0.clone().into());
    fs::create_dir(stage.path("out")).unwrap();
    let root = |(path, writable): &(&str, bool)| {
        let (path, writable) = (stage.path(path), *writable);
        fs::create_dir_all(&path).unwrap();
        FileRoot { path, writable }
    };
    launch.file_scope = scope.map(|roots| roots.iter().map(root).collect());
    let trees = Arc::new(ProcessTrees::open(&stage.path("records")).unwrap());
    let tools = Tools::open(&launch, trees).unwrap();
    Scene {
        stage,
        tools: Arc::new(tools),
        _directory: directory,
    }
}

impl Scene {
    fn path(&self, name: &str) -> PathBuf {
        self.stage.path("workspace").join(name)
    }

    async fn call(&self, name: &str, arguments: Value) -> Answer {
        self.tools.call(name, arguments, pending()).await
    }

    async fn ok(&self, name: &str, arguments: Value) -> String {
        let answer = self.call(name, arguments).await;
        assert!(!answer.failed, "{}", answer.text);
        answer.text
    }

    async fn failed(&self, name: &str, arguments: Value) -> String {
        let answer = self.call(name, arguments).await;
        assert!(answer.failed, "{}", answer.text);
        answer.text
    }

    /// Runs the command of an actor in the background, until its child is up.
    async fn start(
        &self,
        cancelled: impl Future<Output = ()> + Send + 'static,
    ) -> tokio::task::JoinHandle<Answer> {
        let tools = self.tools.clone();
        let arguments = json!({ "command": run_actor("parent") });
        let call = tokio::spawn(async move { tools.call("bash", arguments, cancelled).await });
        // The wait below blocks the thread, which may be the only one.
        tokio::task::yield_now().await;
        self.stage
            .until("the child is up", || self.stage.is_up("child"));
        assert!(!self.stage.is_dead("parent") && !self.stage.is_dead("child"));
        call
    }

    /// Runs a command with a time limit on a clock that stands still until the command is `ready`.
    /// So it does not matter how busy the machine is. The clock of the test must be paused.
    async fn out_of_time(&self, command: &str, ready: impl Fn() -> bool) -> String {
        let call = self.failed("bash", json!({ "command": command, "timeout": 3 }));
        let clock = async {
            let start = Instant::now();
            while !ready() {
                assert!(start.elapsed() < stage::LONG, "timed out before {command}");
                std::thread::sleep(Duration::from_millis(5));
                tokio::task::yield_now().await;
            }
            tokio::time::advance(Duration::from_secs(4)).await;
        };
        tokio::join!(call, clock).0
    }

    /// The proof was given, so nothing may be left. Only Windows releases a lock later.
    fn assert_gone(&self, actors: &[&str]) {
        let gone = || actors.iter().all(|actor| self.stage.is_dead(actor));
        if cfg!(windows) {
            self.stage.until("the processes are gone", gone);
        }
        assert!(gone(), "a process still runs");
    }
}

/// Arguments that use `path` with a file tool.
fn with_path(tool: &str, path: &str) -> Value {
    match tool {
        "write" => json!({ "path": path, "content": "changed" }),
        "edit" => {
            json!({ "path": path, "edits": [{ "oldText": "secret", "newText": "changed" }] })
        }
        _ => json!({ "path": path }),
    }
}

fn link(to: &Path, at: &Path) {
    #[cfg(unix)]
    std::os::unix::fs::symlink(to, at).unwrap();
    #[cfg(windows)]
    if to.is_dir() {
        std::os::windows::fs::symlink_dir(to, at).unwrap();
    } else {
        std::os::windows::fs::symlink_file(to, at).unwrap();
    }
}

/// The bytes of a file in `cases.json`.
fn contents(file: &Value) -> Vec<u8> {
    if let Some(text) = file.as_str() {
        return text.into();
    }
    if let Some(piece) = file["repeat"].as_str() {
        return piece
            .repeat(file["times"].as_u64().unwrap() as usize)
            .into();
    }
    let hex = file["hex"].as_str().unwrap();
    let byte = |at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap();
    let mut bytes: Vec<u8> = (0..hex.len()).step_by(2).map(byte).collect();
    bytes.resize(
        bytes.len() + file["zeros"].as_u64().unwrap_or(0) as usize,
        0,
    );
    bytes
}

/// As the generator writes a text.
fn short(text: &str) -> Value {
    let count = text.chars().count();
    if count <= 1000 {
        return text.into();
    }
    json!({
        "bytes": text.len(),
        "start": text.chars().take(200).collect::<String>(),
        "end": text.chars().skip(count - 300).collect::<String>(),
    })
}

/// The arguments are shown in the order of the model there, and in that of the alphabet here.
fn sorted(text: &Value) -> Value {
    let parts = text.as_str().and_then(|text| {
        let (before, arguments) = text.split_once("Received arguments:\n")?;
        Some(json!([
            before,
            serde_json::from_str::<Value>(arguments).ok()?
        ]))
    });
    parts.unwrap_or_else(|| text.clone())
}

/// See `pi_golden/README.md`.
#[tokio::test(flavor = "multi_thread")]
async fn every_answer_is_the_one_of_pi() {
    let golden: Value = serde_json::from_str(include_str!("pi_golden/cases.json")).unwrap();
    let mut different = Vec::new();
    for case in golden["cases"].as_array().unwrap() {
        if cfg!(windows) && case["only"] == "unix" {
            continue;
        }
        let directory = tempfile::tempdir().unwrap();
        let stage = Stage(directory.path().canonicalize().unwrap());
        // Not every program takes the `\\?\` that Windows puts in front.
        let place = stage.0.to_str().unwrap().replace(r"\\?\", "");
        let stage = Stage(place.clone().into());
        for directory in ["work", "out"] {
            fs::create_dir(stage.path(directory)).unwrap();
        }
        for (path, file) in case["files"].as_object().unwrap() {
            let path = stage.path(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, contents(file)).unwrap();
        }
        let mut launch = launch(&stage);
        launch.cwd = stage.path("work");
        launch.env.insert("HOME".into(), place.clone().into());
        launch.env.insert("LC_ALL".into(), "C".into());
        let trees = Arc::new(ProcessTrees::open(&stage.path("records")).unwrap());
        let tools = Tools::open(&launch, trees).unwrap();
        let mut arguments = case["arguments"].clone();
        if let Some(Value::String(path)) = arguments.get_mut("path") {
            *path = path.replace("{stage}", &place);
        }
        let name = case["tool"].as_str().unwrap();
        let answer = tools.call(name, arguments, pending()).await;

        let text = answer.text.replace(&place, "{stage}");
        let text = if cfg!(windows) {
            text.replace('\\', "/")
        } else {
            text
        };
        let text = text.replace("{stage}/scratch/pi-bash-0.log", "{saved}");
        let mut found = json!({ "failed": answer.failed, "text": sorted(&short(&text)) });
        let mut expected = json!({ "failed": case["failed"], "text": sorted(&case["text"]) });
        if let Some(image) = &answer.image {
            found["image"] = image.mime_type.into();
        }
        if let Some(image) = case.get("image") {
            expected["image"] = image.clone();
        }
        for (path, content) in case["after"].as_object().into_iter().flatten() {
            expected["after"] = content.clone();
            found["after"] = fs::read_to_string(stage.path(path)).ok().into();
        }
        if let Some(next) = case.get("next") {
            let command = json!({ "command": next["command"] });
            let answer = tools.call(name, command, pending()).await;
            found["next"] = json!([answer.failed, answer.text]);
            expected["next"] = json!([next["failed"], next["text"]]);
        }
        tools.close(stage::LONG).await.unwrap();
        if found != expected {
            let arguments = &case["arguments"];
            different.push(format!(
                "{name} {arguments}\n  found    {found}\n  expected {expected}"
            ));
        }
    }
    assert!(different.is_empty(), "{}", different.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_definitions_do_not_depend_on_the_session() {
    let describe = || format!("{:?}", definitions());
    let first = scene();
    let before = describe();
    let write = json!({ "path": "a", "content": "a" });
    first.ok("write", write).await;
    let second = scene_with(Some(&[("workspace", true)]));
    assert_eq!(before, describe());
    for scene in [&first, &second] {
        assert!(!before.contains(scene.stage.0.file_name().unwrap().to_str().unwrap()));
    }
}

/// A reader sees the old file or the new one, and never a part of either.
#[tokio::test(flavor = "multi_thread")]
async fn reads_run_side_by_side_and_next_to_a_change() {
    let readers: Vec<_> = definitions()
        .iter()
        .filter(|tool| tool.reads_only)
        .map(|tool| tool.name.as_str())
        .collect();
    assert_eq!(readers, ["read", "web_fetch"]);
    let scene = Arc::new(scene());
    let contents = ["a", "b"].map(|letter| format!("{}\n", letter.repeat(400)).repeat(100));
    let write = |content: &str| json!({ "path": "d/note", "content": content });
    scene.ok("write", write(&contents[0])).await;
    let mut reads = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let (scene, contents) = (scene.clone(), contents.clone());
        reads.spawn(async move {
            for _ in 0..20 {
                let text = scene.ok("read", json!({ "path": "d/note" })).await;
                assert!(contents.contains(&text));
            }
        });
    }
    for number in 0..20 {
        scene.ok("write", write(&contents[number % 2])).await;
    }
    while let Some(read) = reads.join_next().await {
        read.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_scope_every_path_can_be_used_also_through_a_link() {
    let scene = scene();
    let note = scene.stage.path("out/note");
    link(&scene.stage.path("out"), &scene.path("directory-link"));
    link(&note, &scene.path("file-link"));
    let absolute = note.to_str().unwrap().to_owned();
    for path in [
        &*absolute,
        "../out/note",
        "directory-link/note",
        "file-link",
        "~/out/note",
    ] {
        fs::write(&note, "secret").unwrap();
        assert_eq!(scene.ok("read", with_path("read", path)).await, "secret");
        for tool in ["edit", "write"] {
            scene.ok(tool, with_path(tool, path)).await;
            assert_eq!(fs::read(&note).unwrap(), b"changed", "{tool} {path}");
            fs::write(&note, "secret").unwrap();
        }
    }
    assert!(scene.path("file-link").is_symlink());
    fs::remove_file(&note).unwrap();
    let text = scene.failed("write", with_path("write", "file-link")).await;
    assert!(text.contains("ENOENT") && !note.exists(), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_no_command_and_changes_nothing_outside_when_the_user_wants_to_be_asked() {
    let scene = scene_of(None, false);
    let outside = scene.stage.path("out/note");
    fs::write(&outside, "secret").unwrap();
    link(&scene.stage.path("out"), &scene.path("directory-link"));
    link(&outside, &scene.path("file-link"));
    let absolute = outside.to_str().unwrap().to_owned();
    for path in [
        &*absolute,
        "../out/note",
        "../out/new/note",
        "~/out/note",
        "../scratch/note",
        "directory-link/note",
        "directory-link/new/note",
        "file-link",
    ] {
        for tool in ["edit", "write"] {
            let text = scene.failed(tool, with_path(tool, path)).await;
            let says = "The user of this device does not let agents write outside";
            assert!(text.starts_with(says), "{tool} {path}: {text}");
        }
    }
    // Another name of the working folder, as another letter case is on some volumes.
    link(&scene.stage.path("workspace"), &scene.stage.path("alias"));
    let alias = scene.stage.path("alias/new/note");
    let write = with_path("write", alias.to_str().unwrap());
    let text = scene.failed("write", write).await;
    assert!(
        text.ends_with("Use a path relative to that folder."),
        "{text}"
    );
    assert!(!alias.exists());
    for path in [&*absolute, "directory-link/note", "file-link"] {
        assert_eq!(scene.ok("read", with_path("read", path)).await, "secret");
    }
    fs::write(scene.stage.path("long"), "x".repeat(60 * 1024)).unwrap();
    let text = scene.ok("read", json!({ "path": "../long" })).await;
    assert_eq!(text, "[Line 1 is 60.0KB, exceeds 50.0KB limit]");
    let text = scene
        .failed("bash", json!({ "command": "touch ran" }))
        .await;
    assert_eq!(
        text,
        "The user of this device does not let agents run commands without asking. To see what is in \
         a folder, read the folder."
    );
    assert!(!scene.path("ran").exists());
    assert_eq!(
        fs::read_dir(scene.stage.path("out")).unwrap().count(),
        1,
        "something is new"
    );
    assert_eq!(fs::read(&outside).unwrap(), b"secret");

    let inside = scene.path("note").to_str().unwrap().to_owned();
    for path in ["new/deep/note", &inside] {
        scene.ok("write", with_path("write", path)).await;
        assert_eq!(fs::read(scene.path(path)).unwrap(), b"changed");
    }
    fs::write(&inside, "secret").unwrap();
    scene.ok("edit", with_path("edit", "note")).await;
    assert_eq!(fs::read(&inside).unwrap(), b"changed");
}

/// A hook in `.git` runs when the user next uses `git` there, and Codex reads skills in `.agents`.
#[tokio::test(flavor = "multi_thread")]
async fn writes_in_git_and_agents_only_when_the_user_or_the_host_lets_it() {
    let refused = [
        ".git/hooks/pre-commit",
        ".git/new/deep/note",
        "sub/.GIT/config",
        "worktree/.git",
        ".agents/skills/x/SKILL.md",
        // APFS takes the long s for an s, and HFS+ ignores the character of no width.
        ".agent\u{17f}/skills/x/SKILL.md",
        ".g\u{200c}it/config",
        // The short names of Windows, which a FAT volume has on Linux too.
        "GIT~1/config",
        "AGENTS~1/skills/x/SKILL.md",
        // exFAT on macOS takes these for the dot and for nothing.
        "\u{f029}git/config",
        ".git\u{f000}/config",
        // Windows and FAT drop the dot at the end.
        ".git./config",
        ".agents./skills/x/SKILL.md",
    ];
    let allowed = [".gitignore", ".github/x.yml", "agents/x.md"];
    for without_asking in [false, true] {
        let scene = scene_of(None, without_asking);
        for path in [".git/hooks/pre-commit", "worktree/.git"] {
            fs::create_dir_all(scene.path(path).parent().unwrap()).unwrap();
            fs::write(scene.path(path), "secret").unwrap();
        }
        let absolute = scene.path(".git/config").to_str().unwrap().to_owned();
        for path in refused.into_iter().chain([&*absolute]) {
            if without_asking {
                scene.ok("write", with_path("write", path)).await;
                continue;
            }
            let before = fs::read(scene.path(path)).ok();
            for tool in ["edit", "write"] {
                let text = scene.failed(tool, with_path(tool, path)).await;
                assert_eq!(
                    text,
                    format!(
                        "The user of this device does not let agents write in .git or .agents \
                         without asking, so {path} was not changed."
                    )
                );
            }
            assert_eq!(fs::read(scene.path(path)).ok(), before, "{path}");
        }
        assert_eq!(scene.path(".agents").exists(), without_asking);
        for path in allowed {
            scene.ok("write", with_path("write", path)).await;
        }
        scene.ok("read", with_path("read", ".git/hooks")).await;
    }
    let scene = scene_with(Some(&[("workspace", true)]));
    scene.ok("write", with_path("write", ".git/config")).await;
}

/// Pi refuses to read a folder.
#[tokio::test(flavor = "multi_thread")]
async fn a_folder_is_read_as_its_entries() {
    for without_asking in [false, true] {
        let scene = scene_of(None, without_asking);
        fs::create_dir_all(scene.path("d/sub/deep")).unwrap();
        for name in ["b", "a", ".hidden"] {
            fs::write(scene.path("d").join(name), "secret").unwrap();
        }
        link(&scene.stage.path("out"), &scene.path("d/link"));
        let read = async |arguments: Value| scene.ok("read", arguments).await;
        let all = read(json!({ "path": "d" })).await;
        assert_eq!(all, ".hidden\na\nb\nlink\nsub/");
        let part = read(json!({ "path": "d", "offset": 2, "limit": 2 })).await;
        let note = "[2 more lines in file. Use offset=4 to continue.]";
        assert_eq!(part, format!("a\nb\n\n{note}"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folder_with_many_entries_is_cut_like_a_file() {
    let scene = scene();
    let folder = scene.path("d");
    fs::create_dir(&folder).unwrap();
    for number in 0..2003 {
        fs::write(folder.join(format!("{number:04}")), "").unwrap();
    }
    fs::create_dir(folder.join("2003")).unwrap();
    let text = scene.ok("read", json!({ "path": "d" })).await;
    let end = "\n1999\n\n[Showing lines 1-2000 of 2004. Use offset=2001 to continue.]";
    assert!(text.starts_with("0000\n0001\n") && text.ends_with(end));
    let rest = scene
        .ok("read", json!({ "path": "d", "offset": 2001 }))
        .await;
    assert_eq!(rest, "2000\n2001\n2002\n2003/");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scope_keeps_the_file_tools_inside() {
    let scene = scene_with(Some(&[("workspace", true), ("out", false)]));
    let secret = scene.stage.path("private");
    fs::create_dir(&secret).unwrap();
    // Its name begins like that of a root.
    fs::create_dir(scene.stage.path("workspace-2")).unwrap();
    for path in [
        "private/note",
        "workspace-2/note",
        "out/note",
        "workspace/note",
    ] {
        fs::write(scene.stage.path(path), "secret").unwrap();
    }
    link(&secret, &scene.path("directory-link"));
    link(&secret.join("note"), &scene.path("file-link"));
    // It leads to a place inside, but what it leads to can change.
    link(&scene.path("note"), &scene.path("inner-link"));
    let absolute = secret.join("note").to_str().unwrap().to_owned();
    let outside = [
        (&*absolute, "outside_scope"),
        ("../private/note", "outside_scope"),
        ("../private/new/note", "outside_scope"),
        ("../workspace-2/note", "outside_scope"),
        ("~/private/note", "outside_scope"),
        ("directory-link/note", "symlink"),
        ("directory-link/new/note", "symlink"),
        ("file-link", "symlink"),
        ("inner-link", "symlink"),
    ];
    for (path, reason) in outside {
        for tool in ["read", "edit", "write"] {
            let text = scene.failed(tool, with_path(tool, path)).await;
            let denied = text.starts_with("file_scope_denied: ") && text.contains(reason);
            assert!(denied, "{tool} {path}: {text}");
        }
    }
    for (path, reason) in [
        ("..", "outside_scope"),
        ("../private", "outside_scope"),
        ("directory-link", "symlink"),
    ] {
        let text = scene.failed("read", with_path("read", path)).await;
        let denied = text.starts_with("file_scope_denied: ") && text.contains(reason);
        assert!(denied, "{path}: {text}");
    }
    for (path, entries) in [
        (".", "directory-link\nfile-link\ninner-link\nnote"),
        ("../out", "note"),
    ] {
        assert_eq!(scene.ok("read", with_path("read", path)).await, entries);
    }
    let inside = scene.path("note").to_str().unwrap().to_owned();
    for path in ["../out/note", "note", &inside] {
        assert_eq!(scene.ok("read", with_path("read", path)).await, "secret");
    }
    for path in ["../out/note", "../scratch/note"] {
        for tool in ["edit", "write"] {
            let text = scene.failed(tool, with_path(tool, path)).await;
            assert!(text.contains("read_only"), "{tool} {path}: {text}");
        }
    }
    scene.ok("edit", with_path("edit", "note")).await;
    scene.ok("write", with_path("write", "new/deep/note")).await;
    assert_eq!(fs::read(scene.path("note")).unwrap(), b"changed");
    assert_eq!(fs::read(scene.path("new/deep/note")).unwrap(), b"changed");
    for path in ["private", "out", "workspace-2"] {
        let directory = scene.stage.path(path);
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 1);
        assert_eq!(fs::read(directory.join("note")).unwrap(), b"secret");
    }
    // What was too long for an answer can be read where the answer says.
    let command = json!({ "command": "printf 'x\\n%.0s' {1..2001}" });
    let text = scene.ok("bash", command).await;
    let (_, saved) = text.split_once("Full output: ").unwrap();
    let saved = json!({ "path": saved.trim_end_matches(']'), "offset": 2001 });
    assert_eq!(scene.ok("read", saved).await, "x\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_root_in_a_writable_one_stays_read_only_in_every_spelling() {
    let scene = scene_with(Some(&[
        ("workspace/a kept directory", false),
        ("workspace", true),
    ]));
    let note = scene.path("a kept directory/note");
    fs::write(&note, "secret").unwrap();
    // Which of the last two lead there depends on the volume.
    for path in ["a kept directory", "A KEPT DIRECTORY", "AKEPTD~1"] {
        let path = format!("{path}/note");
        let leads_there = scene.path(&path).exists();
        for tool in ["edit", "write"] {
            let answer = scene.call(tool, with_path(tool, &path)).await;
            assert!(!leads_there || answer.text.contains("read_only"), "{path}");
        }
        assert_eq!(fs::read(&note).unwrap(), b"secret");
    }
}

/// The link takes the place of the directory again and again while the tools use it.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_link_that_is_swapped_in_during_a_call_leads_nowhere() {
    let scene = scene_with(Some(&[("workspace", true)]));
    let outside = scene.stage.path("out");
    fs::write(outside.join("note"), "secret").unwrap();
    fs::write(outside.join("a secret name"), "").unwrap();
    let done = Arc::new(AtomicBool::new(false));
    let swapping = std::thread::spawn({
        let (directory, aside) = (scene.path("d"), scene.path("aside"));
        let (outside, done) = (outside.clone(), done.clone());
        move || {
            // The tools make the directory again when it is missing, so each step can fail.
            while !done.load(Ordering::Relaxed) {
                let _ = fs::rename(&directory, &aside);
                let _ = fs::remove_dir_all(&aside);
                let _ = std::os::unix::fs::symlink(&outside, &directory);
                std::thread::sleep(Duration::from_millis(3));
                let _ = fs::remove_file(&directory);
                let _ = fs::create_dir(&directory);
                std::thread::sleep(Duration::from_millis(17));
            }
        }
    });

    let deadline = Instant::now() + stage::LONG;
    // How often each tool found the directory, and how often it did not.
    let mut counts = [[0; 2]; 3];
    while counts.iter().flatten().any(|count| *count < 20) {
        assert!(Instant::now() < deadline, "{counts:?}");
        let calls = [("write", "d/note"), ("read", "d/note"), ("read", "d")];
        for ((tool, path), counts) in calls.into_iter().zip(&mut counts) {
            let answer = scene.call(tool, with_path(tool, path)).await;
            assert!(!answer.text.contains("secret"), "{tool}: {}", answer.text);
            counts[usize::from(answer.failed)] += 1;
        }
    }
    done.store(true, Ordering::Relaxed);
    swapping.join().unwrap();
    assert_eq!(fs::read_dir(&outside).unwrap().count(), 2);
    assert_eq!(fs::read(outside.join("note")).unwrap(), b"secret");
}

#[tokio::test(flavor = "multi_thread")]
async fn edits_at_the_same_time_all_take_effect() {
    let scene = Arc::new(scene());
    let words: Vec<String> = (0..20).map(|number| format!("word-{number};")).collect();
    fs::write(scene.path("note"), words.concat()).unwrap();
    let mut edits = tokio::task::JoinSet::new();
    for old in words {
        let scene = scene.clone();
        edits.spawn(async move {
            let new = old.to_uppercase();
            let edit = json!({ "path": "note", "edits": [{ "oldText": old, "newText": new }] });
            scene.ok("edit", edit).await;
        });
    }
    while let Some(edit) = edits.join_next().await {
        edit.unwrap();
    }
    let note = fs::read_to_string(scene.path("note")).unwrap();
    assert!(note.matches("WORD-").count() == 20, "{note}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_edit_keeps_what_somebody_else_wrote_meanwhile() {
    let scene = Arc::new(scene());
    let note = scene.path("note");
    let deadline = Instant::now() + stage::LONG;
    // Until the change falls between the read and the write of the edit, which takes long here.
    for wait in [20, 50, 100, 200, 400].into_iter().cycle() {
        assert!(Instant::now() < deadline, "no edit was disturbed");
        fs::write(&note, "secret\n".to_owned() + &"line\n".repeat(400_000)).unwrap();
        let edit = tokio::spawn({
            let scene = scene.clone();
            async move { scene.call("edit", with_path("edit", "note")).await }
        });
        tokio::time::sleep(Duration::from_millis(wait)).await;
        let mut file = fs::OpenOptions::new().append(true).open(&note).unwrap();
        file.write_all(b"theirs").unwrap();
        drop(file);
        let answer = edit.await.unwrap();
        assert!(fs::read(&note).unwrap().ends_with(b"theirs"));
        if answer.failed {
            assert!(
                answer.text.contains("Somebody else changed"),
                "{}",
                answer.text
            );
            assert!(fs::read(&note).unwrap().starts_with(b"secret"));
            break;
        }
    }
}

/// To open one would wait for somebody at the other end.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_pipe_is_not_opened() {
    let scene = scene();
    scene.ok("bash", json!({ "command": "mkfifo pipe" })).await;
    for tool in ["read", "edit", "write"] {
        let text = scene.failed(tool, with_path(tool, "pipe")).await;
        assert!(text.contains("not a regular file"), "{tool}: {text}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_is_too_large_is_refused() {
    let scene = scene();
    for (name, start) in [
        ("text", b"secret".as_slice()),
        ("image", b"\x89PNG\r\n\x1a\n\0\0\0\x0dIHDR"),
    ] {
        fs::write(scene.path(name), start).unwrap();
        let file = fs::OpenOptions::new().write(true).open(scene.path(name));
        file.unwrap().set_len(32 * 1024 * 1024 + 1).unwrap();
    }
    for (tool, path) in [("edit", "text"), ("read", "image")] {
        let text = scene.failed(tool, with_path(tool, path)).await;
        assert!(text.contains("larger than 32.0MB"), "{text}");
    }
}

/// Pi would write U+FFFD in the place of every byte that it cannot read.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_is_not_utf8_is_not_edited() {
    let scene = scene();
    let bytes = b"secret \xe9\n";
    fs::write(scene.path("latin"), bytes).unwrap();
    let text = scene.failed("edit", with_path("edit", "latin")).await;
    assert!(text.contains("not UTF-8"), "{text}");
    assert_eq!(fs::read(scene.path("latin")).unwrap(), bytes);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_gets_the_environment_of_the_launch_without_a_key() {
    const KEY: &str = "key-5b1d";
    const URL: &str = "http://127.0.0.1:1/capability-77aa";
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(directory.path().to_owned());
    let mut launch = launch(&stage);
    launch.provider_key = Some(ProviderKey::new(KEY.into()));
    launch.mcp_servers = vec![McpServer {
        name: "host".into(),
        url: URL.into(),
    }];
    for (name, value) in [
        ("KEEP", "kept"),
        ("KEY", KEY),
        ("ALL", &format!("a {URL} b")),
    ] {
        launch.env.insert(name.into(), value.into());
    }
    let trees = Arc::new(ProcessTrees::open(&stage.path("records")).unwrap());
    let tools = Tools::open(&launch, trees).unwrap();
    let arguments = json!({ "command": run_actor("starter") });
    let answer = tools.call("bash", arguments, pending()).await;
    assert!(!answer.failed, "{}", answer.text);
    let env = fs::read_to_string(stage.path("starter.env")).unwrap();
    assert!(env.contains("\"KEEP\"=\"kept\""), "{env}");
    // Cargo sets the last one for this process.
    for secret in [KEY, URL, "CARGO_MANIFEST_DIR"] {
        assert!(!env.contains(secret), "{env}");
    }
    assert!(!format!("{tools:?}").contains("kept"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_a_command_leaves_behind_answers_the_next_one_until_the_end() {
    let scene = scene();
    let server = format!("{} >server.log 2>&1 &", run_actor("server"));
    scene.ok("bash", json!({ "command": server })).await;
    // Cancelling another call does not touch it.
    let (cancel, cancelled) = tokio::sync::oneshot::channel::<()>();
    let cancelled = async {
        let _ = cancelled.await;
    };
    let call = scene.start(cancelled).await;
    cancel.send(()).unwrap();
    call.await.unwrap();
    scene.assert_gone(&["parent", "child"]);
    let client = json!({ "command": run_actor("client") });
    let text = scene.ok("bash", client).await;
    assert!(text.contains("the server says hello"), "{text}");
    assert!(!scene.stage.is_dead("server"));

    scene.tools.close(stage::LONG).await.unwrap();
    scene.assert_gone(&["server"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_so_many_commands_leave_processes_behind() {
    let scene = scene();
    // The next call finds that these have ended.
    scene.ok("bash", json!({ "command": "sleep 0.3 &" })).await;
    let sleeping = json!({ "command": "sleep 250 & echo started" });
    let mut left = 0;
    let text = loop {
        let answer = scene.call("bash", sleeping.clone()).await;
        if answer.failed {
            break answer.text;
        }
        left += 1;
        assert!(left <= 32);
    };
    assert_eq!(left, 32, "{text}");
    assert!(text.starts_with("started\n\n\nThe background processes of this command were ended"));
    // Other commands still work.
    scene.ok("bash", json!({ "command": "echo a" })).await;
    if cfg!(unix) {
        let records = fs::read_dir(scene.stage.path("records")).unwrap();
        let paths = records.map(|entry| entry.unwrap().path());
        let trees = paths.filter(|path| path.extension() == Some("tree".as_ref()));
        assert_eq!(trees.count(), 32);
    }
    scene.tools.close(stage::LONG).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_command_line_arrives_whole() {
    let scene = scene();
    // Windows cuts such a line without a word when it is an argument.
    let command = format!("printf %s '{}' | wc -c", "x".repeat(20_000));
    let text = scene.ok("bash", json!({ "command": command })).await;
    assert_eq!(text.trim(), "20000");
}

#[tokio::test(start_paused = true)]
async fn endless_output_does_not_hold_up_the_end() {
    let scene = scene();
    // The tool makes it for an output that is too long for an answer.
    let is_long = || scene.stage.path("scratch").join("pi-bash-0.log").exists();
    let text = scene.out_of_time("yes", is_long).await;
    assert!(text.contains("[Showing lines "), "{text}");
    assert!(text.ends_with("Command timed out after 3 seconds"));

    // The shell exits while `yes` writes. The other process sees when that has been noticed.
    let command = "yes & \
        (while kill -0 $$; do sleep 0.01; done; touch exited) >/dev/null 2>&1 & \
        until [ -e exit ]; do sleep 0.01; done; exit 5";
    // The tool can see it later than the other process, and nothing shows when it has.
    let seen = OnceCell::new();
    let has_exited = || {
        if scene.stage.path("scratch").join("pi-bash-1.log").exists() {
            fs::write(scene.path("exit"), "").unwrap();
        }
        scene.path("exited").exists()
            && seen.get_or_init(Instant::now).elapsed() > Duration::from_millis(500)
    };
    let text = scene.out_of_time(command, has_exited).await;
    let (_, end) = text
        .split_once("Command timed out after 3 seconds. ")
        .unwrap_or_else(|| panic!("{text}"));
    assert!(
        end.starts_with("The shell exited with code 5 after "),
        "{end}"
    );
    assert!(
        end.ends_with("background processes it started kept writing output until the timeout.")
    );
}

#[tokio::test(start_paused = true)]
async fn a_command_that_runs_out_of_time_ends_with_its_tree() {
    let scene = scene();
    let is_up = || scene.stage.is_up("child");
    let text = scene.out_of_time(&run_actor("parent"), is_up).await;
    scene.assert_gone(&["parent", "child"]);
    assert!(text.contains("timed out after 3 seconds"), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_command_ends_with_its_tree() {
    let scene = scene();
    let (cancel, cancelled) = tokio::sync::oneshot::channel::<()>();
    let cancelled = async {
        let _ = cancelled.await;
    };
    let call = scene.start(cancelled).await;
    cancel.send(()).unwrap();
    let answer = call.await.unwrap();
    scene.assert_gone(&["parent", "child"]);
    assert!(answer.failed && answer.text.ends_with("Command aborted"));

    // A call that is cancelled before it starts does nothing.
    let arguments = json!({ "path": "note", "content": "late" });
    let answer = scene.tools.call("write", arguments, async {}).await;
    assert!(answer.failed && !scene.path("note").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_whose_caller_is_gone_ends_with_its_tree() {
    let scene = scene();
    let call = scene.start(pending()).await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    // Nobody can get an answer, but the end of the session waits for it.
    scene.tools.close(stage::LONG).await.unwrap();
    scene.assert_gone(&["parent", "child"]);
}

#[tokio::test(start_paused = true)]
async fn closing_ends_every_command_and_refuses_the_next_call() {
    let scene = scene();
    let call = scene.start(pending()).await;
    // Without the time for it there is no proof, but the end goes on. The call cannot come to its end
    // before this answers: there is one thread, and the clock stands still.
    scene.tools.close(Duration::ZERO).await.unwrap_err();
    tokio::time::resume();
    let start = Instant::now();
    scene.tools.close(stage::LONG).await.unwrap();
    scene.assert_gone(&["parent", "child"]);
    assert!(start.elapsed() < Duration::from_secs(60));
    assert!(call.await.unwrap().failed);
    let text = scene
        .failed("write", json!({ "path": "note", "content": "late" }))
        .await;
    assert!(text == "Operation aborted" && !scene.path("note").exists());
    scene.tools.close(stage::LONG).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn todo_keeps_isolated_session_state_and_returns_details() {
    let first = scene();
    let second = scene();

    let created = first
        .call(
            "todo",
            json!({
                "action": "create",
                "tasks": [
                    { "subject": "One" },
                    { "subject": "Two" },
                    { "subject": "Three" }
                ]
            }),
        )
        .await;
    assert!(!created.failed, "{}", created.text);
    let details = created.details.as_ref().unwrap();
    assert_eq!(details["tasks"].as_array().unwrap().len(), 3);

    // Second session has an independent todo store.
    assert_eq!(
        second.ok("todo", json!({ "action": "list" })).await,
        "No tasks"
    );

    // Malformed call fails closed without mutating state.
    let bad = first
        .call(
            "todo",
            json!({ "action": "update", "id": 1, "status": "bogus" }),
        )
        .await;
    assert!(bad.failed && bad.details.is_none(), "{bad:?}");
    let listed = first.ok("todo", json!({ "action": "list" })).await;
    assert!(listed.contains("[pending] #1 One"), "{listed}");

    first.tools.close(stage::LONG).await.unwrap();
    second.tools.close(stage::LONG).await.unwrap();
}

#[test]
fn actor() {
    tool_stage::enter();
}
