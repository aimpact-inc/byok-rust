#![allow(clippy::unwrap_used)]

mod stage;
mod tool_stage;

use byok_platform::process_tree::ProcessTrees;
use byok_runtime::{McpServer, ProviderKey};
use byok_worker::tools::{Answer, Tools, definitions};
use serde_json::{Value, json};
use stage::Stage;
use std::fs;
use std::future::{Future, pending};
use std::path::Path;
use std::sync::Arc;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tool_stage::{launch, run_actor};

const FILE_TOOLS: [&str; 5] = [
    "read_file",
    "write_file",
    "edit_file",
    "list_files",
    "search_files",
];

struct Scene {
    stage: Stage,
    tools: Arc<Tools>,
    _directory: tempfile::TempDir,
}

fn scene() -> Scene {
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(directory.path().canonicalize().unwrap());
    let trees = Arc::new(ProcessTrees::open(&stage.path("records")).unwrap());
    let tools = Tools::open(&launch(&stage), trees).unwrap();
    Scene {
        stage,
        tools: Arc::new(tools),
        _directory: directory,
    }
}

impl Scene {
    fn path(&self, name: &str) -> std::path::PathBuf {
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
    fn start(
        &self,
        cancelled: impl Future<Output = ()> + Send + 'static,
        more: Value,
    ) -> tokio::task::JoinHandle<Answer> {
        let tools = self.tools.clone();
        let mut arguments = json!({ "command": run_actor("parent") });
        arguments
            .as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        let call =
            tokio::spawn(async move { tools.call("run_command", arguments, cancelled).await });
        self.stage
            .until("the child is up", || self.stage.is_up("child"));
        assert!(!self.stage.is_dead("parent") && !self.stage.is_dead("child"));
        call
    }

    /// The call has returned, so nothing may be left. Only Windows releases a lock later.
    fn assert_gone(&self) {
        let gone = || self.stage.is_dead("parent") && self.stage.is_dead("child");
        if cfg!(windows) {
            self.stage.until("the processes are gone", gone);
        }
        assert!(gone(), "a process still runs");
    }
}

/// Arguments that use `path` with a file tool.
fn with_path(tool: &str, path: &str) -> Value {
    match tool {
        "write_file" => json!({ "path": path, "content": "changed" }),
        "edit_file" => {
            json!({ "path": path, "edits": [{ "old_text": "secret", "new_text": "changed" }] })
        }
        "search_files" => json!({ "path": path, "pattern": "." }),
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

#[tokio::test(flavor = "multi_thread")]
async fn every_schema_says_what_its_tool_takes() {
    let scene = scene();
    for tool in definitions() {
        // What pi-runtime accepts.
        assert!(tool.description.len() <= 8 * 1024);
        let mut arguments = json!({});
        for (name, property) in tool.input_schema["properties"].as_object().unwrap() {
            arguments[name] = match property["type"].as_str().unwrap() {
                "string" => json!("x"),
                "boolean" => json!(true),
                "integer" => property["maximum"].as_u64().unwrap_or(1).into(),
                "array" => json!([{ "old_text": "x", "new_text": "y" }]),
                other => panic!("{other}"),
            };
        }
        let answer = scene.call(tool.name, arguments.clone()).await;
        assert!(!answer.text.contains("arguments"), "{}", answer.text);
        arguments["other"] = json!(1);
        let text = scene.failed(tool.name, arguments).await;
        assert!(text.contains("unknown field `other`"), "{text}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_definitions_do_not_depend_on_the_session() {
    let first = scene();
    let before = serde_json::to_vec(&describe()).unwrap();
    first
        .ok("write_file", json!({ "path": "a", "content": "a" }))
        .await;
    let second = scene();
    let after = serde_json::to_string(&describe()).unwrap();
    assert_eq!(before, after.as_bytes());
    for scene in [&first, &second] {
        assert!(!after.contains(scene.stage.0.file_name().unwrap().to_str().unwrap()));
    }
}

fn describe() -> Vec<Value> {
    definitions()
        .into_iter()
        .map(|tool| json!([tool.name, tool.description, tool.input_schema]))
        .collect()
}

/// A reader sees the old file or the new one, and never a part of either.
#[tokio::test(flavor = "multi_thread")]
async fn reads_run_side_by_side_and_next_to_a_change() {
    let readers: Vec<_> = definitions()
        .into_iter()
        .filter(|tool| tool.reads_only)
        .map(|tool| tool.name)
        .collect();
    assert_eq!(readers, ["read_file", "list_files", "search_files"]);
    let scene = Arc::new(scene());
    let contents = ["a", "b"].map(|letter| format!("{}\n", letter.repeat(400)).repeat(100));
    let write = |content: &str| json!({ "path": "d/note", "content": content });
    scene.ok("write_file", write(&contents[0])).await;
    let mut reads = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let (scene, contents) = (scene.clone(), contents.clone());
        reads.spawn(async move {
            for _ in 0..20 {
                let text = scene.ok("read_file", json!({ "path": "d/note" })).await;
                assert!(contents.contains(&text));
                let text = scene.ok("list_files", json!({ "pattern": "note" })).await;
                assert_eq!(text, "d/note\n");
                let search = json!({ "pattern": "^(a+|b+)$", "files": "note", "limit": 100 });
                let text = scene.ok("search_files", search).await;
                let letters = ["a", "b"].map(|letter| text.contains(&letter.repeat(400)));
                assert!(letters[0] != letters[1] && text.lines().count() == 100);
            }
        });
    }
    for number in 0..20 {
        scene.ok("write_file", write(&contents[number % 2])).await;
    }
    while let Some(read) = reads.join_next().await {
        read.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn no_path_leads_out_of_the_workspace() {
    let scene = scene();
    let outside = scene.stage.path("outside");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("note"), "secret").unwrap();
    fs::create_dir(scene.path("sub")).unwrap();
    link(&outside, &scene.path("directory-link"));
    link(&outside.join("note"), &scene.path("file-link"));
    let absolute = outside.join("note").to_str().unwrap().to_owned();
    let mut paths = vec![
        "../outside/note",
        "sub/../../outside/note",
        "sub/..",
        "~/note",
        &absolute,
        "directory-link/note",
        "directory-link/new/note",
        "directory-link",
        "file-link",
    ];
    if cfg!(windows) {
        paths.extend(["C:note", r"\note", r"..\outside\note", r"\\host\share\note"]);
    }
    for path in paths {
        for tool in FILE_TOOLS {
            let text = scene.failed(tool, with_path(tool, path)).await;
            assert!(!text.contains("secret"), "{tool} {path}: {text}");
        }
    }
    // A walk shows a link and does not enter it.
    let found = scene
        .ok("search_files", json!({ "pattern": "secret" }))
        .await;
    assert_eq!(found, "[No line matches.]");
    let found = scene.ok("list_files", json!({ "pattern": "**" })).await;
    assert_eq!(found, "directory-link (link)\nfile-link (link)\n");

    assert_eq!(fs::read_dir(&outside).unwrap().count(), 1);
    assert_eq!(fs::read(outside.join("note")).unwrap(), b"secret");
}

/// The link takes the place of the directory again and again while the tools use it.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_link_that_is_swapped_in_during_a_call_leads_nowhere() {
    let scene = scene();
    let outside = scene.stage.path("outside");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("note"), "secret").unwrap();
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
        // The walk starts above the link.
        for (tool, path, counts) in [
            ("write_file", "d/note"),
            ("read_file", "d/note"),
            ("search_files", "."),
        ]
        .into_iter()
        .zip(&mut counts)
        .map(|((tool, path), counts)| (tool, path, counts))
        {
            let answer = scene.call(tool, with_path(tool, path)).await;
            assert!(!answer.text.contains("secret"), "{tool}: {}", answer.text);
            let missed = answer.failed || answer.text.contains("No line matches");
            counts[usize::from(missed)] += 1;
        }
    }
    done.store(true, Ordering::Relaxed);
    swapping.join().unwrap();
    assert_eq!(fs::read_dir(&outside).unwrap().count(), 1);
    assert_eq!(fs::read(outside.join("note")).unwrap(), b"secret");
}

#[tokio::test(flavor = "multi_thread")]
async fn files_can_be_written_changed_and_found() {
    let scene = scene();
    let path = "./src/deep/a.txt";
    let text = scene
        .ok(
            "write_file",
            json!({ "path": path, "content": "one\ntwo\nthree\n" }),
        )
        .await;
    assert_eq!(text, "Created `src/deep/a.txt` with 14 bytes.");
    let edits = json!({ "path": path, "edits": [{ "old_text": "two", "new_text": "zwei" }] });
    let text = scene.ok("edit_file", edits.clone()).await;
    assert_eq!(text, "Changed `src/deep/a.txt` at line 2.");
    let text = scene.failed("edit_file", edits).await;
    assert!(text.contains("not in the file") && text.ends_with("Nothing was changed."));
    let text = scene
        .ok(
            "read_file",
            json!({ "path": path, "offset": 2, "limit": 1 }),
        )
        .await;
    assert_eq!(
        text,
        "zwei\n\n[Lines 2 to 2. The file goes on. Continue with offset=3.]"
    );

    fs::write(scene.path("b.txt"), "Zwei\n").unwrap();
    fs::create_dir(scene.path(".git")).unwrap();
    fs::write(scene.path(".git/c.txt"), "zwei\n").unwrap();
    let text = scene.ok("list_files", json!({})).await;
    assert_eq!(text, ".git/\nb.txt\nsrc/\n");
    let text = scene.ok("list_files", json!({ "pattern": "*.txt" })).await;
    assert_eq!(text, "b.txt\nsrc/deep/a.txt\n");
    let text = scene
        .ok("search_files", json!({ "pattern": "^zw.i$" }))
        .await;
    assert_eq!(text, "src/deep/a.txt:2:zwei\n");
    let all = json!({ "pattern": "zwei", "ignore_case": true, "limit": 1 });
    let text = scene.ok("search_files", all).await;
    assert!(
        text.starts_with("b.txt:1:Zwei\n\n[There is more."),
        "{text}"
    );

    for (tool, path, why) in [
        ("read_file", "src/gone/a.txt", "`src/gone` does not exist."),
        ("read_file", "src", "`src` is a directory, not a file."),
        ("read_file", "", "names no file"),
        (
            "write_file",
            "b.txt/c",
            "`b.txt` is a file, not a directory.",
        ),
        ("write_file", "src", "`src` is a directory, not a file."),
        ("list_files", "b.txt", "`b.txt` is a file, not a directory."),
        ("search_files", "gone", "`gone` does not exist."),
    ] {
        let text = scene.failed(tool, with_path(tool, path)).await;
        assert!(text.contains(why), "{tool} {path}: {text}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_is_no_text_is_told_and_never_changed() {
    let scene = scene();
    let files: [(&str, &[u8]); 2] = [("binary", b"secret\0"), ("latin", b"secret \xe9\n")];
    for (name, bytes) in files {
        fs::write(scene.path(name), bytes).unwrap();
        scene
            .failed("edit_file", with_path("edit_file", name))
            .await;
        assert_eq!(fs::read(scene.path(name)).unwrap(), bytes);
    }
    let text = scene.failed("read_file", json!({ "path": "binary" })).await;
    assert!(text.contains("binary file"), "{text}");
    let text = scene.ok("read_file", json!({ "path": "latin" })).await;
    assert!(
        text.starts_with("secret \u{fffd}\n\n[Some bytes are not UTF-8"),
        "{text}"
    );
    let text = scene
        .ok("search_files", json!({ "pattern": "secret" }))
        .await;
    assert_eq!(
        text,
        "latin:1:secret \u{fffd}\n\n[Files left out: 1 binary.]"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_gets_the_environment_of_the_launch_without_a_key() {
    const KEY: &str = "key-5b1d";
    const URL: &str = "http://127.0.0.1:1/capability-77aa";
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(directory.path().canonicalize().unwrap());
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
    let answer = tools.call("run_command", arguments, pending()).await;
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
async fn a_command_tells_its_output_and_status_and_leaves_nothing_behind() {
    let scene = scene();
    // Its child runs on and holds the output open.
    let text = scene
        .ok("run_command", json!({ "command": run_actor("starter") }))
        .await;
    assert!(text.contains("the starter is done"), "{text}");
    if cfg!(windows) {
        scene
            .stage
            .until("the child is gone", || scene.stage.is_dead("child"));
    }
    assert!(scene.stage.is_dead("child"));

    // It has an input, and that is empty.
    let command = if cfg!(windows) {
        "[Console]::In.ReadToEnd(); [Console]::Error.WriteLine('é'); cmd /c 'exit 3'"
    } else {
        "cat; echo é >&2; exit 3"
    };
    let text = scene.ok("run_command", json!({ "command": command })).await;
    let status = if cfg!(windows) {
        "exit code: 3"
    } else {
        "exit status: 3"
    };
    assert_eq!(
        text.replace('\r', "").trim_start(),
        format!("é\n\n[{status}]")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn endless_output_does_not_fill_the_memory_or_hold_up_the_end() {
    let scene = scene();
    let command = if cfg!(windows) {
        "while ($true) { 'y' * 1000 }"
    } else {
        "yes"
    };
    let arguments = json!({ "command": command, "timeout_seconds": 3 });
    let text = scene.failed("run_command", arguments).await;
    assert!(text.len() < 60 * 1024 && text.contains("bytes are left out"));
    assert!(text.contains("[Stopped after 3 seconds"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_that_runs_out_of_time_ends_with_its_tree() {
    let scene = scene();
    // Long enough for the actors to start on a busy machine, or `start` fails.
    let call = scene.start(pending(), json!({ "timeout_seconds": 30 }));
    let answer = call.await.unwrap();
    scene.assert_gone();
    assert!(answer.failed && answer.text.contains("Stopped after 30 seconds"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_command_ends_with_its_tree() {
    let scene = scene();
    let (cancel, cancelled) = tokio::sync::oneshot::channel::<()>();
    let cancelled = async {
        let _ = cancelled.await;
    };
    let call = scene.start(cancelled, json!({}));
    cancel.send(()).unwrap();
    let answer = call.await.unwrap();
    scene.assert_gone();
    assert!(answer.failed && answer.text.contains("Cancelled"));

    // A call that is cancelled before it starts does nothing.
    let arguments = json!({ "path": "note", "content": "late" });
    let answer = scene.tools.call("write_file", arguments, async {}).await;
    assert!(answer.failed && !scene.path("note").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_whose_caller_is_gone_ends_with_its_tree() {
    let scene = scene();
    let call = scene.start(pending(), json!({}));
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    // Nobody can get an answer, but the end of the session waits for it.
    scene.tools.close().await.unwrap();
    scene.assert_gone();
}

#[tokio::test(flavor = "multi_thread")]
async fn closing_ends_every_command_and_refuses_the_next_call() {
    let scene = scene();
    let call = scene.start(pending(), json!({}));
    let start = Instant::now();
    scene.tools.close().await.unwrap();
    scene.assert_gone();
    assert!(start.elapsed() < Duration::from_secs(60));
    assert!(call.await.unwrap().failed);
    let text = scene
        .failed("write_file", json!({ "path": "note", "content": "late" }))
        .await;
    assert!(text.contains("closing") && !scene.path("note").exists());
    scene.tools.close().await.unwrap();
}

#[test]
fn actor() {
    tool_stage::enter();
}
