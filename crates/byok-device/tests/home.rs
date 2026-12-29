//! The device owns a storage root even while the first Agent is still being admitted.
#![allow(clippy::unwrap_used)]

mod pairing;

use async_trait::async_trait;
use byok_device::executions::{Declined, Refusal, Work, Workspaces as _};
use byok_device::gateway::Tools as _;
use byok_device::home::{Access, DeviceRoot, HomeError, Homes};
use byok_device::identity::{Identity, forget};
use byok_device::memory::MemoryAccess;
use byok_device::restart::RestartNeeded;
use byok_device::workspaces::{Admission, AgentWorkspaces, HomeUse, Place};
use byok_kernel::device::Offer;
use byok_kernel::{AgentId, AttemptId};
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{Descriptor, Runtime as _};
use std::collections::BTreeMap;
use std::fs;
use std::future::poll_fn;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant, SystemTime};
use tempfile::TempDir;

fn storage() -> (TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    // The system may name its temporary directory through a link, and on Windows by a short name.
    let base = temp.path().canonicalize().unwrap();
    let base = base.to_str().unwrap();
    let base = Path::new(base.strip_prefix(r"\\?\").unwrap_or(base));
    let product = base.join("product");
    (temp, product)
}

/// Nothing of an earlier start is left in these tests.
fn homes(root: &Path) -> Homes {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build();
    let root = DeviceRoot::open(root).unwrap();
    runtime.unwrap().block_on(root.recover())
}

fn wait_for_ready(child: &mut Child, dir: &Path) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !dir.join("ready").exists() {
        assert!(child.try_wait().unwrap().is_none(), "child exited early");
        assert!(Instant::now() < deadline, "child did not become ready");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Claude Code writes to no path with `\\?\` or `RUNNER~1` in it.
#[cfg(windows)]
#[test]
fn every_spelling_of_a_root_gives_the_agents_the_full_path() {
    let (_temp, full) = storage();
    fs::create_dir_all(&full).unwrap();
    let verbatim = full.canonicalize().unwrap();
    let short = Command::new("cmd")
        .args(["/D", "/C", "for %I in (%FULL%) do @echo %~sI"])
        .env("FULL", &full)
        .output()
        .unwrap();
    let short = String::from_utf8(short.stdout).unwrap().trim().to_owned();
    assert!(short.contains('~'), "{short}");
    let shouted = full.to_str().unwrap().to_uppercase();
    for given in [&*verbatim, Path::new(&short), Path::new(&shouted)] {
        let homes = homes(given);
        let mut home = homes.acquire("a", Access::Writer).unwrap();
        assert_eq!(home.path().unwrap(), full.join("agents").join("a"));
        home.release();
    }

    let long = verbatim.join("x".repeat(100)).join("y".repeat(100));
    let refused = DeviceRoot::open(&long).unwrap_err().to_string();
    assert!(refused.contains("more than 160 characters"), "{refused}");
}

#[test]
fn only_one_device_can_hold_a_root_and_death_releases_it() {
    const CHILD: &str = "HOME_TEST_CHILD_ROOT";
    if let Some(root) = std::env::var_os(CHILD) {
        let _device = DeviceRoot::open(Path::new(&root)).unwrap();
        fs::write(Path::new(&root).join("ready"), []).unwrap();
        // EOF also releases the child if the parent test fails.
        std::io::stdin().read_exact(&mut [0]).unwrap();
        return;
    }

    let (_temp, root) = storage();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "only_one_device_can_hold_a_root_and_death_releases_it",
        ])
        .env(CHILD, &root)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for_ready(&mut child, &root);
    assert!(matches!(DeviceRoot::open(&root), Err(HomeError::Busy)));
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    let _next_device = DeviceRoot::open(&root).unwrap();
}

#[test]
fn a_release_only_returns_its_own_home() {
    let (_temp, root) = storage();
    let device = homes(&root);
    let mut first = device.acquire("one", Access::Writer).unwrap();
    let mut other = device.acquire("two", Access::Writer).unwrap();
    let busy = |agent| {
        assert!(matches!(
            device.acquire(agent, Access::Writer),
            Err(HomeError::Busy)
        ))
    };
    busy("one");
    first.release();
    assert!(first.directory().is_none());
    let mut second = device.acquire("one", Access::Writer).unwrap();
    first.release();
    busy("one");
    busy("two");
    other.release();
    drop(device);
    assert!(matches!(DeviceRoot::open(&root), Err(HomeError::Busy)));
    second.release();
    let _next_device = DeviceRoot::open(&root).unwrap();
}

/// The product may have created the root for everybody.
#[cfg(unix)]
#[test]
fn only_the_user_can_read_what_the_device_creates_in_the_root() {
    use std::os::unix::fs::PermissionsExt;

    let (_temp, root) = storage();
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, PermissionsExt::from_mode(0o755)).unwrap();
    let mut home = homes(&root).acquire("one", Access::Writer).unwrap();
    home.release();
    let entries = fs::read_dir(&root).unwrap().map(Result::unwrap);
    let modes = entries.map(|entry| {
        let mode = entry.metadata().unwrap().permissions().mode();
        (entry.file_name(), mode & 0o777)
    });
    let mut modes: Vec<_> = modes.collect();
    modes.sort();
    let private = |name: &str| (name.into(), 0o700);
    assert_eq!(modes, [private("agents"), private("processes")]);
}

#[test]
fn losing_the_writer_is_not_proof_that_its_worker_stopped() {
    const CHILD: &str = "HOME_TEST_LOST_WRITER";
    if let Some(root) = std::env::var_os(CHILD) {
        let root = Path::new(&root);
        let device = homes(root);
        let needed = device.restart_needed();
        let mut other = device.acquire("two", Access::Writer).unwrap();
        assert!(needed.borrow().is_empty());
        drop(device.acquire("one", Access::Writer).unwrap());
        assert!(
            matches!(&needed.borrow()[..], [RestartNeeded::HomeLost { agent }] if agent.as_str() == "one")
        );
        assert!(matches!(
            device.acquire("one", Access::Writer),
            Err(HomeError::Busy)
        ));
        other.release();
        let mut other = device.acquire("two", Access::Writer).unwrap();
        other.release();
        drop(device);
        assert!(matches!(DeviceRoot::open(root), Err(HomeError::Busy)));
        return;
    }
    let (_temp, root) = storage();
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "losing_the_writer_is_not_proof_that_its_worker_stopped",
        ])
        .env(CHILD, &root)
        .status()
        .unwrap();
    assert!(status.success());
    let _next_device = DeviceRoot::open(&root).unwrap();
}

#[test]
fn readers_work_beside_the_writer_in_directories_of_their_own() {
    let (_temp, root) = storage();
    let device = homes(&root);
    let runs = root.join("agents/a/.byok/runs");
    fs::create_dir_all(&runs).unwrap();
    let day = Duration::from_secs(24 * 60 * 60);
    for index in 0..40_u32 {
        let run = runs.join(format!("old-{index:02}"));
        fs::create_dir(&run).unwrap();
        // Two are too old, and the others too many.
        let age = if index < 2 {
            8 * day
        } else {
            day - Duration::from_secs(index.into())
        };
        let mut options = fs::OpenOptions::new();
        #[cfg(unix)]
        options.read(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // FILE_WRITE_ATTRIBUTES, and FILE_FLAG_BACKUP_SEMANTICS, which opens a directory.
            options.access_mode(0x100).custom_flags(0x0200_0000);
        }
        let run = options.open(&run).unwrap();
        run.set_modified(SystemTime::now() - age).unwrap();
    }

    let mut writer = device.acquire("a", Access::Writer).unwrap();
    let mut readers: Vec<_> = (1..=8)
        .map(|index| device.read("a", &format!("task.{index}"), None).unwrap())
        .collect();
    assert_eq!(readers[0].run_path(), Some(runs.join("task.1")));
    assert_eq!(readers[0].path(), writer.path());
    let busy = |run| matches!(device.read("a", run, None), Err(HomeError::Busy));
    assert!(busy("task.9"));
    device.read("b", "task.1", None).unwrap().release();

    assert_eq!(fs::read_dir(&runs).unwrap().count(), 32);
    assert!(!runs.join("old-15").exists() && runs.join("old-16").exists());

    readers[0].release();
    readers[0].release();
    // The directory stays for the next session.
    assert!(runs.join("task.1").exists());
    readers.push(device.read("a", "task.9", None).unwrap());
    assert!(busy("task.10") && busy("task.9"));
    writer.release();
    for reader in &mut readers {
        reader.release();
    }
    for run in ["", ".", "..", "a/b", r"a\b", ".hidden", "C:x", "a.", "é"] {
        let refused = device.read("a", run, None);
        assert!(matches!(refused, Err(HomeError::InvalidRun)), "{run}");
    }
}

#[test]
fn a_reader_goes_on_where_its_session_was() {
    let (_temp, root) = storage();
    let device = homes(&root);
    let runs = root.join("agents/a/.byok/runs");
    let mut first = device.read("a", "first", None).unwrap();
    first.remember("session").unwrap()().unwrap();
    assert!(matches!(
        device.read("a", "second", Some("session")),
        Err(HomeError::Busy)
    ));
    first.release();

    // Also after a restart.
    drop(device);
    let device = homes(&root);
    let mut second = device.read("a", "second", Some("session")).unwrap();
    assert_eq!(second.run_path(), Some(runs.join("first")));
    assert!(!runs.join("second").exists());
    // A runtime may give the session another name.
    second.remember("renamed").unwrap()().unwrap();
    second.release();
    let gone = |agent, session| {
        let refused = device.read(agent, "new", Some(session));
        matches!(refused, Err(HomeError::NoSession))
    };
    assert!(gone("a", "session") && gone("b", "renamed") && gone("a", ""));
    assert!(device.is_of_reader("a", "renamed") && !device.is_of_reader("a", "session"));

    fs::remove_dir_all(runs.join("first")).unwrap();
    assert!(gone("a", "renamed") && !device.is_of_reader("a", "renamed"));
    device.read("a", "third", None).unwrap().release();
    assert!(!root.join("readers/a/first").exists());
}

/// The result of a future that is ready now.
async fn now<F: Future + Unpin>(future: &mut F) -> Option<F::Output> {
    poll_fn(|context| {
        Poll::Ready(match Pin::new(&mut *future).poll(context) {
            Poll::Ready(output) => Some(output),
            Poll::Pending => None,
        })
    })
    .await
}

/// Whoever "reads" is a reader. Declines what cannot be read, and what is "refused".
struct Anybody;

fn refusal(reason: &str) -> Declined {
    Declined::Unable(Refusal {
        reason: reason.to_owned(),
        code: None,
        cause: None,
        retryable: false,
    })
}

#[async_trait]
impl Admission for Anybody {
    async fn home_use(&self, content: &str) -> Result<HomeUse, Declined> {
        if content == "unreadable" {
            return Err(refusal(content));
        }
        Ok(HomeUse {
            is_reader: content == "reads",
            resume: None,
            memory: Some(MemoryAccess::ReadWrite),
            project: None,
        })
    }

    async fn admit(&self, _: &Offer, content: &str, place: &Place) -> Result<Work, Declined> {
        if content == "refused" {
            return Err(refusal(content));
        }
        Ok(Work {
            images: None,
            runtime: Arc::new(ScriptedRuntime::new(Descriptor {
                mcp_servers: true,
                ..ScriptedRuntime::plain().descriptor().clone()
            })),
            launch: place.launch(BTreeMap::new()),
            prompt: String::new(),
            host_approves: false,
            own_rules: false,
            result: None,
            tools: None,
            message: None,
            memory: None,
            time_limit: None,
            prepared_pin: None,
        })
    }
}

#[tokio::test]
async fn a_change_beside_a_writer_has_no_single_source() {
    let (_temp, root) = storage();
    let homes = DeviceRoot::open(&root).unwrap().recover().await;
    let workspaces = AgentWorkspaces::new(&homes, Arc::new(Anybody));
    let offer = |id: &str| Offer {
        attempt: AttemptId::new(id).unwrap(),
        agent: AgentId::new("a").unwrap(),
        seals_input: false,
        seals_output: false,
    };
    let (writer, first, second) = (offer("w"), offer("r1"), offer("r2"));
    let home = root.join("agents/a");
    workspaces.admit(&writer, "").await.unwrap();
    // Its own refusal, and not that the home has a writer.
    let refused = workspaces.admit(&first, "unreadable").await;
    assert!(format!("{refused:?}").contains("unreadable"), "{refused:?}");
    let work = workspaces.admit(&first, "reads").await.unwrap();
    assert_eq!(work.launch.cwd, home.join(".byok/runs/r1"));
    assert_eq!(
        workspaces.memory_evidence(&writer.attempt).await.change,
        None
    );
    let change = async |of: &Offer| {
        let change = workspaces
            .memory_evidence(&of.attempt)
            .await
            .change
            .unwrap();
        format!("{change:?}")
    };
    assert_eq!(change(&first).await, "Unchanged");
    fs::create_dir_all(home.join("notes/old")).unwrap();
    fs::write(home.join("notes/old/a.md"), "new").unwrap();
    fs::write(home.join("other"), "no memory").unwrap();
    // Also when the writer has ended meanwhile.
    workspaces.release(&writer).await;
    let changed = change(&first).await;
    assert!(
        changed.contains("notes/old/a.md") && !changed.contains("other"),
        "{changed}"
    );

    workspaces.admit(&second, "reads").await.unwrap();
    // A writer that never worked is no source.
    workspaces.admit(&writer, "refused").await.unwrap_err();
    assert_eq!(change(&second).await, "Unchanged");
    fs::remove_file(home.join("notes/old/a.md")).unwrap();
    let changed = change(&second).await;
    assert!(changed.starts_with("ReaderAttributed"), "{changed}");
    for index in 0..256 {
        fs::write(home.join(format!("notes/{index}")), "").unwrap();
    }
    assert_eq!(change(&second).await, "Unmeasured");
    workspaces.release(&first).await;
    workspaces.release(&second).await;
}

/// The gateway drops a call when its task ends, and the save goes on.
#[test]
fn the_next_writer_waits_for_a_save_of_the_last_one() {
    let (_temp, root) = storage();
    let homes = homes(&root);
    let workspaces = AgentWorkspaces::new(&homes, Arc::new(Anybody));
    let offer = |id: &str| Offer {
        attempt: AttemptId::new(id).unwrap(),
        agent: AgentId::new("a").unwrap(),
        seals_input: false,
        seals_output: false,
    };
    let (first, next) = (offer("first"), offer("next"));
    // Everything that blocks comes one after the other, so a test can hold it up.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build();
    runtime.unwrap().block_on(async {
        let memory = workspaces.admit(&first, "").await.unwrap().memory.unwrap();
        let (go_on, held_up) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || held_up.recv());
        let save = r#"{"path":"MEMORY.md","content":"one"}"#;
        let mut call = memory.call("memory_save", save);
        assert!(now(&mut call).await.is_none());
        drop(call);
        workspaces.expect_release(&first.attempt, true);
        let mut release = workspaces.release(&first);
        assert!(now(&mut release).await.is_none());
        let mut admit = workspaces.admit(&next, "");
        assert!(now(&mut admit).await.is_none());
        go_on.send(()).unwrap();
        let ((), admitted) = tokio::join!(release, admit);
        admitted.unwrap();
        blocker.await.unwrap().unwrap();
        assert_eq!(fs::read(root.join("agents/a/MEMORY.md")).unwrap(), b"one");
        let late = memory.call("memory_save", r#"{"path":"notes/a","content":"late"}"#);
        assert!(late.await.unwrap_err().contains("the task is over"));
        workspaces.release(&next).await;
    });
}

#[test]
fn a_home_stays_bound_to_its_agent_after_release() {
    let (_temp, root) = storage();
    let device = homes(&root);
    let mut writer = device.acquire("Alpha", Access::Writer).unwrap();
    writer.release();
    let alias = root.join("agents/alpha");
    if !alias.try_exists().unwrap() {
        // Give the same directory another name on a case-sensitive filesystem too.
        fs::rename(root.join("agents/Alpha"), alias).unwrap();
    }
    assert!(matches!(
        device.acquire("alpha", Access::Writer),
        Err(HomeError::Collision)
    ));
}

#[test]
fn only_a_writer_with_a_portable_agent_id_can_create_a_home() {
    let (_temp, root) = storage();
    assert!(DeviceRoot::open(Path::new("relative")).is_err());
    let device = homes(&root);
    for id in [
        "",
        ".",
        "..",
        "../other",
        "a/b",
        r"a\b",
        "/home",
        r"C:\home",
        "agent:stream",
        "NUL.txt",
    ] {
        assert!(
            matches!(
                device.acquire(id, Access::Writer),
                Err(HomeError::InvalidAgent)
            ),
            "{id}"
        );
    }
    for access in [
        Access::MemoryCommit,
        Access::Projection,
        Access::RetentionCleanup,
    ] {
        assert!(
            matches!(device.acquire("name", access), Err(HomeError::Unsupported(got)) if got == access)
        );
    }
    assert!(!root.join("agents").exists());

    let mut writer = device.acquire("例子", Access::Writer).unwrap();
    writer
        .directory()
        .unwrap()
        .open_or_create_file(Path::new("note"))
        .unwrap()
        .write_all(b"one")
        .unwrap();
    assert_eq!(fs::read(root.join("agents/例子/note")).unwrap(), b"one");
    writer.release();
}

#[cfg(unix)]
fn link_dir(target: &Path, link: &Path) {
    std::os::unix::fs::symlink(target, link).unwrap();
}

#[cfg(windows)]
fn link_dir(target: &Path, link: &Path) {
    // A junction needs no developer mode. Run mklink from the test directory with local names.
    let base = target.parent().unwrap();
    let result = Command::new("cmd.exe")
        .args(["/d", "/c", "mklink", "/J"])
        .arg(
            link.strip_prefix(base)
                .unwrap()
                .components()
                .collect::<PathBuf>(),
        )
        .arg(target.file_name().unwrap())
        .current_dir(base)
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
}

#[test]
fn a_link_at_any_directory_level_is_refused() {
    for replace in [
        "product",
        "product/agents",
        "product/agents/a",
        "product/agents/a/one",
        "product/agents/a/one/two",
    ] {
        let (_temp, root) = storage();
        let base = root.parent().unwrap();
        let target = base.join("outside");
        let link = base.join(replace);
        fs::create_dir_all(root.join("agents/a/one/two")).unwrap();
        fs::write(root.join("agents/a/one/two/note"), b"outside").unwrap();
        fs::rename(&link, &target).unwrap();
        link_dir(&target, &link);
        let note = root.join("agents/a/one/two/note");
        assert_eq!(
            fs::read(&note).unwrap(),
            b"outside",
            "broken fixture: {replace}"
        );

        if link == root {
            assert!(DeviceRoot::open(&root).is_err());
        } else {
            let device = homes(&root);
            let result = device.acquire("a", Access::Writer);
            if link == root.join("agents") || link == root.join("agents/a") {
                assert!(result.is_err(), "{replace}");
            } else {
                let mut writer = result.unwrap();
                let dir = writer.directory().unwrap();
                let file = Path::new("one/two/note");
                assert!(dir.open_file(file).is_err(), "{replace}");
                assert!(dir.open_or_create_file(file).is_err(), "{replace}");
                assert!(
                    dir.create_dir_all(Path::new("one/two/new")).is_err(),
                    "{replace}"
                );
                writer.release();
            }
        }
        assert_eq!(fs::read(&note).unwrap(), b"outside");
        assert!(!note.with_file_name("new").exists());
    }
}

#[test]
fn a_renamed_home_stays_pinned_and_the_agent_stays_busy() {
    let (_temp, root) = storage();
    let device = homes(&root);
    let mut writer = device.acquire("a", Access::Writer).unwrap();
    let home = root.join("agents/a");
    let moved = root.join("agents/b");
    fs::rename(&home, &moved).unwrap();
    assert!(matches!(
        device.acquire("a", Access::Writer),
        Err(HomeError::Busy)
    ));
    assert!(matches!(
        device.acquire("b", Access::Writer),
        Err(HomeError::Collision)
    ));
    assert!(!home.exists());
    fs::create_dir(&home).unwrap();
    writer
        .directory()
        .unwrap()
        .open_or_create_file(Path::new("here"))
        .unwrap();
    assert!(moved.join("here").exists());
    assert!(!home.join("here").exists());
    writer.release();
}

#[test]
fn opening_files_during_directory_replacement_never_follows_the_link() {
    const CHILD: &str = "HOME_TEST_SWAP_ROOT";
    if let Some(base) = std::env::var_os(CHILD) {
        let base = PathBuf::from(base);
        let live = base.join("product/agents/a/live");
        let real = base.join("real");
        let link = base.join("link");
        let until = Instant::now() + Duration::from_secs(60);
        let rename = |from: &Path, to: &Path| {
            while let Err(error) = fs::rename(from, to) {
                // Windows can refuse a rename while a child file is open.
                assert!(Instant::now() < until, "{error}");
                std::thread::yield_now();
            }
        };
        for round in 0..500 {
            rename(&live, &real);
            rename(&link, &live);
            if round == 0 {
                // Hold the first replacement until the parent has attempted both operations.
                fs::write(base.join("ready"), []).unwrap();
                std::io::stdin().read_exact(&mut [0]).unwrap();
            }
            std::thread::yield_now();
            rename(&live, &link);
            rename(&real, &live);
            std::thread::yield_now();
        }
        return;
    }

    let (_temp, root) = storage();
    let base = root.parent().unwrap();
    let device = homes(&root);
    let mut writer = device.acquire("a", Access::Writer).unwrap();
    let home = writer.directory().unwrap();
    let live = root.join("agents/a/live");
    let outside = base.join("outside");
    for dir in [&live, &outside] {
        fs::create_dir_all(dir.join("sub")).unwrap();
    }
    fs::write(live.join("sub/note"), b"inside").unwrap();
    fs::write(outside.join("sub/note"), b"outside").unwrap();
    link_dir(&outside, &base.join("link"));
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "opening_files_during_directory_replacement_never_follows_the_link",
        ])
        .env(CHILD, base)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for_ready(&mut child, base);
    let note = Path::new("live/sub/note");
    let output = Path::new("live/sub/output");
    assert!(home.open_file(note).is_err());
    assert!(home.open_or_create_file(output).is_err());
    child.stdin.take().unwrap().write_all(b"1").unwrap();

    let deadline = Instant::now() + Duration::from_secs(90);
    let mut reads = 0;
    let mut writes = 0;
    loop {
        assert!(Instant::now() < deadline);
        let status = child.try_wait().unwrap();
        if let Ok(mut file) = home.open_file(note) {
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes).unwrap();
            assert_eq!(bytes, b"inside");
            reads += 1;
        }
        if let Ok(mut file) = home.open_or_create_file(output) {
            file.write_all(b"here").unwrap();
            writes += 1;
        }
        if let Some(status) = status {
            assert!(status.success());
            break;
        }
        std::thread::yield_now();
    }
    assert!(reads > 0 && writes > 0);
    assert_eq!(fs::read(live.join("sub/output")).unwrap(), b"here");
    assert!(!outside.join("sub/output").exists());
    writer.release();
}

// --- Whose homes these are ----------------------------------------------------------------------

/// Runs what a test awaits outside of a runtime.
fn block_on<F: Future>(future: F) -> F::Output {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build();
    runtime.unwrap().block_on(future)
}

fn keys(root: &Path) -> PathBuf {
    root.with_file_name("keys")
}

/// A start of the device, after it was paired with `tenant` if that is some.
fn start(root: &Path, tenant: Option<&str>) -> (Identity, Homes) {
    let device = DeviceRoot::open(root).unwrap();
    let identity = pairing::identity(&device, &keys(root));
    let homes = block_on(async {
        if let Some(tenant) = tenant {
            identity.pair(tenant).await.unwrap();
        }
        device.recover().await
    });
    (identity, homes)
}

/// A start in which an agent has used its home.
fn work(root: &Path, tenant: Option<&str>) {
    let (_identity, homes) = start(root, tenant);
    homes.acquire("agent", Access::Writer).unwrap().release();
}

/// What belongs to the home of an agent: its memory, the state of a runtime and the session of a
/// reader.
const OF_A_HOME: [&str; 3] = [
    "agents/agent/MEMORY.md",
    "state/agent/log",
    "readers/agent/run",
];

/// Fills the home in `root`, or in a directory below `other-tenants`.
fn fill(root: &Path, text: &str) {
    for file in OF_A_HOME {
        let file = root.join(file);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, text).unwrap();
    }
}

fn found(root: &Path) -> [Option<String>; 3] {
    OF_A_HOME.map(|file| fs::read_to_string(root.join(file)).ok())
}

fn all_of(text: &str) -> [Option<String>; 3] {
    [(); 3].map(|()| Some(text.to_owned()))
}

const NOTHING: [Option<String>; 3] = [None, None, None];

/// Homes of older versions have no mark. They stay with the tenant that the device is paired with when
/// it gets this version, whatever comes first after that.
#[test]
fn homes_without_a_mark_belong_to_the_pairing_of_that_time() {
    let old = || {
        let (temp, root) = storage();
        drop(start(&root, Some("a")));
        assert!(!root.join("homes-tenant").exists());
        fill(&root, "a");
        (temp, root)
    };

    let (_temp, root) = old();
    work(&root, None);
    assert_eq!(found(&root), all_of("a"));
    // The same tenant gives the device another id.
    work(&root, Some("a"));
    assert_eq!(found(&root), all_of("a"));

    type End = fn(&Path);
    let ends: [End; 3] = [
        |_| {},
        |root| {
            let (identity, _homes) = start(root, None);
            block_on(identity.unpair()).unwrap();
        },
        |root| {
            let device = DeviceRoot::open(root).unwrap();
            forget(&device, &pairing::Keys(keys(root)))
                .unwrap()
                .unwrap();
        },
    ];
    for end in ends {
        let (_temp, root) = old();
        end(&root);
        work(&root, Some("b"));
        assert_eq!(found(&root), NOTHING);
        work(&root, Some("a"));
        assert_eq!(found(&root), all_of("a"));
    }

    // Nobody can tell any more whose they were.
    let (_temp, root) = old();
    fs::remove_dir_all(keys(&root)).unwrap();
    work(&root, Some("b"));
    assert_eq!(found(&root), NOTHING);
    assert_eq!(found(&root.join("other-tenants/unknown")), all_of("a"));
}

/// Two Hosts on the network can have the same id for a tenant. Those on this computer count as one, see
/// `the_homes_stay_when_a_host_moves_on_this_computer` in `tests/identity`.
#[test]
fn hosts_on_the_network_do_not_share_homes() {
    let (_temp, root) = storage();
    drop(start(&root, Some("local")));
    let [entry] = fs::read_dir(keys(&root))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let stored: serde_json::Value = serde_json::from_slice(&fs::read(&entry).unwrap()).unwrap();
    // No test reaches these Hosts, so the pairing with each is written as if it had finished.
    let work_with = |origin: &str| {
        let mut stored = stored.clone();
        stored["enrollment"]["origin"] = origin.into();
        fs::write(&entry, stored.to_string()).unwrap();
        work(&root, None);
        found(&root)
    };
    let network = [
        "https://a.example",
        "https://b.example",
        "https://a.example:8443",
        "https://localhost.example",
        "https://10.0.0.1",
    ];
    for origin in network {
        assert_eq!(work_with(origin), NOTHING, "{origin}");
        fill(&root, origin);
    }
    let here = [
        "http://127.0.0.1:1",
        "http://127.0.0.1:2",
        "http://127.8.0.1",
        "http://localhost:1",
        "https://localhost",
        "https://a.localhost",
        "http://[::1]:1",
        "https://byok.internal",
    ];
    assert_eq!(work_with(here[0]), NOTHING);
    fill(&root, "here");
    for origin in here {
        assert_eq!(work_with(origin), all_of("here"), "{origin}");
    }
    for origin in network {
        assert_eq!(work_with(origin), all_of(origin));
    }
}

#[test]
fn the_session_of_a_reader_stays_with_its_tenant() {
    let (_temp, root) = storage();
    let started = start(&root, Some("a"));
    let mut reader = started.1.read("agent", "run", None).unwrap();
    reader.remember("session").unwrap()().unwrap();
    reader.release();
    drop(started);

    let started = start(&root, Some("b"));
    assert!(!started.1.is_of_reader("agent", "session"));
    let refused = started.1.read("agent", "new", Some("session"));
    assert!(matches!(refused, Err(HomeError::NoSession)));
    drop(started);

    let (_identity, homes) = start(&root, Some("a"));
    assert!(homes.is_of_reader("agent", "session"));
    let mut reader = homes.read("agent", "new", Some("session")).unwrap();
    reader.release();
}

/// A product with a window can pair again while its agents work.
#[test]
fn a_new_pairing_gets_no_home_before_the_next_start() {
    let (_temp, root) = storage();
    let is_refused = |homes: &Homes| {
        let refused = [
            homes.acquire("agent", Access::Writer),
            homes.acquire("another", Access::Writer),
            homes.read("agent", "run", None),
        ];
        let mut refused = refused.iter();
        refused.all(|refused| matches!(refused, Err(HomeError::OtherTenant)))
    };
    let (identity, homes) = start(&root, Some("a"));
    let mut working = homes.acquire("agent", Access::Writer).unwrap();
    block_on(identity.pair("b")).unwrap();
    assert!(is_refused(&homes));
    // What works already goes on in its home.
    fill(&root, "a");
    assert_eq!(working.path(), Some(root.join("agents/agent")));
    working.release();
    assert!(is_refused(&homes));
    block_on(identity.unpair()).unwrap();
    assert!(is_refused(&homes));
    drop((identity, homes));

    let unpaired = start(&root, None);
    assert!(is_refused(&unpaired.1));
    drop(unpaired);
    work(&root, Some("b"));
    assert_eq!(found(&root), NOTHING);
    work(&root, Some("a"));
    assert_eq!(found(&root), all_of("a"));
}

/// Both tenants have homes, and those of `a` are in place. Gives also where those of `a` go to and
/// where those of `b` are.
fn two_tenants() -> (TempDir, PathBuf, [PathBuf; 2]) {
    let (temp, root) = storage();
    let mut names = ["b", "a"].map(|tenant| {
        work(&root, Some(tenant));
        fill(&root, tenant);
        fs::read_to_string(root.join("homes-tenant")).unwrap()
    });
    names.reverse();
    let apart = names.map(|name| root.join("other-tenants").join(name));
    (temp, root, apart)
}

/// Each tenant sees all that is its own, and nothing else.
fn check_both(root: &Path, first: &str, what: &str) {
    let second = if first == "a" { "b" } else { "a" };
    for tenant in [first, second, first] {
        work(root, Some(tenant));
        assert_eq!(found(root), all_of(tenant), "{what}, then {first}");
    }
}

/// The steps are those of `home/tenants.rs`. The process can die after each one, and either tenant can
/// come next.
#[test]
fn a_change_of_the_tenant_can_stop_after_every_step() {
    let directories = ["agents", "state", "readers"];
    for done in 0..=7 {
        for first in ["a", "b"] {
            let (_temp, root, [of_a, of_b]) = two_tenants();
            fs::create_dir(&of_a).unwrap();
            for step in 0..done {
                if step < 3 {
                    let name = directories[step];
                    fs::rename(root.join(name), of_a.join(name)).unwrap();
                } else if step == 3 {
                    let name = of_b.file_name().unwrap().to_str().unwrap();
                    fs::write(root.join("homes-tenant"), name).unwrap();
                } else {
                    let name = directories[step - 4];
                    fs::rename(of_b.join(name), root.join(name)).unwrap();
                }
            }
            check_both(&root, first, &format!("{done} steps"));
        }
    }
}

/// The same with a process that changes the tenant again and again until it gets killed.
#[test]
fn a_killed_change_of_the_tenant_mixes_and_loses_nothing() {
    const CHILD: &str = "HOME_TEST_TENANTS";
    if let Some(root) = std::env::var_os(CHILD) {
        let root = PathBuf::from(root);
        for tenant in ["b", "a"].into_iter().cycle() {
            work(&root, Some(tenant));
            fs::write(root.with_file_name("ready"), "").unwrap();
        }
    }
    for round in 0..24 {
        let (_temp, root, _) = two_tenants();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "a_killed_change_of_the_tenant_mixes_and_loses_nothing",
            ])
            .env(CHILD, &root)
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        wait_for_ready(&mut child, root.parent().unwrap());
        std::thread::sleep(Duration::from_micros(round * 1_300));
        child.kill().unwrap();
        child.wait().unwrap();
        let first = if round % 2 == 0 { "a" } else { "b" };
        check_both(&root, first, &format!("round {round}"));
    }
}

/// Nobody gets them, and nothing moves.
#[test]
fn homes_of_an_unclear_tenant_stay_where_they_are() {
    let refused = |root: &Path, tenant| {
        let started = start(root, Some(tenant));
        let workspaces = AgentWorkspaces::new(&started.1, Arc::new(Anybody));
        let offer = Offer {
            attempt: AttemptId::new("attempt").unwrap(),
            agent: AgentId::new("agent").unwrap(),
            seals_input: false,
            seals_output: false,
        };
        match block_on(workspaces.admit(&offer, "writer")) {
            Err(Declined::Unable(refusal)) => {
                assert!(!refusal.retryable, "only a person can help");
                refusal.reason
            }
            other => panic!("{other:?}"),
        }
    };
    let (_temp, root, [of_a, of_b]) = two_tenants();
    for spoiled in ["", "A", "../agents", "\u{e9}"] {
        fs::write(root.join("homes-tenant"), spoiled).unwrap();
        for tenant in ["a", "b"] {
            let why = refused(&root, tenant);
            assert!(why.contains("`homes-tenant`"), "{why}");
        }
        assert_eq!(found(&root), all_of("a"));
        assert_eq!(found(&of_b), all_of("b"));
    }
    assert!(!of_a.exists());

    // An older version ran after a kill, and has made a second home for the same tenant.
    let (_temp, root, [of_a, of_b]) = two_tenants();
    fs::create_dir(&of_a).unwrap();
    fs::rename(root.join("agents"), of_a.join("agents")).unwrap();
    fs::create_dir_all(root.join("agents/agent")).unwrap();
    for tenant in ["a", "b"] {
        let why = refused(&root, tenant);
        assert!(why.contains("Join them by hand"), "{why}");
        assert!(of_a.join(OF_A_HOME[0]).exists());
        assert!(root.join("agents/agent").exists());
        assert_eq!(found(&of_b), all_of("b"));
    }
}
