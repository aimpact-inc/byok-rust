//! The device owns a storage root even while the first Agent is still being admitted.
#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_device::executions::{Declined, Refusal, Work, Workspaces as _};
use byok_device::gateway::Tools as _;
use byok_device::home::{Access, DeviceRoot, HomeError, Homes};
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
