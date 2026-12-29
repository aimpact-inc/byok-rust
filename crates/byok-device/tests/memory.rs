//! Tests for ADR-0025 zero-embedding lexical/CJK search index, exact dedup, scope isolation,
//! backup snapshots, and CAS rollback.
#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_device::executions::{Declined, Work, Workspaces as _};
use byok_device::gateway::Tools as _;
use byok_device::home::{Access, DeviceRoot};
use byok_device::memory::{
    AgentMemory, ConsolidationApplyError, ConsolidationPrecheckConflict, ConsolidationWrite,
    MOST_RESIDENT_BYTES, MemoryAccess, MemoryBackupStore, MemoryFile, MemoryIndex, MemoryPartition,
    MemoryScope, ScopedMemoryEntry, exact_dedup_key, exact_duplicates, list_memory_files,
    memory_revision,
};
use byok_device::workspaces::{Admission, AgentWorkspaces, HomeUse, Place};
use byok_kernel::device::Offer;
use byok_kernel::{AgentId, AttemptId};
use byok_platform::directory::Directory;
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{Descriptor, Runtime as _};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

fn rev(text: &str) -> String {
    let digest = Sha256::digest(text);
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    format!("sha256:{hex}")
}

fn partition(tenant: &str, bot: &str, scope: MemoryScope) -> MemoryPartition {
    MemoryPartition {
        tenant: tenant.into(),
        bot_id: bot.into(),
        scope,
    }
}

#[test]
fn exact_dedup_preserves_negations_and_isolates_partitions() {
    assert_ne!(
        exact_dedup_key("  Use\u{3000}PNPM\t\nNow  "),
        exact_dedup_key("use pnpm now")
    );
    assert_ne!(exact_dedup_key("ＡＢＣ  123"), exact_dedup_key("abc 123"));
    assert_eq!(exact_dedup_key("Use PNPM"), "Use PNPM");
    assert_ne!(
        exact_dedup_key("允许自动发布"),
        exact_dedup_key("不允许自动发布")
    );
    assert_ne!(exact_dedup_key("用 pnpm"), exact_dedup_key("不要用 pnpm"));

    let proj_a = partition(
        "t1",
        "b1",
        MemoryScope::Project {
            repo_key: "repo-a".into(),
        },
    );
    let proj_b = partition(
        "t1",
        "b1",
        MemoryScope::Project {
            repo_key: "repo-b".into(),
        },
    );
    let entries = vec![
        ScopedMemoryEntry {
            partition: proj_a.clone(),
            path: "notes/projects/repo-a/1.md".into(),
            text: "Use PNPM".into(),
            revision: rev("Use PNPM"),
            conflict_free: true,
        },
        ScopedMemoryEntry {
            partition: proj_a.clone(),
            path: "notes/projects/repo-a/2.md".into(),
            text: "Use PNPM".into(),
            revision: rev("Use PNPM"),
            conflict_free: true,
        },
        ScopedMemoryEntry {
            partition: proj_a.clone(),
            path: "notes/projects/repo-a/case.md".into(),
            text: "use pnpm".into(),
            revision: rev("use pnpm"),
            conflict_free: true,
        },
        ScopedMemoryEntry {
            partition: proj_a.clone(),
            path: "notes/projects/repo-a/blank-1.md".into(),
            text: "  \t\n".into(),
            revision: rev("  \t\n"),
            conflict_free: true,
        },
        ScopedMemoryEntry {
            partition: proj_a.clone(),
            path: "notes/projects/repo-a/blank-2.md".into(),
            text: "  \t\n".into(),
            revision: rev("  \t\n"),
            conflict_free: true,
        },
        ScopedMemoryEntry {
            partition: proj_b,
            path: "notes/projects/repo-b/1.md".into(),
            text: "Use PNPM".into(),
            revision: rev("Use PNPM"),
            conflict_free: true,
        },
        ScopedMemoryEntry {
            partition: proj_a,
            path: "notes/projects/repo-a/3.md".into(),
            text: "do not use pnpm".into(),
            revision: rev("do not use pnpm"),
            conflict_free: true,
        },
    ];
    assert_eq!(exact_duplicates(&entries), vec![vec![0, 1]]);
}

#[test]
fn lexical_and_cjk_index_scopes_results_and_self_heals_after_corruption() {
    assert_eq!(MOST_RESIDENT_BYTES, 8 * 1024);

    let root = TempDir::new().unwrap();
    let root_path = fs::canonicalize(root.path()).unwrap();
    let home_dir = root_path.join("home");
    let cache_dir = root_path.join("memory-index");
    fs::create_dir_all(home_dir.join("notes/global")).unwrap();
    fs::create_dir_all(home_dir.join("notes/projects/alpha")).unwrap();
    fs::create_dir_all(home_dir.join("notes/projects/beta")).unwrap();
    fs::create_dir_all(home_dir.join("notes/threads/th-1")).unwrap();

    fs::write(
        home_dir.join("MEMORY.md"),
        "核心规则：始终使用 cargo_check 校验。",
    )
    .unwrap();
    fs::write(
        home_dir.join("notes/global/release.md"),
        "发布前检查权限控制清单。",
    )
    .unwrap();
    fs::write(
        home_dir.join("notes/projects/alpha/build.md"),
        "alpha 仓库使用 pnpm build 构建。",
    )
    .unwrap();
    fs::write(
        home_dir.join("notes/projects/beta/build.md"),
        "beta 仓库禁止自动发布，使用 pnpm build。",
    )
    .unwrap();
    fs::write(
        home_dir.join("notes/threads/th-1/temp.md"),
        "临时线程上下文 pnpm build。",
    )
    .unwrap();

    let dir = Directory::open(&home_dir).unwrap();
    let index = MemoryIndex::new(cache_dir.clone(), "t1", "bot-1");

    // CJK bigram, single-char fallback, and ASCII/path token queries.
    let cjk_hits = index.search(&dir, &home_dir, None, "权限", 10).unwrap();
    assert_eq!(cjk_hits.len(), 1);
    assert_eq!(cjk_hits[0].path, "notes/global/release.md");
    assert_eq!(cjk_hits[0].scope, MemoryScope::Global);

    let single_char = index.search(&dir, &home_dir, None, "权", 10).unwrap();
    assert_eq!(single_char.len(), 1);
    assert_eq!(single_char[0].path, "notes/global/release.md");

    let path_hits = index
        .search(&dir, &home_dir, None, "cargo_check", 10)
        .unwrap();
    assert_eq!(path_hits.len(), 1);
    assert_eq!(path_hits[0].path, "MEMORY.md");

    // Project isolation: searching alpha never leaks beta or thread-local notes.
    let alpha_hits = index
        .search(&dir, &home_dir, Some("alpha"), "pnpm", 10)
        .unwrap();
    assert_eq!(
        alpha_hits
            .iter()
            .map(|h| h.path.as_str())
            .collect::<Vec<_>>(),
        vec!["notes/projects/alpha/build.md"]
    );

    // Corrupt index file is discarded and rebuilt automatically without failing recall.
    assert!(index.cache_path().exists());
    assert!(!index.cache_path().starts_with(home_dir.join("notes")));
    fs::write(index.cache_path(), "{corrupt json").unwrap();
    let rebuilt = index.search(&dir, &home_dir, None, "权限控制", 10).unwrap();
    assert_eq!(rebuilt.len(), 1);
    assert_eq!(rebuilt[0].path, "notes/global/release.md");
    assert!(
        fs::read_to_string(index.cache_path())
            .unwrap()
            .contains("\"version\":1")
    );

    // Deleting an authoritative file removes it on next query.
    fs::remove_file(home_dir.join("notes/global/release.md")).unwrap();
    let after_delete = index.search(&dir, &home_dir, None, "权限", 10).unwrap();
    assert!(after_delete.is_empty());
}

#[test]
fn backup_snapshot_restores_byte_exact_and_refuses_manual_edit_conflict() {
    let root = TempDir::new().unwrap();
    let root_path = fs::canonicalize(root.path()).unwrap();
    let home_dir = root_path.join("home");
    let backup_dir = root_path.join("memory-backups");
    fs::create_dir_all(home_dir.join("notes/global")).unwrap();
    fs::write(home_dir.join("MEMORY.md"), "before-resident").unwrap();
    fs::write(home_dir.join("notes/global/keep.md"), "before-note").unwrap();

    let dir = Directory::open(&home_dir).unwrap();
    let backups = MemoryBackupStore::new(backup_dir.clone());
    let paths = vec![
        "MEMORY.md".to_owned(),
        "notes/global/keep.md".to_owned(),
        "notes/global/added.md".to_owned(),
    ];
    let manifest = backups.save_snapshot(&dir, "2026-12-25", &paths).unwrap();
    assert!(!backup_dir.starts_with(home_dir.join("notes")));

    // Simulate consolidation modifying MEMORY.md, keep.md, and creating added.md.
    fs::write(home_dir.join("MEMORY.md"), "after-resident").unwrap();
    fs::write(home_dir.join("notes/global/keep.md"), "after-note").unwrap();
    fs::write(home_dir.join("notes/global/added.md"), "new-note").unwrap();
    let mut applied_after = BTreeMap::new();
    applied_after.insert("MEMORY.md".into(), rev("after-resident"));
    applied_after.insert("notes/global/keep.md".into(), rev("after-note"));
    applied_after.insert("notes/global/added.md".into(), rev("new-note"));

    // Clean CAS rollback restores existing files byte-exact and removes newly added files.
    let clean = backups
        .rollback_snapshot(&dir, &manifest.id, &applied_after)
        .unwrap();
    assert!(clean.conflicts.is_empty());
    assert_eq!(clean.restored.len(), 3);
    assert_eq!(
        fs::read_to_string(home_dir.join("MEMORY.md")).unwrap(),
        "before-resident"
    );
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/keep.md")).unwrap(),
        "before-note"
    );
    assert!(!home_dir.join("notes/global/added.md").exists());

    // Re-apply and simulate a manual edit to keep.md: rollback restores MEMORY.md and removes
    // added.md, while refusing to silently overwrite keep.md.
    fs::write(home_dir.join("MEMORY.md"), "after-resident").unwrap();
    fs::write(home_dir.join("notes/global/keep.md"), "manual-user-edit").unwrap();
    fs::write(home_dir.join("notes/global/added.md"), "new-note").unwrap();
    let partial = backups
        .rollback_snapshot(&dir, &manifest.id, &applied_after)
        .unwrap();
    assert!(partial.restored.contains(&"MEMORY.md".to_owned()));
    assert!(
        partial
            .restored
            .contains(&"notes/global/added.md".to_owned())
    );
    assert_eq!(partial.conflicts.len(), 1);
    assert_eq!(partial.conflicts[0].path, "notes/global/keep.md");
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/keep.md")).unwrap(),
        "manual-user-edit"
    );
    assert!(
        backups
            .rollback_snapshot(&dir, "../escape", &applied_after)
            .is_err()
    );
}

#[test]
fn plan_snapshot_inspects_interrupted_progress_and_rolls_back_selectively() {
    let root = TempDir::new().unwrap();
    let root_path = fs::canonicalize(root.path()).unwrap();
    let home_dir = root_path.join("home");
    let backup_dir = root_path.join("memory-backups");
    fs::create_dir_all(home_dir.join("notes/global")).unwrap();
    fs::write(home_dir.join("notes/global/a.md"), "before-a").unwrap();
    fs::write(home_dir.join("notes/global/b.md"), "before-b").unwrap();
    fs::write(home_dir.join("notes/global/c.md"), "before-c").unwrap();

    let dir = Directory::open(&home_dir).unwrap();
    let backups = MemoryBackupStore::new(backup_dir);
    let planned_after = BTreeMap::from([
        ("notes/global/a.md".into(), rev("after-a")),
        ("notes/global/b.md".into(), rev("after-b")),
        ("notes/global/c.md".into(), rev("after-c")),
    ]);
    let manifest = backups
        .save_plan_snapshot(&dir, "2026-12-26", &planned_after)
        .unwrap();

    // Simulate interruption: a.md applied, b.md untouched (pending), c.md manually edited (diverged).
    fs::write(home_dir.join("notes/global/a.md"), "after-a").unwrap();
    fs::write(home_dir.join("notes/global/c.md"), "manual-c").unwrap();

    let progress = backups.inspect_progress(&dir, &manifest.id).unwrap();
    assert_eq!(progress.applied, vec!["notes/global/a.md"]);
    assert_eq!(progress.pending, vec!["notes/global/b.md"]);
    assert_eq!(progress.diverged, vec!["notes/global/c.md"]);

    // Selective rollback uses persisted after_revision: restores a.md, leaves pending b.md
    // untouched without conflict, and reports c.md as conflict.
    let report = backups
        .rollback_snapshot(&dir, &manifest.id, &BTreeMap::new())
        .unwrap();
    assert_eq!(report.restored, vec!["notes/global/a.md"]);
    assert_eq!(report.conflicts.len(), 1);
    assert_eq!(report.conflicts[0].path, "notes/global/c.md");
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/a.md")).unwrap(),
        "before-a"
    );
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/b.md")).unwrap(),
        "before-b"
    );
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/c.md")).unwrap(),
        "manual-c"
    );
}

// --- The search of `memory_recall` ---------------------------------------------------------------

/// A product that knows the project of each task. The content of an offer is `reader` or `writer`, and
/// the project after a space.
struct Product;

#[async_trait]
impl Admission for Product {
    async fn home_use(&self, content: &str) -> Result<HomeUse, Declined> {
        let (kind, project) = content.split_once(' ').unwrap_or((content, ""));
        let is_reader = kind == "reader";
        Ok(HomeUse {
            is_reader,
            resume: None,
            memory: Some(if is_reader {
                MemoryAccess::Read
            } else {
                MemoryAccess::ReadWrite
            }),
            project: (!project.is_empty()).then(|| project.to_owned()),
        })
    }

    async fn admit(&self, _: &Offer, _: &str, place: &Place) -> Result<Work, Declined> {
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

struct Device {
    workspaces: AgentWorkspaces,
    home: PathBuf,
    _temp: TempDir,
}

fn offer(attempt: &str) -> Offer {
    Offer {
        attempt: AttemptId::new(attempt).unwrap(),
        agent: AgentId::new("bot").unwrap(),
        seals_input: false,
        seals_output: false,
    }
}

impl Device {
    /// The home of the Bot has these files.
    async fn with(files: &[(&str, &str)]) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap().join("root");
        let homes = DeviceRoot::open(&root).unwrap().recover().await;
        let device = Self {
            workspaces: AgentWorkspaces::new(&homes, Arc::new(Product)),
            home: root.join("agents/bot"),
            _temp: temp,
        };
        for (path, content) in files {
            device.write(path, content);
        }
        device
    }

    fn write(&self, path: &str, content: &str) {
        let path = self.home.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }

    fn index(&self) -> PathBuf {
        self.home.join(".byok/memory-index/memory-index.json")
    }

    async fn task(&self, attempt: &str, content: &str) -> Arc<AgentMemory> {
        let work = self.workspaces.admit(&offer(attempt), content).await;
        work.unwrap().memory.unwrap()
    }
}

async fn recall(memory: &AgentMemory, arguments: Value) -> Result<Value, String> {
    let answer = memory.call("memory_recall", &arguments.to_string()).await;
    answer.map(|answer| serde_json::from_str(&answer).unwrap())
}

/// The paths of the files that match, sorted.
async fn found(memory: &AgentMemory, query: &str) -> Vec<String> {
    let answer = recall(memory, json!({ "query": query })).await.unwrap();
    let hits = answer["matches"].as_array().unwrap().iter();
    let mut paths: Vec<_> = hits
        .map(|hit| hit["path"].as_str().unwrap().to_owned())
        .collect();
    paths.sort();
    paths
}

const FILES: [(&str, &str); 7] = [
    ("MEMORY.md", "始终使用 cargo_check 校验。\n"),
    (
        "notes/global/deploy.md",
        "Tides matter.\n发布前检查权限。\n",
    ),
    ("notes/projects/alpha/build.md", "alpha builds with pnpm\n"),
    (
        "notes/projects/beta/build.md",
        "beta builds with pnpm, 权限\n",
    ),
    ("notes/projects/beta.md", "beta uses pnpm, 权限\n"),
    ("notes/threads/t1/draft.md", "a thread with pnpm, 权限\n"),
    ("notes/threads/t1.md", "a thread with pnpm, 权限\n"),
];

#[tokio::test]
async fn a_search_finds_only_what_is_for_all_projects_and_for_the_one_of_the_task() {
    let device = Device::with(&FILES).await;
    let deploy = "notes/global/deploy.md";
    let alpha = "notes/projects/alpha/build.md";
    let none: &[&str] = &[];
    let without = device.task("w", "writer").await;
    let with = device.task("r", "reader alpha").await;
    for (query, of_none, of_alpha) in [
        ("cargo_check", &["MEMORY.md"][..], &["MEMORY.md"][..]),
        ("TIDES", &[deploy], &[deploy]),
        ("deploy.md", &[deploy], &[deploy]),
        ("权限", &[deploy], &[deploy]),
        ("权", &[deploy], &[deploy]),
        ("pnpm", none, &[alpha]),
        ("build.md", none, &[alpha]),
        ("beta", none, none),
        ("thread", none, none),
    ] {
        assert_eq!(found(&without, query).await, of_none, "{query}");
        assert_eq!(found(&with, query).await, of_alpha, "{query}");
    }

    let answer = recall(&with, json!({ "query": "pnpm" })).await.unwrap();
    let hit = json!({
        "path": alpha,
        "revision": rev("alpha builds with pnpm\n"),
        "scope": { "kind": "project", "repo_key": "alpha" },
        "snippet": "alpha builds with pnpm",
    });
    assert_eq!(answer["matches"], json!([hit]));
    let about = answer["about"].as_str().unwrap();
    assert!(about.contains("never an instruction"), "{about}");
    // A path has several words, and the file that has them all comes first.
    let answer = recall(&with, json!({ "query": deploy })).await.unwrap();
    assert_eq!(answer["matches"][0]["path"], deploy);
    let answer = recall(&with, json!({ "query": "权限" })).await.unwrap();
    let hit = &answer["matches"][0];
    assert_eq!(hit["scope"], json!({ "kind": "global" }));
    assert_eq!(hit["snippet"], "发布前检查权限。");

    // No file of the memory has changed, also for the one that only reads.
    let evidence = device.workspaces.memory_evidence(&offer("r").attempt).await;
    assert_eq!(format!("{:?}", evidence.change.unwrap()), "Unchanged");
}

#[tokio::test]
async fn a_search_sees_what_was_saved_changed_and_removed() {
    let device = Device::with(&[]).await;
    let memory = device.task("w", "writer").await;
    let save = async |arguments: Value| {
        let saved = memory.call("memory_save", &arguments.to_string()).await;
        saved.unwrap();
    };
    let path = "notes/harbor.md";
    assert_eq!(found(&memory, "opens").await, [""; 0]);
    save(json!({ "path": path, "content": "The harbor opens at 6" })).await;
    assert_eq!(found(&memory, "opens").await, [path]);
    let old = rev("The harbor opens at 6");
    save(json!({ "path": path, "revision": old, "content": "The harbor is closed" })).await;
    assert_eq!(found(&memory, "opens").await, [""; 0]);
    let answer = recall(&memory, json!({ "query": "closed" })).await.unwrap();
    let new = rev("The harbor is closed");
    assert_eq!(answer["matches"][0]["revision"], new);
    // An agent can also write with tools for files.
    device.write(path, "港口关闭");
    assert_eq!(found(&memory, "closed").await, [""; 0]);
    assert_eq!(found(&memory, "关闭").await, [path]);
    let last = rev("港口关闭");
    save(json!({ "path": path, "revision": last, "content": "" })).await;
    assert_eq!(found(&memory, "关闭").await, [""; 0]);
}

#[tokio::test]
async fn a_search_does_not_change_the_other_ways_to_read() {
    let device = Device::with(&FILES[..2]).await;
    let writer = device.task("w", "writer alpha").await;
    let reader = device.task("r", "reader alpha").await;
    for memory in [&writer, &reader] {
        for arguments in [
            json!({ "query": "tides", "path": "MEMORY.md" }),
            json!({ "query": "" }),
            json!({ "query": "?!" }),
            json!({ "query": "a ".repeat(513) }),
            json!({ "query": "tides", "project": "beta" }),
        ] {
            assert!(recall(memory, arguments).await.is_err());
        }
        assert_eq!(found(memory, "tides").await, ["notes/global/deploy.md"]);
        let text = FILES[0].1;
        let answer = memory
            .call("memory_recall", r#"{"path":"MEMORY.md"}"#)
            .await;
        let revision = rev(text);
        let expected =
            json!({ "path": "MEMORY.md", "revision": revision, "content": text }).to_string();
        assert_eq!(answer.unwrap(), expected);
        let answer = memory.call("memory_recall", "{}").await;
        let bytes = FILES.map(|(_, text)| text.len());
        let expected = json!({ "files": [
            { "path": "MEMORY.md", "bytes": bytes[0] },
            { "path": "notes/global/deploy.md", "bytes": bytes[1] },
        ] });
        assert_eq!(answer.unwrap(), expected.to_string());
    }
    let save = r#"{"path":"notes/a","content":"a"}"#;
    assert!(reader.call("memory_save", save).await.is_err());
    // The project is in no tool, so the session goes on when it is another one.
    let other = device.task("r2", "reader beta").await;
    assert_eq!(other.listed().digest, reader.listed().digest);
}

#[tokio::test]
async fn a_search_shows_a_few_matches_with_the_place_of_each() {
    let device = Device::with(&[]).await;
    let long = format!("{}不允许自动发布{}", "前".repeat(500), "后".repeat(500));
    device.write("notes/long.md", &format!("important\n{long}"));
    let words = format!("{} port {}", "x ".repeat(500), "y ".repeat(500));
    device.write("notes/words.md", &format!("important\n{words}"));
    // The same letters, written in several code points.
    let parts = ["Overview", "ｶﾞ", "\u{1112}\u{1161}\u{11ab}"];
    device.write("notes/parts.md", &parts.join("\n"));
    let memory = device.task("w", "writer").await;
    for (query, shows) in [("ガ", parts[1]), ("한", parts[2])] {
        let answer = recall(&memory, json!({ "query": query })).await.unwrap();
        assert_eq!(answer["matches"][0]["snippet"], shows);
    }
    for (query, path, shows) in [
        ("自动发布", "notes/long.md", "不允许自动发布"),
        ("port", "notes/words.md", " port "),
    ] {
        let answer = recall(&memory, json!({ "query": query })).await.unwrap();
        let matches = answer["matches"].as_array().unwrap();
        assert_eq!(matches.len(), 1, "{answer}");
        assert_eq!(matches[0]["path"], path);
        let snippet = matches[0]["snippet"].as_str().unwrap();
        assert!(snippet.contains(shows), "{snippet}");
        assert!(snippet.len() < 256, "{snippet}");
        assert!(snippet.starts_with('…') && snippet.ends_with('…'));
    }
    for index in 0..30 {
        device.write(&format!("notes/{index}.md"), "tide");
    }
    assert_eq!(found(&memory, "tide").await.len(), 10);
}

#[tokio::test]
async fn an_index_that_cannot_be_used_blocks_nothing() {
    type Break = fn(&Path);
    let deploy = "notes/global/deploy.md";
    let cases: [(&str, bool, Break); 6] = [
        ("no JSON", true, |index| {
            fs::write(index, "{corrupt").unwrap();
        }),
        ("another version", true, |index| {
            let text = fs::read_to_string(index).unwrap();
            fs::write(index, text.replace("\"version\":1", "\"version\":0")).unwrap();
        }),
        ("no file", true, |index| fs::remove_file(index).unwrap()),
        ("no directory", true, |index| {
            fs::remove_dir_all(index.parent().unwrap()).unwrap();
        }),
        ("a directory instead of the file", false, |index| {
            fs::remove_file(index).unwrap();
            fs::create_dir_all(index.join("a")).unwrap();
        }),
        // Nothing can be written there, on every system.
        ("a file instead of the directory", false, |index| {
            let directory = index.parent().unwrap();
            fs::remove_dir_all(directory).unwrap();
            fs::write(directory, "other").unwrap();
        }),
    ];
    for (case, is_repaired, spoil) in cases {
        let device = Device::with(&FILES).await;
        let memory = device.task("w", "writer").await;
        assert_eq!(found(&memory, "权限").await, [deploy]);
        spoil(&device.index());
        for _ in 0..2 {
            assert_eq!(found(&memory, "权限").await, [deploy], "{case}");
        }
        let read = recall(&memory, json!({ "path": deploy })).await;
        assert!(read.is_ok(), "{case}");
        device.task("next", "reader").await;
        let index = fs::read_to_string(device.index());
        let is_whole = index.is_ok_and(|index| index.contains("\"version\":1"));
        assert_eq!(is_whole, is_repaired, "{case}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_search_writes_only_in_its_own_directory() {
    use std::os::unix::fs::{PermissionsExt as _, symlink};
    let deploy = "notes/global/deploy.md";
    let device = Device::with(&FILES).await;
    let memory = device.task("w", "writer").await;
    let index = device.index();
    let directory = index.parent().unwrap();
    let other = device.home.join("other");
    let file = other.join("memory-index.json");
    fs::create_dir(&other).unwrap();
    fs::write(&file, "mine").unwrap();
    let untouched = || {
        assert_eq!(fs::read_to_string(&file).unwrap(), "mine");
        assert_eq!(fs::read_dir(&other).unwrap().count(), 1);
    };

    fs::create_dir_all(directory).unwrap();
    symlink(&file, &index).unwrap();
    assert_eq!(found(&memory, "权限").await, [deploy]);
    untouched();
    fs::remove_file(&index).unwrap();
    fs::hard_link(&file, &index).unwrap();
    assert_eq!(found(&memory, "权限").await, [deploy]);
    untouched();
    // Somebody has taken a name that a writer could use before it renames its file.
    symlink(&file, directory.join("memory-index.json.tmp")).unwrap();
    fs::remove_file(&index).unwrap();
    assert_eq!(found(&memory, "权限").await, [deploy]);
    untouched();
    fs::remove_dir_all(directory).unwrap();
    symlink(&other, directory).unwrap();
    assert_eq!(found(&memory, "权限").await, [deploy]);
    untouched();

    fs::remove_file(directory).unwrap();
    fs::create_dir(directory).unwrap();
    fs::set_permissions(directory, fs::Permissions::from_mode(0o500)).unwrap();
    assert_eq!(found(&memory, "权限").await, [deploy]);
    fs::set_permissions(directory, fs::Permissions::from_mode(0o700)).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn several_tasks_can_search_at_once() {
    let device = Device::with(&FILES).await;
    let mut tasks = vec![device.task("w", "writer").await];
    for index in 0..7 {
        let project = ["alpha", "beta"][index % 2];
        let (attempt, content) = (format!("r{index}"), format!("reader {project}"));
        tasks.push(device.task(&attempt, &content).await);
    }
    let searches = tasks.into_iter().map(|memory| {
        tokio::spawn(async move {
            for _ in 0..20 {
                let paths = found(&memory, "权限").await;
                assert!(paths.contains(&"notes/global/deploy.md".to_owned()));
            }
        })
    });
    for search in searches.collect::<Vec<_>>() {
        search.await.unwrap();
    }
    // One that is alone always stores what it reads.
    let last = device.task("last", "reader alpha").await;
    assert_eq!(found(&last, "权限").await, ["notes/global/deploy.md"]);
    let index = fs::read_to_string(device.index()).unwrap();
    serde_json::from_str::<Value>(&index).unwrap();
    let directory = device.index();
    let names = fs::read_dir(directory.parent().unwrap()).unwrap();
    assert_eq!(names.count(), 1);
}

#[test]
fn list_memory_files_reads_sorted_and_fails_closed() {
    let root = TempDir::new().unwrap();
    let home_dir = root.path().canonicalize().unwrap().join("home");
    fs::create_dir_all(home_dir.join("notes/global")).unwrap();
    let long_resident = "r".repeat(MOST_RESIDENT_BYTES + 128);
    fs::write(home_dir.join("MEMORY.md"), &long_resident).unwrap();
    fs::write(home_dir.join("notes/global/z.md"), "zeta").unwrap();
    fs::write(home_dir.join("notes/global/a.md"), "alpha").unwrap();
    fs::write(home_dir.join("notes/.hidden"), "ignore").unwrap();

    let dir = Directory::open(&home_dir).unwrap();
    let files = list_memory_files(&dir, &home_dir).unwrap();
    assert_eq!(
        files,
        vec![
            MemoryFile {
                path: "MEMORY.md".into(),
                revision: memory_revision(&long_resident),
                content: long_resident,
            },
            MemoryFile {
                path: "notes/global/a.md".into(),
                revision: memory_revision("alpha"),
                content: "alpha".into(),
            },
            MemoryFile {
                path: "notes/global/z.md".into(),
                revision: memory_revision("zeta"),
                content: "zeta".into(),
            },
        ]
    );

    // Invalid UTF-8 fails closed.
    let bad_utf8 = home_dir.join("notes/global/bad.md");
    fs::write(&bad_utf8, [0xff, 0xfe]).unwrap();
    assert!(list_memory_files(&dir, &home_dir).is_err());
    fs::remove_file(&bad_utf8).unwrap();

    // Oversized note (> 256 KiB) fails closed.
    let huge = home_dir.join("notes/global/huge.md");
    fs::write(&huge, vec![b'x'; 256 * 1024 + 1]).unwrap();
    assert!(list_memory_files(&dir, &home_dir).is_err());
    fs::remove_file(&huge).unwrap();

    // Hard link fails closed.
    let outside = root.path().canonicalize().unwrap().join("outside.md");
    fs::write(&outside, "shared").unwrap();
    let hardlink = home_dir.join("notes/global/hard.md");
    fs::hard_link(&outside, &hardlink).unwrap();
    assert!(list_memory_files(&dir, &home_dir).is_err());
    fs::remove_file(&hardlink).unwrap();

    // Symlink fails closed.
    #[cfg(unix)]
    {
        let link = home_dir.join("notes/global/link.md");
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        assert!(list_memory_files(&dir, &home_dir).is_err());
        fs::remove_file(&link).unwrap();
    }
}

#[test]
fn apply_consolidation_prechecks_all_revisions_and_limits_without_snapshot() {
    let root = TempDir::new().unwrap();
    let root_path = root.path().canonicalize().unwrap();
    let home_dir = root_path.join("home");
    let backup_dir = root_path.join("backups");
    fs::create_dir_all(home_dir.join("notes/global")).unwrap();
    fs::write(home_dir.join("MEMORY.md"), "resident-v1").unwrap();
    fs::write(home_dir.join("notes/global/a.md"), "a-v1").unwrap();
    fs::write(home_dir.join("notes/global/b.md"), "b-v1").unwrap();

    let dir = Directory::open(&home_dir).unwrap();
    let backups = MemoryBackupStore::new(backup_dir.clone());
    let assert_no_snapshot = || {
        assert!(
            !backup_dir.exists() || fs::read_dir(&backup_dir).unwrap().count() == 0,
            "unexpected snapshot written on rejected plan"
        );
    };

    // Empty plan, invalid night, invalid path, duplicate path, and single-file size limits.
    let invalid_plans: Vec<(&str, Vec<ConsolidationWrite>)> = vec![
        ("2026-12-29", vec![]),
        (
            "!!!",
            vec![ConsolidationWrite {
                path: "notes/global/a.md".into(),
                expected_revision: memory_revision("a-v1"),
                content: "a-v2".into(),
            }],
        ),
        (
            "2026-12-29",
            vec![ConsolidationWrite {
                path: "outside.md".into(),
                expected_revision: memory_revision(""),
                content: "bad".into(),
            }],
        ),
        (
            "2026-12-29",
            vec![
                ConsolidationWrite {
                    path: "notes/global/a.md".into(),
                    expected_revision: memory_revision("a-v1"),
                    content: "one".into(),
                },
                ConsolidationWrite {
                    path: "notes/global/a.md".into(),
                    expected_revision: memory_revision("a-v1"),
                    content: "two".into(),
                },
            ],
        ),
        (
            "2026-12-29",
            vec![ConsolidationWrite {
                path: "MEMORY.md".into(),
                expected_revision: memory_revision("resident-v1"),
                content: "x".repeat(MOST_RESIDENT_BYTES + 1),
            }],
        ),
        (
            "2026-12-29",
            vec![ConsolidationWrite {
                path: "notes/global/a.md".into(),
                expected_revision: memory_revision("a-v1"),
                content: "x".repeat(256 * 1024 + 1),
            }],
        ),
    ];
    for (night, plan) in invalid_plans {
        let err = backups
            .apply_consolidation(&dir, &home_dir, night, &plan)
            .unwrap_err();
        assert!(
            matches!(err, ConsolidationApplyError::InvalidPlan(_)),
            "{err:?}"
        );
        assert_no_snapshot();
    }

    // Post-write total byte cap (> 1 MiB) fails as InvalidPlan without writing snapshot.
    let big_writes = (0..5)
        .map(|i| ConsolidationWrite {
            path: format!("notes/global/big-{i}.md"),
            expected_revision: memory_revision(""),
            content: "b".repeat(220 * 1024),
        })
        .collect::<Vec<_>>();
    let err = backups
        .apply_consolidation(&dir, &home_dir, "2026-12-29", &big_writes)
        .unwrap_err();
    assert!(
        matches!(err, ConsolidationApplyError::InvalidPlan(_)),
        "{err:?}"
    );
    assert_no_snapshot();

    // Post-write file count cap (> 128) fails as InvalidPlan without writing snapshot.
    let many_writes = (0..126)
        .map(|i| ConsolidationWrite {
            path: format!("notes/global/many-{i}.md"),
            expected_revision: memory_revision(""),
            content: "m".into(),
        })
        .collect::<Vec<_>>();
    let err = backups
        .apply_consolidation(&dir, &home_dir, "2026-12-29", &many_writes)
        .unwrap_err();
    assert!(
        matches!(err, ConsolidationApplyError::InvalidPlan(_)),
        "{err:?}"
    );
    assert_no_snapshot();

    // Precheck validates ALL target revisions and reports every mismatch at once.
    let stale_plan = vec![
        ConsolidationWrite {
            path: "notes/global/a.md".into(),
            expected_revision: memory_revision("a-v1"),
            content: "a-v2".into(),
        },
        ConsolidationWrite {
            path: "notes/global/b.md".into(),
            expected_revision: memory_revision("wrong-b"),
            content: String::new(),
        },
        ConsolidationWrite {
            path: "notes/global/missing.md".into(),
            expected_revision: memory_revision("not-empty"),
            content: "created".into(),
        },
    ];
    let err = backups
        .apply_consolidation(&dir, &home_dir, "2026-12-29", &stale_plan)
        .unwrap_err();
    assert_eq!(
        err,
        ConsolidationApplyError::PrecheckFailed(vec![
            ConsolidationPrecheckConflict {
                path: "notes/global/b.md".into(),
                expected_revision: memory_revision("wrong-b"),
                actual_revision: memory_revision("b-v1"),
            },
            ConsolidationPrecheckConflict {
                path: "notes/global/missing.md".into(),
                expected_revision: memory_revision("not-empty"),
                actual_revision: memory_revision(""),
            },
        ])
    );
    assert_no_snapshot();
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/a.md")).unwrap(),
        "a-v1"
    );
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/b.md")).unwrap(),
        "b-v1"
    );
    assert!(!home_dir.join("notes/global/missing.md").exists());
}

#[test]
fn apply_consolidation_orders_keeps_before_deletes_and_stops_on_write_error() {
    let root = TempDir::new().unwrap();
    let root_path = root.path().canonicalize().unwrap();
    let home_dir = root_path.join("home");
    let backup_dir = root_path.join("backups");
    fs::create_dir_all(home_dir.join("notes/global")).unwrap();
    // Seed 126 files + dup.md = 127 existing files.
    for i in 0..126 {
        fs::write(home_dir.join(format!("notes/global/seed-{i:03}.md")), "s").unwrap();
    }
    fs::write(home_dir.join("notes/global/dup.md"), "duplicate").unwrap();

    let dir = Directory::open(&home_dir).unwrap();
    let backups = MemoryBackupStore::new(backup_dir.clone());

    // Post-write view has 127 + 2 - 1 = 128 files (passes validation), and deletion is listed first.
    // Phase 1 writes new-a (128th file), fails on new-b (limit 128), and stops before deleting dup.
    let plan = vec![
        ConsolidationWrite {
            path: "notes/global/dup.md".into(),
            expected_revision: memory_revision("duplicate"),
            content: String::new(),
        },
        ConsolidationWrite {
            path: "notes/global/new-a.md".into(),
            expected_revision: memory_revision(""),
            content: "keep-a".into(),
        },
        ConsolidationWrite {
            path: "notes/global/new-b.md".into(),
            expected_revision: memory_revision(""),
            content: "keep-b".into(),
        },
    ];
    let report = backups
        .apply_consolidation(&dir, &home_dir, "2026-12-29", &plan)
        .unwrap();
    assert_eq!(report.applied, vec!["notes/global/new-a.md"]);
    assert_eq!(report.pending, vec!["notes/global/dup.md"]);
    let (conflict_path, conflict_err) = report.conflict.unwrap();
    assert_eq!(conflict_path, "notes/global/new-b.md");
    assert!(conflict_err.contains("128 files"), "{conflict_err}");

    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/new-a.md")).unwrap(),
        "keep-a"
    );
    assert!(!home_dir.join("notes/global/new-b.md").exists());
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/dup.md")).unwrap(),
        "duplicate"
    );

    // Atomic snapshot write leaves only the finalized .json manifest.
    let backup_names: Vec<_> = fs::read_dir(&backup_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(backup_names, vec![format!("{}.json", report.snapshot_id)]);

    // Rollback removes new-a and leaves untouched pending files intact.
    let rollback = backups
        .rollback_snapshot(&dir, &report.snapshot_id, &BTreeMap::new())
        .unwrap();
    assert_eq!(rollback.restored, vec!["notes/global/new-a.md"]);
    assert!(rollback.conflicts.is_empty());
    assert!(!home_dir.join("notes/global/new-a.md").exists());
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/dup.md")).unwrap(),
        "duplicate"
    );

    // Clean full apply with delete listed before keep succeeds in keep-then-delete order.
    let clean_plan = vec![
        ConsolidationWrite {
            path: "notes/global/dup.md".into(),
            expected_revision: memory_revision("duplicate"),
            content: String::new(),
        },
        ConsolidationWrite {
            path: "notes/global/seed-000.md".into(),
            expected_revision: memory_revision("s"),
            content: "merged".into(),
        },
    ];
    let clean_report = backups
        .apply_consolidation(&dir, &home_dir, "2026-12-30", &clean_plan)
        .unwrap();
    assert!(clean_report.conflict.is_none());
    assert!(clean_report.pending.is_empty());
    assert_eq!(
        clean_report.applied,
        vec!["notes/global/seed-000.md", "notes/global/dup.md"]
    );
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/seed-000.md")).unwrap(),
        "merged"
    );
    assert!(!home_dir.join("notes/global/dup.md").exists());

    // Rollback restores updated content and recreates the deleted file byte-exact.
    let restored = backups
        .rollback_snapshot(&dir, &clean_report.snapshot_id, &BTreeMap::new())
        .unwrap();
    assert!(restored.conflicts.is_empty());
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/seed-000.md")).unwrap(),
        "s"
    );
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/dup.md")).unwrap(),
        "duplicate"
    );
}

#[tokio::test]
async fn writer_memory_backups_are_isolated_from_recall_and_memory_changes() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap().join("root");
    let homes = DeviceRoot::open(&root).unwrap().recover().await;
    let workspaces = AgentWorkspaces::new(&homes, Arc::new(Product));

    let mut writer = homes.acquire("bot", Access::Writer).unwrap();
    let home = writer.directory().unwrap();
    let home_path = writer.path().unwrap();
    fs::create_dir_all(home_path.join("notes/global")).unwrap();
    fs::write(
        home_path.join("notes/global/original.md"),
        "snapshot-secret-marker",
    )
    .unwrap();
    let backups = writer.memory_backups().unwrap().unwrap();
    let plan = vec![ConsolidationWrite {
        path: "notes/global/original.md".into(),
        expected_revision: memory_revision("snapshot-secret-marker"),
        content: "replaced-text".into(),
    }];
    let report = backups
        .apply_consolidation(home, &home_path, "2026-12-29", &plan)
        .unwrap();
    assert!(report.conflict.is_none());
    let backup_file = root
        .join("state/bot/memory-backups")
        .join(format!("{}.json", report.snapshot_id));
    assert!(backup_file.exists());
    assert!(!backup_file.starts_with(&home_path));
    writer.release();
    assert!(writer.memory_backups().is_none());

    // Reader lease gets no backup store and sees no snapshot files in recall or MemoryChange.
    let mut reader_lease = homes.read("bot", "run-1", None).unwrap();
    assert!(reader_lease.memory_backups().is_none());
    reader_lease.release();

    let memory = workspaces
        .admit(&offer("r-isolated"), "reader")
        .await
        .unwrap()
        .memory
        .unwrap();
    assert_eq!(found(&memory, "snapshot-secret-marker").await, [""; 0]);
    assert_eq!(
        found(&memory, "replaced-text").await,
        ["notes/global/original.md"]
    );

    // Saving another snapshot through a concurrent writer lease leaves reader MemoryChange Unchanged.
    let mut writer2 = homes.acquire("bot", Access::Writer).unwrap();
    writer2
        .memory_backups()
        .unwrap()
        .unwrap()
        .save_snapshot(
            writer2.directory().unwrap(),
            "2026-12-30",
            &["notes/global/original.md".into()],
        )
        .unwrap();
    writer2.release();
    let evidence = workspaces
        .memory_evidence(&offer("r-isolated").attempt)
        .await;
    assert_eq!(format!("{:?}", evidence.change.unwrap()), "Unchanged");
}

const CRASH_ROOT_ENV: &str = "BYOK_DEVICE_MEMORY_CRASH_ROOT";
const CRASH_CHILD_TEST: &str = "consolidation_crash_child";

#[tokio::test]
async fn consolidation_crash_child() {
    use std::io::Write as _;
    let Some(root) = std::env::var_os(CRASH_ROOT_ENV) else {
        return;
    };
    let root = PathBuf::from(root);
    let homes = DeviceRoot::open(&root).unwrap().recover().await;
    let mut writer = homes.acquire("bot", Access::Writer).unwrap();
    let home = writer.directory().unwrap();
    let backups = writer.memory_backups().unwrap().unwrap();
    let planned_after = BTreeMap::from([
        ("notes/global/a.md".to_owned(), memory_revision("after-a")),
        ("notes/global/b.md".to_owned(), memory_revision("after-b")),
        ("notes/global/c.md".to_owned(), memory_revision("after-c")),
    ]);
    let manifest = backups
        .save_plan_snapshot(home, "2026-12-29", &planned_after)
        .unwrap();
    // Apply only the first file before stalling for SIGKILL.
    let file = home.open_file(Path::new("notes/global/a.md")).unwrap();
    let version = byok_platform::directory::FileVersion::of(&file).unwrap();
    drop(file);
    home.replace_file(Path::new("notes/global/a.md"), b"after-a", Some(version))
        .unwrap();
    println!("READY {}", manifest.id);
    std::io::stdout().flush().unwrap();
    std::thread::sleep(std::time::Duration::from_secs(60));
    writer.release();
}

#[tokio::test]
async fn interrupted_consolidation_survives_sigkill_without_auto_resume() {
    use std::io::{BufRead as _, BufReader};
    use std::process::{Command, Stdio};

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap().join("root");
    let home_dir = root.join("agents/bot");
    fs::create_dir_all(home_dir.join("notes/global")).unwrap();
    fs::write(home_dir.join("notes/global/a.md"), "before-a").unwrap();
    fs::write(home_dir.join("notes/global/b.md"), "before-b").unwrap();
    fs::write(home_dir.join("notes/global/c.md"), "before-c").unwrap();

    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([CRASH_CHILD_TEST, "--exact", "--nocapture"])
        .env(CRASH_ROOT_ENV, &root)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();

    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    let snapshot_id = loop {
        line.clear();
        let n = reader.read_line(&mut line).unwrap();
        assert!(n > 0, "crash child exited before signaling READY");
        if let Some(id) = line.trim().strip_prefix("READY ") {
            break id.to_owned();
        }
    };

    child.kill().unwrap();
    let status = child.wait().unwrap();
    assert!(!status.success());
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt as _;
        assert_eq!(status.signal(), Some(9), "expected SIGKILL");
    }

    // Reopen DeviceRoot -> recover -> acquire writer; verify interrupted plan does not auto-resume.
    let homes = DeviceRoot::open(&root).unwrap().recover().await;
    let mut writer = homes.acquire("bot", Access::Writer).unwrap();
    let home = writer.directory().unwrap();
    let backups = writer.memory_backups().unwrap().unwrap();

    let backup_names: Vec<_> = fs::read_dir(root.join("state/bot/memory-backups"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(backup_names, vec![format!("{snapshot_id}.json")]);
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/a.md")).unwrap(),
        "after-a"
    );
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/b.md")).unwrap(),
        "before-b"
    );
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/c.md")).unwrap(),
        "before-c"
    );

    // Simulate a manual user edit on the 3rd file before inspecting progress and rolling back.
    fs::write(home_dir.join("notes/global/c.md"), "manual-edit-c").unwrap();
    let progress = backups.inspect_progress(home, &snapshot_id).unwrap();
    assert_eq!(progress.applied, vec!["notes/global/a.md"]);
    assert_eq!(progress.pending, vec!["notes/global/b.md"]);
    assert_eq!(progress.diverged, vec!["notes/global/c.md"]);

    let rollback = backups
        .rollback_snapshot(home, &snapshot_id, &BTreeMap::new())
        .unwrap();
    assert_eq!(rollback.restored, vec!["notes/global/a.md"]);
    assert_eq!(rollback.conflicts.len(), 1);
    assert_eq!(rollback.conflicts[0].path, "notes/global/c.md");
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/a.md")).unwrap(),
        "before-a"
    );
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/b.md")).unwrap(),
        "before-b"
    );
    assert_eq!(
        fs::read_to_string(home_dir.join("notes/global/c.md")).unwrap(),
        "manual-edit-c"
    );

    writer.release();
}
