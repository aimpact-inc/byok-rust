//! Tests for ADR-0025 zero-embedding lexical/CJK search index, exact dedup, scope isolation,
//! backup snapshots, and CAS rollback.
#![allow(clippy::unwrap_used)]

use byok_device::memory::{
    MOST_RESIDENT_BYTES, MemoryBackupStore, MemoryIndex, MemoryPartition, MemoryScope,
    ScopedMemoryEntry, exact_dedup_key, exact_duplicates,
};
use byok_platform::directory::Directory;
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use std::fs;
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
