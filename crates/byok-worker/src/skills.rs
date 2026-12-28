//! Verifies projected task-scoped skills inside [`Launch::scratch`] and materializes them in the
//! form each runtime reads, without modifying the user's own agent configuration:
//!
//! - **Built-in Pi**: inline `{ name, content }` entries in `pi.json` (from sanitized `SKILL.md`).
//! - **Claude Code**: a scratch-local `--plugin-dir` bundle (`.claude-plugin/plugin.json` +
//!   `skills/<index>-<id>/...`).
//! - **Codex**: a temporary copy under `<cwd>/.agents/skills/byok-<uuid>-<id>/...` removed on
//!   session close or drop, plus `-c features.omit_skill_descriptions=false`.

use byok_platform::directory::{Directory, Kind, links};
use byok_runtime::{Launch, OpenError, Skill};
use serde_json::{Value, json};
use std::fs;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use uuid::Uuid;

const ENTRY_PATH: &str = "SKILL.md";
const MAX_SKILL_ID_BYTES: usize = 128;
const MAX_FILE_BYTES: usize = 262_144;
const MAX_SKILL_BYTES: usize = 4 * 1024 * 1024;
const MAX_SKILL_FILES: usize = 128;
const CLAUDE_PLUGIN_MANIFEST: &str =
    r#"{"name":"byok-skills","version":"1.0.0","description":"BYOK task-scoped skills"}"#;

/// Arguments that tell Codex to keep staged skill descriptions visible to the model.
pub(crate) const CODEX_SKILL_ARGS: [&str; 2] = ["-c", "features.omit_skill_descriptions=false"];

/// Validates that every skill in `launch.skills` resides canonically inside `launch.scratch`,
/// contains no symlinks/hardlinks, and carries a valid UTF-8 `SKILL.md`.
pub(crate) fn validate(launch: &Launch) -> Result<(), OpenError> {
    if launch.skills.is_empty() {
        return Ok(());
    }
    let scratch = canonical_scratch(&launch.scratch)?;
    for skill in &launch.skills {
        let dir = verify_skill_dir(skill, &scratch)?;
        let _ = read_entry_markdown(skill, &dir)?;
    }
    Ok(())
}

/// Loads verified skills for `pi-runtime`'s `config.skills` array (`[{ "name", "content" }]`).
pub(crate) fn for_pi(launch: &Launch) -> Result<Vec<Value>, OpenError> {
    if launch.skills.is_empty() {
        return Ok(Vec::new());
    }
    let scratch = canonical_scratch(&launch.scratch)?;
    let mut entries = Vec::with_capacity(launch.skills.len());
    for skill in &launch.skills {
        let dir = verify_skill_dir(skill, &scratch)?;
        let content = read_entry_markdown(skill, &dir)?;
        entries.push(json!({
            "name": skill.name,
            "content": content,
        }));
    }
    Ok(entries)
}

/// Materializes verified skills into `<scratch>/claude-skills/` for Claude Code's `--plugin-dir`.
pub(crate) fn stage_claude(launch: &Launch) -> Result<Option<PathBuf>, OpenError> {
    if launch.skills.is_empty() {
        return Ok(None);
    }
    let scratch_path = canonical_scratch(&launch.scratch)?;
    let scratch_dir = Directory::open(&scratch_path).map_err(failed)?;
    let plugin_dir_path = scratch_path.join("claude-skills");
    let plugin_dir = scratch_dir
        .create_dir_all(Path::new("claude-skills"))
        .map_err(failed)?;
    let manifest_dir = plugin_dir
        .create_dir_all(Path::new(".claude-plugin"))
        .map_err(failed)?;
    let mut manifest = manifest_dir
        .create_new_file(Path::new("plugin.json"))
        .map_err(failed)?;
    manifest
        .write_all(CLAUDE_PLUGIN_MANIFEST.as_bytes())
        .map_err(failed)?;

    let skills_root = plugin_dir
        .create_dir_all(Path::new("skills"))
        .map_err(failed)?;
    for (index, skill) in launch.skills.iter().enumerate() {
        let src_dir = verify_skill_dir(skill, &scratch_path)?;
        let dst_name = format!("{index}-{}", skill.id);
        let dst_dir = skills_root
            .create_dir_all(Path::new(&dst_name))
            .map_err(failed)?;
        let mut count = 0usize;
        let mut total = 0usize;
        let saw_entry =
            copy_verified_tree(&src_dir, &skill.dir, &dst_dir, &mut count, &mut total, true)?;
        if !saw_entry {
            return Err(failed(format!(
                "skill `{}` is missing {ENTRY_PATH}",
                skill.id
            )));
        }
    }
    Ok(Some(plugin_dir_path))
}

/// Temporary Codex workspace skill copies inside `<cwd>/.agents/skills/`, removed on [`Self::clean`]
/// or [`Drop`].
#[derive(Debug)]
pub(crate) struct StagedCodex {
    cwd: PathBuf,
    staged_names: Vec<String>,
    created_skills_dir: bool,
    created_agents_dir: bool,
}

impl StagedCodex {
    /// Removes every directory created by [`stage_codex`], leaving pre-existing workspace files and
    /// user agent configuration untouched.
    pub(crate) fn clean(&mut self) {
        if self.staged_names.is_empty() && !self.created_skills_dir && !self.created_agents_dir {
            return;
        }
        let Ok(cwd_dir) = Directory::open(&self.cwd) else {
            self.staged_names.clear();
            return;
        };
        if cwd_dir
            .open_dir(Path::new(".agents"))
            .and_then(|agents| agents.open_dir(Path::new("skills")))
            .is_ok()
        {
            let skills_path = self.cwd.join(".agents").join("skills");
            for name in self.staged_names.drain(..) {
                let target = skills_path.join(&name);
                if fs::symlink_metadata(&target)
                    .map(|meta| !meta.file_type().is_symlink() && meta.is_dir())
                    .unwrap_or(false)
                {
                    let _ = fs::remove_dir_all(&target);
                }
            }
            if self.created_skills_dir {
                let _ = fs::remove_dir(&skills_path);
                self.created_skills_dir = false;
            }
            if self.created_agents_dir {
                let _ = fs::remove_dir(self.cwd.join(".agents"));
                self.created_agents_dir = false;
            }
        } else {
            self.staged_names.clear();
            self.created_skills_dir = false;
            self.created_agents_dir = false;
        }
    }
}

impl Drop for StagedCodex {
    fn drop(&mut self) {
        self.clean();
    }
}

/// Stages verified skills into `<cwd>/.agents/skills/byok-<uuid>-<id>/` for Codex without touching
/// `$HOME/.codex` or `$HOME/.agents`.
pub(crate) fn stage_codex(launch: &Launch) -> Result<Option<StagedCodex>, OpenError> {
    if launch.skills.is_empty() {
        return Ok(None);
    }
    let scratch_path = canonical_scratch(&launch.scratch)?;
    let cwd_canonical = fs::canonicalize(&launch.cwd)
        .and_then(|path| Directory::full_path(&path))
        .map_err(|error| failed(format!("the workspace path is unavailable: {error}")))?;
    let cwd_dir = Directory::open(&cwd_canonical)
        .map_err(|error| failed(format!("the workspace path is unsafe: {error}")))?;

    let created_agents_dir = match cwd_dir.kind(Path::new(".agents")) {
        Ok(Kind::Directory) => false,
        Ok(Kind::Link | Kind::File | Kind::Other) => {
            return Err(failed(
                "workspace `.agents` is not a real directory; refusing to stage Codex skills",
            ));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Err(error) => return Err(failed(error)),
    };
    let agents_dir = cwd_dir
        .create_dir_all(Path::new(".agents"))
        .map_err(failed)?;
    let created_skills_dir = match agents_dir.kind(Path::new("skills")) {
        Ok(Kind::Directory) => false,
        Ok(Kind::Link | Kind::File | Kind::Other) => {
            return Err(failed(
                "workspace `.agents/skills` is not a real directory; refusing to stage Codex skills",
            ));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Err(error) => return Err(failed(error)),
    };
    let skills_dir = agents_dir
        .create_dir_all(Path::new("skills"))
        .map_err(failed)?;

    let mut staged = StagedCodex {
        cwd: cwd_canonical,
        staged_names: Vec::new(),
        created_skills_dir,
        created_agents_dir,
    };
    let run_id = Uuid::new_v4();
    for (index, skill) in launch.skills.iter().enumerate() {
        let src_dir = verify_skill_dir(skill, &scratch_path)?;
        let dst_name = format!("byok-{run_id}-{index}-{}", skill.id);
        let dst_dir = skills_dir
            .create_dir_all(Path::new(&dst_name))
            .map_err(failed)?;
        staged.staged_names.push(dst_name);
        let mut count = 0usize;
        let mut total = 0usize;
        let saw_entry =
            copy_verified_tree(&src_dir, &skill.dir, &dst_dir, &mut count, &mut total, true)?;
        if !saw_entry {
            return Err(failed(format!(
                "skill `{}` is missing {ENTRY_PATH}",
                skill.id
            )));
        }
    }
    Ok(Some(staged))
}

fn canonical_scratch(scratch: &Path) -> Result<PathBuf, OpenError> {
    if !scratch.is_absolute() {
        return Err(failed("execution scratch path must be absolute"));
    }
    let canonical = fs::canonicalize(scratch)
        .and_then(|path| Directory::full_path(&path))
        .map_err(|error| failed(format!("execution scratch path is unavailable: {error}")))?;
    // Ensure no symlink anywhere in the canonical scratch path.
    let _ = Directory::open(&canonical)
        .map_err(|error| failed(format!("execution scratch path is unsafe: {error}")))?;
    Ok(canonical)
}

fn verify_skill_dir(skill: &Skill, scratch_root: &Path) -> Result<Directory, OpenError> {
    if !is_valid_skill_id(&skill.id) || skill.name.trim().is_empty() {
        return Err(failed(format!("invalid skill metadata for `{}`", skill.id)));
    }
    if !skill.dir.is_absolute() {
        return Err(failed(format!(
            "skill `{}` path must be absolute inside scratch",
            skill.id
        )));
    }
    let meta = fs::symlink_metadata(&skill.dir)
        .map_err(|error| failed(format!("skill `{}` path is unreadable: {error}", skill.id)))?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(failed(format!(
            "skill `{}` path must be a non-symlink directory",
            skill.id
        )));
    }
    let canonical = fs::canonicalize(&skill.dir)
        .and_then(|path| Directory::full_path(&path))
        .map_err(|error| failed(format!("skill `{}` path is unreadable: {error}", skill.id)))?;
    if canonical == scratch_root || !canonical.starts_with(scratch_root) {
        return Err(failed(format!(
            "skill `{}` path must reside inside execution scratch",
            skill.id
        )));
    }
    Directory::open(&canonical)
        .map_err(|error| failed(format!("skill `{}` path is unsafe: {error}", skill.id)))
}

fn read_entry_markdown(skill: &Skill, dir: &Directory) -> Result<String, OpenError> {
    let mut file = dir
        .open_file(Path::new(ENTRY_PATH))
        .map_err(|error| failed(format!("skill `{}` {ENTRY_PATH}: {error}", skill.id)))?;
    if links(&file).map_err(failed)? != 1 {
        return Err(failed(format!(
            "skill `{}` {ENTRY_PATH} must not be hard-linked",
            skill.id
        )));
    }
    let mut bytes = Vec::new();
    std::io::Read::by_ref(&mut file)
        .take((MAX_FILE_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(failed)?;
    if bytes.len() > MAX_FILE_BYTES {
        return Err(failed(format!(
            "skill `{}` {ENTRY_PATH} exceeds {MAX_FILE_BYTES} bytes",
            skill.id
        )));
    }
    String::from_utf8(bytes)
        .map_err(|_| failed(format!("skill `{}` {ENTRY_PATH} is not UTF-8", skill.id)))
}

fn copy_verified_tree(
    src_dir: &Directory,
    src_path: &Path,
    dst_dir: &Directory,
    count: &mut usize,
    total: &mut usize,
    is_root: bool,
) -> Result<bool, OpenError> {
    let mut names = Vec::new();
    for item in fs::read_dir(src_path).map_err(failed)? {
        let item = item.map_err(failed)?;
        let name = item
            .file_name()
            .into_string()
            .map_err(|_| failed("skill directory contains non-UTF-8 entry"))?;
        names.push(name);
    }
    names.sort();

    let mut saw_entry = false;
    for name in names {
        match src_dir.kind(Path::new(&name)).map_err(failed)? {
            Kind::Link => {
                return Err(failed(format!(
                    "skill directory must not contain symbolic link `{name}`"
                )));
            }
            Kind::Directory => {
                let child_src = src_dir.open_dir(Path::new(&name)).map_err(failed)?;
                let child_dst = dst_dir.create_dir_all(Path::new(&name)).map_err(failed)?;
                let _ = copy_verified_tree(
                    &child_src,
                    &src_path.join(&name),
                    &child_dst,
                    count,
                    total,
                    false,
                )?;
            }
            Kind::File => {
                *count += 1;
                if *count > MAX_SKILL_FILES {
                    return Err(failed(format!(
                        "skill exceeds maximum of {MAX_SKILL_FILES} files"
                    )));
                }
                let mut src_file = src_dir.open_file(Path::new(&name)).map_err(failed)?;
                if links(&src_file).map_err(failed)? != 1 {
                    return Err(failed(format!(
                        "skill directory must not contain hard-linked file `{name}`"
                    )));
                }
                let mut bytes = Vec::new();
                std::io::Read::by_ref(&mut src_file)
                    .take((MAX_FILE_BYTES + 1) as u64)
                    .read_to_end(&mut bytes)
                    .map_err(failed)?;
                if bytes.len() > MAX_FILE_BYTES {
                    return Err(failed(format!(
                        "skill file `{name}` exceeds {MAX_FILE_BYTES} bytes"
                    )));
                }
                *total = total.saturating_add(bytes.len());
                if *total > MAX_SKILL_BYTES {
                    return Err(failed(format!(
                        "skill exceeds maximum of {MAX_SKILL_BYTES} bytes"
                    )));
                }
                let mut dst_file = dst_dir.create_new_file(Path::new(&name)).map_err(failed)?;
                dst_file.write_all(&bytes).map_err(failed)?;
                if is_root && name == ENTRY_PATH {
                    saw_entry = true;
                }
            }
            Kind::Other => {
                return Err(failed(format!(
                    "skill directory contains unsupported entry `{name}`"
                )));
            }
        }
    }
    Ok(saw_entry)
}

fn is_valid_skill_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_SKILL_ID_BYTES {
        return false;
    }
    if !bytes[0].is_ascii_lowercase() && !bytes[0].is_ascii_digit() {
        return false;
    }
    bytes
        .iter()
        .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'))
        && !id.contains("..")
}

fn failed(error: impl std::fmt::Display) -> OpenError {
    OpenError::Failed(error.to_string())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn make_launch(base: &Path) -> Launch {
        let cwd = base.join("workspace");
        let scratch = base.join("scratch");
        let state = base.join("state");
        for dir in [&cwd, &scratch, &state] {
            fs::create_dir_all(dir).unwrap();
        }
        Launch {
            cwd,
            scratch,
            state,
            env: BTreeMap::new(),
            executable: None,
            model: None,
            effort: None,
            temperature: None,
            instructions: None,
            provider: None,
            subscription: false,
            resume: None,
            provider_key: None,
            mcp_servers: Vec::new(),
            tool_gate: None,
            file_scope: None,
            read_only: false,
            without_asking: false,
            images: false,
            skills: Vec::new(),
            search: None,
            search_keys: byok_runtime::SearchKeys::default(),
            prepared: None,
        }
    }

    fn staged_skill(scratch: &Path, id: &str, name: &str, body: &str) -> Skill {
        let dir = scratch.join("skills").join(format!("0-{id}"));
        fs::create_dir_all(dir.join("ref")).unwrap();
        fs::write(dir.join("SKILL.md"), body).unwrap();
        fs::write(dir.join("ref/extra.txt"), "companion").unwrap();
        Skill {
            id: id.into(),
            name: name.into(),
            dir,
        }
    }

    #[test]
    fn delivers_skills_for_pi_claude_and_codex_and_cleans_up() {
        let root = tempfile::tempdir().unwrap();
        let base = Directory::full_path(&root.path().canonicalize().unwrap()).unwrap();
        let mut launch = make_launch(&base);
        launch.skills.push(staged_skill(
            &launch.scratch,
            "review",
            "Code Review",
            "---\nname: Code Review\ndescription: Review\n---\nCheck edge cases.\n",
        ));

        // 1. Pi inline entries.
        let pi_skills = for_pi(&launch).unwrap();
        assert_eq!(pi_skills.len(), 1);
        assert_eq!(pi_skills[0]["name"], "Code Review");
        assert!(
            pi_skills[0]["content"]
                .as_str()
                .unwrap()
                .contains("Check edge cases.")
        );

        // 2. Claude Code --plugin-dir bundle inside scratch.
        let plugin_dir = stage_claude(&launch).unwrap().unwrap();
        assert!(plugin_dir.starts_with(Directory::full_path(&launch.scratch).unwrap()));
        assert!(plugin_dir.join(".claude-plugin/plugin.json").is_file());
        assert!(plugin_dir.join("skills/0-review/SKILL.md").is_file());
        assert_eq!(
            fs::read_to_string(plugin_dir.join("skills/0-review/ref/extra.txt")).unwrap(),
            "companion"
        );

        // 3. Codex workspace staging and full cleanup on drop.
        let staged_root = launch.cwd.join(".agents/skills");
        assert!(!staged_root.exists());
        {
            let staged = stage_codex(&launch).unwrap().unwrap();
            assert_eq!(staged.staged_names.len(), 1);
            let copied = staged_root.join(&staged.staged_names[0]);
            assert!(copied.join("SKILL.md").is_file());
            assert_eq!(
                fs::read_to_string(copied.join("ref/extra.txt")).unwrap(),
                "companion"
            );
        }
        assert!(!launch.cwd.join(".agents").exists());
    }

    #[test]
    fn refuses_skill_outside_scratch_and_symlinked_codex_agents_dir() {
        let root = tempfile::tempdir().unwrap();
        let base = root.path().canonicalize().unwrap();
        let mut launch = make_launch(&base);
        let outside = base.join("outside-skill");
        fs::create_dir_all(&outside).unwrap();
        fs::write(
            outside.join("SKILL.md"),
            "---\nname: X\ndescription: Y\n---\n",
        )
        .unwrap();
        launch.skills.push(Skill {
            id: "escape".into(),
            name: "Escape".into(),
            dir: outside.clone(),
        });
        assert!(for_pi(&launch).is_err());
        assert!(stage_claude(&launch).is_err());
        assert!(stage_codex(&launch).is_err());

        #[cfg(unix)]
        {
            launch.skills = vec![staged_skill(
                &launch.scratch,
                "review",
                "Code Review",
                "---\nname: Code Review\ndescription: Review\n---\nbody\n",
            )];
            std::os::unix::fs::symlink(&outside, launch.cwd.join(".agents")).unwrap();
            assert!(stage_codex(&launch).is_err());
        }
    }
}
