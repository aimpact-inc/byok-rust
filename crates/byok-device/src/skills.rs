//! Device-local skill library: reads, validates, pins, and projects local `agentskills.io` skill
//! directories into an execution's scratch directory before claim.
//!
//! Pinning hashes every regular file in a skill directory and validates its `SKILL.md` frontmatter
//! against a closed allowlist (`name`, `description`, optional `license`). Local `agentskills.io`
//! fields that could influence runtime behavior (`compatibility`, `metadata`, `allowed-tools`) are
//! stripped from the projected `SKILL.md`, and any unknown or executable field is rejected.
//!
//! Before claiming a task, [`Skills::project`] re-walks every pinned directory without following
//! symlinks or hardlinks, verifies every file's size and SHA-256 against the pinned manifest, and
//! fails closed with [`DeclineCode::ContextHashMismatch`] if anything changed on disk.

use crate::runtimes::Refusal;
use byok_platform::directory::{Directory, FileVersion, Kind, links};
use byok_runtime::Skill;
use byok_wire::v9::common::SkillId;
use byok_wire::v9::lifecycle::DeclineCode;
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, Read as _, Write as _};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Capability advertised in `conn.hello` when this device accepts `requiredSkills` offers.
pub const SKILL_SELECTION_CAPABILITY: &str = "skill-selection";

const ENTRY_PATH: &str = "SKILL.md";
const MAX_PATH_BYTES: usize = 200;
const MAX_FILE_BYTES: usize = 262_144;
const MAX_SKILL_BYTES: usize = 4 * 1024 * 1024;
const MAX_SKILL_FILES: usize = 128;
const MAX_SKILL_DEPTH: usize = 16;
const MAX_SKILL_ENTRIES: usize = 1024;
const MAX_SKILLS: usize = 256;
const MAX_NAME_BYTES: usize = 64;
const MAX_DESCRIPTION_BYTES: usize = 1024;

const ALLOWED_FRONTMATTER_FIELDS: &[&str] = &["name", "description", "license"];
const BLOCK_SCALAR_FIELDS: &[&str] = &["description", "license"];
const REMOVED_LOCAL_FIELDS: &[&str] = &["compatibility", "metadata", "allowed-tools"];

/// Summary of one pinned local skill.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PinnedSkill {
    pub id: SkillId,
    pub name: String,
    pub description: String,
    pub digest: String,
    pub files: usize,
    pub bytes: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum SkillError {
    #[error("skill `{0}` path must be an absolute non-symlink directory")]
    InvalidPath(String),
    #[error("skill `{0}` contains a symbolic link or reparse point: {1}")]
    Symlink(String, String),
    #[error("skill `{0}` contains a hard-linked file: {1}")]
    Hardlink(String, String),
    #[error("skill `{0}` contains an unsupported non-regular entry: {1}")]
    UnsupportedFileType(String, String),
    #[error("skill `{0}` contains an unsafe relative path: {1}")]
    UnsafePath(String, String),
    #[error("skill `{0}` is missing required {ENTRY_PATH}")]
    MissingEntry(String),
    #[error("skill `{0}` has invalid {ENTRY_PATH} frontmatter: {1}")]
    Frontmatter(String, String),
    #[error("skill `{0}` exceeds the limit of {MAX_SKILL_FILES} files")]
    TooManyFiles(String),
    #[error("skill `{0}` file `{1}` exceeds the limit of {MAX_FILE_BYTES} bytes")]
    FileTooLarge(String, String),
    #[error("skill `{0}` exceeds the limit of {MAX_SKILL_BYTES} bytes")]
    SkillTooLarge(String),
    #[error("skill library exceeds the limit of {MAX_SKILLS} skills")]
    TooManySkills,
    #[error("invalid skill id `{0}`")]
    InvalidId(String),
    #[error("skill `{0}` changed while reading `{1}`")]
    Changed(String, String),
    #[error("skill `{0}` I/O error: {1}")]
    Io(String, io::Error),
}

#[derive(Clone, Debug)]
pub(crate) struct PinnedFile {
    pub(crate) path: String,
    pub(crate) sha256: [u8; 32],
    pub(crate) bytes: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct InspectedSkill {
    pub(crate) id: SkillId,
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) files: Vec<PinnedFile>,
    pub(crate) digest: String,
    pub(crate) total_bytes: u64,
}

#[derive(Clone, Debug)]
struct PinnedRecord {
    id: SkillId,
    name: String,
    description: String,
    root: PathBuf,
    files: Vec<PinnedFile>,
    digest: String,
    total_bytes: u64,
}

impl PinnedRecord {
    fn summary(&self) -> PinnedSkill {
        PinnedSkill {
            id: self.id.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            digest: self.digest.clone(),
            files: self.files.len(),
            bytes: self.total_bytes,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedSkill(PinnedRecord);

impl PreparedSkill {
    pub(crate) fn digest(&self) -> &str {
        &self.0.digest
    }
}

#[derive(Debug)]
pub(crate) struct SkillRollback(Vec<PinnedRecord>);

#[derive(Debug)]
pub(crate) enum SkillSwapError {
    TooManySkills,
    Collision(String),
}

/// Thread-safe library of pinned local skills for one device.
#[derive(Clone, Debug, Default)]
pub struct Skills(Arc<RwLock<BTreeMap<String, PinnedRecord>>>);

impl Skills {
    pub fn new() -> Self {
        Self::default()
    }

    /// Scans immediate subdirectories of `root`, pinning each subdirectory name as a [`SkillId`].
    /// Any symlink, invalid id, or invalid skill causes the scan to fail closed.
    pub fn from_root(root: &Path) -> Result<Self, SkillError> {
        let root_label = root.display().to_string();
        if !root.is_absolute() {
            return Err(SkillError::InvalidPath(root_label));
        }
        let meta = fs::symlink_metadata(root).map_err(|e| SkillError::Io(root_label.clone(), e))?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(SkillError::InvalidPath(root_label));
        }
        let canonical =
            fs::canonicalize(root).map_err(|e| SkillError::Io(root_label.clone(), e))?;
        let full_root =
            Directory::full_path(&canonical).map_err(|e| SkillError::Io(root_label.clone(), e))?;
        let dir = Directory::open(&full_root).map_err(|e| SkillError::Io(root_label.clone(), e))?;

        let mut names = Vec::new();
        if let ControlFlow::Break(error) = dir
            .each_name(|os_name| {
                if names.len() >= MAX_SKILL_ENTRIES {
                    return ControlFlow::Break(SkillError::TooManySkills);
                }
                match os_name.into_string() {
                    Ok(name) => {
                        names.push(name);
                        ControlFlow::Continue(())
                    }
                    Err(_) => ControlFlow::Break(SkillError::InvalidId("<non-utf8>".into())),
                }
            })
            .map_err(|e| SkillError::Io(root_label.clone(), e))?
        {
            return Err(error);
        }
        names.sort();

        let skills = Self::new();
        for name in names {
            match dir
                .kind(Path::new(&name))
                .map_err(|e| SkillError::Io(name.clone(), e))?
            {
                Kind::Link => return Err(SkillError::Symlink(name.clone(), name)),
                Kind::Directory => {
                    let id =
                        SkillId::new(&name).map_err(|_| SkillError::InvalidId(name.clone()))?;
                    skills.pin(id, &full_root.join(&name))?;
                }
                Kind::File | Kind::Other => {
                    return Err(SkillError::UnsupportedFileType(name.clone(), name));
                }
            }
        }
        Ok(skills)
    }

    /// Validates, hashes, and pins a single local skill directory under `id`. Replaces an existing
    /// pin with the same `id`.
    pub fn pin(&self, id: SkillId, path: &Path) -> Result<PinnedSkill, SkillError> {
        let record = pin_directory(id.clone(), path)?;
        let summary = record.summary();
        let key = id.as_str().to_owned();
        let mut guard = self.write();
        if !guard.contains_key(&key) && guard.len() >= MAX_SKILLS {
            return Err(SkillError::TooManySkills);
        }
        guard.insert(key, record);
        Ok(summary)
    }

    /// Removes a pinned skill by `id`. Returns `true` if one was present.
    pub fn remove(&self, id: &SkillId) -> bool {
        self.write().remove(id.as_str()).is_some()
    }

    pub fn contains(&self, id: &SkillId) -> bool {
        self.read().contains_key(id.as_str())
    }

    pub fn list(&self) -> Vec<PinnedSkill> {
        self.read().values().map(PinnedRecord::summary).collect()
    }

    /// Returns `true` if `id` is currently pinned with its canonical root under `prefix`.
    pub(crate) fn is_pinned_under(&self, id: &SkillId, prefix: &Path) -> bool {
        self.read()
            .get(id.as_str())
            .is_some_and(|record| record.root.starts_with(prefix))
    }

    /// Checks whether replacing skills owned under `owned_prefix` (listed in `replacing`) with
    /// `new_ids` fits within `MAX_SKILLS`.
    pub(crate) fn has_capacity_under(
        &self,
        new_ids: &[SkillId],
        replacing: &BTreeSet<String>,
        owned_prefix: &Path,
    ) -> bool {
        let guard = self.read();
        let owned_replaced: BTreeSet<&str> = replacing
            .iter()
            .filter(|id| {
                guard
                    .get(id.as_str())
                    .is_some_and(|record| record.root.starts_with(owned_prefix))
            })
            .map(String::as_str)
            .collect();
        let kept = guard
            .keys()
            .filter(|key| !owned_replaced.contains(key.as_str()))
            .count();
        let added = new_ids
            .iter()
            .filter(|id| !guard.contains_key(id.as_str()) || owned_replaced.contains(id.as_str()))
            .count();
        kept.saturating_add(added) <= MAX_SKILLS
    }

    /// Validates and hashes skill directories on disk ahead of committing external stores.
    pub(crate) fn prepare_pins(
        pin: &[(SkillId, PathBuf)],
    ) -> Result<Vec<PreparedSkill>, SkillError> {
        let mut records = Vec::with_capacity(pin.len());
        for (id, path) in pin {
            records.push(PreparedSkill(pin_directory(id.clone(), path)?));
        }
        Ok(records)
    }

    /// Atomically pins every record whose `id` is not already present (never clobbering existing
    /// user or product pins), or mutates nothing if `MAX_SKILLS` would be exceeded.
    pub(crate) fn pin_if_absent_many(
        &self,
        prepared: Vec<PreparedSkill>,
    ) -> Result<(), SkillError> {
        let mut guard = self.write();
        let mut to_insert = Vec::new();
        for PreparedSkill(record) in prepared {
            if !guard.contains_key(record.id.as_str()) {
                to_insert.push(record);
            }
        }
        if guard.len().saturating_add(to_insert.len()) > MAX_SKILLS {
            return Err(SkillError::TooManySkills);
        }
        for record in to_insert {
            guard.insert(record.id.as_str().to_owned(), record);
        }
        Ok(())
    }

    /// Atomically removes `remove` IDs (only if currently pinned under `owned_prefix`) and inserts
    /// `prepared` under one write lock. Fails closed without mutating the library if any target ID
    /// is currently owned outside `owned_prefix` or if `MAX_SKILLS` would be exceeded.
    pub(crate) fn commit_under(
        &self,
        owned_prefix: &Path,
        remove: &[SkillId],
        prepared: Vec<PreparedSkill>,
    ) -> Result<SkillRollback, SkillSwapError> {
        let mut guard = self.write();
        for PreparedSkill(record) in &prepared {
            if let Some(existing) = guard.get(record.id.as_str())
                && !existing.root.starts_with(owned_prefix)
            {
                return Err(SkillSwapError::Collision(record.id.as_str().to_owned()));
            }
        }
        let remove_owned: BTreeSet<&str> = remove
            .iter()
            .map(SkillId::as_str)
            .filter(|id| {
                guard
                    .get(*id)
                    .is_some_and(|record| record.root.starts_with(owned_prefix))
            })
            .collect();
        let mut next_len = guard
            .keys()
            .filter(|key| !remove_owned.contains(key.as_str()))
            .count();
        for PreparedSkill(record) in &prepared {
            let key = record.id.as_str();
            if !guard.contains_key(key) || remove_owned.contains(key) {
                next_len += 1;
            }
        }
        if next_len > MAX_SKILLS {
            return Err(SkillSwapError::TooManySkills);
        }
        let mut previous = BTreeMap::new();
        for id in remove {
            if guard
                .get(id.as_str())
                .is_some_and(|record| record.root.starts_with(owned_prefix))
                && let Some(old) = guard.remove(id.as_str())
            {
                previous.insert(old.id.as_str().to_owned(), old);
            }
        }
        for PreparedSkill(record) in prepared {
            let key = record.id.as_str().to_owned();
            if let Some(old) = guard.insert(key.clone(), record) {
                previous.entry(key).or_insert(old);
            }
        }
        Ok(SkillRollback(previous.into_values().collect()))
    }

    /// Reverts a prior [`Self::commit_under`] in memory without touching any skill pinned outside
    /// `owned_prefix`.
    pub(crate) fn rollback_under(
        &self,
        owned_prefix: &Path,
        inserted: &[SkillId],
        previous: SkillRollback,
    ) {
        let mut guard = self.write();
        for id in inserted {
            if guard
                .get(id.as_str())
                .is_some_and(|record| record.root.starts_with(owned_prefix))
            {
                guard.remove(id.as_str());
            }
        }
        for record in previous.0 {
            let key = record.id.as_str();
            let can_restore = guard
                .get(key)
                .is_none_or(|existing| existing.root.starts_with(owned_prefix));
            if can_restore {
                guard.insert(key.to_owned(), record);
            }
        }
    }

    /// Removes only those skill pins in `ids` whose canonical root lives under `owned_prefix`.
    pub(crate) fn remove_many_if_under(&self, ids: &[SkillId], owned_prefix: &Path) {
        let mut guard = self.write();
        for id in ids {
            if guard
                .get(id.as_str())
                .is_some_and(|record| record.root.starts_with(owned_prefix))
            {
                guard.remove(id.as_str());
            }
        }
    }

    /// Verifies every requested skill byte-for-byte against its pinned manifest and projects
    /// sanitized copies into `scratch/skills/`. Runs before claim so missing or modified skills
    /// decline with a fixed wire code.
    ///
    /// Holds a shared read lock across disk verification so a concurrent plugin upgrade or removal
    /// waits to swap pins before deleting the previous generation directory.
    pub(crate) fn project(&self, ids: &[SkillId], scratch: &Path) -> Result<Vec<Skill>, Refusal> {
        let unique: BTreeSet<&str> = ids.iter().map(SkillId::as_str).collect();
        let guard = self.read();
        let mut records = Vec::with_capacity(unique.len());
        for id in unique {
            let record = guard.get(id).ok_or_else(|| skill_missing(id))?;
            records.push(record);
        }

        let scratch_full = Directory::full_path(scratch).map_err(|error| {
            integrity_refusal(
                "scratch",
                format!("execution scratch path is unsafe: {error}"),
            )
        })?;
        let scratch_dir = Directory::open(&scratch_full).map_err(|error| {
            integrity_refusal(
                "scratch",
                format!("execution scratch path is unsafe: {error}"),
            )
        })?;
        let skills_root = scratch_dir
            .create_dir_all(Path::new("skills"))
            .map_err(|error| {
                integrity_refusal(
                    "scratch",
                    format!("cannot create skills staging dir: {error}"),
                )
            })?;
        let skills_root_path = scratch_full.join("skills");

        let mut projected = Vec::with_capacity(records.len());
        for (index, record) in records.iter().enumerate() {
            let dir = project_one(record, index, &skills_root, &skills_root_path)?;
            projected.push(Skill {
                id: record.id.as_str().to_owned(),
                name: record.name.clone(),
                dir,
            });
        }
        Ok(projected)
    }

    fn read(&self) -> RwLockReadGuard<'_, BTreeMap<String, PinnedRecord>> {
        self.0.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, BTreeMap<String, PinnedRecord>> {
        self.0.write().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(crate) fn skill_missing(id: &str) -> Refusal {
    Refusal {
        reason: format!("the required skill `{id}` is not configured on this device"),
        code: Some(DeclineCode::OfferCapabilityMissing),
        cause: None,
        retryable: false,
    }
}

fn integrity_refusal(id: &str, why: impl std::fmt::Display) -> Refusal {
    Refusal {
        reason: format!("the pinned skill `{id}` failed integrity verification: {why}"),
        code: Some(DeclineCode::ContextHashMismatch),
        cause: None,
        retryable: false,
    }
}

fn pin_directory(id: SkillId, path: &Path) -> Result<PinnedRecord, SkillError> {
    let label = id.as_str().to_owned();
    if !path.is_absolute() {
        return Err(SkillError::InvalidPath(label));
    }
    let meta = fs::symlink_metadata(path).map_err(|e| SkillError::Io(label.clone(), e))?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(SkillError::InvalidPath(label));
    }
    let canonical = fs::canonicalize(path).map_err(|e| SkillError::Io(label.clone(), e))?;
    let full_root =
        Directory::full_path(&canonical).map_err(|e| SkillError::Io(label.clone(), e))?;
    let root_dir = Directory::open(&full_root).map_err(|e| SkillError::Io(label.clone(), e))?;
    let inspected = inspect_skill_dir(id, &root_dir)?;

    Ok(PinnedRecord {
        id: inspected.id,
        name: inspected.name,
        description: inspected.description,
        root: full_root,
        files: inspected.files,
        digest: inspected.digest,
        total_bytes: inspected.total_bytes,
    })
}

/// Validates and hashes one already-opened skill directory without following symlinks or hardlinks.
pub(crate) fn inspect_skill_dir(
    id: SkillId,
    root_dir: &Directory,
) -> Result<InspectedSkill, SkillError> {
    let label = id.as_str().to_owned();
    let mut files = Vec::new();
    let mut total_bytes = 0usize;
    let mut entries_seen = 0usize;
    let mut entry = None::<LocalSkillEntry>;
    walk_and_pin(
        &label,
        root_dir,
        "",
        0,
        &mut entries_seen,
        &mut files,
        &mut total_bytes,
        &mut entry,
    )?;

    let Some(entry) = entry else {
        return Err(SkillError::MissingEntry(label));
    };
    files.sort_by(|left, right| left.path.cmp(&right.path));
    let digest = compute_digest(&label, &entry.name, &entry.description, &files);

    Ok(InspectedSkill {
        id,
        name: entry.name,
        description: entry.description,
        files,
        digest,
        total_bytes: total_bytes as u64,
    })
}

/// Copies all regular files from a verified skill directory into a brand-new destination directory
/// without following symlinks or hardlinks, enforcing the same path and size limits as pinning and
/// syncing every written file and directory before returning.
pub(crate) fn copy_skill_dir(
    label: &str,
    src_dir: &Directory,
    dst_dir: &Directory,
) -> Result<(), SkillError> {
    let mut file_count = 0usize;
    let mut total_bytes = 0usize;
    let mut entries_seen = 0usize;
    walk_and_copy(
        label,
        src_dir,
        dst_dir,
        "",
        0,
        &mut entries_seen,
        &mut file_count,
        &mut total_bytes,
    )
}

#[allow(clippy::too_many_arguments)]
fn walk_and_copy(
    label: &str,
    src_dir: &Directory,
    dst_dir: &Directory,
    rel_prefix: &str,
    depth: usize,
    entries_seen: &mut usize,
    file_count: &mut usize,
    total_bytes: &mut usize,
) -> Result<(), SkillError> {
    if depth > MAX_SKILL_DEPTH {
        return Err(SkillError::UnsafePath(
            label.to_owned(),
            rel_prefix.to_owned(),
        ));
    }
    let names = list_bounded_utf8_names(label, src_dir, entries_seen)?;

    for name in names {
        let rel = if rel_prefix.is_empty() {
            name.clone()
        } else {
            format!("{rel_prefix}/{name}")
        };
        if !is_safe_relative_path(&rel) {
            return Err(SkillError::UnsafePath(label.to_owned(), rel));
        }
        match src_dir
            .kind(Path::new(&name))
            .map_err(|e| SkillError::Io(label.to_owned(), e))?
        {
            Kind::Link => return Err(SkillError::Symlink(label.to_owned(), rel)),
            Kind::Directory => {
                let src_child = src_dir
                    .open_dir(Path::new(&name))
                    .map_err(|e| SkillError::Io(label.to_owned(), e))?;
                let dst_child = dst_dir
                    .create_dir_all(Path::new(&name))
                    .map_err(|e| SkillError::Io(label.to_owned(), e))?;
                walk_and_copy(
                    label,
                    &src_child,
                    &dst_child,
                    &rel,
                    depth + 1,
                    entries_seen,
                    file_count,
                    total_bytes,
                )?;
            }
            Kind::File => {
                if *file_count >= MAX_SKILL_FILES {
                    return Err(SkillError::TooManyFiles(label.to_owned()));
                }
                let file = src_dir
                    .open_file(Path::new(&name))
                    .map_err(|e| SkillError::Io(label.to_owned(), e))?;
                let bytes = read_verified_file(label, &rel, file)?;
                *total_bytes = total_bytes.saturating_add(bytes.len());
                if *total_bytes > MAX_SKILL_BYTES {
                    return Err(SkillError::SkillTooLarge(label.to_owned()));
                }
                *file_count += 1;
                let mut out = dst_dir
                    .create_new_file(Path::new(&name))
                    .map_err(|e| SkillError::Io(label.to_owned(), e))?;
                out.write_all(&bytes)
                    .map_err(|e| SkillError::Io(label.to_owned(), e))?;
                out.sync_all()
                    .map_err(|e| SkillError::Io(label.to_owned(), e))?;
            }
            Kind::Other => return Err(SkillError::UnsupportedFileType(label.to_owned(), rel)),
        }
    }
    dst_dir
        .sync()
        .map_err(|e| SkillError::Io(label.to_owned(), e))?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn walk_and_pin(
    label: &str,
    dir: &Directory,
    rel_prefix: &str,
    depth: usize,
    entries_seen: &mut usize,
    files: &mut Vec<PinnedFile>,
    total_bytes: &mut usize,
    entry: &mut Option<LocalSkillEntry>,
) -> Result<(), SkillError> {
    if depth > MAX_SKILL_DEPTH {
        return Err(SkillError::UnsafePath(
            label.to_owned(),
            rel_prefix.to_owned(),
        ));
    }
    let names = list_bounded_utf8_names(label, dir, entries_seen)?;

    for name in names {
        let rel = if rel_prefix.is_empty() {
            name.clone()
        } else {
            format!("{rel_prefix}/{name}")
        };
        if !is_safe_relative_path(&rel) {
            return Err(SkillError::UnsafePath(label.to_owned(), rel));
        }
        match dir
            .kind(Path::new(&name))
            .map_err(|e| SkillError::Io(label.to_owned(), e))?
        {
            Kind::Link => return Err(SkillError::Symlink(label.to_owned(), rel)),
            Kind::Directory => {
                let child = dir
                    .open_dir(Path::new(&name))
                    .map_err(|e| SkillError::Io(label.to_owned(), e))?;
                walk_and_pin(
                    label,
                    &child,
                    &rel,
                    depth + 1,
                    entries_seen,
                    files,
                    total_bytes,
                    entry,
                )?;
            }
            Kind::File => {
                if files.len() >= MAX_SKILL_FILES {
                    return Err(SkillError::TooManyFiles(label.to_owned()));
                }
                let file = dir
                    .open_file(Path::new(&name))
                    .map_err(|e| SkillError::Io(label.to_owned(), e))?;
                let bytes = read_verified_file(label, &rel, file)?;
                *total_bytes = total_bytes.saturating_add(bytes.len());
                if *total_bytes > MAX_SKILL_BYTES {
                    return Err(SkillError::SkillTooLarge(label.to_owned()));
                }
                if rel == ENTRY_PATH {
                    let text = std::str::from_utf8(&bytes).map_err(|_| {
                        SkillError::Frontmatter(label.to_owned(), "SKILL.md is not UTF-8".into())
                    })?;
                    *entry = Some(parse_local_skill_entry(label, text)?);
                }
                let sha256: [u8; 32] = Sha256::digest(&bytes).into();
                files.push(PinnedFile {
                    path: rel,
                    sha256,
                    bytes: bytes.len() as u64,
                });
            }
            Kind::Other => return Err(SkillError::UnsupportedFileType(label.to_owned(), rel)),
        }
    }
    Ok(())
}

fn read_verified_file(label: &str, rel: &str, mut file: File) -> Result<Vec<u8>, SkillError> {
    if links(&file).map_err(|e| SkillError::Io(label.to_owned(), e))? != 1 {
        return Err(SkillError::Hardlink(label.to_owned(), rel.to_owned()));
    }
    let before = FileVersion::of(&file).map_err(|e| SkillError::Io(label.to_owned(), e))?;
    let mut bytes = Vec::new();
    io::Read::by_ref(&mut file)
        .take((MAX_FILE_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|e| SkillError::Io(label.to_owned(), e))?;
    if bytes.len() > MAX_FILE_BYTES {
        return Err(SkillError::FileTooLarge(label.to_owned(), rel.to_owned()));
    }
    let after = FileVersion::of(&file).map_err(|e| SkillError::Io(label.to_owned(), e))?;
    if before != after {
        return Err(SkillError::Changed(label.to_owned(), rel.to_owned()));
    }
    Ok(bytes)
}

fn project_one(
    pinned: &PinnedRecord,
    index: usize,
    skills_root: &Directory,
    skills_root_path: &Path,
) -> Result<PathBuf, Refusal> {
    let label = pinned.id.as_str();
    let fail = |why: String| integrity_refusal(label, why);

    // Re-open the pinned canonical root without following symlinks anywhere in its path.
    let root_dir = Directory::open(&pinned.root).map_err(|error| fail(error.to_string()))?;

    let mut observed: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let expected_paths: BTreeSet<&str> = pinned.files.iter().map(|f| f.path.as_str()).collect();
    let mut entries_seen = 0usize;
    walk_and_verify(
        label,
        &root_dir,
        "",
        0,
        &mut entries_seen,
        &expected_paths,
        &mut observed,
    )?;

    if observed.len() != pinned.files.len() {
        return Err(fail("one or more pinned files are missing".into()));
    }

    let mut sanitized_entry = None::<String>;
    for file in &pinned.files {
        let Some(bytes) = observed.get(&file.path) else {
            return Err(fail(format!("pinned file `{}` is missing", file.path)));
        };
        if bytes.len() as u64 != file.bytes {
            return Err(fail(format!("pinned file `{}` changed size", file.path)));
        }
        let actual: [u8; 32] = Sha256::digest(bytes).into();
        if actual != file.sha256 {
            return Err(fail(format!("pinned file `{}` changed content", file.path)));
        }
        if file.path == ENTRY_PATH {
            let text = std::str::from_utf8(bytes)
                .map_err(|_| fail("SKILL.md is not valid UTF-8".into()))?;
            let parsed = parse_local_skill_entry(label, text).map_err(|e| fail(e.to_string()))?;
            if parsed.name != pinned.name || parsed.description != pinned.description {
                return Err(fail("SKILL.md metadata no longer matches pin".into()));
            }
            sanitized_entry = Some(parsed.entry_text);
        }
    }
    let Some(sanitized_entry) = sanitized_entry else {
        return Err(fail("SKILL.md is missing".into()));
    };

    let dir_name = format!("{index}-{label}");
    let target_dir = skills_root
        .create_dir_all(Path::new(&dir_name))
        .map_err(|error| fail(format!("cannot create staging directory: {error}")))?;
    for file in &pinned.files {
        let rel = Path::new(&file.path);
        if let Some(parent) = rel.parent().filter(|p| !p.as_os_str().is_empty()) {
            target_dir
                .create_dir_all(parent)
                .map_err(|error| fail(format!("cannot create staging subdir: {error}")))?;
        }
        let mut out = target_dir.create_new_file(rel).map_err(|error| {
            fail(format!(
                "cannot create staged file `{}`: {error}",
                file.path
            ))
        })?;
        let data = if file.path == ENTRY_PATH {
            sanitized_entry.as_bytes()
        } else {
            observed
                .get(&file.path)
                .map(Vec::as_slice)
                .unwrap_or_default()
        };
        out.write_all(data)
            .map_err(|error| fail(format!("cannot write staged file `{}`: {error}", file.path)))?;
    }

    let target_path = skills_root_path.join(dir_name);
    Directory::full_path(&target_path).map_err(|error| fail(error.to_string()))
}

fn list_bounded_utf8_names(
    label: &str,
    dir: &Directory,
    entries_seen: &mut usize,
) -> Result<Vec<String>, SkillError> {
    let mut names = Vec::new();
    if let ControlFlow::Break(error) = dir
        .each_name(|os_name| {
            *entries_seen = entries_seen.saturating_add(1);
            if *entries_seen > MAX_SKILL_ENTRIES {
                return ControlFlow::Break(SkillError::TooManyFiles(label.to_owned()));
            }
            match os_name.into_string() {
                Ok(name) => {
                    names.push(name);
                    ControlFlow::Continue(())
                }
                Err(_) => ControlFlow::Break(SkillError::UnsafePath(
                    label.to_owned(),
                    "<non-utf8>".into(),
                )),
            }
        })
        .map_err(|e| SkillError::Io(label.to_owned(), e))?
    {
        return Err(error);
    }
    names.sort();
    Ok(names)
}

fn walk_and_verify(
    label: &str,
    dir: &Directory,
    rel_prefix: &str,
    depth: usize,
    entries_seen: &mut usize,
    expected_paths: &BTreeSet<&str>,
    observed: &mut BTreeMap<String, Vec<u8>>,
) -> Result<(), Refusal> {
    let fail = |why: String| integrity_refusal(label, why);
    if depth > MAX_SKILL_DEPTH {
        return Err(fail(format!("exceeds maximum depth at `{rel_prefix}`")));
    }
    let names =
        list_bounded_utf8_names(label, dir, entries_seen).map_err(|e| fail(e.to_string()))?;

    for name in names {
        let rel = if rel_prefix.is_empty() {
            name.clone()
        } else {
            format!("{rel_prefix}/{name}")
        };
        if !is_safe_relative_path(&rel) {
            return Err(fail(format!("contains unsafe path `{rel}`")));
        }
        match dir
            .kind(Path::new(&name))
            .map_err(|e| fail(e.to_string()))?
        {
            Kind::Link => return Err(fail(format!("contains symbolic link `{rel}`"))),
            Kind::Directory => {
                let child = dir
                    .open_dir(Path::new(&name))
                    .map_err(|e| fail(e.to_string()))?;
                walk_and_verify(
                    label,
                    &child,
                    &rel,
                    depth + 1,
                    entries_seen,
                    expected_paths,
                    observed,
                )?;
            }
            Kind::File => {
                if !expected_paths.contains(rel.as_str()) {
                    return Err(fail(format!("contains unexpected unpinned file `{rel}`")));
                }
                let file = dir
                    .open_file(Path::new(&name))
                    .map_err(|e| fail(e.to_string()))?;
                let bytes = read_verified_file(label, &rel, file)
                    .map_err(|error| fail(error.to_string()))?;
                observed.insert(rel, bytes);
            }
            Kind::Other => return Err(fail(format!("contains non-regular entry `{rel}`"))),
        }
    }
    Ok(())
}

fn is_safe_relative_path(path: &str) -> bool {
    if path.is_empty() || path.len() > MAX_PATH_BYTES {
        return false;
    }
    for segment in path.split('/') {
        let bytes = segment.as_bytes();
        let Some(&first) = bytes.first() else {
            return false;
        };
        if !(first.is_ascii_alphanumeric() || first == b'_') {
            return false;
        }
        if !bytes
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return false;
        }
    }
    true
}

struct LocalSkillEntry {
    name: String,
    description: String,
    entry_text: String,
}

fn parse_local_skill_entry(label: &str, text: &str) -> Result<LocalSkillEntry, SkillError> {
    let reject = |msg: &str| SkillError::Frontmatter(label.to_owned(), msg.to_owned());
    let lines: Vec<&str> = text.split('\n').collect();
    if lines.first().map(|line| line.trim_end()) != Some("---") {
        return Err(reject("must open with a `---` frontmatter delimiter"));
    }
    let Some(closing) = lines
        .iter()
        .enumerate()
        .skip(1)
        .find_map(|(idx, line)| (line.trim_end() == "---").then_some(idx))
    else {
        return Err(reject("frontmatter block is not closed by `---`"));
    };

    let mut fields: BTreeMap<String, String> = BTreeMap::new();
    let mut removed: BTreeSet<String> = BTreeSet::new();
    let mut kept_lines: Vec<&str> = Vec::new();
    let mut removing = false;
    let mut idx = 1usize;

    while idx < closing {
        let line = lines[idx];
        if line.trim().is_empty() {
            idx += 1;
            continue;
        }
        if removing && (line.starts_with(' ') || line.starts_with('\t')) {
            idx += 1;
            continue;
        }
        let Some((key, value)) = parse_frontmatter_line(line) else {
            return Err(reject("frontmatter line is not a `key: value` pair"));
        };
        if REMOVED_LOCAL_FIELDS.contains(&key) {
            if !removed.insert(key.to_owned()) {
                return Err(SkillError::Frontmatter(
                    label.to_owned(),
                    format!("frontmatter key `{key}` is declared twice"),
                ));
            }
            removing = true;
            idx += 1;
            continue;
        }
        removing = false;
        if !ALLOWED_FRONTMATTER_FIELDS.contains(&key) {
            return Err(SkillError::Frontmatter(
                label.to_owned(),
                format!(
                    "frontmatter key `{key}` is not permitted (allowed: name, description, license)"
                ),
            ));
        }
        let trimmed_value = value.trim();
        let (parsed_value, consumed_end) = if trimmed_value.starts_with(['>', '|']) {
            if !BLOCK_SCALAR_FIELDS.contains(&key) {
                return Err(SkillError::Frontmatter(
                    label.to_owned(),
                    format!("frontmatter key `{key}` does not allow block scalars"),
                ));
            }
            let (scalar, end_idx) =
                parse_block_scalar(label, key, trimmed_value, &lines, idx + 1, closing)?;
            kept_lines.extend_from_slice(&lines[idx..end_idx]);
            (scalar, end_idx)
        } else {
            let Some(unquoted) = unquote_scalar(value) else {
                return Err(SkillError::Frontmatter(
                    label.to_owned(),
                    format!("frontmatter key `{key}` has an invalid quoted scalar"),
                ));
            };
            kept_lines.push(line);
            (unquoted, idx + 1)
        };
        if fields.insert(key.to_owned(), parsed_value).is_some() {
            return Err(SkillError::Frontmatter(
                label.to_owned(),
                format!("frontmatter key `{key}` is declared twice"),
            ));
        }
        idx = consumed_end;
    }

    let name = fields
        .remove("name")
        .filter(|value| !value.is_empty() && value.len() <= MAX_NAME_BYTES)
        .ok_or_else(|| reject("missing or invalid `name` field"))?;
    let description = fields
        .remove("description")
        .filter(|value| !value.trim().is_empty() && value.len() <= MAX_DESCRIPTION_BYTES)
        .ok_or_else(|| reject("missing or invalid `description` field"))?;

    let entry_text = if removed.is_empty() {
        text.to_owned()
    } else {
        let mut rebuilt = String::with_capacity(text.len());
        rebuilt.push_str("---\n");
        for line in kept_lines {
            rebuilt.push_str(line);
            rebuilt.push('\n');
        }
        rebuilt.push_str("---");
        for line in &lines[closing + 1..] {
            rebuilt.push('\n');
            rebuilt.push_str(line);
        }
        rebuilt
    };

    Ok(LocalSkillEntry {
        name,
        description,
        entry_text,
    })
}

fn parse_block_scalar(
    label: &str,
    key: &str,
    header: &str,
    lines: &[&str],
    start_idx: usize,
    closing: usize,
) -> Result<(String, usize), SkillError> {
    let err = |msg: String| SkillError::Frontmatter(label.to_owned(), msg);
    let (folded, chomp) = match header {
        ">" => (true, None),
        ">-" => (true, Some('-')),
        ">+" => (true, Some('+')),
        "|" => (false, None),
        "|-" => (false, Some('-')),
        "|+" => (false, Some('+')),
        _ => {
            return Err(err(format!(
                "frontmatter key `{key}` has an unsupported block scalar header `{header}`"
            )));
        }
    };

    enum BlockLine<'a> {
        Content(&'a str),
        Blank,
    }

    let mut block_indent: Option<usize> = None;
    let mut items: Vec<BlockLine<'_>> = Vec::new();
    let mut pending_blanks = 0usize;
    let mut last_content_end = start_idx;
    let mut idx = start_idx;

    while idx < closing {
        let raw = lines[idx];
        let line = raw.strip_suffix('\r').unwrap_or(raw);
        if line.contains('\r') || line.contains('\0') {
            return Err(err(format!(
                "frontmatter key `{key}` block scalar contains invalid control character"
            )));
        }
        if line.starts_with('\t') {
            return Err(err(format!(
                "frontmatter key `{key}` block scalar must not be indented with tabs"
            )));
        }
        if line.trim().is_empty() {
            pending_blanks += 1;
            idx += 1;
            continue;
        }
        let indent = line.bytes().take_while(|&b| b == b' ').count();
        if indent == 0 {
            break;
        }
        let bi = match block_indent {
            Some(expected) => {
                if indent < expected {
                    return Err(err(format!(
                        "frontmatter key `{key}` block scalar has inconsistent indentation"
                    )));
                }
                expected
            }
            None => {
                block_indent = Some(indent);
                indent
            }
        };
        for _ in 0..pending_blanks {
            items.push(BlockLine::Blank);
        }
        pending_blanks = 0;
        items.push(BlockLine::Content(&line[bi..]));
        idx += 1;
        last_content_end = idx;
    }

    if items.is_empty() {
        return Err(err(format!(
            "frontmatter key `{key}` block scalar must not be empty"
        )));
    }

    let mut out = String::new();
    if folded {
        let mut blanks = 0usize;
        let mut prev_more: Option<bool> = None;
        for item in items {
            match item {
                BlockLine::Blank => blanks += 1,
                BlockLine::Content(text) => {
                    let next_more = text.starts_with([' ', '\t']);
                    if let Some(pm) = prev_more {
                        if blanks == 0 {
                            out.push(if !pm && !next_more { ' ' } else { '\n' });
                        } else {
                            let newlines = if !pm && !next_more {
                                blanks
                            } else {
                                blanks + 1
                            };
                            for _ in 0..newlines {
                                out.push('\n');
                            }
                        }
                    }
                    out.push_str(text);
                    prev_more = Some(next_more);
                    blanks = 0;
                }
            }
        }
    } else {
        for (i, item) in items.into_iter().enumerate() {
            if i > 0 {
                out.push('\n');
            }
            if let BlockLine::Content(text) = item {
                out.push_str(text);
            }
        }
    }

    let consumed_end = match chomp {
        Some('-') => last_content_end,
        None => {
            out.push('\n');
            last_content_end
        }
        Some('+') => {
            out.push('\n');
            for _ in 0..pending_blanks {
                out.push('\n');
            }
            last_content_end + pending_blanks
        }
        Some(_) => last_content_end,
    };

    if out.trim().is_empty() {
        return Err(err(format!(
            "frontmatter key `{key}` block scalar must not be empty"
        )));
    }
    Ok((out, consumed_end))
}

fn parse_frontmatter_line(line: &str) -> Option<(&str, &str)> {
    let colon = line.find(':')?;
    let key = &line[..colon];
    let key_bytes = key.as_bytes();
    let &first = key_bytes.first()?;
    if !first.is_ascii_alphabetic() {
        return None;
    }
    if !key_bytes
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return None;
    }
    let rest = &line[colon + 1..];
    if !rest.is_empty() && !rest.starts_with([' ', '\t']) {
        return None;
    }
    Some((key, rest.trim_start_matches([' ', '\t'])))
}

fn unquote_scalar(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.len() >= 2 {
        let bytes = trimmed.as_bytes();
        if bytes[0] == b'\'' && bytes[bytes.len() - 1] == b'\'' {
            let inner = &trimmed[1..trimmed.len() - 1];
            let without_escaped = inner.replace("''", "");
            if without_escaped.contains('\'') {
                return None;
            }
            return Some(inner.replace("''", "'"));
        }
        if bytes[0] == b'"' && bytes[bytes.len() - 1] == b'"' {
            let inner = &trimmed[1..trimmed.len() - 1];
            let mut out = String::with_capacity(inner.len());
            let mut chars = inner.chars();
            while let Some(ch) = chars.next() {
                if ch == '"' {
                    return None;
                }
                if ch != '\\' {
                    out.push(ch);
                    continue;
                }
                match chars.next() {
                    Some('"') => out.push('"'),
                    Some('\\') => out.push('\\'),
                    _ => return None,
                }
            }
            return Some(out);
        }
    }
    Some(trimmed.to_owned())
}

fn compute_digest(id: &str, name: &str, description: &str, files: &[PinnedFile]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"byok-local-skill-v1\n");
    hasher.update(id.as_bytes());
    hasher.update(b"\n");
    hasher.update(name.as_bytes());
    hasher.update(b"\n");
    hasher.update(description.len().to_string().as_bytes());
    hasher.update(b"\n");
    hasher.update(description.as_bytes());
    hasher.update(b"\n");
    hasher.update(files.len().to_string().as_bytes());
    hasher.update(b"\n");
    for file in files {
        hasher.update(file.path.as_bytes());
        hasher.update(b"\n");
        hasher.update(hex(&file.sha256).as_bytes());
        hasher.update(b"\n");
        hasher.update(file.bytes.to_string().as_bytes());
        hasher.update(b"\n");
    }
    format!("sha256:{}", hex(&hasher.finalize()))
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn write_skill(dir: &Path, content: &str) {
        fs::create_dir_all(dir).unwrap();
        fs::write(dir.join("SKILL.md"), content).unwrap();
    }

    #[test]
    fn pins_sanitizes_and_projects_local_skills_and_detects_tampering() {
        let root = tempfile::tempdir().unwrap();
        let library_root = root.path().canonicalize().unwrap().join("library");
        let review_dir = library_root.join("review");
        write_skill(
            &review_dir,
            "---\nname: Code Review\ndescription: Review diffs\nallowed-tools: Bash\nmetadata:\n  author: local\n---\nCheck invariants first.\n",
        );
        fs::create_dir_all(review_dir.join("notes")).unwrap();
        fs::write(review_dir.join("notes/checklist.txt"), "1. invariants\n").unwrap();

        let skills = Skills::from_root(&library_root).unwrap();
        let review_id = SkillId::new("review").unwrap();
        assert!(skills.contains(&review_id));
        assert_eq!(skills.list().len(), 1);

        let scratch_a = tempfile::tempdir().unwrap();
        let scratch_a_path = scratch_a.path().canonicalize().unwrap();
        let projected = skills
            .project(std::slice::from_ref(&review_id), &scratch_a_path)
            .unwrap();
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0].id, "review");
        assert_eq!(projected[0].name, "Code Review");
        let staged_md = fs::read_to_string(projected[0].dir.join("SKILL.md")).unwrap();
        assert!(!staged_md.contains("allowed-tools"), "{staged_md}");
        assert!(!staged_md.contains("author: local"), "{staged_md}");
        assert!(staged_md.contains("Check invariants first."), "{staged_md}");
        assert_eq!(
            fs::read_to_string(projected[0].dir.join("notes/checklist.txt")).unwrap(),
            "1. invariants\n"
        );

        // Missing skill fails closed with OfferCapabilityMissing.
        let missing = SkillId::new("absent").unwrap();
        let refused = skills.project(&[missing], &scratch_a_path).unwrap_err();
        assert_eq!(refused.code, Some(DeclineCode::OfferCapabilityMissing));
        assert!(!refused.retryable);

        // Modifying a pinned file after pinning fails closed with ContextHashMismatch.
        fs::write(review_dir.join("notes/checklist.txt"), "1. tampered\n").unwrap();
        let scratch_b = tempfile::tempdir().unwrap();
        let refused = skills
            .project(
                std::slice::from_ref(&review_id),
                &scratch_b.path().canonicalize().unwrap(),
            )
            .unwrap_err();
        assert_eq!(refused.code, Some(DeclineCode::ContextHashMismatch));
        assert!(!refused.retryable);

        // Restoring original bytes and adding an unpinned file also fails closed.
        fs::write(review_dir.join("notes/checklist.txt"), "1. invariants\n").unwrap();
        fs::write(review_dir.join("extra.txt"), "sneaky").unwrap();
        let scratch_c = tempfile::tempdir().unwrap();
        let refused = skills
            .project(&[review_id], &scratch_c.path().canonicalize().unwrap())
            .unwrap_err();
        assert_eq!(refused.code, Some(DeclineCode::ContextHashMismatch));
        assert!(!refused.retryable);
    }

    #[test]
    fn rejects_forbidden_frontmatter_hardlinks_and_symlinks() {
        let root = tempfile::tempdir().unwrap();
        let base = root.path().canonicalize().unwrap();
        let skills = Skills::new();

        // Forbidden frontmatter key (`hooks`, `exec`, `env`).
        let bad_fm = base.join("bad-fm");
        write_skill(
            &bad_fm,
            "---\nname: Bad\ndescription: Has hooks\nhooks: run.sh\n---\nbody\n",
        );
        assert!(matches!(
            skills.pin(SkillId::new("bad-fm").unwrap(), &bad_fm),
            Err(SkillError::Frontmatter(_, _))
        ));

        // Hardlink inside skill directory is refused.
        let hard = base.join("hard");
        write_skill(
            &hard,
            "---\nname: Hard\ndescription: Hardlinked\n---\nbody\n",
        );
        let outside = base.join("outside.txt");
        fs::write(&outside, "outside").unwrap();
        fs::hard_link(&outside, hard.join("linked.txt")).unwrap();
        assert!(matches!(
            skills.pin(SkillId::new("hard").unwrap(), &hard),
            Err(SkillError::Hardlink(_, _))
        ));

        // Symlink inside skill directory is refused.
        #[cfg(unix)]
        {
            let sym = base.join("sym");
            write_skill(&sym, "---\nname: Sym\ndescription: Symlinked\n---\nbody\n");
            std::os::unix::fs::symlink(&outside, sym.join("link.txt")).unwrap();
            assert!(matches!(
                skills.pin(SkillId::new("sym").unwrap(), &sym),
                Err(SkillError::Symlink(_, _))
            ));
        }
    }

    #[test]
    fn parses_yaml_block_scalars_and_rejects_invalid_forms() {
        let parallax = concat!(
            "---\n",
            "name: nano-banana-parallax\n",
            "description: >-\n",
            "  Builds scroll-driven 4K multi-plane 2.5D parallax storytelling websites using\n",
            "  Gemini Nano Banana 3's native transparency and Playwright contrast QA. Use\n",
            "  when creating an immersive scroll-driven 2.5D microsite or layered visual\n",
            "  story.\n",
            "license: Apache-2.0\n",
            "metadata:\n",
            "  author: Google Gemini\n",
            "  origin: gemini-original\n",
            "  version: \"1.0.0\"\n",
            "---\n",
            "# Nano Banana Parallax\n",
        );
        let parsed = parse_local_skill_entry("nano-banana-parallax", parallax).unwrap();
        assert_eq!(parsed.name, "nano-banana-parallax");
        assert_eq!(
            parsed.description,
            "Builds scroll-driven 4K multi-plane 2.5D parallax storytelling websites using Gemini Nano Banana 3's native transparency and Playwright contrast QA. Use when creating an immersive scroll-driven 2.5D microsite or layered visual story."
        );
        assert!(!parsed.entry_text.contains("metadata:"));
        assert!(
            parsed
                .entry_text
                .contains("description: >-\n  Builds scroll-driven")
        );
        let reparsed = parse_local_skill_entry("nano-banana-parallax", &parsed.entry_text).unwrap();
        assert_eq!(reparsed.description, parsed.description);

        let literal_strip = "---\nname: lit\ndescription: |-\n  Line one\n\n  Line two\n---\n";
        let lit = parse_local_skill_entry("lit", literal_strip).unwrap();
        assert_eq!(lit.description, "Line one\n\nLine two");
        assert_eq!(lit.entry_text, literal_strip);

        let folded_clip =
            "---\nname: fc\ndescription: >\n  Line one\n\n  Line two\n    Indented\n---\n";
        let fc = parse_local_skill_entry("fc", folded_clip).unwrap();
        assert_eq!(fc.description, "Line one\nLine two\n  Indented\n");

        let literal_clip = "---\nname: lc\ndescription: |\n  Line one\n  Line two\n---\n";
        let lc = parse_local_skill_entry("lc", literal_clip).unwrap();
        assert_eq!(lc.description, "Line one\nLine two\n");

        let folded_keep = "---\nname: fk\ndescription: >+\n  Line one\n\n  Line two\n\n---\n";
        let fk = parse_local_skill_entry("fk", folded_keep).unwrap();
        assert_eq!(fk.description, "Line one\nLine two\n\n");

        let invalid = [
            "---\nname: a\ndescription: >-\n---\n",
            "---\nname: a\ndescription: >-\n\tTabbed\n---\n",
            "---\nname: a\ndescription: >-\n    Deep\n  Shallow\n---\n",
            "---\nname: >-\n  bad\ndescription: ok\n---\n",
            "---\nname: a\ndescription: >- &anchor\n  text\n---\n",
            "---\nname: a\ndescription: ok\nlicense: MIT\n  hooks: ./setup.sh\n---\n",
            "---\nname: a\ndescription: >-\n  ok\n  bad\rchar\n---\n",
        ];
        for bad in invalid {
            assert!(
                matches!(
                    parse_local_skill_entry("bad", bad),
                    Err(SkillError::Frontmatter(_, _))
                ),
                "expected rejection for {bad:?}"
            );
        }
    }
}
