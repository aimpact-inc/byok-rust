//! Agent Plugins 1.1.0 package reader, validator, symlink auditor, and canonical digester.
//!
//! Reads a plugin folder strictly via [`byok_platform::directory::Directory`] without following
//! symlinks or hardlinks, enforces the standard Agent Plugins 1.1.0 schemas (`plugin.json` and
//! `mcp.json`, with optional `$schema`) and also supports `.claude-plugin/plugin.json`,
//! `.codex-plugin/plugin.json`, and `.cursor-plugin/plugin.json` layouts when root `plugin.json`
//! is absent. Reuses [`crate::skills`] for `SKILL.md` validation and copying, and computes a
//! canonical SHA-256 digest over the reviewed/copied content (ADR-0013 #1–#3, #7–#10).

use super::{
    DiagnosticKind, MCP_SCHEMA_1_1_0, PLUGIN_SCHEMA_1_1_0, PluginAuthor, PluginDiagnostic,
    PluginError, PluginManifest, PluginMcpServer,
};
use crate::gateway::{RemoteAuth, RemoteSpec, validate_mcp_server_name, validate_remote_spec};
use crate::skills::{InspectedSkill, SkillError, copy_skill_dir, inspect_skill_dir};
use crate::toolsets::{reserved_servers, server_name};
use base16ct::lower::encode_string as hex;
use byok_platform::directory::{Directory, FileVersion, Kind, links};
use byok_wire::v10::common::{SkillId, ToolsetId};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::fs;
use std::io::{self, Read as _, Write as _};
use std::ops::ControlFlow;
use std::path::{Component, Path};

const MANIFEST_FILE: &str = "plugin.json";
const MCP_FILE: &str = "mcp.json";
const VENDOR_MCP_FILE: &str = ".mcp.json";
const HOOKS_FILE: &str = "hooks.json";
const HOOKS_DIR: &str = "hooks";
const SKILLS_DIR: &str = "skills";
const SKILL_ENTRY_FILE: &str = "SKILL.md";

const MANIFEST_CANDIDATES: &[(ManifestLayout, Option<&str>, &str, &str)] = &[
    (ManifestLayout::Root, None, MANIFEST_FILE, "plugin.json"),
    (
        ManifestLayout::Claude,
        Some(".claude-plugin"),
        MANIFEST_FILE,
        ".claude-plugin/plugin.json",
    ),
    (
        ManifestLayout::Codex,
        Some(".codex-plugin"),
        MANIFEST_FILE,
        ".codex-plugin/plugin.json",
    ),
    (
        ManifestLayout::Cursor,
        Some(".cursor-plugin"),
        MANIFEST_FILE,
        ".cursor-plugin/plugin.json",
    ),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ManifestLayout {
    Root,
    Claude,
    Codex,
    Cursor,
}

enum VendorMcpSpec {
    File(String),
    Inline(BTreeMap<String, Value>),
    Invalid,
}

struct ParsedManifest {
    manifest: PluginManifest,
    skill_paths: Option<Vec<String>>,
    mcp_spec: Option<VendorMcpSpec>,
    has_manifest_hooks: bool,
}

const MAX_MANIFEST_BYTES: usize = 256 * 1024;
const MAX_MCP_BYTES: usize = 256 * 1024;
const MAX_AUDIT_ENTRIES: usize = 4096;
const MAX_AUDIT_DEPTH: usize = 32;
const MAX_PLUGIN_SKILLS: usize = 64;
const MAX_PLUGIN_SERVERS: usize = 64;
const MAX_NAME_BYTES: usize = 64;
const MAX_KEYWORDS: usize = 32;

const WINDOWS_RESERVED_DEVICES: &[&str] = &[
    "con", "prn", "aux", "nul", "com1", "com2", "com3", "com4", "com5", "com6", "com7", "com8",
    "com9", "lpt1", "lpt2", "lpt3", "lpt4", "lpt5", "lpt6", "lpt7", "lpt8", "lpt9",
];

#[derive(Debug)]
pub(super) struct ScannedPackage {
    pub(super) manifest: PluginManifest,
    pub(super) digest: String,
    pub(super) skills: Vec<InspectedSkill>,
    pub(super) mcp_servers: Vec<PluginMcpServer>,
    pub(super) diagnostics: Vec<PluginDiagnostic>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawPluginManifest {
    #[serde(rename = "$schema", default)]
    schema: Option<String>,
    name: String,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default)]
    version: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    author: Option<PluginAuthor>,
    #[serde(default)]
    homepage: Option<String>,
    #[serde(default)]
    repository: Option<String>,
    #[serde(default)]
    license: Option<String>,
    #[serde(default)]
    privacy_policy_url: Option<String>,
    #[serde(default)]
    terms_of_service_url: Option<String>,
    #[serde(default)]
    keywords: Vec<String>,
    // Accepted per Agent Plugins 1.1.0 schema; never interpreted by byok (ADR-0013 #1).
    #[serde(default)]
    #[allow(dead_code)]
    extensions: Option<BTreeMap<String, Value>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawMcpConfig {
    #[serde(rename = "$schema", default)]
    schema: Option<String>,
    mcp_servers: BTreeMap<String, Value>,
}

enum ReadFileError {
    Symlink(String),
    NotRegularFile,
    Hardlink,
    TooLarge,
    Changed,
    Io(io::Error),
}

pub(super) fn is_windows_reserved_device(name: &str) -> bool {
    let stem = name.split('.').next().unwrap_or(name);
    let lower = stem.to_ascii_lowercase();
    WINDOWS_RESERVED_DEVICES.contains(&lower.as_str())
}

/// Validates a plugin package name per Agent Plugins 1.1.0 plus Windows path safety.
pub(super) fn validate_plugin_name(name: &str) -> Result<(), PluginError> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_NAME_BYTES {
        return Err(PluginError::InvalidName(name.to_owned()));
    }
    let is_alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    let Some(&first) = bytes.first() else {
        return Err(PluginError::InvalidName(name.to_owned()));
    };
    let Some(&last) = bytes.last() else {
        return Err(PluginError::InvalidName(name.to_owned()));
    };
    if !is_alnum(first) || !is_alnum(last) {
        return Err(PluginError::InvalidName(name.to_owned()));
    }
    if !bytes
        .iter()
        .all(|&b| is_alnum(b) || matches!(b, b'-' | b'.'))
    {
        return Err(PluginError::InvalidName(name.to_owned()));
    }
    if name.contains("--") || name.contains("..") {
        return Err(PluginError::InvalidName(name.to_owned()));
    }
    if is_windows_reserved_device(name) {
        return Err(PluginError::InvalidName(name.to_owned()));
    }
    Ok(())
}

/// Inspects `source` without writing anything to disk (when `stage` is `None`), or copies
/// `plugin.json` and all valid skills into `stage` and re-validates + hashes directly from the
/// copied staging directory (when `stage` is `Some`).
pub(super) fn scan_package(
    source: &Path,
    stage: Option<(&Directory, &Path)>,
) -> Result<ScannedPackage, PluginError> {
    let root_dir = open_source_root(source)?;

    // Audit the entire package tree for symlinks before trusting any content (ADR-0013 #10).
    let mut entries_seen = 0usize;
    audit_package_tree(&root_dir, "", 0, &mut entries_seen)?;

    // 1. Required manifest: root `plugin.json`, else vendor `.claude-plugin`/`.codex-plugin`/
    //    `.cursor-plugin` `plugin.json` (fail closed without falling through).
    let (layout, manifest_rel_path, manifest_bytes) = locate_and_read_manifest(&root_dir)?;

    let verified_manifest_bytes = if let Some((stage_dir, _)) = stage {
        let mut out = stage_dir
            .create_new_file(Path::new(MANIFEST_FILE))
            .map_err(|e| PluginError::Storage(MANIFEST_FILE.into(), e))?;
        out.write_all(&manifest_bytes)
            .map_err(|e| PluginError::Storage(MANIFEST_FILE.into(), e))?;
        out.sync_all()
            .map_err(|e| PluginError::Storage(MANIFEST_FILE.into(), e))?;
        drop(out);
        stage_dir
            .sync()
            .map_err(|e| PluginError::Storage(MANIFEST_FILE.into(), e))?;
        match read_bounded_regular_file(stage_dir, MANIFEST_FILE, MAX_MANIFEST_BYTES) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => {
                return Err(PluginError::InvalidManifest(
                    "staged `plugin.json` disappeared".into(),
                ));
            }
            Err(ReadFileError::Symlink(path)) => return Err(PluginError::Symlink(path)),
            Err(ReadFileError::Io(error)) => {
                return Err(PluginError::Storage(MANIFEST_FILE.into(), error));
            }
            Err(
                ReadFileError::NotRegularFile
                | ReadFileError::Hardlink
                | ReadFileError::TooLarge
                | ReadFileError::Changed,
            ) => {
                return Err(PluginError::InvalidManifest(
                    "staged `plugin.json` failed verification".into(),
                ));
            }
        }
    } else {
        manifest_bytes
    };

    let parsed = parse_manifest(&verified_manifest_bytes, layout)?;
    let plugin_json_sha256: [u8; 32] = Sha256::digest(&verified_manifest_bytes).into();
    let is_vendor = layout != ManifestLayout::Root;

    let mut diagnostics = Vec::new();

    // 2. Optional hooks (`hooks.json`, and in vendor layouts `hooks/hooks.json` or manifest
    //    `hooks`) — never loaded, always reported as unsupported (ADR-0013 #2).
    let mut has_hooks = false;
    match root_dir.kind(Path::new(HOOKS_FILE)) {
        Ok(Kind::Link) => return Err(PluginError::Symlink(HOOKS_FILE.into())),
        Ok(Kind::File | Kind::Directory | Kind::Other) => {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::UnsupportedHooks,
                item: HOOKS_FILE.into(),
                message: "hooks.json is not supported and will not be loaded".into(),
            });
            has_hooks = true;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(PluginError::Storage(HOOKS_FILE.into(), error)),
    }
    if is_vendor {
        match root_dir.kind(Path::new(HOOKS_DIR)) {
            Ok(Kind::Link) => return Err(PluginError::Symlink(HOOKS_DIR.into())),
            Ok(Kind::Directory) => {
                let hooks_dir = root_dir
                    .open_dir(Path::new(HOOKS_DIR))
                    .map_err(|e| PluginError::Storage(HOOKS_DIR.into(), e))?;
                match hooks_dir.kind(Path::new(HOOKS_FILE)) {
                    Ok(Kind::Link) => {
                        return Err(PluginError::Symlink(format!("{HOOKS_DIR}/{HOOKS_FILE}")));
                    }
                    Ok(Kind::File | Kind::Directory | Kind::Other) => {
                        diagnostics.push(PluginDiagnostic {
                            kind: DiagnosticKind::UnsupportedHooks,
                            item: format!("{HOOKS_DIR}/{HOOKS_FILE}"),
                            message: "hooks/hooks.json is not supported and will not be loaded"
                                .into(),
                        });
                        has_hooks = true;
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => {
                        return Err(PluginError::Storage(
                            format!("{HOOKS_DIR}/{HOOKS_FILE}"),
                            error,
                        ));
                    }
                }
            }
            Ok(Kind::File | Kind::Other) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(PluginError::Storage(HOOKS_DIR.into(), error)),
        }
        if parsed.has_manifest_hooks {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::UnsupportedHooks,
                item: "hooks".into(),
                message: "manifest `hooks` are not supported and will not be loaded".into(),
            });
            has_hooks = true;
        }
    }

    // 3. Optional MCP config — only `streamable-http` (or vendor `"http"`) without fixed headers
    //    (ADR-0013 #3, #7, #10).
    let mcp = read_and_parse_mcp(
        &root_dir,
        layout,
        parsed.mcp_spec.as_ref(),
        &mut diagnostics,
    )?;

    // 4. Optional skills (default `skills/`, or vendor manifest `skills` relative path(s)).
    let mut skills = Vec::new();
    let mut invalid_skill_entries = Vec::new();
    let mut seen_skill_ids = HashSet::new();
    let skills_state = if let Some(ref skill_paths) = parsed.skill_paths {
        let mut unique_paths = skill_paths.clone();
        unique_paths.sort();
        unique_paths.dedup();
        let mut any_error = false;
        let mut any_dir = false;
        for rel in unique_paths {
            let Some(target_dir) = open_nested_dir(&root_dir, &rel)? else {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::InvalidSkill,
                    item: rel.clone(),
                    message: format!("configured skills path `{rel}` does not exist"),
                });
                invalid_skill_entries.push(rel);
                any_error = true;
                continue;
            };
            any_dir = true;
            match target_dir {
                NestedDir::NotDir => {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::InvalidSkill,
                        item: rel.clone(),
                        message: format!("configured skills path `{rel}` must be a directory"),
                    });
                    invalid_skill_entries.push(rel);
                    any_error = true;
                }
                NestedDir::Dir(dir) => {
                    if dir_has_exact_entry(&dir, SKILL_ENTRY_FILE, &rel)? {
                        let name = rel.rsplit('/').next().unwrap_or(rel.as_str());
                        scan_one_skill_dir(
                            name,
                            &dir,
                            &rel,
                            stage,
                            &mut seen_skill_ids,
                            &mut skills,
                            &mut invalid_skill_entries,
                            &mut diagnostics,
                        )?;
                    } else {
                        scan_skills_container(
                            &dir,
                            &rel,
                            stage,
                            &mut seen_skill_ids,
                            &mut skills,
                            &mut invalid_skill_entries,
                            &mut diagnostics,
                        )?;
                    }
                }
            }
        }
        if let Some((stage_dir, _)) = stage
            && !skills.is_empty()
        {
            stage_dir
                .sync()
                .map_err(|e| PluginError::Storage(SKILLS_DIR.into(), e))?;
        }
        if any_error && !any_dir { 2u8 } else { 1u8 }
    } else {
        match root_dir.kind(Path::new(SKILLS_DIR)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => 0u8,
            Err(error) => return Err(PluginError::Storage(SKILLS_DIR.into(), error)),
            Ok(Kind::Link) => return Err(PluginError::Symlink(SKILLS_DIR.into())),
            Ok(Kind::File | Kind::Other) => {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::InvalidSkill,
                    item: SKILLS_DIR.into(),
                    message: "skills must be a directory".into(),
                });
                2u8
            }
            Ok(Kind::Directory) => {
                let src_skills_dir = root_dir
                    .open_dir(Path::new(SKILLS_DIR))
                    .map_err(|e| PluginError::Storage(SKILLS_DIR.into(), e))?;
                scan_skills_container(
                    &src_skills_dir,
                    SKILLS_DIR,
                    stage,
                    &mut seen_skill_ids,
                    &mut skills,
                    &mut invalid_skill_entries,
                    &mut diagnostics,
                )?;
                if let Some((stage_dir, _)) = stage {
                    stage_dir
                        .sync()
                        .map_err(|e| PluginError::Storage(SKILLS_DIR.into(), e))?;
                }
                1u8
            }
        }
    };

    skills.sort_by(|left, right| left.id.as_str().cmp(right.id.as_str()));
    invalid_skill_entries.sort();

    let digest = compute_plugin_digest(
        manifest_rel_path,
        &plugin_json_sha256,
        has_hooks,
        mcp.source_label,
        mcp.state,
        mcp.raw_sha256.as_ref(),
        &mcp.servers,
        skills_state,
        &skills,
        &invalid_skill_entries,
    );

    Ok(ScannedPackage {
        manifest: parsed.manifest,
        digest,
        skills,
        mcp_servers: mcp.servers,
        diagnostics,
    })
}

fn open_source_root(source: &Path) -> Result<Directory, PluginError> {
    let label = source.display().to_string();
    if !source.is_absolute() {
        return Err(PluginError::InvalidSourcePath(label));
    }
    if source
        .components()
        .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
    {
        return Err(PluginError::InvalidSourcePath(label));
    }
    let Some(leaf) = source.file_name() else {
        return Err(PluginError::InvalidSourcePath(label));
    };
    let Some(parent) = source.parent() else {
        return Err(PluginError::InvalidSourcePath(label));
    };
    let canonical_parent =
        fs::canonicalize(parent).map_err(|e| PluginError::Storage(label.clone(), e))?;
    let full_parent = Directory::full_path(&canonical_parent)
        .map_err(|e| PluginError::Storage(label.clone(), e))?;
    let parent_dir =
        Directory::open(&full_parent).map_err(|e| PluginError::Storage(label.clone(), e))?;
    match parent_dir
        .kind(Path::new(leaf))
        .map_err(|e| PluginError::Storage(label.clone(), e))?
    {
        Kind::Link => return Err(PluginError::Symlink(label)),
        Kind::Directory => {}
        Kind::File | Kind::Other => return Err(PluginError::InvalidSourcePath(label)),
    }
    match parent_dir.open_dir(Path::new(leaf)) {
        Ok(dir) => Ok(dir),
        Err(error) => {
            if matches!(parent_dir.kind(Path::new(leaf)), Ok(Kind::Link))
                || is_symlink_open_error(&error)
            {
                return Err(PluginError::Symlink(label));
            }
            if error.kind() == io::ErrorKind::NotADirectory {
                return Err(PluginError::InvalidSourcePath(label));
            }
            Err(PluginError::Storage(label, error))
        }
    }
}

fn is_symlink_open_error(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::InvalidInput
        || (cfg!(target_os = "macos") && error.raw_os_error() == Some(62))
        || (cfg!(target_os = "linux") && error.raw_os_error() == Some(40))
}

fn audit_package_tree(
    dir: &Directory,
    rel_prefix: &str,
    depth: usize,
    entries_seen: &mut usize,
) -> Result<(), PluginError> {
    if depth > MAX_AUDIT_DEPTH {
        return Err(PluginError::InvalidManifest(format!(
            "plugin package exceeds maximum directory depth of {MAX_AUDIT_DEPTH}"
        )));
    }
    let dir_label = if rel_prefix.is_empty() {
        "."
    } else {
        rel_prefix
    };
    let mut names: Vec<OsString> = Vec::new();
    if dir
        .each_name(|name| {
            *entries_seen = entries_seen.saturating_add(1);
            if *entries_seen > MAX_AUDIT_ENTRIES {
                return ControlFlow::Break(());
            }
            names.push(name);
            ControlFlow::Continue(())
        })
        .map_err(|e| PluginError::Storage(dir_label.to_owned(), e))?
        .is_break()
    {
        return Err(PluginError::InvalidManifest(format!(
            "plugin package exceeds maximum entry count of {MAX_AUDIT_ENTRIES}"
        )));
    }
    names.sort();

    for name in names {
        let name_display = name.to_string_lossy();
        let rel = if rel_prefix.is_empty() {
            name_display.into_owned()
        } else {
            format!("{rel_prefix}/{name_display}")
        };
        if rel_prefix == SKILLS_DIR && name.to_str().is_some_and(is_windows_reserved_device) {
            // Deferred to the skills parser so reserved Windows device names skip as `InvalidSkill`.
            continue;
        }
        match dir
            .kind(Path::new(&name))
            .map_err(|e| PluginError::Storage(rel.clone(), e))?
        {
            Kind::Link => return Err(PluginError::Symlink(rel)),
            Kind::Directory => {
                let child = dir
                    .open_dir(Path::new(&name))
                    .map_err(|e| PluginError::Storage(rel.clone(), e))?;
                audit_package_tree(&child, &rel, depth + 1, entries_seen)?;
            }
            Kind::File | Kind::Other => {}
        }
    }
    Ok(())
}

fn read_bounded_regular_file(
    dir: &Directory,
    name: &str,
    max_bytes: usize,
) -> Result<Option<Vec<u8>>, ReadFileError> {
    match dir.kind(Path::new(name)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(ReadFileError::Io(error)),
        Ok(Kind::Link) => return Err(ReadFileError::Symlink(name.to_owned())),
        Ok(Kind::Directory | Kind::Other) => return Err(ReadFileError::NotRegularFile),
        Ok(Kind::File) => {}
    }
    let mut file = dir.open_file(Path::new(name)).map_err(ReadFileError::Io)?;
    if links(&file).map_err(ReadFileError::Io)? != 1 {
        return Err(ReadFileError::Hardlink);
    }
    let before = FileVersion::of(&file).map_err(ReadFileError::Io)?;
    let mut bytes = Vec::new();
    io::Read::by_ref(&mut file)
        .take((max_bytes + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(ReadFileError::Io)?;
    if bytes.len() > max_bytes {
        return Err(ReadFileError::TooLarge);
    }
    let after = FileVersion::of(&file).map_err(ReadFileError::Io)?;
    if before != after {
        return Err(ReadFileError::Changed);
    }
    Ok(Some(bytes))
}

enum NestedDir {
    Dir(Directory),
    NotDir,
}

fn locate_and_read_manifest(
    root_dir: &Directory,
) -> Result<(ManifestLayout, &'static str, Vec<u8>), PluginError> {
    for &(layout, dir_opt, file_name, rel_label) in MANIFEST_CANDIDATES {
        let dir_handle;
        let target_dir = if let Some(dir_name) = dir_opt {
            match root_dir.kind(Path::new(dir_name)) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(PluginError::Storage(dir_name.into(), error)),
                Ok(Kind::Link) => return Err(PluginError::Symlink(dir_name.into())),
                Ok(Kind::File | Kind::Other) => continue,
                Ok(Kind::Directory) => {
                    dir_handle = root_dir
                        .open_dir(Path::new(dir_name))
                        .map_err(|e| PluginError::Storage(dir_name.into(), e))?;
                    &dir_handle
                }
            }
        } else {
            root_dir
        };
        match read_bounded_regular_file(target_dir, file_name, MAX_MANIFEST_BYTES) {
            Ok(None) => continue,
            Ok(Some(bytes)) => return Ok((layout, rel_label, bytes)),
            Err(ReadFileError::Symlink(_)) => return Err(PluginError::Symlink(rel_label.into())),
            Err(ReadFileError::NotRegularFile) => {
                return Err(PluginError::InvalidManifest(format!(
                    "`{rel_label}` must be a regular file"
                )));
            }
            Err(ReadFileError::Hardlink) => {
                return Err(PluginError::InvalidManifest(format!(
                    "`{rel_label}` must not be a hard link"
                )));
            }
            Err(ReadFileError::TooLarge) => {
                return Err(PluginError::InvalidManifest(format!(
                    "`{rel_label}` exceeds {MAX_MANIFEST_BYTES} bytes"
                )));
            }
            Err(ReadFileError::Changed) => {
                return Err(PluginError::InvalidManifest(format!(
                    "`{rel_label}` changed while reading"
                )));
            }
            Err(ReadFileError::Io(error)) => {
                return Err(PluginError::Storage(rel_label.into(), error));
            }
        }
    }
    Err(PluginError::InvalidManifest(
        "missing required `plugin.json`".into(),
    ))
}

fn normalize_vendor_rel_path(field: &str, raw: &str) -> Result<String, PluginError> {
    if raw.is_empty()
        || raw.contains('\0')
        || raw.contains('\\')
        || raw.contains(':')
        || raw.starts_with('/')
        || raw.chars().any(char::is_control)
    {
        return Err(PluginError::InvalidManifest(format!(
            "invalid relative path in `{field}`"
        )));
    }
    let trimmed = raw.strip_suffix('/').unwrap_or(raw);
    let mut parts: Vec<&str> = trimmed.split('/').collect();
    while parts.first() == Some(&".") {
        parts.remove(0);
    }
    if parts.is_empty() {
        return Err(PluginError::InvalidManifest(format!(
            "invalid relative path in `{field}`"
        )));
    }
    for &seg in &parts {
        if seg.is_empty() || seg == "." || seg == ".." || is_windows_reserved_device(seg) {
            return Err(PluginError::InvalidManifest(format!(
                "unsafe relative path in `{field}`"
            )));
        }
    }
    Ok(parts.join("/"))
}

fn open_nested_dir(root_dir: &Directory, rel: &str) -> Result<Option<NestedDir>, PluginError> {
    let segments: Vec<&str> = rel.split('/').collect();
    match root_dir.kind(Path::new(segments[0])) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(PluginError::Storage(segments[0].to_owned(), error)),
        Ok(Kind::Link) => return Err(PluginError::Symlink(segments[0].to_owned())),
        Ok(Kind::File | Kind::Other) => return Ok(Some(NestedDir::NotDir)),
        Ok(Kind::Directory) => {}
    }
    let mut dir = root_dir
        .open_dir(Path::new(segments[0]))
        .map_err(|e| PluginError::Storage(segments[0].to_owned(), e))?;
    let mut prefix = segments[0].to_owned();
    for &seg in &segments[1..] {
        prefix.push('/');
        prefix.push_str(seg);
        match dir.kind(Path::new(seg)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(PluginError::Storage(prefix, error)),
            Ok(Kind::Link) => return Err(PluginError::Symlink(prefix)),
            Ok(Kind::File | Kind::Other) => return Ok(Some(NestedDir::NotDir)),
            Ok(Kind::Directory) => {
                dir = dir
                    .open_dir(Path::new(seg))
                    .map_err(|e| PluginError::Storage(prefix.clone(), e))?;
            }
        }
    }
    Ok(Some(NestedDir::Dir(dir)))
}

fn dir_has_exact_entry(
    dir: &Directory,
    target: &str,
    rel_label: &str,
) -> Result<bool, PluginError> {
    let mut found = false;
    let _ = dir
        .each_name(|name| {
            if name.to_str() == Some(target) {
                found = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        })
        .map_err(|e| PluginError::Storage(rel_label.to_owned(), e))?;
    Ok(found)
}

#[allow(clippy::too_many_arguments)]
fn scan_skills_container(
    src_skills_dir: &Directory,
    container_label: &str,
    stage: Option<(&Directory, &Path)>,
    seen_skill_ids: &mut HashSet<String>,
    skills: &mut Vec<InspectedSkill>,
    invalid_skill_entries: &mut Vec<String>,
    diagnostics: &mut Vec<PluginDiagnostic>,
) -> Result<(), PluginError> {
    let mut entries = Vec::new();
    if src_skills_dir
        .each_name(|name| {
            if entries.len() >= MAX_AUDIT_ENTRIES {
                return ControlFlow::Break(());
            }
            entries.push(name);
            ControlFlow::Continue(())
        })
        .map_err(|e| PluginError::Storage(container_label.to_owned(), e))?
        .is_break()
    {
        return Err(PluginError::InvalidManifest(format!(
            "plugin package exceeds maximum entry count of {MAX_AUDIT_ENTRIES}"
        )));
    }
    entries.sort();

    for os_name in entries {
        let rel_label = format!("{container_label}/{}", os_name.to_string_lossy());
        if let Some(name_str) = os_name.to_str()
            && is_windows_reserved_device(name_str)
        {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidSkill,
                item: name_str.to_owned(),
                message: format!("invalid skill name `{name_str}`"),
            });
            invalid_skill_entries.push(name_str.to_owned());
            continue;
        }
        match src_skills_dir
            .kind(Path::new(&os_name))
            .map_err(|e| PluginError::Storage(rel_label.clone(), e))?
        {
            Kind::Link => return Err(PluginError::Symlink(rel_label)),
            Kind::File | Kind::Other => {
                let label = os_name.to_string_lossy().into_owned();
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::InvalidSkill,
                    item: label.clone(),
                    message: "skill entry must be a directory".into(),
                });
                invalid_skill_entries.push(label);
            }
            Kind::Directory => {
                let Ok(name) = os_name.into_string() else {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::InvalidSkill,
                        item: "<non-utf8>".into(),
                        message: "skill directory name is not valid UTF-8".into(),
                    });
                    invalid_skill_entries.push("<non-utf8>".into());
                    continue;
                };
                let src_child = src_skills_dir
                    .open_dir(Path::new(&name))
                    .map_err(|e| PluginError::Storage(rel_label.clone(), e))?;
                scan_one_skill_dir(
                    &name,
                    &src_child,
                    &rel_label,
                    stage,
                    seen_skill_ids,
                    skills,
                    invalid_skill_entries,
                    diagnostics,
                )?;
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn scan_one_skill_dir(
    name: &str,
    src_child: &Directory,
    rel_label: &str,
    stage: Option<(&Directory, &Path)>,
    seen_skill_ids: &mut HashSet<String>,
    skills: &mut Vec<InspectedSkill>,
    invalid_skill_entries: &mut Vec<String>,
    diagnostics: &mut Vec<PluginDiagnostic>,
) -> Result<(), PluginError> {
    if is_windows_reserved_device(name) {
        diagnostics.push(PluginDiagnostic {
            kind: DiagnosticKind::InvalidSkill,
            item: name.to_owned(),
            message: format!("invalid skill name `{name}`"),
        });
        invalid_skill_entries.push(name.to_owned());
        return Ok(());
    }
    let Ok(skill_id) = SkillId::new(name) else {
        diagnostics.push(PluginDiagnostic {
            kind: DiagnosticKind::InvalidSkill,
            item: name.to_owned(),
            message: format!("invalid skill name `{name}`"),
        });
        invalid_skill_entries.push(name.to_owned());
        return Ok(());
    };
    if !seen_skill_ids.insert(name.to_owned()) {
        diagnostics.push(PluginDiagnostic {
            kind: DiagnosticKind::InvalidSkill,
            item: name.to_owned(),
            message: format!("duplicate skill id `{name}` in plugin package"),
        });
        invalid_skill_entries.push(name.to_owned());
        return Ok(());
    }
    if skills.len() >= MAX_PLUGIN_SKILLS {
        diagnostics.push(PluginDiagnostic {
            kind: DiagnosticKind::InvalidSkill,
            item: name.to_owned(),
            message: format!("plugin exceeds the limit of {MAX_PLUGIN_SKILLS} skills"),
        });
        invalid_skill_entries.push(name.to_owned());
        return Ok(());
    }

    let inspected = if let Some((stage_dir, stage_path)) = stage {
        let staged_skills_dir = stage_dir
            .create_dir_all(Path::new(SKILLS_DIR))
            .map_err(|e| PluginError::Storage(SKILLS_DIR.into(), e))?;
        let dst_child = staged_skills_dir
            .create_dir_all(Path::new(name))
            .map_err(|e| PluginError::Storage(rel_label.to_owned(), e))?;
        let copy_result = copy_skill_dir(name, src_child, &dst_child);
        drop(dst_child);
        let dst_child_path = stage_path.join(SKILLS_DIR).join(name);
        match copy_result {
            Ok(()) => {
                staged_skills_dir
                    .sync()
                    .map_err(|e| PluginError::Storage(SKILLS_DIR.into(), e))?;
                let copied_dir = staged_skills_dir
                    .open_dir(Path::new(name))
                    .map_err(|e| PluginError::Storage(rel_label.to_owned(), e))?;
                let check = inspect_skill_dir(skill_id, &copied_dir);
                drop(copied_dir);
                if check.is_err() {
                    let _ = fs::remove_dir_all(&dst_child_path);
                }
                check
            }
            Err(error) => {
                let _ = fs::remove_dir_all(&dst_child_path);
                Err(error)
            }
        }
    } else {
        inspect_skill_dir(skill_id, src_child)
    };

    match inspected {
        Ok(skill) => skills.push(skill),
        Err(SkillError::Symlink(_, rel)) => {
            return Err(PluginError::Symlink(format!("{rel_label}/{rel}")));
        }
        Err(SkillError::Changed(_, rel)) => {
            return Err(PluginError::Storage(
                format!("{rel_label}/{rel}"),
                io::Error::other("skill file changed while reading"),
            ));
        }
        Err(error) => {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidSkill,
                item: name.to_owned(),
                message: error.to_string(),
            });
            invalid_skill_entries.push(name.to_owned());
        }
    }
    Ok(())
}

fn parse_manifest(bytes: &[u8], layout: ManifestLayout) -> Result<ParsedManifest, PluginError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| PluginError::InvalidManifest("`plugin.json` is not valid UTF-8".into()))?;
    if layout == ManifestLayout::Root {
        let raw: RawPluginManifest = serde_json::from_str(text).map_err(|error| {
            PluginError::InvalidManifest(format!("invalid Agent Plugins 1.1.0 manifest: {error}"))
        })?;
        let manifest = PluginManifest {
            schema: raw.schema,
            name: raw.name,
            display_name: raw.display_name,
            version: raw.version,
            description: raw.description,
            author: raw.author,
            homepage: raw.homepage,
            repository: raw.repository,
            license: raw.license,
            privacy_policy_url: raw.privacy_policy_url,
            terms_of_service_url: raw.terms_of_service_url,
            keywords: raw.keywords,
        };
        validate_manifest_fields(&manifest)?;
        return Ok(ParsedManifest {
            manifest,
            skill_paths: None,
            mcp_spec: None,
            has_manifest_hooks: false,
        });
    }

    let map: serde_json::Map<String, Value> = serde_json::from_str(text).map_err(|error| {
        PluginError::InvalidManifest(format!("invalid vendor plugin manifest: {error}"))
    })?;
    if map.contains_key("byok") || map.contains_key("permissions") {
        return Err(PluginError::InvalidManifest(
            "vendor plugin manifest must not contain `byok` or `permissions`".into(),
        ));
    }
    let opt_str = |key: &str| -> Result<Option<String>, PluginError> {
        match map.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => Ok(Some(s.clone())),
            Some(_) => Err(PluginError::InvalidManifest(format!(
                "`{key}` must be a string"
            ))),
        }
    };
    let name = opt_str("name")?
        .ok_or_else(|| PluginError::InvalidManifest("missing required `name` field".into()))?;
    let author = match map.get("author") {
        None | Some(Value::Null) => None,
        Some(value) => Some(
            serde_json::from_value::<PluginAuthor>(value.clone()).map_err(|error| {
                PluginError::InvalidManifest(format!("invalid `author` field: {error}"))
            })?,
        ),
    };
    let keywords = match map.get("keywords") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| {
                item.as_str().map(str::to_owned).ok_or_else(|| {
                    PluginError::InvalidManifest("`keywords` entries must be strings".into())
                })
            })
            .collect::<Result<Vec<_>, _>>()?,
        Some(_) => {
            return Err(PluginError::InvalidManifest(
                "`keywords` must be an array of strings".into(),
            ));
        }
    };
    if let Some(ext) = map.get("extensions") {
        match ext.as_object() {
            Some(ext_map) if ext_map.values().all(Value::is_object) => {}
            _ => {
                return Err(PluginError::InvalidManifest(
                    "`extensions` must be an object whose values are objects".into(),
                ));
            }
        }
    }

    let skill_paths = match map.get("skills") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(vec![normalize_vendor_rel_path("skills", s)?]),
        Some(Value::Array(items)) => {
            if items.len() > MAX_PLUGIN_SKILLS {
                return Err(PluginError::InvalidManifest(format!(
                    "`skills` exceeds maximum of {MAX_PLUGIN_SKILLS} entries"
                )));
            }
            let mut paths = Vec::with_capacity(items.len());
            for item in items {
                let s = item.as_str().ok_or_else(|| {
                    PluginError::InvalidManifest("`skills` entries must be strings".into())
                })?;
                paths.push(normalize_vendor_rel_path("skills", s)?);
            }
            Some(paths)
        }
        Some(_) => {
            return Err(PluginError::InvalidManifest(
                "`skills` must be a relative path string or array of strings".into(),
            ));
        }
    };

    let mcp_spec = match map.get("mcpServers") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(VendorMcpSpec::File(normalize_vendor_rel_path(
            "mcpServers",
            s,
        )?)),
        Some(Value::Object(obj)) => Some(VendorMcpSpec::Inline(
            obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        )),
        Some(_) => Some(VendorMcpSpec::Invalid),
    };

    let has_manifest_hooks = matches!(map.get("hooks"), Some(value) if !value.is_null());

    let manifest = PluginManifest {
        schema: opt_str("$schema")?,
        name,
        display_name: opt_str("displayName")?,
        version: opt_str("version")?,
        description: opt_str("description")?,
        author,
        homepage: opt_str("homepage")?,
        repository: opt_str("repository")?,
        license: opt_str("license")?,
        privacy_policy_url: opt_str("privacyPolicyUrl")?,
        terms_of_service_url: opt_str("termsOfServiceUrl")?,
        keywords,
    };
    validate_manifest_fields(&manifest)?;
    Ok(ParsedManifest {
        manifest,
        skill_paths,
        mcp_spec,
        has_manifest_hooks,
    })
}

fn validate_manifest_fields(manifest: &PluginManifest) -> Result<(), PluginError> {
    if let Some(schema) = &manifest.schema
        && schema != PLUGIN_SCHEMA_1_1_0
    {
        return Err(PluginError::InvalidManifest(format!(
            "`$schema` must be `{PLUGIN_SCHEMA_1_1_0}`"
        )));
    }
    validate_plugin_name(&manifest.name).map_err(|_| {
        PluginError::InvalidManifest(format!("invalid plugin name `{}`", manifest.name))
    })?;

    validate_opt_single_line("displayName", manifest.display_name.as_deref(), 128, true)?;
    validate_opt_single_line("version", manifest.version.as_deref(), 64, true)?;
    if let Some(description) = manifest.description.as_deref()
        && (description.len() > 2048 || description.contains('\0'))
    {
        return Err(PluginError::InvalidManifest(
            "`description` exceeds 2048 bytes or contains NUL".into(),
        ));
    }
    if let Some(author) = &manifest.author {
        validate_opt_single_line("author.name", author.name.as_deref(), 256, true)?;
        validate_opt_single_line("author.email", author.email.as_deref(), 256, true)?;
        validate_opt_single_line("author.url", author.url.as_deref(), 512, true)?;
    }
    validate_opt_single_line("homepage", manifest.homepage.as_deref(), 512, true)?;
    validate_opt_single_line("repository", manifest.repository.as_deref(), 512, true)?;
    validate_opt_single_line("license", manifest.license.as_deref(), 128, true)?;
    validate_opt_single_line(
        "privacyPolicyUrl",
        manifest.privacy_policy_url.as_deref(),
        512,
        true,
    )?;
    validate_opt_single_line(
        "termsOfServiceUrl",
        manifest.terms_of_service_url.as_deref(),
        512,
        true,
    )?;
    if manifest.keywords.len() > MAX_KEYWORDS {
        return Err(PluginError::InvalidManifest(format!(
            "`keywords` exceeds maximum of {MAX_KEYWORDS} entries"
        )));
    }
    for keyword in &manifest.keywords {
        validate_opt_single_line("keywords", Some(keyword.as_str()), 64, true)?;
    }
    Ok(())
}

fn validate_opt_single_line(
    field: &str,
    value: Option<&str>,
    max_bytes: usize,
    require_non_empty: bool,
) -> Result<(), PluginError> {
    let Some(value) = value else {
        return Ok(());
    };
    if (require_non_empty && value.is_empty())
        || value.len() > max_bytes
        || value.chars().any(char::is_control)
    {
        return Err(PluginError::InvalidManifest(format!(
            "invalid `{field}` field"
        )));
    }
    Ok(())
}

struct ParsedMcp {
    source_label: &'static str,
    state: u8,
    raw_sha256: Option<[u8; 32]>,
    servers: Vec<PluginMcpServer>,
}

struct McpFileRead {
    state: u8,
    raw_sha256: Option<[u8; 32]>,
    servers: Vec<PluginMcpServer>,
}

fn read_and_parse_mcp(
    root_dir: &Directory,
    layout: ManifestLayout,
    mcp_spec: Option<&VendorMcpSpec>,
    diagnostics: &mut Vec<PluginDiagnostic>,
) -> Result<ParsedMcp, PluginError> {
    if layout == ManifestLayout::Root {
        let read = read_mcp_file(root_dir, MCP_FILE, MCP_FILE, false, diagnostics)?;
        return Ok(ParsedMcp {
            source_label: MCP_FILE,
            state: read.state,
            raw_sha256: read.raw_sha256,
            servers: read.servers,
        });
    }

    match mcp_spec {
        Some(VendorMcpSpec::File(rel)) => {
            let (parent_opt, leaf) = match rel.rsplit_once('/') {
                Some((p, l)) => (Some(p), l),
                None => (None, rel.as_str()),
            };
            let nested_dir;
            let target_dir = if let Some(parent) = parent_opt {
                match open_nested_dir(root_dir, parent)? {
                    Some(NestedDir::Dir(d)) => {
                        nested_dir = d;
                        &nested_dir
                    }
                    Some(NestedDir::NotDir) | None => {
                        diagnostics.push(PluginDiagnostic {
                            kind: DiagnosticKind::InvalidMcpServer,
                            item: rel.clone(),
                            message: format!("configured MCP file `{rel}` does not exist"),
                        });
                        return Ok(ParsedMcp {
                            source_label: "manifest#mcpServers-file",
                            state: 2u8,
                            raw_sha256: None,
                            servers: Vec::new(),
                        });
                    }
                }
            } else {
                root_dir
            };
            let read = read_mcp_file(target_dir, leaf, rel, true, diagnostics)?;
            if read.state == 0 {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::InvalidMcpServer,
                    item: rel.clone(),
                    message: format!("configured MCP file `{rel}` does not exist"),
                });
                return Ok(ParsedMcp {
                    source_label: "manifest#mcpServers-file",
                    state: 2u8,
                    raw_sha256: None,
                    servers: Vec::new(),
                });
            }
            Ok(ParsedMcp {
                source_label: "manifest#mcpServers-file",
                state: read.state,
                raw_sha256: read.raw_sha256,
                servers: read.servers,
            })
        }
        Some(VendorMcpSpec::Inline(map)) => {
            let raw_bytes = serde_json::to_vec(map).map_err(|error| {
                PluginError::Storage("mcpServers".into(), io::Error::other(error))
            })?;
            let raw_sha: [u8; 32] = Sha256::digest(&raw_bytes).into();
            let (servers, mut mcp_diags) = parse_mcp_servers_map(map, true);
            diagnostics.append(&mut mcp_diags);
            Ok(ParsedMcp {
                source_label: "manifest#mcpServers-inline",
                state: 1u8,
                raw_sha256: Some(raw_sha),
                servers,
            })
        }
        Some(VendorMcpSpec::Invalid) => {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidMcpServer,
                item: "mcpServers".into(),
                message: "manifest `mcpServers` must be a relative path string or object".into(),
            });
            Ok(ParsedMcp {
                source_label: "manifest#mcpServers-invalid",
                state: 2u8,
                raw_sha256: None,
                servers: Vec::new(),
            })
        }
        None => {
            let read = read_mcp_file(
                root_dir,
                VENDOR_MCP_FILE,
                VENDOR_MCP_FILE,
                true,
                diagnostics,
            )?;
            if read.state != 0 {
                return Ok(ParsedMcp {
                    source_label: VENDOR_MCP_FILE,
                    state: read.state,
                    raw_sha256: read.raw_sha256,
                    servers: read.servers,
                });
            }
            let read = read_mcp_file(root_dir, MCP_FILE, MCP_FILE, true, diagnostics)?;
            Ok(ParsedMcp {
                source_label: MCP_FILE,
                state: read.state,
                raw_sha256: read.raw_sha256,
                servers: read.servers,
            })
        }
    }
}

fn read_mcp_file(
    dir: &Directory,
    file_name: &str,
    rel_label: &str,
    allow_vendor_aliases: bool,
    diagnostics: &mut Vec<PluginDiagnostic>,
) -> Result<McpFileRead, PluginError> {
    match read_bounded_regular_file(dir, file_name, MAX_MCP_BYTES) {
        Ok(None) => Ok(McpFileRead {
            state: 0u8,
            raw_sha256: None,
            servers: Vec::new(),
        }),
        Ok(Some(bytes)) => {
            let raw_sha: [u8; 32] = Sha256::digest(&bytes).into();
            let (servers, mut mcp_diags) =
                parse_mcp_config(&bytes, rel_label, allow_vendor_aliases);
            diagnostics.append(&mut mcp_diags);
            Ok(McpFileRead {
                state: 1u8,
                raw_sha256: Some(raw_sha),
                servers,
            })
        }
        Err(ReadFileError::Symlink(_)) => Err(PluginError::Symlink(rel_label.to_owned())),
        Err(ReadFileError::Changed) => Err(PluginError::Storage(
            rel_label.to_owned(),
            io::Error::other(format!("{rel_label} changed while reading")),
        )),
        Err(ReadFileError::Io(error)) => Err(PluginError::Storage(rel_label.to_owned(), error)),
        Err(ReadFileError::NotRegularFile) => {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidMcpServer,
                item: rel_label.to_owned(),
                message: format!("{rel_label} must be a regular file"),
            });
            Ok(McpFileRead {
                state: 2u8,
                raw_sha256: None,
                servers: Vec::new(),
            })
        }
        Err(ReadFileError::Hardlink) => {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidMcpServer,
                item: rel_label.to_owned(),
                message: format!("{rel_label} must not be a hard link"),
            });
            Ok(McpFileRead {
                state: 2u8,
                raw_sha256: None,
                servers: Vec::new(),
            })
        }
        Err(ReadFileError::TooLarge) => {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidMcpServer,
                item: rel_label.to_owned(),
                message: format!("{rel_label} exceeds {MAX_MCP_BYTES} bytes"),
            });
            Ok(McpFileRead {
                state: 2u8,
                raw_sha256: None,
                servers: Vec::new(),
            })
        }
    }
}

fn parse_mcp_config(
    bytes: &[u8],
    rel_label: &str,
    allow_vendor_aliases: bool,
) -> (Vec<PluginMcpServer>, Vec<PluginDiagnostic>) {
    let mut diagnostics = Vec::new();

    let Ok(text) = std::str::from_utf8(bytes) else {
        diagnostics.push(PluginDiagnostic {
            kind: DiagnosticKind::InvalidMcpServer,
            item: rel_label.to_owned(),
            message: format!("{rel_label} is not valid UTF-8"),
        });
        return (Vec::new(), diagnostics);
    };

    if !allow_vendor_aliases {
        let Ok(raw) = serde_json::from_str::<RawMcpConfig>(text) else {
            // Never echo raw JSON text or serde value snippets so header secrets cannot leak.
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidMcpServer,
                item: rel_label.to_owned(),
                message: "mcp.json does not match the Agent Plugins 1.1.0 mcp.schema.json format"
                    .into(),
            });
            return (Vec::new(), diagnostics);
        };
        if let Some(schema) = &raw.schema
            && schema != MCP_SCHEMA_1_1_0
        {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidMcpServer,
                item: rel_label.to_owned(),
                message: format!("mcp.json `$schema` must be `{MCP_SCHEMA_1_1_0}`"),
            });
            return (Vec::new(), diagnostics);
        }
        return parse_mcp_servers_map(&raw.mcp_servers, false);
    }

    let Ok(value) = serde_json::from_str::<Value>(text) else {
        diagnostics.push(PluginDiagnostic {
            kind: DiagnosticKind::InvalidMcpServer,
            item: rel_label.to_owned(),
            message: format!("{rel_label} is not valid JSON"),
        });
        return (Vec::new(), diagnostics);
    };
    let Some(obj) = value.as_object() else {
        diagnostics.push(PluginDiagnostic {
            kind: DiagnosticKind::InvalidMcpServer,
            item: rel_label.to_owned(),
            message: format!("{rel_label} must be a JSON object"),
        });
        return (Vec::new(), diagnostics);
    };
    let has_schema = obj.contains_key("$schema");
    if let Some(schema_val) = obj.get("$schema") {
        let Some(schema) = schema_val.as_str() else {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidMcpServer,
                item: rel_label.to_owned(),
                message: format!("{rel_label} `$schema` must be a string"),
            });
            return (Vec::new(), diagnostics);
        };
        if schema != MCP_SCHEMA_1_1_0 {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidMcpServer,
                item: rel_label.to_owned(),
                message: format!("{rel_label} `$schema` must be `{MCP_SCHEMA_1_1_0}`"),
            });
            return (Vec::new(), diagnostics);
        }
    }

    let map: BTreeMap<String, Value> = if let Some(servers_val) = obj.get("mcpServers") {
        if obj
            .keys()
            .any(|key| key != "$schema" && key != "mcpServers")
        {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidMcpServer,
                item: rel_label.to_owned(),
                message: format!("{rel_label} has unsupported top-level fields"),
            });
            return (Vec::new(), diagnostics);
        }
        let Some(servers_obj) = servers_val.as_object() else {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidMcpServer,
                item: rel_label.to_owned(),
                message: format!("{rel_label} `mcpServers` must be a JSON object"),
            });
            return (Vec::new(), diagnostics);
        };
        servers_obj
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    } else if !has_schema && obj.values().all(Value::is_object) {
        obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    } else {
        diagnostics.push(PluginDiagnostic {
            kind: DiagnosticKind::InvalidMcpServer,
            item: rel_label.to_owned(),
            message: format!("{rel_label} does not contain a valid `mcpServers` object"),
        });
        return (Vec::new(), diagnostics);
    };

    parse_mcp_servers_map(&map, true)
}

fn parse_mcp_servers_map(
    mcp_servers: &BTreeMap<String, Value>,
    allow_vendor_aliases: bool,
) -> (Vec<PluginMcpServer>, Vec<PluginDiagnostic>) {
    let mut servers = Vec::new();
    let mut diagnostics = Vec::new();
    let reserved = reserved_servers();
    let mut seen_normalized = HashSet::new();

    for (name, value) in mcp_servers {
        let Some(object) = value.as_object() else {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidMcpServer,
                item: name.clone(),
                message: "MCP server entry must be a JSON object".into(),
            });
            continue;
        };
        let transport = match object.get("type").and_then(Value::as_str) {
            Some(t) => t,
            None if allow_vendor_aliases
                && !object.contains_key("type")
                && object.contains_key("command") =>
            {
                "stdio"
            }
            None => {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::InvalidMcpServer,
                    item: name.clone(),
                    message: "MCP server entry is missing a string `type` field".into(),
                });
                continue;
            }
        };
        match transport {
            "stdio" => {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::UnsupportedMcpTransport,
                    item: name.clone(),
                    message: "plugin MCP server transport `stdio` is not supported".into(),
                });
            }
            "sse" => {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::UnsupportedMcpTransport,
                    item: name.clone(),
                    message: "plugin MCP server transport `sse` is not supported".into(),
                });
            }
            "streamable-http" | "http"
                if transport == "streamable-http" || allow_vendor_aliases =>
            {
                if let Some(headers) = object.get("headers") {
                    match headers.as_object() {
                        Some(map) if !map.is_empty() => {
                            diagnostics.push(PluginDiagnostic {
                                kind: DiagnosticKind::FixedHeaders,
                                item: name.clone(),
                                message: "plugin MCP servers with fixed `headers` are rejected"
                                    .into(),
                            });
                            continue;
                        }
                        Some(_) => {}
                        None => {
                            diagnostics.push(PluginDiagnostic {
                                kind: DiagnosticKind::InvalidMcpServer,
                                item: name.clone(),
                                message: "MCP server `headers` must be a JSON object".into(),
                            });
                            continue;
                        }
                    }
                }
                if allow_vendor_aliases
                    && let Some(ext) = object.get("extensions")
                    && !matches!(ext.as_object(), Some(m) if m.values().all(Value::is_object))
                {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::InvalidMcpServer,
                        item: name.clone(),
                        message: "MCP server `extensions` must be an object of objects".into(),
                    });
                    continue;
                }
                if let Some(extra) = object.keys().find(|key| {
                    let k = key.as_str();
                    !matches!(k, "type" | "url" | "headers")
                        && !(allow_vendor_aliases && k == "extensions")
                }) {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::InvalidMcpServer,
                        item: name.clone(),
                        message: format!(
                            "streamable-http MCP server has unsupported field `{extra}`"
                        ),
                    });
                    continue;
                }
                let Ok(id) = ToolsetId::new(name) else {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::InvalidMcpServer,
                        item: name.clone(),
                        message: format!("invalid MCP server id `{name}`"),
                    });
                    continue;
                };
                if let Err(reason) = validate_mcp_server_name(name) {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::InvalidMcpServer,
                        item: name.clone(),
                        message: reason,
                    });
                    continue;
                }
                let normalized = server_name(name);
                if reserved.contains(&normalized) {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::NameCollision,
                        item: name.clone(),
                        message: "MCP server name collides with a reserved device server".into(),
                    });
                    continue;
                }
                if !seen_normalized.insert(normalized) {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::NameCollision,
                        item: name.clone(),
                        message: "MCP server name collides with another server in the same package"
                            .into(),
                    });
                    continue;
                }
                let Some(url) = object.get("url").and_then(Value::as_str) else {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::InvalidMcpServer,
                        item: name.clone(),
                        message: "streamable-http MCP server is missing a string `url` field"
                            .into(),
                    });
                    continue;
                };
                if servers.len() >= MAX_PLUGIN_SERVERS {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::InvalidMcpServer,
                        item: name.clone(),
                        message: format!(
                            "plugin exceeds the limit of {MAX_PLUGIN_SERVERS} MCP servers"
                        ),
                    });
                    continue;
                }
                let spec = RemoteSpec {
                    name: name.clone(),
                    url: url.to_owned(),
                    auth: RemoteAuth::None,
                    headers: BTreeMap::new(),
                };
                match validate_remote_spec(&spec) {
                    Ok(validated) => servers.push(PluginMcpServer {
                        id,
                        url: validated.url.into(),
                    }),
                    Err(error) => {
                        diagnostics.push(PluginDiagnostic {
                            kind: DiagnosticKind::InvalidMcpServer,
                            item: name.clone(),
                            message: error.to_string(),
                        });
                    }
                }
            }
            other => {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::InvalidMcpServer,
                    item: name.clone(),
                    message: format!("unsupported MCP server transport `{other}`"),
                });
            }
        }
    }

    (servers, diagnostics)
}

#[allow(clippy::too_many_arguments)]
fn compute_plugin_digest(
    manifest_rel_path: &str,
    plugin_json_sha256: &[u8; 32],
    has_hooks: bool,
    mcp_source_label: &str,
    mcp_state: u8,
    mcp_raw_sha256: Option<&[u8; 32]>,
    mcp_servers: &[PluginMcpServer],
    skills_state: u8,
    skills: &[InspectedSkill],
    invalid_skill_entries: &[String],
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"byok-agent-plugin-v1\n");
    hasher.update(b"manifest-path\n");
    hasher.update(manifest_rel_path.as_bytes());
    hasher.update(b"\n");
    hasher.update(b"manifest\n");
    hasher.update(hex(plugin_json_sha256).as_bytes());
    hasher.update(b"\n");

    hasher.update(b"hooks\n");
    hasher.update(if has_hooks { b"1\n" } else { b"0\n" });

    hasher.update(b"mcp-source\n");
    hasher.update(mcp_source_label.as_bytes());
    hasher.update(b"\n");
    hasher.update(b"mcp\n");
    hasher.update(mcp_state.to_string().as_bytes());
    hasher.update(b"\n");
    if let Some(raw_sha) = mcp_raw_sha256 {
        hasher.update(hex(raw_sha).as_bytes());
    }
    hasher.update(b"\n");
    hasher.update(mcp_servers.len().to_string().as_bytes());
    hasher.update(b"\n");
    for server in mcp_servers {
        hasher.update(server.id.as_str().as_bytes());
        hasher.update(b"\0");
        hasher.update(server.url.as_bytes());
        hasher.update(b"\n");
    }

    hasher.update(b"skills\n");
    hasher.update(skills_state.to_string().as_bytes());
    hasher.update(b"\n");
    hasher.update(skills.len().to_string().as_bytes());
    hasher.update(b"\n");
    for skill in skills {
        hasher.update(skill.id.as_str().as_bytes());
        hasher.update(b"\0");
        hasher.update(skill.digest.as_bytes());
        hasher.update(b"\n");
        hasher.update(skill.files.len().to_string().as_bytes());
        hasher.update(b"\n");
        for file in &skill.files {
            hasher.update(file.path.as_bytes());
            hasher.update(b"\0");
            hasher.update(hex(&file.sha256).as_bytes());
            hasher.update(b"\0");
            hasher.update(file.bytes.to_string().as_bytes());
            hasher.update(b"\n");
        }
    }

    hasher.update(b"invalid-skills\n");
    hasher.update(invalid_skill_entries.len().to_string().as_bytes());
    hasher.update(b"\n");
    for entry in invalid_skill_entries {
        hasher.update(entry.as_bytes());
        hasher.update(b"\n");
    }

    format!("sha256:{}", hex(&hasher.finalize()))
}

/// Binds the canonical package digest together with the collision-resolved skills and remote MCP
/// servers that will actually be installed, so any change in collision state between `preview` and
/// `install` fails closed with `DigestMismatch` (ADR-0013 #8).
pub(super) fn compute_effective_digest(
    package_digest: &str,
    skills: &[InspectedSkill],
    mcp_servers: &[PluginMcpServer],
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"byok-agent-plugin-effective-v1\n");
    hasher.update(b"package\n");
    hasher.update(package_digest.as_bytes());
    hasher.update(b"\n");
    hasher.update(b"effective-skills\n");
    hasher.update(skills.len().to_string().as_bytes());
    hasher.update(b"\n");
    for skill in skills {
        hasher.update(skill.id.as_str().as_bytes());
        hasher.update(b"\0");
        hasher.update(skill.digest.as_bytes());
        hasher.update(b"\n");
    }
    hasher.update(b"effective-mcp\n");
    hasher.update(mcp_servers.len().to_string().as_bytes());
    hasher.update(b"\n");
    for server in mcp_servers {
        hasher.update(server.id.as_str().as_bytes());
        hasher.update(b"\0");
        hasher.update(server.url.as_bytes());
        hasher.update(b"\n");
    }
    format!("sha256:{}", hex(&hasher.finalize()))
}
