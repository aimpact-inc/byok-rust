//! Agent Plugins 1.1.0 package reader, validator, symlink auditor, and canonical digester.
//!
//! Reads a plugin folder strictly via [`byok_platform::directory::Directory`] without following
//! symlinks or hardlinks, enforces the standard Agent Plugins 1.1.0 schemas (`plugin.json` and
//! `mcp.json`), reuses [`crate::skills`] for `skills/<name>/SKILL.md` validation and copying, and
//! computes a canonical SHA-256 digest over the reviewed/copied content (ADR-0013 #1–#3, #7–#10).

use super::{
    DiagnosticKind, MCP_SCHEMA_1_1_0, PLUGIN_SCHEMA_1_1_0, PluginAuthor, PluginDiagnostic,
    PluginError, PluginManifest, PluginMcpServer,
};
use crate::gateway::{RemoteAuth, RemoteSpec, validate_mcp_server_name, validate_remote_spec};
use crate::skills::{InspectedSkill, SkillError, copy_skill_dir, inspect_skill_dir};
use crate::toolsets::{reserved_servers, server_name};
use base16ct::lower::encode_string as hex;
use byok_platform::directory::{Directory, FileVersion, Kind, links};
use byok_wire::v9::common::{SkillId, ToolsetId};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::fs;
use std::io::{self, Read as _, Write as _};
use std::path::{Path, PathBuf};

const MANIFEST_FILE: &str = "plugin.json";
const MCP_FILE: &str = "mcp.json";
const HOOKS_FILE: &str = "hooks.json";
const SKILLS_DIR: &str = "skills";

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
    #[serde(rename = "$schema")]
    schema: String,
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
    #[serde(rename = "$schema")]
    schema: String,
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
    let stem = name.split('.').next().unwrap_or(name);
    if WINDOWS_RESERVED_DEVICES.contains(&stem) {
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
    let (root_dir, full_root) = open_source_root(source)?;

    // Audit the entire package tree for symlinks before trusting any content (ADR-0013 #10).
    let mut entries_seen = 0usize;
    audit_package_tree(&root_dir, &full_root, "", 0, &mut entries_seen)?;

    // 1. Required `plugin.json` (any error rejects the entire package per ADR-0013 #10).
    let manifest_bytes =
        match read_bounded_regular_file(&root_dir, MANIFEST_FILE, MAX_MANIFEST_BYTES) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => {
                return Err(PluginError::InvalidManifest(
                    "missing required `plugin.json`".into(),
                ));
            }
            Err(ReadFileError::Symlink(path)) => return Err(PluginError::Symlink(path)),
            Err(ReadFileError::NotRegularFile) => {
                return Err(PluginError::InvalidManifest(
                    "`plugin.json` must be a regular file".into(),
                ));
            }
            Err(ReadFileError::Hardlink) => {
                return Err(PluginError::InvalidManifest(
                    "`plugin.json` must not be a hard link".into(),
                ));
            }
            Err(ReadFileError::TooLarge) => {
                return Err(PluginError::InvalidManifest(format!(
                    "`plugin.json` exceeds {MAX_MANIFEST_BYTES} bytes"
                )));
            }
            Err(ReadFileError::Changed) => {
                return Err(PluginError::InvalidManifest(
                    "`plugin.json` changed while reading".into(),
                ));
            }
            Err(ReadFileError::Io(error)) => {
                return Err(PluginError::Storage(MANIFEST_FILE.into(), error));
            }
        };

    let verified_manifest_bytes = if let Some((stage_dir, _)) = stage {
        let mut out = stage_dir
            .create_new_file(Path::new(MANIFEST_FILE))
            .map_err(|e| PluginError::Storage(MANIFEST_FILE.into(), e))?;
        out.write_all(&manifest_bytes)
            .map_err(|e| PluginError::Storage(MANIFEST_FILE.into(), e))?;
        drop(out);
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

    let manifest = parse_manifest(&verified_manifest_bytes)?;
    let plugin_json_sha256: [u8; 32] = Sha256::digest(&verified_manifest_bytes).into();

    let mut diagnostics = Vec::new();

    // 2. Optional `hooks.json` — never loaded, always reported as unsupported (ADR-0013 #2).
    let has_hooks = match root_dir.kind(Path::new(HOOKS_FILE)) {
        Ok(Kind::Link) => return Err(PluginError::Symlink(HOOKS_FILE.into())),
        Ok(Kind::File | Kind::Directory | Kind::Other) => {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::UnsupportedHooks,
                item: HOOKS_FILE.into(),
                message: "hooks.json is not supported and will not be loaded".into(),
            });
            true
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(PluginError::Storage(HOOKS_FILE.into(), error)),
    };

    // 3. Optional `mcp.json` — only `streamable-http` without fixed headers (ADR-0013 #3, #7, #10).
    let (mcp_state, mcp_raw_sha256, mcp_servers) =
        match read_bounded_regular_file(&root_dir, MCP_FILE, MAX_MCP_BYTES) {
            Ok(None) => (0u8, None, Vec::new()),
            Ok(Some(bytes)) => {
                let raw_sha: [u8; 32] = Sha256::digest(&bytes).into();
                let (servers, mut mcp_diags) = parse_mcp_config(&bytes);
                diagnostics.append(&mut mcp_diags);
                (1u8, Some(raw_sha), servers)
            }
            Err(ReadFileError::Symlink(path)) => return Err(PluginError::Symlink(path)),
            Err(ReadFileError::Changed) => {
                return Err(PluginError::Storage(
                    MCP_FILE.into(),
                    io::Error::other("mcp.json changed while reading"),
                ));
            }
            Err(ReadFileError::Io(error)) => {
                return Err(PluginError::Storage(MCP_FILE.into(), error));
            }
            Err(ReadFileError::NotRegularFile) => {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::InvalidMcpServer,
                    item: MCP_FILE.into(),
                    message: "mcp.json must be a regular file".into(),
                });
                (2u8, None, Vec::new())
            }
            Err(ReadFileError::Hardlink) => {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::InvalidMcpServer,
                    item: MCP_FILE.into(),
                    message: "mcp.json must not be a hard link".into(),
                });
                (2u8, None, Vec::new())
            }
            Err(ReadFileError::TooLarge) => {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::InvalidMcpServer,
                    item: MCP_FILE.into(),
                    message: format!("mcp.json exceeds {MAX_MCP_BYTES} bytes"),
                });
                (2u8, None, Vec::new())
            }
        };

    // 4. Optional `skills/<name>/SKILL.md` (ADR-0013 #2, #8, #10).
    let mut skills = Vec::new();
    let mut invalid_skill_entries = Vec::new();
    let skills_state = match root_dir.kind(Path::new(SKILLS_DIR)) {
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
            let src_skills_path = full_root.join(SKILLS_DIR);
            let mut entries = Vec::new();
            for item in fs::read_dir(&src_skills_path)
                .map_err(|e| PluginError::Storage(SKILLS_DIR.into(), e))?
            {
                let item = item.map_err(|e| PluginError::Storage(SKILLS_DIR.into(), e))?;
                entries.push(item.file_name());
            }
            entries.sort();

            for os_name in entries {
                let rel_label = format!("{SKILLS_DIR}/{}", os_name.to_string_lossy());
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
                        let Ok(skill_id) = SkillId::new(&name) else {
                            diagnostics.push(PluginDiagnostic {
                                kind: DiagnosticKind::InvalidSkill,
                                item: name.clone(),
                                message: format!("invalid skill name `{name}`"),
                            });
                            invalid_skill_entries.push(name);
                            continue;
                        };
                        if skills.len() >= MAX_PLUGIN_SKILLS {
                            diagnostics.push(PluginDiagnostic {
                                kind: DiagnosticKind::InvalidSkill,
                                item: name.clone(),
                                message: format!(
                                    "plugin exceeds the limit of {MAX_PLUGIN_SKILLS} skills"
                                ),
                            });
                            invalid_skill_entries.push(name);
                            continue;
                        }
                        let src_child = src_skills_dir
                            .open_dir(Path::new(&name))
                            .map_err(|e| PluginError::Storage(rel_label.clone(), e))?;
                        let src_child_path = src_skills_path.join(&name);

                        let inspected = if let Some((stage_dir, stage_path)) = stage {
                            let staged_skills_dir = stage_dir
                                .create_dir_all(Path::new(SKILLS_DIR))
                                .map_err(|e| PluginError::Storage(SKILLS_DIR.into(), e))?;
                            let dst_child = staged_skills_dir
                                .create_dir_all(Path::new(&name))
                                .map_err(|e| PluginError::Storage(rel_label.clone(), e))?;
                            let copy_result =
                                copy_skill_dir(&name, &src_child, &src_child_path, &dst_child);
                            drop(dst_child);
                            let dst_child_path = stage_path.join(SKILLS_DIR).join(&name);
                            match copy_result {
                                Ok(()) => {
                                    let copied_dir =
                                        staged_skills_dir.open_dir(Path::new(&name)).map_err(
                                            |e| PluginError::Storage(rel_label.clone(), e),
                                        )?;
                                    let check =
                                        inspect_skill_dir(skill_id, &copied_dir, &dst_child_path);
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
                            inspect_skill_dir(skill_id, &src_child, &src_child_path)
                        };

                        match inspected {
                            Ok(skill) => skills.push(skill),
                            Err(SkillError::Symlink(_, rel)) => {
                                return Err(PluginError::Symlink(format!(
                                    "{SKILLS_DIR}/{name}/{rel}"
                                )));
                            }
                            Err(SkillError::Changed(_, rel)) => {
                                return Err(PluginError::Storage(
                                    format!("{SKILLS_DIR}/{name}/{rel}"),
                                    io::Error::other("skill file changed while reading"),
                                ));
                            }
                            Err(error) => {
                                diagnostics.push(PluginDiagnostic {
                                    kind: DiagnosticKind::InvalidSkill,
                                    item: name.clone(),
                                    message: error.to_string(),
                                });
                                invalid_skill_entries.push(name);
                            }
                        }
                    }
                }
            }
            1u8
        }
    };

    skills.sort_by(|left, right| left.id.as_str().cmp(right.id.as_str()));
    invalid_skill_entries.sort();

    let digest = compute_plugin_digest(
        &plugin_json_sha256,
        has_hooks,
        mcp_state,
        mcp_raw_sha256.as_ref(),
        &mcp_servers,
        skills_state,
        &skills,
        &invalid_skill_entries,
    );

    Ok(ScannedPackage {
        manifest,
        digest,
        skills,
        mcp_servers,
        diagnostics,
    })
}

fn open_source_root(source: &Path) -> Result<(Directory, PathBuf), PluginError> {
    let label = source.display().to_string();
    if !source.is_absolute() {
        return Err(PluginError::InvalidSourcePath(label));
    }
    let meta = fs::symlink_metadata(source).map_err(|e| PluginError::Storage(label.clone(), e))?;
    if meta.file_type().is_symlink() {
        return Err(PluginError::Symlink(label));
    }
    if !meta.is_dir() {
        return Err(PluginError::InvalidSourcePath(label));
    }
    let canonical = fs::canonicalize(source).map_err(|e| PluginError::Storage(label.clone(), e))?;
    let full_root =
        Directory::full_path(&canonical).map_err(|e| PluginError::Storage(label.clone(), e))?;
    let root_dir = Directory::open(&full_root).map_err(|e| PluginError::Storage(label, e))?;
    Ok((root_dir, full_root))
}

fn audit_package_tree(
    dir: &Directory,
    dir_path: &Path,
    rel_prefix: &str,
    depth: usize,
    entries_seen: &mut usize,
) -> Result<(), PluginError> {
    if depth > MAX_AUDIT_DEPTH {
        return Err(PluginError::InvalidManifest(format!(
            "plugin package exceeds maximum directory depth of {MAX_AUDIT_DEPTH}"
        )));
    }
    let mut names: Vec<OsString> = Vec::new();
    for item in fs::read_dir(dir_path)
        .map_err(|e| PluginError::Storage(dir_path.display().to_string(), e))?
    {
        let item = item.map_err(|e| PluginError::Storage(dir_path.display().to_string(), e))?;
        names.push(item.file_name());
    }
    names.sort();

    for name in names {
        *entries_seen = entries_seen.saturating_add(1);
        if *entries_seen > MAX_AUDIT_ENTRIES {
            return Err(PluginError::InvalidManifest(format!(
                "plugin package exceeds maximum entry count of {MAX_AUDIT_ENTRIES}"
            )));
        }
        let name_display = name.to_string_lossy();
        let rel = if rel_prefix.is_empty() {
            name_display.into_owned()
        } else {
            format!("{rel_prefix}/{name_display}")
        };
        match dir
            .kind(Path::new(&name))
            .map_err(|e| PluginError::Storage(rel.clone(), e))?
        {
            Kind::Link => return Err(PluginError::Symlink(rel)),
            Kind::Directory => {
                let child = dir
                    .open_dir(Path::new(&name))
                    .map_err(|e| PluginError::Storage(rel.clone(), e))?;
                audit_package_tree(&child, &dir_path.join(&name), &rel, depth + 1, entries_seen)?;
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

fn parse_manifest(bytes: &[u8]) -> Result<PluginManifest, PluginError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| PluginError::InvalidManifest("`plugin.json` is not valid UTF-8".into()))?;
    let raw: RawPluginManifest = serde_json::from_str(text).map_err(|error| {
        PluginError::InvalidManifest(format!("invalid Agent Plugins 1.1.0 manifest: {error}"))
    })?;
    if raw.schema != PLUGIN_SCHEMA_1_1_0 {
        return Err(PluginError::InvalidManifest(format!(
            "`$schema` must be `{PLUGIN_SCHEMA_1_1_0}`"
        )));
    }
    validate_plugin_name(&raw.name)
        .map_err(|_| PluginError::InvalidManifest(format!("invalid plugin name `{}`", raw.name)))?;

    validate_opt_single_line("displayName", raw.display_name.as_deref(), 128, true)?;
    validate_opt_single_line("version", raw.version.as_deref(), 64, true)?;
    if let Some(description) = raw.description.as_deref()
        && (description.len() > 2048 || description.contains('\0'))
    {
        return Err(PluginError::InvalidManifest(
            "`description` exceeds 2048 bytes or contains NUL".into(),
        ));
    }
    if let Some(author) = &raw.author {
        validate_opt_single_line("author.name", author.name.as_deref(), 256, true)?;
        validate_opt_single_line("author.email", author.email.as_deref(), 256, true)?;
        validate_opt_single_line("author.url", author.url.as_deref(), 512, true)?;
    }
    validate_opt_single_line("homepage", raw.homepage.as_deref(), 512, true)?;
    validate_opt_single_line("repository", raw.repository.as_deref(), 512, true)?;
    validate_opt_single_line("license", raw.license.as_deref(), 128, true)?;
    validate_opt_single_line(
        "privacyPolicyUrl",
        raw.privacy_policy_url.as_deref(),
        512,
        true,
    )?;
    validate_opt_single_line(
        "termsOfServiceUrl",
        raw.terms_of_service_url.as_deref(),
        512,
        true,
    )?;
    if raw.keywords.len() > MAX_KEYWORDS {
        return Err(PluginError::InvalidManifest(format!(
            "`keywords` exceeds maximum of {MAX_KEYWORDS} entries"
        )));
    }
    for keyword in &raw.keywords {
        validate_opt_single_line("keywords", Some(keyword.as_str()), 64, true)?;
    }

    Ok(PluginManifest {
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
    })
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

fn parse_mcp_config(bytes: &[u8]) -> (Vec<PluginMcpServer>, Vec<PluginDiagnostic>) {
    let mut servers = Vec::new();
    let mut diagnostics = Vec::new();

    let Ok(text) = std::str::from_utf8(bytes) else {
        diagnostics.push(PluginDiagnostic {
            kind: DiagnosticKind::InvalidMcpServer,
            item: MCP_FILE.into(),
            message: "mcp.json is not valid UTF-8".into(),
        });
        return (servers, diagnostics);
    };
    let Ok(raw) = serde_json::from_str::<RawMcpConfig>(text) else {
        // Never echo raw JSON text or serde value snippets so header secrets cannot leak.
        diagnostics.push(PluginDiagnostic {
            kind: DiagnosticKind::InvalidMcpServer,
            item: MCP_FILE.into(),
            message: "mcp.json does not match the Agent Plugins 1.1.0 mcp.schema.json format"
                .into(),
        });
        return (servers, diagnostics);
    };
    if raw.schema != MCP_SCHEMA_1_1_0 {
        diagnostics.push(PluginDiagnostic {
            kind: DiagnosticKind::InvalidMcpServer,
            item: MCP_FILE.into(),
            message: format!("mcp.json `$schema` must be `{MCP_SCHEMA_1_1_0}`"),
        });
        return (servers, diagnostics);
    }

    let reserved = reserved_servers();
    let mut seen_normalized = HashSet::new();

    for (name, value) in raw.mcp_servers {
        let Some(object) = value.as_object() else {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidMcpServer,
                item: name,
                message: "MCP server entry must be a JSON object".into(),
            });
            continue;
        };
        let Some(transport) = object.get("type").and_then(Value::as_str) else {
            diagnostics.push(PluginDiagnostic {
                kind: DiagnosticKind::InvalidMcpServer,
                item: name,
                message: "MCP server entry is missing a string `type` field".into(),
            });
            continue;
        };
        match transport {
            "stdio" => {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::UnsupportedMcpTransport,
                    item: name,
                    message: "plugin MCP server transport `stdio` is not supported".into(),
                });
            }
            "sse" => {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::UnsupportedMcpTransport,
                    item: name,
                    message: "plugin MCP server transport `sse` is not supported".into(),
                });
            }
            "streamable-http" => {
                if let Some(extra) = object
                    .keys()
                    .find(|key| !matches!(key.as_str(), "type" | "url" | "headers"))
                {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::InvalidMcpServer,
                        item: name,
                        message: format!(
                            "streamable-http MCP server has unsupported field `{extra}`"
                        ),
                    });
                    continue;
                }
                if let Some(headers) = object.get("headers") {
                    match headers.as_object() {
                        Some(map) if !map.is_empty() => {
                            diagnostics.push(PluginDiagnostic {
                                kind: DiagnosticKind::FixedHeaders,
                                item: name,
                                message: "plugin MCP servers with fixed `headers` are rejected"
                                    .into(),
                            });
                            continue;
                        }
                        Some(_) => {}
                        None => {
                            diagnostics.push(PluginDiagnostic {
                                kind: DiagnosticKind::InvalidMcpServer,
                                item: name,
                                message: "MCP server `headers` must be a JSON object".into(),
                            });
                            continue;
                        }
                    }
                }
                let Ok(id) = ToolsetId::new(&name) else {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::InvalidMcpServer,
                        item: name.clone(),
                        message: format!("invalid MCP server id `{name}`"),
                    });
                    continue;
                };
                if let Err(reason) = validate_mcp_server_name(&name) {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::InvalidMcpServer,
                        item: name,
                        message: reason,
                    });
                    continue;
                }
                let normalized = server_name(&name);
                if reserved.contains(&normalized) {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::NameCollision,
                        item: name,
                        message: "MCP server name collides with a reserved device server".into(),
                    });
                    continue;
                }
                if !seen_normalized.insert(normalized) {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::NameCollision,
                        item: name,
                        message: "MCP server name collides with another server in the same package"
                            .into(),
                    });
                    continue;
                }
                let Some(url) = object.get("url").and_then(Value::as_str) else {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::InvalidMcpServer,
                        item: name,
                        message: "streamable-http MCP server is missing a string `url` field"
                            .into(),
                    });
                    continue;
                };
                if servers.len() >= MAX_PLUGIN_SERVERS {
                    diagnostics.push(PluginDiagnostic {
                        kind: DiagnosticKind::InvalidMcpServer,
                        item: name,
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
                            item: name,
                            message: error.to_string(),
                        });
                    }
                }
            }
            other => {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::InvalidMcpServer,
                    item: name,
                    message: format!("unsupported MCP server transport `{other}`"),
                });
            }
        }
    }

    (servers, diagnostics)
}

#[allow(clippy::too_many_arguments)]
fn compute_plugin_digest(
    plugin_json_sha256: &[u8; 32],
    has_hooks: bool,
    mcp_state: u8,
    mcp_raw_sha256: Option<&[u8; 32]>,
    mcp_servers: &[PluginMcpServer],
    skills_state: u8,
    skills: &[InspectedSkill],
    invalid_skill_entries: &[String],
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"byok-agent-plugin-v1\n");
    hasher.update(b"manifest\n");
    hasher.update(hex(plugin_json_sha256).as_bytes());
    hasher.update(b"\n");

    hasher.update(b"hooks\n");
    hasher.update(if has_hooks { b"1\n" } else { b"0\n" });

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
