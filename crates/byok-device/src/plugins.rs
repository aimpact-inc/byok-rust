//! Agent Plugins 1.1.0 package reader, installer, upgrader, and remover for `byok-device`.
//!
//! Implements [ADR-0013](../../../docs/adr/0013-plugin-package.md):
//! - Reads standard [Agent Plugins 1.1.0](https://agent-plugins.org/specification) folders
//!   (`plugin.json`, optional `skills/<name>/SKILL.md`, optional `mcp.json`) with no custom
//!   `byok.plugin.json` or byok-specific fields.
//! - Rejects any symlink anywhere in the package and rejects the whole package if `plugin.json` is
//!   missing or invalid.
//! - Reports `hooks.json` and unsupported MCP transports (`stdio`, `sse`) as diagnostics while
//!   installing remaining valid items. Rejects fixed `headers` on plugin MCP servers.
//! - Uses a preview -> copy -> digest-verify lifecycle: [`Plugins::preview`] computes a canonical
//!   digest over the reviewed content, and [`Plugins::install`] copies the package into
//!   device-owned storage under `DeviceRoot` and verifies the digest over the copied files before
//!   committing.
//! - Uses unprefixed skill and MCP server names, skipping items that collide with another plugin,
//!   user item, or product item and reporting the reason.
//! - Newly installed plugins start with zero allowlisted tools in [`RemoteMcpStore`]; removal
//!   deletes the plugin's copied skills and removes its registered remote MCP servers from
//!   [`RemoteMcpStore`] (clearing allowlist entries and `KeyStore` secrets).

mod reader;
mod store;

use crate::gateway::{RemoteAuth, RemoteError, RemoteMcpStore, RemoteSecretChange, RemoteSpec};
use crate::home::DeviceRoot;
use crate::skills::{SkillError, Skills};
use crate::toolsets::server_name;
use byok_platform::directory::Directory;
use byok_wire::v9::common::{SkillId, ToolsetId};
use reader::{ScannedPackage, scan_package, validate_plugin_name};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::{fmt, fs, io};
use store::{
    INSTALLED_DIR, PLUGINS_ROOT, PluginIndex, STAGING_DIR, StoredManifest, StoredMcpServer,
    StoredPlugin, StoredSkill, generation_path, random_stage_name, skill_path, sweep_orphans,
};

/// Canonical JSON Schema URL for Agent Plugins 1.1.0 `plugin.json`.
pub const PLUGIN_SCHEMA_1_1_0: &str = "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json";

/// Canonical JSON Schema URL for Agent Plugins 1.1.0 `mcp.json`.
pub const MCP_SCHEMA_1_1_0: &str = "https://agent-plugins.org/schemas/1.1.0/mcp.schema.json";

const MAX_PLUGINS: usize = 64;

/// Optional `author` metadata object in an Agent Plugins 1.1.0 `plugin.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PluginAuthor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// Validated metadata from a standard Agent Plugins 1.1.0 `plugin.json`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginManifest {
    pub schema: String,
    pub name: String,
    pub display_name: Option<String>,
    pub version: Option<String>,
    pub description: Option<String>,
    pub author: Option<PluginAuthor>,
    pub homepage: Option<String>,
    pub repository: Option<String>,
    pub license: Option<String>,
    pub privacy_policy_url: Option<String>,
    pub terms_of_service_url: Option<String>,
    pub keywords: Vec<String>,
}

/// Category of a non-fatal diagnostic emitted while inspecting or installing a plugin package.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiagnosticKind {
    /// `hooks.json` is present in the package and is not loaded (ADR-0013 #2).
    UnsupportedHooks,
    /// An MCP server declared an unsupported transport (`stdio` or `sse`) (ADR-0013 #3).
    UnsupportedMcpTransport,
    /// A `streamable-http` MCP server declared fixed `headers`, which are refused (ADR-0013 #7).
    FixedHeaders,
    /// `mcp.json` or an individual MCP server entry is invalid and was skipped (ADR-0013 #10).
    InvalidMcpServer,
    /// `skills/` or an individual skill entry is invalid and was skipped (ADR-0013 #10).
    InvalidSkill,
    /// A skill or MCP server name collides with another plugin, user, product, or reserved item
    /// (ADR-0013 #9).
    NameCollision,
}

/// Non-fatal report about an unsupported, invalid, or colliding item inside a plugin package.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginDiagnostic {
    pub kind: DiagnosticKind,
    /// Relative item name (`hooks.json`, skill name, or MCP server name).
    pub item: String,
    /// Redacted explanation of why the item was skipped or not loaded.
    pub message: String,
}

/// Summary of one valid skill declared by a plugin package.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginSkill {
    pub id: SkillId,
    pub name: String,
    pub description: String,
    pub digest: String,
    pub files: usize,
    pub bytes: u64,
}

/// Summary of one valid remote `streamable-http` MCP server declared by a plugin package.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginMcpServer {
    pub id: ToolsetId,
    /// Canonicalized remote `streamable-http` URL.
    pub url: String,
}

/// Review snapshot produced by [`Plugins::preview`] before committing an install or upgrade.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginPreview {
    pub manifest: PluginManifest,
    /// Canonical `sha256:<hex>` digest over the reviewed package content. Pass to
    /// [`Plugins::install`] to fail closed if the source folder changes before install.
    pub digest: String,
    /// Non-colliding valid skills that will be copied into device storage and pinned in [`Skills`].
    pub skills: Vec<PluginSkill>,
    /// Non-colliding valid remote `streamable-http` MCP servers that will be registered in
    /// [`RemoteMcpStore`].
    pub mcp_servers: Vec<PluginMcpServer>,
    /// Non-fatal diagnostics (unsupported features, skipped invalid items, and name collisions).
    pub diagnostics: Vec<PluginDiagnostic>,
    /// Digest of the currently installed version if installing will atomically upgrade it.
    pub replaces_digest: Option<String>,
}

/// Persisted record of one installed plugin on this device.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstalledPlugin {
    pub manifest: PluginManifest,
    pub digest: String,
    pub skills: Vec<PluginSkill>,
    pub mcp_servers: Vec<PluginMcpServer>,
}

/// Result of [`Plugins::install`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallOutcome {
    pub plugin: InstalledPlugin,
    /// `true` when this install atomically replaced an earlier version of the same plugin.
    pub upgraded: bool,
    /// Non-fatal diagnostics observed during installation.
    pub diagnostics: Vec<PluginDiagnostic>,
}

/// Errors from reading, verifying, installing, upgrading, or removing a plugin package.
#[derive(Debug, thiserror::Error)]
pub enum PluginError {
    #[error("plugin source path `{0}` must be an absolute non-symlink directory")]
    InvalidSourcePath(String),
    #[error("invalid plugin name `{0}`")]
    InvalidName(String),
    #[error("plugin package contains a symbolic link or reparse point: `{0}`")]
    Symlink(String),
    #[error("plugin package manifest `plugin.json` is invalid: {0}")]
    InvalidManifest(String),
    #[error(
        "plugin package content changed between preview and install (expected {expected}, got {actual})"
    )]
    DigestMismatch { expected: String, actual: String },
    #[error("plugin registry exceeds the limit of {MAX_PLUGINS} installed plugins")]
    TooManyPlugins,
    #[error("skill library error: {0}")]
    Skill(#[from] SkillError),
    #[error("remote MCP store error: {0}")]
    RemoteMcp(#[from] RemoteError),
    #[error("installed plugin `{0}` failed storage integrity verification: {1}")]
    Integrity(String, String),
    #[error("plugin storage error (`{0}`): {1}")]
    Storage(String, #[source] io::Error),
    #[error("the system gives no random numbers")]
    Random,
}

#[derive(Default)]
struct ReservedToolsets {
    ids: HashSet<String>,
    servers: HashSet<String>,
}

struct PluginsInner {
    plugins_root: PathBuf,
    directory: Mutex<Directory>,
    skills: Skills,
    remote_mcp: RemoteMcpStore,
    reserved_toolsets: Mutex<ReservedToolsets>,
    installed: Mutex<BTreeMap<String, StoredPlugin>>,
    /// Keeps the device root lock alive alongside `Skills` / `RemoteMcpStore` / `Homes`.
    _lock: DeviceRoot,
}

/// Device-local registry of installed Agent Plugins 1.1.0 packages.
#[derive(Clone)]
pub struct Plugins(Arc<PluginsInner>);

impl fmt::Debug for Plugins {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Plugins").finish_non_exhaustive()
    }
}

impl Plugins {
    /// Opens the plugin registry under `root`, sweeps leftover staging or retired generation
    /// directories from any prior crash, and pins installed plugins' device-owned skill copies
    /// into `skills`.
    pub fn open(
        root: &DeviceRoot,
        skills: Skills,
        remote_mcp: RemoteMcpStore,
    ) -> Result<Self, PluginError> {
        let root_dir = Directory::open(root.path())
            .map_err(|e| PluginError::Storage(PLUGINS_ROOT.into(), e))?;
        let plugins_dir = root_dir
            .create_dir_all(Path::new(PLUGINS_ROOT))
            .map_err(|e| PluginError::Storage(PLUGINS_ROOT.into(), e))?;
        plugins_dir
            .create_dir_all(Path::new(INSTALLED_DIR))
            .map_err(|e| PluginError::Storage(INSTALLED_DIR.into(), e))?;
        plugins_dir
            .create_dir_all(Path::new(STAGING_DIR))
            .map_err(|e| PluginError::Storage(STAGING_DIR.into(), e))?;

        let plugins_root = Directory::full_path(&root.path().join(PLUGINS_ROOT))
            .map_err(|e| PluginError::Storage(PLUGINS_ROOT.into(), e))?;

        let (index, _) = PluginIndex::read(&plugins_dir)?;
        sweep_orphans(&plugins_root, &index);

        for (plugin_name, stored) in &index.plugins {
            // Validate persisted IDs and re-pin device-owned skill copies, verifying stored
            // digests so tampered device storage fails closed on startup.
            let _ = stored.to_public()?;
            for skill in &stored.skills {
                let id = SkillId::new(&skill.id).map_err(|_| {
                    PluginError::Integrity(
                        plugin_name.clone(),
                        format!("stored skill id `{}` is invalid", skill.id),
                    )
                })?;
                if skills.contains(&id) {
                    // Never clobber a user or product skill loaded into `Skills` before `open`.
                    continue;
                }
                let path = skill_path(&plugins_root, plugin_name, stored.generation, &skill.id);
                let pinned = skills.pin(id, &path).map_err(|error| {
                    PluginError::Integrity(
                        plugin_name.clone(),
                        format!("copied skill `{}` failed verification: {error}", skill.id),
                    )
                })?;
                if pinned.digest != skill.digest {
                    let _ = skills.remove(&pinned.id);
                    return Err(PluginError::Integrity(
                        plugin_name.clone(),
                        format!("copied skill `{}` digest no longer matches index", skill.id),
                    ));
                }
            }
        }

        Ok(Self(Arc::new(PluginsInner {
            plugins_root,
            directory: Mutex::new(plugins_dir),
            skills,
            remote_mcp,
            reserved_toolsets: Mutex::default(),
            installed: Mutex::new(index.plugins),
            _lock: root.share(),
        })))
    }

    /// Reserves a product or user toolset ID and MCP server name so plugins declaring the same
    /// unprefixed name skip that server with a collision diagnostic (ADR-0013 #9).
    ///
    /// [`crate::toolsets::Toolsets::with_plugins`] calls this automatically for every static
    /// Host, stdio, and user remote toolset in the registry.
    pub fn reserve_toolset(&self, id: &str, mcp_server_name: &str) {
        let mut reserved = lock(&self.0.reserved_toolsets);
        reserved.ids.insert(id.to_owned());
        reserved.servers.insert(server_name(mcp_server_name));
    }

    /// Returns the shared [`Skills`] library backed by this plugin registry.
    pub fn skills(&self) -> &Skills {
        &self.0.skills
    }

    /// Returns the shared [`RemoteMcpStore`] backed by this plugin registry.
    pub fn remote_mcp(&self) -> &RemoteMcpStore {
        &self.0.remote_mcp
    }

    /// Inspects `source` without modifying device storage, returning the reviewed skills, remote
    /// MCP servers, non-fatal diagnostics (unsupported features, invalid items, name collisions),
    /// and a canonical digest to pass into [`Self::install`] (ADR-0013 #8).
    pub fn preview(&self, source: &Path) -> Result<PluginPreview, PluginError> {
        let _guard = lock(&self.0.directory);
        let scanned = scan_package(source, None)?;
        let installed = lock(&self.0.installed).clone();
        let replaces_digest = installed
            .get(&scanned.manifest.name)
            .map(|existing| existing.digest.clone());
        let resolved = self.resolve_collisions(&scanned, &installed)?;

        Ok(PluginPreview {
            manifest: scanned.manifest,
            digest: scanned.digest,
            skills: resolved
                .skills
                .into_iter()
                .map(|skill| PluginSkill {
                    id: skill.id,
                    name: skill.name,
                    description: skill.description,
                    digest: skill.digest,
                    files: skill.files.len(),
                    bytes: skill.total_bytes,
                })
                .collect(),
            mcp_servers: resolved.mcp_servers,
            diagnostics: resolved.diagnostics,
            replaces_digest,
        })
    }

    /// Copies the plugin package from `source` into device-owned storage, verifies that the
    /// copied content's canonical digest matches `expected_digest` (failing closed if `source`
    /// mutated after [`Self::preview`]), and atomically installs or upgrades the plugin
    /// (ADR-0013 #4, #6, #8, #9, #10).
    pub fn install(
        &self,
        source: &Path,
        expected_digest: &str,
    ) -> Result<InstallOutcome, PluginError> {
        let directory = lock(&self.0.directory);
        let (mut index, seen) = PluginIndex::read(&directory)?;

        let stage_name = random_stage_name()?;
        let staging_root = directory
            .create_dir_all(Path::new(STAGING_DIR))
            .map_err(|e| PluginError::Storage(STAGING_DIR.into(), e))?;
        let stage_dir = staging_root
            .create_dir_all(Path::new(&stage_name))
            .map_err(|e| PluginError::Storage(stage_name.clone(), e))?;
        let stage_path = self.0.plugins_root.join(STAGING_DIR).join(&stage_name);

        let scanned = scan_package(source, Some((&stage_dir, &stage_path)));
        drop(stage_dir);

        let scanned = match scanned {
            Ok(scanned) => scanned,
            Err(error) => {
                let _ = fs::remove_dir_all(&stage_path);
                return Err(error);
            }
        };

        if scanned.digest != expected_digest {
            let _ = fs::remove_dir_all(&stage_path);
            return Err(PluginError::DigestMismatch {
                expected: expected_digest.to_owned(),
                actual: scanned.digest,
            });
        }

        let plugin_name = scanned.manifest.name.clone();
        let previous = index.plugins.get(&plugin_name).cloned();
        if previous.is_none() && index.plugins.len() >= MAX_PLUGINS {
            let _ = fs::remove_dir_all(&stage_path);
            return Err(PluginError::TooManyPlugins);
        }

        let resolved = match self.resolve_collisions(&scanned, &index.plugins) {
            Ok(resolved) => resolved,
            Err(error) => {
                let _ = fs::remove_dir_all(&stage_path);
                return Err(error);
            }
        };

        // Check Skills capacity before mutating anything.
        let previous_skill_ids: BTreeSet<String> = previous
            .as_ref()
            .map(|prev| prev.skills.iter().map(|s| s.id.clone()).collect())
            .unwrap_or_default();
        let accepted_skill_ids: Vec<SkillId> =
            resolved.skills.iter().map(|s| s.id.clone()).collect();
        if !self
            .0
            .skills
            .has_capacity(&accepted_skill_ids, &previous_skill_ids)
        {
            let _ = fs::remove_dir_all(&stage_path);
            return Err(PluginError::Skill(SkillError::TooManySkills));
        }

        // Prune any valid-but-colliding skills from the staged directory before committing so the
        // device-owned plugin folder only stores skills this plugin actually owns.
        let accepted_skill_set: HashSet<&str> =
            resolved.skills.iter().map(|s| s.id.as_str()).collect();
        for skill in &scanned.skills {
            if !accepted_skill_set.contains(skill.id.as_str()) {
                let _ = fs::remove_dir_all(stage_path.join("skills").join(skill.id.as_str()));
            }
        }

        let next_generation = previous.as_ref().map_or(1, |prev| prev.generation + 1);
        let gen_str = next_generation.to_string();
        let installed_root = directory
            .create_dir_all(Path::new(INSTALLED_DIR))
            .map_err(|e| PluginError::Storage(INSTALLED_DIR.into(), e))?;
        let plugin_installed_dir = installed_root
            .create_dir_all(Path::new(&plugin_name))
            .map_err(|e| PluginError::Storage(plugin_name.clone(), e))?;

        if let Err(error) = staging_root.move_to(
            Path::new(&stage_name),
            &plugin_installed_dir,
            Path::new(&gen_str),
        ) {
            let _ = fs::remove_dir_all(&stage_path);
            return Err(PluginError::Storage(plugin_name, error));
        }
        let committed_gen_path =
            generation_path(&self.0.plugins_root, &plugin_name, next_generation);

        // Register or update remote MCP servers. Roll back newly created servers on failure.
        let previous_servers: BTreeMap<String, String> = previous
            .as_ref()
            .map(|prev| {
                prev.mcp_servers
                    .iter()
                    .map(|s| (s.id.clone(), s.url.clone()))
                    .collect()
            })
            .unwrap_or_default();
        let new_server_ids: HashSet<&str> =
            resolved.mcp_servers.iter().map(|s| s.id.as_str()).collect();

        let mut newly_added_servers: Vec<String> = Vec::new();
        for server in &resolved.mcp_servers {
            let id = server.id.as_str();
            let preserve_existing = if previous_servers.contains_key(id) {
                match self.0.remote_mcp.get_server_identity(id) {
                    Ok(Some((existing_name, existing_url))) => {
                        existing_name == id && existing_url == server.url
                    }
                    Ok(None) => false,
                    Err(error) => {
                        for added in &newly_added_servers {
                            let _ = self.0.remote_mcp.remove_server(added);
                        }
                        let _ = fs::remove_dir_all(&committed_gen_path);
                        return Err(PluginError::RemoteMcp(error));
                    }
                }
            } else {
                false
            };

            if !preserve_existing {
                let put_result = self.0.remote_mcp.put_server(
                    id,
                    RemoteSpec {
                        name: id.to_owned(),
                        url: server.url.clone(),
                        auth: RemoteAuth::None,
                        headers: BTreeMap::new(),
                    },
                    RemoteSecretChange::Clear,
                );
                if let Err(error) = put_result {
                    for added in &newly_added_servers {
                        let _ = self.0.remote_mcp.remove_server(added);
                    }
                    let _ = fs::remove_dir_all(&committed_gen_path);
                    return Err(PluginError::RemoteMcp(error));
                }
                if !previous_servers.contains_key(id) {
                    newly_added_servers.push(id.to_owned());
                }
            }
        }

        let stored_skills: Vec<StoredSkill> = resolved
            .skills
            .iter()
            .map(|skill| StoredSkill {
                id: skill.id.as_str().to_owned(),
                name: skill.name.clone(),
                description: skill.description.clone(),
                digest: skill.digest.clone(),
                files: skill.files.len(),
                bytes: skill.total_bytes,
            })
            .collect();
        let stored_servers: Vec<StoredMcpServer> = resolved
            .mcp_servers
            .iter()
            .map(|server| StoredMcpServer {
                id: server.id.as_str().to_owned(),
                url: server.url.clone(),
            })
            .collect();
        let stored_plugin = StoredPlugin {
            generation: next_generation,
            digest: scanned.digest.clone(),
            manifest: StoredManifest::from(&scanned.manifest),
            skills: stored_skills,
            mcp_servers: stored_servers,
        };

        let remove_skills: Vec<SkillId> = previous_skill_ids
            .iter()
            .filter_map(|id| SkillId::new(id).ok())
            .collect();
        let next_skills: Vec<(SkillId, PathBuf)> = resolved
            .skills
            .iter()
            .map(|skill| {
                (
                    skill.id.clone(),
                    skill_path(
                        &self.0.plugins_root,
                        &plugin_name,
                        next_generation,
                        skill.id.as_str(),
                    ),
                )
            })
            .collect();

        // Atomically swap skills in memory first so any validation error leaves disk index clean.
        if let Err(error) = self.0.skills.replace_many(&remove_skills, &next_skills) {
            for added in &newly_added_servers {
                let _ = self.0.remote_mcp.remove_server(added);
            }
            let _ = fs::remove_dir_all(&committed_gen_path);
            return Err(PluginError::Skill(error));
        }

        index
            .plugins
            .insert(plugin_name.clone(), stored_plugin.clone());
        if let Err(error) = index.write(&directory, seen) {
            // Roll back in-memory skills and newly registered servers on index persistence failure.
            let restore_skills: Vec<(SkillId, PathBuf)> = previous
                .as_ref()
                .map(|prev| {
                    prev.skills
                        .iter()
                        .filter_map(|skill| {
                            SkillId::new(&skill.id).ok().map(|id| {
                                (
                                    id,
                                    skill_path(
                                        &self.0.plugins_root,
                                        &plugin_name,
                                        prev.generation,
                                        &skill.id,
                                    ),
                                )
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            let _ = self
                .0
                .skills
                .replace_many(&accepted_skill_ids, &restore_skills);
            for added in &newly_added_servers {
                let _ = self.0.remote_mcp.remove_server(added);
            }
            let _ = fs::remove_dir_all(&committed_gen_path);
            return Err(error);
        }
        *lock(&self.0.installed) = index.plugins;

        // Remove obsolete servers that belonged to the previous version only after the new index
        // is durably committed on disk.
        for old_id in previous_servers.keys() {
            if !new_server_ids.contains(old_id.as_str()) {
                let _ = self.0.remote_mcp.remove_server(old_id);
            }
        }

        if let Some(prev) = &previous {
            let old_gen_path = generation_path(&self.0.plugins_root, &plugin_name, prev.generation);
            let _ = fs::remove_dir_all(old_gen_path);
        }

        let public = stored_plugin.to_public()?;
        Ok(InstallOutcome {
            plugin: public,
            upgraded: previous.is_some(),
            diagnostics: resolved.diagnostics,
        })
    }

    /// Removes an installed plugin by name, unpinning its skills, deleting its copied skill files,
    /// and removing its registered remote MCP servers from [`RemoteMcpStore`] (which disconnects
    /// live sessions and deletes both allowlist entries and `KeyStore` secrets per ADR-0013 #6).
    ///
    /// Returns `Ok(true)` if the plugin was installed and removed, or `Ok(false)` if not found.
    pub fn remove(&self, name: &str) -> Result<bool, PluginError> {
        validate_plugin_name(name)?;
        let directory = lock(&self.0.directory);
        let (mut index, mut seen) = PluginIndex::read(&directory)?;
        let Some(mut stored) = index.plugins.remove(name) else {
            return Ok(false);
        };

        // Crash-safe order: delete remote MCP servers (KeyStore secrets + allowlist entries) before
        // forgetting the plugin from `index.json`. If a KeyStore error interrupts partway through,
        // persist the remaining servers so retrying `remove` finishes cleanly without orphans.
        let mut remaining_servers = Vec::new();
        let mut first_error = None;
        for server in std::mem::take(&mut stored.mcp_servers) {
            if first_error.is_none() {
                if let Err(error) = self.0.remote_mcp.remove_server(&server.id) {
                    first_error = Some(error);
                    remaining_servers.push(server);
                }
            } else {
                remaining_servers.push(server);
            }
        }
        if let Some(error) = first_error {
            stored.mcp_servers = remaining_servers;
            index.plugins.insert(name.to_owned(), stored);
            let _ = index.write(&directory, seen);
            *lock(&self.0.installed) = index.plugins;
            return Err(PluginError::RemoteMcp(error));
        }

        index.write(&directory, seen.take())?;
        *lock(&self.0.installed) = index.plugins;

        for skill in &stored.skills {
            if let Ok(id) = SkillId::new(&skill.id) {
                let _ = self.0.skills.remove(&id);
            }
        }

        let plugin_dir = self.0.plugins_root.join(INSTALLED_DIR).join(name);
        let _ = fs::remove_dir_all(plugin_dir);
        Ok(true)
    }

    /// Returns the persisted record for one installed plugin, if present.
    pub fn get(&self, name: &str) -> Result<Option<InstalledPlugin>, PluginError> {
        validate_plugin_name(name)?;
        let installed = lock(&self.0.installed);
        installed.get(name).map(StoredPlugin::to_public).transpose()
    }

    /// Lists all installed plugins in deterministic name order.
    pub fn list(&self) -> Vec<InstalledPlugin> {
        let installed = lock(&self.0.installed);
        installed
            .values()
            .filter_map(|stored| stored.to_public().ok())
            .collect()
    }

    /// Returns all currently installed plugin remote MCP server IDs in deterministic order.
    pub(crate) fn remote_server_ids(&self) -> Vec<ToolsetId> {
        let installed = lock(&self.0.installed);
        let mut ids = Vec::new();
        for stored in installed.values() {
            for server in &stored.mcp_servers {
                if let Ok(id) = ToolsetId::new(&server.id) {
                    ids.push(id);
                }
            }
        }
        ids.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        ids
    }

    /// Returns the expected unprefixed MCP server name if `id` is currently owned by an installed
    /// plugin.
    pub(crate) fn has_remote_server(&self, id: &str) -> Option<String> {
        let installed = lock(&self.0.installed);
        for stored in installed.values() {
            if stored.mcp_servers.iter().any(|server| server.id == id) {
                return Some(id.to_owned());
            }
        }
        None
    }

    fn resolve_collisions(
        &self,
        scanned: &ScannedPackage,
        installed: &BTreeMap<String, StoredPlugin>,
    ) -> Result<ResolvedItems, PluginError> {
        let self_name = scanned.manifest.name.as_str();
        let mut diagnostics = scanned.diagnostics.clone();

        // Map skill -> owning plugin for other installed plugins.
        let mut other_plugin_skills: BTreeMap<&str, &str> = BTreeMap::new();
        let mut own_skills: HashSet<&str> = HashSet::new();
        let mut other_plugin_server_ids: BTreeMap<&str, &str> = BTreeMap::new();
        let mut other_plugin_server_norms: BTreeMap<String, &str> = BTreeMap::new();
        let mut own_servers: HashSet<&str> = HashSet::new();

        for (plugin_name, stored) in installed {
            if plugin_name == self_name {
                for skill in &stored.skills {
                    own_skills.insert(skill.id.as_str());
                }
                for server in &stored.mcp_servers {
                    own_servers.insert(server.id.as_str());
                }
            } else {
                for skill in &stored.skills {
                    other_plugin_skills.insert(skill.id.as_str(), plugin_name.as_str());
                }
                for server in &stored.mcp_servers {
                    other_plugin_server_ids.insert(server.id.as_str(), plugin_name.as_str());
                    other_plugin_server_norms.insert(server_name(&server.id), plugin_name.as_str());
                }
            }
        }

        // Check skills against other plugins and existing user/product skills in `Skills`.
        let mut accepted_skills = Vec::new();
        for skill in &scanned.skills {
            let id_str = skill.id.as_str();
            if let Some(owner) = other_plugin_skills.get(id_str) {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::NameCollision,
                    item: id_str.to_owned(),
                    message: format!("skill `{id_str}` is already provided by plugin `{owner}`"),
                });
                continue;
            }
            if !own_skills.contains(id_str) && self.0.skills.contains(&skill.id) {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::NameCollision,
                    item: id_str.to_owned(),
                    message: format!(
                        "skill `{id_str}` collides with an existing user or product skill"
                    ),
                });
                continue;
            }
            accepted_skills.push(skill.clone());
        }

        // Check MCP servers against other plugins, user remote servers in `RemoteMcpStore`, and
        // reserved product/user toolsets.
        let store_identities = self.0.remote_mcp.server_identities()?;
        let mut external_remote_ids: HashSet<String> = HashSet::new();
        let mut external_remote_norms: HashSet<String> = HashSet::new();
        for (id, name, _url) in store_identities {
            if !own_servers.contains(id.as_str()) {
                external_remote_ids.insert(id);
                external_remote_norms.insert(server_name(&name));
            }
        }
        let reserved = lock(&self.0.reserved_toolsets);
        let mut accepted_servers = Vec::new();
        for server in &scanned.mcp_servers {
            let id_str = server.id.as_str();
            let norm = server_name(id_str);
            if let Some(owner) = other_plugin_server_ids
                .get(id_str)
                .or_else(|| other_plugin_server_norms.get(&norm))
            {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::NameCollision,
                    item: id_str.to_owned(),
                    message: format!(
                        "MCP server `{id_str}` collides with a server provided by plugin `{owner}`"
                    ),
                });
                continue;
            }
            if external_remote_ids.contains(id_str) || external_remote_norms.contains(&norm) {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::NameCollision,
                    item: id_str.to_owned(),
                    message: format!(
                        "MCP server `{id_str}` collides with an existing remote MCP server"
                    ),
                });
                continue;
            }
            if reserved.ids.contains(id_str) || reserved.servers.contains(&norm) {
                diagnostics.push(PluginDiagnostic {
                    kind: DiagnosticKind::NameCollision,
                    item: id_str.to_owned(),
                    message: format!(
                        "MCP server `{id_str}` collides with a configured product or user toolset"
                    ),
                });
                continue;
            }
            accepted_servers.push(server.clone());
        }

        Ok(ResolvedItems {
            skills: accepted_skills,
            mcp_servers: accepted_servers,
            diagnostics,
        })
    }
}

struct ResolvedItems {
    skills: Vec<crate::skills::InspectedSkill>,
    mcp_servers: Vec<PluginMcpServer>,
    diagnostics: Vec<PluginDiagnostic>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
