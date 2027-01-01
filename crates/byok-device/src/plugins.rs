//! Agent Plugins 1.1.0 package reader, installer, upgrader, and remover for `byok-device`.
//!
//! Implements [ADR-0013](../../../docs/adr/0013-plugin-package.md):
//! - Reads standard [Agent Plugins 1.1.0](https://agent-plugins.org/specification) folders
//!   (root `plugin.json`, optional `$schema`, optional `skills/<name>/SKILL.md`, optional
//!   `mcp.json`) and, when root `plugin.json` is absent, `.claude-plugin/plugin.json`,
//!   `.codex-plugin/plugin.json`, or `.cursor-plugin/plugin.json` (with relative `skills`
//!   path(s) and `.mcp.json` / `mcp.json` / inline `mcpServers`), with no custom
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
use crate::skills::{SkillError, SkillSwapError, Skills};
use crate::toolsets::server_name;
use byok_platform::directory::{Directory, FileVersion};
use byok_wire::v10::common::{SkillId, ToolsetId};
use reader::{ScannedPackage, compute_effective_digest, scan_package, validate_plugin_name};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::{fmt, fs, io};
use store::{
    INSTALLED_DIR, PLUGINS_ROOT, PendingInstall, PendingServerWrite, PluginIndex, STAGING_DIR,
    StoredManifest, StoredMcpServer, StoredPlugin, StoredSkill, generation_path, plugin_dir,
    random_stage_name, skill_path, sweep_orphans,
};

/// Canonical JSON Schema URL for Agent Plugins 1.1.0 `plugin.json`.
pub const PLUGIN_SCHEMA_1_1_0: &str = "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json";

/// Canonical JSON Schema URL for Agent Plugins 1.1.0 `mcp.json`.
pub const MCP_SCHEMA_1_1_0: &str = "https://agent-plugins.org/schemas/1.1.0/mcp.schema.json";

pub(super) const MAX_PLUGINS: usize = 64;
/// Matches wire v10 `ConfiguredToolsets = UniqueList<ToolsetId, 0, 64>`.
pub(super) const MAX_CONFIGURED_TOOLSETS: usize = 64;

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

/// Validated metadata from a standard Agent Plugins 1.1.0 `plugin.json` or vendor plugin manifest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginManifest {
    pub schema: Option<String>,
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
    #[error("device exceeds the wire limit of {MAX_CONFIGURED_TOOLSETS} configured toolsets")]
    TooManyToolsets,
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

        let (mut index, mut seen) = PluginIndex::read(&plugins_dir)?;
        reconcile_pending_on_disk(
            &plugins_dir,
            &plugins_root,
            &remote_mcp,
            None,
            &mut index,
            &mut seen,
            None,
        )?;
        sweep_orphans(&plugins_root, &index);

        // Pre-validate every installed plugin's device-owned skill copies before pinning any so an
        // integrity error on a later plugin never leaks earlier plugins' pins into `skills`.
        let mut to_pin = Vec::new();
        for (plugin_name, stored) in &index.plugins {
            let _ = stored.to_public()?;
            for skill in &stored.skills {
                let id = SkillId::new(&skill.id).map_err(|_| {
                    PluginError::Integrity(
                        plugin_name.clone(),
                        format!("stored skill id `{}` is invalid", skill.id),
                    )
                })?;
                let path = skill_path(&plugins_root, plugin_name, stored.generation, &skill.id);
                let mut prepared =
                    Skills::prepare_pins(&[(id.clone(), path)]).map_err(|error| {
                        PluginError::Integrity(
                            plugin_name.clone(),
                            format!("copied skill `{}` failed verification: {error}", skill.id),
                        )
                    })?;
                let Some(prepared) = prepared.pop() else {
                    unreachable!("prepare_pins returns one record per input");
                };
                if prepared.digest() != skill.digest {
                    return Err(PluginError::Integrity(
                        plugin_name.clone(),
                        format!("copied skill `{}` digest no longer matches index", skill.id),
                    ));
                }
                if !skills.contains(&id) {
                    to_pin.push(prepared);
                }
            }
        }
        skills.pin_if_absent_many(to_pin)?;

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

    /// Releases a previously reserved toolset ID and MCP server name when a user toolset is
    /// removed at runtime.
    pub fn unreserve_toolset(&self, id: &str, mcp_server_name: &str) {
        let mut reserved = lock(&self.0.reserved_toolsets);
        reserved.ids.remove(id);
        reserved.servers.remove(&server_name(mcp_server_name));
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
        let digest =
            compute_effective_digest(&scanned.digest, &resolved.skills, &resolved.mcp_servers);

        Ok(PluginPreview {
            manifest: scanned.manifest,
            digest,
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
    /// copied content's canonical digest matches `expected_digest` (failing closed if `source` or
    /// effective collision state mutated after [`Self::preview`]), and atomically installs or
    /// upgrades the plugin (ADR-0013 #4, #6, #8, #9, #10).
    pub fn install(
        &self,
        source: &Path,
        expected_digest: &str,
    ) -> Result<InstallOutcome, PluginError> {
        let directory = lock(&self.0.directory);
        let (mut index, mut seen) = PluginIndex::read(&directory)?;
        let reconciled = reconcile_pending_on_disk(
            &directory,
            &self.0.plugins_root,
            &self.0.remote_mcp,
            Some(&self.0.skills),
            &mut index,
            &mut seen,
            None,
        );
        *lock(&self.0.installed) = index.plugins.clone();
        reconciled?;

        let stage_name = random_stage_name()?;
        let staging_root = directory
            .create_dir_all(Path::new(STAGING_DIR))
            .map_err(|e| PluginError::Storage(STAGING_DIR.into(), e))?;
        let stage_dir = staging_root
            .create_dir_all(Path::new(&stage_name))
            .map_err(|e| PluginError::Storage(stage_name.clone(), e))?;
        let stage_path = self.0.plugins_root.join(STAGING_DIR).join(&stage_name);

        let scanned = scan_package(source, Some((&stage_dir, &stage_path)));

        let scanned = match scanned {
            Ok(scanned) => scanned,
            Err(error) => {
                drop(stage_dir);
                let _ = fs::remove_dir_all(&stage_path);
                return Err(error);
            }
        };

        let resolved = match self.resolve_collisions(&scanned, &index.plugins) {
            Ok(resolved) => resolved,
            Err(error) => {
                drop(stage_dir);
                let _ = fs::remove_dir_all(&stage_path);
                return Err(error);
            }
        };

        let effective_digest =
            compute_effective_digest(&scanned.digest, &resolved.skills, &resolved.mcp_servers);
        if effective_digest != expected_digest {
            drop(stage_dir);
            let _ = fs::remove_dir_all(&stage_path);
            return Err(PluginError::DigestMismatch {
                expected: expected_digest.to_owned(),
                actual: effective_digest,
            });
        }

        let plugin_name = scanned.manifest.name.clone();
        let previous = index.plugins.get(&plugin_name).cloned();
        if previous.is_none() && index.plugins.len() >= MAX_PLUGINS {
            drop(stage_dir);
            let _ = fs::remove_dir_all(&stage_path);
            return Err(PluginError::TooManyPlugins);
        }

        let owned_prefix = plugin_dir(&self.0.plugins_root, &plugin_name);

        // Check Skills capacity before mutating anything.
        let previous_skill_ids: BTreeSet<String> = previous
            .as_ref()
            .map(|prev| prev.skills.iter().map(|s| s.id.clone()).collect())
            .unwrap_or_default();
        let accepted_skill_ids: Vec<SkillId> =
            resolved.skills.iter().map(|s| s.id.clone()).collect();
        if !self.0.skills.has_capacity_under(
            &accepted_skill_ids,
            &previous_skill_ids,
            &owned_prefix,
        ) {
            drop(stage_dir);
            let _ = fs::remove_dir_all(&stage_path);
            return Err(PluginError::Skill(SkillError::TooManySkills));
        }

        // Enforce the wire v10 `ConfiguredToolsets` 64-item ceiling across static + plugin servers.
        if !self.has_toolset_capacity(&index.plugins, &plugin_name, &resolved.mcp_servers) {
            drop(stage_dir);
            let _ = fs::remove_dir_all(&stage_path);
            return Err(PluginError::TooManyToolsets);
        }

        // Prune any valid-but-colliding skills from the staged directory before committing so the
        // device-owned plugin folder only stores skills this plugin actually owns.
        let accepted_skill_set: HashSet<&str> =
            resolved.skills.iter().map(|s| s.id.as_str()).collect();
        let mut pruned_any = false;
        for skill in &scanned.skills {
            if !accepted_skill_set.contains(skill.id.as_str()) {
                let _ = fs::remove_dir_all(stage_path.join("skills").join(skill.id.as_str()));
                pruned_any = true;
            }
        }
        if pruned_any {
            if let Ok(staged_skills_dir) = stage_dir.open_dir(Path::new("skills")) {
                let _ = staged_skills_dir.sync();
            }
            let _ = stage_dir.sync();
        }
        drop(stage_dir);

        let next_generation = match &previous {
            Some(prev) => match prev.generation.checked_add(1) {
                Some(next) => next,
                None => {
                    let _ = fs::remove_dir_all(&stage_path);
                    return Err(PluginError::Integrity(
                        plugin_name,
                        "plugin generation counter overflow".into(),
                    ));
                }
            },
            None => 1,
        };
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
        if let Err(error) = plugin_installed_dir
            .sync()
            .and_then(|()| installed_root.sync())
            .and_then(|()| staging_root.sync())
        {
            let _ = fs::remove_dir_all(&committed_gen_path);
            return Err(PluginError::Storage(plugin_name, error));
        }

        // Pre-validate and hash all new skill copies before mutating `index.json` or
        // `RemoteMcpStore` so skill I/O or validation errors leave external stores untouched.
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
        let prepared_skills = match Skills::prepare_pins(&next_skills) {
            Ok(prepared) => prepared,
            Err(error) => {
                let _ = fs::remove_dir_all(&committed_gen_path);
                return Err(PluginError::Skill(error));
            }
        };

        // Plan remote MCP server writes. Preserve servers owned by this plugin whose URL did not
        // change so user credentials and allowlist entries stay intact across upgrades.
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

        let mut server_writes: Vec<(&PluginMcpServer, PendingServerWrite)> = Vec::new();
        for server in &resolved.mcp_servers {
            let id = server.id.as_str();
            let owned_before = previous_servers.contains_key(id);
            let existing_identity = if owned_before {
                match self.0.remote_mcp.get_server_identity(id) {
                    Ok(identity) => identity,
                    Err(error) => {
                        let _ = fs::remove_dir_all(&committed_gen_path);
                        return Err(PluginError::RemoteMcp(error));
                    }
                }
            } else {
                None
            };
            let preserve_existing = matches!(
                existing_identity.as_ref(),
                Some((existing_name, existing_url))
                    if existing_name == id && existing_url == &server.url
            );
            if !preserve_existing {
                server_writes.push((
                    server,
                    PendingServerWrite {
                        id: id.to_owned(),
                        previous_url: existing_identity.map(|(_, url)| url),
                    },
                ));
            }
        }
        // Apply brand-new servers before URL-changing updates so a KeyStore error while clearing
        // an existing server's secret leaves existing secrets untouched and new servers cleanly
        // removable without KeyStore access.
        server_writes.sort_by_key(|(_, write)| write.previous_url.is_some());

        // Persist durable install intent before mutating `RemoteMcpStore` so a crash or failure
        // before commit can never leave orphaned servers or URL divergence.
        if !server_writes.is_empty() {
            index.pending_install = Some(PendingInstall {
                plugin: plugin_name.clone(),
                generation: next_generation,
                servers: server_writes
                    .iter()
                    .map(|(_, write)| write.clone())
                    .collect(),
            });
            match index.write(&directory, seen) {
                Ok(next_seen) => seen = Some(next_seen),
                Err(error) => {
                    index.pending_install = None;
                    let _ = fs::remove_dir_all(&committed_gen_path);
                    return Err(error);
                }
            }
        }

        for (server, _) in &server_writes {
            let put_result = self.0.remote_mcp.put_server(
                server.id.as_str(),
                RemoteSpec {
                    name: server.id.as_str().to_owned(),
                    url: server.url.clone(),
                    auth: RemoteAuth::None,
                    headers: BTreeMap::new(),
                },
                RemoteSecretChange::Clear,
            );
            if let Err(error) = put_result {
                let _ = rollback_pending_install(
                    &directory,
                    &self.0.plugins_root,
                    &self.0.remote_mcp,
                    &mut index,
                    &mut seen,
                );
                let _ = fs::remove_dir_all(&committed_gen_path);
                return Err(PluginError::RemoteMcp(error));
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
            digest: effective_digest,
            manifest: StoredManifest::from(&scanned.manifest),
            skills: stored_skills,
            mcp_servers: stored_servers,
        };

        // Atomically swap only skills owned by this plugin under the `Skills` write lock (which
        // also waits for any active `Skills::project` read lock on the old generation).
        let skill_rollback =
            match self
                .0
                .skills
                .commit_under(&owned_prefix, &remove_skills, prepared_skills)
            {
                Ok(rollback) => rollback,
                Err(error) => {
                    let _ = rollback_pending_install(
                        &directory,
                        &self.0.plugins_root,
                        &self.0.remote_mcp,
                        &mut index,
                        &mut seen,
                    );
                    let _ = fs::remove_dir_all(&committed_gen_path);
                    return Err(match error {
                        SkillSwapError::TooManySkills => {
                            PluginError::Skill(SkillError::TooManySkills)
                        }
                        SkillSwapError::Collision(skill_id) => PluginError::Integrity(
                            plugin_name,
                            format!(
                                "skill `{skill_id}` was claimed by another owner during install"
                            ),
                        ),
                    });
                }
            };

        // Commit the new plugin state, clear `pending_install`, and record any obsolete servers to
        // remove in a single atomic `index.json` replacement.
        let mut committed_index = index.clone();
        committed_index
            .plugins
            .insert(plugin_name.clone(), stored_plugin.clone());
        committed_index.pending_install = None;
        for old_id in previous_servers.keys() {
            if !new_server_ids.contains(old_id.as_str()) {
                committed_index
                    .pending_remove_servers
                    .insert(old_id.clone());
            }
        }
        match committed_index.write(&directory, seen) {
            Ok(next_seen) => {
                index = committed_index;
                seen = Some(next_seen);
            }
            Err(error) => {
                self.0
                    .skills
                    .rollback_under(&owned_prefix, &accepted_skill_ids, skill_rollback);
                let _ = rollback_pending_install(
                    &directory,
                    &self.0.plugins_root,
                    &self.0.remote_mcp,
                    &mut index,
                    &mut seen,
                );
                let _ = fs::remove_dir_all(&committed_gen_path);
                return Err(error);
            }
        }
        *lock(&self.0.installed) = index.plugins.clone();

        if let Some(prev) = &previous {
            let old_gen_path = generation_path(&self.0.plugins_root, &plugin_name, prev.generation);
            let _ = fs::remove_dir_all(old_gen_path);
        }

        // Remove obsolete servers recorded in `pending_remove_servers`. Any failure keeps the
        // server durably queued in `index.json` and surfaces the error to the caller.
        if !index.pending_remove_servers.is_empty() {
            drain_pending_remove_servers(&directory, &self.0.remote_mcp, &mut index, &mut seen)?;
        }

        let public = stored_plugin.to_public()?;
        Ok(InstallOutcome {
            plugin: public,
            upgraded: previous.is_some(),
            diagnostics: resolved.diagnostics,
        })
    }

    /// Removes an installed plugin by name, unpinning its owned skills, deleting its copied skill
    /// files, and removing its registered remote MCP servers from [`RemoteMcpStore`] (which
    /// disconnects live sessions and deletes both allowlist entries and `KeyStore` secrets per
    /// ADR-0013 #6).
    ///
    /// Returns `Ok(true)` if the plugin was installed and removed, or `Ok(false)` if not found.
    pub fn remove(&self, name: &str) -> Result<bool, PluginError> {
        validate_plugin_name(name)?;
        let directory = lock(&self.0.directory);
        let (mut index, mut seen) = PluginIndex::read(&directory)?;
        let reconciled = reconcile_pending_on_disk(
            &directory,
            &self.0.plugins_root,
            &self.0.remote_mcp,
            Some(&self.0.skills),
            &mut index,
            &mut seen,
            Some(name),
        );
        *lock(&self.0.installed) = index.plugins.clone();
        reconciled?;

        let resuming_self = index.pending_remove_plugin.as_deref() == Some(name);
        if !resuming_self && !index.plugins.contains_key(name) {
            return Ok(false);
        }

        // Persist durable removal intent before deleting any remote MCP server so a crash after
        // deleting server 1 of N rolls forward to full cleanup on `Plugins::open`.
        if !resuming_self {
            index.pending_remove_plugin = Some(name.to_owned());
            seen = Some(index.write(&directory, seen)?);
        }

        let result = finish_remove_plugin_on_disk(
            &directory,
            &self.0.plugins_root,
            &self.0.remote_mcp,
            Some(&self.0.skills),
            &mut index,
            &mut seen,
            name,
        );
        *lock(&self.0.installed) = index.plugins.clone();
        result?;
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
        // A skill listed in `own_skills` is only exempt when `Skills` currently pins it from this
        // plugin's own directory, so a user/product skill loaded before `Plugins::open` is never
        // shadowed or overwritten on upgrade.
        let self_plugin_dir = plugin_dir(&self.0.plugins_root, self_name);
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
            let owned_active_pin = own_skills.contains(id_str)
                && self.0.skills.is_pinned_under(&skill.id, &self_plugin_dir);
            if !owned_active_pin && self.0.skills.contains(&skill.id) {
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

    fn has_toolset_capacity(
        &self,
        installed: &BTreeMap<String, StoredPlugin>,
        replacing_plugin: &str,
        new_servers: &[PluginMcpServer],
    ) -> bool {
        let reserved = lock(&self.0.reserved_toolsets);
        let mut total_ids: HashSet<String> = reserved.ids.clone();
        for (name, stored) in installed {
            if name != replacing_plugin {
                for server in &stored.mcp_servers {
                    if !reserved.servers.contains(&server_name(&server.id)) {
                        total_ids.insert(server.id.clone());
                    }
                }
            }
        }
        for server in new_servers {
            total_ids.insert(server.id.as_str().to_owned());
        }
        total_ids.len() <= MAX_CONFIGURED_TOOLSETS
    }
}

fn reconcile_pending_on_disk(
    directory: &Directory,
    plugins_root: &Path,
    remote_mcp: &RemoteMcpStore,
    skills: Option<&Skills>,
    index: &mut PluginIndex,
    seen: &mut Option<FileVersion>,
    skip_remove_plugin: Option<&str>,
) -> Result<(), PluginError> {
    if index.pending_install.is_some() {
        rollback_pending_install(directory, plugins_root, remote_mcp, index, seen)?;
    }
    if let Some(name) = index.pending_remove_plugin.clone()
        && skip_remove_plugin != Some(name.as_str())
    {
        finish_remove_plugin_on_disk(
            directory,
            plugins_root,
            remote_mcp,
            skills,
            index,
            seen,
            &name,
        )?;
    }
    if !index.pending_remove_servers.is_empty() {
        drain_pending_remove_servers(directory, remote_mcp, index, seen)?;
    }
    Ok(())
}

fn rollback_pending_install(
    directory: &Directory,
    plugins_root: &Path,
    remote_mcp: &RemoteMcpStore,
    index: &mut PluginIndex,
    seen: &mut Option<FileVersion>,
) -> Result<(), PluginError> {
    let Some(mut pending) = index.pending_install.take() else {
        return Ok(());
    };
    let mut remaining = Vec::new();
    let mut first_error = None;
    let mut progressed = false;

    for server in std::mem::take(&mut pending.servers) {
        if first_error.is_none() {
            let outcome = match &server.previous_url {
                None => remote_mcp.remove_server(&server.id).map(|_| ()),
                Some(old_url) => match remote_mcp.get_server_identity(&server.id) {
                    Ok(Some((existing_name, existing_url)))
                        if existing_name == server.id && existing_url == *old_url =>
                    {
                        Ok(())
                    }
                    Ok(_) => remote_mcp
                        .put_server(
                            &server.id,
                            RemoteSpec {
                                name: server.id.clone(),
                                url: old_url.clone(),
                                auth: RemoteAuth::None,
                                headers: BTreeMap::new(),
                            },
                            RemoteSecretChange::Clear,
                        )
                        .map(|_| ()),
                    Err(error) => Err(error),
                },
            };
            match outcome {
                Ok(()) => progressed = true,
                Err(error) => {
                    first_error = Some(error);
                    remaining.push(server);
                }
            }
        } else {
            remaining.push(server);
        }
    }

    if let Some(error) = first_error {
        pending.servers = remaining;
        index.pending_install = Some(pending);
        if progressed && let Ok(next_seen) = index.write(directory, *seen) {
            *seen = Some(next_seen);
        }
        return Err(PluginError::RemoteMcp(error));
    }

    *seen = Some(index.write(directory, *seen)?);
    let active_gen = index.plugins.get(&pending.plugin).map(|p| p.generation);
    if active_gen != Some(pending.generation) {
        let _ = fs::remove_dir_all(generation_path(
            plugins_root,
            &pending.plugin,
            pending.generation,
        ));
    }
    Ok(())
}

fn finish_remove_plugin_on_disk(
    directory: &Directory,
    plugins_root: &Path,
    remote_mcp: &RemoteMcpStore,
    skills: Option<&Skills>,
    index: &mut PluginIndex,
    seen: &mut Option<FileVersion>,
    name: &str,
) -> Result<(), PluginError> {
    if let Some(stored) = index.plugins.get_mut(name) {
        let mut remaining_servers = Vec::new();
        let mut first_error = None;
        let mut removed_any = false;
        for server in std::mem::take(&mut stored.mcp_servers) {
            if first_error.is_none() {
                match remote_mcp.remove_server(&server.id) {
                    Ok(_) => removed_any = true,
                    Err(error) => {
                        first_error = Some(error);
                        remaining_servers.push(server);
                    }
                }
            } else {
                remaining_servers.push(server);
            }
        }
        if let Some(error) = first_error {
            stored.mcp_servers = remaining_servers;
            if removed_any && let Ok(next_seen) = index.write(directory, *seen) {
                *seen = Some(next_seen);
            }
            return Err(PluginError::RemoteMcp(error));
        }
    }

    let removed = index.plugins.remove(name);
    index.pending_remove_plugin = None;
    *seen = Some(index.write(directory, *seen)?);

    let owned_prefix = plugin_dir(plugins_root, name);
    if let (Some(skills), Some(stored)) = (skills, removed) {
        let skill_ids: Vec<SkillId> = stored
            .skills
            .iter()
            .filter_map(|skill| SkillId::new(&skill.id).ok())
            .collect();
        skills.remove_many_if_under(&skill_ids, &owned_prefix);
    }
    let _ = fs::remove_dir_all(&owned_prefix);
    Ok(())
}

fn drain_pending_remove_servers(
    directory: &Directory,
    remote_mcp: &RemoteMcpStore,
    index: &mut PluginIndex,
    seen: &mut Option<FileVersion>,
) -> Result<(), PluginError> {
    let pending: Vec<String> = std::mem::take(&mut index.pending_remove_servers)
        .into_iter()
        .collect();
    let mut remaining = BTreeSet::new();
    let mut first_error = None;
    let mut removed_any = false;

    for id in pending {
        if first_error.is_none() {
            match remote_mcp.remove_server(&id) {
                Ok(_) => removed_any = true,
                Err(error) => {
                    first_error = Some(error);
                    remaining.insert(id);
                }
            }
        } else {
            remaining.insert(id);
        }
    }

    index.pending_remove_servers = remaining;
    if let Some(error) = first_error {
        if removed_any && let Ok(next_seen) = index.write(directory, *seen) {
            *seen = Some(next_seen);
        }
        return Err(PluginError::RemoteMcp(error));
    }
    *seen = Some(index.write(directory, *seen)?);
    Ok(())
}

struct ResolvedItems {
    skills: Vec<crate::skills::InspectedSkill>,
    mcp_servers: Vec<PluginMcpServer>,
    diagnostics: Vec<PluginDiagnostic>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::Secrets;
    use byok_platform::key_store::KeyStoreError;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    #[derive(Default)]
    struct NullSecrets;

    impl Secrets for NullSecrets {
        fn read(&self, _: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
            Ok(None)
        }
        fn write(&self, _: &str, _: &[u8]) -> Result<(), KeyStoreError> {
            Ok(())
        }
        fn delete(&self, _: &str) -> Result<(), KeyStoreError> {
            Ok(())
        }
    }

    #[test]
    fn concurrent_skill_projection_survives_live_plugin_upgrades() {
        let tmp = tempfile::tempdir().unwrap();
        let canonical = tmp.path().canonicalize().unwrap();
        let base = Directory::full_path(&canonical).unwrap();
        let root_path = base.join("root");
        let pkg_dir = base.join("pkg");
        fs::create_dir_all(&pkg_dir).unwrap();

        let write_version = |ver: usize| {
            let manifest = format!(
                "{{\"$schema\":\"{PLUGIN_SCHEMA_1_1_0}\",\"name\":\"live-proj\",\"version\":\"0.{ver}.0\"}}"
            );
            fs::write(pkg_dir.join("plugin.json"), manifest).unwrap();
            let skill_dir = pkg_dir.join("skills/hk-consensus");
            fs::create_dir_all(&skill_dir).unwrap();
            fs::write(
                skill_dir.join("SKILL.md"),
                format!("---\nname: HK Consensus\ndescription: Version {ver}\n---\nBody v{ver}\n"),
            )
            .unwrap();
        };

        write_version(1);
        let device_root = DeviceRoot::open(&root_path).unwrap();
        let skills = Skills::new();
        let remote_mcp = RemoteMcpStore::open(&device_root, Box::new(NullSecrets)).unwrap();
        let plugins = Plugins::open(&device_root, skills.clone(), remote_mcp).unwrap();

        let preview = plugins.preview(&pkg_dir).unwrap();
        plugins.install(&pkg_dir, &preview.digest).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let skill_id = SkillId::new("hk-consensus").unwrap();
        let mut readers = Vec::new();
        for worker in 0..4 {
            let skills = skills.clone();
            let stop = stop.clone();
            let skill_id = skill_id.clone();
            let scratch_base = base.join(format!("scratch-{worker}"));
            fs::create_dir_all(&scratch_base).unwrap();
            readers.push(thread::spawn(move || {
                let mut count = 0usize;
                while !stop.load(Ordering::Relaxed) || count < 10 {
                    let scratch = scratch_base.join(format!("run-{count}"));
                    fs::create_dir_all(&scratch).unwrap();
                    let projected = skills
                        .project(std::slice::from_ref(&skill_id), &scratch)
                        .expect("concurrent projection must never fail during live upgrade");
                    assert_eq!(projected.len(), 1);
                    let _ = fs::remove_dir_all(&scratch);
                    count += 1;
                    if count > 400 {
                        break;
                    }
                }
            }));
        }

        for ver in 2..=15 {
            write_version(ver);
            let next_preview = plugins.preview(&pkg_dir).unwrap();
            plugins.install(&pkg_dir, &next_preview.digest).unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        for handle in readers {
            handle.join().unwrap();
        }
    }
}
