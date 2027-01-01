//! Crash-safe persistence and generation directory layout for installed plugins under `DeviceRoot`.
//!
//! Layout beneath `<device_root>/plugins/`:
//! - `index.json`: atomically replaced manifest of installed plugins, their active generation ID,
//!   owned skill summaries, and owned remote MCP server IDs/URLs.
//! - `installed/<plugin>/<generation>/`: immutable device-owned copy of `plugin.json` and
//!   `skills/<skill>/...` for each installed plugin generation.
//! - `staging/<random>/`: temporary copy target verified against the preview digest before atomic
//!   move into `installed/<plugin>/<generation>/`; any leftovers are swept on `Plugins::open`.

use super::reader::{is_windows_reserved_device, validate_plugin_name};
use super::{
    InstalledPlugin, MAX_CONFIGURED_TOOLSETS, MAX_PLUGINS, PLUGIN_SCHEMA_1_1_0, PluginAuthor,
    PluginError, PluginManifest, PluginMcpServer, PluginSkill,
};
use crate::gateway::{RemoteAuth, RemoteSpec, validate_mcp_server_name, validate_remote_spec};
use crate::toolsets::server_name;
use byok_platform::directory::{Directory, FileVersion, ReplaceError};
use byok_wire::v10::common::{SkillId, ToolsetId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::io::{self, Read as _};
use std::path::{Path, PathBuf};

pub(super) const PLUGINS_ROOT: &str = "plugins";
pub(super) const INSTALLED_DIR: &str = "installed";
pub(super) const STAGING_DIR: &str = "staging";
const INDEX_FILE: &str = "index.json";
const INDEX_VERSION: u32 = 1;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PluginIndex {
    pub(super) version: u32,
    pub(super) plugins: BTreeMap<String, StoredPlugin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) pending_install: Option<PendingInstall>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) pending_remove_plugin: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(super) pending_remove_servers: BTreeSet<String>,
}

impl Default for PluginIndex {
    fn default() -> Self {
        Self {
            version: INDEX_VERSION,
            plugins: BTreeMap::new(),
            pending_install: None,
            pending_remove_plugin: None,
            pending_remove_servers: BTreeSet::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PendingInstall {
    pub(super) plugin: String,
    pub(super) generation: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) servers: Vec<PendingServerWrite>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PendingServerWrite {
    pub(super) id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) previous_url: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct StoredPlugin {
    pub(super) generation: u64,
    pub(super) digest: String,
    pub(super) manifest: StoredManifest,
    pub(super) skills: Vec<StoredSkill>,
    pub(super) mcp_servers: Vec<StoredMcpServer>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct StoredManifest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) schema: Option<String>,
    pub(super) name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) author: Option<PluginAuthor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) homepage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) repository: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) license: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) privacy_policy_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) terms_of_service_url: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) keywords: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct StoredSkill {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) description: String,
    pub(super) digest: String,
    pub(super) files: usize,
    pub(super) bytes: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct StoredMcpServer {
    pub(super) id: String,
    pub(super) url: String,
}

impl From<&PluginManifest> for StoredManifest {
    fn from(manifest: &PluginManifest) -> Self {
        Self {
            schema: manifest.schema.clone(),
            name: manifest.name.clone(),
            display_name: manifest.display_name.clone(),
            version: manifest.version.clone(),
            description: manifest.description.clone(),
            author: manifest.author.clone(),
            homepage: manifest.homepage.clone(),
            repository: manifest.repository.clone(),
            license: manifest.license.clone(),
            privacy_policy_url: manifest.privacy_policy_url.clone(),
            terms_of_service_url: manifest.terms_of_service_url.clone(),
            keywords: manifest.keywords.clone(),
        }
    }
}

impl From<&StoredManifest> for PluginManifest {
    fn from(stored: &StoredManifest) -> Self {
        Self {
            schema: stored.schema.clone(),
            name: stored.name.clone(),
            display_name: stored.display_name.clone(),
            version: stored.version.clone(),
            description: stored.description.clone(),
            author: stored.author.clone(),
            homepage: stored.homepage.clone(),
            repository: stored.repository.clone(),
            license: stored.license.clone(),
            privacy_policy_url: stored.privacy_policy_url.clone(),
            terms_of_service_url: stored.terms_of_service_url.clone(),
            keywords: stored.keywords.clone(),
        }
    }
}

impl StoredPlugin {
    pub(super) fn to_public(&self) -> Result<InstalledPlugin, PluginError> {
        let mut skills = Vec::with_capacity(self.skills.len());
        for skill in &self.skills {
            let id = SkillId::new(&skill.id).map_err(|_| {
                PluginError::Integrity(
                    self.manifest.name.clone(),
                    format!("stored skill id `{}` is invalid", skill.id),
                )
            })?;
            skills.push(PluginSkill {
                id,
                name: skill.name.clone(),
                description: skill.description.clone(),
                digest: skill.digest.clone(),
                files: skill.files,
                bytes: skill.bytes,
            });
        }
        let mut mcp_servers = Vec::with_capacity(self.mcp_servers.len());
        for server in &self.mcp_servers {
            let id = ToolsetId::new(&server.id).map_err(|_| {
                PluginError::Integrity(
                    self.manifest.name.clone(),
                    format!("stored MCP server id `{}` is invalid", server.id),
                )
            })?;
            mcp_servers.push(PluginMcpServer {
                id,
                url: server.url.clone(),
            });
        }
        Ok(InstalledPlugin {
            manifest: PluginManifest::from(&self.manifest),
            digest: self.digest.clone(),
            skills,
            mcp_servers,
        })
    }
}

impl PluginIndex {
    pub(super) fn read(directory: &Directory) -> Result<(Self, Option<FileVersion>), PluginError> {
        let read = || -> io::Result<_> {
            let mut file = match directory.open_file(Path::new(INDEX_FILE)) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    return Ok((Self::default(), None));
                }
                file => file?,
            };
            let seen = FileVersion::of(&file)?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            let parsed: Self = serde_json::from_slice(&bytes)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            if parsed.version != INDEX_VERSION {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported {INDEX_FILE} version {}", parsed.version),
                ));
            }
            Ok((parsed, Some(seen)))
        };
        let (parsed, seen) =
            read().map_err(|error| PluginError::Storage(INDEX_FILE.into(), error))?;
        parsed.validate()?;
        Ok((parsed, seen))
    }

    pub(super) fn validate(&self) -> Result<(), PluginError> {
        if self.plugins.len() > MAX_PLUGINS {
            return Err(PluginError::Integrity(
                INDEX_FILE.into(),
                format!("index exceeds maximum of {MAX_PLUGINS} plugins"),
            ));
        }

        let mut seen_skills = HashSet::new();
        let mut seen_server_ids = HashSet::new();
        let mut seen_server_norms = HashSet::new();

        for (key, stored) in &self.plugins {
            if validate_plugin_name(key).is_err() {
                return Err(PluginError::Integrity(
                    key.clone(),
                    format!("index contains invalid plugin name key `{key}`"),
                ));
            }
            if stored.manifest.name != *key {
                return Err(PluginError::Integrity(
                    key.clone(),
                    format!(
                        "index key `{key}` does not match manifest name `{}`",
                        stored.manifest.name
                    ),
                ));
            }
            if let Some(schema) = &stored.manifest.schema
                && schema != PLUGIN_SCHEMA_1_1_0
            {
                return Err(PluginError::Integrity(
                    key.clone(),
                    format!("stored manifest schema `{schema}` is invalid"),
                ));
            }
            if stored.generation == 0 {
                return Err(PluginError::Integrity(
                    key.clone(),
                    "stored plugin generation must be >= 1".into(),
                ));
            }
            for skill in &stored.skills {
                if SkillId::new(&skill.id).is_err() || is_windows_reserved_device(&skill.id) {
                    return Err(PluginError::Integrity(
                        key.clone(),
                        format!("stored skill id `{}` is invalid", skill.id),
                    ));
                }
                if !seen_skills.insert(skill.id.as_str()) {
                    return Err(PluginError::Integrity(
                        key.clone(),
                        format!("duplicate skill ownership for `{}` in index", skill.id),
                    ));
                }
            }
            for server in &stored.mcp_servers {
                validate_stored_server_id(key, &server.id)?;
                validate_stored_server_url(key, &server.id, &server.url)?;
                if !seen_server_ids.insert(server.id.as_str())
                    || !seen_server_norms.insert(server_name(&server.id))
                {
                    return Err(PluginError::Integrity(
                        key.clone(),
                        format!(
                            "duplicate MCP server ownership for `{}` in index",
                            server.id
                        ),
                    ));
                }
            }
        }
        if seen_server_ids.len() > MAX_CONFIGURED_TOOLSETS {
            return Err(PluginError::Integrity(
                INDEX_FILE.into(),
                format!("index exceeds maximum of {MAX_CONFIGURED_TOOLSETS} configured toolsets"),
            ));
        }

        if let Some(pending) = &self.pending_install {
            if validate_plugin_name(&pending.plugin).is_err() {
                return Err(PluginError::Integrity(
                    pending.plugin.clone(),
                    "pending install contains invalid plugin name".into(),
                ));
            }
            if pending.generation == 0 {
                return Err(PluginError::Integrity(
                    pending.plugin.clone(),
                    "pending install generation must be >= 1".into(),
                ));
            }
            for server in &pending.servers {
                validate_stored_server_id(&pending.plugin, &server.id)?;
                if let Some(url) = &server.previous_url {
                    validate_stored_server_url(&pending.plugin, &server.id, url)?;
                }
            }
        }
        if let Some(name) = &self.pending_remove_plugin
            && validate_plugin_name(name).is_err()
        {
            return Err(PluginError::Integrity(
                name.clone(),
                "pending plugin removal contains invalid plugin name".into(),
            ));
        }
        for id in &self.pending_remove_servers {
            validate_stored_server_id(INDEX_FILE, id)?;
        }

        Ok(())
    }

    pub(super) fn write(
        &self,
        directory: &Directory,
        seen: Option<FileVersion>,
    ) -> Result<FileVersion, PluginError> {
        let bytes = serde_json::to_vec(self)
            .map_err(|error| PluginError::Storage(INDEX_FILE.into(), io::Error::other(error)))?;
        directory
            .replace_file(Path::new(INDEX_FILE), &bytes, seen)
            .map_err(|error| match error {
                ReplaceError::Io(error) => PluginError::Storage(INDEX_FILE.into(), error),
                ReplaceError::Changed => {
                    PluginError::Storage(INDEX_FILE.into(), io::Error::other(error))
                }
            })?;
        directory
            .sync()
            .map_err(|error| PluginError::Storage(INDEX_FILE.into(), error))?;
        let file = directory
            .open_file(Path::new(INDEX_FILE))
            .map_err(|error| PluginError::Storage(INDEX_FILE.into(), error))?;
        FileVersion::of(&file).map_err(|error| PluginError::Storage(INDEX_FILE.into(), error))
    }
}

fn validate_stored_server_id(owner: &str, id: &str) -> Result<(), PluginError> {
    if ToolsetId::new(id).is_err() || validate_mcp_server_name(id).is_err() {
        return Err(PluginError::Integrity(
            owner.to_owned(),
            format!("stored MCP server id `{id}` is invalid"),
        ));
    }
    Ok(())
}

fn validate_stored_server_url(owner: &str, id: &str, url: &str) -> Result<(), PluginError> {
    let spec = RemoteSpec {
        name: id.to_owned(),
        url: url.to_owned(),
        auth: RemoteAuth::None,
        headers: BTreeMap::new(),
    };
    validate_remote_spec(&spec).map_err(|_| {
        PluginError::Integrity(
            owner.to_owned(),
            format!("stored MCP server `{id}` URL is invalid"),
        )
    })?;
    Ok(())
}

pub(super) fn plugin_dir(plugins_root: &Path, plugin_name: &str) -> PathBuf {
    plugins_root.join(INSTALLED_DIR).join(plugin_name)
}

pub(super) fn generation_path(plugins_root: &Path, plugin_name: &str, generation: u64) -> PathBuf {
    plugin_dir(plugins_root, plugin_name).join(generation.to_string())
}

pub(super) fn skill_path(
    plugins_root: &Path,
    plugin_name: &str,
    generation: u64,
    skill_id: &str,
) -> PathBuf {
    generation_path(plugins_root, plugin_name, generation)
        .join("skills")
        .join(skill_id)
}

/// Removes leftover staging entries and unreferenced plugin generation entries after a crash or
/// interrupted upgrade/removal, handling stray files and symlinks as well as directories.
pub(super) fn sweep_orphans(plugins_root: &Path, index: &PluginIndex) {
    let staging_path = plugins_root.join(STAGING_DIR);
    if let Ok(entries) = fs::read_dir(&staging_path) {
        for entry in entries.flatten() {
            remove_stray(&entry.path());
        }
    }

    let installed_path = plugins_root.join(INSTALLED_DIR);
    let Ok(plugin_dirs) = fs::read_dir(&installed_path) else {
        return;
    };
    for entry in plugin_dirs.flatten() {
        let plugin_path = entry.path();
        let Ok(name) = entry.file_name().into_string() else {
            remove_stray(&plugin_path);
            continue;
        };
        let Some(stored) = index.plugins.get(&name) else {
            remove_stray(&plugin_path);
            continue;
        };
        let Ok(meta) = fs::symlink_metadata(&plugin_path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_dir() {
            remove_stray(&plugin_path);
            continue;
        }
        let active_gen = stored.generation.to_string();
        if let Ok(gens) = fs::read_dir(&plugin_path) {
            for gen_entry in gens.flatten() {
                if gen_entry.file_name().to_str() != Some(active_gen.as_str()) {
                    remove_stray(&gen_entry.path());
                }
            }
        }
    }
}

fn remove_stray(path: &Path) {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return;
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        if fs::remove_file(path).is_err() {
            let _ = fs::remove_dir_all(path);
        }
    } else {
        let _ = fs::remove_dir_all(path);
    }
}

pub(super) fn random_stage_name() -> Result<String, PluginError> {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).map_err(|_| PluginError::Random)?;
    Ok(format!("s-{:016x}", u64::from_be_bytes(bytes)))
}
