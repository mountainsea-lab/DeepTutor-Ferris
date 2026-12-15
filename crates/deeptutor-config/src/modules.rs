//! Module manifest catalog matching `deeptutor/modules/catalog.py`.
//!
//! Reads `deeptutor/modules/manifests/*.json` and `<data_root>/system/modules.json`
//! to produce the exact `/api/modules` payload expected by `web/`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::home::RuntimePaths;

#[derive(Debug, Error)]
pub enum CatalogError {
    #[error("I/O error reading module manifests: {0}")]
    Io(#[from] std::io::Error),
    #[error("Invalid JSON in {file}: {source}")]
    Json {
        file: String,
        #[source]
        source: serde_json::Error,
    },
    #[error("Invalid module manifest: {0}")]
    InvalidManifest(String),
}

#[derive(Debug, Clone, Deserialize)]
pub struct ModuleManifest {
    pub schema_version: u32,
    pub id: String,
    pub distribution: String,
    #[serde(default)]
    pub requires: Vec<String>,
    #[serde(default)]
    pub optional: Vec<String>,
    #[serde(default)]
    pub paths: Vec<String>,
    #[serde(default)]
    pub capabilities: BTreeMap<String, Value>,
    #[serde(default)]
    pub loops: BTreeMap<String, Value>,
    #[serde(default)]
    pub tools: BTreeMap<String, Value>,
    #[serde(default)]
    pub navigation: Vec<String>,
    #[serde(default)]
    pub requirements: Vec<String>,
    #[serde(default)]
    pub executables: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct ModuleSelectionFile {
    schema_version: u32,
    enabled: HashMap<String, bool>,
}

/// Exact JSON schema returned inside `{"modules": [...]}` by `GET /api/modules`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ModuleStatus {
    pub id: String,
    pub distribution: String,
    pub installed: bool,
    pub enabled: bool,
    pub ready: Option<bool>,
    pub issues: Vec<String>,
    pub requires: Vec<String>,
    pub navigation: Vec<String>,
    pub capabilities: Vec<String>,
    pub source: bool,
}

#[derive(Debug, Clone)]
pub struct ModuleCatalog {
    manifests: BTreeMap<String, ModuleManifest>,
    source_checkout: bool,
    bundled: bool,
}

const EMBEDDED_MANIFESTS: &[(&str, &str)] = &[
    (
        "audio-overview.json",
        include_str!("../manifests/audio-overview.json"),
    ),
    ("books.json", include_str!("../manifests/books.json")),
    ("calendar.json", include_str!("../manifests/calendar.json")),
    (
        "co-writer.json",
        include_str!("../manifests/co-writer.json"),
    ),
    ("core.json", include_str!("../manifests/core.json")),
    (
        "knowledge.json",
        include_str!("../manifests/knowledge.json"),
    ),
    ("mastery.json", include_str!("../manifests/mastery.json")),
    ("memory.json", include_str!("../manifests/memory.json")),
    ("notebook.json", include_str!("../manifests/notebook.json")),
    (
        "parser-docling.json",
        include_str!("../manifests/parser-docling.json"),
    ),
    (
        "parser-liteparse.json",
        include_str!("../manifests/parser-liteparse.json"),
    ),
    (
        "parser-markitdown.json",
        include_str!("../manifests/parser-markitdown.json"),
    ),
    (
        "parser-pymupdf4llm.json",
        include_str!("../manifests/parser-pymupdf4llm.json"),
    ),
    ("parsing.json", include_str!("../manifests/parsing.json")),
    ("partners.json", include_str!("../manifests/partners.json")),
    (
        "providers.json",
        include_str!("../manifests/providers.json"),
    ),
    (
        "questions.json",
        include_str!("../manifests/questions.json"),
    ),
    ("reading.json", include_str!("../manifests/reading.json")),
    (
        "renderer-manim.json",
        include_str!("../manifests/renderer-manim.json"),
    ),
    ("research.json", include_str!("../manifests/research.json")),
    ("server.json", include_str!("../manifests/server.json")),
    ("solve.json", include_str!("../manifests/solve.json")),
    (
        "video-lesson.json",
        include_str!("../manifests/video-lesson.json"),
    ),
    (
        "visualize.json",
        include_str!("../manifests/visualize.json"),
    ),
    ("web.json", include_str!("../manifests/web.json")),
];

impl ModuleCatalog {
    pub fn load(paths: &RuntimePaths) -> Result<Self, CatalogError> {
        let dir = paths.module_manifests_dir();
        if dir.is_dir() {
            Self::load_from_dir(&dir, paths.is_source_checkout())
        } else {
            Self::load_embedded(false)
        }
    }

    /// Load the 25 compile-time embedded module manifests (used in standalone Rust builds
    /// extracted outside the Python repository tree).
    pub fn load_embedded(source_checkout: bool) -> Result<Self, CatalogError> {
        let mut manifests = BTreeMap::new();
        for (file_name, raw) in EMBEDDED_MANIFESTS {
            let manifest: ModuleManifest =
                serde_json::from_str(raw).map_err(|source| CatalogError::Json {
                    file: (*file_name).to_string(),
                    source,
                })?;
            manifests.insert(manifest.id.clone(), manifest);
        }
        Ok(Self {
            manifests,
            source_checkout,
            bundled: true,
        })
    }

    pub fn all_manifests(&self) -> &BTreeMap<String, ModuleManifest> {
        &self.manifests
    }

    pub fn load_from_dir(dir: &Path, source_checkout: bool) -> Result<Self, CatalogError> {
        let mut manifests = BTreeMap::new();
        let mut entries: Vec<_> = fs::read_dir(dir)?
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("json"))
            .collect();
        entries.sort();

        for path in entries {
            let file_name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default()
                .to_string();
            let stem = path
                .file_stem()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            let raw = fs::read_to_string(&path)?;
            let manifest: ModuleManifest =
                serde_json::from_str(&raw).map_err(|source| CatalogError::Json {
                    file: file_name.clone(),
                    source,
                })?;
            if manifest.schema_version != 1 || manifest.id != stem {
                return Err(CatalogError::InvalidManifest(file_name));
            }
            manifests.insert(manifest.id.clone(), manifest);
        }

        // Validate dependency references and acyclicity (mirroring `catalog.py`).
        for (name, row) in &manifests {
            for dep in row.requires.iter().chain(row.optional.iter()) {
                if dep == name || !manifests.contains_key(dep) {
                    return Err(CatalogError::InvalidManifest(format!(
                        "Invalid module dependency: {name} -> {dep}"
                    )));
                }
            }
        }
        let mut visiting = HashSet::new();
        let mut visited = HashSet::new();
        for name in manifests.keys() {
            validate_acyclic(name, &manifests, &mut visiting, &mut visited)?;
        }

        Ok(Self {
            manifests,
            source_checkout,
            bundled: false,
        })
    }

    pub fn manifests(&self) -> &BTreeMap<String, ModuleManifest> {
        &self.manifests
    }

    pub fn read_selection(&self, state_path: &Path) -> HashMap<String, bool> {
        if !state_path.exists() {
            return HashMap::new();
        }
        let Ok(raw) = fs::read_to_string(state_path) else {
            return HashMap::new();
        };
        let Ok(parsed) = serde_json::from_str::<ModuleSelectionFile>(&raw) else {
            return HashMap::new();
        };
        if parsed.schema_version != 1 {
            return HashMap::new();
        }
        parsed
            .enabled
            .into_iter()
            .filter(|(k, _)| self.manifests.contains_key(k))
            .collect()
    }

    pub fn module_enabled(&self, name: &str, selected: &HashMap<String, bool>) -> bool {
        if name == "core" {
            return true;
        }
        let Some(manifest) = self.manifests.get(name) else {
            return false;
        };
        if !selected.get(name).copied().unwrap_or(true) {
            return false;
        }
        manifest
            .requires
            .iter()
            .all(|dep| self.module_enabled(dep, selected))
    }

    pub fn dependency_order(&self, names: &[String]) -> Vec<String> {
        let mut ordered = Vec::new();
        let mut seen = HashSet::new();
        for name in names {
            self.visit_order(name, &mut seen, &mut ordered);
        }
        ordered
    }

    fn visit_order(&self, name: &str, seen: &mut HashSet<String>, ordered: &mut Vec<String>) {
        if !seen.insert(name.to_string()) {
            return;
        }
        if let Some(manifest) = self.manifests.get(name) {
            for dep in &manifest.requires {
                self.visit_order(dep, seen, ordered);
            }
            ordered.push(name.to_string());
        }
    }

    /// Compute module inventory matching `catalog.module_statuses(probe_manim=...)`.
    pub fn module_statuses(&self, state_path: &Path, probe_manim: bool) -> Vec<ModuleStatus> {
        let selected = self.read_selection(state_path);
        let mut rows: Vec<ModuleStatus> = Vec::with_capacity(self.manifests.len());

        for (name, manifest) in &self.manifests {
            let present = name == "core" || self.source_checkout || self.bundled;
            let enabled = present && self.module_enabled(name, &selected);
            let mut issues = Vec::new();
            let mut runtime_unverified = false;

            for dep in &manifest.requires {
                if !self.module_enabled(dep, &selected) {
                    issues.push(format!("Required module unavailable: {dep}"));
                }
            }

            if present {
                if name == "renderer-manim" {
                    if enabled && !probe_manim {
                        // Mirror `catalog.py`: navigation does not synchronously import Manim.
                        runtime_unverified = true;
                    }
                } else {
                    for exe in &manifest.executables {
                        if !executable_on_path(exe) {
                            issues.push(format!("Missing executable: {exe}"));
                        }
                    }
                }
            }

            let ready = if runtime_unverified && issues.is_empty() {
                None
            } else {
                Some(enabled && issues.is_empty())
            };

            rows.push(ModuleStatus {
                id: name.clone(),
                distribution: manifest.distribution.clone(),
                installed: present,
                enabled,
                ready,
                issues,
                requires: manifest.requires.clone(),
                navigation: manifest.navigation.clone(),
                capabilities: manifest.capabilities.keys().cloned().collect(),
                source: self.source_checkout,
            });
        }

        // Propagate dependency readiness in topological order (matching lines 274-283 of catalog.py).
        let ids: Vec<String> = rows.iter().map(|r| r.id.clone()).collect();
        let order = self.dependency_order(&ids);
        let mut by_id: HashMap<String, ModuleStatus> =
            rows.into_iter().map(|r| (r.id.clone(), r)).collect();

        for name in &order {
            let reqs = by_id
                .get(name)
                .map(|r| r.requires.clone())
                .unwrap_or_default();
            let mut extra_issues = Vec::new();
            let mut force_false = false;
            let mut force_none = false;

            for dep in &reqs {
                if let Some(dep_row) = by_id.get(dep) {
                    if dep_row.enabled && dep_row.ready == Some(false) {
                        extra_issues.push(format!("Required module not ready: {dep}"));
                        force_false = true;
                    } else if dep_row.ready.is_none() {
                        force_none = true;
                    }
                }
            }

            if let Some(row) = by_id.get_mut(name) {
                row.issues.extend(extra_issues);
                if force_false {
                    row.ready = Some(false);
                } else if force_none && row.ready == Some(true) {
                    row.ready = None;
                }
            }
        }

        // Return in deterministic sorted id order (same as `manifests()` iteration order).
        let mut result: Vec<ModuleStatus> = by_id.into_values().collect();
        result.sort_by(|a, b| a.id.cmp(&b.id));
        result
    }
}

fn validate_acyclic(
    name: &str,
    manifests: &BTreeMap<String, ModuleManifest>,
    visiting: &mut HashSet<String>,
    visited: &mut HashSet<String>,
) -> Result<(), CatalogError> {
    if visiting.contains(name) {
        return Err(CatalogError::InvalidManifest(format!(
            "Cyclic module dependency: {name}"
        )));
    }
    if visited.contains(name) {
        return Ok(());
    }
    visiting.insert(name.to_string());
    if let Some(row) = manifests.get(name) {
        for dep in &row.requires {
            validate_acyclic(dep, manifests, visiting, visited)?;
        }
    }
    visiting.remove(name);
    visited.insert(name.to_string());
    Ok(())
}

fn executable_on_path(name: &str) -> bool {
    let Some(path_var) = std::env::var_os("PATH") else {
        return false;
    };
    #[cfg(windows)]
    let exts: Vec<String> = std::env::var("PATHEXT")
        .unwrap_or_else(|_| ".EXE;.CMD;.BAT;.COM".to_string())
        .split(';')
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();

    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(name);
        if candidate.is_file() {
            return true;
        }
        #[cfg(windows)]
        {
            for ext in &exts {
                let with_ext = dir.join(format!("{name}{ext}"));
                if with_ext.is_file() {
                    return true;
                }
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn loads_real_repo_25_manifests_and_computes_statuses() {
        let dir = tempdir().unwrap();
        let paths = RuntimePaths::with_home(dir.path());
        let catalog = ModuleCatalog::load(&paths).unwrap();
        assert_eq!(catalog.manifests().len(), 25);

        let statuses = catalog.module_statuses(&paths.modules_state_file(), false);
        assert_eq!(statuses.len(), 25);

        let core = statuses.iter().find(|m| m.id == "core").unwrap();
        assert!(core.installed);
        assert!(core.enabled);
        assert_eq!(core.ready, Some(true));
        assert_eq!(core.source, paths.is_source_checkout());

        // When running inside the monorepo checkout, verify vendored manifests stay in sync.
        let repo_dir = paths.module_manifests_dir();
        if repo_dir.is_dir() {
            for (file_name, embedded_raw) in EMBEDDED_MANIFESTS {
                let on_disk = fs::read_to_string(repo_dir.join(file_name)).unwrap();
                assert_eq!(
                    embedded_raw.replace("\r\n", "\n"),
                    on_disk.replace("\r\n", "\n"),
                    "vendored manifest drifted from repo: {file_name}"
                );
            }
        }

        let manim = statuses.iter().find(|m| m.id == "renderer-manim").unwrap();
        assert_eq!(manim.ready, None);
    }

    #[test]
    fn disabling_required_module_cascades_to_dependents() {
        let dir = tempdir().unwrap();
        let paths = RuntimePaths::with_home(dir.path());
        let state_file = paths.modules_state_file();
        fs::create_dir_all(state_file.parent().unwrap()).unwrap();
        fs::write(
            &state_file,
            r#"{"schema_version": 1, "enabled": {"knowledge": false}}"#,
        )
        .unwrap();

        let catalog = ModuleCatalog::load(&paths).unwrap();
        let statuses = catalog.module_statuses(&state_file, false);

        let knowledge = statuses.iter().find(|m| m.id == "knowledge").unwrap();
        assert!(!knowledge.enabled);
        assert_eq!(knowledge.ready, Some(false));

        // `audio-overview` requires `knowledge`, so it must cascade to disabled.
        let audio = statuses.iter().find(|m| m.id == "audio-overview").unwrap();
        assert!(!audio.enabled);
        assert!(
            audio
                .issues
                .iter()
                .any(|i| i.contains("Required module unavailable: knowledge"))
        );
    }

    #[test]
    fn loads_embedded_25_manifests_without_python_source_tree() {
        let dir = tempdir().unwrap();
        let catalog = ModuleCatalog::load_embedded(false).unwrap();
        assert_eq!(catalog.all_manifests().len(), 25);
        let statuses = catalog.module_statuses(&dir.path().join("modules.json"), false);
        assert_eq!(statuses.len(), 25);
        assert!(statuses.iter().any(|m| m.id == "core" && !m.source));
        assert!(statuses.iter().any(|m| m.id == "calendar" && m.enabled));
    }
}
