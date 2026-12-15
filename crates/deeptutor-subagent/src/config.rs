//! Subagent settings (`data/user/settings/subagent.json`) matching
//! `deeptutor/services/subagent/config.py`.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use deeptutor_config::RuntimePaths;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::SubagentError;

pub const DEFAULT_CONSULT_BUDGET: u32 = 5;
pub const CONSULT_BUDGET_MIN: u32 = 1;
pub const CONSULT_BUDGET_MAX: u32 = 12;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct BackendConfig {
    pub enabled: bool,
    pub model: String,
    pub effort: String,
    pub system_prompt: String,
    pub permission_mode: String,
    pub sandbox: String,
    pub approval: String,
    pub network_access: bool,
    pub ephemeral: bool,
    pub auto_approve: bool,
    pub thinking: bool,
    pub forward_images: bool,
    pub extra_args: Vec<String>,
    pub base_url: String,
    pub api_key_env: String,
    pub profile: String,
    pub idle_timeout_seconds: u32,
}

impl Default for BackendConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            model: String::new(),
            effort: String::new(),
            system_prompt: String::new(),
            permission_mode: "bypassPermissions".to_string(),
            sandbox: "workspace-write".to_string(),
            approval: "never".to_string(),
            network_access: false,
            ephemeral: false,
            auto_approve: true,
            thinking: true,
            forward_images: false,
            extra_args: Vec::new(),
            base_url: String::new(),
            api_key_env: "DEEPTUTOR_HERMES_REMOTE_API_KEY".to_string(),
            profile: String::new(),
            idle_timeout_seconds: 600,
        }
    }
}

pub fn default_backend_config(kind: &str) -> BackendConfig {
    let mut cfg = BackendConfig::default();
    if kind == "grok" {
        cfg.permission_mode = "dontAsk".to_string();
    }
    cfg
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct SubagentSettings {
    pub consult_budget: u32,
    pub backends: BTreeMap<String, BackendConfig>,
}

impl Default for SubagentSettings {
    fn default() -> Self {
        Self {
            consult_budget: DEFAULT_CONSULT_BUDGET,
            backends: BTreeMap::new(),
        }
    }
}

impl SubagentSettings {
    pub fn normalized(mut self) -> Self {
        self.consult_budget = self
            .consult_budget
            .clamp(CONSULT_BUDGET_MIN, CONSULT_BUDGET_MAX);
        for cfg in self.backends.values_mut() {
            cfg.idle_timeout_seconds = cfg.idle_timeout_seconds.clamp(10, 3600);
        }
        self
    }

    pub fn backend(&self, kind: &str) -> BackendConfig {
        self.backends
            .get(kind)
            .cloned()
            .unwrap_or_else(|| default_backend_config(kind))
    }
}

pub fn subagent_settings_path(paths: &RuntimePaths) -> PathBuf {
    paths.settings_dir().join("subagent.json")
}

pub fn load_subagent_settings(paths: &RuntimePaths) -> SubagentSettings {
    let file = subagent_settings_path(paths);
    if !file.is_file() {
        return SubagentSettings::default();
    }
    let Ok(raw) = fs::read_to_string(&file) else {
        return SubagentSettings::default();
    };
    serde_json::from_str::<SubagentSettings>(&raw)
        .unwrap_or_default()
        .normalized()
}

pub fn save_subagent_settings(
    paths: &RuntimePaths,
    settings: &SubagentSettings,
) -> Result<SubagentSettings, SubagentError> {
    let normalized = settings.clone().normalized();
    let file = subagent_settings_path(paths);
    if let Some(parent) = file.parent() {
        fs::create_dir_all(parent)?;
    }
    let body = serde_json::to_string_pretty(&normalized).unwrap_or_else(|_| "{}".to_string());
    let tmp = file.with_extension(format!("json.tmp.{}", uuid::Uuid::new_v4().simple()));
    fs::write(&tmp, body)?;
    fs::rename(&tmp, &file)?;
    Ok(normalized)
}

/// Merge a partial update (`{ consult_budget?, backends?: { kind: { field: val } } }`)
/// without clobbering unrelated backends or unsent fields (exact parity with `subagents.py:293`).
pub fn merge_subagent_settings(
    current: &SubagentSettings,
    consult_budget: Option<u32>,
    backends_patch: Option<&Map<String, Value>>,
) -> SubagentSettings {
    let mut merged = serde_json::to_value(current).unwrap_or_else(|_| json!({}));
    if let Some(budget) = consult_budget {
        merged["consult_budget"] = json!(budget);
    }
    if let Some(patch_map) = backends_patch {
        let backends_val = merged
            .as_object_mut()
            .unwrap()
            .entry("backends".to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(cur_backends) = backends_val.as_object_mut() {
            for (kind, cfg_patch) in patch_map {
                let mut base = cur_backends.get(kind).cloned().unwrap_or_else(|| {
                    serde_json::to_value(default_backend_config(kind)).unwrap_or_else(|_| json!({}))
                });
                if let (Some(base_obj), Some(patch_obj)) =
                    (base.as_object_mut(), cfg_patch.as_object())
                {
                    for (k, v) in patch_obj {
                        base_obj.insert(k.clone(), v.clone());
                    }
                }
                cur_backends.insert(kind.clone(), base);
            }
        }
    }
    serde_json::from_value::<SubagentSettings>(merged)
        .unwrap_or_else(|_| current.clone())
        .normalized()
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn merges_and_persists_subagent_settings_without_clobbering_fields() {
        let dir = tempdir().unwrap();
        let paths = RuntimePaths::with_home(dir.path());
        let initial = load_subagent_settings(&paths);
        assert_eq!(initial.consult_budget, 5);

        let mut p1 = Map::new();
        p1.insert(
            "grok".to_string(),
            json!({"model": "grok-4", "effort": "high"}),
        );
        let s1 = merge_subagent_settings(&initial, Some(9), Some(&p1));
        save_subagent_settings(&paths, &s1).unwrap();

        let mut p2 = Map::new();
        p2.insert("grok".to_string(), json!({"thinking": false}));
        let s2 = merge_subagent_settings(&load_subagent_settings(&paths), Some(99), Some(&p2));
        let saved = save_subagent_settings(&paths, &s2).unwrap();

        assert_eq!(saved.consult_budget, CONSULT_BUDGET_MAX);
        let grok = saved.backend("grok");
        assert_eq!(grok.model, "grok-4");
        assert_eq!(grok.permission_mode, "dontAsk");
        assert!(!grok.thinking);
    }
}
