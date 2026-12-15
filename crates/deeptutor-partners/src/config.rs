//! Partner configuration (`data/partners/<id>/config.yaml`), soul library
//! (`data/partners/_souls.yaml`), and `SOUL.md` workspace persistence matching
//! `deeptutor/services/partners/manager.py`.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use deeptutor_config::RuntimePaths;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::PartnerError;

pub const MCP_TOOLS_UNRESTRICTED: &str = "*";
const RESERVED_PARTNER_IDS: &[&str] = &["workspace", "media", "sessions", "_souls"];
const LEGACY_GLOBAL_DELIVERY_KEYS: &[&str] = &[
    "send_progress",
    "send_tool_hints",
    "sendProgress",
    "sendToolHints",
];
const SECRET_FIELD_HINTS: &[&str] = &[
    "token",
    "secret",
    "password",
    "api_key",
    "apikey",
    "encrypt_key",
];
pub const SECRET_MASK: &str = "***";

pub const DEFAULT_SOUL_MD: &str = "# Soul\n\nYou are a helpful, patient DeepTutor study partner.\n\n## Style\n- Explain concepts clearly with step-by-step intuition.\n- Ask targeted check-in questions when the learner gets stuck.\n";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SoulTemplate {
    pub id: String,
    pub name: String,
    pub content: String,
}

pub fn default_soul_templates() -> Vec<SoulTemplate> {
    vec![
        SoulTemplate {
            id: "socratic-tutor".to_string(),
            name: "Socratic Tutor".to_string(),
            content: "# Socratic Tutor\n\nGuide the learner toward insights through thoughtful questions before giving full answers.\n".to_string(),
        },
        SoulTemplate {
            id: "research-companion".to_string(),
            name: "Research Companion".to_string(),
            content: "# Research Companion\n\nHelp synthesize papers, verify derivations, and track open hypotheses rigorously.\n".to_string(),
        },
        SoulTemplate {
            id: "exam-coach".to_string(),
            name: "Exam Coach".to_string(),
            content: "# Exam Coach\n\nDrill core concepts, highlight common pitfalls, and review mistakes systematically.\n".to_string(),
        },
    ]
}

pub fn is_secret_field(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    SECRET_FIELD_HINTS.iter().any(|h| lower.contains(h))
}

/// Deep-copy a JSON channel config object replacing every non-empty secret string with `"***"`.
pub fn mask_channel_secrets(value: &Value) -> Value {
    fn walk(v: &Value, key_hint: Option<&str>) -> Value {
        match v {
            Value::Object(map) => {
                let mut out = Map::new();
                for (k, val) in map {
                    out.insert(k.clone(), walk(val, Some(k.as_str())));
                }
                Value::Object(out)
            }
            Value::Array(arr) => Value::Array(arr.iter().map(|i| walk(i, key_hint)).collect()),
            Value::String(s) if !s.is_empty() && key_hint.is_some_and(is_secret_field) => {
                Value::String(SECRET_MASK.to_string())
            }
            other => other.clone(),
        }
    }
    walk(value, None)
}

/// Restore `"***"` placeholders in an incoming channel config patch from previously stored secrets.
pub fn restore_channel_secrets(existing: &Value, incoming: &Value) -> Value {
    match (existing, incoming) {
        (Value::Object(ex_map), Value::Object(in_map)) => {
            let mut out = Map::new();
            for (k, in_val) in in_map {
                let next = match ex_map.get(k) {
                    Some(ex_val) => {
                        if is_secret_field(k)
                            && in_val.as_str() == Some(SECRET_MASK)
                            && ex_val.is_string()
                        {
                            ex_val.clone()
                        } else {
                            restore_channel_secrets(ex_val, in_val)
                        }
                    }
                    None => in_val.clone(),
                };
                out.insert(k.clone(), next);
            }
            Value::Object(out)
        }
        _ => incoming.clone(),
    }
}

pub fn strip_legacy_global_delivery(channels: &Map<String, Value>) -> Map<String, Value> {
    let mut out = Map::new();
    for (k, v) in channels {
        if !LEGACY_GLOBAL_DELIVERY_KEYS.contains(&k.as_str()) {
            out.insert(k.clone(), v.clone());
        }
    }
    out
}

fn slugify_with_fallback(raw: &str, fallback_prefix: &str) -> String {
    let trimmed = raw.trim();
    let mut slug = String::new();
    let mut prev_hyphen = false;
    for ch in trimmed.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            prev_hyphen = false;
        } else if (ch == '-' || ch == '_' || ch.is_whitespace()) && !slug.is_empty() && !prev_hyphen
        {
            slug.push('-');
            prev_hyphen = true;
        }
    }
    let slug = slug.trim_matches('-').to_string();
    if slug.is_empty() || RESERVED_PARTNER_IDS.contains(&slug.as_str()) {
        let digest = Sha256::digest(trimmed.as_bytes());
        let mut short_hex = String::with_capacity(8);
        for b in &digest[..4] {
            short_hex.push_str(&format!("{b:02x}"));
        }
        return format!("{fallback_prefix}-{short_hex}");
    }
    slug.chars().take(64).collect()
}

pub fn slugify_partner_id(name: &str) -> String {
    slugify_with_fallback(name, "partner")
}

pub fn slugify_soul_id(name: &str) -> String {
    slugify_with_fallback(name, "soul")
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PartnerConfig {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub owner_id: String,
    #[serde(default)]
    pub workspace_id: String,
    #[serde(default)]
    pub channels: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub llm_selection: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backup_llm_selection: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default)]
    pub language: String,
    #[serde(default)]
    pub emoji: String,
    #[serde(default)]
    pub color: String,
    #[serde(default)]
    pub avatar: String,
    #[serde(default)]
    pub soul_origin: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled_tools: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub builtin_tools: Option<Vec<String>>,
    /// `None` means unrestricted (serialized as `["*"]` on disk); `Some(vec)` is an explicit whitelist (`[]` = deny all).
    #[serde(default)]
    pub mcp_tools: Option<Vec<String>>,
    #[serde(default)]
    pub auto_start: bool,
}

impl PartnerConfig {
    /// Convert to Python-compatible `GET /api/partners` summary item (channels keys-only).
    pub fn to_list_item(&self, partner_id: &str, can_manage: bool) -> Value {
        let mut channel_keys: Vec<String> = self.channels.keys().cloned().collect();
        channel_keys.sort();
        json!({
            "partner_id": partner_id,
            "name": if self.name.is_empty() { partner_id } else { self.name.as_str() },
            "description": self.description,
            "owner_id": self.owner_id,
            "workspace_id": self.workspace_id,
            "channels": channel_keys,
            "llm_selection": self.llm_selection,
            "backup_llm_selection": self.backup_llm_selection,
            "model": self.model,
            "language": self.language,
            "emoji": self.emoji,
            "color": self.color,
            "avatar": self.avatar,
            "soul_origin": self.soul_origin,
            "enabled_tools": self.enabled_tools,
            "builtin_tools": self.builtin_tools,
            "mcp_tools": self.mcp_tools,
            "running": false,
            "started_at": Value::Null,
            "can_manage": can_manage,
        })
    }

    /// Convert to Python-compatible `GET /api/partners/{partner_id}` detail item (masked channel config).
    pub fn to_detail_item(&self, partner_id: &str, can_manage: bool) -> Value {
        let masked_channels = mask_channel_secrets(&Value::Object(self.channels.clone()));
        json!({
            "partner_id": partner_id,
            "name": if self.name.is_empty() { partner_id } else { self.name.as_str() },
            "description": self.description,
            "owner_id": self.owner_id,
            "workspace_id": self.workspace_id,
            "channels": masked_channels,
            "llm_selection": self.llm_selection,
            "backup_llm_selection": self.backup_llm_selection,
            "model": self.model,
            "language": self.language,
            "emoji": self.emoji,
            "color": self.color,
            "avatar": self.avatar,
            "soul_origin": self.soul_origin,
            "enabled_tools": self.enabled_tools,
            "builtin_tools": self.builtin_tools,
            "mcp_tools": self.mcp_tools,
            "running": false,
            "started_at": Value::Null,
            "auto_start": self.auto_start,
            "can_manage": can_manage,
        })
    }
}

#[derive(Debug, Clone)]
pub struct PartnerStore {
    root: PathBuf,
}

impl PartnerStore {
    pub fn new(paths: &RuntimePaths) -> Self {
        Self {
            root: paths.partners_dir(),
        }
    }

    pub fn from_root(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn validate_id(id: &str) -> Result<(), PartnerError> {
        let trimmed = id.trim();
        if trimmed.is_empty()
            || trimmed.contains('/')
            || trimmed.contains('\\')
            || trimmed.contains("..")
            || RESERVED_PARTNER_IDS.contains(&trimmed)
        {
            return Err(PartnerError::InvalidInput(format!(
                "Invalid partner id: {id}"
            )));
        }
        Ok(())
    }

    pub fn partner_dir(&self, partner_id: &str) -> Result<PathBuf, PartnerError> {
        Self::validate_id(partner_id)?;
        Ok(self.root.join(partner_id))
    }

    pub fn partner_exists(&self, partner_id: &str) -> bool {
        self.partner_dir(partner_id)
            .map(|d| d.join("config.yaml").is_file())
            .unwrap_or(false)
    }

    pub fn list_partner_ids(&self) -> Vec<String> {
        let Ok(rd) = fs::read_dir(&self.root) else {
            return Vec::new();
        };
        let mut ids = Vec::new();
        for entry in rd.flatten() {
            let p = entry.path();
            if p.is_dir() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if !RESERVED_PARTNER_IDS.contains(&name.as_str())
                    && !name.starts_with('.')
                    && p.join("config.yaml").is_file()
                {
                    ids.push(name);
                }
            }
        }
        ids.sort();
        ids
    }

    pub fn load_config(&self, partner_id: &str) -> Result<Option<PartnerConfig>, PartnerError> {
        let dir = self.partner_dir(partner_id)?;
        let cfg_path = dir.join("config.yaml");
        if !cfg_path.is_file() {
            return Ok(None);
        }
        let raw = fs::read_to_string(&cfg_path)?;
        let yaml_val: Value = serde_yaml::from_str(&raw)?;
        let Some(obj) = yaml_val.as_object() else {
            return Ok(None);
        };

        let channels = obj
            .get("channels")
            .and_then(Value::as_object)
            .map(strip_legacy_global_delivery)
            .unwrap_or_default();

        // Exact Python `_mcp_tools_setting` polarity: absent/null => Some(vec![]), `["*"]` => None
        let mcp_tools = match obj.get("mcp_tools") {
            None | Some(Value::Null) => Some(Vec::new()),
            Some(Value::Array(arr)) => {
                let names: Vec<String> = arr
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect();
                if names.iter().any(|s| s == MCP_TOOLS_UNRESTRICTED) {
                    None
                } else {
                    Some(names)
                }
            }
            _ => Some(Vec::new()),
        };

        Ok(Some(PartnerConfig {
            name: obj
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or(partner_id)
                .to_string(),
            description: obj
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            owner_id: obj
                .get("owner_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            workspace_id: obj
                .get("workspace_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            channels,
            llm_selection: obj
                .get("llm_selection")
                .and_then(|v| serde_json::from_value(v.clone()).ok()),
            backup_llm_selection: obj
                .get("backup_llm_selection")
                .and_then(|v| serde_json::from_value(v.clone()).ok()),
            model: obj.get("model").and_then(Value::as_str).map(str::to_string),
            language: obj
                .get("language")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            emoji: obj
                .get("emoji")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            color: obj
                .get("color")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            avatar: obj
                .get("avatar")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            soul_origin: obj
                .get("soul_origin")
                .and_then(|v| serde_json::from_value(v.clone()).ok())
                .unwrap_or_default(),
            enabled_tools: obj
                .get("enabled_tools")
                .and_then(|v| serde_json::from_value(v.clone()).ok()),
            builtin_tools: obj
                .get("builtin_tools")
                .and_then(|v| serde_json::from_value(v.clone()).ok()),
            mcp_tools,
            auto_start: obj
                .get("auto_start")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        }))
    }

    pub fn save_config(
        &self,
        partner_id: &str,
        config: &PartnerConfig,
    ) -> Result<(), PartnerError> {
        let dir = self.partner_dir(partner_id)?;
        fs::create_dir_all(dir.join("workspace"))?;
        let cfg_path = dir.join("config.yaml");

        let mut map = Map::new();
        map.insert("name".into(), Value::String(config.name.clone()));
        map.insert(
            "description".into(),
            Value::String(config.description.clone()),
        );
        map.insert("owner_id".into(), Value::String(config.owner_id.clone()));
        map.insert(
            "workspace_id".into(),
            Value::String(config.workspace_id.clone()),
        );
        map.insert(
            "channels".into(),
            Value::Object(strip_legacy_global_delivery(&config.channels)),
        );
        map.insert("language".into(), Value::String(config.language.clone()));
        map.insert("emoji".into(), Value::String(config.emoji.clone()));
        map.insert("color".into(), Value::String(config.color.clone()));
        map.insert("avatar".into(), Value::String(config.avatar.clone()));
        map.insert(
            "soul_origin".into(),
            serde_json::to_value(&config.soul_origin).unwrap_or_else(|_| json!({})),
        );
        map.insert("auto_start".into(), Value::Bool(config.auto_start));

        if let Some(ref sel) = config.llm_selection {
            map.insert(
                "llm_selection".into(),
                serde_json::to_value(sel).unwrap_or_else(|_| json!({})),
            );
        }
        if let Some(ref sel) = config.backup_llm_selection {
            map.insert(
                "backup_llm_selection".into(),
                serde_json::to_value(sel).unwrap_or_else(|_| json!({})),
            );
        }
        if let Some(ref model) = config.model {
            map.insert("model".into(), Value::String(model.clone()));
        }
        if let Some(ref tools) = config.enabled_tools {
            map.insert(
                "enabled_tools".into(),
                serde_json::to_value(tools).unwrap_or_else(|_| json!([])),
            );
        }
        if let Some(ref tools) = config.builtin_tools {
            map.insert(
                "builtin_tools".into(),
                serde_json::to_value(tools).unwrap_or_else(|_| json!([])),
            );
        }
        let mcp_disk = match &config.mcp_tools {
            None => vec![MCP_TOOLS_UNRESTRICTED.to_string()],
            Some(list) => list.clone(),
        };
        map.insert(
            "mcp_tools".into(),
            serde_json::to_value(mcp_disk).unwrap_or_else(|_| json!([])),
        );

        let serialized = serde_yaml::to_string(&Value::Object(map))?;
        atomic_write(&cfg_path, &serialized)?;
        Ok(())
    }

    pub fn delete_partner(&self, partner_id: &str) -> Result<bool, PartnerError> {
        let dir = self.partner_dir(partner_id)?;
        if !dir.exists() {
            return Ok(false);
        }
        fs::remove_dir_all(&dir)?;
        Ok(true)
    }

    pub fn read_soul_md(&self, partner_id: &str) -> Result<String, PartnerError> {
        let dir = self.partner_dir(partner_id)?;
        let path = dir.join("workspace").join("SOUL.md");
        if path.is_file() {
            Ok(fs::read_to_string(path)?)
        } else {
            Ok(DEFAULT_SOUL_MD.to_string())
        }
    }

    pub fn write_soul_md(&self, partner_id: &str, content: &str) -> Result<(), PartnerError> {
        let dir = self.partner_dir(partner_id)?;
        let ws = dir.join("workspace");
        fs::create_dir_all(&ws)?;
        atomic_write(&ws.join("SOUL.md"), content)?;
        Ok(())
    }

    // ── Soul template library (`data/partners/_souls.yaml`) ──────────────

    fn souls_file(&self) -> PathBuf {
        self.root.join("_souls.yaml")
    }

    pub fn list_souls(&self) -> Result<Vec<SoulTemplate>, PartnerError> {
        let path = self.souls_file();
        if !path.is_file() {
            let defaults = default_soul_templates();
            self.save_souls(&defaults)?;
            return Ok(defaults);
        }
        let raw = fs::read_to_string(&path)?;
        let parsed: Vec<SoulTemplate> = serde_yaml::from_str(&raw).unwrap_or_default();
        Ok(parsed)
    }

    fn save_souls(&self, souls: &[SoulTemplate]) -> Result<(), PartnerError> {
        fs::create_dir_all(&self.root)?;
        let serialized = serde_yaml::to_string(souls)?;
        atomic_write(&self.souls_file(), &serialized)?;
        Ok(())
    }

    pub fn get_soul(&self, soul_id: &str) -> Result<Option<SoulTemplate>, PartnerError> {
        Ok(self.list_souls()?.into_iter().find(|s| s.id == soul_id))
    }

    pub fn create_soul(
        &self,
        soul_id: &str,
        name: &str,
        content: &str,
    ) -> Result<SoulTemplate, PartnerError> {
        let mut souls = self.list_souls()?;
        if souls.iter().any(|s| s.id == soul_id) {
            return Err(PartnerError::AlreadyExists(soul_id.to_string()));
        }
        let entry = SoulTemplate {
            id: soul_id.to_string(),
            name: name.to_string(),
            content: content.to_string(),
        };
        souls.push(entry.clone());
        self.save_souls(&souls)?;
        Ok(entry)
    }

    pub fn update_soul(
        &self,
        soul_id: &str,
        name: Option<&str>,
        content: Option<&str>,
    ) -> Result<Option<SoulTemplate>, PartnerError> {
        let mut souls = self.list_souls()?;
        let mut updated = None;
        for s in &mut souls {
            if s.id == soul_id {
                if let Some(n) = name {
                    s.name = n.to_string();
                }
                if let Some(c) = content {
                    s.content = c.to_string();
                }
                updated = Some(s.clone());
                break;
            }
        }
        if updated.is_some() {
            self.save_souls(&souls)?;
        }
        Ok(updated)
    }

    pub fn delete_soul(&self, soul_id: &str) -> Result<bool, PartnerError> {
        let mut souls = self.list_souls()?;
        let before = souls.len();
        souls.retain(|s| s.id != soul_id);
        if souls.len() == before {
            return Ok(false);
        }
        self.save_souls(&souls)?;
        Ok(true)
    }
}

fn atomic_write(path: &Path, content: &str) -> Result<(), std::io::Error> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!("tmp.{}", uuid::Uuid::new_v4().simple()));
    fs::write(&tmp, content)?;
    if let Err(err) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_partner_yaml_secrets_mcp_polarity_and_souls() {
        let tmp = tempfile::tempdir().unwrap();
        let store = PartnerStore::from_root(tmp.path());

        assert_eq!(slugify_partner_id("My Study Bot!"), "my-study-bot");
        assert!(slugify_partner_id("数学助教").starts_with("partner-"));

        let mut channels = Map::new();
        channels.insert(
            "telegram".to_string(),
            json!({"enabled": true, "token": "123456:ABC-REAL-TOKEN", "allow_from": ["*"]}),
        );
        channels.insert("send_progress".to_string(), json!(true));

        let cfg = PartnerConfig {
            name: "Calculus Bot".to_string(),
            description: "Telegram study buddy".to_string(),
            owner_id: "local-admin".to_string(),
            channels,
            mcp_tools: None, // unrestricted -> serialized as ["*"]
            auto_start: true,
            ..Default::default()
        };
        store.save_config("calc-bot", &cfg).unwrap();
        store
            .write_soul_md("calc-bot", "# Calculus Soul\nBe rigorous.")
            .unwrap();

        let loaded = store.load_config("calc-bot").unwrap().unwrap();
        assert_eq!(loaded.name, "Calculus Bot");
        assert_eq!(loaded.mcp_tools, None);
        assert!(!loaded.channels.contains_key("send_progress"));
        assert_eq!(
            loaded.channels["telegram"]["token"],
            "123456:ABC-REAL-TOKEN"
        );

        let detail = loaded.to_detail_item("calc-bot", true);
        assert_eq!(detail["channels"]["telegram"]["token"], "***");

        // Secret restoration on edit
        let restored = restore_channel_secrets(
            &Value::Object(loaded.channels.clone()),
            &json!({"telegram": {"enabled": false, "token": "***"}}),
        );
        assert_eq!(restored["telegram"]["token"], "123456:ABC-REAL-TOKEN");
        assert_eq!(restored["telegram"]["enabled"], false);

        // Souls CRUD
        let initial = store.list_souls().unwrap();
        assert!(!initial.is_empty());
        let created = store
            .create_soul("custom-mentor", "Custom Mentor", "# Mentor")
            .unwrap();
        assert_eq!(created.id, "custom-mentor");
        assert!(store.delete_soul("custom-mentor").unwrap());
    }
}
