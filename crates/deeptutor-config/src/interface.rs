//! Interface (UI) settings service matching:
//! - `deeptutor/services/settings/interface_settings.py`
//! - `deeptutor/core/interface_languages.py`
//! - `deeptutor/api/routers/settings.py` (`DEFAULT_UI_SETTINGS`, `DisplaySettings`)

use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::home::RuntimePaths;
use crate::settings::{SettingsError, atomic_write_json};

pub const SUPPORTED_THEMES: &[&str] = &["system", "light", "dark", "glass", "snow"];

pub const SUPPORTED_UI_LANGUAGES: &[&str] = &[
    "en", "zh", "zh-tw", "fr", "de", "uk", "pl", "pt", "vi", "ja", "tr", "it", "hu", "ko",
];

pub const SUPPORTED_RESPONSE_LANGUAGES: &[&str] = &[
    "en", "zh", "zh-tw", "ja", "ko", "es", "fr", "de", "ru", "pt", "it", "ar", "pl", "uk", "ms",
    "vi", "tr", "hi", "hu", "fa",
];

pub const USER_TOGGLEABLE_TOOL_NAMES: &[&str] = &[
    "brainstorm",
    "web_search",
    "paper_search",
    "zotero_search",
    "reason",
    "geogebra_analysis",
    "imagegen",
    "videogen",
];

pub const VALID_FONT_SCALES: &[u32] = &[90, 100, 110, 125, 150];
pub const VALID_LINE_SPACINGS: &[&str] = &["compact", "normal", "relaxed"];

pub const CHAT_RESPONSE_TIMEOUT_MIN: u32 = 30;
pub const CHAT_RESPONSE_TIMEOUT_MAX: u32 = 1800;

pub const DEFAULT_SIDEBAR_DESCRIPTION: &str = "✨ Data Intelligence Lab @ HKU";

/// Minimum WebSocket message ceiling matching `runtime_settings.py::_WS_MAX_SIZE_FLOOR`.
pub const WS_MAX_SIZE_FLOOR: u64 = 16 * 1024 * 1024;

/// Exact parity with `runtime_settings.py::compute_ws_max_size`.
pub fn compute_ws_max_size(max_total_bytes: u64) -> u64 {
    let inflated = (max_total_bytes.saturating_mul(4)) / 3;
    WS_MAX_SIZE_FLOOR.max(inflated.saturating_add(8 * 1024 * 1024))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SidebarNavOrder {
    pub start: Vec<String>,
    #[serde(rename = "learnResearch")]
    pub learn_research: Vec<String>,
}

impl Default for SidebarNavOrder {
    fn default() -> Self {
        Self {
            start: vec![
                "/".to_string(),
                "/history".to_string(),
                "/knowledge-bases".to_string(),
                "/notebooks".to_string(),
            ],
            learn_research: vec![
                "/question".to_string(),
                "/solver".to_string(),
                "/research".to_string(),
                "/co_writer".to_string(),
            ],
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DisplaySettings {
    pub content_font_scale: u32,
    pub content_line_spacing: String,
}

impl Default for DisplaySettings {
    fn default() -> Self {
        Self {
            content_font_scale: 100,
            content_line_spacing: "normal".to_string(),
        }
    }
}

pub fn default_ui_settings_object() -> Map<String, Value> {
    let val = json!({
        "theme": "system",
        "language": "en",
        "response_language": "en",
        "content_font_scale": 100,
        "content_line_spacing": "normal",
        "sidebar_description": DEFAULT_SIDEBAR_DESCRIPTION,
        "sidebar_nav_order": SidebarNavOrder::default(),
        "enabled_optional_tools": USER_TOGGLEABLE_TOOL_NAMES,
        "voice_autoplay": false,
        "voice_math_speak": true,
        "chat_response_timeout": 180,
    });
    val.as_object().cloned().unwrap_or_default()
}

/// Resolve `interface.json` path scoped to the caller (`data/user/settings/interface.json`
/// for local/admin, `data/users/<uid>/user/settings/interface.json` for non-admin accounts).
pub fn interface_settings_path(paths: &RuntimePaths, user_id: &str, is_admin: bool) -> PathBuf {
    if is_admin || user_id.is_empty() || user_id == "local-admin" {
        paths.settings_dir().join("interface.json")
    } else {
        paths
            .data_root()
            .join("users")
            .join(user_id)
            .join("user")
            .join("settings")
            .join("interface.json")
    }
}

pub fn normalize_ui_language(raw: &str) -> Option<&'static str> {
    let lowered = raw.trim().to_ascii_lowercase().replace('_', "-");
    if lowered.starts_with("zh-hant") {
        return Some("zh-tw");
    }
    let mapped = match lowered.as_str() {
        "english" => "en",
        "chinese" | "cn" | "simplified chinese" | "简体中文" | "中文" => "zh",
        "zh-hk" | "zh-mo" | "traditional chinese" | "繁體中文" | "繁体中文" => "zh-tw",
        "french" | "français" | "francais" => "fr",
        "german" | "deutsch" => "de",
        "ukrainian" | "ua" => "uk",
        "polish" | "polski" => "pl",
        "portuguese" | "português" => "pt",
        "vietnamese" | "tiếng việt" | "tieng viet" => "vi",
        "turkish" | "türkçe" => "tr",
        "italian" | "italiano" => "it",
        "japanese" | "jp" => "ja",
        "hungarian" | "magyar" => "hu",
        "korean" | "한국어" => "ko",
        other => other,
    };
    if let Some(&exact) = SUPPORTED_UI_LANGUAGES.iter().find(|&&l| l == mapped) {
        return Some(exact);
    }
    let base = mapped.split('-').next().unwrap_or(mapped);
    SUPPORTED_UI_LANGUAGES.iter().copied().find(|&l| l == base)
}

pub fn normalize_response_language(raw: Option<&str>, fallback: &str) -> String {
    let fb = SUPPORTED_RESPONSE_LANGUAGES
        .iter()
        .copied()
        .find(|&l| l == fallback)
        .unwrap_or("en");
    let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return fb.to_string();
    };
    let lowered = text.to_ascii_lowercase().replace('_', "-");
    if matches!(lowered.as_str(), "zh-tw" | "zh-hk" | "zh-mo") || lowered.starts_with("zh-hant") {
        return "zh-tw".to_string();
    }
    let mapped = match lowered.as_str() {
        "english" => "en",
        "chinese" | "simplified chinese" | "简体中文" => "zh",
        "traditional chinese" | "繁體中文" | "繁体中文" => "zh-tw",
        "japanese" => "ja",
        "korean" => "ko",
        "spanish" => "es",
        "french" | "français" | "francais" => "fr",
        "german" => "de",
        "russian" => "ru",
        "portuguese" | "português" => "pt",
        "turkish" | "türkçe" => "tr",
        "italian" | "italiano" => "it",
        "arabic" => "ar",
        "polish" => "pl",
        "malay" | "bahasa melayu" => "ms",
        "vietnamese" | "tiếng việt" | "tieng viet" => "vi",
        "hindi" | "हिन्दी" | "हिंदी" => "hi",
        "hungarian" | "magyar" => "hu",
        "persian" | "farsi" | "فارسی" => "fa",
        other => other,
    };
    if let Some(&exact) = SUPPORTED_RESPONSE_LANGUAGES.iter().find(|&&l| l == mapped) {
        return exact.to_string();
    }
    let base = mapped.split('-').next().unwrap_or(mapped);
    SUPPORTED_RESPONSE_LANGUAGES
        .iter()
        .copied()
        .find(|&l| l == base)
        .unwrap_or(fb)
        .to_string()
}

pub fn sanitize_enabled_tools(tools: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for t in tools {
        let trimmed = t.trim();
        if USER_TOGGLEABLE_TOOL_NAMES.contains(&trimmed) && !out.iter().any(|x| x == trimmed) {
            out.push(trimmed.to_string());
        }
    }
    out
}

pub fn read_raw_interface_map(path: &Path) -> Map<String, Value> {
    if !path.is_file() {
        return Map::new();
    }
    fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default()
}

/// Returns the defaults-merged, normalized UI settings view (matching `load_ui_settings()`).
pub fn load_ui_settings(path: &Path) -> Map<String, Value> {
    let stored = read_raw_interface_map(path);
    let mut merged = default_ui_settings_object();
    for (k, v) in &stored {
        merged.insert(k.clone(), v.clone());
    }

    let theme_raw = merged
        .get("theme")
        .and_then(Value::as_str)
        .unwrap_or("system");
    let theme = if SUPPORTED_THEMES.contains(&theme_raw) {
        theme_raw
    } else {
        "system"
    };
    merged.insert("theme".to_string(), Value::String(theme.to_string()));

    let lang = stored
        .get("language")
        .and_then(Value::as_str)
        .and_then(normalize_ui_language)
        .unwrap_or("en");
    let resp_lang = normalize_response_language(
        stored.get("response_language").and_then(Value::as_str),
        lang,
    );
    merged.insert("language".to_string(), Value::String(lang.to_string()));
    merged.insert("response_language".to_string(), Value::String(resp_lang));

    let display = resolve_display_settings(&merged);
    merged.insert(
        "content_font_scale".to_string(),
        json!(display.content_font_scale),
    );
    merged.insert(
        "content_line_spacing".to_string(),
        Value::String(display.content_line_spacing),
    );

    if let Some(arr) = stored
        .get("enabled_optional_tools")
        .and_then(Value::as_array)
    {
        let names: Vec<String> = arr
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        merged.insert(
            "enabled_optional_tools".to_string(),
            json!(sanitize_enabled_tools(&names)),
        );
    }

    merged
}

pub fn resolve_display_settings(saved: &Map<String, Value>) -> DisplaySettings {
    let scale = saved
        .get("content_font_scale")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .filter(|s| VALID_FONT_SCALES.contains(s))
        .unwrap_or(100);
    let spacing = saved
        .get("content_line_spacing")
        .and_then(Value::as_str)
        .filter(|s| VALID_LINE_SPACINGS.contains(s))
        .unwrap_or("normal")
        .to_string();
    DisplaySettings {
        content_font_scale: scale,
        content_line_spacing: spacing,
    }
}

/// Merge only explicitly supplied fields into the stored `interface.json` (never freezes defaults).
pub fn patch_ui_settings(
    path: &Path,
    patch: &Map<String, Value>,
) -> Result<Map<String, Value>, SettingsError> {
    let mut stored = read_raw_interface_map(path);
    for (k, v) in patch {
        stored.insert(k.clone(), v.clone());
    }
    atomic_write_json(path, &Value::Object(stored))?;
    Ok(load_ui_settings(path))
}

pub fn save_ui_settings(
    path: &Path,
    full: &Map<String, Value>,
) -> Result<Map<String, Value>, SettingsError> {
    atomic_write_json(path, &Value::Object(full.clone()))?;
    Ok(load_ui_settings(path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn legacy_language_inheritance_and_partial_patch() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("interface.json");
        fs::write(&path, r#"{"language": "简体中文"}"#).unwrap();

        let loaded = load_ui_settings(&path);
        assert_eq!(loaded["language"], "zh");
        // Missing response_language inherits normalized interface language
        assert_eq!(loaded["response_language"], "zh");
        assert_eq!(loaded["theme"], "system");

        let mut patch = Map::new();
        patch.insert("theme".to_string(), json!("dark"));
        let updated = patch_ui_settings(&path, &patch).unwrap();
        assert_eq!(updated["theme"], "dark");
        assert_eq!(updated["language"], "zh");
        // Raw file does not freeze unrelated defaults
        let raw = read_raw_interface_map(&path);
        assert!(raw.get("chat_response_timeout").is_none());
    }

    #[test]
    fn ws_max_size_and_tool_sanitization_match_python() {
        assert_eq!(compute_ws_max_size(1024 * 1024), 16 * 1024 * 1024);
        assert_eq!(
            compute_ws_max_size(25 * 1024 * 1024),
            (25 * 1024 * 1024 * 4) / 3 + 8 * 1024 * 1024
        );
        let sanitized = sanitize_enabled_tools(&[
            "web_search".into(),
            "unknown_tool".into(),
            "web_search".into(),
            "reason".into(),
        ]);
        assert_eq!(sanitized, vec!["web_search", "reason"]);
    }
}
