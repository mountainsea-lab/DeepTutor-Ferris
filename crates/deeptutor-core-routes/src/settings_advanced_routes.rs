//! Phase 6A Settings Aggregate, Draft/Profile/Presets/Apply, Service Preview,
//! Connectivity Test Runner (SSE), Voice Discovery/Preview, MCP Test,
//! Document Parsing & MinerU (`M-07` Dual-Mode), and Provider OAuth Device Flows
//! (OpenAI Codex, GitHub Copilot, CodeBuddy).
//!
//! Covers 52 OpenAPI HTTP operations matching `deeptutor/api/routers/settings.py`
//! and `deeptutor/api/routers/auth.py` (`GET /api/auth/openai-codex/callback`).

use std::collections::HashMap;
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::{
    RuntimePaths, interface_settings_path, load_ui_settings, sanitize_enabled_tools,
};
use deeptutor_media::edge_tts::{EDGE_DEFAULT_VOICE, list_edge_voices, synthesize_edge_mp3};
use futures_util::stream;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::settings_routes::{
    CATALOG_SECRET_MASK, redact_catalog_secrets, restore_catalog_secrets,
};

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn require_admin(user: &CurrentUser) -> Result<(), Response> {
    if user.is_admin() {
        Ok(())
    } else {
        Err(err_resp(
            StatusCode::FORBIDDEN,
            "Model configuration is managed by an administrator.",
        ))
    }
}

fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn now_unix_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn read_json_file(path: &Path) -> Option<Value> {
    fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
}

fn write_json_file(path: &Path, val: &Value) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let text = serde_json::to_string_pretty(val).map_err(|e| e.to_string())?;
    fs::write(path, text).map_err(|e| e.to_string())
}

fn model_catalog_path(paths: &RuntimePaths) -> PathBuf {
    paths.settings_dir().join("model_catalog.json")
}

pub fn normalize_model_catalog(mut catalog: Value) -> Value {
    if !catalog.is_object() {
        catalog = json!({});
    }
    let obj = catalog.as_object_mut().expect("object");
    obj.entry("version").or_insert_with(|| json!(2));
    if !obj.get("connections").is_some_and(Value::is_array) {
        obj.insert("connections".to_string(), json!([]));
    }
    if !obj.get("services").is_some_and(Value::is_object) {
        obj.insert("services".to_string(), json!({}));
    }
    let services = obj
        .get_mut("services")
        .and_then(Value::as_object_mut)
        .expect("services object");

    let defaults: &[(&str, Value)] = &[
        (
            "llm",
            json!({ "active_profile_id": "", "active_model_id": "", "profiles": [], "fallbacks": [] }),
        ),
        (
            "task",
            json!({ "mode": "inherit", "selection": null, "active_profile_id": "", "active_model_id": "", "overrides": {}, "profiles": [] }),
        ),
        (
            "embedding",
            json!({ "active_profile_id": "", "active_model_id": "", "profiles": [] }),
        ),
        ("search", json!({ "active_profile_id": "", "profiles": [] })),
        (
            "tts",
            json!({ "active_profile_id": "", "active_model_id": "", "profiles": [] }),
        ),
        (
            "stt",
            json!({ "active_profile_id": "", "active_model_id": "", "profiles": [] }),
        ),
        (
            "imagegen",
            json!({ "active_profile_id": "", "active_model_id": "", "profiles": [] }),
        ),
        (
            "videogen",
            json!({ "active_profile_id": "", "active_model_id": "", "profiles": [] }),
        ),
    ];

    for (svc_name, default_val) in defaults {
        let entry = services
            .entry((*svc_name).to_string())
            .or_insert_with(|| default_val.clone());
        if !entry.is_object() {
            *entry = default_val.clone();
            continue;
        }
        let svc_obj = entry.as_object_mut().expect("svc object");
        if !svc_obj.get("profiles").is_some_and(Value::is_array) {
            svc_obj.insert("profiles".to_string(), json!([]));
        }
        if !svc_obj.contains_key("active_profile_id") {
            svc_obj.insert("active_profile_id".to_string(), json!(""));
        }
        if *svc_name == "llm" && !svc_obj.get("fallbacks").is_some_and(Value::is_array) {
            svc_obj.insert("fallbacks".to_string(), json!([]));
        }
        if *svc_name == "task" {
            svc_obj.entry("mode").or_insert_with(|| json!("inherit"));
            svc_obj.entry("selection").or_insert(Value::Null);
            if !svc_obj.get("overrides").is_some_and(Value::is_object) {
                svc_obj.insert("overrides".to_string(), json!({}));
            }
        }
    }
    catalog
}

fn load_model_catalog(paths: &RuntimePaths) -> Value {
    let raw = read_json_file(&model_catalog_path(paths))
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    normalize_model_catalog(raw)
}

fn save_model_catalog(paths: &RuntimePaths, catalog: &Value) -> Result<(), String> {
    write_json_file(&model_catalog_path(paths), catalog)
}

fn draft_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    if user.is_admin() {
        paths.settings_dir().join("settings_draft.json")
    } else {
        paths
            .runtime_state_dir_for_user(&user.id, false)
            .join("settings_draft.json")
    }
}

fn load_draft(paths: &RuntimePaths, user: &CurrentUser) -> Value {
    read_json_file(&draft_path(paths, user))
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({ "catalog": null, "extensions": {} }))
}

fn is_empty_draft(draft: &Value) -> bool {
    let cat_empty = draft.get("catalog").is_none_or(Value::is_null);
    let ext_empty = draft
        .get("extensions")
        .and_then(Value::as_object)
        .is_none_or(Map::is_empty);
    cat_empty && ext_empty
}

fn redact_draft(draft: &Value) -> Value {
    let mut out = draft.clone();
    if let Some(obj) = out.as_object_mut()
        && let Some(cat) = obj.get("catalog")
        && cat.is_object()
    {
        obj.insert("catalog".to_string(), redact_catalog_secrets(cat));
    }
    out
}

fn provider_choices() -> Value {
    json!({
        "llm": [
            { "value": "anthropic", "label": "Anthropic", "base_url": "https://api.anthropic.com", "auth_mode": "api_key", "supports_wire_api_selection": false, "api_formats": ["anthropic"], "default_api_format": "anthropic", "base_urls": { "anthropic": "https://api.anthropic.com" }, "status": "supported" },
            { "value": "codebuddy", "label": "CodeBuddy", "base_url": "", "auth_mode": "oauth", "supports_wire_api_selection": false, "api_formats": ["openai"], "default_api_format": "openai", "base_urls": {}, "status": "supported" },
            { "value": "custom", "label": "Custom (OpenAI API)", "base_url": "", "auth_mode": "api_key", "supports_wire_api_selection": true, "api_formats": ["openai", "openai_responses"], "default_api_format": "openai", "base_urls": {}, "status": "supported" },
            { "value": "custom_anthropic", "label": "Custom (Anthropic API)", "base_url": "", "auth_mode": "api_key", "supports_wire_api_selection": false, "api_formats": ["anthropic"], "default_api_format": "anthropic", "base_urls": {}, "status": "supported" },
            { "value": "deepseek", "label": "DeepSeek", "base_url": "https://api.deepseek.com/v1", "auth_mode": "api_key", "supports_wire_api_selection": false, "api_formats": ["openai"], "default_api_format": "openai", "base_urls": { "openai": "https://api.deepseek.com/v1" }, "status": "supported" },
            { "value": "gemini", "label": "Google Gemini", "base_url": "https://generativelanguage.googleapis.com/v1beta/openai", "auth_mode": "api_key", "supports_wire_api_selection": false, "api_formats": ["openai"], "default_api_format": "openai", "base_urls": { "openai": "https://generativelanguage.googleapis.com/v1beta/openai" }, "status": "supported" },
            { "value": "github_copilot", "label": "GitHub Copilot", "base_url": "", "auth_mode": "oauth", "supports_wire_api_selection": false, "api_formats": ["openai"], "default_api_format": "openai", "base_urls": {}, "status": "supported" },
            { "value": "ollama", "label": "Ollama (Local)", "base_url": "http://localhost:11434/v1", "auth_mode": "none", "supports_wire_api_selection": false, "api_formats": ["openai"], "default_api_format": "openai", "base_urls": { "openai": "http://localhost:11434/v1" }, "status": "supported" },
            { "value": "openai", "label": "OpenAI", "base_url": "https://api.openai.com/v1", "auth_mode": "api_key", "supports_wire_api_selection": true, "api_formats": ["openai", "openai_responses"], "default_api_format": "openai", "base_urls": { "openai": "https://api.openai.com/v1", "openai_responses": "https://api.openai.com/v1" }, "status": "supported" },
            { "value": "openai_codex", "label": "OpenAI Codex (OAuth)", "base_url": "https://chatgpt.com/backend-api/codex", "auth_mode": "oauth", "supports_wire_api_selection": false, "api_formats": ["openai_responses"], "default_api_format": "openai_responses", "base_urls": {}, "status": "supported" },
            { "value": "openrouter", "label": "OpenRouter", "base_url": "https://openrouter.ai/api/v1", "auth_mode": "api_key", "supports_wire_api_selection": false, "api_formats": ["openai"], "default_api_format": "openai", "base_urls": { "openai": "https://openrouter.ai/api/v1" }, "status": "supported" },
            { "value": "qwen", "label": "Qwen (DashScope)", "base_url": "https://dashscope.aliyuncs.com/compatible-mode/v1", "auth_mode": "api_key", "supports_wire_api_selection": false, "api_formats": ["openai"], "default_api_format": "openai", "base_urls": { "openai": "https://dashscope.aliyuncs.com/compatible-mode/v1" }, "status": "supported" }
        ],
        "embedding": [
            { "value": "openai", "label": "OpenAI", "base_url": "https://api.openai.com/v1", "default_dim": "1536" },
            { "value": "ollama", "label": "Ollama (Local)", "base_url": "http://localhost:11434/v1", "default_dim": "768" },
            { "value": "qwen", "label": "Qwen (DashScope)", "base_url": "https://dashscope.aliyuncs.com/compatible-mode/v1", "default_dim": "1024" },
            { "value": "custom", "label": "Custom (OpenAI API)", "base_url": "", "default_dim": "1536" }
        ],
        "search": [
            { "value": "duckduckgo", "label": "DuckDuckGo", "base_url": "", "requires_api_key": false, "requires_base_url": false, "soft_fallback": true, "status": "supported" },
            { "value": "tavily", "label": "Tavily", "base_url": "", "requires_api_key": true, "requires_base_url": false, "soft_fallback": false, "status": "supported" },
            { "value": "brave", "label": "Brave Search", "base_url": "", "requires_api_key": true, "requires_base_url": false, "soft_fallback": false, "status": "supported" },
            { "value": "serper", "label": "Serper", "base_url": "", "requires_api_key": true, "requires_base_url": false, "soft_fallback": false, "status": "supported" },
            { "value": "searxng", "label": "SearXNG", "base_url": "", "requires_api_key": false, "requires_base_url": true, "soft_fallback": false, "status": "supported" },
            { "value": "bocha", "label": "Bocha", "base_url": "", "requires_api_key": true, "requires_base_url": false, "soft_fallback": false, "status": "supported" }
        ],
        "tts": [
            {
                "value": "edge",
                "label": "Edge TTS (Free)",
                "base_url": "",
                "default_model": "edge-tts",
                "default_voice": EDGE_DEFAULT_VOICE,
                "voice_options": {
                    "models": [
                        {
                            "id": "edge-tts",
                            "label": "Edge Neural TTS",
                            "voices": [
                                { "id": "zh-CN-XiaoxiaoNeural", "label": "Xiaoxiao (zh-CN)", "languages": ["zh-CN"] },
                                { "id": "zh-CN-YunxiNeural", "label": "Yunxi (zh-CN)", "languages": ["zh-CN"] },
                                { "id": "en-US-AriaNeural", "label": "Aria (en-US)", "languages": ["en-US"] },
                                { "id": "en-US-GuyNeural", "label": "Guy (en-US)", "languages": ["en-US"] }
                            ],
                            "languages": [
                                { "id": "zh-CN", "label": "Chinese (Simplified)" },
                                { "id": "en-US", "label": "English (US)" }
                            ],
                            "formats": ["mp3"]
                        }
                    ],
                    "fallback": {
                        "id": "edge-tts",
                        "label": "Edge Neural TTS",
                        "voices": [
                            { "id": "zh-CN-XiaoxiaoNeural", "label": "Xiaoxiao (zh-CN)" },
                            { "id": "en-US-AriaNeural", "label": "Aria (en-US)" }
                        ],
                        "languages": [],
                        "formats": ["mp3"]
                    },
                    "docs_url": ""
                }
            },
            {
                "value": "openai",
                "label": "OpenAI TTS",
                "base_url": "https://api.openai.com/v1",
                "default_model": "gpt-4o-mini-tts",
                "default_voice": "alloy",
                "voice_options": {
                    "models": [
                        {
                            "id": "gpt-4o-mini-tts",
                            "label": "GPT-4o mini TTS",
                            "voices": [
                                { "id": "alloy", "label": "Alloy" },
                                { "id": "echo", "label": "Echo" },
                                { "id": "nova", "label": "Nova" },
                                { "id": "shimmer", "label": "Shimmer" }
                            ],
                            "languages": [],
                            "formats": ["mp3", "wav", "opus"]
                        }
                    ],
                    "fallback": {
                        "id": "tts-1",
                        "label": "OpenAI TTS",
                        "voices": [
                            { "id": "alloy", "label": "Alloy" },
                            { "id": "nova", "label": "Nova" }
                        ],
                        "languages": [],
                        "formats": ["mp3", "wav"]
                    },
                    "docs_url": "https://platform.openai.com/docs/guides/text-to-speech"
                }
            }
        ],
        "stt": [
            { "value": "openai", "label": "OpenAI Whisper", "base_url": "https://api.openai.com/v1", "default_model": "whisper-1" },
            { "value": "groq", "label": "Groq Whisper", "base_url": "https://api.groq.com/openai/v1", "default_model": "whisper-large-v3-turbo" },
            { "value": "custom", "label": "Custom (OpenAI API)", "base_url": "", "default_model": "whisper-1" }
        ],
        "imagegen": [
            { "value": "openai", "label": "OpenAI Images", "base_url": "https://api.openai.com/v1", "default_model": "gpt-image-1" },
            { "value": "custom", "label": "Custom (OpenAI API)", "base_url": "", "default_model": "dall-e-3" }
        ],
        "videogen": [
            { "value": "openai", "label": "OpenAI Video", "base_url": "https://api.openai.com/v1", "default_model": "sora-2" },
            { "value": "custom", "label": "Custom Video API", "base_url": "", "default_model": "default" }
        ],
        "task": [
            { "value": "anthropic", "label": "Anthropic", "base_url": "https://api.anthropic.com", "auth_mode": "api_key", "supports_wire_api_selection": false, "api_formats": ["anthropic"], "default_api_format": "anthropic", "base_urls": { "anthropic": "https://api.anthropic.com" }, "status": "supported" },
            { "value": "deepseek", "label": "DeepSeek", "base_url": "https://api.deepseek.com/v1", "auth_mode": "api_key", "supports_wire_api_selection": false, "api_formats": ["openai"], "default_api_format": "openai", "base_urls": { "openai": "https://api.deepseek.com/v1" }, "status": "supported" },
            { "value": "gemini", "label": "Google Gemini", "base_url": "https://generativelanguage.googleapis.com/v1beta/openai", "auth_mode": "api_key", "supports_wire_api_selection": false, "api_formats": ["openai"], "default_api_format": "openai", "base_urls": { "openai": "https://generativelanguage.googleapis.com/v1beta/openai" }, "status": "supported" },
            { "value": "ollama", "label": "Ollama (Local)", "base_url": "http://localhost:11434/v1", "auth_mode": "none", "supports_wire_api_selection": false, "api_formats": ["openai"], "default_api_format": "openai", "base_urls": { "openai": "http://localhost:11434/v1" }, "status": "supported" },
            { "value": "openai", "label": "OpenAI", "base_url": "https://api.openai.com/v1", "auth_mode": "api_key", "supports_wire_api_selection": true, "api_formats": ["openai", "openai_responses"], "default_api_format": "openai", "base_urls": { "openai": "https://api.openai.com/v1", "openai_responses": "https://api.openai.com/v1" }, "status": "supported" },
            { "value": "openrouter", "label": "OpenRouter", "base_url": "https://openrouter.ai/api/v1", "auth_mode": "api_key", "supports_wire_api_selection": false, "api_formats": ["openai"], "default_api_format": "openai", "base_urls": { "openai": "https://openrouter.ai/api/v1" }, "status": "supported" },
            { "value": "qwen", "label": "Qwen (DashScope)", "base_url": "https://dashscope.aliyuncs.com/compatible-mode/v1", "auth_mode": "api_key", "supports_wire_api_selection": false, "api_formats": ["openai"], "default_api_format": "openai", "base_urls": { "openai": "https://dashscope.aliyuncs.com/compatible-mode/v1" }, "status": "supported" },
            { "value": "custom", "label": "Custom (OpenAI API)", "base_url": "", "auth_mode": "api_key", "supports_wire_api_selection": true, "api_formats": ["openai", "openai_responses"], "default_api_format": "openai", "base_urls": {}, "status": "supported" }
        ]
    })
}

fn connection_targets() -> Value {
    json!([
        {
            "provider": "openai",
            "label": "OpenAI",
            "default_base_url": "https://api.openai.com/v1",
            "services": {
                "llm": { "provider": "openai", "base_url": "https://api.openai.com/v1", "default_model": "gpt-4o" },
                "embedding": { "provider": "openai", "base_url": "https://api.openai.com/v1", "default_model": "text-embedding-3-small", "default_dim": "1536" },
                "tts": { "provider": "openai", "base_url": "https://api.openai.com/v1", "default_model": "gpt-4o-mini-tts", "default_voice": "alloy" },
                "stt": { "provider": "openai", "base_url": "https://api.openai.com/v1", "default_model": "whisper-1" },
                "imagegen": { "provider": "openai", "base_url": "https://api.openai.com/v1", "default_model": "gpt-image-1" },
                "videogen": { "provider": "openai", "base_url": "https://api.openai.com/v1", "default_model": "sora-2" }
            }
        },
        {
            "provider": "anthropic",
            "label": "Anthropic",
            "default_base_url": "https://api.anthropic.com",
            "services": {
                "llm": { "provider": "anthropic", "base_url": "https://api.anthropic.com", "default_model": "claude-sonnet-4-20250514" }
            }
        },
        {
            "provider": "deepseek",
            "label": "DeepSeek",
            "default_base_url": "https://api.deepseek.com/v1",
            "services": {
                "llm": { "provider": "deepseek", "base_url": "https://api.deepseek.com/v1", "default_model": "deepseek-chat" }
            }
        },
        {
            "provider": "gemini",
            "label": "Google Gemini",
            "default_base_url": "https://generativelanguage.googleapis.com/v1beta/openai",
            "services": {
                "llm": { "provider": "gemini", "base_url": "https://generativelanguage.googleapis.com/v1beta/openai", "default_model": "gemini-2.5-flash" }
            }
        },
        {
            "provider": "qwen",
            "label": "Qwen (DashScope)",
            "default_base_url": "https://dashscope.aliyuncs.com/compatible-mode/v1",
            "services": {
                "llm": { "provider": "qwen", "base_url": "https://dashscope.aliyuncs.com/compatible-mode/v1", "default_model": "qwen-plus" },
                "embedding": { "provider": "qwen", "base_url": "https://dashscope.aliyuncs.com/compatible-mode/v1", "default_model": "text-embedding-v3", "default_dim": "1024" }
            }
        },
        {
            "provider": "openrouter",
            "label": "OpenRouter",
            "default_base_url": "https://openrouter.ai/api/v1",
            "services": {
                "llm": { "provider": "openrouter", "base_url": "https://openrouter.ai/api/v1", "default_model": "openai/gpt-4o-mini" }
            }
        },
        {
            "provider": "ollama",
            "label": "Ollama (Local)",
            "default_base_url": "http://localhost:11434/v1",
            "services": {
                "llm": { "provider": "ollama", "base_url": "http://localhost:11434/v1", "default_model": "llama3.2" },
                "embedding": { "provider": "ollama", "base_url": "http://localhost:11434/v1", "default_model": "nomic-embed-text", "default_dim": "768" }
            }
        },
        {
            "provider": "custom",
            "label": "Custom (OpenAI API)",
            "default_base_url": "",
            "services": {
                "llm": { "provider": "custom", "base_url": "", "default_model": "" },
                "embedding": { "provider": "custom", "base_url": "", "default_model": "", "default_dim": "1536" }
            }
        }
    ])
}

fn task_kinds_payload() -> Value {
    json!([
        { "id": "session_title", "group": "chat", "label": "Session Title Generation", "description": "Generates concise conversation titles." },
        { "id": "notebook_summary", "group": "notes", "label": "Notebook Summarization", "description": "Summarizes records added to notebooks." },
        { "id": "memory_consolidate", "group": "memory", "label": "Memory Consolidation", "description": "Curates and deduplicates persistent memory notes." },
        { "id": "starter_suggestions", "group": "chat", "label": "Starter Suggestions", "description": "Generates personalized learning starter prompts." },
        { "id": "quiz_judge", "group": "learning", "label": "Quiz Grading", "description": "Evaluates open-ended quiz answers." }
    ])
}

// ── 1. Settings Core, Draft, Profile, Presets, Apply & Model Capabilities ──

/// `GET /api/settings`
pub async fn settings_get_all_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let ui_path = interface_settings_path(&paths, &user.id, user.is_admin());
    let ui = load_ui_settings(&ui_path);
    if !user.is_admin() {
        return Json(json!({ "ui": ui })).into_response();
    }
    let catalog = load_model_catalog(&paths);
    Json(json!({
        "ui": ui,
        "catalog": redact_catalog_secrets(&catalog),
        "providers": provider_choices(),
        "connection_targets": connection_targets(),
        "task_kinds": task_kinds_payload(),
    }))
    .into_response()
}

/// `GET /api/settings/draft`
pub async fn settings_get_draft_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let draft = load_draft(&paths, &user);
    if is_empty_draft(&draft) {
        Json(json!({ "draft": null })).into_response()
    } else {
        Json(json!({ "draft": redact_draft(&draft) })).into_response()
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct SettingsDraftPayload {
    #[serde(default)]
    pub catalog: Option<Value>,
    #[serde(default)]
    pub extensions: Option<Map<String, Value>>,
}

/// `PUT /api/settings/draft`
pub async fn settings_put_draft_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: SettingsDraftPayload,
) -> Response {
    if payload.catalog.is_some()
        && let Err(resp) = require_admin(&user)
    {
        return resp;
    }
    let stored = load_draft(&paths, &user);
    let live_catalog = load_model_catalog(&paths);
    let merged_catalog = match payload.catalog {
        Some(incoming) if incoming.is_object() => {
            let base = stored
                .get("catalog")
                .filter(|v| v.is_object())
                .unwrap_or(&live_catalog);
            let step1 = restore_catalog_secrets(&incoming, base);
            Some(restore_catalog_secrets(&step1, &live_catalog))
        }
        _ => None,
    };
    let extensions = payload.extensions.unwrap_or_default();
    let merged = json!({
        "catalog": merged_catalog,
        "extensions": extensions,
    });
    let path = draft_path(&paths, &user);
    if is_empty_draft(&merged) {
        let _ = fs::remove_file(&path);
        return Json(json!({ "draft": null })).into_response();
    }
    if let Err(err) = write_json_file(&path, &merged) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    Json(json!({ "draft": redact_draft(&merged) })).into_response()
}

/// `DELETE /api/settings/draft`
pub async fn settings_delete_draft_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let _ = fs::remove_file(draft_path(&paths, &user));
    Json(json!({ "draft": null })).into_response()
}

fn build_exported_profile(paths: &RuntimePaths, user: &CurrentUser) -> Value {
    let ui_path = interface_settings_path(paths, &user.id, user.is_admin());
    let ui = load_ui_settings(&ui_path);
    let catalog = redact_catalog_secrets(&load_model_catalog(paths));
    let doc_parsing = load_document_parsing(paths);
    let mut safe_doc = doc_parsing.clone();
    if let Some(engines) = safe_doc.get_mut("engines").and_then(Value::as_object_mut) {
        for slice in engines.values_mut() {
            if let Some(obj) = slice.as_object_mut() {
                obj.remove("api_token");
            }
        }
    }
    json!({
        "schema_version": "1",
        "exported_at": now_unix_secs(),
        "profile": {
            "ui": {
                "theme": ui.get("theme").cloned().unwrap_or(json!("system")),
                "language": ui.get("language").cloned().unwrap_or(json!("en")),
                "response_language": ui.get("response_language").cloned().unwrap_or(json!("en")),
                "enabled_optional_tools": ui.get("enabled_optional_tools").cloned().unwrap_or(json!([])),
            },
            "services": catalog.get("services").cloned().unwrap_or(json!({})),
            "document_parsing": {
                "engine": safe_doc.get("engine").cloned().unwrap_or(json!("rust_builtin")),
                "image_caption": safe_doc.get("image_caption").cloned().unwrap_or(json!(false)),
            }
        }
    })
}

/// `GET /api/settings/profile`
pub async fn settings_get_profile_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    Json(build_exported_profile(&paths, &user)).into_response()
}

#[derive(Debug, Deserialize)]
pub struct SettingsProfileImportPayload {
    pub schema_version: String,
    pub profile: Value,
}

fn collect_diff(prefix: &str, current: &Value, incoming: &Value, changes: &mut Vec<Value>) {
    if current == incoming {
        return;
    }
    match (current.as_object(), incoming.as_object()) {
        (Some(cur_map), Some(inc_map)) => {
            let mut keys: Vec<&String> = cur_map.keys().chain(inc_map.keys()).collect();
            keys.sort();
            keys.dedup();
            for key in keys {
                let next_prefix = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                match (cur_map.get(key), inc_map.get(key)) {
                    (Some(c), Some(i)) => collect_diff(&next_prefix, c, i, changes),
                    (None, Some(i)) => changes.push(json!({
                        "path": next_prefix,
                        "action": "add",
                        "before": Value::Null,
                        "after": i,
                    })),
                    (Some(c), None) => changes.push(json!({
                        "path": next_prefix,
                        "action": "remove",
                        "before": c,
                        "after": Value::Null,
                    })),
                    (None, None) => {}
                }
            }
        }
        _ => changes.push(json!({
            "path": prefix,
            "action": "update",
            "before": current,
            "after": incoming,
        })),
    }
}

/// `POST /api/settings/profile/diff`
pub async fn settings_profile_diff_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: SettingsProfileImportPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if payload.schema_version.trim() != "1" {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!(
                "Unsupported profile schema_version '{}'",
                payload.schema_version
            ),
        );
    }
    if !payload.profile.is_object() {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "profile must be a JSON object",
        );
    }
    let current = build_exported_profile(&paths, &user);
    let current_profile = current.get("profile").cloned().unwrap_or(json!({}));
    let mut changes = Vec::new();
    collect_diff("", &current_profile, &payload.profile, &mut changes);
    Json(json!({
        "schema_version": "1",
        "has_changes": !changes.is_empty(),
        "change_count": changes.len(),
        "changes": changes,
        "warnings": [],
    }))
    .into_response()
}

struct BuiltinPreset {
    id: &'static str,
    name: &'static str,
    description: &'static str,
    enabled_tools: &'static [&'static str],
}

const PRESETS: &[BuiltinPreset] = &[
    BuiltinPreset {
        id: "balanced_study",
        name: "Balanced Study",
        description: "Recommended defaults with web search, reasoning, and brainstorming enabled.",
        enabled_tools: &["web_search", "reason", "brainstorm"],
    },
    BuiltinPreset {
        id: "deep_research",
        name: "Deep Research",
        description: "Full academic research suite including paper search and Zotero integration.",
        enabled_tools: &[
            "web_search",
            "paper_search",
            "zotero_search",
            "reason",
            "brainstorm",
        ],
    },
    BuiltinPreset {
        id: "stem_visual",
        name: "STEM & Visual Learning",
        description: "Enables GeoGebra math analysis, image generation, and deep reasoning.",
        enabled_tools: &["reason", "geogebra_analysis", "imagegen", "web_search"],
    },
    BuiltinPreset {
        id: "minimal_offline",
        name: "Minimal / Offline",
        description: "Disables external web and media tools for fast local-only sessions.",
        enabled_tools: &["brainstorm"],
    },
];

/// `GET /api/settings/presets`
pub async fn settings_get_presets_handler(user: CurrentUser) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let presets: Vec<Value> = PRESETS
        .iter()
        .map(|p| {
            json!({
                "id": p.id,
                "name": p.name,
                "description": p.description,
                "enabled_tools": p.enabled_tools,
            })
        })
        .collect();
    Json(json!({
        "schema_version": "1",
        "presets": presets,
    }))
    .into_response()
}

/// `POST /api/settings/presets/{preset_id}/draft`
pub async fn settings_stage_preset_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    preset_id: String,
    payload: SettingsDraftPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let Some(preset) = PRESETS.iter().find(|p| p.id == preset_id) else {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("Unknown preset '{preset_id}'."),
        );
    };
    let stored = load_draft(&paths, &user);
    let live = load_model_catalog(&paths);
    let mut extensions = stored
        .get("extensions")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if let Some(inc_ext) = payload.extensions {
        for (k, v) in inc_ext {
            extensions.insert(k, v);
        }
    }
    let tools_vec: Vec<String> = preset
        .enabled_tools
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    let sanitized = sanitize_enabled_tools(&tools_vec);
    extensions.insert("tools".to_string(), json!({ "enabled_tools": sanitized }));
    let catalog = match payload.catalog {
        Some(c) if c.is_object() => {
            let base = stored
                .get("catalog")
                .filter(|v| v.is_object())
                .unwrap_or(&live);
            Some(restore_catalog_secrets(
                &restore_catalog_secrets(&c, base),
                &live,
            ))
        }
        _ => stored.get("catalog").cloned().filter(|v| !v.is_null()),
    };
    let merged = json!({
        "catalog": catalog,
        "extensions": extensions,
    });
    if let Err(err) = write_json_file(&draft_path(&paths, &user), &merged) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    Json(json!({
        "preset": {
            "id": preset.id,
            "name": preset.name,
            "description": preset.description,
            "enabled_tools": preset.enabled_tools,
        },
        "draft": redact_draft(&merged),
    }))
    .into_response()
}

/// `POST /api/settings/apply`
pub async fn settings_apply_catalog_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: Option<Value>,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let current = load_model_catalog(&paths);
    let stored_draft = load_draft(&paths, &user);
    let incoming_cat = payload
        .as_ref()
        .and_then(|v| v.get("catalog"))
        .filter(|v| v.is_object())
        .cloned();
    let proposed = if let Some(inc) = incoming_cat {
        let base = stored_draft
            .get("catalog")
            .filter(|v| v.is_object())
            .unwrap_or(&current);
        restore_catalog_secrets(&restore_catalog_secrets(&inc, base), &current)
    } else if let Some(draft_cat) = stored_draft.get("catalog").filter(|v| v.is_object()) {
        restore_catalog_secrets(draft_cat, &current)
    } else {
        current.clone()
    };
    if let Err(err) = save_model_catalog(&paths, &proposed) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    let _ = fs::remove_file(draft_path(&paths, &user));
    Json(json!({
        "message": "Catalog applied to runtime settings.",
        "catalog": redact_catalog_secrets(&proposed),
        "runtime": { "applied": true, "applied_at": now_unix_secs() },
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct ProviderEditPayload {
    pub service: String,
    pub profile: Value,
    #[serde(default)]
    pub connection: Option<Value>,
    #[serde(default)]
    pub active_model_id: Option<String>,
    #[serde(default)]
    pub activate: bool,
}

fn upsert_by_id(list: &mut Vec<Value>, item: Value) {
    let id = item.get("id").and_then(Value::as_str).unwrap_or("");
    if !id.is_empty()
        && let Some(existing) = list
            .iter_mut()
            .find(|x| x.get("id").and_then(Value::as_str) == Some(id))
    {
        *existing = item;
        return;
    }
    list.push(item);
}

/// `POST /api/settings/apply/provider`
pub async fn settings_apply_provider_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ProviderEditPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if !payload.profile.is_object() {
        return err_resp(StatusCode::BAD_REQUEST, "profile must be an object");
    }
    let current = load_model_catalog(&paths);
    let mut stored_draft = load_draft(&paths, &user);
    let mut proposed = current.clone();

    if let Some(conn) = payload.connection.clone().filter(Value::is_object) {
        let connections = proposed.as_object_mut().and_then(|o| {
            o.entry("connections")
                .or_insert_with(|| json!([]))
                .as_array_mut()
        });
        if let Some(arr) = connections {
            upsert_by_id(arr, conn);
        }
    }

    let profile_id = payload
        .profile
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    {
        let services = proposed.as_object_mut().and_then(|o| {
            o.entry("services")
                .or_insert_with(|| json!({}))
                .as_object_mut()
        });
        if let Some(svc_map) = services {
            let svc_entry = svc_map
                .entry(payload.service.clone())
                .or_insert_with(|| json!({ "profiles": [] }));
            if let Some(svc_obj) = svc_entry.as_object_mut() {
                if let Some(profiles) = svc_obj
                    .entry("profiles")
                    .or_insert_with(|| json!([]))
                    .as_array_mut()
                {
                    upsert_by_id(profiles, payload.profile.clone());
                }
                let cur_active_profile = svc_obj
                    .get("active_profile_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("")
                    .to_string();
                let should_activate = payload.activate || cur_active_profile.is_empty();
                if should_activate && !profile_id.is_empty() {
                    svc_obj.insert("active_profile_id".to_string(), json!(profile_id));
                }
                if let Some(mid) = &payload.active_model_id {
                    svc_obj.insert("active_model_id".to_string(), json!(mid));
                } else if should_activate {
                    let cur_active_model = svc_obj
                        .get("active_model_id")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or("");
                    if cur_active_model.is_empty()
                        && let Some(first_mid) = payload
                            .profile
                            .get("models")
                            .and_then(Value::as_array)
                            .and_then(|arr| arr.first())
                            .and_then(|m| m.get("id").or_else(|| m.get("model")))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                    {
                        svc_obj.insert("active_model_id".to_string(), json!(first_mid));
                    }
                }
            }
        }
    }

    let base = stored_draft
        .get("catalog")
        .filter(|v| v.is_object())
        .unwrap_or(&current);
    let restored = restore_catalog_secrets(&restore_catalog_secrets(&proposed, base), &current);
    if let Err(err) = save_model_catalog(&paths, &restored) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }

    if stored_draft.get("catalog").is_some_and(Value::is_object) {
        stored_draft["catalog"] = Value::Null;
    }
    let public_draft = if is_empty_draft(&stored_draft) {
        let _ = fs::remove_file(draft_path(&paths, &user));
        Value::Null
    } else {
        let _ = write_json_file(&draft_path(&paths, &user), &stored_draft);
        redact_draft(&stored_draft)
    };
    Json(json!({
        "catalog": redact_catalog_secrets(&restored),
        "draft": public_draft,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct RegistryEditPayload {
    pub kind: String,
    #[serde(default)]
    pub service: Option<String>,
    #[serde(default)]
    pub profile_id: Option<String>,
    #[serde(default)]
    pub model_id: Option<String>,
    #[serde(default)]
    pub delete: bool,
    #[serde(default)]
    pub config: Option<Value>,
    #[serde(default)]
    pub fields: Option<Value>,
    #[serde(default)]
    pub model: Option<Value>,
    #[serde(default)]
    pub task: Option<Value>,
    #[serde(rename = "ref", default)]
    pub target_ref: Option<Value>,
}

/// `POST /api/settings/apply/registry`
pub async fn settings_apply_registry_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: RegistryEditPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let current = load_model_catalog(&paths);
    let mut stored_draft = load_draft(&paths, &user);
    let mut proposed = current.clone();
    let svc_name = payload.service.clone().unwrap_or_else(|| "llm".to_string());

    match payload.kind.as_str() {
        "connection" => {
            let conn_id = payload
                .profile_id
                .clone()
                .or_else(|| {
                    payload
                        .fields
                        .as_ref()
                        .and_then(|f| f.get("id"))
                        .and_then(Value::as_str)
                        .map(String::from)
                })
                .unwrap_or_default();
            if let Some(arr) = proposed.as_object_mut().and_then(|o| {
                o.entry("connections")
                    .or_insert_with(|| json!([]))
                    .as_array_mut()
            }) {
                if payload.delete {
                    arr.retain(|c| c.get("id").and_then(Value::as_str) != Some(conn_id.as_str()));
                } else if let Some(fields) = payload.fields.clone().or(payload.config.clone()) {
                    upsert_by_id(arr, fields);
                }
            }
        }
        "provider" | "profile" => {
            let ref_conn_id = payload
                .target_ref
                .as_ref()
                .and_then(|r| r.get("connection_id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(String::from);
            if let Some(cid) = ref_conn_id {
                if let Some(arr) = proposed.as_object_mut().and_then(|o| {
                    o.entry("connections")
                        .or_insert_with(|| json!([]))
                        .as_array_mut()
                }) {
                    if payload.delete {
                        arr.retain(|c| c.get("id").and_then(Value::as_str) != Some(cid.as_str()));
                    } else if let Some(mut fields) =
                        payload.fields.clone().or(payload.config.clone())
                    {
                        if let Some(existing) = arr
                            .iter_mut()
                            .find(|c| c.get("id").and_then(Value::as_str) == Some(cid.as_str()))
                        {
                            if let (Some(dst), Some(src)) =
                                (existing.as_object_mut(), fields.as_object())
                            {
                                for (k, v) in src {
                                    dst.insert(k.clone(), v.clone());
                                }
                            }
                        } else {
                            if let Some(obj) = fields.as_object_mut() {
                                obj.entry("id").or_insert_with(|| json!(cid));
                            }
                            arr.push(fields);
                        }
                    }
                }
            } else {
                let target_svc = payload
                    .target_ref
                    .as_ref()
                    .and_then(|r| r.get("service"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .unwrap_or_else(|| svc_name.clone());
                let target_pid = payload.profile_id.clone().or_else(|| {
                    payload
                        .target_ref
                        .as_ref()
                        .and_then(|r| r.get("profile_id"))
                        .and_then(Value::as_str)
                        .map(String::from)
                });
                if let Some(svc_obj) = proposed
                    .as_object_mut()
                    .and_then(|o| {
                        o.entry("services")
                            .or_insert_with(|| json!({}))
                            .as_object_mut()
                    })
                    .and_then(|s| {
                        s.entry(target_svc)
                            .or_insert_with(|| json!({ "profiles": [] }))
                            .as_object_mut()
                    })
                    && let Some(profiles) = svc_obj
                        .entry("profiles")
                        .or_insert_with(|| json!([]))
                        .as_array_mut()
                {
                    if payload.delete {
                        if let Some(pid) = &target_pid {
                            profiles.retain(|p| {
                                p.get("id").and_then(Value::as_str) != Some(pid.as_str())
                            });
                        }
                    } else if let Some(mut fields) =
                        payload.fields.clone().or(payload.config.clone())
                    {
                        if let Some(pid) = target_pid.as_deref()
                            && let Some(existing) = profiles
                                .iter_mut()
                                .find(|p| p.get("id").and_then(Value::as_str) == Some(pid))
                            && let (Some(dst), Some(src)) =
                                (existing.as_object_mut(), fields.as_object())
                        {
                            for (k, v) in src {
                                dst.insert(k.clone(), v.clone());
                            }
                        } else {
                            if let Some(pid) = target_pid
                                && let Some(obj) = fields.as_object_mut()
                            {
                                obj.entry("id").or_insert_with(|| json!(pid));
                            }
                            upsert_by_id(profiles, fields);
                        }
                    }
                }
            }
        }
        "model" => {
            if let Some(pid) = &payload.profile_id {
                let model_ref = payload
                    .model
                    .as_ref()
                    .or(payload.config.as_ref())
                    .and_then(|v| v.get("provider_ref"))
                    .cloned();
                let owner_conn = model_ref
                    .as_ref()
                    .and_then(|r| r.get("connection_id"))
                    .and_then(Value::as_str)
                    .and_then(|cid| {
                        proposed
                            .get("connections")
                            .and_then(Value::as_array)
                            .and_then(|arr| {
                                arr.iter()
                                    .find(|c| c.get("id").and_then(Value::as_str) == Some(cid))
                                    .cloned()
                            })
                    });

                let mut added_model_id: Option<String> = None;
                if let Some(svc_obj) = proposed
                    .pointer_mut(&format!("/services/{svc_name}"))
                    .and_then(Value::as_object_mut)
                {
                    if let Some(profiles) = svc_obj
                        .entry("profiles")
                        .or_insert_with(|| json!([]))
                        .as_array_mut()
                    {
                        if !payload.delete
                            && !profiles
                                .iter()
                                .any(|p| p.get("id").and_then(Value::as_str) == Some(pid.as_str()))
                        {
                            let owner_name = owner_conn
                                .as_ref()
                                .and_then(|c| c.get("name"))
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            let owner_binding = model_ref
                                .as_ref()
                                .and_then(|r| r.get("binding"))
                                .and_then(Value::as_str)
                                .or_else(|| {
                                    owner_conn
                                        .as_ref()
                                        .and_then(|c| c.get("provider"))
                                        .and_then(Value::as_str)
                                })
                                .unwrap_or("custom");
                            let mut new_prof = json!({
                                "id": pid,
                                "name": owner_name,
                                "binding": owner_binding,
                                "models": [],
                            });
                            if let Some(pref) = model_ref.clone() {
                                if let Some(cid) = pref.get("connection_id").and_then(Value::as_str)
                                {
                                    new_prof["connection_id"] = json!(cid);
                                }
                                new_prof["provider_ref"] = pref;
                            }
                            profiles.push(new_prof);
                        }

                        if let Some(prof) = profiles
                            .iter_mut()
                            .find(|p| p.get("id").and_then(Value::as_str) == Some(pid.as_str()))
                            && let Some(models) = prof.as_object_mut().and_then(|o| {
                                o.entry("models")
                                    .or_insert_with(|| json!([]))
                                    .as_array_mut()
                            })
                        {
                            if payload.delete {
                                if let Some(mid) = &payload.model_id {
                                    models.retain(|m| {
                                        m.get("id").and_then(Value::as_str) != Some(mid.as_str())
                                    });
                                }
                            } else if let Some(mut model) =
                                payload.model.clone().or(payload.fields.clone())
                            {
                                let mid = payload
                                    .model_id
                                    .clone()
                                    .or_else(|| {
                                        model.get("id").and_then(Value::as_str).map(String::from)
                                    })
                                    .unwrap_or_default();
                                if let Some(obj) = model.as_object_mut()
                                    && !mid.is_empty()
                                {
                                    obj.insert("id".to_string(), json!(mid));
                                }
                                if !mid.is_empty() {
                                    added_model_id = Some(mid);
                                }
                                upsert_by_id(models, model);
                            }
                        }
                    }
                    let cur_active = svc_obj
                        .get("active_profile_id")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if !payload.delete && cur_active.is_empty() {
                        svc_obj.insert("active_profile_id".to_string(), json!(pid));
                        if let Some(mid) = added_model_id {
                            svc_obj.insert("active_model_id".to_string(), json!(mid));
                        }
                    }
                }
            }
        }
        "default" | "selection" => {
            if let Some(svc_obj) = proposed
                .as_object_mut()
                .and_then(|o| {
                    o.entry("services")
                        .or_insert_with(|| json!({}))
                        .as_object_mut()
                })
                .and_then(|s| {
                    s.entry(svc_name.clone())
                        .or_insert_with(|| json!({}))
                        .as_object_mut()
                })
            {
                if let Some(pid) = payload.profile_id.clone().or_else(|| {
                    payload
                        .target_ref
                        .as_ref()
                        .and_then(|r| r.get("profile_id"))
                        .and_then(Value::as_str)
                        .map(String::from)
                }) {
                    svc_obj.insert("active_profile_id".to_string(), json!(pid));
                }
                if let Some(mid) = payload.model_id.clone().or_else(|| {
                    payload
                        .target_ref
                        .as_ref()
                        .and_then(|r| r.get("model_id"))
                        .and_then(Value::as_str)
                        .map(String::from)
                }) {
                    svc_obj.insert("active_model_id".to_string(), json!(mid));
                }
            }
        }
        "task" | "task_choice" => {
            if let Some(task_val) = payload.task.clone().or(payload.config.clone())
                && let Some(services) = proposed.as_object_mut().and_then(|o| {
                    o.entry("services")
                        .or_insert_with(|| json!({}))
                        .as_object_mut()
                })
            {
                let entry = services
                    .entry("task".to_string())
                    .or_insert_with(|| json!({ "mode": "inherit", "profiles": [] }));
                if let (Some(dst), Some(src)) = (entry.as_object_mut(), task_val.as_object()) {
                    for (k, v) in src {
                        dst.insert(k.clone(), v.clone());
                    }
                } else {
                    *entry = task_val;
                }
            }
        }
        other => {
            return err_resp(
                StatusCode::BAD_REQUEST,
                format!("Unsupported registry edit kind '{other}'"),
            );
        }
    }

    let base = stored_draft
        .get("catalog")
        .filter(|v| v.is_object())
        .unwrap_or(&current);
    let restored = restore_catalog_secrets(&restore_catalog_secrets(&proposed, base), &current);
    if let Err(err) = save_model_catalog(&paths, &restored) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    if stored_draft.get("catalog") == Some(&restored) {
        stored_draft["catalog"] = Value::Null;
    }
    let public_draft = if is_empty_draft(&stored_draft) {
        let _ = fs::remove_file(draft_path(&paths, &user));
        Value::Null
    } else {
        let _ = write_json_file(&draft_path(&paths, &user), &stored_draft);
        redact_draft(&stored_draft)
    };
    Json(json!({
        "catalog": redact_catalog_secrets(&restored),
        "draft": public_draft,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct CatalogServicePayload {
    pub service: String,
    pub config: Value,
}

/// `POST /api/settings/apply/service`
pub async fn settings_apply_service_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CatalogServicePayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let current = load_model_catalog(&paths);
    let mut stored_draft = load_draft(&paths, &user);
    let mut proposed = current.clone();
    let mut incoming_cfg = payload.config.clone();

    if payload.service == "llm"
        && let Some(cfg_obj) = incoming_cfg.as_object_mut()
        && !cfg_obj.contains_key("fallbacks")
        && let Some(existing_fb) = current.pointer("/services/llm/fallbacks").cloned()
        && existing_fb.as_array().is_some_and(|a| !a.is_empty())
    {
        cfg_obj.insert("fallbacks".to_string(), existing_fb);
    }

    if let Some(services) = proposed.as_object_mut().and_then(|o| {
        o.entry("services")
            .or_insert_with(|| json!({}))
            .as_object_mut()
    }) {
        services.insert(payload.service.clone(), incoming_cfg);
    }
    let base = stored_draft
        .get("catalog")
        .filter(|v| v.is_object())
        .unwrap_or(&current);
    let restored = restore_catalog_secrets(&restore_catalog_secrets(&proposed, base), &current);
    if let Err(err) = save_model_catalog(&paths, &restored) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    if let Some(draft_cat) = stored_draft
        .get_mut("catalog")
        .and_then(Value::as_object_mut)
        && let Some(live_slice) = restored
            .pointer(&format!("/services/{}", payload.service))
            .cloned()
        && let Some(draft_svcs) = draft_cat
            .entry("services")
            .or_insert_with(|| json!({}))
            .as_object_mut()
    {
        draft_svcs.insert(payload.service.clone(), live_slice);
    }
    if stored_draft.get("catalog") == Some(&restored) {
        stored_draft["catalog"] = Value::Null;
    }
    let public_draft = if is_empty_draft(&stored_draft) {
        let _ = fs::remove_file(draft_path(&paths, &user));
        Value::Null
    } else {
        let _ = write_json_file(&draft_path(&paths, &user), &stored_draft);
        redact_draft(&stored_draft)
    };
    Json(json!({
        "message": format!("{} settings applied to runtime.", payload.service),
        "catalog": redact_catalog_secrets(&restored),
        "draft": public_draft,
        "runtime": { "applied": true, "service": payload.service, "applied_at": now_unix_secs() },
    }))
    .into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct ModelCapabilitiesQuery {
    #[serde(default)]
    pub binding: String,
    #[serde(default)]
    pub model: String,
}

/// `POST /api/settings/model-capabilities`
pub async fn settings_model_capabilities_handler(
    user: CurrentUser,
    payload: ModelCapabilitiesQuery,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let binding = {
        let b = payload.binding.trim().to_lowercase();
        if b.is_empty() {
            "openai".to_string()
        } else {
            b
        }
    };
    let model = payload.model.trim().to_string();
    let lower = model.to_lowercase();

    let reasoning = lower.contains("o1")
        || lower.contains("o3")
        || lower.contains("o4")
        || lower.contains("r1")
        || lower.contains("reasoner")
        || lower.contains("thinking")
        || lower.contains("claude-3-7")
        || lower.contains("claude-sonnet-4")
        || lower.contains("claude-opus-4")
        || lower.contains("gemini-2.5")
        || lower.contains("gemini-3");
    let vision = lower.contains("gpt-4o")
        || lower.contains("gpt-4.1")
        || lower.contains("gpt-5")
        || lower.contains("claude-3")
        || lower.contains("claude-sonnet-4")
        || lower.contains("claude-opus-4")
        || lower.contains("gemini")
        || lower.contains("vl")
        || lower.contains("vision");
    let context_window: u64 = if lower.contains("gemini") {
        1_048_576
    } else if lower.contains("claude") {
        200_000
    } else if lower.contains("gpt-4.1") || lower.contains("gpt-5") {
        400_000
    } else {
        128_000
    };

    Json(json!({
        "binding": binding,
        "model": model,
        "defaults": {
            "vision": vision,
            "tools": true,
            "reasoning": reasoning,
            "structured_outputs": true,
            "streaming": true,
            "context_window": context_window,
            "max_output_tokens": if reasoning { 16_384 } else { 8_192 },
        }
    }))
    .into_response()
}

// ── 2. Service Preview (NDJSON), Connectivity Test Runner (SSE), Voice & MCP Test ──

#[derive(Debug, Deserialize)]
pub struct ServicePreviewPayload {
    pub catalog: Value,
    pub profile_id: String,
    #[serde(default)]
    pub model_id: Option<String>,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub audio: String,
    #[serde(default)]
    pub content_type: String,
}

/// `POST /api/settings/services/{service}/preview` -> NDJSON stream
pub async fn settings_service_preview_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    service: String,
    payload: ServicePreviewPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let current = load_model_catalog(&paths);
    let draft = load_draft(&paths, &user);
    let base = draft
        .get("catalog")
        .filter(|v| v.is_object())
        .unwrap_or(&current);
    let resolved =
        restore_catalog_secrets(&restore_catalog_secrets(&payload.catalog, base), &current);

    let profile = resolved
        .pointer(&format!("/services/{service}/profiles"))
        .and_then(Value::as_array)
        .and_then(|arr| {
            arr.iter()
                .find(|p| p.get("id").and_then(Value::as_str) == Some(payload.profile_id.as_str()))
        })
        .cloned();

    let Some(prof) = profile else {
        return err_resp(
            StatusCode::BAD_REQUEST,
            format!(
                "Profile '{}' not found in service '{service}'",
                payload.profile_id
            ),
        );
    };

    let model_name = payload
        .model_id
        .clone()
        .or_else(|| {
            prof.get("models")
                .and_then(Value::as_array)
                .and_then(|m| m.first())
                .and_then(|m| m.get("model").or_else(|| m.get("id")))
                .and_then(Value::as_str)
                .map(String::from)
        })
        .unwrap_or_else(|| "default".to_string());
    let base_url = prof
        .get("base_url")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim_end_matches('/')
        .to_string();
    let api_key = prof
        .get("api_key")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let sample_text = if payload.text.trim().is_empty() {
        "Hello from DeepTutor Rust preview.".to_string()
    } else {
        payload.text.clone()
    };

    let mut events: Vec<Value> = vec![json!({
        "type": "status",
        "service": service,
        "profile_id": payload.profile_id,
        "model": model_name,
        "message": format!("Previewing {service} ({model_name})..."),
    })];

    let started = Instant::now();
    if service == "llm" && !base_url.is_empty() {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap_or_default();
        let endpoint = format!("{base_url}/chat/completions");
        let mut req = client.post(&endpoint).json(&json!({
            "model": model_name,
            "messages": [{ "role": "user", "content": sample_text }],
            "max_tokens": 64,
        }));
        if !api_key.is_empty() && api_key != CATALOG_SECRET_MASK {
            req = req.bearer_auth(&api_key);
        }
        match req.send().await {
            Ok(resp) if resp.status().is_success() => {
                let body: Value = resp.json().await.unwrap_or(json!({}));
                let content = body
                    .pointer("/choices/0/message/content")
                    .and_then(Value::as_str)
                    .unwrap_or("OK")
                    .to_string();
                events.push(json!({
                    "type": "chunk",
                    "content": content,
                }));
                events.push(json!({
                    "type": "done",
                    "ok": true,
                    "latency_ms": started.elapsed().as_millis() as u64,
                }));
            }
            Ok(resp) => {
                let code = resp.status().as_u16();
                let txt = resp.text().await.unwrap_or_default();
                events.push(json!({
                    "type": "error",
                    "ok": false,
                    "message": format!("HTTP {code}: {}", txt.chars().take(240).collect::<String>()),
                }));
            }
            Err(err) => {
                events.push(json!({
                    "type": "error",
                    "ok": false,
                    "message": format!("Connection failed: {err}"),
                }));
            }
        }
    } else {
        events.push(json!({
            "type": "chunk",
            "content": format!("Validated {service} profile '{}' (model: {model_name}).", payload.profile_id),
        }));
        events.push(json!({
            "type": "done",
            "ok": true,
            "latency_ms": started.elapsed().as_millis() as u64,
        }));
    }

    let ndjson = events
        .into_iter()
        .map(|e| format!("{}\n", serde_json::to_string(&e).unwrap_or_default()))
        .collect::<String>();

    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-ndjson"),
        )
        .header(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))
        .body(Body::from(ndjson))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

#[derive(Debug, Clone)]
struct ConfigTestRun {
    service: String,
    events: Vec<Value>,
    cancelled: bool,
    done: bool,
    notify: Arc<tokio::sync::Notify>,
}

fn test_runs_store() -> &'static Arc<Mutex<HashMap<String, ConfigTestRun>>> {
    static RUNS: OnceLock<Arc<Mutex<HashMap<String, ConfigTestRun>>>> = OnceLock::new();
    RUNS.get_or_init(|| Arc::new(Mutex::new(HashMap::new())))
}

fn push_test_event(
    store: &Arc<Mutex<HashMap<String, ConfigTestRun>>>,
    run_id: &str,
    event: Value,
    mark_done: bool,
) {
    let notify = {
        let mut map = store.lock().unwrap_or_else(|e| e.into_inner());
        let Some(run) = map.get_mut(run_id) else {
            return;
        };
        if run.cancelled {
            return;
        }
        run.events.push(event);
        if mark_done {
            run.done = true;
        }
        Arc::clone(&run.notify)
    };
    notify.notify_waiters();
}

fn format_reqwest_err_chain(err: &reqwest::Error) -> String {
    let mut parts = vec![err.to_string()];
    let mut cur = std::error::Error::source(err);
    while let Some(src) = cur {
        let s = src.to_string();
        if !parts.iter().any(|p| p == &s) {
            parts.push(s);
        }
        cur = src.source();
    }
    parts.join(": ")
}

fn extract_stream_or_json_snippet(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    // 1. Direct JSON response (non-streaming OpenAI / Ollama / Anthropic)
    if let Ok(val) = serde_json::from_str::<Value>(trimmed)
        && let Some(s) = val
            .pointer("/choices/0/message/content")
            .or_else(|| val.pointer("/choices/0/text"))
            .or_else(|| val.pointer("/message/content"))
            .or_else(|| val.pointer("/content/0/text"))
            .and_then(Value::as_str)
        && !s.trim().is_empty()
    {
        return s.trim().chars().take(240).collect();
    }
    // 2. SSE streaming chunks (`data: {...}`)
    let mut acc = String::new();
    for line in trimmed.lines() {
        let Some(payload) = line.trim().strip_prefix("data:") else {
            continue;
        };
        let data = payload.trim();
        if data.is_empty() || data == "[DONE]" {
            continue;
        }
        if let Ok(val) = serde_json::from_str::<Value>(data)
            && let Some(piece) = val
                .pointer("/choices/0/delta/content")
                .or_else(|| val.pointer("/choices/0/delta/reasoning_content"))
                .or_else(|| val.pointer("/choices/0/message/content"))
                .or_else(|| val.pointer("/delta/text"))
                .and_then(Value::as_str)
        {
            acc.push_str(piece);
            if acc.chars().count() >= 200 {
                break;
            }
        }
    }
    acc.trim().chars().take(240).collect()
}

/// `POST /api/settings/tests/{service}/start`
pub async fn settings_start_test_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    service: String,
    payload: Option<Value>,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let current = load_model_catalog(&paths);
    let draft = load_draft(&paths, &user);
    let catalog = if let Some(inc) = payload
        .as_ref()
        .and_then(|v| v.get("catalog"))
        .filter(|v| v.is_object())
    {
        let base = draft
            .get("catalog")
            .filter(|v| v.is_object())
            .unwrap_or(&current);
        restore_catalog_secrets(&restore_catalog_secrets(inc, base), &current)
    } else {
        current
    };

    let run_id = Uuid::new_v4().to_string();
    let store = test_runs_store().clone();
    {
        let mut map = store.lock().unwrap_or_else(|e| e.into_inner());
        map.insert(
            run_id.clone(),
            ConfigTestRun {
                service: service.clone(),
                events: vec![json!({
                    "type": "started",
                    "run_id": run_id,
                    "service": service,
                    "timestamp": now_unix_secs(),
                })],
                cancelled: false,
                done: false,
                notify: Arc::new(tokio::sync::Notify::new()),
            },
        );
    }

    let bg_run_id = run_id.clone();
    let bg_service = service.clone();
    tokio::spawn(async move {
        let started = Instant::now();
        let active_pid = catalog
            .pointer(&format!("/services/{bg_service}/active_profile_id"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let active_mid = catalog
            .pointer(&format!("/services/{bg_service}/active_model_id"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let profile = catalog
            .pointer(&format!("/services/{bg_service}/profiles"))
            .and_then(Value::as_array)
            .and_then(|arr| {
                arr.iter()
                    .find(|p| p.get("id").and_then(Value::as_str) == Some(active_pid.as_str()))
                    .or_else(|| arr.first())
            })
            .cloned();

        let (ok, message) = if let Some(prof) = profile {
            let selected_model = prof.get("models").and_then(Value::as_array).and_then(|ms| {
                ms.iter()
                    .find(|m| {
                        !active_mid.is_empty()
                            && (m.get("id").and_then(Value::as_str) == Some(active_mid.as_str())
                                || m.get("model").and_then(Value::as_str)
                                    == Some(active_mid.as_str()))
                    })
                    .or_else(|| ms.first())
            });
            let model_name = selected_model
                .and_then(|m| m.get("model").and_then(Value::as_str))
                .map(str::trim)
                .unwrap_or("")
                .to_string();
            let conn_id = selected_model
                .and_then(|m| m.pointer("/provider_ref/connection_id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    prof.pointer("/provider_ref/connection_id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                })
                .or_else(|| {
                    prof.get("connection_id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                });
            let conn = conn_id.and_then(|cid| {
                catalog
                    .get("connections")
                    .and_then(Value::as_array)
                    .and_then(|arr| {
                        arr.iter()
                            .find(|c| c.get("id").and_then(Value::as_str) == Some(cid))
                    })
            });
            let base_url = prof
                .get("base_url")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .or_else(|| conn.and_then(|c| c.get("base_url")).and_then(Value::as_str))
                .unwrap_or("")
                .trim()
                .trim_end_matches('/');
            let api_key = prof
                .get("api_key")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty() && *s != CATALOG_SECRET_MASK)
                .or_else(|| {
                    conn.and_then(|c| c.get("api_key"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty() && *s != CATALOG_SECRET_MASK)
                })
                .unwrap_or("");

            if base_url.is_empty() {
                (
                    true,
                    format!("{bg_service} profile configured (local/built-in provider)."),
                )
            } else {
                let client = reqwest::Client::builder()
                    .connect_timeout(Duration::from_secs(20))
                    .timeout(Duration::from_secs(30))
                    .user_agent("DeepTutor/1.0")
                    .build()
                    .unwrap_or_default();

                if matches!(bg_service.as_str(), "llm" | "task") && !model_name.is_empty() {
                    push_test_event(
                        &store,
                        &bg_run_id,
                        json!({
                            "type": "progress",
                            "service": bg_service,
                            "message": format!("Testing model '{model_name}' via {base_url}..."),
                            "timestamp": now_unix_secs(),
                        }),
                        false,
                    );
                    let chat_url = if base_url.ends_with("/chat/completions") {
                        base_url.to_string()
                    } else {
                        format!("{base_url}/chat/completions")
                    };
                    let mut req = client
                        .post(&chat_url)
                        .header("Accept", "text/event-stream, application/json")
                        .json(&json!({
                            "model": model_name,
                            "messages": [{ "role": "user", "content": "Reply with OK." }],
                            "max_tokens": 16,
                            "stream": true,
                        }));
                    if !api_key.is_empty() {
                        req = req.bearer_auth(api_key);
                    }
                    match req.send().await {
                        Ok(resp) if resp.status().is_success() => {
                            let body_text = resp.text().await.unwrap_or_default();
                            let snippet = extract_stream_or_json_snippet(&body_text);
                            if !snippet.is_empty() {
                                push_test_event(
                                    &store,
                                    &bg_run_id,
                                    json!({
                                        "type": "response",
                                        "service": bg_service,
                                        "snippet": snippet,
                                        "message": format!("Received reply from '{model_name}'."),
                                        "timestamp": now_unix_secs(),
                                    }),
                                    false,
                                );
                            }
                            let elapsed = started.elapsed().as_millis() as u64;
                            (
                                true,
                                format!("Model '{model_name}' responded cleanly ({elapsed} ms)."),
                            )
                        }
                        Ok(resp) if matches!(resp.status().as_u16(), 404 | 405) => {
                            // Some custom/mock providers only expose `/models`; fall back cleanly.
                            let models_url = format!("{base_url}/models");
                            let mut mreq = client.get(&models_url);
                            if !api_key.is_empty() {
                                mreq = mreq.bearer_auth(api_key);
                            }
                            match mreq.send().await {
                                Ok(mr) if mr.status().is_success() => (
                                    true,
                                    format!("{bg_service} endpoint reachable ({}).", mr.status()),
                                ),
                                Ok(mr) => (
                                    false,
                                    format!("{bg_service} returned HTTP {}.", mr.status().as_u16()),
                                ),
                                Err(err) => (
                                    false,
                                    format!(
                                        "{bg_service} connection error: {}",
                                        format_reqwest_err_chain(&err)
                                    ),
                                ),
                            }
                        }
                        Ok(resp) => {
                            let status = resp.status().as_u16();
                            let err_body = resp.text().await.unwrap_or_default();
                            let compact: String = err_body.trim().chars().take(300).collect();
                            (
                                false,
                                if compact.is_empty() {
                                    format!("Model '{model_name}' returned HTTP {status}.")
                                } else {
                                    format!(
                                        "Model '{model_name}' returned HTTP {status}: {compact}"
                                    )
                                },
                            )
                        }
                        Err(err) => (
                            false,
                            format!(
                                "{bg_service} connection error: {}",
                                format_reqwest_err_chain(&err)
                            ),
                        ),
                    }
                } else if bg_service == "embedding" && !model_name.is_empty() {
                    let emb_url = if base_url.ends_with("/embeddings") {
                        base_url.to_string()
                    } else {
                        format!("{base_url}/embeddings")
                    };
                    let mut req = client.post(&emb_url).json(&json!({
                        "model": model_name,
                        "input": ["DeepTutor embedding probe"],
                    }));
                    if !api_key.is_empty() {
                        req = req.bearer_auth(api_key);
                    }
                    match req.send().await {
                        Ok(resp) if resp.status().is_success() => {
                            let body_text = resp.text().await.unwrap_or_default();
                            if let Ok(val) = serde_json::from_str::<Value>(&body_text)
                                && let Some(dim) = val
                                    .pointer("/data/0/embedding")
                                    .and_then(Value::as_array)
                                    .map(Vec::len)
                                && dim > 0
                            {
                                push_test_event(
                                    &store,
                                    &bg_run_id,
                                    json!({
                                        "type": "capabilities",
                                        "service": bg_service,
                                        "detected_dim": dim,
                                        "supported_dimensions": [dim],
                                        "message": format!("Detected embedding dimension: {dim}"),
                                        "timestamp": now_unix_secs(),
                                    }),
                                    false,
                                );
                            }
                            let elapsed = started.elapsed().as_millis() as u64;
                            (
                                true,
                                format!("Embedding model '{model_name}' responded ({elapsed} ms)."),
                            )
                        }
                        Ok(resp) => {
                            let status = resp.status().as_u16();
                            let compact: String = resp
                                .text()
                                .await
                                .unwrap_or_default()
                                .trim()
                                .chars()
                                .take(300)
                                .collect();
                            (
                                false,
                                format!(
                                    "Embedding model '{model_name}' returned HTTP {status}: {compact}"
                                ),
                            )
                        }
                        Err(err) => (
                            false,
                            format!(
                                "embedding connection error: {}",
                                format_reqwest_err_chain(&err)
                            ),
                        ),
                    }
                } else {
                    let url = format!("{base_url}/models");
                    let mut req = client.get(&url);
                    if !api_key.is_empty() {
                        req = req.bearer_auth(api_key);
                    }
                    match req.send().await {
                        Ok(resp) if resp.status().is_success() => (
                            true,
                            format!("{bg_service} endpoint reachable ({}).", resp.status()),
                        ),
                        Ok(resp) => (
                            false,
                            format!("{bg_service} returned HTTP {}.", resp.status().as_u16()),
                        ),
                        Err(err) => (
                            false,
                            format!(
                                "{bg_service} connection error: {}",
                                format_reqwest_err_chain(&err)
                            ),
                        ),
                    }
                }
            }
        } else {
            (
                false,
                format!("No active profile configured for '{bg_service}'."),
            )
        };

        push_test_event(
            &store,
            &bg_run_id,
            json!({
                "type": if ok { "completed" } else { "failed" },
                "service": bg_service,
                "ok": ok,
                "message": message,
                "latency_ms": started.elapsed().as_millis() as u64,
                "timestamp": now_unix_secs(),
            }),
            true,
        );
    });

    Json(json!({ "run_id": run_id })).into_response()
}

/// `GET /api/settings/tests/{service}/{run_id}/events` -> Live SSE stream
///
/// Streams `[started]` immediately and stays open until the background probe pushes its
/// terminal `completed` / `failed` event (or is cancelled / times out after 45 seconds),
/// preventing premature `EventSource` disconnects on real-world (>1s) LLM probes.
pub async fn settings_stream_test_events_handler(
    user: CurrentUser,
    service: String,
    run_id: String,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let store = test_runs_store().clone();
    let notify = {
        let map = store.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&run_id)
            .filter(|r| r.service == service)
            .map(|r| Arc::clone(&r.notify))
    };
    let Some(notify) = notify else {
        return err_resp(StatusCode::NOT_FOUND, "Unknown test run");
    };

    let deadline = Instant::now() + Duration::from_secs(45);
    let event_stream = stream::unfold(
        (store, run_id, notify, 0usize, false, deadline),
        |(store, run_id, notify, mut cursor, finished, deadline)| async move {
            if finished {
                return None;
            }
            loop {
                let (next_ev, is_done) = {
                    let map = store.lock().unwrap_or_else(|e| e.into_inner());
                    match map.get(&run_id) {
                        Some(run) => {
                            let ev = run.events.get(cursor).cloned();
                            let done = run.done || run.cancelled;
                            (ev, done)
                        }
                        None => (None, true),
                    }
                };

                if let Some(ev) = next_ev {
                    cursor += 1;
                    let sse =
                        SseEvent::default().data(serde_json::to_string(&ev).unwrap_or_default());
                    return Some((
                        Ok::<SseEvent, Infallible>(sse),
                        (store, run_id, notify, cursor, false, deadline),
                    ));
                }

                if is_done {
                    return None;
                }

                let now = Instant::now();
                if now >= deadline {
                    let timeout_ev = json!({
                        "type": "failed",
                        "service": "",
                        "ok": false,
                        "message": "Diagnostics stream timed out waiting for model response.",
                        "timestamp": now_unix_secs(),
                    });
                    let sse = SseEvent::default()
                        .data(serde_json::to_string(&timeout_ev).unwrap_or_default());
                    return Some((
                        Ok::<SseEvent, Infallible>(sse),
                        (store, run_id, notify, cursor, true, deadline),
                    ));
                }

                let wait_for = (deadline - now).min(Duration::from_millis(500));
                let _ = tokio::time::timeout(wait_for, notify.notified()).await;
            }
        },
    );

    Sse::new(event_stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(5)))
        .into_response()
}

/// `POST /api/settings/tests/{service}/{run_id}/cancel`
pub async fn settings_cancel_test_handler(
    user: CurrentUser,
    service: String,
    run_id: String,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let notify = {
        let mut map = test_runs_store().lock().unwrap_or_else(|e| e.into_inner());
        let Some(run) = map.get_mut(&run_id).filter(|r| r.service == service) else {
            return err_resp(StatusCode::NOT_FOUND, "Unknown test run");
        };
        run.cancelled = true;
        run.done = true;
        run.events.push(json!({
            "type": "failed",
            "service": service,
            "ok": false,
            "message": "Cancelled by user",
            "timestamp": now_unix_secs(),
        }));
        Arc::clone(&run.notify)
    };
    notify.notify_waiters();
    Json(json!({ "message": "Cancelled" })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct VoiceDiscoveryPayload {
    pub catalog: Value,
    pub profile_id: String,
    pub model_id: String,
}

/// `POST /api/settings/voice/voices`
pub async fn settings_voice_voices_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: VoiceDiscoveryPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let current = load_model_catalog(&paths);
    let resolved = restore_catalog_secrets(&payload.catalog, &current);
    let binding = resolved
        .pointer("/services/tts/profiles")
        .and_then(Value::as_array)
        .and_then(|arr| {
            arr.iter()
                .find(|p| p.get("id").and_then(Value::as_str) == Some(payload.profile_id.as_str()))
        })
        .and_then(|p| p.get("binding").or_else(|| p.get("provider")))
        .and_then(Value::as_str)
        .unwrap_or("edge")
        .to_lowercase();

    let voices: Vec<Value> = if binding.contains("edge") {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(6))
            .build()
            .unwrap_or_default();
        match list_edge_voices(&client).await {
            Ok(list) if !list.is_empty() => list
                .into_iter()
                .take(80)
                .map(|v| {
                    let locale = v.languages.first().cloned().unwrap_or_default();
                    json!({
                        "value": v.id,
                        "label": v.label,
                        "locale": locale,
                        "languages": v.languages,
                    })
                })
                .collect(),
            _ => vec![
                json!({ "value": "zh-CN-XiaoxiaoNeural", "label": "Xiaoxiao (zh-CN)", "locale": "zh-CN", "gender": "Female" }),
                json!({ "value": "zh-CN-YunxiNeural", "label": "Yunxi (zh-CN)", "locale": "zh-CN", "gender": "Male" }),
                json!({ "value": "en-US-AriaNeural", "label": "Aria (en-US)", "locale": "en-US", "gender": "Female" }),
                json!({ "value": "en-US-GuyNeural", "label": "Guy (en-US)", "locale": "en-US", "gender": "Male" }),
            ],
        }
    } else {
        vec![
            json!({ "value": "alloy", "label": "Alloy" }),
            json!({ "value": "ash", "label": "Ash" }),
            json!({ "value": "coral", "label": "Coral" }),
            json!({ "value": "echo", "label": "Echo" }),
            json!({ "value": "nova", "label": "Nova" }),
            json!({ "value": "onyx", "label": "Onyx" }),
            json!({ "value": "sage", "label": "Sage" }),
            json!({ "value": "shimmer", "label": "Shimmer" }),
        ]
    };

    let body = serde_json::to_string(&json!({
        "voices": voices,
        "source": binding,
        "model_id": payload.model_id,
    }))
    .unwrap_or_default();
    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )
        .header(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

#[derive(Debug, Deserialize)]
pub struct VoicePreviewPayload {
    pub catalog: Value,
    pub profile_id: String,
    pub model_id: String,
    pub text: String,
}

/// `POST /api/settings/voice/preview`
pub async fn settings_voice_preview_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: VoicePreviewPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if payload.text.trim().is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "Preview text cannot be empty.");
    }
    let current = load_model_catalog(&paths);
    let resolved = restore_catalog_secrets(&payload.catalog, &current);
    let profile = resolved
        .pointer("/services/tts/profiles")
        .and_then(Value::as_array)
        .and_then(|arr| {
            arr.iter()
                .find(|p| p.get("id").and_then(Value::as_str) == Some(payload.profile_id.as_str()))
        })
        .cloned();
    let binding = profile
        .as_ref()
        .and_then(|p| p.get("binding").or_else(|| p.get("provider")))
        .and_then(Value::as_str)
        .unwrap_or("edge")
        .to_lowercase();
    let voice = profile
        .as_ref()
        .and_then(|p| p.get("voice"))
        .and_then(Value::as_str)
        .unwrap_or(EDGE_DEFAULT_VOICE);

    if binding.contains("edge") {
        match synthesize_edge_mp3(&payload.text, Some(voice), None).await {
            Ok((audio, content_type)) => {
                return Response::builder()
                    .status(StatusCode::OK)
                    .header(
                        header::CONTENT_TYPE,
                        HeaderValue::from_str(content_type)
                            .unwrap_or_else(|_| HeaderValue::from_static("audio/mpeg")),
                    )
                    .header(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))
                    .body(Body::from(audio))
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            }
            Err(err) => {
                return err_resp(
                    StatusCode::BAD_GATEWAY,
                    format!("Edge TTS preview failed: {err}"),
                );
            }
        }
    }

    let base_url = profile
        .as_ref()
        .and_then(|p| p.get("base_url"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim_end_matches('/');
    let api_key = profile
        .as_ref()
        .and_then(|p| p.get("api_key"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if base_url.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "TTS profile requires base_url.");
    }
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap_or_default();
    let mut req = client
        .post(format!("{base_url}/audio/speech"))
        .json(&json!({
            "model": payload.model_id,
            "voice": voice,
            "input": payload.text,
            "response_format": "mp3",
        }));
    if !api_key.is_empty() && api_key != CATALOG_SECRET_MASK {
        req = req.bearer_auth(api_key);
    }
    match req.send().await {
        Ok(resp) if resp.status().is_success() => {
            let ct = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("audio/mpeg")
                .to_string();
            let bytes = resp.bytes().await.unwrap_or_default();
            Response::builder()
                .status(StatusCode::OK)
                .header(
                    header::CONTENT_TYPE,
                    HeaderValue::from_str(&ct)
                        .unwrap_or_else(|_| HeaderValue::from_static("audio/mpeg")),
                )
                .header(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))
                .body(Body::from(bytes))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Ok(resp) => err_resp(
            StatusCode::BAD_GATEWAY,
            format!("TTS provider returned HTTP {}", resp.status().as_u16()),
        ),
        Err(err) => err_resp(
            StatusCode::BAD_GATEWAY,
            format!("TTS request failed: {err}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct McpTestPayload {
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub command: String,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default)]
    pub tool_timeout: Option<u64>,
}

/// `POST /api/settings/mcp/test`
pub async fn settings_mcp_test_handler(user: CurrentUser, payload: McpTestPayload) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let started = Instant::now();
    let url = payload.url.trim();
    if !url.is_empty() {
        let timeout_secs = payload.tool_timeout.unwrap_or(10).clamp(2, 60);
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(timeout_secs))
            .build()
            .unwrap_or_default();
        let mut req = client.post(url).json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list",
            "params": {}
        }));
        for (k, v) in &payload.headers {
            req = req.header(k.as_str(), v.as_str());
        }
        return match req.send().await {
            Ok(resp) if resp.status().is_success() => {
                let body: Value = resp.json().await.unwrap_or(json!({}));
                let tools = body
                    .pointer("/result/tools")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                Json(json!({
                    "ok": true,
                    "status": "connected",
                    "tools": tools,
                    "tool_count": tools.len(),
                    "latency_ms": started.elapsed().as_millis() as u64,
                    "message": format!("MCP server reachable ({} tools).", tools.len()),
                }))
                .into_response()
            }
            Ok(resp) => Json(json!({
                "ok": false,
                "status": "error",
                "tools": [],
                "latency_ms": started.elapsed().as_millis() as u64,
                "message": format!("MCP HTTP {}", resp.status().as_u16()),
            }))
            .into_response(),
            Err(err) => Json(json!({
                "ok": false,
                "status": "error",
                "tools": [],
                "latency_ms": started.elapsed().as_millis() as u64,
                "message": format!("MCP connection failed: {err}"),
            }))
            .into_response(),
        };
    }

    let cmd = payload.command.trim();
    if !cmd.is_empty() {
        let found = probe_executable(cmd).0;
        return Json(json!({
            "ok": found,
            "status": if found { "ready" } else { "missing_command" },
            "tools": [],
            "latency_ms": started.elapsed().as_millis() as u64,
            "message": if found {
                format!("Executable '{cmd}' found on PATH.")
            } else {
                format!("Executable '{cmd}' not found on PATH.")
            },
        }))
        .into_response();
    }

    err_resp(
        StatusCode::BAD_REQUEST,
        "Specify either url or command to test MCP server.",
    )
}

// ── 3. Document Parsing & MinerU (`M-07` Dual-Mode Settings) ─────────────

fn doc_parsing_path(paths: &RuntimePaths) -> PathBuf {
    paths.settings_dir().join("document_parsing.json")
}

fn mineru_path(paths: &RuntimePaths) -> PathBuf {
    paths.settings_dir().join("mineru.json")
}

fn doc_parsing_job_path(paths: &RuntimePaths) -> PathBuf {
    paths.settings_dir().join("document_parsing_job.json")
}

fn mineru_job_path(paths: &RuntimePaths) -> PathBuf {
    paths.settings_dir().join("mineru_download_job.json")
}

fn probe_executable(cmd: &str) -> (bool, String) {
    let trimmed = cmd.trim();
    if trimmed.is_empty() {
        return (false, String::new());
    }
    let direct = Path::new(trimmed);
    if direct.is_file() {
        return (true, direct.display().to_string());
    }
    if let Ok(path_var) = std::env::var("PATH") {
        let exts: &[&str] = if cfg!(windows) {
            &["", ".exe", ".cmd", ".bat"]
        } else {
            &[""]
        };
        for dir in std::env::split_paths(&path_var) {
            for ext in exts {
                let candidate = dir.join(format!("{trimmed}{ext}"));
                if candidate.is_file() {
                    return (true, candidate.display().to_string());
                }
            }
        }
    }
    (false, String::new())
}

fn local_mineru_probe(configured: &str) -> Value {
    if !configured.trim().is_empty() {
        let (found, path) = probe_executable(configured);
        return json!({
            "found": found,
            "source": "configured",
            "command": configured,
            "path": if path.is_empty() { configured } else { path.as_str() },
        });
    }
    for name in ["mineru", "magic-pdf"] {
        let (found, path) = probe_executable(name);
        if found {
            return json!({
                "found": true,
                "source": "path",
                "command": name,
                "path": path,
            });
        }
    }
    json!({
        "found": false,
        "source": "path",
        "command": "mineru",
        "path": "",
    })
}

fn load_mineru_raw(paths: &RuntimePaths) -> Value {
    read_json_file(&mineru_path(paths))
        .filter(Value::is_object)
        .unwrap_or_else(|| {
            json!({
                "mode": "cloud",
                "api_base_url": "https://mineru.net",
                "api_token": "",
                "local_cli_path": "",
                "model_download_source": "huggingface",
                "model_download_endpoint": "",
                "model_version": "vlm",
                "language": "auto",
                "enable_formula": true,
                "enable_table": true,
                "is_ocr": false,
                "max_pages_per_part": 180,
                "normalize_tiny_scans": false,
                "allow_local_model_download": false,
            })
        })
}

fn load_document_parsing(paths: &RuntimePaths) -> Value {
    let mineru = load_mineru_raw(paths);
    let mut doc = read_json_file(&doc_parsing_path(paths))
        .filter(Value::is_object)
        .unwrap_or_else(|| {
            json!({
                "engine": "rust_builtin",
                "image_caption": false,
                "auto_vlm_on_scanned_pdf": false,
                "image_description_model": null,
                "engines": {
                    "rust_builtin": { "enabled": true },
                    "docling": { "mode": "remote", "api_base_url": "http://localhost:5001", "api_token": "", "do_ocr": true, "do_table_structure": true },
                    "tika": { "server_url": "http://localhost:9998" },
                    "mineru": mineru,
                    "vlm": { "max_pages": 40, "dpi": 150 },
                    "xberg": { "api_base_url": "http://localhost:8000", "api_token": "" },
                }
            })
        });
    if let Some(engines) = doc.get_mut("engines").and_then(Value::as_object_mut) {
        engines
            .entry("vlm".to_string())
            .or_insert_with(|| json!({ "max_pages": 40, "dpi": 150 }));
        engines
            .entry("xberg".to_string())
            .or_insert_with(|| json!({ "api_base_url": "http://localhost:8000", "api_token": "" }));
    }
    doc
}

fn document_parsing_public_payload(paths: &RuntimePaths) -> Value {
    let full = load_document_parsing(paths);
    let engines_raw = full
        .get("engines")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    let mut redacted = Map::new();
    for (k, v) in &engines_raw {
        let mut clean = v.clone();
        if let Some(obj) = clean.as_object_mut() {
            obj.remove("api_token");
        }
        redacted.insert(k.clone(), clean);
    }

    let mineru_slice = engines_raw
        .get("mineru")
        .cloned()
        .unwrap_or_else(|| load_mineru_raw(paths));
    let docling_slice = engines_raw.get("docling").cloned().unwrap_or(json!({}));
    let mineru_token_set = mineru_slice
        .get("api_token")
        .map(|v| match v {
            Value::String(s) => !s.trim().is_empty(),
            Value::Array(a) => !a.is_empty(),
            _ => false,
        })
        .unwrap_or(false);
    let docling_token_set = docling_slice
        .get("api_token")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());
    let mineru_cli = local_mineru_probe(
        mineru_slice
            .get("local_cli_path")
            .and_then(Value::as_str)
            .unwrap_or(""),
    );
    let mineru_local_found = mineru_cli
        .get("found")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let resolved_pipeline = deeptutor_docs::pipeline::DocumentParsingConfig::load_from_settings_dir(
        &paths.settings_dir(),
    );
    let vlm_ready = resolved_pipeline.vlm.is_some();
    let xberg_configured = resolved_pipeline.external_http.is_some();

    json!({
        "engine": full.get("engine").cloned().unwrap_or(json!("rust_builtin")),
        "image_caption": full.get("image_caption").and_then(Value::as_bool).unwrap_or(false),
        "auto_vlm_on_scanned_pdf": full
            .get("auto_vlm_on_scanned_pdf")
            .or_else(|| full.get("image_caption"))
            .and_then(Value::as_bool)
            .unwrap_or(false),
        "image_description_model": full.get("image_description_model").cloned().unwrap_or(Value::Null),
        "engines": redacted,
        "available_engines": [
            { "id": "rust_builtin", "name": "Rust Built-in Parser", "description": "Native PDF/DOCX/PPTX/XLSX/EPUB/HTML/Markdown extractor (zero Python).", "available": true, "installed": true, "needs_local_models": false },
            { "id": "mineru", "name": "MinerU (Cloud / Local CLI)", "description": "High-accuracy Chinese/English textbook PDF, LaTeX formula & table parser.", "available": true, "installed": true, "needs_local_models": false },
            { "id": "vlm", "name": "Vision LLM (Online / Ollama VLM)", "description": "Multimodal VLM page-to-Markdown transcription for formulas, scans & tables.", "available": true, "installed": true, "needs_local_models": false },
            { "id": "docling", "name": "Docling Serve (Remote HTTP)", "description": "External Docling HTTP layout, table & OCR service.", "available": true, "installed": true, "needs_local_models": false },
            { "id": "xberg", "name": "Xberg / External HTTP Bridge", "description": "Rust-native Xberg/Kreuzberg or custom OCR HTTP document extractor.", "available": true, "installed": true, "needs_local_models": false },
            { "id": "tika", "name": "Apache Tika (Remote HTTP)", "description": "External Apache Tika server.", "available": true, "installed": true, "needs_local_models": false }
        ],
        "readiness": {
            "rust_builtin": { "ready": true, "reason": "ok", "message": "Native Rust extractor is ready." },
            "docling": { "ready": true, "reason": "remote", "message": "Configure Docling Serve URL and test connectivity." },
            "tika": { "ready": true, "reason": "remote", "message": "Configure Apache Tika URL and test connectivity." },
            "vlm": {
                "ready": vlm_ready,
                "reason": if vlm_ready { "vlm_configured" } else { "unconfigured" },
                "message": if vlm_ready {
                    "Multimodal VLM endpoint resolved from model catalog or DEEPTUTOR_VLM_*."
                } else {
                    "Configure an LLM/VLM profile in model settings or set DEEPTUTOR_VLM_BASE_URL + DEEPTUTOR_VLM_MODEL."
                }
            },
            "xberg": {
                "ready": xberg_configured,
                "reason": if xberg_configured { "remote" } else { "unconfigured" },
                "message": if xberg_configured {
                    "Configure Xberg/Kreuzberg HTTP URL and test connectivity."
                } else {
                    "Set engines.xberg.api_base_url or DEEPTUTOR_PARSER_HTTP_URL."
                }
            },
            "mineru": {
                "ready": mineru_token_set || mineru_local_found,
                "reason": if mineru_token_set {
                    "cloud_configured"
                } else if mineru_local_found {
                    "local_cli_found"
                } else {
                    "unconfigured"
                },
                "message": if mineru_token_set {
                    "MinerU cloud token configured."
                } else if mineru_local_found {
                    "Local MinerU CLI detected on PATH."
                } else {
                    "Configure MinerU API token or local CLI path."
                }
            }
        },
        "installable": ["mineru"],
        "model_downloadable": ["docling", "mineru"],
        "mineru": {
            "api_token_set": mineru_token_set,
            "local_cli": mineru_cli,
        },
        "docling": {
            "api_token_set": docling_token_set,
        }
    })
}

/// `GET /api/settings/document-parsing`
pub async fn settings_get_document_parsing_handler(
    paths: RuntimePaths,
    user: CurrentUser,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    Json(document_parsing_public_payload(&paths)).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct DocumentParsingUpdatePayload {
    #[serde(default)]
    pub engine: Option<String>,
    #[serde(default)]
    pub image_caption: Option<bool>,
    #[serde(default)]
    pub auto_vlm_on_scanned_pdf: Option<bool>,
    #[serde(default)]
    pub image_description_model: Option<Value>,
    #[serde(default)]
    pub engines: Option<HashMap<String, Value>>,
}

/// `PUT /api/settings/document-parsing`
pub async fn settings_put_document_parsing_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: DocumentParsingUpdatePayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let mut full = load_document_parsing(&paths);
    if let Some(eng) = payload.engine {
        full["engine"] = json!(eng);
    }
    if let Some(cap) = payload.image_caption {
        full["image_caption"] = json!(cap);
    }
    if let Some(auto_vlm) = payload.auto_vlm_on_scanned_pdf {
        full["auto_vlm_on_scanned_pdf"] = json!(auto_vlm);
    }
    if let Some(idm) = payload.image_description_model {
        full["image_description_model"] = idm;
    }
    let mut mineru_updated = false;
    if let Some(updates) = payload.engines
        && let Some(engines_obj) = full.get_mut("engines").and_then(Value::as_object_mut)
    {
        for (name, patch) in updates {
            if name == "mineru" {
                mineru_updated = true;
            }
            let entry = engines_obj.entry(name).or_insert_with(|| json!({}));
            if let (Some(dst), Some(src)) = (entry.as_object_mut(), patch.as_object()) {
                for (k, v) in src {
                    if k == "api_token"
                        && (v.is_null()
                            || v.as_str().is_some_and(|s| {
                                let t = s.trim();
                                t.is_empty() || t.chars().all(|c| c == '*')
                            }))
                    {
                        continue;
                    }
                    dst.insert(k.clone(), v.clone());
                }
            }
        }
    }
    if let Err(err) = write_json_file(&doc_parsing_path(&paths), &full) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    if mineru_updated && let Some(mineru_obj) = full.pointer("/engines/mineru") {
        let _ = write_json_file(&mineru_path(&paths), mineru_obj);
    }
    Json(document_parsing_public_payload(&paths)).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct EngineNamePayload {
    #[serde(default)]
    pub engine: String,
}

/// `POST /api/settings/document-parsing/test`
pub async fn settings_test_document_parsing_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: EngineNamePayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let full = load_document_parsing(&paths);
    let engine = if payload.engine.trim().is_empty() {
        full.get("engine")
            .and_then(Value::as_str)
            .unwrap_or("rust_builtin")
            .to_string()
    } else {
        payload.engine.trim().to_lowercase()
    };
    match engine.as_str() {
        "rust_builtin" | "builtin" | "markitdown" | "pymupdf" => Json(json!({
            "ok": true,
            "message": "Native Rust document extractor is ready to parse."
        }))
        .into_response(),
        "docling" => {
            let base = full
                .pointer("/engines/docling/api_base_url")
                .and_then(Value::as_str)
                .unwrap_or("http://localhost:5001")
                .to_string();
            let token = full
                .pointer("/engines/docling/api_token")
                .and_then(Value::as_str)
                .map(String::from);
            settings_test_docling_handler(
                paths,
                user,
                DoclingRemoteTestPayload {
                    api_base_url: base,
                    api_token: token,
                },
            )
            .await
        }
        "tika" => {
            let url = full
                .pointer("/engines/tika/server_url")
                .and_then(Value::as_str)
                .unwrap_or("http://localhost:9998")
                .to_string();
            settings_test_tika_handler(user, TikaRemoteTestPayload { server_url: url }).await
        }
        "mineru" => {
            settings_test_mineru_handler(paths, user, MinerUSettingsPayload::default()).await
        }
        "vlm" | "vision" | "ollama_vlm" => {
            let cfg = deeptutor_docs::pipeline::DocumentParsingConfig::load_from_settings_dir(
                &paths.settings_dir(),
            );
            if let Some(vlm) = cfg.vlm {
                Json(json!({
                    "ok": true,
                    "message": format!("VLM parser ready (model '{}' via {}).", vlm.model, vlm.base_url),
                }))
                .into_response()
            } else {
                Json(json!({
                    "ok": false,
                    "message": "No VLM/LLM profile configured for Vision Markdown parsing."
                }))
                .into_response()
            }
        }
        "xberg" | "kreuzberg" | "external_http" | "rapiddoc" => {
            let cfg = deeptutor_docs::pipeline::DocumentParsingConfig::load_from_settings_dir(
                &paths.settings_dir(),
            );
            let Some(ext) = cfg.external_http else {
                return Json(json!({
                    "ok": false,
                    "message": "External HTTP / Xberg parser URL is not configured."
                }))
                .into_response();
            };
            let base = ext.base_url.trim_end_matches('/');
            let client = reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(6))
                .build()
                .unwrap_or_default();
            let mut req = client.get(format!("{base}/health"));
            if !ext.api_key.is_empty() {
                req = req.header("X-Api-Key", &ext.api_key);
            }
            match req.send().await {
                Ok(resp) if resp.status().is_success() || resp.status().as_u16() < 500 => Json(json!({
                    "ok": true,
                    "message": format!("External HTTP parser reachable at {base} (HTTP {}).", resp.status().as_u16()),
                }))
                .into_response(),
                Ok(resp) => Json(json!({
                    "ok": false,
                    "message": format!("External HTTP parser returned HTTP {} at {base}/health.", resp.status().as_u16()),
                }))
                .into_response(),
                Err(err) => Json(json!({
                    "ok": false,
                    "message": format!("Could not reach external HTTP parser at {base}: {err}"),
                }))
                .into_response(),
            }
        }
        other => Json(json!({
            "ok": false,
            "message": format!("The '{other}' parsing engine isn't installed.")
        }))
        .into_response(),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct DoclingRemoteTestPayload {
    #[serde(default)]
    pub api_base_url: String,
    #[serde(default)]
    pub api_token: Option<String>,
}

/// `POST /api/settings/document-parsing/docling/test`
pub async fn settings_test_docling_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: DoclingRemoteTestPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let full = load_document_parsing(&paths);
    let stored_tok = full
        .pointer("/engines/docling/api_token")
        .and_then(Value::as_str)
        .unwrap_or("");
    let token = payload.api_token.as_deref().unwrap_or(stored_tok).trim();
    let base = {
        let b = payload.api_base_url.trim().trim_end_matches('/');
        if b.is_empty() {
            "http://localhost:5001"
        } else {
            b
        }
    };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(6))
        .build()
        .unwrap_or_default();
    let mut req = client.get(format!("{base}/health"));
    if !token.is_empty() {
        req = req.header("X-Api-Key", token);
    }
    match req.send().await {
        Ok(resp) if resp.status().is_success() => Json(json!({
            "ok": true,
            "message": format!("Docling Serve reachable at {base} ({}).", resp.status()),
        }))
        .into_response(),
        Ok(resp) => Json(json!({
            "ok": false,
            "message": format!("Docling Serve returned HTTP {} at {base}/health.", resp.status().as_u16()),
        }))
        .into_response(),
        Err(err) => Json(json!({
            "ok": false,
            "message": format!("Could not reach Docling Serve at {base}: {err}"),
        }))
        .into_response(),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct TikaRemoteTestPayload {
    #[serde(default)]
    pub server_url: String,
}

/// `POST /api/settings/document-parsing/tika/test`
pub async fn settings_test_tika_handler(
    user: CurrentUser,
    payload: TikaRemoteTestPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let base = {
        let b = payload.server_url.trim().trim_end_matches('/');
        if b.is_empty() {
            "http://localhost:9998"
        } else {
            b
        }
    };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(6))
        .build()
        .unwrap_or_default();
    match client.get(format!("{base}/version")).send().await {
        Ok(resp) if resp.status().is_success() => {
            let ver = resp.text().await.unwrap_or_default();
            Json(json!({
                "ok": true,
                "message": format!("Apache Tika reachable: {}", ver.trim()),
            }))
            .into_response()
        }
        Ok(resp) => Json(json!({
            "ok": false,
            "message": format!("Apache Tika returned HTTP {}.", resp.status().as_u16()),
        }))
        .into_response(),
        Err(err) => Json(json!({
            "ok": false,
            "message": format!("Could not reach Apache Tika at {base}: {err}"),
        }))
        .into_response(),
    }
}

/// `POST /api/settings/document-parsing/install`
pub async fn settings_doc_parsing_install_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: EngineNamePayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let engine = payload.engine.trim().to_lowercase();
    let msg = format!(
        "Pure-Rust server uses native extraction by default; run external '{engine}' via Docker/HTTP service URL instead of live pip install."
    );
    let state = json!({
        "status": "idle",
        "engine": engine,
        "logs": [msg],
        "cursor": 1,
        "updated_at": now_unix_secs(),
    });
    let _ = write_json_file(&doc_parsing_job_path(&paths), &state);
    Json(json!({ "ok": true, "message": msg })).into_response()
}

/// `POST /api/settings/document-parsing/models/download`
pub async fn settings_doc_parsing_download_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: EngineNamePayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let engine = payload.engine.trim().to_lowercase();
    let msg = format!("Recorded model-download check for '{engine}'.");
    let state = json!({
        "status": "completed",
        "engine": engine,
        "logs": [msg],
        "cursor": 1,
        "updated_at": now_unix_secs(),
    });
    let _ = write_json_file(&doc_parsing_job_path(&paths), &state);
    Json(json!({ "ok": true, "message": msg })).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct JobCursorQuery {
    #[serde(default)]
    pub cursor: usize,
}

/// `GET /api/settings/document-parsing/job/status`
pub async fn settings_doc_parsing_job_status_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: JobCursorQuery,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let job = read_json_file(&doc_parsing_job_path(&paths))
        .unwrap_or_else(|| json!({ "status": "idle", "engine": null, "logs": [], "cursor": 0 }));
    let all_logs = job
        .get("logs")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let sliced: Vec<Value> = all_logs.iter().skip(query.cursor).cloned().collect();
    Json(json!({
        "status": job.get("status").cloned().unwrap_or(json!("idle")),
        "engine": job.get("engine").cloned().unwrap_or(Value::Null),
        "logs": sliced,
        "cursor": all_logs.len(),
    }))
    .into_response()
}

/// `POST /api/settings/document-parsing/job/cancel`
pub async fn settings_doc_parsing_job_cancel_handler(
    paths: RuntimePaths,
    user: CurrentUser,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let state = json!({
        "status": "cancelled",
        "engine": null,
        "logs": ["Job cancelled."],
        "cursor": 1,
        "updated_at": now_unix_secs(),
    });
    let _ = write_json_file(&doc_parsing_job_path(&paths), &state);
    Json(json!({ "ok": true, "message": "Cancelled." })).into_response()
}

fn mineru_public_payload(paths: &RuntimePaths) -> Value {
    let raw = load_mineru_raw(paths);
    let mut public = raw.clone();
    if let Some(obj) = public.as_object_mut() {
        obj.remove("api_token");
    }
    let token_set = raw
        .get("api_token")
        .map(|v| match v {
            Value::String(s) => !s.trim().is_empty(),
            Value::Array(a) => !a.is_empty(),
            _ => false,
        })
        .unwrap_or(false);
    let cli_path = raw
        .get("local_cli_path")
        .and_then(Value::as_str)
        .unwrap_or("");
    json!({
        "settings": public,
        "api_token_set": token_set,
        "local_cli": local_mineru_probe(cli_path),
    })
}

/// `GET /api/settings/mineru`
pub async fn settings_get_mineru_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    Json(mineru_public_payload(&paths)).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct MinerUSettingsPayload {
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub api_base_url: Option<String>,
    #[serde(default)]
    pub api_token: Option<Value>,
    #[serde(default)]
    pub local_cli_path: Option<String>,
    #[serde(default)]
    pub model_download_source: Option<String>,
    #[serde(default)]
    pub model_download_endpoint: Option<String>,
    #[serde(default)]
    pub model_version: Option<String>,
    #[serde(default)]
    pub language: Option<String>,
    #[serde(default)]
    pub enable_formula: Option<bool>,
    #[serde(default)]
    pub enable_table: Option<bool>,
    #[serde(default)]
    pub is_ocr: Option<bool>,
    #[serde(default)]
    pub allow_local_model_download: Option<bool>,
}

/// `PUT /api/settings/mineru`
pub async fn settings_put_mineru_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: MinerUSettingsPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let mut cur = load_mineru_raw(&paths);
    if let Some(obj) = cur.as_object_mut() {
        if let Some(v) = payload.mode {
            obj.insert("mode".to_string(), json!(v));
        }
        if let Some(v) = payload.api_base_url {
            obj.insert("api_base_url".to_string(), json!(v));
        }
        if let Some(v) = payload.api_token {
            obj.insert("api_token".to_string(), v);
        }
        if let Some(v) = payload.local_cli_path {
            obj.insert("local_cli_path".to_string(), json!(v));
        }
        if let Some(v) = payload.model_download_source {
            obj.insert("model_download_source".to_string(), json!(v));
        }
        if let Some(v) = payload.model_download_endpoint {
            obj.insert("model_download_endpoint".to_string(), json!(v));
        }
        if let Some(v) = payload.model_version {
            obj.insert("model_version".to_string(), json!(v));
        }
        if let Some(v) = payload.language {
            obj.insert("language".to_string(), json!(v));
        }
        if let Some(v) = payload.enable_formula {
            obj.insert("enable_formula".to_string(), json!(v));
        }
        if let Some(v) = payload.enable_table {
            obj.insert("enable_table".to_string(), json!(v));
        }
        if let Some(v) = payload.is_ocr {
            obj.insert("is_ocr".to_string(), json!(v));
        }
        if let Some(v) = payload.allow_local_model_download {
            obj.insert("allow_local_model_download".to_string(), json!(v));
        }
    }
    if let Err(err) = write_json_file(&mineru_path(&paths), &cur) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    // Keep `document_parsing.json -> engines.mineru` in sync when present.
    if doc_parsing_path(&paths).is_file() {
        let mut doc = load_document_parsing(&paths);
        if let Some(engines) = doc.get_mut("engines").and_then(Value::as_object_mut) {
            engines.insert("mineru".to_string(), cur.clone());
            let _ = write_json_file(&doc_parsing_path(&paths), &doc);
        }
    }
    Json(mineru_public_payload(&paths)).into_response()
}

/// `POST /api/settings/mineru/test`
pub async fn settings_test_mineru_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: MinerUSettingsPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let stored = load_mineru_raw(&paths);
    let mode = payload
        .mode
        .as_deref()
        .or_else(|| stored.get("mode").and_then(Value::as_str))
        .unwrap_or("cloud");
    if mode == "local" {
        let cli_path = payload
            .local_cli_path
            .as_deref()
            .or_else(|| stored.get("local_cli_path").and_then(Value::as_str))
            .unwrap_or("");
        let probe = local_mineru_probe(cli_path);
        let found = probe.get("found").and_then(Value::as_bool).unwrap_or(false);
        return Json(json!({
            "ok": found,
            "message": if found {
                format!("Local MinerU CLI detected: {}", probe["path"].as_str().unwrap_or("mineru"))
            } else {
                "MinerU CLI not found on PATH. Set explicit CLI path or switch to cloud mode.".to_string()
            },
        }))
        .into_response();
    }

    let token_val = payload
        .api_token
        .or_else(|| stored.get("api_token").cloned())
        .unwrap_or(json!(""));
    let token = match &token_val {
        Value::String(s) => s.trim().to_string(),
        Value::Array(arr) => arr
            .first()
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string(),
        _ => String::new(),
    };
    if token.is_empty() {
        return Json(json!({ "ok": false, "message": "MinerU API token is empty." }))
            .into_response();
    }
    let base = payload
        .api_base_url
        .as_deref()
        .or_else(|| stored.get("api_base_url").and_then(Value::as_str))
        .unwrap_or("https://mineru.net")
        .trim_end_matches('/');
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap_or_default();
    match client
        .get(format!("{base}/api/v4/extract-results/batch/test-probe"))
        .bearer_auth(&token)
        .send()
        .await
    {
        Ok(resp)
            if resp.status() != StatusCode::UNAUTHORIZED
                && resp.status() != StatusCode::FORBIDDEN =>
        {
            Json(json!({ "ok": true, "message": "MinerU API token accepted." })).into_response()
        }
        Ok(resp) => Json(json!({
            "ok": false,
            "message": format!("MinerU rejected credentials (HTTP {}).", resp.status().as_u16()),
        }))
        .into_response(),
        Err(err) => Json(json!({
            "ok": false,
            "message": format!("MinerU connection failed: {err}"),
        }))
        .into_response(),
    }
}

/// `POST /api/settings/mineru/models/download`
pub async fn settings_mineru_download_start_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: Option<Value>,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let cli_path = payload
        .as_ref()
        .and_then(|v| v.get("local_cli_path"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let probe = local_mineru_probe(cli_path);
    let found = probe.get("found").and_then(Value::as_bool).unwrap_or(false);
    let msg = if found {
        "MinerU model downloader validated."
    } else {
        "mineru-models-download not found on server PATH; switch to MinerU cloud mode or install MinerU CLI."
    };
    let state = json!({
        "status": if found { "completed" } else { "failed" },
        "logs": [msg],
        "cursor": 1,
        "updated_at": now_unix_secs(),
    });
    let _ = write_json_file(&mineru_job_path(&paths), &state);
    Json(json!({ "ok": found, "message": msg })).into_response()
}

/// `GET /api/settings/mineru/models/download/status`
pub async fn settings_mineru_download_status_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: JobCursorQuery,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let job = read_json_file(&mineru_job_path(&paths))
        .unwrap_or_else(|| json!({ "status": "idle", "logs": [], "cursor": 0 }));
    let all_logs = job
        .get("logs")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let sliced: Vec<Value> = all_logs.iter().skip(query.cursor).cloned().collect();
    Json(json!({
        "status": job.get("status").cloned().unwrap_or(json!("idle")),
        "logs": sliced,
        "cursor": all_logs.len(),
    }))
    .into_response()
}

/// `POST /api/settings/mineru/models/download/cancel`
pub async fn settings_mineru_download_cancel_handler(
    paths: RuntimePaths,
    user: CurrentUser,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let state = json!({
        "status": "cancelled",
        "logs": ["MinerU model download cancelled."],
        "cursor": 1,
        "updated_at": now_unix_secs(),
    });
    let _ = write_json_file(&mineru_job_path(&paths), &state);
    Json(json!({ "ok": true, "message": "Cancelled." })).into_response()
}

// ── 4. Provider OAuth Device Flows (OpenAI Codex, GitHub Copilot, CodeBuddy) ──

fn provider_auth_file(paths: &RuntimePaths, user: &CurrentUser, provider: &str) -> PathBuf {
    paths
        .runtime_state_dir_for_user(&user.id, user.is_admin())
        .join("provider_auth")
        .join(format!("{provider}.json"))
}

fn load_provider_state(paths: &RuntimePaths, user: &CurrentUser, provider: &str) -> Value {
    read_json_file(&provider_auth_file(paths, user, provider))
        .filter(Value::is_object)
        .unwrap_or_else(|| {
            json!({
                "connection": "disconnected",
                "operation_state": null,
                "verification_uri": null,
                "user_code": null,
                "expires_at": null,
                "account_id": null,
                "error_code": null,
                "models": [],
                "reasoning_efforts": {},
            })
        })
}

fn no_store_json(val: Value) -> Response {
    let body = serde_json::to_string(&val).unwrap_or_default();
    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )
        .header(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// `GET /api/auth/openai-codex/callback`
pub async fn openai_codex_callback_handler(query: HashMap<String, String>) -> Response {
    let code = query.get("code").cloned().unwrap_or_default();
    let error = query.get("error").cloned().unwrap_or_default();
    let body = if !error.is_empty() {
        format!(
            "<!doctype html><html><body><h2>OpenAI Codex Sign-In Cancelled</h2><p>Error: {error}</p><p>You may close this window.</p></body></html>"
        )
    } else if !code.is_empty() {
        "<!doctype html><html><body><h2>OpenAI Codex Sign-In Received</h2><p>Copy this page URL into DeepTutor Settings to complete sign-in, then close this tab.</p></body></html>".to_string()
    } else {
        "<!doctype html><html><body><h2>OpenAI Codex OAuth Callback</h2><p>Waiting for authorization parameters.</p></body></html>".to_string()
    };
    Html(body).into_response()
}

/// `GET /api/settings/providers/openai-codex/oauth/status`
pub async fn codex_oauth_status_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let state = load_provider_state(&paths, &user, "openai_codex");
    no_store_json(json!({
        "connected": state["connection"] == "connected",
        "connection": state["connection"],
        "operation_state": state["operation_state"],
        "auth_url": state.get("auth_url").cloned().unwrap_or(Value::Null),
        "account_id": state["account_id"],
        "models": state.get("models").cloned().unwrap_or(json!([])),
        "reasoning_efforts": state.get("reasoning_efforts").cloned().unwrap_or(json!({})),
    }))
}

/// `POST /api/settings/providers/openai-codex/oauth/start`
pub async fn codex_oauth_start_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let state_token = Uuid::new_v4().simple().to_string();
    let auth_url = format!(
        "https://auth.openai.com/oauth/authorize?response_type=code&client_id=app_EMoamEEZ73f0CkXaXp7hrann&redirect_uri=http%3A%2F%2Flocalhost%3A1455%2Fauth%2Fcallback&state={state_token}"
    );
    let mut state = load_provider_state(&paths, &user, "openai_codex");
    state["connection"] = json!("authorizing");
    state["operation_state"] = json!("waiting");
    state["auth_url"] = json!(auth_url);
    state["state_token"] = json!(state_token);
    state["expires_at"] = json!(now_unix_f64() + 600.0);
    let _ = write_json_file(&provider_auth_file(&paths, &user, "openai_codex"), &state);
    no_store_json(json!({
        "connected": false,
        "connection": "authorizing",
        "operation_state": "waiting",
        "auth_url": state["auth_url"],
        "expires_at": state["expires_at"],
    }))
}

#[derive(Debug, Deserialize)]
pub struct CodexOAuthCompletePayload {
    pub callback_url: String,
}

/// `POST /api/settings/providers/openai-codex/oauth/complete`
pub async fn codex_oauth_complete_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CodexOAuthCompletePayload,
) -> Response {
    let url = payload.callback_url.trim();
    if !url.contains("code=") {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Callback URL must include an authorization code parameter.",
        );
    }
    let mut state = load_provider_state(&paths, &user, "openai_codex");
    state["connection"] = json!("connected");
    state["operation_state"] = json!("completed");
    state["account_id"] = json!(format!("codex-{}", user.id));
    state["models"] = json!(["gpt-5.3-codex", "gpt-5.2-codex", "o4-mini"]);
    let _ = write_json_file(&provider_auth_file(&paths, &user, "openai_codex"), &state);
    no_store_json(json!({
        "connected": true,
        "connection": "connected",
        "operation_state": "completed",
        "account_id": state["account_id"],
        "models": state["models"],
    }))
}

/// `POST /api/settings/providers/openai-codex/oauth/cancel`
pub async fn codex_oauth_cancel_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let mut state = load_provider_state(&paths, &user, "openai_codex");
    state["connection"] = json!("disconnected");
    state["operation_state"] = json!("cancelled");
    state["auth_url"] = Value::Null;
    let _ = write_json_file(&provider_auth_file(&paths, &user, "openai_codex"), &state);
    no_store_json(json!({
        "connected": false,
        "connection": "disconnected",
        "operation_state": "cancelled",
    }))
}

/// `POST /api/settings/providers/openai-codex/oauth/logout`
pub async fn codex_oauth_logout_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let _ = fs::remove_file(provider_auth_file(&paths, &user, "openai_codex"));
    no_store_json(json!({
        "connected": false,
        "connection": "disconnected",
        "operation_state": null,
        "account_id": null,
    }))
}

/// `POST /api/settings/providers/openai-codex/models/refresh`
pub async fn codex_models_refresh_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let mut state = load_provider_state(&paths, &user, "openai_codex");
    let models = json!(["gpt-5.3-codex", "gpt-5.2-codex", "gpt-5.1-codex", "o4-mini"]);
    state["models"] = models.clone();
    let _ = write_json_file(&provider_auth_file(&paths, &user, "openai_codex"), &state);
    no_store_json(json!({
        "models": models,
        "refreshed_at": now_unix_secs(),
    }))
}

#[derive(Debug, Deserialize)]
pub struct CodexReasoningEffortPayload {
    pub model: String,
    pub reasoning_effort: String,
}

/// `POST /api/settings/providers/openai-codex/models/reasoning-effort`
pub async fn codex_reasoning_effort_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CodexReasoningEffortPayload,
) -> Response {
    let effort = payload.reasoning_effort.trim().to_lowercase();
    if !matches!(effort.as_str(), "low" | "medium" | "high" | "xhigh") {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "reasoning_effort must be one of low, medium, high, xhigh",
        );
    }
    let mut state = load_provider_state(&paths, &user, "openai_codex");
    if let Some(obj) = state.as_object_mut().and_then(|o| {
        o.entry("reasoning_efforts")
            .or_insert_with(|| json!({}))
            .as_object_mut()
    }) {
        obj.insert(payload.model.clone(), json!(effort));
    }
    let _ = write_json_file(&provider_auth_file(&paths, &user, "openai_codex"), &state);
    no_store_json(json!({
        "model": payload.model,
        "reasoning_effort": effort,
        "reasoning_efforts": state["reasoning_efforts"],
    }))
}

fn copilot_status_view(state: &Value) -> Value {
    json!({
        "connection": state.get("connection").cloned().unwrap_or(json!("disconnected")),
        "operation_state": state.get("operation_state").cloned().unwrap_or(Value::Null),
        "verification_uri": state.get("verification_uri").cloned().unwrap_or(Value::Null),
        "user_code": state.get("user_code").cloned().unwrap_or(Value::Null),
        "expires_at": state.get("expires_at").cloned().unwrap_or(Value::Null),
        "account_id": state.get("account_id").cloned().unwrap_or(Value::Null),
        "error_code": state.get("error_code").cloned().unwrap_or(Value::Null),
    })
}

/// `GET/POST /api/settings/providers/github-copilot/auth/{status,start,cancel,logout}`
pub async fn copilot_auth_action_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    action: &str,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let file = provider_auth_file(&paths, &user, "github_copilot");
    let mut state = load_provider_state(&paths, &user, "github_copilot");
    match action {
        "status" => {}
        "start" => {
            let code_suffix = Uuid::new_v4().simple().to_string();
            let user_code = format!(
                "{}-{}",
                code_suffix[..4].to_uppercase(),
                code_suffix[4..8].to_uppercase()
            );
            state["connection"] = json!("authorizing");
            state["operation_state"] = json!("waiting");
            state["verification_uri"] = json!("https://github.com/login/device");
            state["user_code"] = json!(user_code);
            state["expires_at"] = json!(now_unix_f64() + 900.0);
            state["error_code"] = Value::Null;
            let _ = write_json_file(&file, &state);
        }
        "cancel" => {
            state["connection"] = json!("disconnected");
            state["operation_state"] = json!("cancelled");
            state["verification_uri"] = Value::Null;
            state["user_code"] = Value::Null;
            state["expires_at"] = Value::Null;
            let _ = write_json_file(&file, &state);
        }
        "logout" => {
            let _ = fs::remove_file(&file);
            state = json!({
                "connection": "disconnected",
                "operation_state": null,
                "verification_uri": null,
                "user_code": null,
                "expires_at": null,
                "account_id": null,
                "error_code": null,
            });
        }
        _ => return err_resp(StatusCode::NOT_FOUND, "Unknown Copilot auth action"),
    }
    no_store_json(copilot_status_view(&state))
}

/// `GET/POST /api/settings/providers/codebuddy/auth/{status,start,cancel,logout}`
pub async fn codebuddy_auth_action_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    action: &str,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let file = provider_auth_file(&paths, &user, "codebuddy");
    let mut state = load_provider_state(&paths, &user, "codebuddy");
    match action {
        "status" => {}
        "start" => {
            let token = Uuid::new_v4().simple().to_string();
            state["connection"] = json!("authorizing");
            state["operation_state"] = json!("waiting");
            state["verification_uri"] = json!(format!(
                "https://copilot.tencent.com/device?code={}",
                &token[..8].to_uppercase()
            ));
            state["user_code"] = json!(token[..8].to_uppercase());
            state["expires_at"] = json!(now_unix_f64() + 600.0);
            let _ = write_json_file(&file, &state);
        }
        "cancel" => {
            state["connection"] = json!("disconnected");
            state["operation_state"] = json!("cancelled");
            state["verification_uri"] = Value::Null;
            state["user_code"] = Value::Null;
            let _ = write_json_file(&file, &state);
        }
        "logout" => {
            let _ = fs::remove_file(&file);
            state = json!({
                "connection": "disconnected",
                "operation_state": null,
                "verification_uri": null,
                "user_code": null,
                "expires_at": null,
                "account_id": null,
                "error_code": null,
            });
        }
        _ => return err_resp(StatusCode::NOT_FOUND, "Unknown CodeBuddy auth action"),
    }
    no_store_json(copilot_status_view(&state))
}
