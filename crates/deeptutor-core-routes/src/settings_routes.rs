//! Phase 1.3b native `/api/settings` handlers matching `deeptutor/api/routers/settings.py`.
//!
//! Covers 20 high-frequency pure-configuration endpoints:
//! - Public: `GET /api/settings/ui`
//! - User-scoped (`interface.json`): `PUT /api/settings/ui`, `GET /api/settings/display`,
//!   `GET /api/settings/themes`, `PUT /api/settings/theme`, `PUT /api/settings/language`,
//!   `PUT /api/settings/voice-autoplay`, `PUT /api/settings/voice-math-speak`,
//!   `PUT /api/settings/chat-response-timeout`, `GET /api/settings/sidebar`,
//!   `PUT /api/settings/sidebar/description`, `PUT /api/settings/sidebar/nav-order`,
//!   `PUT /api/settings/enabled-tools`, `POST /api/settings/reset`,
//!   `GET /api/settings/tour/status`, `POST /api/settings/tour/reopen`
//! - Deployment-scoped (`system.json`): `GET/PUT /api/settings/chat-attachments`,
//!   `GET/PUT /api/settings/network`

use std::fs;
use std::str::FromStr;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::{
    CHAT_ATTACHMENT_CHARS_RANGE, CHAT_ATTACHMENT_MAX_FILE_MB_RANGE,
    CHAT_ATTACHMENT_MAX_TOTAL_MB_RANGE, CHAT_RESPONSE_TIMEOUT_MAX, CHAT_RESPONSE_TIMEOUT_MIN,
    DEFAULT_SIDEBAR_DESCRIPTION, RuntimePaths, RuntimeSettingsService,
    SUPPORTED_RESPONSE_LANGUAGES, SUPPORTED_THEMES, SUPPORTED_UI_LANGUAGES, SidebarNavOrder,
    SystemSettings, VALID_FONT_SCALES, VALID_LINE_SPACINGS, compute_ws_max_size,
    default_ui_settings_object, interface_settings_path, load_ui_settings, patch_ui_settings,
    resolve_display_settings, sanitize_enabled_tools, save_ui_settings,
};
use ipnet::IpNet;
use serde::Deserialize;
use serde_json::{Map, Value, json};

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn require_admin(user: &CurrentUser) -> Result<(), Response> {
    if !user.is_admin() {
        return Err(err_resp(StatusCode::FORBIDDEN, "Admin access required"));
    }
    Ok(())
}

/// `GET /api/settings/ui` (public pre-session bootstrap)
pub async fn get_public_ui_handler(paths: RuntimePaths) -> Response {
    let path = interface_settings_path(&paths, "local-admin", true);
    let settings = load_ui_settings(&path);
    Json(json!({
        "theme": settings.get("theme").cloned().unwrap_or(json!("system")),
        "language": settings.get("language").cloned().unwrap_or(json!("en")),
        "response_language": settings.get("response_language").cloned().unwrap_or(json!("en")),
    }))
    .into_response()
}

/// `PUT /api/settings/ui` (partial merge, preserving exclude_unset semantics)
pub async fn put_ui_handler(paths: RuntimePaths, user: CurrentUser, raw_body: Value) -> Response {
    let Some(obj) = raw_body.as_object() else {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Expected JSON object");
    };

    let mut patch = Map::new();
    for (key, val) in obj {
        match key.as_str() {
            "theme" => {
                if val.is_null() {
                    continue;
                }
                let Some(s) = val.as_str().filter(|s| SUPPORTED_THEMES.contains(s)) else {
                    return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid theme");
                };
                patch.insert(key.clone(), json!(s));
            }
            "language" => {
                if val.is_null() {
                    continue;
                }
                let Some(s) = val.as_str().filter(|s| SUPPORTED_UI_LANGUAGES.contains(s)) else {
                    return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid language");
                };
                patch.insert(key.clone(), json!(s));
            }
            "response_language" => {
                if val.is_null() {
                    continue;
                }
                let Some(s) = val
                    .as_str()
                    .filter(|s| SUPPORTED_RESPONSE_LANGUAGES.contains(s))
                else {
                    return err_resp(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "Invalid response_language",
                    );
                };
                patch.insert(key.clone(), json!(s));
            }
            "content_font_scale" => {
                // Reject booleans, strings, floats, nulls — only exact valid integers.
                let Some(n) = val
                    .as_u64()
                    .and_then(|v| u32::try_from(v).ok())
                    .filter(|s| VALID_FONT_SCALES.contains(s))
                else {
                    return err_resp(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "content_font_scale must be one of 90, 100, 110, 125, 150",
                    );
                };
                patch.insert(key.clone(), json!(n));
            }
            "content_line_spacing" => {
                let Some(s) = val.as_str().filter(|s| VALID_LINE_SPACINGS.contains(s)) else {
                    return err_resp(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "Invalid content_line_spacing",
                    );
                };
                patch.insert(key.clone(), json!(s));
            }
            "sidebar_description" | "code_block_theme" => {
                if val.is_null() {
                    continue;
                }
                let Some(s) = val.as_str() else {
                    return err_resp(StatusCode::UNPROCESSABLE_ENTITY, format!("Invalid {key}"));
                };
                patch.insert(key.clone(), json!(s));
            }
            "code_block_show_line_numbers" | "code_block_wrap_long_lines" => {
                if val.is_null() {
                    continue;
                }
                let Some(b) = val.as_bool() else {
                    return err_resp(StatusCode::UNPROCESSABLE_ENTITY, format!("Invalid {key}"));
                };
                patch.insert(key.clone(), json!(b));
            }
            "sidebar_nav_order" => {
                if val.is_null() {
                    continue;
                }
                match serde_json::from_value::<SidebarNavOrder>(val.clone()) {
                    Ok(nav) => {
                        patch.insert(key.clone(), serde_json::to_value(nav).unwrap_or(json!({})));
                    }
                    Err(_) => {
                        return err_resp(
                            StatusCode::UNPROCESSABLE_ENTITY,
                            "Invalid sidebar_nav_order",
                        );
                    }
                }
            }
            _ => {}
        }
    }

    let path = interface_settings_path(&paths, &user.id, user.is_admin());
    match patch_ui_settings(&path, &patch) {
        Ok(merged) => Json(Value::Object(merged)).into_response(),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")),
    }
}

/// `GET /api/settings/display`
pub async fn get_display_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let path = interface_settings_path(&paths, &user.id, user.is_admin());
    let settings = load_ui_settings(&path);
    let display = resolve_display_settings(&settings);
    Json(display).into_response()
}

/// `GET /api/settings/themes`
pub async fn get_themes_handler() -> Json<Value> {
    Json(json!({
        "themes": [
            { "id": "system", "name": "System" },
            { "id": "snow", "name": "Default" },
            { "id": "light", "name": "Cream" },
            { "id": "dark", "name": "Dark" },
            { "id": "glass", "name": "Glass" },
        ]
    }))
}

#[derive(Debug, Deserialize)]
pub struct ThemeUpdatePayload {
    pub theme: String,
}

pub async fn put_theme_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ThemeUpdatePayload,
) -> Response {
    if !SUPPORTED_THEMES.contains(&payload.theme.as_str()) {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid theme");
    }
    let path = interface_settings_path(&paths, &user.id, user.is_admin());
    let mut patch = Map::new();
    patch.insert("theme".to_string(), json!(payload.theme));
    match patch_ui_settings(&path, &patch) {
        Ok(_) => Json(json!({ "theme": payload.theme })).into_response(),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")),
    }
}

#[derive(Debug, Deserialize)]
pub struct LanguageUpdatePayload {
    pub language: String,
}

pub async fn put_language_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: LanguageUpdatePayload,
) -> Response {
    if !SUPPORTED_UI_LANGUAGES.contains(&payload.language.as_str()) {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid language");
    }
    let path = interface_settings_path(&paths, &user.id, user.is_admin());
    let mut patch = Map::new();
    patch.insert("language".to_string(), json!(payload.language));
    match patch_ui_settings(&path, &patch) {
        Ok(_) => Json(json!({ "language": payload.language })).into_response(),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")),
    }
}

#[derive(Debug, Deserialize)]
pub struct VoiceAutoplayPayload {
    pub voice_autoplay: bool,
}

pub async fn put_voice_autoplay_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: VoiceAutoplayPayload,
) -> Response {
    let path = interface_settings_path(&paths, &user.id, user.is_admin());
    let mut patch = Map::new();
    patch.insert("voice_autoplay".to_string(), json!(payload.voice_autoplay));
    match patch_ui_settings(&path, &patch) {
        Ok(_) => Json(json!({ "voice_autoplay": payload.voice_autoplay })).into_response(),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")),
    }
}

#[derive(Debug, Deserialize)]
pub struct VoiceMathSpeakPayload {
    pub voice_math_speak: bool,
}

pub async fn put_voice_math_speak_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: VoiceMathSpeakPayload,
) -> Response {
    let path = interface_settings_path(&paths, &user.id, user.is_admin());
    let mut patch = Map::new();
    patch.insert(
        "voice_math_speak".to_string(),
        json!(payload.voice_math_speak),
    );
    match patch_ui_settings(&path, &patch) {
        Ok(_) => Json(json!({ "voice_math_speak": payload.voice_math_speak })).into_response(),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")),
    }
}

#[derive(Debug, Deserialize)]
pub struct ChatResponseTimeoutPayload {
    pub chat_response_timeout: u32,
}

pub async fn put_chat_response_timeout_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ChatResponseTimeoutPayload,
) -> Response {
    if !(CHAT_RESPONSE_TIMEOUT_MIN..=CHAT_RESPONSE_TIMEOUT_MAX)
        .contains(&payload.chat_response_timeout)
    {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!(
                "chat_response_timeout must be between {CHAT_RESPONSE_TIMEOUT_MIN} and {CHAT_RESPONSE_TIMEOUT_MAX}"
            ),
        );
    }
    let path = interface_settings_path(&paths, &user.id, user.is_admin());
    let mut patch = Map::new();
    patch.insert(
        "chat_response_timeout".to_string(),
        json!(payload.chat_response_timeout),
    );
    match patch_ui_settings(&path, &patch) {
        Ok(_) => {
            Json(json!({ "chat_response_timeout": payload.chat_response_timeout })).into_response()
        }
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")),
    }
}

pub async fn get_sidebar_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let path = interface_settings_path(&paths, &user.id, user.is_admin());
    let current = load_ui_settings(&path);
    Json(json!({
        "description": current
            .get("sidebar_description")
            .cloned()
            .unwrap_or_else(|| json!(DEFAULT_SIDEBAR_DESCRIPTION)),
        "nav_order": current
            .get("sidebar_nav_order")
            .cloned()
            .unwrap_or_else(|| serde_json::to_value(SidebarNavOrder::default()).unwrap_or(json!({}))),
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct SidebarDescriptionPayload {
    pub description: String,
}

pub async fn put_sidebar_description_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: SidebarDescriptionPayload,
) -> Response {
    let path = interface_settings_path(&paths, &user.id, user.is_admin());
    let mut patch = Map::new();
    patch.insert(
        "sidebar_description".to_string(),
        json!(payload.description),
    );
    match patch_ui_settings(&path, &patch) {
        Ok(_) => Json(json!({ "description": payload.description })).into_response(),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")),
    }
}

#[derive(Debug, Deserialize)]
pub struct SidebarNavOrderPayload {
    pub nav_order: SidebarNavOrder,
}

pub async fn put_sidebar_nav_order_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: SidebarNavOrderPayload,
) -> Response {
    let path = interface_settings_path(&paths, &user.id, user.is_admin());
    let nav_val = serde_json::to_value(&payload.nav_order).unwrap_or(json!({}));
    let mut patch = Map::new();
    patch.insert("sidebar_nav_order".to_string(), nav_val.clone());
    match patch_ui_settings(&path, &patch) {
        Ok(_) => Json(json!({ "nav_order": nav_val })).into_response(),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")),
    }
}

#[derive(Debug, Deserialize)]
pub struct EnabledToolsPayload {
    pub enabled_tools: Vec<String>,
}

pub async fn put_enabled_tools_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: EnabledToolsPayload,
) -> Response {
    let sanitized = sanitize_enabled_tools(&payload.enabled_tools);
    let path = interface_settings_path(&paths, &user.id, user.is_admin());
    let mut patch = Map::new();
    patch.insert("enabled_optional_tools".to_string(), json!(sanitized));
    match patch_ui_settings(&path, &patch) {
        Ok(_) => Json(json!({ "enabled_optional_tools": sanitized })).into_response(),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")),
    }
}

pub async fn post_reset_settings_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let path = interface_settings_path(&paths, &user.id, user.is_admin());
    let defaults = default_ui_settings_object();
    match save_ui_settings(&path, &defaults) {
        Ok(saved) => Json(Value::Object(saved)).into_response(),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")),
    }
}

// ── Deployment-scoped settings (`system.json`) ──────────────────────

fn chat_attachments_payload(settings: &RuntimeSettingsService) -> Value {
    let stored = settings.load_system(false);
    let effective = settings.load_system(true);
    let max_file_bytes = u64::from(effective.chat_attachment_max_file_mb) * 1024 * 1024;
    let max_total_bytes = u64::from(effective.chat_attachment_max_total_mb) * 1024 * 1024;
    json!({
        "settings": {
            "max_file_mb": stored.chat_attachment_max_file_mb,
            "max_total_mb": stored.chat_attachment_max_total_mb,
            "max_chars_per_doc": stored.chat_attachment_max_chars_per_doc,
            "max_chars_total": stored.chat_attachment_max_chars_total,
        },
        "effective": {
            "max_file_bytes": max_file_bytes,
            "max_total_bytes": max_total_bytes,
            "max_chars_per_doc": effective.chat_attachment_max_chars_per_doc,
            "max_chars_total": effective.chat_attachment_max_chars_total,
            "ws_max_size": compute_ws_max_size(max_total_bytes),
        },
        "bounds": {
            "max_file_mb": [CHAT_ATTACHMENT_MAX_FILE_MB_RANGE.0, CHAT_ATTACHMENT_MAX_FILE_MB_RANGE.1],
            "max_total_mb": [CHAT_ATTACHMENT_MAX_TOTAL_MB_RANGE.0, CHAT_ATTACHMENT_MAX_TOTAL_MB_RANGE.1],
            "chars": [CHAT_ATTACHMENT_CHARS_RANGE.0, CHAT_ATTACHMENT_CHARS_RANGE.1],
        },
        "restart_required_for_larger_uploads": true,
    })
}

pub async fn get_chat_attachments_handler(settings: RuntimeSettingsService) -> Json<Value> {
    Json(chat_attachments_payload(&settings))
}

#[derive(Debug, Deserialize)]
pub struct ChatAttachmentsUpdatePayload {
    pub max_file_mb: u32,
    pub max_total_mb: u32,
    pub max_chars_per_doc: u32,
    pub max_chars_total: u32,
}

pub async fn put_chat_attachments_handler(
    settings: RuntimeSettingsService,
    user: CurrentUser,
    payload: ChatAttachmentsUpdatePayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if !(CHAT_ATTACHMENT_MAX_FILE_MB_RANGE.0..=CHAT_ATTACHMENT_MAX_FILE_MB_RANGE.1)
        .contains(&payload.max_file_mb)
        || !(CHAT_ATTACHMENT_MAX_TOTAL_MB_RANGE.0..=CHAT_ATTACHMENT_MAX_TOTAL_MB_RANGE.1)
            .contains(&payload.max_total_mb)
        || !(CHAT_ATTACHMENT_CHARS_RANGE.0..=CHAT_ATTACHMENT_CHARS_RANGE.1)
            .contains(&payload.max_chars_per_doc)
        || !(CHAT_ATTACHMENT_CHARS_RANGE.0..=CHAT_ATTACHMENT_CHARS_RANGE.1)
            .contains(&payload.max_chars_total)
    {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Chat attachment limit out of allowed bounds",
        );
    }

    let mut current = settings.load_system(false);
    current.chat_attachment_max_file_mb = payload.max_file_mb;
    current.chat_attachment_max_total_mb = payload.max_total_mb;
    current.chat_attachment_max_chars_per_doc = payload.max_chars_per_doc;
    current.chat_attachment_max_chars_total = payload.max_chars_total;
    if let Err(e) = settings.save_system(&current) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}"));
    }
    Json(chat_attachments_payload(&settings)).into_response()
}

fn api_base_source(sys: &SystemSettings) -> &'static str {
    if !sys.next_public_api_base_external.is_empty() {
        "next_public_api_base_external"
    } else if !sys.next_public_api_base.is_empty() {
        "next_public_api_base"
    } else {
        "default_backend_url"
    }
}

fn normalize_origins(single: &str, list: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for raw in std::iter::once(single).chain(list.iter().map(String::as_str)) {
        for part in raw.split(',') {
            let trimmed = part.trim().trim_end_matches('/');
            if !trimmed.is_empty() && !out.iter().any(|x| x == trimmed) {
                out.push(trimmed.to_string());
            }
        }
    }
    out
}

fn network_settings_payload(settings: &RuntimeSettingsService) -> Value {
    let file_sys = settings.load_system(false);
    let eff_sys = settings.load_system(true);
    let auth = settings.load_auth(true);

    let backend_url = format!("http://localhost:{}", eff_sys.backend_port);
    let browser_api_base = if !eff_sys.next_public_api_base_external.is_empty() {
        eff_sys.next_public_api_base_external.clone()
    } else if !eff_sys.next_public_api_base.is_empty() {
        eff_sys.next_public_api_base.clone()
    } else {
        backend_url.clone()
    };

    let stored_cors = normalize_origins(&file_sys.cors_origin, &file_sys.cors_origins);
    let eff_cors = normalize_origins(&eff_sys.cors_origin, &eff_sys.cors_origins);
    let ssrf_override = file_sys.ssrf_protection_enabled != eff_sys.ssrf_protection_enabled
        || file_sys.network_synthetic_ranges != eff_sys.network_synthetic_ranges;

    json!({
        "settings": {
            "backend_port": file_sys.backend_port,
            "frontend_port": file_sys.frontend_port,
            "public_api_base": file_sys.next_public_api_base_external,
            "cors_origins": stored_cors,
            "ssrf_protection_enabled": file_sys.ssrf_protection_enabled,
            "network_synthetic_ranges": file_sys.network_synthetic_ranges,
        },
        "effective": {
            "backend_url": backend_url,
            "frontend_url": format!("http://localhost:{}", eff_sys.frontend_port),
            "browser_api_base": browser_api_base,
            "api_base_source": api_base_source(&eff_sys),
            "cors_mode": if auth.enabled { "explicit" } else { "permissive" },
            "cors_origins": eff_cors,
            "allow_remote_http_origins": !auth.enabled,
            "ssrf_protection_enabled": eff_sys.ssrf_protection_enabled,
            "network_synthetic_ranges": eff_sys.network_synthetic_ranges,
            "ssrf_policy_env_override": ssrf_override,
        },
        "auth": {
            "enabled": auth.enabled,
            "cookie_secure": auth.cookie_secure,
            "cookie_samesite": if auth.cookie_secure { "none" } else { "lax" },
            "cross_site_cookie_ready": auth.enabled && auth.cookie_secure,
        },
        "restart_required": true,
    })
}

pub async fn get_network_settings_handler(
    settings: RuntimeSettingsService,
    user: CurrentUser,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    Json(network_settings_payload(&settings)).into_response()
}

#[derive(Debug, Deserialize)]
pub struct NetworkSettingsUpdatePayload {
    pub backend_port: u16,
    pub frontend_port: u16,
    #[serde(default)]
    pub public_api_base: String,
    #[serde(default)]
    pub cors_origins: Vec<String>,
    pub ssrf_protection_enabled: Option<bool>,
    pub network_synthetic_ranges: Option<Vec<String>>,
}

pub async fn put_network_settings_handler(
    settings: RuntimeSettingsService,
    user: CurrentUser,
    payload: NetworkSettingsUpdatePayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if payload.backend_port == 0 || payload.frontend_port == 0 {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Port must be 1..=65535");
    }

    let mut current = settings.load_system(false);
    current.backend_port = payload.backend_port;
    current.frontend_port = payload.frontend_port;
    current.next_public_api_base_external = payload.public_api_base.trim().to_string();
    current.cors_origin = String::new();
    current.cors_origins = normalize_origins("", &payload.cors_origins);

    if let Some(enabled) = payload.ssrf_protection_enabled {
        current.ssrf_protection_enabled = enabled;
    }
    if let Some(ranges) = payload.network_synthetic_ranges {
        let mut cleaned = Vec::new();
        let mut invalid = Vec::new();
        for raw in ranges {
            let text = raw.trim();
            if text.is_empty() {
                continue;
            }
            if IpNet::from_str(text).is_ok() {
                if !cleaned.iter().any(|x| x == text) {
                    cleaned.push(text.to_string());
                }
            } else {
                invalid.push(text.to_string());
            }
        }
        if !invalid.is_empty() {
            return err_resp(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("Not a CIDR range: {}", invalid.join(", ")),
            );
        }
        current.network_synthetic_ranges = cleaned;
    }

    if let Err(e) = settings.save_system(&current) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}"));
    }
    Json(network_settings_payload(&settings)).into_response()
}

// ── Setup tour status & reopen ──────────────────────────────────────

pub async fn get_tour_status_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let dir = interface_settings_path(&paths, &user.id, user.is_admin())
        .parent()
        .map(std::path::Path::to_path_buf)
        .unwrap_or_else(|| paths.settings_dir());
    let cache_path = dir.join(".tour_cache.json");
    if cache_path.is_file()
        && let Ok(raw) = fs::read_to_string(&cache_path)
        && let Ok(val) = serde_json::from_str::<Value>(&raw)
    {
        return Json(json!({
            "active": true,
            "status": val.get("status").and_then(Value::as_str).unwrap_or("unknown"),
            "launch_at": val.get("launch_at").cloned().unwrap_or(Value::Null),
            "redirect_at": val.get("redirect_at").cloned().unwrap_or(Value::Null),
        }))
        .into_response();
    }
    Json(json!({
        "active": false,
        "status": "none",
        "launch_at": Value::Null,
        "redirect_at": Value::Null,
    }))
    .into_response()
}

pub async fn post_tour_reopen_handler() -> Json<Value> {
    Json(json!({
        "message": "Run the terminal setup guide from the project root to re-open the guided setup.",
        "command": "deeptutor init",
    }))
}

// ── Phase 3.2 Native /api/settings/catalog & /api/settings/web-fetch ─

pub const CATALOG_SECRET_MASK: &str = "***";
const SECRET_FIELD_HINTS: &[&str] = &["api_key", "apikey", "token", "secret", "password"];

fn is_secret_field(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    SECRET_FIELD_HINTS.iter().any(|h| lower.contains(h))
}

fn redact_secret_value(val: &Value) -> Value {
    match val {
        Value::String(s) => {
            if s.is_empty() {
                Value::String(String::new())
            } else {
                Value::String(CATALOG_SECRET_MASK.to_string())
            }
        }
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), redact_secret_value(v)))
                .collect(),
        ),
        Value::Array(arr) => Value::Array(arr.iter().map(redact_secret_value).collect()),
        other => other.clone(),
    }
}

fn redact_profile_object(obj: &mut serde_json::Map<String, Value>) {
    let keys: Vec<String> = obj.keys().cloned().collect();
    for k in keys {
        if (k == "extra_headers" || is_secret_field(&k))
            && let Some(v) = obj.get(&k)
        {
            let redacted = redact_secret_value(v);
            obj.insert(k, redacted);
        }
    }
}

/// Redact provider credentials from a model catalog (exact parity with `redact_catalog_secrets`).
pub fn redact_catalog_secrets(catalog: &Value) -> Value {
    let mut out = catalog.clone();
    if let Some(conns) = out.get_mut("connections").and_then(Value::as_array_mut) {
        for c in conns {
            if let Some(obj) = c.as_object_mut() {
                redact_profile_object(obj);
            }
        }
    }
    if let Some(services) = out.get_mut("services").and_then(Value::as_object_mut) {
        for svc in services.values_mut() {
            if let Some(profiles) = svc.get_mut("profiles").and_then(Value::as_array_mut) {
                for p in profiles {
                    if let Some(obj) = p.as_object_mut() {
                        redact_profile_object(obj);
                    }
                }
            }
        }
    }
    out
}

/// Read `model_catalog.json` if present (returns `None` if absent so Python can bootstrap defaults).
pub async fn get_catalog_handler(paths: RuntimePaths, user: CurrentUser) -> Option<Response> {
    if let Err(resp) = require_admin(&user) {
        return Some(resp);
    }
    let catalog_path = paths.settings_dir().join("model_catalog.json");
    if !catalog_path.is_file() {
        return None;
    }
    let raw = match fs::read_to_string(&catalog_path) {
        Ok(s) => s,
        Err(e) => return Some(err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}"))),
    };
    let parsed: Value = match serde_json::from_str::<Value>(&raw) {
        Ok(v) if v.is_object() => v,
        _ => return None,
    };
    Some(Json(json!({ "catalog": redact_catalog_secrets(&parsed) })).into_response())
}

fn restore_secret_value(proposed: &Value, current: Option<&Value>) -> Value {
    if proposed.as_str() == Some(CATALOG_SECRET_MASK) {
        return current.cloned().unwrap_or(Value::String(String::new()));
    }
    match (proposed, current) {
        (Value::Object(pmap), Some(Value::Object(cmap))) => Value::Object(
            pmap.iter()
                .map(|(k, v)| (k.clone(), restore_secret_value(v, cmap.get(k))))
                .collect(),
        ),
        (Value::Array(parr), Some(Value::Array(carr))) => Value::Array(
            parr.iter()
                .enumerate()
                .map(|(i, v)| restore_secret_value(v, carr.get(i)))
                .collect(),
        ),
        _ => proposed.clone(),
    }
}

fn restore_profile_secrets(
    proposed: &mut serde_json::Map<String, Value>,
    current: &serde_json::Map<String, Value>,
) {
    let keys: Vec<String> = proposed.keys().cloned().collect();
    for k in keys {
        if (k == "extra_headers" || is_secret_field(&k))
            && let Some(val) = proposed.get(&k)
        {
            let restored = restore_secret_value(val, current.get(&k));
            proposed.insert(k, restored);
        }
    }
}

/// Replace `"***"` secret placeholders with stored values from the same connection/profile id
/// (exact parity with `model_catalog.py::restore_catalog_secrets`).
pub fn restore_catalog_secrets(proposed: &Value, current: &Value) -> Value {
    let mut out = proposed.clone();

    let mut cur_conns = std::collections::HashMap::<String, serde_json::Map<String, Value>>::new();
    if let Some(arr) = current.get("connections").and_then(Value::as_array) {
        for c in arr {
            if let Some(obj) = c.as_object()
                && let Some(id) = obj.get("id").and_then(Value::as_str)
                && !id.is_empty()
            {
                cur_conns.insert(id.to_string(), obj.clone());
            }
        }
    }
    if let Some(arr) = out.get_mut("connections").and_then(Value::as_array_mut) {
        for c in arr {
            if let Some(obj) = c.as_object_mut()
                && let Some(id) = obj.get("id").and_then(Value::as_str).map(str::to_string)
                && let Some(cur) = cur_conns.get(&id)
            {
                restore_profile_secrets(obj, cur);
            }
        }
    }

    if let Some(services) = out.get_mut("services").and_then(Value::as_object_mut) {
        let cur_services = current.get("services").and_then(Value::as_object);
        for (svc_name, svc_val) in services.iter_mut() {
            let mut cur_profiles =
                std::collections::HashMap::<String, serde_json::Map<String, Value>>::new();
            if let Some(arr) = cur_services
                .and_then(|s| s.get(svc_name))
                .and_then(|s| s.get("profiles"))
                .and_then(Value::as_array)
            {
                for p in arr {
                    if let Some(obj) = p.as_object()
                        && let Some(id) = obj.get("id").and_then(Value::as_str)
                        && !id.is_empty()
                    {
                        cur_profiles.insert(id.to_string(), obj.clone());
                    }
                }
            }
            if let Some(arr) = svc_val.get_mut("profiles").and_then(Value::as_array_mut) {
                for p in arr {
                    if let Some(obj) = p.as_object_mut()
                        && let Some(id) = obj.get("id").and_then(Value::as_str).map(str::to_string)
                        && let Some(cur) = cur_profiles.get(&id)
                    {
                        restore_profile_secrets(obj, cur);
                    }
                }
            }
        }
    }
    out
}

#[derive(Debug, Deserialize)]
pub struct CatalogUpdatePayload {
    pub catalog: Value,
}

impl CatalogUpdatePayload {
    /// Returns `true` if any profile uses Codex OAuth bindings that require Python's
    /// `reconcile_codex_catalog_update`.
    pub fn touches_codex_binding(&self) -> bool {
        let has_codex = |v: &Value| {
            v.get("binding")
                .and_then(Value::as_str)
                .is_some_and(|b| b.to_ascii_lowercase().contains("codex"))
        };
        if let Some(conns) = self.catalog.get("connections").and_then(Value::as_array)
            && conns.iter().any(has_codex)
        {
            return true;
        }
        if let Some(services) = self.catalog.get("services").and_then(Value::as_object) {
            for svc in services.values() {
                if let Some(profs) = svc.get("profiles").and_then(Value::as_array)
                    && profs.iter().any(has_codex)
                {
                    return true;
                }
            }
        }
        false
    }
}

pub async fn put_catalog_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CatalogUpdatePayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if !payload.catalog.is_object() {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "catalog must be a JSON object",
        );
    }
    let catalog_path = paths.settings_dir().join("model_catalog.json");
    let current = if catalog_path.is_file() {
        fs::read_to_string(&catalog_path)
            .ok()
            .and_then(|s| serde_json::from_str::<Value>(&s).ok())
            .unwrap_or_else(|| json!({}))
    } else {
        json!({})
    };
    let restored = restore_catalog_secrets(&payload.catalog, &current);
    if let Some(parent) = catalog_path.parent()
        && let Err(e) = fs::create_dir_all(parent)
    {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}"));
    }
    let serialized = match serde_json::to_string_pretty(&restored) {
        Ok(s) => s,
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")),
    };
    let tmp_path =
        catalog_path.with_extension(format!("json.tmp.{}", uuid::Uuid::new_v4().simple()));
    if let Err(e) = fs::write(&tmp_path, serialized) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}"));
    }
    if let Err(e) = fs::rename(&tmp_path, &catalog_path) {
        let _ = fs::remove_file(&tmp_path);
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}"));
    }
    Json(json!({ "catalog": redact_catalog_secrets(&restored) })).into_response()
}

fn web_fetch_settings_payload(settings: &RuntimeSettingsService) -> Value {
    let file_sys = settings.load_system(false);
    let eff_sys = settings.load_system(true);
    let stored = if file_sys.web_fetch_backend.trim().is_empty() {
        "local".to_string()
    } else {
        file_sys.web_fetch_backend
    };
    let effective = if eff_sys.web_fetch_backend.trim().is_empty() {
        "local".to_string()
    } else {
        eff_sys.web_fetch_backend
    };
    json!({
        "settings": { "backend": stored },
        "effective": { "backend": effective },
        "choices": [
            { "value": "local", "label": "Local", "requires_api_key": false },
            { "value": "deepseek", "label": "DeepSeek Fetch", "requires_api_key": true },
            { "value": "webrouter", "label": "WebRouter", "requires_api_key": false },
        ],
    })
}

pub async fn get_web_fetch_settings_handler(
    settings: RuntimeSettingsService,
    user: CurrentUser,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    Json(web_fetch_settings_payload(&settings)).into_response()
}

#[derive(Debug, Deserialize)]
pub struct WebFetchSettingsUpdatePayload {
    pub backend: String,
}

pub async fn put_web_fetch_settings_handler(
    settings: RuntimeSettingsService,
    user: CurrentUser,
    payload: WebFetchSettingsUpdatePayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let backend = payload.backend.trim().to_ascii_lowercase();
    if !matches!(backend.as_str(), "local" | "deepseek" | "webrouter") {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Unsupported web fetch backend. Supported: local, deepseek, webrouter.",
        );
    }
    let mut current = settings.load_system(false);
    current.web_fetch_backend = backend;
    if let Err(e) = settings.save_system(&current) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}"));
    }
    Json(web_fetch_settings_payload(&settings)).into_response()
}
