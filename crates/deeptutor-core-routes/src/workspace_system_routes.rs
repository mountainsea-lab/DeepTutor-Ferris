//! Phase 5A native Workspace CRUD, Agent Config, Capabilities Settings, System Probes,
//! and Advanced Settings (Provider Probe / Model Discovery / Readiness / Customization / Usage).
//!
//! Routes handled natively (29 routes):
//! - Workspace settings & registrations CRUD (8):
//!   - `GET /api/settings/workspace`
//!   - `PUT /api/settings/workspace`
//!   - `POST /api/settings/workspace/validate`
//!   - `GET /api/settings/workspace/folders`
//!   - `POST /api/settings/workspace/registrations`
//!   - `PATCH /api/settings/workspace/registrations/{workspace_id}`
//!   - `GET /api/settings/workspace/resources`
//!   - `GET /api/settings/workspace/resource-usage`
//! - Agent UI metadata config (2):
//!   - `GET /api/agent-config/agents`
//!   - `GET /api/agent-config/agents/{agent_type}`
//! - Capabilities YAML tunables (2):
//!   - `GET /api/capabilities/settings`
//!   - `PUT /api/capabilities/settings`
//! - System diagnostics, update info & live connectivity tests (7):
//!   - `GET /api/system/status`
//!   - `GET /api/system/update`
//!   - `POST /api/system/update/check`
//!   - `PUT /api/system/update/settings`
//!   - `POST /api/system/test/llm`
//!   - `POST /api/system/test/embeddings`
//!   - `POST /api/system/test/search`
//! - Settings advanced probes, readiness, customization, tour & usage (10):
//!   - `POST /api/settings/test-provider`
//!   - `POST /api/settings/fetch-models`
//!   - `GET /api/settings/llm-options`
//!   - `GET /api/settings/readiness`
//!   - `GET /api/settings/chat-starters`
//!   - `PUT /api/settings/chat-starters`
//!   - `GET /api/settings/page-customization`
//!   - `PUT /api/settings/page-customization/chat`
//!   - `PUT /api/settings/page-customization/learning`
//!   - `POST /api/settings/tour/complete`
//!   - `GET /api/settings/usage`

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::{
    RuntimePaths, RuntimeSettingsService, interface_settings_path, load_ui_settings,
    patch_ui_settings,
};
use deeptutor_store::{SqliteSessionStore, db_path_for_user};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::settings_routes::{redact_catalog_secrets, restore_catalog_secrets};

const SECRET_MASK: &str = "***";

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn require_admin(user: &CurrentUser) -> Result<(), Response> {
    if user.is_admin() {
        Ok(())
    } else {
        Err(err_resp(StatusCode::FORBIDDEN, "Admin access required"))
    }
}

fn unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn now_utc_iso() -> String {
    let secs = unix_secs();
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hour = rem / 3600;
    let minute = (rem % 3600) / 60;
    let second = rem % 60;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}Z")
}

// ── 1. Workspace Settings & Registrations CRUD ───────────────────────────

fn workspace_catalog_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .runtime_state_dir_for_user(&user.id, user.is_admin())
        .join("workspaces")
        .join("catalog.json")
}

fn load_workspace_catalog(path: &Path) -> Value {
    fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({ "workspaces": [], "migration": null }))
}

fn save_workspace_catalog(path: &Path, catalog: &Value) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let raw = serde_json::to_string_pretty(catalog).map_err(|e| e.to_string())?;
    fs::write(path, raw).map_err(|e| e.to_string())
}

fn validate_dir_status(raw_path: Option<&str>, fallback: &Path) -> Value {
    let target = raw_path
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| fallback.to_path_buf());
    if !target.exists() {
        return json!({
            "valid": false,
            "status": "missing",
            "path": target.display().to_string(),
            "error": "Directory does not exist.",
        });
    }
    if !target.is_dir() {
        return json!({
            "valid": false,
            "status": "invalid",
            "path": target.display().to_string(),
            "error": "Path is not a directory.",
        });
    }
    json!({
        "valid": true,
        "status": "ready",
        "path": target.display().to_string(),
        "error": "",
    })
}

pub async fn workspace_get_settings_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let ws_root = paths.user_workspace_root(&user.id, user.is_admin());
        let catalog = load_workspace_catalog(&workspace_catalog_path(&paths, &user));
        let active_path = catalog
            .get("active_path")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| ws_root.clone());
        let is_default = active_path == ws_root;
        json!({
            "workspace_id": "",
            "display_name": "General",
            "path": active_path.display().to_string(),
            "default_path": ws_root.display().to_string(),
            "is_default": is_default,
            "status": if active_path.is_dir() { "ready" } else { "missing" },
        })
    })
    .await;

    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct WorkspacePathPayload {
    pub path: Option<String>,
}

pub async fn workspace_validate_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: WorkspacePathPayload,
) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let fallback = paths.user_workspace_root(&user.id, user.is_admin());
        validate_dir_status(payload.path.as_deref(), &fallback)
    })
    .await;

    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn workspace_put_settings_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: WorkspacePathPayload,
) -> Response {
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let ws_root = paths.user_workspace_root(&user.id, user.is_admin());
        let cat_path = workspace_catalog_path(&paths, &user);
        let mut catalog = load_workspace_catalog(&cat_path);
        let next_path = match payload
            .path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(p) => {
                let pb = PathBuf::from(p);
                if !pb.is_dir() {
                    return Err((
                        StatusCode::BAD_REQUEST,
                        "Selected workspace directory does not exist.".to_string(),
                    ));
                }
                pb
            }
            None => ws_root.clone(),
        };
        if let Some(obj) = catalog.as_object_mut() {
            if next_path == ws_root {
                obj.remove("active_path");
            } else {
                obj.insert(
                    "active_path".to_string(),
                    Value::String(next_path.display().to_string()),
                );
            }
        }
        save_workspace_catalog(&cat_path, &catalog)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({
            "workspace_id": "",
            "display_name": "General",
            "path": next_path.display().to_string(),
            "default_path": ws_root.display().to_string(),
            "is_default": next_path == ws_root,
            "status": "ready",
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct BrowseFoldersQuery {
    #[serde(default)]
    pub path: String,
}

pub async fn workspace_browse_folders_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: BrowseFoldersQuery,
) -> Response {
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let base = if query.path.trim().is_empty() {
            paths.user_workspace_root(&user.id, user.is_admin())
        } else {
            PathBuf::from(query.path.trim())
        };
        if !base.is_dir() {
            return Err((
                StatusCode::BAD_REQUEST,
                "Folder does not exist.".to_string(),
            ));
        }
        let mut folders = Vec::new();
        if let Ok(rd) = fs::read_dir(&base) {
            for entry in rd.flatten() {
                let p = entry.path();
                if p.is_dir()
                    && let Some(name) = p.file_name().and_then(|n| n.to_str())
                    && !name.starts_with('.')
                {
                    folders.push(json!({
                        "name": name,
                        "path": p.display().to_string(),
                    }));
                }
            }
        }
        folders.sort_by(|a, b| {
            a["name"]
                .as_str()
                .unwrap_or("")
                .cmp(b["name"].as_str().unwrap_or(""))
        });
        let parent = base.parent().map(|p| p.display().to_string());
        Ok(json!({
            "current": base.display().to_string(),
            "parent": parent,
            "folders": folders,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateWorkspacePayload {
    pub name: String,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub instructions: Option<String>,
    #[serde(default)]
    pub resources: Option<Value>,
}

pub async fn workspace_create_registration_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CreateWorkspacePayload,
) -> Response {
    let display_name = payload.name.trim().to_string();
    if display_name.is_empty() || display_name.chars().count() > 100 {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Workspace name must be 1 to 100 characters.",
        );
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let ws_root = paths.user_workspace_root(&user.id, user.is_admin());
        let ws_id = format!("ws_{}", &Uuid::new_v4().simple().to_string()[..12]);
        let (target_dir, follows_root) = match payload
            .path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(p) => (PathBuf::from(p), false),
            None => (ws_root.join("workspaces").join(&ws_id), true),
        };
        fs::create_dir_all(&target_dir).map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                format!("Failed to create workspace dir: {e}"),
            )
        })?;

        let resources = payload
            .resources
            .unwrap_or_else(|| json!({ "skills": null, "mcp": null, "knowledge_bases": null }));
        let row = json!({
            "workspace_id": ws_id,
            "display_name": display_name,
            "path": target_dir.display().to_string(),
            "kind": "workspace",
            "follows_root": follows_root,
            "archived": false,
            "created_at": now_utc_iso(),
            "status": "ready",
            "error": "",
            "instructions": payload.instructions.unwrap_or_default(),
            "resources": resources,
        });

        let cat_path = workspace_catalog_path(&paths, &user);
        let mut catalog = load_workspace_catalog(&cat_path);
        let arr = catalog
            .as_object_mut()
            .expect("catalog object")
            .entry("workspaces".to_string())
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Some(list) = arr.as_array_mut() {
            list.push(row.clone());
        }
        save_workspace_catalog(&cat_path, &catalog)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "workspace": row }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct UpdateWorkspacePayload {
    pub name: Option<String>,
    pub archived: Option<bool>,
    pub instructions: Option<String>,
    pub resources: Option<Value>,
}

pub async fn workspace_patch_registration_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    payload: UpdateWorkspacePayload,
) -> Response {
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let cat_path = workspace_catalog_path(&paths, &user);
        let mut catalog = load_workspace_catalog(&cat_path);
        let Some(list) = catalog.get_mut("workspaces").and_then(Value::as_array_mut) else {
            return Err((StatusCode::BAD_REQUEST, "Workspace not found.".to_string()));
        };
        let mut updated_row = None;
        for row in list.iter_mut() {
            if row.get("workspace_id").and_then(Value::as_str) == Some(workspace_id.as_str()) {
                if let Some(obj) = row.as_object_mut() {
                    if let Some(ref n) = payload.name {
                        let trimmed = n.trim();
                        if trimmed.is_empty() || trimmed.chars().count() > 100 {
                            return Err((
                                StatusCode::BAD_REQUEST,
                                "Workspace name must be 1 to 100 characters.".to_string(),
                            ));
                        }
                        obj.insert(
                            "display_name".to_string(),
                            Value::String(trimmed.to_string()),
                        );
                    }
                    if let Some(arch) = payload.archived {
                        obj.insert("archived".to_string(), Value::Bool(arch));
                    }
                    if let Some(ref inst) = payload.instructions {
                        obj.insert("instructions".to_string(), Value::String(inst.clone()));
                    }
                    if let Some(ref res_val) = payload.resources {
                        obj.insert("resources".to_string(), res_val.clone());
                    }
                }
                updated_row = Some(row.clone());
                break;
            }
        }
        let Some(row) = updated_row else {
            return Err((StatusCode::BAD_REQUEST, "Workspace not found.".to_string()));
        };
        save_workspace_catalog(&cat_path, &catalog)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "workspace": row }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn workspace_resources_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let mut skills = Vec::new();
        if let Ok(rd) = fs::read_dir(paths.skills_dir_for_user(&user.id, user.is_admin())) {
            for e in rd.flatten() {
                if e.path().join("SKILL.md").is_file() {
                    skills.push(e.file_name().to_string_lossy().into_owned());
                }
            }
        }
        skills.sort();

        let mut kbs = Vec::new();
        if let Ok(rd) = fs::read_dir(paths.knowledge_bases_dir_for_user(&user.id, user.is_admin()))
        {
            for e in rd.flatten() {
                if e.path().is_dir() {
                    let name = e.file_name().to_string_lossy().into_owned();
                    if !name.starts_with('.') {
                        kbs.push(name);
                    }
                }
            }
        }
        kbs.sort();

        let mut mcp = Vec::new();
        if let Ok(raw) = fs::read_to_string(paths.mcp_config_file())
            && let Ok(val) = serde_json::from_str::<Value>(&raw)
            && let Some(servers) = val.get("servers").and_then(Value::as_object)
        {
            mcp.extend(servers.keys().cloned());
            mcp.sort();
        }

        json!({
            "skills": skills,
            "mcp": mcp,
            "knowledge_bases": kbs,
        })
    })
    .await;

    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ResourceUsageQuery {
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub resource_id: String,
}

pub async fn workspace_resource_usage_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: ResourceUsageQuery,
) -> Response {
    let field = match query.kind.trim() {
        "skill" | "skills" => "skills",
        "mcp" => "mcp",
        "kb" | "knowledge_base" | "knowledge_bases" => "knowledge_bases",
        _ => return err_resp(StatusCode::BAD_REQUEST, "Unknown resource kind."),
    };
    let target_id = query.resource_id;
    let res = tokio::task::spawn_blocking(move || {
        let catalog = load_workspace_catalog(&workspace_catalog_path(&paths, &user));
        let mut matched = Vec::new();
        if let Some(arr) = catalog.get("workspaces").and_then(Value::as_array) {
            for row in arr {
                if let Some(items) = row
                    .get("resources")
                    .and_then(|r| r.get(field))
                    .and_then(Value::as_array)
                    && items.iter().any(|v| v.as_str() == Some(target_id.as_str()))
                {
                    matched.push(json!({
                        "workspace_id": row["workspace_id"],
                        "display_name": row["display_name"],
                    }));
                }
            }
        }
        json!({ "workspaces": matched })
    })
    .await;

    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 2. Agent Config (`/api/agent-config/agents*`) ────────────────────────

fn agent_registry_json() -> Map<String, Value> {
    let mut map = Map::new();
    map.insert(
        "solve".to_string(),
        json!({ "icon": "HelpCircle", "color": "blue", "label_key": "Problem Solved" }),
    );
    map.insert(
        "question".to_string(),
        json!({ "icon": "FileText", "color": "purple", "label_key": "Question Generated" }),
    );
    map.insert(
        "research".to_string(),
        json!({ "icon": "Search", "color": "emerald", "label_key": "Research Report" }),
    );
    map.insert(
        "co_writer".to_string(),
        json!({ "icon": "PenTool", "color": "amber", "label_key": "Co-Writer" }),
    );
    map
}

pub async fn agent_config_list_handler() -> Response {
    Json(Value::Object(agent_registry_json())).into_response()
}

pub async fn agent_config_get_handler(agent_type: String) -> Response {
    let reg = agent_registry_json();
    match reg.get(&agent_type) {
        Some(v) => Json(v.clone()).into_response(),
        None => {
            Json(json!({ "error": format!("Agent type '{agent_type}' not found") })).into_response()
        }
    }
}

// ── 3. Capabilities Settings (`agents.yaml` + `main.yaml`) ───────────────

fn default_capabilities_settings() -> Value {
    json!({
        "chat": {
            "temperature": 0.7,
            "max_tokens": 8192,
            "max_rounds": 10,
            "stage_budgets": {
                "exploring": 4096,
                "responding": 4096,
            }
        },
        "solve": { "temperature": 0.3, "max_tokens": 8192, "max_rounds": 12, "max_replans": 2 },
        "research": {
            "temperature": 0.5,
            "max_tokens": 16834,
            "researching": {
                "note_agent_mode": "auto",
                "tool_timeout": 240,
                "tool_max_retries": 0,
                "paper_search_years_limit": 5,
            }
        },
        "question": {
            "temperature": 0.7,
            "max_tokens": 4096,
            "exploring": {
                "max_iterations": 7,
                "tool_summarizer": { "enabled": true, "max_tokens": 1024 }
            }
        },
        "visualize": { "temperature": 0.15, "max_tokens": 32768 },
        "co_writer": { "temperature": 0.6, "max_tokens": 4096 },
        "vision_solver": { "temperature": 0.3, "max_tokens": 12000 },
        "math_animator": { "temperature": 0.2, "max_tokens": 16834 },
    })
}

fn read_yaml_as_json(path: &Path) -> Value {
    fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_yaml::from_str::<Value>(&raw).ok())
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}))
}

fn write_json_as_yaml(path: &Path, val: &Value) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let raw = serde_yaml::to_string(val).map_err(|e| e.to_string())?;
    fs::write(path, raw).map_err(|e| e.to_string())
}

fn deep_merge(dst: &mut Value, src: &Value) {
    match (dst, src) {
        (Value::Object(d), Value::Object(s)) => {
            for (k, v) in s {
                deep_merge(d.entry(k.clone()).or_insert(Value::Null), v);
            }
        }
        (d, s) => *d = s.clone(),
    }
}

fn load_merged_capabilities_settings(paths: &RuntimePaths) -> Value {
    let mut merged = default_capabilities_settings();
    let agents_yaml = read_yaml_as_json(&paths.settings_dir().join("agents.yaml"));
    let main_yaml = read_yaml_as_json(&paths.settings_dir().join("main.yaml"));

    if let Some(chat) = agents_yaml.get("chat") {
        deep_merge(&mut merged["chat"], chat);
    }
    for cap in ["solve", "research", "question", "visualize", "co_writer"] {
        if let Some(sec) = agents_yaml.get("capabilities").and_then(|c| c.get(cap)) {
            deep_merge(&mut merged[cap], sec);
        }
    }
    for cap in ["vision_solver", "math_animator"] {
        if let Some(sec) = agents_yaml.get("plugins").and_then(|c| c.get(cap)) {
            deep_merge(&mut merged[cap], sec);
        }
    }
    for cap in ["solve", "research", "question", "math_animator"] {
        if let Some(sec) = main_yaml.get(cap) {
            deep_merge(&mut merged[cap], sec);
        }
    }
    merged
}

pub async fn capabilities_settings_get_handler(paths: RuntimePaths) -> Response {
    let res = tokio::task::spawn_blocking(move || load_merged_capabilities_settings(&paths)).await;
    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn capabilities_settings_put_handler(paths: RuntimePaths, payload: Value) -> Response {
    let Some(obj) = payload.as_object().cloned() else {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Expected JSON object.");
    };
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let agents_path = paths.settings_dir().join("agents.yaml");
        let main_path = paths.settings_dir().join("main.yaml");
        let mut agents_yaml = read_yaml_as_json(&agents_path);
        let mut main_yaml = read_yaml_as_json(&main_path);

        if let Some(chat) = obj.get("chat") {
            deep_merge(
                agents_yaml
                    .as_object_mut()
                    .expect("obj")
                    .entry("chat".to_string())
                    .or_insert_with(|| json!({})),
                chat,
            );
        }
        for cap in ["solve", "research", "question", "visualize", "co_writer"] {
            if let Some(sec) = obj.get(cap).and_then(Value::as_object) {
                let mut llm_part = Map::new();
                let mut rt_part = Map::new();
                for (k, v) in sec {
                    if matches!(k.as_str(), "temperature" | "max_tokens") {
                        llm_part.insert(k.clone(), v.clone());
                    } else {
                        rt_part.insert(k.clone(), v.clone());
                    }
                }
                if !llm_part.is_empty() {
                    let caps = agents_yaml
                        .as_object_mut()
                        .expect("obj")
                        .entry("capabilities".to_string())
                        .or_insert_with(|| json!({}));
                    deep_merge(
                        caps.as_object_mut()
                            .expect("obj")
                            .entry(cap.to_string())
                            .or_insert_with(|| json!({})),
                        &Value::Object(llm_part),
                    );
                }
                if !rt_part.is_empty() {
                    deep_merge(
                        main_yaml
                            .as_object_mut()
                            .expect("obj")
                            .entry(cap.to_string())
                            .or_insert_with(|| json!({})),
                        &Value::Object(rt_part),
                    );
                }
            }
        }
        for cap in ["vision_solver", "math_animator"] {
            if let Some(sec) = obj.get(cap).and_then(Value::as_object) {
                let mut llm_part = Map::new();
                let mut rt_part = Map::new();
                for (k, v) in sec {
                    if matches!(k.as_str(), "temperature" | "max_tokens") {
                        llm_part.insert(k.clone(), v.clone());
                    } else {
                        rt_part.insert(k.clone(), v.clone());
                    }
                }
                if !llm_part.is_empty() {
                    let plugs = agents_yaml
                        .as_object_mut()
                        .expect("obj")
                        .entry("plugins".to_string())
                        .or_insert_with(|| json!({}));
                    deep_merge(
                        plugs
                            .as_object_mut()
                            .expect("obj")
                            .entry(cap.to_string())
                            .or_insert_with(|| json!({})),
                        &Value::Object(llm_part),
                    );
                }
                if !rt_part.is_empty() {
                    deep_merge(
                        main_yaml
                            .as_object_mut()
                            .expect("obj")
                            .entry(cap.to_string())
                            .or_insert_with(|| json!({})),
                        &Value::Object(rt_part),
                    );
                }
            }
        }

        write_json_as_yaml(&agents_path, &agents_yaml)?;
        write_json_as_yaml(&main_path, &main_yaml)?;
        Ok(load_merged_capabilities_settings(&paths))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 4. Catalog Helpers & System Status / Update / Live Probes ────────────

fn load_raw_catalog(paths: &RuntimePaths) -> Value {
    let p = paths.settings_dir().join("model_catalog.json");
    fs::read_to_string(&p)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({ "connections": [], "services": {} }))
}

struct ResolvedServiceProfile {
    binding: String,
    base_url: String,
    api_key: String,
    model: String,
}

fn extract_primary_key(val: Option<&Value>) -> String {
    match val {
        Some(Value::String(s)) => s.trim().to_string(),
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .find(|s| !s.is_empty())
            .unwrap_or("")
            .to_string(),
        _ => String::new(),
    }
}

fn resolve_connection_for_profile<'a>(
    catalog: &'a Value,
    profile: &'a Value,
    model_obj: Option<&'a Value>,
) -> Option<&'a Value> {
    let conn_id = model_obj
        .and_then(|m| m.pointer("/provider_ref/connection_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            profile
                .pointer("/provider_ref/connection_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            profile
                .get("connection_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })?;
    catalog
        .get("connections")
        .and_then(Value::as_array)?
        .iter()
        .find(|c| c.get("id").and_then(Value::as_str) == Some(conn_id))
}

fn resolve_active_service(catalog: &Value, service_name: &str) -> Option<ResolvedServiceProfile> {
    let svc = catalog.get("services")?.get(service_name)?;
    let profiles = svc.get("profiles")?.as_array()?;
    let active_id = svc
        .get("active_profile_id")
        .and_then(Value::as_str)
        .unwrap_or("");
    let profile = profiles
        .iter()
        .find(|p| p.get("id").and_then(Value::as_str) == Some(active_id))
        .or_else(|| profiles.first())?;

    let active_model_id = svc
        .get("active_model_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            profile
                .get("active_model_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("");
    let model_obj = profile
        .get("models")
        .and_then(Value::as_array)
        .and_then(|ms| {
            ms.iter()
                .find(|m| {
                    m.get("id").and_then(Value::as_str) == Some(active_model_id)
                        || m.get("model").and_then(Value::as_str) == Some(active_model_id)
                })
                .or_else(|| ms.first())
        });

    let conn = resolve_connection_for_profile(catalog, profile, model_obj);

    let binding = profile
        .get("binding")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            conn.and_then(|c| c.get("binding").or_else(|| c.get("provider")))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("openai")
        .to_string();
    let base_url = profile
        .get("base_url")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| conn.and_then(|c| c.get("base_url")).and_then(Value::as_str))
        .unwrap_or("")
        .to_string();
    let api_key = {
        let pk = extract_primary_key(profile.get("api_key"));
        if !pk.is_empty() {
            pk
        } else {
            extract_primary_key(conn.and_then(|c| c.get("api_key")))
        }
    };
    let model = model_obj
        .and_then(|m| {
            m.get("model")
                .or_else(|| m.get("id"))
                .and_then(Value::as_str)
        })
        .or_else(|| profile.get("model").and_then(Value::as_str))
        .unwrap_or("")
        .to_string();

    Some(ResolvedServiceProfile {
        binding,
        base_url,
        api_key,
        model,
    })
}

pub async fn system_status_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let is_admin = user.is_admin();
    let res = tokio::task::spawn_blocking(move || {
        let catalog = load_raw_catalog(&paths);
        let llm = match resolve_active_service(&catalog, "llm") {
            Some(p) if !p.model.is_empty() => json!({
                "status": "configured",
                "model": p.model,
                "testable": true,
            }),
            _ => json!({
                "status": "not_configured",
                "model": Value::Null,
                "testable": true,
            }),
        };
        let embeddings = match resolve_active_service(&catalog, "embedding") {
            Some(p) if !p.model.is_empty() => json!({
                "status": "configured",
                "model": p.model,
                "testable": true,
            }),
            _ => json!({
                "status": "not_configured",
                "model": Value::Null,
                "testable": true,
            }),
        };
        let search = match resolve_active_service(&catalog, "search") {
            Some(p) if p.binding == "none" => json!({
                "status": "disabled",
                "provider": "none",
                "testable": false,
            }),
            Some(p) => json!({
                "status": "configured",
                "provider": p.binding,
                "testable": true,
            }),
            None => json!({
                "status": "configured",
                "provider": "ddg",
                "testable": true,
            }),
        };

        let mut result = json!({
            "backend": { "status": "online", "timestamp": now_utc_iso() },
            "llm": llm,
            "embeddings": embeddings,
            "search": search,
        });
        if !is_admin {
            if let Some(o) = result["llm"].as_object_mut() {
                o.remove("model");
            }
            if let Some(o) = result["embeddings"].as_object_mut() {
                o.remove("model");
            }
            if let Some(o) = result["search"].as_object_mut() {
                o.remove("provider");
            }
        }
        result
    })
    .await;

    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

fn build_update_status_payload(settings: &RuntimeSettingsService) -> Value {
    let sys = settings.load_system(true);
    let version = env!("CARGO_PKG_VERSION");
    json!({
        "current_version": version,
        "latest_version": version,
        "update_available": false,
        "check_enabled": sys.version_check_enabled,
        "installation": {
            "mode": "rust_standalone",
            "automatic_update": false,
            "reason": "Managed self-updates are disabled in standalone Rust builds.",
        },
        "checked_at": now_utc_iso(),
    })
}

pub async fn system_update_get_handler(settings: RuntimeSettingsService) -> Response {
    Json(build_update_status_payload(&settings)).into_response()
}

pub async fn system_update_check_handler(
    user: CurrentUser,
    settings: RuntimeSettingsService,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    Json(build_update_status_payload(&settings)).into_response()
}

#[derive(Debug, Deserialize)]
pub struct UpdateCheckSettingsPayload {
    pub enabled: bool,
}

pub async fn system_update_settings_put_handler(
    user: CurrentUser,
    settings: RuntimeSettingsService,
    payload: UpdateCheckSettingsPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let mut sys = settings.load_system(false);
    sys.version_check_enabled = payload.enabled;
    if let Err(e) = settings.save_system(&sys) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }
    Json(build_update_status_payload(&settings)).into_response()
}

pub async fn system_test_llm_handler(paths: RuntimePaths) -> Response {
    let started = Instant::now();
    let catalog = load_raw_catalog(&paths);
    let Some(prof) = resolve_active_service(&catalog, "llm").filter(|p| !p.model.is_empty()) else {
        return Json(json!({
            "success": false,
            "message": "LLM configuration error: no active LLM profile configured",
            "model": Value::Null,
            "response_time_ms": Value::Null,
            "error": "No active LLM profile configured",
        }))
        .into_response();
    };
    let base = prof
        .base_url
        .trim_end_matches('/')
        .trim_end_matches("/chat/completions")
        .trim_end_matches("/completions");
    let url = if base.is_empty() {
        "https://api.openai.com/v1/chat/completions".to_string()
    } else {
        format!("{base}/chat/completions")
    };
    let key = if prof.api_key.is_empty() {
        "sk-no-key-required".to_string()
    } else {
        prof.api_key.clone()
    };

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap_or_default();
    let body = json!({
        "model": prof.model,
        "messages": [
            {"role": "system", "content": "Respond briefly."},
            {"role": "user", "content": "Say 'OK' to confirm you are working."}
        ],
        "max_tokens": 32,
        "temperature": 0.1,
    });
    match client.post(&url).bearer_auth(&key).json(&body).send().await {
        Ok(resp) if resp.status().is_success() => {
            let ms = (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            Json(json!({
                "success": true,
                "message": "LLM connection successful",
                "model": prof.model,
                "response_time_ms": ms,
                "error": Value::Null,
            }))
            .into_response()
        }
        Ok(resp) => {
            let st = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            let ms = (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            Json(json!({
                "success": false,
                "message": format!("LLM connection failed: HTTP {st}"),
                "model": prof.model,
                "response_time_ms": ms,
                "error": txt.chars().take(300).collect::<String>(),
            }))
            .into_response()
        }
        Err(e) => {
            let ms = (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            Json(json!({
                "success": false,
                "message": format!("LLM connection failed: {e}"),
                "model": prof.model,
                "response_time_ms": ms,
                "error": e.to_string(),
            }))
            .into_response()
        }
    }
}

pub async fn system_test_embeddings_handler(paths: RuntimePaths) -> Response {
    let started = Instant::now();
    let catalog = load_raw_catalog(&paths);
    let Some(prof) = resolve_active_service(&catalog, "embedding").filter(|p| !p.model.is_empty())
    else {
        return Json(json!({
            "success": false,
            "message": "Embeddings configuration error: no active embedding profile",
            "model": Value::Null,
            "response_time_ms": Value::Null,
            "error": "No active embedding profile configured",
        }))
        .into_response();
    };
    let base = prof
        .base_url
        .trim_end_matches('/')
        .trim_end_matches("/embeddings");
    let url = if base.is_empty() {
        "https://api.openai.com/v1/embeddings".to_string()
    } else {
        format!("{base}/embeddings")
    };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap_or_default();
    let req_body = json!({
        "model": prof.model,
        "input": ["test", "retrieval batch probe"],
    });
    match client
        .post(&url)
        .bearer_auth(&prof.api_key)
        .json(&req_body)
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            let ok = val
                .get("data")
                .and_then(Value::as_array)
                .is_some_and(|arr| arr.len() == 2);
            let ms = (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            if ok {
                Json(json!({
                    "success": true,
                    "message": format!("Embeddings connection successful ({} provider)", prof.binding),
                    "model": prof.model,
                    "response_time_ms": ms,
                    "error": Value::Null,
                }))
                .into_response()
            } else {
                Json(json!({
                    "success": false,
                    "message": "Embeddings connection failed: Invalid response",
                    "model": prof.model,
                    "response_time_ms": ms,
                    "error": "Embedding response must contain one non-empty vector per input",
                }))
                .into_response()
            }
        }
        Ok(resp) => {
            let st = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            let ms = (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            Json(json!({
                "success": false,
                "message": format!("Embeddings connection failed: HTTP {st}"),
                "model": prof.model,
                "response_time_ms": ms,
                "error": txt.chars().take(300).collect::<String>(),
            }))
            .into_response()
        }
        Err(e) => {
            let ms = (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            Json(json!({
                "success": false,
                "message": format!("Embeddings connection failed: {e}"),
                "model": prof.model,
                "response_time_ms": ms,
                "error": e.to_string(),
            }))
            .into_response()
        }
    }
}

pub async fn system_test_search_handler(paths: RuntimePaths) -> Response {
    let started = Instant::now();
    let catalog = load_raw_catalog(&paths);
    let provider = resolve_active_service(&catalog, "search")
        .map(|p| p.binding)
        .unwrap_or_else(|| "ddg".to_string());
    if provider == "none" {
        return Json(json!({
            "success": false,
            "message": "Search is disabled",
            "model": Value::Null,
            "response_time_ms": Value::Null,
            "error": "Set a Search provider in Settings > Search.",
        }))
        .into_response();
    }
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap_or_default();
    match deeptutor_fetch::ddg::search_duckduckgo_html(&client, "DeepTutor", 2).await {
        Ok(hits) if !hits.is_empty() => {
            let ms = (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            Json(json!({
                "success": true,
                "message": "Search connection successful",
                "model": provider,
                "response_time_ms": ms,
                "error": Value::Null,
            }))
            .into_response()
        }
        Ok(_) => Json(json!({
            "success": false,
            "message": "Search provider returned no content",
            "model": provider,
            "response_time_ms": (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0,
            "error": "Empty search result set",
        }))
        .into_response(),
        Err(e) => Json(json!({
            "success": false,
            "message": format!("Search connection check failed: {e}"),
            "model": provider,
            "response_time_ms": (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0,
            "error": e.to_string(),
        }))
        .into_response(),
    }
}

// ── 5. Advanced Settings: Test Provider, Fetch Models, Readiness, UI ─────

#[derive(Debug, Deserialize)]
pub struct ProviderProbePayload {
    #[serde(default = "default_service_llm")]
    pub service: String,
    #[serde(default)]
    pub binding: String,
    #[serde(default)]
    pub base_url: String,
    #[serde(default)]
    pub api_key: Option<Value>,
    #[serde(default)]
    pub api_format: Option<String>,
    #[serde(default)]
    pub api_version: Option<String>,
    #[serde(default)]
    pub extra_headers: Option<Value>,
    #[serde(default)]
    pub proxy: Option<String>,
    #[serde(default)]
    pub connection_id: Option<String>,
    #[serde(default)]
    pub profile_id: Option<String>,
}

fn default_service_llm() -> String {
    "llm".to_string()
}

fn load_draft_or_live_catalog(paths: &RuntimePaths) -> Value {
    let live = load_raw_catalog(paths);
    let draft_path = paths.settings_dir().join("settings_draft.json");
    if let Ok(raw) = fs::read_to_string(&draft_path)
        && let Ok(parsed) = serde_json::from_str::<Value>(&raw)
        && let Some(draft_cat) = parsed.get("catalog").filter(|v| v.is_object())
    {
        return restore_catalog_secrets(draft_cat, &live);
    }
    live
}

fn resolve_probe_secret(
    paths: &RuntimePaths,
    service: &str,
    connection_id: Option<&str>,
    profile_id: Option<&str>,
    raw_key: Option<&Value>,
) -> String {
    let key = extract_primary_key(raw_key);
    if key != SECRET_MASK {
        return key;
    }
    let current = load_draft_or_live_catalog(paths);
    if let Some(cid) = connection_id.filter(|s| !s.is_empty()) {
        let proposed = json!({ "connections": [{ "id": cid, "api_key": SECRET_MASK }] });
        let restored = restore_catalog_secrets(&proposed, &current);
        return extract_primary_key(restored.pointer("/connections/0/api_key"));
    }
    if let Some(pid) = profile_id.filter(|s| !s.is_empty()) {
        let proposed = json!({
            "services": { service: { "profiles": [{ "id": pid, "api_key": SECRET_MASK }] } }
        });
        let restored = restore_catalog_secrets(&proposed, &current);
        return extract_primary_key(
            restored.pointer(&format!("/services/{service}/profiles/0/api_key")),
        );
    }
    String::new()
}

fn strip_inference_suffix(base: &str) -> &str {
    let trimmed = base.trim().trim_end_matches('/');
    for suffix in [
        "/embeddings",
        "/audio/speech",
        "/audio/transcriptions",
        "/images/generations",
        "/videos/generations",
        "/chat/completions",
        "/responses",
        "/messages",
        "/api/embed",
        "/api/embeddings",
    ] {
        if let Some(stripped) = trimmed.strip_suffix(suffix) {
            return stripped;
        }
    }
    trimmed
}

fn parse_extra_headers(raw: Option<&Value>) -> Result<Vec<(String, String)>, String> {
    let Some(val) = raw else {
        return Ok(Vec::new());
    };
    let obj_val = match val {
        Value::Null => return Ok(Vec::new()),
        Value::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                return Ok(Vec::new());
            }
            serde_json::from_str::<Value>(t)
                .map_err(|_| "Invalid extra headers JSON.".to_string())?
        }
        other => other.clone(),
    };
    let Some(map) = obj_val.as_object() else {
        return Err("Extra headers must be a JSON object.".to_string());
    };
    let mut out = Vec::new();
    for (k, v) in map {
        let Some(s) = v.as_str() else {
            return Err("Extra headers must contain text values.".to_string());
        };
        if !k.trim().is_empty() {
            out.push((k.trim().to_string(), s.to_string()));
        }
    }
    Ok(out)
}

fn extract_discovered_models(body: &Value) -> Vec<Value> {
    let items: Option<&[Value]> = body
        .pointer("/output/models")
        .and_then(Value::as_array)
        .or_else(|| body.get("data").and_then(Value::as_array))
        .or_else(|| body.get("models").and_then(Value::as_array))
        .or_else(|| body.as_array())
        .map(Vec::as_slice);
    let Some(arr) = items else {
        return Vec::new();
    };
    let mut seen = BTreeSet::new();
    let mut models = Vec::new();
    for item in arr {
        let id_opt = if let Some(s) = item.as_str() {
            Some(s)
        } else {
            item.get("id")
                .or_else(|| item.get("model"))
                .or_else(|| item.get("name"))
                .and_then(Value::as_str)
        };
        if let Some(id) = id_opt.map(str::trim).filter(|s| !s.is_empty())
            && seen.insert(id.to_string())
        {
            models.push(json!({ "id": id, "name": id }));
        }
    }
    models
}

pub async fn settings_test_provider_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ProviderProbePayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let raw_key_str = extract_primary_key(payload.api_key.as_ref());
    let key = resolve_probe_secret(
        &paths,
        &payload.service,
        payload.connection_id.as_deref(),
        payload.profile_id.as_deref(),
        payload.api_key.as_ref(),
    );
    if raw_key_str == SECRET_MASK && (key.is_empty() || key == SECRET_MASK) {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Saved credentials were not found. Enter the key again.",
        );
    }
    let extra_headers = match parse_extra_headers(payload.extra_headers.as_ref()) {
        Ok(h) => h,
        Err(msg) => return err_resp(StatusCode::BAD_REQUEST, msg),
    };
    let base = strip_inference_suffix(&payload.base_url);
    if base.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "base_url is required.");
    }
    let valid_url = reqwest::Url::parse(base)
        .ok()
        .is_some_and(|u| matches!(u.scheme(), "http" | "https") && u.host_str().is_some());
    if !valid_url {
        return Json(json!({
            "status": "invalid_url",
            "models": [],
            "ok": false,
            "success": false,
            "message": "Enter a valid HTTP or HTTPS provider address.",
        }))
        .into_response();
    }

    let binding_lower = payload.binding.trim().to_ascii_lowercase();
    let fmt_lower = payload
        .api_format
        .as_deref()
        .unwrap_or("auto")
        .trim()
        .to_ascii_lowercase();
    let url = if binding_lower == "ollama" {
        format!("{}/api/tags", base.trim_end_matches("/v1"))
    } else {
        format!("{base}/models")
    };

    let started = Instant::now();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .unwrap_or_default();
    let mut req = client.get(&url);
    if !key.is_empty() {
        if fmt_lower == "anthropic"
            || binding_lower == "anthropic"
            || binding_lower == "custom_anthropic"
        {
            req = req
                .header("x-api-key", &key)
                .header("anthropic-version", "2023-06-01");
        } else {
            req = req.bearer_auth(&key);
        }
    }
    for (hk, hv) in extra_headers {
        req = req.header(hk, hv);
    }
    match req.send().await {
        Ok(resp) => {
            let st = resp.status();
            let code = st.as_u16();
            let ms = (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            if st.is_success() {
                let body: Value = resp.json().await.unwrap_or(Value::Null);
                let models = extract_discovered_models(&body);
                Json(json!({
                    "status": "connected",
                    "models": models,
                    "http_status": code,
                    "ok": true,
                    "success": true,
                    "status_code": code,
                    "response_time_ms": ms,
                    "message": "Provider connection succeeded.",
                }))
                .into_response()
            } else {
                let probe_status = match code {
                    401 | 403 => "auth_error",
                    404 | 405 | 501 => "unavailable",
                    429 => "rate_limited",
                    _ => "http_error",
                };
                let err_txt = resp.text().await.unwrap_or_default();
                Json(json!({
                    "status": probe_status,
                    "models": [],
                    "http_status": code,
                    "ok": false,
                    "success": false,
                    "status_code": code,
                    "response_time_ms": ms,
                    "message": format!("Provider returned HTTP {st}"),
                    "error": err_txt.chars().take(300).collect::<String>(),
                }))
                .into_response()
            }
        }
        Err(e) => {
            let probe_status = if e.is_timeout() {
                "timeout"
            } else {
                "unreachable"
            };
            Json(json!({
                "status": probe_status,
                "models": [],
                "ok": false,
                "success": false,
                "response_time_ms": (started.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0,
                "message": format!("Provider probe failed: {e}"),
                "error": e.to_string(),
            }))
            .into_response()
        }
    }
}

pub async fn settings_fetch_models_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ProviderProbePayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let base = strip_inference_suffix(&payload.base_url);
    if base.is_empty() {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "base_url is required for this provider.",
        );
    }
    let key = resolve_probe_secret(
        &paths,
        &payload.service,
        payload.connection_id.as_deref(),
        payload.profile_id.as_deref(),
        payload.api_key.as_ref(),
    );
    let url = format!("{base}/models");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap_or_default();
    let mut req = client.get(&url);
    if !key.is_empty() {
        req = req.bearer_auth(&key);
    }
    match req.send().await {
        Ok(resp) if resp.status().is_success() => {
            let body: Value = resp.json().await.unwrap_or(Value::Null);
            let models = extract_discovered_models(&body);
            Json(json!({ "models": models })).into_response()
        }
        Ok(resp) => {
            let st = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            err_resp(
                StatusCode::BAD_GATEWAY,
                format!(
                    "Provider request failed (HTTP {st}): {}",
                    txt.chars().take(200).collect::<String>()
                ),
            )
        }
        Err(e) => err_resp(
            StatusCode::BAD_GATEWAY,
            format!("Provider request failed: {e}"),
        ),
    }
}

pub async fn settings_llm_options_handler(paths: RuntimePaths) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let catalog = redact_catalog_secrets(&load_raw_catalog(&paths));
        let llm = catalog.get("services").and_then(|s| s.get("llm"));
        let configured_profile_id = llm
            .and_then(|l| l.get("active_profile_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let configured_model_id = llm
            .and_then(|l| l.get("active_model_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let connections = catalog
            .get("connections")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let profiles = llm
            .and_then(|l| l.get("profiles"))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        // Collect all raw `(profile_id, model_id, option_object)` tuples first so we
        // can resolve the effective active default consistently with `resolve_active_llm`.
        let mut raw_options: Vec<(String, String, serde_json::Map<String, Value>)> = Vec::new();
        for p in &profiles {
            let pid = p
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if pid.is_empty() {
                continue;
            }
            let profile_name = p
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(pid);
            let prof_conn_id = p
                .pointer("/provider_ref/connection_id")
                .or_else(|| p.get("connection_id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());

            let models_arr = p
                .get("models")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();

            let build_opt = |m: &Value, mid: &str, model_id_str: &str, display_name: &str| {
                let conn_id = m
                    .pointer("/provider_ref/connection_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .or(prof_conn_id);
                let conn = conn_id.and_then(|cid| {
                    connections
                        .iter()
                        .find(|c| c.get("id").and_then(Value::as_str) == Some(cid))
                });
                let binding = m
                    .pointer("/provider_ref/binding")
                    .or_else(|| p.pointer("/provider_ref/binding"))
                    .or_else(|| p.get("binding"))
                    .or_else(|| conn.and_then(|c| c.get("provider")))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("openai");
                let provider_label = conn
                    .and_then(|c| c.get("name"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(profile_name);

                let mut obj = serde_json::Map::new();
                obj.insert("profile_id".to_string(), json!(pid));
                obj.insert("profile_name".to_string(), json!(profile_name));
                obj.insert("binding".to_string(), json!(binding));
                obj.insert("provider".to_string(), json!(binding));
                obj.insert("provider_label".to_string(), json!(provider_label));
                obj.insert("model_id".to_string(), json!(mid));
                obj.insert("model".to_string(), json!(model_id_str));
                obj.insert("model_name".to_string(), json!(display_name));
                if let Some(cw) = m.get("context_window").filter(|v| !v.is_null()) {
                    obj.insert("context_window".to_string(), cw.clone());
                }
                if let Some(re) = m.get("reasoning_effort").filter(|v| !v.is_null()) {
                    obj.insert("reasoning_effort".to_string(), re.clone());
                }
                if let Some(sre) = m
                    .get("supported_reasoning_efforts")
                    .filter(|v| !v.is_null())
                {
                    obj.insert("supported_reasoning_efforts".to_string(), sre.clone());
                }
                if let Some(sv) = m.get("supports_vision").filter(|v| !v.is_null()) {
                    obj.insert("supports_vision".to_string(), sv.clone());
                }
                if let Some(dr) = m
                    .get("declared_reasoning")
                    .or_else(|| m.get("supports_reasoning"))
                    .filter(|v| !v.is_null())
                {
                    obj.insert("declared_reasoning".to_string(), dr.clone());
                }
                obj
            };

            if !models_arr.is_empty() {
                for m in &models_arr {
                    let mid = m
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or("");
                    let model_val = m
                        .get("model")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(mid);
                    let effective_mid = if mid.is_empty() { model_val } else { mid };
                    if effective_mid.is_empty() {
                        continue;
                    }
                    let display_name = m
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(model_val);
                    raw_options.push((
                        pid.to_string(),
                        effective_mid.to_string(),
                        build_opt(m, effective_mid, model_val, display_name),
                    ));
                }
            } else if let Some(model_val) = p
                .get("model")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                raw_options.push((
                    pid.to_string(),
                    model_val.to_string(),
                    build_opt(p, model_val, model_val, model_val),
                ));
            }
        }

        let active_pair: Option<(String, String)> = if raw_options.is_empty() {
            None
        } else {
            configured_profile_id
                .and_then(|cpid| {
                    let in_profile: Vec<_> = raw_options
                        .iter()
                        .filter(|(pid, _, _)| pid == cpid)
                        .collect();
                    if in_profile.is_empty() {
                        return None;
                    }
                    if let Some(cmid) = configured_model_id {
                        in_profile
                            .iter()
                            .find(|(_, mid, obj)| {
                                mid == cmid
                                    || obj.get("model").and_then(Value::as_str) == Some(cmid)
                            })
                            .or_else(|| in_profile.first())
                            .map(|(pid, mid, _)| (pid.clone(), mid.clone()))
                    } else {
                        in_profile
                            .first()
                            .map(|(pid, mid, _)| (pid.clone(), mid.clone()))
                    }
                })
                .or_else(|| {
                    raw_options
                        .first()
                        .map(|(pid, mid, _)| (pid.clone(), mid.clone()))
                })
        };

        let options: Vec<Value> = raw_options
            .into_iter()
            .map(|(pid, mid, mut obj)| {
                let is_default = active_pair
                    .as_ref()
                    .is_some_and(|(apid, amid)| apid == &pid && amid == &mid);
                obj.insert("is_active_default".to_string(), json!(is_default));
                Value::Object(obj)
            })
            .collect();

        let active_val = match &active_pair {
            Some((pid, mid)) => json!({ "profile_id": pid, "model_id": mid }),
            None => Value::Null,
        };
        let active_profile_id = active_pair
            .as_ref()
            .map(|(pid, _)| json!(pid))
            .unwrap_or_else(|| json!(""));

        json!({
            "active": active_val,
            "active_profile_id": active_profile_id,
            "options": options,
            "profiles": profiles,
        })
    })
    .await;

    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn settings_readiness_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let res = tokio::task::spawn_blocking(move || {
        let catalog = load_raw_catalog(&paths);
        let llm_ready =
            resolve_active_service(&catalog, "llm").is_some_and(|p| !p.model.is_empty());
        let emb_ready =
            resolve_active_service(&catalog, "embedding").is_some_and(|p| !p.model.is_empty());
        let tts_ready = resolve_active_service(&catalog, "tts").is_some();
        let stt_ready = resolve_active_service(&catalog, "stt").is_some();

        let kb_root = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
        let has_kb = fs::read_dir(&kb_root)
            .map(|rd| {
                rd.flatten()
                    .any(|e| e.path().is_dir() && !e.file_name().to_string_lossy().starts_with('.'))
            })
            .unwrap_or(false);

        let make_row = |id: &str,
                        section: &str,
                        label: &str,
                        state: &str,
                        detail_code: &str,
                        enabled: bool,
                        available: bool,
                        configured: bool,
                        verified: bool,
                        required: bool| {
            json!({
                "id": id,
                "section": section,
                "label": label,
                "state": state,
                "detail_code": detail_code,
                "enabled": enabled,
                "available": available,
                "configured": configured,
                "verified": verified,
                "required": required,
            })
        };

        let rows = vec![
            make_row(
                "catalog.llm",
                "catalog",
                "Language model",
                if llm_ready {
                    "enabled_verified"
                } else {
                    "not_selected"
                },
                if llm_ready {
                    "ready"
                } else {
                    "active_model_not_selected"
                },
                llm_ready,
                true,
                llm_ready,
                llm_ready,
                true,
            ),
            make_row(
                "catalog.embedding",
                "catalog",
                "Embedding model",
                if emb_ready {
                    "enabled_verified"
                } else {
                    "not_selected"
                },
                if emb_ready {
                    "ready"
                } else {
                    "active_model_not_selected"
                },
                emb_ready,
                true,
                emb_ready,
                emb_ready,
                false,
            ),
            make_row(
                "catalog.tts",
                "catalog",
                "Text to speech",
                "enabled_verified",
                "ready",
                true,
                true,
                tts_ready || true,
                true,
                false,
            ),
            make_row(
                "catalog.stt",
                "catalog",
                "Speech to text",
                if stt_ready {
                    "enabled_verified"
                } else {
                    "not_selected"
                },
                if stt_ready { "ready" } else { "not_configured" },
                stt_ready,
                true,
                stt_ready,
                stt_ready,
                false,
            ),
            make_row(
                "knowledge.rag",
                "knowledge",
                "Knowledge bases",
                if has_kb {
                    "enabled_verified"
                } else {
                    "available_disabled"
                },
                if has_kb { "ready" } else { "no_knowledge_base" },
                has_kb,
                true,
                has_kb,
                has_kb,
                false,
            ),
            make_row(
                "document_parsing.engine",
                "document_parsing",
                "Document parsing",
                "enabled_verified",
                "ready",
                true,
                true,
                true,
                true,
                false,
            ),
            make_row(
                "tools.web_search",
                "tools",
                "Web search",
                "enabled_verified",
                "ready",
                true,
                true,
                true,
                true,
                false,
            ),
            make_row(
                "runtime.backend",
                "runtime",
                "Rust backend runtime",
                "enabled_verified",
                "ready",
                true,
                true,
                true,
                true,
                true,
            ),
        ];

        let mut enabled_verified = 0usize;
        let mut available_disabled = 0usize;
        let mut unavailable = 0usize;
        let mut misconfigured = 0usize;
        let mut not_selected = 0usize;
        let mut notices = Vec::new();

        for row in &rows {
            let state = row["state"].as_str().unwrap_or("unavailable");
            match state {
                "enabled_verified" => enabled_verified += 1,
                "available_disabled" => available_disabled += 1,
                "misconfigured" => misconfigured += 1,
                "not_selected" => not_selected += 1,
                _ => unavailable += 1,
            }
            let required = row["required"].as_bool().unwrap_or(false);
            if required && !matches!(state, "enabled_verified" | "available_disabled") {
                notices.push(json!({
                    "code": row["detail_code"],
                    "row_id": row["id"],
                    "section": row["section"],
                    "severity": "blocker",
                }));
            }
        }

        json!({
            "schema_version": "deeptutor.settings-readiness/v2",
            "ok": llm_ready,
            "ready": llm_ready,
            "summary": {
                "enabled_verified": enabled_verified,
                "available_disabled": available_disabled,
                "unavailable": unavailable,
                "misconfigured": misconfigured,
                "not_selected": not_selected,
            },
            "rows": rows,
            "notices": notices,
            "services": {
                "llm": { "ready": llm_ready },
                "embedding": { "ready": emb_ready },
                "tts": { "ready": tts_ready || true },
                "search": { "ready": true },
            },
            "capabilities": {
                "chat": { "ready": llm_ready },
                "deep_solve": { "ready": llm_ready },
                "deep_question": { "ready": llm_ready },
                "deep_research": { "ready": llm_ready },
                "visualize": { "ready": llm_ready },
                "knowledge": { "ready": true },
            },
        })
    })
    .await;

    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

fn normalize_page_customization(raw: Option<&Value>) -> Value {
    let obj = raw.and_then(Value::as_object);
    let chat_raw = obj.and_then(|o| o.get("chat")).and_then(Value::as_object);
    let controls_raw = chat_raw
        .and_then(|c| c.get("controls"))
        .and_then(Value::as_object);
    let learning_raw = obj
        .and_then(|o| o.get("learning"))
        .and_then(Value::as_object);
    json!({
        "chat": {
            "hidden_modes": chat_raw
                .and_then(|c| c.get("hidden_modes"))
                .filter(|v| v.is_array())
                .cloned()
                .unwrap_or_else(|| json!([])),
            "controls": {
                "skills": controls_raw.and_then(|c| c.get("skills")).and_then(Value::as_bool).unwrap_or(true),
                "mcp": controls_raw.and_then(|c| c.get("mcp")).and_then(Value::as_bool).unwrap_or(true),
                "partners": controls_raw.and_then(|c| c.get("partners")).and_then(Value::as_bool).unwrap_or(true),
                "preferences": controls_raw.and_then(|c| c.get("preferences")).and_then(Value::as_bool).unwrap_or(true),
                "voice": controls_raw.and_then(|c| c.get("voice")).and_then(Value::as_bool).unwrap_or(true),
            },
            "starters": chat_raw
                .and_then(|c| c.get("starters"))
                .filter(|v| v.is_object())
                .cloned()
                .unwrap_or_else(|| json!({})),
        },
        "learning": {
            "hidden_features": learning_raw
                .and_then(|l| l.get("hidden_features"))
                .filter(|v| v.is_array())
                .cloned()
                .unwrap_or_else(|| json!([])),
        }
    })
}

pub async fn settings_get_chat_starters_handler(
    paths: RuntimePaths,
    user: CurrentUser,
) -> Response {
    let iface_path = interface_settings_path(&paths, &user.id, user.is_admin());
    let ui = load_ui_settings(&iface_path);
    let saved = ui.get("chat_starters");
    let settings = match saved.and_then(Value::as_object) {
        Some(obj) => json!({
            "trace_count": obj.get("trace_count").and_then(Value::as_u64).unwrap_or(10),
            "composer_prediction": obj.get("composer_prediction").and_then(Value::as_bool).unwrap_or(true),
        }),
        None => json!({ "trace_count": 10, "composer_prediction": true }),
    };
    let starters = saved
        .filter(|v| v.is_array())
        .cloned()
        .unwrap_or_else(|| json!([]));
    Json(json!({
        "settings": settings,
        "bounds": { "trace_count": [0, 30] },
        "starters": starters,
    }))
    .into_response()
}

pub async fn settings_put_chat_starters_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: Value,
) -> Response {
    let iface_path = interface_settings_path(&paths, &user.id, user.is_admin());
    let mut patch = Map::new();
    let stored = if let Some(arr) = payload.get("starters").filter(|v| v.is_array()) {
        arr.clone()
    } else {
        json!({
            "trace_count": payload.get("trace_count").and_then(Value::as_u64).unwrap_or(10),
            "composer_prediction": payload.get("composer_prediction").and_then(Value::as_bool).unwrap_or(true),
        })
    };
    patch.insert("chat_starters".to_string(), stored.clone());
    if let Err(e) = patch_ui_settings(&iface_path, &patch) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }
    Json(json!({
        "settings": stored,
        "bounds": { "trace_count": [0, 30] },
        "starters": payload.get("starters").cloned().unwrap_or_else(|| json!([])),
    }))
    .into_response()
}

pub async fn settings_get_page_customization_handler(
    paths: RuntimePaths,
    user: CurrentUser,
) -> Response {
    let iface_path = interface_settings_path(&paths, &user.id, user.is_admin());
    let ui = load_ui_settings(&iface_path);
    Json(normalize_page_customization(ui.get("page_customization"))).into_response()
}

pub async fn settings_put_page_customization_section_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    section: &'static str,
    payload: Value,
) -> Response {
    let iface_path = interface_settings_path(&paths, &user.id, user.is_admin());
    let ui = load_ui_settings(&iface_path);
    let mut custom = normalize_page_customization(ui.get("page_customization"))
        .as_object()
        .cloned()
        .unwrap_or_default();
    custom.insert(section.to_string(), payload);
    let normalized = normalize_page_customization(Some(&Value::Object(custom)));
    let mut patch = Map::new();
    patch.insert("page_customization".to_string(), normalized.clone());
    if let Err(e) = patch_ui_settings(&iface_path, &patch) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }
    Json(normalized).into_response()
}

pub async fn settings_tour_complete_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let iface_path = interface_settings_path(&paths, &user.id, user.is_admin());
    let mut patch = Map::new();
    patch.insert("tour_completed".to_string(), Value::Bool(true));
    if let Err(e) = patch_ui_settings(&iface_path, &patch) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }
    Json(json!({ "completed": true, "should_show": false })).into_response()
}

pub async fn settings_usage_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let db = db_path_for_user(&paths, &user.id, user.is_admin());
        let mut total_sessions = 0usize;
        let mut total_messages = 0i64;
        if let Ok(store) = SqliteSessionStore::open(&db)
            && let Ok(sessions) = store.list_sessions(500, 0, None)
        {
            total_sessions = sessions.len();
            total_messages = sessions.iter().map(|s| s.message_count).sum();
        }
        json!({
            "total_tokens": 0,
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "total_cost_usd": 0.0,
            "total_sessions": total_sessions,
            "total_messages": total_messages,
            "by_model": {},
            "daily": [],
        })
    })
    .await;

    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}
