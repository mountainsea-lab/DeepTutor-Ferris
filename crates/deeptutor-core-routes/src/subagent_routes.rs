//! Phase 3.4 + 3.5 native `/api/subagents/*` handlers (`M-14`),
//! matching `deeptutor/api/routers/subagents.py`.
//!
//! Routes handled natively (6 routes):
//! - `GET /api/subagents/detect`
//! - `GET /api/subagents/settings`
//! - `PUT /api/subagents/settings` (admin-only)
//! - `GET /api/subagents/connections`
//! - `POST /api/subagents/connections`
//! - `DELETE /api/subagents/connections/{name}`

use std::fs;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_subagent::config::{
    load_subagent_settings, merge_subagent_settings, save_subagent_settings,
};
use deeptutor_subagent::registry::detect_all;
use serde::Deserialize;
use serde_json::{Map, Value, json};

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

pub async fn detect_subagents_handler() -> Response {
    let detections = detect_all().await;
    Json(json!({ "backends": detections })).into_response()
}

pub async fn get_subagent_settings_handler(paths: RuntimePaths) -> Response {
    let settings = load_subagent_settings(&paths);
    Json(settings).into_response()
}

#[derive(Debug, Deserialize)]
pub struct SubagentSettingsUpdatePayload {
    pub consult_budget: Option<u32>,
    pub backends: Option<Map<String, Value>>,
}

pub async fn put_subagent_settings_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: SubagentSettingsUpdatePayload,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let current = load_subagent_settings(&paths);
    let merged =
        merge_subagent_settings(&current, payload.consult_budget, payload.backends.as_ref());
    match save_subagent_settings(&paths, &merged) {
        Ok(saved) => Json(saved).into_response(),
        Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

pub async fn list_subagent_connections_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let kb_root = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let mut connections = Vec::new();
        let Ok(rd) = fs::read_dir(&kb_root) else {
            return connections;
        };
        let mut dirs: Vec<_> = rd.flatten().filter(|e| e.path().is_dir()).collect();
        dirs.sort_by_key(|e| e.file_name());
        for entry in dirs {
            let meta_path = entry.path().join("metadata.json");
            if !meta_path.is_file() {
                continue;
            }
            let Ok(raw) = fs::read_to_string(&meta_path) else {
                continue;
            };
            let Ok(meta) = serde_json::from_str::<Value>(&raw) else {
                continue;
            };
            if meta.get("type").and_then(Value::as_str) != Some("subagent") {
                continue;
            }
            let agent_kind = meta.get("agent_kind").and_then(Value::as_str).unwrap_or("");
            if agent_kind == "partner" {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            connections.push(json!({
                "name": name,
                "agent_kind": agent_kind,
                "cwd": meta.get("cwd").and_then(Value::as_str).unwrap_or(""),
                "partner_id": meta.get("partner_id").and_then(Value::as_str).unwrap_or(""),
                "description": meta.get("description").and_then(Value::as_str).unwrap_or(""),
                "created_at": meta.get("created_at").cloned().unwrap_or(Value::Null),
                "updated_at": meta.get("updated_at").cloned().unwrap_or(Value::Null),
            }));
        }
        connections
    })
    .await;

    match res {
        Ok(connections) => Json(json!({ "connections": connections })).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct ConnectSubagentPayload {
    pub name: String,
    pub agent_kind: String,
    #[serde(default)]
    pub cwd: String,
}

pub async fn create_subagent_connection_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ConnectSubagentPayload,
) -> Response {
    let name = payload.name.trim().to_string();
    let agent_kind = payload.agent_kind.trim().to_string();
    if name.is_empty() || agent_kind.is_empty() {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Both name and agent_kind are required.",
        );
    }
    if name.contains('/') || name.contains('\\') || name.contains("..") {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid connection name.");
    }
    if agent_kind == "partner" || deeptutor_subagent::registry::get_backend(&agent_kind).is_none() {
        return err_resp(
            StatusCode::BAD_REQUEST,
            format!("Unknown agent kind: '{agent_kind}'"),
        );
    }
    let cwd = payload.cwd.trim().to_string();
    let kb_root = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let name_ret = name.clone();
    let kind_ret = agent_kind.clone();
    let cwd_ret = cwd.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<(), Response> {
        let dir = kb_root.join(&name);
        if dir.exists() {
            return Err(err_resp(
                StatusCode::BAD_REQUEST,
                format!("Knowledge base or connection '{name}' already exists."),
            ));
        }
        fs::create_dir_all(&dir)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        let meta = json!({
            "type": "subagent",
            "agent_kind": agent_kind,
            "cwd": cwd,
            "partner_id": "",
            "description": format!("Connected {agent_kind} subagent"),
            "created_at": now,
            "updated_at": now,
        });
        let serialized = serde_json::to_string_pretty(&meta)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        fs::write(dir.join("metadata.json"), serialized)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(())
    })
    .await;

    match res {
        Ok(Ok(())) => Json(json!({
            "status": "connected",
            "name": name_ret,
            "agent_kind": kind_ret,
            "cwd": cwd_ret,
            "partner_id": "",
        }))
        .into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn delete_subagent_connection_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    name: String,
) -> Response {
    let trimmed = name.trim().to_string();
    if trimmed.is_empty()
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
    {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid connection name.");
    }
    let kb_root = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let name_ret = trimmed.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<(), Response> {
        let dir = kb_root.join(&trimmed);
        let meta_path = dir.join("metadata.json");
        if !meta_path.is_file() {
            return Err(err_resp(
                StatusCode::NOT_FOUND,
                format!("No connected subagent named '{trimmed}'."),
            ));
        }
        let raw = fs::read_to_string(&meta_path)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let meta: Value = serde_json::from_str(&raw).unwrap_or(Value::Null);
        if meta.get("type").and_then(Value::as_str) != Some("subagent") {
            return Err(err_resp(
                StatusCode::NOT_FOUND,
                format!("No connected subagent named '{trimmed}'."),
            ));
        }
        fs::remove_dir_all(&dir)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(())
    })
    .await;

    match res {
        Ok(Ok(())) => Json(json!({
            "status": "disconnected",
            "name": name_ret,
        }))
        .into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}
