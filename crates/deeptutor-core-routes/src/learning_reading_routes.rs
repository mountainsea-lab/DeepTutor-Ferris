//! Phase 3.6 native Mastery Path, Immersive Reading, and Visualizer Catalog handlers,
//! reading/writing the exact SQLite schemas owned by `deeptutor/learning/storage.py`
//! (`mastery.sqlite3`) and `deeptutor/reading/catalog_store.py` (`_catalog.sqlite3`).
//!
//! Routes handled natively (14 routes):
//! - `GET /api/mastery-paths/topics/index`
//! - `GET /api/mastery-paths/topics`
//! - `GET /api/mastery-paths/progress`
//! - `GET /api/mastery-paths/progress/{book_id}`
//! - `GET /api/mastery-paths/reading/records`
//! - `GET /api/reading/supported-formats`
//! - `GET /api/reading/workspaces/index`
//! - `GET /api/reading/workspaces`
//! - `POST /api/reading/workspaces`
//! - `GET /api/reading/workspaces/{workspace_id}`
//! - `PATCH /api/reading/workspaces/{workspace_id}`
//! - `DELETE /api/reading/workspaces/{workspace_id}`
//! - `GET /api/reading/materials`
//! - `GET /api/visualizers/list`

use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Map, Value, json};

const COLLECTION_COLORS: &[&str] = &[
    "blue", "teal", "green", "amber", "orange", "rose", "violet", "slate",
];

const READING_CATALOG_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS reading_schema (version INTEGER NOT NULL);
INSERT INTO reading_schema(version)
    SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM reading_schema);

CREATE TABLE IF NOT EXISTS reading_materials (
    material_id TEXT PRIMARY KEY,
    content_id TEXT NOT NULL,
    filename TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL,
    source_kind TEXT NOT NULL,
    source_url TEXT NOT NULL DEFAULT '',
    mime TEXT NOT NULL DEFAULT '',
    render_mode TEXT NOT NULL DEFAULT 'text',
    cover_url TEXT NOT NULL DEFAULT '',
    duration_seconds REAL NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'queued',
    progress INTEGER NOT NULL DEFAULT 0,
    error_code TEXT NOT NULL DEFAULT '',
    error_detail TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    last_opened_at REAL NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS reading_workspaces (
    workspace_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    color TEXT NOT NULL DEFAULT '',
    active_material_id TEXT REFERENCES reading_materials(material_id) ON DELETE SET NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS reading_workspace_materials (
    workspace_id TEXT NOT NULL REFERENCES reading_workspaces(workspace_id) ON DELETE CASCADE,
    material_id TEXT NOT NULL REFERENCES reading_materials(material_id) ON DELETE CASCADE,
    tab_order INTEGER NOT NULL,
    pinned INTEGER NOT NULL DEFAULT 0,
    opened INTEGER NOT NULL DEFAULT 1,
    added_at REAL NOT NULL,
    PRIMARY KEY (workspace_id, material_id),
    UNIQUE (workspace_id, tab_order)
);

CREATE TABLE IF NOT EXISTS reading_workspace_sessions (
    workspace_id TEXT NOT NULL REFERENCES reading_workspaces(workspace_id) ON DELETE CASCADE,
    session_id TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL DEFAULT 'New reading conversation',
    active_material_id TEXT REFERENCES reading_materials(material_id) ON DELETE SET NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
"#;

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn now_unix_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn open_reading_catalog(reading_dir: &Path) -> Result<Connection, rusqlite::Error> {
    let _ = fs::create_dir_all(reading_dir);
    let conn = Connection::open(reading_dir.join("_catalog.sqlite3"))?;
    conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 15000;")?;
    conn.execute_batch(READING_CATALOG_SCHEMA)?;
    Ok(conn)
}

fn open_mastery_db_readonly(mastery_dir: &Path) -> Option<Connection> {
    let db = mastery_dir.join("mastery.sqlite3");
    if !db.is_file() {
        return None;
    }
    let conn = Connection::open(&db).ok()?;
    let _ = conn.execute_batch("PRAGMA busy_timeout = 15000;");
    Some(conn)
}

fn extract_path_display_name(path_id: &str, state: &Value) -> String {
    for key in ["book_title", "topic_name", "title", "name"] {
        if let Some(s) = state.get(key).and_then(Value::as_str)
            && !s.trim().is_empty()
        {
            return s.trim().to_string();
        }
    }
    path_id.to_string()
}

// ── Mastery Path endpoints ───────────────────────────────────────────────

pub async fn mastery_topics_index_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let Some(conn) = open_mastery_db_readonly(&mastery_dir) else {
            return Vec::new();
        };
        let Ok(mut stmt) = conn.prepare(
            "SELECT p.path_id, p.state_json, COALESCE(m.emoji, '🧭')
             FROM mastery_paths p
             LEFT JOIN mastery_topic_meta m ON m.path_id = p.path_id
             WHERE COALESCE(m.status, 'active') = 'active'
             ORDER BY p.updated_at DESC",
        ) else {
            return Vec::new();
        };
        let rows = stmt
            .query_map([], |r| {
                let path_id: String = r.get(0)?;
                let state_raw: String = r.get(1)?;
                let emoji: String = r.get(2)?;
                let state: Value = serde_json::from_str(&state_raw).unwrap_or(Value::Null);
                let name = extract_path_display_name(&path_id, &state);
                Ok(json!({
                    "path_id": path_id,
                    "name": name,
                    "emoji": emoji,
                }))
            })
            .ok();
        rows.map(|it| it.flatten().collect()).unwrap_or_default()
    })
    .await;

    match res {
        Ok(topics) => Json(json!({ "topics": topics })).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn mastery_topics_list_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let Some(conn) = open_mastery_db_readonly(&mastery_dir) else {
            return Vec::new();
        };
        let Ok(mut stmt) = conn.prepare(
            "SELECT p.path_id, p.state_json, p.revision, p.created_at, p.updated_at,
                    COALESCE(m.goal, ''), COALESCE(m.description, ''), COALESCE(m.emoji, '🧭'),
                    COALESCE(m.status, 'active')
             FROM mastery_paths p
             LEFT JOIN mastery_topic_meta m ON m.path_id = p.path_id
             WHERE COALESCE(m.status, 'active') = 'active'
             ORDER BY p.updated_at DESC",
        ) else {
            return Vec::new();
        };
        let rows = stmt
            .query_map([], |r| {
                let path_id: String = r.get(0)?;
                let state_raw: String = r.get(1)?;
                let revision: i64 = r.get(2)?;
                let created_at: f64 = r.get(3)?;
                let updated_at: f64 = r.get(4)?;
                let goal: String = r.get(5)?;
                let description: String = r.get(6)?;
                let emoji: String = r.get(7)?;
                let status: String = r.get(8)?;
                let state: Value = serde_json::from_str(&state_raw).unwrap_or(Value::Null);
                let name = extract_path_display_name(&path_id, &state);
                Ok(json!({
                    "path_id": path_id,
                    "book_id": path_id,
                    "name": name,
                    "goal": goal,
                    "description": description,
                    "emoji": emoji,
                    "status": status,
                    "revision": revision,
                    "created_at": created_at,
                    "updated_at": updated_at,
                    "progress": state,
                }))
            })
            .ok();
        rows.map(|it| it.flatten().collect()).unwrap_or_default()
    })
    .await;

    match res {
        Ok(topics) => Json(json!({ "topics": topics })).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn mastery_progress_list_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let Some(conn) = open_mastery_db_readonly(&mastery_dir) else {
            return Vec::new();
        };
        let Ok(mut stmt) =
            conn.prepare("SELECT state_json FROM mastery_paths ORDER BY updated_at DESC")
        else {
            return Vec::new();
        };
        let rows = stmt
            .query_map([], |r| {
                let raw: String = r.get(0)?;
                Ok(serde_json::from_str::<Value>(&raw).unwrap_or(Value::Null))
            })
            .ok();
        rows.map(|it| it.flatten().collect()).unwrap_or_default()
    })
    .await;

    match res {
        Ok(items) => Json(items).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn mastery_progress_get_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
) -> Response {
    if book_id.trim().is_empty()
        || book_id.contains('/')
        || book_id.contains('\\')
        || book_id.contains("..")
    {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid path id");
    }
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Option<Value> {
        let conn = open_mastery_db_readonly(&mastery_dir)?;
        let raw: Option<String> = conn
            .query_row(
                "SELECT state_json FROM mastery_paths WHERE path_id = ?1",
                [&book_id],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        raw.and_then(|s| serde_json::from_str(&s).ok())
    })
    .await;

    match res {
        Ok(Some(state)) => Json(state).into_response(),
        Ok(None) => err_resp(StatusCode::NOT_FOUND, "Mastery path not found"),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn mastery_reading_records_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let Some(conn) = open_mastery_db_readonly(&mastery_dir) else {
            return json!({ "progress": [], "activities": [] });
        };
        let progress: Vec<Value> = conn
            .prepare(
                "SELECT material_id, latest_locator, latest_percentage,
                        furthest_locator, furthest_percentage, updated_at
                 FROM reading_progress ORDER BY updated_at DESC",
            )
            .ok()
            .and_then(|mut s| {
                s.query_map([], |r| {
                    Ok(json!({
                        "material_id": r.get::<_, String>(0)?,
                        "latest_locator": r.get::<_, i64>(1)?,
                        "latest_percentage": r.get::<_, f64>(2)?,
                        "furthest_locator": r.get::<_, i64>(3)?,
                        "furthest_percentage": r.get::<_, f64>(4)?,
                        "updated_at": r.get::<_, f64>(5)?,
                    }))
                })
                .ok()
                .map(|it| it.flatten().collect())
            })
            .unwrap_or_default();

        let activities: Vec<Value> = conn
            .prepare(
                "SELECT activity_id, material_id, extension_id, action, locator, result_type, created_at
                 FROM reading_activities ORDER BY created_at DESC LIMIT 200",
            )
            .ok()
            .and_then(|mut s| {
                s.query_map([], |r| {
                    Ok(json!({
                        "activity_id": r.get::<_, String>(0)?,
                        "material_id": r.get::<_, String>(1)?,
                        "extension_id": r.get::<_, String>(2)?,
                        "action": r.get::<_, String>(3)?,
                        "locator": r.get::<_, i64>(4)?,
                        "result_type": r.get::<_, String>(5)?,
                        "created_at": r.get::<_, f64>(6)?,
                    }))
                })
                .ok()
                .map(|it| it.flatten().collect())
            })
            .unwrap_or_default();

        json!({ "progress": progress, "activities": activities })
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

// ── Immersive Reading endpoints ──────────────────────────────────────────

pub async fn reading_supported_formats_handler() -> Response {
    Json(json!({
        "formats": ["pdf", "epub", "md", "markdown", "txt", "docx", "pptx", "html", "htm"],
        "extensions": [".pdf", ".epub", ".md", ".markdown", ".txt", ".docx", ".pptx", ".html", ".htm"],
    }))
    .into_response()
}

pub async fn reading_workspaces_index_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Vec<Value>, rusqlite::Error> {
        let conn = open_reading_catalog(&reading_dir)?;
        let mut stmt = conn.prepare(
            "SELECT workspace_id, title FROM reading_workspaces ORDER BY updated_at DESC",
        )?;
        let rows = stmt
            .query_map([], |r| {
                Ok(json!({
                    "workspace_id": r.get::<_, String>(0)?,
                    "title": r.get::<_, String>(1)?,
                }))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    })
    .await;

    match res {
        Ok(Ok(collections)) => Json(json!({ "collections": collections })).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

fn load_workspace_row(
    conn: &Connection,
    workspace_id: &str,
) -> Result<Option<Value>, rusqlite::Error> {
    let row = conn
        .query_row(
            "SELECT workspace_id, title, description, color, active_material_id, created_at, updated_at
             FROM reading_workspaces WHERE workspace_id = ?1",
            [workspace_id],
            |r| {
                Ok(json!({
                    "workspace_id": r.get::<_, String>(0)?,
                    "title": r.get::<_, String>(1)?,
                    "description": r.get::<_, String>(2)?,
                    "color": r.get::<_, String>(3)?,
                    "active_material_id": r.get::<_, Option<String>>(4)?,
                    "created_at": r.get::<_, f64>(5)?,
                    "updated_at": r.get::<_, f64>(6)?,
                    "tabs": [],
                }))
            },
        )
        .optional()?;
    Ok(row)
}

pub async fn reading_list_workspaces_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    search: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Vec<Value>, rusqlite::Error> {
        let conn = open_reading_catalog(&reading_dir)?;
        let q = search.trim().to_ascii_lowercase();
        let mut stmt = conn.prepare(
            "SELECT workspace_id, title, description, color, active_material_id, created_at, updated_at
             FROM reading_workspaces ORDER BY updated_at DESC",
        )?;
        let all = stmt
            .query_map([], |r| {
                Ok(json!({
                    "workspace_id": r.get::<_, String>(0)?,
                    "title": r.get::<_, String>(1)?,
                    "description": r.get::<_, String>(2)?,
                    "color": r.get::<_, String>(3)?,
                    "active_material_id": r.get::<_, Option<String>>(4)?,
                    "created_at": r.get::<_, f64>(5)?,
                    "updated_at": r.get::<_, f64>(6)?,
                    "tabs": [],
                }))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        if q.is_empty() {
            Ok(all)
        } else {
            Ok(all
                .into_iter()
                .filter(|w| {
                    w["title"]
                        .as_str()
                        .is_some_and(|t| t.to_ascii_lowercase().contains(&q))
                        || w["description"]
                            .as_str()
                            .is_some_and(|d| d.to_ascii_lowercase().contains(&q))
                })
                .collect())
        }
    })
    .await;

    match res {
        Ok(Ok(workspaces)) => Json(json!({ "workspaces": workspaces })).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateReadingWorkspacePayload {
    pub title: String,
    #[serde(default)]
    pub material_ids: Vec<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub color: String,
}

pub async fn reading_create_workspace_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CreateReadingWorkspacePayload,
) -> Response {
    let title = payload.title.trim().to_string();
    if title.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "Workspace title is required");
    }
    let color_clean = payload.color.trim().to_ascii_lowercase();
    let color = if COLLECTION_COLORS.contains(&color_clean.as_str()) {
        color_clean
    } else {
        String::new()
    };
    let description = payload.description.trim().to_string();
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());

    let res = tokio::task::spawn_blocking(move || -> Result<Value, rusqlite::Error> {
        let conn = open_reading_catalog(&reading_dir)?;
        let ws_id = format!("rws_{}", uuid::Uuid::new_v4().simple());
        let now = now_unix_secs();
        conn.execute(
            "INSERT INTO reading_workspaces (workspace_id, title, description, color, active_material_id, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?6)",
            params![ws_id, title, description, color, now, now],
        )?;
        Ok(load_workspace_row(&conn, &ws_id)?.unwrap_or_else(|| json!({ "workspace_id": ws_id })))
    })
    .await;

    match res {
        Ok(Ok(ws)) => (StatusCode::CREATED, Json(json!({ "workspace": ws }))).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_get_workspace_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Option<Value>, rusqlite::Error> {
        let conn = open_reading_catalog(&reading_dir)?;
        let Some(ws) = load_workspace_row(&conn, &workspace_id)? else {
            return Ok(None);
        };
        let mut stmt = conn.prepare(
            "SELECT session_id, title, active_material_id, created_at, updated_at
             FROM reading_workspace_sessions WHERE workspace_id = ?1 ORDER BY updated_at DESC",
        )?;
        let sessions = stmt
            .query_map([&workspace_id], |r| {
                Ok(json!({
                    "workspace_id": workspace_id,
                    "session_id": r.get::<_, String>(0)?,
                    "title": r.get::<_, String>(1)?,
                    "active_material_id": r.get::<_, Option<String>>(2)?,
                    "created_at": r.get::<_, f64>(3)?,
                    "updated_at": r.get::<_, f64>(4)?,
                }))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(json!({ "workspace": ws, "sessions": sessions })))
    })
    .await;

    match res {
        Ok(Ok(Some(val))) => Json(val).into_response(),
        Ok(Ok(None)) => err_resp(StatusCode::NOT_FOUND, "Reading workspace not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_patch_workspace_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    patch: Map<String, Value>,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Option<Value>, rusqlite::Error> {
        let conn = open_reading_catalog(&reading_dir)?;
        let Some(cur) = load_workspace_row(&conn, &workspace_id)? else {
            return Ok(None);
        };
        let title = patch
            .get("title")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| cur["title"].as_str().unwrap_or(""))
            .to_string();
        let description = patch
            .get("description")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_string())
            .unwrap_or_else(|| cur["description"].as_str().unwrap_or("").to_string());
        let color = if let Some(c) = patch.get("color").and_then(Value::as_str) {
            let clean = c.trim().to_ascii_lowercase();
            if COLLECTION_COLORS.contains(&clean.as_str()) {
                clean
            } else {
                String::new()
            }
        } else {
            cur["color"].as_str().unwrap_or("").to_string()
        };
        let now = now_unix_secs();
        conn.execute(
            "UPDATE reading_workspaces SET title = ?1, description = ?2, color = ?3, updated_at = ?4
             WHERE workspace_id = ?5",
            params![title, description, color, now, workspace_id],
        )?;
        load_workspace_row(&conn, &workspace_id)
    })
    .await;

    match res {
        Ok(Ok(Some(ws))) => Json(json!({ "workspace": ws })).into_response(),
        Ok(Ok(None)) => err_resp(StatusCode::NOT_FOUND, "Reading workspace not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_delete_workspace_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<bool, rusqlite::Error> {
        let conn = open_reading_catalog(&reading_dir)?;
        let affected = conn.execute(
            "DELETE FROM reading_workspaces WHERE workspace_id = ?1",
            [&workspace_id],
        )?;
        Ok(affected > 0)
    })
    .await;

    match res {
        Ok(Ok(true)) => Json(json!({ "deleted": true })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Reading workspace not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_list_materials_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Vec<Value>, rusqlite::Error> {
        let conn = open_reading_catalog(&reading_dir)?;
        let mut stmt = conn.prepare(
            "SELECT material_id, content_id, filename, title, source_kind, source_url, mime,
                    render_mode, cover_url, duration_seconds, status, progress, created_at, updated_at
             FROM reading_materials ORDER BY updated_at DESC",
        )?;
        let rows = stmt
            .query_map([], |r| {
                Ok(json!({
                    "material_id": r.get::<_, String>(0)?,
                    "content_id": r.get::<_, String>(1)?,
                    "filename": r.get::<_, String>(2)?,
                    "title": r.get::<_, String>(3)?,
                    "source_kind": r.get::<_, String>(4)?,
                    "source_url": r.get::<_, String>(5)?,
                    "mime": r.get::<_, String>(6)?,
                    "render_mode": r.get::<_, String>(7)?,
                    "cover_url": r.get::<_, String>(8)?,
                    "duration_seconds": r.get::<_, f64>(9)?,
                    "status": r.get::<_, String>(10)?,
                    "progress": r.get::<_, i64>(11)?,
                    "created_at": r.get::<_, f64>(12)?,
                    "updated_at": r.get::<_, f64>(13)?,
                }))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    })
    .await;

    match res {
        Ok(Ok(items)) => Json(items).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── Visualizer Catalog endpoint ──────────────────────────────────────────

pub async fn list_visualizers_handler() -> Response {
    Json(json!({
        "schema_version": "deeptutor.visualizer-catalog/v1",
        "visualizers": [
            {
                "id": "svg",
                "display_name": "SVG Vector Diagram",
                "version": "1.0.0",
                "render_target": "native",
                "native_renderer": "svg",
                "payload_format": "svg",
                "language_tag": "svg",
                "agentic": true,
                "enabled": true,
                "bundled": true,
            },
            {
                "id": "mermaid",
                "display_name": "Mermaid Diagram",
                "version": "1.0.0",
                "render_target": "native",
                "native_renderer": "mermaid",
                "payload_format": "mermaid",
                "language_tag": "mermaid",
                "agentic": true,
                "enabled": true,
                "bundled": true,
            },
            {
                "id": "chartjs",
                "display_name": "Chart.js Interactive Chart",
                "version": "1.0.0",
                "render_target": "native",
                "native_renderer": "chartjs",
                "payload_format": "json",
                "language_tag": "json",
                "agentic": true,
                "enabled": true,
                "bundled": true,
            },
            {
                "id": "html",
                "display_name": "Interactive HTML Widget",
                "version": "1.0.0",
                "render_target": "native",
                "native_renderer": "html",
                "payload_format": "html",
                "language_tag": "html",
                "agentic": true,
                "enabled": true,
                "bundled": true,
            }
        ]
    }))
    .into_response()
}
