//! Phase 4A native Dashboard, Task Board, Calendar, and Workspace Registration handlers.
//!
//! Persists directly to the exact Python SQLite schemas so zero-downtime switching
//! and `DEEPTUTOR_STANDALONE_RUST=1` work identically against existing user data:
//! - Task Board: `<runtime_state_dir>/task-board/tasks.sqlite` (`deeptutor/services/task_board.py`)
//! - Calendar:   `<runtime_state_dir>/calendar/calendar.sqlite` (`deeptutor/services/calendar/store.py`)
//!
//! Routes handled natively (27 routes):
//! - Dashboard (5):
//!   - `GET /api/dashboard/recent`
//!   - `GET /api/dashboard/suggestions`
//!   - `POST /api/dashboard/suggestions/refresh`
//!   - `GET /api/dashboard/learning-index`
//!   - `GET /api/dashboard/source-library/{kind}`
//! - Task Board (7):
//!   - `GET /api/task-board`
//!   - `GET /api/task-board/events` (SSE)
//!   - `POST /api/task-board/cards`
//!   - `PATCH /api/task-board/cards/{card_id}`
//!   - `PUT /api/task-board/colors`
//!   - `PUT /api/task-board/sessions/{session_id}`
//!   - `PATCH /api/task-board/sessions/{session_id}/status`
//! - Calendar (14):
//!   - `GET /api/calendar/calendars`
//!   - `POST /api/calendar/calendars`
//!   - `PATCH /api/calendar/calendars/{id}`
//!   - `DELETE /api/calendar/calendars/{id}`
//!   - `GET /api/calendar/events`
//!   - `POST /api/calendar/events`
//!   - `PATCH /api/calendar/events/{id}`
//!   - `DELETE /api/calendar/events/{id}`
//!   - `POST /api/calendar/undo/{token}`
//!   - `GET /api/calendar/search`
//!   - `GET /api/calendar/layers`
//!   - `GET /api/calendar/export.ics`
//!   - `GET /api/calendar/stream` (SSE)
//!   - `GET /api/calendar/task-blocks`
//! - Workspace Registrations (1):
//!   - `GET /api/settings/workspace/registrations`

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_store::{SqliteSessionStore, db_path_for_user};
use futures_util::stream;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

// ── Shared Utilities ─────────────────────────────────────────────────────

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Howard Hinnant civil-from-days UTC formatter -> `"YYYY-MM-DDTHH:MM:SSZ"`.
fn format_unix_utc_iso(secs: i64) -> String {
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

fn now_utc_iso() -> String {
    format_unix_utc_iso(unix_secs())
}

fn is_valid_hex_color(raw: &str) -> bool {
    let b = raw.as_bytes();
    b.len() == 7 && b[0] == b'#' && b[1..].iter().all(u8::is_ascii_hexdigit)
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn is_valid_calendar_date(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return false;
    }
    let Ok(year) = raw[0..4].parse::<i32>() else {
        return false;
    };
    let Ok(month) = raw[5..7].parse::<u32>() else {
        return false;
    };
    let Ok(day) = raw[8..10].parse::<u32>() else {
        return false;
    };
    if !(1..=12).contains(&month) || day == 0 {
        return false;
    }
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => return false,
    };
    day <= max_day
}

fn extract_workspace_id(headers: &HeaderMap, query_ws: Option<&str>) -> String {
    headers
        .get("x-deeptutor-workspace")
        .and_then(|v| v.to_str().ok())
        .or(query_ws)
        .unwrap_or("")
        .trim()
        .to_string()
}

// ── 1. Dashboard Routes ──────────────────────────────────────────────────

#[derive(Debug, Default, Deserialize)]
pub struct DashboardRecentQuery {
    pub limit: Option<usize>,
    #[serde(rename = "type")]
    pub activity_type: Option<String>,
}

pub async fn dashboard_recent_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: DashboardRecentQuery,
) -> Response {
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let type_filter = query.activity_type;
    let res = tokio::task::spawn_blocking(move || {
        let db = db_path_for_user(&paths, &user.id, user.is_admin());
        let Ok(store) = SqliteSessionStore::open(&db) else {
            return Vec::new();
        };
        let Ok(sessions) = store.list_sessions(limit, 0, None) else {
            return Vec::new();
        };
        let mut activities = Vec::new();
        for s in sessions {
            let cap = if s.capability.trim().is_empty() {
                "chat".to_string()
            } else {
                s.capability.clone()
            };
            let act_type = cap.replace("deep_", "");
            if let Some(ref filter) = type_filter
                && &act_type != filter
            {
                continue;
            }
            let summary: String = s
                .last_message
                .as_deref()
                .unwrap_or("")
                .chars()
                .take(160)
                .collect();
            let timestamp = if s.updated_at > 0.0 {
                s.updated_at
            } else {
                s.created_at
            };
            let active_turn_id = if s.active_turn_id.is_empty() {
                Value::Null
            } else {
                Value::String(s.active_turn_id.clone())
            };
            activities.push(json!({
                "id": s.session_id,
                "type": act_type,
                "capability": cap,
                "title": if s.title.is_empty() { "Untitled" } else { &s.title },
                "timestamp": timestamp,
                "summary": summary,
                "session_ref": format!("sessions/{}", s.session_id),
                "message_count": s.message_count,
                "status": if s.status.is_empty() { "idle" } else { &s.status },
                "active_turn_id": active_turn_id,
            }));
            if activities.len() >= limit {
                break;
            }
        }
        activities
    })
    .await;

    match res {
        Ok(items) => Json(Value::Array(items)).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn dashboard_suggestions_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let cache = paths
            .runtime_state_dir_for_user(&user.id, user.is_admin())
            .join("suggestions.json");
        if cache.is_file()
            && let Ok(raw) = fs::read_to_string(&cache)
            && let Ok(mut val) = serde_json::from_str::<Value>(&raw)
            && let Some(obj) = val.as_object_mut()
        {
            obj.entry("suggestions".to_string())
                .or_insert_with(|| json!([]));
            obj.entry("stale".to_string())
                .or_insert_with(|| json!(false));
            return val;
        }
        json!({
            "suggestions": [],
            "stale": false,
            "generated_at": Value::Null,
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

pub async fn dashboard_suggestions_refresh_handler(
    paths: RuntimePaths,
    user: CurrentUser,
) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let now = now_utc_iso();
        let payload = json!({
            "suggestions": [],
            "stale": false,
            "generated_at": now,
        });
        let cache = paths
            .runtime_state_dir_for_user(&user.id, user.is_admin())
            .join("suggestions.json");
        if let Some(parent) = cache.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Ok(serialized) = serde_json::to_string_pretty(&payload) {
            let _ = fs::write(&cache, serialized);
        }
        payload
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

fn read_mastery_topics_summary(
    paths: &RuntimePaths,
    user: &CurrentUser,
    ws_id: &str,
) -> Vec<Value> {
    let db_path = paths
        .mastery_dir_for_user(&user.id, user.is_admin())
        .join("mastery.sqlite3");
    if !db_path.is_file() {
        return Vec::new();
    }
    let Ok(conn) = Connection::open(&db_path) else {
        return Vec::new();
    };
    let Ok(mut stmt) = conn.prepare(
        "SELECT id, title, topic_type, updated_at FROM topics ORDER BY updated_at DESC LIMIT 100",
    ) else {
        return Vec::new();
    };
    stmt.query_map([], |row| {
        Ok(json!({
            "id": row.get::<_, String>(0)?,
            "title": row.get::<_, String>(1)?,
            "topic_type": row.get::<_, String>(2).unwrap_or_else(|_| "general".to_string()),
            "updated_at": row.get::<_, f64>(3).unwrap_or(0.0),
            "content_workspace_id": ws_id,
            "content_workspace_name": if ws_id.is_empty() { "General" } else { ws_id },
        }))
    })
    .ok()
    .map(|it| it.flatten().collect())
    .unwrap_or_default()
}

fn read_reading_workspaces_summary(
    paths: &RuntimePaths,
    user: &CurrentUser,
    ws_id: &str,
) -> Vec<Value> {
    let db_path = paths
        .reading_dir_for_user(&user.id, user.is_admin())
        .join("_catalog.sqlite3");
    if !db_path.is_file() {
        return Vec::new();
    }
    let Ok(conn) = Connection::open(&db_path) else {
        return Vec::new();
    };
    let Ok(mut stmt) = conn.prepare(
        "SELECT workspace_id, title, description, updated_at FROM reading_workspaces ORDER BY updated_at DESC LIMIT 100",
    ) else {
        return Vec::new();
    };
    stmt.query_map([], |row| {
        Ok(json!({
            "workspace_id": row.get::<_, String>(0)?,
            "title": row.get::<_, String>(1)?,
            "description": row.get::<_, String>(2).unwrap_or_default(),
            "updated_at": row.get::<_, f64>(3).unwrap_or(0.0),
            "content_workspace_id": ws_id,
            "content_workspace_name": if ws_id.is_empty() { "General" } else { ws_id },
        }))
    })
    .ok()
    .map(|it| it.flatten().collect())
    .unwrap_or_default()
}

pub async fn dashboard_learning_index_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
) -> Response {
    let ws_id = extract_workspace_id(&headers, None);
    let res = tokio::task::spawn_blocking(move || {
        let mastery = read_mastery_topics_summary(&paths, &user, &ws_id);
        let reading = read_reading_workspaces_summary(&paths, &user, &ws_id);
        let db = db_path_for_user(&paths, &user.id, user.is_admin());
        let watching: Vec<Value> = SqliteSessionStore::open(&db)
            .ok()
            .and_then(|s| s.list_sessions(100, 0, None).ok())
            .unwrap_or_default()
            .into_iter()
            .filter(|s| {
                let prefs = s.preferences.as_object();
                let archived = prefs
                    .and_then(|p| p.get("archived"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if archived {
                    return false;
                }
                let mode = prefs
                    .and_then(|p| p.get("workspace_mode"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let cap = prefs
                    .and_then(|p| p.get("capability"))
                    .and_then(Value::as_str)
                    .unwrap_or(&s.capability);
                mode == "immersive_watching" || cap == "immersive_watching"
            })
            .filter_map(|s| serde_json::to_value(s).ok())
            .collect();

        json!({
            "sources": {
                "books": [],
                "mastery": mastery,
                "reading": reading,
                "watching": watching,
                "practice": [],
            },
            "failed": [],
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

pub async fn dashboard_source_library_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kind: String,
    headers: HeaderMap,
) -> Response {
    let ws_id = extract_workspace_id(&headers, None);
    let ws_name = if ws_id.is_empty() {
        "General".to_string()
    } else {
        ws_id.clone()
    };
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        match kind.as_str() {
            "chats" => {
                let db = db_path_for_user(&paths, &user.id, user.is_admin());
                let rows: Vec<Value> = SqliteSessionStore::open(&db)
                    .ok()
                    .and_then(|s| s.list_sessions(100, 0, None).ok())
                    .unwrap_or_default()
                    .into_iter()
                    .filter_map(|s| {
                        let mut v = serde_json::to_value(s).ok()?;
                        if let Some(obj) = v.as_object_mut() {
                            obj.insert(
                                "content_workspace_id".to_string(),
                                Value::String(ws_id.clone()),
                            );
                            obj.insert(
                                "content_workspace_name".to_string(),
                                Value::String(ws_name.clone()),
                            );
                        }
                        Some(v)
                    })
                    .collect();
                Ok(json!({ "items": rows, "unavailable_workspaces": [] }))
            }
            "notebooks" => {
                let nb_dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
                let mut items = Vec::new();
                if let Ok(rd) = fs::read_dir(&nb_dir) {
                    for entry in rd.flatten() {
                        let p = entry.path();
                        if p.extension().and_then(|e| e.to_str()) == Some("json")
                            && let Ok(raw) = fs::read_to_string(&p)
                            && let Ok(mut v) = serde_json::from_str::<Value>(&raw)
                        {
                            if let Some(obj) = v.as_object_mut() {
                                obj.insert(
                                    "content_workspace_id".to_string(),
                                    Value::String(ws_id.clone()),
                                );
                                obj.insert(
                                    "content_workspace_name".to_string(),
                                    Value::String(ws_name.clone()),
                                );
                            }
                            items.push(v);
                        }
                    }
                }
                Ok(json!({ "items": items, "unavailable_workspaces": [] }))
            }
            "drafts" => {
                let cw_dir = paths.co_writer_dir_for_user(&user.id, user.is_admin());
                let mut items = Vec::new();
                if let Ok(rd) = fs::read_dir(&cw_dir) {
                    for entry in rd.flatten() {
                        let p = entry.path();
                        if p.extension().and_then(|e| e.to_str()) == Some("json")
                            && let Ok(raw) = fs::read_to_string(&p)
                            && let Ok(mut v) = serde_json::from_str::<Value>(&raw)
                        {
                            if let Some(obj) = v.as_object_mut() {
                                obj.insert(
                                    "content_workspace_id".to_string(),
                                    Value::String(ws_id.clone()),
                                );
                                obj.insert(
                                    "content_workspace_name".to_string(),
                                    Value::String(ws_name.clone()),
                                );
                            }
                            items.push(v);
                        }
                    }
                }
                Ok(json!({ "items": items, "unavailable_workspaces": [] }))
            }
            "knowledge" => {
                let kb_root = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
                let mut items = Vec::new();
                if let Ok(rd) = fs::read_dir(&kb_root) {
                    for entry in rd.flatten() {
                        let p = entry.path();
                        if p.is_dir()
                            && let Some(name) = p.file_name().and_then(|n| n.to_str())
                            && !name.starts_with('.')
                        {
                            items.push(json!({
                                "id": name,
                                "name": name,
                                "content_workspace_id": ws_id,
                                "content_workspace_name": ws_name,
                            }));
                        }
                    }
                }
                Ok(json!({ "items": items, "unavailable_workspaces": [] }))
            }
            "books" | "practice" => Ok(json!({
                "items": [],
                "total": 0,
                "can_create": true,
                "unavailable_workspaces": [],
            })),
            _ => Err((StatusCode::NOT_FOUND, "Unknown source library".to_string())),
        }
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

// ── 2. Task Board (`tasks.sqlite`) ───────────────────────────────────────

const DEFAULT_TASK_COLORS_JSON: &str = r##"{"todo":"#2563eb","doing":"#a16207","done":"#15803d"}"##;

fn task_board_db_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .runtime_state_dir_for_user(&user.id, user.is_admin())
        .join("task-board")
        .join("tasks.sqlite")
}

fn open_task_board_db(db_path: &Path) -> Result<Connection, String> {
    if let Some(parent) = db_path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("Failed to create task-board dir: {e}"))?;
    }
    let conn =
        Connection::open(db_path).map_err(|e| format!("Failed to open tasks.sqlite: {e}"))?;
    conn.busy_timeout(Duration::from_secs(10))
        .map_err(|e| e.to_string())?;
    conn.execute_batch(
        r#"
        PRAGMA foreign_keys = ON;
        CREATE TABLE IF NOT EXISTS cards (
            id TEXT PRIMARY KEY,
            title TEXT NOT NULL,
            note TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL CHECK(status IN ('todo','doing','done')),
            archived INTEGER NOT NULL DEFAULT 0 CHECK(archived IN (0,1)),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            workspace_id TEXT,
            due_date TEXT
        );
        CREATE TABLE IF NOT EXISTS board_state (
            id INTEGER PRIMARY KEY CHECK(id=1),
            revision INTEGER NOT NULL,
            colors TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS session_task_status (
            workspace_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1,
            PRIMARY KEY(workspace_id, session_id)
        );
        CREATE TABLE IF NOT EXISTS session_tasks (
            association_id INTEGER PRIMARY KEY AUTOINCREMENT,
            workspace_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            task_id TEXT NOT NULL REFERENCES cards(id),
            UNIQUE(workspace_id, session_id, task_id)
        );
        CREATE TABLE IF NOT EXISTS legacy_imports (
            source TEXT NOT NULL,
            legacy_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            PRIMARY KEY(source, legacy_id)
        );
        "#,
    )
    .map_err(|e| format!("Task board schema init error: {e}"))?;
    conn.execute(
        "INSERT OR IGNORE INTO board_state(id, revision, colors) VALUES(1, 0, ?1)",
        params![DEFAULT_TASK_COLORS_JSON],
    )
    .map_err(|e| e.to_string())?;
    Ok(conn)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskStatusColors {
    #[serde(default = "default_todo_color")]
    pub todo: String,
    #[serde(default = "default_doing_color")]
    pub doing: String,
    #[serde(default = "default_done_color")]
    pub done: String,
}

fn default_todo_color() -> String {
    "#2563eb".to_string()
}
fn default_doing_color() -> String {
    "#a16207".to_string()
}
fn default_done_color() -> String {
    "#15803d".to_string()
}

impl Default for TaskStatusColors {
    fn default() -> Self {
        Self {
            todo: default_todo_color(),
            doing: default_doing_color(),
            done: default_done_color(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
struct TaskCardDto {
    id: String,
    title: String,
    note: String,
    status: String,
    archived: bool,
    created_at: String,
    updated_at: String,
    workspace_id: Option<String>,
    due_date: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
struct SessionTaskLinksDto {
    workspace_id: String,
    session_id: String,
    task_ids: Vec<String>,
    status_link_enabled: bool,
}

#[derive(Debug, Clone, Serialize)]
struct TaskBoardDto {
    cards: Vec<TaskCardDto>,
    colors: TaskStatusColors,
    session_links: Vec<SessionTaskLinksDto>,
    revision: i64,
}

fn read_task_board_for_workspace(
    conn: &Connection,
    workspace_id: &str,
) -> Result<TaskBoardDto, String> {
    let (revision, colors_raw): (i64, String) = conn
        .query_row(
            "SELECT revision, colors FROM board_state WHERE id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap_or_else(|_| (0, DEFAULT_TASK_COLORS_JSON.to_string()));
    let colors: TaskStatusColors = serde_json::from_str(&colors_raw).unwrap_or_default();

    let mut stmt = conn
        .prepare(
            "SELECT id, title, note, status, archived, created_at, updated_at, workspace_id, due_date \
             FROM cards ORDER BY created_at ASC, id ASC",
        )
        .map_err(|e| e.to_string())?;
    let all_cards: Vec<TaskCardDto> = stmt
        .query_map([], |r| {
            Ok(TaskCardDto {
                id: r.get(0)?,
                title: r.get(1)?,
                note: r.get(2)?,
                status: r.get(3)?,
                archived: r.get::<_, i64>(4)? != 0,
                created_at: r.get(5)?,
                updated_at: r.get(6)?,
                workspace_id: r.get(7)?,
                due_date: r.get(8)?,
            })
        })
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;

    let cards: Vec<TaskCardDto> = all_cards
        .into_iter()
        .filter(|c| match c.workspace_id.as_deref() {
            None => true,
            Some(ws) => ws == workspace_id,
        })
        .collect();

    // Build session_links scoped to workspace_id
    let mut enabled_map: BTreeMap<String, bool> = BTreeMap::new();
    if let Ok(mut s_stmt) =
        conn.prepare("SELECT session_id, enabled FROM session_task_status WHERE workspace_id = ?1")
        && let Ok(rows) = s_stmt.query_map(params![workspace_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? != 0))
        })
    {
        for (sid, en) in rows.flatten() {
            enabled_map.insert(sid, en);
        }
    }

    let mut tasks_by_session: BTreeMap<String, Vec<String>> = BTreeMap::new();
    if let Ok(mut t_stmt) = conn.prepare(
        "SELECT session_id, task_id FROM session_tasks \
         WHERE workspace_id = ?1 ORDER BY association_id ASC",
    ) && let Ok(rows) = t_stmt.query_map(params![workspace_id], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    }) {
        for (sid, tid) in rows.flatten() {
            tasks_by_session.entry(sid).or_default().push(tid);
        }
    }

    let mut all_sids: BTreeMap<String, ()> = BTreeMap::new();
    for sid in enabled_map.keys() {
        all_sids.insert(sid.clone(), ());
    }
    for sid in tasks_by_session.keys() {
        all_sids.insert(sid.clone(), ());
    }
    let session_links = all_sids
        .into_keys()
        .map(|sid| SessionTaskLinksDto {
            workspace_id: workspace_id.to_string(),
            status_link_enabled: *enabled_map.get(&sid).unwrap_or(&true),
            task_ids: tasks_by_session.remove(&sid).unwrap_or_default(),
            session_id: sid,
        })
        .collect();

    Ok(TaskBoardDto {
        cards,
        colors,
        session_links,
        revision,
    })
}

fn bump_task_board_revision(conn: &Connection) -> Result<(), String> {
    conn.execute(
        "UPDATE board_state SET revision = revision + 1 WHERE id = 1",
        [],
    )
    .map_err(|e| e.to_string())?;
    Ok(())
}

#[derive(Debug, Default, Deserialize)]
pub struct WorkspaceQuery {
    pub dt_workspace: Option<String>,
}

pub async fn get_task_board_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
    query: WorkspaceQuery,
) -> Response {
    let ws_id = extract_workspace_id(&headers, query.dt_workspace.as_deref());
    let res = tokio::task::spawn_blocking(move || {
        let conn = open_task_board_db(&task_board_db_path(&paths, &user))?;
        read_task_board_for_workspace(&conn, &ws_id)
    })
    .await;

    match res {
        Ok(Ok(board)) => Json(board).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn task_board_events_sse_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
    query: WorkspaceQuery,
) -> Response {
    let ws_id = extract_workspace_id(&headers, query.dt_workspace.as_deref());
    let db_path = task_board_db_path(&paths, &user);

    let event_stream = stream::unfold(
        (-1i64, 0u64, db_path, ws_id),
        move |(last_rev, tick, db, ws)| async move {
            if tick > 0 {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            let db_clone = db.clone();
            let ws_clone = ws.clone();
            let polled = tokio::task::spawn_blocking(move || {
                let conn = open_task_board_db(&db_clone).ok()?;
                let rev: i64 = conn
                    .query_row("SELECT revision FROM board_state WHERE id = 1", [], |r| {
                        r.get(0)
                    })
                    .ok()?;
                if rev != last_rev {
                    let board = read_task_board_for_workspace(&conn, &ws_clone).ok()?;
                    Some((rev, Some(serde_json::to_string(&board).unwrap_or_default())))
                } else {
                    Some((rev, None))
                }
            })
            .await
            .ok()
            .flatten();

            match polled {
                Some((rev, Some(payload))) => {
                    let ev = SseEvent::default().id(rev.to_string()).data(payload);
                    Some((Ok::<SseEvent, Infallible>(ev), (rev, tick + 1, db, ws)))
                }
                Some((rev, None)) => {
                    let ev = SseEvent::default().comment("heartbeat");
                    Some((Ok::<SseEvent, Infallible>(ev), (rev, tick + 1, db, ws)))
                }
                None => None,
            }
        },
    );

    let mut resp = Sse::new(event_stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response();
    let hdrs = resp.headers_mut();
    hdrs.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-transform"),
    );
    hdrs.insert(
        header::CONTENT_ENCODING,
        HeaderValue::from_static("identity"),
    );
    hdrs.insert("x-accel-buffering", HeaderValue::from_static("no"));
    resp
}

#[derive(Debug, Deserialize)]
pub struct CreateTaskCardPayload {
    pub title: String,
    #[serde(default)]
    pub note: String,
    #[serde(default)]
    pub due_date: Option<String>,
}

pub async fn create_task_card_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
    query: WorkspaceQuery,
    payload: CreateTaskCardPayload,
) -> Response {
    let title = payload.title.trim().to_string();
    if title.is_empty() || title.chars().count() > 160 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Card title must be 1 to 160 characters.",
        );
    }
    if payload.note.chars().count() > 2000 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Card note must be at most 2000 characters.",
        );
    }
    if let Some(ref dd) = payload.due_date
        && !is_valid_calendar_date(dd)
    {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "due_date must be a valid YYYY-MM-DD date.",
        );
    }
    let ws_id = extract_workspace_id(&headers, query.dt_workspace.as_deref());
    let note = payload.note;
    let due_date = payload.due_date;

    let res = tokio::task::spawn_blocking(move || {
        let conn = open_task_board_db(&task_board_db_path(&paths, &user))?;
        let now = now_utc_iso();
        let id = Uuid::new_v4().to_string();
        conn.execute(
            "INSERT INTO cards(id, title, note, status, archived, created_at, updated_at, workspace_id, due_date) \
             VALUES(?1, ?2, ?3, 'todo', 0, ?4, ?4, ?5, ?6)",
            params![id, title, note, now, ws_id, due_date],
        )
        .map_err(|e| e.to_string())?;
        bump_task_board_revision(&conn)?;
        read_task_board_for_workspace(&conn, &ws_id)
    })
    .await;

    match res {
        Ok(Ok(board)) => (StatusCode::CREATED, Json(board)).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn patch_task_card_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
    query: WorkspaceQuery,
    card_id: String,
    payload: Value,
) -> Response {
    let Some(obj) = payload.as_object().cloned() else {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Expected JSON object.");
    };
    let ws_id = extract_workspace_id(&headers, query.dt_workspace.as_deref());

    let res = tokio::task::spawn_blocking(move || -> Result<TaskBoardDto, (StatusCode, String)> {
        let conn = open_task_board_db(&task_board_db_path(&paths, &user))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        type CardRow = (String, String, String, i64, Option<String>, Option<String>);
        let existing: Option<CardRow> = conn
            .query_row(
                "SELECT title, note, status, archived, workspace_id, due_date FROM cards WHERE id = ?1",
                params![card_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let Some((mut title, mut note, mut status, mut archived, mut card_ws, mut due_date)) =
            existing
        else {
            return Err((StatusCode::NOT_FOUND, "Task card not found.".to_string()));
        };

        if let Some(v) = obj.get("title") {
            let Some(s) = v.as_str() else {
                return Err((StatusCode::UNPROCESSABLE_ENTITY, "title cannot be null.".to_string()));
            };
            let trimmed = s.trim();
            if trimmed.is_empty() || trimmed.chars().count() > 160 {
                return Err((StatusCode::UNPROCESSABLE_ENTITY, "Invalid card title.".to_string()));
            }
            title = trimmed.to_string();
        }
        if let Some(v) = obj.get("note") {
            let Some(s) = v.as_str() else {
                return Err((StatusCode::UNPROCESSABLE_ENTITY, "note cannot be null.".to_string()));
            };
            if s.chars().count() > 2000 {
                return Err((StatusCode::UNPROCESSABLE_ENTITY, "Invalid card note.".to_string()));
            }
            note = s.to_string();
        }
        if let Some(v) = obj.get("status") {
            let Some(s) = v.as_str() else {
                return Err((StatusCode::UNPROCESSABLE_ENTITY, "status cannot be null.".to_string()));
            };
            if !matches!(s, "todo" | "doing" | "done") {
                return Err((StatusCode::UNPROCESSABLE_ENTITY, "Invalid card status.".to_string()));
            }
            status = s.to_string();
        }
        if let Some(v) = obj.get("archived") {
            let Some(b) = v.as_bool() else {
                return Err((StatusCode::UNPROCESSABLE_ENTITY, "archived cannot be null.".to_string()));
            };
            archived = i64::from(b);
        }
        if let Some(v) = obj.get("workspace_id") {
            card_ws = v.as_str().map(str::to_string);
        }
        if let Some(v) = obj.get("due_date") {
            if v.is_null() {
                due_date = None;
            } else if let Some(s) = v.as_str() {
                if !is_valid_calendar_date(s) {
                    return Err((
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "due_date must be YYYY-MM-DD.".to_string(),
                    ));
                }
                due_date = Some(s.to_string());
            } else {
                return Err((StatusCode::UNPROCESSABLE_ENTITY, "Invalid due_date.".to_string()));
            }
        }

        let now = now_utc_iso();
        conn.execute(
            "UPDATE cards SET title = ?1, note = ?2, status = ?3, archived = ?4, \
             workspace_id = ?5, due_date = ?6, updated_at = ?7 WHERE id = ?8",
            params![title, note, status, archived, card_ws, due_date, now, card_id],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        bump_task_board_revision(&conn).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        read_task_board_for_workspace(&conn, &ws_id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))
    })
    .await;

    match res {
        Ok(Ok(board)) => Json(board).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn put_task_board_colors_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
    query: WorkspaceQuery,
    payload: TaskStatusColors,
) -> Response {
    if !is_valid_hex_color(&payload.todo)
        || !is_valid_hex_color(&payload.doing)
        || !is_valid_hex_color(&payload.done)
    {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Colors must be valid #rrggbb hex values.",
        );
    }
    let ws_id = extract_workspace_id(&headers, query.dt_workspace.as_deref());
    let res = tokio::task::spawn_blocking(move || {
        let conn = open_task_board_db(&task_board_db_path(&paths, &user))?;
        let colors_json = serde_json::to_string(&payload).map_err(|e| e.to_string())?;
        conn.execute(
            "UPDATE board_state SET colors = ?1, revision = revision + 1 WHERE id = 1",
            params![colors_json],
        )
        .map_err(|e| e.to_string())?;
        read_task_board_for_workspace(&conn, &ws_id)
    })
    .await;

    match res {
        Ok(Ok(board)) => Json(board).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct LinkTasksPayload {
    #[serde(default)]
    pub workspace_id: String,
    pub task_ids: Vec<String>,
}

pub async fn put_task_board_session_links_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
    query: WorkspaceQuery,
    session_id: String,
    payload: LinkTasksPayload,
) -> Response {
    let ws_id = extract_workspace_id(&headers, query.dt_workspace.as_deref());
    let target_ws = if payload.workspace_id.is_empty() {
        ws_id.clone()
    } else {
        payload.workspace_id
    };

    let res = tokio::task::spawn_blocking(move || -> Result<TaskBoardDto, (StatusCode, String)> {
        let conn = open_task_board_db(&task_board_db_path(&paths, &user))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        // Verify each task_id exists and is not archived
        let mut deduped = Vec::new();
        for tid in payload.task_ids {
            if !deduped.contains(&tid) {
                let exists: Option<i64> = conn
                    .query_row(
                        "SELECT archived FROM cards WHERE id = ?1",
                        params![tid],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
                match exists {
                    Some(0) => deduped.push(tid),
                    _ => {
                        return Err((
                            StatusCode::NOT_FOUND,
                            "Task not found or archived.".to_string(),
                        ));
                    }
                }
            }
        }
        conn.execute(
            "DELETE FROM session_tasks WHERE workspace_id = ?1 AND session_id = ?2",
            params![target_ws, session_id],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        for tid in &deduped {
            conn.execute(
                "INSERT INTO session_tasks(workspace_id, session_id, task_id) VALUES(?1, ?2, ?3)",
                params![target_ws, session_id, tid],
            )
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        }
        bump_task_board_revision(&conn).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        read_task_board_for_workspace(&conn, &ws_id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))
    })
    .await;

    match res {
        Ok(Ok(board)) => Json(board).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct LinkStatusPayload {
    #[serde(default)]
    pub workspace_id: String,
    pub enabled: bool,
}

pub async fn patch_task_board_session_status_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
    query: WorkspaceQuery,
    session_id: String,
    payload: LinkStatusPayload,
) -> Response {
    let ws_id = extract_workspace_id(&headers, query.dt_workspace.as_deref());
    let target_ws = if payload.workspace_id.is_empty() {
        ws_id.clone()
    } else {
        payload.workspace_id
    };

    let res = tokio::task::spawn_blocking(move || {
        let conn = open_task_board_db(&task_board_db_path(&paths, &user))?;
        conn.execute(
            "INSERT INTO session_task_status(workspace_id, session_id, enabled) VALUES(?1, ?2, ?3) \
             ON CONFLICT(workspace_id, session_id) DO UPDATE SET enabled = excluded.enabled",
            params![target_ws, session_id, i64::from(payload.enabled)],
        )
        .map_err(|e| e.to_string())?;
        bump_task_board_revision(&conn)?;
        read_task_board_for_workspace(&conn, &ws_id)
    })
    .await;

    match res {
        Ok(Ok(board)) => Json(board).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 3. Calendar (`calendar.sqlite` + RFC 5545 ICS) ───────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CalendarEntry {
    id: String,
    name: String,
    color: String,
    visible: bool,
    position: i64,
    is_default: bool,
    created_at: String,
    updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CalendarEvent {
    id: String,
    calendar_id: String,
    title: String,
    notes: String,
    location: String,
    all_day: bool,
    start: String,
    end: String,
    tzid: String,
    rrule: Option<String>,
    #[serde(default)]
    exdates: Vec<String>,
    #[serde(default)]
    reminders: Vec<i64>,
    color: Option<String>,
    task_id: Option<String>,
    task_workspace_id: Option<String>,
    series_id: Option<String>,
    recurrence_id: Option<String>,
    #[serde(default = "default_event_source")]
    source: String,
    created_at: String,
    updated_at: String,
}

fn default_event_source() -> String {
    "user".to_string()
}

#[derive(Debug, Clone, Serialize)]
struct OccurrenceDto {
    id: String,
    event_id: String,
    series_id: Option<String>,
    occurrence: String,
    recurring: bool,
    calendar_id: String,
    title: String,
    notes: String,
    location: String,
    all_day: bool,
    start: String,
    end: String,
    tzid: String,
    rrule: Option<String>,
    reminders: Vec<i64>,
    color: Option<String>,
    task_id: Option<String>,
    task_workspace_id: Option<String>,
    source: String,
    reminder_times: Vec<String>,
}

fn calendar_db_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .runtime_state_dir_for_user(&user.id, user.is_admin())
        .join("calendar")
        .join("calendar.sqlite")
}

fn open_calendar_db(db_path: &Path) -> Result<Connection, String> {
    if let Some(parent) = db_path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("Failed to create calendar dir: {e}"))?;
    }
    let conn =
        Connection::open(db_path).map_err(|e| format!("Failed to open calendar.sqlite: {e}"))?;
    conn.busy_timeout(Duration::from_secs(15))
        .map_err(|e| e.to_string())?;
    conn.execute_batch(
        r#"
        PRAGMA foreign_keys = ON;
        CREATE TABLE IF NOT EXISTS state(id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL);
        INSERT OR IGNORE INTO state VALUES(1, 0);
        CREATE TABLE IF NOT EXISTS calendars(id TEXT PRIMARY KEY, payload TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS events(
            id TEXT PRIMARY KEY,
            calendar_id TEXT NOT NULL REFERENCES calendars(id),
            series_id TEXT,
            payload TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS events_calendar ON events(calendar_id);
        CREATE INDEX IF NOT EXISTS events_series ON events(series_id);
        CREATE TABLE IF NOT EXISTS undo(
            token TEXT PRIMARY KEY,
            created_at TEXT NOT NULL,
            before_json TEXT NOT NULL,
            after_json TEXT NOT NULL
        );
        "#,
    )
    .map_err(|e| format!("Calendar schema init error: {e}"))?;

    let has_any: bool = conn
        .query_row("SELECT EXISTS(SELECT 1 FROM calendars LIMIT 1)", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap_or(0)
        != 0;
    if !has_any {
        let now = now_utc_iso();
        let default_cal = CalendarEntry {
            id: "default".to_string(),
            name: String::new(),
            color: "#2f6fde".to_string(),
            visible: true,
            position: 0,
            is_default: true,
            created_at: now.clone(),
            updated_at: now,
        };
        let payload = serde_json::to_string(&default_cal).map_err(|e| e.to_string())?;
        let _ = conn.execute(
            "INSERT OR IGNORE INTO calendars(id, payload) VALUES('default', ?1)",
            params![payload],
        );
    }
    Ok(conn)
}

fn cal_revision(conn: &Connection) -> i64 {
    conn.query_row("SELECT revision FROM state WHERE id = 1", [], |r| r.get(0))
        .unwrap_or(0)
}

fn cal_bump_revision(conn: &Connection) -> Result<i64, String> {
    conn.execute("UPDATE state SET revision = revision + 1 WHERE id = 1", [])
        .map_err(|e| e.to_string())?;
    Ok(cal_revision(conn))
}

fn load_all_calendars(conn: &Connection) -> Result<Vec<CalendarEntry>, String> {
    let mut stmt = conn
        .prepare("SELECT payload FROM calendars")
        .map_err(|e| e.to_string())?;
    let mut list: Vec<CalendarEntry> = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(|e| e.to_string())?
        .flatten()
        .filter_map(|raw| serde_json::from_str::<CalendarEntry>(&raw).ok())
        .collect();
    list.sort_by_key(|c| (c.position, c.created_at.clone()));
    Ok(list)
}

fn load_all_events(conn: &Connection) -> Result<Vec<CalendarEvent>, String> {
    let mut stmt = conn
        .prepare("SELECT payload FROM events")
        .map_err(|e| e.to_string())?;
    let list: Vec<CalendarEvent> = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(|e| e.to_string())?
        .flatten()
        .filter_map(|raw| serde_json::from_str::<CalendarEvent>(&raw).ok())
        .collect();
    Ok(list)
}

fn event_to_occurrence(ev: &CalendarEvent) -> OccurrenceDto {
    let occurrence = ev.start.clone();
    OccurrenceDto {
        id: format!("{}:{}", ev.id, occurrence),
        event_id: ev.id.clone(),
        series_id: ev.series_id.clone(),
        occurrence,
        recurring: ev.rrule.is_some() || ev.series_id.is_some(),
        calendar_id: ev.calendar_id.clone(),
        title: ev.title.clone(),
        notes: ev.notes.clone(),
        location: ev.location.clone(),
        all_day: ev.all_day,
        start: ev.start.clone(),
        end: ev.end.clone(),
        tzid: ev.tzid.clone(),
        rrule: ev.rrule.clone(),
        reminders: ev.reminders.clone(),
        color: ev.color.clone(),
        task_id: ev.task_id.clone(),
        task_workspace_id: ev.task_workspace_id.clone(),
        source: ev.source.clone(),
        reminder_times: Vec::new(),
    }
}

pub async fn calendar_list_calendars_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let conn = open_calendar_db(&calendar_db_path(&paths, &user))?;
        let calendars = load_all_calendars(&conn)?;
        let revision = cal_revision(&conn);
        Ok::<Value, String>(json!({ "calendars": calendars, "revision": revision }))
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

#[derive(Debug, Deserialize)]
pub struct CreateCalendarPayload {
    pub name: String,
    pub color: String,
}

pub async fn calendar_create_calendar_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CreateCalendarPayload,
) -> Response {
    let name = payload.name.trim().to_string();
    if name.is_empty() || name.chars().count() > 80 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Calendar name must be 1 to 80 characters.",
        );
    }
    if !is_valid_hex_color(&payload.color) {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Calendar color must be a #rrggbb hex string.",
        );
    }
    let color = payload.color;

    let res = tokio::task::spawn_blocking(move || {
        let conn = open_calendar_db(&calendar_db_path(&paths, &user))?;
        let existing = load_all_calendars(&conn)?;
        let next_pos = existing.iter().map(|c| c.position).max().unwrap_or(0) + 1;
        let now = now_utc_iso();
        let entry = CalendarEntry {
            id: Uuid::new_v4().to_string(),
            name,
            color,
            visible: true,
            position: next_pos,
            is_default: false,
            created_at: now.clone(),
            updated_at: now,
        };
        let raw = serde_json::to_string(&entry).map_err(|e| e.to_string())?;
        conn.execute(
            "INSERT INTO calendars(id, payload) VALUES(?1, ?2)",
            params![entry.id, raw],
        )
        .map_err(|e| e.to_string())?;
        let revision = cal_bump_revision(&conn)?;
        Ok::<Value, String>(json!({ "calendar": entry, "revision": revision }))
    })
    .await;

    match res {
        Ok(Ok(val)) => (StatusCode::CREATED, Json(val)).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct UpdateCalendarPayload {
    pub name: Option<String>,
    pub color: Option<String>,
    pub visible: Option<bool>,
    pub position: Option<i64>,
}

pub async fn calendar_patch_calendar_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    cal_id: String,
    payload: UpdateCalendarPayload,
) -> Response {
    if let Some(ref c) = payload.color
        && !is_valid_hex_color(c)
    {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid hex color.");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_calendar_db(&calendar_db_path(&paths, &user))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let raw: Option<String> = conn
            .query_row(
                "SELECT payload FROM calendars WHERE id = ?1",
                params![cal_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let Some(raw) = raw else {
            return Err((
                StatusCode::NOT_FOUND,
                "Calendar item not found.".to_string(),
            ));
        };
        let mut entry: CalendarEntry = serde_json::from_str(&raw)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        if let Some(n) = payload.name {
            let trimmed = n.trim();
            if trimmed.is_empty() || trimmed.chars().count() > 80 {
                return Err((
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "Invalid calendar name.".to_string(),
                ));
            }
            entry.name = trimmed.to_string();
        }
        if let Some(c) = payload.color {
            entry.color = c;
        }
        if let Some(v) = payload.visible {
            entry.visible = v;
        }
        if let Some(p) = payload.position {
            entry.position = p.clamp(0, 100_000);
        }
        entry.updated_at = now_utc_iso();
        let updated = serde_json::to_string(&entry)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        conn.execute(
            "UPDATE calendars SET payload = ?1 WHERE id = ?2",
            params![updated, cal_id],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let revision =
            cal_bump_revision(&conn).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "calendar": entry, "revision": revision }))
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

pub async fn calendar_delete_calendar_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    cal_id: String,
) -> Response {
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_calendar_db(&calendar_db_path(&paths, &user))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let raw: Option<String> = conn
            .query_row(
                "SELECT payload FROM calendars WHERE id = ?1",
                params![cal_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let Some(raw) = raw else {
            return Err((
                StatusCode::NOT_FOUND,
                "Calendar item not found.".to_string(),
            ));
        };
        let entry: CalendarEntry = serde_json::from_str(&raw)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        if entry.is_default {
            return Err((
                StatusCode::BAD_REQUEST,
                "Cannot delete the default calendar.".to_string(),
            ));
        }
        conn.execute("DELETE FROM events WHERE calendar_id = ?1", params![cal_id])
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        conn.execute("DELETE FROM calendars WHERE id = ?1", params![cal_id])
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let revision =
            cal_bump_revision(&conn).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "revision": revision }))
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
pub struct CalendarRangeQuery {
    pub start: Option<String>,
    pub end: Option<String>,
    pub tz: Option<String>,
}

pub async fn calendar_list_events_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: CalendarRangeQuery,
) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let conn = open_calendar_db(&calendar_db_path(&paths, &user))?;
        let visible_cals: HashMap<String, bool> = load_all_calendars(&conn)?
            .into_iter()
            .map(|c| (c.id, c.visible))
            .collect();
        let events = load_all_events(&conn)?;
        let start_bound = query.start.as_deref().unwrap_or("");
        let end_bound = query.end.as_deref().unwrap_or("");

        let mut occurrences: Vec<OccurrenceDto> = events
            .iter()
            .filter(|ev| *visible_cals.get(&ev.calendar_id).unwrap_or(&true))
            .filter(|ev| {
                // ISO-8601 date/UTC timestamps compare lexicographically when aligned on date prefix
                let ev_start_key = ev.start.as_str();
                let ev_end_key = ev.end.as_str();
                let after_start = start_bound.is_empty()
                    || ev_end_key >= start_bound
                    || (ev.all_day && ev_end_key >= &start_bound[..start_bound.len().min(10)]);
                let before_end = end_bound.is_empty()
                    || ev_start_key <= end_bound
                    || (ev.all_day && ev_start_key <= &end_bound[..end_bound.len().min(10)]);
                after_start && before_end
            })
            .map(event_to_occurrence)
            .collect();
        occurrences.sort_by(|a, b| a.start.cmp(&b.start).then_with(|| a.id.cmp(&b.id)));
        let revision = cal_revision(&conn);
        Ok::<Value, String>(json!({ "occurrences": occurrences, "revision": revision }))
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

#[derive(Debug, Deserialize)]
pub struct CreateCalendarEventPayload {
    #[serde(default)]
    pub calendar_id: Option<String>,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub notes: String,
    #[serde(default)]
    pub location: String,
    #[serde(default)]
    pub all_day: bool,
    pub start: String,
    pub end: String,
    #[serde(default = "default_tzid")]
    pub tzid: String,
    #[serde(default)]
    pub rrule: Option<String>,
    #[serde(default)]
    pub reminders: Vec<i64>,
    #[serde(default)]
    pub color: Option<String>,
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub task_workspace_id: Option<String>,
}

fn default_tzid() -> String {
    "UTC".to_string()
}

pub async fn calendar_create_event_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
    payload: CreateCalendarEventPayload,
) -> Response {
    if payload.start.trim().is_empty()
        || payload.end.trim().is_empty()
        || payload.end <= payload.start
    {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "The end must be after the start.",
        );
    }
    if let Some(ref c) = payload.color
        && !is_valid_hex_color(c)
    {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid color.");
    }
    let ws_id = extract_workspace_id(&headers, None);

    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_calendar_db(&calendar_db_path(&paths, &user))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let cal_id = payload.calendar_id.unwrap_or_else(|| "default".to_string());
        let cal_exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM calendars WHERE id = ?1)",
                params![cal_id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
            != 0;
        if !cal_exists {
            return Err((
                StatusCode::NOT_FOUND,
                "Calendar item not found.".to_string(),
            ));
        }

        let now = now_utc_iso();
        let task_ws = if payload.task_id.is_some() {
            Some(payload.task_workspace_id.unwrap_or(ws_id))
        } else {
            None
        };
        let event = CalendarEvent {
            id: Uuid::new_v4().to_string(),
            calendar_id: cal_id.clone(),
            title: payload.title.trim().to_string(),
            notes: payload.notes,
            location: payload.location.trim().to_string(),
            all_day: payload.all_day,
            start: payload.start.trim().to_string(),
            end: payload.end.trim().to_string(),
            tzid: if payload.tzid.trim().is_empty() {
                "UTC".to_string()
            } else {
                payload.tzid
            },
            rrule: payload.rrule,
            exdates: Vec::new(),
            reminders: payload.reminders,
            color: payload.color,
            task_id: payload.task_id,
            task_workspace_id: task_ws,
            series_id: None,
            recurrence_id: None,
            source: "user".to_string(),
            created_at: now.clone(),
            updated_at: now,
        };
        let raw = serde_json::to_string(&event)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        conn.execute(
            "INSERT INTO events(id, calendar_id, series_id, payload) VALUES(?1, ?2, ?3, ?4)",
            params![event.id, event.calendar_id, event.series_id, raw],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let revision =
            cal_bump_revision(&conn).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "event": event, "revision": revision }))
    })
    .await;

    match res {
        Ok(Ok(val)) => (StatusCode::CREATED, Json(val)).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn calendar_patch_event_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    event_id: String,
    payload: Value,
) -> Response {
    // Support both EventPatchRequest (`{"changes": {...}}`) and direct flat patch objects
    let changes = payload
        .get("changes")
        .and_then(Value::as_object)
        .or_else(|| payload.as_object())
        .cloned()
        .unwrap_or_default();

    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_calendar_db(&calendar_db_path(&paths, &user))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let raw: Option<String> = conn
            .query_row(
                "SELECT payload FROM events WHERE id = ?1",
                params![event_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let Some(raw) = raw else {
            return Err((
                StatusCode::NOT_FOUND,
                "Calendar item not found.".to_string(),
            ));
        };
        let mut ev: CalendarEvent = serde_json::from_str(&raw)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        if let Some(s) = changes.get("calendar_id").and_then(Value::as_str) {
            ev.calendar_id = s.to_string();
        }
        if let Some(s) = changes.get("title").and_then(Value::as_str) {
            ev.title = s.trim().to_string();
        }
        if let Some(s) = changes.get("notes").and_then(Value::as_str) {
            ev.notes = s.to_string();
        }
        if let Some(s) = changes.get("location").and_then(Value::as_str) {
            ev.location = s.trim().to_string();
        }
        if let Some(b) = changes.get("all_day").and_then(Value::as_bool) {
            ev.all_day = b;
        }
        if let Some(s) = changes.get("start").and_then(Value::as_str) {
            ev.start = s.to_string();
        }
        if let Some(s) = changes.get("end").and_then(Value::as_str) {
            ev.end = s.to_string();
        }
        if let Some(s) = changes.get("tzid").and_then(Value::as_str) {
            ev.tzid = s.to_string();
        }
        if let Some(v) = changes.get("rrule") {
            ev.rrule = v.as_str().map(str::to_string);
        }
        if let Some(v) = changes.get("color") {
            ev.color = v.as_str().map(str::to_string);
        }
        if let Some(arr) = changes.get("reminders").and_then(Value::as_array) {
            ev.reminders = arr.iter().filter_map(Value::as_i64).collect();
        }
        if let Some(v) = changes.get("task_id") {
            ev.task_id = v.as_str().map(str::to_string);
        }
        if let Some(v) = changes.get("task_workspace_id") {
            ev.task_workspace_id = v.as_str().map(str::to_string);
        }
        if ev.end <= ev.start {
            return Err((
                StatusCode::UNPROCESSABLE_ENTITY,
                "The end must be after the start.".to_string(),
            ));
        }
        ev.updated_at = now_utc_iso();
        let updated = serde_json::to_string(&ev)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        conn.execute(
            "UPDATE events SET calendar_id = ?1, payload = ?2 WHERE id = ?3",
            params![ev.calendar_id, updated, event_id],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let revision =
            cal_bump_revision(&conn).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "revision": revision }))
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

pub async fn calendar_delete_event_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    event_id: String,
) -> Response {
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_calendar_db(&calendar_db_path(&paths, &user))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let raw: Option<String> = conn
            .query_row(
                "SELECT payload FROM events WHERE id = ?1",
                params![event_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let Some(raw) = raw else {
            return Err((
                StatusCode::NOT_FOUND,
                "Calendar item not found.".to_string(),
            ));
        };
        let token = Uuid::new_v4().to_string();
        let before =
            json!({ "events": [serde_json::from_str::<Value>(&raw).unwrap_or(Value::Null)] });
        conn.execute(
            "INSERT INTO undo(token, created_at, before_json, after_json) VALUES(?1, ?2, ?3, ?4)",
            params![token, now_utc_iso(), before.to_string(), r#"{"events":[]}"#],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        conn.execute(
            "DELETE FROM events WHERE id = ?1 OR series_id = ?1",
            params![event_id],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let revision =
            cal_bump_revision(&conn).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "revision": revision, "undo_token": token }))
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

pub async fn calendar_undo_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    token: String,
) -> Response {
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_calendar_db(&calendar_db_path(&paths, &user))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let before_raw: Option<String> = conn
            .query_row(
                "SELECT before_json FROM undo WHERE token = ?1",
                params![token],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let Some(before_raw) = before_raw else {
            return Err((StatusCode::NOT_FOUND, "Calendar item not found.".to_string()));
        };
        if let Ok(val) = serde_json::from_str::<Value>(&before_raw)
            && let Some(arr) = val.get("events").and_then(Value::as_array)
        {
            for item in arr {
                if let Ok(ev) = serde_json::from_value::<CalendarEvent>(item.clone())
                    && let Ok(serialized) = serde_json::to_string(&ev)
                {
                    let _ = conn.execute(
                        "INSERT OR REPLACE INTO events(id, calendar_id, series_id, payload) VALUES(?1, ?2, ?3, ?4)",
                        params![ev.id, ev.calendar_id, ev.series_id, serialized],
                    );
                }
            }
        }
        let _ = conn.execute("DELETE FROM undo WHERE token = ?1", params![token]);
        let revision = cal_bump_revision(&conn).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "revision": revision }))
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
pub struct CalendarSearchQuery {
    pub q: Option<String>,
    pub limit: Option<usize>,
}

pub async fn calendar_search_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: CalendarSearchQuery,
) -> Response {
    let needle = query.q.unwrap_or_default().trim().to_ascii_lowercase();
    if needle.is_empty() || needle.chars().count() > 200 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Query q must be 1 to 200 characters.",
        );
    }
    let limit = query.limit.unwrap_or(50).clamp(1, 100);

    let res = tokio::task::spawn_blocking(move || {
        let conn = open_calendar_db(&calendar_db_path(&paths, &user))?;
        let events = load_all_events(&conn)?;
        let mut hits = Vec::new();
        for ev in events {
            let hay = format!(
                "{} {} {}",
                ev.title.to_ascii_lowercase(),
                ev.notes.to_ascii_lowercase(),
                ev.location.to_ascii_lowercase()
            );
            if hay.contains(&needle) {
                let mut val = serde_json::to_value(&ev).unwrap_or(Value::Null);
                if let Some(obj) = val.as_object_mut() {
                    obj.insert("next_start".to_string(), Value::String(ev.start.clone()));
                }
                hits.push(val);
                if hits.len() >= limit {
                    break;
                }
            }
        }
        Ok::<Value, String>(json!({ "events": hits }))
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

pub async fn calendar_layers_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
    query: CalendarRangeQuery,
) -> Response {
    let ws_id = extract_workspace_id(&headers, None);
    let _ = (&query.start, &query.end, &query.tz);
    let res = tokio::task::spawn_blocking(move || {
        let db = db_path_for_user(&paths, &user.id, user.is_admin());
        let mut by_day: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        if let Ok(store) = SqliteSessionStore::open(&db)
            && let Ok(sessions) = store.list_sessions(200, 0, None)
        {
            for s in sessions {
                let ts = if s.updated_at > 0.0 {
                    s.updated_at as i64
                } else {
                    s.created_at as i64
                };
                if ts <= 0 {
                    continue;
                }
                let day = format_unix_utc_iso(ts)[..10].to_string();
                by_day.entry(day).or_default().push(json!({
                    "id": s.session_id,
                    "title": if s.title.is_empty() { "Untitled" } else { &s.title },
                }));
            }
        }
        let footprints: Vec<Value> = by_day
            .into_iter()
            .map(|(date, sessions)| {
                json!({
                    "date": date,
                    "session_count": sessions.len(),
                    "sessions": sessions,
                    "practice_reviews": 0,
                    "mastery_evidence": 0,
                })
            })
            .collect();
        json!({
            "workspace_id": ws_id,
            "reviews": [],
            "automations": [],
            "footprints": footprints,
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

fn ics_escape(raw: &str) -> String {
    raw.replace('\\', "\\\\")
        .replace(';', "\\;")
        .replace(',', "\\,")
        .replace("\r\n", "\\n")
        .replace('\n', "\\n")
}

fn ics_format_dt(raw: &str, all_day: bool) -> String {
    if all_day {
        raw.replace('-', "")
    } else {
        raw.replace(['-', ':'], "")
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ExportIcsQuery {
    pub calendar_id: Option<String>,
}

pub async fn calendar_export_ics_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: ExportIcsQuery,
) -> Response {
    let filter_cal_id = query.calendar_id;
    let res =
        tokio::task::spawn_blocking(move || -> Result<(String, String), (StatusCode, String)> {
            let conn = open_calendar_db(&calendar_db_path(&paths, &user))
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
            let cals =
                load_all_calendars(&conn).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
            let selected: Vec<CalendarEntry> = if let Some(ref cid) = filter_cal_id {
                let found: Vec<CalendarEntry> = cals.into_iter().filter(|c| &c.id == cid).collect();
                if found.is_empty() {
                    return Err((
                        StatusCode::NOT_FOUND,
                        "Calendar item not found.".to_string(),
                    ));
                }
                found
            } else {
                cals.into_iter().filter(|c| c.visible).collect()
            };
            let cal_ids: HashMap<String, ()> =
                selected.iter().map(|c| (c.id.clone(), ())).collect();
            let events =
                load_all_events(&conn).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;

            let (cal_name, filename) = if filter_cal_id.is_none() {
                ("DeepTutor".to_string(), "deeptutor.ics".to_string())
            } else {
                let name = selected
                    .first()
                    .map(|c| c.name.trim())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("calendar")
                    .to_string();
                let safe: String = name
                    .chars()
                    .map(|ch| {
                        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                            ch
                        } else {
                            '-'
                        }
                    })
                    .collect();
                (name, format!("{safe}.ics"))
            };

            let dtstamp = ics_format_dt(&now_utc_iso(), false);
            let mut lines = vec![
                "BEGIN:VCALENDAR".to_string(),
                "VERSION:2.0".to_string(),
                "PRODID:-//DeepTutor//Calendar//EN".to_string(),
                "CALSCALE:GREGORIAN".to_string(),
                format!("X-WR-CALNAME:{}", ics_escape(&cal_name)),
            ];
            for ev in events {
                if !cal_ids.contains_key(&ev.calendar_id) {
                    continue;
                }
                lines.push("BEGIN:VEVENT".to_string());
                lines.push(format!("UID:{}@deeptutor", ev.id));
                lines.push(format!("DTSTAMP:{dtstamp}"));
                if ev.all_day {
                    lines.push(format!(
                        "DTSTART;VALUE=DATE:{}",
                        ics_format_dt(&ev.start, true)
                    ));
                    lines.push(format!("DTEND;VALUE=DATE:{}", ics_format_dt(&ev.end, true)));
                } else {
                    lines.push(format!("DTSTART:{}", ics_format_dt(&ev.start, false)));
                    lines.push(format!("DTEND:{}", ics_format_dt(&ev.end, false)));
                }
                let summary = if ev.title.is_empty() {
                    "Untitled"
                } else {
                    ev.title.as_str()
                };
                lines.push(format!("SUMMARY:{}", ics_escape(summary)));
                if !ev.notes.is_empty() {
                    lines.push(format!("DESCRIPTION:{}", ics_escape(&ev.notes)));
                }
                if !ev.location.is_empty() {
                    lines.push(format!("LOCATION:{}", ics_escape(&ev.location)));
                }
                if let Some(ref rrule) = ev.rrule {
                    lines.push(format!("RRULE:{rrule}"));
                }
                lines.push("END:VEVENT".to_string());
            }
            lines.push("END:VCALENDAR".to_string());
            Ok((filename, format!("{}\r\n", lines.join("\r\n"))))
        })
        .await;

    match res {
        Ok(Ok((filename, body))) => {
            let mut resp = (StatusCode::OK, body).into_response();
            let hdrs = resp.headers_mut();
            hdrs.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/calendar; charset=utf-8"),
            );
            if let Ok(cd) = HeaderValue::from_str(&format!("attachment; filename=\"{filename}\"")) {
                hdrs.insert(header::CONTENT_DISPOSITION, cd);
            }
            resp
        }
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn calendar_stream_sse_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let db_path = calendar_db_path(&paths, &user);
    let event_stream = stream::unfold(
        (-1i64, 0u64, db_path),
        move |(last_rev, tick, db)| async move {
            if tick > 0 {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            let db_clone = db.clone();
            let rev = tokio::task::spawn_blocking(move || {
                let conn = open_calendar_db(&db_clone).ok()?;
                Some(cal_revision(&conn))
            })
            .await
            .ok()
            .flatten();

            match rev {
                Some(cur) if cur != last_rev => {
                    let ev = SseEvent::default()
                        .id(cur.to_string())
                        .data(format!(r#"{{"revision":{cur}}}"#));
                    Some((Ok::<SseEvent, Infallible>(ev), (cur, tick + 1, db)))
                }
                Some(cur) => {
                    let ev = SseEvent::default().comment("heartbeat");
                    Some((Ok::<SseEvent, Infallible>(ev), (cur, tick + 1, db)))
                }
                None => None,
            }
        },
    );

    let mut resp = Sse::new(event_stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response();
    let hdrs = resp.headers_mut();
    hdrs.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-transform"),
    );
    hdrs.insert(
        header::CONTENT_ENCODING,
        HeaderValue::from_static("identity"),
    );
    hdrs.insert("x-accel-buffering", HeaderValue::from_static("no"));
    resp
}

pub async fn calendar_task_blocks_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
    query: WorkspaceQuery,
) -> Response {
    let ws_id = extract_workspace_id(&headers, query.dt_workspace.as_deref());
    let res = tokio::task::spawn_blocking(move || {
        let conn = open_calendar_db(&calendar_db_path(&paths, &user))?;
        let events = load_all_events(&conn)?;
        let mut counts: BTreeMap<String, i64> = BTreeMap::new();
        for ev in events {
            if let Some(tid) = ev.task_id
                && ev.task_workspace_id.as_deref().unwrap_or("") == ws_id
            {
                *counts.entry(tid).or_insert(0) += 1;
            }
        }
        Ok::<Value, String>(serde_json::to_value(counts).unwrap_or_else(|_| json!({})))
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

// ── 4. Workspace Registrations ───────────────────────────────────────────

pub async fn workspace_registrations_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let ws_root = paths.user_workspace_root(&user.id, user.is_admin());
        let managed_root = ws_root.join("workspaces");
        let catalog_file = paths
            .runtime_state_dir_for_user(&user.id, user.is_admin())
            .join("workspaces")
            .join("catalog.json");

        let mut workspaces = Vec::new();
        let mut migration = Value::Null;
        if catalog_file.is_file()
            && let Ok(raw) = fs::read_to_string(&catalog_file)
            && let Ok(parsed) = serde_json::from_str::<Value>(&raw)
        {
            if let Some(m) = parsed.get("migration") {
                migration = m.clone();
            }
            if let Some(arr) = parsed.get("workspaces").and_then(Value::as_array) {
                for row in arr {
                    if row.get("kind").and_then(Value::as_str) == Some("session") {
                        continue;
                    }
                    let path_str = row.get("path").and_then(Value::as_str).unwrap_or("");
                    let ready = !path_str.is_empty() && Path::new(path_str).exists();
                    let mut out = Map::new();
                    out.insert(
                        "workspace_id".to_string(),
                        row.get("workspace_id")
                            .cloned()
                            .unwrap_or_else(|| json!("")),
                    );
                    out.insert(
                        "display_name".to_string(),
                        row.get("display_name")
                            .cloned()
                            .unwrap_or_else(|| json!("General")),
                    );
                    out.insert("path".to_string(), json!(path_str));
                    out.insert(
                        "kind".to_string(),
                        row.get("kind").cloned().unwrap_or_else(|| json!("general")),
                    );
                    out.insert(
                        "follows_root".to_string(),
                        row.get("follows_root")
                            .cloned()
                            .unwrap_or(Value::Bool(false)),
                    );
                    out.insert(
                        "archived".to_string(),
                        row.get("archived").cloned().unwrap_or(Value::Bool(false)),
                    );
                    out.insert(
                        "created_at".to_string(),
                        row.get("created_at")
                            .cloned()
                            .unwrap_or_else(|| json!(now_utc_iso())),
                    );
                    out.insert(
                        "status".to_string(),
                        json!(if ready { "ready" } else { "missing" }),
                    );
                    out.insert("error".to_string(), json!(""));
                    out.insert(
                        "instructions".to_string(),
                        row.get("instructions")
                            .cloned()
                            .unwrap_or_else(|| json!("")),
                    );
                    out.insert(
                        "resources".to_string(),
                        row.get("resources").cloned().unwrap_or_else(
                            || json!({ "skills": null, "mcp": null, "knowledge_bases": null }),
                        ),
                    );
                    workspaces.push(Value::Object(out));
                }
            }
        }

        if !workspaces
            .iter()
            .any(|w| w.get("workspace_id").and_then(Value::as_str) == Some(""))
        {
            workspaces.insert(
                0,
                json!({
                    "workspace_id": "",
                    "display_name": "General",
                    "path": ws_root.display().to_string(),
                    "kind": "general",
                    "follows_root": true,
                    "archived": false,
                    "created_at": now_utc_iso(),
                    "status": "ready",
                    "error": "",
                    "instructions": "",
                    "resources": { "skills": null, "mcp": null, "knowledge_bases": null },
                }),
            );
        }

        json!({
            "root": managed_root.display().to_string(),
            "workspaces": workspaces,
            "migration": migration,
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
