//! Phase 5B native Mastery Path write, strategy, map, board, and progress routes,
//! persisting directly to Python's exact `mastery.sqlite3` schema (`deeptutor/learning/storage.py`).
//!
//! Routes handled natively (28 new routes alongside Phase 3.6's 5 read routes = 33 total):
//! - Topics CRUD, sources, review settings, strategy binding, map, override & sessions (12):
//!   - `POST /api/mastery-paths/topics/draft`
//!   - `POST /api/mastery-paths/topics`
//!   - `GET /api/mastery-paths/topics/{path_id}`
//!   - `PUT /api/mastery-paths/topics/{path_id}/sources`
//!   - `GET /api/mastery-paths/topics/{path_id}/review-settings`
//!   - `PUT /api/mastery-paths/topics/{path_id}/review-settings`
//!   - `PUT /api/mastery-paths/topics/{path_id}/review-strategy`
//!   - `PUT /api/mastery-paths/topics/{path_id}/map`
//!   - `POST /api/mastery-paths/topics/{path_id}/objectives/{kp_id}/override`
//!   - `GET /api/mastery-paths/topics/{path_id}/sessions`
//!   - `PUT /api/mastery-paths/topics/{path_id}/sessions/{session_id}/mode`
//!   - `GET /api/mastery-paths/topics/{path_id}/ask-hint`
//! - Review Strategies presets & custom CRUD (6):
//!   - `GET /api/mastery-paths/review-strategies`
//!   - `POST /api/mastery-paths/review-strategies`
//!   - `GET /api/mastery-paths/review-strategies/{template_id}`
//!   - `PUT /api/mastery-paths/review-strategies/{template_id}`
//!   - `POST /api/mastery-paths/review-strategies/{template_id}/duplicate`
//!   - `DELETE /api/mastery-paths/review-strategies/{template_id}`
//! - Progress projections, events, init, patch, delete, skip & redo (10):
//!   - `GET /api/mastery-paths/progress/{book_id}/map`
//!   - `GET /api/mastery-paths/progress/{book_id}/board`
//!   - `GET /api/mastery-paths/progress/{book_id}/objectives/{kp_id}`
//!   - `GET /api/mastery-paths/progress/{book_id}/events`
//!   - `GET /api/mastery-paths/progress/{book_id}/sessions`
//!   - `POST /api/mastery-paths/progress/{book_id}/init-modules`
//!   - `PATCH /api/mastery-paths/progress/{book_id}`
//!   - `DELETE /api/mastery-paths/progress/{book_id}`
//!   - `POST /api/mastery-paths/progress/{book_id}/skip-question`
//!   - `POST /api/mastery-paths/progress/{book_id}/redo`

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use uuid::Uuid;

const MASTERY_SCHEMA: &str = r#"
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS mastery_paths (
    path_id TEXT PRIMARY KEY,
    state_json TEXT NOT NULL,
    revision INTEGER NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    owner_session_id TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS mastery_path_sessions (
    path_id TEXT NOT NULL REFERENCES mastery_paths(path_id) ON DELETE CASCADE,
    session_id TEXT NOT NULL,
    created_at REAL NOT NULL,
    last_seen_at REAL NOT NULL,
    PRIMARY KEY(path_id, session_id)
);
CREATE TABLE IF NOT EXISTS mastery_interactions (
    interaction_id TEXT PRIMARY KEY,
    path_id TEXT NOT NULL REFERENCES mastery_paths(path_id) ON DELETE CASCADE,
    status TEXT NOT NULL,
    question_json TEXT NOT NULL,
    session_id TEXT NOT NULL DEFAULT '',
    turn_id TEXT NOT NULL DEFAULT '',
    user_answer TEXT NOT NULL DEFAULT '',
    result_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS mastery_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    path_id TEXT NOT NULL REFERENCES mastery_paths(path_id) ON DELETE CASCADE,
    revision INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    session_id TEXT NOT NULL DEFAULT '',
    turn_id TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS mastery_learning_evidence (
    path_id TEXT NOT NULL REFERENCES mastery_paths(path_id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    knowledge_point_id TEXT NOT NULL,
    timestamp REAL NOT NULL,
    source TEXT NOT NULL,
    assessment_type TEXT NOT NULL,
    result TEXT NOT NULL,
    quality REAL,
    session_id TEXT NOT NULL DEFAULT '',
    turn_id TEXT NOT NULL DEFAULT '',
    evidence_json TEXT NOT NULL,
    PRIMARY KEY(path_id, ordinal)
);
CREATE TABLE IF NOT EXISTS mastery_topic_meta (
    path_id TEXT PRIMARY KEY REFERENCES mastery_paths(path_id) ON DELETE CASCADE,
    goal TEXT NOT NULL DEFAULT '',
    description TEXT NOT NULL DEFAULT '',
    emoji TEXT NOT NULL DEFAULT '🧭',
    map_seed INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'active',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS mastery_topic_sources (
    source_id TEXT PRIMARY KEY,
    path_id TEXT NOT NULL REFERENCES mastery_paths(path_id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    external_id TEXT NOT NULL DEFAULT '',
    label TEXT NOT NULL,
    excerpt TEXT NOT NULL DEFAULT '',
    position INTEGER NOT NULL DEFAULT 0,
    available INTEGER NOT NULL DEFAULT 1,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS mastery_review_strategies (
    template_id TEXT PRIMARY KEY,
    strategy_json TEXT NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
"#;

const BUILTIN_STRATEGY_IDS: &[&str] = &["balanced", "intensive", "relaxed", "ebbinghaus"];

fn builtin_strategies() -> Vec<Value> {
    vec![
        json!({
            "template_id": "balanced",
            "name": "Balanced",
            "description": "Standard spaced repetition cadence for steady long-term retention.",
            "desired_retention": 0.9,
            "intervals": [1, 3, 7, 14, 30, 60],
            "builtin": true,
        }),
        json!({
            "template_id": "intensive",
            "name": "Exam Intensive",
            "description": "Tighter review spacing suited for upcoming exams.",
            "desired_retention": 0.95,
            "intervals": [1, 2, 4, 7, 14, 21],
            "builtin": true,
        }),
        json!({
            "template_id": "relaxed",
            "name": "Relaxed",
            "description": "Wider intervals with lighter daily review volume.",
            "desired_retention": 0.85,
            "intervals": [2, 5, 12, 28, 60, 120],
            "builtin": true,
        }),
        json!({
            "template_id": "ebbinghaus",
            "name": "Ebbinghaus Classic",
            "description": "Classic forgetting-curve review checkpoints (1/2/4/7/15/30 days).",
            "desired_retention": 0.9,
            "intervals": [1, 2, 4, 7, 15, 30],
            "builtin": true,
        }),
    ]
}

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn now_ts() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn valid_id(raw: &str) -> bool {
    let trimmed = raw.trim();
    !trimmed.is_empty()
        && trimmed.len() <= 160
        && !trimmed.contains('/')
        && !trimmed.contains('\\')
        && !trimmed.contains("..")
}

fn open_mastery_db(mastery_dir: &Path) -> Result<Connection, String> {
    fs::create_dir_all(mastery_dir).map_err(|e| format!("Failed to create mastery dir: {e}"))?;
    let conn = Connection::open(mastery_dir.join("mastery.sqlite3"))
        .map_err(|e| format!("Failed to open mastery.sqlite3: {e}"))?;
    conn.busy_timeout(Duration::from_secs(15))
        .map_err(|e| e.to_string())?;
    conn.execute_batch(MASTERY_SCHEMA)
        .map_err(|e| format!("Mastery schema init error: {e}"))?;
    Ok(conn)
}

fn emit_mastery_event(
    conn: &Connection,
    path_id: &str,
    revision: i64,
    event_type: &str,
    payload: &Value,
) {
    let _ = conn.execute(
        "INSERT INTO mastery_events(path_id, revision, event_type, payload_json, session_id, turn_id, created_at) \
         VALUES(?1, ?2, ?3, ?4, '', '', ?5)",
        params![
            path_id,
            revision,
            event_type,
            serde_json::to_string(payload).unwrap_or_else(|_| "{}".to_string()),
            now_ts(),
        ],
    );
}

fn default_progress_state(path_id: &str, title: &str, modules: Vec<Value>) -> Value {
    json!({
        "book_id": path_id,
        "book_title": title,
        "topic_name": title,
        "version": 1,
        "modules": modules,
        "review_queue": [],
        "review_settings": {
            "enabled": true,
            "daily_limit": 20,
            "strategy_id": "balanced",
        },
        "review_strategy": {
            "template_id": "balanced",
            "name": "Balanced",
            "desired_retention": 0.9,
            "intervals": [1, 3, 7, 14, 30, 60],
        },
        "pending_question": Value::Null,
        "session_modes": {},
        "updated_at": now_ts(),
    })
}

fn load_path_row(
    conn: &Connection,
    path_id: &str,
) -> Result<Option<(Value, i64, f64, f64)>, String> {
    let row: Option<(String, i64, f64, f64)> = conn
        .query_row(
            "SELECT state_json, revision, created_at, updated_at FROM mastery_paths WHERE path_id = ?1",
            params![path_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(|e| e.to_string())?;
    Ok(row.map(|(raw, rev, ca, ua)| {
        let state = serde_json::from_str::<Value>(&raw).unwrap_or_else(|_| json!({}));
        (state, rev, ca, ua)
    }))
}

fn save_path_state(
    conn: &Connection,
    path_id: &str,
    state: &mut Value,
    prev_revision: i64,
    event_type: &str,
    event_payload: &Value,
) -> Result<i64, String> {
    let next_rev = prev_revision + 1;
    let now = now_ts();
    if let Some(obj) = state.as_object_mut() {
        obj.insert("version".to_string(), json!(next_rev));
        obj.insert("updated_at".to_string(), json!(now));
    }
    let serialized = serde_json::to_string(state).map_err(|e| e.to_string())?;
    conn.execute(
        "UPDATE mastery_paths SET state_json = ?1, revision = ?2, updated_at = ?3 WHERE path_id = ?4",
        params![serialized, next_rev, now, path_id],
    )
    .map_err(|e| e.to_string())?;
    emit_mastery_event(conn, path_id, next_rev, event_type, event_payload);
    Ok(next_rev)
}

fn build_map_summary(path_id: &str, state: &Value) -> Value {
    let name = state
        .get("book_title")
        .or_else(|| state.get("topic_name"))
        .and_then(Value::as_str)
        .unwrap_or(path_id);
    let mut out_modules = Vec::new();
    let mut total_kps = 0usize;
    let mut mastered_kps = 0usize;
    let mut first_unmastered: Option<Value> = None;

    if let Some(mods) = state.get("modules").and_then(Value::as_array) {
        for (idx, m) in mods.iter().enumerate() {
            let mod_id = m
                .get("id")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| format!("m{}", idx + 1));
            let mod_name = m
                .get("name")
                .or_else(|| m.get("title"))
                .and_then(Value::as_str)
                .unwrap_or("Module")
                .to_string();
            let mut kps_out = Vec::new();
            let mut mod_mastered = 0usize;
            if let Some(kps) = m.get("knowledge_points").and_then(Value::as_array) {
                for (kidx, kp) in kps.iter().enumerate() {
                    let kp_id = kp
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| format!("{mod_id}_kp{}", kidx + 1));
                    let kp_name = kp
                        .get("name")
                        .or_else(|| kp.get("title"))
                        .and_then(Value::as_str)
                        .unwrap_or("Concept")
                        .to_string();
                    let kp_type = kp
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or("conceptual")
                        .to_string();
                    let mastery = kp
                        .get("mastery")
                        .or_else(|| kp.get("mastery_level"))
                        .and_then(Value::as_f64)
                        .unwrap_or(0.0);
                    let status = kp
                        .get("status")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| {
                            if mastery >= 0.8 {
                                "mastered".to_string()
                            } else if mastery > 0.0 {
                                "learning".to_string()
                            } else {
                                "new".to_string()
                            }
                        });
                    total_kps += 1;
                    if status == "mastered" {
                        mastered_kps += 1;
                        mod_mastered += 1;
                    } else if first_unmastered.is_none() {
                        first_unmastered = Some(json!({
                            "action": "learn",
                            "knowledge_point_id": kp_id,
                            "knowledge_point_name": kp_name,
                            "module_id": mod_id,
                            "module_name": mod_name,
                            "reason": "Next unmastered objective in path order.",
                        }));
                    }
                    kps_out.push(json!({
                        "id": kp_id,
                        "name": kp_name,
                        "type": kp_type,
                        "status": status,
                        "mastery": mastery,
                    }));
                }
            }
            out_modules.push(json!({
                "id": mod_id,
                "name": mod_name,
                "order": idx,
                "mastered": mod_mastered,
                "total": kps_out.len(),
                "knowledge_points": kps_out,
            }));
        }
    }

    let next = first_unmastered.unwrap_or_else(|| {
        json!({
            "action": if total_kps > 0 { "completed" } else { "plan" },
            "knowledge_point_id": Value::Null,
            "knowledge_point_name": Value::Null,
            "module_id": Value::Null,
            "module_name": Value::Null,
            "reason": if total_kps > 0 {
                "All objectives mastered."
            } else {
                "Initialize learning modules to begin."
            },
        })
    });

    json!({
        "name": name,
        "total": total_kps,
        "mastered": mastered_kps,
        "modules": out_modules,
        "next": next,
    })
}

fn load_topic_sources(conn: &Connection, path_id: &str) -> Vec<Value> {
    let Ok(mut stmt) = conn.prepare(
        "SELECT source_id, kind, external_id, label, excerpt, position, available, metadata_json, created_at \
         FROM mastery_topic_sources WHERE path_id = ?1 ORDER BY position ASC",
    ) else {
        return Vec::new();
    };
    stmt.query_map(params![path_id], |r| {
        let meta_raw: String = r.get(7)?;
        Ok(json!({
            "source_id": r.get::<_, String>(0)?,
            "kind": r.get::<_, String>(1)?,
            "external_id": r.get::<_, String>(2)?,
            "label": r.get::<_, String>(3)?,
            "excerpt": r.get::<_, String>(4)?,
            "position": r.get::<_, i64>(5)?,
            "available": r.get::<_, i64>(6)? != 0,
            "metadata": serde_json::from_str::<Value>(&meta_raw).unwrap_or_else(|_| json!({})),
            "created_at": r.get::<_, f64>(8)?,
        }))
    })
    .ok()
    .map(|it| it.flatten().collect())
    .unwrap_or_default()
}

// ── 1. Topics CRUD, Sources, Review Settings, Strategy, Map, Override ────

#[derive(Debug, Default, Deserialize)]
pub struct TopicDraftPayload {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub goal: String,
    #[serde(default)]
    pub description: String,
}

pub async fn mastery_topics_draft_handler(payload: TopicDraftPayload) -> Response {
    let title = if payload.name.trim().is_empty() {
        "Untitled Mastery Topic".to_string()
    } else {
        payload.name.trim().to_string()
    };
    let goal = if payload.goal.trim().is_empty() {
        format!("Build deep, verifiable mastery of {title}.")
    } else {
        payload.goal.trim().to_string()
    };
    Json(json!({
        "draft": {
            "name": title,
            "goal": goal,
            "description": payload.description.trim(),
            "emoji": "🧭",
            "modules": [
                {
                    "id": "m1",
                    "name": "Foundations",
                    "knowledge_points": [
                        { "id": "m1_kp1", "name": format!("Core concepts of {title}"), "type": "conceptual", "status": "new", "mastery": 0.0 },
                        { "id": "m1_kp2", "name": format!("Worked examples in {title}"), "type": "procedural", "status": "new", "mastery": 0.0 },
                    ]
                },
                {
                    "id": "m2",
                    "name": "Application & Synthesis",
                    "knowledge_points": [
                        { "id": "m2_kp1", "name": format!("Problem solving with {title}"), "type": "procedural", "status": "new", "mastery": 0.0 },
                    ]
                }
            ]
        }
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct CreateTopicPayload {
    pub name: String,
    #[serde(default)]
    pub goal: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub emoji: Option<String>,
    #[serde(default)]
    pub path_id: Option<String>,
    #[serde(default)]
    pub modules: Vec<Value>,
    #[serde(default)]
    pub sources: Vec<Value>,
}

pub async fn mastery_create_topic_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CreateTopicPayload,
) -> Response {
    let name = payload.name.trim().to_string();
    if name.is_empty() || name.chars().count() > 160 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Topic name must be 1 to 160 characters.",
        );
    }
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_mastery_db(&mastery_dir)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let path_id = payload
            .path_id
            .as_deref()
            .map(str::trim)
            .filter(|s| valid_id(s))
            .map(str::to_string)
            .unwrap_or_else(|| format!("topic-{}", &Uuid::new_v4().simple().to_string()[..12]));
        if load_path_row(&conn, &path_id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
            .is_some()
        {
            return Err((
                StatusCode::CONFLICT,
                format!("Mastery topic '{path_id}' already exists"),
            ));
        }

        let now = now_ts();
        let emoji = payload
            .emoji
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("🧭")
            .to_string();
        let state = default_progress_state(&path_id, &name, payload.modules);
        let state_raw = serde_json::to_string(&state)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        conn.execute(
            "INSERT INTO mastery_paths(path_id, state_json, revision, created_at, updated_at, owner_session_id) \
             VALUES(?1, ?2, 1, ?3, ?3, '')",
            params![path_id, state_raw, now],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        conn.execute(
            "INSERT INTO mastery_topic_meta(path_id, goal, description, emoji, map_seed, status, created_at, updated_at) \
             VALUES(?1, ?2, ?3, ?4, 0, 'active', ?5, ?5)",
            params![path_id, payload.goal.trim(), payload.description.trim(), emoji, now],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        for (pos, src) in payload.sources.iter().enumerate() {
            let sid = src
                .get("source_id")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| Uuid::new_v4().to_string());
            let kind = src.get("kind").and_then(Value::as_str).unwrap_or("note");
            let ext_id = src.get("external_id").and_then(Value::as_str).unwrap_or("");
            let label = src.get("label").and_then(Value::as_str).unwrap_or(ext_id);
            let excerpt = src.get("excerpt").and_then(Value::as_str).unwrap_or("");
            let meta = src
                .get("metadata")
                .map(|m| m.to_string())
                .unwrap_or_else(|| "{}".to_string());
            let _ = conn.execute(
                "INSERT OR REPLACE INTO mastery_topic_sources \
                 (source_id, path_id, kind, external_id, label, excerpt, position, available, metadata_json, created_at) \
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, 1, ?8, ?9)",
                params![sid, path_id, kind, ext_id, label, excerpt, pos as i64, meta, now],
            );
        }

        emit_mastery_event(&conn, &path_id, 1, "path.created", &json!({ "name": name }));
        let sources = load_topic_sources(&conn, &path_id);
        Ok(json!({
            "topic": {
                "path_id": path_id,
                "book_id": path_id,
                "name": name,
                "goal": payload.goal.trim(),
                "description": payload.description.trim(),
                "emoji": emoji,
                "status": "active",
                "revision": 1,
                "created_at": now,
                "updated_at": now,
                "sources": sources,
                "progress": state,
            }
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

pub async fn mastery_get_topic_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    path_id: String,
) -> Response {
    if !valid_id(&path_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid path_id");
    }
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_mastery_db(&mastery_dir)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some((state, rev, created_at, updated_at)) = load_path_row(&conn, &path_id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Err((StatusCode::NOT_FOUND, "Mastery topic not found".to_string()));
        };
        let (goal, description, emoji, status): (String, String, String, String) = conn
            .query_row(
                "SELECT goal, description, emoji, status FROM mastery_topic_meta WHERE path_id = ?1",
                params![path_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
            .unwrap_or_else(|| (String::new(), String::new(), "🧭".to_string(), "active".to_string()));
        let name = state
            .get("book_title")
            .or_else(|| state.get("topic_name"))
            .and_then(Value::as_str)
            .unwrap_or(&path_id)
            .to_string();
        let sources = load_topic_sources(&conn, &path_id);
        Ok(json!({
            "topic": {
                "path_id": path_id,
                "book_id": path_id,
                "name": name,
                "goal": goal,
                "description": description,
                "emoji": emoji,
                "status": status,
                "revision": rev,
                "created_at": created_at,
                "updated_at": updated_at,
                "sources": sources,
                "progress": state,
            }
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
pub struct PutSourcesPayload {
    pub sources: Vec<Value>,
}

pub async fn mastery_put_sources_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    path_id: String,
    payload: PutSourcesPayload,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_mastery_db(&mastery_dir)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        if load_path_row(&conn, &path_id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
            .is_none()
        {
            return Err((StatusCode::NOT_FOUND, "Mastery topic not found".to_string()));
        }
        conn.execute(
            "DELETE FROM mastery_topic_sources WHERE path_id = ?1",
            params![path_id],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let now = now_ts();
        for (pos, src) in payload.sources.iter().enumerate() {
            let sid = src
                .get("source_id")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| Uuid::new_v4().to_string());
            let kind = src.get("kind").and_then(Value::as_str).unwrap_or("note");
            let ext_id = src.get("external_id").and_then(Value::as_str).unwrap_or("");
            let label = src.get("label").and_then(Value::as_str).unwrap_or(ext_id);
            let excerpt = src.get("excerpt").and_then(Value::as_str).unwrap_or("");
            let meta = src
                .get("metadata")
                .map(|m| m.to_string())
                .unwrap_or_else(|| "{}".to_string());
            conn.execute(
                "INSERT INTO mastery_topic_sources \
                 (source_id, path_id, kind, external_id, label, excerpt, position, available, metadata_json, created_at) \
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, 1, ?8, ?9)",
                params![sid, path_id, kind, ext_id, label, excerpt, pos as i64, meta, now],
            )
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        }
        Ok(json!({ "sources": load_topic_sources(&conn, &path_id) }))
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

pub async fn mastery_get_review_settings_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    path_id: String,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_mastery_db(&mastery_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some((state, rev, _, _)) =
            load_path_row(&conn, &path_id).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Err((StatusCode::NOT_FOUND, "Mastery topic not found".to_string()));
        };
        let settings = state.get("review_settings").cloned().unwrap_or_else(
            || json!({ "enabled": true, "daily_limit": 20, "strategy_id": "balanced" }),
        );
        Ok(json!({ "path_id": path_id, "revision": rev, "review_settings": settings }))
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

pub async fn mastery_put_review_settings_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    path_id: String,
    payload: Value,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_mastery_db(&mastery_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some((mut state, rev, _, _)) =
            load_path_row(&conn, &path_id).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Err((StatusCode::NOT_FOUND, "Mastery topic not found".to_string()));
        };
        if let Some(obj) = state.as_object_mut() {
            obj.insert("review_settings".to_string(), payload.clone());
        }
        let next_rev = save_path_state(
            &conn,
            &path_id,
            &mut state,
            rev,
            "review_settings.updated",
            &payload,
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "path_id": path_id, "revision": next_rev, "review_settings": payload }))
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
pub struct BindReviewStrategyPayload {
    pub template_id: String,
}

pub async fn mastery_put_path_review_strategy_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    path_id: String,
    payload: BindReviewStrategyPayload,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_mastery_db(&mastery_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some((mut state, rev, _, _)) =
            load_path_row(&conn, &path_id).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Err((StatusCode::NOT_FOUND, "Mastery topic not found".to_string()));
        };
        let strategy = resolve_strategy(&conn, &payload.template_id).ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                "Review strategy not found".to_string(),
            )
        })?;
        if let Some(obj) = state.as_object_mut() {
            obj.insert("review_strategy".to_string(), strategy.clone());
        }
        let next_rev = save_path_state(
            &conn,
            &path_id,
            &mut state,
            rev,
            "review_strategy.bound",
            &json!({ "template_id": payload.template_id }),
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "path_id": path_id, "revision": next_rev, "review_strategy": strategy }))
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
pub struct PutMapPayload {
    pub modules: Vec<Value>,
}

pub async fn mastery_put_map_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    path_id: String,
    payload: PutMapPayload,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_mastery_db(&mastery_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some((mut state, rev, _, _)) =
            load_path_row(&conn, &path_id).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Err((StatusCode::NOT_FOUND, "Mastery topic not found".to_string()));
        };
        if let Some(obj) = state.as_object_mut() {
            obj.insert("modules".to_string(), Value::Array(payload.modules));
        }
        let next_rev = save_path_state(
            &conn,
            &path_id,
            &mut state,
            rev,
            "path.modules_revision_committed",
            &json!({}),
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let summary = build_map_summary(&path_id, &state);
        Ok(json!({
            "path_id": path_id,
            "path_revision": next_rev,
            "map": summary,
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
pub struct OverrideObjectivePayload {
    pub status: Option<String>,
    pub mastery: Option<f64>,
}

pub async fn mastery_override_objective_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    path_id: String,
    kp_id: String,
    payload: OverrideObjectivePayload,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_mastery_db(&mastery_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some((mut state, rev, _, _)) =
            load_path_row(&conn, &path_id).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Err((StatusCode::NOT_FOUND, "Mastery topic not found".to_string()));
        };
        let mut updated = false;
        if let Some(mods) = state.get_mut("modules").and_then(Value::as_array_mut) {
            for m in mods {
                if let Some(kps) = m.get_mut("knowledge_points").and_then(Value::as_array_mut) {
                    for kp in kps {
                        if kp.get("id").and_then(Value::as_str) == Some(kp_id.as_str())
                            && let Some(obj) = kp.as_object_mut()
                        {
                            if let Some(ref st) = payload.status {
                                obj.insert("status".to_string(), Value::String(st.clone()));
                                if payload.mastery.is_none() {
                                    let inferred = match st.as_str() {
                                        "mastered" => 1.0,
                                        "learning" => 0.5,
                                        _ => 0.0,
                                    };
                                    obj.insert("mastery".to_string(), json!(inferred));
                                }
                            }
                            if let Some(val) = payload.mastery {
                                let clamped = val.clamp(0.0, 1.0);
                                obj.insert("mastery".to_string(), json!(clamped));
                                if payload.status.is_none() {
                                    let st = if clamped >= 0.8 {
                                        "mastered"
                                    } else if clamped > 0.0 {
                                        "learning"
                                    } else {
                                        "new"
                                    };
                                    obj.insert("status".to_string(), Value::String(st.to_string()));
                                }
                            }
                            updated = true;
                        }
                    }
                }
            }
        }
        if !updated {
            return Err((StatusCode::NOT_FOUND, "Objective not found".to_string()));
        }
        let next_rev = save_path_state(
            &conn,
            &path_id,
            &mut state,
            rev,
            "mastery.assessed",
            &json!({ "knowledge_point_id": kp_id, "override": true }),
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({
            "path_id": path_id,
            "knowledge_point_id": kp_id,
            "path_revision": next_rev,
            "map": build_map_summary(&path_id, &state),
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

pub async fn mastery_list_sessions_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    path_id: String,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_mastery_db(&mastery_dir)?;
        let mut stmt = conn
            .prepare(
                "SELECT session_id, created_at, last_seen_at FROM mastery_path_sessions \
                 WHERE path_id = ?1 ORDER BY last_seen_at DESC",
            )
            .map_err(|e| e.to_string())?;
        let sessions: Vec<Value> = stmt
            .query_map(params![path_id], |r| {
                Ok(json!({
                    "session_id": r.get::<_, String>(0)?,
                    "created_at": r.get::<_, f64>(1)?,
                    "last_seen_at": r.get::<_, f64>(2)?,
                }))
            })
            .map_err(|e| e.to_string())?
            .flatten()
            .collect();
        Ok(json!({ "path_id": path_id, "sessions": sessions }))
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
pub struct SessionModePayload {
    pub mode: String,
}

pub async fn mastery_put_session_mode_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    path_id: String,
    session_id: String,
    payload: SessionModePayload,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_mastery_db(&mastery_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some((mut state, rev, _, _)) =
            load_path_row(&conn, &path_id).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Err((StatusCode::NOT_FOUND, "Mastery topic not found".to_string()));
        };
        let now = now_ts();
        let _ = conn.execute(
            "INSERT INTO mastery_path_sessions(path_id, session_id, created_at, last_seen_at) \
             VALUES(?1, ?2, ?3, ?3) \
             ON CONFLICT(path_id, session_id) DO UPDATE SET last_seen_at = excluded.last_seen_at",
            params![path_id, session_id, now],
        );
        let modes = state
            .as_object_mut()
            .expect("obj")
            .entry("session_modes".to_string())
            .or_insert_with(|| json!({}));
        if let Some(map) = modes.as_object_mut() {
            map.insert(session_id.clone(), Value::String(payload.mode.clone()));
        }
        let next_rev = save_path_state(
            &conn,
            &path_id,
            &mut state,
            rev,
            "session.mode_updated",
            &json!({ "session_id": session_id, "mode": payload.mode }),
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({
            "path_id": path_id,
            "session_id": session_id,
            "mode": payload.mode,
            "revision": next_rev,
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

pub async fn mastery_ask_hint_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    path_id: String,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_mastery_db(&mastery_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some((state, _, _, _)) =
            load_path_row(&conn, &path_id).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Err((StatusCode::NOT_FOUND, "Mastery topic not found".to_string()));
        };
        let summary = build_map_summary(&path_id, &state);
        let next = &summary["next"];
        let hint = if let Some(kp_name) = next["knowledge_point_name"].as_str() {
            format!(
                "Walk me through '{kp_name}' with an intuitive example and a quick check question."
            )
        } else {
            format!(
                "Help me plan my next study step for '{}'.",
                summary["name"].as_str().unwrap_or(&path_id)
            )
        };
        Ok(json!({ "hint": hint, "next": next }))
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

// ── 2. Review Strategies CRUD ────────────────────────────────────────────

fn resolve_strategy(conn: &Connection, template_id: &str) -> Option<Value> {
    if let Some(preset) = builtin_strategies()
        .into_iter()
        .find(|s| s["template_id"].as_str() == Some(template_id))
    {
        return Some(preset);
    }
    conn.query_row(
        "SELECT strategy_json FROM mastery_review_strategies WHERE template_id = ?1",
        params![template_id],
        |r| r.get::<_, String>(0),
    )
    .optional()
    .ok()
    .flatten()
    .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
}

pub async fn mastery_list_review_strategies_handler(
    paths: RuntimePaths,
    user: CurrentUser,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_mastery_db(&mastery_dir)?;
        let mut strategies = builtin_strategies();
        let mut stmt = conn
            .prepare("SELECT strategy_json FROM mastery_review_strategies ORDER BY created_at DESC")
            .map_err(|e| e.to_string())?;
        for raw in stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| e.to_string())?
            .flatten()
        {
            if let Ok(val) = serde_json::from_str::<Value>(&raw) {
                strategies.push(val);
            }
        }
        Ok(json!({ "strategies": strategies }))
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
pub struct ReviewStrategyPayload {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_retention")]
    pub desired_retention: f64,
    #[serde(default = "default_intervals")]
    pub intervals: Vec<f64>,
}

fn default_retention() -> f64 {
    0.9
}
fn default_intervals() -> Vec<f64> {
    vec![1.0, 3.0, 7.0, 14.0, 30.0]
}

pub async fn mastery_create_review_strategy_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ReviewStrategyPayload,
) -> Response {
    let name = payload.name.trim().to_string();
    if name.is_empty() || name.chars().count() > 80 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Strategy name must be 1 to 80 characters.",
        );
    }
    if !(0.5..=0.99).contains(&payload.desired_retention) || payload.intervals.is_empty() {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Invalid retention target or empty intervals.",
        );
    }
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_mastery_db(&mastery_dir)?;
        let now = now_ts();
        let tid = format!("custom-{}", &Uuid::new_v4().simple().to_string()[..12]);
        let strat = json!({
            "template_id": tid,
            "name": name,
            "description": payload.description.trim(),
            "desired_retention": payload.desired_retention,
            "intervals": payload.intervals,
            "builtin": false,
            "created_at": now,
            "updated_at": now,
        });
        conn.execute(
            "INSERT INTO mastery_review_strategies(template_id, strategy_json, created_at, updated_at) \
             VALUES(?1, ?2, ?3, ?3)",
            params![tid, strat.to_string(), now],
        )
        .map_err(|e| e.to_string())?;
        Ok(strat)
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

pub async fn mastery_get_review_strategy_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    template_id: String,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Option<Value>, String> {
        let conn = open_mastery_db(&mastery_dir)?;
        Ok(resolve_strategy(&conn, &template_id))
    })
    .await;

    match res {
        Ok(Ok(Some(val))) => Json(val).into_response(),
        Ok(Ok(None)) => err_resp(StatusCode::NOT_FOUND, "Review strategy not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn mastery_put_review_strategy_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    template_id: String,
    payload: ReviewStrategyPayload,
) -> Response {
    if BUILTIN_STRATEGY_IDS.contains(&template_id.as_str()) {
        return err_resp(
            StatusCode::FORBIDDEN,
            "Built-in preset strategies cannot be edited",
        );
    }
    let name = payload.name.trim().to_string();
    if name.is_empty() || name.chars().count() > 80 {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid strategy name.");
    }
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_mastery_db(&mastery_dir)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(existing) = resolve_strategy(&conn, &template_id) else {
            return Err((StatusCode::NOT_FOUND, "Review strategy not found".to_string()));
        };
        let now = now_ts();
        let created_at = existing
            .get("created_at")
            .and_then(Value::as_f64)
            .unwrap_or(now);
        let updated = json!({
            "template_id": template_id,
            "name": name,
            "description": payload.description.trim(),
            "desired_retention": payload.desired_retention,
            "intervals": payload.intervals,
            "builtin": false,
            "created_at": created_at,
            "updated_at": now,
        });
        conn.execute(
            "UPDATE mastery_review_strategies SET strategy_json = ?1, updated_at = ?2 WHERE template_id = ?3",
            params![updated.to_string(), now, template_id],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(updated)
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
pub struct DuplicateStrategyPayload {
    #[serde(default)]
    pub name: String,
}

pub async fn mastery_duplicate_review_strategy_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    template_id: String,
    payload: DuplicateStrategyPayload,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_mastery_db(&mastery_dir)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(source) = resolve_strategy(&conn, &template_id) else {
            return Err((StatusCode::NOT_FOUND, "Review strategy not found".to_string()));
        };
        let now = now_ts();
        let tid = format!("custom-{}", &Uuid::new_v4().simple().to_string()[..12]);
        let copy_name = if payload.name.trim().is_empty() {
            format!("{} (copy)", source["name"].as_str().unwrap_or("Strategy"))
        } else {
            payload.name.trim().to_string()
        };
        let copy = json!({
            "template_id": tid,
            "name": copy_name,
            "description": source["description"],
            "desired_retention": source["desired_retention"],
            "intervals": source["intervals"],
            "builtin": false,
            "created_at": now,
            "updated_at": now,
        });
        conn.execute(
            "INSERT INTO mastery_review_strategies(template_id, strategy_json, created_at, updated_at) \
             VALUES(?1, ?2, ?3, ?3)",
            params![tid, copy.to_string(), now],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(copy)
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

pub async fn mastery_delete_review_strategy_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    template_id: String,
) -> Response {
    if BUILTIN_STRATEGY_IDS.contains(&template_id.as_str()) {
        return err_resp(
            StatusCode::FORBIDDEN,
            "Built-in preset strategies cannot be deleted",
        );
    }
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<bool, String> {
        let conn = open_mastery_db(&mastery_dir)?;
        let n = conn
            .execute(
                "DELETE FROM mastery_review_strategies WHERE template_id = ?1",
                params![template_id],
            )
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    })
    .await;

    match res {
        Ok(Ok(true)) => Json(json!({ "deleted": true })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Review strategy not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 3. Progress Map / Board / Objectives / Events / Init / Patch / Delete ─

pub async fn mastery_progress_map_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_mastery_db(&mastery_dir)?;
        let (state, rev) = match load_path_row(&conn, &book_id)? {
            Some((s, r, _, _)) => (s, r),
            None => (default_progress_state(&book_id, &book_id, Vec::new()), 0),
        };
        let summary = build_map_summary(&book_id, &state);
        Ok(json!({
            "book_id": book_id,
            "name": summary["name"],
            "path_revision": rev,
            "next": summary["next"],
            "map": summary,
        }))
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

pub async fn mastery_progress_board_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_mastery_db(&mastery_dir)?;
        let (state, rev) = match load_path_row(&conn, &book_id)? {
            Some((s, r, _, _)) => (s, r),
            None => (default_progress_state(&book_id, &book_id, Vec::new()), 0),
        };
        let summary = build_map_summary(&book_id, &state);
        let mut due_by_kp: HashMap<String, Value> = HashMap::new();
        if let Some(rq) = state.get("review_queue").and_then(Value::as_array) {
            for item in rq {
                if let Some(kpid) = item.get("knowledge_point_id").and_then(Value::as_str) {
                    due_by_kp.insert(
                        kpid.to_string(),
                        item.get("due_at").cloned().unwrap_or(Value::Null),
                    );
                }
            }
        }
        let mut cards = Vec::new();
        let mut modules = Vec::new();
        if let Some(mods) = summary["modules"].as_array() {
            for m in mods {
                let mut m_cards = Vec::new();
                if let Some(kps) = m["knowledge_points"].as_array() {
                    for (row_idx, kp) in kps.iter().enumerate() {
                        let kpid = kp["id"].as_str().unwrap_or("");
                        let card = json!({
                            "id": kpid,
                            "name": kp["name"],
                            "type": kp["type"],
                            "module_id": m["id"],
                            "module_name": m["name"],
                            "status": kp["status"],
                            "mastery_level": kp["mastery"],
                            "next_review_at": due_by_kp.get(kpid).cloned().unwrap_or(Value::Null),
                            "position": { "column": m["order"], "row": row_idx },
                        });
                        cards.push(card.clone());
                        m_cards.push(card);
                    }
                }
                modules.push(json!({
                    "id": m["id"],
                    "name": m["name"],
                    "order": m["order"],
                    "mastered": m["mastered"],
                    "total": m["total"],
                    "cards": m_cards,
                }));
            }
        }
        Ok(json!({
            "book_id": book_id,
            "name": summary["name"],
            "path_revision": rev,
            "cards": cards,
            "modules": modules,
        }))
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

pub async fn mastery_progress_objective_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    kp_id: String,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_mastery_db(&mastery_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some((state, rev, _, _)) =
            load_path_row(&conn, &book_id).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Err((
                StatusCode::NOT_FOUND,
                "Mastery progress not found".to_string(),
            ));
        };
        let mut found = None;
        if let Some(mods) = state.get("modules").and_then(Value::as_array) {
            for m in mods {
                if let Some(kps) = m.get("knowledge_points").and_then(Value::as_array) {
                    for kp in kps {
                        if kp.get("id").and_then(Value::as_str) == Some(kp_id.as_str()) {
                            found = Some(kp.clone());
                            break;
                        }
                    }
                }
            }
        }
        let Some(objective) = found else {
            return Err((StatusCode::NOT_FOUND, "Objective not found".to_string()));
        };
        let mut evidence = Vec::new();
        if let Ok(mut stmt) = conn.prepare(
            "SELECT evidence_json FROM mastery_learning_evidence \
             WHERE path_id = ?1 AND knowledge_point_id = ?2 ORDER BY timestamp DESC LIMIT 50",
        ) && let Ok(rows) = stmt.query_map(params![book_id, kp_id], |r| r.get::<_, String>(0))
        {
            for raw in rows.flatten() {
                if let Ok(v) = serde_json::from_str::<Value>(&raw) {
                    evidence.push(v);
                }
            }
        }
        Ok(json!({
            "book_id": book_id,
            "path_revision": rev,
            "objective": objective,
            "evidence": evidence,
            "evidence_count": evidence.len(),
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

pub async fn mastery_progress_events_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_mastery_db(&mastery_dir)?;
        let mut stmt = conn
            .prepare(
                "SELECT id, revision, event_type, payload_json, session_id, turn_id, created_at \
                 FROM mastery_events WHERE path_id = ?1 ORDER BY id DESC LIMIT 100",
            )
            .map_err(|e| e.to_string())?;
        let events: Vec<Value> = stmt
            .query_map(params![book_id], |r| {
                let raw: String = r.get(3)?;
                Ok(json!({
                    "id": r.get::<_, i64>(0)?,
                    "revision": r.get::<_, i64>(1)?,
                    "event_type": r.get::<_, String>(2)?,
                    "payload": serde_json::from_str::<Value>(&raw).unwrap_or_else(|_| json!({})),
                    "session_id": r.get::<_, String>(4)?,
                    "turn_id": r.get::<_, String>(5)?,
                    "created_at": r.get::<_, f64>(6)?,
                }))
            })
            .map_err(|e| e.to_string())?
            .flatten()
            .collect();
        Ok(json!({ "book_id": book_id, "events": events }))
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

pub async fn mastery_progress_init_modules_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    payload: PutMapPayload,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_mastery_db(&mastery_dir)?;
        let now = now_ts();
        if let Some((mut state, rev, _, _)) = load_path_row(&conn, &book_id)? {
            if let Some(obj) = state.as_object_mut() {
                obj.insert("modules".to_string(), Value::Array(payload.modules));
            }
            let next_rev = save_path_state(
                &conn,
                &book_id,
                &mut state,
                rev,
                "path.modules_initialized",
                &json!({}),
            )?;
            Ok(json!({ "book_id": book_id, "revision": next_rev, "progress": state }))
        } else {
            let state = default_progress_state(&book_id, &book_id, payload.modules);
            conn.execute(
                "INSERT INTO mastery_paths(path_id, state_json, revision, created_at, updated_at, owner_session_id) \
                 VALUES(?1, ?2, 1, ?3, ?3, '')",
                params![book_id, state.to_string(), now],
            )
            .map_err(|e| e.to_string())?;
            emit_mastery_event(&conn, &book_id, 1, "path.created", &json!({}));
            Ok(json!({ "book_id": book_id, "revision": 1, "progress": state }))
        }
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

pub async fn mastery_progress_patch_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    patch: Map<String, Value>,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_mastery_db(&mastery_dir)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some((mut state, rev, _, _)) = load_path_row(&conn, &book_id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Err((StatusCode::NOT_FOUND, "Mastery progress not found".to_string()));
        };
        if let Some(obj) = state.as_object_mut() {
            for (k, v) in &patch {
                if !matches!(k.as_str(), "book_id" | "version") {
                    obj.insert(k.clone(), v.clone());
                }
            }
        }
        let now = now_ts();
        if let Some(goal) = patch.get("goal").and_then(Value::as_str) {
            let _ = conn.execute(
                "UPDATE mastery_topic_meta SET goal = ?1, updated_at = ?2 WHERE path_id = ?3",
                params![goal, now, book_id],
            );
        }
        if let Some(desc) = patch.get("description").and_then(Value::as_str) {
            let _ = conn.execute(
                "UPDATE mastery_topic_meta SET description = ?1, updated_at = ?2 WHERE path_id = ?3",
                params![desc, now, book_id],
            );
        }
        if let Some(emoji) = patch.get("emoji").and_then(Value::as_str) {
            let _ = conn.execute(
                "UPDATE mastery_topic_meta SET emoji = ?1, updated_at = ?2 WHERE path_id = ?3",
                params![emoji, now, book_id],
            );
        }
        let next_rev = save_path_state(&conn, &book_id, &mut state, rev, "path.updated", &Value::Object(patch))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "book_id": book_id, "revision": next_rev, "progress": state }))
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

pub async fn mastery_progress_delete_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let book_id_q = book_id.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<bool, String> {
        let conn = open_mastery_db(&mastery_dir)?;
        let n = conn
            .execute(
                "DELETE FROM mastery_paths WHERE path_id = ?1",
                params![book_id_q],
            )
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    })
    .await;

    match res {
        Ok(Ok(true)) => Json(json!({ "deleted": true, "book_id": book_id })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Mastery progress not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn mastery_progress_skip_question_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_mastery_db(&mastery_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some((mut state, rev, _, _)) =
            load_path_row(&conn, &book_id).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Err((
                StatusCode::NOT_FOUND,
                "Mastery progress not found".to_string(),
            ));
        };
        if let Some(obj) = state.as_object_mut() {
            obj.insert("pending_question".to_string(), Value::Null);
        }
        let _ = conn.execute(
            "UPDATE mastery_interactions SET status = 'abandoned', updated_at = ?1 \
             WHERE path_id = ?2 AND status IN ('registered', 'awaiting_input', 'answered')",
            params![now_ts(), book_id],
        );
        let next_rev = save_path_state(
            &conn,
            &book_id,
            &mut state,
            rev,
            "question.skipped",
            &json!({}),
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "book_id": book_id, "revision": next_rev, "skipped": true }))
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

pub async fn mastery_progress_redo_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
) -> Response {
    let mastery_dir = paths.mastery_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_mastery_db(&mastery_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some((mut state, rev, _, _)) =
            load_path_row(&conn, &book_id).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Err((
                StatusCode::NOT_FOUND,
                "Mastery progress not found".to_string(),
            ));
        };
        if let Some(mods) = state.get_mut("modules").and_then(Value::as_array_mut) {
            for m in mods {
                if let Some(kps) = m.get_mut("knowledge_points").and_then(Value::as_array_mut) {
                    for kp in kps {
                        if let Some(obj) = kp.as_object_mut() {
                            obj.insert("status".to_string(), Value::String("new".to_string()));
                            obj.insert("mastery".to_string(), json!(0.0));
                        }
                    }
                }
            }
        }
        if let Some(obj) = state.as_object_mut() {
            obj.insert("review_queue".to_string(), json!([]));
            obj.insert("pending_question".to_string(), Value::Null);
        }
        let next_rev = save_path_state(&conn, &book_id, &mut state, rev, "path.reset", &json!({}))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "book_id": book_id, "revision": next_rev, "progress": state }))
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
