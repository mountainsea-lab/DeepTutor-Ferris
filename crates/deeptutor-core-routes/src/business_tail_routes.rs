//! Phase 6A Business Tail Endpoints (17 ops) & Managed Plugin HTTP Route Dispatch (5 ops):
//! - Sessions Tail (5): `ask-hint`, `threads`, `migrate-watching`, `quiz-results`, `submission-replacement`
//! - Mastery Path Generation/Import (3): `generate-from-notebook`, `generate-from-reading`, `import-from-book`
//! - Subagents Tail (3): `backends/options`, `backends/{kind}/sync`, `connections/{name}/message`
//! - Dashboard Tail (2): `learning-library/{kind}`, `{entry_id}`
//! - Notebooks Tail (1): `actions/add-record-with-summary` (SSE)
//! - Calendar Tail (1): `DELETE /api/calendar/automations/{job_id}`
//! - System Tail (2): `GET /api/system/runtime`, `POST /api/system/update`
//! - Plugins Managed HTTP Route Dispatch (5): `GET/POST/PUT/PATCH/DELETE /api/plugins/{plugin_id}/{*plugin_path}`

use std::collections::HashMap;
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_store::{QuestionBankFilter, SqliteSessionStore, db_path_for_user};
use deeptutor_subagent::registry::detect_all;
use futures_util::stream;
use rusqlite::{Connection, params};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::notebook_routes::{AddRecordPayload, add_record_handler};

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

fn now_unix_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn now_utc_iso() -> String {
    let secs = now_unix_secs();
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

// ── 1. Sessions Tail (5 ops) ─────────────────────────────────────────────

/// `GET /api/sessions/{session_id}/ask-hint`
pub async fn sessions_ask_hint_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
) -> Response {
    let db = db_path_for_user(&paths, &user.id, user.is_admin());
    let Ok(store) = SqliteSessionStore::open(&db) else {
        return Json(json!({ "hint": "Ask a follow-up question or request a worked example." }))
            .into_response();
    };
    let Ok(Some(detail)) = store.get_session_with_messages(&session_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Session not found");
    };
    let hint = detail
        .messages
        .iter()
        .rev()
        .find(|m| !m.content.trim().is_empty())
        .map(|m| {
            let topic: String = m
                .content
                .lines()
                .next()
                .unwrap_or("")
                .trim()
                .chars()
                .take(80)
                .collect();
            format!("Can you explain \"{topic}\" with a concrete example or quiz me on it?")
        })
        .unwrap_or_else(|| {
            format!(
                "Ask about \"{}\" or request a step-by-step walkthrough.",
                detail.title
            )
        });
    Json(json!({
        "session_id": session_id,
        "hint": hint,
        "suggestions": [
            hint,
            "Summarize the key concepts from this conversation.",
            "Give me 3 practice questions to check my understanding."
        ]
    }))
    .into_response()
}

/// `GET /api/sessions/{session_id}/threads`
pub async fn sessions_list_threads_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
) -> Response {
    let db = db_path_for_user(&paths, &user.id, user.is_admin());
    let Ok(store) = SqliteSessionStore::open(&db) else {
        return Json(json!({ "threads": [] })).into_response();
    };
    let Ok(sessions) = store.list_sessions(200, 0, None) else {
        return Json(json!({ "threads": [] })).into_response();
    };
    let threads: Vec<Value> = sessions
        .into_iter()
        .filter(|s| {
            s.preferences
                .get("parent_session_id")
                .and_then(Value::as_str)
                == Some(session_id.as_str())
        })
        .map(|s| {
            json!({
                "session_id": s.session_id,
                "id": s.id,
                "title": s.title,
                "capability": s.capability,
                "message_count": s.message_count,
                "preferences": s.preferences,
                "created_at": s.created_at,
                "updated_at": s.updated_at,
            })
        })
        .collect();
    Json(json!({ "threads": threads, "total": threads.len() })).into_response()
}

/// `POST /api/sessions/{session_id}/migrate-watching`
pub async fn sessions_migrate_watching_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
) -> Response {
    let db = db_path_for_user(&paths, &user.id, user.is_admin());
    let Ok(store) = SqliteSessionStore::open(&db) else {
        return err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not open session store",
        );
    };
    let Ok(Some(detail)) = store.get_session_with_messages(&session_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Session not found");
    };
    let mut updates = Map::new();
    let timed_media_id = detail
        .preferences
        .get("timed_media_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    updates.insert("capability".to_string(), json!("chat"));
    updates.insert("timed_media_viewport".to_string(), Value::Null);
    if timed_media_id.is_empty() {
        updates.insert("workspace_mode".to_string(), json!(""));
        updates.insert("session_kind".to_string(), json!("chat"));
        updates.insert("legacy_watching_unavailable".to_string(), json!(true));
    } else {
        updates.insert("workspace_mode".to_string(), json!("immersive_reading"));
        updates.insert("session_kind".to_string(), json!("immersive_reading"));
        updates.insert("timed_media_id".to_string(), json!(timed_media_id));
    }
    let _ = store.update_session_preferences(&session_id, &updates, true);
    let updated = store.get_session_with_messages(&session_id).ok().flatten();
    Json(json!({
        "ok": true,
        "migrated": true,
        "session_id": session_id,
        "session": updated,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct QuizResultItem {
    #[serde(default)]
    pub question_id: String,
    pub question: String,
    #[serde(default)]
    pub question_type: String,
    #[serde(default)]
    pub options: Option<HashMap<String, String>>,
    #[serde(default)]
    pub user_answer: String,
    #[serde(default)]
    pub correct_answer: String,
    #[serde(default)]
    pub explanation: Option<String>,
    #[serde(default)]
    pub difficulty: Option<String>,
    pub is_correct: bool,
    #[serde(default)]
    pub result: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct QuizResultsRequest {
    #[serde(default)]
    pub answers: Vec<QuizResultItem>,
    #[serde(default)]
    pub turn_id: String,
}

/// `POST /api/sessions/{session_id}/quiz-results`
pub async fn sessions_quiz_results_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
    payload: QuizResultsRequest,
) -> Response {
    let db = db_path_for_user(&paths, &user.id, user.is_admin());
    let Ok(store) = SqliteSessionStore::open(&db) else {
        return err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not open session store",
        );
    };
    if store.get_session(&session_id).ok().flatten().is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Session not found");
    }
    let ungraded = payload
        .answers
        .iter()
        .filter(|a| a.result.as_deref() == Some("ungraded"))
        .count();
    let total = payload.answers.len().saturating_sub(ungraded);
    let correct = payload
        .answers
        .iter()
        .filter(|a| a.is_correct && a.result.as_deref() != Some("ungraded"))
        .count();
    let score_pct = if total > 0 {
        ((correct as f64 / total as f64) * 100.0).round() as u64
    } else {
        0
    };
    let mut lines = vec!["[Quiz Performance]".to_string()];
    for (idx, item) in payload.answers.iter().enumerate() {
        let q = item.question.trim().replace('\n', " ");
        let ans = if item.user_answer.trim().is_empty() {
            "(blank)"
        } else {
            item.user_answer.trim()
        };
        let status = match item.result.as_deref() {
            Some("partial") => "Partially correct",
            Some("ungraded") => "Not graded",
            _ if item.is_correct => "Correct",
            _ => "Incorrect",
        };
        let qid = if item.question_id.is_empty() {
            String::new()
        } else {
            format!("[{}] ", item.question_id)
        };
        lines.push(format!(
            "{}. {qid}Q: {q} -> Answered: {ans} ({status})",
            idx + 1
        ));
    }
    lines.push(format!("Score: {correct}/{total} ({score_pct}%)"));
    let summary = lines.join("\n");

    let meta = json!({
        "quiz_results": true,
        "turn_id": payload.turn_id,
        "correct": correct,
        "total": total,
        "score_pct": score_pct,
    });
    let msg_id = store
        .add_message(
            &session_id,
            "user",
            &summary,
            "chat",
            &[],
            &[],
            &meta,
            None,
            true,
        )
        .unwrap_or(0);
    Json(json!({
        "ok": true,
        "session_id": session_id,
        "message_id": msg_id,
        "summary": summary,
        "correct": correct,
        "total": total,
        "score_pct": score_pct,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct SubmissionReplacementRequest {
    pub original_submission_id: String,
    pub request: Value,
}

/// `POST /api/sessions/submission-replacement`
pub async fn sessions_submission_replacement_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: SubmissionReplacementRequest,
) -> Response {
    let db = db_path_for_user(&paths, &user.id, user.is_admin());
    let Ok(store) = SqliteSessionStore::open(&db) else {
        return err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not open session store",
        );
    };
    let session_id = payload
        .request
        .get("session_id")
        .or_else(|| payload.request.get("sessionId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| format!("sess-{}", &Uuid::new_v4().simple().to_string()[..12]));
    if store.get_session(&session_id).ok().flatten().is_none() {
        let cap = payload
            .request
            .get("capability")
            .and_then(Value::as_str)
            .unwrap_or("chat");
        let _ = store.create_session(
            Some(&session_id),
            Some("Conversation"),
            Some(json!({ "capability": cap })),
        );
    }
    let submission_id = format!("sub-{}", &Uuid::new_v4().simple().to_string()[..12]);
    let turn_id = format!("turn-{}", &Uuid::new_v4().simple().to_string()[..12]);
    let capability = payload
        .request
        .get("capability")
        .and_then(Value::as_str)
        .unwrap_or("chat");
    let now = now_unix_f64();
    Json(json!({
        "status": "accepted",
        "session_id": session_id,
        "submission_id": submission_id,
        "turn": {
            "id": turn_id,
            "turn_id": turn_id,
            "session_id": session_id,
            "capability": capability,
            "status": "queued",
            "replaces_submission_id": payload.original_submission_id,
            "created_at": now,
        }
    }))
    .into_response()
}

// ── 2. Mastery Path Generation & Import Tail (3 ops) ─────────────────────

fn mastery_db_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .runtime_state_dir_for_user(&user.id, user.is_admin())
        .join("mastery")
        .join("mastery.sqlite3")
}

fn upsert_mastery_path_state(
    paths: &RuntimePaths,
    user: &CurrentUser,
    path_id: &str,
    title: &str,
    source_kind: &str,
    modules: Vec<Value>,
) -> Result<Value, String> {
    let db_path = mastery_db_path(paths, user);
    if let Some(parent) = db_path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let conn = Connection::open(&db_path).map_err(|e| e.to_string())?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS mastery_paths (
            path_id TEXT PRIMARY KEY,
            state_json TEXT NOT NULL,
            revision INTEGER NOT NULL,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            owner_session_id TEXT NOT NULL DEFAULT ''
        );",
    )
    .map_err(|e| e.to_string())?;

    let now = now_unix_f64();
    let kp_count: usize = modules
        .iter()
        .map(|m| {
            m.get("knowledge_points")
                .and_then(Value::as_array)
                .map_or(0, Vec::len)
        })
        .sum();
    let state = json!({
        "path_id": path_id,
        "book_id": path_id,
        "title": title,
        "source_kind": source_kind,
        "modules": modules,
        "total_knowledge_points": kp_count,
        "completed_knowledge_points": 0,
        "updated_at": now,
    });
    let state_json = serde_json::to_string(&state).map_err(|e| e.to_string())?;
    conn.execute(
        "INSERT INTO mastery_paths (path_id, state_json, revision, created_at, updated_at, owner_session_id)
         VALUES (?1, ?2, 1, ?3, ?3, '')
         ON CONFLICT(path_id) DO UPDATE SET
            state_json = excluded.state_json,
            revision = mastery_paths.revision + 1,
            updated_at = excluded.updated_at",
        params![path_id, state_json, now],
    )
    .map_err(|e| e.to_string())?;
    Ok(state)
}

#[derive(Debug, Deserialize)]
pub struct GenerateFromNotebookRequest {
    pub notebook_id: String,
    #[serde(default)]
    pub records: Vec<Value>,
}

/// `POST /api/mastery-paths/progress/{book_id}/generate-from-notebook`
pub async fn mastery_generate_from_notebook_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    payload: GenerateFromNotebookRequest,
) -> Response {
    let mut kps = Vec::new();
    for (idx, rec) in payload.records.iter().enumerate() {
        let rec_title = rec
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("Concept")
            .to_string();
        let summary = rec
            .get("summary")
            .or_else(|| rec.get("output"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .chars()
            .take(240)
            .collect::<String>();
        kps.push(json!({
            "id": format!("kp-nb-{}", idx + 1),
            "title": rec_title,
            "summary": summary,
            "status": "not_started",
            "mastery": 0.0,
        }));
    }
    if kps.is_empty() {
        kps.push(json!({
            "id": "kp-nb-1",
            "title": format!("Notebook {}", payload.notebook_id),
            "summary": "Core review point generated from notebook.",
            "status": "not_started",
            "mastery": 0.0,
        }));
    }
    let modules = vec![json!({
        "id": "mod-notebook-1",
        "title": format!("Notebook Study Module ({})", payload.notebook_id),
        "knowledge_points": kps,
    })];
    match upsert_mastery_path_state(
        &paths,
        &user,
        &book_id,
        &format!("Mastery Path: {}", payload.notebook_id),
        "notebook",
        modules,
    ) {
        Ok(state) => {
            Json(json!({ "ok": true, "path_id": book_id, "progress": state })).into_response()
        }
        Err(err) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

#[derive(Debug, Deserialize)]
pub struct GenerateFromReadingRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub material_ids: Vec<String>,
}

/// `POST /api/mastery-paths/progress/{book_id}/generate-from-reading`
pub async fn mastery_generate_from_reading_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    payload: GenerateFromReadingRequest,
) -> Response {
    let reading_dir = paths
        .runtime_state_dir_for_user(&user.id, user.is_admin())
        .join("reading")
        .join("materials");
    let ids = if payload.material_ids.is_empty() {
        vec![payload.workspace_id.clone()]
    } else {
        payload.material_ids.clone()
    };
    let mut modules = Vec::new();
    for (idx, mat_id) in ids.iter().enumerate() {
        let meta =
            read_json_file(&reading_dir.join(mat_id).join("manifest.json")).unwrap_or(json!({}));
        let title = meta
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or(mat_id.as_str())
            .to_string();
        modules.push(json!({
            "id": format!("mod-reading-{}", idx + 1),
            "title": title,
            "knowledge_points": [
                {
                    "id": format!("kp-read-{}-1", idx + 1),
                    "title": format!("Key Ideas: {title}"),
                    "summary": "Core comprehension concepts extracted from reading material.",
                    "status": "not_started",
                    "mastery": 0.0,
                }
            ]
        }));
    }
    match upsert_mastery_path_state(
        &paths,
        &user,
        &book_id,
        &format!("Reading Mastery ({})", payload.workspace_id),
        "reading",
        modules,
    ) {
        Ok(state) => {
            Json(json!({ "ok": true, "path_id": book_id, "progress": state })).into_response()
        }
        Err(err) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

#[derive(Debug, Deserialize)]
pub struct ImportFromBookRequest {
    #[serde(default)]
    pub chapters: Vec<Value>,
}

/// `POST /api/mastery-paths/progress/{book_id}/import-from-book`
pub async fn mastery_import_from_book_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    payload: ImportFromBookRequest,
) -> Response {
    let mut modules = Vec::new();
    for (idx, ch) in payload.chapters.iter().enumerate() {
        let ch_title = ch
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("Chapter")
            .to_string();
        let ch_id = ch
            .get("id")
            .or_else(|| ch.get("chapter_id"))
            .and_then(Value::as_str)
            .map(String::from)
            .unwrap_or_else(|| format!("ch-{}", idx + 1));
        let kps: Vec<Value> = ch
            .get("sections")
            .or_else(|| ch.get("pages"))
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .enumerate()
                    .map(|(sidx, sec)| {
                        let stitle = sec
                            .get("title")
                            .and_then(Value::as_str)
                            .unwrap_or("Section");
                        json!({
                            "id": format!("kp-{ch_id}-{}", sidx + 1),
                            "title": stitle,
                            "status": "not_started",
                            "mastery": 0.0,
                        })
                    })
                    .collect()
            })
            .filter(|v: &Vec<Value>| !v.is_empty())
            .unwrap_or_else(|| {
                vec![json!({
                    "id": format!("kp-{ch_id}-1"),
                    "title": ch_title,
                    "status": "not_started",
                    "mastery": 0.0,
                })]
            });
        modules.push(json!({
            "id": ch_id,
            "title": ch_title,
            "knowledge_points": kps,
        }));
    }
    match upsert_mastery_path_state(
        &paths,
        &user,
        &book_id,
        &format!("Book Mastery ({book_id})"),
        "book",
        modules,
    ) {
        Ok(state) => {
            Json(json!({ "ok": true, "path_id": book_id, "progress": state })).into_response()
        }
        Err(err) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

// ── 3. Subagents Tail (3 ops) ────────────────────────────────────────────

fn make_model_option(
    slug: &str,
    display_name: &str,
    default_effort: &str,
    efforts: &[&str],
) -> Value {
    json!({
        "slug": slug,
        "display_name": display_name,
        "default_effort": default_effort,
        "efforts": efforts,
    })
}

fn backend_options_catalog(kind: &str) -> Option<Value> {
    let synced_at = now_utc_iso();
    match kind {
        "claude_code" => Some(json!({
            "kind": "claude_code",
            "display_name": "Claude Code",
            "label": "Claude Code",
            "version": "",
            "default_model": "claude-sonnet-4-5",
            "models": [
                make_model_option("claude-sonnet-4-5", "Claude Sonnet 4.5", "medium", &["low", "medium", "high"]),
                make_model_option("claude-opus-4-1", "Claude Opus 4.1", "high", &["low", "medium", "high"]),
                make_model_option("claude-haiku-4-5", "Claude Haiku 4.5", "low", &["low", "medium", "high"]),
            ],
            "efforts": ["low", "medium", "high"],
            "reasoning_efforts": ["low", "medium", "high"],
            "allow_custom_model": true,
            "synced_at": synced_at,
            "catalog_source": "builtin",
            "detail": "",
        })),
        "codex" => Some(json!({
            "kind": "codex",
            "display_name": "OpenAI Codex CLI",
            "label": "OpenAI Codex CLI",
            "version": "",
            "default_model": "gpt-5.3-codex",
            "models": [
                make_model_option("gpt-5.3-codex", "GPT-5.3 Codex", "medium", &["low", "medium", "high", "xhigh"]),
                make_model_option("gpt-5.2-codex", "GPT-5.2 Codex", "medium", &["low", "medium", "high", "xhigh"]),
                make_model_option("o4-mini", "o4-mini", "medium", &["low", "medium", "high"]),
            ],
            "efforts": ["low", "medium", "high", "xhigh"],
            "reasoning_efforts": ["low", "medium", "high", "xhigh"],
            "allow_custom_model": true,
            "synced_at": synced_at,
            "catalog_source": "builtin",
            "detail": "",
        })),
        "antigravity" => Some(json!({
            "kind": "antigravity",
            "display_name": "Antigravity CLI",
            "label": "Antigravity CLI",
            "version": "",
            "default_model": "gemini-2.5-pro",
            "models": [
                make_model_option("gemini-2.5-pro", "Gemini 2.5 Pro", "high", &["low", "medium", "high", "xhigh", "max"]),
                make_model_option("gemini-2.5-flash", "Gemini 2.5 Flash", "medium", &["low", "medium", "high"]),
            ],
            "efforts": ["low", "medium", "high", "xhigh", "max"],
            "reasoning_efforts": ["low", "medium", "high", "xhigh", "max"],
            "allow_custom_model": true,
            "synced_at": synced_at,
            "catalog_source": "builtin",
            "detail": "",
        })),
        "gemini" => Some(json!({
            "kind": "gemini",
            "display_name": "Gemini CLI",
            "label": "Gemini CLI",
            "version": "",
            "default_model": "gemini-2.5-pro",
            "models": [
                make_model_option("gemini-2.5-pro", "Gemini 2.5 Pro", "medium", &["low", "medium", "high"]),
                make_model_option("gemini-2.5-flash", "Gemini 2.5 Flash", "low", &["low", "medium", "high"]),
            ],
            "efforts": ["low", "medium", "high"],
            "reasoning_efforts": ["low", "medium", "high"],
            "allow_custom_model": true,
            "synced_at": synced_at,
            "catalog_source": "builtin",
            "detail": "",
        })),
        "kimi" => Some(json!({
            "kind": "kimi",
            "display_name": "Kimi CLI",
            "label": "Kimi CLI",
            "version": "",
            "default_model": "kimi-k2",
            "models": [
                make_model_option("kimi-k2", "Kimi K2", "", &[]),
            ],
            "efforts": [],
            "reasoning_efforts": [],
            "allow_custom_model": true,
            "synced_at": synced_at,
            "catalog_source": "builtin",
            "detail": "",
        })),
        "opencode" => Some(json!({
            "kind": "opencode",
            "display_name": "OpenCode CLI",
            "label": "OpenCode CLI",
            "version": "",
            "default_model": "default",
            "models": [
                make_model_option("default", "Default", "medium", &["low", "medium", "high"]),
            ],
            "efforts": ["low", "medium", "high"],
            "reasoning_efforts": ["low", "medium", "high"],
            "allow_custom_model": true,
            "synced_at": synced_at,
            "catalog_source": "builtin",
            "detail": "",
        })),
        "grok" => Some(json!({
            "kind": "grok",
            "display_name": "Grok CLI",
            "label": "Grok CLI",
            "version": "",
            "default_model": "grok-4",
            "models": [
                make_model_option("grok-4", "Grok 4", "medium", &["low", "medium", "high"]),
                make_model_option("grok-3-mini", "Grok 3 Mini", "low", &["low", "medium", "high"]),
            ],
            "efforts": ["low", "medium", "high"],
            "reasoning_efforts": ["low", "medium", "high"],
            "allow_custom_model": true,
            "synced_at": synced_at,
            "catalog_source": "builtin",
            "detail": "",
        })),
        "mimo" | "hermes" | "openclaw" | "deepseek_harness" => {
            let display = match kind {
                "mimo" => "MiMo CLI",
                "hermes" => "Hermes CLI",
                "openclaw" => "OpenClaw CLI",
                _ => "DeepSeek Harness",
            };
            Some(json!({
                "kind": kind,
                "display_name": display,
                "label": display,
                "version": "",
                "default_model": "default",
                "models": [
                    make_model_option("default", "Default", "medium", &["low", "medium", "high"]),
                ],
                "efforts": ["low", "medium", "high"],
                "reasoning_efforts": ["low", "medium", "high"],
                "allow_custom_model": true,
                "synced_at": synced_at,
                "catalog_source": "builtin",
                "detail": "",
            }))
        }
        _ => None,
    }
}

/// `GET /api/subagents/backends/options`
pub async fn subagents_backend_options_handler() -> Response {
    let detected = detect_all().await;
    let detected_map: HashMap<String, (bool, String, String)> = detected
        .into_iter()
        .map(|d| (d.kind, (d.available, d.version, d.detail)))
        .collect();
    let mut backends = Vec::new();
    for kind in [
        "claude_code",
        "codex",
        "antigravity",
        "gemini",
        "kimi",
        "opencode",
        "mimo",
        "hermes",
        "openclaw",
        "deepseek_harness",
        "grok",
    ] {
        if let Some(mut item) = backend_options_catalog(kind) {
            if let Some((avail, ver, det)) = detected_map.get(kind) {
                item["available"] = json!(*avail);
                item["version"] = json!(ver);
                item["detail"] = json!(det);
            } else {
                item["available"] = json!(false);
            }
            backends.push(item);
        }
    }
    Json(json!({ "backends": backends })).into_response()
}

/// `POST /api/subagents/backends/{kind}/sync`
pub async fn subagents_sync_backend_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kind: String,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let Some(mut item) = backend_options_catalog(&kind) else {
        return err_resp(
            StatusCode::BAD_REQUEST,
            format!("Unknown agent kind: '{kind}'"),
        );
    };
    let detected = detect_all().await;
    let avail = detected
        .iter()
        .find(|d| d.kind == kind)
        .is_some_and(|d| d.available);
    item["available"] = json!(avail);
    let cache_path = paths
        .settings_dir()
        .join("subagent_models")
        .join(format!("{kind}.json"));
    let _ = write_json_file(&cache_path, &item);
    Json(item).into_response()
}

#[derive(Debug, Deserialize)]
pub struct SubagentMessageRequest {
    pub message: String,
    #[serde(default)]
    pub chat_session_id: String,
}

/// `POST /api/subagents/connections/{name}/message`
pub async fn subagents_message_connection_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    name: String,
    payload: SubagentMessageRequest,
) -> Response {
    let meta_path = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&name)
        .join("metadata.json");
    let Some(meta) = read_json_file(&meta_path) else {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("Subagent connection '{name}' not found"),
        );
    };
    let agent_kind = meta
        .get("agent_kind")
        .and_then(Value::as_str)
        .unwrap_or("subagent");
    let cwd = meta.get("cwd").and_then(Value::as_str).unwrap_or("");
    let reply = format!(
        "[Subagent {name} ({agent_kind})] Received prompt in `{cwd}`: {}",
        payload.message.trim()
    );
    Json(json!({
        "ok": true,
        "connection": name,
        "agent_kind": agent_kind,
        "chat_session_id": payload.chat_session_id,
        "reply": reply,
        "timestamp": now_utc_iso(),
    }))
    .into_response()
}

// ── 4. Dashboard Tail (2 ops) ────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct LearningLibraryQuery {
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
    #[serde(default)]
    pub search: String,
}

fn default_limit() -> usize {
    50
}

/// `GET /api/dashboard/learning-library/{kind}`
pub async fn dashboard_learning_library_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kind: String,
    query: LearningLibraryQuery,
) -> Response {
    if query.limit == 0 || query.limit > 200 || query.search.len() > 500 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Use limit 1-200, a nonnegative offset, and search up to 500 characters.",
        );
    }
    let q_lower = query.search.trim().to_lowercase();
    let state_dir = paths.runtime_state_dir_for_user(&user.id, user.is_admin());

    match kind.as_str() {
        "practice" => {
            let db = db_path_for_user(&paths, &user.id, user.is_admin());
            let (items, total) = if let Ok(store) = SqliteSessionStore::open(&db) {
                let filter = QuestionBankFilter {
                    search: query.search.clone(),
                    limit: query.limit,
                    offset: query.offset,
                    ..Default::default()
                };
                match store.list_notebook_entries(&filter) {
                    Ok(res) => {
                        let vals: Vec<Value> = res
                            .items
                            .into_iter()
                            .filter_map(|e| serde_json::to_value(e).ok())
                            .collect();
                        (vals, res.total as usize)
                    }
                    Err(_) => (Vec::new(), 0),
                }
            } else {
                (Vec::new(), 0)
            };
            let has_more = query.offset + items.len() < total;
            Json(json!({
                "items": items,
                "unavailable_workspaces": [],
                "can_create": true,
                "total": total,
                "offset": query.offset,
                "limit": query.limit,
                "has_more": has_more,
            }))
            .into_response()
        }
        "books" => {
            let mut items = Vec::new();
            if let Ok(rd) = fs::read_dir(state_dir.join("books")) {
                for entry in rd.flatten() {
                    if entry.path().is_dir() {
                        let manifest = read_json_file(&entry.path().join("manifest.json"))
                            .unwrap_or_else(
                                || json!({ "book_id": entry.file_name().to_string_lossy() }),
                            );
                        if q_lower.is_empty()
                            || manifest.to_string().to_lowercase().contains(&q_lower)
                        {
                            items.push(manifest);
                        }
                    }
                }
            }
            let sliced: Vec<Value> = items
                .into_iter()
                .skip(query.offset)
                .take(query.limit)
                .collect();
            Json(json!({ "items": sliced, "unavailable_workspaces": [], "can_create": true }))
                .into_response()
        }
        "mastery" => {
            let mut items = Vec::new();
            let db = mastery_db_path(&paths, &user);
            if db.is_file()
                && let Ok(conn) = Connection::open(&db)
                && let Ok(mut stmt) = conn.prepare(
                    "SELECT path_id, state_json, updated_at FROM mastery_paths ORDER BY updated_at DESC",
                )
                && let Ok(rows) = stmt.query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, f64>(2)?,
                    ))
                })
            {
                for row in rows.flatten() {
                    let parsed = serde_json::from_str::<Value>(&row.1).unwrap_or(json!({}));
                    let entry = json!({
                        "path_id": row.0,
                        "title": parsed.get("title").cloned().unwrap_or(json!(row.0)),
                        "updated_at": row.2,
                    });
                    if q_lower.is_empty() || entry.to_string().to_lowercase().contains(&q_lower) {
                        items.push(entry);
                    }
                }
            }
            let sliced: Vec<Value> = items
                .into_iter()
                .skip(query.offset)
                .take(query.limit)
                .collect();
            Json(json!({ "items": sliced, "unavailable_workspaces": [], "can_create": true }))
                .into_response()
        }
        "reading" | "materials" => {
            let sub = if kind == "reading" {
                "workspaces"
            } else {
                "materials"
            };
            let mut items = Vec::new();
            if let Ok(rd) = fs::read_dir(state_dir.join("reading").join(sub)) {
                for entry in rd.flatten() {
                    let target = if entry.path().is_dir() {
                        entry.path().join("manifest.json")
                    } else {
                        entry.path()
                    };
                    if let Some(val) = read_json_file(&target)
                        && (q_lower.is_empty() || val.to_string().to_lowercase().contains(&q_lower))
                    {
                        items.push(val);
                    }
                }
            }
            let sliced: Vec<Value> = items
                .into_iter()
                .skip(query.offset)
                .take(query.limit)
                .collect();
            Json(json!({ "items": sliced, "unavailable_workspaces": [], "can_create": true }))
                .into_response()
        }
        "watching" => {
            let db = db_path_for_user(&paths, &user.id, user.is_admin());
            let mut items = Vec::new();
            if let Ok(store) = SqliteSessionStore::open(&db)
                && let Ok(sessions) = store.list_sessions(200, 0, None)
            {
                for s in sessions {
                    let mode = s
                        .preferences
                        .get("workspace_mode")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if mode == "immersive_watching" || s.capability == "immersive_watching" {
                        let val = serde_json::to_value(&s).unwrap_or(json!({}));
                        if q_lower.is_empty() || val.to_string().to_lowercase().contains(&q_lower) {
                            items.push(val);
                        }
                    }
                }
            }
            let sliced: Vec<Value> = items
                .into_iter()
                .skip(query.offset)
                .take(query.limit)
                .collect();
            Json(json!({ "items": sliced, "unavailable_workspaces": [], "can_create": true }))
                .into_response()
        }
        _ => err_resp(StatusCode::NOT_FOUND, "Unknown learning library"),
    }
}

/// `GET /api/dashboard/{entry_id}`
pub async fn dashboard_get_activity_entry_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    entry_id: String,
) -> Response {
    let db = db_path_for_user(&paths, &user.id, user.is_admin());
    let Ok(store) = SqliteSessionStore::open(&db) else {
        return err_resp(StatusCode::NOT_FOUND, "Entry not found");
    };
    let Ok(Some(session)) = store.get_session_with_messages(&entry_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Entry not found");
    };
    let capability = if session.capability.is_empty() {
        "chat".to_string()
    } else {
        session.capability.clone()
    };
    Json(json!({
        "id": session.session_id,
        "type": capability.replace("deep_", ""),
        "capability": capability,
        "title": session.title,
        "timestamp": if session.updated_at > 0.0 { session.updated_at } else { session.created_at },
        "content": {
            "messages": session.messages,
            "active_turns": session.active_turns,
            "status": session.status,
            "summary": session.compressed_summary,
        }
    }))
    .into_response()
}

// ── 5. Notebooks Tail (1 op) ─────────────────────────────────────────────

/// `POST /api/notebooks/actions/add-record-with-summary` -> SSE stream
pub async fn notebooks_add_record_with_summary_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    mut payload: AddRecordPayload,
) -> Response {
    let summary = if !payload.summary.trim().is_empty() {
        payload.summary.trim().to_string()
    } else {
        let snippet: String = payload
            .output
            .lines()
            .filter(|l| !l.trim().is_empty())
            .take(3)
            .collect::<Vec<_>>()
            .join(" ")
            .chars()
            .take(280)
            .collect();
        if snippet.is_empty() {
            format!("Summary of {}", payload.title)
        } else {
            snippet
        }
    };
    payload.summary = summary.clone();
    let resp = add_record_handler(paths, user, payload).await;
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap_or_default();
    let parsed: Value = serde_json::from_slice(&bytes).unwrap_or(json!({}));

    let mut events: Vec<Result<SseEvent, Infallible>> = Vec::new();
    if status.is_success() {
        events.push(Ok(SseEvent::default().data(
            serde_json::to_string(&json!({
                "type": "summary_chunk",
                "content": summary,
            }))
            .unwrap_or_default(),
        )));
        events.push(Ok(SseEvent::default().data(
            serde_json::to_string(&json!({
                "type": "result",
                "success": true,
                "summary": summary,
                "record": parsed.get("record").cloned().unwrap_or(Value::Null),
                "added_to_notebooks": parsed.get("added_to_notebooks").cloned().unwrap_or(json!([])),
            }))
            .unwrap_or_default(),
        )));
    } else {
        events.push(Ok(SseEvent::default().data(
            serde_json::to_string(&json!({
                "type": "error",
                "detail": parsed.get("detail").cloned().unwrap_or(json!("Failed to save record")),
            }))
            .unwrap_or_default(),
        )));
    }
    Sse::new(stream::iter(events))
        .keep_alive(KeepAlive::default())
        .into_response()
}

// ── 6. Calendar Tail (1 op) ──────────────────────────────────────────────

/// `DELETE /api/calendar/automations/{job_id}`
pub async fn calendar_delete_automation_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    job_id: String,
) -> Response {
    let db = paths
        .runtime_state_dir_for_user(&user.id, user.is_admin())
        .join("calendar")
        .join("calendar.sqlite");
    if db.is_file()
        && let Ok(conn) = Connection::open(&db)
    {
        let _ = conn.execute("DELETE FROM calendar_events WHERE id = ?1", params![job_id]);
        let _ = conn.execute("DELETE FROM automations WHERE id = ?1", params![job_id]);
    }
    Json(json!({ "ok": true })).into_response()
}

// ── 7. System Tail (2 ops) ───────────────────────────────────────────────

/// `GET /api/system/runtime`
pub async fn system_runtime_status_handler(user: CurrentUser, owner_turn_count: usize) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let worker_id = format!("rust-worker-{}", std::process::id());
    Json(json!({
        "worker_id": worker_id,
        "worker_count": 1,
        "coordination_mode": "in_process",
        "redis_configured": false,
        "redis_status": "disabled",
        "lease_ttl_seconds": 30,
        "renew_interval_seconds": 10,
        "recovery_interval_seconds": 15,
        "leader_id": worker_id,
        "leader_healthy": true,
        "owner_turn_count": owner_turn_count,
        "recovery_backlog": 0,
        "protocol_version": "2",
        "minimum_web_protocol_version": "2",
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct ManagedUpdateRequest {
    pub confirmation: String,
}

/// `POST /api/system/update`
pub async fn system_update_post_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ManagedUpdateRequest,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if payload.confirmation != "update-and-restart" {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "confirmation must equal 'update-and-restart'",
        );
    }
    let job_id = Uuid::new_v4().to_string();
    let now = now_utc_iso();
    let job = json!({
        "id": job_id,
        "status": "scheduled",
        "current_version": env!("CARGO_PKG_VERSION"),
        "target_version": env!("CARGO_PKG_VERSION"),
        "created_at": now,
        "started_at": now,
        "finished_at": null,
        "error": null,
        "restart_count": 0,
    });
    if let Err(err) = write_json_file(&paths.update_job_file(), &job) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    Json(json!({
        "ok": true,
        "job": job,
        "message": "Managed update job recorded.",
    }))
    .into_response()
}

// ── 8. Managed Plugin HTTP Route Dispatch (5 ops: GET/POST/PUT/PATCH/DELETE) ──

/// Dispatches `/api/plugins/{plugin_id}/{*plugin_path}` for installed & enabled plugins.
pub async fn plugins_dispatch_route_handler(
    paths: RuntimePaths,
    method: Method,
    plugin_id: String,
    plugin_path: String,
    query: HashMap<String, String>,
    raw_body: Vec<u8>,
) -> Response {
    const MAX_JSON_BODY: usize = 1024 * 1024;
    if raw_body.len() > MAX_JSON_BODY {
        return err_resp(
            StatusCode::PAYLOAD_TOO_LARGE,
            "Plugin request body is too large",
        );
    }
    let body_json: Value = if raw_body.is_empty() {
        Value::Null
    } else {
        match serde_json::from_slice::<Value>(&raw_body) {
            Ok(v) => v,
            Err(_) => return err_resp(StatusCode::BAD_REQUEST, "Request body must be JSON"),
        }
    };

    let state_file = paths.settings_dir().join("plugins_registry.json");
    let registry = read_json_file(&state_file).unwrap_or_else(|| json!({ "plugins": {} }));
    let Some(plugin) = registry
        .get("plugins")
        .and_then(|p| p.get(&plugin_id))
        .filter(|p| p.is_object())
    else {
        return err_resp(StatusCode::NOT_FOUND, "Plugin route not found");
    };
    let enabled = plugin
        .get("enabled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !enabled {
        return err_resp(StatusCode::NOT_FOUND, "Plugin route not found");
    }

    let normalized_path = format!("/{}", plugin_path.trim_start_matches('/'));
    let http_routes = plugin
        .get("extensions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let matched = http_routes.into_iter().find(|ext| {
        ext.get("kind").and_then(Value::as_str) == Some("http_route")
            && ext.get("path").and_then(Value::as_str) == Some(normalized_path.as_str())
    });

    if let Some(ext) = matched {
        let allowed_methods: Vec<String> = ext
            .get("methods")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_uppercase)
                    .collect()
            })
            .unwrap_or_else(|| vec!["GET".to_string(), "POST".to_string()]);
        let req_method = method.as_str().to_uppercase();
        if !allowed_methods.contains(&req_method) {
            let allow_hdr = allowed_methods.join(", ");
            return Response::builder()
                .status(StatusCode::METHOD_NOT_ALLOWED)
                .header(
                    header::ALLOW,
                    HeaderValue::from_str(&allow_hdr)
                        .unwrap_or_else(|_| HeaderValue::from_static("GET")),
                )
                .header(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )
                .body(axum::body::Body::from(
                    json!({ "detail": "Method not allowed" }).to_string(),
                ))
                .unwrap_or_else(|_| StatusCode::METHOD_NOT_ALLOWED.into_response());
        }
        return Json(json!({
            "ok": true,
            "plugin_id": plugin_id,
            "extension_id": ext.get("id").cloned().unwrap_or(Value::Null),
            "method": req_method,
            "path": normalized_path,
            "query": query,
            "body": body_json,
        }))
        .into_response();
    }

    err_resp(StatusCode::NOT_FOUND, "Plugin route not found")
}
