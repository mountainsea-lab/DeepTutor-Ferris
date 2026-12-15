//! Phase 5B native Practice Spaced-Repetition routes (`/api/question-notebook/practice/*`),
//! matching `deeptutor/api/routers/practice.py`, `services/practice/storage.py`,
//! and `services/practice/scheduler.py` 1:1 on `chat_history.db`.
//!
//! Routes handled natively (9/9 Practice routes):
//! - `GET /api/question-notebook/practice/summary`
//! - `GET /api/question-notebook/practice/queue`
//! - `GET /api/question-notebook/practice/analytics`
//! - `GET /api/question-notebook/practice/questions/{entry_id}`
//! - `POST /api/question-notebook/practice/questions/{entry_id}/check`
//! - `POST /api/question-notebook/practice/questions/{entry_id}/review`
//! - `GET /api/question-notebook/practice/import/template`
//! - `POST /api/question-notebook/practice/import/preview`
//! - `POST /api/question-notebook/practice/import/commit`

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::Multipart;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_store::{QuestionBankUpsertInput, SqliteSessionStore, db_path_for_user};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

const DAY_SECS: f64 = 86_400.0;
const MAX_IMPORT_BYTES: usize = 10 * 1024 * 1024;

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn now_ts() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn format_utc_date(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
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
    format!("{year:04}-{m:02}-{d:02}")
}

fn utc_day_bounds(now: f64) -> (f64, f64) {
    let day_start = ((now as i64).div_euclid(86_400) * 86_400) as f64;
    (day_start, day_start + DAY_SECS)
}

const PRACTICE_DDL: &str = r#"
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS practice_review_state (
    entry_id INTEGER PRIMARY KEY REFERENCES notebook_entries(id) ON DELETE CASCADE,
    is_mistake INTEGER NOT NULL DEFAULT 1,
    first_wrong_at REAL NOT NULL,
    due_at REAL NOT NULL,
    interval_days REAL NOT NULL DEFAULT 1,
    ease REAL NOT NULL DEFAULT 2.5,
    streak INTEGER NOT NULL DEFAULT 0,
    lapses INTEGER NOT NULL DEFAULT 0,
    review_count INTEGER NOT NULL DEFAULT 0,
    last_review_at REAL,
    version INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_practice_due ON practice_review_state(due_at, entry_id);
CREATE TABLE IF NOT EXISTS practice_review_events (
    request_id TEXT PRIMARY KEY,
    entry_id INTEGER NOT NULL REFERENCES notebook_entries(id) ON DELETE CASCADE,
    rating TEXT NOT NULL,
    answer TEXT NOT NULL,
    reviewed_at REAL NOT NULL,
    outcome_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_practice_history ON practice_review_events(entry_id, reviewed_at);
CREATE TABLE IF NOT EXISTS practice_imports (
    token TEXT PRIMARY KEY,
    filename TEXT NOT NULL,
    target TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at REAL NOT NULL,
    result_json TEXT
);
"#;

fn open_practice_db(
    paths: &RuntimePaths,
    user: &CurrentUser,
) -> Result<(SqliteSessionStore, Connection), String> {
    let db_path = db_path_for_user(paths, &user.id, user.is_admin());
    let store = SqliteSessionStore::open(&db_path).map_err(|e| e.to_string())?;
    let conn = Connection::open(&db_path).map_err(|e| e.to_string())?;
    conn.busy_timeout(Duration::from_secs(30))
        .map_err(|e| e.to_string())?;
    conn.execute_batch(PRACTICE_DDL)
        .map_err(|e| format!("Practice DDL error: {e}"))?;
    // Seed any uncaptured wrong entries (idempotent)
    let _ = conn.execute(
        "INSERT OR IGNORE INTO practice_review_state(entry_id, first_wrong_at, due_at) \
         SELECT id, created_at, created_at + 86400 FROM notebook_entries \
         WHERE is_correct = 0 AND COALESCE(result, '') != 'ungraded'",
        [],
    );
    Ok((store, conn))
}

#[derive(Debug, Clone, Serialize)]
pub struct PracticeStateDto {
    pub entry_id: i64,
    pub is_mistake: bool,
    pub first_wrong_at: f64,
    pub due_at: f64,
    pub interval_days: f64,
    pub ease: f64,
    pub streak: i64,
    pub lapses: i64,
    pub review_count: i64,
    pub last_review_at: Option<f64>,
    pub version: i64,
}

fn load_practice_state(conn: &Connection, entry_id: i64) -> Result<PracticeStateDto, String> {
    let row: Option<PracticeStateDto> = conn
        .query_row(
            "SELECT entry_id, is_mistake, first_wrong_at, due_at, interval_days, ease, \
             streak, lapses, review_count, last_review_at, version \
             FROM practice_review_state WHERE entry_id = ?1",
            params![entry_id],
            |r| {
                Ok(PracticeStateDto {
                    entry_id: r.get(0)?,
                    is_mistake: r.get::<_, i64>(1)? != 0,
                    first_wrong_at: r.get(2)?,
                    due_at: r.get(3)?,
                    interval_days: r.get(4)?,
                    ease: r.get(5)?,
                    streak: r.get(6)?,
                    lapses: r.get(7)?,
                    review_count: r.get(8)?,
                    last_review_at: r.get(9)?,
                    version: r.get(10)?,
                })
            },
        )
        .optional()
        .map_err(|e| e.to_string())?;
    if let Some(st) = row {
        return Ok(st);
    }
    let now = now_ts();
    Ok(PracticeStateDto {
        entry_id,
        is_mistake: false,
        first_wrong_at: now,
        due_at: now,
        interval_days: 1.0,
        ease: 2.5,
        streak: 0,
        lapses: 0,
        review_count: 0,
        last_review_at: None,
        version: 0,
    })
}

/// Exact deterministic SM-2 scheduler matching `deeptutor/services/practice/scheduler.py::schedule`.
pub fn schedule_sm2(
    state: &PracticeStateDto,
    rating: &str,
    now: f64,
) -> Result<PracticeStateDto, String> {
    let mut interval = state.interval_days;
    let mut ease = state.ease;
    let mut streak = state.streak;
    let mut lapses = state.lapses;

    match rating {
        "again" => {
            interval = 10.0 / 1440.0;
            streak = 0;
            lapses += 1;
            ease = (ease - 0.2).max(1.3);
        }
        "hard" => {
            interval = (interval * 1.2).max(1.0);
            ease = (ease - 0.15).max(1.3);
            streak = 0;
        }
        "good" => {
            interval = if interval <= 1.0 || state.review_count == 0 {
                3.0
            } else {
                interval * ease
            };
            streak += 1;
        }
        "easy" => {
            interval = if interval <= 1.0 || state.review_count == 0 {
                3.0
            } else {
                interval * ease
            };
            interval *= 1.3;
            ease = (ease + 0.15).min(3.0);
            streak += 1;
        }
        _ => return Err("Unknown review rating".to_string()),
    }
    interval = ((interval * 1000.0).round() / 1000.0).min(365.0);
    Ok(PracticeStateDto {
        entry_id: state.entry_id,
        is_mistake: state.is_mistake,
        first_wrong_at: state.first_wrong_at,
        due_at: now + interval * DAY_SECS,
        interval_days: interval,
        ease,
        streak,
        lapses,
        review_count: state.review_count + 1,
        last_review_at: Some(now),
        version: state.version + 1,
    })
}

fn check_answer_exact(question_type: &str, correct_answer: &str, user_answer: &str) -> bool {
    let expected = correct_answer.trim();
    let given = user_answer.trim();
    if expected.is_empty() || given.is_empty() {
        return false;
    }
    match question_type {
        "multi_choice" => {
            let norm = |s: &str| -> BTreeSet<String> {
                s.split([',', ';', ' '])
                    .map(|t| t.trim().to_ascii_uppercase())
                    .filter(|t| !t.is_empty())
                    .collect()
            };
            norm(expected) == norm(given)
        }
        "single_choice" | "true_false" => expected.eq_ignore_ascii_case(given),
        _ => {
            let collapse = |s: &str| {
                s.split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
                    .to_lowercase()
            };
            collapse(expected) == collapse(given)
        }
    }
}

// ── Handlers ─────────────────────────────────────────────────────────────

#[derive(Debug, Default, Deserialize)]
pub struct PracticeSummaryQuery {
    pub timezone: Option<String>,
}

pub async fn practice_summary_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: PracticeSummaryQuery,
) -> Response {
    let tz = query.timezone.unwrap_or_else(|| "UTC".to_string());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let (_, conn) = open_practice_db(&paths, &user)?;
        let now = now_ts();
        let (day_start, day_end) = utc_day_bounds(now);

        let total: i64 = conn
            .query_row("SELECT COUNT(*) FROM notebook_entries", [], |r| r.get(0))
            .unwrap_or(0);
        let mistakes: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM practice_review_state WHERE is_mistake = 1",
                [],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let due: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM notebook_entries n \
                 LEFT JOIN practice_review_state r ON r.entry_id = n.id \
                 WHERE COALESCE(r.due_at, n.created_at) <= ?1",
                params![day_end],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let overdue: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM notebook_entries n \
                 LEFT JOIN practice_review_state r ON r.entry_id = n.id \
                 WHERE COALESCE(r.due_at, n.created_at) < ?1",
                params![day_start],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let reviewed_today: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM practice_review_events WHERE reviewed_at >= ?1 AND reviewed_at < ?2",
                params![day_start, day_end],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let next_due_at: Option<f64> = conn
            .query_row(
                "SELECT MIN(COALESCE(r.due_at, n.created_at)) FROM notebook_entries n \
                 LEFT JOIN practice_review_state r ON r.entry_id = n.id \
                 WHERE COALESCE(r.due_at, n.created_at) > ?1",
                params![day_end],
                |r| r.get(0),
            )
            .optional()
            .unwrap_or(None)
            .flatten();

        Ok(json!({
            "total": total,
            "mistakes": mistakes,
            "due": due,
            "overdue": overdue,
            "reviewed_today": reviewed_today,
            "next_due_at": next_due_at,
            "day_end": day_end,
            "timezone": tz,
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

#[derive(Debug, Default, Deserialize)]
pub struct PracticeQueueQuery {
    pub timezone: Option<String>,
    pub category_id: Option<i64>,
    pub limit: Option<usize>,
}

pub async fn practice_queue_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: PracticeQueueQuery,
) -> Response {
    let limit = query.limit.unwrap_or(20).clamp(1, 100);
    let cat_id = query.category_id;
    let res = tokio::task::spawn_blocking(move || -> Result<Vec<Value>, String> {
        let (store, conn) = open_practice_db(&paths, &user)?;
        let (_, day_end) = utc_day_bounds(now_ts());
        let ids: Vec<i64> = if let Some(cid) = cat_id {
            let mut stmt = conn
                .prepare(
                    "SELECT n.id FROM notebook_entries n \
                     JOIN notebook_entry_categories c ON c.entry_id = n.id \
                     LEFT JOIN practice_review_state r ON r.entry_id = n.id \
                     WHERE c.category_id = ?1 AND COALESCE(r.due_at, n.created_at) <= ?2 \
                     ORDER BY COALESCE(r.due_at, n.created_at) ASC, n.id ASC LIMIT ?3",
                )
                .map_err(|e| e.to_string())?;
            stmt.query_map(params![cid, day_end, limit as i64], |r| r.get::<_, i64>(0))
                .map_err(|e| e.to_string())?
                .flatten()
                .collect()
        } else {
            let mut stmt = conn
                .prepare(
                    "SELECT n.id FROM notebook_entries n \
                     LEFT JOIN practice_review_state r ON r.entry_id = n.id \
                     WHERE COALESCE(r.due_at, n.created_at) <= ?1 \
                     ORDER BY COALESCE(r.due_at, n.created_at) ASC, n.id ASC LIMIT ?2",
                )
                .map_err(|e| e.to_string())?;
            stmt.query_map(params![day_end, limit as i64], |r| r.get::<_, i64>(0))
                .map_err(|e| e.to_string())?
                .flatten()
                .collect()
        };

        let mut out = Vec::new();
        for id in ids {
            if let Ok(Some(entry)) = store.get_notebook_entry(id) {
                let state = load_practice_state(&conn, id)?;
                out.push(json!({
                    "entry": entry,
                    "state": state,
                    "content_workspace_id": "",
                    "content_workspace_name": "",
                }));
            }
        }
        Ok(out)
    })
    .await;

    match res {
        Ok(Ok(list)) => Json(list).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct PracticeAnalyticsQuery {
    pub timezone: Option<String>,
    pub days: Option<i64>,
}

pub async fn practice_analytics_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: PracticeAnalyticsQuery,
) -> Response {
    let days = query.days.unwrap_or(30);
    if !matches!(days, 7 | 30 | 90) {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Days must be 7, 30, or 90",
        );
    }
    let tz = query.timezone.unwrap_or_else(|| "UTC".to_string());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let (_, conn) = open_practice_db(&paths, &user)?;
        let now = now_ts();
        let now_i = now as i64;
        let start_i = now_i - (days - 1) * 86_400;
        let start_date = format_utc_date(start_i);
        let end_date = format_utc_date(now_i);

        let mut daily_map: BTreeMap<String, (i64, i64, i64)> = BTreeMap::new();
        for offset in 0..days {
            daily_map.insert(format_utc_date(start_i + offset * 86_400), (0, 0, 0));
        }

        let mut by_source: BTreeMap<String, (i64, i64, i64)> = BTreeMap::new();
        let mut total_q = 0i64;
        let mut total_m = 0i64;
        let mut total_r = 0i64;

        if let Ok(mut stmt) = conn.prepare(
            "SELECT created_at, is_correct, COALESCE(NULLIF(source, ''), 'manual') FROM notebook_entries",
        ) && let Ok(rows) = stmt.query_map([], |r| {
            Ok((r.get::<_, f64>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?))
        }) {
            for (ca, is_corr, src) in rows.flatten() {
                total_q += 1;
                let mistake = i64::from(is_corr == 0);
                total_m += mistake;
                let e = by_source.entry(src).or_insert((0, 0, 0));
                e.0 += 1;
                e.1 += mistake;
                let day = format_utc_date(ca as i64);
                if let Some(d) = daily_map.get_mut(&day) {
                    d.0 += 1;
                    d.1 += mistake;
                }
            }
        }

        if let Ok(mut stmt) = conn.prepare("SELECT reviewed_at FROM practice_review_events")
            && let Ok(rows) = stmt.query_map([], |r| r.get::<_, f64>(0))
        {
            for ra in rows.flatten() {
                total_r += 1;
                let day = format_utc_date(ra as i64);
                if let Some(d) = daily_map.get_mut(&day) {
                    d.2 += 1;
                }
            }
        }

        let daily: Vec<Value> = daily_map
            .into_iter()
            .map(|(date, (questions, mistakes, reviews))| {
                json!({
                    "date": date,
                    "questions": questions,
                    "mistakes": mistakes,
                    "reviews": reviews,
                })
            })
            .collect();
        let sources: Vec<Value> = by_source
            .into_iter()
            .map(|(source, (questions, mistakes, reviews))| {
                json!({
                    "source": source,
                    "questions": questions,
                    "mistakes": mistakes,
                    "reviews": reviews,
                })
            })
            .collect();

        Ok(json!({
            "timezone": tz,
            "days": days,
            "start_date": start_date,
            "end_date": end_date,
            "updated_at": now,
            "daily": daily,
            "sources": sources,
            "totals": {
                "questions": total_q,
                "mistakes": total_m,
                "reviews": total_r,
            },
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

pub async fn practice_get_question_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    entry_id: i64,
) -> Response {
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (store, conn) =
            open_practice_db(&paths, &user).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(entry) = store
            .get_notebook_entry(entry_id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        else {
            return Err((StatusCode::NOT_FOUND, "Question not found".to_string()));
        };
        let state = load_practice_state(&conn, entry_id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({
            "entry": entry,
            "state": state,
            "content_workspace_id": "",
            "content_workspace_name": "",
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
pub struct PracticeCheckPayload {
    #[serde(default)]
    pub answer: String,
}

pub async fn practice_check_answer_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    entry_id: i64,
    payload: PracticeCheckPayload,
) -> Response {
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (store, _) =
            open_practice_db(&paths, &user).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(entry) = store
            .get_notebook_entry(entry_id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        else {
            return Err((StatusCode::NOT_FOUND, "Question not found".to_string()));
        };
        let ok = check_answer_exact(&entry.question_type, &entry.correct_answer, &payload.answer);
        Ok(json!({ "correct": ok }))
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
pub struct PracticeReviewPayload {
    #[serde(default)]
    pub answer: String,
    #[serde(default)]
    pub self_report: bool,
    pub request_id: String,
    pub version: i64,
    pub rating: String,
}

pub async fn practice_review_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    entry_id: i64,
    payload: PracticeReviewPayload,
) -> Response {
    let req_id = payload.request_id.trim().to_string();
    if req_id.len() < 16
        || req_id.len() > 100
        || !req_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid request_id.");
    }
    if !matches!(payload.rating.as_str(), "again" | "hard" | "good" | "easy") {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Unknown review rating");
    }

    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (store, conn) = open_practice_db(&paths, &user)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;

        // Idempotent replay by request_id
        if let Some(prev_json) = conn
            .query_row(
                "SELECT outcome_json FROM practice_review_events WHERE request_id = ?1",
                params![req_id],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
            && let Ok(val) = serde_json::from_str::<Value>(&prev_json)
        {
            return Ok(val);
        }

        let Some(entry) = store
            .get_notebook_entry(entry_id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        else {
            return Err((StatusCode::NOT_FOUND, "Question not found".to_string()));
        };

        let cur = load_practice_state(&conn, entry_id)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        if cur.version != payload.version {
            return Err((
                StatusCode::CONFLICT,
                format!(
                    "Question review state changed concurrently (expected version {}, actual {}).",
                    payload.version, cur.version
                ),
            ));
        }

        let now = now_ts();
        let mut next = schedule_sm2(&cur, &payload.rating, now)
            .map_err(|e| (StatusCode::UNPROCESSABLE_ENTITY, e))?;
        let correct = if payload.self_report {
            matches!(payload.rating.as_str(), "good" | "easy")
        } else {
            check_answer_exact(&entry.question_type, &entry.correct_answer, &payload.answer)
        };
        if !correct && payload.rating == "again" {
            next.is_mistake = true;
        }

        conn.execute(
            "INSERT INTO practice_review_state \
             (entry_id, is_mistake, first_wrong_at, due_at, interval_days, ease, streak, lapses, review_count, last_review_at, version) \
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) \
             ON CONFLICT(entry_id) DO UPDATE SET \
             is_mistake=excluded.is_mistake, due_at=excluded.due_at, interval_days=excluded.interval_days, \
             ease=excluded.ease, streak=excluded.streak, lapses=excluded.lapses, \
             review_count=excluded.review_count, last_review_at=excluded.last_review_at, version=excluded.version",
            params![
                next.entry_id,
                i64::from(next.is_mistake),
                next.first_wrong_at,
                next.due_at,
                next.interval_days,
                next.ease,
                next.streak,
                next.lapses,
                next.review_count,
                next.last_review_at,
                next.version,
            ],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        let outcome = json!({
            "entry_id": entry_id,
            "correct": correct,
            "rating": payload.rating,
            "state": next,
        });
        conn.execute(
            "INSERT INTO practice_review_events(request_id, entry_id, rating, answer, reviewed_at, outcome_json) \
             VALUES(?1, ?2, ?3, ?4, ?5, ?6)",
            params![req_id, entry_id, payload.rating, payload.answer, now, outcome.to_string()],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        Ok(outcome)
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

pub async fn practice_import_template_handler() -> Response {
    let csv = concat!(
        "question,question_type,A,B,C,D,correct_answer,explanation,tags,user_answer\r\n",
        "\"2 + 2 = ?\",single_choice,3,4,5,6,B,\"2 + 2 = 4\",\"Math,Addition\",\"\"\r\n",
        "\"Select the prime numbers\",multi_choice,2,3,4,6,\"A,B\",\"2 and 3 are prime\",\"Math,Primes\",\"\"\r\n"
    );
    let mut resp = (StatusCode::OK, csv).into_response();
    let hdrs = resp.headers_mut();
    hdrs.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/csv; charset=utf-8"),
    );
    hdrs.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_static("attachment; filename=\"deeptutor-practice-template.csv\""),
    );
    resp
}

fn parse_csv_line(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut cur = String::new();
    let mut in_quotes = false;
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if in_quotes {
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    cur.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                cur.push(c);
            }
        } else if c == '"' {
            in_quotes = true;
        } else if c == ',' {
            fields.push(cur.trim().to_string());
            cur.clear();
        } else {
            cur.push(c);
        }
    }
    fields.push(cur.trim().to_string());
    fields
}

pub async fn practice_import_preview_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    mut multipart: Multipart,
) -> Response {
    let mut filename = "import.csv".to_string();
    let mut target = "practice".to_string();
    let mut raw_bytes: Option<Vec<u8>> = None;

    while let Ok(Some(field)) = multipart.next_field().await {
        match field.name() {
            Some("target") => {
                if let Ok(t) = field.text().await
                    && !t.trim().is_empty()
                {
                    target = t.trim().to_string();
                }
            }
            Some("file") => {
                if let Some(fnm) = field.file_name() {
                    filename = fnm.to_string();
                }
                match field.bytes().await {
                    Ok(b) => {
                        if b.len() > MAX_IMPORT_BYTES {
                            return err_resp(
                                StatusCode::PAYLOAD_TOO_LARGE,
                                "Import file too large.",
                            );
                        }
                        raw_bytes = Some(b.to_vec());
                    }
                    Err(e) => {
                        return err_resp(StatusCode::BAD_REQUEST, format!("Read error: {e}"));
                    }
                }
            }
            _ => {}
        }
    }

    let Some(bytes) = raw_bytes else {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Missing 'file' upload.");
    };
    let text = String::from_utf8_lossy(&bytes).into_owned();
    let mut lines = text.lines().filter(|l| !l.trim().is_empty());
    let Some(header_line) = lines.next() else {
        return err_resp(StatusCode::BAD_REQUEST, "Empty CSV file.");
    };
    let headers: Vec<String> = parse_csv_line(header_line.trim_start_matches('\u{feff}'))
        .into_iter()
        .map(|h| h.to_ascii_lowercase())
        .collect();
    let idx_of = |key: &str| headers.iter().position(|h| h == key);

    let mut parsed_rows = Vec::new();
    let mut errors = Vec::new();
    for (row_num, line) in lines.enumerate() {
        let cols = parse_csv_line(line);
        let col = |key: &str| {
            idx_of(key)
                .and_then(|i| cols.get(i))
                .cloned()
                .unwrap_or_default()
        };
        let question = col("question");
        if question.is_empty() {
            errors.push(json!({ "row": row_num + 2, "error": "Missing question text" }));
            continue;
        }
        let mut options = serde_json::Map::new();
        for opt in ["a", "b", "c", "d"] {
            let val = col(opt);
            if !val.is_empty() {
                options.insert(opt.to_ascii_uppercase(), Value::String(val));
            }
        }
        let qtype = {
            let t = col("question_type");
            if t.is_empty() {
                if options.is_empty() {
                    "short_answer".to_string()
                } else {
                    "single_choice".to_string()
                }
            } else {
                t
            }
        };
        let tags: Vec<String> = col("tags")
            .split([',', ';'])
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        parsed_rows.push(json!({
            "question": question,
            "question_type": qtype,
            "options": Value::Object(options),
            "correct_answer": col("correct_answer"),
            "explanation": col("explanation"),
            "tags": tags,
            "user_answer": col("user_answer"),
        }));
    }

    let token = Uuid::new_v4().simple().to_string();
    let token_out = token.clone();
    let rows_out = parsed_rows.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let (_, conn) = open_practice_db(&paths, &user)?;
        conn.execute(
            "INSERT INTO practice_imports(token, filename, target, payload_json, created_at, result_json) \
             VALUES(?1, ?2, ?3, ?4, ?5, NULL)",
            params![
                token,
                filename,
                target,
                serde_json::to_string(&parsed_rows).map_err(|e| e.to_string())?,
                now_ts(),
            ],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .await;

    match res {
        Ok(Ok(())) => Json(json!({
            "token": token_out,
            "valid_count": rows_out.len(),
            "error_count": errors.len(),
            "rows": rows_out,
            "errors": errors,
        }))
        .into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct PracticeCommitPayload {
    pub token: String,
}

pub async fn practice_import_commit_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: PracticeCommitPayload,
) -> Response {
    let tok = payload.token.trim().to_string();
    if tok.len() != 32 || !tok.bytes().all(|b| b.is_ascii_hexdigit()) {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid import token.");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (store, conn) =
            open_practice_db(&paths, &user).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let row: Option<(String, String, Option<String>)> = conn
            .query_row(
                "SELECT target, payload_json, result_json FROM practice_imports WHERE token = ?1",
                params![tok],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let Some((target, payload_raw, prev_res)) = row else {
            return Err((StatusCode::NOT_FOUND, "Import token not found".to_string()));
        };
        if let Some(prev) = prev_res
            && let Ok(val) = serde_json::from_str::<Value>(&prev)
        {
            return Ok(val);
        }
        let items: Vec<Value> = serde_json::from_str(&payload_raw).unwrap_or_default();
        let entry_result = if target == "mistakes" {
            "incorrect"
        } else {
            "ungraded"
        };
        let mut created_ids = Vec::new();
        for (idx, item) in items.into_iter().enumerate() {
            let mut options = HashMap::new();
            if let Some(obj) = item.get("options").and_then(Value::as_object) {
                for (k, v) in obj {
                    if let Some(s) = v.as_str() {
                        options.insert(k.clone(), s.to_string());
                    }
                }
            }
            let input = QuestionBankUpsertInput {
                origin_type: "external_import".to_string(),
                origin_ref: format!("practice-import-{tok}"),
                question_id: format!("imp-{tok}-{}", idx + 1),
                question: item["question"].as_str().unwrap_or("").to_string(),
                question_type: item["question_type"]
                    .as_str()
                    .unwrap_or("short_answer")
                    .to_string(),
                options,
                correct_answer: item["correct_answer"].as_str().unwrap_or("").to_string(),
                explanation: item["explanation"].as_str().unwrap_or("").to_string(),
                user_answer: item["user_answer"].as_str().unwrap_or("").to_string(),
                is_correct: false,
                result: entry_result.to_string(),
                source: "import".to_string(),
                material_title: "Practice CSV Import".to_string(),
                ..Default::default()
            };
            if let Ok(entry) = store.upsert_notebook_entry(&input) {
                created_ids.push(entry.id);
            }
        }
        let total = created_ids.len();
        let result = json!({
            "created": total,
            "duplicates": 0,
            "total": total,
            "imported": total,
            "entry_ids": created_ids,
        });
        let _ = conn.execute(
            "UPDATE practice_imports SET result_json = ?1 WHERE token = ?2",
            params![result.to_string(), tok],
        );
        Ok(result)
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
