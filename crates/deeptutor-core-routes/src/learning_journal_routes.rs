//! Phase 3.1 native `/api/learning-journal` handler matching
//! `deeptutor/api/routers/learning_journal.py` and
//! `deeptutor/services/learning_journal/store.py`.

use std::fs;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use serde_json::{Value, json};

const JOURNAL_VERSION: i64 = 1;

fn str_field(obj: &serde_json::Map<String, Value>, key: &str) -> String {
    obj.get(key)
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string()
}

fn mission_lines(mission: &serde_json::Map<String, Value>) -> Vec<String> {
    let mut lines = Vec::new();
    let topic = str_field(mission, "topic");
    let why = str_field(mission, "why");
    let level = str_field(mission, "level");
    if !topic.is_empty() {
        lines.push(format!("- **Topic**: {topic}"));
    }
    if !why.is_empty() {
        lines.push(format!("- **Why**: {why}"));
    }
    if !level.is_empty() {
        lines.push(format!("- **Level**: {level}"));
    }
    lines
}

fn session_lines(session: &serde_json::Map<String, Value>) -> Vec<String> {
    let mut lines = Vec::new();
    let summary = str_field(session, "summary");
    let next_focus = str_field(session, "next_focus");
    if !summary.is_empty() {
        lines.push(format!("- **Summary**: {summary}"));
    }
    if !next_focus.is_empty() {
        lines.push(format!("- **Next focus**: {next_focus}"));
    }
    lines
}

fn build_injection_markdown(
    mission: &serde_json::Map<String, Value>,
    last_session: &serde_json::Map<String, Value>,
) -> String {
    let mut parts = Vec::new();
    let m_lines = mission_lines(mission);
    if !m_lines.is_empty() {
        parts.push(format!("## Mission\n{}", m_lines.join("\n")));
    }
    let s_lines = session_lines(last_session);
    if !s_lines.is_empty() {
        parts.push(format!("## Last session\n{}", s_lines.join("\n")));
    }
    if parts.is_empty() {
        return String::new();
    }
    format!(
        "# Learning journal (carried over from earlier sessions)\n\n{}\n\n\
         _Pick up from where this leaves off, and record what this session changes with `learning_update`._\n",
        parts.join("\n\n")
    )
}

pub async fn get_learning_journal_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let file = paths
        .user_workspace_root(&user.id, user.is_admin())
        .join("learning_journal")
        .join("journal.json");

    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        if !file.is_file() {
            return Ok(json!({
                "version": JOURNAL_VERSION,
                "updated_at": "",
                "mission": { "topic": "", "why": "", "level": "", "updated_at": "" },
                "last_session": { "summary": "", "next_focus": "", "updated_at": "" },
                "records": [],
                "injected_context": "",
            }));
        }
        let raw_text = fs::read_to_string(&file).map_err(|e| e.to_string())?;
        let raw: Value = serde_json::from_str(&raw_text).map_err(|e| e.to_string())?;
        let obj = raw
            .as_object()
            .ok_or_else(|| "Invalid learning journal root".to_string())?;
        let version = obj.get("version").and_then(Value::as_i64).unwrap_or(1);
        if version != JOURNAL_VERSION {
            return Err("Unsupported learning journal version".to_string());
        }

        let mission_obj = match obj.get("mission") {
            None => serde_json::Map::new(),
            Some(Value::Object(m)) if m.values().all(Value::is_string) => m.clone(),
            _ => return Err("Invalid mission block".to_string()),
        };
        let session_obj = match obj.get("last_session") {
            None => serde_json::Map::new(),
            Some(Value::Object(m)) if m.values().all(Value::is_string) => m.clone(),
            _ => return Err("Invalid last_session block".to_string()),
        };
        let raw_records = match obj.get("records") {
            None => Vec::new(),
            Some(Value::Array(arr)) => arr.clone(),
            _ => return Err("Invalid records list".to_string()),
        };

        let mut normalized_records = Vec::with_capacity(raw_records.len());
        for rec in raw_records {
            let r = rec
                .as_object()
                .ok_or_else(|| "Invalid learning record".to_string())?;
            let id = str_field(r, "id");
            let title = str_field(r, "title");
            let insight = str_field(r, "insight");
            if id.is_empty() || (title.is_empty() && insight.is_empty()) {
                return Err("Invalid learning record fields".to_string());
            }
            normalized_records.push(json!({
                "id": id,
                "title": title,
                "insight": insight,
                "created_at": str_field(r, "created_at"),
            }));
        }
        normalized_records.reverse();

        let injected = build_injection_markdown(&mission_obj, &session_obj);
        Ok(json!({
            "version": JOURNAL_VERSION,
            "updated_at": str_field(obj, "updated_at"),
            "mission": {
                "topic": str_field(&mission_obj, "topic"),
                "why": str_field(&mission_obj, "why"),
                "level": str_field(&mission_obj, "level"),
                "updated_at": str_field(&mission_obj, "updated_at"),
            },
            "last_session": {
                "summary": str_field(&session_obj, "summary"),
                "next_focus": str_field(&session_obj, "next_focus"),
                "updated_at": str_field(&session_obj, "updated_at"),
            },
            "records": normalized_records,
            "injected_context": injected,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(_)) => (
            StatusCode::CONFLICT,
            Json(json!({
                "detail": "Learning journal could not be read. Its original file has been preserved."
            })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}
