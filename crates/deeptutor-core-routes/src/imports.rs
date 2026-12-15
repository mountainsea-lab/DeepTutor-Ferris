//! Phase 2.2 native `/api/imports/chat-history` handlers (`M-13`) matching
//! `deeptutor/api/routers/imports.py`.
//!
//! Imports normalized conversations from external tools (`chatgpt`, `claude_code`,
//! `codex`) idempotently into `chat_history.db` under the `imported_` prefix,
//! backfilling `agent_id` / `agent_name` / `source_cwd` on re-import.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_store::{
    ImportedMessageInput, SqliteSessionStore, db_path_for_user, make_imported_session_id,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};

const ALLOWED_SOURCES: &[&str] = &["chatgpt", "claude_code", "codex"];
const MAX_SESSIONS_PER_REQUEST: usize = 1000;
const MAX_MESSAGES_PER_SESSION: usize = 10_000;

#[derive(Debug, Deserialize)]
pub struct ImportedMessagePayload {
    pub role: String,
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub created_at: Option<f64>,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Debug, Deserialize)]
pub struct ImportedSessionPayload {
    pub external_id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub source_cwd: String,
    pub created_at: f64,
    pub updated_at: f64,
    #[serde(default)]
    pub messages: Vec<ImportedMessagePayload>,
}

#[derive(Debug, Deserialize)]
pub struct ChatHistoryImportPayload {
    pub source: String,
    #[serde(default)]
    pub agent_id: String,
    #[serde(default)]
    pub agent_name: String,
    #[serde(default)]
    pub sessions: Vec<ImportedSessionPayload>,
}

#[derive(Debug, Deserialize)]
pub struct ListImportsQuery {
    #[serde(default = "default_limit_50")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
}

fn default_limit_50() -> usize {
    50
}

pub async fn post_import_chat_history_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ChatHistoryImportPayload,
) -> Response {
    let source = payload.source.trim().to_ascii_lowercase();
    if !ALLOWED_SOURCES.contains(&source.as_str()) {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "detail": format!("Unsupported import source: {:?}", payload.source) })),
        )
            .into_response();
    }
    if payload.sessions.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "No sessions to import" })),
        )
            .into_response();
    }
    if payload.sessions.len() > MAX_SESSIONS_PER_REQUEST {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(json!({
                "detail": format!("Too many sessions in one request (max {MAX_SESSIONS_PER_REQUEST})")
            })),
        )
            .into_response();
    }
    if payload.agent_id.chars().count() > 256 || payload.agent_name.chars().count() > 256 {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "detail": "agent_id / agent_name exceeds 256 characters" })),
        )
            .into_response();
    }

    for sess in &payload.sessions {
        let ext = sess.external_id.trim();
        if ext.is_empty() || ext.chars().count() > 256 {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "detail": "external_id must be 1..=256 characters" })),
            )
                .into_response();
        }
        for msg in &sess.messages {
            if !matches!(msg.role.as_str(), "user" | "assistant") {
                return (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(json!({ "detail": format!("Invalid message role: {}", msg.role) })),
                )
                    .into_response();
            }
        }
    }

    let res = tokio::task::spawn_blocking(move || {
        let db_path = db_path_for_user(&paths, &user.id, user.is_admin());
        let store = SqliteSessionStore::open(db_path).map_err(|err| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("Session store error: {err}") })),
            )
                .into_response()
        })?;

        let mut imported = 0usize;
        let mut skipped = 0usize;
        let mut results: Vec<Value> = Vec::with_capacity(payload.sessions.len());

        for incoming in payload.sessions {
            let messages: Vec<ImportedMessageInput> = incoming
                .messages
                .into_iter()
                .filter(|m| !m.content.trim().is_empty())
                .take(MAX_MESSAGES_PER_SESSION)
                .map(|m| ImportedMessageInput {
                    role: m.role,
                    content: m.content,
                    created_at: m.created_at,
                    metadata: m.metadata,
                })
                .collect();

            if messages.is_empty() {
                skipped += 1;
                results.push(json!({
                    "external_id": incoming.external_id,
                    "imported": false,
                    "reason": "empty",
                }));
                continue;
            }

            let session_id = make_imported_session_id(&source, &incoming.external_id);
            let mut import_meta = Map::new();
            import_meta.insert("source".to_string(), json!(source));
            import_meta.insert("source_cwd".to_string(), json!(incoming.source_cwd));
            import_meta.insert("external_id".to_string(), json!(incoming.external_id));
            if !payload.agent_id.is_empty() {
                import_meta.insert("agent_id".to_string(), json!(payload.agent_id));
            }
            if !payload.agent_name.is_empty() {
                import_meta.insert("agent_name".to_string(), json!(payload.agent_name));
            }
            let preferences = json!({ "import": import_meta });

            match store.import_session(
                &session_id,
                &incoming.title,
                incoming.created_at,
                incoming.updated_at,
                &preferences,
                &messages,
            ) {
                Ok(res) => {
                    if res.imported {
                        imported += 1;
                    } else {
                        skipped += 1;
                    }
                    let mut entry = json!({
                        "external_id": incoming.external_id,
                        "session_id": res.session_id,
                        "imported": res.imported,
                        "message_count": res.message_count,
                    });
                    if let Some(upd) = res.updated
                        && let Some(obj) = entry.as_object_mut()
                    {
                        obj.insert("updated".to_string(), json!(upd));
                    }
                    results.push(entry);
                }
                Err(_) => {
                    skipped += 1;
                    results.push(json!({
                        "external_id": incoming.external_id,
                        "imported": false,
                        "reason": "error",
                    }));
                }
            }
        }

        Ok::<_, Response>(
            Json(json!({
                "imported": imported,
                "skipped": skipped,
                "sessions": results,
            }))
            .into_response(),
        )
    })
    .await;

    match res {
        Ok(Ok(resp)) | Ok(Err(resp)) => resp,
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

pub async fn list_imported_chat_history_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: ListImportsQuery,
) -> Response {
    let limit = query.limit.clamp(1, 200);
    let offset = query.offset;
    let res = tokio::task::spawn_blocking(move || {
        let db_path = db_path_for_user(&paths, &user.id, user.is_admin());
        let store = SqliteSessionStore::open(db_path).map_err(|err| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("Session store error: {err}") })),
            )
                .into_response()
        })?;
        let sessions = store.list_imported_sessions(limit, offset).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;
        Ok::<_, Response>(Json(json!({ "sessions": sessions })).into_response())
    })
    .await;

    match res {
        Ok(Ok(resp)) | Ok(Err(resp)) => resp,
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}
