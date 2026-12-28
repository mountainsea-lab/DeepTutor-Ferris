//! Phase 1.4 & 2.2 native `/api/sessions` handlers backed by `deeptutor-store`.
//!
//! Routes handled natively (matching `deeptutor/api/routers/sessions.py`):
//! - `GET /api/sessions/capabilities`
//! - `GET /api/sessions` (general workspace; `all_workspaces=true` falls back to Python)
//! - `GET /api/sessions/search`
//! - `GET /api/sessions/recycle-bin`
//! - `GET /api/sessions/{session_id}`
//! - `GET /api/sessions/{session_id}/organization`
//! - `GET /api/sessions/{session_id}/messages/{message_id}/events`
//! - `PUT /api/sessions/{session_id}/branch-selection`
//! - `POST /api/sessions/{session_id}/restore`
//! - `PATCH /api/sessions/{session_id}` (rename)
//! - `PATCH /api/sessions/{session_id}/reply-language`
//! - `PATCH /api/sessions/{session_id}/organization` (in-workspace pin/archive/parent/kind/source)
//! - `DELETE /api/sessions/{session_id}` (cancels active native turns + soft-deletes descendants)
//! - `DELETE /api/sessions/{session_id}/purge`
//! - `DELETE /api/sessions/{session_id}/messages/{message_id}`

use std::collections::{HashMap, HashSet};

use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::{RuntimePaths, SUPPORTED_RESPONSE_LANGUAGES};
use deeptutor_store::{SqliteSessionStore, db_path_for_user};
use serde::Deserialize;
use serde_json::{Map, Value, json};

pub const MAX_SEARCH_QUERY_CHARS: usize = 200;

fn open_user_store(
    paths: &RuntimePaths,
    user: &CurrentUser,
) -> Result<SqliteSessionStore, Response> {
    let db_path = db_path_for_user(paths, &user.id, user.is_admin());
    SqliteSessionStore::open(db_path).map_err(|err| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Session store error: {err}") })),
        )
            .into_response()
    })
}

pub async fn session_capabilities_handler() -> Json<Value> {
    Json(json!({ "submission_replacement": true }))
}

#[derive(Debug, Deserialize)]
pub struct ListSessionsQuery {
    #[serde(default = "default_limit_50")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub all_workspaces: bool,
}

fn default_limit_50() -> usize {
    50
}

pub async fn list_sessions_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: ListSessionsQuery,
) -> Response {
    let limit = query.limit.clamp(1, 200);
    let offset = query.offset;
    let ws_filter = query.workspace_id;
    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        let mut sessions = store
            .list_sessions(limit, offset, ws_filter.as_deref())
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "detail": format!("{e}") })),
                )
                    .into_response()
            })?;
        for row in &mut sessions {
            row.content_workspace_id = Some(String::new());
        }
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

#[derive(Debug, Deserialize)]
pub struct SearchSessionsQuery {
    pub q: String,
    #[serde(default = "default_limit_50")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
}

pub async fn search_sessions_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: SearchSessionsQuery,
) -> Response {
    let trimmed = query.q.trim().to_string();
    if trimmed.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "Search query cannot be empty" })),
        )
            .into_response();
    }
    let q: String = trimmed.chars().take(MAX_SEARCH_QUERY_CHARS).collect();
    let limit = query.limit.clamp(1, 100);
    let offset = query.offset;

    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        let mut found = store.search_sessions(&q, limit, offset).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;
        for row in &mut found.sessions {
            row.content_workspace_id = Some(String::new());
        }
        Ok::<_, Response>(
            Json(json!({
                "sessions": found.sessions,
                "total": found.total,
                "limit": limit,
                "offset": offset,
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

#[derive(Debug, Deserialize)]
pub struct PaginationQuery {
    #[serde(default = "default_limit_50")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
}

pub async fn recycle_bin_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: PaginationQuery,
) -> Response {
    let limit = query.limit.clamp(1, 200);
    let offset = query.offset;
    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        let sessions = store.list_deleted_sessions(limit, offset).map_err(|e| {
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

pub async fn get_session_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        let current_owner = format!("rust-worker-{}", std::process::id());
        let _ = store.fail_stale_active_turns(&current_owner, 120.0);
        let session = store.get_session_with_messages(&session_id).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;
        match session {
            Some(detail) => Ok::<_, Response>(Json(detail).into_response()),
            None => Ok((
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": "Session not found" })),
            )
                .into_response()),
        }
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

pub async fn get_session_organization_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        let session = store.get_session(&session_id).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;
        match session {
            Some(summary) => Ok::<_, Response>(Json(json!({ "session": summary })).into_response()),
            None => Ok((
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": "Session not found" })),
            )
                .into_response()),
        }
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

#[derive(Debug, Deserialize)]
pub struct MessageEventsQuery {
    #[serde(default)]
    pub after_seq: i64,
    #[serde(default = "default_limit_500")]
    pub limit: usize,
}

fn default_limit_500() -> usize {
    500
}

pub async fn get_message_events_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
    message_id: String,
    query: MessageEventsQuery,
) -> Response {
    let Ok(mid) = message_id.trim().parse::<i64>() else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "detail": "Message not found" })),
        )
            .into_response();
    };
    let after_seq = query.after_seq.max(0);
    let limit = query.limit.clamp(1, 1000);

    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        let trace = store
            .get_message_trace(&session_id, mid, after_seq, limit)
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "detail": format!("{e}") })),
                )
                    .into_response()
            })?;
        match trace {
            Some(payload) => Ok::<_, Response>(Json(payload).into_response()),
            None => Ok((
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": "Message not found" })),
            )
                .into_response()),
        }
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

#[derive(Debug, Deserialize)]
pub struct BranchSelectionPayload {
    #[serde(default)]
    pub selected_branches: HashMap<String, Value>,
}

pub async fn update_branch_selection_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
    payload: BranchSelectionPayload,
) -> Response {
    let selected = payload.selected_branches;
    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        if store.get_session(&session_id).ok().flatten().is_none() {
            return Ok::<_, Response>(
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": "Session not found" })),
                )
                    .into_response(),
            );
        }
        let mut updates = Map::new();
        updates.insert(
            "selected_branches".to_string(),
            serde_json::to_value(&selected).unwrap_or_else(|_| json!({})),
        );
        let updated = store
            .update_session_preferences(&session_id, &updates, true)
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "detail": format!("{e}") })),
                )
                    .into_response()
            })?;
        if !updated {
            return Ok((
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": "Session not found" })),
            )
                .into_response());
        }
        Ok(Json(json!({ "selected_branches": selected })).into_response())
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

pub async fn restore_session_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        let restored = store.restore_session(&session_id).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;
        if !restored {
            return Ok::<_, Response>(
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": "Session not found in recycle bin" })),
                )
                    .into_response(),
            );
        }
        let refreshed = store.get_session(&session_id).ok().flatten();
        Ok(Json(json!({ "restored": true, "session": refreshed })).into_response())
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

#[derive(Debug, Deserialize)]
pub struct SessionRenamePayload {
    pub title: String,
}

pub async fn rename_session_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
    payload: SessionRenamePayload,
) -> Response {
    let title = payload.title;
    let char_len = title.chars().count();
    if char_len == 0 || char_len > 100 {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "detail": "title must be 1..=100 characters" })),
        )
            .into_response();
    }
    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        let updated = store
            .update_session_title(&session_id, &title)
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "detail": format!("{e}") })),
                )
                    .into_response()
            })?;
        if !updated {
            return Ok::<_, Response>(
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": "Session not found" })),
                )
                    .into_response(),
            );
        }
        let session = store.get_session(&session_id).ok().flatten();
        Ok(Json(json!({ "session": session })).into_response())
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

#[derive(Debug, Deserialize)]
pub struct SessionReplyLanguagePayload {
    pub language: Option<String>,
}

pub async fn update_reply_language_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
    payload: SessionReplyLanguagePayload,
) -> Response {
    let validated: Option<String> = match payload.language {
        None => None,
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                None
            } else {
                let lower = trimmed.to_ascii_lowercase();
                if SUPPORTED_RESPONSE_LANGUAGES
                    .iter()
                    .any(|&code| code.eq_ignore_ascii_case(&lower))
                {
                    let canonical = SUPPORTED_RESPONSE_LANGUAGES
                        .iter()
                        .find(|&&code| code.eq_ignore_ascii_case(&lower))
                        .copied()
                        .unwrap_or("en");
                    Some(canonical.to_string())
                } else {
                    return (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        Json(json!({
                            "detail": format!("Unsupported reply language: {raw}")
                        })),
                    )
                        .into_response();
                }
            }
        }
    };

    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        if store.get_session(&session_id).ok().flatten().is_none() {
            return Ok::<_, Response>(
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": "Session not found" })),
                )
                    .into_response(),
            );
        }
        let mut updates = Map::new();
        updates.insert(
            "reply_language_override".to_string(),
            match validated {
                Some(code) => Value::String(code),
                None => Value::Null,
            },
        );
        let updated = store
            .update_session_preferences(&session_id, &updates, true)
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "detail": format!("{e}") })),
                )
                    .into_response()
            })?;
        let session = store.get_session(&session_id).ok().flatten();
        if !updated || session.is_none() {
            return Ok((
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": "Session not found" })),
            )
                .into_response());
        }
        Ok(Json(json!({ "session": session })).into_response())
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

/// Native in-workspace `PATCH /api/sessions/{session_id}/organization` handler.
/// Cross-workspace `workspace_id` moves are detected in `native_routes.rs` and proxied to Python.
pub async fn update_session_organization_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
    body: Map<String, Value>,
) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        let Some(session) = store.get_session(&session_id).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?
        else {
            return Ok::<_, Response>(
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": "Session not found" })),
                )
                    .into_response(),
            );
        };

        let mut updates = Map::new();
        let all_prefs = store.list_all_sessions_preferences().map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;

        if let Some(parent_val) = body.get("parent_session_id") {
            let parent_id = parent_val
                .as_str()
                .map(str::trim)
                .unwrap_or("")
                .to_string();
            if parent_id == session_id {
                return Ok((
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "detail": "A session cannot be its own parent" })),
                )
                    .into_response());
            }
            if !parent_id.is_empty() {
                if !all_prefs.contains_key(&parent_id) {
                    return Ok((
                        StatusCode::NOT_FOUND,
                        Json(json!({ "detail": "Parent session not found" })),
                    )
                        .into_response());
                }
                // Walk ancestor chain to prevent parent cycles.
                let mut cursor = Some(parent_id.clone());
                let mut visited = HashSet::new();
                while let Some(curr) = cursor {
                    if curr == session_id {
                        return Ok((
                            StatusCode::BAD_REQUEST,
                            Json(json!({ "detail": "Parent assignment would create a cycle" })),
                        )
                            .into_response());
                    }
                    if !visited.insert(curr.clone()) {
                        break;
                    }
                    cursor = all_prefs
                        .get(&curr)
                        .and_then(|p| p.get("parent_session_id"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned);
                }
            }
            updates.insert("parent_session_id".to_string(), json!(parent_id));
        }

        if let Some(kind_val) = body.get("session_kind") {
            let kind = match kind_val {
                Value::Null => "chat",
                Value::String(s)
                    if matches!(
                        s.as_str(),
                        "chat" | "selection_tutor" | "immersive_reading"
                    ) =>
                {
                    s.as_str()
                }
                _ => {
                    return Ok((
                        StatusCode::UNPROCESSABLE_ENTITY,
                        Json(json!({ "detail": "Invalid session_kind" })),
                    )
                        .into_response());
                }
            };
            updates.insert("session_kind".to_string(), json!(kind));
        }

        if let Some(pinned_val) = body.get("pinned") {
            let pinned = pinned_val.as_bool().unwrap_or(false);
            updates.insert("pinned".to_string(), json!(pinned));
        }

        if let Some(archived_val) = body.get("archived") {
            let archived = archived_val.as_bool().unwrap_or(false);
            updates.insert("archived".to_string(), json!(archived));
        }

        if let Some(src_val) = body.get("tutor_source_message_id") {
            let cur_kind = session
                .preferences
                .get("session_kind")
                .and_then(Value::as_str)
                .unwrap_or("");
            if cur_kind != "selection_tutor" {
                return Ok((
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "detail": "Only a Little Tutor thread has a source message" })),
                )
                    .into_response());
            }
            let parsed_mid: Option<i64> = match src_val {
                Value::Number(n) => n.as_i64().filter(|&v| v > 0),
                Value::String(s) => s.trim().parse::<i64>().ok().filter(|&v| v > 0),
                _ => None,
            };
            if let Some(mid) = parsed_mid {
                let parent_id = session
                    .preferences
                    .get("parent_session_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("");
                let role = if parent_id.is_empty() {
                    None
                } else {
                    store.get_message_role(parent_id, mid).ok().flatten()
                };
                if role.is_none() {
                    return Ok((
                        StatusCode::BAD_REQUEST,
                        Json(json!({
                            "detail": "The source message does not belong to this thread's conversation"
                        })),
                    )
                        .into_response());
                }
                updates.insert("tutor_source_message_id".to_string(), json!(mid));
            } else {
                updates.insert("tutor_source_message_id".to_string(), json!(""));
                updates.insert("tutor_source_backfill_attempted".to_string(), json!(true));
            }
        }

        if !updates.is_empty() {
            store
                .update_session_preferences(&session_id, &updates, true)
                .map_err(|e| {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({ "detail": format!("{e}") })),
                    )
                        .into_response()
                })?;

            if let Some(archived_val) = updates.get("archived") {
                let mut cascade = Map::new();
                cascade.insert("archived".to_string(), archived_val.clone());
                for (cid, prefs) in &all_prefs {
                    if prefs.get("parent_session_id").and_then(Value::as_str)
                        == Some(session_id.as_str())
                    {
                        let _ = store.update_session_preferences(cid, &cascade, true);
                    }
                }
            }
        }

        let refreshed = store.get_session(&session_id).ok().flatten();
        Ok(Json(json!({ "session": refreshed })).into_response())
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

#[derive(Debug, Clone)]
pub struct DeleteTargetsSnapshot {
    pub ordered_targets: Vec<String>,
    pub active_turns: Vec<(String, String)>,
}

/// Snapshot `session_id` and all descendant Little Tutor threads in BFS order (parent before child)
/// together with any active turn IDs on those targets.
pub fn snapshot_delete_targets(
    paths: &RuntimePaths,
    user: &CurrentUser,
    session_id: &str,
) -> Result<Option<DeleteTargetsSnapshot>, Response> {
    let store = open_user_store(paths, user)?;
    if store
        .get_session(session_id)
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?
        .is_none()
    {
        return Ok(None);
    }

    let all_prefs = store.list_all_sessions_preferences().map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("{e}") })),
        )
            .into_response()
    })?;
    let mut children: HashMap<String, Vec<String>> = HashMap::new();
    for (sid, prefs) in &all_prefs {
        if let Some(parent) = prefs.get("parent_session_id").and_then(Value::as_str)
            && !parent.is_empty()
        {
            children
                .entry(parent.to_string())
                .or_default()
                .push(sid.clone());
        }
    }

    let mut ordered = vec![session_id.to_string()];
    let mut seen: HashSet<String> = [session_id.to_string()].into_iter().collect();
    let mut idx = 0;
    while idx < ordered.len() {
        let parent = ordered[idx].clone();
        idx += 1;
        if let Some(kids) = children.get(&parent) {
            for kid in kids {
                if seen.insert(kid.clone()) {
                    ordered.push(kid.clone());
                }
            }
        }
    }

    let mut active_turns = Vec::new();
    for target in &ordered {
        if let Ok(turns) = store.list_active_turns(target) {
            for t in turns {
                active_turns.push((t.id, t.owner_id));
            }
        }
    }
    Ok(Some(DeleteTargetsSnapshot {
        ordered_targets: ordered,
        active_turns,
    }))
}

/// Soft-delete `ordered_targets` in reverse order (descendants first) after active turns are stopped.
pub async fn soft_delete_targets_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
    ordered_targets: Vec<String>,
) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        for target in ordered_targets.iter().rev() {
            let deleted = store.soft_delete_session(target).map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "detail": format!("{e}") })),
                )
                    .into_response()
            })?;
            if !deleted {
                return Ok::<_, Response>(
                    (
                        StatusCode::CONFLICT,
                        Json(json!({ "detail": "Unable to delete conversation" })),
                    )
                        .into_response(),
                );
            }
        }
        Ok(Json(json!({ "deleted": true, "session_id": session_id })).into_response())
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

pub async fn purge_session_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        let purged = store.hard_delete_session(&session_id).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;
        if !purged {
            return Ok::<_, Response>(
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": "Session not found in recycle bin" })),
                )
                    .into_response(),
            );
        }
        Ok(Json(json!({ "purged": true, "session_id": session_id })).into_response())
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

pub async fn delete_turn_by_message_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
    message_id: String,
) -> Response {
    let Ok(mid) = message_id.trim().parse::<i64>() else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "detail": "Message not found" })),
        )
            .into_response();
    };
    let res = tokio::task::spawn_blocking(move || {
        let store = open_user_store(&paths, &user)?;
        let result = store
            .delete_turn_by_message(&session_id, mid)
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "detail": format!("{e}") })),
                )
                    .into_response()
            })?;
        if result.was_active {
            return Ok::<_, Response>(
                (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "detail": "Cannot delete a message while its turn is running or waiting for input"
                    })),
                )
                    .into_response(),
            );
        }
        if !result.deleted {
            return Ok((
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": "Message not found" })),
            )
                .into_response());
        }
        Ok(Json(result).into_response())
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
