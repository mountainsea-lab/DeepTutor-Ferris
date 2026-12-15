//! Phase 3.2 native `/api/question-notebook/*` handlers matching
//! `deeptutor/api/routers/question_notebook.py`.
//!
//! Routes handled natively (15 routes):
//! - `GET    /api/question-notebook/stats`
//! - `GET    /api/question-notebook/materials`
//! - `GET    /api/question-notebook/categories`
//! - `POST   /api/question-notebook/categories`
//! - `PATCH  /api/question-notebook/categories/{category_id}`
//! - `DELETE /api/question-notebook/categories/{category_id}`
//! - `GET    /api/question-notebook/entries`
//! - `POST   /api/question-notebook/entries/upsert` (when no base64 image uploads)
//! - `GET    /api/question-notebook/entries/lookup/by-question`
//! - `GET    /api/question-notebook/entries/{entry_id}`
//! - `PATCH  /api/question-notebook/entries/{entry_id}`
//! - `DELETE /api/question-notebook/entries/{entry_id}` (when no stored answer images)
//! - `POST   /api/question-notebook/entries/categories/bulk`
//! - `POST   /api/question-notebook/entries/{entry_id}/categories`
//! - `DELETE /api/question-notebook/entries/{entry_id}/categories/{category_id}`

use std::collections::HashMap;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_store::{
    QuestionBankEntryPatch, QuestionBankFilter, QuestionBankUpsertInput, SqliteSessionStore,
    StoreError, db_path_for_user,
};
use serde::Deserialize;
use serde_json::{Value, json};

const MAX_VERDICT_CHARS: usize = 32_000;
const VERDICT_RESULTS: &[&str] = &["correct", "incorrect", "partial", "ungraded"];

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn map_store_error(err: StoreError) -> Response {
    match err {
        StoreError::SessionNotFound(msg) => err_resp(StatusCode::NOT_FOUND, msg),
        StoreError::Conflict(msg) => err_resp(StatusCode::CONFLICT, msg),
        StoreError::InvalidInput(msg) => err_resp(StatusCode::UNPROCESSABLE_ENTITY, msg),
        other => err_resp(StatusCode::INTERNAL_SERVER_ERROR, other.to_string()),
    }
}

fn open_user_store(
    paths: &RuntimePaths,
    user: &CurrentUser,
) -> Result<SqliteSessionStore, StoreError> {
    let db_path = db_path_for_user(paths, &user.id, user.is_admin());
    SqliteSessionStore::open(db_path)
}

pub async fn stats_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let res =
        tokio::task::spawn_blocking(move || open_user_store(&paths, &user)?.question_bank_stats())
            .await;
    match res {
        Ok(Ok(stats)) => Json(stats).into_response(),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn materials_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        open_user_store(&paths, &user)?.list_question_bank_materials()
    })
    .await;
    match res {
        Ok(Ok(mats)) => Json(mats).into_response(),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn list_categories_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        open_user_store(&paths, &user)?.list_question_categories()
    })
    .await;
    match res {
        Ok(Ok(cats)) => Json(cats).into_response(),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct CategoryNamePayload {
    pub name: String,
}

pub async fn create_category_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CategoryNamePayload,
) -> Response {
    let trimmed = payload.name.trim().to_string();
    if trimmed.is_empty() || trimmed.chars().count() > 100 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Category name must be between 1 and 100 characters",
        );
    }
    let res = tokio::task::spawn_blocking(move || {
        open_user_store(&paths, &user)?.create_question_category(&trimmed)
    })
    .await;
    match res {
        Ok(Ok(cat)) => (StatusCode::CREATED, Json(cat)).into_response(),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn rename_category_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    category_id: i64,
    payload: CategoryNamePayload,
) -> Response {
    let trimmed = payload.name.trim().to_string();
    if trimmed.is_empty() || trimmed.chars().count() > 100 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Category name must be between 1 and 100 characters",
        );
    }
    let name_ret = payload.name;
    let res = tokio::task::spawn_blocking(move || {
        open_user_store(&paths, &user)?.rename_question_category(category_id, &trimmed)
    })
    .await;
    match res {
        Ok(Ok(true)) => {
            Json(json!({ "updated": true, "id": category_id, "name": name_ret })).into_response()
        }
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Category not found"),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn delete_category_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    category_id: i64,
) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        open_user_store(&paths, &user)?.delete_question_category(category_id)
    })
    .await;
    match res {
        Ok(Ok(true)) => Json(json!({ "deleted": true, "id": category_id })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Category not found"),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct ListEntriesQuery {
    pub category_id: Option<i64>,
    #[serde(default)]
    pub mistakes_only: bool,
    #[serde(default)]
    pub uncategorized: bool,
    pub bookmarked: Option<bool>,
    pub is_correct: Option<bool>,
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub material_id: String,
    #[serde(default)]
    pub section_id: String,
    #[serde(default)]
    pub assessment_type: String,
    #[serde(default)]
    pub result: String,
    #[serde(default)]
    pub mastery_path_id: String,
    #[serde(default)]
    pub knowledge_point_id: String,
    pub resolved: Option<bool>,
    #[serde(default)]
    pub score_trend: String,
    #[serde(default)]
    pub search: String,
    #[serde(default = "default_sort")]
    pub sort: String,
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
}

fn default_sort() -> String {
    "recent".to_string()
}

fn default_limit() -> usize {
    50
}

pub async fn list_entries_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: ListEntriesQuery,
) -> Response {
    if !query.assessment_type.is_empty()
        && !matches!(
            query.assessment_type.as_str(),
            "quiz" | "focus_check" | "qualitative" | "review"
        )
    {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid assessment_type");
    }
    if !query.result.is_empty() && !VERDICT_RESULTS.contains(&query.result.as_str()) {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid result filter");
    }
    if !query.score_trend.is_empty()
        && !matches!(
            query.score_trend.as_str(),
            "new" | "improved" | "declined" | "unchanged"
        )
    {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid score_trend");
    }
    if !matches!(query.sort.as_str(), "recent" | "oldest") {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid sort");
    }

    let filter = QuestionBankFilter {
        category_id: query.category_id,
        mistakes_only: query.mistakes_only,
        uncategorized: query.uncategorized,
        bookmarked: query.bookmarked,
        is_correct: query.is_correct,
        source: query.source,
        material_id: query.material_id,
        section_id: query.section_id,
        assessment_type: query.assessment_type,
        result: query.result,
        mastery_path_id: query.mastery_path_id,
        knowledge_point_id: query.knowledge_point_id,
        resolved: query.resolved,
        score_trend: query.score_trend,
        search: query.search,
        sort: query.sort,
        limit: query.limit.clamp(1, 200),
        offset: query.offset,
    };

    let res = tokio::task::spawn_blocking(move || {
        open_user_store(&paths, &user)?.list_notebook_entries(&filter)
    })
    .await;
    match res {
        Ok(Ok(listing)) => Json(listing).into_response(),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct LookupEntryQuery {
    #[serde(default)]
    pub session_id: String,
    #[serde(default = "default_origin_type")]
    pub origin_type: String,
    #[serde(default)]
    pub origin_ref: String,
    pub question_id: String,
    pub turn_id: Option<String>,
    #[serde(default)]
    pub missing_ok: bool,
}

fn default_origin_type() -> String {
    "conversation".to_string()
}

pub async fn lookup_entry_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: LookupEntryQuery,
) -> Response {
    let sid = query.session_id.trim().to_string();
    let oref = query.origin_ref.trim().to_string();
    let resolved_ref = if !oref.is_empty() { oref } else { sid.clone() };
    if resolved_ref.is_empty() {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "session_id or origin_ref is required",
        );
    }
    if query.origin_type == "conversation" && !sid.is_empty() && resolved_ref != sid {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "conversation origin_ref must match session_id",
        );
    }

    let origin_type = query.origin_type;
    let question_id = query.question_id;
    let turn_id = query.turn_id;
    let missing_ok = query.missing_ok;

    let res = tokio::task::spawn_blocking(move || {
        open_user_store(&paths, &user)?.find_notebook_entry_by_origin(
            &origin_type,
            &resolved_ref,
            &question_id,
            turn_id.as_deref(),
        )
    })
    .await;

    match res {
        Ok(Ok(Some(entry))) => Json(entry).into_response(),
        Ok(Ok(None)) => {
            if missing_ok {
                StatusCode::NO_CONTENT.into_response()
            } else {
                err_resp(StatusCode::NOT_FOUND, "Entry not found")
            }
        }
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn get_entry_handler(paths: RuntimePaths, user: CurrentUser, entry_id: i64) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        open_user_store(&paths, &user)?.get_notebook_entry(entry_id)
    })
    .await;
    match res {
        Ok(Ok(Some(entry))) => Json(entry).into_response(),
        Ok(Ok(None)) => err_resp(StatusCode::NOT_FOUND, "Entry not found"),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct UpsertEntryPayload {
    #[serde(default)]
    pub session_id: String,
    #[serde(default = "default_origin_type")]
    pub origin_type: String,
    #[serde(default)]
    pub origin_ref: String,
    #[serde(default)]
    pub turn_id: String,
    pub question_id: String,
    pub question: String,
    #[serde(default)]
    pub question_type: String,
    #[serde(default)]
    pub options: Option<HashMap<String, String>>,
    #[serde(default)]
    pub correct_answer: String,
    #[serde(default)]
    pub explanation: String,
    #[serde(default)]
    pub difficulty: String,
    #[serde(default)]
    pub user_answer: String,
    #[serde(default)]
    pub user_answer_images: Option<Vec<Value>>,
    #[serde(default = "default_source")]
    pub source: String,
    #[serde(default)]
    pub material_id: String,
    #[serde(default)]
    pub material_title: String,
    #[serde(default)]
    pub section_id: String,
    #[serde(default)]
    pub section_title: String,
    #[serde(default)]
    pub is_correct: bool,
    #[serde(default)]
    pub assessment_type: String,
    #[serde(default)]
    pub result: String,
    #[serde(default)]
    pub mastery_path_id: String,
    #[serde(default)]
    pub knowledge_point_id: String,
    #[serde(default = "default_one")]
    pub attempt_count: i64,
    #[serde(default)]
    pub hints_used: i64,
    pub confidence: Option<f64>,
    pub response_time: Option<f64>,
    pub quality: Option<f64>,
}

fn default_source() -> String {
    "deep_question".to_string()
}

fn default_one() -> i64 {
    1
}

impl UpsertEntryPayload {
    /// Returns `true` if any attached image contains a `base64` upload requiring Python's AttachmentStore.
    pub fn has_base64_images(&self) -> bool {
        self.user_answer_images.as_ref().is_some_and(|imgs| {
            imgs.iter().any(|img| {
                img.get("base64")
                    .and_then(Value::as_str)
                    .is_some_and(|b| !b.trim().is_empty())
            })
        })
    }
}

pub async fn upsert_entry_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: UpsertEntryPayload,
) -> Response {
    let sid = payload.session_id.trim().to_string();
    let mut oref = payload.origin_ref.trim().to_string();
    if payload.origin_type == "conversation" {
        if sid.is_empty() {
            return err_resp(
                StatusCode::UNPROCESSABLE_ENTITY,
                "conversation entries require session_id",
            );
        }
        if !oref.is_empty() && oref != sid {
            return err_resp(
                StatusCode::UNPROCESSABLE_ENTITY,
                "conversation origin_ref must match session_id",
            );
        }
        oref = sid.clone();
    } else if oref.is_empty() {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("{} entries require origin_ref", payload.origin_type),
        );
    }

    let input = QuestionBankUpsertInput {
        session_id: sid,
        origin_type: payload.origin_type,
        origin_ref: oref,
        turn_id: payload.turn_id,
        question_id: payload.question_id,
        question: payload.question,
        question_type: payload.question_type,
        options: payload.options.unwrap_or_default(),
        correct_answer: payload.correct_answer,
        explanation: payload.explanation,
        difficulty: payload.difficulty,
        user_answer: payload.user_answer,
        user_answer_images: payload.user_answer_images,
        source: payload.source,
        material_id: payload.material_id,
        material_title: payload.material_title,
        section_id: payload.section_id,
        section_title: payload.section_title,
        is_correct: payload.is_correct,
        assessment_type: payload.assessment_type,
        result: payload.result,
        mastery_path_id: payload.mastery_path_id,
        knowledge_point_id: payload.knowledge_point_id,
        attempt_count: payload.attempt_count,
        hints_used: payload.hints_used,
        confidence: payload.confidence,
        response_time: payload.response_time,
        quality: payload.quality,
    };

    let res = tokio::task::spawn_blocking(move || {
        open_user_store(&paths, &user)?.upsert_notebook_entry(&input)
    })
    .await;
    match res {
        Ok(Ok(entry)) => Json(entry).into_response(),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct UpdateEntryPayload {
    pub bookmarked: Option<bool>,
    pub followup_session_id: Option<String>,
    pub ai_judgment: Option<String>,
    pub ai_verdict: Option<Value>,
    pub is_correct: Option<bool>,
    pub result: Option<String>,
    pub resolved: Option<bool>,
}

pub async fn update_entry_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    entry_id: i64,
    payload: UpdateEntryPayload,
) -> Response {
    if let Some(ref verdict) = payload.ai_verdict {
        let Some(obj) = verdict.as_object() else {
            return err_resp(
                StatusCode::UNPROCESSABLE_ENTITY,
                "ai_verdict must be an object",
            );
        };
        let v_res = obj.get("result").and_then(Value::as_str);
        let v_final = obj.get("final").and_then(Value::as_bool);
        let (Some(r), Some(fin)) = (v_res, v_final) else {
            return err_resp(
                StatusCode::UNPROCESSABLE_ENTITY,
                "ai_verdict needs a known result and a boolean final",
            );
        };
        if !VERDICT_RESULTS.contains(&r) {
            return err_resp(
                StatusCode::UNPROCESSABLE_ENTITY,
                "ai_verdict needs a known result and a boolean final",
            );
        }
        if fin && r == "ungraded" {
            return err_resp(
                StatusCode::UNPROCESSABLE_ENTITY,
                "an ungraded verdict cannot be final",
            );
        }
        if serde_json::to_string(verdict).map_or(true, |s| s.len() > MAX_VERDICT_CHARS) {
            return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "ai_verdict is too large");
        }
    }

    let mut is_correct = payload.is_correct;
    if let Some(ref res) = payload.result {
        if !VERDICT_RESULTS.contains(&res.as_str()) {
            return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid result value");
        }
        let implied = res == "correct";
        match is_correct {
            None => is_correct = Some(implied),
            Some(c) if c != implied => {
                return err_resp(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "is_correct contradicts result",
                );
            }
            _ => {}
        }
    }

    if payload.bookmarked.is_none()
        && payload.followup_session_id.is_none()
        && payload.ai_judgment.is_none()
        && payload.ai_verdict.is_none()
        && is_correct.is_none()
        && payload.result.is_none()
        && payload.resolved.is_none()
    {
        return err_resp(StatusCode::BAD_REQUEST, "No fields to update");
    }

    let patch = QuestionBankEntryPatch {
        bookmarked: payload.bookmarked,
        followup_session_id: payload.followup_session_id,
        ai_judgment: payload.ai_judgment,
        ai_verdict: payload.ai_verdict,
        is_correct,
        result: payload.result,
        resolved: payload.resolved,
    };

    let res = tokio::task::spawn_blocking(move || {
        open_user_store(&paths, &user)?.update_notebook_entry(entry_id, &patch)
    })
    .await;
    match res {
        Ok(Ok(true)) => Json(json!({ "updated": true, "id": entry_id })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Entry not found"),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

/// Inspect whether `entry_id` exists and whether it owns persisted answer images requiring
/// Python's `AttachmentStore` cleanup.
pub fn entry_has_answer_images(
    paths: &RuntimePaths,
    user: &CurrentUser,
    entry_id: i64,
) -> Result<Option<bool>, StoreError> {
    let store = open_user_store(paths, user)?;
    Ok(store
        .get_notebook_entry(entry_id)?
        .map(|e| !e.user_answer_images.is_empty()))
}

pub async fn delete_entry_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    entry_id: i64,
) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        open_user_store(&paths, &user)?.delete_notebook_entry(entry_id)
    })
    .await;
    match res {
        Ok(Ok(true)) => Json(json!({ "deleted": true, "id": entry_id })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Entry not found"),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct BulkCategoryPayload {
    pub entry_ids: Vec<i64>,
    pub category_id: i64,
    #[serde(default = "default_true")]
    pub link: bool,
}

fn default_true() -> bool {
    true
}

pub async fn bulk_link_entries_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: BulkCategoryPayload,
) -> Response {
    if payload.entry_ids.is_empty() || payload.entry_ids.len() > 500 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "entry_ids must contain 1..=500 entries",
        );
    }
    let requested = payload.entry_ids.len();
    let category_id = payload.category_id;
    let link = payload.link;
    let ids = payload.entry_ids;
    let res = tokio::task::spawn_blocking(move || {
        open_user_store(&paths, &user)?.link_entries_to_category(&ids, category_id, link)
    })
    .await;
    match res {
        Ok(Ok(changed)) => Json(json!({
            "changed": changed,
            "requested": requested,
            "category_id": category_id,
            "link": link,
        }))
        .into_response(),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct CategoryAddPayload {
    pub category_id: i64,
}

pub async fn add_entry_to_category_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    entry_id: i64,
    payload: CategoryAddPayload,
) -> Response {
    let cid = payload.category_id;
    let res = tokio::task::spawn_blocking(move || -> Result<Option<bool>, StoreError> {
        let store = open_user_store(&paths, &user)?;
        if store.get_notebook_entry(entry_id)?.is_none() {
            return Ok(None);
        }
        Ok(Some(store.add_entry_to_category(entry_id, cid)?))
    })
    .await;
    match res {
        Ok(Ok(None)) => err_resp(StatusCode::NOT_FOUND, "Entry not found"),
        Ok(Ok(Some(false))) => err_resp(StatusCode::BAD_REQUEST, "Failed to add to category"),
        Ok(Ok(Some(true))) => Json(json!({
            "added": true,
            "entry_id": entry_id,
            "category_id": cid,
        }))
        .into_response(),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn remove_entry_from_category_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    entry_id: i64,
    category_id: i64,
) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        open_user_store(&paths, &user)?.remove_entry_from_category(entry_id, category_id)
    })
    .await;
    match res {
        Ok(Ok(true)) => Json(json!({
            "removed": true,
            "entry_id": entry_id,
            "category_id": category_id,
        }))
        .into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Link not found"),
        Ok(Err(e)) => map_store_error(e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}
