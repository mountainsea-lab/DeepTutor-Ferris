//! Phase 5B native Rust route wiring merged into `native_routes::router()`:
//! - Mastery Path full write/strategy/map/board/override/sessions/redo endpoints (28 routes)
//! - Practice spaced-repetition & CSV import endpoints under `/api/question-notebook/practice/*` (9 routes)
//! - Native WebSocket streaming AI Quiz Judge (`WS /ws/questions/judge`)

use axum::Router;
use axum::extract::{FromRequest, Multipart, Path, Query, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{get, post, put};
use deeptutor_core_routes::mastery_routes::{
    BindReviewStrategyPayload, CreateTopicPayload, DuplicateStrategyPayload,
    OverrideObjectivePayload, PutMapPayload, PutSourcesPayload, ReviewStrategyPayload,
    SessionModePayload, TopicDraftPayload, mastery_ask_hint_handler,
    mastery_create_review_strategy_handler, mastery_create_topic_handler,
    mastery_delete_review_strategy_handler, mastery_duplicate_review_strategy_handler,
    mastery_get_review_settings_handler, mastery_get_review_strategy_handler,
    mastery_get_topic_handler, mastery_list_review_strategies_handler,
    mastery_list_sessions_handler, mastery_override_objective_handler,
    mastery_progress_board_handler, mastery_progress_delete_handler,
    mastery_progress_events_handler, mastery_progress_init_modules_handler,
    mastery_progress_map_handler, mastery_progress_objective_handler,
    mastery_progress_patch_handler, mastery_progress_redo_handler,
    mastery_progress_skip_question_handler, mastery_put_map_handler,
    mastery_put_path_review_strategy_handler, mastery_put_review_settings_handler,
    mastery_put_review_strategy_handler, mastery_put_session_mode_handler,
    mastery_put_sources_handler, mastery_topics_draft_handler,
};
use deeptutor_core_routes::practice_routes::{
    PracticeAnalyticsQuery, PracticeCheckPayload, PracticeCommitPayload, PracticeQueueQuery,
    PracticeReviewPayload, PracticeSummaryQuery, practice_analytics_handler,
    practice_check_answer_handler, practice_get_question_handler, practice_import_commit_handler,
    practice_import_preview_handler, practice_import_template_handler, practice_queue_handler,
    practice_review_handler, practice_summary_handler,
};
use serde_json::{Map, Value, json};

use crate::native_routes::{
    AppState, parse_json_body, proxy_unported_method, unit_killed_to_original,
};
use crate::original;
use crate::ws_quiz_judge;

pub fn active_routes() -> Vec<&'static str> {
    let mut routes = Vec::new();
    if !unit_killed_to_original("MASTERY") {
        routes.extend([
            "POST /api/mastery-paths/topics/draft",
            "POST /api/mastery-paths/topics",
            "GET /api/mastery-paths/topics/{path_id}",
            "PUT /api/mastery-paths/topics/{path_id}/sources",
            "GET /api/mastery-paths/topics/{path_id}/review-settings",
            "PUT /api/mastery-paths/topics/{path_id}/review-settings",
            "PUT /api/mastery-paths/topics/{path_id}/review-strategy",
            "PUT /api/mastery-paths/topics/{path_id}/map",
            "POST /api/mastery-paths/topics/{path_id}/objectives/{kp_id}/override",
            "GET /api/mastery-paths/topics/{path_id}/sessions",
            "PUT /api/mastery-paths/topics/{path_id}/sessions/{session_id}/mode",
            "GET /api/mastery-paths/topics/{path_id}/ask-hint",
            "GET /api/mastery-paths/review-strategies",
            "POST /api/mastery-paths/review-strategies",
            "GET /api/mastery-paths/review-strategies/{template_id}",
            "PUT /api/mastery-paths/review-strategies/{template_id}",
            "DELETE /api/mastery-paths/review-strategies/{template_id}",
            "POST /api/mastery-paths/review-strategies/{template_id}/duplicate",
            "GET /api/mastery-paths/progress/{book_id}/map",
            "GET /api/mastery-paths/progress/{book_id}/board",
            "GET /api/mastery-paths/progress/{book_id}/objectives/{kp_id}",
            "GET /api/mastery-paths/progress/{book_id}/events",
            "GET /api/mastery-paths/progress/{book_id}/sessions",
            "POST /api/mastery-paths/progress/{book_id}/init-modules",
            "PATCH /api/mastery-paths/progress/{book_id}",
            "DELETE /api/mastery-paths/progress/{book_id}",
            "POST /api/mastery-paths/progress/{book_id}/skip-question",
            "POST /api/mastery-paths/progress/{book_id}/redo",
        ]);
    }
    if !unit_killed_to_original("PRACTICE") {
        routes.extend([
            "GET /api/question-notebook/practice/summary",
            "GET /api/question-notebook/practice/queue",
            "GET /api/question-notebook/practice/analytics",
            "GET /api/question-notebook/practice/questions/{entry_id}",
            "POST /api/question-notebook/practice/questions/{entry_id}/check",
            "POST /api/question-notebook/practice/questions/{entry_id}/review",
            "GET /api/question-notebook/practice/import/template",
            "POST /api/question-notebook/practice/import/preview",
            "POST /api/question-notebook/practice/import/commit",
        ]);
    }
    if !unit_killed_to_original("QUIZ_JUDGE_WS") {
        routes.push("WS /ws/questions/judge");
    }
    routes
}

pub fn router() -> Router<AppState> {
    Router::new()
        // ── Mastery Path Topics (25 new routes on new paths; 3 methods attached directly in native_routes.rs)
        .route(
            "/api/mastery-paths/topics/draft",
            post(route_mastery_topics_draft).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/topics/{path_id}",
            get(route_mastery_get_topic).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/topics/{path_id}/sources",
            put(route_mastery_put_sources).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/topics/{path_id}/review-settings",
            get(route_mastery_get_review_settings)
                .put(route_mastery_put_review_settings)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/topics/{path_id}/review-strategy",
            put(route_mastery_put_path_review_strategy).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/topics/{path_id}/map",
            put(route_mastery_put_map).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/topics/{path_id}/objectives/{kp_id}/override",
            post(route_mastery_override_objective).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/topics/{path_id}/sessions",
            get(route_mastery_list_sessions).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/topics/{path_id}/sessions/{session_id}/mode",
            put(route_mastery_put_session_mode).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/topics/{path_id}/ask-hint",
            get(route_mastery_ask_hint).fallback(proxy_unported_method),
        )
        // ── Mastery Path Review Strategies CRUD ──
        .route(
            "/api/mastery-paths/review-strategies",
            get(route_mastery_list_review_strategies)
                .post(route_mastery_create_review_strategy)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/review-strategies/{template_id}",
            get(route_mastery_get_review_strategy)
                .put(route_mastery_put_review_strategy)
                .delete(route_mastery_delete_review_strategy)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/review-strategies/{template_id}/duplicate",
            post(route_mastery_duplicate_review_strategy).fallback(proxy_unported_method),
        )
        // ── Mastery Path Progress Views & Actions ──
        .route(
            "/api/mastery-paths/progress/{book_id}/map",
            get(route_mastery_progress_map).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/progress/{book_id}/board",
            get(route_mastery_progress_board).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/progress/{book_id}/objectives/{kp_id}",
            get(route_mastery_progress_objective).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/progress/{book_id}/events",
            get(route_mastery_progress_events).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/progress/{book_id}/sessions",
            get(route_mastery_progress_sessions).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/progress/{book_id}/init-modules",
            post(route_mastery_progress_init_modules).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/progress/{book_id}/skip-question",
            post(route_mastery_progress_skip_question).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/progress/{book_id}/redo",
            post(route_mastery_progress_redo).fallback(proxy_unported_method),
        )
        // ── Practice Spaced-Repetition & CSV Import (9 routes) ──
        .route(
            "/api/question-notebook/practice/summary",
            get(route_practice_summary).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/practice/queue",
            get(route_practice_queue).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/practice/analytics",
            get(route_practice_analytics).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/practice/questions/{entry_id}",
            get(route_practice_get_question).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/practice/questions/{entry_id}/check",
            post(route_practice_check_answer).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/practice/questions/{entry_id}/review",
            post(route_practice_review).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/practice/import/template",
            get(route_practice_import_template).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/practice/import/preview",
            post(route_practice_import_preview).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/practice/import/commit",
            post(route_practice_import_commit).fallback(proxy_unported_method),
        )
        // ── Native WebSocket AI Quiz Judge ──
        .route(
            "/ws/questions/judge",
            get(ws_quiz_judge::route_quiz_judge_ws).fallback(proxy_unported_method),
        )
}

// ── Mastery Path Handlers ────────────────────────────────────────────────

fn should_fallback_mastery(state: &AppState) -> bool {
    unit_killed_to_original("MASTERY") || state.core.auth.pocketbase_enabled()
}

async fn route_mastery_topics_draft(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    let payload: TopicDraftPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    mastery_topics_draft_handler(payload).await
}

/// Mounted directly on `/api/mastery-paths/topics` (POST) in `native_routes.rs`.
pub(crate) async fn route_mastery_create_topic(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreateTopicPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    mastery_create_topic_handler(state.core.paths.clone(), user, payload).await
}

async fn route_mastery_get_topic(
    State(state): State<AppState>,
    Path(path_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_get_topic_handler(state.core.paths.clone(), user, path_id).await
}

async fn route_mastery_put_sources(
    State(state): State<AppState>,
    Path(path_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: PutSourcesPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    mastery_put_sources_handler(state.core.paths.clone(), user, path_id, payload).await
}

async fn route_mastery_get_review_settings(
    State(state): State<AppState>,
    Path(path_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_get_review_settings_handler(state.core.paths.clone(), user, path_id).await
}

async fn route_mastery_put_review_settings(
    State(state): State<AppState>,
    Path(path_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: Value = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    mastery_put_review_settings_handler(state.core.paths.clone(), user, path_id, payload).await
}

async fn route_mastery_put_path_review_strategy(
    State(state): State<AppState>,
    Path(path_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: BindReviewStrategyPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    mastery_put_path_review_strategy_handler(state.core.paths.clone(), user, path_id, payload).await
}

async fn route_mastery_put_map(
    State(state): State<AppState>,
    Path(path_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: PutMapPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    mastery_put_map_handler(state.core.paths.clone(), user, path_id, payload).await
}

async fn route_mastery_override_objective(
    State(state): State<AppState>,
    Path((path_id, kp_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: OverrideObjectivePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    mastery_override_objective_handler(state.core.paths.clone(), user, path_id, kp_id, payload)
        .await
}

async fn route_mastery_list_sessions(
    State(state): State<AppState>,
    Path(path_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_list_sessions_handler(state.core.paths.clone(), user, path_id).await
}

async fn route_mastery_put_session_mode(
    State(state): State<AppState>,
    Path((path_id, session_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: SessionModePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    mastery_put_session_mode_handler(state.core.paths.clone(), user, path_id, session_id, payload)
        .await
}

async fn route_mastery_ask_hint(
    State(state): State<AppState>,
    Path(path_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_ask_hint_handler(state.core.paths.clone(), user, path_id).await
}

async fn route_mastery_list_review_strategies(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_list_review_strategies_handler(state.core.paths.clone(), user).await
}

async fn route_mastery_create_review_strategy(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ReviewStrategyPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    mastery_create_review_strategy_handler(state.core.paths.clone(), user, payload).await
}

async fn route_mastery_get_review_strategy(
    State(state): State<AppState>,
    Path(template_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_get_review_strategy_handler(state.core.paths.clone(), user, template_id).await
}

async fn route_mastery_put_review_strategy(
    State(state): State<AppState>,
    Path(template_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ReviewStrategyPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    mastery_put_review_strategy_handler(state.core.paths.clone(), user, template_id, payload).await
}

async fn route_mastery_delete_review_strategy(
    State(state): State<AppState>,
    Path(template_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_delete_review_strategy_handler(state.core.paths.clone(), user, template_id).await
}

async fn route_mastery_duplicate_review_strategy(
    State(state): State<AppState>,
    Path(template_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: DuplicateStrategyPayload = parse_json_body(req).await.unwrap_or_default();
    mastery_duplicate_review_strategy_handler(state.core.paths.clone(), user, template_id, payload)
        .await
}

async fn route_mastery_progress_map(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_progress_map_handler(state.core.paths.clone(), user, book_id).await
}

async fn route_mastery_progress_board(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_progress_board_handler(state.core.paths.clone(), user, book_id).await
}

async fn route_mastery_progress_objective(
    State(state): State<AppState>,
    Path((book_id, kp_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_progress_objective_handler(state.core.paths.clone(), user, book_id, kp_id).await
}

async fn route_mastery_progress_events(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_progress_events_handler(state.core.paths.clone(), user, book_id).await
}

async fn route_mastery_progress_sessions(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_list_sessions_handler(state.core.paths.clone(), user, book_id).await
}

async fn route_mastery_progress_init_modules(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: PutMapPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    mastery_progress_init_modules_handler(state.core.paths.clone(), user, book_id, payload).await
}

/// Mounted directly on `/api/mastery-paths/progress/{book_id}` (PATCH) in `native_routes.rs`.
pub(crate) async fn route_mastery_progress_patch(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let patch: Map<String, Value> = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    mastery_progress_patch_handler(state.core.paths.clone(), user, book_id, patch).await
}

/// Mounted directly on `/api/mastery-paths/progress/{book_id}` (DELETE) in `native_routes.rs`.
pub(crate) async fn route_mastery_progress_delete(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_progress_delete_handler(state.core.paths.clone(), user, book_id).await
}

async fn route_mastery_progress_skip_question(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_progress_skip_question_handler(state.core.paths.clone(), user, book_id).await
}

async fn route_mastery_progress_redo(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_progress_redo_handler(state.core.paths.clone(), user, book_id).await
}

// ── Practice Spaced-Repetition & CSV Import Handlers ─────────────────────

fn should_fallback_practice(state: &AppState) -> bool {
    unit_killed_to_original("PRACTICE") || state.core.auth.pocketbase_enabled()
}

async fn route_practice_summary(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_practice(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<PracticeSummaryQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    practice_summary_handler(state.core.paths.clone(), user, query).await
}

async fn route_practice_queue(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_practice(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<PracticeQueueQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    practice_queue_handler(state.core.paths.clone(), user, query).await
}

async fn route_practice_analytics(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_practice(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<PracticeAnalyticsQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    practice_analytics_handler(state.core.paths.clone(), user, query).await
}

async fn route_practice_get_question(
    State(state): State<AppState>,
    Path(entry_id): Path<i64>,
    req: Request,
) -> Response {
    if should_fallback_practice(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    practice_get_question_handler(state.core.paths.clone(), user, entry_id).await
}

async fn route_practice_check_answer(
    State(state): State<AppState>,
    Path(entry_id): Path<i64>,
    req: Request,
) -> Response {
    if should_fallback_practice(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: PracticeCheckPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    practice_check_answer_handler(state.core.paths.clone(), user, entry_id, payload).await
}

async fn route_practice_review(
    State(state): State<AppState>,
    Path(entry_id): Path<i64>,
    req: Request,
) -> Response {
    if should_fallback_practice(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: PracticeReviewPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    practice_review_handler(state.core.paths.clone(), user, entry_id, payload).await
}

async fn route_practice_import_template(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_practice(&state) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    practice_import_template_handler().await
}

async fn route_practice_import_preview(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_practice(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let multipart = match Multipart::from_request(req, &state).await {
        Ok(mp) => mp,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "detail": format!("Invalid multipart body: {err}") })),
            )
                .into_response();
        }
    };
    practice_import_preview_handler(state.core.paths.clone(), user, multipart).await
}

async fn route_practice_import_commit(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_practice(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: PracticeCommitPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    practice_import_commit_handler(state.core.paths.clone(), user, payload).await
}
