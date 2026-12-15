//! Phase 5C native Rust route wiring merged into `native_routes::router()`:
//! - Immersive Reading & Reading Extensions (48 new HTTP routes -> 56/56 complete parity)
//! - Book Studio (41 HTTP routes under `/api/books/*` + native `WS /ws/books` = 42/42 complete parity)

use axum::Router;
use axum::extract::{FromRequest, Multipart, Path, Query, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{delete, get, patch, post, put};
use deeptutor_core_routes::book_routes::{
    AddChapterPayload, ApplyEditPayload, BookProgressPayload, ChangeBlockTypePayload,
    CompilePagePayload, ConfirmProposalPayload, ConfirmSpinePayload, CreateBookPayload,
    CreateCapturePayload, DeepDivePayload, DeleteBlockPayload, EstimateBasisQuery,
    ExpectedRevisionQuery, GetBookQuery, InsertBlockPayload, LifecyclePayload, ListCapturesQuery,
    ListEditsQuery, MoveBlockPayload, MoveChapterPayload, PageChatSessionPayload,
    QuizAttemptPayload, RefreshFingerprintsQuery, RegenerateBlockPayload, SupplementPayload,
    UpdateBlockPayload, UpdateCapturePayload, UpdateChapterPayload, book_add_chapter_handler,
    book_apply_or_undo_edit_handler, book_block_types_handler, book_change_block_type_handler,
    book_compile_page_handler, book_confirm_proposal_handler, book_confirm_spine_handler,
    book_create_capture_handler, book_create_handler, book_deep_dive_handler,
    book_delete_block_handler, book_delete_chapter_handler, book_delete_handler,
    book_detail_health_handler, book_estimate_basis_handler, book_export_handler, book_get_handler,
    book_get_page_handler, book_get_spine_handler, book_health_check_handler,
    book_insert_block_handler, book_lifecycle_handler, book_list_captures_handler,
    book_list_edits_handler, book_list_handler, book_move_block_handler, book_move_chapter_handler,
    book_page_chat_session_handler, book_patch_capture_handler, book_patch_chapter_handler,
    book_preview_edit_handler, book_progress_bookmark_handler, book_progress_visit_handler,
    book_quiz_attempt_handler, book_refresh_fingerprints_handler, book_regenerate_block_handler,
    book_supplement_handler, book_update_block_handler,
};
use deeptutor_core_routes::reading_routes::{
    CreateEpubPairingPayload, CreateReadingSessionPayload, DuplicateCheckPayload,
    ExportMaterialQuery, ImportUrlsPayload, ImportZimPayload, LibraryMaterialsQuery,
    LinkSessionPayload, PatchReadingSessionPayload, ReadAloudPayload, ReadingBookmarkPayload,
    ReadingPositionPayload, ReadingQuizAnswerPayload, UploadMaterialQuery,
    WorkspaceAddMaterialPayload, WorkspaceOrderPayload, reading_add_bookmark_handler,
    reading_create_epub_pairing_handler, reading_delete_annotation_handler,
    reading_delete_bookmark_handler, reading_delete_epub_pairing_handler,
    reading_delete_material_handler, reading_duplicate_check_handler,
    reading_epub_pairing_candidates_handler, reading_export_material_handler,
    reading_extension_action_handler, reading_get_material_handler, reading_get_position_handler,
    reading_get_raw_handler, reading_get_revision_unit_handler, reading_get_subfile_handler,
    reading_get_transcript_handler, reading_get_unit_handler, reading_import_urls_handler,
    reading_import_zim_article_handler, reading_library_materials_handler,
    reading_list_annotations_handler, reading_list_bookmarks_handler,
    reading_list_epub_pairings_handler, reading_list_extensions_handler,
    reading_list_media_handler, reading_list_revisions_handler, reading_quiz_answer_handler,
    reading_quiz_rewards_handler, reading_read_aloud_handler, reading_retry_material_handler,
    reading_save_annotation_handler, reading_save_position_handler,
    reading_upload_material_handler, reading_workspace_add_material_handler,
    reading_workspace_add_session_link_handler, reading_workspace_ask_hint_handler,
    reading_workspace_create_session_handler, reading_workspace_delete_session_handler,
    reading_workspace_delete_session_link_handler, reading_workspace_export_notebook_handler,
    reading_workspace_list_sessions_handler, reading_workspace_order_materials_handler,
    reading_workspace_organize_notes_handler, reading_workspace_patch_session_handler,
    reading_workspace_remove_material_handler, reading_workspace_set_active_material_handler,
};
use serde_json::{Map, Value, json};

use crate::native_routes::{
    AppState, parse_json_body, proxy_unported_method, unit_killed_to_original,
};
use crate::original;
use crate::ws_books;

pub fn active_routes() -> Vec<&'static str> {
    let mut routes = Vec::new();
    if !unit_killed_to_original("READING") {
        routes.extend([
            "GET /api/reading/library/materials",
            "POST /api/reading/library/duplicate-check",
            "POST /api/reading/library/import-urls",
            "POST /api/reading/library/import-zim-article",
            "POST /api/reading/materials/{material_id}/retry",
            "GET /api/reading/workspaces/{workspace_id}/ask-hint",
            "POST /api/reading/workspaces/{workspace_id}/materials",
            "PUT /api/reading/workspaces/{workspace_id}/materials/order",
            "PUT /api/reading/workspaces/{workspace_id}/materials/{material_id}/active",
            "DELETE /api/reading/workspaces/{workspace_id}/materials/{material_id}",
            "GET /api/reading/workspaces/{workspace_id}/sessions",
            "POST /api/reading/workspaces/{workspace_id}/sessions",
            "PATCH /api/reading/workspaces/{workspace_id}/sessions/{session_id}",
            "DELETE /api/reading/workspaces/{workspace_id}/sessions/{session_id}",
            "POST /api/reading/workspaces/{workspace_id}/sessions/{session_id}/links",
            "DELETE /api/reading/workspaces/{workspace_id}/sessions/{session_id}/links/{target_session_id}",
            "POST /api/reading/workspaces/{workspace_id}/notes/organize",
            "POST /api/reading/workspaces/{workspace_id}/notebook",
            "POST /api/reading/materials",
            "GET /api/reading/materials/{material_id}",
            "DELETE /api/reading/materials/{material_id}",
            "GET /api/reading/materials/{material_id}/epub-pairing-candidates",
            "GET /api/reading/epub-pairings",
            "POST /api/reading/epub-pairings",
            "DELETE /api/reading/epub-pairings/{pairing_id}",
            "GET /api/reading/materials/{material_id}/transcript",
            "GET /api/reading/materials/{material_id}/units/{locator}",
            "GET /api/reading/materials/{material_id}/revisions",
            "GET /api/reading/materials/{material_id}/revisions/{revision}/units/{locator}",
            "GET /api/reading/materials/{material_id}/raw",
            "GET /api/reading/materials/{material_id}/render",
            "GET /api/reading/materials/{material_id}/assets/{asset_name}",
            "GET /api/reading/materials/{material_id}/media",
            "GET /api/reading/materials/{material_id}/media/{name}",
            "GET /api/reading/materials/{material_id}/annotations",
            "PUT /api/reading/materials/{material_id}/annotations",
            "DELETE /api/reading/materials/{material_id}/annotations/{annotation_id}",
            "GET /api/reading/materials/{material_id}/position",
            "PUT /api/reading/materials/{material_id}/position",
            "GET /api/reading/materials/{material_id}/bookmarks",
            "POST /api/reading/materials/{material_id}/bookmarks",
            "DELETE /api/reading/materials/{material_id}/bookmarks/{bookmark_id}",
            "GET /api/reading/materials/{material_id}/export",
            "GET /api/reading/extensions",
            "POST /api/reading/materials/{material_id}/read-aloud",
            "POST /api/reading/materials/{material_id}/extensions/{extension_id}/actions/{action}",
            "POST /api/reading/materials/{material_id}/extensions/quiz/answers",
            "GET /api/reading/materials/{material_id}/quiz/rewards",
        ]);
    }
    if !unit_killed_to_original("BOOKS") {
        routes.extend([
            "GET /api/books/health",
            "GET /api/books/estimate-basis",
            "GET /api/books/block-types",
            "GET /api/books",
            "POST /api/books",
            "GET /api/books/{book_id}",
            "DELETE /api/books/{book_id}",
            "GET /api/books/{book_id}/spine",
            "GET /api/books/{book_id}/pages/{page_id}",
            "GET /api/books/{book_id}/learning-captures",
            "POST /api/books/{book_id}/learning-captures",
            "PATCH /api/books/{book_id}/learning-captures/{capture_id}",
            "POST /api/books/confirm-proposal",
            "POST /api/books/confirm-spine",
            "POST /api/books/compile-page",
            "POST /api/books/regenerate-block",
            "POST /api/books/insert-block",
            "POST /api/books/delete-block",
            "POST /api/books/move-block",
            "POST /api/books/change-block-type",
            "POST /api/books/update-block",
            "POST /api/books/{book_id}/chapters",
            "PATCH /api/books/{book_id}/chapters/{chapter_id}",
            "DELETE /api/books/{book_id}/chapters/{chapter_id}",
            "POST /api/books/{book_id}/chapters/{chapter_id}/move",
            "POST /api/books/deep-dive",
            "POST /api/books/quiz-attempt",
            "POST /api/books/progress/visit",
            "POST /api/books/progress/bookmark",
            "GET /api/books/{book_id}/export",
            "GET /api/books/{book_id}/health",
            "POST /api/books/{book_id}/refresh-fingerprints",
            "POST /api/books/supplement",
            "POST /api/books/page-chat-session",
            "POST /api/books/resume",
            "POST /api/books/pause",
            "POST /api/books/rebuild",
            "POST /api/books/{book_id}/edits/preview",
            "GET /api/books/{book_id}/edits",
            "POST /api/books/{book_id}/edits/{edit_id}/apply",
            "POST /api/books/{book_id}/edits/{edit_id}/undo",
            "WS /ws/books",
        ]);
    }
    routes
}

pub fn router() -> Router<AppState> {
    Router::new()
        // ── Immersive Reading (47 routes on new paths; POST /api/reading/materials attached in native_routes.rs)
        .route(
            "/api/reading/library/materials",
            get(route_reading_library_materials).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/library/duplicate-check",
            post(route_reading_duplicate_check).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/library/import-urls",
            post(route_reading_import_urls).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/library/import-zim-article",
            post(route_reading_import_zim).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/retry",
            post(route_reading_retry_material).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces/{workspace_id}/ask-hint",
            get(route_reading_ws_ask_hint).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces/{workspace_id}/materials",
            post(route_reading_ws_add_material).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces/{workspace_id}/materials/order",
            put(route_reading_ws_order_materials).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces/{workspace_id}/materials/{material_id}/active",
            put(route_reading_ws_active_material).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces/{workspace_id}/materials/{material_id}",
            delete(route_reading_ws_remove_material).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces/{workspace_id}/sessions",
            get(route_reading_ws_list_sessions)
                .post(route_reading_ws_create_session)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces/{workspace_id}/sessions/{session_id}",
            patch(route_reading_ws_patch_session)
                .delete(route_reading_ws_delete_session)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces/{workspace_id}/sessions/{session_id}/links",
            post(route_reading_ws_add_session_link).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces/{workspace_id}/sessions/{session_id}/links/{target_session_id}",
            delete(route_reading_ws_delete_session_link).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces/{workspace_id}/notes/organize",
            post(route_reading_ws_organize_notes).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces/{workspace_id}/notebook",
            post(route_reading_ws_export_notebook).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}",
            get(route_reading_get_material)
                .delete(route_reading_delete_material)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/epub-pairing-candidates",
            get(route_reading_epub_candidates).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/epub-pairings",
            get(route_reading_list_epub_pairings)
                .post(route_reading_create_epub_pairing)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/epub-pairings/{pairing_id}",
            delete(route_reading_delete_epub_pairing).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/transcript",
            get(route_reading_get_transcript).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/units/{locator}",
            get(route_reading_get_unit).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/revisions",
            get(route_reading_list_revisions).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/revisions/{revision}/units/{locator}",
            get(route_reading_get_revision_unit).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/raw",
            get(route_reading_get_raw).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/render",
            get(route_reading_get_render).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/assets/{asset_name}",
            get(route_reading_get_asset).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/media",
            get(route_reading_list_media).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/media/{name}",
            get(route_reading_get_media).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/annotations",
            get(route_reading_list_annotations)
                .put(route_reading_save_annotation)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/annotations/{annotation_id}",
            delete(route_reading_delete_annotation).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/position",
            get(route_reading_get_position)
                .put(route_reading_save_position)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/bookmarks",
            get(route_reading_list_bookmarks)
                .post(route_reading_add_bookmark)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/bookmarks/{bookmark_id}",
            delete(route_reading_delete_bookmark).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/export",
            get(route_reading_export_material).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/extensions",
            get(route_reading_list_extensions).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/read-aloud",
            post(route_reading_read_aloud).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/extensions/{extension_id}/actions/{action}",
            post(route_reading_extension_action).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/extensions/quiz/answers",
            post(route_reading_quiz_answer).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials/{material_id}/quiz/rewards",
            get(route_reading_quiz_rewards).fallback(proxy_unported_method),
        )
        // ── Book Studio (41 HTTP routes + WS /ws/books) ────────────────────
        .route(
            "/api/books/health",
            get(route_book_health).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/estimate-basis",
            get(route_book_estimate_basis).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/block-types",
            get(route_book_block_types).fallback(proxy_unported_method),
        )
        .route(
            "/api/books",
            get(route_book_list)
                .post(route_book_create)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/books/confirm-proposal",
            post(route_book_confirm_proposal).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/confirm-spine",
            post(route_book_confirm_spine).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/compile-page",
            post(route_book_compile_page).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/regenerate-block",
            post(route_book_regenerate_block).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/insert-block",
            post(route_book_insert_block).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/delete-block",
            post(route_book_delete_block).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/move-block",
            post(route_book_move_block).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/change-block-type",
            post(route_book_change_block_type).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/update-block",
            post(route_book_update_block).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/deep-dive",
            post(route_book_deep_dive).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/quiz-attempt",
            post(route_book_quiz_attempt).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/progress/visit",
            post(route_book_progress_visit).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/progress/bookmark",
            post(route_book_progress_bookmark).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/supplement",
            post(route_book_supplement).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/page-chat-session",
            post(route_book_page_chat_session).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/resume",
            post(route_book_resume).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/pause",
            post(route_book_pause).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/rebuild",
            post(route_book_rebuild).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}",
            get(route_book_get)
                .delete(route_book_delete)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/spine",
            get(route_book_get_spine).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/pages/{page_id}",
            get(route_book_get_page).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/learning-captures",
            get(route_book_list_captures)
                .post(route_book_create_capture)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/learning-captures/{capture_id}",
            patch(route_book_patch_capture).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/chapters",
            post(route_book_add_chapter).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/chapters/{chapter_id}",
            patch(route_book_patch_chapter)
                .delete(route_book_delete_chapter)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/chapters/{chapter_id}/move",
            post(route_book_move_chapter).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/export",
            get(route_book_export).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/health",
            get(route_book_detail_health).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/refresh-fingerprints",
            post(route_book_refresh_fingerprints).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/edits/preview",
            post(route_book_preview_edit).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/edits",
            get(route_book_list_edits).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/edits/{edit_id}/apply",
            post(route_book_apply_edit).fallback(proxy_unported_method),
        )
        .route(
            "/api/books/{book_id}/edits/{edit_id}/undo",
            post(route_book_undo_edit).fallback(proxy_unported_method),
        )
        .route(
            "/ws/books",
            get(ws_books::route_books_ws).fallback(proxy_unported_method),
        )
}

// ── Reading Wrappers ─────────────────────────────────────────────────────

fn should_fallback_reading(state: &AppState) -> bool {
    unit_killed_to_original("READING") || state.core.auth.pocketbase_enabled()
}

/// Mounted directly on `/api/reading/materials` (POST) in `native_routes.rs`.
pub(crate) async fn route_reading_upload_material(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<UploadMaterialQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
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
    reading_upload_material_handler(state.core.paths.clone(), user, query, multipart).await
}

async fn route_reading_library_materials(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<LibraryMaterialsQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    reading_library_materials_handler(state.core.paths.clone(), user, query).await
}

async fn route_reading_duplicate_check(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: DuplicateCheckPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_duplicate_check_handler(state.core.paths.clone(), user, payload).await
}

async fn route_reading_import_urls(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ImportUrlsPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_import_urls_handler(state.core.paths.clone(), user, payload).await
}

async fn route_reading_import_zim(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ImportZimPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_import_zim_article_handler(state.core.paths.clone(), user, payload).await
}

async fn route_reading_retry_material(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_retry_material_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_reading_ws_ask_hint(
    State(state): State<AppState>,
    Path(workspace_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_workspace_ask_hint_handler(state.core.paths.clone(), user, workspace_id).await
}

async fn route_reading_ws_add_material(
    State(state): State<AppState>,
    Path(workspace_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: WorkspaceAddMaterialPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_workspace_add_material_handler(state.core.paths.clone(), user, workspace_id, payload)
        .await
}

async fn route_reading_ws_order_materials(
    State(state): State<AppState>,
    Path(workspace_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: WorkspaceOrderPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_workspace_order_materials_handler(state.core.paths.clone(), user, workspace_id, payload)
        .await
}

async fn route_reading_ws_active_material(
    State(state): State<AppState>,
    Path((workspace_id, material_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_workspace_set_active_material_handler(
        state.core.paths.clone(),
        user,
        workspace_id,
        material_id,
    )
    .await
}

async fn route_reading_ws_remove_material(
    State(state): State<AppState>,
    Path((workspace_id, material_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_workspace_remove_material_handler(
        state.core.paths.clone(),
        user,
        workspace_id,
        material_id,
    )
    .await
}

async fn route_reading_ws_list_sessions(
    State(state): State<AppState>,
    Path(workspace_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_workspace_list_sessions_handler(state.core.paths.clone(), user, workspace_id).await
}

async fn route_reading_ws_create_session(
    State(state): State<AppState>,
    Path(workspace_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreateReadingSessionPayload = parse_json_body(req).await.unwrap_or_default();
    reading_workspace_create_session_handler(state.core.paths.clone(), user, workspace_id, payload)
        .await
}

async fn route_reading_ws_patch_session(
    State(state): State<AppState>,
    Path((workspace_id, session_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: PatchReadingSessionPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_workspace_patch_session_handler(
        state.core.paths.clone(),
        user,
        workspace_id,
        session_id,
        payload,
    )
    .await
}

async fn route_reading_ws_delete_session(
    State(state): State<AppState>,
    Path((workspace_id, session_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_workspace_delete_session_handler(
        state.core.paths.clone(),
        user,
        workspace_id,
        session_id,
    )
    .await
}

async fn route_reading_ws_add_session_link(
    State(state): State<AppState>,
    Path((workspace_id, session_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: LinkSessionPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_workspace_add_session_link_handler(
        state.core.paths.clone(),
        user,
        workspace_id,
        session_id,
        payload,
    )
    .await
}

async fn route_reading_ws_delete_session_link(
    State(state): State<AppState>,
    Path((workspace_id, session_id, target_session_id)): Path<(String, String, String)>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_workspace_delete_session_link_handler(
        state.core.paths.clone(),
        user,
        workspace_id,
        session_id,
        target_session_id,
    )
    .await
}

async fn route_reading_ws_organize_notes(
    State(state): State<AppState>,
    Path(workspace_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_workspace_organize_notes_handler(state.core.paths.clone(), user, workspace_id).await
}

async fn route_reading_ws_export_notebook(
    State(state): State<AppState>,
    Path(workspace_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_workspace_export_notebook_handler(state.core.paths.clone(), user, workspace_id).await
}

async fn route_reading_get_material(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_get_material_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_reading_delete_material(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_delete_material_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_reading_epub_candidates(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_epub_pairing_candidates_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_reading_list_epub_pairings(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_list_epub_pairings_handler(state.core.paths.clone(), user).await
}

async fn route_reading_create_epub_pairing(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreateEpubPairingPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_create_epub_pairing_handler(state.core.paths.clone(), user, payload).await
}

async fn route_reading_delete_epub_pairing(
    State(state): State<AppState>,
    Path(pairing_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_delete_epub_pairing_handler(state.core.paths.clone(), user, pairing_id).await
}

async fn route_reading_get_transcript(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_get_transcript_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_reading_get_unit(
    State(state): State<AppState>,
    Path((material_id, locator)): Path<(String, usize)>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_get_unit_handler(state.core.paths.clone(), user, material_id, locator).await
}

async fn route_reading_list_revisions(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_list_revisions_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_reading_get_revision_unit(
    State(state): State<AppState>,
    Path((material_id, revision, locator)): Path<(String, usize, usize)>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_get_revision_unit_handler(
        state.core.paths.clone(),
        user,
        material_id,
        revision,
        locator,
    )
    .await
}

async fn route_reading_get_raw(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_get_raw_handler(state.core.paths.clone(), user, material_id, false).await
}

async fn route_reading_get_render(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_get_raw_handler(state.core.paths.clone(), user, material_id, true).await
}

async fn route_reading_get_asset(
    State(state): State<AppState>,
    Path((material_id, asset_name)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_get_subfile_handler(
        state.core.paths.clone(),
        user,
        material_id,
        "assets",
        asset_name,
    )
    .await
}

async fn route_reading_list_media(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_list_media_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_reading_get_media(
    State(state): State<AppState>,
    Path((material_id, name)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_get_subfile_handler(state.core.paths.clone(), user, material_id, "media", name).await
}

async fn route_reading_list_annotations(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_list_annotations_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_reading_save_annotation(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: Map<String, Value> = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_save_annotation_handler(state.core.paths.clone(), user, material_id, payload).await
}

async fn route_reading_delete_annotation(
    State(state): State<AppState>,
    Path((material_id, annotation_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_delete_annotation_handler(state.core.paths.clone(), user, material_id, annotation_id)
        .await
}

async fn route_reading_get_position(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_get_position_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_reading_save_position(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ReadingPositionPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_save_position_handler(state.core.paths.clone(), user, material_id, payload).await
}

async fn route_reading_list_bookmarks(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_list_bookmarks_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_reading_add_bookmark(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ReadingBookmarkPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_add_bookmark_handler(state.core.paths.clone(), user, material_id, payload).await
}

async fn route_reading_delete_bookmark(
    State(state): State<AppState>,
    Path((material_id, bookmark_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_delete_bookmark_handler(state.core.paths.clone(), user, material_id, bookmark_id).await
}

async fn route_reading_export_material(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<ExportMaterialQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    reading_export_material_handler(state.core.paths.clone(), user, material_id, query).await
}

async fn route_reading_list_extensions(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    reading_list_extensions_handler().await
}

async fn route_reading_read_aloud(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ReadAloudPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_read_aloud_handler(state.core.paths.clone(), user, material_id, payload).await
}

async fn route_reading_extension_action(
    State(state): State<AppState>,
    Path((material_id, extension_id, action)): Path<(String, String, String)>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: Map<String, Value> = parse_json_body(req).await.unwrap_or_default();
    reading_extension_action_handler(
        state.core.paths.clone(),
        user,
        material_id,
        extension_id,
        action,
        payload,
    )
    .await
}

async fn route_reading_quiz_answer(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ReadingQuizAnswerPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_quiz_answer_handler(state.core.paths.clone(), user, material_id, payload).await
}

async fn route_reading_quiz_rewards(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_quiz_rewards_handler(state.core.paths.clone(), user, material_id).await
}

// ── Book Studio Wrappers ─────────────────────────────────────────────────

fn should_fallback_books(state: &AppState) -> bool {
    unit_killed_to_original("BOOKS") || state.core.auth.pocketbase_enabled()
}

async fn route_book_health(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    book_health_check_handler().await
}

async fn route_book_estimate_basis(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    let query = Query::<EstimateBasisQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    book_estimate_basis_handler(query).await
}

async fn route_book_block_types(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    book_block_types_handler().await
}

async fn route_book_list(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    book_list_handler(state.core.paths.clone(), user).await
}

async fn route_book_create(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreateBookPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_create_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_get(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<GetBookQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    book_get_handler(state.core.paths.clone(), user, book_id, query).await
}

async fn route_book_delete(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    book_delete_handler(state.core.paths.clone(), user, book_id).await
}

async fn route_book_get_spine(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    book_get_spine_handler(state.core.paths.clone(), user, book_id).await
}

async fn route_book_get_page(
    State(state): State<AppState>,
    Path((book_id, page_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    book_get_page_handler(state.core.paths.clone(), user, book_id, page_id).await
}

async fn route_book_list_captures(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<ListCapturesQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    book_list_captures_handler(state.core.paths.clone(), user, book_id, query).await
}

async fn route_book_create_capture(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreateCapturePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_create_capture_handler(state.core.paths.clone(), user, book_id, payload).await
}

async fn route_book_patch_capture(
    State(state): State<AppState>,
    Path((book_id, capture_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: UpdateCapturePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_patch_capture_handler(state.core.paths.clone(), user, book_id, capture_id, payload).await
}

async fn route_book_confirm_proposal(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ConfirmProposalPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_confirm_proposal_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_confirm_spine(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ConfirmSpinePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_confirm_spine_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_compile_page(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CompilePagePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_compile_page_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_regenerate_block(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: RegenerateBlockPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_regenerate_block_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_insert_block(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: InsertBlockPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_insert_block_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_delete_block(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: DeleteBlockPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_delete_block_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_move_block(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: MoveBlockPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_move_block_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_change_block_type(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ChangeBlockTypePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_change_block_type_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_update_block(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: UpdateBlockPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_update_block_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_add_chapter(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: AddChapterPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_add_chapter_handler(state.core.paths.clone(), user, book_id, payload).await
}

async fn route_book_patch_chapter(
    State(state): State<AppState>,
    Path((book_id, chapter_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: UpdateChapterPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_patch_chapter_handler(state.core.paths.clone(), user, book_id, chapter_id, payload).await
}

async fn route_book_delete_chapter(
    State(state): State<AppState>,
    Path((book_id, chapter_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<ExpectedRevisionQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    book_delete_chapter_handler(state.core.paths.clone(), user, book_id, chapter_id, query).await
}

async fn route_book_move_chapter(
    State(state): State<AppState>,
    Path((book_id, chapter_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: MoveChapterPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_move_chapter_handler(state.core.paths.clone(), user, book_id, chapter_id, payload).await
}

async fn route_book_deep_dive(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: DeepDivePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_deep_dive_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_quiz_attempt(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: QuizAttemptPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_quiz_attempt_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_progress_visit(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: BookProgressPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_progress_visit_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_progress_bookmark(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: BookProgressPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_progress_bookmark_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_export(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    book_export_handler(state.core.paths.clone(), user, book_id).await
}

async fn route_book_detail_health(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    book_detail_health_handler(state.core.paths.clone(), user, book_id).await
}

async fn route_book_refresh_fingerprints(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<RefreshFingerprintsQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    book_refresh_fingerprints_handler(state.core.paths.clone(), user, book_id, query).await
}

async fn route_book_supplement(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: SupplementPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_supplement_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_page_chat_session(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: PageChatSessionPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_page_chat_session_handler(state.core.paths.clone(), user, payload).await
}

async fn route_book_resume(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: LifecyclePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_lifecycle_handler(state.core.paths.clone(), user, payload, "resume").await
}

async fn route_book_pause(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: LifecyclePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_lifecycle_handler(state.core.paths.clone(), user, payload, "pause").await
}

async fn route_book_rebuild(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: LifecyclePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_lifecycle_handler(state.core.paths.clone(), user, payload, "rebuild").await
}

async fn route_book_preview_edit(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: Map<String, Value> = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_preview_edit_handler(state.core.paths.clone(), user, book_id, payload).await
}

async fn route_book_list_edits(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<ListEditsQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    book_list_edits_handler(state.core.paths.clone(), user, book_id, query).await
}

async fn route_book_apply_edit(
    State(state): State<AppState>,
    Path((book_id, edit_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ApplyEditPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_apply_or_undo_edit_handler(
        state.core.paths.clone(),
        user,
        book_id,
        edit_id,
        payload,
        false,
    )
    .await
}

async fn route_book_undo_edit(
    State(state): State<AppState>,
    Path((book_id, edit_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_books(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ApplyEditPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    book_apply_or_undo_edit_handler(
        state.core.paths.clone(),
        user,
        book_id,
        edit_id,
        payload,
        true,
    )
    .await
}
