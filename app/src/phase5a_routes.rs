//! Phase 5A native Rust route wiring merged into `native_routes::router()`:
//! - File Delivery (`/files/outputs/*`, `/files/attachments/*`), Persistent File Library (`/files/library/*`),
//!   Creations (`/api/creations/drafts/*`), and Admin Workspace File Manager (`/api/settings/workspace/files*`)
//! - Workspace CRUD & Resource Catalog (`/api/settings/workspace*`)
//! - Agent Config (`/api/agent-config/*`) & Capabilities Settings (`/api/capabilities/settings`)
//! - System Diagnostics, Update Info & Live Connectivity Probes (`/api/system/{status,update*,test/*}`)
//! - Settings Advanced Probes, Readiness, Customization, Tour Complete & Usage (`/api/settings/*`)
//! - Auth Profile, Avatar, Password & Admin User Management (`/api/auth/{profile*,avatar/*,users*}`)
//! - Multi-User Grants, Guardianships & Resources (`/api/multi-user/*`)

use axum::Router;
use axum::extract::{FromRequest, Multipart, Path, Query, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{delete, get, patch, post, put};
use deeptutor_core_routes::business_tail_routes::{
    ManagedUpdateRequest, system_update_post_handler,
};
use deeptutor_core_routes::files_routes::{
    ApproveCreationPayload, LibraryListQuery, LibrarySearchQuery, WorkspaceFilesQuery,
    WsCreateFolderPayload, WsDeletePayload, WsRenamePayload, WsRestorePayload,
    creations_approve_draft_handler, creations_get_draft_handler, file_library_delete_handler,
    file_library_download_handler, file_library_get_handler, file_library_list_handler,
    file_library_restore_handler, file_library_search_handler, file_library_upload_handler,
    serve_attachment_file_handler, serve_output_file_handler, ws_files_create_folder_handler,
    ws_files_delete_handler, ws_files_get_grant_handler, ws_files_list_handler,
    ws_files_preview_handler, ws_files_rename_handler, ws_files_restore_handler,
    ws_files_set_grant_handler, ws_files_trash_handler, ws_files_upload_handler,
};
use deeptutor_core_routes::users_routes::{
    AdminCreateUserPayload, AdminResetPasswordPayload, AuthorizeGuardianPayload,
    BatchDeleteUsersPayload, BookPermissionPayload, ChangePasswordPayload, ListGuardiansQuery,
    PutGrantPayload, SetRolePayload, UpdateProfilePayload, auth_admin_batch_delete_users_handler,
    auth_admin_create_user_handler, auth_admin_delete_user_handler,
    auth_admin_get_learner_profile_handler, auth_admin_put_learner_profile_handler,
    auth_admin_reset_password_handler, auth_admin_set_role_handler, auth_change_password_handler,
    auth_delete_avatar_handler, auth_get_avatar_handler, auth_get_profile_handler,
    auth_get_self_learner_profile_handler, auth_list_users_handler, auth_put_profile_handler,
    auth_put_self_learner_profile_handler, auth_upload_avatar_handler,
    multi_user_admin_books_handler, multi_user_admin_resources_handler,
    multi_user_create_guardian_handler, multi_user_delete_guardian_handler,
    multi_user_get_book_permission_handler, multi_user_get_grants_handler,
    multi_user_list_guardians_handler, multi_user_list_users_handler,
    multi_user_my_guardianships_handler, multi_user_put_book_permission_handler,
    multi_user_put_grants_handler,
};
use deeptutor_core_routes::workspace_system_routes::{
    BrowseFoldersQuery, CreateWorkspacePayload, ProviderProbePayload, ResourceUsageQuery,
    UpdateCheckSettingsPayload, UpdateWorkspacePayload, WorkspacePathPayload,
    agent_config_get_handler, agent_config_list_handler, capabilities_settings_get_handler,
    capabilities_settings_put_handler, settings_fetch_models_handler,
    settings_get_chat_starters_handler, settings_get_page_customization_handler,
    settings_llm_options_handler, settings_put_chat_starters_handler,
    settings_put_page_customization_section_handler, settings_readiness_handler,
    settings_test_provider_handler, settings_tour_complete_handler, settings_usage_handler,
    system_status_handler, system_test_embeddings_handler, system_test_llm_handler,
    system_test_search_handler, system_update_check_handler, system_update_get_handler,
    system_update_settings_put_handler, workspace_browse_folders_handler,
    workspace_create_registration_handler, workspace_get_settings_handler,
    workspace_patch_registration_handler, workspace_put_settings_handler,
    workspace_resource_usage_handler, workspace_resources_handler, workspace_validate_handler,
};
use serde_json::{Value, json};

use crate::native_routes::{
    AppState, parse_json_body, proxy_unported_method, unit_killed_to_original,
};
use crate::original;

pub fn active_routes() -> Vec<&'static str> {
    let mut routes = Vec::new();
    if !unit_killed_to_original("FILES") {
        routes.extend([
            "GET /files/outputs/{*output_path}",
            "GET /files/attachments/{session_id}/{attachment_id}/{*filename}",
            "GET /files/library",
            "POST /files/library",
            "GET /files/library/",
            "POST /files/library/",
            "GET /files/library/search",
            "GET /files/library/{file_id}",
            "GET /files/library/{file_id}/download",
            "DELETE /files/library/{file_id}",
            "POST /files/library/{file_id}/restore",
            "GET /api/creations/drafts/{draft_id}",
            "POST /api/creations/drafts/{draft_id}/approve",
            "GET /api/settings/workspace/files",
            "GET /api/settings/workspace/files/grant",
            "POST /api/settings/workspace/files/grant",
            "DELETE /api/settings/workspace/files/grant",
            "POST /api/settings/workspace/files/folders",
            "POST /api/settings/workspace/files/upload",
            "PATCH /api/settings/workspace/files/rename",
            "DELETE /api/settings/workspace/files",
            "GET /api/settings/workspace/files/trash",
            "POST /api/settings/workspace/files/restore",
            "GET /api/settings/workspace/files/preview",
        ]);
    }
    if !unit_killed_to_original("WORKSPACE") {
        routes.extend([
            "GET /api/settings/workspace",
            "PUT /api/settings/workspace",
            "POST /api/settings/workspace/validate",
            "GET /api/settings/workspace/folders",
            "POST /api/settings/workspace/registrations",
            "PATCH /api/settings/workspace/registrations/{workspace_id}",
            "GET /api/settings/workspace/resources",
            "GET /api/settings/workspace/resource-usage",
        ]);
    }
    if !unit_killed_to_original("AGENT_CONFIG") {
        routes.extend([
            "GET /api/agent-config/agents",
            "GET /api/agent-config/agents/{agent_type}",
            "GET /api/capabilities/settings",
            "PUT /api/capabilities/settings",
        ]);
    }
    if !unit_killed_to_original("SYSTEM_CORE") {
        routes.extend([
            "GET /api/system/status",
            "GET /api/system/update",
            "POST /api/system/update",
            "POST /api/system/update/check",
            "PUT /api/system/update/settings",
            "POST /api/system/test/llm",
            "POST /api/system/test/embeddings",
            "POST /api/system/test/search",
        ]);
    }
    if !unit_killed_to_original("SETTINGS_CATALOG") {
        routes.extend([
            "POST /api/settings/test-provider",
            "POST /api/settings/fetch-models",
            "GET /api/settings/llm-options",
            "GET /api/settings/readiness",
        ]);
    }
    if !unit_killed_to_original("SETTINGS_UI") {
        routes.extend([
            "GET /api/settings/chat-starters",
            "PUT /api/settings/chat-starters",
            "GET /api/settings/page-customization",
            "PUT /api/settings/page-customization/chat",
            "PUT /api/settings/page-customization/learning",
            "POST /api/settings/tour/complete",
            "GET /api/settings/usage",
        ]);
    }
    if !unit_killed_to_original("AUTH") {
        routes.extend([
            "GET /api/auth/profile",
            "PUT /api/auth/profile",
            "PUT /api/auth/profile/avatar",
            "DELETE /api/auth/profile/avatar",
            "GET /api/auth/avatar/{user_id}",
            "PUT /api/auth/profile/password",
            "GET /api/auth/profile/learner-profile",
            "PUT /api/auth/profile/learner-profile",
            "GET /api/auth/users",
            "POST /api/auth/users",
            "DELETE /api/auth/users/{username}",
            "POST /api/auth/users/batch-delete",
            "PUT /api/auth/users/{username}/role",
            "PUT /api/auth/users/{username}/password",
            "GET /api/auth/users/{username}/learner-profile",
            "PUT /api/auth/users/{username}/learner-profile",
        ]);
    }
    if !unit_killed_to_original("MULTI_USER") {
        routes.extend([
            "GET /api/multi-user/users",
            "GET /api/multi-user/admin/resources",
            "GET /api/multi-user/admin/books",
            "GET /api/multi-user/guardians",
            "POST /api/multi-user/guardians",
            "DELETE /api/multi-user/guardians/{relationship_id}",
            "GET /api/multi-user/me/guardianships",
            "DELETE /api/multi-user/me/guardianships/{relationship_id}",
            "GET /api/multi-user/users/{user_id}/grants",
            "PUT /api/multi-user/users/{user_id}/grants",
            "GET /api/multi-user/users/{user_id}/book-permission",
            "PUT /api/multi-user/users/{user_id}/book-permission",
        ]);
    }
    routes
}

pub fn router() -> Router<AppState> {
    Router::new()
        // ── Files, Attachments, Library, Creations & Workspace Files ────
        .route(
            "/files/outputs/{*output_path}",
            get(route_output_get)
                .head(route_output_head)
                .fallback(proxy_unported_method),
        )
        .route(
            "/files/attachments/{session_id}/{attachment_id}/{*filename}",
            get(route_attachment_get)
                .head(route_attachment_head)
                .fallback(proxy_unported_method),
        )
        .route(
            "/files/library",
            get(route_library_list)
                .post(route_library_upload)
                .fallback(proxy_unported_method),
        )
        .route(
            "/files/library/",
            get(route_library_list)
                .post(route_library_upload)
                .fallback(proxy_unported_method),
        )
        .route(
            "/files/library/search",
            get(route_library_search).fallback(proxy_unported_method),
        )
        .route(
            "/files/library/{file_id}",
            get(route_library_get)
                .delete(route_library_delete)
                .fallback(proxy_unported_method),
        )
        .route(
            "/files/library/{file_id}/download",
            get(route_library_download_get)
                .head(route_library_download_head)
                .fallback(proxy_unported_method),
        )
        .route(
            "/files/library/{file_id}/restore",
            post(route_library_restore).fallback(proxy_unported_method),
        )
        .route(
            "/api/creations/drafts/{draft_id}",
            get(route_creations_get_draft).fallback(proxy_unported_method),
        )
        .route(
            "/api/creations/drafts/{draft_id}/approve",
            post(route_creations_approve_draft).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/files",
            get(route_ws_files_list)
                .delete(route_ws_files_delete)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/files/grant",
            get(route_ws_files_get_grant)
                .post(route_ws_files_post_grant)
                .delete(route_ws_files_delete_grant)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/files/folders",
            post(route_ws_files_create_folder).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/files/upload",
            post(route_ws_files_upload).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/files/rename",
            patch(route_ws_files_rename).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/files/trash",
            get(route_ws_files_trash).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/files/restore",
            post(route_ws_files_restore).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/files/preview",
            get(route_ws_files_preview).fallback(proxy_unported_method),
        )
        // ── Workspace Settings & Registrations CRUD ─────────────────────
        .route(
            "/api/settings/workspace",
            get(route_workspace_get_settings)
                .put(route_workspace_put_settings)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/validate",
            post(route_workspace_validate).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/folders",
            get(route_workspace_folders).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/registrations/{workspace_id}",
            patch(route_workspace_patch_registration).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/resources",
            get(route_workspace_resources).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/resource-usage",
            get(route_workspace_resource_usage).fallback(proxy_unported_method),
        )
        // ── Agent Config & Capabilities Settings ────────────────────────
        .route(
            "/api/agent-config/agents",
            get(route_agent_config_list).fallback(proxy_unported_method),
        )
        .route(
            "/api/agent-config/agents/{agent_type}",
            get(route_agent_config_get).fallback(proxy_unported_method),
        )
        .route(
            "/api/capabilities/settings",
            get(route_capabilities_settings_get)
                .put(route_capabilities_settings_put)
                .fallback(proxy_unported_method),
        )
        // ── System Diagnostics, Update Info & Live Connectivity Tests ───
        .route(
            "/api/system/status",
            get(route_system_status).fallback(proxy_unported_method),
        )
        .route(
            "/api/system/update",
            get(route_system_update_get)
                .post(route_system_update_post)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/system/update/check",
            post(route_system_update_check).fallback(proxy_unported_method),
        )
        .route(
            "/api/system/update/settings",
            put(route_system_update_settings_put).fallback(proxy_unported_method),
        )
        .route(
            "/api/system/test/llm",
            post(route_system_test_llm).fallback(proxy_unported_method),
        )
        .route(
            "/api/system/test/embeddings",
            post(route_system_test_embeddings).fallback(proxy_unported_method),
        )
        .route(
            "/api/system/test/search",
            post(route_system_test_search).fallback(proxy_unported_method),
        )
        // ── Settings Advanced Probes, Readiness & Customization ─────────
        .route(
            "/api/settings/test-provider",
            post(route_settings_test_provider).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/fetch-models",
            post(route_settings_fetch_models).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/llm-options",
            get(route_settings_llm_options).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/readiness",
            get(route_settings_readiness).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/chat-starters",
            get(route_settings_get_chat_starters)
                .put(route_settings_put_chat_starters)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/page-customization",
            get(route_settings_get_page_customization).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/page-customization/chat",
            put(route_settings_put_page_custom_chat).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/page-customization/learning",
            put(route_settings_put_page_custom_learning).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/tour/complete",
            post(route_settings_tour_complete).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/usage",
            get(route_settings_usage).fallback(proxy_unported_method),
        )
        // ── Auth Profile, Avatar, Password & Admin User Management ──────
        .route(
            "/api/auth/profile",
            get(route_auth_get_profile)
                .put(route_auth_put_profile)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/profile/avatar",
            put(route_auth_upload_avatar)
                .delete(route_auth_delete_avatar)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/avatar/{user_id}",
            get(route_auth_get_avatar).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/profile/password",
            put(route_auth_change_password).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/profile/learner-profile",
            get(route_auth_get_self_learner_profile)
                .put(route_auth_put_self_learner_profile)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/users",
            get(route_auth_list_users)
                .post(route_auth_create_user)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/users/batch-delete",
            post(route_auth_batch_delete_users).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/users/{username}",
            delete(route_auth_delete_user).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/users/{username}/role",
            put(route_auth_set_role).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/users/{username}/password",
            put(route_auth_reset_password).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/users/{username}/learner-profile",
            get(route_auth_admin_get_learner_profile)
                .put(route_auth_admin_put_learner_profile)
                .fallback(proxy_unported_method),
        )
        // ── Multi-User Grants, Guardianships & Resources ────────────────
        .route(
            "/api/multi-user/users",
            get(route_mu_list_users).fallback(proxy_unported_method),
        )
        .route(
            "/api/multi-user/admin/resources",
            get(route_mu_admin_resources).fallback(proxy_unported_method),
        )
        .route(
            "/api/multi-user/admin/books",
            get(route_mu_admin_books).fallback(proxy_unported_method),
        )
        .route(
            "/api/multi-user/guardians",
            get(route_mu_list_guardians)
                .post(route_mu_create_guardian)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/multi-user/guardians/{relationship_id}",
            delete(route_mu_delete_guardian).fallback(proxy_unported_method),
        )
        .route(
            "/api/multi-user/me/guardianships",
            get(route_mu_my_guardianships).fallback(proxy_unported_method),
        )
        .route(
            "/api/multi-user/me/guardianships/{relationship_id}",
            delete(route_mu_delete_my_guardianship).fallback(proxy_unported_method),
        )
        .route(
            "/api/multi-user/users/{user_id}/grants",
            get(route_mu_get_grants)
                .put(route_mu_put_grants)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/multi-user/users/{user_id}/book-permission",
            get(route_mu_get_book_permission)
                .put(route_mu_put_book_permission)
                .fallback(proxy_unported_method),
        )
}

// ── File / Attachment / Library / Creation / Workspace File wrappers ─────

fn should_fallback_files(state: &AppState) -> bool {
    unit_killed_to_original("FILES") || state.core.auth.pocketbase_enabled()
}

async fn route_output_get(
    State(state): State<AppState>,
    Path(output_path): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    serve_output_file_handler(state.core.paths.clone(), user, output_path, false).await
}

async fn route_output_head(
    State(state): State<AppState>,
    Path(output_path): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    serve_output_file_handler(state.core.paths.clone(), user, output_path, true).await
}

async fn route_attachment_get(
    State(state): State<AppState>,
    Path((session_id, attachment_id, filename)): Path<(String, String, String)>,
    req: Request,
) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    serve_attachment_file_handler(
        state.core.paths.clone(),
        user,
        session_id,
        attachment_id,
        filename,
        false,
    )
    .await
}

async fn route_attachment_head(
    State(state): State<AppState>,
    Path((session_id, attachment_id, filename)): Path<(String, String, String)>,
    req: Request,
) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    serve_attachment_file_handler(
        state.core.paths.clone(),
        user,
        session_id,
        attachment_id,
        filename,
        true,
    )
    .await
}

async fn route_library_list(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<LibraryListQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    file_library_list_handler(state.core.paths.clone(), user, query).await
}

async fn route_library_upload(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let mp = match Multipart::from_request(req, &state).await {
        Ok(mp) => mp,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "detail": format!("Expected multipart form: {e}") })),
            )
                .into_response();
        }
    };
    file_library_upload_handler(state.core.paths.clone(), user, mp).await
}

async fn route_library_search(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<LibrarySearchQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    file_library_search_handler(state.core.paths.clone(), user, query).await
}

async fn route_library_get(
    State(state): State<AppState>,
    Path(file_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    file_library_get_handler(state.core.paths.clone(), user, file_id).await
}

async fn route_library_download_get(
    State(state): State<AppState>,
    Path(file_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    file_library_download_handler(state.core.paths.clone(), user, file_id, false).await
}

async fn route_library_download_head(
    State(state): State<AppState>,
    Path(file_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    file_library_download_handler(state.core.paths.clone(), user, file_id, true).await
}

async fn route_library_delete(
    State(state): State<AppState>,
    Path(file_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    file_library_delete_handler(state.core.paths.clone(), user, file_id).await
}

async fn route_library_restore(
    State(state): State<AppState>,
    Path(file_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    file_library_restore_handler(state.core.paths.clone(), user, file_id).await
}

async fn route_creations_get_draft(
    State(state): State<AppState>,
    Path(draft_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    creations_get_draft_handler(state.core.paths.clone(), user, draft_id).await
}

async fn route_creations_approve_draft(
    State(state): State<AppState>,
    Path(draft_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ApproveCreationPayload = parse_json_body(req).await.unwrap_or_default();
    creations_approve_draft_handler(state.core.paths.clone(), user, draft_id, payload).await
}

async fn route_ws_files_list(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<WorkspaceFilesQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    ws_files_list_handler(state.core.paths.clone(), user, query).await
}

async fn route_ws_files_get_grant(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<WorkspaceFilesQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    ws_files_get_grant_handler(state.core.paths.clone(), user, query).await
}

async fn route_ws_files_post_grant(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<WorkspaceFilesQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    ws_files_set_grant_handler(state.core.paths.clone(), user, query, true).await
}

async fn route_ws_files_delete_grant(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<WorkspaceFilesQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    ws_files_set_grant_handler(state.core.paths.clone(), user, query, false).await
}

async fn route_ws_files_create_folder(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<WorkspaceFilesQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    let payload: WsCreateFolderPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    ws_files_create_folder_handler(state.core.paths.clone(), user, query, payload).await
}

async fn route_ws_files_upload(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<WorkspaceFilesQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    let mp = match Multipart::from_request(req, &state).await {
        Ok(mp) => mp,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "detail": format!("Expected multipart form: {e}") })),
            )
                .into_response();
        }
    };
    ws_files_upload_handler(state.core.paths.clone(), user, query, mp).await
}

async fn route_ws_files_rename(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<WorkspaceFilesQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    let payload: WsRenamePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    ws_files_rename_handler(state.core.paths.clone(), user, query, payload).await
}

async fn route_ws_files_delete(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<WorkspaceFilesQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    let payload: WsDeletePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    ws_files_delete_handler(state.core.paths.clone(), user, query, payload).await
}

async fn route_ws_files_trash(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<WorkspaceFilesQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    ws_files_trash_handler(state.core.paths.clone(), user, query).await
}

async fn route_ws_files_restore(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<WorkspaceFilesQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    let payload: WsRestorePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    ws_files_restore_handler(state.core.paths.clone(), user, query, payload).await
}

async fn route_ws_files_preview(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_files(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<WorkspaceFilesQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    ws_files_preview_handler(state.core.paths.clone(), user, query).await
}

// ── Workspace Settings & Registrations CRUD wrappers ────────────────────

fn should_fallback_workspace(state: &AppState) -> bool {
    unit_killed_to_original("WORKSPACE") || state.core.auth.pocketbase_enabled()
}

pub(crate) async fn route_workspace_create_registration(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if should_fallback_workspace(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreateWorkspacePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    workspace_create_registration_handler(state.core.paths.clone(), user, payload).await
}

async fn route_workspace_patch_registration(
    State(state): State<AppState>,
    Path(workspace_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_workspace(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: UpdateWorkspacePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    workspace_patch_registration_handler(state.core.paths.clone(), user, workspace_id, payload)
        .await
}

async fn route_workspace_get_settings(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_workspace(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    workspace_get_settings_handler(state.core.paths.clone(), user).await
}

async fn route_workspace_put_settings(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_workspace(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: WorkspacePathPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    workspace_put_settings_handler(state.core.paths.clone(), user, payload).await
}

async fn route_workspace_validate(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_workspace(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: WorkspacePathPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    workspace_validate_handler(state.core.paths.clone(), user, payload).await
}

async fn route_workspace_folders(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_workspace(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<BrowseFoldersQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    workspace_browse_folders_handler(state.core.paths.clone(), user, query).await
}

async fn route_workspace_resources(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_workspace(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    workspace_resources_handler(state.core.paths.clone(), user).await
}

async fn route_workspace_resource_usage(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_workspace(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<ResourceUsageQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    workspace_resource_usage_handler(state.core.paths.clone(), user, query).await
}

// ── Agent Config & Capabilities Settings wrappers ───────────────────────

async fn route_agent_config_list(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("AGENT_CONFIG") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    agent_config_list_handler().await
}

async fn route_agent_config_get(
    State(state): State<AppState>,
    Path(agent_type): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("AGENT_CONFIG") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    agent_config_get_handler(agent_type).await
}

async fn route_capabilities_settings_get(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("AGENT_CONFIG") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    capabilities_settings_get_handler(state.core.paths.clone()).await
}

async fn route_capabilities_settings_put(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("AGENT_CONFIG") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    let payload: Value = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    capabilities_settings_put_handler(state.core.paths.clone(), payload).await
}

// ── System Status, Update & Live Connectivity Probes ────────────────────

async fn route_system_status(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SYSTEM_CORE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    system_status_handler(state.core.paths.clone(), user).await
}

async fn route_system_update_get(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SYSTEM_CORE") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    system_update_get_handler(state.core.settings.clone()).await
}

async fn route_system_update_check(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SYSTEM_CORE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    system_update_check_handler(user, state.core.settings.clone()).await
}

async fn route_system_update_settings_put(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SYSTEM_CORE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: UpdateCheckSettingsPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    system_update_settings_put_handler(user, state.core.settings.clone(), payload).await
}

async fn route_system_update_post(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SYSTEM_CORE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ManagedUpdateRequest = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    system_update_post_handler(state.core.paths.clone(), user, payload).await
}

async fn route_system_test_llm(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SYSTEM_CORE") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    system_test_llm_handler(state.core.paths.clone()).await
}

async fn route_system_test_embeddings(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SYSTEM_CORE") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    system_test_embeddings_handler(state.core.paths.clone()).await
}

async fn route_system_test_search(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SYSTEM_CORE") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    system_test_search_handler(state.core.paths.clone()).await
}

// ── Settings Advanced Probes, Readiness & Customization wrappers ────────

async fn route_settings_test_provider(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ProviderProbePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    settings_test_provider_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_fetch_models(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ProviderProbePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    settings_fetch_models_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_llm_options(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    settings_llm_options_handler(state.core.paths.clone()).await
}

async fn route_settings_readiness(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    settings_readiness_handler(state.core.paths.clone(), user).await
}

async fn route_settings_get_chat_starters(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    settings_get_chat_starters_handler(state.core.paths.clone(), user).await
}

async fn route_settings_put_chat_starters(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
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
    settings_put_chat_starters_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_get_page_customization(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    settings_get_page_customization_handler(state.core.paths.clone(), user).await
}

async fn route_settings_put_page_custom_chat(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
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
    settings_put_page_customization_section_handler(state.core.paths.clone(), user, "chat", payload)
        .await
}

async fn route_settings_put_page_custom_learning(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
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
    settings_put_page_customization_section_handler(
        state.core.paths.clone(),
        user,
        "learning",
        payload,
    )
    .await
}

async fn route_settings_tour_complete(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    settings_tour_complete_handler(state.core.paths.clone(), user).await
}

async fn route_settings_usage(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    settings_usage_handler(state.core.paths.clone(), user).await
}

// ── Auth Profile & Admin User Management wrappers ───────────────────────

fn should_fallback_auth(state: &AppState) -> bool {
    unit_killed_to_original("AUTH") || state.core.auth.pocketbase_enabled()
}

async fn route_auth_get_profile(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    auth_get_profile_handler(state.core.paths.clone(), state.core.auth.clone(), user).await
}

async fn route_auth_put_profile(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: UpdateProfilePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    auth_put_profile_handler(
        state.core.paths.clone(),
        state.core.auth.clone(),
        user,
        payload,
    )
    .await
}

async fn route_auth_upload_avatar(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let mp = match Multipart::from_request(req, &state).await {
        Ok(mp) => mp,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "detail": format!("Expected multipart form: {e}") })),
            )
                .into_response();
        }
    };
    auth_upload_avatar_handler(state.core.paths.clone(), state.core.auth.clone(), user, mp).await
}

async fn route_auth_delete_avatar(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    auth_delete_avatar_handler(state.core.paths.clone(), state.core.auth.clone(), user).await
}

async fn route_auth_get_avatar(
    State(state): State<AppState>,
    Path(user_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    auth_get_avatar_handler(state.core.paths.clone(), user_id).await
}

async fn route_auth_change_password(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ChangePasswordPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    auth_change_password_handler(
        state.core.paths.clone(),
        state.core.auth.clone(),
        user,
        payload,
    )
    .await
}

async fn route_auth_get_self_learner_profile(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    auth_get_self_learner_profile_handler(state.core.paths.clone(), user).await
}

async fn route_auth_put_self_learner_profile(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if should_fallback_auth(&state) {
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
    auth_put_self_learner_profile_handler(state.core.paths.clone(), user, payload).await
}

async fn route_auth_list_users(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    auth_list_users_handler(state.core.paths.clone(), user).await
}

async fn route_auth_create_user(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: AdminCreateUserPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    auth_admin_create_user_handler(
        state.core.paths.clone(),
        state.core.auth.clone(),
        user,
        payload,
    )
    .await
}

async fn route_auth_delete_user(
    State(state): State<AppState>,
    Path(username): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    auth_admin_delete_user_handler(state.core.paths.clone(), user, username).await
}

async fn route_auth_batch_delete_users(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: BatchDeleteUsersPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    auth_admin_batch_delete_users_handler(state.core.paths.clone(), user, payload).await
}

async fn route_auth_set_role(
    State(state): State<AppState>,
    Path(username): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: SetRolePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    auth_admin_set_role_handler(state.core.paths.clone(), user, username, payload).await
}

async fn route_auth_reset_password(
    State(state): State<AppState>,
    Path(username): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: AdminResetPasswordPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    auth_admin_reset_password_handler(
        state.core.paths.clone(),
        state.core.auth.clone(),
        user,
        username,
        payload,
    )
    .await
}

async fn route_auth_admin_get_learner_profile(
    State(state): State<AppState>,
    Path(username): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    auth_admin_get_learner_profile_handler(state.core.paths.clone(), user, username).await
}

async fn route_auth_admin_put_learner_profile(
    State(state): State<AppState>,
    Path(username): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_auth(&state) {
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
    auth_admin_put_learner_profile_handler(state.core.paths.clone(), user, username, payload).await
}

// ── Multi-User wrappers ─────────────────────────────────────────────────

fn should_fallback_mu(state: &AppState) -> bool {
    unit_killed_to_original("MULTI_USER") || state.core.auth.pocketbase_enabled()
}

async fn route_mu_list_users(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mu(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    multi_user_list_users_handler(state.core.paths.clone(), user).await
}

async fn route_mu_admin_resources(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mu(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    multi_user_admin_resources_handler(state.core.paths.clone(), user).await
}

async fn route_mu_admin_books(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mu(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    multi_user_admin_books_handler(user).await
}

async fn route_mu_list_guardians(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mu(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<ListGuardiansQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    multi_user_list_guardians_handler(state.core.paths.clone(), user, query).await
}

async fn route_mu_create_guardian(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mu(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: AuthorizeGuardianPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    multi_user_create_guardian_handler(state.core.paths.clone(), user, payload).await
}

async fn route_mu_delete_guardian(
    State(state): State<AppState>,
    Path(relationship_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mu(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    multi_user_delete_guardian_handler(state.core.paths.clone(), user, relationship_id, true).await
}

async fn route_mu_my_guardianships(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mu(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    multi_user_my_guardianships_handler(state.core.paths.clone(), user).await
}

async fn route_mu_delete_my_guardianship(
    State(state): State<AppState>,
    Path(relationship_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mu(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    multi_user_delete_guardian_handler(state.core.paths.clone(), user, relationship_id, false).await
}

async fn route_mu_get_grants(
    State(state): State<AppState>,
    Path(user_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mu(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    multi_user_get_grants_handler(state.core.paths.clone(), user, user_id).await
}

async fn route_mu_put_grants(
    State(state): State<AppState>,
    Path(user_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mu(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: PutGrantPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    multi_user_put_grants_handler(state.core.paths.clone(), user, user_id, payload).await
}

async fn route_mu_get_book_permission(
    State(state): State<AppState>,
    Path(user_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mu(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    multi_user_get_book_permission_handler(state.core.paths.clone(), user, user_id).await
}

async fn route_mu_put_book_permission(
    State(state): State<AppState>,
    Path(user_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mu(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: BookPermissionPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    multi_user_put_book_permission_handler(state.core.paths.clone(), user, user_id, payload).await
}
