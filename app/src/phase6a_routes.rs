//! Phase 6A native Rust route wiring — closes all remaining OpenAPI HTTP operations
//! to reach 752 / 752 (100%) OpenAPI HTTP parity alongside `phase5a` (`POST /api/system/update`,
//! `/files/library/`) and `phase5d` (unified `/api/plugins/{plugin_id}/{*rest}` dispatch).

use std::collections::HashMap;

use axum::Router;
use axum::extract::{Path, Query, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{delete, get, post};
use deeptutor_core_routes::business_tail_routes::{
    GenerateFromNotebookRequest, GenerateFromReadingRequest, ImportFromBookRequest,
    LearningLibraryQuery, QuizResultsRequest, SubagentMessageRequest, SubmissionReplacementRequest,
    calendar_delete_automation_handler, dashboard_get_activity_entry_handler,
    dashboard_learning_library_handler, mastery_generate_from_notebook_handler,
    mastery_generate_from_reading_handler, mastery_import_from_book_handler,
    notebooks_add_record_with_summary_handler, sessions_ask_hint_handler,
    sessions_list_threads_handler, sessions_migrate_watching_handler,
    sessions_quiz_results_handler, sessions_submission_replacement_handler,
    subagents_backend_options_handler, subagents_message_connection_handler,
    subagents_sync_backend_handler, system_runtime_status_handler,
};
use deeptutor_core_routes::notebook_routes::AddRecordPayload;
use deeptutor_core_routes::partners_runtime_routes::partner_inbound_webhook_handler_with_query;
use deeptutor_core_routes::settings_advanced_routes::{
    CatalogServicePayload, CodexOAuthCompletePayload, CodexReasoningEffortPayload,
    DoclingRemoteTestPayload, DocumentParsingUpdatePayload, EngineNamePayload, JobCursorQuery,
    McpTestPayload, MinerUSettingsPayload, ModelCapabilitiesQuery, ProviderEditPayload,
    RegistryEditPayload, ServicePreviewPayload, SettingsDraftPayload, SettingsProfileImportPayload,
    TikaRemoteTestPayload, VoiceDiscoveryPayload, VoicePreviewPayload,
    codebuddy_auth_action_handler, codex_models_refresh_handler, codex_oauth_cancel_handler,
    codex_oauth_complete_handler, codex_oauth_logout_handler, codex_oauth_start_handler,
    codex_oauth_status_handler, codex_reasoning_effort_handler, copilot_auth_action_handler,
    openai_codex_callback_handler, settings_apply_catalog_handler, settings_apply_provider_handler,
    settings_apply_registry_handler, settings_apply_service_handler, settings_cancel_test_handler,
    settings_delete_draft_handler, settings_doc_parsing_download_handler,
    settings_doc_parsing_install_handler, settings_doc_parsing_job_cancel_handler,
    settings_doc_parsing_job_status_handler, settings_get_all_handler,
    settings_get_document_parsing_handler, settings_get_draft_handler, settings_get_mineru_handler,
    settings_get_presets_handler, settings_get_profile_handler, settings_mcp_test_handler,
    settings_mineru_download_cancel_handler, settings_mineru_download_start_handler,
    settings_mineru_download_status_handler, settings_model_capabilities_handler,
    settings_profile_diff_handler, settings_put_document_parsing_handler,
    settings_put_draft_handler, settings_put_mineru_handler, settings_service_preview_handler,
    settings_stage_preset_handler, settings_start_test_handler,
    settings_stream_test_events_handler, settings_test_docling_handler,
    settings_test_document_parsing_handler, settings_test_mineru_handler,
    settings_test_tika_handler, settings_voice_preview_handler, settings_voice_voices_handler,
};
use deeptutor_core_routes::workspace_auth_multiuser_tail_routes::{
    AdminSkillInstallPayload, DataMigrationPayload, DeviceCredentialCreateRequest,
    DeviceLoginRequest, DiscoverWorkspaceDataQuery, GuardianCredentialResetPayload,
    GuardianMaterialsPayload, GuardianRestrictionsPayload, KnowledgeMovePayload, ListDevicesQuery,
    SessionHandoffCompleteRequest, SessionHandoffCreateRequest, SessionHandoffExchangeRequest,
    WorkspaceMigrationPayload, auth_device_heartbeat_handler, auth_device_login_handler,
    auth_import_users_handler, auth_issue_device_handler, auth_list_devices_handler,
    auth_revoke_device_handler, auth_session_handoff_complete_handler,
    auth_session_handoff_create_handler, auth_session_handoff_exchange_handler,
    multi_user_admin_install_skill_handler, multi_user_get_learner_materials_handler,
    multi_user_get_learner_restrictions_handler, multi_user_guardian_report_handler,
    multi_user_put_learner_materials_handler, multi_user_put_learner_restrictions_handler,
    multi_user_reset_learner_credentials_handler, workspace_data_discover_handler,
    workspace_data_download_export_handler, workspace_data_export_handler,
    workspace_data_migrate_handler, workspace_data_operations_handler,
    workspace_data_preview_handler, workspace_data_recover_handler, workspace_kb_move_handler,
    workspace_kb_preview_move_handler, workspace_migrate_root_handler,
    workspace_migrate_single_handler, workspace_system_snapshot_handler,
};
use deeptutor_runtime::llm_config::{
    AdmissionDecision, check_native_admission_for_user, resolve_active_llm,
};
use deeptutor_runtime::protocol::StartTurnPayload;
use serde_json::{Value, json};

use crate::native_routes::{
    AppState, parse_json_body, proxy_unported_method, unit_killed_to_original,
};
use crate::original;

pub fn active_routes() -> Vec<&'static str> {
    let mut routes = Vec::new();
    if !unit_killed_to_original("SETTINGS_CATALOG") {
        routes.extend([
            "GET /api/settings",
            "GET /api/settings/draft",
            "PUT /api/settings/draft",
            "DELETE /api/settings/draft",
            "GET /api/settings/profile",
            "POST /api/settings/profile/diff",
            "GET /api/settings/presets",
            "POST /api/settings/presets/{preset_id}/draft",
            "POST /api/settings/apply",
            "POST /api/settings/apply/provider",
            "POST /api/settings/apply/registry",
            "POST /api/settings/apply/service",
            "POST /api/settings/model-capabilities",
            "POST /api/settings/services/{service}/preview",
            "POST /api/settings/tests/{service}/start",
            "GET /api/settings/tests/{service}/{run_id}/events",
            "POST /api/settings/tests/{service}/{run_id}/cancel",
            "POST /api/settings/voice/voices",
            "POST /api/settings/voice/preview",
            "POST /api/settings/mcp/test",
            "GET /api/settings/document-parsing",
            "PUT /api/settings/document-parsing",
            "POST /api/settings/document-parsing/test",
            "POST /api/settings/document-parsing/docling/test",
            "POST /api/settings/document-parsing/tika/test",
            "POST /api/settings/document-parsing/install",
            "POST /api/settings/document-parsing/models/download",
            "GET /api/settings/document-parsing/job/status",
            "POST /api/settings/document-parsing/job/cancel",
            "GET /api/settings/mineru",
            "PUT /api/settings/mineru",
            "POST /api/settings/mineru/test",
            "POST /api/settings/mineru/models/download",
            "GET /api/settings/mineru/models/download/status",
            "POST /api/settings/mineru/models/download/cancel",
            "GET /api/auth/openai-codex/callback",
            "GET /api/settings/providers/openai-codex/oauth/status",
            "POST /api/settings/providers/openai-codex/oauth/start",
            "POST /api/settings/providers/openai-codex/oauth/complete",
            "POST /api/settings/providers/openai-codex/oauth/cancel",
            "POST /api/settings/providers/openai-codex/oauth/logout",
            "POST /api/settings/providers/openai-codex/models/refresh",
            "POST /api/settings/providers/openai-codex/models/reasoning-effort",
            "GET /api/settings/providers/github-copilot/auth/status",
            "POST /api/settings/providers/github-copilot/auth/start",
            "POST /api/settings/providers/github-copilot/auth/cancel",
            "POST /api/settings/providers/github-copilot/auth/logout",
            "GET /api/settings/providers/codebuddy/auth/status",
            "POST /api/settings/providers/codebuddy/auth/start",
            "POST /api/settings/providers/codebuddy/auth/cancel",
            "POST /api/settings/providers/codebuddy/auth/logout",
        ]);
    }
    if !unit_killed_to_original("WORKSPACE") {
        routes.extend([
            "GET /api/settings/workspace/data/discover",
            "POST /api/settings/workspace/data/preview",
            "POST /api/settings/workspace/data/export",
            "GET /api/settings/workspace/data/exports/{operation_id}",
            "POST /api/settings/workspace/data/migrate",
            "GET /api/settings/workspace/data/operations",
            "POST /api/settings/workspace/data/operations/{operation_id}/recover",
            "POST /api/settings/workspace/knowledge-bases/preview-move",
            "POST /api/settings/workspace/knowledge-bases/move",
            "GET /api/settings/workspace/registrations/system-snapshot",
            "POST /api/settings/workspace/registrations/system-snapshot",
            "POST /api/settings/workspace/registrations/migrate-root",
            "POST /api/settings/workspace/registrations/{workspace_id}/migrate",
        ]);
    }
    if !unit_killed_to_original("AUTH") {
        routes.extend([
            "GET /api/auth/devices",
            "POST /api/auth/devices",
            "DELETE /api/auth/devices/{device_credential_id}",
            "POST /api/auth/device/heartbeat",
            "POST /api/auth/device-login",
            "POST /api/auth/session-handoff",
            "POST /api/auth/session-handoff/exchange",
            "POST /api/auth/session-handoff/complete",
            "POST /api/auth/users/import",
        ]);
    }
    if !unit_killed_to_original("MULTI_USER") {
        routes.extend([
            "GET /api/multi-user/learners/{learner_user_id}/guardian-report",
            "GET /api/multi-user/learners/{learner_user_id}/materials",
            "PUT /api/multi-user/learners/{learner_user_id}/materials",
            "GET /api/multi-user/learners/{learner_user_id}/restrictions",
            "PUT /api/multi-user/learners/{learner_user_id}/restrictions",
            "POST /api/multi-user/learners/{learner_user_id}/credentials/reset",
            "POST /api/multi-user/admin/skills/install",
        ]);
    }
    if !unit_killed_to_original("SESSIONS") {
        routes.extend([
            "GET /api/sessions/{session_id}/ask-hint",
            "GET /api/sessions/{session_id}/threads",
            "POST /api/sessions/{session_id}/migrate-watching",
            "POST /api/sessions/{session_id}/quiz-results",
            "POST /api/sessions/submission-replacement",
        ]);
    }
    if !unit_killed_to_original("MASTERY") {
        routes.extend([
            "POST /api/mastery-paths/progress/{book_id}/generate-from-notebook",
            "POST /api/mastery-paths/progress/{book_id}/generate-from-reading",
            "POST /api/mastery-paths/progress/{book_id}/import-from-book",
        ]);
    }
    if !unit_killed_to_original("SUBAGENTS") {
        routes.extend([
            "GET /api/subagents/backends/options",
            "POST /api/subagents/backends/{kind}/sync",
            "POST /api/subagents/connections/{name}/message",
        ]);
    }
    if !unit_killed_to_original("DASHBOARD") {
        routes.extend([
            "GET /api/dashboard/learning-library/{kind}",
            "GET /api/dashboard/{entry_id}",
        ]);
    }
    if !unit_killed_to_original("NOTEBOOK") {
        routes.push("POST /api/notebooks/actions/add-record-with-summary");
    }
    if !unit_killed_to_original("CALENDAR") {
        routes.push("DELETE /api/calendar/automations/{job_id}");
    }
    if !unit_killed_to_original("SYSTEM_CORE") {
        routes.push("GET /api/system/runtime");
    }
    if !unit_killed_to_original("PARTNERS") {
        routes.push("POST /api/partners/{partner_id}/webhook/{channel}");
    }
    routes
}

pub fn router() -> Router<AppState> {
    Router::new()
        // ── Settings Core, Draft, Profile, Presets, Apply & Capabilities ──
        .route(
            "/api/settings",
            get(route_settings_get_all).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/draft",
            get(route_settings_get_draft)
                .put(route_settings_put_draft)
                .delete(route_settings_delete_draft)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/profile",
            get(route_settings_get_profile).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/profile/diff",
            post(route_settings_profile_diff).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/presets",
            get(route_settings_get_presets).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/presets/{preset_id}/draft",
            post(route_settings_stage_preset).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/apply",
            post(route_settings_apply_catalog).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/apply/provider",
            post(route_settings_apply_provider).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/apply/registry",
            post(route_settings_apply_registry).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/apply/service",
            post(route_settings_apply_service).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/model-capabilities",
            post(route_settings_model_capabilities).fallback(proxy_unported_method),
        )
        // ── Service Preview, Tests Runner, Voice & MCP Test ───────────────
        .route(
            "/api/settings/services/{service}/preview",
            post(route_settings_service_preview).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/tests/{service}/start",
            post(route_settings_start_test).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/tests/{service}/{run_id}/events",
            get(route_settings_stream_test_events).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/tests/{service}/{run_id}/cancel",
            post(route_settings_cancel_test).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/voice/voices",
            post(route_settings_voice_voices).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/voice/preview",
            post(route_settings_voice_preview).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/mcp/test",
            post(route_settings_mcp_test).fallback(proxy_unported_method),
        )
        // ── Document Parsing & MinerU ─────────────────────────────────────
        .route(
            "/api/settings/document-parsing",
            get(route_settings_get_doc_parsing)
                .put(route_settings_put_doc_parsing)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/document-parsing/test",
            post(route_settings_test_doc_parsing).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/document-parsing/docling/test",
            post(route_settings_test_docling).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/document-parsing/tika/test",
            post(route_settings_test_tika).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/document-parsing/install",
            post(route_settings_doc_parsing_install).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/document-parsing/models/download",
            post(route_settings_doc_parsing_download).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/document-parsing/job/status",
            get(route_settings_doc_parsing_job_status).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/document-parsing/job/cancel",
            post(route_settings_doc_parsing_job_cancel).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/mineru",
            get(route_settings_get_mineru)
                .put(route_settings_put_mineru)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/mineru/test",
            post(route_settings_test_mineru).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/mineru/models/download",
            post(route_settings_mineru_download_start).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/mineru/models/download/status",
            get(route_settings_mineru_download_status).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/mineru/models/download/cancel",
            post(route_settings_mineru_download_cancel).fallback(proxy_unported_method),
        )
        // ── Provider OAuth Flows ──────────────────────────────────────────
        .route(
            "/api/auth/openai-codex/callback",
            get(route_codex_callback).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/openai-codex/oauth/status",
            get(route_codex_oauth_status).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/openai-codex/oauth/start",
            post(route_codex_oauth_start).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/openai-codex/oauth/complete",
            post(route_codex_oauth_complete).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/openai-codex/oauth/cancel",
            post(route_codex_oauth_cancel).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/openai-codex/oauth/logout",
            post(route_codex_oauth_logout).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/openai-codex/models/refresh",
            post(route_codex_models_refresh).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/openai-codex/models/reasoning-effort",
            post(route_codex_reasoning_effort).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/github-copilot/auth/status",
            get(route_copilot_status).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/github-copilot/auth/start",
            post(route_copilot_start).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/github-copilot/auth/cancel",
            post(route_copilot_cancel).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/github-copilot/auth/logout",
            post(route_copilot_logout).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/codebuddy/auth/status",
            get(route_codebuddy_status).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/codebuddy/auth/start",
            post(route_codebuddy_start).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/codebuddy/auth/cancel",
            post(route_codebuddy_cancel).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/providers/codebuddy/auth/logout",
            post(route_codebuddy_logout).fallback(proxy_unported_method),
        )
        // ── Workspace Data Migration, Export, Recovery & Registrations ────
        .route(
            "/api/settings/workspace/data/discover",
            get(route_ws_data_discover).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/data/preview",
            post(route_ws_data_preview).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/data/export",
            post(route_ws_data_export).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/data/exports/{operation_id}",
            get(route_ws_data_download_export).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/data/migrate",
            post(route_ws_data_migrate).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/data/operations",
            get(route_ws_data_operations).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/data/operations/{operation_id}/recover",
            post(route_ws_data_recover).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/knowledge-bases/preview-move",
            post(route_ws_kb_preview_move).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/knowledge-bases/move",
            post(route_ws_kb_move).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/registrations/system-snapshot",
            get(route_ws_system_snapshot)
                .post(route_ws_system_snapshot)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/registrations/migrate-root",
            post(route_ws_migrate_root).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/workspace/registrations/{workspace_id}/migrate",
            post(route_ws_migrate_single).fallback(proxy_unported_method),
        )
        // ── Auth Devices, Session Handoff & Bulk User Import ──────────────
        .route(
            "/api/auth/devices",
            get(route_auth_list_devices)
                .post(route_auth_issue_device)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/devices/{device_credential_id}",
            delete(route_auth_revoke_device).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/device/heartbeat",
            post(route_auth_device_heartbeat).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/device-login",
            post(route_auth_device_login).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/session-handoff",
            post(route_auth_handoff_create).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/session-handoff/exchange",
            post(route_auth_handoff_exchange).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/session-handoff/complete",
            post(route_auth_handoff_complete).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/users/import",
            post(route_auth_import_users).fallback(proxy_unported_method),
        )
        // ── Multi-User Guardian & Learner Management ──────────────────────
        .route(
            "/api/multi-user/learners/{learner_user_id}/guardian-report",
            get(route_mu_guardian_report).fallback(proxy_unported_method),
        )
        .route(
            "/api/multi-user/learners/{learner_user_id}/materials",
            get(route_mu_get_materials)
                .put(route_mu_put_materials)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/multi-user/learners/{learner_user_id}/restrictions",
            get(route_mu_get_restrictions)
                .put(route_mu_put_restrictions)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/multi-user/learners/{learner_user_id}/credentials/reset",
            post(route_mu_reset_credentials).fallback(proxy_unported_method),
        )
        .route(
            "/api/multi-user/admin/skills/install",
            post(route_mu_admin_install_skill).fallback(proxy_unported_method),
        )
        // ── Business Tail Endpoints ───────────────────────────────────────
        .route(
            "/api/sessions/{session_id}/ask-hint",
            get(route_sessions_ask_hint).fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/{session_id}/threads",
            get(route_sessions_list_threads).fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/{session_id}/migrate-watching",
            post(route_sessions_migrate_watching).fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/{session_id}/quiz-results",
            post(route_sessions_quiz_results).fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/submission-replacement",
            post(route_sessions_submission_replacement).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/progress/{book_id}/generate-from-notebook",
            post(route_mastery_gen_notebook).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/progress/{book_id}/generate-from-reading",
            post(route_mastery_gen_reading).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/progress/{book_id}/import-from-book",
            post(route_mastery_import_book).fallback(proxy_unported_method),
        )
        .route(
            "/api/subagents/backends/options",
            get(route_subagents_options).fallback(proxy_unported_method),
        )
        .route(
            "/api/subagents/backends/{kind}/sync",
            post(route_subagents_sync).fallback(proxy_unported_method),
        )
        .route(
            "/api/subagents/connections/{name}/message",
            post(route_subagents_message).fallback(proxy_unported_method),
        )
        .route(
            "/api/dashboard/learning-library/{kind}",
            get(route_dashboard_learning_library).fallback(proxy_unported_method),
        )
        .route(
            "/api/dashboard/{entry_id}",
            get(route_dashboard_activity_entry).fallback(proxy_unported_method),
        )
        .route(
            "/api/notebooks/actions/add-record-with-summary",
            post(route_notebooks_add_record_summary).fallback(proxy_unported_method),
        )
        .route(
            "/api/calendar/automations/{job_id}",
            delete(route_calendar_delete_automation).fallback(proxy_unported_method),
        )
        .route(
            "/api/system/runtime",
            get(route_system_runtime).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/webhook/{channel}",
            get(route_partner_inbound_webhook)
                .post(route_partner_inbound_webhook)
                .fallback(proxy_unported_method),
        )
}

fn auth_user(
    state: &AppState,
    headers: &axum::http::HeaderMap,
) -> Result<deeptutor_auth::CurrentUser, Response> {
    state
        .core
        .auth
        .authenticate_headers(headers)
        .map_err(IntoResponse::into_response)
}

// ── Settings Wrappers ────────────────────────────────────────────────────

async fn route_settings_get_all(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    settings_get_all_handler(state.core.paths.clone(), user).await
}

async fn route_settings_get_draft(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    settings_get_draft_handler(state.core.paths.clone(), user).await
}

async fn route_settings_put_draft(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: SettingsDraftPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    settings_put_draft_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_delete_draft(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    settings_delete_draft_handler(state.core.paths.clone(), user).await
}

async fn route_settings_get_profile(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    settings_get_profile_handler(state.core.paths.clone(), user).await
}

async fn route_settings_profile_diff(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: SettingsProfileImportPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    settings_profile_diff_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_get_presets(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    settings_get_presets_handler(user).await
}

async fn route_settings_stage_preset(
    State(state): State<AppState>,
    Path(preset_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: SettingsDraftPayload = parse_json_body(req).await.unwrap_or_default();
    settings_stage_preset_handler(state.core.paths.clone(), user, preset_id, payload).await
}

async fn route_settings_apply_catalog(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Option<Value> = parse_json_body(req).await.ok();
    settings_apply_catalog_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_apply_provider(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: ProviderEditPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    settings_apply_provider_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_apply_registry(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: RegistryEditPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    settings_apply_registry_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_apply_service(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CatalogServicePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    settings_apply_service_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_model_capabilities(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: ModelCapabilitiesQuery = parse_json_body(req).await.unwrap_or_default();
    settings_model_capabilities_handler(user, payload).await
}

async fn route_settings_service_preview(
    State(state): State<AppState>,
    Path(service): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: ServicePreviewPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    settings_service_preview_handler(state.core.paths.clone(), user, service, payload).await
}

async fn route_settings_start_test(
    State(state): State<AppState>,
    Path(service): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Option<Value> = parse_json_body(req).await.ok();
    settings_start_test_handler(state.core.paths.clone(), user, service, payload).await
}

async fn route_settings_stream_test_events(
    State(state): State<AppState>,
    Path((service, run_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    settings_stream_test_events_handler(user, service, run_id).await
}

async fn route_settings_cancel_test(
    State(state): State<AppState>,
    Path((service, run_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    settings_cancel_test_handler(user, service, run_id).await
}

async fn route_settings_voice_voices(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: VoiceDiscoveryPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    settings_voice_voices_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_voice_preview(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: VoicePreviewPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    settings_voice_preview_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_mcp_test(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: McpTestPayload = parse_json_body(req).await.unwrap_or_default();
    settings_mcp_test_handler(user, payload).await
}

// ── Document Parsing & MinerU Wrappers ───────────────────────────────────

async fn route_settings_get_doc_parsing(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    settings_get_document_parsing_handler(state.core.paths.clone(), user).await
}

async fn route_settings_put_doc_parsing(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: DocumentParsingUpdatePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    settings_put_document_parsing_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_test_doc_parsing(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: EngineNamePayload = parse_json_body(req).await.unwrap_or_default();
    settings_test_document_parsing_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_test_docling(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: DoclingRemoteTestPayload = parse_json_body(req).await.unwrap_or_default();
    settings_test_docling_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_test_tika(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: TikaRemoteTestPayload = parse_json_body(req).await.unwrap_or_default();
    settings_test_tika_handler(user, payload).await
}

async fn route_settings_doc_parsing_install(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: EngineNamePayload = parse_json_body(req).await.unwrap_or_default();
    settings_doc_parsing_install_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_doc_parsing_download(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: EngineNamePayload = parse_json_body(req).await.unwrap_or_default();
    settings_doc_parsing_download_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_doc_parsing_job_status(
    State(state): State<AppState>,
    Query(query): Query<JobCursorQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    settings_doc_parsing_job_status_handler(state.core.paths.clone(), user, query).await
}

async fn route_settings_doc_parsing_job_cancel(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    settings_doc_parsing_job_cancel_handler(state.core.paths.clone(), user).await
}

async fn route_settings_get_mineru(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    settings_get_mineru_handler(state.core.paths.clone(), user).await
}

async fn route_settings_put_mineru(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: MinerUSettingsPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    settings_put_mineru_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_test_mineru(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: MinerUSettingsPayload = parse_json_body(req).await.unwrap_or_default();
    settings_test_mineru_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_mineru_download_start(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Option<Value> = parse_json_body(req).await.ok();
    settings_mineru_download_start_handler(state.core.paths.clone(), user, payload).await
}

async fn route_settings_mineru_download_status(
    State(state): State<AppState>,
    Query(query): Query<JobCursorQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    settings_mineru_download_status_handler(state.core.paths.clone(), user, query).await
}

async fn route_settings_mineru_download_cancel(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    settings_mineru_download_cancel_handler(state.core.paths.clone(), user).await
}

// ── Provider OAuth Wrappers ──────────────────────────────────────────────

async fn route_codex_callback(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    openai_codex_callback_handler(query).await
}

async fn route_codex_oauth_status(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    codex_oauth_status_handler(state.core.paths.clone(), user).await
}

async fn route_codex_oauth_start(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    codex_oauth_start_handler(state.core.paths.clone(), user).await
}

async fn route_codex_oauth_complete(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CodexOAuthCompletePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    codex_oauth_complete_handler(state.core.paths.clone(), user, payload).await
}

async fn route_codex_oauth_cancel(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    codex_oauth_cancel_handler(state.core.paths.clone(), user).await
}

async fn route_codex_oauth_logout(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    codex_oauth_logout_handler(state.core.paths.clone(), user).await
}

async fn route_codex_models_refresh(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    codex_models_refresh_handler(state.core.paths.clone(), user).await
}

async fn route_codex_reasoning_effort(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CodexReasoningEffortPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    codex_reasoning_effort_handler(state.core.paths.clone(), user, payload).await
}

async fn route_copilot_status(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    copilot_auth_action_handler(state.core.paths.clone(), user, "status").await
}

async fn route_copilot_start(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    copilot_auth_action_handler(state.core.paths.clone(), user, "start").await
}

async fn route_copilot_cancel(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    copilot_auth_action_handler(state.core.paths.clone(), user, "cancel").await
}

async fn route_copilot_logout(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    copilot_auth_action_handler(state.core.paths.clone(), user, "logout").await
}

async fn route_codebuddy_status(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    codebuddy_auth_action_handler(state.core.paths.clone(), user, "status").await
}

async fn route_codebuddy_start(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    codebuddy_auth_action_handler(state.core.paths.clone(), user, "start").await
}

async fn route_codebuddy_cancel(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    codebuddy_auth_action_handler(state.core.paths.clone(), user, "cancel").await
}

async fn route_codebuddy_logout(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    codebuddy_auth_action_handler(state.core.paths.clone(), user, "logout").await
}

// ── Workspace Data & Registrations Wrappers ──────────────────────────────

async fn route_ws_data_discover(
    State(state): State<AppState>,
    Query(query): Query<DiscoverWorkspaceDataQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKSPACE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    workspace_data_discover_handler(state.core.paths.clone(), user, query).await
}

async fn route_ws_data_preview(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKSPACE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: DataMigrationPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    workspace_data_preview_handler(state.core.paths.clone(), user, payload).await
}

async fn route_ws_data_export(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKSPACE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: DataMigrationPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    workspace_data_export_handler(state.core.paths.clone(), user, payload).await
}

async fn route_ws_data_download_export(
    State(state): State<AppState>,
    Path(operation_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKSPACE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    workspace_data_download_export_handler(state.core.paths.clone(), user, operation_id).await
}

async fn route_ws_data_migrate(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKSPACE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: DataMigrationPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    workspace_data_migrate_handler(state.core.paths.clone(), user, payload).await
}

async fn route_ws_data_operations(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKSPACE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    workspace_data_operations_handler(state.core.paths.clone(), user).await
}

async fn route_ws_data_recover(
    State(state): State<AppState>,
    Path(operation_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKSPACE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    workspace_data_recover_handler(state.core.paths.clone(), user, operation_id).await
}

async fn route_ws_kb_preview_move(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKSPACE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: KnowledgeMovePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    workspace_kb_preview_move_handler(state.core.paths.clone(), user, payload).await
}

async fn route_ws_kb_move(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKSPACE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: KnowledgeMovePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    workspace_kb_move_handler(state.core.paths.clone(), user, payload).await
}

async fn route_ws_system_snapshot(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKSPACE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    workspace_system_snapshot_handler(state.core.paths.clone(), user).await
}

async fn route_ws_migrate_root(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKSPACE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: WorkspaceMigrationPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    workspace_migrate_root_handler(state.core.paths.clone(), user, payload).await
}

async fn route_ws_migrate_single(
    State(state): State<AppState>,
    Path(workspace_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKSPACE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: WorkspaceMigrationPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    workspace_migrate_single_handler(state.core.paths.clone(), user, workspace_id, payload).await
}

// ── Auth Devices, Handoff & Bulk Import Wrappers ─────────────────────────

async fn route_auth_list_devices(
    State(state): State<AppState>,
    Query(query): Query<ListDevicesQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("AUTH") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    auth_list_devices_handler(state.core.paths.clone(), user, query).await
}

async fn route_auth_issue_device(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("AUTH") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: DeviceCredentialCreateRequest = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    auth_issue_device_handler(state.core.paths.clone(), user, payload).await
}

async fn route_auth_revoke_device(
    State(state): State<AppState>,
    Path(device_credential_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("AUTH") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    auth_revoke_device_handler(state.core.paths.clone(), user, device_credential_id).await
}

async fn route_auth_device_heartbeat(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("AUTH") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    auth_device_heartbeat_handler(state.core.paths.clone(), user).await
}

async fn route_auth_device_login(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("AUTH") {
        return original::proxy(State(state.original), req).await;
    }
    let payload: DeviceLoginRequest = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    auth_device_login_handler(state.core.paths.clone(), state.core.auth.clone(), payload).await
}

async fn route_auth_handoff_create(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("AUTH") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: SessionHandoffCreateRequest = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    auth_session_handoff_create_handler(user, payload).await
}

async fn route_auth_handoff_exchange(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("AUTH") {
        return original::proxy(State(state.original), req).await;
    }
    let payload: SessionHandoffExchangeRequest = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    auth_session_handoff_exchange_handler(payload).await
}

async fn route_auth_handoff_complete(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("AUTH") {
        return original::proxy(State(state.original), req).await;
    }
    let payload: SessionHandoffCompleteRequest = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    auth_session_handoff_complete_handler(state.core.auth.clone(), payload).await
}

async fn route_auth_import_users(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("AUTH") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Value = parse_json_body(req).await.unwrap_or(json!({ "users": [] }));
    auth_import_users_handler(state.core.paths.clone(), user, payload).await
}

// ── Multi-User Guardian & Learner Wrappers ───────────────────────────────

async fn route_mu_guardian_report(
    State(state): State<AppState>,
    Path(learner_user_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MULTI_USER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    multi_user_guardian_report_handler(state.core.paths.clone(), user, learner_user_id).await
}

async fn route_mu_get_materials(
    State(state): State<AppState>,
    Path(learner_user_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MULTI_USER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    multi_user_get_learner_materials_handler(state.core.paths.clone(), user, learner_user_id).await
}

async fn route_mu_put_materials(
    State(state): State<AppState>,
    Path(learner_user_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MULTI_USER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: GuardianMaterialsPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    multi_user_put_learner_materials_handler(
        state.core.paths.clone(),
        user,
        learner_user_id,
        payload,
    )
    .await
}

async fn route_mu_get_restrictions(
    State(state): State<AppState>,
    Path(learner_user_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MULTI_USER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    multi_user_get_learner_restrictions_handler(state.core.paths.clone(), user, learner_user_id)
        .await
}

async fn route_mu_put_restrictions(
    State(state): State<AppState>,
    Path(learner_user_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MULTI_USER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: GuardianRestrictionsPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    multi_user_put_learner_restrictions_handler(
        state.core.paths.clone(),
        user,
        learner_user_id,
        payload,
    )
    .await
}

async fn route_mu_reset_credentials(
    State(state): State<AppState>,
    Path(learner_user_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MULTI_USER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: GuardianCredentialResetPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    multi_user_reset_learner_credentials_handler(
        state.core.paths.clone(),
        user,
        learner_user_id,
        payload,
    )
    .await
}

async fn route_mu_admin_install_skill(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("MULTI_USER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: AdminSkillInstallPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    multi_user_admin_install_skill_handler(state.core.paths.clone(), user, payload).await
}

// ── Business Tail Wrappers ───────────────────────────────────────────────

async fn route_sessions_ask_hint(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SESSIONS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    sessions_ask_hint_handler(state.core.paths.clone(), user, session_id).await
}

async fn route_sessions_list_threads(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SESSIONS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    sessions_list_threads_handler(state.core.paths.clone(), user, session_id).await
}

async fn route_sessions_migrate_watching(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SESSIONS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    sessions_migrate_watching_handler(state.core.paths.clone(), user, session_id).await
}

async fn route_sessions_quiz_results(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SESSIONS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: QuizResultsRequest = parse_json_body(req).await.unwrap_or_default();
    sessions_quiz_results_handler(state.core.paths.clone(), user, session_id, payload).await
}

async fn route_sessions_submission_replacement(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SESSIONS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: SubmissionReplacementRequest = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };

    // When an active LLM profile is configured and the replacement request is
    // natively admissible, start the real turn on TurnCoordinator so the
    // frontend's immediate `subscribe_turn` receives live events.
    if let Ok(turn_payload) = serde_json::from_value::<StartTurnPayload>(payload.request.clone())
        && let Some(llm) =
            resolve_active_llm(&state.core.paths, turn_payload.llm_selection.as_ref())
        && matches!(
            check_native_admission_for_user(
                &turn_payload,
                Some(&llm),
                &state.core.paths,
                &user.id,
                user.is_admin(),
            ),
            AdmissionDecision::NativeRust
        )
    {
        let submission_id = turn_payload
            .client_submission_id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("sub-{}", payload.original_submission_id));
        let capability = turn_payload
            .capability
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "chat".to_string());
        match state
            .coordinator
            .start_native_chat_turn(
                state.core.paths.clone(),
                user.id.clone(),
                user.is_admin(),
                turn_payload,
                llm,
            )
            .await
        {
            Ok((sid, turn_id)) => {
                return Json(serde_json::json!({
                    "status": "started",
                    "session_id": sid,
                    "submission_id": submission_id,
                    "turn": {
                        "id": turn_id,
                        "turn_id": turn_id,
                        "session_id": sid,
                        "capability": capability,
                        "status": "running",
                        "replaces_submission_id": payload.original_submission_id,
                    }
                }))
                .into_response();
            }
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({ "detail": err })),
                )
                    .into_response();
            }
        }
    }

    sessions_submission_replacement_handler(state.core.paths.clone(), user, payload).await
}

async fn route_mastery_gen_notebook(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MASTERY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: GenerateFromNotebookRequest = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    mastery_generate_from_notebook_handler(state.core.paths.clone(), user, book_id, payload).await
}

async fn route_mastery_gen_reading(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MASTERY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: GenerateFromReadingRequest = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    mastery_generate_from_reading_handler(state.core.paths.clone(), user, book_id, payload).await
}

async fn route_mastery_import_book(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MASTERY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: ImportFromBookRequest = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    mastery_import_from_book_handler(state.core.paths.clone(), user, book_id, payload).await
}

async fn route_subagents_options(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SUBAGENTS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = auth_user(&state, req.headers()) {
        return r;
    }
    subagents_backend_options_handler().await
}

async fn route_subagents_sync(
    State(state): State<AppState>,
    Path(kind): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SUBAGENTS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    subagents_sync_backend_handler(state.core.paths.clone(), user, kind).await
}

async fn route_subagents_message(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SUBAGENTS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: SubagentMessageRequest = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    subagents_message_connection_handler(state.core.paths.clone(), user, name, payload).await
}

async fn route_dashboard_learning_library(
    State(state): State<AppState>,
    Path(kind): Path<String>,
    Query(query): Query<LearningLibraryQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("DASHBOARD") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    dashboard_learning_library_handler(state.core.paths.clone(), user, kind, query).await
}

async fn route_dashboard_activity_entry(
    State(state): State<AppState>,
    Path(entry_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("DASHBOARD") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    dashboard_get_activity_entry_handler(state.core.paths.clone(), user, entry_id).await
}

async fn route_notebooks_add_record_summary(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("NOTEBOOK") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: AddRecordPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    notebooks_add_record_with_summary_handler(state.core.paths.clone(), user, payload).await
}

async fn route_calendar_delete_automation(
    State(state): State<AppState>,
    Path(job_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CALENDAR") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    calendar_delete_automation_handler(state.core.paths.clone(), user, job_id).await
}

async fn route_system_runtime(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SYSTEM_CORE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match auth_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    system_runtime_status_handler(user, 0).await
}

async fn route_partner_inbound_webhook(
    State(state): State<AppState>,
    Path((partner_id, channel)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let headers = req.headers().clone();
    let query_map: std::collections::HashMap<String, String> = req
        .uri()
        .query()
        .map(|q| {
            q.split('&')
                .filter_map(|pair| {
                    let (k, v) = pair.split_once('=')?;
                    Some((k.to_string(), percent_decode_query(v)))
                })
                .collect()
        })
        .unwrap_or_default();
    let raw_body = axum::body::to_bytes(req.into_body(), 1024 * 1024)
        .await
        .map(|b| b.to_vec())
        .unwrap_or_default();
    partner_inbound_webhook_handler_with_query(
        state.core.paths.clone(),
        partner_id,
        channel,
        headers,
        query_map,
        raw_body,
    )
    .await
}

fn percent_decode_query(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(b) = u8::from_str_radix(hex_str, 16)
        {
            out.push(b);
            i += 3;
            continue;
        }
        if bytes[i] == b'+' {
            out.push(b' ');
        } else {
            out.push(bytes[i]);
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}
